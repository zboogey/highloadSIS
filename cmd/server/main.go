// Image Metadata Service: gRPC :9090 (primary protocol) + REST/JSON :8080 (baseline).
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/reflection"

	"github.com/ybray-almat/imagehost/internal/cache"
	"github.com/ybray-almat/imagehost/internal/queue"
	"github.com/ybray-almat/imagehost/internal/resilience"
	"github.com/ybray-almat/imagehost/internal/service"
	"github.com/ybray-almat/imagehost/internal/storage"
	"github.com/ybray-almat/imagehost/internal/store"
	"github.com/ybray-almat/imagehost/internal/transport/grpcapi"
	"github.com/ybray-almat/imagehost/internal/transport/restapi"
)

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func main() {
	var (
		grpcAddr   = flag.String("grpc", ":9090", "gRPC listen address")
		httpAddr   = flag.String("http", ":8080", "REST/JSON baseline listen address")
		storeKind  = flag.String("store", "postgres", "postgres | memory")
		cacheKind  = flag.String("cache", "redis", "redis | memory")
		pgURL      = flag.String("pg", env("DATABASE_URL", "postgres://imagehost:imagehost@localhost:5432/imagehost?sslmode=disable"), "primary DSN")
		pgReplica  = flag.String("pg-replica", env("DATABASE_REPLICA_URL", ""), "read replica DSN (lists)")
		pgConns    = flag.Int("pg-conns", 32, "pool size")
		redisAddr  = flag.String("redis", env("REDIS_ADDR", "localhost:6379"), "redis address")
		failRate   = flag.Float64("fault-fail", 0, "inject UNAVAILABLE before handler (0..1)")
		dropRate   = flag.Float64("fault-drop", 0, "inject lost response AFTER commit (0..1)")
		faultMatch = flag.String("fault-methods", "", "only inject on methods containing this")
		flushEvery = flag.Duration("view-flush", time.Minute, "view counter flush interval")
		workers    = flag.Int("workers", 16, "processing workers")
		partEvery  = flag.Duration("partition-maint", time.Hour, "idempotency_keys partition create/drop interval")
		limGet     = flag.Int("limit-get", 24, "bulkhead: concurrent GetImage DB lookups per pod")
		limList    = flag.Int("limit-list", 12, "bulkhead: concurrent list DB queries per pod")
		limWrite   = flag.Int("limit-write", 12, "bulkhead: concurrent writes per pod")
		limWait    = flag.Duration("limit-wait", 50*time.Millisecond, "bulkhead: max queueing before 429 / RESOURCE_EXHAUSTED")
		listCache  = flag.Bool("list-cache", true, "cache first pages of galleries and tag feeds in Redis")
		drainDelay = flag.Duration("drain", 5*time.Second, "after SIGTERM: report not-ready this long before closing listeners")
		verbose    = flag.Bool("v", false, "debug logs")
		probe      = flag.Bool("healthcheck", false, "probe the local REST /healthz and exit (Docker HEALTHCHECK; distroless has no curl)")
	)
	flag.Parse()
	if *probe {
		c := http.Client{Timeout: 2 * time.Second}
		resp, err := c.Get("http://127.0.0.1" + *httpAddr + "/healthz")
		if err != nil || resp.StatusCode >= 300 {
			os.Exit(1)
		}
		os.Exit(0)
	}
	lvl := slog.LevelInfo
	if *verbose {
		lvl = slog.LevelDebug
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: lvl}))
	slog.SetDefault(log)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	onChange := func(name string, from, to resilience.State) {
		log.Warn("circuit breaker", "name", name, "from", from.String(), "to", to.String())
	}
	brPrimary := resilience.NewBreaker("primary", resilience.DefaultBreakerConfig(), onChange)
	brReplica := resilience.NewBreaker("replica", resilience.DefaultBreakerConfig(), onChange)
	brRedis := resilience.NewBreaker("redis", resilience.DefaultBreakerConfig(), onChange)

	// ---- dependencies (timeouts on every hop) ----
	var st store.Store
	var inProcessQueue bool
	switch *storeKind {
	case "memory":
		st = store.NewMemory()
		inProcessQueue = true
	default:
		pg, err := store.NewPostgres(ctx, *pgURL, *pgReplica, int32(*pgConns), 300*time.Millisecond)
		if err != nil {
			log.Error("postgres", "err", err)
			os.Exit(1)
		}
		if err := pg.Migrate(ctx); err != nil {
			log.Error("migrate", "err", err)
			os.Exit(1)
		}
		pg.ReplicaBreaker = brReplica
		pg.ReplicaBudget = 150 * time.Millisecond
		st = &store.Guarded{Store: pg, Primary: brPrimary}
		go pg.RunPartitionMaintainer(ctx, *partEvery, func(changes []string, err error) {
			if err != nil {
				log.Warn("partition maintenance", "err", err)
				return
			}
			if len(changes) > 0 {
				log.Info("partition maintenance", "changes", changes)
			}
		})
	}
	defer st.Close()

	var c cache.Cache
	switch *cacheKind {
	case "memory":
		c = cache.NewMemory()
	default:
		r, err := cache.NewRedis(*redisAddr, 20*time.Millisecond, brRedis)
		if err != nil {
			log.Error("redis", "err", err)
			os.Exit(1)
		}
		c = r
	}

	svc := &service.Service{
		Store: st, Cache: c, Log: log,
		Storage: &storage.HMACPresigner{
			Endpoint: "https://s3.eu-central-1.amazonaws.com", Bucket: "imagehost-originals",
			CDN: "https://cdn.imagehost.example", ShareBase: "https://img.example", Secret: []byte(env("PRESIGN_SECRET", "dev-secret")),
		},
		Limits: service.Limits{
			Get:   resilience.NewBulkhead("get", *limGet, *limWait),
			List:  resilience.NewBulkhead("list", *limList, *limWait),
			Write: resilience.NewBulkhead("write", *limWrite, *limWait),
		},
		Lists: service.DefaultListCache(),
	}
	svc.Lists.Enabled = *listCache
	var q *queue.InProcess
	if inProcessQueue {
		q = queue.NewInProcess(50_000, *workers, 30*time.Second, svc.ProcessJob)
		svc.Queue = q
	}
	go svc.RunViewFlusher(ctx, *flushEvery)

	faults := resilience.Faults{FailRate: *failRate, DropRate: *dropRate, Methods: *faultMatch}

	// ---- gRPC (HTTP/2) ----
	gs := grpc.NewServer(
		grpc.ChainUnaryInterceptor(
			resilience.UnaryServerFaults(faults),
			resilience.UnaryServerDeadline(time.Second, 5*time.Second, 2*time.Millisecond),
		),
		grpc.KeepaliveParams(keepalive.ServerParameters{
			MaxConnectionIdle:     5 * time.Minute,
			MaxConnectionAge:      30 * time.Minute, // forces periodic reconnect -> LB rebalancing
			MaxConnectionAgeGrace: 10 * time.Second,
			Time:                  30 * time.Second,
			Timeout:               5 * time.Second,
		}),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 10 * time.Second, PermitWithoutStream: true}),
		grpc.MaxConcurrentStreams(1000),
		grpc.MaxRecvMsgSize(64<<10),
		grpc.ConnectionTimeout(2*time.Second),
	)
	grpcapi.Register(gs, svc)
	hs := health.NewServer()
	healthpb.RegisterHealthServer(gs, hs) // LB health check (SIS #1 failure mode 1)
	reflection.Register(gs)
	lis, err := net.Listen("tcp", *grpcAddr)
	if err != nil {
		log.Error("listen grpc", "err", err)
		os.Exit(1)
	}
	go func() {
		log.Info("gRPC listening", "addr", *grpcAddr)
		if err := gs.Serve(lis); err != nil {
			log.Error("grpc serve", "err", err)
		}
	}()

	// ---- REST/JSON baseline (HTTP/1.1) ----
	rest := &restapi.Server{Svc: svc, DefTimeout: time.Second, MaxTimeout: 5 * time.Second, MinTimeout: 2 * time.Millisecond}
	var draining atomic.Bool
	top := http.NewServeMux()
	top.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if draining.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"breakers":  map[string]string{"primary": brPrimary.State().String(), "replica": brReplica.State().String(), "redis": brRedis.State().String()},
			"bulkheads": map[string]any{"get": svc.Limits.Get.InUse(), "list": svc.Limits.List.InUse(), "write": svc.Limits.Write.InUse(), "rejected_total": svc.Limits.Get.Rejected() + svc.Limits.List.Rejected() + svc.Limits.Write.Rejected()},
		})
	})
	top.Handle("/", resilience.HTTPFaults(faults, rest.Handler()))
	hsrv := &http.Server{
		Addr:              *httpAddr,
		Handler:           top,
		ReadHeaderTimeout: 2 * time.Second, // slowloris
		ReadTimeout:       5 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       90 * time.Second,
		MaxHeaderBytes:    16 << 10,
	}
	go func() {
		log.Info("REST listening", "addr", *httpAddr)
		if err := hsrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("http serve", "err", err)
		}
	}()

	<-ctx.Done()
	log.Info("shutting down", "drain", drainDelay.String())
	draining.Store(true)
	hs.Shutdown() // LB stops routing new requests here
	time.Sleep(*drainDelay)
	sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = hsrv.Shutdown(sctx)
	done := make(chan struct{})
	go func() { gs.GracefulStop(); close(done) }()
	select {
	case <-done:
	case <-sctx.Done():
		gs.Stop()
	}
	if q != nil {
		q.Close()
	}
}
