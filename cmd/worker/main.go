package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/ybray-almat/imagehost/internal/bus"
	"github.com/ybray-almat/imagehost/internal/cache"
	"github.com/ybray-almat/imagehost/internal/queue"
	"github.com/ybray-almat/imagehost/internal/resilience"
	"github.com/ybray-almat/imagehost/internal/service"
	"github.com/ybray-almat/imagehost/internal/storage"
	"github.com/ybray-almat/imagehost/internal/store"
)

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func burnCPU(d time.Duration) {
	buf := make([]byte, 64<<10)
	end := time.Now().Add(d)
	for time.Now().Before(end) {
		sum := sha256.Sum256(buf)
		buf[0] = sum[0]
	}
}

func main() {
	var (
		pgURL       = flag.String("pg", env("DATABASE_URL", "postgres://imagehost:imagehost@localhost:5432/imagehost?sslmode=disable"), "primary DSN")
		redisAddr   = flag.String("redis", env("REDIS_ADDR", "localhost:6379"), "redis address")
		brokers     = flag.String("kafka", env("KAFKA_BROKERS", "localhost:9092"), "comma-separated Kafka brokers")
		httpAddr    = flag.String("http", ":8081", "health + metrics listen address")
		concurrency = flag.Int("concurrency", 8, "jobs processed in parallel per pod")
		work        = flag.Duration("work", 20*time.Millisecond, "CPU time burned per image (stands in for decode + resize)")
		attempts    = flag.Int("attempts", 3, "attempts per job before it goes to the DLQ")
		partitions  = flag.Int("partitions", 12, "partitions for image.uploaded (max useful worker pods)")
		relayOn     = flag.Bool("relay", true, "run the outbox -> Kafka relay in this pod")
		relayBatch  = flag.Int("relay-batch", 500, "outbox rows per relay transaction")
		statsEvery  = flag.Duration("stats", 10*time.Second, "log stats interval")
		probe       = flag.Bool("healthcheck", false, "probe local /healthz and exit")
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
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(log)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	onChange := func(name string, from, to resilience.State) {
		log.Warn("circuit breaker", "name", name, "from", from.String(), "to", to.String())
	}
	pg, err := store.NewPostgres(ctx, *pgURL, "", 16, 2*time.Second)
	if err != nil {
		log.Error("postgres", "err", err)
		os.Exit(1)
	}
	defer pg.Close()
	for {
		if _, err := pg.OutboxBacklog(ctx); err == nil {
			break
		} else if ctx.Err() != nil {
			return
		} else {
			log.Info("waiting for schema (server runs migrations)", "err", err)
			time.Sleep(2 * time.Second)
		}
	}
	rc, err := cache.NewRedis(*redisAddr, 50*time.Millisecond, resilience.NewBreaker("redis", resilience.DefaultBreakerConfig(), onChange))
	if err != nil {
		log.Error("redis", "err", err)
		os.Exit(1)
	}
	svc := &service.Service{
		Store: &store.Guarded{Store: pg, Primary: resilience.NewBreaker("primary", resilience.DefaultBreakerConfig(), onChange)},
		Cache: rc, Log: log,
		Storage: &storage.HMACPresigner{
			Endpoint: "https://s3.eu-central-1.amazonaws.com", Bucket: "imagehost-originals",
			CDN: "https://cdn.imagehost.example", ShareBase: "https://img.example", Secret: []byte(env("PRESIGN_SECRET", "dev-secret")),
		},
		Work: func(string) { burnCPU(*work) },
	}

	bl := strings.Split(*brokers, ",")
	hostname, _ := os.Hostname()
	producer, err := bus.NewProducer(bl, "relay-"+hostname)
	if err != nil {
		log.Error("kafka producer", "err", err)
		os.Exit(1)
	}
	defer producer.Close()
	for {
		tctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		err := bus.EnsureTopics(tctx, producer, int32(*partitions), queue.TopicImageUploaded, queue.TopicImageUploadedDLQ)
		cancel()
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			return
		}
		log.Info("waiting for kafka", "err", err)
		time.Sleep(2 * time.Second)
	}

	stats := &bus.Stats{}
	relayCtx, stopRelay := context.WithCancel(context.Background())
	relayDone := make(chan struct{})
	go func() {
		defer close(relayDone)
		if !*relayOn {
			return
		}
		(&bus.Relay{PG: pg, Client: producer, Log: log, Stats: stats, Batch: *relayBatch, Idle: 50 * time.Millisecond,
			Breaker: resilience.NewBreaker("kafka-produce", resilience.BreakerConfig{
				Window: 10 * time.Second, MinRequests: 3, FailureRatio: 0.5, OpenFor: 3 * time.Second, HalfOpenMax: 1,
			}, onChange)}).Run(relayCtx)
	}()

	consumerCl, err := bus.NewConsumerClient(bl, "worker-"+hostname, bus.ConsumerGroup, queue.TopicImageUploaded)
	if err != nil {
		log.Error("kafka consumer", "err", err)
		os.Exit(1)
	}
	cons := &bus.Consumer{Client: consumerCl, DLQTopic: queue.TopicImageUploadedDLQ, Handler: svc.ProcessJob, Log: log, Stats: stats,
		Concurrency: *concurrency, MaxAttempts: *attempts, JobTimeout: 30 * time.Second}
	consDone := make(chan struct{})
	go func() { defer close(consDone); cons.Run(ctx) }()

	var draining atomic.Bool
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if draining.Load() {
			w.WriteHeader(503)
			return
		}
		w.WriteHeader(204)
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		backlog, _ := pg.OutboxBacklog(r.Context())
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"stats": stats.Snapshot(false), "outbox_backlog": backlog})
	})
	hsrv := &http.Server{Addr: *httpAddr, Handler: mux, ReadHeaderTimeout: 2 * time.Second}
	go func() {
		if err := hsrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("http", "err", err)
		}
	}()

	go func() {
		t := time.NewTicker(*statsEvery)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				backlog, _ := pg.OutboxBacklog(ctx)
				log.Info("worker stats", "stats", stats.Snapshot(false), "outbox_backlog", backlog)
			}
		}
	}()

	log.Info("worker started", "concurrency", *concurrency, "work", work.String(), "relay", *relayOn)
	<-ctx.Done()
	draining.Store(true)
	log.Info("shutting down: finishing in-flight batch")
	<-consDone
	consumerCl.Close()
	stopRelay()
	<-relayDone
	sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = hsrv.Shutdown(sctx)
}
