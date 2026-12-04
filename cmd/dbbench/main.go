package main

import (
	"context"
	_ "embed"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/ybray-almat/imagehost/cmd/dbbench/sis2"
	"github.com/ybray-almat/imagehost/internal/domain"
	"github.com/ybray-almat/imagehost/internal/store"
)

//go:embed seed.sql
var seedSQL string

type config struct {
	primary, replica, bouncer string
	beforeDB, afterDB         string
	rows, users               int
	duration, warmup          time.Duration
	reps                      int
	out                       string
	reseed                    bool
	instances, poolSize       int
	purgeKeys                 int
	stages                    string
	appDB                     string
}

type dbStore interface {
	CreateImage(ctx context.Context, img *domain.Image, idem *domain.IdemKey) (*domain.Image, bool, error)
	GetImage(ctx context.Context, id int64) (*domain.Image, error)
	MarkProcessing(ctx context.Context, id, owner int64) (*domain.Image, error)
	MarkReady(ctx context.Context, id int64, w, h int32, variants []domain.Variant) error
	ListByOwner(ctx context.Context, owner int64, includePrivate bool, after *domain.Cursor, limit int) ([]*domain.Image, error)
	ListByTag(ctx context.Context, tag string, after *domain.Cursor, limit int) ([]*domain.Image, error)
	AddViews(ctx context.Context, deltas map[int64]int64) error
	Prewarm(ctx context.Context) (int, error)
	Close()
}

type stage struct {
	Name       string        `json:"name"`
	Schema     string        `json:"schema"`
	Replica    bool          `json:"replica"`
	Bouncer    bool          `json:"pgbouncer"`
	Instances  int           `json:"instances"`
	PoolPerApp int           `json:"pool_per_instance"`
	Timeout    time.Duration `json:"-"`
}

func dsn(base, db string) string {
	u, err := url.Parse(base)
	if err != nil {
		log.Fatalf("bad url %q: %v", base, err)
	}
	u.Path = "/" + db
	q := u.Query()
	if q.Get("sslmode") == "" {
		q.Set("sslmode", "disable")
	}
	u.RawQuery = q.Encode()
	return u.String()
}

func (c *config) dbFor(schema string) string {
	if schema == "sis2" {
		return c.beforeDB
	}
	return c.afterDB
}

func (c *config) openStage(ctx context.Context, s stage) ([]dbStore, error) {
	stores, _, _, err := c.openStageWarm(ctx, s)
	return stores, err
}

func (c *config) openStageWarm(ctx context.Context, s stage) ([]dbStore, int, string, error) {
	db := c.dbFor(s.Schema)
	primary := dsn(c.primary, db)
	replica := ""
	if s.Bouncer {
		primary = dsn(c.bouncer, db)
	}
	if s.Replica {
		replica = dsn(c.replica, db)
		if s.Bouncer {
			replica = dsn(c.bouncer, db+"_ro")
		}
	}
	timeout := s.Timeout
	if timeout == 0 {
		timeout = 300 * time.Millisecond
	}
	out := make([]dbStore, 0, s.Instances)
	for range s.Instances {
		var st dbStore
		var err error
		if s.Schema == "sis2" {
			st, err = sis2.NewPostgres(ctx, primary, replica, int32(s.PoolPerApp), timeout)
		} else {
			st, err = store.NewPostgres(ctx, primary, replica, int32(s.PoolPerApp), timeout)
		}
		if err != nil {
			for _, o := range out {
				o.Close()
			}
			return nil, 0, "", err
		}
		out = append(out, st)
	}
	wctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	var opened atomic.Int64
	var firstErr atomic.Value
	for _, st := range out {
		wg.Add(1)
		go func() {
			defer wg.Done()
			n, err := st.Prewarm(wctx)
			opened.Add(int64(n))
			if err != nil {
				firstErr.CompareAndSwap(nil, err.Error())
			}
		}()
	}
	wg.Wait()
	msg := ""
	if e := firstErr.Load(); e != nil {
		msg = e.(string)
		log.Printf("prewarm %q: opened %d connections, first error: %s", s.Name, opened.Load(), msg)
	} else {
		log.Printf("prewarm %q: opened %d connections", s.Name, opened.Load())
	}
	return out, int(opened.Load()), msg, nil
}

func connect(ctx context.Context, base, db string) (*pgx.Conn, error) {
	cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return pgx.Connect(cctx, dsn(base, db))
}

func writeJSON(path string, v any) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		log.Fatal(err)
	}
	b, _ := json.MarshalIndent(v, "", "  ")
	if err := os.WriteFile(path, b, 0o644); err != nil {
		log.Fatal(err)
	}
	log.Printf("wrote %s", path)
}

func main() {
	c := &config{}
	flag.StringVar(&c.primary, "primary", "postgres://imagehost:imagehost@postgres:5432", "primary base URL (no db)")
	flag.StringVar(&c.replica, "replica", "postgres://imagehost:imagehost@postgres-replica:5432", "replica base URL (no db)")
	flag.StringVar(&c.bouncer, "bouncer", "postgres://imagehost:imagehost@pgbouncer:6432", "pgbouncer base URL (no db); <db>_ro routes to the replica")
	flag.StringVar(&c.beforeDB, "before-db", "bench_sis2", "database with the SIS #2 schema")
	flag.StringVar(&c.afterDB, "after-db", "bench_sis3", "database with the SIS #3 schema")
	flag.IntVar(&c.rows, "rows", 1_000_000, "images to seed")
	flag.IntVar(&c.users, "users", 20_000, "owners to seed")
	flag.DurationVar(&c.duration, "duration", 20*time.Second, "measured window per run")
	flag.DurationVar(&c.warmup, "warmup", 5*time.Second, "unmeasured warmup per run")
	flag.IntVar(&c.reps, "reps", 3, "repetitions per run (medians reported)")
	flag.StringVar(&c.out, "out", "/results/sis3", "output directory")
	flag.BoolVar(&c.reseed, "reseed", false, "drop and re-seed both databases")
	flag.IntVar(&c.instances, "instances", 3, "service instances emulated in mixed runs")
	flag.IntVar(&c.poolSize, "pool", 32, "pgx pool size per instance")
	flag.IntVar(&c.purgeKeys, "purge-keys", 1_000_000, "stale idempotency keys for the purge experiment")
	flag.StringVar(&c.stages, "stages", "S0,S1,S2,S3", "mixed: stages to run")
	flag.StringVar(&c.appDB, "app-db", "imagehost", "seedapp: the service's own database (already migrated by the server)")
	flag.Parse()
	log.SetFlags(log.Ltime)

	cmds := flag.Args()
	if len(cmds) == 0 {
		cmds = []string{"all"}
	}
	ctx := context.Background()
	all := map[string]func(context.Context, *config) error{
		"seed":     seed,
		"seedapp":  seedApp,
		"explain":  explain,
		"mixed":    mixed,
		"isolated": isolated,
		"purge":    purge,
		"flush":    flush,
		"pool":     pool,
	}
	order := []string{"seed", "explain", "flush", "purge", "isolated", "mixed", "pool"}
	for _, cmd := range cmds {
		var run []string
		if cmd == "all" {
			run = order
		} else if _, ok := all[cmd]; ok {
			run = []string{cmd}
		} else {
			log.Fatalf("unknown command %q, want one of %s or all", cmd, strings.Join(order, ", "))
		}
		for _, r := range run {
			log.Printf("===== %s =====", r)
			t0 := time.Now()
			if err := all[r](ctx, c); err != nil {
				log.Fatalf("%s: %v", r, err)
			}
			log.Printf("===== %s done in %s =====", r, time.Since(t0).Round(time.Second))
		}
	}
	fmt.Println("ok")
}
