package main

import (
	"context"
	"fmt"
	"log"
	"math/rand/v2"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/ybray-almat/imagehost/internal/store"
)

func printStats(title string, ss []OpStats) {
	var b strings.Builder
	fmt.Fprintf(&b, "\n%s\n  %-22s %8s %7s %9s %9s %9s %9s  %s\n", title, "op", "rps", "errors", "p50 ms", "p95 ms", "p99 ms", "max ms", "")
	for _, s := range ss {
		fmt.Fprintf(&b, "  %-22s %8.1f %7d %9.2f %9.2f %9.2f %9.2f  %s\n", s.Op, s.RPS, s.Errors, s.P50, s.P95, s.P99, s.Max, s.ErrorMsg)
	}
	log.Print(b.String())
}

type sampler struct {
	mu       sync.Mutex
	conn     *pgx.Conn
	lagMaxMs float64
	backends int
}

func newSampler(ctx context.Context, c *config) *sampler {
	conn, err := connect(ctx, c.primary, "postgres")
	if err != nil {
		log.Printf("sampler: %v", err)
	}
	return &sampler{conn: conn}
}

func (s *sampler) close() {
	if s.conn != nil {
		s.conn.Close(context.Background())
	}
}

func (s *sampler) run(ctx context.Context, db string, every time.Duration) {
	if s.conn == nil {
		return
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		var lag float64
		var n int
		err := s.conn.QueryRow(ctx, `SELECT
			coalesce((SELECT max(extract(epoch FROM replay_lag)) * 1000 FROM pg_stat_replication), 0),
			(SELECT count(*) FROM pg_stat_activity WHERE datname = $1 AND backend_type = 'client backend')`, db).Scan(&lag, &n)
		if err == nil {
			s.mu.Lock()
			s.lagMaxMs = max(s.lagMaxMs, lag)
			s.backends = max(s.backends, n)
			s.mu.Unlock()
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func (s *sampler) snapshot() (float64, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	lag, b := s.lagMaxMs, s.backends
	s.lagMaxMs, s.backends = 0, 0
	return lag, b
}

func waitQuiet(ctx context.Context, c *config) {
	conn, err := connect(ctx, c.primary, "postgres")
	if err != nil {
		time.Sleep(5 * time.Second)
		return
	}
	defer conn.Close(ctx)
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		var active int
		_ = conn.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity
			WHERE datname IN ($1, $2) AND state = 'active' AND pid <> pg_backend_pid()`, c.beforeDB, c.afterDB).Scan(&active)
		if active == 0 {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	time.Sleep(3 * time.Second)
}

type MixedResult struct {
	Stage           stage          `json:"stage"`
	Load            load           `json:"load"`
	Median          []OpStats      `json:"median"`
	Reps            [][]OpStats    `json:"reps"`
	ErrorKinds      map[string]int `json:"error_kinds_total"`
	ReplicaLagMaxMs float64        `json:"replica_lag_max_ms"`
	PrimaryBackends int            `json:"primary_backends_max"`
}

func mixedStages(c *config) []stage {
	return []stage{
		{Name: "S0 SIS #2 baseline (before)", Schema: "sis2", Instances: c.instances, PoolPerApp: c.poolSize},
		{Name: "S1 + schema/indexes/partitioning/planner", Schema: "sis3", Instances: c.instances, PoolPerApp: c.poolSize},
		{Name: "S2 + read replica", Schema: "sis3", Replica: true, Instances: c.instances, PoolPerApp: c.poolSize},
		{Name: "S3 + PgBouncer (after)", Schema: "sis3", Replica: true, Bouncer: true, Instances: c.instances, PoolPerApp: c.poolSize},
	}
}

var mixedLoads = []load{
	{Name: "x1 target", Get: 200, ListOwner: 100, ListTag: 50, Create: 50},
	{Name: "x2 peak", Get: 400, ListOwner: 200, ListTag: 100, Create: 100},
}

func addKinds(dst, src map[string]int) {
	for k, v := range src {
		dst[k] += v
	}
}

func mixed(ctx context.Context, c *config) error {
	var results []MixedResult
	for si, s := range mixedStages(c) {
		if !strings.Contains(","+c.stages+",", ","+s.Name[:2]+",") {
			continue
		}
		waitQuiet(ctx, c)
		smp := newSampler(ctx, c)
		stores, err := c.openStage(ctx, s)
		if err != nil {
			return fmt.Errorf("%s: %w", s.Name, err)
		}
		a := &actor{c: c, stores: stores, run: fmt.Sprintf("mixed-%d-%d", si, time.Now().UnixNano())}
		for _, l := range mixedLoads {
			res := MixedResult{Stage: s, Load: l, ErrorKinds: map[string]int{}}
			for rep := range c.reps {
				stats, kinds := runOpenLoop(ctx, a, l, c.warmup, c.duration, nil, func(ctx context.Context, rec *recorder) {
					go smp.run(ctx, c.dbFor(s.Schema), 500*time.Millisecond)
					r := rand.New(rand.NewPCG(7, uint64(rep)))
					t := time.NewTicker(5 * time.Second)
					defer t.Stop()
					for {
						select {
						case <-ctx.Done():
							return
						case <-t.C:
							t0 := time.Now()
							err := a.flushViews(ctx, r, 5000)
							rec.add("flush", t0, time.Since(t0), err)
						}
					}
				})
				addKinds(res.ErrorKinds, kinds)
				res.Reps = append(res.Reps, stats)
				lag, nb := smp.snapshot()
				res.ReplicaLagMaxMs = max(res.ReplicaLagMaxMs, lag)
				res.PrimaryBackends = max(res.PrimaryBackends, nb)
				printStats(fmt.Sprintf("[mixed] %s | %s | rep %d | errors %v", s.Name, l.Name, rep+1, kinds), stats)
				waitQuiet(ctx, c)
			}
			res.Median = medianStats(res.Reps)
			printStats(fmt.Sprintf("[mixed] %s | %s | MEDIAN of %d (replica lag max %.1f ms, primary backends max %d, errors %v)",
				s.Name, l.Name, c.reps, res.ReplicaLagMaxMs, res.PrimaryBackends, res.ErrorKinds), res.Median)
			results = append(results, res)
		}
		for _, st := range stores {
			st.Close()
		}
		smp.close()
	}
	writeJSON(filepath.Join(c.out, "mixed.json"), results)
	return nil
}

type IsolatedResult struct {
	Op     string      `json:"op"`
	Schema string      `json:"schema"`
	Rate   float64     `json:"rps"`
	Median []OpStats   `json:"median"`
	Reps   [][]OpStats `json:"reps"`
}

func isolated(ctx context.Context, c *config) error {
	ops := []load{
		{Name: "get", Get: 200},
		{Name: "list_owner", ListOwner: 100},
		{Name: "list_tag", ListTag: 10},
		{Name: "create", Create: 50},
	}
	schemas := []string{"sis2", "sis3"}
	actors := map[string]*actor{}
	for _, schema := range schemas {
		st := stage{Name: "isolated " + schema, Schema: schema, Instances: c.instances, PoolPerApp: c.poolSize, Timeout: 5 * time.Second}
		stores, err := c.openStage(ctx, st)
		if err != nil {
			return err
		}
		defer func() {
			for _, s := range stores {
				s.Close()
			}
		}()
		actors[schema] = &actor{c: c, stores: stores, run: fmt.Sprintf("iso-%s-%d", schema, time.Now().UnixNano())}
	}
	var results []IsolatedResult
	for _, l := range ops {
		bySchema := map[string]*IsolatedResult{}
		for _, schema := range schemas {
			bySchema[schema] = &IsolatedResult{Op: l.Name, Schema: schema, Rate: l.Get + l.ListOwner + l.ListTag + l.Create}
		}
		for rep := range c.reps {
			order := schemas
			if rep%2 == 1 {
				order = []string{schemas[1], schemas[0]}
			}
			for _, schema := range order {
				waitQuiet(ctx, c)
				res := bySchema[schema]
				stats, _ := runOpenLoop(ctx, actors[schema], l, c.warmup, c.duration, nil, nil)
				res.Reps = append(res.Reps, stats)
				printStats(fmt.Sprintf("[isolated] %s %s @ %.0f rps | rep %d", schema, l.Name, res.Rate, rep+1), stats)
			}
		}
		for _, schema := range schemas {
			res := bySchema[schema]
			res.Median = medianStats(res.Reps)
			printStats(fmt.Sprintf("[isolated] %s %s @ %.0f rps | MEDIAN of %d", schema, l.Name, res.Rate, c.reps), res.Median)
			results = append(results, *res)
		}
	}
	writeJSON(filepath.Join(c.out, "isolated.json"), results)
	return nil
}

type PurgeResult struct {
	Schema          string    `json:"schema"`
	Method          string    `json:"method"`
	StaleKeys       int       `json:"stale_keys"`
	PurgeMs         float64   `json:"purge_ms"`
	WALBytes        int64     `json:"wal_bytes_during_purge"`
	SizeBefore      int64     `json:"table_bytes_before"`
	SizeAfter       int64     `json:"table_bytes_after"`
	DeadTuplesAfter int64     `json:"dead_tuples_after"`
	Creates         []OpStats `json:"create_latency_by_phase"`
}

const keysSizeSQL = `SELECT coalesce(sum(pg_total_relation_size(relid)), 0)::bigint, coalesce(sum(pg_stat_get_dead_tuples(relid)), 0)::bigint
	FROM (SELECT relid FROM pg_partition_tree('idempotency_keys') WHERE isleaf
	      UNION ALL
	      SELECT 'idempotency_keys'::regclass
	       WHERE NOT EXISTS (SELECT 1 FROM pg_partitioned_table WHERE partrelid = 'idempotency_keys'::regclass)) t`

func purge(ctx context.Context, c *config) error {
	var results []PurgeResult
	for _, schema := range []string{"sis3", "sis2"} {
		waitQuiet(ctx, c)
		db := c.dbFor(schema)
		conn, err := connect(ctx, c.primary, db)
		if err != nil {
			return err
		}
		if _, err := conn.Exec(ctx, "SET statement_timeout = 0"); err != nil {
			return err
		}
		if _, err := conn.Exec(ctx, "TRUNCATE idempotency_keys"); err != nil {
			return err
		}
		res := PurgeResult{Schema: schema, StaleKeys: c.purgeKeys}
		var purgeSQL string
		if schema == "sis2" {
			res.Method = "DELETE ... WHERE created_at < now() - 24h (index idempotency_keys_created_idx)"
			purgeSQL = `DELETE FROM idempotency_keys WHERE created_at < now() - interval '24 hours'`
			_, err = conn.Exec(ctx, `INSERT INTO idempotency_keys(owner_id, idem_key, method, request_hash, resource_id, created_at)
				SELECT 1 + g % 20000, 'stale-' || g, 'CreateImage', decode(md5(g::text), 'hex'), g,
				       now() - interval '2 days' - random() * interval '1 day'
				FROM generate_series(1, $1) g`, c.purgeKeys)
		} else {
			res.Method = "store.MaintainPartitions: DETACH PARTITION ... CONCURRENTLY + DROP TABLE of the expired daily partition"
			old := time.Now().UTC().AddDate(0, 0, -3)
			name := "idempotency_keys_p" + old.Format("20060102")
			day := old.Format("2006-01-02")
			next := old.AddDate(0, 0, 1).Format("2006-01-02")
			_, err = conn.Exec(ctx, fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s PARTITION OF idempotency_keys
				FOR VALUES FROM ('%s 00:00+00') TO ('%s 00:00+00')`, name, day, next))
			if err == nil {
				_, err = conn.Exec(ctx, `INSERT INTO idempotency_keys(owner_id, idem_key, method, request_hash, resource_id, created_at)
					SELECT 1 + g % 20000, 'stale-' || g, 'CreateImage', decode(md5(g::text), 'hex'), g,
					       $2::date::timestamp AT TIME ZONE 'UTC' + random() * interval '23 hours'
					FROM generate_series(1, $1) g`, c.purgeKeys, day)
			}
		}
		if err != nil {
			return fmt.Errorf("%s fill stale keys: %w", schema, err)
		}
		_, err = conn.Exec(ctx, `INSERT INTO idempotency_keys(owner_id, idem_key, method, request_hash, resource_id, created_at)
			SELECT 1 + g % 20000, 'fresh-' || g, 'CreateImage', decode(md5(g::text), 'hex'), g, now() - random() * interval '20 hours'
			FROM generate_series(1, 100000) g`)
		if err != nil {
			return fmt.Errorf("%s fill fresh keys: %w", schema, err)
		}
		for _, q := range []string{"VACUUM ANALYZE idempotency_keys", "CHECKPOINT"} {
			if _, err := conn.Exec(ctx, q); err != nil {
				return err
			}
		}
		if err := conn.QueryRow(ctx, keysSizeSQL).Scan(&res.SizeBefore, new(int64)); err != nil {
			return err
		}

		stores, err := c.openStage(ctx, stage{Name: "purge " + schema, Schema: schema, Instances: c.instances, PoolPerApp: c.poolSize})
		if err != nil {
			return err
		}
		maint, err := store.NewPostgres(ctx, dsn(c.primary, db), "", 2, time.Minute)
		if err != nil {
			return err
		}
		a := &actor{c: c, stores: stores, run: fmt.Sprintf("purge-%s-%d", schema, time.Now().UnixNano())}
		var pStart, pEnd atomic.Int64
		label := func(op string, at time.Time) string {
			s, e := pStart.Load(), pEnd.Load()
			switch {
			case s == 0 || at.UnixNano() < s:
				return op + " (before purge)"
			case e == 0 || at.UnixNano() <= e:
				return op + " (during purge)"
			default:
				return op + " (after purge)"
			}
		}
		var purgeErr error
		stats, _ := runOpenLoop(ctx, a, load{Create: 100}, 5*time.Second, 40*time.Second, label, func(ctx context.Context, rec *recorder) {
			select {
			case <-ctx.Done():
				return
			case <-time.After(20 * time.Second):
			}
			var lsn string
			if purgeErr = conn.QueryRow(ctx, "SELECT pg_current_wal_lsn()::text").Scan(&lsn); purgeErr != nil {
				return
			}
			t0 := time.Now()
			pStart.Store(t0.UnixNano())
			if purgeSQL != "" {
				_, purgeErr = conn.Exec(context.Background(), purgeSQL)
			} else {
				var changes []string
				changes, purgeErr = maint.MaintainPartitions(context.Background())
				log.Printf("[purge] partition maintenance: %v", changes)
			}
			d := time.Since(t0)
			pEnd.Store(time.Now().UnixNano())
			res.PurgeMs = ms(d)
			if purgeErr == nil {
				purgeErr = conn.QueryRow(context.Background(), "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), $1::pg_lsn)::bigint", lsn).Scan(&res.WALBytes)
			}
		})
		for _, st := range stores {
			st.Close()
		}
		maint.Close()
		if purgeErr != nil {
			return fmt.Errorf("%s purge: %w", schema, purgeErr)
		}
		var filtered []OpStats
		for _, s := range stats {
			if strings.HasPrefix(s.Op, "create") {
				filtered = append(filtered, s)
			}
		}
		res.Creates = filtered
		time.Sleep(2 * time.Second)
		if err := conn.QueryRow(ctx, keysSizeSQL).Scan(&res.SizeAfter, &res.DeadTuplesAfter); err != nil {
			return err
		}
		conn.Close(ctx)
		printStats(fmt.Sprintf("[purge] %s: %s | %d stale keys purged in %.1f ms, WAL %.1f MB, size %.1f -> %.1f MB, dead tuples %d",
			schema, res.Method, res.StaleKeys, res.PurgeMs, float64(res.WALBytes)/1e6,
			float64(res.SizeBefore)/1e6, float64(res.SizeAfter)/1e6, res.DeadTuplesAfter), res.Creates)
		results = append(results, res)
	}
	writeJSON(filepath.Join(c.out, "purge.json"), results)
	return nil
}

type FlushResult struct {
	Schema         string  `json:"schema"`
	Fillfactor     int     `json:"fillfactor"`
	Flushes        int     `json:"flushes"`
	IDsPerFlush    int     `json:"ids_per_flush"`
	P50Ms          float64 `json:"p50_ms"`
	P95Ms          float64 `json:"p95_ms"`
	MaxMs          float64 `json:"max_ms"`
	Updates        int64   `json:"updates"`
	HOTUpdates     int64   `json:"hot_updates"`
	HOTPct         float64 `json:"hot_pct"`
	TableBytesFrom int64   `json:"table_bytes_before"`
	TableBytesTo   int64   `json:"table_bytes_after"`
	IndexBytesFrom int64   `json:"index_bytes_before"`
	IndexBytesTo   int64   `json:"index_bytes_after"`
}

func flush(ctx context.Context, c *config) error {
	const flushes, ids = 15, 20000
	var results []FlushResult
	for _, schema := range []string{"sis2", "sis3"} {
		conn, err := connect(ctx, c.primary, c.dbFor(schema))
		if err != nil {
			return err
		}
		if _, err := conn.Exec(ctx, "VACUUM ANALYZE image_stats"); err != nil {
			return err
		}
		res := FlushResult{Schema: schema, Flushes: flushes, IDsPerFlush: ids, Fillfactor: 100}
		read := func() (upd, hot, tb, ib int64) {
			time.Sleep(1500 * time.Millisecond)
			_ = conn.QueryRow(ctx, `SELECT n_tup_upd, n_tup_hot_upd, pg_relation_size('image_stats'), pg_indexes_size('image_stats')
				FROM pg_stat_user_tables WHERE relname = 'image_stats'`).Scan(&upd, &hot, &tb, &ib)
			return
		}
		var ff *string
		_ = conn.QueryRow(ctx, `SELECT (SELECT o FROM unnest(reloptions) o WHERE o LIKE 'fillfactor=%') FROM pg_class WHERE relname='image_stats'`).Scan(&ff)
		if ff != nil {
			fmt.Sscanf(strings.TrimPrefix(*ff, "fillfactor="), "%d", &res.Fillfactor)
		}
		u0, h0, tb0, ib0 := read()
		stores, err := c.openStage(ctx, stage{Schema: schema, Instances: 1, PoolPerApp: 4, Timeout: time.Minute})
		if err != nil {
			return err
		}
		a := &actor{c: c, stores: stores}
		r := rand.New(rand.NewPCG(11, 13))
		var durs []time.Duration
		for range flushes {
			t0 := time.Now()
			if err := a.flushViews(ctx, r, ids); err != nil {
				return fmt.Errorf("%s flush: %w", schema, err)
			}
			durs = append(durs, time.Since(t0))
		}
		stores[0].Close()
		u1, h1, tb1, ib1 := read()
		conn.Close(ctx)
		rec := &recorder{lat: map[string][]time.Duration{"flush": durs}, errs: map[string]int{}, sample: map[string]string{}, from: time.Unix(0, 0), to: time.Unix(1, 0)}
		st := rec.stats()[0]
		res.P50Ms, res.P95Ms, res.MaxMs = st.P50, st.P95, st.Max
		res.Updates, res.HOTUpdates = u1-u0, h1-h0
		if res.Updates > 0 {
			res.HOTPct = float64(int(float64(res.HOTUpdates)/float64(res.Updates)*1000)) / 10
		}
		res.TableBytesFrom, res.TableBytesTo, res.IndexBytesFrom, res.IndexBytesTo = tb0, tb1, ib0, ib1
		log.Printf("[flush] %s fillfactor=%d: %d x %d ids, p50 %.1f ms p95 %.1f ms max %.1f ms, HOT %d/%d (%.1f%%), table %.1f->%.1f MB, index %.1f->%.1f MB",
			schema, res.Fillfactor, flushes, ids, res.P50Ms, res.P95Ms, res.MaxMs, res.HOTUpdates, res.Updates, res.HOTPct,
			float64(tb0)/1e6, float64(tb1)/1e6, float64(ib0)/1e6, float64(ib1)/1e6)
		results = append(results, res)
	}
	writeJSON(filepath.Join(c.out, "flush.json"), results)
	return nil
}

type PoolResult struct {
	Config          string         `json:"config"`
	Instances       int            `json:"instances"`
	PoolPerInstance int            `json:"pool_per_instance"`
	ClientConns     int            `json:"client_conns"`
	OpenedConns     int            `json:"connections_opened"`
	PrewarmError    string         `json:"prewarm_error,omitempty"`
	PrimaryBackends int            `json:"primary_backends_max"`
	ThroughputRPS   float64        `json:"throughput_rps"`
	ErrorPct        float64        `json:"error_pct"`
	ErrorKinds      map[string]int `json:"error_kinds_total"`
	Median          []OpStats      `json:"median"`
	Reps            [][]OpStats    `json:"reps"`
}

func pool(ctx context.Context, c *config) error {
	var results []PoolResult
	for _, cfg := range []struct {
		bouncer   bool
		instances int
	}{{false, 5}, {true, 5}, {false, 10}, {true, 10}} {
		name := "direct (pgx pool per instance)"
		if cfg.bouncer {
			name = "PgBouncer transaction pool"
		}
		waitQuiet(ctx, c)
		smp := newSampler(ctx, c)
		s := stage{Name: name, Schema: "sis3", Bouncer: cfg.bouncer, Instances: cfg.instances, PoolPerApp: c.poolSize}
		stores, opened, perr, err := c.openStageWarm(ctx, s)
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		a := &actor{c: c, stores: stores}
		res := PoolResult{Config: name, Instances: cfg.instances, PoolPerInstance: c.poolSize, ClientConns: cfg.instances * c.poolSize,
			OpenedConns: opened, PrewarmError: perr, ErrorKinds: map[string]int{}}
		var tput, errPct []float64
		for rep := range c.reps {
			sctx, cancel := context.WithCancel(ctx)
			go smp.run(sctx, c.afterDB, 250*time.Millisecond)
			stats, kinds := runClosedLoop(ctx, a, res.ClientConns, c.warmup, c.duration)
			cancel()
			addKinds(res.ErrorKinds, kinds)
			ok, bad := 0, 0
			for _, st := range stats {
				ok += st.Count
				bad += st.Errors
			}
			tput = append(tput, float64(ok)/c.duration.Seconds())
			if ok+bad > 0 {
				errPct = append(errPct, 100*float64(bad)/float64(ok+bad))
			}
			_, nb := smp.snapshot()
			res.PrimaryBackends = max(res.PrimaryBackends, nb)
			res.Reps = append(res.Reps, stats)
			printStats(fmt.Sprintf("[pool] %s, %d instances x %d conns | rep %d | %.0f ops/s, backends max %d, errors %v",
				name, cfg.instances, c.poolSize, rep+1, tput[len(tput)-1], nb, kinds), stats)
			waitQuiet(ctx, c)
		}
		for _, st := range stores {
			st.Close()
		}
		smp.close()
		res.ThroughputRPS = float64(int(median(tput)))
		res.ErrorPct = float64(int(median(errPct)*100)) / 100
		res.Median = medianStats(res.Reps)
		printStats(fmt.Sprintf("[pool] %s, %d x %d = %d client conns | MEDIAN: %.0f ops/s, errors %.2f%% %v, primary backends max %d",
			name, cfg.instances, c.poolSize, res.ClientConns, res.ThroughputRPS, res.ErrorPct, res.ErrorKinds, res.PrimaryBackends), res.Median)
		results = append(results, res)
	}
	writeJSON(filepath.Join(c.out, "pool.json"), results)
	return nil
}
