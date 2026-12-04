package main

import (
	"context"
	"fmt"
	"log"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/ybray-almat/imagehost/internal/store"
	"github.com/ybray-almat/imagehost/migrations"
)

func dbReady(ctx context.Context, c *config, db string, wantVersion int) bool {
	conn, err := connect(ctx, c.primary, db)
	if err != nil {
		return false
	}
	defer conn.Close(ctx)
	var n int64
	var v int
	err = conn.QueryRow(ctx, `SELECT (SELECT count(*) FROM images), (SELECT coalesce(max(version),0) FROM schema_migrations)`).Scan(&n, &v)
	return err == nil && n == int64(c.rows) && v == wantVersion
}

func latestVersion() int {
	ms := migrations.All()
	return ms[len(ms)-1].Version
}

func seed(ctx context.Context, c *config) error {
	admin, err := connect(ctx, c.primary, "postgres")
	if err != nil {
		return err
	}
	defer admin.Close(ctx)

	for _, t := range []struct {
		db     string
		target int
	}{{c.beforeDB, 1}, {c.afterDB, latestVersion()}} {
		if !c.reseed && dbReady(ctx, c, t.db, t.target) {
			log.Printf("%s already seeded (%d rows, schema v%d), skipping; use -reseed to rebuild", t.db, c.rows, t.target)
			continue
		}
		if _, err := admin.Exec(ctx, fmt.Sprintf("DROP DATABASE IF EXISTS %s WITH (FORCE)", t.db)); err != nil {
			return err
		}
		if _, err := admin.Exec(ctx, "CREATE DATABASE "+t.db); err != nil {
			return err
		}
		if err := seedOne(ctx, c, t.db, t.target); err != nil {
			return fmt.Errorf("%s: %w", t.db, err)
		}
	}
	return waitReplica(ctx, c, 5*time.Minute)
}

func seedOne(ctx context.Context, c *config, db string, target int) error {
	pg, err := store.NewPostgres(ctx, dsn(c.primary, db), "", 4, time.Hour)
	if err != nil {
		return err
	}
	defer pg.Close()
	if err := pg.MigrateTo(ctx, 1); err != nil {
		return err
	}
	conn, err := connect(ctx, c.primary, db)
	if err != nil {
		return err
	}
	defer conn.Close(ctx)

	t0 := time.Now()
	sql := strings.NewReplacer("{{rows}}", strconv.Itoa(c.rows), "{{users}}", strconv.Itoa(c.users)).Replace(seedSQL)
	if _, err := conn.Exec(ctx, sql, pgx.QueryExecModeSimpleProtocol); err != nil {
		return fmt.Errorf("seed: %w", err)
	}
	log.Printf("%s: seeded %d images / %d users in %s (SIS #2 schema)", db, c.rows, c.users, time.Since(t0).Round(time.Second))

	if target > 1 {
		t0 = time.Now()
		if err := pg.MigrateTo(ctx, target); err != nil {
			return fmt.Errorf("migrate: %w", err)
		}
		log.Printf("%s: migrations 002..%03d applied in %s (backfill image_tags, partition idempotency_keys)", db, target, time.Since(t0).Round(time.Second))
		if _, err := conn.Exec(ctx, "VACUUM FULL image_stats"); err != nil {
			return err
		}
	}
	_, err = conn.Exec(ctx, `INSERT INTO idempotency_keys(owner_id, idem_key, method, request_hash, resource_id, created_at)
		SELECT 1 + g % 20000, 'seed-' || g, 'CreateImage', decode(md5(g::text), 'hex'), g, now() - random() * interval '20 hours'
		FROM generate_series(1, 200000) g`)
	if err != nil {
		return fmt.Errorf("seed idempotency keys: %w", err)
	}
	for _, t := range []string{"images", "image_stats", "idempotency_keys"} {
		if _, err := conn.Exec(ctx, "VACUUM ANALYZE "+t); err != nil {
			return err
		}
	}
	if target > 1 {
		if _, err := conn.Exec(ctx, "VACUUM ANALYZE image_tags"); err != nil {
			return err
		}
	}
	_, err = conn.Exec(ctx, "CHECKPOINT")
	return err
}

func waitReplica(ctx context.Context, c *config, maxWait time.Duration) error {
	if c.replica == "" {
		return nil
	}
	p, err := connect(ctx, c.primary, "postgres")
	if err != nil {
		return err
	}
	defer p.Close(ctx)
	r, err := connect(ctx, c.replica, "postgres")
	if err != nil {
		log.Printf("replica not reachable (%v), skipping catch-up wait", err)
		return nil
	}
	defer r.Close(ctx)
	var target string
	if err := p.QueryRow(ctx, `SELECT pg_current_wal_lsn()::text`).Scan(&target); err != nil {
		return err
	}
	deadline := time.Now().Add(maxWait)
	for time.Now().Before(deadline) {
		var caught bool
		if err := r.QueryRow(ctx, `SELECT pg_last_wal_replay_lsn() >= $1::pg_lsn`, target).Scan(&caught); err != nil {
			return err
		}
		if caught {
			log.Printf("replica caught up to %s", target)
			return nil
		}
		time.Sleep(time.Second)
	}
	return fmt.Errorf("replica did not catch up to %s in %s", target, maxWait)
}

func seedApp(ctx context.Context, c *config) error {
	conn, err := connect(ctx, c.primary, c.appDB)
	if err != nil {
		return err
	}
	defer conn.Close(ctx)
	for i := 0; ; i++ {
		var v int
		err := conn.QueryRow(ctx, `SELECT coalesce(max(version),0) FROM schema_migrations`).Scan(&v)
		if err == nil && v >= latestVersion() {
			break
		}
		if i > 120 {
			return fmt.Errorf("schema not migrated to v%d after 4 minutes (is the server running?)", latestVersion())
		}
		log.Printf("waiting for the server to migrate %s (have v%d, want v%d)", c.appDB, v, latestVersion())
		time.Sleep(2 * time.Second)
	}
	var n int64
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM images`).Scan(&n); err != nil {
		return err
	}
	if n > 0 {
		log.Printf("%s already has %d images, skipping seed", c.appDB, n)
		return nil
	}
	t0 := time.Now()
	sql := strings.NewReplacer("{{rows}}", strconv.Itoa(c.rows), "{{users}}", strconv.Itoa(c.users)).Replace(seedSQL)
	if _, err := conn.Exec(ctx, sql, pgx.QueryExecModeSimpleProtocol); err != nil {
		return fmt.Errorf("seed: %w", err)
	}
	for _, t := range []string{"images", "image_stats", "image_tags"} {
		if _, err := conn.Exec(ctx, "VACUUM ANALYZE "+t); err != nil {
			return err
		}
	}
	log.Printf("%s: seeded %d images / %d users in %s", c.appDB, c.rows, c.users, time.Since(t0).Round(time.Second))
	return nil
}
