package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgconn/ctxwatch"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/ybray-almat/imagehost/internal/domain"
	"github.com/ybray-almat/imagehost/internal/queue"
	"github.com/ybray-almat/imagehost/internal/resilience"
	"github.com/ybray-almat/imagehost/migrations"
)

// Postgres implements Store.
//   - primary:  writes + strong per-image reads (GetImage)   — "Strong per image" (SIS #1 NFR 6)
//   - replica:  list queries (user / tag pages), may lag a few ms
type Postgres struct {
	ReplicaFallbacks atomic.Int64
	ReplicaBreaker   *resilience.Breaker
	ReplicaBudget    time.Duration
	primary          *pgxpool.Pool
	replica          *pgxpool.Pool
	// QueryTimeout caps every statement in addition to the caller's deadline.
	QueryTimeout time.Duration
}

// NewPostgres opens pools. statement_timeout is also enforced server-side so a stuck
// query cannot outlive the request even if the client goroutine is gone.
func NewPostgres(ctx context.Context, primaryURL, replicaURL string, maxConns int32, stmtTimeout time.Duration) (*Postgres, error) {
	open := func(url string) (*pgxpool.Pool, error) {
		cfg, err := pgxpool.ParseConfig(url)
		if err != nil {
			return nil, err
		}
		cfg.MaxConns = maxConns
		cfg.MinConns = 2
		cfg.MaxConnIdleTime = 5 * time.Minute
		cfg.HealthCheckPeriod = 10 * time.Second
		cfg.ConnConfig.ConnectTimeout = 2 * time.Second
		cfg.ConnConfig.RuntimeParams["statement_timeout"] = fmt.Sprint(stmtTimeout.Milliseconds())
		cfg.ConnConfig.RuntimeParams["idle_in_transaction_session_timeout"] = "5000"
		cfg.ConnConfig.BuildContextWatcherHandler = func(c *pgconn.PgConn) ctxwatch.Handler {
			return &pgconn.CancelRequestContextWatcherHandler{Conn: c, DeadlineDelay: time.Second}
		}
		cctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		p, err := pgxpool.NewWithConfig(cctx, cfg)
		if err != nil {
			return nil, err
		}
		return p, p.Ping(cctx)
	}
	primary, err := open(primaryURL)
	if err != nil {
		return nil, fmt.Errorf("primary: %w", err)
	}
	replica := primary
	if replicaURL != "" && replicaURL != primaryURL {
		if replica, err = open(replicaURL); err != nil {
			return nil, fmt.Errorf("replica: %w", err)
		}
	}
	return &Postgres{primary: primary, replica: replica, QueryTimeout: stmtTimeout + 50*time.Millisecond}, nil
}

func (p *Postgres) Migrate(ctx context.Context) error {
	return p.MigrateTo(ctx, 0)
}

func (p *Postgres) MigrateTo(ctx context.Context, target int) error {
	for _, m := range migrations.All() {
		if target > 0 && m.Version > target {
			break
		}
		if err := p.applyMigration(ctx, m); err != nil {
			return fmt.Errorf("migration %s: %w", m.Name, err)
		}
	}
	return nil
}

func (p *Postgres) applyMigration(ctx context.Context, m migrations.Migration) error {
	tx, err := p.primary.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(ctx, tx)
	if _, err = tx.Exec(ctx, `SET LOCAL statement_timeout = 0`); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `SELECT pg_advisory_xact_lock(7300001)`); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
		version INT PRIMARY KEY, name TEXT NOT NULL, applied_at TIMESTAMPTZ NOT NULL DEFAULT now())`); err != nil {
		return err
	}
	var done bool
	if err = tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version=$1)`, m.Version).Scan(&done); err != nil {
		return err
	}
	if done {
		return tx.Commit(ctx)
	}
	if _, err = tx.Exec(ctx, m.SQL, pgx.QueryExecModeSimpleProtocol); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `INSERT INTO schema_migrations(version, name) VALUES ($1,$2)`, m.Version, m.Name); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (p *Postgres) MaintainPartitions(ctx context.Context) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	tx, err := p.primary.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer rollback(ctx, tx)
	if _, err = tx.Exec(ctx, `SET LOCAL lock_timeout = '2s'`); err != nil {
		return nil, err
	}
	rows, err := tx.Query(ctx, `SELECT action || ' ' || partition_name FROM idem_maintain(drop_expired => false)`)
	if err != nil {
		return nil, err
	}
	changes, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}

	rows, err = p.primary.Query(ctx, `SELECT c.relname::text FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
		WHERE i.inhparent = 'idempotency_keys'::regclass AND i.inhdetachpending`)
	if err != nil {
		return changes, err
	}
	pending, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return changes, err
	}
	for _, name := range pending {
		if _, err := p.primary.Exec(ctx, `ALTER TABLE idempotency_keys DETACH PARTITION `+pgx.Identifier{name}.Sanitize()+` FINALIZE`); err != nil && !handledElsewhere(err) {
			return changes, err
		}
	}

	rows, err = p.primary.Query(ctx, `SELECT idem_expired_partitions()`)
	if err != nil {
		return changes, err
	}
	expired, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return changes, err
	}
	for _, name := range expired {
		ident := pgx.Identifier{name}.Sanitize()
		if _, err := p.primary.Exec(ctx, `ALTER TABLE idempotency_keys DETACH PARTITION `+ident+` CONCURRENTLY`); err != nil {
			if handledElsewhere(err) {
				continue
			}
			return changes, fmt.Errorf("detach %s: %w", name, err)
		}
		if _, err := p.primary.Exec(ctx, `DROP TABLE `+ident); err != nil {
			if handledElsewhere(err) {
				continue
			}
			return changes, fmt.Errorf("drop %s: %w", name, err)
		}
		changes = append(changes, "dropped "+name)
	}
	return changes, nil
}

func handledElsewhere(err error) bool {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return false
	}
	return pgErr.Code == "42P01" || pgErr.Code == "55000"
}

func (p *Postgres) RunPartitionMaintainer(ctx context.Context, every time.Duration, onResult func([]string, error)) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		onResult(p.MaintainPartitions(ctx))
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func (p *Postgres) Prewarm(ctx context.Context) (int, error) {
	pools := []*pgxpool.Pool{p.primary}
	if p.replica != p.primary {
		pools = append(pools, p.replica)
	}
	var (
		mu       sync.Mutex
		wg       sync.WaitGroup
		held     []*pgxpool.Conn
		firstErr error
	)
	for _, pool := range pools {
		for range int(pool.Config().MaxConns) {
			wg.Add(1)
			go func() {
				defer wg.Done()
				c, err := pool.Acquire(ctx)
				mu.Lock()
				defer mu.Unlock()
				if err != nil {
					if firstErr == nil {
						firstErr = err
					}
					return
				}
				held = append(held, c)
			}()
		}
	}
	wg.Wait()
	for _, c := range held {
		c.Release()
	}
	return len(held), firstErr
}

func (p *Postgres) Close() {
	p.primary.Close()
	if p.replica != p.primary {
		p.replica.Close()
	}
}

// Truncate is used by the benchmark to start from a clean state.
func (p *Postgres) Truncate(ctx context.Context) error {
	_, err := p.primary.Exec(ctx, `TRUNCATE images, image_stats, image_tags, idempotency_keys, albums, outbox RESTART IDENTITY`)
	return err
}

func rollback(ctx context.Context, tx pgx.Tx) {
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()
	_ = tx.Rollback(rctx)
}

func (p *Postgres) qctx(ctx context.Context) (context.Context, context.CancelFunc) {
	if p.QueryTimeout <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, p.QueryTimeout)
}

const AddViewsChunk = 500

const imageCols = `i.image_id, i.public_id, i.owner_id, coalesce(i.album_id,0), i.status::text, i.privacy::text,
 i.title, i.description, i.tags, i.size_bytes, i.width, i.height, i.sha256, i.content_type, i.storage_key,
 i.variants, i.version, i.created_at, coalesce(s.view_count,0)`

const fromImages = ` FROM images i LEFT JOIN image_stats s ON s.image_id = i.image_id `

func scanImage(row pgx.Row) (*domain.Image, error) {
	var img domain.Image
	var status, privacy string
	var variants []byte
	err := row.Scan(&img.ImageID, &img.PublicID, &img.OwnerID, &img.AlbumID, &status, &privacy,
		&img.Title, &img.Description, &img.Tags, &img.SizeBytes, &img.Width, &img.Height, &img.SHA256,
		&img.ContentType, &img.StorageKey, &variants, &img.Version, &img.CreatedAt, &img.ViewCount)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domain.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	img.Status, img.Privacy = domain.Status(status), domain.Privacy(privacy)
	if len(variants) > 0 {
		_ = json.Unmarshal(variants, &img.Variants)
	}
	return &img, nil
}

func getImageTx(ctx context.Context, q pgx.Tx, id int64) (*domain.Image, error) {
	return scanImage(q.QueryRow(ctx, `SELECT `+imageCols+fromImages+` WHERE i.image_id=$1`, id))
}

func claimIdemKey(ctx context.Context, tx pgx.Tx, k *domain.IdemKey) (existing int64, dup bool, err error) {
	b := &pgx.Batch{}
	b.Queue(`SELECT pg_advisory_xact_lock(hashtextextended($1::bigint::text || ':' || $2::text, 0))`, k.OwnerID, k.Key)
	b.Queue(`SELECT method, request_hash, resource_id FROM idempotency_keys
		WHERE owner_id=$1 AND idem_key=$2
			AND created_at > now() - interval '24 hours' AND created_at < now() + interval '1 hour'
		ORDER BY created_at DESC LIMIT 1`, k.OwnerID, k.Key)
	br := tx.SendBatch(ctx, b)
	if _, err = br.Exec(); err != nil {
		br.Close()
		return 0, false, err
	}
	var method string
	var hash []byte
	err = br.QueryRow().Scan(&method, &hash, &existing)
	if cerr := br.Close(); err == nil && cerr != nil {
		return 0, false, cerr
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	if method != k.Method || !bytes.Equal(hash, k.RequestHash) {
		return 0, false, domain.ErrIdemMismatch
	}
	return existing, true, nil
}

func recordIdemKey(ctx context.Context, tx pgx.Tx, k *domain.IdemKey, resourceID int64) error {
	_, err := tx.Exec(ctx, `INSERT INTO idempotency_keys(owner_id, idem_key, method, request_hash, resource_id)
		VALUES ($1,$2,$3,$4,$5)`, k.OwnerID, k.Key, k.Method, k.RequestHash, resourceID)
	return err
}

const insertImageSQL = `WITH img AS (
	INSERT INTO images(public_id, owner_id, album_id, status, privacy, title, description, tags,
		size_bytes, sha256, content_type, storage_key, variants)
	VALUES ($1,$2,$3,'PENDING',$4::image_privacy,$5,$6,$7,$8,$9,$10,$11,$12)
	RETURNING image_id, version, created_at
), st AS (
	INSERT INTO image_stats(image_id) SELECT image_id FROM img
), k AS (
	INSERT INTO idempotency_keys(owner_id, idem_key, method, request_hash, resource_id)
	SELECT $13::bigint, $14::text, $15::text, $16::bytea, image_id FROM img WHERE $14::text IS NOT NULL
)
SELECT image_id, version, created_at FROM img`

func (p *Postgres) CreateImage(ctx context.Context, img *domain.Image, idem *domain.IdemKey) (*domain.Image, bool, error) {
	ctx, cancel := p.qctx(ctx)
	defer cancel()
	tx, err := p.primary.Begin(ctx)
	if err != nil {
		return nil, false, err
	}
	defer rollback(ctx, tx)

	var idemOwner, idemKey, idemMethod, idemHash any
	if idem != nil {
		existing, dup, err := claimIdemKey(ctx, tx, idem)
		if err != nil {
			return nil, false, err
		}
		if dup {
			out, err := getImageTx(ctx, tx, existing)
			if err != nil {
				return nil, false, err
			}
			return out, true, tx.Commit(ctx)
		}
		idemOwner, idemKey, idemMethod, idemHash = idem.OwnerID, idem.Key, idem.Method, idem.RequestHash
	}
	variants, _ := json.Marshal(img.Variants)
	var albumID any
	if img.AlbumID != 0 {
		albumID = img.AlbumID
	}
	err = tx.QueryRow(ctx, insertImageSQL,
		img.PublicID, img.OwnerID, albumID, string(img.Privacy), img.Title, img.Description, img.Tags,
		img.SizeBytes, img.SHA256, img.ContentType, img.StorageKey, variants,
		idemOwner, idemKey, idemMethod, idemHash).
		Scan(&img.ImageID, &img.Version, &img.CreatedAt)
	if err != nil {
		return nil, false, err
	}
	img.Status = domain.StatusPending
	return img, false, tx.Commit(ctx)
}

func (p *Postgres) GetImage(ctx context.Context, id int64) (*domain.Image, error) {
	ctx, cancel := p.qctx(ctx)
	defer cancel()
	return scanImage(p.primary.QueryRow(ctx, `SELECT `+imageCols+fromImages+` WHERE i.image_id=$1`, id))
}

func (p *Postgres) UpdateImage(ctx context.Context, id, owner int64, patch domain.Patch, expected int64, idem *domain.IdemKey) (*domain.Image, bool, error) {
	ctx, cancel := p.qctx(ctx)
	defer cancel()
	tx, err := p.primary.Begin(ctx)
	if err != nil {
		return nil, false, err
	}
	defer rollback(ctx, tx)

	if idem != nil {
		_, dup, err := claimIdemKey(ctx, tx, idem)
		if err != nil {
			return nil, false, err
		}
		if dup { // already applied: return current state, do not re-check If-Match
			out, err := getImageTx(ctx, tx, id)
			if err != nil {
				return nil, false, err
			}
			return out, true, tx.Commit(ctx)
		}
	}
	// Row lock + checks.
	var curOwner, curVersion int64
	var status string
	err = tx.QueryRow(ctx, `SELECT owner_id, version, status::text FROM images WHERE image_id=$1 FOR UPDATE`, id).
		Scan(&curOwner, &curVersion, &status)
	if errors.Is(err, pgx.ErrNoRows) || status == string(domain.StatusDeleted) {
		return nil, false, domain.ErrNotFound
	}
	if err != nil {
		return nil, false, err
	}
	if curOwner != owner {
		return nil, false, domain.ErrPermission
	}
	if expected != 0 && expected != curVersion {
		return nil, false, domain.ErrVersionMismatch
	}
	var privacy any
	if patch.Privacy != nil {
		privacy = string(*patch.Privacy)
	}
	var tags any
	if patch.Tags != nil {
		tags = *patch.Tags
	}
	_, err = tx.Exec(ctx, `UPDATE images SET
		title       = coalesce($2, title),
		description = coalesce($3, description),
		privacy     = coalesce($4::image_privacy, privacy),
		album_id    = CASE WHEN $5::bigint IS NULL THEN album_id WHEN $5 = 0 THEN NULL ELSE $5 END,
		tags        = coalesce($6::text[], tags),
		version     = version + 1,
		updated_at  = now()
		WHERE image_id=$1`, id, patch.Title, patch.Description, privacy, patch.AlbumID, tags)
	if err != nil {
		return nil, false, err
	}
	if idem != nil {
		if err = recordIdemKey(ctx, tx, idem, id); err != nil {
			return nil, false, err
		}
	}
	out, err := getImageTx(ctx, tx, id)
	if err != nil {
		return nil, false, err
	}
	return out, false, tx.Commit(ctx)
}

func (p *Postgres) MarkProcessing(ctx context.Context, id, owner int64) (*domain.Image, error) {
	ctx, cancel := p.qctx(ctx)
	defer cancel()
	tx, err := p.primary.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer rollback(ctx, tx)
	var curOwner int64
	var status string
	err = tx.QueryRow(ctx, `SELECT owner_id, status::text FROM images WHERE image_id=$1 FOR UPDATE`, id).Scan(&curOwner, &status)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domain.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if curOwner != owner {
		return nil, domain.ErrPermission
	}
	transitioned := false
	switch domain.Status(status) {
	case domain.StatusPending:
		if _, err = tx.Exec(ctx, `UPDATE images SET status='PROCESSING', updated_at=now() WHERE image_id=$1`, id); err != nil {
			return nil, err
		}
		transitioned = true
	case domain.StatusProcessing, domain.StatusReady:
		// repeated /complete -> same 202, no side effects
	default:
		return nil, domain.ErrBadState
	}
	out, err := getImageTx(ctx, tx, id)
	if err != nil {
		return nil, err
	}
	if transitioned {
		payload, _ := json.Marshal(queue.Job{ImageID: out.ImageID, OwnerID: out.OwnerID, StorageKey: out.StorageKey, Tags: out.Tags, EnqueuedAt: time.Now().UTC()})
		if _, err = tx.Exec(ctx, `INSERT INTO outbox(topic, key, payload) VALUES ($1, $2, $3)`,
			queue.TopicImageUploaded, strconv.FormatInt(out.ImageID, 10), payload); err != nil {
			return nil, err
		}
	}
	return out, tx.Commit(ctx)
}

type OutboxRecord struct {
	ID        int64
	Topic     string
	Key       string
	Payload   []byte
	CreatedAt time.Time
}

func (p *Postgres) ClaimOutbox(ctx context.Context, limit int, publish func([]OutboxRecord) error) (int, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	tx, err := p.primary.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer rollback(ctx, tx)
	rows, err := tx.Query(ctx, `DELETE FROM outbox WHERE id IN (
		SELECT id FROM outbox ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED)
		RETURNING id, topic, key, payload, created_at`, limit)
	if err != nil {
		return 0, err
	}
	recs, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (OutboxRecord, error) {
		var o OutboxRecord
		err := r.Scan(&o.ID, &o.Topic, &o.Key, &o.Payload, &o.CreatedAt)
		return o, err
	})
	if err != nil {
		return 0, err
	}
	if len(recs) == 0 {
		return 0, nil
	}
	if err := publish(recs); err != nil {
		return 0, err
	}
	return len(recs), tx.Commit(ctx)
}

func (p *Postgres) OutboxBacklog(ctx context.Context) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	var n int64
	err := p.primary.QueryRow(ctx, `SELECT count(*) FROM outbox`).Scan(&n)
	return n, err
}

func (p *Postgres) MarkReady(ctx context.Context, id int64, w, h int32, variants []domain.Variant) error {
	ctx, cancel := p.qctx(ctx)
	defer cancel()
	v, _ := json.Marshal(variants)
	_, err := p.primary.Exec(ctx, `UPDATE images SET status='READY', width=$2, height=$3, variants=$4,
		version=version+1, updated_at=now() WHERE image_id=$1 AND status='PROCESSING'`, id, w, h, v)
	return err
}

func (p *Postgres) DeleteImage(ctx context.Context, id, owner int64) error {
	ctx, cancel := p.qctx(ctx)
	defer cancel()
	var curOwner int64
	err := p.primary.QueryRow(ctx, `SELECT owner_id FROM images WHERE image_id=$1`, id).Scan(&curOwner)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.ErrNotFound
	}
	if err != nil {
		return err
	}
	if curOwner != owner {
		return domain.ErrPermission
	}
	_, err = p.primary.Exec(ctx, `UPDATE images SET status='DELETED', version=version+1, updated_at=now()
		WHERE image_id=$1 AND status <> 'DELETED'`, id)
	return err
}

func (p *Postgres) ListByOwner(ctx context.Context, owner int64, includePrivate bool, after *domain.Cursor, limit int) ([]*domain.Image, error) {
	ctx, cancel := p.qctx(ctx)
	defer cancel()
	q := `SELECT ` + imageCols + fromImages + ` WHERE i.owner_id=$1 AND i.status <> 'DELETED'
		AND ($2 OR (i.status='READY' AND i.privacy <> 'PRIVATE'))`
	args := []any{owner, includePrivate}
	if after != nil {
		q += ` AND (i.created_at, i.image_id) < ($3, $4)`
		args = append(args, after.CreatedAt, after.ImageID)
	}
	q += fmt.Sprintf(` ORDER BY i.created_at DESC, i.image_id DESC LIMIT %d`, limit)
	pool := p.replica
	if includePrivate {
		pool = p.primary
	}
	return p.list(ctx, pool, q, args...)
}

func (p *Postgres) ListByTag(ctx context.Context, tag string, after *domain.Cursor, limit int) ([]*domain.Image, error) {
	ctx, cancel := p.qctx(ctx)
	defer cancel()
	q := `SELECT ` + imageCols + ` FROM image_tags t
		JOIN images i ON i.image_id = t.image_id
		LEFT JOIN image_stats s ON s.image_id = i.image_id
		WHERE t.tag = $1 AND i.status='READY' AND i.privacy='PUBLIC'`
	args := []any{tag}
	if after != nil {
		q += ` AND (t.created_at, t.image_id) < ($2, $3)`
		args = append(args, after.CreatedAt, after.ImageID)
	}
	q += fmt.Sprintf(` ORDER BY t.created_at DESC, t.image_id DESC LIMIT %d`, limit)
	return p.list(ctx, p.replica, q, args...)
}

func (p *Postgres) list(ctx context.Context, pool *pgxpool.Pool, q string, args ...any) ([]*domain.Image, error) {
	if pool == p.replica && p.replica != p.primary {
		imgs, tried, err := p.listReplica(ctx, q, args...)
		if tried && err == nil {
			return imgs, nil
		}
		if ctx.Err() != nil {
			return nil, err
		}
		if tried {
			p.ReplicaFallbacks.Add(1)
		}
		pool = p.primary
	}
	return query(ctx, pool, q, args...)
}

func (p *Postgres) listReplica(ctx context.Context, q string, args ...any) ([]*domain.Image, bool, error) {
	var done func(bool)
	if p.ReplicaBreaker != nil {
		d, err := p.ReplicaBreaker.Allow()
		if err != nil {
			return nil, false, err
		}
		done = d
	}
	budget := p.ReplicaBudget
	if dl, ok := ctx.Deadline(); ok && budget > 0 {
		budget = min(budget, time.Until(dl)/2)
	}
	rctx, cancel := ctx, context.CancelFunc(func() {})
	if budget > 0 {
		rctx, cancel = context.WithTimeout(ctx, budget)
	}
	imgs, err := query(rctx, p.replica, q, args...)
	cancel()
	if done != nil {
		done(err != nil && ctx.Err() == nil)
	}
	return imgs, true, err
}

func query(ctx context.Context, pool *pgxpool.Pool, q string, args ...any) ([]*domain.Image, error) {
	rows, err := pool.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*domain.Image
	for rows.Next() {
		img, err := scanImage(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, img)
	}
	return out, rows.Err()
}

func (p *Postgres) AddViews(ctx context.Context, deltas map[int64]int64) error {
	if len(deltas) == 0 {
		return nil
	}
	ids := make([]int64, 0, len(deltas))
	for id := range deltas {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for chunk := range slices.Chunk(ids, AddViewsChunk) {
		ns := make([]int64, len(chunk))
		for i, id := range chunk {
			ns[i] = deltas[id]
		}
		if _, err := p.primary.Exec(ctx, `UPDATE image_stats s SET view_count = s.view_count + d.n
		FROM unnest($1::bigint[], $2::bigint[]) AS d(id, n) WHERE s.image_id = d.id`, chunk, ns); err != nil {
			return err
		}
	}
	return nil
}
