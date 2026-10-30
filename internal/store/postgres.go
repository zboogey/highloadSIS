package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/ybray-almat/imagehost/internal/domain"
	"github.com/ybray-almat/imagehost/migrations"
)

// Postgres implements Store.
//   - primary:  writes + strong per-image reads (GetImage)   — "Strong per image" (SIS #1 NFR 6)
//   - replica:  list queries (user / tag pages), may lag a few ms
type Postgres struct {
	primary *pgxpool.Pool
	replica *pgxpool.Pool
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
	return &Postgres{primary: primary, replica: replica, QueryTimeout: stmtTimeout}, nil
}

func (p *Postgres) Migrate(ctx context.Context) error {
	_, err := p.primary.Exec(ctx, migrations.InitSQL)
	return err
}

func (p *Postgres) Close() {
	p.primary.Close()
	if p.replica != p.primary {
		p.replica.Close()
	}
}

// Truncate is used by the benchmark to start from a clean state.
func (p *Postgres) Truncate(ctx context.Context) error {
	_, err := p.primary.Exec(ctx, `TRUNCATE images, image_stats, idempotency_keys, albums RESTART IDENTITY`)
	return err
}

func (p *Postgres) qctx(ctx context.Context) (context.Context, context.CancelFunc) {
	if p.QueryTimeout <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, p.QueryTimeout)
}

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

// claimIdemKey records the key inside tx. If it already exists, the existing
// row is returned (the INSERT waits on the unique index while a concurrent
// duplicate is still in flight, so two racing retries never both execute).
func claimIdemKey(ctx context.Context, tx pgx.Tx, k *domain.IdemKey) (existing int64, dup bool, err error) {
	tag, err := tx.Exec(ctx, `INSERT INTO idempotency_keys(owner_id, idem_key, method, request_hash, resource_id)
		VALUES ($1,$2,$3,$4,0) ON CONFLICT (owner_id, idem_key) DO NOTHING`, k.OwnerID, k.Key, k.Method, k.RequestHash)
	if err != nil {
		return 0, false, err
	}
	if tag.RowsAffected() == 1 {
		return 0, false, nil
	}
	var method string
	var hash []byte
	err = tx.QueryRow(ctx, `SELECT method, request_hash, resource_id FROM idempotency_keys
		WHERE owner_id=$1 AND idem_key=$2`, k.OwnerID, k.Key).Scan(&method, &hash, &existing)
	if err != nil {
		return 0, false, err
	}
	if method != k.Method || !bytes.Equal(hash, k.RequestHash) {
		return 0, false, domain.ErrIdemMismatch
	}
	return existing, true, nil
}

func (p *Postgres) CreateImage(ctx context.Context, img *domain.Image, idem *domain.IdemKey) (*domain.Image, bool, error) {
	ctx, cancel := p.qctx(ctx)
	defer cancel()
	tx, err := p.primary.Begin(ctx)
	if err != nil {
		return nil, false, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck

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
	}
	variants, _ := json.Marshal(img.Variants)
	var albumID any
	if img.AlbumID != 0 {
		albumID = img.AlbumID
	}
	err = tx.QueryRow(ctx, `INSERT INTO images(public_id, owner_id, album_id, status, privacy, title, description, tags,
		size_bytes, sha256, content_type, storage_key, variants)
		VALUES ($1,$2,$3,'PENDING',$4::image_privacy,$5,$6,$7,$8,$9,$10,$11,$12)
		RETURNING image_id, version, created_at`,
		img.PublicID, img.OwnerID, albumID, string(img.Privacy), img.Title, img.Description, img.Tags,
		img.SizeBytes, img.SHA256, img.ContentType, img.StorageKey, variants).
		Scan(&img.ImageID, &img.Version, &img.CreatedAt)
	if err != nil {
		return nil, false, err
	}
	if _, err = tx.Exec(ctx, `INSERT INTO image_stats(image_id) VALUES ($1)`, img.ImageID); err != nil {
		return nil, false, err
	}
	if idem != nil {
		if _, err = tx.Exec(ctx, `UPDATE idempotency_keys SET resource_id=$3 WHERE owner_id=$1 AND idem_key=$2`,
			idem.OwnerID, idem.Key, img.ImageID); err != nil {
			return nil, false, err
		}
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
	defer tx.Rollback(ctx) //nolint:errcheck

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
		if _, err = tx.Exec(ctx, `UPDATE idempotency_keys SET resource_id=$3 WHERE owner_id=$1 AND idem_key=$2`,
			idem.OwnerID, idem.Key, id); err != nil {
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
	defer tx.Rollback(ctx) //nolint:errcheck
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
	switch domain.Status(status) {
	case domain.StatusPending:
		if _, err = tx.Exec(ctx, `UPDATE images SET status='PROCESSING', updated_at=now() WHERE image_id=$1`, id); err != nil {
			return nil, err
		}
	case domain.StatusProcessing, domain.StatusReady:
		// repeated /complete -> same 202, no side effects
	default:
		return nil, domain.ErrBadState
	}
	out, err := getImageTx(ctx, tx, id)
	if err != nil {
		return nil, err
	}
	return out, tx.Commit(ctx)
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
	return p.list(ctx, q, args...)
}

func (p *Postgres) ListByTag(ctx context.Context, tag string, after *domain.Cursor, limit int) ([]*domain.Image, error) {
	ctx, cancel := p.qctx(ctx)
	defer cancel()
	q := `SELECT ` + imageCols + fromImages + ` WHERE i.tags @> ARRAY[$1]::text[] AND i.status='READY' AND i.privacy='PUBLIC'`
	args := []any{tag}
	if after != nil {
		q += ` AND (i.created_at, i.image_id) < ($2, $3)`
		args = append(args, after.CreatedAt, after.ImageID)
	}
	q += fmt.Sprintf(` ORDER BY i.created_at DESC, i.image_id DESC LIMIT %d`, limit)
	return p.list(ctx, q, args...)
}

func (p *Postgres) list(ctx context.Context, q string, args ...any) ([]*domain.Image, error) {
	rows, err := p.replica.Query(ctx, q, args...)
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
	ns := make([]int64, 0, len(deltas))
	for id, n := range deltas {
		ids = append(ids, id)
		ns = append(ns, n)
	}
	_, err := p.primary.Exec(ctx, `UPDATE image_stats s SET view_count = s.view_count + d.n
		FROM unnest($1::bigint[], $2::bigint[]) AS d(id, n) WHERE s.image_id = d.id`, ids, ns)
	return err
}
