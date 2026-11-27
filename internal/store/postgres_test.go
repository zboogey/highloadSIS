package store_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/url"
	"os"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/ybray-almat/imagehost/internal/domain"
	"github.com/ybray-almat/imagehost/internal/store"
)

func freshDB(t *testing.T) (*store.Postgres, *pgx.Conn) {
	t.Helper()
	base := os.Getenv("TEST_DATABASE_URL")
	if base == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	ctx := context.Background()
	admin, err := pgx.Connect(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	name := fmt.Sprintf("imagehost_test_%d", rand.Uint32())
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	u, _ := url.Parse(base)
	u.Path = "/" + name
	pg, err := store.NewPostgres(ctx, u.String(), "", 8, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := pgx.Connect(ctx, u.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		conn.Close(ctx)
		pg.Close()
		_, _ = admin.Exec(ctx, "DROP DATABASE "+name+" WITH (FORCE)")
		admin.Close(ctx)
	})
	return pg, conn
}

func newImg(owner int64, tags ...string) *domain.Image {
	pub := domain.NewPublicID()
	if tags == nil {
		tags = []string{}
	}
	return &domain.Image{
		PublicID: pub, OwnerID: owner, Privacy: domain.PrivacyPublic, Title: "t", Tags: tags,
		SizeBytes: 10, ContentType: "image/jpeg", StorageKey: "u/" + pub,
	}
}

func idem(owner int64, key string) *domain.IdemKey {
	return &domain.IdemKey{OwnerID: owner, Key: key, Method: "CreateImage", RequestHash: []byte("h")}
}

func tagIDs(t *testing.T, pg *store.Postgres, tag string) []int64 {
	t.Helper()
	imgs, err := pg.ListByTag(context.Background(), tag, nil, 100)
	if err != nil {
		t.Fatal(err)
	}
	ids := make([]int64, 0, len(imgs))
	for _, i := range imgs {
		ids = append(ids, i.ImageID)
	}
	sort.Slice(ids, func(a, b int) bool { return ids[a] < ids[b] })
	return ids
}

func makeReady(t *testing.T, pg *store.Postgres, img *domain.Image) {
	t.Helper()
	ctx := context.Background()
	if _, err := pg.MarkProcessing(ctx, img.ImageID, img.OwnerID); err != nil {
		t.Fatal(err)
	}
	if err := pg.MarkReady(ctx, img.ImageID, 10, 10, nil); err != nil {
		t.Fatal(err)
	}
}

func TestMigrationFromSIS2Schema(t *testing.T) {
	pg, conn := freshDB(t)
	ctx := context.Background()
	if err := pg.MigrateTo(ctx, 1); err != nil {
		t.Fatal(err)
	}
	_, err := conn.Exec(ctx, `
		INSERT INTO images(public_id, owner_id, status, privacy, tags, storage_key)
		VALUES ('aaaaaaaaaa', 1, 'READY', 'PUBLIC', '{cats,city}', 'k1'),
		       ('bbbbbbbbbb', 1, 'READY', 'PRIVATE', '{cats}', 'k2'),
		       ('cccccccccc', 2, 'PENDING', 'PUBLIC', '{cats}', 'k3');
		INSERT INTO idempotency_keys(owner_id, idem_key, method, request_hash, resource_id, created_at)
		VALUES (1, 'fresh', 'CreateImage', 'h', 1, now() - interval '1 hour'),
		       (1, 'stale', 'CreateImage', 'h', 2, now() - interval '3 days')`)
	if err != nil {
		t.Fatal(err)
	}
	if err := pg.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := pg.Migrate(ctx); err != nil {
		t.Fatalf("second migrate must be a no-op: %v", err)
	}
	if got := tagIDs(t, pg, "cats"); len(got) != 1 || got[0] != 1 {
		t.Fatalf("backfill: want [1], got %v", got)
	}
	var partitioned bool
	if err := conn.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_partitioned_table WHERE partrelid='idempotency_keys'::regclass)`).Scan(&partitioned); err != nil || !partitioned {
		t.Fatalf("idempotency_keys must be partitioned: %v %v", partitioned, err)
	}
	var keys []string
	rows, _ := conn.Query(ctx, `SELECT idem_key FROM idempotency_keys ORDER BY 1`)
	keys, err = pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil || len(keys) != 1 || keys[0] != "fresh" {
		t.Fatalf("want only fresh key copied, got %v %v", keys, err)
	}
	var gin bool
	_ = conn.QueryRow(ctx, `SELECT to_regclass('images_tags_gin') IS NOT NULL`).Scan(&gin)
	if gin {
		t.Fatal("GIN index must be dropped")
	}
}

func TestCreateIdempotentAndConcurrent(t *testing.T) {
	pg, conn := freshDB(t)
	ctx := context.Background()
	if err := pg.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	a, replayed, err := pg.CreateImage(ctx, newImg(7, "cats"), idem(7, "k1"))
	if err != nil || replayed {
		t.Fatalf("first create: %v %v", replayed, err)
	}
	b, replayed, err := pg.CreateImage(ctx, newImg(7, "cats"), idem(7, "k1"))
	if err != nil || !replayed || b.ImageID != a.ImageID {
		t.Fatalf("replay: %v %v %d!=%d", replayed, err, b.ImageID, a.ImageID)
	}
	bad := idem(7, "k1")
	bad.RequestHash = []byte("other")
	if _, _, err := pg.CreateImage(ctx, newImg(7), bad); !errors.Is(err, domain.ErrIdemMismatch) {
		t.Fatalf("want ErrIdemMismatch, got %v", err)
	}

	var wg sync.WaitGroup
	ids := make([]int64, 16)
	errs := make([]error, 16)
	for i := range ids {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			out, _, err := pg.CreateImage(ctx, newImg(8), idem(8, "race"))
			errs[i] = err
			if err == nil {
				ids[i] = out.ImageID
			}
		}(i)
	}
	wg.Wait()
	for i := range ids {
		if errs[i] != nil || ids[i] != ids[0] {
			t.Fatalf("racing retries must converge on one image: %v %v", ids, errs)
		}
	}
	var n int
	_ = conn.QueryRow(ctx, `SELECT count(*) FROM images WHERE owner_id=8`).Scan(&n)
	if n != 1 {
		t.Fatalf("want 1 row for owner 8, got %d", n)
	}
	_ = conn.QueryRow(ctx, `SELECT count(*) FROM image_stats`).Scan(&n)
	if n != 2 {
		t.Fatalf("image_stats rows: want 2, got %d", n)
	}
}

func TestTagFeedFollowsImageState(t *testing.T) {
	pg, _ := freshDB(t)
	ctx := context.Background()
	if err := pg.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	img, _, err := pg.CreateImage(ctx, newImg(1, "cats", "city"), idem(1, "a"))
	if err != nil {
		t.Fatal(err)
	}
	if got := tagIDs(t, pg, "cats"); len(got) != 0 {
		t.Fatalf("PENDING must not be in the feed: %v", got)
	}
	makeReady(t, pg, img)
	if got := tagIDs(t, pg, "cats"); len(got) != 1 {
		t.Fatalf("READY+PUBLIC must be in the feed: %v", got)
	}
	newTags := []string{"dogs"}
	if _, _, err := pg.UpdateImage(ctx, img.ImageID, 1, domain.Patch{Tags: &newTags}, 0, nil); err != nil {
		t.Fatal(err)
	}
	if len(tagIDs(t, pg, "cats")) != 0 || len(tagIDs(t, pg, "dogs")) != 1 {
		t.Fatal("retag must move the image between tags")
	}
	title := "renamed"
	if _, _, err := pg.UpdateImage(ctx, img.ImageID, 1, domain.Patch{Title: &title}, 0, nil); err != nil {
		t.Fatal(err)
	}
	if len(tagIDs(t, pg, "dogs")) != 1 {
		t.Fatal("title change must keep the feed row")
	}
	priv := domain.PrivacyPrivate
	if _, _, err := pg.UpdateImage(ctx, img.ImageID, 1, domain.Patch{Privacy: &priv}, 0, nil); err != nil {
		t.Fatal(err)
	}
	if len(tagIDs(t, pg, "dogs")) != 0 {
		t.Fatal("PRIVATE must leave the feed")
	}
	pub := domain.PrivacyPublic
	if _, _, err := pg.UpdateImage(ctx, img.ImageID, 1, domain.Patch{Privacy: &pub}, 0, nil); err != nil {
		t.Fatal(err)
	}
	if err := pg.DeleteImage(ctx, img.ImageID, 1); err != nil {
		t.Fatal(err)
	}
	if len(tagIDs(t, pg, "dogs")) != 0 {
		t.Fatal("DELETED must leave the feed")
	}
}

func TestTagFeedPagination(t *testing.T) {
	pg, _ := freshDB(t)
	ctx := context.Background()
	if err := pg.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	for i := range 45 {
		img, _, err := pg.CreateImage(ctx, newImg(1, "cats"), idem(1, fmt.Sprint("p", i)))
		if err != nil {
			t.Fatal(err)
		}
		makeReady(t, pg, img)
	}
	seen := map[int64]bool{}
	var cur *domain.Cursor
	for page := 0; ; page++ {
		imgs, err := pg.ListByTag(ctx, "cats", cur, 20)
		if err != nil {
			t.Fatal(err)
		}
		for i, img := range imgs {
			if seen[img.ImageID] {
				t.Fatalf("duplicate %d on page %d", img.ImageID, page)
			}
			seen[img.ImageID] = true
			if i > 0 && imgs[i-1].ImageID < img.ImageID && !imgs[i-1].CreatedAt.After(img.CreatedAt) {
				t.Fatal("feed must be ordered newest first")
			}
		}
		if len(imgs) < 20 {
			break
		}
		cur, _ = store.DecodeCursor(store.EncodeCursor(imgs[len(imgs)-1]))
	}
	if len(seen) != 45 {
		t.Fatalf("want 45 images across pages, got %d", len(seen))
	}
}

func TestPartitionMaintenance(t *testing.T) {
	pg, conn := freshDB(t)
	ctx := context.Background()
	if err := pg.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	changes, err := pg.MaintainPartitions(ctx)
	if err != nil || len(changes) != 0 {
		t.Fatalf("maintenance right after migrate must be a no-op: %v %v", changes, err)
	}
	old := time.Now().UTC().AddDate(0, 0, -5).Format("20060102")
	_, err = conn.Exec(ctx, fmt.Sprintf(`CREATE TABLE idempotency_keys_p%s PARTITION OF idempotency_keys
		FOR VALUES FROM ('%s 00:00+00') TO ('%s 23:59:59+00');
		INSERT INTO idempotency_keys(owner_id, idem_key, method, request_hash, resource_id, created_at)
		VALUES (1, 'old', 'CreateImage', 'h', 1, '%s 12:00+00')`, old, old, old, old))
	if err != nil {
		t.Fatal(err)
	}
	changes, err = pg.MaintainPartitions(ctx)
	if err != nil || len(changes) != 1 || changes[0] != "dropped idempotency_keys_p"+old {
		t.Fatalf("want old partition dropped, got %v %v", changes, err)
	}
	old2 := time.Now().UTC().AddDate(0, 0, -6).Format("20060102")
	_, err = conn.Exec(ctx, fmt.Sprintf(`CREATE TABLE idempotency_keys_p%s PARTITION OF idempotency_keys
		FOR VALUES FROM ('%s 00:00+00') TO ('%s 23:59:59+00')`, old2, old2, old2))
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	errs := make([]error, 4)
	for i := range errs {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, errs[i] = pg.MaintainPartitions(ctx)
		}(i)
	}
	wg.Wait()
	for _, e := range errs {
		if e != nil {
			t.Fatalf("concurrent maintenance from several instances must not fail: %v", e)
		}
	}
	var n int
	_ = conn.QueryRow(ctx, `SELECT count(*) FROM pg_inherits WHERE inhparent='idempotency_keys'::regclass`).Scan(&n)
	if n != 9 {
		t.Fatalf("want yesterday + today + 7 days ahead = 9 partitions, got %d", n)
	}
}
