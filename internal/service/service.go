// Package service is the "Image Metadata Service (x3, stateless)" box.
// It is transport-agnostic: gRPC (primary) and REST/JSON (baseline) call the same methods,
// so the benchmark compares only the protocol, not the business logic.
package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"golang.org/x/sync/singleflight"

	"github.com/ybray-almat/imagehost/internal/cache"
	"github.com/ybray-almat/imagehost/internal/domain"
	"github.com/ybray-almat/imagehost/internal/queue"
	"github.com/ybray-almat/imagehost/internal/resilience"
	"github.com/ybray-almat/imagehost/internal/storage"
	"github.com/ybray-almat/imagehost/internal/store"
)

const (
	MaxUploadBytes  = 20 << 20 // 20 MB
	UploadURLTTL    = 15 * time.Minute
	DefaultPageSize = 20
	MaxPageSize     = 100
	MaxTags         = 20
	// MinBudget: if less than this is left of the caller's deadline we fail fast
	// instead of starting a DB query that cannot finish in time.
	MinBudget = 5 * time.Millisecond
)

var allowedTypes = map[string]bool{"image/jpeg": true, "image/png": true, "image/webp": true, "image/gif": true}

type Service struct {
	Store   store.Store
	Cache   cache.Cache
	Queue   queue.Publisher
	Storage storage.Presigner
	Log     *slog.Logger
	Limits  Limits
	Lists   ListCache
	Work    func(storageKey string)
	sf      singleflight.Group
}

type Limits struct {
	Get   *resilience.Bulkhead
	List  *resilience.Bulkhead
	Write *resilience.Bulkhead
}

type ListCache struct {
	Enabled   bool
	UserFresh time.Duration
	TagFresh  time.Duration
	Keep      time.Duration
}

func DefaultListCache() ListCache {
	return ListCache{Enabled: true, UserFresh: 30 * time.Second, TagFresh: 15 * time.Second, Keep: 10 * time.Minute}
}

func enter(ctx context.Context, b *resilience.Bulkhead) (func(), error) {
	release, err := b.Acquire(ctx)
	if errors.Is(err, resilience.ErrBulkheadFull) {
		return nil, fmt.Errorf("%w: %s bulkhead full", domain.ErrOverloaded, b.Name)
	}
	return release, err
}

type CreateInput struct {
	Title       string         `json:"title"`
	Description string         `json:"description"`
	Tags        []string       `json:"tags"`
	Privacy     domain.Privacy `json:"privacy"`
	AlbumID     int64          `json:"album_id"`
	ContentType string         `json:"content_type"`
	SizeBytes   int64          `json:"size_bytes"`
	SHA256      []byte         `json:"sha256"`
}

type CreateResult struct {
	Image     *domain.Image
	UploadURL string
	ExpiresAt time.Time
	ShareURL  string
	Replayed  bool
}

func budget(ctx context.Context) error {
	if dl, ok := ctx.Deadline(); ok && time.Until(dl) < MinBudget {
		return context.DeadlineExceeded
	}
	return ctx.Err()
}

func normTags(tags []string) ([]string, error) {
	if len(tags) > MaxTags {
		return nil, fmt.Errorf("%w: max %d tags", domain.ErrInvalidArgument, MaxTags)
	}
	seen := map[string]bool{}
	out := make([]string, 0, len(tags))
	for _, t := range tags {
		t = strings.ToLower(strings.TrimSpace(t))
		if t == "" || len(t) > 32 {
			return nil, fmt.Errorf("%w: tag must be 1..32 chars", domain.ErrInvalidArgument)
		}
		if !seen[t] {
			seen[t] = true
			out = append(out, t)
		}
	}
	return out, nil
}

func validPrivacy(p domain.Privacy) bool {
	return p == domain.PrivacyPublic || p == domain.PrivacyUnlisted || p == domain.PrivacyPrivate
}

func (s *Service) Create(ctx context.Context, owner int64, idemKey string, in CreateInput) (*CreateResult, error) {
	if owner <= 0 {
		return nil, domain.ErrPermission
	}
	if idemKey == "" || len(idemKey) > 64 {
		return nil, domain.ErrIdemRequired
	}
	if utf8.RuneCountInString(in.Title) > 200 || utf8.RuneCountInString(in.Description) > 2000 {
		return nil, fmt.Errorf("%w: title<=200, description<=2000", domain.ErrInvalidArgument)
	}
	if !allowedTypes[in.ContentType] {
		return nil, fmt.Errorf("%w: unsupported content_type", domain.ErrInvalidArgument)
	}
	if in.SizeBytes <= 0 || in.SizeBytes > MaxUploadBytes {
		return nil, fmt.Errorf("%w: size_bytes must be 1..20MB", domain.ErrInvalidArgument)
	}
	if in.Privacy == "" {
		in.Privacy = domain.PrivacyPublic
	}
	if !validPrivacy(in.Privacy) {
		return nil, fmt.Errorf("%w: privacy", domain.ErrInvalidArgument)
	}
	tags, err := normTags(in.Tags)
	if err != nil {
		return nil, err
	}
	in.Tags = tags
	if err := budget(ctx); err != nil {
		return nil, err
	}

	reqJSON, _ := json.Marshal(in)
	idem := &domain.IdemKey{OwnerID: owner, Key: idemKey, Method: "CreateImage", RequestHash: domain.HashRequest(reqJSON)}
	pub := domain.NewPublicID()
	img := &domain.Image{
		PublicID: pub, OwnerID: owner, AlbumID: in.AlbumID, Privacy: in.Privacy,
		Title: in.Title, Description: in.Description, Tags: in.Tags,
		SizeBytes: in.SizeBytes, SHA256: in.SHA256, ContentType: in.ContentType,
		StorageKey: "u/" + strconv.FormatInt(owner, 10) + "/" + pub,
	}
	release, err := enter(ctx, s.Limits.Write)
	if err != nil {
		return nil, err
	}
	out, replayed, err := s.Store.CreateImage(ctx, img, idem)
	release()
	if err != nil {
		return nil, err
	}
	// Upload URL is re-signed on replay: same object key, fresh expiry.
	url, exp := s.Storage.PresignPut(out.StorageKey, out.ContentType, out.SizeBytes, UploadURLTTL)
	return &CreateResult{Image: out, UploadURL: url, ExpiresAt: exp, ShareURL: s.Storage.ShareURL(out.PublicID), Replayed: replayed}, nil
}

// Complete: client finished the S3 PUT. PENDING -> PROCESSING and enqueue processing.
// Safe to repeat: state machine makes it idempotent, worker is idempotent too.
func (s *Service) Complete(ctx context.Context, owner, id int64) (domain.Status, error) {
	if err := budget(ctx); err != nil {
		return "", err
	}
	release, err := enter(ctx, s.Limits.Write)
	if err != nil {
		return "", err
	}
	img, err := s.Store.MarkProcessing(ctx, id, owner)
	release()
	if err != nil {
		return "", err
	}
	s.invalidate(ctx, id)
	if s.Queue != nil && img.Status == domain.StatusProcessing {
		j := queue.Job{ImageID: id, OwnerID: img.OwnerID, StorageKey: img.StorageKey, Tags: img.Tags, EnqueuedAt: time.Now().UTC()}
		if err := s.Queue.Publish(ctx, j); err != nil {
			return "", fmt.Errorf("%w: %v", domain.ErrUnavailable, err)
		}
	}
	return img.Status, nil
}

// Get is the hot path (~2,000 RPS): Redis cache-aside -> PostgreSQL primary.
func (s *Service) Get(ctx context.Context, viewer, id int64) (*domain.Image, error) {
	if id <= 0 {
		return nil, domain.ErrInvalidArgument
	}
	img, err := s.Cache.Get(ctx, id)
	switch {
	case err == nil:
	case errors.Is(err, cache.ErrNegative):
		return nil, domain.ErrNotFound
	default:
		if !errors.Is(err, cache.ErrMiss) {
			// Redis slow/down: degrade to DB, do not fail the request.
			s.Log.Debug("cache get failed, falling back to db", "err", err)
		}
		if err := budget(ctx); err != nil {
			return nil, err
		}
		// singleflight: N concurrent misses for one hot key -> 1 DB query (stampede protection).
		v, err, _ := s.sf.Do(strconv.FormatInt(id, 10), func() (any, error) {
			release, err := enter(ctx, s.Limits.Get)
			if err != nil {
				return nil, err
			}
			img, err := s.Store.GetImage(ctx, id)
			release()
			if errors.Is(err, domain.ErrNotFound) {
				_ = s.Cache.SetMissing(ctx, id)
				return nil, err
			}
			if err != nil {
				return nil, err
			}
			_ = s.Cache.Set(ctx, img)
			return img, nil
		})
		if err != nil {
			return nil, err
		}
		c := *v.(*domain.Image)
		img = &c
	}
	if !img.VisibleTo(viewer) {
		return nil, domain.ErrNotFound // do not leak existence of private images
	}
	if img.Status == domain.StatusReady {
		_ = s.Cache.IncrView(ctx, id) // eventual counter, best-effort
	}
	return img, nil
}

func (s *Service) Update(ctx context.Context, owner, id int64, p domain.Patch, expectedVersion int64, idemKey string) (*domain.Image, error) {
	if p.Title != nil && utf8.RuneCountInString(*p.Title) > 200 {
		return nil, fmt.Errorf("%w: title<=200", domain.ErrInvalidArgument)
	}
	if p.Description != nil && utf8.RuneCountInString(*p.Description) > 2000 {
		return nil, fmt.Errorf("%w: description<=2000", domain.ErrInvalidArgument)
	}
	if p.Privacy != nil && !validPrivacy(*p.Privacy) {
		return nil, fmt.Errorf("%w: privacy", domain.ErrInvalidArgument)
	}
	if p.Tags != nil {
		t, err := normTags(*p.Tags)
		if err != nil {
			return nil, err
		}
		p.Tags = &t
	}
	if err := budget(ctx); err != nil {
		return nil, err
	}
	var idem *domain.IdemKey
	if idemKey != "" {
		b, _ := json.Marshal(struct {
			ID int64
			V  int64
			P  domain.Patch
		}{id, expectedVersion, p})
		idem = &domain.IdemKey{OwnerID: owner, Key: idemKey, Method: "UpdateImage", RequestHash: domain.HashRequest(b)}
	}
	release, err := enter(ctx, s.Limits.Write)
	if err != nil {
		return nil, err
	}
	img, _, err := s.Store.UpdateImage(ctx, id, owner, p, expectedVersion, idem)
	release()
	if err != nil {
		return nil, err
	}
	s.invalidate(ctx, id) // SIS #1: write -> update DB -> delete key in Redis
	s.invalidateLists(ctx, owner, img.Tags)
	return img, nil
}

func (s *Service) Delete(ctx context.Context, owner, id int64) error {
	if err := budget(ctx); err != nil {
		return err
	}
	release, err := enter(ctx, s.Limits.Write)
	if err != nil {
		return err
	}
	err = s.Store.DeleteImage(ctx, id, owner)
	release()
	if err != nil {
		return err
	}
	s.invalidate(ctx, id)
	s.invalidateLists(ctx, owner, nil)
	return nil
}

func pageSize(n int32) int {
	if n <= 0 {
		return DefaultPageSize
	}
	if n > MaxPageSize {
		return MaxPageSize
	}
	return int(n)
}

func (s *Service) ListUser(ctx context.Context, viewer, user int64, cursor string, size int32) ([]*domain.Image, string, error) {
	cur, err := store.DecodeCursor(cursor)
	if err != nil {
		return nil, "", err
	}
	if err := budget(ctx); err != nil {
		return nil, "", err
	}
	n := pageSize(size)
	load := func() ([]*domain.Image, error) {
		release, err := enter(ctx, s.Limits.List)
		if err != nil {
			return nil, err
		}
		defer release()
		return s.Store.ListByOwner(ctx, user, viewer == user, cur, n)
	}
	var imgs []*domain.Image
	if s.Lists.Enabled && cur == nil && viewer != user {
		imgs, err = s.cachedList(ctx, cache.UserListKey(user), strconv.Itoa(n), s.Lists.UserFresh, load)
	} else {
		imgs, err = load()
	}
	if err != nil {
		return nil, "", err
	}
	return imgs, nextCursor(imgs, n), nil
}

func (s *Service) ListTag(ctx context.Context, tag, cursor string, size int32) ([]*domain.Image, string, error) {
	tag = strings.ToLower(strings.TrimSpace(tag))
	if tag == "" {
		return nil, "", domain.ErrInvalidArgument
	}
	cur, err := store.DecodeCursor(cursor)
	if err != nil {
		return nil, "", err
	}
	if err := budget(ctx); err != nil {
		return nil, "", err
	}
	n := pageSize(size)
	load := func() ([]*domain.Image, error) {
		release, err := enter(ctx, s.Limits.List)
		if err != nil {
			return nil, err
		}
		defer release()
		return s.Store.ListByTag(ctx, tag, cur, n)
	}
	var imgs []*domain.Image
	if s.Lists.Enabled && cur == nil {
		imgs, err = s.cachedList(ctx, cache.TagListKey(tag), strconv.Itoa(n), s.Lists.TagFresh, load)
	} else {
		imgs, err = load()
	}
	if err != nil {
		return nil, "", err
	}
	return imgs, nextCursor(imgs, n), nil
}

func nextCursor(imgs []*domain.Image, n int) string {
	if len(imgs) < n {
		return ""
	}
	return store.EncodeCursor(imgs[len(imgs)-1])
}

type listEnvelope struct {
	At   int64           `json:"at"`
	Imgs []*domain.Image `json:"imgs"`
}

func degradable(err error) bool {
	for _, b := range []error{domain.ErrInvalidArgument, domain.ErrNotFound, domain.ErrPermission} {
		if errors.Is(err, b) {
			return false
		}
	}
	return true
}

func (s *Service) cachedList(ctx context.Context, key, field string, fresh time.Duration, load func() ([]*domain.Image, error)) ([]*domain.Image, error) {
	var stale []*domain.Image
	if b, err := s.Cache.GetList(ctx, key, field); err == nil {
		var env listEnvelope
		if json.Unmarshal(b, &env) == nil {
			if time.Since(time.UnixMilli(env.At)) < fresh {
				return env.Imgs, nil
			}
			stale = env.Imgs
		}
	}
	v, err, _ := s.sf.Do(key+"|"+field, func() (any, error) {
		imgs, err := load()
		if err != nil {
			return nil, err
		}
		b, _ := json.Marshal(listEnvelope{At: time.Now().UnixMilli(), Imgs: imgs})
		_ = s.Cache.SetList(context.WithoutCancel(ctx), key, field, b, s.Lists.Keep)
		return imgs, nil
	})
	if err != nil {
		if stale != nil && degradable(err) {
			s.Log.Warn("serving stale list", "key", key, "err", err)
			return stale, nil
		}
		return nil, err
	}
	return v.([]*domain.Image), nil
}

func (s *Service) invalidateLists(ctx context.Context, owner int64, tags []string) {
	keys := []string{cache.UserListKey(owner)}
	for _, t := range tags {
		keys = append(keys, cache.TagListKey(t))
	}
	if err := s.Cache.DelLists(context.WithoutCancel(ctx), keys...); err != nil {
		s.Log.Warn("list cache invalidate failed", "owner", owner, "err", err)
	}
}

func (s *Service) invalidate(ctx context.Context, id int64) {
	if err := s.Cache.Del(context.WithoutCancel(ctx), id); err != nil {
		s.Log.Warn("cache invalidate failed", "image_id", id, "err", err)
	}
}

// ShareURL / VariantURLs are derived, never stored.
func (s *Service) ShareURL(img *domain.Image) string { return s.Storage.ShareURL(img.PublicID) }

// ProcessJob is the Processing Worker: read original, write variants, mark READY.
// Idempotent: MarkReady only moves PROCESSING -> READY.
func (s *Service) ProcessJob(ctx context.Context, j queue.Job) error {
	if s.Work != nil {
		s.Work(j.StorageKey)
	} else {
		time.Sleep(20 * time.Millisecond)
	}
	variants := []domain.Variant{
		{Name: "thumb", URL: s.Storage.CDNURL(j.StorageKey, "thumb"), Width: 256, Height: 256},
		{Name: "medium", URL: s.Storage.CDNURL(j.StorageKey, "medium"), Width: 1024, Height: 768},
		{Name: "original", URL: s.Storage.CDNURL(j.StorageKey, "original"), Width: 4032, Height: 3024},
	}
	if err := s.Store.MarkReady(ctx, j.ImageID, 4032, 3024, variants); err != nil {
		return err
	}
	s.invalidate(ctx, j.ImageID)
	if j.OwnerID != 0 {
		s.invalidateLists(ctx, j.OwnerID, j.Tags)
	}
	return nil
}

// RunViewFlusher moves view deltas Redis -> image_stats every interval (SIS #1: every 1 min).
func (s *Service) RunViewFlusher(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			d, err := s.Cache.DrainViews(ctx, 10000)
			if err != nil {
				s.Log.Warn("drain views", "err", err)
				continue
			}
			if err := s.Store.AddViews(ctx, d); err != nil {
				s.Log.Warn("flush views", "err", err)
			}
		}
	}
}
