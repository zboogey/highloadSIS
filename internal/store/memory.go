package store

import (
	"bytes"
	"context"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/ybray-almat/imagehost/internal/domain"
)

// Memory is an in-process Store with the same semantics as Postgres.
// Used by unit tests and `-store=memory` (no Docker needed).
type Memory struct {
	mu     sync.Mutex
	nextID int64
	images map[int64]*domain.Image
	idem   map[[2]any]memIdem
}

type memIdem struct {
	method string
	hash   []byte
	id     int64
}

func NewMemory() *Memory {
	return &Memory{images: map[int64]*domain.Image{}, idem: map[[2]any]memIdem{}}
}

func (m *Memory) Close() {}

func clone(i *domain.Image) *domain.Image {
	c := *i
	c.Tags = slices.Clone(i.Tags)
	c.Variants = slices.Clone(i.Variants)
	return &c
}

func (m *Memory) checkIdem(k *domain.IdemKey) (int64, bool, error) {
	if k == nil {
		return 0, false, nil
	}
	e, ok := m.idem[[2]any{k.OwnerID, k.Key}]
	if !ok {
		return 0, false, nil
	}
	if e.method != k.Method || !bytes.Equal(e.hash, k.RequestHash) {
		return 0, false, domain.ErrIdemMismatch
	}
	return e.id, true, nil
}

func (m *Memory) putIdem(k *domain.IdemKey, id int64) {
	if k != nil {
		m.idem[[2]any{k.OwnerID, k.Key}] = memIdem{k.Method, k.RequestHash, id}
	}
}

func (m *Memory) CreateImage(_ context.Context, img *domain.Image, idem *domain.IdemKey) (*domain.Image, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if id, dup, err := m.checkIdem(idem); err != nil || dup {
		if err != nil {
			return nil, false, err
		}
		return clone(m.images[id]), true, nil
	}
	m.nextID++
	c := clone(img)
	c.ImageID, c.Version, c.CreatedAt, c.Status = m.nextID, 1, time.Now().UTC(), domain.StatusPending
	m.images[c.ImageID] = c
	m.putIdem(idem, c.ImageID)
	return clone(c), false, nil
}

func (m *Memory) GetImage(_ context.Context, id int64) (*domain.Image, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	i, ok := m.images[id]
	if !ok {
		return nil, domain.ErrNotFound
	}
	return clone(i), nil
}

func (m *Memory) UpdateImage(_ context.Context, id, owner int64, p domain.Patch, expected int64, idem *domain.IdemKey) (*domain.Image, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, dup, err := m.checkIdem(idem); err != nil || dup {
		if err != nil {
			return nil, false, err
		}
		return clone(m.images[id]), true, nil
	}
	i, ok := m.images[id]
	if !ok || i.Status == domain.StatusDeleted {
		return nil, false, domain.ErrNotFound
	}
	if i.OwnerID != owner {
		return nil, false, domain.ErrPermission
	}
	if expected != 0 && expected != i.Version {
		return nil, false, domain.ErrVersionMismatch
	}
	if p.Title != nil {
		i.Title = *p.Title
	}
	if p.Description != nil {
		i.Description = *p.Description
	}
	if p.Privacy != nil {
		i.Privacy = *p.Privacy
	}
	if p.AlbumID != nil {
		i.AlbumID = *p.AlbumID
	}
	if p.Tags != nil {
		i.Tags = slices.Clone(*p.Tags)
	}
	i.Version++
	m.putIdem(idem, id)
	return clone(i), false, nil
}

func (m *Memory) MarkProcessing(_ context.Context, id, owner int64) (*domain.Image, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	i, ok := m.images[id]
	if !ok {
		return nil, domain.ErrNotFound
	}
	if i.OwnerID != owner {
		return nil, domain.ErrPermission
	}
	switch i.Status {
	case domain.StatusPending:
		i.Status = domain.StatusProcessing
	case domain.StatusProcessing, domain.StatusReady:
	default:
		return nil, domain.ErrBadState
	}
	return clone(i), nil
}

func (m *Memory) MarkReady(_ context.Context, id int64, w, h int32, v []domain.Variant) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if i, ok := m.images[id]; ok && i.Status == domain.StatusProcessing {
		i.Status, i.Width, i.Height, i.Variants = domain.StatusReady, w, h, slices.Clone(v)
		i.Version++
	}
	return nil
}

func (m *Memory) DeleteImage(_ context.Context, id, owner int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	i, ok := m.images[id]
	if !ok {
		return domain.ErrNotFound
	}
	if i.OwnerID != owner {
		return domain.ErrPermission
	}
	if i.Status != domain.StatusDeleted {
		i.Status = domain.StatusDeleted
		i.Version++
	}
	return nil
}

func (m *Memory) page(match func(*domain.Image) bool, after *domain.Cursor, limit int) []*domain.Image {
	m.mu.Lock()
	defer m.mu.Unlock()
	var all []*domain.Image
	for _, i := range m.images {
		if match(i) {
			all = append(all, i)
		}
	}
	sort.Slice(all, func(a, b int) bool {
		if !all[a].CreatedAt.Equal(all[b].CreatedAt) {
			return all[a].CreatedAt.After(all[b].CreatedAt)
		}
		return all[a].ImageID > all[b].ImageID
	})
	var out []*domain.Image
	for _, i := range all {
		if after != nil && !(i.CreatedAt.Before(after.CreatedAt) ||
			(i.CreatedAt.Equal(after.CreatedAt) && i.ImageID < after.ImageID)) {
			continue
		}
		out = append(out, clone(i))
		if len(out) == limit {
			break
		}
	}
	return out
}

func (m *Memory) ListByOwner(_ context.Context, owner int64, includePrivate bool, after *domain.Cursor, limit int) ([]*domain.Image, error) {
	return m.page(func(i *domain.Image) bool {
		return i.OwnerID == owner && i.Status != domain.StatusDeleted &&
			(includePrivate || (i.Status == domain.StatusReady && i.Privacy != domain.PrivacyPrivate))
	}, after, limit), nil
}

func (m *Memory) ListByTag(_ context.Context, tag string, after *domain.Cursor, limit int) ([]*domain.Image, error) {
	return m.page(func(i *domain.Image) bool {
		return i.Status == domain.StatusReady && i.Privacy == domain.PrivacyPublic && slices.Contains(i.Tags, tag)
	}, after, limit), nil
}

func (m *Memory) AddViews(_ context.Context, d map[int64]int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for id, n := range d {
		if i, ok := m.images[id]; ok {
			i.ViewCount += n
		}
	}
	return nil
}

// Count returns non-deleted images of an owner (used by tests to detect duplicates).
func (m *Memory) Count(owner int64) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for _, i := range m.images {
		if i.OwnerID == owner && i.Status != domain.StatusDeleted {
			n++
		}
	}
	return n
}
