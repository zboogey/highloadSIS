package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/ybray-almat/imagehost/internal/domain"
	"github.com/ybray-almat/imagehost/internal/resilience"
)

type Guarded struct {
	Store
	Primary *resilience.Breaker
}

var businessErrs = []error{
	domain.ErrNotFound, domain.ErrInvalidArgument, domain.ErrPermission, domain.ErrVersionMismatch,
	domain.ErrBadState, domain.ErrIdemMismatch, domain.ErrIdemRequired,
}

func infraFailure(ctx context.Context, err error) bool {
	if err == nil || ctx.Err() != nil || errors.Is(err, context.Canceled) {
		return false
	}
	for _, b := range businessErrs {
		if errors.Is(err, b) {
			return false
		}
	}
	return true
}

func guard[T any](ctx context.Context, br *resilience.Breaker, fn func() (T, error)) (T, error) {
	var zero T
	if br == nil {
		return fn()
	}
	done, err := br.Allow()
	if err != nil {
		return zero, fmt.Errorf("%w: postgres %s circuit open", domain.ErrUnavailable, br.Name)
	}
	v, err := fn()
	done(infraFailure(ctx, err))
	return v, err
}

func (g *Guarded) CreateImage(ctx context.Context, img *domain.Image, idem *domain.IdemKey) (*domain.Image, bool, error) {
	var replayed bool
	out, err := guard(ctx, g.Primary, func() (*domain.Image, error) {
		o, r, err := g.Store.CreateImage(ctx, img, idem)
		replayed = r
		return o, err
	})
	return out, replayed, err
}

func (g *Guarded) GetImage(ctx context.Context, id int64) (*domain.Image, error) {
	return guard(ctx, g.Primary, func() (*domain.Image, error) { return g.Store.GetImage(ctx, id) })
}

func (g *Guarded) UpdateImage(ctx context.Context, id, owner int64, p domain.Patch, v int64, idem *domain.IdemKey) (*domain.Image, bool, error) {
	var replayed bool
	out, err := guard(ctx, g.Primary, func() (*domain.Image, error) {
		o, r, err := g.Store.UpdateImage(ctx, id, owner, p, v, idem)
		replayed = r
		return o, err
	})
	return out, replayed, err
}

func (g *Guarded) MarkProcessing(ctx context.Context, id, owner int64) (*domain.Image, error) {
	return guard(ctx, g.Primary, func() (*domain.Image, error) { return g.Store.MarkProcessing(ctx, id, owner) })
}

func (g *Guarded) MarkReady(ctx context.Context, id int64, w, h int32, variants []domain.Variant) error {
	_, err := guard(ctx, g.Primary, func() (struct{}, error) {
		return struct{}{}, g.Store.MarkReady(ctx, id, w, h, variants)
	})
	return err
}

func (g *Guarded) DeleteImage(ctx context.Context, id, owner int64) error {
	_, err := guard(ctx, g.Primary, func() (struct{}, error) { return struct{}{}, g.Store.DeleteImage(ctx, id, owner) })
	return err
}

func (g *Guarded) ListByOwner(ctx context.Context, owner int64, includePrivate bool, after *domain.Cursor, limit int) ([]*domain.Image, error) {
	return guard(ctx, g.Primary, func() ([]*domain.Image, error) {
		return g.Store.ListByOwner(ctx, owner, includePrivate, after, limit)
	})
}

func (g *Guarded) ListByTag(ctx context.Context, tag string, after *domain.Cursor, limit int) ([]*domain.Image, error) {
	return guard(ctx, g.Primary, func() ([]*domain.Image, error) { return g.Store.ListByTag(ctx, tag, after, limit) })
}

func (g *Guarded) AddViews(ctx context.Context, deltas map[int64]int64) error {
	_, err := guard(ctx, g.Primary, func() (struct{}, error) { return struct{}{}, g.Store.AddViews(ctx, deltas) })
	return err
}
