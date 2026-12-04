package resilience

import (
	"context"
	"errors"
	"sync/atomic"
	"time"
)

var ErrBulkheadFull = errors.New("bulkhead full")

type Bulkhead struct {
	Name     string
	sem      chan struct{}
	wait     time.Duration
	rejected atomic.Int64
}

func NewBulkhead(name string, maxConcurrent int, maxWait time.Duration) *Bulkhead {
	return &Bulkhead{Name: name, sem: make(chan struct{}, maxConcurrent), wait: maxWait}
}

func (b *Bulkhead) Acquire(ctx context.Context) (func(), error) {
	if b == nil {
		return func() {}, nil
	}
	select {
	case b.sem <- struct{}{}:
		return b.release, nil
	default:
	}
	t := time.NewTimer(b.wait)
	defer t.Stop()
	select {
	case b.sem <- struct{}{}:
		return b.release, nil
	case <-t.C:
		b.rejected.Add(1)
		return nil, ErrBulkheadFull
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (b *Bulkhead) release() { <-b.sem }

func (b *Bulkhead) InUse() int { return len(b.sem) }

func (b *Bulkhead) Rejected() int64 { return b.rejected.Load() }
