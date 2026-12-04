package resilience

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) add(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

func newTestBreaker() (*Breaker, *clock) {
	c := &clock{t: time.Unix(1000, 0)}
	b := NewBreaker("t", BreakerConfig{Window: 10 * time.Second, MinRequests: 10, FailureRatio: 0.5, OpenFor: 5 * time.Second, HalfOpenMax: 2}, nil)
	b.now = c.now
	b.windowStart = c.now()
	return b, c
}

func call(t *testing.T, b *Breaker, failed bool) error {
	t.Helper()
	done, err := b.Allow()
	if err != nil {
		return err
	}
	done(failed)
	return nil
}

func TestBreakerTripsAndRecovers(t *testing.T) {
	b, c := newTestBreaker()
	for i := 0; i < 9; i++ {
		_ = call(t, b, true)
	}
	if b.State() != StateClosed {
		t.Fatal("must stay closed below MinRequests")
	}
	_ = call(t, b, true)
	if b.State() != StateOpen {
		t.Fatalf("10/10 failures must open, got %s", b.State())
	}
	if err := call(t, b, false); !errors.Is(err, ErrCircuitOpen) {
		t.Fatal("open breaker must reject without calling")
	}
	c.add(5 * time.Second)
	if b.State() != StateHalfOpen {
		t.Fatalf("after OpenFor must be half-open, got %s", b.State())
	}
	d1, err1 := b.Allow()
	d2, err2 := b.Allow()
	_, err3 := b.Allow()
	if err1 != nil || err2 != nil || !errors.Is(err3, ErrCircuitOpen) {
		t.Fatal("half-open must let exactly HalfOpenMax probes through")
	}
	d1(false)
	d2(false)
	if b.State() != StateClosed {
		t.Fatalf("successful probes must close, got %s", b.State())
	}
}

func TestBreakerHalfOpenFailureReopens(t *testing.T) {
	b, c := newTestBreaker()
	for i := 0; i < 10; i++ {
		_ = call(t, b, true)
	}
	c.add(5 * time.Second)
	_ = call(t, b, true)
	if b.State() != StateOpen {
		t.Fatalf("failed probe must reopen, got %s", b.State())
	}
}

func TestBreakerWindowResets(t *testing.T) {
	b, c := newTestBreaker()
	for i := 0; i < 9; i++ {
		_ = call(t, b, true)
	}
	c.add(11 * time.Second)
	for i := 0; i < 9; i++ {
		_ = call(t, b, false)
	}
	_ = call(t, b, true)
	if b.State() != StateClosed {
		t.Fatal("old failures must expire with the window")
	}
}

func TestBulkheadRejectsWhenFull(t *testing.T) {
	bh := NewBulkhead("t", 2, 20*time.Millisecond)
	r1, _ := bh.Acquire(context.Background())
	r2, _ := bh.Acquire(context.Background())
	start := time.Now()
	if _, err := bh.Acquire(context.Background()); !errors.Is(err, ErrBulkheadFull) {
		t.Fatal("third caller must be rejected")
	}
	if time.Since(start) < 20*time.Millisecond {
		t.Fatal("must wait up to maxWait before rejecting")
	}
	go func() { time.Sleep(5 * time.Millisecond); r1() }()
	r3, err := bh.Acquire(context.Background())
	if err != nil {
		t.Fatal("slot freed during wait must be taken")
	}
	r2()
	r3()
	if bh.InUse() != 0 || bh.Rejected() != 1 {
		t.Fatalf("in use %d rejected %d", bh.InUse(), bh.Rejected())
	}
}
