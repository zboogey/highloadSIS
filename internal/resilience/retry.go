// Package resilience implements the SIS #2 client-side rules: timeouts and retries.
//
//	overall deadline  — set by the caller (API GW) per call, propagated to the server
//	                    as grpc-timeout / X-Request-Timeout, so the server stops work
//	                    the client no longer waits for.
//	per-try timeout   — each attempt gets min(perTry, remaining); a slow replica
//	                    does not eat the whole budget.
//	retries           — only for retry-safe calls: reads, naturally idempotent writes
//	                    (Complete, Delete) and writes carrying an Idempotency-Key.
//	backoff           — exponential with FULL jitter (AWS Architecture Blog), so
//	                    synchronized clients do not hammer a recovering node together.
//	retry budget      — retries <= 10% of calls (token bucket); under a real outage
//	                    retries stop instead of multiplying load (no retry storm).
package resilience

import (
	"context"
	"math/rand/v2"
	"sync"
	"time"
)

type Policy struct {
	MaxAttempts     int           // total attempts incl. the first
	PerTryTimeout   time.Duration // reads; 0 = only the overall deadline
	WriteTryTimeout time.Duration // writes hit the primary + fsync, so they get more
	BaseBackoff     time.Duration
	MaxBackoff      time.Duration
	Budget          *Budget
}

// DefaultPolicy is tuned for the p99 < 100 ms target from SIS #1:
// reads: 100 ms per try, up to 2 retries inside a 300 ms overall deadline;
// writes: 1 s per try (sync standby commit), overall deadline set by the caller (~3 s).
func DefaultPolicy() Policy {
	return Policy{
		MaxAttempts:     3,
		PerTryTimeout:   100 * time.Millisecond,
		WriteTryTimeout: time.Second,
		BaseBackoff:     10 * time.Millisecond,
		MaxBackoff:      80 * time.Millisecond,
		Budget:          NewBudget(0.1, 10),
	}
}

// Backoff returns the sleep before retry #attempt (1-based): U(0, min(max, base*2^(attempt-1))).
func (p Policy) Backoff(attempt int) time.Duration {
	d := p.BaseBackoff << (attempt - 1)
	if d > p.MaxBackoff || d <= 0 {
		d = p.MaxBackoff
	}
	return time.Duration(rand.Int64N(int64(d) + 1))
}

// tryCtx derives the per-attempt context.
func (p Policy) tryCtx(ctx context.Context, write bool) (context.Context, context.CancelFunc) {
	t := p.PerTryTimeout
	if write {
		t = p.WriteTryTimeout
	}
	if t <= 0 {
		return ctx, func() {}
	}
	if dl, ok := ctx.Deadline(); ok && time.Until(dl) <= t {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, t)
}

// sleep waits for the backoff or returns false if the overall deadline would pass.
func sleep(ctx context.Context, d time.Duration) bool {
	if dl, ok := ctx.Deadline(); ok && time.Until(dl) <= d {
		return false
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// Budget is a token bucket: every call deposits `ratio` tokens, every retry withdraws 1.
// Tokens are kept in milli-units to avoid float drift (0.1*10 must equal exactly 1).
type Budget struct {
	mu         sync.Mutex
	milli      int64
	ratio, max int64
}

func NewBudget(ratio, max float64) *Budget {
	return &Budget{milli: int64(max * 1000), ratio: int64(ratio * 1000), max: int64(max * 1000)}
}

func (b *Budget) Deposit() {
	if b == nil {
		return
	}
	b.mu.Lock()
	b.milli = min(b.max, b.milli+b.ratio)
	b.mu.Unlock()
}

func (b *Budget) Withdraw() bool {
	if b == nil {
		return true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.milli < 1000 {
		return false
	}
	b.milli -= 1000
	return true
}

// Stats are exported so the benchmark can report how many retries happened.
type Stats struct {
	mu                         sync.Mutex
	Calls, Retries, BudgetDeny int64
}

func (s *Stats) add(calls, retries, deny int64) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.Calls += calls
	s.Retries += retries
	s.BudgetDeny += deny
	s.mu.Unlock()
}

func (s *Stats) Snapshot() (calls, retries, deny int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.Calls, s.Retries, s.BudgetDeny
}
