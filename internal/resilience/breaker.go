package resilience

import (
	"errors"
	"sync"
	"time"
)

var ErrCircuitOpen = errors.New("circuit open")

type State int

const (
	StateClosed State = iota
	StateOpen
	StateHalfOpen
)

func (s State) String() string {
	switch s {
	case StateOpen:
		return "open"
	case StateHalfOpen:
		return "half-open"
	default:
		return "closed"
	}
}

type BreakerConfig struct {
	Window       time.Duration
	MinRequests  int
	FailureRatio float64
	OpenFor      time.Duration
	HalfOpenMax  int
}

func DefaultBreakerConfig() BreakerConfig {
	return BreakerConfig{
		Window:       10 * time.Second,
		MinRequests:  20,
		FailureRatio: 0.5,
		OpenFor:      5 * time.Second,
		HalfOpenMax:  3,
	}
}

type Breaker struct {
	Name     string
	cfg      BreakerConfig
	now      func() time.Time
	onChange func(name string, from, to State)

	mu          sync.Mutex
	state       State
	windowStart time.Time
	total       int
	failures    int
	openedAt    time.Time
	probes      int
	probeOK     int
}

func NewBreaker(name string, cfg BreakerConfig, onChange func(name string, from, to State)) *Breaker {
	return &Breaker{Name: name, cfg: cfg, now: time.Now, onChange: onChange}
}

func (b *Breaker) State() State {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.tick()
	return b.state
}

func (b *Breaker) Allow() (func(failed bool), error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.tick()
	switch b.state {
	case StateOpen:
		return nil, ErrCircuitOpen
	case StateHalfOpen:
		if b.probes >= b.cfg.HalfOpenMax {
			return nil, ErrCircuitOpen
		}
		b.probes++
		return b.doneHalfOpen, nil
	}
	return b.doneClosed, nil
}

func (b *Breaker) tick() {
	now := b.now()
	switch b.state {
	case StateOpen:
		if now.Sub(b.openedAt) >= b.cfg.OpenFor {
			b.set(StateHalfOpen)
			b.probes, b.probeOK = 0, 0
		}
	case StateClosed:
		if now.Sub(b.windowStart) >= b.cfg.Window {
			b.windowStart, b.total, b.failures = now, 0, 0
		}
	}
}

func (b *Breaker) doneClosed(failed bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state != StateClosed {
		return
	}
	b.total++
	if failed {
		b.failures++
	}
	if b.total >= b.cfg.MinRequests && float64(b.failures)/float64(b.total) >= b.cfg.FailureRatio {
		b.trip()
	}
}

func (b *Breaker) doneHalfOpen(failed bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state != StateHalfOpen {
		return
	}
	if failed {
		b.trip()
		return
	}
	b.probeOK++
	if b.probeOK >= b.cfg.HalfOpenMax {
		b.set(StateClosed)
		b.windowStart, b.total, b.failures = b.now(), 0, 0
	}
}

func (b *Breaker) trip() {
	b.set(StateOpen)
	b.openedAt = b.now()
}

func (b *Breaker) set(s State) {
	if b.state == s {
		return
	}
	from := b.state
	b.state = s
	if b.onChange != nil {
		go b.onChange(b.Name, from, s)
	}
}
