package bus

import (
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

type Stats struct {
	Processed    atomic.Int64
	Retried      atomic.Int64
	DeadLettered atomic.Int64
	Published    atomic.Int64
	RelayErrs    atomic.Int64

	mu  sync.Mutex
	lag []time.Duration
	pos int
}

const lagSamples = 4096

func (s *Stats) ObserveLag(d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.lag) < lagSamples {
		s.lag = append(s.lag, d)
		return
	}
	s.lag[s.pos] = d
	s.pos = (s.pos + 1) % lagSamples
}

type Snapshot struct {
	Processed    int64   `json:"processed"`
	Retried      int64   `json:"retried"`
	DeadLettered int64   `json:"dead_lettered"`
	Published    int64   `json:"relay_published"`
	RelayErrs    int64   `json:"relay_errors"`
	LagP50       float64 `json:"e2e_lag_p50_ms"`
	LagP95       float64 `json:"e2e_lag_p95_ms"`
	LagP99       float64 `json:"e2e_lag_p99_ms"`
	Samples      int     `json:"lag_samples"`
}

func (s *Stats) Snapshot(reset bool) Snapshot {
	s.mu.Lock()
	l := append([]time.Duration(nil), s.lag...)
	if reset {
		s.lag, s.pos = s.lag[:0], 0
	}
	s.mu.Unlock()
	sort.Slice(l, func(i, j int) bool { return l[i] < l[j] })
	pct := func(p float64) float64 {
		if len(l) == 0 {
			return 0
		}
		i := int(p*float64(len(l))) - 1
		if i < 0 {
			i = 0
		}
		return float64(l[i].Microseconds()) / 1000
	}
	return Snapshot{
		Processed: s.Processed.Load(), Retried: s.Retried.Load(), DeadLettered: s.DeadLettered.Load(),
		Published: s.Published.Load(), RelayErrs: s.RelayErrs.Load(),
		LagP50: pct(.50), LagP95: pct(.95), LagP99: pct(.99), Samples: len(l),
	}
}
