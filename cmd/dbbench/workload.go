package main

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ybray-almat/imagehost/internal/domain"
)

var vocab = func() []string {
	v := []string{
		"nature", "city", "cats", "food", "travel", "art", "night", "mountains", "street", "portrait",
		"almaty", "sunset", "sea", "dogs", "architecture", "winter", "summer", "flowers", "cars", "music",
		"people", "sky", "forest", "beach", "snow", "macro", "bw", "film", "drone", "sport",
		"coffee", "books", "kids", "wedding", "fashion", "abstract", "minimal", "retro", "neon", "rain",
	}
	for i := 1; i <= 260; i++ {
		v = append(v, fmt.Sprintf("tag%d", i))
	}
	return v
}()

func skewTag(r *rand.Rand) string {
	return vocab[int(math.Floor(300*math.Pow(r.Float64(), 2.5)))]
}

func skewOwner(r *rand.Rand, users int) int64 {
	return 1 + int64(math.Floor(float64(users)*math.Pow(r.Float64(), 3)))
}

type recorder struct {
	mu     sync.Mutex
	lat    map[string][]time.Duration
	errs   map[string]int
	kinds  map[string]int
	sample map[string]string
	from   time.Time
	to     time.Time
	label  func(op string, at time.Time) string
}

func newRecorder(from, to time.Time) *recorder {
	return &recorder{lat: map[string][]time.Duration{}, errs: map[string]int{}, kinds: map[string]int{}, sample: map[string]string{}, from: from, to: to}
}

func (r *recorder) add(op string, at time.Time, d time.Duration, err error) {
	if at.Before(r.from) || !at.Before(r.to) {
		return
	}
	if r.label != nil {
		op = r.label(op, at)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if err != nil {
		r.errs[op]++
		r.kinds[errKind(err)]++
		if _, ok := r.sample[op]; !ok {
			r.sample[op] = err.Error()
		}
		return
	}
	r.lat[op] = append(r.lat[op], d)
}

type OpStats struct {
	Op       string  `json:"op"`
	Count    int     `json:"count"`
	Errors   int     `json:"errors"`
	RPS      float64 `json:"rps"`
	P50      float64 `json:"p50_ms"`
	P95      float64 `json:"p95_ms"`
	P99      float64 `json:"p99_ms"`
	Max      float64 `json:"max_ms"`
	ErrorMsg string  `json:"error_sample,omitempty"`
}

func errKind(err error) string {
	m := err.Error()
	switch {
	case strings.Contains(m, "53300") || strings.Contains(m, "too many clients") || strings.Contains(m, "remaining connection slots"):
		return "too_many_clients"
	case strings.Contains(m, "57014") || strings.Contains(m, "deadline exceeded") || strings.Contains(m, "timeout"):
		return "timeout"
	default:
		return "other"
	}
}

func (r *recorder) errorKinds() map[string]int {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make(map[string]int, len(r.kinds))
	for k, v := range r.kinds {
		out[k] = v
	}
	return out
}

func ms(d time.Duration) float64 { return math.Round(float64(d.Microseconds())/10) / 100 }

func pct(s []time.Duration, p float64) time.Duration {
	if len(s) == 0 {
		return 0
	}
	i := int(math.Ceil(p*float64(len(s)))) - 1
	if i < 0 {
		i = 0
	}
	return s[i]
}

func (r *recorder) stats() []OpStats {
	r.mu.Lock()
	defer r.mu.Unlock()
	secs := r.to.Sub(r.from).Seconds()
	names := map[string]bool{}
	for k := range r.lat {
		names[k] = true
	}
	for k := range r.errs {
		names[k] = true
	}
	var out []OpStats
	for name := range names {
		s := append([]time.Duration(nil), r.lat[name]...)
		sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
		st := OpStats{Op: name, Count: len(s), Errors: r.errs[name], RPS: math.Round(float64(len(s))/secs*10) / 10, ErrorMsg: r.sample[name]}
		if len(s) > 0 {
			st.P50, st.P95, st.P99, st.Max = ms(pct(s, .50)), ms(pct(s, .95)), ms(pct(s, .99)), ms(s[len(s)-1])
		}
		out = append(out, st)
	}
	sort.Slice(out, func(i, j int) bool { return opOrder(out[i].Op) < opOrder(out[j].Op) })
	return out
}

func opOrder(op string) int {
	for i, o := range []string{"get", "list_owner", "list_tag", "create", "complete", "flush"} {
		if strings.HasPrefix(op, o) {
			return i
		}
	}
	return 99
}

func median(xs []float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	s := append([]float64(nil), xs...)
	sort.Float64s(s)
	return s[len(s)/2]
}

func medianStats(runs [][]OpStats) []OpStats {
	by := map[string][]OpStats{}
	var order []string
	for _, run := range runs {
		for _, s := range run {
			if _, ok := by[s.Op]; !ok {
				order = append(order, s.Op)
			}
			by[s.Op] = append(by[s.Op], s)
		}
	}
	sort.Slice(order, func(i, j int) bool { return opOrder(order[i]) < opOrder(order[j]) })
	var out []OpStats
	for _, op := range order {
		ss := by[op]
		pick := func(f func(OpStats) float64) float64 {
			v := make([]float64, len(ss))
			for i, s := range ss {
				v[i] = f(s)
			}
			return median(v)
		}
		m := OpStats{
			Op:     op,
			Count:  int(pick(func(s OpStats) float64 { return float64(s.Count) })),
			Errors: int(pick(func(s OpStats) float64 { return float64(s.Errors) })),
			RPS:    pick(func(s OpStats) float64 { return s.RPS }),
			P50:    pick(func(s OpStats) float64 { return s.P50 }),
			P95:    pick(func(s OpStats) float64 { return s.P95 }),
			P99:    pick(func(s OpStats) float64 { return s.P99 }),
			Max:    pick(func(s OpStats) float64 { return s.Max }),
		}
		for _, s := range ss {
			if s.ErrorMsg != "" {
				m.ErrorMsg = s.ErrorMsg
				break
			}
		}
		out = append(out, m)
	}
	return out
}

type load struct {
	Name      string  `json:"name"`
	Get       float64 `json:"get_rps"`
	ListOwner float64 `json:"list_owner_rps"`
	ListTag   float64 `json:"list_tag_rps"`
	Create    float64 `json:"create_rps"`
}

type actor struct {
	c      *config
	stores []dbStore
	rr     atomic.Uint64
	seq    atomic.Int64
	run    string
}

func (a *actor) st() dbStore { return a.stores[a.rr.Add(1)%uint64(len(a.stores))] }

func deepCursor(r *rand.Rand) *domain.Cursor {
	return &domain.Cursor{CreatedAt: time.Now().Add(-time.Duration(r.Float64() * float64(300*24*time.Hour))), ImageID: math.MaxInt64}
}

func (a *actor) get(ctx context.Context, r *rand.Rand) error {
	_, err := a.st().GetImage(ctx, 1+r.Int64N(int64(a.c.rows)))
	if errors.Is(err, domain.ErrNotFound) {
		return nil
	}
	return err
}

func (a *actor) listOwner(ctx context.Context, r *rand.Rand) error {
	owner := skewOwner(r, a.c.users)
	var cur *domain.Cursor
	if r.Float64() < 0.2 {
		cur = deepCursor(r)
	}
	_, err := a.st().ListByOwner(ctx, owner, r.Float64() < 0.2, cur, 20)
	return err
}

func (a *actor) listTag(ctx context.Context, r *rand.Rand) error {
	var cur *domain.Cursor
	if r.Float64() < 0.2 {
		cur = deepCursor(r)
	}
	_, err := a.st().ListByTag(ctx, skewTag(r), cur, 20)
	return err
}

func (a *actor) create(ctx context.Context, r *rand.Rand) (*domain.Image, error) {
	owner := skewOwner(r, a.c.users)
	n := a.seq.Add(1)
	tags := map[string]bool{}
	for range 1 + r.IntN(4) {
		tags[skewTag(r)] = true
	}
	tl := make([]string, 0, len(tags))
	for t := range tags {
		tl = append(tl, t)
	}
	pub := domain.NewPublicID()
	img := &domain.Image{
		PublicID: pub, OwnerID: owner, Privacy: domain.PrivacyPublic,
		Title:       fmt.Sprintf("Bench upload %d", n),
		Description: "Shot on a phone, golden hour. Mountains and city lights.",
		Tags:        tl, SizeBytes: 1_500_000, ContentType: "image/jpeg",
		StorageKey: fmt.Sprintf("u/%d/%s", owner, pub),
	}
	key := fmt.Sprintf("%s-%d-%d", a.run, n, r.Int64())
	idem := &domain.IdemKey{OwnerID: owner, Key: key[:min(len(key), 64)], Method: "CreateImage", RequestHash: []byte(key)}
	out, _, err := a.st().CreateImage(ctx, img, idem)
	return out, err
}

var variants = []domain.Variant{
	{Name: "thumb", URL: "https://cdn/x/thumb", Width: 256, Height: 256},
	{Name: "medium", URL: "https://cdn/x/medium", Width: 1024, Height: 768},
	{Name: "original", URL: "https://cdn/x/original", Width: 4032, Height: 3024},
}

func (a *actor) complete(ctx context.Context, img *domain.Image) error {
	st := a.st()
	if _, err := st.MarkProcessing(ctx, img.ImageID, img.OwnerID); err != nil {
		return err
	}
	return st.MarkReady(ctx, img.ImageID, 4032, 3024, variants)
}

func (a *actor) flushViews(ctx context.Context, r *rand.Rand, n int) error {
	d := make(map[int64]int64, n)
	for len(d) < n {
		d[1+r.Int64N(int64(a.c.rows))] += 1 + r.Int64N(20)
	}
	return a.st().AddViews(ctx, d)
}

type job struct {
	op string
	at time.Time
}

func runOpenLoop(ctx context.Context, a *actor, l load, warmup, dur time.Duration, label func(string, time.Time) string, extra func(context.Context, *recorder)) ([]OpStats, map[string]int) {
	start := time.Now()
	from, to := start.Add(warmup), start.Add(warmup+dur)
	rec := newRecorder(from, to)
	rec.label = label
	jobs := make(chan job, 200_000)
	var gens sync.WaitGroup
	gen := func(op string, rate float64) {
		if rate <= 0 {
			return
		}
		gens.Add(1)
		go func() {
			defer gens.Done()
			interval := time.Duration(float64(time.Second) / rate)
			next := start
			for next.Before(to) {
				if d := time.Until(next); d > 0 {
					time.Sleep(d)
				}
				jobs <- job{op, next}
				next = next.Add(interval)
			}
		}()
	}
	gen("get", l.Get)
	gen("list_owner", l.ListOwner)
	gen("list_tag", l.ListTag)
	gen("create", l.Create)

	var workers sync.WaitGroup
	for w := range 512 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			r := rand.New(rand.NewPCG(uint64(w), uint64(time.Now().UnixNano())))
			for j := range jobs {
				jctx, cancel := context.WithTimeout(ctx, 2*time.Second)
				var err error
				switch j.op {
				case "get":
					err = a.get(jctx, r)
				case "list_owner":
					err = a.listOwner(jctx, r)
				case "list_tag":
					err = a.listTag(jctx, r)
				case "create":
					var img *domain.Image
					img, err = a.create(jctx, r)
					if err == nil {
						rec.add("create", j.at, time.Since(j.at), nil)
						t := time.Now()
						cerr := a.complete(jctx, img)
						rec.add("complete", j.at, time.Since(t), cerr)
						cancel()
						continue
					}
				}
				rec.add(j.op, j.at, time.Since(j.at), err)
				cancel()
			}
		}()
	}
	ectx, ecancel := context.WithDeadline(ctx, to)
	extraDone := make(chan struct{})
	go func() {
		defer close(extraDone)
		if extra != nil {
			extra(ectx, rec)
		}
	}()
	gens.Wait()
	close(jobs)
	workers.Wait()
	ecancel()
	<-extraDone
	return rec.stats(), rec.errorKinds()
}

func runClosedLoop(ctx context.Context, a *actor, concurrency int, warmup, dur time.Duration) ([]OpStats, map[string]int) {
	start := time.Now()
	from, to := start.Add(warmup), start.Add(warmup+dur)
	rec := newRecorder(from, to)
	var wg sync.WaitGroup
	for w := range concurrency {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := rand.New(rand.NewPCG(uint64(w), uint64(time.Now().UnixNano())))
			for time.Now().Before(to) {
				t := time.Now()
				jctx, cancel := context.WithTimeout(ctx, 2*time.Second)
				var err error
				op := "get"
				switch x := r.Float64(); {
				case x < 0.7:
					err = a.get(jctx, r)
				case x < 0.9:
					op = "list_owner"
					err = a.listOwner(jctx, r)
				default:
					op = "list_tag"
					err = a.listTag(jctx, r)
				}
				cancel()
				rec.add(op, t, time.Since(t), err)
				if err != nil {
					time.Sleep(10 * time.Millisecond)
				}
			}
		}()
	}
	wg.Wait()
	return rec.stats(), rec.errorKinds()
}
