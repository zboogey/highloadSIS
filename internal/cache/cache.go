// Package cache is the "Redis (cache + counters)" box of the diagram.
package cache

import (
	"context"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"strconv"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/ybray-almat/imagehost/internal/domain"
	"github.com/ybray-almat/imagehost/internal/resilience"
)

// ErrMiss = key absent. ErrNegative = id is cached as "does not exist" (negative cache 60 s).
var (
	ErrMiss     = errors.New("cache miss")
	ErrNegative = errors.New("negative cache hit")
)

type Cache interface {
	Get(ctx context.Context, id int64) (*domain.Image, error)
	Set(ctx context.Context, img *domain.Image) error
	SetMissing(ctx context.Context, id int64) error
	Del(ctx context.Context, id int64) error
	IncrView(ctx context.Context, id int64) error
	// DrainViews atomically takes accumulated view deltas (counter flush every 1 min).
	DrainViews(ctx context.Context, max int) (map[int64]int64, error)
	GetList(ctx context.Context, key, field string) ([]byte, error)
	SetList(ctx context.Context, key, field string, val []byte, ttl time.Duration) error
	DelLists(ctx context.Context, keys ...string) error
}

func UserListKey(owner int64) string { return "ls:user:" + strconv.FormatInt(owner, 10) }

func TagListKey(tag string) string { return "ls:tag:" + tag }

const (
	TTL         = time.Hour        // SIS #1: TTL 1h ± jitter
	NegativeTTL = 60 * time.Second // SIS #1: negative cache 60 s
)

// jitter spreads expirations ±10% so hot keys don't expire together (stampede).
func jitter(d time.Duration) time.Duration {
	return d + time.Duration((rand.Float64()*0.2-0.1)*float64(d))
}

func key(id int64) string { return "image:" + strconv.FormatInt(id, 10) }

// ---------------- Redis ----------------

type Redis struct {
	c  *redis.Client
	br *resilience.Breaker
	// OpTimeout bounds every Redis call. On timeout the service falls back to
	// PostgreSQL (SIS #1 failure mode "Redis down -> DB alone can serve").
	OpTimeout time.Duration
}

func NewRedis(addr string, opTimeout time.Duration, br *resilience.Breaker) (*Redis, error) {
	c := redis.NewClient(&redis.Options{
		Addr:         addr,
		DialTimeout:  500 * time.Millisecond,
		ReadTimeout:  opTimeout,
		WriteTimeout: opTimeout,
		PoolSize:     64,
		MinIdleConns: 8,
		MaxRetries:   0, // retries are decided by our own policy, not hidden in the driver
	})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := c.Ping(ctx).Err(); err != nil {
		return nil, err
	}
	return &Redis{c: c, br: br, OpTimeout: opTimeout}, nil
}

func (r *Redis) ctx(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, r.OpTimeout)
}

func (r *Redis) guard(ctx context.Context, op func(ctx context.Context) error) error {
	var done func(bool)
	if r.br != nil {
		d, err := r.br.Allow()
		if err != nil {
			return err
		}
		done = d
	}
	cctx, cancel := r.ctx(ctx)
	err := op(cctx)
	cancel()
	if done != nil {
		done(err != nil && !errors.Is(err, redis.Nil) && ctx.Err() == nil)
	}
	return err
}

const negMarker = "-"

func (r *Redis) Get(ctx context.Context, id int64) (*domain.Image, error) {
	var b []byte
	err := r.guard(ctx, func(ctx context.Context) error {
		var err error
		b, err = r.c.Get(ctx, key(id)).Bytes()
		return err
	})
	if errors.Is(err, redis.Nil) {
		return nil, ErrMiss
	}
	if err != nil {
		return nil, err
	}
	if string(b) == negMarker {
		return nil, ErrNegative
	}
	var img domain.Image
	if err := json.Unmarshal(b, &img); err != nil {
		return nil, ErrMiss
	}
	return &img, nil
}

func (r *Redis) Set(ctx context.Context, img *domain.Image) error {
	b, _ := json.Marshal(img)
	return r.guard(ctx, func(ctx context.Context) error {
		return r.c.Set(ctx, key(img.ImageID), b, jitter(TTL)).Err()
	})
}

func (r *Redis) SetMissing(ctx context.Context, id int64) error {
	return r.guard(ctx, func(ctx context.Context) error {
		return r.c.Set(ctx, key(id), negMarker, NegativeTTL).Err()
	})
}

func (r *Redis) Del(ctx context.Context, id int64) error {
	return r.guard(ctx, func(ctx context.Context) error {
		return r.c.Del(ctx, key(id)).Err()
	})
}

func (r *Redis) IncrView(ctx context.Context, id int64) error {
	return r.guard(ctx, func(ctx context.Context) error {
		return r.c.HIncrBy(ctx, "views:pending", strconv.FormatInt(id, 10), 1).Err()
	})
}

func (r *Redis) GetList(ctx context.Context, k, field string) ([]byte, error) {
	var b []byte
	err := r.guard(ctx, func(ctx context.Context) error {
		var err error
		b, err = r.c.HGet(ctx, k, field).Bytes()
		return err
	})
	if errors.Is(err, redis.Nil) {
		return nil, ErrMiss
	}
	return b, err
}

func (r *Redis) SetList(ctx context.Context, k, field string, val []byte, ttl time.Duration) error {
	return r.guard(ctx, func(ctx context.Context) error {
		_, err := r.c.TxPipelined(ctx, func(p redis.Pipeliner) error {
			p.HSet(ctx, k, field, val)
			p.Expire(ctx, k, ttl)
			return nil
		})
		return err
	})
}

func (r *Redis) DelLists(ctx context.Context, keys ...string) error {
	if len(keys) == 0 {
		return nil
	}
	return r.guard(ctx, func(ctx context.Context) error {
		return r.c.Del(ctx, keys...).Err()
	})
}

// DrainViews renames the hash (atomic swap) and reads it, so INCRs that arrive
// during the flush land in a fresh hash and are never lost.
func (r *Redis) DrainViews(ctx context.Context, _ int) (map[int64]int64, error) {
	tmp := "views:flushing:" + strconv.FormatInt(time.Now().UnixNano(), 10)
	if err := r.c.Rename(ctx, "views:pending", tmp).Err(); err != nil {
		if err.Error() == "ERR no such key" {
			return nil, nil
		}
		return nil, err
	}
	m, err := r.c.HGetAll(ctx, tmp).Result()
	if err != nil {
		return nil, err
	}
	out := make(map[int64]int64, len(m))
	for k, v := range m {
		id, _ := strconv.ParseInt(k, 10, 64)
		n, _ := strconv.ParseInt(v, 10, 64)
		out[id] = n
	}
	r.c.Del(ctx, tmp)
	return out, nil
}

func (r *Redis) FlushAll(ctx context.Context) error { return r.c.FlushDB(ctx).Err() }

// ---------------- in-process (tests / -cache=memory) ----------------

type Memory struct {
	mu    sync.Mutex
	items map[int64]memItem
	views map[int64]int64
	lists map[string]map[string]memList
}

type memList struct {
	val []byte
	exp time.Time
}

type memItem struct {
	img *domain.Image
	exp time.Time
}

func NewMemory() *Memory {
	return &Memory{items: map[int64]memItem{}, views: map[int64]int64{}, lists: map[string]map[string]memList{}}
}

func (m *Memory) GetList(_ context.Context, k, field string) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	it, ok := m.lists[k][field]
	if !ok || time.Now().After(it.exp) {
		return nil, ErrMiss
	}
	return it.val, nil
}

func (m *Memory) SetList(_ context.Context, k, field string, val []byte, ttl time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.lists[k] == nil {
		m.lists[k] = map[string]memList{}
	}
	m.lists[k][field] = memList{val: val, exp: time.Now().Add(ttl)}
	return nil
}

func (m *Memory) DelLists(_ context.Context, keys ...string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, k := range keys {
		delete(m.lists, k)
	}
	return nil
}

func (m *Memory) Get(_ context.Context, id int64) (*domain.Image, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	it, ok := m.items[id]
	if !ok || time.Now().After(it.exp) {
		return nil, ErrMiss
	}
	if it.img == nil {
		return nil, ErrNegative
	}
	c := *it.img
	return &c, nil
}

func (m *Memory) Set(_ context.Context, img *domain.Image) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	c := *img
	m.items[img.ImageID] = memItem{&c, time.Now().Add(jitter(TTL))}
	return nil
}

func (m *Memory) SetMissing(_ context.Context, id int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.items[id] = memItem{nil, time.Now().Add(NegativeTTL)}
	return nil
}

func (m *Memory) Del(_ context.Context, id int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.items, id)
	return nil
}

func (m *Memory) IncrView(_ context.Context, id int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.views[id]++
	return nil
}

func (m *Memory) DrainViews(context.Context, int) (map[int64]int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := m.views
	m.views = map[int64]int64{}
	return out, nil
}
