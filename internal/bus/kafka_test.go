package bus_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/ybray-almat/imagehost/internal/bus"
	"github.com/ybray-almat/imagehost/internal/queue"
	"github.com/ybray-almat/imagehost/internal/resilience"
	"github.com/ybray-almat/imagehost/internal/store"
)

func setup(t *testing.T) (*store.Postgres, *pgx.Conn, []string) {
	t.Helper()
	base, brokers := os.Getenv("TEST_DATABASE_URL"), os.Getenv("TEST_KAFKA_BROKERS")
	if base == "" || brokers == "" {
		t.Skip("TEST_DATABASE_URL and TEST_KAFKA_BROKERS not set")
	}
	ctx := context.Background()
	admin, err := pgx.Connect(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	name := fmt.Sprintf("imagehost_bus_%d", rand.Uint32())
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	u, _ := url.Parse(base)
	u.Path = "/" + name
	pg, err := store.NewPostgres(ctx, u.String(), "", 4, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := pg.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	conn, err := pgx.Connect(ctx, u.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		conn.Close(ctx)
		pg.Close()
		_, _ = admin.Exec(ctx, "DROP DATABASE "+name+" WITH (FORCE)")
		admin.Close(ctx)
	})
	return pg, conn, strings.Split(brokers, ",")
}

type collector struct {
	mu   sync.Mutex
	seen map[int64]int
	fail map[int64]bool
}

func (c *collector) handle(_ context.Context, j queue.Job) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seen[j.ImageID]++
	if c.fail[j.ImageID] {
		return fmt.Errorf("simulated processing failure for %d", j.ImageID)
	}
	return nil
}

func (c *collector) count(id int64) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.seen[id]
}

func TestOutboxRelayConsumerAndDLQ(t *testing.T) {
	pg, conn, brokers := setup(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	suffix := rand.Uint32()
	topic := fmt.Sprintf("test.uploaded.%d", suffix)
	dlq := topic + ".dlq"

	prod, err := bus.NewProducer(brokers, "test-relay")
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	if err := bus.EnsureTopics(ctx, prod, 3, topic, dlq); err != nil {
		t.Fatal(err)
	}

	for id := int64(1); id <= 20; id++ {
		b, _ := json.Marshal(queue.Job{ImageID: id, OwnerID: 1, EnqueuedAt: time.Now()})
		if _, err := conn.Exec(ctx, `INSERT INTO outbox(topic, key, payload) VALUES ($1, $2, $3)`, topic, fmt.Sprint(id), b); err != nil {
			t.Fatal(err)
		}
	}

	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	stats := &bus.Stats{}
	go (&bus.Relay{PG: pg, Client: prod, Log: log, Stats: stats, Batch: 7, Idle: 20 * time.Millisecond,
		Breaker: resilience.NewBreaker("t", resilience.DefaultBreakerConfig(), nil)}).Run(ctx)

	col := &collector{seen: map[int64]int{}, fail: map[int64]bool{13: true}}
	cl, err := bus.NewConsumerClient(brokers, "test-consumer", fmt.Sprintf("test-group-%d", suffix), topic)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	go (&bus.Consumer{Client: cl, DLQTopic: dlq, Handler: col.handle, Log: log, Stats: stats,
		Concurrency: 4, MaxAttempts: 2, JobTimeout: time.Second}).Run(ctx)

	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if s := stats.Snapshot(false); s.Processed == 19 && s.DeadLettered == 1 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	s := stats.Snapshot(false)
	if s.Processed != 19 || s.DeadLettered != 1 || s.Published != 20 {
		t.Fatalf("want 20 published, 19 processed, 1 dead-lettered; got %+v", s)
	}
	if col.count(13) != 2 {
		t.Fatalf("failing job must be attempted MaxAttempts=2 times, got %d", col.count(13))
	}
	if n, _ := pg.OutboxBacklog(ctx); n != 0 {
		t.Fatalf("outbox must be drained, backlog %d", n)
	}

	dl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(dlq), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer dl.Close()
	pctx, pcancel := context.WithTimeout(ctx, 10*time.Second)
	defer pcancel()
	recs := dl.PollFetches(pctx).Records()
	if len(recs) != 1 || string(recs[0].Key) != "13" {
		t.Fatalf("DLQ must hold exactly job 13, got %d records", len(recs))
	}
	headers := map[string]string{}
	for _, h := range recs[0].Headers {
		headers[h.Key] = string(h.Value)
	}
	if headers["attempts"] != "2" || !strings.Contains(headers["error"], "simulated") {
		t.Fatalf("DLQ headers must carry attempts and error, got %v", headers)
	}
}

func TestRelayKeepsRowsWhenKafkaIsDown(t *testing.T) {
	pg, conn, _ := setup(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if _, err := conn.Exec(ctx, `INSERT INTO outbox(topic, key, payload) VALUES ('x', '1', '{}')`); err != nil {
		t.Fatal(err)
	}
	dead, err := kgo.NewClient(kgo.SeedBrokers("127.0.0.1:1"), kgo.RetryTimeout(500*time.Millisecond), kgo.DialTimeout(200*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer dead.Close()
	_, err = pg.ClaimOutbox(ctx, 10, func(recs []store.OutboxRecord) error {
		out := make([]*kgo.Record, len(recs))
		for i, o := range recs {
			out[i] = &kgo.Record{Topic: o.Topic, Value: o.Payload}
		}
		pctx, pcancel := context.WithTimeout(ctx, time.Second)
		defer pcancel()
		return dead.ProduceSync(pctx, out...).FirstErr()
	})
	if err == nil {
		t.Fatal("produce to an unreachable broker must fail")
	}
	if n, _ := pg.OutboxBacklog(ctx); n != 1 {
		t.Fatalf("failed publish must roll back the claim, backlog %d", n)
	}
}
