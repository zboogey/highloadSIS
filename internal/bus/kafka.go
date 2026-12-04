package bus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/ybray-almat/imagehost/internal/queue"
	"github.com/ybray-almat/imagehost/internal/resilience"
	"github.com/ybray-almat/imagehost/internal/store"
)

const ConsumerGroup = "image-processor"

func baseOpts(brokers []string, clientID string) []kgo.Opt {
	return []kgo.Opt{
		kgo.SeedBrokers(brokers...),
		kgo.ClientID(clientID),
		kgo.DialTimeout(3 * time.Second),
		kgo.RequestTimeoutOverhead(5 * time.Second),
		kgo.RetryTimeout(10 * time.Second),
		kgo.ProducerLinger(2 * time.Millisecond),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProduceRequestTimeout(5 * time.Second),
	}
}

func NewProducer(brokers []string, clientID string) (*kgo.Client, error) {
	return kgo.NewClient(baseOpts(brokers, clientID)...)
}

func EnsureTopics(ctx context.Context, cl *kgo.Client, partitions int32, topics ...string) error {
	adm := kadm.NewClient(cl)
	resp, err := adm.CreateTopics(ctx, partitions, -1, nil, topics...)
	if err != nil {
		return err
	}
	for _, r := range resp {
		if r.Err != nil && !errors.Is(r.Err, kerr.TopicAlreadyExists) {
			return fmt.Errorf("create topic %s: %w", r.Topic, r.Err)
		}
	}
	return nil
}

type Relay struct {
	PG      *store.Postgres
	Client  *kgo.Client
	Breaker *resilience.Breaker
	Log     *slog.Logger
	Stats   *Stats
	Batch   int
	Idle    time.Duration
}

func (r *Relay) Run(ctx context.Context) {
	backoff := 100 * time.Millisecond
	for ctx.Err() == nil {
		done, err := r.Breaker.Allow()
		if err != nil {
			sleep(ctx, 500*time.Millisecond)
			continue
		}
		n, err := r.PG.ClaimOutbox(ctx, r.Batch, func(recs []store.OutboxRecord) error {
			out := make([]*kgo.Record, len(recs))
			for i, o := range recs {
				out[i] = &kgo.Record{Topic: o.Topic, Key: []byte(o.Key), Value: o.Payload, Timestamp: o.CreatedAt}
			}
			pctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			return r.Client.ProduceSync(pctx, out...).FirstErr()
		})
		done(err != nil && ctx.Err() == nil)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			r.Stats.RelayErrs.Add(1)
			r.Log.Warn("outbox relay failed, rows stay in outbox", "err", err, "retry_in", backoff)
			sleep(ctx, backoff)
			backoff = min(backoff*2, 5*time.Second)
			continue
		}
		backoff = 100 * time.Millisecond
		r.Stats.Published.Add(int64(n))
		if n < r.Batch {
			sleep(ctx, r.Idle)
		}
	}
}

type Consumer struct {
	Client      *kgo.Client
	DLQTopic    string
	Handler     queue.Handler
	Log         *slog.Logger
	Stats       *Stats
	Concurrency int
	MaxAttempts int
	JobTimeout  time.Duration
}

func NewConsumerClient(brokers []string, clientID, group, topic string) (*kgo.Client, error) {
	opts := append(baseOpts(brokers, clientID),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.FetchMaxWait(250*time.Millisecond),
		kgo.SessionTimeout(10*time.Second),
		kgo.RebalanceTimeout(30*time.Second),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	return kgo.NewClient(opts...)
}

func (c *Consumer) Run(ctx context.Context) {
	sem := make(chan struct{}, c.Concurrency)
	for {
		fetches := c.Client.PollRecords(ctx, 4*c.Concurrency)
		if fetches.IsClientClosed() || ctx.Err() != nil {
			c.commit()
			return
		}
		fetches.EachError(func(t string, p int32, err error) {
			c.Log.Warn("kafka fetch error", "topic", t, "partition", p, "err", err)
		})
		var wg sync.WaitGroup
		fetches.EachRecord(func(rec *kgo.Record) {
			sem <- struct{}{}
			wg.Add(1)
			go func() {
				defer func() { <-sem; wg.Done() }()
				c.handle(ctx, rec)
			}()
		})
		wg.Wait()
		c.commit()
		c.Client.AllowRebalance()
	}
}

func (c *Consumer) commit() {
	cctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.Client.CommitUncommittedOffsets(cctx); err != nil {
		c.Log.Warn("kafka commit failed, batch will be redelivered", "err", err)
	}
}

func (c *Consumer) handle(ctx context.Context, rec *kgo.Record) {
	var j queue.Job
	if err := json.Unmarshal(rec.Value, &j); err != nil {
		c.deadLetter(rec, 0, fmt.Errorf("decode: %w", err))
		return
	}
	var last error
	for attempt := 1; attempt <= c.MaxAttempts; attempt++ {
		jctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.JobTimeout)
		last = c.Handler(jctx, j)
		cancel()
		if last == nil {
			c.Stats.Processed.Add(1)
			if !j.EnqueuedAt.IsZero() {
				c.Stats.ObserveLag(time.Since(j.EnqueuedAt))
			}
			return
		}
		if attempt < c.MaxAttempts {
			c.Stats.Retried.Add(1)
			time.Sleep(time.Duration(100<<(2*(attempt-1))) * time.Millisecond)
		}
	}
	c.deadLetter(rec, c.MaxAttempts, last)
}

func (c *Consumer) deadLetter(rec *kgo.Record, attempts int, cause error) {
	dl := &kgo.Record{
		Topic: c.DLQTopic, Key: rec.Key, Value: rec.Value,
		Headers: []kgo.RecordHeader{
			{Key: "error", Value: []byte(cause.Error())},
			{Key: "attempts", Value: []byte(strconv.Itoa(attempts))},
			{Key: "source", Value: []byte(fmt.Sprintf("%s/%d/%d", rec.Topic, rec.Partition, rec.Offset))},
		},
	}
	for i := 0; ; i++ {
		pctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := c.Client.ProduceSync(pctx, dl).FirstErr()
		cancel()
		if err == nil {
			c.Stats.DeadLettered.Add(1)
			c.Log.Error("job moved to DLQ", "key", string(rec.Key), "attempts", attempts, "err", cause)
			return
		}
		c.Log.Warn("DLQ produce failed, retrying", "err", err)
		time.Sleep(min(time.Duration(i+1)*time.Second, 5*time.Second))
	}
}

func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
