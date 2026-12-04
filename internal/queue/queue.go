// Package queue is the "Upload queue (SQS)" + "Processing Workers" part of the diagram.
// SIS #2 scope is the service interface, so the queue is an in-process adapter with
// the same at-least-once contract as SQS; SIS #4 replaces it with Kafka.
package queue

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"
)

const (
	TopicImageUploaded    = "image.uploaded"
	TopicImageUploadedDLQ = "image.uploaded.dlq"
)

type Job struct {
	ImageID    int64     `json:"image_id"`
	OwnerID    int64     `json:"owner_id"`
	StorageKey string    `json:"storage_key"`
	Tags       []string  `json:"tags"`
	EnqueuedAt time.Time `json:"enqueued_at"`
}

type Publisher interface {
	Publish(ctx context.Context, j Job) error
}

// Handler must be idempotent: at-least-once delivery means a job can run twice.
type Handler func(ctx context.Context, j Job) error

type InProcess struct {
	ch      chan Job
	wg      sync.WaitGroup
	timeout time.Duration
}

var ErrQueueFull = errors.New("upload queue full")

func NewInProcess(buffer, workers int, jobTimeout time.Duration, h Handler) *InProcess {
	q := &InProcess{ch: make(chan Job, buffer), timeout: jobTimeout}
	for i := 0; i < workers; i++ {
		q.wg.Add(1)
		go func() {
			defer q.wg.Done()
			for j := range q.ch {
				for attempt := 1; attempt <= 3; attempt++ { // redelivery like SQS visibility timeout
					ctx, cancel := context.WithTimeout(context.Background(), q.timeout)
					err := h(ctx, j)
					cancel()
					if err == nil {
						break
					}
					slog.Warn("worker job failed", "image_id", j.ImageID, "attempt", attempt, "err", err)
					time.Sleep(time.Duration(attempt) * 100 * time.Millisecond)
				}
			}
		}()
	}
	return q
}

func (q *InProcess) Publish(ctx context.Context, j Job) error {
	select {
	case q.ch <- j:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	default:
		return ErrQueueFull // back-pressure -> caller gets UNAVAILABLE and retries
	}
}

func (q *InProcess) Close() {
	close(q.ch)
	q.wg.Wait()
}
