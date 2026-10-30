package resilience

import (
	"context"
	"errors"
	"math/rand/v2"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const IdempotencyKeyMD = "idempotency-key"

var readMethods = map[string]bool{
	"/imagemeta.v1.ImageMetadataService/GetImage":       true,
	"/imagemeta.v1.ImageMetadataService/ListUserImages": true,
	"/imagemeta.v1.ImageMetadataService/ListTagImages":  true,
}

// Naturally idempotent / safe RPCs — always retryable.
var safeMethods = map[string]bool{
	"/imagemeta.v1.ImageMetadataService/GetImage":       true,
	"/imagemeta.v1.ImageMetadataService/ListUserImages": true,
	"/imagemeta.v1.ImageMetadataService/ListTagImages":  true,
	"/imagemeta.v1.ImageMetadataService/CompleteUpload": true, // state machine
	"/imagemeta.v1.ImageMetadataService/DeleteImage":    true, // soft delete twice = no-op
}

func retryableCode(c codes.Code) bool {
	switch c {
	case codes.Unavailable, codes.ResourceExhausted, codes.Aborted:
		return true
	}
	return false
}

func hasIdemKey(ctx context.Context) bool {
	md, ok := metadata.FromOutgoingContext(ctx)
	return ok && len(md.Get(IdempotencyKeyMD)) > 0
}

// UnaryClientRetry is a gRPC client interceptor implementing Policy.
// We don't use grpc's built-in serviceConfig retryPolicy because it has no
// per-try timeout, no jitter control and no retry budget.
func UnaryClientRetry(p Policy, st *Stats) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		p.Budget.Deposit()
		canRetry := safeMethods[method] || hasIdemKey(ctx)
		var retries, denied int64
		defer func() { st.add(1, retries, denied) }()

		var err error
		for attempt := 1; ; attempt++ {
			tctx, cancel := p.tryCtx(ctx, !readMethods[method])
			err = invoker(tctx, method, req, reply, cc, opts...)
			perTryTimedOut := tctx.Err() != nil && ctx.Err() == nil
			cancel()
			if err == nil {
				return nil
			}
			code := status.Code(err)
			retryable := retryableCode(code) || (code == codes.DeadlineExceeded && perTryTimedOut)
			if !canRetry || !retryable || attempt >= p.MaxAttempts || ctx.Err() != nil {
				return err
			}
			if !p.Budget.Withdraw() {
				denied++
				return err
			}
			if !sleep(ctx, p.Backoff(attempt)) {
				return err
			}
			retries++
		}
	}
}

// NewIdempotencyKey returns a random 128-bit key (hex). Generated ONCE per logical
// operation by the caller and reused by every retry of that operation.
func NewIdempotencyKey() string {
	const hexd = "0123456789abcdef"
	b := make([]byte, 32)
	for i := range b {
		b[i] = hexd[rand.IntN(16)]
	}
	return string(b)
}

// ---------------- server side ----------------

// UnaryServerDeadline caps the deadline (protects the server from clients
// that send none) and fails fast if the remaining budget is already too small.
func UnaryServerDeadline(def, max, min time.Duration) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
		dl, ok := ctx.Deadline()
		switch {
		case !ok:
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, def)
			defer cancel()
		case time.Until(dl) > max:
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, max)
			defer cancel()
		case time.Until(dl) < min:
			return nil, status.Error(codes.DeadlineExceeded, "deadline too short to start work")
		}
		resp, err := h(ctx, req)
		if err != nil && errors.Is(ctx.Err(), context.DeadlineExceeded) && status.Code(err) == codes.Unknown {
			err = status.Error(codes.DeadlineExceeded, err.Error())
		}
		return resp, err
	}
}

// Fault injection for demonstrating retries + idempotency.
//
//	failRate  — reject BEFORE the handler (node shedding / LB 503), safe to retry.
//	dropRate  — run the handler, then LOSE the response (the dangerous case:
//	            the write committed but the client sees an error). Only an
//	            idempotency key prevents a duplicate on retry.
type Faults struct {
	FailRate, DropRate float64
	Methods            string // substring filter, "" = all
}

func (f Faults) applies(method string) bool {
	return f.Methods == "" || strings.Contains(method, f.Methods)
}

func UnaryServerFaults(f Faults) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
		if !f.applies(info.FullMethod) {
			return h(ctx, req)
		}
		if f.FailRate > 0 && rand.Float64() < f.FailRate {
			return nil, status.Error(codes.Unavailable, "injected: shed before handler")
		}
		resp, err := h(ctx, req)
		if err == nil && f.DropRate > 0 && rand.Float64() < f.DropRate {
			return nil, status.Error(codes.Unavailable, "injected: response lost after commit")
		}
		return resp, err
	}
}
