package resilience

import (
	"context"
	"io"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// RetryTransport applies the same Policy to the REST/JSON baseline client,
// so the comparison gRPC vs REST is fair (same retry semantics on both sides).
type RetryTransport struct {
	Base   http.RoundTripper
	Policy Policy
	Stats  *Stats
}

func retryableStatus(code int) bool {
	return code == http.StatusServiceUnavailable || code == http.StatusBadGateway ||
		code == http.StatusTooManyRequests
}

func retrySafe(r *http.Request) bool {
	switch r.Method {
	case http.MethodGet, http.MethodHead, http.MethodPut, http.MethodDelete:
		return true
	}
	if r.Header.Get("Idempotency-Key") != "" {
		return true
	}
	return strings.HasSuffix(r.URL.Path, "/complete")
}

func (t *RetryTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	p := t.Policy
	p.Budget.Deposit()
	ctx := r.Context()
	canRetry := retrySafe(r) && (r.Body == nil || r.GetBody != nil)
	var retries, denied int64
	defer func() { t.Stats.add(1, retries, denied) }()

	for attempt := 1; ; attempt++ {
		req := r.Clone(ctx)
		if r.GetBody != nil {
			req.Body, _ = r.GetBody()
		}
		tctx, cancel := p.tryCtx(ctx, r.Method != http.MethodGet && r.Method != http.MethodHead)
		req = req.WithContext(tctx)
		// Propagate the remaining deadline to the server (gRPC does this via grpc-timeout).
		if dl, ok := tctx.Deadline(); ok {
			req.Header.Set("X-Request-Timeout", strconv.FormatInt(time.Until(dl).Milliseconds(), 10))
		}
		resp, err := t.Base.RoundTrip(req)
		perTryTimedOut := tctx.Err() != nil && ctx.Err() == nil

		retryable := false
		var wait time.Duration
		switch {
		case err != nil:
			retryable = perTryTimedOut || ctx.Err() == nil
		case retryableStatus(resp.StatusCode):
			retryable = true
			if s, e := strconv.Atoi(resp.Header.Get("Retry-After")); e == nil { // server push-back
				wait = time.Duration(s) * time.Second
			}
		}
		if !retryable || !canRetry || attempt >= p.MaxAttempts || ctx.Err() != nil {
			if err == nil {
				resp.Body = &cancelOnClose{resp.Body, cancel}
			} else {
				cancel()
			}
			return resp, err
		}
		if resp != nil {
			io.Copy(io.Discard, resp.Body) //nolint:errcheck
			resp.Body.Close()
		}
		cancel()
		if !p.Budget.Withdraw() {
			denied++
			return resp, err
		}
		if wait == 0 {
			wait = p.Backoff(attempt)
		}
		if !sleep(ctx, wait) {
			return resp, err
		}
		retries++
	}
}

type cancelOnClose struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (c *cancelOnClose) Close() error {
	err := c.ReadCloser.Close()
	c.cancel()
	return err
}

// HTTPFaults mirrors UnaryServerFaults for the REST baseline server.
func HTTPFaults(f Faults, next http.Handler) http.Handler {
	if f.FailRate == 0 && f.DropRate == 0 {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !f.applies(r.Method + " " + r.URL.Path) {
			next.ServeHTTP(w, r)
			return
		}
		if rand.Float64() < f.FailRate {
			http.Error(w, `{"error":"injected: shed before handler"}`, http.StatusServiceUnavailable)
			return
		}
		if f.DropRate > 0 && rand.Float64() < f.DropRate {
			rec := &discardWriter{h: http.Header{}}
			next.ServeHTTP(rec, r) // handler runs and commits...
			if rec.code < 300 {    // ...but the client never gets the answer
				http.Error(w, `{"error":"injected: response lost after commit"}`, http.StatusServiceUnavailable)
				return
			}
			for k, v := range rec.h {
				w.Header()[k] = v
			}
			w.WriteHeader(rec.code)
			w.Write(rec.body) //nolint:errcheck
			return
		}
		next.ServeHTTP(w, r)
	})
}

type discardWriter struct {
	h    http.Header
	code int
	body []byte
}

func (d *discardWriter) Header() http.Header { return d.h }
func (d *discardWriter) Write(b []byte) (int, error) {
	if d.code == 0 {
		d.code = 200
	}
	d.body = append(d.body, b...)
	return len(b), nil
}
func (d *discardWriter) WriteHeader(c int) { d.code = c }
