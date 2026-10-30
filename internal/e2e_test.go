package internal_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	pb "github.com/ybray-almat/imagehost/gen/imagemeta/v1"
	"github.com/ybray-almat/imagehost/internal/cache"
	"github.com/ybray-almat/imagehost/internal/queue"
	"github.com/ybray-almat/imagehost/internal/resilience"
	"github.com/ybray-almat/imagehost/internal/service"
	"github.com/ybray-almat/imagehost/internal/storage"
	"github.com/ybray-almat/imagehost/internal/store"
	"github.com/ybray-almat/imagehost/internal/transport/grpcapi"
	"github.com/ybray-almat/imagehost/internal/transport/restapi"
)

type env struct {
	st     *store.Memory
	svc    *service.Service
	client pb.ImageMetadataServiceClient
	stats  *resilience.Stats
	rest   *httptest.Server
}

func newEnv(t *testing.T, faults resilience.Faults, slow time.Duration) *env {
	t.Helper()
	st := store.NewMemory()
	svc := &service.Service{
		Store: st, Cache: cache.NewMemory(), Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Storage: &storage.HMACPresigner{Endpoint: "https://s3", Bucket: "b", CDN: "https://cdn", ShareBase: "https://img", Secret: []byte("k")},
	}
	q := queue.NewInProcess(100, 2, time.Second, svc.ProcessJob)
	svc.Queue = q
	t.Cleanup(q.Close)

	slowIC := func(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
		if slow > 0 {
			select {
			case <-time.After(slow):
			case <-ctx.Done():
				return nil, status.Error(codes.DeadlineExceeded, "slow")
			}
		}
		return h(ctx, req)
	}
	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer(grpc.ChainUnaryInterceptor(
		resilience.UnaryServerFaults(faults),
		resilience.UnaryServerDeadline(time.Second, 5*time.Second, time.Millisecond),
		slowIC,
	))
	grpcapi.Register(gs, svc)
	go gs.Serve(lis) //nolint:errcheck
	t.Cleanup(gs.Stop)

	stats := &resilience.Stats{}
	pol := resilience.DefaultPolicy()
	pol.Budget = resilience.NewBudget(1, 1000) // tests: don't run out of budget
	conn, err := grpc.NewClient("passthrough:///buf",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithUnaryInterceptor(resilience.UnaryClientRetry(pol, stats)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })

	rs := &restapi.Server{Svc: svc, DefTimeout: time.Second, MaxTimeout: 5 * time.Second, MinTimeout: time.Millisecond}
	ts := httptest.NewServer(resilience.HTTPFaults(faults, rs.Handler()))
	t.Cleanup(ts.Close)
	return &env{st: st, svc: svc, client: pb.NewImageMetadataServiceClient(conn), stats: stats, rest: ts}
}

func userCtx(uid string, kv ...string) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	time.AfterFunc(3*time.Second, cancel)
	return metadata.AppendToOutgoingContext(ctx, append([]string{"x-user-id", uid}, kv...)...)
}

var createReq = &pb.CreateImageRequest{Title: "cat", Tags: []string{"Cats", "pets"}, ContentType: "image/jpeg", SizeBytes: 2 << 20}

func TestCreateIsIdempotent(t *testing.T) {
	e := newEnv(t, resilience.Faults{}, 0)
	ctx := userCtx("7", resilience.IdempotencyKeyMD, "k-1")
	a, err := e.client.CreateImage(ctx, createReq)
	if err != nil {
		t.Fatal(err)
	}
	b, err := e.client.CreateImage(ctx, createReq)
	if err != nil {
		t.Fatal(err)
	}
	if a.ImageId != b.ImageId || a.PublicId != b.PublicId {
		t.Fatalf("replay created a new image: %d vs %d", a.ImageId, b.ImageId)
	}
	if n := e.st.Count(7); n != 1 {
		t.Fatalf("want 1 image, got %d", n)
	}
	// Same key, different body -> rejected, not silently replayed.
	other := &pb.CreateImageRequest{Title: "dog", ContentType: "image/jpeg", SizeBytes: 1}
	if _, err := e.client.CreateImage(ctx, other); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("want InvalidArgument for key reuse, got %v", err)
	}
	// No key -> rejected.
	if _, err := e.client.CreateImage(userCtx("7"), createReq); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("want InvalidArgument without key, got %v", err)
	}
}

// The core SIS #2 scenario: 50% of responses are LOST AFTER COMMIT.
// Retries + idempotency key must yield exactly one image per logical create.
func TestRetriesWithLostResponsesNoDuplicates(t *testing.T) {
	e := newEnv(t, resilience.Faults{DropRate: 0.5, Methods: "CreateImage"}, 0)
	const n = 40
	ok := 0
	for i := 0; i < n; i++ {
		ctx := userCtx("42", resilience.IdempotencyKeyMD, resilience.NewIdempotencyKey())
		if _, err := e.client.CreateImage(ctx, createReq); err == nil {
			ok++
		}
	}
	created := e.st.Count(42)
	_, retries, _ := e.stats.Snapshot()
	t.Logf("calls=%d succeeded=%d retries=%d rows=%d", n, ok, retries, created)
	if retries == 0 {
		t.Fatal("expected retries")
	}
	if created != n {
		t.Fatalf("exactly-once violated: %d logical creates -> %d rows", n, created)
	}
}

func TestReadsRetriedOnUnavailable(t *testing.T) {
	e := newEnv(t, resilience.Faults{FailRate: 0.3, Methods: "GetImage"}, 0)
	c, err := e.client.CreateImage(userCtx("1", resilience.IdempotencyKeyMD, "x"), createReq)
	if err != nil {
		t.Fatal(err)
	}
	fails := 0
	for i := 0; i < 100; i++ {
		if _, err := e.client.GetImage(userCtx("1"), &pb.GetImageRequest{ImageId: c.ImageId}); err != nil {
			fails++
		}
	}
	// P(3 failures in a row) = 0.3^3 = 2.7%
	if fails > 10 {
		t.Fatalf("too many failures despite retries: %d/100", fails)
	}
}

func TestDeadlinePropagatesAndPerTryTimeout(t *testing.T) {
	e := newEnv(t, resilience.Faults{}, 150*time.Millisecond) // every call slower than per-try (100 ms)
	ctx, cancel := context.WithTimeout(metadata.AppendToOutgoingContext(context.Background(), "x-user-id", "1"), 250*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := e.client.GetImage(ctx, &pb.GetImageRequest{ImageId: 1})
	el := time.Since(start)
	if status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("want DeadlineExceeded, got %v", err)
	}
	if el > 300*time.Millisecond {
		t.Fatalf("overall deadline not respected: %v", el)
	}
}

func TestFullFlowAndOptimisticLock(t *testing.T) {
	e := newEnv(t, resilience.Faults{}, 0)
	ctx := userCtx("5", resilience.IdempotencyKeyMD, "flow")
	c, err := e.client.CreateImage(ctx, createReq)
	if err != nil {
		t.Fatal(err)
	}
	// Non-owner can't see PENDING image.
	if _, err := e.client.GetImage(userCtx("6"), &pb.GetImageRequest{ImageId: c.ImageId}); status.Code(err) != codes.NotFound {
		t.Fatalf("want NotFound for other user, got %v", err)
	}
	for i := 0; i < 2; i++ { // /complete twice = same result
		if _, err := e.client.CompleteUpload(userCtx("5"), &pb.CompleteUploadRequest{ImageId: c.ImageId}); err != nil {
			t.Fatal(err)
		}
	}
	var img *pb.Image
	for i := 0; i < 50; i++ {
		img, err = e.client.GetImage(userCtx("6"), &pb.GetImageRequest{ImageId: c.ImageId})
		if err == nil && img.Status == pb.ImageStatus_IMAGE_STATUS_READY {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if img == nil || len(img.Variants) != 3 {
		t.Fatalf("image not processed: %v %v", img, err)
	}
	title := "new"
	up, err := e.client.UpdateImage(userCtx("5"), &pb.UpdateImageRequest{ImageId: c.ImageId, ExpectedVersion: img.Version, Title: &title})
	if err != nil {
		t.Fatal(err)
	}
	// Stale If-Match -> FailedPrecondition (HTTP 412)
	if _, err := e.client.UpdateImage(userCtx("5"), &pb.UpdateImageRequest{ImageId: c.ImageId, ExpectedVersion: img.Version, Title: &title}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("want FailedPrecondition, got %v", err)
	}
	// Cache was invalidated: read sees new title.
	got, _ := e.client.GetImage(userCtx("6"), &pb.GetImageRequest{ImageId: c.ImageId})
	if got.Title != "new" || got.Version != up.Version {
		t.Fatalf("stale read after write: %+v", got)
	}
	tagged, err := e.client.ListTagImages(userCtx("6"), &pb.ListTagImagesRequest{Tag: "cats"})
	if err != nil || len(tagged.Images) != 1 {
		t.Fatalf("tag list: %v %v", tagged, err)
	}
	for i := 0; i < 2; i++ { // delete twice = 204 both times
		if _, err := e.client.DeleteImage(userCtx("5"), &pb.DeleteImageRequest{ImageId: c.ImageId}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := e.client.GetImage(userCtx("5"), &pb.GetImageRequest{ImageId: c.ImageId}); status.Code(err) != codes.NotFound {
		t.Fatalf("want NotFound after delete, got %v", err)
	}
}

func TestRESTBaselineIdempotencyUnderLostResponses(t *testing.T) {
	e := newEnv(t, resilience.Faults{DropRate: 0.5, Methods: "POST /v1/images"}, 0)
	pol := resilience.DefaultPolicy()
	pol.Budget = resilience.NewBudget(1, 1000)
	st := &resilience.Stats{}
	hc := &http.Client{Transport: &resilience.RetryTransport{Base: http.DefaultTransport, Policy: pol, Stats: st}}
	body, _ := json.Marshal(map[string]any{"title": "x", "content_type": "image/png", "size_bytes": 10})
	const n = 30
	for i := 0; i < n; i++ {
		req, _ := http.NewRequest("POST", e.rest.URL+"/v1/images", bytes.NewReader(body))
		req.Header.Set("X-User-Id", "99")
		req.Header.Set("Idempotency-Key", resilience.NewIdempotencyKey())
		resp, err := hc.Do(req)
		if err == nil {
			resp.Body.Close()
		}
	}
	_, retries, _ := st.Snapshot()
	if got := e.st.Count(99); got != n {
		t.Fatalf("REST exactly-once violated: %d -> %d (retries=%d)", n, got, retries)
	}
	if retries == 0 {
		t.Fatal("expected retries")
	}
}

func TestBackoffAndBudget(t *testing.T) {
	p := resilience.DefaultPolicy()
	for a := 1; a <= 10; a++ {
		if d := p.Backoff(a); d < 0 || d > p.MaxBackoff {
			t.Fatalf("backoff out of range: %v", d)
		}
	}
	b := resilience.NewBudget(0.1, 2)
	if !b.Withdraw() || !b.Withdraw() || b.Withdraw() {
		t.Fatal("budget should allow exactly 2 retries")
	}
	for i := 0; i < 10; i++ {
		b.Deposit()
	}
	if !b.Withdraw() {
		t.Fatal("10 calls * 0.1 should refill 1 retry")
	}
}
