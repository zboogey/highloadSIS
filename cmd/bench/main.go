// bench: open-loop load generator comparing gRPC (HTTP/2 + Protobuf) with the
// REST/JSON baseline (HTTP/1.1) on the same service, same DB, same cache.
//
// Measures per scenario & protocol:
//   - latency p50 / p95 / p99 / max, measured from the INTENDED send time
//     (constant-rate schedule => no coordinated omission)
//   - application payload (request + response body bytes)
//   - bytes on the wire per call (TCP bytes in+out incl. headers / framing)
//   - errors, retries
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	pb "github.com/ybray-almat/imagehost/gen/imagemeta/v1"
	"github.com/ybray-almat/imagehost/internal/resilience"
)

// ---------- wire byte counter ----------

type counter struct{ rd, wr atomic.Int64 }

func (c *counter) reset()       { c.rd.Store(0); c.wr.Store(0) }
func (c *counter) total() int64 { return c.rd.Load() + c.wr.Load() }

type countingConn struct {
	net.Conn
	c *counter
}

func (cc countingConn) Read(b []byte) (int, error) {
	n, err := cc.Conn.Read(b)
	cc.c.rd.Add(int64(n))
	return n, err
}

func (cc countingConn) Write(b []byte) (int, error) {
	n, err := cc.Conn.Write(b)
	cc.c.wr.Add(int64(n))
	return n, err
}

func dialer(c *counter) func(ctx context.Context, network, addr string) (net.Conn, error) {
	d := net.Dialer{Timeout: 2 * time.Second}
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := d.DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		return countingConn{conn, c}, nil
	}
}

// ---------- clients ----------

type seedImg struct {
	id, owner int64
}

type client interface {
	name() string
	get(ctx context.Context, viewer, id int64) (reqB, respB int, err error)
	listUser(ctx context.Context, viewer, user int64) (int, int, error)
	create(ctx context.Context, owner int64, key string) (int, int, error)
}

type grpcClient struct {
	conns []pb.ImageMetadataServiceClient
	rr    atomic.Uint64
}

func (g *grpcClient) name() string { return "gRPC (HTTP/2 + Protobuf)" }
func (g *grpcClient) c() pb.ImageMetadataServiceClient {
	return g.conns[g.rr.Add(1)%uint64(len(g.conns))]
}

func uctx(ctx context.Context, uid int64, kv ...string) context.Context {
	return metadata.AppendToOutgoingContext(ctx, append([]string{"x-user-id", strconv.FormatInt(uid, 10)}, kv...)...)
}

func (g *grpcClient) get(ctx context.Context, viewer, id int64) (int, int, error) {
	req := &pb.GetImageRequest{ImageId: id}
	resp, err := g.c().GetImage(uctx(ctx, viewer), req)
	return proto.Size(req), proto.Size(resp), err
}

func (g *grpcClient) listUser(ctx context.Context, viewer, user int64) (int, int, error) {
	req := &pb.ListUserImagesRequest{UserId: user, PageSize: 20}
	resp, err := g.c().ListUserImages(uctx(ctx, viewer), req)
	return proto.Size(req), proto.Size(resp), err
}

func newCreateReq(i int) *pb.CreateImageRequest {
	return &pb.CreateImageRequest{
		Title:       fmt.Sprintf("Sunset over Almaty #%d", i),
		Description: "Shot from Kok-Tobe, golden hour. " + strings.Repeat("Mountains and city lights. ", 4),
		Tags:        []string{tags[i%len(tags)], tags[(i+3)%len(tags)], "almaty"},
		Privacy:     pb.Privacy_PRIVACY_PUBLIC,
		ContentType: "image/jpeg",
		SizeBytes:   int64(1_500_000 + i%1_000_000),
		Sha256:      bytes.Repeat([]byte{byte(i)}, 32),
	}
}

var tags = []string{"nature", "city", "cats", "food", "travel", "art", "night", "mountains", "street", "portrait"}

func (g *grpcClient) create(ctx context.Context, owner int64, key string) (int, int, error) {
	req := newCreateReq(int(owner))
	resp, err := g.c().CreateImage(uctx(ctx, owner, resilience.IdempotencyKeyMD, key), req)
	return proto.Size(req), proto.Size(resp), err
}

type restClient struct {
	base string
	hc   *http.Client
}

func (r *restClient) name() string { return "REST/JSON (HTTP/1.1)" }

func (r *restClient) do(ctx context.Context, method, path string, uid int64, body []byte, hdr ...string) (int, int, error) {
	var rd io.Reader
	if body != nil {
		rd = bytes.NewReader(body)
	}
	req, _ := http.NewRequestWithContext(ctx, method, r.base+path, rd)
	req.Header.Set("X-User-Id", strconv.FormatInt(uid, 10))
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for i := 0; i+1 < len(hdr); i += 2 {
		req.Header.Set(hdr[i], hdr[i+1])
	}
	resp, err := r.hc.Do(req)
	if err != nil {
		return len(body), 0, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return len(body), len(b), err
	}
	if resp.StatusCode >= 400 {
		return len(body), len(b), fmt.Errorf("http %d: %s", resp.StatusCode, b)
	}
	return len(body), len(b), nil
}

func (r *restClient) get(ctx context.Context, viewer, id int64) (int, int, error) {
	return r.do(ctx, "GET", "/v1/images/"+strconv.FormatInt(id, 10), viewer, nil)
}

func (r *restClient) listUser(ctx context.Context, viewer, user int64) (int, int, error) {
	return r.do(ctx, "GET", "/v1/users/"+strconv.FormatInt(user, 10)+"/images?limit=20", viewer, nil)
}

func (r *restClient) create(ctx context.Context, owner int64, key string) (int, int, error) {
	q := newCreateReq(int(owner))
	body, _ := json.Marshal(map[string]any{
		"title": q.Title, "description": q.Description, "tags": q.Tags, "privacy": "PUBLIC",
		"content_type": q.ContentType, "size_bytes": q.SizeBytes, "sha256": q.Sha256,
	})
	return r.do(ctx, "POST", "/v1/images", owner, body, "Idempotency-Key", key)
}

// ---------- load loop ----------

type Result struct {
	Protocol    string  `json:"protocol"`
	Scenario    string  `json:"scenario"`
	TargetRPS   int     `json:"target_rps"`
	Calls       int     `json:"calls"`
	Errors      int     `json:"errors"`
	Retries     int64   `json:"retries"`
	AchRPS      float64 `json:"achieved_rps"`
	P50, P95    float64 // ms
	P99, Max    float64
	Mean        float64
	ReqBytes    float64 `json:"req_payload_bytes"`
	RespBytes   float64 `json:"resp_payload_bytes"`
	WirePerCall float64 `json:"wire_bytes_per_call"`
	FirstErr    string  `json:"first_error,omitempty"`
}

type sample struct {
	lat        time.Duration
	reqB, resB int
	err        error
}

func run(cl client, wire *counter, stats *resilience.Stats, scenario string, rps, workers int, dur time.Duration,
	seeds []seedImg, users int, timeout time.Duration) Result {

	call := func(ctx context.Context, i int) (int, int, error) {
		switch scenario {
		case "get":
			s := seeds[rand.IntN(len(seeds))]
			return cl.get(ctx, int64(rand.IntN(users)+1), s.id)
		case "list":
			u := int64(rand.IntN(users) + 1)
			return cl.listUser(ctx, u, u)
		case "create":
			return cl.create(ctx, int64(rand.IntN(users)+1), resilience.NewIdempotencyKey())
		}
		panic(scenario)
	}

	var mu sync.Mutex
	var all []sample
	closed := rps == 0 // closed loop = capacity test: every worker sends back-to-back
	interval := time.Millisecond
	if !closed {
		interval = time.Duration(float64(time.Second) * float64(workers) / float64(rps))
	}
	_, r0, _ := stats.Snapshot()
	wire.reset()
	start := time.Now()
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			local := make([]sample, 0, int(dur/interval)+8)
			next := start.Add(time.Duration(rand.Int64N(int64(interval)))) // spread workers
			for i := 0; ; i++ {
				if closed {
					next = time.Now()
				}
				if next.Sub(start) >= dur {
					break
				}
				if d := time.Until(next); d > 0 {
					time.Sleep(d)
				}
				to := timeout
				if scenario == "create" {
					to = 3 * time.Second // write deadline
				}
				ctx, cancel := context.WithTimeout(context.Background(), to)
				rq, rs, err := call(ctx, i)
				cancel()
				local = append(local, sample{time.Since(next), rq, rs, err}) // from intended start
				next = next.Add(interval)
			}
			mu.Lock()
			all = append(all, local...)
			mu.Unlock()
		}(w)
	}
	wg.Wait()
	elapsed := time.Since(start)
	_, r1, _ := stats.Snapshot()

	res := Result{Protocol: cl.name(), Scenario: scenario, TargetRPS: rps, Calls: len(all), Retries: r1 - r0}
	lats := make([]float64, 0, len(all))
	var sumReq, sumRes, sumLat float64
	okN := 0
	for _, s := range all {
		if s.err != nil {
			res.Errors++
			if res.FirstErr == "" {
				res.FirstErr = s.err.Error()
			}
			continue
		}
		okN++
		ms := float64(s.lat.Microseconds()) / 1000
		lats = append(lats, ms)
		sumLat += ms
		sumReq += float64(s.reqB)
		sumRes += float64(s.resB)
	}
	sort.Float64s(lats)
	pct := func(p float64) float64 {
		if len(lats) == 0 {
			return 0
		}
		return lats[min(len(lats)-1, int(float64(len(lats))*p))]
	}
	res.P50, res.P95, res.P99 = pct(0.50), pct(0.95), pct(0.99)
	if len(lats) > 0 {
		res.Max, res.Mean = lats[len(lats)-1], sumLat/float64(okN)
		res.ReqBytes, res.RespBytes = sumReq/float64(okN), sumRes/float64(okN)
	}
	res.AchRPS = float64(len(all)) / elapsed.Seconds()
	res.WirePerCall = float64(wire.total()) / float64(max(1, len(all)))
	return res
}

func main() {
	var (
		grpcAddr = flag.String("grpc", "localhost:9090", "")
		restBase = flag.String("rest", "http://localhost:8080", "")
		seedN    = flag.Int("seed", 20000, "images to create before measuring")
		users    = flag.Int("users", 1000, "distinct owners")
		plan     = flag.String("plan", "get@500,get@2000,list@200,list@500,create@50,create@200,get@max,list@max",
			"scenario@rps; @max = closed-loop capacity test")
		reps      = flag.Int("reps", 3, "repetitions; medians are reported")
		workers   = flag.Int("workers", 64, "concurrent workers")
		dur       = flag.Duration("duration", 15*time.Second, "")
		warm      = flag.Duration("warmup", 3*time.Second, "")
		settle    = flag.Duration("settle", 15*time.Second, "pause after seeding before measuring")
		timeout   = flag.Duration("timeout", 300*time.Millisecond, "overall per-call deadline")
		grpcConns = flag.Int("grpc-conns", 4, "HTTP/2 connections in the gRPC pool")
		out       = flag.String("out", "results.json", "")
	)
	flag.Parse()

	pol := resilience.DefaultPolicy()
	gWire, rWire := &counter{}, &counter{}
	gStats, rStats := &resilience.Stats{}, &resilience.Stats{}

	gc := &grpcClient{}
	for i := 0; i < *grpcConns; i++ {
		conn, err := grpc.NewClient(*grpcAddr,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(ctx context.Context, a string) (net.Conn, error) { return dialer(gWire)(ctx, "tcp", a) }),
			grpc.WithUnaryInterceptor(resilience.UnaryClientRetry(pol, gStats)))
		if err != nil {
			panic(err)
		}
		gc.conns = append(gc.conns, pb.NewImageMetadataServiceClient(conn))
	}
	tr := &http.Transport{DialContext: dialer(rWire), MaxIdleConns: 512, MaxIdleConnsPerHost: 512, IdleConnTimeout: 90 * time.Second}
	rc := &restClient{base: *restBase, hc: &http.Client{Transport: &resilience.RetryTransport{Base: tr, Policy: pol, Stats: rStats}}}

	// ---- seed ----
	runID := time.Now().Unix()
	fmt.Fprintf(os.Stderr, "seeding %d images over %d users...\n", *seedN, *users)
	seeds := make([]seedImg, *seedN)
	var wg sync.WaitGroup
	var idx atomic.Int64
	for w := 0; w < 32; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := idx.Add(1) - 1
				if i >= int64(*seedN) {
					return
				}
				owner := i%int64(*users) + 1
				var resp *pb.CreateImageResponse
				var err error
				for try := 0; try < 20; try++ { // seeding: be patient on back-pressure (queue full)
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					resp, err = gc.c().CreateImage(uctx(ctx, owner, resilience.IdempotencyKeyMD, fmt.Sprintf("seed-%d-%d", runID, i)), newCreateReq(int(i)))
					if err == nil {
						_, err = gc.c().CompleteUpload(uctx(ctx, owner), &pb.CompleteUploadRequest{ImageId: resp.ImageId})
					}
					cancel()
					if err == nil {
						break
					}
					time.Sleep(200 * time.Millisecond)
				}
				if err != nil {
					fmt.Fprintln(os.Stderr, "seed error (image", i, "):", err)
					os.Exit(1)
				}
				seeds[i] = seedImg{resp.ImageId, owner}
			}
		}()
	}
	wg.Wait()
	// Wait until the processing workers have marked every seeded image READY
	// (otherwise non-owner GETs return 404 and pollute the measurement).
	for i := len(seeds) - 1; i >= 0; i -= 97 {
		for {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			img, err := gc.c().GetImage(uctx(ctx, seeds[i].owner), &pb.GetImageRequest{ImageId: seeds[i].id})
			cancel()
			if err == nil && img.Status == pb.ImageStatus_IMAGE_STATUS_READY {
				break
			}
			time.Sleep(200 * time.Millisecond)
		}
	}
	// Let the system settle after seeding: processing workers, Postgres checkpoint /
	// autovacuum after 20k inserts (slow on Docker Desktop's virtualized disk).
	fmt.Fprintf(os.Stderr, "seeded; settling for %s...\n", *settle)
	time.Sleep(*settle)

	// preflight: the service must be up and the seeded data must still be there,
	// otherwise the numbers are garbage (container restarted, DB volume reset, ...).
	preflight := func() {
		probe := seeds[0]
		for i := 0; i < 30; i++ {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_, gerr := gc.c().GetImage(uctx(ctx, probe.owner), &pb.GetImageRequest{ImageId: probe.id})
			_, _, rerr := rc.get(ctx, probe.owner, probe.id)
			cancel()
			if gerr == nil && rerr == nil {
				return
			}
			if status.Code(gerr) == codes.NotFound {
				fmt.Fprintln(os.Stderr, "ABORT: seeded images are gone - the database was reset during the run (docker compose down -v / up?). Nothing written.")
				os.Exit(2)
			}
			fmt.Fprintf(os.Stderr, "preflight: service not ready (grpc: %v, rest: %v), waiting...\n", gerr, rerr)
			time.Sleep(time.Second)
		}
		fmt.Fprintln(os.Stderr, "ABORT: service unreachable for 30 s (container crashed or was stopped?). Check: docker compose ps -a; docker compose logs server")
		os.Exit(2)
	}

	type key struct {
		proto, sc string
		rps       int
	}
	runs := map[key][]Result{}
	var order []key
	for rep := 0; rep < *reps; rep++ {
		for _, item := range strings.Split(*plan, ",") {
			sc, rs, _ := strings.Cut(item, "@")
			rps, _ := strconv.Atoi(rs) // "max" -> 0 -> closed loop
			type pair struct {
				c client
				w *counter
				s *resilience.Stats
			}
			pairs := []pair{{rc, rWire, rStats}, {gc, gWire, gStats}}
			if rep%2 == 1 { // alternate order to cancel warm-cache / GC ordering bias
				pairs[0], pairs[1] = pairs[1], pairs[0]
			}
			wk := *workers
			if rps == 0 {
				wk = 32
			}
			for _, pr := range pairs {
				preflight()
				run(pr.c, pr.w, pr.s, sc, rps, wk, *warm, seeds, *users, *timeout) // warm-up, discarded
				r := run(pr.c, pr.w, pr.s, sc, rps, wk, *dur, seeds, *users, *timeout)
				fmt.Fprintf(os.Stderr, "rep%d %-26s %-6s %5d rps (ach %6.0f) | p50 %7.2f p95 %7.2f p99 %7.2f ms | req %5.0f B resp %6.0f B wire %7.0f B | err %d retries %d %s\n",
					rep, r.Protocol, r.Scenario, r.TargetRPS, r.AchRPS, r.P50, r.P95, r.P99, r.ReqBytes, r.RespBytes, r.WirePerCall, r.Errors, r.Retries, r.FirstErr)
				k := key{r.Protocol, sc, rps}
				if _, ok := runs[k]; !ok {
					order = append(order, k)
				}
				runs[k] = append(runs[k], r)
			}
		}
	}
	median := func(rs []Result, f func(Result) float64) float64 {
		v := make([]float64, len(rs))
		for i, r := range rs {
			v[i] = f(r)
		}
		sort.Float64s(v)
		return v[len(v)/2]
	}
	var results []Result
	for _, k := range order {
		rs := runs[k]
		m := rs[0]
		m.P50 = median(rs, func(r Result) float64 { return r.P50 })
		m.P95 = median(rs, func(r Result) float64 { return r.P95 })
		m.P99 = median(rs, func(r Result) float64 { return r.P99 })
		m.Max = median(rs, func(r Result) float64 { return r.Max })
		m.Mean = median(rs, func(r Result) float64 { return r.Mean })
		m.AchRPS = median(rs, func(r Result) float64 { return r.AchRPS })
		m.WirePerCall = median(rs, func(r Result) float64 { return r.WirePerCall })
		m.Calls, m.Errors, m.Retries = 0, 0, 0
		for _, r := range rs {
			m.Calls += r.Calls
			m.Errors += r.Errors
			m.Retries += r.Retries
		}
		results = append(results, m)
		fmt.Fprintf(os.Stderr, "MEDIAN %-26s %-6s %5d | ach %6.0f | p50 %7.2f p95 %7.2f p99 %7.2f | resp %6.0f B wire %7.0f B | err %d\n",
			m.Protocol, m.Scenario, m.TargetRPS, m.AchRPS, m.P50, m.P95, m.P99, m.RespBytes, m.WirePerCall, m.Errors)
	}
	b, _ := json.MarshalIndent(results, "", "  ")
	_ = os.WriteFile(*out, b, 0o644)
	fmt.Fprintln(os.Stderr, "written", *out)
}
