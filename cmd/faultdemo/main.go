// faultdemo proves the idempotency + retry design under injected failures.
//
// Run the server with faults, e.g.:
//
//	server -grpc :9091 -http :8081 -fault-fail 0.1 -fault-drop 0.2 -fault-methods CreateImage
//
// Then three clients each perform N logical "upload" operations:
//
//	A) correct : one Idempotency-Key per logical operation, reused by every retry
//	B) naive   : retries, but a NEW key per attempt (what a buggy client does)
//	C) no retry: one attempt, no retry at all
//
// and we count rows actually created in PostgreSQL for each client's owner.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strconv"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	pb "github.com/ybray-almat/imagehost/gen/imagemeta/v1"
	"github.com/ybray-almat/imagehost/internal/resilience"
)

type Row struct {
	Client       string `json:"client"`
	Logical      int    `json:"logical_ops"`
	ClientOK     int    `json:"client_success"`
	ClientFailed int    `json:"client_failed"`
	Attempts     int64  `json:"attempts"`
	RowsInDB     int    `json:"rows_in_db"`
	Duplicates   int    `json:"duplicates"`
	Lost         int    `json:"lost_ops"`
}

func ctxFor(owner int64, key string) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	md := []string{"x-user-id", strconv.FormatInt(owner, 10)}
	if key != "" {
		md = append(md, resilience.IdempotencyKeyMD, key)
	}
	return metadata.AppendToOutgoingContext(ctx, md...), cancel
}

func req(i int) *pb.CreateImageRequest {
	return &pb.CreateImageRequest{Title: fmt.Sprintf("op-%d", i), ContentType: "image/jpeg", SizeBytes: 1_000_000}
}

// countRows pages through the owner's images (owner sees PENDING too) and counts per title.
func countRows(c pb.ImageMetadataServiceClient, owner int64) (rows int, perTitle map[string]int) {
	perTitle = map[string]int{}
	cursor := ""
	for {
		ctx, cancel := ctxFor(owner, "")
		r, err := c.ListUserImages(ctx, &pb.ListUserImagesRequest{UserId: owner, Cursor: cursor, PageSize: 100})
		cancel()
		if err != nil { // listing is not faulted; retry quickly if it is
			time.Sleep(10 * time.Millisecond)
			continue
		}
		for _, img := range r.Images {
			rows++
			perTitle[img.Title]++
		}
		if r.NextCursor == "" {
			return
		}
		cursor = r.NextCursor
	}
}

func main() {
	addr := flag.String("grpc", "localhost:9091", "faulty server")
	n := flag.Int("n", 500, "logical operations per client")
	base := flag.Int64("owner", time.Now().Unix()%1_000_000*10, "owner id base (unique per run)")
	out := flag.String("out", "fault_results.json", "")
	flag.Parse()

	pol := resilience.DefaultPolicy()
	pol.Budget = resilience.NewBudget(0.5, 50) // allow enough retries for a 30% fault rate demo
	stA := &resilience.Stats{}
	connA, _ := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithUnaryInterceptor(resilience.UnaryClientRetry(pol, stA)))
	connRaw, _ := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	a := pb.NewImageMetadataServiceClient(connA)
	raw := pb.NewImageMetadataServiceClient(connRaw)

	var rows []Row

	// A) correct
	{
		owner := *base + 1
		r := Row{Client: "A: key per operation + retries", Logical: *n}
		for i := 0; i < *n; i++ {
			ctx, cancel := ctxFor(owner, resilience.NewIdempotencyKey())
			if _, err := a.CreateImage(ctx, req(i)); err == nil {
				r.ClientOK++
			} else {
				r.ClientFailed++
			}
			cancel()
		}
		calls, retries, _ := stA.Snapshot()
		r.Attempts = calls + retries
		rows = append(rows, finish(r, raw, owner))
	}
	// B) naive: retry with a fresh key each attempt
	{
		owner := *base + 2
		r := Row{Client: "B: new key per attempt + retries", Logical: *n}
		for i := 0; i < *n; i++ {
			ok := false
			for attempt := 0; attempt < 3 && !ok; attempt++ {
				r.Attempts++
				ctx, cancel := ctxFor(owner, resilience.NewIdempotencyKey())
				_, err := raw.CreateImage(ctx, req(i))
				cancel()
				ok = err == nil
				if !ok {
					time.Sleep(pol.Backoff(attempt + 1))
				}
			}
			if ok {
				r.ClientOK++
			} else {
				r.ClientFailed++
			}
		}
		rows = append(rows, finish(r, raw, owner))
	}
	// C) no retries
	{
		owner := *base + 3
		r := Row{Client: "C: no retries", Logical: *n}
		for i := 0; i < *n; i++ {
			r.Attempts++
			ctx, cancel := ctxFor(owner, resilience.NewIdempotencyKey())
			if _, err := raw.CreateImage(ctx, req(i)); err == nil {
				r.ClientOK++
			} else {
				r.ClientFailed++
			}
			cancel()
		}
		rows = append(rows, finish(r, raw, owner))
	}

	for _, r := range rows {
		fmt.Printf("%-36s ops=%d ok=%d failed=%d attempts=%d rows=%d duplicates=%d lost=%d\n",
			r.Client, r.Logical, r.ClientOK, r.ClientFailed, r.Attempts, r.RowsInDB, r.Duplicates, r.Lost)
	}
	b, _ := json.MarshalIndent(rows, "", "  ")
	_ = os.WriteFile(*out, b, 0o644)
}

func finish(r Row, c pb.ImageMetadataServiceClient, owner int64) Row {
	total, per := countRows(c, owner)
	r.RowsInDB = total
	for _, k := range per {
		if k > 1 {
			r.Duplicates += k - 1
		}
	}
	r.Lost = r.Logical - len(per) // operations the client gave up on that never committed
	return r
}
