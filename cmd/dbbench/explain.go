package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
)

const cols = `i.image_id, i.public_id, i.owner_id, coalesce(i.album_id,0), i.status::text, i.privacy::text,
 i.title, i.description, i.tags, i.size_bytes, i.width, i.height, i.sha256, i.content_type, i.storage_key,
 i.variants, i.version, i.created_at, coalesce(s.view_count,0)`

type explainCase struct {
	Name     string `json:"name"`
	What     string `json:"what"`
	Before   string `json:"before_sql"`
	After    string `json:"after_sql"`
	Rollback bool   `json:"rollback"`
}

type ExplainResult struct {
	explainCase
	BeforeMs     float64 `json:"before_exec_ms"`
	AfterMs      float64 `json:"after_exec_ms"`
	BeforePlanMs float64 `json:"before_planning_ms"`
	AfterPlanMs  float64 `json:"after_planning_ms"`
	BeforeBufs   int64   `json:"before_buffers"`
	AfterBufs    int64   `json:"after_buffers"`
	BeforeNode   string  `json:"before_top_access"`
	AfterNode    string  `json:"after_top_access"`
}

func explainCases() []explainCase {
	ownerList := func(includePrivate bool, cursor string) string {
		return fmt.Sprintf(`SELECT %s FROM images i LEFT JOIN image_stats s ON s.image_id = i.image_id
 WHERE i.owner_id = 1 AND i.status <> 'DELETED' AND (%t OR (i.status = 'READY' AND i.privacy <> 'PRIVATE'))%s
 ORDER BY i.created_at DESC, i.image_id DESC LIMIT 20`, cols, includePrivate, cursor)
	}
	tagBefore := func(tag, cursor string) string {
		return fmt.Sprintf(`SELECT %s FROM images i LEFT JOIN image_stats s ON s.image_id = i.image_id
 WHERE i.tags @> ARRAY['%s']::text[] AND i.status = 'READY' AND i.privacy = 'PUBLIC'%s
 ORDER BY i.created_at DESC, i.image_id DESC LIMIT 20`, cols, tag, strings.ReplaceAll(cursor, "t.", "i."))
	}
	tagAfter := func(tag, cursor string) string {
		return fmt.Sprintf(`SELECT %s FROM image_tags t JOIN images i ON i.image_id = t.image_id
 LEFT JOIN image_stats s ON s.image_id = i.image_id
 WHERE t.tag = '%s' AND i.status = 'READY' AND i.privacy = 'PUBLIC'%s
 ORDER BY t.created_at DESC, t.image_id DESC LIMIT 20`, cols, tag, cursor)
	}
	deep := ` AND (t.created_at, t.image_id) < (now() - interval '200 days', 9223372036854775807)`
	get := fmt.Sprintf(`SELECT %s FROM images i LEFT JOIN image_stats s ON s.image_id = i.image_id WHERE i.image_id = 500000`, cols)
	flush := `UPDATE image_stats s SET view_count = s.view_count + d.n
 FROM unnest(ARRAY(SELECT (random() * 999999)::bigint + 1 FROM generate_series(1, 5000)), array_fill(3::bigint, ARRAY[5000])) AS d(id, n)
 WHERE s.image_id = d.id`
	return []explainCase{
		{Name: "01_get_image", What: "GetImage by PK (cache miss path)", Before: get, After: get},
		{Name: "02_list_owner_public", What: "Gallery of the heaviest user (37k images) seen by another user, page 1", Before: ownerList(false, ""), After: ownerList(false, "")},
		{Name: "03_list_owner_deep", What: "Same gallery, deep keyset page (cursor 200 days back)", Before: ownerList(false, strings.ReplaceAll(deep, "t.", "i.")), After: ownerList(false, strings.ReplaceAll(deep, "t.", "i."))},
		{Name: "04_list_tag_hot", What: "Browse the hottest tag 'nature' (230k images), page 1", Before: tagBefore("nature", ""), After: tagAfter("nature", "")},
		{Name: "05_list_tag_hot_deep", What: "Hot tag, deep keyset page (cursor 200 days back)", Before: tagBefore("nature", deep), After: tagAfter("nature", deep)},
		{Name: "06_list_tag_mid", What: "Mid-popularity tag 'cats' (58k images), page 1", Before: tagBefore("cats", ""), After: tagAfter("cats", "")},
		{Name: "07_list_tag_rare", What: "Long-tail tag 'tag200' (~3.8k images), page 1", Before: tagBefore("tag200", ""), After: tagAfter("tag200", "")},
		{Name: "08_idem_lookup", What: "Idempotency-key lookup inside CreateImage",
			Before: `SELECT method, request_hash, resource_id FROM idempotency_keys WHERE owner_id = 124 AND idem_key = 'seed-123'`,
			After: `SELECT method, request_hash, resource_id FROM idempotency_keys WHERE owner_id = 124 AND idem_key = 'seed-123'
 AND created_at > now() - interval '24 hours' AND created_at < now() + interval '1 hour' ORDER BY created_at DESC LIMIT 1`},
		{Name: "09_view_flush", What: "View-counter flush, 5000 rows (UPDATE ... FROM unnest), rolled back", Before: flush, After: flush, Rollback: true},
	}
}

var (
	reExec = regexp.MustCompile(`Execution Time: ([\d.]+) ms`)
	rePlan = regexp.MustCompile(`Planning Time: ([\d.]+) ms`)
	reNum  = regexp.MustCompile(`(hit|read)=(\d+)`)
	reNode = regexp.MustCompile(`(Seq Scan|Parallel Seq Scan|Index Only Scan(?: Backward)?|Index Scan(?: Backward)?|Bitmap Index Scan|Parallel Bitmap Heap Scan|Bitmap Heap Scan) (?:using (\S+) )?on (\S+)`)
)

func runExplain(ctx context.Context, conn *pgx.Conn, sql string, rollback bool) (string, error) {
	tx, err := conn.Begin(ctx)
	if err != nil {
		return "", err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, "SELECT setseed(0.5)"); err != nil {
		return "", err
	}
	if !rollback {
		if _, err := tx.Exec(ctx, sql); err != nil {
			return "", err
		}
	}
	rows, err := tx.Query(ctx, "EXPLAIN (ANALYZE, BUFFERS, SETTINGS) "+sql, pgx.QueryExecModeSimpleProtocol)
	if err != nil {
		return "", err
	}
	lines, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return "", err
	}
	return strings.Join(lines, "\n"), nil
}

func parsePlan(plan string) (exec, planning float64, bufs int64, node string) {
	if m := reExec.FindStringSubmatch(plan); m != nil {
		exec, _ = strconv.ParseFloat(m[1], 64)
	}
	if m := rePlan.FindStringSubmatch(plan); m != nil {
		planning, _ = strconv.ParseFloat(m[1], 64)
	}
	for _, line := range strings.Split(plan, "\n") {
		if strings.Contains(line, "Buffers:") {
			for _, m := range reNum.FindAllStringSubmatch(line, -1) {
				n, _ := strconv.ParseInt(m[2], 10, 64)
				bufs += n
			}
			break
		}
	}
	var nodes []string
	seen := map[string]bool{}
	for _, m := range reNode.FindAllStringSubmatch(plan, -1) {
		s := m[1] + " " + m[3]
		if m[2] != "" {
			s = m[1] + " " + m[2]
		}
		if !seen[s] {
			seen[s] = true
			nodes = append(nodes, s)
		}
	}
	return exec, planning, bufs, strings.Join(nodes, " + ")
}

func explain(ctx context.Context, c *config) error {
	dir := filepath.Join(c.out, "explain")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	before, err := connect(ctx, c.primary, c.beforeDB)
	if err != nil {
		return err
	}
	defer before.Close(ctx)
	after, err := connect(ctx, c.primary, c.afterDB)
	if err != nil {
		return err
	}
	defer after.Close(ctx)

	var results []ExplainResult
	var md strings.Builder
	md.WriteString("| # | Query | Before: access path | Before ms | After: access path | After ms | Buffers before → after |\n|---|---|---|---|---|---|---|\n")
	for _, ec := range explainCases() {
		r := ExplainResult{explainCase: ec}
		for _, side := range []struct {
			tag  string
			conn *pgx.Conn
			sql  string
			ms   *float64
			pms  *float64
			bufs *int64
			node *string
		}{
			{"before", before, ec.Before, &r.BeforeMs, &r.BeforePlanMs, &r.BeforeBufs, &r.BeforeNode},
			{"after", after, ec.After, &r.AfterMs, &r.AfterPlanMs, &r.AfterBufs, &r.AfterNode},
		} {
			plan, err := runExplain(ctx, side.conn, side.sql, ec.Rollback)
			if err != nil {
				return fmt.Errorf("%s %s: %w", ec.Name, side.tag, err)
			}
			*side.ms, *side.pms, *side.bufs, *side.node = parsePlan(plan)
			body := fmt.Sprintf("-- %s (%s)\n-- %s\n\n%s;\n\n%s\n", ec.Name, side.tag, ec.What, side.sql, plan)
			if err := os.WriteFile(filepath.Join(dir, ec.Name+"."+side.tag+".txt"), []byte(body), 0o644); err != nil {
				return err
			}
		}
		log.Printf("[explain] %-22s before %9.3f ms (%s) | after %8.3f ms (%s)", ec.Name, r.BeforeMs, r.BeforeNode, r.AfterMs, r.AfterNode)
		fmt.Fprintf(&md, "| %s | %s | %s | %.3f | %s | %.3f | %d → %d |\n", strings.SplitN(ec.Name, "_", 2)[0], ec.What, r.BeforeNode, r.BeforeMs, r.AfterNode, r.AfterMs, r.BeforeBufs, r.AfterBufs)
		results = append(results, r)
	}
	if err := os.WriteFile(filepath.Join(dir, "SUMMARY.md"), []byte(md.String()), 0o644); err != nil {
		return err
	}
	writeJSON(filepath.Join(c.out, "explain.json"), results)
	return nil
}
