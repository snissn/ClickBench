package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"

	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func buildFixtureTSV(rows int) string {
	var sb strings.Builder
	referers := []string{
		"https://www.example.com/a/b",
		"http://example.com/longer/path/here",
		"https://docs.golang.org/pkg/regexp/",
		"https://news.ycombinator.com/item?id=1",
		"",
	}
	phrases := []string{"treedb", "clickbench", "", "sql", "treedb"}
	for i := 0; i < rows; i++ {
		cols := make([]string, len(hitColumns))
		for cIdx, col := range hitColumns {
			if col.kind == colInt {
				cols[cIdx] = "0"
			} else {
				cols[cIdx] = ""
			}
		}
		cols[0] = strconv.Itoa(100000 + i)                    // WatchID
		cols[2] = fmt.Sprintf("Page Title %d", i%3)           // Title
		cols[4] = fmt.Sprintf("2013-07-14 10:%02d:15", 15+i%2) // EventTime
		cols[5] = "2013-07-14"                                // EventDate
		cols[6] = "62"                                        // CounterID
		cols[7] = strconv.Itoa(1000 + i%3)                    // ClientIP
		cols[8] = strconv.Itoa(200 + i%2)                     // RegionID
		cols[9] = strconv.Itoa(101 + i%3)                     // UserID
		cols[13] = fmt.Sprintf("https://site.test/p/%d", i%4) // URL
		cols[14] = referers[i%len(referers)]                  // Referer
		cols[15] = "0"                                        // IsRefresh
		cols[20] = "1920"                                     // ResolutionWidth
		cols[21] = "1080"                                     // ResolutionHeight
		cols[34] = "Pixel"                                    // MobilePhoneModel
		cols[39] = phrases[i%len(phrases)]                    // SearchPhrase
		cols[40] = strconv.Itoa(i % 2)                        // AdvEngineID
		cols[45] = cols[4]                                    // ClientEventTime
		cols[61] = "0"                                        // DontCountHits
		cols[63] = "R"                                        // HitColor
		cols[64] = cols[4]                                    // LocalEventTime
		sb.WriteString(strings.Join(cols, "\t"))
		sb.WriteByte('\n')
	}
	return sb.String()
}

func TestClickBenchTreeDBEndToEnd(t *testing.T) {
	tmpDir := t.TempDir()
	dbDir := filepath.Join(tmpDir, "treedb-data")
	tsvPath := filepath.Join(tmpDir, "hits.tsv")
	tsvContent := buildFixtureTSV(10)
	if err := os.WriteFile(tsvPath, []byte(tsvContent), 0o644); err != nil {
		t.Fatalf("write fixture tsv: %v", err)
	}

	// 1. Load 10 rows from TSV via TemplateV1Encoder.
	var loadOut bytes.Buffer
	if err := runLoad([]string{
		"-db-dir", dbDir,
		"-input", tsvPath,
		"-batch-size", "4",
		"-profile", "fast",
		"-format", "template-v1",
	}, &loadOut); err != nil {
		t.Fatalf("runLoad failed: %v", err)
	}
	var stats loadStats
	if err := json.Unmarshal(loadOut.Bytes(), &stats); err != nil {
		t.Fatalf("unmarshal loadStats: %v (raw=%q)", err, loadOut.String())
	}
	if stats.Rows != 10 {
		t.Fatalf("loaded rows = %d, want 10", stats.Rows)
	}
	if stats.WALExcludedBytes <= 0 {
		t.Fatalf("expected wal_excluded_bytes > 0, got %d", stats.WALExcludedBytes)
	}

	// 2. Count.
	var countOut bytes.Buffer
	if err := runCount([]string{"-db-dir", dbDir}, &countOut); err != nil {
		t.Fatalf("runCount failed: %v", err)
	}
	if got := strings.TrimSpace(countOut.String()); got != "10" {
		t.Fatalf("count = %q, want 10", got)
	}

	// 3. Data-size (WAL-excluded durable bytes).
	var sizeOut bytes.Buffer
	if err := runDataSize([]string{"-db-dir", dbDir}, &sizeOut); err != nil {
		t.Fatalf("runDataSize failed: %v", err)
	}
	sz, err := strconv.ParseInt(strings.TrimSpace(sizeOut.String()), 10, 64)
	if err != nil || sz <= 0 {
		t.Fatalf("data-size = %q (err=%v), want positive integer", sizeOut.String(), err)
	}

	// 4. Query Q00, Q18, Q28, Q42 via runQuery (both -sql and stdin, tsv & json & null).
	queryChecks := []struct {
		name      string
		sql       string
		format    string
		useStdin  bool
		wantSub   string
	}{
		{
			name:     "Q00_stdin_tsv",
			sql:      "SELECT COUNT(*) FROM hits;",
			format:   "tsv",
			useStdin: true,
			wantSub:  "10",
		},
		{
			name:    "Q18_json",
			sql:     "SELECT UserID, extract(minute FROM EventTime) AS m, SearchPhrase, COUNT(*) FROM hits GROUP BY UserID, m, SearchPhrase ORDER BY COUNT(*) DESC LIMIT 10;",
			format:  "json",
			wantSub: "treedb",
		},
		{
			name:    "Q28_official_null",
			sql:     "SELECT REGEXP_REPLACE(Referer, '^https?://(?:www\\.)?([^/]+)/.*$', '\\1') AS k, AVG(length(Referer)) AS l, COUNT(*) AS c, MIN(Referer) FROM hits WHERE Referer <> '' GROUP BY k HAVING COUNT(*) > 100000 ORDER BY l DESC LIMIT 25;",
			format:  "null",
			wantSub: "",
		},
		{
			name:    "Q42_tsv",
			sql:     "SELECT DATE_TRUNC('minute', EventTime) AS M, COUNT(*) AS PageViews FROM hits WHERE CounterID = 62 AND EventDate >= '2013-07-14' AND EventDate <= '2013-07-15' AND IsRefresh = 0 AND DontCountHits = 0 GROUP BY DATE_TRUNC('minute', EventTime) ORDER BY DATE_TRUNC('minute', EventTime) LIMIT 10 OFFSET 0;",
			format:  "tsv",
			wantSub: "2013-07-14 10:15:00",
		},
	}

	for _, tc := range queryChecks {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			args := []string{"-db-dir", dbDir, "-format", tc.format, "-tries", "1"}
			var stdin *strings.Reader
			if tc.useStdin {
				stdin = strings.NewReader(tc.sql)
			} else {
				stdin = strings.NewReader("")
				args = append(args, "-sql", tc.sql)
			}
			if err := runQuery(args, stdin, &stdout, &stderr); err != nil {
				t.Fatalf("runQuery(%s) failed: %v", tc.name, err)
			}
			if tc.wantSub != "" && !strings.Contains(stdout.String(), tc.wantSub) {
				t.Fatalf("runQuery(%s) stdout=%q, want substring %q", tc.name, stdout.String(), tc.wantSub)
			}
			if tc.format == "null" && stdout.Len() != 0 {
				t.Fatalf("runQuery(%s) format=null produced stdout=%q", tc.name, stdout.String())
			}
			elapsedStr := strings.TrimSpace(stderr.String())
			if _, err := strconv.ParseFloat(elapsedStr, 64); err != nil {
				t.Fatalf("runQuery(%s) stderr=%q is not a float seconds timing: %v", tc.name, elapsedStr, err)
			}
		})
	}

	// 5. Full 43-query bench against treedb/queries.sql.
	queriesPath := filepath.Join("..", "..", "queries.sql")
	outJSON := filepath.Join(tmpDir, "bench_summary.json")
	var benchOut bytes.Buffer
	if err := runBench([]string{
		"-db-dir", dbDir,
		"-queries-file", queriesPath,
		"-tries", "2",
		"-out", outJSON,
	}, &benchOut); err != nil {
		t.Fatalf("runBench failed: %v", err)
	}
	var summary benchSummary
	if err := json.Unmarshal(benchOut.Bytes(), &summary); err != nil {
		t.Fatalf("unmarshal benchSummary: %v", err)
	}
	if summary.TotalQueries != 43 || summary.Passed != 43 || summary.Failed != 0 {
		for _, q := range summary.Queries {
			if !q.Passed {
				t.Errorf("%s failed: %s (sql=%s)", q.ID, q.Error, q.SQL)
			}
		}
		t.Fatalf("bench summary: passed=%d failed=%d total=%d, want 43/0/43", summary.Passed, summary.Failed, summary.TotalQueries)
	}
	if _, err := os.Stat(outJSON); err != nil {
		t.Fatalf("expected out JSON %q to exist: %v", outJSON, err)
	}

	// 6. Gzip input load + max-rows cap.
	gzPath := filepath.Join(tmpDir, "hits.tsv.gz")
	gzFile, err := os.Create(gzPath)
	if err != nil {
		t.Fatalf("create gz: %v", err)
	}
	gzw := gzip.NewWriter(gzFile)
	if _, err := gzw.Write([]byte(tsvContent)); err != nil {
		t.Fatalf("write gz: %v", err)
	}
	if err := gzw.Close(); err != nil {
		t.Fatalf("close gzw: %v", err)
	}
	if err := gzFile.Close(); err != nil {
		t.Fatalf("close gzFile: %v", err)
	}
	gzDB := filepath.Join(tmpDir, "treedb-gz")
	var gzLoadOut bytes.Buffer
	if err := runLoad([]string{
		"-db-dir", gzDB,
		"-input", gzPath,
		"-max-rows", "5",
	}, &gzLoadOut); err != nil {
		t.Fatalf("runLoad(gz) failed: %v", err)
	}
	var gzCount bytes.Buffer
	if err := runCount([]string{"-db-dir", gzDB}, &gzCount); err != nil {
		t.Fatalf("runCount(gz) failed: %v", err)
	}
	if got := strings.TrimSpace(gzCount.String()); got != "5" {
		t.Fatalf("gz count = %q, want 5", got)
	}

	// 7. Version.
	var verOut bytes.Buffer
	if err := runVersion(nil, &verOut); err != nil {
		t.Fatalf("runVersion failed: %v", err)
	}
	if !strings.Contains(verOut.String(), "TreeDB") {
		t.Fatalf("unexpected version output: %q", verOut.String())
	}
}

func TestClickBenchColumnarParity(t *testing.T) {
	tmpDir := t.TempDir()
	tsvPath := filepath.Join(tmpDir, "hits.tsv")
	if err := os.WriteFile(tsvPath, []byte(buildFixtureTSV(32)), 0o644); err != nil {
		t.Fatalf("write fixture tsv: %v", err)
	}
	queriesPath := filepath.Join("..", "..", "queries.sql")
	queries, err := loadQueriesFile(queriesPath)
	if err != nil {
		t.Fatalf("loadQueriesFile: %v", err)
	}

	layouts := []string{"none", "sidecar", "shredded"}
	dbDirs := make(map[string]string, len(layouts))
	for _, layout := range layouts {
		dbDir := filepath.Join(tmpDir, "db-"+layout)
		dbDirs[layout] = dbDir
		var loadOut bytes.Buffer
		if err := runLoad([]string{
			"-db-dir", dbDir,
			"-input", tsvPath,
			"-batch-size", "16",
			"-columnar-layout", layout,
		}, &loadOut); err != nil {
			t.Fatalf("runLoad(layout=%s) failed: %v", layout, err)
		}
		var st loadStats
		if err := json.Unmarshal(loadOut.Bytes(), &st); err != nil {
			t.Fatalf("unmarshal loadStats(%s): %v", layout, err)
		}
		if st.Rows != 32 || st.ColumnarLayout != layout {
			t.Fatalf("layout=%s loadStats=%+v, want rows=32 layout=%s", layout, st, layout)
		}
	}

	// Verify full 43-query bench passes and uses columnar_scan on sidecar & shredded.
	for _, layout := range []string{"sidecar", "shredded"} {
		var benchOut bytes.Buffer
		if err := runBench([]string{
			"-db-dir", dbDirs[layout],
			"-queries-file", queriesPath,
			"-tries", "1",
		}, &benchOut); err != nil {
			t.Fatalf("runBench(layout=%s) failed: %v", layout, err)
		}
		var sum benchSummary
		if err := json.Unmarshal(benchOut.Bytes(), &sum); err != nil {
			t.Fatalf("unmarshal benchSummary(%s): %v", layout, err)
		}
		if sum.Passed != 43 || sum.Failed != 0 {
			for _, q := range sum.Queries {
				if !q.Passed {
					t.Errorf("layout=%s %s failed: %s", layout, q.ID, q.Error)
				}
			}
			t.Fatalf("layout=%s passed=%d failed=%d, want 43/0", layout, sum.Passed, sum.Failed)
		}
		columnarRoutes := 0
		for _, q := range sum.Queries {
			if strings.Contains(strings.ToLower(q.Route), "columnar") {
				columnarRoutes++
			}
		}
		if columnarRoutes < 30 {
			t.Fatalf("layout=%s expected >=30 columnar_scan routes across 43 queries, got %d", layout, columnarRoutes)
		}
		t.Logf("layout=%s: 43/43 passed, %d/43 columnar routes, wal_excluded=%d B", layout, columnarRoutes, sum.WALExcludedBytes)
	}

	// Verify output parity across all 43 queries: none vs sidecar vs shredded.
	// Open each DB once so the 43-query parity pass completes in <1s.
	runAllTSV := func(dbDir string) [][]string {
		profile, err := resolveReadProfile(dbDir, "")
		if err != nil {
			t.Fatalf("resolveReadProfile(%s): %v", dbDir, err)
		}
		_, mgr, closeAll, err := openBackend(dbDir, profile)
		if err != nil {
			t.Fatalf("openBackend(%s): %v", dbDir, err)
		}
		defer func() { _ = closeAll() }()
		db := tdbsql.OpenDB(mgr, tdbsql.WithMaxMemoryBytes(1<<30))
		defer func() { _ = db.Close() }()

		ctx := context.Background()
		out := make([][]string, len(queries))
		for i, q := range queries {
			var buf bytes.Buffer
			if _, err := executeQuery(ctx, db, q, "tsv", &buf); err != nil {
				t.Fatalf("executeQuery(%s, Q%02d) failed: %v", dbDir, i, err)
			}
			raw := strings.TrimRight(buf.String(), "\n")
			if raw == "" {
				out[i] = nil
			} else {
				out[i] = strings.Split(raw, "\n")
			}
		}
		return out
	}

	baseResults := runAllTSV(dbDirs["none"])
	for _, layout := range []string{"sidecar", "shredded"} {
		gotResults := runAllTSV(dbDirs[layout])
		for i := range queries {
			wantRows := append([]string(nil), baseResults[i]...)
			gotRows := append([]string(nil), gotResults[i]...)
			if len(wantRows) != len(gotRows) {
				t.Errorf("Q%02d row count mismatch (none vs %s): want %d, got %d\nsql: %s",
					i, layout, len(wantRows), len(gotRows), queries[i])
				continue
			}
			// Q17 (unordered LIMIT 10), Q18/Q31/Q32 (ORDER BY count DESC LIMIT 10
			// with many tied count=1 groups) can legitimately select different
			// tied rows on the LIMIT boundary. Verify exact row count and that
			// every returned row appears in the full unlimited row-store result.
			if i == 17 || i == 18 || i == 31 || i == 32 {
				unlimitedSQL := strings.Replace(queries[i], " LIMIT 10;", ";", 1)
				profile, _ := resolveReadProfile(dbDirs["none"], "")
				_, mgr, closeAll, err := openBackend(dbDirs["none"], profile)
				if err != nil {
					t.Fatalf("open none for unlimited Q%02d: %v", i, err)
				}
				db := tdbsql.OpenDB(mgr, tdbsql.WithMaxMemoryBytes(1<<30))
				var buf bytes.Buffer
				if _, err := executeQuery(context.Background(), db, unlimitedSQL, "tsv", &buf); err != nil {
					_ = db.Close()
					_ = closeAll()
					t.Fatalf("unlimited Q%02d failed: %v", i, err)
				}
				_ = db.Close()
				_ = closeAll()
				valid := make(map[string]bool)
				for _, line := range strings.Split(strings.TrimRight(buf.String(), "\n"), "\n") {
					valid[line] = true
				}
				for _, r := range gotRows {
					if !valid[r] {
						t.Errorf("Q%02d (%s) returned row not in unlimited none result: %q", i, layout, r)
					}
				}
				continue
			}
			// Compare sorted rows so non-deterministic tie-breaking on equal
			// ORDER BY keys (or unordered LIMIT queries like Q17) does not
			// produce false positives while every value is verified exact.
			sort.Strings(wantRows)
			sort.Strings(gotRows)
			if strings.Join(wantRows, "\n") != strings.Join(gotRows, "\n") {
				t.Errorf("Q%02d parity mismatch (none vs %s):\nsql: %s\nnone:\n%s\n%s:\n%s",
					i, layout, queries[i], strings.Join(wantRows, "\n"), layout, strings.Join(gotRows, "\n"))
			}
		}
	}
}

func TestIsWALPath(t *testing.T) {
	root := "/db"
	cases := []struct {
		path string
		want bool
	}{
		{"/db/wal/000001.log", true},
		{"/db/command_wal/seg-001.log", true},
		{"/db/main.wal", true},
		{"/db/leaf_vlog/value-l255-000001.log", false},
		{"/db/value_vlog/value-l0-000001.log", false},
		{"/db/index.db", false},
	}
	for _, tc := range cases {
		if got := isWALPath(root, tc.path); got != tc.want {
			t.Errorf("isWALPath(%q, %q) = %v, want %v", root, tc.path, got, tc.want)
		}
	}
}
