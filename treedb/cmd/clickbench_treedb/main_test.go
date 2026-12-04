package main

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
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
