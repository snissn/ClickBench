package main

import (
	"bufio"
	"compress/gzip"
	"context"
	stdsql "database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

const collectionName = "hits"

type colKind uint8

const (
	colInt colKind = iota
	colStr
)

type hitColumn struct {
	name string
	kind colKind
}

// hitColumns defines the 105 official ClickBench hits table columns in TSV order.
var hitColumns = []hitColumn{
	{"WatchID", colInt},
	{"JavaEnable", colInt},
	{"Title", colStr},
	{"GoodEvent", colInt},
	{"EventTime", colStr},
	{"EventDate", colStr},
	{"CounterID", colInt},
	{"ClientIP", colInt},
	{"RegionID", colInt},
	{"UserID", colInt},
	{"CounterClass", colInt},
	{"OS", colInt},
	{"UserAgent", colInt},
	{"URL", colStr},
	{"Referer", colStr},
	{"IsRefresh", colInt},
	{"RefererCategoryID", colInt},
	{"RefererRegionID", colInt},
	{"URLCategoryID", colInt},
	{"URLRegionID", colInt},
	{"ResolutionWidth", colInt},
	{"ResolutionHeight", colInt},
	{"ResolutionDepth", colInt},
	{"FlashMajor", colInt},
	{"FlashMinor", colInt},
	{"FlashMinor2", colStr},
	{"NetMajor", colInt},
	{"NetMinor", colInt},
	{"UserAgentMajor", colInt},
	{"UserAgentMinor", colStr},
	{"CookieEnable", colInt},
	{"JavascriptEnable", colInt},
	{"IsMobile", colInt},
	{"MobilePhone", colInt},
	{"MobilePhoneModel", colStr},
	{"Params", colStr},
	{"IPNetworkID", colInt},
	{"TraficSourceID", colInt},
	{"SearchEngineID", colInt},
	{"SearchPhrase", colStr},
	{"AdvEngineID", colInt},
	{"IsArtifical", colInt},
	{"WindowClientWidth", colInt},
	{"WindowClientHeight", colInt},
	{"ClientTimeZone", colInt},
	{"ClientEventTime", colStr},
	{"SilverlightVersion1", colInt},
	{"SilverlightVersion2", colInt},
	{"SilverlightVersion3", colInt},
	{"SilverlightVersion4", colInt},
	{"PageCharset", colStr},
	{"CodeVersion", colInt},
	{"IsLink", colInt},
	{"IsDownload", colInt},
	{"IsNotBounce", colInt},
	{"FUniqID", colInt},
	{"OriginalURL", colStr},
	{"HID", colInt},
	{"IsOldCounter", colInt},
	{"IsEvent", colInt},
	{"IsParameter", colInt},
	{"DontCountHits", colInt},
	{"WithHash", colInt},
	{"HitColor", colStr},
	{"LocalEventTime", colStr},
	{"Age", colInt},
	{"Sex", colInt},
	{"Income", colInt},
	{"Interests", colInt},
	{"Robotness", colInt},
	{"RemoteIP", colInt},
	{"WindowName", colInt},
	{"OpenerName", colInt},
	{"HistoryLength", colInt},
	{"BrowserLanguage", colStr},
	{"BrowserCountry", colStr},
	{"SocialNetwork", colStr},
	{"SocialAction", colStr},
	{"HTTPError", colInt},
	{"SendTiming", colInt},
	{"DNSTiming", colInt},
	{"ConnectTiming", colInt},
	{"ResponseStartTiming", colInt},
	{"ResponseEndTiming", colInt},
	{"FetchTiming", colInt},
	{"SocialSourceNetworkID", colInt},
	{"SocialSourcePage", colStr},
	{"ParamPrice", colInt},
	{"ParamOrderID", colStr},
	{"ParamCurrency", colStr},
	{"ParamCurrencyID", colInt},
	{"OpenstatServiceName", colStr},
	{"OpenstatCampaignID", colStr},
	{"OpenstatAdID", colStr},
	{"OpenstatSourceID", colStr},
	{"UTMSource", colStr},
	{"UTMMedium", colStr},
	{"UTMCampaign", colStr},
	{"UTMContent", colStr},
	{"UTMTerm", colStr},
	{"FromTag", colStr},
	{"HasGCLID", colInt},
	{"RefererHash", colInt},
	{"URLHash", colInt},
	{"CLID", colInt},
}

var hitFieldNames = func() []string {
	names := make([]string, len(hitColumns))
	for i, c := range hitColumns {
		names[i] = c.name
	}
	return names
}()

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	sub := os.Args[1]
	args := os.Args[2:]
	var err error
	switch sub {
	case "load":
		err = runLoad(args, os.Stdout)
	case "query":
		err = runQuery(args, os.Stdin, os.Stdout, os.Stderr)
	case "bench":
		err = runBench(args, os.Stdout)
	case "count":
		err = runCount(args, os.Stdout)
	case "data-size":
		err = runDataSize(args, os.Stdout)
	case "version":
		err = runVersion(args, os.Stdout)
	case "-h", "--help", "help":
		usage()
		return
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n", sub)
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintf(os.Stderr, `Usage: clickbench_treedb <subcommand> [flags]

Subcommands:
  load       Stream hits.tsv or hits.tsv.gz into a TreeDB database
  query      Execute a SQL query via TreeDB/sql (stdout: rows, stderr: elapsed seconds)
  bench      Run all queries from a queries.sql file and emit a JSON summary
  count      Print the row count of the hits collection
  data-size  Print WAL-excluded durable database size in bytes
  version    Print TreeDB and Go version information
`)
}

func parseProfileFlag(raw string) (treedb.Profile, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "fast", "profilefast":
		return treedb.ProfileFast, nil
	case "durable", "profiledurable":
		return treedb.ProfileDurable, nil
	case "wal_on_fast", "profilewalonfast":
		return treedb.ProfileWALOnFast, nil
	case "bench", "profilebench":
		return treedb.ProfileBench, nil
	default:
		p, ok := treedb.ParseBenchmarkProfile(raw, treedb.ProfileFast)
		if !ok {
			return "", fmt.Errorf("unsupported profile %q (expected fast, durable, wal_on_fast, or %s)", raw, treedb.BenchmarkProfileFlagHelp)
		}
		return p, nil
	}
}

func parseDocumentFormatFlag(raw string) (collections.DocumentFormat, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "template-v1", "template_v1", "templatev1":
		return collections.DocumentFormatTemplateV1, nil
	case "json":
		return collections.DocumentFormatJSON, nil
	case "bson":
		return collections.DocumentFormatBSON, nil
	default:
		return "", fmt.Errorf("unsupported format %q (expected template-v1, json, or bson)", raw)
	}
}

func parseColumnarLayoutFlag(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "none", "row":
		return "none", nil
	case "sidecar", "column_sidecar", "column-sidecar":
		return "sidecar", nil
	case "shredded", "column_shredded", "column-shredded":
		return "shredded", nil
	default:
		return "", fmt.Errorf("unsupported columnar-layout %q (expected none, sidecar, or shredded)", raw)
	}
}

// clickbenchHotColumns lists the 25 ClickBench hits columns referenced by the
// 43 official ClickBench queries (Q00–Q42). Keeping the typed_column_part
// schema focused on these 25 columns avoids shredding 80 unused columns during
// ingest and keeps CollectionMeta compact while preserving full 105-column
// fidelity (including Q23 SELECT *) via the row store or shredded residual.
var clickbenchHotColumns = map[string]bool{
	"WatchID":            true,
	"Title":              true,
	"EventTime":          true,
	"EventDate":          true,
	"CounterID":          true,
	"ClientIP":           true,
	"RegionID":           true,
	"UserID":             true,
	"URL":                true,
	"Referer":            true,
	"IsRefresh":          true,
	"ResolutionWidth":    true,
	"MobilePhone":        true,
	"MobilePhoneModel":   true,
	"TraficSourceID":     true,
	"SearchEngineID":     true,
	"SearchPhrase":       true,
	"AdvEngineID":        true,
	"WindowClientWidth":  true,
	"WindowClientHeight": true,
	"IsLink":             true,
	"IsDownload":         true,
	"DontCountHits":      true,
	"RefererHash":        true,
	"URLHash":            true,
}

func buildHitsCollectionOptions(docFormat collections.DocumentFormat, columnarLayout string) (collections.CollectionOptions, error) {
	if columnarLayout == "" || columnarLayout == "none" {
		return collections.CollectionOptions{DocumentFormat: docFormat}, nil
	}

	type colSpec struct {
		Name       string `json:"name"`
		Path       string `json:"path"`
		ValueType  string `json:"value_type"`
		Dictionary bool   `json:"dictionary,omitempty"`
		Owner      string `json:"owner"`
	}
	cols := make([]colSpec, 0, len(clickbenchHotColumns))
	for _, c := range hitColumns {
		if !clickbenchHotColumns[c.name] {
			continue
		}
		if c.kind == colInt {
			cols = append(cols, colSpec{
				Name:      c.name,
				Path:      c.name,
				ValueType: "int64",
				Owner:     "typed_column_part",
			})
		} else {
			cols = append(cols, colSpec{
				Name:       c.name,
				Path:       c.name,
				ValueType:  "string",
				Dictionary: true,
				Owner:      "typed_column_part",
			})
		}
	}

	var payload map[string]any
	switch columnarLayout {
	case "sidecar":
		payload = map[string]any{
			"document_format": string(docFormat),
			"primary_layout":  "row",
			"column_sidecars": map[string]any{
				"profile_support": "benchmark-relaxed",
				"columns":         cols,
			},
		}
	case "shredded":
		payload = map[string]any{
			"document_format": string(docFormat),
			"primary_layout":  "column_shredded",
			"column_store": map[string]any{
				"enabled":          true,
				"retained_payload": "non-column",
				"profile_support":  "benchmark-relaxed",
				"columns":          cols,
			},
		}
	default:
		return collections.CollectionOptions{}, fmt.Errorf("unsupported columnar-layout %q", columnarLayout)
	}

	raw, err := json.Marshal(payload)
	if err != nil {
		return collections.CollectionOptions{}, fmt.Errorf("marshal collection options: %w", err)
	}
	var opts collections.CollectionOptions
	if err := json.Unmarshal(raw, &opts); err != nil {
		return collections.CollectionOptions{}, fmt.Errorf("unmarshal collection options: %w", err)
	}
	return opts, nil
}

func resolveReadProfile(dbDir, profileFlag string) (treedb.Profile, error) {
	if strings.TrimSpace(profileFlag) != "" {
		return parseProfileFlag(profileFlag)
	}
	raw, err := os.ReadFile(filepath.Join(dbDir, "format.json"))
	if err == nil {
		var meta struct {
			DurabilityProfile string `json:"durability_profile"`
		}
		if json.Unmarshal(raw, &meta) == nil {
			switch strings.ToLower(strings.TrimSpace(meta.DurabilityProfile)) {
			case "command_wal_durable", "durable":
				return treedb.ProfileDurable, nil
			case "wal_on_fast":
				return treedb.ProfileWALOnFast, nil
			case "no_wal_fast", "fast":
				return treedb.ProfileFast, nil
			}
		}
	}
	return treedb.ProfileFast, nil
}

func openBackend(dbDir string, profile treedb.Profile) (*backenddb.DB, *collections.CollectionManager, func() error, error) {
	opts := treedb.OptionsFor(profile, dbDir)
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1

	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("open treedb backend %q: %w", dbDir, err)
	}
	mgr := collections.NewCollectionManager(backend)
	closeAll := func() error {
		var firstErr error
		if err := mgr.Close(); err != nil {
			firstErr = err
		}
		if err := cleanup(); err != nil && firstErr == nil {
			firstErr = err
		}
		return firstErr
	}
	return backend, mgr, closeAll, nil
}

type loadStats struct {
	Rows               int64   `json:"rows"`
	Format             string  `json:"format"`
	Profile            string  `json:"profile"`
	ColumnarLayout     string  `json:"columnar_layout"`
	LoadSec            float64 `json:"load_sec"`
	LoadRowsPerSec     float64 `json:"load_rows_per_sec"`
	FlushCheckpointSec float64 `json:"flush_checkpoint_sec"`
	TotalLoadSec       float64 `json:"total_load_sec"`
	WALExcludedBytes   int64   `json:"wal_excluded_bytes"`
	TotalDiskBytes     int64   `json:"total_disk_bytes"`
}

func runLoad(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("load", flag.ContinueOnError)
	dbDir := fs.String("db-dir", "./treedb-data", "TreeDB database directory")
	inputPath := fs.String("input", "hits.tsv", "Path to hits.tsv or hits.tsv.gz")
	maxRows := fs.Int64("max-rows", 0, "Maximum rows to load (0 = all)")
	batchSize := fs.Int("batch-size", 4096, "Batch size for InsertBatch")
	profileFlag := fs.String("profile", "", "TreeDB durability profile (default: fast for row, durable for columnar)")
	formatFlag := fs.String("format", "", "Document format (default: template-v1 for row/sidecar, json for shredded)")
	columnarLayoutFlag := fs.String("columnar-layout", "none", "Columnar layout (none, sidecar, shredded)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *batchSize <= 0 {
		return fmt.Errorf("batch-size must be > 0")
	}

	columnarLayout, err := parseColumnarLayoutFlag(*columnarLayoutFlag)
	if err != nil {
		return err
	}
	resolvedProfile := strings.TrimSpace(*profileFlag)
	if resolvedProfile == "" {
		if columnarLayout != "none" {
			resolvedProfile = "durable"
		} else {
			resolvedProfile = "fast"
		}
	}
	profile, err := parseProfileFlag(resolvedProfile)
	if err != nil {
		return err
	}
	resolvedFormat := strings.TrimSpace(*formatFlag)
	if resolvedFormat == "" {
		if columnarLayout == "shredded" {
			resolvedFormat = "json"
		} else {
			resolvedFormat = "template-v1"
		}
	}
	docFormat, err := parseDocumentFormatFlag(resolvedFormat)
	if err != nil {
		return err
	}
	colOpts, err := buildHitsCollectionOptions(docFormat, columnarLayout)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(*dbDir, 0o755); err != nil {
		return fmt.Errorf("mkdir %q: %w", *dbDir, err)
	}

	backend, mgr, closeAll, err := openBackend(*dbDir, profile)
	if err != nil {
		return err
	}
	closed := false
	defer func() {
		if !closed {
			_ = closeAll()
		}
	}()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    collectionName,
		Options: colOpts,
	}); err != nil {
		return fmt.Errorf("create collection %q: %w", collectionName, err)
	}
	col, err := mgr.OpenCollection(collectionName)
	if err != nil {
		return fmt.Errorf("open collection %q: %w", collectionName, err)
	}

	reader, closeInput, err := openMaybeGzip(*inputPath)
	if err != nil {
		return err
	}
	defer closeInput()

	br := bufio.NewReaderSize(reader, 1<<20)
	var tplEnc collections.TemplateV1Encoder
	ids := make([][]byte, 0, *batchSize)
	docs := make([][]byte, 0, *batchSize)
	vals := make([]any, len(hitColumns))
	rowMap := make(map[string]any, len(hitColumns))

	flushBatch := func() error {
		if len(ids) == 0 {
			return nil
		}
		if docFormat == collections.DocumentFormatTemplateV1 {
			if _, err := col.InsertBatchWithTemplateV1Encoder(ids, docs, &tplEnc); err != nil {
				return fmt.Errorf("InsertBatchWithTemplateV1Encoder: %w", err)
			}
		} else {
			if _, err := col.InsertBatch(ids, docs); err != nil {
				return fmt.Errorf("InsertBatch: %w", err)
			}
		}
		ids = ids[:0]
		docs = docs[:0]
		return nil
	}

	loadStart := time.Now()
	var rowsLoaded int64
	var lineNum int64
	for {
		if *maxRows > 0 && rowsLoaded >= *maxRows {
			break
		}
		line, readErr := br.ReadString('\n')
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return fmt.Errorf("read %q line %d: %w", *inputPath, lineNum+1, readErr)
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			if errors.Is(readErr, io.EOF) {
				break
			}
			continue
		}
		lineNum++

		if err := parseHitTSVLine(line, vals); err != nil {
			return fmt.Errorf("parse %q line %d: %w", *inputPath, lineNum, err)
		}

		var rawDoc []byte
		if docFormat == collections.DocumentFormatTemplateV1 {
			rawDoc, err = tplEnc.EncodeDocument(hitFieldNames, vals)
			if err != nil {
				return fmt.Errorf("encode template-v1 row %d: %w", lineNum, err)
			}
		} else {
			for i, colDef := range hitColumns {
				rowMap[colDef.name] = vals[i]
			}
			rawDoc, err = json.Marshal(rowMap)
			if err != nil {
				return fmt.Errorf("marshal json row %d: %w", lineNum, err)
			}
		}

		idBuf := make([]byte, 8)
		binary.BigEndian.PutUint64(idBuf, uint64(rowsLoaded+1))
		ids = append(ids, idBuf)
		docs = append(docs, rawDoc)
		rowsLoaded++

		if len(ids) >= *batchSize {
			if err := flushBatch(); err != nil {
				return err
			}
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
	}
	if err := flushBatch(); err != nil {
		return err
	}
	loadDur := time.Since(loadStart)

	flushStart := time.Now()
	if err := col.Flush(); err != nil {
		return fmt.Errorf("flush collection: %w", err)
	}
	if err := backend.Checkpoint(); err != nil {
		return fmt.Errorf("checkpoint backend: %w", err)
	}
	if err := closeAll(); err != nil {
		return fmt.Errorf("close treedb: %w", err)
	}
	closed = true
	flushDur := time.Since(flushStart)
	totalDur := time.Since(loadStart)

	walExcl, totalBytes, err := dirSizeBytes(*dbDir)
	if err != nil {
		return fmt.Errorf("measure data-size: %w", err)
	}

	rps := 0.0
	if totalDur.Seconds() > 0 {
		rps = float64(rowsLoaded) / totalDur.Seconds()
	}
	stats := loadStats{
		Rows:               rowsLoaded,
		Format:             string(docFormat),
		Profile:            string(profile),
		ColumnarLayout:     columnarLayout,
		LoadSec:            loadDur.Seconds(),
		LoadRowsPerSec:     rps,
		FlushCheckpointSec: flushDur.Seconds(),
		TotalLoadSec:       totalDur.Seconds(),
		WALExcludedBytes:   walExcl,
		TotalDiskBytes:     totalBytes,
	}
	enc := json.NewEncoder(stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(stats)
}

func openMaybeGzip(path string) (io.Reader, func(), error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, nil, fmt.Errorf("open %q: %w", path, err)
	}
	br := bufio.NewReaderSize(f, 1<<20)
	magic, err := br.Peek(2)
	isGzip := strings.HasSuffix(strings.ToLower(path), ".gz") ||
		(err == nil && len(magic) == 2 && magic[0] == 0x1f && magic[1] == 0x8b)
	if isGzip {
		gz, err := gzip.NewReader(br)
		if err != nil {
			_ = f.Close()
			return nil, nil, fmt.Errorf("gzip reader %q: %w", path, err)
		}
		return gz, func() {
			_ = gz.Close()
			_ = f.Close()
		}, nil
	}
	return br, func() { _ = f.Close() }, nil
}

func parseHitTSVLine(line string, out []any) error {
	start := 0
	colIdx := 0
	n := len(line)
	for colIdx < len(hitColumns) {
		end := start
		for end < n && line[end] != '\t' {
			end++
		}
		raw := line[start:end]
		if hitColumns[colIdx].kind == colInt {
			v, err := parseTSVInt64(raw)
			if err != nil {
				return fmt.Errorf("column %d (%s) value %q: %w", colIdx, hitColumns[colIdx].name, raw, err)
			}
			out[colIdx] = v
		} else {
			out[colIdx] = unescapeTSV(raw)
		}
		colIdx++
		if end == n {
			break
		}
		start = end + 1
	}
	if colIdx != len(hitColumns) {
		return fmt.Errorf("expected %d columns, got %d", len(hitColumns), colIdx)
	}
	return nil
}

func parseTSVInt64(raw string) (int64, error) {
	if raw == "" || raw == `\N` {
		return 0, nil
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err == nil {
		return v, nil
	}
	// Fallback for unsigned 64-bit hashes if present.
	if u, uerr := strconv.ParseUint(raw, 10, 64); uerr == nil {
		return int64(u), nil
	}
	return 0, err
}

func unescapeTSV(s string) string {
	if s == `\N` {
		return ""
	}
	if strings.IndexByte(s, '\\') < 0 {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+1 < len(s) {
			i++
			switch s[i] {
			case 't':
				b.WriteByte('\t')
			case 'n':
				b.WriteByte('\n')
			case 'r':
				b.WriteByte('\r')
			case '\\':
				b.WriteByte('\\')
			case '0':
				b.WriteByte(0)
			case '\'':
				b.WriteByte('\'')
			default:
				b.WriteByte('\\')
				b.WriteByte(s[i])
			}
		} else {
			b.WriteByte(s[i])
		}
	}
	return b.String()
}

func runQuery(args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("query", flag.ContinueOnError)
	dbDir := fs.String("db-dir", "./treedb-data", "TreeDB database directory")
	sqlFlag := fs.String("sql", "", "SQL query to execute (reads stdin if empty)")
	maxMem := fs.Int64("max-memory-bytes", 1<<30, "Per-query memory budget in bytes")
	tries := fs.Int("tries", 1, "Number of times to execute the query")
	outFormat := fs.String("format", "tsv", "Output format: tsv, json, or null")
	profileFlag := fs.String("profile", "", "TreeDB durability profile (auto-detected from format.json if empty)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *tries <= 0 {
		return fmt.Errorf("tries must be > 0")
	}
	format := strings.ToLower(strings.TrimSpace(*outFormat))
	switch format {
	case "tsv", "json", "null":
	default:
		return fmt.Errorf("unsupported output format %q (expected tsv, json, or null)", *outFormat)
	}

	querySQL := strings.TrimSpace(*sqlFlag)
	if querySQL == "" {
		raw, err := io.ReadAll(stdin)
		if err != nil {
			return fmt.Errorf("read sql from stdin: %w", err)
		}
		querySQL = strings.TrimSpace(string(raw))
	}
	if querySQL == "" {
		return fmt.Errorf("empty SQL query")
	}

	profile, err := resolveReadProfile(*dbDir, *profileFlag)
	if err != nil {
		return err
	}
	_, mgr, closeAll, err := openBackend(*dbDir, profile)
	if err != nil {
		return err
	}
	defer func() { _ = closeAll() }()

	db := tdbsql.OpenDB(mgr, tdbsql.WithMaxMemoryBytes(*maxMem))
	defer func() { _ = db.Close() }()

	ctx := context.Background()
	var lastElapsed time.Duration
	for attempt := 0; attempt < *tries; attempt++ {
		start := time.Now()
		var out io.Writer
		if attempt == 0 && format != "null" {
			out = stdout
		}
		if _, err := executeQuery(ctx, db, querySQL, format, out); err != nil {
			return err
		}
		lastElapsed = time.Since(start)
		if *tries > 1 {
			fmt.Fprintf(stderr, "%.6f\n", lastElapsed.Seconds())
		}
	}
	if *tries == 1 {
		fmt.Fprintf(stderr, "%.6f\n", lastElapsed.Seconds())
	}
	return nil
}

func executeQuery(ctx context.Context, db *stdsql.DB, querySQL, format string, out io.Writer) (int, error) {
	rows, err := db.QueryContext(ctx, querySQL)
	if err != nil {
		return 0, err
	}
	defer func() { _ = rows.Close() }()

	cols, err := rows.Columns()
	if err != nil {
		return 0, err
	}
	vals := make([]any, len(cols))
	ptrs := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}

	var jsonEnc *json.Encoder
	if out != nil && format == "json" {
		jsonEnc = json.NewEncoder(out)
	}
	rowObj := make(map[string]any, len(cols))

	rowCount := 0
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return rowCount, err
		}
		rowCount++
		if out == nil || format == "null" {
			continue
		}
		switch format {
		case "json":
			for i, name := range cols {
				rowObj[name] = normalizeSQLValue(vals[i])
			}
			if err := jsonEnc.Encode(rowObj); err != nil {
				return rowCount, err
			}
		default: // tsv
			for i := range cols {
				if i > 0 {
					if _, err := io.WriteString(out, "\t"); err != nil {
						return rowCount, err
					}
				}
				if _, err := io.WriteString(out, formatSQLValue(vals[i])); err != nil {
					return rowCount, err
				}
			}
			if _, err := io.WriteString(out, "\n"); err != nil {
				return rowCount, err
			}
		}
	}
	if err := rows.Err(); err != nil {
		return rowCount, err
	}
	return rowCount, nil
}

func normalizeSQLValue(v any) any {
	switch x := v.(type) {
	case []byte:
		return string(x)
	default:
		return x
	}
}

func formatSQLValue(v any) string {
	switch x := v.(type) {
	case nil:
		return `\N`
	case []byte:
		return string(x)
	case string:
		return x
	case int64:
		return strconv.FormatInt(x, 10)
	case uint64:
		return strconv.FormatUint(x, 10)
	case float64:
		return strconv.FormatFloat(x, 'g', -1, 64)
	case bool:
		if x {
			return "1"
		}
		return "0"
	case time.Time:
		return x.Format(time.RFC3339Nano)
	default:
		return fmt.Sprint(x)
	}
}

type benchQueryResult struct {
	ID           string    `json:"id"`
	Index        int       `json:"index"`
	SQL          string    `json:"sql"`
	Engine       string    `json:"engine"`
	Route        string    `json:"route"`
	Passed       bool      `json:"passed"`
	Error        string    `json:"error,omitempty"`
	RowCount     int       `json:"row_count"`
	AttemptsMS   []float64 `json:"attempts_ms"`
	BestMS       float64   `json:"best_ms"`
	MedianMS     float64   `json:"median_ms"`
	AllocDeltaMB float64   `json:"alloc_delta_mb"`
	HeapInuseMB  float64   `json:"heap_inuse_mb"`
}

type benchSummary struct {
	Rows             int64              `json:"rows"`
	Profile          string             `json:"profile"`
	MaxMemoryBytes   int64              `json:"max_memory_bytes"`
	Attempts         int                `json:"attempts"`
	GoVersion        string             `json:"go_version"`
	CPUs             int                `json:"cpus"`
	WALExcludedBytes int64              `json:"wal_excluded_bytes"`
	TotalDiskBytes   int64              `json:"total_disk_bytes"`
	Passed           int                `json:"passed"`
	Failed           int                `json:"failed"`
	TotalQueries     int                `json:"total_queries"`
	SumBestMS        float64            `json:"sum_best_ms"`
	SumMedianMS      float64            `json:"sum_median_ms"`
	MedianOfBestMS   float64            `json:"median_of_best_ms"`
	P90OfBestMS      float64            `json:"p90_of_best_ms"`
	MedianOfMedianMS float64            `json:"median_of_median_ms"`
	P90OfMedianMS    float64            `json:"p90_of_median_ms"`
	Queries          []benchQueryResult `json:"queries"`
}

func runBench(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("bench", flag.ContinueOnError)
	dbDir := fs.String("db-dir", "./treedb-data", "TreeDB database directory")
	queriesFile := fs.String("queries-file", "queries.sql", "Path to queries.sql (one query per line)")
	tries := fs.Int("tries", 3, "Number of attempts per query")
	maxMem := fs.Int64("max-memory-bytes", 1<<30, "Per-query memory budget in bytes")
	outPath := fs.String("out", "", "Optional path to write JSON summary")
	profileFlag := fs.String("profile", "", "TreeDB durability profile (auto-detected from format.json if empty)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *tries <= 0 {
		return fmt.Errorf("tries must be > 0")
	}

	queries, err := loadQueriesFile(*queriesFile)
	if err != nil {
		return err
	}
	profile, err := resolveReadProfile(*dbDir, *profileFlag)
	if err != nil {
		return err
	}

	_, mgr, closeAll, err := openBackend(*dbDir, profile)
	if err != nil {
		return err
	}
	defer func() { _ = closeAll() }()

	db := tdbsql.OpenDB(mgr, tdbsql.WithMaxMemoryBytes(*maxMem))
	defer func() { _ = db.Close() }()

	ctx := context.Background()
	var totalRows int64
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM hits;").Scan(&totalRows); err != nil {
		return fmt.Errorf("count hits: %w", err)
	}

	walExcl, totalBytes, err := dirSizeBytes(*dbDir)
	if err != nil {
		return fmt.Errorf("measure data-size: %w", err)
	}

	summary := benchSummary{
		Rows:             totalRows,
		Profile:          string(profile),
		MaxMemoryBytes:   *maxMem,
		Attempts:         *tries,
		GoVersion:        runtime.Version(),
		CPUs:             runtime.NumCPU(),
		WALExcludedBytes: walExcl,
		TotalDiskBytes:   totalBytes,
		TotalQueries:     len(queries),
		Queries:          make([]benchQueryResult, 0, len(queries)),
	}

	var bestList []float64
	var medianList []float64

	for idx, q := range queries {
		res := benchQueryResult{
			ID:    fmt.Sprintf("Q%02d", idx),
			Index: idx,
			SQL:   q,
		}
		var engine, route, idxs, preds, notes string
		if err := db.QueryRowContext(ctx, "EXPLAIN "+q).Scan(&engine, &route, &idxs, &preds, &notes); err == nil {
			res.Engine = engine
			res.Route = route
		}

		var mBefore, mAfter runtime.MemStats
		runtime.ReadMemStats(&mBefore)

		attempts := make([]float64, 0, *tries)
		passed := true
		rowCount := 0
		for attempt := 0; attempt < *tries; attempt++ {
			start := time.Now()
			rc, qerr := executeQuery(ctx, db, q, "null", nil)
			elapsedMS := math.Round(float64(time.Since(start).Microseconds())) / 1000.0
			if qerr != nil {
				passed = false
				res.Error = qerr.Error()
				break
			}
			rowCount = rc
			attempts = append(attempts, elapsedMS)
		}
		runtime.ReadMemStats(&mAfter)

		res.Passed = passed
		res.RowCount = rowCount
		res.AttemptsMS = attempts
		if len(attempts) > 0 {
			res.AllocDeltaMB = float64(mAfter.TotalAlloc-mBefore.TotalAlloc) / float64(len(attempts)) / (1024 * 1024)
		}
		res.HeapInuseMB = float64(mAfter.HeapInuse) / (1024 * 1024)

		if passed && len(attempts) > 0 {
			sorted := append([]float64(nil), attempts...)
			sort.Float64s(sorted)
			res.BestMS = sorted[0]
			res.MedianMS = percentile(sorted, 0.50)
			summary.Passed++
			summary.SumBestMS += res.BestMS
			summary.SumMedianMS += res.MedianMS
			bestList = append(bestList, res.BestMS)
			medianList = append(medianList, res.MedianMS)
		} else {
			summary.Failed++
		}
		summary.Queries = append(summary.Queries, res)
	}

	if len(bestList) > 0 {
		sort.Float64s(bestList)
		sort.Float64s(medianList)
		summary.MedianOfBestMS = percentile(bestList, 0.50)
		summary.P90OfBestMS = percentile(bestList, 0.90)
		summary.MedianOfMedianMS = percentile(medianList, 0.50)
		summary.P90OfMedianMS = percentile(medianList, 0.90)
	}

	raw, err := json.MarshalIndent(summary, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	if *outPath != "" {
		if err := os.MkdirAll(filepath.Dir(*outPath), 0o755); err != nil {
			return fmt.Errorf("mkdir out dir: %w", err)
		}
		if err := os.WriteFile(*outPath, raw, 0o644); err != nil {
			return fmt.Errorf("write %q: %w", *outPath, err)
		}
	}
	_, err = stdout.Write(raw)
	return err
}

func loadQueriesFile(path string) ([]string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read queries file %q: %w", path, err)
	}
	var queries []string
	for _, line := range strings.Split(string(raw), "\n") {
		q := strings.TrimSpace(line)
		if q == "" || strings.HasPrefix(q, "--") {
			continue
		}
		queries = append(queries, q)
	}
	if len(queries) == 0 {
		return nil, fmt.Errorf("no queries found in %q", path)
	}
	return queries, nil
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	if len(sorted) == 1 {
		return sorted[0]
	}
	pos := p * float64(len(sorted)-1)
	lo := int(math.Floor(pos))
	hi := int(math.Ceil(pos))
	if lo == hi {
		return sorted[lo]
	}
	frac := pos - float64(lo)
	return sorted[lo]*(1-frac) + sorted[hi]*frac
}

func runCount(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("count", flag.ContinueOnError)
	dbDir := fs.String("db-dir", "./treedb-data", "TreeDB database directory")
	profileFlag := fs.String("profile", "", "TreeDB durability profile (auto-detected from format.json if empty)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	profile, err := resolveReadProfile(*dbDir, *profileFlag)
	if err != nil {
		return err
	}
	_, mgr, closeAll, err := openBackend(*dbDir, profile)
	if err != nil {
		return err
	}
	defer func() { _ = closeAll() }()

	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	var n int64
	if err := db.QueryRowContext(context.Background(), "SELECT COUNT(*) FROM hits;").Scan(&n); err != nil {
		return err
	}
	_, err = fmt.Fprintf(stdout, "%d\n", n)
	return err
}

func runDataSize(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("data-size", flag.ContinueOnError)
	dbDir := fs.String("db-dir", "./treedb-data", "TreeDB database directory")
	if err := fs.Parse(args); err != nil {
		return err
	}
	walExcl, _, err := dirSizeBytes(*dbDir)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(stdout, "%d\n", walExcl)
	return err
}

// dirSizeBytes computes both WAL-excluded durable bytes and total bytes under dir.
// It excludes only WAL files/directories (path segments named "wal" or "command_wal",
// or files ending in ".wal"), while preserving persistent leaf_vlog/ and value_vlog/ storage.
func dirSizeBytes(dir string) (walExcluded int64, total int64, err error) {
	err = filepath.WalkDir(dir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		sz := info.Size()
		total += sz
		if !isWALPath(dir, path) {
			walExcluded += sz
		}
		return nil
	})
	return walExcluded, total, err
}

func isWALPath(root, path string) bool {
	rel, err := filepath.Rel(root, path)
	if err != nil {
		rel = path
	}
	parts := strings.Split(filepath.ToSlash(rel), "/")
	for i, part := range parts {
		lower := strings.ToLower(part)
		if i < len(parts)-1 && (lower == "wal" || lower == "command_wal") {
			return true
		}
		if i == len(parts)-1 && strings.HasSuffix(lower, ".wal") {
			return true
		}
	}
	return false
}

func runVersion(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("version", flag.ContinueOnError)
	if err := fs.Parse(args); err != nil {
		return err
	}
	gomapVer := "unknown"
	if bi, ok := debug.ReadBuildInfo(); ok {
		for _, dep := range bi.Deps {
			if dep.Path == "github.com/snissn/gomap" {
				gomapVer = dep.Version
				break
			}
		}
	}
	_, err := fmt.Fprintf(stdout, "TreeDB (github.com/snissn/gomap %s, %s)\n", gomapVer, runtime.Version())
	return err
}
