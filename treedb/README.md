# TreeDB ClickBench Harness

This directory integrates [TreeDB](https://github.com/snissn/gomap) (`TreeDB/collections` + `TreeDB/sql` + `TreeDB/query`) into ClickBench using the standard `lib/benchmark-common.sh` per-system contract.

## Architecture

- **Storage**: Streams all 105 ClickBench `hits` columns from `hits.tsv` or `hits.tsv.gz` into a `hits` collection encoded with `collections.TemplateV1Encoder` (`DocumentFormatTemplateV1`) via `InsertBatchWithTemplateV1Encoder`, followed by `Flush()` and `Checkpoint()`.
- **SQL Execution**: Runs all 43 official ClickBench queries (`queries.sql`, identical to `postgresql/queries.sql`) through `TreeDB/sql` (`database/sql`) -> `TreeDB/query` parallel projected scans.
- **Storage Accounting**: `data-size` reports WAL-excluded durable bytes (excluding `wal/`, `command_wal/`, and `*.wal` while counting persistent `leaf_vlog/`, `value_vlog/`, and index files).

## Quick Start

### Standard ClickBench driver

```bash
cd treedb
./benchmark.sh
```

### Direct CLI (`cmd/clickbench_treedb`)

```bash
cd treedb
GOWORK=off go build -o ./clickbench_treedb ./cmd/clickbench_treedb

# Load hits.tsv or hits.tsv.gz (use -max-rows for bounded runs)
./clickbench_treedb load \
  -db-dir ./treedb-data \
  -input /path/to/hits.tsv.gz \
  -max-rows 1000000 \
  -batch-size 4096 \
  -profile fast \
  -format template-v1

# Run a single SQL query (stdout: rows, stderr: elapsed seconds)
echo "SELECT COUNT(*) FROM hits;" | ./clickbench_treedb query -db-dir ./treedb-data

# Run all 43 official ClickBench queries and emit a JSON summary
./clickbench_treedb bench \
  -db-dir ./treedb-data \
  -queries-file ./queries.sql \
  -tries 3 \
  -max-memory-bytes 1073741824 \
  -out ./results/run.json

# Inspect row count, WAL-excluded durable bytes, and version
./clickbench_treedb count -db-dir ./treedb-data
./clickbench_treedb data-size -db-dir ./treedb-data
./clickbench_treedb version
```

### Tests

```bash
cd treedb
GOWORK=off go test -race ./...
```

## Verified Results (`host111`, 16 CPUs, `go1.26.0`)

Verified runs captured with `DocumentFormatTemplateV1`, `ProfileFast`, `1 GiB` per-query memory budget, and 3 attempts per query:

| Dataset | Rows | Load Time (Total) | Ingest Rate | WAL-Excluded Size | Queries Passed | Sum Best | Median Best | P90 Best | Sum Median | Artifact |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| 100k slice | 100,000 | 1.74 s | 57,463 rows/s | 51,077,076 B (48.7 MiB) | 43 / 43 | 829.27 ms | 19.04 ms | 21.59 ms | 845.41 ms | `results/host111_100k.json` |
| 1M slice | 1,000,000 | 16.41 s | 60,940 rows/s | 443,735,100 B (423.2 MiB) | 43 / 43 | 11,062.06 ms | 248.70 ms | 304.82 ms | 11,243.36 ms | `results/host111_1m.json` |
