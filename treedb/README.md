# TreeDB ClickBench Harness

This directory integrates [TreeDB](https://github.com/snissn/gomap) (`TreeDB/collections` + `TreeDB/sql` + `TreeDB/query`) into ClickBench using the standard `lib/benchmark-common.sh` per-system contract.

## Architecture

- **Storage**: Streams all 105 ClickBench `hits` columns from `hits.tsv` or `hits.tsv.gz` into a `hits` collection, supporting three layouts via `-columnar-layout`:
  - `none` (default): Row-store (`DocumentFormatTemplateV1`, `ProfileFast`) via `InsertBatchWithTemplateV1Encoder`.
  - `sidecar`: Row-store (`DocumentFormatTemplateV1`, `ProfileDurable`) plus 25-column `typed_column_part` sidecars covering every column referenced by `queries.sql`, preserving full 105-column fidelity (including `Q23 SELECT *`).
  - `shredded`: Pure `column_shredded` (`DocumentFormatJSON`, `ProfileDurable`, `retained_payload: "non-column"`) storing the 25 active ClickBench columns in `typed_column_part` with zero column duplication and the remaining 80 cold columns in the residual payload.
- **SQL Execution**: Runs all 43 official ClickBench queries (`queries.sql`, identical to `postgresql/queries.sql`) through `TreeDB/sql` (`database/sql`) -> `TreeDB/query` (`RouteColumnarScan` for columnar layouts, parallel projected scans for row-only). `query`, `bench`, and `count` automatically detect the DB's `durability_profile` from `format.json` when `-profile` is omitted.
- **Storage Accounting**: `data-size` reports WAL-excluded durable bytes (excluding `wal/`, `command_wal/`, and `*.wal` while counting persistent `leaf_vlog/`, `value_vlog/`, and index files).

## Quick Start

### Standard ClickBench driver

```bash
cd treedb
./benchmark.sh
# Or enable columnar sidecars:
TREEDB_COLUMNAR_LAYOUT=sidecar ./benchmark.sh
```

### Direct CLI (`cmd/clickbench_treedb`)

```bash
cd treedb
GOWORK=off go build -o ./clickbench_treedb ./cmd/clickbench_treedb

# Load hits.tsv or hits.tsv.gz (use -max-rows for bounded runs; -columnar-layout none|sidecar|shredded)
./clickbench_treedb load \
  -db-dir ./treedb-data \
  -input /path/to/hits.tsv.gz \
  -max-rows 1000000 \
  -batch-size 4096 \
  -columnar-layout sidecar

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

## Verified Results (`host111`, 16 CPUs, `CGO_ENABLED=0`, `go1.26.0`)

Head-to-head runs captured on `host111` (16 CPUs, NVMe, pure Go `CGO_ENABLED=0`, 3 attempts per query; `1 GiB` per-query memory budget on `100k`/`1M`, `4 GiB` on `10M`):

| Dataset | Layout | Profile | Load Time (Total) | Ingest Rate | WAL-Excluded Size | Queries Passed | Sum Best | Median Best | P90 Best | Artifact |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---|
| 100k slice | `none` (row) | `fast` | 1.74 s | 57,463 rows/s | 51.1 MB | 43 / 43 | 829.27 ms | 19.04 ms | 21.59 ms | `results/host111_100k.json` |
| 1M slice | `none` (row) | `fast` | 16.41 s | 60,940 rows/s | 443.7 MB | 43 / 43 | 10,423.3 ms | 232.30 ms | 291.76 ms | `results/host111_1m_none.json` |
| 1M slice | `sidecar` (columnar) | `durable` | 21.60 s | 46,300 rows/s | 547.8 MB | 43 / 43 | **5,310.9 ms** (`1.96×`) | **65.91 ms** (`3.52×`) | **155.76 ms** (`1.87×`) | `results/host111_1m_sidecar.json` |
| 1M slice | `shredded` (42 col Qs) | `durable` | 39.11 s | 25,569 rows/s | **141.5 MB** (`3.14×` smaller) | 42 / 42* | 5,325.1 ms | **69.32 ms** (`3.35×`) | **146.73 ms** (`1.99×`) | `results/host111_1m_shredded_42q.json` |
| 10M slice | `none` (row) | `fast` | 122.08 s | 81,914 rows/s | 4.57 GB | 42 / 43† | 222,127.3 ms | 5,289.74 ms | 5,882.17 ms | `results/host111_10m_none.json` |
| 10M slice | `sidecar` (columnar) | `durable` | 230.28 s | 43,426 rows/s | 5.78 GB | 42 / 43† | **54,163.7 ms** (`4.10×`) | **893.73 ms** (`5.92×`) | **1,944.65 ms** (`3.02×`) | `results/host111_10m_sidecar.json` |

### Key 10M Per-Query Speedups (`none` vs `sidecar`)

- **Metadata-direct aggregates (CB-1):** `Q02` **`58.7×`** (`4,991 ms → 85.1 ms`), `Q29` **`56.2×`** (`5,452 ms → 97.0 ms`)
- **Pair-hash `COUNT(DISTINCT)` (CB-3):** `Q08` **`7.30×`** (`5,764 ms → 789 ms`)
- **Dict-LUT `LIKE` + compressed-domain filters (CB-2):** `Q20` **`6.38×`** (`5,020 ms → 787 ms`), `Q21` **`6.40×`** (`5,061 ms → 791 ms`), `Q22` **`5.84×`** (`5,144 ms → 881 ms`)
- **Zone-pruned & direct-indexed Group-By (CB-1/CB-3):** `Q07` **`6.74×`**, `Q10` **`6.55×`**, `Q11` **`6.57×`**, `Q40` **`6.12×`**, `Q41` **`6.08×`**, `Q42` **`5.95×`**

*\* `shredded` ran the 42 non-`SELECT *` queries; `Q23` (`SELECT * WHERE URL LIKE '%google%'`) currently reconstructs shredded documents prior to filtering and is tracked as a follow-up optimization alongside routing `Q33` (`GROUP BY URL`) through `RouteColumnarScan` instead of legacy `RouteColumnSidecar`.*
*† On 10M rows with `-max-memory-bytes 4294967296` (4 GiB), `Q32` (`GROUP BY WatchID, ClientIP` over ~10M unique groups) cleanly returns `query: memory limit exceeded` on both row and columnar layouts.*
