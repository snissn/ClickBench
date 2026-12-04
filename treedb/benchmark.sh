#!/bin/bash
export BENCH_DOWNLOAD_SCRIPT="download-hits-tsv"
export BENCH_RESTARTABLE=no
# Single-process embedded engine: each query forks a fresh process with no
# shared scheduler across connections. Skip concurrent-QPS by default;
# override BENCH_CONCURRENT_DURATION to re-enable.
export BENCH_CONCURRENT_DURATION="${BENCH_CONCURRENT_DURATION:-0}"
export BENCH_STARTUP_QUERY="${BENCH_STARTUP_QUERY:-SELECT COUNT(*) FROM hits}"
exec ../lib/benchmark-common.sh
