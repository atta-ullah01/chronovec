# ChronoVec

Vectorized columnar and streaming time-series query engine written in C++20 with zero-copy Python bindings (`pybind11` + Apache Arrow C Data Interface) and a FastAPI + Redis Streams ingestion pipeline.

## Features

- Fixed `2048`-row cache-resident `VectorBatch` layout with `uint64_t[32]` validity bitmaps, contiguous UTF-8 string arenas, and `SelectionVector` late materialization
- Custom `.cvec` segment format (`65,536`-row `RowGroup`s) with per-chunk `ZoneMap` min/max/sorted bounds, `CRC32` checksums, and atomic `catalog.json` updates
- Automatic per-chunk compression: `DELTA_BITPACK` (128-element ZigZag mini-blocks), `DICT` (up to `65,536` keys with dictionary-code filter pushdown), `RLE`, and `PLAIN`
- Parallel `MorselPool` scheduler over `pread`-based segment readers with thread-local open-addressing hash aggregation and parallel Welford `AVG`/`STDDEV` merging
- Vectorized `time_bucket()`, `EMA`, `ROLLING_STDDEV`, `Z_SCORE`, 64-partition `GraceRadixHashJoin`, `O(N+M)` `ASOF [LEFT] JOIN ... WITHIN`, and bounded heap `TopN`
- Zero-copy `ArrowSchema` / `ArrowArray` C Data Interface export to PyArrow
- FastAPI query/ingest server, Redis Streams (`XADD`/`XREADGROUP`/`XACK`) micro-batch flusher with backpressure, WebSocket ingestion, and Prometheus `/metrics`

## Running locally

```bash
make build
make example
```

Run the 10M-row benchmark (vs DuckDB, PyArrow, and SQLite):

```bash
make bench
```

Start the API server, Redis Streams worker, and Prometheus stack:

```bash
docker compose up --build
./scripts/demo.sh
```

- API: http://localhost:8000
- Prometheus: http://localhost:9090
- Metrics: http://localhost:8000/metrics

## Project layout

```
core/
├── types.hpp, vector.hpp   VectorBatch (2048), SelectionVector, ValidityBitmap
├── compression/            PLAIN, RLE, DELTA_BITPACK, DICT codecs
└── storage/                .cvec writer/reader, CRC32, ZoneMap, atomic catalog
exec/
├── operators/              Scan, Filter, Project, HashAgg, RadixJoin, AsofJoin, TopN
├── scheduler/              Work-stealing MorselPool
└── planner/                SQL parser and physical planner
bindings/                   pybind11 + Arrow C Data Interface exporter
python/chronovec/           Python Database/QueryResult wrapper + Parquet/CSV ingest
server/                     FastAPI app, Redis Streams worker, Dockerfile
bench/                      10M-row benchmark script
examples/                   Python pipeline example
scripts/                    API demo script
```
