from __future__ import annotations

import argparse
import pathlib
import sqlite3
import tempfile
import time

import duckdb
import numpy as np
import pyarrow as pa

import chronovec


def generate_tick_data(num_rows: int, seed: int = 7):
    rng = np.random.default_rng(seed)
    t0 = 1764547200_000_000_000
    symbols = np.array(["AAPL", "MSFT", "NVDA", "GOOG", "META", "AMZN", "TSLA", "AMD"])

    ts = t0 + np.arange(num_rows, dtype=np.int64) * 1_000_000  # 1ms step
    sym_idx = rng.integers(0, len(symbols), size=num_rows)
    sym = symbols[sym_idx]
    px = np.round(100.0 + rng.normal(0.0, 5.0, size=num_rows), 4)
    vol = rng.integers(1, 500, size=num_rows, dtype=np.int64)

    ticks = pa.table(
        {
            "ts": pa.array(ts, type=pa.timestamp("ns")),
            "symbol": pa.array(sym),
            "price": pa.array(px),
            "volume": pa.array(vol),
        }
    )

    n_refs = max(1000, num_rows // 20)
    ref_ts = t0 + np.arange(n_refs, dtype=np.int64) * 20_000_000
    ref_sym = symbols[np.arange(n_refs) % len(symbols)]
    ref_base = np.round(100.0 + rng.normal(0.0, 1.0, size=n_refs), 4)
    refs = pa.table(
        {
            "symbol": pa.array(ref_sym),
            "ts": pa.array(ref_ts, type=pa.timestamp("ns")),
            "baseline": pa.array(ref_base),
        }
    )
    return ticks, refs, t0


def run_benchmark(num_rows: int, include_sqlite: bool) -> None:
    print(f"\n=== ChronoVec Benchmark ({num_rows:,} tick rows) ===")
    t_gen0 = time.perf_counter()
    ticks, refs, t0 = generate_tick_data(num_rows)
    print(f"Generated Arrow tables in {time.perf_counter() - t_gen0:.2f}s")

    cutoff = t0 + int(num_rows * 0.8) * 1_000_000  # last 20% time window (ZoneMap prunes 80%!)

    with tempfile.TemporaryDirectory() as tmpdir:
        db_dir = pathlib.Path(tmpdir) / "cvec_db"
        db = chronovec.open(db_dir, num_threads=12)

        t_ing0 = time.perf_counter()
        db.ingest_arrow("ticks", ticks, sort_by=None, row_group_size=65536)
        db.ingest_arrow("refs", refs, sort_by=["symbol", "ts"], row_group_size=65536)
        t_ing = time.perf_counter() - t_ing0
        stats = db.table_stats("ticks")
        print(
            f"Ingest ticks -> .cvec: {t_ing:.2f}s | "
            f"RowGroups={stats['total_row_groups']} | "
            f"Raw={stats['raw_bytes'] / 1e6:.1f} MB -> "
            f"Compressed={stats['compressed_bytes'] / 1e6:.1f} MB "
            f"(ratio={stats['compression_ratio']:.2f}x)"
        )

        # Query 1: ZoneMap-pruned time_bucket + Welford STDDEV + AVG + COUNT
        cv_q1 = (
            f"SELECT symbol, time_bucket('1m', ts) AS bucket, "
            f"AVG(price) AS avg_px, STDDEV(price) AS std_px, COUNT(*) AS n "
            f"FROM ticks WHERE ts >= {cutoff} "
            f"GROUP BY symbol, bucket ORDER BY bucket DESC LIMIT 500"
        )
        # Warmup + timed runs
        _ = db.sql(cv_q1)
        t0_q1 = time.perf_counter()
        r1 = db.sql(cv_q1)
        cv_q1_ms = (time.perf_counter() - t0_q1) * 1000.0
        m1 = r1.explain_metrics()
        print(
            f"[ChronoVec] Q1 (Pruned TimeBucket+Welford): {cv_q1_ms:.2f} ms | "
            f"pruned {m1['row_groups_pruned']}/{m1['row_groups_total']} RowGroups"
        )

        # Query 2: ASOF JOIN over last 20% ticks
        cv_q2 = (
            f"SELECT e.symbol, time_bucket('1m', e.ts) AS bucket, "
            f"AVG(e.price - r.baseline) AS delta_avg, COUNT(*) AS n "
            f"FROM ticks e ASOF JOIN refs r ON e.symbol = r.symbol AND e.ts >= r.ts WITHIN '5s' "
            f"WHERE e.ts >= {cutoff} GROUP BY e.symbol, bucket ORDER BY bucket DESC LIMIT 500"
        )
        _ = db.sql(cv_q2)
        t0_q2 = time.perf_counter()
        r2 = db.sql(cv_q2)
        cv_q2_ms = (time.perf_counter() - t0_q2) * 1000.0
        print(f"[ChronoVec] Q2 (ASOF JOIN + Agg):            {cv_q2_ms:.2f} ms | rows={r2.row_count()}")

        # DuckDB comparison
        dk = duckdb.connect()
        dk.register("ticks", ticks)
        dk.register("refs", refs)
        dk_q1 = (
            f"SELECT symbol, time_bucket(INTERVAL '1 minute', ts) AS bucket, "
            f"AVG(price) AS avg_px, STDDEV(price) AS std_px, COUNT(*) AS n "
            f"FROM ticks WHERE epoch_ns(ts) >= {cutoff} "
            f"GROUP BY symbol, bucket ORDER BY bucket DESC LIMIT 500"
        )
        _ = dk.sql(dk_q1).fetchall()
        t0_dk1 = time.perf_counter()
        _ = dk.sql(dk_q1).to_arrow_table()
        dk_q1_ms = (time.perf_counter() - t0_dk1) * 1000.0

        dk_q2 = (
            f"SELECT e.symbol, time_bucket(INTERVAL '1 minute', e.ts) AS bucket, "
            f"AVG(e.price - r.baseline) AS delta_avg, COUNT(*) AS n "
            f"FROM ticks e ASOF JOIN refs r ON e.symbol = r.symbol AND e.ts >= r.ts "
            f"WHERE epoch_ns(e.ts) >= {cutoff} AND epoch_ns(e.ts) - epoch_ns(r.ts) <= 5000000000 "
            f"GROUP BY e.symbol, bucket ORDER BY bucket DESC LIMIT 500"
        )
        _ = dk.sql(dk_q2).fetchall()
        t0_dk2 = time.perf_counter()
        _ = dk.sql(dk_q2).to_arrow_table()
        dk_q2_ms = (time.perf_counter() - t0_dk2) * 1000.0
        print(f"[DuckDB]    Q1 (In-memory Arrow):            {dk_q1_ms:.2f} ms")
        print(f"[DuckDB]    Q2 (ASOF JOIN + Agg):            {dk_q2_ms:.2f} ms")

        # NumPy/PyArrow vectorized baseline (since Pandas may not be installed, measure PyArrow/NumPy)
        t0_pa = time.perf_counter()
        mask = ticks["ts"].to_numpy(zero_copy_only=False).view(np.int64) >= cutoff
        filt = ticks.filter(mask)
        _ = filt.group_by("symbol").aggregate([("price", "mean"), ("price", "stddev"), ("price", "count")])
        pa_q1_ms = (time.perf_counter() - t0_pa) * 1000.0
        print(f"[PyArrow]   Q1 (Filter+GroupBy symbol):      {pa_q1_ms:.2f} ms")

        if include_sqlite and num_rows <= 10_000_000:
            # Measure SQLite on a 1M slice and extrapolate or run full if small
            sample_n = min(num_rows, 1_000_000)
            con = sqlite3.connect(":memory:")
            con.execute("CREATE TABLE ticks (ts INTEGER, symbol TEXT, price REAL, volume INTEGER)")
            rows_iter = zip(
                ticks["ts"].slice(0, sample_n).to_numpy(zero_copy_only=False).view(np.int64).tolist(),
                ticks["symbol"].slice(0, sample_n).to_pylist(),
                ticks["price"].slice(0, sample_n).to_pylist(),
                ticks["volume"].slice(0, sample_n).to_pylist(),
            )
            con.executemany("INSERT INTO ticks VALUES (?, ?, ?, ?)", rows_iter)
            s_cut = t0 + int(sample_n * 0.8) * 1_000_000
            t0_sq = time.perf_counter()
            con.execute(
                "SELECT symbol, (ts / 60000000000) * 60000000000 AS bucket, "
                "AVG(price), COUNT(*) FROM ticks WHERE ts >= ? GROUP BY symbol, bucket LIMIT 500",
                (s_cut,),
            ).fetchall()
            sq_ms = (time.perf_counter() - t0_sq) * 1000.0
            print(f"[SQLite]    Q1 (1M-row unindexed scan):      {sq_ms:.2f} ms (scaled 10M ~ {sq_ms * (num_rows / sample_n):.0f} ms)")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=10_000_000)
    parser.add_argument("--sqlite", action="store_true")
    args = parser.parse_args()
    run_benchmark(args.rows, args.sqlite)
