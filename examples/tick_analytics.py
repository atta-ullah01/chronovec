import pathlib
import tempfile

import numpy as np
import pyarrow as pa

import chronovec


def main():
    rng = np.random.default_rng(7)
    n_rows = 250_000
    t0 = 1764547200_000_000_000
    symbols = np.array(["AAPL", "MSFT", "NVDA", "GOOG", "META"])

    ticks = pa.table(
        {
            "ts": pa.array(t0 + np.arange(n_rows, dtype=np.int64) * 10_000_000, type=pa.timestamp("ns")),
            "symbol": pa.array(symbols[rng.integers(0, len(symbols), size=n_rows)]),
            "price": pa.array(np.round(150.0 + rng.normal(0.0, 2.5, size=n_rows), 4)),
            "volume": pa.array(rng.integers(10, 500, size=n_rows, dtype=np.int64)),
        }
    )

    ref_ts = t0 + np.arange(0, n_rows, 50, dtype=np.int64) * 10_000_000
    refs = pa.table(
        {
            "symbol": pa.array(symbols[np.arange(len(ref_ts)) % len(symbols)]),
            "ts": pa.array(ref_ts, type=pa.timestamp("ns")),
            "baseline": pa.array(np.round(150.0 + rng.normal(0.0, 0.5, size=len(ref_ts)), 4)),
        }
    )

    with tempfile.TemporaryDirectory() as tmpdir:
        db = chronovec.open(pathlib.Path(tmpdir) / "store")
        db.ingest_arrow("ticks", ticks, row_group_size=65536)
        db.ingest_arrow("refs", refs, sort_by=["symbol", "ts"], row_group_size=65536)

        stats = db.table_stats("ticks")
        print(
            f"ticks: {stats['total_rows']} rows, {stats['total_row_groups']} row groups, "
            f"{stats['compression_ratio']:.2f}x compression, codecs={stats['segments'][0]['codecs']}"
        )

        cutoff = t0 + int(n_rows * 0.85) * 10_000_000
        res = db.sql(
            f"""
            SELECT e.symbol,
                   time_bucket('5m', e.ts) AS bucket,
                   AVG(e.price - r.baseline) AS delta_avg,
                   STDDEV(e.price) AS val_std,
                   COUNT(*) AS n
            FROM ticks e
            ASOF JOIN refs r ON e.symbol = r.symbol AND e.ts >= r.ts WITHIN '5s'
            WHERE e.ts >= {cutoff}
            GROUP BY e.symbol, bucket
            ORDER BY bucket DESC, e.symbol ASC
            LIMIT 10
            """
        )

        arrow_tbl = res.to_arrow()
        print("metrics:", res.explain_metrics())
        for row in arrow_tbl.to_pylist()[:5]:
            print(row)


if __name__ == "__main__":
    main()
