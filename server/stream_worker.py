from __future__ import annotations

import json
import os
import pathlib
import signal
import time
from typing import Any

import redis

import chronovec

DATA_DIR = pathlib.Path(os.environ.get("CHRONOVEC_DATA_DIR", "./data/chronovec_db"))
REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")
CONSUMER_GROUP = os.environ.get("CHRONOVEC_CONSUMER_GROUP", "chronovec_workers")
CONSUMER_NAME = os.environ.get("CHRONOVEC_CONSUMER_NAME", f"worker-{os.getpid()}")
FLUSH_MAX_ROWS = int(os.environ.get("CHRONOVEC_FLUSH_ROWS", "65536"))
FLUSH_INTERVAL_SEC = float(os.environ.get("CHRONOVEC_FLUSH_INTERVAL_SEC", "1.0"))
STREAM_PREFIX = "chronovec:stream:"


class MicroBatchFlusher:
    """Buffers Redis Stream entries up to 65,536 rows or 1s and flushes atomic .cvec RowGroups."""

    def __init__(
        self,
        db: chronovec.Database,
        redis_client: redis.Redis,
        flush_max_rows: int = FLUSH_MAX_ROWS,
        flush_interval_sec: float = FLUSH_INTERVAL_SEC,
    ):
        self.db = db
        self.redis = redis_client
        self.flush_max_rows = flush_max_rows
        self.flush_interval_sec = flush_interval_sec
        self._buffers: dict[str, list[tuple[str, dict[str, Any]]]] = {}
        self._last_flush: dict[str, float] = {}
        self._known_groups: set[str] = set()

    def ensure_group(self, key: str) -> None:
        if key in self._known_groups:
            return
        try:
            self.redis.xgroup_create(key, CONSUMER_GROUP, id="0", mkstream=True)
        except redis.exceptions.ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise
        self._known_groups.add(key)

    def flush_table(self, table: str) -> int:
        entries = self._buffers.get(table)
        if not entries:
            return 0
        records = [rec for _, rec in entries]
        msg_ids = [mid for mid, _ in entries]
        self.db.ingest_records(table, records)
        key = f"{STREAM_PREFIX}{table}"
        self.redis.xack(key, CONSUMER_GROUP, *msg_ids)
        self._buffers[table] = []
        self._last_flush[table] = time.monotonic()
        return len(records)

    def poll_once(self, tables: list[str] | None = None, block_ms: int = 200) -> int:
        if tables is None:
            keys = [k for k in self.redis.scan_iter(match=f"{STREAM_PREFIX}*")]
        else:
            keys = [f"{STREAM_PREFIX}{t}" for t in tables]

        if not keys:
            time.sleep(block_ms / 1000.0)
            return 0

        streams_arg = {}
        for k in keys:
            self.ensure_group(k)
            streams_arg[k] = ">"

        resp = self.redis.xreadgroup(
            groupname=CONSUMER_GROUP,
            consumername=CONSUMER_NAME,
            streams=streams_arg,
            count=4096,
            block=block_ms,
        )

        now = time.monotonic()
        for key, msgs in resp:
            table = key[len(STREAM_PREFIX) :]
            buf = self._buffers.setdefault(table, [])
            self._last_flush.setdefault(table, now)
            for msg_id, fields in msgs:
                buf.append((msg_id, json.loads(fields["payload"])))

        flushed = 0
        for table in list(self._buffers.keys()):
            buf = self._buffers[table]
            if not buf:
                continue
            age = now - self._last_flush.get(table, now)
            if len(buf) >= self.flush_max_rows or age >= self.flush_interval_sec:
                flushed += self.flush_table(table)
        return flushed


def main() -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    db = chronovec.open(DATA_DIR)
    r = redis.Redis.from_url(REDIS_URL, decode_responses=True)
    flusher = MicroBatchFlusher(db, r)

    running = True

    def _stop(_sig, _frame):
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    while running:
        try:
            flusher.poll_once()
        except Exception as exc:
            print(f"[stream_worker] error: {exc}", flush=True)
            time.sleep(1.0)

    for tbl in list(flusher._buffers.keys()):
        flusher.flush_table(tbl)


if __name__ == "__main__":
    main()
