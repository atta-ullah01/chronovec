from __future__ import annotations

import asyncio
import json
import os
import pathlib
import tempfile
import time
from typing import Any, Literal

import pyarrow as pa
import pyarrow.ipc as pa_ipc
from fastapi import FastAPI, File, HTTPException, UploadFile, WebSocket, WebSocketDisconnect
from fastapi.responses import Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest
from pydantic import BaseModel

import chronovec

DATA_DIR = pathlib.Path(os.environ.get("CHRONOVEC_DATA_DIR", "./data/chronovec_db"))
REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")
MAX_STREAM_LEN = int(os.environ.get("CHRONOVEC_MAX_STREAM_LEN", "200000"))

QUERY_LATENCY = Histogram(
    "chronovec_query_seconds",
    "End-to-end query latency in seconds",
    buckets=(0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0),
)
ROWS_SCANNED_TOTAL = Counter(
    "chronovec_rows_scanned_total",
    "Total rows scanned across ChronoVec table scans",
)
ZONEMAP_CHUNKS_SKIPPED_TOTAL = Counter(
    "chronovec_zonemap_chunks_skipped_total",
    "Total column chunks skipped via ZoneMap pruning",
)
STREAM_LAG = Gauge(
    "chronovec_stream_lag",
    "Current pending entries in Redis Stream ingest queue",
    ["table"],
)

app = FastAPI(title="ChronoVec Query & Streaming Ingest API", version="0.1.0")

_db: chronovec.Database | None = None
_redis_client: Any = None


def get_db() -> chronovec.Database:
    global _db
    if _db is None:
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        _db = chronovec.open(DATA_DIR)
    return _db


def get_redis():
    global _redis_client
    if _redis_client is None:
        import redis

        _redis_client = redis.Redis.from_url(REDIS_URL, decode_responses=True)
    return _redis_client


def stream_key(table: str) -> str:
    return f"chronovec:stream:{table}"


class QueryRequest(BaseModel):
    sql: str
    format: Literal["json", "arrow_ipc"] = "json"


class StreamIngestRequest(BaseModel):
    records: list[dict[str, Any]]


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/v1/tables/{name}/ingest")
async def ingest_file(
    name: str,
    file: UploadFile = File(...),
    sort_by: str | None = None,
) -> dict[str, Any]:
    db = get_db()
    suffix = pathlib.Path(file.filename or "upload.parquet").suffix.lower()
    if suffix not in {".parquet", ".csv"}:
        raise HTTPException(status_code=400, detail="Only .parquet or .csv files are supported")

    sort_cols = [c.strip() for c in sort_by.split(",") if c.strip()] if sort_by else None
    raw = await file.read()
    with tempfile.NamedTemporaryFile(suffix=suffix, delete=True) as tmp:
        tmp.write(raw)
        tmp.flush()
        if suffix == ".parquet":
            stats = db.ingest_parquet(name, tmp.name, sort_by=sort_cols)
        else:
            stats = db.ingest_csv(name, tmp.name, sort_by=sort_cols)
    return {"table": name, "ingest": stats}


@app.post("/v1/streams/{name}/ingest", status_code=202)
def ingest_stream_http(name: str, body: StreamIngestRequest) -> dict[str, Any]:
    if not body.records:
        return {"table": name, "enqueued": 0}
    try:
        r = get_redis()
        key = stream_key(name)
        cur_len = r.xlen(key)
        if cur_len + len(body.records) > MAX_STREAM_LEN:
            STREAM_LAG.labels(table=name).set(cur_len)
            raise HTTPException(
                status_code=429,
                detail=f"Backpressure active: stream '{name}' backlog ({cur_len}) exceeds limit ({MAX_STREAM_LEN})",
            )
        pipe = r.pipeline(transaction=False)
        for rec in body.records:
            pipe.xadd(key, {"payload": json.dumps(rec)})
        pipe.execute()
        new_len = r.xlen(key)
        STREAM_LAG.labels(table=name).set(new_len)
        return {"table": name, "enqueued": len(body.records), "stream_len": new_len}
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Redis stream unavailable: {exc}") from exc


@app.websocket("/v1/streams/{name}")
async def ingest_stream_ws(websocket: WebSocket, name: str) -> None:
    await websocket.accept()
    try:
        r = get_redis()
        key = stream_key(name)
        while True:
            raw_msg = await websocket.receive_text()
            data = json.loads(raw_msg)
            records = data if isinstance(data, list) else data.get("records", [data])
            cur_len = await asyncio.to_thread(r.xlen, key)
            if cur_len + len(records) > MAX_STREAM_LEN:
                await websocket.send_json({"error": "backpressure", "status": 429, "backlog": cur_len})
                continue

            def _push():
                pipe = r.pipeline(transaction=False)
                for rec in records:
                    pipe.xadd(key, {"payload": json.dumps(rec)})
                pipe.execute()
                return r.xlen(key)

            new_len = await asyncio.to_thread(_push)
            STREAM_LAG.labels(table=name).set(new_len)
            await websocket.send_json({"enqueued": len(records), "stream_len": new_len})
    except WebSocketDisconnect:
        return


@app.post("/v1/query")
def execute_query(req: QueryRequest) -> Response:
    db = get_db()
    db.reload()
    t0 = time.perf_counter()
    try:
        res = db.sql(req.sql)
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    elapsed = time.perf_counter() - t0
    metrics = res.explain_metrics()
    QUERY_LATENCY.observe(elapsed)
    ROWS_SCANNED_TOTAL.inc(metrics["rows_scanned"])
    ZONEMAP_CHUNKS_SKIPPED_TOTAL.inc(metrics["zonemap_chunks_skipped"])

    arrow_tbl = res.to_arrow()
    if req.format == "arrow_ipc":
        sink = pa.BufferOutputStream()
        with pa_ipc.new_stream(sink, arrow_tbl.schema) as writer:
            writer.write_table(arrow_tbl)
        return Response(
            content=sink.getvalue().to_pybytes(),
            media_type="application/vnd.apache.arrow.stream",
        )

    payload = {
        "rows": arrow_tbl.to_pylist(),
        "metrics": metrics,
    }
    return Response(content=json.dumps(payload, default=str), media_type="application/json")


@app.get("/v1/tables/{name}/stats")
def table_stats(name: str) -> dict[str, Any]:
    db = get_db()
    db.reload()
    if not db.has_table(name):
        raise HTTPException(status_code=404, detail=f"Table '{name}' not found")
    return db.table_stats(name)


@app.get("/metrics")
def prometheus_metrics() -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)
