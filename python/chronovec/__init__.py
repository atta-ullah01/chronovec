from __future__ import annotations

import pathlib
from typing import Any, Sequence

import numpy as np
import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

from . import _chronovec


def _arrow_type_to_cvec(dt: pa.DataType) -> str:
    if pa.types.is_timestamp(dt):
        return "TIMESTAMP_NS"
    if pa.types.is_integer(dt):
        return "INT64"
    if pa.types.is_floating(dt):
        return "FLOAT64"
    if pa.types.is_boolean(dt):
        return "BOOL"
    if pa.types.is_string(dt) or pa.types.is_large_string(dt):
        return "STRING"
    raise TypeError(f"Unsupported PyArrow column type: {dt}")


def _extract_column_buffers(arr: pa.ChunkedArray | pa.Array, cvec_type: str):
    if isinstance(arr, pa.ChunkedArray):
        arr = arr.combine_chunks()

    n = len(arr)
    valid_mask = None
    if arr.null_count > 0:
        valid_mask = np.asarray(arr.is_valid().to_numpy(zero_copy_only=False), dtype=np.uint8)

    if cvec_type == "TIMESTAMP_NS":
        if pa.types.is_timestamp(arr.type):
            if arr.type.unit != "ns":
                arr = arr.cast(pa.timestamp("ns"))
            if arr.null_count > 0:
                arr = arr.fill_null(0)
            np_arr = np.asarray(arr.to_numpy(zero_copy_only=False)).view(np.int64)
        else:
            if arr.null_count > 0:
                arr = arr.fill_null(0)
            np_arr = np.asarray(arr.to_numpy(zero_copy_only=False), dtype=np.int64)
        return (valid_mask, np.ascontiguousarray(np_arr, dtype=np.int64), None)

    if cvec_type == "INT64":
        if arr.null_count > 0:
            arr = arr.fill_null(0)
        np_arr = np.asarray(arr.to_numpy(zero_copy_only=False), dtype=np.int64)
        return (valid_mask, np.ascontiguousarray(np_arr, dtype=np.int64), None)

    if cvec_type == "FLOAT64":
        if arr.null_count > 0:
            arr = arr.fill_null(0.0)
        np_arr = np.asarray(arr.to_numpy(zero_copy_only=False), dtype=np.float64)
        return (valid_mask, np.ascontiguousarray(np_arr, dtype=np.float64), None)

    if cvec_type == "BOOL":
        if arr.null_count > 0:
            arr = arr.fill_null(False)
        np_arr = np.asarray(arr.to_numpy(zero_copy_only=False), dtype=np.uint8)
        return (valid_mask, np.ascontiguousarray(np_arr, dtype=np.uint8), None)

    if cvec_type == "STRING":
        if arr.null_count > 0:
            arr = arr.fill_null("")
        if pa.types.is_large_string(arr.type):
            arr = arr.cast(pa.string())
        bufs = arr.buffers()
        # Handle slice offsets cleanly if array has non-zero offset
        if arr.offset != 0:
            arr = pa.array(arr.to_pylist(), type=pa.string())
            bufs = arr.buffers()
        offs = np.frombuffer(bufs[1], dtype=np.int32, count=n + 1)
        data_buf = bufs[2] if bufs[2] is not None else b""
        return (valid_mask, offs, memoryview(data_buf))

    raise TypeError(f"Unsupported type: {cvec_type}")


class QueryResult:
    def __init__(self, inner: _chronovec.QueryResult):
        self._inner = inner

    def row_count(self) -> int:
        return self._inner.row_count()

    def explain_metrics(self) -> dict[str, Any]:
        return self._inner.explain_metrics()

    def schema_info(self) -> list[dict[str, Any]]:
        return self._inner.schema_info()

    def to_arrow(self) -> pa.Table:
        pairs = self._inner.export_arrow_batches()
        if not pairs:
            fields = []
            for c in self._inner.schema_info():
                t = c["type"]
                dt = {
                    "INT64": pa.int64(),
                    "FLOAT64": pa.float64(),
                    "TIMESTAMP_NS": pa.timestamp("ns"),
                    "BOOL": pa.bool_(),
                    "STRING": pa.string(),
                }[t]
                fields.append(pa.field(c["name"], dt, nullable=c["nullable"]))
            return pa.Table.from_batches([], schema=pa.schema(fields))

        batches = [
            pa.RecordBatch._import_from_c_capsule(schema_cap, arr_cap)
            for schema_cap, arr_cap in pairs
        ]
        return pa.Table.from_batches(batches)

    def to_pylist(self) -> list[dict[str, Any]]:
        return self.to_arrow().to_pylist()


class Database:
    def __init__(self, path: str | pathlib.Path, num_threads: int = 0):
        self.path = str(path)
        self._db = _chronovec.Database(self.path, num_threads)

    def create_table(
        self,
        name: str,
        columns: Sequence[tuple[str, str] | tuple[str, str, bool]],
        sort_by: Sequence[str] | None = None,
        if_not_exists: bool = True,
    ) -> None:
        norm_cols = [tuple(c) for c in columns]
        self._db.create_table(name, norm_cols, list(sort_by or []), if_not_exists)

    def has_table(self, name: str) -> bool:
        return self._db.has_table(name)

    def list_tables(self) -> list[str]:
        return self._db.list_tables()

    def reload(self) -> None:
        self._db.reload()

    def table_stats(self, name: str) -> dict[str, Any]:
        return self._db.table_stats(name)

    def ingest_arrow(
        self,
        table_name: str,
        table: pa.Table,
        sort_by: Sequence[str] | None = None,
        row_group_size: int = 65536,
    ) -> dict[str, Any]:
        if sort_by:
            table = table.sort_by([(c, "ascending") for c in sort_by])

        if not self.has_table(table_name):
            cols = [(f.name, _arrow_type_to_cvec(f.type), f.nullable) for f in table.schema]
            self.create_table(table_name, cols, sort_by=sort_by, if_not_exists=True)

        meta = self.table_stats(table_name)
        col_bufs = []
        for col_meta in meta["columns"]:
            cname = col_meta["name"]
            ctype = col_meta["type"]
            col_bufs.append(_extract_column_buffers(table[cname], ctype))

        return self._db.ingest_columnar(table_name, table.num_rows, col_bufs, row_group_size)

    def ingest_parquet(
        self,
        table_name: str,
        parquet_path: str | pathlib.Path,
        sort_by: Sequence[str] | None = None,
        row_group_size: int = 65536,
    ) -> dict[str, Any]:
        tbl = pq.read_table(str(parquet_path))
        return self.ingest_arrow(table_name, tbl, sort_by=sort_by, row_group_size=row_group_size)

    def ingest_csv(
        self,
        table_name: str,
        csv_path: str | pathlib.Path,
        sort_by: Sequence[str] | None = None,
        row_group_size: int = 65536,
    ) -> dict[str, Any]:
        tbl = pacsv.read_csv(str(csv_path))
        return self.ingest_arrow(table_name, tbl, sort_by=sort_by, row_group_size=row_group_size)

    def ingest_records(
        self,
        table_name: str,
        records: list[dict[str, Any]],
        sort_by: Sequence[str] | None = None,
        row_group_size: int = 65536,
    ) -> dict[str, Any]:
        if not records:
            return {"total_rows": 0, "num_row_groups": 0}
        if self.has_table(table_name):
            meta = self.table_stats(table_name)
            fields = []
            for c in meta["columns"]:
                dt = {
                    "INT64": pa.int64(),
                    "FLOAT64": pa.float64(),
                    "TIMESTAMP_NS": pa.timestamp("ns"),
                    "BOOL": pa.bool_(),
                    "STRING": pa.string(),
                }[c["type"]]
                fields.append(pa.field(c["name"], dt, nullable=c["nullable"]))
            tbl = pa.Table.from_pylist(records, schema=pa.schema(fields))
        else:
            tbl = pa.Table.from_pylist(records)
        return self.ingest_arrow(table_name, tbl, sort_by=sort_by, row_group_size=row_group_size)

    def sql(self, query: str) -> QueryResult:
        return QueryResult(self._db.sql(query))


def open(path: str | pathlib.Path, num_threads: int = 0) -> Database:
    return Database(path, num_threads=num_threads)


__all__ = ["Database", "QueryResult", "open"]
