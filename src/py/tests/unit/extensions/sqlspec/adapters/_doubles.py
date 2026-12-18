"""Shared SQLSpec adapter unit-test doubles for relational, BigQuery, Postgres, Oracle, and Spanner suites."""

import base64
import re
from collections.abc import Mapping, Sequence
from typing import Any

from tests.unit.db.adapters.spanner._doubles import ClosableFakeSpannerClient, FakeSpannerClient
from vertebra.db import ArrowCursor, NotFoundError
from vertebra.db.adapters.bigquery import BigQueryConfig, BigQueryDryRunResult, ObjectTableConfig
from vertebra.extensions.sqlspec import ObjectStoreBackend

__all__ = (
    "DelegatingAsyncCursor",
    "DelegatingSyncCursor",
    "InMemoryBigQueryEngine",
    "RecordingAsyncConn",
    "RecordingSyncConn",
    "SimulatedAsyncCoreDriver",
    "SimulatedAsyncCursor",
    "SimulatedSyncCoreDriver",
    "SimulatedSyncCursor",
    "StoreFakeSpannerClient",
)


class StoreFakeSpannerClient(ClosableFakeSpannerClient):
    """FakeSpannerClient extended with Spanner JSON, FARM_FINGERPRINT, and MERGE shims for SQLite."""

    def __init__(self) -> None:
        super().__init__()
        self.executed_queries: list[str] = []
        self._conn.create_function("PARSE_JSON", 1, lambda val: val)
        self._conn.create_function("FARM_FINGERPRINT", 1, lambda val: abs(hash(str(val))))

    def query(
        self,
        sql: str,
        params_json: str | None = None,
        staleness_mode: str = "strong",
        staleness_ms: int = 0,
    ) -> dict[str, Any]:
        self.executed_queries.append(sql)
        return super().query(sql, params_json, staleness_mode, staleness_ms)

    @staticmethod
    def _coerce_cell(val: Any) -> Any:
        if isinstance(val, dict):
            typ = val.get("type")
            if typ == "BYTES":
                encoded = val.get("value") if "value" in val else val.get("base64")
                if isinstance(encoded, str):
                    return base64.b64decode(encoded)
            if typ in {"TIMESTAMP", "DATE", "JSON", "JSONB", "PG_JSONB", "NUMERIC"} and "value" in val:
                return val["value"]
        return FakeSpannerClient._coerce_cell(val)

    @staticmethod
    def _translate_ddl(ddl: str) -> str:
        cleaned = re.sub(
            r"DEFAULT\s*\(MOD\(ABS\(FARM_FINGERPRINT\([^)]+\)\)\s*,\s*\d+\)\)",
            "DEFAULT 0",
            ddl,
            flags=re.IGNORECASE,
        )
        cleaned = re.sub(r"\s+STORING\s*\([^)]+\)", "", cleaned, flags=re.IGNORECASE)
        return FakeSpannerClient._translate_ddl(cleaned)

    def _adapt_sql(self, sql: str, params_json: str | None) -> tuple[str, list[Any]]:
        rewritten = re.sub(r",\s*options\s*=>\s*JSON\s*'[^']*'", "", sql, flags=re.IGNORECASE)
        upper_rewritten = rewritten.upper()
        insert_marker = "WHEN NOT MATCHED THEN INSERT"
        insert_idx = upper_rewritten.find(insert_marker)
        if upper_rewritten.lstrip().startswith("MERGE") and insert_idx != -1:
            table_match = re.search(r"MERGE\s+INTO\s+([A-Za-z0-9_]+)", rewritten, re.IGNORECASE)
            rest = rewritten[insert_idx + len(insert_marker) :].strip()
            vals_idx = rest.upper().find("VALUES")
            if table_match and vals_idx != -1:
                table = table_match.group(1)
                cols_part = rest[:vals_idx].strip()
                vals_part = re.sub(r"\bsource\.", "@", rest[vals_idx + len("VALUES") :].strip())
                verb = "INSERT OR REPLACE" if "WHEN MATCHED THEN UPDATE" in upper_rewritten else "INSERT OR IGNORE"
                rewritten = f"{verb} INTO {table} {cols_part} VALUES {vals_part}"
        return super()._adapt_sql(rewritten, params_json)


def _is_row_returning_sql(sql: str) -> bool:
    """Heuristically identify row-returning statements for recording test-double cursors."""
    upper = sql.lstrip().upper()
    return (
        upper.startswith(("SELECT", "WITH", "SHOW", "PRAGMA", "VALUES")) or "RETURNING" in upper or " OUTPUT " in upper
    )


class DelegatingSyncCursor:
    """Sync DB-API cursor double delegating to a recording fake connection's methods."""

    def __init__(self, conn: Any) -> None:
        self._conn = conn
        self.description: tuple[tuple[Any, ...], ...] | None = None
        self.rowcount: int = -1
        self.lastrowid: Any = None
        self._rows: list[tuple[Any, ...]] = []

    def execute(self, sql: str, parameters: Any = None) -> None:
        params = None if parameters in (None, (), [], {}) else parameters
        if _is_row_returning_sql(sql):
            rows, cols = self._conn.execute_with_description(sql, params)
            self.description = tuple((str(col), None, None, None, None, None, None) for col in cols)
            self._rows = [tuple(row[col] for col in cols) if isinstance(row, dict) else tuple(row) for row in rows]
            self.rowcount = -1
            return
        res = self._conn.execute(sql, params)
        self.description = None
        self._rows = []
        self.rowcount = int(res) if res is not None else 0

    def executemany(self, sql: str, param_sets: Any) -> None:
        res = self._conn.execute_many(sql, param_sets)
        self.description = None
        self._rows = []
        self.rowcount = int(res) if res is not None else 0

    def fetchall(self) -> list[tuple[Any, ...]]:
        rows = self._rows
        self._rows = []
        return rows

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._rows.pop(0) if self._rows else None

    def fetchmany(self, size: int = 1) -> list[tuple[Any, ...]]:
        chunk = self._rows[:size]
        self._rows = self._rows[size:]
        return chunk

    def close(self) -> None:
        return None


class DelegatingAsyncCursor:
    """Async DB-API cursor double delegating to a recording async fake connection's methods."""

    def __init__(self, conn: Any) -> None:
        self._conn = conn
        self.description: tuple[tuple[Any, ...], ...] | None = None
        self.rowcount: int = -1
        self.lastrowid: Any = None
        self._rows: list[tuple[Any, ...]] = []

    async def execute(self, sql: str, parameters: Any = None) -> None:
        params = None if parameters in (None, (), [], {}) else parameters
        if _is_row_returning_sql(sql):
            rows, cols = await self._conn.execute_with_description(sql, params)
            self.description = tuple((str(col), None, None, None, None, None, None) for col in cols)
            self._rows = [tuple(row[col] for col in cols) if isinstance(row, dict) else tuple(row) for row in rows]
            self.rowcount = -1
            return
        res = await self._conn.execute(sql, params)
        self.description = None
        self._rows = []
        self.rowcount = int(res) if res is not None else 0

    async def executemany(self, sql: str, param_sets: Any) -> None:
        res = await self._conn.execute_many(sql, param_sets)
        self.description = None
        self._rows = []
        self.rowcount = int(res) if res is not None else 0

    async def fetchall(self) -> list[tuple[Any, ...]]:
        rows = self._rows
        self._rows = []
        return rows

    async def fetchone(self) -> tuple[Any, ...] | None:
        return self._rows.pop(0) if self._rows else None

    async def fetchmany(self, size: int = 1) -> list[tuple[Any, ...]]:
        chunk = self._rows[:size]
        self._rows = self._rows[size:]
        return chunk

    async def close(self) -> None:
        return None


class RecordingSyncConn:
    """In-memory recording native sync driver double for relational adapter tests."""

    def __init__(
        self,
        *,
        rows: list[dict[str, Any]] | None = None,
        columns: list[str] | None = None,
        scalar: Any = None,
    ) -> None:
        self._closed = False
        self._in_tx = False
        self.rows = list(rows or [])
        self.columns = list(columns or [])
        self.scalar = scalar
        self.calls: list[tuple[str, str, Any]] = []
        self.scripts: list[str] = []
        self.tx_events: list[str] = []
        self.rowcount: int = 0

    @property
    def closed(self) -> bool:
        return self._closed

    @property
    def in_transaction(self) -> bool:
        return self._in_tx

    def open(self) -> None:
        self._closed = False

    def close(self) -> None:
        self._closed = True

    def execute(self, sql: str, parameters: Any = None, **kwargs: Any) -> int:
        _ = kwargs
        self.calls.append(("execute", sql, parameters))
        self.rowcount = 1
        return 1

    def execute_many(self, sql: str, param_sets: Any = None, **kwargs: Any) -> int:
        _ = kwargs
        batch = list(param_sets or [])
        self.calls.append(("execute_many", sql, batch))
        self.rowcount = len(batch)
        return len(batch)

    def executemany(self, sql: str, param_sets: Any = None, **kwargs: Any) -> None:
        _ = kwargs
        batch = list(param_sets or [])
        self.calls.append(("executemany", sql, batch))
        self.rowcount = len(batch)

    def execute_script(self, sql: str, **kwargs: Any) -> int:
        _ = kwargs
        self.scripts.append(sql)
        return 1

    def execute_with_description(
        self,
        sql: str,
        parameters: Any = None,
        **kwargs: Any,
    ) -> tuple[list[Any], list[str]]:
        _ = kwargs
        self.calls.append(("execute_with_description", sql, parameters))
        if self.scalar is not None:
            return [(self.scalar,)], (self.columns or ["val"])
        cols = self.columns or (list(self.rows[0].keys()) if self.rows else [])
        tuple_rows = [tuple(row[col] for col in cols) for row in self.rows]
        return tuple_rows, cols

    def select(self, sql: str, parameters: Any = None, **kwargs: Any) -> list[dict[str, Any]]:
        _ = kwargs
        self.calls.append(("select", sql, parameters))
        return self.rows

    def select_one(self, sql: str, parameters: Any = None, **kwargs: Any) -> dict[str, Any] | None:
        _ = kwargs
        self.calls.append(("select_one", sql, parameters))
        return self.rows[0] if self.rows else None

    def begin(self) -> None:
        self._in_tx = True
        self.tx_events.append("begin")

    def commit(self) -> None:
        self._in_tx = False
        self.tx_events.append("commit")

    def rollback(self) -> None:
        self._in_tx = False
        self.tx_events.append("rollback")

    def cursor(self, *, lazy_begin: bool = False) -> DelegatingSyncCursor:
        _ = lazy_begin
        return DelegatingSyncCursor(self)


class RecordingAsyncConn:
    """In-memory recording native async driver double for relational adapter tests."""

    def __init__(self, *, rows: list[dict[str, Any]] | None = None, columns: list[str] | None = None) -> None:
        self._closed = False
        self._in_tx = False
        self.rows = list(rows or [])
        self.columns = list(columns or [])
        self.calls: list[tuple[str, str, Any]] = []
        self.scripts: list[str] = []
        self.tx_events: list[str] = []
        self.rowcount: int = 0

    @property
    def closed(self) -> bool:
        return self._closed

    @property
    def in_transaction(self) -> bool:
        return self._in_tx

    async def open(self) -> None:
        self._closed = False

    async def close(self) -> None:
        self._closed = True

    async def execute(self, sql: str, parameters: Any = None, **kwargs: Any) -> int:
        _ = kwargs
        self.calls.append(("execute", sql, parameters))
        self.rowcount = 1
        return 1

    async def execute_many(self, sql: str, param_sets: Any = None, **kwargs: Any) -> int:
        _ = kwargs
        batch = list(param_sets or [])
        self.calls.append(("execute_many", sql, batch))
        self.rowcount = len(batch)
        return len(batch)

    async def executemany(self, sql: str, param_sets: Any = None, **kwargs: Any) -> None:
        _ = kwargs
        batch = list(param_sets or [])
        self.calls.append(("executemany", sql, batch))
        self.rowcount = len(batch)

    async def execute_script(self, sql: str, **kwargs: Any) -> int:
        _ = kwargs
        self.scripts.append(sql)
        return 1

    async def execute_with_description(
        self,
        sql: str,
        parameters: Any = None,
        **kwargs: Any,
    ) -> tuple[list[Any], list[str]]:
        _ = kwargs
        self.calls.append(("execute_with_description", sql, parameters))
        cols = self.columns or (list(self.rows[0].keys()) if self.rows else [])
        tuple_rows = [tuple(row[col] for col in cols) for row in self.rows]
        return tuple_rows, cols

    async def select(self, sql: str, parameters: Any = None, **kwargs: Any) -> list[dict[str, Any]]:
        _ = kwargs
        self.calls.append(("select", sql, parameters))
        return self.rows

    async def select_one(self, sql: str, parameters: Any = None, **kwargs: Any) -> dict[str, Any] | None:
        _ = kwargs
        self.calls.append(("select_one", sql, parameters))
        return self.rows[0] if self.rows else None

    async def begin(self) -> None:
        self._in_tx = True
        self.tx_events.append("begin")

    async def commit(self) -> None:
        self._in_tx = False
        self.tx_events.append("commit")

    async def rollback(self) -> None:
        self._in_tx = False
        self.tx_events.append("rollback")

    def cursor(self, *, lazy_begin: bool = False) -> DelegatingAsyncCursor:
        _ = lazy_begin
        return DelegatingAsyncCursor(self)


class InMemoryBigQueryEngine:
    """In-memory GoogleSQL simulator backing sync and async BigQuery drivers for store unit tests."""

    def __init__(self, project_id: str = "test-proj", dataset_id: str = "app_ds") -> None:
        self.project_id = project_id
        self.dataset_id = dataset_id
        self.config = BigQueryConfig(
            project_id=project_id,
            dataset_id=dataset_id,
            rest_endpoint="http://127.0.0.1:9050",
        )
        self.ddl_statements: list[str] = []
        self.executed_sql: list[tuple[str, Any]] = []
        self.kv_store: dict[str, dict[str, Any]] = {}
        self.event_queue: dict[str, dict[str, Any]] = {}
        self.metrics_rows: list[dict[str, Any]] = [
            {"id": 1, "name": "alpha", "score": 10.0},
            {"id": 2, "name": "beta", "score": 20.0},
        ]
        self.last_query_metadata: dict[str, Any] = {
            "job_id": "job-sim-1",
            "session_id": "sess-sim-1",
            "total_rows": 2,
            "total_bytes_processed": 1024,
            "total_bytes_billed": 1024,
            "cache_hit": False,
            "num_dml_affected_rows": 1,
        }

    def execute_sql(
        self,
        sql: str,
        parameters: Mapping[str, Any] | Sequence[Any] | None = None,
    ) -> int:
        params = dict(parameters) if isinstance(parameters, Mapping) else {}
        self.executed_sql.append((sql, params))
        upper = sql.strip().upper()

        if upper.startswith("CREATE "):
            self.ddl_statements.append(sql)
            return 0

        if "VERTEBRA_KV_STORE" in upper:
            if upper.startswith("MERGE "):
                k = str(params["session_id"])
                self.kv_store[k] = {
                    "session_id": k,
                    "data": params["data"],
                    "expires_at": params.get("expires_at"),
                }
                return 1
            if upper.startswith("DELETE "):
                if "SESSION_ID = @SESSION_ID" in upper:
                    self.kv_store.pop(str(params.get("session_id", "")), None)
                elif "EXPIRES_AT <=" in upper:
                    now_str = str(params.get("now", ""))
                    self.kv_store = {
                        k: v
                        for k, v in self.kv_store.items()
                        if not (v.get("expires_at") is not None and str(v["expires_at"]) <= now_str)
                    }
                else:
                    self.kv_store.clear()
                return 1

        if "VERTEBRA_EVENT_QUEUE" in upper:
            if upper.startswith("INSERT "):
                eid = str(params["event_id"])
                self.event_queue[eid] = {
                    "event_id": eid,
                    "channel": str(params["channel"]),
                    "payload_json": str(params["payload_json"]),
                    "status": "PENDING",
                    "published_at": params.get("published_at"),
                }
                return 1
            if upper.startswith("UPDATE "):
                eid = str(params.get("event_id", ""))
                if eid in self.event_queue:
                    self.event_queue[eid]["status"] = "ACKED"
                    return 1
                return 0

        return 1

    def select_sql(
        self,
        sql: str,
        parameters: Mapping[str, Any] | Sequence[Any] | None = None,
    ) -> list[dict[str, Any]]:
        params = dict(parameters) if isinstance(parameters, Mapping) else {}
        self.executed_sql.append((sql, params))
        upper = sql.strip().upper()

        if "INFORMATION_SCHEMA.TABLES" in upper:
            return [
                {
                    "table_catalog": self.project_id,
                    "table_schema": self.dataset_id,
                    "table_name": "metrics",
                    "table_type": "BASE TABLE",
                    "creation_time": "2026-11-02T00:00:00Z",
                    "ddl": "CREATE TABLE metrics (id INT64, name STRING, score FLOAT64)",
                }
            ]
        if "INFORMATION_SCHEMA.COLUMNS" in upper:
            return [
                {
                    "table_name": params.get("table_name", "metrics"),
                    "column_name": "id",
                    "ordinal_position": 1,
                    "is_nullable": "NO",
                    "data_type": "INT64",
                    "is_partitioning_column": "NO",
                    "clustering_ordinal_position": 1,
                }
            ]
        if "INFORMATION_SCHEMA.PARTITIONS" in upper:
            return [
                {
                    "table_name": params.get("table_name", "metrics"),
                    "partition_id": "20261102",
                    "total_rows": 2,
                    "total_logical_bytes": 1024,
                    "total_billable_bytes": 1024,
                    "last_modified_time": "2026-11-02T00:00:00Z",
                    "storage_tier": "ACTIVE",
                }
            ]

        if "VERTEBRA_KV_STORE" in upper:
            k = str(params.get("session_id", params.get("store_key", "")))
            entry = self.kv_store.get(k)
            return [entry] if entry is not None else []

        if "VERTEBRA_EVENT_QUEUE" in upper:
            ch = str(params.get("channel", ""))
            return [ev for ev in self.event_queue.values() if ev.get("channel") == ch and ev.get("status") == "PENDING"]

        return list(self.metrics_rows)


class SimulatedSyncCursor:
    """PEP 249 cursor adapter over ``SimulatedSyncCoreDriver``."""

    def __init__(self, driver: "SimulatedSyncCoreDriver") -> None:
        self._driver = driver
        self.description: tuple[tuple[Any, ...], ...] | None = None
        self.rowcount: int = -1
        self.query_metadata: dict[str, Any] | None = None
        self._rows: list[tuple[Any, ...]] = []

    def execute(self, sql: str, parameters: Any = None) -> None:
        upper = sql.lstrip().upper()
        if upper.startswith(("SELECT", "WITH")):
            dict_rows = self._driver.select(sql, parameters)
            if dict_rows:
                cols = list(dict_rows[0].keys())
                self.description = tuple((str(col), None, None, None, None, None, None) for col in cols)
                self._rows = [tuple(row.get(col) for col in cols) for row in dict_rows]
                self.rowcount = len(self._rows)
            else:
                self.description = ()
                self._rows = []
                self.rowcount = 0
        else:
            affected = self._driver.execute(sql, parameters)
            self.description = None
            self._rows = []
            self.rowcount = int(affected)
        self.query_metadata = dict(self._driver.last_query_metadata)

    def executemany(self, sql: str, seq_of_parameters: Sequence[Any]) -> None:
        affected = self._driver.execute_many(sql, seq_of_parameters)
        self.description = None
        self._rows = []
        self.rowcount = int(affected)
        self.query_metadata = dict(self._driver.last_query_metadata)

    def fetchall(self) -> list[tuple[Any, ...]]:
        rows = list(self._rows)
        self._rows.clear()
        return rows

    def close(self) -> None:
        self._rows.clear()


class SimulatedAsyncCursor:
    """Async PEP 249 cursor adapter over ``SimulatedAsyncCoreDriver``."""

    def __init__(self, driver: "SimulatedAsyncCoreDriver") -> None:
        self._driver = driver
        self.description: tuple[tuple[Any, ...], ...] | None = None
        self.rowcount: int = -1
        self.query_metadata: dict[str, Any] | None = None
        self._rows: list[tuple[Any, ...]] = []

    async def execute(self, sql: str, parameters: Any = None) -> None:
        upper = sql.lstrip().upper()
        if upper.startswith(("SELECT", "WITH")):
            dict_rows = await self._driver.select(sql, parameters)
            if dict_rows:
                cols = list(dict_rows[0].keys())
                self.description = tuple((str(col), None, None, None, None, None, None) for col in cols)
                self._rows = [tuple(row.get(col) for col in cols) for row in dict_rows]
                self.rowcount = len(self._rows)
            else:
                self.description = ()
                self._rows = []
                self.rowcount = 0
        else:
            affected = await self._driver.execute(sql, parameters)
            self.description = None
            self._rows = []
            self.rowcount = int(affected)
        self.query_metadata = dict(self._driver.last_query_metadata)

    async def executemany(self, sql: str, seq_of_parameters: Sequence[Any]) -> None:
        affected = await self._driver.execute_many(sql, seq_of_parameters)
        self.description = None
        self._rows = []
        self.rowcount = int(affected)
        self.query_metadata = dict(self._driver.last_query_metadata)

    async def fetchall(self) -> list[tuple[Any, ...]]:
        rows = list(self._rows)
        self._rows.clear()
        return rows

    async def close(self) -> None:
        self._rows.clear()


class SimulatedSyncCoreDriver:
    """Sync core driver backed by ``InMemoryBigQueryEngine``."""

    def __init__(self, engine: InMemoryBigQueryEngine) -> None:
        self._engine = engine
        self.config = engine.config
        self.project_id = engine.project_id
        self.dataset_id = engine.dataset_id
        self.last_query_metadata = engine.last_query_metadata

    def connect(self) -> "SimulatedSyncCoreDriver":
        return self

    def close(self) -> None:
        return None

    def begin(self) -> None:
        return None

    def commit(self) -> None:
        return None

    def rollback(self) -> None:
        return None

    def cursor(self) -> SimulatedSyncCursor:
        return SimulatedSyncCursor(self)

    def execute(
        self,
        sql: str,
        parameters: Mapping[str, Any] | Sequence[Any] | None = None,
        **_kwargs: Any,
    ) -> int:
        return self._engine.execute_sql(sql, parameters)

    def execute_many(
        self,
        sql: str,
        parameter_sets: Sequence[Mapping[str, Any] | Sequence[Any]],
    ) -> int:
        return sum(self._engine.execute_sql(sql, p) for p in parameter_sets)

    def execute_script(
        self,
        sql: str,
        parameters: Mapping[str, Any] | Sequence[Any] | None = None,
    ) -> list[dict[str, Any]]:
        return self._engine.select_sql(sql, parameters)

    def select(
        self,
        sql: str,
        parameters: Mapping[str, Any] | Sequence[Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
    ) -> list[Any]:
        _ = schema_type
        return self._engine.select_sql(sql, parameters)

    def select_one(
        self,
        sql: str,
        parameters: Mapping[str, Any] | Sequence[Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
    ) -> Any:
        rows = self.select(sql, parameters, schema_type=schema_type)
        if not rows:
            msg = "BigQuery query returned no rows"
            raise NotFoundError(msg)
        return rows[0]

    def select_one_or_none(
        self,
        sql: str,
        parameters: Mapping[str, Any] | Sequence[Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
    ) -> Any | None:
        rows = self.select(sql, parameters, schema_type=schema_type)
        return rows[0] if rows else None

    def select_value(
        self,
        sql: str,
        parameters: Mapping[str, Any] | Sequence[Any] | None = None,
    ) -> Any:
        rows = self.select(sql, parameters)
        if not rows:
            msg = "BigQuery query returned no rows"
            raise NotFoundError(msg)
        first = rows[0]
        return next(iter(first.values())) if first else None

    def dry_run(
        self,
        sql: str,
        parameters: Mapping[str, Any] | Sequence[Any] | None = None,
    ) -> BigQueryDryRunResult:
        _ = (sql, parameters)
        return BigQueryDryRunResult(
            total_bytes_processed=2048,
            total_bytes_billed=2048,
            cache_hit=True,
            referenced_tables=("test-proj.app_ds.metrics",),
            estimated_cost_usd=0.0,
        )

    def select_to_arrow(
        self,
        sql: str,
        parameters: Mapping[str, Any] | Sequence[Any] | None = None,
        **_kwargs: Any,
    ) -> ArrowCursor:
        rows = self.select(sql, parameters)
        return ArrowCursor.from_rows(rows, threshold_rows=1)

    def load_from_arrow(self, table_name: str, data: ArrowCursor | bytes | Any, **_kwargs: Any) -> int:
        _ = table_name
        cursor = data if isinstance(data, ArrowCursor) else ArrowCursor(bytes(data))
        rows = cursor.to_pylist()
        self._engine.metrics_rows.extend(rows)
        return len(rows)

    def export_to_object_store(
        self,
        sql_or_table: str,
        destination_uri: str,
        *,
        store: Any | None = None,
        format: str = "parquet",
        compression: str = "ZSTD",
        overwrite: bool = True,
    ) -> int:
        _ = overwrite
        cursor = self.select_to_arrow(sql_or_table)
        if isinstance(store, ObjectStoreBackend):
            key = destination_uri.split("://", 1)[-1].split("/", 1)[-1]
            store.write_arrow_cursor_sync(key, cursor, file_format=format, compression=compression)
        return cursor.row_count

    def load_from_object_store(
        self,
        table: str,
        source_uris: str | Sequence[str],
        *,
        store: Any | None = None,
        format: str = "parquet",
        write_disposition: str = "WRITE_APPEND",
    ) -> int:
        _ = (table, write_disposition)
        uris = [source_uris] if isinstance(source_uris, str) else list(source_uris)
        total = 0
        for u in uris:
            if isinstance(store, ObjectStoreBackend):
                key = u.split("://", 1)[-1].split("/", 1)[-1]
                tbl = store.read_arrow_sync(key, file_format=format)
                total += len(tbl.to_pylist())
        return total

    def create_object_table(self, config: ObjectTableConfig, *, if_not_exists: bool = True) -> None:
        self._engine.ddl_statements.append(config.create_object_table_sql(if_not_exists=if_not_exists))


class SimulatedAsyncCoreDriver:
    """Async core driver backed by ``InMemoryBigQueryEngine``."""

    def __init__(self, engine: InMemoryBigQueryEngine) -> None:
        self._sync = SimulatedSyncCoreDriver(engine)
        self.config = engine.config
        self.project_id = engine.project_id
        self.dataset_id = engine.dataset_id
        self.last_query_metadata = engine.last_query_metadata

    async def connect(self) -> "SimulatedAsyncCoreDriver":
        return self

    async def close(self) -> None:
        return None

    async def begin(self) -> None:
        return None

    async def commit(self) -> None:
        return None

    async def rollback(self) -> None:
        return None

    def cursor(self) -> SimulatedAsyncCursor:
        return SimulatedAsyncCursor(self)

    async def execute(
        self,
        sql: str,
        parameters: Mapping[str, Any] | Sequence[Any] | None = None,
        **kwargs: Any,
    ) -> int:
        return self._sync.execute(sql, parameters, **kwargs)

    async def execute_many(
        self,
        sql: str,
        parameter_sets: Sequence[Mapping[str, Any] | Sequence[Any]],
    ) -> int:
        return self._sync.execute_many(sql, parameter_sets)

    async def execute_script(
        self,
        sql: str,
        parameters: Mapping[str, Any] | Sequence[Any] | None = None,
    ) -> list[dict[str, Any]]:
        return self._sync.execute_script(sql, parameters)

    async def select(
        self,
        sql: str,
        parameters: Mapping[str, Any] | Sequence[Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
    ) -> list[Any]:
        return self._sync.select(sql, parameters, schema_type=schema_type)

    async def select_one(
        self,
        sql: str,
        parameters: Mapping[str, Any] | Sequence[Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
    ) -> Any:
        return self._sync.select_one(sql, parameters, schema_type=schema_type)

    async def select_one_or_none(
        self,
        sql: str,
        parameters: Mapping[str, Any] | Sequence[Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
    ) -> Any | None:
        return self._sync.select_one_or_none(sql, parameters, schema_type=schema_type)

    async def select_value(
        self,
        sql: str,
        parameters: Mapping[str, Any] | Sequence[Any] | None = None,
    ) -> Any:
        return self._sync.select_value(sql, parameters)

    async def dry_run(
        self,
        sql: str,
        parameters: Mapping[str, Any] | Sequence[Any] | None = None,
    ) -> BigQueryDryRunResult:
        return self._sync.dry_run(sql, parameters)

    async def select_to_arrow(
        self,
        sql: str,
        parameters: Mapping[str, Any] | Sequence[Any] | None = None,
        **kwargs: Any,
    ) -> ArrowCursor:
        return self._sync.select_to_arrow(sql, parameters, **kwargs)

    async def load_from_arrow(self, table_name: str, data: ArrowCursor | bytes | Any, **kwargs: Any) -> int:
        return self._sync.load_from_arrow(table_name, data, **kwargs)

    async def export_to_object_store(
        self,
        sql_or_table: str,
        destination_uri: str,
        **kwargs: Any,
    ) -> int:
        return self._sync.export_to_object_store(sql_or_table, destination_uri, **kwargs)

    async def load_from_object_store(
        self,
        table: str,
        source_uris: str | Sequence[str],
        **kwargs: Any,
    ) -> int:
        return self._sync.load_from_object_store(table, source_uris, **kwargs)
