"""Shared SQLSpec adapter unit-test doubles for relational, BigQuery, Postgres, Oracle, and Spanner suites."""

from __future__ import annotations

import base64
import json
import math
import re
from collections.abc import Mapping, Sequence
from typing import Any

from tests.unit.db.adapters.spanner._doubles import ClosableFakeSpannerClient, FakeSpannerClient
from vertebra.db import ArrowCursor, NotFoundError
from vertebra.db.adapters.bigquery import BigQueryConfig, BigQueryDryRunResult, ObjectTableConfig
from vertebra.extensions.sqlspec import ObjectStoreBackend

__all__ = (
    "ADKExecResult",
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


class ADKExecResult:
    """Minimal execute result exposing affected row count for in-memory ADK doubles."""

    __slots__ = ("rows_affected",)

    def __init__(self, rows_affected: int = 1) -> None:
        self.rows_affected = rows_affected


class StoreFakeSpannerClient(ClosableFakeSpannerClient):
    """FakeSpannerClient extended with Spanner JSON, ScaNN, FTS, and MERGE shims for SQLite."""

    def __init__(self) -> None:
        super().__init__()
        self.executed_queries: list[str] = []
        self._conn.create_function("PARSE_JSON", 1, lambda val: val)
        self._conn.create_function("APPROX_COSINE_DISTANCE", 2, self._cosine_distance)
        self._conn.create_function("COSINE_DISTANCE", 2, self._cosine_distance)
        self._conn.create_function("SEARCH", 2, self._fts_search)
        self._conn.create_function("SCORE", 2, self._fts_score)
        self._conn.create_function("FARM_FINGERPRINT", 1, lambda val: abs(hash(str(val))))

    @staticmethod
    def _fts_score(text: Any, query: Any) -> float:
        haystack = str(text or "").lower()
        tokens = [tok for tok in re.split(r"\s+", str(query or "").lower()) if tok]
        if not tokens:
            return 0.0
        return float(sum(haystack.count(tok) for tok in tokens))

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
    def _cosine_distance(lhs: Any, rhs: Any) -> float:
        vec_a = json.loads(lhs) if isinstance(lhs, str) else list(lhs or ())
        vec_b = json.loads(rhs) if isinstance(rhs, str) else list(rhs or ())
        if not vec_a or not vec_b or len(vec_a) != len(vec_b):
            return 1.0
        dot = sum(float(a) * float(b) for a, b in zip(vec_a, vec_b, strict=False))
        norm_a = math.sqrt(sum(float(a) * float(a) for a in vec_a))
        norm_b = math.sqrt(sum(float(b) * float(b) for b in vec_b))
        if norm_a == 0.0 or norm_b == 0.0:
            return 1.0
        return 1.0 - (dot / (norm_a * norm_b))

    @staticmethod
    def _fts_search(text: Any, query: Any) -> int:
        haystack = str(text or "").lower()
        tokens = [tok for tok in re.split(r"\s+", str(query or "").lower()) if tok]
        return 1 if tokens and all(tok in haystack for tok in tokens) else 0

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
        rewritten = re.sub(r"SEARCH\(\s*content_tokens\s*,", "SEARCH(content_text,", rewritten, flags=re.IGNORECASE)
        rewritten = re.sub(r"SCORE\(\s*content_tokens\s*,", "SCORE(content_text,", rewritten, flags=re.IGNORECASE)
        rewritten = re.sub(r"\bLIKE\s+@pattern\b", "LIKE @pattern ESCAPE '\\\\'", rewritten, flags=re.IGNORECASE)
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


def _like_pattern_to_regex(pattern: str) -> re.Pattern[str]:
    """Translate a backslash-escaped SQL LIKE pattern into a case-insensitive regex."""
    parts: list[str] = ["^"]
    idx = 0
    length = len(pattern)
    while idx < length:
        ch = pattern[idx]
        if ch == "\\" and idx + 1 < length:
            parts.append(re.escape(pattern[idx + 1]))
            idx += 2
        elif ch == "%":
            parts.append(".*")
            idx += 1
        elif ch == "_":
            parts.append(".")
            idx += 1
        else:
            parts.append(re.escape(ch))
            idx += 1
    parts.append("$")
    return re.compile("".join(parts), re.DOTALL | re.IGNORECASE)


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
        self.sessions: dict[str, dict[str, Any]] = {}
        self.events: list[dict[str, Any]] = []
        self.app_states: dict[str, str] = {}
        self.user_states: dict[tuple[str, str], str] = {}
        self.memories: list[dict[str, Any]] = []
        self.artifacts: list[dict[str, Any]] = []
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

        if "VERTEBRA_ADK_SESSIONS" in upper:
            if upper.startswith("INSERT "):
                sid = str(params["id"])
                self.sessions[sid] = dict(params)
                return 1
            if upper.startswith("UPDATE "):
                sid = str(params["id"])
                if sid in self.sessions:
                    if "state" in params:
                        self.sessions[sid]["state"] = params["state"]
                    self.sessions[sid]["update_time"] = params["update_time"]
                    return 1
                return 0
            if upper.startswith("DELETE "):
                sid = str(params.get("id", ""))
                self.sessions.pop(sid, None)
                return 1

        if "VERTEBRA_ADK_EVENTS" in upper:
            if upper.startswith("INSERT "):
                self.events.append(dict(params))
                return 1
            if upper.startswith("DELETE "):
                sid = str(params.get("id", params.get("session_id", "")))
                self.events = [e for e in self.events if e.get("session_id") != sid]
                return 1

        if "VERTEBRA_ADK_MEMORIES" in upper:
            if upper.startswith(("INSERT ", "MERGE ")):
                self.memories = [m for m in self.memories if m.get("id") != params.get("id")]
                self.memories.append(dict(params))
                return 1
            if upper.startswith("DELETE "):
                before_len = len(self.memories)
                if "SESSION_ID = @SESSION_ID" in upper:
                    mem_sid = params.get("session_id")
                    app = params.get("app_name")
                    uid = params.get("user_id")
                    self.memories = [
                        m
                        for m in self.memories
                        if not (
                            m.get("session_id") == mem_sid
                            and (app is None or m.get("app_name") == app)
                            and (uid is None or m.get("user_id") == uid)
                        )
                    ]
                elif "INSERTED_AT < @CUTOFF" in upper:
                    cutoff = str(params.get("cutoff", ""))
                    app = params.get("app_name")
                    scope = params.get("scope")
                    self.memories = [
                        m
                        for m in self.memories
                        if not (
                            str(m.get("inserted_at", "")) < cutoff
                            and (app is None or m.get("app_name") == app)
                            and (scope is None or m.get("scope") == scope)
                        )
                    ]
                return before_len - len(self.memories)

        if "ADK_APP_STATE" in upper and upper.startswith("MERGE "):
            app = str(params["app_name"])
            self.app_states[app] = str(params["state"])
            return 1

        if "ADK_USER_STATE" in upper and upper.startswith("MERGE "):
            app = str(params["app_name"])
            uid = str(params["user_id"])
            self.user_states[(app, uid)] = str(params["state"])
            return 1

        if "VERTEBRA_ADK_ARTIFACTS" in upper:
            if upper.startswith(("INSERT ", "MERGE ")):
                self.artifacts.append(dict(params))
                return 1
            if upper.startswith("DELETE "):
                art_sid = params.get("session_id")
                fname = str(params.get("filename", ""))
                self.artifacts = [
                    a
                    for a in self.artifacts
                    if not (
                        a.get("filename") == fname
                        and a.get("app_name") == params.get("app_name")
                        and a.get("user_id") == params.get("user_id")
                        and (art_sid is None or a.get("session_id") == art_sid)
                    )
                ]
                return 1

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

        if "VERTEBRA_ADK_SESSIONS" in upper:
            if "WHERE ID = @ID" in upper:
                sid = str(params.get("id", ""))
                found = self.sessions.get(sid)
                return [found] if found is not None else []
            uid = str(params.get("user_id", ""))
            app = params.get("app_name")
            return [
                s
                for s in self.sessions.values()
                if s.get("user_id") == uid and (app is None or s.get("app_name") == app)
            ]

        if "VERTEBRA_ADK_EVENTS" in upper:
            sid = str(params.get("session_id", ""))
            return [e for e in self.events if e.get("session_id") == sid]

        if "ADK_APP_STATE" in upper:
            app = str(params.get("app_name", ""))
            state_val = self.app_states.get(app)
            return [{"state": state_val}] if state_val is not None else []

        if "ADK_USER_STATE" in upper:
            app = str(params.get("app_name", ""))
            uid = str(params.get("user_id", ""))
            state_val = self.user_states.get((app, uid))
            return [{"state": state_val}] if state_val is not None else []

        if "VERTEBRA_ADK_MEMORIES" in upper:
            uid = str(params.get("user_id", ""))
            app = params.get("app_name")
            if "SCOPE = 'APP'" in upper and "OR SCOPE = 'APP'" not in upper:
                scoped = [m for m in self.memories if m.get("app_name") == app and m.get("scope") == "app"]
            elif "SCOPE = 'USER'" in upper:
                scoped = [
                    m
                    for m in self.memories
                    if m.get("app_name") == app and m.get("user_id") == uid and m.get("scope") == "user"
                ]
            else:
                scoped = [
                    m
                    for m in self.memories
                    if m.get("app_name") == app and (m.get("user_id") == uid or m.get("scope") == "app")
                ]
            top_k = int(params.get("top_k", len(scoped) or 20))
            if "VECTOR_SEARCH(" in upper:
                assert "DISTANCE_TYPE => 'COSINE'" in upper
                assert "ORDER BY DISTANCE ASC LIMIT @TOP_K" in upper
                q_emb = [float(x) for x in params.get("query_embedding", ())]

                def _cosine_dist(row: dict[str, Any]) -> float:
                    r_emb = row.get("embedding")
                    if not isinstance(r_emb, Sequence) or len(r_emb) != len(q_emb) or not q_emb:
                        return 2.0
                    dot = sum(float(a) * float(b) for a, b in zip(q_emb, r_emb, strict=True))
                    na = math.sqrt(sum(float(a) * float(a) for a in q_emb))
                    nb = math.sqrt(sum(float(b) * float(b) for b in r_emb))
                    if na == 0.0 or nb == 0.0:
                        return 2.0
                    return 1.0 - (dot / (na * nb))

                ranked: list[dict[str, Any]] = []
                for item in scoped:
                    copy_row = dict(item)
                    copy_row["distance"] = _cosine_dist(item)
                    ranked.append(copy_row)
                ranked.sort(key=lambda r: float(r["distance"]))
                return ranked[:top_k]
            if "SEARCH(CONTENT_TEXT, @QUERY)" in upper:
                assert "ORDER BY TIMESTAMP DESC LIMIT @TOP_K" in upper
                terms = [t for t in str(params.get("query", "")).lower().split() if t]
                matched_fts = [
                    dict(item)
                    for item in scoped
                    if all(term in str(item.get("content_text") or "").lower() for term in terms)
                ]
                matched_fts.sort(key=lambda r: str(r.get("timestamp") or ""), reverse=True)
                return matched_fts[:top_k]
            assert "LIKE LOWER(@PATTERN)" in upper
            assert "ORDER BY TIMESTAMP DESC LIMIT @TOP_K" in upper
            regex = _like_pattern_to_regex(str(params.get("pattern", "%")))
            matched_like = [dict(item) for item in scoped if regex.match(str(item.get("content_text") or ""))]
            matched_like.sort(key=lambda r: str(r.get("timestamp") or ""), reverse=True)
            return matched_like[:top_k]

        if "VERTEBRA_ADK_ARTIFACTS" in upper:
            if "MAX(VERSION)" in upper or "COALESCE(MAX(" in upper:
                fname = params.get("filename")
                matched_vers = [
                    int(a.get("version", 0))
                    for a in self.artifacts
                    if a.get("app_name") == params.get("app_name")
                    and a.get("user_id") == params.get("user_id")
                    and a.get("filename") == fname
                ]
                return [{"next_version": (max(matched_vers) + 1) if matched_vers else 1}]
            art_sid = params.get("session_id")
            fname = params.get("filename")
            ver = params.get("version")
            matched = [
                a
                for a in self.artifacts
                if a.get("app_name") == params.get("app_name")
                and a.get("user_id") == params.get("user_id")
                and (art_sid is None or a.get("session_id") == art_sid)
                and (fname is None or a.get("filename") == fname)
                and (ver is None or a.get("version") == ver)
            ]
            matched.sort(key=lambda r: int(r.get("version", 1)), reverse=True)
            return matched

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

    def __init__(self, driver: SimulatedSyncCoreDriver) -> None:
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

    def __init__(self, driver: SimulatedAsyncCoreDriver) -> None:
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

    def connect(self) -> SimulatedSyncCoreDriver:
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

    async def connect(self) -> SimulatedAsyncCoreDriver:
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
