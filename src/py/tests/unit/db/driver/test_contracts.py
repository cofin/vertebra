"""Unit tests for unified SQL database driver contracts, transaction rollbacks, and optional dependencies."""

import asyncio
import datetime
import decimal
import importlib
import re
import sqlite3
import sys
import threading
import uuid
from collections.abc import Mapping, Sequence
from typing import Any, Literal, cast

import msgspec
import pytest

from tests.unit.db.adapters.postgres._doubles.ports import (
    FakeAsyncPostgresPool,
    FakePostgresCluster,
    FakeSyncPostgresPool,
)
from vertebra._vertebra import ProgrammingError
from vertebra.db import (
    ArrowCursor,
    DatabaseError,
    DatabaseRegistry,
    IntegrityError,
    NotFoundError,
    NotSupportedError,
    OperationalError,
)
from vertebra.db.adapters.bigquery import AsyncBigQueryDriver, BigQueryConfig, SyncBigQueryDriver
from vertebra.db.adapters.duckdb import (
    AsyncDuckDBDriver,
    DuckDBConfig,
    DuckDBSecretConfig,
    SyncDuckDBDriver,
)
from vertebra.db.adapters.mssql import AsyncMSSQLDriver, MSSQLConfig, SyncMSSQLDriver
from vertebra.db.adapters.mysql import AsyncMySQLDriver, MySQLConfig, SyncMySQLDriver
from vertebra.db.adapters.mysql._native import MySQLWireTestServer
from vertebra.db.adapters.oracle import (
    AsyncOracleDriver,
    OracleConfig,
    OracleDriverFeatures,
    OracleTopologyConfig,
    SyncOracleDriver,
)
from vertebra.db.adapters.postgres import AsyncPostgreSQLDriver, PostgreSQLConfig, SyncPostgreSQLDriver
from vertebra.db.adapters.spanner import (
    AsyncSpannerDriver,
    AsyncSpannerTransaction,
    Mutation,
    SpannerConfig,
    SyncSpannerDriver,
    SyncSpannerTransaction,
)
from vertebra.db.adapters.spanner.change_stream import AsyncSpannerChangeStreamSource, SyncSpannerChangeStreamSource
from vertebra.db.adapters.sqlite import AsyncSQLiteDriver, SQLiteConfig, SyncSQLiteDriver
from vertebra.db.dbapi import (
    AsyncDBAPIConnection,
    InterfaceError,
    SyncDBAPIConnection,
)
from vertebra.db.driver import (
    DATABRICKS_DIALECT_TAG,
    DB2_DIALECT_TAG,
    MONGODB_DIALECT_TAG,
    SYBASE_DIALECT_TAG,
    AsyncDatabaseDriver,
    BaseDatabaseConfig,
    SyncDatabaseDriver,
)
from vertebra.db.driver._common import (
    SPANGRES_DIALECT_TAG,
)
from vertebra.db.driver.capabilities import AsyncChangeSource, SyncChangeSource
from vertebra.db.registry import REGISTERED_CONFIG_TYPES
from vertebra.extensions.sqlalchemy import dialects
from vertebra.extensions.sqlalchemy.async_adapter import AsyncSQLAlchemyDBAPI, SQLAlchemyAsyncConnection
from vertebra.extensions.sqlspec.adapters import (
    MSSQLSyncConfig,
    OracleSyncConfig,
    PostgresSyncConfig,
)
from vertebra.typing import (
    ImproperConfigurationError,
    MissingDependencyError,
    reset_dependency_cache,
)
from vertebra.utils.concurrency import SyncPool, TaskGroup
from vertebra.utils.serializers import (
    decode_json,
    encode_json,
)

_DUCKDB_SKIP_REASON = "vertebra.db.adapters.duckdb._native native extension is not built"


_SQL_CONTRACT_ENGINES: tuple[str, ...] = (
    "sqlite",
    "duckdb",
    "postgres",
    "mysql",
    "bigquery",
    "spanner",
)


class _ContractBigQueryClient:
    """In-memory SQLite-backed BigQuery client double supporting sync and async wire calls."""

    __slots__ = ("_async_mode", "_conn", "_in_tx")

    def __init__(self, conn: sqlite3.Connection, *, async_mode: bool = False) -> None:
        self._conn = conn
        self._async_mode = async_mode
        self._in_tx = False

    @staticmethod
    def _strip_leading_trace_comment(sql: str) -> str:
        stripped = sql.lstrip()
        while stripped.startswith("/*"):
            end_idx = stripped.find("*/")
            if end_idx == -1:
                break
            stripped = stripped[end_idx + 2 :].lstrip()
        return stripped

    def _decode_bq_params(self, sql: str, params_json: str | None) -> tuple[str, Any]:
        clean_sql = self._strip_leading_trace_comment(sql)
        if not params_json:
            return clean_sql, ()
        parsed = decode_json(params_json)
        if not isinstance(parsed, list):
            return clean_sql, ()
        named_values: dict[str, Any] = {}
        positional_values: list[Any] = []
        for entry in parsed:
            if "value" in entry:
                raw_val = entry.get("value")
                param_type = entry.get("type", "STRING")
            else:
                raw_val = entry.get("parameterValue", {}).get("value")
                param_type = entry.get("parameterType", {}).get("type", "STRING")
            val: Any = int(raw_val) if (param_type == "INT64" and raw_val is not None) else raw_val
            name = entry.get("name")
            if name:
                named_values[str(name)] = val
            else:
                positional_values.append(val)
        if named_values:
            rewritten = re.sub(r"@([A-Za-z_][A-Za-z0-9_]*)", r":\1", clean_sql)
            return rewritten, named_values
        return clean_sql, tuple(positional_values)

    def _query_sync(
        self,
        sql: str,
        params_json: str | None = None,
        session_id: str | None = None,
        create_session: bool = False,
        *_extra: Any,
    ) -> dict[str, Any]:
        adapted, bound = self._decode_bq_params(sql, params_json)
        upper = adapted.strip().upper()
        if self._in_tx and upper.startswith("CREATE TABLE"):
            raise RuntimeError("BigQuery does not support permanent DDL in transactions")
        sid = session_id or ("bq-contract-sess" if create_session else None)
        if upper.startswith("BEGIN"):
            if not self._conn.in_transaction:
                self._conn.execute("BEGIN")
            self._in_tx = True
            return {"columns": [], "rows": [], "total_rows": 0, "session_id": sid}
        if upper.startswith("COMMIT"):
            self._conn.commit()
            self._in_tx = False
            return {"columns": [], "rows": [], "total_rows": 0, "session_id": sid}
        if upper.startswith("ROLLBACK"):
            self._conn.rollback()
            self._in_tx = False
            return {"columns": [], "rows": [], "total_rows": 0, "session_id": sid}
        cur = self._conn.execute(adapted, bound)
        if cur.description:
            cols = [str(d[0]) for d in cur.description]
            rows = [list(r) for r in cur.fetchall()]
            return {
                "columns": cols,
                "rows": rows,
                "total_rows": len(rows),
                "session_id": sid,
            }
        affected = max(0, int(cur.rowcount or 0))
        if not self._in_tx:
            self._conn.commit()
        return {
            "columns": [],
            "rows": [],
            "total_rows": 0,
            "num_dml_affected_rows": affected,
            "session_id": sid,
        }

    def query(self, sql: str, *args: Any) -> Any:
        result = self._query_sync(sql, *args)
        if self._async_mode:

            async def _coro() -> dict[str, Any]:
                return result

            return _coro()
        return result

    def cursor(
        self,
        *,
        session_id: str | None = None,
        param_encoder: Any = None,
        lazy_begin: bool = False,
        **_kwargs: Any,
    ) -> "_ContractBigQueryCursor":
        if lazy_begin:
            msg = "BigQuery cursors do not support lazy_begin"
            raise NotSupportedError(msg)
        return _ContractBigQueryCursor(
            self,
            session_id=session_id,
            param_encoder=param_encoder,
            async_mode=self._async_mode,
        )

    def close(self) -> Any:
        self._conn.close()
        if self._async_mode:

            async def _coro() -> None:
                return None

            return _coro()
        return None


class _ContractBigQueryCursor:
    """In-memory cursor double for `_ContractBigQueryClient`."""

    __slots__ = (
        "_async_mode",
        "_client",
        "_param_encoder",
        "_pos",
        "_rows",
        "_session_id",
        "arraysize",
        "description",
        "query_metadata",
        "rowcount",
    )

    def __init__(
        self,
        client: _ContractBigQueryClient,
        *,
        session_id: str | None = None,
        param_encoder: Any = None,
        async_mode: bool = False,
    ) -> None:
        self._client = client
        self._session_id = session_id
        self._param_encoder = param_encoder
        self._async_mode = async_mode
        self._rows: list[tuple[Any, ...]] = []
        self._pos = 0
        self.arraysize = 1
        self.description: tuple[tuple[Any, ...], ...] | None = None
        self.query_metadata: dict[str, Any] = {}
        self.rowcount = -1

    def _wrap(self, value: Any) -> Any:
        if self._async_mode:

            async def _coro() -> Any:
                return value

            return _coro()
        return value

    def _run_one(self, sql: str, params: Any = None) -> int:
        exec_sql = sql
        params_json: str | None = None
        if params:
            if callable(self._param_encoder):
                encoded = self._param_encoder(sql, params)
                if isinstance(encoded, tuple):
                    exec_sql, params_json = encoded[0], encoded[1]
                else:
                    params_json = encoded if isinstance(encoded, str) else encode_json(encoded)
            elif isinstance(params, str):
                params_json = params
        result = self._client._query_sync(exec_sql, params_json, self._session_id)
        self.query_metadata = dict(result)
        cols = result.get("columns") or []
        if cols:
            self.description = tuple((str(c), None, None, None, None, None, None) for c in cols)
            self._rows = [tuple(r) for r in result.get("rows", ())]
            self._pos = 0
            self.rowcount = len(self._rows)
            return self.rowcount
        self.description = None
        self._rows = []
        self._pos = 0
        affected = int(result.get("num_dml_affected_rows", 0))
        self.rowcount = affected
        return affected

    def execute(self, sql: str, params: Any = None) -> Any:
        self._run_one(sql, params)
        return self._wrap(None)

    def executemany(self, sql: str, seq_of_params: Sequence[Any]) -> Any:
        total = 0
        for params in seq_of_params:
            total += max(0, self._run_one(sql, params))
        self.description = None
        self._rows = []
        self._pos = 0
        self.rowcount = total
        return self._wrap(None)

    def fetchone(self) -> Any:
        if self._pos >= len(self._rows):
            return self._wrap(None)
        row = self._rows[self._pos]
        self._pos += 1
        return self._wrap(row)

    def fetchmany(self, size: int | None = None) -> Any:
        limit = self.arraysize if size is None else size
        batch = self._rows[self._pos : self._pos + limit]
        self._pos += len(batch)
        return self._wrap(batch)

    def fetchall(self) -> Any:
        batch = self._rows[self._pos :]
        self._pos = len(self._rows)
        return self._wrap(batch)

    def close(self) -> Any:
        self._rows = []
        self._pos = 0
        return self._wrap(None)


class _ContractSpannerRwTx:
    """In-memory SQLite-backed read-write transaction handle for `_ContractSpannerClient`."""

    __slots__ = ("_async_mode", "_client", "_closed", "_tx_id")

    def __init__(self, client: "_ContractSpannerClient", tx_id: bytes, *, async_mode: bool = False) -> None:
        self._client = client
        self._tx_id = tx_id
        self._async_mode = async_mode
        self._closed = False
        if not self._client._conn.in_transaction:
            self._client._conn.execute("BEGIN")

    @property
    def transaction_id(self) -> bytes:
        return self._tx_id

    @property
    def closed(self) -> bool:
        return self._closed

    def query(self, sql: str, params_json: str | None = None, request_tag: str | None = None) -> Any:
        _ = request_tag
        return self._client.query(sql, params_json)

    def execute_dml(self, sql: str, params_json: str | None = None, request_tag: str | None = None) -> Any:
        _ = request_tag
        adapted, bound = self._client._adapt_sql(sql, params_json)
        cur = self._client._conn.execute(adapted, bound)
        return self._client._wrap(max(0, int(cur.rowcount or 0)))

    def execute_batch_dml(self, statements_json: str, request_tag: str | None = None) -> Any:
        _ = request_tag
        decoded = decode_json(statements_json) if statements_json else []
        counts: list[int] = []
        for entry in decoded:
            stmt_sql = str(entry.get("sql", ""))
            stmt_params = entry.get("params")
            params_str = encode_json({"values": stmt_params}) if isinstance(stmt_params, dict) else None
            adapted, bound = self._client._adapt_sql(stmt_sql, params_str)
            cur = self._client._conn.execute(adapted, bound)
            counts.append(max(0, int(cur.rowcount or 0)))
        return self._client._wrap(counts)

    def commit(self, mutations_json: str | None = None) -> Any:
        count = self._client._apply_mutations_in_tx(mutations_json) if mutations_json else 0
        self._client._conn.commit()
        self._closed = True
        return self._client._wrap({"commit_timestamp_micros": 1_700_000_000_000_000, "mutation_count": count})

    def rollback(self) -> Any:
        if not self._closed:
            self._client._conn.rollback()
            self._closed = True
        return self._client._wrap(None)

    def cursor(
        self,
        *,
        param_encoder: Any = None,
        lazy_begin: bool = False,
        **_kwargs: Any,
    ) -> "_ContractSpannerCursor":
        if lazy_begin:
            msg = "Spanner cursors do not support lazy_begin"
            raise NotSupportedError(msg)
        return _ContractSpannerCursor(
            self._client,
            in_tx=True,
            param_encoder=param_encoder,
            async_mode=self._async_mode,
        )


class _ContractSpannerClient:
    """In-memory SQLite-backed Spanner client double supporting sync and async wire calls."""

    __slots__ = ("_async_mode", "_conn", "_tx_seq")

    def __init__(self, conn: sqlite3.Connection, *, async_mode: bool = False) -> None:
        self._conn = conn
        self._async_mode = async_mode
        self._tx_seq = 0

    def begin_read_write_transaction(
        self,
        transaction_tag: str | None = None,
        previous_transaction_id: bytes | None = None,
        exclude_txn_from_change_streams: bool = False,
        max_commit_delay_ms: int | None = None,
    ) -> Any:
        _ = (transaction_tag, previous_transaction_id, exclude_txn_from_change_streams, max_commit_delay_ms)
        self._tx_seq += 1
        handle = _ContractSpannerRwTx(self, f"contract-tx-{self._tx_seq}".encode(), async_mode=self._async_mode)
        return self._wrap(handle)

    @staticmethod
    def _adapt_sql(sql: str, params_json: str | None) -> tuple[str, Any]:
        stripped = _ContractBigQueryClient._strip_leading_trace_comment(sql)
        if not params_json:
            return stripped, ()
        decoded = decode_json(params_json)
        if isinstance(decoded, dict):
            values = decoded.get("values", decoded)
            if isinstance(values, dict):
                rewritten = re.sub(r"@([A-Za-z_][A-Za-z0-9_]*)", r":\1", stripped)
                coerced = {k: (int(v) if isinstance(v, str) and v.isdigit() else v) for k, v in values.items()}
                return rewritten, coerced
        return stripped, ()

    def _wrap(self, value: Any) -> Any:
        if self._async_mode:

            async def _coro() -> Any:
                return value

            return _coro()
        return value

    def query(self, sql: str, params_json: str | None = None, *_extra: Any) -> Any:
        adapted, bound = self._adapt_sql(sql, params_json)
        cur = self._conn.execute(adapted, bound)
        cols = [str(d[0]) for d in (cur.description or ())]
        rows = [list(r) for r in cur.fetchall()]
        return self._wrap({"columns": cols, "rows": rows, "read_timestamp_micros": 1_700_000_000_000_000})

    def execute_dml(self, sql: str, params_json: str | None = None, *_extra: Any) -> Any:
        adapted, bound = self._adapt_sql(sql, params_json)
        cur = self._conn.execute(adapted, bound)
        self._conn.commit()
        return self._wrap(max(0, int(cur.rowcount or 0)))

    def execute_batch_dml(self, batch_json: str, *_extra: Any) -> Any:
        decoded = decode_json(batch_json) if batch_json else []
        counts: list[int] = []
        for entry in decoded:
            stmt_sql = str(entry.get("sql", ""))
            stmt_params = entry.get("params")
            params_str = encode_json({"values": stmt_params}) if isinstance(stmt_params, dict) else None
            adapted, bound = self._adapt_sql(stmt_sql, params_str)
            cur = self._conn.execute(adapted, bound)
            counts.append(max(0, int(cur.rowcount or 0)))
        self._conn.commit()
        return self._wrap(counts)

    def _apply_mutations_in_tx(self, mutations_json: str | None) -> int:
        decoded = decode_json(mutations_json) if mutations_json else []
        count = 0
        for item in decoded:
            table = str(item.get("table", ""))
            cols = [str(c) for c in item.get("columns", ())]
            vals = item.get("values", ())
            placeholders = ", ".join("?" for _ in cols)
            col_list = ", ".join(cols)
            for row in vals:
                self._conn.execute(f"INSERT OR REPLACE INTO {table} ({col_list}) VALUES ({placeholders})", list(row))
                count += 1
        return count

    def apply_mutations(self, mutations_json: str, *_extra: Any) -> Any:
        count = self._apply_mutations_in_tx(mutations_json)
        self._conn.commit()
        return self._wrap({"commit_timestamp_micros": 1_700_000_000_000_000, "mutation_count": count})

    def close(self) -> Any:
        self._conn.close()
        return self._wrap(None)

    def update_ddl(self, statements: Sequence[str]) -> Any:
        for stmt in statements:
            self._conn.execute(stmt)
        self._conn.commit()
        return self._wrap("op-ddl-1")

    def read_arrow(self, *_args: Any) -> Any:
        msg = "UNIMPLEMENTED: fallback to query"
        raise RuntimeError(msg)

    def cursor(
        self,
        *,
        param_encoder: Any = None,
        lazy_begin: bool = False,
        **_kwargs: Any,
    ) -> "_ContractSpannerCursor":
        if lazy_begin:
            msg = "Spanner cursors do not support lazy_begin"
            raise NotSupportedError(msg)
        return _ContractSpannerCursor(
            self,
            in_tx=False,
            param_encoder=param_encoder,
            async_mode=self._async_mode,
        )


class _ContractSpannerCursor:
    """In-memory cursor double for `_ContractSpannerClient` and `_ContractSpannerRwTx`."""

    __slots__ = (
        "_async_mode",
        "_client",
        "_in_tx",
        "_param_encoder",
        "_pos",
        "_rows",
        "arraysize",
        "description",
        "rowcount",
    )

    def __init__(
        self,
        client: _ContractSpannerClient,
        *,
        in_tx: bool = False,
        param_encoder: Any = None,
        async_mode: bool = False,
    ) -> None:
        self._client = client
        self._in_tx = in_tx
        self._param_encoder = param_encoder
        self._async_mode = async_mode
        self._rows: list[tuple[Any, ...]] = []
        self._pos = 0
        self.arraysize = 1
        self.description: tuple[tuple[Any, ...], ...] | None = None
        self.rowcount = -1

    def _run_one(self, sql: str, params: Any = None) -> int:
        params_json: str | None = None
        if params:
            if callable(self._param_encoder):
                encoded = self._param_encoder(params)
                params_json = encoded if isinstance(encoded, str) else encode_json(encoded)
            elif isinstance(params, str):
                params_json = params
        adapted, bound = self._client._adapt_sql(sql, params_json)
        cur = self._client._conn.execute(adapted, bound)
        if cur.description:
            self.description = tuple((str(d[0]), None, None, None, None, None, None) for d in cur.description)
            self._rows = [tuple(r) for r in cur.fetchall()]
            self._pos = 0
            self.rowcount = len(self._rows)
            return self.rowcount
        affected = max(0, int(cur.rowcount or 0))
        if not self._in_tx:
            self._client._conn.commit()
        self.description = None
        self._rows = []
        self._pos = 0
        self.rowcount = affected
        return affected

    def execute(self, sql: str, params: Any = None) -> Any:
        self._run_one(sql, params)
        return self._client._wrap(None)

    def executemany(self, sql: str, seq_of_params: Sequence[Any]) -> Any:
        total = 0
        for params in seq_of_params:
            total += max(0, self._run_one(sql, params))
        self.description = None
        self._rows = []
        self._pos = 0
        self.rowcount = total
        return self._client._wrap(None)

    def fetchone(self) -> Any:
        if self._pos >= len(self._rows):
            return self._client._wrap(None)
        row = self._rows[self._pos]
        self._pos += 1
        return self._client._wrap(row)

    def fetchmany(self, size: int | None = None) -> Any:
        limit = self.arraysize if size is None else size
        batch = self._rows[self._pos : self._pos + limit]
        self._pos += len(batch)
        return self._client._wrap(batch)

    def fetchall(self) -> Any:
        batch = self._rows[self._pos :]
        self._pos = len(self._rows)
        return self._client._wrap(batch)

    def close(self) -> Any:
        self._rows = []
        self._pos = 0
        return self._client._wrap(None)


class _ContractMSSQLClient:
    """In-memory SQLite-backed MSSQL client double supporting sync and async wire calls."""

    __slots__ = ("_async_mode", "_conn", "_in_tx")

    def __init__(self, conn: sqlite3.Connection, *, async_mode: bool = False) -> None:
        self._conn = conn
        self._async_mode = async_mode
        self._in_tx = False

    @staticmethod
    def _adapt_sql(sql: str, parameters: Any) -> tuple[str, tuple[Any, ...]]:
        if not parameters:
            return re.sub(r"@P\d+", "?", sql), ()
        if isinstance(parameters, Mapping):
            ordered: list[Any] = []

            def _rep(match: re.Match[str]) -> str:
                key = match.group(1)
                ordered.append(parameters.get(key, parameters.get(f"@{key}")))
                return "?"

            return re.sub(r"@([A-Za-z_][A-Za-z0-9_]*)", _rep, sql), tuple(ordered)
        return re.sub(r"@P\d+", "?", sql), tuple(parameters)

    def _wrap(self, value: Any) -> Any:
        if self._async_mode:

            async def _coro() -> Any:
                return value

            return _coro()
        return value

    def begin(self) -> Any:
        if not self._conn.in_transaction:
            self._conn.execute("BEGIN")
        self._in_tx = True
        return self._wrap(None)

    def commit(self) -> Any:
        self._conn.commit()
        self._in_tx = False
        return self._wrap(None)

    def rollback(self) -> Any:
        self._conn.rollback()
        self._in_tx = False
        return self._wrap(None)

    def cancel(self) -> Any:
        return self._wrap(False)

    def close(self) -> Any:
        self._in_tx = False
        self._conn.close()
        return self._wrap(None)

    def execute(self, sql: str, parameters: Any = None) -> Any:
        adapted, bound = self._adapt_sql(sql, parameters)
        cur = self._conn.execute(adapted, bound)
        if not self._in_tx:
            self._conn.commit()
        return self._wrap(max(0, int(cur.rowcount or 0)))

    def query(self, sql: str, parameters: Any = None) -> Any:
        adapted, bound = self._adapt_sql(sql, parameters)
        cur = self._conn.execute(adapted, bound)
        cols = [str(d[0]) for d in (cur.description or ())]
        rows = [tuple(r) for r in cur.fetchall()] if cur.description is not None else []
        if cur.description is None and not self._in_tx:
            self._conn.commit()
        return self._wrap({"columns": cols, "rows": rows, "affected_rows": max(0, int(cur.rowcount or 0))})

    def fetch_all(self, sql: str, parameters: Any = None) -> Any:
        adapted, bound = self._adapt_sql(sql, parameters)
        cur = self._conn.execute(adapted, bound)
        cols = [str(d[0]) for d in (cur.description or ())]
        rows = [dict(zip(cols, r, strict=False)) for r in cur.fetchall()]
        return self._wrap(rows)

    def fetch_one(self, sql: str, parameters: Any = None) -> Any:
        adapted, bound = self._adapt_sql(sql, parameters)
        cur = self._conn.execute(adapted, bound)
        cols = [str(d[0]) for d in (cur.description or ())]
        fetched = cur.fetchall()
        if not fetched:
            if self._async_mode:

                async def _raise_not_found() -> Any:
                    msg = "Query returned no rows"
                    raise NotFoundError(msg)

                return _raise_not_found()
            msg = "Query returned no rows"
            raise NotFoundError(msg)
        return self._wrap(dict(zip(cols, fetched[0], strict=False)))

    def fetch_optional(self, sql: str, parameters: Any = None) -> Any:
        adapted, bound = self._adapt_sql(sql, parameters)
        cur = self._conn.execute(adapted, bound)
        cols = [str(d[0]) for d in (cur.description or ())]
        fetched = cur.fetchall()
        if not fetched:
            return self._wrap(None)
        return self._wrap(dict(zip(cols, fetched[0], strict=False)))

    def select_value(self, sql: str, parameters: Any = None) -> Any:
        adapted, bound = self._adapt_sql(sql, parameters)
        cur = self._conn.execute(adapted, bound)
        fetched = cur.fetchall()
        if not fetched:
            if self._async_mode:

                async def _raise_not_found() -> Any:
                    msg = "Query returned no rows"
                    raise NotFoundError(msg)

                return _raise_not_found()
            msg = "Query returned no rows"
            raise NotFoundError(msg)
        return self._wrap(fetched[0][0] if fetched[0] else None)

    def select_to_arrow(self, sql: str, parameters: Any = None) -> Any:
        adapted, bound = self._adapt_sql(sql, parameters)
        cur = self._conn.execute(adapted, bound)
        cols = [str(d[0]) for d in (cur.description or ())]
        rows = [tuple(r) for r in cur.fetchall()]
        return self._wrap(ArrowCursor.from_rows(rows, cols, threshold_rows=512))

    def stream_arrow_batches(self, sql: str, parameters: Any = None, batch_size: int = 1024) -> Any:
        adapted, bound = self._adapt_sql(sql, parameters)
        cur = self._conn.execute(adapted, bound)
        cols = [str(d[0]) for d in (cur.description or ())]
        rows = [tuple(r) for r in cur.fetchall()]
        chunk = max(1, int(batch_size))
        batches = [
            ArrowCursor.from_rows(rows[idx : idx + chunk], cols, threshold_rows=512)
            for idx in range(0, len(rows), chunk)
        ]
        return self._wrap(batches)


@pytest.mark.parametrize("engine", ["bigquery", "spanner", "spangres"])
async def test_cloud_dbapi_preserves_statement_autocommit(engine: str) -> None:
    """Cloud DBAPI statements retain DDL support, immediate counts, and read-your-writes."""
    raw_sync = sqlite3.connect(":memory:")
    raw_async = sqlite3.connect(":memory:")
    if engine == "bigquery":
        config = BigQueryConfig(project_id="test-proj", dataset_id="test_ds")
        sync_driver: Any = SyncBigQueryDriver(
            config, client=cast("Any", _ContractBigQueryClient(raw_sync)), broker=None
        )
        async_driver: Any = AsyncBigQueryDriver(
            config, client=cast("Any", _ContractBigQueryClient(raw_async, async_mode=True)), broker=None
        )
        url = "bigquery://test-proj/test_ds"
        dialect_name = "BigQuery"
    else:
        spanner_config = SpannerConfig(
            project_id="test-proj",
            instance_id="test-inst",
            database_id="test-db",
            dialect="spangres" if engine == "spangres" else "googlesql",
            use_shm_cache=False,
        )
        sync_driver = SyncSpannerDriver(
            spanner_config, client=cast("Any", _ContractSpannerClient(raw_sync)), broker=None
        )
        async_driver = AsyncSpannerDriver(
            spanner_config, client=cast("Any", _ContractSpannerClient(raw_async, async_mode=True)), broker=None
        )
        url = f"{engine}://projects/test-proj/instances/test-inst/databases/test-db"
        dialect_name = "Spangres" if engine == "spangres" else "Spanner"
    sync_conn = SyncDBAPIConnection(url, driver=sync_driver, broker=None, share_pool=False)
    async_conn = AsyncDBAPIConnection(url, driver=async_driver, broker=None, share_pool=False)
    try:
        assert sync_conn.autocommit is async_conn.autocommit is False
        sync_conn.autocommit = True
        async_conn.autocommit = True
        adapted = SQLAlchemyAsyncConnection(AsyncSQLAlchemyDBAPI(dialect=engine), cast("Any", async_conn))
        sync_dialect = getattr(dialects, f"Sync{dialect_name}Dialect")()
        async_dialect = getattr(dialects, f"Async{dialect_name}Dialect")()
        assert sync_dialect.get_driver_connection(sync_conn) is sync_conn
        assert async_dialect.get_driver_connection(adapted) is async_conn
        assert adapted.autocommit is True
        sync_cursor = sync_conn.cursor()
        async_cursor = async_conn.cursor()
        sync_cursor.execute("CREATE TABLE cloud_items (id INTEGER PRIMARY KEY)")
        await async_cursor.execute("CREATE TABLE cloud_items (id INTEGER PRIMARY KEY)")
        sync_cursor.execute("INSERT INTO cloud_items VALUES (@id)", {"id": 1})
        await async_cursor.execute("INSERT INTO cloud_items VALUES (@id)", {"id": 1})
        assert sync_cursor.rowcount == async_cursor.rowcount == 1
        sync_cursor.executemany("INSERT INTO cloud_items VALUES (@id)", [{"id": 2}, {"id": 3}])
        await async_cursor.executemany("INSERT INTO cloud_items VALUES (@id)", [{"id": 2}, {"id": 3}])
        assert sync_cursor.rowcount == async_cursor.rowcount == 2
        sync_cursor.execute("SELECT id FROM cloud_items ORDER BY id")
        await async_cursor.execute("SELECT id FROM cloud_items ORDER BY id")
        assert sync_cursor.fetchall() == await async_cursor.fetchall() == [(1,), (2,), (3,)]
        sync_conn.rollback()
        await async_conn.rollback()
        assert sync_driver.select_value("SELECT COUNT(*) FROM cloud_items") == 3
        assert await async_driver.select_value("SELECT COUNT(*) FROM cloud_items") == 3
        assert sync_conn.autocommit is async_conn.autocommit is True
        sync_conn.autocommit = False
        async_conn.autocommit = False
        assert sync_conn.autocommit is async_conn.autocommit is False
    finally:
        sync_conn.close()
        await async_conn.close()
        raw_sync.close()
        raw_async.close()


_ACTIVE_MYSQL_CONTRACT_SERVERS: list[MySQLWireTestServer] = []


def _make_contract_driver_pair(engine: str) -> tuple[Any, Any, str, Any, str, Any]:
    """Create a seeded `(sync_driver, async_driver, insert_sql, insert_fn, by_id_sql, by_id_fn)` tuple."""
    ddl = "CREATE TABLE contract_items (id INTEGER PRIMARY KEY, name TEXT, note TEXT)"
    if engine == "sqlite":
        sync_drv = SyncSQLiteDriver(SQLiteConfig(database=":memory:"))
        async_drv = AsyncSQLiteDriver(SQLiteConfig(database=":memory:"))
        sync_drv.execute(ddl)
        sync_drv.execute("INSERT INTO contract_items (id, name, note) VALUES (?, ?, ?)", (1, "seed", None))
        async_drv._sync.execute(ddl)
        async_drv._sync.execute("INSERT INTO contract_items (id, name, note) VALUES (?, ?, ?)", (1, "seed", None))
        return (
            sync_drv,
            async_drv,
            "INSERT INTO contract_items (id, name, note) VALUES (?, ?, ?)",
            lambda row_id, name: (row_id, name, None),
            "SELECT id, name FROM contract_items WHERE id = ?",
            lambda row_id: (row_id,),
        )
    if engine == "duckdb":
        pytest.importorskip("vertebra.db.adapters.duckdb._native", reason=_DUCKDB_SKIP_REASON)
        sync_dd = SyncDuckDBDriver(DuckDBConfig(database=":memory:"))
        async_dd = AsyncDuckDBDriver(DuckDBConfig(database=":memory:"))
        sync_dd.execute(ddl)
        sync_dd.execute("INSERT INTO contract_items (id, name, note) VALUES (?, ?, ?)", [1, "seed", None])
        assert async_dd._client is not None
        sync_for_async = async_dd._client.to_sync()
        sync_for_async.execute(ddl)
        sync_for_async.execute("INSERT INTO contract_items (id, name, note) VALUES (?, ?, ?)", [1, "seed", None])
        return (
            sync_dd,
            async_dd,
            "INSERT INTO contract_items (id, name, note) VALUES (?, ?, ?)",
            lambda row_id, name: [row_id, name, None],
            "SELECT id, name FROM contract_items WHERE id = ?",
            lambda row_id: [row_id],
        )
    if engine == "mssql":
        sync_ms_conn = sqlite3.connect(":memory:", check_same_thread=False)
        sync_ms_conn.execute(ddl)
        sync_ms_conn.execute("INSERT INTO contract_items (id, name, note) VALUES (1, 'seed', NULL)")
        sync_ms_conn.commit()
        async_ms_conn = sqlite3.connect(":memory:", check_same_thread=False)
        async_ms_conn.execute(ddl)
        async_ms_conn.execute("INSERT INTO contract_items (id, name, note) VALUES (1, 'seed', NULL)")
        async_ms_conn.commit()
        ms_cfg = MSSQLConfig(dsn="mssql://127.0.0.1:1433/master")
        sync_ms = SyncMSSQLDriver(ms_cfg, client=cast("Any", _ContractMSSQLClient(sync_ms_conn, async_mode=False)))
        async_ms = AsyncMSSQLDriver(ms_cfg, client=cast("Any", _ContractMSSQLClient(async_ms_conn, async_mode=True)))
        return (
            sync_ms,
            async_ms,
            "INSERT INTO contract_items (id, name, note) VALUES (?, ?, ?)",
            lambda row_id, name: (row_id, name, None),
            "SELECT id, name FROM contract_items WHERE id = ?",
            lambda row_id: (row_id,),
        )
    if engine == "postgres":
        sync_cluster = FakePostgresCluster()
        sync_cluster._conn.execute(ddl)
        sync_cluster._conn.execute("INSERT INTO contract_items (id, name, note) VALUES (1, 'seed', NULL)")
        async_cluster = FakePostgresCluster()
        async_cluster._conn.execute(ddl)
        async_cluster._conn.execute("INSERT INTO contract_items (id, name, note) VALUES (1, 'seed', NULL)")
        sync_pg = SyncPostgreSQLDriver(
            PostgreSQLConfig(dsn="postgresql://localhost/test"), pool=FakeSyncPostgresPool(sync_cluster)
        )
        async_pg = AsyncPostgreSQLDriver(
            PostgreSQLConfig(dsn="postgresql://localhost/test"), pool=FakeAsyncPostgresPool(async_cluster)
        )
        return (
            sync_pg,
            async_pg,
            "INSERT INTO contract_items (id, name, note) VALUES ($1, $2, $3)",
            lambda row_id, name: (row_id, name, None),
            "SELECT id, name FROM contract_items WHERE id = $1",
            lambda row_id: (row_id,),
        )
    if engine == "mysql":
        sync_srv = MySQLWireTestServer()
        async_srv = MySQLWireTestServer()
        _ACTIVE_MYSQL_CONTRACT_SERVERS.extend((sync_srv, async_srv))
        sync_my = SyncMySQLDriver(MySQLConfig.from_url(sync_srv.dsn))
        async_my = AsyncMySQLDriver(MySQLConfig.from_url(async_srv.dsn))
        for seed_srv in (sync_srv, async_srv):
            seed_drv = SyncMySQLDriver(MySQLConfig.from_url(seed_srv.dsn))
            try:
                seed_drv.execute(ddl)
                seed_drv.execute("INSERT INTO contract_items (id, name, note) VALUES (1, 'seed', NULL)")
            finally:
                seed_drv.close()
        return (
            sync_my,
            async_my,
            "INSERT INTO contract_items (id, name, note) VALUES (%s, %s, %s)",
            lambda row_id, name: (row_id, name, None),
            "SELECT id, name FROM contract_items WHERE id = %s",
            lambda row_id: (row_id,),
        )
    if engine == "bigquery":
        sync_bq_conn = sqlite3.connect(":memory:", check_same_thread=False)
        sync_bq_conn.execute(ddl)
        sync_bq_conn.execute("INSERT INTO contract_items (id, name, note) VALUES (1, 'seed', NULL)")
        sync_bq_conn.commit()
        async_bq_conn = sqlite3.connect(":memory:", check_same_thread=False)
        async_bq_conn.execute(ddl)
        async_bq_conn.execute("INSERT INTO contract_items (id, name, note) VALUES (1, 'seed', NULL)")
        async_bq_conn.commit()
        bq_cfg = BigQueryConfig(project_id="test-proj", dataset_id="test_ds")
        sync_bq = SyncBigQueryDriver(
            bq_cfg, client=cast("Any", _ContractBigQueryClient(sync_bq_conn, async_mode=False))
        )
        async_bq = AsyncBigQueryDriver(
            bq_cfg, client=cast("Any", _ContractBigQueryClient(async_bq_conn, async_mode=True))
        )
        return (
            sync_bq,
            async_bq,
            "INSERT INTO contract_items (id, name, note) VALUES (@id, @name, @note)",
            lambda row_id, name: {"id": row_id, "name": name, "note": None},
            "SELECT id, name FROM contract_items WHERE id = @id",
            lambda row_id: {"id": row_id},
        )
    if engine == "spanner":
        sync_sp_conn = sqlite3.connect(":memory:", check_same_thread=False)
        sync_sp_conn.execute(ddl)
        sync_sp_conn.execute("INSERT INTO contract_items (id, name, note) VALUES (1, 'seed', NULL)")
        sync_sp_conn.commit()
        async_sp_conn = sqlite3.connect(":memory:", check_same_thread=False)
        async_sp_conn.execute(ddl)
        async_sp_conn.execute("INSERT INTO contract_items (id, name, note) VALUES (1, 'seed', NULL)")
        async_sp_conn.commit()
        sp_cfg = SpannerConfig(project_id="test-proj", instance_id="test-inst", database_id="test-db")
        sync_sp = SyncSpannerDriver(sp_cfg, client=cast("Any", _ContractSpannerClient(sync_sp_conn, async_mode=False)))
        async_sp = AsyncSpannerDriver(
            sp_cfg, client=cast("Any", _ContractSpannerClient(async_sp_conn, async_mode=True))
        )
        return (
            sync_sp,
            async_sp,
            "INSERT INTO contract_items (id, name, note) VALUES (@id, @name, @note)",
            lambda row_id, name: {"id": row_id, "name": name, "note": None},
            "SELECT id, name FROM contract_items WHERE id = @id",
            lambda row_id: {"id": row_id},
        )
    msg = f"Unsupported engine {engine}"
    raise ValueError(msg)


@pytest.mark.parametrize("engine", _SQL_CONTRACT_ENGINES)
async def test_unified_driver_contract_across_sql_engines(engine: str) -> None:
    """Verify unified signatures, return types, NotFoundError, Arrow, and transactions."""
    sync_drv, async_drv, insert_sql, insert_params, by_id_sql, by_id_params = _make_contract_driver_pair(engine)
    try:
        affected_sync = sync_drv.execute(insert_sql, parameters=insert_params(2, "two"))
        assert type(affected_sync) is int
        assert affected_sync == 1

        affected_async = await async_drv.execute(insert_sql, parameters=insert_params(2, "two"))
        assert type(affected_async) is int
        assert affected_async == 1

        desc_res_sync = sync_drv.execute_with_description(by_id_sql, parameters=by_id_params(1))
        assert isinstance(desc_res_sync, tuple) and len(desc_res_sync) == 2
        rows_sync, cols_sync = desc_res_sync
        assert rows_sync == [(1, "seed")]
        assert cols_sync == ("id", "name")

        desc_res_async = await async_drv.execute_with_description(by_id_sql, parameters=by_id_params(1))
        assert isinstance(desc_res_async, tuple) and len(desc_res_async) == 2
        rows_async, cols_async = desc_res_async
        assert rows_async == [(1, "seed")]
        assert cols_async == ("id", "name")

        arrow_sync = sync_drv.select_to_arrow(by_id_sql, parameters=by_id_params(1), threshold_rows=512)
        assert isinstance(arrow_sync, ArrowCursor)
        assert arrow_sync.row_count == 1

        arrow_async = await async_drv.select_to_arrow(by_id_sql, parameters=by_id_params(1), threshold_rows=512)
        assert isinstance(arrow_async, ArrowCursor)
        assert arrow_async.row_count == 1

        with pytest.raises(NotFoundError) as sync_one_exc:
            sync_drv.select_one(by_id_sql, parameters=by_id_params(999))
        assert isinstance(sync_one_exc.value, (DatabaseError, ValueError))

        with pytest.raises(NotFoundError) as async_one_exc:
            await async_drv.select_one(by_id_sql, parameters=by_id_params(999))
        assert isinstance(async_one_exc.value, (DatabaseError, ValueError))

        assert sync_drv.select_one_or_none(by_id_sql, parameters=by_id_params(999)) is None
        assert await async_drv.select_one_or_none(by_id_sql, parameters=by_id_params(999)) is None

        with pytest.raises(NotFoundError):
            sync_drv.select_value(by_id_sql, parameters=by_id_params(999))
        with pytest.raises(NotFoundError):
            await async_drv.select_value(by_id_sql, parameters=by_id_params(999))

        null_sql = "SELECT note FROM contract_items WHERE id = 1"
        assert sync_drv.select_value(null_sql) is None
        assert await async_drv.select_value(null_sql) is None

        with sync_drv.transaction():
            sync_drv.execute(insert_sql, parameters=insert_params(10, "tx_committed"))
        assert sync_drv.select_one(by_id_sql, parameters=by_id_params(10))["name"] == "tx_committed"

        with pytest.raises(RuntimeError, match="abort_sync_tx"), sync_drv.transaction():
            sync_drv.execute(insert_sql, parameters=insert_params(11, "tx_rolled_back"))
            raise RuntimeError("abort_sync_tx")
        assert sync_drv.select_one_or_none(by_id_sql, parameters=by_id_params(11)) is None

        async with async_drv.transaction():
            await async_drv.execute(insert_sql, parameters=insert_params(10, "tx_committed"))
        assert (await async_drv.select_one(by_id_sql, parameters=by_id_params(10)))["name"] == "tx_committed"

        with pytest.raises(RuntimeError, match="abort_async_tx"):
            async with async_drv.transaction():
                await async_drv.execute(insert_sql, parameters=insert_params(11, "tx_rolled_back"))
                raise RuntimeError("abort_async_tx")
        assert await async_drv.select_one_or_none(by_id_sql, parameters=by_id_params(11)) is None

        sync_batches = list(sync_drv.stream_arrow_batches("SELECT id, name FROM contract_items", batch_size=2))
        assert len(sync_batches) >= 1
        assert sum(len(b) for b in sync_batches) == 3

        async_batches = [
            batch async for batch in async_drv.stream_arrow_batches("SELECT id, name FROM contract_items", batch_size=2)
        ]
        assert len(async_batches) >= 1
        assert sum(len(b) for b in async_batches) == 3

        assert sync_drv.cancel() is None
        assert await async_drv.cancel() is None
    finally:
        sync_drv.close()
        await async_drv.close()


def test_sqlite_driver_error_translation_and_parameter_normalization() -> None:
    """Verify SyncSQLiteDriver maps sqlite3 errors to DatabaseError and normalizes rich bind types."""
    driver = SyncSQLiteDriver(SQLiteConfig(database=":memory:"))
    try:
        driver.execute(
            "CREATE TABLE typed_items (id INTEGER PRIMARY KEY, price TEXT, created_at TEXT, ref_id TEXT, meta TEXT, tags TEXT)"
        )
        ts = datetime.datetime(2026, 11, 4, 17, 30, tzinfo=datetime.UTC)
        ref = uuid.UUID("12345678-1234-5678-1234-567812345678")
        inserted = driver.execute(
            "INSERT INTO typed_items (id, price, created_at, ref_id, meta, tags) VALUES (?, ?, ?, ?, ?, ?)",
            (1, decimal.Decimal("42.75"), ts, ref, {"tier": "gold"}, ["a", "b"]),
        )
        assert inserted == 1

        row = driver.select_one("SELECT price, created_at, ref_id, meta, tags FROM typed_items WHERE id = ?", (1,))
        assert row["price"] == "42.75"
        assert row["created_at"] == ts.isoformat()
        assert row["ref_id"] == str(ref)
        assert decode_json(row["meta"]) == {"tier": "gold"}
        assert decode_json(row["tags"]) == ["a", "b"]

        with pytest.raises(IntegrityError) as dup_exc:
            driver.execute(
                "INSERT INTO typed_items (id, price, created_at, ref_id, meta, tags) VALUES (?, ?, ?, ?, ?, ?)",
                (1, decimal.Decimal("1.00"), ts, ref, {}, []),
            )
        assert isinstance(dup_exc.value, DatabaseError)

        with pytest.raises((OperationalError, ProgrammingError)) as sql_exc:
            driver.execute("SELECT * FROM missing_table_xyz")
        assert isinstance(sql_exc.value, DatabaseError)
    finally:
        driver.close()


async def test_spanner_snapshots_and_transactions_not_found_and_buffered_mutations() -> None:
    """Verify Spanner snapshot/transaction NotFoundError, select_one_or_none, select_to_arrow, and mutation buffering."""
    sync_drv, async_drv, _, _, by_id_sql, by_id_params = _make_contract_driver_pair("spanner")
    try:
        with sync_drv.snapshot() as sync_snap:
            snap_cursor = sync_snap.select_to_arrow(by_id_sql, by_id_params(1), threshold_rows=256)
            assert isinstance(snap_cursor, ArrowCursor)
            assert snap_cursor.row_count == 1
            assert sync_snap.select_one_or_none(by_id_sql, by_id_params(999)) is None
            with pytest.raises(NotFoundError):
                sync_snap.select_one(by_id_sql, by_id_params(999))
            with pytest.raises(NotFoundError):
                sync_snap.query_one(by_id_sql, by_id_params(999))

        async with async_drv.snapshot() as async_snap:
            async_cursor = await async_snap.select_to_arrow(by_id_sql, by_id_params(1), threshold_rows=256)
            assert isinstance(async_cursor, ArrowCursor)
            assert async_cursor.row_count == 1
            assert await async_snap.select_one_or_none(by_id_sql, by_id_params(999)) is None
            with pytest.raises(NotFoundError):
                await async_snap.select_one(by_id_sql, by_id_params(999))
            with pytest.raises(NotFoundError):
                await async_snap.query_one(by_id_sql, by_id_params(999))

        def _check_sync_tx(sync_tx: SyncSpannerTransaction) -> None:
            assert isinstance(sync_tx, SyncSpannerTransaction)
            assert sync_tx.select_one_or_none(by_id_sql, by_id_params(999)) is None
            with pytest.raises(NotFoundError):
                sync_tx.select_one(by_id_sql, by_id_params(999))
            with pytest.raises(NotFoundError):
                sync_tx.query_one(by_id_sql, by_id_params(999))

        sync_drv.run_in_transaction(_check_sync_tx)

        async def _check_async_tx(async_tx: AsyncSpannerTransaction) -> None:
            assert isinstance(async_tx, AsyncSpannerTransaction)
            assert await async_tx.select_one_or_none(by_id_sql, by_id_params(999)) is None
            with pytest.raises(NotFoundError):
                await async_tx.select_one(by_id_sql, by_id_params(999))
            with pytest.raises(NotFoundError):
                await async_tx.query_one(by_id_sql, by_id_params(999))

        await async_drv.run_in_transaction(_check_async_tx)

        with sync_drv.transaction():
            sync_drv.apply_mutations(
                [Mutation.insert_or_update("contract_items", ("id", "name", "note"), [(50, "mut_ok", None)])]
            )
        assert sync_drv.select_one(by_id_sql, by_id_params(50))["name"] == "mut_ok"

        with pytest.raises(RuntimeError, match="abort_mut"), sync_drv.transaction():
            sync_drv.apply_mutations(
                [Mutation.insert_or_update("contract_items", ("id", "name", "note"), [(51, "mut_abort", None)])]
            )
            raise RuntimeError("abort_mut")
        assert sync_drv.select_one_or_none(by_id_sql, by_id_params(51)) is None
    finally:
        sync_drv.close()
        await async_drv.close()


async def test_dialect_tag_uniqueness_deterministic_file_urls_and_spanner_cdc_protocol() -> None:
    """Verify non-overlapping dialect_tag values, deterministic SQLite/DuckDB from_url paths, and Spanner CDC protocols."""
    tags = [tag for cfg_cls in REGISTERED_CONFIG_TYPES if (tag := getattr(cfg_cls, "dialect_tag", 0)) != 0]
    tags.append(SPANGRES_DIALECT_TAG)
    assert DATABRICKS_DIALECT_TAG in tags
    assert MONGODB_DIALECT_TAG in tags
    assert DB2_DIALECT_TAG in tags
    assert SYBASE_DIALECT_TAG in tags
    assert len(tags) == 16
    assert len(set(tags)) == 16
    assert set(tags) == set(range(1, 17))

    assert SQLiteConfig.from_url("sqlite:///tmp.db").path == "tmp.db"
    assert SQLiteConfig.from_url("sqlite:////tmp/abs.db").path == "/tmp/abs.db"
    assert SQLiteConfig.from_url("sqlite://rel.db").path == "rel.db"
    assert SQLiteConfig.from_url("sqlite:///:memory:").path == ":memory:"
    assert SQLiteConfig.from_url("sqlite:///tmp.db", path="/override.db").path == "/override.db"

    assert DuckDBConfig.from_url("duckdb:///tmp.duckdb").path == "tmp.duckdb"
    assert DuckDBConfig.from_url("duckdb:////tmp/abs.duckdb").path == "/tmp/abs.duckdb"
    assert DuckDBConfig.from_url("duckdb://rel.duckdb").path == "rel.duckdb"
    assert DuckDBConfig.from_url("duckdb:///:memory:").path == ":memory:"
    assert DuckDBConfig.from_url("duckdb:///tmp.duckdb", path="/override.duckdb").path == "/override.duckdb"

    class _EmptySyncSpannerCDCDriver:
        dialect = "googlesql"

        def select(self, sql: str, parameters: Any = None) -> list[dict[str, Any]]:
            _ = (sql, parameters)
            return []

    class _EmptyAsyncSpannerCDCDriver:
        dialect = "googlesql"

        async def select(self, sql: str, parameters: Any = None) -> list[dict[str, Any]]:
            _ = (sql, parameters)
            return []

    sync_source = SyncSpannerChangeStreamSource(_EmptySyncSpannerCDCDriver(), "orders_stream")
    async_source = AsyncSpannerChangeStreamSource(_EmptyAsyncSpannerCDCDriver(), "orders_stream")
    assert isinstance(sync_source, SyncChangeSource)
    assert isinstance(async_source, AsyncChangeSource)
    assert list(sync_source.stream()) == []
    assert [ev async for ev in async_source.stream()] == []


class _MockLeaseGrant:
    __slots__ = ("_broker", "generation", "slot_index")

    def __init__(self, broker: "_MockBroker | None" = None, slot_index: int = 0, generation: int = 1) -> None:
        self._broker = broker
        self.slot_index = slot_index
        self.generation = generation

    def release(self) -> None:
        if self._broker is not None:
            self._broker.release(self.slot_index, self.generation)


class _MockStatementEntry:
    __slots__ = ("compiled_sql", "param_count", "param_plan")

    def __init__(self, param_count: int, compiled_sql: bytes, param_plan: bytes) -> None:
        self.param_count = param_count
        self.compiled_sql = compiled_sql
        self.param_plan = param_plan


class _MockStatementCache:
    def __init__(self) -> None:
        self.entries: dict[tuple[int, bytes], _MockStatementEntry] = {}
        self.hits: int = 0
        self.misses: int = 0

    def lookup(self, dialect_tag: int, raw_sql: object) -> _MockStatementEntry | None:
        if not isinstance(raw_sql, bytes):
            msg = "raw_sql must be bytes"
            raise TypeError(msg)
        key = (dialect_tag, raw_sql)
        if key in self.entries:
            self.hits += 1
            return self.entries[key]
        self.misses += 1
        return None

    def insert(
        self,
        dialect_tag: int,
        raw_sql: object,
        param_count: int,
        compiled_sql: bytes,
        param_plan: bytes,
    ) -> bool:
        if not isinstance(raw_sql, bytes):
            msg = "raw_sql must be bytes"
            raise TypeError(msg)
        self.entries[(dialect_tag, raw_sql)] = _MockStatementEntry(param_count, compiled_sql, param_plan)
        return True


class _MockBroker:
    def __init__(self) -> None:
        self.acquired: int = 0
        self.released: int = 0
        self._statement_cache = _MockStatementCache()

    def acquire(
        self,
        *,
        bind_key: str | None = "default",
        worker_id: int | None = None,
    ) -> _MockLeaseGrant:
        _ = (bind_key, worker_id)
        self.acquired += 1
        return _MockLeaseGrant(self, slot_index=0, generation=self.acquired)

    def release(self, slot_index: int, generation: int) -> bool:
        _ = (slot_index, generation)
        self.released += 1
        return True

    def quarantine(self, lease: Any, /) -> None:
        _ = lease

    def statement_cache(self) -> _MockStatementCache:
        return self._statement_cache


class _LedgerRow(msgspec.Struct, frozen=True, gc=False):
    """Typed row schema for verifying C-API vectorcall hydration across database drivers."""

    id: int
    label: str


def test_driver_schema_hydration_load_from_arrow_and_topologies() -> None:
    """Verify schema_type C-API hydration, load_from_arrow, derive_direct_config, OracleTopologyConfig, and DuckDBSecretConfig."""
    pg_cfg = PostgreSQLConfig(
        dsn="postgresql://localhost:6432/app",
        direct_dsn="postgresql://localhost:5432/app",
        pooler_mode="transaction",
        pgbouncer=True,
    )
    assert pg_cfg.effective_statement_cache_size == 0
    direct_pg = pg_cfg.derive_direct_config()
    assert direct_pg.dsn == "postgresql://localhost:5432/app"
    assert direct_pg.pooler_mode == "session"
    assert direct_pg.pgbouncer is False

    with pytest.raises(ImproperConfigurationError):
        PostgreSQLConfig(
            cloud_sql_instance="p:r:i",
            alloydb_instance_uri="projects/p/locations/r/clusters/c/instances/i",
        )

    pg_sync_adapter = PostgresSyncConfig(pg_cfg)
    direct_sync_adapter = pg_sync_adapter.derive_direct_config()
    assert direct_sync_adapter.driver_config.pooler_mode == "session"

    topo = OracleTopologyConfig(
        hosts=("rac1.internal", "rac2.internal"),
        port=1521,
        service_name="PROD_SVC",
        load_balance=True,
        failover=True,
    )
    tns_topo = topo.to_tns_descriptor()
    assert "(LOAD_BALANCE=ON)" in tns_topo
    assert "(FAILOVER=ON)" in tns_topo
    assert "(HOST=rac1.internal)" in tns_topo
    assert "(HOST=rac2.internal)" in tns_topo

    ora_cfg = OracleConfig(
        topology=topo,
        driver_features=OracleDriverFeatures(enable_lowercase_column_names=True),
    )
    derived_ora = ora_cfg.derive_pool(service_name="REPORT_SVC", edition="V2")
    assert derived_ora.service_name == "REPORT_SVC"
    assert derived_ora.edition == "V2"

    secret = DuckDBSecretConfig(
        name="s3_prod",
        secret_type="s3",
        value={
            "key_id": "key1",
            "secret": "sec1",
            "region": "us-west-2",
            "endpoint": "127.0.0.1:9000",
        },
    )
    duck_cfg = DuckDBConfig(secrets=(secret,))
    stmts = duck_cfg.bootstrap_statements()
    assert any("CREATE OR REPLACE TEMPORARY SECRET s3_prod" in s for s in stmts)

    sqlite_drv = SyncSQLiteDriver(SQLiteConfig(path=":memory:"))
    sqlite_drv.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT)")
    inserted = sqlite_drv.load_from_arrow(
        "items",
        [{"id": 1, "label": "alpha"}, {"id": 2, "label": "beta"}],
    )
    assert inserted == 2
    hydrated = sqlite_drv.select(
        "SELECT id, label FROM items ORDER BY id",
        schema_type=_LedgerRow,
    )
    assert hydrated == [_LedgerRow(id=1, label="alpha"), _LedgerRow(id=2, label="beta")]
    assert sqlite_drv.select_one(
        "SELECT id, label FROM items WHERE id = ?",
        (1,),
        schema_type=_LedgerRow,
    ) == _LedgerRow(id=1, label="alpha")
    sqlite_drv.close()


@pytest.mark.parametrize("engine", ["oracle", "mssql"])
def test_enterprise_drivers_raise_missing_dependency_when_native_module_absent(
    engine: Literal["oracle", "mssql"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Oracle and MSSQL sync/async drivers, registry, SQLSpec sync session, and DB-API raise MissingDependencyError."""
    spec: dict[str, Any] = {
        "oracle": {
            "module": "vertebra.db.adapters.oracle._native",
            "extra": "oracle",
            "sync_driver": SyncOracleDriver,
            "async_driver": AsyncOracleDriver,
            "config_cls": OracleConfig,
            "driver_url": "oracle://u:p@db:1521/svc",
            "registry_url": "oracle://scott:tiger@localhost:1521/FREEPDB1",
            "sync_config_cls": OracleSyncConfig,
            "dbapi_url": "oracle+vtb://localhost:1521/FREEPDB1",
        },
        "mssql": {
            "module": "vertebra.db.adapters.mssql._native",
            "extra": "mssql",
            "sync_driver": SyncMSSQLDriver,
            "async_driver": AsyncMSSQLDriver,
            "config_cls": MSSQLConfig,
            "driver_url": "mssql://sa:secret@localhost:1433/master",
            "registry_url": "sqlserver://sa:secret@localhost:1433/master",
            "sync_config_cls": MSSQLSyncConfig,
            "dbapi_url": "mssql+vtb://localhost:1433/master",
        },
    }[engine]
    module_name: str = spec["module"]
    extra: str = spec["extra"]
    pkg_pattern = rf"vertebra-core\[{extra}\]"
    monkeypatch.setitem(sys.modules, module_name, None)
    reset_dependency_cache(module_name)
    try:
        with pytest.raises(MissingDependencyError) as exc_info:
            spec["sync_driver"](spec["config_cls"].from_url(spec["driver_url"]))
        assert exc_info.value.package == f"vertebra-core[{extra}]"
        assert exc_info.value.hint == f"Install it with: uv add vertebra-core[{extra}]"
        assert isinstance(exc_info.value, ImportError)

        with pytest.raises(MissingDependencyError, match=pkg_pattern):
            spec["async_driver"]()

        with pytest.raises(MissingDependencyError, match=pkg_pattern):
            DatabaseRegistry().get_shared_driver(spec["config_cls"]())

        with pytest.raises(MissingDependencyError, match=pkg_pattern):
            DatabaseRegistry().get_shared_sync_driver(spec["registry_url"])

        cfg = spec["sync_config_cls"]()
        assert cfg.is_async is False
        with pytest.raises(MissingDependencyError, match=pkg_pattern), cfg.provide_session():
            pass

        with pytest.raises(InterfaceError, match=pkg_pattern) as dbapi_exc:
            SyncDBAPIConnection(spec["dbapi_url"], broker=_MockBroker())
        assert isinstance(dbapi_exc.value.__cause__, MissingDependencyError)
    finally:
        reset_dependency_cache(module_name)


def test_sync_transaction_rolls_back_base_exception() -> None:
    """An interrupted transaction discards its writes and permits the next transaction."""
    with SyncSQLiteDriver() as driver:
        driver.execute("CREATE TABLE interrupted (value INTEGER)")
        with pytest.raises(KeyboardInterrupt), driver.transaction():
            driver.execute("INSERT INTO interrupted VALUES (?)", (1,))
            raise KeyboardInterrupt
        assert driver.select_value("SELECT COUNT(*) FROM interrupted") == 0
        with driver.transaction():
            driver.execute("INSERT INTO interrupted VALUES (?)", (2,))
        assert driver.execute_tuples("SELECT value FROM interrupted") == [(2,)]


async def test_async_transaction_rolls_back_cancelled_task() -> None:
    """Cancelling a task rolls back its transaction before another task reuses the driver."""
    async with AsyncSQLiteDriver() as driver:
        await driver.execute("CREATE TABLE interrupted (value INTEGER)")
        inserted = asyncio.Event()

        async def insert_until_cancelled() -> None:
            async with driver.transaction():
                await driver.execute("INSERT INTO interrupted VALUES (?)", (1,))
                inserted.set()
                await asyncio.Event().wait()

        task = asyncio.create_task(insert_until_cancelled())
        await inserted.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert await driver.select_value("SELECT COUNT(*) FROM interrupted") == 0
        async with driver.transaction():
            await driver.execute("INSERT INTO interrupted VALUES (?)", (2,))
        assert await driver.execute_tuples("SELECT value FROM interrupted") == [(2,)]


async def test_async_transaction_rolls_back_cancel_scope() -> None:
    """Level cancellation cannot interrupt rollback before another transaction starts."""
    async with AsyncSQLiteDriver() as driver:
        await driver.execute("CREATE TABLE interrupted (value INTEGER)")
        inserted = asyncio.Event()

        async def insert_until_cancelled() -> None:
            async with driver.transaction():
                await driver.execute("INSERT INTO interrupted VALUES (?)", (1,))
                inserted.set()
                await asyncio.Event().wait()

        async with TaskGroup() as group:
            group.start_soon(insert_until_cancelled)
            await inserted.wait()
            group.cancel()
        assert await driver.select_value("SELECT COUNT(*) FROM interrupted") == 0
        async with driver.transaction():
            await driver.execute("INSERT INTO interrupted VALUES (?)", (2,))
        assert await driver.execute_tuples("SELECT value FROM interrupted") == [(2,)]


async def test_sync_pool_submit_async_coalesced_loop_wakeups() -> None:
    """Verify SyncPool.submit_async coalesces concurrent worker thread completions via a per-loop completion queue."""
    pool = SyncPool(max_workers=8)
    loop = asyncio.get_running_loop()
    orig_csts = loop.call_soon_threadsafe
    csts_calls = 0

    first_wave = threading.Barrier(2, timeout=2.0)
    coalesce_gate = threading.Event()
    completed = 0
    completed_lock = threading.Lock()

    def gated_csts(callback: Any, *args: Any, **kwargs: Any) -> Any:
        nonlocal csts_calls
        csts_calls += 1
        if csts_calls == 1:

            def _gated_callback(*cb_args: Any, **cb_kwargs: Any) -> Any:
                assert coalesce_gate.wait(timeout=2.0)
                return callback(*cb_args, **cb_kwargs)

            return orig_csts(_gated_callback, *args, **kwargs)
        return orig_csts(callback, *args, **kwargs)

    def _work(idx: int) -> int:
        nonlocal completed
        if idx < 2:
            first_wave.wait()
        with completed_lock:
            completed += 1
            if completed >= 32:
                coalesce_gate.set()
        return idx * 2

    csts_attr = "call_soon_threadsafe"
    setattr(loop, csts_attr, gated_csts)
    try:
        results = await asyncio.gather(*(pool.submit_async(_work, i) for i in range(64)))
        assert results == [i * 2 for i in range(64)]
    finally:
        setattr(loop, csts_attr, orig_csts)
        pool.shutdown()

    assert csts_calls < 32


def test_standalone_gcp_driver_modules_and_vertebra_clean_break() -> None:
    """Verify vertebra.db.adapters.bigquery._native and vertebra.db.adapters.spanner._native expose free-threaded native clients."""
    bq_mod = importlib.import_module("vertebra.db.adapters.bigquery._native")
    spanner_mod = importlib.import_module("vertebra.db.adapters.spanner._native")

    assert bq_mod.GIL_USED is False
    assert hasattr(bq_mod, "SyncBigQueryClient")
    assert hasattr(bq_mod, "AsyncBigQueryClient")

    assert spanner_mod.GIL_USED is False
    assert hasattr(spanner_mod, "SyncSpannerClient")
    assert hasattr(spanner_mod, "AsyncSpannerClient")


def test_bigquery_and_spanner_drivers_raise_missing_dependency_when_wheel_absent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify Sync/Async BigQuery and Spanner drivers raise MissingDependencyError naming extras when wheel absent."""
    monkeypatch.setitem(sys.modules, "vertebra.db.adapters.bigquery._native", None)
    monkeypatch.setitem(sys.modules, "vertebra.db.adapters.spanner._native", None)
    reset_dependency_cache("vertebra.db.adapters.bigquery._native")
    reset_dependency_cache("vertebra.db.adapters.spanner._native")
    try:
        sync_bq = SyncBigQueryDriver(project_id="test-proj")
        async_bq = AsyncBigQueryDriver(project_id="test-proj")
        with pytest.raises(MissingDependencyError, match=r"vertebra-core\[bigquery\]"):
            sync_bq._ensure_client()
        with pytest.raises(MissingDependencyError, match=r"vertebra-core\[bigquery\]"):
            async_bq._ensure_client()

        sync_spanner = SyncSpannerDriver(project_id="test-proj", instance_id="test-inst", database_id="test-db")
        async_spanner = AsyncSpannerDriver(project_id="test-proj", instance_id="test-inst", database_id="test-db")
        with pytest.raises(MissingDependencyError, match=r"vertebra-core\[spanner\]"):
            sync_spanner._ensure_client()
        with pytest.raises(MissingDependencyError, match=r"vertebra-core\[spanner\]"):
            async_spanner._ensure_client()
    finally:
        reset_dependency_cache("vertebra.db.adapters.bigquery._native")
        reset_dependency_cache("vertebra.db.adapters.spanner._native")


async def test_select_one_hydrates_only_first_row() -> None:
    """`select_one` and `select_one_or_none` hydrate a 1-tuple instead of all N returned rows."""
    sample_rows: list[tuple[Any, ...]] = [(1, "a"), (2, "b"), (3, "c")]

    class _SyncCountingDriver(SyncDatabaseDriver[BaseDatabaseConfig]):
        __slots__ = ("hydrated_batches",)

        def __init__(self) -> None:
            super().__init__(BaseDatabaseConfig())
            self.hydrated_batches: list[int] = []

        def execute_with_description(
            self,
            sql: str,
            parameters: Any = None,
            **kwargs: Any,
        ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
            _ = (parameters, kwargs)
            return ([], ("id", "name")) if "EMPTY" in sql else (sample_rows, ("id", "name"))

        def hydrate_rows(self, rows: Any, columns: Any, schema_type: Any = None) -> list[Any]:
            self.hydrated_batches.append(len(rows))
            return super().hydrate_rows(rows, columns, schema_type)

    class _AsyncCountingDriver(AsyncDatabaseDriver[BaseDatabaseConfig]):
        __slots__ = ("hydrated_batches",)

        def __init__(self) -> None:
            super().__init__(BaseDatabaseConfig())
            self.hydrated_batches: list[int] = []

        async def execute_with_description(
            self,
            sql: str,
            parameters: Any = None,
            **kwargs: Any,
        ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
            _ = (parameters, kwargs)
            return ([], ("id", "name")) if "EMPTY" in sql else (sample_rows, ("id", "name"))

        def hydrate_rows(self, rows: Any, columns: Any, schema_type: Any = None) -> list[Any]:
            self.hydrated_batches.append(len(rows))
            return super().hydrate_rows(rows, columns, schema_type)

    sync_drv = _SyncCountingDriver()
    assert sync_drv.select_one("SELECT id, name FROM t") == {"id": 1, "name": "a"}
    assert sync_drv.select_one_or_none("SELECT id, name FROM t") == {"id": 1, "name": "a"}
    assert sync_drv.select_one_or_none("SELECT EMPTY") is None
    with pytest.raises(NotFoundError, match="Query returned no rows"):
        sync_drv.select_one("SELECT EMPTY")
    assert sync_drv.hydrated_batches == [1, 1]

    async_drv = _AsyncCountingDriver()
    assert await async_drv.select_one("SELECT id, name FROM t") == {"id": 1, "name": "a"}
    assert await async_drv.select_one_or_none("SELECT id, name FROM t") == {"id": 1, "name": "a"}
    assert await async_drv.select_one_or_none("SELECT EMPTY") is None
    with pytest.raises(NotFoundError, match="Query returned no rows"):
        await async_drv.select_one("SELECT EMPTY")
    assert async_drv.hydrated_batches == [1, 1]
