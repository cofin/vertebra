"""In-memory Google Cloud Spanner client, transaction, and cursor test doubles."""

import contextlib
import importlib
import os
import re
import sqlite3
import threading
import time as _time
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from unittest.mock import patch

import msgspec
import pytest

from vertebra._vertebra import InterfaceError, ProgrammingError
from vertebra.db import NotSupportedError
from vertebra.db.adapters.spanner import Mutation, SpannerCore
from vertebra.utils.serializers import decode_json, encode_json

__all__ = (
    "ClosableFakeSpannerClient",
    "FakeAsyncReadWriteTransaction",
    "FakeAsyncSpannerClient",
    "FakeAsyncSpannerCursor",
    "FakeSpannerClient",
    "FakeSyncReadWriteTransaction",
    "FakeSyncSpannerCursor",
    "SpannerWireState",
    "in_process_spanner_wire_server",
)


def _strip_leading_sql_comments(sql: str) -> str:
    """Strip leading whitespace and SQL block or line comments before classification."""
    text = sql.lstrip()
    while True:
        if text.startswith("/*"):
            end = text.find("*/")
            if end == -1:
                break
            text = text[end + 2 :].lstrip()
        elif text.startswith("--"):
            nl = text.find("\n")
            if nl == -1:
                return ""
            text = text[nl + 1 :].lstrip()
        else:
            break
    return text


def _replace_named_pg(
    match: re.Match[str],
    params_map: Mapping[str, Any],
    bound_args: list[Any],
    coercer: Callable[[Any], Any],
) -> str:
    """Rewrite a positional PostgreSQL-dialect ``$N`` bind into a SQLite ``?`` slot."""
    idx = match.group(1)
    val = params_map.get(f"p{idx}", params_map.get(idx))
    bound_args.append(coercer(val))
    return "?"


class FakeSyncSpannerCursor:
    """Test-only synchronous PEP 249 cursor backed by `FakeSpannerClient` or `FakeSyncReadWriteTransaction`."""

    __slots__ = (
        "_arraysize",
        "_client",
        "_closed",
        "_description",
        "_index",
        "_param_encoder",
        "_request_tag",
        "_rowcount",
        "_rows",
        "_staleness_mode",
        "_staleness_value",
        "_transaction_tag",
        "_tx",
    )

    def __init__(
        self,
        client: "FakeSpannerClient",
        *,
        tx: "FakeSyncReadWriteTransaction | None" = None,
        staleness_mode: str = "strong",
        staleness_value: int = 0,
        request_tag: str | None = None,
        transaction_tag: str | None = None,
        param_encoder: Callable[[Any], str | None] | None = None,
    ) -> None:
        self._client = client
        self._tx = tx
        self._staleness_mode = staleness_mode
        self._staleness_value = staleness_value
        self._request_tag = request_tag
        self._transaction_tag = transaction_tag
        self._param_encoder = param_encoder
        self._description: tuple[tuple[str, str, None, None, None, None, None], ...] | None = None
        self._rows: list[tuple[Any, ...]] = []
        self._index = 0
        self._rowcount = -1
        self._arraysize = 1
        self._closed = False

    @property
    def description(self) -> tuple[tuple[str, str, None, None, None, None, None], ...] | None:
        """Return PEP 249 column metadata tuples for the active result set."""
        return self._description

    @property
    def rowcount(self) -> int:
        """Return the number of rows returned or affected by the last statement."""
        return self._rowcount

    @property
    def lastrowid(self) -> Any | None:
        """Return ``None`` because Spanner does not expose auto-increment row IDs."""
        return None

    @property
    def arraysize(self) -> int:
        """Return the default batch size used by ``fetchmany``."""
        return self._arraysize

    @arraysize.setter
    def arraysize(self, value: int) -> None:
        if value <= 0:
            msg = "arraysize must be positive"
            raise ProgrammingError(msg)
        self._arraysize = value

    def _encode_params(self, params: Any) -> str | None:
        if params is None or params in ((), [], {}):
            return None
        if isinstance(params, str):
            return params
        if self._param_encoder is not None:
            return self._param_encoder(params)
        msg = "Spanner cursor needs encoded parameters or a param_encoder"
        raise InterfaceError(msg)

    def execute(
        self,
        sql: str,
        params: str | Sequence[Any] | Mapping[str, Any] = (),
    ) -> "FakeSyncSpannerCursor":
        """Execute a DDL, query, or DML statement against the backing client or transaction."""
        if self._closed:
            msg = "Cursor is closed"
            raise InterfaceError(msg)
        self._description = None
        self._rows = []
        self._index = 0
        self._rowcount = -1

        uncommented = _strip_leading_sql_comments(sql)
        upper = uncommented.upper()
        if SpannerCore.is_ddl_statement(uncommented):
            if self._tx is not None:
                msg = "DDL statements cannot be executed inside a Spanner ReadWrite transaction"
                raise NotSupportedError(msg)
            self._client.update_ddl([uncommented])
            self._rowcount = -1
            return self

        params_json = self._encode_params(params)
        if upper.startswith(("SELECT", "WITH", "GRAPH", "VALUES", "EXPLAIN", "SHOW", "PRAGMA")):
            if self._tx is not None:
                raw = self._tx.query(sql, params_json, self._request_tag)
            else:
                raw = self._client.query(sql, params_json, self._staleness_mode, self._staleness_value)
            cols = raw.get("columns", ())
            self._description = tuple((str(c), "UNKNOWN", None, None, None, None, None) for c in cols)
            self._rows = [tuple(r) for r in raw.get("rows", ())]
            self._rowcount = len(self._rows)
            return self

        if self._tx is not None:
            count = self._tx.execute_dml(sql, params_json, self._request_tag)
        else:
            count = self._client.execute_dml(sql, params_json, self._request_tag, self._transaction_tag)
        self._rowcount = int(count)
        return self

    def executemany(
        self,
        sql: str,
        seq_of_params: Sequence[str | Sequence[Any] | Mapping[str, Any]],
    ) -> "FakeSyncSpannerCursor":
        """Execute a statement once per parameter set and sum affected row counts."""
        if self._closed:
            msg = "Cursor is closed"
            raise InterfaceError(msg)
        total = 0
        for p in seq_of_params:
            self.execute(sql, p)
            total += max(self._rowcount, 0)
        self._rowcount = total
        return self

    def fetchone(self) -> tuple[Any, ...] | None:
        """Fetch the next buffered row or ``None`` when exhausted."""
        if self._index >= len(self._rows):
            return None
        row = self._rows[self._index]
        self._index += 1
        return row

    def fetchmany(self, size: int | None = None) -> list[tuple[Any, ...]]:
        """Fetch up to ``size`` buffered rows, defaulting to ``arraysize``."""
        count = self._arraysize if size is None else size
        if count < 0:
            msg = "fetchmany size must be non-negative"
            raise ProgrammingError(msg)
        if count == 0:
            return []
        end = min(len(self._rows), self._index + count)
        batch = self._rows[self._index : end]
        self._index = end
        return batch

    def fetchall(self) -> list[tuple[Any, ...]]:
        """Fetch all remaining buffered rows."""
        rest = self._rows[self._index :]
        self._index = len(self._rows)
        return rest

    def close(self) -> None:
        """Mark the cursor closed and clear buffered rows and metadata."""
        self._closed = True
        self._rows.clear()
        self._description = None


class FakeAsyncSpannerCursor:
    """Test-only asynchronous PEP 249 cursor wrapping `FakeSyncSpannerCursor`."""

    __slots__ = ("_sync",)

    def __init__(self, sync_cursor: FakeSyncSpannerCursor) -> None:
        self._sync = sync_cursor

    @property
    def description(self) -> tuple[tuple[str, str, None, None, None, None, None], ...] | None:
        """Return PEP 249 column metadata tuples for the active result set."""
        return self._sync.description

    @property
    def rowcount(self) -> int:
        """Return the number of rows returned or affected by the last statement."""
        return self._sync.rowcount

    @property
    def lastrowid(self) -> Any | None:
        """Return ``None`` because Spanner does not expose auto-increment row IDs."""
        return self._sync.lastrowid

    @property
    def arraysize(self) -> int:
        """Return the default batch size used by ``fetchmany``."""
        return self._sync.arraysize

    @arraysize.setter
    def arraysize(self, value: int) -> None:
        self._sync.arraysize = value

    async def execute(
        self,
        sql: str,
        params: str | Sequence[Any] | Mapping[str, Any] = (),
    ) -> "FakeAsyncSpannerCursor":
        """Execute a statement asynchronously via the wrapped synchronous cursor."""
        self._sync.execute(sql, params)
        return self

    async def executemany(
        self,
        sql: str,
        seq_of_params: Sequence[str | Sequence[Any] | Mapping[str, Any]],
    ) -> "FakeAsyncSpannerCursor":
        """Execute a statement for each parameter set asynchronously."""
        self._sync.executemany(sql, seq_of_params)
        return self

    async def fetchone(self) -> tuple[Any, ...] | None:
        """Fetch the next buffered row asynchronously."""
        return self._sync.fetchone()

    async def fetchmany(self, size: int | None = None) -> list[tuple[Any, ...]]:
        """Fetch up to ``size`` buffered rows asynchronously."""
        return self._sync.fetchmany(size)

    async def fetchall(self) -> list[tuple[Any, ...]]:
        """Fetch all remaining buffered rows asynchronously."""
        return self._sync.fetchall()

    async def close(self) -> None:
        """Close the wrapped synchronous cursor asynchronously."""
        self._sync.close()


class FakeSyncReadWriteTransaction:
    """Test-only interactive `ReadWrite` transaction double backed by `FakeSpannerClient`."""

    __slots__ = (
        "_client",
        "_closed",
        "_max_commit_delay_ms",
        "_transaction_id",
    )

    def __init__(
        self,
        client: "FakeSpannerClient",
        transaction_id: bytes,
        *,
        max_commit_delay_ms: int | None = None,
    ) -> None:
        self._client = client
        self._transaction_id = transaction_id
        self._max_commit_delay_ms = max_commit_delay_ms
        self._closed = False

    @property
    def transaction_id(self) -> bytes:
        """Return the synthetic transaction identifier bytes."""
        return self._transaction_id

    def query(
        self,
        sql: str,
        params_json: str | None = None,
        request_tag: str | None = None,
    ) -> dict[str, Any]:
        """Execute a query inside this active transaction double."""
        _ = request_tag
        if self._closed:
            msg = "Transaction is already closed"
            raise RuntimeError(msg)
        with self._client._lock:
            return self._client._query_unlocked(sql, params_json)

    def execute_dml(
        self,
        sql: str,
        params_json: str | None = None,
        request_tag: str | None = None,
    ) -> int:
        """Execute a DML statement inside this active transaction without auto-committing."""
        _ = request_tag
        if self._closed:
            msg = "Transaction is already closed"
            raise RuntimeError(msg)
        with self._client._lock:
            return self._client._execute_dml_unlocked(sql, params_json, commit=False)

    def execute_batch_dml(
        self,
        statements_json: str,
        request_tag: str | None = None,
    ) -> list[int]:
        """Execute a batch of DML statements inside this active transaction without auto-committing."""
        _ = request_tag
        if self._closed:
            msg = "Transaction is already closed"
            raise RuntimeError(msg)
        decoded = decode_json(statements_json) if statements_json else []
        counts: list[int] = []
        with self._client._lock:
            for item in decoded:
                stmt_sql = str(item.get("sql", ""))
                stmt_params = item.get("params")
                params_str = encode_json(stmt_params) if stmt_params is not None else None
                counts.append(self._client._execute_dml_unlocked(stmt_sql, params_str, commit=False))
        return counts

    def commit(self, mutations_json: str | None = None) -> dict[str, Any]:
        """Commit buffered DML and optional mutations atomically against the backing SQLite connection."""
        if self._closed:
            msg = "Transaction is already closed"
            raise RuntimeError(msg)
        with self._client._lock:
            if self._max_commit_delay_ms is not None:
                self._client.last_max_commit_delay_ms = self._max_commit_delay_ms
            count = 0
            if mutations_json:
                count = self._client._apply_mutations_unlocked(mutations_json)
            self._client._conn.commit()
            self._closed = True
            return {
                "commit_timestamp_micros": int(_time.time() * 1_000_000),
                "mutation_count": count,
                "retry_count": 0,
            }

    def rollback(self) -> None:
        """Roll back any uncommitted DML inside the backing SQLite connection."""
        if self._closed:
            return
        with self._client._lock:
            self._client._conn.rollback()
            self._client.tx_rollbacks.append(self._transaction_id)
            self._closed = True

    def cursor(
        self,
        *,
        request_tag: str | None = None,
        param_encoder: Callable[[Any], str | None] | None = None,
    ) -> FakeSyncSpannerCursor:
        """Create a synchronous cursor bound to this transaction double."""
        return FakeSyncSpannerCursor(
            self._client,
            tx=self,
            request_tag=request_tag,
            param_encoder=param_encoder,
        )


class FakeSpannerClient:
    """Test-only in-memory Spanner wire client double for unit testing `SyncSpannerDriver` and `AsyncSpannerDriver`."""

    __slots__ = (
        "_conn",
        "_lock",
        "_tx_counter",
        "begin_tx_calls",
        "cursor_calls",
        "ddl_history",
        "last_max_commit_delay_ms",
        "tx_rollbacks",
    )

    def __init__(self) -> None:
        self._conn = sqlite3.connect(":memory:", check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._lock = threading.RLock()
        self._tx_counter = 0
        self.begin_tx_calls: list[dict[str, Any]] = []
        self.cursor_calls: list[dict[str, Any]] = []
        self.ddl_history: list[str] = []
        self.last_max_commit_delay_ms: int | None = None
        self.tx_rollbacks: list[bytes] = []

    def cursor(
        self,
        *,
        staleness_mode: str = "strong",
        staleness_value: int = 0,
        request_tag: str | None = None,
        transaction_tag: str | None = None,
        param_encoder: Callable[[Any], str | None] | None = None,
        lazy_begin: bool = False,
    ) -> FakeSyncSpannerCursor:
        """Create a synchronous cursor bound to this client double."""
        if lazy_begin:
            msg = "Spanner cursors do not support lazy_begin"
            raise NotSupportedError(msg)
        self.cursor_calls.append(
            {
                "staleness_mode": staleness_mode,
                "staleness_value": staleness_value,
                "request_tag": request_tag,
                "transaction_tag": transaction_tag,
            }
        )
        return FakeSyncSpannerCursor(
            self,
            staleness_mode=staleness_mode,
            staleness_value=staleness_value,
            request_tag=request_tag,
            transaction_tag=transaction_tag,
            param_encoder=param_encoder,
        )

    def begin_read_write_transaction(
        self,
        transaction_tag: str | None = None,
        previous_transaction_id: bytes | None = None,
        exclude_txn_from_change_streams: bool = False,
        max_commit_delay_ms: int | None = None,
    ) -> FakeSyncReadWriteTransaction:
        """Open an interactive read-write transaction handle against the test double."""
        with self._lock:
            self._tx_counter += 1
            tx_id = f"fake-tx-{self._tx_counter}".encode()
            self.begin_tx_calls.append(
                {
                    "transaction_id": tx_id,
                    "transaction_tag": transaction_tag,
                    "previous_transaction_id": previous_transaction_id,
                    "exclude_txn_from_change_streams": exclude_txn_from_change_streams,
                    "max_commit_delay_ms": max_commit_delay_ms,
                }
            )
            return FakeSyncReadWriteTransaction(
                self,
                tx_id,
                max_commit_delay_ms=max_commit_delay_ms,
            )

    def _query_unlocked(self, sql: str, params_json: str | None = None) -> dict[str, Any]:
        info_schema = self._try_information_schema(sql, params_json)
        if info_schema is not None:
            return info_schema
        adapted, args = self._adapt_sql(sql, params_json)
        cur = self._conn.execute(adapted, args)
        col_names = [str(d[0]) for d in (cur.description or ())]
        raw_rows = [[self._decode_cell(v) for v in row] for row in cur.fetchall()]
        return {
            "columns": col_names,
            "rows": raw_rows,
            "row_count_exact": None,
            "row_count_lower_bound": None,
            "read_timestamp_micros": int(_time.time() * 1_000_000),
        }

    def query(
        self,
        sql: str,
        params_json: str | None = None,
        staleness_mode: str = "strong",
        staleness_ms: int = 0,
    ) -> dict[str, Any]:
        """Execute a synchronous query against the test double."""
        _ = (staleness_mode, staleness_ms)
        with self._lock:
            return self._query_unlocked(sql, params_json)

    def _execute_dml_unlocked(self, sql: str, params_json: str | None = None, *, commit: bool = True) -> int:
        adapted, args = self._adapt_sql(sql, params_json)
        cur = self._conn.execute(adapted, args)
        if commit:
            self._conn.commit()
        return max(0, int(cur.rowcount or 0))

    def execute_dml(
        self,
        sql: str,
        params_json: str | None = None,
        request_tag: str | None = None,
        transaction_tag: str | None = None,
    ) -> int:
        """Execute a DML statement against the test double."""
        _ = (request_tag, transaction_tag)
        with self._lock:
            return self._execute_dml_unlocked(sql, params_json, commit=True)

    def execute_batch_dml(
        self,
        statements_json: str,
        request_tag: str | None = None,
        transaction_tag: str | None = None,
    ) -> list[int]:
        """Execute a batch of DML statements against the test double."""
        _ = (request_tag, transaction_tag)
        decoded = decode_json(statements_json) if statements_json else []
        counts: list[int] = []
        with self._lock:
            for item in decoded:
                stmt_sql = str(item.get("sql", ""))
                stmt_params = item.get("params")
                params_str = encode_json(stmt_params) if stmt_params is not None else None
                counts.append(self._execute_dml_unlocked(stmt_sql, params_str, commit=False))
            self._conn.commit()
        return counts

    def execute_partitioned_dml(
        self,
        sql: str,
        params_json: str | None = None,
        exclude_txn_from_change_streams: bool = False,
    ) -> int:
        """Execute Partitioned DML against the test double."""
        _ = exclude_txn_from_change_streams
        return self.execute_dml(sql, params_json)

    def _apply_mutations_unlocked(self, mutations_json: str) -> int:
        decoded = decode_json(mutations_json) if mutations_json else []
        count = 0
        for item in decoded:
            op = str(item.get("op", "insert_or_update")).lower()
            table = str(item.get("table", ""))
            cols = [str(c) for c in item.get("columns", ())]
            vals = item.get("values", ())
            keys = item.get("keys", ())
            all_rows = bool(item.get("all_rows", False))

            if op == "delete":
                if all_rows:
                    self._conn.execute(f"DELETE FROM {table}")
                elif keys:
                    pk_cols = self._primary_key_columns(table)
                    for key_tuple in keys:
                        key_seq = list(key_tuple) if isinstance(key_tuple, list) else [key_tuple]
                        where_clause = " AND ".join(f"{pk} = ?" for pk in pk_cols[: len(key_seq)])
                        self._conn.execute(f"DELETE FROM {table} WHERE {where_clause}", key_seq)
                count += 1
                continue

            if not cols or not vals:
                continue
            placeholders = ", ".join("?" for _ in cols)
            col_list = ", ".join(cols)
            if op == "insert":
                sql = f"INSERT INTO {table} ({col_list}) VALUES ({placeholders})"
                for row in vals:
                    self._conn.execute(sql, [self._coerce_cell(v) for v in row])
                    count += 1
            elif op in {"insert_or_update", "replace"}:
                sql = f"INSERT OR REPLACE INTO {table} ({col_list}) VALUES ({placeholders})"
                for row in vals:
                    self._conn.execute(sql, [self._coerce_cell(v) for v in row])
                    count += 1
            elif op == "update":
                pk_cols = self._primary_key_columns(table)
                non_pk = [c for c in cols if c not in pk_cols] or cols[1:]
                pk_set = [c for c in cols if c in pk_cols] or cols[:1]
                set_clause = ", ".join(f"{c} = ?" for c in non_pk)
                where_clause = " AND ".join(f"{c} = ?" for c in pk_set)
                col_idx = {c: idx for idx, c in enumerate(cols)}
                for row in vals:
                    params = [self._coerce_cell(row[col_idx[c]]) for c in non_pk] + [
                        self._coerce_cell(row[col_idx[c]]) for c in pk_set
                    ]
                    self._conn.execute(f"UPDATE {table} SET {set_clause} WHERE {where_clause}", params)
                    count += 1
        return count

    def apply_mutations(
        self,
        mutations_json: str,
        transaction_tag: str | None = None,
        exclude_txn_from_change_streams: bool = False,
        max_commit_delay_ms: int | None = None,
    ) -> dict[str, Any]:
        """Apply mutations against the test double."""
        _ = (transaction_tag, exclude_txn_from_change_streams)
        self.last_max_commit_delay_ms = max_commit_delay_ms
        with self._lock:
            count = self._apply_mutations_unlocked(mutations_json)
            self._conn.commit()
            return {
                "commit_timestamp_micros": int(_time.time() * 1_000_000),
                "mutation_count": count,
                "retry_count": 0,
            }

    def load_from_arrow(
        self,
        table: str,
        source: Any,
        *,
        columns: Sequence[str] | None = None,
        mutation_mode: str = "insert_or_update",
        transaction_tag: str | None = None,
        exclude_txn_from_change_streams: bool = False,
        max_commit_delay_ms: int | None = None,
    ) -> int:
        """Stream Arrow inputs into the in-memory test double via mutations."""
        rows = SpannerCore.coerce_arrow_to_dicts(source)
        if not rows:
            return 0
        cols = [str(c) for c in columns] if columns is not None else list(rows[0].keys())
        values = [[r.get(c) for c in cols] for r in rows]
        op = mutation_mode.strip().lower()
        if op == "insert":
            mut = Mutation.insert(table, cols, values)
        elif op == "update":
            mut = Mutation.update(table, cols, values)
        elif op == "replace":
            mut = Mutation.replace(table, cols, values)
        else:
            mut = Mutation.insert_or_update(table, cols, values)
        self.apply_mutations(
            encode_json([mut.to_dict()]),
            transaction_tag=transaction_tag,
            exclude_txn_from_change_streams=exclude_txn_from_change_streams,
            max_commit_delay_ms=max_commit_delay_ms,
        )
        return len(rows)

    def batch_write(
        self,
        mutation_groups_json: str,
        exclude_txn_from_change_streams: bool = False,
    ) -> list[dict[str, Any]]:
        """Execute `BatchWrite` mutation groups against the test double."""
        _ = exclude_txn_from_change_streams
        groups = decode_json(mutation_groups_json) if mutation_groups_json else []
        out: list[dict[str, Any]] = []
        for idx, group in enumerate(groups):
            mutations_list = group.get("mutations", ()) if isinstance(group, Mapping) else group
            stats = self.apply_mutations(encode_json(mutations_list))
            out.append(
                {
                    "indexes": [idx],
                    "status_code": 0,
                    "status_message": "OK",
                    "commit_timestamp_micros": stats["commit_timestamp_micros"],
                }
            )
        return out

    def update_ddl(self, statements: Sequence[str]) -> str:
        """Apply Spanner DDL statements against the test double."""
        with self._lock:
            for stmt in statements:
                cleaned = stmt.strip().rstrip(";")
                if not cleaned:
                    continue
                self.ddl_history.append(cleaned)
                upper = cleaned.upper()
                if upper.startswith(
                    ("CREATE PROPERTY GRAPH", "CREATE OR REPLACE PROPERTY GRAPH", "DROP PROPERTY GRAPH")
                ):
                    continue
                if "SEARCH INDEX" in upper or "VECTOR INDEX" in upper or "NULL_FILTERED" in upper:
                    continue
                translated = self._translate_ddl(cleaned)
                if translated:
                    with contextlib.suppress(sqlite3.OperationalError):
                        self._conn.execute(translated)
            self._conn.commit()
        return f"operations/ddl-{len(self.ddl_history)}"

    def partitioned_query(
        self,
        sql: str,
        params_json: str | None = None,
        max_partitions: int = 8,
        data_boost_enabled: bool = True,
        staleness_mode: str = "strong",
        staleness_ms: int = 0,
    ) -> dict[str, Any]:
        """Execute a partitioned query against the test double."""
        _ = (max_partitions, data_boost_enabled)
        return self.query(sql, params_json, staleness_mode, staleness_ms)

    def _try_information_schema(self, sql: str, params_json: str | None) -> dict[str, Any] | None:
        upper = sql.upper()
        params_map = self._decode_params_map(params_json)
        if "INFORMATION_SCHEMA.TABLES" in upper:
            interleave_map: dict[str, tuple[str | None, str | None]] = {}
            for stmt in self.ddl_history:
                m_table = re.search(
                    r"CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?([A-Za-z0-9_]+)",
                    stmt,
                    re.IGNORECASE,
                )
                if not m_table:
                    continue
                tname = m_table.group(1)
                m_interleave = re.search(
                    r"INTERLEAVE\s+IN\s+PARENT\s+([A-Za-z0-9_]+)(?:\s+ON\s+DELETE\s+(CASCADE|NO\s+ACTION))?",
                    stmt,
                    re.IGNORECASE,
                )
                if m_interleave:
                    parent = m_interleave.group(1)
                    action = (m_interleave.group(2) or "NO ACTION").upper()
                    interleave_map[tname] = (parent, action)
                else:
                    interleave_map.setdefault(tname, (None, None))

            cur = self._conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
            )
            table_names = [str(r[0]) for r in cur.fetchall()]
            if "PARENT_TABLE_NAME = @PARENT_TABLE" in upper or "PARENT_TABLE_NAME IS NOT NULL" in upper:
                target_parent = params_map.get("parent_table") or params_map.get("p1")
                rows = []
                for tname in table_names:
                    parent, action = interleave_map.get(tname, (None, None))
                    if parent and (target_parent is None or parent == target_parent):
                        rows.append([tname, parent, action])
                return {
                    "columns": ["table_name", "parent_table_name", "on_delete_action"],
                    "rows": rows,
                }
            rows = []
            for tname in table_names:
                parent, action = interleave_map.get(tname, (None, None))
                rows.append(["", "", tname, "BASE TABLE", parent, action, "COMMITTED"])
            return {
                "columns": [
                    "table_catalog",
                    "table_schema",
                    "table_name",
                    "table_type",
                    "parent_table_name",
                    "on_delete_action",
                    "spanner_state",
                ],
                "rows": rows,
            }

        if "INFORMATION_SCHEMA.COLUMNS" in upper:
            filter_table = str(params_map.get("table_name") or params_map.get("p2") or params_map.get("p1") or "")
            if filter_table:
                target_tables = [filter_table]
            else:
                tbl_cur = self._conn.execute(
                    "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
                )
                target_tables = [str(r[0]) for r in tbl_cur.fetchall()]
            col_rows: list[list[Any]] = []
            for tname in target_tables:
                cur = self._conn.execute(f"PRAGMA table_info({tname})")
                for idx, r in enumerate(cur.fetchall(), start=1):
                    col_rows.append(
                        [
                            tname,
                            str(r["name"]),
                            idx,
                            "NO" if r["notnull"] else "YES",
                            str(r["type"] or "STRING(MAX)"),
                            "NEVER",
                            None,
                        ]
                    )
            return {
                "columns": [
                    "table_name",
                    "column_name",
                    "ordinal_position",
                    "is_nullable",
                    "spanner_type",
                    "is_generated",
                    "generation_expression",
                ],
                "rows": col_rows,
            }

        if "INFORMATION_SCHEMA.INDEXES" in upper:
            table_name = str(params_map.get("table_name") or params_map.get("p2") or params_map.get("p1") or "")
            rows_idx: list[list[Any]] = []
            for stmt in self.ddl_history:
                m = re.search(
                    r"CREATE\s+(UNIQUE\s+)?(NULL_FILTERED\s+)?(VECTOR\s+|SEARCH\s+)?INDEX\s+(?:IF\s+NOT\s+EXISTS\s+)?([A-Za-z0-9_]+)\s+ON\s+([A-Za-z0-9_]+)",
                    stmt,
                    re.IGNORECASE,
                )
                if m and m.group(5).lower() == table_name.lower():
                    idx_type_prefix = (m.group(3) or "").strip().upper()
                    idx_type = f"{idx_type_prefix} INDEX".strip() if idx_type_prefix else "INDEX"
                    rows_idx.append(
                        [table_name, m.group(4), idx_type, None, bool(m.group(1)), bool(m.group(2)), "READ_WRITE"]
                    )
            return {
                "columns": [
                    "table_name",
                    "index_name",
                    "index_type",
                    "parent_table_name",
                    "is_unique",
                    "is_null_filtered",
                    "index_state",
                ],
                "rows": rows_idx,
            }

        if "INFORMATION_SCHEMA.TABLE_CONSTRAINTS" in upper:
            table_name = str(params_map.get("table_name") or params_map.get("p2") or "")
            return {
                "columns": ["constraint_name", "table_name", "constraint_type", "enforced"],
                "rows": [[f"PK_{table_name}", table_name, "PRIMARY KEY", "YES"]],
            }
        return None

    @staticmethod
    def _decode_params_map(params_json: str | None) -> dict[str, Any]:
        if not params_json:
            return {}
        decoded = decode_json(params_json)
        out: dict[str, Any] = {}
        if isinstance(decoded, list):
            for entry in decoded:
                if isinstance(entry, Mapping) and "name" in entry:
                    out[str(entry["name"])] = entry.get("value")
        elif isinstance(decoded, Mapping):
            out.update(decoded)
        return out

    def _adapt_sql(self, sql: str, params_json: str | None) -> tuple[str, list[Any]]:
        cleaned = re.sub(r"@\{[^}]+\}", "", sql)
        cleaned = re.sub(r"\bFOR\s+UPDATE\b", "", cleaned, flags=re.IGNORECASE)
        params_map = self._decode_params_map(params_json)

        unnest_match = re.search(
            r"(\w+)\s+IN\s+UNNEST\(\s*@([A-Za-z_][A-Za-z0-9_]*)\s*\)",
            cleaned,
            flags=re.IGNORECASE,
        )
        if unnest_match:
            col_name = unnest_match.group(1)
            param_key = unnest_match.group(2)
            seq_val = params_map.get(param_key) or []
            if isinstance(seq_val, str):
                seq_val = decode_json(seq_val)
            if not seq_val:
                cleaned = cleaned[: unnest_match.start()] + "1=0" + cleaned[unnest_match.end() :]
            else:
                expanded_keys: list[str] = []
                for idx, item in enumerate(seq_val):
                    sub_key = f"{param_key}_u_{idx}"
                    params_map[sub_key] = item
                    expanded_keys.append(f"@{sub_key}")
                replacement = f"{col_name} IN ({', '.join(expanded_keys)})"
                cleaned = cleaned[: unnest_match.start()] + replacement + cleaned[unnest_match.end() :]

        bound_args: list[Any] = []

        def _replace_named(match: re.Match[str]) -> str:
            name = match.group(1)
            val = params_map.get(name)
            bound_args.append(self._coerce_cell(val))
            return "?"

        rewritten = re.sub(r"@([A-Za-z_][A-Za-z0-9_]*)", _replace_named, cleaned)
        rewritten = re.sub(
            r"\$([0-9]+)",
            lambda m: _replace_named_pg(m, params_map, bound_args, self._coerce_cell),
            rewritten,
        )
        return rewritten, bound_args

    @staticmethod
    def _coerce_cell(val: Any) -> Any:
        if isinstance(val, (dict, list, tuple)):
            return encode_json(val)
        if isinstance(val, bool):
            return 1 if val else 0
        return val

    def close(self) -> None:
        """Close the backing in-memory SQLite connection."""
        with self._lock:
            self._conn.close()

    @staticmethod
    def _decode_cell(val: Any) -> Any:
        if isinstance(val, str) and len(val) >= 2 and val[0] == "[" and val[-1] == "]":
            try:
                return decode_json(val)
            except msgspec.DecodeError:
                return val
        return val

    def _primary_key_columns(self, table: str) -> list[str]:
        cur = self._conn.execute(f"PRAGMA table_info({table})")
        pks = [(int(r["pk"]), str(r["name"])) for r in cur.fetchall() if int(r["pk"]) > 0]
        pks.sort(key=lambda item: item[0])
        if pks:
            return [name for _, name in pks]
        cur2 = self._conn.execute(f"PRAGMA table_info({table})")
        rows = cur2.fetchall()
        return [str(rows[0]["name"])] if rows else ["id"]

    @staticmethod
    def _translate_ddl(ddl: str) -> str:
        s = re.sub(
            r",?\s*INTERLEAVE\s+IN\s+PARENT\s+[A-Za-z0-9_]+(?:\s+ON\s+DELETE\s+(?:CASCADE|NO\s+ACTION))?",
            "",
            ddl,
            flags=re.IGNORECASE,
        )
        s = re.sub(
            r",?\s*ROW\s+DELETION\s+POLICY\s*\(\s*OLDER_THAN\s*\([^)]+\)\s*\)",
            "",
            s,
            flags=re.IGNORECASE,
        )
        s = re.sub(r"\)\s*PRIMARY\s+KEY\s*\(([^)]+)\)", r", PRIMARY KEY (\1))", s, flags=re.IGNORECASE)
        s = re.sub(r"STRING\s*\(\s*(?:MAX|\d+)\s*\)", "TEXT", s, flags=re.IGNORECASE)
        s = re.sub(r"BYTES\s*\(\s*(?:MAX|\d+)\s*\)", "BLOB", s, flags=re.IGNORECASE)
        s = re.sub(
            r"ARRAY\s*<\s*FLOAT(?:32|64)\s*>\s*\(\s*vector_length\s*=>\s*\d+\s*\)", "TEXT", s, flags=re.IGNORECASE
        )
        s = re.sub(r"ARRAY\s*<\s*[^>]+>", "TEXT", s, flags=re.IGNORECASE)
        s = re.sub(r"\bINT64\b", "INTEGER", s, flags=re.IGNORECASE)
        s = re.sub(r"\bFLOAT64\b", "REAL", s, flags=re.IGNORECASE)
        s = re.sub(r"\bFLOAT32\b", "REAL", s, flags=re.IGNORECASE)
        s = re.sub(r"\bBOOL\b", "INTEGER", s, flags=re.IGNORECASE)
        s = re.sub(r"\bJSONB?\b", "TEXT", s, flags=re.IGNORECASE)
        s = re.sub(r"\bTIMESTAMPTZ?\b", "TEXT", s, flags=re.IGNORECASE)
        s = re.sub(
            r"\bTOKENLIST\s+AS\s*\([^)]*\([^)]*\)[^)]*\)\s*(?:HIDDEN)?",
            "TEXT",
            s,
            flags=re.IGNORECASE,
        )
        s = re.sub(r"\bTOKENLIST\b[^,)]*", "TEXT", s, flags=re.IGNORECASE)
        s = re.sub(r"OPTIONS\s*\([^)]*\)", "", s, flags=re.IGNORECASE)
        s = re.sub(r"\bTTL\s+INTERVAL\s+'[^']+'\s+ON\s+[A-Za-z0-9_]+", "", s, flags=re.IGNORECASE)
        return s.strip()


class ClosableFakeSpannerClient(FakeSpannerClient):
    """FakeSpannerClient with a no-op ``close`` so tests can inspect state after close."""

    __slots__ = ()

    def close(self) -> None:
        """Keep the backing SQLite database open when the client is closed."""
        return


class FakeAsyncReadWriteTransaction:
    """Test-only async interactive `ReadWrite` transaction double wrapping `FakeSyncReadWriteTransaction`."""

    __slots__ = ("_sync_tx",)

    def __init__(self, sync_tx: FakeSyncReadWriteTransaction) -> None:
        self._sync_tx = sync_tx

    @property
    def transaction_id(self) -> bytes:
        """Return the synthetic transaction identifier bytes."""
        return self._sync_tx.transaction_id

    async def query(
        self,
        sql: str,
        params_json: str | None = None,
        request_tag: str | None = None,
    ) -> dict[str, Any]:
        """Execute a query asynchronously inside this active transaction double."""
        return self._sync_tx.query(sql, params_json, request_tag)

    async def execute_dml(
        self,
        sql: str,
        params_json: str | None = None,
        request_tag: str | None = None,
    ) -> int:
        """Execute a DML statement asynchronously inside this active transaction double."""
        return self._sync_tx.execute_dml(sql, params_json, request_tag)

    async def execute_batch_dml(
        self,
        statements_json: str,
        request_tag: str | None = None,
    ) -> list[int]:
        """Execute a batch of DML statements asynchronously inside this active transaction double."""
        return self._sync_tx.execute_batch_dml(statements_json, request_tag)

    async def commit(self, mutations_json: str | None = None) -> dict[str, Any]:
        """Commit buffered DML and optional mutations asynchronously."""
        return self._sync_tx.commit(mutations_json)

    async def rollback(self) -> None:
        """Roll back any uncommitted DML asynchronously."""
        self._sync_tx.rollback()

    def cursor(
        self,
        *,
        request_tag: str | None = None,
        param_encoder: Callable[[Any], str | None] | None = None,
    ) -> FakeAsyncSpannerCursor:
        """Create an asynchronous cursor bound to this transaction double."""
        return FakeAsyncSpannerCursor(self._sync_tx.cursor(request_tag=request_tag, param_encoder=param_encoder))


class FakeAsyncSpannerClient:
    """Test-only in-memory Spanner wire client double for unit testing `AsyncSpannerDriver`."""

    __slots__ = ("_sync_client",)

    def __init__(self, sync_client: FakeSpannerClient | None = None) -> None:
        self._sync_client = sync_client if sync_client is not None else FakeSpannerClient()

    @property
    def ddl_history(self) -> list[str]:
        """Return the DDL statement history from the backing sync client."""
        return self._sync_client.ddl_history

    async def begin_read_write_transaction(
        self,
        transaction_tag: str | None = None,
        previous_transaction_id: bytes | None = None,
        exclude_txn_from_change_streams: bool = False,
        max_commit_delay_ms: int | None = None,
    ) -> FakeAsyncReadWriteTransaction:
        """Open an interactive async read-write transaction handle against the backing client."""
        return FakeAsyncReadWriteTransaction(
            self._sync_client.begin_read_write_transaction(
                transaction_tag=transaction_tag,
                previous_transaction_id=previous_transaction_id,
                exclude_txn_from_change_streams=exclude_txn_from_change_streams,
                max_commit_delay_ms=max_commit_delay_ms,
            )
        )

    async def query(
        self,
        sql: str,
        params_json: str | None = None,
        staleness_mode: str = "strong",
        staleness_ms: int = 0,
    ) -> dict[str, Any]:
        """Execute a query asynchronously against the backing sync client."""
        return self._sync_client.query(sql, params_json, staleness_mode, staleness_ms)

    async def execute_dml(
        self,
        sql: str,
        params_json: str | None = None,
        request_tag: str | None = None,
        transaction_tag: str | None = None,
    ) -> int:
        """Execute a DML statement asynchronously against the backing sync client."""
        return self._sync_client.execute_dml(sql, params_json, request_tag, transaction_tag)

    async def execute_batch_dml(
        self,
        statements_json: str,
        request_tag: str | None = None,
        transaction_tag: str | None = None,
    ) -> list[int]:
        """Execute a batch of DML statements asynchronously against the backing sync client."""
        return self._sync_client.execute_batch_dml(statements_json, request_tag, transaction_tag)

    async def execute_partitioned_dml(
        self,
        sql: str,
        params_json: str | None = None,
        exclude_txn_from_change_streams: bool = False,
    ) -> int:
        """Execute Partitioned DML asynchronously against the backing sync client."""
        return self._sync_client.execute_partitioned_dml(sql, params_json, exclude_txn_from_change_streams)

    async def apply_mutations(
        self,
        mutations_json: str,
        transaction_tag: str | None = None,
        exclude_txn_from_change_streams: bool = False,
        max_commit_delay_ms: int | None = None,
    ) -> dict[str, Any]:
        """Apply mutations asynchronously against the backing sync client."""
        return self._sync_client.apply_mutations(
            mutations_json,
            transaction_tag,
            exclude_txn_from_change_streams,
            max_commit_delay_ms,
        )

    async def load_from_arrow(
        self,
        table: str,
        source: Any,
        *,
        columns: Sequence[str] | None = None,
        mutation_mode: str = "insert_or_update",
        transaction_tag: str | None = None,
        exclude_txn_from_change_streams: bool = False,
        max_commit_delay_ms: int | None = None,
    ) -> int:
        """Stream Arrow inputs asynchronously against the backing sync client."""
        return self._sync_client.load_from_arrow(
            table,
            source,
            columns=columns,
            mutation_mode=mutation_mode,
            transaction_tag=transaction_tag,
            exclude_txn_from_change_streams=exclude_txn_from_change_streams,
            max_commit_delay_ms=max_commit_delay_ms,
        )

    async def batch_write(
        self,
        mutation_groups_json: str,
        exclude_txn_from_change_streams: bool = False,
    ) -> list[dict[str, Any]]:
        """Execute BatchWrite mutation groups asynchronously against the backing sync client."""
        return self._sync_client.batch_write(mutation_groups_json, exclude_txn_from_change_streams)

    async def update_ddl(self, statements: Sequence[str]) -> str:
        """Apply Spanner DDL statements asynchronously against the backing sync client."""
        return self._sync_client.update_ddl(statements)

    async def partitioned_query(
        self,
        sql: str,
        params_json: str | None = None,
        max_partitions: int = 8,
        data_boost_enabled: bool = True,
        staleness_mode: str = "strong",
        staleness_ms: int = 0,
    ) -> dict[str, Any]:
        """Execute a partitioned query asynchronously against the backing sync client."""
        return self._sync_client.partitioned_query(
            sql,
            params_json,
            max_partitions,
            data_boost_enabled,
            staleness_mode,
            staleness_ms,
        )

    def cursor(
        self,
        *,
        staleness_mode: str = "strong",
        staleness_value: int = 0,
        request_tag: str | None = None,
        transaction_tag: str | None = None,
        param_encoder: Callable[[Any], str | None] | None = None,
        lazy_begin: bool = False,
    ) -> FakeAsyncSpannerCursor:
        """Create an asynchronous cursor bound to this client double."""
        return FakeAsyncSpannerCursor(
            self._sync_client.cursor(
                staleness_mode=staleness_mode,
                staleness_value=staleness_value,
                request_tag=request_tag,
                transaction_tag=transaction_tag,
                param_encoder=param_encoder,
                lazy_begin=lazy_begin,
            )
        )

    async def close(self) -> None:
        """Close the backing synchronous test double."""
        self._sync_client.close()


class SpannerWireState:
    """Shared state and RPC methods for the in-process `google.spanner.v1.Spanner` gRPC handler."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.sql_requests: list[Any] = []
        self.batch_dml_requests: list[Any] = []
        self.commit_requests: list[Any] = []
        self.ddl_requests: list[list[str]] = []
        self.rpc_count: int = 0
        self.delay_event: threading.Event | None = None
        self.entered_delay: threading.Event | None = None
        self._session_name = "projects/p/instances/i/databases/d/sessions/mux-1"
        self._grpc: Any = importlib.import_module("grpc")
        self._spanner_pb: Any = importlib.import_module("google.cloud.spanner_v1.types")
        self._empty_pb2: Any = importlib.import_module("google.protobuf.empty_pb2")
        self._struct_pb2: Any = importlib.import_module("google.protobuf.struct_pb2")
        self._timestamp_pb2: Any = importlib.import_module("google.protobuf.timestamp_pb2")
        self._status_pb2: Any = importlib.import_module("google.rpc.status_pb2")

    def _record_rpc(self) -> None:
        with self.lock:
            self.rpc_count += 1

    def _create_session(self, request_bytes: bytes, context: Any) -> bytes:
        _ = (request_bytes, context)
        self._record_rpc()
        pb = self._spanner_pb
        return bytes(pb.Session.serialize(pb.Session(name=self._session_name, multiplexed=True)))

    def _batch_create_sessions(self, request_bytes: bytes, context: Any) -> bytes:
        _ = (request_bytes, context)
        self._record_rpc()
        pb = self._spanner_pb
        resp = pb.BatchCreateSessionsResponse(session=[pb.Session(name=self._session_name, multiplexed=True)])
        return bytes(pb.BatchCreateSessionsResponse.serialize(resp))

    def _begin_transaction(self, request_bytes: bytes, context: Any) -> bytes:
        _ = (request_bytes, context)
        self._record_rpc()
        pb = self._spanner_pb
        return bytes(pb.Transaction.serialize(pb.Transaction(id=b"tx-wire-1")))

    def _commit(self, request_bytes: bytes, context: Any) -> bytes:
        _ = context
        self._record_rpc()
        pb = self._spanner_pb
        req = pb.CommitRequest.deserialize(request_bytes)
        with self.lock:
            self.commit_requests.append(req)
        resp = pb.CommitResponse(commit_timestamp=self._timestamp_pb2.Timestamp(seconds=1_700_000_000))
        return bytes(pb.CommitResponse.serialize(resp))

    def _rollback(self, request_bytes: bytes, context: Any) -> bytes:
        _ = (request_bytes, context)
        self._record_rpc()
        return bytes(self._empty_pb2.Empty().SerializeToString())

    def _handle_sql_common(self, req: Any, context: Any) -> tuple[Any, list[Any], int | None]:
        self._record_rpc()
        pb = self._spanner_pb
        with self.lock:
            self.sql_requests.append(req)
            delay_event = self.delay_event
            entered_delay = self.entered_delay

        if "SLOW_WAIT" in req.sql and delay_event is not None:
            if entered_delay is not None:
                entered_delay.set()
            delay_event.wait(timeout=5.0)

        upper = req.sql.upper()
        if "DUPLICATE" in upper:
            context.abort(self._grpc.StatusCode.ALREADY_EXISTS, "Duplicate key violation")

        if "THEN RETURN" in upper:
            meta = pb.ResultSetMetadata(
                row_type=pb.StructType(
                    fields=[
                        pb.StructType.Field(
                            name="id",
                            type_=pb.Type(code=pb.TypeCode.INT64),
                        )
                    ]
                )
            )
            return meta, [self._struct_pb2.Value(string_value="1")], 1

        if upper.startswith(("UPDATE", "INSERT", "DELETE")):
            return None, [], 2 if upper.startswith("UPDATE") else 1

        if "MULTI_ROWS" in upper:
            meta = pb.ResultSetMetadata(
                row_type=pb.StructType(
                    fields=[
                        pb.StructType.Field(
                            name="n",
                            type_=pb.Type(code=pb.TypeCode.INT64),
                        )
                    ]
                )
            )
            return meta, [self._struct_pb2.Value(string_value=str(i)) for i in (1, 2, 3, 4, 5)], None

        if "EMPTY_ROWS" in upper:
            meta = pb.ResultSetMetadata(
                row_type=pb.StructType(
                    fields=[
                        pb.StructType.Field(
                            name="a",
                            type_=pb.Type(code=pb.TypeCode.INT64),
                        )
                    ]
                )
            )
            return meta, [], None

        a_val = "1"
        if req.params and "a" in req.params:
            a_val = str(req.params["a"])
        meta = pb.ResultSetMetadata(
            row_type=pb.StructType(
                fields=[
                    pb.StructType.Field(
                        name="a",
                        type_=pb.Type(code=pb.TypeCode.INT64),
                    ),
                    pb.StructType.Field(
                        name="b",
                        type_=pb.Type(code=pb.TypeCode.STRING),
                    ),
                ]
            )
        )
        return (
            meta,
            [self._struct_pb2.Value(string_value=a_val), self._struct_pb2.Value(string_value="x")],
            None,
        )

    def _execute_streaming_sql(self, request_bytes: bytes, context: Any) -> Any:
        pb = self._spanner_pb
        req = pb.ExecuteSqlRequest.deserialize(request_bytes)
        meta, values, row_count_exact = self._handle_sql_common(req, context)
        stats = pb.ResultSetStats(row_count_exact=row_count_exact) if row_count_exact is not None else None
        chunk = pb.PartialResultSet(
            metadata=meta,
            stats=stats,
        )
        chunk._pb.values.extend(values)
        yield bytes(pb.PartialResultSet.serialize(chunk))

    def _execute_sql(self, request_bytes: bytes, context: Any) -> bytes:
        pb = self._spanner_pb
        req = pb.ExecuteSqlRequest.deserialize(request_bytes)
        meta, values, row_count_exact = self._handle_sql_common(req, context)
        if meta is None:
            meta = pb.ResultSetMetadata(transaction=pb.Transaction(id=b"tx-inline-1"))
        else:
            meta.transaction = pb.Transaction(id=b"tx-inline-1")
        stats = pb.ResultSetStats(row_count_exact=row_count_exact) if row_count_exact is not None else None
        rs = pb.ResultSet(metadata=meta, stats=stats)
        if values:
            rs._pb.rows.add(values=values)
        return bytes(pb.ResultSet.serialize(rs))

    def _execute_batch_dml(self, request_bytes: bytes, context: Any) -> bytes:
        _ = context
        self._record_rpc()
        pb = self._spanner_pb
        req = pb.ExecuteBatchDmlRequest.deserialize(request_bytes)
        with self.lock:
            self.batch_dml_requests.append(req)
        result_sets = [
            pb.ResultSet(
                metadata=pb.ResultSetMetadata(transaction=pb.Transaction(id=b"tx-batch-1")),
                stats=pb.ResultSetStats(row_count_exact=1),
            )
            for _ in req.statements
        ]
        resp = pb.ExecuteBatchDmlResponse(
            result_sets=result_sets,
            status=self._status_pb2.Status(code=0),
        )
        return bytes(pb.ExecuteBatchDmlResponse.serialize(resp))

    def service(self, handler_call_details: Any) -> Any:
        """Route Spanner v1 gRPC methods to the in-process handlers."""
        method = handler_call_details.method
        if method == "/google.spanner.v1.Spanner/CreateSession":
            return self._grpc.unary_unary_rpc_method_handler(self._create_session)
        if method == "/google.spanner.v1.Spanner/BatchCreateSessions":
            return self._grpc.unary_unary_rpc_method_handler(self._batch_create_sessions)
        if method == "/google.spanner.v1.Spanner/BeginTransaction":
            return self._grpc.unary_unary_rpc_method_handler(self._begin_transaction)
        if method == "/google.spanner.v1.Spanner/ExecuteStreamingSql":
            return self._grpc.unary_stream_rpc_method_handler(self._execute_streaming_sql)
        if method == "/google.spanner.v1.Spanner/ExecuteSql":
            return self._grpc.unary_unary_rpc_method_handler(self._execute_sql)
        if method == "/google.spanner.v1.Spanner/ExecuteBatchDml":
            return self._grpc.unary_unary_rpc_method_handler(self._execute_batch_dml)
        if method == "/google.spanner.v1.Spanner/Commit":
            return self._grpc.unary_unary_rpc_method_handler(self._commit)
        if method == "/google.spanner.v1.Spanner/Rollback":
            return self._grpc.unary_unary_rpc_method_handler(self._rollback)
        return None


@contextlib.contextmanager
def in_process_spanner_wire_server(*, track_lazy: bool = False) -> Any:
    """Start an in-process Spanner gRPC data server and REST admin DDL server.

    Args:
        track_lazy: When ``True``, wrap ``BeginTransaction``, ``Rollback``, and streaming SQL
            handlers to record begin/rollback requests and emit inline transaction metadata,
            yielding a 4-tuple ending in the tracking dictionary.
    """
    grpc_mod: Any = pytest.importorskip("grpc")
    pytest.importorskip("google.cloud.spanner_v1.types")
    rpc_handler = SpannerWireState()
    tracked: dict[str, list[Any]] | None = None
    if track_lazy:
        tracked = {
            "begin_requests": [],
            "rollback_requests": [],
        }
        orig_begin = rpc_handler._begin_transaction
        orig_rollback = rpc_handler._rollback
        orig_streaming = rpc_handler._execute_streaming_sql

        def _wrapped_begin(request_bytes: bytes, context: Any) -> bytes:
            req = rpc_handler._spanner_pb.BeginTransactionRequest.deserialize(request_bytes)
            with rpc_handler.lock:
                tracked["begin_requests"].append(req)
            return bytes(orig_begin(request_bytes, context))

        def _wrapped_rollback(request_bytes: bytes, context: Any) -> bytes:
            req = rpc_handler._spanner_pb.RollbackRequest.deserialize(request_bytes)
            with rpc_handler.lock:
                tracked["rollback_requests"].append(req)
            return bytes(orig_rollback(request_bytes, context))

        def _wrapped_streaming(request_bytes: bytes, context: Any) -> Any:
            pb = rpc_handler._spanner_pb
            req = pb.ExecuteSqlRequest.deserialize(request_bytes)
            selector = req.transaction._pb.WhichOneof("selector")
            if selector != "begin":
                yield from orig_streaming(request_bytes, context)
                return
            meta, values, row_count_exact = rpc_handler._handle_sql_common(req, context)
            if meta is None:
                meta = pb.ResultSetMetadata(transaction=pb.Transaction(id=b"tx-stream-1"))
            else:
                meta.transaction = pb.Transaction(id=b"tx-stream-1")
            stats = pb.ResultSetStats(row_count_exact=row_count_exact) if row_count_exact is not None else None
            chunk = pb.PartialResultSet(metadata=meta, stats=stats)
            chunk._pb.values.extend(values)
            yield bytes(pb.PartialResultSet.serialize(chunk))

        handler_any: Any = rpc_handler
        handler_any._begin_transaction = _wrapped_begin
        handler_any._rollback = _wrapped_rollback
        handler_any._execute_streaming_sql = _wrapped_streaming

    grpc_server = grpc_mod.server(ThreadPoolExecutor(max_workers=4))
    grpc_server.add_generic_rpc_handlers((rpc_handler,))
    grpc_port = grpc_server.add_insecure_port("127.0.0.1:0")
    grpc_server.start()

    class _AdminHandler(BaseHTTPRequestHandler):
        def do_PATCH(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            body = self.rfile.read(length) if length > 0 else b"{}"
            payload = decode_json(body)
            statements = list(payload.get("statements", []))
            with rpc_handler.lock:
                rpc_handler.ddl_requests.append(statements)
                rpc_handler.rpc_count += 1
            response_bytes = encode_json({"name": "operations/op-ddl-1", "done": True, "response": {}}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(response_bytes)))
            self.end_headers()
            self.wfile.write(response_bytes)

        def log_message(self, format: str, *args: Any) -> None:
            _ = (format, args)

    admin_server = ThreadingHTTPServer(("127.0.0.1", 0), _AdminHandler)
    admin_port = admin_server.server_address[1]
    admin_thread = threading.Thread(
        target=admin_server.serve_forever,
        kwargs={"poll_interval": 0.01},
        daemon=True,
    )
    admin_thread.start()

    try:
        with patch.dict(
            os.environ,
            {"NO_PROXY": "127.0.0.1,localhost", "no_proxy": "127.0.0.1,localhost"},
            clear=False,
        ):
            if tracked is not None:
                yield (
                    f"http://127.0.0.1:{grpc_port}",
                    f"http://127.0.0.1:{admin_port}",
                    rpc_handler,
                    tracked,
                )
            else:
                yield (
                    f"http://127.0.0.1:{grpc_port}",
                    f"http://127.0.0.1:{admin_port}",
                    rpc_handler,
                )
    finally:
        grpc_server.stop(grace=0)
        admin_server.shutdown()
        admin_server.server_close()
        admin_thread.join(timeout=2.0)
