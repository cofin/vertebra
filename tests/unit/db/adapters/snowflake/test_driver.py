"""Unit tests for SyncSnowflakeDriver, AsyncSnowflakeDriver, SnowflakeCore, and gated native loopback."""

import sys
import threading
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, date, datetime, time, timedelta, timezone
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Any, Literal

import msgspec
import pyarrow as pa
import pytest

from vertebra._vertebra import InterfaceError, NotFoundError, NotSupportedError
from vertebra.db.adapters.snowflake import (
    AsyncSnowflakeDriver,
    AsyncSnowflakePipeline,
    SnowflakeConfig,
    SnowflakeCore,
    SyncSnowflakeDriver,
    SyncSnowflakePipeline,
)
from vertebra.db.arrow import ArrowCursor
from vertebra.typing import MissingDependencyError
from vertebra.utils.serializers import decode_json, encode_json


class _UserRow(msgspec.Struct, frozen=True):
    id: int
    name: str


class _FakeSyncSnowflakeCursor:
    """In-memory PEP 249 cursor test double matching SyncSnowflakeCursorProtocol."""

    def __init__(
        self,
        client: "_FakeSyncSnowflakeClient",
        param_encoder: Callable[[str, Any], tuple[str, str | None]] | None = None,
    ) -> None:
        self._client = client
        self._param_encoder = param_encoder
        self._rows: list[tuple[Any, ...]] = []
        self._pos = 0
        self._description: tuple[tuple[str, str, None, None, None, None, bool | None], ...] | None = None
        self._rowcount = -1
        self._closed = False
        self._statement_handle: str | None = None
        self._query_metadata: Mapping[str, Any] | None = None
        self.arraysize = 100

    @property
    def description(self) -> tuple[tuple[str, str, None, None, None, None, bool | None], ...] | None:
        return self._description

    @property
    def rowcount(self) -> int:
        return self._rowcount

    @property
    def lastrowid(self) -> int | None:
        return None

    @property
    def query_metadata(self) -> Mapping[str, Any] | None:
        return self._query_metadata

    @property
    def statement_handle(self) -> str | None:
        return self._statement_handle

    @property
    def closed(self) -> bool:
        return self._closed

    def execute(
        self,
        sql: str,
        params: str | Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> "_FakeSyncSnowflakeCursor":
        encoded_sql = sql
        encoded_params = None
        if self._param_encoder is not None:
            encoded_sql, encoded_params = self._param_encoder(sql, params)
        res = self._client.query(encoded_sql, parameters_json=encoded_params)
        self._rows = list(res["rows"])
        self._pos = 0
        self._description = tuple(
            (str(col["name"]), str(col["type_name"]), None, None, None, None, bool(col["nullable"]))
            for col in res["schema"]
        )
        self._rowcount = len(self._rows)
        self._query_metadata = res["metadata"]
        self._statement_handle = res["metadata"]["statement_handle"]
        return self

    def executemany(
        self,
        sql: str,
        seq_of_params: Sequence[str | Sequence[Any] | Mapping[str, Any]],
    ) -> "_FakeSyncSnowflakeCursor":
        total = 0
        for params in seq_of_params:
            self.execute(sql, params)
            total += max(0, self._rowcount)
        self._rowcount = total
        return self

    def fetchone(self) -> tuple[Any, ...] | None:
        if self._pos >= len(self._rows):
            return None
        row = self._rows[self._pos]
        self._pos += 1
        return row

    def fetchmany(self, size: int | None = None) -> list[tuple[Any, ...]]:
        count = self.arraysize if size is None else size
        batch = self._rows[self._pos : self._pos + count]
        self._pos += len(batch)
        return batch

    def fetchall(self) -> list[tuple[Any, ...]]:
        rest = self._rows[self._pos :]
        self._pos = len(self._rows)
        return rest

    def cancel(self) -> None:
        self._client.cancel(self._statement_handle)

    def close(self) -> None:
        self._closed = True
        self._rows = []

    def __enter__(self) -> "_FakeSyncSnowflakeCursor":
        return self

    def __exit__(self, exc_type: object = None, exc_val: object = None, exc_tb: object = None) -> Literal[False]:
        _ = (exc_type, exc_val, exc_tb)
        self.close()
        return False

    def __iter__(self) -> "_FakeSyncSnowflakeCursor":
        return self

    def __next__(self) -> tuple[Any, ...]:
        row = self.fetchone()
        if row is None:
            raise StopIteration
        return row


class _FakeSyncSnowflakeClient:
    """In-memory synchronous Snowflake client test double."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, str, str | None, dict[str, Any]]] = []
        self.cancelled: list[str | None] = []
        self.closed_flag = False
        self.lease_released = False
        self._release: Callable[[], None] | None = None
        self.next_result: dict[str, Any] = {
            "columns": ["id", "name"],
            "schema": [
                {
                    "name": "id",
                    "type_name": "FIXED",
                    "scale": 0,
                    "precision": 38,
                    "length": None,
                    "byte_length": None,
                    "nullable": False,
                    "database": "DB",
                    "schema": "PUBLIC",
                    "table": "USERS",
                },
                {
                    "name": "name",
                    "type_name": "TEXT",
                    "scale": None,
                    "precision": None,
                    "length": 255,
                    "byte_length": 255,
                    "nullable": True,
                    "database": "DB",
                    "schema": "PUBLIC",
                    "table": "USERS",
                },
            ],
            "rows": [(1, "Ada"), (2, "Grace")],
            "metadata": {
                "statement_handle": "stmt-handle-1",
                "total_rows": 2,
                "format": "arrow",
                "partition_count": 1,
                "num_dml_affected_rows": None,
                "sql_state": "00000",
            },
        }
        self.dml_rowcount = 3

    def query(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        warehouse: str | None = None,
        role: str | None = None,
        database: str | None = None,
        schema: str | None = None,
        wait_timeout_secs: int | None = None,
        query_timeout_ms: int | None = None,
    ) -> Mapping[str, Any]:
        self.calls.append(
            (
                "query",
                sql,
                parameters_json,
                {
                    "warehouse": warehouse,
                    "role": role,
                    "database": database,
                    "schema": schema,
                    "wait_timeout_secs": wait_timeout_secs,
                    "query_timeout_ms": query_timeout_ms,
                },
            )
        )
        return self.next_result

    def query_arrow(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        warehouse: str | None = None,
        role: str | None = None,
        database: str | None = None,
        schema: str | None = None,
        wait_timeout_secs: int | None = None,
        query_timeout_ms: int | None = None,
        threshold_rows: int | None = None,
    ) -> ArrowCursor:
        self.calls.append(
            (
                "query_arrow",
                sql,
                parameters_json,
                {"warehouse": warehouse, "threshold_rows": threshold_rows},
            )
        )
        return ArrowCursor.from_rows(self.next_result["rows"], self.next_result["columns"], threshold_rows=100_000)

    def fetch_rows(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        warehouse: str | None = None,
        role: str | None = None,
        database: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
    ) -> list[tuple[Any, ...]]:
        self.calls.append(("fetch_rows", sql, parameters_json, {"warehouse": warehouse}))
        return list(self.next_result["rows"])

    def fetch_dicts(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        warehouse: str | None = None,
        role: str | None = None,
        database: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
    ) -> list[dict[str, Any]]:
        self.calls.append(("fetch_dicts", sql, parameters_json, {"warehouse": warehouse}))
        cols = self.next_result["columns"]
        return [dict(zip(cols, row, strict=True)) for row in self.next_result["rows"]]

    def fetch_value(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        warehouse: str | None = None,
        role: str | None = None,
        database: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
    ) -> Any:
        self.calls.append(("fetch_value", sql, parameters_json, {"warehouse": warehouse}))
        rows = self.next_result["rows"]
        return rows[0][0] if rows else None

    def execute_dml(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        warehouse: str | None = None,
        role: str | None = None,
        database: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
    ) -> tuple[int, Any]:
        self.calls.append(
            (
                "execute_dml",
                sql,
                parameters_json,
                {"warehouse": warehouse, "role": role, "database": database, "schema": schema},
            )
        )
        return self.dml_rowcount, None

    def ping(self) -> bool:
        self.calls.append(("ping", "SELECT 1", None, {}))
        return not self.closed_flag

    def cancel(self, statement_handle: str | None = None) -> None:
        self.cancelled.append(statement_handle)

    def attach_lease(self, release: Callable[[], None]) -> None:
        self._release = release

    def cursor(
        self,
        *,
        warehouse: str | None = None,
        role: str | None = None,
        database: str | None = None,
        schema: str | None = None,
        wait_timeout_secs: int | None = None,
        query_timeout_ms: int | None = None,
        param_encoder: Callable[[str, Any], tuple[str, str | None]] | None = None,
        lazy_begin: bool = False,
    ) -> _FakeSyncSnowflakeCursor:
        _ = (warehouse, role, database, schema, wait_timeout_secs, query_timeout_ms, lazy_begin)
        return _FakeSyncSnowflakeCursor(self, param_encoder=param_encoder)

    def close(self) -> None:
        self.closed_flag = True
        if self._release is not None:
            self._release()
            self.lease_released = True


class _FakeAsyncSnowflakeCursor:
    """In-memory async PEP 249 cursor wrapping _FakeSyncSnowflakeCursor."""

    def __init__(self, inner: _FakeSyncSnowflakeCursor) -> None:
        self._inner = inner
        self.arraysize: int = inner.arraysize

    @property
    def description(self) -> tuple[tuple[str, str, None, None, None, None, bool | None], ...] | None:
        return self._inner.description

    @property
    def rowcount(self) -> int:
        return self._inner.rowcount

    @property
    def lastrowid(self) -> int | None:
        return self._inner.lastrowid

    @property
    def query_metadata(self) -> Mapping[str, Any] | None:
        return self._inner.query_metadata

    @property
    def statement_handle(self) -> str | None:
        return self._inner.statement_handle

    @property
    def closed(self) -> bool:
        return self._inner.closed

    async def execute(
        self,
        sql: str,
        params: str | Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> "_FakeAsyncSnowflakeCursor":
        self._inner.execute(sql, params)
        return self

    async def executemany(
        self,
        sql: str,
        seq_of_params: Sequence[str | Sequence[Any] | Mapping[str, Any]],
    ) -> "_FakeAsyncSnowflakeCursor":
        self._inner.executemany(sql, seq_of_params)
        return self

    async def fetchone(self) -> tuple[Any, ...] | None:
        return self._inner.fetchone()

    async def fetchmany(self, size: int | None = None) -> list[tuple[Any, ...]]:
        return self._inner.fetchmany(size)

    async def fetchall(self) -> list[tuple[Any, ...]]:
        return self._inner.fetchall()

    async def cancel(self) -> None:
        self._inner.cancel()

    async def close(self) -> None:
        self._inner.close()

    async def __aenter__(self) -> "_FakeAsyncSnowflakeCursor":
        return self

    async def __aexit__(
        self,
        exc_type: object = None,
        exc_val: object = None,
        exc_tb: object = None,
    ) -> Literal[False]:
        _ = (exc_type, exc_val, exc_tb)
        await self.close()
        return False

    def __aiter__(self) -> "_FakeAsyncSnowflakeCursor":
        return self

    async def __anext__(self) -> tuple[Any, ...]:
        row = self._inner.fetchone()
        if row is None:
            raise StopAsyncIteration
        return row


class _FakeAsyncSnowflakeClient:
    """In-memory asynchronous Snowflake client test double."""

    def __init__(self) -> None:
        self.inner = _FakeSyncSnowflakeClient()

    async def query(self, sql: str, **kwargs: Any) -> Mapping[str, Any]:
        return self.inner.query(sql, **kwargs)

    async def query_arrow(self, sql: str, **kwargs: Any) -> ArrowCursor:
        return self.inner.query_arrow(sql, **kwargs)

    async def fetch_rows(self, sql: str, **kwargs: Any) -> list[tuple[Any, ...]]:
        return self.inner.fetch_rows(sql, **kwargs)

    async def fetch_dicts(self, sql: str, **kwargs: Any) -> list[dict[str, Any]]:
        return self.inner.fetch_dicts(sql, **kwargs)

    async def fetch_value(self, sql: str, **kwargs: Any) -> Any:
        return self.inner.fetch_value(sql, **kwargs)

    async def execute_dml(self, sql: str, **kwargs: Any) -> tuple[int, Any]:
        return self.inner.execute_dml(sql, **kwargs)

    async def ping(self) -> bool:
        return self.inner.ping()

    async def cancel(self, statement_handle: str | None = None) -> None:
        self.inner.cancel(statement_handle)

    def attach_lease(self, release: Callable[[], None]) -> None:
        self.inner.attach_lease(release)

    def cursor(
        self,
        *,
        warehouse: str | None = None,
        role: str | None = None,
        database: str | None = None,
        schema: str | None = None,
        wait_timeout_secs: int | None = None,
        query_timeout_ms: int | None = None,
        param_encoder: Callable[[str, Any], tuple[str, str | None]] | None = None,
        lazy_begin: bool = False,
    ) -> _FakeAsyncSnowflakeCursor:
        return _FakeAsyncSnowflakeCursor(
            self.inner.cursor(
                warehouse=warehouse,
                role=role,
                database=database,
                schema=schema,
                wait_timeout_secs=wait_timeout_secs,
                query_timeout_ms=query_timeout_ms,
                param_encoder=param_encoder,
                lazy_begin=lazy_begin,
            )
        )

    async def close(self) -> None:
        self.inner.close()


def _in_tx(driver: Any) -> bool:
    """Read ``driver.in_transaction`` without static type narrowing across mutations."""
    return bool(driver.in_transaction)


def test_snowflake_core_encode_parameters_json_all_types() -> None:
    """Verify SnowflakeCore.encode_parameters_json encodes every Snowflake binding type accurately."""
    assert SnowflakeCore.encode_parameters_json(None) is None
    assert SnowflakeCore.encode_parameters_json([]) is None
    assert SnowflakeCore.encode_parameters_json({}) is None
    assert SnowflakeCore.encode_parameters_json('[{"name":"1","type":"FIXED","value":"1"}]') == (
        '[{"name":"1","type":"FIXED","value":"1"}]'
    )

    positional = SnowflakeCore.encode_parameters_json(
        [
            42,
            Decimal("12.34"),
            3.5,
            True,
            False,
            "hello",
            None,
            b"\xde\xad",
            date(2026, 4, 1),
            time(12, 30, 45, 500_000),
            datetime(2026, 4, 1, 8, 15, 0),
            datetime(2026, 4, 1, 8, 15, 0, tzinfo=timezone(timedelta(hours=2))),
            {"k": 1},
            [1, 2],
            ("a", "b"),
        ]
    )
    assert positional is not None
    decoded_pos = decode_json(positional)
    expected_date_ms = str((date(2026, 4, 1) - date(1970, 1, 1)).days * 86_400_000)
    expected_time_ns = str((12 * 3600 + 30 * 60 + 45) * 1_000_000_000 + 500_000_000)
    expected_ntz_ns = str(int((datetime(2026, 4, 1, 8, 15, 0) - datetime(1970, 1, 1)).total_seconds()) * 1_000_000_000)
    tz_dt = datetime(2026, 4, 1, 8, 15, 0, tzinfo=timezone(timedelta(hours=2)))
    expected_tz_utc_ns = int((tz_dt.astimezone(UTC) - datetime(1970, 1, 1, tzinfo=UTC)).total_seconds()) * 1_000_000_000
    assert decoded_pos == [
        {"name": "1", "type": "FIXED", "value": "42"},
        {"name": "2", "type": "FIXED", "value": "12.34"},
        {"name": "3", "type": "REAL", "value": "3.5"},
        {"name": "4", "type": "BOOLEAN", "value": "true"},
        {"name": "5", "type": "BOOLEAN", "value": "false"},
        {"name": "6", "type": "TEXT", "value": "hello"},
        {"name": "7", "type": "TEXT", "value": None},
        {"name": "8", "type": "BINARY", "value": "dead"},
        {"name": "9", "type": "DATE", "value": expected_date_ms},
        {"name": "10", "type": "TIME", "value": expected_time_ns},
        {"name": "11", "type": "TIMESTAMP_NTZ", "value": expected_ntz_ns},
        {"name": "12", "type": "TIMESTAMP_TZ", "value": f"{expected_tz_utc_ns} 1560"},
        {"name": "13", "type": "TEXT", "value": '{"k":1}'},
        {"name": "14", "type": "TEXT", "value": "[1,2]"},
        {"name": "15", "type": "TEXT", "value": '["a","b"]'},
    ]

    named = SnowflakeCore.encode_parameters_json({":id": 7, "label": "ok"})
    assert named is not None
    assert decode_json(named) == [
        {"name": "id", "type": "FIXED", "value": "7"},
        {"name": "label", "type": "TEXT", "value": "ok"},
    ]


def test_snowflake_core_load_native_module_missing_dependency(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify load_native_module raises MissingDependencyError mentioning vertebra-core[snowflake] when absent."""
    monkeypatch.setitem(sys.modules, "vertebra.db.adapters.snowflake._native", None)
    with pytest.raises(MissingDependencyError, match=r"vertebra-core\[snowflake\]"):
        SnowflakeCore.load_native_module()


def test_sync_snowflake_driver_surface_transactions_arrow_and_pipeline() -> None:
    """Verify SyncSnowflakeDriver query, DML, Arrow, cursor, transaction, pipeline, cancel, and close behavior."""
    fake = _FakeSyncSnowflakeClient()
    cfg = SnowflakeConfig(account="xy12345", user="alice", token="pat-1", warehouse="WH")
    driver = SyncSnowflakeDriver(cfg, client=fake)

    assert driver.dialect == "snowflake"
    assert driver.dialect_tag == 17
    assert driver.connect() is driver
    assert driver.ping() is True

    rows = driver.select("SELECT id, name FROM users WHERE id >= ?", [1])
    assert rows == [{"id": 1, "name": "Ada"}, {"id": 2, "name": "Grace"}]
    assert driver.select_one("SELECT id, name FROM users", schema_type=_UserRow) == _UserRow(id=1, name="Ada")
    assert driver.select_value("SELECT id FROM users") == 1
    assert driver.execute_tuples("SELECT id, name FROM users") == [(1, "Ada"), (2, "Grace")]
    assert driver.fetch_rows("SELECT id, name FROM users") == [(1, "Ada"), (2, "Grace")]
    assert driver.fetch_dicts("SELECT id, name FROM users") == [{"id": 1, "name": "Ada"}, {"id": 2, "name": "Grace"}]
    assert driver.fetch_value("SELECT id FROM users") == 1

    assert driver.execute("INSERT INTO users VALUES (?, ?)", [3, "Linus"]) == 3
    assert driver.execute_dml("UPDATE users SET name = ?", ["Bob"]) == (3, None)
    assert driver.execute_many("INSERT INTO users VALUES (?)", [[10], [11]]) == 6

    arrow_cur = driver.select_to_arrow("SELECT id, name FROM users")
    assert arrow_cur.to_pylist() == [{"id": 1, "name": "Ada"}, {"id": 2, "name": "Grace"}]
    batches = list(driver.stream_arrow_batches("SELECT id, name FROM users", batch_size=1))
    assert len(batches) == 2

    tbl = pa.table({"id": [10, 20], "name": ["x", "y"]})
    loaded = driver.load_from_arrow("analytics.users", tbl, batch_size=1)
    assert loaded == 2
    insert_calls = [call for call in fake.calls if call[1].startswith("INSERT INTO analytics.users")]
    assert len(insert_calls) == 2

    with driver.cursor() as cur:
        cur.execute("SELECT id, name FROM users WHERE id = ?", [1])
        assert cur.fetchone() == (1, "Ada")
        assert cur.fetchall() == [(2, "Grace")]
        assert cur.statement_handle == "stmt-handle-1"

    with driver.pipeline() as pipe:
        assert isinstance(pipe, SyncSnowflakePipeline)
        pipe.select("SELECT id, name FROM users")
        pipe.execute("DELETE FROM users WHERE id = ?", [99])
        pipe_results = pipe.results()
    assert pipe_results[0] == [{"id": 1, "name": "Ada"}, {"id": 2, "name": "Grace"}]
    assert pipe_results[1] == 3

    with pytest.raises(NotSupportedError, match="stateless per HTTP request"):
        driver.begin()
    assert _in_tx(driver) is False
    driver.commit()
    driver.rollback()
    assert _in_tx(driver) is False

    driver.cancel("stmt-handle-1")
    assert fake.cancelled == ["stmt-handle-1"]
    driver.close()
    assert driver.closed is True
    assert fake.closed_flag is True

    with pytest.raises(InterfaceError, match="closed"):
        driver.ping()


async def test_async_snowflake_driver_surface_transactions_arrow_and_pipeline() -> None:
    """Verify AsyncSnowflakeDriver query, DML, Arrow, cursor, transaction, pipeline, cancel, and aclose behavior."""
    fake = _FakeAsyncSnowflakeClient()
    cfg = SnowflakeConfig(account="xy12345", user="alice", token="pat-1", warehouse="WH")
    driver = AsyncSnowflakeDriver(cfg, client=fake)

    assert await driver.connect() is driver
    assert await driver.ping() is True

    rows = await driver.select("SELECT id, name FROM users WHERE id >= ?", [1])
    assert rows == [{"id": 1, "name": "Ada"}, {"id": 2, "name": "Grace"}]
    assert await driver.select_one("SELECT id, name FROM users", schema_type=_UserRow) == _UserRow(id=1, name="Ada")
    assert await driver.select_value("SELECT id FROM users") == 1
    assert await driver.execute_tuples("SELECT id, name FROM users") == [(1, "Ada"), (2, "Grace")]
    assert await driver.fetch_rows("SELECT id, name FROM users") == [(1, "Ada"), (2, "Grace")]
    assert await driver.fetch_dicts("SELECT id, name FROM users") == [
        {"id": 1, "name": "Ada"},
        {"id": 2, "name": "Grace"},
    ]
    assert await driver.fetch_value("SELECT id FROM users") == 1
    assert await driver.execute("INSERT INTO users VALUES (?)", [3]) == 3
    assert await driver.execute_dml("UPDATE users SET name = ?", ["Zoe"]) == (3, None)
    assert await driver.execute_many("INSERT INTO users VALUES (?)", [[1], [2]]) == 6

    fake.inner.next_result["rows"] = []
    assert await driver.select_one_or_none("SELECT id FROM users") is None
    with pytest.raises(NotFoundError):
        await driver.select_one("SELECT id FROM users")

    fake.inner.next_result["rows"] = [(1, "Ada"), (2, "Grace")]
    arrow_cur = await driver.select_to_arrow("SELECT id, name FROM users")
    assert arrow_cur.to_pylist() == [{"id": 1, "name": "Ada"}, {"id": 2, "name": "Grace"}]
    batches = [batch async for batch in driver.stream_arrow_batches("SELECT id, name FROM users", batch_size=1)]
    assert len(batches) == 2

    loaded = await driver.load_from_arrow("users", [(7, "Ken")], columns=["id", "name"])
    assert loaded == 1

    cur = await driver.cursor()
    await cur.execute("SELECT id, name FROM users")
    assert await cur.fetchone() == (1, "Ada")
    await cur.close()

    async with driver.pipeline() as pipe:
        assert isinstance(pipe, AsyncSnowflakePipeline)
        pipe.select("SELECT id, name FROM users")
        pipe.execute("DELETE FROM users WHERE id = ?", [1])
        pipe_results = await pipe.results()
    assert len(pipe_results) == 2

    with pytest.raises(NotSupportedError, match="stateless per HTTP request"):
        await driver.begin()
    assert _in_tx(driver) is False
    await driver.commit()
    await driver.rollback()
    assert _in_tx(driver) is False

    await driver.cancel("stmt-async-1")
    assert fake.inner.cancelled == ["stmt-async-1"]

    await driver.aclose()
    assert driver.closed is True
    assert fake.inner.closed_flag is True

    with pytest.raises(InterfaceError, match="closed"):
        await driver.ping()


async def test_snowflake_load_from_arrow_staged_copy_into_and_ipc_cursor_cleanup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify staged COPY INTO generation and ArrowCursor closure for raw IPC bytes in sync and async drivers."""
    from vertebra.db.staging import ObjectStoreStaging

    staged_sync: list[tuple[str, str, str]] = []
    staged_async: list[tuple[str, str, str]] = []
    closed_cursors: list[ArrowCursor] = []
    orig_close = ArrowCursor.close

    def _tracking_close(self: ArrowCursor) -> None:
        closed_cursors.append(self)
        orig_close(self)

    monkeypatch.setattr(ArrowCursor, "close", _tracking_close)

    def _fake_write_sync(
        cursor: ArrowCursor,
        *,
        destination_uri: str,
        store: Any,
        format: str,
        compression: str,
    ) -> None:
        _ = (cursor, store)
        staged_sync.append((destination_uri, format, compression))

    async def _fake_write_async(
        cursor: ArrowCursor,
        *,
        destination_uri: str,
        store: Any,
        format: str,
        compression: str,
    ) -> None:
        _ = (cursor, store)
        staged_async.append((destination_uri, format, compression))

    monkeypatch.setattr(ObjectStoreStaging, "write_cursor_sync", staticmethod(_fake_write_sync))
    monkeypatch.setattr(ObjectStoreStaging, "write_cursor_async", staticmethod(_fake_write_async))
    monkeypatch.setattr(ObjectStoreStaging, "validate_staging_target", staticmethod(lambda store, uri: None))

    tbl = pa.table({"id": [1, 2], "name": ["a", "b"]})
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, tbl.schema) as writer:
        writer.write_table(tbl)
    ipc_bytes = sink.getvalue().to_pybytes()

    fake_sync = _FakeSyncSnowflakeClient()
    sync_driver = SyncSnowflakeDriver(
        SnowflakeConfig(account="xy12345", user="alice", token="pat-1"),
        client=fake_sync,
    )
    before = len(closed_cursors)
    assert sync_driver.load_from_arrow("analytics.events", ipc_bytes, batch_size=10) == 2
    assert len(closed_cursors) == before + 1

    before_staged = len(closed_cursors)
    count = sync_driver.load_from_arrow(
        "analytics.events",
        ipc_bytes,
        staging_uri="s3://bucket/stage/events.parquet",
        file_format="parquet",
        copy_options={"on_error": "CONTINUE", "purge": True},
    )
    assert count == 2
    assert len(closed_cursors) == before_staged + 1
    assert staged_sync == [("s3://bucket/stage/events.parquet", "parquet", "ZSTD")]
    expected_sync_copy = (
        "COPY INTO analytics.events FROM 's3://bucket/stage/events.parquet' "
        "FILE_FORMAT = (TYPE = PARQUET) ON_ERROR = 'CONTINUE' PURGE = TRUE"
    )
    copy_calls = [call[1] for call in fake_sync.calls if call[1].startswith("COPY INTO")]
    assert copy_calls == [expected_sync_copy]

    fake_async = _FakeAsyncSnowflakeClient()
    async_driver = AsyncSnowflakeDriver(
        SnowflakeConfig(account="xy12345", user="alice", token="pat-1"),
        client=fake_async,
    )
    async_count = await async_driver.load_from_arrow(
        "analytics.events",
        ipc_bytes,
        staging_uri="s3://bucket/stage/async.parquet",
        file_format="arrow",
    )
    assert async_count == 2
    assert staged_async == [("s3://bucket/stage/async.parquet", "parquet", "ZSTD")]
    async_copy_calls = [call[1] for call in fake_async.inner.calls if call[1].startswith("COPY INTO")]
    assert async_copy_calls == [
        "COPY INTO analytics.events FROM 's3://bucket/stage/async.parquet' FILE_FORMAT = (TYPE = PARQUET)"
    ]


def test_snowflake_native_loopback_rest_v2_roundtrip() -> None:
    """Verify native SyncSnowflakeDriver against a loopback Snowflake REST v2 mock server when _native is built."""
    pytest.importorskip("vertebra.db.adapters.snowflake._native")

    class _MockSnowflakeHandler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            _ = self.rfile.read(length)
            body = encode_json(
                {
                    "code": "090001",
                    "sqlState": "00000",
                    "message": "Statement executed successfully.",
                    "statementHandle": "01b2c3d4-loopback",
                    "resultSetMetaData": {
                        "numRows": 1,
                        "format": "jsonv2",
                        "partitionInfo": [{"rowCount": 1, "uncompressedSize": 16}],
                        "rowType": [
                            {
                                "name": "VAL",
                                "database": "DB",
                                "schema": "PUBLIC",
                                "table": "",
                                "nullable": False,
                                "scale": 0,
                                "precision": 38,
                                "type": "fixed",
                            }
                        ],
                    },
                    "data": [["42"]],
                }
            ).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: Any) -> None:
            _ = (format, args)

    server = HTTPServer(("127.0.0.1", 0), _MockSnowflakeHandler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        cfg = SnowflakeConfig(
            account="loopback",
            host=f"http://127.0.0.1:{port}",
            token="test-pat",
            token_type="pat",
        )
        with SyncSnowflakeDriver(cfg) as driver:
            assert driver.select_value("SELECT 42 AS val") == 42
    finally:
        server.shutdown()
        server.server_close()
