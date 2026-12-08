"""Mode-parametrized unit tests for _DatabricksDriverBase, SyncDatabricksDriver, and AsyncDatabricksDriver."""

from __future__ import annotations

import asyncio
import inspect
import sys
from collections.abc import AsyncIterator, Callable, Iterator, Mapping, Sequence
from typing import Any, Literal

import pytest

from tests.unit.db._doubles import AsyncRecordingBroker, RecordingBroker, settle
from vertebra._vertebra import InterfaceError
from vertebra.db.adapters.databricks._async import AsyncDatabricksDriver
from vertebra.db.adapters.databricks._base import _DatabricksDriverBase
from vertebra.db.adapters.databricks._sync import SyncDatabricksDriver
from vertebra.db.adapters.databricks.config import DatabricksConfig
from vertebra.db.adapters.databricks.core import DatabricksCore
from vertebra.db.arrow import ArrowCursor
from vertebra.db.driver._async import AsyncDatabaseDriver
from vertebra.db.driver._sync import SyncDatabaseDriver
from vertebra.typing import MissingDependencyError, reset_dependency_cache
from vertebra.utils.serializers import decode_json


class _FakeSyncCursor:
    """In-memory synchronous cursor double conforming to SyncDatabricksCursorProtocol."""

    def __init__(
        self,
        rows: Sequence[tuple[Any, ...]],
        *,
        param_encoder: Callable[[str, Any], tuple[str, str | None]] | None = None,
        lazy_begin: bool = False,
    ) -> None:
        self.arraysize = 1
        self.param_encoder = param_encoder
        self.lazy_begin = lazy_begin
        self.executed: list[tuple[str, str | None]] = []
        self._rows = list(rows)
        self._pos = 0
        self._closed = False

    @property
    def description(self) -> tuple[tuple[str, str, None, None, None, None, bool | None], ...] | None:
        """Return synthetic column metadata for buffered rows."""
        return (("id", "BIGINT", None, None, None, None, True),)

    @property
    def rowcount(self) -> int:
        """Return the number of buffered rows."""
        return len(self._rows)

    @property
    def lastrowid(self) -> int | None:
        """Return ``None`` matching Databricks semantics."""
        return None

    @property
    def query_metadata(self) -> Mapping[str, Any] | None:
        """Return synthetic query metadata."""
        return {"statement_id": "stmt-cur-1", "total_rows": len(self._rows)}

    @property
    def statement_id(self) -> str | None:
        """Return the synthetic statement identifier."""
        return "stmt-cur-1"

    @property
    def closed(self) -> bool:
        """Return whether the cursor is closed."""
        return self._closed

    def execute(
        self,
        sql: str,
        params: str | Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> _FakeSyncCursor:
        """Record encoded SQL and parameters."""
        encoded_sql, encoded_json = self.param_encoder(sql, params) if self.param_encoder is not None else (sql, None)
        self.executed.append((encoded_sql, encoded_json))
        self._pos = 0
        return self

    def executemany(
        self,
        sql: str,
        seq_of_params: Sequence[str | Sequence[Any] | Mapping[str, Any]],
    ) -> _FakeSyncCursor:
        """Record each parameter set in sequence."""
        for params in seq_of_params:
            self.execute(sql, params)
        return self

    def fetchone(self) -> tuple[Any, ...] | None:
        """Return the next buffered row or ``None``."""
        if self._pos >= len(self._rows):
            return None
        row = self._rows[self._pos]
        self._pos += 1
        return row

    def fetchmany(self, size: int | None = None) -> list[tuple[Any, ...]]:
        """Return up to ``size`` rows."""
        limit = self.arraysize if size is None else size
        batch = self._rows[self._pos : self._pos + limit]
        self._pos += len(batch)
        return batch

    def fetchall(self) -> list[tuple[Any, ...]]:
        """Return all remaining rows."""
        batch = self._rows[self._pos :]
        self._pos = len(self._rows)
        return batch

    def cancel(self) -> None:
        """No-op cancel hook."""

    def close(self) -> None:
        """Mark cursor closed."""
        self._closed = True

    def __iter__(self) -> Iterator[tuple[Any, ...]]:
        """Return self as row iterator."""
        return self

    def __next__(self) -> tuple[Any, ...]:
        """Yield next buffered row or raise StopIteration."""
        row = self.fetchone()
        if row is None:
            raise StopIteration
        return row


class _FakeAsyncCursor:
    """In-memory asynchronous cursor double conforming to AsyncDatabricksCursorProtocol."""

    def __init__(
        self,
        rows: Sequence[tuple[Any, ...]],
        *,
        param_encoder: Callable[[str, Any], tuple[str, str | None]] | None = None,
        lazy_begin: bool = False,
    ) -> None:
        self._inner = _FakeSyncCursor(rows, param_encoder=param_encoder, lazy_begin=lazy_begin)
        self.arraysize = 1

    @property
    def param_encoder(self) -> Callable[[str, Any], tuple[str, str | None]] | None:
        """Expose the captured ``param_encoder`` callback."""
        return self._inner.param_encoder

    @property
    def lazy_begin(self) -> bool:
        """Expose the captured ``lazy_begin`` flag."""
        return self._inner.lazy_begin

    @property
    def executed(self) -> list[tuple[str, str | None]]:
        """Expose recorded ``(sql, parameters_json)`` pairs."""
        return self._inner.executed

    @property
    def description(self) -> tuple[tuple[str, str, None, None, None, None, bool | None], ...] | None:
        """Return synthetic column metadata."""
        return self._inner.description

    @property
    def rowcount(self) -> int:
        """Return buffered row count."""
        return self._inner.rowcount

    @property
    def lastrowid(self) -> int | None:
        """Return ``None``."""
        return None

    @property
    def query_metadata(self) -> Mapping[str, Any] | None:
        """Return synthetic query metadata."""
        return self._inner.query_metadata

    @property
    def statement_id(self) -> str | None:
        """Return synthetic statement identifier."""
        return self._inner.statement_id

    @property
    def closed(self) -> bool:
        """Return whether the cursor is closed."""
        return self._inner.closed

    async def execute(
        self,
        sql: str,
        params: str | Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> _FakeAsyncCursor:
        """Record encoded SQL and parameters asynchronously."""
        self._inner.execute(sql, params)
        return self

    async def executemany(
        self,
        sql: str,
        seq_of_params: Sequence[str | Sequence[Any] | Mapping[str, Any]],
    ) -> _FakeAsyncCursor:
        """Record each parameter set asynchronously."""
        self._inner.executemany(sql, seq_of_params)
        return self

    async def fetchone(self) -> tuple[Any, ...] | None:
        """Return the next row asynchronously."""
        return self._inner.fetchone()

    async def fetchmany(self, size: int | None = None) -> list[tuple[Any, ...]]:
        """Return up to ``size`` rows asynchronously."""
        return self._inner.fetchmany(size)

    async def fetchall(self) -> list[tuple[Any, ...]]:
        """Return all remaining rows asynchronously."""
        return self._inner.fetchall()

    async def cancel(self) -> None:
        """No-op async cancel."""

    async def close(self) -> None:
        """Close the cursor asynchronously."""
        self._inner.close()

    def __aiter__(self) -> AsyncIterator[tuple[Any, ...]]:
        """Return self as async row iterator."""
        return self

    async def __anext__(self) -> tuple[Any, ...]:
        """Yield next buffered row or raise StopAsyncIteration."""
        row = self._inner.fetchone()
        if row is None:
            raise StopAsyncIteration
        return row


class _FakeSyncClient:
    """In-memory synchronous client double conforming to SyncDatabricksClientProtocol."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.close_count = 0
        self.lease_releasers: list[Callable[[], None]] = []
        self.arrow_cursor = ArrowCursor(b"", rows=[(1, "alpha")], columns=("id", "name"))
        self.last_cursor: _FakeSyncCursor | None = None

    def query(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        catalog: str | None = None,
        schema: str | None = None,
        wait_timeout_secs: int | None = None,
        query_timeout_ms: int | None = None,
        disposition: str | None = None,
        byte_limit: int | None = None,
        row_limit: int | None = None,
    ) -> Mapping[str, Any]:
        """Record ``query`` call and return synthetic result payload."""
        self.calls.append(
            (
                "query",
                {
                    "sql": sql,
                    "parameters_json": parameters_json,
                    "catalog": catalog,
                    "schema": schema,
                    "wait_timeout_secs": wait_timeout_secs,
                    "query_timeout_ms": query_timeout_ms,
                    "disposition": disposition,
                    "byte_limit": byte_limit,
                    "row_limit": row_limit,
                },
            )
        )
        return {
            "columns": ["id", "name"],
            "schema": [
                {
                    "name": "id",
                    "type_name": "BIGINT",
                    "type_text": "BIGINT",
                    "position": 0,
                    "type_precision": None,
                    "type_scale": None,
                    "nullable": False,
                },
                {
                    "name": "name",
                    "type_name": "STRING",
                    "type_text": "STRING",
                    "position": 1,
                    "type_precision": None,
                    "type_scale": None,
                    "nullable": True,
                },
            ],
            "rows": [(1, "alpha"), (2, "beta")],
            "metadata": {
                "statement_id": "stmt-1",
                "total_rows": 2,
                "total_byte_count": 32,
                "truncated": False,
                "disposition": "EXTERNAL_LINKS",
                "format": "ARROW_STREAM",
                "compression": "LZ4_FRAME",
                "num_dml_affected_rows": None,
            },
        }

    def query_arrow(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        catalog: str | None = None,
        schema: str | None = None,
        wait_timeout_secs: int | None = None,
        query_timeout_ms: int | None = None,
        disposition: str | None = None,
        byte_limit: int | None = None,
        row_limit: int | None = None,
    ) -> ArrowCursor:
        """Record ``query_arrow`` call and return synthetic ``ArrowCursor``."""
        self.calls.append(
            (
                "query_arrow",
                {
                    "sql": sql,
                    "parameters_json": parameters_json,
                    "catalog": catalog,
                    "schema": schema,
                    "wait_timeout_secs": wait_timeout_secs,
                    "query_timeout_ms": query_timeout_ms,
                    "disposition": disposition,
                    "byte_limit": byte_limit,
                    "row_limit": row_limit,
                },
            )
        )
        return self.arrow_cursor

    def fetch_rows(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        catalog: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
    ) -> list[tuple[Any, ...]]:
        """Record ``fetch_rows`` call and return synthetic row tuples."""
        self.calls.append(
            (
                "fetch_rows",
                {
                    "sql": sql,
                    "parameters_json": parameters_json,
                    "catalog": catalog,
                    "schema": schema,
                    "query_timeout_ms": query_timeout_ms,
                },
            )
        )
        return [(1, "alpha"), (2, "beta")]

    def fetch_dicts(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        catalog: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
    ) -> list[dict[str, Any]]:
        """Record ``fetch_dicts`` call and return synthetic row dictionaries."""
        self.calls.append(
            (
                "fetch_dicts",
                {
                    "sql": sql,
                    "parameters_json": parameters_json,
                    "catalog": catalog,
                    "schema": schema,
                    "query_timeout_ms": query_timeout_ms,
                },
            )
        )
        return [{"id": 1, "name": "alpha"}]

    def fetch_value(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        catalog: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
    ) -> Any:
        """Record ``fetch_value`` call and return a synthetic scalar value."""
        self.calls.append(
            (
                "fetch_value",
                {
                    "sql": sql,
                    "parameters_json": parameters_json,
                    "catalog": catalog,
                    "schema": schema,
                    "query_timeout_ms": query_timeout_ms,
                },
            )
        )
        return 42

    def execute_dml(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        catalog: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
    ) -> tuple[int, Any]:
        """Record ``execute_dml`` call and return ``(3, None)``."""
        self.calls.append(
            (
                "execute_dml",
                {
                    "sql": sql,
                    "parameters_json": parameters_json,
                    "catalog": catalog,
                    "schema": schema,
                    "query_timeout_ms": query_timeout_ms,
                },
            )
        )
        return 3, None

    def cancel(self, statement_id: str | None = None) -> None:
        """Record ``cancel`` call."""
        self.calls.append(("cancel", {"statement_id": statement_id}))

    def attach_lease(self, release: Callable[[], None]) -> None:
        """Record an attached broker lease release callback."""
        self.lease_releasers.append(release)

    def cursor(
        self,
        *,
        catalog: str | None = None,
        schema: str | None = None,
        wait_timeout_secs: int | None = None,
        query_timeout_ms: int | None = None,
        disposition: str | None = None,
        param_encoder: Callable[[str, Any], tuple[str, str | None]] | None = None,
        lazy_begin: bool = False,
    ) -> _FakeSyncCursor:
        """Record ``cursor`` creation and return a fake sync cursor."""
        self.calls.append(
            (
                "cursor",
                {
                    "catalog": catalog,
                    "schema": schema,
                    "wait_timeout_secs": wait_timeout_secs,
                    "query_timeout_ms": query_timeout_ms,
                    "disposition": disposition,
                    "param_encoder": param_encoder,
                    "lazy_begin": lazy_begin,
                },
            )
        )
        self.last_cursor = _FakeSyncCursor([(10,), (20,)], param_encoder=param_encoder, lazy_begin=lazy_begin)
        return self.last_cursor

    def close(self) -> None:
        """Increment close counter and invoke any attached lease releasers."""
        self.close_count += 1
        while self.lease_releasers:
            self.lease_releasers.pop()()


class _FakeAsyncClient:
    """In-memory asynchronous client double conforming to AsyncDatabricksClientProtocol."""

    def __init__(self, *, slow_fetch_event: asyncio.Event | None = None) -> None:
        self._inner = _FakeSyncClient()
        self._slow_fetch_event = slow_fetch_event
        self.fetch_started = asyncio.Event()
        self.last_cursor: _FakeAsyncCursor | None = None

    @property
    def calls(self) -> list[tuple[str, dict[str, Any]]]:
        """Expose recorded client calls."""
        return self._inner.calls

    @property
    def close_count(self) -> int:
        """Expose number of times ``close`` was awaited."""
        return self._inner.close_count

    @property
    def lease_releasers(self) -> list[Callable[[], None]]:
        """Expose attached lease release callbacks."""
        return self._inner.lease_releasers

    @property
    def arrow_cursor(self) -> ArrowCursor:
        """Expose the synthetic ``ArrowCursor`` returned by ``query_arrow``."""
        return self._inner.arrow_cursor

    async def query(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        catalog: str | None = None,
        schema: str | None = None,
        wait_timeout_secs: int | None = None,
        query_timeout_ms: int | None = None,
        disposition: str | None = None,
        byte_limit: int | None = None,
        row_limit: int | None = None,
    ) -> Mapping[str, Any]:
        """Async ``query`` delegating to recording helper."""
        return self._inner.query(
            sql,
            parameters_json=parameters_json,
            catalog=catalog,
            schema=schema,
            wait_timeout_secs=wait_timeout_secs,
            query_timeout_ms=query_timeout_ms,
            disposition=disposition,
            byte_limit=byte_limit,
            row_limit=row_limit,
        )

    async def query_arrow(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        catalog: str | None = None,
        schema: str | None = None,
        wait_timeout_secs: int | None = None,
        query_timeout_ms: int | None = None,
        disposition: str | None = None,
        byte_limit: int | None = None,
        row_limit: int | None = None,
    ) -> ArrowCursor:
        """Async ``query_arrow`` delegating to recording helper."""
        return self._inner.query_arrow(
            sql,
            parameters_json=parameters_json,
            catalog=catalog,
            schema=schema,
            wait_timeout_secs=wait_timeout_secs,
            query_timeout_ms=query_timeout_ms,
            disposition=disposition,
            byte_limit=byte_limit,
            row_limit=row_limit,
        )

    async def fetch_rows(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        catalog: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
    ) -> list[tuple[Any, ...]]:
        """Async ``fetch_rows``, optionally waiting on ``slow_fetch_event`` for cancellation tests."""
        if self._slow_fetch_event is not None:
            self.fetch_started.set()
            await self._slow_fetch_event.wait()
        return self._inner.fetch_rows(
            sql,
            parameters_json=parameters_json,
            catalog=catalog,
            schema=schema,
            query_timeout_ms=query_timeout_ms,
        )

    async def fetch_dicts(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        catalog: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
    ) -> list[dict[str, Any]]:
        """Async ``fetch_dicts`` delegating to recording helper."""
        return self._inner.fetch_dicts(
            sql,
            parameters_json=parameters_json,
            catalog=catalog,
            schema=schema,
            query_timeout_ms=query_timeout_ms,
        )

    async def fetch_value(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        catalog: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
    ) -> Any:
        """Async ``fetch_value`` delegating to recording helper."""
        return self._inner.fetch_value(
            sql,
            parameters_json=parameters_json,
            catalog=catalog,
            schema=schema,
            query_timeout_ms=query_timeout_ms,
        )

    async def execute_dml(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        catalog: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
    ) -> tuple[int, Any]:
        """Async ``execute_dml`` delegating to recording helper."""
        return self._inner.execute_dml(
            sql,
            parameters_json=parameters_json,
            catalog=catalog,
            schema=schema,
            query_timeout_ms=query_timeout_ms,
        )

    async def cancel(self, statement_id: str | None = None) -> None:
        """Async ``cancel`` delegating to recording helper."""
        self._inner.cancel(statement_id)

    def attach_lease(self, release: Callable[[], None]) -> None:
        """Attach a broker lease release callback synchronously."""
        self._inner.attach_lease(release)

    def cursor(
        self,
        *,
        catalog: str | None = None,
        schema: str | None = None,
        wait_timeout_secs: int | None = None,
        query_timeout_ms: int | None = None,
        disposition: str | None = None,
        param_encoder: Callable[[str, Any], tuple[str, str | None]] | None = None,
        lazy_begin: bool = False,
    ) -> _FakeAsyncCursor:
        """Create a fake async cursor recording ``param_encoder`` and ``lazy_begin``."""
        self._inner.cursor(
            catalog=catalog,
            schema=schema,
            wait_timeout_secs=wait_timeout_secs,
            query_timeout_ms=query_timeout_ms,
            disposition=disposition,
            param_encoder=param_encoder,
            lazy_begin=lazy_begin,
        )
        self.last_cursor = _FakeAsyncCursor([(10,), (20,)], param_encoder=param_encoder, lazy_begin=lazy_begin)
        return self.last_cursor

    async def close(self) -> None:
        """Close the async fake client and release attached leases."""
        self._inner.close()


def _make_config() -> DatabricksConfig:
    """Build a minimal valid DatabricksConfig for unit tests."""
    return DatabricksConfig(
        host="adb-123.azuredatabricks.net",
        http_path="/sql/1.0/warehouses/wh1",
        token="dapi-unit-test",
    )


def _make_driver(
    mode: Literal["sync", "async"],
    *,
    client: Any = None,
    broker: Any = None,
) -> Any:
    """Instantiate a sync or async Databricks driver according to ``mode``."""
    cfg = _make_config()
    if mode == "sync":
        return SyncDatabricksDriver(cfg, broker=broker, client=client)
    return AsyncDatabricksDriver(cfg, broker=broker, client=client)


@pytest.mark.parametrize(
    ("mode", "driver_cls", "mode_base_cls"),
    [
        ("sync", SyncDatabricksDriver, SyncDatabaseDriver),
        ("async", AsyncDatabricksDriver, AsyncDatabaseDriver),
    ],
)
def test_driver_mro_and_shared_base_helpers(
    mode: Literal["sync", "async"],
    driver_cls: type[Any],
    mode_base_cls: type[Any],
) -> None:
    """``_DatabricksDriverBase`` precedes the mode base class and builds 7-tuple column descriptions."""
    _ = mode
    mro = driver_cls.__mro__
    assert mro.index(_DatabricksDriverBase) < mro.index(mode_base_cls)
    assert driver_cls.dialect == "databricks"
    assert driver_cls.dialect_tag == 13
    descriptions = _DatabricksDriverBase._build_column_descriptions(
        {
            "schema": [
                {"name": "id", "type_name": "BIGINT", "nullable": False},
                {"name": "label", "type_name": "STRING", "nullable": True},
            ]
        }
    )
    assert descriptions == (
        ("id", "BIGINT", None, None, None, None, False),
        ("label", "STRING", None, None, None, None, True),
    )


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_context_manager_double_close_and_query_after_close(
    mode: Literal["sync", "async"],
) -> None:
    """Context exit closes the client once, double close is idempotent, and queries after close raise InterfaceError."""
    fake: Any = _FakeSyncClient() if mode == "sync" else _FakeAsyncClient()
    driver = _make_driver(mode, client=fake)

    if mode == "sync":
        with driver as active:
            assert active is driver
            assert active.closed is False
    else:
        async with driver as active:
            assert active is driver
            assert active.closed is False

    assert driver.closed is True
    assert fake.close_count == 1

    await settle(mode, driver.close())
    assert fake.close_count == 1

    with pytest.raises(InterfaceError, match="closed"):
        await settle(mode, driver.fetch_rows("SELECT 1"))


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_query_methods_forward_encoded_parameters_and_cancel_semantics(
    mode: Literal["sync", "async"],
) -> None:
    """Every query method forwards JSON-encoded parameters and ``cancel`` is a no-op before client creation."""
    uninitialized = _make_driver(mode)
    await settle(mode, uninitialized.cancel("stmt-ignored"))

    fake: Any = _FakeSyncClient() if mode == "sync" else _FakeAsyncClient()
    driver = _make_driver(mode, client=fake)

    assert await settle(mode, driver.execute("DELETE FROM t WHERE id = ?", [7])) == 3
    assert await settle(mode, driver.execute_dml("UPDATE t SET v = :v", {"v": "ok"})) == (3, None)
    rows, cols = await settle(mode, driver.execute_with_description("SELECT id, name FROM t WHERE id = ?", [1]))
    assert rows == [(1, "alpha"), (2, "beta")]
    assert cols == ("id", "name")
    assert await settle(mode, driver.fetch_rows("SELECT id, name FROM t WHERE id = ?", [1])) == [
        (1, "alpha"),
        (2, "beta"),
    ]
    assert await settle(mode, driver.fetch_dicts("SELECT id, name FROM t WHERE id = :id", {"id": 1})) == [
        {"id": 1, "name": "alpha"}
    ]
    assert await settle(mode, driver.fetch_value("SELECT count(*) FROM t WHERE ok = ?", [True])) == 42
    arrow = await settle(mode, driver.select_to_arrow("SELECT id, name FROM t WHERE id = ?", [1]))
    assert arrow is fake.arrow_cursor
    await settle(mode, driver.cancel("stmt-99"))

    call_map = {name: payload for name, payload in fake.calls}
    assert decode_json(call_map["execute_dml"]["parameters_json"]) == [{"name": "v", "type": "STRING", "value": "ok"}]
    assert decode_json(call_map["query"]["parameters_json"]) == [{"type": "BIGINT", "value": "1"}]
    assert decode_json(call_map["fetch_rows"]["parameters_json"]) == [{"type": "BIGINT", "value": "1"}]
    assert decode_json(call_map["fetch_dicts"]["parameters_json"]) == [{"name": "id", "type": "BIGINT", "value": "1"}]
    assert decode_json(call_map["fetch_value"]["parameters_json"]) == [{"type": "BOOLEAN", "value": "true"}]
    assert decode_json(call_map["query_arrow"]["parameters_json"]) == [{"type": "BIGINT", "value": "1"}]
    assert call_map["cancel"] == {"statement_id": "stmt-99"}


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_cursor_forwards_param_encoder_and_iterates_rows(
    mode: Literal["sync", "async"],
) -> None:
    """``cursor()`` forwards ``param_encoder`` and iterates buffered rows in both sync and async modes."""
    fake: Any = _FakeSyncClient() if mode == "sync" else _FakeAsyncClient()
    driver = _make_driver(mode, client=fake)

    cur = await settle(mode, driver.cursor(lazy_begin=True))
    assert cur is fake.last_cursor
    assert cur.lazy_begin is True
    assert callable(cur.param_encoder)

    await settle(mode, cur.execute("SELECT id FROM t WHERE id = ?", [10]))
    assert cur.executed == [("SELECT id FROM t WHERE id = ?", '[{"type":"BIGINT","value":"10"}]')]

    collected = list(cur) if mode == "sync" else [row async for row in cur]
    assert collected == [(10,), (20,)]


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_broker_attaches_one_checkout_lease_on_client_creation(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lazy client creation attaches exactly one broker checkout lease and releases it on ``close()``."""
    fake: Any = _FakeSyncClient() if mode == "sync" else _FakeAsyncClient()
    broker: Any = RecordingBroker() if mode == "sync" else AsyncRecordingBroker()
    factory_name = "create_sync_rust_client" if mode == "sync" else "create_async_rust_client"
    monkeypatch.setattr(DatabricksCore, factory_name, classmethod(lambda _cls, _cfg: fake))

    driver = _make_driver(mode, broker=broker)
    assert broker.acquire_calls == []

    await settle(mode, driver.connect())
    assert len(broker.acquire_calls) == 1
    assert len(fake.lease_releasers) == 1
    assert broker.release_calls == []

    await settle(mode, driver.fetch_value("SELECT 1"))
    assert len(broker.acquire_calls) == 1

    await settle(mode, driver.close())
    assert len(broker.release_calls) == 1
    assert fake.close_count == 1


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_missing_native_module_raises_missing_dependency_error(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Opening a driver without ``vertebra._databricks`` raises MissingDependencyError naming the extra."""
    monkeypatch.setitem(sys.modules, "vertebra._databricks", None)
    reset_dependency_cache("vertebra._databricks")
    try:
        driver = _make_driver(mode)
        with pytest.raises(MissingDependencyError, match=r"vertebra-core\[databricks\]"):
            await settle(mode, driver.connect())
    finally:
        reset_dependency_cache("vertebra._databricks")


@pytest.mark.anyio
async def test_async_driver_propagates_task_cancellation_without_hanging() -> None:
    """Cancelling an in-flight async ``fetch_rows`` task propagates CancelledError cleanly."""
    never = asyncio.Event()
    fake = _FakeAsyncClient(slow_fetch_event=never)
    driver = AsyncDatabricksDriver(_make_config(), client=fake)

    task = asyncio.create_task(driver.fetch_rows("SELECT * FROM big_table"))
    await fake.fetch_started.wait()
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, timeout=2.0)

    await driver.close()
    assert fake.close_count == 1


def test_async_driver_close_awaits_directly_without_isawaitable_probe() -> None:
    """``AsyncDatabricksDriver.close`` awaits ``client.close()`` directly without ``inspect.isawaitable``."""
    source = inspect.getsource(AsyncDatabricksDriver.close)
    assert "await client.close()" in source
    assert "isawaitable" not in source
