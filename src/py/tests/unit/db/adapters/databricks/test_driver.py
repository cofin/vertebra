"""Mode-parametrized unit tests for _DatabricksDriverBase, SyncDatabricksDriver, and AsyncDatabricksDriver."""

import asyncio
import inspect
import sys
from collections.abc import AsyncIterator, Callable, Iterator, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Literal

import msgspec
import pyarrow as pa
import pyarrow.ipc as pa_ipc
import pyarrow.parquet as pq
import pytest

from tests.unit.db._doubles import AsyncRecordingBroker, RecordingBroker, settle
from vertebra._vertebra import InterfaceError, NotSupportedError
from vertebra.db.adapters.databricks import (
    AsyncDatabricksDriver,
    AsyncDatabricksPipeline,
    SyncDatabricksDriver,
    SyncDatabricksPipeline,
)
from vertebra.db.adapters.databricks.config import DatabricksConfig
from vertebra.db.adapters.databricks.core import DatabricksCore
from vertebra.db.adapters.databricks.driver import _DatabricksDriverBase
from vertebra.db.adapters.databricks.pipeline import (
    AsyncDatabricksPipeline as DirectAsyncDatabricksPipeline,
)
from vertebra.db.adapters.databricks.pipeline import (
    SyncDatabricksPipeline as DirectSyncDatabricksPipeline,
)
from vertebra.db.arrow import ArrowCursor
from vertebra.db.driver._async import AsyncDatabaseDriver
from vertebra.db.driver._sync import SyncDatabaseDriver
from vertebra.storage import SyncObjectStore
from vertebra.typing import MissingDependencyError, reset_dependency_cache
from vertebra.utils.serializers import decode_json

if TYPE_CHECKING:
    from pathlib import Path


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
    ) -> "_FakeSyncCursor":
        """Record encoded SQL and parameters."""
        encoded_sql, encoded_json = self.param_encoder(sql, params) if self.param_encoder is not None else (sql, None)
        self.executed.append((encoded_sql, encoded_json))
        self._pos = 0
        return self

    def executemany(
        self,
        sql: str,
        seq_of_params: Sequence[str | Sequence[Any] | Mapping[str, Any]],
    ) -> "_FakeSyncCursor":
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
    ) -> "_FakeAsyncCursor":
        """Record encoded SQL and parameters asynchronously."""
        self._inner.execute(sql, params)
        return self

    async def executemany(
        self,
        sql: str,
        seq_of_params: Sequence[str | Sequence[Any] | Mapping[str, Any]],
    ) -> "_FakeAsyncCursor":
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

    def __init__(self, *, protocol: str = "rest", fail_on_sql: set[str] | None = None) -> None:
        self.protocol = protocol
        self.fail_on_sql = set(fail_on_sql or ())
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
        if sql in self.fail_on_sql:
            msg = f"Simulated failure for {sql}"
            raise RuntimeError(msg)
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

    def __init__(
        self,
        *,
        protocol: str = "rest",
        fail_on_sql: set[str] | None = None,
        slow_fetch_event: asyncio.Event | None = None,
    ) -> None:
        self._inner = _FakeSyncClient(protocol=protocol, fail_on_sql=fail_on_sql)
        self._slow_fetch_event = slow_fetch_event
        self.fetch_started = asyncio.Event()
        self.last_cursor: _FakeAsyncCursor | None = None

    @property
    def protocol(self) -> str:
        """Expose active fake wire protocol."""
        return self._inner.protocol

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


def _make_tx_config(
    *,
    protocol: Literal["auto", "rest", "thrift"] = "thrift",
    http_path: str = "/sql/1.0/warehouses/wh1",
) -> DatabricksConfig:
    """Build a DatabricksConfig for session transaction tests."""
    return DatabricksConfig(
        host="adb-123.azuredatabricks.net",
        http_path=http_path,
        token="test-token-placeholder",
        protocol=protocol,
    )


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_session_transactions_begin_commit_rollback_lifecycle(
    mode: Literal["sync", "async"],
) -> None:
    """Thrift/session drivers support ``begin()``, ``commit()``, ``rollback()``, ``transaction()``, and ``in_transaction``."""
    fake: Any = _FakeSyncClient(protocol="thrift") if mode == "sync" else _FakeAsyncClient(protocol="thrift")
    cfg = _make_tx_config(protocol="thrift")
    driver: Any = SyncDatabricksDriver(cfg, client=fake) if mode == "sync" else AsyncDatabricksDriver(cfg, client=fake)

    assert not driver.in_transaction
    await settle(mode, driver.commit())
    await settle(mode, driver.rollback())
    assert fake.calls == []

    await settle(mode, driver.begin())
    assert driver.in_transaction
    with pytest.raises(NotSupportedError, match="Nested Databricks transactions"):
        await settle(mode, driver.begin())
    assert driver.in_transaction

    await settle(mode, driver.commit())
    assert not driver.in_transaction

    await settle(mode, driver.begin())
    assert driver.in_transaction
    await settle(mode, driver.rollback())
    assert not driver.in_transaction

    if mode == "sync":
        with driver.transaction():
            assert driver.in_transaction
        assert not driver.in_transaction
        with pytest.raises(RuntimeError, match="boom"), driver.transaction():
            assert driver.in_transaction
            raise RuntimeError("boom")
        assert not driver.in_transaction
    else:
        async with driver.transaction():
            assert driver.in_transaction
        assert not driver.in_transaction
        with pytest.raises(RuntimeError, match="boom"):
            async with driver.transaction():
                assert driver.in_transaction
                raise RuntimeError("boom")
        assert not driver.in_transaction

    dml_sqls = [payload["sql"] for name, payload in fake.calls if name == "execute_dml"]
    assert dml_sqls == [
        "BEGIN TRANSACTION",
        "COMMIT",
        "BEGIN TRANSACTION",
        "ROLLBACK",
        "BEGIN TRANSACTION",
        "COMMIT",
        "BEGIN TRANSACTION",
        "ROLLBACK",
    ]


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_close_rolls_back_active_transaction_cleanly(
    mode: Literal["sync", "async"],
) -> None:
    """``close()`` rolls back any active transaction before closing the client and handles rollback errors."""
    fake: Any = _FakeSyncClient(protocol="thrift") if mode == "sync" else _FakeAsyncClient(protocol="thrift")
    cfg = _make_tx_config(protocol="auto", http_path="/sql/protocolv1/o/12345/0102-cluster")
    driver: Any = SyncDatabricksDriver(cfg, client=fake) if mode == "sync" else AsyncDatabricksDriver(cfg, client=fake)

    await settle(mode, driver.begin())
    assert driver.in_transaction
    await settle(mode, driver.close())

    assert driver.closed
    assert not driver.in_transaction
    assert fake.close_count == 1
    dml_sqls = [payload["sql"] for name, payload in fake.calls if name == "execute_dml"]
    assert dml_sqls == ["BEGIN TRANSACTION", "ROLLBACK"]

    with pytest.raises(InterfaceError, match="closed"):
        await settle(mode, driver.begin())

    failing_fake: Any = (
        _FakeSyncClient(protocol="thrift", fail_on_sql={"ROLLBACK"})
        if mode == "sync"
        else _FakeAsyncClient(protocol="thrift", fail_on_sql={"ROLLBACK"})
    )
    failing_driver: Any = (
        SyncDatabricksDriver(cfg, client=failing_fake)
        if mode == "sync"
        else AsyncDatabricksDriver(cfg, client=failing_fake)
    )
    await settle(mode, failing_driver.begin())
    await settle(mode, failing_driver.close())
    assert failing_driver.closed is True
    assert failing_driver.in_transaction is False
    assert failing_fake.close_count == 1


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    ("protocol", "http_path", "client_protocol"),
    [
        ("rest", "/sql/1.0/warehouses/wh1", "rest"),
        ("auto", "/sql/1.0/warehouses/wh1", "rest"),
        ("rest", "/sql/1.0/warehouses/wh1", "thrift"),
    ],
)
async def test_stateless_rest_mode_rejects_transactions_with_not_supported_error(
    mode: Literal["sync", "async"],
    protocol: Literal["auto", "rest", "thrift"],
    http_path: str,
    client_protocol: str,
) -> None:
    """Stateless REST mode raises ``NotSupportedError`` on ``begin()`` without starting a transaction."""
    fake: Any = (
        _FakeSyncClient(protocol=client_protocol) if mode == "sync" else _FakeAsyncClient(protocol=client_protocol)
    )
    cfg = _make_tx_config(protocol=protocol, http_path=http_path)
    driver: Any = SyncDatabricksDriver(cfg, client=fake) if mode == "sync" else AsyncDatabricksDriver(cfg, client=fake)

    with pytest.raises(NotSupportedError, match="stateless"):
        await settle(mode, driver.begin())

    assert driver.in_transaction is False
    assert fake.calls == []
    await settle(mode, driver.commit())
    await settle(mode, driver.rollback())
    assert fake.calls == []


class _PipelineItem(msgspec.Struct, frozen=True):
    """Schema projection model for Databricks pipeline ``select(..., schema_type=...)`` tests."""

    id: int
    name: str


class _PolarsLikeFrame:
    """Minimal duck-typed Polars DataFrame exposing ``to_dicts()`` without requiring polars."""

    def __init__(self, rows: Sequence[dict[str, Any]]) -> None:
        self._rows = list(rows)

    def to_dicts(self) -> list[dict[str, Any]]:
        """Return row dictionaries matching ``polars.DataFrame.to_dicts()``."""
        return list(self._rows)


def test_databricks_pipeline_package_exports_match_direct_imports() -> None:
    """``SyncDatabricksPipeline`` and ``AsyncDatabricksPipeline`` resolve identically from package root."""
    assert SyncDatabricksPipeline is DirectSyncDatabricksPipeline
    assert AsyncDatabricksPipeline is DirectAsyncDatabricksPipeline


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_pipeline_queues_ordered_results_handles_empty_and_clears_on_failure(
    mode: Literal["sync", "async"],
) -> None:
    """``pipeline()`` executes queued operations in FIFO order, handles empty pipelines, and clears ops on failure."""
    fake: Any = (
        _FakeSyncClient(protocol="rest", fail_on_sql={"DELETE FROM bad"})
        if mode == "sync"
        else _FakeAsyncClient(protocol="rest", fail_on_sql={"DELETE FROM bad"})
    )
    driver = _make_driver(mode, client=fake)

    if mode == "sync":
        with driver.pipeline() as empty_pipe:
            assert empty_pipe.results() == []
    else:
        async with driver.pipeline() as empty_pipe:
            assert await empty_pipe.results() == []
    assert fake.calls == []

    if mode == "sync":
        with driver.pipeline() as pipe:
            pipe.execute("INSERT INTO items VALUES (?)", [1])
            pipe.select("SELECT id, name FROM items WHERE id = ?", [1], schema_type=_PipelineItem)
            mid_results = pipe.results()
            assert mid_results == [3, [_PipelineItem(id=1, name="alpha"), _PipelineItem(id=2, name="beta")]]
            pipe.execute("UPDATE items SET name = ? WHERE id = ?", ["gamma", 1])
    else:
        async with driver.pipeline() as pipe:
            pipe.execute("INSERT INTO items VALUES (?)", [1])
            pipe.select("SELECT id, name FROM items WHERE id = ?", [1], schema_type=_PipelineItem)
            mid_results = await pipe.results()
            assert mid_results == [3, [_PipelineItem(id=1, name="alpha"), _PipelineItem(id=2, name="beta")]]
            pipe.execute("UPDATE items SET name = ? WHERE id = ?", ["gamma", 1])

    dml_and_queries = [(name, payload["sql"]) for name, payload in fake.calls]
    assert dml_and_queries == [
        ("execute_dml", "INSERT INTO items VALUES (?)"),
        ("query", "SELECT id, name FROM items WHERE id = ?"),
        ("execute_dml", "UPDATE items SET name = ? WHERE id = ?"),
    ]

    fake.calls.clear()
    if mode == "sync":
        with driver.pipeline() as fail_pipe:
            fail_pipe.execute("INSERT INTO ok VALUES (?)", [1])
            fail_pipe.execute("DELETE FROM bad")
            fail_pipe.execute("INSERT INTO skipped VALUES (?)", [2])
            with pytest.raises(RuntimeError, match="Simulated failure"):
                fail_pipe.results()
            fail_pipe.execute("INSERT INTO should_skip VALUES (?)", [3])
            assert fail_pipe.results() == []
            assert fail_pipe._ops == []
    else:
        async with driver.pipeline() as fail_pipe:
            fail_pipe.execute("INSERT INTO ok VALUES (?)", [1])
            fail_pipe.execute("DELETE FROM bad")
            fail_pipe.execute("INSERT INTO skipped VALUES (?)", [2])
            with pytest.raises(RuntimeError, match="Simulated failure"):
                await fail_pipe.results()
            fail_pipe.execute("INSERT INTO should_skip VALUES (?)", [3])
            assert await fail_pipe.results() == []
            assert fail_pipe._ops == []

    assert [payload["sql"] for name, payload in fake.calls if name == "execute_dml"] == [
        "INSERT INTO ok VALUES (?)",
        "DELETE FROM bad",
    ]


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_pipeline_transaction_delegation_and_rest_mode_rejection(
    mode: Literal["sync", "async"],
) -> None:
    """``pipeline(transaction=True)`` delegates to driver begin/commit/rollback in Thrift mode and rejects REST mode."""
    rest_fake: Any = _FakeSyncClient(protocol="rest") if mode == "sync" else _FakeAsyncClient(protocol="rest")
    rest_driver = _make_driver(mode, client=rest_fake)
    if mode == "sync":
        with pytest.raises(NotSupportedError, match="stateless"), rest_driver.pipeline(transaction=True) as pipe:
            pipe.execute("INSERT INTO t VALUES (1)")
    else:
        with pytest.raises(NotSupportedError, match="stateless"):
            async with rest_driver.pipeline(transaction=True) as pipe:
                pipe.execute("INSERT INTO t VALUES (1)")
    assert rest_fake.calls == []

    thrift_fake: Any = _FakeSyncClient(protocol="thrift") if mode == "sync" else _FakeAsyncClient(protocol="thrift")
    thrift_cfg = _make_tx_config(protocol="thrift")
    thrift_driver: Any = (
        SyncDatabricksDriver(thrift_cfg, client=thrift_fake)
        if mode == "sync"
        else AsyncDatabricksDriver(thrift_cfg, client=thrift_fake)
    )

    if mode == "sync":
        with thrift_driver.pipeline(transaction=True) as pipe:
            pipe.execute("INSERT INTO t VALUES (?)", [1])
            assert thrift_driver.in_transaction
        assert not thrift_driver.in_transaction
        with pytest.raises(RuntimeError, match="boom"), thrift_driver.pipeline(transaction=True) as pipe:
            pipe.execute("INSERT INTO t VALUES (?)", [2])
            raise RuntimeError("boom")
        assert not thrift_driver.in_transaction
    else:
        async with thrift_driver.pipeline(transaction=True) as pipe:
            pipe.execute("INSERT INTO t VALUES (?)", [1])
            assert thrift_driver.in_transaction
        assert not thrift_driver.in_transaction
        with pytest.raises(RuntimeError, match="boom"):
            async with thrift_driver.pipeline(transaction=True) as pipe:
                pipe.execute("INSERT INTO t VALUES (?)", [2])
                raise RuntimeError("boom")
        assert not thrift_driver.in_transaction

    assert [payload["sql"] for name, payload in thrift_fake.calls if name == "execute_dml"] == [
        "BEGIN TRANSACTION",
        "INSERT INTO t VALUES (?)",
        "COMMIT",
        "BEGIN TRANSACTION",
        "ROLLBACK",
    ]


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    "source_kind",
    [
        "arrow_cursor",
        "pyarrow_table",
        "pyarrow_record_batch",
        "pyarrow_reader",
        "arrow_ipc_bytes",
        "polars_frame",
        "dict_rows",
        "tuple_rows",
    ],
)
async def test_load_from_arrow_ingests_supported_sources_and_batches_inserts(
    mode: Literal["sync", "async"],
    source_kind: str,
) -> None:
    """``load_from_arrow`` accepts Arrow, Polars, IPC bytes, and row sequences and emits chunked parameterized inserts."""
    fake: Any = _FakeSyncClient() if mode == "sync" else _FakeAsyncClient()
    driver = _make_driver(mode, client=fake)

    base_table = pa.table(
        {
            "id": pa.array([1, 2, 3], type=pa.int64()),
            "name": pa.array(["alpha", "beta", "gamma"], type=pa.string()),
        }
    )
    columns: tuple[str, ...] | None = None
    if source_kind == "arrow_cursor":
        data: Any = ArrowCursor.from_rows([(1, "alpha"), (2, "beta"), (3, "gamma")], columns=("id", "name"))
    elif source_kind == "pyarrow_table":
        data = base_table
    elif source_kind == "pyarrow_record_batch":
        data = base_table.to_batches()[0]
    elif source_kind == "pyarrow_reader":
        data = pa.RecordBatchReader.from_batches(base_table.schema, base_table.to_batches())
    elif source_kind == "arrow_ipc_bytes":
        sink = pa.BufferOutputStream()
        with pa_ipc.new_stream(sink, base_table.schema) as writer:
            writer.write_table(base_table)
        data = sink.getvalue().to_pybytes()
    elif source_kind == "polars_frame":
        data = _PolarsLikeFrame(
            [
                {"id": 1, "name": "alpha"},
                {"id": 2, "name": "beta"},
                {"id": 3, "name": "gamma"},
            ]
        )
    elif source_kind == "dict_rows":
        data = [
            {"id": 1, "name": "alpha"},
            {"id": 2, "name": "beta"},
            {"id": 3, "name": "gamma"},
        ]
    else:
        data = [(1, "alpha"), (2, "beta"), (3, "gamma")]
        columns = ("id", "name")

    inserted = await settle(
        mode,
        driver.load_from_arrow(
            "main.analytics.events",
            data,
            columns=columns,
            catalog="main",
            schema="analytics",
            batch_size=2,
        ),
    )
    assert inserted == 3
    dml_calls = [payload for name, payload in fake.calls if name == "execute_dml"]
    assert len(dml_calls) == 2
    assert dml_calls[0]["sql"] == "INSERT INTO main.analytics.events (id, name) VALUES (?, ?), (?, ?)"
    assert dml_calls[0]["catalog"] == "main"
    assert dml_calls[0]["schema"] == "analytics"
    assert decode_json(dml_calls[0]["parameters_json"]) == [
        {"type": "BIGINT", "value": "1"},
        {"type": "STRING", "value": "alpha"},
        {"type": "BIGINT", "value": "2"},
        {"type": "STRING", "value": "beta"},
    ]
    assert dml_calls[1]["sql"] == "INSERT INTO main.analytics.events (id, name) VALUES (?, ?)"
    assert decode_json(dml_calls[1]["parameters_json"]) == [
        {"type": "BIGINT", "value": "3"},
        {"type": "STRING", "value": "gamma"},
    ]


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_load_from_arrow_handles_empty_sources_and_validates_identifiers(
    mode: Literal["sync", "async"],
) -> None:
    """``load_from_arrow`` returns ``0`` for empty sources and rejects unsafe SQL identifiers before I/O."""
    fake: Any = _FakeSyncClient() if mode == "sync" else _FakeAsyncClient()
    driver = _make_driver(mode, client=fake)

    empty_table = pa.table({"id": pa.array([], type=pa.int64()), "name": pa.array([], type=pa.string())})
    empty_sources: list[Any] = [
        [],
        b"",
        empty_table,
        pa.RecordBatchReader.from_batches(empty_table.schema, []),
        ArrowCursor(b"", rows=[], columns=("id", "name")),
    ]
    for source in empty_sources:
        assert await settle(mode, driver.load_from_arrow("events", source)) == 0
    assert fake.calls == []

    with pytest.raises(ValueError, match="Invalid SQL identifier"):
        await settle(mode, driver.load_from_arrow("events; DROP TABLE users", [(1,)], columns=("id",)))
    with pytest.raises(ValueError, match="Invalid SQL identifier"):
        await settle(mode, driver.load_from_arrow("events", [(1,)], columns=("bad-col",)))
    with pytest.raises(ValueError, match="Invalid SQL identifier"):
        await settle(mode, driver.load_from_arrow("events", [{"bad col": 1}]))
    with pytest.raises(ValueError, match="Invalid SQL identifier"):
        await settle(mode, driver.load_from_arrow("events", [(1,)], columns=("id",), catalog="bad.cat"))
    assert fake.calls == []


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_load_from_arrow_stages_parquet_and_executes_copy_into(
    mode: Literal["sync", "async"],
    tmp_path: "Path",
) -> None:
    """``load_from_arrow(..., staging_uri=...)`` writes Parquet to staging storage and issues ``COPY INTO``."""
    fake: Any = _FakeSyncClient() if mode == "sync" else _FakeAsyncClient()
    driver = _make_driver(mode, client=fake)
    table = pa.table({"id": pa.array([10, 20], type=pa.int64()), "name": pa.array(["x", "y"], type=pa.string())})

    mem_store = SyncObjectStore("memory://")
    mem_uri = "memory://stage-bucket/events.parquet"
    inserted = await settle(
        mode,
        driver.load_from_arrow(
            "main.default.events",
            table,
            staging_uri=mem_uri,
            store=mem_store,
            format_options={"mergeSchema": "true"},
        ),
    )
    assert inserted == 2
    staged_bytes = bytes(mem_store.get("stage-bucket/events.parquet"))
    roundtrip = pq.read_table(pa.py_buffer(staged_bytes))
    assert roundtrip.to_pydict() == {"id": [10, 20], "name": ["x", "y"]}

    file_target = tmp_path / "staged.parquet"
    file_uri = f"file://{file_target}"
    inserted_file = await settle(
        mode,
        driver.load_from_arrow("events", table, staging_uri=file_uri),
    )
    assert inserted_file == 2
    assert pq.read_table(file_target).to_pydict() == {"id": [10, 20], "name": ["x", "y"]}

    dml_sqls = [payload["sql"] for name, payload in fake.calls if name == "execute_dml"]
    assert dml_sqls == [
        (
            "COPY INTO main.default.events FROM 'memory://stage-bucket/events.parquet' "
            "FILEFORMAT = PARQUET FORMAT_OPTIONS ('mergeSchema' = 'true')"
        ),
        f"COPY INTO events FROM '{file_uri}' FILEFORMAT = PARQUET",
    ]


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_load_from_arrow_closes_owned_staging_cursor_and_enables_gc(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``load_from_arrow`` enables GC on ``_PreparedDatabricksArrowLoad`` and closes only owned staging cursors."""
    from vertebra.db.adapters.databricks import driver as databricks_driver_mod
    from vertebra.db.arrow import ArrowCursor
    from vertebra.db.staging import ObjectStoreStaging

    assert databricks_driver_mod._PreparedDatabricksArrowLoad.__struct_config__.gc is True

    fake: Any = _FakeSyncClient() if mode == "sync" else _FakeAsyncClient()
    driver = _make_driver(mode, client=fake)
    mem_store = SyncObjectStore("memory://")
    mem_uri = "memory://stage-bucket/owned-close.parquet"

    closed_cursors: list[ArrowCursor] = []
    orig_close = ArrowCursor.close

    def _tracking_close(self: ArrowCursor) -> bool:
        closed_cursors.append(self)
        return orig_close(self)

    monkeypatch.setattr(ArrowCursor, "close", _tracking_close)

    table = pa.table({"id": pa.array([1, 2], type=pa.int64())})
    inserted = await settle(
        mode,
        driver.load_from_arrow("events", table, staging_uri=mem_uri, store=mem_store),
    )
    assert inserted == 2
    assert len(closed_cursors) == 1
    assert closed_cursors[0]._released is True

    closed_cursors.clear()

    def _fail_write_sync(*_args: Any, **_kwargs: Any) -> None:
        raise RuntimeError("staging failure")

    async def _fail_write_async(*_args: Any, **_kwargs: Any) -> None:
        raise RuntimeError("staging failure")

    monkeypatch.setattr(ObjectStoreStaging, "write_cursor_sync", _fail_write_sync)
    monkeypatch.setattr(ObjectStoreStaging, "write_cursor_async", _fail_write_async)

    with pytest.raises(RuntimeError, match="staging failure"):
        await settle(
            mode,
            driver.load_from_arrow("events", [(3,), (4,)], columns=("id",), staging_uri=mem_uri, store=mem_store),
        )
    assert len(closed_cursors) == 1
    assert closed_cursors[0]._released is True

    monkeypatch.undo()
    monkeypatch.setattr(ArrowCursor, "close", _tracking_close)
    closed_cursors.clear()

    caller_cursor = ArrowCursor.from_rows([(5,)], columns=("id",), threshold_rows=1)
    try:
        inserted_caller = await settle(
            mode,
            driver.load_from_arrow("events", caller_cursor, staging_uri=mem_uri, store=mem_store),
        )
        assert inserted_caller == 1
        assert closed_cursors == []
        assert caller_cursor._released is False
    finally:
        orig_close(caller_cursor)
