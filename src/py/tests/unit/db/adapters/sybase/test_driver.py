"""Mode-parametrized unit tests for SyncSybaseDriver, AsyncSybaseDriver, and lazy package exports."""

import importlib
import sys
from collections.abc import Callable, Mapping, Sequence
from typing import Any, Literal, cast

import msgspec
import pytest
from anyio import Event, create_task_group

from tests.unit.db._doubles import AsyncRecordingBroker, RecordingBroker, settle
from vertebra._sybase import AsyncSybaseClient, SyncSybaseClient
from vertebra._vertebra import InterfaceError, NotFoundError, OperationalError, PoolExhaustedError
from vertebra.db.adapters.sybase import (
    AsyncSybaseDriver,
    AsyncSybasePipeline,
    SyncSybaseDriver,
    SyncSybasePipeline,
)
from vertebra.db.adapters.sybase.config import SYBASE_DIALECT_TAG, SybaseConfig
from vertebra.db.adapters.sybase.core import SybaseCore
from vertebra.db.adapters.sybase.driver import _SybaseDriverBase
from vertebra.db.arrow import ArrowCursor
from vertebra.db.driver._async import AsyncDatabaseDriver
from vertebra.db.driver._sync import SyncDatabaseDriver
from vertebra.db.driver.capabilities import (
    AsyncPipeline,
    AsyncPipelineCapable,
    SyncPipeline,
    SyncPipelineCapable,
)
from vertebra.typing import reset_dependency_cache


class _ItemRow(msgspec.Struct, frozen=True):
    """Sample msgspec Struct used to verify typed row hydration."""

    id: int
    name: str


class _FakeSyncCursor:
    """Minimal synchronous Sybase cursor double recording lazy_begin."""

    def __init__(self, *, lazy_begin: bool = False) -> None:
        self.lazy_begin = lazy_begin
        self.arraysize = 1


class _FakeSyncClient:
    """In-memory synchronous Sybase client double matching SyncSybaseClient methods."""

    def __init__(
        self,
        *,
        fail_close: bool = False,
        empty_results: bool = False,
        fail_sql: str | None = None,
        fail_begin: bool = False,
        fail_savepoint: bool = False,
    ) -> None:
        self.fail_close = fail_close
        self.empty_results = empty_results
        self.fail_sql = fail_sql
        self.fail_begin = fail_begin
        self.fail_savepoint = fail_savepoint
        self.calls: list[tuple[str, Any]] = []
        self.lease_releasers: list[Callable[[], None]] = []
        self.close_count = 0
        self._closed = False
        self._in_transaction = False
        self.arrow_cursor = ArrowCursor(b"", rows=[(1, "alpha")], columns=("id", "name"))

    @property
    def closed(self) -> bool:
        """Return whether the fake client has been closed."""
        return self._closed

    @property
    def in_transaction(self) -> bool:
        """Return whether a transaction is active."""
        return self._in_transaction

    def connect(self) -> None:
        """Record connect call."""
        self.calls.append(("connect", None))
        self._closed = False

    def ping(self) -> bool:
        """Record ping call and return True."""
        self.calls.append(("ping", None))
        return True

    def close(self) -> None:
        """Record close call, optionally raising to verify lease release on error."""
        self.close_count += 1
        self._closed = True
        self.calls.append(("close", None))
        if self.fail_close:
            msg = "socket close failed"
            raise RuntimeError(msg)

    def use_database(self, database: str) -> None:
        """Record USE database command."""
        self.calls.append(("use_database", database))

    def attach_lease(self, release: Callable[[], None]) -> None:
        """Record an attached broker lease release callback."""
        self.calls.append(("attach_lease", None))
        self.lease_releasers.append(release)

    def release_lease(self) -> None:
        """Invoke and drain attached lease release callbacks."""
        self.calls.append(("release_lease", None))
        while self.lease_releasers:
            self.lease_releasers.pop()()

    def cursor(self, *, lazy_begin: bool = False) -> _FakeSyncCursor:
        """Return a fake sync cursor capturing lazy_begin."""
        self.calls.append(("cursor", lazy_begin))
        return _FakeSyncCursor(lazy_begin=lazy_begin)

    def cancel(self) -> None:
        """Record cancel call."""
        self.calls.append(("cancel", None))

    def fetch_rows(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        """Record fetch_rows call and return synthetic rows paired with column names."""
        self.calls.append(("fetch_rows", (sql, parameters)))
        if self.empty_results:
            return [], ("id", "name")
        return [(1, "alpha"), (2, "beta")], ("id", "name")

    def fetch_dicts(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        """Record fetch_dicts call and return synthetic dict rows."""
        self.calls.append(("fetch_dicts", (sql, parameters)))
        if self.fail_sql is not None and sql == self.fail_sql:
            msg = "query failed"
            raise OperationalError(msg)
        if self.empty_results:
            return []
        return [{"id": 1, "name": "alpha"}, {"id": 2, "name": "beta"}]

    def fetch_value(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> Any:
        """Record fetch_value call and return scalar or raise NotFoundError when empty."""
        self.calls.append(("fetch_value", (sql, parameters)))
        if self.empty_results:
            msg = "Query returned no rows"
            raise NotFoundError(msg)
        return "42"

    def execute_dml(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> tuple[int, int | None]:
        """Record execute_dml call and return affected count and None lastrowid."""
        self.calls.append(("execute_dml", (sql, parameters)))
        if self.fail_sql is not None and sql == self.fail_sql:
            msg = "query failed"
            raise OperationalError(msg)
        return 3, None

    def execute_many(
        self,
        sql: str,
        parameter_sets: Sequence[Sequence[Any] | Mapping[str, Any]],
    ) -> int:
        """Record execute_many call and return number of parameter sets."""
        self.calls.append(("execute_many", (sql, list(parameter_sets))))
        return len(parameter_sets)

    def begin(self, isolation_level: str | None = None) -> None:
        """Record begin call."""
        self.calls.append(("begin", isolation_level))
        if self.fail_begin:
            msg = "begin failed"
            raise OperationalError(msg)
        self._in_transaction = True

    def commit(self) -> None:
        """Record commit call."""
        self.calls.append(("commit", None))
        self._in_transaction = False

    def rollback(self) -> None:
        """Record rollback call."""
        self.calls.append(("rollback", None))
        self._in_transaction = False

    def savepoint(self, name: str) -> None:
        """Record savepoint call."""
        self.calls.append(("savepoint", name))
        if self.fail_savepoint:
            msg = "savepoint failed"
            raise OperationalError(msg)

    def rollback_to_savepoint(self, name: str) -> None:
        """Record rollback_to_savepoint call."""
        self.calls.append(("rollback_to_savepoint", name))

    def select_to_arrow(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> ArrowCursor:
        """Record select_to_arrow call and return synthetic ArrowCursor."""
        self.calls.append(("select_to_arrow", (sql, parameters)))
        return self.arrow_cursor

    def stream_arrow_batches(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        batch_size: int = 1024,
    ) -> list[ArrowCursor]:
        """Record stream_arrow_batches call and return two ArrowCursor chunks."""
        self.calls.append(("stream_arrow_batches", (sql, parameters, batch_size)))
        return [
            ArrowCursor(b"", rows=[(1, "alpha")], columns=("id", "name")),
            ArrowCursor(b"", rows=[(2, "beta")], columns=("id", "name")),
        ]

    def lease_stats(self) -> dict[str, int]:
        """Return synthetic broker lease counters."""
        return {"attached": len(self.lease_releasers)}

    def statement_cache_stats(self) -> dict[str, int] | None:
        """Return synthetic prepared statement cache counters."""
        return {"hits": 2, "misses": 1}


class _FakeAsyncClient:
    """In-memory asynchronous Sybase client double matching AsyncSybaseClient methods."""

    def __init__(
        self,
        *,
        fail_close: bool = False,
        empty_results: bool = False,
        fail_sql: str | None = None,
        fail_begin: bool = False,
        fail_savepoint: bool = False,
        rollback_hook: Callable[[], None] | None = None,
    ) -> None:
        self._inner = _FakeSyncClient(
            fail_close=fail_close,
            empty_results=empty_results,
            fail_sql=fail_sql,
            fail_begin=fail_begin,
            fail_savepoint=fail_savepoint,
        )
        self._rollback_hook = rollback_hook

    @property
    def calls(self) -> list[tuple[str, Any]]:
        """Expose recorded client calls."""
        return self._inner.calls

    @property
    def close_count(self) -> int:
        """Expose close call count."""
        return self._inner.close_count

    @property
    def closed(self) -> bool:
        """Expose closed state."""
        return self._inner.closed

    @property
    def in_transaction(self) -> bool:
        """Expose transaction state."""
        return self._inner.in_transaction

    @property
    def arrow_cursor(self) -> ArrowCursor:
        """Expose synthetic ArrowCursor."""
        return self._inner.arrow_cursor

    async def connect(self) -> None:
        """Record async connect."""
        self._inner.connect()

    async def ping(self) -> bool:
        """Record async ping."""
        return self._inner.ping()

    async def close(self) -> None:
        """Record async close."""
        self._inner.close()

    async def use_database(self, database: str) -> None:
        """Record async use_database."""
        self._inner.use_database(database)

    def attach_lease(self, release: Callable[[], None]) -> None:
        """Attach lease callback synchronously."""
        self._inner.attach_lease(release)

    def release_lease(self) -> None:
        """Release lease callback synchronously."""
        self._inner.release_lease()

    def cursor(self, *, lazy_begin: bool = False) -> _FakeSyncCursor:
        """Return fake cursor synchronously."""
        return self._inner.cursor(lazy_begin=lazy_begin)

    def cancel(self) -> None:
        """Record non-blocking cancel synchronously."""
        self._inner.cancel()

    async def fetch_rows(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        """Async fetch_rows."""
        return self._inner.fetch_rows(sql, parameters)

    async def fetch_dicts(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        """Async fetch_dicts."""
        return self._inner.fetch_dicts(sql, parameters)

    async def fetch_value(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> Any:
        """Async fetch_value."""
        return self._inner.fetch_value(sql, parameters)

    async def execute_dml(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> tuple[int, int | None]:
        """Async execute_dml."""
        return self._inner.execute_dml(sql, parameters)

    async def execute_many(
        self,
        sql: str,
        parameter_sets: Sequence[Sequence[Any] | Mapping[str, Any]],
    ) -> int:
        """Async execute_many."""
        return self._inner.execute_many(sql, parameter_sets)

    async def begin(self, isolation_level: str | None = None) -> None:
        """Async begin."""
        self._inner.begin(isolation_level)

    async def commit(self) -> None:
        """Async commit."""
        self._inner.commit()

    async def rollback(self) -> None:
        """Async rollback with optional hook for cancellation shielding tests."""
        self._inner.rollback()
        if self._rollback_hook is not None:
            self._rollback_hook()

    async def savepoint(self, name: str) -> None:
        """Async savepoint."""
        self._inner.savepoint(name)

    async def rollback_to_savepoint(self, name: str) -> None:
        """Async rollback_to_savepoint."""
        self._inner.rollback_to_savepoint(name)

    async def select_to_arrow(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> ArrowCursor:
        """Async select_to_arrow."""
        return self._inner.select_to_arrow(sql, parameters)

    async def stream_arrow_batches(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        batch_size: int = 1024,
    ) -> list[ArrowCursor]:
        """Async stream_arrow_batches."""
        return self._inner.stream_arrow_batches(sql, parameters, batch_size)

    def lease_stats(self) -> dict[str, int]:
        """Return lease stats synchronously."""
        return self._inner.lease_stats()

    def statement_cache_stats(self) -> dict[str, int] | None:
        """Return statement cache stats synchronously."""
        return self._inner.statement_cache_stats()


def _make_driver(
    mode: Literal["sync", "async"],
    *,
    config: SybaseConfig | str | None = None,
    client: Any = None,
    broker: Any = None,
) -> Any:
    """Instantiate SyncSybaseDriver or AsyncSybaseDriver according to ``mode``."""
    cfg = config if config is not None else SybaseConfig(host="ase.local", port=5000, database="master")
    if mode == "sync":
        return SyncSybaseDriver(cfg, broker=broker, client=client)
    return AsyncSybaseDriver(cfg, broker=broker, client=client)


@pytest.mark.parametrize(
    ("driver_cls", "mode_base_cls"),
    [
        (SyncSybaseDriver, SyncDatabaseDriver),
        (AsyncSybaseDriver, AsyncDatabaseDriver),
    ],
)
def test_driver_mro_and_slots(driver_cls: type[Any], mode_base_cls: type[Any]) -> None:
    """_SybaseDriverBase precedes the sync/async base driver and slots stay minimal."""
    mro = driver_cls.__mro__
    assert mro.index(_SybaseDriverBase) < mro.index(mode_base_cls)
    assert driver_cls.__slots__ == ("_client", "_in_transaction")
    assert driver_cls.dialect == "sybase"
    assert driver_cls.dialect_tag == SYBASE_DIALECT_TAG


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_lease_attach_on_connect_and_release_on_close_even_when_close_raises(
    mode: Literal["sync", "async"],
) -> None:
    """Checkout lease attaches on connect() and releases on close(), even if client.close() raises."""
    broker: Any = RecordingBroker() if mode == "sync" else AsyncRecordingBroker()
    fake: Any = _FakeSyncClient(fail_close=True) if mode == "sync" else _FakeAsyncClient(fail_close=True)
    driver = _make_driver(mode, client=fake, broker=broker)

    connected = await settle(mode, driver.connect())
    assert connected is driver
    assert broker.events == ["acquire"]

    with pytest.raises(RuntimeError, match="socket close failed"):
        await settle(mode, driver.close())

    assert driver.closed is True
    assert broker.events == ["acquire", "release"]
    assert fake.close_count == 1

    await settle(mode, driver.close())
    assert fake.close_count == 1


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_lease_failure_closes_fresh_client_and_reraises_pool_exhausted(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When broker lease acquisition fails on connect(), a freshly created client is closed before re-raising."""
    broker: Any = RecordingBroker(refuse=True) if mode == "sync" else AsyncRecordingBroker(refuse=True)
    fresh_client: Any = _FakeSyncClient() if mode == "sync" else _FakeAsyncClient()
    factory_attr = "create_sync_rust_client" if mode == "sync" else "create_async_rust_client"
    monkeypatch.setattr(SybaseCore, factory_attr, classmethod(lambda cls, cfg: fresh_client))

    driver = _make_driver(mode, broker=broker)
    with pytest.raises(PoolExhaustedError):
        await settle(mode, driver.connect())

    assert fresh_client.close_count == 1
    assert driver._client is None


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_connect_database_and_use_database_share_broker(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """connect_database builds a driver for the target database sharing the broker, and use_database updates config."""
    broker: Any = RecordingBroker() if mode == "sync" else AsyncRecordingBroker()
    fake: Any = _FakeSyncClient() if mode == "sync" else _FakeAsyncClient()
    driver = _make_driver(mode, client=fake, broker=broker)

    unconnected = await settle(mode, driver.connect_database("hr", connect=False))
    assert type(unconnected) is type(driver)
    assert unconnected.config.database == "hr"
    assert unconnected.broker is broker
    assert unconnected._client is None

    billing_client: Any = _FakeSyncClient() if mode == "sync" else _FakeAsyncClient()
    factory_attr = "create_sync_rust_client" if mode == "sync" else "create_async_rust_client"
    monkeypatch.setattr(SybaseCore, factory_attr, classmethod(lambda cls, cfg: billing_client))

    connected = await settle(mode, driver.connect_database("billing", connect=True))
    assert connected.config.database == "billing"
    assert connected.broker is broker
    assert connected._client is billing_client
    assert ("connect", None) in billing_client.calls

    await settle(mode, driver.use_database("reporting"))
    assert driver.config.database == "reporting"
    assert ("use_database", "reporting") in fake.calls

    await settle(mode, connected.close())


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_transaction_rollback_on_error_and_savepoint_validation(
    mode: Literal["sync", "async"],
) -> None:
    """transaction() commits on success, rolls back on error, and savepoint rejects bad names before client calls."""
    fake: Any = _FakeSyncClient() if mode == "sync" else _FakeAsyncClient()
    driver = _make_driver(mode, client=fake)

    if mode == "sync":
        with pytest.raises(ValueError, match="boom"), driver.transaction():
            assert driver.in_transaction is True
            msg = "boom"
            raise ValueError(msg)
    else:
        with pytest.raises(ValueError, match="boom"):
            async with driver.transaction():
                assert driver.in_transaction is True
                msg = "boom"
                raise ValueError(msg)

    assert driver.in_transaction is False
    tx_events = [name for name, _ in fake.calls if name in {"begin", "commit", "rollback"}]
    assert tx_events == ["begin", "rollback"]

    await settle(mode, driver.savepoint("sp_one"))
    await settle(mode, driver.rollback_to_savepoint("sp_one"))
    assert ("savepoint", "sp_one") in fake.calls
    assert ("rollback_to_savepoint", "sp_one") in fake.calls

    before_count = len(fake.calls)
    with pytest.raises(ValueError):
        await settle(mode, driver.savepoint("bad;name"))
    with pytest.raises(ValueError):
        await settle(mode, driver.rollback_to_savepoint("bad;name"))
    assert len(fake.calls) == before_count


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_single_call_queries_arrow_and_unsupported_bulk_load(
    mode: Literal["sync", "async"],
) -> None:
    """Single-call queries, typed hydration, Arrow streaming, cancel, and load_from_arrow follow the contract."""
    fake: Any = _FakeSyncClient() if mode == "sync" else _FakeAsyncClient()
    driver = _make_driver(mode, client=fake)

    cur = driver.cursor(lazy_begin=True)
    assert cur.lazy_begin is True
    assert await settle(mode, driver.ping()) is True
    assert await settle(mode, driver.execute("DELETE FROM items WHERE id = ?", [1])) == 3
    assert await settle(mode, driver.execute_dml("UPDATE items SET name = ?", ["x"])) == (3, None)
    assert await settle(mode, driver.execute_many("INSERT INTO items VALUES (?)", [(1,), (2,)])) == 2
    assert await settle(mode, driver.execute_many("INSERT INTO items VALUES (?)", [])) == 0

    rows, cols = await settle(mode, driver.execute_with_description("SELECT id, name FROM items"))
    assert rows == [(1, "alpha"), (2, "beta")]
    assert cols == ("id", "name")
    assert await settle(mode, driver.execute_tuples("SELECT id, name FROM items")) == [(1, "alpha"), (2, "beta")]

    assert await settle(mode, driver.select("SELECT id, name FROM items")) == [
        {"id": 1, "name": "alpha"},
        {"id": 2, "name": "beta"},
    ]
    assert await settle(mode, driver.select("SELECT id, name FROM items", schema_type=_ItemRow)) == [
        _ItemRow(id=1, name="alpha"),
        _ItemRow(id=2, name="beta"),
    ]
    assert await settle(mode, driver.select_one("SELECT id, name FROM items")) == {"id": 1, "name": "alpha"}
    assert await settle(mode, driver.select_one_or_none("SELECT id, name FROM items")) == {"id": 1, "name": "alpha"}
    assert await settle(mode, driver.select_value("SELECT count(*) FROM items", value_type=int)) == 42

    arrow = await settle(mode, driver.select_to_arrow("SELECT id, name FROM items"))
    assert arrow is fake.arrow_cursor

    if mode == "sync":
        batches = list(driver.stream_arrow_batches("SELECT id, name FROM items", batch_size=1))
    else:
        batches = [batch async for batch in driver.stream_arrow_batches("SELECT id, name FROM items", batch_size=1)]
    assert len(batches) == 2
    assert all(isinstance(batch, ArrowCursor) for batch in batches)

    assert driver.lease_stats() == {"attached": 0}
    assert driver.statement_cache_stats() == {"hits": 2, "misses": 1}

    await settle(mode, driver.cancel())
    assert ("cancel", None) in fake.calls

    assert await settle(mode, driver.load_from_arrow("items", [{"id": 1}])) == 1
    assert fake.calls[-1] == ("execute_many", ("INSERT INTO items (id) VALUES (?)", [(1,)]))

    empty_fake: Any = _FakeSyncClient(empty_results=True) if mode == "sync" else _FakeAsyncClient(empty_results=True)
    empty_driver = _make_driver(mode, client=empty_fake)
    with pytest.raises(NotFoundError):
        await settle(mode, empty_driver.select_one("SELECT id FROM items WHERE 1 = 0"))
    assert await settle(mode, empty_driver.select_one_or_none("SELECT id FROM items WHERE 1 = 0")) is None
    with pytest.raises(NotFoundError):
        await settle(mode, empty_driver.select_value("SELECT id FROM items WHERE 1 = 0"))

    await settle(mode, driver.close())
    with pytest.raises(OperationalError, match="closed"):
        await settle(mode, driver.select("SELECT 1"))


@pytest.mark.anyio
async def test_async_transaction_rolls_back_under_shielded_cancel_scope() -> None:
    """Cancellation inside AsyncSybaseDriver.transaction() runs rollback under a shielded scope."""
    rollback_finished = Event()
    entered = Event()
    fake = _FakeAsyncClient(rollback_hook=rollback_finished.set)
    driver = AsyncSybaseDriver(SybaseConfig(), client=cast("Any", fake))

    async def _worker() -> None:
        async with driver.transaction():
            entered.set()
            await Event().wait()

    async with create_task_group() as group:
        group.start_soon(_worker)
        await entered.wait()
        group.cancel_scope.cancel()

    assert rollback_finished.is_set()
    assert driver.in_transaction is False
    assert [name for name, _ in fake.calls if name in {"begin", "commit", "rollback"}] == ["begin", "rollback"]


def test_sybase_package_lazy_exports_do_not_import_native_module(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """dir(vertebra.db.adapters.sybase) exposes all nine exports without importing vertebra._sybase."""
    monkeypatch.setitem(sys.modules, "vertebra._sybase", None)
    reset_dependency_cache("vertebra._sybase")
    try:
        pkg = importlib.import_module("vertebra.db.adapters.sybase")
        expected = (
            "SYBASE_DIALECT_TAG",
            "ArrowCursor",
            "AsyncSybaseDriver",
            "AsyncSybasePipeline",
            "SybaseConfig",
            "SybaseCore",
            "SyncSybaseDriver",
            "SyncSybasePipeline",
            "rewrite_sybase_placeholders",
        )
        assert pkg.__all__ == expected
        assert set(expected).issubset(set(dir(pkg)))
        assert pkg.SYBASE_DIALECT_TAG == 16
        assert pkg.SybaseConfig is SybaseConfig
        assert pkg.SybaseCore is SybaseCore
        assert pkg.SyncSybaseDriver is SyncSybaseDriver
        assert pkg.AsyncSybaseDriver is AsyncSybaseDriver
        assert pkg.SyncSybasePipeline is SyncSybasePipeline
        assert pkg.AsyncSybasePipeline is AsyncSybasePipeline
        assert pkg.ArrowCursor is ArrowCursor
        assert callable(pkg.rewrite_sybase_placeholders)
    finally:
        reset_dependency_cache("vertebra._sybase")


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_pipeline_execution_savepoints_and_rollback(
    mode: Literal["sync", "async"],
) -> None:
    """pipeline() executes queued ops in order with zero eager I/O, supports nested savepoints, and rolls back errors."""
    fake: Any = _FakeSyncClient(fail_sql="BAD_SQL") if mode == "sync" else _FakeAsyncClient(fail_sql="BAD_SQL")
    driver = _make_driver(mode, client=fake)

    if mode == "sync":
        sync_driver: SyncSybaseDriver = driver
        assert isinstance(sync_driver, SyncPipelineCapable)
        with sync_driver.pipeline() as empty_pipe:
            assert isinstance(empty_pipe, SyncPipeline)
            assert isinstance(empty_pipe, SyncSybasePipeline)
        assert fake.calls == []

        with sync_driver.pipeline() as pipe:
            pipe.execute("INSERT INTO items VALUES (?)", [1])
            pipe.select("SELECT id, name FROM items", [])
            assert fake.calls == []
            out = pipe.results()
            assert out == [3, [{"id": 1, "name": "alpha"}, {"id": 2, "name": "beta"}]]
            pipe.execute("INSERT INTO items VALUES (?)", [2])
    else:
        async_driver: AsyncSybaseDriver = driver
        assert isinstance(async_driver, AsyncPipelineCapable)
        async with async_driver.pipeline() as empty_pipe:
            assert isinstance(empty_pipe, AsyncPipeline)
            assert isinstance(empty_pipe, AsyncSybasePipeline)
        assert fake.calls == []

        async with async_driver.pipeline() as pipe:
            pipe.execute("INSERT INTO items VALUES (?)", [1])
            pipe.select("SELECT id, name FROM items", [])
            assert fake.calls == []
            out = await pipe.results()
            assert out == [3, [{"id": 1, "name": "alpha"}, {"id": 2, "name": "beta"}]]
            pipe.execute("INSERT INTO items VALUES (?)", [2])

    in_tx = driver.in_transaction
    assert in_tx is False
    assert [name for name, _ in fake.calls] == [
        "begin",
        "execute_dml",
        "fetch_dicts",
        "execute_dml",
        "commit",
    ]

    fake.calls.clear()
    await settle(mode, driver.begin())
    in_tx = driver.in_transaction
    assert in_tx is True

    if mode == "sync":
        with driver.pipeline() as nested_ok:
            nested_ok.execute("INSERT INTO items VALUES (?)", [3])
            assert nested_ok.results() == [3]
    else:
        async with driver.pipeline() as nested_ok:
            nested_ok.execute("INSERT INTO items VALUES (?)", [3])
            assert await nested_ok.results() == [3]

    in_tx = driver.in_transaction
    assert in_tx is True
    assert [name for name, _ in fake.calls] == ["begin", "savepoint", "execute_dml"]
    first_sp = fake.calls[1][1]
    assert isinstance(first_sp, str) and first_sp.startswith("_vtb_pipe_")

    fake.calls.clear()
    if mode == "sync":
        with pytest.raises(OperationalError, match="query failed"), driver.pipeline() as nested_fail:
            nested_fail.execute("INSERT INTO items VALUES (?)", [4])
            nested_fail.execute("BAD_SQL")
            nested_fail.results()
    else:
        with pytest.raises(OperationalError, match="query failed"):
            async with driver.pipeline() as nested_fail:
                nested_fail.execute("INSERT INTO items VALUES (?)", [4])
                nested_fail.execute("BAD_SQL")
                await nested_fail.results()

    in_tx = driver.in_transaction
    assert in_tx is True
    assert len(fake.calls) == 4
    second_sp = fake.calls[0][1]
    assert isinstance(second_sp, str) and second_sp.startswith("_vtb_pipe_")
    assert second_sp != first_sp
    assert fake.calls == [
        ("savepoint", second_sp),
        ("execute_dml", ("INSERT INTO items VALUES (?)", [4])),
        ("execute_dml", ("BAD_SQL", None)),
        ("rollback_to_savepoint", second_sp),
    ]
    await settle(mode, driver.rollback())
    in_tx = driver.in_transaction
    assert in_tx is False

    fake.calls.clear()
    if mode == "sync":
        with pytest.raises(RuntimeError, match="abort"), driver.pipeline() as body_abort:
            body_abort.execute("INSERT INTO items VALUES (?)", [5])
            assert body_abort.results() == [3]
            body_abort.execute("INSERT INTO items VALUES (?)", [6])
            msg = "abort"
            raise RuntimeError(msg)
    else:
        with pytest.raises(RuntimeError, match="abort"):
            async with driver.pipeline() as body_abort:
                body_abort.execute("INSERT INTO items VALUES (?)", [5])
                assert await body_abort.results() == [3]
                body_abort.execute("INSERT INTO items VALUES (?)", [6])
                msg = "abort"
                raise RuntimeError(msg)

    in_tx = driver.in_transaction
    assert in_tx is False
    assert [name for name, _ in fake.calls] == ["begin", "execute_dml", "rollback"]


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("payload_kind", ["table", "record_batch", "record_batch_reader", "arrow_cursor", "empty"])
async def test_load_from_arrow_payloads_and_identifier_validation(
    mode: Literal["sync", "async"],
    payload_kind: Literal["table", "record_batch", "record_batch_reader", "arrow_cursor", "empty"],
) -> None:
    """load_from_arrow coerces Arrow payloads into batched execute_many inserts and validates identifiers."""
    pa = pytest.importorskip("pyarrow")
    fake: Any = _FakeSyncClient() if mode == "sync" else _FakeAsyncClient()
    driver = _make_driver(mode, client=fake)

    batch1 = pa.record_batch({"id": [1, 2], "name": ["alpha", "beta"]})
    batch2 = pa.record_batch({"id": [3], "name": ["gamma"]})

    if payload_kind == "table":
        payload: Any = pa.Table.from_batches([batch1, batch2])
        expected_batches = [[(1, "alpha"), (2, "beta")], [(3, "gamma")]]
    elif payload_kind == "record_batch":
        payload = batch1
        expected_batches = [[(1, "alpha"), (2, "beta")]]
    elif payload_kind == "record_batch_reader":
        payload = pa.RecordBatchReader.from_batches(batch1.schema, [batch1, batch2])
        expected_batches = [[(1, "alpha"), (2, "beta")], [(3, "gamma")]]
    elif payload_kind == "arrow_cursor":
        payload = ArrowCursor.from_rows([(1, "alpha"), (2, "beta")], ("id", "name"))
        expected_batches = [[(1, "alpha"), (2, "beta")]]
    else:
        payload = pa.table({"id": pa.array([], type=pa.int64()), "name": pa.array([], type=pa.string())})
        expected_batches = []

    inserted = await settle(mode, driver.load_from_arrow("dbo.items", payload))
    expected_total = sum(len(chunk) for chunk in expected_batches)
    assert inserted == expected_total
    recorded = [call for call in fake.calls if call[0] == "execute_many"]
    assert recorded == [
        ("execute_many", ("INSERT INTO dbo.items (id, name) VALUES (?, ?)", chunk)) for chunk in expected_batches
    ]

    before_validation_calls = len(fake.calls)
    with pytest.raises(ValueError, match="Invalid SQL identifier"):
        await settle(mode, driver.load_from_arrow("bad;items", [{"id": 1}]))
    with pytest.raises(ValueError, match="Invalid SQL identifier"):
        await settle(mode, driver.load_from_arrow("items", [{"id": 1}], columns=["dbo.id"]))
    assert len(fake.calls) == before_validation_calls


@pytest.mark.parametrize("client_cls", [SyncSybaseClient, AsyncSybaseClient])
@pytest.mark.parametrize(
    ("dsn", "kwargs", "expected"),
    [
        pytest.param(None, {}, False, id="default-opt-out"),
        pytest.param(None, {"enable_lowercase_column_names": True}, True, id="explicit-true-kwarg"),
        pytest.param(
            "sybase://sa@127.0.0.1:5000/master?enable_lowercase_column_names=true",
            {},
            True,
            id="dsn-query-param",
        ),
        pytest.param(
            "sybase://sa@127.0.0.1:5000/master?enable_lowercase_column_names=true",
            {"enable_lowercase_column_names": None},
            True,
            id="none-kwarg-preserves-dsn",
        ),
        pytest.param(
            "sybase://sa@127.0.0.1:5000/master?enable_lowercase_column_names=true",
            {"enable_lowercase_column_names": False},
            False,
            id="kwarg-overrides-dsn",
        ),
    ],
)
def test_native_sybase_client_enable_lowercase_column_names(
    client_cls: type[SyncSybaseClient | AsyncSybaseClient],
    dsn: str | None,
    kwargs: dict[str, Any],
    expected: bool,
) -> None:
    """Native Sybase clients default enable_lowercase_column_names to False and let kwargs override DSN."""
    client = client_cls(**kwargs) if dsn is None else client_cls(dsn, **kwargs)
    assert client.enable_lowercase_column_names is expected


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("nested", [False, True])
@pytest.mark.parametrize("flush_via_exit", [False, True])
async def test_pipeline_clears_queue_sets_failed_and_skips_rollback_when_tx_start_fails(
    mode: Literal["sync", "async"],
    nested: bool,
    flush_via_exit: bool,
) -> None:
    """When _ensure_tx_started raises, pipeline clears its queue, marks _failed, and skips rollback."""
    fake: Any = (
        _FakeSyncClient(fail_begin=not nested, fail_savepoint=nested)
        if mode == "sync"
        else _FakeAsyncClient(fail_begin=not nested, fail_savepoint=nested)
    )
    driver = _make_driver(mode, client=fake)
    if nested:
        await settle(mode, driver.begin())
        fake.calls.clear()

    expected_msg = "savepoint failed" if nested else "begin failed"
    pipe: Any = driver.pipeline()
    if mode == "sync":
        with pytest.raises(OperationalError, match=expected_msg), pipe:
            pipe.execute("INSERT INTO items VALUES (?)", [1])
            pipe.select("SELECT id FROM items")
            if not flush_via_exit:
                pipe.results()
        assert pipe.results() == []
    else:
        with pytest.raises(OperationalError, match=expected_msg):
            async with pipe:
                pipe.execute("INSERT INTO items VALUES (?)", [1])
                pipe.select("SELECT id FROM items")
                if not flush_via_exit:
                    await pipe.results()
        assert await pipe.results() == []

    assert pipe._queue == []
    assert pipe._failed is True
    assert pipe._tx_active is False
    recorded_names = [name for name, _ in fake.calls]
    assert recorded_names == (["savepoint"] if nested else ["begin"])


@pytest.mark.parametrize("client_cls", [SyncSybaseClient, AsyncSybaseClient])
@pytest.mark.parametrize(
    ("dsn", "kwargs", "expected"),
    [
        pytest.param(None, {}, False, id="default-opt-out"),
        pytest.param(None, {"allow_plaintext_login": True}, True, id="explicit-true-kwarg"),
        pytest.param(
            "sybase://sa@127.0.0.1:5000/master?allow_plaintext_login=true",
            {},
            True,
            id="dsn-query-param",
        ),
        pytest.param(
            "sybase://sa@127.0.0.1:5000/master?allow_plaintext_login=true",
            {"allow_plaintext_login": None},
            True,
            id="none-kwarg-preserves-dsn",
        ),
        pytest.param(
            "sybase://sa@127.0.0.1:5000/master?allow_plaintext_login=true",
            {"allow_plaintext_login": False},
            False,
            id="kwarg-overrides-dsn",
        ),
    ],
)
def test_native_sybase_client_allow_plaintext_login(
    client_cls: type[SyncSybaseClient | AsyncSybaseClient],
    dsn: str | None,
    kwargs: dict[str, Any],
    expected: bool,
) -> None:
    """Native Sybase clients default allow_plaintext_login to False and let kwargs override DSN."""
    client = client_cls(**kwargs) if dsn is None else client_cls(dsn, **kwargs)
    assert client.allow_plaintext_login is expected


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_sybase_driver_lazily_creates_client_on_first_use(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify SyncSybaseDriver and AsyncSybaseDriver lazily create a native client before connect()."""
    fake: Any = _FakeSyncClient() if mode == "sync" else _FakeAsyncClient()
    factory_attr = "create_sync_rust_client" if mode == "sync" else "create_async_rust_client"
    monkeypatch.setattr(SybaseCore, factory_attr, classmethod(lambda cls, cfg: fake))

    driver = _make_driver(mode)
    assert driver._client is None
    cur = driver.cursor()
    assert cur is not None
    assert driver._client is fake
    assert await settle(mode, driver.ping()) is True
    await settle(mode, driver.close())
    with pytest.raises(OperationalError, match="closed"):
        driver.cursor()


class _OneSlotBrokerBase:
    """Shared single-slot lease accounting for sync and async broker test doubles."""

    def __init__(self) -> None:
        self.acquire_count = 0
        self.release_count = 0
        self.active = 0

    def _take_slot(self) -> Any:
        self.acquire_count += 1
        if self.active >= 1:
            return None
        self.active += 1
        broker = self

        class _Grant:
            slot_index = 0
            generation = broker.acquire_count

            def release(self) -> None:
                broker.release(0, self.generation)

        return _Grant()

    def release(self, slot_index: int, generation: int) -> None:
        _ = (slot_index, generation)
        self.release_count += 1
        self.active = max(0, self.active - 1)

    def quarantine(self, lease: Any, /) -> None:
        _ = lease


class _SyncOneSlotBroker(_OneSlotBrokerBase):
    """Single-slot synchronous broker double enforcing at most one live lease."""

    def acquire(self, *, bind_key: str | None = "default", worker_id: int | None = None) -> Any:
        _ = (bind_key, worker_id)
        return self._take_slot()


class _AsyncOneSlotBroker(_OneSlotBrokerBase):
    """Single-slot asynchronous broker double enforcing at most one live lease."""

    async def acquire(self, *, bind_key: str | None = "default", worker_id: int | None = None) -> Any:
        _ = (bind_key, worker_id)
        return self._take_slot()


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_connect_after_lazy_open_reuses_single_broker_lease(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """connect() after lazy _ensure_open()/_ensure_open_async() does not double-acquire on a 1-slot broker."""
    broker: _OneSlotBrokerBase = _SyncOneSlotBroker() if mode == "sync" else _AsyncOneSlotBroker()
    fake: Any = _FakeSyncClient() if mode == "sync" else _FakeAsyncClient()
    factory_attr = "create_sync_rust_client" if mode == "sync" else "create_async_rust_client"
    monkeypatch.setattr(SybaseCore, factory_attr, classmethod(lambda cls, cfg: fake))

    driver = _make_driver(mode, broker=broker)
    if mode == "sync":
        _ = driver.cursor()
    else:
        assert await driver.ping() is True
    assert broker.acquire_count == 1
    assert broker.active == 1

    connected = await settle(mode, driver.connect())
    assert connected is driver
    assert broker.acquire_count == 1
    assert broker.active == 1
    assert ("connect", None) in fake.calls

    await settle(mode, driver.close())
    assert broker.release_count == 1
    assert broker.active == 0


@pytest.mark.anyio
async def test_async_lazy_open_acquires_broker_lease_and_cleans_up_on_exhaustion(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AsyncSybaseDriver lazy async operations acquire broker leases, clean up on exhaustion, and reject sync cursor checkout."""
    broker = _AsyncOneSlotBroker()
    held_lease = await broker.acquire()
    assert held_lease is not None
    fresh_client = _FakeAsyncClient()
    monkeypatch.setattr(SybaseCore, "create_async_rust_client", classmethod(lambda cls, cfg: fresh_client))

    driver = AsyncSybaseDriver(SybaseConfig(host="ase.local", port=5000, database="master"), broker=broker)
    with pytest.raises(InterfaceError, match="Async broker transport"):
        driver.cursor()
    assert driver._client is None

    with pytest.raises(PoolExhaustedError):
        await driver.select("SELECT 1")
    assert fresh_client.close_count == 1
    assert driver._client is None

    held_lease.release()
    assert broker.active == 0
    retry_client = _FakeAsyncClient()
    monkeypatch.setattr(SybaseCore, "create_async_rust_client", classmethod(lambda cls, cfg: retry_client))
    rows = await driver.select("SELECT id, name FROM items")
    assert len(rows) == 2
    assert broker.active == 1
    await driver.close()
    assert broker.active == 0
