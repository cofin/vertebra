"""Mode-parametrized unit tests for ``SyncDB2Driver``, ``AsyncDB2Driver``, and Db2 pools."""

import asyncio
import importlib
import sys
import threading
from collections.abc import Callable, Sequence
from typing import Any, Literal, cast

import msgspec
import pytest
from anyio import Event, create_task_group

from vertebra._vertebra import InterfaceError, LeaseBroker, NotSupportedError, OperationalError
from vertebra.db.adapters.db2 import AsyncDB2Driver, AsyncDB2Pipeline, SyncDB2Driver, SyncDB2Pipeline
from vertebra.db.adapters.db2.config import DB2Config
from vertebra.db.adapters.db2.driver import AsyncDB2Pool, SyncDB2Pool, _DB2DriverBase
from vertebra.db.arrow import ArrowCursor
from vertebra.db.driver.capabilities import AsyncPipeline, AsyncPipelineCapable, SyncPipeline, SyncPipelineCapable

type _Mode = Literal["sync", "async"]


class _ItemRow(msgspec.Struct, frozen=True):
    """Hydrated schema type for Db2 ``select(..., schema_type=...)`` tests."""

    id: int
    label: str


class _FakeSyncLobReader:
    """Fake native ``SyncDB2LobReader`` tracking chunk reads, close, and optional pool return."""

    __slots__ = ("_chunks", "_on_close", "_pos", "closed", "is_binary", "total_length")

    def __init__(
        self,
        chunks: Sequence[bytes],
        *,
        is_binary: bool = True,
        on_close: Callable[[], None] | None = None,
    ) -> None:
        self._chunks = list(chunks)
        self._pos = 0
        self._on_close = on_close
        self.is_binary = is_binary
        self.total_length = sum(len(chunk) for chunk in self._chunks)
        self.closed = False

    def read(self, size: int | None = None) -> bytes:
        """Return the next chunk or empty bytes at EOF."""
        _ = size
        if self.closed or self._pos >= len(self._chunks):
            return b""
        chunk = self._chunks[self._pos]
        self._pos += 1
        return chunk

    def close(self) -> None:
        """Close the LOB stream idempotently and invoke any pool-return callback."""
        if not self.closed:
            self.closed = True
            if self._on_close is not None:
                self._on_close()

    def __iter__(self) -> "_FakeSyncLobReader":
        return self

    def __next__(self) -> bytes:
        chunk = self.read()
        if not chunk:
            self.close()
            raise StopIteration
        return chunk

    def __enter__(self) -> "_FakeSyncLobReader":
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> Literal[False]:
        self.close()
        return False


class _FakeAsyncLobReader:
    """Fake native ``AsyncDB2LobReader`` tracking chunk reads, close, and optional pool return."""

    __slots__ = ("_chunks", "_on_close", "_pos", "closed", "is_binary", "total_length")

    def __init__(
        self,
        chunks: Sequence[bytes],
        *,
        is_binary: bool = True,
        on_close: Callable[[], None] | None = None,
    ) -> None:
        self._chunks = list(chunks)
        self._pos = 0
        self._on_close = on_close
        self.is_binary = is_binary
        self.total_length = sum(len(chunk) for chunk in self._chunks)
        self.closed = False

    async def read(self, size: int | None = None) -> bytes:
        """Return the next chunk asynchronously or empty bytes at EOF."""
        _ = size
        if self.closed or self._pos >= len(self._chunks):
            return b""
        chunk = self._chunks[self._pos]
        self._pos += 1
        return chunk

    async def close(self) -> None:
        """Close the async LOB stream idempotently and invoke any pool-return callback."""
        if not self.closed:
            self.closed = True
            if self._on_close is not None:
                self._on_close()

    def __aiter__(self) -> "_FakeAsyncLobReader":
        return self

    async def __anext__(self) -> bytes:
        chunk = await self.read()
        if not chunk:
            await self.close()
            raise StopAsyncIteration
        return chunk

    async def __aenter__(self) -> "_FakeAsyncLobReader":
        return self

    async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> Literal[False]:
        await self.close()
        return False


class _FakeSyncArrowStream:
    """Fake native ``SyncDB2ArrowStream`` yielding batches lazily and tracking close."""

    __slots__ = ("_batches", "_on_close", "_pos", "closed")

    def __init__(
        self,
        batches: Sequence[ArrowCursor],
        *,
        on_close: Callable[[], None] | None = None,
    ) -> None:
        self._batches = list(batches)
        self._pos = 0
        self._on_close = on_close
        self.closed = False

    def close(self) -> None:
        """Mark the Arrow stream closed and run any cleanup callback once."""
        if not self.closed:
            self.closed = True
            if self._on_close is not None:
                self._on_close()

    def __iter__(self) -> "_FakeSyncArrowStream":
        return self

    def __next__(self) -> ArrowCursor:
        if self.closed or self._pos >= len(self._batches):
            self.close()
            raise StopIteration
        item = self._batches[self._pos]
        self._pos += 1
        return item


class _FakeAsyncArrowStream:
    """Fake native ``AsyncDB2ArrowStream`` yielding batches lazily and tracking close."""

    __slots__ = ("_batches", "_on_close", "_pos", "closed")

    def __init__(
        self,
        batches: Sequence[ArrowCursor],
        *,
        on_close: Callable[[], None] | None = None,
    ) -> None:
        self._batches = list(batches)
        self._pos = 0
        self._on_close = on_close
        self.closed = False

    async def close(self) -> None:
        """Mark the async Arrow stream closed and run any cleanup callback once."""
        if not self.closed:
            self.closed = True
            if self._on_close is not None:
                self._on_close()

    def __aiter__(self) -> "_FakeAsyncArrowStream":
        return self

    async def __anext__(self) -> ArrowCursor:
        if self.closed or self._pos >= len(self._batches):
            await self.close()
            raise StopAsyncIteration
        item = self._batches[self._pos]
        self._pos += 1
        return item


class _FakeCursor:
    """Fake native Db2 cursor recording ``lazy_begin`` and statement execution calls."""

    __slots__ = ("calls", "closed", "lazy_begin")

    def __init__(self, *, lazy_begin: bool) -> None:
        self.lazy_begin = lazy_begin
        self.closed = False
        self.calls: list[tuple[str, Any]] = []


class _FakeNativeClient:
    """Fake native Db2 client supporting both sync and async modes for offline unit tests."""

    def __init__(
        self,
        *,
        async_mode: bool = False,
        pool: "_FakeNativePool | None" = None,
        fail_connect: bool = False,
        fail_sql: str | None = None,
        cancel_supported: bool = True,
        rollback_hook: Callable[[], Any] | None = None,
    ) -> None:
        self.async_mode = async_mode
        self._pool = pool
        self._fail_connect = fail_connect
        self._fail_sql = fail_sql
        self._rollback_hook = rollback_hook
        self.closed = False
        self.in_transaction = False
        self.cancel_supported = cancel_supported
        self.calls: list[tuple[str, Any]] = []
        self.lease_release_cb: Callable[[], None] | None = None
        self.lease_releases = 0
        self.last_arrow_stream: _FakeSyncArrowStream | _FakeAsyncArrowStream | None = None
        self.last_lob_reader: _FakeSyncLobReader | _FakeAsyncLobReader | None = None

    def _wrap(self, value: Any) -> Any:
        if self.async_mode:

            async def _coro() -> Any:
                return value

            return _coro()
        return value

    def connect(self) -> Any:
        self.calls.append(("connect", None))
        if self._fail_connect:
            if self.async_mode:

                async def _fail() -> None:
                    msg = "simulated connect failure"
                    raise RuntimeError(msg)

                return _fail()
            msg = "simulated connect failure"
            raise RuntimeError(msg)
        return self._wrap(None)

    def ping(self) -> Any:
        self.calls.append(("ping", None))
        return self._wrap(True)

    def close(self) -> Any:
        self.calls.append(("close", None))
        self.closed = True
        self.release_lease()
        return self._wrap(None)

    def attach_lease(self, release: Callable[[], None]) -> None:
        self.lease_release_cb = release

    def release_lease(self) -> None:
        cb = self.lease_release_cb
        self.lease_release_cb = None
        if cb is not None:
            self.lease_releases += 1
            cb()

    def cancel(self) -> None:
        self.calls.append(("cancel", None))
        if not self.cancel_supported:
            msg = "server did not provide a DRDA interrupt token"
            raise NotSupportedError(msg)

    def cursor(self, *, lazy_begin: bool = False) -> _FakeCursor:
        self.calls.append(("cursor", lazy_begin))
        return _FakeCursor(lazy_begin=lazy_begin)

    def execute(self, sql: str, parameters: Any = None) -> Any:
        self.calls.append(("execute", (sql, parameters)))
        if self._fail_sql is not None and sql == self._fail_sql:
            if self.async_mode:

                async def _fail_exec() -> Any:
                    msg = "simulated statement failure"
                    raise OperationalError(msg)

                return _fail_exec()
            msg = "simulated statement failure"
            raise OperationalError(msg)
        return self._wrap(2)

    def execute_dml(self, sql: str, params: Any = None) -> Any:
        self.calls.append(("execute_dml", (sql, params)))
        return self._wrap((3, 99))

    def execute_many(self, sql: str, parameter_sets: Sequence[Any]) -> Any:
        self.calls.append(("execute_many", (sql, list(parameter_sets))))
        return self._wrap(len(parameter_sets))

    def fetch_rows(self, sql: str, params: Any = None) -> Any:
        self.calls.append(("fetch_rows", (sql, params)))
        return self._wrap(([(1, "alpha"), (2, "beta")], ("id", "label")))

    def fetch_dicts(self, sql: str, params: Any = None) -> Any:
        self.calls.append(("fetch_dicts", (sql, params)))
        if self._fail_sql is not None and sql == self._fail_sql:
            if self.async_mode:

                async def _fail_fetch() -> Any:
                    msg = "simulated query failure"
                    raise OperationalError(msg)

                return _fail_fetch()
            msg = "simulated query failure"
            raise OperationalError(msg)
        return self._wrap([{"id": 1, "label": "alpha"}, {"id": 2, "label": "beta"}])

    def fetch_value(self, sql: str, params: Any = None) -> Any:
        self.calls.append(("fetch_value", (sql, params)))
        return self._wrap("42")

    def begin(self, isolation_level: str | None = None) -> Any:
        self.calls.append(("begin", isolation_level))
        self.in_transaction = True
        return self._wrap(None)

    def commit(self) -> Any:
        self.calls.append(("commit", None))
        self.in_transaction = False
        return self._wrap(None)

    def rollback(self) -> Any:
        self.calls.append(("rollback", None))
        if self.async_mode and self._rollback_hook is not None:

            async def _run_rollback() -> None:
                assert self._rollback_hook is not None
                res = self._rollback_hook()
                if asyncio.iscoroutine(res):
                    await res
                self.in_transaction = False

            return _run_rollback()
        if self._rollback_hook is not None:
            self._rollback_hook()
        self.in_transaction = False
        return self._wrap(None)

    def savepoint(self, name: str) -> Any:
        self.calls.append(("savepoint", name))
        return self._wrap(None)

    def rollback_to_savepoint(self, name: str) -> Any:
        self.calls.append(("rollback_to_savepoint", name))
        return self._wrap(None)

    def release_savepoint(self, name: str) -> Any:
        self.calls.append(("release_savepoint", name))
        return self._wrap(None)

    def select_to_arrow(self, sql: str, parameters: Any = None) -> Any:
        self.calls.append(("select_to_arrow", (sql, parameters)))
        cursor = ArrowCursor.from_rows([(1, "alpha")], ("id", "label"))
        return self._wrap(cursor)

    def stream_arrow_batches(self, sql: str, parameters: Any = None, batch_size: int = 1024) -> Any:
        self.calls.append(("stream_arrow_batches", (sql, parameters, batch_size)))
        batches = [
            ArrowCursor.from_rows([(1, "a")], ("id", "label")),
            ArrowCursor.from_rows([(2, "b")], ("id", "label")),
            ArrowCursor.from_rows([(3, "c")], ("id", "label")),
        ]
        pool = self._pool
        on_close = (lambda: pool._mark_stream_released(self)) if pool is not None else None
        if self.async_mode:
            stream: _FakeSyncArrowStream | _FakeAsyncArrowStream = _FakeAsyncArrowStream(batches, on_close=on_close)
        else:
            stream = _FakeSyncArrowStream(batches, on_close=on_close)
        self.last_arrow_stream = stream
        return self._wrap(stream)

    def stream_lob(self, sql: str, parameters: Any = None, column_index: int = 0) -> Any:
        self.calls.append(("stream_lob", (sql, parameters, column_index)))
        chunks = [b"chunk-1-", b"chunk-2-", b"chunk-3"]
        pool = self._pool
        on_close = (lambda: pool._mark_stream_released(self)) if pool is not None else None
        if self.async_mode:
            reader: _FakeSyncLobReader | _FakeAsyncLobReader = _FakeAsyncLobReader(chunks, on_close=on_close)
        else:
            reader = _FakeSyncLobReader(chunks, on_close=on_close)
        self.last_lob_reader = reader
        return self._wrap(reader)

    def lease_stats(self) -> dict[str, int]:
        return {"active": 1, "timeouts": 0}

    def statement_cache_stats(self) -> dict[str, int] | None:
        return {"entries": 4, "hits": 12}


class _FakeNativePool:
    """Fake native Db2 pool tracking size, idle, borrowed, and closed state."""

    def __init__(self, *, async_mode: bool = False, min_size: int = 1, max_size: int = 4) -> None:
        self.async_mode = async_mode
        self.min_size = min_size
        self.max_size = max_size
        self.size = 0
        self.idle_size = 0
        self.borrowed_size = 0
        self.closed = False
        self._borrowed: set[int] = set()

    def _wrap(self, value: Any) -> Any:
        if self.async_mode:

            async def _coro() -> Any:
                return value

            return _coro()
        return value

    def acquire(self) -> Any:
        if self.closed:
            msg = "pool is closed"
            raise InterfaceError(msg)
        if self.idle_size > 0:
            self.idle_size -= 1
        else:
            self.size += 1
        self.borrowed_size += 1
        client = _FakeNativeClient(async_mode=self.async_mode, pool=self)
        self._borrowed.add(id(client))
        return self._wrap(client)

    def release(self, client: _FakeNativeClient) -> Any:
        if id(client) in self._borrowed:
            self._borrowed.remove(id(client))
            self.borrowed_size = max(0, self.borrowed_size - 1)
            if not self.closed:
                self.idle_size += 1
        return self._wrap(None)

    def _mark_stream_released(self, client: _FakeNativeClient) -> None:
        if id(client) in self._borrowed:
            self._borrowed.remove(id(client))
            self.borrowed_size = max(0, self.borrowed_size - 1)
            if not self.closed:
                self.idle_size += 1

    def close(self) -> Any:
        self.closed = True
        self.idle_size = 0
        return self._wrap(None)


def _is_closed(obj: Any) -> bool:
    """Read ``obj.closed`` without triggering stale mypy boolean narrowing across mutations."""
    return bool(obj.closed)


async def _maybe_await(value: Any) -> Any:
    """Await ``value`` when coroutine/awaitable, otherwise return it directly."""
    if asyncio.iscoroutine(value):
        return await value
    return value


def _build_driver(
    mode: _Mode,
    *,
    broker: Any = None,
    fail_connect: bool = False,
    fail_sql: str | None = None,
    cancel_supported: bool = True,
    rollback_hook: Callable[[], Any] | None = None,
) -> tuple[SyncDB2Driver | AsyncDB2Driver, _FakeNativeClient]:
    """Construct a sync or async Db2 driver backed by a fake native client."""
    cfg = DB2Config(host="127.0.0.1", port=50_000, database="testdb")
    fake = _FakeNativeClient(
        async_mode=(mode == "async"),
        fail_connect=fail_connect,
        fail_sql=fail_sql,
        cancel_supported=cancel_supported,
        rollback_hook=rollback_hook,
    )
    if mode == "sync":
        return SyncDB2Driver(cfg, broker=broker, client=cast("Any", fake)), fake
    return AsyncDB2Driver(cfg, broker=broker, client=cast("Any", fake)), fake


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_driver_single_call_methods_delegate_and_hydrate(mode: _Mode) -> None:
    """Single-call methods delegate directly to the native client and hydrate ``schema_type`` / ``value_type``."""
    driver, fake = _build_driver(mode)
    assert await _maybe_await(driver.ping()) is True
    assert await _maybe_await(driver.execute("DELETE FROM items WHERE id = ?", (1,))) == 2
    assert await _maybe_await(driver.execute_dml("INSERT INTO items VALUES (?)", (7,))) == (3, 99)
    assert await _maybe_await(driver.execute_many("INSERT INTO items VALUES (?)", [(1,), (2,)])) == 2
    assert await _maybe_await(driver.execute_many("INSERT INTO items VALUES (?)", [])) == 0

    rows, cols = await _maybe_await(driver.execute_with_description("SELECT id, label FROM items", (1,)))
    assert rows == [(1, "alpha"), (2, "beta")]
    assert cols == ("id", "label")

    dicts = await _maybe_await(driver.select("SELECT id, label FROM items"))
    assert dicts == [{"id": 1, "label": "alpha"}, {"id": 2, "label": "beta"}]

    hydrated = await _maybe_await(driver.select("SELECT id, label FROM items", schema_type=_ItemRow))
    assert hydrated == [_ItemRow(id=1, label="alpha"), _ItemRow(id=2, label="beta")]

    assert await _maybe_await(driver.select_value("SELECT COUNT(*) FROM items", value_type=int)) == 42
    assert driver.lease_stats() == {"active": 1, "timeouts": 0}
    assert driver.statement_cache_stats() == {"entries": 4, "hits": 12}

    called_methods = [name for name, _ in fake.calls]
    assert "fetch_dicts" in called_methods
    assert "fetch_rows" in called_methods
    assert "fetch_value" in called_methods
    assert "execute_dml" in called_methods
    assert "execute_many" in called_methods


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_driver_cursor_and_arrow_stream_forward_parameters(mode: _Mode) -> None:
    """Cursor, ``select_to_arrow``, and ``stream_arrow_batches`` forward args and close native streams on early break."""
    cfg = DB2Config(host="127.0.0.1", port=50_000, database="testdb")
    native_pool = _FakeNativePool(async_mode=(mode == "async"))
    if mode == "sync":
        pool = SyncDB2Pool(cfg, native_pool=cast("Any", native_pool))
        driver = pool.acquire()
        fake = cast("_FakeNativeClient", driver._client)
        cur = cast("_FakeCursor", driver.cursor(lazy_begin=True))
        assert cur.lazy_begin is True

        arrow_cur = driver.select_to_arrow("SELECT id, label FROM items WHERE id = ?", (1,))
        assert arrow_cur.row_count == 1
        arrow_cur.close()

        gen = driver.stream_arrow_batches("SELECT id, label FROM items", (1,), batch_size=256)
        first = next(gen)
        assert first.row_count == 1
        first.close()
        assert fake.last_arrow_stream is not None
        assert not _is_closed(fake.last_arrow_stream)
        gen.close()
        assert _is_closed(fake.last_arrow_stream)
        assert pool.borrowed_size == 0
        driver.close()
        pool.close()
    else:
        pool_async = AsyncDB2Pool(cfg, native_pool=cast("Any", native_pool))
        driver_async = await pool_async.acquire()
        fake = cast("_FakeNativeClient", driver_async._client)
        cur = cast("_FakeCursor", driver_async.cursor(lazy_begin=True))
        assert cur.lazy_begin is True

        arrow_cur = await driver_async.select_to_arrow("SELECT id, label FROM items WHERE id = ?", (1,))
        assert arrow_cur.row_count == 1
        arrow_cur.close()

        agen = driver_async.stream_arrow_batches("SELECT id, label FROM items", (1,), batch_size=256)
        first = await agen.__anext__()
        assert first.row_count == 1
        first.close()
        assert fake.last_arrow_stream is not None
        assert not _is_closed(fake.last_arrow_stream)
        await agen.aclose()
        assert _is_closed(fake.last_arrow_stream)
        assert pool_async.borrowed_size == 0
        await driver_async.close()
        await pool_async.close()

    assert ("stream_arrow_batches", ("SELECT id, label FROM items", (1,), 256)) in fake.calls


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_driver_stream_lob_iterates_chunks_and_early_drop_returns_pool_slot(mode: _Mode) -> None:
    """``stream_lob`` iterates chunks and early close returns the borrowed pool slot."""
    cfg = DB2Config(host="127.0.0.1", port=50_000, database="testdb")
    native_pool = _FakeNativePool(async_mode=(mode == "async"))
    if mode == "sync":
        pool = SyncDB2Pool(cfg, native_pool=cast("Any", native_pool))
        driver = pool.acquire()
        with driver.stream_lob("SELECT payload FROM docs WHERE id = ?", (1,), column_index=0) as reader:
            assert reader.is_binary is True
            assert reader.total_length == len(b"chunk-1-chunk-2-chunk-3")
            first_chunk = reader.read()
            assert first_chunk == b"chunk-1-"
        assert reader.closed is True
        assert pool.borrowed_size == 0
        driver.close()
        pool.close()
    else:
        pool_async = AsyncDB2Pool(cfg, native_pool=cast("Any", native_pool))
        driver_async = await pool_async.acquire()
        reader_async = await driver_async.stream_lob("SELECT payload FROM docs WHERE id = ?", (1,), column_index=0)
        async with reader_async:
            assert reader_async.is_binary is True
            assert reader_async.total_length == len(b"chunk-1-chunk-2-chunk-3")
            first_chunk = await reader_async.read()
            assert first_chunk == b"chunk-1-"
        assert reader_async.closed is True
        assert pool_async.borrowed_size == 0
        await driver_async.close()
        await pool_async.close()


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_driver_transaction_rolls_back_on_base_exception(mode: _Mode) -> None:
    """``transaction()`` rolls back on ``BaseException`` and resets ``in_transaction``."""
    driver, fake = _build_driver(mode)
    if mode == "sync":
        sync_drv = cast("SyncDB2Driver", driver)
        with pytest.raises(KeyboardInterrupt), sync_drv.transaction():
            assert sync_drv.in_transaction is True
            sync_drv.savepoint("sp_one")
            sync_drv.rollback_to_savepoint("sp_one")
            sync_drv.release_savepoint("sp_one")
            raise KeyboardInterrupt
    else:
        async_drv = cast("AsyncDB2Driver", driver)
        with pytest.raises(KeyboardInterrupt):
            async with async_drv.transaction():
                assert async_drv.in_transaction is True
                await async_drv.savepoint("sp_one")
                await async_drv.rollback_to_savepoint("sp_one")
                await async_drv.release_savepoint("sp_one")
                raise KeyboardInterrupt

    in_tx = driver.in_transaction
    assert in_tx is False
    method_names = [name for name, _ in fake.calls]
    assert "begin" in method_names
    assert "rollback" in method_names
    assert "commit" not in method_names


@pytest.mark.anyio
async def test_async_driver_transaction_rollback_shielded_on_cancellation() -> None:
    """Cancelling an AnyIO cancel scope still runs async rollback to completion under ``shield=True``."""
    entered = Event()
    rollback_completed = False

    async def _slow_rollback() -> None:
        nonlocal rollback_completed
        await asyncio.sleep(0)
        rollback_completed = True

    driver_raw, _ = _build_driver("async", rollback_hook=_slow_rollback)
    driver = cast("AsyncDB2Driver", driver_raw)

    async def _worker() -> None:
        async with driver.transaction():
            entered.set()
            await Event().wait()

    async with create_task_group() as tg:
        tg.start_soon(_worker)
        await entered.wait()
        tg.cancel_scope.cancel()

    assert rollback_completed is True
    in_tx = driver.in_transaction
    assert in_tx is False


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_driver_close_releases_lease_once(mode: _Mode) -> None:
    """Broker leases attach on connect and release exactly once on repeated close or connect failure."""
    broker = LeaseBroker(pool_size=1, max_overflow=0)
    driver, fake = _build_driver(mode, broker=broker)
    await _maybe_await(driver.connect())
    assert fake.lease_releases == 0
    await _maybe_await(driver.close())
    await _maybe_await(driver.close())
    assert fake.lease_releases == 1

    failing_driver, failing_fake = _build_driver(mode, broker=broker, fail_connect=True)
    with pytest.raises(RuntimeError, match="simulated connect failure"):
        await _maybe_await(failing_driver.connect())
    assert failing_fake.lease_releases == 1
    assert broker.try_acquire(1) is not None


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_driver_closed_raises_interface_error(mode: _Mode) -> None:
    """All driver operations after ``close()`` raise ``InterfaceError``."""
    driver, _ = _build_driver(mode)
    await _maybe_await(driver.close())
    assert driver.closed is True
    assert driver.cancel_supported is False

    with pytest.raises(InterfaceError):
        await _maybe_await(driver.connect())
    with pytest.raises(InterfaceError):
        await _maybe_await(driver.ping())
    with pytest.raises(InterfaceError):
        await _maybe_await(driver.execute("SELECT 1 FROM SYSIBM.SYSDUMMY1"))
    with pytest.raises(InterfaceError):
        await _maybe_await(driver.select("SELECT 1 FROM SYSIBM.SYSDUMMY1"))
    with pytest.raises(InterfaceError):
        await _maybe_await(driver.select_value("SELECT 1 FROM SYSIBM.SYSDUMMY1"))
    with pytest.raises(InterfaceError):
        await _maybe_await(driver.begin())
    with pytest.raises(InterfaceError):
        await _maybe_await(driver.cancel())
    with pytest.raises(InterfaceError):
        driver.cursor()


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_pool_acquire_release_and_metrics(mode: _Mode) -> None:
    """Pool acquire/release updates metrics and closing a pooled driver returns its slot without closing the pool."""
    cfg = DB2Config(host="127.0.0.1", port=50_000, database="testdb", pool_min_size=1, pool_max_size=4)
    native_pool = _FakeNativePool(async_mode=(mode == "async"), min_size=1, max_size=4)
    if mode == "sync":
        with SyncDB2Pool(cfg, native_pool=cast("Any", native_pool)) as pool:
            assert pool.config == cfg
            assert cast("object", pool.native_pool) is native_pool
            assert pool.min_size == 1
            assert pool.max_size == 4
            assert pool.size == 0
            assert not _is_closed(pool)

            drv = pool.acquire()
            assert pool.size == 1
            assert pool.borrowed_size == 1
            assert pool.idle_size == 0
            assert drv.pool_metrics() == {"min_size": 1, "max_size": 4, "size": 1, "idle_size": 0, "borrowed_size": 1}

            drv.close()
            assert not _is_closed(pool)
            assert pool.borrowed_size == 0
            assert pool.idle_size == 1

            drv2 = pool.acquire()
            pool.release(drv2)
            assert pool.borrowed_size == 0
            assert pool.idle_size == 1
        assert _is_closed(pool)
        with pytest.raises(InterfaceError, match="SyncDB2Pool is closed"):
            pool.acquire()
    else:
        async with AsyncDB2Pool(cfg, native_pool=cast("Any", native_pool)) as pool_async:
            assert pool_async.config == cfg
            assert cast("object", pool_async.native_pool) is native_pool
            assert pool_async.min_size == 1
            assert pool_async.max_size == 4
            assert pool_async.size == 0
            assert not _is_closed(pool_async)

            drv_async = await pool_async.acquire()
            assert pool_async.size == 1
            assert pool_async.borrowed_size == 1
            assert pool_async.idle_size == 0
            assert drv_async.pool_metrics() == {
                "min_size": 1,
                "max_size": 4,
                "size": 1,
                "idle_size": 0,
                "borrowed_size": 1,
            }

            await drv_async.close()
            assert not _is_closed(pool_async)
            assert pool_async.borrowed_size == 0
            assert pool_async.idle_size == 1

            drv_async2 = await pool_async.acquire()
            await pool_async.release(drv_async2)
            assert pool_async.borrowed_size == 0
            assert pool_async.idle_size == 1
        assert _is_closed(pool_async)
        with pytest.raises(InterfaceError, match="AsyncDB2Pool is closed"):
            await pool_async.acquire()


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_driver_cancel_without_interrupt_token_raises_not_supported(mode: _Mode) -> None:
    """``cancel()`` delegates directly to the native client and propagates ``NotSupportedError``."""
    driver, _ = _build_driver(mode, cancel_supported=False)
    assert driver.cancel_supported is False
    with pytest.raises(NotSupportedError):
        await _maybe_await(driver.cancel())


@pytest.mark.parametrize(
    ("driver_cls", "mode"),
    [
        (SyncDB2Driver, "sync"),
        (AsyncDB2Driver, "async"),
    ],
)
def test_driver_mro_places_base_first(driver_cls: type[Any], mode: _Mode) -> None:
    """Both sync and async Db2 drivers place ``_DB2DriverBase`` first in their MRO."""
    _ = mode
    assert driver_cls.__mro__[1] is _DB2DriverBase
    assert driver_cls.dialect == "db2"
    assert driver_cls.dialect_tag == 15


def test_db2_adapter_package_exports_stay_lazy() -> None:
    """Importing ``vertebra.db.adapters.db2`` exposes ``__all__`` without importing ``vertebra._db2``."""
    saved = {
        name: sys.modules.pop(name)
        for name in list(sys.modules)
        if name == "vertebra._db2" or name == "vertebra.db.adapters.db2" or name.startswith("vertebra.db.adapters.db2.")
    }
    try:
        mod = importlib.import_module("vertebra.db.adapters.db2")
        assert "vertebra._db2" not in sys.modules
        exported = set(dir(mod))
        assert {
            "DB2Config",
            "DB2Core",
            "SyncDB2Driver",
            "AsyncDB2Driver",
            "SyncDB2Pipeline",
            "AsyncDB2Pipeline",
            "SyncDB2Pool",
            "AsyncDB2Pool",
        } <= exported
        assert mod.DB2_DIALECT_TAG == 15
        assert "vertebra._db2" not in sys.modules
    finally:
        for name in list(sys.modules):
            if (
                name == "vertebra._db2"
                or name == "vertebra.db.adapters.db2"
                or name.startswith("vertebra.db.adapters.db2.")
            ):
                sys.modules.pop(name, None)
        sys.modules.update(saved)


def test_sync_extension_gil_used_false_across_threads() -> None:
    """Compiled ``vertebra._db2`` advertises ``GIL_USED is False`` across concurrent worker threads."""
    db2_mod = pytest.importorskip("vertebra._db2")
    assert db2_mod.GIL_USED is False

    barrier = threading.Barrier(4)
    results: list[tuple[bool, int]] = []
    lock = threading.Lock()

    def _worker() -> None:
        barrier.wait()
        client = db2_mod.SyncDB2Client("db2://db2inst1:secret@127.0.0.1:50000/testdb")
        with lock:
            results.append((bool(db2_mod.GIL_USED), int(client.port)))

    threads = [threading.Thread(target=_worker) for _ in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=10.0)

    assert len(results) == 4
    assert all(entry == (False, 50_000) for entry in results)


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_load_from_arrow_uses_unquoted_db2_identifiers(mode: _Mode) -> None:
    """``load_from_arrow`` emits unquoted SQL identifiers so Db2 folds names consistently with DDL."""
    driver, client = _build_driver(mode)
    cursor = ArrowCursor.from_rows([(1, "alpha", 10), (2, "beta", 20)], ("id", "label", "amount"))
    inserted = await _maybe_await(driver.load_from_arrow("vtb_conformance_items", cursor))
    assert inserted == 2
    assert client.calls[-1] == (
        "execute_many",
        (
            "INSERT INTO vtb_conformance_items (id, label, amount) VALUES (?, ?, ?)",
            [(1, "alpha", 10), (2, "beta", 20)],
        ),
    )

    with pytest.raises(ValueError, match="Invalid SQL identifier"):
        await _maybe_await(driver.load_from_arrow("bad-table-name", cursor))


def test_native_enable_lowercase_column_names_property() -> None:
    """Native ``SyncDB2Client`` and ``AsyncDB2Client`` expose ``enable_lowercase_column_names``."""
    db2_mod = pytest.importorskip("vertebra._db2")
    sync_default = db2_mod.SyncDB2Client("db2://db2inst1:secret@127.0.0.1:50000/testdb")
    assert sync_default.enable_lowercase_column_names is True
    async_disabled = db2_mod.AsyncDB2Client(
        "db2://db2inst1:secret@127.0.0.1:50000/testdb",
        enable_lowercase_column_names=False,
    )
    assert async_disabled.enable_lowercase_column_names is False


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_driver_pipeline_satisfies_protocol_and_commits_owned_transaction(mode: _Mode) -> None:
    """``pipeline()`` performs zero I/O until flush, returns ordered results, and commits owned transactions."""
    driver, fake = _build_driver(mode)

    if mode == "sync":
        sync_drv = cast("SyncDB2Driver", driver)
        assert isinstance(sync_drv, SyncPipelineCapable)
        with sync_drv.pipeline() as empty_pipe:
            assert isinstance(empty_pipe, SyncPipeline)
            assert isinstance(empty_pipe, SyncDB2Pipeline)
            assert empty_pipe.results() == []
        assert fake.calls == []

        with sync_drv.pipeline() as pipe:
            pipe.execute("INSERT INTO items (id, label) VALUES (?, ?)", (1, "alpha"))
            pipe.select("SELECT id, label FROM items", ())
            assert fake.calls == []
            out = pipe.results()
            assert out == [2, [{"id": 1, "label": "alpha"}, {"id": 2, "label": "beta"}]]
            in_tx = sync_drv.in_transaction
            assert in_tx is True
            pipe.execute("INSERT INTO items (id, label) VALUES (?, ?)", (3, "gamma"))
            assert pipe.results() == [2]
            pipe.execute("INSERT INTO items (id, label) VALUES (?, ?)", (4, "tail"))
    else:
        async_drv = cast("AsyncDB2Driver", driver)
        assert isinstance(async_drv, AsyncPipelineCapable)
        async with async_drv.pipeline() as empty_pipe:
            assert isinstance(empty_pipe, AsyncPipeline)
            assert isinstance(empty_pipe, AsyncDB2Pipeline)
            assert await empty_pipe.results() == []
        assert fake.calls == []

        async with async_drv.pipeline() as pipe:
            pipe.execute("INSERT INTO items (id, label) VALUES (?, ?)", (1, "alpha"))
            pipe.select("SELECT id, label FROM items", ())
            assert fake.calls == []
            out = await pipe.results()
            assert out == [2, [{"id": 1, "label": "alpha"}, {"id": 2, "label": "beta"}]]
            in_tx = async_drv.in_transaction
            assert in_tx is True
            pipe.execute("INSERT INTO items (id, label) VALUES (?, ?)", (3, "gamma"))
            assert await pipe.results() == [2]
            pipe.execute("INSERT INTO items (id, label) VALUES (?, ?)", (4, "tail"))

    in_tx = driver.in_transaction
    assert in_tx is False
    assert fake.calls == [
        ("begin", None),
        ("execute", ("INSERT INTO items (id, label) VALUES (?, ?)", (1, "alpha"))),
        ("fetch_dicts", ("SELECT id, label FROM items", ())),
        ("execute", ("INSERT INTO items (id, label) VALUES (?, ?)", (3, "gamma"))),
        ("execute", ("INSERT INTO items (id, label) VALUES (?, ?)", (4, "tail"))),
        ("commit", None),
    ]


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_driver_pipeline_savepoints_and_error_rollback_clear_queue(mode: _Mode) -> None:
    """Nested pipelines use savepoints/release_savepoint and roll back on error while clearing queued ops."""
    driver, fake = _build_driver(mode, fail_sql="BAD_SQL")

    await _maybe_await(driver.begin())
    in_tx = driver.in_transaction
    assert in_tx is True
    fake.calls.clear()

    if mode == "sync":
        sync_drv = cast("SyncDB2Driver", driver)
        with sync_drv.pipeline() as sync_nested_ok:
            sync_nested_ok.execute("INSERT INTO items VALUES (?)", (1,))
            assert sync_nested_ok.results() == [2]
            sync_nested_ok.select("SELECT id, label FROM items")
    else:
        async_drv = cast("AsyncDB2Driver", driver)
        async with async_drv.pipeline() as async_nested_ok:
            async_nested_ok.execute("INSERT INTO items VALUES (?)", (1,))
            assert await async_nested_ok.results() == [2]
            async_nested_ok.select("SELECT id, label FROM items")

    in_tx = driver.in_transaction
    assert in_tx is True
    assert len(fake.calls) == 4
    first_sp = fake.calls[0][1]
    assert isinstance(first_sp, str) and first_sp.startswith("_vtb_pipe_")
    assert fake.calls == [
        ("savepoint", first_sp),
        ("execute", ("INSERT INTO items VALUES (?)", (1,))),
        ("fetch_dicts", ("SELECT id, label FROM items", None)),
        ("release_savepoint", first_sp),
    ]

    fake.calls.clear()
    if mode == "sync":
        sync_drv = cast("SyncDB2Driver", driver)
        with (
            pytest.raises(OperationalError, match="simulated statement failure"),
            sync_drv.pipeline() as sync_nested_fail,
        ):
            sync_nested_fail.execute("INSERT INTO items VALUES (?)", (2,))
            sync_nested_fail.execute("BAD_SQL")
            sync_nested_fail.execute("INSERT INTO items VALUES (?)", (99,))
            sync_nested_fail.results()
        assert sync_nested_fail.results() == []
    else:
        async_drv = cast("AsyncDB2Driver", driver)
        with pytest.raises(OperationalError, match="simulated statement failure"):
            async with async_drv.pipeline() as async_nested_fail:
                async_nested_fail.execute("INSERT INTO items VALUES (?)", (2,))
                async_nested_fail.execute("BAD_SQL")
                async_nested_fail.execute("INSERT INTO items VALUES (?)", (99,))
                await async_nested_fail.results()
        assert await async_nested_fail.results() == []

    in_tx = driver.in_transaction
    assert in_tx is True
    assert len(fake.calls) == 4
    second_sp = fake.calls[0][1]
    assert isinstance(second_sp, str) and second_sp.startswith("_vtb_pipe_")
    assert second_sp != first_sp
    assert fake.calls == [
        ("savepoint", second_sp),
        ("execute", ("INSERT INTO items VALUES (?)", (2,))),
        ("execute", ("BAD_SQL", None)),
        ("rollback_to_savepoint", second_sp),
    ]
    await _maybe_await(driver.rollback())
    in_tx = driver.in_transaction
    assert in_tx is False

    fake.calls.clear()
    if mode == "sync":
        sync_drv = cast("SyncDB2Driver", driver)
        with (
            pytest.raises(OperationalError, match="simulated statement failure"),
            sync_drv.pipeline() as sync_exit_fail,
        ):
            sync_exit_fail.execute("INSERT INTO items VALUES (?)", (3,))
            sync_exit_fail.execute("BAD_SQL")
    else:
        async_drv = cast("AsyncDB2Driver", driver)
        with pytest.raises(OperationalError, match="simulated statement failure"):
            async with async_drv.pipeline() as async_exit_fail:
                async_exit_fail.execute("INSERT INTO items VALUES (?)", (3,))
                async_exit_fail.execute("BAD_SQL")

    in_tx = driver.in_transaction
    assert in_tx is False
    assert fake.calls == [
        ("begin", None),
        ("execute", ("INSERT INTO items VALUES (?)", (3,))),
        ("execute", ("BAD_SQL", None)),
        ("rollback", None),
    ]

    fake.calls.clear()
    if mode == "sync":
        sync_drv = cast("SyncDB2Driver", driver)
        with pytest.raises(RuntimeError, match="body abort"), sync_drv.pipeline() as sync_body_abort:
            sync_body_abort.execute("INSERT INTO items VALUES (?)", (4,))
            assert sync_body_abort.results() == [2]
            sync_body_abort.execute("INSERT INTO items VALUES (?)", (5,))
            msg = "body abort"
            raise RuntimeError(msg)
        assert sync_body_abort.results() == []
    else:
        async_drv = cast("AsyncDB2Driver", driver)
        with pytest.raises(RuntimeError, match="body abort"):
            async with async_drv.pipeline() as async_body_abort:
                async_body_abort.execute("INSERT INTO items VALUES (?)", (4,))
                assert await async_body_abort.results() == [2]
                async_body_abort.execute("INSERT INTO items VALUES (?)", (5,))
                msg = "body abort"
                raise RuntimeError(msg)
        assert await async_body_abort.results() == []

    in_tx = driver.in_transaction
    assert in_tx is False
    assert fake.calls == [
        ("begin", None),
        ("execute", ("INSERT INTO items VALUES (?)", (4,))),
        ("rollback", None),
    ]


@pytest.mark.anyio
async def test_async_driver_pipeline_rollback_shielded_on_cancellation() -> None:
    """Cancelling an AnyIO cancel scope still runs async pipeline rollback under ``shield=True``."""
    entered = Event()
    rollback_completed = False

    async def _slow_rollback() -> None:
        nonlocal rollback_completed
        await asyncio.sleep(0)
        rollback_completed = True

    driver_raw, _ = _build_driver("async", rollback_hook=_slow_rollback)
    driver = cast("AsyncDB2Driver", driver_raw)

    async def _worker() -> None:
        async with driver.pipeline() as pipe:
            pipe.execute("INSERT INTO items VALUES (?)", (1,))
            await pipe.results()
            entered.set()
            await Event().wait()

    async with create_task_group() as tg:
        tg.start_soon(_worker)
        await entered.wait()
        tg.cancel_scope.cancel()

    assert rollback_completed is True
    in_tx = driver.in_transaction
    assert in_tx is False
