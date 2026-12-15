"""Unit tests for Vertebra SQLSpec SHM host providers and lease lifecycle."""

import asyncio
import os
import sqlite3
import threading
import warnings
from collections.abc import AsyncGenerator, Generator
from contextlib import asynccontextmanager, contextmanager
from types import SimpleNamespace
from typing import Any, Literal

import pytest
from sqlspec import StatementStack
from sqlspec.adapters.aiosqlite import AiosqliteConfig
from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.core import SQLResult
from sqlspec.core.parameters import ParameterStyle, ParameterStyleConfig
from sqlspec.core.statement import StatementConfig
from sqlspec.exceptions import (
    SQLSpecError,
)

from tests.unit.db._doubles import settle
from tests.unit.extensions.sqlspec._doubles import (
    LazyAsyncStreamDriver,
    LazySyncStreamDriver,
    make_async_items_config,
    make_sync_items_config,
)
from vertebra.db.adapters.sqlite import AsyncSQLiteDriver, SyncSQLiteDriver
from vertebra.extensions.broker.errors import LeaseQuarantinedError
from vertebra.extensions.broker.transport import AsyncBrokerTransport, BrokerConfig
from vertebra.extensions.sqlspec.adapters.sqlite import (
    SQLiteAsyncConfig,
    SQLiteAsyncDriver,
    SQLiteSyncConfig,
    SQLiteSyncDriver,
)
from vertebra.extensions.sqlspec.provider import (
    AsyncBrokerLeaseSource,
    BrokerRPCRequest,
    BrokerRPCResponse,
    SQLSpecAsyncProvider,
    SQLSpecSyncProvider,
    SyncBrokerLeaseSource,
)
from vertebra.extensions.sqlspec.provider import (
    _common as _base,
)
from vertebra.extensions.sqlspec.provider.arrow import _ProviderStream
from vertebra.extensions.sqlspec.proxy import (
    ProxyAsyncDriver,
    ProxyAsyncSessionContext,
    ProxySyncDriver,
)
from vertebra.utils.serializers import decode_msgpack, encode_msgpack_bytes


@pytest.mark.anyio
async def test_proxy_async_driver_and_provider_reclaim_async_broker_leases() -> None:
    """Verify ProxyAsyncDriver and SQLSpecAsyncProvider await async lease releases on AsyncBrokerTransport."""
    cfg = await make_async_items_config(bind_key="single_slot_async")
    async_broker = AsyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0, acquire_timeout_ms=50))
    provider = SQLSpecAsyncProvider(cfg, broker=async_broker, pool_name="single_slot_async")
    try:
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always", RuntimeWarning)
            async with ProxyAsyncSessionContext(provider, broker=async_broker, pool_name="single_slot_async") as d1:
                res = await d1.execute("INSERT INTO items (id, name) VALUES (?, ?)", 101, "slot-1")
                assert isinstance(res, SQLResult)
                assert res.rows_affected == 1
            assert async_broker.metrics().active_leases == 0

            async with ProxyAsyncSessionContext(provider, broker=async_broker, pool_name="single_slot_async") as d2:
                assert await d2.select_value("SELECT name FROM items WHERE id = ?", 101) == "slot-1"
            assert async_broker.metrics().active_leases == 0
            assert async_broker.metrics().total_released == async_broker.metrics().total_acquired

            await provider.close()

        runtime_warnings = [w for w in caught if issubclass(w.category, RuntimeWarning)]
        assert runtime_warnings == []
    finally:
        await provider.close()
        await cfg.close_pool()
        await async_broker.close()


@pytest.mark.parametrize(
    "params",
    [
        [1, "alpha"],
        (2, "beta"),
    ],
)
@pytest.mark.anyio
async def test_provider_dispatches_sqlspec_sqlite_sequence_params(
    params: list[Any] | tuple[Any, ...],
) -> None:
    """Verify SQLSpecSyncProvider and SQLSpecAsyncProvider dispatch sequence params onto SQLite SQLSpec configs."""
    sync_cfg = make_sync_items_config()
    try:
        sync_provider = SQLSpecSyncProvider(sync_cfg)
        acq = sync_provider.handle_request(BrokerRPCRequest(request_id=1, op="acquire", slot_idx=0))
        assert acq.ok is True

        ins = sync_provider.handle_request(
            BrokerRPCRequest(
                request_id=2,
                op="execute",
                slot_idx=acq.slot_idx,
                generation=acq.generation,
                sql="INSERT INTO items (id, name) VALUES (?, ?)",
                params=list(params),
            )
        )
        assert ins.ok is True
        assert ins.rowcount == 1

        sel = sync_provider.handle_request(
            BrokerRPCRequest(
                request_id=3,
                op="select",
                slot_idx=acq.slot_idx,
                generation=acq.generation,
                sql="SELECT id, name FROM items WHERE id = ?",
                params=[params[0]],
            )
        )
        assert sel.ok is True
        assert sel.rows == [list(params)]
        sync_provider.close()
    finally:
        sync_cfg.close_pool()

    async_cfg = await make_async_items_config()
    try:
        async_provider = SQLSpecAsyncProvider(async_cfg)
        acq_async = await async_provider.handle_request(BrokerRPCRequest(request_id=10, op="acquire", slot_idx=0))
        assert acq_async.ok is True

        ins_async = await async_provider.handle_request(
            BrokerRPCRequest(
                request_id=11,
                op="execute",
                slot_idx=acq_async.slot_idx,
                generation=acq_async.generation,
                sql="INSERT INTO items (id, name) VALUES (?, ?)",
                params=list(params),
            )
        )
        assert ins_async.ok is True
        assert ins_async.rowcount == 1

        sel_async = await async_provider.handle_request(
            BrokerRPCRequest(
                request_id=12,
                op="select",
                slot_idx=acq_async.slot_idx,
                generation=acq_async.generation,
                sql="SELECT id, name FROM items WHERE id = ?",
                params=[params[0]],
            )
        )
        assert sel_async.ok is True
        assert sel_async.rows == [list(params)]
        await async_provider.close()
    finally:
        await async_cfg.close_pool()


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_provider_stream_paging_and_lifecycle_cleanup(mode: Literal["sync", "async"]) -> None:
    """Verify sync and async stream_open, stream_fetch, stream_close, error paths, and release cleanup."""
    seed = [(idx, f"row-{idx}") for idx in range(1, 6)]
    cfg: Any = (
        make_sync_items_config(seed_rows=seed) if mode == "sync" else await make_async_items_config(seed_rows=seed)
    )
    provider_cls: dict[Literal["sync", "async"], type[Any]] = {
        "sync": SQLSpecSyncProvider,
        "async": SQLSpecAsyncProvider,
    }
    conn_cls: dict[Literal["sync", "async"], type[Any]] = {
        "sync": SyncSQLiteDriver,
        "async": AsyncSQLiteDriver,
    }
    lazy_driver_cls: dict[Literal["sync", "async"], type[Any]] = {
        "sync": LazySyncStreamDriver,
        "async": LazyAsyncStreamDriver,
    }
    provider = provider_cls[mode](cfg)
    lazy_conn = conn_cls[mode]()
    lazy_driver = lazy_driver_cls[mode](lazy_conn)
    lazy_provider = provider_cls[mode](lazy_driver)
    try:
        acq = await settle(mode, provider.handle_request(BrokerRPCRequest(request_id=1, op="acquire", slot_idx=0)))
        assert acq.ok is True

        bad_open = await settle(
            mode,
            provider.handle_request(
                BrokerRPCRequest(
                    request_id=2,
                    op="stream_open",
                    slot_idx=acq.slot_idx,
                    generation=acq.generation,
                    sql="SELECT id, name FROM items",
                    chunk_rows=0,
                )
            ),
        )
        assert bad_open.ok is False
        assert bad_open.error_type == "ValueError"

        open_resp = await settle(
            mode,
            provider.handle_request(
                BrokerRPCRequest(
                    request_id=3,
                    op="stream_open",
                    slot_idx=acq.slot_idx,
                    generation=acq.generation,
                    sql="SELECT id, name FROM items ORDER BY id",
                    chunk_rows=2,
                )
            ),
        )
        assert open_resp.ok is True
        assert open_resp.stream_id
        assert open_resp.has_more is True
        assert open_resp.columns == ["id", "name"]
        assert open_resp.rows == [[1, "row-1"], [2, "row-2"]]
        assert open_resp.stream_id in provider.active_streams

        fetch_1 = await settle(
            mode,
            provider.handle_request(
                BrokerRPCRequest(
                    request_id=4,
                    op="stream_fetch",
                    slot_idx=acq.slot_idx,
                    generation=acq.generation,
                    stream_id=open_resp.stream_id,
                    chunk_rows=2,
                )
            ),
        )
        assert fetch_1.ok is True
        assert fetch_1.has_more is True
        assert fetch_1.rows == [[3, "row-3"], [4, "row-4"]]

        fetch_2 = await settle(
            mode,
            provider.handle_request(
                BrokerRPCRequest(
                    request_id=5,
                    op="stream_fetch",
                    slot_idx=acq.slot_idx,
                    generation=acq.generation,
                    stream_id=open_resp.stream_id,
                    chunk_rows=2,
                )
            ),
        )
        assert fetch_2.ok is True
        assert fetch_2.has_more is False
        assert fetch_2.rows == [[5, "row-5"]]
        assert open_resp.stream_id not in provider.active_streams

        fetch_after_close = await settle(
            mode,
            provider.handle_request(
                BrokerRPCRequest(
                    request_id=6,
                    op="stream_fetch",
                    slot_idx=acq.slot_idx,
                    generation=acq.generation,
                    stream_id=open_resp.stream_id,
                    chunk_rows=2,
                )
            ),
        )
        assert fetch_after_close.ok is False
        assert fetch_after_close.error_type == "NotFoundError"

        missing_fetch = await settle(
            mode,
            provider.handle_request(
                BrokerRPCRequest(
                    request_id=7,
                    op="stream_fetch",
                    slot_idx=acq.slot_idx,
                    generation=acq.generation,
                    stream_id="unknown-stream",
                    chunk_rows=2,
                )
            ),
        )
        assert missing_fetch.ok is False
        assert missing_fetch.error_type == "NotFoundError"

        lazy_acq = await settle(
            mode,
            lazy_provider.handle_request(BrokerRPCRequest(request_id=10, op="acquire", slot_idx=0)),
        )
        lazy_open = await settle(
            mode,
            lazy_provider.handle_request(
                BrokerRPCRequest(
                    request_id=11,
                    op="stream_open",
                    slot_idx=lazy_acq.slot_idx,
                    generation=lazy_acq.generation,
                    sql="SELECT id, name FROM items",
                    chunk_rows=2,
                )
            ),
        )
        assert lazy_open.ok is True
        assert lazy_open.has_more is True
        assert lazy_driver.yielded_count == 2
        expected_prefix = "s" if mode == "sync" else "as"
        assert lazy_open.rows == [
            [1, f"{expected_prefix}-1"],
            [2, f"{expected_prefix}-2"],
        ]

        lazy_close = await settle(
            mode,
            lazy_provider.handle_request(
                BrokerRPCRequest(
                    request_id=12,
                    op="stream_close",
                    slot_idx=lazy_acq.slot_idx,
                    generation=lazy_acq.generation,
                    stream_id=lazy_open.stream_id,
                )
            ),
        )
        assert lazy_close.ok is True
        assert lazy_close.has_more is False
        assert lazy_driver.closed_count == 1
        assert lazy_open.stream_id not in lazy_provider.active_streams

        lazy_fetch_closed = await settle(
            mode,
            lazy_provider.handle_request(
                BrokerRPCRequest(
                    request_id=13,
                    op="stream_fetch",
                    slot_idx=lazy_acq.slot_idx,
                    generation=lazy_acq.generation,
                    stream_id=lazy_open.stream_id,
                    chunk_rows=2,
                )
            ),
        )
        assert lazy_fetch_closed.ok is False
        assert lazy_fetch_closed.error_type == "NotFoundError"

        lazy_open_2 = await settle(
            mode,
            lazy_provider.handle_request(
                BrokerRPCRequest(
                    request_id=14,
                    op="stream_open",
                    slot_idx=lazy_acq.slot_idx,
                    generation=lazy_acq.generation,
                    sql="SELECT id, name FROM items",
                    chunk_rows=2,
                )
            ),
        )
        assert lazy_open_2.ok is True
        assert lazy_open_2.has_more is True

        rel = await settle(
            mode,
            lazy_provider.handle_request(
                BrokerRPCRequest(
                    request_id=15,
                    op="release",
                    slot_idx=lazy_acq.slot_idx,
                    generation=lazy_acq.generation,
                )
            ),
        )
        assert rel.ok is True
        assert lazy_driver.closed_count == 2
        assert len(lazy_provider.active_streams) == 0
    finally:
        await settle(mode, lazy_provider.close())
        await settle(mode, lazy_conn.close())
        await settle(mode, provider.close())
        await settle(mode, cfg.close_pool())


@pytest.mark.parametrize("bad_chunk_rows", [0, -1, -10])
def test_sync_provider_stream_open_rejects_nonpositive_chunk_rows(bad_chunk_rows: int) -> None:
    """Verify stream_open with chunk_rows <= 0 fails with ValueError response."""
    cfg = make_sync_items_config()
    provider = SQLSpecSyncProvider(cfg)
    try:
        resp = provider.handle_request(
            BrokerRPCRequest(
                request_id=1,
                op="stream_open",
                slot_idx=0,
                generation=1,
                sql="SELECT 1",
                chunk_rows=bad_chunk_rows,
            )
        )
        assert resp.ok is False
        assert resp.error_type == "ValueError"
    finally:
        provider.close()
        cfg.close_pool()


@pytest.mark.parametrize("cleanup_op", ["rollback", "release", "provider_close"])
def test_sync_provider_closes_active_streams_on_lifecycle_cleanup(cleanup_op: str) -> None:
    """Verify active streams are closed under suppress(Exception) on rollback, release, and close."""
    conn = SyncSQLiteDriver()
    driver = LazySyncStreamDriver(conn, raise_on_close=True)
    provider = SQLSpecSyncProvider(driver)
    try:
        acq = provider.handle_request(BrokerRPCRequest(request_id=1, op="acquire", slot_idx=0))
        if cleanup_op == "rollback":
            provider.handle_request(
                BrokerRPCRequest(request_id=2, op="begin", slot_idx=acq.slot_idx, generation=acq.generation)
            )
        open_resp = provider.handle_request(
            BrokerRPCRequest(
                request_id=3,
                op="stream_open",
                slot_idx=acq.slot_idx,
                generation=acq.generation,
                sql="SELECT id, name FROM items",
                chunk_rows=2,
            )
        )
        assert open_resp.has_more is True
        assert driver.closed_count == 0

        if cleanup_op == "provider_close":
            provider.close()
        else:
            cleanup_resp = provider.handle_request(
                BrokerRPCRequest(
                    request_id=4,
                    op=cleanup_op,
                    slot_idx=acq.slot_idx,
                    generation=acq.generation,
                    in_tx=(cleanup_op == "rollback"),
                )
            )
            assert cleanup_resp.ok is True

        assert driver.closed_count == 1
        assert len(provider.active_streams) == 0
    finally:
        provider.close()
        conn.close()


@pytest.mark.parametrize(
    ("provider_cls", "make_bad_upstream"),
    [
        pytest.param(SQLSpecSyncProvider, lambda: lambda: None, id="sync-factory-callable"),
        pytest.param(SQLSpecAsyncProvider, lambda: lambda: None, id="async-factory-callable"),
        pytest.param(SQLSpecSyncProvider, lambda: sqlite3.connect(":memory:"), id="sync-dbapi-connection"),
        pytest.param(SQLSpecAsyncProvider, lambda: sqlite3.connect(":memory:"), id="async-dbapi-connection"),
        pytest.param(SQLSpecSyncProvider, lambda: sqlite3.connect(":memory:").cursor(), id="sync-dbapi-cursor"),
        pytest.param(SQLSpecAsyncProvider, lambda: sqlite3.connect(":memory:").cursor(), id="async-dbapi-cursor"),
        pytest.param(SQLSpecSyncProvider, SyncSQLiteDriver, id="sync-raw-vertebra-driver"),
        pytest.param(SQLSpecAsyncProvider, AsyncSQLiteDriver, id="async-raw-vertebra-driver"),
        pytest.param(
            SQLSpecSyncProvider,
            lambda: SimpleNamespace(provide_session=lambda: None),
            id="sync-duck-typed-namespace",
        ),
        pytest.param(
            SQLSpecAsyncProvider,
            lambda: SimpleNamespace(provide_session=lambda: None),
            id="async-duck-typed-namespace",
        ),
        pytest.param(
            SQLSpecSyncProvider,
            lambda: SQLiteAsyncConfig(path=":memory:", share_pool=False),
            id="sync-rejects-async-config",
        ),
        pytest.param(
            SQLSpecAsyncProvider,
            lambda: SQLiteSyncConfig(path=":memory:", share_pool=False),
            id="async-rejects-sync-config",
        ),
        pytest.param(
            SQLSpecSyncProvider,
            lambda: SQLiteAsyncDriver(AsyncSQLiteDriver()),
            id="sync-rejects-async-driver",
        ),
        pytest.param(
            SQLSpecAsyncProvider,
            lambda: SQLiteSyncDriver(SyncSQLiteDriver()),
            id="async-rejects-sync-driver",
        ),
        pytest.param(
            SQLSpecSyncProvider,
            lambda: {"default": lambda: None},
            id="sync-mapping-with-factory-value",
        ),
        pytest.param(
            SQLSpecAsyncProvider,
            lambda: {"default": lambda: None},
            id="async-mapping-with-factory-value",
        ),
        pytest.param(
            SQLSpecSyncProvider,
            lambda: {1: SQLiteSyncConfig(path=":memory:", share_pool=False)},
            id="sync-mapping-with-non-str-key",
        ),
    ],
)
@pytest.mark.anyio
async def test_provider_rejects_non_sqlspec_upstreams_with_type_error(
    provider_cls: type[SQLSpecSyncProvider] | type[SQLSpecAsyncProvider],
    make_bad_upstream: Any,
) -> None:
    """Verify SQLSpecSyncProvider and SQLSpecAsyncProvider reject non-SQLSpec upstreams with TypeError."""
    bad = make_bad_upstream()
    try:
        with pytest.raises(TypeError, match="upstream"):
            provider_cls(bad)

        empty_provider: Any = provider_cls()
        if not isinstance(bad, dict):
            with pytest.raises(TypeError, match="upstream must be a"):
                empty_provider.register_pool("bad", bad)
    finally:
        if isinstance(bad, sqlite3.Cursor):
            bad.close()
            bad.connection.close()
        elif isinstance(bad, (sqlite3.Connection, SyncSQLiteDriver)):
            bad.close()
        elif isinstance(bad, AsyncSQLiteDriver):
            await bad.close()
        elif isinstance(bad, SQLiteSyncDriver):
            bad.connection.close()
        elif isinstance(bad, SQLiteAsyncDriver):
            await bad.connection.close()
        elif isinstance(bad, SQLiteSyncConfig):
            bad.close_pool()
        elif isinstance(bad, SQLiteAsyncConfig):
            await bad.close_pool()
        elif isinstance(bad, dict):
            for val in bad.values():
                if isinstance(val, SQLiteSyncConfig):
                    val.close_pool()
                elif isinstance(val, SQLiteAsyncConfig):
                    await val.close_pool()


@pytest.mark.anyio
async def test_provider_accepts_sqlspec_configs_and_drivers_end_to_end() -> None:
    """Verify SQLSpecSyncProvider and SQLSpecAsyncProvider serve requests from sqlspec SQLite configs and drivers."""
    sqlspec_sync_cfg = SqliteConfig(connection_config={"database": ":memory:"})
    sync_provider = SQLSpecSyncProvider({"primary": sqlspec_sync_cfg})
    try:
        with ProxySyncDriver(sync_provider, pool_name="primary") as driver:
            assert driver.select_value("SELECT 21 + 21") == 42
    finally:
        sync_provider.close()

    sqlspec_async_cfg = AiosqliteConfig(connection_config={"database": ":memory:"})
    async_provider = SQLSpecAsyncProvider({"primary": sqlspec_async_cfg})
    try:
        async with ProxyAsyncDriver(async_provider, pool_name="primary") as adriver:
            assert await adriver.select_value("SELECT 20 + 22") == 42
    finally:
        await async_provider.close()


@pytest.mark.anyio
async def test_providers_reject_non_protocol_brokers_at_construction() -> None:
    """Verify SQLSpecSyncProvider and SQLSpecAsyncProvider reject non-protocol brokers with TypeError."""

    class _NoQuarantineBroker:
        def acquire(self, *, bind_key: str | None = "default", worker_id: int | None = None) -> tuple[int, int]:
            _ = (bind_key, worker_id)
            return (0, 1)

    sync_cfg = SQLiteSyncConfig(path=":memory:", share_pool=False)
    async_cfg = SQLiteAsyncConfig(path=":memory:", share_pool=False)
    bad_broker: Any = _NoQuarantineBroker()
    pattern = r"SyncBrokerLeaseSource.*AsyncBrokerLeaseSource"
    try:
        with pytest.raises(TypeError, match=pattern):
            SQLSpecSyncProvider(sync_cfg, broker=bad_broker)
        with pytest.raises(TypeError, match=pattern):
            SQLSpecAsyncProvider(async_cfg, broker=bad_broker)
        with pytest.raises(TypeError, match=pattern):
            SQLSpecSyncProvider(sync_cfg, broker=object())
        with pytest.raises(TypeError, match=pattern):
            SQLSpecAsyncProvider(async_cfg, broker=object())
    finally:
        sync_cfg.close_pool()
        await async_cfg.close_pool()


@pytest.mark.anyio
async def test_async_broker_lease_source_runs_coroutines_on_event_loop() -> None:
    """Verify AsyncBrokerLeaseSource acquire, release, and quarantine coroutines run on the event loop."""
    expected_loop = asyncio.get_running_loop()
    expected_thread = threading.get_ident()
    fail_rollback = False

    class _EventLoopLease:
        def __init__(self, slot_index: int, generation: int, events: list[tuple[str, Any, int]]) -> None:
            self.slot_index = slot_index
            self.generation = generation
            self.quarantined = False
            self.released = 0
            self._events = events

        async def release(self) -> None:
            loop = asyncio.get_running_loop()
            self._events.append(("release", loop, threading.get_ident()))
            self.released += 1

    class _EventLoopAsyncBroker:
        def __init__(self) -> None:
            self.events: list[tuple[str, Any, int]] = []
            self.leases: list[_EventLoopLease] = []

        async def acquire(
            self,
            *,
            bind_key: str | None = "default",
            worker_id: int | None = None,
        ) -> _EventLoopLease:
            _ = (bind_key, worker_id)
            loop = asyncio.get_running_loop()
            self.events.append(("acquire", loop, threading.get_ident()))
            lease = _EventLoopLease(0, len(self.leases) + 1, self.events)
            self.leases.append(lease)
            return lease

        async def quarantine(self, lease: _EventLoopLease, /) -> None:
            loop = asyncio.get_running_loop()
            self.events.append(("quarantine", loop, threading.get_ident()))
            lease.quarantined = True

    class _ToggleRollbackDriver(SQLiteAsyncDriver):
        async def rollback(self) -> None:
            if fail_rollback:
                raise RuntimeError("async rollback failed")
            await super().rollback()

    class _ToggleRollbackConfig(SQLiteAsyncConfig):
        @asynccontextmanager
        async def provide_session(self, *args: Any, **kwargs: Any) -> AsyncGenerator[SQLiteAsyncDriver]:
            async with super().provide_session(*args, **kwargs) as driver:
                yield _ToggleRollbackDriver(driver.connection, statement_config=driver.statement_config)

    broker = _EventLoopAsyncBroker()
    assert isinstance(broker, AsyncBrokerLeaseSource)
    cfg = _ToggleRollbackConfig(path=":memory:", share_pool=False)
    provider = SQLSpecAsyncProvider(cfg, broker=broker)
    try:
        async with ProxyAsyncDriver(provider, broker=broker) as driver:
            assert await driver.select_value("SELECT 19") == 19

        assert broker.leases[0].released == 1
        assert broker.leases[0].quarantined is False

        fail_rollback = True
        with pytest.raises(LeaseQuarantinedError):
            async with ProxyAsyncDriver(provider, broker=broker) as bad_driver:
                await bad_driver.begin()

        assert broker.leases[1].quarantined is True
        assert broker.leases[1].released == 0
        assert [(name, loop is expected_loop, tid == expected_thread) for name, loop, tid in broker.events] == [
            ("acquire", True, True),
            ("release", True, True),
            ("acquire", True, True),
            ("quarantine", True, True),
        ]
    finally:
        await provider.close()
        await cfg.close_pool()


@pytest.mark.parametrize("failure_mode", ["rollback_error", "exit_error", "quarantine_error"])
@pytest.mark.anyio
async def test_sqlspec_provider_quarantines_without_release_on_sync_and_async_failures(failure_mode: str) -> None:
    """Verify sync/async provider and proxy session release quarantines without release and preserves context."""

    class RecordingLease:
        def __init__(self, slot: int, gen: int) -> None:
            self.slot_index = slot
            self.generation = gen
            self.released = 0
            self.quarantined = False

        def release(self) -> None:
            self.released += 1

    class SyncBrokerDouble:
        def __init__(self) -> None:
            self.leases: list[RecordingLease] = []
            self.quarantined_calls = 0

        def acquire(self, *, bind_key: str | None = "default", worker_id: int | None = None) -> RecordingLease:
            _ = (bind_key, worker_id)
            lease = RecordingLease(2, len(self.leases) + 1)
            self.leases.append(lease)
            return lease

        def quarantine(self, lease: RecordingLease) -> None:
            self.quarantined_calls += 1
            lease.quarantined = True
            if failure_mode == "quarantine_error":
                raise OSError("quarantine backend unreachable")

    class _FailingSyncDriver(SQLiteSyncDriver):
        def rollback(self) -> None:
            if failure_mode in ("rollback_error", "quarantine_error"):
                raise ValueError("dirty rollback failure")
            super().rollback()

    class _FailingSyncConfig(SQLiteSyncConfig):
        def __init__(self) -> None:
            super().__init__(path=":memory:", share_pool=False)
            self.exit_called = False

        @contextmanager
        def provide_session(self, *args: Any, **kwargs: Any) -> Generator[SQLiteSyncDriver]:
            with super().provide_session(*args, **kwargs) as driver:
                failing = _FailingSyncDriver(driver.connection, statement_config=driver.statement_config)
                try:
                    yield failing
                finally:
                    self.exit_called = True
                    if failure_mode == "exit_error":
                        raise RuntimeError("session context exit failure")

    sync_broker = SyncBrokerDouble()
    assert isinstance(sync_broker, SyncBrokerLeaseSource)
    sync_cfg = _FailingSyncConfig()
    sync_provider = SQLSpecSyncProvider(sync_cfg, broker=sync_broker)
    sync_driver = ProxySyncDriver(sync_provider, broker=sync_broker)
    try:
        sync_driver.begin()

        with pytest.raises(LeaseQuarantinedError) as exc_info:
            sync_driver.release_lease()
        assert sync_cfg.exit_called is True
        if failure_mode == "quarantine_error":
            assert "quarantine backend unreachable" in str(exc_info.value.__cause__)
            assert "dirty rollback failure" in str(exc_info.value.__cause__)
        assert sync_broker.quarantined_calls == 1
        assert sync_broker.leases[0].released == 0
    finally:
        sync_driver.close()
        sync_provider.close()
        sync_cfg.close_pool()

    class AsyncBrokerDouble:
        def __init__(self) -> None:
            self.leases: list[RecordingLease] = []
            self.quarantined_calls = 0

        async def acquire(self, *, bind_key: str | None = "default", worker_id: int | None = None) -> RecordingLease:
            _ = (bind_key, worker_id)
            lease = RecordingLease(3, len(self.leases) + 1)
            self.leases.append(lease)
            return lease

        async def quarantine(self, lease: RecordingLease) -> None:
            self.quarantined_calls += 1
            lease.quarantined = True
            if failure_mode == "quarantine_error":
                raise OSError("async quarantine failure")

    class _FailingAsyncDriver(SQLiteAsyncDriver):
        async def rollback(self) -> None:
            if failure_mode in ("rollback_error", "quarantine_error"):
                raise ValueError("async rollback failure")
            await super().rollback()

    class _FailingAsyncConfig(SQLiteAsyncConfig):
        def __init__(self) -> None:
            super().__init__(path=":memory:", share_pool=False)
            self.exit_called = False

        @asynccontextmanager
        async def provide_session(self, *args: Any, **kwargs: Any) -> AsyncGenerator[SQLiteAsyncDriver]:
            async with super().provide_session(*args, **kwargs) as driver:
                failing = _FailingAsyncDriver(driver.connection, statement_config=driver.statement_config)
                try:
                    yield failing
                finally:
                    self.exit_called = True
                    if failure_mode == "exit_error":
                        raise RuntimeError("async context exit failure")

    async_broker = AsyncBrokerDouble()
    assert isinstance(async_broker, AsyncBrokerLeaseSource)
    async_cfg = _FailingAsyncConfig()
    async_provider = SQLSpecAsyncProvider(async_cfg, broker=async_broker)
    async_driver = ProxyAsyncDriver(async_provider, broker=async_broker)
    try:
        await async_driver.begin()

        with pytest.raises(LeaseQuarantinedError) as a_exc_info:
            await async_driver.release_lease()
        assert async_cfg.exit_called is True
        if failure_mode == "quarantine_error":
            assert "async quarantine failure" in str(a_exc_info.value.__cause__)
            assert "async rollback failure" in str(a_exc_info.value.__cause__)
        assert async_broker.quarantined_calls == 1
        assert async_broker.leases[0].released == 0
    finally:
        await async_driver.close()
        await async_provider.close()
        await async_cfg.close_pool()


@pytest.mark.anyio
async def test_proxy_and_provider_post_failed_commit_transaction_release_and_rollback() -> None:
    """Verify failed commit inside sync/async transaction() releases active provider leases cleanly."""
    sqlite_cfg = StatementConfig(
        parameter_config=ParameterStyleConfig(
            default_parameter_style=ParameterStyle.QMARK,
            supported_parameter_styles={ParameterStyle.QMARK, ParameterStyle.NAMED_COLON},
        )
    )

    sync_upstream_cfg = SQLiteSyncConfig(path=":memory:", share_pool=False, statement_config=sqlite_cfg)
    sync_provider = SQLSpecSyncProvider(sync_upstream_cfg)

    def sync_failing_commit(req: BrokerRPCRequest) -> BrokerRPCResponse:
        if req.op == "commit":
            return BrokerRPCResponse(
                request_id=req.request_id,
                ok=False,
                slot_idx=req.slot_idx,
                generation=req.generation,
                error_type="RuntimeError",
                error_message="simulated sync commit failure",
            )
        return sync_provider.handle_request(req)

    sync_proxy = ProxySyncDriver(sync_failing_commit, statement_config=sqlite_cfg)
    try:
        sync_proxy.execute("CREATE TABLE items (id INTEGER PRIMARY KEY)")
        with pytest.raises(SQLSpecError, match="simulated sync commit failure"), sync_proxy.transaction():
            sync_proxy.execute("INSERT INTO items VALUES (1)")
        assert sync_provider.active_leases == 0
        assert sync_proxy.is_leased is False
        assert sync_proxy._connection_in_transaction() is False
        assert sync_proxy.select_value("SELECT COUNT(*) FROM items") == 0
    finally:
        sync_proxy.close()
        sync_provider.close()
        sync_upstream_cfg.close_pool()

    async_upstream_cfg = SQLiteAsyncConfig(path=":memory:", share_pool=False, statement_config=sqlite_cfg)
    async_provider = SQLSpecAsyncProvider(async_upstream_cfg)

    async def async_failing_commit(req: BrokerRPCRequest) -> BrokerRPCResponse:
        if req.op == "commit":
            return BrokerRPCResponse(
                request_id=req.request_id,
                ok=False,
                slot_idx=req.slot_idx,
                generation=req.generation,
                error_type="RuntimeError",
                error_message="simulated async commit failure",
            )
        return await async_provider.handle_request(req)

    async_proxy = ProxyAsyncDriver(async_failing_commit, statement_config=sqlite_cfg)
    try:
        await async_proxy.execute("CREATE TABLE items (id INTEGER PRIMARY KEY)")
        with pytest.raises(SQLSpecError, match="simulated async commit failure"):
            async with async_proxy.transaction():
                await async_proxy.execute("INSERT INTO items VALUES (1)")
        assert async_provider.active_leases == 0
        assert async_proxy.is_leased is False
        assert async_proxy._connection_in_transaction() is False
        assert await async_proxy.select_value("SELECT COUNT(*) FROM items") == 0
    finally:
        await async_proxy.close()
        await async_provider.close()
        await async_upstream_cfg.close_pool()


@pytest.mark.anyio
async def test_cancelled_error_propagates_unwrapped_from_release_lease_and_provider() -> None:
    """Verify asyncio.CancelledError propagates unwrapped while still quarantining broker leases."""

    class _CancelBrokerDouble:
        def __init__(self) -> None:
            self.quarantined = 0

        def acquire(self, *, bind_key: str | None = "default", worker_id: int | None = None) -> tuple[int, int]:
            _ = (bind_key, worker_id)
            return (0, 1)

        def quarantine(self, lease: Any) -> None:
            _ = lease
            self.quarantined += 1

    async def _cancel_on_release_transport(req: BrokerRPCRequest) -> BrokerRPCResponse:
        if req.op == "release":
            raise asyncio.CancelledError("loop cancelled")
        return BrokerRPCResponse(request_id=req.request_id, ok=True, slot_idx=0, generation=1)

    proxy_broker = _CancelBrokerDouble()
    proxy_driver = ProxyAsyncDriver(_cancel_on_release_transport, broker=proxy_broker)
    try:
        await proxy_driver.acquire_lease()
        with pytest.raises(asyncio.CancelledError):
            await proxy_driver.release_lease()
        assert proxy_broker.quarantined == 1
    finally:
        await proxy_driver.close()

    class _CancellingRollbackDriver(SQLiteAsyncDriver):
        async def rollback(self) -> None:
            raise asyncio.CancelledError("upstream rollback cancelled")

    provider_broker = _CancelBrokerDouble()
    cancel_conn = AsyncSQLiteDriver()
    upstream = _CancellingRollbackDriver(cancel_conn)
    provider = SQLSpecAsyncProvider(upstream, broker=provider_broker)
    try:
        acq_resp = await provider.handle_request(
            BrokerRPCRequest(request_id=1, op="acquire", pool_name="default", worker_pid=os.getpid())
        )
        assert acq_resp.ok is True
        begin_resp = await provider.handle_request(
            BrokerRPCRequest(
                request_id=2,
                op="begin",
                pool_name="default",
                worker_pid=os.getpid(),
                slot_idx=acq_resp.slot_idx,
                generation=acq_resp.generation,
            )
        )
        assert begin_resp.ok is True
        with pytest.raises(asyncio.CancelledError):
            await provider.handle_request(
                BrokerRPCRequest(
                    request_id=3,
                    op="release",
                    pool_name="default",
                    worker_pid=os.getpid(),
                    slot_idx=acq_resp.slot_idx,
                    generation=acq_resp.generation,
                    in_tx=True,
                )
            )
        assert provider_broker.quarantined == 1
        assert provider.active_leases == 0
    finally:
        await provider.close()
        await cancel_conn.close()


@pytest.mark.anyio
async def test_sqlspec_provider_idle_commit_cancelled_quarantine_and_stack_cancel() -> None:
    """Verify idle commit fails clearly, quarantine cancellation unwraps, and execute_stack rolls back on BaseException."""
    sync_cfg = SQLiteSyncConfig(path=":memory:", share_pool=False)
    sync_provider = SQLSpecSyncProvider(sync_cfg)
    try:
        sync_commit = sync_provider.handle_request(
            BrokerRPCRequest(request_id=1, op="commit", pool_name="default", worker_pid=os.getpid())
        )
        assert sync_commit.ok is False
        assert "Cannot commit without an active leased session" in sync_commit.error_message
    finally:
        sync_provider.close()
        sync_cfg.close_pool()

    class _CancelQuarantineBroker:
        def acquire(self, *, bind_key: str | None = "default", worker_id: int | None = None) -> tuple[int, int]:
            _ = (bind_key, worker_id)
            return (0, 1)

        def quarantine(self, lease: Any) -> None:
            _ = lease
            raise asyncio.CancelledError("quarantine cancelled")

    class _BoomRollbackDriver(SQLiteAsyncDriver):
        async def rollback(self) -> None:
            raise ValueError("rollback exploded")

    boom_conn = AsyncSQLiteDriver()
    async_provider = SQLSpecAsyncProvider(_BoomRollbackDriver(boom_conn), broker=_CancelQuarantineBroker())
    try:
        idle_resp = await async_provider.handle_request(
            BrokerRPCRequest(request_id=2, op="commit", pool_name="default", worker_pid=os.getpid())
        )
        assert idle_resp.ok is False
        assert "Cannot commit without an active leased session" in idle_resp.error_message

        acq = await async_provider.handle_request(
            BrokerRPCRequest(request_id=3, op="acquire", pool_name="default", worker_pid=os.getpid())
        )
        assert acq.ok is True
        beg = await async_provider.handle_request(
            BrokerRPCRequest(
                request_id=4,
                op="begin",
                pool_name="default",
                worker_pid=os.getpid(),
                slot_idx=acq.slot_idx,
                generation=acq.generation,
            )
        )
        assert beg.ok is True
        with pytest.raises(asyncio.CancelledError):
            await async_provider.handle_request(
                BrokerRPCRequest(
                    request_id=5,
                    op="release",
                    pool_name="default",
                    worker_pid=os.getpid(),
                    slot_idx=acq.slot_idx,
                    generation=acq.generation,
                    in_tx=True,
                )
            )
    finally:
        await async_provider.close()
        await boom_conn.close()

    sync_ops: list[str] = []

    def _sync_cancel_transport(req: BrokerRPCRequest) -> BrokerRPCResponse:
        sync_ops.append(req.op)
        if req.op == "select":
            raise KeyboardInterrupt("interrupted mid-stack")
        return BrokerRPCResponse(request_id=req.request_id, ok=True, slot_idx=0, generation=1)

    stack_proxy = ProxySyncDriver(_sync_cancel_transport)
    try:
        with pytest.raises(KeyboardInterrupt):
            stack_proxy.execute_stack(
                StatementStack().push_execute("SELECT 1"),
                continue_on_error=True,
            )
        assert sync_ops == ["acquire", "begin", "select", "rollback", "release"]
        assert stack_proxy.is_leased is False
        assert stack_proxy._in_tx is False
    finally:
        stack_proxy.close()

    async_ops: list[str] = []

    async def _async_cancel_transport(req: BrokerRPCRequest) -> BrokerRPCResponse:
        async_ops.append(req.op)
        if req.op == "select":
            raise asyncio.CancelledError("cancelled mid-stack")
        return BrokerRPCResponse(request_id=req.request_id, ok=True, slot_idx=0, generation=1)

    async_stack_proxy = ProxyAsyncDriver(_async_cancel_transport)
    try:
        with pytest.raises(asyncio.CancelledError):
            await async_stack_proxy.execute_stack(
                StatementStack().push_execute("SELECT 1"),
                continue_on_error=True,
            )
        assert async_ops == ["acquire", "begin", "select", "rollback", "release"]
        assert async_stack_proxy.is_leased is False
        assert async_stack_proxy._in_tx is False
    finally:
        await async_stack_proxy.close()


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_sqlspec_provider_unsupported_rpc_operation_message(mode: Literal["sync", "async"]) -> None:
    """Verify unsupported RPC operations report BrokerRPCRequest in the error message."""
    if mode == "sync":
        cfg = make_sync_items_config()
        provider = SQLSpecSyncProvider(cfg)
        try:
            resp = provider.handle_request(BrokerRPCRequest(request_id=99, op="bogus_op"))
        finally:
            provider.close()
            cfg.close_pool()
    else:
        async_cfg = await make_async_items_config()
        async_provider = SQLSpecAsyncProvider(async_cfg)
        try:
            resp = await async_provider.handle_request(BrokerRPCRequest(request_id=99, op="bogus_op"))
        finally:
            await async_provider.close()
            await async_cfg.close_pool()
    assert resp.ok is False
    assert resp.error_message == "Unsupported BrokerRPCRequest operation: 'bogus_op'"


def test_positional_rpc_preserves_column_order_and_decodes_mapping_rows() -> None:
    """Project mappings by column order and preserve duplicate columns in tuple results."""
    provider = SQLSpecSyncProvider(SqliteConfig())
    result = SQLResult(data=[(1, 2)], row_format="tuple", column_names=["id", "id"])
    assert provider._extract_sql_result(result) == ([[1, 2]], ["id", "id"], 1)
    result = SQLResult(data=[{"b": 2, "a": 1}, {"a": 3}], column_names=["a", "b"])
    assert provider._extract_sql_result(result) == ([[1, 2], [3, None]], ["a", "b"], 2)
    assert provider._extract_sql_result(SQLResult(rows_affected=4)) == ([], [], 4)
    stream = _ProviderStream(
        stream_id="stream",
        lease_key=(0, 1),
        chunk_rows=1,
        stream_obj=SimpleNamespace(column_types={"a": int, "b": int}),
    )
    assert provider._finalize_stream_rows(stream, [(1, 2)], exhausted=False, batch_size=1) == (
        [[1, 2]],
        ["a", "b"],
        True,
    )
    assert provider._finalize_stream_rows(stream, [{"b": 4, "a": 3}], exhausted=True, batch_size=1) == (
        [[3, 4]],
        ["a", "b"],
        False,
    )
    for row in ((1, 2), {"b": 2, "a": 1}):
        response = provider._ok_select_one_response(BrokerRPCRequest(), (0, 1), row, columns=("a", "b"))
        decoded = decode_msgpack(encode_msgpack_bytes(response), type=BrokerRPCResponse)
        assert decoded.rows == [[1, 2]]
        assert decoded.columns == ["a", "b"]
    legacy = BrokerRPCResponse(rows=[{"id": 1}])
    assert decode_msgpack(encode_msgpack_bytes(legacy), type=BrokerRPCResponse).rows == [{"id": 1}]


def test_spill_estimate_stops_at_threshold_without_encoding(monkeypatch: pytest.MonkeyPatch) -> None:
    """No complete payload or trailing rows are read once the budget is consumed."""

    class Unreadable(list[Any]):
        def __iter__(self) -> Any:
            pytest.fail("inspected a trailing row")

    provider = SQLSpecSyncProvider(SqliteConfig(), arrow_threshold_bytes=128, arrow_threshold_rows=4)
    monkeypatch.setattr(_base, "encode_msgpack_bytes", lambda _: pytest.fail("encoded twice"))
    assert not provider._should_spill_select([])
    assert not provider._should_spill_select([[None, True, 4, 0.5, "hi", b"hi"]])
    assert provider._should_spill_select([["x" * 128], Unreadable()])
    assert provider._should_spill_select([[{"nested": [b"x" * 128]}], Unreadable()])
    assert provider._should_spill_select([[memoryview(b"x" * 128)], Unreadable()])
    assert provider._should_spill_select([Unreadable()] * 4)
    cycle: list[Any] = []
    cycle.append(cycle)
    assert not provider._should_spill_select([[cycle]])


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_provider_keeps_large_rows_inline_without_arrow(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Unavailable Arrow support must not produce an invalid IPC document."""
    cfg: SQLiteSyncConfig | SQLiteAsyncConfig
    provider: SQLSpecSyncProvider | SQLSpecAsyncProvider
    if mode == "sync":
        cfg = make_sync_items_config()
        provider = SQLSpecSyncProvider(cfg, arrow_threshold_rows=1)
    else:
        cfg = await make_async_items_config()
        provider = SQLSpecAsyncProvider(cfg, arrow_threshold_rows=1)
    monkeypatch.setattr(f"vertebra.extensions.sqlspec.provider._{mode}.import_optional", lambda _: None)
    try:
        response = await settle(mode, provider.handle_request(BrokerRPCRequest(op="select", sql="SELECT 42 AS id")))
        assert response.ok
        assert not response.is_arrow_shm
        assert response.columns == ["id"]
        assert response.rows == [[42]]
    finally:
        await settle(mode, provider.close())
        await settle(mode, cfg.close_pool())
