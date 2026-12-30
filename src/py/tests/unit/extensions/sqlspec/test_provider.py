"""Unit tests for Vertebra SQLSpec SHM host providers and lease lifecycle."""

import asyncio
import os
import sqlite3
import threading
import warnings
from collections.abc import AsyncGenerator, Callable, Generator
from contextlib import asynccontextmanager, contextmanager
from types import SimpleNamespace
from typing import Any, Literal, cast

import pyarrow as pa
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

from tests._support import enter_context, settle
from tests._support.broker import (
    AsyncRecordingBroker,
    CancelBrokerDouble,
    EventLoopAsyncBroker,
    NoQuarantineBroker,
    RecordingBroker,
)
from tests._support.sql import (
    LazyAsyncStreamDriver,
    LazySyncStreamDriver,
    ToggleRollbackSyncDriver,
    make_async_items_config,
    make_sync_items_config,
)
from vertebra.db.adapters.sqlite import AsyncSQLiteDriver, SyncSQLiteDriver
from vertebra.db.arrow import ArrowCursor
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
from vertebra.extensions.sqlspec.provider import arrow as provider_arrow
from vertebra.extensions.sqlspec.provider.arrow import _ProviderStream
from vertebra.extensions.sqlspec.proxy import (
    ProxyAsyncDriver,
    ProxyAsyncSessionContext,
    ProxySyncDriver,
)
from vertebra.utils.serializers import decode_msgpack, encode_msgpack_bytes


class ToggleRollbackAsyncDriver(SQLiteAsyncDriver):
    """SQLiteAsyncDriver subclass whose async ``rollback`` can be toggled to raise on demand."""

    def __init__(
        self,
        connection: Any,
        *,
        statement_config: StatementConfig | None = None,
        fail_rollback: bool | Callable[[], bool] = False,
        error: Exception | None = None,
    ) -> None:
        super().__init__(connection, statement_config=statement_config)
        self.fail_rollback = fail_rollback
        self._rollback_error = error if error is not None else RuntimeError("async rollback failed")

    async def rollback(self) -> None:
        """Raise configured error when ``fail_rollback`` is active, else delegate."""
        should_fail = self.fail_rollback() if callable(self.fail_rollback) else self.fail_rollback
        if should_fail:
            raise self._rollback_error
        await super().rollback()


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
async def test_provider_dispatches_sqlspec_sqlite_sequence_params(
    mode: Literal["sync", "async"],
    params: list[Any] | tuple[Any, ...],
) -> None:
    """Verify SQLSpecSyncProvider and SQLSpecAsyncProvider dispatch sequence params onto SQLite SQLSpec configs."""
    cfg: SQLiteSyncConfig | SQLiteAsyncConfig
    provider: SQLSpecSyncProvider | SQLSpecAsyncProvider
    if mode == "sync":
        cfg = make_sync_items_config()
        provider = SQLSpecSyncProvider(cfg)
    else:
        cfg = await make_async_items_config()
        provider = SQLSpecAsyncProvider(cfg)
    try:
        acq = await settle(mode, provider.handle_request(BrokerRPCRequest(request_id=1, op="acquire", slot_idx=0)))
        assert acq.ok is True

        ins = await settle(
            mode,
            provider.handle_request(
                BrokerRPCRequest(
                    request_id=2,
                    op="execute",
                    slot_idx=acq.slot_idx,
                    generation=acq.generation,
                    sql="INSERT INTO items (id, name) VALUES (?, ?)",
                    params=list(params),
                )
            ),
        )
        assert ins.ok is True
        assert ins.rowcount == 1

        sel = await settle(
            mode,
            provider.handle_request(
                BrokerRPCRequest(
                    request_id=3,
                    op="select",
                    slot_idx=acq.slot_idx,
                    generation=acq.generation,
                    sql="SELECT id, name FROM items WHERE id = ?",
                    params=[params[0]],
                )
            ),
        )
        assert sel.ok is True
        assert sel.rows == [list(params)]
        await settle(mode, provider.close())
    finally:
        await settle(mode, cfg.close_pool())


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
async def test_provider_stream_open_rejects_nonpositive_chunk_rows(
    mode: Literal["sync", "async"],
    bad_chunk_rows: int,
) -> None:
    """Verify stream_open with chunk_rows <= 0 fails with ValueError response."""
    cfg: SQLiteSyncConfig | SQLiteAsyncConfig
    provider: SQLSpecSyncProvider | SQLSpecAsyncProvider
    if mode == "sync":
        cfg = make_sync_items_config()
        provider = SQLSpecSyncProvider(cfg)
    else:
        cfg = await make_async_items_config()
        provider = SQLSpecAsyncProvider(cfg)
    try:
        resp = await settle(
            mode,
            provider.handle_request(
                BrokerRPCRequest(
                    request_id=1,
                    op="stream_open",
                    slot_idx=0,
                    generation=1,
                    sql="SELECT 1",
                    chunk_rows=bad_chunk_rows,
                )
            ),
        )
        assert resp.ok is False
        assert resp.error_type == "ValueError"
    finally:
        await settle(mode, provider.close())
        await settle(mode, cfg.close_pool())


@pytest.mark.parametrize("cleanup_op", ["rollback", "release", "provider_close"])
async def test_provider_closes_active_streams_on_lifecycle_cleanup(
    mode: Literal["sync", "async"],
    cleanup_op: str,
) -> None:
    """Verify active streams are closed under suppress(Exception) on rollback, release, and close."""
    conn: SyncSQLiteDriver | AsyncSQLiteDriver
    driver: LazySyncStreamDriver | LazyAsyncStreamDriver
    provider: SQLSpecSyncProvider | SQLSpecAsyncProvider
    if mode == "sync":
        conn = SyncSQLiteDriver()
        driver = LazySyncStreamDriver(conn, raise_on_close=True)
        provider = SQLSpecSyncProvider(driver)
    else:
        conn = AsyncSQLiteDriver()
        driver = LazyAsyncStreamDriver(conn, raise_on_close=True)
        provider = SQLSpecAsyncProvider(driver)
    try:
        acq = await settle(mode, provider.handle_request(BrokerRPCRequest(request_id=1, op="acquire", slot_idx=0)))
        if cleanup_op == "rollback":
            await settle(
                mode,
                provider.handle_request(
                    BrokerRPCRequest(request_id=2, op="begin", slot_idx=acq.slot_idx, generation=acq.generation)
                ),
            )
        open_resp = await settle(
            mode,
            provider.handle_request(
                BrokerRPCRequest(
                    request_id=3,
                    op="stream_open",
                    slot_idx=acq.slot_idx,
                    generation=acq.generation,
                    sql="SELECT id, name FROM items",
                    chunk_rows=2,
                )
            ),
        )
        assert open_resp.has_more is True
        assert driver.closed_count == 0

        if cleanup_op == "provider_close":
            await settle(mode, provider.close())
        else:
            cleanup_resp = await settle(
                mode,
                provider.handle_request(
                    BrokerRPCRequest(
                        request_id=4,
                        op=cleanup_op,
                        slot_idx=acq.slot_idx,
                        generation=acq.generation,
                        in_tx=(cleanup_op == "rollback"),
                    )
                ),
            )
            assert cleanup_resp.ok is True

        assert driver.closed_count == 1
        assert len(provider.active_streams) == 0
    finally:
        await settle(mode, provider.close())
        await settle(mode, conn.close())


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
async def test_provider_rejects_non_sqlspec_upstreams_with_type_error(
    provider_cls: type[SQLSpecSyncProvider | SQLSpecAsyncProvider],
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


async def test_provider_accepts_sqlspec_configs_and_drivers_end_to_end(mode: Literal["sync", "async"]) -> None:
    """Verify SQLSpecSyncProvider and SQLSpecAsyncProvider serve requests from sqlspec SQLite configs and drivers."""
    provider: SQLSpecSyncProvider | SQLSpecAsyncProvider
    proxy: ProxySyncDriver | ProxyAsyncDriver
    if mode == "sync":
        provider = SQLSpecSyncProvider({"primary": SqliteConfig(connection_config={"database": ":memory:"})})
        proxy = ProxySyncDriver(provider, pool_name="primary")
        query = "SELECT 21 + 21"
    else:
        provider = SQLSpecAsyncProvider({"primary": AiosqliteConfig(connection_config={"database": ":memory:"})})
        proxy = ProxyAsyncDriver(provider, pool_name="primary")
        query = "SELECT 20 + 22"
    try:
        async with enter_context(mode, cast("Any", proxy)) as driver:
            assert await settle(mode, driver.select_value(query)) == 42
    finally:
        await settle(mode, provider.close())


async def test_providers_reject_non_protocol_brokers_at_construction(mode: Literal["sync", "async"]) -> None:
    """Verify SQLSpecSyncProvider and SQLSpecAsyncProvider reject non-protocol brokers with TypeError."""
    cfg: Any
    provider_cls: Any
    if mode == "sync":
        cfg = SQLiteSyncConfig(path=":memory:", share_pool=False)
        provider_cls = SQLSpecSyncProvider
    else:
        cfg = SQLiteAsyncConfig(path=":memory:", share_pool=False)
        provider_cls = SQLSpecAsyncProvider
    bad_broker: Any = NoQuarantineBroker()
    pattern = r"SyncBrokerLeaseSource.*AsyncBrokerLeaseSource"
    try:
        with pytest.raises(TypeError, match=pattern):
            provider_cls(cfg, broker=bad_broker)
        with pytest.raises(TypeError, match=pattern):
            provider_cls(cfg, broker=object())
    finally:
        await settle(mode, cfg.close_pool())


async def test_async_broker_lease_source_runs_coroutines_on_event_loop() -> None:
    """Verify AsyncBrokerLeaseSource acquire, release, and quarantine coroutines run on the event loop."""
    expected_loop = asyncio.get_running_loop()
    expected_thread = threading.get_ident()
    fail_rollback = False

    class _ToggleRollbackConfig(SQLiteAsyncConfig):
        @asynccontextmanager
        async def provide_session(self, *args: Any, **kwargs: Any) -> AsyncGenerator[SQLiteAsyncDriver]:
            async with super().provide_session(*args, **kwargs) as driver:
                yield ToggleRollbackAsyncDriver(
                    driver.connection,
                    statement_config=driver.statement_config,
                    fail_rollback=lambda: fail_rollback,
                )

    broker = EventLoopAsyncBroker()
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
async def test_sqlspec_provider_quarantines_without_release_on_sync_and_async_failures(
    mode: Literal["sync", "async"],
    failure_mode: str,
) -> None:
    """Verify sync/async provider and proxy session release quarantines without release and preserves context."""
    quarantine_msg = "quarantine backend unreachable" if mode == "sync" else "async quarantine failure"
    rollback_msg = "dirty rollback failure" if mode == "sync" else "async rollback failure"
    exit_msg = "session context exit failure" if mode == "sync" else "async context exit failure"

    broker: RecordingBroker | AsyncRecordingBroker
    cfg: Any
    provider: SQLSpecSyncProvider | SQLSpecAsyncProvider
    driver: ProxySyncDriver | ProxyAsyncDriver
    if mode == "sync":

        class _QuarantineSyncBroker(RecordingBroker):
            def quarantine(self, lease: Any, /) -> None:
                super().quarantine(lease)
                if failure_mode == "quarantine_error":
                    raise OSError(quarantine_msg)

        class _FailingSyncConfig(SQLiteSyncConfig):
            def __init__(self) -> None:
                super().__init__(path=":memory:", share_pool=False)
                self.exit_called = False

            @contextmanager
            def provide_session(self, *args: Any, **kwargs: Any) -> Generator[SQLiteSyncDriver]:
                with super().provide_session(*args, **kwargs) as inner:
                    failing = ToggleRollbackSyncDriver(
                        inner.connection,
                        statement_config=inner.statement_config,
                        fail_rollback=failure_mode in ("rollback_error", "quarantine_error"),
                        error=ValueError(rollback_msg),
                    )
                    try:
                        yield failing
                    finally:
                        self.exit_called = True
                        if failure_mode == "exit_error":
                            raise RuntimeError(exit_msg)

        broker = _QuarantineSyncBroker()
        assert isinstance(broker, SyncBrokerLeaseSource)
        cfg = _FailingSyncConfig()
        provider = SQLSpecSyncProvider(cfg, broker=broker)
        driver = ProxySyncDriver(provider, broker=broker)
    else:

        class _QuarantineAsyncBroker(AsyncRecordingBroker):
            async def quarantine(self, lease: Any, /) -> None:
                await super().quarantine(lease)
                if failure_mode == "quarantine_error":
                    raise OSError(quarantine_msg)

        class _FailingAsyncConfig(SQLiteAsyncConfig):
            def __init__(self) -> None:
                super().__init__(path=":memory:", share_pool=False)
                self.exit_called = False

            @asynccontextmanager
            async def provide_session(self, *args: Any, **kwargs: Any) -> AsyncGenerator[SQLiteAsyncDriver]:
                async with super().provide_session(*args, **kwargs) as inner:
                    failing = ToggleRollbackAsyncDriver(
                        inner.connection,
                        statement_config=inner.statement_config,
                        fail_rollback=failure_mode in ("rollback_error", "quarantine_error"),
                        error=ValueError(rollback_msg),
                    )
                    try:
                        yield failing
                    finally:
                        self.exit_called = True
                        if failure_mode == "exit_error":
                            raise RuntimeError(exit_msg)

        broker = _QuarantineAsyncBroker()
        assert isinstance(broker, AsyncBrokerLeaseSource)
        cfg = _FailingAsyncConfig()
        provider = SQLSpecAsyncProvider(cfg, broker=broker)
        driver = ProxyAsyncDriver(provider, broker=broker)

    try:
        await settle(mode, driver.begin())

        with pytest.raises(LeaseQuarantinedError) as exc_info:
            await settle(mode, driver.release_lease())
        assert cfg.exit_called is True
        if failure_mode == "quarantine_error":
            assert quarantine_msg in str(exc_info.value.__cause__)
            assert rollback_msg in str(exc_info.value.__cause__)
        assert len(broker.quarantined) == 1
        assert broker.release_calls == []
    finally:
        await settle(mode, driver.close())
        await settle(mode, provider.close())
        await settle(mode, cfg.close_pool())


async def test_proxy_and_provider_post_failed_commit_transaction_release_and_rollback(
    mode: Literal["sync", "async"],
) -> None:
    """Verify failed commit inside sync/async transaction() releases active provider leases cleanly."""
    sqlite_cfg = StatementConfig(
        parameter_config=ParameterStyleConfig(
            default_parameter_style=ParameterStyle.QMARK,
            supported_parameter_styles={ParameterStyle.QMARK, ParameterStyle.NAMED_COLON},
        )
    )
    commit_err = f"simulated {mode} commit failure"
    upstream_cfg: SQLiteSyncConfig | SQLiteAsyncConfig
    provider: SQLSpecSyncProvider | SQLSpecAsyncProvider
    proxy: ProxySyncDriver | ProxyAsyncDriver
    if mode == "sync":
        upstream_cfg = SQLiteSyncConfig(path=":memory:", share_pool=False, statement_config=sqlite_cfg)
        sync_provider = SQLSpecSyncProvider(upstream_cfg)
        provider = sync_provider

        def sync_failing_commit(req: BrokerRPCRequest) -> BrokerRPCResponse:
            if req.op == "commit":
                return BrokerRPCResponse(
                    request_id=req.request_id,
                    ok=False,
                    slot_idx=req.slot_idx,
                    generation=req.generation,
                    error_type="RuntimeError",
                    error_message=commit_err,
                )
            return sync_provider.handle_request(req)

        proxy = ProxySyncDriver(sync_failing_commit, statement_config=sqlite_cfg)
    else:
        upstream_cfg = SQLiteAsyncConfig(path=":memory:", share_pool=False, statement_config=sqlite_cfg)
        async_provider = SQLSpecAsyncProvider(upstream_cfg)
        provider = async_provider

        async def async_failing_commit(req: BrokerRPCRequest) -> BrokerRPCResponse:
            if req.op == "commit":
                return BrokerRPCResponse(
                    request_id=req.request_id,
                    ok=False,
                    slot_idx=req.slot_idx,
                    generation=req.generation,
                    error_type="RuntimeError",
                    error_message=commit_err,
                )
            return await async_provider.handle_request(req)

        proxy = ProxyAsyncDriver(async_failing_commit, statement_config=sqlite_cfg)

    try:
        await settle(mode, proxy.execute("CREATE TABLE items (id INTEGER PRIMARY KEY)"))
        with pytest.raises(SQLSpecError, match=commit_err):
            async with enter_context(mode, proxy.transaction()):
                await settle(mode, proxy.execute("INSERT INTO items VALUES (1)"))
        assert provider.active_leases == 0
        assert proxy.is_leased is False
        assert proxy._connection_in_transaction() is False
        assert await settle(mode, proxy.select_value("SELECT COUNT(*) FROM items")) == 0
    finally:
        await settle(mode, proxy.close())
        await settle(mode, provider.close())
        await settle(mode, upstream_cfg.close_pool())


async def test_cancelled_error_propagates_unwrapped_from_release_lease_and_provider() -> None:
    """Verify asyncio.CancelledError propagates unwrapped while still quarantining broker leases."""

    async def _cancel_on_release_transport(req: BrokerRPCRequest) -> BrokerRPCResponse:
        if req.op == "release":
            raise asyncio.CancelledError("loop cancelled")
        return BrokerRPCResponse(request_id=req.request_id, ok=True, slot_idx=0, generation=1)

    proxy_broker = CancelBrokerDouble()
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

    provider_broker = CancelBrokerDouble()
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

    boom_conn = AsyncSQLiteDriver()
    async_provider = SQLSpecAsyncProvider(
        ToggleRollbackAsyncDriver(boom_conn, fail_rollback=True, error=ValueError("rollback exploded")),
        broker=_CancelQuarantineBroker(),
    )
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


async def test_sqlspec_provider_unsupported_rpc_operation_message(mode: Literal["sync", "async"]) -> None:
    """Verify unsupported RPC operations report BrokerRPCRequest in the error message."""
    cfg: SQLiteSyncConfig | SQLiteAsyncConfig
    provider: SQLSpecSyncProvider | SQLSpecAsyncProvider
    if mode == "sync":
        cfg = make_sync_items_config()
        provider = SQLSpecSyncProvider(cfg)
    else:
        cfg = await make_async_items_config()
        provider = SQLSpecAsyncProvider(cfg)
    try:
        resp = await settle(mode, provider.handle_request(BrokerRPCRequest(request_id=99, op="bogus_op")))
    finally:
        await settle(mode, provider.close())
        await settle(mode, cfg.close_pool())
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


async def test_provider_eperm_shm_fallback_emits_inline_without_tracking(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify select and select_to_arrow emit inline responses without tracking SHM when write_ipc_to_shm raises EPERM."""

    class _DenyingNativeCursor:
        @staticmethod
        def write_ipc_to_shm(name: str, payload: Any, row_count: int) -> Any:
            _ = (name, payload, row_count)
            raise PermissionError("EPERM")

    monkeypatch.setattr(provider_arrow, "NativeArrowCursor", _DenyingNativeCursor)
    seed = [(1, "alpha"), (2, "beta"), (3, "gamma")]
    cfg: SQLiteSyncConfig | SQLiteAsyncConfig
    provider: SQLSpecSyncProvider | SQLSpecAsyncProvider
    if mode == "sync":
        cfg = make_sync_items_config(seed_rows=seed)
        provider = SQLSpecSyncProvider(cfg, arrow_threshold_rows=1)
    else:
        cfg = await make_async_items_config(seed_rows=seed)
        provider = SQLSpecAsyncProvider(cfg, arrow_threshold_rows=1)
    try:
        sel_resp = await settle(
            mode,
            provider.handle_request(
                BrokerRPCRequest(request_id=1, op="select", sql="SELECT id, name FROM items ORDER BY id")
            ),
        )
        assert sel_resp.ok is True
        assert sel_resp.is_arrow_shm is False
        assert sel_resp.columns == ["id", "name"]
        assert sel_resp.rows == [[1, "alpha"], [2, "beta"], [3, "gamma"]]
        assert sel_resp.rowcount == 3
        assert provider.active_arrow_buffers == frozenset()

        arrow_resp = await settle(
            mode,
            provider.handle_request(
                BrokerRPCRequest(request_id=2, op="select_to_arrow", sql="SELECT id, name FROM items ORDER BY id")
            ),
        )
        assert arrow_resp.ok is True
        assert arrow_resp.is_arrow_shm is False
        assert arrow_resp.columns == ["id", "name"]
        assert arrow_resp.rows == []
        assert arrow_resp.arrow_ipc is not None
        assert arrow_resp.arrow_byte_len == len(arrow_resp.arrow_ipc)
        assert arrow_resp.rowcount == 3
        decoded = pa.ipc.open_stream(pa.py_buffer(arrow_resp.arrow_ipc)).read_all()
        assert decoded.to_pylist() == [
            {"id": 1, "name": "alpha"},
            {"id": 2, "name": "beta"},
            {"id": 3, "name": "gamma"},
        ]
        async with enter_context(mode, cfg.provide_session()) as session:
            expected_arrow = await settle(
                mode, cast("Any", session).select_to_arrow("SELECT id, name FROM items ORDER BY id")
            )
        assert decoded.schema == expected_arrow.get_data().schema
        assert provider.active_arrow_buffers == frozenset()

        int32_schema = pa.schema([("id", pa.int32()), ("label", pa.string())])
        empty_int32 = pa.table({"id": pa.array([], type=pa.int32()), "label": pa.array([], type=pa.string())})
        driver_cls: Any = SQLiteSyncDriver if mode == "sync" else SQLiteAsyncDriver
        if mode == "sync":
            monkeypatch.setattr(
                driver_cls,
                "select_to_arrow",
                lambda _self, *_a, **_kw: SimpleNamespace(to_arrow=lambda: empty_int32, column_names=["id", "label"]),
            )
        else:

            async def _fake_empty_arrow(_self: Any, *_a: Any, **_kw: Any) -> Any:
                return SimpleNamespace(to_arrow=lambda: empty_int32, column_names=["id", "label"])

            monkeypatch.setattr(driver_cls, "select_to_arrow", _fake_empty_arrow)

        empty_resp = await settle(
            mode,
            provider.handle_request(BrokerRPCRequest(request_id=3, op="select_to_arrow", sql="SELECT id, label")),
        )
        assert empty_resp.ok is True
        assert empty_resp.is_arrow_shm is False
        assert empty_resp.rows == []
        assert empty_resp.rowcount == 0
        assert empty_resp.columns == ["id", "label"]
        assert empty_resp.arrow_ipc is not None
        empty_decoded = pa.ipc.open_stream(pa.py_buffer(empty_resp.arrow_ipc)).read_all()
        assert empty_decoded.num_rows == 0
        assert empty_decoded.schema == int32_schema
    finally:
        await settle(mode, provider.close())
        await settle(mode, cfg.close_pool())


def test_provider_build_spilled_select_response_releases_empty_buffer_view(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_build_spilled_select_response closes an empty cursor.buffer_view() via its context manager."""
    events: list[str] = []

    class _EmptyView:
        def __enter__(self) -> "_EmptyView":
            events.append("enter")
            return self

        def __exit__(self, _exc_type: Any, _exc: Any, _tb: Any) -> None:
            events.append("exit")

        def __bool__(self) -> bool:
            return False

    class _EmptyInlineCursor:
        used_shm = False
        columns = ("id",)
        row_count = 0

        def buffer_view(self) -> _EmptyView:
            return _EmptyView()

    monkeypatch.setattr(SQLSpecSyncProvider, "_cursor_positional_rows", lambda _self, _cursor, _cols: ([], ["id"]))
    cfg = make_sync_items_config(seed_rows=[])
    provider = SQLSpecSyncProvider(cfg, arrow_threshold_rows=1)
    try:
        resp = provider._build_spilled_select_response(
            BrokerRPCRequest(request_id=9, op="select_to_arrow", sql="SELECT id"),
            False,
            ["id"],
            0,
            cast("Any", _EmptyInlineCursor()),
        )
        assert events == ["enter", "exit"]
        assert resp.ok is True
        assert resp.is_arrow_shm is False
        assert resp.rows == []
        assert resp.columns == ["id"]
    finally:
        provider.close()
        cfg.close_pool()


def test_write_vtbarrow_cursor_closes_buffer_view(monkeypatch: pytest.MonkeyPatch) -> None:
    """_write_vtbarrow_cursor releases ArrowCursor.buffer_view() on success and PermissionError."""
    events: list[str] = []

    class _TrackedView:
        def __init__(self, payload: bytes) -> None:
            self._payload = payload

        def __enter__(self) -> bytes:
            events.append("enter")
            return self._payload

        def __exit__(self, _exc_type: Any, _exc: Any, _tb: Any) -> None:
            events.append("exit")

    class _TrackedCursor(ArrowCursor):
        def buffer_view(self) -> Any:
            return _TrackedView(b"ipc-bytes")

    class _FakeNativeArrowCursor:
        @staticmethod
        def write_ipc_to_shm(*_args: Any) -> Any:
            raise PermissionError("no shm")

    monkeypatch.setattr(provider_arrow, "NativeArrowCursor", _FakeNativeArrowCursor)
    cursor = _TrackedCursor(b"ipc-bytes", columns=("id",), used_shm=False, row_count=1)
    result = provider_arrow._write_vtbarrow_cursor(cursor)
    assert events == ["enter", "exit"]
    assert result.used_shm is False
    assert result.row_count == 1
