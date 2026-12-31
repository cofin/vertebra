"""Unit tests for Vertebra SQLSpec SHM proxy drivers and configs."""

import asyncio
import os
import sqlite3
import threading
import warnings
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Literal, cast

import msgspec
import pyarrow as pa
import pytest
import sqlspec.exceptions as sqlspec_exceptions
from advanced_alchemy.extensions.litestar import SQLAlchemyPlugin
from sqlspec import SQL, StatementStack, sql
from sqlspec.core import SQLResult
from sqlspec.core.filters import LimitOffsetFilter
from sqlspec.core.parameters import ParameterStyle, ParameterStyleConfig
from sqlspec.core.result import ArrowResult
from sqlspec.core.statement import StatementConfig
from sqlspec.driver import AsyncDriverAdapterBase, AsyncRowStream, SyncDriverAdapterBase, SyncRowStream
from sqlspec.exceptions import (
    CheckViolationError,
    DataError,
    ForeignKeyViolationError,
    IntegrityError,
    MultipleResultsFoundError,
    NotFoundError,
    NotNullViolationError,
    OperationalError,
    ReplicaUnavailableError,
    SQLParsingError,
    SQLSpecError,
    StackExecutionError,
    UniqueViolationError,
)
from sqlspec.exceptions import ImproperConfigurationError as SQLSpecImproperConfigurationError

from tests._support import enter_context, settle
from tests._support.broker import (
    AsyncRecordingBroker,
    BlockingSyncLeaseSource,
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
from tests.unit.shm_test_support import read_shm_bytes, shm_exists, unique_shm_name
from vertebra._vertebra import ArrowCursor as NativeArrowCursor
from vertebra._vertebra import LeaseBroker, RawJsonResponse, RawMsgPackResponse
from vertebra.db.adapters.sqlite import AsyncSQLiteDriver, SyncSQLiteDriver
from vertebra.db.arrow import ArrowCursor
from vertebra.db.driver import InterfaceError
from vertebra.extensions.alchemy import (
    AsyncSessionBroker,
    BrokerPlugin,
    SyncSessionBroker,
    create_alchemy_plugin,
    create_sync_alchemy_config,
)
from vertebra.extensions.broker.errors import LeaseQuarantinedError
from vertebra.extensions.broker.transport import AsyncBrokerTransport, BrokerConfig, SyncBrokerTransport
from vertebra.extensions.sqlspec.adapters.sqlite import (
    SQLiteAsyncConfig,
    SQLiteSyncConfig,
    SQLiteSyncDriver,
)
from vertebra.extensions.sqlspec.leases import quarantine_lease
from vertebra.extensions.sqlspec.plugin import ProxyAsyncConfig, ProxySyncConfig
from vertebra.extensions.sqlspec.provider import (
    AsyncBrokerLeaseSource,
    BrokerRPCRequest,
    BrokerRPCResponse,
    SQLSpecAsyncProvider,
    SQLSpecSyncProvider,
    SyncBrokerLeaseSource,
    unlink_arrow_shm,
)
from vertebra.extensions.sqlspec.provider import arrow as provider_arrow
from vertebra.extensions.sqlspec.provider.arrow import write_vtbarrow_cursor
from vertebra.extensions.sqlspec.proxy import (
    ProxyAsyncDriver,
    ProxyAsyncSessionContext,
    ProxySyncDriver,
    ProxySyncSessionContext,
)
from vertebra.extensions.sqlspec.proxy._common import (
    _SQLSPEC_ERROR_MAP,
    TUPLE_ROWS,
    BaseProxyDriverMixin,
    Projection,
    raise_for_error,
)
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import encode_json_bytes


class ItemRow(msgspec.Struct, frozen=True, gc=False):
    """Typed row schema for testing msgspec conversion across inline and Arrow SHM paths."""

    id: int
    name: str


class StrictPositiveRow(msgspec.Struct, frozen=True, gc=False):
    """Row schema that fails conversion when name is not an integer to test exception cleanup."""

    id: int
    name: int

    def __post_init__(self) -> None:
        if not isinstance(self.name, int):
            raise msgspec.ValidationError("expected integer name")


async def test_proxy_driver_small_inline_results(mode: Literal["sync", "async"]) -> None:
    """Verify small result sets (< 256 rows) return inline via ProxySyncDriver and ProxyAsyncDriver."""
    pool_name = "primary" if mode == "sync" else "async_pool"
    cfg: Any = (
        make_sync_items_config(bind_key=pool_name)
        if mode == "sync"
        else await make_async_items_config(bind_key=pool_name)
    )
    provider_cls: dict[Literal["sync", "async"], type[Any]] = {
        "sync": SQLSpecSyncProvider,
        "async": SQLSpecAsyncProvider,
    }
    context_cls: dict[Literal["sync", "async"], type[Any]] = {
        "sync": ProxySyncSessionContext,
        "async": ProxyAsyncSessionContext,
    }
    broker = SyncBrokerTransport(BrokerConfig(pool_size=4, max_overflow=2))
    provider = provider_cls[mode](cfg, broker=broker, pool_name=pool_name, arrow_threshold_rows=256)
    try:
        async with enter_context(mode, context_cls[mode](provider, broker=broker, pool_name=pool_name)) as driver:
            inserted = await settle(mode, driver.execute("INSERT INTO items (id, name) VALUES (?, ?)", 1, "alpha"))
            assert isinstance(inserted, SQLResult)
            assert inserted.rows_affected == 1

            batch_result = await settle(
                mode,
                driver.execute_many(
                    "INSERT INTO items (id, name) VALUES (?, ?)",
                    [(2, "beta"), (3, "gamma")],
                ),
            )
            assert isinstance(batch_result, SQLResult)
            assert batch_result.rows_affected == 2

            rows = await settle(mode, driver.select("SELECT id, name FROM items ORDER BY id"))
            assert driver.last_response is not None
            assert driver.last_response.is_arrow_shm is False
            assert rows == [
                {"id": 1, "name": "alpha"},
                {"id": 2, "name": "beta"},
                {"id": 3, "name": "gamma"},
            ]

            typed_rows = await settle(
                mode,
                driver.fetch("SELECT id, name FROM items ORDER BY id", schema_type=ItemRow),
            )
            assert typed_rows == [
                ItemRow(id=1, name="alpha"),
                ItemRow(id=2, name="beta"),
                ItemRow(id=3, name="gamma"),
            ]

            one = await settle(
                mode, driver.select_one("SELECT id, name FROM items WHERE id = ?", 2, schema_type=ItemRow)
            )
            assert one == ItemRow(id=2, name="beta")

            maybe_row = await settle(mode, driver.select_one_or_none("SELECT id, name FROM items WHERE id = ?", 999))
            assert maybe_row is None

            existing_row = await settle(
                mode,
                driver.select_one_or_none(
                    "SELECT id, name FROM items WHERE id = ?",
                    3,
                    schema_type=ItemRow,
                ),
            )
            assert existing_row == ItemRow(id=3, name="gamma")

            total = await settle(mode, driver.select_value("SELECT COUNT(*) FROM items"))
            assert total == 3

            with pytest.raises(NotFoundError):
                await settle(mode, driver.select_one("SELECT id, name FROM items WHERE id = ?", 999))

        metrics = broker.metrics()
        assert metrics.active_leases == 0
        assert metrics.total_acquired == 1
        assert metrics.total_released == 1
    finally:
        await settle(mode, provider.close())
        await settle(mode, cfg.close_pool())
        broker.close()


async def test_large_result_sets_and_select_to_arrow_zero_copy_shm_spill_and_cleanup(
    mode: Literal["sync", "async"],
    tmp_path: Path,
) -> None:
    """Verify >= 256 row results and select_to_arrow spill to VTBARROW ArrowCursor and always unlink."""
    db_path = str(tmp_path / f"large_items_{mode}.db")
    batch = [(idx, f"item-{idx}") for idx in range(1, 301)]
    cfg: Any
    provider: Any
    proxy: Any
    broker = SyncBrokerTransport(BrokerConfig(pool_size=4, max_overflow=1))
    if mode == "sync":
        cfg = make_sync_items_config(path=db_path, seed_rows=batch)
        provider = SQLSpecSyncProvider(cfg, broker=broker, arrow_threshold_rows=256)
        proxy = ProxySyncDriver(provider, broker=broker)
    else:
        cfg = await make_async_items_config(path=db_path, seed_rows=batch)
        provider = SQLSpecAsyncProvider(cfg, broker=broker, arrow_threshold_rows=256)
        proxy = ProxyAsyncDriver(provider, broker=broker)
    try:
        async with enter_context(mode, proxy) as driver:
            rows = await settle(mode, driver.select("SELECT id, name FROM items ORDER BY id"))
            assert len(rows) == 300
            assert rows[0] == {"id": 1, "name": "item-1"}
            assert rows[-1] == {"id": 300, "name": "item-300"}
            assert driver.last_response is not None
            assert driver.last_response.is_arrow_shm is True
            spilled_shm_name = driver.last_response.arrow_shm_name
            assert spilled_shm_name.lstrip("/").startswith("vtb-arrow-")
            assert driver.last_response.arrow_byte_len > 0
            assert not shm_exists(spilled_shm_name)
            assert len(provider.active_arrow_buffers) == 0

            arrow_result = await settle(
                mode, driver.select_to_arrow("SELECT id, name FROM items WHERE id <= 5 ORDER BY id")
            )
            assert arrow_result.num_rows == 5
            assert arrow_result.column_names == ["id", "name"]
            assert arrow_result.to_dict() == [
                {"id": 1, "name": "item-1"},
                {"id": 2, "name": "item-2"},
                {"id": 3, "name": "item-3"},
                {"id": 4, "name": "item-4"},
                {"id": 5, "name": "item-5"},
            ]
            assert arrow_result.get_data() is not None
            assert driver.last_response is not None
            assert driver.last_response.is_arrow_shm is True
            arrow_shm_name = driver.last_response.arrow_shm_name
            assert not shm_exists(arrow_shm_name)
            assert len(provider.active_arrow_buffers) == 0

            with pytest.raises(msgspec.ValidationError, match="expected integer name"):
                await settle(
                    mode,
                    driver.select("SELECT id, name FROM items ORDER BY id", schema_type=StrictPositiveRow),
                )
            assert driver.last_response is not None
            failed_shm_name = driver.last_response.arrow_shm_name
            assert failed_shm_name.lstrip("/").startswith("vtb-arrow-")
            assert not shm_exists(failed_shm_name)
            assert len(provider.active_arrow_buffers) == 0

        direct_resp = await settle(
            mode,
            provider.handle_request(
                BrokerRPCRequest(
                    request_id=700,
                    op="select_to_arrow",
                    slot_idx=5,
                    generation=5,
                    sql="SELECT id, name FROM items WHERE id <= 2 ORDER BY id",
                )
            ),
        )
        assert direct_resp.is_arrow_shm is True
        assert shm_exists(direct_resp.arrow_shm_name)
        await settle(
            mode,
            provider.handle_request(
                BrokerRPCRequest(
                    op="arrow_release", slot_idx=5, generation=6, arrow_shm_name=direct_resp.arrow_shm_name
                )
            ),
        )
        assert direct_resp.arrow_shm_name in provider.active_arrow_buffers
        assert read_shm_bytes(direct_resp.arrow_shm_name)[:8] == b"VTBARROW"
        await settle(
            mode,
            provider.handle_request(
                BrokerRPCRequest(
                    request_id=701,
                    op="release",
                    slot_idx=5,
                    generation=5,
                    in_tx=False,
                )
            ),
        )
        assert not shm_exists(direct_resp.arrow_shm_name)
        assert len(provider.active_arrow_buffers) == 0
    finally:
        await settle(mode, provider.close())
        await settle(mode, cfg.close_pool())
        broker.close()


async def test_multi_statement_transaction_pinning_sync_and_async(
    mode: Literal["sync", "async"],
    tmp_path: Path,
) -> None:
    """Verify begin -> execute -> commit/rollback stays pinned to the exact (slot_idx, generation) lease."""
    db_path = str(tmp_path / f"tx_pin_{mode}.db")
    broker = SyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=1))
    cfg: Any
    provider: Any
    proxy: Any
    if mode == "sync":
        cfg = make_sync_items_config(path=db_path)
        provider = SQLSpecSyncProvider(cfg, broker=broker)
        proxy = ProxySyncDriver(provider, broker=broker)
    else:
        cfg = await make_async_items_config(path=db_path)
        provider = SQLSpecAsyncProvider(cfg, broker=broker)
        proxy = ProxyAsyncDriver(provider, broker=broker)
    try:
        async with enter_context(mode, proxy) as driver:
            initial_slot = driver.slot_idx
            initial_gen = driver.generation
            assert initial_gen > 0

            await settle(mode, driver.begin())
            in_tx_before: bool = driver.in_transaction
            assert in_tx_before is True
            assert provider.is_in_transaction(initial_slot, initial_gen) is True

            await settle(mode, driver.execute("INSERT INTO items (id, name) VALUES (?, ?)", 1, "tx-committed"))
            assert driver.slot_idx == initial_slot
            assert driver.generation == initial_gen

            await settle(mode, driver.commit())
            assert driver.in_transaction is False
            assert provider.is_in_transaction(initial_slot, initial_gen) is False
            assert await settle(mode, driver.select_value("SELECT name FROM items WHERE id = ?", 1)) == "tx-committed"

            await settle(mode, driver.begin())
            await settle(mode, driver.execute("INSERT INTO items (id, name) VALUES (?, ?)", 2, "tx-rolled-back"))
            assert await settle(mode, driver.select_value("SELECT COUNT(*) FROM items")) == 2
            assert driver.slot_idx == initial_slot
            assert driver.generation == initial_gen
            await settle(mode, driver.rollback())
            assert driver.in_transaction is False
            assert await settle(mode, driver.select_value("SELECT COUNT(*) FROM items")) == 1

            with pytest.raises(RuntimeError, match="abort tx"):
                async with enter_context(mode, driver.transaction()):
                    await settle(mode, driver.execute("INSERT INTO items (id, name) VALUES (?, ?)", 3, "tx-failed"))
                    raise RuntimeError("abort tx")

            assert driver.in_transaction is False
            assert await settle(mode, driver.select_value("SELECT COUNT(*) FROM items")) == 1

            async with enter_context(mode, driver.transaction()):
                await settle(mode, driver.execute("INSERT INTO items (id, name) VALUES (?, ?)", 4, "tx-ok"))
                assert driver.slot_idx == initial_slot
                assert driver.generation == initial_gen
            assert await settle(mode, driver.select_value("SELECT COUNT(*) FROM items")) == 2
    finally:
        await settle(mode, provider.close())
        await settle(mode, cfg.close_pool())
        broker.close()


def test_raw_frame_serialization_and_error_handling() -> None:
    """Verify handle_raw_frame supports both MessagePack and JSON envelopes and propagates errors."""
    cfg = make_sync_items_config()
    provider = SQLSpecSyncProvider(cfg)
    try:
        acq_req = BrokerRPCRequest(request_id=1, op="acquire", pool_name="default", worker_pid=1234)
        raw_resp = provider.handle_raw_frame(encode_json_bytes(acq_req))
        parsed_resp = msgspec.json.decode(raw_resp, type=BrokerRPCResponse)
        assert parsed_resp.ok is True
        assert parsed_resp.generation >= 1

        bad_driver = ProxySyncDriver(provider.handle_raw_frame)
        with pytest.raises(SQLParsingError, match="no such table"):
            bad_driver.execute("SELECT * FROM nonexistent_table")
    finally:
        provider.close()
        cfg.close_pool()


async def test_alchemy_plugin_and_shm_session_broker_proxied_sessions() -> None:
    """Verify AlchemyPlugin and SessionBroker acquire leases, roll back on error, and release cleanly."""
    transport = SyncBrokerTransport(BrokerConfig(pool_size=3, max_overflow=1))
    session_broker = SyncSessionBroker(transport=transport, capacity=3, bind_key="primary")
    async_session_broker = AsyncSessionBroker(transport=transport, capacity=3, bind_key="primary_async")

    class FakeSession:
        def __init__(self) -> None:
            self.executed: list[str] = []
            self.rolled_back: bool = False
            self.closed: bool = False

        def execute(self, sql: str) -> str:
            self.executed.append(sql)
            return sql

        def rollback(self) -> None:
            self.rolled_back = True

        def close(self) -> None:
            self.closed = True

    class FakeAsyncSession:
        def __init__(self) -> None:
            self.executed: list[str] = []
            self.rolled_back: bool = False
            self.closed: bool = False

        async def execute(self, sql: str) -> str:
            self.executed.append(sql)
            return sql

        async def rollback(self) -> None:
            self.rolled_back = True

        async def close(self) -> None:
            self.closed = True

    created_sync: list[FakeSession] = []
    created_async: list[FakeAsyncSession] = []

    def make_sync() -> FakeSession:
        s = FakeSession()
        created_sync.append(s)
        return s

    def make_async() -> FakeAsyncSession:
        s = FakeAsyncSession()
        created_async.append(s)
        return s

    sync_cfg = SimpleNamespace(
        bind_key="primary",
        session_maker_instance=make_sync,
        provide_session=make_sync,
    )
    async_cfg = SimpleNamespace(
        bind_key="primary_async",
        session_maker_instance=make_async,
        provide_session=make_async,
    )

    with session_broker.provide_session(sync_cfg) as sess:
        assert session_broker.in_use == 1
        assert transport.metrics().active_leases == 1
        sess.execute("SELECT 1")

    assert session_broker.in_use == 0
    assert transport.metrics().active_leases == 0
    first_sync_rolled_back = created_sync[-1].rolled_back
    assert first_sync_rolled_back is False
    assert created_sync[-1].closed is True

    with pytest.raises(ValueError, match="sync failure"), session_broker.provide_session(sync_cfg) as sess:
        assert transport.metrics().active_leases == 1
        sess.execute("INSERT INTO t VALUES (1)")
        raise ValueError("sync failure")

    assert session_broker.in_use == 0
    assert transport.metrics().active_leases == 0
    assert created_sync[-1].rolled_back is True
    assert created_sync[-1].closed is True

    async with async_session_broker.provide_session(async_cfg) as async_sess:
        assert async_session_broker.in_use == 1
        assert transport.metrics().active_leases == 1
        await async_sess.execute("SELECT 2")

    assert async_session_broker.in_use == 0
    assert transport.metrics().active_leases == 0
    first_async_rolled_back = created_async[-1].rolled_back
    assert first_async_rolled_back is False
    assert created_async[-1].closed is True

    with pytest.raises(RuntimeError, match="async failure"):
        async with async_session_broker.provide_session(async_cfg) as async_sess:
            await async_sess.execute("INSERT INTO t VALUES (2)")
            raise RuntimeError("async failure")

    assert async_session_broker.in_use == 0
    assert transport.metrics().active_leases == 0
    assert created_async[-1].rolled_back is True
    assert created_async[-1].closed is True

    sa_mod = import_optional("sqlalchemy")
    if sa_mod is not None:
        engine = sa_mod.create_engine("sqlite:///:memory:")
        broker_plugin = BrokerPlugin(BrokerConfig(pool_size=4, max_overflow=1))
        assert isinstance(broker_plugin.transport, SyncBrokerTransport)
        sa_session_broker = SyncSessionBroker(transport=broker_plugin.transport, bind_key="sa_engine")
        sa_session_broker.attach_to_engine(engine)

        sa_sync_config = create_sync_alchemy_config(
            connection_string="sqlite:///:memory:",
            bind_key="sa_engine",
            framework="litestar",
        )
        sa_plugin = create_alchemy_plugin(sa_sync_config, framework="litestar")
        assert isinstance(sa_plugin, SQLAlchemyPlugin)

        before_acquired = broker_plugin.transport.metrics().total_acquired
        with engine.connect() as conn:
            assert broker_plugin.transport.metrics().active_leases >= 1
            res = conn.execute(sa_mod.text("SELECT 42")).scalar()
            assert res == 42
        assert broker_plugin.transport.metrics().total_acquired > before_acquired
        assert broker_plugin.transport.metrics().active_leases == 0
        engine.dispose()


async def test_proxy_sync_driver_releases_and_quarantines_async_shm_transport_synchronously() -> None:
    """Verify ProxySyncDriver releases via lease.release_sync() and rejects sync transport quarantine."""
    async_broker = AsyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0, acquire_timeout_ms=100))
    sync_cfg = make_sync_items_config()
    provider = SQLSpecSyncProvider(sync_cfg)
    try:
        driver = ProxySyncDriver(provider, broker=async_broker)
        lease = await async_broker.acquire(bind_key="sync_fallback")
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always", RuntimeWarning)
            driver._release_broker_lease(lease)
            assert async_broker.metrics().active_leases == 0

            bad_lease = await async_broker.acquire(bind_key="sync_quarantine")
            with pytest.raises(InterfaceError, match="AsyncBrokerTransport cannot quarantine leases synchronously"):
                driver._quarantine_broker_lease(bad_lease)
            with pytest.raises(InterfaceError, match="AsyncBrokerTransport cannot quarantine leases synchronously"):
                quarantine_lease(async_broker, bad_lease)
            await async_broker.quarantine(bad_lease)
            assert bad_lease.quarantined is True
            assert async_broker.quarantined_count() == 1
            await async_broker.dispose_quarantined(bad_lease)
            assert async_broker.quarantined_count() == 0

        runtime_warnings = [w for w in caught if issubclass(w.category, RuntimeWarning)]
        assert runtime_warnings == []
    finally:
        provider.close()
        sync_cfg.close_pool()
        await async_broker.close()


@pytest.mark.parametrize(
    ("error_type", "expected_cls"),
    [
        ("LeaseQuarantinedError", LeaseQuarantinedError),
        ("NotFoundError", NotFoundError),
        ("IntegrityError", IntegrityError),
        ("UniqueViolationError", UniqueViolationError),
        ("OperationalError", OperationalError),
        ("StackExecutionError", StackExecutionError),
        ("ReplicaUnavailableError", ReplicaUnavailableError),
        ("CustomRemoteError", SQLSpecError),
        ("", SQLSpecError),
    ],
)
def test_proxy_raise_for_error_mapping(error_type: str, expected_cls: type[Exception]) -> None:
    """Verify _raise_for_error separates broker quarantine from typed sqlspec exceptions and falls back cleanly."""
    resp = BrokerRPCResponse(
        request_id=1,
        ok=False,
        slot_idx=2,
        generation=3,
        error_type=error_type,
        error_message="remote failure",
    )
    for raise_fn in (raise_for_error, ProxySyncDriver._raise_for_error, ProxyAsyncDriver._raise_for_error):
        with pytest.raises(expected_cls) as exc_info:
            raise_fn(resp)
        if isinstance(exc_info.value, LeaseQuarantinedError):
            assert exc_info.value.slot_index == 2
            assert exc_info.value.generation == 3
        elif error_type == "":
            assert str(exc_info.value) == "BrokerRPCError: remote failure"


async def test_proxy_sync_and_async_chunked_streaming_and_early_close(mode: Literal["sync", "async"]) -> None:
    """Verify select_stream uses paged stream_open/stream_fetch RPCs and cleans up on early close or error."""
    conn: Any
    driver_upstream: Any
    provider: Any
    ops: list[str] = []
    prefix = "s" if mode == "sync" else "as"

    def make_proxy() -> Any:
        if mode == "sync":
            return ProxySyncDriver(spy)
        return ProxyAsyncDriver(aspy)

    if mode == "sync":
        conn = SyncSQLiteDriver()
        driver_upstream = LazySyncStreamDriver(conn)
        provider = SQLSpecSyncProvider(driver_upstream)

        def spy(req: BrokerRPCRequest) -> Any:
            ops.append(req.op)
            return provider.handle_request(req)
    else:
        conn = AsyncSQLiteDriver()
        driver_upstream = LazyAsyncStreamDriver(conn)
        provider = SQLSpecAsyncProvider(driver_upstream)

        async def aspy(req: BrokerRPCRequest) -> Any:
            ops.append(req.op)
            return await provider.handle_request(req)

    try:
        async with enter_context(mode, make_proxy()) as driver:
            async with enter_context(
                mode,
                driver.select_stream("SELECT id, name FROM items", chunk_size=2, native_only=True),
            ) as stream:
                first_row = next(stream) if mode == "sync" else await stream.__anext__()
                assert first_row == {"id": 1, "name": f"{prefix}-1"}
                assert ops == ["acquire", "stream_open"]
                remaining_rows = list(stream) if mode == "sync" else [row async for row in stream]
                assert [r["id"] for r in remaining_rows] == [2, 3, 4, 5]
            assert driver_upstream.closed_count == 1
            assert ops == ["acquire", "stream_open", "stream_fetch", "stream_fetch"]
            assert len(provider.active_streams) == 0

        driver_upstream.yielded_count = 0
        ops.clear()
        with pytest.raises(RuntimeError, match="abort stream"):
            async with enter_context(mode, make_proxy()) as driver:
                open_stream = driver.select_stream("SELECT id, name FROM items", chunk_size=2)
                first_early = next(open_stream) if mode == "sync" else await open_stream.__anext__()
                assert first_early == {"id": 1, "name": f"{prefix}-1"}
                assert len(provider.active_streams) == 1
                raise RuntimeError("abort stream")
        assert "stream_close" in ops
        assert driver_upstream.closed_count == 2
        assert len(provider.active_streams) == 0
    finally:
        await settle(mode, provider.close())
        await settle(mode, conn.close())


async def test_proxy_malformed_rpc_frame_raises_data_error(mode: Literal["sync", "async"]) -> None:
    """Verify malformed msgpack broker RPC frames fail loudly with DataError / SQLSpecError."""
    driver: ProxySyncDriver | ProxyAsyncDriver
    if mode == "sync":
        driver = ProxySyncDriver(lambda _payload: b"\xc1\xff\x00invalid-msgpack")
    else:

        async def bad_async_transport(_payload: bytes) -> bytes:
            return b"\xc1\xff\x00invalid-msgpack"

        driver = ProxyAsyncDriver(bad_async_transport)
    with pytest.raises(DataError, match="Malformed broker RPC response frame"):
        await settle(mode, driver.execute("SELECT 1"))


async def test_proxy_configs_provide_connection_leasing_arg_forwarding_and_savepoints(
    mode: Literal["sync", "async"],
) -> None:
    """Verify ProxySyncConfig/ProxyAsyncConfig provide_connection leases via broker, forwards args, and honors savepoints."""
    bind_key = "primary" if mode == "sync" else "async_primary"
    wrapped = SimpleNamespace(
        dialect="sqlite",
        bind_key=bind_key,
        provide_session=lambda *args, **kwargs: (args, kwargs),
        provide_connection=lambda *args, **kwargs: (args, kwargs),
    )
    proxy_cfg_cls: Any = ProxySyncConfig if mode == "sync" else ProxyAsyncConfig
    delegating_cfg = proxy_cfg_cls(wrapped)
    assert delegating_cfg.provide_session("arg1", opt=True) == (("arg1",), {"opt": True})
    assert delegating_cfg.provide_connection("arg2", opt=False) == (("arg2",), {"opt": False})

    broker: Any
    proxied_inner: Any
    if mode == "sync":
        broker = SyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0))
        proxied_inner = make_sync_items_config(bind_key=bind_key)
    else:
        broker = AsyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0))
        proxied_inner = await make_async_items_config(bind_key=bind_key)
    proxied_cfg = proxy_cfg_cls(proxied_inner, broker=broker)
    try:
        async with enter_context(mode, proxied_cfg.provide_connection("ignored_pool", worker_pid=777)) as conn:
            assert broker.metrics().active_leases == 1
            assert conn.worker_pid == 777
            await settle(mode, conn.begin())
            res = await settle(mode, conn.execute("INSERT INTO items (id, name) VALUES (?, ?)", 1, "outer"))
            assert isinstance(res, SQLResult)
            with pytest.raises(RuntimeError, match="sp rollback"):
                async with enter_context(mode, conn.transaction()):
                    await settle(
                        mode, conn.execute("INSERT INTO items (id, name) VALUES (?, ?)", 2, "inner-rolled-back")
                    )
                    raise RuntimeError("sp rollback")
            async with enter_context(mode, conn.transaction()):
                await settle(mode, conn.execute("INSERT INTO items (id, name) VALUES (?, ?)", 3, "inner-committed"))
            await settle(mode, conn.commit())
            assert await settle(mode, conn.select("SELECT id, name FROM items ORDER BY id")) == [
                {"id": 1, "name": "outer"},
                {"id": 3, "name": "inner-committed"},
            ]
            with pytest.raises(NotFoundError):
                await settle(mode, conn.select_one("SELECT id, name FROM items WHERE id = ?", 999))
        assert broker.metrics().active_leases == 0
    finally:
        if proxied_cfg.provider is not None:
            await settle(mode, proxied_cfg.provider.close())
        await settle(mode, proxied_inner.close_pool())
        await settle(mode, broker.close())


def test_proxy_config_deep_merges_extension_config_and_exposes_replica_hooks() -> None:
    """Verify caller extension_config wins without mutating inputs, and replica routing hooks & slots work."""
    wrapped_ext: dict[str, dict[str, Any]] = {
        "litestar": {
            "session_table": "wrapped_sessions",
            "session_key": "wrapped_session",
            "nested": {"from_wrapped": True},
        },
        "custom": {"flag": 1},
    }
    caller_ext: dict[str, dict[str, Any]] = {
        "litestar": {
            "session_key": "caller_session",
            "pool_key": "caller_pool",
            "connection_key": "caller_connection",
            "session_table": "caller_sessions",
            "nested": {"from_caller": True},
        }
    }
    wrapped_snapshot = {"litestar": dict(wrapped_ext["litestar"]), "custom": dict(wrapped_ext["custom"])}
    caller_snapshot = {"litestar": dict(caller_ext["litestar"])}

    primary_inner = SQLiteSyncConfig(
        path=":memory:",
        bind_key="analytics",
        extension_config=wrapped_ext,
        share_pool=False,
    )
    replica_broker = SyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0))
    replica_inner = make_sync_items_config(bind_key="analytics_ro", seed_rows=[(42, "from-replica")])
    async_replica_inner = SQLiteAsyncConfig(path=":memory:", bind_key="analytics_ro_async", share_pool=False)
    async_primary_inner = SQLiteAsyncConfig(
        path=":memory:",
        bind_key="analytics_async",
        extension_config=wrapped_ext,
        share_pool=False,
    )
    try:
        replica_proxy = ProxySyncConfig(replica_inner, broker=replica_broker, is_replica=True)
        primary_proxy = ProxySyncConfig(
            primary_inner,
            broker=replica_broker,
            extension_config=caller_ext,
            replicas=[replica_proxy],
        )

        assert wrapped_ext["litestar"] == wrapped_snapshot["litestar"]
        assert wrapped_ext["custom"] == wrapped_snapshot["custom"]
        assert caller_ext["litestar"] == caller_snapshot["litestar"]

        assert primary_proxy.session_key == "caller_session"
        assert primary_proxy.pool_key == "caller_pool"
        assert primary_proxy.connection_key == "caller_connection"
        assert primary_proxy.extension_config["litestar"]["session_table"] == "caller_sessions"
        assert primary_proxy.extension_config["litestar"]["nested"] == {"from_wrapped": True, "from_caller": True}
        assert primary_proxy.extension_config["custom"] == {"flag": 1}

        assert replica_proxy.is_replica is True
        assert primary_proxy.is_replica is False
        assert primary_proxy.has_replicas is True
        assert primary_proxy.supports_read_routing is True
        assert "default" in primary_proxy.replica_groups

        routing = primary_proxy.provide_routing_session()
        assert routing is not None
        with primary_proxy.provide_replica_session() as replica_sess:
            assert isinstance(replica_sess, ProxySyncDriver)
            assert replica_sess.select_value("SELECT name FROM items WHERE id = ?", 42) == "from-replica"
        with primary_proxy.provide_replica_connection() as replica_conn:
            assert isinstance(replica_conn, ProxySyncDriver)
        assert replica_broker.metrics().active_leases == 0

        async_replica = ProxyAsyncConfig(async_replica_inner, is_replica=True)
        async_primary = ProxyAsyncConfig(async_primary_inner, extension_config=caller_ext, replicas=[async_replica])
        assert async_primary.session_key == "caller_session"
        assert async_primary.pool_key == "caller_pool"
        assert async_primary.connection_key == "caller_connection"
        assert async_replica.is_replica is True
        assert async_primary.supports_read_routing is True
        assert async_primary.provide_routing_session() is not None
    finally:
        primary_inner.close_pool()
        replica_inner.close_pool()
        replica_broker.close()


@pytest.mark.parametrize(
    ("raw_rowcount", "expected"),
    [
        pytest.param(3, 3, id="positive"),
        pytest.param(0, 0, id="zero"),
        pytest.param(-1, 0, id="negative"),
        pytest.param(True, 0, id="bool-true"),
        pytest.param(False, 0, id="bool-false"),
    ],
)
def test_proxy_drivers_resolve_rowcount_and_last_inserted_id(raw_rowcount: Any, expected: int) -> None:
    """ProxySyncDriver and ProxyAsyncDriver reject bool/negative rowcounts and return None for last_inserted_id."""
    response = BrokerRPCResponse(rowcount=raw_rowcount)

    def _sync_transport(_req: BrokerRPCRequest) -> BrokerRPCResponse:
        return response

    async def _async_transport(_req: BrokerRPCRequest) -> BrokerRPCResponse:
        return response

    sync_driver = ProxySyncDriver(_sync_transport)
    async_driver = ProxyAsyncDriver(_async_transport)
    cursor_with_id = SimpleNamespace(lastrowid=42)

    assert sync_driver.resolve_rowcount(response) == expected
    assert async_driver.resolve_rowcount(response) == expected
    assert sync_driver.resolve_last_inserted_id(cursor_with_id) is None
    assert async_driver.resolve_last_inserted_id(cursor_with_id) is None


def test_proxy_sync_config_real_lease_broker_release_and_quarantine() -> None:
    """Verify a real named LeaseBroker behind ProxySyncConfig releases healthy leases and quarantines failed ones."""
    fail_rollback = False

    class _FlakyRollbackConfig(SQLiteSyncConfig):
        @contextmanager
        def provide_session(self, *args: Any, **kwargs: Any) -> Generator[SQLiteSyncDriver]:
            with super().provide_session(*args, **kwargs) as driver:
                yield ToggleRollbackSyncDriver(
                    driver.connection,
                    statement_config=driver.statement_config,
                    fail_rollback=lambda: fail_rollback,
                    error=RuntimeError("dirty rollback on named broker"),
                )

    shm_name = unique_shm_name("sqlspec")
    native_broker = LeaseBroker.create_named(shm_name, 2, 0)
    transport = SyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0, shm_name=shm_name), native=native_broker)
    inner_cfg = _FlakyRollbackConfig(path=":memory:", bind_key="named_pool", share_pool=False)
    proxy_cfg = ProxySyncConfig(inner_cfg, broker=transport)
    try:
        with proxy_cfg.provide_session() as driver:
            assert transport.metrics().active_leases == 1
            assert driver.select_value("SELECT 7") == 7
        assert transport.metrics().active_leases == 0
        assert transport.metrics().total_acquired == 1
        assert transport.metrics().total_released == 1
        assert transport.quarantined_count() == 0

        fail_rollback = True
        with pytest.raises(LeaseQuarantinedError) as exc_info, proxy_cfg.provide_session() as bad_driver:
            bad_driver.begin()
        assert transport.quarantined_count() == 1
        assert transport.metrics().total_quarantined == 1
        assert transport.metrics().total_released == 1
        transport.dispose_quarantined(exc_info.value.slot_index, exc_info.value.generation)
        assert transport.quarantined_count() == 0
    finally:
        if proxy_cfg.provider is not None:
            proxy_cfg.provider.close()
        inner_cfg.close_pool()
        transport.close()
        native_broker.unlink()


async def test_proxy_configs_reject_duck_typed_brokers_without_quarantine_and_accept_protocol_sources(
    mode: Literal["sync", "async"],
) -> None:
    """Verify ProxySyncConfig and ProxyAsyncConfig reject non-conforming brokers with TypeError."""
    inner: Any = (
        SQLiteSyncConfig(path=":memory:", share_pool=False)
        if mode == "sync"
        else SQLiteAsyncConfig(path=":memory:", share_pool=False)
    )
    proxy_cfg_cls: Any = ProxySyncConfig if mode == "sync" else ProxyAsyncConfig
    bad_broker: Any = NoQuarantineBroker()
    pattern = r"SyncBrokerLeaseSource.*AsyncBrokerLeaseSource"
    try:
        with pytest.raises(TypeError, match=pattern):
            proxy_cfg_cls(inner, broker=bad_broker)
        with pytest.raises(TypeError, match=pattern):
            proxy_cfg_cls(inner, broker=cast("Any", object()))

        source: Any = RecordingBroker() if mode == "sync" else AsyncRecordingBroker()
        expected_protocol = SyncBrokerLeaseSource if mode == "sync" else AsyncBrokerLeaseSource
        assert isinstance(source, expected_protocol)

        proxy = proxy_cfg_cls(inner, broker=source)
        try:
            async with enter_context(mode, proxy.provide_session()) as driver:
                expected_val = 11 if mode == "sync" else 13
                assert await settle(mode, driver.select_value(f"SELECT {expected_val}")) == expected_val
            assert len(cast("Any", source).acquire_calls) == 1
        finally:
            if proxy.provider is not None:
                await settle(mode, proxy.provider.close())
    finally:
        await settle(mode, inner.close_pool())


@pytest.mark.parametrize(
    ("dialect_name", "style"),
    [
        ("postgres", ParameterStyle.NUMERIC),
        ("oracle", ParameterStyle.NAMED_COLON),
        ("sqlite", ParameterStyle.QMARK),
    ],
)
def test_proxy_drivers_subclass_sqlspec_bases_and_preserve_statement_config(
    dialect_name: str,
    style: ParameterStyle,
) -> None:
    """Verify ProxySyncDriver/ProxyAsyncDriver inherit adapter bases, preserve statement_config, and stay reflect-free."""
    stmt_cfg = StatementConfig(
        dialect=dialect_name,
        parameter_config=ParameterStyleConfig(default_parameter_style=style, supported_parameter_styles={style}),
    )

    class WrappedCfg:
        dialect = dialect_name
        bind_key = "primary"
        statement_config = stmt_cfg
        driver_features: dict[str, Any] = {}

        def provide_session(self) -> Any:
            return self

    proxy_sync_cfg = ProxySyncConfig(WrappedCfg())
    proxy_async_cfg = ProxyAsyncConfig(WrappedCfg())
    sync_driver = ProxySyncDriver(SQLSpecSyncProvider(proxy_sync_cfg), statement_config=proxy_sync_cfg.statement_config)
    async_driver = ProxyAsyncDriver(
        SQLSpecAsyncProvider(proxy_async_cfg), statement_config=proxy_async_cfg.statement_config
    )
    assert isinstance(sync_driver, SyncDriverAdapterBase)
    assert isinstance(async_driver, AsyncDriverAdapterBase)
    assert sync_driver.statement_config is stmt_cfg
    assert async_driver.statement_config is stmt_cfg
    assert sync_driver.dialect == dialect_name
    assert async_driver.dialect == dialect_name

    assert BrokerRPCRequest.__struct_config__.gc is True
    assert BrokerRPCResponse.__struct_config__.gc is True
    assert sync_driver.data_dictionary is None
    assert async_driver.data_dictionary is None
    assert sync_driver.provider is not None
    assert sync_driver.provider.resolve_upstream_optional("primary") is not None


@pytest.mark.parametrize("count_with_window", [False, True])
async def test_proxy_drivers_compile_sql_filters_stacks_and_common_driver_params(
    mode: Literal["sync", "async"],
    count_with_window: bool,
) -> None:
    """Verify proxy drivers compile SQL/filters/styles, dispatch stacks/totals, bind single strings, and unwrap configs."""
    pg_cfg = StatementConfig(
        dialect="postgres",
        parameter_config=ParameterStyleConfig(
            default_parameter_style=ParameterStyle.NUMERIC,
            supported_parameter_styles={ParameterStyle.NUMERIC},
        ),
    )
    pg_upstream_cfg: Any = (
        SQLiteSyncConfig(path=":memory:", share_pool=False)
        if mode == "sync"
        else SQLiteAsyncConfig(path=":memory:", share_pool=False)
    )
    provider_cls: Any = SQLSpecSyncProvider if mode == "sync" else SQLSpecAsyncProvider
    driver_cls: Any = ProxySyncDriver if mode == "sync" else ProxyAsyncDriver
    proxy_cfg_cls: Any = ProxySyncConfig if mode == "sync" else ProxyAsyncConfig
    pg_provider = provider_cls(pg_upstream_cfg)
    pg_proxy = driver_cls(pg_provider, statement_config=pg_cfg)
    try:
        compiled_sql, compiled_params, _ = pg_proxy.compile_with_broker(
            pg_proxy,
            pg_proxy.broker,
            "postgres",
            SQL("SELECT id FROM items WHERE id = :id", id=42),
        )
        assert compiled_sql.strip() == "SELECT id FROM items WHERE id = $1"
        assert compiled_params == [42]
    finally:
        await settle(mode, pg_proxy.close())
        await settle(mode, pg_provider.close())
        await settle(mode, pg_upstream_cfg.close_pool())

    sqlite_cfg = StatementConfig(
        dialect="sqlite",
        parameter_config=ParameterStyleConfig(
            default_parameter_style=ParameterStyle.QMARK,
            supported_parameter_styles={ParameterStyle.QMARK},
        ),
    )
    upstream_cfg: Any = (
        SQLiteSyncConfig(path=":memory:", share_pool=False, statement_config=sqlite_cfg)
        if mode == "sync"
        else SQLiteAsyncConfig(path=":memory:", share_pool=False, statement_config=sqlite_cfg)
    )
    provider = provider_cls(upstream_cfg)
    try:
        proxy = driver_cls(provider, statement_config=sqlite_cfg)
        try:
            await settle(mode, proxy.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)"))
            await settle(mode, proxy.execute("INSERT INTO items VALUES (?, ?)", 1, "a"))
            await settle(mode, proxy.execute("INSERT INTO items VALUES (?, ?)", 2, "b"))
            await settle(mode, proxy.execute("INSERT INTO items VALUES (?, ?)", 3, "c"))

            qb_sql, qb_params, _ = proxy.compile_with_broker(
                proxy,
                proxy.broker,
                "sqlite",
                sql.select("id", "name").from_("items").where_eq("id", 2),
                (LimitOffsetFilter(limit=2, offset=1),),
            )
            assert "WHERE" in qb_sql.upper()
            assert "LIMIT" in qb_sql.upper()
            assert qb_params == [2, 2, 1]

            assert await settle(mode, proxy.select_value("SELECT ?", "hello")) == "hello"
            assert await settle(mode, proxy.select_value_or_none("SELECT name FROM items WHERE id = ?", 2)) == "b"
            assert await settle(mode, proxy.select_value_or_none("SELECT name FROM items WHERE id = ?", 999)) is None

            rows, total = await settle(
                mode,
                proxy.select_with_total(
                    "SELECT id, name FROM items ORDER BY id",
                    LimitOffsetFilter(limit=2, offset=1),
                    count_with_window=count_with_window,
                ),
            )
            assert total == 3
            assert [row["id"] for row in rows] == [2, 3]

            ok_stack = (
                StatementStack()
                .push_execute("INSERT INTO items VALUES (?, ?)", 4, "d")
                .push_execute("INSERT INTO items VALUES (?, ?)", 5, "e")
            )
            ok_results = await settle(mode, proxy.execute_stack(ok_stack))
            assert len(ok_results) == 2
            assert ok_results[0].result is not None
            assert ok_results[0].result.operation_type == "INSERT"
            assert await settle(mode, proxy.select_value("SELECT COUNT(*) FROM items")) == 5

            fail_stack = (
                StatementStack()
                .push_execute("INSERT INTO items VALUES (?, ?)", 6, "f")
                .push_execute("INSERT INTO items VALUES (?, ?)", 1, "dup")
            )
            with pytest.raises(StackExecutionError):
                await settle(mode, proxy.execute_stack(fail_stack))
            assert await settle(mode, proxy.select_value("SELECT COUNT(*) FROM items")) == 5

            cont_stack = (
                StatementStack()
                .push_execute("INSERT INTO items VALUES (?, ?)", 1, "dup")
                .push_execute("INSERT INTO items VALUES (?, ?)", 7, "g")
            )
            cont_results = await settle(mode, proxy.execute_stack(cont_stack, continue_on_error=True))
            assert len(cont_results) == 2
            assert isinstance(cont_results[0].error, StackExecutionError)
            assert cont_results[1].error is None
            assert await settle(mode, proxy.select_value("SELECT COUNT(*) FROM items")) == 6
        finally:
            await settle(mode, proxy.close())

        proxy_cfg = proxy_cfg_cls(upstream_cfg, provider=provider)
        async with enter_context(mode, proxy_cfg.provide_proxied_session()) as sess:
            assert isinstance(sess, driver_cls)
            val = 11 if mode == "sync" else 12
            assert await settle(mode, sess.select_value("SELECT ?", val)) == val
    finally:
        await settle(mode, provider.close())
        await settle(mode, upstream_cfg.close_pool())


@pytest.mark.parametrize("return_format", ["table", "batch", "batches", "reader"])
async def test_proxy_drivers_streams_arrow_formats_stacks_nested_tx_and_rpc_type_error(
    mode: Literal["sync", "async"],
    return_format: Literal["table", "batch", "batches", "reader"],
) -> None:
    """Verify streams, Arrow formats/native_only, named/mapping params, nested tx, worker quarantine, and _send_rpc."""
    sqlite_cfg = StatementConfig(
        dialect="sqlite",
        parameter_config=ParameterStyleConfig(
            default_parameter_style=ParameterStyle.QMARK,
            supported_parameter_styles={ParameterStyle.QMARK, ParameterStyle.NAMED_COLON},
        ),
    )
    upstream_cfg: Any = (
        SQLiteSyncConfig(path=":memory:", share_pool=False, statement_config=sqlite_cfg)
        if mode == "sync"
        else SQLiteAsyncConfig(path=":memory:", share_pool=False, statement_config=sqlite_cfg)
    )
    provider_cls: Any = SQLSpecSyncProvider if mode == "sync" else SQLSpecAsyncProvider
    driver_cls: Any = ProxySyncDriver if mode == "sync" else ProxyAsyncDriver
    stream_cls: type[Any] = SyncRowStream if mode == "sync" else AsyncRowStream
    provider = provider_cls(upstream_cfg, arrow_threshold_rows=1)
    proxy = driver_cls(provider, statement_config=sqlite_cfg)
    try:
        await settle(mode, proxy.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)"))
        await settle(mode, proxy.execute("INSERT INTO items VALUES (:id, :name)", {"id": 1, "name": "named-1"}))
        assert await settle(mode, proxy.select_value("SELECT name FROM items WHERE id = :id", {"id": 1})) == "named-1"

        await settle(mode, proxy.begin())
        assert proxy._connection_in_transaction() is True
        async with enter_context(mode, proxy.transaction()):
            await settle(mode, proxy.execute("INSERT INTO items VALUES (?, ?)", 2, "nested-2"))
        assert proxy._connection_in_transaction() is True
        await settle(mode, proxy.commit())
        assert proxy._connection_in_transaction() is False
        assert await settle(mode, proxy.select_value("SELECT COUNT(*) FROM items")) == 2

        stack = (
            StatementStack()
            .push_execute_many("INSERT INTO items VALUES (?, ?)", [(3, "many-3"), (4, "many-4")])
            .push_execute_script("INSERT INTO items VALUES (5, 'script-5'); INSERT INTO items VALUES (6, 'script-6');")
            .push_execute_arrow("SELECT id, name FROM items ORDER BY id")
        )
        stack_results = await settle(mode, proxy.execute_stack(stack))
        assert len(stack_results) == 3
        assert isinstance(stack_results[2].result, ArrowResult)
        assert stack_results[2].result.num_rows == 6

        with pytest.raises(TypeError):
            await settle(mode, proxy.execute_stack(cast("Any", "not-a-stack")))
        with pytest.raises(ValueError):
            await settle(mode, proxy.execute_stack(StatementStack()))

        with pytest.raises(ValueError, match="execute_many payload cannot be empty"):
            StatementStack().push_execute_many("INSERT INTO items VALUES (?, ?)", [])
        empty_args_op = type(
            "BadOp", (), {"method": "execute_many", "statement": "SELECT 1", "arguments": (), "keyword_arguments": {}}
        )()
        stack_op_method = (
            proxy._execute_stack_operation_sync if mode == "sync" else proxy._execute_stack_operation_async
        )
        with pytest.raises(ValueError, match="parameter sets"):
            await settle(mode, stack_op_method(empty_args_op))

        direct_stream = proxy.dispatch_select_stream(SQL("SELECT id, name FROM items ORDER BY id"), chunk_size=2)
        assert isinstance(direct_stream, stream_cls)
        async with enter_context(mode, direct_stream) as open_direct_stream:
            direct_ids = (
                [row["id"] for row in open_direct_stream]
                if mode == "sync"
                else [row["id"] async for row in open_direct_stream]
            )
            assert direct_ids == [1, 2, 3, 4, 5, 6]
        async with enter_context(
            mode,
            proxy.select_stream(SQL("SELECT id, name FROM items ORDER BY id"), chunk_size=2, native_only=True),
        ) as native_stream:
            native_ids = (
                [row["id"] for row in native_stream] if mode == "sync" else [row["id"] async for row in native_stream]
            )
            assert native_ids == [1, 2, 3, 4, 5, 6]
        async with enter_context(
            mode,
            proxy.select_stream(SQL("SELECT id, name FROM items ORDER BY id"), chunk_size=2, native_only=False),
        ) as open_stream:
            streamed_rows = list(open_stream) if mode == "sync" else [row async for row in open_stream]
        assert [row["id"] for row in streamed_rows] == [1, 2, 3, 4, 5, 6]

        arrow_res = await settle(
            mode,
            proxy.select_to_arrow(
                "SELECT id, name FROM items ORDER BY id",
                native_only=True,
                return_format=return_format,
            ),
        )
        assert isinstance(arrow_res, ArrowResult)
        assert arrow_res.rows_affected == 6
        arrow_payload = arrow_res.get_data()
        if return_format == "table":
            assert isinstance(arrow_payload, pa.Table)
            assert arrow_payload.num_rows == 6
        elif return_format == "batch":
            assert isinstance(arrow_payload, pa.RecordBatch)
            assert arrow_payload.num_rows == 6
        elif return_format == "batches":
            assert isinstance(arrow_payload, list)
            assert sum(batch.num_rows for batch in arrow_payload) == 6
        else:
            assert isinstance(arrow_payload, pa.RecordBatchReader)
            assert arrow_payload.read_all().num_rows == 6

        with pytest.raises(ValueError, match="Unsupported Arrow return_format"):
            await settle(
                mode,
                proxy.select_to_arrow("SELECT id FROM items ORDER BY id", return_format=cast("Any", "invalid")),
            )
    finally:
        await settle(mode, proxy.close())
        await settle(mode, provider.close())
        await settle(mode, upstream_cfg.close_pool())

    def _non_shm_resp(req: BrokerRPCRequest) -> BrokerRPCResponse:
        return BrokerRPCResponse(
            request_id=req.request_id,
            ok=True,
            slot_idx=req.slot_idx,
            generation=max(1, req.generation),
            rows=[[1]] if req.op == "select_to_arrow" else [],
            columns=["id"] if req.op == "select_to_arrow" else [],
            is_arrow_shm=False,
        )

    async def _async_non_shm_resp(req: BrokerRPCRequest) -> BrokerRPCResponse:
        return _non_shm_resp(req)

    non_shm_proxy = driver_cls(
        _non_shm_resp if mode == "sync" else _async_non_shm_resp,
        statement_config=sqlite_cfg,
    )
    try:
        with pytest.raises(SQLSpecImproperConfigurationError, match="native SHM Arrow"):
            await settle(mode, non_shm_proxy.select_to_arrow("SELECT id FROM items ORDER BY id", native_only=True))
    finally:
        await settle(mode, non_shm_proxy.close())

    call_count = 0

    def _bad_rpc_transport(_req: BrokerRPCRequest) -> int:
        nonlocal call_count
        call_count += 1
        return 42

    async def _async_bad_rpc_transport(_req: BrokerRPCRequest) -> int:
        nonlocal call_count
        call_count += 1
        return 42

    bad_proxy = driver_cls(cast("Any", _bad_rpc_transport if mode == "sync" else _async_bad_rpc_transport))
    try:
        with pytest.raises(TypeError, match="Unexpected RPC transport response type"):
            await settle(mode, bad_proxy.acquire_lease())
        assert call_count == 1
    finally:
        await settle(mode, bad_proxy.close())

    def _release_err_resp(req: BrokerRPCRequest) -> BrokerRPCResponse:
        return BrokerRPCResponse(
            request_id=req.request_id,
            ok=req.op != "release",
            slot_idx=1,
            generation=1,
            error_type="RuntimeError" if req.op == "release" else "",
            error_message="release boom" if req.op == "release" else "",
        )

    async def _async_release_err_resp(req: BrokerRPCRequest) -> BrokerRPCResponse:
        return _release_err_resp(req)

    worker_broker: Any = RecordingBroker() if mode == "sync" else AsyncRecordingBroker()
    err_driver = driver_cls(
        _release_err_resp if mode == "sync" else _async_release_err_resp,
        broker=worker_broker,
    )
    try:
        await settle(mode, err_driver.acquire_lease())
        with pytest.raises(LeaseQuarantinedError):
            await settle(mode, err_driver.release_lease())
        assert len(worker_broker.quarantined) == 1
    finally:
        await settle(mode, err_driver.close())


async def test_proxy_async_driver_contended_sync_shm_broker_does_not_block_event_loop() -> None:
    """Verify ProxyAsyncDriver offloads contended SyncBrokerTransport and SyncBrokerLeaseSource without blocking."""
    transport = SyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0, acquire_timeout_ms=2000))
    async_upstream_cfg = SQLiteAsyncConfig(path=":memory:", share_pool=False)
    async_provider = SQLSpecAsyncProvider(async_upstream_cfg)
    proxy_async = ProxyAsyncDriver(async_provider, broker=transport, pool_name="shared")
    held_lease: Any = None
    try:
        transport.register_partition("shared", pool_size=1, max_overflow=0)
        held_lease = transport.acquire(worker_id=os.getpid(), bind_key="shared", timeout_ms=500)
        select_task = asyncio.create_task(proxy_async.select_value("SELECT 42"))
        ticks = 0
        while not select_task.done() and (transport.metrics().waiting_threads < 1 or ticks < 3):
            ticks += 1
            await asyncio.sleep(0)
        assert ticks >= 3
        assert transport.metrics().waiting_threads == 1
        held_lease.release()
        held_lease = None
        assert await select_task == 42
        assert transport.metrics().active_leases == 0
        assert async_provider.active_leases == 0
    finally:
        if held_lease is not None:
            held_lease.release()
        await proxy_async.close()
        await async_provider.close()
        await async_upstream_cfg.close_pool()
        transport.close()

    started = threading.Event()
    release_gate = threading.Event()

    blocking_double = BlockingSyncLeaseSource(started=started, release_gate=release_gate)
    assert isinstance(blocking_double, SyncBrokerLeaseSource)
    double_upstream_cfg = SQLiteAsyncConfig(path=":memory:", share_pool=False)
    double_provider = SQLSpecAsyncProvider(double_upstream_cfg)
    double_proxy = ProxyAsyncDriver(double_provider, broker=blocking_double, pool_name="shared")
    try:
        double_task = asyncio.create_task(double_proxy.select_value("SELECT 7"))
        loop_ticks = 0
        while not double_task.done() and (not started.is_set() or loop_ticks < 3):
            loop_ticks += 1
            await asyncio.sleep(0)
        assert started.is_set()
        assert loop_ticks >= 3
        release_gate.set()
        assert await double_task == 7
    finally:
        release_gate.set()
        await double_proxy.close()
        await double_provider.close()
        await double_upstream_cfg.close_pool()


@pytest.mark.parametrize("replica_owner", ["local", "wrapped", "none"])
async def test_proxy_config_replica_properties_and_routing_local_vs_wrapped(
    mode: Literal["sync", "async"],
    replica_owner: Literal["local", "wrapped", "none"],
) -> None:
    """Proxy configs forward replica properties and session/connection routing for local and wrapped replicas."""
    if mode == "sync":
        replica_inner: Any = make_sync_items_config(bind_key="ro_sync", seed_rows=[(7, "replica-sync")])
        primary_inner: Any = SQLiteSyncConfig(
            path=":memory:",
            bind_key="rw_sync",
            share_pool=False,
            replicas=[replica_inner] if replica_owner == "wrapped" else None,
        )
        local_replicas: Any = [ProxySyncConfig(replica_inner, is_replica=True)] if replica_owner == "local" else None
        proxy: Any = ProxySyncConfig(primary_inner, replicas=local_replicas)
    else:
        replica_inner = await make_async_items_config(bind_key="ro_async", seed_rows=[(7, "replica-async")])
        primary_inner = SQLiteAsyncConfig(
            path=":memory:",
            bind_key="rw_async",
            share_pool=False,
            replicas=[replica_inner] if replica_owner == "wrapped" else None,
        )
        local_replicas = [ProxyAsyncConfig(replica_inner, is_replica=True)] if replica_owner == "local" else None
        proxy = ProxyAsyncConfig(primary_inner, replicas=local_replicas)

    try:
        expect_replicas = replica_owner != "none"
        assert proxy.has_replicas is expect_replicas
        assert proxy.supports_read_routing is (True if expect_replicas else primary_inner.supports_read_routing)
        if expect_replicas:
            assert "default" in proxy.replica_groups
            async with enter_context(mode, proxy.provide_replica_session()) as replica_session:
                expected_name = "replica-sync" if mode == "sync" else "replica-async"
                assert (
                    await settle(mode, replica_session.select_value("SELECT name FROM items WHERE id = ?", 7))
                    == expected_name
                )
            async with enter_context(mode, proxy.provide_replica_connection()) as replica_conn:
                assert replica_conn is not None
            assert proxy.provide_routing_session() is not None
        else:
            assert not proxy.replica_groups
    finally:
        await settle(mode, primary_inner.close_pool())
        await settle(mode, replica_inner.close_pool())


@pytest.mark.parametrize("spill", [False, True])
async def test_proxy_projections_and_cached_statements(mode: Literal["sync", "async"], spill: bool) -> None:
    """Exercise typed and encoded reads through a leased SQLite provider."""

    class Record(msgspec.Struct, kw_only=True):
        name: str
        id: int

    seed = [(1, "alpha"), (2, "beta")]
    cfg: SQLiteSyncConfig | SQLiteAsyncConfig
    provider: SQLSpecSyncProvider | SQLSpecAsyncProvider
    if mode == "sync":
        cfg = make_sync_items_config(seed_rows=seed)
        provider = SQLSpecSyncProvider(cfg, arrow_threshold_rows=1 if spill else 10)
    else:
        cfg = await make_async_items_config(seed_rows=seed)
        provider = SQLSpecAsyncProvider(cfg, arrow_threshold_rows=1 if spill else 10)
    operations: list[str] = []

    def transport(request: BrokerRPCRequest) -> Any:
        if request.op != "arrow_release":
            operations.append(request.op)
        return provider.handle_request(request)

    proxy = (ProxySyncDriver if mode == "sync" else ProxyAsyncDriver)(
        transport, statement_config=cfg.statement_config, driver_features=cfg.driver_features
    )
    sql = "SELECT id, name FROM items WHERE id >= ? ORDER BY id"
    try:
        async with enter_context(mode, cast("Any", proxy)) as driver:
            first = await settle(mode, driver.execute(sql, 1))
            assert first.raw_data == (seed, ["id", "name"])
            operations.clear()
            second = await settle(mode, driver.execute(sql, 2))
            assert second.raw_data == ([(2, "beta")], ["id", "name"])
            assert operations == ["execute"]
            assert driver.last_response.is_arrow_shm is spill
            if not spill:
                assert driver.last_response.rows == [[2, "beta"]]
            assert await settle(mode, driver.select(sql, 1, schema_type=Record)) == [
                Record(id=1, name="alpha"),
                Record(id=2, name="beta"),
            ]
            assert await settle(mode, driver.select_one(sql, 2, schema_type=Record)) == Record(id=2, name="beta")
            assert await settle(mode, driver.select_one_or_none(sql, 3, schema_type=Record)) is None
            with pytest.raises(NotFoundError):
                await settle(mode, driver.select_one(sql, 3, schema_type=Record))
            for select in (driver.select_one, driver.select_one_or_none):
                with pytest.raises(MultipleResultsFoundError):
                    await settle(mode, select(sql, 1, schema_type=Record))
            duplicate = await settle(mode, driver.execute("SELECT 1 AS value, 2 AS value"))
            assert duplicate.raw_data == ([(1, 2)], ["value", "value"])
            for fmt, cls, decode in (
                ("json_bytes", RawJsonResponse, msgspec.json.decode),
                ("msgpack_bytes", RawMsgPackResponse, msgspec.msgpack.decode),
            ):
                wire = await settle(
                    mode, driver.execute("SELECT :status AS code", status=42, return_format=fmt, response_status=201)
                )
                assert isinstance(wire, cls)
                assert wire.status == 201
                assert driver.last_response.is_arrow_shm is spill
                assert decode(wire) == [{"code": 42}]
                assert not provider.active_arrow_buffers
            assert await settle(mode, driver.select("SELECT :status AS code", status=42)) == [{"code": 42}]
            scalar = await settle(mode, driver.select_raw_json_value("""SELECT '{"x": 42}'""", response_status=202))
            assert scalar.status == 202
            assert bytes(scalar) == b'{"x": 42}'
            with pytest.raises(NotFoundError):
                await settle(mode, driver.select_raw_json_value("SELECT id FROM items WHERE false"))
            assert bytes(await settle(mode, driver.select_raw_json_value("SELECT NULL"))) == b"null"
            raw = await settle(mode, driver.execute("""SELECT json('{"x": 42}') AS json_doc""", json_decode_mode="raw"))
            assert isinstance(raw.get_data()[0]["json_doc"], msgspec.Raw)
            assert not provider.active_arrow_buffers
            update = "UPDATE items SET name = ? WHERE id = ?"
            await settle(mode, driver.begin())
            for name in ("one", "two"):
                operations.clear()
                changed = await settle(mode, driver.execute(update, name, 2))
                assert changed.rows_affected == 1
                assert operations == ["execute"]
            assert await settle(mode, driver.select_one(sql, 2, schema_type=Record)) == Record(id=2, name="two")
            await settle(mode, driver.rollback())
            assert await settle(mode, driver.select_one(sql, 2, schema_type=Record)) == Record(id=2, name="beta")
    finally:
        await settle(mode, provider.close())
        await settle(mode, cfg.close_pool())


def test_proxy_mapping_frames_and_malformed_metadata() -> None:
    """Support external mapping rows and reject malformed frames before interpreting their metadata."""
    reply = BrokerRPCResponse(columns=["name", "id"], rows=[{"id": 7, "name": "seven"}], rowcount=1)

    def transport(request: BrokerRPCRequest) -> BrokerRPCResponse:
        if request.op in ("select", "execute"):
            return reply
        return BrokerRPCResponse(slot_idx=1, generation=1)

    with ProxySyncDriver(transport) as proxy:
        assert proxy.select_one("SELECT id, name FROM items", schema_type=ItemRow) == ItemRow(7, "seven")
        reply = BrokerRPCResponse(columns=["id", "name"], rows=[[7]])
        with pytest.raises(DataError, match="row shape"):
            proxy.select("SELECT id, name FROM items")
        reply = BrokerRPCResponse(is_arrow_shm=True, arrow_shm_name="/invalid/segment")
        with pytest.raises(DataError, match="segment metadata"):
            proxy.execute("SELECT id FROM items", return_format="json_bytes")


async def test_proxy_cached_reads_keep_custom_result_hooks(mode: Literal["sync", "async"]) -> None:
    """Repeated projections must use result data supplied by a driver subclass."""

    class CustomSync(ProxySyncDriver):
        def build_statement_result(self, statement: SQL, execution_result: Any) -> SQLResult:
            return SQLResult(data=[{"id": 7, "name": "custom"}])

    class CustomAsync(ProxyAsyncDriver):
        def build_statement_result(self, statement: SQL, execution_result: Any) -> SQLResult:
            return SQLResult(data=[{"id": 7, "name": "custom"}])

    cfg: SQLiteSyncConfig | SQLiteAsyncConfig
    provider: SQLSpecSyncProvider | SQLSpecAsyncProvider
    proxy: ProxySyncDriver | ProxyAsyncDriver
    if mode == "sync":
        cfg = make_sync_items_config()
        provider = SQLSpecSyncProvider(cfg)
        proxy = CustomSync(provider)
    else:
        cfg = await make_async_items_config()
        provider = SQLSpecAsyncProvider(cfg)
        proxy = CustomAsync(provider)
    try:
        async with enter_context(mode, cast("Any", proxy)) as driver:
            sql = "SELECT id, name FROM items WHERE id = ?"
            for key in (1, 2):
                wire = await settle(mode, driver.execute(sql, key, return_format="json_bytes"))
                assert msgspec.json.decode(wire) == [{"id": 7, "name": "custom"}]
                assert await settle(mode, driver.select_one(sql, key, schema_type=ItemRow)) == ItemRow(7, "custom")
    finally:
        await settle(mode, provider.close())
        await settle(mode, cfg.close_pool())


@pytest.mark.parametrize("spill", [False, True])
async def test_proxy_json_positions_across_messagepack_frames(mode: Literal["sync", "async"], spill: bool) -> None:
    """Declared JSON and JSON-looking TEXT keep distinct types through inline and Arrow responses."""
    cfg: SQLiteSyncConfig | SQLiteAsyncConfig
    provider: SQLSpecSyncProvider | SQLSpecAsyncProvider
    proxy: ProxySyncDriver | ProxyAsyncDriver
    if mode == "sync":
        cfg = make_sync_items_config()
        provider = SQLSpecSyncProvider(cfg, arrow_threshold_rows=1 if spill else 10)
        proxy = ProxySyncDriver(
            provider.handle_raw_frame, statement_config=cfg.statement_config, driver_features=cfg.driver_features
        )
    else:
        cfg = await make_async_items_config()
        provider = SQLSpecAsyncProvider(cfg, arrow_threshold_rows=1 if spill else 10)
        proxy = ProxyAsyncDriver(
            provider.handle_raw_frame, statement_config=cfg.statement_config, driver_features=cfg.driver_features
        )
    sql = "SELECT payload, json_name FROM docs ORDER BY id"
    try:
        async with enter_context(mode, cast("Any", proxy)) as driver:
            await settle(mode, driver.execute("CREATE TABLE docs (id INTEGER, payload JSON, json_name TEXT)"))
            await settle(mode, driver.execute("INSERT INTO docs VALUES (1, NULL, '[2]'), (2, '[1]', '[2]')"))
            raw = await settle(mode, driver.execute(sql, json_decode_mode="raw"))
            assert driver.last_response.is_arrow_shm is spill
            assert raw.raw_data == ([(None, "[2]"), (msgspec.Raw(b"[1]"), "[2]")], ["payload", "json_name"])
            assert driver.last_response.json_positions == [2]
            assert not provider.active_arrow_buffers
            plain = await settle(mode, driver.execute("SELECT json_name FROM docs LIMIT 1", json_decode_mode="raw"))
            assert plain.raw_data == ([("[2]",)], ["json_name"])
            assert driver.last_response.json_positions == []
            empty = await settle(mode, driver.execute("SELECT payload FROM docs WHERE 0", json_decode_mode="raw"))
            assert empty.raw_data == ([], ["payload"])
            for fmt, decode in (("json_bytes", msgspec.json.decode), ("msgpack_bytes", msgspec.msgpack.decode)):
                wire = await settle(mode, driver.execute(sql, return_format=fmt))
                assert driver.last_response.is_arrow_shm is spill
                assert decode(wire) == [{"payload": None, "json_name": "[2]"}, {"payload": [1], "json_name": "[2]"}]
                assert not provider.active_arrow_buffers
                assert (
                    decode(await settle(mode, driver.execute("SELECT payload FROM docs WHERE 0", return_format=fmt)))
                    == []
                )
    finally:
        await settle(mode, provider.close())
        await settle(mode, cfg.close_pool())


def test_proxy_struct_construction_trusts_driver_values() -> None:
    """The vectorcall path binds fields without coercing or validating SQL column types."""
    cfg = make_sync_items_config()
    provider = SQLSpecSyncProvider(cfg)
    try:
        with ProxySyncDriver(provider) as proxy:
            record = proxy.select_one("SELECT '7' AS id, 'seven' AS name", schema_type=ItemRow)
            assert msgspec.structs.astuple(record) == ("7", "seven")
    finally:
        provider.close()
        cfg.close_pool()


async def test_provider_execute_empty_returning_and_execute_many_parity(mode: Literal["sync", "async"]) -> None:
    """Verify sync and async providers preserve empty SELECT columns, RETURNING rows, and zero execute_many counts."""
    cfg: SQLiteSyncConfig | SQLiteAsyncConfig
    provider: SQLSpecSyncProvider | SQLSpecAsyncProvider
    if mode == "sync":
        cfg = make_sync_items_config()
        provider = SQLSpecSyncProvider(cfg)
    else:
        cfg = await make_async_items_config()
        provider = SQLSpecAsyncProvider(cfg)
    try:
        acq = await settle(mode, provider.handle_request(BrokerRPCRequest(request_id=1, op="acquire")))
        slot, gen = acq.slot_idx, acq.generation
        await settle(
            mode,
            provider.handle_request(
                BrokerRPCRequest(
                    request_id=2,
                    op="execute",
                    slot_idx=slot,
                    generation=gen,
                    sql="CREATE TABLE items_ext (id INTEGER PRIMARY KEY, name TEXT NOT NULL, age INTEGER CHECK (age >= 0))",
                )
            ),
        )
        empty_sel = await settle(
            mode,
            provider.handle_request(
                BrokerRPCRequest(
                    request_id=3,
                    op="execute",
                    slot_idx=slot,
                    generation=gen,
                    sql="SELECT id, name FROM items_ext WHERE 0",
                )
            ),
        )
        assert (empty_sel.rows, empty_sel.columns, empty_sel.rowcount) == ([], ["id", "name"], 0)
        inserted = await settle(
            mode,
            provider.handle_request(
                BrokerRPCRequest(
                    request_id=4,
                    op="execute",
                    slot_idx=slot,
                    generation=gen,
                    sql="INSERT INTO items_ext (id, name, age) VALUES (1, 'alpha', 10) RETURNING id, name",
                )
            ),
        )
        assert (inserted.rows, inserted.columns, inserted.rowcount) == ([[1, "alpha"]], ["id", "name"], 1)
        empty_ret = await settle(
            mode,
            provider.handle_request(
                BrokerRPCRequest(
                    request_id=5,
                    op="execute",
                    slot_idx=slot,
                    generation=gen,
                    sql="UPDATE items_ext SET name = 'beta' WHERE id = 999 RETURNING id, name",
                )
            ),
        )
        assert (empty_ret.rows, empty_ret.columns, empty_ret.rowcount) == ([], ["id", "name"], 0)
        zero_many = await settle(
            mode,
            provider.handle_request(
                BrokerRPCRequest(
                    request_id=6,
                    op="execute_many",
                    slot_idx=slot,
                    generation=gen,
                    sql="UPDATE items_ext SET name = ? WHERE id = ?",
                    many_params=[["x", 999], ["y", 998]],
                )
            ),
        )
        assert zero_many.rowcount == 0
        empty_many = await settle(
            mode,
            provider.handle_request(
                BrokerRPCRequest(
                    request_id=7,
                    op="execute_many",
                    slot_idx=slot,
                    generation=gen,
                    sql="UPDATE items_ext SET name = ? WHERE id = ?",
                    many_params=[],
                )
            ),
        )
        assert empty_many.rowcount == 0

        empty_select_res = SQLResult(data=[], column_names=["id", "name"], rows_affected=-1)
        assert provider._extract_sql_result(empty_select_res) == ([], ["id", "name"], 0)
        dml_res = SQLResult(data=[], rows_affected=3, operation_type="UPDATE")
        assert provider._extract_sql_result(dml_res) == ([], [], 3)
        returning_dml_res = SQLResult(
            data=[(1, "alpha")], column_names=["id", "name"], rows_affected=2, operation_type="INSERT"
        )
        assert provider._extract_sql_result(returning_dml_res) == ([[1, "alpha"]], ["id", "name"], 2)
    finally:
        await settle(mode, provider.close())
        await settle(mode, cfg.close_pool())


async def test_provider_select_to_arrow_preserves_empty_schema_across_shm(mode: Literal["sync", "async"]) -> None:
    """Verify select_to_arrow preserves PyArrow column names and field types for empty results across VTBARROW SHM."""
    cfg: SQLiteSyncConfig | SQLiteAsyncConfig
    provider: SQLSpecSyncProvider | SQLSpecAsyncProvider
    if mode == "sync":
        cfg = make_sync_items_config()
        provider = SQLSpecSyncProvider(cfg)
    else:
        cfg = await make_async_items_config()
        provider = SQLSpecAsyncProvider(cfg)
    try:
        acq = await settle(mode, provider.handle_request(BrokerRPCRequest(request_id=1, op="acquire")))
        slot, gen = acq.slot_idx, acq.generation
        resp = await settle(
            mode,
            provider.handle_request(
                BrokerRPCRequest(
                    request_id=2,
                    op="select_to_arrow",
                    slot_idx=slot,
                    generation=gen,
                    sql="SELECT id, name FROM items WHERE 0",
                )
            ),
        )
        assert resp.ok is True
        assert resp.is_arrow_shm is True
        assert resp.columns == ["id", "name"]
        assert resp.rowcount == 0
        native_cur = NativeArrowCursor(resp.arrow_shm_name, resp.arrow_byte_len, resp.rowcount)
        cursor = ArrowCursor(native_cur, columns=resp.columns, used_shm=True, row_count=resp.rowcount)
        try:
            table = cursor.to_arrow_table()
            assert table.num_rows == 0
            assert table.column_names == ["id", "name"]
            assert table.schema.field("id").type == pa.int64()
            assert table.schema.field("name").type == pa.string()
        finally:
            cursor.close()

        empty_schema = pa.schema([("id", pa.int64()), ("label", pa.string())])
        empty_table = pa.Table.from_pylist([], schema=empty_schema)
        extracted_data, extracted_cols = provider._extract_arrow_data(
            SimpleNamespace(to_arrow=lambda: empty_table, get_data=lambda: None, column_names=())
        )
        assert extracted_data is empty_table
        assert extracted_cols == ["id", "label"]
    finally:
        await settle(mode, provider.close())
        await settle(mode, cfg.close_pool())


async def test_provider_error_response_preserves_subclasses_and_stack_metadata(mode: Literal["sync", "async"]) -> None:
    """Verify providers preserve exact SQLSpec exception subclass names and encode StackExecutionError metadata."""
    cfg: SQLiteSyncConfig | SQLiteAsyncConfig
    provider: SQLSpecSyncProvider | SQLSpecAsyncProvider
    if mode == "sync":
        cfg = make_sync_items_config()
        provider = SQLSpecSyncProvider(cfg)
    else:
        cfg = await make_async_items_config()
        provider = SQLSpecAsyncProvider(cfg)
    try:
        acq = await settle(mode, provider.handle_request(BrokerRPCRequest(request_id=1, op="acquire")))
        slot, gen = acq.slot_idx, acq.generation
        for req_id, sql_stmt in enumerate(
            (
                "PRAGMA foreign_keys = ON",
                "CREATE TABLE parents (id INTEGER PRIMARY KEY)",
                "CREATE TABLE children (id INTEGER PRIMARY KEY, name TEXT NOT NULL, pid INTEGER REFERENCES parents(id), age INTEGER CHECK (age >= 0))",
                "INSERT INTO parents VALUES (1)",
                "INSERT INTO children VALUES (1, 'ok', 1, 5)",
            ),
            start=2,
        ):
            setup_resp = await settle(
                mode,
                provider.handle_request(
                    BrokerRPCRequest(request_id=req_id, op="execute", slot_idx=slot, generation=gen, sql=sql_stmt)
                ),
            )
            assert setup_resp.ok is True

        cases = [
            ("INSERT INTO children VALUES (1, 'dup', 1, 5)", UniqueViolationError.__name__),
            ("INSERT INTO children VALUES (2, NULL, 1, 5)", NotNullViolationError.__name__),
            ("INSERT INTO children VALUES (2, 'fk', 999, 5)", ForeignKeyViolationError.__name__),
            ("INSERT INTO children VALUES (2, 'chk', 1, -1)", CheckViolationError.__name__),
            ("SELEC 1", SQLParsingError.__name__),
        ]
        for idx, (bad_sql, expected_error_type) in enumerate(cases, start=10):
            err_resp = await settle(
                mode,
                provider.handle_request(
                    BrokerRPCRequest(request_id=idx, op="execute", slot_idx=slot, generation=gen, sql=bad_sql)
                ),
            )
            assert err_resp.ok is False
            assert err_resp.error_type == expected_error_type
            assert err_resp.error_message

        stack_exc = StackExecutionError(2, "INSERT INTO children VALUES (1, 'dup', 1, 5)", UniqueViolationError("dup"))
        stack_resp = provider._error_response(
            BrokerRPCRequest(request_id=99, op="execute", slot_idx=slot, generation=gen),
            (slot, gen),
            stack_exc,
        )
        assert stack_resp.ok is False
        assert stack_resp.error_type == "StackExecutionError"
        assert msgspec.json.decode(stack_resp.error_message) == {
            "operation_index": 2,
            "sql": "INSERT INTO children VALUES (1, 'dup', 1, 5)",
            "cause_type": "UniqueViolationError",
            "cause_message": "dup",
        }
    finally:
        await settle(mode, provider.close())
        await settle(mode, cfg.close_pool())


@pytest.mark.parametrize(
    ("row_factory", "explicit_cols", "expected_rows", "expected_cols", "expected_rowcount"),
    [
        (lambda: None, None, [], [], 0),
        (lambda: None, ["id", "name"], [], ["id", "name"], 0),
        (lambda: {"id": 1, "name": "alpha"}, None, [[1, "alpha"]], ["id", "name"], 1),
        (lambda: {"id": 1, "name": "alpha"}, ["name", "id"], [["alpha", 1]], ["name", "id"], 1),
        (lambda: (1, "alpha"), ["id", "name"], [[1, "alpha"]], ["id", "name"], 1),
        (lambda: SimpleNamespace(_mapping={"id": 2, "name": "beta"}), None, [[2, "beta"]], ["id", "name"], 1),
        (lambda: ItemRow(3, "gamma"), None, [[3, "gamma"]], ["id", "name"], 1),
    ],
)
def test_provider_select_one_response_normalization(
    row_factory: Any,
    explicit_cols: list[str] | None,
    expected_rows: list[list[Any]],
    expected_cols: list[str],
    expected_rowcount: int,
) -> None:
    """Verify _ok_select_one_response preserves explicit columns and normalizes row objects consistently."""
    cfg = make_sync_items_config()
    provider = SQLSpecSyncProvider(cfg)
    try:
        req = BrokerRPCRequest(request_id=1, op="select_one", slot_idx=0, generation=1)
        resp = provider._ok_select_one_response(req, (0, 1), row_factory(), columns=explicit_cols)
        assert resp.rows == expected_rows
        assert resp.columns == expected_cols
        assert resp.rowcount == expected_rowcount

        conn = sqlite3.connect(":memory:")
        try:
            conn.row_factory = sqlite3.Row
            db_row = conn.execute("SELECT 4 AS id, 'delta' AS name").fetchone()
            row_resp = provider._ok_select_one_response(req, (0, 1), db_row)
            assert row_resp.rows == [[4, "delta"]]
            assert row_resp.columns == ["id", "name"]
            assert row_resp.rowcount == 1

            reordered_resp = provider._ok_select_one_response(req, (0, 1), db_row, columns=["name", "id"])
            assert reordered_resp.rows == [["delta", 4]]
            assert reordered_resp.columns == ["name", "id"]
        finally:
            conn.close()
    finally:
        provider.close()
        cfg.close_pool()


@pytest.mark.parametrize("row_format", ["tuple", "dict"])
def test_proxy_projection_preserves_columns_order_and_empty_arrow(row_format: Literal["tuple", "dict"]) -> None:
    """Verify _Projection.inline, _Projection.arrow, and _coerce_inline_arrow_table keep columns and order."""
    proj = Projection(row_format=row_format)
    empty_inline = BrokerRPCResponse(columns=["id", "name"], rows=[])
    assert proj.inline(empty_inline) == ([], ["id", "name"])

    reordered_inline = BrokerRPCResponse(columns=["name", "id"], rows=[{"id": 1, "name": "alpha"}])
    inline_rows, inline_cols = proj.inline(reordered_inline)
    assert inline_cols == ["name", "id"]
    if row_format == "tuple":
        assert inline_rows == [("alpha", 1)]
    else:
        assert inline_rows == [{"name": "alpha", "id": 1}]
        assert list(inline_rows[0].keys()) == ["name", "id"]

    empty_table = BaseProxyDriverMixin._coerce_inline_arrow_table([], columns=["name", "id"])
    assert empty_table.schema.names == ["name", "id"]
    assert empty_table.num_rows == 0

    reordered_table = BaseProxyDriverMixin._coerce_inline_arrow_table(
        [{"id": 1, "name": "alpha"}],
        columns=["name", "id"],
    )
    assert reordered_table.schema.names == ["name", "id"]
    assert reordered_table.to_pylist() == [{"name": "alpha", "id": 1}]

    empty_cursor = write_vtbarrow_cursor(empty_table, columns=["name", "id"])
    try:
        arrow_empty_resp = BrokerRPCResponse(
            columns=["name", "id"],
            rowcount=0,
            is_arrow_shm=True,
            arrow_shm_name=empty_cursor.shm_name,
            arrow_byte_len=empty_cursor.byte_len,
        )
        assert proj.arrow(arrow_empty_resp) == ([], ["name", "id"])
    finally:
        unlink_arrow_shm(empty_cursor.shm_name, empty_cursor)

    data_cursor = write_vtbarrow_cursor([{"name": "alpha", "id": 1}], columns=["name", "id"])
    try:
        arrow_data_resp = BrokerRPCResponse(
            columns=["name", "id"],
            rowcount=1,
            is_arrow_shm=True,
            arrow_shm_name=data_cursor.shm_name,
            arrow_byte_len=data_cursor.byte_len,
        )
        arrow_rows, arrow_cols = proj.arrow(arrow_data_resp)
        assert arrow_cols == ["name", "id"]
        if row_format == "tuple":
            assert arrow_rows == [("alpha", 1)]
        else:
            assert arrow_rows == [{"name": "alpha", "id": 1}]
            assert list(arrow_rows[0].keys()) == ["name", "id"]
    finally:
        unlink_arrow_shm(data_cursor.shm_name, data_cursor)


def test_proxy_raise_for_error_covers_all_sqlspec_subclasses_validation_and_stack() -> None:
    """Verify _raise_for_error maps every SQLSpecError subclass, validation errors, and StackExecutionError JSON."""
    expected_subclasses = {
        name: cls
        for name, cls in vars(sqlspec_exceptions).items()
        if isinstance(cls, type)
        and issubclass(cls, sqlspec_exceptions.SQLSpecError)
        and cls is not sqlspec_exceptions.StackExecutionError
    }
    assert set(expected_subclasses) <= set(_SQLSPEC_ERROR_MAP)
    for name, cls in expected_subclasses.items():
        resp = BrokerRPCResponse(request_id=1, ok=False, error_type=name, error_message=f"{name} msg")
        with pytest.raises(cls) as exc_info:
            raise_for_error(resp)
        assert type(exc_info.value) is cls

    for val_type, val_cls in (("ValueError", ValueError), ("TypeError", TypeError)):
        resp = BrokerRPCResponse(request_id=2, ok=False, error_type=val_type, error_message="bad statement param")
        with pytest.raises(val_cls, match="bad statement param"):
            raise_for_error(resp)

    stack_payload = encode_json_bytes(
        {
            "operation_index": 3,
            "sql": "INSERT INTO items VALUES (1, 'dup')",
            "cause_type": "UniqueViolationError",
            "cause_message": "UNIQUE constraint failed: items.id",
        }
    ).decode("utf-8")
    stack_resp = BrokerRPCResponse(
        request_id=3,
        ok=False,
        error_type="StackExecutionError",
        error_message=stack_payload,
    )
    with pytest.raises(StackExecutionError) as stack_exc_info:
        raise_for_error(stack_resp)
    stack_err = stack_exc_info.value
    assert stack_err.operation_index == 3
    assert stack_err.sql == "INSERT INTO items VALUES (1, 'dup')"
    assert type(stack_err.original_error) is UniqueViolationError
    assert "UNIQUE constraint failed" in str(stack_err.original_error)


@pytest.mark.parametrize("spill", [False, True])
async def test_proxy_vs_native_sqlite_driver_parity(mode: Literal["sync", "async"], spill: bool) -> None:
    """Verify ProxySyncConfig and ProxyAsyncConfig match native SQLite drivers across queries, Arrow, stacks, and errors."""
    threshold = 1 if spill else 64
    native_cfg: SQLiteSyncConfig | SQLiteAsyncConfig
    inner_cfg: SQLiteSyncConfig | SQLiteAsyncConfig
    provider: SQLSpecSyncProvider | SQLSpecAsyncProvider
    proxy_cfg: ProxySyncConfig[Any] | ProxyAsyncConfig[Any]
    if mode == "sync":
        native_cfg = SQLiteSyncConfig(connection_config={"database": ":memory:"})
        inner_cfg = SQLiteSyncConfig(connection_config={"database": ":memory:"})
        provider = SQLSpecSyncProvider(inner_cfg, arrow_threshold_rows=threshold)
        proxy_cfg = ProxySyncConfig(inner_cfg, provider=provider)
    else:
        native_cfg = SQLiteAsyncConfig(connection_config={"database": ":memory:"})
        inner_cfg = SQLiteAsyncConfig(connection_config={"database": ":memory:"})
        provider = SQLSpecAsyncProvider(inner_cfg, arrow_threshold_rows=threshold)
        proxy_cfg = ProxyAsyncConfig(inner_cfg, provider=provider)

    try:
        async with (
            enter_context(mode, cast("Any", native_cfg.provide_session())) as nat,
            enter_context(mode, cast("Any", proxy_cfg.provide_session())) as prx,
        ):
            setup_sqls = (
                "PRAGMA foreign_keys = ON",
                "CREATE TABLE parents (id INTEGER PRIMARY KEY)",
                (
                    "CREATE TABLE items ("
                    "id INTEGER PRIMARY KEY, "
                    "name TEXT NOT NULL, "
                    "pid INTEGER REFERENCES parents(id), "
                    "age INTEGER CHECK (age >= 0))"
                ),
                "INSERT INTO parents VALUES (1)",
                "INSERT INTO items (id, name, pid, age) VALUES (1, 'alpha', 1, 10), (2, 'beta', 1, 20)",
            )
            for d in (nat, prx):
                for stmt in setup_sqls:
                    await settle(mode, d.execute(stmt))

            sel_nat = await settle(mode, nat.execute("SELECT id, name FROM items ORDER BY id"))
            sel_prx = await settle(mode, prx.execute("SELECT id, name FROM items ORDER BY id"))
            assert sel_nat.raw_data == sel_prx.raw_data == ([(1, "alpha"), (2, "beta")], ["id", "name"])
            assert sel_nat.rows_affected == sel_prx.rows_affected == 2

            empty_nat = await settle(mode, nat.execute("SELECT id, name FROM items WHERE 0"))
            empty_prx = await settle(mode, prx.execute("SELECT id, name FROM items WHERE 0"))
            assert empty_nat.raw_data == empty_prx.raw_data == ([], ["id", "name"])
            assert empty_nat.rows_affected == empty_prx.rows_affected == 0
            assert await settle(mode, nat.select("SELECT id, name FROM items WHERE 0")) == []
            assert await settle(mode, prx.select("SELECT id, name FROM items WHERE 0")) == []

            ret_sql = SQL(
                "INSERT INTO items (id, name, pid, age) VALUES (3, 'gamma', 1, 30) RETURNING id, name",
                statement_config=native_cfg.statement_config.replace(enable_parsing=False),
            )
            ret_nat = await settle(mode, nat.execute(ret_sql))
            ret_prx = await settle(mode, prx.execute(ret_sql))
            assert ret_nat.raw_data == ret_prx.raw_data == ([(3, "gamma")], ["id", "name"])
            assert ret_nat.rows_affected == ret_prx.rows_affected == 1

            empty_ret_sql = SQL(
                "UPDATE items SET name = 'missing' WHERE id = 999 RETURNING id, name",
                statement_config=native_cfg.statement_config.replace(enable_parsing=False),
            )
            eret_nat = await settle(mode, nat.execute(empty_ret_sql))
            eret_prx = await settle(mode, prx.execute(empty_ret_sql))
            assert eret_nat.raw_data == eret_prx.raw_data == ([], ["id", "name"])
            assert eret_nat.rows_affected == eret_prx.rows_affected == 0

            for batch in ([], [("none", 999)], [("alpha2", 1), ("beta2", 2)]):
                em_nat = await settle(mode, nat.execute_many("UPDATE items SET name = ? WHERE id = ?", batch))
                em_prx = await settle(mode, prx.execute_many("UPDATE items SET name = ? WHERE id = ?", batch))
                assert em_nat.rows_affected == em_prx.rows_affected
                assert em_nat.data == em_prx.data

            assert (
                await settle(mode, nat.select_one("SELECT id, name FROM items WHERE id = ?", 1))
                == await settle(mode, prx.select_one("SELECT id, name FROM items WHERE id = ?", 1))
                == {"id": 1, "name": "alpha2"}
            )
            assert (
                await settle(mode, nat.select_one_or_none("SELECT id, name FROM items WHERE id = ?", 999))
                is await settle(mode, prx.select_one_or_none("SELECT id, name FROM items WHERE id = ?", 999))
                is None
            )
            assert (
                await settle(mode, nat.select_value("SELECT name FROM items WHERE id = ?", 2))
                == await settle(mode, prx.select_value("SELECT name FROM items WHERE id = ?", 2))
                == "beta2"
            )
            assert (
                await settle(mode, nat.select_value_or_none("SELECT name FROM items WHERE id = ?", 999))
                is await settle(mode, prx.select_value_or_none("SELECT name FROM items WHERE id = ?", 999))
                is None
            )

            for arrow_sql in ("SELECT id, name FROM items ORDER BY id", "SELECT id, name FROM items WHERE 0"):
                ar_nat = await settle(mode, nat.select_to_arrow(arrow_sql))
                ar_prx = await settle(mode, prx.select_to_arrow(arrow_sql))
                assert isinstance(ar_nat, ArrowResult)
                assert isinstance(ar_prx, ArrowResult)
                assert ar_nat.rows_affected == ar_prx.rows_affected
                assert ar_nat.data.schema == ar_prx.data.schema
                assert ar_nat.data.to_pylist() == ar_prx.data.to_pylist()

            ok_stack = (
                StatementStack()
                .push_execute("INSERT INTO items (id, name, pid, age) VALUES (?, ?, 1, 40)", 4, "delta")
                .push_execute("SELECT id, name FROM items WHERE id = ?", 4)
                .push_execute_many("UPDATE items SET age = ? WHERE id = ?", [(41, 4)])
            )
            sr_nat = await settle(mode, nat.execute_stack(ok_stack))
            sr_prx = await settle(mode, prx.execute_stack(ok_stack))
            assert len(sr_nat) == len(sr_prx) == 3
            for item_nat, item_prx in zip(sr_nat, sr_prx, strict=True):
                assert item_nat.result.data == item_prx.result.data
                assert item_nat.result.rows_affected == item_prx.result.rows_affected
                assert item_nat.result.operation_type == item_prx.result.operation_type

            err_cases: list[tuple[type[Exception], Any]] = [
                (UniqueViolationError, lambda d: d.execute("INSERT INTO items VALUES (1, 'dup', 1, 5)")),
                (NotNullViolationError, lambda d: d.execute("INSERT INTO items VALUES (9, NULL, 1, 5)")),
                (ForeignKeyViolationError, lambda d: d.execute("INSERT INTO items VALUES (9, 'fk', 999, 5)")),
                (CheckViolationError, lambda d: d.execute("INSERT INTO items VALUES (9, 'chk', 1, -1)")),
                (SQLParsingError, lambda d: d.execute("SELEC 1")),
                (NotFoundError, lambda d: d.select_one("SELECT id, name FROM items WHERE id = 999")),
                (NotFoundError, lambda d: d.select_value("SELECT name FROM items WHERE id = 999")),
                (MultipleResultsFoundError, lambda d: d.select_one_or_none("SELECT id, name FROM items")),
                (MultipleResultsFoundError, lambda d: d.select_value_or_none("SELECT name FROM items")),
                (
                    MultipleResultsFoundError,
                    lambda d: d.select_one("SELECT id, name FROM items", schema_type=ItemRow),
                ),
            ]
            for expected_exc, call in err_cases:
                with pytest.raises(expected_exc):
                    await settle(mode, call(nat))
                with pytest.raises(expected_exc):
                    await settle(mode, call(prx))

            fail_stack = StatementStack().push_execute("INSERT INTO items VALUES (1, 'dup', 1, 5)")
            with pytest.raises(StackExecutionError) as nat_stack_err:
                await settle(mode, nat.execute_stack(fail_stack))
            with pytest.raises(StackExecutionError) as prx_stack_err:
                await settle(mode, prx.execute_stack(fail_stack))
            assert nat_stack_err.value.operation_index == prx_stack_err.value.operation_index == 0
            assert type(nat_stack_err.value.original_error) is type(prx_stack_err.value.original_error)
            assert type(prx_stack_err.value.original_error) is UniqueViolationError
            assert not provider.active_arrow_buffers
    finally:
        await settle(mode, provider.close())
        await settle(mode, native_cfg.close_pool())
        await settle(mode, inner_cfg.close_pool())


async def test_proxy_config_copies_driver_features_and_strips_cache_holder_on_override(
    mode: Literal["sync", "async"],
) -> None:
    """Proxy configs copy driver_features without mutating wrapped configs and strip stale cache holders."""
    wrapped: Any = make_sync_items_config() if mode == "sync" else await make_async_items_config()
    proxy_cls: type[Any] = ProxySyncConfig if mode == "sync" else ProxyAsyncConfig
    try:
        wrapped_holder = wrapped.driver_features["_statement_cache_holder"]
        override_stmt = StatementConfig(
            dialect="sqlite",
            parameter_config=ParameterStyleConfig(
                default_parameter_style=ParameterStyle.QMARK,
                supported_parameter_styles={ParameterStyle.QMARK},
            ),
            enable_caching=False,
        )
        proxy = proxy_cls(wrapped, statement_config=override_stmt)
        assert proxy.driver_features is not wrapped.driver_features
        assert proxy.statement_config is override_stmt
        assert proxy.driver_features["_statement_cache_holder"] is not wrapped_holder
        assert proxy.driver_features["_statement_cache_holder"].statement_config is override_stmt
        assert wrapped.driver_features["_statement_cache_holder"] is wrapped_holder

        proxy.driver_features["proxy_only_marker"] = True
        assert "proxy_only_marker" not in wrapped.driver_features

        derived_stmt = StatementConfig(
            dialect="sqlite",
            parameter_config=ParameterStyleConfig(
                default_parameter_style=ParameterStyle.QMARK,
                supported_parameter_styles={ParameterStyle.QMARK},
            ),
            enable_caching=True,
        )
        derived = proxy.derive_pool(statement_config=derived_stmt)
        assert derived.statement_config is derived_stmt
        assert (
            derived.driver_features["_statement_cache_holder"] is not proxy.driver_features["_statement_cache_holder"]
        )
        assert derived.driver_features["_statement_cache_holder"] is not wrapped_holder
        assert derived.driver_features["_statement_cache_holder"].statement_config is derived_stmt
        assert wrapped.driver_features["_statement_cache_holder"] is wrapped_holder
    finally:
        await settle(mode, wrapped.close_pool())


def test_projection_materialize_skips_tuple_copy_for_tuple_rows() -> None:
    """Verify _Projection._materialize returns tuple rows without copying when json_positions is empty."""
    rows = [(1, "alpha"), (2, "beta")]
    materialized, cols = TUPLE_ROWS._materialize(rows, ["id", "name"], None)
    assert materialized is rows
    assert cols == ["id", "name"]

    materialized_empty_pos, _ = TUPLE_ROWS._materialize(rows, ["id", "name"], [])
    assert materialized_empty_pos is rows


async def test_proxy_stmt_cache_fast_paths_and_closed_guard(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify warm _stmt_cache hits across projection, wire, Arrow, and raw-select, plus closed-proxy guard."""
    seed = [(1, "alpha"), (2, "beta")]
    cfg: Any = (
        make_sync_items_config(seed_rows=seed) if mode == "sync" else await make_async_items_config(seed_rows=seed)
    )
    provider: Any = SQLSpecSyncProvider(cfg) if mode == "sync" else SQLSpecAsyncProvider(cfg)
    driver: Any = ProxySyncDriver(provider) if mode == "sync" else ProxyAsyncDriver(provider)
    try:
        prepare_calls = 0
        driver_cls = type(driver)
        original_prepare = driver_cls.prepare_statement

        def counting_prepare(self: Any, *args: Any, **kwargs: Any) -> Any:
            nonlocal prepare_calls
            if self is driver:
                prepare_calls += 1
            return original_prepare(self, *args, **kwargs)

        monkeypatch.setattr(driver_cls, "prepare_statement", counting_prepare)

        async with enter_context(mode, driver) as active:
            first_structs = await settle(
                mode, active.select("SELECT id, name FROM items WHERE id = ?", 1, schema_type=ItemRow)
            )
            assert first_structs == [ItemRow(id=1, name="alpha")]
            after_first = prepare_calls
            assert after_first == 1

            second_structs = await settle(
                mode, active.select("SELECT id, name FROM items WHERE id = ?", 2, schema_type=ItemRow)
            )
            assert second_structs == [ItemRow(id=2, name="beta")]
            assert prepare_calls == after_first

            wire_resp = await settle(
                mode, active.execute("SELECT id, name FROM items WHERE id = ?", 1, return_format="json_bytes")
            )
            assert isinstance(wire_resp, RawJsonResponse)
            assert prepare_calls == after_first

            arrow_res = await settle(mode, active.select_to_arrow("SELECT id, name FROM items WHERE id = ?", 2))
            assert arrow_res.to_dict() == [{"id": 2, "name": "beta"}]
            assert tuple(arrow_res.statement.parameters) == (2,)
            assert prepare_calls == after_first

            raw_rows = await settle(mode, active.select("SELECT id, name FROM items WHERE id = ?", 1))
            assert raw_rows == [{"id": 1, "name": "alpha"}]
            assert prepare_calls == after_first

        await settle(mode, driver.close())

        with pytest.raises(SQLSpecImproperConfigurationError):
            await settle(mode, driver.select("SELECT id, name FROM items WHERE id = ?", 1, schema_type=ItemRow))
        with pytest.raises(SQLSpecImproperConfigurationError):
            await settle(mode, driver.execute("SELECT id, name FROM items WHERE id = ?", 1, return_format="json_bytes"))
        with pytest.raises(SQLSpecImproperConfigurationError):
            await settle(mode, driver.select_to_arrow("SELECT id, name FROM items WHERE id = ?", 1))
        with pytest.raises(SQLSpecImproperConfigurationError):
            await settle(mode, driver.select("SELECT id, name FROM items WHERE id = ?", 1))
    finally:
        await settle(mode, provider.close())
        await settle(mode, cfg.close_pool())


async def test_proxy_end_to_end_eperm_inline_fallback(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ProxySyncDriver and ProxyAsyncDriver decode inline responses cleanly when SHM raises PermissionError."""

    class _DenyingNativeCursor:
        @staticmethod
        def write_ipc_to_shm(name: str, payload: Any, row_count: int) -> Any:
            _ = (name, payload, row_count)
            raise PermissionError("EPERM")

    monkeypatch.setattr(provider_arrow, "NativeArrowCursor", _DenyingNativeCursor)
    seed = [(1, "alpha"), (2, "beta"), (3, "gamma")]
    cfg: Any = (
        make_sync_items_config(seed_rows=seed) if mode == "sync" else await make_async_items_config(seed_rows=seed)
    )
    provider: Any = (
        SQLSpecSyncProvider(cfg, arrow_threshold_rows=1)
        if mode == "sync"
        else SQLSpecAsyncProvider(cfg, arrow_threshold_rows=1)
    )
    proxy: Any = ProxySyncDriver(provider) if mode == "sync" else ProxyAsyncDriver(provider)
    try:
        async with enter_context(mode, proxy) as driver:
            rows = await settle(mode, driver.select("SELECT id, name FROM items ORDER BY id"))
            assert rows == [{"id": 1, "name": "alpha"}, {"id": 2, "name": "beta"}, {"id": 3, "name": "gamma"}]
            assert driver.last_response is not None
            assert driver.last_response.is_arrow_shm is False

            structs = await settle(mode, driver.select("SELECT id, name FROM items ORDER BY id", schema_type=ItemRow))
            assert structs == [ItemRow(id=1, name="alpha"), ItemRow(id=2, name="beta"), ItemRow(id=3, name="gamma")]
            assert driver.last_response.is_arrow_shm is False

            arrow_res = await settle(mode, driver.select_to_arrow("SELECT id, name FROM items ORDER BY id"))
            assert arrow_res.to_dict() == [
                {"id": 1, "name": "alpha"},
                {"id": 2, "name": "beta"},
                {"id": 3, "name": "gamma"},
            ]
            assert driver.last_response.is_arrow_shm is False
            assert provider.active_arrow_buffers == frozenset()
    finally:
        await settle(mode, provider.close())
        await settle(mode, cfg.close_pool())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_proxy_driver_rejects_acquire_lease_and_begin_after_close(mode: Literal["sync", "async"]) -> None:
    """Closed ProxySyncDriver and ProxyAsyncDriver reject acquire_lease() and begin()."""
    cfg: Any = make_sync_items_config() if mode == "sync" else await make_async_items_config()
    provider: Any = SQLSpecSyncProvider(cfg) if mode == "sync" else SQLSpecAsyncProvider(cfg)
    proxy: Any = ProxySyncDriver(provider) if mode == "sync" else ProxyAsyncDriver(provider)
    try:
        await settle(mode, proxy.close())
        with pytest.raises(SQLSpecImproperConfigurationError):
            await settle(mode, proxy.acquire_lease())
        with pytest.raises(SQLSpecImproperConfigurationError):
            await settle(mode, proxy.begin())
    finally:
        await settle(mode, provider.close())
        await settle(mode, cfg.close_pool())


def test_proxy_projection_normalizes_mixed_tuple_and_list_rows() -> None:
    """_Projection converts list rows even when the first row is already a tuple."""
    resp = BrokerRPCResponse(
        request_id=1,
        ok=True,
        columns=["id", "name"],
        rows=cast("Any", [(1, "alpha"), [2, "beta"], (3, "gamma")]),
        rowcount=3,
    )
    rows, cols = TUPLE_ROWS.inline(resp)
    assert cols == ["id", "name"]
    assert rows == [(1, "alpha"), (2, "beta"), (3, "gamma")]
    assert all(type(row) is tuple for row in rows)


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_proxy_stream_start_failure_and_send_rpc_type_error_no_retry(mode: Literal["sync", "async"]) -> None:
    """Stream start() releases auto-acquired leases on failure and _send_rpc does not retry TypeError."""
    calls: list[str] = []

    def _sync_fail_stream(req: BrokerRPCRequest) -> BrokerRPCResponse:
        calls.append(req.op)
        if req.op == "stream_open":
            return BrokerRPCResponse(
                request_id=req.request_id,
                ok=False,
                slot_idx=1,
                generation=1,
                error_type="RuntimeError",
                error_message="stream boom",
            )
        return BrokerRPCResponse(request_id=req.request_id, ok=True, slot_idx=1, generation=1)

    async def _async_fail_stream(req: BrokerRPCRequest) -> BrokerRPCResponse:
        return _sync_fail_stream(req)

    proxy_cls: Any = ProxySyncDriver if mode == "sync" else ProxyAsyncDriver
    proxy: Any = proxy_cls(_sync_fail_stream if mode == "sync" else _async_fail_stream)
    try:
        stream = proxy.dispatch_select_stream(SQL("SELECT 1"), chunk_size=2)
        with pytest.raises(Exception, match="stream boom"):
            async with enter_context(mode, stream) as open_stream:
                if mode == "sync":
                    list(open_stream)
                else:
                    _ = [row async for row in open_stream]
        assert proxy.is_leased is False
        assert calls == ["acquire", "stream_open", "release"]
    finally:
        await settle(mode, proxy.close())

    type_err_calls = 0

    def _sync_type_error(req: BrokerRPCRequest) -> BrokerRPCResponse:
        nonlocal type_err_calls
        _ = req
        type_err_calls += 1
        raise TypeError("internal transport bug")

    async def _async_type_error(req: BrokerRPCRequest) -> BrokerRPCResponse:
        nonlocal type_err_calls
        _ = req
        type_err_calls += 1
        raise TypeError("internal transport bug")

    err_proxy: Any = proxy_cls(_sync_type_error if mode == "sync" else _async_type_error)
    try:
        with pytest.raises(TypeError, match="internal transport bug"):
            await settle(mode, err_proxy.acquire_lease())
        assert type_err_calls == 1
    finally:
        await settle(mode, err_proxy.close())
