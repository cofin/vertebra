"""Behavioral and unit tests for SQLSpecProvider, ProxySyncDriver, ProxyAsyncDriver, VTBARROW ArrowCursor SHM, and AlchemyPlugin session brokering."""

from __future__ import annotations

import ast
import asyncio
import inspect
import sqlite3
import threading
import warnings
from collections.abc import AsyncGenerator, Generator
from contextlib import asynccontextmanager, contextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import msgspec
import pytest
from advanced_alchemy.extensions.litestar import SQLAlchemyPlugin
from sqlspec.adapters.aiosqlite import AiosqliteConfig
from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.core import SQLResult
from sqlspec.exceptions import (
    DataError,
    IntegrityError,
    NotFoundError,
    OperationalError,
    ReplicaUnavailableError,
    SQLParsingError,
    SQLSpecError,
    StackExecutionError,
    UniqueViolationError,
)

from tests.unit.shm_test_support import read_shm_bytes, shm_exists, unique_shm_name
from vertebra._vertebra import LeaseBroker
from vertebra.db.adapters.sqlite import AsyncSQLiteDriver, SyncSQLiteDriver
from vertebra.db.driver import InterfaceError
from vertebra.extensions.alchemy import (
    AsyncSHMBrokerTransport,
    AsyncSHMSessionBroker,
    BrokerConfig,
    BrokerPlugin,
    SyncSHMBrokerTransport,
    SyncSHMSessionBroker,
    create_alchemy_plugin,
    create_sync_alchemy_config,
)
from vertebra.extensions.broker import AsyncBrokerLeaseSource, SyncBrokerLeaseSource
from vertebra.extensions.broker.errors import LeaseQuarantinedError
from vertebra.extensions.sqlspec._leases import quarantine_lease
from vertebra.extensions.sqlspec.adapters.sqlite import (
    SQLiteAsyncConfig,
    SQLiteAsyncDriver,
    SQLiteSyncConfig,
    SQLiteSyncDriver,
)
from vertebra.extensions.sqlspec.plugin import ProxyAsyncConfig, ProxySyncConfig
from vertebra.extensions.sqlspec.provider import (
    BrokerRpcRequest,
    BrokerRpcResponse,
    SQLSpecAsyncProvider,
    SQLSpecSyncProvider,
    _BaseSQLSpecProvider,
)
from vertebra.extensions.sqlspec.proxy import (
    ProxyAsyncDriver,
    ProxyAsyncSessionContext,
    ProxySyncDriver,
    ProxySyncSessionContext,
    _raise_for_error,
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


def _make_sync_items_config(
    *,
    path: str = ":memory:",
    bind_key: str = "default",
    seed_rows: list[tuple[int, str]] | None = None,
) -> SQLiteSyncConfig:
    """Create a SQLiteSyncConfig initialized with the items table and optional seed rows."""
    cfg = SQLiteSyncConfig(path=path, bind_key=bind_key, share_pool=False)
    with cfg.provide_session() as sess:
        sess.execute("CREATE TABLE IF NOT EXISTS items (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
        if seed_rows:
            sess.execute_many("INSERT INTO items (id, name) VALUES (?, ?)", seed_rows)
    return cfg


async def _make_async_items_config(
    *,
    path: str = ":memory:",
    bind_key: str = "default",
    seed_rows: list[tuple[int, str]] | None = None,
) -> SQLiteAsyncConfig:
    """Create a SQLiteAsyncConfig initialized with the items table and optional seed rows."""
    cfg = SQLiteAsyncConfig(path=path, bind_key=bind_key, share_pool=False)
    async with cfg.provide_session() as sess:
        await sess.execute("CREATE TABLE IF NOT EXISTS items (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
        if seed_rows:
            await sess.execute_many("INSERT INTO items (id, name) VALUES (?, ?)", seed_rows)
    return cfg


def test_proxy_sync_driver_small_inline_results() -> None:
    """Verify small result sets (< 256 rows) return inline via ProxySyncDriver."""
    cfg = _make_sync_items_config(bind_key="primary")
    broker = SyncSHMBrokerTransport(BrokerConfig(pool_size=4, max_overflow=2))
    provider = SQLSpecSyncProvider(cfg, broker=broker, pool_name="primary", arrow_threshold_rows=256)
    try:
        with ProxySyncSessionContext(provider, broker=broker, pool_name="primary") as driver:
            inserted = driver.execute("INSERT INTO items (id, name) VALUES (?, ?)", 1, "alpha")
            assert isinstance(inserted, SQLResult)
            assert inserted.rows_affected == 1

            batch_result = driver.execute_many(
                "INSERT INTO items (id, name) VALUES (?, ?)",
                [(2, "beta"), (3, "gamma")],
            )
            assert isinstance(batch_result, SQLResult)
            assert batch_result.rows_affected == 2

            rows = driver.select("SELECT id, name FROM items ORDER BY id")
            assert driver.last_response is not None
            assert driver.last_response.is_arrow_shm is False
            assert rows == [
                {"id": 1, "name": "alpha"},
                {"id": 2, "name": "beta"},
                {"id": 3, "name": "gamma"},
            ]

            typed_rows = driver.fetch("SELECT id, name FROM items ORDER BY id", schema_type=ItemRow)
            assert typed_rows == [
                ItemRow(id=1, name="alpha"),
                ItemRow(id=2, name="beta"),
                ItemRow(id=3, name="gamma"),
            ]

            one = driver.select_one("SELECT id, name FROM items WHERE id = ?", 2, schema_type=ItemRow)
            assert one == ItemRow(id=2, name="beta")

            maybe_row = driver.select_one_or_none("SELECT id, name FROM items WHERE id = ?", 999)
            assert maybe_row is None

            existing_row = driver.select_one_or_none(
                "SELECT id, name FROM items WHERE id = ?",
                3,
                schema_type=ItemRow,
            )
            assert existing_row == ItemRow(id=3, name="gamma")

            total = driver.select_value("SELECT COUNT(*) FROM items")
            assert total == 3

            with pytest.raises(NotFoundError):
                driver.select_one("SELECT id, name FROM items WHERE id = ?", 999)

        metrics = broker.metrics()
        assert metrics.active_leases == 0
        assert metrics.total_acquired == 1
        assert metrics.total_released == 1
    finally:
        provider.close()
        cfg.close_pool()
        broker.close()


@pytest.mark.anyio
async def test_proxy_async_driver_small_inline_results() -> None:
    """Verify small result sets (< 256 rows) return inline via ProxyAsyncDriver."""
    cfg = await _make_async_items_config(bind_key="async_pool")
    broker = SyncSHMBrokerTransport(BrokerConfig(pool_size=4, max_overflow=2))
    provider = SQLSpecAsyncProvider(cfg, broker=broker, pool_name="async_pool", arrow_threshold_rows=256)
    try:
        async with ProxyAsyncSessionContext(provider, broker=broker, pool_name="async_pool") as driver:
            rc = await driver.execute("INSERT INTO items (id, name) VALUES (?, ?)", 10, "ten")
            assert isinstance(rc, SQLResult)
            assert rc.rows_affected == 1

            many_rc = await driver.execute_many(
                "INSERT INTO items (id, name) VALUES (?, ?)",
                [(11, "eleven"), (12, "twelve")],
            )
            assert isinstance(many_rc, SQLResult)
            assert many_rc.rows_affected == 2

            rows = await driver.select("SELECT id, name FROM items ORDER BY id", schema_type=ItemRow)
            assert driver.last_response is not None
            assert driver.last_response.is_arrow_shm is False
            assert rows == [
                ItemRow(id=10, name="ten"),
                ItemRow(id=11, name="eleven"),
                ItemRow(id=12, name="twelve"),
            ]

            single = await driver.select_one("SELECT id, name FROM items WHERE id = ?", 11)
            assert single == {"id": 11, "name": "eleven"}

            missing = await driver.select_one_or_none("SELECT id, name FROM items WHERE id = ?", 404)
            assert missing is None

            val = await driver.select_value("SELECT name FROM items WHERE id = ?", 12)
            assert val == "twelve"

        metrics = broker.metrics()
        assert metrics.active_leases == 0
        assert metrics.total_acquired >= 1
        assert metrics.total_released >= 1
    finally:
        await provider.close()
        await cfg.close_pool()
        broker.close()


@pytest.mark.anyio
async def test_large_result_sets_and_select_to_arrow_zero_copy_shm_spill_and_cleanup(tmp_path: Path) -> None:
    """Verify >= 256 row results and select_to_arrow spill to VTBARROW ArrowCursor and always unlink."""
    db_path = str(tmp_path / "large_items.db")
    batch = [(idx, f"item-{idx}") for idx in range(1, 301)]
    sync_cfg = _make_sync_items_config(path=db_path, seed_rows=batch)
    async_cfg = SQLiteAsyncConfig(path=db_path, share_pool=False)
    broker = SyncSHMBrokerTransport(BrokerConfig(pool_size=4, max_overflow=1))
    provider = SQLSpecSyncProvider(sync_cfg, broker=broker, arrow_threshold_rows=256)
    async_provider = SQLSpecAsyncProvider(async_cfg, broker=broker, arrow_threshold_rows=256)
    try:
        with ProxySyncDriver(provider, broker=broker) as sync_driver:
            rows = sync_driver.select("SELECT id, name FROM items ORDER BY id")
            assert len(rows) == 300
            assert rows[0] == {"id": 1, "name": "item-1"}
            assert rows[-1] == {"id": 300, "name": "item-300"}
            assert sync_driver.last_response is not None
            assert sync_driver.last_response.is_arrow_shm is True
            spilled_shm_name = sync_driver.last_response.arrow_shm_name
            assert spilled_shm_name.lstrip("/").startswith("vtb-arrow-")
            assert sync_driver.last_response.arrow_byte_len > 0
            assert not shm_exists(spilled_shm_name)
            assert len(provider.active_arrow_buffers) == 0

            arrow_result = sync_driver.select_to_arrow("SELECT id, name FROM items WHERE id <= 5 ORDER BY id")
            assert arrow_result.num_rows == 5
            assert arrow_result.column_names == ["id", "name"]
            assert arrow_result.to_dict() == [
                {"id": 1, "name": "item-1"},
                {"id": 2, "name": "item-2"},
                {"id": 3, "name": "item-3"},
                {"id": 4, "name": "item-4"},
                {"id": 5, "name": "item-5"},
            ]
            assert sync_driver.last_response is not None
            assert sync_driver.last_response.is_arrow_shm is True
            arrow_shm_name = sync_driver.last_response.arrow_shm_name
            assert not shm_exists(arrow_shm_name)
            assert len(provider.active_arrow_buffers) == 0

            with pytest.raises(msgspec.ValidationError):
                sync_driver.select(
                    "SELECT id, name FROM items ORDER BY id",
                    schema_type=StrictPositiveRow,
                )
            assert sync_driver.last_response is not None
            failed_shm_name = sync_driver.last_response.arrow_shm_name
            assert failed_shm_name.lstrip("/").startswith("vtb-arrow-")
            assert not shm_exists(failed_shm_name)
            assert len(provider.active_arrow_buffers) == 0

        direct_resp = provider.handle_request(
            BrokerRpcRequest(
                request_id=700,
                op="select_to_arrow",
                slot_idx=5,
                generation=5,
                sql="SELECT id, name FROM items WHERE id <= 2 ORDER BY id",
            )
        )
        assert direct_resp.is_arrow_shm is True
        assert shm_exists(direct_resp.arrow_shm_name)
        assert read_shm_bytes(direct_resp.arrow_shm_name)[:8] == b"VTBARROW"
        provider.handle_request(
            BrokerRpcRequest(
                request_id=701,
                op="release",
                slot_idx=5,
                generation=5,
                in_tx=False,
            )
        )
        assert not shm_exists(direct_resp.arrow_shm_name)
        assert len(provider.active_arrow_buffers) == 0

        async with ProxyAsyncDriver(async_provider, broker=broker) as async_driver:
            async_result = await async_driver.select_to_arrow("SELECT id, name FROM items ORDER BY id")
            assert async_result.num_rows == 300
            assert async_result.column_names == ["id", "name"]
            async_rows = async_result.to_dict()
            assert len(async_rows) == 300
            assert async_rows[0] == {"id": 1, "name": "item-1"}
            assert async_rows[-1] == {"id": 300, "name": "item-300"}
            assert async_result.get_data() is not None
            assert async_driver.last_response is not None
            assert async_driver.last_response.is_arrow_shm is True
            assert not shm_exists(async_driver.last_response.arrow_shm_name)
            assert len(async_provider.active_arrow_buffers) == 0

            with pytest.raises(msgspec.ValidationError):
                await async_driver.select(
                    "SELECT id, name FROM items ORDER BY id",
                    schema_type=StrictPositiveRow,
                )
            assert async_driver.last_response is not None
            assert not shm_exists(async_driver.last_response.arrow_shm_name)
            assert len(async_provider.active_arrow_buffers) == 0
    finally:
        provider.close()
        await async_provider.close()
        sync_cfg.close_pool()
        await async_cfg.close_pool()
        broker.close()


@pytest.mark.anyio
async def test_multi_statement_transaction_pinning_sync_and_async(tmp_path: Path) -> None:
    """Verify begin -> execute -> commit/rollback stays pinned to the exact (slot_idx, generation) lease."""
    db_path = str(tmp_path / "tx_pin.db")
    sync_cfg = _make_sync_items_config(path=db_path)
    async_cfg = SQLiteAsyncConfig(path=db_path, share_pool=False)
    broker = SyncSHMBrokerTransport(BrokerConfig(pool_size=2, max_overflow=1))
    provider = SQLSpecSyncProvider(sync_cfg, broker=broker)
    async_provider = SQLSpecAsyncProvider(async_cfg, broker=broker)
    try:
        with ProxySyncDriver(provider, broker=broker) as driver:
            initial_slot = driver.slot_idx
            initial_gen = driver.generation
            assert initial_gen > 0

            driver.begin()
            assert driver.in_transaction is True
            assert provider.is_in_transaction(initial_slot, initial_gen) is True

            driver.execute("INSERT INTO items (id, name) VALUES (?, ?)", 1, "tx-committed")
            assert driver.slot_idx == initial_slot
            assert driver.generation == initial_gen

            driver.commit()
            assert driver.in_transaction is False
            assert provider.is_in_transaction(initial_slot, initial_gen) is False
            assert driver.select_value("SELECT name FROM items WHERE id = ?", 1) == "tx-committed"

            driver.begin()
            driver.execute("INSERT INTO items (id, name) VALUES (?, ?)", 2, "tx-rolled-back")
            assert driver.select_value("SELECT COUNT(*) FROM items") == 2
            assert driver.slot_idx == initial_slot
            assert driver.generation == initial_gen
            driver.rollback()
            assert driver.in_transaction is False
            assert driver.select_value("SELECT COUNT(*) FROM items") == 1

            with pytest.raises(RuntimeError, match="abort tx"), driver.transaction():
                driver.execute("INSERT INTO items (id, name) VALUES (?, ?)", 3, "tx-failed")
                raise RuntimeError("abort tx")

            assert driver.in_transaction is False
            assert driver.select_value("SELECT COUNT(*) FROM items") == 1

        async with ProxyAsyncDriver(async_provider, broker=broker) as async_driver:
            slot = async_driver.slot_idx
            gen = async_driver.generation
            async with async_driver.transaction():
                await async_driver.execute("INSERT INTO items (id, name) VALUES (?, ?)", 4, "async-committed")
                assert async_driver.slot_idx == slot
                assert async_driver.generation == gen
            assert await async_driver.select_value("SELECT COUNT(*) FROM items") == 2
    finally:
        provider.close()
        await async_provider.close()
        sync_cfg.close_pool()
        await async_cfg.close_pool()
        broker.close()


def test_raw_frame_serialization_and_error_handling() -> None:
    """Verify handle_raw_frame supports both MessagePack and JSON envelopes and propagates errors."""
    cfg = _make_sync_items_config()
    provider = SQLSpecSyncProvider(cfg)
    try:
        acq_req = BrokerRpcRequest(request_id=1, op="acquire", pool_name="default", worker_pid=1234)
        raw_resp = provider.handle_raw_frame(encode_json_bytes(acq_req))
        parsed_resp = msgspec.json.decode(raw_resp, type=BrokerRpcResponse)
        assert parsed_resp.ok is True
        assert parsed_resp.generation >= 1

        bad_driver = ProxySyncDriver(provider.handle_raw_frame)
        with pytest.raises(SQLParsingError, match="no such table"):
            bad_driver.execute("SELECT * FROM nonexistent_table")
    finally:
        provider.close()
        cfg.close_pool()


@pytest.mark.anyio
async def test_alchemy_plugin_and_shm_session_broker_proxied_sessions() -> None:
    """Verify AlchemyPlugin and SHMSessionBroker acquire leases, roll back on error, and release cleanly."""
    transport = SyncSHMBrokerTransport(BrokerConfig(pool_size=3, max_overflow=1))
    session_broker = SyncSHMSessionBroker(transport=transport, capacity=3, bind_key="primary")
    async_session_broker = AsyncSHMSessionBroker(transport=transport, capacity=3, bind_key="primary_async")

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
    assert created_sync[-1].rolled_back is False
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
    assert created_async[-1].rolled_back is False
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
        sa_session_broker = SyncSHMSessionBroker(transport=broker_plugin.transport, bind_key="sa_engine")
        sa_session_broker.attach_to_engine(engine)

        sa_sync_config = create_sync_alchemy_config(
            connection_string="sqlite:///:memory:",
            bind_key="sa_engine",
        )
        sa_plugin = create_alchemy_plugin(sa_sync_config)
        assert isinstance(sa_plugin, SQLAlchemyPlugin)

        before_acquired = broker_plugin.transport.metrics().total_acquired
        with engine.connect() as conn:
            assert broker_plugin.transport.metrics().active_leases >= 1
            res = conn.execute(sa_mod.text("SELECT 42")).scalar()
            assert res == 42
        assert broker_plugin.transport.metrics().total_acquired > before_acquired
        assert broker_plugin.transport.metrics().active_leases == 0
        engine.dispose()


@pytest.mark.anyio
async def test_proxy_async_driver_and_provider_reclaim_async_broker_leases() -> None:
    """Verify ProxyAsyncDriver and SQLSpecAsyncProvider await async lease releases on AsyncSHMBrokerTransport."""
    cfg = await _make_async_items_config(bind_key="single_slot_async")
    async_broker = AsyncSHMBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0, acquire_timeout_ms=50))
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


@pytest.mark.anyio
async def test_proxy_sync_driver_releases_and_quarantines_async_shm_transport_synchronously() -> None:
    """Verify ProxySyncDriver releases via lease.release_sync() and rejects sync transport quarantine."""
    async_broker = AsyncSHMBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0, acquire_timeout_ms=100))
    sync_cfg = _make_sync_items_config()
    provider = SQLSpecSyncProvider(sync_cfg)
    try:
        driver = ProxySyncDriver(provider, broker=async_broker)
        lease = await async_broker.acquire(bind_key="sync_fallback")
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always", RuntimeWarning)
            driver._release_broker_lease(lease)
            assert async_broker.metrics().active_leases == 0

            bad_lease = await async_broker.acquire(bind_key="sync_quarantine")
            with pytest.raises(InterfaceError, match="AsyncSHMBrokerTransport cannot quarantine leases synchronously"):
                driver._quarantine_broker_lease(bad_lease)
            with pytest.raises(InterfaceError, match="AsyncSHMBrokerTransport cannot quarantine leases synchronously"):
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


def test_provider_has_no_sqlite3_imports_and_declares_slots() -> None:
    """Verify provider/ modules contain zero sqlite3 imports and provider classes declare __slots__."""
    provider_path = Path(inspect.getfile(SQLSpecSyncProvider))
    provider_files = sorted(provider_path.parent.glob("*.py"))
    assert len(provider_files) >= 6
    imported_modules: list[str] = []
    for module_path in provider_files:
        tree = ast.parse(module_path.read_text(encoding="utf-8"), filename=str(module_path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported_modules.extend(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module is not None:
                imported_modules.append(node.module)

    assert not any(mod == "sqlite3" or mod.startswith("sqlite3.") for mod in imported_modules)

    for cls in (_BaseSQLSpecProvider, SQLSpecSyncProvider, SQLSpecAsyncProvider):
        assert "__slots__" in cls.__dict__

    sync_provider = SQLSpecSyncProvider()
    async_provider = SQLSpecAsyncProvider()
    assert not hasattr(sync_provider, "__dict__")
    assert not hasattr(async_provider, "__dict__")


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
    sync_cfg = _make_sync_items_config()
    try:
        sync_provider = SQLSpecSyncProvider(sync_cfg)
        acq = sync_provider.handle_request(BrokerRpcRequest(request_id=1, op="acquire", slot_idx=0))
        assert acq.ok is True

        ins = sync_provider.handle_request(
            BrokerRpcRequest(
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
            BrokerRpcRequest(
                request_id=3,
                op="select",
                slot_idx=acq.slot_idx,
                generation=acq.generation,
                sql="SELECT id, name FROM items WHERE id = ?",
                params=[params[0]],
            )
        )
        assert sel.ok is True
        assert sel.rows == [{"id": params[0], "name": params[1]}]
        sync_provider.close()
    finally:
        sync_cfg.close_pool()

    async_cfg = await _make_async_items_config()
    try:
        async_provider = SQLSpecAsyncProvider(async_cfg)
        acq_async = await async_provider.handle_request(BrokerRpcRequest(request_id=10, op="acquire", slot_idx=0))
        assert acq_async.ok is True

        ins_async = await async_provider.handle_request(
            BrokerRpcRequest(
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
            BrokerRpcRequest(
                request_id=12,
                op="select",
                slot_idx=acq_async.slot_idx,
                generation=acq_async.generation,
                sql="SELECT id, name FROM items WHERE id = ?",
                params=[params[0]],
            )
        )
        assert sel_async.ok is True
        assert sel_async.rows == [{"id": params[0], "name": params[1]}]
        await async_provider.close()
    finally:
        await async_cfg.close_pool()


class _LazySyncStreamDriver(SQLiteSyncDriver):
    """SQLiteSyncDriver subclass with lazy row stream tracking for stream lifecycle tests."""

    def __init__(self, connection: Any, *, raise_on_close: bool = False) -> None:
        super().__init__(connection)
        self.yielded_count = 0
        self.closed_count = 0
        self.raise_on_close = raise_on_close

    def select_stream(self, statement: Any, /, *parameters: Any, chunk_size: int = 1000, **kwargs: Any) -> Any:
        _ = (statement, parameters, chunk_size, kwargs)
        driver = self

        class _LazyIter:
            column_types = {"id": "INTEGER", "name": "TEXT"}

            def __iter__(self) -> _LazyIter:
                return self

            def __next__(self) -> dict[str, Any]:
                if driver.yielded_count >= 5:
                    raise StopIteration
                driver.yielded_count += 1
                return {"id": driver.yielded_count, "name": f"s-{driver.yielded_count}"}

            def close(self) -> None:
                driver.closed_count += 1
                if driver.raise_on_close:
                    raise RuntimeError("close failure")

        return _LazyIter()


class _LazyAsyncStreamDriver(SQLiteAsyncDriver):
    """SQLiteAsyncDriver subclass with lazy async row stream tracking for stream lifecycle tests."""

    def __init__(self, connection: Any, *, raise_on_close: bool = False) -> None:
        super().__init__(connection)
        self.yielded_count = 0
        self.closed_count = 0
        self.raise_on_close = raise_on_close

    def select_stream(self, statement: Any, /, *parameters: Any, chunk_size: int = 1000, **kwargs: Any) -> Any:
        _ = (statement, parameters, chunk_size, kwargs)
        driver = self

        class _AsyncLazyIter:
            column_types = {"id": "INTEGER", "name": "TEXT"}

            def __aiter__(self) -> _AsyncLazyIter:
                return self

            async def __anext__(self) -> dict[str, Any]:
                if driver.yielded_count >= 5:
                    raise StopAsyncIteration
                driver.yielded_count += 1
                return {"id": driver.yielded_count, "name": f"as-{driver.yielded_count}"}

            async def aclose(self) -> None:
                driver.closed_count += 1
                if driver.raise_on_close:
                    raise RuntimeError("async close failure")

        return _AsyncLazyIter()


def test_sync_provider_stream_paging_and_error_cleanup() -> None:
    """Verify sync stream_open -> stream_fetch -> stream_close pages lazily and cleans up streams."""
    cfg = _make_sync_items_config(seed_rows=[(idx, f"row-{idx}") for idx in range(1, 6)])
    provider = SQLSpecSyncProvider(cfg)
    lazy_conn = SyncSQLiteDriver()
    lazy_driver = _LazySyncStreamDriver(lazy_conn)
    lazy_provider = SQLSpecSyncProvider(lazy_driver)
    try:
        acq = provider.handle_request(BrokerRpcRequest(request_id=1, op="acquire", slot_idx=0))
        assert acq.ok is True

        open_resp = provider.handle_request(
            BrokerRpcRequest(
                request_id=2,
                op="stream_open",
                slot_idx=acq.slot_idx,
                generation=acq.generation,
                sql="SELECT id, name FROM items ORDER BY id",
                chunk_rows=2,
            )
        )
        assert open_resp.ok is True
        assert open_resp.stream_id
        assert open_resp.has_more is True
        assert open_resp.columns == ["id", "name"]
        assert open_resp.rows == [{"id": 1, "name": "row-1"}, {"id": 2, "name": "row-2"}]
        assert open_resp.stream_id in provider.active_streams

        fetch_1 = provider.handle_request(
            BrokerRpcRequest(
                request_id=3,
                op="stream_fetch",
                slot_idx=acq.slot_idx,
                generation=acq.generation,
                stream_id=open_resp.stream_id,
                chunk_rows=2,
            )
        )
        assert fetch_1.ok is True
        assert fetch_1.has_more is True
        assert fetch_1.rows == [{"id": 3, "name": "row-3"}, {"id": 4, "name": "row-4"}]

        fetch_2 = provider.handle_request(
            BrokerRpcRequest(
                request_id=4,
                op="stream_fetch",
                slot_idx=acq.slot_idx,
                generation=acq.generation,
                stream_id=open_resp.stream_id,
                chunk_rows=2,
            )
        )
        assert fetch_2.ok is True
        assert fetch_2.has_more is False
        assert fetch_2.rows == [{"id": 5, "name": "row-5"}]
        assert open_resp.stream_id not in provider.active_streams

        fetch_after_close = provider.handle_request(
            BrokerRpcRequest(
                request_id=5,
                op="stream_fetch",
                slot_idx=acq.slot_idx,
                generation=acq.generation,
                stream_id=open_resp.stream_id,
                chunk_rows=2,
            )
        )
        assert fetch_after_close.ok is False
        assert fetch_after_close.error_type == "NotFoundError"

        lazy_acq = lazy_provider.handle_request(BrokerRpcRequest(request_id=10, op="acquire", slot_idx=0))
        lazy_open = lazy_provider.handle_request(
            BrokerRpcRequest(
                request_id=11,
                op="stream_open",
                slot_idx=lazy_acq.slot_idx,
                generation=lazy_acq.generation,
                sql="SELECT id, name FROM items",
                chunk_rows=2,
            )
        )
        assert lazy_open.ok is True
        assert lazy_open.has_more is True
        assert lazy_driver.yielded_count == 2
        assert lazy_open.rows == [{"id": 1, "name": "s-1"}, {"id": 2, "name": "s-2"}]

        lazy_close = lazy_provider.handle_request(
            BrokerRpcRequest(
                request_id=12,
                op="stream_close",
                slot_idx=lazy_acq.slot_idx,
                generation=lazy_acq.generation,
                stream_id=lazy_open.stream_id,
            )
        )
        assert lazy_close.ok is True
        assert lazy_close.has_more is False
        assert lazy_driver.closed_count == 1
        assert lazy_open.stream_id not in lazy_provider.active_streams

        lazy_fetch_closed = lazy_provider.handle_request(
            BrokerRpcRequest(
                request_id=13,
                op="stream_fetch",
                slot_idx=lazy_acq.slot_idx,
                generation=lazy_acq.generation,
                stream_id=lazy_open.stream_id,
                chunk_rows=2,
            )
        )
        assert lazy_fetch_closed.ok is False
        assert lazy_fetch_closed.error_type == "NotFoundError"
    finally:
        lazy_provider.close()
        lazy_conn.close()
        provider.close()
        cfg.close_pool()


@pytest.mark.parametrize("bad_chunk_rows", [0, -1, -10])
def test_sync_provider_stream_open_rejects_nonpositive_chunk_rows(bad_chunk_rows: int) -> None:
    """Verify stream_open with chunk_rows <= 0 fails with ValueError response."""
    cfg = _make_sync_items_config()
    provider = SQLSpecSyncProvider(cfg)
    try:
        resp = provider.handle_request(
            BrokerRpcRequest(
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
    driver = _LazySyncStreamDriver(conn, raise_on_close=True)
    provider = SQLSpecSyncProvider(driver)
    try:
        acq = provider.handle_request(BrokerRpcRequest(request_id=1, op="acquire", slot_idx=0))
        if cleanup_op == "rollback":
            provider.handle_request(
                BrokerRpcRequest(request_id=2, op="begin", slot_idx=acq.slot_idx, generation=acq.generation)
            )
        open_resp = provider.handle_request(
            BrokerRpcRequest(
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
                BrokerRpcRequest(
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


@pytest.mark.anyio
async def test_async_provider_stream_paging_and_lifecycle_cleanup() -> None:
    """Verify async stream_open, stream_fetch, stream_close, error paths, and release cleanup."""
    cfg = await _make_async_items_config(seed_rows=[(idx, f"arow-{idx}") for idx in range(1, 6)])
    provider = SQLSpecAsyncProvider(cfg)
    lazy_conn = AsyncSQLiteDriver()
    lazy_async = _LazyAsyncStreamDriver(lazy_conn)
    lazy_provider = SQLSpecAsyncProvider(lazy_async)
    try:
        acq = await provider.handle_request(BrokerRpcRequest(request_id=1, op="acquire", slot_idx=0))
        assert acq.ok is True

        bad_open = await provider.handle_request(
            BrokerRpcRequest(
                request_id=2,
                op="stream_open",
                slot_idx=acq.slot_idx,
                generation=acq.generation,
                sql="SELECT id, name FROM items",
                chunk_rows=0,
            )
        )
        assert bad_open.ok is False
        assert bad_open.error_type == "ValueError"

        open_resp = await provider.handle_request(
            BrokerRpcRequest(
                request_id=3,
                op="stream_open",
                slot_idx=acq.slot_idx,
                generation=acq.generation,
                sql="SELECT id, name FROM items ORDER BY id",
                chunk_rows=2,
            )
        )
        assert open_resp.ok is True
        assert open_resp.has_more is True
        assert open_resp.rows == [{"id": 1, "name": "arow-1"}, {"id": 2, "name": "arow-2"}]

        f1 = await provider.handle_request(
            BrokerRpcRequest(
                request_id=4,
                op="stream_fetch",
                slot_idx=acq.slot_idx,
                generation=acq.generation,
                stream_id=open_resp.stream_id,
                chunk_rows=2,
            )
        )
        assert f1.ok is True
        assert f1.has_more is True
        assert f1.rows == [{"id": 3, "name": "arow-3"}, {"id": 4, "name": "arow-4"}]

        f2 = await provider.handle_request(
            BrokerRpcRequest(
                request_id=5,
                op="stream_fetch",
                slot_idx=acq.slot_idx,
                generation=acq.generation,
                stream_id=open_resp.stream_id,
                chunk_rows=2,
            )
        )
        assert f2.ok is True
        assert f2.has_more is False
        assert f2.rows == [{"id": 5, "name": "arow-5"}]
        assert open_resp.stream_id not in provider.active_streams

        missing_fetch = await provider.handle_request(
            BrokerRpcRequest(
                request_id=6,
                op="stream_fetch",
                slot_idx=acq.slot_idx,
                generation=acq.generation,
                stream_id="unknown-stream",
                chunk_rows=2,
            )
        )
        assert missing_fetch.ok is False
        assert missing_fetch.error_type == "NotFoundError"

        lazy_acq = await lazy_provider.handle_request(BrokerRpcRequest(request_id=20, op="acquire", slot_idx=0))
        lazy_open = await lazy_provider.handle_request(
            BrokerRpcRequest(
                request_id=21,
                op="stream_open",
                slot_idx=lazy_acq.slot_idx,
                generation=lazy_acq.generation,
                sql="SELECT id, name FROM items",
                chunk_rows=2,
            )
        )
        assert lazy_open.ok is True
        assert lazy_open.has_more is True
        assert lazy_async.yielded_count == 2

        rel = await lazy_provider.handle_request(
            BrokerRpcRequest(
                request_id=22,
                op="release",
                slot_idx=lazy_acq.slot_idx,
                generation=lazy_acq.generation,
            )
        )
        assert rel.ok is True
        assert lazy_async.closed_count == 1
        assert len(lazy_provider.active_streams) == 0
    finally:
        await lazy_provider.close()
        await lazy_conn.close()
        await provider.close()
        await cfg.close_pool()


def test_proxy_drivers_inherit_dispatch_hooks_declare_slots_and_drop_driver_transition() -> None:
    """Verify proxy drivers inherit execute/execute_many/select* from SQLSpec bases and declare __slots__."""
    for cls in (ProxySyncDriver, ProxyAsyncDriver):
        assert "__slots__" in cls.__dict__
        for forbidden_override in (
            "execute",
            "execute_many",
            "select",
            "select_one",
            "select_one_or_none",
            "select_value",
            "select_value_or_none",
            "select_with_total",
            "select_stream",
        ):
            assert forbidden_override not in cls.__dict__

    proxy_path = Path(inspect.getfile(ProxySyncDriver))
    tree = ast.parse(proxy_path.read_text(encoding="utf-8"), filename=str(proxy_path))
    imported_modules = [
        node.module for node in ast.walk(tree) if isinstance(node, ast.ImportFrom) and node.module is not None
    ]
    assert "vertebra.extensions.sqlspec._driver" not in imported_modules

    sync_cfg = SQLiteSyncConfig(path=":memory:", share_pool=False)
    async_cfg = SQLiteAsyncConfig(path=":memory:", share_pool=False)
    try:
        sync_driver = ProxySyncDriver(SQLSpecSyncProvider(sync_cfg))
        async_driver = ProxyAsyncDriver(SQLSpecAsyncProvider(async_cfg))
        assert not hasattr(sync_driver, "__dict__")
        assert not hasattr(async_driver, "__dict__")
    finally:
        sync_cfg.close_pool()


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
    resp = BrokerRpcResponse(
        request_id=1,
        ok=False,
        slot_idx=2,
        generation=3,
        error_type=error_type,
        error_message="remote failure",
    )
    for raise_fn in (_raise_for_error, ProxySyncDriver._raise_for_error, ProxyAsyncDriver._raise_for_error):
        with pytest.raises(expected_cls) as exc_info:
            raise_fn(resp)
        if isinstance(exc_info.value, LeaseQuarantinedError):
            assert exc_info.value.slot_index == 2
            assert exc_info.value.generation == 3


@pytest.mark.anyio
async def test_proxy_sync_and_async_chunked_streaming_and_early_close() -> None:
    """Verify select_stream uses paged stream_open/stream_fetch RPCs and cleans up on early close or error."""
    sync_conn = SyncSQLiteDriver()
    sync_driver_upstream = _LazySyncStreamDriver(sync_conn)
    sync_provider = SQLSpecSyncProvider(sync_driver_upstream)
    sync_ops: list[str] = []

    def sync_spy(req: BrokerRpcRequest) -> BrokerRpcResponse:
        sync_ops.append(req.op)
        return sync_provider.handle_request(req)

    try:
        with ProxySyncDriver(sync_spy) as sync_driver:
            with sync_driver.select_stream("SELECT id, name FROM items", chunk_size=2, native_only=True) as stream:
                first_row = next(stream)
                assert first_row == {"id": 1, "name": "s-1"}
                assert sync_ops == ["acquire", "stream_open"]
                remaining_rows = list(stream)
                assert [r["id"] for r in remaining_rows] == [2, 3, 4, 5]
            assert sync_driver_upstream.closed_count == 1
            assert sync_ops == ["acquire", "stream_open", "stream_fetch", "stream_fetch"]
            assert len(sync_provider.active_streams) == 0

        sync_driver_upstream.yielded_count = 0
        sync_ops.clear()
        with pytest.raises(RuntimeError, match="abort stream"), ProxySyncDriver(sync_spy) as sync_driver:
            open_stream = sync_driver.select_stream("SELECT id, name FROM items", chunk_size=2)
            assert next(open_stream) == {"id": 1, "name": "s-1"}
            assert len(sync_provider.active_streams) == 1
            raise RuntimeError("abort stream")
        assert "stream_close" in sync_ops
        assert sync_driver_upstream.closed_count == 2
        assert len(sync_provider.active_streams) == 0
    finally:
        sync_provider.close()
        sync_conn.close()

    async_conn = AsyncSQLiteDriver()
    async_driver_upstream = _LazyAsyncStreamDriver(async_conn)
    async_provider = SQLSpecAsyncProvider(async_driver_upstream)
    async_ops: list[str] = []

    async def async_spy(req: BrokerRpcRequest) -> BrokerRpcResponse:
        async_ops.append(req.op)
        return await async_provider.handle_request(req)

    try:
        async with ProxyAsyncDriver(async_spy) as async_driver:
            async with async_driver.select_stream(
                "SELECT id, name FROM items", chunk_size=2, native_only=True
            ) as astream:
                collected = [row async for row in astream]
            assert [r["id"] for r in collected] == [1, 2, 3, 4, 5]
            assert async_driver_upstream.closed_count == 1
            assert async_ops == ["acquire", "stream_open", "stream_fetch", "stream_fetch"]
            assert len(async_provider.active_streams) == 0

        async_driver_upstream.yielded_count = 0
        async_ops.clear()
        with pytest.raises(RuntimeError, match="abort async stream"):
            async with ProxyAsyncDriver(async_spy) as async_driver:
                early_stream = async_driver.select_stream("SELECT id, name FROM items", chunk_size=2)
                first_async = await early_stream.__anext__()
                assert first_async == {"id": 1, "name": "as-1"}
                assert len(async_provider.active_streams) == 1
                raise RuntimeError("abort async stream")
        assert "stream_close" in async_ops
        assert async_driver_upstream.closed_count == 2
        assert len(async_provider.active_streams) == 0
    finally:
        await async_provider.close()
        await async_conn.close()


@pytest.mark.anyio
async def test_proxy_malformed_rpc_frame_raises_data_error() -> None:
    """Verify malformed msgpack broker RPC frames fail loudly with DataError / SQLSpecError."""
    sync_driver = ProxySyncDriver(lambda _payload: b"\xc1\xff\x00invalid-msgpack")
    with pytest.raises(DataError, match="Malformed broker RPC response frame"):
        sync_driver.execute("SELECT 1")

    async def bad_async_transport(_payload: bytes) -> bytes:
        return b"\xc1\xff\x00invalid-msgpack"

    async_driver = ProxyAsyncDriver(bad_async_transport)
    with pytest.raises(DataError, match="Malformed broker RPC response frame"):
        await async_driver.execute("SELECT 1")


@pytest.mark.anyio
async def test_proxy_configs_provide_connection_leasing_arg_forwarding_and_savepoints() -> None:
    """Verify ProxySyncConfig/ProxyAsyncConfig provide_connection leases via broker, forwards args, and honors savepoints."""
    broker = SyncSHMBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0))
    wrapped = SimpleNamespace(
        dialect="sqlite",
        bind_key="primary",
        provide_session=lambda *args, **kwargs: (args, kwargs),
        provide_connection=lambda *args, **kwargs: (args, kwargs),
    )

    delegating_cfg = ProxySyncConfig(wrapped)
    assert delegating_cfg.provide_session("arg1", opt=True) == (("arg1",), {"opt": True})
    assert delegating_cfg.provide_connection("arg2", opt=False) == (("arg2",), {"opt": False})

    proxied_inner = _make_sync_items_config(bind_key="primary")
    proxied_cfg = ProxySyncConfig(proxied_inner, broker=broker)
    try:
        with proxied_cfg.provide_connection("ignored_pool", worker_pid=777) as conn:
            assert broker.metrics().active_leases == 1
            assert conn.worker_pid == 777
            conn.begin()
            res = conn.execute("INSERT INTO items (id, name) VALUES (?, ?)", 1, "outer")
            assert isinstance(res, SQLResult)
            with pytest.raises(RuntimeError, match="sp rollback"), conn.transaction():
                conn.execute("INSERT INTO items (id, name) VALUES (?, ?)", 2, "inner-rolled-back")
                raise RuntimeError("sp rollback")
            with conn.transaction():
                conn.execute("INSERT INTO items (id, name) VALUES (?, ?)", 3, "inner-committed")
            conn.commit()
            assert conn.select("SELECT id, name FROM items ORDER BY id") == [
                {"id": 1, "name": "outer"},
                {"id": 3, "name": "inner-committed"},
            ]
        assert broker.metrics().active_leases == 0
    finally:
        if proxied_cfg.provider is not None:
            proxied_cfg.provider.close()
        proxied_inner.close_pool()
        broker.close()

    async_wrapped = SimpleNamespace(
        dialect="sqlite",
        bind_key="async_primary",
        provide_session=lambda *args, **kwargs: (args, kwargs),
        provide_connection=lambda *args, **kwargs: (args, kwargs),
    )
    async_delegating_cfg = ProxyAsyncConfig(async_wrapped)
    assert async_delegating_cfg.provide_session("a1", opt=True) == (("a1",), {"opt": True})
    assert async_delegating_cfg.provide_connection("a2", opt=False) == (("a2",), {"opt": False})

    async_broker = AsyncSHMBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0))
    async_proxied_inner = await _make_async_items_config(bind_key="async_primary")
    async_proxied_cfg = ProxyAsyncConfig(async_proxied_inner, broker=async_broker)
    try:
        async with async_proxied_cfg.provide_connection("ignored_pool", worker_pid=888) as aconn:
            assert async_broker.metrics().active_leases == 1
            assert aconn.worker_pid == 888
            await aconn.begin()
            ares = await aconn.execute("INSERT INTO items (id, name) VALUES (?, ?)", 10, "a-outer")
            assert isinstance(ares, SQLResult)
            with pytest.raises(RuntimeError, match="async sp rollback"):
                async with aconn.transaction():
                    await aconn.execute("INSERT INTO items (id, name) VALUES (?, ?)", 11, "a-rolled-back")
                    raise RuntimeError("async sp rollback")
            await aconn.commit()
            assert await aconn.select("SELECT id, name FROM items ORDER BY id") == [{"id": 10, "name": "a-outer"}]
            with pytest.raises(NotFoundError):
                await aconn.select_one("SELECT id, name FROM items WHERE id = ?", 999)
        assert async_broker.metrics().active_leases == 0
    finally:
        if async_proxied_cfg.provider is not None:
            await async_proxied_cfg.provider.close()
        await async_proxied_inner.close_pool()
        await async_broker.close()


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
    replica_broker = SyncSHMBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0))
    replica_inner = _make_sync_items_config(bind_key="analytics_ro", seed_rows=[(42, "from-replica")])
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

        assert "__slots__" in ProxySyncConfig.__dict__
        assert "__slots__" in ProxyAsyncConfig.__dict__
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
    response = BrokerRpcResponse(rowcount=raw_rowcount)

    def _sync_transport(_req: BrokerRpcRequest) -> BrokerRpcResponse:
        return response

    async def _async_transport(_req: BrokerRpcRequest) -> BrokerRpcResponse:
        return response

    sync_driver = ProxySyncDriver(_sync_transport)
    async_driver = ProxyAsyncDriver(_async_transport)
    cursor_with_id = SimpleNamespace(lastrowid=42)

    assert sync_driver.resolve_rowcount(response) == expected
    assert async_driver.resolve_rowcount(response) == expected
    assert sync_driver.resolve_last_inserted_id(cursor_with_id) is None
    assert async_driver.resolve_last_inserted_id(cursor_with_id) is None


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


def test_proxy_sync_config_real_lease_broker_release_and_quarantine() -> None:
    """Verify a real named LeaseBroker behind ProxySyncConfig releases healthy leases and quarantines failed ones."""
    fail_rollback = False

    class _FlakyRollbackDriver(SQLiteSyncDriver):
        def rollback(self) -> None:
            if fail_rollback:
                raise RuntimeError("dirty rollback on named broker")
            super().rollback()

    class _FlakyRollbackConfig(SQLiteSyncConfig):
        @contextmanager
        def provide_session(self, *args: Any, **kwargs: Any) -> Generator[SQLiteSyncDriver]:
            with super().provide_session(*args, **kwargs) as driver:
                yield _FlakyRollbackDriver(driver.connection, statement_config=driver.statement_config)

    shm_name = unique_shm_name("sqlspec")
    native_broker = LeaseBroker.create_named(shm_name, 2, 0)
    transport = SyncSHMBrokerTransport(
        BrokerConfig(pool_size=2, max_overflow=0, shm_name=shm_name), native=native_broker
    )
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


@pytest.mark.anyio
async def test_proxy_configs_reject_duck_typed_brokers_without_quarantine_and_accept_protocol_sources() -> None:
    """Verify ProxySyncConfig and ProxyAsyncConfig reject non-conforming brokers with TypeError."""

    class _NoQuarantineBroker:
        def acquire(self, *, bind_key: str | None = "default", worker_id: int | None = None) -> tuple[int, int]:
            _ = (bind_key, worker_id)
            return (0, 1)

        def release(self, lease_id: str) -> bool:
            _ = lease_id
            return True

    class _ProtocolSyncBroker:
        def __init__(self) -> None:
            self.acquired: int = 0
            self.quarantined: int = 0

        def acquire(self, *, bind_key: str | None = "default", worker_id: int | None = None) -> tuple[int, int]:
            _ = (bind_key, worker_id)
            self.acquired += 1
            return (0, self.acquired)

        def quarantine(self, lease: Any, /) -> None:
            _ = lease
            self.quarantined += 1

    class _ProtocolAsyncBroker:
        def __init__(self) -> None:
            self.acquired: int = 0
            self.quarantined: int = 0

        async def acquire(self, *, bind_key: str | None = "default", worker_id: int | None = None) -> tuple[int, int]:
            _ = (bind_key, worker_id)
            self.acquired += 1
            return (0, self.acquired)

        async def quarantine(self, lease: Any, /) -> None:
            _ = lease
            self.quarantined += 1

    sync_inner = SQLiteSyncConfig(path=":memory:", share_pool=False)
    async_inner = SQLiteAsyncConfig(path=":memory:", share_pool=False)
    bad_broker: Any = _NoQuarantineBroker()
    pattern = r"SyncBrokerLeaseSource.*AsyncBrokerLeaseSource"
    try:
        with pytest.raises(TypeError, match=pattern):
            ProxySyncConfig(sync_inner, broker=bad_broker)
        with pytest.raises(TypeError, match=pattern):
            ProxyAsyncConfig(async_inner, broker=bad_broker)
        with pytest.raises(TypeError, match=pattern):
            ProxySyncConfig(sync_inner, broker=cast("Any", object()))

        sync_source = _ProtocolSyncBroker()
        async_source = _ProtocolAsyncBroker()
        assert isinstance(sync_source, SyncBrokerLeaseSource)
        assert isinstance(async_source, AsyncBrokerLeaseSource)

        sync_proxy = ProxySyncConfig(sync_inner, broker=sync_source)
        async_proxy = ProxyAsyncConfig(async_inner, broker=async_source)
        try:
            with sync_proxy.provide_session() as sync_driver:
                assert sync_driver.select_value("SELECT 11") == 11
            assert sync_source.acquired == 1

            async with async_proxy.provide_session() as async_driver:
                assert await async_driver.select_value("SELECT 13") == 13
            assert async_source.acquired == 1
        finally:
            if sync_proxy.provider is not None:
                sync_proxy.provider.close()
            if async_proxy.provider is not None:
                await async_proxy.provider.close()
    finally:
        sync_inner.close_pool()
        await async_inner.close_pool()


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
