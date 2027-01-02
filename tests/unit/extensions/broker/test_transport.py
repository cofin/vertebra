"""Tests for SyncBrokerTransport, AsyncBrokerTransport, SyncSessionBroker, and DBRPC wire frames."""

import asyncio
import contextlib
import gc
import logging
import os
import subprocess
import sys
import threading
import warnings
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, Literal, cast

import pytest

from tests._support import settle
from tests.unit.shm_test_support import unique_shm_name
from vertebra import Vertebra
from vertebra._vertebra import (
    BrokerEngineRegistry,
    ConnectionFailure,
    DatabaseError,
    DataError,
    IntegrityError,
    InterfaceError,
    InternalError,
    LeaseBroker,
    NotFoundError,
    NotSupportedError,
    OperationalError,
    PoolExhaustedError,
    ProgrammingError,
    QueryCancelledError,
    SerializationFailure,
    StatementCache,
    stable_hash64,
)
from vertebra.di import DIContext, Provider
from vertebra.extensions.alchemy.broker import AsyncSessionBroker, SyncSessionBroker
from vertebra.extensions.broker import (
    DBRPC_HEADER_SIZE,
    DBRPC_VERSION,
    AsyncBrokerStream,
    AsyncBrokerTransport,
    AsyncConnectionLease,
    BrokerAttachError,
    BrokerConfig,
    BrokerEngineDiscovery,
    BrokerMetrics,
    BrokerPlugin,
    DBRPCHeader,
    DBRPCOp,
    DBRPCRequest,
    DBRPCResponse,
    LeaseQuarantinedError,
    PoolMetrics,
    SyncBrokerTransport,
    SyncConnectionLease,
)
from vertebra.extensions.broker import _stream as broker_stream_mod
from vertebra.extensions.broker import host as broker_host_mod
from vertebra.extensions.broker import transport as broker_transport_mod
from vertebra.extensions.broker.dbrpc import (
    DBRPC_HEADER_STRUCT,
    decode_dbrpc_request,
    decode_dbrpc_response,
    encode_dbrpc_request,
    encode_dbrpc_response,
)
from vertebra.extensions.broker.host import BrokerHost
from vertebra.extensions.sqlspec.provider.rpc import BrokerRPCResponse
from vertebra.framework.plugins import InitPlugin
from vertebra.server.platform import ZPagesConfig, ZPagesPlugin, ZPagesRegistry
from vertebra.telemetry.otel import DbPoolRecorder
from vertebra.utils.concurrency import SyncPool
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import decode_json, encode_msgpack_bytes

if TYPE_CHECKING:
    from collections.abc import Callable


def test_shm_broker_transport_sync_lifecycle() -> None:
    """Verify synchronous SHM transport acquire, release, and statement caching."""
    cfg = BrokerConfig(pool_size=2, max_overflow=1)
    transport = SyncBrokerTransport(cfg)

    l1 = transport.acquire(worker_id=101, bind_key="test")
    assert l1.worker_id == 101
    assert not l1.is_overflow

    l2 = transport.acquire(worker_id=102, bind_key="test")
    assert not l2.is_overflow

    l3 = transport.acquire(worker_id=103, bind_key="test")
    assert l3.is_overflow

    with pytest.raises(TimeoutError):
        transport.acquire(worker_id=104, timeout_ms=50, bind_key="test")

    assert transport.release(l1.lease_id) is True
    l4 = transport.acquire(worker_id=105, timeout_ms=500, bind_key="test")
    assert l4.worker_id == 105

    plan = transport.get_or_compile_statement(
        "postgresql",
        "SELECT 1",
        lambda sql: (sql, ()),
    )
    assert plan.compiled_sql == "SELECT 1"
    assert plan.sql_hash == stable_hash64(b"\x01SELECT 1")

    reclaimed = transport.reclaim_worker(102)
    assert reclaimed == 1
    assert transport.release(l3.lease_id) is True
    assert transport.release(l4.lease_id) is True


async def test_shm_broker_transport_async_and_cache() -> None:
    """Verify BrokerTransport async acquire, release, and prepared statement caching."""
    name = unique_shm_name("trans")
    cfg = BrokerConfig(pool_size=3, max_overflow=1, shm_name=name)
    transport = AsyncBrokerTransport(cfg)

    lease = await transport.acquire(worker_id=os.getpid(), bind_key="app")
    assert lease.worker_id == os.getpid()
    assert not lease.is_overflow

    m = transport.metrics()
    assert m.active_leases == 1

    assert await transport.release(lease.lease_id) is True
    assert transport.metrics().active_leases == 0

    compiler_calls = 0

    def compiler(sql: str) -> tuple[str, tuple[str, ...]]:
        nonlocal compiler_calls
        compiler_calls += 1
        return (f"{sql} -- compiled", ("p1", "p2"))

    plan1 = transport.get_or_compile_statement("postgresql", "SELECT $1, $2", compiler)
    assert plan1.compiled_sql == "SELECT $1, $2 -- compiled"
    assert plan1.param_names == ("p1", "p2")
    assert compiler_calls == 1

    plan2 = transport.get_or_compile_statement("postgresql", "SELECT $1, $2", compiler)
    assert plan2.compiled_sql == "SELECT $1, $2 -- compiled"
    assert plan2.param_names == ("p1", "p2")
    assert compiler_calls == 1


def test_shm_session_broker_checkout_checkin() -> None:
    """Verify SessionBroker checkout and checkin hook lifecycle."""
    name = unique_shm_name("sess")
    cfg = BrokerConfig(pool_size=2, max_overflow=1, shm_name=name)
    transport = SyncBrokerTransport(cfg)
    session_broker = SyncSessionBroker(transport=transport)

    class FakeConn:
        pass

    conn = FakeConn()
    session_broker.on_checkout(conn)
    assert transport.metrics().active_leases == 1

    session_broker.on_checkin(conn)
    assert transport.metrics().active_leases == 0


def test_broker_plugin_zpages_integration() -> None:
    """Verify BrokerPlugin registers live diagnostic metrics and partitions with ZPagesRegistry and Otel."""
    zpages = ZPagesRegistry()
    otel_recorder = DbPoolRecorder()
    cfg = BrokerConfig(pool_size=5, max_overflow=2)
    plugin = BrokerPlugin(config=cfg, zpages=zpages, otel_recorder=otel_recorder)
    plugin.on_app_init(SimpleNamespace(state={}, dependencies={}))
    assert isinstance(plugin.transport, SyncBrokerTransport)

    lease = plugin.transport.acquire(worker_id=1, bind_key="default")
    sample = plugin.snapshot_metrics()
    assert sample.active_leases == 1
    assert sample.max_capacity == 7
    assert len(otel_recorder.samples) == 1

    code, payload = zpages.handle_zpage("/debug/zpages/broker")
    assert code == 200

    data = decode_json(payload)
    assert data["status"] == "ok"
    assert data["brokers"]["default"]["active_leases"] == 1
    assert data["brokers"]["default"]["pool_size"] == 5

    plugin.transport.release(lease.lease_id)
    code, payload = zpages.handle_zpage("/debug/zpages/broker")
    data = decode_json(payload)
    assert data["brokers"]["default"]["active_leases"] == 0
    plugin.transport.close()


@pytest.mark.parametrize(
    ("state_key", "metrics_key"),
    [
        ("db_broker", "db_broker_metrics"),
        ("primary_broker", "primary_metrics"),
    ],
)
def test_broker_plugin_vertebra_app_config_persists_di_and_state(state_key: str, metrics_key: str) -> None:
    """Verify BrokerPlugin subclasses InitPlugin and persists state and DI providers onto Vertebra."""
    cfg = BrokerConfig(state_key=state_key, metrics_state_key=metrics_key)
    plugin = BrokerPlugin(config=cfg)
    assert isinstance(plugin, InitPlugin)

    try:
        app = Vertebra(plugins=[plugin])

        assert app.plugins.get(BrokerPlugin) is plugin
        assert app.state[state_key] is plugin.transport
        assert app.state[f"{state_key}_plugin"] is plugin
        if state_key == "db_broker":
            assert app.state["db_broker"] is plugin.transport
            assert app.state["db_broker_plugin"] is plugin
        else:
            assert "db_broker" not in app.state
            assert "db_broker_plugin" not in app.state
        assert isinstance(app.state[metrics_key], BrokerMetrics)

        assert state_key in app.dependencies
        assert metrics_key in app.dependencies
        assert state_key in app.dependency_registry.providers
        assert metrics_key in app.dependency_registry.providers
        assert isinstance(app.dependency_registry.providers[state_key], Provider)
        assert app.dependency_registry.providers[state_key].scope == "app"
        assert isinstance(app.dependency_registry.providers[metrics_key], Provider)
        assert app.dependency_registry.providers[metrics_key].scope == "handler"
        assert app.dependency_context is not None
        assert app.dependency_context.solve_sync(state_key) is plugin.transport
        with (
            DIContext(
                app.dependency_registry, "request", parent=app.dependency_context, allow_lazy_seeds=True
            ) as req_ctx,
            DIContext(app.dependency_registry, "handler", parent=req_ctx, allow_lazy_seeds=True) as ctx,
        ):
            assert isinstance(ctx.solve_sync(metrics_key), BrokerMetrics)
    finally:
        plugin.transport.close()


def test_broker_plugin_preserves_existing_user_dependencies() -> None:
    """Verify BrokerPlugin uses setdefault so user-defined DI providers under broker keys are preserved."""

    def custom_broker() -> str:
        return "custom-broker-instance"

    def custom_metrics() -> str:
        return "custom-metrics-snapshot"

    plugin = BrokerPlugin()
    try:
        app = Vertebra(
            dependencies={
                "db_broker": Provider(custom_broker, sync_to_thread=False),
                "db_broker_metrics": Provider(custom_metrics, sync_to_thread=False),
            },
            plugins=[plugin],
        )

        assert app.dependencies["db_broker"].fn is custom_broker
        assert app.dependencies["db_broker_metrics"].fn is custom_metrics
        assert app.dependency_registry.providers["db_broker"].fn is custom_broker
        assert app.dependency_registry.providers["db_broker_metrics"].fn is custom_metrics
        with (
            DIContext(
                app.dependency_registry, "request", parent=app.dependency_context, allow_lazy_seeds=True
            ) as req_ctx,
            DIContext(app.dependency_registry, "handler", parent=req_ctx, allow_lazy_seeds=True) as ctx,
        ):
            assert ctx.solve_sync("db_broker") == "custom-broker-instance"
            assert ctx.solve_sync("db_broker_metrics") == "custom-metrics-snapshot"
    finally:
        plugin.transport.close()


def test_broker_plugin_host_framework_attribute_state_and_zpages() -> None:
    """Verify BrokerPlugin.on_app_init supports attribute-based host state, zpages discovery, and returns host config."""
    zpages = ZPagesRegistry()
    cfg = BrokerConfig(state_key="custom_broker", metrics_state_key="custom_metrics")
    plugin = BrokerPlugin(config=cfg)
    mock_host_app = SimpleNamespace(state=SimpleNamespace(zpages=zpages), dependencies={})

    try:
        returned = plugin.on_app_init(mock_host_app)

        assert returned is mock_host_app
        assert not hasattr(mock_host_app.state, "db_broker")
        assert not hasattr(mock_host_app.state, "db_broker_plugin")
        assert mock_host_app.state.custom_broker is plugin.transport
        assert mock_host_app.state.custom_broker_plugin is plugin
        assert isinstance(mock_host_app.state.custom_metrics, BrokerMetrics)
        assert mock_host_app.dependencies["custom_broker"]() is plugin.transport
        assert isinstance(mock_host_app.dependencies["custom_metrics"](), BrokerMetrics)

        code, payload = zpages.handle_zpage("/debug/zpages/broker")
        assert code == 200
        data = decode_json(payload)
        assert data["status"] == "ok"
        assert "default" in data["brokers"]
    finally:
        plugin.transport.close()


@pytest.mark.parametrize(
    "dialect",
    [
        "postgresql",
        "mysql",
        "sqlite",
        "oracle",
        "mssql",
        "duckdb",
        "bigquery",
        "spanner",
        "spangres",
        "databricks",
        "mongodb",
    ],
)
def test_broker_dialect_tags_cover_all_supported_dialects(dialect: str) -> None:
    """Verify SyncBrokerTransport._DIALECT_TAGS maps all SQL and document dialects to distinct tags."""
    tags = SyncBrokerTransport._DIALECT_TAGS
    assert tags["postgresql"] == 1
    assert tags["postgres"] == 1
    assert tags["mysql"] == 2
    assert tags["mariadb"] == 2
    assert tags["sqlite"] == 3
    assert tags["oracle"] == 4
    assert tags["mssql"] == 5
    assert tags["sqlserver"] == 5
    assert tags["duckdb"] == 6
    assert tags["bigquery"] == 7
    assert tags["spanner"] == 8
    assert tags["spangres"] == 9
    assert tags["databricks"] == 13
    assert tags["mongodb"] == 14
    assert {7, 13}.issubset(SyncBrokerTransport._SUPPORTED_BROKER_DIALECT_TAGS)

    transport = SyncBrokerTransport(BrokerConfig())
    sql = "SELECT * FROM events WHERE tenant_id = :tenant_id"
    compiled_count = 0

    def _compile_for(target_dialect: str) -> "Callable[[str], tuple[str, tuple[str, ...]]]":
        def _inner(_raw: str) -> tuple[str, tuple[str, ...]]:
            nonlocal compiled_count
            compiled_count += 1
            return (f"compiled_{target_dialect}", ("tenant_id",))

        return _inner

    plan = transport.get_or_compile_statement(dialect, sql, _compile_for(dialect))
    assert plan.compiled_sql == f"compiled_{dialect}"
    assert plan.dialect == dialect
    assert compiled_count == 1

    cached_plan = transport.get_or_compile_statement(dialect, sql, _compile_for("unexpected"))
    assert cached_plan.compiled_sql == f"compiled_{dialect}"
    assert compiled_count == 1
    transport.close()


@pytest.mark.parametrize(
    ("module_name", "expected_tag", "dialects", "other_dialect"),
    [
        ("vertebra.db.adapters.db2._native", 15, ("db2",), "sybase"),
        ("vertebra.db.adapters.sybase._native", 16, ("sybase", "ase"), "db2"),
        ("vertebra.db.adapters.bigquery._native", 7, ("bigquery",), "databricks"),
        ("vertebra.db.adapters.databricks._native", 13, ("databricks",), "bigquery"),
    ],
)
def test_broker_engine_discovery_loads_companion_capsules(
    module_name: str,
    expected_tag: int,
    dialects: tuple[str, ...],
    other_dialect: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify companion database capsules register, skip cleanly when absent, and resolve distinct dialect tags."""
    assert module_name in BrokerEngineDiscovery.ENGINE_MODULES

    registered = BrokerEngineDiscovery.register_installed()
    assert expected_tag in registered
    assert expected_tag in BrokerEngineRegistry.registered_tags()

    monkeypatch.setattr(
        "vertebra.extensions.broker.engines.import_optional",
        lambda name: None if name == module_name else import_optional(name),
    )
    partial_registered = BrokerEngineDiscovery.register_installed()
    assert expected_tag not in partial_registered

    transport = SyncBrokerTransport(BrokerConfig())
    try:
        for dialect in dialects:
            assert SyncBrokerTransport._DIALECT_TAGS[dialect] == expected_tag
            dialect_sql = f"SELECT * FROM events_{dialect} WHERE tenant_id = :tenant_id"
            compiled_calls = 0

            def _compile_target(_raw: str, target: str = dialect) -> tuple[str, tuple[str, ...]]:
                nonlocal compiled_calls
                compiled_calls += 1
                return (f"compiled_{target}", ("tenant_id",))

            plan = transport.get_or_compile_statement(dialect, dialect_sql, _compile_target)
            assert plan.compiled_sql == f"compiled_{dialect}"
            assert compiled_calls == 1

            cached = transport.get_or_compile_statement(dialect, dialect_sql, _compile_target)
            assert cached.compiled_sql == f"compiled_{dialect}"
            assert compiled_calls == 1

        shared_sql = "SELECT * FROM shared_events WHERE tenant_id = :tenant_id"
        primary_dialect = dialects[0]
        primary_calls = 0

        def _compile_primary(_raw: str) -> tuple[str, tuple[str, ...]]:
            nonlocal primary_calls
            primary_calls += 1
            return (f"compiled_{primary_dialect}", ("tenant_id",))

        primary_plan = transport.get_or_compile_statement(primary_dialect, shared_sql, _compile_primary)
        assert primary_plan.compiled_sql == f"compiled_{primary_dialect}"
        assert primary_calls == 1

        for alias in dialects[1:]:
            alias_plan = transport.get_or_compile_statement(alias, shared_sql, _compile_primary)
            assert alias_plan.compiled_sql == f"compiled_{primary_dialect}"
            assert primary_calls == 1

        other_calls = 0

        def _compile_other(_raw: str) -> tuple[str, tuple[str, ...]]:
            nonlocal other_calls
            other_calls += 1
            return (f"compiled_{other_dialect}", ("tenant_id",))

        other_plan = transport.get_or_compile_statement(other_dialect, shared_sql, _compile_other)
        assert other_plan.compiled_sql == f"compiled_{other_dialect}"
        assert other_calls == 1
    finally:
        transport.close()


async def test_async_shm_session_broker_int_transport_and_sync_checkout_checkin() -> None:
    """Verify AsyncSessionBroker async lifecycle, InterfaceError on sync hooks, and SyncSessionBroker checkout/checkin."""
    broker = AsyncSessionBroker(2)
    assert isinstance(broker.transport, AsyncBrokerTransport)
    assert broker.capacity == 2

    assert await broker.acquire() is True
    assert broker.in_use == 1
    assert broker.transport.metrics().active_leases == 1
    await broker.release()
    assert broker.in_use == 0
    assert broker.transport.metrics().active_leases == 0

    class FakeAsyncSession:
        def __init__(self) -> None:
            self.closed = False

        async def close(self) -> None:
            self.closed = True

    created_sessions: list[FakeAsyncSession] = []

    def make_async_session() -> FakeAsyncSession:
        sess = FakeAsyncSession()
        created_sessions.append(sess)
        return sess

    async with broker.provide_session(make_async_session) as sess:
        assert sess is created_sessions[-1]
        assert broker.in_use == 1
        assert broker.transport.metrics().active_leases == 1
    assert created_sessions[-1].closed is True
    assert broker.in_use == 0
    assert broker.transport.metrics().active_leases == 0

    shm_async = AsyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0))
    async_session_broker = AsyncSessionBroker(transport=shm_async, capacity=1)

    class FakeConn:
        pass

    conn = FakeConn()
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", RuntimeWarning)
        with pytest.raises(InterfaceError):
            async_session_broker.on_checkout(conn)
        with pytest.raises(InterfaceError):
            async_session_broker.on_checkin(conn)
        assert shm_async.metrics().active_leases == 0

    runtime_warnings = [w for w in caught if issubclass(w.category, RuntimeWarning)]
    assert runtime_warnings == []

    shm_sync = SyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0))
    sync_session_broker = SyncSessionBroker(transport=shm_sync, capacity=1)
    sync_session_broker.on_checkout(conn)
    assert shm_sync.metrics().active_leases == 1
    assert sync_session_broker.in_use == 1
    sync_session_broker.on_checkin(conn)
    assert shm_sync.metrics().active_leases == 0
    assert shm_sync.metrics().total_released == 1
    assert sync_session_broker.in_use == 0


def test_sync_shm_session_broker_multithreaded_contention() -> None:
    """Verify SyncSessionBroker wakes contended threads cleanly via shared-memory transport."""
    broker = SyncSessionBroker(capacity=1)
    assert broker.acquire(timeout=1.0) is True
    assert broker.in_use == 1

    ready = threading.Event()
    acquired_in_worker: list[bool] = []

    def _worker() -> None:
        ready.set()
        ok = broker.acquire(timeout=2.0)
        acquired_in_worker.append(ok)
        if ok:
            broker.release()

    worker = threading.Thread(target=_worker, daemon=True)
    worker.start()
    assert ready.wait(timeout=1.0) is True
    broker.release()
    worker.join(timeout=2.0)

    assert acquired_in_worker == [True]
    assert broker.in_use == 0


def test_stable_hash64_cross_process_pythonhashseed_and_statement_cache() -> None:
    """Verify stable_hash64 produces identical unsigned 64-bit digests across distinct PYTHONHASHSEED processes."""
    cache_name = unique_shm_name("hseed")
    sc_owner, created = StatementCache.open_or_create_named(cache_name, capacity=16)
    assert created is True
    assert sc_owner.insert(1, b"SELECT 42", 0, b"SELECT 42", b"") is True

    script = (
        "import json\n"
        "from vertebra._vertebra import BrokerEngineRegistry, StatementCache, stable_hash64\n"
        f"sc, created = StatementCache.open_or_create_named({cache_name!r}, capacity=16)\n"
        "plan = sc.lookup(1, b'SELECT 42')\n"
        "out = {\n"
        "  'empty_b': stable_hash64(b''),\n"
        "  'empty_s': stable_hash64(''),\n"
        "  'key': stable_hash64('tenant:primary:writer'),\n"
        "  'sql': plan.sql_hash if plan is not None else -1,\n"
        "  'created': created,\n"
        "}\n"
        "print(json.dumps(out))\n"
    )
    try:
        outputs = []
        for seed in ("1", "999"):
            env = {**os.environ, "PYTHONHASHSEED": seed}
            res = subprocess.run(
                [sys.executable, "-c", script],
                check=True,
                capture_output=True,
                text=True,
                env=env,
            )
            outputs.append(decode_json(res.stdout))

        d1, d2 = outputs
        assert d1["empty_b"] == d1["empty_s"]
        assert d1["empty_b"] == d2["empty_b"]
        assert d1["key"] == d2["key"]
        assert d1["key"] >= 0
        assert d1["key"] < (1 << 64)
        assert d1["sql"] == stable_hash64(b"\x01SELECT 42")
        assert d1["sql"] == d2["sql"]
        assert d1["created"] is False
        assert d2["created"] is False
    finally:
        sc_owner.unlink()


@pytest.mark.parametrize("op", list(DBRPCOp))
def test_dbrpc_roundtrip_all_ops(op: DBRPCOp) -> None:
    """Verify DBRPCHeader, DBRPCRequest, and DBRPCResponse round-trip cleanly across all ops."""
    req = DBRPCRequest(
        version=DBRPC_VERSION,
        op=int(op),
        request_id=100 + int(op),
        lease_slot=2,
        lease_generation=7,
        sql="SELECT 1" if op is DBRPCOp.EXECUTE else None,
        params=(1, "alpha") if op is DBRPCOp.EXECUTE else None,
        savepoint="sp1" if op is DBRPCOp.SAVEPOINT else None,
        chunk_rows=64 if op is DBRPCOp.FETCH_CHUNK else 0,
    )
    raw = encode_dbrpc_request(req)
    assert len(raw) > DBRPC_HEADER_SIZE
    expected_wire = DBRPC_HEADER_STRUCT.pack(
        req.version,
        int(op),
        req.request_id,
        req.lease_slot,
        req.lease_generation,
    ) + encode_msgpack_bytes(req)
    assert raw == expected_wire
    assert raw == req.header().encode() + encode_msgpack_bytes(req)
    hdr, decoded = decode_dbrpc_request(raw)
    assert hdr == DBRPCHeader(
        version=DBRPC_VERSION,
        op=int(op),
        request_id=req.request_id,
        lease_slot=2,
        lease_generation=7,
    )
    assert decoded == req

    resp = DBRPCResponse(
        request_id=req.request_id,
        status=0,
        rowcount=1,
        columns=("id", "name"),
        rows=((1, "alpha"),),
    )
    assert decode_dbrpc_response(encode_dbrpc_response(resp)) == resp


@pytest.mark.parametrize(
    "bad_header",
    [
        b"\x02\x00\x01",
        b"\x01\x00\x01" + b"\x00" * 20,
        b"\x03\x00\x01" + b"\x00" * 20,
        b"\x02\x00\xff" + b"\x00" * 20,
    ],
)
def test_dbrpc_rejects_malformed_headers(bad_header: bytes) -> None:
    """Verify DBRPCHeader.decode rejects truncated buffers, version mismatches, and invalid ops."""
    with pytest.raises(ValueError):
        DBRPCHeader.decode(bad_header)


@pytest.mark.parametrize(
    ("version", "op"),
    [
        (DBRPC_VERSION + 1, int(DBRPCOp.EXECUTE)),
        (0, int(DBRPCOp.EXECUTE)),
        (DBRPC_VERSION, 0),
        (DBRPC_VERSION, 255),
    ],
)
def test_encode_dbrpc_request_rejects_invalid_version_or_op(version: int, op: int) -> None:
    """Verify encode_dbrpc_request rejects unsupported versions and invalid op discriminants."""
    req = DBRPCRequest(
        version=version,
        op=op,
        request_id=1,
        lease_slot=0,
        lease_generation=1,
    )
    with pytest.raises(ValueError):
        encode_dbrpc_request(req)


@pytest.mark.parametrize(
    ("hdr_slot", "hdr_gen", "body_slot", "body_gen"),
    [
        (1, 7, 2, 7),
        (1, 7, 1, 8),
        (0, 1, 9, 9),
    ],
    ids=["lease-slot-mismatch", "lease-generation-mismatch", "both-mismatch"],
)
def test_decode_dbrpc_request_rejects_lease_metadata_mismatch(
    hdr_slot: int,
    hdr_gen: int,
    body_slot: int,
    body_gen: int,
) -> None:
    """Verify decode_dbrpc_request rejects mismatched lease_slot or lease_generation between header and body."""
    body_req = DBRPCRequest(
        version=DBRPC_VERSION,
        op=int(DBRPCOp.EXECUTE),
        request_id=42,
        lease_slot=body_slot,
        lease_generation=body_gen,
        sql="SELECT 1",
    )
    mismatched_hdr = DBRPC_HEADER_STRUCT.pack(
        DBRPC_VERSION,
        int(DBRPCOp.EXECUTE),
        42,
        hdr_slot,
        hdr_gen,
    )
    frame = mismatched_hdr + encode_msgpack_bytes(body_req)
    with pytest.raises(ValueError, match="dbrpc header metadata does not match body payload"):
        decode_dbrpc_request(frame)


def test_dbrpc_struct_gc_configuration() -> None:
    """Verify cyclic-capable DBRPC frames enable GC while the flat integer header stays acyclic."""
    assert DBRPCRequest.__struct_config__.gc is True
    assert DBRPCResponse.__struct_config__.gc is True
    assert DBRPCHeader.__struct_config__.gc is False


@pytest.mark.parametrize("bind_key", [None, "writer", "default"])
async def test_deterministic_bind_keys_and_partitions(bind_key: str | None) -> None:
    """Verify bind_key=None uses 0 and partition exhaustion raises BrokerAttachError."""
    expected_hash = 0 if bind_key is None else stable_hash64(bind_key)
    sync_t = SyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0))
    lease = sync_t.acquire(bind_key=bind_key)
    active = sync_t._native.active_leases_for_worker(os.getpid())
    assert len(active) == 1
    assert sync_t.release(lease.lease_id) is True

    raw_grant = sync_t._native.acquire(os.getpid(), ttl_ns=0, timeout_ms=100, bind_key_hash=expected_hash)
    assert raw_grant is not None
    assert raw_grant.bind_key_hash == expected_hash
    assert sync_t._native.release(raw_grant.slot_index, raw_grant.generation) is True

    async_t = AsyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0))
    async_lease = await async_t.acquire(bind_key=bind_key)
    assert async_t._bind_key_hash(bind_key) == expected_hash
    await async_lease.release()

    part_t = SyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0))
    for idx in range(64):
        part_t.register_partition(f"pool-{idx}", pool_size=1, max_overflow=0)
    with pytest.raises(BrokerAttachError):
        part_t.register_partition("pool-64", pool_size=1, max_overflow=0)


@pytest.mark.parametrize("secret", [b"top-secret-bytes-999", "top-secret-str-999"])
def test_broker_config_repr_redacts_secrets(secret: bytes | str) -> None:
    """Verify BrokerConfig.__repr__ omits attach_secret plaintext while preserving socket_path."""
    cfg = BrokerConfig(socket_path="/tmp/test-vtb/broker.sock", attach_secret=secret)
    rendered = repr(cfg)
    assert "/tmp/test-vtb/broker.sock" in rendered
    assert "[REDACTED]" in rendered
    secret_text = secret.decode("utf-8") if isinstance(secret, bytes) else secret
    assert secret_text not in rendered


def test_session_pinning_transaction_lifecycle_and_two_partition_pool_metrics() -> None:
    """Verify session/tx affinity pinning and two-partition PoolMetrics summing to BrokerMetrics."""
    transport = SyncBrokerTransport(BrokerConfig(pool_size=4, max_overflow=0, acquire_timeout_ms=50))
    part_a = transport.register_partition("pool_a", pool_size=2, max_overflow=0)
    part_b = transport.register_partition("pool_b", pool_size=2, max_overflow=0)

    lease1 = transport.pin_session("sess-1", bind_key="pool_a", partition=part_a)
    lease2 = transport.pin_session("sess-1", bind_key="pool_a", partition=part_a)
    assert lease2 is lease1
    assert lease1.pinned_session_id == "sess-1"

    tx_lease = transport.begin_transaction("sess-1")
    assert tx_lease.slot_index == lease1.slot_index
    assert tx_lease.in_transaction is True

    transport.acquire(worker_id=77001, bind_key="pool_b", partition=part_b)
    mid_metrics = transport.metrics()
    assert isinstance(mid_metrics, BrokerMetrics)
    assert set(mid_metrics.pools) == {"pool_a", "pool_b"}
    assert all(isinstance(p, PoolMetrics) for p in mid_metrics.pools.values())
    assert sum(p.active_leases for p in mid_metrics.pools.values()) == mid_metrics.active_leases == 2
    assert sum(p.total_acquired for p in mid_metrics.pools.values()) == mid_metrics.total_acquired == 2

    reclaimed = transport.reclaim_worker_leases(77001)
    assert len(reclaimed) == 1
    q_metrics = transport.metrics()
    assert sum(p.quarantined for p in q_metrics.pools.values()) == q_metrics.quarantined == 1
    assert sum(p.total_quarantined for p in q_metrics.pools.values()) == q_metrics.total_quarantined == 1

    transport.dispose_quarantined(reclaimed[0].slot_index, reclaimed[0].generation)
    assert transport.commit_transaction("sess-1") is True

    end_metrics = transport.metrics()
    assert sum(p.active_leases for p in end_metrics.pools.values()) == end_metrics.active_leases == 0
    assert sum(p.quarantined for p in end_metrics.pools.values()) == end_metrics.quarantined == 0
    assert sum(p.total_released for p in end_metrics.pools.values()) == end_metrics.total_released == 1
    assert sum(p.total_disposed for p in end_metrics.pools.values()) == end_metrics.total_disposed == 1


def test_stream_dbrpc_vtbarrow_and_cancel_quarantine() -> None:
    """Verify stream_dbrpc delivers DuckDB VTBARROW results and quarantines leases on cancel."""
    BrokerEngineDiscovery.register_installed()

    transport = SyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0, acquire_timeout_ms=50))
    pool_id = BrokerEngineRegistry.open_pool(6, ":memory:", 2)
    try:
        lease_arrow = transport.acquire(worker_id=78001)
        arrow_stream = transport.stream_dbrpc(
            6,
            pool_id,
            "SELECT i, 'row-' || i AS label FROM range(0, 150) AS t(i)",
            lease=lease_arrow,
            chunk_size=128,
        )
        chunks = list(arrow_stream)
        assert len(chunks) == 2
        assert chunks[0].arrow_shm is not None and chunks[0].arrow_shm.startswith("/vtb-duckdb-")
        assert chunks[0].rowcount == 128
        assert chunks[0].has_more is True
        assert chunks[0].columns == ("i", "label")
        assert chunks[1].arrow_shm is not None and chunks[1].arrow_shm.startswith("/vtb-duckdb-")
        assert chunks[1].rowcount == 22
        assert chunks[1].has_more is False
        lease_arrow.release()

        lease_cancel = transport.acquire(worker_id=78002)
        cancel_called = []
        stream = transport.stream_dbrpc(
            6,
            pool_id,
            chunk_source=[
                DBRPCResponse(request_id=1, status=0, rows=((1,),), has_more=True),
                DBRPCResponse(request_id=1, status=0, rows=((2,),), has_more=False),
            ],
            lease=lease_cancel,
            on_cancel=lambda: cancel_called.append(True),
        )
        first = next(stream)
        assert first.rows == ((1,),)
        stream.cancel()
        assert cancel_called == [True]
        assert lease_cancel.quarantined is True
        assert transport.quarantined_count() == 1

        with pytest.raises(LeaseQuarantinedError):
            next(stream)
        with pytest.raises(LeaseQuarantinedError):
            transport.release(lease_cancel.lease_id)

        transport.dispose_quarantined(lease_cancel)
        assert transport.quarantined_count() == 0
    finally:
        BrokerEngineRegistry.close_pool(6, pool_id)


def test_execute_dbrpc_and_rollback_raise_and_quarantine_on_nonzero_status(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify non-zero DBRPC statuses raise typed DatabaseError before altering transaction state."""
    transport = SyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0))
    lease = transport.acquire(worker_id=79001)
    transport.begin_transaction(lease)

    def _fail_execute(_dialect_tag: int, _engine_pool_id: int, frame: bytes) -> bytes:
        hdr, _ = decode_dbrpc_request(frame)
        return encode_dbrpc_response(
            DBRPCResponse(
                request_id=hdr.request_id,
                status=1,
                error_class="DatabaseError",
                error_message="simulated rollback failure",
            )
        )

    monkeypatch.setattr(broker_transport_mod, "BrokerEngineRegistry", SimpleNamespace(execute=_fail_execute))

    with pytest.raises(DatabaseError, match="simulated rollback failure"):
        transport.execute_dbrpc(6, 1, DBRPCOp.EXECUTE, sql="SELECT 1", lease=lease)

    with pytest.raises(DatabaseError, match="simulated rollback failure"):
        transport.commit_transaction(lease, dialect_tag=6, engine_pool_id=1)
    assert lease.in_transaction is True
    assert lease.is_released is False

    with pytest.raises(DatabaseError, match="simulated rollback failure"):
        transport.rollback_transaction(lease, dialect_tag=6, engine_pool_id=1)
    assert lease.quarantined is True
    assert transport.quarantined_count() == 1
    transport.dispose_quarantined(lease)
    assert transport.quarantined_count() == 0


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("exc_cls", [DatabaseError, RuntimeError])
async def test_lease_release_preserves_state_on_failure_and_retries(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
    exc_cls: type[Exception],
) -> None:
    """Verify SyncConnectionLease and AsyncConnectionLease keep _released False on failure until retry succeeds."""
    transport_cls: dict[Literal["sync", "async"], type[Any]] = {
        "sync": SyncBrokerTransport,
        "async": AsyncBrokerTransport,
    }
    worker_ids: dict[Literal["sync", "async"], int] = {"sync": 81001, "async": 81002}
    transport = transport_cls[mode](BrokerConfig(pool_size=1, max_overflow=0))
    lease = await settle(mode, transport.acquire(worker_id=worker_ids[mode]))
    original_release_impl = transport._release_impl
    attempts = 0
    error_message = f"simulated {mode} release failure"

    def _flaky_release(lease_id: str) -> bool:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise exc_cls(error_message)
        return bool(original_release_impl(lease_id))

    monkeypatch.setattr(transport, "_release_impl", _flaky_release)

    with pytest.raises(exc_cls, match=error_message):
        await settle(mode, lease.release())
    released_before = lease.is_released
    assert released_before is False
    assert transport.metrics().active_leases == 1

    await settle(mode, lease.release())
    assert lease.is_released is True
    assert transport.metrics().active_leases == 0
    assert transport.metrics().total_released == 1


@pytest.mark.parametrize("exc_cls", [DatabaseError, RuntimeError])
async def test_async_lease_release_sync_preserves_state_on_failure_and_retries(
    monkeypatch: pytest.MonkeyPatch,
    exc_cls: type[Exception],
) -> None:
    """Verify AsyncConnectionLease.release_sync keeps _released False on failure until retry succeeds."""
    transport = AsyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0))
    lease = await transport.acquire(worker_id=81003)
    original_release_impl = transport._release_impl
    attempts = 0

    def _flaky_release(lease_id: str) -> bool:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise exc_cls("simulated release_sync failure")
        return original_release_impl(lease_id)

    monkeypatch.setattr(transport, "_release_impl", _flaky_release)

    with pytest.raises(exc_cls, match="simulated release_sync failure"):
        lease.release_sync()
    released_before = lease.is_released
    assert released_before is False
    assert transport.metrics().active_leases == 1

    lease.release_sync()
    assert lease.is_released is True
    assert transport.metrics().active_leases == 0
    assert transport.metrics().total_released == 1


async def test_async_lease_release_sync_uses_native_path() -> None:
    """Verify release_sync runs synchronously on SHM transport without warnings and is idempotent."""
    transport = AsyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0))
    lease = await transport.acquire(worker_id=81004)
    assert isinstance(lease, AsyncConnectionLease)

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", RuntimeWarning)
        lease.release_sync()
        lease.release_sync()

    assert [w for w in caught if issubclass(w.category, RuntimeWarning)] == []
    assert lease.is_released is True
    assert transport.metrics().active_leases == 0
    assert transport.metrics().total_released == 1


def test_broker_config_millisecond_timeouts_and_rejected_aliases() -> None:
    """Verify BrokerConfig enforces millisecond timeout fields."""
    default_cfg = BrokerConfig()
    assert default_cfg.acquire_timeout_ms == 5_000
    assert default_cfg.lease_ttl_ms == 30_000

    custom_cfg = BrokerConfig(acquire_timeout_ms=250, lease_ttl_ms=1500)
    assert custom_cfg.acquire_timeout_ms == 250
    assert custom_cfg.lease_ttl_ms == 1500

    transport = SyncBrokerTransport(custom_cfg)
    assert transport.config.acquire_timeout_ms == 250
    assert transport.config.lease_ttl_ms == 1500


async def test_async_broker_stream_multi_frame_order_and_idempotent_aclose() -> None:
    """Verify AsyncBrokerTransport.stream_dbrpc returns AsyncBrokerStream with ordered iteration and idempotent aclose."""
    transport = AsyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0, acquire_timeout_ms=100))
    lease = await transport.acquire(worker_id=82001)
    try:
        frame_1 = encode_dbrpc_response(
            DBRPCResponse(request_id=10, status=0, rowcount=1, rows=((1, "a"),), has_more=True)
        )
        frame_2 = encode_dbrpc_response(
            DBRPCResponse(request_id=10, status=0, rowcount=1, rows=((2, "b"),), has_more=True)
        )
        frame_3 = DBRPCResponse(request_id=10, status=0, rowcount=1, rows=((3, "c"),), has_more=False)

        stream = transport.stream_dbrpc(
            6,
            None,
            chunk_source=[frame_1, frame_2, frame_3],
            lease=lease,
        )
        assert isinstance(stream, AsyncBrokerStream)
        received = [chunk async for chunk in stream]
        assert [item.rows for item in received] == [((1, "a"),), ((2, "b"),), ((3, "c"),)]

        await stream.aclose()
        await stream.aclose()
        assert lease.quarantined is False

        closed_flags: list[bool] = []

        def _gen_frames() -> Any:
            try:
                yield frame_1
                yield frame_2
                yield frame_3
            finally:
                closed_flags.append(True)

        early_stream = transport.stream_dbrpc(6, None, chunk_source=_gen_frames, lease=lease)
        async with contextlib.aclosing(early_stream):
            first = await anext(early_stream)
            assert first.rows == ((1, "a"),)
        assert closed_flags == [True]
        assert lease.quarantined is False
        with pytest.raises(StopAsyncIteration):
            await anext(early_stream)

        BrokerEngineDiscovery.register_installed()
        pool_id = BrokerEngineRegistry.open_pool(6, ":memory:", 2)
        try:
            arrow_stream = transport.stream_dbrpc(
                6,
                pool_id,
                "SELECT i, 'row-' || i AS label FROM range(0, 150) AS t(i)",
                lease=lease,
                chunk_size=128,
            )
            arrow_chunks = [chunk async for chunk in arrow_stream]
            assert len(arrow_chunks) == 2
            assert arrow_chunks[0].arrow_shm is not None and arrow_chunks[0].arrow_shm.startswith("/vtb-duckdb-")
            assert arrow_chunks[0].rowcount == 128
            assert arrow_chunks[0].has_more is True
            assert arrow_chunks[0].columns == ("i", "label")
            assert arrow_chunks[1].arrow_shm is not None and arrow_chunks[1].arrow_shm.startswith("/vtb-duckdb-")
            assert arrow_chunks[1].rowcount == 22
            assert arrow_chunks[1].has_more is False

            cancel_lease = await transport.acquire(worker_id=82002)
            cancel_called: list[bool] = []
            cancel_stream = transport.stream_dbrpc(
                6,
                pool_id,
                chunk_source=[frame_1, frame_2],
                lease=cancel_lease,
                on_cancel=lambda: cancel_called.append(True),
            )
            first_item = await anext(cancel_stream)
            assert first_item.rows == ((1, "a"),)
            await cancel_stream.cancel()
            assert cancel_called == [True]
            assert cancel_lease.quarantined is True
            with pytest.raises(LeaseQuarantinedError):
                await anext(cancel_stream)
            await transport.dispose_quarantined(cancel_lease)
        finally:
            BrokerEngineRegistry.close_pool(6, pool_id)
    finally:
        await lease.release()
        await transport.close()


@pytest.mark.parametrize(
    "corrupt_frame",
    [
        b"",
        b"\x99\x01",
        b"corrupt-dbrpc-frame",
        b"\x00",
    ],
)
async def test_broker_streams_raise_data_error_on_malformed_dbrpc_frames(corrupt_frame: bytes) -> None:
    """Verify both SyncBrokerStream and AsyncBrokerStream fail closed with DataError on malformed DBRPC frames."""
    sync_transport = SyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0))
    sync_stream = sync_transport.stream_dbrpc(6, None, chunk_source=[corrupt_frame])
    try:
        with pytest.raises(DataError):
            next(sync_stream)
    finally:
        sync_stream.close()
        sync_transport.close()

    async_transport = AsyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0))
    async_stream = async_transport.stream_dbrpc(6, None, chunk_source=[corrupt_frame])
    try:
        with pytest.raises(DataError):
            await anext(async_stream)
    finally:
        await async_stream.aclose()
        await async_transport.close()


@pytest.mark.parametrize("method_name", ["acquire_sync", "release_sync", "quarantine_sync", "close_sync"])
def test_async_shm_broker_transport_removes_sync_methods(method_name: str) -> None:
    """Verify AsyncBrokerTransport exposes no public *_sync methods."""
    assert hasattr(AsyncBrokerTransport, method_name) is False
    transport = AsyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0))
    assert hasattr(transport, method_name) is False


async def test_async_shm_broker_transport_offloads_shm_ops_and_pins_sessions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify non-blocking async SHM helpers run directly without SyncPool while reclaim offloads cleanly."""
    transport = AsyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0, acquire_timeout_ms=100))
    try:
        pool_calls: list[Any] = []
        real_pool = SyncPool.default()

        class _SpyPool:
            async def submit_async(self, fn: Any, *args: Any, **kwargs: Any) -> Any:
                pool_calls.append(fn)
                return await real_pool.submit_async(fn, *args, **kwargs)

        spy_pool = _SpyPool()

        class _SpySyncPool:
            @staticmethod
            def default() -> _SpyPool:
                return spy_pool

        monkeypatch.setattr(broker_transport_mod, "SyncPool", _SpySyncPool)

        pinned = await transport.pin_session("sess-async", bind_key="sess-async")
        assert await transport.get_pinned_session("sess-async") is pinned
        unpinned = await transport.unpin_session("sess-async")
        assert unpinned is pinned
        assert await transport.get_pinned_session("sess-async") is None
        assert await transport.unpin_session("sess-async") is None

        msg = await transport.publish("events", b"payload", lease_id=pinned.lease_id)
        assert msg.payload == b"payload"
        drained = await transport.drain_channel("events")
        assert len(drained) == 1
        assert await transport.drain_all_channels() == []
        assert pool_calls == []

        assert await transport.release(pinned.lease_id) is True

        q_lease = await transport.acquire(worker_id=83001)
        await transport.quarantine(q_lease)
        assert transport.quarantined_count() == 1
        await transport.dispose_quarantined(q_lease)
        assert transport.quarantined_count() == 0

        entered = threading.Event()
        release_gate = threading.Event()
        original_reclaim = transport._reclaim_worker_leases_impl

        def _gated_reclaim(worker_pid: int) -> Any:
            entered.set()
            assert release_gate.wait(timeout=2.0)
            return original_reclaim(worker_pid)

        monkeypatch.setattr(transport, "_reclaim_worker_leases_impl", _gated_reclaim)
        heartbeat_ticks = 0

        async def _heartbeat() -> None:
            nonlocal heartbeat_ticks
            while not release_gate.is_set():
                heartbeat_ticks += 1
                if entered.is_set() and heartbeat_ticks >= 3:
                    release_gate.set()
                await asyncio.sleep(0)

        r_lease = await transport.acquire(worker_id=83002)
        hb_task = asyncio.create_task(_heartbeat())
        reclaimed = await transport.reclaim_worker_leases(83002)
        await hb_task
        assert heartbeat_ticks >= 3
        assert len(reclaimed) == 1
        assert r_lease.quarantined is True
        await transport.dispose_quarantined(reclaimed[0].slot_index, reclaimed[0].generation)
    finally:
        await transport.close()


@pytest.mark.parametrize("broker_first", [True, False], ids=["broker-then-zpages", "zpages-then-broker"])
async def test_broker_plugin_and_zpages_plugin_order_independent_composition(broker_first: bool) -> None:
    """BrokerPlugin and ZPagesPlugin register TypeDependency providers and wire /brokerz in either plugin order."""
    broker_plugin = BrokerPlugin(BrokerConfig(pool_size=2, max_overflow=1))
    zpages_plugin = ZPagesPlugin(ZPagesConfig(service_name="broker-svc", discover_platform_adapters=False))
    plugins = [broker_plugin, zpages_plugin] if broker_first else [zpages_plugin, broker_plugin]
    app = Vertebra(plugins=plugins)

    assert app.dependency_context is not None
    assert app.dependency_context.solve_sync(BrokerConfig) is broker_plugin.config
    assert app.dependency_context.solve_sync(SyncBrokerTransport) is broker_plugin.transport
    assert app.dependency_context.solve_sync(ZPagesRegistry) is zpages_plugin.registry

    assert isinstance(broker_plugin.transport, SyncBrokerTransport)
    lease = broker_plugin.transport.acquire(worker_id=91001, partition=broker_plugin.partition_id)
    try:
        brokerz_status, brokerz_raw = zpages_plugin.registry.handle_zpage("/brokerz")
        assert brokerz_status == 200
        brokerz_doc = decode_json(brokerz_raw)
        assert brokerz_doc["status"] == "ok"
        assert brokerz_doc["brokers"]["default"]["active_leases"] == 1
        assert broker_plugin.zpages is zpages_plugin.registry
    finally:
        lease.release()
        await app.shutdown()


@pytest.mark.parametrize("bad_dialect", ["unknown", "", "redis", "nonexistent_sql"])
def test_get_or_compile_statement_rejects_unknown_dialect(bad_dialect: str) -> None:
    """Verify get_or_compile_statement raises ValueError for unsupported dialects without caching under tag 0."""
    transport = SyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0))
    compiled_calls = 0

    def _compile(sql: str) -> tuple[str, tuple[str, ...]]:
        nonlocal compiled_calls
        compiled_calls += 1
        return (sql, ())

    try:
        with pytest.raises(ValueError, match="unsupported broker statement dialect"):
            transport.get_or_compile_statement(bad_dialect, "SELECT 1", _compile)
        assert compiled_calls == 0
        assert transport.metrics().statement_cache_misses == 0
        assert transport._stmt_cache.lookup(0, b"SELECT 1") is None

        upper_plan = transport.get_or_compile_statement("PostgreSQL", "SELECT 1", _compile)
        assert upper_plan.sql_hash == stable_hash64(b"\x01SELECT 1")
        assert compiled_calls == 1

        cached_plan = transport.get_or_compile_statement("postgresql", "SELECT 1", _compile)
        assert cached_plan.sql_hash == upper_plan.sql_hash
        assert compiled_calls == 1
    finally:
        transport.close()


async def test_broker_streams_emit_close_once_for_started_native_streams_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify SyncBrokerStream.close and AsyncBrokerStream.aclose emit DBRPCOp.CLOSE once only for started non-cancelled streams."""
    BrokerEngineDiscovery.register_installed()
    real_execute = BrokerEngineRegistry.execute
    recorded_close_ops: list[tuple[int, int, DBRPCHeader, DBRPCRequest]] = []
    recorded_cancel_ops: list[int] = []

    def _spy_execute(dialect_tag: int, engine_pool_id: int, frame: bytes) -> bytes:
        hdr, req = decode_dbrpc_request(frame)
        if hdr.op == int(DBRPCOp.CLOSE):
            recorded_close_ops.append((dialect_tag, engine_pool_id, hdr, req))
        elif hdr.op == int(DBRPCOp.CANCEL):
            recorded_cancel_ops.append(hdr.request_id)
        return real_execute(dialect_tag, engine_pool_id, frame)

    monkeypatch.setattr(broker_stream_mod, "BrokerEngineRegistry", SimpleNamespace(execute=_spy_execute))

    pool_id = BrokerEngineRegistry.open_pool(6, ":memory:", 2)
    sync_close_pool_id = BrokerEngineRegistry.open_pool(6, ":memory:", 2)
    async_close_pool_id = BrokerEngineRegistry.open_pool(6, ":memory:", 2)
    sync_transport = SyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0))
    async_transport = AsyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0))
    try:
        sync_lease = sync_transport.acquire(worker_id=92001)
        sync_stream = sync_transport.stream_dbrpc(
            6,
            sync_close_pool_id,
            "SELECT i FROM range(0, 5) AS t(i)",
            lease=sync_lease,
            chunk_size=2,
        )
        first_sync = next(sync_stream)
        assert first_sync.status == 0
        assert first_sync.rowcount == 2
        assert first_sync.has_more is True
        sync_stream.close()
        sync_stream.close()
        assert len(recorded_close_ops) == 1
        assert recorded_close_ops[0][0] == 6
        assert recorded_close_ops[0][1] == sync_close_pool_id
        assert recorded_close_ops[0][2].lease_slot == sync_lease.slot_index
        assert recorded_close_ops[0][2].lease_generation == sync_lease.generation
        assert recorded_close_ops[0][2].op == int(DBRPCOp.CLOSE)

        unstarted_sync = sync_transport.stream_dbrpc(6, pool_id, "SELECT 1", lease=sync_lease)
        unstarted_sync.close()
        assert len(recorded_close_ops) == 1

        chunk_only_sync = sync_transport.stream_dbrpc(
            6,
            None,
            chunk_source=[DBRPCResponse(request_id=1, status=0, rows=((1,),))],
            lease=sync_lease,
        )
        assert next(chunk_only_sync).rows == ((1,),)
        chunk_only_sync.close()
        assert len(recorded_close_ops) == 1

        cancelled_sync = sync_transport.stream_dbrpc(
            6,
            pool_id,
            "SELECT i FROM range(0, 5) AS t(i)",
            lease=sync_lease,
            chunk_size=2,
        )
        next(cancelled_sync)
        cancelled_sync.cancel()
        cancelled_sync.close()
        assert len(recorded_cancel_ops) == 1
        assert len(recorded_close_ops) == 1
        sync_transport.dispose_quarantined(sync_lease)

        async_lease = await async_transport.acquire(worker_id=92002)
        async_stream = async_transport.stream_dbrpc(
            6,
            async_close_pool_id,
            "SELECT i FROM range(0, 5) AS t(i)",
            lease=async_lease,
            chunk_size=2,
        )
        first_async = await anext(async_stream)
        assert first_async.status == 0
        assert first_async.rowcount == 2
        assert first_async.has_more is True
        await async_stream.aclose()
        await async_stream.aclose()
        assert len(recorded_close_ops) == 2
        assert recorded_close_ops[1][1] == async_close_pool_id
        assert recorded_close_ops[1][2].lease_slot == async_lease.slot_index
        assert recorded_close_ops[1][2].lease_generation == async_lease.generation

        unstarted_async = async_transport.stream_dbrpc(6, pool_id, "SELECT 1", lease=async_lease)
        await unstarted_async.aclose()
        assert len(recorded_close_ops) == 2

        chunk_only_async = async_transport.stream_dbrpc(
            6,
            None,
            chunk_source=[DBRPCResponse(request_id=2, status=0, rows=((2,),))],
            lease=async_lease,
        )
        assert (await anext(chunk_only_async)).rows == ((2,),)
        await chunk_only_async.aclose()
        assert len(recorded_close_ops) == 2

        cancelled_async = async_transport.stream_dbrpc(
            6,
            pool_id,
            "SELECT i FROM range(0, 5) AS t(i)",
            lease=async_lease,
            chunk_size=2,
        )
        await anext(cancelled_async)
        await cancelled_async.cancel()
        await cancelled_async.aclose()
        assert len(recorded_cancel_ops) == 2
        assert len(recorded_close_ops) == 2
        await async_transport.dispose_quarantined(async_lease)
    finally:
        BrokerEngineRegistry.close_pool(6, pool_id)
        BrokerEngineRegistry.close_pool(6, sync_close_pool_id)
        BrokerEngineRegistry.close_pool(6, async_close_pool_id)
        sync_transport.close()
        await async_transport.close()


@pytest.mark.parametrize(
    ("first_key", "second_key"),
    [
        ("db_broker", "analytics_broker"),
        ("primary_broker", "analytics_broker"),
        ("primary_broker", "db_broker"),
    ],
)
async def test_broker_plugin_multiple_instances_preserve_distinct_state_keys(
    first_key: str,
    second_key: str,
) -> None:
    """Verify multiple BrokerPlugin instances isolate state and plugin keys without overwriting each other."""
    first_metrics = f"{first_key}_metrics"
    second_metrics = f"{second_key}_metrics"
    first_plugin = BrokerPlugin(
        BrokerConfig(pool_size=2, max_overflow=0, state_key=first_key, metrics_state_key=first_metrics),
        name="primary",
    )
    second_plugin = BrokerPlugin(
        BrokerConfig(pool_size=2, max_overflow=0, state_key=second_key, metrics_state_key=second_metrics),
        name="analytics",
    )
    app = Vertebra(plugins=[first_plugin, second_plugin])
    try:
        assert app.state[first_key] is first_plugin.transport
        assert app.state[f"{first_key}_plugin"] is first_plugin
        assert app.state[second_key] is second_plugin.transport
        assert app.state[f"{second_key}_plugin"] is second_plugin
        assert isinstance(app.state[first_metrics], BrokerMetrics)
        assert isinstance(app.state[second_metrics], BrokerMetrics)
        if "db_broker" not in (first_key, second_key):
            assert "db_broker" not in app.state
            assert "db_broker_plugin" not in app.state

        host_app = SimpleNamespace(state=SimpleNamespace(), dependencies={})
        first_plugin.on_app_init(host_app)
        second_plugin.on_app_init(host_app)
        assert getattr(host_app.state, first_key) is first_plugin.transport
        assert getattr(host_app.state, f"{first_key}_plugin") is first_plugin
        assert getattr(host_app.state, second_key) is second_plugin.transport
        assert getattr(host_app.state, f"{second_key}_plugin") is second_plugin
        if "db_broker" not in (first_key, second_key):
            assert not hasattr(host_app.state, "db_broker")
            assert not hasattr(host_app.state, "db_broker_plugin")
    finally:
        await app.shutdown()


@pytest.mark.parametrize("async_mode", [False, True], ids=["sync-plugin", "async-plugin"])
async def test_broker_plugin_on_shutdown_unlinks_owned_and_closes_transport(async_mode: bool) -> None:
    """Verify BrokerPlugin registers on_shutdown cleanup that unlinks owned segments and closes transports."""
    shm_name = unique_shm_name("plugshut")
    owner_plugin = BrokerPlugin(
        BrokerConfig(pool_size=2, max_overflow=0, shm_name=shm_name),
        name="owner",
        async_mode=async_mode,
    )
    owner_app = Vertebra(plugins=[owner_plugin])
    assert owner_plugin.transport.created is True
    assert len(owner_app._shutdown_hooks) >= 1

    worker_plugin = BrokerPlugin(
        BrokerConfig(pool_size=2, max_overflow=0, shm_name=shm_name, role="worker"),
        name="worker",
        async_mode=async_mode,
    )
    worker_app = Vertebra(plugins=[worker_plugin])
    assert worker_plugin.transport.created is False

    owner_lease = (
        await owner_plugin.transport.acquire(worker_id=95001)
        if isinstance(owner_plugin.transport, AsyncBrokerTransport)
        else owner_plugin.transport.acquire(worker_id=95001)
    )
    assert owner_lease.lease_id in owner_plugin.transport._active_leases

    await worker_app.shutdown()
    assert worker_plugin.transport._closed is True
    assert worker_plugin.transport._active_leases == {}
    assert worker_plugin.transport._pinned_sessions == {}
    assert owner_plugin.transport.unlink() is True

    owner_app2 = Vertebra(
        plugins=[
            BrokerPlugin(
                BrokerConfig(pool_size=2, max_overflow=0, shm_name=unique_shm_name("plugown")),
                name="owned",
                async_mode=async_mode,
            )
        ]
    )
    owned_transport = owner_app2.state["db_broker"]
    await owner_app2.shutdown()
    assert owned_transport._closed is True
    assert owned_transport.unlink() is False
    await owner_app.shutdown()
    assert owner_plugin.transport._closed is True
    assert owner_plugin.transport._active_leases == {}


async def test_sync_and_async_broker_transport_close_cleanup_and_idempotency() -> None:
    """Verify SyncBrokerTransport.close and AsyncBrokerTransport.aclose cancel watchers, clear state, and tolerate pre-unlink."""
    sync_name = unique_shm_name("synccls")
    sync_transport = SyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0, shm_name=sync_name))
    sync_lease = sync_transport.pin_session("sync-sess", bind_key="sync-sess")
    assert sync_lease.lease_id in sync_transport._active_leases
    assert "sync-sess" in sync_transport._pinned_sessions
    assert sync_transport.unlink() is True
    sync_transport.close()
    sync_transport.close()
    assert sync_transport._closed is True
    assert sync_transport._active_leases == {}
    assert sync_transport._pinned_sessions == {}

    async_name = unique_shm_name("asynccls")
    async_transport = AsyncBrokerTransport(
        BrokerConfig(pool_size=1, max_overflow=0, acquire_timeout_ms=5000, shm_name=async_name)
    )
    held = await async_transport.pin_session("async-sess", bind_key="async-sess")
    assert held.lease_id in async_transport._active_leases
    assert "async-sess" in async_transport._pinned_sessions

    waiter_task = asyncio.create_task(async_transport.acquire(worker_id=95010, timeout_ms=5000))
    has_waiter = False
    for _ in range(100):
        with async_transport._waiter_lock:
            has_waiter = any(
                bool(q.waiters) and q.watcher_task is not None
                for lq in async_transport._waiter_queues.values()
                for q in lq.values()
            )
        if has_waiter:
            break
        await asyncio.sleep(0.005)
    assert has_waiter is True

    with async_transport._waiter_lock:
        watcher_tasks = [
            q.watcher_task
            for lq in async_transport._waiter_queues.values()
            for q in lq.values()
            if q.watcher_task is not None
        ]
    assert len(watcher_tasks) == 1

    await async_transport.aclose()
    await async_transport.aclose()
    await async_transport.close()

    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(waiter_task, timeout=1.0)
    assert watcher_tasks[0].done() is True
    assert async_transport._closed is True
    assert async_transport._active_leases == {}
    assert async_transport._pinned_sessions == {}
    assert len(async_transport._waiter_queues) == 0
    assert async_transport.unlink() is False


@pytest.mark.parametrize(
    ("max_partitions", "max_tracked_segments"),
    [
        (0, None),
        (-1, None),
        (4097, None),
        (64, 0),
        (64, -1),
        (64, 4097),
    ],
)
def test_broker_config_partition_and_tracked_segment_bounds_validation(
    max_partitions: int,
    max_tracked_segments: int | None,
) -> None:
    """Verify BrokerConfig rejects out-of-range max_partitions and max_tracked_segments."""
    with pytest.raises(ValueError):
        BrokerConfig(max_partitions=max_partitions, max_tracked_segments=max_tracked_segments)


@pytest.mark.parametrize(
    ("max_partitions", "max_tracked_segments"),
    [
        (1, 1),
        (4096, 4096),
    ],
)
def test_broker_config_accepts_partition_and_tracked_segment_boundaries(
    max_partitions: int,
    max_tracked_segments: int,
) -> None:
    """Verify BrokerConfig accepts inclusive lower and upper bounds for partitions and tracked segments."""
    cfg = BrokerConfig(max_partitions=max_partitions, max_tracked_segments=max_tracked_segments)
    assert cfg.max_partitions == max_partitions
    assert cfg.max_tracked_segments == max_tracked_segments


@pytest.mark.parametrize("max_partitions", [4, 96])
@pytest.mark.parametrize("named", [False, True], ids=["anonymous", "named"])
def test_broker_transport_enforces_configured_partition_cap(max_partitions: int, named: bool) -> None:
    """Verify SyncBrokerTransport forwards max_partitions and enforces the configured cap."""
    shm_name = unique_shm_name(f"p{max_partitions}") if named else None
    transport = SyncBrokerTransport(
        BrokerConfig(pool_size=2, max_overflow=0, max_partitions=max_partitions, shm_name=shm_name)
    )
    worker: SyncBrokerTransport | None = None
    try:
        assert transport._native.max_partitions == max_partitions
        for idx in range(max_partitions):
            transport.register_partition(f"pool-{idx}", pool_size=1, max_overflow=0)
        with pytest.raises(BrokerAttachError):
            transport.register_partition(f"pool-{max_partitions}", pool_size=1, max_overflow=0)

        if shm_name is not None:
            worker = SyncBrokerTransport(
                BrokerConfig(
                    pool_size=2,
                    max_overflow=0,
                    max_partitions=max_partitions,
                    shm_name=shm_name,
                    role="worker",
                )
            )
            assert worker.created is False
            assert worker._native.max_partitions == max_partitions
    finally:
        if worker is not None:
            worker.close()
        if shm_name is not None:
            transport.unlink()
        transport.close()


@pytest.mark.parametrize("max_tracked_segments", [16, 128])
@pytest.mark.parametrize("named", [False, True], ids=["anonymous", "named"])
def test_broker_transport_forwards_max_tracked_segments(max_tracked_segments: int, named: bool) -> None:
    """Verify SyncBrokerTransport forwards max_tracked_segments to LeaseBroker."""
    prev_tracked = LeaseBroker.max_tracked_segments()
    shm_name = unique_shm_name(f"tr{max_tracked_segments}") if named else None
    transport = SyncBrokerTransport(
        BrokerConfig(
            pool_size=2,
            max_overflow=0,
            max_partitions=8,
            max_tracked_segments=max_tracked_segments,
            shm_name=shm_name,
        )
    )
    try:
        assert LeaseBroker.max_tracked_segments() == max_tracked_segments
    finally:
        if shm_name is not None:
            transport.unlink()
        transport.close()
        LeaseBroker(pool_size=1, max_overflow=0, max_tracked_segments=prev_tracked)


def test_dbrpc_v2_hex_fixtures_and_strict_validation() -> None:
    """Verify exact v2 hex fixtures, strict array length prefix checks, SQLSTATE, and correlation."""
    req = DBRPCRequest(
        version=2,
        op=int(DBRPCOp.EXECUTE),
        request_id=42,
        lease_slot=0,
        lease_generation=1,
        sql="SELECT ?",
        params=(7,),
        savepoint=None,
        chunk_rows=0,
        named_params=None,
    )
    raw_req = encode_dbrpc_request(req)
    assert raw_req[:DBRPC_HEADER_SIZE].hex() == "0200012a00000000000000000000000100000000000000"
    assert raw_req[DBRPC_HEADER_SIZE:].hex() == "9a02012a0001a853454c454354203f9107c000c0"

    resp = DBRPCResponse(request_id=42, status=0, rowcount=1)
    raw_resp = encode_dbrpc_response(resp)
    assert raw_resp.hex() == "9c2a0001c0c0c0c0c0c002c2c0"
    assert decode_dbrpc_response(raw_resp, expected_request_id=42) == resp

    with pytest.raises(ValueError, match="request_id mismatch"):
        decode_dbrpc_response(raw_resp, expected_request_id=43)

    with pytest.raises(ValueError, match="both params and named_params"):
        DBRPCRequest(
            version=2,
            op=int(DBRPCOp.EXECUTE),
            request_id=1,
            lease_slot=0,
            lease_generation=1,
            params=(),
            named_params={},
        )

    named_req = DBRPCRequest(
        version=2,
        op=int(DBRPCOp.EXECUTE),
        request_id=9,
        lease_slot=1,
        lease_generation=2,
        sql="SELECT :clé",
        named_params={"clé": "värde", "num": 5},
    )
    _, decoded_named = decode_dbrpc_request(encode_dbrpc_request(named_req))
    assert decoded_named == named_req

    v1_nine_elem_req = raw_req[:DBRPC_HEADER_SIZE] + encode_msgpack_bytes([2, 1, 42, 0, 1, "SELECT ?", [7], None, 0])
    with pytest.raises(ValueError, match="10-element"):
        decode_dbrpc_request(v1_nine_elem_req)

    v1_nine_elem_resp = encode_msgpack_bytes([42, 0, 1, None, None, None, None, None, None])
    with pytest.raises(ValueError, match="12-element"):
        decode_dbrpc_response(v1_nine_elem_resp)

    map_resp = encode_msgpack_bytes({"request_id": 42, "status": 0})
    with pytest.raises(ValueError, match="12-element"):
        decode_dbrpc_response(map_resp)

    old_ver_resp = encode_msgpack_bytes([42, 0, 1, None, None, None, None, None, None, 1, False, None])
    with pytest.raises(ValueError, match="unsupported dbrpc response version"):
        decode_dbrpc_response(old_ver_resp)

    for bad_state in ("2350", "235055", "2350a", "23-05", ""):
        bad_resp = encode_msgpack_bytes(
            [42, 1, -1, None, None, None, None, "IntegrityError", "dup", 2, False, bad_state]
        )
        with pytest.raises(ValueError, match="malformed dbrpc sqlstate"):
            decode_dbrpc_response(bad_resp)


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_execute_dbrpc_named_params_typed_errors_and_dialect_validation(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify named parameter preservation, all 12 native error classes, unknown fallback, and dialect fail-fast."""
    captured: list[DBRPCRequest] = []
    next_reply: list[bytes] = []

    def _fake_execute(_dialect_tag: int, _engine_pool_id: int, frame: bytes) -> bytes:
        hdr, req = decode_dbrpc_request(frame)
        captured.append(req)
        if next_reply:
            return next_reply.pop(0)
        return encode_dbrpc_response(
            DBRPCResponse(request_id=hdr.request_id, status=0, rowcount=1, rows=((req.named_params or req.params,),))
        )

    monkeypatch.setattr(broker_transport_mod, "BrokerEngineRegistry", SimpleNamespace(execute=_fake_execute))

    transport_cls: dict[Literal["sync", "async"], type[Any]] = {
        "sync": SyncBrokerTransport,
        "async": AsyncBrokerTransport,
    }
    transport = transport_cls[mode](BrokerConfig(pool_size=2, max_overflow=0))
    lease = await settle(mode, transport.acquire(worker_id=42001))
    try:
        await settle(
            mode,
            transport.execute_dbrpc(
                3,
                1,
                DBRPCOp.EXECUTE,
                sql="SELECT :z, :a",
                params={"z": 2, "a": 1},
                lease=lease,
            ),
        )
        assert captured[0].params is None
        assert captured[0].named_params == {"z": 2, "a": 1}

        await settle(
            mode,
            transport.execute_dbrpc(3, 1, DBRPCOp.EXECUTE, sql="SELECT ?, ?", params=(10, 20), lease=lease),
        )
        assert captured[1].params == (10, 20)
        assert captured[1].named_params is None

        await settle(
            mode,
            transport.execute_dbrpc(3, 1, DBRPCOp.EXECUTE, sql="SELECT 1", params={}, lease=lease),
        )
        assert captured[2].params is None
        assert captured[2].named_params == {}

        for bad_tag in (8, 9, 14, 0, -1, True):
            before_count = len(captured)
            with pytest.raises(NotSupportedError):
                await settle(
                    mode,
                    transport.execute_dbrpc(bad_tag, 1, DBRPCOp.EXECUTE, sql="SELECT 1", lease=lease),
                )
            assert len(captured) == before_count

        error_cases: list[tuple[str, type[DatabaseError], str | None]] = [
            ("DataError", DataError, "22003"),
            ("IntegrityError", IntegrityError, "23505"),
            ("OperationalError", OperationalError, "08006"),
            ("ProgrammingError", ProgrammingError, "42601"),
            ("InterfaceError", InterfaceError, None),
            ("NotSupportedError", NotSupportedError, "0A000"),
            ("QueryCancelledError", QueryCancelledError, "57014"),
            ("SerializationFailure", SerializationFailure, "40001"),
            ("ConnectionFailure", ConnectionFailure, "08001"),
            ("PoolExhaustedError", PoolExhaustedError, None),
            ("InternalError", InternalError, "XX000"),
            ("NotFoundError", NotFoundError, None),
            ("UnknownVendorError", DatabaseError, "99999"),
        ]
        for err_name, expected_cls, sqlstate in error_cases:

            def _make_err(
                _tag: int,
                _pool: int,
                frame: bytes,
                _name: str = err_name,
                _state: str | None = sqlstate,
            ) -> bytes:
                hdr, _ = decode_dbrpc_request(frame)
                return encode_dbrpc_response(
                    DBRPCResponse(
                        request_id=hdr.request_id,
                        status=1,
                        error_class=_name,
                        error_message=f"boom {_name}",
                        sqlstate=_state,
                    )
                )

            monkeypatch.setattr(broker_transport_mod, "BrokerEngineRegistry", SimpleNamespace(execute=_make_err))
            with pytest.raises(expected_cls, match=f"boom {err_name}") as exc_info:
                await settle(mode, transport.execute_dbrpc(3, 1, DBRPCOp.EXECUTE, sql="SELECT 1", lease=lease))
            assert exc_info.value.sqlstate == sqlstate

        def _wrong_id_ok(_tag: int, _pool: int, frame: bytes) -> bytes:
            hdr, _ = decode_dbrpc_request(frame)
            return encode_dbrpc_response(DBRPCResponse(request_id=hdr.request_id + 99, status=0, rowcount=1))

        monkeypatch.setattr(broker_transport_mod, "BrokerEngineRegistry", SimpleNamespace(execute=_wrong_id_ok))
        with pytest.raises(DataError, match="request_id mismatch"):
            await settle(mode, transport.execute_dbrpc(3, 1, DBRPCOp.EXECUTE, sql="SELECT 1", lease=lease))
    finally:
        await settle(mode, lease.release())
        await settle(mode, transport.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_transaction_and_savepoint_lifecycles(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify local vs routed transactions, partial-route rejection before acquisition, rebind, and savepoints."""
    ops_seen: list[tuple[int, str | None]] = []

    def _fake_execute(_dialect_tag: int, _engine_pool_id: int, frame: bytes) -> bytes:
        hdr, req = decode_dbrpc_request(frame)
        ops_seen.append((hdr.op, req.savepoint))
        return encode_dbrpc_response(DBRPCResponse(request_id=hdr.request_id, status=0, rowcount=0))

    monkeypatch.setattr(broker_transport_mod, "BrokerEngineRegistry", SimpleNamespace(execute=_fake_execute))

    transport_cls: dict[Literal["sync", "async"], type[Any]] = {
        "sync": SyncBrokerTransport,
        "async": AsyncBrokerTransport,
    }
    transport = transport_cls[mode](BrokerConfig(pool_size=2, max_overflow=0))
    try:
        for bad_tag, bad_pool in ((3, None), (0, 1), (-1, 1), (3, -1), (True, 1), (3, False)):
            with pytest.raises(ValueError):
                await settle(
                    mode,
                    transport.begin_transaction("bad-sess", dialect_tag=bad_tag, engine_pool_id=bad_pool),
                )
        assert transport.metrics().active_leases == 0
        assert ops_seen == []

        local_lease = await settle(mode, transport.begin_transaction("local-sess"))
        assert local_lease.in_transaction is True
        assert ops_seen == []
        with pytest.raises(ValueError, match="active routed transaction"):
            await settle(mode, transport.savepoint(local_lease, "sp1", dialect_tag=3, engine_pool_id=1))
        assert await settle(mode, transport.commit_transaction("local-sess")) is True
        assert ops_seen == []

        routed_lease = await settle(
            mode,
            transport.begin_transaction("routed-sess", dialect_tag=3, engine_pool_id=1),
        )
        assert routed_lease.in_transaction is True
        await settle(mode, transport.savepoint(routed_lease, "sp_1", dialect_tag=3, engine_pool_id=1))
        await settle(mode, transport.rollback_to_savepoint("routed-sess", "sp_1", dialect_tag=3, engine_pool_id=1))
        await settle(mode, transport.release_savepoint(routed_lease, "sp_1", dialect_tag=3, engine_pool_id=1))
        assert routed_lease.in_transaction is True

        for bad_sp in ("", "1bad", "sp-1", "sp;drop", "sp_é"):
            with pytest.raises(ValueError, match="invalid savepoint name"):
                await settle(mode, transport.savepoint(routed_lease, bad_sp, dialect_tag=3, engine_pool_id=1))

        with pytest.raises(ValueError, match="does not match active transaction route"):
            await settle(mode, transport.savepoint(routed_lease, "sp2", dialect_tag=6, engine_pool_id=1))

        assert await settle(mode, transport.rollback_transaction(routed_lease, dialect_tag=3, engine_pool_id=1)) is True
        assert ops_seen == [
            (int(DBRPCOp.BEGIN), None),
            (int(DBRPCOp.SAVEPOINT), "sp_1"),
            (int(DBRPCOp.ROLLBACK_TO_SAVEPOINT), "sp_1"),
            (int(DBRPCOp.RELEASE_SAVEPOINT), "sp_1"),
            (int(DBRPCOp.ROLLBACK), None),
        ]

        rebind_lease = await settle(mode, transport.pin_session("rebind-sess"))
        await settle(mode, transport.unpin_session("rebind-sess"))
        rebind_lease._pinned_session_id = "rebind-sess"
        await settle(mode, transport.begin_transaction(rebind_lease))
        assert await settle(mode, transport.get_pinned_session("rebind-sess")) is rebind_lease
        await settle(mode, transport.commit_transaction(rebind_lease))

        with pytest.raises(RuntimeError, match="stale or released"):
            await settle(mode, transport.begin_transaction(rebind_lease))
    finally:
        await settle(mode, transport.close())


@pytest.mark.parametrize(
    ("kwargs", "field_name"),
    [
        ({"pool_size": 0}, "pool_size"),
        ({"pool_size": -1}, "pool_size"),
        ({"max_overflow": -1}, "max_overflow"),
        ({"lease_ttl_ms": 0}, "lease_ttl_ms"),
        ({"lease_ttl_ms": -5}, "lease_ttl_ms"),
        ({"acquire_timeout_ms": 0}, "acquire_timeout_ms"),
        ({"acquire_timeout_ms": -10}, "acquire_timeout_ms"),
        ({"statement_cache_capacity": 0}, "statement_cache_capacity"),
        ({"statement_cache_capacity": -2}, "statement_cache_capacity"),
    ],
)
def test_broker_config_rejects_invalid_pool_and_timeout_bounds(kwargs: dict[str, Any], field_name: str) -> None:
    """Verify BrokerConfig rejects non-positive pool/timeout/cache bounds and negative overflow with field-specific errors."""
    with pytest.raises(ValueError, match=field_name):
        BrokerConfig(**kwargs)


def test_broker_transport_attachment_precedence_and_no_fallthrough(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify explicit owner ignores from_env, supplied native wins, and failed explicit attachment never falls through."""
    env_calls = 0
    sentinel_native = LeaseBroker(pool_size=3, max_overflow=0, stmt_capacity=16)

    def _fake_from_env() -> LeaseBroker:
        nonlocal env_calls
        env_calls += 1
        return sentinel_native

    class _LeaseBrokerProxy:
        from_env = staticmethod(_fake_from_env)
        open_named = staticmethod(LeaseBroker.open_named)

        def __call__(self, *args: Any, **kwargs: Any) -> LeaseBroker:
            return LeaseBroker(*args, **kwargs)

    monkeypatch.setattr("vertebra.extensions.broker.transport.LeaseBroker", _LeaseBrokerProxy())

    explicit_owner = SyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0, role="owner"))
    try:
        assert env_calls == 0
        assert explicit_owner._native is not sentinel_native
        assert explicit_owner.created is True
    finally:
        explicit_owner.close()

    omitted_cfg = SyncBrokerTransport()
    try:
        assert env_calls == 1
        assert omitted_cfg._native is sentinel_native
        assert omitted_cfg.created is False
    finally:
        omitted_cfg.close()

    supplied_native = LeaseBroker(pool_size=2, max_overflow=0, stmt_capacity=16)
    explicit_native = SyncBrokerTransport(BrokerConfig(role="worker"), native=supplied_native)
    try:
        assert explicit_native._native is supplied_native
    finally:
        explicit_native.close()

    with pytest.raises(BrokerAttachError) as exc_info:
        SyncBrokerTransport(
            BrokerConfig(
                role="worker",
                socket_path="/tmp/nonexistent-vtb-broker-test.sock",
                attach_secret="super-secret-value-123",
            )
        )
    assert "super-secret-value-123" not in str(exc_info.value)


async def test_async_partition_waiters_do_not_cross_wake_and_drain_on_close() -> None:
    """Verify releasing a partition lease wakes only the next live waiter in that partition, never another partition."""
    transport = AsyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0, acquire_timeout_ms=500))
    part_a = transport.register_partition("part_a", pool_size=1, max_overflow=0)
    part_b = transport.register_partition("part_b", pool_size=1, max_overflow=0)
    lease_a = await transport.acquire(worker_id=43001, partition=part_a)
    lease_b = await transport.acquire(worker_id=43002, partition=part_b)
    try:
        waiter_a1 = asyncio.create_task(transport.acquire(worker_id=43003, partition=part_a, timeout_ms=500))
        waiter_a2 = asyncio.create_task(transport.acquire(worker_id=43004, partition=part_a, timeout_ms=500))
        waiter_b1 = asyncio.create_task(transport.acquire(worker_id=43005, partition=part_b, timeout_ms=500))
        await asyncio.sleep(0.02)

        waiter_a1.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter_a1

        await lease_a.release()
        acquired_a2 = await asyncio.wait_for(waiter_a2, timeout=0.5)
        assert acquired_a2.pool_id == part_a
        assert waiter_b1.done() is False

        await acquired_a2.release()
        await lease_b.release()
        acquired_b1 = await asyncio.wait_for(waiter_b1, timeout=0.5)
        assert acquired_b1.pool_id == part_b
        await acquired_b1.release()

        lease_a2 = await transport.acquire(worker_id=43006, partition=part_a)
        lease_b2 = await transport.acquire(worker_id=43007, partition=part_b)
        global_waiter = asyncio.create_task(transport.acquire(worker_id=43008, timeout_ms=500))
        await asyncio.sleep(0.02)
        assert global_waiter.done() is False

        await lease_a2.release()
        acquired_global = await asyncio.wait_for(global_waiter, timeout=0.5)
        assert acquired_global.slot_index == lease_a2.slot_index

        blocked_part_a = asyncio.create_task(transport.acquire(worker_id=43009, partition=part_a, timeout_ms=5000))
        blocked_global = asyncio.create_task(transport.acquire(worker_id=43010, timeout_ms=5000))
        await asyncio.sleep(0.02)
        assert blocked_part_a.done() is False
        assert blocked_global.done() is False

        await asyncio.wait_for(transport.aclose(), timeout=1.0)
        assert transport._waiter_queues == {}
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(blocked_part_a, timeout=0.5)
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(blocked_global, timeout=0.5)
        _ = lease_b2
    finally:
        await transport.aclose()


def test_selective_statement_cache_invalidation_across_transports() -> None:
    """Verify selective statement and dialect invalidation keeps unrelated plans warm across shared transports."""
    native = LeaseBroker(pool_size=2, max_overflow=0, stmt_capacity=32)
    t1 = SyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0), native=native)
    t2 = SyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0), native=native)
    version = 0

    def _compile(sql: str) -> tuple[str, tuple[str, ...]]:
        nonlocal version
        version += 1
        return (f"{sql} /* v{version} */", ())

    try:
        pg1 = t1.get_or_compile_statement("postgresql", "SELECT 1", _compile)
        pg2 = t1.get_or_compile_statement("postgresql", "SELECT 2", _compile)
        sq1 = t1.get_or_compile_statement("sqlite", "SELECT 1", _compile)
        sq2 = t1.get_or_compile_statement("sqlite", "SELECT 2", _compile)
        assert version == 4

        assert t2.get_or_compile_statement("postgresql", "SELECT 1", _compile) == pg1
        assert t2.get_or_compile_statement("postgresql", "SELECT 2", _compile) == pg2
        assert t2.get_or_compile_statement("sqlite", "SELECT 1", _compile) == sq1
        assert t2.get_or_compile_statement("sqlite", "SELECT 2", _compile) == sq2
        assert version == 4

        with pytest.raises(ValueError, match="dialect is required"):
            t1.invalidate_statements(raw_sql="SELECT 1")
        with pytest.raises(ValueError, match="unsupported broker statement dialect"):
            t1.invalidate_statements(dialect="nosuchdialect")
        assert t2.get_or_compile_statement("postgresql", "SELECT 1", _compile) == pg1
        assert version == 4

        t1.invalidate_statements(dialect="PostgreSQL", raw_sql="SELECT 1")
        pg1_new = t2.get_or_compile_statement("postgresql", "SELECT 1", _compile)
        assert pg1_new.compiled_sql != pg1.compiled_sql
        assert t2.get_or_compile_statement("postgresql", "SELECT 2", _compile) == pg2
        assert t2.get_or_compile_statement("sqlite", "SELECT 1", _compile) == sq1
        assert t2.get_or_compile_statement("sqlite", "SELECT 2", _compile) == sq2
        assert version == 5

        t1.invalidate_statements(dialect="sqlite")
        assert t2.get_or_compile_statement("postgresql", "SELECT 1", _compile) == pg1_new
        assert t2.get_or_compile_statement("postgresql", "SELECT 2", _compile) == pg2
        assert t2.get_or_compile_statement("sqlite", "SELECT 1", _compile).compiled_sql != sq1.compiled_sql
        assert t2.get_or_compile_statement("sqlite", "SELECT 2", _compile).compiled_sql != sq2.compiled_sql
        assert version == 7

        t1.invalidate_statements()
        assert t2.get_or_compile_statement("postgresql", "SELECT 2", _compile).compiled_sql != pg2.compiled_sql
        assert version == 8
    finally:
        t2.close()
        t1.close()


def test_broker_plugin_partition_snapshot_isolation() -> None:
    """Verify partitioned BrokerPlugin isolates PoolMetrics and zeros unavailable global counters in OTel and zpages."""
    zpages = ZPagesRegistry()
    recorder = DbPoolRecorder()
    plugin_a = BrokerPlugin(
        BrokerConfig(pool_size=4, max_overflow=1), zpages=zpages, otel_recorder=recorder, name="alpha"
    )
    plugin_a.on_app_init(SimpleNamespace(state={}, dependencies={}))
    part_b = plugin_a.transport.register_partition("beta", pool_size=2, max_overflow=0)
    assert isinstance(plugin_a.transport, SyncBrokerTransport)

    plugin_a.transport.get_or_compile_statement("sqlite", "SELECT 1", lambda sql: (sql, ()))
    lease_b = plugin_a.transport.acquire(worker_id=44001, partition=part_b)
    try:
        sample_inactive = plugin_a.snapshot_metrics()
        assert sample_inactive.pool_name == "alpha"
        assert sample_inactive.max_capacity == 5
        assert sample_inactive.active_leases == 0
        assert sample_inactive.primary_in_use == 0
        assert sample_inactive.overflow_in_use == 0
        assert sample_inactive.waiting_threads == 0
        assert sample_inactive.statement_cache_misses == 0

        code, raw = zpages.handle_zpage("/debug/zpages/broker")
        assert code == 200
        doc = decode_json(raw)["brokers"]["alpha"]
        assert doc["active_leases"] == 0
        assert doc["primary_in_use"] == 0
        assert doc["statement_cache_misses"] == 0

        lease_a = plugin_a.transport.acquire(worker_id=44002, partition=plugin_a.partition_id)
        try:
            sample_active = plugin_a.snapshot_metrics()
            assert sample_active.active_leases == 1
            assert sample_active.primary_in_use == 0
            code, raw = zpages.handle_zpage("/debug/zpages/broker")
            assert code == 200
            doc_active = decode_json(raw)["brokers"]["alpha"]
            assert doc_active["active_leases"] == 1
            assert doc_active["total_acquired"] == 1
            assert doc_active["primary_in_use"] == 0
        finally:
            lease_a.release()
    finally:
        lease_b.release()
        plugin_a.transport.close()


def test_l1_statement_cache_avoids_native_lookup_and_invalidates(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify repeated get_or_compile_statement hits process-local L1 cache and clears on invalidation and close."""
    transport = SyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0, statement_cache_capacity=16))
    lookup_calls = 0
    compile_calls = 0
    real_cache = transport._stmt_cache

    class _CountingCache:
        @property
        def invalidation_epoch(self) -> int:
            return real_cache.invalidation_epoch

        def lookup(self, dialect_tag: int, raw_sql: bytes) -> Any:
            nonlocal lookup_calls
            lookup_calls += 1
            return real_cache.lookup(dialect_tag, raw_sql)

        def insert(self, **kwargs: Any) -> Any:
            return real_cache.insert(**kwargs)

        def invalidate(self, dialect_tag: int, raw_sql: bytes | None = None) -> Any:
            return real_cache.invalidate(dialect_tag, raw_sql)

        def invalidate_all(self) -> None:
            real_cache.invalidate_all()

        def stats(self) -> Any:
            return real_cache.stats()

    def _compile(sql: str) -> tuple[str, tuple[str, ...]]:
        nonlocal compile_calls
        compile_calls += 1
        return (f"{sql} /* c{compile_calls} */", ("p1",))

    monkeypatch.setattr(transport, "_stmt_cache", _CountingCache())
    try:
        first = transport.get_or_compile_statement("postgresql", "SELECT $1", _compile)
        assert lookup_calls == 1
        assert compile_calls == 1

        second = transport.get_or_compile_statement("postgresql", "SELECT $1", _compile)
        assert second is first
        assert lookup_calls == 1
        assert compile_calls == 1

        transport.invalidate_statements(dialect="postgresql", raw_sql="SELECT $1")
        third = transport.get_or_compile_statement("postgresql", "SELECT $1", _compile)
        assert third.compiled_sql != first.compiled_sql
        assert lookup_calls == 2
        assert compile_calls == 2
    finally:
        transport.close()
    assert transport._l1_stmt_cache == {}


def test_sync_pin_session_concurrent_race_releases_loser() -> None:
    """Verify concurrent sync pin_session callers share one pinned lease and release the losing slot."""
    transport = SyncBrokerTransport(BrokerConfig(pool_size=4, max_overflow=0, acquire_timeout_ms=500))
    barrier = threading.Barrier(4)
    results: list[SyncConnectionLease] = []
    errors: list[BaseException] = []

    def _worker() -> None:
        try:
            barrier.wait(timeout=2.0)
            results.append(transport.pin_session("race-sync-sess"))
        except (RuntimeError, TimeoutError, ValueError, threading.BrokenBarrierError) as exc:
            errors.append(exc)

    threads = [threading.Thread(target=_worker) for _ in range(4)]
    try:
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=5.0)
        assert errors == []
        assert len(results) == 4
        winner = results[0]
        assert all(r is winner for r in results)
        assert transport.active_lease_count == 1
        assert transport.get_pinned_session("race-sync-sess") is winner
        winner.release()
        assert transport.active_lease_count == 0
    finally:
        transport.close()


async def test_async_pin_session_concurrent_race_releases_loser(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify concurrent async pin_session callers share one pinned lease and release the losing slot."""
    transport = AsyncBrokerTransport(BrokerConfig(pool_size=4, max_overflow=0, acquire_timeout_ms=500))
    real_acquire = transport.acquire
    entered = 0
    both_acquired = asyncio.Event()

    async def _slow_acquire(*args: Any, **kwargs: Any) -> Any:
        nonlocal entered
        lease = await real_acquire(*args, **kwargs)
        entered += 1
        if entered >= 2:
            both_acquired.set()
        await asyncio.wait_for(both_acquired.wait(), timeout=2.0)
        return lease

    monkeypatch.setattr(transport, "acquire", _slow_acquire)
    try:
        first, second = await asyncio.gather(
            transport.pin_session("race-async-sess"),
            transport.pin_session("race-async-sess"),
        )
        assert first is second
        assert transport.active_lease_count == 1
        assert await transport.get_pinned_session("race-async-sess") is first
        await first.release()
        assert transport.active_lease_count == 0
    finally:
        await transport.aclose()


def test_async_on_slot_freed_snapshots_waiter_queues_under_mutation(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify _on_slot_freed snapshots _waiter_queues safely even if a loop entry disappears during iteration."""
    transport = AsyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0, acquire_timeout_ms=100))
    loop_a = asyncio.new_event_loop()
    loop_b = asyncio.new_event_loop()
    try:
        q_a = transport._get_wait_queue(loop_a, None)
        q_b = transport._get_wait_queue(loop_b, None)
        fut_b: asyncio.Future[bool] = loop_b.create_future()
        q_b.waiters.append(fut_b)

        class _MutatingItemsDict(dict[Any, Any]):
            def items(self) -> Any:
                snapshot = list(super().items())
                self.pop(loop_a, None)
                return snapshot

        mutating = _MutatingItemsDict({loop_a: {None: q_a}, loop_b: {None: q_b}})
        monkeypatch.setattr(transport, "_waiter_queues", mutating)
        transport._on_slot_freed(None)
        assert not q_b.waiters
    finally:
        loop_a.close()
        loop_b.close()
        asyncio.run(transport.aclose())


def test_broker_host_send_rollback_uses_monotonic_transport_request_ids(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify BrokerHost._send_rollback allocates strictly increasing unique request_ids from its transport."""
    seen_ids: list[int] = []

    class _FakeRegistry:
        @staticmethod
        def execute(_dialect_tag: int, _pool_id: int, frame: bytes) -> bytes:
            hdr, req = decode_dbrpc_request(frame)
            seen_ids.append(req.request_id)
            return encode_dbrpc_response(DBRPCResponse(request_id=hdr.request_id, status=0))

    monkeypatch.setattr(broker_host_mod, "BrokerEngineRegistry", _FakeRegistry)
    host = BrokerHost(BrokerConfig(pool_size=2, max_overflow=0))
    try:
        for slot in range(10):
            host._send_rollback(3, 1, slot, slot + 1)
        assert len(seen_ids) == 10
        assert seen_ids == sorted(seen_ids)
        assert len(set(seen_ids)) == 10
    finally:
        host.stop()


def test_active_lease_count_matches_metrics_without_allocating_broker_metrics(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify active_lease_count matches metrics().active_leases without constructing BrokerMetrics."""
    transport = SyncBrokerTransport(BrokerConfig(pool_size=3, max_overflow=0, acquire_timeout_ms=100))
    try:
        assert transport.active_lease_count == 0
        lease_one = transport.acquire(worker_id=55001)
        lease_two = transport.acquire(worker_id=55002)
        try:
            expected = transport.metrics().active_leases
            assert expected == 2

            def _forbid_metrics(*_args: Any, **_kwargs: Any) -> Any:
                raise AssertionError("BrokerMetrics must not be constructed by active_lease_count")

            monkeypatch.setattr(broker_transport_mod, "BrokerMetrics", _forbid_metrics)
            assert transport.active_lease_count == expected
        finally:
            lease_two.release()
            lease_one.release()
        assert transport.active_lease_count == 0
    finally:
        transport.close()


def test_l1_statement_cache_cross_segment_isolation_and_epoch_mismatch(monkeypatch: pytest.MonkeyPatch) -> None:
    """L1 invalidation stays scoped to one segment and skips stale entries when invalidation_epoch changes."""
    transport_a = SyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0, statement_cache_capacity=8))
    transport_b = SyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0, statement_cache_capacity=8))
    try:
        plan_a = transport_a.get_or_compile_statement("postgresql", "SELECT 1", lambda s: (f"{s} /*a*/", ()))
        plan_b = transport_b.get_or_compile_statement("postgresql", "SELECT 1", lambda s: (f"{s} /*b*/", ()))
        transport_a.invalidate_statements()
        assert transport_a._l1_stmt_cache == {}
        assert transport_b.get_or_compile_statement("postgresql", "SELECT 1", lambda s: (f"{s} /*b2*/", ())) is plan_b
        assert transport_b.metrics().statement_cache_l1_hits == 1
        assert plan_a.compiled_sql == "SELECT 1 /*a*/"
    finally:
        transport_a.close()
        transport_b.close()

    transport = SyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0, statement_cache_capacity=8))
    real_cache = transport._stmt_cache

    class _EpochRacingCache:
        def __init__(self) -> None:
            self.epoch = 0
            self.bump_on_insert = False
            self.bump_on_lookup = False
            self.lookups = 0

        @property
        def invalidation_epoch(self) -> int:
            return self.epoch

        def lookup(self, dialect_tag: int, raw_sql: bytes) -> Any:
            self.lookups += 1
            entry = real_cache.lookup(dialect_tag, raw_sql)
            if self.bump_on_lookup and entry is not None:
                self.bump_on_lookup = False
                self.epoch += 1
            return entry

        def insert(self, **kwargs: Any) -> Any:
            res = real_cache.insert(**kwargs)
            if self.bump_on_insert:
                self.bump_on_insert = False
                self.epoch += 1
            return res

        def invalidate(self, dialect_tag: int, raw_sql: bytes | None = None) -> Any:
            res = real_cache.invalidate(dialect_tag, raw_sql)
            self.epoch += 1
            return res

        def invalidate_all(self) -> None:
            real_cache.invalidate_all()
            self.epoch += 1

        def stats(self) -> Any:
            return real_cache.stats()

    racing = _EpochRacingCache()
    monkeypatch.setattr(transport, "_stmt_cache", racing)
    try:
        racing.bump_on_insert = True
        transport.get_or_compile_statement("postgresql", "SELECT $1", lambda s: (s, ("p1",)))
        assert transport._l1_stmt_cache == {}
        assert racing.lookups == 1

        racing.bump_on_lookup = True
        transport.get_or_compile_statement("postgresql", "SELECT $1", lambda s: (s, ("p1",)))
        assert transport._l1_stmt_cache == {}
        assert racing.lookups == 2

        transport.get_or_compile_statement("postgresql", "SELECT $1", lambda s: (s, ("p1",)))
        assert len(transport._l1_stmt_cache) == 1
        assert racing.lookups == 3

        racing.epoch += 1
        transport.get_or_compile_statement("postgresql", "SELECT $1", lambda s: (s, ("p1",)))
        assert racing.lookups == 4
        assert transport.metrics().statement_cache_l1_hits == 0
    finally:
        transport.close()


async def test_broker_transport_rejects_wrong_lease_subclass_with_type_error() -> None:
    """Sync and async transports reject the opposite lease subclass instead of raising LookupError."""
    sync_transport = SyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0, acquire_timeout_ms=100))
    async_transport = AsyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0, acquire_timeout_ms=100))
    try:
        sync_lease = sync_transport.acquire(worker_id=101)
        async_lease = await async_transport.acquire(worker_id=102)
        try:
            with pytest.raises(TypeError, match="expected SyncConnectionLease or str, got AsyncConnectionLease"):
                sync_transport.commit_transaction(cast("Any", async_lease))
            with pytest.raises(TypeError, match="expected AsyncConnectionLease or str, got SyncConnectionLease"):
                await async_transport.commit_transaction(cast("Any", sync_lease))
        finally:
            await async_lease.release()
            sync_lease.release()
    finally:
        await async_transport.aclose()
        sync_transport.close()


def test_broker_host_sanitizes_exc_info_and_drops_cause(caplog: pytest.LogCaptureFixture) -> None:
    """BrokerHost disposal-error logs strip credentials, SQL, and chained exception causes from exc_info."""
    host = BrokerHost(BrokerConfig(pool_size=1, max_overflow=0))
    fake_lease = cast("Any", SimpleNamespace(slot_index=0, generation=1, pool_id=None))

    inner_msg = "postgres://root:inner_secret@db.example/app"
    outer_msg = (
        "failed on postgres://admin:top_secret@db.example/app password=pw_secret "
        "SELECT secret_col FROM users WHERE id = 42"
    )

    def _raise_inner() -> None:
        raise ValueError(inner_msg)

    def _failing_callback(_lease: Any, _exc: Exception) -> None:
        try:
            _raise_inner()
        except ValueError as inner:
            raise RuntimeError(outer_msg) from inner

    try:
        with caplog.at_level(logging.WARNING, logger=broker_host_mod.logger.name):
            host._record_disposal_error(
                lease=fake_lease,
                stage="on_dispose",
                exc=RuntimeError("outer"),
                callback=_failing_callback,
            )
    finally:
        host.stop()

    records = [rec for rec in caplog.records if "on_disposal_error callback failed" in rec.getMessage()]
    assert len(records) == 1
    record = records[0]
    assert record.exc_info is None
    formatted = logging.Formatter().format(record)
    assert "RuntimeError" in formatted
    assert "_failing_callback" in formatted
    assert "File " in formatted
    assert "top_secret" not in formatted
    assert "pw_secret" not in formatted
    assert "inner_secret" not in formatted
    assert "secret_col" not in formatted
    assert "[REDACTED]" in formatted
    assert "[REDACTED_SQL]" in formatted


def test_broker_metrics_field_order_zpages_l1_hits_and_active_transport_pruning(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """BrokerMetrics/BrokerRPCResponse preserve trailing fields, zpages reports L1 hits, and empty buckets prune."""
    assert BrokerMetrics.__struct_fields__[-1] == "statement_cache_l1_hits"
    assert BrokerRPCResponse.__struct_fields__[-1] == "arrow_ipc"

    zpages = ZPagesRegistry()
    plugin = BrokerPlugin(config=BrokerConfig(pool_size=2, max_overflow=0), zpages=zpages)
    assert isinstance(plugin.transport, SyncBrokerTransport)
    try:
        sample_metrics = BrokerMetrics(
            statement_cache_hits=3,
            statement_cache_misses=2,
            statement_cache_l1_hits=5,
        )
        monkeypatch.setattr(SyncBrokerTransport, "metrics", lambda _self: sample_metrics)
        code, payload = zpages.handle_zpage("/debug/zpages/broker")
        assert code == 200
        entry = decode_json(payload)["brokers"]["default"]
        assert entry["statement_cache_hits"] == 3
        assert entry["statement_cache_l1_hits"] == 5
        assert entry["statement_cache_misses"] == 2
        assert entry["statement_cache_hit_ratio"] == pytest.approx(0.8)
        assert plugin.snapshot_metrics().statement_cache_hits == 3
    finally:
        plugin.transport.close()

    ephemeral = SyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0))
    ephemeral_key = ephemeral._segment_key
    held_native = ephemeral._native
    held_cache = ephemeral._stmt_cache
    assert ephemeral_key in broker_transport_mod._ACTIVE_TRANSPORTS
    del ephemeral
    gc.collect()
    assert not broker_transport_mod._ACTIVE_TRANSPORTS[ephemeral_key]

    live = SyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0))
    try:
        assert live._segment_key != ephemeral_key
        assert ephemeral_key not in broker_transport_mod._ACTIVE_TRANSPORTS
        assert live in broker_transport_mod._ACTIVE_TRANSPORTS[live._segment_key]
    finally:
        live.close()
        del held_cache, held_native
