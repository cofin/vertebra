"""Unit and cross-process tests for co-located ShmStatementCache, lease reclamation, and SHM channel rings."""

import logging
import multiprocessing as mp
import os
import struct
import sys
import tempfile
import threading
import time
import types
from pathlib import Path
from typing import Any

import pytest

from tests.unit.shm_test_support import read_shm_bytes, shm_exists, unique_shm_name
from vertebra._vertebra import (
    ArrowCursor,
    BrokerAttachClient,
    BrokerAttachServer,
    BrokerEngineRegistry,
    LeaseBroker,
    PartitionStats,
    StatementCache,
)
from vertebra.db.arrow import read_arrow_shm
from vertebra.extensions.broker import (
    DBRPC_VERSION,
    BrokerAttachError,
    BrokerAuthenticationError,
    BrokerConfig,
    BrokerEngineDiscovery,
    BrokerHost,
    BrokerPlugin,
    DBRPCOp,
    DBRPCRequest,
    DBRPCResponse,
    ShutdownReport,
    SyncBrokerTransport,
)
from vertebra.extensions.broker import host as broker_host_mod
from vertebra.extensions.broker.dbrpc import (
    decode_dbrpc_request,
    decode_dbrpc_response,
    encode_dbrpc_request,
    encode_dbrpc_response,
)
from vertebra.server.platform import ZPagesRegistry
from vertebra.telemetry.otel import DbPoolMetricSample, DbPoolRecorder
from vertebra.utils.serializers import decode_json


def _child_publish_and_compile(shm_name: str, pool_size: int, max_overflow: int, stmt_cap: int) -> None:
    """Attach to a named SyncBrokerTransport in a child process, compile a statement, and publish a channel message.

    Args:
        shm_name: Name of the POSIX shared-memory segment.
        pool_size: Primary pool capacity.
        max_overflow: Overflow slot capacity.
        stmt_cap: Statement cache slot capacity.
    """
    cfg = BrokerConfig(
        pool_size=pool_size,
        max_overflow=max_overflow,
        statement_cache_capacity=stmt_cap,
        shm_name=shm_name,
    )
    transport = SyncBrokerTransport(cfg)
    plan = transport.get_or_compile_statement(
        "postgresql",
        "SELECT id, email FROM users WHERE id = :id",
        lambda _sql: ("SHOULD_NOT_COMPILE", ()),
    )
    assert plan.compiled_sql == "SELECT id, email FROM users WHERE id = $1"
    assert plan.param_names == ("id",)

    transport.publish("invalidation", b"evict:users:42", lease_id="0:1")


def test_shm_broker_colocated_statement_cache_single_region_and_fd() -> None:
    """Verify SyncBrokerTransport co-locates statement cache in a single ShmRegion and shares across FD attachment."""
    name = unique_shm_name("coloc")
    cfg = BrokerConfig(
        pool_size=4,
        max_overflow=2,
        statement_cache_capacity=32,
        shm_name=name,
    )
    primary = SyncBrokerTransport(cfg)
    fd_attached: SyncBrokerTransport | None = None
    try:
        assert primary.stmt_capacity == 32
        assert primary.stmt_offset > 0
        assert primary.shm_size > primary.stmt_offset

        assert not shm_exists(f"{name}-stmt")

        compile_count = 0

        def compile_sql(sql: str) -> tuple[str, tuple[str, ...]]:
            nonlocal compile_count
            compile_count += 1
            return (sql.replace(":id", "$1"), ("id",))

        plan1 = primary.get_or_compile_statement(
            "postgresql",
            "SELECT id, email FROM users WHERE id = :id",
            compile_sql,
        )
        assert plan1.compiled_sql == "SELECT id, email FROM users WHERE id = $1"
        assert plan1.param_names == ("id",)
        assert compile_count == 1

        assert primary.shm_fd is not None
        fd_attached = SyncBrokerTransport.from_fd(primary.shm_fd, primary.shm_size, cfg)
        plan2 = fd_attached.get_or_compile_statement(
            "postgresql",
            "SELECT id, email FROM users WHERE id = :id",
            compile_sql,
        )
        assert plan2.compiled_sql == "SELECT id, email FROM users WHERE id = $1"
        assert plan2.param_names == ("id",)
        assert compile_count == 1
        assert fd_attached.metrics().statement_cache_hits >= 1

        fd_attached.invalidate_statements()
        plan3 = primary.get_or_compile_statement(
            "postgresql",
            "SELECT id, email FROM users WHERE id = :id",
            compile_sql,
        )
        assert plan3.compiled_sql == "SELECT id, email FROM users WHERE id = $1"
        assert compile_count == 2
    finally:
        if fd_attached is not None:
            fd_attached.close()
        primary.unlink()
        primary.close()


def test_statement_cache_selective_invalidate_binding() -> None:
    """Verify StatementCache.invalidate evicts exact SQL or a single dialect without disturbing other tags."""
    cache = StatementCache(capacity=16)
    sql_a = b"SELECT id FROM users WHERE id = :id"
    sql_b = b"SELECT email FROM users WHERE id = :id"

    assert cache.insert(1, sql_a, 1, b"SELECT id FROM users WHERE id = $1", b"\x91\xa2id")
    assert cache.insert(1, sql_b, 1, b"SELECT email FROM users WHERE id = $1", b"\x91\xa2id")
    assert cache.insert(2, sql_a, 1, b"SELECT id FROM users WHERE id = ?", b"\x91\xa2id")
    assert cache.insert(2, sql_b, 1, b"SELECT email FROM users WHERE id = ?", b"\x91\xa2id")

    assert cache.invalidate(1, sql_a) == 1
    assert cache.invalidate(1, sql_a) == 0
    assert cache.lookup(1, sql_a) is None
    assert cache.lookup(1, sql_b) is not None
    assert cache.lookup(2, sql_a) is not None
    assert cache.lookup(2, sql_b) is not None

    assert cache.invalidate(2) == 2
    assert cache.invalidate(2) == 0
    assert cache.lookup(2, sql_a) is None
    assert cache.lookup(2, sql_b) is None
    remaining = cache.lookup(1, sql_b)
    assert remaining is not None
    assert remaining.compiled_sql == b"SELECT email FROM users WHERE id = $1"


def test_shm_broker_active_leases_for_worker_and_reclaim() -> None:
    """Verify active_leases_for_worker and reclaim_worker on SyncBrokerTransport."""
    cfg = BrokerConfig(pool_size=3, max_overflow=1, statement_cache_capacity=16)
    shm_transport = SyncBrokerTransport(cfg)

    l1 = shm_transport.acquire(worker_id=4100, bind_key="writer")
    l2 = shm_transport.acquire(worker_id=4100, bind_key="reader")
    l3 = shm_transport.acquire(worker_id=4200, bind_key="writer")

    worker_4100_leases = shm_transport.active_leases_for_worker(4100)
    assert len(worker_4100_leases) == 2
    slots_4100 = {entry[1] for entry in worker_4100_leases}
    assert slots_4100 == {l1.slot_index, l2.slot_index}

    worker_4200_leases = shm_transport.active_leases_for_worker(4200)
    assert len(worker_4200_leases) == 1
    assert worker_4200_leases[0][1] == l3.slot_index

    reclaimed = shm_transport.reclaim_worker(4100)
    assert reclaimed == 2
    assert shm_transport.active_leases_for_worker(4100) == []
    assert shm_transport.metrics().active_leases == 1
    assert shm_transport.metrics().total_reclaimed == 2

    assert shm_transport.release(l3.lease_id) is True
    assert shm_transport.metrics().active_leases == 0


def test_shm_broker_cross_process_publish_and_drain_channel() -> None:
    """Verify publish and drain_channel communicate across processes via the shared-memory channel ring."""
    name = unique_shm_name("chan")
    cfg = BrokerConfig(
        pool_size=4,
        max_overflow=2,
        statement_cache_capacity=32,
        shm_name=name,
    )
    parent = SyncBrokerTransport(cfg)
    proc: Any = None
    try:
        parent.get_or_compile_statement(
            "postgresql",
            "SELECT id, email FROM users WHERE id = :id",
            lambda sql: (sql.replace(":id", "$1"), ("id",)),
        )

        ctx = mp.get_context("spawn")
        proc = ctx.Process(
            target=_child_publish_and_compile,
            args=(name, cfg.pool_size, cfg.max_overflow, cfg.statement_cache_capacity),
        )
        proc.start()
        proc.join(timeout=15)
        assert proc.exitcode == 0

        messages = parent.drain_channel("invalidation")
        assert len(messages) == 1
        assert messages[0].channel == "invalidation"
        assert messages[0].payload == b"evict:users:42"
        assert messages[0].lease_id == "0:1"
        assert messages[0].timestamp_ns > 0
        assert parent.drain_channel("invalidation") == []
    finally:
        if proc is not None and proc.is_alive():
            proc.kill()
            proc.join(timeout=5)
        parent.unlink()
        parent.close()


def test_shm_broker_channel_isolation_and_ring_wraparound() -> None:
    """Verify multi-channel isolation and bounded ring wraparound on SyncBrokerTransport."""
    cfg = BrokerConfig(pool_size=2, max_overflow=1, statement_cache_capacity=16)
    primary = SyncBrokerTransport(cfg)
    assert primary.shm_fd is not None
    secondary = SyncBrokerTransport.from_fd(primary.shm_fd, primary.shm_size, cfg)

    primary.publish("chan.alpha", b"a1", lease_id="0:1")
    secondary.publish("chan.beta", b"b1", lease_id="1:1")
    primary.publish("chan.alpha", b"a2")

    beta_msgs = primary.drain_channel("chan.beta")
    assert [m.payload for m in beta_msgs] == [b"b1"]
    assert beta_msgs[0].lease_id == "1:1"

    alpha_msgs = secondary.drain_channel("chan.alpha")
    assert [m.payload for m in alpha_msgs] == [b"a1", b"a2"]
    assert alpha_msgs[0].lease_id == "0:1"
    assert alpha_msgs[1].lease_id is None

    for idx in range(70):
        primary.publish("chan.wrap", f"msg-{idx}".encode())

    wrapped = secondary.drain_channel("chan.wrap")
    assert len(wrapped) == 64
    assert wrapped[0].payload == b"msg-6"
    assert wrapped[-1].payload == b"msg-69"


def test_broker_engine_registry_rejects_invalid_capsules_and_unknown_tag() -> None:
    """Verify invalid capsules raise TypeError and unregistered tags raise RuntimeError."""
    with pytest.raises(TypeError, match="BrokerEngineCapsule"):
        BrokerEngineRegistry.register(object())

    with pytest.raises(RuntimeError, match="no broker engine registered for dialect_tag 65530"):
        BrokerEngineRegistry.normalize(65530, "SELECT 1")

    with pytest.raises(RuntimeError, match="no broker engine registered for dialect_tag 65530"):
        BrokerEngineRegistry.open_pool(65530, "postgres://localhost/db", 2)


def test_broker_engine_discovery_skips_missing_and_fails_on_broken_module(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify discovery uses import_optional cleanly, skips missing wheels, and fails loud on broken modules."""
    BrokerEngineDiscovery.register_installed()
    tags = BrokerEngineRegistry.registered_tags()
    assert {1, 2, 4, 5, 6, 7, 13}.issubset(set(tags))

    monkeypatch.setattr(
        "vertebra.extensions.broker.engines.import_optional",
        lambda name: None if name == "vertebra.db.adapters.oracle._native" else sys.modules.get(name),
    )
    partial_tags = BrokerEngineDiscovery.register_installed()
    assert 4 not in partial_tags
    assert {1, 2, 5, 6, 7, 13}.issubset(set(partial_tags))

    broken_mod = types.ModuleType("vertebra._fake_broken")

    def fake_loader(name: str) -> Any:
        if name == "vertebra.db.adapters.oracle._native":
            return broken_mod
        return None

    monkeypatch.setattr("vertebra.extensions.broker.engines.import_optional", fake_loader)
    with pytest.raises(AttributeError, match="broker_engine_capsule"):
        BrokerEngineDiscovery.register_installed()


@pytest.mark.parametrize(
    ("module_name", "tag", "raw_sql", "expected_sql", "expected_count", "invalid_dsn"),
    [
        ("vertebra.db.adapters.postgres._native", 1, "SELECT :id", "SELECT $1", 1, "invalid://localhost/db"),
        ("vertebra.db.adapters.mysql._native", 2, "SELECT :id", "SELECT ?", 1, "invalid://localhost/db"),
        ("vertebra.db.adapters.oracle._native", 4, "SELECT :id", "SELECT :1", 1, "invalid://localhost/freepdb1"),
        (
            "vertebra.db.adapters.mssql._native",
            5,
            "SELECT $1 AND active = ?",
            "SELECT @P1 AND active = @P2",
            2,
            "invalid://localhost/master",
        ),
        ("vertebra.db.adapters.duckdb._native", 6, "SELECT :id", "SELECT ?", 1, "invalid://localhost/db"),
        ("vertebra.db.adapters.bigquery._native", 7, "SELECT :id", "SELECT ?", 1, "invalid://localhost/db"),
        ("vertebra.db.adapters.databricks._native", 13, "SELECT :id", "SELECT ?", 1, "invalid://localhost/db"),
    ],
)
def test_engine_capsules_register_normalize_and_fail_loud(
    module_name: str,
    tag: int,
    raw_sql: str,
    expected_sql: str,
    expected_count: int,
    invalid_dsn: str,
) -> None:
    """Verify every relational/OLAP engine capsule registers, normalizes SQL, and rejects invalid DSNs."""
    mod = __import__(module_name, fromlist=["broker_engine_capsule"])
    registered_tag = BrokerEngineRegistry.register(mod.broker_engine_capsule())
    assert registered_tag == tag
    assert tag in BrokerEngineRegistry.registered_tags()
    assert BrokerEngineRegistry.normalize(tag, raw_sql) == (expected_sql, expected_count)

    with pytest.raises(RuntimeError):
        BrokerEngineRegistry.open_pool(tag, invalid_dsn, 2)

    unknown_frame = encode_dbrpc_request(
        DBRPCRequest(DBRPC_VERSION, int(DBRPCOp.EXECUTE), 1, 0, 1, "SELECT 1", (), None, 0)
    )
    with pytest.raises(RuntimeError, match=r"unknown .*pool id 999999"):
        BrokerEngineRegistry.execute(tag, 999999, unknown_frame)

    BrokerEngineRegistry.close_pool(tag, 999999)


def test_duckdb_broker_capsule_execute_vtbarrow_and_error_handling() -> None:
    """Verify end-to-end DuckDB pool execution, parameterized query, VTBARROW spill, and SQL error mapping."""
    BrokerEngineDiscovery.register_installed()
    pool_id = BrokerEngineRegistry.open_pool(6, "duckdb:///:memory:", 2)
    try:
        ddl_req = encode_dbrpc_request(
            DBRPCRequest(
                DBRPC_VERSION,
                int(DBRPCOp.EXECUTE),
                1,
                0,
                1,
                "CREATE TABLE items (id BIGINT, label VARCHAR)",
                (),
                None,
                0,
            )
        )
        ddl_resp = decode_dbrpc_response(BrokerEngineRegistry.execute(6, pool_id, ddl_req))
        assert ddl_resp.request_id == 1
        assert ddl_resp.status == 0

        ins_req = encode_dbrpc_request(
            DBRPCRequest(
                DBRPC_VERSION,
                int(DBRPCOp.EXECUTE),
                2,
                0,
                1,
                "INSERT INTO items VALUES (?, ?)",
                (42, "alpha"),
                None,
                0,
            )
        )
        ins_resp = decode_dbrpc_response(BrokerEngineRegistry.execute(6, pool_id, ins_req))
        assert ins_resp.status == 0
        assert ins_resp.rowcount == 1

        sel_req = encode_dbrpc_request(
            DBRPCRequest(
                DBRPC_VERSION,
                int(DBRPCOp.EXECUTE),
                3,
                0,
                1,
                "SELECT id, label FROM items WHERE id = ?",
                (42,),
                None,
                0,
            )
        )
        sel_resp = decode_dbrpc_response(BrokerEngineRegistry.execute(6, pool_id, sel_req))
        assert sel_resp.status == 0
        assert sel_resp.columns == ("id", "label")
        assert sel_resp.rows == ((42, "alpha"),)

        err_req = encode_dbrpc_request(
            DBRPCRequest(
                DBRPC_VERSION,
                int(DBRPCOp.EXECUTE),
                4,
                0,
                1,
                "SELECT * FROM missing_table_xyz",
                (),
                None,
                0,
            )
        )
        err_resp = decode_dbrpc_response(BrokerEngineRegistry.execute(6, pool_id, err_req))
        assert err_resp.request_id == 4
        assert err_resp.status != 0
        assert err_resp.error_class in {"ProgrammingError", "OperationalError", "DatabaseError"}
        assert err_resp.error_message is not None and "missing_table_xyz" in err_resp.error_message

        arrow_req = encode_dbrpc_request(
            DBRPCRequest(
                DBRPC_VERSION,
                int(DBRPCOp.EXECUTE),
                5,
                0,
                1,
                "SELECT i AS n FROM range(300) t(i)",
                (),
                None,
                128,
            )
        )
        arrow_resp = decode_dbrpc_response(BrokerEngineRegistry.execute(6, pool_id, arrow_req))
        assert arrow_resp.status == 0
        assert arrow_resp.arrow_shm is not None and arrow_resp.arrow_shm.startswith("/vtb-duckdb-")
        assert arrow_resp.rowcount == 128
        assert arrow_resp.has_more is True
        assert arrow_resp.columns == ("n",)
        shm_bytes = read_shm_bytes(arrow_resp.arrow_shm)
        assert shm_bytes[:8] == b"VTBARROW"
        byte_len = struct.unpack("<Q", shm_bytes[8:16])[0]
        cursor = ArrowCursor(arrow_resp.arrow_shm, byte_len, 128)
        assert cursor.row_count == 128
        assert len(memoryview(cursor)) == byte_len

        next_req = encode_dbrpc_request(
            DBRPCRequest(DBRPC_VERSION, int(DBRPCOp.FETCH_CHUNK), 5, 0, 1, None, (), None, 128)
        )
        page2 = decode_dbrpc_response(BrokerEngineRegistry.execute(6, pool_id, next_req))
        assert page2.status == 0
        assert page2.rowcount == 128
        assert page2.has_more is True
        page3 = decode_dbrpc_response(BrokerEngineRegistry.execute(6, pool_id, next_req))
        assert page3.status == 0
        assert page3.rowcount == 44
        assert page3.has_more is False
    finally:
        BrokerEngineRegistry.close_pool(6, pool_id)
        BrokerEngineRegistry.close_pool(6, pool_id)


def test_uds_broker_attach_wrong_secret_perms_and_worker_transport(tmp_path: Path) -> None:
    """Verify UDS attach enforces 0700 dir permissions, rejects bad secrets, and shares owner leases."""
    sock_parent = "/tmp" if os.name == "posix" else str(tmp_path)
    with tempfile.TemporaryDirectory(dir=sock_parent, prefix="vtb-uds-") as raw_dir:
        sock_dir = Path(raw_dir)
        if os.name == "posix":
            os.chmod(sock_dir, 0o700)
        sock_path = str(sock_dir / "broker.sock")
        secret = b"correct-broker-attach-secret-key"

        owner_cfg = BrokerConfig(pool_size=2, max_overflow=0, acquire_timeout_ms=50, socket_path=sock_path)
        host = BrokerHost(owner_cfg, socket_path=sock_path, secret=secret)
        host.start()
        try:
            assert "correct-broker-attach-secret-key" not in repr(host)
            assert "[REDACTED]" in repr(host)

            with pytest.raises(BrokerAuthenticationError) as wrong_exc:
                BrokerAttachClient.attach(sock_path, b"wrong-broker-attach-secret-key", timeout_ms=1000)
            assert "correct-broker-attach-secret-key" not in str(wrong_exc.value)

            if os.name == "posix":
                os.chmod(sock_dir, 0o755)
                try:
                    with pytest.raises(BrokerAuthenticationError):
                        BrokerAttachClient.attach(sock_path, secret, timeout_ms=1000)
                finally:
                    os.chmod(sock_dir, 0o700)

            worker = SyncBrokerTransport(
                BrokerConfig(
                    pool_size=2,
                    max_overflow=0,
                    acquire_timeout_ms=50,
                    role="worker",
                    socket_path=sock_path,
                    attach_secret=secret,
                )
            )
            assert "correct-broker-attach-secret-key" not in repr(
                worker.config if hasattr(worker, "config") else owner_cfg
            )
            with host.transport.acquire(worker_id=1), worker.acquire(worker_id=2), pytest.raises(TimeoutError):
                worker.acquire(worker_id=3, timeout_ms=20)
            assert host.transport.metrics().active_leases == 0
        finally:
            host.stop(timeout=2.0)

        if os.name == "posix":
            with pytest.raises(BrokerAuthenticationError):
                os.chmod(tmp_path, 0o755)
                try:
                    BrokerAttachServer(str(tmp_path / "bad.sock"), secret, 0, 0)
                finally:
                    os.chmod(tmp_path, 0o700)


def test_broker_host_worker_exit_rollback_success_failure_disposal_and_bounded_stop() -> None:
    """Verify owning-thread recovery handles ROLLBACK success, failure disposal, and bounded stop timeout."""
    host = BrokerHost(BrokerConfig(pool_size=1, max_overflow=0, acquire_timeout_ms=50))
    host.start()
    seen_threads: list[int] = []
    disposed_slots: list[int] = []
    try:
        host_tid = host.owning_thread_id
        assert host_tid is not None

        def _rollback_ok(lease: Any) -> None:
            seen_threads.append(threading.get_ident())

        host.register_session_hooks(
            on_rollback=_rollback_ok, on_dispose=lambda lease: disposed_slots.append(lease.slot_index)
        )
        g_ok = host.transport.acquire(worker_id=81001)
        reclaimed_ok = host.on_worker_exit(81001)
        assert reclaimed_ok == 1
        assert seen_threads == [host_tid]
        assert disposed_slots == [g_ok.slot_index]
        assert host.transport.quarantined_count() == 0

        def _rollback_fail(lease: Any) -> None:
            seen_threads.append(threading.get_ident())
            raise RuntimeError("simulated dirty connection reset error")

        host.register_session_hooks(
            on_rollback=_rollback_fail, on_dispose=lambda lease: disposed_slots.append(lease.slot_index)
        )
        g_fail = host.transport.acquire(worker_id=81002)
        reclaimed_fail = host.on_worker_exit(81002)
        assert reclaimed_fail == 1
        assert seen_threads == [host_tid, host_tid]
        assert disposed_slots == [g_ok.slot_index, g_fail.slot_index]
        assert host.transport.quarantined_count() == 0

        reused = host.transport.acquire(worker_id=81003)
        reused.release()
        _ = g_ok

        release_blocker = threading.Event()
        blocker_started = threading.Event()

        def _blocking_cleanup(_lease: Any = None) -> None:
            blocker_started.set()
            release_blocker.wait(timeout=1.0)

        blocker_thread = threading.Thread(
            target=lambda: host._executor.submit(_blocking_cleanup, timeout=2.0),
            daemon=True,
        )
        blocker_thread.start()
        assert blocker_started.wait(timeout=2.0)
        report = host.stop(timeout=0.05)
        release_blocker.set()
        blocker_thread.join(timeout=2.0)
        assert isinstance(report, ShutdownReport)
        assert report.completed is False
        assert report.pending_leases >= 1
        assert report.rolled_back_leases == 1
        assert report.rollback_errors == 1
        assert report.disposed_leases == 2
    finally:
        if host.started:
            host.stop(timeout=1.0)


def test_broker_plugin_snapshot_metrics_and_zpages_quarantine_counters() -> None:
    """Verify BrokerPlugin.snapshot_metrics and /brokerz report total_quarantined and total_disposed."""
    zpages = ZPagesRegistry("broker-telemetry-test")
    recorder = DbPoolRecorder()
    plugin = BrokerPlugin(
        BrokerConfig(pool_size=2, max_overflow=0, acquire_timeout_ms=50),
        zpages=zpages,
        otel_recorder=recorder,
        name="telemetry_pool",
    )
    transport = plugin.transport
    assert isinstance(transport, SyncBrokerTransport)
    lease = transport.acquire(worker_id=91001, bind_key="telemetry_pool")
    reclaimed = transport.reclaim_worker_leases(91001)
    assert len(reclaimed) == 1
    assert reclaimed[0].slot_index == lease.slot_index

    mid_sample = plugin.snapshot_metrics()
    assert isinstance(mid_sample, DbPoolMetricSample)
    assert mid_sample.quarantined == 1
    assert mid_sample.total_quarantined == 1
    assert mid_sample.total_reclaimed == 1
    assert mid_sample.total_disposed == 0

    transport.dispose_quarantined(reclaimed[0].slot_index, reclaimed[0].generation)
    end_sample = plugin.snapshot_metrics()
    assert end_sample.quarantined == 0
    assert end_sample.total_quarantined == 1
    assert end_sample.total_reclaimed == 1
    assert end_sample.total_disposed == 1
    assert len(recorder.samples) == 2

    status_code, payload = zpages.handle_zpage("/brokerz")
    assert status_code == 200
    body = decode_json(payload)
    assert body["brokers"]["telemetry_pool"]["total_quarantined"] == 1
    assert body["brokers"]["telemetry_pool"]["total_reclaimed"] == 1
    assert body["brokers"]["telemetry_pool"]["total_disposed"] == 1
    assert body["brokers"]["telemetry_pool"]["quarantined"] == 0
    assert body["brokers"]["telemetry_pool"]["active_leases"] == 0


def _child_hold_partition_lease(
    shm_name: str,
    pool_size: int,
    max_overflow: int,
    pool_name: str,
    child_conn: Any,
) -> None:
    """Attach to a named broker segment, acquire one partitioned lease, notify parent, and pause."""
    cfg = BrokerConfig(pool_size=pool_size, max_overflow=max_overflow, shm_name=shm_name, role="worker")
    transport = SyncBrokerTransport(cfg)
    transport.register_partition(pool_name, pool_size=pool_size, max_overflow=max_overflow)
    lease = transport.acquire(worker_id=os.getpid(), bind_key=pool_name, timeout_ms=1000)
    child_conn.send((os.getpid(), lease.slot_index, lease.generation))
    child_conn.close()
    threading.Event().wait()


def test_lease_broker_partition_lookup_stats_and_unpartitioned_reclaim() -> None:
    """Verify lookup_partition, partition_stats counters, and pool_id presence on reclaim_worker_leases."""
    broker = LeaseBroker(pool_size=3, max_overflow=1)
    key_hash = 0x1A2B3C4D5E6F7788
    assert broker.lookup_partition(key_hash) is None
    assert broker.partition_stats(key_hash) is None

    pool_id = broker.register_partition(key_hash, pool_size=1, max_overflow=0)
    assert broker.lookup_partition(key_hash) == pool_id

    part_grant = broker.try_acquire_in(pool_id, worker_pid=71001, bind_key_hash=key_hash)
    assert part_grant is not None
    mid_stats = broker.partition_stats(key_hash)
    assert isinstance(mid_stats, PartitionStats)
    assert mid_stats.pool_id == pool_id
    assert mid_stats.pool_size == 1
    assert mid_stats.max_overflow == 0
    assert mid_stats.active_leases == 1
    assert mid_stats.total_acquired == 1

    unpart_grant = broker.try_acquire(worker_pid=71002)
    assert unpart_grant is not None
    unpart_reclaimed = broker.reclaim_worker_leases(71002)
    assert len(unpart_reclaimed) == 1
    assert unpart_reclaimed[0].slot_index == unpart_grant.slot_index
    assert unpart_reclaimed[0].generation == unpart_grant.generation + 1
    assert unpart_reclaimed[0].pool_id is None
    assert "pool_id=None" in repr(unpart_reclaimed[0])
    broker.dispose_quarantined(unpart_reclaimed[0].slot_index, unpart_reclaimed[0].generation)

    part_reclaimed = broker.reclaim_worker_leases(71001)
    assert len(part_reclaimed) == 1
    assert part_reclaimed[0].generation == part_grant.generation + 1
    assert part_reclaimed[0].pool_id == pool_id
    assert f"pool_id={pool_id}" in repr(part_reclaimed[0])
    quar_stats = broker.partition_stats(key_hash)
    assert quar_stats is not None
    assert quar_stats.active_leases == 0
    assert quar_stats.quarantined == 1
    assert quar_stats.total_quarantined == 1
    assert quar_stats.total_reclaimed == 1
    assert quar_stats.total_disposed == 0

    broker.dispose_quarantined(part_reclaimed[0].slot_index, part_reclaimed[0].generation)
    end_stats = broker.partition_stats(key_hash)
    assert end_stats is not None
    assert end_stats.active_leases == 0
    assert end_stats.quarantined == 0
    assert end_stats.total_acquired == 1
    assert end_stats.total_reclaimed == 1
    assert end_stats.total_quarantined == 1
    assert end_stats.total_disposed == 1


def test_broker_plugin_multiprocess_sigkill_reclaim_metrics_parity() -> None:
    """Verify BrokerPlugin and Transport.metrics report exact SHM counters after child SIGKILL reclaim."""
    shm_name = unique_shm_name("mpplug")
    zpages = ZPagesRegistry("broker-mp-plugin-test")
    recorder = DbPoolRecorder()
    plugin = BrokerPlugin(
        BrokerConfig(pool_size=2, max_overflow=0, acquire_timeout_ms=100, shm_name=shm_name),
        zpages=zpages,
        otel_recorder=recorder,
        name="crash_pool",
    )
    transport = plugin.transport
    assert isinstance(transport, SyncBrokerTransport)
    proc: Any = None
    try:
        transport.register_partition("crash_pool", pool_size=2, max_overflow=0)
        ctx = mp.get_context("spawn")
        parent_conn, child_conn = ctx.Pipe(duplex=False)
        proc = ctx.Process(
            target=_child_hold_partition_lease,
            args=(shm_name, 2, 0, "crash_pool", child_conn),
        )
        proc.start()
        child_conn.close()
        try:
            assert parent_conn.poll(10.0)
            dead_pid, slot_idx, gen = parent_conn.recv()
        finally:
            parent_conn.close()

        before_sample = plugin.snapshot_metrics()
        assert before_sample.active_leases == 1
        assert before_sample.total_reclaimed == 0

        proc.kill()
        proc.join(timeout=5)
        reclaimed = transport.reclaim_worker_leases(dead_pid)
        assert len(reclaimed) == 1
        assert reclaimed[0].slot_index == slot_idx
        assert reclaimed[0].generation == gen + 1
        assert reclaimed[0].pool_id == transport.metrics().pools["crash_pool"].pool_id

        mid_sample = plugin.snapshot_metrics()
        mid_pool = transport.metrics().pools["crash_pool"]
        assert mid_sample.active_leases == 0
        assert mid_sample.quarantined == 1
        assert mid_sample.total_reclaimed == 1
        assert mid_sample.total_quarantined == 1
        assert mid_pool.active_leases == 0
        assert mid_pool.quarantined == 1
        assert mid_pool.total_reclaimed == 1
        assert mid_pool.total_acquired == 1

        transport.dispose_quarantined(slot_idx, reclaimed[0].generation)
        end_sample = plugin.snapshot_metrics()
        end_pool = plugin.transport.metrics().pools["crash_pool"]
        assert end_sample.active_leases == 0
        assert end_sample.quarantined == 0
        assert end_sample.total_reclaimed == 1
        assert end_sample.total_quarantined == 1
        assert end_sample.total_disposed == 1
        assert end_pool.active_leases == 0
        assert end_pool.total_reclaimed == 1
        assert end_pool.total_disposed == 1

        status_code, payload = zpages.handle_zpage("/brokerz")
        assert status_code == 200
        body = decode_json(payload)
        assert body["brokers"]["crash_pool"]["total_reclaimed"] == 1
        assert body["brokers"]["crash_pool"]["total_quarantined"] == 1
        assert body["brokers"]["crash_pool"]["total_disposed"] == 1
        assert body["brokers"]["crash_pool"]["active_leases"] == 0
    finally:
        if proc is not None and proc.is_alive():
            proc.kill()
            proc.join(timeout=5)
        plugin.transport.unlink()
        plugin.transport.close()


def test_broker_host_on_dispose_failure_surfaces_error_and_still_disposes_slot(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify rollback + on_dispose failure increments disposal_errors, notifies callback, and still disposes slot."""
    captured_errors: list[tuple[int, int, Exception]] = []
    host = BrokerHost(
        BrokerConfig(pool_size=1, max_overflow=0, acquire_timeout_ms=50),
        on_disposal_error=lambda lease, exc: captured_errors.append((lease.slot_index, lease.generation, exc)),
    )
    host.start()
    try:

        def _rollback_fail(_lease: Any) -> None:
            raise RuntimeError("simulated rollback failure")

        def _dispose_fail(_lease: Any) -> None:
            raise RuntimeError("simulated on_dispose failure")

        host.register_session_hooks(on_rollback=_rollback_fail, on_dispose=_dispose_fail)
        lease = host.transport.acquire(worker_id=82001)

        with caplog.at_level(logging.WARNING, logger="vertebra.extensions.broker.host"):
            reclaimed = host.on_worker_exit(82001)

        assert reclaimed == 1
        assert host.rollback_errors == 1
        assert host.disposal_errors == 1
        assert host.last_disposal_error is not None
        assert "on_dispose" in host.last_disposal_error
        assert "simulated on_dispose failure" in host.last_disposal_error
        assert len(captured_errors) == 1
        assert captured_errors[0][0] == lease.slot_index
        assert isinstance(captured_errors[0][2], RuntimeError)
        assert host.transport.quarantined_count() == 0
        assert any(
            "simulated on_dispose failure" in rec.message or "simulated on_dispose failure" in str(rec.args)
            for rec in caplog.records
        )

        host_status = host.status()
        assert host_status["rollback_errors"] == 1
        assert host_status["disposal_errors"] == 1
        assert host_status["disposed_leases"] == 0
        assert host_status["last_disposal_error"] == host.last_disposal_error

        report = host.stop(timeout=2.0)
        assert isinstance(report, ShutdownReport)
        assert report.completed is True
        assert report.rollback_errors == 1
        assert report.disposal_errors == 1
        assert report.disposed_leases == 0
        assert report.last_disposal_error is not None
        assert "simulated on_dispose failure" in report.last_disposal_error
    finally:
        if host.started:
            host.stop(timeout=1.0)


@pytest.mark.parametrize(
    ("exc_factory", "expected_error_name"),
    [
        (lambda: BrokerAttachError("simulated broker dispose error"), "BrokerAttachError"),
        (lambda: RuntimeError("simulated runtime dispose error"), "RuntimeError"),
    ],
)
def test_broker_host_dispose_quarantined_failure_isolated_across_batch(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    exc_factory: Any,
    expected_error_name: str,
) -> None:
    """Verify dispose_quarantined failure surfaces without incrementing disposed_leases or blocking batch recovery."""
    captured_errors: list[tuple[int, int, str]] = []
    host = BrokerHost(BrokerConfig(pool_size=2, max_overflow=0, acquire_timeout_ms=50))
    host.start()
    try:
        lease_first = host.transport.acquire(worker_id=83001)
        lease_second = host.transport.acquire(worker_id=83001)
        failed_slot = lease_first.slot_index
        healthy_slot = lease_second.slot_index

        def _on_error(lease: Any, exc: Exception) -> None:
            captured_errors.append((lease.slot_index, lease.generation, type(exc).__name__))
            raise ValueError("callback failure must not abort batch recovery")

        host.register_session_hooks(
            on_rollback=lambda _lease: None,
            on_disposal_error=_on_error,
        )

        orig_dispose = host.transport.dispose_quarantined

        def _flaky_dispose(slot_index: int, generation: int) -> None:
            if slot_index == failed_slot:
                raise exc_factory()
            orig_dispose(slot_index, generation)

        monkeypatch.setattr(host.transport, "dispose_quarantined", _flaky_dispose)

        with caplog.at_level(logging.WARNING, logger="vertebra.extensions.broker.host"):
            reclaimed = host.on_worker_exit(83001)

        assert reclaimed == 2
        assert host.disposal_errors == 1
        assert host.last_disposal_error is not None
        assert expected_error_name in host.last_disposal_error
        assert "dispose_quarantined" in host.last_disposal_error
        assert len(captured_errors) == 1
        assert captured_errors[0][0] == failed_slot
        assert captured_errors[0][2] == expected_error_name
        assert any(rec.levelname == "WARNING" for rec in caplog.records)

        host_status = host.status()
        assert host_status["rolled_back_leases"] == 2
        assert host_status["disposed_leases"] == 1
        assert host_status["disposal_errors"] == 1
        assert host_status["last_disposal_error"] == host.last_disposal_error

        orig_dispose(failed_slot, lease_first.generation + 1)
        reacquired = host.transport.acquire(worker_id=83002)
        assert reacquired.slot_index in (failed_slot, healthy_slot)
        reacquired.release()

        report = host.stop(timeout=2.0)
        assert report.completed is True
        assert report.rolled_back_leases == 2
        assert report.disposed_leases == 1
        assert report.disposal_errors == 1
        assert report.last_disposal_error is not None
        assert expected_error_name in report.last_disposal_error
    finally:
        if host.started:
            host.stop(timeout=1.0)


def test_broker_host_pool_shutdown_continues_and_records_close_errors(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify _close_registered_pools continues closing remaining pools and records close errors."""
    host = BrokerHost(BrokerConfig(pool_size=1, max_overflow=0, acquire_timeout_ms=50))
    host.start()
    closed_calls: list[tuple[int, int]] = []
    try:
        host.register_engine_pool(pool_id=101, dialect_tag=6, engine_pool_id=9001)
        host.register_engine_pool(pool_id=102, dialect_tag=6, engine_pool_id=9002)

        def _fake_close_pool(dialect_tag: int, engine_pool_id: int) -> None:
            closed_calls.append((dialect_tag, engine_pool_id))
            if engine_pool_id == 9001:
                raise RuntimeError("simulated pool close failure")

        monkeypatch.setattr(
            broker_host_mod,
            "BrokerEngineRegistry",
            types.SimpleNamespace(
                close_pool=_fake_close_pool,
                open_pool=BrokerEngineRegistry.open_pool,
                execute=BrokerEngineRegistry.execute,
            ),
        )

        with caplog.at_level(logging.WARNING, logger="vertebra.extensions.broker.host"):
            report = host.stop(timeout=2.0)

        assert closed_calls == [(6, 9001), (6, 9002)]
        assert report.completed is True
        assert report.closed_pools == 1
        assert report.pool_close_errors == 1
        assert report.last_pool_close_error is not None
        assert "simulated pool close failure" in report.last_pool_close_error
        assert host.pool_close_errors == 1
        assert host.last_pool_close_error == report.last_pool_close_error
        assert host.status()["pool_close_errors"] == 1
        assert any(
            "simulated pool close failure" in rec.message or "simulated pool close failure" in str(rec.args)
            for rec in caplog.records
        )
    finally:
        if host.started:
            host.stop(timeout=1.0)


@pytest.mark.parametrize("method", ["reclaim_worker", "reclaim_worker_leases"])
def test_reclaim_worker_updates_pinned_sessions_and_pool_counters_parity(method: str) -> None:
    """Verify reclaim_worker clears _pinned_sessions and updates _pool_counters identically to reclaim_worker_leases."""
    transport = SyncBrokerTransport(BrokerConfig(pool_size=3, max_overflow=1))
    try:
        part_id = transport.register_partition("orders", pool_size=2, max_overflow=1)
        pinned_lease = transport.pin_session("sess-reclaim", bind_key="orders", partition=part_id)
        other_pid = os.getpid() + 50_000
        other_lease = transport.acquire(worker_id=other_pid, bind_key="orders", partition=part_id)

        assert transport.get_pinned_session("sess-reclaim") is pinned_lease
        assert transport._pool_counters["orders"]["active_leases"] == 2
        assert transport._pool_counters["orders"]["quarantined"] == 0

        if method == "reclaim_worker":
            reclaimed_count = transport.reclaim_worker(os.getpid())
            assert reclaimed_count == 1
        else:
            reclaimed_leases = transport.reclaim_worker_leases(os.getpid())
            assert len(reclaimed_leases) == 1

        assert pinned_lease.quarantined is True
        assert pinned_lease.is_released is True
        assert transport.get_pinned_session("sess-reclaim") is None
        assert transport._pinned_sessions == {}
        assert transport._pool_counters["orders"]["active_leases"] == 1
        assert transport._pool_counters["orders"]["quarantined"] == 1
        assert transport._pool_counters["orders"]["total_reclaimed"] == 1
        assert transport._pool_counters["orders"]["total_quarantined"] == 1

        snap = transport.metrics()
        pool_snap = snap.pools["orders"]
        assert pool_snap.active_leases == 1
        assert pool_snap.quarantined == 1
        assert pool_snap.total_reclaimed == 1
        assert pool_snap.total_quarantined == 1

        assert transport.release(other_lease.lease_id) is True
        transport.dispose_quarantined(pinned_lease.slot_index, pinned_lease.generation + 1)
        end_snap = transport.metrics().pools["orders"]
        assert end_snap.active_leases == 0
        assert end_snap.quarantined == 0
        assert end_snap.total_disposed == 1
    finally:
        transport.close()


def _exec_broker_rpc(dialect_tag: int, engine_pool_id: int, req: DBRPCRequest) -> Any:
    """Encode, execute, and decode one DBRPC request against BrokerEngineRegistry."""
    raw = BrokerEngineRegistry.execute(dialect_tag, engine_pool_id, encode_dbrpc_request(req))
    return decode_dbrpc_response(raw)


def _extract_broker_rows(resp: Any) -> tuple[tuple[Any, ...], ...]:
    """Decode rows from either inline DBRPC rows or a VTBARROW SHM segment."""
    if resp.rows is not None:
        return tuple(tuple(row) for row in resp.rows)
    assert resp.arrow_shm is not None
    cursor = read_arrow_shm(read_shm_bytes(resp.arrow_shm))
    cols = cursor.columns
    return tuple(tuple(row[col] for col in cols) for row in cursor.to_pylist())


@pytest.mark.parametrize(
    ("engine", "dialect_tag"),
    [
        pytest.param("duckdb", 6, id="duckdb"),
        pytest.param("sqlite", 3, id="sqlite"),
    ],
)
def test_broker_host_engine_capsules_two_worker_interleaved_isolation_and_lease_expiry(
    tmp_path: Path,
    engine: str,
    dialect_tag: int,
) -> None:
    """Verify pool_size=2 per-lease transaction isolation, rollback, and stale-generation fencing."""
    BrokerEngineDiscovery.register_installed()
    dsn = f"duckdb:///{tmp_path / 'iso.duckdb'}" if engine == "duckdb" else str(tmp_path / "iso.sqlite")
    host = BrokerHost(
        BrokerConfig(
            pool_size=2,
            max_overflow=0,
            acquire_timeout_ms=200,
            lease_ttl_ms=250,
        )
    )
    host.start()
    try:
        part_id = host.transport.register_partition("iso", pool_size=2, max_overflow=0)
        engine_pool_id = host.open_engine_pool(part_id, dialect_tag, dsn, 2)

        ddl_resp = _exec_broker_rpc(
            dialect_tag,
            engine_pool_id,
            DBRPCRequest(
                version=DBRPC_VERSION,
                op=int(DBRPCOp.EXECUTE),
                request_id=1,
                lease_slot=0,
                lease_generation=0,
                sql="CREATE TABLE iso_items (id INTEGER PRIMARY KEY, label TEXT)",
            ),
        )
        assert ddl_resp.status == 0, ddl_resp.error_message

        lease_a = host.transport.acquire(worker_id=95001, bind_key="iso")
        lease_b = host.transport.acquire(worker_id=95002, bind_key="iso")
        try:
            assert lease_a.slot_index != lease_b.slot_index

            begin_a = _exec_broker_rpc(
                dialect_tag,
                engine_pool_id,
                DBRPCRequest(
                    version=DBRPC_VERSION,
                    op=int(DBRPCOp.BEGIN),
                    request_id=10,
                    lease_slot=lease_a.slot_index,
                    lease_generation=lease_a.generation,
                ),
            )
            assert begin_a.status == 0, begin_a.error_message

            ins_a = _exec_broker_rpc(
                dialect_tag,
                engine_pool_id,
                DBRPCRequest(
                    version=DBRPC_VERSION,
                    op=int(DBRPCOp.EXECUTE),
                    request_id=11,
                    lease_slot=lease_a.slot_index,
                    lease_generation=lease_a.generation,
                    sql="INSERT INTO iso_items VALUES (?, ?)",
                    params=(1, "from_a"),
                ),
            )
            assert ins_a.status == 0, ins_a.error_message

            begin_b = _exec_broker_rpc(
                dialect_tag,
                engine_pool_id,
                DBRPCRequest(
                    version=DBRPC_VERSION,
                    op=int(DBRPCOp.BEGIN),
                    request_id=20,
                    lease_slot=lease_b.slot_index,
                    lease_generation=lease_b.generation,
                ),
            )
            assert begin_b.status == 0, begin_b.error_message

            sel_b = _exec_broker_rpc(
                dialect_tag,
                engine_pool_id,
                DBRPCRequest(
                    version=DBRPC_VERSION,
                    op=int(DBRPCOp.EXECUTE),
                    request_id=21,
                    lease_slot=lease_b.slot_index,
                    lease_generation=lease_b.generation,
                    sql="SELECT count(*) FROM iso_items WHERE id = 1",
                ),
            )
            assert sel_b.status == 0, sel_b.error_message
            assert _extract_broker_rows(sel_b) == ((0,),)

            if engine == "duckdb":
                ins_b = _exec_broker_rpc(
                    dialect_tag,
                    engine_pool_id,
                    DBRPCRequest(
                        version=DBRPC_VERSION,
                        op=int(DBRPCOp.EXECUTE),
                        request_id=22,
                        lease_slot=lease_b.slot_index,
                        lease_generation=lease_b.generation,
                        sql="INSERT INTO iso_items VALUES (?, ?)",
                        params=(2, "from_b"),
                    ),
                )
                assert ins_b.status == 0, ins_b.error_message

                rb_a = _exec_broker_rpc(
                    dialect_tag,
                    engine_pool_id,
                    DBRPCRequest(
                        version=DBRPC_VERSION,
                        op=int(DBRPCOp.ROLLBACK),
                        request_id=12,
                        lease_slot=lease_a.slot_index,
                        lease_generation=lease_a.generation,
                    ),
                )
                assert rb_a.status == 0, rb_a.error_message

                commit_b = _exec_broker_rpc(
                    dialect_tag,
                    engine_pool_id,
                    DBRPCRequest(
                        version=DBRPC_VERSION,
                        op=int(DBRPCOp.COMMIT),
                        request_id=23,
                        lease_slot=lease_b.slot_index,
                        lease_generation=lease_b.generation,
                    ),
                )
                assert commit_b.status == 0, commit_b.error_message
            else:
                rb_a = _exec_broker_rpc(
                    dialect_tag,
                    engine_pool_id,
                    DBRPCRequest(
                        version=DBRPC_VERSION,
                        op=int(DBRPCOp.ROLLBACK),
                        request_id=12,
                        lease_slot=lease_a.slot_index,
                        lease_generation=lease_a.generation,
                    ),
                )
                assert rb_a.status == 0, rb_a.error_message

                ins_b = _exec_broker_rpc(
                    dialect_tag,
                    engine_pool_id,
                    DBRPCRequest(
                        version=DBRPC_VERSION,
                        op=int(DBRPCOp.EXECUTE),
                        request_id=22,
                        lease_slot=lease_b.slot_index,
                        lease_generation=lease_b.generation,
                        sql="INSERT INTO iso_items VALUES (?, ?)",
                        params=(2, "from_b"),
                    ),
                )
                assert ins_b.status == 0, ins_b.error_message

                commit_b = _exec_broker_rpc(
                    dialect_tag,
                    engine_pool_id,
                    DBRPCRequest(
                        version=DBRPC_VERSION,
                        op=int(DBRPCOp.COMMIT),
                        request_id=23,
                        lease_slot=lease_b.slot_index,
                        lease_generation=lease_b.generation,
                    ),
                )
                assert commit_b.status == 0, commit_b.error_message
        finally:
            lease_a.release()
            lease_b.release()

        after_commit = _exec_broker_rpc(
            dialect_tag,
            engine_pool_id,
            DBRPCRequest(
                version=DBRPC_VERSION,
                op=int(DBRPCOp.EXECUTE),
                request_id=30,
                lease_slot=0,
                lease_generation=0,
                sql="SELECT id, label FROM iso_items ORDER BY id",
            ),
        )
        assert after_commit.status == 0, after_commit.error_message
        assert _extract_broker_rows(after_commit) == ((2, "from_b"),)

        lease_c = host.transport.acquire(worker_id=95003, bind_key="iso")
        begin_c = _exec_broker_rpc(
            dialect_tag,
            engine_pool_id,
            DBRPCRequest(
                version=DBRPC_VERSION,
                op=int(DBRPCOp.BEGIN),
                request_id=40,
                lease_slot=lease_c.slot_index,
                lease_generation=lease_c.generation,
            ),
        )
        assert begin_c.status == 0, begin_c.error_message
        ins_c = _exec_broker_rpc(
            dialect_tag,
            engine_pool_id,
            DBRPCRequest(
                version=DBRPC_VERSION,
                op=int(DBRPCOp.EXECUTE),
                request_id=41,
                lease_slot=lease_c.slot_index,
                lease_generation=lease_c.generation,
                sql="INSERT INTO iso_items VALUES (?, ?)",
                params=(3, "crashed_c"),
            ),
        )
        assert ins_c.status == 0, ins_c.error_message

        assert host.on_worker_exit(95003) == 1
        post_exit_count = _exec_broker_rpc(
            dialect_tag,
            engine_pool_id,
            DBRPCRequest(
                version=DBRPC_VERSION,
                op=int(DBRPCOp.EXECUTE),
                request_id=42,
                lease_slot=0,
                lease_generation=0,
                sql="SELECT count(*) FROM iso_items WHERE id = 3",
            ),
        )
        assert post_exit_count.status == 0, post_exit_count.error_message
        assert _extract_broker_rows(post_exit_count) == ((0,),)

        stale_exec_after_exit = _exec_broker_rpc(
            dialect_tag,
            engine_pool_id,
            DBRPCRequest(
                version=DBRPC_VERSION,
                op=int(DBRPCOp.EXECUTE),
                request_id=43,
                lease_slot=lease_c.slot_index,
                lease_generation=lease_c.generation,
                sql="INSERT INTO iso_items VALUES (?, ?)",
                params=(30, "stale_after_exit"),
            ),
        )
        assert stale_exec_after_exit.status != 0
        assert "stale" in (stale_exec_after_exit.error_message or "").lower()

        stale_commit_after_exit = _exec_broker_rpc(
            dialect_tag,
            engine_pool_id,
            DBRPCRequest(
                version=DBRPC_VERSION,
                op=int(DBRPCOp.COMMIT),
                request_id=44,
                lease_slot=lease_c.slot_index,
                lease_generation=lease_c.generation,
            ),
        )
        assert stale_commit_after_exit.status != 0
        assert "stale" in (stale_commit_after_exit.error_message or "").lower()

        lease_exp = host.transport.acquire(worker_id=95004, bind_key="iso")
        lease_hold = host.transport.acquire(worker_id=95005, bind_key="iso")
        lease_reacquired: Any = None
        try:
            begin_exp = _exec_broker_rpc(
                dialect_tag,
                engine_pool_id,
                DBRPCRequest(
                    version=DBRPC_VERSION,
                    op=int(DBRPCOp.BEGIN),
                    request_id=50,
                    lease_slot=lease_exp.slot_index,
                    lease_generation=lease_exp.generation,
                ),
            )
            assert begin_exp.status == 0, begin_exp.error_message
            ins_exp = _exec_broker_rpc(
                dialect_tag,
                engine_pool_id,
                DBRPCRequest(
                    version=DBRPC_VERSION,
                    op=int(DBRPCOp.EXECUTE),
                    request_id=51,
                    lease_slot=lease_exp.slot_index,
                    lease_generation=lease_exp.generation,
                    sql="INSERT INTO iso_items VALUES (?, ?)",
                    params=(4, "expired_d"),
                ),
            )
            assert ins_exp.status == 0, ins_exp.error_message

            host.transport._native.heartbeat(lease_hold.slot_index, lease_hold.generation)
            reaped = 0
            deadline = time.monotonic() + 2.0
            while reaped == 0 and time.monotonic() < deadline:
                time.sleep(0.025)
                host.transport._native.heartbeat(lease_hold.slot_index, lease_hold.generation)
                reaped = host.transport._native.reap_expired()
            assert reaped >= 1

            lease_reacquired = host.transport.acquire(worker_id=95006, bind_key="iso")
            assert lease_reacquired.slot_index == lease_exp.slot_index
            assert lease_reacquired.generation > lease_exp.generation

            evict_check = _exec_broker_rpc(
                dialect_tag,
                engine_pool_id,
                DBRPCRequest(
                    version=DBRPC_VERSION,
                    op=int(DBRPCOp.EXECUTE),
                    request_id=52,
                    lease_slot=lease_reacquired.slot_index,
                    lease_generation=lease_reacquired.generation,
                    sql="SELECT count(*) FROM iso_items WHERE id = 4",
                ),
            )
            assert evict_check.status == 0, evict_check.error_message
            assert _extract_broker_rows(evict_check) == ((0,),)

            stale_exec_after_reap = _exec_broker_rpc(
                dialect_tag,
                engine_pool_id,
                DBRPCRequest(
                    version=DBRPC_VERSION,
                    op=int(DBRPCOp.EXECUTE),
                    request_id=53,
                    lease_slot=lease_exp.slot_index,
                    lease_generation=lease_exp.generation,
                    sql="INSERT INTO iso_items VALUES (?, ?)",
                    params=(40, "stale_after_reap"),
                ),
            )
            assert stale_exec_after_reap.status != 0
            assert "stale" in (stale_exec_after_reap.error_message or "").lower()

            stale_commit_after_reap = _exec_broker_rpc(
                dialect_tag,
                engine_pool_id,
                DBRPCRequest(
                    version=DBRPC_VERSION,
                    op=int(DBRPCOp.COMMIT),
                    request_id=54,
                    lease_slot=lease_exp.slot_index,
                    lease_generation=lease_exp.generation,
                ),
            )
            assert stale_commit_after_reap.status != 0
            assert "stale" in (stale_commit_after_reap.error_message or "").lower()
        finally:
            if lease_reacquired is not None:
                lease_reacquired.release()
            lease_hold.release()
    finally:
        if host.started:
            host.stop(timeout=2.0)


def test_broker_host_startup_rejects_worker_timeout_and_cleans_up(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify BrokerHost rejects worker role without transport, fails on readiness timeout, and stops idempotently."""
    with pytest.raises(ValueError, match="owner role"):
        BrokerHost(BrokerConfig(pool_size=1, max_overflow=0, role="worker"))

    host = BrokerHost(
        BrokerConfig(pool_size=1, max_overflow=0, socket_path="/tmp/vtb-never-bound.sock", attach_secret="s")
    )
    wait_entered = threading.Event()
    wait_release = threading.Event()
    wait_timeouts: list[float] = []
    discovery_called = False
    attach_server_created = False

    def _fake_wait(_ready_evt: threading.Event, timeout: float = 5.0) -> bool:
        wait_timeouts.append(timeout)
        wait_entered.set()
        wait_release.wait(timeout=2.0)
        return False

    def _fake_discover() -> tuple[int, ...]:
        nonlocal discovery_called
        discovery_called = True
        return ()

    def _fake_attach_server(*_args: Any, **_kwargs: Any) -> Any:
        nonlocal attach_server_created
        attach_server_created = True
        raise AssertionError("attach server must not be created after executor timeout")

    monkeypatch.setattr(host._executor, "_wait_ready", _fake_wait)
    monkeypatch.setattr(
        "vertebra.extensions.broker.host.BrokerEngineDiscovery.register_installed",
        staticmethod(_fake_discover),
    )
    monkeypatch.setattr("vertebra.extensions.broker.host.BrokerAttachServer", _fake_attach_server)

    start_errors: list[BaseException] = []

    def _run_start() -> None:
        try:
            host.start()
        except BaseException as exc:
            start_errors.append(exc)

    starter = threading.Thread(target=_run_start, daemon=True)
    starter.start()
    assert wait_entered.wait(timeout=2.0)

    status_while_waiting = host.status()
    assert status_while_waiting["started"] is False
    wait_release.set()
    starter.join(timeout=2.0)
    assert not starter.is_alive()
    assert len(start_errors) == 1
    assert isinstance(start_errors[0], BrokerAttachError)
    assert "ready" in str(start_errors[0])

    assert wait_timeouts == [5.0]
    assert host.started is False
    assert host.owning_thread_id is None
    assert host._executor._thread is None
    assert discovery_called is False
    assert attach_server_created is False

    report1 = host.stop(timeout=1.0)
    report2 = host.stop(timeout=1.0)
    assert report1.completed is True
    assert report2.completed is True

    attach_fail_host = BrokerHost(
        BrokerConfig(pool_size=1, max_overflow=0, socket_path="/tmp/vtb-fail-attach.sock", attach_secret="s")
    )
    attach_stop_calls: list[bool] = []

    class _FailingAttachServer:
        def __init__(self, *_args: Any, **_kwargs: Any) -> None:
            return None

        def start(self) -> None:
            raise BrokerAttachError("mock attach bind failure")

        def stop(self) -> None:
            attach_stop_calls.append(True)

    monkeypatch.setattr("vertebra.extensions.broker.host.BrokerAttachServer", _FailingAttachServer)
    try:
        with pytest.raises(BrokerAttachError, match="mock attach bind failure"):
            attach_fail_host.start()
        assert attach_stop_calls == [True]
        assert attach_fail_host.started is False
        assert attach_fail_host._attach_server is None
        assert attach_fail_host.owning_thread_id is None
        assert attach_fail_host._executor._thread is None
    finally:
        attach_fail_host.stop(timeout=1.0)


def test_broker_host_recovery_counters_fencing_and_sanitization(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify recovery counts only completed actions, fences reclaimed g+1 generation, preserves newer registrations, and sanitizes errors."""
    host = BrokerHost(BrokerConfig(pool_size=2, max_overflow=0, acquire_timeout_ms=50))
    host.start()
    sent_rollbacks: list[tuple[int, int, int, int]] = []
    disposal_calls: list[tuple[int, int]] = []
    try:
        lease_no_route = host.transport.acquire(worker_id=95001)
        assert host.on_worker_exit(95001) == 1
        st = host.status()
        assert st["rolled_back_leases"] == 0
        assert st["rollback_errors"] == 0
        assert st["disposed_leases"] == 1
        _ = lease_no_route

        def _ok_rollback(dialect_tag: int, engine_pool_id: int, frame: bytes) -> bytes:
            hdr, _ = decode_dbrpc_request(frame)
            sent_rollbacks.append((dialect_tag, engine_pool_id, hdr.lease_slot, hdr.lease_generation))
            return encode_dbrpc_response(DBRPCResponse(request_id=hdr.request_id, status=0, rowcount=0))

        class _RollbackRegistryProxy:
            execute = staticmethod(_ok_rollback)

        monkeypatch.setattr("vertebra.extensions.broker.host.BrokerEngineRegistry", _RollbackRegistryProxy)

        lease_eng = host.transport.acquire(worker_id=95002)
        orig_gen = lease_eng.generation
        host.register_lease_session(lease_eng.slot_index, 0, dialect_tag=3, engine_pool_id=11)
        host.register_lease_session(
            lease_eng.slot_index,
            orig_gen,
            dialect_tag=3,
            engine_pool_id=22,
            on_dispose=lambda rec: disposal_calls.append((rec.slot_index, rec.generation)),
        )
        host.register_lease_session(lease_eng.slot_index, orig_gen + 5, dialect_tag=3, engine_pool_id=99)

        assert host.on_worker_exit(95002) == 1
        assert sent_rollbacks == [(3, 22, lease_eng.slot_index, orig_gen + 1)]
        assert disposal_calls == [(lease_eng.slot_index, orig_gen + 1)]
        assert (lease_eng.slot_index, 0) not in host._lease_sessions
        assert (lease_eng.slot_index, orig_gen) not in host._lease_sessions
        assert (lease_eng.slot_index, orig_gen + 5) in host._lease_sessions

        st2 = host.status()
        assert st2["rolled_back_leases"] == 1
        assert st2["disposed_leases"] == 2

        def _wrong_id_rollback(_dialect_tag: int, _engine_pool_id: int, frame: bytes) -> bytes:
            hdr, _ = decode_dbrpc_request(frame)
            return encode_dbrpc_response(DBRPCResponse(request_id=hdr.request_id + 1, status=0, rowcount=0))

        class _WrongIdRegistryProxy:
            execute = staticmethod(_wrong_id_rollback)

        monkeypatch.setattr("vertebra.extensions.broker.host.BrokerEngineRegistry", _WrongIdRegistryProxy)
        lease_bad_id = host.transport.acquire(worker_id=95003)
        host.register_lease_session(
            lease_bad_id.slot_index,
            lease_bad_id.generation,
            dialect_tag=3,
            engine_pool_id=22,
            on_dispose=lambda _rec: (_ for _ in ()).throw(
                RuntimeError("password=topsecret SELECT * FROM users WHERE pin='1234'")
            ),
        )
        assert host.on_worker_exit(95003) == 1
        st3 = host.status()
        assert st3["rolled_back_leases"] == 1
        assert st3["rollback_errors"] == 1
        assert st3["disposal_errors"] == 1
        assert st3["disposed_leases"] == 2
        assert st3["last_disposal_error"] is not None
        assert "topsecret" not in st3["last_disposal_error"]
        assert "SELECT" not in st3["last_disposal_error"]
    finally:
        host.stop(timeout=2.0)


def test_sqlite_broker_v2_named_params_transaction_and_arrow_streaming() -> None:
    """Verify real SQLite capsule interop with v2 named params, savepoints/rollback, and multi-region Arrow streaming."""
    BrokerEngineDiscovery.register_installed()
    pool_id = BrokerEngineRegistry.open_pool(3, ":memory:", 2)
    transport = SyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0))
    lease = transport.acquire(worker_id=96001)
    try:
        transport.execute_dbrpc(3, pool_id, DBRPCOp.EXECUTE, sql="CREATE TABLE kv (k TEXT, v INT)", lease=lease)
        transport.begin_transaction(lease, dialect_tag=3, engine_pool_id=pool_id)
        transport.execute_dbrpc(
            3,
            pool_id,
            DBRPCOp.EXECUTE,
            sql="INSERT INTO kv (k, v) VALUES (:k, :v)",
            params={"v": 10, "k": "keep"},
            lease=lease,
        )
        transport.savepoint(lease, "sp_inner", dialect_tag=3, engine_pool_id=pool_id)
        transport.execute_dbrpc(
            3,
            pool_id,
            DBRPCOp.EXECUTE,
            sql="INSERT INTO kv (k, v) VALUES (:k, :v)",
            params={"v": 20, "k": "drop"},
            lease=lease,
        )
        transport.rollback_to_savepoint(lease, "sp_inner", dialect_tag=3, engine_pool_id=pool_id)
        transport.release_savepoint(lease, "sp_inner", dialect_tag=3, engine_pool_id=pool_id)
        transport.commit_transaction(lease, dialect_tag=3, engine_pool_id=pool_id, release=False)

        sel = transport.execute_dbrpc(
            3,
            pool_id,
            DBRPCOp.EXECUTE,
            sql="SELECT k, v FROM kv WHERE k = :k",
            params={"k": "keep"},
            lease=lease,
        )
        assert sel.rowcount == 1
        assert _extract_broker_rows(sel) == (("keep", 10),)
        close_sel = _exec_broker_rpc(
            3,
            pool_id,
            DBRPCRequest(
                version=DBRPC_VERSION,
                op=int(DBRPCOp.CLOSE),
                request_id=sel.request_id,
                lease_slot=lease.slot_index,
                lease_generation=lease.generation,
            ),
        )
        assert close_sel.status == 0

        stream = transport.stream_dbrpc(
            3,
            pool_id,
            "WITH RECURSIVE cnt(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM cnt WHERE x < 5) SELECT x FROM cnt",
            lease=lease,
            chunk_size=2,
        )
        decoded_pages: list[list[tuple[Any, ...]]] = []
        last_has_more: bool | None = None
        for page in stream:
            decoded_pages.append(list(_extract_broker_rows(page)))
            last_has_more = page.has_more
        assert decoded_pages == [[(1,), (2,)], [(3,), (4,)], [(5,)]]
        assert last_has_more is False
        stream.close()

        bad_req = DBRPCRequest(
            version=DBRPC_VERSION,
            op=int(DBRPCOp.EXECUTE),
            request_id=999,
            lease_slot=lease.slot_index,
            lease_generation=lease.generation,
            sql="INSERT INTO kv (k, v) VALUES ('mutated', 99)",
        )
        mutated_frame = bytearray(encode_dbrpc_request(bad_req))
        mutated_frame[11:15] = struct.pack("<I", lease.slot_index + 7)
        with pytest.raises(RuntimeError):
            BrokerEngineRegistry.execute(3, pool_id, bytes(mutated_frame))

        verify = transport.execute_dbrpc(
            3,
            pool_id,
            DBRPCOp.EXECUTE,
            sql="SELECT k, v FROM kv ORDER BY k",
            lease=lease,
        )
        assert _extract_broker_rows(verify) == (("keep", 10),)
        close_verify = _exec_broker_rpc(
            3,
            pool_id,
            DBRPCRequest(
                version=DBRPC_VERSION,
                op=int(DBRPCOp.CLOSE),
                request_id=verify.request_id,
                lease_slot=lease.slot_index,
                lease_generation=lease.generation,
            ),
        )
        assert close_verify.status == 0
    finally:
        lease.release()
        transport.close()
        BrokerEngineRegistry.close_pool(3, pool_id)
