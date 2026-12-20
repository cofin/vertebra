"""Multi-process shared-memory pool sharing, UDS attach, SIGKILL crash recovery, and telemetry tests."""

import contextlib
import multiprocessing as mp
import os
import signal
import socket
import struct
import sys
import tempfile
import threading
from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pytest

from tests.unit.shm_test_support import read_shm_bytes
from vertebra._vertebra import BrokerEngineRegistry
from vertebra.db.adapters.mysql import MySQLConfig, SyncMySQLDriver
from vertebra.db.adapters.postgres import PostgreSQLConfig, SyncPostgreSQLDriver
from vertebra.db.arrow import read_arrow_shm
from vertebra.extensions.broker import (
    DBRPC_VERSION,
    BrokerConfig,
    BrokerEngineDiscovery,
    BrokerHost,
    BrokerPlugin,
    DBRPCOp,
    DBRPCRequest,
    SyncBrokerTransport,
)
from vertebra.extensions.broker.dbrpc import decode_dbrpc_response, encode_dbrpc_request
from vertebra.server.platform import ZPagesRegistry
from vertebra.telemetry.otel import DbPoolMetricSample, DbPoolRecorder
from vertebra.utils.serializers import decode_json

if TYPE_CHECKING:
    from multiprocessing.connection import Connection

pytestmark = pytest.mark.skipif(
    sys.platform == "win32",
    reason="Multiprocess UDS attach and SIGKILL tests require POSIX",
)

_LENGTH_STRUCT = struct.Struct("!I")
_DIALECT_POSTGRES = 1
_DIALECT_MYSQL = 2
_DIALECT_SQLITE = 3
_DIALECT_DUCKDB = 6


def _recv_exact(sock: socket.socket, size: int) -> bytes:
    """Read exactly ``size`` bytes from a stream socket or raise EOFError."""
    chunks: list[bytes] = []
    remaining = size
    while remaining > 0:
        chunk = sock.recv(remaining)
        if not chunk:
            raise EOFError("unexpected EOF on UDS RPC stream")
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def _send_frame(sock: socket.socket, payload: bytes) -> None:
    """Send a length-prefixed binary RPC payload over a stream socket."""
    sock.sendall(_LENGTH_STRUCT.pack(len(payload)) + payload)


def _recv_frame(sock: socket.socket) -> bytes:
    """Receive a length-prefixed binary RPC payload from a stream socket."""
    header = _recv_exact(sock, _LENGTH_STRUCT.size)
    (length,) = _LENGTH_STRUCT.unpack(header)
    return _recv_exact(sock, length)


def _uds_rpc_call(rpc_socket_path: str, req: DBRPCRequest) -> Any:
    """Send one DBRPCRequest over a UDS stream socket and decode the DBRPCResponse."""
    payload = encode_dbrpc_request(req)
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
        client.connect(rpc_socket_path)
        _send_frame(client, payload)
        return decode_dbrpc_response(_recv_frame(client))


def _extract_uds_rows(resp: Any) -> tuple[tuple[Any, ...], ...]:
    """Decode rows from either inline DBRPC rows or a VTBARROW SHM segment."""
    if resp.rows is not None:
        return tuple(tuple(row) for row in resp.rows)
    assert resp.arrow_shm is not None
    cursor = read_arrow_shm(read_shm_bytes(resp.arrow_shm))
    cols = cursor.columns
    return tuple(tuple(row[col] for col in cols) for row in cursor.to_pylist())


class _EngineRpcServer:
    """Thread-safe UDS relay exposing one BrokerHost-owned native engine pool to worker PIDs."""

    def __init__(
        self,
        rpc_socket_path: str,
        dialect_tag: int,
        engine_pool_id: int,
        transport: SyncBrokerTransport,
    ) -> None:
        self._rpc_socket_path = rpc_socket_path
        self._dialect_tag = dialect_tag
        self._engine_pool_id = engine_pool_id
        self._transport = transport
        self._peak_active_leases = 0
        self._peak_lock = threading.Lock()
        self._stop_event = threading.Event()
        self._server_sock: socket.socket | None = None
        self._thread: threading.Thread | None = None

    @property
    def peak_active_leases(self) -> int:
        """Return the highest active_leases observed across dispatched worker RPC calls."""
        with self._peak_lock:
            return self._peak_active_leases

    def start(self) -> None:
        """Bind the AF_UNIX RPC listener socket and begin serving worker requests."""
        server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        server.bind(self._rpc_socket_path)
        os.chmod(self._rpc_socket_path, 0o600)
        server.listen(32)
        server.settimeout(0.05)
        self._server_sock = server
        self._thread = threading.Thread(target=self._serve_loop, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        """Stop the UDS RPC listener loop and wait for worker handler shutdown."""
        self._stop_event.set()
        if self._thread is not None:
            self._thread.join(timeout=2.0)
        if self._server_sock is not None:
            self._server_sock.close()
            self._server_sock = None

    def _handle_client(self, conn: socket.socket) -> None:
        """Serve one length-prefixed DBRPC call per connection."""
        with conn:
            try:
                frame = _recv_frame(conn)
            except EOFError:
                return
            active = self._transport.metrics().active_leases
            with self._peak_lock:
                self._peak_active_leases = max(self._peak_active_leases, active)
            resp_bytes = BrokerEngineRegistry.execute(self._dialect_tag, self._engine_pool_id, frame)
            _send_frame(conn, resp_bytes)

    def _serve_loop(self) -> None:
        """Accept incoming UDS RPC connections and handle each on a daemon thread."""
        assert self._server_sock is not None
        while not self._stop_event.is_set():
            try:
                conn, _addr = self._server_sock.accept()
            except TimeoutError:
                continue
            except OSError:
                break
            threading.Thread(target=self._handle_client, args=(conn,), daemon=True).start()


def _attach_worker_transport(attach_socket_path: str, secret: bytes) -> SyncBrokerTransport:
    """Attach a spawned child process to the parent's broker SHM exclusively via UDS SCM_RIGHTS."""
    worker_cfg = BrokerConfig(
        role="worker",
        socket_path=attach_socket_path,
        attach_secret=secret,
        acquire_timeout_ms=5000,
    )
    return SyncBrokerTransport(worker_cfg)


def _worker_commit_rows(
    worker_idx: int,
    attach_socket_path: str,
    secret: bytes,
    rpc_socket_path: str,
    insert_sql: str,
    iterations: int,
    bind_key: str,
    barrier: Any | None = None,
) -> None:
    """Attach via UDS in a spawned worker process and insert committed rows across shared leases."""
    transport = _attach_worker_transport(attach_socket_path, secret)
    pid = os.getpid()
    try:
        if barrier is not None:
            barrier.wait(timeout=15)
        for seq in range(iterations):
            row_id = worker_idx * 100 + seq + 1
            with transport.acquire(worker_id=pid, bind_key=bind_key) as lease:
                begin_resp = _uds_rpc_call(
                    rpc_socket_path,
                    DBRPCRequest(
                        version=DBRPC_VERSION,
                        op=int(DBRPCOp.BEGIN),
                        request_id=row_id * 10 + 1,
                        lease_slot=lease.slot_index,
                        lease_generation=lease.generation,
                    ),
                )
                assert begin_resp.status == 0, begin_resp.error_message
                ins_resp = _uds_rpc_call(
                    rpc_socket_path,
                    DBRPCRequest(
                        version=DBRPC_VERSION,
                        op=int(DBRPCOp.EXECUTE),
                        request_id=row_id * 10 + 2,
                        lease_slot=lease.slot_index,
                        lease_generation=lease.generation,
                        sql=insert_sql,
                        params=(row_id, pid),
                    ),
                )
                assert ins_resp.status == 0, ins_resp.error_message
                commit_resp = _uds_rpc_call(
                    rpc_socket_path,
                    DBRPCRequest(
                        version=DBRPC_VERSION,
                        op=int(DBRPCOp.COMMIT),
                        request_id=row_id * 10 + 3,
                        lease_slot=lease.slot_index,
                        lease_generation=lease.generation,
                    ),
                )
                assert commit_resp.status == 0, commit_resp.error_message
    finally:
        transport.close()


def _worker_hold_uncommitted_and_pause(
    attach_socket_path: str,
    secret: bytes,
    rpc_socket_path: str,
    insert_sql: str,
    row_id: int,
    bind_key: str,
    ready_conn: "Connection",
) -> None:
    """Attach via UDS, write an uncommitted row inside an active transaction, signal parent, and pause."""
    transport = _attach_worker_transport(attach_socket_path, secret)
    pid = os.getpid()
    lease = transport.acquire(worker_id=pid, bind_key=bind_key)
    begin_resp = _uds_rpc_call(
        rpc_socket_path,
        DBRPCRequest(
            version=DBRPC_VERSION,
            op=int(DBRPCOp.BEGIN),
            request_id=1,
            lease_slot=lease.slot_index,
            lease_generation=lease.generation,
        ),
    )
    assert begin_resp.status == 0, begin_resp.error_message
    ins_resp = _uds_rpc_call(
        rpc_socket_path,
        DBRPCRequest(
            version=DBRPC_VERSION,
            op=int(DBRPCOp.EXECUTE),
            request_id=2,
            lease_slot=lease.slot_index,
            lease_generation=lease.generation,
            sql=insert_sql,
            params=(row_id, pid),
        ),
    )
    assert ins_resp.status == 0, ins_resp.error_message
    ready_conn.send((pid, lease.slot_index, lease.generation))
    ready_conn.close()
    signal.pause()


def _worker_acquire_lease_and_pause(
    attach_socket_path: str,
    secret: bytes,
    bind_key: str,
    ready_conn: "Connection",
) -> None:
    """Attach via UDS, acquire one broker lease, signal parent, and pause for SIGKILL testing."""
    transport = _attach_worker_transport(attach_socket_path, secret)
    pid = os.getpid()
    lease = transport.acquire(worker_id=pid, bind_key=bind_key)
    ready_conn.send((pid, lease.slot_index, lease.generation))
    ready_conn.close()
    signal.pause()


def _worker_verify_isolation_and_optionally_commit(
    attach_socket_path: str,
    secret: bytes,
    rpc_socket_path: str,
    select_uncommitted_sql: str,
    insert_sql: str | None,
    commit_row_id: int | None,
    bind_key: str,
) -> None:
    """Attach via UDS on a second slot, verify uncommitted row is invisible, and optionally commit a row."""
    transport = _attach_worker_transport(attach_socket_path, secret)
    pid = os.getpid()
    try:
        with transport.acquire(worker_id=pid, bind_key=bind_key) as lease:
            begin_resp = _uds_rpc_call(
                rpc_socket_path,
                DBRPCRequest(
                    version=DBRPC_VERSION,
                    op=int(DBRPCOp.BEGIN),
                    request_id=701,
                    lease_slot=lease.slot_index,
                    lease_generation=lease.generation,
                ),
            )
            assert begin_resp.status == 0, begin_resp.error_message

            sel_resp = _uds_rpc_call(
                rpc_socket_path,
                DBRPCRequest(
                    version=DBRPC_VERSION,
                    op=int(DBRPCOp.EXECUTE),
                    request_id=702,
                    lease_slot=lease.slot_index,
                    lease_generation=lease.generation,
                    sql=select_uncommitted_sql,
                ),
            )
            assert sel_resp.status == 0, sel_resp.error_message
            assert _extract_uds_rows(sel_resp) == ((0,),)

            if insert_sql is not None and commit_row_id is not None:
                ins_resp = _uds_rpc_call(
                    rpc_socket_path,
                    DBRPCRequest(
                        version=DBRPC_VERSION,
                        op=int(DBRPCOp.EXECUTE),
                        request_id=703,
                        lease_slot=lease.slot_index,
                        lease_generation=lease.generation,
                        sql=insert_sql,
                        params=(commit_row_id, pid),
                    ),
                )
                assert ins_resp.status == 0, ins_resp.error_message
                commit_resp = _uds_rpc_call(
                    rpc_socket_path,
                    DBRPCRequest(
                        version=DBRPC_VERSION,
                        op=int(DBRPCOp.COMMIT),
                        request_id=704,
                        lease_slot=lease.slot_index,
                        lease_generation=lease.generation,
                    ),
                )
                assert commit_resp.status == 0, commit_resp.error_message
            else:
                rb_resp = _uds_rpc_call(
                    rpc_socket_path,
                    DBRPCRequest(
                        version=DBRPC_VERSION,
                        op=int(DBRPCOp.ROLLBACK),
                        request_id=704,
                        lease_slot=lease.slot_index,
                        lease_generation=lease.generation,
                    ),
                )
                assert rb_resp.status == 0, rb_resp.error_message
    finally:
        transport.close()


def _start_and_join_workers(
    ctx: Any,
    target: Any,
    args_list: list[tuple[Any, ...]],
    tracked_procs: list[Any],
    *,
    timeout: float = 20.0,
) -> None:
    """Spawn worker processes, register them for cleanup, and verify zero exit codes."""
    procs = [ctx.Process(target=target, args=args) for args in args_list]
    tracked_procs.extend(procs)
    for proc in procs:
        proc.start()
    failures: list[tuple[int | None, int | None]] = []
    for proc in procs:
        proc.join(timeout=timeout)
        if proc.is_alive():
            proc.kill()
            proc.join(timeout=2)
        if proc.exitcode != 0:
            failures.append((proc.pid, proc.exitcode))
    assert not failures, f"Worker process failures: {failures}"


def _recv_worker_coords(parent_conn: Any, *, timeout: float = 15.0) -> tuple[int, int, int]:
    """Wait with bounded timeout for worker (pid, slot, gen) readiness tuple and close pipe."""
    try:
        assert parent_conn.poll(timeout), f"Worker readiness pipe timed out after {timeout}s"
        pid, slot_idx, generation = parent_conn.recv()
        return (int(pid), int(slot_idx), int(generation))
    finally:
        parent_conn.close()


def _cleanup_processes(procs: list[Any]) -> None:
    """Terminate and reap any still-alive child processes."""
    for proc in procs:
        if proc.is_alive():
            proc.terminate()
            proc.join(timeout=2)
            if proc.is_alive():
                proc.kill()
                proc.join(timeout=2)


def _start_host_with_plugin(
    sock_dir: Path,
    *,
    pool_size: int,
    max_overflow: int,
    dialect_tag: int,
    dsn: str,
    bind_key: str,
) -> tuple[BrokerHost, BrokerPlugin, ZPagesRegistry, DbPoolRecorder, int, str, bytes]:
    """Initialize a BrokerHost + BrokerPlugin + ZPagesRegistry owning one native engine pool."""
    attach_sock = str(sock_dir / "attach.sock")
    secret = b"multiprocess-acceptance-secret-32"
    cfg = BrokerConfig(
        pool_size=pool_size,
        max_overflow=max_overflow,
        acquire_timeout_ms=5000,
        socket_path=attach_sock,
        attach_secret=secret,
    )
    zpages = ZPagesRegistry("multiprocess-broker-test")
    recorder = DbPoolRecorder()
    plugin = BrokerPlugin(config=cfg, zpages=zpages, otel_recorder=recorder, name=bind_key)
    assert isinstance(plugin.transport, SyncBrokerTransport)
    plugin.transport.register_partition(bind_key, pool_size=pool_size, max_overflow=max_overflow)
    host = BrokerHost(cfg, socket_path=attach_sock, secret=secret, transport=plugin.transport)
    host.start()
    try:
        engine_pool_id = host.open_engine_pool(0, dialect_tag, dsn, pool_size + max_overflow)
    except BaseException:
        host.stop()
        raise
    return host, plugin, zpages, recorder, engine_pool_id, attach_sock, secret


def test_multiprocess_duckdb_pool_sharing_sigkill_rollback_and_eviction(
    tmp_path: Path,
    unique_table_name: Callable[..., str],
) -> None:
    """Verify 4 spawned workers share one DuckDB BrokerHost pool via UDS and recover cleanly on SIGKILL."""
    BrokerEngineDiscovery.register_installed()
    if _DIALECT_DUCKDB not in BrokerEngineRegistry.registered_tags():
        pytest.skip("broker engine capsule for duckdb is not installed")
    table_name = unique_table_name("duck_wl")
    bind_key = unique_table_name("bk")
    insert_sql = f"INSERT INTO {table_name} VALUES (?, ?)"
    db_path = tmp_path / f"{table_name}.duckdb"
    dsn = f"duckdb:///{db_path}"

    with tempfile.TemporaryDirectory(dir="/tmp", prefix="vtb-mp-duck-") as raw_dir:
        sock_dir = Path(raw_dir)
        os.chmod(sock_dir, 0o700)
        rpc_sock = str(sock_dir / "rpc.sock")
        host, plugin, zpages, recorder, pool_id, attach_sock, secret = _start_host_with_plugin(
            sock_dir,
            pool_size=1,
            max_overflow=0,
            dialect_tag=_DIALECT_DUCKDB,
            dsn=dsn,
            bind_key=bind_key,
        )
        rpc_server = _EngineRpcServer(rpc_sock, _DIALECT_DUCKDB, pool_id, host.transport)
        tracked_procs: list[Any] = []
        try:
            ddl_resp = decode_dbrpc_response(
                BrokerEngineRegistry.execute(
                    _DIALECT_DUCKDB,
                    pool_id,
                    encode_dbrpc_request(
                        DBRPCRequest(
                            version=DBRPC_VERSION,
                            op=int(DBRPCOp.EXECUTE),
                            request_id=1,
                            lease_slot=0,
                            lease_generation=0,
                            sql=f"CREATE TABLE {table_name} (id BIGINT PRIMARY KEY, worker_pid BIGINT)",
                        )
                    ),
                )
            )
            assert ddl_resp.status == 0, ddl_resp.error_message

            rpc_server.start()
            ctx = mp.get_context("spawn")
            barrier = ctx.Barrier(4)
            _start_and_join_workers(
                ctx,
                _worker_commit_rows,
                [
                    (
                        worker_idx,
                        attach_sock,
                        secret,
                        rpc_sock,
                        insert_sql,
                        3,
                        bind_key,
                        barrier,
                    )
                    for worker_idx in range(4)
                ],
                tracked_procs,
                timeout=20.0,
            )

            assert rpc_server.peak_active_leases == 1
            assert host.transport.metrics().active_leases == 0
            assert host.transport.metrics().total_acquired == 12

            count_resp = _uds_rpc_call(
                rpc_sock,
                DBRPCRequest(
                    version=DBRPC_VERSION,
                    op=int(DBRPCOp.EXECUTE),
                    request_id=9001,
                    lease_slot=0,
                    lease_generation=0,
                    sql=f"SELECT count(*), count(DISTINCT worker_pid) FROM {table_name}",
                ),
            )
            assert count_resp.status == 0
            assert count_resp.rows == ((12, 4),)

            parent_conn, child_conn = ctx.Pipe(duplex=False)
            killer_proc = ctx.Process(
                target=_worker_hold_uncommitted_and_pause,
                args=(
                    attach_sock,
                    secret,
                    rpc_sock,
                    insert_sql,
                    999_999,
                    bind_key,
                    child_conn,
                ),
            )
            tracked_procs.append(killer_proc)
            try:
                killer_proc.start()
            except BaseException:
                parent_conn.close()
                child_conn.close()
                raise
            child_conn.close()
            dead_pid, _slot_idx, _gen = _recv_worker_coords(parent_conn)
            assert host.transport.metrics().active_leases == 1
            with pytest.raises(TimeoutError):
                host.transport.acquire(worker_id=os.getpid(), bind_key=bind_key, timeout_ms=30)

            os.kill(dead_pid, signal.SIGKILL)
            killer_proc.join(timeout=5)
            reclaimed = host.on_worker_exit(dead_pid)
            assert reclaimed == 1
            assert host.transport.quarantined_count() == 0
            assert host.transport.metrics().active_leases == 0
            assert host.transport.metrics().total_reclaimed == 1

            post_crash_resp = _uds_rpc_call(
                rpc_sock,
                DBRPCRequest(
                    version=DBRPC_VERSION,
                    op=int(DBRPCOp.EXECUTE),
                    request_id=9002,
                    lease_slot=0,
                    lease_generation=0,
                    sql=f"SELECT count(*) FROM {table_name} WHERE id = 999999",
                ),
            )
            assert post_crash_resp.status == 0
            assert post_crash_resp.rows == ((0,),)

            sample = plugin.snapshot_metrics()
            assert isinstance(sample, DbPoolMetricSample)
            assert sample.total_quarantined == 1
            assert sample.total_reclaimed == 1
            assert sample.total_disposed == 1
            assert sample.quarantined == 0
            assert len(recorder.samples) == 1

            status_code, zpage_bytes = zpages.handle_zpage("/brokerz")
            assert status_code == 200
            zpage = decode_json(zpage_bytes)
            assert zpage["brokers"][bind_key]["total_quarantined"] == 1
            assert zpage["brokers"][bind_key]["total_reclaimed"] == 1
            assert zpage["brokers"][bind_key]["total_disposed"] == 1

            disposed_on_error: list[int] = []
            host.register_session_hooks(
                on_rollback=lambda _lease: (_ for _ in ()).throw(RuntimeError("simulated rollback failure")),
                on_dispose=lambda lease: disposed_on_error.append(lease.slot_index),
            )
            parent_err_conn, child_err_conn = ctx.Pipe(duplex=False)
            fail_proc = ctx.Process(
                target=_worker_acquire_lease_and_pause,
                args=(attach_sock, secret, bind_key, child_err_conn),
            )
            tracked_procs.append(fail_proc)
            try:
                fail_proc.start()
            except BaseException:
                parent_err_conn.close()
                child_err_conn.close()
                raise
            child_err_conn.close()
            fail_pid, fail_slot, _fail_gen = _recv_worker_coords(parent_err_conn)

            os.kill(fail_pid, signal.SIGKILL)
            fail_proc.join(timeout=5)
            assert host.on_worker_exit(fail_pid) == 1
            assert disposed_on_error == [fail_slot]
            assert host.transport.quarantined_count() == 0

            after_eviction = plugin.snapshot_metrics()
            assert after_eviction.total_quarantined == 2
            assert after_eviction.total_disposed == 2
            assert after_eviction.quarantined == 0

            _start_and_join_workers(
                ctx,
                _worker_commit_rows,
                [(8, attach_sock, secret, rpc_sock, insert_sql, 1, bind_key)],
                tracked_procs,
                timeout=15.0,
            )

            quarantined_lease = host.transport.acquire(worker_id=os.getpid(), bind_key=bind_key, timeout_ms=100)
            host.transport.quarantine(quarantined_lease)
            assert host.transport.quarantined_count() == 1
            with pytest.raises(TimeoutError):
                host.transport.acquire(worker_id=os.getpid(), bind_key=bind_key, timeout_ms=30)
            host.transport.dispose_quarantined(quarantined_lease)
            assert host.transport.quarantined_count() == 0
            with host.transport.acquire(worker_id=os.getpid(), bind_key=bind_key, timeout_ms=100):
                pass
        finally:
            _cleanup_processes(tracked_procs)
            rpc_server.stop()
            report = host.stop(timeout=5.0)
            assert report.completed is True


@pytest.mark.parametrize(
    ("engine", "dialect_tag", "pool_size"),
    [
        pytest.param("duckdb", _DIALECT_DUCKDB, 2, id="duckdb-pool2"),
        pytest.param("duckdb", _DIALECT_DUCKDB, 4, id="duckdb-pool4"),
        pytest.param("sqlite", _DIALECT_SQLITE, 2, id="sqlite-pool2"),
        pytest.param("sqlite", _DIALECT_SQLITE, 4, id="sqlite-pool4"),
    ],
)
def test_multiprocess_embedded_pool_sharing_isolation_and_sigkill_rollback(
    tmp_path: Path,
    engine: str,
    dialect_tag: int,
    pool_size: int,
    unique_table_name: Callable[..., str],
) -> None:
    """Verify multiprocess pool_size > 1 transaction isolation and SIGKILL rollback for DuckDB and SQLite."""
    BrokerEngineDiscovery.register_installed()
    if dialect_tag not in BrokerEngineRegistry.registered_tags():
        pytest.skip(f"broker engine capsule for {engine} is not installed")
    table_name = unique_table_name(f"{engine}_wl")
    bind_key = unique_table_name("bk")
    insert_sql = f"INSERT INTO {table_name} VALUES (?, ?)"
    db_path = tmp_path / f"{table_name}_{pool_size}.db"
    dsn = f"duckdb:///{db_path}" if engine == "duckdb" else str(db_path)

    with tempfile.TemporaryDirectory(dir="/tmp", prefix=f"vtb-mp-{engine}-") as raw_dir:
        sock_dir = Path(raw_dir)
        os.chmod(sock_dir, 0o700)
        rpc_sock = str(sock_dir / "rpc.sock")
        host, _plugin, _zpages, _recorder, pool_id, attach_sock, secret = _start_host_with_plugin(
            sock_dir,
            pool_size=pool_size,
            max_overflow=0,
            dialect_tag=dialect_tag,
            dsn=dsn,
            bind_key=bind_key,
        )
        rpc_server = _EngineRpcServer(rpc_sock, dialect_tag, pool_id, host.transport)
        tracked_procs: list[Any] = []
        try:
            ddl_resp = decode_dbrpc_response(
                BrokerEngineRegistry.execute(
                    dialect_tag,
                    pool_id,
                    encode_dbrpc_request(
                        DBRPCRequest(
                            version=DBRPC_VERSION,
                            op=int(DBRPCOp.EXECUTE),
                            request_id=1,
                            lease_slot=0,
                            lease_generation=0,
                            sql=f"CREATE TABLE {table_name} (id BIGINT PRIMARY KEY, worker_pid BIGINT)",
                        )
                    ),
                )
            )
            assert ddl_resp.status == 0, ddl_resp.error_message

            rpc_server.start()
            ctx = mp.get_context("spawn")
            if engine == "duckdb":
                barrier = ctx.Barrier(4)
                _start_and_join_workers(
                    ctx,
                    _worker_commit_rows,
                    [
                        (
                            worker_idx,
                            attach_sock,
                            secret,
                            rpc_sock,
                            insert_sql,
                            2,
                            bind_key,
                            barrier,
                        )
                        for worker_idx in range(4)
                    ],
                    tracked_procs,
                    timeout=20.0,
                )
                count_resp = _uds_rpc_call(
                    rpc_sock,
                    DBRPCRequest(
                        version=DBRPC_VERSION,
                        op=int(DBRPCOp.EXECUTE),
                        request_id=9001,
                        lease_slot=0,
                        lease_generation=0,
                        sql=f"SELECT count(*), count(DISTINCT worker_pid) FROM {table_name}",
                    ),
                )
                assert count_resp.status == 0
                assert count_resp.rows == ((8, 4),)

            parent_conn, child_conn = ctx.Pipe(duplex=False)
            killer_proc = ctx.Process(
                target=_worker_hold_uncommitted_and_pause,
                args=(
                    attach_sock,
                    secret,
                    rpc_sock,
                    insert_sql,
                    888_001,
                    bind_key,
                    child_conn,
                ),
            )
            tracked_procs.append(killer_proc)
            try:
                killer_proc.start()
            except BaseException:
                parent_conn.close()
                child_conn.close()
                raise
            child_conn.close()
            dead_pid, dead_slot, dead_gen = _recv_worker_coords(parent_conn)
            assert host.transport.metrics().active_leases == 1

            _start_and_join_workers(
                ctx,
                _worker_verify_isolation_and_optionally_commit,
                [
                    (
                        attach_sock,
                        secret,
                        rpc_sock,
                        f"SELECT count(*) FROM {table_name} WHERE id = 888001",
                        insert_sql if engine == "duckdb" else None,
                        888_002 if engine == "duckdb" else None,
                        bind_key,
                    )
                ],
                tracked_procs,
                timeout=15.0,
            )
            assert rpc_server.peak_active_leases >= 2

            os.kill(dead_pid, signal.SIGKILL)
            killer_proc.join(timeout=5)
            reclaimed = host.on_worker_exit(dead_pid)
            assert reclaimed == 1
            assert host.transport.quarantined_count() == 0
            assert host.transport.metrics().active_leases == 0

            if engine == "sqlite":
                _start_and_join_workers(
                    ctx,
                    _worker_verify_isolation_and_optionally_commit,
                    [
                        (
                            attach_sock,
                            secret,
                            rpc_sock,
                            f"SELECT count(*) FROM {table_name} WHERE id = 888001",
                            insert_sql,
                            888_002,
                            bind_key,
                        )
                    ],
                    tracked_procs,
                    timeout=15.0,
                )

            uncommitted_resp = _uds_rpc_call(
                rpc_sock,
                DBRPCRequest(
                    version=DBRPC_VERSION,
                    op=int(DBRPCOp.EXECUTE),
                    request_id=9002,
                    lease_slot=0,
                    lease_generation=0,
                    sql=f"SELECT count(*) FROM {table_name} WHERE id = 888001",
                ),
            )
            assert uncommitted_resp.status == 0
            assert _extract_uds_rows(uncommitted_resp) == ((0,),)

            committed_resp = _uds_rpc_call(
                rpc_sock,
                DBRPCRequest(
                    version=DBRPC_VERSION,
                    op=int(DBRPCOp.EXECUTE),
                    request_id=9003,
                    lease_slot=0,
                    lease_generation=0,
                    sql=f"SELECT count(*) FROM {table_name} WHERE id = 888002",
                ),
            )
            assert committed_resp.status == 0
            assert _extract_uds_rows(committed_resp) == ((1,),)

            stale_resp = _uds_rpc_call(
                rpc_sock,
                DBRPCRequest(
                    version=DBRPC_VERSION,
                    op=int(DBRPCOp.COMMIT),
                    request_id=9004,
                    lease_slot=dead_slot,
                    lease_generation=dead_gen,
                ),
            )
            assert stale_resp.status != 0
            assert "stale" in (stale_resp.error_message or "").lower()
        finally:
            _cleanup_processes(tracked_procs)
            rpc_server.stop()
            report = host.stop(timeout=5.0)
            assert report.completed is True


def _resolve_live_engine_config(
    request: pytest.FixtureRequest,
    engine: str,
    unique_table_name: Callable[..., str],
) -> tuple[Any, str, int, str]:
    """Resolve a live PostgreSQL or MySQL config only when opted in via Docker or DSN env."""
    env_var = f"VERTEBRA_CONFORMANCE_{engine.upper()}_DSN"
    dsn = os.environ.get(env_var, "").strip()
    selected = {
        token.strip().lower()
        for token in os.environ.get("VERTEBRA_CONFORMANCE_ENGINES", "").split(",")
        if token.strip()
    }
    if not dsn and os.environ.get("VERTEBRA_CONFORMANCE_DOCKER") != "1" and engine not in selected:
        pytest.skip(f"{engine} live multiprocess suite requires {env_var} or VERTEBRA_CONFORMANCE_DOCKER=1")

    table_name = unique_table_name(f"mp_{engine}_wl")
    if engine == "postgres":
        cfg = PostgreSQLConfig.from_url(dsn) if dsn else request.getfixturevalue("vtb_postgres_config")
        return cfg, table_name, _DIALECT_POSTGRES, f"INSERT INTO {table_name} VALUES ($1, $2)"

    cfg = MySQLConfig.from_url(dsn) if dsn else request.getfixturevalue("vtb_mysql_config")
    return cfg, table_name, _DIALECT_MYSQL, f"INSERT INTO {table_name} VALUES (?, ?)"


@pytest.mark.parametrize(
    ("engine", "pool_size"),
    [
        pytest.param("postgres", 1, marks=pytest.mark.driver_engine("postgres"), id="postgres-pool1"),
        pytest.param("mysql", 1, marks=pytest.mark.driver_engine("mysql"), id="mysql-pool1"),
        pytest.param("mysql", 2, marks=pytest.mark.driver_engine("mysql"), id="mysql-pool2"),
    ],
)
def test_docker_multiprocess_pool_sharing(
    request: pytest.FixtureRequest,
    engine: str,
    pool_size: int,
    unique_table_name: Callable[..., str],
) -> None:
    """Verify 4 spawned workers share one live PostgreSQL or MySQL BrokerHost pool and recover on SIGKILL."""
    BrokerEngineDiscovery.register_installed()
    cfg, table_name, dialect_tag, insert_sql = _resolve_live_engine_config(request, engine, unique_table_name)
    if dialect_tag not in BrokerEngineRegistry.registered_tags():
        pytest.skip(f"broker engine capsule for {engine} is not installed")
    bind_key = unique_table_name("bk")
    app_tag = f"vtb-mp-{engine}-{pool_size}-{os.getpid()}"
    sep = "&" if "?" in cfg.dsn else "?"
    dsn = f"{cfg.dsn}{sep}application_name={app_tag}" if engine == "postgres" else cfg.dsn
    if (
        engine == "postgres"
        and "sslmode=" not in dsn.lower()
        and not os.environ.get("VERTEBRA_CONFORMANCE_POSTGRES_DSN", "").strip()
    ):
        dsn = f"{dsn}&sslmode=disable"

    with tempfile.TemporaryDirectory(dir="/tmp", prefix=f"vtb-mp-{engine}-") as raw_dir:
        sock_dir = Path(raw_dir)
        os.chmod(sock_dir, 0o700)
        rpc_sock = str(sock_dir / "rpc.sock")
        host, plugin, _zpages, _recorder, pool_id, attach_sock, secret = _start_host_with_plugin(
            sock_dir,
            pool_size=pool_size,
            max_overflow=0,
            dialect_tag=dialect_tag,
            dsn=dsn,
            bind_key=bind_key,
        )
        rpc_server = _EngineRpcServer(rpc_sock, dialect_tag, pool_id, host.transport)
        inspector: Any = SyncPostgreSQLDriver(cfg) if engine == "postgres" else SyncMySQLDriver(cfg)
        tracked_procs: list[Any] = []
        try:
            col_type = "INTEGER" if engine == "postgres" else "INT"
            inspector.execute(
                f"CREATE TABLE IF NOT EXISTS {table_name} (id {col_type} PRIMARY KEY, worker_pid {col_type})"
            )
            inspector.execute(f"TRUNCATE TABLE {table_name}")

            rpc_server.start()
            ctx = mp.get_context("spawn")
            barrier = ctx.Barrier(4)
            _start_and_join_workers(
                ctx,
                _worker_commit_rows,
                [
                    (
                        worker_idx,
                        attach_sock,
                        secret,
                        rpc_sock,
                        insert_sql,
                        3,
                        bind_key,
                        barrier,
                    )
                    for worker_idx in range(4)
                ],
                tracked_procs,
                timeout=30.0,
            )

            assert 1 <= rpc_server.peak_active_leases <= pool_size
            if pool_size == 1:
                assert rpc_server.peak_active_leases == 1
            if engine == "postgres":
                backend_count = inspector.select_value(
                    "SELECT count(*)::int4 FROM pg_stat_activity WHERE application_name = $1",
                    (app_tag,),
                )
            else:
                backend_count = inspector.select_value(
                    "SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE DB = DATABASE() AND ID <> CONNECTION_ID()"
                )
            assert 1 <= int(backend_count) <= pool_size
            committed = inspector.select_value(f"SELECT COUNT(*) FROM {table_name}")
            assert int(committed) == 12

            parent_conn, child_conn = ctx.Pipe(duplex=False)
            killer_proc = ctx.Process(
                target=_worker_hold_uncommitted_and_pause,
                args=(
                    attach_sock,
                    secret,
                    rpc_sock,
                    insert_sql,
                    999_999,
                    bind_key,
                    child_conn,
                ),
            )
            tracked_procs.append(killer_proc)
            try:
                killer_proc.start()
            except BaseException:
                parent_conn.close()
                child_conn.close()
                raise
            child_conn.close()
            dead_pid, dead_slot, dead_gen = _recv_worker_coords(parent_conn)

            if pool_size >= 2:
                _start_and_join_workers(
                    ctx,
                    _worker_verify_isolation_and_optionally_commit,
                    [
                        (
                            attach_sock,
                            secret,
                            rpc_sock,
                            f"SELECT COUNT(*) FROM {table_name} WHERE id = 999999",
                            insert_sql,
                            999_998,
                            bind_key,
                        )
                    ],
                    tracked_procs,
                    timeout=20.0,
                )

            os.kill(dead_pid, signal.SIGKILL)
            killer_proc.join(timeout=5)
            assert host.on_worker_exit(dead_pid) == 1

            if engine == "postgres":
                idle_in_tx = inspector.select_value(
                    "SELECT count(*)::int4 FROM pg_stat_activity "
                    "WHERE application_name = $1 AND state = 'idle in transaction'",
                    (app_tag,),
                )
                assert int(idle_in_tx) == 0
            uncommitted_rows = inspector.select_value(f"SELECT COUNT(*) FROM {table_name} WHERE id = 999999")
            assert int(uncommitted_rows) == 0
            if pool_size >= 2:
                isolated_commit_rows = inspector.select_value(f"SELECT COUNT(*) FROM {table_name} WHERE id = 999998")
                assert int(isolated_commit_rows) == 1
                stale_resp = _uds_rpc_call(
                    rpc_sock,
                    DBRPCRequest(
                        version=DBRPC_VERSION,
                        op=int(DBRPCOp.COMMIT),
                        request_id=9009,
                        lease_slot=dead_slot,
                        lease_generation=dead_gen,
                    ),
                )
                assert stale_resp.status != 0
                assert "stale" in (stale_resp.error_message or "").lower()
            metrics = plugin.snapshot_metrics()
            assert metrics.total_quarantined >= 1
            assert metrics.total_reclaimed >= 1
            assert metrics.total_disposed >= 1
        finally:
            _cleanup_processes(tracked_procs)
            with contextlib.suppress(Exception):
                inspector.execute(f"DROP TABLE IF EXISTS {table_name}")
            inspector.close()
            rpc_server.stop()
            host.stop(timeout=5.0)
