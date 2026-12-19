"""Broker host supervision, session cleanup, and Click CLI commands."""

import contextlib
import logging
import queue
import re
import threading
import time
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, Final

import msgspec

from vertebra._vertebra import BrokerAttachServer, BrokerEngineRegistry, ReclaimedLease
from vertebra.extensions.broker.dbrpc import (
    DBRPC_VERSION,
    DBRPCOp,
    DBRPCRequest,
    checked_response,
    encode_dbrpc_request,
)
from vertebra.extensions.broker.engines import BrokerEngineDiscovery
from vertebra.extensions.broker.errors import BrokerAttachError, BrokerAuthenticationError
from vertebra.extensions.broker.transport import BrokerConfig, SyncBrokerTransport, _normalize_replica_urls

if TYPE_CHECKING:
    from collections.abc import Callable
    from types import TracebackType

__all__ = ("BrokerHost", "ShutdownReport")


class ShutdownReport(msgspec.Struct, frozen=True, gc=False):
    """Structured summary produced by bounded ``BrokerHost.stop`` shutdown."""

    completed: bool
    closed_pools: int = 0
    rolled_back_leases: int = 0
    disposed_leases: int = 0
    rollback_errors: int = 0
    disposal_errors: int = 0
    last_disposal_error: str | None = None
    pool_close_errors: int = 0
    last_pool_close_error: str | None = None
    pending_leases: int = 0
    elapsed_ms: float = 0.0


class BrokerHost:
    """Host supervisor owning broker SHM, UDS attachment, and crashed-worker session recovery."""

    def __init__(
        self,
        config: BrokerConfig | None = None,
        *,
        socket_path: str | None = None,
        secret: bytes | str | None = None,
        transport: SyncBrokerTransport | None = None,
        on_disposal_error: "Callable[[ReclaimedLease, Exception], None] | None" = None,
    ) -> None:
        base_cfg = config or BrokerConfig()
        if transport is None and base_cfg.role != "owner":
            raise ValueError(
                f"BrokerHost requires owner role when transport is not injected, got role={base_cfg.role!r}"
            )
        self._config = base_cfg
        self._socket_path = socket_path if socket_path is not None else base_cfg.socket_path
        self._secret = secret if secret is not None else base_cfg.attach_secret
        self._transport = transport if transport is not None else SyncBrokerTransport(base_cfg)
        self._executor = _HostExecutor()
        self._attach_server: BrokerAttachServer | None = None
        self._pools: dict[int, tuple[int, int]] = {}
        self._lease_sessions: dict[tuple[int, int], _SessionRegistration] = {}
        self._default_rollback: Callable[[ReclaimedLease], None] | None = None
        self._default_dispose: Callable[[ReclaimedLease], None] | None = None
        self._default_disposal_error: Callable[[ReclaimedLease, Exception], None] | None = on_disposal_error
        self._lock = threading.Lock()
        self._start_lock = threading.Lock()
        self._stop_gen = 0
        self._started = False
        self._stopped = False
        self._closed_pools = 0
        self._rolled_back_leases = 0
        self._disposed_leases = 0
        self._rollback_errors = 0
        self._disposal_errors = 0
        self._last_disposal_error: str | None = None
        self._pool_close_errors = 0
        self._last_pool_close_error: str | None = None

    def __repr__(self) -> str:
        """Render host summary with attach credentials redacted."""
        return f"BrokerHost(shm_name={self._config.shm_name!r}, socket_path={self._socket_path!r}, secret='[REDACTED]')"

    @property
    def config(self) -> BrokerConfig:
        """Return immutable broker configuration bound to this host."""
        return self._config

    @property
    def transport(self) -> SyncBrokerTransport:
        """Return synchronous broker transport owned by this host."""
        return self._transport

    @property
    def socket_path(self) -> str | None:
        """Return configured Unix domain socket attachment path."""
        return self._socket_path

    @property
    def started(self) -> bool:
        """Return whether the host executor and optional UDS listener are active."""
        return self._started and not self._stopped

    @property
    def owning_thread_id(self) -> int | None:
        """Return OS thread ID of the single thread owning engine sessions."""
        return self._executor.owning_thread_id

    @property
    def rollback_errors(self) -> int:
        """Return total rollback hook or engine RPC failures observed during recovery."""
        with self._lock:
            return self._rollback_errors

    @property
    def disposal_errors(self) -> int:
        """Return total disposal hook or quarantine disposal failures observed during recovery."""
        with self._lock:
            return self._disposal_errors

    @property
    def last_disposal_error(self) -> str | None:
        """Return most recent disposal failure summary, or None when clean."""
        with self._lock:
            return self._last_disposal_error

    @property
    def pool_close_errors(self) -> int:
        """Return total registered engine pool close failures observed during shutdown."""
        with self._lock:
            return self._pool_close_errors

    @property
    def last_pool_close_error(self) -> str | None:
        """Return most recent engine pool close failure summary, or None when clean."""
        with self._lock:
            return self._last_pool_close_error

    def status(self) -> dict[str, Any]:
        """Return live supervision and recovery error counters for this broker host."""
        with self._lock:
            return {
                "started": self._started and not self._stopped,
                "closed_pools": self._closed_pools,
                "rolled_back_leases": self._rolled_back_leases,
                "disposed_leases": self._disposed_leases,
                "rollback_errors": self._rollback_errors,
                "disposal_errors": self._disposal_errors,
                "last_disposal_error": self._last_disposal_error,
                "pool_close_errors": self._pool_close_errors,
                "last_pool_close_error": self._last_pool_close_error,
            }

    def _build_attach_server(self) -> BrokerAttachServer | None:
        if self._socket_path is None:
            return None
        if not self._secret:
            raise BrokerAuthenticationError("attach secret is required when socket_path is configured")
        shm_fd = self._transport.shm_fd
        if shm_fd is None:
            raise BrokerAttachError("broker SHM file descriptor is unavailable for UDS attach")
        return BrokerAttachServer(
            self._socket_path,
            self._secret,
            shm_fd,
            self._transport.shm_size,
        )

    def start(self) -> None:
        """Start the owning session executor, discover installed engines, and bind UDS attach."""
        with self._start_lock:
            with self._lock:
                if self._started and not self._stopped:
                    return
                self._stopped = False
                stop_gen = self._stop_gen
            self._executor.start()
            server: BrokerAttachServer | None = None
            try:
                with self._lock:
                    aborted = self._stopped or self._stop_gen != stop_gen
                if aborted:
                    self._executor.stop(timeout=1.0)
                    return
                BrokerEngineDiscovery.register_installed()
                server = self._build_attach_server()
                if server is not None:
                    server.start()
                with self._lock:
                    if self._stopped or self._stop_gen != stop_gen:
                        aborted = True
                    else:
                        self._attach_server = server
                        self._started = True
                        aborted = False
                if aborted:
                    if server is not None:
                        try:
                            server.stop()
                        except Exception:
                            logger.debug("Broker attach server stop during aborted startup failed", exc_info=True)
                    self._executor.stop(timeout=1.0)
                    return
            except BaseException:
                if server is not None:
                    try:
                        server.stop()
                    except Exception:
                        logger.debug("Broker attach server cleanup after startup failure failed", exc_info=True)
                with self._lock:
                    if self._attach_server is server:
                        self._attach_server = None
                    self._started = False
                self._executor.stop(timeout=1.0)
                raise

    def register_engine_pool(self, pool_id: int, dialect_tag: int, engine_pool_id: int) -> None:
        """Associate a broker partition ID with an open native engine pool handle."""
        with self._lock:
            self._pools[pool_id] = (dialect_tag, engine_pool_id)

    def open_engine_pool(self, pool_id: int, dialect_tag: int, dsn: str, max_size: int) -> int:
        """Open a native engine pool on the owning thread and register it with ``pool_id``."""
        self._executor.start()

        def _open() -> int:
            engine_pool_id = BrokerEngineRegistry.open_pool(dialect_tag, dsn, max_size)
            with self._lock:
                self._pools[pool_id] = (dialect_tag, engine_pool_id)
            return engine_pool_id

        return int(self._executor.submit(_open))

    def open_multi_url_pool(
        self,
        pool_name: str,
        dialect_tag: int,
        *,
        primary_url: str,
        replica_urls: Mapping[str, str] | Sequence[str] = (),
        max_size: int | None = None,
        replica_max_size: int | None = None,
    ) -> dict[str, int]:
        """Open native engine pools on the owning thread for primary and replica URLs and register partitions."""
        if not pool_name:
            raise ValueError("pool_name must not be empty")
        if max_size is not None and max_size <= 0:
            raise ValueError(f"max_size must be >= 1, got {max_size}")
        if replica_max_size is not None and replica_max_size <= 0:
            raise ValueError(f"replica_max_size must be >= 1, got {replica_max_size}")

        replica_entries = _normalize_replica_urls(pool_name, replica_urls)
        if (
            not self._started
            and hasattr(BrokerEngineRegistry, "registered_tags")
            and dialect_tag not in BrokerEngineRegistry.registered_tags()
        ):
            BrokerEngineDiscovery.register_installed()

        self._executor.start()
        eff_primary_size = (
            max_size if max_size is not None else max(1, self._config.pool_size + self._config.max_overflow)
        )
        eff_replica_size = replica_max_size if replica_max_size is not None else eff_primary_size

        with self._transport._lock:
            had_route = pool_name in self._transport._pool_routes
            prev_route = self._transport._pool_routes.get(pool_name)
            had_cursor = pool_name in self._transport._route_cursors
            prev_cursor = self._transport._route_cursors.get(pool_name)

        def _restore_pool_routes() -> None:
            with self._transport._lock:
                if had_route and prev_route is not None:
                    self._transport._pool_routes[pool_name] = prev_route
                else:
                    self._transport._pool_routes.pop(pool_name, None)
                if had_cursor and prev_cursor is not None:
                    self._transport._route_cursors[pool_name] = prev_cursor
                else:
                    self._transport._route_cursors.pop(pool_name, None)

        pool_targets: list[tuple[str, str, int]] = [
            (pool_name, primary_url, eff_primary_size),
            *((bind_key, url, eff_replica_size) for _, bind_key, url in replica_entries),
        ]

        def _open_all() -> dict[str, int]:
            opened: list[tuple[str, int]] = []
            try:
                for bind_key, url, size in pool_targets:
                    engine_pool_id = BrokerEngineRegistry.open_pool(dialect_tag, url, size)
                    opened.append((bind_key, int(engine_pool_id)))
                if replica_max_size is not None:
                    for _, bind_key, _ in replica_entries:
                        self._transport.register_partition(bind_key, pool_size=replica_max_size)
                partition_map = self._transport.register_pool_routes(
                    pool_name,
                    primary_url=primary_url,
                    replica_urls=replica_urls,
                    pool_size=max_size,
                )
            except Exception:
                _restore_pool_routes()
                for _, engine_pool_id in opened:
                    with contextlib.suppress(Exception):
                        BrokerEngineRegistry.close_pool(dialect_tag, engine_pool_id)
                raise

            replaced: list[tuple[int, int]] = []
            with self._lock:
                for bind_key, engine_pool_id in opened:
                    part_id = partition_map[bind_key]
                    previous = self._pools.get(part_id)
                    if previous is not None and previous != (dialect_tag, engine_pool_id):
                        replaced.append(previous)
                    self._pools[part_id] = (dialect_tag, engine_pool_id)
            for old_tag, old_engine_pool_id in replaced:
                with contextlib.suppress(Exception):
                    BrokerEngineRegistry.close_pool(old_tag, old_engine_pool_id)
            return dict(opened)

        result: dict[str, int] = self._executor.submit(_open_all)
        return result

    def register_session_hooks(
        self,
        *,
        on_rollback: "Callable[[ReclaimedLease], None] | None" = None,
        on_dispose: "Callable[[ReclaimedLease], None] | None" = None,
        on_disposal_error: "Callable[[ReclaimedLease, Exception], None] | None" = None,
    ) -> None:
        """Register default rollback, disposal, and error callbacks invoked on crashed-worker recovery."""
        with self._lock:
            self._default_rollback = on_rollback
            self._default_dispose = on_dispose
            if on_disposal_error is not None:
                self._default_disposal_error = on_disposal_error

    def register_lease_session(
        self,
        slot_index: int,
        generation: int,
        *,
        dialect_tag: int = 0,
        engine_pool_id: int | None = None,
        session_id: int = 0,
        on_rollback: "Callable[[ReclaimedLease], None] | None" = None,
        on_dispose: "Callable[[ReclaimedLease], None] | None" = None,
        on_disposal_error: "Callable[[ReclaimedLease, Exception], None] | None" = None,
    ) -> None:
        """Attach explicit rollback/disposal hooks or engine pool metadata to a leased slot."""
        with self._lock:
            self._lease_sessions[(slot_index, generation)] = _SessionRegistration(
                dialect_tag=dialect_tag,
                engine_pool_id=engine_pool_id,
                session_id=session_id,
                on_rollback=on_rollback,
                on_dispose=on_dispose,
                on_disposal_error=on_disposal_error,
            )

    def on_worker_exit(self, worker_pid: int, *, timeout: float = 10.0) -> int:
        """Quarantine active leases held by ``worker_pid``, run owning-thread rollback, and dispose slots."""
        reclaimed = self._transport.reclaim_worker_leases(worker_pid)
        if not reclaimed:
            return 0
        self._executor.start()
        self._executor.submit(lambda: self._recover_batch(reclaimed), timeout=timeout)
        return len(reclaimed)

    def stop(self, timeout: float = 10.0) -> ShutdownReport:
        """Stop UDS attach serving, close registered pools within ``timeout``, and return a report."""
        start_ns = time.monotonic_ns()
        deadline = time.monotonic() + max(0.0, timeout)

        with self._lock:
            already_stopped = self._stopped
            server = self._attach_server
            self._attach_server = None
            self._stopped = True
            self._started = False
            self._stop_gen += 1

        if server is not None:
            with contextlib.suppress(Exception):
                server.stop()

        remaining_s = max(0.0, deadline - time.monotonic())
        close_timed_out = False
        if self._pools_to_close_count() > 0:
            try:
                self._executor.submit(self._close_registered_pools, timeout=remaining_s)
            except TimeoutError:
                close_timed_out = True

        remaining_s = max(0.0, deadline - time.monotonic())
        exec_completed, pending = self._executor.stop(timeout=remaining_s)
        completed = exec_completed and not close_timed_out

        if not already_stopped:
            if self._transport.created:
                with contextlib.suppress(OSError, RuntimeError):
                    self._transport.unlink()
            with contextlib.suppress(OSError, RuntimeError):
                self._transport.close()

        elapsed_ms = (time.monotonic_ns() - start_ns) / 1_000_000.0
        with self._lock:
            return ShutdownReport(
                completed=completed,
                closed_pools=self._closed_pools,
                rolled_back_leases=self._rolled_back_leases,
                disposed_leases=self._disposed_leases,
                rollback_errors=self._rollback_errors,
                disposal_errors=self._disposal_errors,
                last_disposal_error=self._last_disposal_error,
                pool_close_errors=self._pool_close_errors,
                last_pool_close_error=self._last_pool_close_error,
                pending_leases=pending,
                elapsed_ms=elapsed_ms,
            )

    def __enter__(self) -> "BrokerHost":
        self.start()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: "TracebackType | None",
    ) -> None:
        self.stop()

    def _pools_to_close_count(self) -> int:
        with self._lock:
            return len(self._pools)

    def _recover_batch(self, reclaimed: list[ReclaimedLease]) -> None:
        for lease in reclaimed:
            self._recover_single_lease(lease)

    def _record_disposal_error(
        self,
        *,
        lease: ReclaimedLease,
        stage: str,
        exc: Exception,
        callback: "Callable[[ReclaimedLease, Exception], None] | None",
    ) -> None:
        err_cls = type(exc).__name__
        sqlstate = getattr(exc, "sqlstate", None)
        safe_msg = _sanitize_recovery_message(str(exc))
        sqlstate_part = f" sqlstate={sqlstate}" if isinstance(sqlstate, str) and sqlstate else ""
        detail = (
            f"{stage} failed for slot={lease.slot_index} generation={lease.generation}: "
            f"{err_cls}{sqlstate_part}: {safe_msg}"
        )
        with self._lock:
            self._disposal_errors += 1
            self._last_disposal_error = detail
        logger.warning(
            "Broker lease disposal failed during recovery (stage=%s slot=%s generation=%s pool_id=%s error_type=%s%s): %s",
            stage,
            lease.slot_index,
            lease.generation,
            lease.pool_id,
            err_cls,
            sqlstate_part,
            safe_msg,
            extra={
                "stage": stage,
                "slot_index": lease.slot_index,
                "generation": lease.generation,
                "pool_id": lease.pool_id,
                "error_type": err_cls,
                "sqlstate": sqlstate if isinstance(sqlstate, str) else None,
            },
        )
        if callback is not None:
            try:
                callback(lease, exc)
            except Exception as cb_exc:  # noqa: BLE001
                logger.warning(
                    "Broker on_disposal_error callback failed (stage=%s slot=%s generation=%s error_type=%s): %s",
                    stage,
                    lease.slot_index,
                    lease.generation,
                    type(cb_exc).__name__,
                    _sanitize_recovery_message(str(cb_exc)),
                )

    def _recover_single_lease(self, lease: ReclaimedLease) -> None:
        with self._lock:
            reg = self._lease_sessions.pop((lease.slot_index, lease.generation), None)
            matched_gen = lease.generation
            if reg is None and lease.generation > 0:
                reg = self._lease_sessions.pop((lease.slot_index, lease.generation - 1), None)
                if reg is not None:
                    matched_gen = lease.generation - 1
            stale_keys = [key for key in self._lease_sessions if key[0] == lease.slot_index and key[1] < matched_gen]
            for key in stale_keys:
                self._lease_sessions.pop(key, None)
            pool_binding = self._pools.get(lease.pool_id) if lease.pool_id is not None else None
            default_rollback = self._default_rollback
            default_dispose = self._default_dispose
            default_disposal_error = self._default_disposal_error

        rollback_fn = reg.on_rollback if reg is not None and reg.on_rollback is not None else default_rollback
        dispose_fn = reg.on_dispose if reg is not None and reg.on_dispose is not None else default_dispose
        disposal_error_fn = (
            reg.on_disposal_error if reg is not None and reg.on_disposal_error is not None else default_disposal_error
        )

        rollback_attempted = False
        try:
            if rollback_fn is not None:
                rollback_attempted = True
                rollback_fn(lease)
            elif reg is not None and reg.engine_pool_id is not None and reg.dialect_tag > 0:
                rollback_attempted = True
                self._send_rollback(
                    reg.dialect_tag,
                    reg.engine_pool_id,
                    lease.slot_index,
                    lease.generation,
                )
            elif pool_binding is not None:
                dialect_tag, engine_pool_id = pool_binding
                rollback_attempted = True
                self._send_rollback(dialect_tag, engine_pool_id, lease.slot_index, lease.generation)
            if rollback_attempted:
                with self._lock:
                    self._rolled_back_leases += 1
        except Exception as exc:  # noqa: BLE001
            err_cls = type(exc).__name__
            sqlstate = getattr(exc, "sqlstate", None)
            logger.debug(
                "Broker rollback failed for reclaimed lease %s (error_type=%s sqlstate=%s): %s",
                lease.slot_index,
                err_cls,
                sqlstate,
                _sanitize_recovery_message(str(exc)),
            )
            with self._lock:
                self._rollback_errors += 1

        dispose_hook_failed = False
        if dispose_fn is not None:
            try:
                dispose_fn(lease)
            except Exception as exc:
                dispose_hook_failed = True
                logger.debug("Broker on_dispose callback failed", exc_info=True)
                self._record_disposal_error(
                    lease=lease,
                    stage="on_dispose",
                    exc=exc,
                    callback=disposal_error_fn,
                )

        try:
            self._transport.dispose_quarantined(lease.slot_index, lease.generation)
        except Exception as exc:
            logger.debug("Broker dispose_quarantined failed", exc_info=True)
            self._record_disposal_error(
                lease=lease,
                stage="dispose_quarantined",
                exc=exc,
                callback=disposal_error_fn,
            )
        else:
            if not dispose_hook_failed:
                with self._lock:
                    self._disposed_leases += 1

    @staticmethod
    def _send_rollback(
        dialect_tag: int,
        engine_pool_id: int,
        lease_slot: int,
        lease_generation: int,
    ) -> None:
        req_id = max(1, time.monotonic_ns() & 0x7FFF_FFFF_FFFF_FFFF)
        req = DBRPCRequest(
            version=DBRPC_VERSION,
            op=int(DBRPCOp.ROLLBACK),
            request_id=req_id,
            lease_slot=lease_slot,
            lease_generation=lease_generation,
        )
        raw_resp = BrokerEngineRegistry.execute(dialect_tag, engine_pool_id, encode_dbrpc_request(req))
        checked_response(raw_resp, req_id)

    def _close_registered_pools(self) -> None:
        with self._lock:
            items = list(self._pools.items())
            self._pools.clear()
        for pool_id, (dialect_tag, engine_pool_id) in items:
            try:
                BrokerEngineRegistry.close_pool(dialect_tag, engine_pool_id)
            except Exception as exc:
                error_detail = (
                    f"close_pool failed for pool_id={pool_id} dialect_tag={dialect_tag} "
                    f"engine_pool_id={engine_pool_id}: {type(exc).__name__}: {exc}"
                )
                with self._lock:
                    self._pool_close_errors += 1
                    self._last_pool_close_error = error_detail
                logger.warning(
                    "Broker engine pool close failed during shutdown (pool_id=%s dialect_tag=%s engine_pool_id=%s): %s",
                    pool_id,
                    dialect_tag,
                    engine_pool_id,
                    exc,
                    exc_info=exc,
                    extra={
                        "pool_id": pool_id,
                        "dialect_tag": dialect_tag,
                        "engine_pool_id": engine_pool_id,
                        "error_type": type(exc).__name__,
                    },
                )
            else:
                with self._lock:
                    self._closed_pools += 1


logger = logging.getLogger(__name__)

_CREDENTIAL_URI_RE: Final[re.Pattern[str]] = re.compile(r"://[^/\s:@]+:[^/\s@]+@")
_SECRET_KV_RE: Final[re.Pattern[str]] = re.compile(
    r"(?i)\b(password|passwd|pwd|secret|token|apikey|api_key)\s*=\s*[^\s,;'\"]+"
)
_SQL_FRAGMENT_RE: Final[re.Pattern[str]] = re.compile(
    r"(?i)\b(select|insert|update|delete|create|drop|alter|values|where)\b.*"
)


def _sanitize_recovery_message(message: str) -> str:
    cleaned = "".join(" " if ch in "\r\n\t" else ch for ch in message if ch >= " " or ch in "\r\n\t").strip()
    cleaned = _CREDENTIAL_URI_RE.sub("://[REDACTED]@", cleaned)
    cleaned = _SECRET_KV_RE.sub(r"\1=[REDACTED]", cleaned)
    cleaned = _SQL_FRAGMENT_RE.sub("[REDACTED_SQL]", cleaned)
    if len(cleaned) > 200:
        cleaned = f"{cleaned[:197]}..."
    return cleaned or "recovery error"


class _SessionRegistration(msgspec.Struct, frozen=True):
    """Registered rollback and disposal metadata for a leased slot."""

    dialect_tag: int = 0
    engine_pool_id: int | None = None
    session_id: int = 0
    on_rollback: "Callable[[ReclaimedLease], None] | None" = None
    on_dispose: "Callable[[ReclaimedLease], None] | None" = None
    on_disposal_error: "Callable[[ReclaimedLease, Exception], None] | None" = None


class _HostExecutor:
    """Dedicated single-thread executor preserving C-driver thread affinity."""

    def __init__(self) -> None:
        self._queue: queue.Queue[tuple[Callable[[], Any], threading.Event, list[Any], list[BaseException]] | None] = (
            queue.Queue()
        )
        self._thread: threading.Thread | None = None
        self._thread_id: int | None = None
        self._ready = threading.Event()
        self._aborted = threading.Event()
        self._lock = threading.Lock()

    @property
    def owning_thread_id(self) -> int | None:
        """Return OS thread identifier of the dedicated broker host thread."""
        with self._lock:
            return self._thread_id

    def _wait_ready(self, ready_evt: threading.Event, timeout: float = 5.0) -> bool:
        return ready_evt.wait(timeout=timeout)

    def start(self) -> None:
        """Start the dedicated single-thread executor if not already active."""
        with self._lock:
            if self._thread is not None and self._thread.is_alive() and self._ready.is_set():
                return
            if self._thread is not None and self._thread.is_alive():
                thread = self._thread
                q = self._queue
                ready_evt = self._ready
                aborted_evt = self._aborted
            else:
                q = queue.Queue()
                ready_evt = threading.Event()
                aborted_evt = threading.Event()
                self._queue = q
                self._ready = ready_evt
                self._aborted = aborted_evt
                self._thread_id = None
                thread = threading.Thread(
                    target=self._run_loop,
                    args=(q, ready_evt, aborted_evt),
                    name="vtb-broker-host",
                    daemon=True,
                )
                self._thread = thread
                thread.start()
        if not self._wait_ready(ready_evt, timeout=5.0):
            with self._lock:
                aborted_evt.set()
                if self._thread is thread:
                    self._thread = None
                    self._thread_id = None
            q.put(None)
            raise BrokerAttachError("broker host executor failed to become ready within 5.0s")

    def submit(self, fn: "Callable[[], Any]", *, timeout: float | None = 10.0) -> Any:
        """Execute ``fn`` synchronously on the owning executor thread."""
        self.start()
        with self._lock:
            q = self._queue
        done = threading.Event()
        result_box: list[Any] = []
        error_box: list[BaseException] = []
        q.put((fn, done, result_box, error_box))
        if not done.wait(timeout=timeout):
            raise TimeoutError("broker host executor task timed out")
        if error_box:
            raise error_box[0]
        return result_box[0] if result_box else None

    def stop(self, timeout: float = 10.0) -> tuple[bool, int]:
        """Drain queued work and terminate the owning thread within ``timeout``."""
        with self._lock:
            thread = self._thread
            q = self._queue
        if thread is None or not thread.is_alive():
            pending = self._drain_pending_count(q)
            with self._lock:
                if self._thread is thread:
                    self._thread = None
                    self._thread_id = None
            return True, pending
        q.put(None)
        thread.join(timeout=max(0.0, timeout))
        if thread.is_alive():
            pending = 1 + self._drain_pending_count(q)
            return False, pending
        with self._lock:
            if self._thread is thread:
                self._thread = None
                self._thread_id = None
        return True, 0

    def _run_loop(
        self,
        q: "queue.Queue[tuple[Callable[[], Any], threading.Event, list[Any], list[BaseException]] | None]",
        ready_evt: threading.Event,
        aborted_evt: threading.Event,
    ) -> None:
        with self._lock:
            if aborted_evt.is_set():
                return
            self._thread_id = threading.get_ident()
            ready_evt.set()
        while True:
            if aborted_evt.is_set():
                return
            item = q.get()
            if item is None:
                q.task_done()
                break
            if aborted_evt.is_set():
                q.task_done()
                break
            fn, done, result_box, error_box = item
            try:
                result_box.append(fn())
            except BaseException as exc:
                logger.debug("Broker host worker raised exception forwarded to caller", exc_info=True)
                error_box.append(exc)
            finally:
                done.set()
                q.task_done()

    @staticmethod
    def _drain_pending_count(
        q: "queue.Queue[tuple[Callable[[], Any], threading.Event, list[Any], list[BaseException]] | None]",
    ) -> int:
        count = 0
        while True:
            try:
                item = q.get_nowait()
            except queue.Empty:
                break
            if item is not None:
                count += 1
        return count
