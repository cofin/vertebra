"""Cloud and internal platform runtime adapter, cgroup v2 sizing, z-pages, and lame-duck drain."""

import array
import asyncio
import collections.abc
import concurrent.futures
import contextlib
import gc
import inspect
import math
import os
import socket
import sys
import tempfile
import threading
import time
import tracemalloc
from importlib.metadata import entry_points
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar, Final, Protocol, cast
from urllib.parse import parse_qsl

import msgspec

from vertebra.framework.di import Provider
from vertebra.framework.plugins import InitPlugin, RouteLabels
from vertebra.framework.routing.router import Route
from vertebra.server.dispatch.exceptions import mark_observation_before_send
from vertebra.utils.lifecycle import LameDuckController, _thread_shard_index
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import encode_json_bytes

if TYPE_CHECKING:
    from vertebra.framework.config import AppConfig
    from vertebra.server.lanes import LaneConfig, LaneMetrics, WorkerRunner
    from vertebra.server.loops import EventLoopPool, LoopTaskSnapshot
    from vertebra.telemetry.otel import EventLoopRecorder

    class _WorkerRunnerMetrics(Protocol):
        """Structural contract for worker lane configuration and metrics exposition."""

        @property
        def lanes(self) -> collections.abc.Mapping[str, LaneConfig]: ...

        @property
        def metrics(self) -> collections.abc.Mapping[str, LaneMetrics]: ...


__all__ = (
    "CgroupQuota",
    "HealthProbeServer",
    "LameDuckController",
    "PlatformAdapter",
    "SHMAllocationPolicy",
    "ZPagesConfig",
    "ZPagesPlugin",
    "ZPagesRegistry",
)

_PROMETHEUS_CONTENT_TYPE: Final[str] = "text/plain; version=0.0.4; charset=utf-8"
_RPC_SHARD_COUNT: Final[int] = 32
_RPC_SHARD_MASK: Final[int] = _RPC_SHARD_COUNT - 1

_HTTP_REASON_PHRASES: Final[dict[int, str]] = {
    200: "OK",
    400: "Bad Request",
    404: "Not Found",
    405: "Method Not Allowed",
    503: "Service Unavailable",
}


class CgroupQuota(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Detected Linux cgroup v2 CPU and memory limits for container-aware auto-sizing."""

    cpu_quota_cores: float
    """Detected fractional CPU core quota from Linux cgroup v2 `cpu.max`."""
    effective_workers: int
    """Recommended worker process count (`max(1, ceil(cpu_quota_cores))`)."""
    memory_max_bytes: int | None
    """Maximum container memory limit in bytes from `memory.max`, or `None` when unbounded."""

    @classmethod
    def detect(
        cls,
        cpu_max_path: str | Path = "/sys/fs/cgroup/cpu.max",
        *,
        memory_max_path: str | Path = "/sys/fs/cgroup/memory.max",
        host_cpus: int | None = None,
        fallback_cpus: int | None = None,
    ) -> "CgroupQuota":
        """Read Linux cgroup v2 cpu.max and memory.max to compute container-safe worker counts."""
        resolved_cpus = host_cpus or fallback_cpus or (os.cpu_count() or 1)
        cpu_cores = float(resolved_cpus)
        cpu_file = Path(cpu_max_path)
        if cpu_file.is_file():
            try:
                raw_cpu = cpu_file.read_text(encoding="utf-8").strip().split()
                if len(raw_cpu) == 2 and raw_cpu[0] != "max":
                    quota_us = int(raw_cpu[0])
                    period_us = int(raw_cpu[1])
                    if quota_us > 0 and period_us > 0:
                        cpu_cores = quota_us / period_us
            except (OSError, ValueError):
                pass

        mem_bytes: int | None = None
        mem_file = Path(memory_max_path)
        if mem_file.is_file():
            try:
                raw_mem = mem_file.read_text(encoding="utf-8").strip()
                if raw_mem and raw_mem != "max":
                    mem_bytes = int(raw_mem)
            except (OSError, ValueError):
                pass

        workers = max(1, math.ceil(cpu_cores))
        return cls(
            cpu_quota_cores=cpu_cores,
            effective_workers=workers,
            memory_max_bytes=mem_bytes,
        )

    @classmethod
    def effective_cpu_count(
        cls,
        cpu_max_path: str | Path = "/sys/fs/cgroup/cpu.max",
    ) -> int:
        """Return container- and affinity-aware effective CPU count for thread/worker auto-sizing."""
        sched_getaffinity = getattr(os, "sched_getaffinity", None)
        if callable(sched_getaffinity):
            try:
                get_affinity = cast("collections.abc.Callable[[int], set[int]]", sched_getaffinity)
                affinity_cpus = max(1, len(get_affinity(0)))
            except OSError:
                affinity_cpus = os.cpu_count() or 1
        else:
            affinity_cpus = os.cpu_count() or 1
        quota = cls.detect(cpu_max_path=cpu_max_path, host_cpus=affinity_cpus)
        return max(1, min(affinity_cpus, quota.effective_workers))


class SHMAllocationPolicy(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Shared-memory allocation policy for Kubernetes (64 MiB /dev/shm) and read-only rootfs."""

    prefer_memfd: bool = True
    """Use anonymous `memfd_create` file descriptors when supported by the kernel."""
    shm_dir: str = "/dev/shm"
    """Filesystem mount path inspected for free space when `memfd_create` is unavailable."""
    min_free_bytes: int = 16 * 1024 * 1024
    """Minimum free bytes required in `shm_dir` before falling back to temporary files."""

    def validate_environment(self) -> bool:
        """Validate whether the current host or container environment satisfies SHM policy requirements."""
        if self.prefer_memfd and hasattr(os, "memfd_create"):
            return True
        if Path(self.shm_dir).is_dir():
            try:
                st = os.statvfs(self.shm_dir)
                free_bytes = st.f_bavail * st.f_frsize
            except OSError:
                return False
            else:
                return free_bytes >= self.min_free_bytes
        return True

    def allocate_anonymous_shm_fd(self, name: str, size: int) -> tuple[int, str]:
        """Allocate an anonymous shared-memory file descriptor and return (fd, backend)."""
        if size <= 0:
            msg = f"size must be > 0 (got {size})"
            raise ValueError(msg)
        if self.prefer_memfd and sys.platform == "linux" and hasattr(os, "memfd_create"):
            fd = os.memfd_create(f"vertebra-{name}", os.MFD_CLOEXEC)
            backend = "memfd"
        else:
            with tempfile.TemporaryFile() as tmp:
                fd = os.dup(tmp.fileno())
            backend = "tmpfile"
        os.ftruncate(fd, size)
        return fd, backend

    @classmethod
    def allocate_fd(
        cls,
        name: str,
        size: int,
        policy: "SHMAllocationPolicy | None" = None,
    ) -> tuple[int, str]:
        """Allocate an anonymous shared-memory file descriptor using policy or defaults."""
        active_policy = policy if policy is not None else cls()
        return active_policy.allocate_anonymous_shm_fd(name, size)

    @staticmethod
    def send_fd(sock: socket.socket, fd: int, payload: bytes = b"VTB_SHM") -> None:
        """Send a file descriptor to a peer process over an AF_UNIX socket using SCM_RIGHTS."""
        fds = array.array("i", [fd])
        sock.sendmsg([payload], [(socket.SOL_SOCKET, socket.SCM_RIGHTS, fds)])

    @staticmethod
    def recv_fd(sock: socket.socket, max_payload_bytes: int = 64) -> int:
        """Receive a file descriptor from an AF_UNIX socket via SCM_RIGHTS."""
        fds = array.array("i")
        _msg, ancdata, _flags, _addr = sock.recvmsg(
            max_payload_bytes,
            socket.CMSG_LEN(fds.itemsize),
        )
        for cmsg_level, cmsg_type, cmsg_data in ancdata:
            if cmsg_level == socket.SOL_SOCKET and cmsg_type == socket.SCM_RIGHTS:
                fds.frombytes(cmsg_data[: len(cmsg_data) - (len(cmsg_data) % fds.itemsize)])
        if not fds:
            err = "No file descriptor received in SCM_RIGHTS ancillary data"
            raise RuntimeError(err)
        return int(fds[0])


class ZPagesRegistry:
    """Provides diagnostic payloads for /statusz, /healthz, /varz, /rpcz, /brokerz, and /taskz."""

    _loaded_adapter_plugins: ClassVar[dict[str, tuple[Any, ...]]] = {}

    def __init__(
        self,
        service_name: str = "vertebra",
        lame_duck: LameDuckController | None = None,
        *,
        enable_heap_capture: bool = False,
    ) -> None:
        self.service_name = service_name
        self.started_at = time.time()
        self._started_monotonic = time.monotonic()
        self.lame_duck = lame_duck or LameDuckController()
        self._enable_heap_capture = enable_heap_capture
        self._lock = threading.Lock()
        self._vars: dict[str, Any] = {}
        self._rpc_shards: tuple[tuple[threading.Lock, dict[str, list[int]]], ...] = tuple(
            (threading.Lock(), {}) for _ in range(_RPC_SHARD_COUNT)
        )
        self._broker_providers: dict[str, collections.abc.Callable[[], dict[str, object]]] = {}
        self._event_loops: dict[str, tuple[asyncio.AbstractEventLoop, int | None]] = {}
        self._loop_pools: dict[str, EventLoopPool] = {}
        self._loop_recorders: dict[str, EventLoopRecorder] = {}
        self._workers: dict[str, tuple[LameDuckController, int | None, str]] = {}

    def register_broker(
        self,
        name: str,
        provider: collections.abc.Callable[[], dict[str, object]],
    ) -> None:
        """Register a broker telemetry provider function."""
        with self._lock:
            self._broker_providers[name] = provider

    def register_event_loop(
        self,
        name: str,
        loop: asyncio.AbstractEventLoop,
        *,
        shard_id: int | None = None,
    ) -> None:
        """Register a named asyncio event loop for /taskz diagnostics."""
        with self._lock:
            self._event_loops[name] = (loop, shard_id)

    def register_loop_pool(self, name: str, pool: "EventLoopPool") -> None:
        """Register an EventLoopPool for /taskz diagnostics across all shards."""
        with self._lock:
            self._loop_pools[name] = pool

    def register_worker(
        self,
        name: str,
        lame_duck: LameDuckController,
        *,
        worker_id: int | None = None,
        state: str = "ready",
    ) -> None:
        """Register a worker lifecycle handle for lazy /varz active_requests and state reporting."""
        with self._lock:
            self._workers[name] = (lame_duck, worker_id, state)

    def set_worker_state(self, name: str, state: str) -> None:
        """Update a registered worker's lifecycle state without hot-path locking."""
        with self._lock:
            existing = self._workers.get(name)
            if existing is not None:
                lame_duck, worker_id, _prev_state = existing
                self._workers[name] = (lame_duck, worker_id, state)

    def register_loop_recorder(self, name: str, recorder: "EventLoopRecorder") -> None:
        """Register an EventLoopRecorder so /varz exports its latest lag and active-task snapshots."""
        with self._lock:
            self._loop_recorders[name] = recorder

    @classmethod
    def discover_adapters(
        cls,
        group: str = "vertebra.platform_adapters",
    ) -> "list[PlatformAdapter]":
        """Build PlatformAdapter instances from the plugins installed under group.

        Installed distributions are scanned and entry points loaded once per process for each
        group; every call builds new adapter instances from the loaded objects.
        """
        loaded_plugins = cls._loaded_adapter_plugins.get(group)
        if loaded_plugins is None:
            loaded_plugins = tuple(ep.load() for ep in entry_points(group=group))
            cls._loaded_adapter_plugins[group] = loaded_plugins
        return [
            cast("collections.abc.Callable[[], PlatformAdapter]", loaded)()
            if callable(loaded)
            else cast("PlatformAdapter", loaded)
            for loaded in loaded_plugins
        ]

    def set_var(self, name: str, value: Any) -> None:
        """Export a runtime variable in /varz."""
        with self._lock:
            self._vars[name] = value

    def record_rpc(self, method: str, *, ok: bool = True) -> None:
        """Record an RPC or route invocation for /rpcz using thread-striped shard locks."""
        shard_lock, shard_stats = self._rpc_shards[_thread_shard_index(_RPC_SHARD_MASK)]
        with shard_lock:
            counts = shard_stats.get(method)
            if counts is None:
                shard_stats[method] = [1, 0 if ok else 1]
            else:
                counts[0] += 1
                if not ok:
                    counts[1] += 1

    def get_vars_payload(self) -> dict[str, Any]:
        """Build the /varz payload, adding lazy worker stats and loop_telemetry when registered."""
        with self._lock:
            payload: dict[str, Any] = dict(self._vars)
            workers = list(self._workers.items())
            recorders = list(self._loop_recorders.items())

        if workers:
            if len(workers) == 1:
                _name, (ld, wid, st) = workers[0]
                payload["active_requests"] = ld.in_flight
                payload["worker_state"] = st
                if wid is not None:
                    payload["worker_id"] = wid
            else:
                sorted_workers = sorted(workers, key=lambda item: item[0])
                worker_details: dict[str, dict[str, Any]] = {}
                total_active = 0
                states: set[str] = set()
                for name, (ld, wid, st) in sorted_workers:
                    in_flight = ld.in_flight
                    total_active += in_flight
                    states.add(st)
                    worker_details[name] = {
                        "worker_id": wid,
                        "state": st,
                        "active_requests": in_flight,
                    }
                payload["active_requests"] = total_active
                if "ready" in states:
                    payload["worker_state"] = "ready"
                elif "draining" in states:
                    payload["worker_state"] = "draining"
                else:
                    payload["worker_state"] = "stopped"
                payload["workers"] = worker_details

        if recorders:
            payload["loop_telemetry"] = {
                name: self._serialize_loop_recorder(rec) for name, rec in sorted(recorders, key=lambda item: item[0])
            }

        return payload

    def has_remote_loops(self, caller_loop: asyncio.AbstractEventLoop | None = None) -> bool:
        """Return True when any registered active loop runs on a loop other than caller_loop."""
        active_caller = caller_loop if caller_loop is not None else self._running_loop_or_none()
        for _label, loop, _shard_id, _allow_idle_direct in self._collect_loop_targets(active_caller):
            if not loop.is_closed() and loop is not active_caller and loop.is_running():
                return True
        return False

    def get_tasks_payload(self) -> dict[str, Any]:
        """Collect synchronous /taskz diagnostic snapshots across active registered event loops."""
        loops_mod = ensure_module("vertebra.server.loops")
        capture_local = loops_mod.capture_loop_task_snapshots
        capture_remote = loops_mod._capture_loop_task_snapshots_remote
        probe_name: str = loops_mod._TASKZ_PROBE_TASK_NAME
        caller_loop = self._running_loop_or_none()
        entries = self._collect_loop_targets(caller_loop)

        per_loop: dict[str, list[dict[str, Any]]] = {}
        all_tasks: list[dict[str, Any]] = []
        for label, loop, shard_id, allow_idle_direct in entries:
            if loop.is_closed():
                continue
            if loop is caller_loop or (allow_idle_direct and not loop.is_running()):
                raw_snaps = [snap for snap in capture_local(loop, shard_id=shard_id) if snap.task_name != probe_name]
            elif loop.is_running():
                coro = capture_remote(loop, shard_id=shard_id)
                try:
                    fut = asyncio.run_coroutine_threadsafe(coro, loop)
                except RuntimeError:
                    coro.close()
                    continue
                try:
                    raw_snaps = fut.result(timeout=1.0)
                except (
                    TimeoutError,
                    concurrent.futures.TimeoutError,
                    concurrent.futures.CancelledError,
                    RuntimeError,
                ):
                    fut.cancel()
                    continue
            else:
                continue

            serialized = [self._snapshot_to_dict(snap) for snap in raw_snaps]
            per_loop[label] = serialized
            all_tasks.extend(serialized)

        return {
            "status": "ok",
            "service": self.service_name,
            "total_tasks": len(all_tasks),
            "tasks": all_tasks,
            "loops": per_loop,
        }

    async def get_tasks_payload_async(self) -> dict[str, Any]:
        """Collect non-blocking async /taskz snapshots across inline and background shard loops."""
        loops_mod = ensure_module("vertebra.server.loops")
        capture_local = loops_mod.capture_loop_task_snapshots
        capture_remote = loops_mod._capture_loop_task_snapshots_remote
        probe_name: str = loops_mod._TASKZ_PROBE_TASK_NAME
        caller_loop = self._running_loop_or_none()
        entries = self._collect_loop_targets(caller_loop)

        ordered_labels: list[str] = []
        local_results: dict[str, list[Any]] = {}
        remote_jobs: list[tuple[str, concurrent.futures.Future[Any]]] = []

        for label, loop, shard_id, allow_idle_direct in entries:
            if loop.is_closed():
                continue
            if loop is caller_loop or (allow_idle_direct and not loop.is_running()):
                ordered_labels.append(label)
                local_results[label] = [
                    snap for snap in capture_local(loop, shard_id=shard_id) if snap.task_name != probe_name
                ]
            elif loop.is_running():
                coro = capture_remote(loop, shard_id=shard_id)
                try:
                    fut = asyncio.run_coroutine_threadsafe(coro, loop)
                except RuntimeError:
                    coro.close()
                    continue
                ordered_labels.append(label)
                remote_jobs.append((label, fut))

        if remote_jobs:
            awaited = await asyncio.gather(
                *(asyncio.wait_for(asyncio.wrap_future(fut), timeout=1.0) for _, fut in remote_jobs),
                return_exceptions=True,
            )
            for (label, fut), outcome in zip(remote_jobs, awaited, strict=True):
                if isinstance(outcome, BaseException):
                    fut.cancel()
                    continue
                local_results[label] = outcome

        per_loop: dict[str, list[dict[str, Any]]] = {}
        all_tasks: list[dict[str, Any]] = []
        for label in ordered_labels:
            if label not in local_results:
                continue
            serialized = [self._snapshot_to_dict(snap) for snap in local_results[label]]
            per_loop[label] = serialized
            all_tasks.extend(serialized)

        return {
            "status": "ok",
            "service": self.service_name,
            "total_tasks": len(all_tasks),
            "tasks": all_tasks,
            "loops": per_loop,
        }

    def get_heap_payload(
        self,
        *,
        top_n: int = 20,
        enable_if_inactive: bool = False,
    ) -> dict[str, Any]:
        """Build a Python heap diagnostic payload with zero tracemalloc overhead when disabled."""
        limit = max(1, min(top_n, 200))
        if (
            self._enable_heap_capture
            and (enable_if_inactive or not tracemalloc.is_tracing())
            and not tracemalloc.is_tracing()
        ):
            tracemalloc.start()

        is_tracing = tracemalloc.is_tracing()
        payload: dict[str, Any] = {
            "status": "ok",
            "service": self.service_name,
            "heap_capture_enabled": self._enable_heap_capture,
            "tracemalloc_active": is_tracing,
            "gc_count": list(gc.get_count()),
            "allocated_blocks": sys.getallocatedblocks(),
        }
        if is_tracing:
            current_bytes, peak_bytes = tracemalloc.get_traced_memory()
            snapshot = tracemalloc.take_snapshot()
            stats = snapshot.statistics("lineno")[:limit]
            payload["current_bytes"] = current_bytes
            payload["peak_bytes"] = peak_bytes
            payload["top_allocations"] = [
                {
                    "size_bytes": stat.size,
                    "count": stat.count,
                    "traceback": [f"{Path(frame.filename).name}:{frame.lineno}" for frame in stat.traceback],
                }
                for stat in stats
            ]
        else:
            payload["current_bytes"] = None
            payload["peak_bytes"] = None
            payload["top_allocations"] = []
        return payload

    def handle_zpage(self, path: str, *, query: str = "") -> tuple[int, bytes]:
        """Render a JSON diagnostic z-page for path and optional query string."""
        clean_path, _, embedded_query = path.partition("?")
        effective_query = query or embedded_query
        if clean_path == "/healthz":
            code, body = self.lame_duck.readiness_status()
            return code, encode_json_bytes(body)
        if clean_path == "/statusz":
            uptime = max(0.0, time.monotonic() - self._started_monotonic)
            return 200, encode_json_bytes(
                {
                    "service": self.service_name,
                    "uptime_seconds": uptime,
                    "lame_duck": self.lame_duck.is_lame_duck,
                }
            )
        if clean_path == "/varz":
            return 200, encode_json_bytes(self.get_vars_payload())
        if clean_path == "/rpcz":
            rpc_snapshot: dict[str, dict[str, int]] = {}
            for shard_lock, shard_stats in self._rpc_shards:
                with shard_lock:
                    for method, counts in shard_stats.items():
                        entry = rpc_snapshot.get(method)
                        if entry is None:
                            rpc_snapshot[method] = {"count": counts[0], "errors": counts[1]}
                        else:
                            entry["count"] += counts[0]
                            entry["errors"] += counts[1]
            return 200, encode_json_bytes(rpc_snapshot)
        if clean_path in ("/brokerz", "/debug/zpages/broker"):
            with self._lock:
                providers = list(self._broker_providers.items())
            return 200, encode_json_bytes(
                {
                    "status": "ok",
                    "brokers": {name: provider() for name, provider in providers},
                }
            )
        if clean_path in ("/taskz", "/debug/zpages/tasks"):
            return 200, encode_json_bytes(self.get_tasks_payload())
        if clean_path == "/debug/pprof/heap":
            top_n, enable_if_inactive = self._parse_heap_query(effective_query)
            if enable_if_inactive and not self._enable_heap_capture:
                return 403, encode_json_bytes(
                    {
                        "error": "heap_capture_disabled",
                        "service": self.service_name,
                        "tracemalloc_active": tracemalloc.is_tracing(),
                    }
                )
            return 200, encode_json_bytes(self.get_heap_payload(top_n=top_n, enable_if_inactive=enable_if_inactive))
        return 404, encode_json_bytes({"error": "not_found"})

    def _collect_loop_targets(
        self,
        caller_loop: asyncio.AbstractEventLoop | None,
    ) -> list[tuple[str, asyncio.AbstractEventLoop, int | None, bool]]:
        with self._lock:
            event_loops = list(self._event_loops.items())
            loop_pools = list(self._loop_pools.items())

        targets: list[tuple[str, asyncio.AbstractEventLoop, int | None, bool]] = []
        for name, (loop, shard_id) in event_loops:
            if loop.is_closed():
                continue
            targets.append((name, loop, shard_id, False))

        for pool_name, pool in loop_pools:
            if pool._stopped:
                continue
            inline_single = pool._inline_single
            for idx, loop in enumerate(pool.loops):
                if loop.is_closed():
                    continue
                targets.append((f"{pool_name}.shard.{idx}", loop, idx, inline_single))

        if not event_loops and not loop_pools and caller_loop is not None and not caller_loop.is_closed():
            targets.append(("default", caller_loop, None, False))

        return targets

    @staticmethod
    def _serialize_loop_recorder(recorder: "EventLoopRecorder") -> dict[str, Any]:
        """Serialize an EventLoopRecorder's per-shard latest samples and lag histogram for /varz."""
        latest = recorder.latest_by_shard()
        hist = recorder.lag_histogram()
        return {
            "shards": {
                str(shard_id): {
                    "shard_id": sample.shard_id,
                    "backend": sample.backend,
                    "lag_ms": sample.lag_ms,
                    "active_tasks": sample.active_tasks,
                    "pending_callbacks": sample.pending_callbacks,
                    "unhandled_exceptions": sample.unhandled_exceptions,
                    "recorded_at_ns": sample.recorded_at_ns,
                }
                for shard_id, sample in sorted(latest.items())
            },
            "lag_histogram": {
                "count": hist.count,
                "min_ms": hist.min,
                "max_ms": hist.max,
                "sum_ms": hist.sum,
                "p50_ms": hist.p50,
                "p90_ms": hist.p90,
                "p99_ms": hist.p99,
            },
        }

    @staticmethod
    def _running_loop_or_none() -> asyncio.AbstractEventLoop | None:
        try:
            return asyncio.get_running_loop()
        except RuntimeError:
            return None

    @staticmethod
    def _parse_heap_query(query: str) -> tuple[int, bool]:
        """Parse top_n and capture flags from a /debug/pprof/heap query string."""
        top_n = 20
        enable_if_inactive = False
        if not query:
            return top_n, enable_if_inactive
        for key, value in parse_qsl(query, keep_blank_values=False):
            if key == "capture":
                if value.strip().lower() in {"1", "true", "yes", "on"}:
                    enable_if_inactive = True
            elif key in {"top_n", "limit"}:
                try:
                    parsed = int(value)
                except ValueError:
                    continue
                if parsed > 0:
                    top_n = min(parsed, 200)
        return top_n, enable_if_inactive

    @staticmethod
    def _snapshot_to_dict(snap: "LoopTaskSnapshot") -> dict[str, Any]:
        return {
            "task_name": snap.task_name,
            "coro_qualname": snap.coro_qualname,
            "done": snap.done,
            "cancelled": snap.cancelled,
            "shard_id": snap.shard_id,
            "call_graph": snap.call_graph,
        }


class HealthProbeServer:
    """Lightweight asyncio HTTP/1.1 health probe and Prometheus metrics server backed by ``ZPagesRegistry``."""

    __slots__ = ("_bound_port", "_host", "_metrics_provider", "_port", "_server", "_worker_runner", "_zpages")

    def __init__(
        self,
        zpages: ZPagesRegistry,
        *,
        host: str = "127.0.0.1",
        port: int = 8000,
        worker_runner: "WorkerRunner | _WorkerRunnerMetrics | None" = None,
        metrics_provider: (
            collections.abc.Callable[
                [],
                collections.abc.Mapping[str, int | float]
                | collections.abc.Awaitable[collections.abc.Mapping[str, int | float]],
            ]
            | None
        ) = None,
    ) -> None:
        self._zpages = zpages
        self._host = host
        self._port = port
        self._bound_port = port
        self._worker_runner = worker_runner
        self._metrics_provider = metrics_provider
        self._server: asyncio.Server | None = None

    @property
    def bound_port(self) -> int:
        """Return the TCP port the probe server is bound to."""
        return self._bound_port

    async def start(self) -> None:
        """Start listening for incoming health probe HTTP connections."""
        if self._server is not None:
            return
        self._server = await asyncio.start_server(
            self._handle_connection,
            self._host,
            self._port,
        )
        if self._server.sockets:
            sockname = self._server.sockets[0].getsockname()
            if isinstance(sockname, tuple) and len(sockname) >= 2:
                self._bound_port = int(sockname[1])

    async def stop(self) -> None:
        """Close the probe server and wait for active connections to finish."""
        server = self._server
        if server is None:
            return
        self._server = None
        server.close()
        await server.wait_closed()

    async def render_prometheus_metrics(self) -> str:
        """Render Prometheus 0.0.4 text exposition metrics for worker lanes and optional queue backlogs."""
        ready = 0 if self._zpages.lame_duck.is_lame_duck else 1
        lines: list[str] = [
            "# HELP vertebra_worker_ready Whether the worker process is ready (1) or draining (0).",
            "# TYPE vertebra_worker_ready gauge",
            f"vertebra_worker_ready {ready}",
        ]
        runner = self._worker_runner
        if runner is not None:
            lane_metrics = runner.metrics
            lane_configs = runner.lanes
            lane_names = sorted(set(lane_metrics) | set(lane_configs))
            if lane_names:
                lines.extend(
                    (
                        "# HELP vertebra_worker_lane_in_flight Current number of tasks executing in a worker lane.",
                        "# TYPE vertebra_worker_lane_in_flight gauge",
                    )
                )
                for name in lane_names:
                    metric = lane_metrics.get(name)
                    in_flight = metric.in_flight if metric is not None else 0
                    lines.append(f'vertebra_worker_lane_in_flight{{lane="{_escape_prom_label(name)}"}} {in_flight}')

                lines.extend(
                    (
                        "# HELP vertebra_worker_lane_completed_total Cumulative completed tasks per worker lane.",
                        "# TYPE vertebra_worker_lane_completed_total counter",
                    )
                )
                for name in lane_names:
                    metric = lane_metrics.get(name)
                    completed = metric.processed_total if metric is not None else 0
                    lines.append(
                        f'vertebra_worker_lane_completed_total{{lane="{_escape_prom_label(name)}"}} {completed}'
                    )

                lines.extend(
                    (
                        "# HELP vertebra_worker_lane_failed_total Cumulative failed tasks per worker lane.",
                        "# TYPE vertebra_worker_lane_failed_total counter",
                    )
                )
                for name in lane_names:
                    metric = lane_metrics.get(name)
                    failed = metric.failed_total if metric is not None else 0
                    lines.append(f'vertebra_worker_lane_failed_total{{lane="{_escape_prom_label(name)}"}} {failed}')

                lines.extend(
                    (
                        "# HELP vertebra_worker_lane_concurrency Configured concurrency limit per worker lane.",
                        "# TYPE vertebra_worker_lane_concurrency gauge",
                    )
                )
                for name in lane_names:
                    cfg = lane_configs.get(name)
                    concurrency = cfg.concurrency if cfg is not None else 0
                    lines.append(f'vertebra_worker_lane_concurrency{{lane="{_escape_prom_label(name)}"}} {concurrency}')

        if self._metrics_provider is not None:
            raw_backlog = self._metrics_provider()
            if inspect.isawaitable(raw_backlog):
                raw_backlog = await raw_backlog
            if raw_backlog:
                lines.extend(
                    (
                        "# HELP vertebra_worker_queue_backlog Pending queued task count per queue.",
                        "# TYPE vertebra_worker_queue_backlog gauge",
                    )
                )
                for queue_name, count in sorted(raw_backlog.items(), key=lambda item: str(item[0])):
                    lines.append(
                        f'vertebra_worker_queue_backlog{{queue="{_escape_prom_label(str(queue_name))}"}} {count}'
                    )

        return "\n".join(lines) + "\n"

    async def _handle_connection(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        try:
            raw_head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=5.0)
        except (TimeoutError, asyncio.IncompleteReadError, asyncio.LimitOverrunError, OSError):
            status = 400
            payload = encode_json_bytes({"error": "bad_request"})
            await self._write_response(writer, status, payload)
            return

        request_line = raw_head.split(b"\r\n", 1)[0].decode("latin-1", errors="replace")
        parts = request_line.split(" ", 2)
        if len(parts) < 2:
            await self._write_response(writer, 400, encode_json_bytes({"error": "bad_request"}))
            return

        method = parts[0].upper()
        raw_target = parts[1]
        path = raw_target.split("?", 1)[0]

        if method != "GET":
            await self._write_response(
                writer,
                405,
                encode_json_bytes({"error": "method_not_allowed"}),
                extra_headers=(("Allow", "GET"),),
            )
            return

        content_type = "application/json"
        if path in {"/healthz", "/readyz"}:
            status, payload = self._zpages.handle_zpage("/healthz")
        elif path in {"/statusz", "/varz"}:
            status, payload = self._zpages.handle_zpage(path)
        elif path in {"/taskz", "/debug/zpages/tasks"}:
            status, payload = 200, encode_json_bytes(await self._zpages.get_tasks_payload_async())
        elif path == "/metrics":
            status = 200
            content_type = _PROMETHEUS_CONTENT_TYPE
            payload = (await self.render_prometheus_metrics()).encode("utf-8")
        else:
            status, payload = 404, encode_json_bytes({"error": "not_found"})

        await self._write_response(writer, status, payload, content_type=content_type)

    @staticmethod
    async def _write_response(
        writer: asyncio.StreamWriter,
        status: int,
        payload: bytes,
        *,
        content_type: str = "application/json",
        extra_headers: tuple[tuple[str, str], ...] = (),
    ) -> None:
        reason = _HTTP_REASON_PHRASES.get(status, "OK")
        header_lines = [
            f"HTTP/1.1 {status} {reason}",
            f"Content-Type: {content_type}",
            f"Content-Length: {len(payload)}",
            *(f"{name}: {value}" for name, value in extra_headers),
            "Connection: close",
            "",
            "",
        ]
        try:
            writer.write("\r\n".join(header_lines).encode("ascii") + payload)
            await writer.drain()
        except OSError:
            pass
        finally:
            writer.close()
            with contextlib.suppress(OSError):
                await writer.wait_closed()


class PlatformAdapter(Protocol):
    """Entry-point protocol (vertebra.platform_adapters) for cloud or internal platform plugins."""

    name: str

    def configure_server(self, zpages: ZPagesRegistry, quota: CgroupQuota) -> None:
        """Configure platform-specific z-pages, telemetry exporters, or credentials."""
        ...


class ZPagesConfig(msgspec.Struct, frozen=True, kw_only=True):
    """Configuration for diagnostic z-pages, lame-duck readiness draining, and RPC stats."""

    service_name: str = "vertebra"
    drain_grace_seconds: float = 10.0
    vars: dict[str, Any] = msgspec.field(default_factory=dict)
    track_rpcs: bool = True
    discover_platform_adapters: bool = True
    mount_routes: bool = False
    enable_heap_capture: bool = False


class ZPagesPlugin(InitPlugin):
    """Init plugin wiring ZPagesRegistry and LameDuckController into application state, DI, and Worker."""

    __slots__ = ("_config", "_lame_duck", "_route_labels", "_state_key", "_zpages")

    def __init__(
        self,
        config: ZPagesConfig | None = None,
        *,
        zpages: ZPagesRegistry | None = None,
        lame_duck: LameDuckController | None = None,
        state_key: str = "zpages",
    ) -> None:
        """Initialize the z-pages plugin with configuration or pre-built registry and drain controller."""
        self._config = config or ZPagesConfig()
        if zpages is not None:
            self._zpages = zpages
            self._lame_duck = lame_duck if lame_duck is not None else zpages.lame_duck
        else:
            self._lame_duck = (
                lame_duck
                if lame_duck is not None
                else LameDuckController(drain_grace_seconds=self._config.drain_grace_seconds)
            )
            self._zpages = ZPagesRegistry(
                service_name=self._config.service_name,
                lame_duck=self._lame_duck,
                enable_heap_capture=self._config.enable_heap_capture,
            )
        self._state_key = state_key
        self._route_labels = RouteLabels()
        for key, value in self._config.vars.items():
            self._zpages.set_var(key, value)

    @property
    def config(self) -> ZPagesConfig:
        """Return the configured ZPagesConfig."""
        return self._config

    @property
    def registry(self) -> ZPagesRegistry:
        """Return the managed ZPagesRegistry instance."""
        return self._zpages

    @property
    def lame_duck(self) -> LameDuckController:
        """Return the managed LameDuckController instance."""
        return self._lame_duck

    def on_app_init(self, app_config: "AppConfig") -> "AppConfig":
        """Attach z-pages and lame-duck controllers to app state, DI, optional routes, and RPC hooks."""
        app_config.state[self._state_key] = self._zpages
        app_config.state["zpages"] = self._zpages
        app_config.state["lame_duck"] = self._lame_duck
        app_config.state["zpages_plugin"] = self

        if self._config.discover_platform_adapters:
            quota = CgroupQuota.detect()
            for adapter in ZPagesRegistry.discover_adapters():
                adapter.configure_server(self._zpages, quota)

        broker_plugin = app_config.state.get("db_broker_plugin")
        if broker_plugin is not None and broker_plugin.zpages is None:
            broker_plugin.register_zpages(self._zpages)

        app_config.dependencies.setdefault(
            ZPagesConfig,
            Provider.value(self._config, key=ZPagesConfig, scope="app"),
        )
        app_config.dependencies.setdefault(
            ZPagesRegistry,
            Provider.value(self._zpages, key=ZPagesRegistry, scope="app"),
        )
        app_config.dependencies.setdefault(
            self._state_key,
            Provider.value(self._zpages, key=self._state_key, scope="app"),
        )
        app_config.dependencies.setdefault(
            LameDuckController,
            Provider.value(self._lame_duck, key=LameDuckController, scope="app"),
        )
        app_config.dependencies.setdefault(
            "lame_duck",
            Provider.value(self._lame_duck, key="lame_duck", scope="app"),
        )

        if self._config.track_rpcs:
            app_config.on_app_ready.append(self._route_labels.bind)
            app_config.before_send.append(self._make_rpc_tracker())

        if self._config.mount_routes:
            self._append_zpage_routes(app_config)

        return app_config

    def _make_rpc_tracker(self) -> collections.abc.Callable[[Any, Any], None]:
        """Build an observation-only before_send hook counting requests and 5xx responses per route label in /rpcz.

        Requests that matched no indexed route share the ``"unmatched"`` key, so the number of
        /rpcz keys never exceeds the number of routes plus one.
        """
        return mark_observation_before_send(_ZPagesRpcTracker(self._zpages.record_rpc, self._route_labels.label_for))

    def _append_zpage_routes(self, app_config: "AppConfig") -> None:
        """Mount diagnostic GET routes directly on the application when mount_routes is enabled."""
        occupied = {
            getattr(item, "path", None)
            for item in app_config.route_handlers
            if getattr(item, "method", "GET") in ("GET", "ANY")
        }
        zpages = self._zpages
        headers = {"Content-Type": "application/json"}

        for zpath in ("/healthz", "/statusz", "/varz", "/rpcz", "/brokerz"):
            if zpath in occupied:
                continue

            def _make_sync_handler(target_path: str) -> collections.abc.Callable[[], tuple[int, dict[str, str], bytes]]:
                def serve_zpage() -> tuple[int, dict[str, str], bytes]:
                    status, body = zpages.handle_zpage(target_path)
                    return status, dict(headers), body

                return serve_zpage

            app_config.route_handlers.append(
                Route(method="GET", path=zpath, handler=_make_sync_handler(zpath), tags=("zpages",))
            )

        if "/taskz" not in occupied:

            async def serve_taskz() -> tuple[int, dict[str, str], bytes]:
                payload = await zpages.get_tasks_payload_async()
                return 200, dict(headers), encode_json_bytes(payload)

            app_config.route_handlers.append(Route(method="GET", path="/taskz", handler=serve_taskz, tags=("zpages",)))


class _ZPagesRpcTracker:
    """Observation-only before_send hook recording route RPC counts and 5xx errors in /rpcz."""

    __slots__ = ("__vertebra_observation_only__", "_label_for", "_record_rpc")

    def __init__(
        self,
        record_rpc: collections.abc.Callable[..., None],
        label_for: collections.abc.Callable[[Any], str | None],
    ) -> None:
        self._record_rpc = record_rpc
        self._label_for = label_for
        self.__vertebra_observation_only__ = True

    def __call__(self, response: Any, request: Any) -> None:
        """Record RPC outcome from a buffered Response."""
        self._record_rpc(self._label_for(request) or "unmatched", ok=response.status < 500)

    def on_direct_submit(self, request: Any, status_code: int) -> None:
        """Record RPC outcome from a direct-submit status code without allocating a Response."""
        self._record_rpc(self._label_for(request) or "unmatched", ok=status_code < 500)


def _escape_prom_label(value: str) -> str:
    """Escape a Prometheus label value per the 0.0.4 text exposition format."""
    return value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")
