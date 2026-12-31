"""Prepare and release the resources for a worker run."""

import asyncio
import concurrent.futures
import logging
import math
import os
from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, suppress
from typing import TYPE_CHECKING, Any

from vertebra._vertebra import (
    close_webtransport_sessions,
    get_request_notify_fd,
    has_webtransport_handler,
    init_transport,
    shutdown_wsgi_executor,
)
from vertebra.framework.app import Vertebra
from vertebra.server.dispatch.batch import (
    compile_flattened_mount_spec,
    compile_worker_middleware_pipeline,
    shutdown_worker_executor,
)
from vertebra.server.dispatch.handlers import HandlerSpec, compile_handler_table
from vertebra.server.gil_audit import GilAuditReport
from vertebra.server.lanes import QUEUE_SERVICE_STATE_KEY, WorkerRunner
from vertebra.server.loops import (
    EventLoopPool,
    configure_worker_affinity,
    resolve_loop_shards,
)
from vertebra.server.mounts.middleware import wrap_mount_runners
from vertebra.server.mounts.runners import (
    build_exception_context,
    build_mount_runners,
    collect_mount_tree,
    enter_mount_lifespans,
    lifespan_loop,
    resolve_app_middlewares,
)
from vertebra.server.mounts.spec import WorkerStartupError, resolve_configured_interface
from vertebra.server.protocols.asgi.runner import AsgiRunner
from vertebra.server.protocols.rsgi.adapter import RsgiAdapter
from vertebra.server.protocols.wsgi.adapter import WsgiAdapter
from vertebra.server.realtime.sessions import (
    ingress_realtime_prefixes,
    served_realtime_mounts,
    shared_connections,
)
from vertebra.server.realtime.webtransport import (
    activate_pending_webtransport_handler,
    has_pending_webtransport_handler,
)
from vertebra.server.worker.lifespan import enter_shared_lifespan
from vertebra.telemetry.otel import EventLoopRecorder
from vertebra.utils.module_loader import ensure_module, import_app, import_optional

if TYPE_CHECKING:
    from vertebra.framework.middleware.pipeline import MiddlewareCallable, NextHandler
    from vertebra.framework.queues.service import QueueService
    from vertebra.server.worker.runner import Worker

__all__ = (
    "loop_telemetry_enabled",
    "resolve_colocated_queue_service",
    "setup_worker_runtime",
    "shutdown_worker_runtime",
    "start_runtime_mounts",
)
logger = logging.getLogger(__name__)
_DEFAULT_LOOP_TELEMETRY_INTERVAL_SECONDS = 1.0
_DEFAULT_COLOCATED_DRAIN_TIMEOUT_SECONDS = 5.0


class WorkerRuntime:
    """Mutable per-run resources and dispatch configuration for ``Worker.run``."""

    __slots__ = (
        "all_sync_native",
        "app_middleware_pipeline",
        "app_middlewares",
        "can_use_drive_native",
        "colocated_drain_s",
        "colocated_future",
        "colocated_runner",
        "colocated_task",
        "compiled_handlers",
        "executor",
        "has_async_handlers",
        "has_colocated_workers",
        "has_sync_thread",
        "lazy_targets",
        "lifespan_stack",
        "loop_pool",
        "mount_lookup",
        "mount_runners",
        "mount_tree",
        "native_only",
        "nested_lifespan_states",
        "notify_fd",
        "resolved_mount_protocols",
        "resolved_mounts",
        "single_root_asgi",
        "single_root_rsgi",
        "single_root_wsgi",
        "use_inline_event_loop",
        "worker_idx",
    )

    def __init__(
        self,
        *,
        worker_idx: int,
        compiled_handlers: dict[int, HandlerSpec],
        resolved_mounts: list[tuple[str, Any, str]],
        resolved_mount_protocols: list[str],
        mount_tree: dict[int, list[tuple[str, Any, str]]],
        lazy_targets: dict[tuple[int, str, str], Any],
        has_async_handlers: bool,
        has_sync_thread: bool,
        has_colocated_workers: bool,
        notify_fd: int,
        use_inline_event_loop: bool,
        loop_pool: EventLoopPool,
        executor: ThreadPoolExecutor | None,
        app_middlewares: "tuple[MiddlewareCallable, ...]" = (),
        app_middleware_pipeline: "NextHandler | None" = None,
    ) -> None:
        self.worker_idx = worker_idx
        self.compiled_handlers = compiled_handlers
        self.resolved_mounts = resolved_mounts
        self.resolved_mount_protocols = resolved_mount_protocols
        self.mount_tree = mount_tree
        self.lazy_targets = lazy_targets
        self.nested_lifespan_states: dict[int, dict[str, Any]] = {}
        self.has_async_handlers = has_async_handlers
        self.has_sync_thread = has_sync_thread
        self.has_colocated_workers = has_colocated_workers
        self.notify_fd = notify_fd
        self.use_inline_event_loop = use_inline_event_loop
        self.loop_pool = loop_pool
        self.executor = executor
        self.app_middlewares = app_middlewares
        self.app_middleware_pipeline = app_middleware_pipeline
        self.lifespan_stack = ExitStack()
        self.mount_runners: list[tuple[str, Any, str]] = []
        self.mount_lookup: dict[str, tuple[Any, str]] = {}
        self.all_sync_native = False
        self.native_only = False
        self.can_use_drive_native = False
        self.single_root_asgi: AsgiRunner | None = None
        self.single_root_rsgi: RsgiAdapter | None = None
        self.single_root_wsgi: WsgiAdapter | None = None
        self.colocated_runner: WorkerRunner | None = None
        self.colocated_drain_s: float = _DEFAULT_COLOCATED_DRAIN_TIMEOUT_SECONDS
        self.colocated_future: concurrent.futures.Future[Any] | None = None
        self.colocated_task: asyncio.Task[Any] | None = None


def _resolve_colocated_drain_timeout_s() -> float:
    """Return co-located worker drain timeout in seconds from ``VERTEBRA_DRAIN_TIMEOUT_MS``."""
    raw = os.environ.get("VERTEBRA_DRAIN_TIMEOUT_MS", "").strip()
    if not raw:
        return _DEFAULT_COLOCATED_DRAIN_TIMEOUT_SECONDS
    try:
        parsed_ms = int(raw)
    except ValueError:
        return _DEFAULT_COLOCATED_DRAIN_TIMEOUT_SECONDS
    if parsed_ms < 0:
        return _DEFAULT_COLOCATED_DRAIN_TIMEOUT_SECONDS
    return parsed_ms / 1000.0


def log_ws_future_error(future: concurrent.futures.Future[Any]) -> None:
    """Log unexpected exceptions from cross-thread ASGI WebSocket operations."""
    if future.cancelled():
        return
    exc = future.exception()
    if exc is not None:
        logger.error("ASGI WebSocket operation failed", exc_info=exc)


def _has_queue_service_dependency(target: Any) -> bool:
    """Return whether ``target`` declares a ``QueueService`` or ``'queue_service'`` DI provider."""
    registry = getattr(target, "dependency_registry", None)
    context = getattr(target, "dependency_context", None)
    if registry is None or context is None:
        return False
    get_provider = getattr(registry, "get_provider", None)
    if not callable(get_provider):
        return False
    queue_service_cls = ensure_module("vertebra.framework.queues.service").QueueService
    return get_provider(queue_service_cls) is not None or get_provider("queue_service") is not None


class _StateHost:
    """Slotted state container passed to ``WorkerRunner.resolve_queue_service``."""

    __slots__ = ("state",)

    def __init__(self, state: Mapping[str, Any]) -> None:
        self.state = state


def resolve_colocated_queue_service(
    worker: "Worker",
    *,
    lifespan_states: Mapping[str, Mapping[str, Any]],
    resolved_mounts: Sequence[tuple[str, Any, str]] | None = None,
) -> "QueueService | None":
    """Resolve QueueService for co-located worker lanes from explicit arg, mounts, lifespan state, app, or VERTEBRA_APP."""
    if worker._queue_service is not None:
        return WorkerRunner.resolve_queue_service(worker._queue_service)

    for state in lifespan_states.values():
        if QUEUE_SERVICE_STATE_KEY in state:
            return WorkerRunner.resolve_queue_service(_StateHost(state))

    mounts = worker._mounts if resolved_mounts is None else resolved_mounts
    first_stateful_target: Any = None
    for _prefix, mount_app, _protocol in mounts:
        mount_state = getattr(mount_app, "state", None)
        if mount_state is not None:
            if first_stateful_target is None:
                first_stateful_target = mount_app
            has_key = (
                QUEUE_SERVICE_STATE_KEY in mount_state
                if isinstance(mount_state, Mapping)
                else hasattr(mount_state, QUEUE_SERVICE_STATE_KEY)
            )
            if has_key:
                return WorkerRunner.resolve_queue_service(mount_app)
        if _has_queue_service_dependency(mount_app):
            return WorkerRunner.resolve_queue_service(mount_app)

    if worker._app_obj is not None:
        app_state = getattr(worker._app_obj, "state", None)
        if app_state is not None or _has_queue_service_dependency(worker._app_obj):
            return WorkerRunner.resolve_queue_service(worker._app_obj)

    if first_stateful_target is not None:
        return WorkerRunner.resolve_queue_service(first_stateful_target)

    if worker._handlers:
        app_path = os.environ.get("VERTEBRA_APP", "").strip()
        if app_path:
            target_app = import_app(app_path)
            return WorkerRunner.resolve_queue_service(target_app)

    return None


def loop_telemetry_interval() -> float:
    """Return `VERTEBRA_LOOP_TELEMETRY_INTERVAL` in seconds, or `1.0` when unset or not a positive finite number."""
    raw = os.environ.get("VERTEBRA_LOOP_TELEMETRY_INTERVAL", "").strip()
    if not raw:
        return _DEFAULT_LOOP_TELEMETRY_INTERVAL_SECONDS
    try:
        interval = float(raw)
    except ValueError:
        interval = math.nan
    if not math.isfinite(interval) or interval <= 0:
        logger.warning(
            "Ignoring invalid VERTEBRA_LOOP_TELEMETRY_INTERVAL=%r; using %.1fs",
            raw,
            _DEFAULT_LOOP_TELEMETRY_INTERVAL_SECONDS,
        )
        return _DEFAULT_LOOP_TELEMETRY_INTERVAL_SECONDS
    return interval


def loop_telemetry_enabled() -> bool:
    """Return whether `VERTEBRA_LOOP_TELEMETRY` is `1` or `true` (case-insensitive)."""
    return os.environ.get("VERTEBRA_LOOP_TELEMETRY", "").strip().lower() in {"1", "true"}


def attach_loop_telemetry(worker: "Worker", loop_pool: EventLoopPool, *, loop_runs_continuously: bool) -> None:
    """Attach the loop recorder to `loop_pool` when loop telemetry is enabled.

    A recorder passed to the constructor is always used. Otherwise one is created when
    `VERTEBRA_LOOP_TELEMETRY` is enabled, with `emit_otel` following whether
    `opentelemetry.metrics` is importable. A sync-only worker drives its inline loop only on
    demand, so scheduling lag is undefined there and no sampler is attached.
    """
    recorder = worker._loop_recorder
    if recorder is None:
        if not loop_telemetry_enabled():
            return
        recorder = EventLoopRecorder(emit_otel=import_optional("opentelemetry.metrics") is not None)
        worker._loop_recorder = recorder
    if not loop_runs_continuously:
        logger.debug("Loop telemetry sampling skipped: the worker event loop does not run continuously")
        return
    loop_pool.attach_recorder(recorder, interval_seconds=worker._loop_telemetry_interval())
    worker._zpages.register_loop_recorder(worker._loop_pool_name, recorder)


def shutdown_worker_runtime(worker: "Worker", runtime: WorkerRuntime) -> None:
    """Stop co-located workers and WebSocket bridges, join executors, then shut down lifespans and the loop pool."""
    loop_pool = runtime.loop_pool
    worker._zpages.set_worker_state(worker._loop_pool_name, "stopped")
    if runtime.colocated_runner is not None:
        with suppress(Exception, asyncio.CancelledError):
            if runtime.use_inline_event_loop:
                loop_pool.primary_loop.run_until_complete(
                    asyncio.wait_for(runtime.colocated_runner.stop(), timeout=runtime.colocated_drain_s + 1.0)
                )
                if runtime.colocated_task is not None:
                    if not runtime.colocated_task.done():
                        runtime.colocated_task.cancel()
                    loop_pool.primary_loop.run_until_complete(asyncio.wait_for(runtime.colocated_task, timeout=2.0))
            else:
                loop_pool.schedule(runtime.colocated_runner.stop()).result(timeout=runtime.colocated_drain_s + 1.0)
                if runtime.colocated_future is not None:
                    try:
                        runtime.colocated_future.result(timeout=2.0)
                    except TimeoutError:
                        runtime.colocated_future.cancel()
                        raise
    if worker._ws_bridge is not None:
        with suppress(Exception, asyncio.CancelledError):
            if not loop_pool.primary_loop.is_running():
                loop_pool.primary_loop.run_until_complete(asyncio.wait_for(worker._ws_bridge.close_all(), timeout=3.0))
            else:
                asyncio.run_coroutine_threadsafe(
                    worker._ws_bridge.close_all(),
                    loop_pool.primary_loop,
                ).result(timeout=3.0)
        worker._ws_bridge = None
    close_webtransport_sessions()
    if runtime.executor is not None:
        runtime.executor.shutdown(wait=True)
    shutdown_worker_executor(wait=True)
    try:
        shutdown_wsgi_executor()
    except Exception:
        logger.exception("WSGI executor shutdown error")
    try:
        runtime.lifespan_stack.close()
    except Exception:
        logger.exception("Lifespan shutdown error")
    loop_pool.stop()


def start_runtime_mounts(worker: "Worker", runtime: WorkerRuntime) -> None:
    """Start the root app, enter mount lifespans, build mount runners, start co-located workers, and mark ready.

    Each ``Vertebra`` app's discovery documents are activated at its joined prefixes before its
    lifespan starts.
    """
    loop_pool = runtime.loop_pool
    loop = lifespan_loop(worker, runtime)
    lifespan_states: dict[str, dict[str, Any]] = {}
    root_ancestors: tuple[Vertebra, ...] = ()
    if isinstance(worker._app_obj, Vertebra):
        worker._app_obj._activate_discovery("")
        root_ancestors = (worker._app_obj,)
        try:
            runtime.lifespan_stack.enter_context(enter_shared_lifespan(worker._app_obj, loop=loop))
        except Exception as exc:
            raise WorkerStartupError("/", "lifespan") from exc
    enter_mount_lifespans(
        worker, runtime, id(worker._app_obj), lifespan_states, parent_joined="", ancestors=root_ancestors
    )

    top_level_runners = build_mount_runners(
        worker,
        runtime,
        worker._app_obj,
        parent_joined="",
        parent_middlewares=runtime.app_middlewares,
        parent_context=worker._exception_context,
        lifespan_states=lifespan_states,
    )
    mount_runners = [
        (prefix, runner, protocol)
        for (prefix, _target, _declared), (_relative, _joined, runner, protocol) in zip(
            runtime.resolved_mounts, top_level_runners, strict=True
        )
    ]
    worker._ws_bridge = worker._build_asgi_websocket_registry(mount_runners, runtime.lazy_targets)
    mount_runners = wrap_mount_runners(
        mount_runners,
        middlewares=runtime.app_middlewares,
        context=worker._exception_context,
        scheduler=loop_pool,
    )
    if runtime.has_colocated_workers:
        queues_env = os.environ.get("VERTEBRA_WORKER_QUEUES", "default")
        lane_env = os.environ.get("VERTEBRA_WORKER_LANE_CONCURRENCY", "")
        runtime.colocated_drain_s = _resolve_colocated_drain_timeout_s()
        lanes = WorkerRunner.parse_lane_concurrency(
            queues_env,
            lane_env,
            drain_timeout_s=runtime.colocated_drain_s,
        )
        resolved_qs = resolve_colocated_queue_service(
            worker,
            lifespan_states=lifespan_states,
            resolved_mounts=runtime.resolved_mounts,
        )
        colocated_runner = WorkerRunner(
            lanes,
            queue_service=resolved_qs,
            lame_duck=worker._lame_duck,
            on_drain=resolved_qs.config.on_drain if resolved_qs is not None else None,
        )
        runtime.colocated_runner = colocated_runner
        if runtime.use_inline_event_loop:
            colocated_task = loop_pool.primary_loop.create_task(colocated_runner.run())

            def _log_colocated_task_failure(task: asyncio.Task[Any]) -> None:
                if not task.cancelled() and (exc := task.exception()) is not None:
                    logger.error("Co-located WorkerRunner task failed", exc_info=exc)

            colocated_task.add_done_callback(_log_colocated_task_failure)
            runtime.colocated_task = colocated_task
        else:
            runtime.colocated_future = loop_pool.schedule(colocated_runner.run())

    runtime.mount_runners = mount_runners
    runtime.mount_lookup = {prefix: (adapter, proto) for prefix, adapter, proto in mount_runners}
    has_mounts = bool(mount_runners)
    has_app_middleware = runtime.app_middleware_pipeline is not None
    runtime.all_sync_native = (
        not has_mounts and not runtime.has_async_handlers and not runtime.has_sync_thread and not has_app_middleware
    )
    runtime.native_only = not has_mounts and not runtime.has_sync_thread
    runtime.can_use_drive_native = (
        not runtime.all_sync_native
        and not has_app_middleware
        and not worker._exception_context.has_custom_pipeline
        and not worker._exception_context.has_header_emitting_observation_before_send
        and not worker._exception_context.type_encoders
        and loop_pool.size == 1
    )

    if not runtime.compiled_handlers and len(mount_runners) == 1 and mount_runners[0][0] == "":
        root_adapter, root_proto = mount_runners[0][1], mount_runners[0][2]
        if root_proto == "asgi" and isinstance(root_adapter, AsgiRunner) and root_adapter._on_chunk is None:
            runtime.single_root_asgi = root_adapter
        elif root_proto == "rsgi" and isinstance(root_adapter, RsgiAdapter):
            runtime.single_root_rsgi = root_adapter
        elif root_proto == "wsgi" and isinstance(root_adapter, WsgiAdapter):
            runtime.single_root_wsgi = root_adapter

    worker._zpages.register_worker(
        worker._loop_pool_name,
        worker._lame_duck,
        worker_id=runtime.worker_idx,
        state="ready",
    )
    if activate_pending_webtransport_handler(loop_pool.primary_loop) and (
        not runtime.use_inline_event_loop and runtime.notify_fd >= 0 and loop_pool.size == 1
    ):
        runtime.use_inline_event_loop = True


def setup_worker_runtime(worker: "Worker") -> WorkerRuntime:
    """Validate environment, initialize transport, compile handlers, resolve mounts, and create loop pool and executor."""
    worker._shm_policy.validate_environment()
    worker._gil_report = GilAuditReport.audit(before_extensions=worker._before_extensions)

    worker_idx = int(os.environ.get("VERTEBRA_WORKER_ID", "0"))
    pin_enabled = os.environ.get("VERTEBRA_PIN_AFFINITY", "0") in {"1", "true", "TRUE"}
    configure_worker_affinity(worker_idx, enable_pinning=pin_enabled)

    transport_mode = os.environ.get("VERTEBRA_TRANSPORT_MODE", "inprocess")

    init_transport(mode=transport_mode)

    shard_count = resolve_loop_shards(explicit=worker._loop_shards, audit_report=worker._gil_report)
    compiled_handlers = compile_handler_table(worker._handlers, exception_context=worker._exception_context)
    if isinstance(worker._app_obj, Vertebra):
        _routes, _mounts, flattened = worker._app_obj.ingress_route_table()
        for flat_id, entry in flattened.items():
            compiled_handlers[flat_id] = compile_flattened_mount_spec(
                entry,
                resolve_middlewares=lambda app: resolve_app_middlewares(app, rust_offload_active=False),
                build_exception_context=lambda app: build_exception_context(app, getattr(app, "error_handler", None)),
                executor=None,
            )
    configured_iface = resolve_configured_interface()
    raw_native = os.environ.get("VERTEBRA_NATIVE", "1").strip().lower()
    native_mode = raw_native not in {"0", "false", "no", "off"}
    mount_tree: dict[int, list[tuple[str, Any, str]]] = {}
    lazy_targets: dict[tuple[int, str, str], Any] = {}
    resolved_mounts = collect_mount_tree(
        id(worker._app_obj),
        "",
        worker._mounts,
        native=native_mode,
        configured=configured_iface,
        mount_tree=mount_tree,
        lazy_targets=lazy_targets,
    )
    resolved_mount_protocols = [protocol for _prefix, _target, protocol in mount_tree[id(worker._app_obj)]]
    served_realtime = ingress_realtime_prefixes()
    realtime_mounts = served_realtime_mounts(resolved_mounts, served_realtime) if served_realtime else []
    worker._realtime = shared_connections(realtime_mounts) if realtime_mounts else None
    has_async_handlers = any(spec.is_async for spec in compiled_handlers.values())
    has_sync_thread = any(spec.sync_to_thread for spec in compiled_handlers.values())
    has_async_mounts = any(proto in {"asgi", "rsgi", "vertebra"} for proto in resolved_mount_protocols)
    app_middlewares = resolve_app_middlewares(worker._app_obj)
    has_colocated_workers = os.environ.get("VERTEBRA_WITH_WORKERS", "0").strip().lower() in {
        "1",
        "true",
        "yes",
    }
    has_websocket_routes = isinstance(worker._app_obj, Vertebra) and bool(worker._app_obj.websocket_routes)
    has_webtransport = has_pending_webtransport_handler() or has_webtransport_handler()
    needs_event_loop = (
        has_async_handlers
        or has_async_mounts
        or has_websocket_routes
        or has_webtransport
        or has_colocated_workers
        or bool(app_middlewares)
    )
    notify_fd = get_request_notify_fd()

    use_inline_event_loop = notify_fd >= 0 and shard_count == 1 and needs_event_loop
    inline_single_loop = shard_count == 1 and (use_inline_event_loop or not needs_event_loop)
    loop_pool = EventLoopPool(
        size=shard_count,
        inline_single_loop=inline_single_loop,
        gil_report=worker._gil_report,
        task_naming=worker._loop_recorder is not None or loop_telemetry_enabled(),
    )
    try:
        worker._zpages.register_loop_pool(worker._loop_pool_name, loop_pool)
        attach_loop_telemetry(
            worker,
            loop_pool,
            loop_runs_continuously=use_inline_event_loop or not inline_single_loop,
        )
        executor: ThreadPoolExecutor | None = (
            ThreadPoolExecutor(
                max_workers=max(16, worker._worker_count * 8),
                thread_name_prefix="vertebra-worker-sync",
            )
            if has_sync_thread
            else None
        )
    except BaseException:
        loop_pool.stop()
        raise
    app_middleware_pipeline: NextHandler | None = (
        compile_worker_middleware_pipeline(
            app_middlewares,
            compiled_handlers,
            worker._exception_context,
            executor,
        )
        if app_middlewares
        else None
    )
    return WorkerRuntime(
        worker_idx=worker_idx,
        compiled_handlers=compiled_handlers,
        resolved_mounts=resolved_mounts,
        resolved_mount_protocols=resolved_mount_protocols,
        mount_tree=mount_tree,
        lazy_targets=lazy_targets,
        has_async_handlers=has_async_handlers,
        has_sync_thread=has_sync_thread,
        has_colocated_workers=has_colocated_workers,
        notify_fd=notify_fd,
        use_inline_event_loop=use_inline_event_loop,
        loop_pool=loop_pool,
        executor=executor,
        app_middlewares=app_middlewares,
        app_middleware_pipeline=app_middleware_pipeline,
    )
