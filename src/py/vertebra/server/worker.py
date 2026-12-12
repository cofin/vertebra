"""Worker lifecycle, signal draining, Litestar lifespan entry, and mount orchestration."""

from __future__ import annotations

import asyncio
import concurrent.futures
import functools
import logging
import math
import os
import signal
import threading
from collections.abc import Callable, Coroutine, Generator, Iterable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager, suppress
from typing import TYPE_CHECKING, Any, cast

import msgspec

import vertebra._vertebra as _native_ext
from vertebra._vertebra import (
    Request as _NativeRequest,
)
from vertebra._vertebra import (
    RequestBatch,
    Response,
    cancel_request_sleep,
    clear_request_notification,
    drive_asgi_batch,
    drive_native_batch,
    drive_rsgi_batch,
    drive_wsgi_batch,
    get_batch,
    get_request_notify_fd,
    init_transport,
    prepare_request_sleep,
    shutdown_wsgi_executor,
    submit_batch_raw,
    submit_stream_frame,
    try_get_batch,
)
from vertebra.extensions.litestar.plugin import enter_litestar_server_lifespan
from vertebra.framework._app import Vertebra
from vertebra.framework._exceptions import NotFoundException
from vertebra.framework.middleware._builtin import build_builtin_middlewares
from vertebra.server._asgi._runner import AsgiLifespan, AsgiRunner
from vertebra.server._asgi._ws_bridge import (
    AsgiWebSocketRegistry,
    AsgiWebSocketRequest,
    AsgiWebSocketTarget,
)
from vertebra.server._discovery import find_document
from vertebra.server._dispatch import (
    _REALTIME_HANDLER_ID,
    _WEBSOCKET_HANDLER_ID,
    _ZPAGES_HANDLER_ID,
    _compile_worker_middleware_pipeline,
    _discovery_response,
    _run_worker_middleware_request,
    compile_flattened_mount_spec,
    dispatch_batch,
    partition_batch,
    shutdown_worker_executor,
)
from vertebra.server._exception_policy import ExceptionDispatchContext
from vertebra.server._gil_audit import GilAuditReport
from vertebra.server._handler_spec import HandlerSpec, compile_handler_table
from vertebra.server._loops import (
    _TASKZ_PROBE_TASK_NAME,
    EventLoopPool,
    configure_worker_affinity,
    resolve_loop_shards,
)
from vertebra.server._mount_pipeline import wrap_mount_runners
from vertebra.server._mounts import (
    WorkerStartupError,
    _AsgiMountRunner,
    _instantiate_mount_runners,
    _normalize_mount_prefix,
    _resolve_configured_interface,
    resolve_mount_target,
)
from vertebra.server._offload import is_rust_offload_active
from vertebra.server._protocol import InterfaceMode, detect_interface
from vertebra.server._realtime import (
    RealtimeConnections,
    RealtimeRequest,
    ingress_realtime_prefixes,
    served_realtime_mounts,
    shared_connections,
)
from vertebra.server._responses import (
    _JSON_CONTENT_TYPE_COMPACT,
    _RAW_BUFFER_TYPES,
    _apply_content_type,
    _AsyncErrorStub,
    _await_async_item,
    _direct_submit_status,
    _has_custom_not_found,
    _is_potential_special_return,
    _notify_direct_submit,
    _runs_before_send,
    _schedule_coros,
    _submit_coerced,
    _submit_exception,
    _submit_with_before_send,
    submit_response,
    submit_response_raw,
)
from vertebra.server._rsgi._adapter import RsgiAdapter
from vertebra.server._rsgi._websocket import RsgiWebSocketApp
from vertebra.server._vertebra_mount import MountedAppRunner
from vertebra.server._websocket_routes import WebSocketRouter
from vertebra.server._wsgi._adapter import WsgiAdapter
from vertebra.server.lanes import QUEUE_SERVICE_STATE_KEY, WorkerRunner
from vertebra.server.platform import (
    CgroupQuota,
    LameDuckController,
    SHMAllocationPolicy,
    ZPagesRegistry,
)
from vertebra.telemetry.otel import EventLoopRecorder
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import ensure_module, import_app, import_optional
from vertebra.utils.serializers import encode_json_bytes

if TYPE_CHECKING:
    from vertebra.framework.middleware._types import MiddlewareCallable, NextHandler
    from vertebra.framework.queues.service import QueueService
    from vertebra.server._discovery import DiscoveryDocument
    from vertebra.server._responses import ResponseContentType

__all__ = (
    "Worker",
    "WorkerStartupError",
    "run_worker",
)

logger = logging.getLogger(__name__)
_INLINE_DRAIN_BUDGET = 16
_LOOP_POOL_ZPAGES_NAME = "worker"
_DEFAULT_LOOP_TELEMETRY_INTERVAL_SECONDS = 1.0
_DEFAULT_COLOCATED_DRAIN_TIMEOUT_SECONDS = 5.0
_DISCOVERY_HANDLER_ID: int = int(cast("Any", _native_ext).DISCOVERY_HANDLER_ID)
_normalize_request_path: Callable[[str], str] = cast("Any", _native_ext).normalize_request_path
_DISCOVERY_METHODS: frozenset[str] = frozenset({"GET", "HEAD", "OPTIONS"})
_RESERVED_HANDLER_IDS = frozenset(
    {_ZPAGES_HANDLER_ID, _REALTIME_HANDLER_ID, _WEBSOCKET_HANDLER_ID, _DISCOVERY_HANDLER_ID}
)
_REALTIME_TASK_NAME = "vertebra.realtime.operation"
_WEBSOCKET_TASK_NAME = "vertebra.websocket.operation"


class Worker:
    """Single-responsibility worker orchestrating SHM validation, loop pools, and batch dispatch."""

    __slots__ = (
        "_app_obj",
        "_batch_timeout_ms",
        "_before_extensions",
        "_cgroup_quota",
        "_discovery_documents",
        "_exception_context",
        "_gil_report",
        "_handlers",
        "_has_custom_not_found",
        "_lame_duck",
        "_loop_pool_name",
        "_loop_recorder",
        "_max_batches",
        "_mounts",
        "_queue_service",
        "_realtime",
        "_shm_policy",
        "_stop_event",
        "_worker_count",
        "_ws_bridge",
        "_zpage_tasks",
        "_zpages",
    )

    def __init__(
        self,
        handlers: Mapping[int, Callable[..., Any]] | Any,
        *,
        mounts: Sequence[tuple[str, Any, str]] | None = None,
        batch_timeout_ms: int = 100,
        error_handler: Callable[..., Any] | None = None,
        worker_count: int = 1,
        before_extensions: frozenset[str] | None = None,
        shm_policy: SHMAllocationPolicy | None = None,
        lame_duck: LameDuckController | None = None,
        zpages: ZPagesRegistry | None = None,
        stop_event: Any = None,
        max_batches: int | None = None,
        queue_service: QueueService | None = None,
        app_obj: Any = None,
        loop_recorder: EventLoopRecorder | None = None,
        loop_pool_name: str = _LOOP_POOL_ZPAGES_NAME,
    ) -> None:
        self._app_obj: Any = app_obj
        if hasattr(handlers, "_handlers") and not isinstance(handlers, Mapping):
            app_obj = handlers
            self._app_obj = app_obj
            ensure_fn = getattr(app_obj, "ensure_dev_welcome_route", None)
            if callable(ensure_fn):
                ensure_fn()
            self._handlers: Mapping[int, Callable[..., Any]] = getattr(app_obj, "_handlers", {})
            if mounts is None:
                raw_mounts = getattr(app_obj, "mounts", None)
                if isinstance(raw_mounts, Sequence):
                    mounts = list(raw_mounts)
            if error_handler is None:
                error_handler = getattr(app_obj, "error_handler", None)
        else:
            self._handlers = handlers

        self._mounts: list[tuple[str, Any, str]] = list(mounts) if mounts else []
        self._batch_timeout_ms = batch_timeout_ms
        self._exception_context: ExceptionDispatchContext = _build_exception_context(app_obj, error_handler)
        self._has_custom_not_found: bool = _has_custom_not_found(self._exception_context)
        self._discovery_documents: Mapping[str, DiscoveryDocument] = (
            app_obj._discovery_documents if isinstance(app_obj, Vertebra) else {}
        )
        self._worker_count = worker_count
        self._before_extensions = before_extensions
        app_state = getattr(app_obj, "state", None) if app_obj is not None else None
        state_lame_duck = (
            app_state.get("lame_duck") if isinstance(app_state, Mapping) else getattr(app_state, "lame_duck", None)
        )
        state_zpages = app_state.get("zpages") if isinstance(app_state, Mapping) else getattr(app_state, "zpages", None)
        resolved_lame_duck = (
            lame_duck
            if lame_duck is not None
            else (
                state_lame_duck
                if isinstance(state_lame_duck, LameDuckController)
                else (state_zpages.lame_duck if isinstance(state_zpages, ZPagesRegistry) else LameDuckController())
            )
        )
        resolved_zpages = (
            zpages
            if zpages is not None
            else (
                state_zpages
                if isinstance(state_zpages, ZPagesRegistry)
                else ZPagesRegistry(lame_duck=resolved_lame_duck)
            )
        )
        self._shm_policy = shm_policy if shm_policy is not None else SHMAllocationPolicy()
        self._lame_duck = resolved_lame_duck
        self._zpages = resolved_zpages
        self._stop_event = stop_event
        self._max_batches = max_batches
        self._queue_service = queue_service
        self._loop_recorder = loop_recorder
        self._loop_pool_name = loop_pool_name or _LOOP_POOL_ZPAGES_NAME
        self._zpage_tasks: set[asyncio.Task[Any]] = set()
        self._realtime: RealtimeConnections | None = None
        self._ws_bridge: AsgiWebSocketRegistry | None = None
        self._cgroup_quota: CgroupQuota | None = None
        self._gil_report: GilAuditReport | None = None
        self._zpages.register_worker(self._loop_pool_name, self._lame_duck, state="starting")

    @property
    def lame_duck(self) -> LameDuckController:
        """Return the worker's lame-duck drain controller."""
        return self._lame_duck

    @property
    def shm_policy(self) -> SHMAllocationPolicy:
        """Return the worker's shared-memory allocation policy."""
        return self._shm_policy

    @property
    def zpages(self) -> ZPagesRegistry:
        """Return the worker's zPages diagnostics registry."""
        return self._zpages

    @property
    def loop_recorder(self) -> EventLoopRecorder | None:
        """Return the event loop telemetry recorder, or `None` when loop telemetry is disabled.

        The recorder is the one passed as `loop_recorder`, or one created by `run` when
        `VERTEBRA_LOOP_TELEMETRY` is `1` or `true`.
        """
        return self._loop_recorder

    @property
    def cgroup_quota(self) -> CgroupQuota | None:
        """Return the detected cgroup v2 CPU quota."""
        return self._cgroup_quota

    @property
    def gil_report(self) -> GilAuditReport | None:
        """Return the free-threaded GIL audit report collected at startup."""
        return self._gil_report

    def handle_sigterm(self, signum: int = signal.SIGTERM, frame: Any = None) -> None:
        """Enter lame-duck draining mode and validate SHM policy on SIGTERM/SIGINT."""
        del signum, frame
        self._shm_policy.validate_environment()
        self._lame_duck.enter_lame_duck()
        self._zpages.set_worker_state(self._loop_pool_name, "draining")
        if self._stop_event is not None and hasattr(self._stop_event, "set"):
            self._stop_event.set()

    def run(self) -> None:
        """Validate the environment, initialize transport and loops, and run the batch loop.

        The worker's `EventLoopPool` is registered with `zpages` as `worker`, so `/taskz` lists its
        tasks per shard. When `VERTEBRA_LOOP_TELEMETRY` is `1` or `true`, or a `loop_recorder` was
        passed, every continuously running shard samples scheduling lag and active task counts
        into the recorder every `VERTEBRA_LOOP_TELEMETRY_INTERVAL` seconds (default `1.0`).
        """
        runtime = self._setup_runtime()
        try:
            self._start_runtime_mounts(runtime)
            if runtime.use_inline_event_loop:
                self._run_inline_event_loop(
                    notify_fd=runtime.notify_fd,
                    timeout_sec=max(0.001, self._batch_timeout_ms / 1000.0),
                    compiled_handlers=runtime.compiled_handlers,
                    mount_runners=runtime.mount_runners,
                    mount_lookup=runtime.mount_lookup,
                    all_sync_native=runtime.all_sync_native,
                    native_only=runtime.native_only,
                    can_use_drive_native=runtime.can_use_drive_native,
                    single_root_asgi=runtime.single_root_asgi,
                    single_root_rsgi=runtime.single_root_rsgi,
                    single_root_wsgi=runtime.single_root_wsgi,
                    loop_pool=runtime.loop_pool,
                    executor=runtime.executor,
                    contexts_premerged=True,
                    app_middlewares=runtime.app_middlewares,
                    app_middleware_pipeline=runtime.app_middleware_pipeline,
                )
            else:
                self._run_batch_loop(runtime)
        finally:
            self._shutdown_runtime(runtime)

    def _setup_runtime(self) -> _WorkerRuntime:
        """Validate environment, initialize transport, compile handlers, resolve mounts, and create loop pool and executor."""
        self._shm_policy.validate_environment()
        self._cgroup_quota = CgroupQuota.detect()
        self._gil_report = GilAuditReport.audit(before_extensions=self._before_extensions)

        worker_idx = int(os.environ.get("VERTEBRA_WORKER_ID", "0"))
        pin_enabled = os.environ.get("VERTEBRA_PIN_AFFINITY", "0") in {"1", "true", "TRUE"}
        configure_worker_affinity(worker_idx, enable_pinning=pin_enabled)

        transport_mode = os.environ.get("VERTEBRA_TRANSPORT_MODE", "inprocess")

        init_transport(mode=transport_mode)

        shard_count = resolve_loop_shards(audit_report=self._gil_report)
        compiled_handlers = compile_handler_table(self._handlers, exception_context=self._exception_context)
        if isinstance(self._app_obj, Vertebra):
            _routes, _mounts, flattened = self._app_obj.ingress_route_table()
            for flat_id, entry in flattened.items():
                compiled_handlers[flat_id] = compile_flattened_mount_spec(
                    entry,
                    resolve_middlewares=lambda app: _resolve_app_middlewares(app, rust_offload_active=False),
                    build_exception_context=lambda app: _build_exception_context(
                        app, getattr(app, "error_handler", None)
                    ),
                    executor=None,
                )
        configured_iface = _resolve_configured_interface()
        raw_native = os.environ.get("VERTEBRA_NATIVE", "1").strip().lower()
        native_mode = raw_native not in {"0", "false", "no", "off"}
        mount_tree: dict[int, list[tuple[str, Any, str]]] = {}
        lazy_targets: dict[tuple[int, str, str], Any] = {}
        resolved_mounts = _collect_mount_tree(
            id(self._app_obj),
            "",
            self._mounts,
            native=native_mode,
            configured=configured_iface,
            mount_tree=mount_tree,
            lazy_targets=lazy_targets,
        )
        resolved_mount_protocols = [protocol for _prefix, _target, protocol in mount_tree[id(self._app_obj)]]
        served_realtime = ingress_realtime_prefixes()
        realtime_mounts = served_realtime_mounts(resolved_mounts, served_realtime) if served_realtime else []
        self._realtime = shared_connections(realtime_mounts) if realtime_mounts else None
        has_async_handlers = any(spec.is_async for spec in compiled_handlers.values())
        has_sync_thread = any(spec.sync_to_thread for spec in compiled_handlers.values())
        has_async_mounts = any(proto in {"asgi", "rsgi", "vertebra"} for proto in resolved_mount_protocols)
        app_middlewares = _resolve_app_middlewares(self._app_obj)
        has_colocated_workers = os.environ.get("VERTEBRA_WITH_WORKERS", "0").strip().lower() in {
            "1",
            "true",
            "yes",
        }
        has_websocket_routes = isinstance(self._app_obj, Vertebra) and bool(self._app_obj.websocket_routes)
        needs_event_loop = (
            has_async_handlers
            or has_async_mounts
            or has_websocket_routes
            or has_colocated_workers
            or bool(app_middlewares)
        )
        notify_fd = get_request_notify_fd()

        use_inline_event_loop = notify_fd >= 0 and shard_count == 1 and needs_event_loop
        inline_single_loop = shard_count == 1 and (use_inline_event_loop or not needs_event_loop)
        loop_pool = EventLoopPool(
            size=shard_count,
            inline_single_loop=inline_single_loop,
            gil_report=self._gil_report,
        )
        try:
            self._zpages.register_loop_pool(self._loop_pool_name, loop_pool)
            self._attach_loop_telemetry(
                loop_pool,
                loop_runs_continuously=use_inline_event_loop or not inline_single_loop,
            )
            executor: ThreadPoolExecutor | None = (
                ThreadPoolExecutor(
                    max_workers=max(16, self._worker_count * 8),
                    thread_name_prefix="vertebra-worker-sync",
                )
                if has_sync_thread
                else None
            )
        except BaseException:
            loop_pool.stop()
            raise
        app_middleware_pipeline: NextHandler | None = (
            _compile_worker_middleware_pipeline(
                app_middlewares,
                compiled_handlers,
                self._exception_context,
                executor,
            )
            if app_middlewares
            else None
        )
        return _WorkerRuntime(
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

    def _lifespan_loop(self, runtime: _WorkerRuntime) -> asyncio.AbstractEventLoop | None:
        """Return this worker's primary loop for single-worker runs, or ``None`` for a shared lifespan loop."""
        if self._worker_count > 1:
            return None
        return runtime.loop_pool.primary_loop

    def _start_runtime_mounts(self, runtime: _WorkerRuntime) -> None:
        """Start the root app, enter mount lifespans, build mount runners, start co-located workers, and mark ready.

        Each ``Vertebra`` app's discovery documents are activated at its joined prefixes before its
        lifespan starts.
        """
        loop_pool = runtime.loop_pool
        lifespan_loop = self._lifespan_loop(runtime)
        lifespan_states: dict[str, dict[str, Any]] = {}
        root_ancestors: tuple[Vertebra, ...] = ()
        if isinstance(self._app_obj, Vertebra):
            self._app_obj._activate_discovery("", preloaded=os.environ.get("VERTEBRA_TRANSPORT_MODE") == "shm")
            root_ancestors = (self._app_obj,)
            try:
                runtime.lifespan_stack.enter_context(_enter_shared_lifespan(self._app_obj, loop=lifespan_loop))
            except Exception as exc:
                raise WorkerStartupError("/", "lifespan") from exc
        self._enter_mount_lifespans(
            runtime, id(self._app_obj), lifespan_states, parent_joined="", ancestors=root_ancestors
        )

        top_level_runners = self._build_mount_runners(
            runtime,
            self._app_obj,
            parent_joined="",
            parent_middlewares=runtime.app_middlewares,
            parent_context=self._exception_context,
            lifespan_states=lifespan_states,
        )
        mount_runners = [
            (prefix, runner, protocol)
            for (prefix, _target, _declared), (_relative, _joined, runner, protocol) in zip(
                runtime.resolved_mounts, top_level_runners, strict=True
            )
        ]
        self._ws_bridge = self._build_asgi_websocket_registry(mount_runners, runtime.lazy_targets)
        mount_runners = wrap_mount_runners(
            mount_runners,
            middlewares=runtime.app_middlewares,
            context=self._exception_context,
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
            resolved_qs = self._resolve_colocated_queue_service(
                lifespan_states=lifespan_states,
                resolved_mounts=runtime.resolved_mounts,
            )
            colocated_runner = WorkerRunner(
                lanes,
                queue_service=resolved_qs,
                lame_duck=self._lame_duck,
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
            and not self._exception_context.has_custom_pipeline
            and not self._exception_context.type_encoders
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

        self._zpages.register_worker(
            self._loop_pool_name,
            self._lame_duck,
            worker_id=runtime.worker_idx,
            state="ready",
        )

    def _enter_mount_lifespans(
        self,
        runtime: _WorkerRuntime,
        parent_key: int,
        lifespan_states: dict[str, dict[str, Any]] | None,
        *,
        parent_joined: str,
        ancestors: tuple[Vertebra, ...],
    ) -> None:
        """Enter the lifespans of one app's ``Vertebra`` and ASGI children, each before its own children.

        A ``Vertebra`` child's discovery documents are activated at its joined prefix before its
        lifespan starts. Joined prefixes come from the walk path, so an app mounted at several
        paths is activated at each.

        Args:
            runtime: Worker runtime holding the mount tree, loop pool, and lifespan exit stack.
            parent_key: ``id()`` of the app whose children are entered.
            lifespan_states: Receives top-level states keyed by declared prefix, or ``None`` below
                the top level, where ASGI states go to ``runtime.nested_lifespan_states`` keyed by
                ``id(target)``.
            parent_joined: Joined prefix where the parent is served, ``""`` for the root.
            ancestors: ``Vertebra`` apps enclosing the children, outermost first.

        Raises:
            WorkerStartupError: A child lifespan failed; ``prefix`` is its joined prefix.
        """
        lifespan_loop = self._lifespan_loop(runtime)
        for prefix, target, protocol in runtime.mount_tree[parent_key]:
            if protocol not in {"vertebra", "asgi"}:
                continue
            joined_prefix = f"{parent_joined}{_normalize_mount_prefix(prefix)}"
            if protocol == "vertebra":
                target._activate_discovery(joined_prefix, ancestors=ancestors)
            try:
                state = runtime.lifespan_stack.enter_context(_enter_shared_lifespan(target, loop=lifespan_loop))
            except Exception as exc:
                raise WorkerStartupError(joined_prefix, "lifespan") from exc
            if lifespan_states is not None:
                lifespan_states[prefix] = state
            elif protocol == "asgi":
                runtime.nested_lifespan_states[id(target)] = state
            if protocol == "vertebra":
                self._enter_mount_lifespans(
                    runtime, id(target), None, parent_joined=joined_prefix, ancestors=(*ancestors, target)
                )

    def _build_mount_runners(
        self,
        runtime: _WorkerRuntime,
        parent: Any,
        *,
        parent_joined: str,
        parent_middlewares: tuple[MiddlewareCallable, ...],
        parent_context: ExceptionDispatchContext,
        lifespan_states: Mapping[str, dict[str, Any]] | None,
    ) -> list[tuple[str, str, Any, str]]:
        """Build a runner for each of one app's mounts, with a ``MountedAppRunner`` per ``Vertebra`` mount.

        Joined prefixes come from the walk path, so an app mounted at several paths gets a
        separate runner tree for each.

        Args:
            runtime: Worker runtime holding the mount tree, nested lifespan states, loop pool, and executor.
            parent: App whose mounts are built.
            parent_joined: Joined prefix where ``parent`` is served, ``""`` for the root.
            parent_middlewares: Python middleware of ``parent``, outer to inner. Below the top level
                this is empty, because a mounted app's own runner already runs its middleware.
            parent_context: Exception dispatch context of ``parent``.
            lifespan_states: Top-level states keyed by declared prefix, or ``None`` below the top level,
                where ASGI states come from ``runtime.nested_lifespan_states``.

        Returns:
            ``(relative_prefix, joined_prefix, runner, protocol)`` for each mount in declared order.
            Nested ASGI runners are plain ``AsgiRunner`` instances.

        Raises:
            WorkerStartupError: An RSGI child's ``__rsgi_init__`` failed.
        """
        runners: list[tuple[str, str, Any, str]] = []
        for prefix, target, protocol in runtime.mount_tree[id(parent)]:
            relative = _normalize_mount_prefix(prefix)
            joined = f"{parent_joined}{relative}"
            if protocol == "vertebra":
                context = _build_exception_context(target, parent_context.error_handler)
                children = self._build_mount_runners(
                    runtime,
                    target,
                    parent_joined=joined,
                    parent_middlewares=(),
                    parent_context=context,
                    lifespan_states=None,
                )
                runner: Any = MountedAppRunner(
                    target,
                    prefix=relative,
                    joined_prefix=joined,
                    context=context,
                    middlewares=_resolve_app_middlewares(target, rust_offload_active=False),
                    children=children,
                    parent_middlewares=parent_middlewares,
                    parent_context=parent_context,
                    executor=runtime.executor,
                )
                runners.append((relative, joined, runner, protocol))
                continue
            if lifespan_states is not None:
                runner_prefix = prefix
                state = lifespan_states.get(prefix)
            else:
                runner_prefix = joined
                state = runtime.nested_lifespan_states.get(id(target))
            [(_, runner, resolved)] = _instantiate_mount_runners(
                [(runner_prefix, target, protocol)],
                runtime.loop_pool,
                lifespan_states={runner_prefix: state} if state is not None else None,
            )
            if lifespan_states is None and isinstance(runner, _AsgiMountRunner):
                runner = runner.runner
            runners.append((relative, joined, runner, resolved))
        return runners

    def _run_batch_loop(self, runtime: _WorkerRuntime) -> None:
        """Poll native request batches until shutdown and dispatch each non-empty batch."""
        compiled_handlers = runtime.compiled_handlers
        mount_runners = runtime.mount_runners
        mount_lookup = runtime.mount_lookup
        all_sync_native = runtime.all_sync_native
        native_only = runtime.native_only
        can_use_drive_native = runtime.can_use_drive_native
        single_root_asgi = runtime.single_root_asgi
        single_root_rsgi = runtime.single_root_rsgi
        single_root_wsgi = runtime.single_root_wsgi
        loop_pool = runtime.loop_pool
        executor = runtime.executor
        app_middlewares = runtime.app_middlewares
        app_middleware_pipeline = runtime.app_middleware_pipeline
        batches_processed = 0
        while not self._should_stop(batches_processed):
            batch = get_batch(self._batch_timeout_ms)
            if batch is None or len(batch) == 0:
                continue

            self._process_batch(
                batch,
                compiled_handlers=compiled_handlers,
                mount_runners=mount_runners,
                mount_lookup=mount_lookup,
                all_sync_native=all_sync_native,
                native_only=native_only,
                can_use_drive_native=can_use_drive_native,
                single_root_asgi=single_root_asgi,
                single_root_rsgi=single_root_rsgi,
                single_root_wsgi=single_root_wsgi,
                loop_pool=loop_pool,
                executor=executor,
                contexts_premerged=True,
                app_middlewares=app_middlewares,
                app_middleware_pipeline=app_middleware_pipeline,
            )
            batch = None
            batches_processed += 1

    def _shutdown_runtime(self, runtime: _WorkerRuntime) -> None:
        """Stop co-located workers and WebSocket bridges, join executors, then shut down lifespans and the loop pool."""
        loop_pool = runtime.loop_pool
        self._zpages.set_worker_state(self._loop_pool_name, "stopped")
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
        if self._ws_bridge is not None:
            with suppress(Exception, asyncio.CancelledError):
                if not loop_pool.primary_loop.is_running():
                    loop_pool.primary_loop.run_until_complete(
                        asyncio.wait_for(self._ws_bridge.close_all(), timeout=3.0)
                    )
                else:
                    asyncio.run_coroutine_threadsafe(
                        self._ws_bridge.close_all(),
                        loop_pool.primary_loop,
                    ).result(timeout=3.0)
            self._ws_bridge = None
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

    def _attach_loop_telemetry(self, loop_pool: EventLoopPool, *, loop_runs_continuously: bool) -> None:
        """Attach the loop recorder to `loop_pool` when loop telemetry is enabled.

        A recorder passed to the constructor is always used. Otherwise one is created when
        `VERTEBRA_LOOP_TELEMETRY` is enabled, with `emit_otel` following whether
        `opentelemetry.metrics` is importable. A sync-only worker drives its inline loop only on
        demand, so scheduling lag is undefined there and no sampler is attached.
        """
        recorder = self._loop_recorder
        if recorder is None:
            if not self._loop_telemetry_enabled():
                return
            recorder = EventLoopRecorder(emit_otel=import_optional("opentelemetry.metrics") is not None)
            self._loop_recorder = recorder
        if not loop_runs_continuously:
            logger.debug("Loop telemetry sampling skipped: the worker event loop does not run continuously")
            return
        loop_pool.attach_recorder(recorder, interval_seconds=self._loop_telemetry_interval())
        self._zpages.register_loop_recorder(self._loop_pool_name, recorder)

    @staticmethod
    def _loop_telemetry_enabled() -> bool:
        """Return whether `VERTEBRA_LOOP_TELEMETRY` is `1` or `true` (case-insensitive)."""
        return os.environ.get("VERTEBRA_LOOP_TELEMETRY", "").strip().lower() in {"1", "true"}

    @staticmethod
    def _loop_telemetry_interval() -> float:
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

    def _resolve_colocated_queue_service(
        self,
        *,
        lifespan_states: Mapping[str, Mapping[str, Any]],
        resolved_mounts: Sequence[tuple[str, Any, str]] | None = None,
    ) -> QueueService | None:
        """Resolve QueueService for co-located worker lanes from explicit arg, mounts, lifespan state, app, or VERTEBRA_APP."""
        if self._queue_service is not None:
            return WorkerRunner.resolve_queue_service(self._queue_service)

        for state in lifespan_states.values():
            if QUEUE_SERVICE_STATE_KEY in state:
                return WorkerRunner.resolve_queue_service(type("_StateHost", (), {"state": state})())

        mounts = self._mounts if resolved_mounts is None else resolved_mounts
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
            if self._has_queue_service_dependency(mount_app):
                return WorkerRunner.resolve_queue_service(mount_app)

        if self._app_obj is not None:
            app_state = getattr(self._app_obj, "state", None)
            if app_state is not None or self._has_queue_service_dependency(self._app_obj):
                return WorkerRunner.resolve_queue_service(self._app_obj)

        if first_stateful_target is not None:
            return WorkerRunner.resolve_queue_service(first_stateful_target)

        if self._handlers:
            app_path = os.environ.get("VERTEBRA_APP", "").strip()
            if app_path:
                target_app = import_app(app_path)
                return WorkerRunner.resolve_queue_service(target_app)

        return None

    @staticmethod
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

    def _should_stop(self, batches_processed: int) -> bool:
        if self._stop_event is not None and self._stop_event.is_set():
            return True
        if self._lame_duck.is_draining and self._lame_duck.in_flight == 0:
            return True
        return self._max_batches is not None and batches_processed >= self._max_batches

    def _run_inline_event_loop(
        self,
        *,
        notify_fd: int,
        timeout_sec: float,
        compiled_handlers: dict[int, HandlerSpec],
        mount_runners: list[tuple[str, Any, str]],
        mount_lookup: dict[str, tuple[Any, str]],
        all_sync_native: bool,
        native_only: bool = False,
        can_use_drive_native: bool | None = None,
        single_root_asgi: AsgiRunner | None,
        single_root_rsgi: RsgiAdapter | None,
        single_root_wsgi: WsgiAdapter | None = None,
        loop_pool: EventLoopPool,
        executor: ThreadPoolExecutor | None,
        contexts_premerged: bool = False,
        app_middlewares: tuple[MiddlewareCallable, ...] = (),
        app_middleware_pipeline: NextHandler | None = None,
    ) -> None:
        loop = loop_pool.primary_loop
        asyncio.set_event_loop(loop)
        batches_processed = 0
        watchdog_sec = max(0.01, min(0.1, timeout_sec))
        drain_handle: asyncio.Handle | None = None

        def _schedule_drain() -> None:
            nonlocal drain_handle
            if drain_handle is None or drain_handle.cancelled():
                drain_handle = loop.call_soon(_run_scheduled_drain)

        def _run_scheduled_drain() -> None:
            nonlocal drain_handle
            drain_handle = None
            _drain_batches()

        def _on_notify_readable() -> None:
            nonlocal drain_handle
            cancel_request_sleep()
            clear_request_notification()
            if drain_handle is not None:
                drain_handle.cancel()
                drain_handle = None
            _drain_batches()

        def _drain_batches() -> None:
            nonlocal batches_processed
            drained = 0
            while drained < _INLINE_DRAIN_BUDGET:
                if self._should_stop(batches_processed):
                    cancel_request_sleep()
                    loop.stop()
                    return
                batch = try_get_batch()
                if batch is None or len(batch) == 0:
                    if drained > 0:
                        _schedule_drain()
                        return
                    if not prepare_request_sleep():
                        cancel_request_sleep()
                        _schedule_drain()
                    elif self._should_stop(batches_processed):
                        cancel_request_sleep()
                        loop.stop()
                    return
                self._process_batch(
                    batch,
                    compiled_handlers=compiled_handlers,
                    mount_runners=mount_runners,
                    mount_lookup=mount_lookup,
                    all_sync_native=all_sync_native,
                    native_only=native_only,
                    can_use_drive_native=can_use_drive_native,
                    single_root_asgi=single_root_asgi,
                    single_root_rsgi=single_root_rsgi,
                    single_root_wsgi=single_root_wsgi,
                    loop_pool=loop_pool,
                    executor=executor,
                    contexts_premerged=contexts_premerged,
                    app_middlewares=app_middlewares,
                    app_middleware_pipeline=app_middleware_pipeline,
                )
                batches_processed += 1
                drained += 1
            _schedule_drain()

        def _watchdog() -> None:
            nonlocal batches_processed
            if self._should_stop(batches_processed):
                cancel_request_sleep()
                loop.stop()
                return
            batch = try_get_batch()
            if batch is not None and len(batch) > 0:
                cancel_request_sleep()
                self._process_batch(
                    batch,
                    compiled_handlers=compiled_handlers,
                    mount_runners=mount_runners,
                    mount_lookup=mount_lookup,
                    all_sync_native=all_sync_native,
                    native_only=native_only,
                    can_use_drive_native=can_use_drive_native,
                    single_root_asgi=single_root_asgi,
                    single_root_rsgi=single_root_rsgi,
                    single_root_wsgi=single_root_wsgi,
                    loop_pool=loop_pool,
                    executor=executor,
                    contexts_premerged=contexts_premerged,
                    app_middlewares=app_middlewares,
                    app_middleware_pipeline=app_middleware_pipeline,
                )
                batches_processed += 1
                _schedule_drain()
            loop.call_later(watchdog_sec, _watchdog)

        loop.add_reader(notify_fd, _on_notify_readable)
        _schedule_drain()
        loop.call_later(watchdog_sec, _watchdog)
        try:
            loop.run_forever()
        finally:
            if drain_handle is not None:
                drain_handle.cancel()
            cancel_request_sleep()
            with suppress(Exception):
                loop.remove_reader(notify_fd)
            asyncio.set_event_loop(None)

    def _process_batch(
        self,
        batch: Any,
        *,
        compiled_handlers: dict[int, HandlerSpec],
        mount_runners: list[tuple[str, Any, str]],
        mount_lookup: dict[str, tuple[Any, str]],
        all_sync_native: bool,
        native_only: bool = False,
        can_use_drive_native: bool | None = None,
        loop_pool: EventLoopPool,
        executor: ThreadPoolExecutor | None = None,
        single_root_asgi: AsgiRunner | None = None,
        single_root_rsgi: RsgiAdapter | None = None,
        single_root_wsgi: WsgiAdapter | None = None,
        contexts_premerged: bool = False,
        app_middlewares: tuple[MiddlewareCallable, ...] = (),
        app_middleware_pipeline: NextHandler | None = None,
    ) -> None:
        batch_len = len(batch)
        self._lame_duck.acquire_request(batch_len)
        try:
            if self._app_obj is not None and isinstance(batch, RequestBatch):
                batch._bind_app(self._app_obj)
            if all_sync_native or native_only:
                self._process_native_batch(
                    batch,
                    compiled_handlers,
                    all_sync_native,
                    can_use_drive_native,
                    loop_pool,
                    contexts_premerged,
                    app_middleware_pipeline=app_middleware_pipeline,
                )
                return

            if batch_len == 1 and batch[0].handler_id in _RESERVED_HANDLER_IDS:
                self._handle_reserved_request(batch[0], loop_pool)
                return

            has_reserved = batch_len > 1 and any(req.handler_id in _RESERVED_HANDLER_IDS for req in batch)
            if (
                (single_root_asgi is not None or single_root_rsgi is not None or single_root_wsgi is not None)
                and isinstance(batch, RequestBatch)
                and not has_reserved
            ):
                if single_root_asgi is not None:
                    drive_asgi_batch(
                        single_root_asgi.dispatch_app,
                        batch,
                        loop_obj=loop_pool.primary_loop,
                        root_path="",
                        lifespan_state=single_root_asgi.lifespan_state or None,
                    )
                elif single_root_rsgi is not None:
                    drive_rsgi_batch(
                        single_root_rsgi._target,
                        batch,
                        loop_obj=loop_pool.primary_loop,
                        root_path="",
                        scheme=single_root_rsgi._scheme,
                        server=single_root_rsgi._server,
                        client=single_root_rsgi._client,
                    )
                elif single_root_wsgi is not None:
                    drive_wsgi_batch(single_root_wsgi.app, batch, root_path="")
                return

            if has_reserved:
                remaining: list[Any] = []
                for req in batch:
                    if req.handler_id in _RESERVED_HANDLER_IDS:
                        self._handle_reserved_request(req, loop_pool)
                    else:
                        remaining.append(req)
                if not remaining:
                    return
                batch = remaining

            partitioned = partition_batch(
                batch, compiled_handlers, mount_runners, discovery_documents=self._discovery_documents
            )
            dispatch_batch(
                partitioned,
                mount_runners,
                loop_pool,
                mount_lookup=mount_lookup,
                submit=submit_response,
                submit_raw=submit_response_raw,
                executor=executor,
                exception_context=self._exception_context,
                contexts_premerged=contexts_premerged,
                app_middleware=app_middlewares or None,
                app_middleware_pipeline=app_middleware_pipeline,
            )
        finally:
            self._lame_duck.release_request(batch_len)

    def _process_native_batch(
        self,
        batch: Any,
        compiled_handlers: dict[int, HandlerSpec],
        all_sync_native: bool,
        can_use_drive_native: bool | None,
        loop_pool: EventLoopPool,
        contexts_premerged: bool,
        *,
        app_middleware_pipeline: NextHandler | None = None,
    ) -> None:
        """Dispatch a native-only batch with inline sync-native handling and batched async scheduling."""
        if app_middleware_pipeline is not None:
            mw_coros: list[Coroutine[Any, Any, None]] = []
            for req in batch:
                if req.handler_id in _RESERVED_HANDLER_IDS:
                    self._handle_reserved_request(req, loop_pool)
                    continue
                mw_coros.append(
                    _run_worker_middleware_request(
                        app_middleware_pipeline,
                        req,
                        self._exception_context,
                        submit_response,
                    )
                )
            if mw_coros:
                _schedule_coros(loop_pool, mw_coros)
            return
        raw_items: list[tuple[int, int, Any] | tuple[int, int, Any, bytes]] = []
        append_raw = raw_items.append
        get_spec = compiled_handlers.get
        base_ctx = self._exception_context
        drive_native_enabled = (
            can_use_drive_native
            if can_use_drive_native is not None
            else (
                not all_sync_native
                and not base_ctx.has_custom_pipeline
                and not base_ctx.type_encoders
                and loop_pool.size == 1
            )
        )
        async_native_items: (
            list[tuple[int, Any, int, Any] | tuple[int, Any, int, Any, bytes | None, ResponseContentType]] | None
        ) = None
        async_coros: list[Coroutine[Any, Any, None]] | None = None
        for req in batch:
            hid = req.handler_id
            if hid in _RESERVED_HANDLER_IDS:
                self._handle_reserved_request(req, loop_pool)
                continue
            req_id = req.request_id
            spec = get_spec(hid)
            if spec is None:
                if self._has_custom_not_found:
                    if raw_items:
                        submit_batch_raw(raw_items)
                        raw_items.clear()
                    _submit_exception(NotFoundException(), req, base_ctx, submit_response, loop_pool)
                else:
                    append_raw((req_id, 404, b"not found"))
                continue
            route_ctx = spec.exception_context
            effective_ctx = (
                base_ctx
                if route_ctx is None
                else (route_ctx if contexts_premerged else base_ctx.merge_route(route_ctx))
            )
            if not all_sync_native and spec.is_async:
                try:
                    coro = spec.invoker(req)
                except Exception as exc:
                    logger.debug("Worker async handler invocation raised exception", exc_info=True)
                    if raw_items:
                        submit_batch_raw(raw_items)
                        raw_items.clear()
                    _submit_exception(exc, req, effective_ctx, submit_response, loop_pool)
                    continue
                has_custom_pipeline = effective_ctx.has_custom_pipeline
                if drive_native_enabled and not has_custom_pipeline and not effective_ctx.type_encoders:
                    if async_native_items is None:
                        async_native_items = []
                    ct = spec.content_type
                    raw_header = ct.raw_header
                    if raw_header is not None or ct.encode is not None:
                        async_native_items.append((req_id, coro, spec.status_code, req, raw_header, ct))
                    else:
                        async_native_items.append((req_id, coro, spec.status_code, req))
                else:
                    if async_coros is None:
                        async_coros = []
                    if has_custom_pipeline:
                        async_coros.append(
                            _await_async_item(
                                coro,
                                req_id,
                                req,
                                submit_response,
                                submit_response_raw,
                                status_code=spec.status_code,
                                exception_context=effective_ctx,
                                content_type=spec.content_type,
                            )
                        )
                    elif spec.error_method is not None and spec.error_path is not None:
                        async_coros.append(
                            _await_async_item(
                                coro,
                                req_id,
                                None,
                                submit_response,
                                submit_response_raw,
                                status_code=spec.status_code,
                                exception_context=effective_ctx,
                                err_method=spec.error_method,
                                err_path=spec.error_path,
                                content_type=spec.content_type,
                            )
                        )
                    else:
                        async_coros.append(
                            _await_async_item(
                                coro,
                                req_id,
                                _AsyncErrorStub(req_id, req.method, req.path),
                                submit_response,
                                submit_response_raw,
                                status_code=spec.status_code,
                                exception_context=effective_ctx,
                                content_type=spec.content_type,
                            )
                        )
                continue
            try:
                raw = spec.invoker(req)
                status = spec.status_code
                content_type = spec.content_type
                if effective_ctx.before_send and _runs_before_send(raw):
                    _submit_with_before_send(
                        _apply_content_type(raw, req_id, status, content_type, effective_ctx.type_encoders),
                        req,
                        req_id,
                        status,
                        effective_ctx,
                        submit_response,
                        loop_pool,
                    )
                elif isinstance(raw, _RAW_BUFFER_TYPES):
                    raw_header = content_type.raw_header
                    append_raw((req_id, status, raw) if raw_header is None else (req_id, status, raw, raw_header))
                elif isinstance(raw, str):
                    raw_header = content_type.raw_header
                    body = raw.encode("utf-8")
                    append_raw((req_id, status, body) if raw_header is None else (req_id, status, body, raw_header))
                elif isinstance(raw, Response):
                    if raw.request_id == 0:
                        raw.request_id = req_id
                    submit_response(raw)
                elif _is_potential_special_return(raw):
                    if raw_items:
                        submit_batch_raw(raw_items)
                        raw_items.clear()
                    direct_complete = (
                        functools.partial(
                            _notify_direct_submit,
                            effective_ctx,
                            req,
                            _direct_submit_status(raw, status),
                        )
                        if effective_ctx.before_send
                        else None
                    )
                    _submit_coerced(
                        raw,
                        req_id,
                        submit_response,
                        submit_response_raw,
                        status_code=status,
                        scheduler=loop_pool,
                        on_complete=direct_complete,
                    )
                else:
                    encode = content_type.encode
                    body = encode_json_bytes(raw) if encode is None else encode(raw, effective_ctx.type_encoders)
                    append_raw((req_id, status, body, content_type.encoded_header))
            except Exception as exc:
                logger.debug("Worker sync handler raised exception", exc_info=True)
                if raw_items:
                    submit_batch_raw(raw_items)
                    raw_items.clear()
                _submit_exception(exc, req, effective_ctx, submit_response, loop_pool)
        if raw_items:
            submit_batch_raw(raw_items)
        if async_native_items:
            drive_native_batch(cast("Any", async_native_items), loop_obj=loop_pool.primary_loop)
        if async_coros:
            _schedule_coros(loop_pool, async_coros)

    def _handle_reserved_request(self, req: _NativeRequest, loop_pool: EventLoopPool) -> None:
        """Route a reserved-handler request to discovery, WebSocket, realtime, or z-page handlers."""
        handler_id = req.handler_id
        if handler_id == _DISCOVERY_HANDLER_ID:
            self._handle_discovery_request(req, loop_pool)
        elif handler_id == _WEBSOCKET_HANDLER_ID:
            self._handle_websocket_request(req, loop_pool)
        elif handler_id == _REALTIME_HANDLER_ID:
            self._handle_realtime_request(req, loop_pool)
        else:
            self._handle_zpage_request(req, loop_pool)

    def _handle_discovery_request(self, req: _NativeRequest, loop_pool: EventLoopPool) -> None:
        """Serve a worker-fallback discovery request routed via ``DISCOVERY_HANDLER_ID``."""
        norm_path = _normalize_request_path(req.path)
        document = find_document(self._discovery_documents, norm_path) if req.method in _DISCOVERY_METHODS else None
        if document is not None and (req.method != "OPTIONS" or document.preflight_headers):
            response = _discovery_response(document, req)
            if self._exception_context.before_send:
                _submit_with_before_send(
                    response,
                    req,
                    req.request_id,
                    response.status,
                    self._exception_context,
                    submit_response,
                    loop_pool,
                )
            else:
                submit_response(response)
            return
        if self._has_custom_not_found:
            _submit_exception(NotFoundException(), req, self._exception_context, submit_response, loop_pool)
            return
        submit_response(Response(404, b"not found", None, req.request_id))

    def _build_asgi_websocket_registry(
        self,
        mount_runners: Sequence[tuple[str, Any, str]],
        lazy_targets: Mapping[tuple[int, str, str], Any],
    ) -> AsgiWebSocketRegistry:
        """Construct the worker's WebSocket bridge registry over the whole mount tree.

        A ``Vertebra`` application's native WebSocket routes, including those of mounted and
        lazily mounted apps, are matched ahead of every mount. ASGI and RSGI mounts at any
        depth serve under their joined prefixes, and an empty joined prefix makes the root
        target. WSGI prefixes and the rest of each mounted ``Vertebra`` prefix are rejected.

        Args:
            mount_runners: Top-level ``(prefix, runner, protocol)`` entries.
            lazy_targets: ``(id(parent), declared_prefix, target_spec)`` to each resolved lazy target.

        Raises:
            WorkerStartupError: Native WebSocket routes conflict or fail to compile, or a child
                of a mounted ``Vertebra`` app serves WebSockets at the root beside another root
                target; the phase is ``"websocket"``. Two top-level root targets do not raise:
                the last one serves, as it does for HTTP.
        """
        websocket_router: WebSocketRouter | None = None
        if isinstance(self._app_obj, Vertebra):

            def _resolve_lazy(parent: Vertebra, prefix: str, spec: str) -> Any:
                return lazy_targets.get((id(parent), prefix, spec))

            try:
                websocket_router = WebSocketRouter.from_app(self._app_obj, resolve_lazy=_resolve_lazy) or None
            except ImproperConfigurationError as exc:
                raise WorkerStartupError("/", "websocket") from exc
        targets: list[_WebSocketMountTarget] = []
        blocked_prefixes: list[str] = []
        _collect_websocket_targets(mount_runners, targets, blocked_prefixes)
        root_entries = [entry for entry in targets if entry.prefix == ""]
        if len(root_entries) > 1 and any(entry.parent_prefix is not None for entry in root_entries):
            labels = [entry.label for entry in root_entries]
            msg = f"{len(labels)} mounts serve WebSockets at /: {', '.join(labels[:-1])} and {labels[-1]}"
            raise WorkerStartupError("/", "websocket") from ImproperConfigurationError(msg)
        root_target = root_entries[-1].target if root_entries else None
        mounted_targets = [(entry.prefix, entry.target) for entry in targets if entry.prefix != ""]

        def _submit_rejection(
            request_id: int,
            status: int,
            headers: list[tuple[bytes, bytes]],
            body: bytes,
        ) -> None:
            if not headers:
                submit_response_raw(request_id, status, body)
                return
            decoded_headers = [(k.decode("latin-1"), v.decode("latin-1")) for k, v in headers]
            submit_response(Response(status, body, decoded_headers, request_id))

        return AsgiWebSocketRegistry(
            root_target=root_target,
            mounted_targets=mounted_targets,
            blocked_prefixes=blocked_prefixes,
            submit_raw=submit_response_raw,
            submit_rejection=_submit_rejection,
            submit_stream=submit_stream_frame,
            websocket_router=websocket_router,
        )

    def _handle_websocket_request(self, req: _NativeRequest, loop_pool: EventLoopPool) -> None:
        """Schedule a WebSocket bridge operation on the worker's primary event loop."""
        req_id = req.request_id
        bridge = self._ws_bridge
        if bridge is None:
            submit_response_raw(req_id, 404, b"Not Found")
            return
        client_val = req.client
        client: tuple[str, int] | None = (str(client_val[0]), int(client_val[1])) if client_val is not None else None
        ws_req = AsgiWebSocketRequest(
            request_id=req_id,
            path=req.path or "/",
            raw_path=req.raw_path,
            raw_query=req.raw_query,
            headers=req.headers.asgi_items(),
            http_version=req.http_version or "1.1",
            tls=bool(req.flags & (1 << 11)),
            client=client,
            body=bytes(req.body or b""),
        )
        coro = bridge.handle(ws_req)
        running_loop = ZPagesRegistry._running_loop_or_none()
        if running_loop is not None:
            task = running_loop.create_task(coro, name=_WEBSOCKET_TASK_NAME)
            self._zpage_tasks.add(task)
            task.add_done_callback(self._zpage_tasks.discard)
            return
        fut = asyncio.run_coroutine_threadsafe(coro, loop_pool.primary_loop)
        fut.add_done_callback(_log_ws_future_error)

    def _handle_realtime_request(self, req: _NativeRequest, loop_pool: EventLoopPool) -> None:
        """Schedule a realtime operation from the ingress and reply with its status and records."""
        req_id = req.request_id
        realtime = self._realtime
        if realtime is None:
            submit_response_raw(req_id, 404, b"")
            return
        operation = RealtimeRequest(path=req.path, body=bytes(req.body or b""), headers=req.headers)
        coro = self._submit_realtime_async(realtime, operation, req_id)
        running_loop = ZPagesRegistry._running_loop_or_none()
        if running_loop is not None:
            task = running_loop.create_task(coro, name=_REALTIME_TASK_NAME)
            self._zpage_tasks.add(task)
            task.add_done_callback(self._zpage_tasks.discard)
            return
        loop_pool.spawn(coro, name=_REALTIME_TASK_NAME)

    async def _submit_realtime_async(
        self, realtime: RealtimeConnections, operation: RealtimeRequest, request_id: int
    ) -> None:
        """Answer one realtime operation and submit the reply."""
        status, body = await realtime.handle(operation)
        submit_response_raw(request_id, status, body)

    def _handle_zpage_request(self, req: _NativeRequest, loop_pool: EventLoopPool) -> None:
        """Render a diagnostic z-page request without blocking background or remote event loops."""
        req_id = req.request_id
        path = req.path.split("?", 1)[0]
        try:
            if path in ("/taskz", "/debug/zpages/tasks"):
                running_loop = ZPagesRegistry._running_loop_or_none()
                if running_loop is not None:
                    if self._zpages.has_remote_loops(running_loop):
                        task = running_loop.create_task(
                            self._submit_taskz_async(req_id),
                            name=_TASKZ_PROBE_TASK_NAME,
                        )
                        self._zpage_tasks.add(task)
                        task.add_done_callback(self._zpage_tasks.discard)
                        return
                    payload = self._zpages.get_tasks_payload()
                    submit_response_raw(req_id, 200, encode_json_bytes(payload), _JSON_CONTENT_TYPE_COMPACT)
                    return
                if not loop_pool._inline_single:
                    loop_pool.spawn(self._submit_taskz_async(req_id), name=_TASKZ_PROBE_TASK_NAME)
                    return
                payload = self._zpages.get_tasks_payload()
                submit_response_raw(req_id, 200, encode_json_bytes(payload), _JSON_CONTENT_TYPE_COMPACT)
                return
            status, body = self._zpages.handle_zpage(path)
            submit_response_raw(req_id, status, body, _JSON_CONTENT_TYPE_COMPACT)
        except Exception:
            logger.exception("Failed to render z-page for path %r", path)
            submit_response_raw(
                req_id,
                500,
                encode_json_bytes({"error": "zpages_internal_error"}),
                _JSON_CONTENT_TYPE_COMPACT,
            )

    async def _submit_taskz_async(self, request_id: int) -> None:
        """Collect /taskz asynchronously across shards and submit the JSON response."""
        try:
            payload = await self._zpages.get_tasks_payload_async()
            submit_response_raw(request_id, 200, encode_json_bytes(payload), _JSON_CONTENT_TYPE_COMPACT)
        except Exception:
            logger.exception("Failed to collect async /taskz payload for request %d", request_id)
            submit_response_raw(
                request_id,
                500,
                encode_json_bytes({"error": "zpages_internal_error"}),
                _JSON_CONTENT_TYPE_COMPACT,
            )


def run_worker(
    handlers: Mapping[int, Callable[..., Any]] | Any,
    *,
    mounts: Sequence[tuple[str, Any, str]] | None = None,
    batch_timeout_ms: int = 100,
    error_handler: Callable[..., Any] | None = None,
    worker_count: int = 1,
    before_extensions: frozenset[str] | None = None,
    shm_policy: SHMAllocationPolicy | None = None,
    lame_duck: LameDuckController | None = None,
    zpages: ZPagesRegistry | None = None,
    stop_event: Any = None,
    max_batches: int | None = None,
    queue_service: QueueService | None = None,
    app_obj: Any = None,
    loop_recorder: EventLoopRecorder | None = None,
    loop_pool_name: str = _LOOP_POOL_ZPAGES_NAME,
) -> None:
    """Entry point that constructs and runs a ``Worker``.

    Loop telemetry follows `Worker.run`: `VERTEBRA_LOOP_TELEMETRY=1` (or `true`) or an explicit
    `loop_recorder` attaches an `EventLoopRecorder` to the worker's loop pool, and the pool is
    registered with `zpages` for `/taskz`.
    """
    worker = Worker(
        handlers,
        mounts=mounts,
        batch_timeout_ms=batch_timeout_ms,
        error_handler=error_handler,
        worker_count=worker_count,
        before_extensions=before_extensions,
        shm_policy=shm_policy,
        lame_duck=lame_duck,
        zpages=zpages,
        stop_event=stop_event,
        max_batches=max_batches,
        queue_service=queue_service,
        app_obj=app_obj,
        loop_recorder=loop_recorder,
        loop_pool_name=loop_pool_name,
    )
    worker.run()


class _SharedLifespanLoop:
    """Process-wide refcounted background event loop shared by multi-worker lifespans."""

    __slots__ = ("_lock", "_pool", "_refcount")

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._pool: EventLoopPool | None = None
        self._refcount = 0

    def acquire(self) -> asyncio.AbstractEventLoop:
        """Increment the reference count and return the live shared lifespan event loop."""
        with self._lock:
            if self._pool is None:
                self._pool = EventLoopPool(size=1, inline_single_loop=False)
            self._refcount += 1
            return self._pool.primary_loop

    def release(self) -> None:
        """Decrement the reference count and stop the loop pool once the last user exits."""
        pool_to_stop: EventLoopPool | None = None
        with self._lock:
            self._refcount -= 1
            if self._refcount <= 0:
                self._refcount = 0
                pool_to_stop = self._pool
                self._pool = None
        if pool_to_stop is not None:
            pool_to_stop.stop()


class _SharedLifespanEntry:
    """Reference-counted holder ensuring a shared app enters its lifespan once across threads."""

    __slots__ = ("lock", "refcount", "stack", "startup_error", "state")

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.refcount = 0
        self.stack: ExitStack | None = None
        self.startup_error: BaseException | None = None
        self.state: dict[str, Any] = {}


_SHARED_LIFESPAN_LOOP = _SharedLifespanLoop()
_SHARED_LIFESPANS_LOCK = threading.Lock()
_SHARED_LIFESPANS: dict[int, _SharedLifespanEntry] = {}


@contextmanager
def _enter_vertebra_lifespan(
    app: Vertebra,
    *,
    loop: asyncio.AbstractEventLoop,
    owned_loop: bool = False,
) -> Generator[dict[str, Any]]:
    """Run ``app.startup()`` on ``loop`` and ``app.shutdown()`` on exit.

    When ``owned_loop`` is ``False``, ``loop`` belongs to the entering thread's worker pool, so a
    different exiting thread runs ``app.shutdown()`` on a fresh loop instead of racing with the
    starter thread stopping its own loop.
    """
    owner_thread = threading.get_ident()
    _run_on_loop(app.startup(), loop)
    try:
        yield {}
    finally:
        if not owned_loop and threading.get_ident() != owner_thread:
            asyncio.run(app.shutdown())
        else:
            _run_on_loop(app.shutdown(), loop)


def _run_on_loop(coro: Coroutine[Any, Any, None], loop: asyncio.AbstractEventLoop) -> None:
    """Run ``coro`` to completion on ``loop`` from outside it, or on a new loop once ``loop`` is closed."""
    if loop.is_closed():
        asyncio.run(coro)
    elif loop.is_running():
        asyncio.run_coroutine_threadsafe(coro, loop).result()
    else:
        loop.run_until_complete(coro)


@contextmanager
def _enter_shared_lifespan(app_obj: Any, *, loop: asyncio.AbstractEventLoop | None) -> Generator[dict[str, Any]]:
    """Enter an app's lifespan once per shared ``app_obj`` identity.

    ``Vertebra`` apps run ``startup()`` and ``shutdown()``; other apps enter their Litestar,
    FastAPI, and ASGI lifespans. When ``loop`` is ``None``, a process-wide refcounted background
    loop owns the lifespan so individual worker pools can stop in any order without racing.
    """
    app_key = id(app_obj)
    with _SHARED_LIFESPANS_LOCK:
        entry = _SHARED_LIFESPANS.get(app_key)
        if entry is None:
            entry = _SharedLifespanEntry()
            _SHARED_LIFESPANS[app_key] = entry
        entry.refcount += 1

    acquired = False
    try:
        with entry.lock:
            if entry.startup_error is not None:
                raise entry.startup_error
            if entry.stack is None:
                stack = ExitStack()
                try:
                    if loop is None:
                        owned_loop = True
                        active_loop = _SHARED_LIFESPAN_LOOP.acquire()
                        stack.callback(_SHARED_LIFESPAN_LOOP.release)
                    else:
                        owned_loop = False
                        active_loop = loop
                    if isinstance(app_obj, Vertebra):
                        state = stack.enter_context(
                            _enter_vertebra_lifespan(app_obj, loop=active_loop, owned_loop=owned_loop)
                        )
                    else:
                        state = _enter_asgi_lifespans(stack, app_obj, loop=active_loop)
                except BaseException as exc:
                    entry.startup_error = exc
                    stack.close()
                    raise
                entry.stack = stack
                entry.state = state
            shared_state = entry.state
            acquired = True
        yield shared_state
    finally:
        stack_to_close: ExitStack | None = None
        with _SHARED_LIFESPANS_LOCK:
            entry.refcount -= 1
            if entry.refcount <= 0:
                _SHARED_LIFESPANS.pop(app_key, None)
                if acquired:
                    stack_to_close = entry.stack
                    entry.stack = None
        if stack_to_close is not None:
            with entry.lock:
                stack_to_close.close()


def _enter_asgi_lifespans(stack: ExitStack, app_obj: Any, *, loop: asyncio.AbstractEventLoop) -> dict[str, Any]:
    """Enter Litestar, FastAPI, and ASGI lifespans for ``app_obj`` on ``stack`` and return the ASGI state."""
    stack.enter_context(enter_litestar_server_lifespan(app_obj))
    fastapi_plugin_mod = import_optional("vertebra.extensions.fastapi.plugin")
    enter_fastapi: Any = getattr(fastapi_plugin_mod, "enter_fastapi_server_lifespan", None)
    if callable(enter_fastapi):
        fastapi_cm: Any = enter_fastapi(app_obj)
        stack.enter_context(fastapi_cm)
    return stack.enter_context(AsgiLifespan(app_obj, loop=loop))


class _WorkerRuntime:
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
        app_middlewares: tuple[MiddlewareCallable, ...] = (),
        app_middleware_pipeline: NextHandler | None = None,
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


def _resolve_mounts(
    mounts: Sequence[tuple[str, Any, str]],
    *,
    native: bool,
    parent_prefix: str = "",
) -> list[tuple[str, Any, str]]:
    """Import lazy ``module:attr`` mount targets and run the integration hook on each import.

    Args:
        mounts: ``(prefix, target, protocol)`` entries as declared on their parent app.
        native: Whether native dispatch is enabled, forwarded to ``ensure_vertebra_integration``.
        parent_prefix: Joined prefix of the parent app, prepended to prefixes in errors.

    Returns:
        The entries in order with every target resolved and declared protocols kept.

    Raises:
        WorkerStartupError: A lazy target failed to import; ``prefix`` is its joined prefix.
    """
    resolved: list[tuple[str, Any, str]] = []
    for prefix, target, protocol in mounts:
        try:
            resolved_target = resolve_mount_target(target, prefix=prefix)
        except Exception as exc:
            raise WorkerStartupError(f"{parent_prefix}{prefix}", "import") from exc
        if isinstance(target, str):
            integrations = ensure_module("vertebra.cli.plugin_registry")
            integrations.ensure_vertebra_integration(resolved_target, native=native)
        resolved.append((prefix, resolved_target, protocol))
    return resolved


def _collect_mount_tree(
    parent_key: int,
    parent_prefix: str,
    mounts: Sequence[tuple[str, Any, str]],
    *,
    native: bool,
    configured: InterfaceMode,
    mount_tree: dict[int, list[tuple[str, Any, str]]],
    lazy_targets: dict[tuple[int, str, str], Any],
) -> list[tuple[str, Any, str]]:
    """Resolve one app's mounts and record them and every ``Vertebra`` descendant in ``mount_tree``.

    Each app is walked once, the first place it appears, so lazy targets resolve once.

    Args:
        parent_key: ``id()`` of the app that declares ``mounts``.
        parent_prefix: Joined prefix where that app is served, ``""`` for the root.
        mounts: The app's declared ``(prefix, target, protocol)`` entries.
        native: Whether native dispatch is enabled.
        configured: Configured gateway interface used to detect ``"auto"`` protocols.
        mount_tree: Receives ``id(app)`` to ``(relative_prefix, target, protocol)`` children, with
            ``Vertebra`` targets marked ``"vertebra"``.
        lazy_targets: Receives ``(id(app), declared_prefix, target_spec)`` to each resolved lazy target.

    Returns:
        The app's mounts with targets resolved and declared protocols kept.
    """
    resolved = _resolve_mounts(mounts, native=native, parent_prefix=parent_prefix)
    children: list[tuple[str, Any, str]] = []
    mount_tree[parent_key] = children
    for (prefix, raw_target, _declared), (_prefix, target, protocol) in zip(mounts, resolved, strict=True):
        if isinstance(raw_target, str):
            lazy_targets[(parent_key, prefix, raw_target)] = target
        if isinstance(target, Vertebra):
            children.append((prefix, target, "vertebra"))
            if id(target) not in mount_tree:
                _collect_mount_tree(
                    id(target),
                    f"{parent_prefix}{_normalize_mount_prefix(prefix)}",
                    target.mounts,
                    native=native,
                    configured=configured,
                    mount_tree=mount_tree,
                    lazy_targets=lazy_targets,
                )
            continue
        resolved_protocol = detect_interface(target, configured=configured) if protocol == "auto" else protocol
        children.append((prefix, target, resolved_protocol))
    return resolved


class _WebSocketMountTarget(msgspec.Struct, frozen=True):
    """One ASGI or RSGI mount that serves WebSockets under its joined prefix.

    Attributes:
        prefix: Joined mount prefix; empty for the root.
        target: Bridge target serving the mount.
        label: Description of the mounted application for startup errors.
        parent_prefix: Joined prefix of the mounted ``Vertebra`` app the mount belongs to, or
            ``None`` for a top-level mount.
    """

    prefix: str
    target: AsgiWebSocketTarget
    label: str
    parent_prefix: str | None = None


def _describe_mounted_app(app: Any, parent_prefix: str | None) -> str:
    """Return ``module:qualname`` for ``app``, noting the mounted ``Vertebra`` app that owns it."""
    name = getattr(app, "__qualname__", None) or type(app).__qualname__
    module = getattr(app, "__module__", None) or type(app).__module__
    label = f"{module}:{name}"
    if parent_prefix is None:
        return label
    return f"{label} (in the Vertebra app mounted at {parent_prefix or '/'})"


def _collect_websocket_targets(
    entries: Iterable[tuple[str, Any, str]],
    targets: list[_WebSocketMountTarget],
    blocked_prefixes: list[str],
    parent_prefix: str | None = None,
) -> None:
    """Record WebSocket targets and blocked prefixes for mounts and their mounted descendants.

    Args:
        entries: ``(joined_prefix, runner, protocol)`` for each mount of one app.
        targets: Receives one entry for each ASGI and RSGI mount.
        blocked_prefixes: Receives the joined prefix of each WSGI mount and each non-empty
            ``Vertebra`` mount prefix.
        parent_prefix: Joined prefix of the mounted ``Vertebra`` app owning ``entries``, or
            ``None`` for the top-level mounts.
    """
    for prefix, runner, protocol in entries:
        if protocol == "wsgi":
            blocked_prefixes.append(prefix)
        elif protocol == "vertebra":
            if prefix:
                blocked_prefixes.append(prefix)
            _collect_websocket_targets(
                ((joined, child, child_protocol) for _relative, joined, child, child_protocol in runner.children),
                targets,
                blocked_prefixes,
                prefix,
            )
        elif protocol == "rsgi" and isinstance(runner, RsgiAdapter):
            targets.append(
                _WebSocketMountTarget(
                    prefix=prefix,
                    target=AsgiWebSocketTarget(app=RsgiWebSocketApp(runner._target), root_path=prefix),
                    label=_describe_mounted_app(runner._app, parent_prefix),
                    parent_prefix=parent_prefix,
                )
            )
        elif protocol == "asgi":
            asgi_runner = runner._runner if isinstance(runner, _AsgiMountRunner) else runner
            if isinstance(asgi_runner, AsgiRunner):
                targets.append(
                    _WebSocketMountTarget(
                        prefix=prefix,
                        target=AsgiWebSocketTarget(
                            app=asgi_runner.dispatch_app,
                            root_path=prefix,
                            lifespan_state=asgi_runner.lifespan_state,
                        ),
                        label=_describe_mounted_app(asgi_runner._app, parent_prefix),
                        parent_prefix=parent_prefix,
                    )
                )


def _build_exception_context(app_obj: Any, error_handler: Callable[..., Any] | None) -> ExceptionDispatchContext:
    """Build the worker exception context from a Vertebra app, or an error_handler-only context for other targets.

    Foreign framework apps (Litestar, FastAPI, Flask) expose same-named ``exception_handlers``, ``after_exception``,
    ``before_send``, and ``debug`` attributes with incompatible call signatures, so only ``Vertebra`` instances
    contribute handlers and hooks.
    """
    if not isinstance(app_obj, Vertebra):
        return ExceptionDispatchContext(error_handler=error_handler)
    return ExceptionDispatchContext(
        exception_handlers=app_obj.exception_handlers,
        after_exception=tuple(app_obj.after_exception),
        before_send=tuple(app_obj.before_send),
        debug=bool(app_obj.debug),
        error_handler=error_handler,
        type_encoders=app_obj.type_encoders or None,
    )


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


def _log_ws_future_error(future: concurrent.futures.Future[Any]) -> None:
    """Log unexpected exceptions from cross-thread ASGI WebSocket operations."""
    if future.cancelled():
        return
    exc = future.exception()
    if exc is not None:
        logger.error("ASGI WebSocket operation failed", exc_info=exc)


def _resolve_app_middlewares(
    app_obj: Any,
    *,
    rust_offload_active: bool | None = None,
) -> tuple[MiddlewareCallable, ...]:
    """Assemble the built-in fallbacks and user middleware a Vertebra app runs in Python.

    Rust offloads built-ins only for the root app, so a mounted app resolves with
    ``rust_offload_active=False`` and runs every fallback itself.

    Args:
        app_obj: Application whose middleware is resolved; anything but a ``Vertebra`` app has none.
        rust_offload_active: Whether Rust serves this app's built-ins. ``None`` reads the process flag.

    Returns:
        Built-in fallbacks followed by the app's middleware, outer to inner. Under offload, entries
        whose class sets ``rust_offloaded = True`` are left out.
    """
    if not isinstance(app_obj, Vertebra):
        return ()
    offload_active = is_rust_offload_active() if rust_offload_active is None else rust_offload_active
    builtin = build_builtin_middlewares(
        proxy_headers_config=app_obj.proxy_headers_config,
        allowed_hosts_config=app_obj.allowed_hosts_config,
        cors_config=app_obj.cors_config,
        compression_config=app_obj.compression_config,
        request_logging_config=app_obj.request_logging_config,
        rust_offload_active=offload_active,
    )
    app_middleware = app_obj.middleware
    if offload_active:
        app_middleware = tuple(mw for mw in app_middleware if not getattr(type(mw), "rust_offloaded", False))
    if not builtin and not app_middleware:
        return ()
    return (*builtin, *app_middleware)
