"""Run worker dispatch loops and handle reserved requests."""

import asyncio
import functools
import logging
import signal
from collections.abc import Callable, Coroutine, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from typing import TYPE_CHECKING, Any

from vertebra._vertebra import DISCOVERY_HANDLER_ID as _DISCOVERY_HANDLER_ID
from vertebra._vertebra import Request as _NativeRequest
from vertebra._vertebra import (
    RequestBatch,
    Response,
    _handle_webtransport_request,
    cancel_request_sleep,
    clear_request_notification,
    drive_asgi_batch,
    drive_native_batch,
    drive_rsgi_batch,
    drive_wsgi_batch,
    get_batch,
    prepare_request_sleep,
    submit_batch_raw,
    submit_stream_frame,
    try_get_batch,
)
from vertebra._vertebra import normalize_request_path as _normalize_request_path
from vertebra.framework.app import Vertebra
from vertebra.framework.exceptions import NotFoundException
from vertebra.server.discovery import find_document
from vertebra.server.dispatch.batch import (
    _REALTIME_HANDLER_ID,
    _WEBSOCKET_HANDLER_ID,
    _WEBTRANSPORT_HANDLER_ID,
    _ZPAGES_HANDLER_ID,
    _discovery_response,
    _run_worker_middleware_request,
    dispatch_batch,
    partition_batch,
)
from vertebra.server.dispatch.exceptions import ExceptionDispatchContext
from vertebra.server.dispatch.handlers import HandlerSpec
from vertebra.server.dispatch.websocket import WebSocketRouter
from vertebra.server.gil_audit import GilAuditReport
from vertebra.server.loops import (
    _TASKZ_PROBE_TASK_NAME,
    EventLoopPool,
)
from vertebra.server.mounts.runners import _build_exception_context, _collect_websocket_targets, _WebSocketMountTarget
from vertebra.server.mounts.spec import WorkerStartupError
from vertebra.server.platform import (
    LameDuckController,
    SHMAllocationPolicy,
    ZPagesRegistry,
)
from vertebra.server.protocols.asgi.runner import AsgiRunner
from vertebra.server.protocols.asgi.ws_bridge import (
    AsgiWebSocketRegistry,
    AsgiWebSocketRequest,
)
from vertebra.server.protocols.rsgi.adapter import RsgiAdapter
from vertebra.server.protocols.wsgi.adapter import WsgiAdapter
from vertebra.server.realtime.sessions import (
    RealtimeConnections,
    RealtimeRequest,
)
from vertebra.server.responses import (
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
from vertebra.server.worker import runtime as worker_runtime
from vertebra.server.worker.runtime import (
    _log_ws_future_error,
    _WorkerRuntime,
    resolve_colocated_queue_service,
    setup_worker_runtime,
    shutdown_worker_runtime,
    start_runtime_mounts,
)
from vertebra.telemetry.otel import EventLoopRecorder
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import encode_json_bytes

if TYPE_CHECKING:
    from vertebra.framework.middleware.pipeline import MiddlewareCallable, NextHandler
    from vertebra.framework.queues.service import QueueService
    from vertebra.server.discovery import DiscoveryDocument
    from vertebra.server.responses import ResponseContentType

__all__ = ("Worker", "WorkerStartupError", "run_worker")
logger = logging.getLogger(__name__)
_INLINE_DRAIN_BUDGET = 16
_LOOP_POOL_ZPAGES_NAME = "worker"
_DISCOVERY_METHODS: frozenset[str] = frozenset({"GET", "HEAD", "OPTIONS"})
_RESERVED_HANDLER_IDS = frozenset(
    {
        _ZPAGES_HANDLER_ID,
        _REALTIME_HANDLER_ID,
        _WEBSOCKET_HANDLER_ID,
        _DISCOVERY_HANDLER_ID,
        _WEBTRANSPORT_HANDLER_ID,
    }
)
_REALTIME_TASK_NAME = "vertebra.realtime.operation"
_WEBSOCKET_TASK_NAME = "vertebra.websocket.operation"


class Worker:
    """Single-responsibility worker orchestrating SHM validation, loop pools, and batch dispatch."""

    __slots__ = (
        "_app_obj",
        "_batch_timeout_ms",
        "_before_extensions",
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
        "_sigterm_pending",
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
        queue_service: "QueueService | None" = None,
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
        self._sigterm_pending = False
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
    def gil_report(self) -> GilAuditReport | None:
        """Return the free-threaded GIL audit report collected at startup."""
        return self._gil_report

    def handle_sigterm(self, signum: int = signal.SIGTERM, frame: Any = None) -> None:
        """Record a pending SIGTERM/SIGINT transition without acquiring locks."""
        del signum, frame
        self._sigterm_pending = True
        self._lame_duck.enter_lame_duck()

    def _process_pending_sigterm(self) -> None:
        """Finalize deferred SIGTERM/SIGINT draining work outside signal-handler context."""
        if not self._sigterm_pending:
            return
        self._sigterm_pending = False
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
        return setup_worker_runtime(self)

    def _start_runtime_mounts(self, runtime: _WorkerRuntime) -> None:
        """Start the root app, enter mount lifespans, build mount runners, start co-located workers, and mark ready.

        Each ``Vertebra`` app's discovery documents are activated at its joined prefixes before its
        lifespan starts.
        """
        start_runtime_mounts(self, runtime)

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
        shutdown_worker_runtime(self, runtime)

    @staticmethod
    def _loop_telemetry_interval() -> float:
        """Return `VERTEBRA_LOOP_TELEMETRY_INTERVAL` in seconds, or `1.0` when unset or not a positive finite number."""
        return worker_runtime._loop_telemetry_interval()

    def _resolve_colocated_queue_service(
        self,
        *,
        lifespan_states: Mapping[str, Mapping[str, Any]],
        resolved_mounts: Sequence[tuple[str, Any, str]] | None = None,
    ) -> "QueueService | None":
        """Resolve QueueService for co-located worker lanes from explicit arg, mounts, lifespan state, app, or VERTEBRA_APP."""
        return resolve_colocated_queue_service(self, lifespan_states=lifespan_states, resolved_mounts=resolved_mounts)

    def _should_stop(self, batches_processed: int) -> bool:
        self._process_pending_sigterm()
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
        app_middlewares: "tuple[MiddlewareCallable, ...]" = (),
        app_middleware_pipeline: "NextHandler | None" = None,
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
        app_middlewares: "tuple[MiddlewareCallable, ...]" = (),
        app_middleware_pipeline: "NextHandler | None" = None,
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
        app_middleware_pipeline: "NextHandler | None" = None,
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
                _schedule_coros(loop_pool, [self._lame_duck.track_coro(coro) for coro in mw_coros])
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
                    status_box = [_direct_submit_status(raw, status)]
                    direct_complete = (
                        functools.partial(
                            _notify_direct_submit_from_box,
                            effective_ctx,
                            req,
                            status_box,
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
                        type_encoders=effective_ctx.type_encoders,
                        scheduler=loop_pool,
                        on_complete=direct_complete,
                        before_send_ctx=effective_ctx if effective_ctx.before_send else None,
                        request=req if effective_ctx.before_send else None,
                        on_status=functools.partial(_set_status_box, status_box),
                    )
                else:
                    body = content_type.encode_body(raw, effective_ctx.type_encoders)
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
            tracked_native_items: list[
                tuple[int, Any, int, Any] | tuple[int, Any, int, Any, bytes | None, ResponseContentType]
            ] = [
                (
                    (item[0], self._lame_duck.track_coro(item[1]), item[2], item[3], item[4], item[5])
                    if len(item) == 6
                    else (item[0], self._lame_duck.track_coro(item[1]), item[2], item[3])
                )
                for item in async_native_items
            ]
            drive_native_batch(tracked_native_items, loop_obj=loop_pool.primary_loop)
        if async_coros:
            _schedule_coros(loop_pool, [self._lame_duck.track_coro(coro) for coro in async_coros])

    def _handle_reserved_request(self, req: _NativeRequest, loop_pool: EventLoopPool) -> None:
        """Route a reserved-handler request to discovery, WebTransport, WebSocket, realtime, or z-page handlers."""
        handler_id = req.handler_id
        if handler_id == _DISCOVERY_HANDLER_ID:
            self._handle_discovery_request(req, loop_pool)
        elif handler_id == _WEBTRANSPORT_HANDLER_ID:
            self._handle_webtransport_request(req)
        elif handler_id == _WEBSOCKET_HANDLER_ID:
            self._handle_websocket_request(req, loop_pool)
        elif handler_id == _REALTIME_HANDLER_ID:
            self._handle_realtime_request(req, loop_pool)
        else:
            self._handle_zpage_request(req, loop_pool)

    def _handle_webtransport_request(self, req: _NativeRequest) -> None:
        """Forward an SHM WebTransport session request into the native SHM session bridge."""
        _handle_webtransport_request(req)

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
            self._lame_duck.track_task(task)
            return
        fut = asyncio.run_coroutine_threadsafe(coro, loop_pool.primary_loop)
        fut.add_done_callback(_log_ws_future_error)
        self._lame_duck.track_task(fut)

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
            self._lame_duck.track_task(task)
            return
        loop_pool.spawn(self._lame_duck.track_coro(coro), name=_REALTIME_TASK_NAME)

    async def _submit_realtime_async(
        self, realtime: RealtimeConnections, operation: RealtimeRequest, request_id: int
    ) -> None:
        """Answer one realtime operation and submit the reply."""
        status, body = await realtime.handle(operation)
        submit_response_raw(request_id, status, body)

    def _handle_zpage_request(self, req: _NativeRequest, loop_pool: EventLoopPool) -> None:
        """Render a diagnostic z-page request without blocking background or remote event loops."""
        req_id = req.request_id
        path, _, embedded_query = req.path.partition("?")
        query = req.query or embedded_query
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
                        self._lame_duck.track_task(task)
                        return
                    payload = self._zpages.get_tasks_payload()
                    submit_response_raw(req_id, 200, encode_json_bytes(payload), _JSON_CONTENT_TYPE_COMPACT)
                    return
                if not loop_pool._inline_single:
                    loop_pool.spawn(
                        self._lame_duck.track_coro(self._submit_taskz_async(req_id)),
                        name=_TASKZ_PROBE_TASK_NAME,
                    )
                    return
                payload = self._zpages.get_tasks_payload()
                submit_response_raw(req_id, 200, encode_json_bytes(payload), _JSON_CONTENT_TYPE_COMPACT)
                return
            status, body = self._zpages.handle_zpage(path, query=query)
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
    queue_service: "QueueService | None" = None,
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


def _set_status_box(box: list[int], status_code: int) -> None:
    """Update a mutable single-item status box for deferred direct-submit completion."""
    box[0] = status_code


def _notify_direct_submit_from_box(
    ctx: ExceptionDispatchContext,
    request: _NativeRequest,
    status_box: list[int],
) -> None:
    """Invoke ``_notify_direct_submit`` using the final observed status stored in ``status_box``."""
    _notify_direct_submit(ctx, request, status_box[0])
