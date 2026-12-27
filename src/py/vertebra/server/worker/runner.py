"""Run worker dispatch loops and handle reserved requests."""

import asyncio
import contextvars
import inspect
import logging
import signal
from collections.abc import Callable, Coroutine, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from typing import TYPE_CHECKING, Any

import msgspec

from vertebra._vertebra import DISCOVERY_HANDLER_ID as _DISCOVERY_HANDLER_ID
from vertebra._vertebra import Request as _NativeRequest
from vertebra._vertebra import (
    RequestBatch,
    Response,
    _handle_webtransport_request,
    cancel_and_clear_request_sleep,
    cancel_request_sleep,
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
    _make_async_item_coro,
    _make_native_async_item,
    _run_worker_middleware_request,
    dispatch_batch,
    partition_batch,
)
from vertebra.server.dispatch.exceptions import (
    ExceptionDispatchContext,
    apply_observation_before_send_sync,
)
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
    OP_OPEN,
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
    _has_custom_not_found,
    _schedule_coros,
    _submit_exception,
    _submit_with_before_send,
    submit_response,
    submit_response_raw,
)
from vertebra.server.responses.coercion import _dispatch_sync_native_result, _observe_native_coro
from vertebra.server.worker import runtime as worker_runtime
from vertebra.server.worker.runtime import (
    _log_ws_future_error,
    _WorkerRuntime,
    setup_worker_runtime,
    shutdown_worker_runtime,
    start_runtime_mounts,
)
from vertebra.telemetry.otel import EventLoopRecorder
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.lifecycle import _TrackedCoroutine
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


class _BatchDispatchConfig(msgspec.Struct, frozen=True):
    """Immutable per-worker dispatch configuration reused across every polled batch."""

    compiled_handlers: dict[int, HandlerSpec]
    mount_runners: list[tuple[str, Any, str]]
    mount_lookup: dict[str, tuple[Any, str]]
    all_sync_native: bool
    native_only: bool
    can_use_drive_native: bool | None
    loop_pool: EventLoopPool
    executor: ThreadPoolExecutor | None
    single_root_asgi: AsgiRunner | None
    single_root_rsgi: RsgiAdapter | None
    single_root_wsgi: WsgiAdapter | None
    contexts_premerged: bool
    app_middlewares: Any
    app_middleware_pipeline: Any
    inline_loop: bool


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
        "_inline_in_flight",
        "_inline_in_flight_loop",
        "_inline_release_cb",
        "_lame_duck",
        "_loop_pool_name",
        "_loop_recorder",
        "_loop_shards",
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
        loop_shards: int | None = None,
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
        self._loop_shards = loop_shards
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
        self._inline_in_flight = resolved_lame_duck._create_local_counter()
        self._inline_in_flight_loop: asyncio.AbstractEventLoop | None = None
        self._inline_release_cb = self._inline_in_flight.release_task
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
        cfg = _BatchDispatchConfig(
            compiled_handlers=runtime.compiled_handlers,
            mount_runners=runtime.mount_runners,
            mount_lookup=runtime.mount_lookup,
            all_sync_native=runtime.all_sync_native,
            native_only=runtime.native_only,
            can_use_drive_native=runtime.can_use_drive_native,
            loop_pool=runtime.loop_pool,
            executor=runtime.executor,
            single_root_asgi=runtime.single_root_asgi,
            single_root_rsgi=runtime.single_root_rsgi,
            single_root_wsgi=runtime.single_root_wsgi,
            contexts_premerged=True,
            app_middlewares=runtime.app_middlewares,
            app_middleware_pipeline=runtime.app_middleware_pipeline,
            inline_loop=False,
        )
        process_batch = self._make_batch_dispatcher(cfg)
        timeout_ms = self._batch_timeout_ms
        batches_processed = 0
        while not self._should_stop(batches_processed):
            batch = get_batch(timeout_ms)
            if batch is None or len(batch) == 0:
                continue
            process_batch(batch)
            batch = None
            batches_processed += 1

    def _shutdown_runtime(self, runtime: _WorkerRuntime) -> None:
        """Stop co-located workers and WebSocket bridges, join executors, then shut down lifespans and the loop pool."""
        shutdown_worker_runtime(self, runtime)

    @staticmethod
    def _loop_telemetry_interval() -> float:
        """Return `VERTEBRA_LOOP_TELEMETRY_INTERVAL` in seconds, or `1.0` when unset or not a positive finite number."""
        return worker_runtime._loop_telemetry_interval()

    def _should_stop(self, batches_processed: int) -> bool:
        if self._sigterm_pending:
            self._process_pending_sigterm()
        stop_event = self._stop_event
        if stop_event is not None and stop_event.is_set():
            return True
        lame_duck = self._lame_duck
        if lame_duck.is_draining and lame_duck.in_flight == 0:
            return True
        max_batches = self._max_batches
        return max_batches is not None and batches_processed >= max_batches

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
        use_local = self._bind_inline_counter(loop)
        cfg = _BatchDispatchConfig(
            compiled_handlers=compiled_handlers,
            mount_runners=mount_runners,
            mount_lookup=mount_lookup,
            all_sync_native=all_sync_native,
            native_only=native_only,
            can_use_drive_native=can_use_drive_native,
            loop_pool=loop_pool,
            executor=executor,
            single_root_asgi=single_root_asgi,
            single_root_rsgi=single_root_rsgi,
            single_root_wsgi=single_root_wsgi,
            contexts_premerged=contexts_premerged,
            app_middlewares=app_middlewares,
            app_middleware_pipeline=app_middleware_pipeline,
            inline_loop=True,
        )
        process_batch = self._make_batch_dispatcher(cfg, use_local=use_local, is_current_loop=True)
        stop_event = self._stop_event
        stop_event_is_set = stop_event.is_set if stop_event is not None else None
        lame_duck = self._lame_duck
        max_batches = self._max_batches

        def _is_stopping() -> bool:
            if self._sigterm_pending:
                self._process_pending_sigterm()
            if stop_event_is_set is not None and stop_event_is_set():
                return True
            if lame_duck.is_draining and lame_duck.in_flight == 0:
                return True
            return max_batches is not None and batches_processed >= max_batches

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
            cancel_and_clear_request_sleep()
            if drain_handle is not None:
                drain_handle.cancel()
                drain_handle = None
            _drain_batches()

        def _drain_batches() -> None:
            nonlocal batches_processed
            drained = 0
            while drained < _INLINE_DRAIN_BUDGET:
                if _is_stopping():
                    cancel_request_sleep()
                    loop.stop()
                    return
                batch = try_get_batch()
                if batch is None or len(batch) == 0:
                    if not prepare_request_sleep():
                        cancel_request_sleep()
                        _schedule_drain()
                    elif _is_stopping():
                        cancel_request_sleep()
                        loop.stop()
                    return
                process_batch(batch)
                batches_processed += 1
                drained += 1
            _schedule_drain()

        def _watchdog() -> None:
            nonlocal batches_processed
            if _is_stopping():
                cancel_request_sleep()
                loop.stop()
                return
            batch = try_get_batch()
            if batch is not None and len(batch) > 0:
                cancel_request_sleep()
                process_batch(batch)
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

    def _make_batch_dispatcher(
        self,
        cfg: _BatchDispatchConfig,
        *,
        use_local: bool | None = None,
        is_current_loop: bool = False,
    ) -> Callable[[Any], None]:
        """Return a single-argument dispatcher avoiding per-batch keyword unpacking unless overridden."""
        inst_dict = getattr(self, "__dict__", None)
        if type(self)._process_batch is _DEFAULT_PROCESS_BATCH and (
            inst_dict is None or "_process_batch" not in inst_dict
        ):
            resolved_local = use_local if use_local is not None else False
            return lambda batch: self._process_batch_cfg(
                batch, cfg, use_local=resolved_local, is_current_loop=is_current_loop
            )
        return lambda batch: self._process_batch(
            batch,
            compiled_handlers=cfg.compiled_handlers,
            mount_runners=cfg.mount_runners,
            mount_lookup=cfg.mount_lookup,
            all_sync_native=cfg.all_sync_native,
            native_only=cfg.native_only,
            can_use_drive_native=cfg.can_use_drive_native,
            single_root_asgi=cfg.single_root_asgi,
            single_root_rsgi=cfg.single_root_rsgi,
            single_root_wsgi=cfg.single_root_wsgi,
            loop_pool=cfg.loop_pool,
            executor=cfg.executor,
            contexts_premerged=cfg.contexts_premerged,
            app_middlewares=cfg.app_middlewares,
            app_middleware_pipeline=cfg.app_middleware_pipeline,
            inline_loop=cfg.inline_loop,
        )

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
        inline_loop: bool = False,
    ) -> None:
        cfg = _BatchDispatchConfig(
            compiled_handlers=compiled_handlers,
            mount_runners=mount_runners,
            mount_lookup=mount_lookup,
            all_sync_native=all_sync_native,
            native_only=native_only,
            can_use_drive_native=can_use_drive_native,
            loop_pool=loop_pool,
            executor=executor,
            single_root_asgi=single_root_asgi,
            single_root_rsgi=single_root_rsgi,
            single_root_wsgi=single_root_wsgi,
            contexts_premerged=contexts_premerged,
            app_middlewares=app_middlewares,
            app_middleware_pipeline=app_middleware_pipeline,
            inline_loop=inline_loop,
        )
        use_local = inline_loop and self._bind_inline_counter(loop_pool.primary_loop)
        self._process_batch_cfg(batch, cfg, use_local=use_local, is_current_loop=False)

    def _process_batch_cfg(
        self,
        batch: Any,
        cfg: _BatchDispatchConfig,
        *,
        use_local: bool,
        is_current_loop: bool,
    ) -> None:
        batch_len = len(batch)
        if use_local:
            self._inline_in_flight.value += batch_len
        else:
            self._lame_duck.acquire_request(batch_len)
        try:
            is_native_batch = isinstance(batch, RequestBatch)
            if self._app_obj is not None and is_native_batch:
                batch._bind_app(self._app_obj)
            loop_pool = cfg.loop_pool
            if cfg.all_sync_native or cfg.native_only:
                self._process_native_batch(
                    batch,
                    cfg.compiled_handlers,
                    cfg.all_sync_native,
                    cfg.can_use_drive_native,
                    loop_pool,
                    cfg.contexts_premerged,
                    app_middleware_pipeline=cfg.app_middleware_pipeline,
                    is_native_batch=is_native_batch,
                    is_current_loop=is_current_loop,
                    use_local=use_local if is_current_loop else None,
                )
                return

            if is_native_batch:
                has_reserved = batch.has_reserved()
            elif batch_len == 1:
                has_reserved = batch[0].handler_id in _RESERVED_HANDLER_IDS
            else:
                has_reserved = any(req.handler_id in _RESERVED_HANDLER_IDS for req in batch)
            single_root_asgi = cfg.single_root_asgi
            single_root_rsgi = cfg.single_root_rsgi
            single_root_wsgi = cfg.single_root_wsgi
            if (
                (single_root_asgi is not None or single_root_rsgi is not None or single_root_wsgi is not None)
                and is_native_batch
                and not has_reserved
            ):
                if single_root_asgi is not None:
                    drive_asgi_batch(
                        single_root_asgi.dispatch_app,
                        batch,
                        loop_obj=loop_pool.primary_loop,
                        root_path="",
                        lifespan_state=single_root_asgi.lifespan_state or None,
                        is_current_loop=is_current_loop,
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
                if batch_len == 1:
                    self._handle_reserved_request(batch[0], loop_pool)
                    return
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
                batch, cfg.compiled_handlers, cfg.mount_runners, discovery_documents=self._discovery_documents
            )
            dispatch_batch(
                partitioned,
                cfg.mount_runners,
                loop_pool,
                mount_lookup=cfg.mount_lookup,
                executor=cfg.executor,
                exception_context=self._exception_context,
                contexts_premerged=cfg.contexts_premerged,
                app_middleware=cfg.app_middlewares or None,
                app_middleware_pipeline=cfg.app_middleware_pipeline,
            )
        finally:
            if use_local:
                self._inline_in_flight.value = max(0, self._inline_in_flight.value - batch_len)
            else:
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
        is_native_batch: bool | None = None,
        is_current_loop: bool = False,
        use_local: bool | None = None,
    ) -> None:
        """Dispatch a native-only batch with inline sync-native handling and batched async scheduling."""
        native_flag = isinstance(batch, RequestBatch) if is_native_batch is None else is_native_batch
        check_reserved = batch.has_reserved() if native_flag else True
        if app_middleware_pipeline is not None:
            mw_coros: list[Coroutine[Any, Any, None]] = []
            for req in batch:
                if check_reserved and req.handler_id in _RESERVED_HANDLER_IDS:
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
                self._schedule_tracked_coros(loop_pool, mw_coros)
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
                and not base_ctx.has_header_emitting_observation_before_send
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
            if check_reserved and hid in _RESERVED_HANDLER_IDS:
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
                elif base_ctx.has_observation_before_send:
                    obs_headers = apply_observation_before_send_sync(req, 404, base_ctx.observation_before_send)
                    append_raw((req_id, 404, b"not found", obs_headers) if obs_headers else (req_id, 404, b"not found"))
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
                use_default_native = (
                    drive_native_enabled
                    and not effective_ctx.has_custom_pipeline
                    and not effective_ctx.has_header_emitting_observation_before_send
                    and not effective_ctx.type_encoders
                )
                if use_default_native:
                    if async_native_items is None:
                        async_native_items = []
                    if effective_ctx.observation_before_send:
                        coro = _observe_native_coro(coro, req, spec.status_code, effective_ctx.observation_before_send)
                    async_native_items.append(
                        _make_native_async_item(req_id, coro, spec.status_code, req, spec.content_type)
                    )
                else:
                    if async_coros is None:
                        async_coros = []
                    async_coros.append(
                        _make_async_item_coro(
                            coro,
                            req_id,
                            req,
                            spec,
                            effective_ctx,
                            submit=submit_response,
                            submit_raw=submit_response_raw,
                        )
                    )
                continue
            try:
                raw = spec.invoker(req)
                raw_type = type(raw)
                if (raw_type is bytes or raw_type is str) and not (
                    effective_ctx.has_mutating_before_send
                    or effective_ctx.has_async_observation_before_send
                    or effective_ctx.observation_before_send
                ):
                    body = raw if raw_type is bytes else raw.encode("utf-8")
                    raw_header = spec.content_type.raw_header
                    append_raw(
                        (req_id, spec.status_code, body)
                        if raw_header is None
                        else (req_id, spec.status_code, body, raw_header)
                    )
                else:
                    _dispatch_sync_native_result(
                        raw,
                        req,
                        req_id,
                        spec.status_code,
                        spec.content_type,
                        effective_ctx,
                        raw_items,
                        loop_pool,
                        submit=submit_response,
                        submit_raw=submit_response_raw,
                        submit_batch=submit_batch_raw,
                    )
            except Exception as exc:
                logger.debug("Worker sync handler raised exception", exc_info=True)
                if raw_items:
                    submit_batch_raw(raw_items)
                    raw_items.clear()
                _submit_exception(exc, req, effective_ctx, submit_response, loop_pool)
        if raw_items:
            submit_batch_raw(raw_items)
        if async_native_items:
            self._drive_tracked_native_batch(
                loop_pool,
                async_native_items,
                is_current_loop=is_current_loop,
                use_local=use_local,
            )
        if async_coros:
            self._schedule_tracked_coros(loop_pool, async_coros)

    def _bind_inline_counter(self, loop: asyncio.AbstractEventLoop) -> bool:
        """Bind the single-writer inline counter to ``loop`` if unbound and return whether it matches."""
        bound = self._inline_in_flight_loop
        if bound is loop:
            return True
        if bound is None:
            self._inline_in_flight_loop = loop
            return True
        return False

    def _track_inline_task(self, task: asyncio.Task[Any]) -> None:
        """Increment the loop-local in-flight counter and release it when ``task`` finishes."""
        self._inline_in_flight.value += 1
        task.add_done_callback(self._inline_release_cb)

    def _drive_tracked_native_batch(
        self,
        loop_pool: EventLoopPool,
        items: "list[tuple[int, Any, int, Any] | tuple[int, Any, int, Any, bytes | None, ResponseContentType]]",
        *,
        is_current_loop: bool = False,
        use_local: bool | None = None,
    ) -> None:
        """Drive native async items without wrapper coroutines on inline shard loops, or batch-tracked otherwise."""
        primary_loop = loop_pool.primary_loop
        if is_current_loop:
            is_inline = True
        else:
            running = ZPagesRegistry._running_loop_or_none()
            is_inline = running is primary_loop or (loop_pool._inline_single and not primary_loop.is_running())
        if is_inline and loop_pool.has_active_shard_factory(0):
            bound_local = self._bind_inline_counter(primary_loop) if use_local is None else use_local
            track_fn = self._track_inline_task if bound_local else self._lame_duck.track_task
            hooks = loop_pool._stepped_task_hooks
            prev_hook = hooks[0]
            hooks[0] = track_fn
            try:
                if is_current_loop:
                    drive_native_batch(items, loop_obj=primary_loop, is_current_loop=True)
                else:
                    drive_native_batch(items, loop_obj=primary_loop)
            except BaseException:
                for item in items:
                    coro = item[1]
                    if inspect.iscoroutine(coro) and inspect.getcoroutinestate(coro) == inspect.CORO_CREATED:
                        coro.close()
                raise
            finally:
                hooks[0] = prev_hook
            return

        tracked = self._lame_duck.track_coros([item[1] for item in items])
        tracked_items: list[
            tuple[int, Any, int, Any] | tuple[int, Any, int, Any, bytes | None, ResponseContentType]
        ] = [
            ((item[0], tc, item[2], item[3], item[4], item[5]) if len(item) == 6 else (item[0], tc, item[2], item[3]))
            for item, tc in zip(items, tracked, strict=True)
        ]
        try:
            drive_native_batch(tracked_items, loop_obj=primary_loop)
        except BaseException:
            for tc in tracked:
                if isinstance(tc, _TrackedCoroutine):
                    tc.close_if_unstarted()
            raise

    def _schedule_tracked_coros(self, loop_pool: EventLoopPool, coros: list[Coroutine[Any, Any, None]]) -> None:
        """Schedule async coroutines with zero-wrapper inline tracking or batch-acquired wrappers."""
        if loop_pool.size == 1:
            primary_loop = loop_pool.primary_loop
            if ZPagesRegistry._running_loop_or_none() is primary_loop:
                track_fn = (
                    self._track_inline_task if self._bind_inline_counter(primary_loop) else self._lame_duck.track_task
                )
                contextvars.copy_context().run(loop_pool._create_tracked_tasks, 0, coros, None, track_fn)
                return
        tracked = self._lame_duck.track_coros(coros)
        _schedule_coros(loop_pool, tracked)

    def _spawn_tracked_coro(self, loop_pool: EventLoopPool, coro: Coroutine[Any, Any, None], *, name: str) -> None:
        """Spawn one tracked coroutine and release its slot if scheduling fails before it starts."""
        tracked = self._lame_duck.track_coro(coro)
        try:
            loop_pool.spawn(tracked, name=name)
        except BaseException:
            if isinstance(tracked, _TrackedCoroutine):
                tracked.close_if_unstarted()
            raise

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
        if self._exception_context.has_observation_before_send:
            obs_headers = apply_observation_before_send_sync(
                req,
                404,
                self._exception_context.observation_before_send,
            )
            submit_response_raw(req.request_id, 404, b"not found", obs_headers)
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
        raw_body = bytes(req.body or b"")
        is_open = bool(raw_body) and raw_body[0] == OP_OPEN
        client_val = req.client if is_open else None
        client: tuple[str, int] | None = (str(client_val[0]), int(client_val[1])) if client_val is not None else None
        ws_req = AsgiWebSocketRequest(
            request_id=req_id,
            path=(req.path or "/") if is_open else "/",
            raw_path=req.raw_path if is_open else b"",
            raw_query=req.raw_query if is_open else b"",
            headers=req.headers.asgi_items() if is_open else (),
            http_version=(req.http_version or "1.1") if is_open else "1.1",
            tls=bool(req.flags & (1 << 11)) if is_open else False,
            client=client,
            body=raw_body,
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
        self._spawn_tracked_coro(loop_pool, coro, name=_REALTIME_TASK_NAME)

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
                    self._spawn_tracked_coro(
                        loop_pool,
                        self._submit_taskz_async(req_id),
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


_DEFAULT_PROCESS_BATCH: Any = Worker._process_batch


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
    loop_shards: int | None = None,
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
        loop_shards=loop_shards,
    )
    worker.run()
