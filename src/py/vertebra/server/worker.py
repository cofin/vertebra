"""Worker lifecycle, signal draining, Litestar lifespan entry, and mount orchestration."""

from __future__ import annotations

import asyncio
import concurrent.futures
import logging
import math
import os
import signal
import threading
from collections.abc import Callable, Coroutine, Iterable, Iterator, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager, suppress
from typing import TYPE_CHECKING, Any, Literal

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
    submit_response,
    submit_response_raw,
    submit_stream_frame,
    try_get_batch,
)
from vertebra.extensions.litestar.plugin import enter_litestar_server_lifespan
from vertebra.framework._app import Vertebra
from vertebra.framework._exceptions import NotFoundException
from vertebra.server._asgi._queues import AsgiResponse
from vertebra.server._asgi._runner import AsgiLifespan, AsgiRunner
from vertebra.server._asgi._ws_bridge import (
    AsgiWebSocketRegistry,
    AsgiWebSocketRequest,
    AsgiWebSocketTarget,
)
from vertebra.server._dispatch import (
    _DEFAULT_ASGI_BATCH_TIMEOUT_SECONDS,
    _JSON_CONTENT_TYPE_COMPACT,
    _RAW_BUFFER_TYPES,
    _REALTIME_HANDLER_ID,
    _WEBSOCKET_HANDLER_ID,
    _ZPAGES_HANDLER_ID,
    HandlerSpec,
    _AsyncErrorStub,
    _await_async_item,
    _guard_native_coro,
    _has_custom_not_found,
    _is_potential_special_return,
    _resolve_asgi_batch_timeout,
    _resolve_exception_context,
    _runs_before_send,
    _schedule_coros,
    _submit_coerced,
    _submit_exception,
    _submit_with_before_send,
    compile_handler_table,
    dispatch_batch,
    partition_batch,
    shutdown_worker_executor,
)
from vertebra.server._exception_policy import ExceptionDispatchContext
from vertebra.server._fastpath import attach_framework_fastpath
from vertebra.server._gil_audit import GilAuditReport
from vertebra.server._loops import (
    _TASKZ_PROBE_TASK_NAME,
    EventLoopPool,
    configure_worker_affinity,
    resolve_loop_shards,
)
from vertebra.server._mounts import resolve_mount_target
from vertebra.server._protocol import InterfaceMode, detect_interface
from vertebra.server._realtime import (
    RealtimeConnections,
    RealtimeRequest,
    ingress_realtime_prefixes,
    served_realtime_mounts,
    shared_connections,
)
from vertebra.server._rsgi._adapter import RsgiAdapter
from vertebra.server._wsgi._adapter import WsgiAdapter
from vertebra.server.lanes import QUEUE_SERVICE_STATE_KEY, WorkerRunner
from vertebra.server.platform import (
    CgroupQuota,
    LameDuckController,
    SHMAllocationPolicy,
    ZPagesRegistry,
)
from vertebra.telemetry.otel import EventLoopRecorder
from vertebra.typing import VertebraError
from vertebra.utils.module_loader import ensure_module, import_app, import_optional
from vertebra.utils.serializers import encode_json_bytes

if TYPE_CHECKING:
    from vertebra.framework.queues.base import QueueService

__all__ = (
    "Worker",
    "WorkerStartupError",
    "_AsgiMountRunner",
    "_build_mount_adapters",
    "_instantiate_mount_runners",
    "run_worker",
)

logger = logging.getLogger(__name__)
_INLINE_DRAIN_BUDGET = 16
_LOOP_POOL_ZPAGES_NAME = "worker"
_DEFAULT_LOOP_TELEMETRY_INTERVAL_SECONDS = 1.0
_DEFAULT_COLOCATED_DRAIN_TIMEOUT_SECONDS = 5.0
_RESERVED_HANDLER_IDS = frozenset({_ZPAGES_HANDLER_ID, _REALTIME_HANDLER_ID, _WEBSOCKET_HANDLER_ID})
_REALTIME_TASK_NAME = "vertebra.realtime.operation"
_WEBSOCKET_TASK_NAME = "vertebra.websocket.operation"


class _SharedLifespanEntry:
    """Reference-counted holder ensuring a shared ASGI app enters lifespan once across threads."""

    __slots__ = ("lock", "refcount", "stack", "state")

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.refcount = 0
        self.stack: ExitStack | None = None
        self.state: dict[str, Any] = {}


_SHARED_LIFESPANS_LOCK = threading.Lock()
_SHARED_LIFESPANS: dict[int, _SharedLifespanEntry] = {}


@contextmanager
def _enter_shared_asgi_lifespan(app_obj: Any, *, loop: asyncio.AbstractEventLoop) -> Iterator[dict[str, Any]]:
    """Enter Litestar, FastAPI, and ASGI lifespans once per shared ``app_obj`` identity."""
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
            if entry.stack is None:
                stack = ExitStack()
                try:
                    stack.enter_context(enter_litestar_server_lifespan(app_obj))
                    fastapi_plugin_mod = import_optional("vertebra.extensions.fastapi.plugin")
                    enter_fastapi: Any = getattr(fastapi_plugin_mod, "enter_fastapi_server_lifespan", None)
                    if callable(enter_fastapi):
                        fastapi_cm: Any = enter_fastapi(app_obj)
                        stack.enter_context(fastapi_cm)
                    state = stack.enter_context(AsgiLifespan(app_obj, loop=loop))
                except BaseException:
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
            stack_to_close.close()


class WorkerStartupError(VertebraError, RuntimeError):
    """Raised when a lazy mount import, ASGI lifespan, or RSGI ``__rsgi_init__`` hook fails during worker startup."""

    def __init__(self, prefix: str, phase: Literal["import", "lifespan", "rsgi_init"]) -> None:
        self.prefix = prefix
        self.phase = phase
        super().__init__(f"Worker startup failed during {phase} for mount {prefix!r}")


def _consume_task_exception(task: asyncio.Task[Any]) -> None:
    """Retrieve unhandled task exceptions so cancelled or failed timed-out tasks emit zero warnings."""
    if not task.cancelled():
        with suppress(BaseException):
            task.exception()


async def _cancel_and_await_task(task: asyncio.Task[Any]) -> None:
    """Cancel a scheduled asyncio task on its owning loop and await its completion."""
    if not task.done():
        task.cancel()
        with suppress(BaseException):
            await asyncio.wait_for(asyncio.shield(task), timeout=0.25)
    if task.done() and not task.cancelled():
        with suppress(BaseException):
            task.exception()


async def _drain_loop_tick() -> None:
    """Yield one event-loop turn so queued call_soon_threadsafe cancellations run."""
    return None


class _AsgiMountRunner:
    """Sharded ASGI mount runner dispatching across an ``EventLoopPool``."""

    __slots__ = ("_batch_timeout", "_pool", "_runner")

    def __init__(
        self,
        app: Any,
        pool: EventLoopPool,
        *,
        mount_prefix: str = "",
        lifespan_state: dict[str, Any] | None = None,
        batch_timeout: float | None = _DEFAULT_ASGI_BATCH_TIMEOUT_SECONDS,
    ) -> None:
        """Initialize the sharded ASGI mount runner.

        Args:
            app: ASGI 3.0 application callable.
            pool: Sharded event loop pool.
            mount_prefix: Path prefix stripped before building the ASGI scope.
            lifespan_state: Shared lifespan state dictionary.
            batch_timeout: Seconds to wait for a buffered batch before answering 504 and
                cancelling the request tasks. ``None`` waits without a timeout.
        """
        self._pool = pool
        self._batch_timeout = batch_timeout
        self._runner = AsgiRunner(
            app,
            loop=pool.primary_loop,
            mount_prefix=mount_prefix,
            lifespan_state=lifespan_state,
        )

    @property
    def runner(self) -> AsgiRunner:
        """Return the underlying ``AsgiRunner``."""
        return self._runner

    @property
    def batch_timeout(self) -> float | None:
        """Return the batch timeout in seconds, or None when batches wait without a timeout."""
        return self._batch_timeout

    @property
    def __vertebra_fastpath_attached__(self) -> bool:
        """Return True when a zero-copy FastPath wrapper is attached to the underlying runner."""
        return self._runner.__vertebra_fastpath_attached__

    def __call__(self, requests: list[Any]) -> list[AsgiResponse]:
        """Run a batch across the sharded loop pool, answering 504 for requests past ``batch_timeout``."""
        if not requests:
            return []
        tasks: list[tuple[asyncio.AbstractEventLoop, asyncio.Task[AsgiResponse]] | None] = [None] * len(requests)

        async def _run_tracked(idx: int, req: Any) -> AsgiResponse:
            task = asyncio.current_task()
            if task is not None:
                tasks[idx] = (asyncio.get_running_loop(), task)
            return await self._runner.run_single(req)

        coros: list[Coroutine[Any, Any, AsgiResponse]] = [_run_tracked(idx, req) for idx, req in enumerate(requests)]
        futures = self._pool.schedule_batch(coros)
        _done, not_done = concurrent.futures.wait(futures, timeout=self._batch_timeout)
        if not_done:
            cancel_waits: list[concurrent.futures.Future[None]] = []
            has_unstarted = False
            for idx, fut in enumerate(futures):
                if fut not in not_done:
                    continue
                fut.cancel()
                entry = tasks[idx]
                if entry is None:
                    has_unstarted = True
                    continue
                owner_loop, task = entry
                if not task.done() and not owner_loop.is_closed():
                    task.add_done_callback(_consume_task_exception)
                    with suppress(RuntimeError):
                        cancel_waits.append(asyncio.run_coroutine_threadsafe(_cancel_and_await_task(task), owner_loop))
                elif task.done() and not task.cancelled():
                    with suppress(BaseException):
                        task.exception()
            if has_unstarted and hasattr(self._pool, "loops"):
                for loop in self._pool.loops:
                    if loop.is_running() and not loop.is_closed():
                        with suppress(RuntimeError):
                            cancel_waits.append(asyncio.run_coroutine_threadsafe(_drain_loop_tick(), loop))
            for cancel_fut in cancel_waits:
                with suppress(Exception):
                    cancel_fut.result(timeout=0.5)
        results: list[AsgiResponse] = []
        for req, fut in zip(requests, futures, strict=True):
            req_id = getattr(req, "request_id", 0)
            if fut in not_done:
                results.append(
                    AsgiResponse(
                        status=504,
                        headers=[("content-type", "text/plain")],
                        body=b"Gateway Timeout",
                        request_id=req_id,
                    )
                )
                continue
            try:
                results.append(fut.result())
            except Exception:
                logger.exception("Sharded ASGI mount request failed (request_id=%d)", req_id)
                results.append(
                    AsgiResponse(
                        status=500,
                        headers=[("content-type", "text/plain")],
                        body=b"Internal Server Error",
                        request_id=req_id,
                    )
                )
        return results

    def spawn_batch(self, requests: RequestBatch | Iterable[Any]) -> None:
        """Schedule a batch across the sharded event loop pool via drive_asgi_batch."""
        if self._runner._on_chunk is None:
            if isinstance(requests, RequestBatch):
                if len(requests) == 0:
                    return
                drive_asgi_batch(
                    self._runner.dispatch_app,
                    requests,
                    loop_obj=self._pool.next_loop(),
                    root_path=self._runner.mount_prefix,
                    lifespan_state=self._runner.lifespan_state or None,
                )
                return

            req_list = requests if isinstance(requests, list | tuple) else list(requests)
            if not req_list:
                return
            if isinstance(req_list[0], _NativeRequest):
                drive_asgi_batch(
                    self._runner.dispatch_app,
                    req_list,
                    loop_obj=self._pool.next_loop(),
                    root_path=self._runner.mount_prefix,
                    lifespan_state=self._runner.lifespan_state or None,
                )
                return
            coros = [self._execute_and_submit(req) for req in req_list]
            self._pool.spawn_batch(coros)
            return

        coros = [self._execute_and_submit(req) for req in requests]
        if coros:
            self._pool.spawn_batch(coros)

    async def _execute_and_submit(self, request: Any) -> None:
        req_id = int(getattr(request, "request_id", 0))
        await self._runner._execute_and_submit(
            request,
            req_id,
            stream_submitter=submit_stream_frame,
            unary_submitter=submit_response,
        )


def _instantiate_mount_runners(
    mounts: Sequence[tuple[str, Any, str]],
    scheduler: EventLoopPool | None = None,
    *,
    lifespan_states: dict[str, dict[str, Any]] | None = None,
) -> list[tuple[str, Any, str]]:
    """Build ``(prefix, runner_callable, resolved_protocol)`` tuples for each mount."""
    primary_loop: asyncio.AbstractEventLoop | None = scheduler.primary_loop if scheduler is not None else None
    configured_iface = _resolve_configured_interface()
    asgi_batch_timeout = _resolve_asgi_batch_timeout()
    result: list[tuple[str, Any, str]] = []
    for prefix, app, protocol in mounts:
        app = resolve_mount_target(app, prefix=prefix)
        resolved: str = detect_interface(app, configured=configured_iface) if protocol == "auto" else protocol
        app = attach_framework_fastpath(app, mount_prefix=prefix, protocol=resolved)
        state = lifespan_states.get(prefix) if lifespan_states is not None else None
        if resolved == "asgi":
            if scheduler is not None and scheduler.size > 1:
                runner: Any = _AsgiMountRunner(
                    app,
                    scheduler,
                    mount_prefix=prefix,
                    lifespan_state=state,
                    batch_timeout=asgi_batch_timeout,
                )
            else:
                runner = AsgiRunner(
                    app,
                    loop=primary_loop,
                    mount_prefix=prefix,
                    lifespan_state=state,
                )
            result.append((prefix, runner, "asgi"))
        elif resolved == "rsgi":
            init_fn = getattr(app, "__rsgi_init__", None)
            if callable(init_fn) and primary_loop is not None:
                try:
                    init_fn(primary_loop)
                except Exception as exc:
                    raise WorkerStartupError(prefix, "rsgi_init") from exc
            adapter = RsgiAdapter(app, mount_prefix=prefix)
            result.append((prefix, adapter, "rsgi"))
        elif resolved == "wsgi":
            wsgi_adapter = WsgiAdapter(app, mount_prefix=prefix)
            result.append((prefix, wsgi_adapter, "wsgi"))
        else:
            msg = f"Unknown mount protocol: {resolved!r}"
            raise ValueError(msg)
    return result


def _build_mount_adapters(
    mounts: Sequence[tuple[str, Any, str]],
    loop: EventLoopPool | None = None,
) -> list[tuple[str, Any, str]]:
    """Instantiate mount adapters for ``mounts`` using an ``EventLoopPool``."""
    return _instantiate_mount_runners(mounts, loop)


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


class Worker:
    """Single-responsibility worker orchestrating SHM validation, loop pools, and batch dispatch."""

    __slots__ = (
        "_app_obj",
        "_batch_timeout_ms",
        "_before_extensions",
        "_cgroup_quota",
        "_error_handler",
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
        self._error_handler = error_handler
        self._exception_context: ExceptionDispatchContext = _build_exception_context(app_obj, error_handler)
        self._has_custom_not_found: bool = _has_custom_not_found(self._exception_context)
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
        self._shm_policy.validate_environment()
        self._cgroup_quota = CgroupQuota.detect()
        self._gil_report = GilAuditReport.audit(before_extensions=self._before_extensions)

        worker_idx = int(os.environ.get("VERTEBRA_WORKER_ID", "0"))
        pin_enabled = os.environ.get("VERTEBRA_PIN_AFFINITY", "0") in {"1", "true", "TRUE"}
        configure_worker_affinity(worker_idx, enable_pinning=pin_enabled)

        transport_mode = os.environ.get("VERTEBRA_TRANSPORT_MODE", "inprocess")
        slot_size = int(os.environ.get("VERTEBRA_SLOT_SIZE", "4096"))
        slots = int(os.environ.get("VERTEBRA_SLOTS", "64"))
        batch_size = int(os.environ.get("VERTEBRA_BATCH_SIZE", "64"))

        init_transport(
            mode=transport_mode,
            slot_size=slot_size,
            slots=slots,
            batch_size=batch_size,
        )

        shard_count = resolve_loop_shards(audit_report=self._gil_report)
        compiled_handlers = compile_handler_table(self._handlers)
        configured_iface = _resolve_configured_interface()
        raw_native = os.environ.get("VERTEBRA_NATIVE", "1").strip().lower()
        native_mode = raw_native not in {"0", "false", "no", "off"}
        resolved_mounts: list[tuple[str, Any, str]] = []
        for prefix, app_obj, protocol in self._mounts:
            was_lazy = isinstance(app_obj, str)
            try:
                resolved_obj = resolve_mount_target(app_obj, prefix=prefix)
            except Exception as exc:
                raise WorkerStartupError(prefix, "import") from exc
            if was_lazy:
                integrations = ensure_module("vertebra.cli.plugin_registry")
                integrations.ensure_vertebra_integration(resolved_obj, native=native_mode)
            resolved_mounts.append((prefix, resolved_obj, protocol))
        resolved_mount_protocols = [
            detect_interface(app_obj, configured=configured_iface) if protocol == "auto" else protocol
            for _prefix, app_obj, protocol in resolved_mounts
        ]
        served_realtime = ingress_realtime_prefixes()
        realtime_mounts = served_realtime_mounts(resolved_mounts, served_realtime) if served_realtime else []
        self._realtime = shared_connections(realtime_mounts) if realtime_mounts else None
        has_async_handlers = any(spec.is_async for spec in compiled_handlers.values())
        has_sync_thread = any(spec.sync_to_thread for spec in compiled_handlers.values())
        has_async_mounts = any(proto in {"asgi", "rsgi"} for proto in resolved_mount_protocols)
        has_colocated_workers = os.environ.get("VERTEBRA_WITH_WORKERS", "0").strip().lower() in {
            "1",
            "true",
            "yes",
        }
        needs_event_loop = has_async_handlers or has_async_mounts or has_colocated_workers
        notify_fd = get_request_notify_fd()

        use_inline_event_loop = notify_fd >= 0 and shard_count == 1 and needs_event_loop
        inline_single_loop = shard_count == 1 and (use_inline_event_loop or not needs_event_loop)
        loop_pool = EventLoopPool(
            size=shard_count,
            inline_single_loop=inline_single_loop,
            gil_report=self._gil_report,
        )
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

        colocated_runner: WorkerRunner | None = None
        colocated_drain_s: float = _DEFAULT_COLOCATED_DRAIN_TIMEOUT_SECONDS
        colocated_future: concurrent.futures.Future[Any] | None = None
        colocated_task: asyncio.Task[Any] | None = None
        lifespan_stack = ExitStack()
        lifespan_states: dict[str, dict[str, Any]] = {}

        try:
            for (_prefix, app_obj, _protocol), resolved in zip(resolved_mounts, resolved_mount_protocols, strict=True):
                if resolved == "asgi":
                    try:
                        state = lifespan_stack.enter_context(
                            _enter_shared_asgi_lifespan(app_obj, loop=loop_pool.primary_loop)
                        )
                        lifespan_states[_prefix] = state
                    except Exception as exc:
                        raise WorkerStartupError(_prefix, "lifespan") from exc

            mount_runners = _instantiate_mount_runners(
                resolved_mounts,
                loop_pool,
                lifespan_states=lifespan_states,
            )
            if has_colocated_workers:
                queues_env = os.environ.get("VERTEBRA_WORKER_QUEUES", "default")
                lane_env = os.environ.get("VERTEBRA_WORKER_LANE_CONCURRENCY", "")
                colocated_drain_s = _resolve_colocated_drain_timeout_s()
                lanes = WorkerRunner.parse_lane_concurrency(
                    queues_env,
                    lane_env,
                    drain_timeout_s=colocated_drain_s,
                )
                resolved_qs = self._resolve_colocated_queue_service(lifespan_states=lifespan_states)
                colocated_runner = WorkerRunner(
                    lanes,
                    queue_service=resolved_qs,
                    lame_duck=self._lame_duck,
                    on_drain=getattr(resolved_qs.config, "on_drain", None) if resolved_qs is not None else None,
                )
                if use_inline_event_loop:
                    colocated_task = loop_pool.primary_loop.create_task(colocated_runner.run())

                    def _log_colocated_task_failure(task: asyncio.Task[Any]) -> None:
                        if not task.cancelled() and (exc := task.exception()) is not None:
                            logger.error("Co-located WorkerRunner task failed", exc_info=exc)

                    colocated_task.add_done_callback(_log_colocated_task_failure)
                else:
                    colocated_future = loop_pool.schedule(colocated_runner.run())
            mount_lookup = {prefix: (adapter, proto) for prefix, adapter, proto in mount_runners}
            self._ws_bridge = self._build_asgi_websocket_registry(mount_runners)
            has_mounts = bool(mount_runners)
            all_sync_native = not has_mounts and not has_async_handlers and not has_sync_thread
            native_only = not has_mounts and not has_sync_thread
            can_use_drive_native = (
                not all_sync_native
                and self._error_handler is None
                and not self._exception_context.has_custom_pipeline
                and loop_pool.size == 1
            )

            single_root_asgi: AsgiRunner | None = None
            single_root_rsgi: RsgiAdapter | None = None
            single_root_wsgi: WsgiAdapter | None = None
            if not compiled_handlers and len(mount_runners) == 1 and mount_runners[0][0] == "":
                root_adapter, root_proto = mount_runners[0][1], mount_runners[0][2]
                if root_proto == "asgi" and isinstance(root_adapter, AsgiRunner) and root_adapter._on_chunk is None:
                    single_root_asgi = root_adapter
                elif root_proto == "rsgi" and isinstance(root_adapter, RsgiAdapter):
                    single_root_rsgi = root_adapter
                elif root_proto == "wsgi" and isinstance(root_adapter, WsgiAdapter):
                    single_root_wsgi = root_adapter

            self._zpages.register_worker(
                self._loop_pool_name,
                self._lame_duck,
                worker_id=worker_idx,
                state="ready",
            )

            timeout_sec = max(0.001, self._batch_timeout_ms / 1000.0)

            if use_inline_event_loop:
                self._run_inline_event_loop(
                    notify_fd=notify_fd,
                    timeout_sec=timeout_sec,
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
                )
            else:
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
                    )
                    batch = None
                    batches_processed += 1
        finally:
            self._zpages.set_worker_state(self._loop_pool_name, "stopped")
            if colocated_runner is not None:
                with suppress(Exception, asyncio.CancelledError):
                    if use_inline_event_loop:
                        loop_pool.primary_loop.run_until_complete(
                            asyncio.wait_for(colocated_runner.stop(), timeout=colocated_drain_s + 1.0)
                        )
                        if colocated_task is not None:
                            if not colocated_task.done():
                                colocated_task.cancel()
                            loop_pool.primary_loop.run_until_complete(asyncio.wait_for(colocated_task, timeout=2.0))
                    else:
                        loop_pool.schedule(colocated_runner.stop()).result(timeout=colocated_drain_s + 1.0)
                        if colocated_future is not None:
                            try:
                                colocated_future.result(timeout=2.0)
                            except TimeoutError:
                                colocated_future.cancel()
                                raise
            if self._ws_bridge is not None:
                with suppress(Exception, asyncio.CancelledError):
                    if use_inline_event_loop:
                        loop_pool.primary_loop.run_until_complete(
                            asyncio.wait_for(self._ws_bridge.close_all(), timeout=3.0)
                        )
                    else:
                        asyncio.run_coroutine_threadsafe(
                            self._ws_bridge.close_all(),
                            loop_pool.primary_loop,
                        ).result(timeout=3.0)
                self._ws_bridge = None
            try:
                lifespan_stack.close()
            except Exception:
                logger.exception("ASGI lifespan shutdown error")
            if executor is not None:
                executor.shutdown(wait=True)
            shutdown_worker_executor(wait=True)
            try:
                shutdown_wsgi_executor()
            except Exception:
                logger.exception("WSGI executor shutdown error")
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
    ) -> QueueService | None:
        """Resolve QueueService for co-located worker lanes from explicit arg, mounts, lifespan state, or VERTEBRA_APP."""
        if self._queue_service is not None:
            return WorkerRunner.resolve_queue_service(self._queue_service)

        for state in lifespan_states.values():
            if QUEUE_SERVICE_STATE_KEY in state:
                return WorkerRunner.resolve_queue_service(type("_StateHost", (), {"state": state})())

        first_stateful_target: Any = None
        for _prefix, mount_app, _protocol in self._mounts:
            mount_state = getattr(mount_app, "state", None)
            if mount_state is None:
                continue
            if first_stateful_target is None:
                first_stateful_target = mount_app
            has_key = (
                QUEUE_SERVICE_STATE_KEY in mount_state
                if isinstance(mount_state, Mapping)
                else hasattr(mount_state, QUEUE_SERVICE_STATE_KEY)
            )
            if has_key:
                return WorkerRunner.resolve_queue_service(mount_app)

        if self._app_obj is not None and getattr(self._app_obj, "state", None) is not None:
            app_state = self._app_obj.state
            has_key = (
                QUEUE_SERVICE_STATE_KEY in app_state
                if isinstance(app_state, Mapping)
                else hasattr(app_state, QUEUE_SERVICE_STATE_KEY)
            )
            if has_key or first_stateful_target is None:
                return WorkerRunner.resolve_queue_service(self._app_obj)

        if first_stateful_target is not None:
            return WorkerRunner.resolve_queue_service(first_stateful_target)

        if self._handlers:
            app_path = os.environ.get("VERTEBRA_APP", "").strip()
            if app_path:
                target_app = import_app(app_path)
                return WorkerRunner.resolve_queue_service(target_app)

        return None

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
    ) -> None:
        batch_len = len(batch)
        self._lame_duck.acquire_request(batch_len)
        try:
            if all_sync_native or native_only:
                raw_items: list[tuple[int, int, Any] | tuple[int, int, Any, bytes]] = []
                append_raw = raw_items.append
                get_spec = compiled_handlers.get
                base_ctx = self._exception_context
                drive_native_enabled = (
                    can_use_drive_native
                    if can_use_drive_native is not None
                    else (
                        not all_sync_native
                        and self._error_handler is None
                        and not base_ctx.has_custom_pipeline
                        and loop_pool.size == 1
                    )
                )
                async_native_items: list[tuple[int, Any, int]] | None = None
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
                            _submit_exception(NotFoundException(), req, base_ctx, Response, submit_response, loop_pool)
                        else:
                            append_raw((req_id, 404, b"not found"))
                        continue
                    route_ctx = spec.exception_context
                    effective_ctx = (
                        base_ctx if route_ctx is None else _resolve_exception_context(base_ctx, None, route_ctx)
                    )
                    if not all_sync_native and spec.is_async:
                        try:
                            coro = spec.invoker(req)
                        except Exception as exc:
                            if raw_items:
                                submit_batch_raw(raw_items)
                                raw_items.clear()
                            _submit_exception(exc, req, effective_ctx, Response, submit_response, loop_pool)
                            continue
                        has_custom_pipeline = effective_ctx.has_custom_pipeline
                        if drive_native_enabled and not has_custom_pipeline:
                            if async_native_items is None:
                                async_native_items = []
                            stub = _AsyncErrorStub(req_id, getattr(req, "method", "-"), getattr(req, "path", "-"))
                            async_native_items.append(
                                (req_id, _guard_native_coro(coro, stub, effective_ctx), spec.status_code)
                            )
                        else:
                            if async_coros is None:
                                async_coros = []
                            err_target = (
                                req
                                if has_custom_pipeline
                                else _AsyncErrorStub(req_id, getattr(req, "method", "-"), getattr(req, "path", "-"))
                            )
                            async_coros.append(
                                _await_async_item(
                                    coro,
                                    req_id,
                                    err_target,
                                    None,
                                    Response,
                                    submit_response,
                                    submit_response_raw,
                                    status_code=spec.status_code,
                                    exception_context=effective_ctx,
                                )
                            )
                        continue
                    try:
                        raw = spec.invoker(req)
                        status = spec.status_code
                        if effective_ctx.before_send and _runs_before_send(raw, Response):
                            _submit_with_before_send(
                                raw, req, req_id, status, effective_ctx, Response, submit_response, loop_pool
                            )
                        elif isinstance(raw, _RAW_BUFFER_TYPES):
                            append_raw((req_id, status, raw))
                        elif isinstance(raw, str):
                            append_raw((req_id, status, raw.encode("utf-8")))
                        elif isinstance(raw, Response):
                            if raw.request_id == 0:
                                raw.request_id = req_id
                            submit_response(raw)
                        elif _is_potential_special_return(raw):
                            if raw_items:
                                submit_batch_raw(raw_items)
                                raw_items.clear()
                            _submit_coerced(
                                raw,
                                req_id,
                                Response,
                                submit_response,
                                submit_response_raw,
                                status_code=status,
                                scheduler=loop_pool,
                            )
                        else:
                            append_raw((req_id, status, encode_json_bytes(raw), _JSON_CONTENT_TYPE_COMPACT))
                    except Exception as exc:
                        if raw_items:
                            submit_batch_raw(raw_items)
                            raw_items.clear()
                        _submit_exception(exc, req, effective_ctx, Response, submit_response, loop_pool)
                if raw_items:
                    submit_batch_raw(raw_items)
                if async_native_items:
                    drive_native_batch(async_native_items, loop_obj=loop_pool.primary_loop)
                if async_coros:
                    _schedule_coros(loop_pool, async_coros)
                return

            if batch_len == 1 and batch[0].handler_id in _RESERVED_HANDLER_IDS:
                self._handle_reserved_request(batch[0], loop_pool)
                return

            if single_root_asgi is not None and isinstance(batch, RequestBatch):
                drive_asgi_batch(
                    single_root_asgi.dispatch_app,
                    batch,
                    loop_obj=loop_pool.primary_loop,
                    root_path="",
                    lifespan_state=single_root_asgi.lifespan_state or None,
                )
                return

            if single_root_rsgi is not None and isinstance(batch, RequestBatch):
                drive_rsgi_batch(
                    single_root_rsgi._target,
                    batch,
                    loop_obj=loop_pool.primary_loop,
                    root_path="",
                    scheme=single_root_rsgi._scheme,
                    server=single_root_rsgi._server,
                    client=single_root_rsgi._client,
                )
                return

            if single_root_wsgi is not None and isinstance(batch, RequestBatch):
                drive_wsgi_batch(
                    single_root_wsgi.app,
                    batch,
                    root_path="",
                )
                return

            partitioned = partition_batch(batch, compiled_handlers, mount_runners)
            dispatch_batch(
                partitioned,
                compiled_handlers,
                mount_runners,
                Response,
                loop_pool,
                async_mode=True,
                mount_lookup=mount_lookup,
                submit=submit_response,
                submit_raw=submit_response_raw,
                error_handler=self._error_handler,
                executor=executor,
                exception_context=self._exception_context,
            )
        finally:
            self._lame_duck.release_request(batch_len)

    def _handle_reserved_request(self, req: Any, loop_pool: EventLoopPool) -> None:
        """Route a reserved-handler request to WebSocket, realtime, or z-page handlers."""
        handler_id = req.handler_id
        if handler_id == _WEBSOCKET_HANDLER_ID:
            self._handle_websocket_request(req, loop_pool)
        elif handler_id == _REALTIME_HANDLER_ID:
            self._handle_realtime_request(req, loop_pool)
        else:
            self._handle_zpage_request(req, loop_pool)

    def _build_asgi_websocket_registry(self, mount_runners: Sequence[tuple[str, Any, str]]) -> AsgiWebSocketRegistry:
        """Construct the worker's ASGI WebSocket bridge registry from active mounts."""
        root_target: AsgiWebSocketTarget | None = None
        mounted_targets: list[tuple[str, AsgiWebSocketTarget]] = []
        for prefix, adapter, proto in mount_runners:
            if proto != "asgi":
                continue
            runner = adapter._runner if isinstance(adapter, _AsgiMountRunner) else adapter
            if not isinstance(runner, AsgiRunner):
                continue
            target = AsgiWebSocketTarget(
                app=runner.dispatch_app,
                root_path=prefix,
                lifespan_state=runner.lifespan_state,
            )
            if prefix == "":
                root_target = target
            else:
                mounted_targets.append((prefix, target))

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
            submit_raw=submit_response_raw,
            submit_rejection=_submit_rejection,
            submit_stream=submit_stream_frame,
        )

    def _handle_websocket_request(self, req: Any, loop_pool: EventLoopPool) -> None:
        """Schedule an ASGI WebSocket bridge operation on the worker's primary event loop."""
        req_id = int(req.request_id)
        bridge = self._ws_bridge
        if bridge is None:
            submit_response_raw(req_id, 404, b"Not Found")
            return
        headers_obj = req.headers
        asgi_headers = (
            headers_obj.asgi_items()
            if hasattr(headers_obj, "asgi_items")
            else [(str(k).lower().encode("latin-1"), str(v).encode("latin-1")) for k, v in headers_obj.items()]
        )
        raw_path = bytes(getattr(req, "raw_path", b"") or b"")
        raw_query = bytes(getattr(req, "raw_query", b"") or b"")
        flags = int(getattr(req, "flags", 0) or 0)
        client_val = getattr(req, "client", None)
        client: tuple[str, int] | None = (str(client_val[0]), int(client_val[1])) if client_val is not None else None
        ws_req = AsgiWebSocketRequest(
            request_id=req_id,
            path=str(req.path or "/"),
            raw_path=raw_path,
            raw_query=raw_query,
            headers=asgi_headers,
            http_version=str(getattr(req, "http_version", "1.1") or "1.1"),
            tls=bool(flags & (1 << 11)),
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

    def _handle_realtime_request(self, req: Any, loop_pool: EventLoopPool) -> None:
        """Schedule a realtime operation from the ingress and reply with its status and records."""
        req_id = int(req.request_id)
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

    def _handle_zpage_request(self, req: Any, loop_pool: EventLoopPool) -> None:
        """Render a diagnostic z-page request without blocking background or remote event loops."""
        req_id = int(getattr(req, "request_id", 0))
        path = str(getattr(req, "path", "") or "").split("?", 1)[0]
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
                if not getattr(loop_pool, "_inline_single", False):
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


def _resolve_configured_interface() -> InterfaceMode:
    """Resolve optional VERTEBRA_INTERFACE override when mount protocol is 'auto'."""
    raw = os.environ.get("VERTEBRA_INTERFACE", "auto").strip().lower()
    if raw == "asgi":
        return "asgi"
    if raw == "rsgi":
        return "rsgi"
    if raw == "wsgi":
        return "wsgi"
    return "auto"


def _log_ws_future_error(future: concurrent.futures.Future[Any]) -> None:
    """Log unexpected exceptions from cross-thread ASGI WebSocket operations."""
    if future.cancelled():
        return
    exc = future.exception()
    if exc is not None:
        logger.error("ASGI WebSocket operation failed", exc_info=exc)
