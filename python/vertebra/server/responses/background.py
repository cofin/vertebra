"""Schedule deferred work and complete responses on the worker event loop."""

import asyncio
import contextvars
import inspect
import logging
import sys
import threading
import types
from collections.abc import Callable, Coroutine, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING, Any, Final, TypeGuard

from vertebra._vertebra import (
    Request,
    Response,
)
from vertebra.framework.exceptions import AsyncErrorStub
from vertebra.server.dispatch.exceptions import ExceptionDispatchContext
from vertebra.server.loops import spawn_loop_task
from vertebra.server.responses.media import to_str_header_pairs
from vertebra.typing import UnsupportedBackendError

if TYPE_CHECKING:
    from vertebra.framework.queues.background import QueuedBackgroundTask
    from vertebra.server.loops import EventLoopPool

__all__ = ("get_worker_executor", "shutdown_worker_executor")
log = logging.getLogger(__name__)
_EXECUTOR_LOCK = threading.Lock()
_NONE_TYPE: Final[type[None]] = type(None)
_COROUTINE_TYPE: Final[type[Any]] = types.CoroutineType

_WORKER_EXECUTOR: ThreadPoolExecutor | None = None


def _is_awaitable_fast(value: Any) -> bool:
    val_type = type(value)
    if val_type is _NONE_TYPE or val_type is Response or val_type is bytes:
        return False
    if val_type is _COROUTINE_TYPE:
        return True
    return inspect.isawaitable(value)


def get_worker_executor(min_workers: int = 32) -> ThreadPoolExecutor:
    """Return the lazily initialized worker-scoped ThreadPoolExecutor."""
    global _WORKER_EXECUTOR
    with _EXECUTOR_LOCK:
        if _WORKER_EXECUTOR is None:
            _WORKER_EXECUTOR = ThreadPoolExecutor(
                max_workers=max(1, min_workers),
                thread_name_prefix="vertebra-worker",
            )
        return _WORKER_EXECUTOR


def shutdown_worker_executor(wait: bool = True) -> None:
    """Atomically clear and shut down the cached worker-scoped ThreadPoolExecutor."""
    global _WORKER_EXECUTOR
    with _EXECUTOR_LOCK:
        pool = _WORKER_EXECUTOR
        _WORKER_EXECUTOR = None
    if pool is not None:
        pool.shutdown(wait=wait)


def schedule_coros(scheduler: "EventLoopPool", coros: list[Coroutine[Any, Any, Any]]) -> None:
    """Schedule coroutines onto an EventLoopPool with a single cross-thread wake."""
    if not coros:
        return
    ctx = contextvars.copy_context()
    ctx.run(scheduler.spawn_batch, coros)


def is_queued_background_task(task: Any) -> TypeGuard["QueuedBackgroundTask"]:
    """Return True when ``task`` is a ``QueuedBackgroundTask`` without eagerly importing queues."""
    bg_mod = sys.modules.get("vertebra.framework.queues.background")
    if bg_mod is None:
        return False
    task_cls = getattr(bg_mod, "QueuedBackgroundTask", None)
    return isinstance(task_cls, type) and isinstance(task, task_cls)


def apply_background_overrides(
    response: Response,
    *,
    status_code: int | None,
    headers: Mapping[str, str] | None,
    request_id: int,
) -> Response:
    """Apply optional ``BackgroundResponse`` status code and header overrides onto a materialized ``Response``."""
    if response.request_id == 0 and request_id:
        response.request_id = request_id
    if status_code is None and not headers:
        return response
    effective_status = status_code if status_code is not None else response.status
    existing = to_str_header_pairs(response.headers)
    if headers:
        override_keys = {k.lower() for k in headers}
        merged = [(k, v) for k, v in existing if k.lower() not in override_keys]
        merged.extend((str(k), str(v)) for k, v in headers.items())
    else:
        if effective_status == response.status:
            return response
        merged = existing
    return Response(
        status=effective_status,
        body=response.body,
        headers=merged or None,
        request_id=response.request_id or request_id,
    )


def run_or_schedule_coro(coro: Coroutine[Any, Any, Any]) -> None:
    """Run ``coro`` inline via ``asyncio.run`` or schedule it onto the active running event loop."""
    ctx = contextvars.copy_context()
    try:
        running_loop = asyncio.get_running_loop()
    except RuntimeError:
        ctx.run(asyncio.run, coro)
        return
    ctx.run(spawn_loop_task, running_loop, coro)


async def _await_coro_discard(awaitable: Any) -> None:
    """Await a generic awaitable and discard its return value."""
    await awaitable


async def _run_awaitable_in_context(awaitable: Any, ctx: contextvars.Context) -> None:
    """Await ``awaitable`` inside a dedicated asyncio Task bound to ``ctx``."""
    try:
        task = asyncio.create_task(_await_coro_discard(awaitable), context=ctx)
    except Exception:
        if inspect.iscoroutine(awaitable):
            awaitable.close()
        raise
    await task


async def run_background_tasks_async(
    tasks: Sequence[Any],
    *,
    context: contextvars.Context | None = None,
) -> None:
    """Execute deferred background callables sequentially after response submission, logging failures."""
    base_ctx = context if context is not None else contextvars.copy_context()
    for task in tasks:
        task_ctx = base_ctx.copy()
        try:
            result = task_ctx.run(task)
            if _is_awaitable_fast(result):
                await _run_awaitable_in_context(result, task_ctx)
        except Exception:
            log.exception("Background task %r failed after response submission", task)


async def _run_background_tail_async(
    first_awaitable: Any,
    first_task: Any,
    remaining_tasks: Sequence[Any],
    *,
    context: contextvars.Context | None = None,
    first_context: contextvars.Context | None = None,
) -> None:
    """Await an in-flight async background task and continue executing remaining deferred tasks sequentially."""
    base_ctx = context if context is not None else contextvars.copy_context()
    initial_ctx = first_context if first_context is not None else base_ctx.copy()
    try:
        await _run_awaitable_in_context(first_awaitable, initial_ctx)
    except Exception:
        log.exception("Background task %r failed after response submission", first_task)
    if remaining_tasks:
        await run_background_tasks_async(remaining_tasks, context=base_ctx)


def run_background_tasks_sync(
    tasks: Sequence[Any],
    *,
    scheduler: "EventLoopPool | None" = None,
    coro_runner: Callable[[Coroutine[Any, Any, Any]], Any] | None = None,
) -> None:
    """Execute deferred background callables after response submission in synchronous dispatch."""
    base_ctx = contextvars.copy_context()
    for idx, task in enumerate(tasks):
        task_ctx = base_ctx.copy()
        try:
            if is_queued_background_task(task):
                try:
                    task_ctx.run(task.run_sync)
                except UnsupportedBackendError:
                    result: Any = task_ctx.run(task)
                else:
                    continue
            else:
                result = task_ctx.run(task)
            if _is_awaitable_fast(result):
                coro = _run_background_tail_async(
                    result,
                    task,
                    tasks[idx + 1 :],
                    context=base_ctx,
                    first_context=task_ctx,
                )
                if coro_runner is not None:
                    base_ctx.run(coro_runner, coro)
                elif scheduler is not None:
                    base_ctx.run(schedule_coros, scheduler, [coro])
                else:
                    base_ctx.run(run_or_schedule_coro, coro)
                return
        except Exception:
            log.exception("Background task %r failed after response submission", task)


async def _notify_direct_submit_tail_async(
    first_awaitable: Any,
    first_hook: Any,
    remaining_hooks: Sequence[Any],
    request: Request | AsyncErrorStub,
    status_code: int,
) -> None:
    """Await an in-flight async ``on_direct_submit`` hook and continue notifying remaining hooks."""
    try:
        await first_awaitable
    except Exception:
        log.exception("on_direct_submit hook %r failed for request %s", first_hook, request.request_id)
    for hook in remaining_hooks:
        on_direct = getattr(hook, "on_direct_submit", None)
        if on_direct is None:
            continue
        try:
            result = on_direct(request, status_code)
            if _is_awaitable_fast(result):
                await result
        except Exception:
            log.exception("on_direct_submit hook %r failed for request %s", hook, request.request_id)


async def notify_direct_submit_async(
    ctx: ExceptionDispatchContext,
    request: Request | AsyncErrorStub,
    status_code: int,
) -> None:
    """Notify ``before_send`` hooks on direct-submit completion, awaiting async hooks cleanly."""
    for hook in ctx.before_send:
        on_direct = getattr(hook, "on_direct_submit", None)
        if on_direct is None:
            continue
        try:
            result = on_direct(request, status_code)
            if _is_awaitable_fast(result):
                await result
        except Exception:
            log.exception("on_direct_submit hook %r failed for request %s", hook, request.request_id)


def notify_direct_submit(
    ctx: ExceptionDispatchContext,
    request: Request | AsyncErrorStub,
    status_code: int,
    *,
    scheduler: "EventLoopPool | None" = None,
    coro_runner: Callable[[Coroutine[Any, Any, Any]], Any] | None = None,
) -> None:
    """Notify ``before_send`` hooks that opt into direct-submit completion cleanup."""
    for idx, hook in enumerate(ctx.before_send):
        on_direct = getattr(hook, "on_direct_submit", None)
        if on_direct is None:
            continue
        try:
            result = on_direct(request, status_code)
            if _is_awaitable_fast(result):
                coro = _notify_direct_submit_tail_async(
                    result,
                    hook,
                    ctx.before_send[idx + 1 :],
                    request,
                    status_code,
                )
                if coro_runner is not None:
                    coro_runner(coro)
                elif scheduler is not None:
                    schedule_coros(scheduler, [coro])
                else:
                    run_or_schedule_coro(coro)
                return
        except Exception:
            log.exception("on_direct_submit hook %r failed for request %s", hook, request.request_id)


def set_status_box(box: list[int], status_code: int) -> None:
    """Update a mutable single-item status box for deferred direct-submit completion."""
    box[0] = status_code


def notify_direct_submit_from_box(
    ctx: ExceptionDispatchContext,
    request: Request | AsyncErrorStub,
    status_box: list[int],
    *,
    scheduler: "EventLoopPool | None" = None,
    coro_runner: Callable[[Coroutine[Any, Any, Any]], Any] | None = None,
) -> None:
    """Invoke ``_notify_direct_submit`` using the final observed status stored in ``status_box``."""
    notify_direct_submit(ctx, request, status_box[0], scheduler=scheduler, coro_runner=coro_runner)


class DirectSubmitCallback:
    """Slotted completion callback forwarding a fixed status to ``before_send`` hooks."""

    __slots__ = ("ctx", "request", "status_code")

    def __init__(
        self,
        ctx: ExceptionDispatchContext,
        request: Request | AsyncErrorStub,
        status_code: int,
    ) -> None:
        self.ctx = ctx
        self.request = request
        self.status_code = status_code

    def __call__(
        self,
        *,
        scheduler: "EventLoopPool | None" = None,
        coro_runner: Callable[[Coroutine[Any, Any, Any]], Any] | None = None,
    ) -> None:
        notify_direct_submit(self.ctx, self.request, self.status_code, scheduler=scheduler, coro_runner=coro_runner)

    async def notify_async(self) -> None:
        """Await ``on_direct_submit`` hooks using the stored status code."""
        await notify_direct_submit_async(self.ctx, self.request, self.status_code)


class DirectSubmitFromBoxCallback:
    """Slotted completion callback reading the final observed status from ``status_box``."""

    __slots__ = ("ctx", "request", "status_box")

    def __init__(
        self,
        ctx: ExceptionDispatchContext,
        request: Request | AsyncErrorStub,
        status_box: list[int],
    ) -> None:
        self.ctx = ctx
        self.request = request
        self.status_box = status_box

    def __call__(
        self,
        *,
        scheduler: "EventLoopPool | None" = None,
        coro_runner: Callable[[Coroutine[Any, Any, Any]], Any] | None = None,
    ) -> None:
        notify_direct_submit(
            self.ctx,
            self.request,
            self.status_box[0],
            scheduler=scheduler,
            coro_runner=coro_runner,
        )

    async def notify_async(self) -> None:
        """Await ``on_direct_submit`` hooks using the final status in ``status_box``."""
        await notify_direct_submit_async(self.ctx, self.request, self.status_box[0])


def invoke_on_complete(
    on_complete: Callable[[], Any] | None,
    *,
    scheduler: "EventLoopPool | None" = None,
) -> None:
    """Invoke an optional completion callback, forwarding ``scheduler`` to direct-submit callbacks."""
    if on_complete is None:
        return
    if isinstance(on_complete, (DirectSubmitCallback, DirectSubmitFromBoxCallback)):
        on_complete(scheduler=scheduler)
        return
    res = on_complete()
    if _is_awaitable_fast(res):
        coro = _await_coro_discard(res)
        if scheduler is not None:
            schedule_coros(scheduler, [coro])
        else:
            run_or_schedule_coro(coro)


async def _invoke_on_complete_async(on_complete: Callable[[], Any]) -> None:
    """Invoke a completion callback asynchronously, awaiting direct-submit callbacks directly."""
    if isinstance(on_complete, (DirectSubmitCallback, DirectSubmitFromBoxCallback)):
        await on_complete.notify_async()
        return
    res = on_complete()
    if _is_awaitable_fast(res):
        await res


async def await_with_completion(coro: Coroutine[Any, Any, Any], on_complete: Callable[[], Any]) -> None:
    """Await a streaming response coroutine and invoke ``on_complete`` when it finishes."""
    try:
        await coro
    finally:
        await _invoke_on_complete_async(on_complete)


async def await_stream_then_background(
    coro: Coroutine[Any, Any, Any],
    on_complete: Callable[[], Any] | None,
    background_tasks: tuple[Any, ...],
) -> None:
    """Await a streaming inner response, invoke completion hooks, then execute deferred background tasks."""
    try:
        await coro
    finally:
        if on_complete is not None:
            await _invoke_on_complete_async(on_complete)
        if background_tasks:
            await run_background_tasks_async(background_tasks)


async def run_after_special_dispatch(
    coro: Coroutine[Any, Any, None],
    bg_tasks: Sequence[Any],
) -> None:
    """Await a special response coroutine and execute trailing background tasks."""
    await coro
    if bg_tasks:
        await run_background_tasks_async(bg_tasks)
