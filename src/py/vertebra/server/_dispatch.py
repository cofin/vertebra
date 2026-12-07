"""Vertebra request batch partitioning and dispatch execution."""

from __future__ import annotations

import asyncio
import contextvars
import dataclasses
import functools
import inspect
from collections.abc import Callable, Coroutine, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING, Any, cast

import msgspec

from vertebra._vertebra import (
    Request,
    RequestBatch,
    Response,
    drive_native_batch,
    submit_batch_raw,
    submit_response,
    submit_response_raw,
)
from vertebra.framework._exceptions import NotFoundException
from vertebra.framework.middleware._pipeline import compile_middleware_chain
from vertebra.server._exception_policy import (
    ExceptionDispatchContext,
    apply_before_send_async,
    handle_exception_async,
    handle_exception_sync,
)
from vertebra.server._handler_spec import HandlerSpec, _coerce_middleware_response
from vertebra.server._responses import (
    _DEFAULT_EXCEPTION_CONTEXT,
    _DIRECT_SUBMIT_TYPES,
    _JSON_CONTENT_TYPE_COMPACT,
    _RAW_BUFFER_TYPES,
    _AsyncErrorStub,
    _await_async_item,
    _coerce_response,
    _direct_submit_status,
    _dispatch_special_return,
    _guard_native_coro,
    _has_custom_not_found,
    _is_potential_special_return,
    _notify_direct_submit,
    _runs_before_send,
    _schedule_coros,
    _submit_coerced,
    _submit_exception,
    _submit_with_before_send,
    get_worker_executor,
    shutdown_worker_executor,
)
from vertebra.utils.serializers import encode_json_bytes

if TYPE_CHECKING:
    from vertebra.framework.middleware._types import MiddlewareCallable, NextHandler
    from vertebra.server._loops import EventLoopPool

__all__ = (
    "BatchDispatchPlan",
    "_compile_worker_middleware_pipeline",
    "_run_worker_middleware_request",
    "_try_submit_native_special_return",
    "dispatch_batch",
    "get_worker_executor",
    "partition_batch",
    "shutdown_worker_executor",
)

_MOUNT_HANDLER_MASK = 0xFFFF_0000_0000_0000
_MOUNT_INDEX_MASK = 0xFFFF
_ZPAGES_HANDLER_ID: int = 0xFFFE_0000_0000_0001
_REALTIME_HANDLER_ID: int = 0xFFFE_0000_0000_0002
_WEBSOCKET_HANDLER_ID: int = 0xFFFE_0000_0000_0003


class BatchDispatchPlan(msgspec.Struct, frozen=True, gc=False):
    """Result of partitioning a batch into dispatch groups."""

    sync_native: list[tuple[int, Request, HandlerSpec]] = msgspec.field(default_factory=list)
    """Inline synchronous native handlers `(batch_index, request, spec)`."""
    sync_thread: list[tuple[int, Request, HandlerSpec]] = msgspec.field(default_factory=list)
    """Thread-pool offloaded synchronous handlers `(batch_index, request, spec)`."""
    async_native: list[tuple[int, Request, HandlerSpec]] = msgspec.field(default_factory=list)
    """Asynchronous native coroutine handlers `(batch_index, request, spec)`."""
    mounts: dict[str, list[tuple[int, Request]]] = msgspec.field(default_factory=dict)
    """Mounted ASGI/RSGI/WSGI sub-application requests keyed by mount path prefix."""
    unmatched: list[tuple[int, Request]] = msgspec.field(default_factory=list)
    """Requests with no matching route or mount `(batch_index, request)`."""


def partition_batch(
    batch: RequestBatch | Sequence[Request],
    handlers: Mapping[int, HandlerSpec],
    mount_runners: Sequence[tuple[str, Any, str]],
) -> BatchDispatchPlan:
    """Classify each request in a batch into sync, threaded sync, async, mount, or unmatched groups."""
    plan = BatchDispatchPlan()
    sync_native = plan.sync_native
    sync_thread = plan.sync_thread
    async_native = plan.async_native
    mounts_map = plan.mounts
    unmatched = plan.unmatched
    get_handler = handlers.get
    mount_count = len(mount_runners)

    for idx, request in enumerate(batch):
        hid = request.handler_id
        spec = get_handler(hid)
        if spec is not None:
            if spec.is_async:
                async_native.append((idx, request, spec))
            elif spec.sync_to_thread:
                sync_thread.append((idx, request, spec))
            else:
                sync_native.append((idx, request, spec))
            continue

        if mount_count and (hid & _MOUNT_HANDLER_MASK) == _MOUNT_HANDLER_MASK:
            mount_idx = hid & _MOUNT_INDEX_MASK
            if mount_idx < mount_count:
                prefix = mount_runners[mount_idx][0]
                mounts_map.setdefault(prefix, []).append((idx, request))
                continue

        unmatched.append((idx, request))

    return plan


def dispatch_batch(
    partitioned: BatchDispatchPlan,
    mount_runners: Sequence[tuple[str, Any, str]],
    scheduler: EventLoopPool | None = None,
    *,
    mount_lookup: dict[str, tuple[Any, str]] | None = None,
    submit: Callable[[Any], None] | None = None,
    submit_raw: Callable[..., None] | None = None,
    executor: ThreadPoolExecutor | None = None,
    exception_context: ExceptionDispatchContext | None = None,
    contexts_premerged: bool = False,
    app_middleware: Sequence[MiddlewareCallable] | None = None,
) -> None:
    """Dispatch a partitioned batch to native handlers and mounts."""
    dispatch_ctx = exception_context if exception_context is not None else _DEFAULT_EXCEPTION_CONTEXT

    active_submit = submit or submit_response
    active_submit_raw = submit_raw if submit_raw is not None else (submit_response_raw if submit is None else None)
    use_native_batch_submit = (submit is None or submit is submit_response) and (
        submit_raw is None or submit_raw is submit_response_raw
    )
    raw_batch: list[tuple[int, int, Any] | tuple[int, int, Any, bytes]] = []

    if app_middleware:
        partitioned = _dispatch_app_middleware_partition(
            partitioned,
            app_middleware=app_middleware,
            scheduler=scheduler,
            dispatch_ctx=dispatch_ctx,
            contexts_premerged=contexts_premerged,
            active_submit=active_submit,
            executor=executor,
        )

    if partitioned.sync_native:
        if use_native_batch_submit:
            append_raw = raw_batch.append
            for _idx, request, spec in partitioned.sync_native:
                req_id = request.request_id
                status = spec.status_code
                route_ctx = spec.exception_context
                effective_ctx = (
                    dispatch_ctx
                    if route_ctx is None
                    else (route_ctx if contexts_premerged else dispatch_ctx.merge_route(route_ctx))
                )
                try:
                    raw = spec.invoker(request)
                    if effective_ctx.before_send and _runs_before_send(raw):
                        _submit_with_before_send(raw, request, req_id, status, effective_ctx, active_submit, scheduler)
                    elif isinstance(raw, _RAW_BUFFER_TYPES):
                        append_raw((req_id, status, raw))
                    elif isinstance(raw, str):
                        append_raw((req_id, status, raw.encode("utf-8")))
                    elif isinstance(raw, Response):
                        if raw.request_id == 0:
                            raw.request_id = req_id
                        active_submit(raw)
                    elif _is_potential_special_return(raw):
                        if raw_batch:
                            submit_batch_raw(raw_batch)
                            raw_batch.clear()
                        direct_complete = (
                            functools.partial(
                                _notify_direct_submit,
                                effective_ctx,
                                request,
                                _direct_submit_status(raw, status),
                            )
                            if effective_ctx.before_send
                            else None
                        )
                        _submit_coerced(
                            raw,
                            req_id,
                            active_submit,
                            active_submit_raw,
                            status_code=status,
                            scheduler=scheduler,
                            on_complete=direct_complete,
                        )
                    else:
                        append_raw((req_id, status, encode_json_bytes(raw), _JSON_CONTENT_TYPE_COMPACT))
                except Exception as exc:
                    _submit_exception(exc, request, effective_ctx, active_submit, scheduler)
        else:
            for _idx, request, spec in partitioned.sync_native:
                req_id = request.request_id
                route_ctx = spec.exception_context
                effective_ctx = (
                    dispatch_ctx
                    if route_ctx is None
                    else (route_ctx if contexts_premerged else dispatch_ctx.merge_route(route_ctx))
                )
                try:
                    raw = spec.invoker(request)
                    if effective_ctx.before_send and _runs_before_send(raw):
                        _submit_with_before_send(
                            raw,
                            request,
                            req_id,
                            spec.status_code,
                            effective_ctx,
                            active_submit,
                            scheduler,
                        )
                    else:
                        direct_complete = (
                            functools.partial(
                                _notify_direct_submit,
                                effective_ctx,
                                request,
                                _direct_submit_status(raw, spec.status_code),
                            )
                            if effective_ctx.before_send
                            else None
                        )
                        _submit_coerced(
                            raw,
                            req_id,
                            active_submit,
                            active_submit_raw,
                            status_code=spec.status_code,
                            scheduler=scheduler,
                            on_complete=direct_complete,
                        )
                except Exception as exc:
                    _submit_exception(exc, request, effective_ctx, active_submit, scheduler)

    if partitioned.sync_thread:
        active_exec = executor or get_worker_executor()
        for _idx, request, spec in partitioned.sync_thread:
            route_ctx = spec.exception_context
            thread_ctx = (
                dispatch_ctx
                if route_ctx is None
                else (route_ctx if contexts_premerged else dispatch_ctx.merge_route(route_ctx))
            )

            def _dispatch_sync_item(
                req: Request = request,
                s: HandlerSpec = spec,
                ctx: ExceptionDispatchContext = thread_ctx,
            ) -> None:
                req_id = req.request_id
                try:
                    raw = s.invoker(req)
                    if ctx.before_send and _runs_before_send(raw):
                        _submit_with_before_send(raw, req, req_id, s.status_code, ctx, active_submit, scheduler)
                    else:
                        direct_complete = (
                            functools.partial(
                                _notify_direct_submit,
                                ctx,
                                req,
                                _direct_submit_status(raw, s.status_code),
                            )
                            if ctx.before_send
                            else None
                        )
                        _submit_coerced(
                            raw,
                            req_id,
                            active_submit,
                            active_submit_raw,
                            status_code=s.status_code,
                            scheduler=scheduler,
                            on_complete=direct_complete,
                        )
                except Exception as exc:
                    _submit_exception(exc, req, ctx, active_submit, scheduler)

            active_exec.submit(_dispatch_sync_item)

    if partitioned.async_native:
        native_eligible = (
            use_native_batch_submit
            and not dispatch_ctx.has_custom_pipeline
            and (scheduler is None or scheduler.size == 1)
        )
        if scheduler is None:
            for _idx, _request, spec in partitioned.async_native:
                route_ctx = spec.exception_context
                effective_ctx = (
                    dispatch_ctx
                    if route_ctx is None
                    else (route_ctx if contexts_premerged else dispatch_ctx.merge_route(route_ctx))
                )
                if not (native_eligible and not effective_ctx.has_custom_pipeline):
                    msg = "dispatch_batch requires an EventLoopPool scheduler for async handlers or RSGI mounts"
                    raise RuntimeError(msg)
        native_items: list[tuple[int, Any, int]] = []
        async_coros: list[Coroutine[Any, Any, None]] = []
        for _idx, request, spec in partitioned.async_native:
            req_id = request.request_id
            route_ctx = spec.exception_context
            effective_ctx = (
                dispatch_ctx
                if route_ctx is None
                else (route_ctx if contexts_premerged else dispatch_ctx.merge_route(route_ctx))
            )
            try:
                coro = spec.invoker(request)
            except Exception as exc:
                _submit_exception(exc, request, effective_ctx, active_submit, scheduler)
                continue
            has_custom_pipeline = effective_ctx.has_custom_pipeline
            if native_eligible and not has_custom_pipeline:
                stub = _AsyncErrorStub(req_id, request.method, request.path)
                native_items.append((req_id, _guard_native_coro(coro, stub, effective_ctx), spec.status_code))
                continue
            err_target: Request | _AsyncErrorStub = (
                request if has_custom_pipeline else _AsyncErrorStub(req_id, request.method, request.path)
            )
            async_coros.append(
                _await_async_item(
                    coro,
                    req_id,
                    err_target,
                    active_submit,
                    active_submit_raw,
                    spec.status_code,
                    exception_context=effective_ctx,
                )
            )
        if native_items:
            if raw_batch:
                submit_batch_raw(raw_batch)
                raw_batch.clear()
            drive_native_batch(
                native_items,
                loop_obj=scheduler.primary_loop if scheduler is not None else None,
            )
        if async_coros:
            if scheduler is None:
                msg = "dispatch_batch requires an EventLoopPool scheduler for async handlers or RSGI mounts"
                raise RuntimeError(msg)
            _schedule_coros(scheduler, async_coros)

    if partitioned.mounts:
        resolved_lookup = mount_lookup or {prefix: (adapter, protocol) for prefix, adapter, protocol in mount_runners}
        for prefix, entries in partitioned.mounts.items():
            adapter, protocol = resolved_lookup[prefix]
            if protocol == "asgi":
                adapter.spawn_batch([req for _idx, req in entries])
            elif protocol == "rsgi":
                if use_native_batch_submit:
                    adapter.spawn_batch(
                        [req for _idx, req in entries],
                        loop=scheduler.next_loop() if scheduler is not None else None,
                    )
                else:
                    if scheduler is None:
                        msg = "dispatch_batch requires an EventLoopPool scheduler for async handlers or RSGI mounts"
                        raise RuntimeError(msg)
                    rsgi_coros: list[Coroutine[Any, Any, None]] = []
                    for _idx, request in entries:

                        async def _dispatch_rsgi_item(
                            req: Request = request,
                            a: Any = adapter,
                        ) -> None:
                            try:
                                raw = await a.run_single(req)
                                _submit_coerced(raw, req.request_id, active_submit, active_submit_raw)
                            except Exception as exc:
                                active_submit(
                                    await handle_exception_async(
                                        exc, req, dispatch_ctx, coerce_response=_coerce_response
                                    )
                                )

                        rsgi_coros.append(_dispatch_rsgi_item())

                    _schedule_coros(scheduler, rsgi_coros)
            elif protocol == "wsgi":
                if use_native_batch_submit:
                    adapter.spawn_batch([req for _idx, req in entries])
                elif executor is not None:
                    for _idx, request in entries:

                        def _dispatch_wsgi_item(req: Any = request, a: Any = adapter) -> None:
                            try:
                                resp = a(req)
                                active_submit(resp)
                            except Exception as exc:
                                active_submit(
                                    handle_exception_sync(exc, req, dispatch_ctx, coerce_response=_coerce_response)
                                )

                        executor.submit(_dispatch_wsgi_item)
                else:
                    for _idx, request in entries:
                        try:
                            resp = adapter(request)
                            active_submit(resp)
                        except Exception as exc:
                            active_submit(
                                handle_exception_sync(exc, request, dispatch_ctx, coerce_response=_coerce_response)
                            )

    if partitioned.unmatched:
        _dispatch_unmatched_items(
            partitioned.unmatched,
            dispatch_ctx=dispatch_ctx,
            use_native_batch_submit=use_native_batch_submit,
            raw_batch=raw_batch,
            active_submit=active_submit,
            active_submit_raw=active_submit_raw,
            scheduler=scheduler,
        )

    if raw_batch:
        submit_batch_raw(raw_batch)


def _dispatch_unmatched_items(
    unmatched: Sequence[tuple[int, Request]],
    *,
    dispatch_ctx: ExceptionDispatchContext,
    use_native_batch_submit: bool,
    raw_batch: list[tuple[int, int, Any] | tuple[int, int, Any, bytes]],
    active_submit: Callable[[Any], None],
    active_submit_raw: Callable[..., None] | None,
    scheduler: EventLoopPool | None,
) -> None:
    if _has_custom_not_found(dispatch_ctx):
        for _idx, request in unmatched:
            _submit_exception(NotFoundException(), request, dispatch_ctx, active_submit, scheduler)
    elif use_native_batch_submit:
        for _idx, request in unmatched:
            raw_batch.append((request.request_id, 404, b"not found"))
    else:
        for _idx, request in unmatched:
            req_id = request.request_id
            if active_submit_raw is not None:
                active_submit_raw(req_id, 404, b"not found")
            else:
                active_submit(Response.error(404, req_id))


def _try_submit_native_special_return(
    raw: Any,
    request_id: int,
    default_status: int = 200,
) -> bool | Coroutine[Any, Any, None]:
    """Handle streaming, Arrow, storage, buffered struct, or tuple native handler returns from drive_native_batch."""
    if isinstance(raw, _DIRECT_SUBMIT_TYPES):
        return _dispatch_special_return(raw, request_id, submit_response, status_code=default_status)
    if isinstance(raw, msgspec.Struct):
        if getattr(type(raw), "to_fastpath_tuple", None) is None:
            return False
    elif dataclasses.is_dataclass(raw):
        return False
    return _dispatch_special_return(raw, request_id, submit_response, status_code=default_status)


def _dispatch_app_middleware_partition(
    partitioned: BatchDispatchPlan,
    *,
    app_middleware: Sequence[MiddlewareCallable],
    scheduler: EventLoopPool | None,
    dispatch_ctx: ExceptionDispatchContext,
    contexts_premerged: bool,
    active_submit: Callable[[Any], None],
    executor: ThreadPoolExecutor | None,
) -> BatchDispatchPlan:
    if scheduler is None:
        msg = "dispatch_batch requires an EventLoopPool scheduler when app_middleware is configured"
        raise RuntimeError(msg)
    mw_coros = _build_middleware_batch_coros(
        partitioned,
        app_middleware=app_middleware,
        dispatch_ctx=dispatch_ctx,
        contexts_premerged=contexts_premerged,
        active_submit=active_submit,
        executor=executor,
    )
    if mw_coros:
        _schedule_coros(scheduler, mw_coros)
    return BatchDispatchPlan(mounts=partitioned.mounts)


def _compile_worker_middleware_pipeline(
    middlewares: Sequence[MiddlewareCallable],
    compiled_handlers: Mapping[int, HandlerSpec],
    base_ctx: ExceptionDispatchContext,
    executor: ThreadPoolExecutor | None,
) -> NextHandler:
    """Compile a worker-wide outer-to-inner middleware pipeline around route dispatch."""
    base_coercer = functools.partial(_coerce_middleware_response, type_encoders=base_ctx.type_encoders)
    get_spec = compiled_handlers.get

    async def _worker_endpoint(request: Request) -> Response:
        spec = get_spec(request.handler_id)
        if spec is None:
            response = cast(
                "Response",
                await handle_exception_async(
                    NotFoundException(),
                    request,
                    base_ctx,
                    coerce_response=base_coercer,
                    run_before_send=False,
                ),
            )
            if base_ctx.before_send:
                response = cast("Response", await apply_before_send_async(response, request, base_ctx.before_send))
            return response

        effective_ctx = spec.exception_context if spec.exception_context is not None else base_ctx
        coercer = functools.partial(_coerce_middleware_response, type_encoders=effective_ctx.type_encoders)
        try:
            if spec.is_async:
                raw = await spec.invoker(request)
            elif spec.sync_to_thread:
                active_exec = executor or get_worker_executor()
                raw = await asyncio.get_running_loop().run_in_executor(
                    active_exec,
                    functools.partial(contextvars.copy_context().run, spec.invoker, request),
                )
            else:
                raw = spec.invoker(request)
            if inspect.isawaitable(raw):
                raw = await raw
            response = _coerce_middleware_response(
                raw,
                request.request_id,
                status_code=spec.status_code,
                type_encoders=effective_ctx.type_encoders,
            )
        except Exception as exc:
            response = cast(
                "Response",
                await handle_exception_async(
                    exc,
                    request,
                    effective_ctx,
                    coerce_response=coercer,
                    run_before_send=False,
                ),
            )
        if effective_ctx.before_send:
            response = cast("Response", await apply_before_send_async(response, request, effective_ctx.before_send))
        return response

    return compile_middleware_chain(middlewares, _worker_endpoint)


async def _run_worker_middleware_request(
    pipeline: NextHandler,
    request: Request,
    base_ctx: ExceptionDispatchContext,
    submit: Callable[[Any], None],
) -> None:
    """Execute one request through the compiled worker middleware pipeline and submit the response."""
    base_coercer = functools.partial(_coerce_middleware_response, type_encoders=base_ctx.type_encoders)
    try:
        response = await pipeline(request)
    except Exception as exc:
        response = cast(
            "Response",
            await handle_exception_async(
                exc,
                request,
                base_ctx,
                coerce_response=base_coercer,
                run_before_send=False,
            ),
        )
    if response.request_id == 0:
        response.request_id = request.request_id
    submit(response)


def _build_middleware_batch_coros(
    partitioned: BatchDispatchPlan,
    *,
    app_middleware: Sequence[MiddlewareCallable],
    dispatch_ctx: ExceptionDispatchContext,
    contexts_premerged: bool,
    active_submit: Callable[[Any], None],
    executor: ThreadPoolExecutor | None,
) -> list[Coroutine[Any, Any, None]]:
    coros: list[Coroutine[Any, Any, None]] = []
    base_coercer = functools.partial(_coerce_middleware_response, type_encoders=dispatch_ctx.type_encoders)

    def _schedule_item(request: Request, spec: HandlerSpec | None) -> None:
        async def _endpoint(req: Request) -> Response:
            if spec is None:
                resp = cast(
                    "Response",
                    await handle_exception_async(
                        NotFoundException(),
                        req,
                        dispatch_ctx,
                        coerce_response=base_coercer,
                        run_before_send=False,
                    ),
                )
                if dispatch_ctx.before_send:
                    resp = cast("Response", await apply_before_send_async(resp, req, dispatch_ctx.before_send))
                return resp
            route_ctx = spec.exception_context
            effective_ctx = (
                dispatch_ctx
                if route_ctx is None
                else (route_ctx if contexts_premerged else dispatch_ctx.merge_route(route_ctx))
            )
            coercer = functools.partial(_coerce_middleware_response, type_encoders=effective_ctx.type_encoders)
            try:
                if spec.is_async:
                    raw = await spec.invoker(req)
                elif spec.sync_to_thread:
                    active_exec = executor or get_worker_executor()
                    raw = await asyncio.get_running_loop().run_in_executor(
                        active_exec,
                        functools.partial(contextvars.copy_context().run, spec.invoker, req),
                    )
                else:
                    raw = spec.invoker(req)
                if inspect.isawaitable(raw):
                    raw = await raw
                resp = _coerce_middleware_response(
                    raw,
                    req.request_id,
                    status_code=spec.status_code,
                    type_encoders=effective_ctx.type_encoders,
                )
            except Exception as exc:
                resp = cast(
                    "Response",
                    await handle_exception_async(
                        exc,
                        req,
                        effective_ctx,
                        coerce_response=coercer,
                        run_before_send=False,
                    ),
                )
            if effective_ctx.before_send:
                resp = cast("Response", await apply_before_send_async(resp, req, effective_ctx.before_send))
            return resp

        pipeline: NextHandler = compile_middleware_chain(app_middleware, _endpoint)
        coros.append(_run_worker_middleware_request(pipeline, request, dispatch_ctx, active_submit))

    for _idx, request, spec in partitioned.sync_native:
        _schedule_item(request, spec)
    for _idx, request, spec in partitioned.sync_thread:
        _schedule_item(request, spec)
    for _idx, request, spec in partitioned.async_native:
        _schedule_item(request, spec)
    for _idx, request in partitioned.unmatched:
        _schedule_item(request, None)
    return coros
