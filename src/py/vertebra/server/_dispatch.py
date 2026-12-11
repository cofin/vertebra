"""Vertebra request batch partitioning and dispatch execution."""

import asyncio
import contextvars
import dataclasses
import functools
import inspect
from collections.abc import Callable, Coroutine, Iterable, Mapping, Sequence
from collections.abc import Set as AbstractSet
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
from vertebra.server._discovery import DiscoveryDocument, find_document
from vertebra.server._exception_policy import (
    ExceptionDispatchContext,
    apply_before_send_async,
    handle_exception_async,
    handle_exception_sync,
)
from vertebra.server._handler_spec import (
    HandlerSpec,
    _coerce_middleware_response,
    _resolve_async_storage_for_middleware,
)
from vertebra.server._responses import (
    _DEFAULT_EXCEPTION_CONTEXT,
    _DIRECT_SUBMIT_TYPES,
    _RAW_BUFFER_TYPES,
    _apply_background_overrides,
    _apply_content_type,
    _AsyncErrorStub,
    _await_async_item,
    _coerce_response,
    _direct_submit_status,
    _dispatch_special_return,
    _has_custom_not_found,
    _is_background_response,
    _is_potential_special_return,
    _make_special_middleware_sentinel,
    _merge_special_response_headers,
    _notify_direct_submit,
    _run_background_tasks_async,
    _runs_before_send,
    _schedule_coros,
    _submit_coerced,
    _submit_exception,
    _submit_with_before_send,
    get_worker_executor,
    shutdown_worker_executor,
)
from vertebra.server._route_matcher import _DISCOVERY_METHODS
from vertebra.utils.serializers import encode_json_bytes

if TYPE_CHECKING:
    from vertebra.framework.middleware._types import MiddlewareCallable, NextHandler
    from vertebra.server._loops import EventLoopPool

__all__ = (
    "BatchDispatchPlan",
    "_compile_worker_middleware_pipeline",
    "_discovery_response",
    "_run_worker_middleware_request",
    "_try_submit_native_special_return",
    "dispatch_batch",
    "get_worker_executor",
    "partition_batch",
    "requests_discovery_document",
    "shutdown_worker_executor",
)

_MOUNT_HANDLER_MASK = 0xFFFF_0000_0000_0000
_MOUNT_INDEX_MASK = 0xFFFF
_ZPAGES_HANDLER_ID: int = 0xFFFE_0000_0000_0001
_REALTIME_HANDLER_ID: int = 0xFFFE_0000_0000_0002
_WEBSOCKET_HANDLER_ID: int = 0xFFFE_0000_0000_0003
_WORKER_MW_SPECIAL: contextvars.ContextVar[list[tuple[Response, Any, int]] | None] = contextvars.ContextVar(
    "_vertebra_worker_mw_special",
    default=None,
)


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
    discovery: list[tuple[int, Request, DiscoveryDocument]] = msgspec.field(default_factory=list)
    """Requests for a root discovery document `(batch_index, request, document)`."""
    unmatched: list[tuple[int, Request]] = msgspec.field(default_factory=list)
    """Requests with no matching route or mount `(batch_index, request)`."""


def requests_discovery_document(
    batch: Iterable[Request], discovery_documents: Mapping[str, DiscoveryDocument], paths: AbstractSet[str]
) -> bool:
    """Return whether any request in ``batch`` asks for a root discovery document whose path is in ``paths``.

    ``GET`` and ``HEAD`` ask for any document at their path. ``OPTIONS`` asks only for a document
    with preflight headers, as in the ingress, so other preflights reach CORS and routing.

    Args:
        batch: Requests the ingress delivered.
        discovery_documents: The root app's live discovery documents keyed by path.
        paths: Root document paths the worker answers because the ingress may not hold them.

    Returns:
        ``True`` when at least one request in ``batch`` is answered by a document, else ``False``.
    """
    return any(
        (document := _requested_document(request, discovery_documents)) is not None and document.path in paths
        for request in batch
    )


def _requested_document(
    request: Request, discovery_documents: Mapping[str, DiscoveryDocument]
) -> DiscoveryDocument | None:
    """Return the document that answers ``request``, or ``None`` when the request continues to routing."""
    method = request.method
    if method not in _DISCOVERY_METHODS:
        return None
    document = find_document(discovery_documents, request.path)
    if document is None or (method == "OPTIONS" and not document.preflight_headers):
        return None
    return document


def partition_batch(
    batch: RequestBatch | Sequence[Request],
    handlers: Mapping[int, HandlerSpec],
    mount_runners: Sequence[tuple[str, Any, str]],
    *,
    discovery_documents: Mapping[str, DiscoveryDocument] | None = None,
) -> BatchDispatchPlan:
    """Classify each request in a batch into sync, threaded sync, async, discovery, mount, or unmatched groups.

    A ``GET`` or ``HEAD`` request that matches no root handler goes to the discovery group when the
    root app holds a document at its path, ahead of any mount, so the root keeps precedence over a
    mounted app publishing the same path. ``OPTIONS`` goes there only when that document has
    preflight headers, as in the ingress. Requests matching a root handler never consult the
    documents.

    Args:
        batch: Requests the ingress delivered.
        handlers: Compiled root handlers keyed by handler ID.
        mount_runners: Top-level ``(prefix, runner, protocol)`` entries in ingress mount order.
        discovery_documents: The root app's live discovery documents keyed by path, or ``None``.

    Returns:
        The dispatch groups for the batch.
    """
    plan = BatchDispatchPlan()
    sync_native = plan.sync_native
    sync_thread = plan.sync_thread
    async_native = plan.async_native
    mounts_map = plan.mounts
    discovery = plan.discovery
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

        if discovery_documents:
            document = _requested_document(request, discovery_documents)
            if document is not None:
                discovery.append((idx, request, document))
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
    scheduler: "EventLoopPool | None" = None,
    *,
    mount_lookup: dict[str, tuple[Any, str]] | None = None,
    submit: Callable[[Any], None] | None = None,
    submit_raw: Callable[..., None] | None = None,
    executor: ThreadPoolExecutor | None = None,
    exception_context: ExceptionDispatchContext | None = None,
    contexts_premerged: bool = False,
    app_middleware: "Sequence[MiddlewareCallable] | None" = None,
    app_middleware_pipeline: "NextHandler | None" = None,
) -> None:
    """Dispatch a partitioned batch to native handlers and mounts."""
    dispatch_ctx = exception_context if exception_context is not None else _DEFAULT_EXCEPTION_CONTEXT

    active_submit = submit or submit_response
    active_submit_raw = submit_raw if submit_raw is not None else (submit_response_raw if submit is None else None)
    use_native_batch_submit = (submit is None or submit is submit_response) and (
        submit_raw is None or submit_raw is submit_response_raw
    )
    raw_batch: list[tuple[int, int, Any] | tuple[int, int, Any, bytes]] = []

    if app_middleware_pipeline is not None or app_middleware:
        partitioned = _dispatch_app_middleware_partition(
            partitioned,
            app_middleware=app_middleware,
            app_middleware_pipeline=app_middleware_pipeline,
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
                    content_type = spec.content_type
                    if effective_ctx.before_send and _runs_before_send(raw):
                        _submit_with_before_send(
                            _apply_content_type(raw, req_id, status, content_type, effective_ctx.type_encoders),
                            request,
                            req_id,
                            status,
                            effective_ctx,
                            active_submit,
                            scheduler,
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
                        encode = content_type.encode
                        body = encode_json_bytes(raw) if encode is None else encode(raw, effective_ctx.type_encoders)
                        append_raw((req_id, status, body, content_type.encoded_header))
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
                    raw = _apply_content_type(
                        spec.invoker(request),
                        req_id,
                        spec.status_code,
                        spec.content_type,
                        effective_ctx.type_encoders,
                    )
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
                    raw = _apply_content_type(s.invoker(req), req_id, s.status_code, s.content_type, ctx.type_encoders)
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
                use_default_native = (
                    native_eligible and not effective_ctx.has_custom_pipeline and not effective_ctx.type_encoders
                )
                if not use_default_native:
                    msg = "dispatch_batch requires an EventLoopPool scheduler for async handlers or RSGI mounts"
                    raise RuntimeError(msg)
        native_items: list[tuple[int, Any, int, Request]] = []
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
            use_default_native = native_eligible and not has_custom_pipeline and not effective_ctx.type_encoders
            if use_default_native:
                native_items.append((req_id, coro, spec.status_code, request))
                continue
            if has_custom_pipeline:
                async_coros.append(
                    _await_async_item(
                        coro,
                        req_id,
                        request,
                        active_submit,
                        active_submit_raw,
                        spec.status_code,
                        exception_context=effective_ctx,
                    )
                )
            elif spec.error_method is not None and spec.error_path is not None:
                async_coros.append(
                    _await_async_item(
                        coro,
                        req_id,
                        None,
                        active_submit,
                        active_submit_raw,
                        spec.status_code,
                        exception_context=effective_ctx,
                        err_method=spec.error_method,
                        err_path=spec.error_path,
                    )
                )
            else:
                async_coros.append(
                    _await_async_item(
                        coro,
                        req_id,
                        _AsyncErrorStub(req_id, request.method, request.path),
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

    if partitioned.discovery:
        _dispatch_discovery_items(partitioned.discovery, dispatch_ctx, active_submit, scheduler)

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
            elif protocol == "vertebra":
                if scheduler is None:
                    msg = "dispatch_batch requires an EventLoopPool scheduler for mounted Vertebra apps"
                    raise RuntimeError(msg)
                _schedule_coros(scheduler, [adapter.run(req, active_submit) for _idx, req in entries])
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


def _dispatch_discovery_items(
    items: Sequence[tuple[int, Request, DiscoveryDocument]],
    dispatch_ctx: ExceptionDispatchContext,
    submit: Callable[[Any], None],
    scheduler: "EventLoopPool | None",
) -> None:
    """Answer each request with its root discovery document, running the root's ``before_send`` hooks."""
    for _idx, request, document in items:
        response = _discovery_response(document, request)
        if dispatch_ctx.before_send:
            _submit_with_before_send(
                response, request, request.request_id, response.status, dispatch_ctx, submit, scheduler
            )
        else:
            submit(response)


def _discovery_response(document: DiscoveryDocument, request: Request) -> Response:
    """Build the response ``document`` gives ``request``, honouring ``If-None-Match``.

    Args:
        document: Discovery document that answers ``request``.
        request: Request asking for the document.

    Returns:
        The document's status, headers, and body, carrying the request ID.
    """
    status, headers, body = document.response(request.method, request.headers.get("if-none-match") or "")
    return Response(status=status, body=body, headers=list(headers.items()), request_id=request.request_id)


def _dispatch_unmatched_items(
    unmatched: Sequence[tuple[int, Request]],
    *,
    dispatch_ctx: ExceptionDispatchContext,
    use_native_batch_submit: bool,
    raw_batch: list[tuple[int, int, Any] | tuple[int, int, Any, bytes]],
    active_submit: Callable[[Any], None],
    active_submit_raw: Callable[..., None] | None,
    scheduler: "EventLoopPool | None",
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


_WORKER_MW_BG_TASKS: contextvars.ContextVar[list[Any] | None] = contextvars.ContextVar(
    "_vertebra_worker_mw_bg_tasks",
    default=None,
)


def _try_submit_native_special_return(
    raw: Any,
    request_id: int,
    default_status: int = 200,
) -> bool | Coroutine[Any, Any, None]:
    """Handle streaming, Arrow, storage, background, buffered struct, or tuple returns from drive_native_batch."""
    if _is_background_response(raw):
        return _dispatch_special_return(raw, request_id, submit_response, status_code=default_status)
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
    app_middleware: "Sequence[MiddlewareCallable] | None" = None,
    app_middleware_pipeline: "NextHandler | None" = None,
    scheduler: "EventLoopPool | None",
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
        app_middleware_pipeline=app_middleware_pipeline,
        dispatch_ctx=dispatch_ctx,
        contexts_premerged=contexts_premerged,
        active_submit=active_submit,
        executor=executor,
    )
    if mw_coros:
        _schedule_coros(scheduler, mw_coros)
    return BatchDispatchPlan(mounts=partitioned.mounts, discovery=partitioned.discovery)


def _compile_worker_middleware_pipeline(
    middlewares: "Sequence[MiddlewareCallable]",
    compiled_handlers: Mapping[int, HandlerSpec],
    base_ctx: ExceptionDispatchContext,
    executor: ThreadPoolExecutor | None,
    *,
    contexts_premerged: bool = True,
) -> "NextHandler":
    """Compile a worker-wide outer-to-inner middleware pipeline around route dispatch."""
    get_spec = compiled_handlers.get

    async def _worker_endpoint(request: Request) -> Response:
        bg_tasks = _WORKER_MW_BG_TASKS.get()
        spec = get_spec(request.handler_id)
        if spec is None:
            base_coercer = functools.partial(
                _coerce_middleware_response,
                type_encoders=base_ctx.type_encoders,
                background_tasks=bg_tasks,
            )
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

        route_ctx = spec.exception_context
        effective_ctx = (
            base_ctx if route_ctx is None else (route_ctx if contexts_premerged else base_ctx.merge_route(route_ctx))
        )
        coercer = functools.partial(
            _coerce_middleware_response,
            type_encoders=effective_ctx.type_encoders,
            background_tasks=bg_tasks,
        )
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
            raw = _apply_content_type(
                raw,
                request.request_id,
                spec.status_code,
                spec.content_type,
                effective_ctx.type_encoders,
            )
            raw = await _resolve_async_storage_for_middleware(raw, request.request_id, background_tasks=bg_tasks)
            special_slot = _WORKER_MW_SPECIAL.get()
            sentinel: Response | None = None
            if special_slot is not None:
                candidate = raw
                eff_status = spec.status_code
                bg_headers: Any = None
                if _is_background_response(raw):
                    candidate = raw.content
                    if raw.status_code is not None:
                        eff_status = raw.status_code
                    bg_headers = raw.headers
                sentinel = _make_special_middleware_sentinel(candidate, request.request_id, status_code=eff_status)
                if sentinel is not None:
                    if _is_background_response(raw) and bg_tasks is not None:
                        bg_tasks.extend(raw.iter_tasks())
                    if bg_headers:
                        sentinel = _apply_background_overrides(
                            sentinel,
                            status_code=eff_status,
                            headers=bg_headers,
                            request_id=request.request_id,
                        )
                    special_slot.append((sentinel, candidate, eff_status))
            if sentinel is not None:
                response = sentinel
            else:
                response = _coerce_middleware_response(
                    raw,
                    request.request_id,
                    status_code=spec.status_code,
                    type_encoders=effective_ctx.type_encoders,
                    background_tasks=bg_tasks,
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
    pipeline: "NextHandler",
    request: Request,
    base_ctx: ExceptionDispatchContext,
    submit: Callable[[Any], None],
) -> None:
    """Execute one request through the compiled worker middleware pipeline, submit, then run background tasks."""
    bg_tasks: list[Any] = []
    special_slot: list[tuple[Response, Any, int]] = []
    base_coercer = functools.partial(
        _coerce_middleware_response,
        type_encoders=base_ctx.type_encoders,
        background_tasks=bg_tasks,
    )
    token = _WORKER_MW_BG_TASKS.set(bg_tasks)
    special_token = _WORKER_MW_SPECIAL.set(special_slot)
    try:
        try:
            response: Any = await pipeline(request)
        except Exception as exc:
            bg_tasks.clear()
            special_slot.clear()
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
            if base_ctx.before_send:
                response = cast("Response", await apply_before_send_async(response, request, base_ctx.before_send))
        if special_slot and response is special_slot[-1][0]:
            sentinel_resp, special_raw, _ = special_slot[-1]
            merged = _merge_special_response_headers(
                special_raw,
                status_code=sentinel_resp.status,
                extra_headers=list(sentinel_resp.headers),
            )
            dispatched = _dispatch_special_return(
                merged,
                request.request_id,
                submit,
                status_code=sentinel_resp.status,
            )
            if inspect.iscoroutine(dispatched):
                await dispatched
            if bg_tasks:
                await _run_background_tasks_async(bg_tasks)
            return
        if _is_background_response(response):
            response = _coerce_middleware_response(
                response,
                request.request_id,
                type_encoders=base_ctx.type_encoders,
                background_tasks=bg_tasks,
            )
    finally:
        _WORKER_MW_SPECIAL.reset(special_token)
        _WORKER_MW_BG_TASKS.reset(token)
    if response.request_id == 0:
        response.request_id = request.request_id
    submit(response)
    if bg_tasks:
        await _run_background_tasks_async(bg_tasks)


def _build_middleware_batch_coros(
    partitioned: BatchDispatchPlan,
    *,
    app_middleware: "Sequence[MiddlewareCallable] | None" = None,
    app_middleware_pipeline: "NextHandler | None" = None,
    dispatch_ctx: ExceptionDispatchContext,
    contexts_premerged: bool,
    active_submit: Callable[[Any], None],
    executor: ThreadPoolExecutor | None,
) -> list[Coroutine[Any, Any, None]]:
    requests: list[Request] = []
    if app_middleware_pipeline is not None:
        for group in (partitioned.sync_native, partitioned.sync_thread, partitioned.async_native):
            for _idx, request, _spec in group:
                requests.append(request)
        for _idx, request in partitioned.unmatched:
            requests.append(request)
        if not requests:
            return []
        return [
            _run_worker_middleware_request(app_middleware_pipeline, request, dispatch_ctx, active_submit)
            for request in requests
        ]
    if not app_middleware:
        return []
    batch_handlers: dict[int, HandlerSpec] = {}
    for group in (partitioned.sync_native, partitioned.sync_thread, partitioned.async_native):
        for _idx, request, spec in group:
            batch_handlers[request.handler_id] = spec
            requests.append(request)
    for _idx, request in partitioned.unmatched:
        requests.append(request)
    if not requests:
        return []
    pipeline = _compile_worker_middleware_pipeline(
        app_middleware,
        batch_handlers,
        dispatch_ctx,
        executor,
        contexts_premerged=contexts_premerged,
    )
    return [_run_worker_middleware_request(pipeline, request, dispatch_ctx, active_submit) for request in requests]
