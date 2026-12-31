"""Vertebra request batch partitioning and dispatch execution."""

import asyncio
import contextvars
import functools
import inspect
import types
from collections.abc import Callable, Coroutine, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING, Annotated, Any, Union, cast, get_args, get_origin, get_type_hints

import msgspec

from vertebra._vertebra import (
    DISCOVERY_HANDLER_ID,
    Request,
    RequestBatch,
    Response,
    drive_native_batch,
    normalize_request_path,
    submit_batch_raw,
)
from vertebra.framework.app import FlattenedMountRoute, MountAncestor, State, Vertebra
from vertebra.framework.exceptions import AsyncErrorStub, NotFoundException
from vertebra.framework.middleware.pipeline import compile_middleware_chain
from vertebra.server.discovery import DiscoveryDocument, find_document
from vertebra.server.dispatch.exceptions import (
    ExceptionDispatchContext,
    apply_before_send_async,
    apply_direct_before_send_async,
    apply_observation_before_send_sync,
    handle_exception_async,
)
from vertebra.server.dispatch.handlers import (
    HandlerSpec,
    clone_request_for_path,
    compile_handler_spec,
    is_middleware_awaitable,
    is_server_exception,
    needs_storage_resolution,
    resolve_async_storage_for_middleware,
    resolve_bound_route,
)
from vertebra.server.offload import register_middleware_stream_response
from vertebra.server.responses import (
    PendingStream,
    ResponseContentType,
    get_worker_executor,
    shutdown_worker_executor,
    submit_response,
    submit_response_raw,
)
from vertebra.server.responses.background import (
    DirectSubmitFromBoxCallback,
    notify_direct_submit_async,
    run_background_tasks_async,
    schedule_coros,
    set_status_box,
)
from vertebra.server.responses.coercion import (
    DEFAULT_EXCEPTION_CONTEXT,
    await_async_item,
    coerce_middleware_response,
    direct_submit_status,
    dispatch_special_return,
    dispatch_sync_native_result,
    has_custom_not_found,
    observe_native_coro,
    runs_before_send,
    submit_coerced,
    submit_exception,
    submit_with_before_send,
)
from vertebra.server.responses.media import DEFAULT_CONTENT_TYPE, apply_content_type, is_background_response
from vertebra.server.responses.media import DIRECT_SUBMIT_TYPES as DIRECT_SUBMIT_TYPES
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.type_guards import unwrap_type_alias

if TYPE_CHECKING:
    from vertebra.framework.middleware.pipeline import MiddlewareCallable, NextHandler
    from vertebra.server.loops import EventLoopPool

__all__ = (
    "BatchDispatchPlan",
    "compile_flattened_mount_spec",
    "dispatch_batch",
    "get_worker_executor",
    "partition_batch",
    "register_middleware_stream_response",
    "shutdown_worker_executor",
    "split_mount_prefix_as_sent",
    "strip_mount_prefix",
)

_DISCOVERY_METHODS: frozenset[str] = frozenset({"GET", "HEAD", "OPTIONS"})
_REBIND_PARAM_NAMES: frozenset[str] = frozenset({"request", "app", "state"})
_REBIND_ANNOTATION_TYPES: tuple[type, ...] = (Request, Vertebra, State)
_MOUNT_HANDLER_MASK = 0xFFFF_0000_0000_0000
_MOUNT_INDEX_MASK = 0xFFFF
ZPAGES_HANDLER_ID: int = 0xFFFE_0000_0000_0001
REALTIME_HANDLER_ID: int = 0xFFFE_0000_0000_0002
WEBSOCKET_HANDLER_ID: int = 0xFFFE_0000_0000_0003
WEBTRANSPORT_HANDLER_ID: int = 0xFFFE_0000_0000_0005


class BatchDispatchPlan(msgspec.Struct, frozen=True):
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


def _requested_document(
    request: Request, discovery_documents: Mapping[str, DiscoveryDocument]
) -> DiscoveryDocument | None:
    """Return the document that answers ``request``, or ``None`` when the request continues to routing."""
    method = request.method
    if method not in _DISCOVERY_METHODS:
        return None
    document = find_document(discovery_documents, normalize_request_path(request.path))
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

    Requests stamped with ``DISCOVERY_HANDLER_ID`` consult ``discovery_documents`` using the
    normalized path and fall into ``unmatched`` when absent. A ``GET`` or ``HEAD`` request that
    matches no root handler goes to the discovery group when the root app holds a document at its
    path, ahead of any mount, so the root keeps precedence over a mounted app publishing the same
    path. ``OPTIONS`` goes there only when that document has preflight headers, as in the ingress.
    Requests matching a root handler never consult the documents.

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
        if hid == DISCOVERY_HANDLER_ID:
            document = _requested_document(request, discovery_documents) if discovery_documents else None
            if document is not None:
                discovery.append((idx, request, document))
            else:
                unmatched.append((idx, request))
            continue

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


def _dispatch_sync_item(
    req: Request,
    s: HandlerSpec,
    ctx: ExceptionDispatchContext,
    scheduler: "EventLoopPool | None",
) -> None:
    """Execute one thread-offloaded synchronous handler and submit its response."""
    req_id = req.request_id
    try:
        raw = apply_content_type(s.invoker(req), req_id, s.status_code, s.content_type, ctx.type_encoders)
        if ctx.before_send and runs_before_send(raw):
            submit_with_before_send(raw, req, req_id, s.status_code, ctx, submit_response, scheduler)
        else:
            if ctx.before_send:
                status_box = [direct_submit_status(raw, s.status_code)]
                direct_complete: Callable[[], None] | None = DirectSubmitFromBoxCallback(
                    ctx,
                    req,
                    status_box,
                )
                on_status: Callable[[int], None] | None = functools.partial(set_status_box, status_box)
                before_send_ctx: ExceptionDispatchContext | None = ctx
                hook_req: Request | None = req
            else:
                direct_complete = None
                on_status = None
                before_send_ctx = None
                hook_req = None
            submit_coerced(
                raw,
                req_id,
                submit_response,
                submit_response_raw,
                status_code=s.status_code,
                type_encoders=ctx.type_encoders,
                scheduler=scheduler,
                on_complete=direct_complete,
                before_send_ctx=before_send_ctx,
                request=hook_req,
                on_status=on_status,
            )
    except Exception as exc:
        submit_exception(exc, req, ctx, submit_response, scheduler)


def dispatch_sync_native_batch(
    batch: RequestBatch | Sequence[Request],
    handlers: Mapping[int, HandlerSpec],
    scheduler: "EventLoopPool | None" = None,
    *,
    exception_context: ExceptionDispatchContext | None = None,
    contexts_premerged: bool = False,
) -> bool:
    """Dispatch a batch inline when every request hits a sync-native handler.

    Returns ``False`` without executing any handler when any request requires
    async dispatch, thread offload, discovery, mount routing, or 404 handling.
    """
    get_handler = handlers.get
    resolved: list[tuple[Request, HandlerSpec]] = []
    append_resolved = resolved.append
    for request in batch:
        hid = request.handler_id
        if hid == DISCOVERY_HANDLER_ID:
            return False
        spec = get_handler(hid)
        if spec is None or spec.is_async or spec.sync_to_thread:
            return False
        append_resolved((request, spec))
    dispatch_ctx = exception_context if exception_context is not None else DEFAULT_EXCEPTION_CONTEXT
    raw_batch: list[tuple[int, int, Any] | tuple[int, int, Any, bytes]] = []
    submit = submit_response
    submit_raw = submit_response_raw
    submit_batch = submit_batch_raw
    dispatch_sync = dispatch_sync_native_result
    for request, spec in resolved:
        route_ctx = spec.exception_context
        effective_ctx = (
            dispatch_ctx
            if route_ctx is None
            else (route_ctx if contexts_premerged else dispatch_ctx.merge_route(route_ctx))
        )
        try:
            raw = spec.invoker(request)
            dispatch_sync(
                raw,
                request,
                request.request_id,
                spec.status_code,
                spec.content_type,
                effective_ctx,
                raw_batch,
                scheduler,
                submit=submit,
                submit_raw=submit_raw,
                submit_batch=submit_batch,
            )
        except Exception as exc:
            if raw_batch:
                submit_batch(raw_batch)
                raw_batch.clear()
            submit_exception(exc, request, effective_ctx, submit, scheduler)
    if raw_batch:
        submit_batch(raw_batch)
    return True


def dispatch_batch(
    partitioned: BatchDispatchPlan,
    mount_runners: Sequence[tuple[str, Any, str]],
    scheduler: "EventLoopPool | None" = None,
    *,
    mount_lookup: dict[str, tuple[Any, str]] | None = None,
    executor: ThreadPoolExecutor | None = None,
    exception_context: ExceptionDispatchContext | None = None,
    contexts_premerged: bool = False,
    app_middleware: "Sequence[MiddlewareCallable] | None" = None,
    app_middleware_pipeline: "NextHandler | None" = None,
) -> None:
    """Dispatch a partitioned batch to native handlers and mounts."""
    dispatch_ctx = exception_context if exception_context is not None else DEFAULT_EXCEPTION_CONTEXT

    raw_batch: list[tuple[int, int, Any] | tuple[int, int, Any, bytes]] = []

    if app_middleware_pipeline is not None or app_middleware:
        partitioned = _dispatch_app_middleware_partition(
            partitioned,
            app_middleware=app_middleware,
            app_middleware_pipeline=app_middleware_pipeline,
            scheduler=scheduler,
            dispatch_ctx=dispatch_ctx,
            contexts_premerged=contexts_premerged,
            executor=executor,
        )

    if partitioned.sync_native:
        submit = submit_response
        submit_raw = submit_response_raw
        submit_batch = submit_batch_raw
        dispatch_sync = dispatch_sync_native_result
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
                dispatch_sync(
                    raw,
                    request,
                    req_id,
                    spec.status_code,
                    spec.content_type,
                    effective_ctx,
                    raw_batch,
                    scheduler,
                    submit=submit,
                    submit_raw=submit_raw,
                    submit_batch=submit_batch,
                )
            except Exception as exc:
                if raw_batch:
                    submit_batch(raw_batch)
                    raw_batch.clear()
                submit_exception(exc, request, effective_ctx, submit, scheduler)

    if partitioned.sync_thread:
        active_exec = executor or get_worker_executor()
        submit_thread = active_exec.submit
        for _idx, request, spec in partitioned.sync_thread:
            route_ctx = spec.exception_context
            thread_ctx = (
                dispatch_ctx
                if route_ctx is None
                else (route_ctx if contexts_premerged else dispatch_ctx.merge_route(route_ctx))
            )
            submit_thread(_dispatch_sync_item, request, spec, thread_ctx, scheduler)

    if partitioned.async_native:
        native_eligible = (
            not dispatch_ctx.has_custom_pipeline
            and not dispatch_ctx.has_header_emitting_observation_before_send
            and (scheduler is None or scheduler.size == 1)
        )
        precomputed_async: list[tuple[Request, HandlerSpec, ExceptionDispatchContext, bool]] | None = None
        if scheduler is None:
            precomputed_async = []
            for _idx, request, spec in partitioned.async_native:
                route_ctx = spec.exception_context
                effective_ctx = (
                    dispatch_ctx
                    if route_ctx is None
                    else (route_ctx if contexts_premerged else dispatch_ctx.merge_route(route_ctx))
                )
                use_default_native = (
                    native_eligible
                    and not effective_ctx.has_custom_pipeline
                    and not effective_ctx.has_header_emitting_observation_before_send
                    and not effective_ctx.type_encoders
                )
                if not use_default_native:
                    msg = "dispatch_batch requires an EventLoopPool scheduler for async handlers or RSGI mounts"
                    raise RuntimeError(msg)
                precomputed_async.append((request, spec, effective_ctx, use_default_native))
        native_items: list[
            tuple[int, Any, int, Request] | tuple[int, Any, int, Request, bytes | None, ResponseContentType]
        ] = []
        async_coros: list[Coroutine[Any, Any, None]] = []
        if precomputed_async is not None:
            for request, spec, effective_ctx, use_default_native in precomputed_async:
                req_id = request.request_id
                try:
                    coro = spec.invoker(request)
                except Exception as exc:
                    submit_exception(exc, request, effective_ctx, submit_response, scheduler)
                    continue
                if use_default_native:
                    if effective_ctx.observation_before_send:
                        coro = observe_native_coro(
                            coro, request, spec.status_code, effective_ctx.observation_before_send
                        )
                    native_items.append(
                        make_native_async_item(req_id, coro, spec.status_code, request, spec.content_type)
                    )
                    continue
                async_coros.append(
                    make_async_item_coro(
                        coro,
                        req_id,
                        request,
                        spec,
                        effective_ctx,
                        submit=submit_response,
                        submit_raw=submit_response_raw,
                    )
                )
        else:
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
                    submit_exception(exc, request, effective_ctx, submit_response, scheduler)
                    continue
                use_default_native = (
                    native_eligible
                    and not effective_ctx.has_custom_pipeline
                    and not effective_ctx.has_header_emitting_observation_before_send
                    and not effective_ctx.type_encoders
                )
                if use_default_native:
                    if effective_ctx.observation_before_send:
                        coro = observe_native_coro(
                            coro, request, spec.status_code, effective_ctx.observation_before_send
                        )
                    native_items.append(
                        make_native_async_item(req_id, coro, spec.status_code, request, spec.content_type)
                    )
                    continue
                async_coros.append(
                    make_async_item_coro(
                        coro,
                        req_id,
                        request,
                        spec,
                        effective_ctx,
                        submit=submit_response,
                        submit_raw=submit_response_raw,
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
            schedule_coros(scheduler, async_coros)

    if partitioned.discovery:
        _dispatch_discovery_items(partitioned.discovery, dispatch_ctx, submit_response, scheduler)

    if partitioned.mounts:
        resolved_lookup = mount_lookup or {prefix: (adapter, protocol) for prefix, adapter, protocol in mount_runners}
        for prefix, entries in partitioned.mounts.items():
            adapter, protocol = resolved_lookup[prefix]
            if protocol == "asgi":
                adapter.spawn_batch([req for _idx, req in entries])
            elif protocol == "rsgi":
                adapter.spawn_batch(
                    [req for _idx, req in entries],
                    loop=scheduler.next_loop() if scheduler is not None else None,
                )
            elif protocol == "vertebra":
                if scheduler is None:
                    msg = "dispatch_batch requires an EventLoopPool scheduler for mounted Vertebra apps"
                    raise RuntimeError(msg)
                schedule_coros(scheduler, [adapter.run(req, submit_response) for _idx, req in entries])
            elif protocol == "wsgi":
                adapter.spawn_batch([req for _idx, req in entries])

    if partitioned.unmatched:
        _dispatch_unmatched_items(
            partitioned.unmatched,
            dispatch_ctx=dispatch_ctx,
            raw_batch=raw_batch,
            scheduler=scheduler,
        )

    if raw_batch:
        submit_batch_raw(raw_batch)


def make_native_async_item(
    req_id: int,
    coro: Any,
    status_code: int,
    request: Request,
    content_type: ResponseContentType,
) -> tuple[int, Any, int, Request] | tuple[int, Any, int, Request, bytes | None, ResponseContentType]:
    """Build the compact 4-tuple or content-typed 6-tuple handed to ``drive_native_batch``."""
    raw_header = content_type.raw_header
    if raw_header is not None or content_type.encode is not None:
        return (req_id, coro, status_code, request, raw_header, content_type)
    return (req_id, coro, status_code, request)


def make_async_item_coro(
    coro: Coroutine[Any, Any, Any],
    req_id: int,
    request: Request,
    spec: HandlerSpec,
    effective_ctx: ExceptionDispatchContext,
    *,
    submit: Callable[[Any], None] = submit_response,
    submit_raw: Callable[..., None] = submit_response_raw,
) -> Coroutine[Any, Any, None]:
    """Build an ``_await_async_item`` coroutine carrying the full ``Request`` when hooks need it."""
    if effective_ctx.has_custom_pipeline or effective_ctx.has_observation_before_send:
        return await_async_item(
            coro,
            req_id,
            request,
            submit,
            submit_raw,
            status_code=spec.status_code,
            exception_context=effective_ctx,
            content_type=spec.content_type,
        )
    if spec.error_method is not None and spec.error_path is not None:
        return await_async_item(
            coro,
            req_id,
            None,
            submit,
            submit_raw,
            status_code=spec.status_code,
            exception_context=effective_ctx,
            err_method=spec.error_method,
            err_path=spec.error_path,
            content_type=spec.content_type,
        )
    return await_async_item(
        coro,
        req_id,
        AsyncErrorStub(req_id, request.method, request.path),
        submit,
        submit_raw,
        status_code=spec.status_code,
        exception_context=effective_ctx,
        content_type=spec.content_type,
    )


def _dispatch_discovery_items(
    items: Sequence[tuple[int, Request, DiscoveryDocument]],
    dispatch_ctx: ExceptionDispatchContext,
    submit: Callable[[Any], None],
    scheduler: "EventLoopPool | None",
) -> None:
    """Answer each request with its root discovery document, running the root's ``before_send`` hooks."""
    for _idx, request, document in items:
        response = discovery_response(document, request)
        if dispatch_ctx.before_send:
            submit_with_before_send(
                response, request, request.request_id, response.status, dispatch_ctx, submit, scheduler
            )
        else:
            submit(response)


def discovery_response(document: DiscoveryDocument, request: Request) -> Response:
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
    raw_batch: list[tuple[int, int, Any] | tuple[int, int, Any, bytes]],
    scheduler: "EventLoopPool | None",
) -> None:
    if has_custom_not_found(dispatch_ctx):
        for _idx, request in unmatched:
            submit_exception(NotFoundException(), request, dispatch_ctx, submit_response, scheduler)
    elif dispatch_ctx.has_observation_before_send:
        obs_hooks = dispatch_ctx.observation_before_send
        for _idx, request in unmatched:
            obs_headers = apply_observation_before_send_sync(request, 404, obs_hooks)
            raw_batch.append(
                (request.request_id, 404, b"not found", obs_headers)
                if obs_headers
                else (request.request_id, 404, b"not found")
            )
    else:
        for _idx, request in unmatched:
            raw_batch.append((request.request_id, 404, b"not found"))


def _dispatch_app_middleware_partition(
    partitioned: BatchDispatchPlan,
    *,
    app_middleware: "Sequence[MiddlewareCallable] | None" = None,
    app_middleware_pipeline: "NextHandler | None" = None,
    scheduler: "EventLoopPool | None",
    dispatch_ctx: ExceptionDispatchContext,
    contexts_premerged: bool,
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
        executor=executor,
    )
    if mw_coros:
        schedule_coros(scheduler, mw_coros)
    return BatchDispatchPlan(mounts=partitioned.mounts, discovery=partitioned.discovery)


def compile_worker_middleware_pipeline(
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
        pending = PendingStream.current()
        bg_tasks = pending.background_tasks if pending is not None else None
        spec = get_spec(request.handler_id)
        if spec is None:
            base_coercer = functools.partial(
                coerce_middleware_response,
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
        checkpoint = pending.checkpoint() if pending is not None else 0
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
            if is_middleware_awaitable(raw):
                raw = await raw
            raw = apply_content_type(
                raw,
                request.request_id,
                spec.status_code,
                spec.content_type,
                effective_ctx.type_encoders,
            )
            if needs_storage_resolution(raw):
                raw = await resolve_async_storage_for_middleware(raw, request.request_id, background_tasks=bg_tasks)
            sentinel = (
                pending.register_special(raw, request.request_id, status_code=spec.status_code)
                if pending is not None
                else None
            )
            if sentinel is not None:
                response = sentinel
            else:
                response = coerce_middleware_response(
                    raw,
                    request.request_id,
                    status_code=spec.status_code,
                    type_encoders=effective_ctx.type_encoders,
                    background_tasks=bg_tasks,
                )
        except Exception as exc:
            if pending is not None:
                await pending.abandon(since=checkpoint, status_code=500)
            response = cast(
                "Response",
                await handle_exception_async(
                    exc,
                    request,
                    effective_ctx,
                    coerce_response=functools.partial(
                        coerce_middleware_response,
                        type_encoders=effective_ctx.type_encoders,
                        background_tasks=bg_tasks,
                    ),
                    run_before_send=False,
                ),
            )
        if pending is not None and pending.matches(response, since=checkpoint):
            if effective_ctx.before_send:
                response = cast(
                    "Response",
                    await apply_direct_before_send_async(response, request, effective_ctx.before_send),
                )
                pending.record_hook_context(effective_ctx, request, since=checkpoint)
            pending.ensure_marker(response, since=checkpoint)
        elif effective_ctx.before_send:
            response = cast("Response", await apply_before_send_async(response, request, effective_ctx.before_send))
        return response

    return compile_middleware_chain(middlewares, _worker_endpoint)


async def run_worker_middleware_request(
    pipeline: "NextHandler",
    request: Request,
    base_ctx: ExceptionDispatchContext,
    submit: Callable[[Any], None],
) -> None:
    """Execute one request through the compiled worker middleware pipeline, submit, then run background tasks."""
    pending = PendingStream()
    abandoned_status = 500
    with pending.activate():
        try:
            try:
                raw_response: Any = await pipeline(request)
            except Exception as exc:
                pending.clear_background_tasks()
                abandoned = await pending.close_streams()
                raw_response = cast(
                    "Response",
                    await handle_exception_async(
                        exc,
                        request,
                        base_ctx,
                        coerce_response=functools.partial(
                            coerce_middleware_response,
                            type_encoders=base_ctx.type_encoders,
                            background_tasks=pending.background_tasks,
                        ),
                        run_before_send=False,
                    ),
                )
                if base_ctx.before_send:
                    raw_response = cast(
                        "Response",
                        await apply_before_send_async(raw_response, request, base_ctx.before_send),
                    )
                if abandoned:
                    await pending.finalize_hooks(
                        abandoned,
                        raw_response.status,
                        already_finalized_ctx=base_ctx,
                        already_finalized_req=request,
                    )
            raw_response = pending.unwrap_background(raw_response, request.request_id)
            claimed = await pending.claim_for_dispatch(raw_response)
            if claimed is not None:
                merged, hook_entries = claimed
                error_ctx, error_req = PendingStream.build_error_target(hook_entries)
                if hook_entries:
                    status_box = [raw_response.status]
                    on_status: Callable[[int], None] | None = functools.partial(set_status_box, status_box)
                else:
                    status_box = None
                    on_status = None
                try:
                    dispatched = dispatch_special_return(
                        merged,
                        request.request_id,
                        submit,
                        status_code=raw_response.status,
                        before_send_ctx=error_ctx,
                        request=error_req,
                        on_status=on_status,
                        apply_headers=False,
                        type_encoders=base_ctx.type_encoders,
                    )
                    if inspect.iscoroutine(dispatched):
                        await dispatched
                finally:
                    if status_box is not None:
                        for hook_ctx, hook_req in hook_entries:
                            await notify_direct_submit_async(hook_ctx, hook_req, status_box[0])
                if pending.has_background_tasks:
                    await run_background_tasks_async(pending.background_tasks)
                return
            response: Response = (
                coerce_middleware_response(
                    raw_response,
                    request.request_id,
                    type_encoders=base_ctx.type_encoders,
                    background_tasks=pending.background_tasks,
                )
                if is_background_response(raw_response)
                else raw_response
            )
            response = PendingStream.strip_marker(response)
            abandoned_status = response.status
        finally:
            await pending.abandon(status_code=abandoned_status)
    if response.request_id == 0:
        response.request_id = request.request_id
    submit(response)
    if pending.has_background_tasks:
        await run_background_tasks_async(pending.background_tasks)


def _build_middleware_batch_coros(
    partitioned: BatchDispatchPlan,
    *,
    app_middleware: "Sequence[MiddlewareCallable] | None" = None,
    app_middleware_pipeline: "NextHandler | None" = None,
    dispatch_ctx: ExceptionDispatchContext,
    contexts_premerged: bool,
    executor: ThreadPoolExecutor | None,
) -> list[Coroutine[Any, Any, None]]:
    groups = partitioned.sync_native, partitioned.sync_thread, partitioned.async_native
    pipeline = app_middleware_pipeline
    if pipeline is None:
        if not app_middleware:
            return []
        batch_handlers = {request.handler_id: spec for group in groups for _, request, spec in group}
        pipeline = compile_worker_middleware_pipeline(
            app_middleware, batch_handlers, dispatch_ctx, executor, contexts_premerged=contexts_premerged
        )
    coros: list[Coroutine[Any, Any, None]] = [
        run_worker_middleware_request(pipeline, request, dispatch_ctx, submit_response)
        for group in groups
        for _, request, _ in group
    ]
    for _, request in partitioned.unmatched:
        coros.append(run_worker_middleware_request(pipeline, request, dispatch_ctx, submit_response))
    return coros


def split_mount_prefix_as_sent(raw_path: str, segment_count: int) -> tuple[str, str]:
    """Return a concrete mount root and the unmodified path following its last segment."""
    if not segment_count:
        return "", raw_path or "/"
    end = 0
    size = len(raw_path)
    for _ in range(segment_count):
        while end < size and raw_path[end] == "/":
            end += 1
        end = raw_path.find("/", end)
        if end < 0:
            end = size
            break
    return normalize_request_path(raw_path[:end]).rstrip("/"), raw_path[end:] or "/"


def strip_mount_prefix(
    request: Request,
    prefix: str,
    child_app: Vertebra,
    *,
    handler_id: int | None = None,
    prior_root_path: str = "",
    inherit_state: bool = True,
) -> tuple[Request, str]:
    """Strip a mounted ``Vertebra`` prefix from ``request`` and rebind it to ``child_app``.

    Segments are counted from ``prefix`` so parameterized prefixes such as
    ``"/tenants/{tenant_id:int}"`` strip concrete path segments like ``"/tenants/42"`` while
    recording the cumulative concrete prefix in ``child.state["root_path"]``.

    Args:
        request: Incoming request carrying the outer path.
        prefix: Relative mount prefix for ``child_app`` (may contain path parameters).
        child_app: Mounted ``Vertebra`` application to bind onto the rebuilt request.
        handler_id: Optional handler ID override for the rebuilt request.
        prior_root_path: Concrete root path already stripped by outer mount ancestors.
        inherit_state: Whether parent ``request.state`` entries propagate into ``child``.

    Returns:
        Tuple of ``(child_request, cumulative_root_path)``.
    """
    concrete, stripped = split_mount_prefix_as_sent(request.raw_path.decode(), prefix.rstrip("/").count("/"))
    cumulative_root = f"{prior_root_path}{concrete}"
    child = clone_request_for_path(
        request,
        stripped,
        handler_id=request.handler_id if handler_id is None else handler_id,
        app=child_app,
        path_params=request.path_params or None,
        inherit_state=inherit_state,
        root_path=cumulative_root,
    )
    return child, cumulative_root


def _annotation_references_types(annotation: Any, targets: tuple[type, ...]) -> bool:
    """Return True when ``annotation`` subclasses any target type after unwrapping aliases, ``Annotated``, and unions."""
    annotation = unwrap_type_alias(annotation)
    origin = get_origin(annotation)
    if origin is Annotated:
        return _annotation_references_types(get_args(annotation)[0], targets)
    if origin is Union or origin is types.UnionType:
        return any(_annotation_references_types(member, targets) for member in get_args(annotation))
    candidate = origin if origin is not None else annotation
    return isinstance(candidate, type) and issubclass(candidate, targets)


def _leaf_needs_request_rebinding(handler: Callable[..., Any], leaf_spec: HandlerSpec) -> bool:
    """Return True when a flattened leaf handler or its route layers may inspect ``Request``, ``app``, or ``State``."""
    if leaf_spec.exception_context is not None and leaf_spec.exception_context.has_custom_pipeline:
        return True
    bound_route = resolve_bound_route(handler, None)
    if bound_route is not None and (bound_route.guards or bound_route.middleware or bound_route.dependencies):
        return True
    bound_app_ctx = getattr(handler, "__vertebra_app_di_context__", None)
    if bound_app_ctx is not None:
        app_state = bound_app_ctx.seeds.get(State)
        if isinstance(app_state, Mapping) and app_state.get("inertia_plugin") is not None:
            return True
    if any(name in _REBIND_PARAM_NAMES for name in leaf_spec.param_names):
        return True
    if not leaf_spec.has_params:
        return False
    try:
        hints = get_type_hints(handler, include_extras=True)
    except (NameError, TypeError, AttributeError, ValueError, SyntaxError):
        return True
    for name in leaf_spec.param_names:
        annotation = hints.get(name)
        if annotation is not None and _annotation_references_types(annotation, _REBIND_ANNOTATION_TYPES):
            return True
    return False


def compile_flattened_mount_spec(
    entry: FlattenedMountRoute,
    *,
    resolve_middlewares: "Callable[[Vertebra], tuple[MiddlewareCallable, ...]]",
    build_exception_context: Callable[[Vertebra], ExceptionDispatchContext],
    executor: ThreadPoolExecutor | None = None,
    raise_server_exceptions: bool = False,
) -> HandlerSpec:
    """Compile a flattened mounted ``Vertebra`` route with its full ancestor middleware and exception chain.

    Pure leaf handlers whose ancestors declare no middleware or custom exception policy and that do
    not inspect ``Request``, ``app``, or ``State`` return their compiled leaf ``HandlerSpec``
    directly with zero request rebinding overhead.

    Args:
        entry: Flattened mount route metadata emitted by ``Vertebra.ingress_route_table``.
        resolve_middlewares: Callable resolving built-in and user middleware for an ancestor app.
        build_exception_context: Callable building ``ExceptionDispatchContext`` for an ancestor app.
        executor: Optional thread-pool executor for ``sync_to_thread`` leaf handlers.
        raise_server_exceptions: When True, re-raise 5xx server exceptions instead of mapping them.

    Returns:
        Compiled ``HandlerSpec`` ready for worker dispatch under ``entry.handler_id``.
    """
    ancestor_configs = [
        (
            ancestor,
            resolve_middlewares(ancestor.app),
            build_exception_context(ancestor.app),
        )
        for ancestor in entry.ancestors
    ]
    leaf_ctx = ancestor_configs[-1][2]
    leaf_spec = compile_handler_spec(
        entry.child_callable,
        exception_context=leaf_ctx,
        raise_server_exceptions=raise_server_exceptions,
    )
    needs_rebinding = any(
        bool(mws) or ctx.has_custom_pipeline for _ancestor, mws, ctx in ancestor_configs
    ) or _leaf_needs_request_rebinding(entry.child_callable, leaf_spec)
    if not needs_rebinding:
        if not entry.ancestors[0].inherit_before_send:
            return msgspec.structs.replace(leaf_spec, exception_context=ExceptionDispatchContext())
        if (
            leaf_spec.exception_context is not None
            and not leaf_spec.exception_context.has_custom_pipeline
            and not leaf_spec.exception_context.type_encoders
        ):
            return msgspec.structs.replace(leaf_spec, exception_context=None)
        return leaf_spec

    leaf_endpoint = compile_worker_middleware_pipeline((), {entry.handler_id: leaf_spec}, leaf_ctx, executor)
    next_level: NextHandler = leaf_endpoint
    last_idx = len(ancestor_configs) - 1
    for idx in range(last_idx, -1, -1):
        ancestor, ancestor_mws, ancestor_ctx = ancestor_configs[idx]
        level_pipeline: NextHandler = compile_middleware_chain(ancestor_mws, next_level) if ancestor_mws else next_level
        is_leaf = idx == last_idx
        child_inherits_before_send = False if is_leaf else ancestor_configs[idx + 1][0].inherit_before_send

        def _make_ancestor_step(
            bound_ancestor: MountAncestor,
            bound_pipeline: "NextHandler",
            bound_ctx: ExceptionDispatchContext,
            bound_is_leaf: bool,
            bound_child_before_send: bool,
        ) -> "NextHandler":
            async def _ancestor_step(req: Request) -> Response:
                raw_prior = req.state.get("root_path", "")
                prior_root = raw_prior if isinstance(raw_prior, str) else ""
                child_req, _cumulative_root = strip_mount_prefix(
                    req,
                    bound_ancestor.relative_prefix,
                    bound_ancestor.app,
                    handler_id=entry.handler_id,
                    prior_root_path=prior_root,
                    inherit_state=bound_ancestor.inherit_state,
                )
                pending = PendingStream.current()
                checkpoint = pending.checkpoint() if pending is not None else 0
                try:
                    response = await bound_pipeline(child_req)
                except asyncio.CancelledError:
                    if pending is not None:
                        await pending.abandon(since=checkpoint, status_code=499)
                    raise
                except Exception as exc:
                    if raise_server_exceptions and is_server_exception(exc):
                        if pending is not None:
                            await pending.abandon(since=checkpoint, status_code=500)
                        raise
                    bg_tasks = pending.background_tasks if pending is not None else None
                    if bg_tasks is not None:
                        bg_tasks.clear()
                    abandoned_flat = await pending.close_streams(since=checkpoint) if pending is not None else []
                    coercer = functools.partial(
                        coerce_middleware_response,
                        type_encoders=bound_ctx.type_encoders,
                        background_tasks=bg_tasks,
                    )
                    response = cast(
                        "Response",
                        await handle_exception_async(exc, child_req, bound_ctx, coerce_response=coercer),
                    )
                    if pending is not None and abandoned_flat:
                        await pending.finalize_hooks(
                            abandoned_flat,
                            response.status,
                            already_finalized_ctx=bound_ctx,
                            already_finalized_req=child_req,
                        )
                    return response
                if pending is not None and pending.has_entries(since=checkpoint):
                    response = pending.unwrap_background(response, child_req.request_id)
                    if pending.matches(response, since=checkpoint):
                        if not bound_is_leaf and bound_child_before_send and bound_ctx.before_send:
                            response = cast(
                                "Response",
                                await apply_direct_before_send_async(response, child_req, bound_ctx.before_send),
                            )
                            pending.record_hook_context(bound_ctx, child_req, since=checkpoint)
                            pending.ensure_marker(response, since=checkpoint)
                        return response
                    await pending.abandon(since=checkpoint, status_code=PendingStream.status_code_for(response))
                    response = PendingStream.strip_marker(response)
                if not bound_is_leaf and bound_child_before_send and bound_ctx.before_send:
                    response = cast(
                        "Response",
                        await apply_before_send_async(response, child_req, bound_ctx.before_send),
                    )
                return response

            return _ancestor_step

        next_level = _make_ancestor_step(
            ancestor,
            level_pipeline,
            ancestor_ctx,
            is_leaf,
            child_inherits_before_send,
        )

    outer_chain = next_level

    async def _invoke_flattened(request: Request) -> Any:
        if PendingStream.current() is not None:
            return await outer_chain(request)
        pending = PendingStream()
        with pending.activate():
            try:
                response: Any = await outer_chain(request)
                response = pending.unwrap_background(response, request.request_id)
                response = await pending.claim(response)
                if is_background_response(response):
                    response = coerce_middleware_response(
                        response,
                        request.request_id,
                        status_code=leaf_spec.status_code,
                        type_encoders=leaf_ctx.type_encoders,
                        background_tasks=pending.background_tasks,
                    )
                    response = PendingStream.strip_marker(response)
            except BaseException:
                await pending.abandon(status_code=500)
                raise
        if pending.has_background_tasks:
            bg_cls = ensure_module("vertebra.framework.queues.background").BackgroundResponse
            return bg_cls(content=response, background=tuple(pending.background_tasks))
        return response

    return HandlerSpec(
        has_params=leaf_spec.has_params,
        is_async=True,
        param_names=leaf_spec.param_names,
        invoker=_invoke_flattened,
        sync_to_thread=False,
        status_code=leaf_spec.status_code,
        content_type=DEFAULT_CONTENT_TYPE,
        exception_context=None if entry.ancestors[0].inherit_before_send else ExceptionDispatchContext(),
    )
