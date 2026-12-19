"""Vertebra request batch partitioning and dispatch execution."""

import asyncio
import contextlib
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
from vertebra.framework.exceptions import NotFoundException
from vertebra.framework.middleware.pipeline import compile_middleware_chain
from vertebra.server.discovery import DiscoveryDocument, find_document
from vertebra.server.dispatch.exceptions import (
    ExceptionDispatchContext,
    apply_before_send_async,
    apply_direct_before_send_async,
    handle_exception_async,
)
from vertebra.server.dispatch.handlers import (
    HandlerSpec,
    _coerce_middleware_response,
    _is_middleware_awaitable,
    _is_server_exception,
    _needs_storage_resolution,
    _resolve_async_storage_for_middleware,
    _resolve_bound_route,
    compile_handler_spec,
)
from vertebra.server.offload import _WORKER_MW_SPECIAL as _WORKER_MW_SPECIAL
from vertebra.server.offload import register_middleware_stream_response
from vertebra.server.responses import (
    _DEFAULT_CONTENT_TYPE,
    _DEFAULT_EXCEPTION_CONTEXT,
    _RETURN_KIND_BYTES,
    _RETURN_KIND_DIRECT_SUBMIT,
    _RETURN_KIND_OTHER,
    _RETURN_KIND_RESPONSE,
    _RETURN_KIND_STR,
    ResponseContentType,
    _apply_background_overrides,
    _apply_content_type,
    _AsyncErrorStub,
    _await_async_item,
    _classify_return_type,
    _direct_submit_status,
    _dispatch_special_return,
    _has_custom_not_found,
    _is_background_response,
    _is_potential_special_return,
    _make_special_middleware_sentinel,
    _merge_special_response_headers,
    _notify_direct_submit,
    _notify_direct_submit_async,
    _run_background_tasks_async,
    _runs_before_send,
    _schedule_coros,
    _submit_coerced,
    _submit_exception,
    _submit_with_before_send,
    get_worker_executor,
    shutdown_worker_executor,
    submit_response,
    submit_response_raw,
)
from vertebra.server.responses import _DIRECT_SUBMIT_TYPES as _DIRECT_SUBMIT_TYPES
from vertebra.server.responses.streaming import _STREAM_SENTINEL_HEADER, _extract_streaming_response
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.type_guards import unwrap_type_alias

if TYPE_CHECKING:
    from vertebra.framework.middleware.pipeline import MiddlewareCallable, NextHandler
    from vertebra.server.loops import EventLoopPool

__all__ = (
    "BatchDispatchPlan",
    "_compile_worker_middleware_pipeline",
    "_discovery_response",
    "_run_worker_middleware_request",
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
_EXCLUDED_MOUNT_STATE_KEYS: frozenset[str] = frozenset({"_vertebra_mount_matched", "root_path"})
_MOUNT_HANDLER_MASK = 0xFFFF_0000_0000_0000
_MOUNT_INDEX_MASK = 0xFFFF
_ZPAGES_HANDLER_ID: int = 0xFFFE_0000_0000_0001
_REALTIME_HANDLER_ID: int = 0xFFFE_0000_0000_0002
_WEBSOCKET_HANDLER_ID: int = 0xFFFE_0000_0000_0003
_WEBTRANSPORT_HANDLER_ID: int = 0xFFFE_0000_0000_0005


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
    dispatch_ctx = exception_context if exception_context is not None else _DEFAULT_EXCEPTION_CONTEXT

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
                kind = _classify_return_type(type(raw))
                if effective_ctx.before_send and _runs_before_send(raw):
                    _submit_with_before_send(
                        _apply_content_type(raw, req_id, status, content_type, effective_ctx.type_encoders),
                        request,
                        req_id,
                        status,
                        effective_ctx,
                        submit_response,
                        scheduler,
                    )
                elif kind in (_RETURN_KIND_BYTES, _RETURN_KIND_STR):
                    body = raw.encode("utf-8") if kind == _RETURN_KIND_STR else raw
                    raw_header = content_type.raw_header
                    append_raw((req_id, status, body) if raw_header is None else (req_id, status, body, raw_header))
                elif kind == _RETURN_KIND_RESPONSE:
                    if raw.request_id == 0:
                        raw.request_id = req_id
                    submit_response(raw)
                elif kind == _RETURN_KIND_DIRECT_SUBMIT or (
                    kind == _RETURN_KIND_OTHER and _is_potential_special_return(raw)
                ):
                    if raw_batch:
                        submit_batch_raw(raw_batch)
                        raw_batch.clear()
                    status_box = [_direct_submit_status(raw, status)]
                    direct_complete = (
                        functools.partial(
                            _notify_direct_submit_from_box,
                            effective_ctx,
                            request,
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
                        scheduler=scheduler,
                        on_complete=direct_complete,
                        before_send_ctx=effective_ctx if effective_ctx.before_send else None,
                        request=request if effective_ctx.before_send else None,
                        on_status=functools.partial(_set_status_box, status_box),
                    )
                else:
                    body = content_type.encode_body(raw, effective_ctx.type_encoders)
                    append_raw((req_id, status, body, content_type.encoded_header))
            except Exception as exc:
                if raw_batch:
                    submit_batch_raw(raw_batch)
                    raw_batch.clear()
                _submit_exception(exc, request, effective_ctx, submit_response, scheduler)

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
                        _submit_with_before_send(raw, req, req_id, s.status_code, ctx, submit_response, scheduler)
                    else:
                        status_box = [_direct_submit_status(raw, s.status_code)]
                        direct_complete = (
                            functools.partial(
                                _notify_direct_submit_from_box,
                                ctx,
                                req,
                                status_box,
                            )
                            if ctx.before_send
                            else None
                        )
                        _submit_coerced(
                            raw,
                            req_id,
                            submit_response,
                            submit_response_raw,
                            status_code=s.status_code,
                            type_encoders=ctx.type_encoders,
                            scheduler=scheduler,
                            on_complete=direct_complete,
                            before_send_ctx=ctx if ctx.before_send else None,
                            request=req if ctx.before_send else None,
                            on_status=functools.partial(_set_status_box, status_box),
                        )
                except Exception as exc:
                    _submit_exception(exc, req, ctx, submit_response, scheduler)

            active_exec.submit(_dispatch_sync_item)

    if partitioned.async_native:
        native_eligible = not dispatch_ctx.has_custom_pipeline and (scheduler is None or scheduler.size == 1)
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
        native_items: list[
            tuple[int, Any, int, Request] | tuple[int, Any, int, Request, bytes | None, ResponseContentType]
        ] = []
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
                _submit_exception(exc, request, effective_ctx, submit_response, scheduler)
                continue
            has_custom_pipeline = effective_ctx.has_custom_pipeline
            use_default_native = native_eligible and not has_custom_pipeline and not effective_ctx.type_encoders
            if use_default_native:
                native_items.append(_make_native_async_item(req_id, coro, spec.status_code, request, spec.content_type))
                continue
            if has_custom_pipeline:
                async_coros.append(
                    _await_async_item(
                        coro,
                        req_id,
                        request,
                        submit_response,
                        submit_response_raw,
                        spec.status_code,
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
                        spec.status_code,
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
                        _AsyncErrorStub(req_id, request.method, request.path),
                        submit_response,
                        submit_response_raw,
                        spec.status_code,
                        exception_context=effective_ctx,
                        content_type=spec.content_type,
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
                _schedule_coros(scheduler, [adapter.run(req, submit_response) for _idx, req in entries])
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


def _make_native_async_item(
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
    raw_batch: list[tuple[int, int, Any] | tuple[int, int, Any, bytes]],
    scheduler: "EventLoopPool | None",
) -> None:
    if _has_custom_not_found(dispatch_ctx):
        for _idx, request in unmatched:
            _submit_exception(NotFoundException(), request, dispatch_ctx, submit_response, scheduler)
    else:
        for _idx, request in unmatched:
            raw_batch.append((request.request_id, 404, b"not found"))


_WORKER_MW_BG_TASKS: contextvars.ContextVar[list[Any] | None] = contextvars.ContextVar(
    "_vertebra_worker_mw_bg_tasks",
    default=None,
)
_WORKER_MW_STREAM_CONTEXTS: contextvars.ContextVar[dict[int, list[tuple[ExceptionDispatchContext, Request]]] | None] = (
    contextvars.ContextVar(
        "_vertebra_worker_mw_stream_contexts",
        default=None,
    )
)


class _BoundDirectErrorHook:
    """Adapter binding a ``before_send`` hook to its original request for multi-context stream error reporting."""

    __slots__ = ("_hook", "_request")

    def __init__(self, hook: Any, request: Request) -> None:
        self._hook = hook
        self._request = request

    def __call__(self, response: Any, _request: Any) -> Any:
        """Return ``response`` unchanged when evaluated as a callable hook."""
        return response

    def on_direct_error(self, _request: Any, exc: BaseException) -> None:
        """Forward ``on_direct_error`` to the wrapped hook with its bound request."""
        on_error = getattr(self._hook, "on_direct_error", None)
        if on_error is not None:
            on_error(self._request, exc)


def _record_stream_hook_context(
    sentinel_resp: Response,
    ctx: ExceptionDispatchContext,
    request: Request,
) -> None:
    """Associate ``(ctx, request)`` whose direct header hooks ran with ``sentinel_resp``."""
    if not ctx.before_send:
        return
    stream_contexts = _WORKER_MW_STREAM_CONTEXTS.get()
    if stream_contexts is None:
        return
    stream_contexts.setdefault(id(sentinel_resp), []).append((ctx, request))


def _build_stream_error_target(
    hook_entries: Sequence[tuple[ExceptionDispatchContext, Request]],
) -> tuple[ExceptionDispatchContext | None, Request | None]:
    """Return ``(ctx, request)`` suitable for ``_notify_direct_error`` across one or more hook layers."""
    if not hook_entries:
        return None, None
    if len(hook_entries) == 1:
        return hook_entries[0]
    bound_hooks = tuple(
        _BoundDirectErrorHook(hook, req)
        for ctx, req in hook_entries
        for hook in ctx.before_send
        if getattr(hook, "on_direct_error", None) is not None
    )
    if not bound_hooks:
        return None, None
    return ExceptionDispatchContext(before_send=bound_hooks), hook_entries[-1][1]


async def _finalize_abandoned_stream_hooks(
    sentinel_resp: Response,
    status_code: int,
    *,
    already_finalized_ctx: ExceptionDispatchContext | None = None,
    already_finalized_req: Request | None = None,
) -> None:
    """Invoke ``on_direct_submit`` completion hooks for an abandoned stream sentinel not yet finalized."""
    stream_contexts = _WORKER_MW_STREAM_CONTEXTS.get()
    if stream_contexts is None:
        return
    entries = stream_contexts.pop(id(sentinel_resp), [])
    if not entries:
        return
    already_hooks = set(already_finalized_ctx.before_send) if already_finalized_ctx is not None else set()
    for hook_ctx, hook_req in entries:
        if already_finalized_req is not None and hook_req is already_finalized_req and already_hooks:
            remaining_hooks = tuple(h for h in hook_ctx.before_send if h not in already_hooks)
            if not remaining_hooks:
                continue
            await _notify_direct_submit_async(
                ExceptionDispatchContext(before_send=remaining_hooks),
                hook_req,
                status_code,
            )
            continue
        await _notify_direct_submit_async(hook_ctx, hook_req, status_code)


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
        special_slot = _WORKER_MW_SPECIAL.get()
        slot_start = len(special_slot) if special_slot is not None else 0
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
            if _is_middleware_awaitable(raw):
                raw = await raw
            raw = _apply_content_type(
                raw,
                request.request_id,
                spec.status_code,
                spec.content_type,
                effective_ctx.type_encoders,
            )
            if _needs_storage_resolution(raw):
                raw = await _resolve_async_storage_for_middleware(raw, request.request_id, background_tasks=bg_tasks)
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
            if special_slot is not None and len(special_slot) > slot_start:
                abandoned = special_slot[slot_start:]
                del special_slot[slot_start:]
                for abandoned_sentinel, special_raw, _status in abandoned:
                    await _close_abandoned_stream(special_raw)
                    await _finalize_abandoned_stream_hooks(abandoned_sentinel, 500)
            response = cast(
                "Response",
                await handle_exception_async(
                    exc,
                    request,
                    effective_ctx,
                    coerce_response=functools.partial(
                        _coerce_middleware_response,
                        type_encoders=effective_ctx.type_encoders,
                        background_tasks=bg_tasks,
                    ),
                    run_before_send=False,
                ),
            )
        is_stream_sentinel = (
            special_slot is not None
            and len(special_slot) > slot_start
            and _is_stream_sentinel_continuation(response, special_slot[-1][0])
        )
        if is_stream_sentinel and special_slot is not None:
            active_sentinel = special_slot[-1][0]
            if effective_ctx.before_send:
                response = cast(
                    "Response",
                    await apply_direct_before_send_async(response, request, effective_ctx.before_send),
                )
                _record_stream_hook_context(active_sentinel, effective_ctx, request)
            _stamp_stream_sentinel_marker(response, active_sentinel)
        elif effective_ctx.before_send:
            response = cast("Response", await apply_before_send_async(response, request, effective_ctx.before_send))
        return response

    return compile_middleware_chain(middlewares, _worker_endpoint)


async def _close_abandoned_stream(special_raw: Any) -> None:
    """Close an unconsumed synchronous or asynchronous stream iterable or response tuple."""
    stream_match = _extract_streaming_response(special_raw)
    target = stream_match[2] if stream_match is not None else special_raw
    aclose_fn = getattr(target, "aclose", None)
    if callable(aclose_fn):
        with contextlib.suppress(Exception):
            res = aclose_fn()
            if inspect.isawaitable(res):
                await res
        return
    close_fn = getattr(target, "close", None)
    if callable(close_fn):
        with contextlib.suppress(Exception):
            close_fn()


def _sentinel_marker_value(sentinel_resp: Response) -> bytes:
    return f"{id(sentinel_resp):x}".encode("ascii")


def _stamp_stream_sentinel_marker(response: Response, sentinel_resp: Response) -> None:
    marker = _sentinel_marker_value(sentinel_resp)
    for name, val in response.headers:
        if name.lower() == _STREAM_SENTINEL_HEADER and val == marker:
            return
    response.append_header(_STREAM_SENTINEL_HEADER.decode("ascii"), marker.decode("ascii"))


def _is_stream_sentinel_continuation(response: Any, sentinel_resp: Response) -> bool:
    """Return True when middleware returned the stream sentinel itself or rebuilt headers carrying its marker."""
    if response is sentinel_resp:
        return True
    if not isinstance(response, Response) or len(response.body) != 0:
        return False
    if response.status != sentinel_resp.status and not (200 <= response.status < 300 and response.status != 204):
        return False
    marker = _sentinel_marker_value(sentinel_resp)
    return any(name.lower() == _STREAM_SENTINEL_HEADER and value == marker for name, value in response.headers)


async def _run_worker_middleware_request(
    pipeline: "NextHandler",
    request: Request,
    base_ctx: ExceptionDispatchContext,
    submit: Callable[[Any], None],
) -> None:
    """Execute one request through the compiled worker middleware pipeline, submit, then run background tasks."""
    bg_tasks: list[Any] = []
    special_slot: list[tuple[Response, Any, int]] = []
    stream_contexts: dict[int, list[tuple[ExceptionDispatchContext, Request]]] = {}
    token = _WORKER_MW_BG_TASKS.set(bg_tasks)
    special_token = _WORKER_MW_SPECIAL.set(special_slot)
    stream_ctx_token = _WORKER_MW_STREAM_CONTEXTS.set(stream_contexts)
    abandoned_status = 500
    try:
        try:
            raw_response: Any = await pipeline(request)
        except Exception as exc:
            bg_tasks.clear()
            abandoned = list(special_slot)
            special_slot.clear()
            for _sentinel, special_raw, _status in abandoned:
                await _close_abandoned_stream(special_raw)
            raw_response = cast(
                "Response",
                await handle_exception_async(
                    exc,
                    request,
                    base_ctx,
                    coerce_response=functools.partial(
                        _coerce_middleware_response,
                        type_encoders=base_ctx.type_encoders,
                        background_tasks=bg_tasks,
                    ),
                    run_before_send=False,
                ),
            )
            if base_ctx.before_send:
                raw_response = cast(
                    "Response",
                    await apply_before_send_async(raw_response, request, base_ctx.before_send),
                )
            for abandoned_sentinel, _special_raw, _status in abandoned:
                await _finalize_abandoned_stream_hooks(
                    abandoned_sentinel,
                    raw_response.status,
                    already_finalized_ctx=base_ctx,
                    already_finalized_req=request,
                )
        if special_slot and _is_stream_sentinel_continuation(raw_response, special_slot[-1][0]):
            sentinel_resp, special_raw, _ = special_slot.pop()
            for unused_sentinel, unused_raw, _unused_status in special_slot:
                await _close_abandoned_stream(unused_raw)
                await _finalize_abandoned_stream_hooks(unused_sentinel, raw_response.status)
            special_slot.clear()
            hook_entries = stream_contexts.pop(id(sentinel_resp), [])
            error_ctx, error_req = _build_stream_error_target(hook_entries)
            merged = _merge_special_response_headers(
                special_raw,
                status_code=raw_response.status,
                extra_headers=list(raw_response.headers),
            )
            status_box = [raw_response.status]
            try:
                dispatched = _dispatch_special_return(
                    merged,
                    request.request_id,
                    submit,
                    status_code=raw_response.status,
                    before_send_ctx=error_ctx,
                    request=error_req,
                    on_status=functools.partial(_set_status_box, status_box),
                    apply_headers=False,
                )
                if inspect.iscoroutine(dispatched):
                    await dispatched
            finally:
                for hook_ctx, hook_req in hook_entries:
                    await _notify_direct_submit_async(hook_ctx, hook_req, status_box[0])
            if bg_tasks:
                await _run_background_tasks_async(bg_tasks)
            return
        response: Response = (
            _coerce_middleware_response(
                raw_response,
                request.request_id,
                type_encoders=base_ctx.type_encoders,
                background_tasks=bg_tasks,
            )
            if _is_background_response(raw_response)
            else raw_response
        )
        abandoned_status = response.status
    finally:
        remaining = list(special_slot)
        special_slot.clear()
        for abandoned_sentinel, special_raw, _status in remaining:
            await _close_abandoned_stream(special_raw)
            await _finalize_abandoned_stream_hooks(abandoned_sentinel, abandoned_status)
        _WORKER_MW_STREAM_CONTEXTS.reset(stream_ctx_token)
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
    executor: ThreadPoolExecutor | None,
) -> list[Coroutine[Any, Any, None]]:
    groups = partitioned.sync_native, partitioned.sync_thread, partitioned.async_native
    pipeline = app_middleware_pipeline
    if pipeline is None:
        if not app_middleware:
            return []
        batch_handlers = {request.handler_id: spec for group in groups for _, request, spec in group}
        pipeline = _compile_worker_middleware_pipeline(
            app_middleware, batch_handlers, dispatch_ctx, executor, contexts_premerged=contexts_premerged
        )
    coros: list[Coroutine[Any, Any, None]] = [
        _run_worker_middleware_request(pipeline, request, dispatch_ctx, submit_response)
        for group in groups
        for _, request, _ in group
    ]
    for _, request in partitioned.unmatched:
        coros.append(_run_worker_middleware_request(pipeline, request, dispatch_ctx, submit_response))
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
    raw_query = request.raw_query
    target = f"{stripped}?{raw_query.decode('latin-1')}" if raw_query else stripped
    child = Request.from_parts(
        request.method,
        target,
        body=request.body,
        request_id=request.request_id,
        handler_id=request.handler_id if handler_id is None else handler_id,
        headers=request.headers.asgi_items(),
        tls=request.scheme == "https",
        path_params=request.path_params or None,
        app=child_app,
        client=request.client,
        http_version=request.http_version,
    )
    if inherit_state and request.state:
        for key, value in request.state.items():
            if key not in _EXCLUDED_MOUNT_STATE_KEYS:
                child.state[key] = value
    cumulative_root = f"{prior_root_path}{concrete}"
    if cumulative_root:
        child.state["root_path"] = cumulative_root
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
    bound_route = _resolve_bound_route(handler, None)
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

    leaf_endpoint = _compile_worker_middleware_pipeline((), {entry.handler_id: leaf_spec}, leaf_ctx, executor)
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
                special_slot = _WORKER_MW_SPECIAL.get()
                slot_start = len(special_slot) if special_slot is not None else 0
                try:
                    response = await bound_pipeline(child_req)
                except Exception as exc:
                    if raise_server_exceptions and _is_server_exception(exc):
                        raise
                    bg_tasks = _WORKER_MW_BG_TASKS.get()
                    if bg_tasks is not None:
                        bg_tasks.clear()
                    abandoned_flat: list[tuple[Response, Any, int]] = []
                    if special_slot is not None and len(special_slot) > slot_start:
                        abandoned_flat = special_slot[slot_start:]
                        del special_slot[slot_start:]
                        for _abandoned_sentinel, special_raw, _status in abandoned_flat:
                            await _close_abandoned_stream(special_raw)
                    coercer = functools.partial(
                        _coerce_middleware_response,
                        type_encoders=bound_ctx.type_encoders,
                        background_tasks=bg_tasks,
                    )
                    response = cast(
                        "Response",
                        await handle_exception_async(exc, child_req, bound_ctx, coerce_response=coercer),
                    )
                    for abandoned_sentinel, _special_raw, _status in abandoned_flat:
                        await _finalize_abandoned_stream_hooks(
                            abandoned_sentinel,
                            response.status,
                            already_finalized_ctx=bound_ctx,
                            already_finalized_req=child_req,
                        )
                    return response
                if not bound_is_leaf and bound_child_before_send and bound_ctx.before_send:
                    is_stream_sentinel = (
                        special_slot is not None
                        and len(special_slot) > slot_start
                        and _is_stream_sentinel_continuation(response, special_slot[-1][0])
                    )
                    if is_stream_sentinel and special_slot is not None:
                        response = cast(
                            "Response",
                            await apply_direct_before_send_async(response, child_req, bound_ctx.before_send),
                        )
                        _record_stream_hook_context(special_slot[-1][0], bound_ctx, child_req)
                    else:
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
        if _WORKER_MW_SPECIAL.get() is not None:
            return await outer_chain(request)
        bg_tasks: list[Any] = []
        special_slot: list[tuple[Response, Any, int]] = []
        token = _WORKER_MW_BG_TASKS.set(bg_tasks)
        special_token = _WORKER_MW_SPECIAL.set(special_slot)
        try:
            response: Any = await outer_chain(request)
            if special_slot and response is special_slot[-1][0]:
                sentinel_resp, special_raw, _ = special_slot[-1]
                response = _merge_special_response_headers(
                    special_raw,
                    status_code=sentinel_resp.status,
                    extra_headers=list(sentinel_resp.headers),
                )
            elif _is_background_response(response):
                response = _coerce_middleware_response(
                    response,
                    request.request_id,
                    status_code=leaf_spec.status_code,
                    type_encoders=leaf_ctx.type_encoders,
                    background_tasks=bg_tasks,
                )
        finally:
            _WORKER_MW_SPECIAL.reset(special_token)
            _WORKER_MW_BG_TASKS.reset(token)
        if bg_tasks:
            bg_cls = ensure_module("vertebra.framework.queues.background").BackgroundResponse
            return bg_cls(content=response, background=tuple(bg_tasks))
        return response

    return HandlerSpec(
        has_params=leaf_spec.has_params,
        is_async=True,
        param_names=leaf_spec.param_names,
        invoker=_invoke_flattened,
        sync_to_thread=False,
        status_code=leaf_spec.status_code,
        content_type=_DEFAULT_CONTENT_TYPE,
        exception_context=None if entry.ancestors[0].inherit_before_send else ExceptionDispatchContext(),
    )


def _set_status_box(box: list[int], status_code: int) -> None:
    """Update a mutable single-item status box for deferred direct-submit completion."""
    box[0] = status_code


def _notify_direct_submit_from_box(
    ctx: ExceptionDispatchContext,
    request: Request,
    status_box: list[int],
) -> None:
    """Invoke ``_notify_direct_submit`` using the final observed status stored in ``status_box``."""
    _notify_direct_submit(ctx, request, status_box[0])
