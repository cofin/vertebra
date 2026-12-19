"""Runner that serves a ``Vertebra`` app mounted under another app inside the worker."""

import asyncio
import functools
import logging
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING, Any, cast

from vertebra._vertebra import Request, Response, Router, normalize_request_path
from vertebra.framework.app.core import MountOptions
from vertebra.framework.exceptions import MethodNotAllowedException
from vertebra.framework.middleware.pipeline import compile_middleware_chain
from vertebra.server.discovery import find_document
from vertebra.server.dispatch.batch import (
    _WORKER_MW_BG_TASKS,
    _WORKER_MW_SPECIAL,
    _close_abandoned_stream,
    _compile_worker_middleware_pipeline,
    _discovery_response,
    _finalize_abandoned_stream_hooks,
    _is_stream_sentinel_continuation,
    _record_stream_hook_context,
    _run_worker_middleware_request,
    split_mount_prefix_as_sent,
)
from vertebra.server.dispatch.exceptions import (
    ExceptionDispatchContext,
    apply_before_send_async,
    apply_direct_before_send_async,
    handle_exception_async,
    prepare_response_coercer,
)
from vertebra.server.dispatch.handlers import _coerce_middleware_response, compile_handler_table
from vertebra.server.mounts.middleware import (
    drive_asgi_mount,
    drive_rsgi_mount,
    drive_wsgi_mount,
    mount_stream_scope,
)
from vertebra.server.mounts.spec import _AsgiMountRunner

if TYPE_CHECKING:
    from vertebra.framework.app import Vertebra
    from vertebra.framework.middleware.pipeline import MiddlewareCallable, NextHandler
    from vertebra.server.discovery import DiscoveryDocument

__all__ = ("MountedAppRunner",)

_logger = logging.getLogger(__name__)
_DISCOVERY_METHODS = frozenset({"GET", "HEAD", "OPTIONS"})
_EXCLUDED_STATE_KEYS = frozenset({"_vertebra_mount_matched", "root_path"})


class MountedAppRunner:
    """Serve requests under a mount prefix through a mounted ``Vertebra`` app.

    The runner strips its prefix from the request its parent app sees, matches the rest
    against the mounted app's native PyO3 router, rebuilds the request for the mounted app,
    and runs the mounted app's middleware, handlers, and exception policy. The router,
    handler table, and middleware pipeline are compiled once at construction, while
    discovery documents are looked up directly on the mounted app so documents published
    after startup are served immediately.
    """

    __slots__ = (
        "_app",
        "_child_options",
        "_children",
        "_coercer",
        "_context",
        "_endpoint",
        "_handlers",
        "_inherit_before_send",
        "_inherit_state",
        "_joined_prefix",
        "_outer",
        "_parent_context",
        "_pipeline",
        "_prefix_segment_count",
        "_router",
    )

    def __init__(
        self,
        app: "Vertebra",
        *,
        prefix: str,
        joined_prefix: str,
        context: ExceptionDispatchContext,
        middlewares: "tuple[MiddlewareCallable, ...]",
        children: Sequence[tuple[str, str, Any, str]],
        parent_middlewares: "tuple[MiddlewareCallable, ...]",
        parent_context: ExceptionDispatchContext,
        executor: ThreadPoolExecutor | None = None,
        inherit_state: bool = True,
        inherit_before_send: bool = True,
        child_options: Sequence[MountOptions] | None = None,
    ) -> None:
        """Compile the mounted app's native router, handler table, and middleware pipeline.

        Args:
            app: Mounted application served under ``prefix``.
            prefix: Mount prefix relative to the parent app, ``""`` for a root mount.
            joined_prefix: Full mount prefix from the root app.
            context: Exception dispatch context of the mounted app.
            middlewares: Python middleware the mounted app runs, outer to inner.
            children: ``(relative_prefix, joined_prefix, runner, protocol)`` for each mount
                inside the mounted app. An exception a protocol child raises answers a plain
                ``500`` as a top-level protocol mount does.
            parent_middlewares: Python middleware of the parent app, outer to inner.
            parent_context: Exception dispatch context of the parent app.
            executor: Thread pool for ``sync_to_thread`` handlers; ``None`` uses the worker pool.
            inherit_state: Whether parent ``request.state`` entries propagate into ``nested``.
            inherit_before_send: Whether ``parent_context.before_send`` hooks run on responses.
            child_options: Per-child ``MountOptions`` aligned with ``children``.
        """
        self._app = app
        self._prefix_segment_count = prefix.rstrip("/").count("/")
        self._joined_prefix = joined_prefix
        self._context = context
        self._children = tuple(children)
        self._parent_context = parent_context
        self._inherit_state = bool(inherit_state)
        self._inherit_before_send = bool(inherit_before_send)
        self._child_options = tuple(child_options) if child_options is not None else ()
        router = Router()
        for handler_id, info in app.handler_index.items():
            router.add_route(info.method, info.path, handler_id)
        for idx, (rel_prefix, _joined, _runner, _proto) in enumerate(self._children):
            router.add_mount(rel_prefix, idx)
        self._router = router
        self._handlers = compile_handler_table(app._handlers, exception_context=context)
        self._endpoint: NextHandler = _compile_worker_middleware_pipeline((), self._handlers, context, executor)
        self._pipeline: NextHandler = (
            compile_middleware_chain(middlewares, self._dispatch_endpoint) if middlewares else self._dispatch_endpoint
        )
        self._coercer = prepare_response_coercer(
            functools.partial(_coerce_middleware_response, type_encoders=context.type_encoders)
        )
        self._outer: NextHandler = (
            compile_middleware_chain(parent_middlewares, self.handle) if parent_middlewares else self.handle
        )

    @property
    def children(self) -> tuple[tuple[str, str, Any, str], ...]:
        """Mounts inside the mounted app, in registration order."""
        return self._children

    async def run(self, request: Request, submit: Callable[[Any], None]) -> None:
        """Serve ``request`` inside the parent's middleware, handle progressive streams, and submit the result.

        Args:
            request: Request as the ingress delivered it, with the full path.
            submit: Callable that receives the final response.
        """
        async with mount_stream_scope(buffered=False):
            await _run_worker_middleware_request(self._outer, request, self._parent_context, submit)

    async def handle(self, request: Request) -> Response:
        """Serve ``request`` through the mounted app.

        Args:
            request: Request as the parent app sees it, with this runner's prefix still on the path.

        Returns:
            The mounted app's response, carrying the source request ID.
        """
        concrete, stripped = split_mount_prefix_as_sent(request.raw_path.decode(), self._prefix_segment_count)
        request.state["_vertebra_mount_matched"] = True
        match = self._router.resolve(request.method, stripped)
        handler_id = match.handler_id if not match.is_mount and match.handler_id is not None else 0
        path_params = request.path_params
        path_params.update(match.params)
        raw_query = request.raw_query
        nested = Request.from_parts(
            request.method,
            f"{stripped}?{raw_query.decode('latin-1')}" if raw_query else stripped,
            body=request.body,
            request_id=request.request_id,
            handler_id=handler_id,
            headers=request.headers.asgi_items(),
            tls=request.scheme == "https",
            path_params=path_params or None,
            app=self._app,
            client=request.client,
            http_version=request.http_version,
        )
        if self._inherit_state and request.state:
            for key, value in request.state.items():
                if key not in _EXCLUDED_STATE_KEYS:
                    nested.state[key] = value
        root_path = request.state.get("root_path", "") + concrete
        if root_path:
            nested.state["root_path"] = root_path
        special_slot = _WORKER_MW_SPECIAL.get()
        slot_start = len(special_slot) if special_slot is not None else 0
        try:
            response = await self._pipeline(nested)
        except asyncio.CancelledError:
            if special_slot is not None and len(special_slot) > slot_start:
                abandoned = special_slot[slot_start:]
                del special_slot[slot_start:]
                for abandoned_sentinel, special_raw, _status in abandoned:
                    await _close_abandoned_stream(special_raw)
                    await _finalize_abandoned_stream_hooks(abandoned_sentinel, 499)
            raise
        except Exception as exc:
            background_tasks = _WORKER_MW_BG_TASKS.get()
            if background_tasks is not None:
                background_tasks.clear()
            abandoned_exc: list[tuple[Response, Any, int]] = []
            if special_slot is not None and len(special_slot) > slot_start:
                abandoned_exc = special_slot[slot_start:]
                del special_slot[slot_start:]
                for _abandoned_sentinel, special_raw, _status in abandoned_exc:
                    await _close_abandoned_stream(special_raw)
            response = cast(
                "Response",
                await handle_exception_async(exc, nested, self._context, coerce_response=self._coercer),
            )
            for abandoned_sentinel, _special_raw, _status in abandoned_exc:
                await _finalize_abandoned_stream_hooks(
                    abandoned_sentinel,
                    response.status,
                    already_finalized_ctx=self._context,
                    already_finalized_req=nested,
                )
        else:
            is_stream_sentinel = (
                special_slot is not None
                and len(special_slot) > slot_start
                and _is_stream_sentinel_continuation(response, special_slot[-1][0])
            )
            if not is_stream_sentinel and special_slot is not None and len(special_slot) > slot_start:
                abandoned = special_slot[slot_start:]
                del special_slot[slot_start:]
                for abandoned_sentinel, special_raw, _status in abandoned:
                    await _close_abandoned_stream(special_raw)
                    await _finalize_abandoned_stream_hooks(abandoned_sentinel, response.status)
            elif is_stream_sentinel and special_slot is not None:
                if self._inherit_before_send and self._parent_context.before_send:
                    active_sentinel = special_slot[-1][0]
                    response = cast(
                        "Response",
                        await apply_direct_before_send_async(response, request, self._parent_context.before_send),
                    )
                    _record_stream_hook_context(active_sentinel, self._parent_context, request)
                return response
        if self._inherit_before_send and self._parent_context.before_send:
            response = cast(
                "Response",
                await apply_before_send_async(response, request, self._parent_context.before_send),
            )
        return response

    def _find_discovery_document(self, request: Request) -> "DiscoveryDocument | None":
        """Return a published discovery document answering ``request``, or ``None``."""
        method = request.method
        if method not in _DISCOVERY_METHODS:
            return None
        docs = self._app._discovery_documents
        if not docs:
            return None
        doc = find_document(docs, normalize_request_path(request.path))
        if doc is None or (method == "OPTIONS" and not doc.preflight_headers):
            return None
        return doc

    async def _dispatch_endpoint(self, request: Request) -> Response:
        """Route the rebuilt request to a handler, a discovery document, a child mount, a 405, or 404."""
        if request.handler_id in self._handlers:
            return await self._endpoint(request)
        doc = self._find_discovery_document(request)
        if doc is not None:
            response = _discovery_response(doc, request)
            if self._context.before_send:
                response = cast(
                    "Response",
                    await apply_before_send_async(response, request, self._context.before_send),
                )
            return response
        match = self._router.resolve(request.method, request.path)
        if match.kind == "found" and match.is_mount and match.mount_index is not None:
            return await self._dispatch_child(match.mount_index, request)
        if match.kind == "method_not_allowed":
            exc = MethodNotAllowedException(headers={"allow": ", ".join(sorted(match.allowed_methods))})
            return cast(
                "Response",
                await handle_exception_async(exc, request, self._context, coerce_response=self._coercer),
            )
        return await self._endpoint(request)

    async def _dispatch_child(self, mount_index: int, request: Request) -> Response:
        """Serve the rebuilt request through a child mount with streaming, state, and hook propagation."""
        _, _, runner, protocol = self._children[mount_index]
        if protocol == "vertebra":
            return cast("Response", await runner.handle(request))
        child_opts = self._child_options[mount_index] if mount_index < len(self._child_options) else None
        inherit_state = child_opts.inherit_state if child_opts is not None else getattr(runner, "_inherit_state", True)
        inherit_before_send = (
            child_opts.inherit_before_send if child_opts is not None else getattr(runner, "_inherit_before_send", True)
        )
        raw_query = request.raw_query
        root_path = request.state.get("root_path", self._joined_prefix)
        full_path = f"{root_path}{request.raw_path.decode()}"
        child_request = Request.from_parts(
            request.method,
            f"{full_path}?{raw_query.decode('latin-1')}" if raw_query else full_path,
            body=request.body,
            request_id=request.request_id,
            handler_id=0,
            path_params=request.path_params or None,
            headers=request.headers.asgi_items(),
            tls=request.scheme == "https",
            client=request.client,
            http_version=request.http_version,
        )
        if inherit_state and request.state:
            for key, value in request.state.items():
                if key not in _EXCLUDED_STATE_KEYS:
                    child_request.state[key] = value
        if root_path:
            child_request.state["root_path"] = root_path
        try:
            if protocol == "asgi":
                asgi_runner = runner._runner if isinstance(runner, _AsgiMountRunner) else runner
                response = await drive_asgi_mount(asgi_runner, child_request)
            elif protocol == "rsgi":
                response = await drive_rsgi_mount(runner, child_request)
            else:
                response = await drive_wsgi_mount(runner, child_request)
        except Exception:
            _logger.exception("%s application raised an unhandled exception", protocol.upper())
            response = Response(
                500,
                b"Internal Server Error",
                [("content-type", "text/plain")],
                request.request_id,
            )
        if inherit_before_send and self._context.before_send:
            response = cast(
                "Response",
                await apply_before_send_async(response, request, self._context.before_send),
            )
        return response
