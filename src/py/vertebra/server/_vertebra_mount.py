"""Runner that serves a ``Vertebra`` app mounted under another app inside the worker."""

import asyncio
import functools
import logging
from collections.abc import Callable, Coroutine, Sequence
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING, Any, Protocol, cast

from vertebra import _vertebra
from vertebra._vertebra import Request, Response
from vertebra.framework._exceptions import MethodNotAllowedException
from vertebra.framework.middleware._pipeline import compile_middleware_chain
from vertebra.server._discovery import find_document
from vertebra.server._dispatch import (
    _WORKER_MW_BG_TASKS,
    _WORKER_MW_SPECIAL,
    _compile_worker_middleware_pipeline,
    _discovery_response,
    _run_worker_middleware_request,
)
from vertebra.server._exception_policy import (
    ExceptionDispatchContext,
    apply_before_send_async,
    handle_exception_async,
)
from vertebra.server._handler_spec import _coerce_middleware_response, compile_handler_table
from vertebra.server._responses import get_worker_executor

if TYPE_CHECKING:
    from vertebra.framework._app import Vertebra
    from vertebra.framework.middleware._types import MiddlewareCallable, NextHandler
    from vertebra.server._asgi._queues import AsgiResponse
    from vertebra.server._discovery import DiscoveryDocument

__all__ = ("MountedAppRunner",)

_logger = logging.getLogger(__name__)
_DISCOVERY_METHODS = frozenset({"GET", "HEAD", "OPTIONS"})


class _NativeRouteMatchResult(Protocol):
    """Typed view of ``vertebra._vertebra.RouteMatchResult``."""

    @property
    def kind(self) -> str: ...
    @property
    def handler_id(self) -> int | None: ...
    @property
    def is_mount(self) -> bool: ...
    @property
    def mount_index(self) -> int | None: ...
    @property
    def matched_prefix_len(self) -> int | None: ...
    @property
    def params(self) -> list[tuple[str, str]]: ...
    @property
    def allowed_methods(self) -> list[str]: ...


class _NativeRouter(Protocol):
    """Typed view of ``vertebra._vertebra.Router``."""

    def add_route(self, method: str, path: str, handler_id: int) -> None: ...
    def add_mount(self, prefix: str, mount_index: int) -> None: ...
    def resolve(self, method: str, path: str) -> _NativeRouteMatchResult: ...
    def allowed_methods(self, path: str) -> list[str]: ...
    @property
    def route_count(self) -> int: ...
    @property
    def mount_count(self) -> int: ...


_NATIVE_EXT: Any = _vertebra
Router: Callable[[], _NativeRouter] = _NATIVE_EXT.Router
normalize_request_path: Callable[[str], str] = _NATIVE_EXT.normalize_request_path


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
        "_children",
        "_coercer",
        "_context",
        "_endpoint",
        "_handlers",
        "_joined_prefix",
        "_outer",
        "_parent_context",
        "_pipeline",
        "_prefix",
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
    ) -> None:
        """Compile the mounted app's native router, handler table, and middleware pipeline.

        Args:
            app: Mounted application served under ``prefix``.
            prefix: Mount prefix relative to the parent app, ``""`` for a root mount.
            joined_prefix: Full mount prefix from the root app.
            context: Exception dispatch context of the mounted app.
            middlewares: Python middleware the mounted app runs, outer to inner.
            children: ``(relative_prefix, joined_prefix, runner, protocol)`` for each mount
                inside the mounted app. An exception a WSGI child raises answers a plain
                ``500`` as a top-level WSGI mount does.
            parent_middlewares: Python middleware of the parent app, outer to inner.
            parent_context: Exception dispatch context of the parent app.
            executor: Thread pool for ``sync_to_thread`` handlers; ``None`` uses the worker pool.
        """
        self._app = app
        self._prefix = prefix
        self._prefix_segment_count: int | None = (
            len([seg for seg in prefix.strip("/").split("/") if seg]) if "{" in prefix else None
        )
        self._joined_prefix = joined_prefix
        self._context = context
        self._children: tuple[tuple[str, str, Any, str], ...] = tuple(
            sorted(children, key=lambda child: len(child[0]), reverse=True)
        )
        self._parent_context = parent_context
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
        self._coercer = functools.partial(_coerce_middleware_response, type_encoders=context.type_encoders)
        self._outer: NextHandler = (
            compile_middleware_chain(parent_middlewares, self.handle) if parent_middlewares else self.handle
        )

    @property
    def children(self) -> tuple[tuple[str, str, Any, str], ...]:
        """Mounts inside the mounted app, longest relative prefix first."""
        return self._children

    def _strip_prefix(self, path: str) -> str:
        """Strip this runner's mount prefix from ``path``, returning a path starting with ``/``."""
        if not self._prefix:
            return path or "/"
        if self._prefix_segment_count is not None:
            parts = path.lstrip("/").split("/")
            trailing = parts[self._prefix_segment_count :]
            return "/" + "/".join(trailing) if trailing else "/"
        return path[len(self._prefix) :] or "/"

    def run(self, request: Request, submit: Callable[[Any], None]) -> Coroutine[Any, Any, None]:
        """Return a coroutine that serves ``request`` inside the parent's middleware and submits the result.

        Args:
            request: Request as the ingress delivered it, with the full path.
            submit: Callable that receives the final response.

        Returns:
            Coroutine that runs the parent middleware, this runner, and any background tasks.
        """
        return _run_worker_middleware_request(self._outer, request, self._parent_context, submit)

    async def handle(self, request: Request) -> Response:
        """Serve ``request`` through the mounted app.

        Args:
            request: Request as the parent app sees it, with this runner's prefix still on the path.

        Returns:
            The mounted app's response, carrying the source request ID.
        """
        stripped = self._strip_prefix(request.path)
        request.state["_vertebra_mount_matched"] = True
        match = self._router.resolve(request.method, stripped)
        if match.kind == "found" and not match.is_mount and match.handler_id is not None:
            handler_id = match.handler_id
            path_params: dict[str, str] | None = dict(match.params) if match.params else None
        else:
            handler_id = 0
            path_params = None
        raw_query = request.raw_query
        nested = Request.from_parts(
            request.method,
            f"{stripped}?{raw_query.decode('latin-1')}" if raw_query else stripped,
            body=request.body,
            request_id=request.request_id,
            handler_id=handler_id,
            headers=request.headers.asgi_items(),
            tls=request.scheme == "https",
            path_params=path_params,
            app=self._app,
            client=request.client,
            http_version=request.http_version,
        )
        try:
            return await self._pipeline(nested)
        except Exception as exc:
            background_tasks = _WORKER_MW_BG_TASKS.get()
            if background_tasks is not None:
                background_tasks.clear()
            special_slot = _WORKER_MW_SPECIAL.get()
            if special_slot is not None:
                special_slot.clear()
            return cast(
                "Response",
                await handle_exception_async(exc, nested, self._context, coerce_response=self._coercer),
            )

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
            return await self._dispatch_child(self._children[match.mount_index], request)
        if match.kind == "method_not_allowed":
            exc = MethodNotAllowedException(headers={"allow": ", ".join(sorted(match.allowed_methods))})
            return cast(
                "Response",
                await handle_exception_async(exc, request, self._context, coerce_response=self._coercer),
            )
        return await self._endpoint(request)

    async def _dispatch_child(self, child: tuple[str, str, Any, str], request: Request) -> Response:
        """Serve the rebuilt request through a child mount and return a buffered response."""
        _, _, runner, protocol = child
        if protocol == "vertebra":
            return cast("Response", await runner.handle(request))
        raw_query = request.raw_query
        full_path = f"{self._joined_prefix}{request.path}"
        child_request = Request.from_parts(
            request.method,
            f"{full_path}?{raw_query.decode('latin-1')}" if raw_query else full_path,
            body=request.body,
            request_id=request.request_id,
            handler_id=0,
            headers=request.headers.asgi_items(),
            tls=request.scheme == "https",
            client=request.client,
            http_version=request.http_version,
        )
        if protocol == "asgi":
            return _asgi_to_response(await runner.run_single(child_request), request.request_id)
        if protocol == "rsgi":
            return cast("Response", await runner.run_single(child_request))
        try:
            return await asyncio.get_running_loop().run_in_executor(get_worker_executor(), runner, child_request)
        except Exception:
            _logger.exception("WSGI application raised an unhandled exception")
            return Response(
                500,
                b"Internal Server Error",
                [("content-type", "text/plain")],
                request.request_id,
            )


def _asgi_to_response(response: "AsgiResponse", request_id: int) -> Response:
    """Convert a collected ASGI response into a native ``Response``."""
    headers: Any = response.raw_headers or (list(response.headers) or None)
    if response.file_path is not None:
        return Response.from_file(response.file_path, status=response.status, headers=headers, request_id=request_id)
    if response.zero_copy_buffer is not None:
        return Response.from_buffer(response.status, response.zero_copy_buffer, headers, request_id)
    return Response(response.status, bytes(response.body), headers, request_id)
