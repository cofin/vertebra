"""Runner that serves a ``Vertebra`` app mounted under another app inside the worker."""

import asyncio
import functools
import logging
from collections.abc import Callable, Coroutine, Sequence
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING, Any, cast

from vertebra._vertebra import Request, Response
from vertebra.framework._exceptions import MethodNotAllowedException
from vertebra.framework.middleware._pipeline import compile_middleware_chain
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
from vertebra.server._route_matcher import (
    DiscoveryMatch,
    MethodNotAllowedMatch,
    RouteMatch,
    RouteMatcher,
    RouteResolution,
    match_mount_prefix,
    mount_takes_precedence,
)

if TYPE_CHECKING:
    from vertebra.framework._app import Vertebra
    from vertebra.framework.middleware._types import MiddlewareCallable, NextHandler
    from vertebra.server._asgi._queues import AsgiResponse

__all__ = ("MountedAppRunner",)

_logger = logging.getLogger(__name__)


class MountedAppRunner:
    """Serve requests under a mount prefix through a mounted ``Vertebra`` app.

    The runner strips its prefix from the request its parent app sees, matches the rest
    against the mounted app's routes, rebuilds the request for the mounted app, and runs the
    mounted app's middleware, handlers, and exception policy. Handler and middleware tables are
    built once at construction. The route matcher is rebuilt when the mounted app publishes a
    discovery document, so documents published after startup are served.
    """

    __slots__ = (
        "_app",
        "_children",
        "_coercer",
        "_context",
        "_endpoint",
        "_handlers",
        "_joined_prefix",
        "_matcher",
        "_outer",
        "_parent_context",
        "_pipeline",
        "_prefix",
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
        """Compile the mounted app's route matcher, handler table, and middleware pipeline.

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
        self._joined_prefix = joined_prefix
        self._context = context
        self._children: tuple[tuple[str, str, Any, str], ...] = tuple(
            sorted(children, key=lambda child: len(child[0]), reverse=True)
        )
        self._parent_context = parent_context
        self._matcher = (app._discovery_revision, RouteMatcher.from_app(app))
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
        stripped = request.path[len(self._prefix) :] or "/"
        request.state["_vertebra_mount_matched"] = True
        resolution = self._current_matcher().resolve(request.method, stripped)
        if isinstance(resolution, RouteMatch) and self._child_for(stripped, resolution) is None:
            handler_id = resolution.handler_id
            path_params = resolution.raw_path_params or None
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

    async def _dispatch_endpoint(self, request: Request) -> Response:
        """Route the rebuilt request to a handler, a discovery document, a 405, or the mounted 404."""
        if request.handler_id in self._handlers:
            return await self._endpoint(request)
        resolution = self._current_matcher().resolve(request.method, request.path)
        child = self._child_for(request.path, resolution)
        if child is not None:
            return await self._dispatch_child(child, request)
        if isinstance(resolution, DiscoveryMatch):
            response = _discovery_response(resolution.document, request)
            if self._context.before_send:
                response = cast(
                    "Response",
                    await apply_before_send_async(response, request, self._context.before_send),
                )
            return response
        if isinstance(resolution, MethodNotAllowedMatch):
            exc = MethodNotAllowedException(headers={"allow": ", ".join(resolution.allowed)})
            return cast(
                "Response",
                await handle_exception_async(exc, request, self._context, coerce_response=self._coercer),
            )
        return await self._endpoint(request)

    def _current_matcher(self) -> RouteMatcher:
        """Return the route matcher, rebuilt first when the mounted app's discovery documents changed."""
        revision, matcher = self._matcher
        current = self._app._discovery_revision
        if revision != current:
            matcher = RouteMatcher.from_app(self._app)
            self._matcher = (current, matcher)
        return matcher

    def _child_for(self, path: str, resolution: RouteResolution) -> tuple[str, str, Any, str] | None:
        """Return the child mount whose relative prefix matches ``path`` and takes it over ``resolution``."""
        for child in self._children:
            if match_mount_prefix(path, child[0]) is not None:
                return child if mount_takes_precedence(resolution, child[0]) else None
        return None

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
