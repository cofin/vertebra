"""Resolve child apps and build mount runners and WebSocket targets."""

import asyncio
import functools
import logging
from collections.abc import Callable, Iterable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING, Any, cast

import msgspec

from vertebra._vertebra import Request, Response, Router, normalize_request_path
from vertebra.framework.app import Vertebra
from vertebra.framework.app.core import MountOptions
from vertebra.framework.exceptions import MethodNotAllowedException
from vertebra.framework.middleware.builtin import build_builtin_middlewares
from vertebra.framework.middleware.pipeline import compile_middleware_chain
from vertebra.server.discovery import find_document
from vertebra.server.dispatch.batch import (
    _compile_worker_middleware_pipeline,
    _discovery_response,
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
from vertebra.server.dispatch.handlers import compile_handler_table
from vertebra.server.dispatch.websocket import wrap_websocket_app
from vertebra.server.mounts.middleware import (
    drive_asgi_mount,
    drive_rsgi_mount,
    drive_wsgi_mount,
    mount_stream_scope,
)
from vertebra.server.mounts.spec import (
    WorkerStartupError,
    _AsgiMountRunner,
    _instantiate_mount_runners,
    _normalize_mount_prefix,
    resolve_mount_target,
)
from vertebra.server.offload import is_rust_offload_active
from vertebra.server.protocols.asgi.runner import AsgiRunner
from vertebra.server.protocols.asgi.ws_bridge import AsgiWebSocketTarget
from vertebra.server.protocols.detect import InterfaceMode, detect_interface
from vertebra.server.protocols.rsgi.adapter import RsgiAdapter
from vertebra.server.protocols.rsgi.websocket import RsgiWebSocketApp
from vertebra.server.responses import PendingStream, _coerce_middleware_response
from vertebra.utils.module_loader import ensure_module, import_module

if TYPE_CHECKING:
    from vertebra.framework.middleware.pipeline import MiddlewareCallable, NextHandler
    from vertebra.server.discovery import DiscoveryDocument
    from vertebra.server.worker.runner import Worker
    from vertebra.server.worker.runtime import _WorkerRuntime

__all__ = (
    "MountedAppRunner",
    "_WebSocketMountTarget",
    "_build_exception_context",
    "_collect_mount_tree",
    "_collect_websocket_targets",
    "_resolve_app_middlewares",
    "build_mount_runners",
    "enter_mount_lifespans",
    "lifespan_loop",
)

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
        pending = PendingStream.current()
        checkpoint = pending.checkpoint() if pending is not None else 0
        try:
            response = await self._pipeline(nested)
        except asyncio.CancelledError:
            if pending is not None:
                await pending.abandon(since=checkpoint, status_code=499)
            raise
        except Exception as exc:
            if pending is not None:
                pending.background_tasks.clear()
            abandoned_exc = await pending.close_streams(since=checkpoint) if pending is not None else []
            response = cast(
                "Response",
                await handle_exception_async(exc, nested, self._context, coerce_response=self._coercer),
            )
            if pending is not None and abandoned_exc:
                await pending.finalize_hooks(
                    abandoned_exc,
                    response.status,
                    already_finalized_ctx=self._context,
                    already_finalized_req=nested,
                )
        else:
            if pending is not None and pending.has_entries(since=checkpoint):
                response = pending.unwrap_background(response, request.request_id)
                if pending.matches(response, since=checkpoint):
                    if self._inherit_before_send and self._parent_context.before_send:
                        response = cast(
                            "Response",
                            await apply_direct_before_send_async(response, request, self._parent_context.before_send),
                        )
                        pending.record_hook_context(self._parent_context, request, since=checkpoint)
                        pending.ensure_marker(response, since=checkpoint)
                    return response
                await pending.abandon(since=checkpoint, status_code=PendingStream.status_code_for(response))
                response = PendingStream.strip_marker(response)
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


def _resolve_mounts(
    mounts: Sequence[tuple[str, Any, str]],
    *,
    native: bool,
    parent_prefix: str = "",
) -> list[tuple[str, Any, str]]:
    """Import lazy ``module:attr`` mount targets and run the integration hook on each import.

    Args:
        mounts: ``(prefix, target, protocol)`` entries as declared on their parent app.
        native: Whether native dispatch is enabled, forwarded to ``ensure_vertebra_integration``.
        parent_prefix: Joined prefix of the parent app, prepended to prefixes in errors.

    Returns:
        The entries in order with every target resolved and declared protocols kept.

    Raises:
        WorkerStartupError: A lazy target failed to import; ``prefix`` is its joined prefix.
    """
    resolved: list[tuple[str, Any, str]] = []
    for prefix, target, protocol in mounts:
        try:
            resolved_target = resolve_mount_target(target, prefix=prefix)
        except Exception as exc:
            raise WorkerStartupError(f"{parent_prefix}{prefix}", "import") from exc
        if isinstance(target, str):
            integrations = ensure_module("vertebra.supervisor.integration")
            integrations.ensure_vertebra_integration(resolved_target, native=native)
        resolved.append((prefix, resolved_target, protocol))
    return resolved


def _collect_mount_tree(
    parent_key: int,
    parent_prefix: str,
    mounts: Sequence[tuple[str, Any, str]],
    *,
    native: bool,
    configured: InterfaceMode,
    mount_tree: dict[int, list[tuple[str, Any, str]]],
    lazy_targets: dict[tuple[int, str, str], Any],
) -> list[tuple[str, Any, str]]:
    """Resolve one app's mounts and record them and every ``Vertebra`` descendant in ``mount_tree``.

    Each app is walked once, the first place it appears, so lazy targets resolve once.

    Args:
        parent_key: ``id()`` of the app that declares ``mounts``.
        parent_prefix: Joined prefix where that app is served, ``""`` for the root.
        mounts: The app's declared ``(prefix, target, protocol)`` entries.
        native: Whether native dispatch is enabled.
        configured: Configured gateway interface used to detect ``"auto"`` protocols.
        mount_tree: Receives ``id(app)`` to ``(relative_prefix, target, protocol)`` children, with
            ``Vertebra`` targets marked ``"vertebra"``.
        lazy_targets: Receives ``(id(app), declared_prefix, target_spec)`` to each resolved lazy target.

    Returns:
        The app's mounts with targets resolved and declared protocols kept.
    """
    resolved = _resolve_mounts(mounts, native=native, parent_prefix=parent_prefix)
    children: list[tuple[str, Any, str]] = []
    mount_tree[parent_key] = children
    for (prefix, raw_target, _declared), (_prefix, target, protocol) in zip(mounts, resolved, strict=True):
        if isinstance(raw_target, str):
            lazy_targets[(parent_key, prefix, raw_target)] = target
        if isinstance(target, Vertebra):
            children.append((prefix, target, "vertebra"))
            if id(target) not in mount_tree:
                _collect_mount_tree(
                    id(target),
                    f"{parent_prefix}{_normalize_mount_prefix(prefix)}",
                    target.mounts,
                    native=native,
                    configured=configured,
                    mount_tree=mount_tree,
                    lazy_targets=lazy_targets,
                )
            continue
        resolved_protocol = detect_interface(target, configured=configured) if protocol == "auto" else protocol
        children.append((prefix, target, resolved_protocol))
    return resolved


class _WebSocketMountTarget(msgspec.Struct, frozen=True):
    """One ASGI or RSGI mount that serves WebSockets under its joined prefix.

    Attributes:
        prefix: Joined mount prefix; empty for the root.
        target: Bridge target serving the mount.
        label: Description of the mounted application for startup errors.
        parent_prefix: Joined prefix of the mounted ``Vertebra`` app the mount belongs to, or
            ``None`` for a top-level mount.
    """

    prefix: str
    target: AsgiWebSocketTarget
    label: str
    parent_prefix: str | None = None


def _describe_mounted_app(app: Any, parent_prefix: str | None) -> str:
    """Return ``module:qualname`` for ``app``, noting the mounted ``Vertebra`` app that owns it."""
    name = getattr(app, "__qualname__", None) or type(app).__qualname__
    module = getattr(app, "__module__", None) or type(app).__module__
    label = f"{module}:{name}"
    if parent_prefix is None:
        return label
    return f"{label} (in the Vertebra app mounted at {parent_prefix or '/'})"


def _collect_websocket_targets(
    entries: Iterable[tuple[str, Any, str]],
    targets: list[_WebSocketMountTarget],
    blocked_prefixes: list[str],
    parent_prefix: str | None = None,
) -> None:
    """Record WebSocket targets and blocked prefixes for mounts and their mounted descendants.

    Args:
        entries: ``(joined_prefix, runner, protocol)`` for each mount of one app.
        targets: Receives one entry for each ASGI and RSGI mount.
        blocked_prefixes: Receives the joined prefix of each WSGI mount and each non-empty
            ``Vertebra`` mount prefix.
        parent_prefix: Joined prefix of the mounted ``Vertebra`` app owning ``entries``, or
            ``None`` for the top-level mounts.
    """
    for prefix, runner, protocol in entries:
        if protocol == "wsgi":
            blocked_prefixes.append(prefix)
        elif protocol == "vertebra":
            if prefix:
                blocked_prefixes.append(prefix)
            _collect_websocket_targets(
                ((joined, child, child_protocol) for _relative, joined, child, child_protocol in runner.children),
                targets,
                blocked_prefixes,
                prefix,
            )
        elif protocol == "rsgi" and isinstance(runner, RsgiAdapter):
            ws_app: Any = RsgiWebSocketApp(runner._target)
            ws_mws = getattr(runner, "_ws_middlewares", ())
            if ws_mws:
                ws_app = wrap_websocket_app(ws_mws, ws_app)
            targets.append(
                _WebSocketMountTarget(
                    prefix=prefix,
                    target=AsgiWebSocketTarget(app=ws_app, root_path=prefix),
                    label=_describe_mounted_app(runner._app, parent_prefix),
                    parent_prefix=parent_prefix,
                )
            )
        elif protocol == "asgi":
            asgi_runner = runner._runner if isinstance(runner, _AsgiMountRunner) else runner
            if isinstance(asgi_runner, AsgiRunner):
                ws_app = asgi_runner.dispatch_app
                ws_mws = getattr(runner, "_ws_middlewares", ()) or getattr(asgi_runner, "_ws_middlewares", ())
                if ws_mws:
                    ws_app = wrap_websocket_app(ws_mws, ws_app)
                targets.append(
                    _WebSocketMountTarget(
                        prefix=prefix,
                        target=AsgiWebSocketTarget(
                            app=ws_app,
                            root_path=prefix,
                            lifespan_state=asgi_runner.lifespan_state,
                        ),
                        label=_describe_mounted_app(asgi_runner._app, parent_prefix),
                        parent_prefix=parent_prefix,
                    )
                )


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


def _resolve_app_middlewares(
    app_obj: Any,
    *,
    rust_offload_active: bool | None = None,
) -> "tuple[MiddlewareCallable, ...]":
    """Assemble the built-in fallbacks and user middleware a Vertebra app runs in Python.

    Rust offloads built-ins only for the root app, so a mounted app resolves with
    ``rust_offload_active=False`` and runs every fallback itself.

    Args:
        app_obj: Application whose middleware is resolved; anything but a ``Vertebra`` app has none.
        rust_offload_active: Whether Rust serves this app's built-ins. ``None`` reads the process flag.

    Returns:
        Built-in fallbacks followed by the app's middleware, outer to inner. Under offload, entries
        whose class sets ``rust_offloaded = True`` are left out.
    """
    if not isinstance(app_obj, Vertebra):
        return ()
    offload_active = is_rust_offload_active() if rust_offload_active is None else rust_offload_active
    builtin = build_builtin_middlewares(
        proxy_headers_config=app_obj.proxy_headers_config,
        allowed_hosts_config=app_obj.allowed_hosts_config,
        cors_config=app_obj.cors_config,
        compression_config=app_obj.compression_config,
        request_logging_config=app_obj.request_logging_config,
        rust_offload_active=offload_active,
    )
    app_middleware = app_obj.middleware
    if offload_active:
        app_middleware = tuple(mw for mw in app_middleware if not getattr(type(mw), "rust_offloaded", False))
    if not builtin and not app_middleware:
        return ()
    return (*builtin, *app_middleware)


def build_mount_runners(
    worker: "Worker",
    runtime: "_WorkerRuntime",
    parent: Any,
    *,
    parent_joined: str,
    parent_middlewares: "tuple[MiddlewareCallable, ...]",
    parent_context: ExceptionDispatchContext,
    lifespan_states: Mapping[str, dict[str, Any]] | None,
    parent_ws_middlewares: tuple[Any, ...] = (),
) -> list[tuple[str, str, Any, str]]:
    """Build a runner for each of one app's mounts, with a ``MountedAppRunner`` per ``Vertebra`` mount.

    Joined prefixes come from the walk path, so an app mounted at several paths gets a
    separate runner tree for each.

    Args:
        worker: Active worker process instance.
        runtime: Worker runtime holding the mount tree, nested lifespan states, loop pool, and executor.
        parent: App whose mounts are built.
        parent_joined: Joined prefix where ``parent`` is served, ``""`` for the root.
        parent_middlewares: Python middleware of ``parent``, outer to inner. Below the top level
            this is empty, because a mounted app's own runner already runs its middleware.
        parent_context: Exception dispatch context of ``parent``.
        lifespan_states: Top-level states keyed by declared prefix, or ``None`` below the top level,
            where ASGI states come from ``runtime.nested_lifespan_states``.
        parent_ws_middlewares: Inherited WebSocket middleware wrappers from enclosing ``Vertebra`` apps.

    Returns:
        ``(relative_prefix, joined_prefix, runner, protocol)`` for each mount in declared order.
        Nested ASGI runners are plain ``AsgiRunner`` instances.

    Raises:
        WorkerStartupError: An RSGI child's ``__rsgi_init__`` failed.
    """
    effective_parent_ws = parent_ws_middlewares or (parent.websocket_middleware if isinstance(parent, Vertebra) else ())
    runners: list[tuple[str, str, Any, str]] = []
    for index, (prefix, target, protocol) in enumerate(runtime.mount_tree[id(parent)]):
        opts = parent.mount_options_at(index) if isinstance(parent, Vertebra) else MountOptions()
        base_ws = effective_parent_ws if opts.inherit_websocket_middleware else ()
        child_ws_middlewares = (*base_ws, *opts.websocket_middleware)
        if isinstance(target, Vertebra) and target.websocket_middleware:
            child_ws_middlewares = (*child_ws_middlewares, *target.websocket_middleware)
        relative = _normalize_mount_prefix(prefix)
        joined = f"{parent_joined}{relative}"
        if protocol == "vertebra":
            context = _build_exception_context(target, parent_context.error_handler)
            children = build_mount_runners(
                worker,
                runtime,
                target,
                parent_joined=joined,
                parent_middlewares=(),
                parent_context=context,
                lifespan_states=None,
                parent_ws_middlewares=child_ws_middlewares,
            )
            child_options = tuple(target.mount_options_at(idx) for idx in range(len(runtime.mount_tree[id(target)])))
            runner: Any = MountedAppRunner(
                target,
                prefix=relative,
                joined_prefix=joined,
                context=context,
                middlewares=_resolve_app_middlewares(target, rust_offload_active=False),
                children=children,
                parent_middlewares=parent_middlewares,
                parent_context=parent_context,
                executor=runtime.executor,
                inherit_state=opts.inherit_state,
                inherit_before_send=opts.inherit_before_send,
                child_options=child_options,
            )
            runners.append((relative, joined, runner, protocol))
            continue
        if lifespan_states is not None:
            runner_prefix = prefix
            state = lifespan_states.get(prefix)
        else:
            runner_prefix = joined
            state = runtime.nested_lifespan_states.get(id(target))
        [(_, runner, resolved)] = _instantiate_mount_runners(
            [(runner_prefix, target, protocol)],
            runtime.loop_pool,
            lifespan_states={runner_prefix: state} if state is not None else None,
        )
        if lifespan_states is None and isinstance(runner, _AsgiMountRunner):
            runner = runner.runner
        if isinstance(runner, _AsgiMountRunner):
            runner._inherit_before_send = opts.inherit_before_send
            runner._inherit_state = opts.inherit_state
            runner._ws_middlewares = child_ws_middlewares
            runner.runner._inherit_before_send = opts.inherit_before_send
            runner.runner._inherit_state = opts.inherit_state
            runner.runner._ws_middlewares = child_ws_middlewares
        else:
            runner._inherit_before_send = opts.inherit_before_send
            runner._inherit_state = opts.inherit_state
            if resolved in {"asgi", "rsgi"}:
                runner._ws_middlewares = child_ws_middlewares
        runners.append((relative, joined, runner, resolved))
    return runners


def enter_mount_lifespans(
    worker: "Worker",
    runtime: "_WorkerRuntime",
    parent_key: int,
    lifespan_states: dict[str, dict[str, Any]] | None,
    *,
    parent_joined: str,
    ancestors: tuple[Vertebra, ...],
) -> None:
    """Enter the lifespans of one app's ``Vertebra`` and ASGI children, each before its own children.

    A ``Vertebra`` child's discovery documents are activated at its joined prefix before its
    lifespan starts. Joined prefixes come from the walk path, so an app mounted at several
    paths is activated at each.

    Args:
        worker: Active worker process instance.
        runtime: Worker runtime holding the mount tree, loop pool, and lifespan exit stack.
        parent_key: ``id()`` of the app whose children are entered.
        lifespan_states: Receives top-level states keyed by declared prefix, or ``None`` below
            the top level, where ASGI states go to ``runtime.nested_lifespan_states`` keyed by
            ``id(target)``.
        parent_joined: Joined prefix where the parent is served, ``""`` for the root.
        ancestors: ``Vertebra`` apps enclosing the children, outermost first.

    Raises:
        WorkerStartupError: A child lifespan failed; ``prefix`` is its joined prefix.
    """
    enter_shared_lifespan = import_module("vertebra.server.worker.lifespan")._enter_shared_lifespan
    loop = lifespan_loop(worker, runtime)
    for prefix, target, protocol in runtime.mount_tree[parent_key]:
        if protocol not in {"vertebra", "asgi"}:
            continue
        joined_prefix = f"{parent_joined}{_normalize_mount_prefix(prefix)}"
        if protocol == "vertebra":
            target._activate_discovery(joined_prefix, ancestors=ancestors)
        try:
            state = runtime.lifespan_stack.enter_context(enter_shared_lifespan(target, loop=loop))
        except Exception as exc:
            raise WorkerStartupError(joined_prefix, "lifespan") from exc
        if lifespan_states is not None:
            lifespan_states[prefix] = state
        elif protocol == "asgi":
            runtime.nested_lifespan_states[id(target)] = state
        if protocol == "vertebra":
            enter_mount_lifespans(
                worker, runtime, id(target), None, parent_joined=joined_prefix, ancestors=(*ancestors, target)
            )


def lifespan_loop(worker: "Worker", runtime: "_WorkerRuntime") -> asyncio.AbstractEventLoop | None:
    """Return this worker's primary loop for single-worker runs, or ``None`` for a shared lifespan loop."""
    if worker._worker_count > 1:
        return None
    return runtime.loop_pool.primary_loop
