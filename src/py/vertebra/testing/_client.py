"""In-process synchronous and asynchronous HTTP test clients driving Vertebra's real dispatch pipeline."""

import asyncio
import contextlib
import functools
import inspect
import urllib.parse
from collections.abc import AsyncIterator, Callable, Coroutine, Iterator, Mapping, Sequence
from types import TracebackType
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, Protocol, Self, cast

import msgspec

from vertebra._vertebra import (
    STREAM_FLAG_ERROR,
    STREAM_FLAG_HEADERS_SENT,
    Request,
    Response,
)
from vertebra.framework._exceptions import (
    HTTPException,
    MethodNotAllowedException,
    NotFoundException,
)
from vertebra.framework._router import _make_handler_id
from vertebra.framework.middleware._builtin import ProxyHeadersMiddleware
from vertebra.framework.middleware._pipeline import compile_middleware_chain
from vertebra.server._discovery import DiscoveryDocument, find_document
from vertebra.server._exception_policy import (
    ExceptionDispatchContext,
    apply_before_send_async,
    apply_before_send_sync,
    handle_exception_async,
    handle_exception_sync,
)
from vertebra.server._fastpath import serialize_fastpath_special_result
from vertebra.server._handler_spec import HandlerSpec, compile_handler_table
from vertebra.server._offload import is_rust_offload_active
from vertebra.server._responses import (
    _RAW_BUFFER_TYPES,
    _apply_background_overrides,
    _apply_content_type,
    _direct_submit_status,
    _dispatch_special_return,
    _extract_unary_tuple_response,
    _is_background_response,
    _is_potential_special_return,
    _notify_direct_submit,
    _notify_direct_submit_async,
    _run_background_tasks_async,
    _run_background_tasks_sync,
    _runs_before_send,
    _stream_sync_iterable,
    _to_str_header_pairs,
)
from vertebra.server._rsgi._websocket import RsgiWebSocketApp
from vertebra.server._websocket_routes import WebSocketRouteApp, WebSocketRouter
from vertebra.server.worker import _build_exception_context, _resolve_app_middlewares
from vertebra.testing._ingress import SOCKET_QUEUE_DEPTH, IngressRealtimeApp, IngressRealtimeHarness
from vertebra.testing._mounts import (
    CompiledTestMount,
    MountLifespanManager,
    _dispatch_wsgi_mount,
    _mount_cache_key,
    _NativeRouter,
    _new_native_router,
    _normalize_mount_prefix,
    _normalize_request_path,
    _split_matched_prefix,
    compile_test_mounts,
    dispatch_http_mount,
)
from vertebra.testing._response import TestResponse, apply_set_cookies
from vertebra.testing._websocket import (
    AsyncWebSocketTestSession,
    SyncWebSocketTestSession,
    WebSocketDenialError,
    WebSocketResolvedRoute,
    WebSocketTestRouter,
    build_websocket_scope,
)
from vertebra.utils.serializers import encode_json_bytes, encode_json_bytes_with_encoders

if TYPE_CHECKING:
    from vertebra.framework._app import Vertebra
    from vertebra.framework.middleware._types import NextHandler
    from vertebra.framework.queues.background import BackgroundResponse

__all__ = (
    "AsyncTestClient",
    "SyncTestClient",
    "create_async_test_client",
    "create_test_client",
)

_DISCOVERY_METHODS: Final = frozenset({"GET", "HEAD", "OPTIONS"})


class _RouteDispatch(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Resolved native HTTP route target from the PyO3 router."""

    handler_id: int
    params: tuple[tuple[str, str], ...] = ()


class _MountDispatch(msgspec.Struct, frozen=True, kw_only=True):
    """Resolved mounted sub-application target carrying concrete prefix and captured parameters."""

    mount: CompiledTestMount
    concrete_prefix: str
    stripped_path: str
    child_raw_path: str
    params: dict[str, str]


class _DiscoveryDispatch(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Resolved static discovery document target."""

    document: DiscoveryDocument


class _MethodNotAllowedDispatch(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Resolved HTTP 405 outcome carrying sorted allowed methods."""

    allowed: tuple[str, ...]


class _NotFoundDispatch(msgspec.Struct, frozen=True, gc=False):
    """Resolved HTTP 404 miss."""


type _HttpResolution = (
    _RouteDispatch | _MountDispatch | _DiscoveryDispatch | _MethodNotAllowedDispatch | _NotFoundDispatch
)


class _BaseTestClient:
    """Shared compilation, URL/header/cookie assembly, and dispatch logic for test clients."""

    __slots__ = (
        "_app",
        "_app_middleware_pipeline",
        "_base_netloc",
        "_base_path",
        "_base_scheme",
        "_base_url",
        "_client",
        "_compiled_handlers",
        "_compiled_mounts",
        "_cookies",
        "_discovery_docs",
        "_exception_context",
        "_headers",
        "_ingress_harness",
        "_lifespan_entered",
        "_mount_cache",
        "_mount_lifespans",
        "_mounted_app",
        "_nested_clients",
        "_nested_mount_caches",
        "_parent_root_path",
        "_pending_background",
        "_precompiled_mounts",
        "_raise_server_exceptions",
        "_realtime_transport",
        "_request_authority",
        "_router",
        "_run_lifespan",
        "_table_signature",
        "_websocket_router",
    )

    def __init__(
        self,
        app: "Vertebra",
        *,
        base_url: str = "http://testserver",
        headers: Mapping[str, str] | None = None,
        cookies: Mapping[str, str] | None = None,
        client: tuple[str, int] | None = ("127.0.0.1", 0),
        raise_server_exceptions: bool = False,
        run_lifespan: bool = True,
        realtime_transport: Literal["asgi", "ingress"] = "asgi",
        _parent_root_path: str = "",
        _precompiled_mounts: tuple[CompiledTestMount, ...] | None = None,
        _shared_cookies: dict[str, str] | None = None,
        _mounted_app: bool = False,
    ) -> None:
        """Initialize shared client state and compile the application's handler and route tables.

        Args:
            app: Application under test.
            base_url: Base URL that relative request paths resolve against.
            headers: Default headers sent with every request.
            cookies: Initial cookie jar.
            client: Peer address placed in request scopes.
            raise_server_exceptions: Propagate unexpected handler exceptions instead of answering 500.
            run_lifespan: Run application and mount startup and shutdown with the client context.
            realtime_transport: ``"asgi"`` serves LiveState sockets through the mount's ASGI path;
                ``"ingress"`` serves them through an in-process copy of the Vertebra ingress, with its
                ticket grants, admission checks, close codes, and room fan-out, inside the client context.

        Raises:
            ValueError: When ``realtime_transport`` is neither ``"asgi"`` nor ``"ingress"``.
        """
        if realtime_transport not in {"asgi", "ingress"}:
            msg = f"realtime_transport must be 'asgi' or 'ingress', not {realtime_transport!r}"
            raise ValueError(msg)
        parsed = urllib.parse.urlsplit(base_url)
        self._app: Vertebra = app
        self._base_url: str = base_url
        self._base_scheme: str = (parsed.scheme or "http").lower()
        self._base_netloc: str = parsed.netloc
        self._base_path: str = parsed.path.rstrip("/") if parsed.path not in {"", "/"} else ""
        self._headers: dict[str, str] = {str(k): str(v) for k, v in headers.items()} if headers else {}
        self._cookies: dict[str, str] = (
            _shared_cookies
            if _shared_cookies is not None
            else ({str(k): str(v) for k, v in cookies.items()} if cookies else {})
        )
        self._client: tuple[str, int] | None = client
        self._raise_server_exceptions: bool = bool(raise_server_exceptions)
        self._run_lifespan: bool = bool(run_lifespan)
        self._realtime_transport: Literal["asgi", "ingress"] = realtime_transport
        self._ingress_harness: IngressRealtimeHarness | None = None
        self._lifespan_entered: bool = False
        self._parent_root_path: str = _parent_root_path
        self._precompiled_mounts: tuple[CompiledTestMount, ...] | None = _precompiled_mounts
        self._mounted_app: bool = _mounted_app
        self._mount_cache: dict[tuple[str, Any], CompiledTestMount] = {}
        self._nested_mount_caches: dict[int, dict[tuple[str, Any], CompiledTestMount]] = {}
        self._mount_lifespans: MountLifespanManager = MountLifespanManager()
        self._request_authority: dict[int, tuple[str, str, str, Mapping[str, str]]] = {}
        self._pending_background: dict[int, tuple[Any, ...]] = {}
        self._exception_context: ExceptionDispatchContext
        self._compiled_handlers: dict[int, HandlerSpec]
        self._compiled_mounts: tuple[CompiledTestMount, ...]
        self._discovery_docs: dict[str, DiscoveryDocument]
        self._nested_clients: dict[int, _BaseTestClient]
        self._app_middleware_pipeline: NextHandler | None
        self._router: _NativeRouter
        self._table_signature: tuple[int, int, int, int, bool]
        self._websocket_router: WebSocketTestRouter | None = None
        self._compile_tables()

    @property
    def app(self) -> "Vertebra":
        """Target ``Vertebra`` application bound to this client."""
        return self._app

    @property
    def base_url(self) -> str:
        """Default base URL used to resolve relative request paths."""
        return self._base_url

    @property
    def cookies(self) -> dict[str, str]:
        """Mutable per-client cookie jar updated from ``Set-Cookie`` headers."""
        return self._cookies

    @property
    def headers(self) -> dict[str, str]:
        """Mutable default headers applied to every outbound request."""
        return self._headers

    def _compile_tables(self) -> None:
        """Compile exception context, handler specs, mounts, middleware pipeline, and native PyO3 router."""
        offload_active = is_rust_offload_active()
        self._exception_context = _build_exception_context(self._app, None)
        self._compiled_handlers = compile_handler_table(
            self._app._handlers,
            exception_context=self._exception_context,
            raise_server_exceptions=self._raise_server_exceptions,
        )
        self._discovery_docs = {doc.path: doc for doc in self._app.discovery_documents}
        self._websocket_router = None
        if self._precompiled_mounts is not None:
            self._compiled_mounts = self._precompiled_mounts
        else:
            new_cache: dict[tuple[str, Any], CompiledTestMount] = {}
            self._compiled_mounts = compile_test_mounts(
                self._app,
                self._mount_cache,
                _cache_out=new_cache,
                _nested_caches=self._nested_mount_caches,
            )
            self._mount_cache = new_cache
        router = _new_native_router()
        for route in self._app.routes:
            method_upper = route.method.upper()
            router.add_route(method_upper, route.path, _make_handler_id(method_upper, route.path))
        for mount_idx, mount in enumerate(self._compiled_mounts):
            router.add_mount(mount.prefix or "/", mount_idx)
        self._router = router
        nested_clients: dict[int, _BaseTestClient] = {}
        for mount in self._compiled_mounts:
            if mount.protocol == "vertebra":
                nested_clients[id(mount)] = _BaseTestClient(
                    mount.target,
                    base_url=self._base_url,
                    client=self._client,
                    raise_server_exceptions=self._raise_server_exceptions,
                    run_lifespan=False,
                    _parent_root_path=f"{self._parent_root_path}{mount.prefix}",
                    _precompiled_mounts=mount.children,
                    _shared_cookies=self._cookies,
                    _mounted_app=True,
                )
        self._nested_clients = nested_clients
        all_app_mw = _resolve_app_middlewares(
            self._app,
            rust_offload_active=offload_active and not self._mounted_app,
        )
        self._app_middleware_pipeline = (
            compile_middleware_chain(all_app_mw, self._dispatch_middleware_endpoint) if all_app_mw else None
        )
        self._table_signature = self._current_table_signature(offload_active)

    def _current_table_signature(self, offload_active: bool) -> tuple[int, int, int, int, bool]:
        return (
            len(self._app._handlers),
            len(self._app.websocket_routes),
            self._app._discovery_revision,
            len(self._app.mounts),
            offload_active,
        )

    def _refresh_tables_if_changed(self) -> None:
        """Recompile dispatch tables if routes, discovery documents, mounts, or Rust offload state changed."""
        if self._current_table_signature(is_rust_offload_active()) != self._table_signature:
            self._compile_tables()

    def _refresh_websocket_router(self) -> WebSocketTestRouter:
        """Return the PyO3-backed WebSocket router, building it after each table compile.

        Lazy mounts contribute the routes of the targets the mount caches resolved.

        Raises:
            ImproperConfigurationError: Native WebSocket routes conflict or fail to compile.
        """
        router = self._websocket_router
        if router is None:
            ws_router = WebSocketRouter.from_app(self._app, resolve_lazy=self._resolve_lazy_mount)
            router = self._websocket_router = WebSocketTestRouter(ws_router, self._compiled_mounts)
        return router

    def _resolve_lazy_mount(self, parent: "Vertebra", prefix: str, spec: str) -> Any | None:
        """Return the cached target of the lazy mount ``spec`` at ``prefix`` on ``parent``, or ``None``."""
        cache = self._mount_cache if parent is self._app else self._nested_mount_caches.get(id(parent))
        if cache is None:
            return None
        entry = cache.get(_mount_cache_key(_normalize_mount_prefix(prefix), spec))
        return entry.target if entry is not None else None

    async def _startup_lifespans(self) -> None:
        """Start the target application and all compiled mounted sub-application lifespans."""
        await self._app.startup()
        try:
            self._refresh_tables_if_changed()
            await self._mount_lifespans.startup(self._compiled_mounts)
            self._refresh_websocket_router()
        except BaseException:
            try:
                await self._mount_lifespans.shutdown()
            finally:
                await self._app.shutdown()
            raise

    def _open_ingress(self, loop: asyncio.AbstractEventLoop) -> None:
        """Start the in-process ingress for LiveState sockets in ``"ingress"`` mode, serving them on ``loop``."""
        if self._realtime_transport == "ingress" and self._ingress_harness is None:
            harness = IngressRealtimeHarness(self._app)
            harness.open(loop)
            self._ingress_harness = harness

    async def _close_ingress(self) -> None:
        """Close every ingress socket with ``1001`` and detach the LiveState mounts."""
        harness = self._ingress_harness
        self._ingress_harness = None
        if harness is not None:
            await harness.aclose()

    def _require_ingress(self, operation: str) -> IngressRealtimeHarness:
        """Return the running ingress harness for ``operation``.

        Raises:
            RuntimeError: Outside ``"ingress"`` mode or outside the client context.
        """
        harness = self._ingress_harness
        if harness is None:
            msg = f'{operation} needs realtime_transport="ingress" inside the client context'
            raise RuntimeError(msg)
        return harness

    async def _shutdown_lifespans(self) -> None:
        """Shut down mounted sub-application lifespans in reverse order before the target application."""
        try:
            await self._mount_lifespans.shutdown()
        finally:
            await self._app.shutdown()

    def _should_reraise(self, exc: Exception) -> bool:
        """Return ``True`` when ``raise_server_exceptions`` should propagate ``exc`` directly."""
        if not self._raise_server_exceptions:
            return False
        collapsed: BaseException = exc
        while isinstance(collapsed, BaseExceptionGroup) and len(collapsed.exceptions) == 1:
            collapsed = collapsed.exceptions[0]
        return not isinstance(collapsed, (HTTPException, msgspec.ValidationError))

    def _lookup_discovery_document(self, method_upper: str, raw_path: str) -> DiscoveryDocument | None:
        """Return the published discovery document matching ``raw_path`` for discovery methods."""
        if method_upper not in _DISCOVERY_METHODS or not self._discovery_docs:
            return None
        doc = find_document(self._discovery_docs, raw_path)
        if doc is not None:
            return doc
        normalized = _normalize_request_path(raw_path)
        if normalized != raw_path:
            return find_document(self._discovery_docs, normalized)
        return None

    def _resolve_http(self, method_upper: str, raw_path: str) -> _HttpResolution:
        """Resolve ``(method_upper, raw_path)`` through the native PyO3 ``Router`` and discovery table."""
        match = self._router.resolve(method_upper, raw_path)
        if match.kind == "found" and not match.is_mount and match.handler_id is not None:
            return _RouteDispatch(handler_id=match.handler_id, params=tuple(match.params))

        doc = self._lookup_discovery_document(method_upper, raw_path)
        if doc is not None:
            return _DiscoveryDispatch(document=doc)

        if match.kind == "found" and match.is_mount and match.mount_index is not None:
            normalized = _normalize_request_path(raw_path)
            concrete_prefix, stripped_path = _split_matched_prefix(normalized, match.matched_prefix_len or 0)
            child_raw_path = f"{stripped_path}/" if stripped_path != "/" and raw_path.endswith("/") else stripped_path
            return _MountDispatch(
                mount=self._compiled_mounts[match.mount_index],
                concrete_prefix=concrete_prefix,
                stripped_path=stripped_path,
                child_raw_path=child_raw_path,
                params=dict(match.params),
            )

        if match.kind == "method_not_allowed":
            return _MethodNotAllowedDispatch(allowed=tuple(sorted(match.allowed_methods)))

        return _NotFoundDispatch()

    def _prepare_request(
        self,
        method: str,
        url: str,
        *,
        params: "_QueryParamsInput" = None,
        headers: "_HeadersInput" = None,
        cookies: "_CookiesInput" = None,
        content: "_BodyContentInput" = None,
        data: "_FormDataInput" = None,
        json: Any = None,
        client: tuple[str, int] | None = None,
    ) -> tuple[str, _HttpResolution, Request, str, str]:
        """Build the resolved route match, native ``Request``, and per-request URL authority."""
        self._refresh_tables_if_changed()
        method_upper = method.upper()
        scheme, netloc, path, path_with_query = self._resolve_url(url, params=params)
        body_bytes, default_content_type = self._encode_request_body(content=content, data=data, json=json)
        merged_headers = self._merge_headers(
            netloc=netloc,
            request_headers=headers,
            request_cookies=cookies,
            default_content_type=default_content_type,
        )
        resolution = self._resolve_http(method_upper, path)
        if isinstance(resolution, _RouteDispatch):
            handler_id = resolution.handler_id
            raw_path_params: dict[str, str] | None = dict(resolution.params) or None
        elif isinstance(resolution, _MountDispatch):
            handler_id = 0
            raw_path_params = dict(resolution.params) or None
        else:
            handler_id = 0
            raw_path_params = None

        resolved_client = client if client is not None else self._client
        request = Request.from_parts(
            method_upper,
            path_with_query,
            body=body_bytes,
            handler_id=handler_id,
            headers=merged_headers,
            tls=(scheme == "https"),
            path_params=raw_path_params,
            app=self._app,
            client=resolved_client,
        )
        return method_upper, resolution, request, scheme, netloc

    def _prepare_websocket_target(
        self,
        url: str,
        *,
        subprotocols: Sequence[str],
        params: "_QueryParamsInput",
        headers: "_HeadersInput",
        cookies: "_CookiesInput",
        client: tuple[str, int] | None,
        extensions: Mapping[str, Mapping[str, Any]] | None,
    ) -> tuple[Any, dict[str, Any]]:
        """Resolve an ingress LiveState socket, a native WebSocket route, or a mounted ASGI or RSGI target.

        Ingress LiveState paths match first, as the Vertebra ingress claims them before the worker.
        """
        self._refresh_tables_if_changed()
        scheme, netloc, raw_path, path_with_query = self._resolve_url(url, params=params)
        normalized_path = _normalize_request_path(raw_path)
        harness = self._require_ingress("websocket_connect()") if self._realtime_transport == "ingress" else None
        ingress = harness.match(normalized_path) if harness is not None else None
        target: Any
        lifespan_state: Mapping[str, Any]
        ws_path_params: Mapping[str, str] | None = None
        raw_path_bytes: bytes | None = None
        if ingress is not None:
            target = ingress
            full_root_path, stripped_path, lifespan_state = "", normalized_path, {}
            raw_path_bytes = raw_path.encode("latin-1")
        else:
            resolved = self._refresh_websocket_router().resolve(raw_path)
            if resolved is None:
                raise WebSocketDenialError(404, body=b"Not Found")
            if isinstance(resolved, WebSocketResolvedRoute):
                target = WebSocketRouteApp(resolved.match)
                full_root_path = resolved.root_path
                stripped_path = resolved.match.path
                lifespan_state = {}
                ws_path_params = resolved.mount_params or None
                if not full_root_path:
                    raw_path_bytes = raw_path.encode("latin-1")
            else:
                mount = resolved.mount
                target = RsgiWebSocketApp(mount.target) if mount.protocol == "rsgi" else mount.target
                full_root_path = resolved.root_path
                stripped_path = resolved.stripped_path
                lifespan_state = mount.lifespan_state
                ws_path_params = resolved.path_params or None
        merged_headers = self._merge_headers(
            netloc=netloc,
            request_headers=headers,
            request_cookies=cookies,
            default_content_type=None,
        )
        _, _, raw_query = path_with_query.partition("?")
        resolved_client = client if client is not None else self._client
        scheme, merged_headers, resolved_client = self._apply_trusted_proxy_headers(
            scheme, merged_headers, resolved_client
        )
        scope = build_websocket_scope(
            scheme=scheme,
            netloc=netloc,
            stripped_path=stripped_path,
            raw_query=raw_query,
            full_root_path=full_root_path,
            headers=merged_headers,
            client=resolved_client,
            subprotocols=subprotocols,
            lifespan_state=lifespan_state,
            extensions=extensions,
            raw_path=raw_path_bytes,
            path_params=ws_path_params,
        )
        return target, scope

    def _apply_trusted_proxy_headers(
        self,
        scheme: str,
        headers: list[tuple[str, str]],
        client: tuple[str, int] | None,
    ) -> tuple[str, list[tuple[str, str]], tuple[str, int] | None]:
        """Apply ``proxy_headers_config`` to a WebSocket handshake as the ingress does before an upgrade.

        The server applies trusted proxy headers (``CompiledProxyHeaders::apply``) to every upgrade
        before native routes and ASGI or RSGI mounts see it, and HTTP requests get the same rule from
        ``ProxyHeadersMiddleware``. An untrusted peer loses proxy identity headers, and forwarding
        headers too when ``strip_untrusted`` is set; a trusted peer's scheme, ``Host``, and client
        come from the forwarded hop.
        """
        config = self._app.proxy_headers_config
        if config is None:
            return scheme, headers, client
        request = Request.from_parts("GET", "/", headers=headers, tls=scheme == "https", client=client)
        resolved = ProxyHeadersMiddleware(config).resolve(request)
        if resolved is None:
            return scheme, headers, client
        resolved_headers, resolved_client, tls, _host = resolved
        return ("https" if tls else "http"), resolved_headers, resolved_client

    def _prepare_nested_request(
        self,
        method_upper: str,
        stripped_path: str,
        request: Request,
        *,
        scheme: str,
        parent_path_params: Mapping[str, str] | None = None,
    ) -> tuple[_HttpResolution, Request]:
        """Build a resolved route match and stripped ``Request`` for a nested ``Vertebra`` mount."""
        self._refresh_tables_if_changed()
        stripped_with_query = f"{stripped_path}?{request.query}" if request.query else stripped_path
        resolution = self._resolve_http(method_upper, stripped_path)
        combined_params: dict[str, str] = dict(parent_path_params) if parent_path_params else {}
        if isinstance(resolution, _RouteDispatch):
            handler_id = resolution.handler_id
            combined_params.update(resolution.params)
        elif isinstance(resolution, _MountDispatch):
            handler_id = 0
            combined_params.update(resolution.params)
        else:
            handler_id = 0
        nested_request = Request.from_parts(
            method_upper,
            stripped_with_query,
            body=request.body,
            request_id=request.request_id,
            handler_id=handler_id,
            headers=request.headers.items(),
            tls=(scheme == "https"),
            path_params=combined_params or None,
            app=self._app,
            client=request.client,
        )
        return resolution, nested_request

    def _resolve_url(self, url: str, *, params: "_QueryParamsInput") -> tuple[str, str, str, str]:
        """Resolve a relative or absolute URL against ``base_url`` and merge query parameters."""
        parsed = urllib.parse.urlsplit(url)
        if parsed.scheme:
            scheme = parsed.scheme.lower()
            netloc = parsed.netloc
            path = parsed.path or "/"
        else:
            scheme = self._base_scheme
            netloc = self._base_netloc
            raw_path = parsed.path
            if not raw_path:
                path = self._base_path or "/"
            else:
                normalized = raw_path if raw_path.startswith("/") else f"/{raw_path}"
                path = f"{self._base_path}{normalized}" if self._base_path else normalized

        query_pairs: list[tuple[str, str]] = (
            urllib.parse.parse_qsl(parsed.query, keep_blank_values=True) if parsed.query else []
        )
        if params is not None:
            query_pairs.extend(self._normalize_query_params(params))
        encoded_query = urllib.parse.urlencode(query_pairs, doseq=True) if query_pairs else ""
        path_with_query = f"{path}?{encoded_query}" if encoded_query else path
        return scheme, netloc, path, path_with_query

    def _merge_headers(
        self,
        *,
        netloc: str,
        request_headers: "_HeadersInput",
        request_cookies: "_CookiesInput",
        default_content_type: str | None,
    ) -> list[tuple[str, str]]:
        """Combine host, default client headers, body content-type, cookies, and per-request headers."""
        req_pairs = self._normalize_request_headers(request_headers)
        req_lower_keys = {name.lower() for name, _ in req_pairs}

        merged: list[tuple[str, str]] = []
        seen_defaults: set[str] = set()

        if netloc and "host" not in req_lower_keys and not any(k.lower() == "host" for k in self._headers):
            merged.append(("host", netloc))
            seen_defaults.add("host")

        for name, value in self._headers.items():
            lower = name.lower()
            if lower in req_lower_keys:
                continue
            merged.append((name, value))
            seen_defaults.add(lower)

        if (
            default_content_type is not None
            and "content-type" not in req_lower_keys
            and "content-type" not in seen_defaults
        ):
            merged.append(("content-type", default_content_type))

        effective_cookies: dict[str, str] = dict(self._cookies)
        if request_cookies:
            for name, value in request_cookies.items():
                effective_cookies[str(name)] = str(value)

        if effective_cookies and "cookie" not in req_lower_keys:
            merged = [(k, v) for k, v in merged if k.lower() != "cookie"]
            merged.append(("cookie", "; ".join(f"{name}={value}" for name, value in effective_cookies.items())))

        merged.extend(req_pairs)
        return merged

    def _finalize_native_response(self, response: Response, *, method: str) -> TestResponse:
        """Convert a native ``Response`` into a ``TestResponse`` and update the cookie jar."""
        str_headers = _to_str_header_pairs(response.headers)
        body = b"" if method == "HEAD" else bytes(response.body)
        return self._build_test_response(response.status, str_headers, body, None)

    def _finalize_capture(self, capture: "_ResponseCapture", *, method: str) -> TestResponse:
        """Convert an in-memory ``_ResponseCapture`` into a ``TestResponse`` and surface stream errors if configured."""
        if capture.errored and self._raise_server_exceptions:
            msg = "Streaming response terminated with an error"
            raise RuntimeError(msg)
        if capture.response is not None:
            return self._finalize_native_response(capture.response, method=method)
        if method == "HEAD":
            return self._build_test_response(capture.status, capture.headers, b"", ())
        return self._build_test_response(capture.status, capture.headers, b"", capture.chunks)

    def _build_test_response(
        self,
        status_code: int,
        headers: Sequence[tuple[str, str]],
        content: bytes,
        chunks: Sequence[bytes] | None,
    ) -> TestResponse:
        """Instantiate a ``TestResponse`` and apply ``Set-Cookie`` mutations to the client jar."""
        test_response = TestResponse(status_code, content=content, headers=headers, chunks=chunks)
        apply_set_cookies(self._cookies, test_response.get_headers("set-cookie"))
        return test_response

    async def _dispatch_middleware_endpoint(self, request: Request) -> Response:
        """Execute routing, handler invocation, exception handling, and before_send inside the middleware chain."""
        method_upper = request.method.upper()
        raw_path = request.raw_path.decode("latin-1")
        resolution = self._resolve_http(method_upper, raw_path)
        if isinstance(resolution, _DiscoveryDispatch):
            if_none_match = request.headers.get("if-none-match") or ""
            status, doc_headers, doc_body = resolution.document.response(method_upper, if_none_match)
            response = Response(
                status=status,
                body=doc_body,
                headers=list(doc_headers.items()),
                request_id=request.request_id,
            )
            if self._exception_context.before_send:
                response = await self._run_before_send_async(response, request, self._exception_context)
            return response

        if isinstance(resolution, _MountDispatch):
            _, netloc, effective_root, parent_params = self._request_authority.get(
                request.request_id,
                (self._base_scheme, self._base_netloc, self._parent_root_path, {}),
            )
            scheme = request.scheme
            request.state["_vertebra_mount_matched"] = True
            merged_params = {**parent_params, **resolution.params} if resolution.params else dict(parent_params)
            mount = resolution.mount
            if mount.protocol == "vertebra":
                nested_client = self._nested_clients[id(mount)]
                child_root_path = f"{effective_root}{resolution.concrete_prefix}"
                nested_resolution, nested_request = nested_client._prepare_nested_request(
                    method_upper,
                    resolution.child_raw_path,
                    request,
                    scheme=scheme,
                    parent_path_params=merged_params or None,
                )
                nested_response = await nested_client._dispatch_async(
                    method_upper,
                    nested_resolution,
                    nested_request,
                    scheme=scheme,
                    netloc=netloc,
                    parent_root_path=child_root_path,
                    parent_path_params=merged_params or None,
                )
                return Response(
                    status=nested_response.status_code,
                    body=nested_response.content,
                    headers=list(nested_response.raw_headers) or None,
                    request_id=request.request_id,
                )
            status, mount_headers, mount_body, mount_chunks = await dispatch_http_mount(
                mount,
                request,
                scheme=scheme,
                netloc=netloc,
                parent_root_path=effective_root,
                matched_prefix=resolution.concrete_prefix,
                path_params=merged_params or None,
                raise_server_exceptions=self._raise_server_exceptions,
            )
            body = mount_body if mount_chunks is None else (mount_body or b"".join(mount_chunks))
            return Response(
                status=status,
                body=body,
                headers=mount_headers or None,
                request_id=request.request_id,
            )

        if isinstance(resolution, _MethodNotAllowedDispatch):
            exc: Exception = MethodNotAllowedException(headers={"allow": ", ".join(resolution.allowed)})
            coercer = functools.partial(
                self._coerce_buffered_response,
                type_encoders=self._exception_context.type_encoders,
            )
            return cast(
                "Response",
                await handle_exception_async(exc, request, self._exception_context, coerce_response=coercer),
            )

        if not isinstance(resolution, _RouteDispatch):
            exc = NotFoundException()
            coercer = functools.partial(
                self._coerce_buffered_response,
                type_encoders=self._exception_context.type_encoders,
            )
            return cast(
                "Response",
                await handle_exception_async(exc, request, self._exception_context, coerce_response=coercer),
            )

        spec = self._compiled_handlers[resolution.handler_id]
        effective_ctx = spec.exception_context if spec.exception_context is not None else self._exception_context
        coercer = functools.partial(self._coerce_buffered_response, type_encoders=effective_ctx.type_encoders)
        try:
            raw = spec.invoker(request)
            if inspect.isawaitable(raw):
                raw = await raw
            return await self._materialize_native_response_async(
                _apply_route_content_type(raw, request, spec, effective_ctx),
                request=request,
                status_code=spec.status_code,
                effective_ctx=effective_ctx,
            )
        except Exception as route_exc:
            if self._should_reraise(route_exc):
                raise
            return cast(
                "Response",
                await handle_exception_async(route_exc, request, effective_ctx, coerce_response=coercer),
            )

    async def _materialize_native_response_async(
        self,
        raw: Any,
        *,
        request: Request,
        status_code: int,
        effective_ctx: ExceptionDispatchContext,
    ) -> Response:
        """Materialize a handler return value directly into a native ``Response`` for middleware processing."""
        req_id = request.request_id
        if _is_background_response(raw):
            bg_tasks = raw.iter_tasks()
            inner_response = await self._materialize_background_native_async(
                raw,
                request=request,
                status_code=status_code,
                effective_ctx=effective_ctx,
            )
            if bg_tasks:
                existing = self._pending_background.get(req_id)
                self._pending_background[req_id] = (*existing, *bg_tasks) if existing else bg_tasks
            return inner_response

        if not inspect.isgenerator(raw) and effective_ctx.before_send and _runs_before_send(raw):
            materialized = self._coerce_buffered_response(
                raw,
                req_id,
                status_code=status_code,
                type_encoders=effective_ctx.type_encoders,
            )
            return await self._run_before_send_async(materialized, request, effective_ctx)

        if inspect.isgenerator(raw):
            capture = _ResponseCapture(default_status=status_code)
            try:
                _stream_sync_iterable(req_id, status_code, [], raw, stream_submitter=capture.submit_frame)
            finally:
                if effective_ctx.before_send:
                    await _notify_direct_submit_async(effective_ctx, request, capture.status)
            return self._capture_to_native_response(capture, req_id)

        if isinstance(raw, Response):
            if raw.request_id == 0:
                raw.request_id = req_id
            return raw

        if _is_potential_special_return(raw):
            capture = _ResponseCapture(default_status=status_code)
            outcome = _dispatch_special_return(
                raw,
                req_id,
                capture.submit_response,
                status_code=status_code,
                stream_submitter=capture.submit_frame,
            )
            if outcome is True:
                if effective_ctx.before_send:
                    await _notify_direct_submit_async(effective_ctx, request, _direct_submit_status(raw, status_code))
                return self._capture_to_native_response(capture, req_id)
            if inspect.iscoroutine(outcome):
                try:
                    await outcome
                finally:
                    if effective_ctx.before_send:
                        await _notify_direct_submit_async(
                            effective_ctx,
                            request,
                            _direct_submit_status(raw, status_code),
                        )
                return self._capture_to_native_response(capture, req_id)

        return self._coerce_buffered_response(
            raw,
            req_id,
            status_code=status_code,
            type_encoders=effective_ctx.type_encoders,
        )

    async def _materialize_background_native_async(
        self,
        raw: "BackgroundResponse",
        *,
        request: Request,
        status_code: int,
        effective_ctx: ExceptionDispatchContext,
    ) -> Response:
        """Materialize a ``BackgroundResponse`` inner payload into a native ``Response`` for middleware processing."""
        effective_status = raw.status_code if raw.status_code is not None else status_code
        inner = raw.content
        if not inspect.isgenerator(inner) and effective_ctx.before_send and _runs_before_send(inner):
            materialized = self._coerce_background_response(
                raw,
                request.request_id,
                status_code=status_code,
                type_encoders=effective_ctx.type_encoders,
            )
            return await self._run_before_send_async(materialized, request, effective_ctx)
        if (
            raw.headers is None
            and not isinstance(inner, Response)
            and (inspect.isgenerator(inner) or _is_potential_special_return(inner))
        ):
            return await self._materialize_native_response_async(
                inner,
                request=request,
                status_code=effective_status,
                effective_ctx=effective_ctx,
            )
        materialized = self._coerce_background_response(
            raw,
            request.request_id,
            status_code=status_code,
            type_encoders=effective_ctx.type_encoders,
        )
        if effective_ctx.before_send:
            await _notify_direct_submit_async(effective_ctx, request, materialized.status)
        return materialized

    def _capture_to_native_response(self, capture: "_ResponseCapture", request_id: int) -> Response:
        """Convert an in-memory ``_ResponseCapture`` into a native ``Response``."""
        if capture.errored and self._raise_server_exceptions:
            msg = "Streaming response terminated with an error"
            raise RuntimeError(msg)
        if capture.response is not None:
            if capture.response.request_id == 0:
                capture.response.request_id = request_id
            return capture.response
        return Response(
            status=capture.status,
            body=b"".join(capture.chunks),
            headers=capture.headers or None,
            request_id=request_id,
        )

    async def _dispatch_async(
        self,
        method_upper: str,
        resolution: _HttpResolution,
        request: Request,
        *,
        scheme: str,
        netloc: str,
        parent_root_path: str | None = None,
        parent_path_params: Mapping[str, str] | None = None,
    ) -> TestResponse:
        """Execute one request asynchronously through the full Vertebra dispatch pipeline."""
        effective_root = self._parent_root_path if parent_root_path is None else parent_root_path
        effective_parent_params: Mapping[str, str] = parent_path_params or {}
        if self._app_middleware_pipeline is not None:
            coercer = functools.partial(
                self._coerce_buffered_response,
                type_encoders=self._exception_context.type_encoders,
            )
            req_key = request.request_id
            self._request_authority[req_key] = (scheme, netloc, effective_root, effective_parent_params)
            try:
                try:
                    mw_response = await self._app_middleware_pipeline(request)
                except Exception as mw_exc:
                    self._pending_background.pop(req_key, None)
                    if self._should_reraise(mw_exc):
                        raise
                    mw_response = cast(
                        "Response",
                        await handle_exception_async(
                            mw_exc,
                            request,
                            self._exception_context,
                            coerce_response=coercer,
                        ),
                    )
                if _is_background_response(mw_response):
                    extra_tasks = mw_response.iter_tasks()
                    if extra_tasks:
                        existing = self._pending_background.get(req_key)
                        self._pending_background[req_key] = (*existing, *extra_tasks) if existing else extra_tasks
                    mw_response = await self._materialize_background_native_async(
                        mw_response,
                        request=request,
                        status_code=200,
                        effective_ctx=self._exception_context,
                    )
                test_response = self._finalize_native_response(mw_response, method=method_upper)
                bg_tasks = self._pending_background.pop(req_key, ())
            finally:
                self._request_authority.pop(req_key, None)
                self._pending_background.pop(req_key, None)
            if bg_tasks:
                await _run_background_tasks_async(bg_tasks)
            return test_response

        if isinstance(resolution, _DiscoveryDispatch):
            if_none_match = request.headers.get("if-none-match") or ""
            status, doc_headers, doc_body = resolution.document.response(method_upper, if_none_match)
            response: Any = Response(
                status=status,
                body=doc_body,
                headers=list(doc_headers.items()),
                request_id=request.request_id,
            )
            if self._exception_context.before_send:
                response = await self._run_before_send_async(response, request, self._exception_context)
            return self._finalize_native_response(response, method=method_upper)

        if isinstance(resolution, _MountDispatch):
            return await self._dispatch_mount_async(
                resolution,
                method_upper,
                request,
                scheme=scheme,
                netloc=netloc,
                parent_root_path=effective_root,
                parent_path_params=effective_parent_params,
            )

        if isinstance(resolution, _MethodNotAllowedDispatch):
            exc: Exception = MethodNotAllowedException(headers={"allow": ", ".join(resolution.allowed)})
            coercer = functools.partial(
                self._coerce_buffered_response,
                type_encoders=self._exception_context.type_encoders,
            )
            err_response = await handle_exception_async(exc, request, self._exception_context, coerce_response=coercer)
            return self._finalize_native_response(err_response, method=method_upper)

        if not isinstance(resolution, _RouteDispatch):
            exc = NotFoundException()
            coercer = functools.partial(
                self._coerce_buffered_response,
                type_encoders=self._exception_context.type_encoders,
            )
            err_response = await handle_exception_async(exc, request, self._exception_context, coerce_response=coercer)
            return self._finalize_native_response(err_response, method=method_upper)

        spec = self._compiled_handlers[resolution.handler_id]
        effective_ctx = spec.exception_context if spec.exception_context is not None else self._exception_context
        coercer = functools.partial(self._coerce_buffered_response, type_encoders=effective_ctx.type_encoders)

        try:
            raw = spec.invoker(request)
            if inspect.isawaitable(raw):
                raw = await raw
            return await self._handle_raw_result_async(
                _apply_route_content_type(raw, request, spec, effective_ctx),
                request=request,
                spec=spec,
                effective_ctx=effective_ctx,
                method=method_upper,
            )
        except Exception as exc:
            if self._should_reraise(exc):
                raise
            err_response = await handle_exception_async(exc, request, effective_ctx, coerce_response=coercer)
            return self._finalize_native_response(err_response, method=method_upper)

    async def _handle_raw_result_async(
        self,
        raw: Any,
        *,
        request: Request,
        spec: HandlerSpec,
        effective_ctx: ExceptionDispatchContext,
        method: str,
    ) -> TestResponse:
        """Materialize or stream a handler return value asynchronously."""
        return await self._resolve_raw_result_async(
            raw,
            request=request,
            status_code=spec.status_code,
            effective_ctx=effective_ctx,
            method=method,
        )

    async def _resolve_raw_result_async(
        self,
        raw: Any,
        *,
        request: Request,
        status_code: int,
        effective_ctx: ExceptionDispatchContext,
        method: str,
    ) -> TestResponse:
        """Materialize, stream, or unwrap a handler return value asynchronously into a ``TestResponse``."""
        if _is_background_response(raw):
            bg_tasks = raw.iter_tasks()
            test_response = await self._resolve_background_content_async(
                raw,
                request=request,
                status_code=status_code,
                effective_ctx=effective_ctx,
                method=method,
            )
            if bg_tasks:
                await _run_background_tasks_async(bg_tasks)
            return test_response

        if not inspect.isgenerator(raw) and effective_ctx.before_send and _runs_before_send(raw):
            materialized = self._coerce_buffered_response(
                raw,
                request.request_id,
                status_code=status_code,
                type_encoders=effective_ctx.type_encoders,
            )
            final_response = await self._run_before_send_async(materialized, request, effective_ctx)
            return self._finalize_native_response(final_response, method=method)

        pending = self._materialize_raw_result(
            raw,
            request=request,
            status_code=status_code,
            effective_ctx=effective_ctx,
            method=method,
        )
        if isinstance(pending, TestResponse):
            return pending
        if isinstance(pending, _CapturedDirectResult):
            if pending.direct_status is not None:
                await _notify_direct_submit_async(effective_ctx, request, pending.direct_status)
            return self._finalize_capture(pending.capture, method=method)
        outcome, capture = pending
        try:
            await outcome
        finally:
            if effective_ctx.before_send:
                await _notify_direct_submit_async(effective_ctx, request, _direct_submit_status(raw, status_code))
        return self._finalize_capture(capture, method=method)

    async def _resolve_background_content_async(
        self,
        raw: "BackgroundResponse",
        *,
        request: Request,
        status_code: int,
        effective_ctx: ExceptionDispatchContext,
        method: str,
    ) -> TestResponse:
        """Build the inner ``TestResponse`` of a ``BackgroundResponse`` asynchronously before background tasks run."""
        effective_status = raw.status_code if raw.status_code is not None else status_code
        inner = raw.content
        if not inspect.isgenerator(inner) and effective_ctx.before_send and _runs_before_send(inner):
            materialized = self._coerce_background_response(
                raw,
                request.request_id,
                status_code=status_code,
                type_encoders=effective_ctx.type_encoders,
            )
            final_response = await self._run_before_send_async(materialized, request, effective_ctx)
            return self._finalize_native_response(final_response, method=method)
        if (
            raw.headers is None
            and not isinstance(inner, Response)
            and (inspect.isgenerator(inner) or _is_potential_special_return(inner))
        ):
            return await self._resolve_raw_result_async(
                inner,
                request=request,
                status_code=effective_status,
                effective_ctx=effective_ctx,
                method=method,
            )
        materialized = self._coerce_background_response(
            raw,
            request.request_id,
            status_code=status_code,
            type_encoders=effective_ctx.type_encoders,
        )
        test_response = self._finalize_native_response(materialized, method=method)
        if effective_ctx.before_send:
            await _notify_direct_submit_async(effective_ctx, request, materialized.status)
        return test_response

    async def _dispatch_mount_async(
        self,
        resolution: _MountDispatch,
        method_upper: str,
        request: Request,
        *,
        scheme: str,
        netloc: str,
        parent_root_path: str,
        parent_path_params: Mapping[str, str],
    ) -> TestResponse:
        """Dispatch a matched mount asynchronously and apply ``Set-Cookie`` updates."""
        mount = resolution.mount
        merged_params = {**parent_path_params, **resolution.params} if resolution.params else dict(parent_path_params)
        if mount.protocol == "vertebra":
            nested_client = self._nested_clients[id(mount)]
            child_root_path = f"{parent_root_path}{resolution.concrete_prefix}"
            nested_resolution, nested_request = nested_client._prepare_nested_request(
                method_upper,
                resolution.child_raw_path,
                request,
                scheme=scheme,
                parent_path_params=merged_params or None,
            )
            return await nested_client._dispatch_async(
                method_upper,
                nested_resolution,
                nested_request,
                scheme=scheme,
                netloc=netloc,
                parent_root_path=child_root_path,
                parent_path_params=merged_params or None,
            )
        status, mount_headers, mount_body, mount_chunks = await dispatch_http_mount(
            mount,
            request,
            scheme=scheme,
            netloc=netloc,
            parent_root_path=parent_root_path,
            matched_prefix=resolution.concrete_prefix,
            path_params=merged_params or None,
            raise_server_exceptions=self._raise_server_exceptions,
        )
        if method_upper == "HEAD":
            return self._build_test_response(status, mount_headers, b"", None)
        return self._build_test_response(status, mount_headers, mount_body, mount_chunks)

    def _dispatch_mount_sync(
        self,
        resolution: _MountDispatch,
        method_upper: str,
        request: Request,
        run_coro: "_CoroRunner",
        *,
        scheme: str,
        netloc: str,
        parent_root_path: str,
        parent_path_params: Mapping[str, str],
    ) -> TestResponse:
        """Dispatch a matched mount synchronously, delegating async drivers to ``run_coro``."""
        mount = resolution.mount
        merged_params = {**parent_path_params, **resolution.params} if resolution.params else dict(parent_path_params)
        if mount.protocol == "vertebra":
            nested_client = self._nested_clients[id(mount)]
            child_root_path = f"{parent_root_path}{resolution.concrete_prefix}"
            nested_resolution, nested_request = nested_client._prepare_nested_request(
                method_upper,
                resolution.child_raw_path,
                request,
                scheme=scheme,
                parent_path_params=merged_params or None,
            )
            return nested_client._dispatch_sync(
                method_upper,
                nested_resolution,
                nested_request,
                run_coro,
                scheme=scheme,
                netloc=netloc,
                parent_root_path=child_root_path,
                parent_path_params=merged_params or None,
            )
        if mount.protocol == "wsgi":
            status, mount_headers, mount_body, mount_chunks = _dispatch_wsgi_mount(
                mount,
                request,
                scheme=scheme,
                netloc=netloc,
                parent_root_path=parent_root_path,
                matched_prefix=resolution.concrete_prefix,
                path_params=merged_params or None,
                raise_server_exceptions=self._raise_server_exceptions,
            )
        else:
            status, mount_headers, mount_body, mount_chunks = run_coro(
                dispatch_http_mount(
                    mount,
                    request,
                    scheme=scheme,
                    netloc=netloc,
                    parent_root_path=parent_root_path,
                    matched_prefix=resolution.concrete_prefix,
                    path_params=merged_params or None,
                    raise_server_exceptions=self._raise_server_exceptions,
                )
            )
        if method_upper == "HEAD":
            return self._build_test_response(status, mount_headers, b"", None)
        return self._build_test_response(status, mount_headers, mount_body, mount_chunks)

    def _dispatch_sync(
        self,
        method_upper: str,
        resolution: _HttpResolution,
        request: Request,
        run_coro: "_CoroRunner",
        *,
        scheme: str,
        netloc: str,
        parent_root_path: str | None = None,
        parent_path_params: Mapping[str, str] | None = None,
    ) -> TestResponse:
        """Execute one request synchronously when possible, delegating async pipelines to ``run_coro``."""
        effective_root = self._parent_root_path if parent_root_path is None else parent_root_path
        effective_parent_params: Mapping[str, str] = parent_path_params or {}
        if self._app_middleware_pipeline is not None:
            return run_coro(
                self._dispatch_async(
                    method_upper,
                    resolution,
                    request,
                    scheme=scheme,
                    netloc=netloc,
                    parent_root_path=effective_root,
                    parent_path_params=effective_parent_params,
                ),
            )

        if isinstance(resolution, _DiscoveryDispatch):
            if self._exception_context.has_async_before_send:
                return run_coro(
                    self._dispatch_async(
                        method_upper,
                        resolution,
                        request,
                        scheme=scheme,
                        netloc=netloc,
                        parent_root_path=effective_root,
                        parent_path_params=effective_parent_params,
                    ),
                )
            if_none_match = request.headers.get("if-none-match") or ""
            status, doc_headers, doc_body = resolution.document.response(method_upper, if_none_match)
            response: Any = Response(
                status=status,
                body=doc_body,
                headers=list(doc_headers.items()),
                request_id=request.request_id,
            )
            if self._exception_context.before_send:
                response = self._run_before_send_sync(response, request, self._exception_context)
            return self._finalize_native_response(response, method=method_upper)

        if isinstance(resolution, _MountDispatch):
            return self._dispatch_mount_sync(
                resolution,
                method_upper,
                request,
                run_coro,
                scheme=scheme,
                netloc=netloc,
                parent_root_path=effective_root,
                parent_path_params=effective_parent_params,
            )

        if isinstance(resolution, _MethodNotAllowedDispatch):
            if self._exception_context.has_async_exception_hooks:
                return run_coro(
                    self._dispatch_async(
                        method_upper,
                        resolution,
                        request,
                        scheme=scheme,
                        netloc=netloc,
                        parent_root_path=effective_root,
                        parent_path_params=effective_parent_params,
                    ),
                )
            exc: Exception = MethodNotAllowedException(headers={"allow": ", ".join(resolution.allowed)})
            coercer = functools.partial(
                self._coerce_buffered_response,
                type_encoders=self._exception_context.type_encoders,
            )
            err_response = handle_exception_sync(exc, request, self._exception_context, coerce_response=coercer)
            return self._finalize_native_response(err_response, method=method_upper)

        if not isinstance(resolution, _RouteDispatch):
            if self._exception_context.has_async_exception_hooks:
                return run_coro(
                    self._dispatch_async(
                        method_upper,
                        resolution,
                        request,
                        scheme=scheme,
                        netloc=netloc,
                        parent_root_path=effective_root,
                        parent_path_params=effective_parent_params,
                    ),
                )
            exc = NotFoundException()
            coercer = functools.partial(
                self._coerce_buffered_response,
                type_encoders=self._exception_context.type_encoders,
            )
            err_response = handle_exception_sync(exc, request, self._exception_context, coerce_response=coercer)
            return self._finalize_native_response(err_response, method=method_upper)

        spec = self._compiled_handlers[resolution.handler_id]
        effective_ctx = spec.exception_context if spec.exception_context is not None else self._exception_context
        if spec.is_async or effective_ctx.has_async_exception_hooks or effective_ctx.has_async_before_send:
            return run_coro(
                self._dispatch_async(
                    method_upper,
                    resolution,
                    request,
                    scheme=scheme,
                    netloc=netloc,
                    parent_root_path=effective_root,
                    parent_path_params=effective_parent_params,
                ),
            )

        coercer = functools.partial(self._coerce_buffered_response, type_encoders=effective_ctx.type_encoders)
        try:
            raw = spec.invoker(request)
            if not inspect.isawaitable(raw):
                return self._handle_raw_result_sync(
                    _apply_route_content_type(raw, request, spec, effective_ctx),
                    request=request,
                    spec=spec,
                    effective_ctx=effective_ctx,
                    method=method_upper,
                    run_coro=run_coro,
                )
        except Exception as exc:
            if self._should_reraise(exc):
                raise
            err_response = handle_exception_sync(exc, request, effective_ctx, coerce_response=coercer)
            return self._finalize_native_response(err_response, method=method_upper)

        async def _finish_awaitable(awaitable: Any) -> TestResponse:
            try:
                resolved = await awaitable
                return await self._handle_raw_result_async(
                    _apply_route_content_type(resolved, request, spec, effective_ctx),
                    request=request,
                    spec=spec,
                    effective_ctx=effective_ctx,
                    method=method_upper,
                )
            except Exception as exc:
                if self._should_reraise(exc):
                    raise
                err_resp = await handle_exception_async(exc, request, effective_ctx, coerce_response=coercer)
                return self._finalize_native_response(err_resp, method=method_upper)

        return run_coro(_finish_awaitable(raw))

    def _handle_raw_result_sync(
        self,
        raw: Any,
        *,
        request: Request,
        spec: HandlerSpec,
        effective_ctx: ExceptionDispatchContext,
        method: str,
        run_coro: "_CoroRunner",
    ) -> TestResponse:
        """Materialize or stream a synchronous handler return value, running async streams via ``run_coro``."""
        return self._resolve_raw_result_sync(
            raw,
            request=request,
            status_code=spec.status_code,
            effective_ctx=effective_ctx,
            method=method,
            run_coro=run_coro,
        )

    def _resolve_raw_result_sync(
        self,
        raw: Any,
        *,
        request: Request,
        status_code: int,
        effective_ctx: ExceptionDispatchContext,
        method: str,
        run_coro: "_CoroRunner",
    ) -> TestResponse:
        """Materialize, stream, or unwrap a synchronous handler return value into a ``TestResponse``."""
        if _is_background_response(raw):
            bg_tasks = raw.iter_tasks()
            test_response = self._resolve_background_content_sync(
                raw,
                request=request,
                status_code=status_code,
                effective_ctx=effective_ctx,
                method=method,
                run_coro=run_coro,
            )
            if bg_tasks:
                _run_background_tasks_sync(bg_tasks, coro_runner=run_coro)
            return test_response

        if not inspect.isgenerator(raw) and effective_ctx.before_send and _runs_before_send(raw):
            materialized = self._coerce_buffered_response(
                raw,
                request.request_id,
                status_code=status_code,
                type_encoders=effective_ctx.type_encoders,
            )
            final_response = self._run_before_send_sync(materialized, request, effective_ctx)
            return self._finalize_native_response(final_response, method=method)

        pending = self._materialize_raw_result(
            raw,
            request=request,
            status_code=status_code,
            effective_ctx=effective_ctx,
            method=method,
        )
        if isinstance(pending, TestResponse):
            return pending
        if isinstance(pending, _CapturedDirectResult):
            if pending.direct_status is not None:
                _notify_direct_submit(effective_ctx, request, pending.direct_status, coro_runner=run_coro)
            return self._finalize_capture(pending.capture, method=method)
        outcome, capture = pending
        try:
            run_coro(outcome)
        finally:
            if effective_ctx.before_send:
                _notify_direct_submit(
                    effective_ctx,
                    request,
                    _direct_submit_status(raw, status_code),
                    coro_runner=run_coro,
                )
        return self._finalize_capture(capture, method=method)

    def _resolve_background_content_sync(
        self,
        raw: "BackgroundResponse",
        *,
        request: Request,
        status_code: int,
        effective_ctx: ExceptionDispatchContext,
        method: str,
        run_coro: "_CoroRunner",
    ) -> TestResponse:
        """Build the inner ``TestResponse`` of a ``BackgroundResponse`` synchronously before background tasks run."""
        effective_status = raw.status_code if raw.status_code is not None else status_code
        inner = raw.content
        if not inspect.isgenerator(inner) and effective_ctx.before_send and _runs_before_send(inner):
            materialized = self._coerce_background_response(
                raw,
                request.request_id,
                status_code=status_code,
                type_encoders=effective_ctx.type_encoders,
            )
            final_response = self._run_before_send_sync(materialized, request, effective_ctx)
            return self._finalize_native_response(final_response, method=method)
        if (
            raw.headers is None
            and not isinstance(inner, Response)
            and (inspect.isgenerator(inner) or _is_potential_special_return(inner))
        ):
            return self._resolve_raw_result_sync(
                inner,
                request=request,
                status_code=effective_status,
                effective_ctx=effective_ctx,
                method=method,
                run_coro=run_coro,
            )
        materialized = self._coerce_background_response(
            raw,
            request.request_id,
            status_code=status_code,
            type_encoders=effective_ctx.type_encoders,
        )
        test_response = self._finalize_native_response(materialized, method=method)
        if effective_ctx.before_send:
            _notify_direct_submit(effective_ctx, request, materialized.status, coro_runner=run_coro)
        return test_response

    def _materialize_raw_result(
        self,
        raw: Any,
        *,
        request: Request,
        status_code: int,
        effective_ctx: ExceptionDispatchContext,
        method: str,
    ) -> "TestResponse | _CapturedDirectResult | tuple[Coroutine[Any, Any, None], _ResponseCapture]":
        """Materialize synchronous returns immediately or return capture/coroutine tuples for direct submits."""
        req_id = request.request_id
        if inspect.isgenerator(raw):
            capture = _ResponseCapture(default_status=status_code)
            _stream_sync_iterable(req_id, status_code, [], raw, stream_submitter=capture.submit_frame)
            return _CapturedDirectResult(
                capture=capture,
                direct_status=capture.status if effective_ctx.before_send else None,
            )

        if isinstance(raw, Response):
            if raw.request_id == 0:
                raw.request_id = req_id
            return self._finalize_native_response(raw, method=method)

        if _is_potential_special_return(raw):
            capture = _ResponseCapture(default_status=status_code)
            outcome = _dispatch_special_return(
                raw,
                req_id,
                capture.submit_response,
                status_code=status_code,
                stream_submitter=capture.submit_frame,
            )
            if outcome is True:
                return _CapturedDirectResult(
                    capture=capture,
                    direct_status=_direct_submit_status(raw, status_code) if effective_ctx.before_send else None,
                )
            if inspect.iscoroutine(outcome):
                return outcome, capture

        response = self._coerce_buffered_response(
            raw,
            req_id,
            status_code=status_code,
            type_encoders=effective_ctx.type_encoders,
        )
        return self._finalize_native_response(response, method=method)

    async def _run_before_send_async(
        self,
        response: Response,
        request: Request,
        ctx: ExceptionDispatchContext,
    ) -> Response:
        """Run ``before_send`` hooks asynchronously, routing hook errors through exception policy."""
        try:
            updated: Response = await apply_before_send_async(response, request, ctx.before_send)
        except Exception as exc:
            if self._should_reraise(exc):
                raise
            coercer = functools.partial(self._coerce_buffered_response, type_encoders=ctx.type_encoders)
            fallback: Response = await handle_exception_async(
                exc,
                request,
                ctx,
                coerce_response=coercer,
                run_before_send=False,
            )
            return fallback
        else:
            return updated

    def _run_before_send_sync(
        self,
        response: Response,
        request: Request,
        ctx: ExceptionDispatchContext,
    ) -> Response:
        """Run ``before_send`` hooks synchronously, routing hook errors through exception policy."""
        try:
            updated: Response = apply_before_send_sync(response, request, ctx.before_send)
        except Exception as exc:
            if self._should_reraise(exc):
                raise
            coercer = functools.partial(self._coerce_buffered_response, type_encoders=ctx.type_encoders)
            fallback: Response = handle_exception_sync(
                exc,
                request,
                ctx,
                coerce_response=coercer,
                run_before_send=False,
            )
            return fallback
        else:
            return updated

    @classmethod
    def _coerce_background_response(
        cls,
        raw: "BackgroundResponse",
        request_id: int,
        *,
        status_code: int = 200,
        type_encoders: Mapping[Any, Callable[[Any], Any]] | None = None,
    ) -> Response:
        """Materialize a ``BackgroundResponse`` inner payload with custom ``type_encoders`` and overrides."""
        effective_status = raw.status_code if raw.status_code is not None else status_code
        response = cls._coerce_buffered_response(
            raw.content,
            request_id,
            status_code=effective_status,
            type_encoders=type_encoders,
        )
        return _apply_background_overrides(
            response,
            status_code=raw.status_code,
            headers=raw.headers,
            request_id=request_id,
        )

    @staticmethod
    def _coerce_buffered_response(
        raw: Any,
        request_id: int,
        *,
        status_code: int = 200,
        type_encoders: Mapping[Any, Callable[[Any], Any]] | None = None,
    ) -> Response:
        """Materialize a buffered handler return value into a native ``Response`` with custom ``type_encoders``."""
        if isinstance(raw, Response):
            if raw.request_id == 0:
                raw.request_id = request_id
            return raw
        if isinstance(raw, bytes):
            return Response(status=status_code, body=raw, request_id=request_id)
        if isinstance(raw, _RAW_BUFFER_TYPES):
            return Response.from_buffer(status_code, raw, None, request_id)
        if isinstance(raw, str):
            return Response(status=status_code, body=raw.encode("utf-8"), request_id=request_id)
        if raw is None and status_code in {204, 304}:
            return Response(status=status_code, body=b"", request_id=request_id)

        unary_tuple = _extract_unary_tuple_response(raw)
        if unary_tuple is not None:
            tup_status, tup_headers, tup_body = unary_tuple
            return Response(status=tup_status, body=tup_body, headers=tup_headers or None, request_id=request_id)

        special = serialize_fastpath_special_result(raw, default_status=status_code)
        if special is not None:
            sp_status, sp_headers, sp_body = special
            sp_str_headers = _to_str_header_pairs(list(sp_headers)) if sp_headers else None
            if isinstance(sp_body, memoryview):
                return Response.from_buffer(sp_status, sp_body, sp_str_headers, request_id)
            return Response(status=sp_status, body=sp_body, headers=sp_str_headers, request_id=request_id)

        body = encode_json_bytes_with_encoders(raw, type_encoders)
        return Response(
            status=status_code,
            body=body,
            headers=[("content-type", "application/json")],
            request_id=request_id,
        )

    @staticmethod
    def _encode_request_body(
        *,
        content: "_BodyContentInput",
        data: "_FormDataInput",
        json: Any,
    ) -> tuple[bytes, str | None]:
        """Encode request body bytes and return an optional default ``content-type`` header."""
        provided = sum(item is not None for item in (content, data, json))
        if provided > 1:
            msg = "Specify at most one of 'content', 'data', or 'json'"
            raise ValueError(msg)
        if json is not None:
            return encode_json_bytes(json), "application/json"
        if content is not None:
            if isinstance(content, str):
                return content.encode("utf-8"), None
            return bytes(content), None
        if data is not None:
            if isinstance(data, Mapping):
                return urllib.parse.urlencode(data, doseq=True).encode("utf-8"), "application/x-www-form-urlencoded"
            if isinstance(data, str):
                return data.encode("utf-8"), None
            return bytes(data), None
        return b"", None

    @staticmethod
    def _normalize_query_params(params: Mapping[str, Any] | Sequence[tuple[str, Any]] | str) -> list[tuple[str, str]]:
        """Normalize mapping, pair sequence, or query string parameters into ``(key, value)`` string pairs."""
        if isinstance(params, str):
            return urllib.parse.parse_qsl(params, keep_blank_values=True)
        pairs: list[tuple[str, str]] = []
        items = params.items() if isinstance(params, Mapping) else params
        for key, value in items:
            if isinstance(value, (list, tuple)):
                pairs.extend((str(key), str(item)) for item in value)
            else:
                pairs.append((str(key), str(value)))
        return pairs

    @staticmethod
    def _normalize_request_headers(headers: "_HeadersInput") -> list[tuple[str, str]]:
        """Normalize a mapping or pair sequence of request headers into ``(name, value)`` string tuples."""
        if headers is None:
            return []
        if isinstance(headers, Mapping):
            return [(str(name), str(value)) for name, value in headers.items()]
        return [(str(name), str(value)) for name, value in headers]


class SyncTestClient(_BaseTestClient):
    """Synchronous in-process HTTP test client driving Vertebra's compiled dispatch pipeline."""

    __test__: ClassVar[bool] = False
    __slots__ = ("_runner",)

    def __init__(
        self,
        app: "Vertebra",
        *,
        base_url: str = "http://testserver",
        headers: Mapping[str, str] | None = None,
        cookies: Mapping[str, str] | None = None,
        client: tuple[str, int] | None = ("127.0.0.1", 0),
        raise_server_exceptions: bool = False,
        run_lifespan: bool = True,
        realtime_transport: Literal["asgi", "ingress"] = "asgi",
    ) -> None:
        """Initialize a synchronous ``SyncTestClient`` for ``app``.

        Args:
            app: Application under test.
            base_url: Base URL that relative request paths resolve against.
            headers: Default headers sent with every request.
            cookies: Initial cookie jar.
            client: Peer address placed in request scopes.
            raise_server_exceptions: Propagate unexpected handler exceptions instead of answering 500.
            run_lifespan: Run application and mount startup and shutdown with the client context.
            realtime_transport: ``"asgi"`` serves LiveState sockets through the mount's ASGI path;
                ``"ingress"`` serves them through an in-process copy of the Vertebra ingress, with its
                ticket grants, admission checks, close codes, and room fan-out, inside the client context.

        Raises:
            ValueError: When ``realtime_transport`` is neither ``"asgi"`` nor ``"ingress"``.
        """
        super().__init__(
            app,
            base_url=base_url,
            headers=headers,
            cookies=cookies,
            client=client,
            raise_server_exceptions=raise_server_exceptions,
            run_lifespan=run_lifespan,
            realtime_transport=realtime_transport,
        )
        self._runner: asyncio.Runner | None = None

    def __enter__(self) -> Self:
        """Start the dedicated event loop runner and execute ``app.startup()`` when ``run_lifespan=True``."""
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            pass
        else:
            msg = "Cannot enter synchronous SyncTestClient inside a running event loop; use AsyncTestClient instead"
            raise RuntimeError(msg)
        if self._runner is None:
            runner = asyncio.Runner()
            runner.__enter__()
            self._runner = runner
        if self._run_lifespan and not self._lifespan_entered:
            try:
                self._runner.run(self._startup_lifespans())
            except BaseException:
                self._runner.close()
                self._runner = None
                raise
            self._lifespan_entered = True
        if self._realtime_transport == "ingress":
            try:
                self._open_ingress(self._runner.get_loop())
            except BaseException:
                self.close()
                raise
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        """Run mount and application shutdown (if started) and close the dedicated event loop runner."""
        del exc_type, exc, tb
        self.close()

    def close(self) -> None:
        """Shut down mount and application lifespans (if entered) and release the event loop runner."""
        runner = self._runner
        lifespan_entered = self._lifespan_entered
        self._lifespan_entered = False
        self._runner = None
        try:
            try:
                if runner is not None and self._ingress_harness is not None:
                    runner.run(self._close_ingress())
            finally:
                if lifespan_entered:
                    if runner is not None:
                        runner.run(self._shutdown_lifespans())
                    else:
                        asyncio.run(self._shutdown_lifespans())
        finally:
            if runner is not None:
                runner.close()

    def recheck_realtime_sockets(self) -> int:
        """Run one authorization recheck over every open ingress LiveState socket.

        Returns:
            The number of sockets the recheck closed: ``1012`` when the worker no longer knows the
            socket, ``1008`` when authorization is revoked or the session expired.

        Raises:
            RuntimeError: Outside ``realtime_transport="ingress"`` or outside the ``with`` block.
        """
        return self._run_coro(self._require_ingress("recheck_realtime_sockets()").recheck())

    def request(
        self,
        method: str,
        url: str,
        *,
        params: "_QueryParamsInput" = None,
        headers: "_HeadersInput" = None,
        cookies: "_CookiesInput" = None,
        content: "_BodyContentInput" = None,
        data: "_FormDataInput" = None,
        json: Any = None,
        client: tuple[str, int] | None = None,
    ) -> TestResponse:
        """Dispatch a single HTTP request synchronously and return a ``TestResponse``."""
        method_upper, resolution, request, scheme, netloc = self._prepare_request(
            method,
            url,
            params=params,
            headers=headers,
            cookies=cookies,
            content=content,
            data=data,
            json=json,
            client=client,
        )
        return self._dispatch_sync(
            method_upper,
            resolution,
            request,
            self._run_coro,
            scheme=scheme,
            netloc=netloc,
        )

    def get(
        self,
        url: str,
        *,
        params: "_QueryParamsInput" = None,
        headers: "_HeadersInput" = None,
        cookies: "_CookiesInput" = None,
        client: tuple[str, int] | None = None,
    ) -> TestResponse:
        """Send an HTTP ``GET`` request."""
        return self.request("GET", url, params=params, headers=headers, cookies=cookies, client=client)

    def post(
        self,
        url: str,
        *,
        params: "_QueryParamsInput" = None,
        headers: "_HeadersInput" = None,
        cookies: "_CookiesInput" = None,
        content: "_BodyContentInput" = None,
        data: "_FormDataInput" = None,
        json: Any = None,
        client: tuple[str, int] | None = None,
    ) -> TestResponse:
        """Send an HTTP ``POST`` request."""
        return self.request(
            "POST",
            url,
            params=params,
            headers=headers,
            cookies=cookies,
            content=content,
            data=data,
            json=json,
            client=client,
        )

    def put(
        self,
        url: str,
        *,
        params: "_QueryParamsInput" = None,
        headers: "_HeadersInput" = None,
        cookies: "_CookiesInput" = None,
        content: "_BodyContentInput" = None,
        data: "_FormDataInput" = None,
        json: Any = None,
        client: tuple[str, int] | None = None,
    ) -> TestResponse:
        """Send an HTTP ``PUT`` request."""
        return self.request(
            "PUT",
            url,
            params=params,
            headers=headers,
            cookies=cookies,
            content=content,
            data=data,
            json=json,
            client=client,
        )

    def patch(
        self,
        url: str,
        *,
        params: "_QueryParamsInput" = None,
        headers: "_HeadersInput" = None,
        cookies: "_CookiesInput" = None,
        content: "_BodyContentInput" = None,
        data: "_FormDataInput" = None,
        json: Any = None,
        client: tuple[str, int] | None = None,
    ) -> TestResponse:
        """Send an HTTP ``PATCH`` request."""
        return self.request(
            "PATCH",
            url,
            params=params,
            headers=headers,
            cookies=cookies,
            content=content,
            data=data,
            json=json,
            client=client,
        )

    def delete(
        self,
        url: str,
        *,
        params: "_QueryParamsInput" = None,
        headers: "_HeadersInput" = None,
        cookies: "_CookiesInput" = None,
        content: "_BodyContentInput" = None,
        data: "_FormDataInput" = None,
        json: Any = None,
        client: tuple[str, int] | None = None,
    ) -> TestResponse:
        """Send an HTTP ``DELETE`` request."""
        return self.request(
            "DELETE",
            url,
            params=params,
            headers=headers,
            cookies=cookies,
            content=content,
            data=data,
            json=json,
            client=client,
        )

    def head(
        self,
        url: str,
        *,
        params: "_QueryParamsInput" = None,
        headers: "_HeadersInput" = None,
        cookies: "_CookiesInput" = None,
        client: tuple[str, int] | None = None,
    ) -> TestResponse:
        """Send an HTTP ``HEAD`` request."""
        return self.request("HEAD", url, params=params, headers=headers, cookies=cookies, client=client)

    def options(
        self,
        url: str,
        *,
        params: "_QueryParamsInput" = None,
        headers: "_HeadersInput" = None,
        cookies: "_CookiesInput" = None,
        client: tuple[str, int] | None = None,
    ) -> TestResponse:
        """Send an HTTP ``OPTIONS`` request."""
        return self.request("OPTIONS", url, params=params, headers=headers, cookies=cookies, client=client)

    @contextlib.contextmanager
    def websocket_connect(
        self,
        url: str,
        *,
        subprotocols: Sequence[str] = (),
        params: "_QueryParamsInput" = None,
        headers: "_HeadersInput" = None,
        cookies: "_CookiesInput" = None,
        client: tuple[str, int] | None = None,
        extensions: Mapping[str, Mapping[str, Any]] | None = None,
        handshake_timeout: float | None = 5.0,
    ) -> Iterator[SyncWebSocketTestSession]:
        """Open a synchronous in-process WebSocket session against a native route or a mounted ASGI or RSGI application.

        Args:
            url: Absolute or base-relative URL; the scheme selects ``ws`` or ``wss``.
            subprotocols: Offered subprotocols, sent as ``Sec-WebSocket-Protocol``.
            params: Query parameters appended to ``url``.
            headers: Request headers merged over client defaults.
            cookies: Cookies merged over the client cookie jar for this handshake.
            client: Peer address placed in the scope; defaults to the client setting.
            extensions: ASGI scope extensions. ``None`` advertises ``websocket.http.response``; a mapping
                without that key makes applications deny with close codes instead of HTTP responses.
                Ingress LiveState sockets deny with HTTP statuses only and need the extension.
            handshake_timeout: Seconds to wait for accept, close, or denial; ``None`` waits forever.

        Yields:
            The accepted session, closed with code ``1000`` on exit.

        Raises:
            WebSocketDenialError: The path matches no native route or ASGI or RSGI mount, the server denied the
                upgrade with an HTTP response, or the application raised before accepting with
                ``raise_server_exceptions=False`` (status ``500``, code ``1011``).
            WebSocketDisconnect: The server closed before accepting, or the application raised before accepting
                with ``raise_server_exceptions=False`` and without the ``websocket.http.response`` extension
                (code ``1011``).
            Exception: The application raised before accepting with ``raise_server_exceptions=True``;
                the original exception propagates unchanged.
            RuntimeError: Called inside a running event loop, or with ``realtime_transport="ingress"`` outside
                the client context.
            TimeoutError: The handshake did not finish within ``handshake_timeout``.
            ValueError: An ingress LiveState socket was opened with ``extensions`` lacking
                ``websocket.http.response`` (raised when ``raise_server_exceptions=True``).
        """
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            pass
        else:
            msg = "Cannot open synchronous WebSocket session inside a running event loop; use AsyncTestClient instead"
            raise RuntimeError(msg)
        target, scope = self._prepare_websocket_target(
            url,
            subprotocols=subprotocols,
            params=params,
            headers=headers,
            cookies=cookies,
            client=client,
            extensions=extensions,
        )
        temp_runner: asyncio.Runner | None = None
        runner = self._runner
        if runner is None:
            temp_runner = asyncio.Runner()
            temp_runner.__enter__()
            runner = temp_runner
        try:
            async_session = AsyncWebSocketTestSession(
                target,
                scope,
                cookie_jar=self._cookies,
                raise_server_exceptions=self._raise_server_exceptions,
                handshake_timeout=handshake_timeout,
                max_unread_frames=_max_unread_frames(target),
            )
            runner.run(async_session.connect())
            sync_session = SyncWebSocketTestSession(async_session, runner)
            caller_failed = False
            try:
                yield sync_session
            except BaseException:
                caller_failed = True
                raise
            finally:
                runner.run(async_session.aclose(suppress_server_error=caller_failed))
        finally:
            if temp_runner is not None:
                temp_runner.close()

    def _run_coro[T](self, coro: Coroutine[Any, Any, T], /) -> T:
        """Run ``coro`` on the context-scoped ``asyncio.Runner`` or an ephemeral loop outside ``with``."""
        if self._runner is not None:
            return self._runner.run(coro)
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return asyncio.run(coro)
        coro.close()
        msg = "Cannot run async handler via synchronous SyncTestClient inside an active event loop; use AsyncTestClient"
        raise RuntimeError(msg)


class AsyncTestClient(_BaseTestClient):
    """Asynchronous in-process HTTP test client driving Vertebra's compiled dispatch pipeline."""

    __slots__ = ()

    async def __aenter__(self) -> Self:
        """Execute application and mount startups when ``run_lifespan=True`` and return ``self``."""
        if self._run_lifespan and not self._lifespan_entered:
            await self._startup_lifespans()
            self._lifespan_entered = True
        if self._realtime_transport == "ingress":
            try:
                self._open_ingress(asyncio.get_running_loop())
            except BaseException:
                await self.aclose()
                raise
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        """Execute mount and application shutdowns when lifespan was entered."""
        del exc_type, exc, tb
        await self.aclose()

    async def aclose(self) -> None:
        """Close ingress LiveState sockets, then shut down mount and application lifespans if entered."""
        try:
            await self._close_ingress()
        finally:
            if self._lifespan_entered:
                self._lifespan_entered = False
                await self._shutdown_lifespans()

    async def recheck_realtime_sockets(self) -> int:
        """Run one authorization recheck over every open ingress LiveState socket.

        Returns:
            The number of sockets the recheck closed: ``1012`` when the worker no longer knows the
            socket, ``1008`` when authorization is revoked or the session expired.

        Raises:
            RuntimeError: Outside ``realtime_transport="ingress"`` or outside the ``async with`` block.
        """
        return await self._require_ingress("recheck_realtime_sockets()").recheck()

    async def request(
        self,
        method: str,
        url: str,
        *,
        params: "_QueryParamsInput" = None,
        headers: "_HeadersInput" = None,
        cookies: "_CookiesInput" = None,
        content: "_BodyContentInput" = None,
        data: "_FormDataInput" = None,
        json: Any = None,
        client: tuple[str, int] | None = None,
    ) -> TestResponse:
        """Dispatch a single HTTP request asynchronously and return a ``TestResponse``."""
        method_upper, resolution, request, scheme, netloc = self._prepare_request(
            method,
            url,
            params=params,
            headers=headers,
            cookies=cookies,
            content=content,
            data=data,
            json=json,
            client=client,
        )
        return await self._dispatch_async(
            method_upper,
            resolution,
            request,
            scheme=scheme,
            netloc=netloc,
        )

    async def get(
        self,
        url: str,
        *,
        params: "_QueryParamsInput" = None,
        headers: "_HeadersInput" = None,
        cookies: "_CookiesInput" = None,
        client: tuple[str, int] | None = None,
    ) -> TestResponse:
        """Send an asynchronous HTTP ``GET`` request."""
        return await self.request("GET", url, params=params, headers=headers, cookies=cookies, client=client)

    async def post(
        self,
        url: str,
        *,
        params: "_QueryParamsInput" = None,
        headers: "_HeadersInput" = None,
        cookies: "_CookiesInput" = None,
        content: "_BodyContentInput" = None,
        data: "_FormDataInput" = None,
        json: Any = None,
        client: tuple[str, int] | None = None,
    ) -> TestResponse:
        """Send an asynchronous HTTP ``POST`` request."""
        return await self.request(
            "POST",
            url,
            params=params,
            headers=headers,
            cookies=cookies,
            content=content,
            data=data,
            json=json,
            client=client,
        )

    async def put(
        self,
        url: str,
        *,
        params: "_QueryParamsInput" = None,
        headers: "_HeadersInput" = None,
        cookies: "_CookiesInput" = None,
        content: "_BodyContentInput" = None,
        data: "_FormDataInput" = None,
        json: Any = None,
        client: tuple[str, int] | None = None,
    ) -> TestResponse:
        """Send an asynchronous HTTP ``PUT`` request."""
        return await self.request(
            "PUT",
            url,
            params=params,
            headers=headers,
            cookies=cookies,
            content=content,
            data=data,
            json=json,
            client=client,
        )

    async def patch(
        self,
        url: str,
        *,
        params: "_QueryParamsInput" = None,
        headers: "_HeadersInput" = None,
        cookies: "_CookiesInput" = None,
        content: "_BodyContentInput" = None,
        data: "_FormDataInput" = None,
        json: Any = None,
        client: tuple[str, int] | None = None,
    ) -> TestResponse:
        """Send an asynchronous HTTP ``PATCH`` request."""
        return await self.request(
            "PATCH",
            url,
            params=params,
            headers=headers,
            cookies=cookies,
            content=content,
            data=data,
            json=json,
            client=client,
        )

    async def delete(
        self,
        url: str,
        *,
        params: "_QueryParamsInput" = None,
        headers: "_HeadersInput" = None,
        cookies: "_CookiesInput" = None,
        content: "_BodyContentInput" = None,
        data: "_FormDataInput" = None,
        json: Any = None,
        client: tuple[str, int] | None = None,
    ) -> TestResponse:
        """Send an asynchronous HTTP ``DELETE`` request."""
        return await self.request(
            "DELETE",
            url,
            params=params,
            headers=headers,
            cookies=cookies,
            content=content,
            data=data,
            json=json,
            client=client,
        )

    async def head(
        self,
        url: str,
        *,
        params: "_QueryParamsInput" = None,
        headers: "_HeadersInput" = None,
        cookies: "_CookiesInput" = None,
        client: tuple[str, int] | None = None,
    ) -> TestResponse:
        """Send an asynchronous HTTP ``HEAD`` request."""
        return await self.request("HEAD", url, params=params, headers=headers, cookies=cookies, client=client)

    async def options(
        self,
        url: str,
        *,
        params: "_QueryParamsInput" = None,
        headers: "_HeadersInput" = None,
        cookies: "_CookiesInput" = None,
        client: tuple[str, int] | None = None,
    ) -> TestResponse:
        """Send an asynchronous HTTP ``OPTIONS`` request."""
        return await self.request("OPTIONS", url, params=params, headers=headers, cookies=cookies, client=client)

    @contextlib.asynccontextmanager
    async def websocket_connect(
        self,
        url: str,
        *,
        subprotocols: Sequence[str] = (),
        params: "_QueryParamsInput" = None,
        headers: "_HeadersInput" = None,
        cookies: "_CookiesInput" = None,
        client: tuple[str, int] | None = None,
        extensions: Mapping[str, Mapping[str, Any]] | None = None,
        handshake_timeout: float | None = 5.0,
    ) -> AsyncIterator[AsyncWebSocketTestSession]:
        """Open an asynchronous in-process WebSocket session against a native route or a mounted ASGI or RSGI application.

        Args:
            url: Absolute or base-relative URL; the scheme selects ``ws`` or ``wss``.
            subprotocols: Offered subprotocols, sent as ``Sec-WebSocket-Protocol``.
            params: Query parameters appended to ``url``.
            headers: Request headers merged over client defaults.
            cookies: Cookies merged over the client cookie jar for this handshake.
            client: Peer address placed in the scope; defaults to the client setting.
            extensions: ASGI scope extensions. ``None`` advertises ``websocket.http.response``; a mapping
                without that key makes applications deny with close codes instead of HTTP responses.
                Ingress LiveState sockets deny with HTTP statuses only and need the extension.
            handshake_timeout: Seconds to wait for accept, close, or denial; ``None`` waits forever.

        Yields:
            The accepted ``AsyncWebSocketTestSession``, closed with code ``1000`` on exit.

        Raises:
            WebSocketDenialError: The path matches no native route or ASGI or RSGI mount, the server denied the
                upgrade with an HTTP response, or the application raised before accepting with
                ``raise_server_exceptions=False`` (status ``500``, code ``1011``).
            WebSocketDisconnect: The server closed before accepting, or the application raised before accepting
                with ``raise_server_exceptions=False`` and without the ``websocket.http.response`` extension
                (code ``1011``).
            Exception: The application raised before accepting with ``raise_server_exceptions=True``;
                the original exception propagates unchanged.
            RuntimeError: Called with ``realtime_transport="ingress"`` outside the client context.
            TimeoutError: The handshake did not finish within ``handshake_timeout``.
            ValueError: An ingress LiveState socket was opened with ``extensions`` lacking
                ``websocket.http.response`` (raised when ``raise_server_exceptions=True``).
        """
        target, scope = self._prepare_websocket_target(
            url,
            subprotocols=subprotocols,
            params=params,
            headers=headers,
            cookies=cookies,
            client=client,
            extensions=extensions,
        )
        session = AsyncWebSocketTestSession(
            target,
            scope,
            cookie_jar=self._cookies,
            raise_server_exceptions=self._raise_server_exceptions,
            handshake_timeout=handshake_timeout,
            max_unread_frames=_max_unread_frames(target),
        )
        await session.connect()
        caller_failed = False
        try:
            yield session
        except BaseException:
            caller_failed = True
            raise
        finally:
            await session.aclose(suppress_server_error=caller_failed)


def create_test_client(
    app: "Vertebra",
    *,
    base_url: str = "http://testserver",
    headers: Mapping[str, str] | None = None,
    cookies: Mapping[str, str] | None = None,
    client: tuple[str, int] | None = ("127.0.0.1", 0),
    raise_server_exceptions: bool = False,
    run_lifespan: bool = True,
    realtime_transport: Literal["asgi", "ingress"] = "asgi",
) -> SyncTestClient:
    """Create a synchronous in-process ``SyncTestClient`` bound to ``app``."""
    return SyncTestClient(
        app,
        base_url=base_url,
        headers=headers,
        cookies=cookies,
        client=client,
        raise_server_exceptions=raise_server_exceptions,
        run_lifespan=run_lifespan,
        realtime_transport=realtime_transport,
    )


def create_async_test_client(
    app: "Vertebra",
    *,
    base_url: str = "http://testserver",
    headers: Mapping[str, str] | None = None,
    cookies: Mapping[str, str] | None = None,
    client: tuple[str, int] | None = ("127.0.0.1", 0),
    raise_server_exceptions: bool = False,
    run_lifespan: bool = True,
    realtime_transport: Literal["asgi", "ingress"] = "asgi",
) -> AsyncTestClient:
    """Create an asynchronous in-process ``AsyncTestClient`` bound to ``app``."""
    return AsyncTestClient(
        app,
        base_url=base_url,
        headers=headers,
        cookies=cookies,
        client=client,
        raise_server_exceptions=raise_server_exceptions,
        run_lifespan=run_lifespan,
        realtime_transport=realtime_transport,
    )


type _QueryParamsInput = Mapping[str, Any] | Sequence[tuple[str, Any]] | str | None
type _HeadersInput = Mapping[str, str] | Sequence[tuple[str, str]] | None
type _CookiesInput = Mapping[str, str] | None
type _BodyContentInput = bytes | bytearray | memoryview | str | None
type _FormDataInput = Mapping[str, Any] | bytes | bytearray | memoryview | str | None


def _apply_route_content_type(
    raw: Any,
    request: Request,
    spec: HandlerSpec,
    ctx: ExceptionDispatchContext,
) -> Any:
    """Return a plain handler result as a ``Response`` carrying the route ``content-type``."""
    return _apply_content_type(raw, request.request_id, spec.status_code, spec.content_type, ctx.type_encoders)


def _max_unread_frames(target: object) -> int | None:
    """Bound unread frames for ingress LiveState sockets the way the ingress send queue does."""
    return SOCKET_QUEUE_DEPTH if isinstance(target, IngressRealtimeApp) else None


class _CoroRunner(Protocol):
    """Callable executing a coroutine and returning its typed result."""

    def __call__[T](self, coro: Coroutine[Any, Any, T], /) -> T: ...


class _CapturedDirectResult(msgspec.Struct, frozen=True):
    """Synchronous direct-submit capture paired with an optional ``on_direct_submit`` status code."""

    capture: "_ResponseCapture"
    direct_status: int | None


class _ResponseCapture:
    """In-memory sink capturing direct-submitted native responses and progressive stream frames."""

    __slots__ = ("chunks", "errored", "headers", "response", "status")

    def __init__(self, default_status: int = 200) -> None:
        self.response: Response | None = None
        self.status: int = default_status
        self.headers: list[tuple[str, str]] = []
        self.chunks: list[bytes] = []
        self.errored: bool = False

    def submit_response(self, response: Response) -> None:
        """Record a materialized native ``Response``."""
        self.response = response

    def submit_frame(
        self,
        request_id: int,
        status: int,
        flags: int,
        headers: list[tuple[bytes, bytes]] | None,
        payload: bytes,
    ) -> None:
        """Record a progressive stream frame emitted by ``_stream_sync_iterable`` or ``_stream_async_iterable``."""
        del request_id
        self.status = status
        if flags & STREAM_FLAG_HEADERS_SENT and headers:
            self.headers.extend(_to_str_header_pairs(headers))
        if flags & STREAM_FLAG_ERROR:
            self.errored = True
        if payload:
            self.chunks.append(bytes(payload))
