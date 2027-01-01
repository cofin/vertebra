"""Unit tests for pre-seeded ScopeState.body, dual v2/v3 direct HTTPRouteHandler dispatch, and Channels/Store swaps."""

import asyncio
import concurrent.futures
import contextlib
import gc
import inspect
import threading
import uuid
import warnings
import weakref
from collections.abc import Callable, Sequence
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Annotated, Any, Generic, TypeVar, cast

import msgspec
import pydantic
import pytest
from pydantic_core import core_schema

import vertebra.extensions.litestar.fastpath as fastpath_mod
from tests.unit.extensions._asgi_extension_contract import (
    AsgiExtensionContractSpec,
    assert_asgi_extension_contract,
    dispatch_asgi_http,
)
from vertebra._vertebra import AsgiProtocol, AsgiScope
from vertebra.extensions.litestar._compat import supports_v2_layer_resolution
from vertebra.extensions.litestar._handlers import handler_has_dependencies_or_dto
from vertebra.extensions.litestar.channels import (
    ChannelsBackend,
    create_channels_plugin,
)
from vertebra.extensions.litestar.config import VertebraConfig
from vertebra.extensions.litestar.fastpath import (
    CompiledRoute,
    DirectRouteDispatcher,
    ScopeState,
    _LitestarCompiledHandlerPlan,
    _PydanticBodyDecoder,
    compile_direct_signature_plan,
    compile_fastpath_routes,
    dispatch_handler_direct,
    preseed_scope_body,
)
from vertebra.extensions.litestar.mcp import LitestarA2AMount
from vertebra.extensions.litestar.offload import is_empty_sentinel
from vertebra.extensions.litestar.plugin import VertebraPlugin
from vertebra.extensions.litestar.router import ExtractedRoute, RouterTable, extract_routes
from vertebra.extensions.litestar.store import (
    MemoryStore,
    swap_response_cache_store,
)
from vertebra.server.routing.compiled import (
    CompiledHandlerPlan,
    CompiledRouteBase,
    QueryParamSpec,
    RouteDispatchProvider,
    coerce_path_param,
    get_attached_fastpath,
    get_fastpath_providers,
    parse_bool_query,
    register_fastpath_provider,
    resolve_fastpath_provider,
    step_coro_sync,
    unregister_fastpath_provider,
)
from vertebra.server.routing.direct import attach_framework_fastpath, wrap_asgi_fastpath
from vertebra.utils.concurrency import run_async
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import decode_json, encode_json_bytes
from vertebra.utils.serializers import pydantic as _pydantic_mod
from vertebra.utils.serializers.pydantic import get_pydantic_type_adapter


class CreateOrderPayload(msgspec.Struct, frozen=True, gc=False):
    """Sample msgspec payload for testing DTO and body extraction."""

    sku: str
    quantity: int


def _load_litestar_fastpath_test_primitives() -> dict[str, Any]:
    """Load Litestar fastpath test classes or fallback doubles when optional extra is absent."""
    litestar_mod = import_optional("litestar")
    ch_mod = import_optional("litestar.channels")
    ch_mem_mod = import_optional("litestar.channels.backends.memory")
    cache_mod = import_optional("litestar.config.response_cache")
    comp_mod = import_optional("litestar.config.compression")
    cors_mod = import_optional("litestar.config.cors")
    csrf_mod = import_optional("litestar.config.csrf")
    conn_mod = import_optional("litestar.connection")
    di_mod = import_optional("litestar.di")
    dto_mod = import_optional("litestar.dto")
    exc_mod = import_optional("litestar.exceptions")
    params_mod = import_optional("litestar.params")
    resp_mod = import_optional("litestar.response")
    store_mod = import_optional("litestar.stores.memory")
    if (
        litestar_mod is not None
        and ch_mod is not None
        and ch_mem_mod is not None
        and cache_mod is not None
        and comp_mod is not None
        and cors_mod is not None
        and csrf_mod is not None
        and conn_mod is not None
        and di_mod is not None
        and dto_mod is not None
        and exc_mod is not None
        and params_mod is not None
        and resp_mod is not None
        and store_mod is not None
    ):

        def _sse_init(self: Any, content: Any, *args: Any, ping_interval: int | None = None, **kwargs: Any) -> None:
            hdrs = dict(kwargs.pop("headers", None) or {})
            if ping_interval is not None:
                hdrs["x-vertebra-sse-ping-interval"] = str(ping_interval)
            resp_mod.ServerSentEvent.__init__(self, content, *args, headers=hdrs, **kwargs)
            self._ping_interval = ping_interval

        def _sse_setattr(self: Any, name: str, value: Any) -> None:
            resp_mod.ServerSentEvent.__setattr__(self, name, value)
            if name == "_ping_interval" and value is not None and hasattr(self, "headers"):
                self.headers["x-vertebra-sse-ping-interval"] = str(value)

        test_sse_cls = type(
            "_TestServerSentEvent",
            (resp_mod.ServerSentEvent,),
            {"__init__": _sse_init, "__setattr__": _sse_setattr},
        )

        return {
            "Controller": litestar_mod.Controller,
            "Litestar": litestar_mod.Litestar,
            "Request": litestar_mod.Request,
            "Router": litestar_mod.Router,
            "get": litestar_mod.get,
            "post": litestar_mod.post,
            "route": litestar_mod.route,
            "ChannelsPlugin": ch_mod.ChannelsPlugin,
            "MemoryChannelsBackend": ch_mem_mod.MemoryChannelsBackend,
            "ResponseCacheConfig": cache_mod.ResponseCacheConfig,
            "CompressionConfig": comp_mod.CompressionConfig,
            "CORSConfig": cors_mod.CORSConfig,
            "CSRFConfig": csrf_mod.CSRFConfig,
            "ASGIConnection": conn_mod.ASGIConnection,
            "Provide": di_mod.Provide,
            "Provider": getattr(di_mod, "Provider", None),
            "NamedDependency": di_mod.NamedDependency,
            "FromPath": params_mod.FromPath,
            "FromQuery": params_mod.FromQuery,
            "JSONBody": params_mod.JSONBody,
            "MsgspecDTO": dto_mod.MsgspecDTO,
            "NotAuthorizedException": exc_mod.NotAuthorizedException,
            "File": resp_mod.File,
            "Response": resp_mod.Response,
            "ServerSentEvent": test_sse_cls,
            "MemoryStore": store_mod.MemoryStore,
        }

    class NotAuthorizedExceptionStub(Exception):
        """Stub NotAuthorizedException matching Litestar HTTPException attributes."""

        def __init__(
            self,
            detail: str = "Not Authorized",
            *,
            status_code: int = 401,
            headers: dict[str, str] | None = None,
            extra: dict[str, Any] | list[Any] | None = None,
        ) -> None:
            super().__init__(detail)
            self.detail = detail
            self.status_code = status_code
            self.headers = headers
            self.extra = extra

    class RequestStub:
        """Stub Litestar Request reading from pre-seeded ScopeState.body."""

        def __init__(self, scope: Any, receive: Any, send: Any) -> None:
            self.scope = scope
            self._receive = receive
            self._send = send
            raw_hdrs = scope.get("headers", [])
            self.headers = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in raw_hdrs}

        async def body(self) -> bytes:
            conn_state = ScopeState.from_scope(self.scope)
            if isinstance(conn_state.body, (bytes, bytearray, memoryview)):
                return bytes(conn_state.body)
            msg = await self._receive()
            return bytes(msg.get("body", b""))

    class ProvideStub:
        def __init__(self, dependency: Callable[..., Any], **_kwargs: Any) -> None:
            self.dependency = dependency

    class MsgspecDTOStub:
        def __class_getitem__(cls, item: Any) -> Any:
            return item

    class FileStub:
        def __init__(self, path: Path | str, **_kwargs: Any) -> None:
            self.path = Path(path)

    class ServerSentEventStub:
        def __init__(self, content: Any, *, ping_interval: int | None = None) -> None:
            self.content = content
            self.ping_interval = ping_interval

    class ASGIResponse:
        def __init__(
            self,
            *,
            body: bytes,
            status_code: int,
            headers: list[tuple[bytes, bytes]] | None = None,
        ) -> None:
            self.body = body
            self.status_code = status_code
            self._headers = headers or [(b"content-type", b"application/json")]

        def encode_headers(self) -> list[tuple[bytes, bytes]]:
            return list(self._headers)

    class ASGIFileResponse:
        def __init__(self, file_path: Path, status_code: int = 200) -> None:
            self.file_path = file_path
            self.status_code = status_code
            self.file_system = None

        def encode_headers(self) -> list[tuple[bytes, bytes]]:
            return [(b"content-type", b"text/plain")]

    class ASGIStreamingSSEResponse:
        def __init__(self, iterator: Any, ping_interval: int | None = None) -> None:
            self.iterator = iterator
            self._ping_interval = ping_interval
            self.status_code = 200

        def encode_headers(self) -> list[tuple[bytes, bytes]]:
            return [(b"content-type", b"text/event-stream")]

    class _RouteHandlerStub:
        def __init__(
            self,
            *,
            path: str,
            method: str,
            fn: Callable[..., Any],
            dto: Any = None,
            guards: Sequence[Callable[..., Any]] = (),
            middleware: Sequence[Any] = (),
            dependencies: dict[str, Any] | None = None,
            after_response: Callable[..., Any] | None = None,
            extra_attrs: dict[str, Any] | None = None,
        ) -> None:
            self.paths = {path}
            self.http_methods = {method}
            self.fn = fn
            self.dto = dto
            self.guards = tuple(guards)
            self.middleware = tuple(middleware)
            self.opt: dict[str, Any] = {}
            self.dependencies = dict(dependencies or {})
            self.after_response = after_response
            self.request_class = RequestStub
            self.status_code = 201 if method == "POST" else 200
            for attr_key, attr_val in (extra_attrs or {}).items():
                setattr(self, attr_key, attr_val)

        async def authorize_connection(self, connection: Any) -> None:
            for guard in self.guards:
                res = guard(connection, self)
                if inspect.isawaitable(res):
                    await res

        async def _get_response_for_request(self, request: RequestStub) -> Any:
            sig = inspect.signature(self.fn)
            kwargs: dict[str, Any] = {}
            if "request" in sig.parameters:
                kwargs["request"] = request
            if "data" in sig.parameters:
                raw = await request.body()
                decoded = decode_json(raw)
                kwargs["data"] = msgspec.convert(decoded, type=self.dto) if self.dto is not None else decoded
            for dep_name, provider in self.dependencies.items():
                if dep_name in sig.parameters:
                    dep_fn = getattr(provider, "dependency", provider)
                    dep_val = dep_fn()
                    kwargs[dep_name] = await dep_val if inspect.isawaitable(dep_val) else dep_val
            out = self.fn(**kwargs)
            if inspect.isawaitable(out):
                out = await out
            if isinstance(out, FileStub):
                return ASGIFileResponse(out.path, status_code=self.status_code)
            if isinstance(out, ServerSentEventStub):
                return ASGIStreamingSSEResponse(out.content, ping_interval=out.ping_interval)
            if isinstance(out, bytes):
                return ASGIResponse(body=out, status_code=self.status_code)
            return ASGIResponse(
                body=encode_json_bytes(out),
                status_code=self.status_code,
            )

    def make_route_decorator(method: str) -> Callable[..., Callable[[Callable[..., Any]], Any]]:
        def decorator(
            path: str,
            *,
            dto: Any = None,
            guards: Sequence[Callable[..., Any]] = (),
            middleware: Sequence[Any] = (),
            dependencies: dict[str, Any] | None = None,
            after_response: Callable[..., Any] | None = None,
            **kwargs: Any,
        ) -> Callable[[Callable[..., Any]], Any]:
            extra_attrs = {k: v for k, v in kwargs.items() if k != "sync_to_thread"}

            def wrap(fn: Callable[..., Any]) -> Any:
                return _RouteHandlerStub(
                    path=path,
                    method=method,
                    fn=fn,
                    dto=dto,
                    guards=guards,
                    middleware=middleware,
                    dependencies=dependencies,
                    after_response=after_response,
                    extra_attrs=extra_attrs,
                )

            return wrap

        return decorator

    class MemoryChannelsBackend:
        def __init__(self, *, history: int = 0) -> None:
            self._history = history

    class ChannelsPlugin:
        def __init__(self, *, backend: Any, channels: Sequence[str] = ()) -> None:
            self._backend = backend
            self.channels = tuple(channels)

    class ResponseCacheConfig:
        def __init__(self, *, store: str = "response_cache") -> None:
            self.store = store

    class MemoryStore:
        """Stub MemoryStore."""

    class CompressionConfigStub(msgspec.Struct, frozen=True, gc=False):
        backend: str = "gzip"
        minimum_size: int = 500

    class CORSConfigStub(msgspec.Struct, frozen=True, gc=False):
        allow_origins: Sequence[str] = ("*",)

    class CSRFConfigStub(msgspec.Struct, frozen=True, gc=False):
        secret: str = "test-csrf-secret"

    class LitestarStub:
        def __init__(
            self,
            route_handlers: Sequence[Any] | None = None,
            *,
            plugins: Sequence[Any] | None = None,
            response_cache_config: Any = None,
            stores: dict[str, Any] | None = None,
            **kwargs: Any,
        ) -> None:
            self.before_send = kwargs.get("before_send")
            self.after_exception = kwargs.get("after_exception")
            self.csrf_config = kwargs.get("csrf_config")
            self.allowed_hosts = kwargs.get("allowed_hosts")
            self.compression_config = kwargs.get("compression_config")
            self.cors_config = kwargs.get("cors_config")
            self.request_max_body_size = kwargs.get("request_max_body_size")
            self.state: dict[str, Any] = dict(kwargs.get("state") or {})
            self.request_class = RequestStub
            self.plugins = SimpleNamespace(plugins=list(plugins or ()))
            self.response_cache_config = response_cache_config
            self.stores = SimpleNamespace(_stores=dict(stores or {}))
            by_path: dict[str, dict[str, Any]] = {}
            for handler in route_handlers or ():
                for path in getattr(handler, "paths", ("/",)):
                    method_map = by_path.setdefault(path, {})
                    for method in getattr(handler, "http_methods", ("GET",)):
                        method_map[method] = handler
            self.routes = [
                SimpleNamespace(path=path, route_handler_map=method_map, path_parameters=())
                for path, method_map in by_path.items()
            ]

    class ControllerStub:
        path: str = ""

    return {
        "Controller": ControllerStub,
        "Litestar": LitestarStub,
        "Request": RequestStub,
        "Response": ASGIResponse,
        "get": make_route_decorator("GET"),
        "post": make_route_decorator("POST"),
        "ChannelsPlugin": ChannelsPlugin,
        "MemoryChannelsBackend": MemoryChannelsBackend,
        "ResponseCacheConfig": ResponseCacheConfig,
        "CompressionConfig": CompressionConfigStub,
        "CORSConfig": CORSConfigStub,
        "CSRFConfig": CSRFConfigStub,
        "ASGIConnection": RequestStub,
        "Provide": ProvideStub,
        "Provider": None,
        "NamedDependency": MsgspecDTOStub,
        "FromPath": MsgspecDTOStub,
        "FromQuery": MsgspecDTOStub,
        "JSONBody": MsgspecDTOStub,
        "MsgspecDTO": MsgspecDTOStub,
        "NotAuthorizedException": NotAuthorizedExceptionStub,
        "File": FileStub,
        "ServerSentEvent": ServerSentEventStub,
        "MemoryStore": MemoryStore,
        "Router": None,
    }


_PRIMS = _load_litestar_fastpath_test_primitives()
if TYPE_CHECKING:
    from litestar import Controller, Litestar, Request, Router, get, post
    from litestar import route as litestar_route
    from litestar.channels import ChannelsPlugin
    from litestar.channels.backends.memory import MemoryChannelsBackend
    from litestar.config.compression import CompressionConfig
    from litestar.config.cors import CORSConfig
    from litestar.config.csrf import CSRFConfig
    from litestar.config.response_cache import ResponseCacheConfig
    from litestar.connection import ASGIConnection
    from litestar.di import NamedDependency, Provide

    Provider: Any = None
    from litestar.dto import MsgspecDTO
    from litestar.exceptions import NotAuthorizedException
    from litestar.params import FromPath, FromQuery, JSONBody
    from litestar.response import File, Response
    from litestar.response import ServerSentEvent as _LitestarServerSentEvent
    from litestar.stores.memory import MemoryStore as LitestarMemoryStore

    class ServerSentEvent(_LitestarServerSentEvent):
        _ping_interval: int | None

        def __init__(self, content: Any, *args: Any, ping_interval: int | None = None, **kwargs: Any) -> None: ...
else:
    Controller = _PRIMS["Controller"]
    Litestar = _PRIMS["Litestar"]
    Request = _PRIMS["Request"]
    Response = _PRIMS["Response"]
    Router = _PRIMS.get("Router")
    get = _PRIMS["get"]
    post = _PRIMS["post"]
    litestar_route = _PRIMS.get("route")
    ChannelsPlugin = _PRIMS["ChannelsPlugin"]
    MemoryChannelsBackend = _PRIMS["MemoryChannelsBackend"]
    ResponseCacheConfig = _PRIMS["ResponseCacheConfig"]
    CompressionConfig = _PRIMS["CompressionConfig"]
    CORSConfig = _PRIMS["CORSConfig"]
    CSRFConfig = _PRIMS["CSRFConfig"]
    ASGIConnection = _PRIMS["ASGIConnection"]
    Provide = _PRIMS["Provide"]
    Provider = _PRIMS.get("Provider")
    NamedDependency = _PRIMS["NamedDependency"]
    FromPath = _PRIMS["FromPath"]
    FromQuery = _PRIMS["FromQuery"]
    JSONBody = _PRIMS["JSONBody"]
    MsgspecDTO = _PRIMS["MsgspecDTO"]
    NotAuthorizedException = _PRIMS["NotAuthorizedException"]
    File = _PRIMS["File"]
    ServerSentEvent = _PRIMS["ServerSentEvent"]
    LitestarMemoryStore = _PRIMS["MemoryStore"]


def _make_scope(
    app: Any,
    *,
    method: str,
    path: str,
    route_handler: Any,
    path_params: dict[str, Any] | None = None,
    headers: list[tuple[bytes, bytes]] | None = None,
) -> AsgiScope:
    """Build a 20-slot AsgiScope populated with Litestar per-request keys."""
    scope = AsgiScope()
    scope["method"] = method
    scope["path"] = path
    scope["raw_path"] = path.encode("latin-1")
    scope["query_string"] = b""
    scope["headers"] = headers or [(b"content-type", b"application/json")]
    scope["app"] = app
    scope["litestar_app"] = app
    scope["path_params"] = path_params or {}
    scope["route_handler"] = route_handler
    scope["path_template"] = path
    return scope


def _make_provider(
    dependency: Callable[..., Any],
    *,
    key: str,
    scope: str = "handler",
    sync_to_thread: bool | None = None,
) -> Any:
    """Build a Litestar v3 Provider or v2 Provide without deprecation warnings."""
    if Provider is not None:
        return Provider(dependency, key=key, scope=scope, sync_to_thread=sync_to_thread)
    return Provide(dependency, sync_to_thread=sync_to_thread)


async def test_preseed_scope_state_body_zero_receive_calls() -> None:
    """Verify preseed_litestar_scope_body allows await request.body() without calling receive()."""

    @post("/echo")
    async def echo_handler(request: Request[Any, Any, Any]) -> bytes:
        body_bytes: bytes = await request.body()
        return body_bytes

    app = Litestar(route_handlers=[echo_handler])
    compiled_map = compile_fastpath_routes(app)
    compiled = next(c for c in compiled_map.values() if c.path_template == "/echo")

    receive_calls = 0

    async def forbidden_receive() -> dict[str, Any]:
        nonlocal receive_calls
        receive_calls += 1
        raise AssertionError("AsgiReceive must not be called when ScopeState.body is pre-seeded")

    async def noop_send(message: dict[str, Any]) -> None:
        _ = message

    payload = b'{"hello":"world"}'
    scope = _make_scope(app, method="POST", path="/echo", route_handler=compiled.route_handler)
    preseed_scope_body(scope, payload)

    async with app.lifespan():
        result = await dispatch_handler_direct(
            compiled,
            scope=scope,
            body=payload,
            receive=forbidden_receive,
            send=noop_send,
        )
    assert receive_calls == 0
    assert result is not None
    status, _headers, raw_body = result
    assert status == 201
    assert raw_body == payload
    assert scope["connection"] is not None


async def test_direct_dispatch_preserves_di_dto_guards_and_after_response() -> None:
    """Verify fused direct dispatch executes Litestar DI, MsgspecDTO, guards, and after_response hooks."""
    after_response_paths: list[str] = []

    async def record_after_response(request: Any) -> None:
        after_response_paths.append(request.scope["path"])

    def require_token_guard(connection: Any, _: Any) -> None:
        if connection.headers.get("x-api-token") != "secret":
            raise NotAuthorizedException("missing secret token")

    def provide_multiplier() -> int:
        return 3

    @post(
        "/orders",
        dto=MsgspecDTO[CreateOrderPayload],
        guards=[require_token_guard],
        dependencies={"multiplier": _make_provider(provide_multiplier, key="multiplier", sync_to_thread=False)},
        after_response=record_after_response,
    )
    async def create_order(
        data: JSONBody[CreateOrderPayload],
        multiplier: NamedDependency[int],
    ) -> dict[str, Any]:
        return {"sku": data.sku, "total": data.quantity * multiplier}

    app = Litestar(route_handlers=[create_order])
    compiled_map = compile_fastpath_routes(app)
    compiled = next(c for c in compiled_map.values() if c.path_template == "/orders")

    body = encode_json_bytes({"sku": "A100", "quantity": 4})

    async def noop_receive() -> dict[str, Any]:
        return {"type": "http.request", "body": body, "more_body": False}

    async def noop_send(message: dict[str, Any]) -> None:
        _ = message

    auth_scope = _make_scope(
        app,
        method="POST",
        path="/orders",
        route_handler=compiled.route_handler,
        headers=[
            (b"content-type", b"application/json"),
            (b"x-api-token", b"secret"),
        ],
    )
    async with app.lifespan():
        result = await dispatch_handler_direct(
            compiled,
            scope=auth_scope,
            body=body,
            receive=noop_receive,
            send=noop_send,
        )
        assert result is not None
        status, _headers, raw_body = result
        assert status == 201
        assert decode_json(raw_body) == {"sku": "A100", "total": 12}
        assert after_response_paths == ["/orders"]

        unauth_scope = _make_scope(
            app,
            method="POST",
            path="/orders",
            route_handler=compiled.route_handler,
            headers=[(b"content-type", b"application/json")],
        )
        with pytest.raises(NotAuthorizedException):
            await dispatch_handler_direct(
                compiled,
                scope=unauth_scope,
                body=body,
                receive=noop_receive,
                send=noop_send,
            )


async def test_direct_dispatch_file_pathsend_and_sse_ping_offload(tmp_path: Path) -> None:
    """Verify ASGIFileResponse emits http.response.pathsend and ASGIStreamingSSEResponse offloads _ping_interval."""
    sample_file = tmp_path / "report.txt"
    sample_file.write_text("zero-copy file body", encoding="utf-8")

    @get("/download", sync_to_thread=False)
    def download_report() -> Any:
        return File(path=sample_file)

    @get("/events", sync_to_thread=False)
    def stream_events() -> Any:
        sse = ServerSentEvent(iter(["tick-1", "tick-2"]))
        sse._ping_interval = 15
        return sse

    app = Litestar(route_handlers=[download_report, stream_events])
    compiled_map = compile_fastpath_routes(app)
    dl_compiled = next(c for c in compiled_map.values() if c.path_template == "/download")
    sse_compiled = next(c for c in compiled_map.values() if c.path_template == "/events")

    sent_messages: list[dict[str, Any]] = []

    async def noop_receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def capture_send(message: dict[str, Any]) -> None:
        sent_messages.append(message)

    dl_scope = _make_scope(app, method="GET", path="/download", route_handler=dl_compiled.route_handler)
    async with app.lifespan():
        dl_res = await dispatch_handler_direct(
            dl_compiled,
            scope=dl_scope,
            body=b"",
            receive=noop_receive,
            send=capture_send,
        )
        assert dl_res is None
        assert sent_messages[0]["type"] == "http.response.start"
        assert sent_messages[0]["status"] == 200
        assert sent_messages[1]["type"] == "http.response.pathsend"
        assert sent_messages[1]["path"] == str(sample_file)

        sent_messages.clear()
        sse_scope = _make_scope(app, method="GET", path="/events", route_handler=sse_compiled.route_handler)

        disconnect_gate = asyncio.Event()

        async def sse_receive() -> dict[str, Any]:
            await disconnect_gate.wait()
            return {"type": "http.disconnect"}

        sse_res = await dispatch_handler_direct(
            sse_compiled,
            scope=sse_scope,
            body=b"",
            receive=sse_receive,
            send=capture_send,
        )
        assert sse_res is None
        assert sent_messages[0]["type"] == "http.response.start"
        assert sent_messages[0]["status"] == 200
        assert (b"x-vertebra-sse-ping-interval", b"15") not in [(k.lower(), v) for k, v in sent_messages[0]["headers"]]
        assert any(m["type"] == "http.response.sse" and m.get("ping_interval_s") == 15 for m in sent_messages)
        assert sent_messages[-1] == {"type": "http.response.body", "body": b"", "more_body": False}

        dl_proto = AsgiProtocol(b"")
        dl_proto_scope = _make_scope(app, method="GET", path="/download", route_handler=dl_compiled.route_handler)
        await dispatch_handler_direct(
            dl_compiled,
            scope=dl_proto_scope,
            body=b"",
            receive=dl_proto.receive,
            send=dl_proto.send,
        )
    assert dl_proto.started is True
    assert dl_proto.complete is True
    assert dl_proto.status == 200
    dl_proto_resp = dl_proto.take_response()
    assert dl_proto_resp.body == b"zero-copy file body"

    @get("/events-proto", sync_to_thread=False)
    def stream_events_proto() -> Any:
        return ServerSentEvent(iter(["tick-1", "tick-2"]), ping_interval=15)

    proto_sse_app = Litestar(route_handlers=[stream_events_proto])
    proto_sse_compiled = next(
        c for c in compile_fastpath_routes(proto_sse_app).values() if c.path_template == "/events-proto"
    )
    sse_proto = AsgiProtocol(b"")
    sse_proto_scope = _make_scope(
        proto_sse_app,
        method="GET",
        path="/events-proto",
        route_handler=proto_sse_compiled.route_handler,
    )
    async with proto_sse_app.lifespan():
        await dispatch_handler_direct(
            proto_sse_compiled,
            scope=sse_proto_scope,
            body=b"",
            receive=sse_proto.receive,
            send=sse_proto.send,
        )
    assert sse_proto.started is True
    assert sse_proto.complete is True
    assert sse_proto.status == 200
    sse_proto_resp = sse_proto.take_response()
    assert (b"x-vertebra-sse-ping-interval", b"15") not in [(k.lower(), v) for k, v in sse_proto_resp.headers]
    assert b"tick-1" in sse_proto_resp.body and b"tick-2" in sse_proto_resp.body


async def test_swap_channels_backend_and_response_cache_store() -> None:
    """Verify MemoryChannelsBackend and MemoryStore are transparently swapped for Vertebra implementations."""

    @get("/cached", cache=True, sync_to_thread=False)
    def get_cached() -> dict[str, str]:
        return {"cached": "yes"}

    channels_plugin = create_channels_plugin(history=10, channels=["alerts"])
    cache_config = ResponseCacheConfig(store="response_cache")
    app = Litestar(
        route_handlers=[get_cached],
        plugins=[channels_plugin],
        response_cache_config=cache_config,
        stores={"response_cache": LitestarMemoryStore()},
    )

    swapped_channels = channels_plugin._backend
    assert isinstance(swapped_channels, ChannelsBackend)
    await swapped_channels.on_startup()
    await swapped_channels.subscribe(["alerts"])
    await swapped_channels.publish(b"alert-1", ["alerts"])
    history = await swapped_channels.get_history("alerts")
    assert history == [b"alert-1"]

    received_events: list[tuple[str, bytes]] = []
    stream_started = asyncio.Event()

    async def _consume_events() -> None:
        stream_started.set()
        async for ch, payload in swapped_channels.stream_events():
            received_events.append((ch, payload))

    consumer_task = asyncio.create_task(_consume_events())
    await stream_started.wait()
    await asyncio.sleep(0)

    await swapped_channels.subscribe(["dynamic_topic"])
    await swapped_channels.publish(b"dyn-1", ["dynamic_topic"])
    await asyncio.sleep(0)
    assert ("dynamic_topic", b"dyn-1") in received_events

    await swapped_channels.unsubscribe(["dynamic_topic"])
    await swapped_channels.publish(b"dyn-2", ["dynamic_topic"])
    await asyncio.sleep(0)
    assert ("dynamic_topic", b"dyn-2") not in received_events

    await swapped_channels.unsubscribe(["alerts"])
    await swapped_channels.on_shutdown()
    await asyncio.wait_for(consumer_task, timeout=1.0)

    swapped_store = swap_response_cache_store(app)
    assert isinstance(swapped_store, MemoryStore)
    async with swapped_store as ctx_store:
        assert ctx_store is swapped_store
        await swapped_store.set("k1", b"v1", expires_in=60)
        assert await swapped_store.exists("k1") is True
        assert await swapped_store.get("k1") == b"v1"
        ttl = await swapped_store.expires_in("k1")
        assert ttl is not None and ttl > 0
        await swapped_store.delete("k1")
        assert await swapped_store.get("k1") is None


def test_litestar_plugin_keeps_memory_channels_and_response_cache_by_default() -> None:
    """The default VertebraConfig leaves Litestar's channels backend and response cache store in place."""
    channels_plugin = ChannelsPlugin(backend=MemoryChannelsBackend(history=10), channels=["alerts"])
    plugin = VertebraPlugin()
    app = Litestar(
        route_handlers=[],
        plugins=[channels_plugin, plugin],
        response_cache_config=ResponseCacheConfig(store="response_cache"),
        stores={"response_cache": LitestarMemoryStore()},
    )
    plugin.ensure_finalized(app)
    assert type(channels_plugin._backend) is MemoryChannelsBackend
    assert type(app.stores.get("response_cache")) is LitestarMemoryStore


async def test_fastpath_bypass_dispatches_eligible_sync_and_async_routes_and_skips_ineligible() -> None:
    """Verify LitestarFastPathBypass.dispatch runs eligible sync/async routes directly and returns None for ineligible routes."""

    def sample_guard(_conn: Any, _handler: Any) -> None:
        return None

    def noop_middleware(app: Any) -> Any:
        async def middleware(scope: Any, receive: Any, send: Any) -> None:
            await app(scope, receive, send)

        return middleware

    @get("/items/{item_id:int}", sync_to_thread=False)
    def get_item(item_id: FromPath[int], limit: FromQuery[int] = 5) -> dict[str, int]:
        return {"id": item_id, "limit": limit}

    @post("/fast-orders")
    async def create_fast_order(data: JSONBody[CreateOrderPayload]) -> dict[str, Any]:
        return {"sku": data.sku, "qty": data.quantity}

    @get("/guarded", guards=[sample_guard], sync_to_thread=False)
    def guarded_route() -> dict[str, str]:
        return {"ok": "guarded"}

    @get("/wrapped", middleware=[noop_middleware], sync_to_thread=False)
    def middleware_route() -> dict[str, str]:
        return {"ok": "wrapped"}

    app = Litestar(route_handlers=[get_item, create_fast_order, guarded_route, middleware_route])
    router_table = extract_routes(app)
    bypass = DirectRouteDispatcher(router_table, app=app)

    async def forbidden_receive() -> dict[str, Any]:
        raise AssertionError("receive() must not be called on GET or pre-supplied POST body")

    async def noop_send(message: dict[str, Any]) -> None:
        _ = message

    get_scope = AsgiScope.from_parts(
        method="GET",
        path="/items/42",
        query_string="limit=15",
        headers=[(b"accept", b"application/json")],
    )
    get_res = await bypass.dispatch(get_scope, forbidden_receive, noop_send)
    assert get_res is not None
    status_get, headers_get, body_get = get_res
    assert status_get == 200
    assert (b"content-type", b"application/json") in [(k.lower(), v) for k, v in headers_get]
    assert decode_json(bytes(body_get)) == {"id": 42, "limit": 15}

    post_scope = AsgiScope.from_parts(
        method="POST",
        path="/fast-orders",
        headers=[(b"content-type", b"application/json")],
    )
    post_payload = b'{"sku":"X1","quantity":7}'
    post_res = await bypass.dispatch(post_scope, forbidden_receive, noop_send, body=post_payload)
    assert post_res is not None
    status_post, _headers_post, body_post = post_res
    assert status_post == 201
    assert decode_json(bytes(body_post)) == {"sku": "X1", "qty": 7}

    guarded_scope = AsgiScope.from_parts(method="GET", path="/guarded")
    assert await bypass.dispatch(guarded_scope, forbidden_receive, noop_send) is None

    mw_scope = AsgiScope.from_parts(method="GET", path="/wrapped")
    assert await bypass.dispatch(mw_scope, forbidden_receive, noop_send) is None

    missing_scope = AsgiScope.from_parts(method="GET", path="/does-not-exist")
    assert await bypass.dispatch(missing_scope, forbidden_receive, noop_send) is None

    ws_scope: dict[str, Any] = {"type": "websocket", "method": "GET", "path": "/items/42"}
    assert await bypass.dispatch(ws_scope, forbidden_receive, noop_send) is None


async def test_fastpath_wrap_asgi_replays_body_on_fallback_and_handles_empty_sentinel() -> None:
    """Verify ScopeState.body starts as Empty and wrap_asgi replays drained receive() chunks to fallback_app."""

    @post("/strict-order")
    async def strict_order(data: JSONBody[CreateOrderPayload]) -> dict[str, Any]:
        return {"sku": data.sku, "quantity": data.quantity}

    app = Litestar(route_handlers=[strict_order])
    bypass = DirectRouteDispatcher.from_app(app)

    fresh_scope: dict[str, Any] = {
        "type": "http",
        "method": "POST",
        "path": "/strict-order",
        "query_string": b"",
        "headers": [(b"content-type", b"application/json")],
    }
    fresh_state = ScopeState.from_scope(cast("Any", fresh_scope))
    assert is_empty_sentinel(fresh_state.body)

    invalid_payload = b'{"sku":"BAD","quantity":"not-an-int"}'
    chunks = [
        {"type": "http.request", "body": invalid_payload[:14], "more_body": True},
        {"type": "http.request", "body": invalid_payload[14:], "more_body": False},
    ]
    idx = 0

    async def chunked_receive() -> dict[str, Any]:
        nonlocal idx
        if idx < len(chunks):
            msg = chunks[idx]
            idx += 1
            return msg
        return {"type": "http.request", "body": b"", "more_body": False}

    fallback_bodies: list[bytes] = []
    sent_events: list[dict[str, Any]] = []

    async def fallback_app(scope: Any, receive: Any, send: Any) -> None:
        _ = scope
        parts: list[bytes] = []
        while True:
            msg = await receive()
            parts.append(msg.get("body", b""))
            if not msg.get("more_body", False):
                break
        fallback_bodies.append(b"".join(parts))
        await send({"type": "http.response.start", "status": 400, "headers": [(b"content-type", b"application/json")]})
        await send({"type": "http.response.body", "body": b'{"status_code":400}', "more_body": False})

    async def send_event(event: dict[str, Any]) -> None:
        sent_events.append(event)

    wrapped = bypass.wrap_asgi(fallback_app)
    await wrapped(fresh_scope, chunked_receive, send_event)

    assert fallback_bodies == [invalid_payload]
    assert sent_events[0]["status"] == 400


async def test_fastpath_http_exception_serialization_disqualifiers_query_and_upload_cleanup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify HTTPException JSON responses, disqualifiers, default str media_type, first query value, and UploadFile close."""
    monkeypatch.delenv("VERTEBRA_SERVER_ACTIVE", raising=False)
    monkeypatch.delenv("VERTEBRA_RUST_OFFLOAD", raising=False)

    def default_litestar_exc_handler(_req: Any, _exc: Any) -> Any:
        return None

    default_litestar_exc_handler.__module__ = "litestar.exceptions.responses"

    @get("/deny", exception_handlers={Exception: default_litestar_exc_handler}, sync_to_thread=False)
    def deny_route() -> dict[str, str]:
        raise NotAuthorizedException("token expired", status_code=401, headers={"x-auth-error": "expired"})

    @get("/plain-text", sync_to_thread=False)
    def plain_text_route(tag: FromQuery[str] = "none") -> str:
        return f"hello:{tag}"

    @get("/with-custom-headers", response_headers={"x-custom": "1"}, sync_to_thread=False)
    def custom_headers_route() -> dict[str, str]:
        return {"ok": "headers"}

    app = Litestar(
        route_handlers=[deny_route, plain_text_route, custom_headers_route],
        request_max_body_size=16,
    )
    bypass = DirectRouteDispatcher.from_app(app)

    async def noop_receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def noop_send(message: dict[str, Any]) -> None:
        _ = message

    deny_scope = AsgiScope.from_parts(method="GET", path="/deny")
    deny_res = await bypass.dispatch(deny_scope, noop_receive, noop_send)
    assert deny_res is not None
    deny_status, deny_headers, deny_body = deny_res
    assert deny_status == 401
    assert (b"x-auth-error", b"expired") in [(k.lower(), v) for k, v in deny_headers]
    assert decode_json(bytes(deny_body))["detail"] == "token expired"

    text_scope = AsgiScope.from_parts(method="GET", path="/plain-text", query_string="tag=first&tag=second")
    text_res = await bypass.dispatch(text_scope, noop_receive, noop_send)
    assert text_res is not None
    text_status, text_headers, text_body = text_res
    assert text_status == 200
    assert (b"content-type", b"text/plain; charset=utf-8") in [(k.lower(), v) for k, v in text_headers]
    assert text_body == b"hello:first"

    hdr_route = next(c for c in bypass._compiled_routes.values() if c.path_template == "/with-custom-headers")
    assert hdr_route.handler_id not in bypass._direct_plans

    csrf_app = Litestar(route_handlers=[plain_text_route], csrf_config=CSRFConfig(secret="test-csrf-secret-1234"))
    csrf_bypass = DirectRouteDispatcher.from_app(csrf_app)
    assert (
        await csrf_bypass.dispatch(AsgiScope.from_parts(method="GET", path="/plain-text"), noop_receive, noop_send)
        is None
    )

    py_comp_app = Litestar(route_handlers=[plain_text_route], compression_config=CompressionConfig(backend="gzip"))
    py_comp_bypass = DirectRouteDispatcher.from_app(py_comp_app)
    assert (
        await py_comp_bypass.dispatch(AsgiScope.from_parts(method="GET", path="/plain-text"), noop_receive, noop_send)
        is None
    )

    closed_files: list[str] = []

    class _UploadFileDouble:
        def __init__(self, name: str) -> None:
            self.name = name

        async def close(self) -> None:
            closed_files.append(self.name)

    @post("/upload")
    async def upload_handler(request: Request[Any, Any, Any]) -> dict[str, str]:
        conn_state: Any = ScopeState.from_scope(request.scope)
        if hasattr(conn_state, "form"):
            conn_state.form = {"file": _UploadFileDouble("doc.pdf")}
        else:
            conn_state._form = {"file": _UploadFileDouble("doc.pdf")}
        return {"uploaded": "yes"}

    upload_app = Litestar(route_handlers=[upload_handler])
    upload_compiled_map = compile_fastpath_routes(upload_app)
    upload_compiled = next(c for c in upload_compiled_map.values() if c.path_template == "/upload")
    upload_scope = _make_scope(upload_app, method="POST", path="/upload", route_handler=upload_compiled.route_handler)
    async with upload_app.lifespan():
        await dispatch_handler_direct(
            upload_compiled,
            scope=upload_scope,
            body=b"",
            receive=noop_receive,
            send=noop_send,
        )
    assert closed_files == ["doc.pdf"]


async def test_v2_ownership_layers_hooks_metadata_and_unoffloaded_middleware_disqualifiers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify v2 ownership_layers hooks/metadata and un-offloaded Python compression/CORS disqualify fastpath."""

    async def noop_receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def noop_send(message: dict[str, Any]) -> None:
        _ = message

    def controller_after_request(resp: Any) -> Any:
        return resp

    class _CustomResponse:
        pass

    @get("/v2-after-req", sync_to_thread=False)
    def v2_after_req_route() -> dict[str, str]:
        return {"ok": "v2"}

    after_req_router = Router(path="/", after_request=controller_after_request, route_handlers=[v2_after_req_route])

    @get("/v2-layered-decoders", sync_to_thread=False)
    def v2_decoders_route() -> dict[str, str]:
        return {"ok": "decoders"}

    if supports_v2_layer_resolution(v2_decoders_route):
        monkeypatch.setattr(v2_decoders_route, "resolve_type_decoders", lambda: [(lambda x: isinstance(x, str), str)])
        decoders_entry: Any = v2_decoders_route
    else:
        decoders_entry = Router(
            path="/",
            type_decoders=[(lambda x: isinstance(x, str), str)],
            route_handlers=[v2_decoders_route],
        )

    @get("/v2-layered-resp-cls", sync_to_thread=False)
    def v2_resp_cls_route() -> dict[str, str]:
        return {"ok": "resp_cls"}

    resp_cls_router = Router(path="/", response_class=cast("Any", _CustomResponse), route_handlers=[v2_resp_cls_route])

    v2_app = Litestar(route_handlers=[after_req_router, decoders_entry, resp_cls_router])
    v2_bypass = DirectRouteDispatcher.from_app(v2_app)
    after_req_compiled = next(c for c in v2_bypass._compiled_routes.values() if c.path_template == "/v2-after-req")
    assert after_req_compiled.has_middleware is True
    assert after_req_compiled.is_bypass_eligible is False
    assert (
        await v2_bypass.dispatch(AsgiScope.from_parts(method="GET", path="/v2-after-req"), noop_receive, noop_send)
        is None
    )

    decoders_compiled = next(
        c for c in v2_bypass._compiled_routes.values() if c.path_template == "/v2-layered-decoders"
    )
    assert decoders_compiled.handler_id not in v2_bypass._direct_plans

    resp_cls_compiled = next(
        c for c in v2_bypass._compiled_routes.values() if c.path_template == "/v2-layered-resp-cls"
    )
    assert resp_cls_compiled.handler_id not in v2_bypass._direct_plans

    monkeypatch.setenv("VERTEBRA_SERVER_ACTIVE", "1")

    @get("/hello-active", sync_to_thread=False)
    def hello_active() -> dict[str, str]:
        return {"ok": "active"}

    unstripped_comp_app = Litestar(
        route_handlers=[hello_active],
        compression_config=CompressionConfig(backend="gzip"),
    )
    unstripped_comp_bypass = DirectRouteDispatcher.from_app(unstripped_comp_app)
    assert (
        await unstripped_comp_bypass.dispatch(
            AsgiScope.from_parts(method="GET", path="/hello-active"),
            noop_receive,
            noop_send,
        )
        is None
    )

    unstripped_comp_app.compression_config = None
    stripped_comp_bypass = DirectRouteDispatcher.from_app(unstripped_comp_app)
    stripped_res = await stripped_comp_bypass.dispatch(
        AsgiScope.from_parts(method="GET", path="/hello-active"),
        noop_receive,
        noop_send,
    )
    assert stripped_res is not None
    assert stripped_res[0] == 200

    py_cors_app = Litestar(
        route_handlers=[hello_active],
        cors_config=CORSConfig(allow_origins=["https://example.com"]),
    )
    py_cors_app.state["vertebra_config"] = VertebraConfig(offload_cors=False)
    py_cors_bypass = DirectRouteDispatcher.from_app(py_cors_app)
    assert (
        await py_cors_bypass.dispatch(
            AsgiScope.from_parts(method="GET", path="/hello-active"),
            noop_receive,
            noop_send,
        )
        is None
    )

    py_cors_app.state["vertebra_config"] = VertebraConfig(offload_cors=True)
    rust_cors_bypass = DirectRouteDispatcher.from_app(py_cors_app)
    rust_cors_res = await rust_cors_bypass.dispatch(
        AsgiScope.from_parts(method="GET", path="/hello-active"),
        noop_receive,
        noop_send,
    )
    assert rust_cors_res is not None
    assert rust_cors_res[0] == 200

    @post("/mv-echo")
    async def mv_echo(data: JSONBody[CreateOrderPayload]) -> dict[str, Any]:
        return {"sku": data.sku, "quantity": data.quantity}

    mv_app = Litestar(route_handlers=[mv_echo])
    mv_bypass = DirectRouteDispatcher.from_app(mv_app)
    mv_scope = AsgiScope.from_parts(
        method="POST",
        path="/mv-echo",
        headers=[(b"content-type", b"application/json")],
    )
    conn_state: Any = ScopeState.from_scope(cast("Any", mv_scope))
    conn_state.body = memoryview(b'{"sku":"MV1","quantity":2}')
    mv_res = await mv_bypass.dispatch(mv_scope, noop_receive, noop_send)
    assert mv_res is not None
    assert decode_json(bytes(mv_res[2])) == {"sku": "MV1", "quantity": 2}


async def test_litestar_fastpath_wrap_asgi_uses_send_raw_response_and_mount_prefix() -> None:
    """Verify DirectRouteDispatcher.wrap_asgi invokes send.send_raw_response directly and strips root_path."""

    @get("/items/{item_id:int}", sync_to_thread=False)
    def get_item(item_id: FromPath[int]) -> dict[str, int]:
        return {"item_id": item_id}

    app = Litestar(route_handlers=[get_item])
    bypass = DirectRouteDispatcher.from_app(app)

    async def fallback_app(_scope: Any, _receive: Any, _send: Any) -> None:
        raise AssertionError("fallback_app must not be called for matched fastpath route")

    wrapped = bypass.wrap_asgi(fallback_app)
    result = await dispatch_asgi_http(
        wrapped, method="GET", path="/sub/items/99", root_path="/sub", use_raw_sender=True
    )
    assert len(result.raw_calls) == 1
    assert result.raw_calls[0][0] == 200
    assert decode_json(result.raw_calls[0][2]) == {"item_id": 99}
    assert result.json() == {"item_id": 99}
    assert getattr(wrapped, "__vertebra_fastpath__", None) is bypass


async def test_fastpath_core_provider_registry_and_shared_primitives() -> None:
    """Verify RouteDispatchProvider registration, __vertebra_fastpath__ attachment, CompiledHandlerPlan, and step_coro_sync."""
    assert tuple(p.name for p in get_fastpath_providers()) == (
        "litestar",
        "fastapi",
        "starlette",
        "flask",
        "django",
    )

    class _CustomApp:
        def __init__(self) -> None:
            self.custom_marker = True

        async def __call__(self, _scope: Any, _receive: Any, send: Any) -> None:
            await send({"type": "http.response.start", "status": 404, "headers": []})
            await send({"type": "http.response.body", "body": b"", "more_body": False})

    class _CustomBypass:
        def __init__(self, mount_prefix: str) -> None:
            self._mount_prefix = mount_prefix

        async def dispatch(
            self,
            scope: Any,
            _receive: Any,
            _send: Any,
        ) -> tuple[int, list[tuple[bytes, bytes]], bytes] | None:
            if scope.get("path") == f"{self._mount_prefix}/ping":
                return (200, [(b"content-type", b"application/json")], b'{"custom":true}')
            return None

        def wrap_asgi(self, fallback_app: Callable[..., Any]) -> Callable[..., Any]:
            return wrap_asgi_fastpath(self, fallback_app)

    class _CustomProvider:
        name = "custom-test"

        def detect(self, app: Any) -> bool:
            return bool(getattr(app, "custom_marker", False))

        def build(self, app: Any, *, mount_prefix: str = "") -> Any:
            _ = app
            return _CustomBypass(mount_prefix)

    provider = _CustomProvider()
    assert isinstance(provider, RouteDispatchProvider)
    register_fastpath_provider(provider, prepend=True)
    try:
        custom_app = _CustomApp()
        assert resolve_fastpath_provider(custom_app) is provider
        wrapped_custom = attach_framework_fastpath(custom_app, mount_prefix="/ext")
        assert getattr(custom_app, "__vertebra_fastpath__", None) is not None

        proto = AsgiProtocol(b"")
        scope = AsgiScope.from_parts(method="GET", path="/ext/ping")
        await wrapped_custom(scope, proto.receive, proto.send)
        assert decode_json(proto.take_response().body) == {"custom": True}
    finally:
        unregister_fastpath_provider("custom-test")

    @get("/core-check", sync_to_thread=False)
    def core_check(flag: FromQuery[bool] = False) -> dict[str, bool]:
        return {"flag": flag}

    ls_app = Litestar(route_handlers=[core_check])
    attach_framework_fastpath(ls_app)
    ls_fp = get_attached_fastpath(ls_app)
    assert isinstance(ls_fp, DirectRouteDispatcher)
    plan = next(iter(ls_fp._direct_plans.values()))
    assert isinstance(plan, CompiledHandlerPlan)
    assert all(isinstance(qp, QueryParamSpec) for qp in plan.query_params)

    assert parse_bool_query("yes") is True
    assert parse_bool_query("off") is False
    with pytest.raises(ValueError, match="invalid boolean"):
        parse_bool_query("invalid")

    sample_id = uuid.UUID("12345678-1234-5678-1234-567812345678")
    assert coerce_path_param("42", "int") == 42
    assert coerce_path_param("2.5", "float") == 2.5
    assert coerce_path_param(str(sample_id), "uuid") == sample_id
    assert coerce_path_param("raw", "string") == "raw"

    async def _immediate_coro() -> str:
        return "done"

    async def _suspended_coro() -> str:
        await asyncio.sleep(0)
        return "later"

    assert step_coro_sync(_immediate_coro()) == (True, "done")
    assert step_coro_sync(_suspended_coro()) == (False, None)


def test_litestar_compiled_route_inherits_compiled_route_base() -> None:
    """Litestar CompiledRoute inherits CompiledRouteBase."""
    assert issubclass(CompiledRoute, CompiledRouteBase)


async def test_litestar_fastpath_v3_jsonbody_head_sync_to_thread_and_store_exports(tmp_path: Path) -> None:
    """Verify typed Decoder cache, HEAD body stripping, sync_to_thread, v3 DI hook, Response exact check, and store namespace."""
    import contextlib
    import threading

    from litestar import route
    from litestar.background_tasks import BackgroundTask
    from litestar.params import JSONBody as LitestarJSONBody
    from litestar.response import Redirect, Response

    import vertebra.extensions.litestar as ls_ext
    from vertebra.extensions.litestar._responses import serialize_litestar_response

    class _Item(msgspec.Struct):
        name: str

    caller_tid = threading.get_ident()
    worker_tids: list[int] = []

    @get("/threaded", sync_to_thread=True)
    def threaded_route() -> dict[str, str]:
        worker_tids.append(threading.get_ident())
        return {"ok": "threaded"}

    @post("/typed-body")
    async def typed_body(data: LitestarJSONBody[_Item]) -> dict[str, str]:
        return {"name": data.name}

    @route("/head-check", http_method=["GET", "HEAD"], sync_to_thread=False)
    def head_check() -> str:
        return "hello-world"

    @post("/v3-body")
    async def v3_body(payload: LitestarJSONBody[_Item]) -> dict[str, str]:
        return {"name": payload.name}

    with warnings.catch_warnings():
        warnings.filterwarnings("ignore", message=r".*query parameter 'payload'.*", category=DeprecationWarning)
        app = Litestar(route_handlers=[threaded_route, typed_body, head_check, v3_body])
    fp = DirectRouteDispatcher.from_app(app)

    async def noop_receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def noop_send(_msg: dict[str, Any]) -> None:
        return None

    typed_plan = next(p for p in fp._direct_plans.values() if p.body_param == "data")
    assert isinstance(typed_plan.body_decoder, msgspec.json.Decoder)
    v3_plan = next(p for p in fp._direct_plans.values() if p.body_param == "payload")
    assert isinstance(v3_plan.body_decoder, msgspec.json.Decoder)
    res_v3_body = await fp.dispatch(
        AsgiScope.from_parts(method="POST", path="/v3-body", body=b'{"name":"gear"}'),
        noop_receive,
        noop_send,
    )
    assert res_v3_body is not None and decode_json(bytes(res_v3_body[2])) == {"name": "gear"}

    res_threaded = await fp.dispatch(AsgiScope.from_parts(method="GET", path="/threaded"), noop_receive, noop_send)
    assert res_threaded is not None and res_threaded[0] == 200
    assert worker_tids and worker_tids[0] != caller_tid

    res_head = await fp.dispatch(AsgiScope.from_parts(method="HEAD", path="/head-check"), noop_receive, noop_send)
    assert res_head is not None
    assert res_head[2] == b""
    assert {k.lower(): v for k, v in res_head[1]}[b"content-length"] == b"11"

    assert serialize_litestar_response(Redirect("/next"), default_status=302) is None
    etag_resp_cls = type("Response", (), {"__module__": "litestar.response.base"})
    resp_with_etag = etag_resp_cls()
    resp_with_etag.content = "hi"
    resp_with_etag.status_code = 200
    resp_with_etag.etag = SimpleNamespace(value="1")
    assert serialize_litestar_response(resp_with_etag, default_status=200) is None
    assert serialize_litestar_response(Response("hi", encoding="latin-1"), default_status=200) is not None

    di_events: list[str] = []
    bg_ran: list[bool] = []

    class _V3Handler:
        _injection_setup = object()

        @contextlib.asynccontextmanager
        async def _create_di_request_context(self, dep_ctx: Any, scope: Any) -> Any:
            di_events.append(f"enter:{dep_ctx}")
            try:
                yield
            finally:
                di_events.append("exit")

        async def _call_handler_function(self, *, request: Any) -> Any:
            _ = request
            from litestar.response.base import ASGIResponse as RealASGIResponse

            return RealASGIResponse(
                status_code=200,
                body=b"v3-ok",
                media_type="text/plain",
                background=BackgroundTask(lambda: bg_ran.append(True)),
            )

    class _DummyReq:
        def __init__(self, scope: Any, receive: Any, send: Any) -> None:
            _ = (scope, receive, send)

    v3_compiled = CompiledRoute(
        handler_id=999,
        method="GET",
        path_template="/v3",
        route=None,
        route_handler=_V3Handler(),
        kwargs_model=None,
        request_class=_DummyReq,
        has_guards=False,
        has_middleware=False,
        has_before_send=False,
        after_response=None,
        handler_owns_get_response=False,
        handler_owns_call_handler=True,
        has_injection_setup=True,
    )
    v3_scope: dict[str, Any] = {
        "type": "http",
        "method": "GET",
        "path": "/v3",
        "headers": [],
        "state": {},
        "app": SimpleNamespace(dependency_context="ctx1"),
    }
    v3_res = await dispatch_handler_direct(v3_compiled, scope=v3_scope, body=b"", receive=noop_receive, send=noop_send)
    assert v3_res is not None and v3_res[2] == b"v3-ok"
    assert di_events == ["enter:ctx1", "exit"]
    assert bg_ran == [True]

    sample_file = tmp_path / "ranged.txt"
    sample_file.write_text("0123456789", encoding="utf-8")

    @get("/ranged", sync_to_thread=False)
    def ranged_file() -> Any:
        return File(path=sample_file)

    ranged_app = Litestar(route_handlers=[ranged_file])
    ranged_compiled = next(iter(compile_fastpath_routes(ranged_app).values()))
    sent_ranged: list[dict[str, Any]] = []

    async def capture_ranged(msg: dict[str, Any]) -> None:
        sent_ranged.append(msg)

    ranged_scope = _make_scope(
        ranged_app,
        method="GET",
        path="/ranged",
        route_handler=ranged_compiled.route_handler,
        headers=[(b"if-none-match", b'"abc"')],
    )
    async with ranged_app.lifespan():
        await dispatch_handler_direct(
            ranged_compiled, scope=ranged_scope, body=b"", receive=noop_receive, send=capture_ranged
        )
    assert all(m["type"] != "http.response.pathsend" for m in sent_ranged)

    mem_store = ls_ext.MemoryStore(key_prefix="root")
    ns_a = mem_store.with_namespace("alpha")
    ns_b = mem_store.with_namespace("beta")
    await ns_a.set_many({"k": b"1", "k2": b"2"})
    await ns_b.set("k", b"9")
    assert await ns_a.get_many(["k", "k2", "missing"]) == {"k": b"1", "k2": b"2", "missing": None}
    assert await ns_b.get("k") == b"9"
    assert await mem_store.get("k") is None
    await ns_a.delete_all()
    assert await ns_b.get("k") == b"9"

    _ = v3_body


class _LitestarCycleAnchor:
    """Weak-referenceable helper holding a back-reference to a Litestar struct instance."""

    owner: Any = None


@pytest.mark.parametrize(
    "struct_cls",
    [
        pytest.param(CompiledRoute, id="compiled-route"),
        pytest.param(VertebraConfig, id="vertebra-config"),
        pytest.param(ExtractedRoute, id="extracted-route"),
        pytest.param(_LitestarCompiledHandlerPlan, id="litestar-compiled-handler-plan"),
        pytest.param(LitestarA2AMount, id="a2a-mount"),
    ],
)
def test_litestar_extension_structs_enable_gc(struct_cls: type[msgspec.Struct]) -> None:
    """Audited Litestar extension structs run with cyclic GC enabled."""
    assert struct_cls.__struct_config__.gc is True


def test_litestar_compiled_route_collects_cyclic_metadata_references() -> None:
    """Litestar CompiledRoute participates in cyclic GC and reclaims reference cycles."""
    anchor = _LitestarCycleAnchor()
    anchor_ref = weakref.ref(anchor)
    compiled = CompiledRoute(
        handler_id=42,
        method="GET",
        path_template="/cycle",
        route=anchor,
        route_handler=None,
        kwargs_model=None,
        request_class=None,
        has_guards=False,
        has_middleware=False,
        has_before_send=False,
        after_response=None,
        handler_owns_get_response=False,
    )
    anchor.owner = compiled

    del compiled
    del anchor
    gc.collect()

    assert anchor_ref() is None


class _LitestarPydanticModel(pydantic.BaseModel):
    name: str
    qty: int = 1


@pydantic.dataclasses.dataclass
class _LitestarPydanticDataclass:
    sku: str
    qty: int

    @pydantic.field_validator("sku")
    @classmethod
    def _validate_sku(cls, value: str) -> str:
        stripped = value.strip()
        if not stripped:
            raise ValueError("sku must not be empty")
        return stripped

    @pydantic.field_serializer("sku")
    def _serialize_sku(self, value: str) -> str:
        return value.upper()


class _LitestarCustomSchemaBody:
    """Custom non-BaseModel type exposing Pydantic v2 __get_pydantic_core_schema__."""

    def __init__(self, label: str) -> None:
        self.label = label

    @classmethod
    def __get_pydantic_core_schema__(cls, _source_type: Any, _handler: Any) -> core_schema.CoreSchema:
        inner = core_schema.typed_dict_schema(
            {
                "label": core_schema.typed_dict_field(core_schema.str_schema(min_length=2)),
            }
        )
        return core_schema.no_info_after_validator_function(
            cls._from_dict,
            inner,
            serialization=core_schema.plain_serializer_function_ser_schema(lambda value: {"label": value.label}),
        )

    @classmethod
    def _from_dict(cls, value: Any) -> "_LitestarCustomSchemaBody":
        if isinstance(value, cls):
            return value
        if isinstance(value, dict):
            return cls(label=str(value["label"]))
        raise TypeError("expected mapping payload")


@pytest.mark.parametrize(
    ("body_type", "raw_body", "expected_status", "expected_payload", "uses_type_adapter"),
    [
        pytest.param(
            _LitestarPydanticModel,
            b'{"name":"ssd","qty":3}',
            201,
            {"name": "ssd", "qty": 3},
            False,
            id="basemodel-valid",
        ),
        pytest.param(
            _LitestarPydanticModel,
            b'{"name":"ssd","qty":"bad"}',
            None,
            None,
            False,
            id="basemodel-invalid-fallback",
        ),
        pytest.param(
            _LitestarPydanticDataclass,
            b'{"sku":"  nvme-2  ","qty":4}',
            201,
            {"sku": "NVME-2", "qty": 4},
            False,
            id="dataclass-valid-serializer",
        ),
        pytest.param(
            _LitestarPydanticDataclass,
            b'{"sku":"   ","qty":4}',
            None,
            None,
            False,
            id="dataclass-validator-reject-fallback",
        ),
        pytest.param(
            list[_LitestarPydanticModel],
            b'[{"name":"ram","qty":2}]',
            201,
            [{"name": "ram", "qty": 2}],
            True,
            id="list-model-valid",
        ),
        pytest.param(
            list[_LitestarPydanticModel],
            b'[{"name":"ram","qty":"bad"}]',
            None,
            None,
            True,
            id="list-model-invalid-fallback",
        ),
        pytest.param(
            _LitestarCustomSchemaBody,
            b'{"label":"omega"}',
            201,
            {"label": "omega"},
            True,
            id="custom-schema-valid",
        ),
        pytest.param(
            _LitestarCustomSchemaBody,
            b'{"label":"x"}',
            None,
            None,
            True,
            id="custom-schema-invalid-fallback",
        ),
    ],
)
async def test_litestar_direct_plan_pydantic_typeadapter_and_dataclass_dispatch(
    body_type: Any,
    raw_body: bytes,
    expected_status: int | None,
    expected_payload: Any,
    uses_type_adapter: bool,
) -> None:
    """Verify Litestar DirectRouteDispatcher handles BaseModel, Pydantic dataclasses, compounds, and custom schemas."""

    async def handle_body(data: Any) -> Any:
        if isinstance(data, _LitestarCustomSchemaBody):
            return {"label": data.label}
        if isinstance(data, list):
            return [item.model_dump() for item in data]
        return data

    handle_body.__annotations__ = {"data": cast("Any", JSONBody)[body_type], "return": Any}
    route_handler = post("/pydantic-body")(handle_body)
    app = Litestar(route_handlers=[route_handler])
    fp = DirectRouteDispatcher.from_app(app)

    plan = next(iter(fp._direct_plans.values()))
    assert isinstance(plan.body_decoder, _PydanticBodyDecoder)
    if uses_type_adapter:
        assert body_type in _pydantic_mod._TYPE_ADAPTER_CACHE
        assert plan.body_decoder.decode == get_pydantic_type_adapter(body_type).validate_json

    async def noop_receive() -> dict[str, Any]:
        return {"type": "http.request", "body": raw_body, "more_body": False}

    async def noop_send(_msg: dict[str, Any]) -> None:
        return None

    scope = AsgiScope.from_parts(method="POST", path="/pydantic-body", body=raw_body)
    res = await fp.dispatch(scope, noop_receive, noop_send)
    if expected_status is None:
        assert res is None
    else:
        assert res is not None
        status, _headers, resp_body = res
        assert status == expected_status
        assert decode_json(bytes(resp_body)) == expected_payload


_FastpathModelT = TypeVar("_FastpathModelT")


@pytest.mark.parametrize(
    ("return_type", "handler_result", "expected_payload", "expects_type_adapter"),
    [
        pytest.param(
            _LitestarCustomSchemaBody,
            _LitestarCustomSchemaBody("omega"),
            {"label": "omega"},
            True,
            id="custom-core-schema-single",
        ),
        pytest.param(
            list[_LitestarCustomSchemaBody],
            [_LitestarCustomSchemaBody("omega"), _LitestarCustomSchemaBody("alpha")],
            [{"label": "omega"}, {"label": "alpha"}],
            True,
            id="custom-core-schema-list",
        ),
        pytest.param(
            _LitestarPydanticModel,
            _LitestarPydanticModel(name="nvme", qty=2),
            {"name": "nvme", "qty": 2},
            False,
            id="basemodel-return",
        ),
    ],
)
async def test_litestar_direct_plan_custom_core_schema_return_encoder(
    return_type: Any,
    handler_result: Any,
    expected_payload: Any,
    expects_type_adapter: bool,
) -> None:
    """Verify _LitestarCompiledHandlerPlan precompiles TypeAdapter.dump_json for custom core-schema returns."""

    def get_payload() -> Any:
        return handler_result

    get_payload.__annotations__ = {"return": return_type}
    route_handler = get("/custom-return", sync_to_thread=False)(get_payload)
    app = Litestar(route_handlers=[route_handler])
    fp = DirectRouteDispatcher.from_app(app)

    plan = next(p for p in fp._direct_plans.values() if p.fn is get_payload)
    assert isinstance(plan, _LitestarCompiledHandlerPlan)
    assert plan.response_encoder is not None
    if expects_type_adapter:
        assert not hasattr(_LitestarCustomSchemaBody, "__pydantic_serializer__")
        assert plan.response_encoder == get_pydantic_type_adapter(return_type).dump_json

    async def noop_receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def noop_send(_msg: dict[str, Any]) -> None:
        return None

    scope = AsgiScope.from_parts(method="GET", path="/custom-return")
    res = await fp.dispatch(scope, noop_receive, noop_send)
    assert res is not None
    status, _headers, resp_body = res
    assert status == 200
    assert decode_json(bytes(resp_body)) == expected_payload


@pytest.mark.parametrize("controller_kind", ["typing-generic", "pep695-multi-level", "basemodel-generic"])
async def test_litestar_direct_plan_generic_controller_dispatch(controller_kind: str) -> None:
    """Verify generic Controller[ModelT] subclasses compile and execute on DirectRouteDispatcher and full Litestar app."""
    litestar_mod = pytest.importorskip("litestar")
    testing_mod = pytest.importorskip("litestar.testing")

    expected_json: dict[str, Any]
    if controller_kind == "typing-generic":

        class BaseGenericController(Controller, Generic[_FastpathModelT]):
            path = "/items"

            @post("/")
            async def create(
                self,
                data: Annotated[_FastpathModelT, litestar_mod.params.BodyKwarg()],
            ) -> _FastpathModelT:
                return data

        class ConcreteController(BaseGenericController[_LitestarCustomSchemaBody]):
            pass

        selected_cls: type[Any] = ConcreteController
        expected_body_type: Any = _LitestarCustomSchemaBody
        raw_payload = b'{"label":"omega"}'
        expected_json = {"label": "omega"}
    elif controller_kind == "pep695-multi-level":

        class PEP695BaseController[ModelT](Controller):
            path = "/items"

            @post("/")
            async def create(
                self,
                data: Annotated[ModelT, litestar_mod.params.BodyKwarg()],
            ) -> ModelT:
                return data

        class PEP695MidController[ItemT](PEP695BaseController[ItemT]):
            pass

        class PEP695ConcreteController(PEP695MidController[_LitestarCustomSchemaBody]):
            pass

        selected_cls = PEP695ConcreteController
        expected_body_type = _LitestarCustomSchemaBody
        raw_payload = b'{"label":"omega"}'
        expected_json = {"label": "omega"}
    else:

        class BaseModelController(Controller, Generic[_FastpathModelT]):
            path = "/items"

            @post("/")
            async def create(
                self,
                data: Annotated[_FastpathModelT, litestar_mod.params.BodyKwarg()],
            ) -> _FastpathModelT:
                return data

        class ConcreteModelController(BaseModelController[_LitestarPydanticModel]):
            pass

        selected_cls = ConcreteModelController
        expected_body_type = _LitestarPydanticModel
        raw_payload = b'{"name":"ssd","qty":3}'
        expected_json = {"name": "ssd", "qty": 3}

    app = Litestar(route_handlers=[selected_cls])
    fp = DirectRouteDispatcher.from_app(app)

    plan = next(p for p in fp._direct_plans.values() if p.body_param == "data")
    assert isinstance(plan, _LitestarCompiledHandlerPlan)
    assert plan.body_type is expected_body_type
    assert isinstance(plan.body_decoder, _PydanticBodyDecoder)
    assert plan.response_encoder is not None

    async def noop_receive() -> dict[str, Any]:
        return {"type": "http.request", "body": raw_payload, "more_body": False}

    async def noop_send(_msg: dict[str, Any]) -> None:
        return None

    scope = AsgiScope.from_parts(method="POST", path="/items", body=raw_payload)
    direct_res = await fp.dispatch(scope, noop_receive, noop_send)
    assert direct_res is not None
    assert direct_res[0] == 201
    assert decode_json(bytes(direct_res[2])) == expected_json

    wrapped_app = fp.wrap_asgi(app)
    async with testing_mod.AsyncTestClient(app=wrapped_app) as client:
        resp = await client.post("/items", content=raw_payload, headers={"content-type": "application/json"})
        assert resp.status_code == 201
        assert resp.json() == expected_json

    if controller_kind == "basemodel-generic":
        async with testing_mod.AsyncTestClient(app=app) as native_client:
            native_resp = await native_client.post(
                "/items",
                content=raw_payload,
                headers={"content-type": "application/json"},
            )
            assert native_resp.status_code == 201
            assert native_resp.json() == expected_json


async def test_litestar_direct_plan_binds_unbound_method_to_owner_instance() -> None:
    """Verify compile_direct_signature_plan binds unbound Controller methods to handler.owner and omits self."""
    pytest.importorskip("litestar")

    class BaseOwnerController(Controller, Generic[_FastpathModelT]):
        path = "/owner-items"

        def __init__(self, owner: Any) -> None:
            self.owner = owner
            self.prefix = "bound"

        async def create(self, data: _FastpathModelT) -> _FastpathModelT:
            label = getattr(data, "label", "")
            return cast("_FastpathModelT", _LitestarCustomSchemaBody(f"{self.prefix}:{label}"))

    class ConcreteOwnerController(BaseOwnerController[_LitestarCustomSchemaBody]):
        pass

    instance = ConcreteOwnerController(owner=SimpleNamespace())
    handler_ns = SimpleNamespace(
        fn=BaseOwnerController.create,
        owner=instance,
        status_code=201,
        media_type="application/json",
        dependencies=None,
        dto=None,
        return_dto=None,
        response_headers=None,
        response_cookies=None,
        type_encoders=None,
        type_decoders=None,
        etag=None,
        cache_control=None,
        background=None,
        response_class=None,
    )
    entry = ExtractedRoute(
        handler_id=4242,
        method="POST",
        path_template="/owner-items",
        matchit_path="/owner-items",
        route=None,
        route_handler=handler_ns,
        param_types={},
    )
    compiled = CompiledRoute(
        handler_id=4242,
        method="POST",
        path_template="/owner-items",
        route=None,
        route_handler=handler_ns,
        kwargs_model=None,
        request_class=None,
        has_guards=False,
        has_middleware=False,
        has_before_send=False,
        after_response=None,
        handler_owns_get_response=False,
    )
    plan = compile_direct_signature_plan(entry, compiled)
    assert isinstance(plan, _LitestarCompiledHandlerPlan)
    assert plan.query_params == ()
    assert plan.body_type is _LitestarCustomSchemaBody
    assert getattr(plan.fn, "__self__", None) is instance

    fp = DirectRouteDispatcher(RouterTable({4242: entry}), compiled_routes={4242: compiled})
    assert isinstance(fp._direct_plans[4242], _LitestarCompiledHandlerPlan)

    async def noop_receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b'{"label":"omega"}', "more_body": False}

    async def noop_send(_msg: dict[str, Any]) -> None:
        return None

    scope = AsgiScope.from_parts(method="POST", path="/owner-items", body=b'{"label":"omega"}')
    res = await fp.dispatch(scope, noop_receive, noop_send)
    assert res is not None
    assert res[0] == 201
    assert decode_json(bytes(res[2])) == {"label": "bound:omega"}


@pytest.mark.parametrize(
    "fallback_case",
    ["unspecialized-generic", "unbound-class-owner", "type-encoders", "return-dto", "litestar-response"],
)
def test_litestar_direct_plan_unresolved_typevar_and_custom_metadata_fallback(fallback_case: str) -> None:
    """Verify unresolved TypeVars, unbound class owners, and custom metadata safely return None from direct plan."""
    pytest.importorskip("litestar")
    pytest.importorskip("litestar.dto")
    pytest.importorskip("litestar.response")

    if fallback_case == "unspecialized-generic":

        class UnspecializedGenericController(Controller, Generic[_FastpathModelT]):
            path = "/unspecialized"

            @post("/")
            async def create(self, data: JSONBody[_FastpathModelT]) -> _FastpathModelT:
                return data

        app = Litestar(route_handlers=[UnspecializedGenericController])
        table = extract_routes(app)
        entry = table.match("POST", "/unspecialized")
        assert entry is not None
        compiled = compile_fastpath_routes(app, router_table=table)[entry.handler_id]
        assert compile_direct_signature_plan(entry, compiled) is None
        return

    if fallback_case == "unbound-class-owner":

        class ClassOwnerController(Controller, Generic[_FastpathModelT]):
            path = "/unbound-cls"

            async def create(self, data: _FastpathModelT) -> _FastpathModelT:
                return data

        class ConcreteClassOwner(ClassOwnerController[_LitestarCustomSchemaBody]):
            pass

        handler_ns = SimpleNamespace(
            fn=ClassOwnerController.create,
            owner=ConcreteClassOwner,
            dependencies=None,
            dto=None,
            return_dto=None,
            response_headers=None,
            response_cookies=None,
            type_encoders=None,
            type_decoders=None,
            etag=None,
            cache_control=None,
            background=None,
            response_class=None,
        )
        entry = ExtractedRoute(
            handler_id=777,
            method="POST",
            path_template="/unbound-cls",
            matchit_path="/unbound-cls",
            route=None,
            route_handler=handler_ns,
            param_types={},
        )
        compiled = CompiledRoute(
            handler_id=777,
            method="POST",
            path_template="/unbound-cls",
            route=None,
            route_handler=handler_ns,
            kwargs_model=None,
            request_class=None,
            has_guards=False,
            has_middleware=False,
            has_before_send=False,
            after_response=None,
            handler_owns_get_response=False,
        )
        assert compile_direct_signature_plan(entry, compiled) is None
        return

    if fallback_case == "type-encoders":

        @get(
            "/custom-enc",
            type_encoders={_LitestarCustomSchemaBody: lambda val: {"label": val.label}},
            sync_to_thread=False,
        )
        def custom_enc_route() -> _LitestarCustomSchemaBody:
            return _LitestarCustomSchemaBody("omega")

        app = Litestar(route_handlers=[custom_enc_route])
        table = extract_routes(app)
        entry = table.match("GET", "/custom-enc")
        assert entry is not None
        compiled = compile_fastpath_routes(app, router_table=table)[entry.handler_id]
        assert compile_direct_signature_plan(entry, compiled) is None
        return

    if fallback_case == "return-dto":

        class PayloadDTO(MsgspecDTO[CreateOrderPayload]):
            pass

        @get("/dto-ret", return_dto=PayloadDTO, sync_to_thread=False)
        def dto_ret_route() -> CreateOrderPayload:
            return CreateOrderPayload(sku="sku-1", quantity=1)

        app = Litestar(route_handlers=[dto_ret_route])
        table = extract_routes(app)
        entry = table.match("GET", "/dto-ret")
        assert entry is not None
        compiled = compile_fastpath_routes(app, router_table=table)[entry.handler_id]
        assert compile_direct_signature_plan(entry, compiled) is None
        return

    @get("/ls-response", sync_to_thread=False)
    def ls_response_route() -> Response[_LitestarCustomSchemaBody]:
        return Response(_LitestarCustomSchemaBody("omega"))

    app = Litestar(route_handlers=[ls_response_route])
    table = extract_routes(app)
    entry = table.match("GET", "/ls-response")
    assert entry is not None
    compiled = compile_fastpath_routes(app, router_table=table)[entry.handler_id]
    assert compile_direct_signature_plan(entry, compiled) is None


def test_litestar_direct_plan_honors_custom_asyncio_executor() -> None:
    """Litestar direct fastpath honors litestar.concurrency.set_asyncio_executor for sync_to_thread handlers."""
    litestar_concurrency = pytest.importorskip("litestar.concurrency")
    get_asyncio_executor = litestar_concurrency.get_asyncio_executor
    set_asyncio_executor = litestar_concurrency.set_asyncio_executor

    thread_names: list[str] = []

    @get("/custom-exec", sync_to_thread=True)
    def custom_exec_route() -> dict[str, str]:
        thread_names.append(threading.current_thread().name)
        return {"thread": threading.current_thread().name}

    app = Litestar(route_handlers=[custom_exec_route])
    fp = DirectRouteDispatcher.from_app(app)

    async def noop_receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def noop_send(_msg: dict[str, Any]) -> None:
        return None

    previous_executor = get_asyncio_executor()
    custom_executor = concurrent.futures.ThreadPoolExecutor(max_workers=1, thread_name_prefix="litestar-custom-exec")
    set_asyncio_executor(custom_executor)
    try:

        async def _exercise() -> None:
            res = await fp.dispatch(AsgiScope.from_parts(method="GET", path="/custom-exec"), noop_receive, noop_send)
            assert res is not None
            assert res[0] == 200
            assert decode_json(bytes(res[2]))["thread"].startswith("litestar-custom-exec")

        run_async(_exercise())
        assert thread_names and thread_names[0].startswith("litestar-custom-exec")
    finally:
        set_asyncio_executor(previous_executor)
        custom_executor.shutdown(wait=True)


async def test_litestar_asgi_extension_contract() -> None:
    """Verify Litestar satisfies the shared ASGI lifespan, DI session, error, and JSON contract."""
    lifespan_events: list[str] = []
    closed_sessions = 0

    def _on_startup() -> None:
        lifespan_events.append("startup")

    def _on_shutdown() -> None:
        lifespan_events.append("shutdown")

    async def _provide_session() -> Any:
        nonlocal closed_sessions
        try:
            yield "litestar-session"
        finally:
            closed_sessions += 1

    @get("/json", sync_to_thread=False)
    def _json_route() -> dict[str, str]:
        return {"framework": "litestar", "status": "ok"}

    @get("/error", sync_to_thread=False)
    def _error_route() -> dict[str, str]:
        raise NotAuthorizedException(detail="denied")

    @get("/session")
    async def _session_route(session: NamedDependency[str]) -> dict[str, str]:
        return {"session": session}

    app = Litestar(
        route_handlers=[_json_route, _error_route, _session_route],
        dependencies={"session": _make_provider(_provide_session, key="session")},
        on_startup=[_on_startup],
        on_shutdown=[_on_shutdown],
    )
    wrapped = DirectRouteDispatcher.from_app(app).wrap_asgi(app)
    await assert_asgi_extension_contract(
        AsgiExtensionContractSpec(
            framework="litestar",
            app=wrapped,
            json_path="/json",
            expected_json={"framework": "litestar", "status": "ok"},
            error_path="/error",
            expected_error_status=401,
            lifespan_events=lifespan_events,
            session_path="/session",
            session_close_counter=lambda: closed_sessions,
        )
    )


async def test_litestar_sync_to_thread_caches_concurrency_import(monkeypatch: pytest.MonkeyPatch) -> None:
    """Sync Litestar direct plans with sync_to_thread=True resolve litestar.concurrency at most once."""
    calls = 0
    real_import_optional = cast("Any", fastpath_mod).import_optional

    def _counting_import(name: str) -> Any:
        nonlocal calls
        if name == "litestar.concurrency":
            calls += 1
        return real_import_optional(name)

    monkeypatch.setattr(fastpath_mod, "_CACHED_GET_ASYNCIO_EXECUTOR", fastpath_mod._UNRESOLVED)
    monkeypatch.setattr(fastpath_mod, "import_optional", _counting_import)

    def sync_cached() -> dict[str, int]:
        return {"ok": 1}

    plan = CompiledHandlerPlan(
        fn=sync_cached,
        is_async=False,
        status_code=200,
        media_type="application/json",
        path_param_names=(),
        query_params=(),
        body_param=None,
        body_type=Any,
        json_headers=((b"content-type", b"application/json"),),
        text_headers=((b"content-type", b"text/plain; charset=utf-8"),),
        raw_bytes_headers=((b"content-type", b"application/octet-stream"),),
        max_body_size=None,
        body_decoder=None,
        sync_to_thread=True,
    )

    async def noop_receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    for _ in range(3):
        res = await fastpath_mod.execute_direct_signature_plan(
            plan,
            scope=AsgiScope.from_parts(method="GET", path="/sync-cached"),
            method="GET",
            path_params={},
            receive=noop_receive,
            body=b"",
        )
        assert res is not None
        assert res[0] == 200
        assert decode_json(bytes(res[2])) == {"ok": 1}

    assert calls == 1


class _PlainStructOut(msgspec.Struct):
    value: int


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        ("/dict", {"k": "v"}),
        ("/list", [1, 2, 3]),
        ("/struct", {"value": 42}),
    ],
)
async def test_litestar_direct_plan_plain_json_bypasses_special_result_scan(
    monkeypatch: pytest.MonkeyPatch,
    path: str,
    expected: Any,
) -> None:
    """Plain JSON types and msgspec.Struct bypass special-result scanning and preserve HEAD Content-Length."""
    special_calls = 0
    real_special = cast("Any", fastpath_mod).serialize_fastpath_special_result

    def _spy_special(out: Any, *, default_status: int = 200) -> Any:
        nonlocal special_calls
        special_calls += 1
        return real_special(out, default_status=default_status)

    monkeypatch.setattr(fastpath_mod, "serialize_fastpath_special_result", _spy_special)

    @litestar_route("/dict", http_method=["GET", "HEAD"], sync_to_thread=False)
    def dict_route() -> dict[str, str]:
        return {"k": "v"}

    @get("/list", sync_to_thread=False)
    def list_route() -> list[int]:
        return [1, 2, 3]

    @get("/struct", sync_to_thread=False)
    def struct_route() -> _PlainStructOut:
        return _PlainStructOut(value=42)

    @get("/dynamic-resp", sync_to_thread=False)
    def dynamic_resp_route() -> Any:
        return Response(content={"custom": True}, status_code=202)

    app = Litestar(route_handlers=[dict_route, list_route, struct_route, dynamic_resp_route])
    fp = DirectRouteDispatcher.from_app(app)

    async def noop_receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def noop_send(_msg: dict[str, Any]) -> None:
        return None

    res = await fp.dispatch(AsgiScope.from_parts(method="GET", path=path), noop_receive, noop_send)
    assert res is not None
    assert res[0] == 200
    assert decode_json(bytes(res[2])) == expected

    head_res = await fp.dispatch(AsgiScope.from_parts(method="HEAD", path="/dict"), noop_receive, noop_send)
    assert head_res is not None
    assert head_res[0] == 200
    assert bytes(head_res[2]) == b""
    assert dict(head_res[1])[b"content-length"] == str(len(b'{"k":"v"}')).encode("latin-1")
    assert special_calls == 0

    dyn_res = await fp.dispatch(AsgiScope.from_parts(method="GET", path="/dynamic-resp"), noop_receive, noop_send)
    assert dyn_res is not None
    assert dyn_res[0] == 202
    assert decode_json(bytes(dyn_res[2])) == {"custom": True}
    assert special_calls == 1


async def test_litestar_direct_plan_routes_struct_with_to_fastpath_tuple_to_special_serializer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """msgspec.Struct defining to_fastpath_tuple() goes through serialize_fastpath_special_result."""

    class _SpecialStruct(msgspec.Struct, frozen=True):
        payload: bytes

        def to_fastpath_tuple(self) -> tuple[int, list[tuple[bytes, bytes]], bytes]:
            return (201, [(b"content-type", b"application/x-custom")], self.payload)

    assert fastpath_mod._resolve_plain_struct_return_type(_SpecialStruct) is None
    assert fastpath_mod._resolve_plain_struct_return_type(_PlainStructOut) is _PlainStructOut

    special_calls = 0
    real_special = cast("Any", fastpath_mod).serialize_fastpath_special_result

    def _spy_special(out: Any, *, default_status: int = 200) -> Any:
        nonlocal special_calls
        special_calls += 1
        return real_special(out, default_status=default_status)

    monkeypatch.setattr(fastpath_mod, "serialize_fastpath_special_result", _spy_special)

    def _handler() -> _SpecialStruct:
        return _SpecialStruct(payload=b"raw-frame")

    plan = _LitestarCompiledHandlerPlan(
        fn=_handler,
        is_async=False,
        status_code=200,
        media_type="application/json",
        path_param_names=(),
        query_params=(),
        body_param=None,
        body_type=Any,
        json_headers=((b"content-type", b"application/json"),),
        text_headers=((b"content-type", b"text/plain; charset=utf-8"),),
        raw_bytes_headers=((b"content-type", b"application/octet-stream"),),
        max_body_size=None,
        body_decoder=None,
        sync_to_thread=False,
        plain_struct_return_type=_PlainStructOut,
    )

    async def noop_receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    res = await fastpath_mod.execute_direct_signature_plan(
        plan,
        scope=AsgiScope.from_parts(method="GET", path="/special"),
        method="GET",
        path_params={},
        receive=noop_receive,
        body=b"",
    )
    assert res == (201, [(b"content-type", b"application/x-custom")], b"raw-frame")
    assert special_calls == 1


async def test_dispatch_handler_direct_skips_exit_stack_and_upload_cleanup_when_unused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """dispatch_handler_direct skips AsyncExitStack and close_scope_upload_files when unused, and still closes uploads."""

    @get("/plain-direct", sync_to_thread=False)
    def plain_direct() -> dict[str, str]:
        return {"direct": "ok"}

    app = Litestar(route_handlers=[plain_direct])
    table = extract_routes(app)
    entry = table.match("GET", "/plain-direct")
    assert entry is not None
    compiled = compile_fastpath_routes(app, router_table=table)[entry.handler_id]
    assert compiled.has_injection_setup is compiled.is_litestar_v3

    cleanup_calls = 0
    real_cleanup = cast("Any", fastpath_mod).close_scope_upload_files

    async def _spy_cleanup(scope: Any) -> None:
        nonlocal cleanup_calls
        cleanup_calls += 1
        await real_cleanup(scope)

    monkeypatch.setattr(fastpath_mod, "close_scope_upload_files", _spy_cleanup)

    async def noop_receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def noop_send(_msg: dict[str, Any]) -> None:
        return None

    scope: dict[str, Any] = {
        "type": "http",
        "method": "GET",
        "path": "/plain-direct",
        "raw_path": b"/plain-direct",
        "query_string": b"",
        "headers": [],
        "state": {},
        "app": app,
        "litestar_app": app,
        "path_params": {},
        "route_handler": compiled.route_handler,
        "path_template": compiled.path_template,
    }
    async with app.lifespan():
        res = await dispatch_handler_direct(compiled, scope=scope, body=b"", receive=noop_receive, send=noop_send)
        assert res is not None
        assert res[0] == 200
        assert decode_json(res[2]) == {"direct": "ok"}
        assert not hasattr(fastpath_mod, "contextlib")
        assert cleanup_calls == 0

        closed_uploads = 0

        class _FakeUpload:
            async def close(self) -> None:
                nonlocal closed_uploads
                closed_uploads += 1

        conn_state = scope["state"]["_ls_connection_state"]
        conn_state.form = {"file": _FakeUpload()}
        res_with_upload = await dispatch_handler_direct(
            compiled, scope=scope, body=b"", receive=noop_receive, send=noop_send
        )
    assert res_with_upload is not None
    assert res_with_upload[0] == 200
    assert cleanup_calls == 1
    assert closed_uploads == 1


@pytest.mark.parametrize(
    ("needs_request_context", "dep_context", "dep_registry", "expected_events", "expects_error"),
    [
        pytest.param(False, "ctx-app", object(), [], False, id="skip-when-not-needed"),
        pytest.param(True, None, None, ["enter:None", "exit"], False, id="enter-with-none-context-no-registry"),
        pytest.param(True, "ctx-v3", object(), ["enter:ctx-v3", "exit"], False, id="enter-with-app-context"),
        pytest.param(True, None, object(), [], True, id="raise-when-lifespan-not-running"),
    ],
)
async def test_fastpath_v3_request_di_context_lifecycle(
    needs_request_context: bool,
    dep_context: Any,
    dep_registry: Any,
    expected_events: list[str],
    expects_error: bool,
) -> None:
    """dispatch_handler_direct honors needs_request_context and dependency_registry lifespan rules."""
    resp_mod = pytest.importorskip("litestar.response.base")
    di_events: list[str] = []

    setup = SimpleNamespace(
        needs_request_context=needs_request_context,
        fn_has_dependencies_to_resolve=False,
        guards_take_dependencies=False,
        connection_seed_keys=(),
    )

    class _ReqStub:
        def __init__(self, scope: Any, receive: Any, send: Any) -> None:
            _ = (scope, receive, send)

    class _V3RouteHandler:
        _injection_setup = setup

        @contextlib.asynccontextmanager
        async def _create_di_request_context(self, app_context: Any, scope: Any) -> Any:
            _ = scope
            di_events.append(f"enter:{app_context}")
            try:
                yield
            finally:
                di_events.append("exit")

        async def _call_handler_function(self, request: Any, seeds: Any, handler_context: Any) -> Any:
            _ = (request, seeds, handler_context)
            return resp_mod.ASGIResponse(status_code=200, body=b"ok", media_type="text/plain")

    handler = _V3RouteHandler()
    entry = ExtractedRoute(
        handler_id=101,
        method="GET",
        path_template="/v3-di",
        matchit_path="/v3-di",
        route=None,
        route_handler=handler,
        injection_setup=setup,
        param_types={},
    )
    app_stub = SimpleNamespace(
        request_class=_ReqStub,
        dependency_context=dep_context,
        dependency_registry=dep_registry,
    )
    compiled = compile_fastpath_routes(app_stub, router_table=RouterTable({101: entry}))[101]
    assert compiled.has_injection_setup is needs_request_context
    assert compiled.is_litestar_v3 is True
    assert compiled.call_handler_takes_v3_args is True
    assert compiled.injection_setup is setup

    async def noop_receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def noop_send(_msg: dict[str, Any]) -> None:
        return None

    scope: dict[str, Any] = {
        "type": "http",
        "method": "GET",
        "path": "/v3-di",
        "headers": [],
        "state": {},
        "app": app_stub,
        "litestar_app": app_stub,
    }
    if expects_error:
        with pytest.raises(RuntimeError, match="the lifespan of the app is not running"):
            await dispatch_handler_direct(compiled, scope=scope, body=b"", receive=noop_receive, send=noop_send)
    else:
        res = await dispatch_handler_direct(compiled, scope=scope, body=b"", receive=noop_receive, send=noop_send)
        assert res is not None
        assert res[0] == 200
        assert res[2] == b"ok"
    assert di_events == expected_events


@pytest.mark.parametrize(
    (
        "fn_has_deps",
        "guards_take_deps",
        "has_guards",
        "handler_guards",
        "should_raise",
        "expected_ctx_entered",
        "expected_auth_calls",
    ),
    [
        pytest.param(False, False, False, (), False, False, 0, id="no-handler-ctx-no-guards"),
        pytest.param(True, False, True, (object(),), False, True, 0, id="handler-ctx-no-double-authorize"),
        pytest.param(False, True, True, (), False, True, 1, id="guards-take-deps-empty-handler-guards"),
        pytest.param(True, False, False, (), True, True, 0, id="resets-context-on-exception"),
    ],
)
async def test_fastpath_v3_handler_invocation_seeds_context_guards_and_reset(
    monkeypatch: pytest.MonkeyPatch,
    fn_has_deps: bool,
    guards_take_deps: bool,
    has_guards: bool,
    handler_guards: tuple[Any, ...],
    should_raise: bool,
    expected_ctx_entered: bool,
    expected_auth_calls: int,
) -> None:
    """v3 _call_handler_function receives seeds and handler_context, avoids double authorize, and resets Empty."""
    resp_mod = pytest.importorskip("litestar.response.base")
    types_mod = pytest.importorskip("litestar.types")
    litestar_empty = types_mod.Empty
    events: list[str] = []
    captured: dict[str, Any] = {}

    class _V3ScopeState:
        __slots__ = ("body", "handler_dependency_context")

        def __init__(self) -> None:
            self.body: Any = litestar_empty
            self.handler_dependency_context: Any = litestar_empty

        @classmethod
        def from_scope(cls, target_scope: dict[str, Any]) -> "_V3ScopeState":
            state = target_scope.setdefault("state", {})
            existing = state.get("_ls_connection_state")
            if existing is None:
                existing = cls()
                state["_ls_connection_state"] = existing
            return cast("_V3ScopeState", existing)

    monkeypatch.setattr(fastpath_mod, "_CACHED_SCOPE_STATE", _V3ScopeState)

    setup = SimpleNamespace(
        needs_request_context=False,
        fn_has_dependencies_to_resolve=fn_has_deps,
        guards_take_dependencies=guards_take_deps,
        connection_seed_keys=("conn_key",),
    )

    class _ReqStub:
        def __init__(self, scope: Any, receive: Any, send: Any) -> None:
            _ = (receive, send)
            self.scope = scope

    class _V3Handler:
        _injection_setup = setup
        guards = handler_guards

        async def authorize_connection(self, connection: Any) -> None:
            _ = connection
            events.append("authorize")

        async def _validate_guard_request_parameters(self, request: Any) -> dict[Any, Any]:
            _ = request
            return {"guard_param": 7}

        @contextlib.asynccontextmanager
        async def _create_di_handler_context(self, request: Any, seeds: dict[Any, Any]) -> Any:
            _ = (request, seeds)
            events.append("handler_ctx_enter")
            _V3ScopeState.from_scope(request.scope).handler_dependency_context = "active-handler-ctx"
            try:
                yield "ctx-token"
            finally:
                events.append("handler_ctx_exit")

        async def _call_handler_function(
            self,
            request: Any,
            seeds: dict[Any, Any],
            handler_context: Any,
        ) -> Any:
            captured["request"] = request
            captured["seeds"] = dict(seeds)
            captured["handler_context"] = handler_context
            if should_raise:
                raise ValueError("boom")
            return resp_mod.ASGIResponse(status_code=200, body=b"v3-invoked", media_type="text/plain")

    handler = _V3Handler()
    compiled = CompiledRoute(
        handler_id=202,
        method="GET",
        path_template="/v3-invoke",
        route=None,
        route_handler=handler,
        kwargs_model=None,
        request_class=_ReqStub,
        has_guards=has_guards,
        has_middleware=False,
        has_before_send=False,
        after_response=None,
        handler_owns_get_response=False,
        handler_owns_call_handler=True,
        has_injection_setup=False,
        injection_setup=setup,
        is_litestar_v3=True,
        call_handler_takes_v3_args=True,
    )

    async def noop_receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def noop_send(_msg: dict[str, Any]) -> None:
        return None

    scope: dict[str, Any] = {
        "type": "http",
        "method": "GET",
        "path": "/v3-invoke",
        "headers": [],
        "state": {},
    }
    conn_state = preseed_scope_body(scope, b"")
    conn_state.handler_dependency_context = "stale-ctx"

    if should_raise:
        with pytest.raises(ValueError, match="boom"):
            await dispatch_handler_direct(compiled, scope=scope, body=b"", receive=noop_receive, send=noop_send)
    else:
        res = await dispatch_handler_direct(compiled, scope=scope, body=b"", receive=noop_receive, send=noop_send)
        assert res is not None
        assert res[2] == b"v3-invoked"

    req = captured["request"]
    assert captured["seeds"] == {"guard_param": 7, "conn_key": req}
    assert captured["handler_context"] == ("ctx-token" if expected_ctx_entered else None)
    assert events.count("authorize") == expected_auth_calls
    if expected_ctx_entered:
        assert "handler_ctx_enter" in events
        assert "handler_ctx_exit" in events
        if expected_auth_calls:
            assert events.index("handler_ctx_enter") < events.index("authorize")
    else:
        assert "handler_ctx_enter" not in events
    assert conn_state.handler_dependency_context is litestar_empty


async def test_fastpath_v2_call_handler_function_contract() -> None:
    """v2 _call_handler_function(request=request) compiles as non-v3 and authorizes once."""
    resp_mod = pytest.importorskip("litestar.response.base")
    events: list[str] = []

    class _ReqStub:
        def __init__(self, scope: Any, receive: Any, send: Any) -> None:
            _ = (scope, receive, send)

    class _V2Handler:
        guards = (object(),)

        async def authorize_connection(self, connection: Any) -> None:
            _ = connection
            events.append("authorize")

        async def _call_handler_function(self, *, request: Any) -> Any:
            _ = request
            events.append("call_v2")
            return resp_mod.ASGIResponse(status_code=200, body=b"v2-ok", media_type="text/plain")

    handler = _V2Handler()
    entry = ExtractedRoute(
        handler_id=303,
        method="GET",
        path_template="/v2-call",
        matchit_path="/v2-call",
        route=None,
        route_handler=handler,
        param_types={},
    )
    app_stub = SimpleNamespace(request_class=_ReqStub)
    compiled = compile_fastpath_routes(app_stub, router_table=RouterTable({303: entry}))[303]
    assert compiled.is_litestar_v3 is False
    assert compiled.call_handler_takes_v3_args is False
    assert compiled.has_injection_setup is False

    async def noop_receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def noop_send(_msg: dict[str, Any]) -> None:
        return None

    scope: dict[str, Any] = {
        "type": "http",
        "method": "GET",
        "path": "/v2-call",
        "headers": [],
        "state": {},
    }
    res = await dispatch_handler_direct(compiled, scope=scope, body=b"", receive=noop_receive, send=noop_send)
    assert res is not None
    assert res[2] == b"v2-ok"
    assert events == ["authorize", "call_v2"]


@pytest.mark.parametrize(
    ("is_v3", "path_template", "param_types", "param_name", "marker_kind", "expect_plan", "expected_body_param"),
    [
        pytest.param(
            True, "/items/{item_id:int}", {"item_id": "int"}, "item_id", "plain_int", False, None, id="v3-unmarked-path"
        ),
        pytest.param(
            True,
            "/items/{item_id:int}",
            {"item_id": "int"},
            "item_id",
            "from_query",
            False,
            None,
            id="v3-query-marked-path",
        ),
        pytest.param(
            True, "/items/{item_id:int}", {"item_id": "int"}, "item_id", "from_path", True, None, id="v3-from-path"
        ),
        pytest.param(
            False, "/items/{item_id:int}", {"item_id": "int"}, "item_id", "plain_int", True, None, id="v2-unmarked-path"
        ),
        pytest.param(
            True, "/submit", {}, "payload", "body_kwarg_default", True, "payload", id="v3-body-kwarg-default-payload"
        ),
        pytest.param(
            True, "/submit", {}, "payload", "body_kwarg_json_str", True, "payload", id="v3-body-kwarg-json-str-payload"
        ),
        pytest.param(True, "/submit", {}, "payload", "json_body", True, "payload", id="v3-json-body-payload"),
        pytest.param(True, "/submit", {}, "payload", "request_body", True, "payload", id="v3-request-body-payload"),
        pytest.param(True, "/submit", {}, "payload", "msgpack_body", False, None, id="v3-msgpack-payload"),
        pytest.param(True, "/submit", {}, "data", "msgpack_body", False, None, id="v3-msgpack-data"),
        pytest.param(True, "/submit", {}, "payload", "multipart_body", False, None, id="v3-multipart-payload"),
        pytest.param(True, "/submit", {}, "payload", "urlencoded_body", False, None, id="v3-urlencoded-payload"),
        pytest.param(True, "/submit", {}, "payload", "raw_body", False, None, id="v3-raw-body-payload"),
        pytest.param(True, "/submit", {}, "data", "raw_body", False, None, id="v3-raw-body-data"),
        pytest.param(True, "/submit", {}, "payload", "skip_json_body", False, None, id="v3-skip-validation-json-body"),
        pytest.param(
            True,
            "/items/{item_id:int}",
            {"item_id": "int"},
            "item_id",
            "skip_from_path",
            False,
            None,
            id="v3-skip-validation-from-path",
        ),
        pytest.param(True, "/search", {}, "limit", "skip_from_query", False, None, id="v3-skip-validation-from-query"),
        pytest.param(True, "/search", {}, "data", "plain_int", False, None, id="v3-unmarked-data-requires-marker"),
        pytest.param(False, "/submit", {}, "data", "plain_int", True, "data", id="v2-unmarked-data-is-body"),
        pytest.param(
            True, "/submit", {}, "payload", "body_kwarg_constrained", False, None, id="v3-body-kwarg-constrained"
        ),
    ],
)
def test_litestar_direct_plan_v3_and_v2_parameter_markers(
    is_v3: bool,
    path_template: str,
    param_types: dict[str, str],
    param_name: str,
    marker_kind: str,
    expect_plan: bool,
    expected_body_param: str | None,
) -> None:
    """compile_direct_signature_plan enforces v3 explicit path markers, JSON body aliases, RawBody, and SkipValidation."""
    params_mod = pytest.importorskip("litestar.params")
    marker_map: dict[str, Any] = {
        "plain_int": int,
        "from_path": params_mod.FromPath[int],
        "from_query": params_mod.FromQuery[int],
        "body_kwarg_default": Annotated[CreateOrderPayload, params_mod.BodyKwarg()],
        "body_kwarg_json_str": Annotated[CreateOrderPayload, params_mod.BodyKwarg(media_type="application/json")],
        "body_kwarg_constrained": Annotated[CreateOrderPayload, params_mod.BodyKwarg(description="custom")],
        "json_body": params_mod.JSONBody[CreateOrderPayload],
        "request_body": params_mod.RequestBody[CreateOrderPayload],
        "msgpack_body": params_mod.MsgPackBody[CreateOrderPayload],
        "multipart_body": params_mod.MultipartBody[CreateOrderPayload],
        "urlencoded_body": params_mod.URLEncodedBody[CreateOrderPayload],
        "raw_body": params_mod.RawBody,
        "skip_json_body": params_mod.SkipValidation[params_mod.JSONBody[CreateOrderPayload]],
        "skip_from_path": params_mod.SkipValidation[params_mod.FromPath[int]],
        "skip_from_query": params_mod.SkipValidation[params_mod.FromQuery[int]],
    }
    ann = marker_map[marker_kind]

    async def dynamic_handler(**kwargs: Any) -> dict[str, Any]:
        return {"ok": bool(kwargs)}

    cast("Any", dynamic_handler).__signature__ = inspect.Signature(
        parameters=[inspect.Parameter(param_name, inspect.Parameter.POSITIONAL_OR_KEYWORD, annotation=ann)],
        return_annotation=dict[str, Any],
    )
    dynamic_handler.__annotations__ = {param_name: ann, "return": dict[str, Any]}

    handler_ns = SimpleNamespace(
        fn=dynamic_handler,
        status_code=200,
        media_type="application/json",
        dependencies=None,
        dto=None,
        return_dto=None,
        response_headers=None,
        response_cookies=None,
        type_encoders=None,
        type_decoders=None,
        etag=None,
        cache_control=None,
        background=None,
        response_class=None,
    )
    entry = ExtractedRoute(
        handler_id=505,
        method="POST" if expected_body_param else "GET",
        path_template=path_template,
        matchit_path=path_template,
        route=None,
        route_handler=handler_ns,
        param_types=param_types,
    )
    compiled = CompiledRoute(
        handler_id=505,
        method=entry.method,
        path_template=path_template,
        route=None,
        route_handler=handler_ns,
        kwargs_model=None,
        request_class=None,
        has_guards=False,
        has_middleware=False,
        has_before_send=False,
        after_response=None,
        handler_owns_get_response=False,
        is_litestar_v3=is_v3,
    )
    plan = compile_direct_signature_plan(entry, compiled)
    if expect_plan:
        assert plan is not None
        assert plan.body_param == expected_body_param
        if param_name in param_types:
            assert plan.path_param_names == (param_name,)
    else:
        assert plan is None


@pytest.mark.parametrize(
    ("ret_annotation", "expect_plan"),
    [
        pytest.param("Response[dict[str, bool]]", False, id="parameterized-response"),
        pytest.param("dict[str, bool] | Response[dict[str, bool]]", False, id="union-response"),
        pytest.param("Annotated[Response[dict[str, bool]], 'meta']", False, id="annotated-response"),
        pytest.param("Any", True, id="any-runtime-fallback"),
    ],
)
async def test_fastpath_response_cookie_executes_once_via_wrap_asgi(
    ret_annotation: str,
    expect_plan: bool,
) -> None:
    """POST handlers returning Response with cookies execute once and emit set-cookie across wrap_asgi."""
    pytest.importorskip("litestar")
    from litestar.datastructures import Cookie

    call_count = 0

    @post("/cookie-resp")
    async def cookie_resp() -> Any:
        nonlocal call_count
        call_count += 1
        return Response({"ok": True}, cookies=[Cookie(key="sid", value="1")])

    ann_map: dict[str, Any] = {
        "Response[dict[str, bool]]": Response[dict[str, bool]],
        "dict[str, bool] | Response[dict[str, bool]]": dict[str, bool] | Response[dict[str, bool]],
        "Annotated[Response[dict[str, bool]], 'meta']": Annotated[Response[dict[str, bool]], "meta"],
        "Any": Any,
    }
    raw_fn = cast("Any", cookie_resp).fn
    raw_fn.__annotations__["return"] = ann_map[ret_annotation]

    app = Litestar(route_handlers=[cookie_resp])
    fp = DirectRouteDispatcher.from_app(app)
    entry = next(iter(fp.router_table.routes.values())) if fp.router_table is not None else None
    assert entry is not None
    assert (entry.handler_id in fp._direct_plans) is expect_plan

    wrapped = fp.wrap_asgi(app)
    proto = AsgiProtocol(b"")
    scope = AsgiScope.from_parts(method="POST", path="/cookie-resp", body=b"")
    async with app.lifespan():
        await wrapped(scope, proto.receive, proto.send)
    resp = proto.take_response()
    assert call_count == 1
    assert resp.status == 201
    assert any(k.lower() == b"set-cookie" and b"sid=1" in v for k, v in resp.headers)


@pytest.mark.parametrize(
    ("returns_response", "expected_has_header"),
    [
        pytest.param(True, True, id="response-preserves-headers"),
        pytest.param(False, False, id="non-response-empty-204"),
    ],
)
async def test_fastpath_204_preserves_litestar_response_headers(
    returns_response: bool,
    expected_has_header: bool,
) -> None:
    """204 routes preserve custom headers on Litestar Response instances while keeping empty bodies for plain values."""
    litestar_mod = pytest.importorskip("litestar")

    def _delete_item(item_id: FromPath[int]) -> Any:
        if returns_response:
            return Response(None, status_code=204, headers={"x-id": str(item_id)})
        return {"ignored": item_id}

    _delete_item.__annotations__["return"] = None
    delete_item = litestar_mod.delete("/items/{item_id:int}", status_code=204, sync_to_thread=False)(_delete_item)

    app = Litestar(route_handlers=[delete_item])
    fp = DirectRouteDispatcher.from_app(app)

    async def noop_receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def noop_send(_msg: dict[str, Any]) -> None:
        return None

    res = await fp.dispatch(AsgiScope.from_parts(method="DELETE", path="/items/7"), noop_receive, noop_send)
    assert res is not None
    status, headers, body = res
    assert status == 204
    assert body == b""
    has_header = (b"x-id", b"7") in [(k.lower(), v) for k, v in headers]
    assert has_header is expected_has_header


@pytest.mark.parametrize(
    ("attrs", "expected"),
    [
        pytest.param({"data_dto": object()}, True, id="v3-data-dto-only"),
        pytest.param({"return_dto": object()}, True, id="v3-return-dto-only"),
        pytest.param({"dependencies": {"dep": object()}}, True, id="v3-dependencies"),
        pytest.param({"data_dto": None, "return_dto": None, "dependencies": None}, False, id="v3-none"),
    ],
)
def test_handler_has_dependencies_or_dto_detects_v3_attrs(attrs: dict[str, Any], expected: bool) -> None:
    """v3 handlers without ownership_layers or dto still trigger DTO/dependency checks."""
    handler = SimpleNamespace(**attrs)
    assert handler_has_dependencies_or_dto(handler) is expected


def test_fastpath_disqualifies_handler_with_plugin_configs() -> None:
    """Handlers declaring non-empty plugin_configs are disqualified from direct signature plans."""

    def plain_handler() -> dict[str, bool]:
        return {"ok": True}

    handler_ns = SimpleNamespace(
        fn=plain_handler,
        plugin_configs=(object(),),
        status_code=200,
        media_type="application/json",
        dependencies=None,
        dto=None,
        return_dto=None,
        response_headers=None,
        response_cookies=None,
        type_encoders=None,
        type_decoders=None,
        etag=None,
        cache_control=None,
        background=None,
        response_class=None,
    )
    entry = ExtractedRoute(
        handler_id=808,
        method="GET",
        path_template="/plugin-cfg",
        matchit_path="/plugin-cfg",
        route=None,
        route_handler=handler_ns,
        param_types={},
    )
    compiled = CompiledRoute(
        handler_id=808,
        method="GET",
        path_template="/plugin-cfg",
        route=None,
        route_handler=handler_ns,
        kwargs_model=None,
        request_class=None,
        has_guards=False,
        has_middleware=False,
        has_before_send=False,
        after_response=None,
        handler_owns_get_response=False,
        is_litestar_v3=True,
    )
    assert compile_direct_signature_plan(entry, compiled) is None


async def test_fastpath_degrades_safely_when_scope_state_unavailable(monkeypatch: pytest.MonkeyPatch) -> None:
    """preseed_scope_body and dispatch_handler_direct return None when ScopeState is unavailable."""
    monkeypatch.setattr(fastpath_mod, "_CACHED_SCOPE_STATE", None)
    monkeypatch.setattr(fastpath_mod, "get_scope_state_cls", lambda: None)

    scope: dict[str, Any] = {"type": "http", "method": "GET", "path": "/missing-scope-state", "headers": []}
    assert preseed_scope_body(scope, b"payload") is None

    compiled = CompiledRoute(
        handler_id=909,
        method="GET",
        path_template="/missing-scope-state",
        route=None,
        route_handler=SimpleNamespace(),
        kwargs_model=None,
        request_class=SimpleNamespace,
        has_guards=False,
        has_middleware=False,
        has_before_send=False,
        after_response=None,
        handler_owns_get_response=False,
    )

    async def noop_receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def noop_send(_msg: dict[str, Any]) -> None:
        return None

    assert await dispatch_handler_direct(compiled, scope=scope, body=b"", receive=noop_receive, send=noop_send) is None
