"""Unit tests for shared ASGI and WSGI web extension primitives."""

import asyncio
import contextlib
import contextvars
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from vertebra._vertebra import Response
from vertebra.extensions.web import threadpool as threadpool_mod
from vertebra.extensions.web import wsgi_fastpath as wsgi_fastpath_mod
from vertebra.extensions.web.asgi_mcp import mount_asgi_mcp_routes
from vertebra.extensions.web.asgi_plugin import (
    BaseAsgiOffloadMiddleware,
    TrackedAsgiSend,
    is_asgi_send_started,
    wrap_asgi_lifespan,
)
from vertebra.extensions.web.wsgi_fastpath import WsgiDirectRouteBase
from vertebra.extensions.web.wsgi_offload import (
    build_cors_offload_spec,
    build_static_mount_spec,
    build_wsgi_offload_plan,
    normalize_static_prefix,
)
from vertebra.server.offload import CompressionOffloadSpec
from vertebra.server.routing.compiled import CompiledRouteBase


class _FakeAnyioBackend:
    """Minimal fake AnyIO backend class for bridge caching tests."""


class _FakeRoute(CompiledRouteBase, frozen=True, kw_only=True):
    """Minimal compiled route for WsgiDirectRouteBase tests."""

    needs_request: bool = True


class _FakeRouter:
    """Minimal router returning a fixed handler match."""

    def __init__(self, handler_id: int = 1) -> None:
        self._handler_id = handler_id

    def match_route(self, method: str, path: str) -> tuple[int, dict[str, str]] | None:
        if method in ("GET", "POST") and path == "/items/7":
            return self._handler_id, {"item_id": "7"}
        return None


class _FakeCompiler:
    """Minimal route compiler wrapping ``_FakeRouter``."""

    def __init__(self, *, needs_request: bool = True) -> None:
        self._router = _FakeRouter()
        self.needs_request = needs_request

    @property
    def router(self) -> _FakeRouter:
        return self._router


class _FakeWsgiDispatcher(WsgiDirectRouteBase[_FakeCompiler, _FakeRoute]):
    """Concrete WsgiDirectRouteBase subclass for testing request/body copy avoidance."""

    def __init__(self, compiler: _FakeCompiler, *, payload: bytes) -> None:
        self.payload = payload
        self.last_input: Any = None
        super().__init__(compiler)

    def _compile_routes(self, compiler: _FakeCompiler) -> dict[int, _FakeRoute]:
        return {
            1: _FakeRoute(
                handler_id=1,
                needs_request=compiler.needs_request,
            )
        }

    def _requires_request_object(self, compiled: _FakeRoute) -> bool:
        return compiled.needs_request

    def _dispatch_view(
        self,
        compiled: _FakeRoute,
        request_or_environ: Any,
        path_params: dict[str, str],
        *,
        allow_async: bool = False,
    ) -> Response:
        _ = (compiled, path_params, allow_async)
        self.last_input = request_or_environ
        return Response(
            status=200,
            body=self.payload,
            headers=[(b"content-type", b"application/octet-stream")],
            request_id=0,
        )


def test_mount_asgi_mcp_routes_registers_registry_and_endpoint() -> None:
    """Verify mount_asgi_mcp_routes stores the registry on app state and mounts /mcp."""
    fake_asgi_app = SimpleNamespace(state=SimpleNamespace(), routes=[])
    registry = mount_asgi_mcp_routes(fake_asgi_app)
    assert fake_asgi_app.state.mcp_registry is registry
    mounted_paths = {getattr(route, "path", None) for route in fake_asgi_app.routes}
    assert "/mcp" in mounted_paths


async def test_tracked_asgi_send_single_pass_cors_and_lifespan_wrapping() -> None:
    """Verify TrackedAsgiSend injects CORS once, sets started, and wrap_asgi_lifespan is idempotent."""
    sent: list[dict[str, Any]] = []

    async def _raw_send(message: dict[str, Any]) -> None:
        sent.append(message)

    tracked = TrackedAsgiSend(
        _raw_send,
        cors_headers=[
            ("Access-Control-Allow-Origin", "https://example.com"),
            ("Vary", "Origin"),
        ],
    )
    started_before: bool = tracked.started
    assert started_before is False
    assert is_asgi_send_started(tracked, _raw_send) is False

    await tracked(
        {
            "type": "http.response.start",
            "status": 200,
            "headers": [(b"content-type", b"application/json")],
        }
    )
    await tracked({"type": "http.response.body", "body": b"{}", "more_body": False})

    assert tracked.started is True
    assert is_asgi_send_started(tracked, _raw_send) is True
    start_headers = dict(sent[0]["headers"])
    assert start_headers[b"access-control-allow-origin"] == b"https://example.com"
    assert start_headers[b"vary"] == b"Origin"
    assert sent[1] == {"type": "http.response.body", "body": b"{}", "more_body": False}

    events: list[str] = []

    @contextlib.asynccontextmanager
    async def _inner_lifespan(_app: Any) -> Any:
        events.append("inner_enter")
        yield {"ready": True}
        events.append("inner_exit")

    fake_app = SimpleNamespace(
        router=SimpleNamespace(lifespan_context=_inner_lifespan, routes=[object()]),
        state=SimpleNamespace(),
    )
    assert (
        wrap_asgi_lifespan(
            fake_app,
            on_enter=lambda _a: events.append("enter"),
            on_exit=lambda _a: events.append("exit"),
            set_lifespan_active_state=True,
        )
        is True
    )
    assert (
        wrap_asgi_lifespan(
            fake_app,
            on_enter=lambda _a: events.append("duplicate"),
        )
        is False
    )

    async with fake_app.router.lifespan_context(fake_app) as state:
        assert state == {"ready": True}
        assert fake_app.state.vertebra_lifespan_active is True

    assert events == ["enter", "inner_enter", "enter", "inner_exit", "exit"]


async def test_base_asgi_offload_middleware_cors_and_openapi() -> None:
    """Verify BaseAsgiOffloadMiddleware handles CORS preflight and cached OpenAPI responses."""
    cors = build_cors_offload_spec(
        allow_origins=("https://app.example.com",),
        allow_methods=("GET", "POST"),
        allow_headers=("Authorization",),
        allow_credentials=True,
    )
    assert cors is not None
    plan = build_wsgi_offload_plan(
        cors=cors,
        openapi_schema={"openapi": "3.1.0", "info": {"title": "Test", "version": "1.0"}},
    )
    assert plan.openapi is not None

    asgi_sent: list[dict[str, Any]] = []

    async def _asgi_send(message: dict[str, Any]) -> None:
        asgi_sent.append(message)

    handled = await BaseAsgiOffloadMiddleware.handle_cors_preflight(
        cors,
        [
            (b"origin", b"https://app.example.com"),
            (b"access-control-request-method", b"POST"),
        ],
        method="OPTIONS",
        send=_asgi_send,
    )
    assert handled is True
    assert asgi_sent[0]["type"] == "http.response.start"

    asgi_sent.clear()
    await BaseAsgiOffloadMiddleware.handle_openapi_request(
        plan.openapi,
        [(b"origin", b"https://app.example.com")],
        method="GET",
        send=_asgi_send,
        cors_spec=cors,
    )
    assert asgi_sent[0]["status"] == 200
    assert b'"openapi":"3.1.0"' in asgi_sent[1]["body"]


async def test_threadpool_caches_sniffio_cvar_and_resets_cleanly(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify _resolve_anyio_bridge caches sniffio_cvar as a 4-tuple and resets on return/error."""
    cvar: contextvars.ContextVar[str | None] = contextvars.ContextVar("test_sniffio_lib", default="asyncio")
    threadlocals = SimpleNamespace()
    claimed: list[tuple[Any, asyncio.AbstractEventLoop]] = []

    @contextlib.contextmanager
    def _claim_worker_thread(backend_cls: Any, loop: asyncio.AbstractEventLoop) -> Any:
        claimed.append((backend_cls, loop))
        yield

    fake_eventloop = SimpleNamespace(
        claim_worker_thread=_claim_worker_thread,
        threadlocals=threadlocals,
    )
    fake_asyncio_backend = SimpleNamespace(AsyncIOBackend=_FakeAnyioBackend)
    fake_sniffio = SimpleNamespace(current_async_library_cvar=cvar)

    monkeypatch.setattr(threadpool_mod, "_cached_bridge", threadpool_mod._BRIDGE_UNRESOLVED)
    monkeypatch.setitem(sys.modules, "anyio", SimpleNamespace())
    monkeypatch.setitem(sys.modules, "anyio._core._eventloop", fake_eventloop)
    monkeypatch.setitem(sys.modules, "anyio._backends._asyncio", fake_asyncio_backend)
    monkeypatch.delitem(sys.modules, "sniffio", raising=False)

    first_bridge = threadpool_mod._resolve_anyio_bridge()
    assert first_bridge is not None
    assert len(first_bridge) == 4
    assert first_bridge[3] is None

    monkeypatch.setitem(sys.modules, "sniffio", fake_sniffio)
    second_bridge = threadpool_mod._resolve_anyio_bridge()
    assert second_bridge is not None
    assert second_bridge[3] is cvar

    cvar.set("asyncio")
    observed: list[str | None] = []

    def _sync_ok() -> str:
        observed.append(cvar.get())
        return "ok"

    result = await threadpool_mod.run_asgi_sync(_sync_ok)
    assert result == "ok"
    assert observed == [None]
    assert cvar.get() == "asyncio"
    assert len(claimed) == 1

    def _sync_fail() -> None:
        observed.append(cvar.get())
        raise RuntimeError("boom")

    with pytest.raises(RuntimeError, match="boom"):
        await threadpool_mod.run_asgi_sync(_sync_fail)
    assert cvar.get() == "asyncio"
    assert len(claimed) == 2


async def test_wsgi_fastpath_skips_request_allocation_and_bytes_copy(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify WsgiDirectRouteBase skips Request.from_parts when opted out and avoids bytes copies."""
    payload = b"zero-copy-payload"
    header_key = b"x-trace"
    header_val = b"abc123"
    body_bytes = b'{"ok":true}'

    dispatcher = _FakeWsgiDispatcher(_FakeCompiler(needs_request=False), payload=payload)
    scope = {
        "type": "http",
        "method": "POST",
        "path": "/items/7",
        "query_string": b"a=1",
        "headers": [(header_key, header_val)],
        "scheme": "http",
    }

    async def _receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def _send(_msg: Any) -> None:
        return None

    class _FailRequest:
        @staticmethod
        def from_parts(*_args: Any, **_kwargs: Any) -> Any:
            msg = "Request.from_parts should not be called"
            raise AssertionError(msg)

    monkeypatch.setattr(wsgi_fastpath_mod, "Request", _FailRequest)
    result = await dispatcher.dispatch_async(scope, _receive, _send, body=body_bytes)

    assert result is not None
    status, headers, resp_body = result
    assert status == 200
    assert headers == [(b"content-type", b"application/octet-stream")]
    assert resp_body == payload
    assert isinstance(dispatcher.last_input, dict)
    assert dispatcher.last_input["body"] is body_bytes
    assert dispatcher.last_input["headers"][0][0] is header_key
    assert dispatcher.last_input["headers"][0][1] is header_val
    assert dispatcher.last_input["path"] == "/items/7?a=1"

    captured_status: list[str] = []
    captured_headers: list[list[tuple[str, str]]] = []

    def _start_response(status_line: str, hdrs: list[tuple[str, str]]) -> None:
        captured_status.append(status_line)
        captured_headers.append(hdrs)

    chunks = dispatcher.dispatch_wsgi(
        {"REQUEST_METHOD": "GET", "PATH_INFO": "/items/7"},
        _start_response,
    )
    assert chunks == [payload]
    assert captured_status == ["200 OK"]
    assert captured_headers == [[("content-type", "application/octet-stream")]]


def test_wsgi_offload_spec_builders(tmp_path: Path) -> None:
    """Verify CORS, compression, static mount, and OpenAPI offload plan construction."""
    cors = build_cors_offload_spec(
        allow_origins=("https://app.example.com",),
        allow_methods=("GET", "POST"),
        allow_headers=("Authorization",),
        allow_credentials=True,
    )
    assert cors is not None
    assert build_cors_offload_spec(allow_origins=("*",), allow_credentials=True) is None

    compression = CompressionOffloadSpec(
        backend="brotli",
        minimum_size=500,
        gzip_compress_level=6,
        brotli_quality=4,
        zstd_level=3,
        exclude_patterns=(),
        exclude_opt_key=None,
        excluded_paths=(),
    )
    assert normalize_static_prefix("static/") == "/static"
    assert normalize_static_prefix("/") == "/"

    static_mount = build_static_mount_spec("assets/", [tmp_path])
    assert static_mount.path_prefix == "/assets"
    assert static_mount.directories == (str(tmp_path.resolve()),)

    plan = build_wsgi_offload_plan(
        compression=compression,
        cors=cors,
        static_mounts=(static_mount,),
        openapi_schema={"openapi": "3.1.0", "info": {"title": "Test", "version": "1.0"}},
    )
    assert plan.compression is compression
    assert plan.cors is cors
    assert plan.static_mounts == (static_mount,)
    assert plan.openapi is not None
    assert b'"openapi":"3.1.0"' in plan.openapi.body
