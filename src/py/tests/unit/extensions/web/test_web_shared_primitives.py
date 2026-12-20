"""Unit tests for shared web extension primitives, threadpool caching, and WSGI fastpath."""

import asyncio
import contextlib
import contextvars
import sys
import threading
from datetime import timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from vertebra._vertebra import Response
from vertebra.extensions.web import (
    BaseAsgiOffloadMiddleware,
    LockedCacheStoreAdapter,
    TrackedAsgiSend,
    build_wsgi_offload_plan,
    decode_framed_value,
    encode_framed_value,
    evaluate_wsgi_offload,
    mount_asgi_mcp_routes,
    run_coro_sync,
    wrap_asgi_lifespan,
)
from vertebra.extensions.web import sync_bridge as sync_bridge_mod
from vertebra.extensions.web import threadpool as threadpool_mod
from vertebra.extensions.web import wsgi_fastpath as wsgi_fastpath_mod
from vertebra.extensions.web.asgi_plugin import is_asgi_send_started, routes_signature
from vertebra.extensions.web.cache_codec import validate_serializer
from vertebra.extensions.web.cache_store import resolve_cache_ttl, ttl_to_milliseconds
from vertebra.extensions.web.wsgi_fastpath import WsgiDirectRouteBase
from vertebra.extensions.web.wsgi_offload import (
    build_compression_offload_spec,
    build_cors_offload_spec,
    extract_wsgi_request_headers,
    normalize_static_prefix,
    resolve_compression_backend,
    resolve_max_age,
)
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


class _FakeSyncDriver:
    """Thread-safe in-memory remote sync driver stub for LockedCacheStoreAdapter tests."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._data: dict[str, bytes] = {}
        self.pexpire_calls: list[tuple[str, int]] = []
        self.closed = False

    def get(self, key: str) -> bytes | None:
        with self._lock:
            return self._data.get(key)

    def set(self, key: str, value: bytes, *, px: int | None = None) -> None:
        _ = px
        with self._lock:
            self._data[key] = value

    def pexpire(self, key: str, ttl_ms: int) -> None:
        with self._lock:
            self.pexpire_calls.append((key, ttl_ms))

    def delete(self, key: str) -> None:
        with self._lock:
            self._data.pop(key, None)

    def close(self) -> None:
        self.closed = True


class _FakeAsyncDriver:
    """Async remote driver stub supporting invalidation listener registration."""

    def __init__(self) -> None:
        self._data: dict[str, bytes] = {}
        self.listeners: list[Any] = []
        self.closed = False

    def add_invalidation_listener(self, listener: Any) -> None:
        self.listeners.append(listener)

    async def get(self, key: str) -> bytes | None:
        return self._data.get(key)

    async def set(self, key: str, value: bytes, *, px: int | None = None) -> None:
        _ = px
        self._data[key] = value

    async def delete(self, key: str) -> None:
        self._data.pop(key, None)

    async def scan(self, cursor: int, *, match: str = "*", count: int = 500) -> tuple[int, list[str]]:
        _ = (cursor, match, count)
        return 0, list(self._data.keys())

    async def unlink(self, *keys: str) -> None:
        for key in keys:
            self._data.pop(key, None)

    async def close(self) -> None:
        self.closed = True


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


def test_sync_bridge_outside_and_inside_event_loop() -> None:
    """Verify run_coro_sync runs cleanly both outside and inside a running loop without extra pools."""

    async def _double(value: int) -> int:
        await asyncio.sleep(0)
        return value * 2

    assert run_coro_sync(_double(21)) == 42

    async def _run_nested() -> tuple[int, int, object, object]:
        first = run_coro_sync(_double(5))
        pool_first = sync_bridge_mod._bridge_pool
        second = run_coro_sync(_double(9))
        pool_second = sync_bridge_mod._bridge_pool
        return first, second, pool_first, pool_second

    first, second, pool_first, pool_second = asyncio.run(_run_nested())
    assert first == 10
    assert second == 18
    assert pool_first is not None
    assert pool_first is pool_second


def test_cache_codec_roundtrips_and_rejects_unconfigured_pickle() -> None:
    """Verify encode/decode_framed_value across msgpack, json, pickle, int, None, and response hooks."""
    sample = {"name": "vertebra", "items": [1, 2, 3]}

    for serializer in ("msgpack", "json", "pickle"):
        raw = encode_framed_value(sample, serializer)
        assert decode_framed_value(raw, serializer) == sample

    counter_raw = encode_framed_value(99, "msgpack")
    assert counter_raw == b"99"
    assert decode_framed_value(counter_raw, "msgpack") == 99

    bool_raw = encode_framed_value(True, "msgpack")
    assert bool_raw != b"True"
    assert decode_framed_value(bool_raw, "msgpack") is True

    none_raw = encode_framed_value(None, "msgpack", allow_none_sentinel=True)
    assert decode_framed_value(none_raw, "msgpack") is None

    pickled = encode_framed_value({"secret": 1}, "pickle")
    with pytest.raises(ValueError, match="Refusing to deserialize pickle payload"):
        decode_framed_value(pickled, "msgpack")
    with pytest.raises(ValueError, match="Refusing to deserialize pickle payload"):
        decode_framed_value(pickled, "json")

    legacy_pickled = b"vtb:pk:\x01" + pickled[len(b"vtb:fc:\x03") :]
    with pytest.raises(ValueError, match="Refusing to deserialize pickle payload"):
        decode_framed_value(legacy_pickled, "msgpack")
    assert decode_framed_value(legacy_pickled, "pickle") == {"secret": 1}

    resp_raw = encode_framed_value(
        SimpleNamespace(body=b"hello"),
        "msgpack",
        response_encoder=lambda obj: obj.body if hasattr(obj, "body") else None,
    )
    assert decode_framed_value(resp_raw, "msgpack", response_decoder=lambda data: data.decode("utf-8")) == "hello"
    with pytest.raises(ValueError, match="response_decoder"):
        decode_framed_value(resp_raw, "msgpack")

    with pytest.raises(ValueError, match="Unsupported cache serializer"):
        validate_serializer("yaml")


def test_locked_cache_store_adapter_concurrent_stress() -> None:
    """Verify LockedCacheStoreAdapter handles 8-thread concurrent get/set/delete/evict without races."""
    remote = _FakeSyncDriver()
    store = LockedCacheStoreAdapter(sync_driver=remote, key_prefix="stress", max_entries=32)
    barrier = threading.Barrier(8)
    errors: list[BaseException] = []

    def _worker(worker_id: int) -> None:
        try:
            barrier.wait()
            for idx in range(150):
                key = f"k{(worker_id * 17 + idx) % 64}"
                payload = f"v-{worker_id}-{idx}".encode()
                store.set_sync(key, payload, expires_in=30)
                _ = store.get_sync(key)
                if idx % 5 == 0:
                    store.delete_sync(key)
                if idx % 11 == 0:
                    store._on_driver_invalidate([f"stress:{key}".encode()])
        except (RuntimeError, KeyError, ValueError, TypeError, LookupError, AssertionError) as exc:
            errors.append(exc)

    threads = [threading.Thread(target=_worker, args=(wid,)) for wid in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert errors == []
    assert len(store._entries) <= 32


async def test_locked_cache_store_adapter_async_and_ttl_helpers() -> None:
    """Verify LockedCacheStoreAdapter async ops, invalidation listener, and TTL helpers."""
    async_driver = _FakeAsyncDriver()
    store = LockedCacheStoreAdapter(async_driver=async_driver, key_prefix="demo", max_entries=16)
    assert len(async_driver.listeners) == 1

    await store.set("alpha", "one", expires_in=timedelta(seconds=10))
    assert await store.get("alpha") == b"one"
    await store.set_many({"beta": b"two", "gamma": b"three"})
    assert await store.get_many(["alpha", "beta", "missing"]) == {
        "alpha": b"one",
        "beta": b"two",
        "missing": None,
    }

    async_driver.listeners[0]([b"demo:alpha"])
    await async_driver.delete("demo:alpha")
    assert await store.get("alpha") is None

    await store.delete_all()
    assert await store.get("beta") is None
    await store.close()
    assert async_driver.closed is True

    assert ttl_to_milliseconds(None) is None
    assert ttl_to_milliseconds(1.5) == 1500
    assert ttl_to_milliseconds(timedelta(seconds=2)) == 2000
    with pytest.raises(ValueError, match="positive duration"):
        ttl_to_milliseconds(0)
    assert resolve_cache_ttl(0, zero_means_forever=True) == (True, None)
    assert resolve_cache_ttl(0, zero_means_forever=False) == (False, 0.0)
    assert resolve_cache_ttl(-5, zero_means_forever=True) == (False, None)
    assert resolve_cache_ttl(None, default_timeout=60) == (True, 60.0)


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
    assert len(routes_signature(fake_app)) == 1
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


async def test_asgi_offload_helpers_and_wsgi_offload() -> None:
    """Verify BaseAsgiOffloadMiddleware helpers, mount_asgi_mcp_routes, and wsgi_offload evaluation."""
    cors = build_cors_offload_spec(
        allow_origins=("https://app.example.com",),
        allow_methods=("GET", "POST"),
        allow_headers=("Authorization",),
        allow_credentials=True,
    )
    assert cors is not None
    assert build_cors_offload_spec(allow_origins=("*",), allow_credentials=True) is None

    compression = build_compression_offload_spec(backend=resolve_compression_backend("br, gzip"))
    assert compression.backend == "brotli"
    assert normalize_static_prefix("static/") == "/static"
    assert resolve_max_age(timedelta(minutes=5)) == 300

    plan = build_wsgi_offload_plan(
        compression=compression,
        cors=cors,
        openapi_schema={"openapi": "3.1.0", "info": {"title": "Test", "version": "1.0"}},
    )
    assert plan.openapi is not None

    preflight_env = {
        "REQUEST_METHOD": "OPTIONS",
        "PATH_INFO": "/api/items",
        "HTTP_ORIGIN": "https://app.example.com",
        "HTTP_ACCESS_CONTROL_REQUEST_METHOD": "POST",
    }
    preflight_res = evaluate_wsgi_offload(plan, preflight_env)
    assert preflight_res is not None
    assert preflight_res[0] in (200, 204)
    assert preflight_res[2] == b""

    openapi_env = {
        "REQUEST_METHOD": "GET",
        "PATH_INFO": "/openapi.json",
        "HTTP_ORIGIN": "https://app.example.com",
    }
    openapi_res = evaluate_wsgi_offload(plan, openapi_env)
    assert openapi_res is not None
    status_code, hdrs, body = openapi_res
    assert status_code == 200
    assert b'"openapi":"3.1.0"' in body
    hdr_map = {k.lower(): v for k, v in hdrs}
    assert hdr_map["access-control-allow-origin"] == "https://app.example.com"
    assert "etag" in hdr_map

    not_modified_res = evaluate_wsgi_offload(plan, {**openapi_env, "HTTP_IF_NONE_MATCH": hdr_map["etag"]})
    assert not_modified_res is not None
    assert not_modified_res[0] == 304
    assert not_modified_res[2] == b""

    head_res = evaluate_wsgi_offload(plan, {**openapi_env, "REQUEST_METHOD": "HEAD"})
    assert head_res is not None
    assert head_res[0] == 200
    assert head_res[2] == b""

    assert extract_wsgi_request_headers({"CONTENT_TYPE": "application/json", "HTTP_X_ID": "9"}) == [
        (b"content-type", b"application/json"),
        (b"x-id", b"9"),
    ]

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

    fake_asgi_app = SimpleNamespace(state=SimpleNamespace(), routes=[])
    registry = mount_asgi_mcp_routes(fake_asgi_app)
    assert fake_asgi_app.state.mcp_registry is registry
    mounted_paths = {getattr(route, "path", None) for route in fake_asgi_app.routes}
    assert "/mcp" in mounted_paths
