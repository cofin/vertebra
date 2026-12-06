"""End-to-end integration tests for the batch runner with mount dispatch."""

import asyncio
import threading
from typing import Any

import pytest

from vertebra._vertebra import Request, WsgiEnviron
from vertebra.server._asgi._queues import AsgiResponse
from vertebra.server._asgi._runner import AsgiRunner
from vertebra.server._dispatch import (
    _MOUNT_HANDLER_MASK,
    compile_handler_table,
    dispatch_batch,
    partition_batch,
)
from vertebra.server._loops import EventLoopPool
from vertebra.server._protocol import detect_interface
from vertebra.server.worker import _build_mount_adapters


class MockHeaders:
    def __init__(self, headers: dict[str, str] | None = None) -> None:
        self._headers = {k.lower(): v for k, v in (headers or {}).items()}

    def get(self, key: str, default: Any = None) -> Any:
        return self._headers.get(key.lower(), default)

    def __getitem__(self, key: str) -> str:
        v = self._headers.get(key.lower())
        if v is None:
            raise KeyError(key)
        return v

    def __contains__(self, key: object) -> bool:
        return isinstance(key, str) and key.lower() in self._headers

    def __iter__(self) -> Any:
        return iter(self._headers)

    def __len__(self) -> int:
        return len(self._headers)

    def items(self) -> list[tuple[str, str]]:
        return list(self._headers.items())

    def keys(self) -> list[str]:
        return list(self._headers.keys())


class MockRequest:
    def __init__(
        self,
        method: str = "GET",
        path: str = "/",
        query: str | None = None,
        body: bytes | None = None,
        handler_id: int = 1,
        request_id: int = 1,
        headers: dict[str, str] | None = None,
    ) -> None:
        self.method = method
        self.path = path
        self.query = query
        self.body = body or b""
        self.handler_id = handler_id
        self.request_id = request_id
        self.headers = MockHeaders(headers)


class MockResponse:
    def __init__(
        self,
        status: int = 200,
        body: bytes = b"ok",
        request_id: int = 0,
        headers: Any = None,
    ) -> None:
        self.status = status
        self.body = body
        self.request_id = request_id
        self.headers = headers or []


def test_asgi_response_request_id_default_request_id_is_zero() -> None:
    resp = AsgiResponse(status=200, headers=[], body=b"ok")
    assert resp.request_id == 0


def test_asgi_response_request_id_explicit_request_id() -> None:
    resp = AsgiResponse(status=200, headers=[], body=b"ok", request_id=42)
    assert resp.request_id == 42


@pytest.mark.anyio
async def test_asgi_response_request_id_runner_propagates_request_id() -> None:
    async def app(scope: dict[str, Any], receive: Any, send: Any) -> None:
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"ok"})

    runner = AsgiRunner(app)
    results = await runner.run_batch([MockRequest(request_id=99)])
    assert results[0].request_id == 99


@pytest.mark.anyio
async def test_asgi_response_request_id_runner_propagates_request_id_on_failure() -> None:
    async def bad_app(scope: dict[str, Any], receive: Any, send: Any) -> None:
        raise ValueError("boom")

    runner = AsgiRunner(bad_app)
    results = await runner.run_batch([MockRequest(request_id=77)])
    assert results[0].request_id == 77
    assert results[0].status == 500


def test_protocol_detection_detect_wsgi() -> None:
    def wsgi_app(environ: dict[str, Any], start_response: Any) -> list[bytes]:
        return []

    assert detect_interface(wsgi_app) == "wsgi"


def test_protocol_detection_detect_asgi() -> None:
    async def asgi_app(scope: dict[str, Any], receive: Any, send: Any) -> None:
        pass

    assert detect_interface(asgi_app) == "asgi"


def test_protocol_detection_detect_class_wsgi() -> None:
    class WsgiApp:
        def __call__(self, environ: dict[str, Any], start_response: Any) -> list[bytes]:
            return []

    assert detect_interface(WsgiApp()) == "wsgi"


def test_protocol_detection_detect_class_asgi() -> None:
    class AsgiApp:
        async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
            pass

    assert detect_interface(AsgiApp()) == "asgi"


def _mount_dispatch_dispatch_single(
    req: Any, handlers: dict[int, Any], mount_runners: list[Any], vr_cls: type[Any]
) -> Any:
    """Helper: dispatch a single request through the batch API."""
    compiled = compile_handler_table(handlers)
    done = threading.Event()
    submitted: list[Any] = []

    def on_submit(resp: Any) -> None:
        submitted.append(resp)
        done.set()

    pool = EventLoopPool(size=1)
    try:
        partitioned = partition_batch([req], compiled, mount_runners)
        dispatch_batch(partitioned, mount_runners, pool, vr_cls=vr_cls, submit=on_submit)
        assert done.wait(timeout=2.0)
        return submitted[0]
    finally:
        pool.stop()


def test_mount_dispatch_dispatch_native_handler() -> None:
    def handler(req: Request) -> MockResponse:
        return MockResponse(status=200, body=b"native", request_id=req.request_id)

    req = Request.from_parts("GET", "/", request_id=10, handler_id=1)
    result = _mount_dispatch_dispatch_single(req, {1: handler}, [], MockResponse)
    assert result.status == 200
    assert result.body == b"native"


def test_mount_dispatch_dispatch_wsgi_mount() -> None:
    class FakeWsgiAdapter:
        def __call__(self, request: Any, **kwargs: Any) -> MockResponse:
            return MockResponse(status=200, body=b"wsgi", request_id=request.request_id)

    req = Request.from_parts("GET", "/flask/hello", request_id=20, handler_id=_MOUNT_HANDLER_MASK | 0)
    mount_runners = [("/flask", FakeWsgiAdapter(), "wsgi")]
    result = _mount_dispatch_dispatch_single(req, {}, mount_runners, MockResponse)
    assert result.status == 200
    assert result.body == b"wsgi"


def test_mount_dispatch_dispatch_asgi_mount() -> None:
    spawned: list[list[Any]] = []

    class FakeAsgiRunner:
        def spawn_batch(self, requests: list[Any]) -> None:
            spawned.append(requests)

    req = Request.from_parts("GET", "/api/items", request_id=30, handler_id=_MOUNT_HANDLER_MASK | 0)
    mount_runners = [("/api", FakeAsgiRunner(), "asgi")]
    pool = EventLoopPool(size=1)
    try:
        partitioned = partition_batch([req], {}, mount_runners)
        dispatch_batch(partitioned, mount_runners, pool, vr_cls=MockResponse, submit=lambda _r: None)
    finally:
        pool.stop()
    assert len(spawned) == 1
    assert len(spawned[0]) == 1
    assert spawned[0][0].request_id == 30


def test_mount_dispatch_dispatch_no_match_returns_404() -> None:
    req = Request.from_parts("GET", "/unknown", request_id=40, handler_id=999)
    result = _mount_dispatch_dispatch_single(req, {}, [], MockResponse)
    assert result.status == 404


def test_mount_dispatch_native_handler_takes_priority() -> None:
    """Native handler_id match beats mount prefix match."""

    def handler(req: Request) -> MockResponse:
        return MockResponse(status=200, body=b"native wins", request_id=req.request_id)

    class FakeWsgiAdapter:
        def __call__(self, request: Any, **kwargs: Any) -> MockResponse:
            return MockResponse(status=200, body=b"wsgi loses")

    req = Request.from_parts("GET", "/flask/hello", request_id=50, handler_id=1)
    mount_runners = [("/flask", FakeWsgiAdapter(), "wsgi")]
    result = _mount_dispatch_dispatch_single(req, {1: handler}, mount_runners, MockResponse)
    assert result.body == b"native wins"


def test_build_mount_adapters_auto_detection_wsgi() -> None:
    def wsgi_app(environ: dict[str, Any], start_response: Any) -> list[bytes]:
        return []

    result = _build_mount_adapters([("/wsgi", wsgi_app, "auto")])
    assert result[0][2] == "wsgi"


def test_build_mount_adapters_auto_detection_asgi() -> None:
    async def asgi_app(scope: dict[str, Any], receive: Any, send: Any) -> None:
        pass

    result = _build_mount_adapters([("/asgi", asgi_app, "auto")])
    assert result[0][2] == "asgi"


def test_build_mount_adapters_explicit_protocol_preserved() -> None:
    result = _build_mount_adapters([("/x", lambda: None, "wsgi")])
    assert result[0][2] == "wsgi"


def test_asgi_event_loop_sharing_shared_loop_passed_to_runner() -> None:
    async def app(scope: dict[str, Any], receive: Any, send: Any) -> None:
        pass

    loop = asyncio.new_event_loop()
    try:
        runner = AsgiRunner(app, loop=loop)
        assert runner._loop is loop
        assert not runner._owns_loop
    finally:
        loop.close()


def test_asgi_event_loop_sharing_runner_creates_own_loop_by_default() -> None:
    async def app(scope: dict[str, Any], receive: Any, send: Any) -> None:
        pass

    runner = AsgiRunner(app)
    assert runner._owns_loop
    runner.close()


def test_asgi_event_loop_sharing_close_only_closes_owned_loop() -> None:
    async def app(scope: dict[str, Any], receive: Any, send: Any) -> None:
        pass

    loop = asyncio.new_event_loop()
    try:
        runner = AsgiRunner(app, loop=loop)
        runner.close()
        assert not loop.is_closed()
    finally:
        loop.close()


def test_wsgi_environ_http_version_default_http_version() -> None:
    env = WsgiEnviron.from_parts(method="GET", path="/")
    assert env["SERVER_PROTOCOL"] == "HTTP/1.1"


def test_wsgi_environ_http_version_custom_http_version() -> None:
    env = WsgiEnviron.from_parts(method="GET", path="/")
    env["SERVER_PROTOCOL"] = "2"
    assert env["SERVER_PROTOCOL"] == "2"
