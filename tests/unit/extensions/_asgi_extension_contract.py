"""Shared ASGI extension contract harness for FastAPI and Litestar test suites."""

import asyncio
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any, cast

import msgspec

from vertebra._vertebra import AsgiProtocol, AsgiScope
from vertebra.framework.frontend.vite import (
    AssetManifest,
    get_vertebra_client_path,
    get_vertebra_client_vite_aliases,
)
from vertebra.framework.security import AuthenticatedPrincipal, JWTAuthGuard, RateLimitGuard
from vertebra.utils.serializers import decode_json

type AsgiCallable = Callable[
    [Any, Callable[[], Awaitable[dict[str, Any]]], Callable[[dict[str, Any]], Awaitable[None]]], Awaitable[None]
]


class AsgiHttpResult(msgspec.Struct, frozen=True):
    """Captured HTTP response and raw-sender telemetry from one ASGI dispatch."""

    status: int
    headers: tuple[tuple[bytes, bytes], ...]
    body: bytes
    raw_calls: tuple[tuple[int, list[tuple[bytes, bytes]], bytes], ...]

    def json(self) -> Any:
        """Decode the response body as JSON."""
        return decode_json(self.body)


class AsgiExtensionContractSpec(msgspec.Struct, frozen=True):
    """Declarative ASGI extension contract for lifespan, DI scoping, errors, and responses."""

    framework: str
    app: AsgiCallable
    json_path: str
    expected_json: dict[str, Any]
    error_path: str
    expected_error_status: int
    stream_path: str | None = None
    expected_stream_chunks: tuple[bytes, ...] = ()
    lifespan_events: list[str] | None = None
    expected_lifespan_events: tuple[str, ...] = ("startup", "shutdown")
    session_path: str | None = None
    session_close_counter: Callable[[], int] | None = None
    root_path: str = ""


class RecordingRawSender:
    """ASGI send wrapper delegating to ``AsgiProtocol`` while recording ``send_raw_response`` calls."""

    def __init__(self, proto: AsgiProtocol) -> None:
        self.proto = proto
        self.raw_calls: list[tuple[int, list[tuple[bytes, bytes]], bytes]] = []

    async def __call__(self, message: dict[str, Any]) -> None:
        """Forward a standard ASGI send message to the underlying protocol."""
        await self.proto.send(message)

    async def send_raw_response(
        self,
        status: int,
        headers: list[tuple[bytes, bytes]],
        body: bytes,
    ) -> None:
        """Record a direct raw-response emission and forward it to ``AsgiProtocol``."""
        self.raw_calls.append((status, headers, body))
        await cast("Awaitable[None]", self.proto.send_raw_response(status, headers, body))


def make_asgi_http_scope(
    method: str,
    path: str,
    *,
    root_path: str = "",
    query_string: bytes = b"",
    headers: list[tuple[bytes, bytes]] | None = None,
    extra: dict[str, Any] | None = None,
) -> AsgiScope:
    """Build a populated ``AsgiScope`` for direct or wrapped ASGI HTTP dispatch."""
    scope = AsgiScope.from_parts(method=method, path=path)
    if root_path:
        scope["root_path"] = root_path
    if query_string:
        scope["query_string"] = query_string
    if headers is not None:
        scope["headers"] = headers
    if extra:
        for key, value in extra.items():
            scope[key] = value
    return scope


async def dispatch_asgi_http(
    app: AsgiCallable,
    *,
    method: str = "GET",
    path: str = "/",
    body: bytes = b"",
    root_path: str = "",
    query_string: bytes = b"",
    headers: list[tuple[bytes, bytes]] | None = None,
    use_raw_sender: bool = False,
) -> AsgiHttpResult:
    """Dispatch one HTTP request through an ASGI app and return its captured response."""
    proto = AsgiProtocol(body)
    scope = make_asgi_http_scope(
        method,
        path,
        root_path=root_path,
        query_string=query_string,
        headers=headers,
    )
    if use_raw_sender:
        sender = RecordingRawSender(proto)
        await app(scope, proto.receive, sender)
        response = proto.take_response()
        return AsgiHttpResult(
            status=response.status,
            headers=tuple(response.headers),
            body=response.body,
            raw_calls=tuple(sender.raw_calls),
        )
    await app(scope, proto.receive, proto.send)
    response = proto.take_response()
    return AsgiHttpResult(
        status=response.status,
        headers=tuple(response.headers),
        body=response.body,
        raw_calls=(),
    )


async def assert_asgi_lifespan_contract(
    app: AsgiCallable,
    *,
    events: list[str] | None = None,
    expected_events: tuple[str, ...] = ("startup", "shutdown"),
    during_lifespan: Callable[[], Awaitable[None]] | None = None,
) -> None:
    """Drive ASGI lifespan startup and shutdown and verify completion and hook ordering."""
    inbound: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
    sent: list[dict[str, Any]] = []
    sent_event = asyncio.Event()

    async def receive() -> dict[str, Any]:
        return await inbound.get()

    async def send(message: dict[str, Any]) -> None:
        sent.append(message)
        sent_event.set()

    async def wait_for(event_type: str) -> dict[str, Any]:
        while True:
            for item in sent:
                if item["type"] == event_type:
                    return item
            sent_event.clear()
            await asyncio.wait_for(sent_event.wait(), timeout=5.0)

    async def _run_lifespan() -> None:
        await app(scope, receive, send)

    scope: dict[str, Any] = {"type": "lifespan", "asgi": {"version": "3.0"}, "state": {}}
    task: asyncio.Task[None] = asyncio.create_task(_run_lifespan())
    try:
        inbound.put_nowait({"type": "lifespan.startup"})
        await wait_for("lifespan.startup.complete")
        if during_lifespan is not None:
            await during_lifespan()
        inbound.put_nowait({"type": "lifespan.shutdown"})
        await wait_for("lifespan.shutdown.complete")
        await asyncio.wait_for(task, timeout=5.0)
    finally:
        if not task.done():
            task.cancel()
    if events is not None:
        assert tuple(events) == expected_events


async def assert_asgi_json_response(
    app: AsgiCallable,
    path: str,
    expected_json: dict[str, Any],
    *,
    method: str = "GET",
    body: bytes = b"",
    status: int = 200,
    root_path: str = "",
) -> AsgiHttpResult:
    """Assert an ASGI endpoint returns ``status`` and decodes to ``expected_json``."""
    result = await dispatch_asgi_http(app, method=method, path=path, body=body, root_path=root_path)
    assert result.status == status
    assert result.json() == expected_json
    return result


async def assert_asgi_error_status(
    app: AsgiCallable,
    path: str,
    expected_status: int,
    *,
    method: str = "GET",
    body: bytes = b"",
    root_path: str = "",
) -> AsgiHttpResult:
    """Assert an ASGI endpoint translates an error condition into ``expected_status``."""
    result = await dispatch_asgi_http(app, method=method, path=path, body=body, root_path=root_path)
    assert result.status == expected_status
    return result


async def assert_asgi_streaming_response(
    app: AsgiCallable,
    path: str,
    expected_chunks: tuple[bytes, ...],
    *,
    method: str = "GET",
    status: int = 200,
    root_path: str = "",
) -> None:
    """Assert an ASGI streaming endpoint emits ``status`` and concatenates to ``expected_chunks``."""
    sent: list[dict[str, Any]] = []

    async def receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(message: dict[str, Any]) -> None:
        sent.append(message)

    scope = make_asgi_http_scope(method, path, root_path=root_path)
    await app(scope, receive, send)
    start_events = [msg for msg in sent if msg["type"] == "http.response.start"]
    assert len(start_events) == 1
    assert start_events[0]["status"] == status
    body_chunks = [bytes(msg.get("body", b"")) for msg in sent if msg["type"] == "http.response.body"]
    assert b"".join(body_chunks) == b"".join(expected_chunks)


async def assert_asgi_session_di_contract(
    app: AsgiCallable,
    path: str,
    close_counter: Callable[[], int],
    *,
    requests: int = 2,
    root_path: str = "",
) -> None:
    """Assert each HTTP request opens and closes an isolated per-request DI session."""
    before = close_counter()
    for index in range(1, requests + 1):
        result = await dispatch_asgi_http(app, method="GET", path=path, root_path=root_path)
        assert result.status == 200
        assert close_counter() == before + index


async def assert_asgi_extension_contract(spec: AsgiExtensionContractSpec) -> None:
    """Verify every configured lifespan, JSON, error, streaming, and DI session contract."""

    async def _run_http_checks() -> None:
        await assert_asgi_json_response(
            spec.app,
            spec.json_path,
            spec.expected_json,
            root_path=spec.root_path,
        )
        await assert_asgi_error_status(
            spec.app,
            spec.error_path,
            spec.expected_error_status,
            root_path=spec.root_path,
        )
        if spec.stream_path is not None:
            await assert_asgi_streaming_response(
                spec.app,
                spec.stream_path,
                spec.expected_stream_chunks,
                root_path=spec.root_path,
            )
        if spec.session_path is not None and spec.session_close_counter is not None:
            await assert_asgi_session_di_contract(
                spec.app,
                spec.session_path,
                spec.session_close_counter,
                root_path=spec.root_path,
            )

    if spec.lifespan_events is not None:
        await assert_asgi_lifespan_contract(
            spec.app,
            events=spec.lifespan_events,
            expected_events=spec.expected_lifespan_events,
            during_lifespan=_run_http_checks,
        )
    else:
        await _run_http_checks()


def write_sample_vite_manifest(tmp_path: Path) -> AssetManifest:
    """Write a minimal Vite manifest fixture and parse it into an ``AssetManifest``."""
    manifest_file = tmp_path / "manifest.json"
    manifest_file.write_text(
        '{"src/main.ts":{"file":"assets/main-abc123.js","isEntry":true,"css":["assets/main-def456.css"]}}',
        encoding="utf-8",
    )
    return AssetManifest.from_file(manifest_file)


def assert_vite_manifest_and_client_contract(tags: str, hmr_tag: str) -> None:
    """Assert rendered Vite manifest tags and client package alias helpers."""
    assert "/static/assets/main-abc123.js" in tags
    assert "/static/assets/main-def456.css" in tags
    assert hmr_tag == ""
    assert get_vertebra_client_path().name == "vertebra-client"
    assert "@vertebra/client" in get_vertebra_client_vite_aliases()


def assert_rate_limit_guard_contract(*, capacity: int = 1, client_id: str = "client-a") -> None:
    """Assert ``RateLimitGuard`` permits ``capacity`` requests and rejects the next."""
    limiter = RateLimitGuard(capacity=capacity, refill_rate=0.0)
    for _ in range(capacity):
        assert limiter.allow(client_id) is True
    assert limiter.allow(client_id) is False


def assert_jwt_guard_contract(
    secret: bytes,
    token: str,
    *,
    expected_sub: str,
    expected_scopes: tuple[str, ...] | None = None,
) -> AuthenticatedPrincipal:
    """Assert ``JWTAuthGuard`` verifies a valid bearer token and returns the expected principal."""
    guard = JWTAuthGuard(secret)
    principal = guard.verify_header(f"Bearer {token}")
    assert isinstance(principal, AuthenticatedPrincipal)
    assert principal.sub == expected_sub
    if expected_scopes is not None:
        assert principal.scopes == expected_scopes
    return principal
