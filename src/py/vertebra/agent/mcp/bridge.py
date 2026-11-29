"""Standard I/O to HTTP bridge for Model Context Protocol 2026-07-28 and session-revision services.

This module provides run_stdio_http_bridge, dual-mode version negotiation, background GET
SSE relay with Last-Event-ID reconnection, EOF DELETE session teardown, and OIDC ID token
authentication backed by AsyncGcpIdTokenCache.
"""

from __future__ import annotations

import contextlib
import inspect
import os
import sys
import urllib.error
import urllib.request
from collections.abc import AsyncIterable, AsyncIterator, Awaitable, Callable, Iterable, Mapping
from typing import Any, Protocol, TextIO, cast, runtime_checkable

import anyio
import anyio.to_thread
import msgspec

from vertebra import __version__
from vertebra._vertebra import AsyncGcpIdTokenCache
from vertebra.agent.mcp.client import mcp_request_headers
from vertebra.agent.mcp.models import MCP_PROTOCOL_VERSION, MCP_SESSION_PROTOCOL_VERSION, SESSION_PROTOCOL_VERSIONS
from vertebra.agent.mcp.protocol import (
    PROTOCOL_VERSION_META,
    MCPParameterHeaders,
    compile_mcp_parameter_headers,
    mcp_parameter_headers,
    stateless_request_meta,
)
from vertebra.agent.providers._http import iter_provider_lines
from vertebra.utils.module_loader import ensure_module, import_optional
from vertebra.utils.serializers import decode_json, encode_json_bytes

__all__ = [
    "BridgeResponse",
    "BridgeTokenSource",
    "BridgeTransport",
    "IdTokenCachePort",
    "OidcTokenSource",
    "PooledBridgeTransport",
    "StaticTokenSource",
    "UrllibBridgeTransport",
    "run_stdio_http_bridge",
]


class IdTokenCachePort(Protocol):
    """Structural OIDC ID-token cache port accepted by ``OidcTokenSource``."""

    def needs_refresh(self, audience: str, /) -> bool:
        """Return whether the audience token requires refresh."""
        ...

    def invalidate(self, audience: str, failed_generation: int, /) -> Any:
        """Invalidate a rejected audience token generation."""
        ...

    def get_token(self, audience: str, /) -> Awaitable[Any]:
        """Fetch or reuse a cached OIDC ID-token snapshot."""
        ...


_MAX_SSE_RECONNECTS = 5
_URLLIB_STREAM_CHUNK_BYTES = 65536
_PRE_NEGOTIATION_HEADERLESS_METHODS = frozenset({"notifications/initialized"})


class BridgeResponse(msgspec.Struct, frozen=True):
    """Normalized HTTP response returned by a BridgeTransport."""

    status: int
    headers: dict[str, str]
    body: bytes = b""
    stream: AsyncIterable[bytes] | Iterable[bytes] | None = None


@runtime_checkable
class BridgeTokenSource(Protocol):
    """Protocol providing bearer or OIDC tokens with invalidation support."""

    def get_token(self) -> Awaitable[str | None] | str | None:
        """Return a valid bearer token for outbound MCP HTTP requests."""
        ...

    def invalidate(self) -> Awaitable[None] | None:
        """Invalidate the most recently issued token after an HTTP 401 rejection."""
        ...


class StaticTokenSource:
    """Static bearer token source supporting BridgeTokenSource."""

    def __init__(self, token: str | None = None) -> None:
        """Store a static bearer token."""
        self.token = token

    def get_token(self) -> str | None:
        """Return the configured static token."""
        return self.token

    def invalidate(self) -> None:
        """Keep static tokens immutable on HTTP 401."""
        return None


class OidcTokenSource:
    """Audience-bound OIDC identity token source backed by AsyncGcpIdTokenCache."""

    def __init__(
        self,
        audience: str,
        *,
        cache: AsyncGcpIdTokenCache | IdTokenCachePort | None = None,
    ) -> None:
        """Initialize the OIDC token source and validate audience eagerly."""
        self.audience = audience
        self.cache: AsyncGcpIdTokenCache | IdTokenCachePort = cache if cache is not None else AsyncGcpIdTokenCache()
        self.cache.needs_refresh(audience)
        self._last_generation: int | None = None

    async def get_token(self) -> str:
        """Fetch or reuse a cached OIDC ID token for the configured audience."""
        snapshot = await self.cache.get_token(self.audience)
        self._last_generation = int(snapshot.generation)
        return str(snapshot.id_token)

    def invalidate(self) -> None:
        """Invalidate the failed token generation so the next call refreshes."""
        if self._last_generation is not None:
            self.cache.invalidate(self.audience, self._last_generation)


@runtime_checkable
class BridgeTransport(Protocol):
    """HTTP transport abstraction supporting POST, streaming GET SSE, and DELETE."""

    def request(
        self,
        method: str,
        url: str,
        headers: Mapping[str, str],
        body: bytes,
        timeout_s: float,
    ) -> BridgeResponse | Awaitable[BridgeResponse]:
        """Execute an HTTP request and return a normalized BridgeResponse."""
        ...


class PooledBridgeTransport:
    """BridgeTransport that keeps one pooled ``httpx2`` connection for a bridge session."""

    def __init__(self, *, client: Any | None = None) -> None:
        """Use an injected client, or create one ``httpx2.AsyncClient`` on first use."""
        self._client = client
        self._owns_client = client is None

    async def request(
        self,
        method: str,
        url: str,
        headers: Mapping[str, str],
        body: bytes,
        timeout_s: float,
    ) -> BridgeResponse:
        """Execute an HTTP request on the pooled client and stream SSE responses as bytes."""
        client = self._http_client()
        upper_method = method.upper()
        request = client.build_request(
            upper_method,
            url,
            headers=dict(headers),
            content=body if upper_method == "POST" else None,
            timeout=timeout_s,
        )
        response = await client.send(request, stream=True, follow_redirects=False)
        status = int(response.status_code)
        resp_headers = dict(response.headers)
        if status < 400 and _streams_sse(upper_method, headers, _header_ci(resp_headers, "content-type") or ""):
            return BridgeResponse(status=status, headers=resp_headers, body=b"", stream=_PooledStream(response))
        try:
            resp_bytes = await response.aread()
        finally:
            with anyio.CancelScope(shield=True):
                await response.aclose()
        return BridgeResponse(status=status, headers=resp_headers, body=resp_bytes)

    async def aclose(self) -> None:
        """Close the client this transport created; an injected client stays open."""
        if not self._owns_client or self._client is None:
            return
        client, self._client = self._client, None
        await client.aclose()

    def _http_client(self) -> Any:
        if self._client is None:
            httpx2 = ensure_module("httpx2", package="httpx2", extra="httpx2")
            self._client = httpx2.AsyncClient(follow_redirects=False)
        return self._client


class UrllibBridgeTransport:
    """Dependency-free urllib-backed BridgeTransport with incremental SSE byte streaming."""

    def request(
        self,
        method: str,
        url: str,
        headers: Mapping[str, str],
        body: bytes,
        timeout_s: float,
    ) -> BridgeResponse:
        """Execute an HTTP request synchronously or open an SSE byte stream."""
        upper_method = method.upper()
        req_data = body if upper_method == "POST" else None
        req = urllib.request.Request(url, data=req_data, headers=dict(headers), method=upper_method)
        try:
            resp = urllib.request.urlopen(req, timeout=timeout_s)
        except urllib.error.HTTPError as exc:
            resp_headers = dict(exc.headers)
            resp_bytes = exc.read()
            exc.close()
            return BridgeResponse(status=int(exc.code), headers=resp_headers, body=resp_bytes)

        resp_headers = dict(resp.headers)
        if _streams_sse(upper_method, headers, _header_ci(resp_headers, "content-type") or ""):
            return BridgeResponse(
                status=int(resp.status),
                headers=resp_headers,
                body=b"",
                stream=_iter_urllib_stream(resp),
            )
        try:
            resp_bytes = resp.read()
        finally:
            resp.close()
        return BridgeResponse(status=int(resp.status), headers=resp_headers, body=resp_bytes)


def run_stdio_http_bridge(
    *,
    url: str,
    bearer_token: str | None = None,
    token_source: BridgeTokenSource | None = None,
    token_provider: Callable[[], Awaitable[str | None] | str | None] | None = None,
    audience: str | None = None,
    timeout_s: float = 30.0,
    max_message_bytes: int = 4_194_304,
    stdin: TextIO | AsyncIterable[bytes] | None = None,
    stdout: TextIO | Callable[[bytes], Awaitable[None]] | None = None,
    transport: BridgeTransport | Callable[..., Any] | None = None,
    reconnect_base_delay_s: float = 0.5,
) -> int:
    """Forward newline-delimited JSON-RPC frames over HTTP/SSE with optional OIDC auth."""
    if token_source is not None:
        resolved_source = token_source
    elif audience is not None:
        resolved_source = OidcTokenSource(audience)
    elif token_provider is not None:
        resolved_source = _CallableTokenSource(token_provider)
    else:
        resolved_source = StaticTokenSource(bearer_token or os.environ.get("VERTEBRA_MCP_TOKEN"))

    return anyio.run(
        lambda: _run_bridge_async(
            url=url,
            token_source=resolved_source,
            timeout_s=timeout_s,
            max_message_bytes=max_message_bytes,
            stdin=stdin,
            stdout=stdout,
            transport=transport,
            reconnect_base_delay_s=reconnect_base_delay_s,
        )
    )


class _CallableTokenSource:
    """Adapter wrapping a zero-argument token_provider callable."""

    def __init__(self, provider: Callable[[], Awaitable[str | None] | str | None]) -> None:
        self._provider = provider

    async def get_token(self) -> str | None:
        resolved = self._provider()
        if inspect.isawaitable(resolved):
            resolved = await resolved
        return str(resolved) if resolved else None

    def invalidate(self) -> None:
        return None


class _PooledStream:
    """SSE byte stream that closes its pooled response when it ends or is closed."""

    def __init__(self, response: Any) -> None:
        self._response = response
        self._chunks: AsyncIterator[bytes] = response.aiter_bytes()

    def __aiter__(self) -> AsyncIterator[bytes]:
        return self

    async def __anext__(self) -> bytes:
        try:
            return bytes(await anext(self._chunks))
        except BaseException:
            await self.aclose()
            raise

    async def aclose(self) -> None:
        with anyio.CancelScope(shield=True):
            await self._response.aclose()


def _default_transport() -> BridgeTransport:
    """Return the pooled transport when ``httpx2`` is installed and the urllib transport otherwise."""
    if import_optional("httpx2") is not None:
        return PooledBridgeTransport()
    return UrllibBridgeTransport()


def _streams_sse(upper_method: str, headers: Mapping[str, str], content_type: str) -> bool:
    """Return whether a response to this request is relayed as an incremental SSE stream."""
    return (
        (upper_method == "GET" or _header_ci(headers, "mcp-method") != "initialize")
        and "text/event-stream" in (_header_ci(headers, "accept") or "").lower()
        and "text/event-stream" in content_type
    )


async def _iter_urllib_stream(resp: Any) -> AsyncIterator[bytes]:
    try:
        while True:
            chunk = await anyio.to_thread.run_sync(resp.read1, _URLLIB_STREAM_CHUNK_BYTES)
            if not chunk:
                break
            yield bytes(chunk)
    finally:
        with contextlib.suppress(Exception):
            resp.close()


def _header_ci(headers: Mapping[str, str], target: str) -> str | None:
    lower_target = target.lower()
    for key, value in headers.items():
        if key.lower() == lower_target:
            return value
    return None


def _parse_sse_events(data: bytes) -> list[str]:
    """Parse text/event-stream bytes and extract all data payload blocks."""
    lines = data.decode("utf-8", errors="replace").splitlines()
    events: list[str] = []
    current_data: list[str] = []

    for line in lines:
        stripped = line.rstrip("\r")
        if not stripped:
            if current_data:
                events.append("\n".join(current_data))
                current_data = []
            continue
        if stripped.startswith(":"):
            continue
        if stripped.startswith("data:"):
            payload = stripped[5:].lstrip()
            current_data.append(payload)

    if current_data:
        events.append("\n".join(current_data))
    return events


async def _maybe_await(value: Any) -> Any:
    if inspect.isawaitable(value):
        return await value
    return value


def _normalize_transport_response(raw: Any) -> BridgeResponse:
    if isinstance(raw, BridgeResponse):
        return raw
    if isinstance(raw, tuple):
        status, headers, body = raw
        return BridgeResponse(status=int(status), headers=dict(headers), body=bytes(body))
    return BridgeResponse(status=200, headers={}, body=bytes(raw))


def _extract_protocol_version(resp: BridgeResponse) -> str | None:
    header_ver = _header_ci(resp.headers, "mcp-protocol-version")
    if header_ver:
        return header_ver
    if resp.body:
        try:
            events = (
                _parse_sse_events(resp.body)
                if "text/event-stream" in (_header_ci(resp.headers, "content-type") or "")
                else []
            )
            decoded = decode_json(events[-1] if events else resp.body)
        except Exception:
            decoded = None
        if isinstance(decoded, Mapping):
            result = decoded.get("result")
            if isinstance(result, Mapping):
                proto = result.get("protocolVersion")
                if isinstance(proto, str) and proto:
                    return proto
    return None


def _build_jsonrpc_error_frame(req_id: Any, code: int, message: str) -> bytes:
    return encode_json_bytes(
        {
            "jsonrpc": "2.0",
            "id": req_id,
            "error": {"code": code, "message": message},
        }
    )


async def _consume_sse_stream(
    resp: BridgeResponse,
    *,
    last_event_id: str | None,
    emit_payload: Callable[[bytes], Awaitable[None]],
    limit: int,
) -> tuple[str | None, bool]:
    current_id = last_event_id
    received_any = False
    event_data: list[str] = []
    event_id_pending: str | None = None
    data_size = 0

    async def _flush_event() -> None:
        nonlocal current_id, event_id_pending, received_any, data_size
        if event_id_pending is not None:
            current_id = event_id_pending
            event_id_pending = None
        if event_data:
            payload = "\n".join(event_data).encode("utf-8")
            event_data.clear()
            data_size = 0
            if payload.strip():
                received_any = True
                await emit_payload(payload)

    try:
        async for line in iter_provider_lines(_BridgeStreamReader(resp)):
            if not line:
                await _flush_event()
            elif line.startswith("id:"):
                event_id_pending = line[3:].removeprefix(" ")
            elif line.startswith("data:"):
                value = line[5:].removeprefix(" ")
                data_size += len(value.encode("utf-8")) + 1
                if data_size > limit:
                    raise ValueError("MCP SSE event exceeds the bridge size limit")
                event_data.append(value)
    finally:
        closer = getattr(resp.stream, "aclose", None)
        if closer is not None:
            with anyio.CancelScope(shield=True):
                await closer()

    return current_id, received_any


class _BridgeStreamReader:
    def __init__(self, response: BridgeResponse) -> None:
        self.response = response

    async def aiter_bytes(self) -> AsyncIterator[bytes]:
        stream = self.response.stream
        if isinstance(stream, AsyncIterable):
            async for chunk in stream:
                yield bytes(chunk)
        elif stream is not None:
            for chunk in stream:
                yield bytes(chunk)
        elif self.response.body:
            yield self.response.body


async def _run_bridge_async(
    *,
    url: str,
    token_source: BridgeTokenSource,
    timeout_s: float,
    max_message_bytes: int,
    stdin: TextIO | AsyncIterable[bytes] | None,
    stdout: TextIO | Callable[[bytes], Awaitable[None]] | None,
    transport: BridgeTransport | Callable[..., Any] | None,
    reconnect_base_delay_s: float,
) -> int:
    """Relay one stdio session, closing the transport when the bridge created it."""
    resolved_transport: BridgeTransport | Callable[..., Any] = (
        transport if transport is not None else _default_transport()
    )
    try:
        return await _relay_stdio_session(
            url=url,
            token_source=token_source,
            timeout_s=timeout_s,
            max_message_bytes=max_message_bytes,
            stdin=stdin,
            stdout=stdout,
            transport=resolved_transport,
            reconnect_base_delay_s=reconnect_base_delay_s,
        )
    finally:
        if transport is None and isinstance(resolved_transport, PooledBridgeTransport):
            with anyio.CancelScope(shield=True):
                await resolved_transport.aclose()


async def _relay_stdio_session(
    *,
    url: str,
    token_source: BridgeTokenSource,
    timeout_s: float,
    max_message_bytes: int,
    stdin: TextIO | AsyncIterable[bytes] | None,
    stdout: TextIO | Callable[[bytes], Awaitable[None]] | None,
    transport: BridgeTransport | Callable[..., Any],
    reconnect_base_delay_s: float,
) -> int:
    in_stream: TextIO | AsyncIterable[bytes] = stdin if stdin is not None else sys.stdin
    out_target: TextIO | Callable[[bytes], Awaitable[None]] = stdout if stdout is not None else sys.stdout
    resolved_transport = transport
    supports_full_http = isinstance(resolved_transport, BridgeTransport)

    write_lock = anyio.Lock()
    active_session_id: str | None = None
    negotiated_version: str | None = None
    relay_started = False
    relay_scope: anyio.CancelScope | None = None
    active_posts: dict[str | int, anyio.CancelScope] = {}
    tool_headers: dict[str, MCPParameterHeaders] = {}

    async def _emit_line(payload: bytes) -> None:
        text = payload.decode("utf-8", errors="replace").strip()
        if not text:
            return
        async with write_lock:
            if callable(out_target):
                await _maybe_await(out_target(text.encode("utf-8")))
            else:
                out_target.write(f"{text}\n")
                out_target.flush()

    async def _send_http(method: str, headers: Mapping[str, str], body: bytes) -> BridgeResponse:
        if isinstance(resolved_transport, UrllibBridgeTransport):
            return await anyio.to_thread.run_sync(resolved_transport.request, method, url, headers, body, timeout_s)
        if isinstance(resolved_transport, BridgeTransport):
            return cast(
                BridgeResponse,
                await _maybe_await(resolved_transport.request(method, url, headers, body, timeout_s)),
            )
        raw = await _maybe_await(resolved_transport(url, dict(headers), body))
        return _normalize_transport_response(raw)

    async def _send_with_auth_retry(
        *,
        method: str,
        payload: bytes,
        frame: Mapping[str, Any] | None,
        protocol_version: str | None,
        extra_headers: Mapping[str, str] | None = None,
    ) -> BridgeResponse:
        token = await _maybe_await(token_source.get_token())
        request_fields: Mapping[str, Any] = frame if frame is not None else {}
        for attempt in range(2):
            headers = mcp_request_headers(
                request_fields,
                protocol_version=protocol_version,
                session_id=active_session_id,
                bearer_token=token,
            )
            if extra_headers:
                headers.update(extra_headers)
            if method.upper() == "GET":
                headers["Accept"] = "text/event-stream"
            resp = await _send_http(method, headers, payload)
            if resp.status != 401 or attempt == 1:
                return resp
            await _maybe_await(token_source.invalidate())
            token = await _maybe_await(token_source.get_token())
        raise AssertionError("unreachable")

    async def _sse_relay_loop() -> None:
        nonlocal relay_scope
        last_event_id: str | None = None
        reconnect_attempts = 0
        with anyio.CancelScope() as scope:
            relay_scope = scope
            while True:
                extra: dict[str, str] = {"Accept": "text/event-stream"}
                if last_event_id is not None:
                    extra["Last-Event-ID"] = last_event_id
                try:
                    resp = await _send_with_auth_retry(
                        method="GET",
                        payload=b"",
                        frame=None,
                        protocol_version=negotiated_version or MCP_PROTOCOL_VERSION,
                        extra_headers=extra,
                    )
                except Exception:
                    if reconnect_attempts >= _MAX_SSE_RECONNECTS:
                        return
                    await anyio.sleep(reconnect_base_delay_s * (2**reconnect_attempts))
                    reconnect_attempts += 1
                    continue

                if resp.status in (404, 405):
                    return
                if resp.status == 401:
                    await _emit_line(
                        _build_jsonrpc_error_frame(None, -32001, "Bridge authentication failed (HTTP 401)")
                    )
                    return
                if resp.status >= 400:
                    if reconnect_attempts >= _MAX_SSE_RECONNECTS:
                        return
                    await anyio.sleep(reconnect_base_delay_s * (2**reconnect_attempts))
                    reconnect_attempts += 1
                    continue

                try:
                    last_event_id, received_any = await _consume_sse_stream(
                        resp,
                        last_event_id=last_event_id,
                        emit_payload=_emit_line,
                        limit=max_message_bytes,
                    )
                except Exception:
                    received_any = False

                if received_any:
                    reconnect_attempts = 0
                if reconnect_attempts >= _MAX_SSE_RECONNECTS:
                    return
                await anyio.sleep(reconnect_base_delay_s * (2**reconnect_attempts))
                reconnect_attempts += 1

    async def _next_stdin_line() -> str | None:
        if isinstance(in_stream, AsyncIterable):
            return None
        line = await anyio.to_thread.run_sync(in_stream.readline)
        return line if line else None

    async with anyio.create_task_group() as session_tg:

        async def _emit_rpc_response(data: bytes, rpc_method: str | None, req_id: Any) -> None:
            if not data:
                return
            if len(data) > max_message_bytes:
                await _emit_line(
                    _build_jsonrpc_error_frame(req_id, -32600, "MCP bridge response exceeded its size limit")
                )
                return
            try:
                frame = decode_json(data)
            except ValueError:
                await _emit_line(_build_jsonrpc_error_frame(req_id, -32600, "Invalid MCP response"))
                return
            if isinstance(frame, dict) and negotiated_version is None and "method" in frame and "id" in frame:
                await _emit_line(_build_jsonrpc_error_frame(req_id, -32600, "Unexpected stateless MCP server request"))
                return
            if rpc_method == "tools/list" and isinstance(frame, dict) and frame.get("id") == req_id:
                result = frame.get("result")
                if isinstance(result, dict) and isinstance(tools := result.get("tools"), list):
                    valid = []
                    for tool in tools:
                        if not isinstance(tool, dict) or not isinstance(name := tool.get("name"), str):
                            continue
                        try:
                            tool_headers[name] = compile_mcp_parameter_headers(tool.get("inputSchema") or {})
                        except (ValueError, AttributeError):
                            tool_headers.pop(name, None)
                            continue
                        valid.append(tool)
                    result["tools"] = valid
            await _emit_line(encode_json_bytes(frame))

        async def _relay_post(
            response: BridgeResponse,
            rpc_method: str | None,
            req_id: str | int,
            scope: anyio.CancelScope,
        ) -> None:
            async def emit(data: bytes) -> None:
                await _emit_rpc_response(data, rpc_method, req_id)

            try:
                with scope:
                    await _consume_sse_stream(response, last_event_id=None, emit_payload=emit, limit=max_message_bytes)
            except ValueError:
                await _emit_line(_build_jsonrpc_error_frame(req_id, -32600, "Invalid MCP SSE response"))
            except Exception as exc:
                await _emit_line(
                    _build_jsonrpc_error_frame(req_id, -32603, f"MCP SSE response failed: {type(exc).__name__}")
                )
            finally:
                active_posts.pop(req_id, None)

        async def _handle_input_line(raw_text: str) -> None:
            nonlocal active_session_id, negotiated_version, relay_started
            stripped = raw_text.strip()
            if not stripped:
                return
            payload = stripped.encode("utf-8")

            if len(payload) > max_message_bytes:
                await _emit_line(
                    _build_jsonrpc_error_frame(
                        None,
                        -32600,
                        f"Message exceeded max size of {max_message_bytes} bytes",
                    )
                )
                return

            try:
                decoded = decode_json(payload)
            except Exception:
                decoded = None
            frame: dict[str, Any] | None = decoded if isinstance(decoded, dict) else None
            method = frame.get("method") if frame is not None else None
            method_name = method if isinstance(method, str) else None
            req_id = frame.get("id") if frame is not None else None
            extra_headers: dict[str, str] = {}
            if method_name == "initialize":
                req_protocol_version: str | None = None
            elif method_name in _PRE_NEGOTIATION_HEADERLESS_METHODS and negotiated_version is None:
                req_protocol_version = None
            else:
                req_protocol_version = negotiated_version or MCP_PROTOCOL_VERSION
            if frame is not None and method_name and req_protocol_version == MCP_PROTOCOL_VERSION:
                params = frame.setdefault("params", {})
                if isinstance(params, dict):
                    if method_name == "notifications/cancelled":
                        request_id = params.get("requestId")
                        if isinstance(request_id, (str, int)) and request_id in active_posts:
                            active_posts[request_id].cancel()
                        return
                    meta = params.setdefault("_meta", {})
                    if isinstance(meta, dict):
                        defaults = stateless_request_meta(
                            client_info={"name": "vertebra-bridge", "version": __version__}
                        )
                        params["_meta"] = {**defaults, **meta}
                        version = params["_meta"].get(PROTOCOL_VERSION_META)
                        if isinstance(version, str):
                            req_protocol_version = version
                    if method_name == "tools/call" and isinstance(name := params.get("name"), str):
                        extra_headers = mcp_parameter_headers(tool_headers.get(name, ()), params.get("arguments") or {})
                    payload = encode_json_bytes(frame)

            resp = await _send_with_auth_retry(
                method="POST",
                payload=payload,
                frame=frame,
                protocol_version=req_protocol_version,
                extra_headers=extra_headers,
            )
            if resp.status == 401:
                await _emit_line(_build_jsonrpc_error_frame(req_id, -32001, "Bridge authentication failed (HTTP 401)"))
                return

            if method_name == "initialize" and resp.status < 400:
                detected_ver = _extract_protocol_version(resp)
                if detected_ver in SESSION_PROTOCOL_VERSIONS:
                    negotiated_version = detected_ver
                    active_session_id = _header_ci(resp.headers, "mcp-session-id")
                if (
                    supports_full_http
                    and active_session_id is not None
                    and not relay_started
                    and (negotiated_version is None or negotiated_version in SESSION_PROTOCOL_VERSIONS)
                ):
                    relay_started = True
                    session_tg.start_soon(_sse_relay_loop)

            if len(resp.body) > max_message_bytes:
                await _emit_line(
                    _build_jsonrpc_error_frame(
                        None,
                        -32600,
                        f"Response exceeded max size of {max_message_bytes} bytes",
                    )
                )
                return

            c_type = _header_ci(resp.headers, "content-type") or ""
            if "text/event-stream" in c_type:
                if resp.stream is not None and isinstance(req_id, (str, int)) and req_id not in active_posts:
                    scope = anyio.CancelScope()
                    active_posts[req_id] = scope
                    session_tg.start_soon(_relay_post, resp, method_name, req_id, scope)
                else:

                    async def emit(data: bytes) -> None:
                        await _emit_rpc_response(data, method_name, req_id)

                    try:
                        await _consume_sse_stream(resp, last_event_id=None, emit_payload=emit, limit=max_message_bytes)
                    except ValueError:
                        await _emit_line(_build_jsonrpc_error_frame(req_id, -32600, "Invalid MCP SSE response"))
            else:
                await _emit_rpc_response(resp.body, method_name, req_id)

        if isinstance(in_stream, AsyncIterable):
            async for raw_bytes in in_stream:
                await _handle_input_line(bytes(raw_bytes).decode("utf-8", errors="replace"))
        else:
            while True:
                raw_line = await _next_stdin_line()
                if raw_line is None:
                    break
                await _handle_input_line(raw_line)

        if relay_scope is not None:
            relay_scope.cancel()
        for scope in active_posts.values():
            scope.cancel()

    if supports_full_http and active_session_id is not None:
        token = await _maybe_await(token_source.get_token())
        delete_headers: dict[str, str] = {
            "Mcp-Session-Id": active_session_id,
            "MCP-Protocol-Version": negotiated_version or MCP_SESSION_PROTOCOL_VERSION,
        }
        if token:
            delete_headers["Authorization"] = f"Bearer {token}"
        with contextlib.suppress(Exception):
            await _send_http("DELETE", delete_headers, b"")

    return 0
