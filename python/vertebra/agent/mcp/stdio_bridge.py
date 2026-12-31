"""Standard I/O to HTTP bridge for Model Context Protocol 2026-07-28 and session-revision services.

This module provides run_stdio_http_bridge, dual-mode version negotiation, background GET
SSE relay with Last-Event-ID reconnection, EOF DELETE session teardown, and OIDC ID token
authentication backed by AsyncGcpIdTokenCache.
"""

import asyncio
import contextlib
import os
import sys
from collections.abc import AsyncIterable, AsyncIterator, Awaitable, Callable, Iterable, Mapping
from typing import Any, Protocol, TextIO, runtime_checkable

import msgspec

from vertebra import __version__
from vertebra._vertebra import AsyncGcpIdTokenCache
from vertebra.agent.core.awaitables import maybe_await
from vertebra.agent.core.validation import require_positive_finite, require_positive_int
from vertebra.agent.mcp.client import mcp_request_headers
from vertebra.agent.mcp.client.models import sse_events
from vertebra.agent.mcp.models import MCP_PROTOCOL_VERSION, MCP_SESSION_PROTOCOL_VERSION, SESSION_PROTOCOL_VERSIONS
from vertebra.agent.mcp.protocol import (
    CLIENT_CAPABILITIES_META,
    CLIENT_INFO_META,
    PROTOCOL_VERSION_META,
    MCPParameterHeaders,
    compile_mcp_parameter_headers,
    mcp_parameter_headers,
    stateless_request_meta,
)
from vertebra.agent.stdio import oversized_frame_error_bytes, read_bounded_text_line
from vertebra.utils.concurrency import CancelScope, TaskGroup, run_async, run_sync, shield_cleanup
from vertebra.utils.http_client import AsyncHttpClient, HttpClientError, HttpResponseStream
from vertebra.utils.serializers import decode_json, encode_json_bytes

__all__ = [
    "BridgeResponse",
    "BridgeTokenSource",
    "BridgeTransport",
    "IdTokenCachePort",
    "OidcTokenSource",
    "PooledBridgeTransport",
    "StaticTokenSource",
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
        return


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
    """BridgeTransport that keeps one native pooled HTTP client for a bridge session."""

    def __init__(self, *, client: AsyncHttpClient | None = None) -> None:
        """Use an injected client, or create one `AsyncHttpClient` on first use."""
        if client is not None and getattr(client, "follow_redirects", False):
            raise ValueError("MCP bridge requires an HTTP client that does not follow redirects")
        self._client = client
        self._long_read_client: AsyncHttpClient | None = None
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
        use_long_read = self._owns_client and _header_ci(headers, "mcp-method") == "tasks/result"
        client = self._long_read_http_client(timeout_s) if use_long_read else self._http_client(timeout_s)
        upper_method = method.upper()
        response = await client.stream(
            upper_method, url, headers=dict(headers), body=body if upper_method == "POST" else None
        )
        status = response.status
        resp_headers = dict(response.headers)
        if status < 400 and _streams_sse(upper_method, headers, _header_ci(resp_headers, "content-type") or ""):
            return BridgeResponse(status=status, headers=resp_headers, body=b"", stream=_ResponseByteStream(response))
        try:
            resp_bytes = await response.read()
        finally:
            response.close()
        return BridgeResponse(status=status, headers=resp_headers, body=resp_bytes)

    async def aclose(self) -> None:
        """Close the clients this transport created; an injected client stays open."""
        if not self._owns_client:
            return
        client, self._client = self._client, None
        long_read, self._long_read_client = self._long_read_client, None
        try:
            if client is not None:
                client.close()
        finally:
            if long_read is not None:
                long_read.close()

    def _http_client(self, timeout_s: float) -> AsyncHttpClient:
        if self._client is None:
            self._client = AsyncHttpClient(
                connect_timeout_s=timeout_s, read_timeout_s=timeout_s, follow_redirects=False
            )
        return self._client

    def _long_read_http_client(self, timeout_s: float) -> AsyncHttpClient:
        if self._long_read_client is None:
            self._long_read_client = AsyncHttpClient(
                connect_timeout_s=timeout_s, read_timeout_s=86_400.0, follow_redirects=False
            )
        return self._long_read_client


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
    validated_timeout = require_positive_finite(timeout_s, "timeout_s")
    validated_max_bytes = require_positive_int(max_message_bytes, "max_message_bytes")
    validated_reconnect = require_positive_finite(reconnect_base_delay_s, "reconnect_base_delay_s")
    if token_source is not None:
        resolved_source = token_source
    elif audience is not None:
        resolved_source = OidcTokenSource(audience)
    elif token_provider is not None:
        resolved_source = _CallableTokenSource(token_provider)
    else:
        resolved_source = StaticTokenSource(bearer_token or os.environ.get("VERTEBRA_MCP_TOKEN"))

    return run_async(
        _run_bridge_async(
            url=url,
            token_source=resolved_source,
            timeout_s=validated_timeout,
            max_message_bytes=validated_max_bytes,
            stdin=stdin,
            stdout=stdout,
            transport=transport,
            reconnect_base_delay_s=validated_reconnect,
        )
    )


_MAX_SSE_RECONNECTS = 5
_PRE_NEGOTIATION_HEADERLESS_METHODS = frozenset({"notifications/initialized"})
_TRANSPORT_ERRORS = (HttpClientError, OSError, RuntimeError)


class _CallableTokenSource:
    """Adapter wrapping a zero-argument token_provider callable."""

    def __init__(self, provider: Callable[[], Awaitable[str | None] | str | None]) -> None:
        self._provider = provider

    async def get_token(self) -> str | None:
        resolved = await maybe_await(self._provider())
        return str(resolved) if resolved else None

    def invalidate(self) -> None:
        return None


class _ResponseByteStream:
    """SSE byte stream that closes its native response when it ends or is closed."""

    def __init__(self, response: HttpResponseStream) -> None:
        self._response = response

    def __aiter__(self) -> AsyncIterator[bytes]:
        return self

    async def __anext__(self) -> bytes:
        try:
            chunk = await self._response.next_chunk()
        except BaseException:
            self._response.close()
            raise
        if chunk is None:
            self._response.close()
            raise StopAsyncIteration
        return chunk

    async def aclose(self) -> None:
        self._response.close()


class _StdioRelay:
    """Stateful stdio-to-HTTP MCP bridge session relay."""

    __slots__ = (
        "_active_posts",
        "_active_session_id",
        "_in_stream",
        "_max_message_bytes",
        "_negotiated_version",
        "_out_target",
        "_reconnect_base_delay_s",
        "_relay_scope",
        "_relay_started",
        "_supports_full_http",
        "_timeout_s",
        "_token_source",
        "_tool_headers",
        "_transport",
        "_url",
        "_write_lock",
    )

    def __init__(
        self,
        *,
        url: str,
        token_source: BridgeTokenSource,
        timeout_s: float,
        max_message_bytes: int,
        stdin: TextIO | AsyncIterable[bytes] | None,
        stdout: TextIO | Callable[[bytes], Awaitable[None]] | None,
        transport: BridgeTransport | Callable[..., Any],
        reconnect_base_delay_s: float,
    ) -> None:
        """Initialize session relay state for one stdio bridge lifetime."""
        self._url = url
        self._token_source = token_source
        self._timeout_s = timeout_s
        self._max_message_bytes = max_message_bytes
        self._in_stream: TextIO | AsyncIterable[bytes] = stdin if stdin is not None else sys.stdin
        self._out_target: TextIO | Callable[[bytes], Awaitable[None]] = stdout if stdout is not None else sys.stdout
        self._transport = transport
        self._supports_full_http = isinstance(transport, BridgeTransport)
        self._reconnect_base_delay_s = reconnect_base_delay_s
        self._write_lock = asyncio.Lock()
        self._active_session_id: str | None = None
        self._negotiated_version: str | None = None
        self._relay_started = False
        self._relay_scope: CancelScope | None = None
        self._active_posts: dict[str | int, CancelScope] = {}
        self._tool_headers: dict[str, MCPParameterHeaders] = {}

    async def run(self) -> int:
        """Relay frames between stdin/stdout and the remote MCP HTTP endpoint until EOF."""
        async with TaskGroup() as session_tg:
            if isinstance(self._in_stream, AsyncIterable):
                async for raw_bytes in self._in_stream:
                    await self._handle_input_line(bytes(raw_bytes).decode("utf-8", errors="replace"), session_tg)
            else:
                while True:
                    raw_line, truncated = await self._next_stdin_line()
                    if raw_line is None:
                        break
                    if truncated:
                        await self._emit_line(oversized_frame_error_bytes(self._max_message_bytes))
                        continue
                    await self._handle_input_line(raw_line, session_tg)

            if self._relay_scope is not None:
                self._relay_scope.cancel()
            for scope in self._active_posts.values():
                scope.cancel()

        await self._teardown_session()
        return 0

    async def _teardown_session(self) -> None:
        if not self._supports_full_http or self._active_session_id is None:
            return
        token = await maybe_await(self._token_source.get_token())
        delete_headers: dict[str, str] = {
            "Mcp-Session-Id": self._active_session_id,
            "MCP-Protocol-Version": self._negotiated_version or MCP_SESSION_PROTOCOL_VERSION,
        }
        if token:
            delete_headers["Authorization"] = f"Bearer {token}"
        with contextlib.suppress(*_TRANSPORT_ERRORS):
            await self._send_http("DELETE", delete_headers, b"")

    async def _next_stdin_line(self) -> tuple[str | None, bool]:
        if isinstance(self._in_stream, AsyncIterable):
            return None, False
        line, truncated = await run_sync(read_bounded_text_line, self._in_stream, self._max_message_bytes)
        if not line and not truncated:
            return None, False
        return line, truncated

    async def _emit_line(self, payload: bytes) -> None:
        text = payload.decode("utf-8", errors="replace").strip()
        if not text:
            return
        async with self._write_lock:
            if callable(self._out_target):
                await maybe_await(self._out_target(text.encode("utf-8")))
            else:
                self._out_target.write(f"{text}\n")
                self._out_target.flush()

    async def _send_http(self, method: str, headers: Mapping[str, str], body: bytes) -> BridgeResponse:
        if isinstance(self._transport, BridgeTransport):
            return await maybe_await(self._transport.request(method, self._url, headers, body, self._timeout_s))
        raw = await maybe_await(self._transport(self._url, dict(headers), body))
        return self._normalize_transport_response(raw)

    async def _send_with_auth_retry(
        self,
        *,
        method: str,
        payload: bytes,
        frame: Mapping[str, Any] | None,
        protocol_version: str | None,
        extra_headers: Mapping[str, str] | None = None,
    ) -> BridgeResponse:
        token = await maybe_await(self._token_source.get_token())
        request_fields: Mapping[str, Any] = frame if frame is not None else {}
        for attempt in range(2):
            headers = mcp_request_headers(
                request_fields,
                protocol_version=protocol_version,
                session_id=self._active_session_id,
                bearer_token=token,
            )
            if extra_headers:
                headers.update(extra_headers)
            if method.upper() == "GET":
                headers["Accept"] = "text/event-stream"
            resp = await self._send_http(method, headers, payload)
            if resp.status != 401 or attempt == 1:
                return resp
            await maybe_await(self._token_source.invalidate())
            token = await maybe_await(self._token_source.get_token())
        raise AssertionError("unreachable")

    async def _sse_relay_loop(self) -> None:
        last_event_id: str | None = None
        reconnect_attempts = 0
        async with CancelScope() as scope:
            self._relay_scope = scope
            while True:
                extra: dict[str, str] = {"Accept": "text/event-stream"}
                if last_event_id is not None:
                    extra["Last-Event-ID"] = last_event_id
                try:
                    resp = await self._send_with_auth_retry(
                        method="GET",
                        payload=b"",
                        frame=None,
                        protocol_version=self._negotiated_version or MCP_PROTOCOL_VERSION,
                        extra_headers=extra,
                    )
                except _TRANSPORT_ERRORS:
                    if reconnect_attempts >= _MAX_SSE_RECONNECTS:
                        return
                    await asyncio.sleep(self._reconnect_base_delay_s * (2**reconnect_attempts))
                    reconnect_attempts += 1
                    continue

                if resp.status in (404, 405):
                    return
                if resp.status == 401:
                    await self._emit_line(
                        self._build_jsonrpc_error_frame(None, -32001, "Bridge authentication failed (HTTP 401)")
                    )
                    return
                if resp.status >= 400:
                    if reconnect_attempts >= _MAX_SSE_RECONNECTS:
                        return
                    await asyncio.sleep(self._reconnect_base_delay_s * (2**reconnect_attempts))
                    reconnect_attempts += 1
                    continue

                try:
                    last_event_id, received_any = await self._consume_sse_stream(
                        resp,
                        last_event_id=last_event_id,
                        emit_payload=self._emit_line,
                        limit=self._max_message_bytes,
                    )
                except (*_TRANSPORT_ERRORS, ValueError):
                    received_any = False

                if received_any:
                    reconnect_attempts = 0
                if reconnect_attempts >= _MAX_SSE_RECONNECTS:
                    return
                await asyncio.sleep(self._reconnect_base_delay_s * (2**reconnect_attempts))
                reconnect_attempts += 1

    async def _emit_rpc_response(self, data: bytes, rpc_method: str | None, req_id: Any) -> None:
        if not data:
            return
        if len(data) > self._max_message_bytes:
            await self._emit_line(
                self._build_jsonrpc_error_frame(req_id, -32600, "MCP bridge response exceeded its size limit")
            )
            return
        try:
            frame = decode_json(data)
        except msgspec.DecodeError:
            await self._emit_line(self._build_jsonrpc_error_frame(req_id, -32600, "Invalid MCP response"))
            return
        if isinstance(frame, dict) and self._negotiated_version is None and "method" in frame and "id" in frame:
            await self._emit_line(
                self._build_jsonrpc_error_frame(req_id, -32600, "Unexpected stateless MCP server request")
            )
            return
        if rpc_method == "tools/list" and isinstance(frame, dict) and frame.get("id") == req_id:
            self._record_tool_headers(frame)
        await self._emit_line(encode_json_bytes(frame))

    def _record_tool_headers(self, frame: dict[str, Any]) -> None:
        result = frame.get("result")
        if not isinstance(result, dict) or not isinstance(tools := result.get("tools"), list):
            return
        valid = []
        for tool in tools:
            if not isinstance(tool, dict) or not isinstance(name := tool.get("name"), str):
                continue
            try:
                self._tool_headers[name] = compile_mcp_parameter_headers(tool.get("inputSchema") or {})
            except (ValueError, AttributeError):
                self._tool_headers.pop(name, None)
                continue
            valid.append(tool)
        result["tools"] = valid

    async def _relay_post(
        self,
        response: BridgeResponse,
        rpc_method: str | None,
        req_id: str | int,
        scope: CancelScope,
    ) -> None:
        async def emit(data: bytes) -> None:
            await self._emit_rpc_response(data, rpc_method, req_id)

        try:
            async with scope:
                await self._consume_sse_stream(
                    response,
                    last_event_id=None,
                    emit_payload=emit,
                    limit=self._max_message_bytes,
                )
        except ValueError:
            await self._emit_line(self._build_jsonrpc_error_frame(req_id, -32600, "Invalid MCP SSE response"))
        except _TRANSPORT_ERRORS as exc:
            await self._emit_line(
                self._build_jsonrpc_error_frame(req_id, -32603, f"MCP SSE response failed: {type(exc).__name__}")
            )
        finally:
            self._active_posts.pop(req_id, None)

    def _prepare_request(
        self,
        payload: bytes,
        frame: dict[str, Any] | None,
        method_name: str | None,
    ) -> tuple[bytes, str | None, dict[str, str]] | None:
        extra_headers: dict[str, str] = {}
        if method_name == "initialize":
            req_protocol_version: str | None = None
        elif method_name in _PRE_NEGOTIATION_HEADERLESS_METHODS and self._negotiated_version is None:
            req_protocol_version = None
        else:
            req_protocol_version = self._negotiated_version or MCP_PROTOCOL_VERSION
        is_session_or_init = (
            method_name == "initialize"
            or self._active_session_id is not None
            or (self._negotiated_version or "").startswith("2025-")
        )
        if frame is not None and method_name and is_session_or_init:
            params = frame.get("params")
            if isinstance(params, dict) and isinstance(meta := params.get("_meta"), dict):
                stateless_keys = (PROTOCOL_VERSION_META, CLIENT_INFO_META, CLIENT_CAPABILITIES_META)
                if any(key in meta for key in stateless_keys):
                    for key in stateless_keys:
                        meta.pop(key, None)
                    if not meta:
                        params.pop("_meta", None)
                    payload = encode_json_bytes(frame)
        elif frame is not None and method_name and req_protocol_version == MCP_PROTOCOL_VERSION:
            params = frame.setdefault("params", {})
            if isinstance(params, dict):
                if method_name == "notifications/cancelled":
                    request_id = params.get("requestId")
                    if isinstance(request_id, (str, int)) and request_id in self._active_posts:
                        self._active_posts[request_id].cancel()
                    return None
                meta = params.setdefault("_meta", {})
                if isinstance(meta, dict):
                    defaults = stateless_request_meta(client_info={"name": "vertebra-bridge", "version": __version__})
                    params["_meta"] = {**defaults, **meta}
                    version = params["_meta"].get(PROTOCOL_VERSION_META)
                    if isinstance(version, str):
                        req_protocol_version = version
                if method_name == "tools/call" and isinstance(name := params.get("name"), str):
                    extra_headers = mcp_parameter_headers(
                        self._tool_headers.get(name, ()), params.get("arguments") or {}
                    )
                payload = encode_json_bytes(frame)
        return payload, req_protocol_version, extra_headers

    def _handle_initialize_response(self, resp: BridgeResponse, session_tg: TaskGroup) -> None:
        detected_ver = self._extract_protocol_version(resp)
        if detected_ver in SESSION_PROTOCOL_VERSIONS:
            self._negotiated_version = detected_ver
            self._active_session_id = _header_ci(resp.headers, "mcp-session-id")
        if (
            self._supports_full_http
            and self._active_session_id is not None
            and not self._relay_started
            and (self._negotiated_version is None or self._negotiated_version in SESSION_PROTOCOL_VERSIONS)
        ):
            self._relay_started = True
            session_tg.start_soon(self._sse_relay_loop)

    async def _dispatch_response(
        self,
        resp: BridgeResponse,
        method_name: str | None,
        req_id: Any,
        session_tg: TaskGroup,
    ) -> None:
        if len(resp.body) > self._max_message_bytes:
            await self._emit_line(
                self._build_jsonrpc_error_frame(
                    None,
                    -32600,
                    f"Response exceeded max size of {self._max_message_bytes} bytes",
                )
            )
            return

        c_type = _header_ci(resp.headers, "content-type") or ""
        if "text/event-stream" in c_type:
            if resp.stream is not None and isinstance(req_id, (str, int)) and req_id not in self._active_posts:
                scope = CancelScope()
                self._active_posts[req_id] = scope
                session_tg.start_soon(self._relay_post, resp, method_name, req_id, scope)
            else:

                async def emit(data: bytes) -> None:
                    await self._emit_rpc_response(data, method_name, req_id)

                try:
                    await self._consume_sse_stream(
                        resp,
                        last_event_id=None,
                        emit_payload=emit,
                        limit=self._max_message_bytes,
                    )
                except ValueError:
                    await self._emit_line(self._build_jsonrpc_error_frame(req_id, -32600, "Invalid MCP SSE response"))
        else:
            await self._emit_rpc_response(resp.body, method_name, req_id)

    async def _relay_async_post(
        self,
        payload: bytes,
        frame: dict[str, Any] | None,
        req_protocol_version: str | None,
        extra_headers: dict[str, str],
        method_name: str,
        req_id: str | int,
        scope: CancelScope,
        session_tg: TaskGroup,
    ) -> None:
        try:
            async with scope:
                if scope.cancel_called:
                    return
                resp = await self._send_with_auth_retry(
                    method="POST",
                    payload=payload,
                    frame=frame,
                    protocol_version=req_protocol_version,
                    extra_headers=extra_headers,
                )
                if resp.status == 401:
                    await self._emit_line(
                        self._build_jsonrpc_error_frame(req_id, -32001, "Bridge authentication failed (HTTP 401)")
                    )
                    return
                await self._dispatch_response(resp, method_name, req_id, session_tg)
        except ValueError:
            await self._emit_line(self._build_jsonrpc_error_frame(req_id, -32600, "Invalid MCP SSE response"))
        except _TRANSPORT_ERRORS as exc:
            await self._emit_line(
                self._build_jsonrpc_error_frame(req_id, -32603, f"MCP request failed: {type(exc).__name__}")
            )
        finally:
            self._active_posts.pop(req_id, None)

    async def _handle_input_line(self, raw_text: str, session_tg: TaskGroup) -> None:
        stripped = raw_text.strip()
        if not stripped:
            return
        payload = stripped.encode("utf-8")

        if len(payload) > self._max_message_bytes:
            await self._emit_line(
                self._build_jsonrpc_error_frame(
                    None,
                    -32600,
                    f"Message exceeded max size of {self._max_message_bytes} bytes",
                )
            )
            return

        try:
            decoded = decode_json(payload)
        except msgspec.DecodeError:
            decoded = None
        frame: dict[str, Any] | None = decoded if isinstance(decoded, dict) else None
        method = frame.get("method") if frame is not None else None
        method_name = method if isinstance(method, str) else None
        req_id = frame.get("id") if frame is not None else None

        prepared = self._prepare_request(payload, frame, method_name)
        if prepared is None:
            return
        payload, req_protocol_version, extra_headers = prepared

        if (
            method_name == "tasks/result"
            and isinstance(req_id, (str, int))
            and not isinstance(req_id, bool)
            and req_id not in self._active_posts
        ):
            scope = CancelScope()
            self._active_posts[req_id] = scope
            session_tg.start_soon(
                self._relay_async_post,
                payload,
                frame,
                req_protocol_version,
                extra_headers,
                method_name,
                req_id,
                scope,
                session_tg,
            )
            return

        resp = await self._send_with_auth_retry(
            method="POST",
            payload=payload,
            frame=frame,
            protocol_version=req_protocol_version,
            extra_headers=extra_headers,
        )
        if resp.status == 401:
            await self._emit_line(
                self._build_jsonrpc_error_frame(req_id, -32001, "Bridge authentication failed (HTTP 401)")
            )
            return

        if method_name == "initialize" and resp.status < 400:
            self._handle_initialize_response(resp, session_tg)

        await self._dispatch_response(resp, method_name, req_id, session_tg)

    @classmethod
    async def _consume_sse_stream(
        cls,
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
            async for line in cls._iter_lines(cls._iter_response_bytes(resp), limit):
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
                await shield_cleanup(closer())

        return current_id, received_any

    @staticmethod
    async def _iter_response_bytes(response: BridgeResponse) -> AsyncIterator[bytes]:
        stream = response.stream
        if isinstance(stream, AsyncIterable):
            async for chunk in stream:
                yield bytes(chunk)
        elif stream is not None:
            for chunk in stream:
                yield bytes(chunk)
        elif response.body:
            yield response.body

    @staticmethod
    async def _iter_lines(chunks: AsyncIterator[bytes], limit: int) -> AsyncIterator[str]:
        """Decode UTF-8 lines split on CR, LF, or CRLF, rejecting a line longer than `limit` while it arrives."""
        pending = bytearray()
        skip_lf = False
        first = True
        async for chunk in chunks:
            start = 1 if skip_lf and chunk[:1] == b"\n" else 0
            skip_lf = False
            index = start
            while index < len(chunk):
                byte = chunk[index]
                if byte in (10, 13):
                    pending.extend(chunk[start:index])
                    line = pending.decode("utf-8-sig" if first else "utf-8", errors="replace")
                    first = False
                    pending.clear()
                    yield line
                    if byte == 13:
                        if index + 1 == len(chunk):
                            skip_lf = True
                        elif chunk[index + 1] == 10:
                            index += 1
                    start = index + 1
                index += 1
            pending.extend(chunk[start:])
            if len(pending) > limit:
                raise ValueError("MCP SSE event exceeds the bridge size limit")
        if pending:
            yield pending.decode("utf-8-sig" if first else "utf-8", errors="replace")

    @staticmethod
    def _normalize_transport_response(raw: Any) -> BridgeResponse:
        if isinstance(raw, BridgeResponse):
            return raw
        if isinstance(raw, tuple):
            status, headers, body = raw
            return BridgeResponse(status=int(status), headers=dict(headers), body=bytes(body))
        return BridgeResponse(status=200, headers={}, body=bytes(raw))

    @staticmethod
    def _extract_protocol_version(resp: BridgeResponse) -> str | None:
        header_ver = _header_ci(resp.headers, "mcp-protocol-version")
        if header_ver:
            return header_ver
        if resp.body:
            try:
                events = (
                    [data for _, data in sse_events(resp.body, flush_at_end=True)]
                    if "text/event-stream" in (_header_ci(resp.headers, "content-type") or "")
                    else []
                )
                decoded = decode_json(events[-1] if events else resp.body)
            except msgspec.DecodeError:
                decoded = None
            if isinstance(decoded, Mapping):
                result = decoded.get("result")
                if isinstance(result, Mapping):
                    proto = result.get("protocolVersion")
                    if isinstance(proto, str) and proto:
                        return proto
        return None

    @staticmethod
    def _build_jsonrpc_error_frame(req_id: Any, code: int, message: str) -> bytes:
        return encode_json_bytes(
            {
                "jsonrpc": "2.0",
                "id": req_id,
                "error": {"code": code, "message": message},
            }
        )


def _streams_sse(upper_method: str, headers: Mapping[str, str], content_type: str) -> bool:
    """Return whether a response to this request is relayed as an incremental SSE stream."""
    return (
        (upper_method == "GET" or _header_ci(headers, "mcp-method") != "initialize")
        and "text/event-stream" in (_header_ci(headers, "accept") or "").lower()
        and "text/event-stream" in content_type
    )


def _header_ci(headers: Mapping[str, str], target: str) -> str | None:
    lower_target = target.lower()
    for key, value in headers.items():
        if key.lower() == lower_target:
            return value
    return None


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
        transport if transport is not None else PooledBridgeTransport()
    )
    try:
        return await _StdioRelay(
            url=url,
            token_source=token_source,
            timeout_s=timeout_s,
            max_message_bytes=max_message_bytes,
            stdin=stdin,
            stdout=stdout,
            transport=resolved_transport,
            reconnect_base_delay_s=reconnect_base_delay_s,
        ).run()
    finally:
        if transport is None and isinstance(resolved_transport, PooledBridgeTransport):
            await shield_cleanup(resolved_transport.aclose())
