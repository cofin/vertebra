"""Standard I/O transport, server runner, and WebSocket bridge for Agent Client Protocol (ACP)."""

import asyncio
import logging
import os
import sys
import uuid
from collections.abc import AsyncIterable, AsyncIterator, Awaitable, Callable, Mapping
from typing import TYPE_CHECKING, TextIO

import msgspec

from vertebra.agent.acp.client import WebSocketACPTransport
from vertebra.agent.acp.connection import ACPTransport
from vertebra.agent.core.awaitables import maybe_await
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.validation import require_positive_finite, require_positive_int
from vertebra.agent.mcp.stdio_bridge import BridgeTokenSource, OidcTokenSource, StaticTokenSource
from vertebra.agent.stdio import (
    RequestIdKey,
    _default_stdout_writer,
    _extract_request_key,
    _normalize_request_id,
    _oversized_frame_error_bytes,
    _read_bounded_binary_line,
    _read_bounded_text_line,
)
from vertebra.utils.concurrency import TaskGroup, move_on_after, run_async, run_sync, shield_cleanup
from vertebra.utils.serializers import decode_json

if TYPE_CHECKING:
    from vertebra.agent.acp.service import ACPService

__all__ = (
    "StdioACPTransport",
    "run_acp_stdio_bridge",
    "run_acp_stdio_bridge_async",
    "run_acp_stdio_server",
)

logger = logging.getLogger(__name__)


class StdioACPTransport:
    """Newline-delimited JSON-RPC 2.0 ``ACPTransport`` over stdin/stdout pipes."""

    def __init__(
        self,
        *,
        stdin: AsyncIterable[bytes] | None = None,
        stdout: Callable[[bytes], Awaitable[None]] | None = None,
        max_message_bytes: int = 4_194_304,
    ) -> None:
        self._stdin = stdin
        self._stdout = stdout if stdout is not None else _default_stdout_writer
        self._max_message_bytes = require_positive_int(max_message_bytes, "max_message_bytes")
        self._closed = False

    @property
    def is_disconnected(self) -> bool:
        """Return True once the stdio transport has been explicitly closed."""
        return self._closed

    async def send(self, payload: bytes) -> None:
        """Write one newline-terminated JSON-RPC frame to stdout."""
        if self._closed:
            return
        await self._stdout(payload)

    async def receive(self) -> AsyncIterator[bytes]:
        """Yield newline-delimited frames from stdin until EOF."""
        if self._stdin is not None:
            async for raw_line in self._stdin:
                if self._closed:
                    break
                yield bytes(raw_line)
            return

        while not self._closed:
            raw_line, truncated = await run_sync(
                _read_bounded_binary_line,
                sys.stdin.buffer,
                self._max_message_bytes,
            )
            if not raw_line and not truncated:
                break
            if truncated:
                yield b"x" * (self._max_message_bytes + 1)
                continue
            yield raw_line

    async def aclose(self) -> None:
        """Mark the stdio transport closed."""
        self._closed = True


async def run_acp_stdio_server(
    service: "ACPService",
    *,
    stdin: AsyncIterable[bytes] | None = None,
    stdout: Callable[[bytes], Awaitable[None]] | None = None,
    max_message_bytes: int | None = None,
    context: AgentContext | None = None,
) -> int:
    """Serve ``service`` over newline-delimited JSON-RPC 2.0 on stdin/stdout."""
    effective_max_bytes = (
        require_positive_int(max_message_bytes, "max_message_bytes")
        if max_message_bytes is not None
        else service.config.max_message_bytes
    )
    transport = StdioACPTransport(stdin=stdin, stdout=stdout, max_message_bytes=effective_max_bytes)
    session_context = context if context is not None else AgentContext(session_id=f"acp-stdio-{uuid.uuid4().hex}")
    connection = service.build_connection(transport, context=session_context)
    connection._max_message_bytes = effective_max_bytes
    try:
        await connection.run()
    finally:
        await shield_cleanup(service._cleanup_connection_sessions(connection))
    return 0


def run_acp_stdio_bridge(
    *,
    url: str,
    bearer_token: str | None = None,
    token_source: BridgeTokenSource | None = None,
    audience: str | None = None,
    timeout_s: float = 30.0,
    drain_timeout_s: float | None = None,
    max_message_bytes: int = 4_194_304,
    stdin: TextIO | AsyncIterable[bytes] | None = None,
    stdout: TextIO | Callable[[bytes], Awaitable[None]] | None = None,
    transport: ACPTransport | None = None,
) -> int:
    """Bridge newline-delimited JSON-RPC 2.0 on stdin/stdout to a remote ACP WebSocket URL."""
    validated_timeout = require_positive_finite(timeout_s, "timeout_s")
    validated_drain = (
        require_positive_finite(drain_timeout_s, "drain_timeout_s")
        if drain_timeout_s is not None
        else validated_timeout
    )
    validated_max_bytes = require_positive_int(max_message_bytes, "max_message_bytes")
    if token_source is not None:
        resolved_source = token_source
    elif audience is not None:
        resolved_source = OidcTokenSource(audience)
    else:
        resolved_source = StaticTokenSource(bearer_token or os.environ.get("VERTEBRA_ACP_TOKEN"))

    return run_async(
        run_acp_stdio_bridge_async(
            url=url,
            bearer_token=bearer_token,
            token_source=resolved_source,
            audience=audience,
            timeout_s=validated_timeout,
            drain_timeout_s=validated_drain,
            max_message_bytes=validated_max_bytes,
            stdin=stdin,
            stdout=stdout,
            transport=transport,
        )
    )


async def run_acp_stdio_bridge_async(
    *,
    url: str,
    bearer_token: str | None = None,
    token_source: BridgeTokenSource | None = None,
    audience: str | None = None,
    timeout_s: float = 30.0,
    drain_timeout_s: float | None = None,
    max_message_bytes: int = 4_194_304,
    stdin: TextIO | AsyncIterable[bytes] | None = None,
    stdout: TextIO | Callable[[bytes], Awaitable[None]] | None = None,
    transport: ACPTransport | None = None,
) -> int:
    """Async entry point bridging newline-delimited JSON-RPC 2.0 on stdin/stdout to an ACP transport."""
    validated_timeout = require_positive_finite(timeout_s, "timeout_s")
    validated_drain = (
        require_positive_finite(drain_timeout_s, "drain_timeout_s")
        if drain_timeout_s is not None
        else validated_timeout
    )
    validated_max_bytes = require_positive_int(max_message_bytes, "max_message_bytes")
    if token_source is not None:
        resolved_source = token_source
    elif audience is not None:
        resolved_source = OidcTokenSource(audience)
    else:
        resolved_source = StaticTokenSource(bearer_token or os.environ.get("VERTEBRA_ACP_TOKEN"))
    return await _run_acp_bridge_async(
        url=url,
        token_source=resolved_source,
        timeout_s=validated_timeout,
        drain_timeout_s=validated_drain,
        max_message_bytes=validated_max_bytes,
        stdin=stdin,
        stdout=stdout,
        transport=transport,
    )


async def _run_acp_bridge_async(
    *,
    url: str,
    token_source: BridgeTokenSource,
    timeout_s: float,
    drain_timeout_s: float,
    max_message_bytes: int,
    stdin: TextIO | AsyncIterable[bytes] | None,
    stdout: TextIO | Callable[[bytes], Awaitable[None]] | None,
    transport: ACPTransport | None,
) -> int:
    token = await maybe_await(token_source.get_token())
    remote: ACPTransport = (
        transport
        if transport is not None
        else WebSocketACPTransport(
            url,
            bearer_token=token,
            open_timeout_s=timeout_s,
            max_message_bytes=max_message_bytes,
        )
    )
    in_stream: TextIO | AsyncIterable[bytes] = stdin if stdin is not None else sys.stdin
    out_target: TextIO | Callable[[bytes], Awaitable[None]] = stdout if stdout is not None else sys.stdout
    write_lock = asyncio.Lock()
    pending_ids: set[RequestIdKey] = set()
    stdin_eof = False
    drained_event = asyncio.Event()

    async def emit_stdout(payload: bytes) -> None:
        text = payload.decode("utf-8", errors="replace").strip()
        if not text:
            return
        async with write_lock:
            if callable(out_target):
                await maybe_await(out_target(text.encode("utf-8")))
            else:
                out_target.write(f"{text}\n")
                out_target.flush()

    async def emit_oversized_error() -> None:
        await emit_stdout(_oversized_frame_error_bytes(max_message_bytes))

    async def forward_line(line: bytes) -> None:
        req_key = _extract_bridge_request_key(line)
        if req_key is not None:
            pending_ids.add(req_key)
        try:
            await remote.send(line)
        except BaseException:
            if req_key is not None:
                pending_ids.discard(req_key)
            raise

    async def pump_stdin(tg: TaskGroup) -> None:
        nonlocal stdin_eof
        try:
            if isinstance(in_stream, AsyncIterable):
                async for raw_bytes in in_stream:
                    line = bytes(raw_bytes).strip()
                    if not line:
                        continue
                    if len(line) > max_message_bytes:
                        await emit_oversized_error()
                        continue
                    await forward_line(line)
            else:
                while True:
                    raw_line, truncated = await run_sync(
                        _read_bounded_text_line,
                        in_stream,
                        max_message_bytes,
                    )
                    if not raw_line and not truncated:
                        break
                    if truncated:
                        await emit_oversized_error()
                        continue
                    line = raw_line.strip().encode("utf-8")
                    if not line:
                        continue
                    if len(line) > max_message_bytes:
                        await emit_oversized_error()
                        continue
                    await forward_line(line)
        finally:
            stdin_eof = True
            close_send = getattr(remote, "close_send", None)
            if callable(close_send):
                await shield_cleanup(maybe_await(close_send()))
            else:
                if pending_ids and not tg.cancel_called:
                    async with move_on_after(drain_timeout_s):
                        await drained_event.wait()
                await shield_cleanup(remote.aclose())
                tg.cancel()

    async def pump_remote(tg: TaskGroup) -> None:
        try:
            async for frame in remote.receive():
                await emit_stdout(frame)
                resp_key = _extract_response_key(frame)
                if resp_key is not None and resp_key in pending_ids:
                    pending_ids.discard(resp_key)
                    if stdin_eof and not pending_ids:
                        drained_event.set()
        finally:
            tg.cancel()

    try:
        async with TaskGroup() as tg:
            tg.start_soon(pump_remote, tg)
            tg.start_soon(pump_stdin, tg)
    finally:

        async def _close_remote() -> None:
            try:
                await remote.aclose()
            except Exception:
                logger.debug("ACP stdio bridge remote close raised during cleanup", exc_info=True)

        await shield_cleanup(_close_remote())
    return 0


def _extract_bridge_request_key(frame: bytes) -> RequestIdKey | None:
    try:
        decoded = decode_json(frame)
    except (msgspec.DecodeError, ValueError):
        return None
    if isinstance(decoded, Mapping) and "method" in decoded:
        return _extract_request_key(decoded)
    return None


def _extract_response_key(frame: bytes) -> RequestIdKey | None:
    try:
        decoded = decode_json(frame)
    except (msgspec.DecodeError, ValueError):
        return None
    if isinstance(decoded, Mapping) and "method" not in decoded and ("result" in decoded or "error" in decoded):
        return _normalize_request_id(decoded.get("id"))
    return None
