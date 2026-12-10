"""Standard I/O to WebSocket bridge for remote Agent Client Protocol (ACP) deployments."""

from __future__ import annotations

import logging
import os
import sys
from collections.abc import AsyncIterable, Awaitable, Callable, Mapping
from typing import Any, TextIO

import anyio
import anyio.abc
import anyio.to_thread
import msgspec

from vertebra.agent.acp.client import WebSocketACPTransport
from vertebra.agent.acp.connection import ACPTransport
from vertebra.agent.core._async import maybe_await
from vertebra.agent.core._validation import require_positive_finite, require_positive_int
from vertebra.agent.mcp.stdio_bridge import BridgeTokenSource, OidcTokenSource, StaticTokenSource
from vertebra.utils.serializers import decode_json, encode_json_bytes

__all__ = (
    "run_acp_stdio_bridge",
    "run_acp_stdio_bridge_async",
)

logger = logging.getLogger(__name__)

type _RequestIdKey = tuple[type[str] | type[int], str | int]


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

    return anyio.run(
        lambda: run_acp_stdio_bridge_async(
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
    write_lock = anyio.Lock()
    pending_ids: set[_RequestIdKey] = set()
    stdin_eof = False
    drained_event = anyio.Event()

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
        await emit_stdout(
            encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": None,
                    "error": {
                        "code": -32600,
                        "message": f"Message exceeded max size of {max_message_bytes} bytes",
                    },
                }
            )
        )

    async def forward_line(line: bytes) -> None:
        req_key = _extract_request_key(line)
        if req_key is not None:
            pending_ids.add(req_key)
        try:
            await remote.send(line)
        except BaseException:
            if req_key is not None:
                pending_ids.discard(req_key)
            raise

    async def pump_stdin(tg: anyio.abc.TaskGroup) -> None:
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
                    raw_line, truncated = await anyio.to_thread.run_sync(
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
                await maybe_await(close_send())
            else:
                if pending_ids and not tg.cancel_scope.cancel_called:
                    with anyio.move_on_after(drain_timeout_s):
                        await drained_event.wait()
                await remote.aclose()
                tg.cancel_scope.cancel()

    async def pump_remote(tg: anyio.abc.TaskGroup) -> None:
        try:
            async for frame in remote.receive():
                await emit_stdout(frame)
                resp_key = _extract_response_key(frame)
                if resp_key is not None and resp_key in pending_ids:
                    pending_ids.discard(resp_key)
                    if stdin_eof and not pending_ids:
                        drained_event.set()
        finally:
            tg.cancel_scope.cancel()

    try:
        async with anyio.create_task_group() as tg:
            tg.start_soon(pump_remote, tg)
            tg.start_soon(pump_stdin, tg)
    finally:
        with anyio.CancelScope(shield=True):
            try:
                await remote.aclose()
            except Exception:
                logger.debug("ACP stdio bridge remote close raised during cleanup", exc_info=True)
    return 0


def _read_bounded_text_line(stream: TextIO, max_bytes: int) -> tuple[str, bool]:
    limit = max_bytes + 1
    chunk = stream.readline(limit)
    if not chunk:
        return "", False
    if chunk.endswith("\n") or len(chunk) < limit:
        return chunk, len(chunk.strip().encode("utf-8")) > max_bytes
    while True:
        discard = stream.readline(65_536)
        if not discard or discard.endswith("\n"):
            break
    return chunk, True


def _normalize_id(raw_id: Any) -> _RequestIdKey | None:
    if isinstance(raw_id, (str, int)) and not isinstance(raw_id, bool):
        return (type(raw_id), raw_id)
    return None


def _extract_request_key(frame: bytes) -> _RequestIdKey | None:
    try:
        decoded = decode_json(frame)
    except (msgspec.DecodeError, ValueError):
        return None
    if isinstance(decoded, Mapping) and "method" in decoded and "id" in decoded:
        return _normalize_id(decoded.get("id"))
    return None


def _extract_response_key(frame: bytes) -> _RequestIdKey | None:
    try:
        decoded = decode_json(frame)
    except (msgspec.DecodeError, ValueError):
        return None
    if isinstance(decoded, Mapping) and "method" not in decoded and ("result" in decoded or "error" in decoded):
        return _normalize_id(decoded.get("id"))
    return None
