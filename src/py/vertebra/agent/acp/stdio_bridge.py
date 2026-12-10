"""Standard I/O to WebSocket bridge for remote Agent Client Protocol (ACP) deployments."""

from __future__ import annotations

import contextlib
import os
import sys
from collections.abc import AsyncIterable, Awaitable, Callable
from typing import TextIO

import anyio
import anyio.to_thread

from vertebra.agent.acp.client import WebSocketACPTransport
from vertebra.agent.acp.connection import ACPTransport
from vertebra.agent.core._async import maybe_await
from vertebra.agent.core._validation import require_positive_finite, require_positive_int
from vertebra.agent.mcp.stdio_bridge import BridgeTokenSource, OidcTokenSource, StaticTokenSource
from vertebra.utils.serializers import encode_json_bytes

__all__ = (
    "run_acp_stdio_bridge",
    "run_acp_stdio_bridge_async",
)


def run_acp_stdio_bridge(
    *,
    url: str,
    bearer_token: str | None = None,
    token_source: BridgeTokenSource | None = None,
    audience: str | None = None,
    timeout_s: float = 30.0,
    max_message_bytes: int = 4_194_304,
    stdin: TextIO | AsyncIterable[bytes] | None = None,
    stdout: TextIO | Callable[[bytes], Awaitable[None]] | None = None,
    transport: ACPTransport | None = None,
) -> int:
    """Bridge newline-delimited JSON-RPC 2.0 on stdin/stdout to a remote ACP WebSocket URL."""
    validated_timeout = require_positive_finite(timeout_s, "timeout_s")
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
    max_message_bytes: int = 4_194_304,
    stdin: TextIO | AsyncIterable[bytes] | None = None,
    stdout: TextIO | Callable[[bytes], Awaitable[None]] | None = None,
    transport: ACPTransport | None = None,
) -> int:
    """Async entry point bridging newline-delimited JSON-RPC 2.0 on stdin/stdout to an ACP transport."""
    validated_timeout = require_positive_finite(timeout_s, "timeout_s")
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

    async def pump_stdin(tg: anyio.abc.TaskGroup) -> None:
        try:
            if isinstance(in_stream, AsyncIterable):
                async for raw_bytes in in_stream:
                    line = bytes(raw_bytes).strip()
                    if not line:
                        continue
                    if len(line) > max_message_bytes:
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
                        continue
                    await remote.send(line)
            else:
                while True:
                    raw_line = await anyio.to_thread.run_sync(in_stream.readline)
                    if not raw_line:
                        break
                    line = raw_line.strip().encode("utf-8")
                    if not line:
                        continue
                    if len(line) > max_message_bytes:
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
                        continue
                    await remote.send(line)
        finally:
            close_send = getattr(remote, "close_send", None)
            if callable(close_send):
                await maybe_await(close_send())
            else:
                await remote.aclose()
                tg.cancel_scope.cancel()

    async def pump_remote(tg: anyio.abc.TaskGroup) -> None:
        try:
            async for frame in remote.receive():
                await emit_stdout(frame)
        finally:
            tg.cancel_scope.cancel()

    try:
        async with anyio.create_task_group() as tg:
            tg.start_soon(pump_remote, tg)
            tg.start_soon(pump_stdin, tg)
    finally:
        with anyio.CancelScope(shield=True), contextlib.suppress(Exception):
            await remote.aclose()
    return 0
