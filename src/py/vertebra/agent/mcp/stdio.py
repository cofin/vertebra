"""Standard input/output (stdio) transport runner for MCP services.

This module provides run_stdio_server, dispatching newline-delimited JSON-RPC frames
incrementally and concurrently over standard I/O pipes with request cancellation and
session notification relay.
"""

import asyncio
import contextlib
import sys
import uuid
from collections.abc import AsyncIterable, AsyncIterator, Awaitable, Callable, Mapping
from typing import TYPE_CHECKING, Any, Protocol, cast

from vertebra.agent.core.awaitables import aclose_quietly
from vertebra.agent.core.context import AgentContext
from vertebra.agent.mcp.sse_text import sse_events
from vertebra.utils.concurrency import CancelScope, TaskGroup, checkpoint, run_sync
from vertebra.utils.serializers import decode_json, encode_json_bytes

if TYPE_CHECKING:
    from vertebra.agent.mcp.service import MCPCore

__all__ = [
    "run_stdio_server",
]


async def run_stdio_server(
    service: "MCPCore",
    *,
    stdin: AsyncIterable[bytes] | None = None,
    stdout: Callable[[bytes], Awaitable[None]] | None = None,
    max_message_bytes: int = 4_194_304,
    context: AgentContext | None = None,
) -> int:
    """Read newline-delimited JSON-RPC frames incrementally and dispatch concurrently."""
    service.require_python_streams()
    session_context = context if context is not None else AgentContext(session_id=f"stdio-{uuid.uuid4().hex}")
    write_fn = stdout if stdout is not None else _default_stdout_writer
    write_lock = asyncio.Lock()
    active_scopes: dict[tuple[type[str | int], str | int], CancelScope] = {}
    relay_started = False
    relay_scope: CancelScope | None = None
    created_session_id: str | None = None
    created_owner_id = service.caller_owner(session_context)

    async def _write_locked(payload: bytes) -> None:
        async with write_lock:
            await write_fn(payload)

    session_context.metadata["mcp_server_request_sender"] = _write_locked

    async def _relay_session_notifications(session_id: str, owner_id: str | None) -> None:
        nonlocal relay_scope
        stream = cast("AsyncIterator[bytes]", await service.open_session_stream(session_id, owner_id=owner_id))
        async with CancelScope() as scope:
            relay_scope = scope
            try:
                async for chunk in stream:
                    for _, frame in sse_events(chunk, flush_at_end=True):
                        if frame.strip():
                            await _write_locked(frame.encode("utf-8"))
            finally:
                await aclose_quietly(stream)

    async with TaskGroup() as session_tg:

        async def _dispatch_frame(line: bytes, decoded: Any) -> None:
            nonlocal relay_started, created_session_id, created_owner_id
            req_key = _extract_request_key(decoded)
            resp: bytes | None = None
            async with CancelScope() as scope:
                if req_key is not None:
                    active_scopes[req_key] = scope
                try:
                    resp = await service.handle_payload(line, session_context)
                finally:
                    if req_key is not None and active_scopes.get(req_key) is scope:
                        active_scopes.pop(req_key, None)

            if scope.cancelled_caught:
                return

            new_sid = session_context.metadata.get("mcp_created_session_id")
            if isinstance(new_sid, str) and new_sid and not relay_started:
                relay_started = True
                created_session_id = new_sid
                created_owner_id = service.caller_owner(session_context)
                session_tg.start_soon(_relay_session_notifications, created_session_id, created_owner_id)

            if resp is not None:
                await _write_locked(resp)

        async def _handle_line(raw_line: bytes) -> None:
            line = raw_line.strip()
            if not line:
                return
            if len(line) > max_message_bytes:
                err_resp = encode_json_bytes(
                    {
                        "jsonrpc": "2.0",
                        "id": None,
                        "error": {
                            "code": -32600,
                            "message": f"Message exceeded max size of {max_message_bytes} bytes",
                        },
                    }
                )
                await _write_locked(err_resp)
                return

            decoded: Any = None
            with contextlib.suppress(Exception):
                decoded = decode_json(line)

            if service.is_jsonrpc_response(decoded):
                service.submit_client_response(session_context.session_id, decoded, context=session_context)
                return

            cancelled_key = _extract_cancelled_key(decoded)
            if cancelled_key is not None:
                target_scope = active_scopes.get(cancelled_key)
                if target_scope is not None:
                    target_scope.cancel()
                return

            if isinstance(decoded, Mapping) and decoded.get("method") == "initialize":
                await _dispatch_frame(line, decoded)
                return

            request_tg.start_soon(_dispatch_frame, line, decoded)

        async with TaskGroup() as request_tg:
            if stdin is not None:
                async for raw_line in stdin:
                    await _handle_line(raw_line)
            else:
                while True:
                    raw_line, truncated = await run_sync(
                        _read_bounded_binary_line,
                        sys.stdin.buffer,
                        max_message_bytes,
                    )
                    if not raw_line and not truncated:
                        break
                    if truncated:
                        await _handle_line(b"x" * (max_message_bytes + 1))
                        continue
                    await _handle_line(raw_line)

        if relay_started and created_session_id is not None:
            await checkpoint()
            if relay_scope is not None:
                relay_scope.cancel()
            service.close_session_stream(created_session_id)
            await service.session_store.delete(created_session_id, created_owner_id)
        else:
            service.cancel_pending_server_requests(session_context.session_id, reason="Stdio transport closed")
        session_context.metadata.pop("mcp_server_request_sender", None)

    return 0


def _extract_request_key(decoded: Any) -> tuple[type[str] | type[int], str | int] | None:
    if isinstance(decoded, Mapping):
        req_id = decoded.get("id")
        if isinstance(req_id, (str, int)) and not isinstance(req_id, bool):
            return (type(req_id), req_id)
    return None


def _extract_cancelled_key(decoded: Any) -> tuple[type[str] | type[int], str | int] | None:
    if not isinstance(decoded, Mapping) or decoded.get("method") != "notifications/cancelled":
        return None
    params = decoded.get("params")
    if not isinstance(params, Mapping):
        return None
    req_id = params.get("requestId")
    if isinstance(req_id, (str, int)) and not isinstance(req_id, bool):
        return (type(req_id), req_id)
    return None


class _BinaryLineReader(Protocol):
    """Minimal readable binary stream supporting bounded ``readline``."""

    def readline(self, size: int = -1, /) -> bytes: ...


def _read_bounded_binary_line(stream: _BinaryLineReader, max_bytes: int) -> tuple[bytes, bool]:
    """Read one binary line capped at ``max_bytes + 2``, discarding any remainder to newline."""
    limit = max_bytes + 2
    chunk: bytes = stream.readline(limit)
    if not chunk:
        return b"", False
    if chunk.endswith(b"\n") or len(chunk) < limit:
        return chunk, len(chunk.strip()) > max_bytes
    while True:
        discard: bytes = stream.readline(65_536)
        if not discard or discard.endswith(b"\n"):
            break
    return chunk, True


async def _default_stdout_writer(data: bytes) -> None:
    def _write() -> None:
        sys.stdout.buffer.write(data)
        sys.stdout.buffer.write(b"\n")
        sys.stdout.buffer.flush()

    await run_sync(_write)
