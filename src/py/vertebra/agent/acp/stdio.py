"""Standard input/output (stdio) transport and server runner for Agent Client Protocol (ACP)."""

from __future__ import annotations

import sys
import uuid
from collections.abc import AsyncIterable, AsyncIterator, Awaitable, Callable
from typing import TYPE_CHECKING, Any

import anyio.to_thread

from vertebra.agent.core._validation import require_positive_int
from vertebra.agent.core.context import AgentContext

if TYPE_CHECKING:
    from vertebra.agent.acp.service import ACPService

__all__ = (
    "StdioACPTransport",
    "run_acp_stdio_server",
)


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
            raw_line, truncated = await anyio.to_thread.run_sync(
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
    service: ACPService,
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
        await service._cleanup_connection_sessions(connection)
    return 0


def _read_bounded_binary_line(stream: Any, max_bytes: int) -> tuple[bytes, bool]:
    limit = max_bytes + 1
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

    await anyio.to_thread.run_sync(_write)
