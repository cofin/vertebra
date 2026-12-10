"""Standard input/output (stdio) transport and server runner for Agent Client Protocol (ACP)."""

from __future__ import annotations

import sys
import uuid
from collections.abc import AsyncIterable, AsyncIterator, Awaitable, Callable
from typing import TYPE_CHECKING

import anyio.to_thread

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
    ) -> None:
        self._stdin = stdin
        self._stdout = stdout if stdout is not None else _default_stdout_writer
        self._closed = False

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
            raw_line = await anyio.to_thread.run_sync(sys.stdin.buffer.readline)
            if not raw_line:
                break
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
    transport = StdioACPTransport(stdin=stdin, stdout=stdout)
    session_context = context if context is not None else AgentContext(session_id=f"acp-stdio-{uuid.uuid4().hex}")
    connection = service.build_connection(transport, context=session_context)
    if max_message_bytes is not None:
        connection._max_message_bytes = max_message_bytes
    try:
        await connection.run()
    finally:
        await service._cleanup_connection_sessions(connection)
    return 0


async def _default_stdout_writer(data: bytes) -> None:
    def _write() -> None:
        sys.stdout.buffer.write(data)
        sys.stdout.buffer.write(b"\n")
        sys.stdout.buffer.flush()

    await anyio.to_thread.run_sync(_write)
