"""Unified stdio bridge command for remote MCP (HTTP/SSE) and ACP (WebSocket) endpoints."""

from __future__ import annotations

import sys
from collections.abc import Awaitable, Callable
from typing import Any, TextIO

import click

from vertebra.agent.mcp.stdio_bridge import run_stdio_http_bridge
from vertebra.agent.stdio import is_acp_initialize_frame
from vertebra.utils.module_loader import import_optional

__all__ = (
    "bridge",
    "run_stdio_bridge",
)


@click.command("bridge")
@click.argument("url")
@click.option("--token", "bearer_token", default=None, help="Bearer / OAuth2 / OIDC access token")
@click.option("--audience", default=None, help="Target OIDC audience URL for AsyncGcpIdTokenCache")
@click.option("--timeout", "timeout_s", type=float, default=30.0, help="Per-request timeout in seconds")
def bridge(url: str, bearer_token: str | None, audience: str | None, timeout_s: float) -> None:
    """Bridge newline-delimited JSON-RPC 2.0 stdio to a remote MCP HTTP/SSE or ACP WebSocket URL."""
    if bearer_token is not None and audience is not None:
        msg = "Options '--token' and '--audience' are mutually exclusive."
        raise click.UsageError(msg)
    exit_code = run_stdio_bridge(
        url=url,
        bearer_token=bearer_token,
        audience=audience,
        timeout_s=timeout_s,
    )
    if exit_code != 0:
        sys.exit(exit_code)


def run_stdio_bridge(
    *,
    url: str,
    bearer_token: str | None = None,
    audience: str | None = None,
    timeout_s: float = 30.0,
    max_message_bytes: int = 4_194_304,
    stdin: TextIO | None = None,
    stdout: TextIO | Callable[[bytes], Awaitable[None]] | None = None,
    transport: Any = None,
) -> int:
    """Inspect the first JSON-RPC line from stdin and forward the stream to MCP or ACP."""
    in_stream = stdin if stdin is not None else sys.stdin
    first_line = _read_first_non_empty_text_line(in_stream)
    if first_line is None:
        return 0

    prefixed = _PrefixedTextStream(first_line, in_stream)
    if is_acp_initialize_frame(first_line.encode("utf-8")):
        acp_bridge = import_optional("vertebra.agent.acp.stdio_bridge")
        if acp_bridge is None:
            msg = "ACP stdio bridge is unavailable."
            raise click.ClickException(msg)
        return int(
            acp_bridge.run_acp_stdio_bridge(
                url=url,
                bearer_token=bearer_token,
                audience=audience,
                timeout_s=timeout_s,
                max_message_bytes=max_message_bytes,
                stdin=prefixed,
                stdout=stdout,
                transport=transport,
            )
        )

    kwargs: dict[str, Any] = {
        "url": url,
        "bearer_token": bearer_token,
        "timeout_s": timeout_s,
        "max_message_bytes": max_message_bytes,
        "stdin": prefixed,
        "stdout": stdout,
        "transport": transport,
    }
    if audience is not None:
        kwargs["audience"] = audience
    return run_stdio_http_bridge(**kwargs)


def _read_first_non_empty_text_line(stream: TextIO) -> str | None:
    while True:
        raw = stream.readline()
        if not raw:
            return None
        if raw.strip():
            return raw if raw.endswith("\n") else f"{raw}\n"


class _PrefixedTextStream:
    """Text stream wrapper that replays one already-read line before delegating to ``underlying``."""

    def __init__(self, first_line: str, underlying: TextIO) -> None:
        self._first_line: str | None = first_line
        self._underlying = underlying

    def readline(self, limit: int = -1) -> str:
        if self._first_line is not None:
            line = self._first_line
            self._first_line = None
            return line
        return self._underlying.readline(limit)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._underlying, name)
