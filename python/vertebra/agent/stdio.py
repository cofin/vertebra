"""Unified stdio runner dispatching ACP and MCP frames by inspecting the client's first frame."""

import asyncio
import contextlib
import io
import logging
import os
import sys
from collections import deque
from collections.abc import AsyncIterable, AsyncIterator, Awaitable, Callable, Mapping, Sequence
from typing import Any, Final, Protocol, TextIO, cast

import msgspec

from vertebra.agent.core.validation import require_positive_int
from vertebra.agent.services import AgentServices
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.concurrency import run_sync, shield_cleanup
from vertebra.utils.module_loader import ensure_module, import_module, import_optional
from vertebra.utils.serializers import decode_json, encode_json_bytes

type RequestIdKey = tuple[type[str | int], str | int]

_TRUNCATED: Final[object] = object()
_logger = logging.getLogger(__name__)

DEFAULT_ENV_ALLOWLIST: tuple[str, ...] = (
    "PATH",
    "LANG",
    "LC_ALL",
    "LC_CTYPE",
    "TERM",
    "TZ",
    "TMPDIR",
    "TEMP",
    "TMP",
    "SYSTEMROOT",
)

__all__ = (
    "DEFAULT_ENV_ALLOWLIST",
    "RequestIdKey",
    "build_allowlisted_env",
    "drain_bounded_stderr",
    "is_acp_initialize_frame",
    "is_litestar_mcp_app",
    "run_agent_stdio",
    "terminate_subprocess",
)


def build_allowlisted_env(
    overrides: Mapping[str, str] | None = None,
    *,
    base_env: Mapping[str, str] | None = None,
    inherit_env: bool = False,
    allowlist: Sequence[str] = DEFAULT_ENV_ALLOWLIST,
) -> dict[str, str]:
    """Construct a child process environment from ``base_env``, full env, or ``allowlist``."""
    if base_env is not None:
        merged = dict(base_env)
    elif inherit_env:
        merged = os.environ.copy()
    else:
        merged = {key: value for key in allowlist if (value := os.environ.get(key)) is not None}
    if overrides is not None:
        merged.update({str(key): str(value) for key, value in overrides.items()})
    return merged


async def drain_bounded_stderr(
    stream: asyncio.StreamReader,
    chunks: deque[bytes],
    *,
    max_bytes: int = 65_536,
    read_size: int = 4096,
    log: logging.Logger | None = None,
    label: str = "Subprocess",
) -> None:
    """Drain ``stream`` into ``chunks``, retaining at most the trailing ``max_bytes``."""
    total_bytes = sum(len(chunk) for chunk in chunks)
    try:
        while True:
            chunk = await stream.read(read_size)
            if not chunk:
                break
            chunks.append(chunk)
            total_bytes += len(chunk)
            while total_bytes > max_bytes and chunks:
                dropped = chunks.popleft()
                total_bytes -= len(dropped)
    except OSError:
        (log or _logger).debug("%s stderr stream closed with OSError", label, exc_info=True)


async def terminate_subprocess(proc: asyncio.subprocess.Process, *, timeout_s: float) -> None:
    """Close stdin and terminate ``proc`` via SIGTERM with SIGKILL escalation after ``timeout_s``."""
    if proc.stdin is not None:
        with contextlib.suppress(OSError, RuntimeError):
            proc.stdin.close()
    if proc.returncode is None:
        with contextlib.suppress(ProcessLookupError):
            proc.terminate()
        try:
            await shield_cleanup(proc.wait(), timeout=timeout_s)
        except TimeoutError:
            with contextlib.suppress(ProcessLookupError):
                proc.kill()
            with contextlib.suppress(OSError, ProcessLookupError):
                await shield_cleanup(proc.wait())


def is_acp_initialize_frame(frame: bytes) -> bool:
    """Return True when ``frame`` is an ACP ``initialize`` request carrying an integer ``protocolVersion``."""
    try:
        decoded = decode_json(frame)
    except (msgspec.DecodeError, ValueError):
        return False
    if not isinstance(decoded, Mapping) or decoded.get("method") != "initialize":
        return False
    params = decoded.get("params")
    if not isinstance(params, Mapping):
        return False
    version = params.get("protocolVersion")
    return isinstance(version, int) and not isinstance(version, bool)


def is_litestar_mcp_app(target: Any) -> bool:
    """Return True when ``target`` is a Litestar application configured with ``LitestarMCP``."""
    if target is None:
        return False
    state = getattr(target, "state", None)
    if state is not None and hasattr(state, "get") and state.get("litestar_mcp_plugin") is not None:
        return True
    plugins = getattr(target, "plugins", ()) or ()
    return any(type(plugin).__module__.startswith("litestar_mcp") for plugin in plugins)


async def run_agent_stdio(
    app: Any,
    *,
    stdin: AsyncIterable[bytes] | None = None,
    stdout: Callable[[bytes], Awaitable[None]] | None = None,
    max_message_bytes: int = 4_194_304,
) -> int:
    """Inspect the client's first JSON-RPC frame and dispatch the stdio stream to ACP or MCP.

    Raises:
        ImproperConfigurationError: When ``app`` exposes neither an ACP nor an MCP service.
    """
    services = AgentServices.from_app(app)
    acp_service = services.acp if services is not None else None
    mcp_service = services.mcp if services is not None else None
    litestar_mcp = mcp_service is None and is_litestar_mcp_app(app)

    if acp_service is None and mcp_service is None and not litestar_mcp:
        msg = (
            "Application does not expose an ACP or MCP service. "
            "Configure AgentPluginConfig(acp=...) or AgentPluginConfig(mcp=...)."
        )
        raise ImproperConfigurationError(msg)

    validated_max_bytes = require_positive_int(max_message_bytes, "max_message_bytes")
    source_iter = _iter_input_lines(stdin, validated_max_bytes)
    first_line = await _read_first_non_empty_line(source_iter)
    if first_line is None:
        return 0

    write_fn = stdout if stdout is not None else default_stdout_writer
    if first_line is _TRUNCATED or not isinstance(first_line, bytes) or len(first_line) > validated_max_bytes:
        await _write_oversized_frame_error(write_fn, validated_max_bytes)
        return 1

    remaining_bytes = (
        _iter_bytes_lines(source_iter, validated_max_bytes)
        if stdin is None
        else cast("AsyncIterator[bytes]", source_iter)
    )

    if is_acp_initialize_frame(first_line):
        if acp_service is None:
            await _write_unsupported_protocol_error(write_fn, first_line, "ACP")
            return 1
        acp_stdio = import_optional("vertebra.agent.acp.stdio_bridge")
        if acp_stdio is None:
            await _write_unsupported_protocol_error(write_fn, first_line, "ACP")
            return 1
        chained = _prepend_frame(first_line, remaining_bytes)
        return int(
            await acp_stdio.run_acp_stdio_server(
                acp_service,
                stdin=chained,
                stdout=stdout,
                max_message_bytes=validated_max_bytes,
            )
        )

    if mcp_service is not None:
        mcp_stdio = import_module("vertebra.agent.mcp.stdio")
        chained = _prepend_frame(first_line, remaining_bytes)
        return int(
            await mcp_stdio.run_stdio_server(
                mcp_service,
                stdin=chained,
                stdout=stdout,
                max_message_bytes=validated_max_bytes,
            )
        )

    if litestar_mcp:
        litestar_stdio = ensure_module(
            "litestar_mcp.mcp.stdio",
            package="litestar-mcp",
            install_package="litestar-mcp>=0.22.0",
        )
        return int(await _run_litestar_mcp_with_first_frame(litestar_stdio, app, first_line, remaining_bytes, stdin))

    await _write_unsupported_protocol_error(write_fn, first_line, "MCP")
    return 1


async def _iter_input_lines(
    stdin: AsyncIterable[bytes] | None, max_message_bytes: int
) -> AsyncIterator[bytes | object]:
    if stdin is not None:
        async for raw_line in stdin:
            yield bytes(raw_line)
        return
    while True:
        raw_line, truncated = await run_sync(
            read_bounded_binary_line,
            sys.stdin.buffer,
            max_message_bytes,
        )
        if not raw_line and not truncated:
            break
        if truncated:
            yield _TRUNCATED
            continue
        yield raw_line


async def _iter_bytes_lines(lines: AsyncIterator[bytes | object], max_message_bytes: int) -> AsyncIterator[bytes]:
    async for item in lines:
        if item is _TRUNCATED or not isinstance(item, bytes):
            yield b"x" * (max_message_bytes + 1)
            continue
        yield item


class _BinaryLineReader(Protocol):
    """Minimal readable binary stream supporting bounded ``readline``."""

    def readline(self, size: int = -1, /) -> bytes: ...


def read_bounded_binary_line(stream: _BinaryLineReader, max_bytes: int) -> tuple[bytes, bool]:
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


def read_bounded_text_line(stream: TextIO, max_bytes: int) -> tuple[str, bool]:
    """Read one text line capped at ``max_bytes + 2``, discarding any remainder to newline."""
    limit = max_bytes + 2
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


def normalize_request_id(raw_id: Any) -> RequestIdKey | None:
    if isinstance(raw_id, (str, int)) and not isinstance(raw_id, bool):
        return (type(raw_id), raw_id)
    return None


def extract_request_key(decoded: Any) -> RequestIdKey | None:
    if isinstance(decoded, Mapping):
        return normalize_request_id(decoded.get("id"))
    return None


def oversized_frame_error_bytes(max_message_bytes: int) -> bytes:
    return encode_json_bytes(
        {
            "jsonrpc": "2.0",
            "id": None,
            "error": {
                "code": -32600,
                "message": f"Message exceeded max size of {max_message_bytes} bytes",
            },
        }
    )


async def _read_first_non_empty_line(lines: AsyncIterator[bytes | object]) -> bytes | object | None:
    async for raw_line in lines:
        if raw_line is _TRUNCATED or not isinstance(raw_line, bytes):
            return _TRUNCATED
        stripped = raw_line.strip()
        if stripped:
            return stripped
    return None


async def _prepend_frame(first_line: bytes, remaining: AsyncIterator[bytes]) -> AsyncIterator[bytes]:
    yield first_line
    async for raw_line in remaining:
        yield raw_line


async def _write_oversized_frame_error(
    write_fn: Callable[[bytes], Awaitable[None]],
    max_message_bytes: int,
) -> None:
    await write_fn(oversized_frame_error_bytes(max_message_bytes))


async def _write_unsupported_protocol_error(
    write_fn: Callable[[bytes], Awaitable[None]],
    first_line: bytes,
    protocol_name: str,
) -> None:
    req_id: Any = None
    with contextlib.suppress(msgspec.DecodeError, ValueError):
        decoded = decode_json(first_line)
        if isinstance(decoded, Mapping):
            req_id = decoded.get("id")
    payload = encode_json_bytes(
        {
            "jsonrpc": "2.0",
            "id": req_id,
            "error": {
                "code": -32601,
                "message": f"Application does not expose an {protocol_name} service",
            },
        }
    )
    await write_fn(payload)


async def _run_litestar_mcp_with_first_frame(
    litestar_stdio: Any,
    app: Any,
    first_line: bytes,
    remaining: AsyncIterator[bytes],
    original_stdin: AsyncIterable[bytes] | None,
) -> int:
    if original_stdin is not None:
        buffered_chunks = [
            first_line + b"\n",
            *[chunk if chunk.endswith(b"\n") else chunk + b"\n" async for chunk in remaining],
        ]
        fake_stdin = io.TextIOWrapper(io.BytesIO(b"".join(buffered_chunks)), encoding="utf-8")
        prev_stdin = sys.stdin
        sys.stdin = fake_stdin
        try:
            return int(await litestar_stdio.run_stdio(app))
        finally:
            sys.stdin = prev_stdin

    prefix_stream = _PrefixedBinaryStream(first_line + b"\n", sys.stdin.buffer)
    prev_stdin = sys.stdin
    sys.stdin = io.TextIOWrapper(cast("Any", prefix_stream), encoding="utf-8")
    try:
        return int(await litestar_stdio.run_stdio(app))
    finally:
        sys.stdin = prev_stdin


class _PrefixedBinaryStream(io.RawIOBase):
    """Binary stream prepending one already-read frame ahead of an underlying buffer."""

    def __init__(self, prefix: bytes, underlying: Any) -> None:
        self._prefix = memoryview(prefix)
        self._offset = 0
        self._underlying = underlying

    def readable(self) -> bool:
        return True

    def readinto(self, b: Any) -> int:
        remaining = len(self._prefix) - self._offset
        if remaining > 0:
            take = min(remaining, len(b))
            b[:take] = self._prefix[self._offset : self._offset + take]
            self._offset += take
            return take
        read1 = getattr(self._underlying, "read1", None)
        chunk = cast("bytes", read1(len(b))) if callable(read1) else cast("bytes", self._underlying.read(len(b)))
        if not chunk:
            return 0
        count = len(chunk)
        b[:count] = chunk
        return count


async def default_stdout_writer(data: bytes) -> None:
    def _write() -> None:
        sys.stdout.buffer.write(data)
        sys.stdout.buffer.write(b"\n")
        sys.stdout.buffer.flush()

    await run_sync(_write)
