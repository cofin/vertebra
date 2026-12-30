"""Python Agent Client Protocol (ACP) client over subprocess stdio, WebSocket, or custom transport."""

import asyncio
import contextlib
import logging
import os
from collections import deque
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from pathlib import Path
from typing import Any, Protocol, Self, cast, runtime_checkable

import msgspec

from vertebra.agent.acp.connection import ACPConnection, ACPProtocolError, ACPTransport
from vertebra.agent.acp.models import (
    ACP_PROTOCOL_VERSION,
    ACPClientCapabilities,
    ACPContentBlock,
    ACPFilesystemCapabilities,
    ACPImplementationInfo,
    ACPMCPServerConfig,
    ACPPermissionOutcome,
    ACPPermissionRequest,
    ACPSessionUpdate,
)
from vertebra.agent.core.awaitables import maybe_await
from vertebra.agent.core.validation import require_positive_int
from vertebra.utils.concurrency import run_sync, shield_cleanup
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import to_json_builtins

__all__ = (
    "ACPClient",
    "ACPFilesystemHandler",
    "ACPTerminalHandler",
    "ACPTransportClosedError",
    "SubprocessACPTransport",
    "WebSocketACPTransport",
    "WorkspaceFilesystemHandler",
)

logger = logging.getLogger(__name__)

type PermissionHandler = Callable[[ACPPermissionRequest], Awaitable[ACPPermissionOutcome] | ACPPermissionOutcome]
type UpdateCallback = Callable[[ACPSessionUpdate], Awaitable[None] | None]


class ACPTransportClosedError(RuntimeError):
    """Raised when an operation is attempted on a closed ACP transport."""


@runtime_checkable
class ACPFilesystemHandler(Protocol):
    """Client-side filesystem handler invoked by an ACP agent when explicitly enabled."""

    async def read_text_file(self, path: str, *, line: int | None = None, limit: int | None = None) -> str:
        """Read UTF-8 text from ``path`` within the permitted workspace."""
        ...

    async def write_text_file(self, path: str, content: str) -> None:
        """Write UTF-8 text to ``path`` within the permitted workspace."""
        ...


@runtime_checkable
class ACPTerminalHandler(Protocol):
    """Client-side terminal handler invoked by an ACP agent when explicitly enabled."""

    async def create(self, command: str, *, args: Sequence[str] = (), cwd: str | None = None) -> str:
        """Spawn a command in a managed terminal and return its terminal identifier."""
        ...

    async def output(self, terminal_id: str) -> dict[str, Any]:
        """Return captured output for ``terminal_id``."""
        ...

    async def wait_for_exit(self, terminal_id: str) -> dict[str, Any]:
        """Wait for ``terminal_id`` to exit and return its exit status dictionary."""
        ...

    async def kill(self, terminal_id: str) -> None:
        """Terminate ``terminal_id``."""
        ...

    async def release(self, terminal_id: str) -> None:
        """Release resources held by ``terminal_id``."""
        ...


class WorkspaceFilesystemHandler:
    """Workspace-jailed ``ACPFilesystemHandler`` rejecting traversal and symlink escapes outside ``root``."""

    def __init__(self, root: Path | str, *, allow_write: bool = False) -> None:
        self._root = Path(root).resolve(strict=True)
        self.allow_write = allow_write

    @property
    def root(self) -> Path:
        """Return the resolved canonical workspace root path."""
        return self._root

    async def read_text_file(self, path: str, *, line: int | None = None, limit: int | None = None) -> str:
        """Read UTF-8 text from a file strictly inside ``root``."""
        target = self._resolve_jailed_path(path, must_exist=True)
        text = await run_sync(target.read_text, "utf-8")
        if line is None and limit is None:
            return text
        lines = text.splitlines(keepends=True)
        start = max(0, (line - 1) if line is not None else 0)
        end = (start + limit) if limit is not None else None
        return "".join(lines[start:end])

    async def write_text_file(self, path: str, content: str) -> None:
        """Write UTF-8 text to a file strictly inside ``root`` when ``allow_write`` is enabled."""
        if not self.allow_write:
            raise ACPProtocolError(-32601, "WorkspaceFilesystemHandler is configured read-only")
        target = self._resolve_jailed_path(path, must_exist=False)
        await run_sync(self._write_text_sync, target, content)

    def _resolve_jailed_path(self, raw_path: str, *, must_exist: bool) -> Path:
        if not raw_path or "\x00" in raw_path:
            raise ACPProtocolError(-32602, "Invalid workspace path")
        candidate = Path(raw_path)
        joined = candidate if candidate.is_absolute() else (self._root / candidate)
        if must_exist:
            try:
                resolved = joined.resolve(strict=True)
            except FileNotFoundError as exc:
                raise ACPProtocolError(-32002, f"File not found: {raw_path}") from exc
        else:
            parent_resolved = joined.parent.resolve(strict=False)
            if not _is_within_root(parent_resolved, self._root):
                raise ACPProtocolError(-32602, f"Path escapes workspace root: {raw_path}")
            if joined.is_symlink():
                target_resolved = joined.resolve(strict=False)
                if not _is_within_root(target_resolved, self._root):
                    raise ACPProtocolError(-32602, f"Symlink escapes workspace root: {raw_path}")
            resolved = parent_resolved / joined.name

        if not _is_within_root(resolved, self._root):
            raise ACPProtocolError(-32602, f"Path escapes workspace root: {raw_path}")
        return resolved

    @staticmethod
    def _write_text_sync(target: Path, content: str) -> None:
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")


class SubprocessACPTransport:
    """Subprocess stdio ``ACPTransport`` spawning an explicit argv tuple without a shell."""

    _STDERR_BUFFER_LIMIT = 65_536

    def __init__(
        self,
        command: Sequence[str],
        *,
        cwd: Path | str | None = None,
        env: Mapping[str, str] | None = None,
        shutdown_timeout_s: float = 5.0,
        max_message_bytes: int = 4_194_304,
        capture_stderr: bool = False,
    ) -> None:
        if not command:
            msg = "SubprocessACPTransport requires a non-empty command sequence"
            raise ValueError(msg)
        self._command = tuple(str(arg) for arg in command)
        self._cwd = str(cwd) if cwd is not None else None
        self._env = dict(env) if env is not None else None
        self._shutdown_timeout_s = shutdown_timeout_s
        self._max_message_bytes = require_positive_int(max_message_bytes, "max_message_bytes")
        self._capture_stderr = capture_stderr
        self._proc: asyncio.subprocess.Process | None = None
        self._stderr_chunks: deque[bytes] = deque()
        self._stderr_bytes = 0
        self._stderr_task: asyncio.Task[None] | None = None
        self._closed = False

    @property
    def is_disconnected(self) -> bool:
        """Return True once the transport is closed or the subprocess has exited."""
        return self._closed or (self._proc is not None and self._proc.returncode is not None)

    @property
    def stderr_output(self) -> bytes:
        """Return the bounded tail of captured subprocess stderr bytes."""
        return b"".join(self._stderr_chunks)

    async def start(self) -> None:
        """Spawn the child ACP agent process if not already running."""
        if self._closed:
            msg = "ACP transport is closed"
            raise ACPTransportClosedError(msg)
        if self._proc is not None:
            return
        resolved_env = os.environ.copy() if self._env is None else dict(self._env)
        stderr_target = asyncio.subprocess.PIPE if self._capture_stderr else None
        self._proc = await asyncio.create_subprocess_exec(
            *self._command,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=stderr_target,
            limit=self._max_message_bytes + 1,
            cwd=self._cwd,
            env=resolved_env,
        )
        if self._capture_stderr and self._proc.stderr is not None:
            self._stderr_task = asyncio.create_task(self._drain_stderr(self._proc.stderr))

    async def send(self, payload: bytes) -> None:
        """Write one newline-delimited JSON-RPC frame to the subprocess stdin."""
        if self._is_closed():
            msg = "ACP transport is closed"
            raise ACPTransportClosedError(msg)
        await self.start()
        if self._is_closed() or self._proc is None or self._proc.stdin is None:
            msg = "ACP transport is closed"
            raise ACPTransportClosedError(msg)
        self._proc.stdin.write(payload + b"\n")
        await self._proc.stdin.drain()

    async def receive(self) -> AsyncIterator[bytes]:
        """Yield newline-delimited frames from the subprocess stdout until EOF."""
        if self._is_closed():
            return
        await self.start()
        if self._proc is None or self._proc.stdout is None:
            msg = "ACP subprocess stdout pipe is not available"
            raise RuntimeError(msg)
        while not self._is_closed():
            line = await self._proc.stdout.readline()
            if not line:
                break
            yield line

    async def aclose(self) -> None:
        """Close stdin and terminate the subprocess cleanly (SIGTERM then SIGKILL)."""
        if self._closed:
            return
        self._closed = True
        proc, self._proc = self._proc, None
        stderr_task, self._stderr_task = self._stderr_task, None
        if proc is not None:
            if proc.stdin is not None:
                with contextlib.suppress(OSError, RuntimeError):
                    proc.stdin.close()
            if proc.returncode is None:
                with contextlib.suppress(ProcessLookupError):
                    proc.terminate()
                try:
                    await shield_cleanup(proc.wait(), timeout=self._shutdown_timeout_s)
                except TimeoutError:
                    with contextlib.suppress(ProcessLookupError):
                        proc.kill()
                    with contextlib.suppress(OSError, ProcessLookupError):
                        await shield_cleanup(proc.wait())
        if stderr_task is not None and not stderr_task.done():
            stderr_task.cancel()

            async def _drain_stderr_cleanup() -> None:
                try:
                    await stderr_task
                except asyncio.CancelledError:
                    pass
                except OSError:
                    logger.debug("Subprocess stderr drain ended with OSError during close", exc_info=True)

            await shield_cleanup(_drain_stderr_cleanup())

    def _is_closed(self) -> bool:
        return self._closed

    async def _drain_stderr(self, stream: asyncio.StreamReader) -> None:
        try:
            while True:
                chunk = await stream.read(4096)
                if not chunk:
                    break
                self._stderr_chunks.append(chunk)
                self._stderr_bytes += len(chunk)
                while self._stderr_bytes > self._STDERR_BUFFER_LIMIT and self._stderr_chunks:
                    dropped = self._stderr_chunks.popleft()
                    self._stderr_bytes -= len(dropped)
        except OSError:
            logger.debug("Subprocess stderr stream closed with OSError", exc_info=True)


class WebSocketACPTransport:
    """Outbound WebSocket ``ACPTransport`` backed by optional ``websockets`` extra."""

    def __init__(
        self,
        url: str,
        *,
        headers: Mapping[str, str] | None = None,
        bearer_token: str | None = None,
        open_timeout_s: float = 30.0,
        max_message_bytes: int = 4_194_304,
    ) -> None:
        self._url = url
        merged_headers = dict(headers or {})
        if bearer_token and "Authorization" not in merged_headers and "authorization" not in merged_headers:
            merged_headers["Authorization"] = f"Bearer {bearer_token}"
        self._headers = merged_headers
        self._open_timeout_s = open_timeout_s
        self._max_message_bytes = require_positive_int(max_message_bytes, "max_message_bytes")
        self._ws: Any = None
        self._closed = False
        self._disconnected = False

    @property
    def is_disconnected(self) -> bool:
        """Return True once the WebSocket has disconnected or been closed."""
        return self._closed or self._disconnected

    async def connect(self) -> None:
        """Establish the outbound WebSocket connection if not already open."""
        if self._closed:
            msg = "ACP transport is closed"
            raise ACPTransportClosedError(msg)
        if self._ws is not None:
            return
        ws_mod = ensure_module("websockets", package="websockets")
        self._ws = await ws_mod.connect(
            self._url,
            additional_headers=self._headers or None,
            open_timeout=self._open_timeout_s,
            max_size=self._max_message_bytes,
        )

    async def send(self, payload: bytes) -> None:
        """Send one UTF-8 JSON-RPC text frame over the WebSocket."""
        if self._is_closed():
            msg = "ACP transport is closed"
            raise ACPTransportClosedError(msg)
        await self.connect()
        if self._is_closed() or self._ws is None:
            msg = "ACP transport is closed"
            raise ACPTransportClosedError(msg)
        await self._ws.send(payload.decode("utf-8"))

    async def receive(self) -> AsyncIterator[bytes]:
        """Yield incoming WebSocket frames until the remote peer closes."""
        if self._is_closed():
            return
        await self.connect()
        try:
            async for message in self._ws:
                if self._is_closed():
                    break
                if isinstance(message, str):
                    yield message.encode("utf-8")
                else:
                    yield bytes(message)
        except Exception:
            if not self._is_closed():
                raise
            logger.debug("ACP WebSocket receive stopped after transport close", exc_info=True)
        finally:
            self._disconnected = True

    async def aclose(self) -> None:
        """Close the outbound WebSocket connection."""
        if self._closed:
            return
        self._closed = True
        self._disconnected = True
        ws, self._ws = self._ws, None
        if ws is not None:

            async def _close_ws() -> None:
                try:
                    await ws.close()
                except Exception:
                    logger.debug("ACP WebSocket close raised during cleanup", exc_info=True)

            await shield_cleanup(_close_ws())

    def _is_closed(self) -> bool:
        return self._closed


class ACPClient:
    """High-level async Agent Client Protocol (ACP) client with fail-closed client capabilities."""

    def __init__(
        self,
        transport: ACPTransport,
        *,
        permission_handler: PermissionHandler | None = None,
        filesystem_handler: ACPFilesystemHandler | None = None,
        terminal_handler: ACPTerminalHandler | None = None,
        client_info: ACPImplementationInfo | None = None,
        timeout_s: float = 300.0,
        max_message_bytes: int = 4_194_304,
    ) -> None:
        self._transport = transport
        self._permission_handler = permission_handler
        self._filesystem_handler = filesystem_handler
        self._terminal_handler = terminal_handler
        self._client_info = client_info or ACPImplementationInfo(name="vertebra-acp-client", version="0.1.0")
        self._timeout_s = timeout_s
        self._connection = ACPConnection(
            transport,
            on_request=self._handle_server_request,
            on_notification=self._handle_server_notification,
            max_message_bytes=max_message_bytes,
            default_request_timeout_s=timeout_s,
        )
        self._runner_task: asyncio.Task[None] | None = None
        self._update_callbacks: dict[str, list[UpdateCallback]] = {}
        self._global_update_callbacks: list[UpdateCallback] = []
        self._agent_capabilities: dict[str, Any] = {}
        self._initialized = False

    @classmethod
    def from_subprocess(
        cls,
        command: Sequence[str],
        *,
        cwd: Path | str | None = None,
        env: Mapping[str, str] | None = None,
        permission_handler: PermissionHandler | None = None,
        filesystem_handler: ACPFilesystemHandler | None = None,
        terminal_handler: ACPTerminalHandler | None = None,
        client_info: ACPImplementationInfo | None = None,
        timeout_s: float = 300.0,
        max_message_bytes: int = 4_194_304,
        capture_stderr: bool = False,
    ) -> "ACPClient":
        """Create an ``ACPClient`` connected to a local ACP agent subprocess over stdio."""
        transport = SubprocessACPTransport(
            command,
            cwd=cwd,
            env=env,
            max_message_bytes=max_message_bytes,
            capture_stderr=capture_stderr,
        )
        return cls(
            transport,
            permission_handler=permission_handler,
            filesystem_handler=filesystem_handler,
            terminal_handler=terminal_handler,
            client_info=client_info,
            timeout_s=timeout_s,
            max_message_bytes=max_message_bytes,
        )

    @classmethod
    def from_websocket(
        cls,
        url: str,
        *,
        headers: Mapping[str, str] | None = None,
        bearer_token: str | None = None,
        permission_handler: PermissionHandler | None = None,
        filesystem_handler: ACPFilesystemHandler | None = None,
        terminal_handler: ACPTerminalHandler | None = None,
        client_info: ACPImplementationInfo | None = None,
        timeout_s: float = 300.0,
        max_message_bytes: int = 4_194_304,
    ) -> "ACPClient":
        """Create an ``ACPClient`` connected to a remote ACP WebSocket endpoint."""
        transport = WebSocketACPTransport(
            url,
            headers=headers,
            bearer_token=bearer_token,
            open_timeout_s=timeout_s,
            max_message_bytes=max_message_bytes,
        )
        return cls(
            transport,
            permission_handler=permission_handler,
            filesystem_handler=filesystem_handler,
            terminal_handler=terminal_handler,
            client_info=client_info,
            timeout_s=timeout_s,
            max_message_bytes=max_message_bytes,
        )

    @property
    def agent_capabilities(self) -> dict[str, Any]:
        """Return capabilities advertised by the connected ACP agent."""
        return dict(self._agent_capabilities)

    async def start(self) -> None:
        """Start the underlying transport and background JSON-RPC read loop."""
        if self._runner_task is not None:
            return
        if isinstance(self._transport, SubprocessACPTransport):
            await self._transport.start()
        elif isinstance(self._transport, WebSocketACPTransport):
            await self._transport.connect()
        self._runner_task = asyncio.create_task(self._connection.run())

    async def aclose(self) -> None:
        """Close the connection, stop the reader loop, and clean up the transport."""
        await self._connection.aclose()
        task, self._runner_task = self._runner_task, None
        if task is not None and not task.done():
            task.cancel()

            async def _drain_runner() -> None:
                try:
                    await task
                except asyncio.CancelledError:
                    pass
                except Exception:
                    logger.debug("ACP client reader task ended with error during close", exc_info=True)

            await shield_cleanup(_drain_runner())

    async def __aenter__(self) -> Self:
        await self.start()
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.aclose()

    async def initialize(self, *, protocol_version: int = ACP_PROTOCOL_VERSION) -> dict[str, Any]:
        """Perform the ACP ``initialize`` handshake with advertised client capabilities."""
        await self.start()
        allow_write = (
            isinstance(self._filesystem_handler, WorkspaceFilesystemHandler) and self._filesystem_handler.allow_write
        )
        if self._filesystem_handler is not None and not isinstance(
            self._filesystem_handler, WorkspaceFilesystemHandler
        ):
            allow_write = True
        caps = ACPClientCapabilities(
            fs=ACPFilesystemCapabilities(
                read_text_file=self._filesystem_handler is not None,
                write_text_file=allow_write,
            ),
            terminal=self._terminal_handler is not None,
        )
        result = await self._connection.send_request(
            "initialize",
            {
                "protocolVersion": protocol_version,
                "clientCapabilities": _to_wire_dict(caps),
                "clientInfo": _to_wire_dict(self._client_info),
            },
            timeout_s=self._timeout_s,
        )
        self._initialized = True
        if isinstance(result, Mapping):
            self._agent_capabilities = dict(result.get("agentCapabilities") or {})
            return dict(result)
        return {}

    async def new_session(
        self,
        cwd: str,
        *,
        mcp_servers: Sequence[ACPMCPServerConfig | Mapping[str, Any]] = (),
    ) -> dict[str, Any]:
        """Create a new ACP session rooted at ``cwd``."""
        params: dict[str, Any] = {
            "cwd": cwd,
            "mcpServers": [
                _to_wire_dict(item) if isinstance(item, ACPMCPServerConfig) else dict(item) for item in mcp_servers
            ],
        }
        return cast(
            "dict[str, Any]", await self._connection.send_request("session/new", params, timeout_s=self._timeout_s)
        )

    async def load_session(
        self,
        session_id: str,
        cwd: str,
        *,
        mcp_servers: Sequence[ACPMCPServerConfig | Mapping[str, Any]] = (),
        on_update: UpdateCallback | None = None,
    ) -> dict[str, Any]:
        """Load an existing session, optionally receiving replayed history updates via ``on_update``."""
        if on_update is not None:
            self._update_callbacks.setdefault(session_id, []).append(on_update)
        try:
            params: dict[str, Any] = {
                "sessionId": session_id,
                "cwd": cwd,
                "mcpServers": [
                    _to_wire_dict(item) if isinstance(item, ACPMCPServerConfig) else dict(item) for item in mcp_servers
                ],
            }
            return cast(
                "dict[str, Any]",
                await self._connection.send_request("session/load", params, timeout_s=self._timeout_s),
            )
        finally:
            if on_update is not None:
                self._remove_update_callback(session_id, on_update)

    async def resume_session(self, session_id: str, cwd: str) -> dict[str, Any]:
        """Reattach to an existing session without history replay."""
        return cast(
            "dict[str, Any]",
            await self._connection.send_request(
                "session/resume",
                {"sessionId": session_id, "cwd": cwd},
                timeout_s=self._timeout_s,
            ),
        )

    async def list_sessions(
        self,
        *,
        cwd: str | None = None,
        cursor: str | None = None,
        limit: int = 50,
    ) -> dict[str, Any]:
        """List stored sessions available to the authenticated caller."""
        params: dict[str, Any] = {"limit": limit}
        if cwd is not None:
            params["cwd"] = cwd
        if cursor is not None:
            params["cursor"] = cursor
        return cast(
            "dict[str, Any]", await self._connection.send_request("session/list", params, timeout_s=self._timeout_s)
        )

    async def fork_session(self, session_id: str, *, cwd: str | None = None) -> dict[str, Any]:
        """Fork an existing session into a new session ID."""
        params: dict[str, Any] = {"sessionId": session_id}
        if cwd is not None:
            params["cwd"] = cwd
        return cast(
            "dict[str, Any]", await self._connection.send_request("session/fork", params, timeout_s=self._timeout_s)
        )

    async def close_session(self, session_id: str) -> dict[str, Any]:
        """Close and delete a session."""
        return cast(
            "dict[str, Any]",
            await self._connection.send_request("session/close", {"sessionId": session_id}, timeout_s=self._timeout_s),
        )

    async def prompt(
        self,
        session_id: str,
        content: str | Sequence[ACPContentBlock | Mapping[str, Any]],
        *,
        on_update: UpdateCallback | None = None,
    ) -> dict[str, Any]:
        """Send a user prompt and stream ``session/update`` notifications until the turn completes."""
        blocks = (
            [{"type": "text", "text": content}]
            if isinstance(content, str)
            else [_to_wire_dict(item) if isinstance(item, ACPContentBlock) else dict(item) for item in content]
        )
        if on_update is not None:
            self._update_callbacks.setdefault(session_id, []).append(on_update)
        try:
            return cast(
                "dict[str, Any]",
                await self._connection.send_request(
                    "session/prompt",
                    {"sessionId": session_id, "prompt": blocks},
                    timeout_s=self._timeout_s,
                ),
            )
        finally:
            if on_update is not None:
                self._remove_update_callback(session_id, on_update)

    async def cancel(self, session_id: str) -> None:
        """Send a ``session/cancel`` notification for an active session turn."""
        await self._connection.send_notification("session/cancel", {"sessionId": session_id})

    async def set_mode(self, session_id: str, mode_id: str) -> dict[str, Any]:
        """Switch the active session mode."""
        return cast(
            "dict[str, Any]",
            await self._connection.send_request(
                "session/set_mode",
                {"sessionId": session_id, "modeId": mode_id},
                timeout_s=self._timeout_s,
            ),
        )

    async def set_config_option(self, session_id: str, config_id: str, value: str) -> dict[str, Any]:
        """Update a session config option."""
        return cast(
            "dict[str, Any]",
            await self._connection.send_request(
                "session/set_config_option",
                {"sessionId": session_id, "configId": config_id, "value": value},
                timeout_s=self._timeout_s,
            ),
        )

    async def _handle_server_notification(self, method: str, params: dict[str, Any]) -> None:
        if method != "session/update":
            return
        session_id = str(params.get("sessionId") or "")
        raw_update = params.get("update")
        if not isinstance(raw_update, Mapping):
            return
        try:
            update = msgspec.convert(raw_update, ACPSessionUpdate)
        except msgspec.ValidationError:
            return
        callbacks = [*self._global_update_callbacks, *self._update_callbacks.get(session_id, ())]
        for cb in callbacks:
            await maybe_await(cb(update))

    async def _handle_server_request(self, method: str, params: dict[str, Any]) -> Any:
        if method == "session/request_permission":
            if self._permission_handler is None:
                return {"outcome": {"outcome": "cancelled"}}
            request = msgspec.convert(params, ACPPermissionRequest)
            outcome = await maybe_await(self._permission_handler(request))
            return {"outcome": _to_wire_dict(outcome)}

        if method == "fs/read_text_file":
            if self._filesystem_handler is None:
                raise ACPProtocolError(-32601, "Client filesystem capability is disabled")
            content = await self._filesystem_handler.read_text_file(
                str(params.get("path") or ""),
                line=params.get("line"),
                limit=params.get("limit"),
            )
            return {"content": content}

        if method == "fs/write_text_file":
            if self._filesystem_handler is None:
                raise ACPProtocolError(-32601, "Client filesystem capability is disabled")
            await self._filesystem_handler.write_text_file(
                str(params.get("path") or ""),
                str(params.get("content") or ""),
            )
            return {}

        if method == "terminal/create":
            if self._terminal_handler is None:
                raise ACPProtocolError(-32601, "Client terminal capability is disabled")
            term_id = await self._terminal_handler.create(
                str(params.get("command") or ""),
                args=tuple(str(item) for item in (params.get("args") or ())),
                cwd=str(params["cwd"]) if params.get("cwd") is not None else None,
            )
            return {"terminalId": term_id}

        if method == "terminal/output":
            if self._terminal_handler is None:
                raise ACPProtocolError(-32601, "Client terminal capability is disabled")
            return await self._terminal_handler.output(str(params.get("terminalId") or ""))

        if method == "terminal/wait_for_exit":
            if self._terminal_handler is None:
                raise ACPProtocolError(-32601, "Client terminal capability is disabled")
            return await self._terminal_handler.wait_for_exit(str(params.get("terminalId") or ""))

        if method == "terminal/kill":
            if self._terminal_handler is None:
                raise ACPProtocolError(-32601, "Client terminal capability is disabled")
            await self._terminal_handler.kill(str(params.get("terminalId") or ""))
            return {}

        if method == "terminal/release":
            if self._terminal_handler is None:
                raise ACPProtocolError(-32601, "Client terminal capability is disabled")
            await self._terminal_handler.release(str(params.get("terminalId") or ""))
            return {}

        raise ACPProtocolError(-32601, f"Unsupported client RPC method: {method}")

    def _remove_update_callback(self, session_id: str, callback: UpdateCallback) -> None:
        callbacks = self._update_callbacks.get(session_id)
        if not callbacks:
            return
        with contextlib.suppress(ValueError):
            callbacks.remove(callback)
        if not callbacks:
            self._update_callbacks.pop(session_id, None)


def _is_within_root(path: Path, root: Path) -> bool:
    try:
        path.relative_to(root)
    except ValueError:
        return False
    return True


def _to_wire_dict(value: Any) -> dict[str, Any]:
    return cast("dict[str, Any]", to_json_builtins(value))
