"""Subprocess standard I/O MCP client transport using explicit argv execution and safe teardown."""

import asyncio
import contextlib
import itertools
import logging
import os
from collections import deque
from collections.abc import AsyncIterator, Mapping, Sequence
from pathlib import Path
from typing import Any, Self

import anyio
import msgspec
from anyio.streams.memory import MemoryObjectSendStream

from vertebra import __version__
from vertebra.agent.core.validation import require_positive_finite, require_positive_int
from vertebra.agent.mcp.client import (
    MCPClientError,
    RootsSpec,
    _build_handlers_and_capabilities,
    _build_listen_notifications,
    _dispatch_client_notification,
    _InputHandler,
    _invoke_server_request_handler,
    _Observer,
)
from vertebra.agent.mcp.client.models import sanitize_tools_list_result
from vertebra.agent.mcp.models import MCP_LOG_LEVELS, MCP_SESSION_PROTOCOL_VERSION
from vertebra.utils.serializers import decode_json, encode_json_bytes

__all__ = (
    "StdioMCPTransport",
    "StdioServerConfig",
)

logger = logging.getLogger(__name__)

type _RequestKey = tuple[type[str] | type[int], str | int]


class StdioServerConfig(msgspec.Struct, frozen=True, kw_only=True):
    """Explicit subprocess argv configuration for ``StdioMCPTransport``."""

    command: str
    """Executable name or path passed directly as argv[0] without shell expansion."""
    args: tuple[str, ...] = ()
    """Explicit argument tuple passed to the child process."""
    env: dict[str, str] | None = None
    """Optional environment overrides merged into the child process environment."""
    cwd: str | None = None
    """Optional working directory for the child process."""
    shutdown_timeout_s: float = 5.0
    """Graceful SIGTERM wait duration before escalating to SIGKILL."""
    max_message_bytes: int = 4_194_304
    """Maximum allowed single JSON-RPC line length in bytes."""
    capture_stderr: bool = False
    """When True, capture a bounded 64 KiB tail of child stderr instead of inheriting stderr."""
    inherit_env: bool = True
    """When True, merge ``env`` on top of ``os.environ``; when False, pass ``env`` alone."""

    def __post_init__(self) -> None:
        if not self.command.strip() or "\x00" in self.command:
            msg = "StdioServerConfig.command must be a non-empty string without NUL bytes"
            raise ValueError(msg)
        for arg in self.args:
            if "\x00" in arg:
                msg = "StdioServerConfig.args entries must be strings without NUL bytes"
                raise ValueError(msg)
        if self.cwd is not None and "\x00" in self.cwd:
            msg = "StdioServerConfig.cwd must be a string without NUL bytes"
            raise ValueError(msg)
        if self.env is not None:
            for key, val in self.env.items():
                if "\x00" in key or "\x00" in val:
                    msg = "StdioServerConfig.env keys and values must be strings without NUL bytes"
                    raise ValueError(msg)
        require_positive_finite(self.shutdown_timeout_s, "StdioServerConfig.shutdown_timeout_s")
        require_positive_int(self.max_message_bytes, "StdioServerConfig.max_message_bytes")

    @property
    def argv(self) -> tuple[str, ...]:
        """Return the full explicit ``(command, *args)`` argv tuple."""
        return (self.command, *self.args)


class StdioMCPTransport:
    """Subprocess stdio ``MCPTransport`` using explicit argv, bounded buffering, and SIGTERM -> SIGKILL teardown."""

    _STDERR_BUFFER_LIMIT = 65_536

    def __init__(
        self,
        command: Sequence[str] | StdioServerConfig,
        *,
        args: Sequence[str] = (),
        cwd: Path | str | None = None,
        env: Mapping[str, str] | None = None,
        timeout_s: float = 30.0,
        shutdown_timeout_s: float | None = None,
        max_message_bytes: int | None = None,
        capture_stderr: bool | None = None,
        inherit_env: bool | None = None,
        client_info: Mapping[str, Any] | None = None,
        client_capabilities: Mapping[str, Any] | None = None,
        sampling_handler: _InputHandler | None = None,
        elicitation_handler: _InputHandler | None = None,
        roots: RootsSpec | None = None,
        log_handler: _Observer | None = None,
        progress_handler: _Observer | None = None,
        on_notification: _Observer | None = None,
        protocol_version: str = MCP_SESSION_PROTOCOL_VERSION,
    ) -> None:
        if isinstance(command, StdioServerConfig):
            resolved_argv = (*command.argv, *(str(arg) for arg in args))
            resolved_cwd = str(cwd) if cwd is not None else command.cwd
            resolved_env = dict(env) if env is not None else (dict(command.env) if command.env is not None else None)
            resolved_shutdown = command.shutdown_timeout_s if shutdown_timeout_s is None else shutdown_timeout_s
            resolved_max_bytes = command.max_message_bytes if max_message_bytes is None else max_message_bytes
            resolved_capture = command.capture_stderr if capture_stderr is None else capture_stderr
            resolved_inherit = command.inherit_env if inherit_env is None else inherit_env
        else:
            if isinstance(command, (str, bytes)):
                msg = "StdioMCPTransport requires an explicit command sequence or StdioServerConfig, not a raw string"
                raise TypeError(msg)
            combined = tuple(str(part) for part in (*command, *args))
            if not combined or not combined[0].strip():
                msg = "StdioMCPTransport requires a non-empty command sequence"
                raise ValueError(msg)
            for part in combined:
                if "\x00" in part:
                    msg = "StdioMCPTransport command arguments must not contain NUL bytes"
                    raise ValueError(msg)
            resolved_argv = combined
            resolved_cwd = str(cwd) if cwd is not None else None
            resolved_env = dict(env) if env is not None else None
            resolved_shutdown = 5.0 if shutdown_timeout_s is None else shutdown_timeout_s
            resolved_max_bytes = 4_194_304 if max_message_bytes is None else max_message_bytes
            resolved_capture = False if capture_stderr is None else capture_stderr
            resolved_inherit = True if inherit_env is None else inherit_env

        self._command: tuple[str, ...] = resolved_argv
        self._cwd: str | None = resolved_cwd
        self._env: dict[str, str] | None = resolved_env
        self._inherit_env: bool = bool(resolved_inherit)
        self._timeout_s: float = require_positive_finite(timeout_s, "timeout_s")
        self._shutdown_timeout_s: float = require_positive_finite(resolved_shutdown, "shutdown_timeout_s")
        self._max_message_bytes: int = require_positive_int(resolved_max_bytes, "max_message_bytes")
        self._capture_stderr: bool = bool(resolved_capture)
        self._protocol_version: str = protocol_version
        self._client_info = (
            dict(client_info) if client_info is not None else {"name": "vertebra", "version": __version__}
        )
        self._handlers, self._capabilities = _build_handlers_and_capabilities(
            client_capabilities=client_capabilities,
            sampling_handler=sampling_handler,
            elicitation_handler=elicitation_handler,
            roots=roots,
        )
        self._log_handler = log_handler
        self._progress_handler = progress_handler
        self._on_notification = on_notification
        self._id_counter = itertools.count(1)
        self._write_lock = anyio.Lock()
        self._start_lock = anyio.Lock()
        self._proc: asyncio.subprocess.Process | None = None
        self._reader_task: asyncio.Task[None] | None = None
        self._stderr_task: asyncio.Task[None] | None = None
        self._callback_tasks: set[asyncio.Task[None]] = set()
        self._stderr_chunks: deque[bytes] = deque()
        self._stderr_bytes = 0
        self._pending: dict[_RequestKey, asyncio.Future[dict[str, Any]]] = {}
        self._listen_queues: set[MemoryObjectSendStream[dict[str, Any]]] = set()
        self._initial_result: dict[str, Any] | None = None
        self._closed = False

    @property
    def command(self) -> tuple[str, ...]:
        """Return the explicit argv tuple launched by this transport."""
        return self._command

    @property
    def is_closed(self) -> bool:
        """Return True once ``aclose`` has been invoked on this transport."""
        return self._closed

    @property
    def stderr_output(self) -> bytes:
        """Return the bounded 64 KiB tail of captured subprocess stderr bytes."""
        return b"".join(self._stderr_chunks)

    async def __aenter__(self) -> Self:
        try:
            await self.initialize()
        except BaseException:
            await self.aclose()
            raise
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.aclose()

    async def start(self) -> None:
        """Spawn the child MCP subprocess with explicit argv if not already running."""
        if self._closed:
            raise MCPClientError("MCP stdio transport is closed")
        if self._proc is not None:
            return
        if self._env is None:
            resolved_env: dict[str, str] | None = None
        elif self._inherit_env:
            resolved_env = {**os.environ, **self._env}
        else:
            resolved_env = dict(self._env)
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
        assert self._proc.stdout is not None
        self._reader_task = asyncio.create_task(self._read_stdout_loop(self._proc.stdout))
        if self._capture_stderr and self._proc.stderr is not None:
            self._stderr_task = asyncio.create_task(self._drain_stderr(self._proc.stderr))

    async def initialize(self) -> dict[str, Any]:
        """Spawn the child process if needed and perform the MCP ``initialize`` handshake."""
        if self._is_closed():
            raise MCPClientError("MCP stdio transport is closed")
        if (cached := self._cached_initial_result()) is not None:
            return cached
        async with self._start_lock:
            if self._is_closed():
                raise MCPClientError("MCP stdio transport is closed")
            if (cached := self._cached_initial_result()) is not None:
                return cached
            await self.start()
            result = await self._send_request(
                "initialize",
                {
                    "protocolVersion": self._protocol_version,
                    "capabilities": dict(self._capabilities),
                    "clientInfo": dict(self._client_info),
                },
            )
            await self._send_notification("notifications/initialized", {})
            self._initial_result = result
            return result

    async def list_tools(
        self,
        cursor: str | None = None,
        *,
        include_output_schema: bool | None = None,
    ) -> dict[str, Any]:
        """List available tools from the stdio subprocess."""
        result = await self._rpc("tools/list", {"cursor": cursor} if cursor else {})
        if include_output_schema is None:
            return result
        return sanitize_tools_list_result(result, include_output_schema=include_output_schema)

    async def call_tool(
        self,
        name: str,
        arguments: dict[str, Any] | None = None,
        _meta: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Invoke a named tool on the stdio subprocess and return the raw MCP result mapping."""
        params: dict[str, Any] = {"name": name, "arguments": arguments or {}}
        if _meta is not None:
            params["_meta"] = dict(_meta)
        elif self._progress_handler is not None or self._on_notification is not None:
            params["_meta"] = {"progressToken": f"stdio-prog-{next(self._id_counter)}"}
        return await self._rpc("tools/call", params)

    async def list_resources(self, cursor: str | None = None) -> dict[str, Any]:
        """List available static resources from the stdio subprocess."""
        return await self._rpc("resources/list", {"cursor": cursor} if cursor else {})

    async def read_resource(self, uri: str) -> dict[str, Any]:
        """Read a resource by URI from the stdio subprocess."""
        return await self._rpc("resources/read", {"uri": uri})

    async def list_resource_templates(self, cursor: str | None = None) -> dict[str, Any]:
        """List available resource URI templates from the stdio subprocess."""
        return await self._rpc("resources/templates/list", {"cursor": cursor} if cursor else {})

    async def subscribe_resource(self, uri: str) -> dict[str, Any]:
        """Subscribe to resource updates for ``uri`` on the stdio subprocess."""
        return await self._rpc("resources/subscribe", {"uri": uri})

    async def unsubscribe_resource(self, uri: str) -> dict[str, Any]:
        """Unsubscribe from resource updates for ``uri`` on the stdio subprocess."""
        return await self._rpc("resources/unsubscribe", {"uri": uri})

    async def list_prompts(self, cursor: str | None = None) -> dict[str, Any]:
        """List available prompt templates from the stdio subprocess."""
        return await self._rpc("prompts/list", {"cursor": cursor} if cursor else {})

    async def get_prompt(self, name: str, arguments: dict[str, Any] | None = None) -> dict[str, Any]:
        """Render a named prompt template on the stdio subprocess."""
        return await self._rpc("prompts/get", {"name": name, "arguments": arguments or {}})

    async def complete(self, ref: Mapping[str, Any], argument: Mapping[str, Any]) -> dict[str, Any]:
        """Request argument completion suggestions via ``completion/complete``."""
        return await self._rpc("completion/complete", {"ref": dict(ref), "argument": dict(argument)})

    async def ping(self) -> dict[str, Any]:
        """Probe liveness of the stdio subprocess via ``ping``."""
        return await self._rpc("ping", {})

    async def set_logging_level(self, level: str) -> dict[str, Any]:
        """Set the minimum MCP log severity emitted by the stdio subprocess."""
        if level not in MCP_LOG_LEVELS:
            msg = f"Invalid MCP log level {level!r}; expected one of {', '.join(MCP_LOG_LEVELS)}"
            raise ValueError(msg)
        return await self._rpc("logging/setLevel", {"level": level})

    async def subscriptions_listen(
        self,
        notifications: Mapping[str, Any] | None = None,
        *,
        resource_subscriptions: Sequence[str] | None = None,
        tools_list_changed: bool | None = None,
        resources_list_changed: bool | None = None,
        prompts_list_changed: bool | None = None,
        task_ids: Sequence[str] | None = None,
    ) -> AsyncIterator[dict[str, Any]]:
        """Subscribe to matching stdio notifications and yield incoming notification frames."""
        await self.initialize()
        filter_payload = _build_listen_notifications(
            notifications,
            resource_subscriptions=resource_subscriptions,
            tools_list_changed=tools_list_changed,
            resources_list_changed=resources_list_changed,
            prompts_list_changed=prompts_list_changed,
            task_ids=task_ids,
        )
        raw_uris = filter_payload.get("resourceSubscriptions", [])
        target_uris = {str(uri) for uri in raw_uris if isinstance(uri, str) and uri}
        allowed_methods: set[str] = set()
        if filter_payload.get("toolsListChanged"):
            allowed_methods.add("notifications/tools/list_changed")
        if filter_payload.get("resourcesListChanged"):
            allowed_methods.add("notifications/resources/list_changed")
        if filter_payload.get("promptsListChanged"):
            allowed_methods.add("notifications/prompts/list_changed")
        if target_uris:
            allowed_methods.add("notifications/resources/updated")

        send_stream, recv_stream = anyio.create_memory_object_stream[dict[str, Any]](256)
        self._listen_queues.add(send_stream)
        subscribed_uris: list[str] = []
        try:
            for uri in sorted(target_uris):
                await self.subscribe_resource(uri)
                subscribed_uris.append(uri)
            async with recv_stream:
                async for frame in recv_stream:
                    method = frame.get("method")
                    if allowed_methods and method not in allowed_methods:
                        continue
                    if method == "notifications/resources/updated" and target_uris:
                        params = frame.get("params")
                        if not isinstance(params, Mapping) or params.get("uri") not in target_uris:
                            continue
                    yield frame
        finally:
            self._listen_queues.discard(send_stream)
            with contextlib.suppress(anyio.ClosedResourceError, anyio.BrokenResourceError):
                await send_stream.aclose()
            if not self._closed:
                for uri in subscribed_uris:
                    with contextlib.suppress(MCPClientError, OSError):
                        await self.unsubscribe_resource(uri)

    async def aclose(self) -> None:
        """Close stdin, terminate the subprocess cleanly (SIGTERM then SIGKILL), and stop background tasks."""
        if self._closed:
            return
        self._closed = True
        self._fail_all_pending(MCPClientError("MCP stdio transport closed"))
        for queue in tuple(self._listen_queues):
            with contextlib.suppress(anyio.ClosedResourceError, anyio.BrokenResourceError):
                await queue.aclose()
        self._listen_queues.clear()

        callback_tasks = tuple(self._callback_tasks)
        self._callback_tasks.clear()
        for task in callback_tasks:
            if not task.done():
                task.cancel()
        if callback_tasks:
            with anyio.CancelScope(shield=True):
                for task in callback_tasks:
                    with contextlib.suppress(asyncio.CancelledError, Exception):
                        await task

        proc, self._proc = self._proc, None
        reader_task, self._reader_task = self._reader_task, None
        stderr_task, self._stderr_task = self._stderr_task, None
        self._initial_result = None

        if proc is not None:
            if proc.stdin is not None:
                with contextlib.suppress(OSError, RuntimeError):
                    proc.stdin.close()
            if proc.returncode is None:
                with contextlib.suppress(ProcessLookupError):
                    proc.terminate()
                try:
                    with anyio.CancelScope(shield=True), anyio.fail_after(self._shutdown_timeout_s):
                        await proc.wait()
                except TimeoutError:
                    with contextlib.suppress(ProcessLookupError):
                        proc.kill()
                    with anyio.CancelScope(shield=True), contextlib.suppress(OSError, ProcessLookupError):
                        await proc.wait()

        for bg_task in (reader_task, stderr_task):
            if bg_task is not None and not bg_task.done():
                bg_task.cancel()
                with anyio.CancelScope(shield=True):
                    with contextlib.suppress(asyncio.CancelledError, OSError):
                        await bg_task

    def _is_closed(self) -> bool:
        return self._closed

    def _cached_initial_result(self) -> dict[str, Any] | None:
        return self._initial_result

    async def _rpc(self, method: str, params: dict[str, Any]) -> dict[str, Any]:
        if self._closed:
            raise MCPClientError("MCP stdio transport is closed")
        await self.initialize()
        return await self._send_request(method, params)

    async def _send_request(self, method: str, params: dict[str, Any]) -> dict[str, Any]:
        if self._closed:
            raise MCPClientError("MCP stdio transport is closed")
        req_id = next(self._id_counter)
        key: _RequestKey = (int, req_id)
        loop = asyncio.get_running_loop()
        future: asyncio.Future[dict[str, Any]] = loop.create_future()
        self._pending[key] = future
        payload = {"jsonrpc": "2.0", "id": req_id, "method": method, "params": params}
        try:
            await self._write_frame(payload)
            with anyio.fail_after(self._timeout_s):
                return await future
        except TimeoutError as exc:
            raise MCPClientError(f"MCP stdio request {method!r} timed out after {self._timeout_s}s") from exc
        finally:
            self._pending.pop(key, None)

    async def _send_notification(self, method: str, params: dict[str, Any]) -> None:
        if self._closed:
            raise MCPClientError("MCP stdio transport is closed")
        await self._write_frame({"jsonrpc": "2.0", "method": method, "params": params})

    async def _write_frame(self, payload: Mapping[str, Any]) -> None:
        raw = encode_json_bytes(payload)
        if len(raw) > self._max_message_bytes:
            msg = f"MCP stdio message exceeded max_message_bytes ({self._max_message_bytes})"
            raise MCPClientError(msg)
        async with self._write_lock:
            if self._closed or self._proc is None or self._proc.stdin is None:
                raise MCPClientError("MCP stdio transport is closed")
            try:
                self._proc.stdin.write(raw + b"\n")
                await self._proc.stdin.drain()
            except (BrokenPipeError, ConnectionResetError, OSError) as exc:
                raise MCPClientError("MCP stdio subprocess closed stdin") from exc

    async def _read_stdout_loop(self, stream: asyncio.StreamReader) -> None:
        try:
            while not self._closed:
                try:
                    raw_line = await stream.readline()
                except ValueError:
                    self._fail_all_pending(
                        MCPClientError(f"MCP stdio frame exceeded max_message_bytes ({self._max_message_bytes})")
                    )
                    return
                if not raw_line:
                    self._fail_all_pending(MCPClientError("MCP stdio subprocess closed stdout unexpectedly"))
                    return
                line = raw_line.strip()
                if not line:
                    continue
                if len(line) > self._max_message_bytes:
                    self._fail_all_pending(
                        MCPClientError(f"MCP stdio frame exceeded max_message_bytes ({self._max_message_bytes})")
                    )
                    return
                try:
                    frame = decode_json(line)
                except (ValueError, msgspec.DecodeError):
                    logger.debug("Ignoring non-JSON line on MCP stdio stdout")
                    continue
                if not isinstance(frame, dict):
                    continue
                if "method" in frame:
                    if "id" in frame:
                        task = asyncio.create_task(self._handle_server_request(frame))
                        self._callback_tasks.add(task)
                        task.add_done_callback(self._callback_tasks.discard)
                    else:
                        await self._handle_notification(frame)
                    continue
                self._resolve_response(frame)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.debug("MCP stdio stdout reader failed", exc_info=True)
            self._fail_all_pending(MCPClientError(f"MCP stdio reader failed: {exc}"))
        finally:
            for queue in tuple(self._listen_queues):
                with contextlib.suppress(anyio.ClosedResourceError, anyio.BrokenResourceError):
                    await queue.aclose()

    def _resolve_response(self, frame: dict[str, Any]) -> None:
        req_id = frame.get("id")
        if not isinstance(req_id, (str, int)) or isinstance(req_id, bool):
            return
        key: _RequestKey = (type(req_id), req_id)
        future = self._pending.pop(key, None)
        if future is None or future.done():
            return
        if frame.get("jsonrpc") != "2.0":
            future.set_exception(MCPClientError("Invalid MCP JSON-RPC envelope"))
            return
        if "error" in frame:
            error = frame["error"]
            if (
                not isinstance(error, dict)
                or type(error.get("code")) is not int
                or not isinstance(error.get("message"), str)
            ):
                future.set_exception(MCPClientError("Invalid MCP JSON-RPC error"))
                return
            future.set_exception(MCPClientError(error["message"], code=error["code"], data=error.get("data")))
            return
        result = frame.get("result")
        if not isinstance(result, dict):
            future.set_exception(MCPClientError("Invalid MCP JSON-RPC response"))
            return
        future.set_result(result)

    async def _handle_server_request(self, frame: dict[str, Any]) -> None:
        response_envelope = await _invoke_server_request_handler(frame, self._handlers, self._capabilities)
        if not self._closed:
            with contextlib.suppress(MCPClientError):
                await self._write_frame(response_envelope)
        if self._on_notification is not None:
            await _dispatch_client_notification(
                frame,
                log_handler=None,
                progress_handler=None,
                on_notification=self._on_notification,
            )

    async def _handle_notification(self, frame: dict[str, Any]) -> None:
        for queue in tuple(self._listen_queues):
            with contextlib.suppress(anyio.WouldBlock, anyio.ClosedResourceError, anyio.BrokenResourceError):
                queue.send_nowait(dict(frame))
        await _dispatch_client_notification(
            frame,
            log_handler=self._log_handler,
            progress_handler=self._progress_handler,
            on_notification=self._on_notification,
        )

    def _fail_all_pending(self, error: Exception) -> None:
        pending = list(self._pending.values())
        self._pending.clear()
        for future in pending:
            if not future.done():
                future.set_exception(error)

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
            logger.debug("MCP stdio stderr stream closed with OSError", exc_info=True)
