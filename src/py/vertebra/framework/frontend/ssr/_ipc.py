"""Newline-delimited JSON (NDJSON) stdio IPC transport for SSR worker subprocesses."""

import asyncio
import contextlib
import logging
import os
from collections import deque
from typing import TYPE_CHECKING, Any, Protocol

import msgspec

from vertebra.utils.serializers import decode_json, encode_json_bytes

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence
    from pathlib import Path

__all__ = (
    "IPCError",
    "IPCTimeoutError",
    "IPCWorkerCrashError",
    "SSRIPCTransport",
    "StdioIPCTransport",
)

logger = logging.getLogger("vertebra.ssr.ipc")


class IPCError(RuntimeError):
    """Base exception for SSR IPC transport failures."""


class IPCTimeoutError(IPCError, TimeoutError):
    """Raised when an SSR IPC request exceeds its configured timeout."""


class IPCWorkerCrashError(IPCError):
    """Raised when an SSR IPC worker subprocess crashes or closes stdout unexpectedly."""

    def __init__(
        self,
        message: str,
        *,
        returncode: int | None = None,
        stderr_tail: tuple[str, ...] = (),
    ) -> None:
        """Initialize crash error with optional process exit code and captured stderr tail."""
        super().__init__(message)
        self.returncode = returncode
        self.stderr_tail = stderr_tail


class SSRIPCTransport(Protocol):
    """Async request-response IPC transport protocol for SSR worker processes."""

    @property
    def is_running(self) -> bool:
        """Return True when the underlying worker transport is active."""
        ...

    async def start(self) -> None:
        """Start the worker transport if it is not already running."""
        ...

    async def send_request(self, payload: dict[str, Any], *, timeout: float | None = None) -> dict[str, Any]:
        """Send one JSON request payload and await its correlated response dictionary."""
        ...

    async def close(self) -> None:
        """Gracefully shut down the worker transport and fail any pending requests."""
        ...


class StdioIPCTransport:
    """NDJSON stdio IPC transport managing a persistent SSR subprocess with automatic restarts."""

    __slots__ = (
        "_closed",
        "_command",
        "_cwd",
        "_default_timeout",
        "_env",
        "_max_line_bytes",
        "_max_restarts",
        "_next_id",
        "_pending",
        "_process",
        "_restart_count",
        "_start_lock",
        "_started",
        "_stderr_lines",
        "_stderr_task",
        "_stdout_task",
        "_write_lock",
    )

    def __init__(
        self,
        command: "Sequence[str]",
        *,
        cwd: "str | Path | None" = None,
        env: "Mapping[str, str] | None" = None,
        default_timeout: float = 5.0,
        max_restarts: int = 3,
        stderr_buffer_size: int = 100,
        max_line_bytes: int = 16 * 1024 * 1024,
    ) -> None:
        """Initialize the NDJSON stdio transport for ``command``."""
        if not command:
            msg = "StdioIPCTransport requires a non-empty command sequence"
            raise ValueError(msg)
        if max_restarts < 0:
            msg = f"StdioIPCTransport.max_restarts must be >= 0, got {max_restarts}"
            raise ValueError(msg)
        if max_line_bytes < 1024:
            msg = f"StdioIPCTransport.max_line_bytes must be >= 1024, got {max_line_bytes}"
            raise ValueError(msg)
        self._command: tuple[str, ...] = tuple(command)
        self._cwd: str | None = str(cwd) if cwd is not None else None
        self._env: dict[str, str] | None = dict(env) if env is not None else None
        self._default_timeout: float = float(default_timeout)
        self._max_restarts: int = max_restarts
        self._max_line_bytes: int = max_line_bytes
        self._stderr_lines: deque[str] = deque(maxlen=max(1, stderr_buffer_size))
        self._process: asyncio.subprocess.Process | None = None
        self._stdout_task: asyncio.Task[None] | None = None
        self._stderr_task: asyncio.Task[None] | None = None
        self._pending: dict[int, asyncio.Future[dict[str, Any]]] = {}
        self._next_id: int = 0
        self._restart_count: int = 0
        self._started: bool = False
        self._closed: bool = False
        self._write_lock: asyncio.Lock | None = None
        self._start_lock: asyncio.Lock | None = None

    @property
    def is_running(self) -> bool:
        """Return True when the worker subprocess is alive and not closed."""
        return not self._closed and self._is_process_healthy()

    @property
    def restart_count(self) -> int:
        """Number of automatic worker restarts performed after unexpected crashes."""
        return self._restart_count

    @property
    def stderr_tail(self) -> tuple[str, ...]:
        """Most recent lines captured from the worker subprocess stderr ring buffer."""
        return tuple(self._stderr_lines)

    async def start(self) -> None:
        """Spawn the worker subprocess and start stdout/stderr drain tasks."""
        lock = self._get_start_lock()
        async with lock:
            if self._closed:
                msg = "StdioIPCTransport has been closed"
                raise IPCError(msg)
            if self._is_process_healthy():
                return
            await self._terminate_process_if_alive(self._process)
            await self._cancel_reader_tasks()
            await self._spawn_locked()
            self._started = True

    async def send_request(self, payload: dict[str, Any], *, timeout: float | None = None) -> dict[str, Any]:
        """Encode ``payload`` as an NDJSON frame with a monotonic ID and await the correlated response."""
        if self._closed:
            msg = "StdioIPCTransport has been closed"
            raise IPCError(msg)

        await self._ensure_running()
        process = self._process
        if process is None or process.stdin is None or process.returncode is not None:
            raise IPCWorkerCrashError(
                "SSR stdio worker process is not running",
                returncode=process.returncode if process is not None else None,
                stderr_tail=tuple(self._stderr_lines),
            )

        loop = asyncio.get_running_loop()
        self._next_id += 1
        req_id = self._next_id
        future: asyncio.Future[dict[str, Any]] = loop.create_future()
        self._pending[req_id] = future

        frame_dict = {**payload, "id": req_id}
        frame_bytes = encode_json_bytes(frame_dict) + b"\n"
        effective_timeout = self._default_timeout if timeout is None else float(timeout)
        deadline = loop.time() + effective_timeout

        write_started = False
        aborted_tasks: tuple[asyncio.Task[None], ...] = ()

        async def _write_frame() -> None:
            nonlocal aborted_tasks, write_started
            write_lock = self._get_write_lock()
            async with write_lock:
                if process.stdin is None or process.stdin.is_closing():
                    raise IPCWorkerCrashError(
                        "SSR stdio worker stdin is closed",
                        returncode=process.returncode,
                        stderr_tail=tuple(self._stderr_lines),
                    )
                try:
                    write_started = True
                    process.stdin.write(frame_bytes)
                    await process.stdin.drain()
                except OSError as exc:
                    raise IPCWorkerCrashError(
                        f"Failed writing to SSR stdio worker: {exc}",
                        returncode=process.returncode,
                        stderr_tail=tuple(self._stderr_lines),
                    ) from exc
                except BaseException:
                    aborted_tasks = self._abort_desynced_process(process)
                    raise

        try:
            try:
                await asyncio.wait_for(_write_frame(), timeout=max(0.0, deadline - loop.time()))
            except TimeoutError as exc:
                if write_started:
                    if not aborted_tasks:
                        aborted_tasks = self._abort_desynced_process(process)
                    await self._terminate_process_if_alive(process)
                    await self._cancel_reader_tasks(aborted_tasks)
                msg = f"SSR IPC request {req_id} timed out after {effective_timeout:.3f}s"
                raise IPCTimeoutError(msg) from exc
            remaining = deadline - loop.time()
            if remaining <= 0.0:
                msg = f"SSR IPC request {req_id} timed out after {effective_timeout:.3f}s"
                raise IPCTimeoutError(msg)
            try:
                return await asyncio.wait_for(future, timeout=remaining)
            except TimeoutError as exc:
                msg = f"SSR IPC request {req_id} timed out after {effective_timeout:.3f}s"
                raise IPCTimeoutError(msg) from exc
        finally:
            self._pending.pop(req_id, None)

    async def close(self) -> None:
        """Terminate the worker subprocess, cancel background drain tasks, and fail pending requests."""
        self._closed = True
        process = self._process
        self._process = None

        self._fail_all_pending(IPCError("StdioIPCTransport closed"))
        await self._terminate_process_if_alive(process)
        await self._cancel_reader_tasks()
        start_lock = self._start_lock
        if start_lock is not None:
            async with start_lock:
                straggler = self._process
                self._process = None
                await self._terminate_process_if_alive(straggler)
                await self._cancel_reader_tasks()

    def terminate_sync(self) -> None:
        """Synchronously terminate the active worker subprocess during non-async teardown."""
        self._closed = True
        process = self._process
        self._process = None
        if process is not None and process.returncode is None:
            with contextlib.suppress(ProcessLookupError, OSError):
                process.terminate()

    def _get_start_lock(self) -> asyncio.Lock:
        if self._start_lock is None:
            self._start_lock = asyncio.Lock()
        return self._start_lock

    def _get_write_lock(self) -> asyncio.Lock:
        if self._write_lock is None:
            self._write_lock = asyncio.Lock()
        return self._write_lock

    def _abort_desynced_process(self, process: asyncio.subprocess.Process) -> tuple[asyncio.Task[None], ...]:
        """Immediately detach and terminate a subprocess whose stdin framing was interrupted mid-write."""
        detached_tasks: tuple[asyncio.Task[None], ...] = ()
        if self._process is process:
            self._process = None
            detached_tasks = tuple(task for task in (self._stdout_task, self._stderr_task) if task is not None)
            self._stdout_task = None
            self._stderr_task = None
        if process.stdin is not None and not process.stdin.is_closing():
            with contextlib.suppress(OSError, ProcessLookupError, RuntimeError):
                process.stdin.close()
        if process.returncode is None:
            with contextlib.suppress(ProcessLookupError, OSError):
                process.terminate()
        for task in detached_tasks:
            if not task.done():
                task.cancel()
        return detached_tasks

    def _is_process_healthy(self) -> bool:
        return (
            self._process is not None
            and self._process.returncode is None
            and self._stdout_task is not None
            and not self._stdout_task.done()
        )

    async def _terminate_process_if_alive(self, process: asyncio.subprocess.Process | None) -> None:
        if process is None or process.returncode is not None:
            return
        if process.stdin is not None and not process.stdin.is_closing():
            with contextlib.suppress(OSError, ProcessLookupError, asyncio.CancelledError, RuntimeError):
                process.stdin.close()
        with contextlib.suppress(ProcessLookupError, OSError):
            process.terminate()
        try:
            await asyncio.wait_for(process.wait(), timeout=2.0)
        except TimeoutError:
            with contextlib.suppress(ProcessLookupError, OSError):
                process.kill()
            with contextlib.suppress(OSError, ProcessLookupError, asyncio.CancelledError, RuntimeError):
                await process.wait()

    async def _ensure_running(self) -> None:
        if self._is_process_healthy():
            return
        lock = self._get_start_lock()
        async with lock:
            if self._closed:
                msg = "StdioIPCTransport has been closed"
                raise IPCError(msg)
            if self._is_process_healthy():
                return
            if self._started:
                if self._restart_count >= self._max_restarts:
                    raise IPCWorkerCrashError(
                        f"SSR stdio worker exceeded max restarts ({self._max_restarts})",
                        returncode=self._process.returncode if self._process is not None else None,
                        stderr_tail=tuple(self._stderr_lines),
                    )
                self._restart_count += 1
                logger.warning(
                    "Restarting crashed SSR stdio worker (attempt %d/%d)",
                    self._restart_count,
                    self._max_restarts,
                )
            await self._terminate_process_if_alive(self._process)
            await self._cancel_reader_tasks()
            await self._spawn_locked()
            self._started = True

    async def _spawn_locked(self) -> None:
        merged_env = {**os.environ, **self._env} if self._env is not None else None
        process = await asyncio.create_subprocess_exec(
            *self._command,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            cwd=self._cwd,
            env=merged_env,
            limit=self._max_line_bytes,
        )
        if self._closed:
            await self._terminate_process_if_alive(process)
            msg = "StdioIPCTransport has been closed"
            raise IPCError(msg)
        self._process = process
        self._stdout_task = asyncio.create_task(self._read_stdout_loop(process))
        self._stderr_task = asyncio.create_task(self._drain_stderr_loop(process))

    async def _read_stdout_loop(self, process: asyncio.subprocess.Process) -> None:
        stdout = process.stdout
        if stdout is None:
            return
        try:
            while True:
                line = await stdout.readline()
                if not line:
                    break
                stripped = line.strip()
                if not stripped:
                    continue
                try:
                    message = decode_json(stripped)
                except (ValueError, TypeError, msgspec.DecodeError) as exc:
                    logger.warning("Ignoring malformed NDJSON line from SSR worker: %s", exc)
                    continue
                if not isinstance(message, dict):
                    continue
                req_id = message.get("id")
                if type(req_id) is not int:
                    continue
                future = self._pending.pop(req_id, None)
                if future is None or future.done():
                    continue
                err = message.get("error")
                if err is not None:
                    err_msg = err.get("message", str(err)) if isinstance(err, dict) else str(err)
                    future.set_exception(IPCError(err_msg))
                elif "result" in message and isinstance(message["result"], dict):
                    future.set_result(message["result"])
                else:
                    future.set_result({k: v for k, v in message.items() if k != "id"})
        except asyncio.CancelledError:
            raise
        except (OSError, RuntimeError, ValueError) as exc:
            logger.warning("SSR stdio stdout reader failed: %s", exc)
        finally:
            if not self._closed:
                if process.returncode is None:
                    with contextlib.suppress(OSError, ProcessLookupError, asyncio.CancelledError, RuntimeError):
                        await asyncio.wait_for(process.wait(), timeout=0.2)
                if process.returncode is None:
                    await self._terminate_process_if_alive(process)
                if self._process is process:
                    self._process = None
                self._fail_all_pending(
                    IPCWorkerCrashError(
                        "SSR stdio worker terminated unexpectedly (EOF on stdout)",
                        returncode=process.returncode,
                        stderr_tail=tuple(self._stderr_lines),
                    )
                )

    async def _drain_stderr_loop(self, process: asyncio.subprocess.Process) -> None:
        stderr = process.stderr
        if stderr is None:
            return
        max_len = min(self._max_line_bytes, 16384)
        buf = bytearray()
        truncated = False
        try:
            while True:
                chunk = await stderr.read(4096)
                if not chunk:
                    if buf:
                        decoded = bytes(buf).decode("utf-8", errors="replace").rstrip("\r")
                        self._stderr_lines.append(decoded)
                    break
                start = 0
                while True:
                    nl = chunk.find(b"\n", start)
                    if nl == -1:
                        tail = chunk[start:]
                        if len(buf) < max_len:
                            room = max_len - len(buf)
                            buf.extend(tail[:room])
                            if len(tail) > room:
                                truncated = True
                        else:
                            truncated = True
                        break
                    part = chunk[start:nl]
                    if len(buf) < max_len:
                        room = max_len - len(buf)
                        buf.extend(part[:room])
                        if len(part) > room:
                            truncated = True
                    decoded = bytes(buf).decode("utf-8", errors="replace").rstrip("\r")
                    if truncated:
                        decoded = f"{decoded}... [truncated]"
                    self._stderr_lines.append(decoded)
                    buf.clear()
                    truncated = False
                    start = nl + 1
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.debug("SSR stdio stderr drain stopped", exc_info=True)

    async def _cancel_reader_tasks(self, tasks: "Sequence[asyncio.Task[None]] | None" = None) -> None:
        if tasks is None:
            target_tasks = tuple(task for task in (self._stdout_task, self._stderr_task) if task is not None)
            self._stdout_task = None
            self._stderr_task = None
        else:
            target_tasks = tuple(tasks)
        for task in target_tasks:
            if not task.done():
                task.cancel()
        for task in target_tasks:
            with contextlib.suppress(OSError, ProcessLookupError, asyncio.CancelledError, RuntimeError):
                await task

    def _fail_all_pending(self, exc: Exception) -> None:
        if not self._pending:
            return
        pending_items = list(self._pending.values())
        self._pending.clear()
        for future in pending_items:
            if not future.done():
                future.set_exception(exc)
