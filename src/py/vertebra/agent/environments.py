"""Execution environment protocols and path-contained local workspace implementation."""

import asyncio
import os
import shutil
import signal
import tempfile
import time
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import suppress
from enum import StrEnum
from functools import partial
from pathlib import Path
from typing import BinaryIO, Literal, Protocol, Self, runtime_checkable

import anyio
import anyio.to_thread
import msgspec

from vertebra.agent.core.validation import require_positive_finite, require_positive_int

__all__ = (
    "AgentEnvironment",
    "EnvironmentFileEntry",
    "EnvironmentPathError",
    "EnvironmentScope",
    "ExecResult",
    "LocalEnvironment",
)

_DEFAULT_ENV_ALLOWLIST: tuple[str, ...] = (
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
_PIPE_READ_CHUNK_BYTES: int = 65_536
_TIMEOUT_DRAIN_SECONDS: float = 0.05


class EnvironmentScope(StrEnum):
    """Lifetime and sharing scope of an agent execution environment."""

    SHARED = "shared"
    USER = "user"
    SESSION = "session"


class EnvironmentPathError(ValueError):
    """Raised when an environment path escapes or violates the workspace root boundary."""


class EnvironmentFileEntry(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Metadata entry describing a file or directory inside an execution environment."""

    path: str
    """Workspace-relative POSIX path of the entry."""
    size: int
    """Byte size of the entry, or zero for directories."""
    is_dir: bool = False
    """Whether this entry represents a directory."""


class ExecResult(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Captured outcome of a subprocess command executed inside an environment."""

    exit_code: int
    """Process exit status code, or ``-1`` when terminated by timeout."""
    stdout: str
    """Decoded UTF-8 standard output captured up to the output byte limit."""
    stderr: str
    """Decoded UTF-8 standard error captured up to the output byte limit."""
    timed_out: bool = False
    """Whether the command exceeded ``timeout_seconds`` and was killed."""
    truncated: bool = False
    """Whether either ``stdout`` or ``stderr`` exceeded ``max_output_bytes``."""
    duration_ms: float = 0.0
    """Elapsed execution wall time in milliseconds."""


@runtime_checkable
class AgentEnvironment(Protocol):
    """Protocol implemented by local and sandboxed agent execution environments."""

    @property
    def scope(self) -> EnvironmentScope:
        """Return the sharing and lifecycle scope for this environment."""
        ...

    async def read_file(self, path: str, *, max_bytes: int | None = None) -> bytes:
        """Read the contents of a workspace file as raw bytes."""
        ...

    def read_file_stream(self, path: str, *, chunk_size: int = 65536) -> AsyncIterator[bytes]:
        """Yield workspace file contents in bounded byte chunks."""
        ...

    async def write_file(self, path: str, data: bytes | str, *, create_parents: bool = True) -> int:
        """Write raw bytes or UTF-8 text to a workspace file and return bytes written."""
        ...

    async def list_files(self, path: str = "", *, recursive: bool = False) -> list[EnvironmentFileEntry]:
        """List files and directories under ``path`` sorted by relative POSIX path."""
        ...

    async def exec(
        self,
        command: Sequence[str],
        *,
        cwd: str | None = None,
        timeout_seconds: float = 30.0,
        max_output_bytes: int = 65536,
        env: Mapping[str, str] | None = None,
    ) -> ExecResult:
        """Execute a command argument vector inside the environment."""
        ...

    async def release(self) -> None:
        """Release environment resources and delete any owned scratch workspace."""
        ...


class LocalEnvironment:
    """Workspace-contained local filesystem and subprocess execution environment.

    All file and working-directory paths are resolved relative to ``root`` and verified
    against traversal segments, absolute host paths, NUL bytes, and symlink escapes.
    Subprocess commands execute strictly via ``asyncio.create_subprocess_exec`` with an
    explicit environment allowlist and must only be used for trusted application commands.
    """

    def __init__(
        self,
        root: str | Path | None = None,
        *,
        scope: EnvironmentScope | Literal["shared", "user", "session"] = EnvironmentScope.SESSION,
        owns_root: bool | None = None,
        create_root: bool = True,
        max_read_bytes: int = 16_777_216,
        default_timeout_seconds: float = 30.0,
        default_max_output_bytes: int = 65_536,
        base_env: Mapping[str, str] | None = None,
    ) -> None:
        self._scope = EnvironmentScope(scope)
        self._max_read_bytes = require_positive_int(max_read_bytes, "max_read_bytes")
        self._default_timeout_seconds = require_positive_finite(
            default_timeout_seconds,
            "default_timeout_seconds",
        )
        self._default_max_output_bytes = require_positive_int(
            default_max_output_bytes,
            "default_max_output_bytes",
        )
        self._base_env: dict[str, str] | None = dict(base_env) if base_env is not None else None
        if root is None:
            resolved_root = Path(tempfile.mkdtemp(prefix="vertebra-env-"))
            self._owns_root = True if owns_root is None else bool(owns_root)
        else:
            candidate_root = Path(root)
            self._owns_root = False if owns_root is None else bool(owns_root)
            if create_root:
                candidate_root.mkdir(parents=True, exist_ok=True)
            elif not candidate_root.exists() or not candidate_root.is_dir():
                msg = f"Environment root directory does not exist: {candidate_root}"
                raise FileNotFoundError(msg)
            resolved_root = candidate_root
        self._root = resolved_root.resolve(strict=True)
        if not self._root.is_dir():
            msg = f"Environment root is not a directory: {self._root}"
            raise FileNotFoundError(msg)
        self._released = False

    @property
    def root(self) -> Path:
        """Return the canonicalized absolute workspace root directory."""
        return self._root

    @property
    def scope(self) -> EnvironmentScope:
        """Return the sharing and lifecycle scope for this environment."""
        return self._scope

    @property
    def released(self) -> bool:
        """Return True after ``release()`` has been called."""
        return self._released

    async def __aenter__(self) -> Self:
        self._ensure_active()
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        with anyio.CancelScope(shield=True):
            await self.aclose()

    async def read_file(self, path: str, *, max_bytes: int | None = None) -> bytes:
        """Read ``path`` as bytes off the event loop, enforcing ``max_bytes``."""
        limit = self._max_read_bytes if max_bytes is None else require_positive_int(max_bytes, "max_bytes")
        target = self._resolve_path(path)

        def _read_sync() -> bytes:
            if target.is_dir():
                msg = f"Path is a directory: {path}"
                raise IsADirectoryError(msg)
            with target.open("rb") as fp:
                data = fp.read(limit + 1)
            if len(data) > limit:
                msg = f"File {path!r} exceeds max_bytes limit of {limit}"
                raise ValueError(msg)
            return data

        return await anyio.to_thread.run_sync(_read_sync)

    async def read_file_stream(self, path: str, *, chunk_size: int = 65536) -> AsyncIterator[bytes]:
        """Yield ``path`` contents in chunks of at most ``chunk_size`` bytes."""
        validated_chunk_size = require_positive_int(chunk_size, "chunk_size")
        target = self._resolve_path(path)

        def _open_sync() -> BinaryIO:
            if target.is_dir():
                msg = f"Path is a directory: {path}"
                raise IsADirectoryError(msg)
            return target.open("rb")

        fp = await anyio.to_thread.run_sync(_open_sync)
        try:
            while True:
                chunk = await anyio.to_thread.run_sync(fp.read, validated_chunk_size)
                if not chunk:
                    break
                yield chunk
        finally:
            with anyio.CancelScope(shield=True):
                await anyio.to_thread.run_sync(fp.close)

    async def write_file(self, path: str, data: bytes | str, *, create_parents: bool = True) -> int:
        """Write ``data`` to ``path`` after re-verifying containment and return byte count."""
        target = self._resolve_path(path)
        payload = data.encode("utf-8") if isinstance(data, str) else bytes(data)

        def _write_sync() -> int:
            if create_parents:
                target.parent.mkdir(parents=True, exist_ok=True)
            resolved_target = target.resolve(strict=False)
            if not resolved_target.is_relative_to(self._root) or resolved_target == self._root:
                msg = f"Path escapes environment root: {path!r}"
                raise EnvironmentPathError(msg)
            if resolved_target.is_dir():
                msg = f"Path is a directory: {path}"
                raise IsADirectoryError(msg)
            return resolved_target.write_bytes(payload)

        return await anyio.to_thread.run_sync(_write_sync)

    async def list_files(self, path: str = "", *, recursive: bool = False) -> list[EnvironmentFileEntry]:
        """List workspace entries under ``path`` excluding symlinks escaping root."""
        directory = self._resolve_path(path, allow_root=True)

        def _list_sync() -> list[EnvironmentFileEntry]:
            if not directory.exists():
                msg = f"Directory does not exist: {path}"
                raise FileNotFoundError(msg)
            if not directory.is_dir():
                msg = f"Path is not a directory: {path}"
                raise NotADirectoryError(msg)
            entries: list[EnvironmentFileEntry] = []
            if recursive:
                for dirpath, dirnames, filenames in os.walk(directory, followlinks=False):
                    current = Path(dirpath)
                    entries.extend(
                        entry
                        for name in (*dirnames, *filenames)
                        if (entry := self._build_entry(current / name)) is not None
                    )
            else:
                entries.extend(entry for item in directory.iterdir() if (entry := self._build_entry(item)) is not None)
            entries.sort(key=lambda item: item.path)
            return entries

        return await anyio.to_thread.run_sync(_list_sync)

    async def exec(
        self,
        command: Sequence[str],
        *,
        cwd: str | None = None,
        timeout_seconds: float | None = None,
        max_output_bytes: int | None = None,
        env: Mapping[str, str] | None = None,
    ) -> ExecResult:
        """Execute ``command`` directly via ``create_subprocess_exec`` with bounded output."""
        self._ensure_active()
        if isinstance(command, (str, bytes, bytearray)):
            msg = "command must be an argument sequence, not a shell string or bytes"
            raise TypeError(msg)
        args = list(command)
        if not args:
            msg = "command must not be empty"
            raise ValueError(msg)
        effective_timeout = (
            self._default_timeout_seconds
            if timeout_seconds is None
            else require_positive_finite(timeout_seconds, "timeout_seconds")
        )
        effective_max_output = (
            self._default_max_output_bytes
            if max_output_bytes is None
            else require_positive_int(max_output_bytes, "max_output_bytes")
        )
        work_dir = self._resolve_path(cwd, allow_root=True) if cwd is not None else self._root

        def _validate_work_dir() -> None:
            if not work_dir.exists():
                msg = f"Working directory does not exist: {cwd}"
                raise FileNotFoundError(msg)
            if not work_dir.is_dir():
                msg = f"Working directory is not a directory: {cwd}"
                raise NotADirectoryError(msg)

        await anyio.to_thread.run_sync(_validate_work_dir)
        merged_env = self._build_child_env(env)
        started = time.monotonic()
        proc = await asyncio.create_subprocess_exec(
            *args,
            cwd=str(work_dir),
            env=merged_env,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            start_new_session=os.name != "nt",
        )
        stdout_capture = _BoundedPipeCapture()
        stderr_capture = _BoundedPipeCapture()
        stdout_task = asyncio.create_task(stdout_capture.drain(proc.stdout, effective_max_output))
        stderr_task = asyncio.create_task(stderr_capture.drain(proc.stderr, effective_max_output))
        timed_out = False
        try:
            async with asyncio.timeout(effective_timeout):
                await proc.wait()
                await stdout_task
                await stderr_task
        except TimeoutError:
            timed_out = True
            _kill_process_tree(proc)
            with anyio.CancelScope(shield=True):
                await proc.wait()
                await _finish_pipe_tasks((stdout_task, stderr_task), timeout=_TIMEOUT_DRAIN_SECONDS)
        except asyncio.CancelledError:
            _kill_process_tree(proc)
            with anyio.CancelScope(shield=True):
                await proc.wait()
                for task in (stdout_task, stderr_task):
                    if not task.done():
                        task.cancel()
                await asyncio.gather(stdout_task, stderr_task, return_exceptions=True)
            raise
        duration_ms = (time.monotonic() - started) * 1000.0
        exit_code = -1 if timed_out else (proc.returncode if proc.returncode is not None else -1)
        return ExecResult(
            exit_code=exit_code,
            stdout=bytes(stdout_capture.buffer).decode("utf-8", errors="replace"),
            stderr=bytes(stderr_capture.buffer).decode("utf-8", errors="replace"),
            timed_out=timed_out,
            truncated=stdout_capture.truncated or stderr_capture.truncated,
            duration_ms=duration_ms,
        )

    async def release(self) -> None:
        """Mark the environment released and remove its root directory when owned."""
        if self._released:
            return
        self._released = True
        if self._owns_root:
            await anyio.to_thread.run_sync(partial(shutil.rmtree, self._root, ignore_errors=True))

    async def aclose(self) -> None:
        """Close the environment and release any owned workspace resources."""
        await self.release()

    def _ensure_active(self) -> None:
        if self._released:
            msg = "LocalEnvironment has already been released"
            raise RuntimeError(msg)

    def _resolve_path(self, rel_path: str, *, allow_root: bool = False) -> Path:
        self._ensure_active()
        if "\x00" in rel_path:
            msg = "Environment path must not contain NUL bytes"
            raise EnvironmentPathError(msg)
        if rel_path.startswith("/") or Path(rel_path).is_absolute():
            msg = f"Absolute environment paths are rejected: {rel_path!r}"
            raise EnvironmentPathError(msg)
        candidate = (self._root / rel_path).resolve(strict=False)
        if not candidate.is_relative_to(self._root):
            msg = f"Path escapes environment root: {rel_path!r}"
            raise EnvironmentPathError(msg)
        if not allow_root and candidate == self._root:
            msg = "Path must target an entry inside the environment root"
            raise EnvironmentPathError(msg)
        return candidate

    def _build_entry(self, entry_path: Path) -> EnvironmentFileEntry | None:
        resolved = entry_path.resolve(strict=False)
        if not resolved.is_relative_to(self._root):
            return None
        try:
            is_dir = resolved.is_dir()
            size = 0 if is_dir else resolved.stat().st_size
        except OSError:
            return None
        return EnvironmentFileEntry(
            path=entry_path.relative_to(self._root).as_posix(),
            size=size,
            is_dir=is_dir,
        )

    def _build_child_env(self, env: Mapping[str, str] | None) -> dict[str, str]:
        if self._base_env is None:
            merged = {key: value for key in _DEFAULT_ENV_ALLOWLIST if (value := os.environ.get(key)) is not None}
        else:
            merged = dict(self._base_env)
        if env is not None:
            merged.update({str(key): str(value) for key, value in env.items()})
        return merged


class _BoundedPipeCapture:
    """Bounded in-memory pipe collector that drains excess output without deadlocking."""

    def __init__(self) -> None:
        self.buffer = bytearray()
        self.truncated = False

    async def drain(self, stream: asyncio.StreamReader | None, limit: int) -> None:
        """Read ``stream`` to EOF, keeping at most ``limit`` bytes in ``buffer``."""
        if stream is None:
            return
        while True:
            chunk = await stream.read(_PIPE_READ_CHUNK_BYTES)
            if not chunk:
                break
            remaining = limit - len(self.buffer)
            if remaining > 0:
                if len(chunk) > remaining:
                    self.buffer.extend(chunk[:remaining])
                    self.truncated = True
                else:
                    self.buffer.extend(chunk)
            else:
                self.truncated = True


def _kill_process_tree(proc: asyncio.subprocess.Process) -> None:
    if os.name != "nt":
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError, OSError):
            with suppress(ProcessLookupError):
                proc.kill()
        return
    with suppress(ProcessLookupError):
        proc.kill()


async def _finish_pipe_tasks(tasks: tuple[asyncio.Task[None], asyncio.Task[None]], *, timeout: float) -> None:
    pending = [task for task in tasks if not task.done()]
    if pending:
        with suppress(TimeoutError):
            await asyncio.wait_for(asyncio.gather(*pending, return_exceptions=True), timeout=timeout)
    for task in tasks:
        if not task.done():
            task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
