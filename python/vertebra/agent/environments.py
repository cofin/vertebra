"""Execution environment protocols and path-contained local workspace implementation."""

import asyncio
import errno
import os
import shutil
import signal
import stat
import tempfile
import time
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import suppress
from enum import StrEnum
from functools import partial
from pathlib import Path
from typing import BinaryIO, Literal, NoReturn, Protocol, Self, runtime_checkable

import msgspec

from vertebra.agent.core.validation import require_positive_finite, require_positive_int
from vertebra.utils.concurrency import run_sync, shield_cleanup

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
_O_CLOEXEC: int = getattr(os, "O_CLOEXEC", 0)
_O_NOFOLLOW: int = getattr(os, "O_NOFOLLOW", 0)
_O_DIRECTORY: int = getattr(os, "O_DIRECTORY", 0)
_SUPPORTS_DIR_FD_NOFOLLOW: bool = (
    os.name == "posix" and _O_NOFOLLOW != 0 and _O_DIRECTORY != 0 and os.open in os.supports_dir_fd
)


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

    On POSIX systems, file reads, writes, and listings walk each path segment from the
    workspace root directory descriptor with ``O_NOFOLLOW`` and ``O_CLOEXEC`` (and
    ``O_DIRECTORY`` for intermediate segments), preventing symlink swaps between path
    validation and file open. Subprocess commands execute strictly via
    ``asyncio.create_subprocess_exec`` with an explicit environment allowlist and must
    only be used for trusted application commands.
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
        await shield_cleanup(self.aclose())

    async def read_file(self, path: str, *, max_bytes: int | None = None) -> bytes:
        """Read ``path`` as bytes off the event loop, enforcing ``max_bytes``."""
        limit = self._max_read_bytes if max_bytes is None else require_positive_int(max_bytes, "max_bytes")
        parts = self._parse_relative_parts(path, allow_root=False)

        def _read_sync() -> bytes:
            with self._open_leaf_file(parts, original_path=path, mode="rb") as fp:
                data = fp.read(limit + 1)
            if len(data) > limit:
                msg = f"File {path!r} exceeds max_bytes limit of {limit}"
                raise ValueError(msg)
            return data

        return await run_sync(_read_sync)

    async def read_file_stream(self, path: str, *, chunk_size: int = 65536) -> AsyncIterator[bytes]:
        """Yield ``path`` contents in chunks of at most ``chunk_size`` bytes."""
        validated_chunk_size = require_positive_int(chunk_size, "chunk_size")
        parts = self._parse_relative_parts(path, allow_root=False)
        fp = await run_sync(partial(self._open_leaf_file, parts, original_path=path, mode="rb"))
        try:
            while True:
                chunk = await run_sync(fp.read, validated_chunk_size)
                if not chunk:
                    break
                yield chunk
        finally:
            await shield_cleanup(run_sync(fp.close))

    async def write_file(self, path: str, data: bytes | str, *, create_parents: bool = True) -> int:
        """Write ``data`` to ``path`` without following symlinks and return byte count."""
        parts = self._parse_relative_parts(path, allow_root=False)
        payload = data.encode("utf-8") if isinstance(data, str) else bytes(data)

        def _write_sync() -> int:
            with self._open_leaf_file(parts, original_path=path, mode="wb", create_parents=create_parents) as fp:
                fp.write(payload)
            return len(payload)

        return await run_sync(_write_sync)

    async def list_files(self, path: str = "", *, recursive: bool = False) -> list[EnvironmentFileEntry]:
        """List workspace entries under ``path`` excluding symlinks."""
        parts = self._parse_relative_parts(path, allow_root=True)

        def _list_sync() -> list[EnvironmentFileEntry]:
            if _SUPPORTS_DIR_FD_NOFOLLOW:
                start_fd = self._open_dir_fd(parts, create_missing=False, original_path=path)
                try:
                    return self._list_dir_fd_entries(start_fd, parts, recursive=recursive)
                finally:
                    os.close(start_fd)

            directory = self._resolve_path(path, allow_root=True)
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

        return await run_sync(_list_sync)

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
        cwd_parts = self._parse_relative_parts(cwd, allow_root=True) if cwd is not None else ()
        work_dir = self._root.joinpath(*cwd_parts) if cwd_parts else self._root

        def _validate_work_dir() -> None:
            if _SUPPORTS_DIR_FD_NOFOLLOW:
                dir_fd = self._open_dir_fd(cwd_parts, create_missing=False, original_path=cwd or "")
                os.close(dir_fd)
                return
            resolved_dir = self._resolve_path(cwd, allow_root=True) if cwd is not None else self._root
            if not resolved_dir.exists():
                msg = f"Working directory does not exist: {cwd}"
                raise FileNotFoundError(msg)
            if not resolved_dir.is_dir():
                msg = f"Working directory is not a directory: {cwd}"
                raise NotADirectoryError(msg)

        await run_sync(_validate_work_dir)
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

            async def _cleanup_timeout() -> None:
                await proc.wait()
                await _finish_pipe_tasks((stdout_task, stderr_task), timeout=_TIMEOUT_DRAIN_SECONDS)

            await shield_cleanup(_cleanup_timeout())
        except asyncio.CancelledError:
            _kill_process_tree(proc)

            async def _cleanup_cancel() -> None:
                await proc.wait()
                for task in (stdout_task, stderr_task):
                    if not task.done():
                        task.cancel()
                await asyncio.gather(stdout_task, stderr_task, return_exceptions=True)

            await shield_cleanup(_cleanup_cancel())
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
            await run_sync(partial(shutil.rmtree, self._root, ignore_errors=True))

    async def aclose(self) -> None:
        """Close the environment and release any owned workspace resources."""
        await self.release()

    def _ensure_active(self) -> None:
        if self._released:
            msg = "LocalEnvironment has already been released"
            raise RuntimeError(msg)

    def _parse_relative_parts(self, rel_path: str, *, allow_root: bool = False) -> tuple[str, ...]:
        self._ensure_active()
        if "\x00" in rel_path:
            msg = "Environment path must not contain NUL bytes"
            raise EnvironmentPathError(msg)
        raw_path = Path(rel_path)
        if rel_path.startswith("/") or raw_path.is_absolute() or raw_path.anchor:
            msg = f"Absolute environment paths are rejected: {rel_path!r}"
            raise EnvironmentPathError(msg)
        parts: list[str] = []
        for segment in raw_path.parts:
            if segment in ("", "."):
                continue
            if segment == "..":
                if not parts:
                    msg = f"Path escapes environment root: {rel_path!r}"
                    raise EnvironmentPathError(msg)
                parts.pop()
                continue
            parts.append(segment)
        if not allow_root and not parts:
            msg = "Path must target an entry inside the environment root"
            raise EnvironmentPathError(msg)
        if not allow_root and rel_path.endswith(("/", "\\")):
            msg = f"Path is a directory: {rel_path}"
            raise IsADirectoryError(msg)
        return tuple(parts)

    def _open_dir_fd(
        self,
        segments: tuple[str, ...],
        *,
        create_missing: bool,
        original_path: str,
    ) -> int:
        dir_flags = os.O_RDONLY | _O_DIRECTORY | _O_NOFOLLOW | _O_CLOEXEC
        try:
            dir_fd = os.open(self._root, dir_flags)
        except OSError as exc:
            if exc.errno == errno.ELOOP:
                msg = f"Environment root is a symlink: {self._root}"
                raise EnvironmentPathError(msg) from exc
            raise
        try:
            for segment in segments:
                try:
                    next_fd = os.open(segment, dir_flags, dir_fd=dir_fd)
                except OSError as exc:
                    if exc.errno == errno.ENOENT and create_missing:
                        with suppress(FileExistsError):
                            os.mkdir(segment, 0o777, dir_fd=dir_fd)
                        try:
                            next_fd = os.open(segment, dir_flags, dir_fd=dir_fd)
                        except OSError as inner_exc:
                            self._raise_dir_open_error(
                                inner_exc,
                                segment,
                                dir_fd=dir_fd,
                                original_path=original_path,
                            )
                    else:
                        self._raise_dir_open_error(exc, segment, dir_fd=dir_fd, original_path=original_path)
                os.close(dir_fd)
                dir_fd = next_fd
        except BaseException:
            os.close(dir_fd)
            raise
        return dir_fd

    def _raise_dir_open_error(
        self,
        exc: OSError,
        segment: str,
        *,
        dir_fd: int,
        original_path: str,
    ) -> NoReturn:
        if exc.errno == errno.ELOOP:
            msg = f"Path escapes environment root via symlink: {original_path!r}"
            raise EnvironmentPathError(msg) from exc
        if exc.errno == errno.ENOTDIR:
            with suppress(OSError):
                if stat.S_ISLNK(os.lstat(segment, dir_fd=dir_fd).st_mode):
                    msg = f"Path escapes environment root via symlink: {original_path!r}"
                    raise EnvironmentPathError(msg) from exc
        raise exc

    def _open_leaf_file(
        self,
        parts: tuple[str, ...],
        *,
        original_path: str,
        mode: Literal["rb", "wb"],
        create_parents: bool = False,
    ) -> BinaryIO:
        if _SUPPORTS_DIR_FD_NOFOLLOW:
            parent_fd = self._open_dir_fd(parts[:-1], create_missing=create_parents, original_path=original_path)
            leaf = parts[-1]
            fd: int | None = None
            try:
                if mode == "rb":
                    fd = os.open(leaf, os.O_RDONLY | _O_NOFOLLOW | _O_CLOEXEC, dir_fd=parent_fd)
                    if stat.S_ISDIR(os.fstat(fd).st_mode):
                        msg = f"Path is a directory: {original_path}"
                        raise IsADirectoryError(msg)
                else:
                    fd = os.open(
                        leaf,
                        os.O_WRONLY | os.O_CREAT | os.O_TRUNC | _O_NOFOLLOW | _O_CLOEXEC,
                        0o666,
                        dir_fd=parent_fd,
                    )
                fp = os.fdopen(fd, mode)
                fd = None
            except OSError as exc:
                if exc.errno == errno.ELOOP:
                    msg = f"Path escapes environment root via symlink: {original_path!r}"
                    raise EnvironmentPathError(msg) from exc
                if exc.errno == errno.EISDIR:
                    msg = f"Path is a directory: {original_path}"
                    raise IsADirectoryError(msg) from exc
                raise
            else:
                return fp
            finally:
                if fd is not None:
                    os.close(fd)
                os.close(parent_fd)

        target = self._resolve_path(original_path)
        if mode == "wb":
            if create_parents:
                target.parent.mkdir(parents=True, exist_ok=True)
            resolved_target = target.resolve(strict=False)
            if not resolved_target.is_relative_to(self._root) or resolved_target == self._root:
                msg = f"Path escapes environment root: {original_path!r}"
                raise EnvironmentPathError(msg)
            if resolved_target.is_dir():
                msg = f"Path is a directory: {original_path}"
                raise IsADirectoryError(msg)
            return resolved_target.open("wb")
        if target.is_dir():
            msg = f"Path is a directory: {original_path}"
            raise IsADirectoryError(msg)
        return target.open("rb")

    def _list_dir_fd_entries(
        self,
        start_fd: int,
        prefix_parts: tuple[str, ...],
        *,
        recursive: bool,
    ) -> list[EnvironmentFileEntry]:
        entries: list[EnvironmentFileEntry] = []
        dir_flags = os.O_RDONLY | _O_DIRECTORY | _O_NOFOLLOW | _O_CLOEXEC
        pending: list[tuple[int, tuple[str, ...], bool]] = [(start_fd, prefix_parts, False)]
        try:
            while pending:
                cur_fd, cur_prefix, owns_fd = pending.pop()
                try:
                    with os.scandir(cur_fd) as scanner:
                        for item in scanner:
                            try:
                                info = item.stat(follow_symlinks=False)
                            except OSError:
                                continue
                            if stat.S_ISLNK(info.st_mode):
                                continue
                            is_dir = stat.S_ISDIR(info.st_mode)
                            child_parts = (*cur_prefix, item.name)
                            entries.append(
                                EnvironmentFileEntry(
                                    path="/".join(child_parts),
                                    size=0 if is_dir else info.st_size,
                                    is_dir=is_dir,
                                )
                            )
                            if recursive and is_dir:
                                with suppress(OSError):
                                    child_fd = os.open(item.name, dir_flags, dir_fd=cur_fd)
                                    pending.append((child_fd, child_parts, True))
                finally:
                    if owns_fd:
                        os.close(cur_fd)
        finally:
            for remaining_fd, _, owns_fd in pending:
                if owns_fd:
                    os.close(remaining_fd)
        entries.sort(key=lambda item: item.path)
        return entries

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
