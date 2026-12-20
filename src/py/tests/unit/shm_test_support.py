r"""Portable shared-memory helpers for unit tests.

Linux exposes POSIX shared memory under ``/dev/shm``, macOS keeps it in a kernel namespace
with a 31-byte name limit (``PSHMNAMLEN``), and Windows exposes named section objects under
``Local\\...``.
"""

import atexit
import contextlib
import ctypes
import importlib
import mmap
import os
import sys
import threading
import uuid
from contextvars import ContextVar, Token
from typing import Any, Final

_POSIXSHMEM: Final[Any | None] = importlib.import_module("_posixshmem") if sys.platform != "win32" else None
_WIN32_FILE_MAP_READ: Final = 0x0004
_WIN32_HELD_SECTIONS: dict[str, mmap.mmap] = {}
_SHM_NAME_SINK_LOCK: Final[threading.Lock] = threading.Lock()
_SHM_NAME_SINK: Final[ContextVar[list[str] | None]] = ContextVar("_shm_name_sink", default=None)
_ACTIVE_SHM_NAME_SINKS: Final[list[tuple[Token[list[str] | None], list[str]]]] = []


def _release_win32_held_sections() -> None:
    while _WIN32_HELD_SECTIONS:
        _, mapped = _WIN32_HELD_SECTIONS.popitem()
        with contextlib.suppress(OSError, ValueError):
            mapped.close()


atexit.register(_release_win32_held_sections)


class _MemoryBasicInformation(ctypes.Structure):
    """Win32 ``MEMORY_BASIC_INFORMATION`` layout for querying mapped section sizes."""

    _fields_ = (
        [
            ("BaseAddress", ctypes.c_void_p),
            ("AllocationBase", ctypes.c_void_p),
            ("AllocationProtect", ctypes.c_uint32),
            ("PartitionId", ctypes.c_uint16),
            ("RegionSize", ctypes.c_size_t),
            ("State", ctypes.c_uint32),
            ("Protect", ctypes.c_uint32),
            ("Type", ctypes.c_uint32),
        ]
        if ctypes.sizeof(ctypes.c_void_p) == 8
        else [
            ("BaseAddress", ctypes.c_void_p),
            ("AllocationBase", ctypes.c_void_p),
            ("AllocationProtect", ctypes.c_uint32),
            ("RegionSize", ctypes.c_size_t),
            ("State", ctypes.c_uint32),
            ("Protect", ctypes.c_uint32),
            ("Type", ctypes.c_uint32),
        ]
    )


def _posix_shmem() -> Any:
    if _POSIXSHMEM is None:
        msg = "_posixshmem is unavailable on win32"
        raise RuntimeError(msg)
    return _POSIXSHMEM


def _win32_tagname(name: str) -> str:
    return f"Local\\{name.lstrip('/')}"


def _win32_kernel32() -> Any:
    if sys.platform == "win32":
        kernel32 = ctypes.windll.kernel32
        kernel32.OpenFileMappingW.argtypes = [ctypes.c_uint32, ctypes.c_int, ctypes.c_wchar_p]
        kernel32.OpenFileMappingW.restype = ctypes.c_void_p
        kernel32.MapViewOfFile.argtypes = [
            ctypes.c_void_p,
            ctypes.c_uint32,
            ctypes.c_uint32,
            ctypes.c_uint32,
            ctypes.c_size_t,
        ]
        kernel32.MapViewOfFile.restype = ctypes.c_void_p
        kernel32.VirtualQuery.argtypes = [ctypes.c_void_p, ctypes.c_void_p, ctypes.c_size_t]
        kernel32.VirtualQuery.restype = ctypes.c_size_t
        kernel32.UnmapViewOfFile.argtypes = [ctypes.c_void_p]
        kernel32.UnmapViewOfFile.restype = ctypes.c_int
        kernel32.CloseHandle.argtypes = [ctypes.c_void_p]
        kernel32.CloseHandle.restype = ctypes.c_int
        return kernel32
    msg = "kernel32 is only available on win32"
    raise RuntimeError(msg)


def bind_shm_name_sink(sink: list[str]) -> Token[list[str] | None]:
    """Bind a list sink to record names issued by ``unique_shm_name`` during a test.

    Tracks the sink in both a ``ContextVar`` and a lock-protected active stack so raw
    ``threading.Thread`` workers that do not copy context variables still record names.
    """
    token = _SHM_NAME_SINK.set(sink)
    with _SHM_NAME_SINK_LOCK:
        _ACTIVE_SHM_NAME_SINKS.append((token, sink))
    return token


def reset_shm_name_sink(token: Token[list[str] | None]) -> None:
    """Restore the previous shared-memory name sink binding."""
    with _SHM_NAME_SINK_LOCK:
        for idx in range(len(_ACTIVE_SHM_NAME_SINKS) - 1, -1, -1):
            if _ACTIVE_SHM_NAME_SINKS[idx][0] is token:
                del _ACTIVE_SHM_NAME_SINKS[idx]
                break
    _SHM_NAME_SINK.reset(token)


def unique_shm_name(tag: str) -> str:
    """Return a unique POSIX shared-memory name that fits the 31-byte macOS limit.

    Args:
        tag: Short ASCII label identifying the test (at most 13 bytes).

    Returns:
        A name shaped like ``/vtb-<tag>-<12 hex>``.

    Raises:
        ValueError: If ``tag`` would push the name past 31 bytes.
    """
    name = f"/vtb-{tag}-{uuid.uuid4().hex[:12]}"
    if len(name.encode()) > 31:
        msg = f"shared-memory test tag {tag!r} is too long for the macOS 31-byte name limit"
        raise ValueError(msg)
    sink = _SHM_NAME_SINK.get()
    with _SHM_NAME_SINK_LOCK:
        if sink is None and _ACTIVE_SHM_NAME_SINKS:
            sink = _ACTIVE_SHM_NAME_SINKS[-1][1]
        if sink is not None:
            sink.append(name)
    return name


def shm_exists(name: str) -> bool:
    """Return whether a shared-memory segment is currently linked under ``name``.

    Args:
        name: Segment name with or without the leading ``/``, or a Windows temp path.

    Returns:
        ``True`` when the segment can be opened for reading.
    """
    if sys.platform == "win32":
        if os.sep in name or ":" in name:
            return os.path.exists(name)
        kernel32 = _win32_kernel32()
        handle = kernel32.OpenFileMappingW(_WIN32_FILE_MAP_READ, False, _win32_tagname(name))
        if not handle:
            return False
        kernel32.CloseHandle(handle)
        return True
    try:
        fd = _posix_shmem().shm_open(f"/{name.lstrip('/')}", os.O_RDONLY, mode=0o600)
    except FileNotFoundError:
        return False
    os.close(fd)
    return True


def read_shm_bytes(name: str) -> bytes:
    """Return the full mapped contents of a shared-memory segment.

    Args:
        name: Segment name with or without the leading ``/``, or a Windows temp path.

    Returns:
        The segment bytes, including any page-size padding the platform applies.
    """
    if sys.platform == "win32":
        if os.sep in name or ":" in name:
            with open(name, "rb") as fh:
                return fh.read()
        kernel32 = _win32_kernel32()
        tagname = _win32_tagname(name)
        handle = kernel32.OpenFileMappingW(_WIN32_FILE_MAP_READ, False, tagname)
        if not handle:
            raise FileNotFoundError(name)
        try:
            view = kernel32.MapViewOfFile(handle, _WIN32_FILE_MAP_READ, 0, 0, 0)
            if not view:
                msg = f"failed to map Windows shared-memory segment {tagname!r}"
                raise OSError(msg)
            try:
                mbi = _MemoryBasicInformation()
                if kernel32.VirtualQuery(view, ctypes.byref(mbi), ctypes.sizeof(mbi)) == 0:
                    msg = f"failed to query Windows shared-memory segment {tagname!r}"
                    raise OSError(msg)
                return ctypes.string_at(view, mbi.RegionSize)
            finally:
                kernel32.UnmapViewOfFile(view)
        finally:
            kernel32.CloseHandle(handle)
    fd = _posix_shmem().shm_open(f"/{name.lstrip('/')}", os.O_RDONLY, mode=0o600)
    try:
        size = os.fstat(fd).st_size
        with mmap.mmap(fd, size, prot=mmap.PROT_READ) as mapped:
            return bytes(mapped)
    finally:
        os.close(fd)


def write_shm_bytes(name: str, data: bytes) -> None:
    """Create or replace a shared-memory segment holding ``data``.

    Args:
        name: Segment name with or without the leading ``/``.
        data: Non-empty payload copied into the segment.
    """
    if sys.platform == "win32":
        if not data:
            msg = "shared-memory payload must be non-empty"
            raise ValueError(msg)
        tagname = _win32_tagname(name)
        prior = _WIN32_HELD_SECTIONS.pop(tagname, None)
        if prior is not None:
            with contextlib.suppress(OSError, ValueError):
                prior.close()
        mapped = mmap.mmap(-1, len(data), tagname=tagname)
        try:
            mapped[:] = data
        except BaseException:
            mapped.close()
            raise
        _WIN32_HELD_SECTIONS[tagname] = mapped
        return
    fd = _posix_shmem().shm_open(f"/{name.lstrip('/')}", os.O_CREAT | os.O_RDWR, mode=0o600)
    try:
        os.ftruncate(fd, len(data))
        with mmap.mmap(fd, len(data)) as mapped:
            mapped[:] = data
    finally:
        os.close(fd)


def unlink_shm(name: str) -> None:
    """Unlink a shared-memory segment or close any Windows mapping held by ``write_shm_bytes``.

    Args:
        name: Segment name with or without the leading ``/``.
    """
    if sys.platform == "win32":
        held = _WIN32_HELD_SECTIONS.pop(_win32_tagname(name), None)
        if held is not None:
            with contextlib.suppress(OSError, ValueError):
                held.close()
        return
    with contextlib.suppress(FileNotFoundError):
        _posix_shmem().shm_unlink(f"/{name.lstrip('/')}")
