"""Portable POSIX shared-memory helpers for unit tests.

Linux exposes POSIX shared memory under ``/dev/shm`` while macOS keeps it in a kernel namespace
with a 31-byte name limit (``PSHMNAMLEN``), so tests probe segments through ``shm_open`` and keep
generated names short.
"""

import importlib
import mmap
import os
import uuid
from typing import Final

_POSIXSHMEM: Final = importlib.import_module("_posixshmem")


def unique_shm_name(tag: str) -> str:
    """Return a unique POSIX shared-memory name that fits the 31-byte macOS limit.

    Args:
        tag: Short ASCII label identifying the test (at most 12 bytes).

    Returns:
        A name shaped like ``/vtb-<tag>-<12 hex>``.

    Raises:
        ValueError: If ``tag`` would push the name past 31 bytes.
    """
    name = f"/vtb-{tag}-{uuid.uuid4().hex[:12]}"
    if len(name.encode()) > 31:
        msg = f"shared-memory test tag {tag!r} is too long for the macOS 31-byte name limit"
        raise ValueError(msg)
    return name


def shm_exists(name: str) -> bool:
    """Return whether a POSIX shared-memory segment is currently linked under ``name``.

    Args:
        name: Segment name with or without the leading ``/``.

    Returns:
        ``True`` when ``shm_open`` can attach to the segment.
    """
    try:
        fd = _POSIXSHMEM.shm_open(f"/{name.lstrip('/')}", os.O_RDONLY, mode=0o600)
    except FileNotFoundError:
        return False
    os.close(fd)
    return True


def read_shm_bytes(name: str) -> bytes:
    """Return the full mapped contents of a POSIX shared-memory segment.

    Args:
        name: Segment name with or without the leading ``/``.

    Returns:
        The segment bytes, including any page-size padding the platform applies.
    """
    fd = _POSIXSHMEM.shm_open(f"/{name.lstrip('/')}", os.O_RDONLY, mode=0o600)
    try:
        size = os.fstat(fd).st_size
        with mmap.mmap(fd, size, prot=mmap.PROT_READ) as mapped:
            return bytes(mapped)
    finally:
        os.close(fd)


def write_shm_bytes(name: str, data: bytes) -> None:
    """Create or replace a POSIX shared-memory segment holding ``data``.

    Args:
        name: Segment name with or without the leading ``/``.
        data: Non-empty payload copied into the segment.
    """
    fd = _POSIXSHMEM.shm_open(f"/{name.lstrip('/')}", os.O_CREAT | os.O_RDWR, mode=0o600)
    try:
        os.ftruncate(fd, len(data))
        with mmap.mmap(fd, len(data)) as mapped:
            mapped[:] = data
    finally:
        os.close(fd)
