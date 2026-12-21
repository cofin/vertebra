"""Extraction and trailer verification logic for VTB1FILE executables."""

import hashlib
import importlib
import io
import os
import pathlib
import struct
import sys
import tarfile
import zlib
from pathlib import Path
from typing import IO

TRAILER_MAGIC: bytes = b"VTB1FILE"
TRAILER_STRUCT: struct.Struct = struct.Struct("<8sQ32s")
TRAILER_SIZE: int = TRAILER_STRUCT.size
_HASH_CHUNK_SIZE: int = 65536


def inspect_trailer_file(binary_path: Path) -> tuple[int, int, str]:
    """Inspect and verify the 48-byte trailer by seeking to EOF and stream-hashing the payload.

    Returns:
        A tuple of (payload_size, stub_size, hex_digest).
    """
    with binary_path.open("rb") as handle:
        payload_size, payload_start, digest = _read_trailer(handle)
        hasher = hashlib.sha256()
        handle.seek(payload_start)
        remaining = payload_size
        while remaining > 0:
            chunk = handle.read(min(_HASH_CHUNK_SIZE, remaining))
            if not chunk:
                msg = "Corrupt onefile payload length in trailer"
                raise ValueError(msg)
            hasher.update(chunk)
            remaining -= len(chunk)
        if hasher.digest() != digest:
            msg = "Onefile SHA-256 payload digest mismatch"
            raise ValueError(msg)
        return payload_size, payload_start, digest.hex()


def decompress_payload(payload: bytes) -> bytes:
    """Decompress a ZSTD or ZLIB payload slice."""
    tag = payload[:4]
    body = payload[4:]
    if tag == b"ZSTD":
        zstd = importlib.import_module("zstandard")
        decompressor = zstd.ZstdDecompressor()
        return bytes(decompressor.decompress(body))
    if tag == b"ZLIB":
        return zlib.decompress(body)
    msg = f"Unknown onefile compression header: {tag!r}"
    raise ValueError(msg)


def extract_payload_archive(binary_path: Path, cache_root: Path) -> Path:
    """Verify trailer and extract archive to cache_root from a single open file descriptor."""
    with binary_path.open("rb") as handle:
        payload_size, stub_size, digest = _read_trailer(handle)
        handle.seek(stub_size)
        payload = handle.read(payload_size)
    if len(payload) != payload_size:
        msg = "Corrupt onefile payload length in trailer"
        raise ValueError(msg)
    if hashlib.sha256(payload).digest() != digest:
        msg = "Onefile SHA-256 payload digest mismatch"
        raise ValueError(msg)
    tar_bytes = decompress_payload(payload)

    dest_root = cache_root.resolve()
    dest_root.mkdir(parents=True, exist_ok=True)
    with tarfile.open(fileobj=io.BytesIO(tar_bytes), mode="r:") as tar:
        for member in tar.getmembers():
            target_path = (dest_root / member.name).resolve()
            if dest_root not in target_path.parents and target_path != dest_root:
                msg = f"Unsafe member path in onefile archive: {member.name}"
                raise RuntimeError(msg)
            tar.extract(member, path=dest_root, filter="data")
    return dest_root


def _read_trailer(handle: IO[bytes]) -> tuple[int, int, bytes]:
    """Read and validate the 48-byte VTB1FILE trailer from an open binary stream."""
    handle.seek(0, os.SEEK_END)
    file_size = handle.tell()
    if file_size < TRAILER_SIZE:
        msg = f"Binary too small to contain VTB1FILE trailer: {file_size} bytes"
        raise ValueError(msg)
    handle.seek(-TRAILER_SIZE, os.SEEK_END)
    trailer = handle.read(TRAILER_SIZE)
    if len(trailer) != TRAILER_SIZE:
        msg = f"Binary too small to contain VTB1FILE trailer: {len(trailer)} bytes"
        raise ValueError(msg)
    magic, payload_size, digest = TRAILER_STRUCT.unpack(trailer)
    if magic != TRAILER_MAGIC:
        msg = f"Invalid onefile trailer magic: {magic!r}"
        raise ValueError(msg)
    payload_start = file_size - TRAILER_SIZE - int(payload_size)
    if payload_start < 0:
        msg = "Corrupt onefile payload length in trailer"
        raise ValueError(msg)
    return int(payload_size), payload_start, bytes(digest)


if __name__ == "__main__":
    if len(sys.argv) >= 3:
        extract_payload_archive(pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2]))
