"""Shared ASGI response header helpers for Starlette and FastAPI offload middleware."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Sequence

__all__ = (
    "append_missing_byte_headers",
    "append_missing_headers",
    "append_missing_str_headers",
    "encode_str_headers",
    "get_header_value",
    "merge_vary_header",
    "set_content_length",
)


def encode_str_headers(headers: Sequence[tuple[str, str]]) -> list[tuple[bytes, bytes]]:
    """Encode string header pairs into lowercase latin-1 ASGI byte tuples."""
    return [(key.lower().encode("latin-1"), value.encode("latin-1")) for key, value in headers]


def merge_vary_header(target: list[tuple[bytes, bytes]], value: bytes) -> None:
    """Merge comma-separated ``Vary`` header tokens into ``target`` in place."""
    new_tokens = [tok.strip() for tok in value.decode("latin-1").split(",") if tok.strip()]
    if not new_tokens:
        return
    for idx, (key, existing_val) in enumerate(target):
        if key.lower() == b"vary":
            existing_str = existing_val.decode("latin-1").strip()
            if existing_str == "*":
                return
            existing_tokens = [tok.strip() for tok in existing_str.split(",") if tok.strip()]
            seen_lower = {tok.lower() for tok in existing_tokens}
            for tok in new_tokens:
                if tok == "*":
                    target[idx] = (b"vary", b"*")
                    return
                if tok.lower() not in seen_lower:
                    existing_tokens.append(tok)
                    seen_lower.add(tok.lower())
            target[idx] = (b"vary", ", ".join(existing_tokens).encode("latin-1"))
            return
    target.append((b"vary", ", ".join(new_tokens).encode("latin-1")))


def append_missing_headers(
    target: list[tuple[bytes, bytes]],
    additions: Sequence[tuple[bytes, bytes]],
) -> None:
    """Append missing byte header pairs to ``target`` in place, merging ``Vary`` tokens."""
    existing = {key.lower() for key, _ in target}
    for key, val in additions:
        key_lower = key.lower()
        if key_lower == b"vary":
            merge_vary_header(target, val)
            existing.add(b"vary")
        elif key_lower not in existing:
            target.append((key, val))
            existing.add(key_lower)


def append_missing_str_headers(
    base_headers: Sequence[tuple[str, str]],
    extra_headers: Sequence[tuple[str, str]],
) -> list[tuple[str, str]]:
    """Return a copy of ``base_headers`` with missing string headers from ``extra_headers`` appended."""
    existing = {key.lower() for key, _ in base_headers}
    merged = list(base_headers)
    for key, value in extra_headers:
        key_lower = key.lower()
        if key_lower not in existing:
            merged.append((key, value))
            existing.add(key_lower)
    return merged


def append_missing_byte_headers(
    base_headers: Sequence[tuple[bytes, bytes]],
    extra_headers: Sequence[tuple[str, str]],
) -> list[tuple[bytes, bytes]]:
    """Return a copy of ``base_headers`` with missing latin-1 encoded ``extra_headers`` appended."""
    existing = {key.lower() for key, _ in base_headers}
    merged = list(base_headers)
    for key, value in extra_headers:
        key_bytes = key.lower().encode("latin-1")
        if key_bytes not in existing:
            merged.append((key_bytes, value.encode("latin-1")))
            existing.add(key_bytes)
    return merged


def get_header_value(headers: Sequence[tuple[bytes, bytes]], name: bytes) -> bytes | None:
    """Return the first byte header value matching ``name`` case-insensitively, or ``None``."""
    target = name.lower()
    for key, val in headers:
        if key.lower() == target:
            return val
    return None


def set_content_length(headers: list[tuple[bytes, bytes]], length: int) -> None:
    """Set or replace the ``content-length`` header on ``headers`` in place."""
    val = str(length).encode("ascii")
    for idx, (key, _) in enumerate(headers):
        if key.lower() == b"content-length":
            headers[idx] = (b"content-length", val)
            return
    headers.append((b"content-length", val))
