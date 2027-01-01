"""Shared RFC 6901 JSON Pointer encoding, decoding, and traversal helpers."""

from collections.abc import Collection, Mapping, Sequence
from typing import Any, Final
from urllib.parse import quote, unquote

__all__ = (
    "decode_json_pointer",
    "decode_json_pointer_token",
    "escape_json_pointer_fragment_token",
    "escape_json_pointer_token",
    "resolve_json_pointer",
)

_FRAGMENT_SAFE_CHARS: Final[str] = "-._~!$&'()*+,;=:@"


def escape_json_pointer_token(token: str) -> str:
    """Escape ``~`` and ``/`` in a single RFC 6901 JSON Pointer reference token."""
    return token.replace("~", "~0").replace("/", "~1")


def escape_json_pointer_fragment_token(token: str) -> str:
    """Escape an RFC 6901 JSON Pointer token and percent-encode URI fragment delimiters."""
    return quote(escape_json_pointer_token(token), safe=_FRAGMENT_SAFE_CHARS)


def decode_json_pointer_token(token: str) -> str:
    """Decode an RFC 6901 JSON Pointer reference token."""
    return token.replace("~1", "/").replace("~0", "~")


def decode_json_pointer(pointer: str, *, unquote_fragment: bool = True) -> list[str]:
    """Decode an RFC 6901 document pointer or URI fragment pointer into reference tokens.

    Accepts ``""`` and ``"/..."`` document pointers as well as ``"#"`` and ``"#/..."``
    URI fragment pointers. Raises ``ValueError`` for external or malformed pointers.
    """
    is_fragment = pointer.startswith("#")
    body = pointer[1:] if is_fragment else pointer
    if not body:
        return []
    if not body.startswith("/"):
        msg = f"Invalid JSON Pointer: {pointer!r}"
        raise ValueError(msg)
    should_unquote = is_fragment and unquote_fragment
    return [decode_json_pointer_token(unquote(token) if should_unquote else token) for token in body[1:].split("/")]


def resolve_json_pointer(
    root: Any,
    pointer: str,
    *,
    unquote_fragment: bool = True,
    allow_sequences: bool = True,
    list_only: bool = False,
    strict_array_index: bool = False,
    forbidden_tokens: Collection[str] | None = None,
) -> Any:
    """Resolve an RFC 6901 document or URI fragment pointer against ``root``.

    Raises ``ValueError`` for malformed pointers or non-numeric sequence indices,
    ``IndexError`` for out-of-range sequence indices, and ``KeyError`` when a mapping
    key is absent, a token is forbidden, or traversal hits a non-container.
    """
    current: Any = root
    for token in decode_json_pointer(pointer, unquote_fragment=unquote_fragment):
        if forbidden_tokens is not None and token in forbidden_tokens:
            raise KeyError(token)
        if isinstance(current, Mapping):
            if token not in current:
                raise KeyError(token)
            current = current[token]
            continue
        is_seq = allow_sequences and (
            isinstance(current, list)
            if list_only
            else isinstance(current, Sequence) and not isinstance(current, (str, bytes, bytearray))
        )
        if not is_seq:
            raise KeyError(token)
        if not _is_array_index(token, strict=strict_array_index):
            msg = f"Invalid array index {token!r} in JSON Pointer {pointer!r}"
            raise ValueError(msg)
        index = int(token)
        if index >= len(current):
            raise IndexError(index)
        current = current[index]
    return current


def _is_array_index(token: str, *, strict: bool) -> bool:
    if not token.isascii() or not token.isdigit():
        return False
    return not (strict and len(token) > 1 and token.startswith("0"))
