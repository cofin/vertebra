"""Unit tests for shared RFC 6901 JSON Pointer helpers in vertebra.utils.json_pointer."""

from typing import Any

import pytest

from vertebra.utils.json_pointer import (
    decode_json_pointer,
    decode_json_pointer_token,
    escape_json_pointer_fragment_token,
    escape_json_pointer_token,
    resolve_json_pointer,
)


@pytest.mark.parametrize(
    ("token", "expected"),
    [
        ("plain", "plain"),
        ("a~b", "a~0b"),
        ("a/b", "a~1b"),
        ("a~/b", "a~0~1b"),
        ("~01", "~001"),
    ],
)
def test_escape_json_pointer_token(token: str, expected: str) -> None:
    """Escape tilde before slash in RFC 6901 reference tokens."""
    assert escape_json_pointer_token(token) == expected


@pytest.mark.parametrize(
    ("token", "expected"),
    [
        ("plain", "plain"),
        ("Foo Bar", "Foo%20Bar"),
        ("a~b/c", "a~0b~1c"),
        ("chan#1?x", "chan%231%3Fx"),
        ("keep-._~!$&'()*+,;=:@", "keep-._~0!$&'()*+,;=:@"),
    ],
)
def test_escape_json_pointer_fragment_token(token: str, expected: str) -> None:
    """Escape RFC 6901 tokens and percent-encode URI fragment delimiters."""
    assert escape_json_pointer_fragment_token(token) == expected


@pytest.mark.parametrize(
    ("token", "expected"),
    [
        ("plain", "plain"),
        ("~1", "/"),
        ("~0", "~"),
        ("~01", "~1"),
        ("~10", "/0"),
        ("a~0b~1c", "a~b/c"),
    ],
)
def test_decode_json_pointer_token(token: str, expected: str) -> None:
    """Decode ~1 before ~0 so ~01 resolves to literal ~1."""
    assert decode_json_pointer_token(token) == expected


@pytest.mark.parametrize(
    ("pointer", "unquote_fragment", "expected"),
    [
        ("", True, []),
        ("#", True, []),
        ("/a/b", True, ["a", "b"]),
        ("#/a/b", True, ["a", "b"]),
        ("#/$defs/Foo%20Bar", True, ["$defs", "Foo Bar"]),
        ("#/$defs/Foo%20Bar", False, ["$defs", "Foo%20Bar"]),
        ("/$defs/Foo%20Bar", True, ["$defs", "Foo%20Bar"]),
        ("#/a~01/b~1c", True, ["a~1", "b/c"]),
        ("#/", True, [""]),
    ],
)
def test_decode_json_pointer(pointer: str, unquote_fragment: bool, expected: list[str]) -> None:
    """Decode document and URI fragment pointers with configurable fragment unquoting."""
    assert decode_json_pointer(pointer, unquote_fragment=unquote_fragment) == expected


@pytest.mark.parametrize("pointer", ["foo", "#foo", "a/b", "#a/b"])
def test_decode_json_pointer_rejects_malformed(pointer: str) -> None:
    """Reject non-empty pointers that omit the leading slash."""
    with pytest.raises(ValueError, match="Invalid JSON Pointer"):
        decode_json_pointer(pointer)


@pytest.mark.parametrize(
    ("pointer", "kwargs", "expected"),
    [
        ("", {}, "ROOT"),
        ("#", {}, "ROOT"),
        ("#/$defs/Foo%20Bar/type", {}, "string"),
        ("#/$defs/Foo%20Bar/type", {"unquote_fragment": False}, "MISSING_SENTINEL"),
        ("/keys/a~1b", {}, "slash"),
        ("/keys/m~0n", {}, "tilde"),
        ("/keys/~01", {}, "tilde_one"),
        ("/items/0", {"strict_array_index": True}, "first"),
        ("/items/01", {"strict_array_index": False}, "second"),
        ("/tuple/1", {"list_only": False}, "beta"),
    ],
)
def test_resolve_json_pointer_variants(
    pointer: str,
    kwargs: dict[str, Any],
    expected: Any,
) -> None:
    """Resolve RFC 6901 pointers across mappings, lists, tuples, and fragment encoding modes."""
    root: dict[str, Any] = {
        "$defs": {
            "Foo Bar": {"type": "string"},
            "Foo%20Bar": {"type": "MISSING_SENTINEL"},
        },
        "keys": {
            "a/b": "slash",
            "m~n": "tilde",
            "~1": "tilde_one",
        },
        "items": ["first", "second"],
        "tuple": ("alpha", "beta"),
    }
    if not pointer or pointer == "#":
        assert resolve_json_pointer(root, pointer, **kwargs) is root
        return
    assert resolve_json_pointer(root, pointer, **kwargs) == expected


@pytest.mark.parametrize(
    ("pointer", "kwargs", "exc_type"),
    [
        ("/missing", {}, KeyError),
        ("/scalar/sub", {}, KeyError),
        ("/text/0", {}, KeyError),
        ("/raw/0", {}, KeyError),
        ("/mutable/0", {}, KeyError),
        ("/tuple/0", {"list_only": True}, KeyError),
        ("/items/0", {"allow_sequences": False}, KeyError),
        ("/__proto__/pollute", {"forbidden_tokens": frozenset({"__proto__", "constructor"})}, KeyError),
        ("/constructor", {"forbidden_tokens": frozenset({"__proto__", "constructor"})}, KeyError),
        ("/items/5", {}, IndexError),
        ("/items/01", {"strict_array_index": True}, ValueError),
        ("/items/abc", {}, ValueError),
        ("/items/-1", {}, ValueError),
        ("/items/²", {}, ValueError),
        ("invalid", {}, ValueError),
    ],
)
def test_resolve_json_pointer_errors(
    pointer: str,
    kwargs: dict[str, Any],
    exc_type: type[Exception],
) -> None:
    """Raise KeyError, IndexError, or ValueError according to RFC 6901 traversal options."""
    root: dict[str, Any] = {
        "scalar": 42,
        "text": "abc",
        "raw": b"xyz",
        "mutable": bytearray(b"xyz"),
        "tuple": ("alpha", "beta"),
        "items": ["first", "second"],
        "__proto__": {"pollute": True},
        "constructor": "blocked",
    }
    with pytest.raises(exc_type):
        resolve_json_pointer(root, pointer, **kwargs)
