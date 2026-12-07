"""Unit tests for agent core cursor pagination encoding and validation."""

import sys
from typing import Any

import pytest

from vertebra.agent.core.cursor import (
    decode_cursor,
    encode_cursor,
    paginate_sequence,
)
from vertebra.agent.core.jsonrpc import (
    INVALID_PARAMS,
    JSONRPCException,
)


def test_cursor_pagination_roundtrip_and_invalid_cursor() -> None:
    """Test cursor pagination round-trip and validation rejection."""
    items = list(range(105))

    page1 = paginate_sequence(items, cursor=None, page_size=50)
    assert len(page1.items) == 50
    assert page1.items[0] == 0
    assert page1.items[-1] == 49
    assert page1.next_cursor is not None

    page2 = paginate_sequence(items, cursor=page1.next_cursor, page_size=50)
    assert len(page2.items) == 50
    assert page2.items[0] == 50
    assert page2.items[-1] == 99
    assert page2.next_cursor is not None

    page3 = paginate_sequence(items, cursor=page2.next_cursor, page_size=50)
    assert len(page3.items) == 5
    assert page3.items[0] == 100
    assert page3.items[-1] == 104
    assert page3.next_cursor is None

    cursor_val = encode_cursor(42)
    assert decode_cursor(cursor_val) == 42

    with pytest.raises(JSONRPCException) as exc_info:
        decode_cursor("invalid-base64-not-prefixed")
    assert exc_info.value.error.code == INVALID_PARAMS

    with pytest.raises(JSONRPCException) as exc_info2:
        decode_cursor("")
    assert exc_info2.value.error.code == INVALID_PARAMS


@pytest.mark.parametrize(
    "bad_cursor",
    [
        "",
        "a" * 65,
        "b2Zmc2V0OjA=",
        "b2Zmc2V0OjAx",
        "b2Zmc2V0Oi0x",
        "b2Zmc2V0OsK1",
        "b2Zmc2V0Ojk5OTk5OTk5OTk5OTk5OTk5OTk5OTk5OTk5OTk5",
        "bm90b2Zmc2V0",
    ],
)
def test_decode_cursor_rejects_non_canonical_and_oversized_tokens(bad_cursor: str) -> None:
    """Reject padded, leading-zero, negative, non-ASCII, overflowing, and oversized cursors."""
    with pytest.raises(JSONRPCException):
        decode_cursor(bad_cursor)


@pytest.mark.parametrize("bad_offset", [True, False, -1, sys.maxsize + 1])
def test_encode_cursor_rejects_invalid_offsets(bad_offset: Any) -> None:
    """Reject booleans, negative integers, and offsets above sys.maxsize."""
    with pytest.raises(ValueError):
        encode_cursor(bad_offset)
