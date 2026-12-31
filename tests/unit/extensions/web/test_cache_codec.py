"""Unit tests for shared framed and simple cache payload codecs."""

from collections.abc import Callable
from types import SimpleNamespace
from typing import Any, cast

import pytest

from vertebra.extensions.web.cache_codec import (
    DJANGO_CACHE_PREFIXES,
    FLASK_CACHE_PREFIXES,
    CacheCodecPrefixes,
    CacheSerializer,
    decode_framed_value,
    decode_simple_value,
    encode_framed_value,
    encode_simple_value,
    validate_serializer,
)


@pytest.mark.parametrize(
    ("prefixes", "serializer", "expected_prefix"),
    [
        (FLASK_CACHE_PREFIXES, "msgpack", b"vtb:fc:\x01"),
        (FLASK_CACHE_PREFIXES, "json", b"vtb:fc:\x02"),
        (DJANGO_CACHE_PREFIXES, "msgpack", b"vtb:mp:\x01"),
        (DJANGO_CACHE_PREFIXES, "json", b"vtb:js:\x01"),
    ],
)
def test_cache_codec_roundtrips_with_expected_prefix(
    prefixes: CacheCodecPrefixes,
    serializer: CacheSerializer,
    expected_prefix: bytes,
) -> None:
    """Verify framed encode/decode roundtrips and writes each family's wire prefix."""
    sample = {"name": "vertebra", "items": [1, 2, 3]}
    raw = encode_framed_value(sample, serializer, prefixes=prefixes)
    assert raw.startswith(expected_prefix)
    assert decode_framed_value(raw, serializer, prefixes=prefixes) == sample


@pytest.mark.parametrize("serializer", ["msgpack", "json"])
def test_cache_codec_rejects_cross_family_prefixes(serializer: CacheSerializer) -> None:
    """Verify FLASK_CACHE_PREFIXES rejects DJANGO_CACHE_PREFIXES payloads and vice versa."""
    django_raw = encode_framed_value({"k": "v"}, serializer, prefixes=DJANGO_CACHE_PREFIXES)
    flask_raw = encode_framed_value({"k": "v"}, serializer, prefixes=FLASK_CACHE_PREFIXES)

    with pytest.raises(ValueError):
        decode_framed_value(django_raw, serializer, prefixes=FLASK_CACHE_PREFIXES)
    with pytest.raises(ValueError):
        decode_framed_value(flask_raw, serializer, prefixes=DJANGO_CACHE_PREFIXES)


@pytest.mark.parametrize("prefixes", [FLASK_CACHE_PREFIXES, DJANGO_CACHE_PREFIXES])
@pytest.mark.parametrize(
    ("encoded_serializer", "decoder_serializer"),
    [
        ("msgpack", "json"),
        ("json", "msgpack"),
    ],
)
def test_cache_codec_rejects_cross_serializer_frames(
    prefixes: CacheCodecPrefixes,
    encoded_serializer: CacheSerializer,
    decoder_serializer: CacheSerializer,
) -> None:
    """Verify decode_framed_value rejects framed payloads from a different serializer."""
    payload = encode_framed_value({"secret": 1}, encoded_serializer, prefixes=prefixes)
    with pytest.raises(ValueError, match="Refusing to decode"):
        decode_framed_value(payload, decoder_serializer, prefixes=prefixes)


@pytest.mark.parametrize("legacy_pickle_frame", [b"vtb:fc:\x03payload", b"vtb:pk:\x01payload"])
@pytest.mark.parametrize("prefixes", [FLASK_CACHE_PREFIXES, DJANGO_CACHE_PREFIXES])
@pytest.mark.parametrize("serializer", ["msgpack", "json"])
def test_cache_codec_rejects_pickle_serializer_and_legacy_pickle_frames(
    legacy_pickle_frame: bytes,
    prefixes: CacheCodecPrefixes,
    serializer: CacheSerializer,
) -> None:
    """Verify pickle serializer is removed and legacy pickle frame prefixes fail decoding."""
    bad = cast("CacheSerializer", "pickle")
    with pytest.raises(ValueError, match="Unsupported cache serializer"):
        validate_serializer("pickle")
    with pytest.raises(ValueError, match="Unsupported cache serializer"):
        encode_framed_value({"k": "v"}, bad, prefixes=prefixes)
    with pytest.raises(ValueError, match="Unsupported cache serializer"):
        decode_framed_value(legacy_pickle_frame, bad, prefixes=prefixes)
    with pytest.raises(ValueError, match="Unsupported cache serializer"):
        encode_simple_value({"k": "v"}, bad)
    with pytest.raises(ValueError, match="Unsupported cache serializer"):
        decode_simple_value(b"{}", bad)
    with pytest.raises(ValueError):
        decode_framed_value(legacy_pickle_frame, serializer, prefixes=prefixes)


def test_cache_codec_counters_sentinels_and_response_hooks() -> None:
    """Verify ASCII integer counters, bools, None sentinel, response hooks, and missing prefixes."""
    counter_raw = encode_framed_value(99, "msgpack")
    assert counter_raw == b"99"
    assert decode_framed_value(counter_raw, "msgpack") == 99

    bool_raw = encode_framed_value(True, "msgpack")
    assert bool_raw != b"True"
    assert decode_framed_value(bool_raw, "msgpack") is True

    none_raw = encode_framed_value(None, "msgpack", allow_none_sentinel=True)
    assert none_raw == b"vtb:fc:\x00NONE"
    assert decode_framed_value(none_raw, "msgpack") is None

    with pytest.raises(ValueError, match="none_sentinel"):
        encode_framed_value(None, "msgpack", prefixes=DJANGO_CACHE_PREFIXES, allow_none_sentinel=True)

    resp_raw = encode_framed_value(
        SimpleNamespace(body=b"hello"),
        "msgpack",
        response_encoder=lambda obj: obj.body if hasattr(obj, "body") else None,
    )
    assert resp_raw.startswith(b"vtb:fc:\x04")
    assert decode_framed_value(resp_raw, "msgpack", response_decoder=lambda data: data.decode("utf-8")) == "hello"
    with pytest.raises(ValueError, match="response_decoder"):
        decode_framed_value(resp_raw, "msgpack")

    with pytest.raises(ValueError, match="response prefix"):
        encode_framed_value(
            SimpleNamespace(body=b"hello"),
            "msgpack",
            prefixes=DJANGO_CACHE_PREFIXES,
            response_encoder=lambda obj: obj.body,
        )

    with pytest.raises(ValueError, match="Unsupported cache serializer"):
        validate_serializer("yaml")


@pytest.mark.parametrize("serializer", ["json", "msgpack"])
@pytest.mark.parametrize("wrap", [bytes, bytearray, memoryview])
def test_decode_simple_value_accepts_buffer_types(
    serializer: CacheSerializer,
    wrap: Callable[[bytes], Any],
) -> None:
    """Verify decode_simple_value decodes bytes, bytearray, and memoryview without calling str()."""
    sample = {"count": 3, "tags": ["a", "b"]}
    encoded = encode_simple_value(sample, serializer)
    assert decode_simple_value(wrap(encoded), serializer) == sample


def test_simple_value_rejects_unknown_serializer() -> None:
    """Verify encode_simple_value and decode_simple_value reject unknown serializers with ValueError."""
    sample = {"count": 7, "tags": ["x", "y"]}
    unknown = cast("CacheSerializer", "unexpected")
    with pytest.raises(ValueError, match="Unsupported cache serializer"):
        encode_simple_value(sample, unknown)
    with pytest.raises(ValueError, match="Unsupported cache serializer"):
        decode_simple_value(b"{}", unknown)
