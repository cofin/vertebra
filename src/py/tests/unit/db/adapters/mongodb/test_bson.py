"""Runtime tests for vertebra._mongodb module flags, exports, BSON wrappers, and codec functions."""

import datetime
import decimal
import re
import uuid
from typing import Any

import pytest

from vertebra._vertebra import DataError
from vertebra.typing import ImproperConfigurationError

_mongodb: Any = pytest.importorskip("vertebra._mongodb")


def _nested_document(depth: int) -> dict[str, Any]:
    """Build a nested dictionary chain of the requested depth."""
    current: dict[str, Any] = {"leaf": 1}
    for _ in range(depth):
        current = {"nested": current}
    return current


def test_module_flags_and_all_exports_resolve() -> None:
    """Verify module-level free-threading/feature flags and every __all__ export resolve."""
    assert _mongodb.GIL_USED is False
    assert isinstance(_mongodb.FREE_THREADED, bool)
    assert _mongodb.AWS_AUTH_COMPILED is False
    assert isinstance(_mongodb.GSSAPI_AUTH_COMPILED, bool)
    assert isinstance(_mongodb.__version__, str)
    assert len(_mongodb.__version__) > 0

    exports = list(_mongodb.__all__)
    assert exports == sorted(exports)
    assert "GSSAPI_AUTH_COMPILED" in exports
    assert len(exports) == 27
    for name in exports:
        assert hasattr(_mongodb, name)
        assert getattr(_mongodb, name) is not None


def test_bson_roundtrip_all_wrappers_and_stdlib_types() -> None:
    """Verify all twelve BSON wrappers plus stdlib datetime, UUID, Decimal, and re.Pattern round-trip."""
    oid = _mongodb.ObjectId()
    oid_from_hex = _mongodb.ObjectId(oid.hex)
    assert oid == oid_from_hex
    assert hash(oid) == hash(oid_from_hex)
    assert len(oid.binary) == 12
    assert isinstance(oid.generation_timestamp(), int)

    dec128 = _mongodb.Decimal128("123.4500")
    assert dec128.to_decimal() == decimal.Decimal("123.4500")
    assert len(dec128.bytes) == 16

    i32 = _mongodb.Int32(42)
    i64 = _mongodb.Int64(5_000_000_000)
    assert int(i32) == 42
    assert int(i64) == 5_000_000_000

    bin_custom = _mongodb.BsonBinary(b"\x01\x02\x03", 128)
    assert bytes(bin_custom) == b"\x01\x02\x03"
    assert len(bin_custom) == 3
    assert bin_custom.subtype == 128

    ts = _mongodb.BsonTimestamp(1_700_000_000, 7)
    assert ts.time == 1_700_000_000
    assert ts.increment == 7

    rx = _mongodb.BsonRegex("^vertebra$", "mi")
    assert rx.pattern == "^vertebra$"
    assert rx.options == "im"

    js_plain = _mongodb.BsonJavaScript("function() { return 1; }")
    assert js_plain.code == "function() { return 1; }"
    assert js_plain.has_scope is False

    scope_bytes = _mongodb.encode_bson({"x": 9})
    js_scoped = _mongodb.BsonJavaScript("function() { return x; }", scope_bytes)
    assert js_scoped.code == "function() { return x; }"
    assert js_scoped.has_scope is True

    sym = _mongodb.BsonSymbol("legacy_symbol")
    assert str(sym) == "legacy_symbol"

    min_key = _mongodb.MinKey()
    max_key = _mongodb.MaxKey()
    undef = _mongodb.BsonUndefined()

    dt_utc = datetime.datetime(2026, 5, 6, 7, 8, 9, 123_000, tzinfo=datetime.UTC)
    sample_uuid = uuid.UUID("12345678-1234-5678-1234-567812345678")
    sample_decimal = decimal.Decimal("9876.5432")
    sample_pattern = re.compile("abc+", re.IGNORECASE | re.MULTILINE)

    doc: dict[str, Any] = {
        "null": None,
        "bool": True,
        "float": 3.25,
        "str": "hello",
        "raw_bytes": b"payload",
        "oid": oid,
        "dec128": dec128,
        "i32": i32,
        "i64": i64,
        "bin_custom": bin_custom,
        "ts": ts,
        "rx": rx,
        "js_plain": js_plain,
        "js_scoped": js_scoped,
        "sym": sym,
        "min_key": min_key,
        "max_key": max_key,
        "undef": undef,
        "dt": dt_utc,
        "uuid": sample_uuid,
        "decimal": sample_decimal,
        "pattern": sample_pattern,
    }

    encoded = _mongodb.encode_bson(doc)
    assert isinstance(encoded, bytes)
    assert _mongodb.bson_size(doc) == len(encoded)

    decoded = _mongodb.decode_bson(encoded)
    assert decoded["null"] is None
    assert decoded["bool"] is True
    assert decoded["float"] == 3.25
    assert decoded["str"] == "hello"
    assert decoded["raw_bytes"] == b"payload"
    assert decoded["oid"] == oid
    assert decoded["dec128"] == dec128
    assert decoded["i32"] == 42
    assert type(decoded["i32"]) is int
    assert decoded["i64"] == 5_000_000_000
    assert type(decoded["i64"]) is int
    assert decoded["bin_custom"] == bin_custom
    assert decoded["ts"] == ts
    assert decoded["rx"] == rx
    assert decoded["js_plain"] == js_plain
    assert decoded["js_scoped"] == js_scoped
    assert decoded["sym"] == sym
    assert decoded["min_key"] == min_key
    assert decoded["max_key"] == max_key
    assert decoded["undef"] == undef
    assert decoded["dt"] == dt_utc
    assert decoded["uuid"] == sample_uuid
    assert isinstance(decoded["decimal"], _mongodb.Decimal128)
    assert decoded["decimal"].to_decimal() == sample_decimal
    assert decoded["pattern"] == _mongodb.BsonRegex("abc+", "imu")

    preserved = _mongodb.decode_bson(
        encoded,
        preserve_int_types=True,
        preserve_binary=True,
        uuid_representation="unspecified",
    )
    assert isinstance(preserved["i32"], _mongodb.Int32)
    assert preserved["i32"] == i32
    assert isinstance(preserved["i64"], _mongodb.Int64)
    assert preserved["i64"] == i64
    assert isinstance(preserved["raw_bytes"], _mongodb.BsonBinary)
    assert preserved["raw_bytes"] == _mongodb.BsonBinary(b"payload", 0)
    assert isinstance(preserved["uuid"], _mongodb.BsonBinary)
    assert preserved["uuid"].subtype == 4
    assert preserved["uuid"].data == sample_uuid.bytes


@pytest.mark.parametrize(
    "doc",
    [
        {},
        {"a": 1, "b": 2**40, "c": True, "d": None, "e": 1.5, "f": "text"},
        {"nested": {"inner": [1, "two", {"three": [True, None, 4.5]}]}},
        {"blob": b"\x00\xff" * 64, "custom": _mongodb.BsonBinary(b"xyz", 128)},
    ],
    ids=["empty", "scalars", "nested", "binary"],
)
def test_bson_size_matches_encoded_length(doc: dict[str, Any]) -> None:
    """Verify bson_size matches len(encode_bson(doc)) across document shapes."""
    raw = _mongodb.encode_bson(doc)
    assert _mongodb.bson_size(doc) == len(raw)


@pytest.mark.parametrize(
    ("value", "expected_type"),
    [
        (None, "null"),
        (True, "bool"),
        (42, "int"),
        (5_000_000_000, "long"),
        (3.14, "double"),
        ("hello", "string"),
        (b"abc", "binData"),
        (bytearray(b"abc"), "binData"),
        (_mongodb.BsonBinary(b"abc", 0), "binData"),
        (_mongodb.ObjectId(), "objectId"),
        (_mongodb.Decimal128("1.25"), "decimal"),
        (decimal.Decimal("1.25"), "decimal"),
        (_mongodb.Int32(1), "int"),
        (_mongodb.Int64(1), "long"),
        (_mongodb.BsonTimestamp(1, 2), "timestamp"),
        (_mongodb.BsonRegex("a", "i"), "regex"),
        (re.compile("a"), "regex"),
        (_mongodb.BsonJavaScript("return 1;"), "javascript"),
        (_mongodb.BsonJavaScript("return x;", _mongodb.encode_bson({"x": 1})), "javascriptWithScope"),
        (_mongodb.BsonSymbol("sym"), "symbol"),
        (_mongodb.MinKey(), "minKey"),
        (_mongodb.MaxKey(), "maxKey"),
        (_mongodb.BsonUndefined(), "undefined"),
        ([1, 2], "array"),
        ((1, 2), "array"),
        ({"k": "v"}, "object"),
        (datetime.datetime(2026, 1, 1, tzinfo=datetime.UTC), "date"),
        (uuid.UUID("12345678-1234-5678-1234-567812345678"), "binData"),
    ],
)
def test_bson_type_name_aliases(value: Any, expected_type: str) -> None:
    """Verify bson_type_name returns the canonical MongoDB $type alias for every supported type."""
    assert _mongodb.bson_type_name(value) == expected_type


def test_bson_negative_paths_raise_canonical_data_error() -> None:
    """Verify invalid BSON values, keys, depths, wrapper inputs, and truncated bytes raise DataError."""
    with pytest.raises(DataError) as exc_overflow:
        _mongodb.encode_bson({"overflow": 2**63})
    assert type(exc_overflow.value) is DataError

    with pytest.raises(DataError) as exc_nul:
        _mongodb.encode_bson({"bad\x00key": 1})
    assert type(exc_nul.value) is DataError

    with pytest.raises(DataError) as exc_depth:
        _mongodb.encode_bson(_nested_document(130))
    assert type(exc_depth.value) is DataError

    with pytest.raises(DataError) as exc_oid:
        _mongodb.ObjectId("not-a-valid-oid")
    assert type(exc_oid.value) is DataError

    with pytest.raises(DataError) as exc_dec:
        _mongodb.Decimal128("not-a-decimal")
    assert type(exc_dec.value) is DataError

    with pytest.raises(DataError) as exc_trunc:
        _mongodb.decode_bson(b"\x10\x00\x00\x00\x02")
    assert type(exc_trunc.value) is DataError


def test_decode_bson_invalid_uuid_representation_raises_improper_configuration() -> None:
    """Verify invalid uuid_representation raises canonical ImproperConfigurationError."""
    raw = _mongodb.encode_bson({"ok": 1})
    with pytest.raises(ImproperConfigurationError) as exc_info:
        _mongodb.decode_bson(raw, uuid_representation="java")
    assert type(exc_info.value) is ImproperConfigurationError
