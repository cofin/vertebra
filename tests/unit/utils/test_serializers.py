import dataclasses
import datetime
import decimal
import enum
import functools
import gc
import subprocess
import sys
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Annotated, Any

import attrs
import msgspec
import pydantic
import pytest
import sqlalchemy as sa
from pydantic_core import core_schema
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column, relationship

from vertebra._vertebra import (
    Request,
    WsgiInput,
    call_vectorcall,
    hydrate_one_vectorcall,
    hydrate_rows_vectorcall,
    instantiate_struct_vectorcall,
    orm_to_struct_vectorcall,
    pack_grpc_lpm_frame,
)
from vertebra.typing import (
    BaseStruct,
    CamelizedBaseStruct,
    FrozenBaseStruct,
    FrozenCamelizedStruct,
    LazyLoadError,
)
from vertebra.utils.serializers import (
    JSONSerializer,
    MsgPackSerializer,
    TypeCodecPlan,
    TypeCodecRegistry,
    decode_grpc_frame,
    decode_grpc_frames,
    decode_json,
    decode_msgpack,
    encode_grpc_frame_bytes,
    encode_grpc_frame_into,
    encode_json,
    encode_json_bytes,
    encode_json_bytes_with_encoders,
    encode_json_into,
    encode_json_into_arena,
    encode_json_sorted,
    encode_jsonl,
    encode_msgpack_bytes,
    encode_msgpack_into,
    encode_msgpack_into_arena,
    format_json,
    get_default_json_serializer,
    get_default_msgpack_serializer,
    get_pydantic_type_adapter,
    to_json_builtins,
)
from vertebra.utils.serializers import _json as _json_mod
from vertebra.utils.serializers import _schema as _schema_mod
from vertebra.utils.serializers import _zero_copy as _zero_copy_mod
from vertebra.utils.serializers import pydantic as _pydantic_mod
from vertebra.utils.weak_cache import CopyOnWriteBoundedCache


class MyEnum(enum.Enum):
    A = "a"
    B = "b"


@dataclasses.dataclass
class MyData:
    name: str
    age: int


class MyStruct(msgspec.Struct):
    id: int
    data: str


def test_encode_decode_basic() -> None:
    data = {"a": 1, "b": "test"}
    encoded = encode_json(data, as_bytes=True)
    assert decode_json(encoded) == data


def test_format_json_pretty_prints_payload() -> None:
    """Verify format_json returns indented UTF-8 JSON text."""
    formatted = format_json({"b": 2, "a": [1, 2]}, indent=2)
    assert "\n  " in formatted
    assert decode_json(formatted) == {"b": 2, "a": [1, 2]}


def test_encode_datetime() -> None:
    dt = datetime.datetime(2026, 3, 20, 10, 30, tzinfo=datetime.UTC)
    encoded = encode_json({"dt": dt}, as_bytes=True)
    assert b"2026-03-20T10:30:00Z" in encoded


def test_encode_uuid() -> None:
    u = uuid.uuid4()
    encoded = encode_json({"u": u}, as_bytes=True)
    assert str(u).encode() in encoded


def test_encode_decimal() -> None:
    d = decimal.Decimal("42.5")
    encoded = encode_json({"d": d}, as_bytes=True)
    assert b"42.5" in encoded


def test_encode_enum() -> None:
    e = MyEnum.A
    encoded = encode_json({"e": e}, as_bytes=True)
    assert b'"a"' in encoded


def test_encode_dataclass() -> None:
    d = MyData(name="test", age=25)
    encoded = encode_json(d, as_bytes=True)
    assert b'"name":"test"' in encoded
    assert b'"age":25' in encoded


def test_encode_struct() -> None:
    s = MyStruct(id=1, data="hello")
    encoded = encode_json(s, as_bytes=True)
    assert b'"id":1' in encoded
    assert b'"data":"hello"' in encoded


def test_encode_complex_types() -> None:
    data = {
        "set": {1, 2, 3},
        "frozenset": frozenset([4, 5]),
        "decimal": decimal.Decimal("10.0"),
    }
    encoded = encode_json(data, as_bytes=True)
    decoded = decode_json(encoded)
    assert set(decoded["set"]) == {1, 2, 3}
    assert set(decoded["frozenset"]) == {4, 5}
    assert decoded["decimal"] == "10.0"


def test_encode_json_as_string() -> None:
    data = {"a": 1}
    encoded = encode_json(data, as_bytes=False)
    assert isinstance(encoded, str)
    assert encoded == '{"a":1}'


def test_decode_json_string() -> None:
    data = '{"a":1}'
    decoded = decode_json(data)
    assert decoded == {"a": 1}


class _UnorderedStruct(msgspec.Struct):
    b: int
    a: dict[str, int]


def _recursively_key_sorted(value: Any) -> Any:
    if isinstance(value, dict):
        return {key: _recursively_key_sorted(value[key]) for key in sorted(value)}
    if isinstance(value, list):
        return [_recursively_key_sorted(item) for item in value]
    return value


@pytest.mark.parametrize(
    "data",
    [
        {"b": 1, "a": 2},
        {"z": {"y": {"x": 1, "w": 2}, "b": [3, 2, 1]}, "a": None},
        {"items": [{"b": 1, "a": [{"d": 1, "c": 2}]}, {"z": 0, "m": {"k": 1, "j": 2}}]},
        [{"b": 1, "a": 2}, [{"d": 3, "c": 4}]],
        {"é": 1, "z": 2, "a": 3, "Z": 4, "ß": 5, "日本": 6, "\U0001f600": 7, "￿": 8, "": 9},
        {"outer": {"ñ": {"β": 1, "α": 2}, "n": [{"ж": 1, "д": 2}]}},
    ],
    ids=["flat", "nested-dicts", "dicts-in-lists", "top-level-list", "non-ascii-keys", "nested-non-ascii"],
)
def test_encode_json_sorted_matches_recursive_key_sort(data: Any) -> None:
    """Verify encode_json_sorted equals encode_json_bytes of a recursively key-sorted copy."""
    encoded = encode_json_sorted(data)
    assert encoded == encode_json_bytes(_recursively_key_sorted(data))
    assert decode_json(encoded) == data


def test_encode_json_sorted_orders_struct_fields() -> None:
    """Verify struct fields and nested mapping keys encode in sorted order."""
    value = _UnorderedStruct(b=1, a={"d": 2, "c": 3})
    assert encode_json_bytes(value) == b'{"b":1,"a":{"d":2,"c":3}}'
    assert encode_json_sorted(value) == b'{"a":{"c":3,"d":2},"b":1}'
    assert encode_json_sorted({"z": MyData(name="ada", age=36)}) == b'{"z":{"age":36,"name":"ada"}}'


def test_encode_json_sorted_is_exported() -> None:
    """Verify default serializer encode_sorted and shared enc_hook error."""
    assert get_default_json_serializer().encode_sorted({"b": 1, "a": 2}) == b'{"a":2,"b":1}'
    with pytest.raises(TypeError, match="unsupported JSON value: object"):
        encode_json_sorted({"value": object()})


def test_msgpack_roundtrip_basic_and_memoryview() -> None:
    """Verify MsgPackSerializer round-trips basic primitives, buffer writes, and memoryview inputs."""
    payload = {"key": "value", "count": 42, "items": [1, 2, 3]}
    encoded = encode_msgpack_bytes(payload)
    assert isinstance(encoded, bytes)

    decoded = decode_msgpack(encoded)
    assert decoded == payload

    view_decoded = decode_msgpack(memoryview(encoded))
    assert view_decoded == payload

    buf = bytearray(b"prefix:")
    offset = len(buf)
    encode_msgpack_into(payload, buf, offset=offset)
    assert decode_msgpack(memoryview(buf)[offset:]) == payload
    assert get_default_json_serializer() is get_default_json_serializer()
    assert get_default_msgpack_serializer() is MsgPackSerializer.default()


def test_msgpack_struct_and_typed_decode() -> None:
    """Verify MsgPackSerializer encodes msgspec.Struct and decodes typed schemas."""
    struct_inst = MyStruct(id=99, data="structured")
    encoded = encode_msgpack_bytes(struct_inst)

    decoded = decode_msgpack(encoded, type=MyStruct)
    assert isinstance(decoded, MyStruct)
    assert decoded.id == 99
    assert decoded.data == "structured"


def test_msgpack_uuid_datetime_path_hooks() -> None:
    """Verify MsgPackSerializer hooks for UUID, datetime, and Path objects."""
    uid = uuid.uuid4()
    now = datetime.datetime(2026, 10, 22, 12, 0, tzinfo=datetime.UTC)
    pth = Path("/var/log/vertebra.log")

    payload = {"uid": uid, "time": now, "path": pth}
    encoded = encode_msgpack_bytes(payload)
    assert isinstance(encoded, bytes)

    decoded = decode_msgpack(encoded)
    assert decoded["uid"] == str(uid)
    assert decoded["path"] == str(pth)

    serializer = MsgPackSerializer.default()
    assert serializer.decode(encoded) == decoded

    path_encoded = encode_msgpack_bytes(pth)
    decoded_path = decode_msgpack(path_encoded, type=Path)
    assert isinstance(decoded_path, Path)
    assert decoded_path == pth

    uuid_encoded = encode_msgpack_bytes(uid)
    decoded_uuid = decode_msgpack(uuid_encoded, type=uuid.UUID)
    assert isinstance(decoded_uuid, uuid.UUID)
    assert decoded_uuid == uid


class SampleBaseItem(BaseStruct):
    """Mutable snake_case base struct with omitted defaults."""

    item_name: str
    optional_tag: str | None = None


class SampleCamelItem(CamelizedBaseStruct):
    """Mutable camelCase base struct with omitted defaults."""

    item_name: str
    optional_tag: str | None = None


class SampleFrozenItem(FrozenBaseStruct, frozen=True):
    """Immutable snake_case base struct with omitted defaults."""

    item_name: str
    optional_tag: str | None = None


class SampleFrozenCamelItem(FrozenCamelizedStruct, frozen=True):
    """Immutable camelCase base struct with omitted defaults."""

    item_name: str
    optional_tag: str | None = None


@pytest.mark.parametrize(
    "cls",
    [SampleBaseItem, SampleCamelItem, SampleFrozenItem, SampleFrozenCamelItem],
    ids=["base", "camel", "frozen", "frozen-camel"],
)
def test_base_struct_hierarchy_shared_struct_config(cls: type[Any]) -> None:
    """Verify BaseStruct hierarchy classes enable GC tracking and omit defaults."""
    cfg = cls.__struct_config__
    assert cfg.gc is True
    assert cfg.omit_defaults is True
    assert cfg.repr_omit_defaults is True


def test_base_struct_hierarchy_configs_immutability_and_wire_encoding() -> None:
    """Verify BaseStruct, CamelizedBaseStruct, FrozenBaseStruct, and FrozenCamelizedStruct contracts."""
    assert SampleBaseItem.__struct_config__.frozen is False
    assert SampleCamelItem.__struct_config__.frozen is False
    assert SampleFrozenItem.__struct_config__.frozen is True
    assert SampleFrozenCamelItem.__struct_config__.frozen is True

    mutable_base = SampleBaseItem(item_name="alpha")
    mutable_camel = SampleCamelItem(item_name="beta")
    frozen_base = SampleFrozenItem(item_name="gamma")
    frozen_camel = SampleFrozenCamelItem(item_name="delta")

    class _TrackedBase(BaseStruct):
        items: list[str]

    class _TrackedCamel(CamelizedBaseStruct):
        items: list[str]

    class _TrackedFrozen(FrozenBaseStruct, frozen=True):
        items: list[str]

    class _TrackedFrozenCamel(FrozenCamelizedStruct, frozen=True):
        items: list[str]

    assert gc.is_tracked(_TrackedBase(items=["alpha"])) is True
    assert gc.is_tracked(_TrackedCamel(items=["beta"])) is True
    assert gc.is_tracked(_TrackedFrozen(items=["gamma"])) is True
    assert gc.is_tracked(_TrackedFrozenCamel(items=["delta"])) is True

    mutable_base.optional_tag = "updated"
    assert mutable_base.to_dict() == {"item_name": "alpha", "optional_tag": "updated"}

    untyped_frozen_base: Any = frozen_base
    with pytest.raises(AttributeError):
        untyped_frozen_base.item_name = "mutated"

    untyped_frozen_camel: Any = frozen_camel
    with pytest.raises(AttributeError):
        untyped_frozen_camel.item_name = "mutated"

    assert decode_json(encode_json_bytes(frozen_base)) == {"item_name": "gamma"}
    assert decode_json(encode_json_bytes(frozen_camel)) == {"itemName": "delta"}
    assert decode_json(encode_json_bytes(mutable_camel)) == {"itemName": "beta"}
    assert "optional_tag" not in repr(frozen_base)
    assert "optional_tag" not in repr(frozen_camel)


class _DummyORMRow:
    """Synthetic ORM entity for vectorcall attribute projection verification."""

    def __init__(self, id: int, data: str) -> None:
        self.id = id
        self.data = data


class _DummyProtobufMessage:
    """Synthetic Protobuf message implementing FromString and SerializeToString."""

    def __init__(self, payload: bytes) -> None:
        self.payload = payload

    @classmethod
    def FromString(cls, buf: bytes | memoryview) -> "_DummyProtobufMessage":
        return cls(bytes(buf))

    def SerializeToString(self) -> bytes:
        return self.payload


def test_c_api_msgspec_and_vectorcall_bridge() -> None:
    """Verify Request.decode_msgspec, WsgiInput.decode_msgspec, and C-API vectorcall row/ORM hydration."""
    raw_json = encode_json_bytes(MyStruct(id=7, data="zero-copy"))
    req = Request.from_parts("POST", "/items", body=raw_json)
    decoded = req.decode_msgspec(MyStruct, "json")
    assert isinstance(decoded, MyStruct)
    assert decoded.id == 7
    assert decoded.data == "zero-copy"

    raw_mp = encode_msgpack_bytes(MyStruct(id=8, data="msgpack-zc"))
    wsgi_in = WsgiInput(raw_mp)
    assert bytes(wsgi_in.body_view) == raw_mp
    decoded_mp = wsgi_in.decode_msgspec(MyStruct, "msgpack")
    assert isinstance(decoded_mp, MyStruct)
    assert decoded_mp.id == 8
    assert decoded_mp.data == "msgpack-zc"

    inst = instantiate_struct_vectorcall(MyStruct, (10, "vec"), None)
    assert isinstance(inst, MyStruct)
    assert inst.id == 10
    assert inst.data == "vec"

    called = call_vectorcall(lambda x, y=2: x + y, (5,), {"y": 15})
    assert called == 20

    row_dict = hydrate_one_vectorcall(MyStruct, {"id": 11, "data": "dict-row"})
    assert isinstance(row_dict, MyStruct)
    assert row_dict.id == 11

    rows_seq = hydrate_rows_vectorcall(
        MyStruct,
        [(1, "one"), (2, "two")],
        ("id", "data"),
    )
    assert len(rows_seq) == 2
    assert rows_seq[0] == MyStruct(id=1, data="one")
    assert rows_seq[1] == MyStruct(id=2, data="two")

    orm_single = orm_to_struct_vectorcall(MyStruct, _DummyORMRow(42, "orm"))
    assert orm_single == MyStruct(id=42, data="orm")
    orm_list = orm_to_struct_vectorcall(MyStruct, [_DummyORMRow(1, "a"), _DummyORMRow(2, "b")])
    assert orm_list == [MyStruct(id=1, data="a"), MyStruct(id=2, data="b")]


def test_zero_copy_grpc_lpm_framing_and_codec_registry() -> None:
    """Verify zero-copy 5-byte LPM gRPC encoding and decoding across msgspec, dataclass, and Protobuf."""
    item = MyStruct(id=55, data="grpc-lpm")
    frame_mv = encode_grpc_frame_into(item, format="application/grpc+msgpack")
    assert len(frame_mv) > 5
    assert frame_mv[0] == 0

    req = Request.from_parts(
        "POST",
        "/vertebra.rpc.ProcedureService/get_item",
        body=bytes(frame_mv),
        headers=[("content-type", "application/grpc+msgpack")],
    )
    decoded_grpc = req.decode_grpc(MyStruct, "msgpack")
    assert decoded_grpc == item

    frame_1 = encode_grpc_frame_bytes(MyStruct(id=1, data="first"), format="msgpack")
    frame_2 = encode_grpc_frame_bytes(MyStruct(id=2, data="second"), format="msgpack")
    stream_req = Request.from_parts("POST", "/stream", body=frame_1 + frame_2)
    frames = stream_req.decode_grpc_frames(MyStruct, "msgpack")
    assert frames == [MyStruct(id=1, data="first"), MyStruct(id=2, data="second")]
    assert decode_grpc_frames(frame_1 + frame_2, target_type=MyStruct, format="msgpack") == frames

    proto_lpm = pack_grpc_lpm_frame(b"raw-proto-bytes", False)
    proto_req = Request.from_parts("POST", "/proto", body=proto_lpm)
    proto_msg = proto_req.decode_grpc(_DummyProtobufMessage, "proto")
    assert isinstance(proto_msg, _DummyProtobufMessage)
    assert proto_msg.payload == b"raw-proto-bytes"

    dc_plan = TypeCodecRegistry.compile(MyData)
    assert isinstance(dc_plan, TypeCodecPlan)
    dc_req = Request.from_parts("POST", "/dc", body=b'{"name":"ada","age":36}')
    dc_val = dc_plan.decode_request(dc_req, format="json")
    assert dc_val == MyData(name="ada", age=36)
    assert (
        decode_grpc_frame(encode_grpc_frame_bytes(dc_val, format="json"), target_type=MyData, format="json") == dc_val
    )


@pytest.mark.parametrize(
    ("items", "as_bytes", "expected"),
    [
        ([], False, ""),
        ([], True, b""),
        (
            [{"a": 1}, MyStruct(id=2, data="two")],
            False,
            '{"a":1}\n{"id":2,"data":"two"}',
        ),
        (
            [{"a": 1}, MyStruct(id=2, data="two")],
            True,
            b'{"a":1}\n{"id":2,"data":"two"}',
        ),
        (
            [{"ts": datetime.datetime(2026, 3, 20, 10, 30, tzinfo=datetime.UTC), "d": datetime.date(2026, 3, 20)}],
            False,
            '{"ts":"2026-03-20T10:30:00Z","d":"2026-03-20"}',
        ),
    ],
    ids=["empty-str", "empty-bytes", "mixed-str", "mixed-bytes", "temporal-str"],
)
def test_encode_jsonl_streams_into_single_buffer(
    items: list[Any],
    as_bytes: bool,
    expected: str | bytes,
) -> None:
    """encode_jsonl serializes iterables of dicts, structs, and temporal values into newline-delimited JSON."""
    result = encode_jsonl(items, as_bytes=as_bytes)
    assert type(result) is type(expected)
    assert result == expected


class _CustomBaseValue:
    """Base custom value type for encoder MRO dispatch tests."""

    def __init__(self, label: str) -> None:
        self.label = label


class _CustomSubValue(_CustomBaseValue):
    """Subclass inheriting custom encoder via MRO fallback."""


class _UnhashableCallable:
    """Callable whose custom ``__eq__`` disables hashing to exercise unhashable encoder fallback."""

    def __eq__(self, other: object) -> bool:
        return self is other

    def __call__(self, value: _CustomBaseValue) -> str:
        return f"unhashable:{value.label}"


@pytest.mark.parametrize(
    ("serializer_cls", "encode_fn"),
    [
        (JSONSerializer, encode_json_bytes),
        (MsgPackSerializer, encode_msgpack_bytes),
    ],
    ids=["json", "msgpack"],
)
def test_typed_decoder_cache_hit_is_lock_free_and_immutable_snapshot(
    serializer_cls: type[JSONSerializer] | type[MsgPackSerializer],
    encode_fn: Any,
) -> None:
    """Verify typed-decoder hits reuse cached Decoder without acquiring the lock and copy on miss."""
    serializer = serializer_cls()
    payload = encode_fn(MyStruct(id=42, data="cached"))
    second_payload = encode_fn(MyData(name="ada", age=36))

    first_decoded = serializer.decode(payload, type=MyStruct)
    assert first_decoded == MyStruct(id=42, data="cached")
    cached_decoder = serializer._typed_decoders[MyStruct]
    snapshot_after_first = serializer._typed_decoders._entries

    second_decoded = serializer.decode(payload, type=MyStruct)
    assert second_decoded == first_decoded
    assert serializer._typed_decoders._entries is snapshot_after_first
    assert serializer._typed_decoders[MyStruct] is cached_decoder

    pool = ThreadPoolExecutor(max_workers=1)
    try:
        with serializer._typed_decoders._lock:
            future = pool.submit(serializer.decode, payload, type=MyStruct)
            locked_hit = future.result(timeout=2.0)
    finally:
        pool.shutdown(wait=True)

    assert locked_hit == MyStruct(id=42, data="cached")

    other_decoded = serializer.decode(second_payload, type=MyData)
    assert other_decoded == MyData(name="ada", age=36)
    assert serializer._typed_decoders._entries is not snapshot_after_first
    assert MyData not in snapshot_after_first
    assert MyData in serializer._typed_decoders


@pytest.mark.parametrize(
    ("serializer_cls", "encode_fn"),
    [
        (JSONSerializer, encode_json_bytes),
        (MsgPackSerializer, encode_msgpack_bytes),
    ],
    ids=["json", "msgpack"],
)
def test_typed_decoder_cache_handles_unhashable_target_and_enforces_cap(
    serializer_cls: type[JSONSerializer] | type[MsgPackSerializer],
    encode_fn: Any,
) -> None:
    """Verify unhashable Annotated targets decode cleanly and cache stays capped at 1024 entries."""
    serializer = serializer_cls()
    unhashable_target: Any = Annotated[int, {"meta": "unhashable"}]
    assert serializer.decode(encode_fn(7), type=unhashable_target) == 7
    assert len(serializer._typed_decoders) == 0

    raw_item = encode_fn({"x": 1})
    dynamic_types = [msgspec.defstruct(f"_CapStruct_{idx}", [("x", int)]) for idx in range(1030)]
    for struct_type in dynamic_types:
        decoded: Any = serializer.decode(raw_item, type=struct_type)
        assert decoded.x == 1

    assert len(serializer._typed_decoders) == 1024
    assert dynamic_types[0] not in serializer._typed_decoders
    assert dynamic_types[5] not in serializer._typed_decoders
    assert dynamic_types[6] in serializer._typed_decoders
    assert dynamic_types[-1] in serializer._typed_decoders


@pytest.mark.parametrize(
    "empty_encoders",
    [None, {}],
    ids=["none", "empty-dict"],
)
def test_encode_json_bytes_with_encoders_empty_fallback(empty_encoders: dict[Any, Any] | None) -> None:
    """Verify None or empty type_encoders delegates directly to default JSON encoding."""
    payload = {"k": "v", "n": 3}
    assert encode_json_bytes_with_encoders(payload, empty_encoders) == encode_json_bytes(payload)


def test_encode_json_bytes_with_encoders_caches_mro_and_isolates_mutations() -> None:
    """Verify per-thread custom encoder caching, MRO fallback, and caller dict mutation isolation."""

    def _encode_v1(val: _CustomBaseValue) -> str:
        return f"v1:{val.label}"

    def _encode_v2(val: _CustomBaseValue) -> str:
        return f"v2:{val.label}"

    encoders: dict[Any, Any] = {_CustomBaseValue: _encode_v1}
    cache_key = tuple(encoders.items())

    first = encode_json_bytes_with_encoders(
        {"base": _CustomBaseValue("a"), "sub": _CustomSubValue("b"), "dec": decimal.Decimal("1.5")},
        encoders,
    )
    assert decode_json(first) == {"base": "v1:a", "sub": "v1:b", "dec": "1.5"}
    cached_encoder = _json_mod._THREAD_CUSTOM_ENCODERS.encoders[cache_key]

    second = encode_json_bytes_with_encoders({"base": _CustomBaseValue("c")}, {_CustomBaseValue: _encode_v1})
    assert decode_json(second) == {"base": "v1:c"}
    assert _json_mod._THREAD_CUSTOM_ENCODERS.encoders[cache_key] is cached_encoder

    def _encode_in_other_thread() -> tuple[bytes, int]:
        out = encode_json_bytes_with_encoders({"base": _CustomBaseValue("thread")}, encoders)
        return out, id(_json_mod._THREAD_CUSTOM_ENCODERS.encoders[cache_key])

    with ThreadPoolExecutor(max_workers=1) as pool:
        other_out, other_encoder_id = pool.submit(_encode_in_other_thread).result(timeout=2.0)

    assert other_out == b'{"base":"v1:thread"}'
    assert other_encoder_id != id(cached_encoder)

    encoders[_CustomBaseValue] = _encode_v2
    mutated = encode_json_bytes_with_encoders({"base": _CustomBaseValue("d")}, encoders)
    assert decode_json(mutated) == {"base": "v2:d"}

    original_still_intact = encode_json_bytes_with_encoders(
        {"base": _CustomBaseValue("e")},
        {_CustomBaseValue: _encode_v1},
    )
    assert decode_json(original_still_intact) == {"base": "v1:e"}
    assert _json_mod._THREAD_CUSTOM_ENCODERS.encoders[cache_key] is cached_encoder


@pytest.mark.parametrize(
    ("encoder_fn", "expected"),
    [
        (_UnhashableCallable(), b'{"v":"unhashable:ok"}'),
        (functools.partial(lambda prefix, val: f"{prefix[0]}:{val.label}", ["part"]), b'{"v":"part:ok"}'),
    ],
    ids=["unhashable-object", "partial-with-list"],
)
def test_encode_json_bytes_with_encoders_unhashable_callable_fallback(
    encoder_fn: Any,
    expected: bytes,
) -> None:
    """Verify unhashable encoder callables bypass the cache without raising TypeError."""
    encoded = encode_json_bytes_with_encoders({"v": _CustomBaseValue("ok")}, {_CustomBaseValue: encoder_fn})
    assert encoded == expected


def test_encode_json_bytes_with_encoders_enforces_cap() -> None:
    """Verify per-thread custom encoder cache enforces the 256-entry FIFO eviction cap."""
    original_cache = dict(_json_mod._THREAD_CUSTOM_ENCODERS.encoders)
    try:
        _json_mod._THREAD_CUSTOM_ENCODERS.encoders.clear()
        keys: list[tuple[tuple[Any, Any], ...]] = []
        for idx in range(260):

            def _make_encoder(tag: int) -> Any:
                return lambda val: f"{tag}:{val.label}"

            mapping = {_CustomBaseValue: _make_encoder(idx)}
            keys.append(tuple(mapping.items()))
            encoded = encode_json_bytes_with_encoders({"v": _CustomBaseValue("x")}, mapping)
            assert encoded == f'{{"v":"{idx}:x"}}'.encode()

        thread_cache = _json_mod._THREAD_CUSTOM_ENCODERS.encoders
        assert len(thread_cache) == 256
        assert keys[0] not in thread_cache
        assert keys[3] not in thread_cache
        assert keys[4] in thread_cache
        assert keys[-1] in thread_cache
    finally:
        _json_mod._THREAD_CUSTOM_ENCODERS.encoders.clear()
        _json_mod._THREAD_CUSTOM_ENCODERS.encoders.update(original_cache)


def test_encode_json_bytes_with_encoders_uses_distinct_per_thread_instances() -> None:
    """Verify 8 threads concurrently encoding with custom encoders get distinct per-thread Encoder instances."""
    thread_count = 8
    barrier = threading.Barrier(thread_count)

    def _shared_encoder(val: _CustomBaseValue) -> str:
        return f"enc:{val.label}"

    shared_encoders: dict[Any, Any] = {_CustomBaseValue: _shared_encoder}
    cache_key = tuple(shared_encoders.items())

    def _worker(tid: int) -> int:
        barrier.wait(timeout=5.0)
        for iteration in range(60):
            payload = {
                "tid": tid,
                "iter": iteration,
                "val": _CustomBaseValue(f"t{tid}-{iteration}"),
            }
            encoded = encode_json_bytes_with_encoders(payload, shared_encoders)
            expected = f'{{"tid":{tid},"iter":{iteration},"val":"enc:t{tid}-{iteration}"}}'.encode()
            assert encoded == expected
        return id(_json_mod._THREAD_CUSTOM_ENCODERS.encoders[cache_key])

    with ThreadPoolExecutor(max_workers=thread_count) as pool:
        futures = [pool.submit(_worker, idx) for idx in range(thread_count)]
        encoder_ids = [future.result(timeout=15.0) for future in futures]

    assert len(set(encoder_ids)) == thread_count


def test_serializers_concurrent_barrier_reads_and_writes() -> None:
    """Verify concurrent decode_json, decode_msgpack, and encode_json_bytes_with_encoders across 8 threads."""
    thread_count = 8
    barrier = threading.Barrier(thread_count)

    shared_json = encode_json_bytes(MyStruct(id=1, data="shared"))
    shared_mp = encode_msgpack_bytes(MyStruct(id=2, data="shared-mp"))

    def _shared_encoder(val: _CustomBaseValue) -> str:
        return f"shared:{val.label}"

    shared_encoders: dict[Any, Any] = {_CustomBaseValue: _shared_encoder}
    thread_structs = [msgspec.defstruct(f"_ThreadStruct_{idx}", [("v", int)]) for idx in range(thread_count)]

    def _worker(tid: int) -> None:
        local_struct: Any = thread_structs[tid]
        local_json = encode_json_bytes({"v": tid})
        local_mp = encode_msgpack_bytes({"v": tid})

        def _local_encoder(val: _CustomBaseValue) -> str:
            return f"t{tid}:{val.label}"

        local_encoders: dict[Any, Any] = {_CustomBaseValue: _local_encoder}
        barrier.wait(timeout=5.0)
        for iteration in range(40):
            assert decode_json(shared_json, type=MyStruct) == MyStruct(id=1, data="shared")
            assert decode_msgpack(shared_mp, type=MyStruct) == MyStruct(id=2, data="shared-mp")
            assert decode_json(local_json, type=local_struct).v == tid
            assert decode_msgpack(local_mp, type=local_struct).v == tid
            assert (
                encode_json_bytes_with_encoders({"v": _CustomBaseValue(str(iteration))}, shared_encoders)
                == f'{{"v":"shared:{iteration}"}}'.encode()
            )
            assert (
                encode_json_bytes_with_encoders({"v": _CustomBaseValue(str(iteration))}, local_encoders)
                == f'{{"v":"t{tid}:{iteration}"}}'.encode()
            )

    with ThreadPoolExecutor(max_workers=thread_count) as pool:
        futures = [pool.submit(_worker, idx) for idx in range(thread_count)]
        for future in futures:
            future.result(timeout=15.0)


class _SamplePydanticPayload(pydantic.BaseModel):
    """Pydantic model used to verify zero-copy memoryview decoding and msgpack encoding."""

    item_id: int
    token: str


@attrs.define
class _SampleAttrsPayload:
    """Attrs class used to verify calling-thread pooled encoding in TypeCodecRegistry."""

    item_id: int
    token: str


class _StructWithNestedAttrs(msgspec.Struct):
    """Struct containing a nested attrs payload for unified zero-copy pool verification."""

    label: str
    nested: _SampleAttrsPayload


class _ArenaTag:
    """Custom non-native type used to exercise explicit enc_hook dispatch in arena helpers."""

    def __init__(self, label: str) -> None:
        self.label = label


def test_msgpack_serializer_drops_dead_encoder_and_honors_format_options() -> None:
    """Verify MsgPackSerializer drops dead _encoder and honors decimal_format and uuid_format."""
    assert "_encoder" not in MsgPackSerializer.__slots__
    default_ser = MsgPackSerializer()
    assert not hasattr(default_ser, "_encoder")

    sample_uuid = uuid.UUID("12345678-1234-5678-1234-567812345678")
    sample_dec = decimal.Decimal("12.50")

    str_ser = MsgPackSerializer(decimal_format="string", uuid_format="canonical")
    assert decode_msgpack(str_ser.encode_bytes({"d": sample_dec, "u": sample_uuid})) == {
        "d": "12.50",
        "u": "12345678-1234-5678-1234-567812345678",
    }

    num_hex_ser = MsgPackSerializer(decimal_format="number", uuid_format="hex")
    assert decode_msgpack(num_hex_ser.encode_bytes({"d": sample_dec, "u": sample_uuid})) == {
        "d": 12.5,
        "u": "12345678123456781234567812345678",
    }

    bytes_ser = MsgPackSerializer(uuid_format="bytes")
    out_buf = bytearray()
    bytes_ser.encode_into({"u": sample_uuid}, out_buf)
    assert decode_msgpack(out_buf) == {"u": sample_uuid.bytes}


def test_msgpack_ext_hook_decode_caching_cap_and_unhashable_fallback() -> None:
    """Verify decode_msgpack supports ext_hook, caches per (type, ext_hook) up to 1024, and handles unhashables."""
    ext_payload = msgspec.msgpack.encode(msgspec.msgpack.Ext(7, b"test-token-placeholder"))

    def _decode_ext(code: int, data: memoryview) -> tuple[int, bytes]:
        return (code, bytes(data))

    assert decode_msgpack(ext_payload, ext_hook=_decode_ext) == (7, b"test-token-placeholder")

    serializer = MsgPackSerializer()
    assert serializer.decode(ext_payload, ext_hook=_decode_ext) == (7, b"test-token-placeholder")
    cache_key = (Any, _decode_ext)
    first_decoder = serializer._ext_decoders[cache_key]
    first_snapshot = serializer._ext_decoders._entries

    assert serializer.decode(ext_payload, ext_hook=_decode_ext) == (7, b"test-token-placeholder")
    assert serializer._ext_decoders._entries is first_snapshot
    assert serializer._ext_decoders[cache_key] is first_decoder

    class _UnhashableExtHook:
        def __eq__(self, other: object) -> bool:
            return self is other

        def __call__(self, code: int, data: memoryview) -> str:
            return f"{code}:{bytes(data).decode('utf-8')}"

    assert serializer.decode(ext_payload, ext_hook=_UnhashableExtHook()) == "7:test-token-placeholder"
    assert len(serializer._ext_decoders) == 1

    unhashable_target: Any = Annotated[Any, {"meta": "unhashable"}]
    assert serializer.decode(ext_payload, type=unhashable_target, ext_hook=_decode_ext) == (
        7,
        b"test-token-placeholder",
    )
    assert len(serializer._ext_decoders) == 1

    capped_serializer = MsgPackSerializer()
    hooks: list[Any] = []
    for idx in range(1030):

        def _make_hook(tag: int) -> Any:
            return lambda code, data: f"{tag}:{code}:{bytes(data).decode('utf-8')}"

        hook = _make_hook(idx)
        hooks.append(hook)
        assert capped_serializer.decode(ext_payload, ext_hook=hook) == f"{idx}:7:test-token-placeholder"

    assert len(capped_serializer._ext_decoders) == 1024
    assert (Any, hooks[0]) not in capped_serializer._ext_decoders
    assert (Any, hooks[5]) not in capped_serializer._ext_decoders
    assert (Any, hooks[6]) in capped_serializer._ext_decoders
    assert (Any, hooks[-1]) in capped_serializer._ext_decoders


@pytest.mark.parametrize(
    ("encode_arena_fn", "decode_fn"),
    [
        (encode_json_into_arena, decode_json),
        (encode_msgpack_into_arena, decode_msgpack),
    ],
    ids=["json-arena", "msgpack-arena"],
)
def test_arena_encode_default_and_explicit_hooks_rotate_pinned_views_once(
    encode_arena_fn: Any,
    decode_fn: Any,
) -> None:
    """Verify arena encoders default enc_hook, avoid stale hook pinning, and invoke hook once on view rotation."""
    sample_uuid = uuid.UUID("12345678-1234-5678-1234-567812345678")
    default_view = encode_arena_fn({"u": sample_uuid, "token": "test-token-placeholder"})
    try:
        assert decode_fn(default_view) == {"u": str(sample_uuid), "token": "test-token-placeholder"}
    finally:
        default_view.release()

    calls_h1 = 0
    calls_h2 = 0

    def _h1(obj: Any) -> Any:
        nonlocal calls_h1
        calls_h1 += 1
        if isinstance(obj, _ArenaTag):
            return f"h1:{obj.label}"
        raise TypeError(type(obj).__name__)

    def _h2(obj: Any) -> Any:
        nonlocal calls_h2
        calls_h2 += 1
        if isinstance(obj, _ArenaTag):
            return f"h2:{obj.label}"
        raise TypeError(type(obj).__name__)

    mv1 = encode_arena_fn({"v": _ArenaTag("first")}, enc_hook=_h1)
    try:
        snapshot_mv1 = bytes(mv1)
        mv2 = encode_arena_fn({"v": _ArenaTag("second")}, enc_hook=_h2)
        try:
            assert bytes(mv1) == snapshot_mv1
            assert decode_fn(mv1) == {"v": "h1:first"}
            assert decode_fn(mv2) == {"v": "h2:second"}
            assert calls_h1 == 1
            assert calls_h2 == 1
        finally:
            mv2.release()
    finally:
        mv1.release()


def test_arena_encode_rotates_empty_exported_bytearray_and_propagates_locked_target_buf() -> None:
    """Verify empty exported arena buffers rotate cleanly and locked caller target_buf raises BufferError."""
    empty_buf = bytearray()
    _zero_copy_mod._ARENA.json_buf = empty_buf
    empty_view = memoryview(empty_buf)
    try:
        encoded = encode_json_into_arena({"ok": True})
        try:
            assert decode_json(encoded) == {"ok": True}
            assert _zero_copy_mod._ARENA.json_buf is not empty_buf
        finally:
            encoded.release()
    finally:
        empty_view.release()

    for initial_size in (5, 16):
        caller_buf = bytearray(initial_size)
        locked_view = memoryview(caller_buf)
        try:
            with pytest.raises(BufferError):
                encode_grpc_frame_into({"k": "v"}, target_buf=caller_buf)
        finally:
            locked_view.release()


def test_type_codec_plan_gc_pydantic_memoryview_and_bounded_registry() -> None:
    """Verify TypeCodecPlan enables GC, decodes Pydantic from memoryview, and caps TypeCodecRegistry._cache."""
    assert TypeCodecPlan.__struct_config__.gc is True

    pyd_plan = TypeCodecRegistry.compile(_SamplePydanticPayload)
    assert pyd_plan.kind == "pydantic"
    assert gc.is_tracked(pyd_plan) is True

    raw_json = b'{"item_id": 7, "token": "test-token-placeholder"}'
    decoded_mv = pyd_plan.decode_buffer(memoryview(raw_json), format="json")
    assert decoded_mv == _SamplePydanticPayload(item_id=7, token="test-token-placeholder")
    assert pyd_plan.decode_buffer(bytearray(raw_json), format="json") == decoded_mv
    assert pyd_plan.decode_buffer(raw_json.decode("utf-8"), format="json") == decoded_mv

    mp_bytes = pyd_plan.encode(decoded_mv, format="msgpack")
    assert pyd_plan.decode_buffer(memoryview(mp_bytes), format="msgpack") == decoded_mv

    attrs_plan = TypeCodecRegistry.compile(_SampleAttrsPayload)
    assert attrs_plan.kind == "attrs"
    attrs_obj = _SampleAttrsPayload(item_id=11, token="test-token-placeholder")
    assert attrs_plan.decode_buffer(attrs_plan.encode(attrs_obj, format="json"), format="json") == attrs_obj
    assert attrs_plan.decode_buffer(attrs_plan.encode(attrs_obj, format="msgpack"), format="msgpack") == attrs_obj

    unhashable_target: Any = Annotated[int, {"meta": "unhashable"}]
    unhashable_plan = TypeCodecRegistry.compile(unhashable_target)
    assert unhashable_plan.decode_buffer(b"99", format="json") == 99

    original_cache = TypeCodecRegistry._cache
    try:
        TypeCodecRegistry._cache = CopyOnWriteBoundedCache(1024)
        dynamic_types = [msgspec.defstruct(f"_RegistryCapStruct_{idx}", [("x", int)]) for idx in range(1030)]
        for struct_type in dynamic_types:
            plan = TypeCodecRegistry.compile(struct_type)
            assert plan.kind == "msgspec"

        assert len(TypeCodecRegistry._cache) == 1024
        assert dynamic_types[0] not in TypeCodecRegistry._cache
        assert dynamic_types[5] not in TypeCodecRegistry._cache
        assert dynamic_types[6] in TypeCodecRegistry._cache
        assert dynamic_types[-1] in TypeCodecRegistry._cache
    finally:
        TypeCodecRegistry._cache = original_cache


def test_type_codec_registry_concurrent_barrier_uses_calling_thread_pooled_encoders() -> None:
    """Verify compiled TypeCodecPlan shares calling-thread pooled encoders for struct and attrs across 8 threads."""
    struct_plan = TypeCodecRegistry.compile(MyStruct)
    pyd_plan = TypeCodecRegistry.compile(_SamplePydanticPayload)
    attrs_plan = TypeCodecRegistry.compile(_SampleAttrsPayload)
    nested_plan = TypeCodecRegistry.compile(_StructWithNestedAttrs)

    assert struct_plan.json_encoder is _zero_copy_mod._encode_zero_copy_json
    assert struct_plan.msgpack_encoder is _zero_copy_mod._encode_zero_copy_msgpack
    assert attrs_plan.json_encoder is _zero_copy_mod._encode_zero_copy_json
    assert attrs_plan.msgpack_encoder is _zero_copy_mod._encode_zero_copy_msgpack
    assert not hasattr(_zero_copy_mod, "_attrs_enc_hook")
    assert not hasattr(_zero_copy_mod, "_encode_attrs_json")
    assert not hasattr(_zero_copy_mod, "_encode_attrs_msgpack")

    thread_count = 8
    barrier = threading.Barrier(thread_count)

    def _worker(tid: int) -> tuple[int, int, int]:
        barrier.wait(timeout=5.0)
        sample_struct = MyStruct(id=tid, data=f"t-{tid}")
        sample_pyd = _SamplePydanticPayload(item_id=tid, token="test-token-placeholder")
        sample_attrs = _SampleAttrsPayload(item_id=tid, token="test-token-placeholder")
        nested_struct = _StructWithNestedAttrs(label=f"outer-{tid}", nested=sample_attrs)
        nested_dict = {"nested": sample_attrs}
        nested_list = [sample_attrs]
        for _ in range(25):
            assert struct_plan.decode_buffer(struct_plan.encode(sample_struct, format="json")) == sample_struct
            assert (
                struct_plan.decode_buffer(struct_plan.encode(sample_struct, format="msgpack"), format="msgpack")
                == sample_struct
            )
            assert pyd_plan.decode_buffer(pyd_plan.encode(sample_pyd, format="msgpack"), format="msgpack") == sample_pyd
            assert attrs_plan.decode_buffer(attrs_plan.encode(sample_attrs, format="json")) == sample_attrs
            assert (
                attrs_plan.decode_buffer(attrs_plan.encode(sample_attrs, format="msgpack"), format="msgpack")
                == sample_attrs
            )
            assert decode_json(_zero_copy_mod._encode_zero_copy_json(nested_struct)) == {
                "label": f"outer-{tid}",
                "nested": {"item_id": tid, "token": "test-token-placeholder"},
            }
            assert decode_msgpack(_zero_copy_mod._encode_zero_copy_msgpack(nested_struct)) == {
                "label": f"outer-{tid}",
                "nested": {"item_id": tid, "token": "test-token-placeholder"},
            }
            assert nested_plan.decode_buffer(nested_plan.encode(nested_struct, format="json")) == nested_struct
            assert decode_json(_zero_copy_mod._encode_zero_copy_json(nested_dict)) == {
                "nested": {"item_id": tid, "token": "test-token-placeholder"}
            }
            assert decode_msgpack(_zero_copy_mod._encode_zero_copy_msgpack(nested_list)) == [
                {"item_id": tid, "token": "test-token-placeholder"}
            ]
        json_pool = _schema_mod.THREAD_ENCODER_POOL.json_encoders
        mp_pool = _schema_mod.THREAD_ENCODER_POOL.msgpack_encoders
        json_key = (_zero_copy_mod._default_zero_copy_json_enc_hook, "string", "canonical", None)
        mp_key = (_zero_copy_mod._default_zero_copy_msgpack_enc_hook, "string", "canonical")
        assert (
            _schema_mod.get_thread_json_encoder(enc_hook=_zero_copy_mod._default_zero_copy_json_enc_hook)
            is (json_pool[json_key])
        )
        assert (
            _schema_mod.get_thread_msgpack_encoder(enc_hook=_zero_copy_mod._default_zero_copy_msgpack_enc_hook)
            is (mp_pool[mp_key])
        )
        assert len(json_pool) == 1
        assert len(mp_pool) == 1
        return (
            id(json_pool[json_key]),
            id(mp_pool[mp_key]),
            len(json_pool),
        )

    with ThreadPoolExecutor(max_workers=thread_count) as pool:
        futures = [pool.submit(_worker, idx) for idx in range(thread_count)]
        encoder_ids = [future.result(timeout=15.0) for future in futures]

    assert len({row[0] for row in encoder_ids}) == thread_count
    assert len({row[1] for row in encoder_ids}) == thread_count
    assert all(row[2] == 1 for row in encoder_ids)


def test_json_path_values_match_messagepack() -> None:
    path = Path("logs") / "run.log"
    assert decode_json(encode_json_bytes({"file": path})) == {"file": str(path)}
    assert encode_json_bytes_with_encoders(path, {Path: lambda _: "custom"}) == b'"custom"'


class _PydanticModelUnsorted(pydantic.BaseModel):
    b: decimal.Decimal
    a: int

    @pydantic.field_serializer("a")
    def _ser_a(self, value: int) -> str:
        return f"a:{value}"


class _PydanticModelAlt(pydantic.BaseModel):
    label: str


class _PydanticRoot(pydantic.RootModel[list[int]]):
    pass


@pydantic.dataclasses.dataclass
class _PydanticDataclassUnsorted:
    b: decimal.Decimal
    a: int

    @pydantic.field_serializer("a")
    def _ser_a(self, value: int) -> str:
        return f"dc:{value}"


class _CustomSchemaToken:
    def __init__(self, code: int) -> None:
        self.code = code

    def __eq__(self, other: object) -> bool:
        return isinstance(other, _CustomSchemaToken) and self.code == other.code

    @classmethod
    def __get_pydantic_core_schema__(
        cls,
        _source_type: Any,
        _handler: Any,
    ) -> core_schema.CoreSchema:
        return core_schema.no_info_after_validator_function(
            cls,
            core_schema.int_schema(),
            serialization=core_schema.plain_serializer_function_ser_schema(lambda v: f"tok:{v.code}"),
        )


class _StructWrapper(msgspec.Struct):
    item: Any


def _assert_no_raw_in_tree(value: Any) -> None:
    assert not isinstance(value, msgspec.Raw)
    if isinstance(value, dict):
        for k, v in value.items():
            _assert_no_raw_in_tree(k)
            _assert_no_raw_in_tree(v)
    elif isinstance(value, list):
        for item in value:
            _assert_no_raw_in_tree(item)


@pytest.mark.parametrize(
    ("sample", "expected_json", "expected_sorted_json", "supports_nested_hook", "supports_msgpack_bytes"),
    [
        (
            _PydanticModelUnsorted(b=decimal.Decimal("12.50"), a=7),
            b'{"b":"12.50","a":"a:7"}',
            b'{"a":"a:7","b":"12.50"}',
            True,
            True,
        ),
        (
            _PydanticRoot([3, 1, 2]),
            b"[3,1,2]",
            b"[3,1,2]",
            True,
            True,
        ),
        (
            _PydanticDataclassUnsorted(b=decimal.Decimal("9.25"), a=4),
            b'{"b":"9.25","a":"dc:4"}',
            b'{"a":"dc:4","b":"9.25"}',
            False,
            False,
        ),
        (
            _CustomSchemaToken(42),
            b'"tok:42"',
            b'"tok:42"',
            True,
            False,
        ),
    ],
    ids=["base-model", "root-model", "pydantic-dataclass", "custom-core-schema"],
)
def test_pydantic_v2_json_fastpath_sorted_builtins_and_msgpack_isolation(
    sample: Any,
    expected_json: bytes,
    expected_sorted_json: bytes,
    supports_nested_hook: bool,
    supports_msgpack_bytes: bool,
) -> None:
    """Verify unordered JSON-bytes Raw fast paths stay isolated from sorted, builtin, and MessagePack paths."""
    assert encode_json_bytes(sample) == expected_json
    assert encode_json_sorted(sample) == expected_sorted_json

    buf = bytearray(b"hdr:")
    encode_json_into(sample, buf, offset=4)
    assert bytes(buf) == b"hdr:" + expected_json

    arena_mv = encode_json_into_arena(sample, offset=2)
    assert bytes(arena_mv[2:]) == expected_json
    arena_mv.release()

    builtins_val = to_json_builtins(sample)
    _assert_no_raw_in_tree(builtins_val)
    assert builtins_val == decode_json(expected_json)

    if supports_nested_hook:
        nested_dict = {"z": sample, "a": 1}
        nested_list = [sample]
        nested_struct = _StructWrapper(item=sample)

        assert decode_json(encode_json_bytes(nested_dict)) == {"z": decode_json(expected_json), "a": 1}
        assert decode_json(encode_json_bytes(nested_list)) == [decode_json(expected_json)]
        assert decode_json(encode_json_bytes(nested_struct)) == {"item": decode_json(expected_json)}

        nested_buf = bytearray()
        encode_json_into(nested_dict, nested_buf)
        assert decode_json(nested_buf) == {"z": decode_json(expected_json), "a": 1}

        nested_arena = encode_json_into_arena(nested_struct)
        assert decode_json(bytes(nested_arena)) == {"item": decode_json(expected_json)}
        nested_arena.release()

        expected_sorted_nested = encode_json_bytes(_recursively_key_sorted({"z": decode_json(expected_json), "a": 1}))
        assert encode_json_sorted(nested_dict) == expected_sorted_nested

        nested_builtins = to_json_builtins(nested_dict)
        _assert_no_raw_in_tree(nested_builtins)
        assert nested_builtins == decode_json(encode_json_bytes(nested_dict))

        assert decode_json(JSONSerializer.default().encode_bytes(nested_dict)) == {
            "z": decode_json(expected_json),
            "a": 1,
        }
        assert decode_json(encode_json_bytes_with_encoders(nested_dict, {Path: str})) == {
            "z": decode_json(expected_json),
            "a": 1,
        }

        grpc_json = encode_grpc_frame_into(nested_struct, format="json")
        assert decode_json(bytes(grpc_json[5:])) == {"item": decode_json(expected_json)}
        grpc_json.release()

        grpc_mp = encode_grpc_frame_into(nested_struct, format="msgpack")
        assert decode_msgpack(bytes(grpc_mp[5:])) == {"item": decode_json(expected_json)}
        grpc_mp.release()

    if supports_msgpack_bytes:
        mp_top = encode_msgpack_bytes(sample)
        assert decode_msgpack(mp_top) == decode_json(expected_json)
        mp_nested = encode_msgpack_bytes({"m": sample, "arr": [sample], "s": _StructWrapper(item=sample)})
        assert decode_msgpack(mp_nested) == {
            "m": decode_json(expected_json),
            "arr": [decode_json(expected_json)],
            "s": {"item": decode_json(expected_json)},
        }


def test_json_serializer_non_default_formats_do_not_bypass_with_raw() -> None:
    """Verify non-default decimal_format or uuid_format disables Raw fast path and preserves format options."""
    sample_dec = decimal.Decimal("1.5")
    sample_uuid = uuid.UUID("12345678-1234-5678-1234-567812345678")
    model = _PydanticModelUnsorted(b=sample_dec, a=3)

    num_serializer = JSONSerializer(decimal_format="number")
    hex_serializer = JSONSerializer(uuid_format="hex")

    assert num_serializer._bytes_enc_hook is _json_mod._normalize_supported_value
    assert hex_serializer._bytes_enc_hook is _json_mod._normalize_supported_value
    assert num_serializer.encode_bytes({"d": sample_dec, "m": model}) == b'{"d":1.5,"m":{"b":"1.5","a":"a:3"}}'
    assert hex_serializer.encode_bytes({"u": sample_uuid, "m": model}) == (
        b'{"u":"12345678123456781234567812345678","m":{"b":"1.5","a":"a:3"}}'
    )

    buf = bytearray()
    num_serializer.encode_into(model, buf)
    assert bytes(buf) == b'{"b":"1.5","a":"a:3"}'


@pytest.mark.parametrize(
    ("target_type", "sample_value", "expected_wire", "uses_type_adapter_cache"),
    [
        (
            _PydanticModelUnsorted,
            _PydanticModelUnsorted(b=decimal.Decimal("3.5"), a=2),
            b'{"b":"3.5","a":"a:2"}',
            False,
        ),
        (
            _PydanticDataclassUnsorted,
            _PydanticDataclassUnsorted(b=decimal.Decimal("4.5"), a=5),
            b'{"b":"4.5","a":"dc:5"}',
            False,
        ),
        (
            list[_PydanticModelAlt],
            [_PydanticModelAlt(label="first"), _PydanticModelAlt(label="second")],
            b'[{"label":"first"},{"label":"second"}]',
            True,
        ),
        (
            dict[str, _PydanticModelAlt],
            {"k": _PydanticModelAlt(label="val")},
            b'{"k":{"label":"val"}}',
            True,
        ),
        (
            _PydanticModelAlt | _PydanticModelUnsorted,
            _PydanticModelAlt(label="union"),
            b'{"label":"union"}',
            True,
        ),
        (
            Annotated[_PydanticModelAlt, "meta"],
            _PydanticModelAlt(label="annotated"),
            b'{"label":"annotated"}',
            True,
        ),
        (
            _CustomSchemaToken,
            _CustomSchemaToken(99),
            b'"tok:99"',
            True,
        ),
    ],
    ids=[
        "base-model",
        "pydantic-dataclass",
        "list-model",
        "dict-model",
        "union-models",
        "annotated-model",
        "custom-core-schema",
    ],
)
def test_type_codec_registry_pydantic_and_compound_type_adapter_plans(
    target_type: Any,
    sample_value: Any,
    expected_wire: bytes,
    uses_type_adapter_cache: bool,
) -> None:
    """Verify TypeCodecRegistry compiles direct and compound Pydantic targets into kind='pydantic' plans."""
    plan = TypeCodecRegistry.compile(target_type)
    assert plan.kind == "pydantic"

    json_encoded = plan.encode(sample_value, format="json")
    assert json_encoded == expected_wire

    mp_encoded = plan.encode(sample_value, format="msgpack")
    assert decode_msgpack(mp_encoded) == decode_json(expected_wire)

    if target_type is not _CustomSchemaToken:
        if target_type is _PydanticModelUnsorted:
            json_input = b'{"b":"3.5","a":2}'
        elif target_type is _PydanticDataclassUnsorted:
            json_input = b'{"b":"4.5","a":5}'
        else:
            json_input = json_encoded
        assert plan.decode_buffer(json_input, format="json") == sample_value
        assert plan.decode_buffer(memoryview(json_input), format="json") == sample_value

        mp_input = encode_msgpack_bytes(decode_json(json_input))
        assert plan.decode_buffer(mp_input, format="msgpack") == sample_value
        assert plan.decode_buffer(memoryview(mp_input), format="msgpack") == sample_value
    else:
        assert plan.decode_buffer(b"99", format="json") == sample_value
        assert plan.decode_buffer(memoryview(b"99"), format="json") == sample_value
        mp_int = encode_msgpack_bytes(99)
        assert plan.decode_buffer(mp_int, format="msgpack") == sample_value
        assert plan.decode_buffer(memoryview(mp_int), format="msgpack") == sample_value

    if uses_type_adapter_cache:
        assert target_type in _pydantic_mod._TYPE_ADAPTER_CACHE
        assert get_pydantic_type_adapter(target_type) is _pydantic_mod._TYPE_ADAPTER_CACHE[target_type]


class _SerializerOrmBase(DeclarativeBase):
    pass


class _SerializerOrmChild(_SerializerOrmBase):
    __tablename__ = "serializer_orm_child"
    id: Mapped[int] = mapped_column(primary_key=True)
    parent_id: Mapped[int] = mapped_column(sa.ForeignKey("serializer_orm_parent.id"))
    label: Mapped[str] = mapped_column()


class _SerializerOrmParent(_SerializerOrmBase):
    __tablename__ = "serializer_orm_parent"
    id: Mapped[int] = mapped_column(primary_key=True)
    data: Mapped[str] = mapped_column()
    secret: Mapped[str] = mapped_column(deferred=True)
    children: Mapped[list[_SerializerOrmChild]] = relationship()


class _ParentSecretStruct(msgspec.Struct, frozen=True):
    id: int
    data: str
    secret: str


class _ParentChildrenStruct(msgspec.Struct, frozen=True):
    id: int
    data: str
    children: list[Any]


@pytest.mark.parametrize("use_generator", [False, True], ids=["single-row", "generator-iterable"])
def test_type_codec_plan_orm_to_struct_projects_scalars_and_accepts_generator(use_generator: bool) -> None:
    """Verify TypeCodecPlan.orm_to_struct projects loaded SQLAlchemy scalar fields and accepts generators."""
    engine = sa.create_engine("sqlite://")
    try:
        _SerializerOrmBase.metadata.create_all(engine)
        with Session(engine) as session:
            session.add(_SerializerOrmParent(id=1, data="alpha", secret="hidden-1"))
            session.add(_SerializerOrmParent(id=2, data="beta", secret="hidden-2"))
            session.commit()

        plan = TypeCodecRegistry.compile(MyStruct)
        with Session(engine) as session:
            rows = session.scalars(sa.select(_SerializerOrmParent).order_by(_SerializerOrmParent.id)).all()
            if use_generator:
                result = plan.orm_to_struct((row for row in rows), ["id", "data"], no_lazy_load=True)
                assert result == [MyStruct(id=1, data="alpha"), MyStruct(id=2, data="beta")]
            else:
                result = plan.orm_to_struct(rows[0], ["id", "data"], no_lazy_load=True)
                assert result == MyStruct(id=1, data="alpha")
    finally:
        engine.dispose()


@pytest.mark.parametrize(
    ("scenario", "target_type"),
    [
        ("deferred_column", _ParentSecretStruct),
        ("unloaded_relationship", _ParentChildrenStruct),
    ],
)
def test_type_codec_plan_orm_to_struct_forwards_no_lazy_load_raises(
    scenario: str,
    target_type: type[Any],
) -> None:
    """Verify TypeCodecPlan.orm_to_struct forwards no_lazy_load=True and raises LazyLoadError on unloaded attrs."""
    engine = sa.create_engine("sqlite://")
    try:
        _SerializerOrmBase.metadata.create_all(engine)
        with Session(engine) as session:
            parent = _SerializerOrmParent(id=1, data="ada", secret="top-secret")
            parent.children = [_SerializerOrmChild(id=10, label="child-a")]
            session.add(parent)
            session.commit()

        plan = TypeCodecRegistry.compile(target_type)
        with Session(engine) as session:
            row = session.scalars(sa.select(_SerializerOrmParent).order_by(_SerializerOrmParent.id)).first()
            assert row is not None
            with pytest.raises(LazyLoadError):
                plan.orm_to_struct(row, no_lazy_load=True)

            hydrated = plan.orm_to_struct(row, no_lazy_load=False)
            assert hydrated.id == 1
            assert hydrated.data == "ada"
            if scenario == "deferred_column":
                assert hydrated.secret == "top-secret"
            else:
                assert len(hydrated.children) == 1
    finally:
        engine.dispose()


def test_json_encode_fast_path_bypasses_pydantic_lookup_and_preserves_nested_models(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify dict, list, and msgspec.Struct bypass get_pydantic_serializer while Pydantic models still serialize."""
    calls: list[Any] = []
    real_get_pydantic_serializer = _pydantic_mod.get_pydantic_serializer

    def _spy_get_pydantic_serializer(obj_or_type: Any) -> Any | None:
        calls.append(obj_or_type)
        return real_get_pydantic_serializer(obj_or_type)

    monkeypatch.setattr(_json_mod, "get_pydantic_serializer", _spy_get_pydantic_serializer)

    dict_payload = {"id": 1, "name": "ada"}
    list_payload = [1, "two", {"three": 3}]
    struct_payload = MyStruct(id=7, data="fast")

    assert encode_json_bytes(dict_payload) == b'{"id":1,"name":"ada"}'
    assert encode_json_bytes(list_payload) == b'[1,"two",{"three":3}]'
    assert encode_json_bytes(struct_payload) == b'{"id":7,"data":"fast"}'

    buf = bytearray()
    encode_json_into(struct_payload, buf)
    assert bytes(buf) == b'{"id":7,"data":"fast"}'
    assert calls == []

    model = _PydanticModelUnsorted(b=decimal.Decimal("2.5"), a=4)
    assert encode_json_bytes(model) == b'{"b":"2.5","a":"a:4"}'
    assert calls == [model]

    calls.clear()
    nested = {"item": model}
    assert decode_json(encode_json_bytes(nested)) == {"item": {"b": "2.5", "a": "a:4"}}
    assert calls == [model]


def test_json_serializer_isolates_thread_local_default_encoders() -> None:
    """Verify JSONSerializer reuses and isolates default and custom encoders per thread."""
    serializer = JSONSerializer.default()

    assert serializer.encode_bytes({"ok": True}) == b'{"ok":true}'
    main_encoder = _schema_mod.THREAD_ENCODER_POOL.default_json_encoder
    assert main_encoder is not None
    assert serializer.encode_bytes({"ok": False}) == b'{"ok":false}'
    assert _schema_mod.THREAD_ENCODER_POOL.default_json_encoder is main_encoder

    worker_encoder_ids: list[int] = []
    custom_outputs: list[bytes] = []

    def _worker(idx: int) -> None:
        assert serializer.encode_bytes({"worker": idx}) == f'{{"worker":{idx}}}'.encode()
        enc = _schema_mod.THREAD_ENCODER_POOL.default_json_encoder
        assert enc is not None
        worker_encoder_ids.append(id(enc))
        encoded_custom = encode_json_bytes_with_encoders(
            {"path": Path(f"/tmp/item-{idx}")},
            {Path: lambda p: f"p:{p.as_posix()}"},
        )
        custom_outputs.append(encoded_custom)

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(_worker, idx) for idx in range(2)]
        for fut in futures:
            fut.result(timeout=5.0)

    assert len(worker_encoder_ids) == 2
    assert all(enc_id != id(main_encoder) for enc_id in worker_encoder_ids)
    assert sorted(custom_outputs) == [
        b'{"path":"p:/tmp/item-0"}',
        b'{"path":"p:/tmp/item-1"}',
    ]


@pytest.mark.parametrize(
    "script",
    [
        pytest.param(
            """
import datetime
import decimal
import sys

from vertebra.utils.serializers import encode_json_bytes, to_json_builtins
from vertebra.utils.type_guards import is_attrs_instance, is_pydantic_model, is_schema

assert is_pydantic_model(42) is False
assert is_attrs_instance(42) is False
assert is_schema("x") is False
payload = {"d": decimal.Decimal("1"), "t": datetime.datetime.now(datetime.UTC)}
assert b'"d":"1"' in encode_json_bytes(payload)
assert to_json_builtins(payload)["d"] == "1"

forbidden = ("pydantic", "numpy", "attrs", "uuid_utils")
loaded = [name for name in forbidden if name in sys.modules]
assert not loaded, f"Unexpectedly loaded: {loaded}"

import attrs
import pydantic

class RealModel(pydantic.BaseModel):
    x: int

@attrs.define
class RealAttrs:
    y: int

m = RealModel(x=1)
a = RealAttrs(y=2)
assert is_pydantic_model(m) is True
assert is_attrs_instance(a) is True
assert is_schema(m) is True
assert is_schema(a) is True
assert encode_json_bytes(m) == b'{"x":1}'
assert encode_json_bytes(a) == b'{"y":2}'
""",
            id="guards-and-json-keep-optionals-unloaded",
        ),
        pytest.param(
            """
import sys

import vertebra.framework.routing.router
assert "vertebra.framework.routing.procedures" not in sys.modules
assert "vertebra.framework.routing.websocket" not in sys.modules

import vertebra.wasm
import vertebra.framework.frontend.inertia
from vertebra import Vertebra, get

assert Vertebra is not None
assert callable(get)
forbidden = (
    "wasmtime",
    "vertebra.build._native",
    "vertebra.framework.routing.websocket",
)
loaded = [name for name in forbidden if name in sys.modules]
assert not loaded, f"Unexpectedly loaded: {loaded}"
""",
            id="lazy-wasm-inertia-and-router-imports",
        ),
    ],
)
def test_cold_subprocess_optional_and_lazy_imports(script: str) -> None:
    """Verify guards, JSON encoding, wasm, inertia, and core router leave optional modules unloaded."""
    proc = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    assert proc.returncode == 0, f"stdout={proc.stdout}\nstderr={proc.stderr}"
