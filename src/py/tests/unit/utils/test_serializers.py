from __future__ import annotations

import dataclasses
import datetime
import decimal
import enum
import functools
import gc
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Annotated, Any

import attrs
import msgspec
import pydantic
import pytest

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
    encode_json_into_arena,
    encode_json_sorted,
    encode_jsonl,
    encode_msgpack_bytes,
    encode_msgpack_into,
    encode_msgpack_into_arena,
    get_default_json_serializer,
    get_default_msgpack_serializer,
)
from vertebra.utils.serializers import _json as _json_mod
from vertebra.utils.serializers import _schema as _schema_mod
from vertebra.utils.serializers import _zero_copy as _zero_copy_mod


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
    def FromString(cls, buf: bytes | memoryview) -> _DummyProtobufMessage:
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
    snapshot_after_first = serializer._typed_decoders

    second_decoded = serializer.decode(payload, type=MyStruct)
    assert second_decoded == first_decoded
    assert serializer._typed_decoders is snapshot_after_first
    assert serializer._typed_decoders[MyStruct] is cached_decoder

    pool = ThreadPoolExecutor(max_workers=1)
    try:
        with serializer._decoder_lock:
            future = pool.submit(serializer.decode, payload, type=MyStruct)
            locked_hit = future.result(timeout=2.0)
    finally:
        pool.shutdown(wait=True)

    assert locked_hit == MyStruct(id=42, data="cached")

    other_decoded = serializer.decode(second_payload, type=MyData)
    assert other_decoded == MyData(name="ada", age=36)
    assert serializer._typed_decoders is not snapshot_after_first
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
    """Verify custom encoder caching, lock-free hit path, MRO fallback, and caller dict mutation isolation."""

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
    cached_encoder = _json_mod._CUSTOM_ENCODERS[cache_key]

    second = encode_json_bytes_with_encoders({"base": _CustomBaseValue("c")}, {_CustomBaseValue: _encode_v1})
    assert decode_json(second) == {"base": "v1:c"}
    assert _json_mod._CUSTOM_ENCODERS[cache_key] is cached_encoder

    pool = ThreadPoolExecutor(max_workers=1)
    try:
        with _json_mod._CUSTOM_ENCODER_LOCK:
            future = pool.submit(
                encode_json_bytes_with_encoders,
                {"base": _CustomBaseValue("lockfree")},
                encoders,
            )
            locked_hit = future.result(timeout=2.0)
    finally:
        pool.shutdown(wait=True)

    assert locked_hit == b'{"base":"v1:lockfree"}'

    encoders[_CustomBaseValue] = _encode_v2
    mutated = encode_json_bytes_with_encoders({"base": _CustomBaseValue("d")}, encoders)
    assert decode_json(mutated) == {"base": "v2:d"}

    original_still_intact = encode_json_bytes_with_encoders(
        {"base": _CustomBaseValue("e")},
        {_CustomBaseValue: _encode_v1},
    )
    assert decode_json(original_still_intact) == {"base": "v1:e"}
    assert _json_mod._CUSTOM_ENCODERS[cache_key] is cached_encoder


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
    """Verify _CUSTOM_ENCODERS enforces the 256-entry FIFO eviction cap."""
    original_cache = _json_mod._CUSTOM_ENCODERS
    try:
        _json_mod._CUSTOM_ENCODERS = {}
        keys: list[tuple[tuple[Any, Any], ...]] = []
        for idx in range(260):

            def _make_encoder(tag: int) -> Any:
                return lambda val: f"{tag}:{val.label}"

            mapping = {_CustomBaseValue: _make_encoder(idx)}
            keys.append(tuple(mapping.items()))
            encoded = encode_json_bytes_with_encoders({"v": _CustomBaseValue("x")}, mapping)
            assert encoded == f'{{"v":"{idx}:x"}}'.encode()

        assert len(_json_mod._CUSTOM_ENCODERS) == 256
        assert keys[0] not in _json_mod._CUSTOM_ENCODERS
        assert keys[3] not in _json_mod._CUSTOM_ENCODERS
        assert keys[4] in _json_mod._CUSTOM_ENCODERS
        assert keys[-1] in _json_mod._CUSTOM_ENCODERS
    finally:
        _json_mod._CUSTOM_ENCODERS = original_cache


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
    first_snapshot = serializer._ext_decoders

    assert serializer.decode(ext_payload, ext_hook=_decode_ext) == (7, b"test-token-placeholder")
    assert serializer._ext_decoders is first_snapshot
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
        TypeCodecRegistry._cache = {}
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
    """Verify compiled TypeCodecPlan resolves calling-thread pooled encoders concurrently across 8 threads."""
    struct_plan = TypeCodecRegistry.compile(MyStruct)
    pyd_plan = TypeCodecRegistry.compile(_SamplePydanticPayload)
    attrs_plan = TypeCodecRegistry.compile(_SampleAttrsPayload)

    assert struct_plan.json_encoder is _zero_copy_mod._encode_zero_copy_json
    assert struct_plan.msgpack_encoder is _zero_copy_mod._encode_zero_copy_msgpack
    assert attrs_plan.json_encoder is _zero_copy_mod._encode_attrs_json
    assert attrs_plan.msgpack_encoder is _zero_copy_mod._encode_attrs_msgpack

    thread_count = 8
    barrier = threading.Barrier(thread_count)

    def _worker(tid: int) -> tuple[int, int, int]:
        barrier.wait(timeout=5.0)
        sample_struct = MyStruct(id=tid, data=f"t-{tid}")
        sample_pyd = _SamplePydanticPayload(item_id=tid, token=f"token-{tid}")
        sample_attrs = _SampleAttrsPayload(item_id=tid, token=f"attrs-{tid}")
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
        json_pool = _schema_mod._THREAD_ENCODER_POOL.json_encoders
        mp_pool = _schema_mod._THREAD_ENCODER_POOL.msgpack_encoders
        return (
            id(json_pool[(_zero_copy_mod._default_zero_copy_enc_hook, "string", "canonical", None)]),
            id(mp_pool[(_zero_copy_mod._default_zero_copy_enc_hook, "string", "canonical")]),
            id(json_pool[(_zero_copy_mod._attrs_enc_hook, "string", "canonical", None)]),
        )

    with ThreadPoolExecutor(max_workers=thread_count) as pool:
        futures = [pool.submit(_worker, idx) for idx in range(thread_count)]
        encoder_ids = [future.result(timeout=15.0) for future in futures]

    assert len({row[0] for row in encoder_ids}) == thread_count
    assert len({row[1] for row in encoder_ids}) == thread_count
    assert len({row[2] for row in encoder_ids}) == thread_count


def test_json_path_values_match_messagepack() -> None:
    path = Path("logs") / "run.log"
    assert decode_json(encode_json_bytes({"file": path})) == {"file": str(path)}
    assert encode_json_bytes_with_encoders(path, {Path: lambda _: "custom"}) == b'"custom"'
