from __future__ import annotations

import dataclasses
import datetime
import decimal
import enum
import gc
import uuid
from pathlib import Path
from typing import Any

import msgspec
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
    encode_json_sorted,
    encode_jsonl,
    encode_msgpack_bytes,
    encode_msgpack_into,
    get_default_json_serializer,
    get_default_msgpack_serializer,
)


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
    """Verify BaseStruct hierarchy classes disable GC tracking and omit defaults."""
    cfg = cls.__struct_config__
    assert cfg.gc is False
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

    assert not gc.is_tracked(mutable_base)
    assert not gc.is_tracked(mutable_camel)
    assert not gc.is_tracked(frozen_base)
    assert not gc.is_tracked(frozen_camel)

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
