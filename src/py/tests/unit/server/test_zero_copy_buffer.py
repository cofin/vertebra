"""Unit tests for zero-copy Py_buffer response submission and Request.body_view."""

import contextlib
import dataclasses
import gc
import struct
import subprocess
import sys
import weakref
from collections import deque
from collections.abc import Buffer, Iterator, Mapping
from typing import Any, cast

import attrs
import msgspec
import pydantic
import pytest
import sqlalchemy as sa
from django.db.models.fields.related_descriptors import ForwardManyToOneDescriptor
from django.db.models.query_utils import DeferredAttribute
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column, relationship, selectinload

from tests.unit.shm_test_support import unique_shm_name
from vertebra._typing import LazyLoadError as InternalLazyLoadError
from vertebra._typing import VertebraError
from vertebra._vertebra import (
    STREAM_FLAG_FINAL,
    STREAM_FLAG_HEADERS_SENT,
    STREAM_FLAG_STREAMING,
    RawJsonResponse,
    RawMsgPackResponse,
    Request,
    Response,
    WsgiInput,
    _set_stream_sink,
    hydrate_one_vectorcall,
    hydrate_rows_vectorcall,
    init_transport,
    max_stream_frame_payload,
    orm_to_struct_vectorcall,
    submit_batch_raw,
    submit_stream_frame,
)
from vertebra._vertebra import (
    ArrowCursor as RustArrowCursor,
)
from vertebra._vertebra import (
    LazyLoadError as NativeLazyLoadError,
)
from vertebra.db.arrow import ArrowCursor
from vertebra.server.routing.direct import (
    ARROW_STREAM_MEDIA_TYPE,
    serialize_fastpath_special_result,
)
from vertebra.storage import AsyncObjectStore, StreamingStorageResponse
from vertebra.storage._native import StorageBuffer
from vertebra.typing import LazyLoadError


def test_request_body_view_returns_readonly_memoryview() -> None:
    """Verify Request.body_view exposes a read-only memoryview matching Request.body."""
    payload = b'{"event":"zero-copy","count":42}'
    req = Request.from_parts("POST", "/ingest", payload)

    view = req.body_view
    assert isinstance(view, memoryview)
    assert view.readonly is True
    assert bytes(view) == payload
    assert req.body == payload

    with pytest.raises(TypeError):
        view[0] = 0x7F


def test_request_body_view_empty_body_returns_empty_memoryview() -> None:
    """Verify Request.body_view returns an empty read-only memoryview when body is empty."""
    req = Request.from_parts("GET", "/empty", b"")
    view = req.body_view
    assert isinstance(view, memoryview)
    assert view.readonly is True
    assert len(view) == 0
    assert req.body is None


def test_response_from_buffer_accepts_bytes_bytearray_and_memoryview() -> None:
    """Verify Response.from_buffer reads contiguous bytes, bytearray, and sliced memoryview."""
    raw_bytearray = bytearray(b"prefix-payload-suffix")
    sliced_view = memoryview(raw_bytearray)[7:14]

    resp_mv = Response.from_buffer(
        201,
        sliced_view,
        headers=[("content-type", "text/plain")],
        request_id=55,
    )
    assert resp_mv.status == 201
    assert resp_mv.body == b"payload"
    assert resp_mv.request_id == 55
    assert resp_mv.headers == [(b"content-type", b"text/plain")]

    resp_ba = Response.from_buffer(200, raw_bytearray, request_id=56)
    assert resp_ba.body == b"prefix-payload-suffix"

    resp_bytes = Response.from_buffer(200, b"direct-bytes", request_id=57)
    assert resp_bytes.body == b"direct-bytes"


def test_submit_stream_frame_single_and_multi_chunk_delivery() -> None:
    """Verify submit_stream_frame delivers single frames and splits payloads exceeding max_stream_frame_payload."""
    init_transport()
    delivered: list[tuple[int, int, int, list[tuple[bytes, bytes]], bytes]] = []

    def sink(
        req_id: int,
        status: int,
        flags: int,
        headers: list[tuple[bytes, bytes]],
        body: bytes,
    ) -> bool:
        delivered.append((req_id, status, flags, headers, body))
        return True

    _set_stream_sink(sink)
    try:
        small_view = memoryview(b"compact-stream-payload")
        submit_stream_frame(
            101,
            200,
            STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT | STREAM_FLAG_FINAL,
            [("content-type", "application/octet-stream")],
            small_view,
        )
        assert delivered == [
            (
                101,
                200,
                STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT | STREAM_FLAG_FINAL,
                [(b"content-type", b"application/octet-stream")],
                b"compact-stream-payload",
            )
        ]

        delivered.clear()
        pattern = bytes(range(251))
        large_size = max_stream_frame_payload() + 64 * 1024
        large_payload = bytearray((pattern * ((large_size // len(pattern)) + 1))[:large_size])
        submit_stream_frame(
            202,
            200,
            STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT | STREAM_FLAG_FINAL,
            [("content-type", "application/octet-stream"), ("x-stream", "true")],
            memoryview(large_payload),
        )
        assert len(delivered) >= 2

        reassembled = bytearray()
        for idx, (req_id, status, flags, headers, chunk) in enumerate(delivered):
            assert req_id == 202
            assert status == 200
            assert (flags & STREAM_FLAG_STREAMING) != 0

            if idx == 0:
                assert (flags & STREAM_FLAG_HEADERS_SENT) != 0
                assert headers == [(b"content-type", b"application/octet-stream"), (b"x-stream", b"true")]
            else:
                assert (flags & STREAM_FLAG_HEADERS_SENT) == 0
                assert headers == []

            if idx == len(delivered) - 1:
                assert (flags & STREAM_FLAG_FINAL) != 0
            else:
                assert (flags & STREAM_FLAG_FINAL) == 0

            reassembled.extend(chunk)

        assert bytes(reassembled) == bytes(large_payload)
    finally:
        _set_stream_sink(None)


def test_request_buffer_protocol_and_anchored_lifetime() -> None:
    """Verify Request implements buffer protocol and anchors body_view lifetime."""
    payload = b"anchored-zero-copy-payload-0123456789"
    req = Request.from_parts("POST", "/anchor", payload)

    direct_view = memoryview(req)
    assert direct_view.readonly is True
    assert bytes(direct_view) == payload

    view = req.body_view
    assert view.readonly is True
    assert view.obj is req

    del direct_view
    del req
    gc.collect()

    assert bytes(view) == payload


def test_submit_batch_raw_accepts_buffers() -> None:
    """Verify submit_batch_raw accepts bytes, bytearray, and memoryview across single and multi-item batches."""
    init_transport()
    req = Request.from_parts("POST", "/echo", b"echo-buffer-view")

    submit_batch_raw([(1001, 200, req.body_view)])
    submit_batch_raw([(1002, 201, bytearray(b"mutable-buffer"), memoryview(b""))])
    submit_batch_raw(
        [
            (1003, 200, b"bytes-item"),
            (1004, 200, bytearray(b"bytearray-item")),
            (1005, 200, req.body_view),
            (1006, 202, req.body_view, memoryview(b"")),
        ]
    )


@pytest.mark.parametrize("container_kind", ["list", "tuple", "generator"])
def test_submit_batch_raw_mixed_containers_and_headers(container_kind: str) -> None:
    """Verify submit_batch_raw accepts lists, tuples, and generators with mixed buffers and compact headers."""
    init_transport()
    req = Request.from_parts("POST", "/batch", b"anchored-batch-body")
    compact_headers = b"\x0ccontent-type\x0a\x00text/plain"
    items: list[tuple[Any, ...]] = [
        (1101, 200, b"bytes-payload"),
        (1102, 201, bytearray(b"bytearray-payload"), compact_headers),
        (1103, 202, memoryview(b"memoryview-payload"), memoryview(compact_headers)),
        (1104, 204, req.body_view, None),
    ]

    if container_kind == "list":
        submit_batch_raw([])
        submit_batch_raw(items)
    elif container_kind == "tuple":
        submit_batch_raw(())
        submit_batch_raw(tuple(items))
    else:
        empty_entered = False

        def _empty_generator() -> Any:
            nonlocal empty_entered
            empty_entered = True
            yield from ()

        submit_batch_raw(_empty_generator())
        assert empty_entered is True

        yielded_ids: list[int] = []
        reentrant_fired = False

        def _reentrant_generator() -> Any:
            nonlocal reentrant_fired
            for idx, entry in enumerate(items):
                if idx == 1:
                    submit_batch_raw(((1199, 200, b"reentrant-ok"),))
                    reentrant_fired = True
                yielded_ids.append(entry[0])
                yield entry

        submit_batch_raw(_reentrant_generator())
        assert reentrant_fired is True
        assert yielded_ids == [1101, 1102, 1103, 1104]


def test_submit_batch_raw_iterator_error_and_contract_validation() -> None:
    """Verify mid-iteration errors and malformed batch entries raise cleanly without wedging transport."""
    init_transport()
    yielded_before_error: list[int] = []
    closed_cleanly = False

    def _failing_batch() -> Any:
        nonlocal closed_cleanly
        try:
            yielded_before_error.append(1201)
            yield (1201, 200, b"first-item", b"\x04x-id\x01\x001")
            msg = "simulated mid-batch failure"
            raise RuntimeError(msg)
        finally:
            closed_cleanly = True

    with pytest.raises(RuntimeError, match="simulated mid-batch failure"):
        submit_batch_raw(_failing_batch())

    assert yielded_before_error == [1201]
    assert closed_cleanly is True

    with pytest.raises(TypeError, match="submit_batch_raw items must be Response instances or 3/4-tuples"):
        submit_batch_raw(cast("Any", ["not-a-tuple"]))

    with pytest.raises(ValueError, match="submit_batch_raw tuples must have 3 or 4 elements"):
        submit_batch_raw(cast("Any", [(1203, 200)]))

    with pytest.raises(TypeError):
        submit_batch_raw(cast("Any", [(1204, 200, 12345)]))

    submit_batch_raw([(1202, 200, b"recovery-item")])


@pytest.mark.parametrize("container_kind", ["list", "tuple", "generator"])
def test_submit_batch_raw_accepts_response_and_mixed_batches(container_kind: str) -> None:
    """Verify submit_batch_raw accepts Response instances and mixed Response/tuple batches."""
    init_transport()
    mutable_body = bytearray(b"mutable-copy-check")
    writable_view = memoryview(bytearray(b"writable-view-check"))
    items: list[Any] = [
        Response(200, b"hi", [("x-a", "1")], 1),
        (2, 201, b"ok"),
        (3, 202, mutable_body),
        (4, 203, writable_view),
    ]

    if container_kind == "list":
        submit_batch_raw(cast("Any", items))
    elif container_kind == "tuple":
        submit_batch_raw(cast("Any", tuple(items)))
    else:
        submit_batch_raw(cast("Any", (entry for entry in items)))

    mutable_body[:] = b"X" * len(mutable_body)
    writable_view[:] = b"Y" * len(writable_view)


def test_submit_stream_frame_raises_runtime_error_when_sink_disconnected() -> None:
    """Verify submit_stream_frame propagates BatchBridge Disconnected as RuntimeError."""
    init_transport()
    _set_stream_sink(None)
    with pytest.raises(RuntimeError, match="failed to submit stream frame"):
        submit_stream_frame(
            501,
            200,
            STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT | STREAM_FLAG_FINAL,
            [("content-type", "text/plain")],
            b"chunk",
        )


def test_max_stream_frame_payload_matches_vre2_24b_header() -> None:
    """Verify max_stream_frame_payload reflects 2 MiB xlarge slot minus 8B ring header and 24B VRE2 header."""
    expected_vre2_max_payload = (2 * 1024 * 1024) - 8 - 24
    assert max_stream_frame_payload() == expected_vre2_max_payload


def test_serialize_fastpath_special_result_returns_zero_copy_arrow_memoryview() -> None:
    """Verify serialize_fastpath_special_result returns ArrowCursor buffer_view without bytes(...) copy."""
    backing = bytearray(b"ARROW1\x00\x00zero-copy-ipc-stream")
    py_cursor = ArrowCursor(backing, rows=[(1,)], columns=["id"])
    serialized = serialize_fastpath_special_result(py_cursor)
    assert serialized is not None
    status, headers, raw_view = serialized
    assert status == 200
    assert (b"content-type", ARROW_STREAM_MEDIA_TYPE) in headers
    assert (b"content-length", str(len(backing)).encode("ascii")) in headers
    assert isinstance(raw_view, memoryview)
    assert raw_view.obj is backing

    shm_name = unique_shm_name("zcarrow")
    shm_cursor = RustArrowCursor.write_ipc_to_shm(shm_name, bytes(backing), 1)
    try:
        shm_serialized = serialize_fastpath_special_result(shm_cursor)
        assert shm_serialized is not None
        assert isinstance(shm_serialized[2], memoryview)
        assert bytes(shm_serialized[2]) == bytes(backing)
        del shm_serialized
    finally:
        shm_cursor.release()

    class ImpostorArrowCursor:
        def buffer_view(self) -> memoryview:
            return memoryview(b"impostor")

    assert serialize_fastpath_special_result(ImpostorArrowCursor()) is None


@pytest.mark.parametrize(
    ("range_header", "status", "content_range", "expected"),
    [
        (None, 200, None, bytes(range(100))),
        ("items=0-5", 200, None, bytes(range(100))),
        ("bytes=0-15", 206, "bytes 0-15/100", bytes(range(16))),
        ("bytes=80-", 206, "bytes 80-99/100", bytes(range(80, 100))),
        ("bytes=-12", 206, "bytes 88-99/100", bytes(range(88, 100))),
        ("bytes=60-999", 206, "bytes 60-99/100", bytes(range(60, 100))),
        ("bytes=-999", 206, "bytes 0-99/100", bytes(range(100))),
        ("bytes=100-110", 416, "bytes */100", b""),
        ("bytes=40-10", 416, "bytes */100", b""),
        ("bytes=-0", 416, "bytes */100", b""),
        ("bytes=0-2,4-6", 416, "bytes */100", b""),
        ("bytes=wat", 416, "bytes */100", b""),
    ],
)
async def test_storage_response_async_ranges(
    range_header: str | None, status: int, content_range: str | None, expected: bytes
) -> None:
    """Native memory storage produces exact HTTP range bodies through both async seams."""
    store = AsyncObjectStore("memory://")
    await store.put("video.mp4", bytes(range(100)), content_type="video/mp4")
    response = await StreamingStorageResponse.from_async_store(
        store, "video.mp4", range_header=range_header, chunk_size=7
    )
    chunks = [chunk async for chunk in response.aiter_chunks()]
    assert b"".join(bytes(chunk) for chunk in chunks) == expected
    if status == 200:
        assert all(isinstance(chunk, StorageBuffer) for chunk in chunks)
    assert all(len(chunk) <= 7 for chunk in chunks)
    resolved_status, header_pairs, body = await response.to_async_fastpath_tuple()
    headers = dict(header_pairs)
    assert resolved_status == status
    assert bytes(body) == expected
    assert headers[b"accept-ranges"] == b"bytes"
    assert headers[b"content-length"] == str(len(expected)).encode()
    assert headers[b"content-type"] == b"video/mp4"
    assert headers.get(b"content-range") == (content_range.encode() if content_range else None)
    etag = (await store.head("video.mp4")).etag
    assert etag is not None
    assert etag.startswith('"')
    assert etag.endswith('"')
    assert headers[b"etag"] == etag.encode()


@pytest.mark.parametrize(
    ("range_header", "expected_status", "expected_body"),
    [(None, 200, b"0123456789"), ("bytes=2-5", 206, b"2345"), ("bytes=10-", 416, b"")],
)
async def test_async_storage_handler_submits_native_fastpath_frames(
    range_header: str | None, expected_status: int, expected_body: bytes
) -> None:
    """An explicit async handler resolves storage before native DirectRouteDispatcher buffer submission."""
    store = AsyncObjectStore("memory://")
    await store.put("body", b"0123456789")

    async def handler() -> tuple[int, list[tuple[bytes, bytes]], bytes | memoryview]:
        response = await StreamingStorageResponse.from_async_store(store, "body", range_header=range_header)
        return await response.to_async_fastpath_tuple()

    status, headers, body = await handler()
    if expected_status == 200:
        assert isinstance(body, memoryview)
        assert isinstance(body.obj, StorageBuffer)
    native = Response.from_buffer(status, body, headers=cast("Any", headers), request_id=303)
    assert native.status == expected_status
    assert native.body == expected_body
    assert dict(native.headers)[b"content-length"] == str(len(expected_body)).encode()
    init_transport()
    delivered: list[tuple[int, int, int, list[tuple[bytes, bytes]], bytes]] = []

    def sink(
        req_id: int,
        resp_status: int,
        resp_flags: int,
        resp_headers: list[tuple[bytes, bytes]],
        resp_body: bytes,
    ) -> bool:
        delivered.append((req_id, resp_status, resp_flags, resp_headers, resp_body))
        return True

    text_headers = [(key.decode("latin-1"), value.decode("latin-1")) for key, value in headers]
    _set_stream_sink(sink)
    try:
        submit_batch_raw([(303, status, body)])
        submit_stream_frame(
            303,
            status,
            STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT | STREAM_FLAG_FINAL,
            text_headers,
            body,
        )
        assert len(delivered) == 1
        req_id, wire_status, wire_flags, wire_headers, wire_body = delivered[0]
        assert req_id == 303
        assert wire_status == expected_status
        assert wire_flags == (STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT | STREAM_FLAG_FINAL)
        assert dict(wire_headers) == dict(headers)
        assert wire_body == expected_body
    finally:
        _set_stream_sink(None)


class _DecodeItem(msgspec.Struct, frozen=True, gc=False):
    id: int
    name: str


class _TaggedItem(msgspec.Struct, frozen=True, gc=False, tag=True):
    id: int
    name: str


class _TaggedAlt(msgspec.Struct, frozen=True, gc=False, tag=True):
    code: str
    active: bool


class _PydanticItem(pydantic.BaseModel):
    id: int
    name: str


class _DefaultedRow(msgspec.Struct, frozen=True, gc=False):
    a: int
    b: str = "default-b"
    c: int = 99


class _KwOnlyRow(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    first: int
    middle: str = "mid"
    last: int


@dataclasses.dataclass
class _SafeDataclassRow:
    a: int
    b: str = "default-b"
    c: int = 99


@dataclasses.dataclass(kw_only=True)
class _KwOnlyDataclassRow:
    first: int
    middle: str = "mid"
    last: int


@dataclasses.dataclass
class _CustomInitDataclassRow:
    a: int
    b: str

    def __init__(self, a: int, b: str) -> None:
        self.a = a + 1
        self.b = b


@pydantic.dataclasses.dataclass
class _PydanticDataclassRow:
    id: int
    name: str


@attrs.define
class _SafeAttrsRow:
    a: int
    b: str = "default-b"
    c: int = 99


@attrs.define(kw_only=True)
class _KwOnlyAttrsRow:
    first: int
    middle: str = "mid"
    last: int


@attrs.define
class _ValidatedAttrsRow:
    a: int = attrs.field(validator=attrs.validators.instance_of(int))
    b: str


@attrs.define
class _PrivateAliasAttrsRow:
    _a: int
    b: str


class _ExplodingMapping(Mapping[str, Any]):
    def __init__(self, data: dict[str, Any], fail_key: str | None = None, *, b: str | None = None) -> None:
        self._data = data
        self._fail_key = fail_key
        if b is not None:
            self.b = b

    def __getitem__(self, key: str) -> Any:
        if self._fail_key is not None and key == self._fail_key:
            msg = f"boom accessing {key}"
            raise RuntimeError(msg)
        return self._data[key]

    def __iter__(self) -> Iterator[str]:
        return iter(self._data)

    def __len__(self) -> int:
        return len(self._data)


class _BufferCapturingValidator:
    def __init__(self) -> None:
        self.seen_types: list[type[Any]] = []
        self.exporter: object | None = None
        self.seen_readonly: list[bool] = []
        self.seen_bytes: list[bytes] = []

    def validate_json(self, buf: Buffer) -> dict[str, Any]:
        self.seen_types.append(type(buf))
        if isinstance(buf, memoryview):
            self.exporter = buf.obj
            self.seen_readonly.append(buf.readonly)
        else:
            self.seen_readonly.append(False)
        raw = bytes(buf)
        self.seen_bytes.append(raw)
        return cast("dict[str, Any]", msgspec.json.decode(buf))


@pytest.mark.parametrize("source_kind", ["request", "wsgi"])
def test_decode_with_zero_copy_memoryview_and_decoders(source_kind: str) -> None:
    """Verify Request.decode_with and WsgiInput.decode_with pass read-only memoryviews to pre-compiled decoders."""
    expected = _DecodeItem(id=7, name="alpha")
    seen_views: list[tuple[bool, bool, bytes]] = []

    def _inspect_and_decode(decoder: Any) -> Any:
        def _wrapper(buf: Buffer) -> Any:
            seen_views.append((isinstance(buf, memoryview), isinstance(buf, memoryview) and buf.readonly, bytes(buf)))
            return decoder(buf)

        return _wrapper

    if source_kind == "request":
        payload = msgspec.json.encode(expected)
        json_decoder = msgspec.json.Decoder(_DecodeItem).decode
        req = Request.from_parts("POST", "/decode-with", payload)
        assert req.decode_with(json_decoder) == expected
        assert req.decode_with(_inspect_and_decode(json_decoder)) == expected
        assert seen_views == [(True, True, payload)]
    else:
        payload = msgspec.msgpack.encode(expected)
        msgpack_decoder = msgspec.msgpack.Decoder(_DecodeItem).decode
        wsgi_direct = WsgiInput(payload)
        assert wsgi_direct.decode_with(msgpack_decoder) == expected
        assert wsgi_direct.read() == b""

        wsgi_inspected = WsgiInput(payload)
        assert wsgi_inspected.decode_with(_inspect_and_decode(msgpack_decoder)) == expected
        assert wsgi_inspected.read() == b""
        assert seen_views == [(True, True, payload)]


def test_wsgi_input_decoder_can_keep_a_slice_and_read_the_consumed_stream() -> None:
    """The decoder sees EOF on the stream and can return a slice of the unread bytes."""

    def decode(stream: WsgiInput) -> memoryview:
        assert stream.read(5) == b"skip:"

        def retain(buf: Buffer) -> memoryview:
            assert stream.read() == b""
            assert isinstance(buf, memoryview)
            return buf[7:]

        return stream.decode_with(retain)

    view = decode(WsgiInput(b"skip:prefix:payload"))
    assert isinstance(view.obj, WsgiInput)
    assert view.readonly
    assert bytes(view) == b"payload"


def test_wsgi_input_msgpack_retains_the_source_of_binary_fields() -> None:
    """Typed MessagePack decoding can return a view directly into the request body."""
    stream = WsgiInput(b"skip:" + msgspec.msgpack.encode(b"payload"))
    assert stream.read(5) == b"skip:"
    view = stream.decode_msgspec(memoryview, "msgpack")
    del stream
    assert isinstance(view.obj, WsgiInput)
    assert view.readonly
    assert bytes(view) == b"payload"


@pytest.mark.parametrize("source_kind", ["request", "wsgi"])
@pytest.mark.parametrize("frames", [False, True], ids=["unary", "stream"])
def test_grpc_decoder_can_keep_individual_frame_views(source_kind: str, frames: bool) -> None:
    """Each returned view pins the original exporter and excludes the frame header."""

    class Message:
        @staticmethod
        def from_bytes(payload: memoryview) -> memoryview:
            return payload

    payloads = [b"first", b"", b"last"] if frames else [b"first"]
    body = b"".join(struct.pack(">BI", 0, len(payload)) + payload for payload in payloads)
    source: Request | WsgiInput
    if source_kind == "request":
        source = Request.from_parts("POST", "/grpc", body)
    else:
        source = WsgiInput(b"XX" + body)
        assert source.read(2) == b"XX"

    message_type: object = Message
    views = source.decode_grpc_frames(message_type, "proto") if frames else [source.decode_grpc(message_type, "proto")]
    if isinstance(source, WsgiInput):
        assert source.read() == b""
    del source
    for view, payload in zip(views, payloads, strict=True):
        assert isinstance(view, memoryview)
        assert isinstance(view.obj, Request if source_kind == "request" else WsgiInput)
        assert view.readonly
        assert bytes(view) == payload


def test_wsgi_input_decode_with_partial_read_decodes_remaining_and_hits_eof() -> None:
    """Verify partially read WsgiInput.decode_with decodes only unread bytes and advances cursor to EOF."""
    expected = _DecodeItem(id=11, name="partial")
    body = msgspec.msgpack.encode(expected)
    wsgi_in = WsgiInput(b"XX" + body)
    assert wsgi_in.read(2) == b"XX"

    seen: list[tuple[bool, bool, bytes]] = []
    msgpack_decoder = msgspec.msgpack.Decoder(_DecodeItem).decode

    def _capture(buf: Buffer) -> _DecodeItem:
        seen.append((isinstance(buf, memoryview), isinstance(buf, memoryview) and buf.readonly, bytes(buf)))
        return msgpack_decoder(buf)

    assert wsgi_in.decode_with(_capture) == expected
    assert seen == [(True, True, body)]
    assert wsgi_in.read() == b""


@pytest.mark.parametrize("source_kind", ["request", "wsgi"])
def test_decode_with_empty_body_and_exception_propagation(source_kind: str) -> None:
    """Verify empty bodies pass an empty read-only memoryview and propagate decoder errors."""
    seen: list[tuple[bool, bool, int]] = []

    def _record_empty(buf: Buffer) -> int:
        assert isinstance(buf, memoryview)
        seen.append((True, buf.readonly, len(buf)))
        return len(buf)

    def _raise_value_error(_buf: Buffer) -> Any:
        msg = "custom decoder error"
        raise ValueError(msg)

    json_decoder = msgspec.json.Decoder(_DecodeItem).decode

    def _make_target() -> Request | WsgiInput:
        if source_kind == "request":
            return Request.from_parts("POST", "/empty", b"")
        return WsgiInput(b"")

    assert _make_target().decode_with(_record_empty) == 0
    assert seen == [(True, True, 0)]

    with pytest.raises(msgspec.DecodeError):
        _make_target().decode_with(json_decoder)

    with pytest.raises(ValueError, match="custom decoder error"):
        _make_target().decode_with(_raise_value_error)


@pytest.mark.parametrize("source_kind", ["request", "wsgi"])
@pytest.mark.parametrize("bad_decoder", [None, 123, "not-callable"])
def test_decode_with_non_callable_raises_type_error(source_kind: str, bad_decoder: Any) -> None:
    """Verify non-callable decoder arguments raise TypeError without leaking memoryviews."""
    target: Request | WsgiInput = (
        Request.from_parts("POST", "/bad", b"{}") if source_kind == "request" else WsgiInput(b"{}")
    )
    with pytest.raises(TypeError):
        target.decode_with(bad_decoder)


def test_request_decode_msgspec_generic_union_caching_and_dynamic_struct_gc() -> None:
    """Verify GenericAlias and UnionType decode caches repeat cleanly and dynamic defstruct types collect."""
    list_type = list[_DecodeItem]
    union_type = _TaggedItem | _TaggedAlt

    list_payload = msgspec.json.encode([_DecodeItem(id=1, name="one"), _DecodeItem(id=2, name="two")])
    for _ in range(3):
        req = Request.from_parts("POST", "/list", list_payload)
        assert req.decode_msgspec(list_type) == [_DecodeItem(id=1, name="one"), _DecodeItem(id=2, name="two")]

    union_payload_a = msgspec.json.encode(_TaggedItem(id=9, name="nine"))
    union_payload_b = msgspec.json.encode(_TaggedAlt(code="ok", active=True))
    for _ in range(3):
        req_a = Request.from_parts("POST", "/union-a", union_payload_a)
        req_b = Request.from_parts("POST", "/union-b", union_payload_b)
        assert req_a.decode_msgspec(union_type) == _TaggedItem(id=9, name="nine")
        assert req_b.decode_msgspec(union_type) == _TaggedAlt(code="ok", active=True)

    def _exercise_dynamic_struct() -> weakref.ReferenceType[type[msgspec.Struct]]:
        dynamic_cls = msgspec.defstruct(
            "TempDynamicDecodeStruct",
            [("count", int), ("label", str)],
            frozen=True,
            gc=False,
        )
        req = Request.from_parts("POST", "/dyn", b'{"count":5,"label":"ephemeral"}')
        decoded: Any = req.decode_msgspec(dynamic_cls)
        assert decoded.count == 5
        assert decoded.label == "ephemeral"
        return weakref.ref(dynamic_cls)

    ref = _exercise_dynamic_struct()
    gc.collect()
    gc.collect()
    assert ref() is None


@pytest.mark.parametrize("source_kind", ["request", "wsgi", "grpc_lpm", "grpc_unframed"])
def test_decode_pydantic_valid_and_invalid_payloads(source_kind: str) -> None:
    """Verify Pydantic decoding across Request, WsgiInput, and gRPC JSON handles valid and invalid payloads."""
    valid_json = b'{"id":42,"name":"valid"}'
    invalid_json = b'{"id":"not-an-int","name":"bad"}'

    def _frame_lpm(raw: bytes) -> bytes:
        return struct.pack(">BI", 0, len(raw)) + raw

    def _decode(raw: bytes) -> _PydanticItem:
        if source_kind == "request":
            return Request.from_parts("POST", "/pydantic", raw).decode_pydantic_json(_PydanticItem)
        if source_kind == "wsgi":
            return WsgiInput(raw).decode_pydantic_json(_PydanticItem)
        if source_kind == "grpc_lpm":
            return Request.from_parts("POST", "/grpc", _frame_lpm(raw)).decode_grpc(_PydanticItem, "json")
        return Request.from_parts("POST", "/grpc-unframed", raw).decode_grpc(_PydanticItem, "json")

    result = _decode(valid_json)
    assert result == _PydanticItem(id=42, name="valid")

    with pytest.raises(pydantic.ValidationError):
        _decode(invalid_json)


@pytest.mark.parametrize("prefix_len", [0, 2])
def test_wsgi_input_decode_pydantic_json_passes_unread_memoryview(prefix_len: int) -> None:
    """Verify WsgiInput.decode_pydantic_json delivers unread non-empty memoryviews to buffer-accepting validators."""
    payload = b'{"id":99,"name":"unread-slice"}'
    prefix = b"AB"[:prefix_len]
    wsgi_in = WsgiInput(prefix + payload)
    if prefix_len > 0:
        assert wsgi_in.read(prefix_len) == prefix

    validator = _BufferCapturingValidator()
    decoded = wsgi_in.decode_pydantic_json(validator)
    assert decoded == {"id": 99, "name": "unread-slice"}
    assert validator.seen_types == [memoryview]
    assert isinstance(validator.exporter, WsgiInput)
    assert validator.seen_readonly == [True]
    assert validator.seen_bytes == [payload]
    assert wsgi_in.read() == b""


@pytest.mark.parametrize(
    ("schema_type", "columns", "rows", "expected"),
    [
        (
            _DefaultedRow,
            ["a", "b", "c"],
            [(1, "x", 2), (3, "y", 4)],
            [_DefaultedRow(a=1, b="x", c=2), _DefaultedRow(a=3, b="y", c=4)],
        ),
        (
            _DefaultedRow,
            ["c", "a", "b"],
            [(20, 10, "perm")],
            [_DefaultedRow(a=10, b="perm", c=20)],
        ),
        (
            _DefaultedRow,
            ["a"],
            [(7,)],
            [_DefaultedRow(a=7, b="default-b", c=99)],
        ),
        (
            _DefaultedRow,
            ["a", "c"],
            [(8, 12)],
            [_DefaultedRow(a=8, b="default-b", c=12)],
        ),
        (
            _KwOnlyRow,
            ["last", "first"],
            [(30, 5)],
            [_KwOnlyRow(first=5, middle="mid", last=30)],
        ),
        (
            _KwOnlyRow,
            ["middle", "last", "first"],
            [("custom", 40, 6)],
            [_KwOnlyRow(first=6, middle="custom", last=40)],
        ),
        (
            _SafeDataclassRow,
            ["a", "b", "c"],
            [(1, "x", 2), (3, "y", 4)],
            [_SafeDataclassRow(a=1, b="x", c=2), _SafeDataclassRow(a=3, b="y", c=4)],
        ),
        (
            _SafeDataclassRow,
            ["c", "a", "b"],
            [(20, 10, "perm")],
            [_SafeDataclassRow(a=10, b="perm", c=20)],
        ),
        (
            _SafeDataclassRow,
            ["a"],
            [(7,)],
            [_SafeDataclassRow(a=7, b="default-b", c=99)],
        ),
        (
            _SafeDataclassRow,
            ["a", "c"],
            [(8, 12)],
            [_SafeDataclassRow(a=8, b="default-b", c=12)],
        ),
        (
            _KwOnlyDataclassRow,
            ["last", "first"],
            [(30, 5)],
            [_KwOnlyDataclassRow(first=5, middle="mid", last=30)],
        ),
        (
            _CustomInitDataclassRow,
            ["b", "a"],
            [("custom", 10)],
            [_CustomInitDataclassRow(a=10, b="custom")],
        ),
        (
            _PydanticDataclassRow,
            ["name", "id"],
            [("ada", 1)],
            [_PydanticDataclassRow(id=1, name="ada")],
        ),
        (
            _SafeAttrsRow,
            ["a", "b", "c"],
            [(1, "x", 2), (3, "y", 4)],
            [_SafeAttrsRow(a=1, b="x", c=2), _SafeAttrsRow(a=3, b="y", c=4)],
        ),
        (
            _SafeAttrsRow,
            ["c", "a", "b"],
            [(20, 10, "perm")],
            [_SafeAttrsRow(a=10, b="perm", c=20)],
        ),
        (
            _SafeAttrsRow,
            ["a"],
            [(7,)],
            [_SafeAttrsRow(a=7, b="default-b", c=99)],
        ),
        (
            _SafeAttrsRow,
            ["a", "c"],
            [(8, 12)],
            [_SafeAttrsRow(a=8, b="default-b", c=12)],
        ),
        (
            _KwOnlyAttrsRow,
            ["last", "first"],
            [(30, 5)],
            [_KwOnlyAttrsRow(first=5, middle="mid", last=30)],
        ),
        (
            _ValidatedAttrsRow,
            ["b", "a"],
            [("ok", 42)],
            [_ValidatedAttrsRow(a=42, b="ok")],
        ),
        (
            _PrivateAliasAttrsRow,
            ["b", "a"],
            [("alias", 15)],
            [_PrivateAliasAttrsRow(a=15, b="alias")],
        ),
    ],
)
def test_hydrate_rows_vectorcall_column_permutations_and_defaults(
    schema_type: type[Any],
    columns: list[str],
    rows: list[tuple[Any, ...]],
    expected: list[Any],
) -> None:
    """Verify hydrate_rows_vectorcall handles identity, permuted, trailing-default, middle-default, and kw_only rows."""
    assert hydrate_rows_vectorcall(schema_type, rows, columns) == expected


@pytest.mark.parametrize("schema_type", [_PydanticItem, _PydanticDataclassRow])
@pytest.mark.parametrize("container_kind", ["list", "tuple", "generator", "empty_list", "empty_tuple"])
def test_hydrate_rows_vectorcall_batch_pydantic_containers(
    schema_type: type[Any],
    container_kind: str,
) -> None:
    """Verify hydrate_rows_vectorcall validates Pydantic BaseModel and dataclass batches via cached TypeAdapter(list[T])."""
    raw_items = [{"id": 1, "name": "ada"}, {"id": 2, "name": "grace"}]
    if container_kind == "empty_list":
        assert hydrate_rows_vectorcall(schema_type, []) == []
        return
    if container_kind == "empty_tuple":
        assert hydrate_rows_vectorcall(schema_type, ()) == []
        return
    rows: Any
    if container_kind == "list":
        rows = raw_items
    elif container_kind == "tuple":
        rows = tuple(raw_items)
    else:
        rows = (item for item in raw_items)

    expected = [schema_type(id=1, name="ada"), schema_type(id=2, name="grace")]
    assert hydrate_rows_vectorcall(schema_type, rows) == expected

    with pytest.raises(pydantic.ValidationError):
        hydrate_rows_vectorcall(schema_type, [{"id": "bad", "name": "oops"}])


def test_hydrate_rows_vectorcall_40_field_mapping_and_error_propagation() -> None:
    """Verify hydrate_rows_vectorcall handles 40-field mappings and propagates non-KeyError mapping errors."""
    field_specs = [(f"f{i}", int) for i in range(40)]
    wide_struct = msgspec.defstruct("WideMappingStruct", field_specs, frozen=True, gc=False)
    wide_data = {f"f{i}": i * 3 for i in reversed(range(40))}
    wide_mapping = _ExplodingMapping(wide_data)
    hydrated = hydrate_rows_vectorcall(wide_struct, [wide_data, wide_mapping])
    assert len(hydrated) == 2
    for row_obj in hydrated:
        for i in range(40):
            assert getattr(row_obj, f"f{i}") == i * 3

    key_error_fallback = _ExplodingMapping({"a": 5, "c": 15}, b="from-attr")
    assert hydrate_rows_vectorcall(_DefaultedRow, [key_error_fallback]) == [_DefaultedRow(a=5, b="from-attr", c=15)]

    exploding_mapping = _ExplodingMapping({"a": 5, "b": "ok", "c": 15}, fail_key="b", b="must-not-fallback")
    with pytest.raises(RuntimeError, match="boom accessing b"):
        hydrate_rows_vectorcall(_DefaultedRow, [exploding_mapping])

    wide_exploding = _ExplodingMapping(wide_data, fail_key="f39")
    with pytest.raises(RuntimeError, match="boom accessing f39"):
        hydrate_rows_vectorcall(wide_struct, [wide_exploding])


@pytest.mark.parametrize(
    ("cls", "payload", "media"),
    [
        (RawJsonResponse, b'{ "ok": true }', "application/json"),
        (RawMsgPackResponse, b"\x81\xa2ok\xc3", "application/x-msgpack"),
    ],
)
def test_raw_response_view_owns_immutable_payload(cls: type, payload: bytes, media: str) -> None:
    source = bytearray(payload)
    raw = cls(memoryview(source).toreadonly())
    source.clear()
    assert len(raw) == len(payload)
    assert bytes(raw) == raw.body == payload
    assert raw.media_type == media
    assert memoryview(raw).readonly
    with pytest.raises(TypeError):
        memoryview(raw)[0] = 0
    result = serialize_fastpath_special_result(raw, default_status=201)
    assert result is not None
    status, headers, view = result
    assert status == 201
    assert headers == [(b"content-type", media.encode())]
    assert isinstance(view, memoryview) and view.obj is raw
    del raw
    assert view.readonly and bytes(view) == payload


def test_raw_response_text_and_header_overrides() -> None:
    raw = RawJsonResponse('"café"', headers={"Content-Type": "application/problem+json"})
    status, headers, view = raw.to_fastpath_tuple(headers={"content-type": "text/plain", "x-default": "on"})
    assert status == 200
    assert [(key.lower(), value) for key, value in headers] == [
        (b"content-type", b"application/problem+json"),
        (b"x-default", b"on"),
    ]
    assert view == '"café"'.encode()
    with pytest.raises(TypeError):
        RawMsgPackResponse(cast("Any", "text"))


def test_lazy_load_error_hierarchy_and_exports() -> None:
    """Verify LazyLoadError inherits RuntimeError and VertebraError across _typing, typing, and _vertebra."""
    assert LazyLoadError is InternalLazyLoadError
    assert NativeLazyLoadError is LazyLoadError
    assert issubclass(LazyLoadError, RuntimeError)
    assert issubclass(LazyLoadError, VertebraError)
    err = LazyLoadError("relation unloaded")
    assert isinstance(err, RuntimeError)
    assert isinstance(err, VertebraError)


@pytest.mark.parametrize("schema_type", [_DefaultedRow, _SafeDataclassRow, _SafeAttrsRow])
@pytest.mark.parametrize(
    ("columns", "row_dict", "expected"),
    [
        (["a", "b", "c"], {"a": 1, "b": "x", "c": 2, "extra": 99}, (1, "x", 2)),
        (["c", "a", "b"], {"b": "perm", "c": 20, "a": 10, "extra": "ignored"}, (10, "perm", 20)),
        (["a", "b", "c"], {"a": 7, "extra": 99}, (7, "default-b", 99)),
        (["a", "c"], {"a": 8, "c": 12, "extra": 123}, (8, "default-b", 12)),
    ],
)
def test_hydrate_vectorcall_projected_dict_extra_keys_and_defaults(
    schema_type: type[Any],
    columns: list[str],
    row_dict: dict[str, Any],
    expected: tuple[int, str, int],
) -> None:
    """Verify explicit columns project dicts directly without copying extra keys while honoring defaults."""
    expected_obj = schema_type(*expected)
    assert hydrate_one_vectorcall(schema_type, row_dict, columns) == expected_obj
    assert hydrate_rows_vectorcall(schema_type, [row_dict], columns) == [expected_obj]


@pytest.mark.parametrize("schema_type", [_DefaultedRow, _SafeDataclassRow, _SafeAttrsRow])
def test_hydrate_vectorcall_dict_without_columns_preserves_unknown_key_error(
    schema_type: type[Any],
) -> None:
    """Verify dicts with extra keys still raise TypeError when columns is None."""
    with pytest.raises(TypeError):
        hydrate_one_vectorcall(schema_type, {"a": 1, "b": "x", "c": 2, "extra": 99})
    with pytest.raises(TypeError):
        hydrate_rows_vectorcall(schema_type, [{"a": 1, "b": "x", "c": 2, "extra": 99}])


@pytest.mark.parametrize("use_mapping", [False, True])
@pytest.mark.parametrize(
    ("sql", "columns"),
    [
        ("SELECT 1 AS a, 'exact' AS b, 2 AS c", None),
        ("SELECT 20 AS c, 'rev' AS b, 10 AS a", ["a", "b", "c"]),
        ("SELECT 'drop' AS extra_head, 30 AS c, 'extra' AS b, 5 AS a, 999 AS extra_tail", ["a", "b", "c"]),
    ],
)
def test_hydrate_vectorcall_sqlalchemy_sqlite_baserow_and_rowmapping(
    use_mapping: bool,
    sql: str,
    columns: list[str] | None,
) -> None:
    """Verify SQLAlchemy Row and RowMapping unpack _data tuples across exact, reversed, and extra SQL columns."""
    engine = sa.create_engine("sqlite://")
    try:
        with engine.connect() as conn:
            result = conn.execute(sa.text(sql))
            sa_rows: list[Any] = list(result.mappings() if use_mapping else result)
            assert len(sa_rows) == 1
            row_obj = sa_rows[0]
            expected = _DefaultedRow(
                a=row_obj["a"] if use_mapping else row_obj.a,
                b=row_obj["b"] if use_mapping else row_obj.b,
                c=row_obj["c"] if use_mapping else row_obj.c,
            )
            assert hydrate_one_vectorcall(_DefaultedRow, row_obj, columns) == expected
            assert hydrate_rows_vectorcall(_DefaultedRow, sa_rows, columns) == [expected]
    finally:
        engine.dispose()


def test_hydrate_vectorcall_does_not_import_sqlalchemy_when_absent() -> None:
    """Verify BaseRow detection checks sys.modules without importing sqlalchemy."""
    script = (
        "import sys, msgspec; "
        "from vertebra._vertebra import hydrate_one_vectorcall, hydrate_rows_vectorcall; "
        "Row = msgspec.defstruct('Row', [('a', int), ('b', str)]); "
        "assert hydrate_one_vectorcall(Row, {'a': 1, 'b': 'x', 'c': 3}, ['a', 'b']) == Row(1, 'x'); "
        "assert hydrate_rows_vectorcall(Row, [{'a': 2, 'b': 'y', 'c': 4}], ['a', 'b']) == [Row(2, 'y')]; "
        "assert 'sqlalchemy' not in sys.modules"
    )
    completed = subprocess.run([sys.executable, "-c", script], check=True, capture_output=True, text=True)
    assert completed.returncode == 0


class _OrmBase(DeclarativeBase):
    pass


class _SaChild(_OrmBase):
    __tablename__ = "t06_child"
    id: Mapped[int] = mapped_column(primary_key=True)
    label: Mapped[str] = mapped_column()
    parent_id: Mapped[int] = mapped_column(sa.ForeignKey("t06_parent.id"))
    parent: Mapped["_SaParent"] = relationship(back_populates="children")


class _SaParent(_OrmBase):
    __tablename__ = "t06_parent"
    id: Mapped[int] = mapped_column(primary_key=True)
    name: Mapped[str] = mapped_column()
    secret: Mapped[str] = mapped_column(sa.String, deferred=True, default="hidden")
    children: Mapped[list[_SaChild]] = relationship(back_populates="parent")


class _ParentScalarOut(msgspec.Struct, frozen=True, gc=False):
    id: int
    name: str


class _ParentWithSecretOut(msgspec.Struct, frozen=True, gc=False):
    id: int
    name: str
    secret: str


class _ParentWithChildrenOut(msgspec.Struct, frozen=True, gc=False):
    id: int
    name: str
    children: list[Any]


@dataclasses.dataclass(frozen=True)
class _ParentScalarDataclass:
    id: int
    name: str


@attrs.define(frozen=True)
class _ParentScalarAttrs:
    id: int
    name: str


class _PydanticSingleOrm(pydantic.BaseModel):
    id: int
    name: str


@contextlib.contextmanager
def _create_seeded_parent_engine() -> Iterator[sa.Engine]:
    engine = sa.create_engine("sqlite://")
    try:
        _OrmBase.metadata.create_all(engine)
        with Session(engine) as session:
            p1 = _SaParent(name="ada", secret="alpha", children=[_SaChild(label="c1"), _SaChild(label="c2")])
            p2 = _SaParent(name="grace", secret="beta", children=[_SaChild(label="c3")])
            session.add_all([p1, p2])
            session.commit()
        yield engine
    finally:
        engine.dispose()


@pytest.mark.parametrize("schema_type", [_ParentScalarOut, _ParentScalarDataclass, _ParentScalarAttrs])
def test_orm_to_struct_vectorcall_scalar_projection_and_iterables(schema_type: type[Any]) -> None:
    """Verify scalar ColumnProperty projection, ScalarResult, generator, deque, and single BaseModel paths."""
    with _create_seeded_parent_engine() as engine, Session(engine) as session:
        scalar_result = session.scalars(sa.select(_SaParent).order_by(_SaParent.id))
        projected_sr = orm_to_struct_vectorcall(schema_type, scalar_result, no_lazy_load=True)
        assert projected_sr == [schema_type(id=1, name="ada"), schema_type(id=2, name="grace")]

        parents = list(session.scalars(sa.select(_SaParent).order_by(_SaParent.id)))
        assert orm_to_struct_vectorcall(schema_type, (p for p in parents), ("name", "id")) == [
            schema_type(id=1, name="ada"),
            schema_type(id=2, name="grace"),
        ]
        assert orm_to_struct_vectorcall(schema_type, deque(parents), ["id", "name"]) == [
            schema_type(id=1, name="ada"),
            schema_type(id=2, name="grace"),
        ]

    single_pydantic = _PydanticSingleOrm(id=77, name="single-pydantic")
    assert orm_to_struct_vectorcall(_ParentScalarOut, cast("object", single_pydantic)) == _ParentScalarOut(
        id=77, name="single-pydantic"
    )


@pytest.mark.parametrize(
    ("scenario", "schema_type"),
    [
        ("deferred_column", _ParentWithSecretOut),
        ("unloaded_relationship", _ParentWithChildrenOut),
        ("expired_after_commit", _ParentScalarOut),
    ],
)
def test_orm_to_struct_vectorcall_sqlalchemy_no_lazy_load_blocks_queries(
    scenario: str,
    schema_type: type[Any],
) -> None:
    """Verify no_lazy_load=True raises LazyLoadError with zero SQL queries, while False loads normally."""
    sql_count = 0

    def _count_sql(*_args: Any) -> None:
        nonlocal sql_count
        sql_count += 1

    with _create_seeded_parent_engine() as engine:
        sa.event.listen(engine, "before_cursor_execute", _count_sql)

        with Session(engine) as session:
            parent = session.scalars(sa.select(_SaParent).order_by(_SaParent.id)).first()
            assert parent is not None
            if scenario == "expired_after_commit":
                session.commit()

            sql_count = 0
            with pytest.raises(NativeLazyLoadError):
                orm_to_struct_vectorcall(schema_type, parent, no_lazy_load=True)
            assert sql_count == 0

            hydrated = orm_to_struct_vectorcall(schema_type, parent, no_lazy_load=False)
            assert sql_count >= 1
            assert hydrated.id == 1
            assert hydrated.name == "ada"


def test_orm_to_struct_vectorcall_sqlalchemy_selectinload_succeeds_with_no_lazy_load() -> None:
    """Verify eagerly loaded SQLAlchemy relationships succeed under no_lazy_load=True with zero extra SQL."""
    sql_count = 0

    def _count_sql(*_args: Any) -> None:
        nonlocal sql_count
        sql_count += 1

    with _create_seeded_parent_engine() as engine:
        sa.event.listen(engine, "before_cursor_execute", _count_sql)

        with Session(engine) as session:
            parent = session.scalars(
                sa.select(_SaParent).options(selectinload(_SaParent.children)).order_by(_SaParent.id)
            ).first()
            assert parent is not None
            sql_count = 0
            hydrated = orm_to_struct_vectorcall(_ParentWithChildrenOut, parent, no_lazy_load=True)
            assert sql_count == 0
            assert hydrated.id == 1
            assert hydrated.name == "ada"
            assert len(hydrated.children) == 2


def test_orm_to_struct_vectorcall_synthetic_django_descriptors_no_lazy_load() -> None:
    """Verify Django DeferredAttribute and ForwardManyToOneDescriptor enforce no_lazy_load=True."""

    class _DummyField:
        attname = "name"

        def get_attname(self) -> str:
            return "name"

    class _DummyRel:
        name = "parent"
        cache_name = "parent"
        attname = "parent_id"
        related_model = object

        def is_cached(self, instance: Any) -> bool:
            return self.cache_name in instance._state.fields_cache

        def get_cached_value(self, instance: Any) -> Any:
            return instance._state.fields_cache[self.cache_name]

    class _DummyState:
        def __init__(self, fields_cache: dict[str, Any]) -> None:
            self.fields_cache = fields_cache

    class _DjangoTarget(msgspec.Struct, frozen=True, gc=False):
        id: int
        name: str
        parent: Any

    class _FakeDjangoModel:
        name = DeferredAttribute(cast("Any", _DummyField()))
        parent = ForwardManyToOneDescriptor(cast("Any", _DummyRel()))

        def __init__(self, obj_id: int, *, loaded_name: str | None = None, cached_parent: Any = None) -> None:
            self.id = obj_id
            fields_cache: dict[str, Any] = {}
            if loaded_name is not None:
                self.__dict__["name"] = loaded_name
            if cached_parent is not None:
                fields_cache["parent"] = cached_parent
            self._state = _DummyState(fields_cache)

    loaded = _FakeDjangoModel(1, loaded_name="ready", cached_parent="parent-obj")
    assert orm_to_struct_vectorcall(_DjangoTarget, loaded, no_lazy_load=True) == _DjangoTarget(
        id=1, name="ready", parent="parent-obj"
    )

    missing_deferred = _FakeDjangoModel(2, cached_parent="parent-obj")
    with pytest.raises(NativeLazyLoadError):
        orm_to_struct_vectorcall(_DjangoTarget, missing_deferred, no_lazy_load=True)

    missing_relation = _FakeDjangoModel(3, loaded_name="ready")
    with pytest.raises(NativeLazyLoadError):
        orm_to_struct_vectorcall(_DjangoTarget, missing_relation, no_lazy_load=True)


def test_orm_to_struct_vectorcall_dynamic_class_gc_invalidation() -> None:
    """Verify dynamically created ORM and schema classes invalidate cached plans cleanly after gc.collect()."""
    schema_refs: list[weakref.ReferenceType[Any]] = []
    orm_refs: list[weakref.ReferenceType[Any]] = []
    for idx in range(6):
        dyn_schema = msgspec.defstruct(f"DynOrmSchema_{idx}", [("id", int), ("name", str)])
        dyn_orm = type(f"DynOrmModel_{idx}", (), {})
        schema_refs.append(weakref.ref(dyn_schema))
        orm_refs.append(weakref.ref(dyn_orm))
        obj = dyn_orm()
        obj.id = idx
        obj.name = f"row-{idx}"
        hydrated = orm_to_struct_vectorcall(dyn_schema, obj)
        assert hydrated.id == idx
        assert hydrated.name == f"row-{idx}"
        del hydrated, obj, dyn_orm, dyn_schema
    gc.collect()
    assert all(ref() is None for ref in schema_refs)
    assert all(ref() is None for ref in orm_refs)
    fresh_schema = msgspec.defstruct("DynOrmSchema_fresh", [("id", int), ("name", str)])
    fresh_orm = type("DynOrmModel_fresh", (), {})
    fresh_obj = fresh_orm()
    fresh_obj.id = 99
    fresh_obj.name = "row-fresh"
    fresh_hydrated = orm_to_struct_vectorcall(fresh_schema, fresh_obj)
    assert fresh_hydrated.id == 99
    assert fresh_hydrated.name == "row-fresh"
