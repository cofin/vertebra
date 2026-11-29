"""Unit and property tests for agentic core, schema builder, guards, and telemetry."""

import ast
import asyncio
import dataclasses
import inspect
import json
import subprocess
import sys
import time
import urllib.error
from collections.abc import AsyncIterator, Mapping
from importlib.util import find_spec
from types import SimpleNamespace
from typing import Annotated, Any, Literal, TypedDict, cast

import anyio
import httpx
import jwt
import msgspec
import pytest
from cryptography.hazmat.primitives.asymmetric import ec, rsa
from starlette.requests import Request

import vertebra.agent as agent_pkg
import vertebra.agent.core.schema as schema_mod
from vertebra.agent.core.context import (
    AgentContext,
    CallerIdentity,
    bind_agent_context,
    current_agent_context,
    reset_agent_context,
)
from vertebra.agent.core.cursor import (
    decode_cursor,
    encode_cursor,
    paginate_sequence,
)
from vertebra.agent.core.guards import (
    BearerAuthGuard,
    GuardChain,
    PermissionDeniedError,
    RateLimitExceededError,
    RequireAuthenticated,
    RequireRoles,
    RequireScopes,
    TokenBucketGuard,
    UnauthorizedError,
)
from vertebra.agent.core.identity import (
    IAP_ASSERTION_HEADER,
    IAP_ISSUER,
    CallableIdentitySource,
    IapIdentitySource,
    IdentityRequest,
    JwksIdentitySource,
    MtlsIdentitySource,
)
from vertebra.agent.core.jsonrpc import (
    FRAME_KIND_BATCH_REQUEST,
    FRAME_KIND_NOTIFICATION,
    FRAME_KIND_RESPONSE,
    FRAME_KIND_SINGLE_REQUEST,
    INTERNAL_ERROR,
    INVALID_PARAMS,
    INVALID_REQUEST,
    METHOD_NOT_FOUND,
    PARSE_ERROR,
    CallableShape,
    JSONRPCException,
    JSONRPCRequest,
    JSONRPCRouter,
    callable_shape,
)
from vertebra.agent.core.schema import (
    SchemaBuilder,
    SchemaDigestCache,
    Tool,
    ToolAnnotations,
    ToolArgumentError,
    ToolCall,
    ToolSpec,
    execute_tool_calls,
    tool,
)
from vertebra.agent.core.sse import (
    SSE_RESYNC_EVENT,
    CacheSseStreamBroker,
    SseByteStream,
    SseFrame,
    SseReplay,
    SseReplayBuffer,
    SseReplayGapError,
    SseStreamBroker,
    SseSubscription,
    StreamLimitExceededError,
)
from vertebra.agent.mcp.controllers import mcp_resource, mcp_tool, resource
from vertebra.agent.mcp.models import MCPIcon
from vertebra.agent.telemetry import (
    AgentTelemetryRecorder,
)
from vertebra.agent.tools import build_tools
from vertebra.cache import SyncCacheStore
from vertebra.framework.security import JWKSConfig, JWKSVerifier
from vertebra.telemetry.genai import CostTable, GenAiUsage, ModelPricing
from vertebra.telemetry.logger import LogSink
from vertebra.telemetry.otel import GenAiRecorder, SpanExporter
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import decode_json, encode_json_bytes

_vertebra = import_optional("vertebra._vertebra")


@pytest.mark.anyio
async def test_jsonrpc_single_batch_and_notification_silence() -> None:
    """Test JSON-RPC single, batch, notification silence, and sensitive error masking."""
    router = JSONRPCRouter()

    router.register("ping", lambda: "pong")
    router.register("echo", lambda message: message)

    def failing_handler() -> None:
        msg = "secret://db_password_123"
        raise RuntimeError(msg)

    router.register("fail", failing_handler)

    req = JSONRPCRequest(method="ping", id=1)
    res = await router.dispatch(req)
    assert res == {"jsonrpc": "2.0", "id": 1, "result": "pong"}

    notif = JSONRPCRequest(method="ping", id=None)
    res_notif = await router.dispatch(notif)
    assert res_notif is None

    fail_req = JSONRPCRequest(method="fail", id=2)
    res_fail = await router.dispatch(fail_req)
    assert res_fail is not None
    assert res_fail["jsonrpc"] == "2.0"
    assert res_fail["id"] == 2
    assert res_fail["error"]["code"] == INTERNAL_ERROR
    assert res_fail["error"]["message"] == "Internal error"
    assert res_fail["error"]["data"] == {"error": "RuntimeError"}
    assert "secret" not in str(res_fail)

    batch_payload = encode_json_bytes(
        [
            {"jsonrpc": "2.0", "method": "ping", "id": 10},
            {"jsonrpc": "2.0", "method": "ping"},
            {"jsonrpc": "2.0", "method": "echo", "params": {"message": "hello"}, "id": 11},
        ]
    )
    batch_res_bytes = await router.dispatch_payload(batch_payload)
    assert batch_res_bytes is not None
    batch_res = decode_json(batch_res_bytes)
    assert isinstance(batch_res, list)
    assert len(batch_res) == 2
    ids = {r["id"] for r in batch_res}
    assert ids == {10, 11}

    all_notif_payload = encode_json_bytes(
        [
            {"jsonrpc": "2.0", "method": "ping"},
            {"jsonrpc": "2.0", "method": "ping"},
        ]
    )
    all_notif_res = await router.dispatch_payload(all_notif_payload)
    assert all_notif_res is None

    malformed_res_bytes = await router.dispatch_payload(b"invalid json")
    assert malformed_res_bytes is not None
    malformed_res = decode_json(malformed_res_bytes)
    assert malformed_res["error"]["code"] == PARSE_ERROR

    invalid_res_bytes = await router.dispatch_payload(encode_json_bytes([]))
    assert invalid_res_bytes is not None
    invalid_res = decode_json(invalid_res_bytes)
    assert invalid_res["error"]["code"] == INVALID_REQUEST

    unknown_res = await router.dispatch(JSONRPCRequest(method="nonexistent", id=99))
    assert unknown_res is not None
    assert unknown_res["error"]["code"] == METHOD_NOT_FOUND

    assert JSONRPCRequest.__struct_config__.forbid_unknown_fields is True
    with pytest.raises(msgspec.ValidationError):
        msgspec.convert({"jsonrpc": "2.0", "method": "ping", "extra": True}, JSONRPCRequest)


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


class UserRecord(msgspec.Struct, frozen=True, gc=False):
    name: str
    age: int


@dataclasses.dataclass
class Location:
    city: str
    zip_code: str


class MetadataDict(TypedDict):
    tag: str
    active: bool


@pytest.mark.anyio
async def test_schema_builder_and_tool_descriptor_validation() -> None:
    """Test SchemaBuilder, @tool decorator, DI stripping, and execution."""
    builder = SchemaBuilder()

    def sample_func(
        query: str,
        user: UserRecord,
        location: Location,
        meta: MetadataDict,
        count: Annotated[int, msgspec.Meta(ge=1)],
        status: Literal["open", "closed"],
        context: AgentContext,
    ) -> str:
        return f"{query}:{user.name}:{location.city}:{count}:{context.identity.tenant_id}"

    schema = builder.build_callable_schema(sample_func)
    assert schema["type"] == "object"
    assert "query" in schema["properties"]
    assert "user" in schema["properties"]
    assert "location" in schema["properties"]
    assert "meta" in schema["properties"]
    assert "count" in schema["properties"]
    assert "status" in schema["properties"]
    assert "context" not in schema["properties"]
    assert "$defs" in schema
    assert "UserRecord" in schema["$defs"]
    assert "Location" in schema["$defs"]

    decorated = tool(name="sample")(sample_func)
    ctx = AgentContext(identity=CallerIdentity(tenant_id="corp-test"))

    result = await decorated.invoke(
        {
            "query": "find",
            "user": {"name": "Alice", "age": 30},
            "location": {"city": "Zurich", "zip_code": "8001"},
            "meta": {"tag": "prod", "active": True},
            "count": 5,
            "status": "open",
        },
        context=ctx,
    )
    assert result == "find:Alice:Zurich:5:corp-test"

    with pytest.raises(ToolArgumentError):
        await decorated.invoke(
            {
                "query": "find",
                "user": {"name": "Alice", "age": 30},
                "location": {"city": "Zurich", "zip_code": "8001"},
                "meta": {"tag": "prod", "active": True},
                "count": "not-an-int",
                "status": "open",
            },
            context=ctx,
        )

    class CalculatorController:
        @tool(name="add")
        def add(self, a: int, b: int) -> int:
            return a + b

    calc = CalculatorController()
    calc_tool = calc.add
    bound_res = await calc_tool.invoke({"a": 10, "b": 25})
    assert bound_res == 35

    calls = [
        ToolCall(
            id="c1",
            name="sample",
            arguments={
                "query": "find",
                "user": {"name": "Bob", "age": 25},
                "location": {"city": "Bern", "zip_code": "3000"},
                "meta": {"tag": "test", "active": False},
                "count": 2,
                "status": "closed",
            },
        ),
        ToolCall(id="c2", name="unknown", arguments={}),
    ]
    tool_results = await execute_tool_calls({"sample": decorated}, calls, context=ctx)
    assert len(tool_results) == 2
    assert not tool_results[0].is_error
    assert tool_results[0].output == "find:Bob:Bern:2:corp-test"
    assert tool_results[1].is_error


def test_sse_replay_buffer_and_stream_broker_resumption() -> None:
    """Test SSE stream broker, replay buffer, and Last-Event-ID reconnection."""
    broker = SseStreamBroker(replay_capacity=10)
    session_id = "sess-123"

    recv_stream, _ = broker.subscribe(session_id)

    broker.publish(session_id, SseFrame(id="1", event="message", data="frame-1"))
    broker.publish(session_id, SseFrame(id="2", event="message", data="frame-2"))
    broker.publish(session_id, SseFrame(id="3", event="message", data="frame-3"))
    broker.publish(session_id, SseFrame(id="4", event="message", data="frame-4"))
    broker.publish(session_id, SseFrame(id="5", event="message", data="frame-5"))

    f1 = recv_stream.receive_nowait()
    f2 = recv_stream.receive_nowait()
    assert f1.id == "1"
    assert f2.id == "2"

    recv_resumed, _ = broker.subscribe(session_id, last_event_id="2")
    replayed: list[SseFrame] = []
    while True:
        try:
            replayed.append(recv_resumed.receive_nowait())
        except anyio.WouldBlock:
            break

    assert len(replayed) == 3
    assert [f.id for f in replayed] == ["3", "4", "5"]

    sample_frame = SseFrame(id="1", event="message", data="frame-1")
    assert SseFrame.__struct_config__.array_like is False
    assert SseFrame.__struct_config__.cache_hash is True
    assert isinstance(decode_json(encode_json_bytes(sample_frame)), dict)
    assert isinstance(hash(sample_frame), int)


@pytest.mark.parametrize("as_bytes", [False, True], ids=["str", "bytes"])
@pytest.mark.parametrize("separator", ["\u2028", "\u2029", "\x85", "\x0b", "\x0c", "\x1c", "\x1d", "\x1e"])
def test_sse_frame_encode_keeps_unicode_separators_on_one_line(separator: str, as_bytes: bool) -> None:
    """Characters that only ``str.splitlines`` treats as breaks stay inside one ``data:`` line."""
    text = '{"text":"a' + separator + 'b"}'
    wire = SseFrame(id="e1", data=text.encode("utf-8") if as_bytes else text).encode()

    lines = wire.split(b"\n")
    assert lines[0] == b"id: e1"
    assert lines[2:] == [b"", b""]
    assert [line for line in lines if line.startswith(b"data:")] == [b"data: " + text.encode("utf-8")]
    if ord(separator) >= 0x80:
        assert decode_json(lines[1].removeprefix(b"data: ")) == {"text": f"a{separator}b"}


@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        (b"a\nb\rc\r\nd", b"data: a\ndata: b\ndata: c\ndata: d\n\n"),
        (b"a\n", b"data: a\ndata: \n\n"),
        (b"a\r\n\r\nb", b"data: a\ndata: \ndata: b\n\n"),
        ("a\rb", b"data: a\ndata: b\n\n"),
    ],
)
def test_sse_frame_encode_splits_on_lf_cr_and_crlf(payload: bytes | str, expected: bytes) -> None:
    """LF, CR, and CRLF each start a new ``data:`` line, and a trailing break keeps an empty line."""
    assert SseFrame(data=payload).encode() == expected


@pytest.mark.parametrize(
    ("frame", "expected"),
    [
        (SseFrame(), b"data:\n\n"),
        (SseFrame(id="e1"), b"id: e1\ndata:\n\n"),
        (SseFrame(id="e1", data=b"x"), b"id: e1\ndata: x\n\n"),
        (SseFrame(event="", data="x"), b"data: x\n\n"),
        (SseFrame(event="update", data=b"x"), b"event: update\ndata: x\n\n"),
        (SseFrame(retry_ms=0, data=b"x"), b"retry: 0\ndata: x\n\n"),
        (SseFrame(event="update", retry_ms=5), b"event: update\nretry: 5\ndata:\n\n"),
        (
            SseFrame(id="e1", event="update", data=b"x\ny", retry_ms=250),
            b"id: e1\nevent: update\nretry: 250\ndata: x\ndata: y\n\n",
        ),
    ],
)
def test_sse_frame_encode_headers_and_empty_payload(frame: SseFrame, expected: bytes) -> None:
    """Header fields appear in id, event, retry order and an empty payload emits a bare ``data:`` line."""
    assert frame.encode() == expected


@pytest.mark.parametrize("text", ["", "plain", "multi\nline\r\n", "sn\u00f6 \u2028 \U0001f600", '{"n":1}'])
def test_sse_frame_str_and_bytes_payloads_encode_identically(text: str) -> None:
    """A ``str`` payload and its UTF-8 bytes produce the same wire frame."""
    as_str = SseFrame(id="e1", event="update", data=text)
    as_bytes = SseFrame(id="e1", event="update", data=text.encode("utf-8"))
    assert as_str.encode() == as_bytes.encode()


def test_cache_sse_broker_round_trips_byte_payloads() -> None:
    """Frames with byte payloads published by one cache broker replay from another on the same store."""
    store = SyncCacheStore("memory://")
    writer = CacheSseStreamBroker(store)
    reader = CacheSseStreamBroker(store)
    frames = [
        SseFrame(id="e1", data=b'{"n":1}'),
        SseFrame(id="e2", event="update", data="sn\u00f6 \u2028".encode(), retry_ms=250),
        SseFrame(id="e3", data=b"\x00\xff raw"),
        SseFrame(id="e4", data="text"),
    ]
    for frame in frames:
        writer.publish("sess-bytes", frame)

    replayed = reader.replay_after_checked("sess-bytes", "")
    assert replayed is not None
    assert [(f.id, f.event, f.retry_ms) for f in replayed] == [(f.id, f.event, f.retry_ms) for f in frames]
    assert [f.data for f in replayed] == [b'{"n":1}', "sn\u00f6 \u2028".encode(), b"\x00\xff raw", b"text"]

    tail = reader.replay_after_checked("sess-bytes", "e2")
    assert tail is not None
    assert [(f.id, f.data) for f in tail] == [("e3", b"\x00\xff raw"), ("e4", b"text")]
    assert reader.replay_after_checked("sess-bytes", "missing") is None


def _drain_queue(recv_stream: Any) -> list[SseFrame]:
    """Return every frame already queued on a broker receive stream."""
    frames: list[SseFrame] = []
    while True:
        try:
            frames.append(recv_stream.receive_nowait())
        except anyio.WouldBlock:
            return frames


def test_sse_replay_buffer_sequence_cursor_reads() -> None:
    """Sequence cursors address retained frames and report positions older than the window."""
    buffer = SseReplayBuffer(capacity=4)
    assert (buffer.first_seq, buffer.last_seq) == (1, 0)
    assert buffer.read_after(0) == []

    for n in range(1, 7):
        buffer.append(SseFrame(id=str(n), data=b"x"))

    assert (buffer.first_seq, buffer.last_seq) == (3, 6)
    assert [f.id for f in buffer.read_after(4) or []] == ["5", "6"]
    assert [f.id for f in buffer.read_after(5) or []] == ["6"]
    assert [f.id for f in buffer.read_after(2) or []] == ["3", "4", "5", "6"]
    assert buffer.read_after(6) == []
    assert buffer.read_after(9) == []
    assert buffer.read_after(1) is None
    assert buffer.seq_of("1") is None
    assert buffer.seq_of("3") == 3
    assert buffer.seq_of("6") == 6
    assert [f.id for f in buffer.replay_since("4")] == ["5", "6"]
    assert buffer.replay_since_checked("") is None
    assert [f.id for f in buffer.all_frames()] == ["3", "4", "5", "6"]


def test_sse_subscribe_replays_all_retained_frames() -> None:
    """A resumed queue subscription receives every retained frame after its cursor."""
    broker = SseStreamBroker(replay_capacity=1024)
    for n in range(499):
        broker.publish("s", SseFrame(id=str(n), data=b"x"))

    recv_stream, _ = broker.subscribe("s", last_event_id="0")

    assert [f.id for f in _drain_queue(recv_stream)] == [str(n) for n in range(1, 499)]
    broker.publish("s", SseFrame(id="499", data=b"x"))
    assert [f.id for f in _drain_queue(recv_stream)] == ["499"]


def test_sse_replay_marks_gap_for_unknown_or_evicted_cursor() -> None:
    """List replays flag a cursor that is unknown or evicted and return the retained window."""
    broker = SseStreamBroker(replay_capacity=4)
    for n in range(1, 7):
        broker.publish("s", SseFrame(id=str(n), data=b"x"))

    evicted = broker.replay_after("s", "1")
    assert evicted.gap is True
    assert [f.id for f in evicted] == ["3", "4", "5", "6"]

    retained = broker.replay_after("s", "4")
    assert retained.gap is False
    assert [f.id for f in retained] == ["5", "6"]

    with broker.replay_subscription("s", "never-published") as (_, unknown):
        assert unknown.gap is True
        assert [f.id for f in unknown] == ["3", "4", "5", "6"]

    assert broker.replay_after("s", "").gap is True
    assert broker.replay_after("absent", "").gap is False
    assert broker.replay_after("absent", "1").gap is True
    assert broker.replay_after("absent", "1") == []


def test_sse_replay_is_a_list() -> None:
    """``SseReplay`` behaves as a plain list of frames for existing callers."""
    broker = SseStreamBroker(replay_capacity=8)
    frames = [SseFrame(id=str(n), data=b"x") for n in range(3)]
    for frame in frames:
        broker.publish("s", frame)

    replay = broker.replay_after("s", "0")
    assert isinstance(replay, list)
    assert isinstance(replay, SseReplay)
    assert replay == frames[1:]
    assert replay[-1].id == "2"
    with broker.replay_subscription("s") as (_, snapshot):
        assert isinstance(snapshot, list)
        assert snapshot == frames
        assert snapshot.gap is False


async def _take[T](stream: AsyncIterator[T], count: int) -> list[T]:
    """Read ``count`` items from a broker stream, failing instead of hanging."""
    async with asyncio.timeout(5):
        return [await anext(stream) for _ in range(count)]


@pytest.mark.anyio
async def test_sse_follow_delivers_every_frame_to_a_slow_subscriber() -> None:
    """A follower that reads nothing while 1000 frames are published still receives all of them."""
    broker = SseStreamBroker(replay_capacity=1024)
    async with broker.follow("s") as subscription:
        assert isinstance(subscription, SseSubscription)
        assert subscription.session_id == "s"
        assert broker.active_stream_ids() == ("s",)
        published = [broker.publish("s", SseFrame(id=str(n), data=b"x")) for n in range(1000)]
        assert all(published)

        frames = await _take(subscription, 1000)
        assert [f.id for f in frames] == [str(n) for n in range(1000)]

        broker.publish("s", SseFrame(id="1000", data=b"x"))
        assert [f.id for f in await _take(subscription, 1)] == ["1000"]
    assert broker.active_stream_ids() == ()
    assert broker.publish("s", SseFrame(id="1001", data=b"x")) is False


@pytest.mark.anyio
async def test_sse_follow_resumes_after_cursor_without_slot_limit() -> None:
    """Resuming from the first of 499 retained frames yields the other 498 in order."""
    broker = SseStreamBroker(replay_capacity=1024)
    for n in range(499):
        broker.publish("s", SseFrame(id=str(n), data=b"x"))

    async with broker.follow("s", "0") as subscription:
        frames = await _take(subscription, 498)
    assert [f.id for f in frames] == [str(n) for n in range(1, 499)]


@pytest.mark.anyio
@pytest.mark.parametrize("cursor", ["never-published", "1", ""], ids=["unknown", "evicted", "start-after-eviction"])
async def test_sse_follow_raises_gap_for_unknown_and_evicted_cursor(cursor: str) -> None:
    """A cursor the retained window cannot honor raises a typed gap error and closes the subscription."""
    broker = SseStreamBroker(replay_capacity=4)
    for n in range(1, 7):
        broker.publish("s", SseFrame(id=str(n), data=b"x"))

    subscription = broker.follow("s", cursor)
    with pytest.raises(SseReplayGapError) as exc_info:
        await _take(subscription, 1)
    assert exc_info.value.session_id == "s"
    assert exc_info.value.last_event_id == cursor
    with pytest.raises(StopAsyncIteration):
        await anext(subscription)
    assert broker.active_stream_ids() == ()
    await subscription.aclose()


@pytest.mark.anyio
async def test_sse_follow_raises_gap_when_subscriber_falls_behind() -> None:
    """A follower overtaken by eviction gets the gap error instead of a silent skip."""
    broker = SseStreamBroker(replay_capacity=4)
    subscription = broker.follow("s")
    broker.publish("s", SseFrame(id="first", data=b"x"))
    assert [f.id for f in await _take(subscription, 1)] == ["first"]

    for n in range(10):
        broker.publish("s", SseFrame(id=str(n), data=b"x"))

    with pytest.raises(SseReplayGapError) as exc_info:
        await _take(subscription, 1)
    assert (exc_info.value.session_id, exc_info.value.last_event_id) == ("s", "first")
    assert broker.active_stream_ids() == ()


@pytest.mark.anyio
async def test_sse_follow_live_only_when_cursor_is_none() -> None:
    """Without a cursor a follower starts at the log head, and ``""`` starts at the oldest retained frame."""
    broker = SseStreamBroker(replay_capacity=16)
    for n in range(3):
        broker.publish("s", SseFrame(id=str(n), data=b"x"))

    live = broker.follow("s")
    from_start = broker.follow("s", "")
    broker.publish("s", SseFrame(id="3", data=b"x"))

    assert [f.id for f in await _take(live, 1)] == ["3"]
    assert [f.id for f in await _take(from_start, 4)] == ["0", "1", "2", "3"]
    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0.02):
            await anext(live)
    broker.publish("s", SseFrame(id="4", data=b"x"))
    assert [f.id for f in await _take(live, 1)] == ["4"]
    await live.aclose()
    await from_start.aclose()
    await from_start.aclose()
    assert broker.active_stream_ids() == ()


@pytest.mark.anyio
async def test_sse_follow_ends_after_disconnect_and_close_session() -> None:
    """``disconnect`` lets a follower drain its unread frames, and ``close_session`` stops it at once."""
    broker = SseStreamBroker(replay_capacity=16)

    drained = broker.follow("s")
    broker.publish("s", SseFrame(id="1", data=b"x"))
    broker.publish("s", SseFrame(id="2", data=b"x"))
    broker.disconnect("s")
    assert broker.active_stream_ids() == ()
    assert [f.id for f in await _take(drained, 2)] == ["1", "2"]
    with pytest.raises(StopAsyncIteration):
        await anext(drained)

    waiting = broker.follow("s")
    waiter = asyncio.ensure_future(waiting.__anext__())
    await asyncio.sleep(0)
    broker.disconnect("s")
    with pytest.raises(StopAsyncIteration):
        async with asyncio.timeout(5):
            await waiter

    closed = broker.follow("s")
    broker.publish("s", SseFrame(id="3", data=b"x"))
    broker.close_session("s")
    with pytest.raises(StopAsyncIteration):
        await anext(closed)
    assert broker.active_stream_ids() == ()
    assert broker.replay_after("s", "").gap is False
    assert broker.replay_after("s", "") == []


@pytest.mark.anyio
async def test_sse_open_stream_emits_resync_then_continues() -> None:
    """A byte stream whose cursor was evicted sends one resync frame and continues from the oldest frame."""
    broker = SseStreamBroker(replay_capacity=4)
    for n in range(1, 7):
        broker.publish("s", SseFrame(id=str(n), data=b"x"))
    resync = b'event: resync\ndata: {"reason":"replay_window_exceeded"}\n\n'
    assert SSE_RESYNC_EVENT == "resync"

    stream = broker.open_stream("s", last_event_id="1", heartbeat_seconds=1.0)
    chunks = await _take(stream, 5)
    assert chunks[0] == resync
    assert chunks[1:] == [b"id: %d\ndata: x\n\n" % n for n in range(3, 7)]

    for n in range(7, 17):
        broker.publish("s", SseFrame(id=str(n), data=b"x"))
    chunks = await _take(stream, 5)
    assert chunks[0] == resync
    assert chunks[1:] == [b"id: %d\ndata: x\n\n" % n for n in range(13, 17)]

    broker.disconnect("s")
    with pytest.raises(StopAsyncIteration):
        await anext(stream)
    assert broker.owner_stream_count() == 0


@pytest.mark.anyio
async def test_sse_open_stream_exposes_cursor_attributes() -> None:
    """A byte stream reports its session, owner, and opening cursor and releases its owner slot once."""
    broker = SseStreamBroker(replay_capacity=8)
    broker.publish("s", SseFrame(id="e1", data=b"x"))
    broker.publish("s", SseFrame(id="e2", data=b"y"))

    stream = broker.open_stream("s", owner_id="owner-a", last_event_id="e1", heartbeat_seconds=1.0)
    assert isinstance(stream, SseByteStream)
    assert (stream.session_id, stream.owner_id, stream.last_event_id) == ("s", "owner-a", "e1")
    assert broker.owner_stream_count("owner-a") == 1
    assert await _take(stream, 1) == [b"id: e2\ndata: y\n\n"]

    other = broker.open_stream("s", owner_id="owner-a", heartbeat_seconds=1.0)
    assert (other.session_id, other.owner_id, other.last_event_id) == ("s", "owner-a", None)
    assert broker.owner_stream_count("owner-a") == 2

    await stream.aclose()
    await stream.aclose()
    assert broker.owner_stream_count("owner-a") == 1
    with pytest.raises(StopAsyncIteration):
        await anext(stream)
    await other.aclose()
    assert broker.owner_stream_count("owner-a") == 0
    assert broker.active_stream_ids() == ()


@pytest.mark.anyio
async def test_agent_context_identity_and_guard_chain_inheritance() -> None:
    """Test CallerIdentity resolution across headers and hierarchical GuardChain execution."""

    class FakeRequest:
        def __init__(self, headers: dict[str, str], user: Any = None) -> None:
            self.headers = headers
            self.scope = {"user": user, "headers": [(k.encode(), v.encode()) for k, v in headers.items()]}
            self.user = user

    req = FakeRequest(
        headers={
            "x-goog-authenticated-user-email": "accounts.google.com:dev@example.com",
            "x-tenant-id": "acme-corp",
        },
        user={"id": "usr_999"},
    )
    ctx = AgentContext.from_request(req)
    assert ctx.identity.user_id == "usr_999"
    assert ctx.identity.email is None
    assert ctx.identity.tenant_id == "default"
    assert ctx.identity.auth_scheme == "connection"
    assert ctx.identity.owner_key() == "default:usr_999"

    app_guard = RequireAuthenticated()
    controller_guard = RequireScopes("read:agents", "write:agents")
    tool_guard = RequireRoles("admin")

    chain = GuardChain.merge([app_guard], [controller_guard], [tool_guard])

    unauth_ctx = AgentContext(identity=CallerIdentity())
    with pytest.raises(PermissionDeniedError, match="Authentication required"):
        await chain.execute(unauth_ctx)

    partial_ctx = AgentContext(
        identity=CallerIdentity(
            user_id="u1",
            roles=("user",),
            scopes=("read:agents",),
        )
    )
    with pytest.raises(PermissionDeniedError, match="Missing required scopes"):
        await chain.execute(partial_ctx)

    valid_ctx = AgentContext(
        identity=CallerIdentity(
            user_id="u1",
            roles=("admin",),
            scopes=("read:agents", "write:agents"),
        )
    )
    await chain.execute(valid_ctx)


def test_observability_harness_emits_genai_spans_metrics_and_audit_logs() -> None:
    """Test AgentTelemetryRecorder spans, GenAiRecorder metrics, and LogSink audit events."""
    span_exporter = SpanExporter()
    log_sink = LogSink()
    recorder = AgentTelemetryRecorder(span_exporter=span_exporter, log_sink=log_sink)

    with recorder.span_turn("lead-agent", "session-42", "turn-1") as turn_ctx:
        with recorder.span_model("gemini-2.5-flash", agent_name="lead-agent") as model_box:
            model_box["usage"] = GenAiUsage(
                input_tokens=1200,
                output_tokens=400,
                thought_tokens=200,
                cached_input_tokens=300,
            )

        with recorder.span_tool("search_docs", "call-001", agent_name="lead-agent"):
            pass

        with (
            pytest.raises(ValueError, match="tool crashed"),
            recorder.span_tool("failing_tool", "call-002", agent_name="lead-agent"),
        ):
            msg = "tool crashed"
            raise ValueError(msg)

    spans = span_exporter.drain_spans()
    assert len(spans) == 4

    root_trace_id = turn_ctx.trace_id
    assert all(s.trace_id == root_trace_id for s in spans)

    turn_span = next(s for s in spans if s.name == "gen_ai.agent.turn")
    model_span = next(s for s in spans if s.name == "gen_ai.chat")
    tool_span = next(s for s in spans if s.name == "gen_ai.tool.search_docs")
    fail_span = next(s for s in spans if s.name == "gen_ai.tool.failing_tool")

    assert model_span.parent_span_id == turn_span.span_id
    assert tool_span.parent_span_id == turn_span.span_id
    assert fail_span.status_code == 500
    assert fail_span.attributes["error.type"] == "ValueError"

    assert len(recorder.genai_recorder.samples) >= 1
    sample = recorder.genai_recorder.samples[0]
    assert sample.input_tokens == 1200
    assert sample.output_tokens == 400
    assert sample.thought_tokens == 200
    assert sample.cached_input_tokens == 300
    assert sample.usd_cost is not None and sample.usd_cost > 0.0

    duration_hist = recorder.genai_recorder.duration_histogram("chat")
    assert duration_hist.count >= 1

    audit_lines = [line for chunk in log_sink.drain() for line in chunk.splitlines() if line.strip()]
    assert len(audit_lines) == 4
    for raw in audit_lines:
        event = decode_json(raw)
        assert event["trace_id"] == root_trace_id
        assert "event_type" in event
        assert "span_id" in event


def test_model_telemetry_distinguishes_unknown_estimated_and_reported_costs() -> None:
    """Use exact resolved model pricing, preserve reported zero, and omit unknown usage."""
    rates = CostTable()
    rates.register(
        "vertex-resolved",
        ModelPricing(
            input_per_million_usd=2,
            output_per_million_usd=4,
            cached_input_per_million_usd=1,
            cache_write_input_per_million_usd=3,
        ),
        provider="gcp.vertex_ai",
    )
    recorder = AgentTelemetryRecorder(cost_table=rates)
    with recorder.span_model("vertex-alias", system="gcp.vertex_ai") as observation:
        observation["usage"] = GenAiUsage(
            input_tokens=1000,
            output_tokens=100,
            thought_tokens=50,
            cached_input_tokens=500,
            cache_write_input_tokens=100,
        )
        observation["response_model"] = "vertex-resolved"
        observation["attempt"] = 2
    with recorder.span_model("gemini-2.5-flash-other", system="gcp.vertex_ai") as observation:
        observation["usage"] = GenAiUsage(input_tokens=100, output_tokens=25)
    with recorder.span_model("ollama", system="ollama") as observation:
        observation["cost_usd"] = 0.0
    with recorder.span_model("gemini-2.5-flash"):
        pass

    estimated, unpriced, reported, unreported = recorder.genai_recorder.samples
    assert estimated.provider == "gcp.vertex_ai" and estimated.response_model == "vertex-resolved"
    assert estimated.usd_cost == pytest.approx(0.0022) and estimated.cost_source == "estimated"
    assert estimated.attempts == 2
    assert unpriced.input_tokens == 100 and unpriced.usd_cost is None
    assert reported.usd_cost == 0.0 and reported.cost_source == "reported"
    assert unreported.input_tokens is None and unreported.output_tokens is None and unreported.usd_cost is None
    assert recorder.genai_recorder.total_cost() is None


def test_agent_telemetry_accepts_a_two_argument_cost_calculator() -> None:
    """Accept an injected calculator that takes only model and usage."""

    class TwoArgumentPricing:
        def compute_cost(self, model: str, usage: GenAiUsage) -> float:
            assert model == "request-model"
            return usage.total_tokens / 8

    recorder = AgentTelemetryRecorder(genai_recorder=GenAiRecorder(cost_table=TwoArgumentPricing()))
    with recorder.span_model("request-model", system="custom") as observation:
        observation["usage"] = GenAiUsage(input_tokens=3, output_tokens=1)
        observation["response_model"] = "resolved-model"

    (sample,) = recorder.genai_recorder.samples
    assert sample.usd_cost == 0.5
    assert sample.cost_source == "estimated"


@pytest.mark.parametrize(
    ("status", "status_code"),
    [("completed", 200), ("confirmation_required", 200), ("budget_exceeded", 500), ("error", 500), ("cancelled", 499)],
)
def test_turn_telemetry_preserves_terminal_status(status: str, status_code: int) -> None:
    """Record typed terminal outcomes even when the runtime handles their underlying exceptions."""
    recorder = AgentTelemetryRecorder()
    outcome: dict[str, str] = {}
    with recorder.span_turn("agent", "session", "turn", outcome=outcome):
        outcome["status"] = status
    (span,) = recorder.span_exporter.get_spans()
    assert span.attributes["vertebra.agent.turn.status"] == status
    assert span.status_code == status_code


def test_agent_telemetry_export_links_w3c_and_omits_unknown_metrics() -> None:
    """Export coherent SDK spans and bounded metadata for available inference measurements."""
    trace_api = pytest.importorskip("opentelemetry.trace")
    trace_propagation = pytest.importorskip("opentelemetry.trace.propagation.tracecontext")
    sdk_trace = pytest.importorskip("opentelemetry.sdk.trace")
    sdk_export = pytest.importorskip("opentelemetry.sdk.trace.export")
    sdk_memory = pytest.importorskip("opentelemetry.sdk.trace.export.in_memory_span_exporter")
    sdk_metrics = pytest.importorskip("opentelemetry.sdk.metrics")
    sdk_metric_export = pytest.importorskip("opentelemetry.sdk.metrics.export")

    span_sink = sdk_memory.InMemorySpanExporter()
    tracer = sdk_trace.TracerProvider(shutdown_on_exit=False)
    tracer.add_span_processor(sdk_export.SimpleSpanProcessor(span_sink))
    metric_sink = sdk_metric_export.InMemoryMetricReader()
    meter = sdk_metrics.MeterProvider(metric_readers=(metric_sink,), shutdown_on_exit=False)
    recorder = AgentTelemetryRecorder(emit_otel=True, tracer_provider=tracer, meter_provider=meter)
    initial_span = trace_api.get_current_span()
    try:
        with (
            recorder.span_rpc(
                "mcp", "tools/call", headers={"traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}
            ) as rpc,
            recorder.span_turn("agent", "private-session", "private-turn") as turn,
        ):
            with recorder.span_model("requested", system="gcp.gemini", operation="generate_content") as observation:
                active_model = trace_api.get_current_span().get_span_context()
                assert active_model.trace_id == int(rpc.trace_id, 16)
                trace_headers: dict[str, str] = {}
                trace_propagation.TraceContextTextMapPropagator().inject(trace_headers)
                assert trace_headers["traceparent"].split("-")[2] == f"{active_model.span_id:016x}"
                observation["usage"] = GenAiUsage(
                    input_tokens=17,
                    output_tokens=6,
                    thought_tokens=4,
                    cached_input_tokens=2,
                    cache_write_input_tokens=3,
                )
                observation["response_model"] = "resolved"
                observation["time_to_first_chunk_seconds"] = 0.002
                observation["finish_reason"] = "STOP"
                observation["attempt"] = 2
            with (
                pytest.raises(ValueError, match="private prompt payload"),
                recorder.span_model("requested", system="gcp.gemini", operation="generate_content"),
            ):
                raise ValueError("private prompt payload")
        assert trace_api.get_current_span() is initial_span
    finally:
        metrics_data = metric_sink.get_metrics_data()
        spans = span_sink.get_finished_spans()
        tracer.shutdown()
        meter.shutdown()

    assert len(spans) == 4
    model, failed, sdk_turn, sdk_rpc = spans
    assert sdk_rpc.parent.span_id == int("00f067aa0ba902b7", 16)
    assert sdk_rpc.context.trace_id == model.context.trace_id == int(rpc.trace_id, 16)
    assert sdk_rpc.context.span_id == int(rpc.span_id, 16)
    assert sdk_turn.context.span_id == model.parent.span_id == int(turn.span_id, 16)
    assert model.attributes["gen_ai.request.model"] == "requested"
    assert model.attributes["gen_ai.response.model"] == "resolved"
    assert model.attributes["gen_ai.provider.name"] == "gcp.gemini"
    assert model.attributes["gen_ai.usage.output_tokens"] == 10
    assert model.attributes["gen_ai.usage.reasoning.output_tokens"] == 4
    assert model.attributes["gen_ai.response.finish_reasons"] == ("STOP",)
    assert failed.attributes["error.type"] == "ValueError"
    assert "gen_ai.usage.input_tokens" not in failed.attributes
    assert "private prompt payload" not in str(failed.attributes)
    assert not failed.events
    assert metrics_data is not None
    metrics = {
        metric.name: metric.data.data_points
        for resource in metrics_data.resource_metrics
        for scope in resource.scope_metrics
        for metric in scope.metrics
    }
    durations = metrics["gen_ai.client.inference.duration"]
    assert sum(point.count for point in durations) == 2
    complete_duration = next(
        point for point in durations if point.attributes.get("gen_ai.response.model") == "resolved"
    )
    assert complete_duration.sum == pytest.approx((model.end_time - model.start_time) / 1_000_000_000)
    assert any(point.attributes.get("error.type") == "ValueError" for point in durations)
    assert sum(point.count for point in metrics["gen_ai.client.inference.time_to_first_chunk"]) == 1
    assert [point.value for point in metrics["gen_ai.client.inference.usage.input_tokens"]] == [17]
    assert [point.value for point in metrics["gen_ai.client.inference.usage.output_tokens"]] == [10]
    assert [point.value for point in metrics["gen_ai.client.inference.usage.cache_read.input_tokens"]] == [2]
    assert [point.value for point in metrics["gen_ai.client.inference.usage.cache_write.input_tokens"]] == [3]
    assert [point.value for point in metrics["vertebra.gen_ai.client.retries"]] == [1]
    assert all(
        "private-session" not in str(point.attributes) and "private-turn" not in str(point.attributes)
        for data_points in metrics.values()
        for point in data_points
    )


def test_rust_agent_ffi_classifier_schema_cache_and_async_logger() -> None:
    """Test Rust PyO3 classify_jsonrpc_frame and SchemaDigestCache fastpaths."""
    if _vertebra is not None and hasattr(_vertebra, "classify_jsonrpc_frame"):
        kind, method, req_id = _vertebra.classify_jsonrpc_frame(
            b'{"jsonrpc":"2.0","method":"tools/call","id":"t1","params":{"name":"search"}}'
        )
        assert kind == FRAME_KIND_SINGLE_REQUEST
        assert method == "tools/call"
        assert req_id == "t1"

        kind_notif, method_notif, notif_id = _vertebra.classify_jsonrpc_frame(
            b'{"jsonrpc":"2.0","method":"notifications/initialized"}'
        )
        assert kind_notif == FRAME_KIND_NOTIFICATION
        assert method_notif == "notifications/initialized"
        assert notif_id is None

        kind_batch, _, _ = _vertebra.classify_jsonrpc_frame(b'[{"jsonrpc":"2.0","method":"ping"}]')
        assert kind_batch == FRAME_KIND_BATCH_REQUEST

        cache = _vertebra.SchemaDigestCache()
        digest, etag = cache.put("skill:search", b'{"properties":{"q":{"type":"string"}}}')
        assert digest > 0
        assert etag.startswith('"') and etag.endswith('"')
        assert cache.get_etag("skill:search") == etag
        cached_bytes = cache.get_bytes("skill:search")
        assert cached_bytes is not None
        assert bytes(cached_bytes) == b'{"properties":{"q":{"type":"string"}}}'
        assert cache.combined_etag().startswith('"W/')

    py_cache = SchemaDigestCache()
    d1, e1 = py_cache.put("tool:calc", b'{"type":"object"}')
    assert d1 > 0
    assert py_cache.get_etag("tool:calc") == e1
    assert py_cache.combined_etag().startswith('"W/')


_DIGEST_CACHE_TYPES = [
    pytest.param(schema_mod._PySchemaDigestCache, id="python"),
    pytest.param(
        getattr(_vertebra, "SchemaDigestCache", None),
        id="native",
        marks=pytest.mark.skipif(_vertebra is None, reason="native extension is not built"),
    ),
]
_DIGEST_ENTRIES: tuple[tuple[str, bytes], ...] = (
    ("tool:search", b'{"properties":{"q":{"type":"string"}}}'),
    ("tool:calc", b'{"type":"object"}'),
    ("skill:résumé", b"[]"),
)


@pytest.mark.parametrize("cache_type", _DIGEST_CACHE_TYPES)
def test_schema_digest_cache_combined_etag_tracks_entries(cache_type: Any) -> None:
    """The combined ETag depends on the current entries and not on the order they arrived in."""
    assert cache_type().combined_etag() == '"W/0000000000000000"'

    forward = cache_type()
    for key, payload in _DIGEST_ENTRIES:
        forward.put(key, payload)
    backward = cache_type()
    for key, payload in reversed(_DIGEST_ENTRIES):
        backward.put(key, payload)
    baseline = forward.combined_etag()
    assert baseline == backward.combined_etag()
    assert baseline != '"W/0000000000000000"'

    key, payload = _DIGEST_ENTRIES[1]
    forward.put(key, payload)
    assert forward.combined_etag() == baseline
    forward.put(key, b'{"type":"array"}')
    assert forward.combined_etag() != baseline
    assert forward.get_bytes(key) == b'{"type":"array"}'
    forward.put(key, payload)
    assert forward.combined_etag() == baseline


@pytest.mark.skipif(_vertebra is None, reason="native extension is not built")
def test_schema_digest_cache_native_and_python_digests_match() -> None:
    """The native cache and the Python cache return the same entry and combined digests."""
    native = _vertebra.SchemaDigestCache()
    python = schema_mod._PySchemaDigestCache()
    for key, payload in _DIGEST_ENTRIES:
        assert native.put(key, payload) == python.put(key, payload)
        assert native.combined_etag() == python.combined_etag()
    assert native.put("tool:calc", b"{}") == python.put("tool:calc", b"{}")
    assert native.combined_etag() == python.combined_etag()


_LARGE_PARAMS = b'"' + b"x" * (100 * 1024) + b'"'


@pytest.mark.skipif(_vertebra is None, reason="native extension is not built")
@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        pytest.param(b' [{"method":"ping"}', (FRAME_KIND_BATCH_REQUEST, None, None), id="batch-unparsed"),
        pytest.param(b'{"method":"m","id":"a"}', (FRAME_KIND_SINGLE_REQUEST, "m", "a"), id="string-id"),
        pytest.param(b'{"id":7,"method":"m"}', (FRAME_KIND_SINGLE_REQUEST, "m", "7"), id="integer-id"),
        pytest.param(b'{"method":"m","id":-2}', (FRAME_KIND_SINGLE_REQUEST, "m", "-2"), id="negative-id"),
        pytest.param(b'{"method":"m","id":1.5}', (FRAME_KIND_SINGLE_REQUEST, "m", "1.5"), id="float-id"),
        pytest.param(b'{"method":"m","id":1.0}', (FRAME_KIND_SINGLE_REQUEST, "m", "1.0"), id="whole-float-id"),
        pytest.param(b'{"method":"m","id":null}', (FRAME_KIND_SINGLE_REQUEST, "m", "null"), id="null-id"),
        pytest.param(b' {"method":"m"}\n', (FRAME_KIND_NOTIFICATION, "m", None), id="notification"),
        pytest.param(b'{"id":"r","result":null}', (FRAME_KIND_RESPONSE, None, "r"), id="null-result"),
        pytest.param(b'{"error":{"code":-32600},"id":3}', (FRAME_KIND_RESPONSE, None, "3"), id="error-response"),
        pytest.param(b'{"result":{"id":[1]}}', (FRAME_KIND_RESPONSE, None, None), id="response-without-id"),
        pytest.param(b'{"id":4}', (FRAME_KIND_SINGLE_REQUEST, None, "4"), id="id-only"),
        pytest.param(b"{}", (FRAME_KIND_SINGLE_REQUEST, None, None), id="empty-object"),
        pytest.param(
            b'{"params":{"method":"inner","id":[1]},"method":"m","id":9}',
            (FRAME_KIND_SINGLE_REQUEST, "m", "9"),
            id="nested-keys-ignored",
        ),
        pytest.param(
            b'{"jsonrpc":"2.0","id":5,"params":' + _LARGE_PARAMS + b',"method":"tools/call"}',
            (FRAME_KIND_SINGLE_REQUEST, "tools/call", "5"),
            id="large-params",
        ),
    ],
)
def test_classify_jsonrpc_frame_envelope_rows(payload: bytes, expected: tuple[int, str | None, str | None]) -> None:
    """The classifier reports the frame kind, method, and id text from the envelope alone."""
    assert _vertebra.classify_jsonrpc_frame(payload) == expected


@pytest.mark.skipif(_vertebra is None, reason="native extension is not built")
@pytest.mark.parametrize(
    "payload",
    [
        pytest.param(b"", id="empty"),
        pytest.param(b'"text"', id="not-object-or-array"),
        pytest.param(b'{"method":"m"', id="truncated"),
        pytest.param(b'{"method":"m"} trailing', id="trailing-bytes"),
        pytest.param(b'{"method":"m","id":[1]}', id="array-id"),
        pytest.param(b'{"method":"m","id":{"a":1}}', id="object-id"),
        pytest.param(b'{"method":"m","id":true}', id="boolean-id"),
        pytest.param(b'{"method":"m","method":"n"}', id="duplicate-method"),
        pytest.param(b'{"id":1,"id":2}', id="duplicate-id"),
        pytest.param(b'{"result":1,"result":2}', id="duplicate-result"),
        pytest.param(b'{"error":null,"error":null}', id="duplicate-error"),
        pytest.param(b'{"method":"m","params":' + _LARGE_PARAMS + b"} trailing", id="large-trailing-bytes"),
    ],
)
def test_classify_jsonrpc_frame_rejects_invalid_envelopes(payload: bytes) -> None:
    """Malformed frames, composite ids, and repeated envelope keys raise ValueError."""
    with pytest.raises(ValueError, match="JSON-RPC"):
        _vertebra.classify_jsonrpc_frame(payload)


@pytest.mark.anyio
async def test_jsonrpc_router_passes_dict_params_without_unwrapping() -> None:
    """Handlers declaring ``params`` receive the request params dict as-is, nested keys included."""
    router = JSONRPCRouter()
    received: list[object] = []

    async def capture(params: object = None, context: object = None) -> str:
        received.append(params)
        return "ok"

    router.register("capture", capture)
    nested = {"params": {"name": "calc_add"}}
    response = await router.dispatch(JSONRPCRequest(method="capture", id=1, params=nested))
    assert response == {"jsonrpc": "2.0", "id": 1, "result": "ok"}
    assert received == [nested]


@pytest.mark.anyio
async def test_jsonrpc_router_does_not_retry_handler_type_errors() -> None:
    """A TypeError raised inside a sync params handler is reported once, with the params unchanged."""
    router = JSONRPCRouter()
    attempts: list[object] = []

    def broken(params: object = None, context: object = None) -> str:
        attempts.append(params)
        raise TypeError("handler bug")

    router.register("broken", broken)
    response = await router.dispatch(JSONRPCRequest(method="broken", id=2, params={"params": {"x": 1}}))
    assert response is not None
    assert response["error"]["code"] == INTERNAL_ERROR
    assert attempts == [{"params": {"x": 1}}]


async def _shape_context_handler(context: object = None) -> object:
    return context


async def _shape_typed_context_handler(ctx: AgentContext) -> object:
    return ctx


async def _shape_params_handler(params: object = None) -> object:
    return params


async def _shape_keyword_handler(a: int = 0, b: int = 0) -> object:
    return [a, b]


async def _shape_positional_handler(a: int, b: int) -> object:
    return [b, a]


class _UnsignedCallable:
    """Callable whose signature lookup fails, like some extension builtins."""

    @property
    def __signature__(self) -> inspect.Signature:
        raise ValueError("no signature")

    def __call__(self, *args: object) -> object:
        return list(args)


_SHAPE_CONTEXT = AgentContext(identity=CallerIdentity(tenant_id="shape"))


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("handler", "params", "expected"),
    [
        (_shape_context_handler, None, _SHAPE_CONTEXT),
        (_shape_typed_context_handler, None, _SHAPE_CONTEXT),
        (_shape_params_handler, {"a": 1}, {"a": 1}),
        (_shape_keyword_handler, {"a": 1, "b": 2}, [1, 2]),
        (_shape_positional_handler, [1, 2], [2, 1]),
        (len, ["abc"], 3),
        (_UnsignedCallable(), [1], [1]),
    ],
    ids=["context", "typed-context", "params", "keywords", "positional", "builtin", "no-signature"],
)
async def test_jsonrpc_router_dispatches_from_registered_shape(handler: Any, params: Any, expected: object) -> None:
    """The router injects context and passes params from the shape stored at registration."""
    router = JSONRPCRouter()
    router.register("m", handler)
    response = await router.dispatch(JSONRPCRequest(method="m", id=1, params=params), _SHAPE_CONTEXT)
    assert response == {"jsonrpc": "2.0", "id": 1, "result": expected}


@pytest.mark.anyio
async def test_jsonrpc_router_reregistration_uses_new_shape() -> None:
    """Registering a method again replaces both the handler and its stored shape."""
    router = JSONRPCRouter()
    router.register("m", _shape_keyword_handler)
    router.register("m", _shape_params_handler)
    response = await router.dispatch(JSONRPCRequest(method="m", id=1, params={"a": 1}))
    assert response == {"jsonrpc": "2.0", "id": 1, "result": {"a": 1}}


@pytest.mark.parametrize(
    ("fn", "expected"),
    [
        (
            lambda a, b=1, *rest, context=None, **extra: None,
            CallableShape(
                positional=("a", "b"),
                has_varargs=True,
                parameters=frozenset({"a", "b", "rest", "context", "extra"}),
                context_names=("context",),
            ),
        ),
        (
            _shape_typed_context_handler,
            CallableShape(positional=("ctx",), parameters=frozenset({"ctx"}), context_names=("ctx",)),
        ),
        (_UnsignedCallable(), CallableShape()),
    ],
    ids=["varargs", "annotated-context", "no-signature"],
)
def test_callable_shape_reads_signature_once(fn: Any, expected: CallableShape) -> None:
    """``callable_shape`` records positional names, varargs, parameters, and context names."""
    assert callable_shape(fn) == expected


class _TypedToolProvider:
    """Engine-free operations with resolved method types and observable effects."""

    def __init__(self) -> None:
        self.policy_calls: list[dict[str, Any]] = []
        self.calls: list[dict[str, Any]] = []

    def operations(self) -> dict[str, Any]:
        return {"records": self.records}

    def confirmation_reason(self, operation_name: str, arguments: Mapping[str, Any]) -> None:
        self.policy_calls.append(dict(arguments))

    async def records(
        self, sql: "str", params: "dict[str, list[int]] | None" = None, limit: "int" = 10
    ) -> dict[str, Any]:
        """Read typed records with a bounded default."""
        result = {"sql": sql, "params": params, "limit": limit}
        self.calls.append(result)
        return result


@pytest.mark.anyio
async def test_provider_tools_resolve_schemas_and_validate_before_policy() -> None:
    """Original bound method schemas drive public validation and canonical defaults."""
    provider = _TypedToolProvider()
    tool = build_tools(provider)["records"]
    schema = tool.input_schema
    assert schema["required"] == ["sql"]
    assert set(schema["properties"]) == {"sql", "params", "limit", "confirmation_token"}
    assert schema["properties"]["sql"] == {"type": "string"}
    assert schema["properties"]["limit"]["type"] == "integer"
    assert schema["properties"]["limit"]["default"] == 10
    assert {"type": "object", "additionalProperties": {"type": "array", "items": {"type": "integer"}}} in schema[
        "properties"
    ]["params"]["anyOf"]
    assert await tool.invoke({"sql": "SELECT 1", "params": {"ids": (1, 2)}}) == {
        "sql": "SELECT 1",
        "params": {"ids": [1, 2]},
        "limit": 10,
    }
    assert provider.policy_calls == provider.calls


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("arguments", "pointer"),
    [
        ({}, "/sql"),
        ({"sql": 3}, "/sql"),
        ({"sql": "SELECT 1", "params": {"ids": ["bad"]}}, "/params"),
    ],
    ids=["missing-sql", "non-str-sql", "invalid-param-ids"],
)
async def test_provider_tools_reject_invalid_arguments_before_policy(
    arguments: dict[str, Any],
    pointer: str,
) -> None:
    """Invalid provider arguments fail validation with JSON pointer details before policy or invocation."""
    provider = _TypedToolProvider()
    tool = build_tools(provider)["records"]
    with pytest.raises(ToolArgumentError) as exc:
        await tool.invoke(arguments)
    assert exc.value.pointer == pointer
    assert provider.policy_calls == []
    assert provider.calls == []


@pytest.mark.parametrize("reserved", ["context", "confirmation_token"])
def test_provider_tools_reject_reserved_parameters(reserved: str) -> None:
    """Provider control names cannot collide with bridge-owned arguments."""

    class Provider(_TypedToolProvider):
        def operations(self) -> dict[str, Any]:
            return {"collision": context_operation if reserved == "context" else token_operation}

    async def context_operation(context: str) -> str:
        return context

    async def token_operation(confirmation_token: str) -> str:
        return confirmation_token

    with pytest.raises(ValueError, match=reserved):
        build_tools(Provider())


@pytest.mark.parametrize("parameter_kind", ["positional-only", "var-positional", "var-keyword"])
def test_provider_registration_rejects_unsupported_parameter_kinds(parameter_kind: str) -> None:
    """Provider schemas require named fields that Tool.invoke can validate and inject safely."""

    async def positional_only(sql: str, /) -> str:
        return sql

    async def var_positional(*values: str) -> str:
        return ",".join(values)

    async def var_keyword(sql: str, **options: Any) -> str:
        return sql

    class Provider(_TypedToolProvider):
        def operations(self) -> dict[str, Any]:
            return {
                "unsupported": {
                    "positional-only": positional_only,
                    "var-positional": var_positional,
                    "var-keyword": var_keyword,
                }[parameter_kind]
            }

    with pytest.raises(ValueError, match="named parameters"):
        build_tools(Provider())


@pytest.mark.anyio
async def test_provider_tools_preserve_keyword_only_defaults() -> None:
    """Named keyword-only operation fields keep their defaults and validation."""

    class Provider:
        def __init__(self) -> None:
            self.policy_calls: list[dict[str, Any]] = []

        def operations(self) -> dict[str, Any]:
            return {"records": self.records}

        def confirmation_reason(self, operation_name: str, arguments: Mapping[str, Any]) -> None:
            self.policy_calls.append(dict(arguments))

        async def records(self, sql: str, *, limit: int = 10) -> dict[str, Any]:
            return {"sql": sql, "limit": limit}

    provider = Provider()
    tool = build_tools(provider)["records"]
    assert await tool.invoke({"sql": "SELECT 1"}) == {"sql": "SELECT 1", "limit": 10}
    assert provider.policy_calls == [{"sql": "SELECT 1", "limit": 10}]
    with pytest.raises(ToolArgumentError) as exc:
        await tool.invoke({"sql": "SELECT 1", "limit": "invalid"})
    assert exc.value.pointer == "/limit"
    assert len(provider.policy_calls) == 1


@pytest.mark.anyio
async def test_toolspec_and_msgspec_schema_components_without_eval() -> None:
    """Verify ToolSpec, ToolAnnotations, msgspec.defstruct/schema_components derivation, and zero eval() calls."""
    assert agent_pkg.ToolSpec is ToolSpec
    assert agent_pkg.ToolAnnotations is ToolAnnotations

    source_tree = ast.parse(inspect.getsource(schema_mod))
    eval_calls = [
        node
        for node in ast.walk(source_tree)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "eval"
    ]
    assert eval_calls == []

    def search_catalog(
        query: Annotated[str, msgspec.Meta(min_length=2, max_length=64, description="Search query")],
        limit: Annotated[int, msgspec.Meta(ge=1, le=50)] = 10,
        ctx: AgentContext | None = None,
    ) -> UserRecord:
        """Search user catalog by query."""
        _ = ctx
        return UserRecord(name=query, age=limit)

    search_catalog.__annotations__ = {
        "query": 'Annotated[str, msgspec.Meta(min_length=2, max_length=64, description="Search query")]',
        "limit": "Annotated[int, msgspec.Meta(ge=1, le=50)]",
        "ctx": "AgentContext | None",
        "return": "UserRecord",
    }

    default_tool = Tool(search_catalog, title="Catalog Search")
    spec = default_tool.spec
    assert isinstance(spec, ToolSpec)
    assert spec.name == "search_catalog"
    assert spec.title == "Catalog Search"
    assert spec.description == "Search user catalog by query."
    assert spec.exposure == frozenset({"mcp", "a2a"})
    assert "webmcp" not in spec.exposure
    assert spec.requires_confirmation is False
    assert isinstance(spec.annotations, ToolAnnotations)
    assert spec.annotations.consequential is False
    assert "ctx" not in spec.input_schema["properties"]
    assert spec.input_schema["properties"]["query"]["minLength"] == 2
    assert spec.input_schema["properties"]["query"]["maxLength"] == 64
    assert spec.input_schema["properties"]["query"]["description"] == "Search query"
    assert spec.input_schema["properties"]["limit"]["minimum"] == 1
    assert spec.input_schema["properties"]["limit"]["maximum"] == 50
    assert spec.input_schema["properties"]["limit"]["default"] == 10
    assert spec.output_schema is not None
    assert spec.output_schema["type"] == "object"
    assert "name" in spec.output_schema["properties"]
    assert "age" in spec.output_schema["properties"]

    web_tool = Tool(
        search_catalog,
        name="web_search_catalog",
        webmcp=True,
        requires_confirmation=True,
        annotations={"read_only": True, "open_world": True},
    )
    assert web_tool.spec.exposure == frozenset({"mcp", "a2a", "webmcp"})
    assert web_tool.spec.annotations.read_only is True
    assert web_tool.spec.annotations.open_world is True
    assert web_tool.spec.annotations.consequential is True

    invoked = await default_tool.invoke({"query": "Ada", "limit": 36})
    assert invoked == UserRecord(name="Ada", age=36)

    with pytest.raises(ToolArgumentError) as err_short:
        await default_tool.invoke({"query": "A", "limit": 10})
    assert err_short.value.pointer == "/query"

    with pytest.raises(ToolArgumentError) as err_range:
        await default_tool.invoke({"query": "Ada", "limit": 99})
    assert err_range.value.pointer == "/limit"


@pytest.mark.parametrize(
    "header,value",
    [
        ("x-goog-authenticated-user-email", "accounts.google.com:ana@example.com"),
        ("x-vertebra-mtls-subject", "CN=svc"),
        ("x-forwarded-client-cert", "By=spiffe://a"),
        ("x-tenant-id", "acme"),
    ],
)
def test_agent_context_ignores_untrusted_identity_headers(header: str, value: str) -> None:
    """Untrusted proxy headers cannot authenticate a caller or select a tenant."""
    assert AgentContext.from_headers({header: value}).identity == CallerIdentity()


@pytest.mark.parametrize(
    "peer,expected", [("10.0.0.5", "CN=svc"), ("203.0.113.9", None), (None, None), ("bad", None), ("::1", None)]
)
def test_agent_context_identity_sources(peer: str | None, expected: str | None) -> None:
    """Only a peer inside the configured proxy network may assert a certificate."""
    source = MtlsIdentitySource(trusted_proxies=("10.0.0.0/8",), header="X-Forwarded-Client-Cert")
    ctx = AgentContext.from_headers(
        {"X-Forwarded-Client-Cert": "CN=svc", "x-goog-authenticated-user-email": "ana@example.com"},
        identity_source=source,
        peer=peer,
    )
    assert ctx.identity.client_cert_subject == expected
    assert ctx.identity.email is None
    assert ctx.identity.auth_scheme == ("mtls" if expected else "anonymous")


def test_agent_context_constructors_and_fork() -> None:
    """Trusted users, scopes, custom sources, and forks preserve their stated boundaries."""
    source = CallableIdentitySource(
        resolver=lambda request: CallerIdentity(user_id=request.headers["x-user"], tenant_id="acme")
    )
    assert AgentContext.from_headers({"X-User": "u1"}, identity_source=source).identity.owner_key() == "acme:u1"
    assert (
        AgentContext.from_headers({}, identity_source=CallableIdentitySource(resolver=lambda request: None)).identity
        == CallerIdentity()
    )
    ctx = AgentContext.from_scope(
        {
            "headers": [(b"x-tenant-id", b"bad")],
            "user": SimpleNamespace(id=7, email="b@x.io", roles=["admin", "admin"]),
            "auth": {"scopes": ["read", "read"], "roles": ["viewer"]},
        }
    )
    assert ctx.identity == CallerIdentity(
        user_id="7", email="b@x.io", roles=("admin", "viewer"), scopes=("read",), auth_scheme="connection"
    )
    mtls = MtlsIdentitySource(trusted_proxies=("10.0.0.0/8",))
    assert (
        AgentContext.from_scope(
            {"headers": [(b"x-vertebra-mtls-subject", b"CN=svc")], "client": ("10.0.0.5", 5)}, identity_source=mtls
        ).identity.client_cert_subject
        == "CN=svc"
    )
    assert (
        AgentContext.from_wsgi_environ({"REMOTE_USER": "carol", "HTTP_X_TENANT_ID": "t9"}).identity.owner_key()
        == "default:carol"
    )
    assert (
        AgentContext.from_wsgi_environ(
            {"REMOTE_ADDR": "198.51.100.7", "HTTP_X_VERTEBRA_MTLS_SUBJECT": "CN=svc"}, identity_source=mtls
        ).identity
        == CallerIdentity()
    )
    assert AgentContext.from_headers({"Authorization": "Bearer abc"}).identity == CallerIdentity(auth_scheme="jwt")
    ctx.metadata["a"] = 1
    child = ctx.fork()
    assert child.identity is ctx.identity
    assert child.cancellation_token is not ctx.cancellation_token
    assert child.metadata == {"a": 1}
    assert child.metadata is not ctx.metadata
    token = bind_agent_context(ctx)
    try:
        assert current_agent_context() is ctx
    finally:
        reset_agent_context(token)
    assert current_agent_context() is None


def test_agent_context_starlette_without_authentication() -> None:
    """Request construction never evaluates middleware-dependent user properties."""
    request = Request({"type": "http", "method": "POST", "path": "/mcp", "headers": []})
    assert AgentContext.from_request(request).identity == CallerIdentity()


@pytest.mark.parametrize(
    "cidrs,message", [((), "at least one trusted proxy CIDR"), (("not-a-cidr",), "Invalid trusted proxy CIDR")]
)
def test_identity_source_config_errors(cidrs: tuple[str, ...], message: str) -> None:
    """Invalid proxy policies fail during construction."""
    with pytest.raises(ValueError, match=message):
        MtlsIdentitySource(trusted_proxies=cidrs)


def test_identity_source_rejects_noncallable() -> None:
    """A non-callable identity resolver cannot produce a working policy."""
    with pytest.raises(TypeError, match="must be callable"):
        CallableIdentitySource(resolver=cast("Any", "x"))


@pytest.mark.anyio
async def test_tool_authorize_call_split_and_single_guard_execution() -> None:
    """Tool.call bypasses guards, Tool.authorize runs guards once, and Tool.invoke composes both."""
    bucket = TokenBucketGuard(rate_per_second=0.0, capacity=1.0)
    invocations: list[int] = []

    @tool(name="double_val", guards=(bucket,))
    async def double_val(value: int) -> int:
        invocations.append(value)
        return value * 2

    ctx = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="acme"))

    direct_out = await double_val.call({"value": 4}, context=ctx)
    assert direct_out == 8
    assert invocations == [4]

    invoked_out = await double_val.invoke({"value": 7}, context=ctx)
    assert invoked_out == 14
    assert invocations == [4, 7]

    with pytest.raises(RateLimitExceededError, match="Rate limit exceeded"):
        await double_val.invoke({"value": 9}, context=ctx)
    assert invocations == [4, 7]


def _sync_connection_guard(connection: Any, route_handler: Any) -> None:
    connection["checked_by"] = ("sync", route_handler)


async def _async_connection_guard(connection: Any, route_handler: Any) -> None:
    connection["checked_by"] = ("async", route_handler)


class _MethodConnectionGuard:
    async def check(self, connection: Any, route_handler: Any) -> None:
        connection["checked_by"] = ("method", route_handler)


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("guard_obj", "expected_tag"),
    [
        (_sync_connection_guard, "sync"),
        (_async_connection_guard, "async"),
        (_MethodConnectionGuard(), "method"),
    ],
    ids=["sync-fn", "async-fn", "check-method"],
)
async def test_two_arg_connection_guards_fail_closed_without_connection(
    guard_obj: Any,
    expected_tag: str,
) -> None:
    """Two-argument Litestar connection guards raise PermissionDeniedError when connection is None."""
    ctx = AgentContext(identity=CallerIdentity(user_id="alice", roles=("admin",)))

    @tool(name="conn_guarded", guards=(guard_obj,))
    def conn_guarded() -> str:
        return "allowed"

    with pytest.raises(PermissionDeniedError, match="Guard requires an HTTP connection"):
        await GuardChain((guard_obj,)).execute(ctx)

    with pytest.raises(PermissionDeniedError, match="Guard requires an HTTP connection"):
        await conn_guarded.authorize(ctx)

    with pytest.raises(PermissionDeniedError, match="Guard requires an HTTP connection"):
        await conn_guarded.invoke({}, context=ctx)

    fake_conn: dict[str, Any] = {}
    await conn_guarded.authorize(ctx, connection=fake_conn, route_handler="route_1")
    assert fake_conn["checked_by"] == (expected_tag, "route_1")


@pytest.mark.anyio
async def test_sse_broker_open_stream_replay_keepalive_limits_and_cleanup() -> None:
    """SseStreamBroker.open_stream replays missed frames, emits keepalives, enforces owner limits, and cleans up."""
    broker = SseStreamBroker(replay_capacity=16)
    broker.publish("sess-1", SseFrame(id="e1", event="message", data="first"))
    broker.publish("sess-1", SseFrame(id="e2", event="message", data="second"))

    resumed = broker.open_stream(
        "sess-1",
        owner_id="owner-a",
        last_event_id="e1",
        heartbeat_seconds=0.02,
        max_streams_per_owner=2,
    )
    assert broker.owner_stream_count("owner-a") == 1
    first_chunk = await anext(resumed)
    assert first_chunk == b"id: e2\ndata: second\n\n"

    keepalive_chunk = await anext(resumed)
    assert keepalive_chunk == b": keepalive\n\n"

    second = broker.open_stream(
        "sess-1",
        owner_id="owner-a",
        heartbeat_seconds=1.0,
        max_streams_per_owner=2,
    )
    assert broker.owner_stream_count("owner-a") == 2

    with pytest.raises(StreamLimitExceededError):
        broker.open_stream(
            "sess-1",
            owner_id="owner-a",
            heartbeat_seconds=1.0,
            max_streams_per_owner=2,
        )

    other_owner_stream = broker.open_stream(
        "anon-other",
        owner_id="owner-b",
        heartbeat_seconds=1.0,
        max_streams_per_owner=2,
    )
    assert broker.owner_stream_count("owner-b") == 1
    broker.publish("anon-other", SseFrame(id="e3", event="message", data="anon-msg"))
    assert await anext(other_owner_stream) == b"id: e3\ndata: anon-msg\n\n"
    await cast("Any", other_owner_stream).aclose()
    assert broker.owner_stream_count("owner-b") == 0
    assert "anon-other" not in broker._buffers

    await cast("Any", resumed).aclose()
    assert broker.owner_stream_count("owner-a") == 1

    broker.close_session("sess-1")
    assert "sess-1" not in broker._buffers
    with pytest.raises(StopAsyncIteration):
        await anext(second)
    await cast("Any", second).aclose()
    assert broker.owner_stream_count("owner-a") == 0


def test_ui_metadata_models_and_decorators() -> None:
    """MCPIcon serialization and SEP-1865 UI decorator fields merge cleanly into ToolSpec and resource descriptors."""
    full_icon = MCPIcon(src="https://cdn.example/icon.svg", mimeType="image/svg+xml", sizes=("32x32", "any"))
    assert full_icon.to_mcp_dict() == {
        "src": "https://cdn.example/icon.svg",
        "mimeType": "image/svg+xml",
        "sizes": ["32x32", "any"],
    }
    assert MCPIcon("https://cdn.example/minimal.png").to_mcp_dict() == {"src": "https://cdn.example/minimal.png"}

    @mcp_tool(
        name="dash_action",
        meta={"custom": "v1"},
        ui_resource_uri="ui://app/dashboard.html",
        ui_visibility=("model", "app"),
    )
    def dash_action(item_id: str) -> str:
        return item_id

    dash_tool = Tool(dash_action)
    assert dash_tool.spec.meta == {
        "custom": "v1",
        "ui": {"resourceUri": "ui://app/dashboard.html", "visibility": ["model", "app"]},
    }

    @mcp_tool(name="no_vis", ui_resource_uri="ui://app/no-vis.html", ui_visibility=[])
    def no_vis() -> str:
        return "ok"

    assert Tool(no_vis).spec.meta == {"ui": {"resourceUri": "ui://app/no-vis.html"}}

    @tool(name="direct_meta", meta={"trace": True})
    def direct_meta() -> str:
        return "ok"

    assert direct_meta.spec.meta == {"trace": True}

    @mcp_resource(
        "ui://app/dashboard.html",
        title="Dashboard",
        mime_type="text/html;profile=mcp-app",
        icons=[full_icon],
        meta={"ui": {"prefersBorder": True}},
    )
    def read_dash() -> str:
        return "<div/>"

    @resource(
        "ui://app/item/{item_id}",
        title="Item",
        mime_type="text/html;profile=mcp-app",
        icons=[{"src": "https://cdn.example/item.png", "sizes": ("16x16",)}],
        meta={"x": 2},
    )
    def read_item(item_id: str) -> str:
        return item_id

    dash_meta = cast(Any, read_dash)._mcp_resource
    assert dash_meta["title"] == "Dashboard"
    assert dash_meta["icons"] == (full_icon,)
    assert dash_meta["meta"] == {"ui": {"prefersBorder": True}}

    item_meta = cast(Any, read_item)._mcp_resource
    assert item_meta["title"] == "Item"
    assert item_meta["icons"] == (MCPIcon(src="https://cdn.example/item.png", sizes=("16x16",)),)
    assert item_meta["meta"] == {"x": 2}


@pytest.mark.parametrize("bad_visibility", [["robot"], ["model", "robot"], "app"])
def test_mcp_tool_rejects_invalid_ui_visibility(bad_visibility: Any) -> None:
    """Invalid SEP-1865 ui_visibility tokens raise ValueError at decoration time."""
    with pytest.raises(ValueError, match="ui_visibility"):
        mcp_tool(ui_visibility=bad_visibility)


@pytest.mark.parametrize("bad_audience", ["", "   ", "https://example.com", "/projects/abc/global/backendServices/1"])
def test_iap_identity_source_rejects_malformed_audience(bad_audience: str) -> None:
    """Verify IapIdentitySource validates Google Cloud /projects/<number>/... audience paths eagerly."""
    with pytest.raises(ValueError, match="Invalid IAP audience"):
        IapIdentitySource(bad_audience)


@pytest.mark.parametrize(
    ("scenario", "expected_user", "expected_email"),
    [
        ("valid", "accounts.google.com:12345", "alice@example.com"),
        ("wrong_key", None, None),
        ("wrong_audience", None, None),
        ("expired", None, None),
        ("plain_email_only", None, None),
    ],
)
def test_iap_identity_source_es256_verification(
    scenario: str,
    expected_user: str | None,
    expected_email: str | None,
) -> None:
    """Verify ES256 signed IAP assertion validation and fail-closed behavior on spoofed or expired headers."""
    audience = "/projects/123456789/global/backendServices/987654321"
    valid_key = ec.generate_private_key(ec.SECP256R1())
    wrong_key = ec.generate_private_key(ec.SECP256R1())
    public_jwk = json.loads(jwt.algorithms.ECAlgorithm.to_jwk(valid_key.public_key()))
    public_jwk["kid"] = "iap-test-kid-1"
    source = IapIdentitySource(audience, jwks={"keys": [public_jwk]})

    if scenario == "plain_email_only":
        headers = {"x-goog-authenticated-user-email": "accounts.google.com:attacker@example.com"}
        assert source.resolve(IdentityRequest(headers=headers)) is None
        return

    now = int(time.time())
    signing_key = wrong_key if scenario == "wrong_key" else valid_key
    token_aud = "/projects/999/global/backendServices/1" if scenario == "wrong_audience" else audience
    token_exp = now - 60 if scenario == "expired" else now + 300
    token = jwt.encode(
        {
            "iss": IAP_ISSUER,
            "aud": token_aud,
            "sub": "accounts.google.com:12345",
            "email": "alice@example.com",
            "iat": now - 10,
            "exp": token_exp,
        },
        signing_key,
        algorithm="ES256",
        headers={"kid": "iap-test-kid-1"},
    )
    resolved = source.resolve(IdentityRequest(headers={IAP_ASSERTION_HEADER: token}))
    if expected_user is None:
        assert resolved is None
    else:
        assert resolved is not None
        assert resolved.user_id == expected_user
        assert resolved.email == expected_email
        assert resolved.auth_scheme == "iap"


def test_iap_identity_source_unreachable_jwk_url_fails_closed(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify JWK endpoint transport errors fail closed (None) without leaking exceptions."""
    audience = "/projects/123456789/global/backendServices/987654321"
    key = ec.generate_private_key(ec.SECP256R1())
    now = int(time.time())
    token = jwt.encode(
        {"iss": IAP_ISSUER, "aud": audience, "sub": "user-1", "iat": now, "exp": now + 60},
        key,
        algorithm="ES256",
        headers={"kid": "missing-kid"},
    )
    monkeypatch.setattr(
        "urllib.request.urlopen",
        lambda *_a, **_kw: (_ for _ in ()).throw(urllib.error.URLError("unreachable")),
    )
    source = IapIdentitySource(audience, key_url="https://127.0.0.1:1/unreachable-jwks")
    assert source.resolve(IdentityRequest(headers={IAP_ASSERTION_HEADER: token})) is None


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("token_case", "expect_valid"),
    [
        ("valid", True),
        ("missing", False),
        ("expired", False),
        ("tampered", False),
        ("wrong_audience", False),
    ],
)
async def test_jwks_identity_source_agent_context_and_bearer_guard(
    token_case: str,
    expect_valid: bool,
) -> None:
    """Verify JwksIdentitySource, AgentContext, and BearerAuthGuard propagate claims and reject invalid JWTs."""
    rsa_priv = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    other_priv = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    jwk_doc = json.loads(jwt.algorithms.RSAAlgorithm.to_jwk(rsa_priv.public_key()))
    jwk_doc["kid"] = "agent-rsa-1"
    jwk_doc["alg"] = "RS256"
    jwk_doc["use"] = "sig"

    def _jwks_response(_req: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"keys": [jwk_doc]})

    sync_client = httpx.Client(transport=httpx.MockTransport(_jwks_response))
    async_client = httpx.AsyncClient(transport=httpx.MockTransport(_jwks_response))
    verifier = JWKSVerifier(
        JWKSConfig(
            jwks_url="https://idp.example.com/.well-known/jwks.json",
            issuer="https://idp.example.com",
            audience="agent-api",
        ),
        async_client=async_client,
        sync_client=sync_client,
    )
    source = JwksIdentitySource(verifier)
    bearer_guard = BearerAuthGuard(verifier, required_scopes=("agents:run",))
    auth_guard = RequireAuthenticated(jwks_verifier=verifier, required_scopes=("agents:run",))

    try:
        now = int(time.time())
        headers: dict[str, str] = {}
        if token_case != "missing":
            signing_key = other_priv if token_case == "tampered" else rsa_priv
            exp = now - 60 if token_case == "expired" else now + 300
            aud = "wrong-aud" if token_case == "wrong_audience" else "agent-api"
            token = jwt.encode(
                {
                    "sub": "user-42",
                    "tenant_id": "tenant-alpha",
                    "scope": "agents:run tools:read",
                    "iss": "https://idp.example.com",
                    "aud": aud,
                    "exp": exp,
                },
                signing_key,
                algorithm="RS256",
                headers={"kid": "agent-rsa-1"},
            )
            headers["Authorization"] = f"Bearer {token}"

        ctx_sync = AgentContext.from_headers(headers, identity_source=source)
        fake_conn = SimpleNamespace(
            headers=headers,
            scope={"type": "http", "headers": [(k.lower().encode(), v.encode()) for k, v in headers.items()]},
        )
        ctx_with_headers = AgentContext(metadata={"headers": headers})

        if expect_valid:
            assert ctx_sync.identity.is_authenticated is True
            assert ctx_sync.identity.user_id == "user-42"
            assert ctx_sync.identity.tenant_id == "tenant-alpha"
            assert ctx_sync.identity.scopes == ("agents:run", "tools:read")
            assert ctx_sync.identity.auth_scheme == "jwt"

            await GuardChain((bearer_guard,)).execute(AgentContext(), connection=fake_conn, route_handler="route")
            conn_identity = fake_conn.scope["user"]
            assert isinstance(conn_identity, CallerIdentity)
            assert conn_identity.user_id == "user-42"
            assert conn_identity.tenant_id == "tenant-alpha"
            assert conn_identity.scopes == ("agents:run", "tools:read")

            await auth_guard(ctx_with_headers)
            assert ctx_with_headers.identity.user_id == "user-42"
            assert ctx_with_headers.identity.tenant_id == "tenant-alpha"
            assert ctx_with_headers.identity.scopes == ("agents:run", "tools:read")
        else:
            assert ctx_sync.identity.is_authenticated is False
            assert ctx_sync.identity.user_id is None
            assert ctx_sync.identity.scopes == ()

            with pytest.raises(UnauthorizedError) as exc_info:
                await GuardChain((bearer_guard,)).execute(AgentContext(), connection=fake_conn, route_handler="route")
            assert exc_info.value.status_code == 401

            with pytest.raises(UnauthorizedError) as guard_exc:
                await auth_guard(ctx_with_headers)
            assert guard_exc.value.status_code == 401
            assert ctx_with_headers.identity.is_authenticated is False
    finally:
        await verifier.aclose()
        verifier.close()
        await async_client.aclose()
        sync_client.close()


class NestedTeam(msgspec.Struct, frozen=True, gc=False):
    lead: UserRecord
    members: tuple[UserRecord, ...] = ()


class NestedEnvelope(msgspec.Struct, frozen=True, gc=False):
    team: NestedTeam
    label: str = "primary"


@pytest.mark.parametrize(
    ("module", "names"),
    [
        ("okf", ("OkfBundle", "OkfDocument", "OkfSource", "OkfValidationError")),
        (
            "knowledge_catalog",
            (
                "AsyncKnowledgeCatalogClient",
                "CatalogEntryRecord",
                "CatalogSyncError",
                "CatalogSyncSummary",
                "KnowledgeCatalogConfig",
                "SyncKnowledgeCatalogClient",
            ),
        ),
        ("_yaml", ()),
    ],
)
def test_agent_retired_modules_and_exports_are_absent(module: str, names: tuple[str, ...]) -> None:
    """Verify the retired modules and lazy exports are absent."""
    assert find_spec(f"vertebra.agent.{module}") is None
    assert set(names).isdisjoint(agent_pkg.__all__)
    for name in names:
        with pytest.raises(AttributeError, match=name):
            getattr(agent_pkg, name)


@pytest.mark.parametrize(
    "import_order",
    [
        ("vertebra.agent.planning", "vertebra.agent.workflow"),
        ("vertebra.agent.workflow", "vertebra.agent.planning"),
        ("vertebra.agent", "vertebra.agent.agents", "vertebra.agent.planning", "vertebra.agent.workflow"),
    ],
)
def test_agent_planning_and_workflow_fresh_interpreter_import_order(import_order: tuple[str, ...]) -> None:
    """Verify planning and workflow import cleanly in any order in a fresh interpreter."""
    imports_stmt = "; ".join(f"import {mod}" for mod in import_order)
    code = (
        f"{imports_stmt}; "
        "from vertebra.agent.planning import PlanNode, PlanTree; "
        "from vertebra.agent.workflow import Workflow; "
        "tree = PlanTree(root_id='root'); "
        "tree.add_node(PlanNode(id='step1', title='Step 1')); "
        "wf = tree.to_workflow(); "
        "assert isinstance(wf, Workflow); "
        "assert 'step1' in wf.steps"
    )
    res = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=False)
    assert res.returncode == 0, res.stderr


def test_schema_builder_nested_structs_preserves_defs_via_serializer() -> None:
    """Verify SchemaBuilder delegates to serializers.schema_components and preserves nested #/$defs."""
    source_tree = ast.parse(inspect.getsource(schema_mod))
    direct_calls = [
        ast.unparse(node)
        for node in ast.walk(source_tree)
        if isinstance(node, ast.Attribute)
        and node.attr == "schema_components"
        and ast.unparse(node) != "schema_components"
    ]
    assert direct_calls == []

    def dispatch_team(envelope: NestedEnvelope) -> NestedTeam:
        return envelope.team

    builder = SchemaBuilder()
    input_schema = builder.build_callable_schema(dispatch_team)
    assert input_schema["properties"]["envelope"]["$ref"] == "#/$defs/NestedEnvelope"
    assert "NestedEnvelope" in input_schema["$defs"]
    assert "NestedTeam" in input_schema["$defs"]
    assert "UserRecord" in input_schema["$defs"]
    assert input_schema["$defs"]["NestedTeam"]["properties"]["lead"]["$ref"] == "#/$defs/UserRecord"

    output_schema = builder.build_output_schema(dispatch_team)
    assert output_schema is not None
    assert output_schema["properties"]["lead"]["$ref"] == "#/$defs/UserRecord"
    assert "UserRecord" in output_schema["$defs"]
