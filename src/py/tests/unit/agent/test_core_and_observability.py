"""Unit and property tests for agentic core, schema builder, guards, and telemetry."""

import ast
import asyncio
import contextlib
import dataclasses
import inspect
import json
import logging
import subprocess
import sys
import threading
import time
from collections.abc import AsyncIterator, Callable, Iterator, Mapping, Sequence
from importlib.util import find_spec
from types import SimpleNamespace
from typing import Annotated, Any, Literal, TypedDict, cast

import anyio
import jwt
import msgspec
import pytest
from anyio.streams.memory import MemoryObjectSendStream
from cryptography.hazmat.primitives.asymmetric import ec, rsa
from jwt.algorithms import ECAlgorithm, RSAAlgorithm
from starlette.requests import Request

import vertebra.agent as agent_pkg
import vertebra.agent.core.schema as schema_mod
from tests.unit._wire import StubRequester, SyncStubRequester
from tests.unit.agent._sse import FakeSharedStore, HubCapture, reset_shared_relay
from vertebra._vertebra import HttpResponse
from vertebra.agent.core.context import (
    AgentContext,
    CallerIdentity,
    CancellationToken,
    LoweredHeaders,
    bind_agent_context,
    current_agent_context,
    enter_request_task,
    reset_agent_context,
    sanitize_user_snapshot,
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
    TurnBudget,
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
    extract_principal_identifier,
    is_agent_caller,
    is_agent_principal,
    is_spiffe_uri,
    parse_spiffe_uri,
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
    parse_request,
    truncate_method_name,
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
    validate_tool_descriptions,
)
from vertebra.agent.core.sse import (
    SseByteStream,
    SseEventIdSequence,
    SseFrame,
    SseReplay,
    SseReplayBuffer,
    SseReplayGapError,
    SseStreamBroker,
    SseSubscription,
    StreamLimitExceededError,
)
from vertebra.agent.core.sse_cache import CacheSseStreamBroker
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


def _run_threads(target: Callable[[int], None], count: int) -> None:
    """Start ``count`` threads that call ``target(index)`` together and wait for all of them."""
    barrier = threading.Barrier(count)

    def run(index: int) -> None:
        barrier.wait(5)
        target(index)

    threads = [threading.Thread(target=run, args=(index,)) for index in range(count)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(30)


@pytest.mark.anyio
async def test_sse_follow_receives_frames_published_from_another_thread(monkeypatch: pytest.MonkeyPatch) -> None:
    """Frames published on a plain thread arrive in order, and the follower's wake runs on its own loop."""
    broker = SseStreamBroker(replay_capacity=1024)
    set_threads: list[int] = []
    original_set = asyncio.Event.set

    def recording_set(event: asyncio.Event) -> None:
        set_threads.append(threading.get_ident())
        original_set(event)

    monkeypatch.setattr(asyncio.Event, "set", recording_set)
    loop_thread = threading.get_ident()

    def publish_all() -> None:
        for n in range(500):
            broker.publish("s", SseFrame(id=str(n), data=b"x"))

    async with broker.follow("s") as subscription:
        waiter = asyncio.ensure_future(anext(subscription))
        await asyncio.sleep(0)
        publisher = threading.Thread(target=publish_all)
        publisher.start()
        async with asyncio.timeout(5):
            first = await waiter
        frames = [first, *await _take(subscription, 499)]
        publisher.join(5)

    assert [f.id for f in frames] == [str(n) for n in range(500)]
    assert set_threads
    assert set(set_threads) == {loop_thread}


@pytest.mark.anyio
async def test_sse_follow_receives_frames_published_from_another_loop() -> None:
    """A publisher running on a second event loop thread reaches a follower on the test loop."""
    broker = SseStreamBroker(replay_capacity=1024)
    other = asyncio.new_event_loop()
    runner = threading.Thread(target=other.run_forever)
    runner.start()

    async def publish_all() -> None:
        for n in range(300):
            broker.publish("s", SseFrame(id=str(n), data=b"x"))
            if n % 50 == 0:
                await asyncio.sleep(0)

    try:
        async with broker.follow("s") as subscription:
            waiter = asyncio.ensure_future(anext(subscription))
            await asyncio.sleep(0)
            published = asyncio.run_coroutine_threadsafe(publish_all(), other)
            async with asyncio.timeout(5):
                first = await waiter
            frames = [first, *await _take(subscription, 299)]
            await asyncio.wrap_future(published)
    finally:
        other.call_soon_threadsafe(other.stop)
        runner.join(5)
        other.close()

    assert [f.id for f in frames] == [str(n) for n in range(300)]


@pytest.mark.anyio
async def test_sse_queue_subscriber_delivery_runs_on_owner_loop(monkeypatch: pytest.MonkeyPatch) -> None:
    """Queue frames published from a thread are enqueued on the subscriber's loop, never on the publisher thread."""
    broker = SseStreamBroker(replay_capacity=64)
    send_threads: list[int] = []
    original_send = MemoryObjectSendStream.send_nowait

    def recording_send(stream: MemoryObjectSendStream[SseFrame], item: SseFrame) -> None:
        send_threads.append(threading.get_ident())
        original_send(stream, item)

    monkeypatch.setattr(MemoryObjectSendStream, "send_nowait", recording_send)
    publisher_threads: list[int] = []

    def publish_all() -> None:
        publisher_threads.append(threading.get_ident())
        for n in range(20):
            broker.publish("s", SseFrame(id=str(n), data=b"x"))

    with broker.replay_subscription("s") as (recv_stream, replay):
        assert replay == []
        publisher = threading.Thread(target=publish_all)
        publisher.start()
        async with asyncio.timeout(5):
            frames = [await recv_stream.receive() for _ in range(20)]
        publisher.join(5)

    assert [f.id for f in frames] == [str(n) for n in range(20)]
    assert send_threads
    assert publisher_threads[0] not in send_threads


def test_sse_publish_from_threads_keeps_every_frame() -> None:
    """Eight threads publishing to one session keep every frame and every sequence number."""
    broker = SseStreamBroker(replay_capacity=8192)

    def publish_batch(worker: int) -> None:
        for n in range(500):
            broker.publish("s", SseFrame(id=f"{worker}-{n}", data=b"x"))

    _run_threads(publish_batch, 8)

    _, buffer = broker.subscribe("s")
    assert buffer.last_seq == 4000
    retained = broker.replay_after("s", "")
    assert retained.gap is False
    assert len({f.id for f in retained}) == 4000
    for worker in range(8):
        assert [f.id for f in retained if f.id.startswith(f"{worker}-")] == [f"{worker}-{n}" for n in range(500)]


def test_sse_owner_quota_is_atomic_across_threads() -> None:
    """Concurrent ``open_stream`` calls never let one owner exceed its stream quota."""
    broker = SseStreamBroker()
    outcomes: list[str] = []

    def open_one(_: int) -> None:
        try:
            broker.open_stream("s", owner_id="owner", max_streams_per_owner=4)
        except StreamLimitExceededError:
            outcomes.append("limited")
        else:
            outcomes.append("opened")

    _run_threads(open_one, 32)

    assert (outcomes.count("opened"), outcomes.count("limited")) == (4, 28)
    assert broker.owner_stream_count("owner") == 4


def test_sse_publish_drops_subscriber_whose_loop_closed() -> None:
    """Publishing to followers whose loop has closed removes them and releases their owner slot."""
    broker = SseStreamBroker()
    subscription = broker.follow("s")
    stream = broker.open_stream("s", owner_id="owner", heartbeat_seconds=0.01)
    loop = asyncio.new_event_loop()

    async def bind() -> None:
        assert await anext(stream) == b": keepalive\n\n"
        with contextlib.suppress(TimeoutError):
            async with asyncio.timeout(0.01):
                await anext(subscription)

    loop.run_until_complete(bind())
    loop.close()
    assert broker.active_stream_ids() == ("s",)
    assert broker.owner_stream_count("owner") == 1

    assert broker.publish("s", SseFrame(id="1", data=b"x")) is False

    assert broker.active_stream_ids() == ()
    assert broker.owner_stream_count("owner") == 0


def test_sse_event_ids_from_two_sequences_never_collide() -> None:
    """Two sequences with one prefix, as two workers would hold, produce disjoint ids."""
    first = SseEventIdSequence("mcp-evt")
    second = SseEventIdSequence("mcp-evt")
    ids = [sequence.next() for sequence in (first, second) for _ in range(1000)]

    assert len(set(ids)) == 2000
    assert all(event_id.startswith("mcp-evt-") for event_id in ids)
    assert ids[0].endswith("-1")


def test_sse_event_ids_are_unique_under_threads() -> None:
    """One sequence shared by eight threads hands out 80,000 distinct ids."""
    sequence = SseEventIdSequence("evt")
    batches: list[list[str]] = [[] for _ in range(8)]

    def allocate(worker: int) -> None:
        batch = batches[worker]
        for _ in range(10_000):
            batch.append(sequence.next())

    _run_threads(allocate, 8)

    assert len({event_id for batch in batches for event_id in batch}) == 80_000


@pytest.mark.parametrize("prefix", ["", "a\nb", "a\rb", "a\x00b"], ids=["empty", "lf", "cr", "nul"])
def test_sse_event_id_sequence_rejects_invalid_prefix(prefix: str) -> None:
    """A prefix that is empty or would break the ``id:`` line is rejected at construction."""
    with pytest.raises(ValueError, match="prefix"):
        SseEventIdSequence(prefix)


def test_sse_shared_replay_resolves_ids_from_two_workers() -> None:
    """Ids from two workers' sequences stay distinct in one shared log, so a cursor resolves to one frame."""
    store = SyncCacheStore("memory://")
    workers = [(CacheSseStreamBroker(store), SseEventIdSequence("evt")) for _ in range(2)]
    published: list[str] = []
    for _ in range(3):
        for broker, sequence in workers:
            frame = SseFrame(id=sequence.next(), data=b"x")
            broker.publish("s", frame)
            published.append(frame.id)

    tail = workers[0][0].replay_after_checked("s", published[1])
    assert tail is not None
    assert [f.id for f in tail] == published[2:]


class _CountingStore(SyncCacheStore):
    """Memory store that counts calls and tracks the largest value written."""

    def __init__(self, capacity: int = 65536) -> None:
        super().__init__("memory://", capacity=capacity)
        self.calls = 0
        self.largest_write = 0

    def get(self, key: str) -> bytes | None:
        self.calls += 1
        return super().get(key)

    def has(self, key: str) -> bool:
        self.calls += 1
        return super().has(key)

    def set(self, key: str, value: bytes, *, ttl: float | None = None) -> None:
        self.calls += 1
        self.largest_write = max(self.largest_write, len(value))
        super().set(key, value, ttl=ttl)

    def add(self, key: str, value: bytes, *, ttl: float | None = None) -> bool:
        self.calls += 1
        self.largest_write = max(self.largest_write, len(value))
        return super().add(key, value, ttl=ttl)

    def delete(self, key: str) -> bool:
        self.calls += 1
        return super().delete(key)

    def get_many(self, keys: Sequence[str]) -> dict[str, bytes]:
        self.calls += 1
        return {key: value for key in keys if (value := SyncCacheStore.get(self, key)) is not None}


class _SmallValueStore(SyncCacheStore):
    """Memory store that refuses values over 64 bytes, as an SHM tier refuses oversized records."""

    def add(self, key: str, value: bytes, *, ttl: float | None = None) -> bool:
        if len(value) > 64:
            return False
        return super().add(key, value, ttl=ttl)


def _shared_ids(broker: CacheSseStreamBroker, session_id: str, cursor: str) -> list[str] | None:
    """Return the ids a broker reads from the shared log after ``cursor``, or ``None`` for a gap."""
    frames = broker.replay_after_checked(session_id, cursor)
    return None if frames is None else [f.id for f in frames]


def test_cache_sse_publish_uses_constant_store_calls() -> None:
    """Each publish costs at most five small store calls however long the retained log is."""
    store = _CountingStore()
    broker = CacheSseStreamBroker(store, replay_capacity=1024)
    frame = SseFrame(id="e", data=b'{"jsonrpc":"2.0","method":"notifications/progress"}')
    broker.publish("s", frame)

    per_publish: list[int] = []
    for _ in range(2000):
        before = store.calls
        broker.publish("s", frame)
        per_publish.append(store.calls - before)

    assert max(per_publish) <= 5
    assert store.largest_write <= 2 * len(frame.encode())


def test_cache_sse_two_workers_keep_every_frame() -> None:
    """Two workers appending alternately and from many threads keep every frame in per-producer order."""
    store = SyncCacheStore("memory://", capacity=65536)
    brokers = {name: CacheSseStreamBroker(store, replay_capacity=4096) for name in ("a", "b")}
    for n in range(50):
        for name, broker in brokers.items():
            broker.publish("s", SseFrame(id=f"{name}-{n}", data=b"x"))

    def publish_batch(index: int) -> None:
        name = "ab"[index % 2]
        producer = f"{name}{index // 2}-"
        for n in range(200):
            brokers[name].publish("s", SseFrame(id=f"{producer}{n}", data=b"x"))

    _run_threads(publish_batch, 8)

    ids = _shared_ids(CacheSseStreamBroker(store, replay_capacity=4096), "s", "")
    assert ids is not None
    assert len(ids) == len(set(ids)) == 1700
    for producer, count in [("a-", 50), ("b-", 50), *((f"{name}{t}-", 200) for name in "ab" for t in range(4))]:
        assert [i for i in ids if i.startswith(producer)] == [f"{producer}{n}" for n in range(count)]


@pytest.mark.anyio
async def test_cache_sse_resume_across_workers_is_complete() -> None:
    """A follower and a byte stream on a second worker resume every frame after the cursor."""
    store = SyncCacheStore("memory://", capacity=65536)
    writer = CacheSseStreamBroker(store)
    reader = CacheSseStreamBroker(store)
    for n in range(499):
        writer.publish("s", SseFrame(id=str(n), data=b"x"))

    async with reader.follow("s", "0") as subscription:
        frames = await _take(subscription, 498)
    assert [f.id for f in frames] == [str(n) for n in range(1, 499)]

    stream = reader.open_stream("s", last_event_id="0", heartbeat_seconds=1.0)
    chunks = await _take(stream, 498)
    await stream.aclose()
    assert chunks == [b"id: %d\ndata: x\n\n" % n for n in range(1, 499)]


@pytest.mark.anyio
@pytest.mark.parametrize("cursor", ["never-published", "1", ""], ids=["unknown", "evicted", "start-after-eviction"])
async def test_cache_sse_gap_when_cursor_evicted_or_unknown(cursor: str) -> None:
    """A shared-log cursor that is unknown or evicted reads as a gap through every replay surface."""
    store = SyncCacheStore("memory://")
    writer = CacheSseStreamBroker(store, replay_capacity=4)
    reader = CacheSseStreamBroker(store, replay_capacity=4)
    for n in range(1, 11):
        writer.publish("s", SseFrame(id=str(n), data=b"x"))

    assert reader.replay_after_checked("s", cursor) is None
    replay = reader.replay_after("s", cursor)
    assert replay.gap is True
    assert [f.id for f in replay] == ["7", "8", "9", "10"]
    subscription = reader.follow("s", cursor)
    with pytest.raises(SseReplayGapError):
        await _take(subscription, 1)

    stream = reader.open_stream("s", last_event_id=cursor, heartbeat_seconds=1.0)
    chunks = await _take(stream, 5)
    await stream.aclose()
    assert chunks[0].startswith(b"event: resync\n")
    assert chunks[1:] == [b"id: %d\ndata: x\n\n" % n for n in range(7, 11)]


@pytest.mark.anyio
async def test_cache_sse_retained_attach_before_first_publish_has_no_gap() -> None:
    """A retained attach opened before the session's first shared write streams frames, not a resync."""
    broker = CacheSseStreamBroker(SyncCacheStore("memory://"))
    broker.open_topic("req-1")
    stream = broker.attach("req-1", replay="retained", heartbeat_seconds=1.0)

    async def publish_later() -> None:
        await anyio.sleep(0.05)
        broker.publish("req-1", SseFrame(id="e1", data=b"progress"))
        broker.publish("req-1", SseFrame(id="e2", data=b"final"), terminal=True)

    chunks: list[bytes] = []
    async with anyio.create_task_group() as tg:
        tg.start_soon(publish_later)
        chunks.extend([chunk async for chunk in stream])
    assert chunks == [b"id: e1\ndata: progress\n\n", b"id: e2\ndata: final\n\n"]

    async with broker.follow("fresh", "") as subscription:
        broker.publish("fresh", SseFrame(id="f1", data=b"x"))
        frames = await _take(subscription, 1)
    assert [f.id for f in frames] == ["f1"]


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("cursor", "drop_index", "expected", "max_calls"),
    [
        ("never-published", False, None, 4),
        ("10", True, None, 4),
        ("10", False, 1013, 11),
        ("1020", True, 3, 4),
    ],
    ids=["unknown", "index-miss-beyond-scan", "indexed-deep", "index-miss-near-top"],
)
async def test_cache_sse_cursor_resolution_costs_bounded_store_calls(
    cursor: str, drop_index: bool, expected: int | None, max_calls: int
) -> None:
    """A cursor resolves through the id index or a capped scan, and an unresolved cursor is a gap after a few calls."""
    store = _CountingStore()
    writer = CacheSseStreamBroker(store)
    reader = CacheSseStreamBroker(store)
    for n in range(1024):
        writer.publish("s", SseFrame(id=str(n), data=b"x"))
    if drop_index:
        head = store.get("vtb:sse:h:s")
        assert head is not None
        assert store.delete(f"vtb:sse:i:s:{head.decode('ascii').partition(':')[0]}:{cursor}") is True

    before = store.calls
    frames = reader.replay_after_checked("s", cursor)
    assert store.calls - before <= max_calls
    if expected is None:
        assert frames is None
        with pytest.raises(SseReplayGapError):
            await _take(reader.follow("s", cursor), 1)
    else:
        assert frames is not None
        assert [f.id for f in frames] == [str(n) for n in range(1024 - expected, 1024)]


@pytest.mark.anyio
async def test_cache_sse_async_replay_reads_network_store_off_loop() -> None:
    """The async replay reads run every store call of a network-scheme store on a worker thread."""
    store = _RemoteStore(delay=0.0005)
    writer = CacheSseStreamBroker(store)
    for n in range(30):
        writer.publish("s", SseFrame(id=str(n), data=b"x"))
    assert writer.flush() is True
    store.threads.clear()
    reader = CacheSseStreamBroker(store)

    checked = await reader.areplay_after_checked("s", "0")
    unknown = await reader.areplay_after("s", "never-published")

    assert checked is not None
    assert [f.id for f in checked] == [str(n) for n in range(1, 30)]
    assert unknown.gap is True
    assert [f.id for f in unknown] == [str(n) for n in range(30)]
    assert store.threads
    assert threading.get_ident() not in store.threads
    writer.close()
    reader.close()


def test_cache_sse_tombstone_signals_gap() -> None:
    """A frame the store refuses leaves a tombstone, and a read across it reports a gap."""
    store = _SmallValueStore("memory://")
    writer = CacheSseStreamBroker(store)
    reader = CacheSseStreamBroker(store)
    writer.publish("s", SseFrame(id="small-1", data=b"x"))
    writer.publish("s", SseFrame(id="large", data=b"x" * 200))
    writer.publish("s", SseFrame(id="small-3", data=b"x"))

    assert _shared_ids(reader, "s", "small-1") is None
    assert _shared_ids(reader, "s", "small-3") == []


def test_cache_sse_new_epoch_after_head_loss() -> None:
    """Losing the head key starts a new epoch, and cursors from the old one read as a gap."""
    store = SyncCacheStore("memory://")
    writer = CacheSseStreamBroker(store)
    reader = CacheSseStreamBroker(store)
    for n in range(3):
        writer.publish("s", SseFrame(id=f"old-{n}", data=b"x"))
    assert store.delete("vtb:sse:h:s") is True
    for n in range(2):
        writer.publish("s", SseFrame(id=f"new-{n}", data=b"x"))

    assert _shared_ids(reader, "s", "old-0") is None
    assert _shared_ids(reader, "s", "") == ["new-0", "new-1"]


@pytest.mark.anyio
async def test_cache_sse_follow_merges_shared_prefix_and_local_frames() -> None:
    """A resuming follower yields other workers' frames from the shared log and its own from the local log, once each."""
    store = SyncCacheStore("memory://")
    remote = CacheSseStreamBroker(store)
    local = CacheSseStreamBroker(store)
    remote.publish("s", SseFrame(id="cursor", data=b"x"))

    subscription = local.follow("s", "cursor")
    remote.publish("s", SseFrame(id="remote-1", data=b"x"))
    remote.publish("s", SseFrame(id="remote-2", data=b"x"))
    local.publish("s", SseFrame(id="local-1", data=b"x"))
    local.publish("s", SseFrame(id="local-2", data=b"x"))

    frames = await _take(subscription, 4)
    assert [f.id for f in frames] == ["remote-1", "remote-2", "local-1", "local-2"]
    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0.05):
            await anext(subscription)
    await subscription.aclose()


def test_cache_sse_close_session_removes_shared_slots() -> None:
    """Closing a session deletes its head and every retained slot from the shared store."""
    store = SyncCacheStore("memory://")
    broker = CacheSseStreamBroker(store)
    for n in range(5):
        broker.publish("s", SseFrame(id=str(n), data=b"x"))
    head = store.get("vtb:sse:h:s")
    assert head is not None
    epoch = head.decode("ascii").partition(":")[0]
    slots = [f"vtb:sse:f:s:{epoch}:{seq}" for seq in range(1, 6)]
    assert all(store.get(key) is not None for key in slots)

    broker.close_session("s")

    assert store.get("vtb:sse:h:s") is None
    assert all(store.get(key) is None for key in slots)


def test_cache_sse_broadcast_targets_local_sessions() -> None:
    """``broadcast`` without targets reaches only sessions this worker knows and writes nothing for others."""
    store = SyncCacheStore("memory://")
    first = CacheSseStreamBroker(store)
    second = CacheSseStreamBroker(store)
    first.publish("s1", SseFrame(id="1", data=b"x"))

    assert second.broadcast(SseFrame(id="2", data=b"x")) == 0
    assert _shared_ids(first, "s1", "") == ["1"]


class _RemoteStore(SyncCacheStore):
    """Memory store that reports the ``redis`` scheme, delays calls, can fail or hold writes, and records threads."""

    def __init__(self, delay: float = 0.0) -> None:
        super().__init__("memory://", capacity=65536)
        self.delay = delay
        self.threads: list[int] = []
        self.write_gate = threading.Event()
        self.write_gate.set()
        self.failures = 0
        self.failures_lock = threading.Lock()

    @property
    def scheme(self) -> str:
        return "redis"

    def _enter(self, *, write: bool) -> None:
        self.threads.append(threading.get_ident())
        if write:
            self.write_gate.wait(10)
        with self.failures_lock:
            if self.failures:
                self.failures -= 1
                raise ConnectionError("store unavailable")
        if self.delay:
            time.sleep(self.delay)

    def get(self, key: str) -> bytes | None:
        self._enter(write=False)
        return super().get(key)

    def has(self, key: str) -> bool:
        self._enter(write=False)
        return super().has(key)

    def set(self, key: str, value: bytes, *, ttl: float | None = None) -> None:
        self._enter(write=True)
        super().set(key, value, ttl=ttl)

    def add(self, key: str, value: bytes, *, ttl: float | None = None) -> bool:
        self._enter(write=True)
        return super().add(key, value, ttl=ttl)

    def delete(self, key: str) -> bool:
        self._enter(write=True)
        return super().delete(key)


def _writer_threads_alive() -> int:
    return sum(1 for thread in threading.enumerate() if thread.name == "vtb-sse-replay-writer" and thread.is_alive())


@pytest.mark.anyio
async def test_cache_sse_publish_does_not_call_slow_store_on_caller_thread() -> None:
    """Publishing to a network-scheme store never calls the store on the event loop thread."""
    store = _RemoteStore(delay=0.02)
    broker = CacheSseStreamBroker(store)
    start = time.perf_counter()
    for n in range(20):
        broker.publish("s", SseFrame(id=str(n), data=b"x"))
    elapsed = time.perf_counter() - start
    broker.close()

    assert store.threads
    assert threading.get_ident() not in store.threads
    assert elapsed < 0.25


def test_cache_sse_flush_persists_queued_frames_in_order() -> None:
    """``flush`` returns once every queued frame is stored, in publish order."""
    store = _RemoteStore(delay=0.0005)
    broker = CacheSseStreamBroker(store)
    for n in range(50):
        broker.publish("s", SseFrame(id=str(n), data=b"x"))

    assert broker.flush() is True
    assert _shared_ids(CacheSseStreamBroker(store), "s", "") == [str(n) for n in range(50)]
    broker.close()


def test_cache_sse_replay_reads_own_pending_frames() -> None:
    """A broker reads its own frames back before the writer thread has stored them."""
    store = _RemoteStore()
    store.write_gate.clear()
    broker = CacheSseStreamBroker(store)
    for n in range(3):
        broker.publish("s", SseFrame(id=str(n), data=b"x"))

    assert _shared_ids(broker, "s", "0") == ["1", "2"]
    assert store.get("vtb:sse:h:s") is None
    store.write_gate.set()
    broker.close()


@pytest.mark.anyio
async def test_cache_sse_follow_resume_runs_shared_read_off_loop() -> None:
    """A resuming follower over a network-scheme store reads the shared log on a worker thread."""
    store = _RemoteStore(delay=0.0005)
    writer = CacheSseStreamBroker(store)
    for n in range(30):
        writer.publish("s", SseFrame(id=str(n), data=b"x"))
    assert writer.flush() is True
    store.threads.clear()

    reader = CacheSseStreamBroker(store)
    async with reader.follow("s", "0") as subscription:
        frames = await _take(subscription, 29)

    assert [f.id for f in frames] == [str(n) for n in range(1, 30)]
    assert store.threads
    assert threading.get_ident() not in store.threads
    writer.close()
    reader.close()


@pytest.mark.anyio
async def test_cache_sse_pending_limit_marks_gap() -> None:
    """Frames over the writer queue bound still fan out locally and leave a gap in the shared log."""
    store = _RemoteStore()
    store.write_gate.clear()
    broker = CacheSseStreamBroker(store, max_pending_writes=4)
    subscription = broker.follow("s")
    for n in range(10):
        broker.publish("s", SseFrame(id=str(n), data=b"x"))

    frames = await _take(subscription, 10)
    assert [f.id for f in frames] == [str(n) for n in range(10)]
    store.write_gate.set()
    assert broker.flush() is True
    assert _shared_ids(CacheSseStreamBroker(store), "s", "0") is None
    await subscription.aclose()
    broker.close()


def test_cache_sse_writer_recovers_after_store_error(caplog: pytest.LogCaptureFixture) -> None:
    """After store errors the writer marks the lost frames with a tombstone and keeps storing later ones."""
    store = _RemoteStore()
    broker = CacheSseStreamBroker(store)
    reader = CacheSseStreamBroker(store)
    broker.publish("s", SseFrame(id="kept-0", data=b"x"))
    assert broker.flush() is True

    store.failures = 3
    with caplog.at_level(logging.ERROR, logger="vertebra.agent.core.sse_cache"):
        for n in range(3):
            broker.publish("s", SseFrame(id=f"lost-{n}", data=b"x"))
        assert broker.flush() is True
    for n in range(1, 3):
        broker.publish("s", SseFrame(id=f"kept-{n}", data=b"x"))
    assert broker.flush() is True

    assert len([record for record in caplog.records if record.levelno >= logging.ERROR]) == 1
    assert _shared_ids(reader, "s", "kept-0") is None
    assert _shared_ids(reader, "s", "kept-1") == ["kept-2"]
    broker.close()


def test_cache_sse_close_drains_and_stops_writer() -> None:
    """``close`` stores every queued frame and stops the writer thread."""
    store = _RemoteStore(delay=0.0005)
    broker = CacheSseStreamBroker(store)
    for n in range(10):
        broker.publish("s", SseFrame(id=str(n), data=b"x"))

    broker.close()

    assert _writer_threads_alive() == 0
    assert _shared_ids(CacheSseStreamBroker(store), "s", "") == [str(n) for n in range(10)]


def test_cache_sse_memory_store_writes_inline() -> None:
    """A ``memory`` store is written on the publishing thread, so no writer thread starts."""
    store = SyncCacheStore("memory://")
    broker = CacheSseStreamBroker(store)
    for n in range(5):
        broker.publish("s", SseFrame(id=str(n), data=b"x"))

    assert _writer_threads_alive() == 0
    assert broker.flush() is True
    assert _shared_ids(CacheSseStreamBroker(store), "s", "") == [str(n) for n in range(5)]
    broker.close()


def test_cache_sse_broker_module_split() -> None:
    """``CacheSseStreamBroker`` resolves only from ``sse_cache`` and is absent from ``sse``."""
    import vertebra.agent.core.sse as sse_mod
    import vertebra.agent.core.sse_cache as sse_cache_mod

    assert sse_cache_mod.__all__ == ("CacheSseStreamBroker",)
    assert sse_cache_mod.CacheSseStreamBroker is CacheSseStreamBroker
    assert "CacheSseStreamBroker" not in sse_mod.__all__
    assert not hasattr(sse_mod, "CacheSseStreamBroker")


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
    assert _vertebra is not None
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
    assert _vertebra is not None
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
    assert _vertebra is not None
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


@pytest.mark.parametrize(
    "bad_audience",
    [
        "",
        "   ",
        "http://example.com",
        "https://user:pass@example.com/path",
        "https://example.com/path?query=1",
        "/projects/abc/global/backendServices/1",
    ],
)
def test_iap_identity_source_rejects_malformed_audience(bad_audience: str) -> None:
    """Verify IapIdentitySource validates Google Cloud /projects/<number>/... and https:// audiences eagerly."""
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
    public_jwk = json.loads(ECAlgorithm.to_jwk(valid_key.public_key()))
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


def test_iap_identity_source_unreachable_jwk_url_fails_closed() -> None:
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
    failing_client = SyncStubRequester(lambda *_args: HttpResponse(503, content=b"unavailable"))
    source = IapIdentitySource(
        audience,
        key_url="https://127.0.0.1:1/unreachable-jwks",
        sync_client=failing_client,
    )
    assert source.resolve(IdentityRequest(headers={IAP_ASSERTION_HEADER: token})) is None


@pytest.mark.parametrize(
    ("min_refresh_interval_seconds", "expected_fetches"),
    [
        pytest.param(3600.0, 1, id="refetch-held-back-inside-interval"),
        pytest.param(0.0, 3, id="refetch-on-every-miss-without-interval"),
    ],
)
def test_iap_identity_source_limits_key_set_refetches_for_unknown_key_ids(
    min_refresh_interval_seconds: float,
    expected_fetches: int,
) -> None:
    """An unknown key id refetches the key set at most once per interval, and cached keys keep verifying."""
    audience = "/projects/123456789/global/backendServices/987654321"
    known_key = ec.generate_private_key(ec.SECP256R1())
    rotated_key = ec.generate_private_key(ec.SECP256R1())
    public_jwk = json.loads(ECAlgorithm.to_jwk(known_key.public_key()))
    public_jwk["kid"] = "iap-known-kid"
    fetched_urls: list[str] = []

    def serve_jwk_set(_method: str, url: str, _headers: Any, _body: Any) -> HttpResponse:
        fetched_urls.append(url)
        return HttpResponse(200, content=encode_json_bytes({"keys": [public_jwk]}))

    key_url = "https://keys.example.test/iap-jwk"
    source = IapIdentitySource(
        audience,
        key_url=key_url,
        min_refresh_interval_seconds=min_refresh_interval_seconds,
        sync_client=SyncStubRequester(serve_jwk_set),
    )
    now = int(time.time())
    claims = {"iss": IAP_ISSUER, "aud": audience, "sub": "user-1", "iat": now, "exp": now + 60}
    unknown = jwt.encode(claims, rotated_key, algorithm="ES256", headers={"kid": "iap-rotated-kid"})
    known = jwt.encode(claims, known_key, algorithm="ES256", headers={"kid": "iap-known-kid"})

    unknown_request = IdentityRequest(headers={IAP_ASSERTION_HEADER: unknown})
    assert [source.resolve(unknown_request) for _ in range(3)] == [None, None, None]
    assert fetched_urls == [key_url] * expected_fetches

    resolved = source.resolve(IdentityRequest(headers={IAP_ASSERTION_HEADER: known}))
    assert resolved is not None
    assert resolved.user_id == "user-1"
    assert fetched_urls == [key_url] * expected_fetches


def test_iap_identity_source_rejects_negative_refresh_interval() -> None:
    """IapIdentitySource refuses a negative minimum refresh interval."""
    with pytest.raises(ValueError, match="min_refresh_interval_seconds must be non-negative"):
        IapIdentitySource("/projects/123456789/global/backendServices/987654321", min_refresh_interval_seconds=-1.0)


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
    jwk_doc = json.loads(RSAAlgorithm.to_jwk(rsa_priv.public_key()))
    jwk_doc["kid"] = "agent-rsa-1"
    jwk_doc["alg"] = "RS256"
    jwk_doc["use"] = "sig"

    def _jwks_response(*_: Any) -> HttpResponse:
        return HttpResponse(200, content=encode_json_bytes({"keys": [jwk_doc]}))

    sync_client = SyncStubRequester(_jwks_response)
    async_client = StubRequester(_jwks_response)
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


@pytest.mark.parametrize(
    ("pairs", "lowered", "expected", "duplicates"),
    [
        ([("Host", "a"), ("X-Mixed", "1")], False, {"host": "a", "x-mixed": "1"}, frozenset()),
        ([("MCP-Method", "a"), ("mcp-method", "b")], False, {"mcp-method": "b"}, frozenset({"mcp-method"})),
        ([("host", "a"), ("host", "b")], True, {"host": "b"}, frozenset({"host"})),
    ],
    ids=["lowers", "keeps-last", "already-lowered"],
)
def test_lowered_headers_lowers_once_and_reports_duplicates(
    pairs: list[tuple[str, str]], lowered: bool, expected: dict[str, str], duplicates: frozenset[str]
) -> None:
    """``LoweredHeaders.from_pairs`` lowers names, keeps the last value, and records repeated names."""
    headers = LoweredHeaders.from_pairs(pairs, lowered=lowered)
    assert dict(headers) == expected
    assert headers.duplicates == duplicates
    assert headers.without("host").duplicates == duplicates


def test_agent_context_from_headers_accepts_lowered_headers_and_metadata() -> None:
    """``AgentContext.from_headers`` reads LoweredHeaders as given and keeps the passed metadata."""
    headers = LoweredHeaders.from_pairs([("Authorization", "Bearer token")])
    context = AgentContext.from_headers(headers, metadata={"mcp_http_scheme": "https"})
    assert context.identity.auth_scheme == "jwt"
    assert context.metadata == {"mcp_http_scheme": "https"}


@pytest.mark.anyio
async def test_enter_request_task_returns_at_once_inside_a_task() -> None:
    """Inside a running task the helper completes without suspending."""
    coroutine = enter_request_task()
    with pytest.raises(StopIteration):
        coroutine.send(None)


async def _drain(stream: AsyncIterator[bytes]) -> list[bytes]:
    """Read a broker byte stream until it ends, failing instead of hanging."""
    async with asyncio.timeout(5):
        return [chunk async for chunk in stream]


@pytest.mark.anyio
async def test_attach_yields_prelude_replay_then_live() -> None:
    """``attach`` sends the prelude, the retained replay, then live frames."""
    broker = SseStreamBroker()
    broker.open_topic("s")
    broker.publish("s", SseFrame(id="1", data=b"old"))
    stream = broker.attach("s", replay="retained", prelude=[SseFrame(data=b"hello")])
    broker.publish("s", SseFrame(id="2", data=b"new"))
    assert await _take(stream, 3) == [b"data: hello\n\n", b"id: 1\ndata: old\n\n", b"id: 2\ndata: new\n\n"]
    await stream.aclose()


@pytest.mark.anyio
@pytest.mark.parametrize(("replay", "cursor"), [("cursor", "evicted"), ("cursor", "1"), ("retained", "")])
async def test_attach_outside_window_yields_exceeded_frame_and_stops(replay: Any, cursor: str) -> None:
    """A cursor or retained start outside the window yields the exceeded frame and ends."""
    broker = SseStreamBroker(replay_capacity=2)
    for n in range(1, 5):
        broker.publish("s", SseFrame(id=str(n), data=b"x"))
    exceeded = SseFrame(event="gone", data=b"{}")
    stream = broker.attach("s", replay=replay, cursor=cursor, exceeded_frame=exceeded)
    assert await _drain(stream) == [exceeded.encode()]


@pytest.mark.anyio
async def test_attach_envelope_wraps_each_event() -> None:
    """The envelope wraps replayed and live data; the prelude passes through unchanged."""
    broker = SseStreamBroker()
    broker.publish("s", SseFrame(id="1", data=b'{"a":1}'))
    stream = broker.attach("s", replay="retained", prelude=[SseFrame(data=b"p")], envelope=(b"[", b"]"))
    broker.publish("s", SseFrame(id="2", data=b"line1\nline2"))
    assert await _take(stream, 3) == [
        b"data: p\n\n",
        b'id: 1\ndata: [{"a":1}]\n\n',
        b"id: 2\ndata: [line1\ndata: line2]\n\n",
    ]
    await stream.aclose()


@pytest.mark.anyio
async def test_terminal_publish_ends_stream_and_keeps_replay() -> None:
    """A terminal frame ends live readers; a later attach replays it and ends; a cursor at it ends at once."""
    broker = SseStreamBroker()
    live = broker.attach("s")
    broker.publish("s", SseFrame(id="1", data=b"a"))
    broker.publish("s", SseFrame(id="2", data=b"done"), terminal=True)
    assert await _drain(live) == [b"id: 1\ndata: a\n\n", b"id: 2\ndata: done\n\n"]
    assert await _drain(broker.attach("s", replay="retained")) == [b"id: 1\ndata: a\n\n", b"id: 2\ndata: done\n\n"]
    assert await _drain(broker.attach("s", replay="cursor", cursor="2")) == []


@pytest.mark.anyio
async def test_pause_publish_ends_only_end_on_pause_iterators() -> None:
    """A pause frame ends iterators attached with ``end_on_pause`` and leaves the others open."""
    broker = SseStreamBroker()
    pausing = broker.attach("s", end_on_pause=True)
    steady = broker.attach("s")
    broker.publish("s", SseFrame(id="1", data=b"input-required"), pause=True)
    broker.publish("s", SseFrame(id="2", data=b"more"))
    assert await _drain(pausing) == [b"id: 1\ndata: input-required\n\n"]
    assert await _take(steady, 2) == [b"id: 1\ndata: input-required\n\n", b"id: 2\ndata: more\n\n"]
    await steady.aclose()


@pytest.mark.anyio
async def test_attach_owner_limit_raises_stream_limit_error() -> None:
    """The Python transport refuses an attach over the owner limit and frees the slot on close."""
    broker = SseStreamBroker()
    first = broker.attach("s", owner_id="o", max_streams_per_owner=1, rejection=(503, b"{}"))
    with pytest.raises(StreamLimitExceededError):
        broker.attach("t", owner_id="o", max_streams_per_owner=1)
    await first.aclose()
    second = broker.attach("t", owner_id="o", max_streams_per_owner=1)
    assert broker.owner_stream_count("o") == 1
    await second.aclose()


@pytest.mark.anyio
async def test_attach_on_detach_runs_once_and_evicts() -> None:
    """``on_detach`` runs once when the iterator closes, and ``evict_on_detach`` drops the stream's buffer."""
    broker = SseStreamBroker()
    detached: list[str] = []
    stream = broker.attach("s", on_detach=detached.append, evict_on_detach=True)
    broker.publish("s", SseFrame(id="1", data=b"x"))
    await _take(stream, 1)
    await stream.aclose()
    await stream.aclose()
    assert detached == ["s"]
    assert broker.replay_after_checked("s", "") == []


@pytest.mark.anyio
async def test_cache_broker_attach_resumes_frames_from_another_broker() -> None:
    """A cache broker attach resumes after a cursor with frames another broker published, including marks."""
    store = SyncCacheStore("memory://")
    writer = CacheSseStreamBroker(store)
    reader = CacheSseStreamBroker(store)
    writer.publish("s", SseFrame(id="1", data=b"a"))
    writer.publish("s", SseFrame(id="2", data=b"b"))
    writer.publish("s", SseFrame(id="3", data=b"c"), terminal=True)
    assert await _drain(reader.attach("s", replay="cursor", cursor="1")) == [
        b"id: 2\ndata: b\n\n",
        b"id: 3\ndata: c\n\n",
    ]


def test_object_store_cache_broker_claims_each_slot_once(tmp_path: Any) -> None:
    """Two brokers on one ``file://`` store never claim one slot: every frame survives in the shared log."""
    store = SyncCacheStore(f"file://{tmp_path}", capacity=65536)
    brokers = [CacheSseStreamBroker(store, replay_capacity=4096) for _ in range(2)]

    def publish_batch(index: int) -> None:
        for n in range(40):
            brokers[index % 2].publish("s", SseFrame(id=f"{index}-{n}", data=b"x"))

    _run_threads(publish_batch, 4)
    for broker in brokers:
        assert broker.flush()
    ids = _shared_ids(CacheSseStreamBroker(store, replay_capacity=4096), "s", "")
    assert ids is not None
    assert len(ids) == len(set(ids)) == 160
    for broker in brokers:
        broker.close()


def test_hub_broker_publish_sends_one_frame_per_event() -> None:
    """Each publish crosses the bridge once as a decodable event op on the scoped topic."""
    from vertebra.agent.core.sse_hub import HubStreamBroker

    with HubCapture() as hub:
        broker = HubStreamBroker(namespace="test")
        assert broker.publish("s1", SseFrame(id="e1", data=b"one")) is True
        broker.publish("s1", SseFrame(id="e2", event="progress", data="two"), pause=True)
        broker.publish_event("s1", "status", b"three", terminal=True)
        frames = hub.frames()
    assert [(f["op"], f["topic"], f["id"], f["event"], f["data"]) for f in frames] == [
        ("event", "test:s1", "e1", "", b"one"),
        ("event", "test:s1", "e2", "progress", b"two"),
        ("terminal", "test:s1", "", "status", b"three"),
    ]
    assert frames[1]["pause"] is True
    assert frames[2]["assign_id"] is True


def test_hub_broker_attach_returns_marker_with_scoped_topic_and_prelude() -> None:
    """``attach`` opens the topic with its owner, then returns a marker carrying every option."""
    from vertebra._vertebra import TopicSubscription
    from vertebra.agent.core.sse_hub import HubStreamBroker

    with HubCapture() as hub:
        broker = HubStreamBroker(namespace="test", replay_capacity=64, ttl_seconds=30.0)
        marker = broker.attach(
            "s1",
            owner_id="alice",
            replay="cursor",
            cursor="e9",
            prelude=[SseFrame(data=b"hello")],
            max_streams_per_owner=2,
            rejection=(503, b"{}"),
            envelope=(b"[", b"]"),
            end_on_pause=True,
        )
        frames = hub.frames()
    assert type(marker) is TopicSubscription
    assert (marker.topic, marker.replay, marker.cursor, marker.prelude) == (
        "test:s1",
        "cursor",
        "e9",
        b"data: hello\n\n",
    )
    assert [(f["op"], f["owner"], f["replay_capacity"], f["idle_ttl_ms"]) for f in frames] == [
        ("configure", "alice", 64, 30000)
    ]
    assert broker.active_stream_ids() == ("s1",)
    assert broker.owner_stream_count("alice") == 1


def test_hub_broker_reap_runs_on_detach_and_updates_active_ids() -> None:
    """A detach notice for the last subscription runs ``on_detach`` once and clears the stream."""
    from vertebra._vertebra import _sse_push_detached
    from vertebra.agent.core.sse_hub import HubStreamBroker

    with HubCapture():
        broker = HubStreamBroker(namespace="reap")
        other = HubStreamBroker(namespace="other")
        detached: list[str] = []
        broker.attach("s1", on_detach=detached.append, evict_on_detach=True)
        broker.attach("s1")
        other.attach("s2")
        _sse_push_detached("reap:s1")
        assert broker.reap() == ()
        assert detached == []
        _sse_push_detached("reap:s1")
        _sse_push_detached("reap:unknown")
        assert broker.reap() == ("s1",)
        assert detached == ["s1"]
        assert broker.active_stream_ids() == ()
        assert other.active_stream_ids() == ("s2",)


def test_hub_broker_reattach_reconfigures_topic_for_first_owner() -> None:
    """Every attach re-sends ``configure`` with the first owner, so a dropped topic is re-claimed for it."""
    from vertebra._vertebra import _sse_push_detached
    from vertebra.agent.core.sse_hub import HubStreamBroker

    with HubCapture() as hub:
        broker = HubStreamBroker(namespace="reclaim")
        broker.attach("s1", owner_id="alice")
        _sse_push_detached("reclaim:s1")
        assert broker.reap() == ("s1",)
        broker.attach("s1", owner_id="bob")
        frames = hub.frames()
    assert [(f["op"], f["topic"], f["owner"]) for f in frames] == [
        ("configure", "reclaim:s1", "alice"),
        ("configure", "reclaim:s1", "alice"),
    ]


@pytest.mark.anyio
async def test_hub_broker_reap_timer_runs_while_callbacks_exist(monkeypatch: pytest.MonkeyPatch) -> None:
    """A loop timer reaps detach notices while any stream holds an ``on_detach`` callback."""
    from vertebra._vertebra import _sse_push_detached
    from vertebra.agent.core import sse_hub

    monkeypatch.setattr(sse_hub, "_REAP_INTERVAL_SECONDS", 0.01)
    with HubCapture():
        broker = sse_hub.HubStreamBroker(namespace="timer")
        detached: list[str] = []
        broker.attach("s1", on_detach=detached.append)
        _sse_push_detached("timer:s1")
        async with asyncio.timeout(2):
            while not detached:
                await asyncio.sleep(0.01)
    assert detached == ["s1"]


def test_hub_broker_pull_methods_raise_type_error() -> None:
    """Frames never reach the worker on the hub transport, so the pull methods refuse."""
    from vertebra.agent.core.sse_hub import HubStreamBroker

    broker = HubStreamBroker(namespace="pull")
    calls: tuple[Callable[[], object], ...] = (
        lambda: broker.subscribe("s"),
        lambda: broker.replay_after("s", ""),
        lambda: broker.replay_after_checked("s", ""),
        lambda: broker.follow("s"),
        lambda: broker.open_stream("s"),
    )
    for call in calls:
        with pytest.raises(TypeError, match="ingress"):
            call()


def test_hub_broker_close_and_disconnect_send_control_ops() -> None:
    """``disconnect`` ends the topic and ``close_session`` drops it and forgets the registration."""
    from vertebra.agent.core.sse_hub import HubStreamBroker

    with HubCapture() as hub:
        broker = HubStreamBroker(namespace="ctl")
        broker.attach("s1")
        broker.disconnect("s1")
        broker.close_session("s1")
        assert [f["op"] for f in hub.frames()] == ["configure", "end", "close"]
        assert broker.active_stream_ids() == ()


@pytest.mark.parametrize(
    ("configured", "native", "ready", "cache", "expected"),
    [
        (True, True, True, True, "configured"),
        (False, True, True, True, "HubStreamBroker"),
        (False, True, False, True, "CacheSseStreamBroker"),
        (False, False, True, True, "CacheSseStreamBroker"),
        (False, False, True, False, "SseStreamBroker"),
    ],
)
def test_resolve_stream_broker_prefers_configured_then_hub_then_cache_then_memory(
    monkeypatch: pytest.MonkeyPatch, configured: bool, native: bool, ready: bool, cache: bool, expected: str
) -> None:
    """Selection order: a configured broker, the hub on a native mount, a cache broker, then memory."""
    from vertebra.agent.core import sse_hub

    monkeypatch.setattr(sse_hub, "hub_transport_ready", lambda: ready)
    given = SseStreamBroker() if configured else None
    broker = sse_hub.resolve_stream_broker(
        given, namespace="sel", native_mount=native, cache_store=SyncCacheStore("memory://") if cache else None
    )
    assert (broker is given) if expected == "configured" else type(broker).__name__ == expected


def test_scoped_topic_bounds_length_and_namespace() -> None:
    """Topics are ``namespace:stream_id`` and refuse oversize names and namespaces containing ``:``."""
    from vertebra.agent.core.sse_hub import scoped_topic

    assert scoped_topic("mcp", "abc") == "mcp:abc"
    with pytest.raises(ValueError, match="200"):
        scoped_topic("mcp", "x" * 200)
    with pytest.raises(ValueError, match="namespace"):
        scoped_topic("a:b", "x")


async def _settle(hub: HubCapture, count: int) -> list[dict[str, Any]]:
    """Collect captured frames until ``count`` event or terminal frames arrive and ten loop turns add none."""
    frames: list[dict[str, Any]] = []
    async with asyncio.timeout(2):
        while len([f for f in frames if f["op"] in {"event", "terminal"}]) < count:
            frames += hub.frames()
            await asyncio.sleep(0.005)
        quiet = 0
        while quiet < 10:
            await asyncio.sleep(0)
            batch = hub.frames()
            frames += batch
            quiet = 0 if batch else quiet + 1
    return frames


@pytest.fixture
def shared_relay_reset() -> Iterator[None]:
    """Stop the shared-mode relay tasks a test started."""
    yield
    reset_shared_relay()


@pytest.mark.anyio
async def test_shared_publish_appends_then_publishes_with_store_sequence(shared_relay_reset: Any) -> None:
    """In shared mode publish does no I/O; the writer appends, then publishes with the store's sequence."""
    from vertebra.agent.core.sse_hub import HubStreamBroker

    store = FakeSharedStore()
    with HubCapture() as hub:
        broker = HubStreamBroker(
            namespace="shared", shared_store=cast("Any", store), key_prefix=f"t{time.monotonic_ns()}:"
        )
        for index in range(3):
            assert broker.publish("s", SseFrame(id=f"e{index}", data=b"x")) is True
        assert store.logs == {}
        frames = [f for f in await _settle(hub, 3) if f["op"] == "event"]
        await broker.aclose()
    local = [f for f in frames if f["id"].startswith("e")]
    assert [(f["id"], f["seq"]) for f in local][:3] == [("e0", 1), ("e1", 2), ("e2", 3)]
    assert len(next(iter(store.logs.values()))[1]) == 3


@pytest.mark.anyio
async def test_shared_publish_without_a_loop_waits_for_the_writer_in_order(shared_relay_reset: Any) -> None:
    """A shared-mode publish from a thread with no loop is buffered and applied in order with store sequences."""
    from vertebra.agent.core.sse_hub import HubStreamBroker

    store = FakeSharedStore()
    with HubCapture() as hub:
        broker = HubStreamBroker(
            namespace="noloop", shared_store=cast("Any", store), key_prefix=f"n{time.monotonic_ns()}:"
        )
        worker = threading.Thread(target=broker.publish, args=("s", SseFrame(id="early", data=b"x")))
        worker.start()
        worker.join()
        assert [f for f in hub.frames() if f["op"] == "event"] == []
        broker.publish("s", SseFrame(id="late", data=b"y"))
        frames = [f for f in await _settle(hub, 2) if f["op"] == "event"]
        await broker.aclose()
    assert list(dict.fromkeys((f["id"], f["seq"]) for f in frames)) == [("early", 1), ("late", 2)]


@pytest.mark.anyio
async def test_shared_publish_from_another_loop_runs_on_the_owning_loop(shared_relay_reset: Any) -> None:
    """A shared-mode publish from another loop's thread is appended by the writer on the owning loop."""
    from vertebra.agent.core.sse_hub import HubStreamBroker

    store = FakeSharedStore()
    with HubCapture() as hub:
        broker = HubStreamBroker(
            namespace="xloop", shared_store=cast("Any", store), key_prefix=f"x{time.monotonic_ns()}:"
        )
        broker.publish("s", SseFrame(id="owner", data=b"x"))
        await _settle(hub, 1)
        owner = broker._writer

        async def publish_elsewhere() -> None:
            broker.publish("s", SseFrame(id="foreign", data=b"y"))

        worker = threading.Thread(target=asyncio.run, args=(publish_elsewhere(),))
        worker.start()
        worker.join()
        frames = [f for f in await _settle(hub, 1) if f["op"] == "event"]
        assert broker._writer is owner
        await broker.aclose()
    assert {(f["id"], f["seq"]) for f in frames} == {("foreign", 2)}


@pytest.mark.anyio
async def test_shared_relay_delivers_remote_events_with_the_same_sequence(shared_relay_reset: Any) -> None:
    """An event appended by another ingress reaches this hub through the relay with the store sequence."""
    from vertebra.agent.core.sse_hub import HubStreamBroker, _encode_entry, _LogEntry

    store = FakeSharedStore()
    prefix = f"r{time.monotonic_ns()}:"
    with HubCapture() as hub:
        broker = HubStreamBroker(namespace="relay", shared_store=cast("Any", store), key_prefix=prefix)
        await broker.attach_async("s")
        await asyncio.sleep(0.01)
        hub.frames()
        await store.append_capped(
            f"{prefix}log:relay:s",
            _encode_entry(_LogEntry("remote-1", "", 0, b"r")),
            maxlen=8,
            channel=f"{prefix}relay:relay:s",
        )
        frames = [f for f in await _settle(hub, 1) if f["op"] == "event"]
        await broker.aclose()
    assert [(f["topic"], f["id"], f["seq"], f["data"]) for f in frames] == [("relay:s", "remote-1", 1, b"r")]


@pytest.mark.anyio
async def test_shared_attach_builds_prelude_and_resume_seq_from_the_log(shared_relay_reset: Any) -> None:
    """A shared attach replays the log after its cursor as prelude and resumes the hub above the log's sequence."""
    from vertebra.agent.core.sse_hub import HubStreamBroker, _encode_entry, _LogEntry

    store = FakeSharedStore()
    prefix = f"a{time.monotonic_ns()}:"
    for index in range(1, 4):
        await store.append_capped(f"{prefix}log:att:s", _encode_entry(_LogEntry(f"e{index}", "", 0, b"v")), maxlen=8)
    with HubCapture():
        broker = HubStreamBroker(namespace="att", shared_store=cast("Any", store), key_prefix=prefix)
        marker = await broker.attach_async("s", replay="cursor", cursor="e1")
        await broker.aclose()
    assert marker.resume_seq == 3 and marker.replay == "live"
    assert marker.prelude == b"id: e2\ndata: v\n\nid: e3\ndata: v\n\n"


@pytest.mark.anyio
async def test_shared_attach_cursor_outside_log_yields_an_ended_exceeded_stream(shared_relay_reset: Any) -> None:
    """A cursor the shared log no longer holds returns a fresh topic whose prelude is the exceeded frame, ended at once."""
    from vertebra.agent.core.sse_hub import HubStreamBroker, _encode_entry, _LogEntry

    store = FakeSharedStore()
    prefix = f"x{time.monotonic_ns()}:"
    await store.append_capped(f"{prefix}log:exc:s", _encode_entry(_LogEntry("e9", "", 0, b"v")), maxlen=8)
    with HubCapture() as hub:
        broker = HubStreamBroker(namespace="exc", shared_store=cast("Any", store), key_prefix=prefix)
        marker = await broker.attach_async("s", replay="cursor", cursor="gone")
        ops = [(f["op"], f["topic"]) for f in hub.frames()]
        await broker.aclose()
    assert marker.prelude == b"event: resync\ndata:\n\n"
    assert marker.topic.startswith("exc:s~")
    assert ("end", marker.topic) in ops


@pytest.mark.anyio
async def test_shared_publish_order_is_preserved_per_topic_under_batching(shared_relay_reset: Any) -> None:
    """Batched appends keep each topic's order while topics proceed side by side."""
    from vertebra.agent.core.sse_hub import HubStreamBroker

    store = FakeSharedStore()
    with HubCapture() as hub:
        broker = HubStreamBroker(
            namespace="order", shared_store=cast("Any", store), key_prefix=f"o{time.monotonic_ns()}:"
        )
        for index in range(100):
            broker.publish("a" if index % 2 else "b", SseFrame(id=str(index), data=b"x"))
        frames = [f for f in await _settle(hub, 100) if f["op"] == "event"]
        await broker.aclose()
    for topic in ("order:a", "order:b"):
        seqs = list(dict.fromkeys(f["seq"] for f in frames if f["topic"] == topic))
        assert seqs == list(range(1, 51))


@pytest.mark.anyio
async def test_shared_append_failure_keeps_the_local_stream_live(shared_relay_reset: Any) -> None:
    """When the shared log fails, the event is still published to this hub with a local sequence."""
    from vertebra.agent.core.sse_hub import HubStreamBroker

    with HubCapture() as hub:
        broker = HubStreamBroker(
            namespace="fail",
            shared_store=cast("Any", FakeSharedStore(fail=True)),
            key_prefix=f"f{time.monotonic_ns()}:",
        )
        broker.publish("s", SseFrame(id="e1", data=b"x"))
        frames = [f for f in await _settle(hub, 1) if f["op"] == "event"]
        await broker.aclose()
    assert [(f["id"], f["seq"]) for f in frames] == [("e1", 0)]


def test_shared_mode_requires_a_redis_or_valkey_store(monkeypatch: pytest.MonkeyPatch) -> None:
    """A memory store cannot run shared mode, and the resolver keeps a memory-backed hub broker single-ingress."""
    from vertebra.agent.core import sse_hub
    from vertebra.cache import AsyncCacheStore

    with pytest.raises(ValueError, match="redis or valkey"):
        sse_hub.HubStreamBroker(namespace="mem", shared_store=AsyncCacheStore("memory://"))
    monkeypatch.setattr(sse_hub, "hub_transport_ready", lambda: True)
    broker = sse_hub.resolve_stream_broker(
        None, namespace="mem2", native_mount=True, cache_store=SyncCacheStore("memory://")
    )
    assert isinstance(broker, sse_hub.HubStreamBroker) and broker.shared_store is None


@pytest.mark.anyio
async def test_cancellation_token_wakes_waiters_and_returns_after_cancel() -> None:
    """A waiter wakes on ``cancel``, and a wait after ``cancel`` returns at once."""
    token = CancellationToken()
    assert not token.is_cancelled
    token.raise_if_cancelled()
    async with anyio.create_task_group() as tg:
        tg.start_soon(token.wait_cancelled)
        await anyio.sleep(0)
        token.cancel("stop")
    assert token.is_cancelled and token.reason == "stop"
    early = CancellationToken()
    early.cancel()
    with anyio.fail_after(1):
        await token.wait_cancelled()
        await early.wait_cancelled()
    with pytest.raises(anyio.get_cancelled_exc_class()):
        token.raise_if_cancelled()


def test_context_from_headers_without_identity_inputs_shares_frozen_identities() -> None:
    """A context with no resolver, user, or auth gets the anonymous or bearer identity."""
    anonymous = AgentContext.from_headers(LoweredHeaders(), metadata={"k": 1})
    bearer = AgentContext.from_headers({"Authorization": "Bearer abc"})
    assert anonymous.identity == CallerIdentity() and anonymous.metadata == {"k": 1}
    assert bearer.identity == CallerIdentity(auth_scheme="jwt")
    assert AgentContext().identity is anonymous.identity


def test_iap_identity_source_custom_header_https_aud_lifetime_and_federated_claims() -> None:
    """IapIdentitySource supports HTTPS/callable audiences, custom headers, lifetime caps, and federated claims."""
    key = ec.generate_private_key(ec.SECP256R1())
    pub_jwk = json.loads(ECAlgorithm.to_jwk(key.public_key()))
    pub_jwk["kid"] = "fed-1"
    now = int(time.time())

    source = IapIdentitySource(
        lambda req: f"https://svc.example.com{req.raw_path}",
        header_name="X-Proxy-Assertion",
        issuer="https://proxy.example.com",
        jwks={"keys": [pub_jwk]},
        max_lifetime_seconds=300,
        additional_claim_names=("org_unit", "missing_claim"),
    )
    claims = {
        "iss": "https://proxy.example.com",
        "aud": "https://svc.example.com/mcp",
        "sub": "accounts.google.com:555",
        "email": "dev@example.com",
        "identity_source": "workforce",
        "workforce_identity": "pool/user-555",
        "iam_principal": "principal://agents.global.example/ns/prod/a/1",
        "hd": "example.com",
        "azp": "client-xyz",
        "org_unit": "platform",
        "iat": now,
        "exp": now + 180,
    }
    tok = jwt.encode(claims, key, algorithm="ES256", headers={"kid": "fed-1"})

    resolved = source.resolve(IdentityRequest(headers={"x-proxy-assertion": tok}, raw_path="/mcp"))
    assert resolved is not None
    assert resolved.user_id == "accounts.google.com:555"
    assert resolved.identity_source == "workforce"
    assert resolved.workforce_identity == "pool/user-555"
    assert resolved.iam_principal == "principal://agents.global.example/ns/prod/a/1"
    assert resolved.hd == "example.com"
    assert resolved.azp == "client-xyz"
    assert dict(resolved.additional_claims) == {"org_unit": "platform"}
    with pytest.raises(TypeError):
        resolved.additional_claims["extra"] = "blocked"

    dup_headers = LoweredHeaders.from_pairs([("x-proxy-assertion", tok), ("x-proxy-assertion", tok)], lowered=True)
    assert source.resolve(IdentityRequest(headers=dup_headers, raw_path="/mcp")) is None
    assert (
        source.resolve(IdentityRequest(headers={"x-proxy-assertion": tok, "X-Proxy-Assertion": tok}, raw_path="/mcp"))
        is None
    )

    too_long = jwt.encode({**claims, "exp": now + 601}, key, algorithm="ES256", headers={"kid": "fed-1"})
    assert source.resolve(IdentityRequest(headers={"x-proxy-assertion": too_long}, raw_path="/mcp")) is None

    oversized = IapIdentitySource("https://svc.example.com/mcp", jwks={"keys": [pub_jwk]}, max_assertion_bytes=16)
    assert oversized.resolve(IdentityRequest(headers={IAP_ASSERTION_HEADER: tok})) is None

    oversized_jwks_source = IapIdentitySource(
        "https://svc.example.com/mcp",
        key_url="https://keys.example.test/jwks",
        max_jwks_bytes=8,
        sync_client=SyncStubRequester(lambda *_: HttpResponse(200, content=encode_json_bytes({"keys": [pub_jwk]}))),
    )
    assert oversized_jwks_source.resolve(IdentityRequest(headers={IAP_ASSERTION_HEADER: tok})) is None

    optional_sub_source = IapIdentitySource(
        "https://svc.example.com/mcp",
        issuer="https://proxy.example.com",
        jwks={"keys": [pub_jwk]},
        subject_required=False,
    )
    no_sub_tok = jwt.encode(
        {"iss": "https://proxy.example.com", "aud": "https://svc.example.com/mcp", "iat": now, "exp": now + 60},
        key,
        algorithm="ES256",
        headers={"kid": "fed-1"},
    )
    no_sub_identity = optional_sub_source.resolve(IdentityRequest(headers={IAP_ASSERTION_HEADER: no_sub_tok}))
    assert no_sub_identity is not None
    assert no_sub_identity.is_authenticated is False


@pytest.mark.parametrize(
    ("value", "expected_spiffe", "expected_agent"),
    [
        ("spiffe://example.org/ns/default/sa/worker", True, True),
        ("spiffe://trust.domain", True, True),
        ("spiffe://UPPER.example/sa/a", False, False),
        ("spiffe://example.org/a/../b", False, False),
        ("spiffe://example.org/a?q=1", False, False),
        ("spiffe://example.org:8443/a", False, False),
        ("principal://agents.global.123/locations/global/agents/a1", False, True),
        ("principalSet://agents.global.123/groups/g1", False, True),
        ("principal://agents-nonprod.global.123/agents/a1", False, True),
        ("principalSet://agents-nonprod.global.123/groups/g1", False, True),
        ("principal://agents.global.", False, False),
        ("accounts.google.com:12345", False, False),
    ],
)
def test_spiffe_and_agent_principal_helpers(value: str, expected_spiffe: bool, expected_agent: bool) -> None:
    """Validate SPIFFE URI parsing and federated agent principal prefix classification."""
    assert is_spiffe_uri(value) is expected_spiffe
    assert is_agent_principal(value) is expected_agent
    if expected_spiffe:
        parsed = parse_spiffe_uri(value)
        assert parsed is not None
        assert parsed.uri == value


def test_extract_principal_identifier_prefers_iam_principal_over_sub() -> None:
    """extract_principal_identifier and is_agent_caller read iam_principal before sub/user_id."""
    claims = {"sub": "user-123", "iam_principal": "principal://agents.global.1/a/1"}
    assert extract_principal_identifier(claims) == "principal://agents.global.1/a/1"
    assert is_agent_caller(claims) is True

    identity = CallerIdentity(user_id="user-123", iam_principal="spiffe://example.org/agent")
    assert extract_principal_identifier(identity) == "spiffe://example.org/agent"
    assert is_agent_caller(identity) is True

    human = CallerIdentity(user_id="user-123")
    assert extract_principal_identifier(human) == "user-123"
    assert is_agent_caller(human) is False


def test_tool_annotations_preserve_explicit_false_and_omit_unset_none() -> None:
    """ToolAnnotations defaults hints to None (omitted) and serializes explicit False values."""
    default = ToolAnnotations()
    assert default.read_only is None
    assert default.destructive is None
    assert default.idempotent is None
    assert default.open_world is None
    assert default.to_mcp_dict() == {}

    explicit = ToolAnnotations(read_only=True, destructive=False, idempotent=True, open_world=False)
    assert explicit.to_mcp_dict() == {
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": False,
    }

    parsed = ToolAnnotations.from_value({"destructiveHint": False, "openWorldHint": False})
    assert parsed.destructive is False
    assert parsed.open_world is False
    assert parsed.read_only is None
    assert parsed.to_mcp_dict() == {"destructiveHint": False, "openWorldHint": False}


def test_validate_tool_descriptions_walks_keywords_unescapes_pointers_and_dedups_cycles() -> None:
    """validate_tool_descriptions checks nested JSON Schema keywords with RFC 6901 unescaping and cycle dedup."""
    shared_leaf: dict[str, Any] = {"type": "string", "description": "x" * 301}
    cyclic_schema: dict[str, Any] = {
        "type": "object",
        "description": "s" * 751,
        "$defs": {
            "a/b~c": {
                "type": "object",
                "description": "d" * 751,
                "properties": {"loop": {"$ref": "#/$defs/a~1b~0c"}},
            }
        },
        "definitions": {"legacy": {"type": "string", "description": "l" * 751}},
        "properties": {
            "first": shared_leaf,
            "second": shared_leaf,
            "via_ref": {"$ref": "#/$defs/a~1b~0c"},
        },
        "patternProperties": {"^x-": {"type": "string", "description": "p" * 301}},
        "dependentSchemas": {"first": {"type": "object", "description": "e" * 751}},
        "items": {"type": "string", "description": "i" * 301},
        "prefixItems": [{"type": "string", "description": "r" * 301}],
        "additionalProperties": {"type": "string", "description": "a" * 301},
        "unevaluatedProperties": {"type": "string", "description": "u" * 301},
        "unevaluatedItems": {"type": "string", "description": "v" * 301},
        "contains": {"type": "string", "description": "c" * 301},
        "propertyNames": {"type": "string", "description": "n" * 301},
        "not": {"description": "o" * 751},
        "if": {"description": "f" * 751},
        "then": {"description": "t" * 751},
        "else": {"description": "z" * 751},
        "anyOf": [{"description": "y" * 751}],
        "oneOf": [{"description": "w" * 751}],
        "allOf": [{"description": "q" * 751}],
    }
    cyclic_schema["properties"]["self"] = cyclic_schema
    tool_dict = {
        "name": "oversized",
        "description": "t" * 1001,
        "inputSchema": cyclic_schema,
    }
    violations = validate_tool_descriptions([tool_dict])
    assert any("Tool 'oversized': description length 1001 exceeds limit 1000" in v for v in violations)
    assert any("inputSchema/patternProperties" in v for v in violations)
    assert any("inputSchema/dependentSchemas" in v for v in violations)
    assert any("inputSchema/prefixItems/0" in v for v in violations)
    assert any("inputSchema/unevaluatedItems" in v for v in violations)
    assert any("inputSchema/propertyNames" in v for v in violations)
    assert any("inputSchema/not" in v for v in violations)
    assert any("inputSchema/allOf/0" in v for v in violations)
    assert sum("inputSchema/properties/first" in v or "inputSchema/properties/second" in v for v in violations) == 1

    with pytest.raises(ValueError, match="exceeds limit"):
        validate_tool_descriptions([tool_dict], strict=True)

    assert validate_tool_descriptions([{"name": "ok", "description": "short", "inputSchema": {"type": "object"}}]) == []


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


@pytest.mark.parametrize("bad_params", [[1, 2], "abc", 42, True])
def test_parse_request_rejects_non_object_params(bad_params: Any) -> None:
    """JSON-RPC parse_request requires object params when present."""
    with pytest.raises(JSONRPCException) as exc_info:
        parse_request({"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": bad_params})
    assert exc_info.value.error.code == INVALID_PARAMS


def test_parse_request_distinguishes_explicit_null_id_from_notification() -> None:
    """Explicit null id marks has_id=True so the message is not treated as a notification."""
    explicit_null = parse_request({"jsonrpc": "2.0", "id": None, "method": "ping"})
    omitted_id = parse_request({"jsonrpc": "2.0", "method": "ping"})
    assert explicit_null.has_id is True
    assert explicit_null.id is None
    assert explicit_null.is_notification is False
    assert omitted_id.has_id is False
    assert omitted_id.is_notification is True


def test_truncate_method_name_caps_at_128_chars() -> None:
    """Method names reflected in METHOD_NOT_FOUND responses are truncated to 128 characters."""
    long_method = "x" * 200
    assert len(truncate_method_name(long_method)) == 128
    assert truncate_method_name("ping") == "ping"


@pytest.mark.parametrize(
    ("identity", "expected_auth", "expected_owner"),
    [
        (CallerIdentity(user_id="   ", tenant_id="acme"), False, None),
        (CallerIdentity(user_id="a:b/c", tenant_id="t:1"), True, "t%3A1:a%3Ab%2Fc"),
        (CallerIdentity(user_id="alice", tenant_id="  "), True, "default:alice"),
    ],
)
def test_caller_identity_owner_key_ignores_blank_and_percent_encodes(
    identity: CallerIdentity, expected_auth: bool, expected_owner: str | None
) -> None:
    """Blank user identifiers remain unauthenticated and owner keys percent-encode delimiters."""
    assert identity.is_authenticated is expected_auth
    assert identity.owner_key() == expected_owner


def test_sanitize_user_snapshot_strips_dunder_keys() -> None:
    """User snapshot sanitization removes private double-underscore keys."""
    cleaned = sanitize_user_snapshot({"id": "u1", "__class__": "bad", "__dict__": {}, "role": "admin"})
    assert cleaned == {"id": "u1", "role": "admin"}


@pytest.mark.parametrize("bad_roles", [None, "admin", b"admin", 123, {"a": 1}])
def test_agent_context_from_headers_handles_non_iterable_and_string_roles(bad_roles: Any) -> None:
    """Non-iterable, string, bytes, and mapping roles/scopes are coerced safely without character splitting."""
    user = {"id": "u1", "roles": bad_roles, "scopes": bad_roles}
    ctx = AgentContext.from_headers({}, user=user)
    if bad_roles == "admin":
        assert ctx.identity.roles == ("admin",)
        assert ctx.identity.scopes == ("admin",)
    else:
        assert ctx.identity.roles == ()
        assert ctx.identity.scopes == ()


@pytest.mark.parametrize(
    "kwargs",
    [
        {"max_steps": True},
        {"max_steps": 0},
        {"max_tool_calls": False},
        {"max_input_tokens": -1},
        {"max_output_tokens": 0},
        {"timeout_seconds": float("nan")},
        {"timeout_seconds": float("inf")},
        {"timeout_seconds": 0.0},
        {"timeout_seconds": True},
    ],
)
def test_turn_budget_rejects_bool_non_finite_and_non_positive(kwargs: dict[str, Any]) -> None:
    """TurnBudget validates positive non-boolean integers and positive finite timeout_seconds."""
    with pytest.raises(ValueError):
        TurnBudget(**kwargs)


@pytest.mark.parametrize(
    ("rate", "capacity"),
    [
        (True, 1.0),
        (float("nan"), 1.0),
        (-1.0, 1.0),
        (1.0, False),
        (1.0, 0.0),
        (1.0, float("inf")),
    ],
)
def test_token_bucket_guard_rejects_invalid_limits(rate: Any, capacity: Any) -> None:
    """TokenBucketGuard rejects booleans, non-finite numbers, negative rate, and non-positive capacity."""
    with pytest.raises(ValueError):
        TokenBucketGuard(rate_per_second=rate, capacity=capacity)


@pytest.mark.anyio
async def test_tool_resolved_dependencies_separation_and_collision_rejection() -> None:
    """Trusted resolved_dependencies bind cleanly while colliding caller arguments fail fast."""

    def greet(name: str, db: Any, context: AgentContext) -> str:
        return f"{name}:{db}:{context.identity.user_id}"

    tool_obj = schema_mod.Tool(greet, name="greet", description="Greet with DI")
    ctx = AgentContext(CallerIdentity(user_id="alice"))
    result = await tool_obj.invoke({"name": "world"}, context=ctx, resolved_dependencies={"db": "pg"})
    assert result == "world:pg:alice"

    with pytest.raises(schema_mod.ToolArgumentError):
        await tool_obj.invoke({"name": "world", "db": "spoofed"}, context=ctx, resolved_dependencies={"db": "pg"})

    with pytest.raises(schema_mod.ToolArgumentError):
        await tool_obj.invoke({"name": "world", "context": ctx}, context=ctx, resolved_dependencies={"db": "pg"})


@pytest.mark.anyio
async def test_execute_tool_calls_sanitizes_unexpected_exceptions() -> None:
    """Unexpected exceptions from tools return generic text while preserving ToolArgumentError."""

    def boom(x: str) -> str:
        raise RuntimeError(f"secret internal path /etc/shadow {x}")

    tool_obj = schema_mod.Tool(boom, name="boom", description="Raises RuntimeError")
    call = schema_mod.ToolCall(id="c1", name="boom", arguments={"x": "tok"})
    results = await schema_mod.execute_tool_calls({"boom": tool_obj}, [call])
    assert len(results) == 1
    assert results[0].is_error is True
    assert results[0].error == "Tool execution failed"
    assert "/etc/shadow" not in (results[0].error or "")
