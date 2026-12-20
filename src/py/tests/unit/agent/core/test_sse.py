"""Unit tests for agent core SSE framing, replay buffers, and in-memory stream broker."""

import asyncio
import contextlib
import threading
from typing import Any, cast

import pytest

from tests._support.http import drain_stream, run_threads, take_stream
from vertebra.agent.core.sse import (
    SseAttachStream,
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
from vertebra.utils.concurrency import MemorySendStream, WouldBlock
from vertebra.utils.serializers import decode_json, encode_json_bytes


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
        except WouldBlock:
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


def _drain_queue(recv_stream: Any) -> list[SseFrame]:
    """Return every frame already queued on a broker receive stream."""
    frames: list[SseFrame] = []
    while True:
        try:
            frames.append(recv_stream.receive_nowait())
        except WouldBlock:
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


async def test_sse_follow_delivers_every_frame_to_a_slow_subscriber() -> None:
    """A follower that reads nothing while 1000 frames are published still receives all of them."""
    broker = SseStreamBroker(replay_capacity=1024)
    async with broker.follow("s") as subscription:
        assert isinstance(subscription, SseSubscription)
        assert subscription.session_id == "s"
        assert broker.active_stream_ids() == ("s",)
        published = [broker.publish("s", SseFrame(id=str(n), data=b"x")) for n in range(1000)]
        assert all(published)

        frames = await take_stream(subscription, 1000)
        assert [f.id for f in frames] == [str(n) for n in range(1000)]

        broker.publish("s", SseFrame(id="1000", data=b"x"))
        assert [f.id for f in await take_stream(subscription, 1)] == ["1000"]
    assert broker.active_stream_ids() == ()
    assert broker.publish("s", SseFrame(id="1001", data=b"x")) is False


async def test_sse_follow_resumes_after_cursor_without_slot_limit() -> None:
    """Resuming from the first of 499 retained frames yields the other 498 in order."""
    broker = SseStreamBroker(replay_capacity=1024)
    for n in range(499):
        broker.publish("s", SseFrame(id=str(n), data=b"x"))

    async with broker.follow("s", "0") as subscription:
        frames = await take_stream(subscription, 498)
    assert [f.id for f in frames] == [str(n) for n in range(1, 499)]


@pytest.mark.parametrize("cursor", ["never-published", "1", ""], ids=["unknown", "evicted", "start-after-eviction"])
async def test_sse_follow_raises_gap_for_unknown_and_evicted_cursor(cursor: str) -> None:
    """A cursor the retained window cannot honor raises a typed gap error and closes the subscription."""
    broker = SseStreamBroker(replay_capacity=4)
    for n in range(1, 7):
        broker.publish("s", SseFrame(id=str(n), data=b"x"))

    subscription = broker.follow("s", cursor)
    with pytest.raises(SseReplayGapError) as exc_info:
        await take_stream(subscription, 1)
    assert exc_info.value.session_id == "s"
    assert exc_info.value.last_event_id == cursor
    with pytest.raises(StopAsyncIteration):
        await anext(subscription)
    assert broker.active_stream_ids() == ()
    await subscription.aclose()


async def test_sse_follow_raises_gap_when_subscriber_falls_behind() -> None:
    """A follower overtaken by eviction gets the gap error instead of a silent skip."""
    broker = SseStreamBroker(replay_capacity=4)
    subscription = broker.follow("s")
    broker.publish("s", SseFrame(id="first", data=b"x"))
    assert [f.id for f in await take_stream(subscription, 1)] == ["first"]

    for n in range(10):
        broker.publish("s", SseFrame(id=str(n), data=b"x"))

    with pytest.raises(SseReplayGapError) as exc_info:
        await take_stream(subscription, 1)
    assert (exc_info.value.session_id, exc_info.value.last_event_id) == ("s", "first")
    assert broker.active_stream_ids() == ()


async def test_sse_follow_live_only_when_cursor_is_none() -> None:
    """Without a cursor a follower starts at the log head, and ``""`` starts at the oldest retained frame."""
    broker = SseStreamBroker(replay_capacity=16)
    for n in range(3):
        broker.publish("s", SseFrame(id=str(n), data=b"x"))

    live = broker.follow("s")
    from_start = broker.follow("s", "")
    broker.publish("s", SseFrame(id="3", data=b"x"))

    assert [f.id for f in await take_stream(live, 1)] == ["3"]
    assert [f.id for f in await take_stream(from_start, 4)] == ["0", "1", "2", "3"]
    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0.02):
            await anext(live)
    broker.publish("s", SseFrame(id="4", data=b"x"))
    assert [f.id for f in await take_stream(live, 1)] == ["4"]
    await live.aclose()
    await from_start.aclose()
    await from_start.aclose()
    assert broker.active_stream_ids() == ()


async def test_sse_follow_ends_after_disconnect_and_close_session() -> None:
    """``disconnect`` lets a follower drain its unread frames, and ``close_session`` stops it at once."""
    broker = SseStreamBroker(replay_capacity=16)

    drained = broker.follow("s")
    broker.publish("s", SseFrame(id="1", data=b"x"))
    broker.publish("s", SseFrame(id="2", data=b"x"))
    broker.disconnect("s")
    assert broker.active_stream_ids() == ()
    assert [f.id for f in await take_stream(drained, 2)] == ["1", "2"]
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


async def test_sse_open_stream_emits_resync_then_continues() -> None:
    """A byte stream whose cursor was evicted sends one resync frame and continues from the oldest frame."""
    broker = SseStreamBroker(replay_capacity=4)
    for n in range(1, 7):
        broker.publish("s", SseFrame(id=str(n), data=b"x"))
    resync = b'event: resync\ndata: {"reason":"replay_window_exceeded"}\n\n'

    stream = broker.open_stream("s", last_event_id="1", heartbeat_seconds=1.0)
    chunks = await take_stream(stream, 5)
    assert chunks[0] == resync
    assert chunks[1:] == [b"id: %d\ndata: x\n\n" % n for n in range(3, 7)]

    for n in range(7, 17):
        broker.publish("s", SseFrame(id=str(n), data=b"x"))
    chunks = await take_stream(stream, 5)
    assert chunks[0] == resync
    assert chunks[1:] == [b"id: %d\ndata: x\n\n" % n for n in range(13, 17)]

    broker.disconnect("s")
    with pytest.raises(StopAsyncIteration):
        await anext(stream)
    assert broker.owner_stream_count() == 0


async def test_sse_open_stream_exposes_cursor_attributes() -> None:
    """A byte stream reports its session, owner, and opening cursor and releases its owner slot once."""
    broker = SseStreamBroker(replay_capacity=8)
    broker.publish("s", SseFrame(id="e1", data=b"x"))
    broker.publish("s", SseFrame(id="e2", data=b"y"))

    stream = broker.open_stream("s", owner_id="owner-a", last_event_id="e1", heartbeat_seconds=1.0)
    assert isinstance(stream, SseByteStream)
    assert (stream.session_id, stream.owner_id, stream.last_event_id) == ("s", "owner-a", "e1")
    assert broker.owner_stream_count("owner-a") == 1
    assert await take_stream(stream, 1) == [b"id: e2\ndata: y\n\n"]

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
        frames = [first, *await take_stream(subscription, 499)]
        publisher.join(5)

    assert [f.id for f in frames] == [str(n) for n in range(500)]
    assert set_threads
    assert set(set_threads) == {loop_thread}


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
            frames = [first, *await take_stream(subscription, 299)]
            await asyncio.wrap_future(published)
    finally:
        other.call_soon_threadsafe(other.stop)
        runner.join(5)
        other.close()

    assert [f.id for f in frames] == [str(n) for n in range(300)]


async def test_sse_queue_subscriber_delivery_runs_on_owner_loop(monkeypatch: pytest.MonkeyPatch) -> None:
    """Queue frames published from a thread are enqueued on the subscriber's loop, never on the publisher thread."""
    broker = SseStreamBroker(replay_capacity=64)
    send_threads: list[int] = []
    original_send = MemorySendStream.send_nowait

    def recording_send(stream: MemorySendStream[SseFrame], item: SseFrame) -> None:
        send_threads.append(threading.get_ident())
        original_send(stream, item)

    monkeypatch.setattr(MemorySendStream, "send_nowait", recording_send)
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

    run_threads(publish_batch, 8)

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

    run_threads(open_one, 32)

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

    run_threads(allocate, 8)

    assert len({event_id for batch in batches for event_id in batch}) == 80_000


@pytest.mark.parametrize("prefix", ["", "a\nb", "a\rb", "a\x00b"], ids=["empty", "lf", "cr", "nul"])
def test_sse_event_id_sequence_rejects_invalid_prefix(prefix: str) -> None:
    """A prefix that is empty or would break the ``id:`` line is rejected at construction."""
    with pytest.raises(ValueError, match="prefix"):
        SseEventIdSequence(prefix)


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


def _attach_stream(broker: SseStreamBroker, *args: Any, **kwargs: Any) -> SseAttachStream:
    """Attach to an in-memory broker and verify it returns an ``SseAttachStream``."""
    stream = broker.attach(*args, **kwargs)
    assert isinstance(stream, SseAttachStream)
    return stream


async def test_attach_yields_prelude_replay_then_live() -> None:
    """``attach`` sends the prelude, the retained replay, then live frames."""
    broker = SseStreamBroker()
    broker.open_topic("s")
    broker.publish("s", SseFrame(id="1", data=b"old"))
    stream = _attach_stream(broker, "s", replay="retained", prelude=[SseFrame(data=b"hello")])
    broker.publish("s", SseFrame(id="2", data=b"new"))
    assert await take_stream(stream, 3) == [b"data: hello\n\n", b"id: 1\ndata: old\n\n", b"id: 2\ndata: new\n\n"]
    await stream.aclose()


@pytest.mark.parametrize(("replay", "cursor"), [("cursor", "evicted"), ("cursor", "1"), ("retained", "")])
async def test_attach_outside_window_yields_exceeded_frame_and_stops(replay: Any, cursor: str) -> None:
    """A cursor or retained start outside the window yields the exceeded frame and ends."""
    broker = SseStreamBroker(replay_capacity=2)
    for n in range(1, 5):
        broker.publish("s", SseFrame(id=str(n), data=b"x"))
    exceeded = SseFrame(event="gone", data=b"{}")
    stream = _attach_stream(broker, "s", replay=replay, cursor=cursor, exceeded_frame=exceeded)
    assert await drain_stream(stream) == [exceeded.encode()]


async def test_attach_envelope_wraps_each_event() -> None:
    """The envelope wraps replayed and live data; the prelude passes through unchanged."""
    broker = SseStreamBroker()
    broker.publish("s", SseFrame(id="1", data=b'{"a":1}'))
    stream = _attach_stream(broker, "s", replay="retained", prelude=[SseFrame(data=b"p")], envelope=(b"[", b"]"))
    broker.publish("s", SseFrame(id="2", data=b"line1\nline2"))
    assert await take_stream(stream, 3) == [
        b"data: p\n\n",
        b'id: 1\ndata: [{"a":1}]\n\n',
        b"id: 2\ndata: [line1\ndata: line2]\n\n",
    ]
    await stream.aclose()


async def test_terminal_publish_ends_stream_and_keeps_replay() -> None:
    """A terminal frame ends live readers; a later attach replays it and ends; a cursor at it ends at once."""
    broker = SseStreamBroker()
    live = _attach_stream(broker, "s")
    broker.publish("s", SseFrame(id="1", data=b"a"))
    broker.publish("s", SseFrame(id="2", data=b"done"), terminal=True)
    assert await drain_stream(live) == [b"id: 1\ndata: a\n\n", b"id: 2\ndata: done\n\n"]
    assert await drain_stream(_attach_stream(broker, "s", replay="retained")) == [
        b"id: 1\ndata: a\n\n",
        b"id: 2\ndata: done\n\n",
    ]
    assert await drain_stream(_attach_stream(broker, "s", replay="cursor", cursor="2")) == []


async def test_pause_publish_ends_only_end_on_pause_iterators() -> None:
    """A pause frame ends iterators attached with ``end_on_pause`` and leaves the others open."""
    broker = SseStreamBroker()
    pausing = _attach_stream(broker, "s", end_on_pause=True)
    steady = _attach_stream(broker, "s")
    broker.publish("s", SseFrame(id="1", data=b"input-required"), pause=True)
    broker.publish("s", SseFrame(id="2", data=b"more"))
    assert await drain_stream(pausing) == [b"id: 1\ndata: input-required\n\n"]
    assert await take_stream(steady, 2) == [b"id: 1\ndata: input-required\n\n", b"id: 2\ndata: more\n\n"]
    await steady.aclose()


async def test_attach_owner_limit_raises_stream_limit_error() -> None:
    """The Python transport refuses an attach over the owner limit and frees the slot on close."""
    broker = SseStreamBroker()
    first = _attach_stream(broker, "s", owner_id="o", max_streams_per_owner=1, rejection=(503, b"{}"))
    with pytest.raises(StreamLimitExceededError):
        broker.attach("t", owner_id="o", max_streams_per_owner=1)
    await first.aclose()
    second = _attach_stream(broker, "t", owner_id="o", max_streams_per_owner=1)
    assert broker.owner_stream_count("o") == 1
    await second.aclose()


async def test_attach_on_detach_runs_once_and_evicts() -> None:
    """``on_detach`` runs once when the iterator closes, and ``evict_on_detach`` drops the stream's buffer."""
    broker = SseStreamBroker()
    detached: list[str] = []
    stream = _attach_stream(broker, "s", on_detach=detached.append, evict_on_detach=True)
    broker.publish("s", SseFrame(id="1", data=b"x"))
    await take_stream(stream, 1)
    await stream.aclose()
    await stream.aclose()
    assert detached == ["s"]
    assert broker.replay_after_checked("s", "") == []


def test_sse_frame_encode_emits_single_id_line_with_event_and_retry() -> None:
    """SseFrame.encode emits exactly one id line when custom event or retry_ms is set."""
    encoded = SseFrame(id="1", event="custom", retry_ms=500, data="payload").encode()
    assert encoded == b"id: 1\nevent: custom\nretry: 500\ndata: payload\n\n"
    assert encoded.count(b"id: 1\n") == 1
