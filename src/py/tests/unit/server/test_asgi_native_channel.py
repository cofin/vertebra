import asyncio
import gc
import weakref

import pytest

from vertebra._vertebra import AsgiStreamChannel, EmptyAwaitable, ReadyAwaitable, encode_sse_message


async def test_ready_messages_need_no_future() -> None:
    channel = AsgiStreamChannel()
    assert channel.maxsize == 256
    event = {"type": "http.request"}
    for push, pop in ((channel.push_inbound, channel.receive), (channel.send, channel.pop_outbound)):
        sent = push(event)
        assert isinstance(sent, EmptyAwaitable)
        await sent
        result = pop()
        assert isinstance(result, ReadyAwaitable)
        assert await result is event


async def test_hysteresis_and_cancelled_writer() -> None:
    channel = AsgiStreamChannel(3, high_watermark=2, low_watermark=1)
    for index in range(3):
        await channel.send({"index": index})
    assert (channel.outbound_size, channel.is_send_paused) == (3, True)
    resumed = asyncio.ensure_future(channel.wait_until_send_resumed())
    cancelled = asyncio.ensure_future(channel.send({"index": -1}))
    writer = asyncio.ensure_future(channel.send({"index": 3}))
    assert cancelled.cancel()
    assert not writer.done()
    for index in range(2):
        assert await channel.pop_outbound() == {"index": index}
    assert writer.done()
    assert channel.outbound_size == 2
    assert not resumed.done()
    assert await channel.pop_outbound() == {"index": 2}
    await resumed
    assert not channel.is_send_paused
    assert await channel.pop_outbound() == {"index": 3}


async def test_disconnect_and_inbound_backpressure() -> None:
    channel = AsgiStreamChannel(0)
    assert channel.maxsize == 1
    channel.push_inbound_nowait({"index": 0})
    with pytest.raises(asyncio.QueueFull):
        channel.push_inbound_nowait({"index": 1})
    writer = asyncio.ensure_future(channel.push_inbound({"index": 2}))
    channel.close_inbound()
    with pytest.raises(ConnectionResetError):
        await writer
    assert channel.closed
    assert await channel.receive() == {"index": 0}
    assert await channel.receive() == {"type": "http.disconnect"}


async def test_disconnect_wakes_all_live_readers() -> None:
    channel = AsgiStreamChannel()
    cancelled, first, second = (asyncio.ensure_future(channel.receive()) for _ in range(3))
    assert cancelled.cancel()
    channel.close_inbound()
    assert await first == await second == {"type": "http.disconnect"}


def test_sse_encoding() -> None:
    assert encode_sse_message({}) == b""
    assert (
        encode_sse_message(
            {"comment": "c\nd", "id": "i\0d\r", "event": "e\nv", "retry": 0, "data": "a\r\nb\rc\u2028d\n"}
        )
        == b": c\r\n: d\r\nid: id\r\nevent: ev\r\nretry: 0\r\ndata: a\r\ndata: b\r\ndata: c\xe2\x80\xa8d\r\ndata: \r\n\r\n"
    )
    assert encode_sse_message({"event": "ping", "id": "1"}) == b"id: 1\r\nevent: ping\r\n\r\n"
    assert encode_sse_message({"data": None, "event": "ping", "id": "1"}) == b"id: 1\r\nevent: ping\r\n\r\n"


@pytest.mark.parametrize("inbound", [True, False])
async def test_cancel_after_reader_wakeup_preserves_event(inbound: bool) -> None:
    """The next reader gets the item when cancellation wins the scheduling race."""
    channel = AsgiStreamChannel(maxsize=1)
    pop = channel.receive if inbound else channel.pop_outbound
    push = channel.push_inbound if inbound else channel.send
    first = asyncio.ensure_future(pop())
    second = asyncio.ensure_future(pop())
    await asyncio.sleep(0)
    message = {"type": "http.request", "body": b"payload"}
    await push(message)
    assert first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
    assert await asyncio.wait_for(second, 2) is message
    assert channel.inbound_size == channel.outbound_size == 0


async def test_dropped_reader_releases_waiter_without_a_producer() -> None:
    """An idle channel must release abandoned waiter futures even when no further data arrives."""
    channel = AsgiStreamChannel()
    reader = channel.receive().__await__()
    signal = next(reader)
    ref = weakref.ref(signal)
    signal.cancel()
    del signal, reader
    gc.collect()
    assert ref() is None
    await channel.push_inbound({"body": b"later"})
    assert await channel.receive() == {"body": b"later"}


async def test_channel_releases_cycles_through_pending_payloads() -> None:
    """A queued event can hold Python objects that refer back to the channel."""

    class Token:
        pass

    channel = AsgiStreamChannel()
    token = Token()
    ref = weakref.ref(token)
    await channel.send({"token": token, "channel": channel})
    del token, channel
    gc.collect()
    assert ref() is None
