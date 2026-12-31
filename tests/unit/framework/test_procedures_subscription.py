"""Unit tests for @subscription procedure streaming SSE mounting and HubStreamBroker replay."""

from collections.abc import AsyncIterator, Iterator
from typing import Any

import pytest

from tests.unit.agent._sse import HubCapture, python_stream
from vertebra._vertebra import Request, TopicSubscription
from vertebra.agent.core.sse import SseFrame
from vertebra.framework.app import Vertebra
from vertebra.framework.realtime.streams import HubStreamBroker
from vertebra.framework.routing.procedures import subscription
from vertebra.server.routing.paths import make_handler_id


@pytest.mark.parametrize("method", ["GET", "POST"])
async def test_subscription_procedure_mounts_streaming_sse_on_get_and_post(method: str) -> None:
    """@subscription procedures mount on GET and POST and return a streaming text/event-stream tuple."""
    app = Vertebra()

    @subscription(name="ticks")
    async def ticks() -> AsyncIterator[dict[str, Any]]:
        yield {"n": 1}
        yield {"n": 2}

    app.register(ticks)
    handler = app._handlers[make_handler_id(method, "/_rpc/ticks")]
    request = Request.from_parts(method, "/_rpc/ticks", b"")
    status, headers, body = await handler(request)

    assert status == 200
    header_map = {k.lower(): v for k, v in headers}
    assert header_map[b"content-type"] == b"text/event-stream; charset=utf-8"
    assert header_map[b"cache-control"] == b"no-cache"
    chunks = [chunk async for chunk in python_stream(body)]
    assert chunks == [
        b'id: 1\ndata: {"n":1}\n\n',
        b'id: 2\ndata: {"n":2}\n\n',
    ]


async def test_subscription_procedure_supports_sync_iterables_and_sse_frames() -> None:
    """@subscription procedures stream synchronous iterables and pre-encoded SseFrame values."""
    app = Vertebra()

    @subscription(name="sync_ticks")
    def sync_ticks() -> Iterator[SseFrame]:
        yield SseFrame(id="a1", event="tick", data=b"one")
        yield SseFrame(id="a2", event="tick", data=b"two")

    app.register(sync_ticks)
    handler = app._handlers[make_handler_id("GET", "/_rpc/sync_ticks")]
    status, _headers, body = await handler(Request.from_parts("GET", "/_rpc/sync_ticks", b""))
    assert status == 200
    chunks = [chunk async for chunk in python_stream(body)]
    assert chunks == [
        b"id: a1\nevent: tick\ndata: one\n\n",
        b"id: a2\nevent: tick\ndata: two\n\n",
    ]


async def test_subscription_procedure_uses_hub_stream_broker_and_last_event_id_replay() -> None:
    """@subscription procedures bound to a HubStreamBroker honor Last-Event-ID and lastEventId query cursors."""
    with HubCapture():
        broker = HubStreamBroker(namespace="rpc")
        app = Vertebra()

        @subscription(name="feed", broker=broker, topic="global")
        async def feed() -> None:
            return None

        app.register(feed)
        handler = app._handlers[make_handler_id("GET", "/_rpc/feed")]

        header_req = Request.from_parts("GET", "/_rpc/feed", b"", headers=[("last-event-id", "e7")])
        status, _headers, body = await handler(header_req)
        assert status == 200
        assert isinstance(body, TopicSubscription)
        assert (body.topic, body.replay, body.cursor) == ("rpc:global", "cursor", "e7")

        query_req = Request.from_parts("GET", "/_rpc/feed?lastEventId=e9", b"")
        status_q, _headers_q, body_q = await handler(query_req)
        assert status_q == 200
        assert isinstance(body_q, TopicSubscription)
        assert (body_q.topic, body_q.replay, body_q.cursor) == ("rpc:global", "cursor", "e9")


async def test_subscription_procedure_supports_callable_topic_resolver() -> None:
    """@subscription resolves callable topic resolvers per request when attaching a broker."""
    with HubCapture():
        broker = HubStreamBroker(namespace="rpc")
        app = Vertebra()

        @subscription(name="room_feed", broker=broker, topic=lambda req: req.headers.get("x-room") or "default")
        async def room_feed() -> None:
            return None

        app.register(room_feed)
        handler = app._handlers[make_handler_id("GET", "/_rpc/room_feed")]

        req = Request.from_parts("GET", "/_rpc/room_feed", b"", headers=[("x-room", "alpha")])
        status, _headers, body = await handler(req)
        assert status == 200
        assert isinstance(body, TopicSubscription)
        assert body.topic == "rpc:alpha"
