"""Verify pinned MCP Events polling and push delivery through direct and HTTP/SSE dispatch."""

import asyncio
from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import pytest

from tests.unit.agent._sse import generator_stream, python_stream
from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.agent.core.jsonrpc import JSONRPCException
from vertebra.agent.mcp.client import MCPClient, MCPStreamableHttpClient
from vertebra.agent.mcp.events import (
    MCP_EVENTS_EXTENSION,
    EventOccurrence,
    EventPoll,
    EventsBinding,
    EventType,
    MemoryEventSource,
)
from vertebra.agent.mcp.models import MCP_PROTOCOL_VERSION, MCPConfig, MCPHttpRequest
from vertebra.agent.mcp.protocol import MCP_HTTP_ACCEPT, stateless_request_meta
from vertebra.agent.mcp.service import MCPCore
from vertebra.utils.serializers import decode_json, encode_json_bytes

ALICE = AgentContext(CallerIdentity(tenant_id="one", user_id="a"))
BOB = AgentContext(CallerIdentity(tenant_id="one", user_id="b"))
NOTICE = "workflow.finished"


class _PollOnlyEventSource:
    """Custom EventSource implementing only poll without push subscription support."""

    def __init__(self) -> None:
        self.events: list[EventOccurrence] = []

    async def poll(
        self,
        arguments: Mapping[str, Any],
        context: AgentContext,
        *,
        position: str | None,
        max_events: int,
        max_age_ms: int | None,
    ) -> EventPoll:
        del arguments, context, max_age_ms
        start = int(position) if position is not None else len(self.events)
        batch = tuple(self.events[start : start + max_events])
        return EventPoll(
            events=batch,
            position=str(start + len(batch)),
            next_poll_ms=500,
            has_more=start + len(batch) < len(self.events),
        )


def _stateless_request(
    method: str,
    params: dict[str, Any],
    *,
    context: AgentContext = ALICE,
    opted_in: bool = True,
    route_name: str | None = None,
    parameter_headers: dict[str, str] | None = None,
    req_id: str | int = "events-test",
) -> MCPHttpRequest:
    capabilities: dict[str, Any] = {"extensions": {MCP_EVENTS_EXTENSION: {}}} if opted_in else {}
    headers = {"Accept": MCP_HTTP_ACCEPT, "MCP-Protocol-Version": MCP_PROTOCOL_VERSION, "Mcp-Method": method}
    if "name" in params:
        headers["Mcp-Name"] = route_name if route_name is not None else params["name"]
    headers.update(parameter_headers or {})
    return MCPHttpRequest(
        context=context,
        headers=headers,
        body=encode_json_bytes(
            {
                "jsonrpc": "2.0",
                "id": req_id,
                "method": method,
                "params": {**params, "_meta": stateless_request_meta(capabilities=capabilities)},
            }
        ),
    )


async def request(
    core: MCPCore,
    method: str,
    params: dict[str, Any],
    *,
    context: AgentContext = ALICE,
    opted_in: bool = True,
    route_name: str | None = None,
    parameter_headers: dict[str, str] | None = None,
) -> tuple[int, dict[str, Any]]:
    """Send a stateless request with optional Events negotiation and routing override."""
    response = await core.handle(
        _stateless_request(
            method,
            params,
            context=context,
            opted_in=opted_in,
            route_name=route_name,
            parameter_headers=parameter_headers,
        )
    )
    return response.status, decode_json(response.body)


def _decode_sse_frame(raw: bytes) -> dict[str, Any]:
    lines = [line for line in raw.decode("utf-8").splitlines() if line.startswith("data: ")]
    assert lines, f"Expected SSE data frame, got {raw!r}"
    return cast("dict[str, Any]", decode_json("\n".join(line.removeprefix("data: ") for line in lines).encode("utf-8")))


async def _next_sse_json(stream: Any) -> dict[str, Any]:
    async with asyncio.timeout(2.0):
        while True:
            raw = await anext(stream)
            if raw.startswith(b":"):
                continue
            return _decode_sse_frame(raw)


def occurrence(event_id: str, *, old: bool = False) -> EventOccurrence:
    """Create a timezone-aware event occurrence for tests."""
    timestamp = datetime.now(UTC) - timedelta(minutes=5 if old else 0)
    return EventOccurrence(event_id=event_id, timestamp=timestamp, data={"run": event_id})


async def test_discovery_poll_capability_and_source_authorization() -> None:
    """Verify events/list delivery advertisement, capability enforcement, and authorization."""
    core = MCPCore(MCPConfig())
    _, absent = await request(core, "events/list", {})
    assert absent["error"]["code"] == -32601
    source = MemoryEventSource()
    poll_only_name = "poll.only"
    poll_only_source = _PollOnlyEventSource()
    descriptor = EventType(name=NOTICE, payload_schema={"type": "object", "required": ["run"]})
    core.register_binding(
        EventsBinding(
            {
                NOTICE: (descriptor, source),
                poll_only_name: (EventType(name=poll_only_name), poll_only_source),
            },
            authorize=lambda name, args, context: name in (NOTICE, poll_only_name) and context.identity.user_id == "a",
        ).binding()
    )
    _, discovery = await request(core, "server/discover", {})
    assert discovery["result"]["capabilities"]["extensions"][MCP_EVENTS_EXTENSION] == {}
    status, incompatible = await request(core, "events/list", {}, opted_in=False)
    assert status == 400 and incompatible["error"]["code"] == -32021
    _, listing = await request(core, "events/list", {})
    assert listing["result"]["events"] == [
        {
            "name": poll_only_name,
            "inputSchema": {"type": "object"},
            "payloadSchema": {"type": "object"},
            "delivery": ["poll"],
        },
        {
            "name": NOTICE,
            "inputSchema": {"type": "object"},
            "payloadSchema": {"type": "object", "required": ["run"]},
            "delivery": ["poll", "push"],
        },
    ]
    _, inaccessible = await request(core, "events/list", {}, context=BOB)
    assert inaccessible["result"]["events"] == []
    _, denied = await request(core, "events/poll", {"name": NOTICE}, context=BOB)
    assert denied["error"]["code"] == -32024
    _, unknown = await request(core, "events/poll", {"name": "missing"})
    assert unknown["error"] == {"code": -32023, "message": "Unknown event type", "data": {"kind": "event"}}
    status, wrong_header = await request(core, "events/poll", {"name": NOTICE}, route_name="missing")
    assert status == 400 and wrong_header["error"]["code"] == -32020
    _, poll_only_rejected = await request(core, "events/stream", {"name": poll_only_name})
    assert poll_only_rejected["error"]["code"] == -32602
    await core.aclose()

    poll_only_core = MCPCore(MCPConfig())
    poll_only_core.register_binding(
        EventsBinding(
            {poll_only_name: (EventType(name=poll_only_name), poll_only_source)}, authorize=lambda *_: True
        ).binding()
    )
    _, only_listing = await request(poll_only_core, "events/list", {})
    assert only_listing["result"]["events"][0]["delivery"] == ["poll"]
    _, unimplemented = await request(poll_only_core, "events/stream", {"name": poll_only_name})
    assert unimplemented["error"]["code"] == -32601
    await poll_only_core.aclose()


async def test_poll_replay_scoping_duplicate_events_and_retention_gap() -> None:
    """Verify poll cursor replay, deduplication, caller scoping, maxAgeMs, and revocation."""
    core = MCPCore(MCPConfig())
    source = MemoryEventSource(capacity=3, next_poll_ms=2500)
    another = "workflow.accepted"
    allowed = True

    def authorize(name: str, arguments: Any, context: AgentContext) -> bool:
        return allowed and context.identity.is_authenticated

    core.register_binding(
        EventsBinding(
            {NOTICE: (EventType(name=NOTICE), source), another: (EventType(name=another), MemoryEventSource())},
            authorize=authorize,
        ).binding()
    )
    source.publish(occurrence("previous"))
    _, response = await request(core, "events/poll", {"name": NOTICE})
    bootstrap = response["result"]
    assert bootstrap["events"] == [] and bootstrap["hasMore"] is False and bootstrap["truncated"] is False
    assert bootstrap["nextPollMs"] == 2500
    cursor = bootstrap["cursor"]
    with ThreadPoolExecutor(max_workers=4) as executor:
        results = list(executor.map(source.publish, [occurrence("one")] * 10))
    assert results.count(True) == 1
    source.publish(occurrence("two"))
    _, response = await request(core, "events/poll", {"name": NOTICE, "cursor": cursor, "maxEvents": 1})
    first = response["result"]
    assert len(first["events"]) == 1
    assert first["events"][0] == {
        "eventId": "one",
        "name": NOTICE,
        "timestamp": first["events"][0]["timestamp"],
        "data": {"run": "one"},
    }
    assert datetime.fromisoformat(first["events"][0]["timestamp"]).tzinfo is not None
    assert first["hasMore"] and not first["truncated"]
    _, response = await request(core, "events/poll", {"name": NOTICE, "cursor": first["cursor"]})
    assert [entry["eventId"] for entry in response["result"]["events"]] == ["two"]
    for context, params in (
        (BOB, {"name": NOTICE}),
        (ALICE, {"name": another}),
        (ALICE, {"name": NOTICE, "arguments": {"region": "west"}}),
    ):
        _, rejected = await request(core, "events/poll", {**params, "cursor": cursor}, context=context)
        assert rejected["error"]["code"] == -32602

    source.publish(occurrence("three", old=True))
    source.publish(occurrence("four"))
    source.publish(occurrence("five"))
    _, response = await request(core, "events/poll", {"name": NOTICE, "cursor": cursor, "maxAgeMs": 60000})
    gap = response["result"]
    assert [entry["eventId"] for entry in gap["events"]] == ["four", "five"]
    assert gap["truncated"] and not gap["hasMore"]
    allowed = False
    _, revoked = await request(core, "events/poll", {"name": NOTICE, "cursor": gap["cursor"]})
    assert revoked["error"]["code"] == -32024
    await core.aclose()


async def test_events_validate_annotated_routing_headers_and_filter_delivery() -> None:
    """Verify x-mcp-header validation and matcher filtering on both poll and push streams."""
    core = MCPCore(MCPConfig())
    source = MemoryEventSource(matches=lambda event, arguments, _: event.data["region"] == arguments.get("region"))
    event = EventType(
        name=NOTICE,
        input_schema={"type": "object", "properties": {"region": {"type": "string", "x-mcp-header": "Region"}}},
    )
    core.register_binding(EventsBinding({NOTICE: (event, source)}, authorize=lambda *_: True).binding())
    params = {"name": NOTICE, "arguments": {"region": "west"}}
    status, mismatch = await request(core, "events/poll", params, parameter_headers={"Mcp-Param-Region": "east"})
    assert status == 400 and mismatch["error"]["code"] == -32020
    status_stream, mismatch_stream = await request(
        core, "events/stream", params, parameter_headers={"Mcp-Param-Region": "east"}
    )
    assert status_stream == 400 and mismatch_stream["error"]["code"] == -32020

    headers = {"Mcp-Param-Region": "west"}
    _, bootstrap = await request(core, "events/poll", params, parameter_headers=headers)
    stream_resp = await core.handle(_stateless_request("events/stream", params, parameter_headers=headers))
    assert stream_resp.status == 200
    stream = generator_stream(stream_resp.stream)

    source.publish(EventOccurrence(event_id="1", timestamp=datetime.now(UTC), data={"region": "east"}))
    source.publish(EventOccurrence(event_id="2", timestamp=datetime.now(UTC), data={"region": "west"}))

    pushed = await _next_sse_json(stream)
    assert pushed["method"] == "notifications/events/event"
    assert pushed["params"]["eventId"] == "2"
    assert pushed["params"]["data"] == {"region": "west"}
    await stream.aclose()

    _, polled = await request(
        core, "events/poll", {**params, "cursor": bootstrap["result"]["cursor"]}, parameter_headers=headers
    )
    assert [entry["eventId"] for entry in polled["result"]["events"]] == ["2"]
    await core.aclose()


def _scoped_core() -> MCPCore:
    core = MCPCore(MCPConfig())
    core.register_binding(
        EventsBinding(
            {
                NOTICE: (
                    EventType(name=NOTICE, input_schema={"type": "object"}),
                    MemoryEventSource(matches=lambda *_: True),
                )
            },
            authorize=lambda name, args, context: True,
        ).binding()
    )
    return core


@pytest.mark.parametrize(
    ("issued", "presented", "context", "accepted"),
    [
        ({"a": 1, "b": {"x": 1, "y": 2}}, {"b": {"y": 2, "x": 1}, "a": 1}, ALICE, True),
        ({"region": "ouest-é"}, {"region": "ouest-é"}, ALICE, True),
        ({"a": 1}, {"a": 1}, AgentContext(CallerIdentity(tenant_id="two", user_id="a")), False),
        ({"a": 1}, {"a": 1}, BOB, False),
    ],
    ids=["key-order", "non-ascii", "other-tenant", "other-principal"],
)
async def test_event_cursor_scope_is_sorted_json_of_tenant_principal_and_arguments(
    issued: dict[str, Any], presented: dict[str, Any], context: AgentContext, accepted: bool
) -> None:
    """A cursor is valid for equal arguments in any key order and only for the same tenant and principal."""
    core = _scoped_core()
    _, bootstrap = await request(core, "events/poll", {"name": NOTICE, "arguments": issued})
    cursor = bootstrap["result"]["cursor"]
    _, follow = await request(
        core, "events/poll", {"name": NOTICE, "arguments": presented, "cursor": cursor}, context=context
    )
    assert ("result" in follow) is accepted
    await core.aclose()


async def test_binding_direct_async_iterator_live_push_replay_and_revocation() -> None:
    """EventsBinding.subscribe_events and stream_events push immediately, replay cleanly, and enforce auth."""
    source = MemoryEventSource(capacity=4, matches=lambda event, args, _: not args or event.data.get("k") == args["k"])
    allowed = True
    binding = EventsBinding(
        {NOTICE: (EventType(name=NOTICE), source)},
        authorize=lambda name, args, ctx: allowed and ctx.identity.is_authenticated,
    )
    source.publish(occurrence("before"))

    async with await binding.subscribe_events(NOTICE, ALICE) as sub:
        assert sub.truncated is False
        assert sub.cursor is not None
        source.publish(occurrence("one"))
        async with asyncio.timeout(2.0):
            first = await anext(sub)
        assert first.event_id == "one"
        assert first.name == NOTICE
        assert first.data == {"run": "one"}
        assert first.subscription_id == sub.subscription_id
        assert first.cursor != sub.subscription_id

    assert len(source._subscribers) == 0

    source.publish(occurrence("two"))
    source.publish(occurrence("three"))

    received: list[str] = []
    stream_gen = binding.stream_events(NOTICE, ALICE, cursor=first.cursor)

    async def _publish_concurrent() -> None:
        await asyncio.sleep(0.01)
        with ThreadPoolExecutor(max_workers=2) as executor:
            list(executor.map(source.publish, [occurrence("four"), occurrence("four")]))

    pub_task = asyncio.create_task(_publish_concurrent())
    async with asyncio.timeout(2.0):
        async for note in stream_gen:
            received.append(note.event_id)
            if len(received) == 3:
                await stream_gen.aclose()
                break
    await pub_task
    assert received == ["two", "three", "four"]
    assert len(source._subscribers) == 0

    source.publish(occurrence("five", old=True))
    source.publish(occurrence("six"))
    async with await binding.subscribe_events(NOTICE, ALICE, cursor=first.cursor, max_age_ms=60_000) as aged_sub:
        assert aged_sub.truncated is True
        async with asyncio.timeout(2.0):
            replayed = [await anext(aged_sub) for _ in range(3)]
        assert [item.event_id for item in replayed] == ["three", "four", "six"]
        assert replayed[0].truncated is True
        assert replayed[1].truncated is False

        allowed = False
        source.publish(occurrence("seven"))
        with pytest.raises(JSONRPCException) as exc_info:
            await anext(aged_sub)
        assert exc_info.value.error.code == -32024
    assert len(source._subscribers) == 0


async def test_stateless_http_sse_events_stream_live_push_and_cursor_resume() -> None:
    """events/stream pushes published events immediately and replays missed events on cursor reconnect."""
    core = MCPCore(MCPConfig())
    source = MemoryEventSource(capacity=16)
    core.register_binding(
        EventsBinding({NOTICE: (EventType(name=NOTICE), source)}, authorize=lambda *_: True).binding()
    )

    source.publish(occurrence("pre-stream"))
    resp1 = await core.handle(_stateless_request("events/stream", {"name": NOTICE}, req_id=10))
    assert resp1.status == 200
    assert resp1.headers["Content-Type"] == "text/event-stream"
    stream1 = generator_stream(resp1.stream)

    source.publish(occurrence("live-1"))
    frame1 = await _next_sse_json(stream1)
    assert frame1["method"] == "notifications/events/event"
    params1 = frame1["params"]
    assert params1["eventId"] == "live-1"
    assert params1["name"] == NOTICE
    assert params1["data"] == {"run": "live-1"}
    assert datetime.fromisoformat(params1["timestamp"]).tzinfo is not None
    assert isinstance(params1["subscriptionId"], str)
    assert isinstance(params1["cursor"], str)
    cursor_after_1 = params1["cursor"]

    source.publish(occurrence("live-2"))
    frame2 = await _next_sse_json(stream1)
    assert frame2["params"]["eventId"] == "live-2"

    await stream1.aclose()
    await asyncio.sleep(0)
    assert len(source._subscribers) == 0
    assert core._event_subscriptions == {}

    source.publish(occurrence("missed-1"))
    source.publish(occurrence("missed-2"))

    resp2 = await core.handle(
        _stateless_request("events/stream", {"name": NOTICE, "cursor": cursor_after_1}, req_id=11)
    )
    assert resp2.status == 200
    stream2 = generator_stream(resp2.stream)

    replayed = [await _next_sse_json(stream2) for _ in range(3)]
    assert [item["params"]["eventId"] for item in replayed] == ["live-2", "missed-1", "missed-2"]

    source.publish(occurrence("live-3"))
    frame_live3 = await _next_sse_json(stream2)
    assert frame_live3["params"]["eventId"] == "live-3"
    await stream2.aclose()
    await core.aclose()


@pytest.mark.parametrize(
    ("context", "params_override", "expected_code"),
    [
        (BOB, {"name": NOTICE}, -32024),
        (BOB, {"name": "workflow.open"}, -32602),
        (AgentContext(CallerIdentity(tenant_id="two", user_id="a")), {"name": NOTICE}, -32602),
        (ALICE, {"name": "workflow.open"}, -32602),
        (ALICE, {"name": NOTICE, "arguments": {"region": "east"}}, -32602),
        (ALICE, {"name": NOTICE, "cursor": "tampered-cursor"}, -32602),
    ],
    ids=[
        "unauthorized-caller",
        "cross-caller-cursor",
        "cross-tenant-cursor",
        "wrong-event-cursor",
        "wrong-args-cursor",
        "tampered-cursor",
    ],
)
async def test_events_stream_and_subscribe_reject_invalid_cursors_and_unauthorized_callers(
    context: AgentContext, params_override: dict[str, Any], expected_code: int
) -> None:
    """Push subscribe and stream reject tampered, cross-caller, cross-tenant, and wrong-scope cursors."""
    core = MCPCore(MCPConfig())
    source = MemoryEventSource(matches=lambda *_: True)
    other_source = MemoryEventSource(matches=lambda *_: True)
    core.register_binding(
        EventsBinding(
            {
                NOTICE: (EventType(name=NOTICE), source),
                "workflow.open": (EventType(name="workflow.open"), other_source),
            },
            authorize=lambda name, args, ctx: name == "workflow.open" or ctx.identity.user_id == "a",
        ).binding()
    )
    _, poll_res = await request(core, "events/poll", {"name": NOTICE, "arguments": {"region": "west"}})
    valid_cursor = poll_res["result"]["cursor"]
    req_params = {"arguments": {"region": "west"}, "cursor": valid_cursor, **params_override}

    _, sub_err = await request(core, "events/subscribe", req_params, context=context)
    assert sub_err["error"]["code"] == expected_code

    _, stream_err = await request(core, "events/stream", req_params, context=context)
    assert stream_err["error"]["code"] == expected_code
    await core.aclose()


async def test_events_subscribe_unsubscribe_listen_and_terminated_notification() -> None:
    """events/subscribe, events/unsubscribe, subscriptions/listen, and mid-stream revocation clean up cleanly."""
    core = MCPCore(MCPConfig())
    source = MemoryEventSource()
    allowed = True
    core.register_binding(
        EventsBinding(
            {NOTICE: (EventType(name=NOTICE), source)},
            authorize=lambda name, args, ctx: allowed and ctx.identity.user_id == "a",
        ).binding()
    )

    _, sub_res = await request(core, "events/subscribe", {"name": NOTICE})
    sub_id = sub_res["result"]["subscriptionId"]
    assert sub_res["result"]["delivery"] == "push"
    assert isinstance(sub_res["result"]["cursor"], str)

    source.publish(occurrence("buffered-before-attach"))

    stream_resp = await core.handle(_stateless_request("events/stream", {"subscriptionId": sub_id}, req_id=20))
    assert stream_resp.status == 200
    stream = generator_stream(stream_resp.stream)

    first = await _next_sse_json(stream)
    assert first["params"]["subscriptionId"] == sub_id
    assert first["params"]["eventId"] == "buffered-before-attach"

    source.publish(occurrence("while-attached"))
    second = await _next_sse_json(stream)
    assert second["params"]["eventId"] == "while-attached"

    _, cross_unsub = await request(core, "events/unsubscribe", {"subscriptionId": sub_id}, context=BOB)
    assert cross_unsub["error"]["code"] == -32602

    _, unsub_res = await request(core, "events/unsubscribe", {"subscriptionId": sub_id})
    assert unsub_res["result"]["unsubscribed"] is True
    assert len(source._subscribers) == 0

    terminated = await _next_sse_json(stream)
    assert terminated["method"] == "notifications/events/terminated"
    assert terminated["params"]["subscriptionId"] == sub_id
    assert terminated["params"]["reason"] == "unsubscribed"
    with pytest.raises(StopAsyncIteration):
        await anext(stream)

    _, second_unsub = await request(core, "events/unsubscribe", {"subscriptionId": sub_id})
    assert second_unsub["error"]["code"] == -32602

    _, sub2_res = await request(core, "events/subscribe", {"name": NOTICE})
    sub2_id = sub2_res["result"]["subscriptionId"]
    listen_resp = await core.handle(
        _stateless_request("subscriptions/listen", {"notifications": {"eventSubscriptions": [sub2_id]}}, req_id=21)
    )
    assert listen_resp.status == 200
    listen_stream = python_stream(listen_resp.stream)
    ack = await _next_sse_json(listen_stream)
    assert ack["method"] == "notifications/subscriptions/acknowledged"
    assert ack["params"]["notifications"]["eventSubscriptions"] == [sub2_id]
    source.publish(occurrence("via-listen"))
    pushed = await _next_sse_json(listen_stream)
    assert pushed["method"] == "notifications/events/event"
    assert pushed["params"]["eventId"] == "via-listen"

    rev_resp = await core.handle(_stateless_request("events/stream", {"name": NOTICE}, req_id=22))
    rev_stream = generator_stream(rev_resp.stream)
    allowed = False
    source.publish(occurrence("revoked-event"))
    rev_term = await _next_sse_json(rev_stream)
    assert rev_term["method"] == "notifications/events/terminated"
    assert rev_term["params"]["error"]["code"] == -32024
    with pytest.raises(StopAsyncIteration):
        await anext(rev_stream)

    await core.aclose()
    assert len(source._subscribers) == 0


async def test_session_mode_events_subscribe_session_sse_and_mcp_client_end_to_end() -> None:
    """MCPClient receives live session SSE push events and reconnects with cursor over HTTP transport."""
    core = MCPCore(MCPConfig())
    source = MemoryEventSource(capacity=16)
    core.register_binding(
        EventsBinding({NOTICE: (EventType(name=NOTICE), source)}, authorize=lambda *_: True).binding()
    )

    async def in_process_http(method: str, url: str, headers: dict[str, str], body: bytes) -> Any:
        del url
        response = await core.handle(
            MCPHttpRequest(method=method, path="/mcp", headers=headers, body=body, context=ALICE)
        )
        if response.stream is not None:
            return response.status, response.headers, response.stream
        return response.status, response.headers, response.body

    received_session_events: list[dict[str, Any]] = []
    got_live = asyncio.Event()
    got_terminated = asyncio.Event()

    async def on_event(frame: dict[str, Any]) -> None:
        received_session_events.append(frame)
        if frame.get("method") == "notifications/events/event":
            got_live.set()
        elif frame.get("method") == "notifications/events/terminated":
            got_terminated.set()

    async with MCPClient(
        "http://localhost/mcp",
        mode="session",
        http_transport=in_process_http,
        event_handler=on_event,
        allow_private_addresses=True,
    ) as session_client:
        listing = await session_client.list_events()
        assert listing["events"][0]["delivery"] == ["poll", "push"]

        sub = await session_client.subscribe_events(NOTICE)
        assert sub["delivery"] == "push"
        sub_id = sub["subscriptionId"]
        await cast("MCPStreamableHttpClient", session_client.transport).start_get_sse_listener()

        source.publish(occurrence("session-evt-1"))
        async with asyncio.timeout(2.0):
            await got_live.wait()
        assert received_session_events[0]["method"] == "notifications/events/event"
        assert received_session_events[0]["params"]["eventId"] == "session-evt-1"
        assert received_session_events[0]["params"]["subscriptionId"] == sub_id
        cursor_1 = received_session_events[0]["params"]["cursor"]

        unsub = await session_client.unsubscribe_events(sub_id)
        assert unsub["unsubscribed"] is True
        async with asyncio.timeout(2.0):
            await got_terminated.wait()
        assert received_session_events[-1]["method"] == "notifications/events/terminated"
        assert received_session_events[-1]["params"]["subscriptionId"] == sub_id

    source.publish(occurrence("session-missed-2"))

    async with MCPClient(
        "http://localhost/mcp",
        mode="stateless",
        http_transport=in_process_http,
        event_handler=on_event,
        allow_private_addresses=True,
    ) as stateless_client:
        streamed: list[str] = []
        stream_iter = stateless_client.stream_events(NOTICE, cursor=cursor_1)

        async def _consume() -> None:
            async for frame in stream_iter:
                if frame.get("method") == "notifications/events/event":
                    streamed.append(frame["params"]["eventId"])
                    if len(streamed) == 2:
                        break

        consumer = asyncio.create_task(_consume())
        await asyncio.sleep(0.01)
        source.publish(occurrence("stateless-live-3"))
        async with asyncio.timeout(2.0):
            await consumer
        assert streamed == ["session-missed-2", "stateless-live-3"]

    await core.aclose()
    assert len(source._subscribers) == 0


async def test_memory_event_source_bounds_subscriber_queue_and_count() -> None:
    """MemoryEventSource caps per-subscriber live queues with truncation and rejects excess subscribers."""
    source = MemoryEventSource(capacity=8, max_subscriber_queue=2, max_subscribers=1)
    sub = await source.subscribe({}, ALICE)
    try:
        with pytest.raises(JSONRPCException) as err:
            await source.subscribe({}, BOB)
        assert err.value.error.code == -32000

        source.publish(occurrence("q1"))
        source.publish(occurrence("q2"))
        source.publish(occurrence("q3"))
        assert sub.truncated is True
        first = await anext(sub)
        second = await anext(sub)
        assert [first.event.event_id, second.event.event_id] == ["q2", "q3"]
    finally:
        await sub.aclose()
    assert len(source._subscribers) == 0


async def test_memory_event_source_clones_matching_event_once() -> None:
    """MemoryEventSource invokes matches once and clones only once per retained matching event."""
    seen: list[str] = []

    def _matches(event: EventOccurrence, _args: Mapping[str, Any], _ctx: AgentContext) -> bool:
        seen.append(event.event_id)
        return event.data.get("keep") is True

    source = MemoryEventSource(capacity=4, matches=_matches)
    initial = await source.poll({}, ALICE, position=None, max_events=10, max_age_ms=None)
    source.publish(EventOccurrence(event_id="skip", timestamp=datetime.now(UTC), data={"keep": False}))
    source.publish(EventOccurrence(event_id="take", timestamp=datetime.now(UTC), data={"keep": True}))
    page = await source.poll({}, ALICE, position=initial.position, max_events=10, max_age_ms=None)
    assert seen == ["skip", "take"]
    assert [ev.event_id for ev in page.events] == ["take"]
