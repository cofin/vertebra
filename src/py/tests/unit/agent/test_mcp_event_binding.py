"""Verify pinned MCP Events polling through native request dispatch."""

from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.agent.mcp.events import MCP_EVENTS_EXTENSION, EventOccurrence, EventsBinding, EventType, MemoryEventSource
from vertebra.agent.mcp.models import MCP_PROTOCOL_VERSION, MCPConfig, MCPHttpRequest
from vertebra.agent.mcp.protocol import MCP_HTTP_ACCEPT, stateless_request_meta
from vertebra.agent.mcp.service import MCPCore
from vertebra.utils.serializers import decode_json, encode_json_bytes

ALICE = AgentContext(CallerIdentity(tenant_id="one", user_id="a"))
BOB = AgentContext(CallerIdentity(tenant_id="one", user_id="b"))
NOTICE = "workflow.finished"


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
    capabilities: dict[str, Any] = {"extensions": {MCP_EVENTS_EXTENSION: {}}} if opted_in else {}
    headers = {"Accept": MCP_HTTP_ACCEPT, "MCP-Protocol-Version": MCP_PROTOCOL_VERSION, "Mcp-Method": method}
    if "name" in params:
        headers["Mcp-Name"] = route_name if route_name is not None else params["name"]
    headers.update(parameter_headers or {})
    response = await core.handle(
        MCPHttpRequest(
            context=context,
            headers=headers,
            body=encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": "events-test",
                    "method": method,
                    "params": {**params, "_meta": stateless_request_meta(capabilities=capabilities)},
                }
            ),
        )
    )
    return response.status, decode_json(response.body)


def occurrence(event_id: str, *, old: bool = False) -> EventOccurrence:
    timestamp = datetime.now(UTC) - timedelta(minutes=5 if old else 0)
    return EventOccurrence(event_id=event_id, timestamp=timestamp, data={"run": event_id})


@pytest.mark.anyio
async def test_discovery_poll_capability_and_source_authorization() -> None:
    core = MCPCore(MCPConfig())
    _, absent = await request(core, "events/list", {})
    assert absent["error"]["code"] == -32601
    source = MemoryEventSource()
    descriptor = EventType(name=NOTICE, payload_schema={"type": "object", "required": ["run"]})
    core.register_binding(
        EventsBinding(
            {NOTICE: (descriptor, source)},
            authorize=lambda name, args, context: name == NOTICE and context.identity.user_id == "a",
        ).binding()
    )
    _, discovery = await request(core, "server/discover", {})
    assert discovery["result"]["capabilities"]["extensions"][MCP_EVENTS_EXTENSION] == {}
    status, incompatible = await request(core, "events/list", {}, opted_in=False)
    assert status == 400 and incompatible["error"]["code"] == -32021
    _, listing = await request(core, "events/list", {})
    assert listing["result"]["events"] == [
        {
            "name": NOTICE,
            "inputSchema": {"type": "object"},
            "payloadSchema": {"type": "object", "required": ["run"]},
            "delivery": ["poll"],
        }
    ]
    _, inaccessible = await request(core, "events/list", {}, context=BOB)
    assert inaccessible["result"]["events"] == []
    _, denied = await request(core, "events/poll", {"name": NOTICE}, context=BOB)
    assert denied["error"]["code"] == -32024
    _, unknown = await request(core, "events/poll", {"name": "missing"})
    assert unknown["error"] == {"code": -32023, "message": "Unknown event type", "data": {"kind": "event"}}
    status, wrong_header = await request(core, "events/poll", {"name": NOTICE}, route_name="missing")
    assert status == 400 and wrong_header["error"]["code"] == -32020
    _, unimplemented = await request(core, "events/stream", {"name": NOTICE})
    assert unimplemented["error"]["code"] == -32601


@pytest.mark.anyio
async def test_poll_replay_scoping_duplicate_events_and_retention_gap() -> None:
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


@pytest.mark.anyio
async def test_events_validate_annotated_routing_headers_and_filter_delivery() -> None:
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
    headers = {"Mcp-Param-Region": "west"}
    _, bootstrap = await request(core, "events/poll", params, parameter_headers=headers)
    source.publish(EventOccurrence(event_id="1", timestamp=datetime.now(UTC), data={"region": "east"}))
    source.publish(EventOccurrence(event_id="2", timestamp=datetime.now(UTC), data={"region": "west"}))
    _, polled = await request(
        core, "events/poll", {**params, "cursor": bootstrap["result"]["cursor"]}, parameter_headers=headers
    )
    assert [event["eventId"] for event in polled["result"]["events"]] == ["2"]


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


@pytest.mark.anyio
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


def test_events_module_does_not_use_stdlib_json() -> None:
    """The events binding encodes its key scope through the project serializers."""
    import vertebra.agent.mcp.events as events_mod

    assert not hasattr(events_mod, "json")
