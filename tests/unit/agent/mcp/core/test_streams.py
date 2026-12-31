"""Unit tests for MCPCore SSE streams, replay, logging, task frames, and stateful POST elicitation."""

import asyncio
from collections.abc import Callable
from typing import Any, cast

import pytest

from tests._support.http import init_mcp_session
from tests.unit.agent._sse import generator_stream, python_stream
from vertebra.agent.core.context import (
    AgentContext,
    CallerIdentity,
    current_agent_context,
)
from vertebra.agent.core.schema import Tool, tool
from vertebra.agent.core.sse import SseFrame, StreamLimitExceededError
from vertebra.agent.mcp import (
    CONFIRMATION_REQUIRED,
    SESSION_CAPACITY_EXHAUSTED,
    MCPConfig,
    MCPCore,
    MCPHttpRequest,
    MCPInputRequest,
    MCPInputRequired,
    NegotiatedProtocol,
    ToolRegistry,
)
from vertebra.agent.mcp.mrtr import CONTINUATION_CONTEXT_KEY
from vertebra.agent.mcp.sessions import MCPSession
from vertebra.agent.mcp.tasks import CacheMCPTaskStore
from vertebra.utils.serializers import decode_json, encode_json_bytes


async def test_mcp_stateful_http_elicitation_and_input_required_post_sse() -> None:
    """Verify stateful 2025-11-25 HTTP POST upgrades to SSE for elicitation/create and accepts 202 client replies."""
    executed: list[str] = []

    @tool(
        name="rotate_secret",
        description="Rotate secret",
        requires_confirmation=lambda args: not bool(args.get("dry_run", False)),
    )
    def rotate_secret(key: str, dry_run: bool = False) -> str:
        executed.append(f"{key}:{dry_run}")
        return f"rotated:{key}"

    @tool(name="choose_region", description="Pick region via elicitation")
    def choose_region() -> Any:
        ctx = current_agent_context()
        cont = ctx.metadata.get(CONTINUATION_CONTEXT_KEY) if ctx is not None else None
        if cont is None:
            return MCPInputRequired(
                input_requests={
                    "region": MCPInputRequest(
                        method="elicitation/create",
                        params={
                            "message": "Select region",
                            "requestedSchema": {
                                "type": "object",
                                "properties": {"region": {"type": "string", "enum": ["us", "eu"]}},
                                "required": ["region"],
                            },
                        },
                    )
                }
            )
        return f"selected:{cont.input_responses['region']['content']['region']}"

    registry = ToolRegistry()
    registry.register_tool(rotate_secret)
    registry.register_tool(choose_region)
    core = MCPCore(registry=registry, config=MCPConfig())
    alice = AgentContext(CallerIdentity(user_id="alice", tenant_id="t1", auth_scheme="jwt"))

    init_resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            headers={"MCP-Protocol-Version": "2025-11-25"},
            body=encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": {
                        "protocolVersion": "2025-11-25",
                        "capabilities": {"elicitation": {"form": {}}},
                    },
                }
            ),
            context=alice,
        )
    )
    assert init_resp.status == 200
    session_id = init_resp.headers["Mcp-Session-Id"]

    sse_headers = {
        "Accept": "application/json, text/event-stream",
        "MCP-Protocol-Version": "2025-11-25",
        "Mcp-Session-Id": session_id,
    }
    post_resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            headers=sse_headers,
            body=encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": {"name": "rotate_secret", "arguments": {"key": "api"}},
                }
            ),
            context=alice,
        )
    )
    assert post_resp.status == 200
    assert post_resp.stream is not None
    stream_iter = python_stream(post_resp.stream)
    first_chunk = await anext(stream_iter)
    server_req = decode_json(first_chunk.decode("utf-8").split("data: ", 1)[1].strip().encode("utf-8"))
    assert server_req["method"] == "elicitation/create"
    assert len(executed) == 0

    reply_resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            headers={"MCP-Protocol-Version": "2025-11-25", "Mcp-Session-Id": session_id},
            body=encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": server_req["id"],
                    "result": {"action": "accept", "content": {"confirm": True}},
                }
            ),
            context=alice,
        )
    )
    assert reply_resp.status == 202

    second_chunk = await anext(stream_iter)
    final_frame = decode_json(second_chunk.decode("utf-8").split("data: ", 1)[1].strip().encode("utf-8"))
    assert final_frame["id"] == 2
    assert final_frame["result"]["content"][0]["text"] == "rotated:api"
    assert executed == ["api:False"]

    region_resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            headers=sse_headers,
            body=encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "tools/call",
                    "params": {"name": "choose_region", "arguments": {}},
                }
            ),
            context=alice,
        )
    )
    assert region_resp.status == 200
    assert region_resp.stream is not None
    region_iter = python_stream(region_resp.stream)
    region_prompt_chunk = await anext(region_iter)
    region_req = decode_json(region_prompt_chunk.decode("utf-8").split("data: ", 1)[1].strip().encode("utf-8"))
    assert region_req["method"] == "elicitation/create"

    region_reply = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            headers={"MCP-Protocol-Version": "2025-11-25", "Mcp-Session-Id": session_id},
            body=encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": region_req["id"],
                    "result": {"action": "accept", "content": {"region": "eu"}},
                }
            ),
            context=alice,
        )
    )
    assert region_reply.status == 202

    region_done_chunk = await anext(region_iter)
    region_done = decode_json(region_done_chunk.decode("utf-8").split("data: ", 1)[1].strip().encode("utf-8"))
    assert region_done["id"] == 3
    assert region_done["result"]["content"][0]["text"] == "selected:eu"

    decline_resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            headers=sse_headers,
            body=encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 4,
                    "method": "tools/call",
                    "params": {"name": "rotate_secret", "arguments": {"key": "db"}},
                }
            ),
            context=alice,
        )
    )
    assert decline_resp.stream is not None
    decline_iter = python_stream(decline_resp.stream)
    decline_prompt = decode_json(
        (await anext(decline_iter)).decode("utf-8").split("data: ", 1)[1].strip().encode("utf-8")
    )
    await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            headers={"MCP-Protocol-Version": "2025-11-25", "Mcp-Session-Id": session_id},
            body=encode_json_bytes({"jsonrpc": "2.0", "id": decline_prompt["id"], "result": {"action": "decline"}}),
            context=alice,
        )
    )
    decline_final = decode_json(
        (await anext(decline_iter)).decode("utf-8").split("data: ", 1)[1].strip().encode("utf-8")
    )
    assert decline_final["error"]["code"] == CONFIRMATION_REQUIRED
    assert executed == ["api:False"]

    del_resp = await core.handle(
        MCPHttpRequest(
            method="DELETE",
            path="/mcp",
            headers={"MCP-Protocol-Version": "2025-11-25", "Mcp-Session-Id": session_id},
            body=b"",
            context=alice,
        )
    )
    assert del_resp.status == 204
    assert not core._pending_server_requests
    await core.aclose()


@pytest.mark.parametrize(
    ("enable_get_sse", "headers", "expected_status"),
    [
        (True, {"Accept": "text/event-stream", "MCP-Protocol-Version": "2026-07-28"}, 405),
        (False, {"Accept": "text/event-stream", "MCP-Protocol-Version": "2025-11-25"}, 405),
        (True, {"MCP-Protocol-Version": "2025-11-25"}, 405),
        (True, {"Accept": "*/*", "MCP-Protocol-Version": "2025-11-25"}, 405),
        (True, {"Accept": "application/json", "MCP-Protocol-Version": "2025-11-25"}, 406),
        (
            True,
            {
                "Accept": "text/event-stream",
                "MCP-Protocol-Version": "2025-11-25",
                "Mcp-Session-Id": "mcp_missing",
            },
            404,
        ),
    ],
    ids=[
        "stateless-405",
        "disabled-405",
        "missing-accept-405",
        "wildcard-accept-405",
        "json-accept-406",
        "unknown-404",
    ],
)
async def test_mcp_get_sse_negotiation_matrix(
    enable_get_sse: bool,
    headers: dict[str, str],
    expected_status: int,
) -> None:
    """GET /mcp enforces 2026-07-28 405, Accept 405/406, and unknown session 404."""
    core = MCPCore(config=MCPConfig(enable_get_sse=enable_get_sse))
    resp = await core.handle(MCPHttpRequest(method="GET", path="/mcp", headers=headers))
    assert resp.status == expected_status
    assert resp.stream is None


async def test_mcp_get_sse_session_replay_keepalive_and_owner_limit() -> None:
    """Session GET /mcp streams events, replays after Last-Event-ID, emits keepalives, and bounds owner streams."""
    alice = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="t1"))
    core = MCPCore(config=MCPConfig(sse_heartbeat_seconds=0.02, max_streams_per_owner=8))
    sid = await init_mcp_session(core, context=alice)

    core.stream_broker.publish(sid, SseFrame(id="ev-1", event="message", data='{"jsonrpc":"2.0","method":"n1"}'))
    core.stream_broker.publish(sid, SseFrame(id="ev-2", event="message", data='{"jsonrpc":"2.0","method":"n2"}'))

    get_resp = await core.handle(
        MCPHttpRequest(
            method="GET",
            path="/mcp",
            context=alice,
            headers={"Accept": "text/event-stream", "Mcp-Session-Id": sid, "Last-Event-ID": "ev-1"},
        )
    )
    assert get_resp.status == 200
    assert get_resp.headers["Content-Type"] == "text/event-stream"
    assert get_resp.headers["Mcp-Session-Id"] == sid
    assert get_resp.stream is not None
    assert await anext(python_stream(get_resp.stream)) == b'id: ev-2\ndata: {"jsonrpc":"2.0","method":"n2"}\n\n'
    assert await anext(python_stream(get_resp.stream)) == b": keepalive\n\n"

    extra_streams = [generator_stream(get_resp.stream)]
    for _ in range(7):
        extra = await core.handle(
            MCPHttpRequest(
                method="GET",
                path="/mcp",
                context=alice,
                headers={"Accept": "text/event-stream", "Mcp-Session-Id": sid},
            )
        )
        assert extra.status == 200
        assert extra.stream is not None
        extra_streams.append(generator_stream(extra.stream))

    ninth = await core.handle(
        MCPHttpRequest(
            method="GET",
            path="/mcp",
            context=alice,
            headers={"Accept": "text/event-stream", "Mcp-Session-Id": sid},
        )
    )
    assert ninth.status == 503
    assert decode_json(ninth.body)["error"]["code"] == SESSION_CAPACITY_EXHAUSTED
    assert isinstance(StreamLimitExceededError("limit"), StreamLimitExceededError)

    await extra_streams.pop().aclose()
    replacement = await core.handle(
        MCPHttpRequest(
            method="GET",
            path="/mcp",
            context=alice,
            headers={"Accept": "text/event-stream", "Mcp-Session-Id": sid},
        )
    )
    assert replacement.status == 200
    assert replacement.stream is not None
    extra_streams.append(generator_stream(replacement.stream))

    for stream in extra_streams:
        await stream.aclose()
    assert core.stream_broker.owner_stream_count("t1:alice") == 0


def _replayed_methods(core: MCPCore, stream_id: str) -> list[str]:
    return [decode_json(frame.data).get("method") for frame in core.stream_broker.replay_after(stream_id, "")]


@pytest.mark.parametrize("cache_tasks", [False, True], ids=["memory-tasks", "cache-tasks"])
async def test_list_changed_reaches_session_streams_only(cache_tasks: bool) -> None:
    """List-changed frames go to MCP session streams, never to other streams on the shared broker."""
    core = MCPCore(task_store=CacheMCPTaskStore() if cache_tasks else None)
    sid = await init_mcp_session(core)
    session_stream = generator_stream(await core.open_session_stream(sid, owner_id=None))
    foreign = generator_stream(core.stream_broker.open_stream("a2a-task-1", owner_id=None))
    try:
        core.registry.register_tool(Tool(_tool_fn_named("fresh_tool")))
        assert "notifications/tools/list_changed" in _replayed_methods(core, sid)
        assert _replayed_methods(core, "a2a-task-1") == []
    finally:
        await session_stream.aclose()
        await foreign.aclose()
        await core.aclose()


def _tool_fn_named(name: str) -> Callable[..., Any]:
    def run() -> str:
        return name

    run.__name__ = name
    return run


async def test_log_visits_open_streams_only_and_honors_levels(monkeypatch: pytest.MonkeyPatch) -> None:
    """``log`` reads levels for open streams only, skips quieter sessions, and serves anonymous streams."""
    core = MCPCore()
    for _ in range(1000):
        await init_mcp_session(core)
    loud = await init_mcp_session(core)
    quiet = await init_mcp_session(core)
    await core.session_store.update(quiet, None, log_level="error")

    async def forbidden() -> tuple[MCPSession, ...]:
        raise AssertionError("log must not load every session")

    monkeypatch.setattr(core.session_store, "active_sessions", forbidden)
    streams = [
        generator_stream(await core.open_session_stream(loud, owner_id=None)),
        generator_stream(await core.open_session_stream(quiet, owner_id=None)),
        generator_stream(await core.open_session_stream("anon-viewer", owner_id=None)),
    ]
    try:
        assert await core.log("info", {"message": "line two"}) == 2
        assert "notifications/message" in _replayed_methods(core, loud)
        assert "notifications/message" in _replayed_methods(core, "anon-viewer")
        assert "notifications/message" not in _replayed_methods(core, quiet)
        core.close_session_stream(loud)
        assert loud not in core._session_streams
        assert await core.log("error", "late") == 2
    finally:
        for stream in streams:
            await stream.aclose()
        await core.aclose()


def test_event_ids_differ_between_core_instances() -> None:
    """Two cores sharing a replay cache never emit the same event id."""
    first = MCPCore()._next_event_id()
    second = MCPCore()._next_event_id()
    assert first.startswith("mcp-evt-")
    assert first.rsplit("-", 1)[0] != second.rsplit("-", 1)[0]


async def test_task_status_frame_carries_payload_bytes_framed_once() -> None:
    """A task status notification frames the encoded JSON payload without a text round trip."""
    core = MCPCore()
    task = await core.task_store.create("report", None, notification_session="sess-frames")
    (frame,) = core.stream_broker.replay_after("sess-frames", "")
    expected = encode_json_bytes(
        {
            "jsonrpc": "2.0",
            "method": "notifications/tasks/status",
            "params": {"taskId": task.task_id, "status": "working", "statusMessage": None, "isTerminal": False},
        }
    )
    assert frame.data == expected
    assert frame.encode() == b"event: notifications/tasks/status\ndata: " + expected + b"\n\n"
    await core.aclose()


async def test_post_progress_stream_enforces_max_streams_per_owner_and_redacts_internal_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """POST progress streams return HTTP 503 when max_streams_per_owner is exceeded and redact unhandled errors."""
    core = MCPCore(config=MCPConfig(max_streams_per_owner=1))
    owner = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="t1"))
    started = asyncio.Event()
    release = asyncio.Event()

    @tool(name="slow_progress")
    async def slow_progress(context: AgentContext) -> str:
        started.set()
        await release.wait()
        return "done"

    core.registry.register_tool(slow_progress)
    sid = await init_mcp_session(core, context=owner)
    req_headers = {
        "MCP-Protocol-Version": "2025-11-25",
        "Mcp-Session-Id": sid,
        "Accept": "application/json, text/event-stream",
    }
    first_body = encode_json_bytes(
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": "slow_progress", "arguments": {}, "_meta": {"progressToken": "tok-1"}},
        }
    )
    second_body = encode_json_bytes(
        {
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {"name": "slow_progress", "arguments": {}, "_meta": {"progressToken": "tok-2"}},
        }
    )

    first_resp = await core.handle(
        MCPHttpRequest(method="POST", path="/mcp", headers=req_headers, body=first_body, context=owner)
    )
    assert first_resp.status == 200 and first_resp.stream is not None
    await started.wait()

    capped_resp = await core.handle(
        MCPHttpRequest(method="POST", path="/mcp", headers=req_headers, body=second_body, context=owner)
    )
    assert capped_resp.status == 503
    capped_payload = decode_json(capped_resp.body)
    assert capped_payload["id"] == 2
    assert capped_payload["error"]["code"] == SESSION_CAPACITY_EXHAUSTED

    release.set()
    first_stream = python_stream(first_resp.stream)
    chunks = [chunk async for chunk in first_stream]
    assert chunks

    async def _boom(*_args: Any, **_kwargs: Any) -> bytes | None:
        raise RuntimeError("secret-db-password-leak")

    monkeypatch.setattr(core, "_dispatch_decoded", _boom)
    err_resp = await core.handle(
        MCPHttpRequest(method="POST", path="/mcp", headers=req_headers, body=first_body, context=owner)
    )
    assert err_resp.status == 200 and err_resp.stream is not None
    err_chunks = [chunk async for chunk in python_stream(err_resp.stream)]
    combined = b"".join(err_chunks)
    assert b"Internal error" in combined
    assert b"secret-db-password-leak" not in combined
    await core.aclose()


async def test_lazy_sse_enforces_stream_cap_cancels_on_caller_cancel_and_preserves_headers() -> None:
    """Lazy-SSE enforces max_streams_per_owner (503), cancels run_task on disconnect, and keeps ETag/session headers."""
    core = MCPCore(config=MCPConfig(max_streams_per_owner=1))
    owner = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="t1"))
    started = asyncio.Event()
    cancelled = asyncio.Event()

    @tool(name="ask_client")
    async def ask_client(context: AgentContext) -> str:
        await core._send_server_request(context, method="sampling/createMessage", params={"messages": []})
        return "ok"

    @tool(name="hang_tool")
    async def hang_tool() -> str:
        started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.set()
            raise
        return "done"

    @tool(name="quick_tool")
    async def quick_tool(context: AgentContext) -> str:
        context.metadata["mcp_created_session_id"] = "mcp_custom_created"
        return "quick"

    core.registry.register_tool(ask_client)
    core.registry.register_tool(hang_tool)
    core.registry.register_tool(quick_tool)

    init_resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            context=owner,
            body=encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": {"protocolVersion": "2025-11-25", "capabilities": {"sampling": {}}},
                }
            ),
        )
    )
    sid = init_resp.headers["Mcp-Session-Id"]
    session = await core.session_store.get(sid, owner.identity.owner_key())
    assert session is not None

    held_stream = await core.open_session_stream(sid, owner_id=owner.identity.owner_key())
    try:
        capped_resp = await core.handle(
            MCPHttpRequest(
                method="POST",
                path="/mcp",
                context=owner,
                headers={
                    "MCP-Protocol-Version": "2025-11-25",
                    "Mcp-Session-Id": sid,
                    "Accept": "application/json, text/event-stream",
                },
                body=encode_json_bytes(
                    {"jsonrpc": "2.0", "id": 10, "method": "tools/call", "params": {"name": "ask_client"}}
                ),
            )
        )
        assert capped_resp.status == 503
        assert capped_resp.stream is None
        assert decode_json(capped_resp.body)["error"]["code"] == SESSION_CAPACITY_EXHAUSTED
    finally:
        await cast("Any", python_stream(held_stream)).aclose()

    hang_task = asyncio.create_task(
        core.handle(
            MCPHttpRequest(
                method="POST",
                path="/mcp",
                context=owner,
                headers={
                    "MCP-Protocol-Version": "2025-11-25",
                    "Mcp-Session-Id": sid,
                    "Accept": "application/json, text/event-stream",
                },
                body=encode_json_bytes(
                    {"jsonrpc": "2.0", "id": 11, "method": "tools/call", "params": {"name": "hang_tool"}}
                ),
            )
        )
    )
    await started.wait()
    hang_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await hang_task
    await asyncio.wait_for(cancelled.wait(), timeout=2.0)

    negotiated = NegotiatedProtocol(version="2025-11-25", stateless=False)
    quick_ctx = owner.fork()
    quick_resp = await core._dispatch_stateful_post_with_lazy_sse(
        decoded_body={"jsonrpc": "2.0", "id": 12, "method": "tools/call", "params": {"name": "quick_tool"}},
        context=quick_ctx,
        negotiated=negotiated,
        session=session,
        current_etag='"etag-123"',
    )
    assert quick_resp.status == 200
    assert quick_resp.headers["ETag"] == '"etag-123"'
    assert quick_resp.headers["Mcp-Session-Id"] == "mcp_custom_created"
    await core.aclose()
