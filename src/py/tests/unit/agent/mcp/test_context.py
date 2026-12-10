"""Unit tests for MCPContext back-channel helpers and declarative MRTR Elicit annotations."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Annotated, Any, cast

import anyio
import msgspec
import pytest

from tests.unit.agent.mcp._doubles import _init_session, _stateless_request
from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.agent.core.guards import RequireRoles
from vertebra.agent.core.jsonrpc import INVALID_PARAMS
from vertebra.agent.mcp import (
    PERMISSION_DENIED,
    Elicit,
    MCPConfig,
    MCPContext,
    MCPHttpRequest,
    MCPServer,
)
from vertebra.agent.mcp._sse_text import sse_events
from vertebra.agent.mcp.mrtr import MRTRManager
from vertebra.agent.mcp.protocol import CLIENT_CAPABILITIES_META
from vertebra.utils.serializers import decode_json, encode_json_bytes

_FULL_CAPS: dict[str, Any] = {
    "elicitation": {"form": {}, "url": {}},
    "roots": {},
    "sampling": {"tools": {}},
}


def _stateless_with_caps(
    method: str,
    *,
    params: dict[str, Any] | None = None,
    capabilities: dict[str, Any],
    request_id: int = 1,
) -> tuple[dict[str, str], bytes]:
    fields = dict(params or {})
    meta = dict(fields.get("_meta") or {})
    meta[CLIENT_CAPABILITIES_META] = capabilities
    fields["_meta"] = meta
    return _stateless_request(method, params=fields, request_id=request_id)


class _DeployOptions(msgspec.Struct):
    """Structured deployment options elicited declaratively."""

    env: str
    dry_run: bool = False


@pytest.mark.anyio
async def test_mcp_context_injection_coexists_with_agent_context_across_surfaces() -> None:
    """MCPContext and AgentContext inject cleanly across tools, resources, templates, and prompts."""

    @asynccontextmanager
    async def lifespan() -> AsyncIterator[dict[str, str]]:
        yield {"cluster": "prod-eu"}

    mcp = MCPServer("ctx-inject", lifespan=lifespan)

    @mcp.tool
    async def mcp_tool_fn(value: str, ctx: MCPContext) -> str:
        assert MCPContext.current() is ctx
        return f"mcp:{value}:{ctx.identity.user_id}:{ctx.lifespan['cluster']}"

    @mcp.tool
    async def agent_tool_fn(value: str, ctx: AgentContext) -> str:
        return f"agent:{value}:{ctx.identity.user_id}"

    @mcp.resource("cfg://cluster")
    async def cluster_resource(ctx: MCPContext) -> str:
        return f"res:{ctx.identity.user_id}:{ctx.lifespan['cluster']}"

    @mcp.resource("cfg://service/{svc}")
    async def service_resource(svc: str, ctx: MCPContext) -> str:
        return f"tmpl:{svc}:{ctx.identity.user_id}"

    @mcp.prompt
    async def cluster_prompt(topic: str, ctx: MCPContext) -> str:
        return f"prompt:{topic}:{ctx.identity.user_id}:{ctx.lifespan['cluster']}"

    tool_spec = mcp.registry.get_spec("mcp_tool_fn")
    assert tool_spec is not None
    assert list(tool_spec.input_schema["properties"].keys()) == ["value"]

    caller = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="t1"))
    async with mcp:
        h1, b1 = _stateless_request("tools/call", params={"name": "mcp_tool_fn", "arguments": {"value": "ok"}})
        r1 = await mcp.core.handle(MCPHttpRequest(method="POST", path="/mcp", headers=h1, body=b1, context=caller))
        assert decode_json(r1.body)["result"]["content"][0]["text"] == "mcp:ok:alice:prod-eu"

        h2, b2 = _stateless_request("tools/call", params={"name": "agent_tool_fn", "arguments": {"value": "ok"}})
        r2 = await mcp.core.handle(MCPHttpRequest(method="POST", path="/mcp", headers=h2, body=b2, context=caller))
        assert decode_json(r2.body)["result"]["content"][0]["text"] == "agent:ok:alice"

        spoof_h, spoof_b = _stateless_request(
            "tools/call",
            params={"name": "mcp_tool_fn", "arguments": {"value": "ok", "ctx": "forged"}},
        )
        spoof_r = await mcp.core.handle(
            MCPHttpRequest(method="POST", path="/mcp", headers=spoof_h, body=spoof_b, context=caller)
        )
        assert decode_json(spoof_r.body)["error"]["code"] == INVALID_PARAMS

        rh, rb = _stateless_request("resources/read", params={"uri": "cfg://cluster"})
        rr = await mcp.core.handle(MCPHttpRequest(method="POST", path="/mcp", headers=rh, body=rb, context=caller))
        assert decode_json(rr.body)["result"]["contents"][0]["text"] == "res:alice:prod-eu"

        th, tb = _stateless_request("resources/read", params={"uri": "cfg://service/payments"})
        tr = await mcp.core.handle(MCPHttpRequest(method="POST", path="/mcp", headers=th, body=tb, context=caller))
        assert decode_json(tr.body)["result"]["contents"][0]["text"] == "tmpl:payments:alice"

        ph, pb = _stateless_request("prompts/get", params={"name": "cluster_prompt", "arguments": {"topic": "slo"}})
        pr = await mcp.core.handle(MCPHttpRequest(method="POST", path="/mcp", headers=ph, body=pb, context=caller))
        assert decode_json(pr.body)["result"]["messages"][0]["content"]["text"] == "prompt:slo:alice:prod-eu"


@pytest.mark.anyio
async def test_mcp_context_logging_level_filtering_isolation_and_progress() -> None:
    """MCPContext debug/info/notice/warning/error obey session log levels, isolate callers, and emit progress."""
    mcp = MCPServer("log-progress", config=MCPConfig(default_log_level="info", sse_heartbeat_seconds=5.0))

    @mcp.tool
    async def emit_all(ctx: MCPContext) -> str:
        counts = [
            await ctx.debug("d-msg", logger="audit"),
            await ctx.info("i-msg", logger="audit"),
            await ctx.notice("n-msg", logger="audit"),
            await ctx.warning("w-msg", logger="audit"),
            await ctx.error("e-msg", logger="audit"),
        ]
        await ctx.report_progress(1, total=2, message="step-1")
        await ctx.report_progress(2, total=2, message="step-2")
        return ",".join(str(c) for c in counts)

    alice_ctx = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="t1"))
    bob_ctx = AgentContext(identity=CallerIdentity(user_id="bob", tenant_id="t2"))
    alice_sid = await _init_session(mcp.core, context=alice_ctx)
    bob_sid = await _init_session(mcp.core, context=bob_ctx)

    set_level_resp = await mcp.core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            headers={"MCP-Protocol-Version": "2025-11-25", "Mcp-Session-Id": alice_sid},
            body=encode_json_bytes(
                {"jsonrpc": "2.0", "id": 10, "method": "logging/setLevel", "params": {"level": "warning"}}
            ),
            context=alice_ctx,
        )
    )
    assert set_level_resp.status == 200

    alice_stream_resp = await mcp.core.handle(
        MCPHttpRequest(
            method="GET",
            path="/mcp",
            headers={
                "Accept": "text/event-stream",
                "MCP-Protocol-Version": "2025-11-25",
                "Mcp-Session-Id": alice_sid,
            },
            context=alice_ctx,
        )
    )
    bob_stream_resp = await mcp.core.handle(
        MCPHttpRequest(
            method="GET",
            path="/mcp",
            headers={
                "Accept": "text/event-stream",
                "MCP-Protocol-Version": "2025-11-25",
                "Mcp-Session-Id": bob_sid,
            },
            context=bob_ctx,
        )
    )
    alice_stream = cast("AsyncIterator[bytes]", alice_stream_resp.stream)
    bob_stream = cast("AsyncIterator[bytes]", bob_stream_resp.stream)

    try:
        call_resp = await mcp.core.handle(
            MCPHttpRequest(
                method="POST",
                path="/mcp",
                headers={
                    "Accept": "application/json, text/event-stream",
                    "MCP-Protocol-Version": "2025-11-25",
                    "Mcp-Session-Id": alice_sid,
                },
                body=encode_json_bytes(
                    {
                        "jsonrpc": "2.0",
                        "id": 11,
                        "method": "tools/call",
                        "params": {"name": "emit_all", "arguments": {}, "_meta": {"progressToken": "prog-1"}},
                    }
                ),
                context=alice_ctx,
            )
        )
        assert call_resp.status == 200
        post_stream = cast("AsyncIterator[bytes]", call_resp.stream)
        progress_frames: list[dict[str, Any]] = []
        final_result: dict[str, Any] | None = None
        async for chunk in post_stream:
            for _, data in sse_events(chunk, flush_at_end=True):
                if not data.strip():
                    continue
                parsed = decode_json(data.encode("utf-8"))
                if parsed.get("method") == "notifications/progress":
                    progress_frames.append(parsed["params"])
                elif parsed.get("id") == 11:
                    final_result = parsed["result"]

        assert final_result is not None
        assert final_result["content"][0]["text"] == "0,0,0,1,1"
        assert [frame["message"] for frame in progress_frames] == ["step-1", "step-2"]
        assert progress_frames[0]["progressToken"] == "prog-1"

        received_logs: list[dict[str, Any]] = []
        with anyio.fail_after(2.0):
            while len(received_logs) < 2:
                chunk = await anext(alice_stream)
                for _, data in sse_events(chunk, flush_at_end=True):
                    if data.strip():
                        received_logs.append(decode_json(data.encode("utf-8")))
        assert [(item["params"]["level"], item["params"]["data"]) for item in received_logs] == [
            ("warning", "w-msg"),
            ("error", "e-msg"),
        ]

        bob_leaked = False
        with anyio.move_on_after(0.05):
            await anext(bob_stream)
            bob_leaked = True
        assert bob_leaked is False
    finally:
        await cast("Any", alice_stream).aclose()
        await cast("Any", bob_stream).aclose()


@pytest.mark.anyio
async def test_mcp_context_read_resource_enforces_caller_identity_and_guards() -> None:
    """ctx.read_resource enforces caller identity and configured resource guards."""
    mcp = MCPServer("guarded-res")

    @mcp.resource("secret://vault", guards=(RequireRoles("admin"),))
    async def read_vault(ctx: MCPContext) -> str:
        return f"vault-for:{ctx.identity.user_id}"

    @mcp.tool
    async def inspect_vault(ctx: MCPContext) -> str:
        result = await ctx.read_resource("secret://vault")
        return str(result["contents"][0]["text"])

    viewer = AgentContext(identity=CallerIdentity(user_id="viewer-1", roles=("viewer",)))
    admin = AgentContext(identity=CallerIdentity(user_id="admin-1", roles=("admin",)))

    hdrs, body = _stateless_request("tools/call", params={"name": "inspect_vault", "arguments": {}})
    denied = await mcp.core.handle(MCPHttpRequest(method="POST", path="/mcp", headers=hdrs, body=body, context=viewer))
    assert denied.status == 200
    assert decode_json(denied.body)["error"]["code"] == PERMISSION_DENIED

    allowed = await mcp.core.handle(MCPHttpRequest(method="POST", path="/mcp", headers=hdrs, body=body, context=admin))
    assert allowed.status == 200
    assert decode_json(allowed.body)["result"]["content"][0]["text"] == "vault-for:admin-1"


@pytest.mark.anyio
async def test_mcp_context_elicit_sample_roots_and_state_in_stateless_mrtr() -> None:
    """MCPContext helpers suspend and resume cleanly across multi-round 2026-07-28 MRTR calls."""
    mcp = MCPServer("mrtr-ctx", config=MCPConfig(continuation=MRTRManager()))

    @mcp.tool
    async def workflow_tool(target: str, ctx: MCPContext) -> dict[str, Any]:
        if ctx.get_state("ticket") is None:
            ctx.set_state("ticket", f"tk-{target}")
        form_reply = await ctx.elicit(
            f"Choose env for {target}",
            schema={
                "type": "object",
                "properties": {"env": {"type": "string", "enum": ["staging", "prod"]}},
                "required": ["env"],
            },
        )
        url_reply = await ctx.elicit(
            "Approve OAuth login",
            mode="url",
            url="https://auth.example.test/consent",
            elicitation_id="oauth-1",
        )
        roots = await ctx.list_roots()
        sampled = await ctx.sample(
            f"Summarize {target}",
            max_tokens=128,
            tools=[{"name": "lookup", "description": "Lookup info", "inputSchema": {"type": "object"}}],
        )
        return {
            "ticket": ctx.get_state("ticket"),
            "env": form_reply["content"]["env"],
            "url_action": url_reply["action"],
            "root_count": len(roots),
            "model": sampled["model"],
        }

    caller = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="t1"))
    base_params: dict[str, Any] = {"name": "workflow_tool", "arguments": {"target": "api"}}

    h1, b1 = _stateless_with_caps("tools/call", params=base_params, capabilities=_FULL_CAPS, request_id=1)
    r1 = decode_json(
        (await mcp.core.handle(MCPHttpRequest(method="POST", path="/mcp", headers=h1, body=b1, context=caller))).body
    )["result"]
    assert r1["resultType"] == "input_required"
    assert r1["inputRequests"]["elicit_1"]["method"] == "elicitation/create"

    h2, b2 = _stateless_with_caps(
        "tools/call",
        params={
            **base_params,
            "requestState": r1["requestState"],
            "inputResponses": {"elicit_1": {"action": "accept", "content": {"env": "prod"}}},
        },
        capabilities=_FULL_CAPS,
        request_id=2,
    )
    r2 = decode_json(
        (await mcp.core.handle(MCPHttpRequest(method="POST", path="/mcp", headers=h2, body=b2, context=caller))).body
    )["result"]
    assert r2["resultType"] == "input_required"
    assert r2["inputRequests"]["elicit_2"]["params"]["mode"] == "url"
    assert r2["inputRequests"]["elicit_2"]["params"]["url"] == "https://auth.example.test/consent"

    h3, b3 = _stateless_with_caps(
        "tools/call",
        params={
            **base_params,
            "requestState": r2["requestState"],
            "inputResponses": {"elicit_2": {"action": "accept"}},
        },
        capabilities=_FULL_CAPS,
        request_id=3,
    )
    r3 = decode_json(
        (await mcp.core.handle(MCPHttpRequest(method="POST", path="/mcp", headers=h3, body=b3, context=caller))).body
    )["result"]
    assert r3["resultType"] == "input_required"
    assert r3["inputRequests"]["roots_3"]["method"] == "roots/list"

    h4, b4 = _stateless_with_caps(
        "tools/call",
        params={
            **base_params,
            "requestState": r3["requestState"],
            "inputResponses": {"roots_3": {"roots": [{"uri": "file:///workspace"}]}},
        },
        capabilities=_FULL_CAPS,
        request_id=4,
    )
    r4 = decode_json(
        (await mcp.core.handle(MCPHttpRequest(method="POST", path="/mcp", headers=h4, body=b4, context=caller))).body
    )["result"]
    assert r4["resultType"] == "input_required"
    assert r4["inputRequests"]["sample_4"]["method"] == "sampling/createMessage"
    assert r4["inputRequests"]["sample_4"]["params"]["tools"][0]["name"] == "lookup"

    h5, b5 = _stateless_with_caps(
        "tools/call",
        params={
            **base_params,
            "requestState": r4["requestState"],
            "inputResponses": {
                "sample_4": {
                    "role": "assistant",
                    "model": "gemini-3-flash",
                    "content": {"type": "text", "text": "Ready"},
                }
            },
        },
        capabilities=_FULL_CAPS,
        request_id=5,
    )
    r5 = decode_json(
        (await mcp.core.handle(MCPHttpRequest(method="POST", path="/mcp", headers=h5, body=b5, context=caller))).body
    )["result"]
    assert r5["structuredContent"] == {
        "ticket": "tk-api",
        "env": "prod",
        "url_action": "accept",
        "root_count": 1,
        "model": "gemini-3-flash",
    }

    no_tools_caps: dict[str, Any] = {"elicitation": {"form": {}, "url": {}}, "roots": {}, "sampling": {}}
    no_tools_h, no_tools_b = _stateless_with_caps(
        "tools/call",
        params={
            **base_params,
            "requestState": r3["requestState"],
            "inputResponses": {"roots_3": {"roots": []}},
        },
        capabilities=no_tools_caps,
        request_id=6,
    )
    rejected = decode_json(
        (
            await mcp.core.handle(
                MCPHttpRequest(method="POST", path="/mcp", headers=no_tools_h, body=no_tools_b, context=caller)
            )
        ).body
    )
    assert "error" in rejected


@pytest.mark.anyio
async def test_mcp_context_elicit_sample_roots_in_stateful_session() -> None:
    """In 2025-11-25 stateful sessions, MCPContext helpers dispatch directly over bidirectional server requests."""
    mcp = MCPServer("stateful-ctx")

    @mcp.tool
    async def stateful_workflow(ctx: MCPContext) -> dict[str, Any]:
        form_reply = await ctx.elicit(
            "Confirm region",
            schema={
                "type": "object",
                "properties": {"region": {"type": "string", "enum": ["us", "eu"]}},
                "required": ["region"],
            },
        )
        url_reply = await ctx.elicit("Link account", mode="url", url="https://idp.example.test/link")
        roots = await ctx.list_roots()
        sample = await ctx.sample("Write note", tools=[{"name": "ping", "inputSchema": {"type": "object"}}])
        return {
            "region": form_reply["content"]["region"],
            "url_action": url_reply["action"],
            "roots": [r["uri"] for r in roots],
            "model": sample["model"],
        }

    caller = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="t1"))
    sid = await _init_session(mcp.core, capabilities=_FULL_CAPS, context=caller)

    call_resp = await mcp.core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            headers={
                "Accept": "application/json, text/event-stream",
                "MCP-Protocol-Version": "2025-11-25",
                "Mcp-Session-Id": sid,
            },
            body=encode_json_bytes(
                {"jsonrpc": "2.0", "id": 21, "method": "tools/call", "params": {"name": "stateful_workflow"}}
            ),
            context=caller,
        )
    )
    assert call_resp.status == 200
    assert call_resp.stream is not None
    stream = cast("AsyncIterator[bytes]", call_resp.stream)
    final_frame: dict[str, Any] | None = None

    async for chunk in stream:
        for _, data in sse_events(chunk, flush_at_end=True):
            if not data.strip():
                continue
            frame = decode_json(data.encode("utf-8"))
            method = frame.get("method")
            if method == "elicitation/create":
                if frame["params"].get("mode") == "url":
                    reply: dict[str, Any] = {"action": "accept"}
                else:
                    reply = {"action": "accept", "content": {"region": "eu"}}
                post_reply = await mcp.core.handle(
                    MCPHttpRequest(
                        method="POST",
                        path="/mcp",
                        headers={"MCP-Protocol-Version": "2025-11-25", "Mcp-Session-Id": sid},
                        body=encode_json_bytes({"jsonrpc": "2.0", "id": frame["id"], "result": reply}),
                        context=caller,
                    )
                )
                assert post_reply.status == 202
            elif method == "roots/list":
                post_reply = await mcp.core.handle(
                    MCPHttpRequest(
                        method="POST",
                        path="/mcp",
                        headers={"MCP-Protocol-Version": "2025-11-25", "Mcp-Session-Id": sid},
                        body=encode_json_bytes(
                            {"jsonrpc": "2.0", "id": frame["id"], "result": {"roots": [{"uri": "file:///repo"}]}}
                        ),
                        context=caller,
                    )
                )
                assert post_reply.status == 202
            elif method == "sampling/createMessage":
                post_reply = await mcp.core.handle(
                    MCPHttpRequest(
                        method="POST",
                        path="/mcp",
                        headers={"MCP-Protocol-Version": "2025-11-25", "Mcp-Session-Id": sid},
                        body=encode_json_bytes(
                            {
                                "jsonrpc": "2.0",
                                "id": frame["id"],
                                "result": {
                                    "role": "assistant",
                                    "model": "gemini-3-pro",
                                    "content": {"type": "text", "text": "done"},
                                },
                            }
                        ),
                        context=caller,
                    )
                )
                assert post_reply.status == 202
            elif frame.get("id") == 21:
                final_frame = frame

    assert final_frame is not None
    assert final_frame["result"]["structuredContent"] == {
        "region": "eu",
        "url_action": "accept",
        "roots": ["file:///repo"],
        "model": "gemini-3-pro",
    }


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["stateless", "stateful"])
async def test_declarative_elicit_annotations_across_protocol_eras(mode: str) -> None:
    """Annotated[T, Elicit(...)] triggers form and URL elicitation cleanly across stateless and stateful modes."""
    mcp = MCPServer("declarative-elicit", config=MCPConfig(continuation=MRTRManager()))

    @mcp.tool
    async def deploy(
        service: str,
        environment: Annotated[
            str,
            Elicit("Select target environment", schema={"type": "string", "enum": ["staging", "prod"]}),
        ],
        options: Annotated[_DeployOptions, Elicit("Deployment options")],
        approval: Annotated[dict[str, Any], Elicit("Authorize deploy", mode="url", url="https://auth.example.test/ok")],
        note: Annotated[str, Elicit("Optional note")] = "default-note",
    ) -> dict[str, Any]:
        return {
            "service": service,
            "environment": environment,
            "env_opt": options.env,
            "dry_run": options.dry_run,
            "approval": approval["action"],
            "note": note,
        }

    spec = mcp.registry.get_spec("deploy")
    assert spec is not None
    assert spec.input_schema.get("required") == ["service"]
    assert {"service", "environment", "options", "approval", "note"}.issubset(spec.input_schema["properties"])

    caller = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="t1"))

    direct_args = {
        "service": "web",
        "environment": "staging",
        "options": {"env": "staging", "dry_run": True},
        "approval": {"action": "accept"},
        "note": "direct",
    }
    direct_h, direct_b = _stateless_request("tools/call", params={"name": "deploy", "arguments": direct_args})
    direct_resp = decode_json(
        (
            await mcp.core.handle(
                MCPHttpRequest(method="POST", path="/mcp", headers=direct_h, body=direct_b, context=caller)
            )
        ).body
    )
    assert direct_resp["result"]["structuredContent"] == {
        "service": "web",
        "environment": "staging",
        "env_opt": "staging",
        "dry_run": True,
        "approval": "accept",
        "note": "direct",
    }

    if mode == "stateless":
        base_params: dict[str, Any] = {"name": "deploy", "arguments": {"service": "billing"}}
        h1, b1 = _stateless_with_caps("tools/call", params=base_params, capabilities=_FULL_CAPS, request_id=1)
        r1 = decode_json(
            (
                await mcp.core.handle(MCPHttpRequest(method="POST", path="/mcp", headers=h1, body=b1, context=caller))
            ).body
        )["result"]
        assert r1["resultType"] == "input_required"
        assert set(r1["inputRequests"]) == {"environment", "options", "approval", "note"}
        assert r1["inputRequests"]["approval"]["params"]["mode"] == "url"

        h2, b2 = _stateless_with_caps(
            "tools/call",
            params={
                **base_params,
                "requestState": r1["requestState"],
                "inputResponses": {
                    "environment": {"action": "accept", "content": {"environment": "prod"}},
                    "options": {"action": "accept", "content": {"env": "prod", "dry_run": False}},
                    "approval": {"action": "accept"},
                    "note": {"action": "decline"},
                },
            },
            capabilities=_FULL_CAPS,
            request_id=2,
        )
        r2 = decode_json(
            (
                await mcp.core.handle(MCPHttpRequest(method="POST", path="/mcp", headers=h2, body=b2, context=caller))
            ).body
        )["result"]
        assert r2["structuredContent"] == {
            "service": "billing",
            "environment": "prod",
            "env_opt": "prod",
            "dry_run": False,
            "approval": "accept",
            "note": "default-note",
        }

        h3, b3 = _stateless_with_caps("tools/call", params=base_params, capabilities=_FULL_CAPS, request_id=3)
        r3 = decode_json(
            (
                await mcp.core.handle(MCPHttpRequest(method="POST", path="/mcp", headers=h3, body=b3, context=caller))
            ).body
        )["result"]
        h4, b4 = _stateless_with_caps(
            "tools/call",
            params={
                **base_params,
                "requestState": r3["requestState"],
                "inputResponses": {
                    "environment": {"action": "decline"},
                    "options": {"action": "accept", "content": {"env": "prod", "dry_run": False}},
                    "approval": {"action": "accept"},
                    "note": {"action": "decline"},
                },
            },
            capabilities=_FULL_CAPS,
            request_id=4,
        )
        declined_resp = decode_json(
            (
                await mcp.core.handle(MCPHttpRequest(method="POST", path="/mcp", headers=h4, body=b4, context=caller))
            ).body
        )
        assert declined_resp["error"]["code"] == INVALID_PARAMS
    else:
        sid = await _init_session(mcp.core, capabilities=_FULL_CAPS, context=caller)
        resp = await mcp.core.handle(
            MCPHttpRequest(
                method="POST",
                path="/mcp",
                headers={
                    "Accept": "application/json, text/event-stream",
                    "MCP-Protocol-Version": "2025-11-25",
                    "Mcp-Session-Id": sid,
                },
                body=encode_json_bytes(
                    {
                        "jsonrpc": "2.0",
                        "id": 31,
                        "method": "tools/call",
                        "params": {"name": "deploy", "arguments": {"service": "billing"}},
                    }
                ),
                context=caller,
            )
        )
        assert resp.stream is not None
        stream = cast("AsyncIterator[bytes]", resp.stream)
        final_frame: dict[str, Any] | None = None
        async for chunk in stream:
            for _, data in sse_events(chunk, flush_at_end=True):
                if not data.strip():
                    continue
                frame = decode_json(data.encode("utf-8"))
                if frame.get("method") == "elicitation/create":
                    msg = frame["params"]["message"]
                    if frame["params"].get("mode") == "url":
                        reply: dict[str, Any] = {"action": "accept"}
                    elif "environment" in msg:
                        reply = {"action": "accept", "content": {"environment": "prod"}}
                    elif "options" in msg:
                        reply = {"action": "accept", "content": {"env": "prod", "dry_run": False}}
                    else:
                        reply = {"action": "decline"}
                    ack = await mcp.core.handle(
                        MCPHttpRequest(
                            method="POST",
                            path="/mcp",
                            headers={"MCP-Protocol-Version": "2025-11-25", "Mcp-Session-Id": sid},
                            body=encode_json_bytes({"jsonrpc": "2.0", "id": frame["id"], "result": reply}),
                            context=caller,
                        )
                    )
                    assert ack.status == 202
                elif frame.get("id") == 31:
                    final_frame = frame

        assert final_frame is not None
        assert final_frame["result"]["structuredContent"] == {
            "service": "billing",
            "environment": "prod",
            "env_opt": "prod",
            "dry_run": False,
            "approval": "accept",
            "note": "default-note",
        }
