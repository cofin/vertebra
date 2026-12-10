"""Unit tests for bidirectional MCPMiddleware, ResponseLimitingMiddleware, and ResponseCachingMiddleware."""

from __future__ import annotations

from typing import Any, cast

import pytest

from tests.unit.agent.mcp._doubles import _init_session, _stateless_request
from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.agent.core.guards import PermissionDeniedError
from vertebra.agent.core.jsonrpc import JSONRPCError, JSONRPCException
from vertebra.agent.mcp import (
    PERMISSION_DENIED,
    MCPCallNext,
    MCPConfig,
    MCPContext,
    MCPHttpRequest,
    MCPMiddleware,
    MCPServer,
    ResponseCachingMiddleware,
    ResponseLimitingMiddleware,
)
from vertebra.agent.mcp.mrtr import MCPInputRequest, MCPInputRequired, MRTRManager
from vertebra.agent.mcp.protocol import CLIENT_CAPABILITIES_META
from vertebra.utils.serializers import decode_json, encode_json_bytes


class _TraceMiddleware(MCPMiddleware):
    """Recording middleware tracking onion order across all hooks."""

    def __init__(self, label: str, trace: list[str]) -> None:
        self.label = label
        self.trace = trace

    async def on_message(self, context: MCPContext, params: dict[str, Any], call_next: MCPCallNext) -> Any:
        self.trace.append(f"{self.label}:msg:before:{context.method}")
        if self.label == "m1":
            context.set_state("mw_tag", "from-m1")
        result = await call_next(context, params)
        self.trace.append(f"{self.label}:msg:after:{context.method}")
        return result

    async def on_call_tool(self, context: MCPContext, params: dict[str, Any], call_next: MCPCallNext) -> Any:
        self.trace.append(f"{self.label}:tool:before")
        result = await call_next(context, params)
        self.trace.append(f"{self.label}:tool:after")
        return result

    async def on_list_tools(self, context: MCPContext, params: dict[str, Any], call_next: MCPCallNext) -> Any:
        self.trace.append(f"{self.label}:list_tools:before")
        result = await call_next(context, params)
        self.trace.append(f"{self.label}:list_tools:after")
        return result

    async def on_read_resource(self, context: MCPContext, params: dict[str, Any], call_next: MCPCallNext) -> Any:
        self.trace.append(f"{self.label}:read_resource:before")
        result = await call_next(context, params)
        self.trace.append(f"{self.label}:read_resource:after")
        return result

    async def on_get_prompt(self, context: MCPContext, params: dict[str, Any], call_next: MCPCallNext) -> Any:
        self.trace.append(f"{self.label}:get_prompt:before")
        result = await call_next(context, params)
        self.trace.append(f"{self.label}:get_prompt:after")
        return result


@pytest.mark.anyio
@pytest.mark.parametrize("protocol", ["2026-07-28", "2025-11-25"])
async def test_middleware_runs_in_registration_order_across_hooks_and_protocol_eras(protocol: str) -> None:
    """MCPMiddleware runs in registration order for tools/call, tools/list, resources/read, and prompts/get."""
    trace: list[str] = []
    mcp = MCPServer("mw-order")
    mcp.add_middleware(_TraceMiddleware("m1", trace))
    mcp.add_middleware(_TraceMiddleware("m2", trace))

    @mcp.tool
    async def greet(name: str, ctx: MCPContext) -> str:
        trace.append(f"handler:greet:{ctx.get_state('mw_tag')}")
        return f"hello {name}"

    @mcp.resource("info://status")
    async def status() -> str:
        trace.append("handler:status")
        return "green"

    @mcp.prompt
    async def welcome(user: str) -> str:
        trace.append("handler:welcome")
        return f"Welcome {user}"

    sid = await _init_session(mcp.core) if protocol == "2025-11-25" else None

    async def _send(method: str, params: dict[str, Any], req_id: int) -> dict[str, Any]:
        if protocol == "2026-07-28":
            hdrs, body = _stateless_request(method, params=params, request_id=req_id)
        else:
            assert sid is not None
            hdrs = {"MCP-Protocol-Version": "2025-11-25", "Mcp-Session-Id": sid}
            body = encode_json_bytes({"jsonrpc": "2.0", "id": req_id, "method": method, "params": params})
        resp = await mcp.core.handle(MCPHttpRequest(method="POST", path="/mcp", headers=hdrs, body=body))
        assert resp.status == 200
        return cast("dict[str, Any]", decode_json(resp.body))

    trace.clear()
    tool_resp = await _send("tools/call", {"name": "greet", "arguments": {"name": "codex"}}, 1)
    assert tool_resp["result"]["content"][0]["text"] == "hello codex"
    assert trace == [
        "m1:msg:before:tools/call",
        "m1:tool:before",
        "m2:msg:before:tools/call",
        "m2:tool:before",
        "handler:greet:from-m1",
        "m2:tool:after",
        "m2:msg:after:tools/call",
        "m1:tool:after",
        "m1:msg:after:tools/call",
    ]

    trace.clear()
    listed = await _send("tools/list", {}, 2)
    assert [t["name"] for t in listed["result"]["tools"]] == ["greet"]
    assert trace == [
        "m1:msg:before:tools/list",
        "m1:list_tools:before",
        "m2:msg:before:tools/list",
        "m2:list_tools:before",
        "m2:list_tools:after",
        "m2:msg:after:tools/list",
        "m1:list_tools:after",
        "m1:msg:after:tools/list",
    ]

    trace.clear()
    read = await _send("resources/read", {"uri": "info://status"}, 3)
    assert read["result"]["contents"][0]["text"] == "green"
    assert trace == [
        "m1:msg:before:resources/read",
        "m1:read_resource:before",
        "m2:msg:before:resources/read",
        "m2:read_resource:before",
        "handler:status",
        "m2:read_resource:after",
        "m2:msg:after:resources/read",
        "m1:read_resource:after",
        "m1:msg:after:resources/read",
    ]

    trace.clear()
    prompt_out = await _send("prompts/get", {"name": "welcome", "arguments": {"user": "ada"}}, 4)
    assert prompt_out["result"]["messages"][0]["content"]["text"] == "Welcome ada"
    assert trace == [
        "m1:msg:before:prompts/get",
        "m1:get_prompt:before",
        "m2:msg:before:prompts/get",
        "m2:get_prompt:before",
        "handler:welcome",
        "m2:get_prompt:after",
        "m2:msg:after:prompts/get",
        "m1:get_prompt:after",
        "m1:msg:after:prompts/get",
    ]


@pytest.mark.anyio
async def test_middleware_short_circuit_param_mutation_and_exact_error_mapping() -> None:
    """Middleware can short-circuit, mutate params, and raise JSONRPCException or PermissionDeniedError cleanly."""
    handler_calls: list[str] = []

    class _ControlMiddleware(MCPMiddleware):
        async def on_call_tool(self, context: MCPContext, params: dict[str, Any], call_next: MCPCallNext) -> Any:
            args = dict(params.get("arguments") or {})
            mode = args.get("mode")
            if mode == "short":
                return {"content": [{"type": "text", "text": "short-circuited"}], "isError": False}
            if mode == "deny":
                raise PermissionDeniedError("Blocked by policy")
            if mode == "rpc_err":
                raise JSONRPCException(JSONRPCError(code=-32042, message="Custom error", data={"detail": "x"}))
            if mode == "rewrite":
                args["mode"] = "rewritten"
                return await call_next(context, {**params, "arguments": args})
            return await call_next(context, params)

    mcp = MCPServer("mw-control", middleware=(_ControlMiddleware(),))

    @mcp.tool
    def echo(mode: str) -> str:
        handler_calls.append(mode)
        return f"ran:{mode}"

    async def _invoke(mode: str, req_id: int) -> dict[str, Any]:
        hdrs, body = _stateless_request(
            "tools/call", params={"name": "echo", "arguments": {"mode": mode}}, request_id=req_id
        )
        resp = await mcp.core.handle(MCPHttpRequest(method="POST", path="/mcp", headers=hdrs, body=body))
        return cast("dict[str, Any]", decode_json(resp.body))

    short_resp = await _invoke("short", 1)
    assert short_resp["result"]["content"][0]["text"] == "short-circuited"
    assert handler_calls == []

    rewrite_resp = await _invoke("rewrite", 2)
    assert rewrite_resp["result"]["content"][0]["text"] == "ran:rewritten"
    assert handler_calls == ["rewritten"]

    deny_resp = await _invoke("deny", 3)
    assert deny_resp["error"]["code"] == PERMISSION_DENIED
    assert deny_resp["error"]["message"] == "Blocked by policy"
    assert deny_resp["error"]["data"]["tool"] == "echo"

    rpc_resp = await _invoke("rpc_err", 4)
    assert rpc_resp["error"] == {"code": -32042, "message": "Custom error", "data": {"detail": "x"}}


@pytest.mark.anyio
async def test_empty_middleware_skips_wrapper_allocation_fast_path(monkeypatch: pytest.MonkeyPatch) -> None:
    """When middleware is empty, MCPCore dispatches directly via router without entering _dispatch_with_middleware."""
    mcp = MCPServer("fast-path")
    assert mcp.middleware == ()

    @mcp.tool
    def ping() -> str:
        return "pong"

    async def _unexpected(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("_dispatch_with_middleware should not be invoked when middleware is empty")

    monkeypatch.setattr(mcp.core, "_dispatch_with_middleware", _unexpected)
    hdrs, body = _stateless_request("tools/call", params={"name": "ping", "arguments": {}})
    resp = await mcp.core.handle(MCPHttpRequest(method="POST", path="/mcp", headers=hdrs, body=body))
    assert resp.status == 200
    assert decode_json(resp.body)["result"]["content"][0]["text"] == "pong"


@pytest.mark.anyio
async def test_response_limiting_middleware_truncates_tool_and_resource_payloads() -> None:
    """ResponseLimitingMiddleware keeps small payloads intact and caps oversized payloads within max_bytes."""
    limit = 260
    mcp = MCPServer("limiter", middleware=(ResponseLimitingMiddleware(max_bytes=limit),))

    @mcp.tool
    def small_tool() -> dict[str, str]:
        return {"ok": "yes"}

    @mcp.tool
    def large_tool() -> dict[str, str]:
        return {"blob": 'quote"🚀' * 200}

    @mcp.resource("doc://large")
    def large_doc() -> str:
        return "line\n" * 500

    sid = await _init_session(mcp.core)
    base_headers = {"MCP-Protocol-Version": "2025-11-25", "Mcp-Session-Id": sid}

    small_resp = decode_json(
        (
            await mcp.core.handle(
                MCPHttpRequest(
                    method="POST",
                    path="/mcp",
                    headers=base_headers,
                    body=encode_json_bytes(
                        {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "small_tool"}}
                    ),
                )
            )
        ).body
    )["result"]
    assert small_resp["structuredContent"] == {"ok": "yes"}

    large_resp = decode_json(
        (
            await mcp.core.handle(
                MCPHttpRequest(
                    method="POST",
                    path="/mcp",
                    headers=base_headers,
                    body=encode_json_bytes(
                        {"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "large_tool"}}
                    ),
                )
            )
        ).body
    )["result"]
    assert "structuredContent" not in large_resp
    assert large_resp["content"][0]["text"].endswith("...[truncated]")
    assert len(encode_json_bytes(large_resp)) <= limit

    res_resp = decode_json(
        (
            await mcp.core.handle(
                MCPHttpRequest(
                    method="POST",
                    path="/mcp",
                    headers=base_headers,
                    body=encode_json_bytes(
                        {"jsonrpc": "2.0", "id": 3, "method": "resources/read", "params": {"uri": "doc://large"}}
                    ),
                )
            )
        ).body
    )["result"]
    assert res_resp["contents"][0]["text"].endswith("...[truncated]")
    assert len(encode_json_bytes(res_resp)) <= limit


@pytest.mark.anyio
async def test_response_caching_middleware_enforces_ttl_and_strict_tenant_isolation() -> None:
    """ResponseCachingMiddleware respects TTL, never leaks across tenants/roles, and skips errors/MRTR."""
    now = [100.0]
    cache_mw = ResponseCachingMiddleware(ttl_seconds=30.0, clock=lambda: now[0])
    mcp = MCPServer("cache-srv", config=MCPConfig(continuation=MRTRManager()), middleware=(cache_mw,))
    tool_invocations: list[tuple[str, str]] = []
    fail_next = [False]

    @mcp.tool
    def tenant_secret(key: str, ctx: MCPContext) -> dict[str, Any]:
        owner = f"{ctx.identity.tenant_id}:{ctx.identity.user_id}:{','.join(ctx.identity.roles)}"
        tool_invocations.append((owner, key))
        if fail_next[0]:
            raise RuntimeError("transient error")
        return {"owner": owner, "key": key, "call_number": len(tool_invocations)}

    @mcp.tool
    def elicit_tool() -> MCPInputRequired:
        return MCPInputRequired(
            input_requests={
                "confirm": MCPInputRequest(
                    method="elicitation/create",
                    params={
                        "mode": "form",
                        "message": "Continue?",
                        "requestedSchema": {
                            "type": "object",
                            "properties": {"ok": {"type": "boolean"}},
                            "required": ["ok"],
                        },
                    },
                )
            }
        )

    alice_t1 = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="t1", roles=("viewer",)))
    alice_t2 = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="t2", roles=("viewer",)))
    alice_t1_admin = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="t1", roles=("admin",)))
    bob_t1 = AgentContext(identity=CallerIdentity(user_id="bob", tenant_id="t1", roles=("viewer",)))

    async def _call_secret(ctx: AgentContext, req_id: int) -> dict[str, Any]:
        hdrs, body = _stateless_request(
            "tools/call",
            params={"name": "tenant_secret", "arguments": {"key": "k1"}},
            request_id=req_id,
        )
        resp = await mcp.core.handle(MCPHttpRequest(method="POST", path="/mcp", headers=hdrs, body=body, context=ctx))
        return cast("dict[str, Any]", decode_json(resp.body)["result"])

    r1 = await _call_secret(alice_t1, 1)
    r2 = await _call_secret(alice_t1, 2)
    assert r1["structuredContent"] == {"owner": "t1:alice:viewer", "key": "k1", "call_number": 1}
    assert r2["structuredContent"] == {"owner": "t1:alice:viewer", "key": "k1", "call_number": 1}
    assert len(tool_invocations) == 1

    r_t2 = await _call_secret(alice_t2, 3)
    assert r_t2["structuredContent"] == {"owner": "t2:alice:viewer", "key": "k1", "call_number": 2}
    r_bob = await _call_secret(bob_t1, 4)
    assert r_bob["structuredContent"] == {"owner": "t1:bob:viewer", "key": "k1", "call_number": 3}
    r_admin = await _call_secret(alice_t1_admin, 5)
    assert r_admin["structuredContent"] == {"owner": "t1:alice:admin", "key": "k1", "call_number": 4}
    assert len(tool_invocations) == 4

    now[0] = 135.0
    r_expired = await _call_secret(alice_t1, 6)
    assert r_expired["structuredContent"] == {"owner": "t1:alice:viewer", "key": "k1", "call_number": 5}

    cache_mw.clear()
    fail_next[0] = True
    r_err = await _call_secret(alice_t1, 7)
    assert r_err["isError"] is True
    fail_next[0] = False
    r_recovered = await _call_secret(alice_t1, 8)
    assert r_recovered["isError"] is False
    assert r_recovered["structuredContent"]["call_number"] == 7

    elicit_hdrs, elicit_body = _stateless_request(
        "tools/call",
        params={
            "name": "elicit_tool",
            "arguments": {},
            "_meta": {CLIENT_CAPABILITIES_META: {"elicitation": {"form": {}}}},
        },
        request_id=9,
    )
    e1 = decode_json(
        (
            await mcp.core.handle(
                MCPHttpRequest(method="POST", path="/mcp", headers=elicit_hdrs, body=elicit_body, context=alice_t1)
            )
        ).body
    )["result"]
    e2 = decode_json(
        (
            await mcp.core.handle(
                MCPHttpRequest(method="POST", path="/mcp", headers=elicit_hdrs, body=elicit_body, context=alice_t1)
            )
        ).body
    )["result"]
    assert e1["resultType"] == "input_required"
    assert e2["resultType"] == "input_required"
    assert e1["requestState"] != e2["requestState"]
