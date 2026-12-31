"""Unit tests for multi-transport MCPClient, CallToolResult, InMemory, Stdio, StreamableHTTP, and MultiServer transports."""

import asyncio
import inspect
import logging
import sys
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from typing import Any

import msgspec
import pytest

from vertebra.agent.core.context import current_agent_context
from vertebra.agent.core.schema import tool
from vertebra.agent.mcp import MCPCore, MCPInputRequest, MCPInputRequired, ToolRegistry
from vertebra.agent.mcp.client import (
    CallToolResult,
    MCPClient,
    MCPClientError,
    MCPStreamableHttpClient,
    MCPTransport,
    validate_mcp_server_url,
)
from vertebra.agent.mcp.context import MCPContext
from vertebra.agent.mcp.models import MCPConfig, MCPHttpRequest
from vertebra.agent.mcp.mrtr import CONTINUATION_CONTEXT_KEY
from vertebra.agent.mcp.server import MCPServer
from vertebra.agent.mcp.stdio import run_stdio_server
from vertebra.agent.mcp.transports import (
    InMemoryMCPTransport,
    MultiServerMCPTransport,
    StdioMCPTransport,
    StdioServerConfig,
    parse_mcp_servers_config,
)
from vertebra.agent.mcp.transports.mixin import MAX_SERVER_REQUEST_TASKS
from vertebra.utils.concurrency import MemoryReceiveStream, MemorySendStream, TaskGroup, create_memory_channel
from vertebra.utils.serializers import decode_json, encode_json_bytes


class _CalcOutput(msgspec.Struct, frozen=True):
    """Structured output returned by sample calculation tools."""

    total: int
    label: str


class _WorkflowSummary(msgspec.Struct, frozen=True):
    """Structured output returned by bidirectional callback workflow tools."""

    region: str
    url_action: str
    roots: list[str]
    model: str
    lifespan_env: str


def _make_in_memory_http_transport(server: MCPServer) -> Any:
    """Build a zero-socket 4-argument HTTP transport callable wired directly to ``server.core``."""
    server.core.require_python_streams()

    async def _transport(
        method: str,
        _url: str,
        headers: Mapping[str, str],
        body: bytes,
    ) -> tuple[int, dict[str, str], Any]:
        resp = await server.core.handle(
            MCPHttpRequest(
                method=method,
                path=server.config.path,
                headers=headers,
                body=body,
            )
        )
        content: Any = resp.stream if resp.stream is not None else resp.body
        return resp.status, dict(resp.headers), content

    return _transport


def _build_rich_server(lifespan_events: list[str] | None = None) -> MCPServer:
    """Create a full-featured ``MCPServer`` covering tools, resources, templates, prompts, completions, and callbacks."""

    @asynccontextmanager
    async def _lifespan(_srv: MCPServer) -> AsyncIterator[dict[str, str]]:
        if lifespan_events is not None:
            lifespan_events.append("enter")
        try:
            yield {"env": "staging-eu"}
        finally:
            if lifespan_events is not None:
                lifespan_events.append("exit")

    mcp = MCPServer(
        "rich-demo",
        version="1.2.3",
        instructions="Demo instructions",
        lifespan=_lifespan if lifespan_events is not None else None,
        config=MCPConfig(default_log_level="info", sse_heartbeat_seconds=5.0),
    )

    @mcp.tool
    async def sum_labeled(a: int, b: int, label: str = "sum") -> dict[str, Any]:
        """Add two integers and return a structured result."""
        return {"total": a + b, "label": label}

    @mcp.tool
    async def plain_echo(message: str) -> str:
        """Echo plain text back to the caller."""
        return f"echo:{message}"

    @mcp.tool
    async def interactive_workflow(ctx: MCPContext) -> dict[str, Any]:
        """Exercise logging, progress, elicitation, roots, and sampling over the active transport."""
        await ctx.debug("filtered-out", logger="demo")
        await ctx.info("workflow-started", logger="demo")
        await ctx.report_progress(1, total=2, message="halfway")
        form_reply = await ctx.elicit(
            "Choose deployment region",
            schema={
                "type": "object",
                "properties": {"region": {"type": "string", "enum": ["us", "eu"]}},
                "required": ["region"],
            },
        )
        url_reply = await ctx.elicit("Approve link", mode="url", url="https://auth.example.test/approve")
        roots = await ctx.list_roots()
        sampled = await ctx.sample(
            "Summarize workflow",
            max_tokens=64,
            tools=[{"name": "lookup", "inputSchema": {"type": "object"}}],
        )
        await ctx.report_progress(2, total=2, message="done")
        lifespan_env = ctx.lifespan["env"] if isinstance(ctx.lifespan, Mapping) else "none"
        return {
            "region": form_reply["content"]["region"],
            "url_action": url_reply["action"],
            "roots": [r["uri"] for r in roots],
            "model": sampled["model"],
            "lifespan_env": lifespan_env,
        }

    @mcp.resource("mem://guide", description="Static guide document")
    def read_guide() -> str:
        return "Vertebra MCP Guide"

    @mcp.resource("mem://items/{item_id}", description="Dynamic item template")
    def read_item(item_id: str) -> str:
        return f"item:{item_id}"

    @mcp.prompt
    def review_prompt(topic: str) -> str:
        """Generate a review prompt for a topic."""
        return f"Please review {topic}."

    @mcp.completion("review_prompt")
    def complete_topic(arg_name: str, arg_value: str) -> list[str]:
        candidates = ["security", "scalability", "serialization"]
        return [item for item in candidates if item.startswith(arg_value)]

    @mcp.completion("mem://items/{item_id}")
    def complete_item(arg_name: str, arg_value: str) -> list[str]:
        candidates = ["alpha", "alpine", "beta"]
        return [item for item in candidates if item.startswith(arg_value)]

    return mcp


def test_call_tool_result_text_and_typed_decoding() -> None:
    """CallToolResult joins text blocks cleanly and decodes structured or JSON text payloads."""
    structured = CallToolResult.from_raw(
        {
            "content": [
                {"type": "text", "text": "ignored-when-structured"},
                {"type": "image", "data": "AA==", "mimeType": "image/png"},
            ],
            "structuredContent": {"total": 15, "label": "ok"},
            "isError": False,
            "_meta": {"source": "unit"},
        }
    )
    assert structured.text == "ignored-when-structured"
    assert structured.is_error is False
    assert structured.meta == {"source": "unit"}
    assert structured.decode(_CalcOutput) == _CalcOutput(total=15, label="ok")

    multi_text = CallToolResult.from_raw(
        {
            "content": [
                {"type": "text", "text": "line-1"},
                {"type": "resource_link", "uri": "mem://skip"},
                {"type": "text", "text": "line-2"},
            ],
            "isError": True,
        }
    )
    assert multi_text.text == "line-1\nline-2"
    assert multi_text.is_error is True
    assert multi_text.decode(str) == "line-1\nline-2"

    json_text = CallToolResult.from_raw({"content": [{"type": "text", "text": '{"total": 9, "label": "json"}'}]})
    assert json_text.decode(_CalcOutput) == _CalcOutput(total=9, label="json")

    falsy_structured = CallToolResult(structured_content=0)
    assert falsy_structured.decode(int) == 0

    empty = CallToolResult()
    assert empty.text == ""
    with pytest.raises(ValueError, match="neither structured_content nor text"):
        empty.decode(_CalcOutput)


async def test_in_memory_transport_full_roundtrip_lifespan_and_callbacks() -> None:
    """MCPClient(MCPServer) drives all protocol methods, lifespan, notifications, and callbacks with zero sockets."""
    lifespan_events: list[str] = []
    server = _build_rich_server(lifespan_events)

    logs: list[dict[str, Any]] = []
    progress_updates: list[dict[str, Any]] = []
    notifications: list[dict[str, Any]] = []
    resource_updated = asyncio.Event()

    async def _elicit(params: dict[str, Any]) -> dict[str, Any]:
        if params.get("mode") == "url":
            return {"action": "accept"}
        return {"action": "accept", "content": {"region": "eu"}}

    async def _sample(params: dict[str, Any]) -> dict[str, Any]:
        assert params["tools"][0]["name"] == "lookup"
        return {
            "role": "assistant",
            "model": "gemini-3-pro",
            "content": {"type": "text", "text": "All good"},
        }

    def _on_notification(frame: dict[str, Any]) -> None:
        notifications.append(frame)
        if frame.get("method") == "notifications/resources/updated":
            resource_updated.set()

    async with MCPClient(
        server,
        sampling_handler=_sample,
        elicitation_handler=_elicit,
        roots=["file:///workspace/repo"],
        log_handler=logs.append,
        progress_handler=progress_updates.append,
        on_notification=_on_notification,
    ) as client:
        assert isinstance(client.transport, InMemoryMCPTransport)
        assert isinstance(client.transport, MCPTransport)
        assert lifespan_events == ["enter"]

        init = await client.initialize()
        assert init["serverInfo"]["name"] == "rich-demo"
        assert await client.ping() == {}

        tools = await client.list_tools()
        tool_names = {item["name"] for item in tools["tools"]}
        assert {"sum_labeled", "plain_echo", "interactive_workflow"} <= tool_names

        calc = await client.call_tool("sum_labeled", {"a": 4, "b": 6, "label": "ten"})
        assert isinstance(calc, CallToolResult)
        assert calc.decode(_CalcOutput) == _CalcOutput(total=10, label="ten")

        echoed = await client.call_tool("plain_echo", {"message": "hello"})
        assert echoed.text == "echo:hello"

        workflow = await client.call_tool("interactive_workflow")
        assert workflow.decode(_WorkflowSummary) == _WorkflowSummary(
            region="eu",
            url_action="accept",
            roots=["file:///workspace/repo"],
            model="gemini-3-pro",
            lifespan_env="staging-eu",
        )
        assert [entry["data"] for entry in logs] == ["workflow-started"]
        assert [(item["progress"], item["total"], item["message"]) for item in progress_updates] == [
            (1, 2, "halfway"),
            (2, 2, "done"),
        ]

        resources = await client.list_resources()
        assert [item["uri"] for item in resources["resources"]] == ["mem://guide"]
        guide = await client.read_resource("mem://guide")
        assert guide["contents"][0]["text"] == "Vertebra MCP Guide"

        templates = await client.list_resource_templates()
        assert [item["uriTemplate"] for item in templates["resourceTemplates"]] == ["mem://items/{item_id}"]
        item_res = await client.read_resource("mem://items/42")
        assert item_res["contents"][0]["text"] == "item:42"

        prompts = await client.list_prompts()
        assert [item["name"] for item in prompts["prompts"]] == ["review_prompt"]
        rendered = await client.get_prompt("review_prompt", {"topic": "typing"})
        assert rendered["messages"][0]["content"]["text"] == "Please review typing."

        prompt_comp = await client.complete(
            {"type": "ref/prompt", "name": "review_prompt"},
            {"name": "topic", "value": "se"},
        )
        assert prompt_comp["completion"]["values"] == ["security", "serialization"]

        res_comp = await client.complete(
            {"type": "ref/resource", "uri": "mem://items/{item_id}"},
            {"name": "item_id", "value": "alp"},
        )
        assert res_comp["completion"]["values"] == ["alpha", "alpine"]

        await client.subscribe_resource("mem://guide")
        delivered = await server.core.notify_resource_updated("mem://guide")
        assert delivered == 1
        async with asyncio.timeout(2.0):
            await resource_updated.wait()
        await client.unsubscribe_resource("mem://guide")

        listen_events: list[dict[str, Any]] = []

        async def _consume_listen() -> None:
            async for frame in client.subscriptions_listen(resource_subscriptions=["mem://guide"]):
                listen_events.append(frame)
                if frame.get("method") == "notifications/subscriptions/acknowledged":
                    await server.core.notify_resource_updated("mem://guide")
                elif frame.get("method") == "notifications/resources/updated":
                    return

        async with asyncio.timeout(2.0):
            await _consume_listen()
        assert [evt["method"] for evt in listen_events] == [
            "notifications/subscriptions/acknowledged",
            "notifications/resources/updated",
        ]

    assert lifespan_events == ["enter", "exit"]
    with pytest.raises(MCPClientError, match="closed"):
        await client.ping()


@pytest.mark.parametrize("target_kind", ["server", "core", "http_handler"])
async def test_mcp_client_auto_infers_in_memory_targets(target_kind: str) -> None:
    """MCPClient auto-infers InMemoryMCPTransport for MCPServer, MCPCore, and MCPHttpHandler."""
    server = _build_rich_server()
    target_map: dict[str, Any] = {
        "server": server,
        "core": server.core,
        "http_handler": server.http_handler,
    }
    async with MCPClient(target_map[target_kind]) as client:
        assert isinstance(client.transport, InMemoryMCPTransport)
        res = await client.call_tool("plain_echo", {"message": target_kind})
        assert res.text == f"echo:{target_kind}"


_STDIO_SERVER_SCRIPT = """
import os
import sys
from vertebra.utils.serializers import decode_json, encode_json_bytes

def send(obj):
    sys.stdout.buffer.write(encode_json_bytes(obj) + b"\\n")
    sys.stdout.buffer.flush()

def read_frame():
    raw = sys.stdin.buffer.readline()
    if not raw:
        return None
    return decode_json(raw.strip())

sys.stderr.write("stdio-server-ready\\n")
sys.stderr.flush()

while True:
    frame = read_frame()
    if frame is None:
        break
    method = frame.get("method")
    req_id = frame.get("id")
    params = frame.get("params") or {}
    if method == "initialize":
        send({
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocolVersion": params.get("protocolVersion", "2025-11-25"),
                "capabilities": {"tools": {}, "resources": {"subscribe": True}, "prompts": {}, "logging": {}},
                "serverInfo": {"name": "inline-stdio", "version": "1.0.0"},
            },
        })
    elif method == "notifications/initialized":
        continue
    elif method == "ping":
        send({"jsonrpc": "2.0", "id": req_id, "result": {}})
    elif method == "tools/list":
        send({
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "tools": [
                    {"name": "large_blob", "description": "Return >64KiB payload", "inputSchema": {"type": "object"}},
                    {"name": "callback_tool", "description": "Invoke client callbacks", "inputSchema": {"type": "object"}},
                    {"name": "read_env", "description": "Return env value", "inputSchema": {"type": "object"}},
                ]
            },
        })
    elif method == "tools/call":
        name = params.get("name")
        args = params.get("arguments") or {}
        if name == "large_blob":
            size = int(args.get("size", 131072))
            send({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {"content": [{"type": "text", "text": "X" * size}]},
            })
        elif name == "read_env":
            key = str(args.get("key", ""))
            send({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {"content": [{"type": "text", "text": os.environ.get(key, "")}]},
            })
        elif name == "callback_tool":
            send({
                "jsonrpc": "2.0",
                "method": "notifications/message",
                "params": {"level": "info", "data": "stdio-log"},
            })
            meta = params.get("_meta") or {}
            token = meta.get("progressToken", "p1")
            send({
                "jsonrpc": "2.0",
                "method": "notifications/progress",
                "params": {"progressToken": token, "progress": 1, "total": 1, "message": "complete"},
            })
            send({
                "jsonrpc": "2.0",
                "id": "srv-roots-1",
                "method": "roots/list",
                "params": {},
            })
            roots_resp = read_frame()
            send({
                "jsonrpc": "2.0",
                "id": "srv-sample-2",
                "method": "sampling/createMessage",
                "params": {
                    "messages": [{"role": "user", "content": {"type": "text", "text": "hi"}}],
                    "maxTokens": 32,
                },
            })
            sample_resp = read_frame()
            send({
                "jsonrpc": "2.0",
                "id": "srv-elicit-3",
                "method": "elicitation/create",
                "params": {
                    "mode": "form",
                    "message": "Confirm",
                    "requestedSchema": {"type": "object", "properties": {"ok": {"type": "boolean"}}, "required": ["ok"]},
                },
            })
            elicit_resp = read_frame()
            send({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": "ok"}],
                    "structuredContent": {
                        "roots": [r["uri"] for r in roots_resp["result"]["roots"]],
                        "model": sample_resp["result"]["model"],
                        "accepted": elicit_resp["result"]["content"]["ok"],
                    },
                },
            })
"""


_IGNORE_SIGTERM_SCRIPT = """
import signal
import sys
import time
from vertebra.utils.serializers import decode_json, encode_json_bytes

signal.signal(signal.SIGTERM, signal.SIG_IGN)
raw = sys.stdin.buffer.readline()
if raw:
    frame = decode_json(raw.strip())
    sys.stdout.buffer.write(
        encode_json_bytes({
            "jsonrpc": "2.0",
            "id": frame["id"],
            "result": {"protocolVersion": "2025-11-25", "capabilities": {}, "serverInfo": {"name": "stubborn", "version": "0.1"}},
        }) + b"\\n"
    )
    sys.stdout.buffer.flush()
time.sleep(30)
"""


async def test_stdio_transport_real_subprocess_large_frame_callbacks_and_close_guard() -> None:
    """StdioMCPTransport runs a real Python subprocess handling >64 KiB frames, callbacks, stderr capture, and close guards."""
    logs: list[dict[str, Any]] = []
    progress: list[dict[str, Any]] = []

    async def _sample(_params: dict[str, Any]) -> dict[str, Any]:
        return {
            "role": "assistant",
            "model": "stdio-test-model",
            "content": {"type": "text", "text": "sampled"},
        }

    async def _elicit(_params: dict[str, Any]) -> dict[str, Any]:
        return {"action": "accept", "content": {"ok": True}}

    cfg = StdioServerConfig(
        command=sys.executable,
        args=("-u", "-c", _STDIO_SERVER_SCRIPT),
        env={"VERTEBRA_STDIO_TEST": "passed-env"},
        capture_stderr=True,
        max_message_bytes=524_288,
    )

    async with MCPClient(
        cfg,
        sampling_handler=_sample,
        elicitation_handler=_elicit,
        roots=lambda: ["file:///stdio/root"],
        log_handler=logs.append,
        progress_handler=progress.append,
        timeout_s=10.0,
    ) as client:
        assert isinstance(client.transport, StdioMCPTransport)
        init = await client.initialize()
        assert init["serverInfo"]["name"] == "inline-stdio"
        assert await client.ping() == {}

        env_res = await client.call_tool("read_env", {"key": "VERTEBRA_STDIO_TEST"})
        assert env_res.text == "passed-env"

        big = await client.call_tool("large_blob", {"size": 131_072})
        assert len(big.text) == 131_072
        assert big.text == "X" * 131_072

        cb = await client.call_tool("callback_tool")
        assert cb.structured_content == {
            "roots": ["file:///stdio/root"],
            "model": "stdio-test-model",
            "accepted": True,
        }
        assert [entry["data"] for entry in logs] == ["stdio-log"]
        assert progress and progress[0]["message"] == "complete"
        assert b"stdio-server-ready" in client.transport.stderr_output

    assert client.transport.is_closed is True
    with pytest.raises(MCPClientError, match="closed"):
        await client.ping()
    with pytest.raises(MCPClientError, match="closed"):
        await client.transport.start()


async def test_stdio_transport_sigterm_to_sigkill_escalation_and_bare_string_rejection() -> None:
    """StdioMCPTransport rejects bare shell strings, supports list argv inference, and escalates SIGTERM to SIGKILL."""
    with pytest.raises(TypeError, match="explicit command sequence"):
        StdioMCPTransport("python -c pass")

    async with MCPClient([sys.executable, "-u", "-c", _STDIO_SERVER_SCRIPT], timeout_s=10.0) as list_client:
        assert isinstance(list_client.transport, StdioMCPTransport)
        assert await list_client.ping() == {}

    transport = StdioMCPTransport(
        [sys.executable, "-u", "-c", _IGNORE_SIGTERM_SCRIPT],
        shutdown_timeout_s=0.15,
        timeout_s=5.0,
    )
    await transport.initialize()
    async with asyncio.timeout(3.0):
        await transport.aclose()
    assert transport.is_closed is True


async def test_streamable_http_unconfigured_server_request_returns_jsonrpc_error_and_get_sse_handles_request() -> None:
    """MCPStreamableHttpClient replies with JSON-RPC error when unconfigured and handles server requests on GET SSE."""
    server = MCPServer("http-err-reply")

    @server.tool
    async def needs_sampling(ctx: MCPContext) -> str:
        res = await ctx.sample("hello", max_tokens=16)
        return str(res["model"])

    in_memory_http = _make_in_memory_http_transport(server)
    unconfigured = MCPStreamableHttpClient(
        "https://mcp.example.com/mcp",
        mode="session",
        transport=in_memory_http,
        client_capabilities={"sampling": {}},
    )
    async with unconfigured:
        with pytest.raises(MCPClientError, match="not configured"):
            await unconfigured.call_tool("needs_sampling")

    posted_replies: list[dict[str, Any]] = []
    reply_received = asyncio.Event()
    get_send: MemorySendStream[bytes]
    get_recv: MemoryReceiveStream[bytes]
    get_send, get_recv = create_memory_channel(8)

    async def _get_sse_transport(
        method: str,
        _url: str,
        _headers: Mapping[str, str],
        body: bytes,
    ) -> tuple[int, dict[str, str], Any]:
        if method == "GET":

            async def _stream() -> AsyncIterator[bytes]:
                async with get_recv:
                    async for chunk in get_recv:
                        yield chunk

            return 200, {"Content-Type": "text/event-stream"}, _stream()
        if method == "DELETE":
            return 204, {}, b""
        frame = decode_json(body)
        if "method" not in frame and "id" in frame:
            posted_replies.append(frame)
            reply_received.set()
            return 202, {}, b""
        if frame.get("method") == "initialize":
            return (
                200,
                {"Content-Type": "application/json", "Mcp-Session-Id": "sess-get-1"},
                encode_json_bytes(
                    {
                        "jsonrpc": "2.0",
                        "id": frame["id"],
                        "result": {"protocolVersion": "2025-11-25", "capabilities": {}},
                    }
                ),
            )
        return 202, {}, b""

    async def _sample(_params: dict[str, Any]) -> dict[str, Any]:
        return {"role": "assistant", "model": "get-sse-model", "content": {"type": "text", "text": "ok"}}

    get_client = MCPStreamableHttpClient(
        "https://mcp.example.com/mcp",
        mode="session",
        transport=_get_sse_transport,
        sampling_handler=_sample,
    )
    async with get_client:
        await get_client.start_get_sse_listener()
        await get_send.send(
            b'data: {"jsonrpc":"2.0","id":"srv-get-9","method":"sampling/createMessage","params":{"messages":[{"role":"user","content":{"type":"text","text":"hi"}}],"maxTokens":16}}\n\n'
        )
        async with asyncio.timeout(2.0):
            await reply_received.wait()
        await get_send.aclose()

    assert posted_replies == [
        {
            "jsonrpc": "2.0",
            "id": "srv-get-9",
            "result": {"role": "assistant", "model": "get-sse-model", "content": {"type": "text", "text": "ok"}},
        }
    ]
    await server.core.aclose()


async def test_streamable_http_client_full_methods_bidirectional_sse_and_get_listener() -> None:
    """MCPStreamableHttpClient supports full protocol methods, 2025-11-25 SSE server replies, and GET SSE listening."""
    server = _build_rich_server()
    in_memory_http = _make_in_memory_http_transport(server)
    seen_methods: list[str] = []

    async def _recording_transport(
        method: str,
        url: str,
        headers: Mapping[str, str],
        body: bytes,
    ) -> tuple[int, dict[str, str], Any]:
        seen_methods.append(method)
        result: tuple[int, dict[str, str], Any] = await in_memory_http(method, url, headers, body)
        return result

    logs: list[dict[str, Any]] = []
    progress: list[dict[str, Any]] = []
    notifications: list[dict[str, Any]] = []
    got_resource_update = asyncio.Event()
    got_broadcast_log = asyncio.Event()

    async def _elicit(params: dict[str, Any]) -> dict[str, Any]:
        if params.get("mode") == "url":
            return {"action": "accept"}
        return {"action": "accept", "content": {"region": "us"}}

    async def _sample(_params: dict[str, Any]) -> dict[str, Any]:
        return {
            "role": "assistant",
            "model": "gemini-3-flash",
            "content": {"type": "text", "text": "HTTP sampled"},
        }

    def _on_log(params: dict[str, Any]) -> None:
        logs.append(params)
        if params.get("data") == "broadcast-alert":
            got_broadcast_log.set()

    def _on_notification(frame: dict[str, Any]) -> None:
        notifications.append(frame)
        if frame.get("method") == "notifications/resources/updated":
            got_resource_update.set()

    http_client = MCPStreamableHttpClient(
        "https://mcp.example.com/mcp",
        mode="session",
        transport=_recording_transport,
        sampling_handler=_sample,
        elicitation_handler=_elicit,
        roots=["file:///http/workspace"],
        log_handler=_on_log,
        progress_handler=progress.append,
        on_notification=_on_notification,
        allowed_hosts=("mcp.example.com",),
        allow_private_addresses=False,
    )

    async with MCPClient(http_client) as client:
        init = await client.initialize()
        assert init["protocolVersion"] == "2025-11-25"
        await http_client.start_get_sse_listener()

        assert await client.ping() == {}

        templates = await client.list_resource_templates()
        assert [t["uriTemplate"] for t in templates["resourceTemplates"]] == ["mem://items/{item_id}"]

        comp = await client.complete(
            {"type": "ref/prompt", "name": "review_prompt"},
            {"name": "topic", "value": "sc"},
        )
        assert comp["completion"]["values"] == ["scalability"]

        workflow = await client.call_tool("interactive_workflow")
        assert workflow.decode(_WorkflowSummary) == _WorkflowSummary(
            region="us",
            url_action="accept",
            roots=["file:///http/workspace"],
            model="gemini-3-flash",
            lifespan_env="none",
        )

        await client.subscribe_resource("mem://guide")
        assert await server.core.notify_resource_updated("mem://guide") == 1
        assert await server.core.log("warning", "broadcast-alert", logger="ops") == 1
        async with asyncio.timeout(2.0):
            await got_resource_update.wait()
            await got_broadcast_log.wait()
        await client.unsubscribe_resource("mem://guide")

    assert "GET" in seen_methods
    assert "DELETE" in seen_methods
    assert http_client._get_sse_task is None
    assert http_client.session_id is None
    assert any(entry.get("data") == "broadcast-alert" for entry in logs)

    stateless_client = MCPStreamableHttpClient(
        "https://mcp.example.com/mcp",
        mode="stateless",
        transport=in_memory_http,
        allowed_hosts=("mcp.example.com",),
        allow_private_addresses=False,
    )
    listen_frames: list[dict[str, Any]] = []
    async with stateless_client:

        async def _consume_stateless_listen() -> None:
            async for frame in stateless_client.subscriptions_listen(resource_subscriptions=["mem://guide"]):
                listen_frames.append(frame)
                if frame.get("method") == "notifications/subscriptions/acknowledged":
                    await server.core.notify_resource_updated("mem://guide")
                elif frame.get("method") == "notifications/resources/updated":
                    return

        async with asyncio.timeout(2.0):
            await _consume_stateless_listen()
    assert [frame["method"] for frame in listen_frames] == [
        "notifications/subscriptions/acknowledged",
        "notifications/resources/updated",
    ]
    await server.core.aclose()


async def test_multi_server_transport_aggregation_namespacing_and_routing() -> None:
    """MultiServerMCPTransport aggregates tools, resources, templates, prompts, and completions across servers."""
    math_srv = MCPServer("math")

    @math_srv.tool
    def add(x: int, y: int) -> dict[str, Any]:
        return {"total": x + y, "label": "math"}

    @math_srv.resource("mem://readme")
    def math_readme() -> str:
        return "Math Readme"

    @math_srv.resource("mem://formula/{name}")
    def math_formula(name: str) -> str:
        return f"formula:{name}"

    @math_srv.prompt
    def explain(concept: str) -> str:
        return f"Math explanation: {concept}"

    @math_srv.completion("explain")
    def complete_math(arg_name: str, arg_value: str) -> list[str]:
        return [item for item in ("algebra", "arithmetic") if item.startswith(arg_value)]

    docs_srv = MCPServer("docs")

    @docs_srv.tool
    def search(query: str) -> str:
        return f"docs-hit:{query}"

    @docs_srv.resource("mem://readme")
    def docs_readme() -> str:
        return "Docs Readme"

    @docs_srv.prompt(name="explain")
    def docs_explain(concept: str) -> str:
        return f"Docs explanation: {concept}"

    api_v2_srv = MCPServer("api_v2")

    @api_v2_srv.tool
    def status() -> str:
        return "api-v2-ok"

    docs_http_transport = _make_in_memory_http_transport(docs_srv)
    config: dict[str, Any] = {
        "mcpServers": {
            "math": math_srv,
            "docs": {"url": "https://docs.example.com/mcp", "mode": "session"},
            "api": MCPServer("api"),
            "api_v2": api_v2_srv,
        }
    }

    async with MCPClient(
        config,
        allowed_hosts=("docs.example.com",),
        allow_private_addresses=False,
        http_transport={"docs": docs_http_transport},
    ) as client:
        assert isinstance(client.transport, MultiServerMCPTransport)
        assert client.transport.server_names == ("math", "docs", "api", "api_v2")

        init = await client.initialize()
        assert set(init["servers"].keys()) == {"math", "docs", "api", "api_v2"}

        tools = await client.list_tools()
        assert {item["name"] for item in tools["tools"]} == {"math_add", "docs_search", "api_v2_status"}

        sum_res = await client.call_tool("math_add", {"x": 3, "y": 4})
        assert sum_res.decode(_CalcOutput) == _CalcOutput(total=7, label="math")

        docs_res = await client.call_tool("docs_search", {"query": "routing"})
        assert docs_res.text == "docs-hit:routing"

        v2_res = await client.call_tool("api_v2_status")
        assert v2_res.text == "api-v2-ok"

        resources = await client.list_resources()
        assert {item["uri"] for item in resources["resources"]} == {"mem://math/readme", "mem://docs/readme"}
        assert (await client.read_resource("mem://math/readme"))["contents"][0]["text"] == "Math Readme"
        assert (await client.read_resource("mem://docs/readme"))["contents"][0]["text"] == "Docs Readme"

        templates = await client.list_resource_templates()
        assert [item["uriTemplate"] for item in templates["resourceTemplates"]] == ["mem://math/formula/{name}"]
        assert (await client.read_resource("mem://math/formula/euler"))["contents"][0]["text"] == "formula:euler"

        prompts = await client.list_prompts()
        assert {item["name"] for item in prompts["prompts"]} == {"math_explain", "docs_explain"}
        math_prompt = await client.get_prompt("math_explain", {"concept": "rings"})
        docs_prompt = await client.get_prompt("docs_explain", {"concept": "guides"})
        assert math_prompt["messages"][0]["content"]["text"] == "Math explanation: rings"
        assert docs_prompt["messages"][0]["content"]["text"] == "Docs explanation: guides"

        comp = await client.complete(
            {"type": "ref/prompt", "name": "math_explain"},
            {"name": "concept", "value": "al"},
        )
        assert comp["completion"]["values"] == ["algebra"]

        ping_res = await client.ping()
        assert set(ping_res["servers"].keys()) == {"math", "docs", "api", "api_v2"}

        with pytest.raises(MCPClientError, match="Unknown tool"):
            await client.call_tool("missing_tool")

        multi_events: list[dict[str, Any]] = []

        async def _consume_multi_listen() -> None:
            async for frame in client.subscriptions_listen(resource_subscriptions=["mem://math/readme"]):
                multi_events.append(frame)
                if frame.get("method") == "notifications/subscriptions/acknowledged":
                    await math_srv.core.notify_resource_updated("mem://readme")
                elif frame.get("method") == "notifications/resources/updated":
                    return

        async with asyncio.timeout(2.0):
            await _consume_multi_listen()
        assert [evt["method"] for evt in multi_events] == [
            "notifications/subscriptions/acknowledged",
            "notifications/resources/updated",
        ]
        assert multi_events[1]["params"]["uri"] == "mem://math/readme"
        assert multi_events[1]["params"]["_meta"]["server"] == "math"

    await docs_srv.core.aclose()


async def test_mcp_client_accepts_explicit_transport_instance_directly() -> None:
    """MCPClient uses an explicitly provided MCPTransport instance without wrapping."""
    server = _build_rich_server()
    explicit = InMemoryMCPTransport(server)
    async with MCPClient(explicit) as client:
        assert client.transport is explicit
        res = await client.call_tool("plain_echo", {"message": "direct"})
        assert res.text == "echo:direct"


@pytest.mark.parametrize(
    "bad_url",
    [
        "ftp://mcp.example.com/mcp",
        "file:///etc/passwd",
        "https://user:secret@mcp.example.com/mcp",
        "http://localhost:8000/mcp",
        "http://sub.localhost/mcp",
        "http://printer.local/mcp",
        "http://127.0.0.1:8000/mcp",
        "http://[::1]:8000/mcp",
        "http://10.0.0.5/mcp",
        "http://172.16.0.1/mcp",
        "http://192.168.1.10/mcp",
        "http://169.254.169.254/latest/meta-data",
        "http://0.0.0.0/mcp",
        "http://[::ffff:127.0.0.1]/mcp",
        "http://[fe80::1]/mcp",
        "http://[fc00::1]/mcp",
        "https://mcp.example.com/bad path",
    ],
)
def test_validate_mcp_server_url_blocks_unsafe_and_private_targets(bad_url: str) -> None:
    """validate_mcp_server_url fails closed on non-HTTP schemes, credentials, and private/local addresses."""
    with pytest.raises(ValueError):
        validate_mcp_server_url(bad_url, allow_private_addresses=False)
    with pytest.raises(ValueError):
        MCPClient(bad_url)


@pytest.mark.parametrize(
    ("bad_config", "allowed_hosts", "match"),
    [
        ({"mcpServers": {"": {"url": "https://api.example.com/mcp"}}}, None, "non-empty string"),
        ({"mcpServers": {"   ": {"url": "https://api.example.com/mcp"}}}, None, "non-empty string"),
        ({"mcpServers": {"bad/name": {"url": "https://api.example.com/mcp"}}}, None, "Invalid MCP server name"),
        (
            {"mcpServers": {"alpha": {"url": "https://a.example.com"}, " alpha ": {"url": "https://b.example.com"}}},
            None,
            "Duplicate",
        ),
        (
            {"mcpServers": {"alpha": {"url": "https://a.example.com"}, "ALPHA": {"url": "https://b.example.com"}}},
            None,
            "Duplicate",
        ),
        (
            [
                ("alpha", {"url": "https://a.example.com/mcp"}),
                ("alpha", {"url": "https://b.example.com/mcp"}),
            ],
            None,
            "Duplicate",
        ),
        (
            {"mcpServers": {"local": {"command": sys.executable, "args": ["-c", "pass"]}}},
            None,
            "allow_stdio=True",
        ),
        (
            {"mcpServers": {"local": StdioServerConfig(command=sys.executable, args=("-c", "pass"))}},
            None,
            "allow_stdio=True",
        ),
        (
            {"mcpServers": {"priv": {"url": "http://127.0.0.1:9000/mcp"}}},
            None,
            "private-address policy",
        ),
        (
            {"mcpServers": {"other": {"url": "https://evil.example.com/mcp"}}},
            ("api.example.com",),
            "allowed_hosts",
        ),
        (
            {"mcpServers": {"both": {"url": "https://api.example.com/mcp", "command": "python"}}},
            None,
            "both 'url' and 'command'",
        ),
        (
            {"mcpServers": {"empty": {}}},
            None,
            "either 'url' or 'command'",
        ),
    ],
)
def test_multi_server_config_fails_closed(
    bad_config: Any,
    allowed_hosts: tuple[str, ...] | None,
    match: str,
) -> None:
    """MultiServerMCPTransport fails closed on duplicate/blank names, disallowed stdio, private URLs, and host rules."""
    with pytest.raises(ValueError, match=match):
        parse_mcp_servers_config(bad_config, allowed_hosts=allowed_hosts)


async def test_multi_server_allows_stdio_only_when_explicitly_opted_in() -> None:
    """MultiServerMCPTransport allows stdio servers from mcpServers config only when allow_stdio=True."""
    cfg = {
        "mcpServers": {
            "sub": {
                "command": sys.executable,
                "args": ["-u", "-c", _STDIO_SERVER_SCRIPT],
                "env": {"VERTEBRA_MULTI_STDIO": "enabled"},
            }
        }
    }
    with pytest.raises(ValueError, match="allow_stdio=True"):
        MCPClient(cfg)

    async with MCPClient(cfg, allow_stdio=True, timeout_s=10.0) as client:
        res = await client.call_tool("sub_read_env", {"key": "VERTEBRA_MULTI_STDIO"})
        assert res.text == "enabled"


async def test_mcp_stdio_routes_client_elicitation_responses_for_confirmation_and_input_required() -> None:
    """Verify run_stdio_server routes client JSON-RPC responses back to awaiting confirmation and MCPInputRequired calls."""
    executed: list[str] = []

    @tool(
        name="stdio_delete",
        description="Delete item over stdio",
        requires_confirmation=lambda args: not bool(args.get("dry_run", False)),
    )
    def stdio_delete(item_id: str, dry_run: bool = False) -> str:
        executed.append(item_id)
        return f"deleted:{item_id}:{dry_run}"

    registry = ToolRegistry()
    registry.register_tool(stdio_delete)
    core = MCPCore(registry=registry, config=MCPConfig())

    send_in: MemorySendStream[bytes]
    recv_in: MemoryReceiveStream[bytes]
    send_in, recv_in = create_memory_channel(16)
    outbound: list[dict[str, Any]] = []
    call_done = asyncio.Event()

    async def _stdout(payload: bytes) -> None:
        frame = decode_json(payload)
        outbound.append(frame)
        if frame.get("method") == "elicitation/create":
            await send_in.send(
                encode_json_bytes(
                    {
                        "jsonrpc": "2.0",
                        "id": frame["id"],
                        "result": {"action": "accept", "content": {"confirm": True}},
                    }
                )
                + b"\n"
            )
        elif frame.get("id") == 2:
            call_done.set()

    async def _stdin_iter() -> Any:
        async with recv_in:
            async for item in recv_in:
                yield item

    async def _run_stdio() -> None:
        await run_stdio_server(core, stdin=_stdin_iter(), stdout=_stdout)

    async with TaskGroup() as tg:
        tg.start_soon(_run_stdio)
        await send_in.send(
            encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": {
                        "protocolVersion": "2025-11-25",
                        "capabilities": {"elicitation": {"form": {}}},
                    },
                }
            )
            + b"\n"
        )
        await send_in.send(
            encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": {"name": "stdio_delete", "arguments": {"item_id": "row-42"}},
                }
            )
            + b"\n"
        )
        async with asyncio.timeout(5.0):
            await call_done.wait()
        await send_in.aclose()

    assert executed == ["row-42"]
    final_frames = [frame for frame in outbound if frame.get("id") == 2]
    assert len(final_frames) == 1
    assert final_frames[0]["result"]["content"][0]["text"] == "deleted:row-42:False"
    await core.aclose()


async def test_mcp_stdio_tool_elicitation_continuation_does_not_leak_across_sequential_or_concurrent_calls() -> None:
    """Verify tool-level elicitation continuations stay request-local on stdio across sequential and concurrent calls."""
    prompts: list[str] = []
    executed: list[str] = []

    @tool(name="wipe_dataset", description="Wipe a dataset after elicitation")
    async def wipe_dataset(dataset: str) -> Any:
        ctx = current_agent_context()
        cont = ctx.metadata.get(CONTINUATION_CONTEXT_KEY) if ctx is not None else None
        if cont is None:
            return MCPInputRequired(
                input_requests={
                    "confirm": MCPInputRequest(
                        method="elicitation/create",
                        params={
                            "mode": "form",
                            "message": f"Wipe {dataset}?",
                            "requestedSchema": {
                                "type": "object",
                                "properties": {"approved": {"type": "boolean"}},
                                "required": ["approved"],
                            },
                        },
                    )
                },
                state={"dataset": dataset},
            )
        executed.append(f"{dataset}:{cont.state['dataset']}:{cont.input_responses['confirm']['content']['approved']}")
        return f"wiped:{dataset}"

    core = MCPCore(config=MCPConfig(server_name="stdio-isolation"))
    core.registry.register_tool(wipe_dataset)

    send_in: MemorySendStream[bytes]
    recv_in: MemoryReceiveStream[bytes]
    send_in, recv_in = create_memory_channel(64)
    outbound: list[dict[str, Any]] = []
    done_ids: set[int] = set()
    first_done = asyncio.Event()
    all_done = asyncio.Event()

    async def _write(payload: bytes) -> None:
        frame = decode_json(payload)
        outbound.append(frame)
        if frame.get("method") == "elicitation/create":
            prompts.append(str(frame["params"]["message"]))
            reply = encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": frame["id"],
                    "result": {"action": "accept", "content": {"approved": True}},
                }
            )
            await send_in.send(reply + b"\n")
        elif frame.get("id") in {2, 3, 4, 5}:
            frame_id = int(frame["id"])
            done_ids.add(frame_id)
            if frame_id == 2:
                first_done.set()
            if len(done_ids) == 4:
                all_done.set()

    async def _stdin_lines() -> AsyncIterator[bytes]:
        async with recv_in:
            async for item in recv_in:
                yield item

    async def _run_stdio() -> None:
        await run_stdio_server(core, stdin=_stdin_lines(), stdout=_write)

    async with TaskGroup() as tg:
        tg.start_soon(_run_stdio)
        await send_in.send(
            encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": {
                        "protocolVersion": "2025-11-25",
                        "capabilities": {"elicitation": {"form": {}}},
                        "clientInfo": {"name": "stdio-client", "version": "1.0"},
                    },
                }
            )
            + b"\n"
        )
        await send_in.send(
            encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": {"name": "wipe_dataset", "arguments": {"dataset": "scratch"}},
                }
            )
            + b"\n"
        )
        async with asyncio.timeout(5.0):
            await first_done.wait()

        await send_in.send(
            encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "tools/call",
                    "params": {"name": "wipe_dataset", "arguments": {"dataset": "production"}},
                }
            )
            + b"\n"
        )
        await send_in.send(
            encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 4,
                    "method": "tools/call",
                    "params": {"name": "wipe_dataset", "arguments": {"dataset": "alpha"}},
                }
            )
            + b"\n"
        )
        await send_in.send(
            encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 5,
                    "method": "tools/call",
                    "params": {"name": "wipe_dataset", "arguments": {"dataset": "beta"}},
                }
            )
            + b"\n"
        )
        async with asyncio.timeout(5.0):
            await all_done.wait()
        await send_in.aclose()

    assert sorted(prompts) == ["Wipe alpha?", "Wipe beta?", "Wipe production?", "Wipe scratch?"]
    assert sorted(executed) == [
        "alpha:alpha:True",
        "beta:beta:True",
        "production:production:True",
        "scratch:scratch:True",
    ]
    await core.aclose()


async def test_multi_server_transport_paginates_with_cursor_and_fans_out_concurrently() -> None:
    """Verify MultiServerMCPTransport honors cursor pagination and runs child list_tools concurrently."""
    entered = 0
    both_entered = asyncio.Event()

    class _PagedTransport:
        def __init__(self, prefix: str, count: int) -> None:
            self._prefix = prefix
            self._count = count

        async def __aenter__(self) -> "_PagedTransport":
            return self

        async def __aexit__(self, *exc_info: object) -> None:
            return None

        async def initialize(self) -> dict[str, Any]:
            return {"protocolVersion": "2025-11-25", "capabilities": {"tools": {}}}

        async def list_tools(
            self,
            cursor: str | None = None,
            *,
            include_output_schema: bool | None = None,
        ) -> dict[str, Any]:
            nonlocal entered
            if cursor is None:
                entered += 1
                if entered == 2:
                    both_entered.set()
                async with asyncio.timeout(2.0):
                    await both_entered.wait()
            return {
                "tools": [
                    {"name": f"{self._prefix}_{idx:02d}", "inputSchema": {"type": "object", "properties": {}}}
                    for idx in range(self._count)
                ]
            }

        async def call_tool(
            self,
            name: str,
            arguments: dict[str, Any] | None = None,
            _meta: dict[str, Any] | None = None,
        ) -> dict[str, Any]:
            return {"content": [{"type": "text", "text": name}], "isError": False}

        async def list_resources(self, cursor: str | None = None) -> dict[str, Any]:
            return {"resources": []}

        async def read_resource(self, uri: str) -> dict[str, Any]:
            return {"contents": []}

        async def list_resource_templates(self, cursor: str | None = None) -> dict[str, Any]:
            return {"resourceTemplates": []}

        async def subscribe_resource(self, uri: str) -> dict[str, Any]:
            return {}

        async def unsubscribe_resource(self, uri: str) -> dict[str, Any]:
            return {}

        async def list_prompts(self, cursor: str | None = None) -> dict[str, Any]:
            return {"prompts": []}

        async def get_prompt(self, name: str, arguments: dict[str, Any] | None = None) -> dict[str, Any]:
            return {"messages": []}

        async def complete(self, ref: Mapping[str, Any], argument: Mapping[str, Any]) -> dict[str, Any]:
            return {"completion": {"values": []}}

        async def ping(self) -> dict[str, Any]:
            return {}

        async def subscriptions_listen(self, *_args: Any, **_kwargs: Any) -> AsyncIterator[dict[str, Any]]:
            empty: tuple[dict[str, Any], ...] = ()
            for item in empty:
                yield item

        async def aclose(self) -> None:
            return None

    transport = MultiServerMCPTransport(
        {"mcpServers": {"alpha": _PagedTransport("t", 35), "beta": _PagedTransport("t", 30)}}
    )
    async with transport:
        full = await transport.list_tools()
        assert len(full["tools"]) == 65
        assert "nextCursor" not in full

        entered = 0
        both_entered.clear()
        page1 = await transport.list_tools(page_size=50)
        assert len(page1["tools"]) == 50
        assert "nextCursor" in page1

        entered = 0
        both_entered.clear()
        page2 = await transport.list_tools(cursor=page1["nextCursor"], page_size=50)
        assert entered == 0
        assert len(page2["tools"]) == 15
        assert "nextCursor" not in page2

        all_names = [t["name"] for t in (*page1["tools"], *page2["tools"])]
        assert len(set(all_names)) == 65
        assert "alpha_t_00" in all_names
        assert "beta_t_29" in all_names

        entered = 0
        both_entered.clear()
        with pytest.raises(MCPClientError):
            await transport.list_tools(cursor="not-a-valid-cursor!!!")
        assert entered == 0


async def test_in_memory_transport_caps_server_requests_and_ignores_post_close_enqueue(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """InMemoryMCPTransport caps concurrent relay callbacks, closes dropped coroutines, and ignores post-close enqueue."""
    server = MCPServer("mem-cap")
    seen: list[dict[str, Any]] = []
    transport = InMemoryMCPTransport(server, on_notification=seen.append)
    gate = asyncio.Event()

    async def _hold() -> None:
        await asyncio.wait_for(gate.wait(), timeout=5.0)

    try:
        with caplog.at_level(logging.WARNING, logger="vertebra.agent.mcp.transports.memory"):
            for _ in range(MAX_SERVER_REQUEST_TASKS):
                transport._spawn_relay_callback(_hold())
            assert len(transport._relay_callback_tasks) == MAX_SERVER_REQUEST_TASKS

            overflow = _hold()
            transport._spawn_relay_callback(overflow)
            assert inspect.getcoroutinestate(overflow) == inspect.CORO_CLOSED
            assert len(transport._relay_callback_tasks) == MAX_SERVER_REQUEST_TASKS
            assert "server-request limit reached" in caplog.text
    finally:
        gate.set()
        await asyncio.wait_for(transport.aclose(), timeout=5.0)

    transport._notifications.enqueue({"jsonrpc": "2.0", "method": "notifications/message", "params": {}})
    assert transport._notifications._task is None
    assert transport._notifications._queue.empty()
    assert seen == []

    after_close = _hold()
    transport._spawn_relay_callback(after_close)
    assert inspect.getcoroutinestate(after_close) == inspect.CORO_CLOSED


async def test_multi_server_pagination_isolation_lru_cap_and_close_race(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """MultiServerMCPTransport isolates concurrent paginators, keeps snapshots on unpaginated calls, caps LRU, and skips closed writes."""
    child = InMemoryMCPTransport(MCPServer("paginated"))
    current_names = ["a0", "a1", "a2"]
    fetch_count = 0
    gate_fetch = False
    fetch_started = asyncio.Event()
    release_fetch = asyncio.Event()

    async def _fake_list_tools(cursor: str | None = None, **_kwargs: Any) -> dict[str, Any]:
        nonlocal fetch_count
        _ = cursor
        fetch_count += 1
        if gate_fetch:
            fetch_started.set()
            await asyncio.wait_for(release_fetch.wait(), timeout=5.0)
        return {"tools": [{"name": name, "inputSchema": {"type": "object"}} for name in current_names]}

    monkeypatch.setattr(child, "list_tools", _fake_list_tools)
    transport = MultiServerMCPTransport({"mcpServers": {"srv": child}})
    async with transport:
        page_a1 = await transport.list_tools(page_size=2)
        assert [item["name"] for item in page_a1["tools"]] == ["srv_a0", "srv_a1"]
        cursor_a = page_a1["nextCursor"]
        plain_offset = cursor_a.split(".", 1)[1]

        current_names = ["b0", "b1", "b2"]
        page_b1 = await transport.list_tools(page_size=2)
        assert [item["name"] for item in page_b1["tools"]] == ["srv_b0", "srv_b1"]
        cursor_b = page_b1["nextCursor"]
        assert cursor_a != cursor_b

        unpaginated = await transport.list_tools()
        assert [item["name"] for item in unpaginated["tools"]] == ["srv_b0", "srv_b1", "srv_b2"]

        before_resume = fetch_count
        with pytest.raises(MCPClientError):
            await transport.list_tools(cursor=plain_offset)
        assert fetch_count == before_resume

        page_a2 = await transport.list_tools(cursor=cursor_a, page_size=2)
        page_b2 = await transport.list_tools(cursor=cursor_b, page_size=2)
        assert fetch_count == before_resume
        assert [item["name"] for item in page_a2["tools"]] == ["srv_a2"]
        assert [item["name"] for item in page_b2["tools"]] == ["srv_b2"]
        assert not transport._page_snapshots

        tokens: list[str] = []
        for _ in range(35):
            page = await transport.list_tools(page_size=1)
            tokens.append(page["nextCursor"].split(".", 1)[0])
        assert len(transport._page_snapshots) == 32
        assert list(transport._page_snapshots.keys()) == [("tools", token) for token in tokens[3:]]

        gate_fetch = True
        in_flight = asyncio.create_task(transport.list_tools(page_size=1))
        try:
            await asyncio.wait_for(fetch_started.wait(), timeout=5.0)
            await asyncio.wait_for(transport.aclose(), timeout=5.0)
            release_fetch.set()
            await asyncio.wait_for(in_flight, timeout=5.0)
        finally:
            release_fetch.set()
            if not in_flight.done():
                in_flight.cancel()
            await asyncio.gather(in_flight, return_exceptions=True)
        assert not transport._page_snapshots


@pytest.mark.parametrize(
    "bad_cursor",
    ["offset:1", "1", "deadbeef.0", "0123456789abcdef.!!!", "ZZZZZZZZZZZZZZZZ.0"],
)
async def test_multi_server_pagination_rejects_malformed_cursor_without_fetching(
    monkeypatch: pytest.MonkeyPatch,
    bad_cursor: str,
) -> None:
    """Malformed or plain-offset cursors raise MCPClientError before invoking child list_tools."""
    child = InMemoryMCPTransport(MCPServer("bad-cursor"))
    calls = 0

    async def _fail_list_tools(cursor: str | None = None, **_kwargs: Any) -> dict[str, Any]:
        nonlocal calls
        _ = cursor
        calls += 1
        return {"tools": []}

    monkeypatch.setattr(child, "list_tools", _fail_list_tools)
    async with MultiServerMCPTransport({"mcpServers": {"srv": child}}) as transport:
        with pytest.raises(MCPClientError):
            await transport.list_tools(cursor=bad_cursor)
    assert calls == 0


async def test_stdio_server_config_defaults_to_minimal_env_allowlist(monkeypatch: pytest.MonkeyPatch) -> None:
    """StdioServerConfig defaults inherit_env=False and strips ambient secrets from subprocess env."""
    cfg = StdioServerConfig(command=sys.executable)
    assert cfg.inherit_env is False

    monkeypatch.setenv("VERTEBRA_AMBIENT_SECRET_SHOULD_NOT_LEAK", "top-secret-value")
    captured_envs: list[dict[str, str] | None] = []

    class _FakeStream:
        async def readline(self) -> bytes:
            return b""

        def write(self, data: bytes) -> None:
            _ = data

        async def drain(self) -> None:
            return None

        def close(self) -> None:
            return None

    class _FakeProc:
        def __init__(self) -> None:
            self.stdin = _FakeStream()
            self.stdout = _FakeStream()
            self.stderr = _FakeStream()
            self.returncode: int | None = 0

        def terminate(self) -> None:
            return None

        def kill(self) -> None:
            return None

        async def wait(self) -> int:
            return 0

    async def _fake_exec(*_args: Any, **kwargs: Any) -> _FakeProc:
        captured_envs.append(kwargs.get("env"))
        return _FakeProc()

    monkeypatch.setattr(asyncio, "create_subprocess_exec", _fake_exec)
    transport = StdioMCPTransport(StdioServerConfig(command=sys.executable, env={"EXPLICIT_KEY": "ok"}))
    await transport.start()
    await transport.aclose()

    assert len(captured_envs) == 1
    env = captured_envs[0]
    assert env is not None
    assert env["EXPLICIT_KEY"] == "ok"
    assert "VERTEBRA_AMBIENT_SECRET_SHOULD_NOT_LEAK" not in env
