"""Exercise the public MCP client against dated Streamable HTTP wire fixtures."""

from collections.abc import AsyncIterator
from typing import Any

import anyio
import httpx
import pytest

from vertebra.agent.mcp.client import MCPClientError, MCPStreamableHttpClient
from vertebra.utils.serializers import decode_json, encode_json

VERSION = "io.modelcontextprotocol/protocolVersion"
CAPS = "io.modelcontextprotocol/clientCapabilities"


@pytest.mark.anyio
async def test_mcp_client_rejects_named_call_to_known_malformed_tool_until_repaired() -> None:
    """Only a newly listed valid descriptor makes an excluded tool callable again."""
    schema_type = "array"
    called: list[str] = []

    def request(req: httpx.Request) -> httpx.Response:
        frame = decode_json(req.content)
        if frame["method"] == "tools/list":
            result: dict[str, Any] = {
                "tools": [
                    {
                        "name": "lookup",
                        "inputSchema": {"properties": {"query": {"type": schema_type, "x-mcp-header": "Query"}}},
                    }
                ],
            }
        else:
            called.append(frame["params"]["name"])
            result = {"content": []}
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": frame["id"], "result": result})

    async with httpx.AsyncClient(transport=httpx.MockTransport(request)) as http:
        client = MCPStreamableHttpClient("https://mcp.example/rpc", client=http)
        assert (await client.list_tools())["tools"] == []
        with pytest.raises(MCPClientError, match="invalid MCP tool header annotations"):
            await client.call_tool("lookup", {"query": ["value"]})
        assert called == []
        schema_type = "string"
        assert [tool["name"] for tool in (await client.list_tools())["tools"]] == ["lookup"]
        await client.call_tool("lookup", {"query": "value"})
    assert called == ["lookup"]


@pytest.mark.anyio
async def test_mcp_bearer_does_not_follow_even_same_origin_redirects() -> None:
    """An injected client's redirect defaults cannot send the token to another MCP resource."""
    requests: list[str] = []

    def request(req: httpx.Request) -> httpx.Response:
        requests.append(str(req.url))
        assert req.headers["authorization"] == "Bearer resource-token"
        return httpx.Response(307, headers={"location": "/other-resource"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(request), follow_redirects=True) as http:
        client = MCPStreamableHttpClient("https://mcp.example/rpc", client=http, bearer_token="resource-token")
        with pytest.raises(MCPClientError) as error:
            await client.discover()
    assert error.value.status == 307 and requests == ["https://mcp.example/rpc"]


@pytest.mark.anyio
async def test_mcp_client_drives_sse_mrtr_with_fresh_id_and_routing_headers() -> None:
    """The continuation repeats the request with an unchanged token and one response map."""
    calls: list[dict[str, Any]] = []
    seen: list[dict[str, Any]] = []

    async def roots(params: dict[str, Any]) -> dict[str, Any]:
        seen.append(params)
        return {"roots": [{"uri": "file:///root"}]}

    def request(req: httpx.Request) -> httpx.Response:
        body = decode_json(req.content)
        calls.append(body)
        params = body["params"]
        assert req.headers["mcp-protocol-version"] == params["_meta"][VERSION] == "2026-07-28"
        assert "mcp-session-id" not in req.headers
        assert req.headers["mcp-method"] == body["method"]
        if body["method"] == "tools/list":
            result = {
                "resultType": "complete",
                "tools": [
                    {
                        "name": "lookup",
                        "inputSchema": {
                            "type": "object",
                            "properties": {"text": {"type": "string", "x-mcp-header": "Query"}},
                        },
                    }
                ],
            }
        else:
            assert req.headers["mcp-name"] == "lookup"
            assert req.headers["mcp-param-query"] == "=?base64?IHBhZGRlZCA=?="
            assert params["_meta"][CAPS] == {"roots": {}}
            assert params["arguments"] == {"text": " padded "}
            if "inputResponses" not in params:
                reply = (
                    'data: {"jsonrpc":"2.0","id":'
                    + encode_json(body["id"])
                    + ',\r\ndata: "result":{"resultType":"input_required","requestState":"opaque/",'
                    '"inputRequests":{"root":{"method":"roots/list"}}}}\r\n\r\n'
                )
                return httpx.Response(
                    200, text=reply, headers={"Content-Type": "text/event-stream", "Mcp-Session-Id": "bad"}
                )
            assert params["inputResponses"] == {"root": {"roots": [{"uri": "file:///root"}]}}
            assert params["requestState"] == "opaque/"
            result = {"resultType": "complete", "content": [{"type": "text", "text": "ok"}]}
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": result})

    async with httpx.AsyncClient(transport=httpx.MockTransport(request)) as http:
        client = MCPStreamableHttpClient("https://mcp.example/rpc", client=http, input_handlers={"roots/list": roots})
        await client.list_tools()
        actual = await client.call_tool("lookup", {"text": " padded "}, {VERSION: "wrong"})
        assert client.session_id is None

    assert len({body["id"] for body in calls}) == 3
    assert seen == [{}]
    assert actual["content"][0]["text"] == "ok"


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["legacy", "auto"])
async def test_mcp_client_legacy_handshake_and_shutdown(mode: Any) -> None:
    """A legacy connection negotiates a revision and terminates its session explicitly."""
    methods: list[str] = []
    token = "initial-token"

    async def token_provider() -> str:
        return token

    def request(req: httpx.Request) -> httpx.Response:
        if req.method == "DELETE":
            methods.append("DELETE")
            assert req.headers["mcp-session-id"] == "session"
            assert req.headers["authorization"] == "Bearer refreshed-token"
            return httpx.Response(204)
        assert req.headers["authorization"] == "Bearer initial-token"
        body = decode_json(req.content)
        methods.append(body["method"])
        if body["method"] == "server/discover":
            assert mode == "auto"
            return httpx.Response(400, text="Missing session")
        if body["method"] == "initialize":
            assert "mcp-session-id" not in req.headers
            assert body["params"]["protocolVersion"] == "2025-11-25"
            return httpx.Response(
                200,
                json={"jsonrpc": "2.0", "id": body["id"], "result": {"protocolVersion": "2025-06-18"}},
                headers={"Mcp-Session-Id": "session"},
            )
        assert req.headers["mcp-session-id"] == "session"
        assert req.headers["mcp-protocol-version"] == "2025-06-18"
        if body["method"] == "notifications/initialized":
            assert "id" not in body
            return httpx.Response(202)
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": {"tools": []}})

    async with httpx.AsyncClient(transport=httpx.MockTransport(request)) as http:
        client = MCPStreamableHttpClient(
            "https://mcp.example/rpc", mode=mode, client=http, token_provider=token_provider
        )
        assert await client.list_tools() == {"tools": []}
        token = "refreshed-token"
        await client.aclose()
        assert not http.is_closed

    assert methods == (["server/discover"] if mode == "auto" else []) + [
        "initialize",
        "notifications/initialized",
        "tools/list",
        "DELETE",
    ]


@pytest.mark.anyio
async def test_mcp_client_auto_does_not_downgrade_on_modern_header_error() -> None:
    """A recognized modern response is surfaced with its protocol code and error data."""
    calls: list[str] = []

    def request(req: httpx.Request) -> httpx.Response:
        body = decode_json(req.content)
        calls.append(body["method"])
        return httpx.Response(
            400,
            json={
                "jsonrpc": "2.0",
                "id": body["id"],
                "error": {"code": -32020, "message": "Header mismatch", "data": {"header": "Mcp-Method"}},
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(request)) as http:
        client = MCPStreamableHttpClient("https://mcp.example/rpc", mode="auto", client=http)
        with pytest.raises(MCPClientError) as raised:
            await client.call_tool("example")

    assert calls == ["server/discover"]
    assert raised.value.code == -32020
    assert raised.value.status == 400
    assert raised.value.data == {"header": "Mcp-Method"}


@pytest.mark.anyio
async def test_mcp_client_cancellation_closes_live_response() -> None:
    """Abandoning a modern call closes its HTTP stream without a second request."""
    notified = anyio.Event()
    closed = anyio.Event()
    methods: list[str] = []

    class LiveStream(httpx.AsyncByteStream):
        async def __aiter__(self) -> AsyncIterator[bytes]:
            yield b'data: {"jsonrpc":"2.0","method":"notifications/progress"}\r'
            yield b"\n\r\n"
            await anyio.sleep_forever()

        async def aclose(self) -> None:
            closed.set()

    def request(req: httpx.Request) -> httpx.Response:
        methods.append(decode_json(req.content)["method"])
        return httpx.Response(200, stream=LiveStream(), headers={"Content-Type": "text/event-stream"})

    def notify(frame: dict[str, Any]) -> None:
        assert frame["method"] == "notifications/progress"
        notified.set()

    async with httpx.AsyncClient(transport=httpx.MockTransport(request)) as http:
        client = MCPStreamableHttpClient("https://mcp.example/rpc", client=http, on_notification=notify)
        async with anyio.create_task_group() as group:
            group.start_soon(client.call_tool, "pending")
            with anyio.fail_after(2):
                await notified.wait()
            group.cancel_scope.cancel()
        assert closed.is_set()
    assert methods == ["tools/call"]


@pytest.mark.anyio
async def test_mcp_client_tasks_flat_results_and_deduplicated_input() -> None:
    """Polling handles eventual acknowledgements and invokes an input handler once."""
    methods: list[str] = []
    observed: list[str] = []
    inputs: list[dict[str, Any]] = []

    def roots(params: dict[str, Any]) -> dict[str, Any]:
        inputs.append(params)
        return {"roots": [{"uri": "file:///root"}]}

    def request(req: httpx.Request) -> httpx.Response:
        body = decode_json(req.content)
        method = body["method"]
        methods.append(method)
        result: dict[str, Any] = {"resultType": "complete"}
        if method == "tools/call":
            result = {"resultType": "task", "taskId": "task", "status": "working"}
        else:
            assert req.headers["mcp-name"] == body["params"]["taskId"] == "task"
        if method == "tasks/get":
            result.update(taskId="task", pollIntervalMs=0, status="input_required")
            if methods.count(method) == 3:
                result["status"] = "completed"
                result["result"] = {"content": [{"type": "text", "text": "done"}]}
            else:
                result["inputRequests"] = {"root": {"method": "roots/list"}}
        if method == "tasks/update":
            assert body["params"]["inputResponses"] == {"root": {"roots": [{"uri": "file:///root"}]}}
            assert "inputs" not in body["params"]
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": result})

    async with httpx.AsyncClient(transport=httpx.MockTransport(request)) as http:
        client = MCPStreamableHttpClient(
            "https://mcp.example/rpc",
            client=http,
            input_handlers={"roots/list": roots},
            client_capabilities={"extensions": {"io.modelcontextprotocol/tasks": {}}},
        )
        task = await client.call_tool("lookup")
        final = await client.poll_task(task["taskId"], on_task=lambda value: observed.append(value["status"]))
        assert final["result"]["content"][0]["text"] == "done"
        assert await client.cancel_task("task") == {"resultType": "complete"}

    assert inputs == [{}]
    assert observed == ["input_required", "input_required", "completed"]
    assert methods == ["tools/call", "tasks/get", "tasks/update", "tasks/get", "tasks/get", "tasks/cancel"]
