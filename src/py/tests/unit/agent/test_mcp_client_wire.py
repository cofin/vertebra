"""Exercise the public MCP client against dated Streamable HTTP wire fixtures."""

import asyncio
import threading
from collections.abc import AsyncIterator, Callable
from typing import Any

import anyio
import httpx2
import pytest

from vertebra.agent.mcp.client import MCPClientError, MCPStreamableHttpClient
from vertebra.utils.serializers import decode_json, encode_json

VERSION = "io.modelcontextprotocol/protocolVersion"
CAPS = "io.modelcontextprotocol/clientCapabilities"


def _pool_recorder(
    monkeypatch: pytest.MonkeyPatch, handler: Callable[[httpx2.Request], httpx2.Response]
) -> list[httpx2.AsyncClient]:
    """Route every client the code under test constructs to ``handler`` and record each one."""
    created: list[httpx2.AsyncClient] = []
    construct = httpx2.AsyncClient

    def build(**options: Any) -> httpx2.AsyncClient:
        client = construct(transport=httpx2.MockTransport(handler), **options)
        created.append(client)
        return client

    monkeypatch.setattr(httpx2, "AsyncClient", build)
    return created


def _complete(req: httpx2.Request) -> httpx2.Response:
    frame = decode_json(req.content)
    return httpx2.Response(200, json={"jsonrpc": "2.0", "id": frame["id"], "result": {"content": []}})


@pytest.mark.anyio
async def test_mcp_client_pools_one_owned_client_until_closed(monkeypatch: pytest.MonkeyPatch) -> None:
    """Sequential calls share one pooled client, and a call after ``aclose`` opens a new one."""
    created = _pool_recorder(monkeypatch, _complete)
    client = MCPStreamableHttpClient("https://mcp.example/rpc", timeout_s=7.0)
    assert created == []
    for _ in range(10):
        assert await client.call_tool("lookup") == {"content": []}
    (pooled,) = created
    assert pooled.follow_redirects is False
    assert pooled.timeout == httpx2.Timeout(7.0)
    assert not pooled.is_closed

    await client.aclose()
    assert pooled.is_closed
    await client.aclose()
    assert len(created) == 1

    await client.call_tool("lookup")
    assert len(created) == 2 and not created[1].is_closed
    await client.aclose()
    assert created[1].is_closed


@pytest.mark.anyio
@pytest.mark.parametrize("fails", [False, True])
async def test_mcp_client_context_manager_closes_owned_client(monkeypatch: pytest.MonkeyPatch, fails: bool) -> None:
    """Leaving the context closes the pooled client on success and on error."""
    created = _pool_recorder(monkeypatch, _complete)
    try:
        async with MCPStreamableHttpClient("https://mcp.example/rpc") as client:
            await client.call_tool("lookup")
            assert not created[0].is_closed
            if fails:
                raise LookupError("caller failure")
    except LookupError:
        assert fails
    assert len(created) == 1 and created[0].is_closed


@pytest.mark.anyio
async def test_mcp_client_never_closes_or_replaces_an_injected_client(monkeypatch: pytest.MonkeyPatch) -> None:
    """An injected client carries every call and stays open after ``aclose``."""
    async with httpx2.AsyncClient(transport=httpx2.MockTransport(_complete)) as injected:
        created = _pool_recorder(monkeypatch, _complete)
        async with MCPStreamableHttpClient("https://mcp.example/rpc", client=injected) as client:
            await client.call_tool("lookup")
            await client.call_tool("lookup")
        assert created == []
        assert not injected.is_closed


@pytest.mark.anyio
async def test_mcp_client_ends_session_on_pooled_client_before_closing_it(monkeypatch: pytest.MonkeyPatch) -> None:
    """A session-mode client sends ``DELETE`` through its pool and then closes the pool."""
    methods: list[str] = []
    created: list[httpx2.AsyncClient] = []

    def request(req: httpx2.Request) -> httpx2.Response:
        if req.method == "DELETE":
            methods.append("DELETE")
            assert req.headers["mcp-session-id"] == "session"
            assert not created[0].is_closed
            return httpx2.Response(204)
        body = decode_json(req.content)
        methods.append(body["method"])
        if body["method"] == "initialize":
            return httpx2.Response(
                200,
                json={"jsonrpc": "2.0", "id": body["id"], "result": {"protocolVersion": "2025-06-18"}},
                headers={"Mcp-Session-Id": "session"},
            )
        if body["method"] == "notifications/initialized":
            return httpx2.Response(202)
        return httpx2.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": {"tools": []}})

    created = _pool_recorder(monkeypatch, request)
    client = MCPStreamableHttpClient("https://mcp.example/rpc", mode="session")
    assert await client.list_tools() == {"tools": []}
    await client.aclose()

    assert methods == ["initialize", "notifications/initialized", "tools/list", "DELETE"]
    assert len(created) == 1 and created[0].is_closed
    assert client.session_id is None


@pytest.mark.anyio
async def test_mcp_client_keeps_one_pooled_client_per_event_loop(monkeypatch: pytest.MonkeyPatch) -> None:
    """A second event loop gets its own pooled client, and ``aclose`` closes both."""
    created = _pool_recorder(monkeypatch, _complete)
    client = MCPStreamableHttpClient("https://mcp.example/rpc")
    other = asyncio.new_event_loop()
    thread = threading.Thread(target=other.run_forever, daemon=True)
    thread.start()
    try:
        await client.call_tool("lookup")
        for _ in range(2):
            await asyncio.wrap_future(asyncio.run_coroutine_threadsafe(client.call_tool("lookup"), other))
        assert len(created) == 2
        await client.aclose()
        assert [pooled.is_closed for pooled in created] == [True, True]
    finally:
        other.call_soon_threadsafe(other.stop)
        thread.join(timeout=5)
        other.close()


@pytest.mark.anyio
async def test_mcp_client_rejects_named_call_to_known_malformed_tool_until_repaired() -> None:
    """Only a newly listed valid descriptor makes an excluded tool callable again."""
    schema_type = "array"
    called: list[str] = []

    def request(req: httpx2.Request) -> httpx2.Response:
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
        return httpx2.Response(200, json={"jsonrpc": "2.0", "id": frame["id"], "result": result})

    async with httpx2.AsyncClient(transport=httpx2.MockTransport(request)) as http:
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

    def request(req: httpx2.Request) -> httpx2.Response:
        requests.append(str(req.url))
        assert req.headers["authorization"] == "Bearer resource-token"
        return httpx2.Response(307, headers={"location": "/other-resource"})

    async with httpx2.AsyncClient(transport=httpx2.MockTransport(request), follow_redirects=True) as http:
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

    def request(req: httpx2.Request) -> httpx2.Response:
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
                return httpx2.Response(
                    200, text=reply, headers={"Content-Type": "text/event-stream", "Mcp-Session-Id": "bad"}
                )
            assert params["inputResponses"] == {"root": {"roots": [{"uri": "file:///root"}]}}
            assert params["requestState"] == "opaque/"
            result = {"resultType": "complete", "content": [{"type": "text", "text": "ok"}]}
        return httpx2.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": result})

    async with httpx2.AsyncClient(transport=httpx2.MockTransport(request)) as http:
        client = MCPStreamableHttpClient("https://mcp.example/rpc", client=http, input_handlers={"roots/list": roots})
        await client.list_tools()
        actual = await client.call_tool("lookup", {"text": " padded "}, {VERSION: "wrong"})
        assert client.session_id is None

    assert len({body["id"] for body in calls}) == 3
    assert seen == [{}]
    assert actual["content"][0]["text"] == "ok"


@pytest.mark.parametrize("mode", ["sessionless", "stateful", "SESSION"])
def test_mcp_client_rejects_unknown_mode(mode: Any) -> None:
    """Only the stateless, session, and auto modes select a transport."""
    with pytest.raises(ValueError, match="Unknown MCP client mode"):
        MCPStreamableHttpClient("https://mcp.example/rpc", mode=mode)


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["session", "auto"])
async def test_mcp_client_session_handshake_and_shutdown(mode: Any) -> None:
    """A session connection negotiates a revision and terminates its session explicitly."""
    methods: list[str] = []
    token = "initial-token"

    async def token_provider() -> str:
        return token

    def request(req: httpx2.Request) -> httpx2.Response:
        if req.method == "DELETE":
            methods.append("DELETE")
            assert req.headers["mcp-session-id"] == "session"
            assert req.headers["authorization"] == "Bearer refreshed-token"
            return httpx2.Response(204)
        assert req.headers["authorization"] == "Bearer initial-token"
        body = decode_json(req.content)
        methods.append(body["method"])
        if body["method"] == "server/discover":
            assert mode == "auto"
            return httpx2.Response(400, text="Missing session")
        if body["method"] == "initialize":
            assert "mcp-session-id" not in req.headers
            assert body["params"]["protocolVersion"] == "2025-11-25"
            return httpx2.Response(
                200,
                json={"jsonrpc": "2.0", "id": body["id"], "result": {"protocolVersion": "2025-06-18"}},
                headers={"Mcp-Session-Id": "session"},
            )
        assert req.headers["mcp-session-id"] == "session"
        assert req.headers["mcp-protocol-version"] == "2025-06-18"
        if body["method"] == "notifications/initialized":
            assert "id" not in body
            return httpx2.Response(202)
        return httpx2.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": {"tools": []}})

    async with httpx2.AsyncClient(transport=httpx2.MockTransport(request)) as http:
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
async def test_mcp_client_auto_does_not_downgrade_on_stateless_header_error() -> None:
    """A recognized stateless response is surfaced with its protocol code and error data."""
    calls: list[str] = []

    def request(req: httpx2.Request) -> httpx2.Response:
        body = decode_json(req.content)
        calls.append(body["method"])
        return httpx2.Response(
            400,
            json={
                "jsonrpc": "2.0",
                "id": body["id"],
                "error": {"code": -32020, "message": "Header mismatch", "data": {"header": "Mcp-Method"}},
            },
        )

    async with httpx2.AsyncClient(transport=httpx2.MockTransport(request)) as http:
        client = MCPStreamableHttpClient("https://mcp.example/rpc", mode="auto", client=http)
        with pytest.raises(MCPClientError) as raised:
            await client.call_tool("example")

    assert calls == ["server/discover"]
    assert raised.value.code == -32020
    assert raised.value.status == 400
    assert raised.value.data == {"header": "Mcp-Method"}


@pytest.mark.anyio
async def test_mcp_client_cancellation_closes_live_response() -> None:
    """Abandoning a stateless call closes its HTTP stream without a second request."""
    notified = anyio.Event()
    closed = anyio.Event()
    methods: list[str] = []

    class LiveStream(httpx2.AsyncByteStream):
        async def __aiter__(self) -> AsyncIterator[bytes]:
            yield b'data: {"jsonrpc":"2.0","method":"notifications/progress"}\r'
            yield b"\n\r\n"
            await anyio.sleep_forever()

        async def aclose(self) -> None:
            closed.set()

    def request(req: httpx2.Request) -> httpx2.Response:
        methods.append(decode_json(req.content)["method"])
        return httpx2.Response(200, stream=LiveStream(), headers={"Content-Type": "text/event-stream"})

    def notify(frame: dict[str, Any]) -> None:
        assert frame["method"] == "notifications/progress"
        notified.set()

    async with httpx2.AsyncClient(transport=httpx2.MockTransport(request)) as http:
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

    def request(req: httpx2.Request) -> httpx2.Response:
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
        return httpx2.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": result})

    async with httpx2.AsyncClient(transport=httpx2.MockTransport(request)) as http:
        client = MCPStreamableHttpClient(
            "https://mcp.example/rpc",
            client=http,
            input_handlers={"roots/list": roots},
            client_capabilities={"extensions": {"io.modelcontextprotocol/tasks": {}}},
        )
        task = await client.call_tool("lookup")
        final = await client.poll_task(task["taskId"], on_task=lambda value: observed.append(value["status"]))
        assert "result" in final
        assert final["result"]["content"][0]["text"] == "done"
        assert await client.cancel_task("task") == {"resultType": "complete"}

    assert inputs == [{}]
    assert observed == ["input_required", "input_required", "completed"]
    assert methods == ["tools/call", "tasks/get", "tasks/update", "tasks/get", "tasks/get", "tasks/cancel"]
