"""Exercise the public MCP client against dated Streamable HTTP wire fixtures."""

import asyncio
import logging
import sys
import threading
from typing import Any, cast

import pytest

from tests.unit._wire import WireRequest, WireResponse, WireServer
from vertebra.agent.bridges.mcp import discover_mcp_tools
from vertebra.agent.mcp.client import (
    MAX_OUTPUT_SCHEMA_CHARS,
    MCPClient,
    MCPClientError,
    MCPStreamableHttpClient,
)
from vertebra.agent.mcp.client.models import _events as _iter_mcp_sse_events
from vertebra.agent.mcp.stdio_bridge import PooledBridgeTransport
from vertebra.utils.concurrency import TaskGroup
from vertebra.utils.http_client import AsyncHttpClient
from vertebra.utils.serializers import decode_json, encode_json, encode_json_bytes

VERSION = "io.modelcontextprotocol/protocolVersion"
CAPS = "io.modelcontextprotocol/clientCapabilities"


def _json(status: int, body: Any = None, headers: dict[str, str] | None = None) -> WireResponse:
    pairs = (
        (("Content-Type", "application/json"), *(headers or {}).items())
        if body is not None
        else tuple((headers or {}).items())
    )
    return WireResponse(status=status, headers=pairs, chunks=(encode_json_bytes(body),) if body is not None else ())


def _text(status: int, text: str, headers: dict[str, str] | None = None) -> WireResponse:
    return WireResponse(status=status, headers=tuple((headers or {}).items()), chunks=(text.encode(),))


def _complete(req: WireRequest) -> WireResponse:
    frame = decode_json(req.body)
    return _json(200, {"jsonrpc": "2.0", "id": frame["id"], "result": {"content": []}})


async def test_mcp_client_reuses_connections_until_closed() -> None:
    """Sequential calls reuse pooled connections, and a call after ``aclose`` opens a new one."""
    async with WireServer(_complete) as server:
        client = MCPStreamableHttpClient(f"{server.url}/rpc", timeout_s=7.0)
        for _ in range(8):
            assert await client.call_tool("lookup") == {"content": []}
        pooled = server.connections
        assert 1 <= pooled < 8
        await client.aclose()
        await server.wait_disconnect()
        await client.aclose()
        await client.call_tool("lookup")
        assert server.connections == pooled + 1
        await client.aclose()
    assert all(request.target == "/rpc" for request in server.requests)


@pytest.mark.parametrize("fails", [False, True])
async def test_mcp_client_context_manager_closes_owned_client(fails: bool) -> None:
    """Leaving the context closes the owned client on success and on error."""
    async with WireServer(_complete) as server:
        if fails:
            with pytest.raises(LookupError, match="caller failure"):
                async with MCPStreamableHttpClient(f"{server.url}/rpc") as client:
                    await client.call_tool("lookup")
                    raise LookupError("caller failure")
        else:
            async with MCPStreamableHttpClient(f"{server.url}/rpc") as client:
                await client.call_tool("lookup")
        await server.wait_disconnect()


async def test_mcp_client_never_closes_an_injected_client() -> None:
    """An injected client carries every call and stays open after ``aclose``."""
    async with WireServer(_complete) as server:
        injected = AsyncHttpClient(trust_env=False)
        async with MCPStreamableHttpClient(f"{server.url}/rpc", client=injected) as client:
            for _ in range(8):
                await client.call_tool("lookup")
        assert not injected.closed
        assert 1 <= server.connections < 8


async def test_mcp_client_ends_session_before_closing_owned_client() -> None:
    """A session-mode client sends ``DELETE`` on its owned client and then closes it."""
    methods: list[str] = []

    def request(req: WireRequest) -> WireResponse:
        if req.method == "DELETE":
            methods.append("DELETE")
            assert req.header("mcp-session-id") == "session"
            return _json(204)
        body = decode_json(req.body)
        methods.append(body["method"])
        if body["method"] == "initialize":
            return _json(
                200,
                {"jsonrpc": "2.0", "id": body["id"], "result": {"protocolVersion": "2025-06-18"}},
                {"Mcp-Session-Id": "session"},
            )
        if body["method"] == "notifications/initialized":
            return _json(202)
        return _json(200, {"jsonrpc": "2.0", "id": body["id"], "result": {"tools": []}})

    async with WireServer(request) as server:
        client = MCPStreamableHttpClient(f"{server.url}/rpc", mode="session")
        assert await client.list_tools() == {"tools": []}
        await client.aclose()
        await server.wait_disconnect()

    assert methods == ["initialize", "notifications/initialized", "tools/list", "DELETE"]
    assert client.session_id is None


async def test_mcp_client_shares_one_owned_client_across_event_loops() -> None:
    """A second event loop reuses the same native client and pool."""
    async with WireServer(_complete) as server:
        client = MCPStreamableHttpClient(f"{server.url}/rpc")
        other = asyncio.new_event_loop()
        thread = threading.Thread(target=other.run_forever, daemon=True)
        thread.start()
        try:
            await client.call_tool("lookup")
            for _ in range(7):
                await asyncio.wrap_future(asyncio.run_coroutine_threadsafe(client.call_tool("lookup"), other))
            assert 1 <= server.connections < 8
            await client.aclose()
        finally:
            other.call_soon_threadsafe(other.stop)
            thread.join(timeout=5)
            other.close()


async def test_mcp_client_reads_sse_response_split_across_chunks() -> None:
    """A notification split across chunks is observed before the final result."""
    observed: list[str] = []

    def request(req: WireRequest) -> WireResponse:
        frame = decode_json(req.body)
        result = encode_json({"jsonrpc": "2.0", "id": frame["id"], "result": {"content": []}})
        wire = (
            'data: {"jsonrpc":"2.0","method":"notifications/progress"}\r\n\r\n'
            f"event: message\r\ndata: {result}\r\n\r\n"
        ).encode()
        chunks = tuple(wire[offset : offset + 7] for offset in range(0, len(wire), 7))
        return WireResponse(headers=(("Content-Type", "text/event-stream"),), chunks=chunks, delay_s=0.001)

    async with (
        WireServer(request) as server,
        MCPStreamableHttpClient(
            f"{server.url}/rpc", on_notification=lambda frame: observed.append(frame["method"])
        ) as client,
    ):
        assert await client.call_tool("lookup") == {"content": []}
    assert observed == ["notifications/progress"]


async def test_mcp_client_default_transport_needs_no_optional_package(monkeypatch: pytest.MonkeyPatch) -> None:
    """The owned transport works with ``httpx`` and ``httpx2`` blocked."""
    monkeypatch.setitem(sys.modules, "httpx", None)
    monkeypatch.setitem(sys.modules, "httpx2", None)
    async with WireServer(_complete) as server, MCPStreamableHttpClient(f"{server.url}/rpc") as client:
        assert await client.call_tool("lookup") == {"content": []}


async def test_mcp_client_rejects_named_call_to_known_malformed_tool_until_repaired() -> None:
    """Only a newly listed valid descriptor makes an excluded tool callable again."""
    schema_type = "array"
    called: list[str] = []

    def request(req: WireRequest) -> WireResponse:
        frame = decode_json(req.body)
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
        return _json(200, {"jsonrpc": "2.0", "id": frame["id"], "result": result})

    async with WireServer(request) as server:
        http = AsyncHttpClient(trust_env=False)
        client = MCPStreamableHttpClient(f"{server.url}/rpc", client=http)
        assert (await client.list_tools())["tools"] == []
        with pytest.raises(MCPClientError, match="invalid MCP tool header annotations"):
            await client.call_tool("lookup", {"query": ["value"]})
        assert called == []
        schema_type = "string"
        assert [tool["name"] for tool in (await client.list_tools())["tools"]] == ["lookup"]
        await client.call_tool("lookup", {"query": "value"})
    assert called == ["lookup"]


async def test_mcp_bearer_does_not_follow_even_same_origin_redirects() -> None:
    """A redirect reaches the caller as a status, and a redirect-following client is refused."""
    requests: list[str] = []

    def request(req: WireRequest) -> WireResponse:
        requests.append(req.target)
        assert req.header("authorization") == "Bearer resource-token"
        return _json(307, None, {"location": "/other-resource"})

    with pytest.raises(ValueError, match="does not follow redirects"):
        MCPStreamableHttpClient("https://mcp.example/rpc", client=AsyncHttpClient(follow_redirects=True))
    async with WireServer(request) as server:
        client = MCPStreamableHttpClient(f"{server.url}/rpc", bearer_token="resource-token")
        with pytest.raises(MCPClientError) as error:
            await client.discover()
        await client.aclose()
    assert error.value.status == 307 and requests == ["/rpc"]


async def test_mcp_client_drives_sse_mrtr_with_fresh_id_and_routing_headers() -> None:
    """The continuation repeats the request with an unchanged token and one response map."""
    calls: list[dict[str, Any]] = []
    seen: list[dict[str, Any]] = []

    async def roots(params: dict[str, Any]) -> dict[str, Any]:
        seen.append(params)
        return {"roots": [{"uri": "file:///root"}]}

    def request(req: WireRequest) -> WireResponse:
        body = decode_json(req.body)
        calls.append(body)
        params = body["params"]
        assert req.header("mcp-protocol-version") == params["_meta"][VERSION] == "2026-07-28"
        assert req.header("mcp-session-id") is None
        assert req.header("mcp-method") == body["method"]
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
            assert req.header("mcp-name") == "lookup"
            assert req.header("mcp-param-query") == "=?base64?IHBhZGRlZCA=?="
            assert params["_meta"][CAPS] == {"roots": {}}
            assert params["arguments"] == {"text": " padded "}
            if "inputResponses" not in params:
                reply = (
                    'data: {"jsonrpc":"2.0","id":'
                    + encode_json(body["id"])
                    + ',\r\ndata: "result":{"resultType":"input_required","requestState":"opaque/",'
                    '"inputRequests":{"root":{"method":"roots/list"}}}}\r\n\r\n'
                )
                return _text(200, reply, {"Content-Type": "text/event-stream", "Mcp-Session-Id": "bad"})
            assert params["inputResponses"] == {"root": {"roots": [{"uri": "file:///root"}]}}
            assert params["requestState"] == "opaque/"
            result = {"resultType": "complete", "content": [{"type": "text", "text": "ok"}]}
        return _json(200, {"jsonrpc": "2.0", "id": body["id"], "result": result})

    async with WireServer(request) as server:
        http = AsyncHttpClient(trust_env=False)
        client = MCPStreamableHttpClient(f"{server.url}/rpc", client=http, input_handlers={"roots/list": roots})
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


@pytest.mark.parametrize("mode", ["session", "auto"])
async def test_mcp_client_session_handshake_and_shutdown(mode: Any) -> None:
    """A session connection negotiates a revision and terminates its session explicitly."""
    methods: list[str] = []
    token = "initial-token"

    async def token_provider() -> str:
        return token

    def request(req: WireRequest) -> WireResponse:
        if req.method == "DELETE":
            methods.append("DELETE")
            assert req.header("mcp-session-id") == "session"
            assert req.header("authorization") == "Bearer refreshed-token"
            return _json(204)
        assert req.header("authorization") == "Bearer initial-token"
        body = decode_json(req.body)
        methods.append(body["method"])
        if body["method"] == "server/discover":
            assert mode == "auto"
            return _text(400, "Missing session")
        if body["method"] == "initialize":
            assert req.header("mcp-session-id") is None
            assert body["params"]["protocolVersion"] == "2025-11-25"
            return _json(
                200,
                {"jsonrpc": "2.0", "id": body["id"], "result": {"protocolVersion": "2025-06-18"}},
                {"Mcp-Session-Id": "session"},
            )
        assert req.header("mcp-session-id") == "session"
        assert req.header("mcp-protocol-version") == "2025-06-18"
        if body["method"] == "notifications/initialized":
            assert "id" not in body
            return _json(202)
        return _json(200, {"jsonrpc": "2.0", "id": body["id"], "result": {"tools": []}})

    async with WireServer(request) as server:
        http = AsyncHttpClient(trust_env=False)
        client = MCPStreamableHttpClient(f"{server.url}/rpc", mode=mode, client=http, token_provider=token_provider)
        assert await client.list_tools() == {"tools": []}
        token = "refreshed-token"
        await client.aclose()
        assert not http.closed

    assert methods == (["server/discover"] if mode == "auto" else []) + [
        "initialize",
        "notifications/initialized",
        "tools/list",
        "DELETE",
    ]


async def test_mcp_client_auto_does_not_downgrade_on_stateless_header_error() -> None:
    """A recognized stateless response is surfaced with its protocol code and error data."""
    calls: list[str] = []

    def request(req: WireRequest) -> WireResponse:
        body = decode_json(req.body)
        calls.append(body["method"])
        return _json(
            400,
            {
                "jsonrpc": "2.0",
                "id": body["id"],
                "error": {"code": -32020, "message": "Header mismatch", "data": {"header": "Mcp-Method"}},
            },
        )

    async with WireServer(request) as server:
        http = AsyncHttpClient(trust_env=False)
        client = MCPStreamableHttpClient(f"{server.url}/rpc", mode="auto", client=http)
        with pytest.raises(MCPClientError) as raised:
            await client.call_tool("example")

    assert calls == ["server/discover"]
    assert raised.value.code == -32020
    assert raised.value.status == 400
    assert raised.value.data == {"header": "Mcp-Method"}


async def test_mcp_client_cancellation_closes_live_response() -> None:
    """Abandoning a stateless call closes its HTTP stream without a second request."""
    notified = asyncio.Event()
    methods: list[str] = []

    def request(req: WireRequest) -> WireResponse:
        methods.append(decode_json(req.body)["method"])
        return WireResponse(
            headers=(("Content-Type", "text/event-stream"),),
            chunks=(b'data: {"jsonrpc":"2.0","method":"notifications/progress"}\r', b"\n\r\n"),
            hold_open=True,
        )

    def notify(frame: dict[str, Any]) -> None:
        assert frame["method"] == "notifications/progress"
        notified.set()

    async with WireServer(request) as server:
        client = MCPStreamableHttpClient(f"{server.url}/rpc", client=AsyncHttpClient(), on_notification=notify)
        async with TaskGroup() as group:
            group.start_soon(client.call_tool, "pending")
            async with asyncio.timeout(2):
                await notified.wait()
            group.cancel()
        await server.wait_disconnect()
    assert methods == ["tools/call"]


async def test_mcp_client_tasks_flat_results_and_deduplicated_input() -> None:
    """Polling handles eventual acknowledgements and invokes an input handler once."""
    methods: list[str] = []
    observed: list[str] = []
    inputs: list[dict[str, Any]] = []

    def roots(params: dict[str, Any]) -> dict[str, Any]:
        inputs.append(params)
        return {"roots": [{"uri": "file:///root"}]}

    def request(req: WireRequest) -> WireResponse:
        body = decode_json(req.body)
        method = body["method"]
        methods.append(method)
        result: dict[str, Any] = {"resultType": "complete"}
        if method == "tools/call":
            result = {"resultType": "task", "taskId": "task", "status": "working"}
        else:
            assert req.header("mcp-name") == body["params"]["taskId"] == "task"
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
        return _json(200, {"jsonrpc": "2.0", "id": body["id"], "result": result})

    async with WireServer(request) as server:
        http = AsyncHttpClient(trust_env=False)
        client = MCPStreamableHttpClient(
            f"{server.url}/rpc",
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


async def test_mcp_client_refresh_tool_detects_cyclic_cursor() -> None:
    """MCPStreamableHttpClient._refresh_tool raises MCPClientError when pagination repeats a cursor."""
    cursors = iter(["c1", "c2", "c1"])

    async def transport(url: str, headers: dict[str, str], body: bytes) -> tuple[int, dict[str, str], bytes]:
        frame = decode_json(body)
        return (
            200,
            {"Content-Type": "application/json"},
            encode_json_bytes(
                {"jsonrpc": "2.0", "id": frame["id"], "result": {"tools": [], "nextCursor": next(cursors)}}
            ),
        )

    client = MCPStreamableHttpClient("http://mcp.local", transport=transport)
    with pytest.raises(MCPClientError, match="Cyclic pagination cursor"):
        await client._refresh_tool("missing")


async def test_mcp_client_refresh_tool_enforces_page_limit() -> None:
    """MCPStreamableHttpClient._refresh_tool stops with MCPClientError after 1000 pages."""
    counter = 0

    async def transport(url: str, headers: dict[str, str], body: bytes) -> tuple[int, dict[str, str], bytes]:
        nonlocal counter
        counter += 1
        frame = decode_json(body)
        return (
            200,
            {"Content-Type": "application/json"},
            encode_json_bytes(
                {"jsonrpc": "2.0", "id": frame["id"], "result": {"tools": [], "nextCursor": f"p{counter}"}}
            ),
        )

    client = MCPStreamableHttpClient("http://mcp.local", transport=transport)
    with pytest.raises(MCPClientError, match="1000 pages"):
        await client._refresh_tool("missing")
    assert counter == 1000


def test_pooled_bridge_transport_rejects_follow_redirects_client() -> None:
    """PooledBridgeTransport refuses injected clients configured to follow redirects."""
    redirecting = type("FakeClient", (), {"follow_redirects": True})()
    with pytest.raises(ValueError, match="follow redirects"):
        PooledBridgeTransport(client=cast("Any", redirecting))


@pytest.mark.parametrize(
    "host", ["100.64.0.1", "2130706433", "0x7f000001", "[::ffff:127.0.0.1]", "[2002:0a00:1::]", "[2001:0:7f00:1::]"]
)
def test_server_url_rejects_non_public_addresses(host: str) -> None:
    from vertebra.agent.mcp.client import validate_mcp_server_url

    url = f"https://{host}/mcp"
    with pytest.raises(ValueError, match="private-address policy"):
        validate_mcp_server_url(url)
    assert validate_mcp_server_url(url, allow_private_addresses=True) == url


@pytest.mark.parametrize(
    ("include_output_schema", "use_oversized", "expect_schema"),
    [
        (False, False, False),
        (True, False, True),
        (True, True, False),
    ],
)
async def test_mcp_client_output_schema_cap_filtering(
    caplog: pytest.LogCaptureFixture,
    include_output_schema: bool,
    use_oversized: bool,
    expect_schema: bool,
) -> None:
    """include_output_schema defaults to False, retains small schemas when True, and omits oversized schemas with a warning."""
    small_schema = {"type": "object", "properties": {"ok": {"type": "boolean"}}}
    oversized_schema = {
        "type": "object",
        "properties": {"payload": {"type": "string", "description": "x" * (MAX_OUTPUT_SCHEMA_CHARS + 64)}},
    }
    schema_to_send = oversized_schema if use_oversized else small_schema

    async def transport(url: str, headers: dict[str, str], body: bytes) -> tuple[int, dict[str, str], bytes]:
        _ = url, headers
        frame = decode_json(body)
        if frame["method"] == "server/discover":
            result: dict[str, Any] = {
                "resultType": "complete",
                "supportedVersions": ["2026-07-28"],
                "capabilities": {},
            }
        else:
            result = {
                "tools": [
                    {
                        "name": "sample_tool",
                        "description": "Sample",
                        "inputSchema": {"type": "object"},
                        "outputSchema": schema_to_send,
                    }
                ]
            }
        return (
            200,
            {"Content-Type": "application/json"},
            encode_json_bytes({"jsonrpc": "2.0", "id": frame["id"], "result": result}),
        )

    caplog.set_level(logging.WARNING, logger="vertebra.agent.mcp.client.models")
    async with MCPStreamableHttpClient(
        "https://mcp.example.com/rpc",
        transport=transport,
        include_output_schema=include_output_schema,
    ) as raw_client:
        listed = await raw_client.list_tools()
        tool_entry = listed["tools"][0]
        if expect_schema:
            assert tool_entry["outputSchema"] == small_schema
        else:
            assert "outputSchema" not in tool_entry

    async with MCPClient(
        "https://mcp.example.com/rpc",
        http_transport=transport,
        include_output_schema=include_output_schema,
    ) as facade_client:
        facade_listed = await facade_client.list_tools()
        if expect_schema:
            assert facade_listed["tools"][0]["outputSchema"] == small_schema
        else:
            assert "outputSchema" not in facade_listed["tools"][0]

        discovered = await discover_mcp_tools(facade_client, include_output_schema=include_output_schema)
        if expect_schema:
            assert discovered[0].output_schema == small_schema
        else:
            assert discovered[0].output_schema is None

    if use_oversized and include_output_schema:
        assert any("outputSchema" in rec.message and "sample_tool" in rec.message for rec in caplog.records)


@pytest.mark.parametrize(
    ("expired_status", "consecutive_failures", "mode"),
    [
        (404, False, "session"),
        (410, False, "session"),
        (404, True, "session"),
        (404, False, "stateless"),
    ],
)
async def test_mcp_client_dropped_session_single_retry(
    expired_status: int,
    consecutive_failures: bool,
    mode: str,
) -> None:
    """Session-mode HTTP 404/410 re-initializes once with fresh request ID; consecutive errors and stateless mode fail directly."""
    session_counter = 0
    call_ids: list[str] = []
    methods: list[str] = []
    seen_sessions: list[str | None] = []

    def request(req: WireRequest) -> WireResponse:
        nonlocal session_counter
        if req.method == "GET":
            return _text(405, "")
        if req.method == "DELETE":
            return _json(204)
        body = decode_json(req.body)
        method = body["method"]
        methods.append(method)
        seen_sessions.append(req.header("mcp-session-id"))
        if method == "server/discover":
            return _json(
                200,
                {
                    "jsonrpc": "2.0",
                    "id": body["id"],
                    "result": {"resultType": "complete", "supportedVersions": ["2026-07-28"], "capabilities": {}},
                },
            )
        if method == "initialize":
            session_counter += 1
            return _json(
                200,
                {"jsonrpc": "2.0", "id": body["id"], "result": {"protocolVersion": "2025-06-18"}},
                {"Mcp-Session-Id": f"sess-{session_counter}"},
            )
        if method == "notifications/initialized":
            return _json(202)
        if method == "tools/call":
            call_ids.append(str(body["id"]))
            if mode == "stateless":
                return _json(expired_status)
            if len(call_ids) == 1 or consecutive_failures:
                return _json(expired_status)
            return _json(
                200, {"jsonrpc": "2.0", "id": body["id"], "result": {"content": [{"type": "text", "text": "ok"}]}}
            )
        return _json(200, {"jsonrpc": "2.0", "id": body["id"], "result": {}})

    async with WireServer(request) as server:
        client = MCPStreamableHttpClient(
            f"{server.url}/rpc",
            mode=cast("Any", mode),
            enable_get_sse=False,
        )
        try:
            if consecutive_failures or mode == "stateless":
                with pytest.raises(MCPClientError) as exc_info:
                    await client.call_tool("echo")
                assert exc_info.value.status == expired_status
                if mode == "stateless":
                    assert session_counter == 0
                    assert len(call_ids) == 1
                else:
                    assert session_counter == 2
                    assert len(call_ids) == 2
                    assert call_ids[0] != call_ids[1]
            else:
                res = await client.call_tool("echo")
                assert res == {"content": [{"type": "text", "text": "ok"}]}
                assert session_counter == 2
                assert client.session_id == "sess-2"
                assert len(call_ids) == 2
                assert call_ids[0] != call_ids[1]
                assert seen_sessions[2] == "sess-1"
                assert seen_sessions[5] == "sess-2"
        finally:
            await client.aclose()


async def test_mcp_client_tracks_last_event_id_on_get_sse_reconnect_and_respects_spec() -> None:
    """Verify SSE id: parsing updates Last-Event-ID on reconnect, ignores NUL ids, and clears on empty id:."""
    seen_last_event_ids: list[str | None] = []
    get_count = 0

    async def _sse_chunks(payload: bytes) -> Any:
        yield payload

    async def _transport(method: str, _url: str, headers: dict[str, str], body: bytes) -> Any:
        nonlocal get_count
        if method == "POST":
            frame = decode_json(body)
            if frame.get("method") == "initialize":
                return (
                    200,
                    {"Content-Type": "application/json", "Mcp-Session-Id": "sess-resume"},
                    encode_json_bytes(
                        {
                            "jsonrpc": "2.0",
                            "id": frame["id"],
                            "result": {"protocolVersion": "2025-11-25", "capabilities": {}},
                        }
                    ),
                )
            return 202, {}, b""
        if method == "GET":
            get_count += 1
            seen_last_event_ids.append(headers.get("Last-Event-ID"))
            if get_count == 1:
                stream = (
                    b"id: evt-42\n"
                    b'data: {"jsonrpc":"2.0","method":"notifications/message","params":{"data":"one"}}\n\n'
                    b"id: bad\x00id\n"
                    b'data: {"jsonrpc":"2.0","method":"notifications/message","params":{"data":"two"}}\n\n'
                )
            elif get_count == 2:
                stream = b'id:\ndata: {"jsonrpc":"2.0","method":"notifications/message","params":{"data":"three"}}\n\n'
            else:
                stream = b""
            return 200, {"Content-Type": "text/event-stream"}, _sse_chunks(stream)
        return 200, {}, b""

    received: list[str] = []
    client = MCPStreamableHttpClient(
        "http://example.test/mcp",
        mode="session",
        enable_get_sse=False,
        transport=_transport,
        on_notification=lambda frame: received.append(str(frame["params"]["data"])),
    )
    try:
        await client.initialize()
        await client.start_get_sse_listener()
        assert client._get_sse_task is not None
        await client._get_sse_task
        first_event_id = client._last_event_id
        assert first_event_id == "evt-42"

        await client.start_get_sse_listener()
        assert client._get_sse_task is not None
        await client._get_sse_task
        second_event_id = client._last_event_id
        assert second_event_id is None

        await client.start_get_sse_listener()
        assert client._get_sse_task is not None
        await client._get_sse_task
    finally:
        await client.aclose()

    assert seen_last_event_ids == [None, "evt-42", None]
    assert received == ["one", "two", "three"]


async def test_mcp_client_get_sse_spawns_server_requests_without_stalling_reader() -> None:
    """Verify server-initiated requests on GET SSE run in tracked background tasks without blocking subsequent events."""
    second_event_seen = asyncio.Event()
    server_reply_posted = asyncio.Event()
    posted_replies: list[dict[str, Any]] = []

    async def _sse_stream() -> Any:
        yield (
            b"id: req-1\n"
            b'data: {"jsonrpc":"2.0","id":"srv-1","method":"roots/list","params":{}}\n\n'
            b"id: notif-2\n"
            b'data: {"jsonrpc":"2.0","method":"notifications/message","params":{"data":"after-req"}}\n\n'
        )
        await server_reply_posted.wait()

    async def _roots_handler(_params: dict[str, Any]) -> dict[str, Any]:
        async with asyncio.timeout(2.0):
            await second_event_seen.wait()
        return {"roots": [{"uri": "file:///workspace"}]}

    async def _transport(method: str, _url: str, _headers: dict[str, str], body: bytes) -> Any:
        if method == "POST":
            frame = decode_json(body)
            if frame.get("method") == "initialize":
                return (
                    200,
                    {"Content-Type": "application/json", "Mcp-Session-Id": "sess-get-rpc"},
                    encode_json_bytes(
                        {
                            "jsonrpc": "2.0",
                            "id": frame["id"],
                            "result": {"protocolVersion": "2025-11-25", "capabilities": {}},
                        }
                    ),
                )
            if "result" in frame and frame.get("id") == "srv-1":
                posted_replies.append(frame)
                server_reply_posted.set()
            return 202, {}, b""
        if method == "GET":
            return 200, {"Content-Type": "text/event-stream"}, _sse_stream()
        return 200, {}, b""

    def _on_notif(frame: dict[str, Any]) -> None:
        if frame.get("method") == "notifications/message":
            second_event_seen.set()

    client = MCPStreamableHttpClient(
        "http://example.test/mcp",
        mode="session",
        enable_get_sse=True,
        transport=_transport,
        roots=_roots_handler,
        on_notification=_on_notif,
    )
    try:
        await client.initialize()
        async with asyncio.timeout(2.0):
            await server_reply_posted.wait()
    finally:
        await client.aclose()

    assert len(posted_replies) == 1
    assert posted_replies[0]["result"] == {"roots": [{"uri": "file:///workspace"}]}
    assert not client._get_sse_callback_tasks


async def test_post_and_listen_sse_do_not_overwrite_get_last_event_id_and_eof_without_blank_line() -> None:
    """POST and subscriptions/listen SSE IDs do not overwrite GET Last-Event-ID, and unterminated EOF IDs are skipped."""

    async def _transport(method: str, _url: str, _headers: dict[str, str], body: bytes) -> Any:
        if method == "DELETE":
            return 200, {}, b""
        assert method == "POST"
        frame = decode_json(body)
        if frame.get("method") == "initialize":
            return (
                200,
                {"Content-Type": "application/json", "Mcp-Session-Id": "sess-id-iso"},
                encode_json_bytes(
                    {
                        "jsonrpc": "2.0",
                        "id": frame["id"],
                        "result": {"protocolVersion": "2025-11-25", "capabilities": {}},
                    }
                ),
            )
        if frame.get("method") == "ping":
            sse_body = (
                b"id: post-99\ndata: "
                + encode_json_bytes({"jsonrpc": "2.0", "id": frame["id"], "result": {"ok": True}})
                + b"\n\n"
            )
            return 200, {"Content-Type": "text/event-stream"}, sse_body
        listen_body = (
            b"id: listen-77\ndata: "
            + encode_json_bytes({"jsonrpc": "2.0", "method": "notifications/message", "params": {"n": 1}})
            + b"\n\n"
        )
        return 200, {"Content-Type": "text/event-stream"}, listen_body

    client = MCPStreamableHttpClient(
        "http://example.test/mcp",
        mode="session",
        enable_get_sse=False,
        transport=_transport,
    )
    try:
        await client.initialize()
        await client._drain_get_sse_events(
            b'id: get-42\ndata: {"jsonrpc":"2.0","method":"notifications/message","params":{}}\n\n'
        )
        assert client._last_event_id == "get-42"

        assert await client.ping() == {"ok": True}
        assert client._last_event_id == "get-42"

        frames = [item async for item in client.subscriptions_listen({})]
        assert len(frames) == 1
        assert client._last_event_id == "get-42"
    finally:
        await client.aclose()

    recorded_ids: list[str | None] = []
    events = [
        item
        async for item in _iter_mcp_sse_events(
            b"id: complete-1\ndata: first\n\nid: trailing-2\ndata: second\n",
            on_event_id=recorded_ids.append,
        )
    ]
    assert events == [(None, "first"), (None, "second")]
    assert recorded_ids == ["complete-1"]


@pytest.mark.parametrize(
    ("task_arg", "meta_arg", "expected_task", "expected_meta"),
    [
        (True, None, {}, None),
        ({"ttl": 5000}, None, {"ttl": 5000}, None),
        (True, {"trace": "test-trace"}, {}, {"trace": "test-trace"}),
        (False, None, None, None),
        (None, None, None, None),
    ],
)
async def test_mcp_client_call_tool_task_parameter(
    task_arg: bool | dict[str, Any] | None,
    meta_arg: dict[str, Any] | None,
    expected_task: dict[str, Any] | None,
    expected_meta: dict[str, Any] | None,
) -> None:
    """call_tool forwards top-level params.task only when task is True or a mapping."""
    captured: list[dict[str, Any]] = []

    def request(req: WireRequest) -> WireResponse:
        if req.method == "DELETE":
            return _json(204)
        frame = decode_json(req.body)
        captured.append(frame)
        if frame["method"] == "initialize":
            return _json(
                200,
                {"jsonrpc": "2.0", "id": frame["id"], "result": {"protocolVersion": "2025-11-25"}},
                {"Mcp-Session-Id": "sess-task"},
            )
        if frame["method"] == "notifications/initialized":
            return _json(202)
        return _json(200, {"jsonrpc": "2.0", "id": frame["id"], "result": {"taskId": "task-1", "status": "working"}})

    async with (
        WireServer(request) as server,
        MCPStreamableHttpClient(
            f"{server.url}/rpc",
            mode="session",
            bearer_token="test-token-placeholder",
            enable_get_sse=False,
        ) as client,
    ):
        await client.call_tool("slow", {"x": 1}, meta_arg, task=task_arg)

    call_frame = next(frame for frame in captured if frame["method"] == "tools/call")
    params = call_frame["params"]
    assert params["name"] == "slow"
    assert params["arguments"] == {"x": 1}
    if expected_task is None:
        assert "task" not in params
    else:
        assert params["task"] == expected_task
    if expected_meta is None:
        assert "_meta" not in params
    else:
        assert params["_meta"] == expected_meta


@pytest.mark.parametrize("bad_timeout", [0, -1.0, float("nan"), float("inf"), False, True])
async def test_mcp_client_get_task_result_rejects_invalid_timeout_before_prepare(bad_timeout: Any) -> None:
    """get_task_result validates timeout_s before connecting or sending a handshake."""
    calls: list[str] = []

    async def transport(
        method: str,
        _url: str,
        _headers: dict[str, str],
        body: bytes,
    ) -> tuple[int, dict[str, str], bytes]:
        calls.append(f"{method}:{decode_json(body)['method']}")
        return 200, {"Content-Type": "application/json"}, b"{}"

    async with MCPStreamableHttpClient(
        "http://mcp.local/rpc",
        mode="session",
        enable_get_sse=False,
        transport=transport,
    ) as client:
        with pytest.raises(ValueError, match="timeout_s"):
            await client.get_task_result("task-1", timeout_s=bad_timeout)

    assert calls == []


async def test_mcp_client_get_task_result_short_timeout_cancels_handshake() -> None:
    """An explicit short timeout cancels an unconnected session handshake before tasks/result runs."""
    started = asyncio.Event()
    release = asyncio.Event()
    methods: list[str] = []

    async def transport(
        method: str,
        _url: str,
        _headers: dict[str, str],
        body: bytes,
    ) -> tuple[int, dict[str, str], bytes]:
        assert method == "POST"
        frame = decode_json(body)
        methods.append(frame["method"])
        started.set()
        await release.wait()
        return (
            200,
            {"Content-Type": "application/json", "Mcp-Session-Id": "sess-slow"},
            encode_json_bytes({"jsonrpc": "2.0", "id": frame["id"], "result": {"protocolVersion": "2025-11-25"}}),
        )

    client = MCPStreamableHttpClient(
        "http://mcp.local/rpc",
        mode="session",
        timeout_s=5.0,
        enable_get_sse=False,
        transport=transport,
    )
    try:
        with pytest.raises(TimeoutError):
            await client.get_task_result("task-1", timeout_s=0.05)
        assert started.is_set()
        assert methods == ["initialize"]
    finally:
        release.set()
        await client.aclose()


async def test_mcp_client_get_task_result_uses_long_read_client_and_respects_timeout() -> None:
    """get_task_result bypasses self.timeout_s via a lazily owned long-read client and honors explicit timeout_s."""
    seen_headers: list[tuple[str | None, str | None]] = []
    block_timeout_call = asyncio.Event()
    timeout_call_started = asyncio.Event()
    call_count = 0

    async def request(req: WireRequest) -> WireResponse:
        nonlocal call_count
        if req.method == "DELETE":
            return _json(204)
        frame = decode_json(req.body)
        if frame["method"] == "initialize":
            return _json(
                200,
                {"jsonrpc": "2.0", "id": frame["id"], "result": {"protocolVersion": "2025-11-25"}},
                {"Mcp-Session-Id": "sess-long"},
            )
        if frame["method"] == "notifications/initialized":
            return _json(202)
        assert frame["method"] == "tasks/result"
        assert frame["params"] == {"taskId": "task-long"}
        seen_headers.append((req.header("mcp-method"), req.header("mcp-name")))
        call_count += 1
        if call_count <= 2:
            await asyncio.sleep(0.45)
        else:
            timeout_call_started.set()
            await block_timeout_call.wait()
        return _json(
            200,
            {"jsonrpc": "2.0", "id": frame["id"], "result": {"content": [{"type": "text", "text": "finished"}]}},
        )

    long_read_ref: AsyncHttpClient | None = None
    async with WireServer(request) as server:
        client = MCPStreamableHttpClient(
            f"{server.url}/rpc",
            mode="session",
            timeout_s=0.35,
            bearer_token="test-token-placeholder",
            enable_get_sse=False,
        )
        try:
            result = await client.get_task_result("task-long")
            assert result == {"content": [{"type": "text", "text": "finished"}]}
            assert seen_headers == [("tasks/result", "task-long")]
            long_read_ref = client._owned_long_read_client
            assert long_read_ref is not None
            assert long_read_ref is not client._owned_client
            assert not long_read_ref.closed

            longer_result = await client.get_task_result("task-long", timeout_s=2.0)
            assert longer_result == {"content": [{"type": "text", "text": "finished"}]}

            with pytest.raises(TimeoutError):
                await client.get_task_result("task-long", timeout_s=0.05)
            assert timeout_call_started.is_set()
        finally:
            block_timeout_call.set()
            await client.aclose()
        assert client._owned_long_read_client is None
        assert long_read_ref is not None
        assert long_read_ref.closed


@pytest.mark.parametrize(
    ("poll_fields", "expected_sleep"),
    [
        ({"pollInterval": 50}, 0.05),
        ({"pollIntervalMs": 120}, 0.12),
        ({"pollIntervalMs": 40, "pollInterval": 900}, 0.04),
        ({"pollInterval": 0}, 0.001),
        ({}, 0.25),
    ],
)
async def test_mcp_client_poll_task_honors_poll_interval_variants(
    monkeypatch: pytest.MonkeyPatch,
    poll_fields: dict[str, Any],
    expected_sleep: float,
) -> None:
    """poll_task reads pollIntervalMs and falls back to 2025-11-25 pollInterval on flat task payloads."""
    sleep_calls: list[float] = []
    polls = 0

    async def fake_sleep(delay: float) -> None:
        sleep_calls.append(delay)

    monkeypatch.setattr(asyncio, "sleep", fake_sleep)

    def request(req: WireRequest) -> WireResponse:
        nonlocal polls
        if req.method == "DELETE":
            return _json(204)
        frame = decode_json(req.body)
        if frame["method"] == "initialize":
            return _json(
                200,
                {"jsonrpc": "2.0", "id": frame["id"], "result": {"protocolVersion": "2025-11-25"}},
                {"Mcp-Session-Id": "sess-poll"},
            )
        if frame["method"] == "notifications/initialized":
            return _json(202)
        polls += 1
        if polls == 1:
            return _json(
                200,
                {
                    "jsonrpc": "2.0",
                    "id": frame["id"],
                    "result": {"taskId": "task-poll", "status": "working", **poll_fields},
                },
            )
        return _json(
            200,
            {
                "jsonrpc": "2.0",
                "id": frame["id"],
                "result": {
                    "taskId": "task-poll",
                    "status": "completed",
                    "ttl": None,
                    "statusMessage": "done",
                    "createdAt": "2026-12-22T00:00:00Z",
                    "lastUpdatedAt": "2026-12-22T00:00:01Z",
                },
            },
        )

    async with (
        WireServer(request) as server,
        MCPStreamableHttpClient(
            f"{server.url}/rpc",
            mode="session",
            bearer_token="test-token-placeholder",
            enable_get_sse=False,
        ) as client,
    ):
        final = await client.poll_task("task-poll")

    assert final["status"] == "completed"
    assert final["statusMessage"] == "done"
    assert sleep_calls == [expected_sleep]


@pytest.mark.parametrize("mode", ["session", "auto", "stateless"])
async def test_mcp_client_stateless_meta_hygiene_by_mode(mode: Any) -> None:
    """Stateless _meta keys are omitted on initialize and 2025-* sessions, and kept on 2026-07-28 requests."""
    frames: list[dict[str, Any]] = []
    stateless_keys = {
        VERSION,
        "io.modelcontextprotocol/clientInfo",
        CAPS,
    }

    def request(req: WireRequest) -> WireResponse:
        if req.method == "DELETE":
            return _json(204)
        frame = decode_json(req.body)
        frames.append(frame)
        method = frame["method"]
        if method == "server/discover":
            if mode == "auto":
                return _json(
                    400,
                    {
                        "jsonrpc": "2.0",
                        "id": frame["id"],
                        "error": {
                            "code": -32022,
                            "message": "Session required",
                            "data": {"supported": ["2025-11-25"]},
                        },
                    },
                )
            return _json(
                200,
                {
                    "jsonrpc": "2.0",
                    "id": frame["id"],
                    "result": {
                        "resultType": "complete",
                        "supportedVersions": ["2026-07-28"],
                        "capabilities": {},
                    },
                },
            )
        if method == "initialize":
            return _json(
                200,
                {"jsonrpc": "2.0", "id": frame["id"], "result": {"protocolVersion": "2025-11-25"}},
                {"Mcp-Session-Id": "sess-meta"},
            )
        if method == "notifications/initialized":
            return _json(202)
        return _json(200, {"jsonrpc": "2.0", "id": frame["id"], "result": {"content": []}})

    async with (
        WireServer(request) as server,
        MCPStreamableHttpClient(
            f"{server.url}/rpc",
            mode=mode,
            bearer_token="test-token-placeholder",
            enable_get_sse=False,
        ) as client,
    ):
        await client.call_tool("echo", {"x": 1})

    for frame in frames:
        meta = frame.get("params", {}).get("_meta", {})
        if frame["method"] in {"initialize", "notifications/initialized"} or (
            mode in {"session", "auto"} and frame["method"] == "tools/call"
        ):
            assert not (stateless_keys & set(meta))
        else:
            assert stateless_keys <= set(meta)
