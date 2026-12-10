"""Unit tests for the vtb ai mcp bridge CLI and MCP JSON-RPC observability extraction."""

import contextlib
import importlib
import io
import json
import sys
import threading
from collections.abc import AsyncIterator, Generator, Mapping, Sequence
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import ModuleType, SimpleNamespace
from typing import Any

import anyio
import anyio.to_thread
import pytest
from click.testing import CliRunner

from vertebra._vertebra import AsyncGcpIdTokenCache, GcpIdTokenSnapshot
from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.agent.core.schema import tool
from vertebra.agent.mcp.client import mcp_request_headers
from vertebra.agent.mcp.models import MCPConfig, ResourceEntry
from vertebra.agent.mcp.service import MCPCore
from vertebra.agent.mcp.skills import Skill, SkillCatalog
from vertebra.agent.mcp.stdio import run_stdio_server
from vertebra.agent.mcp.stdio_bridge import (
    BridgeResponse,
    BridgeTokenSource,
    BridgeTransport,
    OidcTokenSource,
    PooledBridgeTransport,
    StaticTokenSource,
    _run_bridge_async,
    run_stdio_http_bridge,
)
from vertebra.agent.plugin import AgentPlugin, AgentPluginConfig
from vertebra.agent.services import AgentServices
from vertebra.cli import cli
from vertebra.cli.ai import ai, mcp
from vertebra.framework._app import Vertebra
from vertebra.utils.http_client import AsyncHttpClient
from vertebra.utils.serializers import decode_json, encode_json_bytes


def test_extract_mcp_headers_from_jsonrpc() -> None:
    """Verify JSON-RPC 2.0 method and params.name are extracted into Mcp-Method and Mcp-Name."""
    line = '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"list_clusters"}}'
    headers = mcp_request_headers(line.encode("utf-8"))
    assert headers["Mcp-Method"] == "tools/call"
    assert headers["Mcp-Name"] == "list_clusters"
    assert headers["MCP-Protocol-Version"] == "2026-07-28"


def test_run_mcp_stdio_bridge_forwards_stdin_to_transport() -> None:
    """Verify run_stdio_http_bridge reads JSON-RPC lines from stdin and writes responses to stdout."""
    stdin_buf = io.StringIO('{"jsonrpc":"2.0","id":42,"method":"prompts/get","params":{"name":"review"}}\n')
    stdout_buf = io.StringIO()
    captured_calls: list[tuple[str, dict[str, str], bytes]] = []

    def fake_transport(url: str, headers: dict[str, str], body: bytes) -> bytes:
        captured_calls.append((url, headers, body))
        return b'{"jsonrpc":"2.0","id":42,"result":{"messages":[]}}'

    exit_code = run_stdio_http_bridge(
        url="https://agent.example.com/mcp",
        bearer_token="secret-token",
        stdin=stdin_buf,
        stdout=stdout_buf,
        transport=fake_transport,
    )
    assert exit_code == 0
    assert len(captured_calls) == 1
    called_url, called_headers, _called_body = captured_calls[0]
    assert called_url == "https://agent.example.com/mcp"
    assert called_headers["Authorization"] == "Bearer secret-token"
    assert called_headers["Mcp-Method"] == "prompts/get"
    assert called_headers["Mcp-Name"] == "review"
    assert stdout_buf.getvalue().strip() == '{"jsonrpc":"2.0","id":42,"result":{"messages":[]}}'


def test_vtb_ai_bridge_cli_command(monkeypatch: Any) -> None:
    """Verify vtb ai bridge CLI parses URL and --token and invokes the stdio bridge."""
    invoked: dict[str, Any] = {}

    def fake_bridge(
        *,
        url: str,
        bearer_token: str | None,
        audience: str | None = None,
        timeout_s: float = 30.0,
    ) -> int:
        invoked["url"] = url
        invoked["bearer_token"] = bearer_token
        invoked["audience"] = audience
        invoked["timeout_s"] = timeout_s
        return 0

    monkeypatch.setattr(importlib.import_module("vertebra.cli.ai.bridge"), "run_stdio_bridge", fake_bridge)
    runner = CliRunner()
    result = runner.invoke(
        ai,
        [
            "bridge",
            "https://agent.example.com/mcp",
            "--token",
            "my-jwt",
            "--timeout",
            "15",
        ],
    )
    assert result.exit_code == 0, result.output
    assert invoked == {
        "url": "https://agent.example.com/mcp",
        "bearer_token": "my-jwt",
        "audience": None,
        "timeout_s": 15.0,
    }


def test_extract_mcp_headers_resources_and_tasks() -> None:
    """Verify resources/read extracts uri and tasks/get extracts taskId into Mcp-Name."""
    res_line = b'{"jsonrpc":"2.0","id":2,"method":"resources/read","params":{"uri":"file:///data.txt"}}'
    res_headers = mcp_request_headers(res_line)
    assert res_headers["Mcp-Method"] == "resources/read"
    assert res_headers["Mcp-Name"] == "file:///data.txt"

    task_line = b'{"jsonrpc":"2.0","id":3,"method":"tasks/get","params":{"taskId":"task_12345"}}'
    task_headers = mcp_request_headers(task_line)
    assert task_headers["Mcp-Method"] == "tasks/get"
    assert task_headers["Mcp-Name"] == "task_12345"


def test_extract_mcp_headers_base64_non_ascii() -> None:
    """Verify non-ASCII parameter names use the MCP UTF-8 Base64 sentinel."""
    line = '{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"тест_инструмент"}}'.encode()
    headers = mcp_request_headers(line)
    assert headers["Mcp-Method"] == "tools/call"
    assert headers["Mcp-Name"].startswith("=?base64?")
    assert headers["Mcp-Name"].endswith("?=")


def test_run_mcp_stdio_bridge_sse_unwrapping() -> None:
    """Verify SSE text/event-stream payloads are unpacked and written line-by-line to stdout."""
    stdin_buf = io.StringIO('{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"echo"}}\n')
    stdout_buf = io.StringIO()

    def fake_transport(url: str, headers: dict[str, str], body: bytes) -> tuple[int, dict[str, str], bytes]:
        sse_payload = b'event: message\ndata: {"jsonrpc":"2.0","id":1,"result":"hello"}\n\n'
        return 200, {"Content-Type": "text/event-stream"}, sse_payload

    exit_code = run_stdio_http_bridge(
        url="https://agent.example.com/mcp",
        stdin=stdin_buf,
        stdout=stdout_buf,
        transport=fake_transport,
    )
    assert exit_code == 0
    assert stdout_buf.getvalue().strip() == '{"jsonrpc":"2.0","id":1,"result":"hello"}'


def test_run_mcp_stdio_bridge_ignores_unsolicited_stateless_session_id() -> None:
    """A stateless response cannot convert the proxy into a stateful connection."""
    stdin_buf = io.StringIO(
        '{"jsonrpc":"2.0","id":1,"method":"tools/list"}\n{"jsonrpc":"2.0","id":2,"method":"prompts/list"}\n'
    )
    stdout_buf = io.StringIO()
    received_headers: list[dict[str, str]] = []

    def fake_transport(url: str, headers: dict[str, str], body: bytes) -> tuple[int, dict[str, str], bytes]:
        received_headers.append(dict(headers))
        return 200, {"Mcp-Session-Id": "sess-xyz-987"}, b'{"jsonrpc":"2.0","id":1,"result":{}}'

    exit_code = run_stdio_http_bridge(
        url="https://agent.example.com/mcp",
        stdin=stdin_buf,
        stdout=stdout_buf,
        transport=fake_transport,
    )
    assert exit_code == 0
    assert len(received_headers) == 2
    assert "Mcp-Session-Id" not in received_headers[0]
    assert "Mcp-Session-Id" not in received_headers[1]


def test_mcp_stdio_bridge_multiplexes_stateless_post_streams() -> None:
    """SSE notifications cross stdin before the outstanding POST finishes."""
    progress = anyio.Event()
    second_call = anyio.Event()
    first_done = anyio.Event()
    frames: list[dict[str, Any]] = []

    async def stdin() -> AsyncIterator[bytes]:
        yield b'{"jsonrpc":"2.0","id":1,"method":"tools/list"}'
        with anyio.fail_after(2):
            await progress.wait()
        yield b'{"jsonrpc":"2.0","id":2,"method":"prompts/list"}'
        with anyio.fail_after(2):
            await first_done.wait()

    async def output(payload: bytes) -> None:
        frame = decode_json(payload)
        frames.append(frame)
        if frame.get("method") == "notifications/progress":
            progress.set()
        if frame.get("id") == 1:
            first_done.set()

    async def stream() -> AsyncIterator[bytes]:
        yield b'data: {"jsonrpc":"2.0","method":"notifications/progress","params":{}}\r'
        yield b"\n\r\n"
        await second_call.wait()
        yield b'data: {"jsonrpc":"2.0","id":1,\r\ndata: "result":{"tools":[]}}\r\n\r\n'

    class Peer:
        async def request(
            self, method: str, url: str, headers: Mapping[str, str], body: bytes, timeout_s: float
        ) -> BridgeResponse:
            assert method == "POST"
            request = decode_json(body)
            meta = request["params"]["_meta"]
            assert meta["io.modelcontextprotocol/protocolVersion"] == headers["MCP-Protocol-Version"]
            assert meta["io.modelcontextprotocol/clientCapabilities"] == {}
            if request["id"] == 1:
                return BridgeResponse(
                    status=200, headers={"Content-Type": "text/event-stream"}, body=b"", stream=stream()
                )
            second_call.set()
            return BridgeResponse(status=200, headers={}, body=b'{"jsonrpc":"2.0","id":2,"result":{"prompts":[]}}')

    assert run_stdio_http_bridge(url="https://mcp.example", stdin=stdin(), stdout=output, transport=Peer()) == 0
    assert [item.get("id") for item in frames] == [None, 2, 1]


def test_run_mcp_stdio_bridge_max_message_bytes_enforcement() -> None:
    """Verify messages exceeding max_message_bytes trigger a -32600 error response without transport call."""
    large_arg = "x" * 2000
    stdin_buf = io.StringIO(f'{{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{{"data":"{large_arg}"}}}}\n')
    stdout_buf = io.StringIO()
    transport_called = False

    def fake_transport(url: str, headers: dict[str, str], body: bytes) -> bytes:
        nonlocal transport_called
        transport_called = True
        return b"{}"

    exit_code = run_stdio_http_bridge(
        url="https://agent.example.com/mcp",
        max_message_bytes=500,
        stdin=stdin_buf,
        stdout=stdout_buf,
        transport=fake_transport,
    )
    assert exit_code == 0
    assert not transport_called
    output = stdout_buf.getvalue()
    assert "-32600" in output


@pytest.mark.anyio
@pytest.mark.parametrize("explicit", [False, True])
async def test_mcp_stdio_context_session(explicit: bool) -> None:
    """A stdio session reuses one caller context for every dispatched frame."""
    service = MCPCore()
    seen: list[AgentContext] = []

    @tool(name="whoami")
    def whoami() -> str:
        context = AgentContext.current()
        assert context is not None
        seen.append(context)
        return str(context.identity.user_id) if explicit else str(context.session_id)

    service.registry.register_tool(whoami)
    context = AgentContext(identity=CallerIdentity(user_id="cli"))

    async def stdin() -> AsyncIterator[bytes]:
        for request_id in (1, 2):
            yield encode_json_bytes(
                {"jsonrpc": "2.0", "id": request_id, "method": "tools/call", "params": {"name": "whoami"}}
            )

    output: list[bytes] = []

    async def stdout(raw: bytes) -> None:
        output.append(raw)

    if explicit:
        result = await run_stdio_server(service, stdin=stdin(), stdout=stdout, context=context)
    else:
        result = await run_stdio_server(service, stdin=stdin(), stdout=stdout)
    assert result == 0
    assert len(seen) == 2
    assert seen[0] is seen[1]
    if explicit:
        assert seen[0] is context
    values = [decode_json(raw)["result"]["content"][0]["text"] for raw in output]
    assert values[0] == values[1]
    assert values[0] == "cli" if explicit else values[0].startswith("stdio-")


def test_vtb_run_stdio_discovers_app_and_fails_loud_when_absent(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify vtb run --stdio discovers app MCPCore via AgentServices and fails loud when absent."""
    captured: dict[str, Any] = {}
    app_core = MCPCore(config=MCPConfig(server_name="discovered-app-mcp"))
    plugin = AgentPlugin(AgentPluginConfig(mcp=MCPConfig(server_name="discovered-app-mcp")))
    plugin.mcp_service = app_core
    app = Vertebra(plugins=[plugin])

    async def fake_stdio_runner(service: MCPCore, **_kwargs: Any) -> int:
        captured["service"] = service
        return 0

    mod_name = "vertebra_test_serve_mod"
    fake_mod = ModuleType(mod_name)
    fake_mod.__dict__["app"] = app
    fake_mod.__dict__["plain_app"] = Vertebra()
    monkeypatch.setitem(sys.modules, mod_name, fake_mod)
    monkeypatch.setattr("vertebra.agent.stdio.run_stdio_server", fake_stdio_runner)

    runner = CliRunner()
    res_ok = runner.invoke(
        cli,
        ["run", f"{mod_name}:app", "--stdio"],
        input='{"jsonrpc":"2.0","id":1,"method":"tools/list"}\n',
    )
    assert res_ok.exit_code == 0, res_ok.output
    assert captured["service"] is app_core

    res_missing = runner.invoke(
        cli,
        ["run", f"{mod_name}:plain_app", "--stdio"],
        input='{"jsonrpc":"2.0","id":1,"method":"tools/list"}\n',
    )
    assert res_missing.exit_code == 2
    assert "AgentPluginConfig" in res_missing.output


def test_agent_services_from_app_variants() -> None:
    """Verify AgentServices.register and from_app resolve MCPCore across state and Flask extensions."""
    core = MCPCore(config=MCPConfig(server_name="carrier-mcp"))
    starlette_like = SimpleNamespace(state=SimpleNamespace())
    AgentServices.register(starlette_like, mcp=core)
    flask_like = SimpleNamespace(extensions={})
    AgentServices.register(flask_like, mcp=core)

    starlette_services = AgentServices.from_app(starlette_like)
    flask_services = AgentServices.from_app(flask_like)
    assert starlette_services is not None and starlette_services.mcp is core
    assert flask_services is not None and flask_services.mcp is core
    assert AgentServices.from_app(Vertebra()) is None


def test_vtb_run_stdio_litestar_delegation(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify vtb run --stdio delegates Litestar apps with LitestarMCP plugin to litestar_mcp stdio."""
    called: list[Any] = []
    litestar_plugin = type("LitestarMCP", (), {})()
    type(litestar_plugin).__module__ = "litestar_mcp.plugin"
    fake_litestar_app = SimpleNamespace(state={"litestar_mcp_plugin": litestar_plugin}, plugins=(litestar_plugin,))

    async def fake_litestar_run_stdio(target_app: Any) -> int:
        called.append(target_app)
        return 0

    mod_name = "vertebra_test_litestar_serve_mod"
    fake_mod = ModuleType(mod_name)
    fake_mod.__dict__["app"] = fake_litestar_app
    fake_lmcp_stdio = ModuleType("litestar_mcp.mcp.stdio")
    fake_lmcp_stdio.__dict__["run_stdio"] = fake_litestar_run_stdio
    monkeypatch.setitem(sys.modules, mod_name, fake_mod)
    monkeypatch.setattr(
        "vertebra.agent.stdio.ensure_module",
        lambda name, **_kw: fake_lmcp_stdio if name == "litestar_mcp.mcp.stdio" else None,
    )

    runner = CliRunner()
    result = runner.invoke(
        cli,
        ["run", f"{mod_name}:app", "--stdio"],
        input='{"jsonrpc":"2.0","id":1,"method":"tools/list"}\n',
    )
    assert result.exit_code == 0, result.output
    assert called == [fake_litestar_app]


@pytest.mark.anyio
async def test_run_stdio_server_incremental_pre_eof_and_cancellation() -> None:
    """Verify stdio streams replies before stdin EOF and cancels in-flight requests via notifications/cancelled."""
    service = MCPCore()
    slow_started = anyio.Event()
    release_stdin = anyio.Event()
    first_replied = anyio.Event()
    slow_finished = False

    @tool(name="fast_ping")
    def fast_ping() -> str:
        return "pong"

    @tool(name="slow_task")
    async def slow_task() -> str:
        nonlocal slow_finished
        slow_started.set()
        await anyio.sleep(5)
        slow_finished = True
        return "completed"

    service.registry.register_tool(fast_ping)
    service.registry.register_tool(slow_task)
    output: list[bytes] = []

    async def stdin_gen() -> AsyncIterator[bytes]:
        yield encode_json_bytes({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "fast_ping"}})
        await first_replied.wait()
        yield encode_json_bytes({"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "slow_task"}})
        await slow_started.wait()
        yield encode_json_bytes({"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": 2}})
        yield (
            b'{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"fast_ping","pad":"'
            + b"x" * 200
            + b'"}}\n'
        )
        await release_stdin.wait()

    async def stdout_sink(raw: bytes) -> None:
        output.append(raw)
        parsed = decode_json(raw)
        if parsed.get("id") == 1:
            first_replied.set()
        if parsed.get("error", {}).get("code") == -32600:
            release_stdin.set()

    rc = await run_stdio_server(service, stdin=stdin_gen(), stdout=stdout_sink, max_message_bytes=160)
    assert rc == 0
    assert slow_finished is False
    decoded_out = [decode_json(item) for item in output]
    assert decoded_out[0]["id"] == 1
    assert all(entry.get("id") != 2 for entry in decoded_out)
    assert decoded_out[1]["error"]["code"] == -32600


@pytest.mark.anyio
async def test_run_stdio_server_session_notification_relay_and_eof_cleanup() -> None:
    """Verify stdio initialize relays session progress notifications to stdout and deletes session at EOF."""
    service = MCPCore()
    init_done = anyio.Event()
    notification_seen = anyio.Event()
    output: list[bytes] = []

    @tool(name="progress_job")
    async def progress_job() -> str:
        ctx = AgentContext.current()
        assert ctx is not None
        await ctx.progress_reporter.report(1, 2, "halfway")
        await notification_seen.wait()
        return "done"

    service.registry.register_tool(progress_job)

    async def stdin_gen() -> AsyncIterator[bytes]:
        yield encode_json_bytes(
            {"jsonrpc": "2.0", "id": 10, "method": "initialize", "params": {"protocolVersion": "2025-11-25"}}
        )
        await init_done.wait()
        yield encode_json_bytes(
            {
                "jsonrpc": "2.0",
                "id": 11,
                "method": "tools/call",
                "params": {"name": "progress_job", "_meta": {"progressToken": "tok-1"}},
            }
        )

    async def stdout_sink(raw: bytes) -> None:
        output.append(raw)
        parsed = decode_json(raw)
        if parsed.get("id") == 10:
            init_done.set()
        if parsed.get("method") == "notifications/progress":
            notification_seen.set()

    ctx = AgentContext(identity=CallerIdentity(user_id="stdio-user"))
    rc = await run_stdio_server(service, stdin=stdin_gen(), stdout=stdout_sink, context=ctx)
    assert rc == 0
    methods = [decode_json(item).get("method") for item in output]
    assert "notifications/progress" in methods
    created_sid = ctx.metadata["mcp_created_session_id"]
    assert await service.session_store.get(created_sid, "default:stdio-user") is None


def test_mcp_request_headers_omits_protocol_version_when_none() -> None:
    """Verify mcp_request_headers omits MCP-Protocol-Version when protocol_version is None."""
    headers = mcp_request_headers(
        b'{"jsonrpc":"2.0","id":1,"method":"initialize"}',
        protocol_version=None,
    )
    assert "MCP-Protocol-Version" not in headers
    assert headers["Mcp-Method"] == "initialize"


@pytest.mark.parametrize("stop_status", [405, 404])
def test_bridge_dual_mode_session_sse_reconnect_and_eof_delete(stop_status: int) -> None:
    """Verify bridge omits MCP-Protocol-Version on initialize, relays GET SSE with Last-Event-ID, stops on 404/405, and DELETEs at EOF."""
    calls: list[tuple[str, dict[str, str], bytes]] = []
    get_count = 0
    sse_relayed = anyio.Event()
    stop_seen = anyio.Event()

    class _FakeDualModeTransport:
        def request(
            self,
            method: str,
            url: str,
            headers: Mapping[str, str],
            body: bytes,
            timeout_s: float,
        ) -> BridgeResponse:
            nonlocal get_count
            calls.append((method, dict(headers), body))
            if method == "POST":
                decoded = decode_json(body)
                if decoded["method"] == "initialize":
                    return BridgeResponse(
                        status=200,
                        headers={"Mcp-Session-Id": "sess-1", "MCP-Protocol-Version": "2025-11-25"},
                        body=encode_json_bytes(
                            {"jsonrpc": "2.0", "id": decoded["id"], "result": {"protocolVersion": "2025-11-25"}}
                        ),
                    )
                if decoded["method"] == "tools/list":
                    return BridgeResponse(
                        status=200,
                        headers={"MCP-Protocol-Version": "2025-11-25"},
                        body=encode_json_bytes({"jsonrpc": "2.0", "id": decoded["id"], "result": {"tools": []}}),
                    )
                return BridgeResponse(status=202, headers={}, body=b"")
            if method == "GET":
                get_count += 1
                if get_count == 1:
                    return BridgeResponse(
                        status=200,
                        headers={"Content-Type": "text/event-stream"},
                        body=b'id: ev-1\ndata: {"jsonrpc":"2.0","method":"notifications/tools/list_changed"}\n\n',
                    )
                stop_seen.set()
                return BridgeResponse(status=stop_status, headers={}, body=b"")
            return BridgeResponse(status=204, headers={}, body=b"")

    out_frames: list[bytes] = []

    async def stdin_gen() -> AsyncIterator[bytes]:
        yield encode_json_bytes(
            {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-11-25"}}
        )
        yield b'{"jsonrpc":"2.0","method":"notifications/initialized"}\n'
        await sse_relayed.wait()
        await stop_seen.wait()
        yield b'{"jsonrpc":"2.0","id":2,"method":"tools/list"}\n'

    async def stdout_sink(raw: bytes) -> None:
        out_frames.append(raw)
        if decode_json(raw).get("method") == "notifications/tools/list_changed":
            sse_relayed.set()

    rc = run_stdio_http_bridge(
        url="https://agent.example.com/mcp",
        stdin=stdin_gen(),
        stdout=stdout_sink,
        transport=_FakeDualModeTransport(),
        reconnect_base_delay_s=0.001,
    )
    assert rc == 0
    post_calls = [c for c in calls if c[0] == "POST"]
    get_calls = [c for c in calls if c[0] == "GET"]
    del_calls = [c for c in calls if c[0] == "DELETE"]
    assert "MCP-Protocol-Version" not in post_calls[0][1]
    assert post_calls[1][1]["MCP-Protocol-Version"] == "2025-11-25"
    assert len(get_calls) == 2
    assert get_calls[1][1]["Last-Event-ID"] == "ev-1"
    assert len(del_calls) == 1
    assert del_calls[0][1]["Mcp-Session-Id"] == "sess-1"
    assert any(decode_json(item).get("method") == "notifications/tools/list_changed" for item in out_frames)


@pytest.mark.parametrize("double_401", [False, True])
def test_bridge_oidc_token_source_401_retry_and_exhaustion(double_401: bool) -> None:
    """Verify OidcTokenSource mints tokens via AsyncGcpIdTokenCache, retries once on 401, and emits -32001 on second 401."""
    invalidations: list[tuple[str, int]] = []
    seen_tokens: list[str] = []

    class _FakeIdCache:
        def __init__(self) -> None:
            self._gen = 0

        def needs_refresh(self, _aud: str) -> bool:
            return False

        def invalidate(self, audience: str, failed_generation: int) -> None:
            invalidations.append((audience, failed_generation))

        async def get_token(self, audience: str) -> GcpIdTokenSnapshot:
            self._gen += 1
            return GcpIdTokenSnapshot(
                id_token=f"oidc-tok-gen-{self._gen}",
                audience=audience,
                expires_at_unix_ms=1_900_000_000_000,
                generation=self._gen,
            )

    class _AuthTransport:
        def request(
            self,
            method: str,
            url: str,
            headers: Mapping[str, str],
            body: bytes,
            timeout_s: float,
        ) -> BridgeResponse:
            _ = (method, url, body, timeout_s)
            seen_tokens.append(headers.get("Authorization", ""))
            if len(seen_tokens) == 1 or double_401:
                return BridgeResponse(status=401, headers={}, body=b"unauthorized")
            return BridgeResponse(
                status=200,
                headers={},
                body=b'{"jsonrpc":"2.0","id":9,"result":{"ok":true}}',
            )

    source = OidcTokenSource("https://service.run.app", cache=_FakeIdCache())
    stdin_buf = io.StringIO('{"jsonrpc":"2.0","id":9,"method":"tools/list"}\n')
    stdout_buf = io.StringIO()

    rc = run_stdio_http_bridge(
        url="https://service.run.app/mcp",
        token_source=source,
        stdin=stdin_buf,
        stdout=stdout_buf,
        transport=_AuthTransport(),
    )
    assert rc == 0
    assert seen_tokens == ["Bearer oidc-tok-gen-1", "Bearer oidc-tok-gen-2"]
    assert invalidations == [("https://service.run.app", 1)]
    out_obj = decode_json(stdout_buf.getvalue().strip().encode("utf-8"))
    if double_401:
        assert out_obj["id"] == 9
        assert out_obj["error"]["code"] == -32001
        assert out_obj["error"]["message"] == "Bridge authentication failed (HTTP 401)"
    else:
        assert out_obj["result"] == {"ok": True}


def test_vtb_ai_bridge_audience_and_mutual_exclusion(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify --audience forwards to bridge and rejects --token + --audience with exit code 2."""
    captured: dict[str, Any] = {}

    def fake_bridge(**kwargs: Any) -> int:
        captured.update(kwargs)
        return 0

    monkeypatch.setattr(importlib.import_module("vertebra.cli.ai.bridge"), "run_stdio_bridge", fake_bridge)
    runner = CliRunner()

    conflict_res = runner.invoke(
        ai,
        [
            "bridge",
            "https://agent.example.com/mcp",
            "--token",
            "t1",
            "--audience",
            "https://agent.example.com",
        ],
    )
    assert conflict_res.exit_code == 2
    assert "mutually exclusive" in conflict_res.output

    aud_res = runner.invoke(
        ai,
        ["bridge", "https://agent.example.com/mcp", "--audience", "https://agent.example.com"],
    )
    assert aud_res.exit_code == 0
    assert captured["audience"] == "https://agent.example.com"
    assert captured["bearer_token"] is None


def test_oidc_token_source_real_cache_audience_validation() -> None:
    """Verify OidcTokenSource rejects invalid empty/whitespace audiences using AsyncGcpIdTokenCache."""
    with pytest.raises(ValueError):
        OidcTokenSource("   ", cache=AsyncGcpIdTokenCache(allow_ambient_adc=False))


def _sse_events(request_id: int, count: int) -> bytes:
    """Encode ``count`` SSE events: progress notifications followed by the JSON-RPC result."""
    frames: list[dict[str, Any]] = [
        {"jsonrpc": "2.0", "method": "notifications/progress", "params": {"n": n}} for n in range(count - 1)
    ]
    frames.append({"jsonrpc": "2.0", "id": request_id, "result": {"tools": []}})
    return b"".join(b"data: " + encode_json_bytes(frame) + b"\n\n" for frame in frames)


@contextlib.contextmanager
def _bridge_peer(*, events: int = 5, unauthorized: int = 0) -> Generator[SimpleNamespace]:
    """Serve MCP over local HTTP/1.1, recording TCP connections and request bodies."""
    state = SimpleNamespace(connections=0, requests=[], url="")

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def setup(self) -> None:
            super().setup()
            state.connections += 1

        def log_message(self, format: str, *args: Any) -> None:
            return None

        def do_POST(self) -> None:
            body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
            state.requests.append((self.headers.get("Authorization"), body))
            if len(state.requests) <= unauthorized:
                self._send(401, "text/plain", b"unauthorized")
                return
            frame = decode_json(body)
            if frame["method"] == "tools/list":
                self._send(200, "text/event-stream", _sse_events(frame["id"], events))
                return
            result = {"jsonrpc": "2.0", "id": frame["id"], "result": {"method": frame["method"]}}
            self._send(200, "application/json", encode_json_bytes(result))

        def _send(self, status: int, content_type: str, payload: bytes) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    state.url = f"http://127.0.0.1:{server.server_address[1]}/mcp"
    try:
        yield state
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


async def _drive_bridge(
    lines: Sequence[bytes],
    *,
    url: str = "https://mcp.example/mcp",
    transport: BridgeTransport | None = None,
    token_source: BridgeTokenSource | None = None,
    expected: int | None = None,
) -> list[dict[str, Any]]:
    """Run the bridge over in-memory stdio and hold stdin open until ``expected`` frames arrive."""
    frames: list[dict[str, Any]] = []
    target = len(lines) if expected is None else expected
    done = anyio.Event()

    async def stdin() -> AsyncIterator[bytes]:
        for line in lines:
            yield line
        with anyio.fail_after(30):
            await done.wait()

    async def stdout(raw: bytes) -> None:
        frames.append(decode_json(raw))
        if len(frames) >= target:
            done.set()

    exit_code = await _run_bridge_async(
        url=url,
        token_source=token_source if token_source is not None else StaticTokenSource(None),
        timeout_s=30.0,
        max_message_bytes=4_194_304,
        stdin=stdin(),
        stdout=stdout,
        transport=transport,
        reconnect_base_delay_s=0.001,
    )
    assert exit_code == 0
    return frames


def _progress_order(frames: Sequence[Mapping[str, Any]]) -> list[int]:
    return [frame["params"]["n"] for frame in frames if frame.get("method") == "notifications/progress"]


@pytest.mark.anyio
@pytest.mark.parametrize(
    "lines",
    [
        pytest.param(
            [
                b'{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"echo"}}',
                b'{"jsonrpc":"2.0","id":2,"method":"prompts/get","params":{"name":"review"}}',
                b'{"jsonrpc":"2.0","id":3,"method":"ping"}',
            ],
            id="requests",
        ),
        pytest.param(
            [b'{"jsonrpc":"2.0","id":1,"method":"ping"}', b"not-json", b'[{"jsonrpc":"2.0","id":3,"method":"ping"}]'],
            id="invalid-and-batch",
        ),
    ],
)
async def test_bridge_decodes_each_input_line_once(monkeypatch: pytest.MonkeyPatch, lines: list[bytes]) -> None:
    """Each stdin line is decoded once by the bridge and never again for header derivation."""
    bridge_decodes: list[bytes] = []
    header_decodes: list[Any] = []
    sent: list[tuple[dict[str, str], bytes]] = []

    def bridge_decode(data: Any, **kwargs: Any) -> Any:
        bridge_decodes.append(bytes(data))
        return decode_json(data, **kwargs)

    def header_decode(data: Any, **kwargs: Any) -> Any:
        header_decodes.append(data)
        return decode_json(data, **kwargs)

    class Recorder:
        def request(
            self, method: str, url: str, headers: Mapping[str, str], body: bytes, timeout_s: float
        ) -> BridgeResponse:
            sent.append((dict(headers), body))
            return BridgeResponse(status=200, headers={}, body=b'{"jsonrpc":"2.0","id":0,"result":{}}')

    monkeypatch.setattr("vertebra.agent.mcp.stdio_bridge.decode_json", bridge_decode)
    monkeypatch.setattr("vertebra.agent.mcp.client.decode_json", header_decode)
    frames = await _drive_bridge(lines, transport=Recorder())

    assert len(frames) == len(lines)
    assert [bridge_decodes.count(line) for line in lines] == [1] * len(lines)
    assert header_decodes == []
    for line, (headers, body) in zip(lines, sent, strict=True):
        try:
            request = decode_json(line)
        except ValueError:
            request = None
        if isinstance(request, dict):
            assert headers["Mcp-Method"] == request["method"]
            assert decode_json(body)["id"] == request["id"]
        else:
            assert "Mcp-Method" not in headers
            assert body == line
    if lines[0].startswith(b'{"jsonrpc":"2.0","id":1,"method":"tools/call"'):
        assert sent[0][0]["Mcp-Name"] == "echo"
        assert sent[1][0]["Mcp-Name"] == "review"


@pytest.mark.anyio
@pytest.mark.parametrize("injected", [False, True])
async def test_pooled_bridge_transport_reuses_connections(injected: bool) -> None:
    """Sequential requests through PooledBridgeTransport reuse pooled connections; only an owned client is closed."""
    lines = [encode_json_bytes({"jsonrpc": "2.0", "id": n, "method": "ping"}) for n in range(1, 9)]
    client = AsyncHttpClient(trust_env=False) if injected else None
    transport = PooledBridgeTransport(client=client)
    with _bridge_peer() as peer:
        try:
            frames = await _drive_bridge(lines, url=peer.url, transport=transport)
            assert [frame["id"] for frame in frames] == list(range(1, 9))
            assert len(peer.requests) == 8
            assert 1 <= peer.connections < 8
            await transport.aclose()
            await transport.aclose()
            if client is not None:
                assert not client.closed
        finally:
            if client is not None:
                client.close()


@pytest.mark.anyio
@pytest.mark.parametrize("delivery", ["whole", "three-byte-chunks", "pooled"])
async def test_bridge_relays_sse_events_in_order(delivery: str) -> None:
    """Five SSE events reach stdout as five ordered lines however the transport chunks the bytes."""
    line = b'{"jsonrpc":"2.0","id":7,"method":"tools/list"}'

    class Chunked:
        def __init__(self, size: int | None) -> None:
            self.size = size

        async def request(
            self, method: str, url: str, headers: Mapping[str, str], body: bytes, timeout_s: float
        ) -> BridgeResponse:
            payload = _sse_events(7, 5)
            size = self.size or len(payload)

            async def stream() -> AsyncIterator[bytes]:
                for offset in range(0, len(payload), size):
                    yield payload[offset : offset + size]

            return BridgeResponse(status=200, headers={"Content-Type": "text/event-stream"}, body=b"", stream=stream())

    with _bridge_peer(events=5) as peer:
        transport: BridgeTransport
        if delivery == "pooled":
            transport = PooledBridgeTransport()
        else:
            transport = Chunked(3 if delivery == "three-byte-chunks" else None)
        try:
            frames = await _drive_bridge([line], url=peer.url, transport=transport, expected=5)
        finally:
            if isinstance(transport, PooledBridgeTransport):
                await transport.aclose()

    assert len(frames) == 5
    assert _progress_order(frames) == [0, 1, 2, 3]
    assert frames[-1] == {"jsonrpc": "2.0", "id": 7, "result": {"tools": []}}


@pytest.mark.anyio
async def test_pooled_bridge_transport_reads_sse_without_thread_hops(monkeypatch: pytest.MonkeyPatch) -> None:
    """A 200-event SSE response is relayed with no worker-thread hop per line."""
    hops = 0
    run_sync = anyio.to_thread.run_sync

    async def counting_run_sync(*args: Any, **kwargs: Any) -> Any:
        nonlocal hops
        hops += 1
        return await run_sync(*args, **kwargs)

    monkeypatch.setattr(anyio.to_thread, "run_sync", counting_run_sync)
    transport = PooledBridgeTransport()
    with _bridge_peer(events=200) as peer:
        try:
            frames = await _drive_bridge(
                [b'{"jsonrpc":"2.0","id":7,"method":"tools/list"}'],
                url=peer.url,
                transport=transport,
                expected=200,
            )
        finally:
            await transport.aclose()

    assert len(frames) == 200
    assert _progress_order(frames) == list(range(199))
    assert hops < 5


@pytest.mark.anyio
async def test_pooled_bridge_transport_retries_401_with_a_fresh_token() -> None:
    """A 401 invalidates the token and the single retry carries the next one."""
    issued: list[str] = []
    invalidated: list[str] = []

    class Rotating:
        def get_token(self) -> str:
            issued.append(f"token-{len(issued) + 1}")
            return issued[-1]

        def invalidate(self) -> None:
            invalidated.append(issued[-1])

    transport = PooledBridgeTransport()
    with _bridge_peer(unauthorized=1) as peer:
        try:
            frames = await _drive_bridge(
                [b'{"jsonrpc":"2.0","id":9,"method":"ping"}'],
                url=peer.url,
                transport=transport,
                token_source=Rotating(),
            )
        finally:
            await transport.aclose()
        assert [authorization for authorization, _ in peer.requests] == ["Bearer token-1", "Bearer token-2"]

    assert invalidated == ["token-1"]
    assert frames == [{"jsonrpc": "2.0", "id": 9, "result": {"method": "ping"}}]


@pytest.mark.anyio
async def test_bridge_selects_and_closes_the_pooled_transport() -> None:
    """Without a transport the bridge owns one native client and closes it on exit."""
    lines = [encode_json_bytes({"jsonrpc": "2.0", "id": n, "method": "ping"}) for n in range(1, 9)]
    with _bridge_peer() as peer:
        frames = await _drive_bridge(lines, url=peer.url)
        assert 1 <= peer.connections < 8

    assert [frame["id"] for frame in frames] == list(range(1, 9))


@pytest.mark.anyio
async def test_bridge_cancelled_notification_closes_the_active_post_stream() -> None:
    """notifications/cancelled cancels the matching POST relay and closes its response stream."""
    progress = anyio.Event()
    closed = anyio.Event()
    frames: list[dict[str, Any]] = []
    sent: list[bytes] = []

    class Stalled:
        def __init__(self) -> None:
            self.started = False

        def __aiter__(self) -> "Stalled":
            return self

        async def __anext__(self) -> bytes:
            if self.started:
                await anyio.sleep_forever()
            self.started = True
            return b'data: {"jsonrpc":"2.0","method":"notifications/progress","params":{"n":0}}\n\n'

        async def aclose(self) -> None:
            closed.set()

    class Peer:
        async def request(
            self, method: str, url: str, headers: Mapping[str, str], body: bytes, timeout_s: float
        ) -> BridgeResponse:
            sent.append(body)
            return BridgeResponse(status=200, headers={"Content-Type": "text/event-stream"}, body=b"", stream=Stalled())

    async def stdin() -> AsyncIterator[bytes]:
        yield b'{"jsonrpc":"2.0","id":1,"method":"tools/list"}'
        with anyio.fail_after(30):
            await progress.wait()
        yield b'{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":1}}'
        with anyio.fail_after(30):
            await closed.wait()

    async def stdout(raw: bytes) -> None:
        frames.append(decode_json(raw))
        progress.set()

    exit_code = await _run_bridge_async(
        url="https://mcp.example/mcp",
        token_source=StaticTokenSource(None),
        timeout_s=30.0,
        max_message_bytes=4_194_304,
        stdin=stdin(),
        stdout=stdout,
        transport=Peer(),
        reconnect_base_delay_s=0.001,
    )

    assert exit_code == 0
    assert closed.is_set()
    assert len(sent) == 1
    assert _progress_order(frames) == [0]


@pytest.mark.parametrize(
    "failure", [TimeoutError("read timed out"), OSError("connection reset")], ids=["timeout", "os"]
)
def test_bridge_reports_a_post_stream_transport_failure_and_keeps_running(failure: Exception) -> None:
    """A read failure inside a POST SSE relay answers that request with an error and the bridge continues."""
    frames: list[dict[str, Any]] = []
    failed = anyio.Event()

    async def stdin() -> AsyncIterator[bytes]:
        yield b'{"jsonrpc":"2.0","id":1,"method":"tools/list"}'
        with anyio.fail_after(2):
            await failed.wait()
        yield b'{"jsonrpc":"2.0","id":2,"method":"prompts/list"}'

    async def output(payload: bytes) -> None:
        frame = decode_json(payload)
        frames.append(frame)
        if frame.get("id") == 1:
            failed.set()

    async def broken_stream() -> AsyncIterator[bytes]:
        yield b": open\n\n"
        raise failure

    class Peer:
        async def request(
            self, method: str, url: str, headers: Mapping[str, str], body: bytes, timeout_s: float
        ) -> BridgeResponse:
            if decode_json(body)["id"] == 1:
                return BridgeResponse(
                    status=200, headers={"Content-Type": "text/event-stream"}, body=b"", stream=broken_stream()
                )
            return BridgeResponse(status=200, headers={}, body=b'{"jsonrpc":"2.0","id":2,"result":{"prompts":[]}}')

    assert run_stdio_http_bridge(url="https://mcp.example", stdin=stdin(), stdout=output, transport=Peer()) == 0
    assert frames[0]["id"] == 1
    assert frames[0]["error"]["code"] == -32603
    assert frames[1] == {"jsonrpc": "2.0", "id": 2, "result": {"prompts": []}}


def test_vtb_mcp_list_and_export_commands_for_native_app(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    """vtb ai mcp list-tools/list-resources/list-skills/export-tool-spec inspect native MCPCore apps."""
    skill = Skill.build("ops", "Ops guide", body="# Ops", files={"SKILL.md": "# Ops"})
    plugin = AgentPlugin(AgentPluginConfig(mcp=MCPConfig(skills_enabled=True)))
    assert plugin.mcp_service is not None
    plugin.mcp_service.skill_catalog = SkillCatalog([skill])

    @tool(name="ping_tool", description="Short description")
    def ping_tool(target: str) -> str:
        return target

    plugin.mcp_registry.register_tool(ping_tool)
    plugin.mcp_registry.register_resource(
        ResourceEntry(
            uri="app://status",
            name="status",
            description="App status",
            mimeType="application/json",
            reader=lambda: "{}",
        )
    )
    app = Vertebra(plugins=[plugin])
    mod_name = "vertebra_test_mcp_cli_inspect_mod"
    fake_mod = ModuleType(mod_name)
    fake_mod.__dict__["app"] = app
    monkeypatch.setitem(sys.modules, mod_name, fake_mod)

    runner = CliRunner()
    tools_res = runner.invoke(mcp, ["list-tools", "--app", f"{mod_name}:app", "--json"])
    assert tools_res.exit_code == 0, tools_res.output
    assert [item["name"] for item in json.loads(tools_res.output)] == ["ping_tool"]

    res_out = runner.invoke(mcp, ["list-resources", "--app", f"{mod_name}:app", "--json"])
    assert res_out.exit_code == 0, res_out.output
    uris = [item["uri"] for item in json.loads(res_out.output)]
    assert "app://status" in uris
    assert "skill://ops/SKILL.md" in uris

    skills_out = runner.invoke(mcp, ["list-skills", "--app", f"{mod_name}:app", "--json"])
    assert skills_out.exit_code == 0, skills_out.output
    assert [item["name"] for item in json.loads(skills_out.output)] == ["ops"]

    compact_out = runner.invoke(mcp, ["export-tool-spec", "--app", f"{mod_name}:app", "--compact", "--strict-bounds"])
    assert compact_out.exit_code == 0, compact_out.output
    assert len(compact_out.output.strip().splitlines()) == 1
    assert json.loads(compact_out.output)["tools"][0]["name"] == "ping_tool"

    out_file = tmp_path / "tools.json"
    file_res = runner.invoke(mcp, ["export-tool-spec", "--app", f"{mod_name}:app", "--output", str(out_file)])
    assert file_res.exit_code == 0, file_res.output
    assert json.loads(out_file.read_text(encoding="utf-8"))["tools"][0]["name"] == "ping_tool"

    @tool(name="verbose_tool", description="x" * 1005)
    def verbose_tool() -> str:
        return "ok"

    plugin.mcp_registry.register_tool(verbose_tool)
    strict_fail = runner.invoke(mcp, ["export-tool-spec", "--app", f"{mod_name}:app", "--strict-bounds"])
    assert strict_fail.exit_code != 0
    assert "verbose_tool" in strict_fail.output


def test_vtb_mcp_serve_litestar_install_hint_version(monkeypatch: pytest.MonkeyPatch) -> None:
    """vtb ai mcp serve requests litestar-mcp>=0.22.0 when delegating to LitestarMCP."""
    captured_kwargs: dict[str, Any] = {}
    litestar_plugin = type("LitestarMCP", (), {})()
    type(litestar_plugin).__module__ = "litestar_mcp.plugin"
    fake_app = SimpleNamespace(state={"litestar_mcp_plugin": litestar_plugin}, plugins=(litestar_plugin,))
    mod_name = "vertebra_test_litestar_hint_mod"
    fake_mod = ModuleType(mod_name)
    fake_mod.__dict__["app"] = fake_app
    monkeypatch.setitem(sys.modules, mod_name, fake_mod)

    fake_stdio = ModuleType("litestar_mcp.mcp.stdio")

    async def fake_run(_target: Any) -> int:
        return 0

    fake_stdio.__dict__["run_stdio"] = fake_run

    def fake_ensure(name: str, **kwargs: Any) -> Any:
        captured_kwargs["name"] = name
        captured_kwargs.update(kwargs)
        return fake_stdio

    monkeypatch.setattr("vertebra.agent.stdio.ensure_module", fake_ensure)
    result = CliRunner().invoke(
        cli,
        ["run", f"{mod_name}:app", "--stdio"],
        input='{"jsonrpc":"2.0","id":1,"method":"tools/list"}\n',
    )
    assert result.exit_code == 0, result.output
    assert captured_kwargs["install_package"] == "litestar-mcp>=0.22.0"
