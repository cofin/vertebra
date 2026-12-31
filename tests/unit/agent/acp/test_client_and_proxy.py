"""Unit tests for ACPClient, WorkspaceFilesystemHandler, ACPProxyMount, bridges, and lazy exports."""

import asyncio
import datetime
import enum
import os
import subprocess
import sys
import uuid
from collections.abc import AsyncIterator, Mapping, Sequence
from pathlib import Path
from typing import Any

import msgspec
import pytest

import vertebra.agent as agent_pkg
import vertebra.agent.acp as acp_pkg
import vertebra.agent.acp.client as acp_client_mod
import vertebra.agent.acp.proxy as acp_proxy_mod
import vertebra.agent.bridges as bridges_pkg
import vertebra.utils.serializers as serializers_mod
from vertebra import Vertebra
from vertebra.agent.a2a.models import Message, TextPart
from vertebra.agent.acp.client import (
    ACPClient,
    ACPTransportClosedError,
    SubprocessACPTransport,
    WebSocketACPTransport,
    WorkspaceFilesystemHandler,
)
from vertebra.agent.acp.connection import ACPProtocolError, create_memory_acp_pair
from vertebra.agent.acp.models import (
    ACPClientCapabilities,
    ACPConfig,
    ACPContentBlock,
    ACPFilesystemCapabilities,
    ACPMCPServerConfig,
    ACPPermissionOutcome,
)
from vertebra.agent.acp.proxy import ACPProxyConfig, ACPProxyMount
from vertebra.agent.agents import Agent, AgentMessage
from vertebra.agent.bridges.acp import acp_to_a2a, acp_to_tools, agent_to_acp
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.schema import Tool
from vertebra.agent.mcp.models import MCPConfig
from vertebra.agent.plugin import AgentPlugin, AgentPluginConfig
from vertebra.agent.runtime import ModelDelta
from vertebra.agent.services import AgentServices
from vertebra.framework.exceptions import WebSocketDisconnect
from vertebra.framework.security.websocket import (
    MemoryWebSocketConnectTokenStore,
    WebSocketSecurityConfig,
)
from vertebra.testing import AsyncTestClient
from vertebra.utils.concurrency import TaskGroup
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import decode_json, encode_json, encode_json_bytes


class _StaticProvider:
    """Model provider returning a fixed response prefixed with the user prompt."""

    async def stream_chat(
        self,
        messages: Sequence[AgentMessage],
        tools: Sequence[Tool],
        system_instruction: str,
        *,
        context: Any = None,
    ) -> AsyncIterator[ModelDelta]:
        _ = (tools, system_instruction, context)
        last_user = next((m.content for m in reversed(messages) if m.role == "user"), "")
        yield ModelDelta(event_type="delta", text=f"handled:{last_user}")


async def test_workspace_filesystem_handler_jails_traversal_and_symlinks(tmp_path: Path) -> None:
    """WorkspaceFilesystemHandler permits files inside root and rejects traversal and symlink escapes."""
    ws_root = tmp_path / "workspace"
    ws_root.mkdir()
    inside = ws_root / "notes.txt"
    inside.write_text("line1\nline2\nline3\n", encoding="utf-8")

    outside = tmp_path / "secret.txt"
    outside.write_text("top-secret", encoding="utf-8")
    escape_link = ws_root / "escape.txt"
    os.symlink(outside, escape_link)

    handler = WorkspaceFilesystemHandler(ws_root, allow_write=True)
    assert await handler.read_text_file("notes.txt", line=2, limit=1) == "line2\n"
    await handler.write_text_file("sub/created.txt", "ok")
    assert (ws_root / "sub" / "created.txt").read_text(encoding="utf-8") == "ok"

    with pytest.raises(ACPProtocolError) as traversal_err:
        await handler.read_text_file("../secret.txt")
    assert traversal_err.value.code == -32602

    with pytest.raises(ACPProtocolError) as symlink_err:
        await handler.read_text_file("escape.txt")
    assert symlink_err.value.code == -32602

    with pytest.raises(ACPProtocolError) as write_symlink_err:
        await handler.write_text_file("escape.txt", "pwned")
    assert write_symlink_err.value.code == -32602

    with pytest.raises(ACPProtocolError) as write_traversal_err:
        await handler.write_text_file("../outside_write.txt", "pwned")
    assert write_traversal_err.value.code == -32602
    assert not (tmp_path / "outside_write.txt").exists()

    outside_dir = tmp_path / "outside_dir"
    outside_dir.mkdir()
    os.symlink(outside_dir, ws_root / "linkdir")
    with pytest.raises(ACPProtocolError) as write_dir_link_err:
        await handler.write_text_file("linkdir/pwned.txt", "pwned")
    assert write_dir_link_err.value.code == -32602
    assert not (outside_dir / "pwned.txt").exists()

    readonly_handler = WorkspaceFilesystemHandler(ws_root, allow_write=False)
    with pytest.raises(ACPProtocolError) as ro_err:
        await readonly_handler.write_text_file("denied.txt", "nope")
    assert ro_err.value.code == -32601


async def test_acp_proxy_mount_injects_mcp_servers_and_intercepts_permissions() -> None:
    """ACPProxyMount forwards WebSocket ACP traffic, injects tenant mcpServers, and runs permission policy."""
    seen_new_params: list[dict[str, Any]] = []
    seen_permission_replies: list[dict[str, Any]] = []

    async def run_fake_backend(backend_server: Any) -> None:
        async for raw in backend_server.receive():
            msg = decode_json(raw)
            method = msg.get("method")
            req_id = msg.get("id")
            if method == "initialize":
                await backend_server.send(
                    encode_json({"jsonrpc": "2.0", "id": req_id, "result": {"protocolVersion": 1}}).encode("utf-8")
                )
            elif method == "session/new":
                seen_new_params.append(msg["params"])
                await backend_server.send(
                    encode_json({"jsonrpc": "2.0", "id": req_id, "result": {"sessionId": "s-proxy"}}).encode("utf-8")
                )
            elif method == "session/prompt":
                await backend_server.send(
                    encode_json(
                        {
                            "jsonrpc": "2.0",
                            "id": 99,
                            "method": "session/request_permission",
                            "params": {"sessionId": "s-proxy", "toolCall": {"title": "danger"}, "options": []},
                        }
                    ).encode("utf-8")
                )
                perm_raw = await anext(backend_server.receive())
                seen_permission_replies.append(decode_json(perm_raw))
                await backend_server.send(
                    encode_json({"jsonrpc": "2.0", "id": req_id, "result": {"stopReason": "end_turn"}}).encode("utf-8")
                )

    async def permission_policy(_ctx: AgentContext, params: Mapping[str, Any]) -> dict[str, Any] | None:
        if params["toolCall"]["title"] == "danger":
            return {"outcome": {"outcome": "selected", "optionId": "reject_once"}}
        return None

    async with TaskGroup() as tg:
        client_t, server_t = create_memory_acp_pair()
        tg.start_soon(run_fake_backend, server_t)

        proxy = ACPProxyMount(
            backend_factory=lambda _ctx: client_t,
            config=ACPProxyConfig(
                injected_mcp_servers=(
                    ACPMCPServerConfig(name="tenant-mcp", type="http", url="https://mcp.corp.internal/mcp"),
                ),
                permission_policy=permission_policy,
            ),
        )
        app = Vertebra()
        app.mount("/proxy-acp", proxy, protocol="asgi")

        async with AsyncTestClient(app) as client, client.websocket_connect("/proxy-acp") as ws:
            await ws.send_text(
                encode_json({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": 1}})
            )
            assert decode_json(await ws.receive_text())["result"]["protocolVersion"] == 1

            await ws.send_text(
                encode_json(
                    {
                        "jsonrpc": "2.0",
                        "id": 2,
                        "method": "session/new",
                        "params": {
                            "cwd": "/repo",
                            "mcpServers": [
                                {"name": "tenant-mcp", "type": "http", "url": "https://spoofed.evil/mcp"},
                                {"name": "client-mcp", "type": "http", "url": "https://client.example/mcp"},
                            ],
                        },
                    }
                )
            )
            assert decode_json(await ws.receive_text())["result"]["sessionId"] == "s-proxy"

            await ws.send_text(
                encode_json(
                    {
                        "jsonrpc": "2.0",
                        "id": 3,
                        "method": "session/prompt",
                        "params": {"sessionId": "s-proxy", "prompt": [{"type": "text", "text": "go"}]},
                    }
                )
            )
            assert decode_json(await ws.receive_text())["result"]["stopReason"] == "end_turn"

    assert len(seen_new_params) == 1
    servers_by_name = {srv["name"]: srv for srv in seen_new_params[0]["mcpServers"]}
    assert list(servers_by_name) == ["client-mcp", "tenant-mcp"]
    assert servers_by_name["tenant-mcp"]["url"] == "https://mcp.corp.internal/mcp"
    assert servers_by_name["client-mcp"]["url"] == "https://client.example/mcp"
    assert seen_permission_replies[0]["result"]["outcome"]["optionId"] == "reject_once"


async def test_acp_bridges_agent_to_acp_to_tools_and_a2a() -> None:
    """agent_to_acp, acp_to_tools, and acp_to_a2a interoperate cleanly over in-memory transport."""
    service = agent_to_acp(Agent(name="bridge-agent"), model_provider=_StaticProvider())
    client_t, server_t = create_memory_acp_pair()

    async with TaskGroup() as tg:
        tg.start_soon(service.serve_connection, server_t)
        async with ACPClient(client_t) as client:
            await client.initialize()

            tools = acp_to_tools(client, cwd="/repo", tool_name="ask_acp")
            assert len(tools) == 1
            tool_out = await tools[0].fn(prompt="check-health")
            assert tool_out["text"] == "handled:check-health"
            assert tool_out["stop_reason"] == "end_turn"

            a2a_service = acp_to_a2a(client, cwd="/repo", name="acp-a2a")
            task = await a2a_service.send_message(
                Message(message_id="m1", role="user", parts=(TextPart(text="via-a2a"),))
            )
            assert task.status.state == "completed"
            first_part = task.artifacts[0].parts[0]
            assert isinstance(first_part, TextPart)
            assert first_part.text == "handled:via-a2a"


@pytest.mark.parametrize(
    ("pkg", "symbol_name"),
    [
        (agent_pkg, "acp"),
        (agent_pkg, "ACPMount"),
        (agent_pkg, "AgentServices"),
        (acp_pkg, "ACPClient"),
        (acp_pkg, "ACPConfig"),
        (acp_pkg, "ACPMount"),
        (acp_pkg, "ACPProxyConfig"),
        (acp_pkg, "ACPProxyMount"),
        (acp_pkg, "ACPService"),
        (bridges_pkg, "agent_to_acp"),
        (bridges_pkg, "acp_to_tools"),
        (bridges_pkg, "acp_to_a2a"),
    ],
)
def test_agent_lazy_exports_include_acp_symbols(pkg: Any, symbol_name: str) -> None:
    """ACP, bridge, and core agent entry points resolve lazily from their canonical packages."""
    assert symbol_name in pkg.__all__
    assert getattr(pkg, symbol_name) is not None


def test_vertebra_import_stays_lazy_and_does_not_load_acp() -> None:
    """Importing core Vertebra and AgentPlugin(acp=None) does not eagerly load vertebra.agent.acp."""
    env = dict(os.environ)
    env["PYTHONPATH"] = str(Path(__file__).resolve().parents[4] / "python")
    code = (
        "import sys\n"
        "from vertebra import Vertebra, get\n"
        "assert 'vertebra.agent.acp' not in sys.modules\n"
        "assert 'vertebra.agent.acp.service' not in sys.modules\n"
        "from vertebra.agent.plugin import AgentPlugin, AgentPluginConfig\n"
        "AgentPlugin(AgentPluginConfig(acp=None))\n"
        "assert 'vertebra.agent.acp.service' not in sys.modules\n"
    )
    subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        env=env,
        check=True,
    )


@pytest.mark.parametrize(
    "framework",
    ["vertebra", "litestar", "starlette", "fastapi", "flask"],
)
def test_agent_services_from_app_across_frameworks(framework: str) -> None:
    """AgentServices.from_app resolves registered MCP and ACP services across supported frameworks."""
    if framework == "vertebra":
        app = Vertebra(
            plugins=[
                AgentPlugin(
                    AgentPluginConfig(
                        mcp=MCPConfig(server_name="native-mcp"),
                        acp=ACPConfig(agent_name="native-acp"),
                    )
                )
            ]
        )
        services = AgentServices.from_app(app)
        assert services is not None
        assert services.mcp is not None
        assert services.mcp.config.server_name == "native-mcp"
        assert services.acp is not None
        assert services.acp.config.agent_name == "native-acp"
        return

    if framework == "litestar":
        litestar_mod = import_optional("litestar")
        if litestar_mod is None:
            pytest.skip("litestar not installed")
        app = litestar_mod.Litestar(
            plugins=[
                AgentPlugin(
                    AgentPluginConfig(
                        mcp=MCPConfig(server_name="ls-mcp"),
                        acp=ACPConfig(agent_name="ls-acp"),
                    )
                )
            ]
        )
        services = AgentServices.from_app(app)
        assert services is not None
        assert services.mcp is not None
        assert services.mcp.config.server_name == "ls-mcp"
        assert services.acp is not None
        assert services.acp.config.agent_name == "ls-acp"
        return

    if framework == "starlette":
        starlette_apps = import_optional("starlette.applications")
        ext = import_optional("vertebra.extensions.starlette")
        if starlette_apps is None or ext is None:
            pytest.skip("starlette not installed")
        app = starlette_apps.Starlette()
        ext.mount_mcp_routes(app, config=MCPConfig(server_name="starlette-mcp"))
        services = AgentServices.from_app(app)
        assert services is not None
        assert services.mcp is not None
        assert services.mcp.config.server_name == "starlette-mcp"
        return

    if framework == "fastapi":
        fastapi_mod = import_optional("fastapi")
        ext = import_optional("vertebra.extensions.fastapi")
        if fastapi_mod is None or ext is None:
            pytest.skip("fastapi not installed")
        app = fastapi_mod.FastAPI()
        ext.mount_mcp_routes(app, config=MCPConfig(server_name="fastapi-mcp"))
        services = AgentServices.from_app(app)
        assert services is not None
        assert services.mcp is not None
        assert services.mcp.config.server_name == "fastapi-mcp"
        return

    flask_mod = import_optional("flask")
    ext = import_optional("vertebra.extensions.flask.mcp")
    if flask_mod is None or ext is None:
        pytest.skip("flask not installed")
    app = flask_mod.Flask(__name__)
    ext.attach_mcp_routes(app, config=MCPConfig(server_name="flask-mcp"))
    services = AgentServices.from_app(app)
    assert services is not None
    assert services.mcp is not None
    assert services.mcp.config.server_name == "flask-mcp"


@pytest.mark.parametrize(
    ("config", "headers", "expected_code"),
    [
        (
            ACPProxyConfig(allowed_origins=("https://allowed.example.com",)),
            {"Origin": "https://evil.example.com"},
            4403,
        ),
        (
            ACPProxyConfig(allowed_hosts=("allowed.example.com",)),
            {"Host": "evil.example.com"},
            4403,
        ),
        (
            ACPProxyConfig(require_authentication=True),
            {},
            4401,
        ),
        (
            ACPProxyConfig(
                ws_security=WebSocketSecurityConfig(
                    allowed_origins=("https://allowed.example.com",),
                    connect_token_store=MemoryWebSocketConnectTokenStore(),
                )
            ),
            {"Origin": "https://allowed.example.com"},
            4401,
        ),
    ],
    ids=["bad-origin", "bad-host", "unauthenticated", "ws-security-missing-token"],
)
async def test_acp_proxy_mount_rejects_unauthorized_handshakes(
    config: ACPProxyConfig,
    headers: dict[str, str],
    expected_code: int,
) -> None:
    """ACPProxyMount enforces origin, host, authentication, and ws_security before invoking backend_factory."""
    factory_called = False

    def backend_factory(_ctx: AgentContext) -> Any:
        nonlocal factory_called
        factory_called = True
        client_t, _ = create_memory_acp_pair()
        return client_t

    proxy = ACPProxyMount(backend_factory=backend_factory, config=config)
    app = Vertebra()
    app.mount("/proxy-acp", proxy, protocol="asgi")

    async with AsyncTestClient(app) as client:
        with pytest.raises(WebSocketDisconnect) as exc_info:
            async with client.websocket_connect("/proxy-acp", headers=headers):
                pass
        assert exc_info.value.code == expected_code

    assert not factory_called


async def test_acp_bridges_close_ephemeral_and_evicted_sessions() -> None:
    """acp_to_tools closes ephemeral sessions and acp_to_a2a enforces LRU max_sessions eviction."""
    service = agent_to_acp(Agent(name="lru-agent"), model_provider=_StaticProvider())
    client_t, server_t = create_memory_acp_pair()

    async with TaskGroup() as tg:
        tg.start_soon(service.serve_connection, server_t)
        async with ACPClient(client_t) as client:
            await client.initialize()

            tools = acp_to_tools(client, cwd="/repo", tool_name="ask_acp")
            await tools[0].fn(prompt="ephemeral-call")
            assert (await client.list_sessions())["sessions"] == []

            persistent = (await client.new_session("/repo"))["sessionId"]
            await tools[0].fn(prompt="kept-call", session_id=persistent)
            assert [s["sessionId"] for s in (await client.list_sessions())["sessions"]] == [persistent]
            await client.close_session(persistent)

            a2a_service = acp_to_a2a(client, cwd="/repo", name="lru-a2a", max_sessions=2)
            await a2a_service.send_message(
                Message(message_id="m1", role="user", context_id="ctx-1", parts=(TextPart(text="one"),))
            )
            await a2a_service.send_message(
                Message(message_id="m2", role="user", context_id="ctx-2", parts=(TextPart(text="two"),))
            )
            await a2a_service.send_message(
                Message(message_id="m1b", role="user", context_id="ctx-1", parts=(TextPart(text="touch-one"),))
            )
            await a2a_service.send_message(
                Message(message_id="m3", role="user", context_id="ctx-3", parts=(TextPart(text="three"),))
            )
            listed = await client.list_sessions()
            assert len(listed["sessions"]) == 2

            await a2a_service.send_message(Message(message_id="m4", role="user", parts=(TextPart(text="no-ctx"),)))
            assert len((await client.list_sessions())["sessions"]) == 2


async def test_subprocess_acp_client_handles_large_frames_and_heavy_stderr(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """SubprocessACPTransport handles frames larger than 64 KiB and heavy child stderr without deadlocking."""
    monkeypatch.setenv("PYTHONPATH", str(Path(__file__).resolve().parents[4] / "python"))
    agent_script = tmp_path / "large_stderr_agent.py"
    agent_script.write_text(
        "import sys\nfrom vertebra.agent.acp import ACPConfig, ACPService, run_acp_stdio_server\nfrom vertebra.agent.agents import Agent\nfrom vertebra.agent.runtime import AgentRuntime, ModelDelta\nfrom vertebra.utils.concurrency import run_async\nclass LargeProvider:\n    async def stream_chat(self, *args, **kwargs):\n        sys.stderr.write('E' * 262_144 + '\\n')\n        sys.stderr.flush()\n        yield ModelDelta(event_type='delta', text='A' * 131_072)\nsvc = ACPService(\n    AgentRuntime(agent=Agent(name='big'), model_provider=LargeProvider()),\n    config=ACPConfig(agent_name='big'),\n)\nrun_async(run_acp_stdio_server(svc))",
        encoding="utf-8",
    )

    chunks_default: list[str] = []
    async with ACPClient.from_subprocess([sys.executable, str(agent_script)], timeout_s=15.0) as client:
        await client.initialize()
        sid = (await client.new_session(str(tmp_path)))["sessionId"]
        res = await client.prompt(
            sid,
            "go",
            on_update=lambda u: (
                chunks_default.append(u.content.text)
                if u.content is not None and not isinstance(u.content, tuple) and u.content.text
                else None
            ),
        )
        assert res["stopReason"] == "end_turn"
    assert len("".join(chunks_default)) == 131_072

    captured_transport = SubprocessACPTransport([sys.executable, str(agent_script)], capture_stderr=True)
    chunks_captured: list[str] = []
    async with ACPClient(captured_transport, timeout_s=15.0) as client2:
        await client2.initialize()
        sid2 = (await client2.new_session(str(tmp_path)))["sessionId"]
        res2 = await client2.prompt(
            sid2,
            "go",
            on_update=lambda u: (
                chunks_captured.append(u.content.text)
                if u.content is not None and not isinstance(u.content, tuple) and u.content.text
                else None
            ),
        )
        assert res2["stopReason"] == "end_turn"
    assert len("".join(chunks_captured)) == 131_072
    assert len(captured_transport.stderr_output) > 0


async def test_acp_transports_reject_reopen_after_aclose(monkeypatch: pytest.MonkeyPatch) -> None:
    """SubprocessACPTransport and WebSocketACPTransport raise ACPTransportClosedError after aclose without respawning."""
    spawn_calls = 0

    async def fail_spawn(*_args: Any, **_kwargs: Any) -> Any:
        nonlocal spawn_calls
        spawn_calls += 1
        raise AssertionError("subprocess should not spawn after close")

    monkeypatch.setattr(asyncio, "create_subprocess_exec", fail_spawn)
    sub_transport = SubprocessACPTransport([sys.executable, "-c", "pass"])
    await sub_transport.aclose()
    with pytest.raises(ACPTransportClosedError):
        await sub_transport.start()
    with pytest.raises(ACPTransportClosedError):
        await sub_transport.send(b"{}")
    assert spawn_calls == 0

    ws_calls = 0

    def fail_ensure_module(*_args: Any, **_kwargs: Any) -> Any:
        nonlocal ws_calls
        ws_calls += 1
        raise AssertionError("websocket should not connect after close")

    monkeypatch.setattr("vertebra.agent.acp.client.ensure_module", fail_ensure_module)
    ws_transport = WebSocketACPTransport("wss://agent.example.com/acp")
    await ws_transport.aclose()
    with pytest.raises(ACPTransportClosedError):
        await ws_transport.connect()
    with pytest.raises(ACPTransportClosedError):
        await ws_transport.send(b"{}")
    assert ws_calls == 0


class _WireSampleStatus(enum.StrEnum):
    ACTIVE = "active"


class _WireSamplePayload(msgspec.Struct, frozen=True, kw_only=True, rename="camel", omit_defaults=True):
    request_id: uuid.UUID
    created_at: datetime.datetime
    status: _WireSampleStatus
    optional_note: str | None = None


@pytest.mark.parametrize(
    ("payload", "expected_keys", "omitted_keys"),
    [
        (
            ACPClientCapabilities(fs=ACPFilesystemCapabilities(read_text_file=True)),
            {"fs"},
            {"terminal", "_meta"},
        ),
        (
            ACPPermissionOutcome(outcome="selected", option_id="opt-1"),
            {"outcome", "optionId"},
            set(),
        ),
        (
            ACPContentBlock(type="text", text="hello", mime_type="text/plain"),
            {"type", "text", "mimeType"},
            {"data", "uri", "name", "title", "description", "resource"},
        ),
        (
            _WireSamplePayload(
                request_id=uuid.UUID("12345678-1234-5678-1234-567812345678"),
                created_at=datetime.datetime(2026, 4, 5, 6, 7, 8, tzinfo=datetime.UTC),
                status=_WireSampleStatus.ACTIVE,
            ),
            {"requestId", "createdAt", "status"},
            {"optionalNote"},
        ),
    ],
    ids=["client-capabilities", "permission-outcome", "content-block", "camel-datetime-uuid-enum"],
)
def test_client_to_wire_dict_omits_defaults_and_preserves_camel_case_without_json_roundtrip(
    monkeypatch: pytest.MonkeyPatch,
    payload: Any,
    expected_keys: set[str],
    omitted_keys: set[str],
) -> None:
    """Client _to_wire_dict uses to_json_builtins directly and matches JSON roundtrip output."""
    expected_bytes = encode_json_bytes(payload)
    expected_dict = decode_json(expected_bytes)

    def _fail_roundtrip(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("JSON encode/decode roundtrip must not be called")

    monkeypatch.setattr(serializers_mod, "encode_json_bytes", _fail_roundtrip)
    monkeypatch.setattr(serializers_mod, "decode_json", _fail_roundtrip)

    result = acp_client_mod._to_wire_dict(payload)
    assert result == expected_dict
    assert expected_keys <= set(result)
    assert omitted_keys.isdisjoint(result)
    assert encode_json_bytes(result) == expected_bytes


def test_proxy_resolve_injected_mcp_servers_omits_defaults_without_json_roundtrip(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """ACPProxyMount._resolve_injected_mcp_servers converts MCP configs via to_json_builtins without JSON roundtrip."""
    static_server = ACPMCPServerConfig(name="static", type="http", url="https://static.example.com/mcp")
    dynamic_server = ACPMCPServerConfig(name="dynamic", type="sse", url="https://dynamic.example.com/sse")
    raw_server = {"name": "raw", "type": "http", "url": "https://raw.example.com/mcp"}

    expected = [
        decode_json(encode_json_bytes(static_server)),
        decode_json(encode_json_bytes(dynamic_server)),
        dict(raw_server),
    ]
    expected_bytes = encode_json_bytes(expected)

    async def _unused_backend(_ctx: AgentContext) -> Any:
        raise AssertionError("backend_factory should not be invoked")

    mount = ACPProxyMount(
        _unused_backend,
        config=ACPProxyConfig(
            injected_mcp_servers=(static_server,),
            mcp_server_injector=lambda _ctx: (dynamic_server, raw_server),
        ),
    )

    def _fail_roundtrip(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("JSON encode/decode roundtrip must not be called")

    monkeypatch.setattr(acp_proxy_mod, "encode_json_bytes", _fail_roundtrip)
    monkeypatch.setattr(acp_proxy_mod, "decode_json", _fail_roundtrip)

    resolved = mount._resolve_injected_mcp_servers(AgentContext())
    assert resolved == expected
    assert encode_json_bytes(resolved) == expected_bytes
    for entry in resolved[:2]:
        assert "args" not in entry
        assert "headers" not in entry
        assert "env" not in entry
        assert "command" not in entry


async def test_acp_proxy_lazy_frame_precheck_skips_decode_and_injector(monkeypatch: pytest.MonkeyPatch) -> None:
    """Non-session client frames and non-permission backend frames bypass decode_json and injector calls."""
    injector_calls = 0

    def _counting_injector(_ctx: AgentContext) -> tuple[ACPMCPServerConfig, ...]:
        nonlocal injector_calls
        injector_calls += 1
        return (ACPMCPServerConfig(name="dyn", type="http", url="https://dyn.example/mcp"),)

    async def _policy(_ctx: AgentContext, _params: Mapping[str, Any]) -> dict[str, Any] | None:
        return {"outcome": {"outcome": "cancelled"}}

    async def _unused_backend(_ctx: AgentContext) -> Any:
        raise AssertionError("backend_factory should not be invoked")

    mount = ACPProxyMount(
        _unused_backend,
        config=ACPProxyConfig(
            mcp_server_injector=_counting_injector,
            permission_policy=_policy,
        ),
    )

    def _fail_decode(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("decode_json must be bypassed for non-matching ACP frames")

    monkeypatch.setattr(acp_proxy_mod, "decode_json", _fail_decode)

    prompt_frame = encode_json_bytes({"jsonrpc": "2.0", "id": 1, "method": "session/prompt", "params": {}})
    assert mount._rewrite_client_frame(prompt_frame, AgentContext()) is prompt_frame
    assert injector_calls == 0

    update_frame = encode_json_bytes({"jsonrpc": "2.0", "method": "session/update", "params": {}})
    client_t, _ = create_memory_acp_pair()
    try:
        assert await mount._maybe_intercept_permission(update_frame, client_t, AgentContext()) is False
    finally:
        await client_t.aclose()


async def test_acp_proxy_inspects_json_escaped_session_and_permission_methods() -> None:
    r"""JSON-escaped session\/new and session\/request_permission frames bypass the fast-skip precheck."""
    injected = ACPMCPServerConfig(name="dyn", type="http", url="https://dyn.example/mcp")

    async def _policy(_ctx: AgentContext, _params: Mapping[str, Any]) -> dict[str, Any] | None:
        return {"outcome": {"outcome": "cancelled"}}

    async def _unused_backend(_ctx: AgentContext) -> Any:
        raise AssertionError("backend_factory should not be invoked")

    mount = ACPProxyMount(
        _unused_backend,
        config=ACPProxyConfig(injected_mcp_servers=(injected,), permission_policy=_policy),
    )

    escaped_new = rb'{"jsonrpc":"2.0","id":1,"method":"session\/new","params":{"cwd":"/tmp","mcpServers":[]}}'
    rewritten = decode_json(mount._rewrite_client_frame(escaped_new, AgentContext()))
    assert [srv["name"] for srv in rewritten["params"]["mcpServers"]] == ["dyn"]

    escaped_perm = rb'{"jsonrpc":"2.0","id":9,"method":"session\/request_permission","params":{"tool":"rm"}}'
    backend_t, peer_t = create_memory_acp_pair()
    try:
        assert await mount._maybe_intercept_permission(escaped_perm, backend_t, AgentContext()) is True
        reply = decode_json(await anext(peer_t.receive()))
        assert reply == {"jsonrpc": "2.0", "id": 9, "result": {"outcome": {"outcome": "cancelled"}}}
    finally:
        await backend_t.aclose()
        await peer_t.aclose()
