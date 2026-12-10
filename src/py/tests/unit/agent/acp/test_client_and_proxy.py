"""Unit tests for ACPClient, WorkspaceFilesystemHandler, ACPProxyMount, bridges, and lazy exports."""

from __future__ import annotations

import os
import subprocess
import sys
from collections.abc import AsyncIterator, Mapping, Sequence
from pathlib import Path
from typing import Any

import anyio
import pytest

import vertebra.agent as agent_pkg
from vertebra import Vertebra
from vertebra.agent.a2a.models import Message, TextPart
from vertebra.agent.acp.client import ACPClient, WorkspaceFilesystemHandler
from vertebra.agent.acp.connection import ACPProtocolError, create_memory_acp_pair
from vertebra.agent.acp.models import ACPConfig, ACPMCPServerConfig
from vertebra.agent.acp.proxy import ACPProxyConfig, ACPProxyMount
from vertebra.agent.agents import Agent, AgentMessage
from vertebra.agent.bridges.acp import acp_to_a2a, acp_to_tools, agent_to_acp
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.schema import Tool
from vertebra.agent.plugin import AgentPlugin, AgentPluginConfig
from vertebra.agent.runtime import ModelDelta
from vertebra.agent.services import AgentServices
from vertebra.testing import AsyncTestClient
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import decode_json, encode_json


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


@pytest.mark.anyio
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


@pytest.mark.anyio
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

    async with anyio.create_task_group() as tg:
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
                    {"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": {"cwd": "/repo", "mcpServers": []}}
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
    assert [srv["name"] for srv in seen_new_params[0]["mcpServers"]] == ["tenant-mcp"]
    assert seen_permission_replies[0]["result"]["outcome"]["optionId"] == "reject_once"


@pytest.mark.anyio
async def test_acp_bridges_agent_to_acp_to_tools_and_a2a() -> None:
    """agent_to_acp, acp_to_tools, and acp_to_a2a interoperate cleanly over in-memory transport."""
    service = agent_to_acp(Agent(name="bridge-agent"), model_provider=_StaticProvider())
    client_t, server_t = create_memory_acp_pair()

    async with anyio.create_task_group() as tg:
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
    "symbol_name",
    [
        "acp",
        "ACPClient",
        "ACPConfig",
        "ACPMount",
        "ACPProxyConfig",
        "ACPProxyMount",
        "ACPService",
        "AgentServices",
        "agent_to_acp",
        "acp_to_tools",
        "acp_to_a2a",
    ],
)
def test_agent_lazy_exports_include_acp_symbols(symbol_name: str) -> None:
    """vertebra.agent exposes all ACP and AgentServices symbols lazily."""
    assert symbol_name in agent_pkg.__all__
    assert getattr(agent_pkg, symbol_name) is not None


def test_vertebra_import_stays_lazy_and_does_not_load_acp() -> None:
    """Importing core Vertebra and AgentPlugin(acp=None) does not eagerly load vertebra.agent.acp."""
    env = dict(os.environ)
    env["PYTHONPATH"] = str(Path(__file__).resolve().parents[4])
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
        app = Vertebra(plugins=[AgentPlugin(AgentPluginConfig(acp=ACPConfig(agent_name="native-acp")))])
        services = AgentServices.from_app(app)
        assert services is not None
        assert services.mcp is not None
        assert services.acp is not None
        return

    if framework == "litestar":
        litestar_mod = import_optional("litestar")
        if litestar_mod is None:
            pytest.skip("litestar not installed")
        app = litestar_mod.Litestar(plugins=[AgentPlugin(AgentPluginConfig(acp=ACPConfig(agent_name="ls-acp")))])
        services = AgentServices.from_app(app)
        assert services is not None
        assert services.mcp is not None
        assert services.acp is not None
        return

    if framework == "starlette":
        starlette_apps = import_optional("starlette.applications")
        ext = import_optional("vertebra.extensions.starlette.mcp")
        if starlette_apps is None or ext is None:
            pytest.skip("starlette not installed")
        app = starlette_apps.Starlette()
        ext.mount_mcp_routes(app)
        services = AgentServices.from_app(app)
        assert services is not None
        assert services.mcp is not None
        return

    if framework == "fastapi":
        fastapi_mod = import_optional("fastapi")
        ext = import_optional("vertebra.extensions.fastapi.mcp")
        if fastapi_mod is None or ext is None:
            pytest.skip("fastapi not installed")
        app = fastapi_mod.FastAPI()
        ext.mount_mcp_routes(app)
        services = AgentServices.from_app(app)
        assert services is not None
        assert services.mcp is not None
        return

    flask_mod = import_optional("flask")
    ext = import_optional("vertebra.extensions.flask.mcp")
    if flask_mod is None or ext is None:
        pytest.skip("flask not installed")
    app = flask_mod.Flask(__name__)
    ext.attach_mcp_routes(app)
    services = AgentServices.from_app(app)
    assert services is not None
    assert services.mcp is not None
