"""Unit tests for ACP stdio server, vtb run --stdio protocol detection, and vtb ai bridge."""

from __future__ import annotations

import io
import sys
from collections.abc import AsyncIterator, Sequence
from pathlib import Path
from typing import Any

import anyio
import pytest
from click.testing import CliRunner

from vertebra import Vertebra
from vertebra.agent.acp.connection import create_memory_acp_pair
from vertebra.agent.acp.models import ACPConfig
from vertebra.agent.acp.service import ACPService
from vertebra.agent.acp.stdio import run_acp_stdio_server
from vertebra.agent.acp.stdio_bridge import run_acp_stdio_bridge_async
from vertebra.agent.agents import Agent, AgentMessage
from vertebra.agent.core.schema import Tool
from vertebra.agent.mcp.models import MCPConfig
from vertebra.agent.plugin import AgentPlugin, AgentPluginConfig
from vertebra.agent.runtime import AgentRuntime, ModelDelta
from vertebra.agent.stdio import is_acp_initialize_frame, run_agent_stdio
from vertebra.cli import cli
from vertebra.cli.ai.bridge import run_stdio_bridge
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_json, encode_json_bytes


class _EchoProvider:
    """Minimal provider returning fixed text."""

    async def stream_chat(
        self,
        messages: Sequence[AgentMessage],
        tools: Sequence[Tool],
        system_instruction: str,
        *,
        context: Any = None,
    ) -> AsyncIterator[ModelDelta]:
        _ = (messages, tools, system_instruction, context)
        yield ModelDelta(event_type="delta", text="echo-ok")


@pytest.mark.parametrize(
    ("frame", "expected"),
    [
        (b'{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1}}', True),
        (b'{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18"}}', False),
        (b'{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":true}}', False),
        (b'{"jsonrpc":"2.0","id":1,"method":"tools/list"}', False),
        (b"not-json", False),
    ],
    ids=["acp-int-v1", "mcp-date-string", "bool-not-int", "stateless-mcp", "invalid-json"],
)
def test_is_acp_initialize_frame_classification(frame: bytes, expected: bool) -> None:
    """First-frame protocol detection distinguishes ACP integer protocolVersion from MCP."""
    assert is_acp_initialize_frame(frame) is expected


@pytest.mark.anyio
async def test_run_acp_stdio_server_and_run_agent_stdio_dispatch() -> None:
    """run_agent_stdio selects ACP vs MCP from the first frame and returns JSON-RPC error on mismatch."""
    runtime = AgentRuntime(agent=Agent(name="stdio-agent"), model_provider=_EchoProvider())
    dual_app = Vertebra(
        plugins=[
            AgentPlugin(
                AgentPluginConfig(
                    runtime=runtime,
                    mcp=MCPConfig(server_name="dual-mcp"),
                    acp=ACPConfig(agent_name="dual-acp"),
                )
            )
        ]
    )

    async def acp_frames() -> AsyncIterator[bytes]:
        yield encode_json_bytes({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": 1}})

    acp_out: list[bytes] = []

    async def write_acp(raw: bytes) -> None:
        acp_out.append(raw)

    assert await run_agent_stdio(dual_app, stdin=acp_frames(), stdout=write_acp) == 0
    assert len(acp_out) == 1
    assert decode_json(acp_out[0])["result"]["agentInfo"]["name"] == "dual-acp"

    async def mcp_frames() -> AsyncIterator[bytes]:
        yield encode_json_bytes({"jsonrpc": "2.0", "id": 2, "method": "tools/list"})

    mcp_out: list[bytes] = []

    async def write_mcp(raw: bytes) -> None:
        mcp_out.append(raw)

    assert await run_agent_stdio(dual_app, stdin=mcp_frames(), stdout=write_mcp) == 0
    assert len(mcp_out) == 1
    assert "tools" in decode_json(mcp_out[0])["result"]

    mcp_only = Vertebra(plugins=[AgentPlugin(AgentPluginConfig(mcp=MCPConfig(server_name="mcp-only"), acp=None))])
    err_out: list[bytes] = []

    async def write_err(raw: bytes) -> None:
        err_out.append(raw)

    assert await run_agent_stdio(mcp_only, stdin=acp_frames(), stdout=write_err) == 1
    err_frame = decode_json(err_out[0])
    assert err_frame["id"] == 1
    assert err_frame["error"]["code"] == -32601

    with pytest.raises(ImproperConfigurationError, match="AgentPluginConfig"):
        await run_agent_stdio(Vertebra(), stdin=acp_frames(), stdout=write_err)


@pytest.mark.anyio
async def test_run_acp_stdio_server_direct() -> None:
    """run_acp_stdio_server serves newline-delimited frames directly."""
    service = ACPService(
        runtime=AgentRuntime(agent=Agent(name="direct-acp"), model_provider=_EchoProvider()),
        config=ACPConfig(agent_name="direct-acp"),
    )

    async def lines() -> AsyncIterator[bytes]:
        yield encode_json_bytes({"jsonrpc": "2.0", "id": 7, "method": "initialize", "params": {"protocolVersion": 1}})

    replies: list[bytes] = []

    async def capture(data: bytes) -> None:
        replies.append(data)

    assert await run_acp_stdio_server(service, stdin=lines(), stdout=capture) == 0
    assert decode_json(replies[0])["id"] == 7
    assert decode_json(replies[0])["result"]["protocolVersion"] == 1


@pytest.mark.parametrize(
    "bad_flags",
    [
        ["--stdio", "--worker-only"],
        ["--stdio", "--oneshot-job", "job1"],
        ["--stdio", "--mount", "/sub=pkg:app"],
    ],
    ids=["worker-only", "oneshot-job", "mount"],
)
def test_vtb_run_stdio_rejects_incompatible_flags(bad_flags: list[str]) -> None:
    """vtb run --stdio rejects mutually exclusive server/worker flags with exit code 2."""
    runner = CliRunner()
    res = runner.invoke(cli, ["run", "demo:app", *bad_flags])
    assert res.exit_code == 2
    assert "--stdio" in res.output


def test_vtb_ai_bridge_first_frame_selects_acp_or_mcp() -> None:
    """run_stdio_bridge routes ACP initialize frames over WebSocket transport and MCP frames over HTTP."""
    mcp_calls: list[bytes] = []

    def fake_http(_url: str, _headers: dict[str, str], body: bytes) -> bytes:
        mcp_calls.append(body)
        return b'{"jsonrpc":"2.0","id":1,"result":{"tools":[]}}'

    mcp_out = io.StringIO()
    assert (
        run_stdio_bridge(
            url="https://agent.example.com/mcp",
            stdin=io.StringIO('{"jsonrpc":"2.0","id":1,"method":"tools/list"}\n'),
            stdout=mcp_out,
            transport=fake_http,
        )
        == 0
    )
    assert len(mcp_calls) == 1
    assert decode_json(mcp_out.getvalue().strip().encode("utf-8"))["result"] == {"tools": []}

    client_t, server_t = create_memory_acp_pair()
    acp_service = ACPService(
        runtime=AgentRuntime(agent=Agent(name="bridge-acp"), model_provider=_EchoProvider()),
        config=ACPConfig(agent_name="bridge-acp"),
    )
    acp_out = io.StringIO()

    async def _run_acp_pair() -> None:
        async with anyio.create_task_group() as tg:
            tg.start_soon(acp_service.serve_connection, server_t)
            await run_acp_stdio_bridge_async(
                url="wss://agent.example.com/acp",
                stdin=io.StringIO('{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1}}\n'),
                stdout=acp_out,
                transport=client_t,
            )

    anyio.run(_run_acp_pair)
    decoded = decode_json(acp_out.getvalue().strip().encode("utf-8"))
    assert decoded["result"]["agentInfo"]["name"] == "bridge-acp"


def test_vtb_ai_acp_connect_cli_runs_prompt_over_subprocess(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """vtb ai acp connect invokes ACPClient against a real subprocess ACP agent and outputs JSON."""
    monkeypatch.setenv("PYTHONPATH", str(Path(__file__).resolve().parents[4]))
    agent_script = tmp_path / "acp_agent.py"
    agent_script.write_text(
        "\n".join(
            [
                "import anyio",
                "from vertebra.agent.acp import ACPConfig, ACPService, run_acp_stdio_server",
                "from vertebra.agent.agents import Agent",
                "from vertebra.agent.runtime import AgentRuntime, ModelDelta",
                "class Provider:",
                "    async def stream_chat(self, *args, **kwargs):",
                "        yield ModelDelta(event_type='delta', text='cli-reply')",
                "svc = ACPService(",
                "    AgentRuntime(agent=Agent(name='sub'), model_provider=Provider()),",
                "    config=ACPConfig(agent_name='sub'),",
                ")",
                "anyio.run(lambda: run_acp_stdio_server(svc))",
            ]
        ),
        encoding="utf-8",
    )
    runner = CliRunner()
    res = runner.invoke(cli, ["ai", "acp", "connect", f"{sys.executable} {agent_script}", "--prompt", "hi", "--json"])
    assert res.exit_code == 0, res.output
    payload = decode_json(res.output.encode("utf-8"))
    assert payload["text"] == "cli-reply"
    assert payload["result"]["stopReason"] == "end_turn"
