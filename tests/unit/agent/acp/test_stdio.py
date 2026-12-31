"""Unit tests for ACP stdio server, vtb run --stdio protocol detection, and vtb ai bridge."""

import asyncio
import importlib
import io
import os
import subprocess
import sys
from collections.abc import AsyncIterator, Sequence
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

from vertebra import Vertebra
from vertebra.agent.acp.connection import create_memory_acp_pair
from vertebra.agent.acp.models import ACPConfig, ACPContentBlock, ACPSessionUpdate
from vertebra.agent.acp.service import ACPService
from vertebra.agent.acp.stdio_bridge import (
    StdioACPTransport,
    run_acp_stdio_bridge_async,
    run_acp_stdio_server,
)
from vertebra.agent.agents import Agent, AgentMessage
from vertebra.agent.core.schema import Tool
from vertebra.agent.mcp.models import MCPConfig
from vertebra.agent.plugin import AgentPlugin, AgentPluginConfig
from vertebra.agent.runtime import AgentRuntime, ModelDelta
from vertebra.agent.stdio import _PrefixedBinaryStream, is_acp_initialize_frame, run_agent_stdio
from vertebra.cli import cli
from vertebra.cli.ai import run_stdio_bridge
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.concurrency import TaskGroup, run_async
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
    ("bad_flags", "needs_file"),
    [
        (["--stdio", "--worker-only"], None),
        (["--stdio", "--oneshot-job", "job1"], None),
        (["--stdio", "--payload", "{}"], None),
        (["--stdio", "--mount", "/sub=pkg:app"], None),
        (["--stdio", "--tls-cert"], "cert.pem"),
        (["--stdio", "--tls-key"], "key.pem"),
        (["--stdio", "--with-workers"], None),
        (["--stdio", "--workers", "2"], None),
        (["--stdio", "--zpages"], None),
        (["--stdio", "--zpages-token", "secret"], None),
        (["--stdio", "--health-host", "127.0.0.1"], None),
        (["--stdio", "--health-port", "8081"], None),
        (["--stdio", "--concurrency", "4"], None),
        (["--stdio", "--queues", "default"], None),
        (["--stdio", "--lane-concurrency", "default=2"], None),
        (["--stdio", "--config"], "cfg.toml"),
    ],
    ids=[
        "worker-only",
        "oneshot-job",
        "payload",
        "mount",
        "tls-cert",
        "tls-key",
        "with-workers",
        "workers",
        "zpages",
        "zpages-token",
        "health-host",
        "health-port",
        "concurrency",
        "queues",
        "lane-concurrency",
        "config",
    ],
)
def test_vtb_run_stdio_rejects_incompatible_flags(
    bad_flags: list[str],
    needs_file: str | None,
    tmp_path: Path,
) -> None:
    """Vtb run --stdio rejects mutually exclusive server/worker/TLS flags with exit code 2."""
    args = ["run", "demo:app", *bad_flags]
    if needs_file is not None:
        fixture_file = tmp_path / needs_file
        fixture_file.write_text("placeholder", encoding="utf-8")
        args.append(str(fixture_file))
    runner = CliRunner()
    res = runner.invoke(cli, args)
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
        async with TaskGroup() as tg:
            tg.start_soon(acp_service.serve_connection, server_t)
            await run_acp_stdio_bridge_async(
                url="wss://agent.example.com/acp",
                stdin=io.StringIO('{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1}}\n'),
                stdout=acp_out,
                transport=client_t,
            )

    run_async(_run_acp_pair())
    decoded = decode_json(acp_out.getvalue().strip().encode("utf-8"))
    assert decoded["result"]["agentInfo"]["name"] == "bridge-acp"


def test_vtb_ai_send_acp_runs_prompt_over_subprocess_and_websocket(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Vtb ai send invokes ACPClient over --command subprocess and --url ws:// endpoints and outputs JSON."""
    monkeypatch.setenv("PYTHONPATH", str(Path(__file__).resolve().parents[4] / "python"))
    agent_script = tmp_path / "acp_agent.py"
    agent_script.write_text(
        "from vertebra.agent.acp import ACPConfig, ACPService, run_acp_stdio_server\nfrom vertebra.agent.agents import Agent\nfrom vertebra.agent.runtime import AgentRuntime, ModelDelta\nfrom vertebra.utils.concurrency import run_async\nclass Provider:\n    async def stream_chat(self, *args, **kwargs):\n        yield ModelDelta(event_type='delta', text='cli-reply')\nsvc = ACPService(\n    AgentRuntime(agent=Agent(name='sub'), model_provider=Provider()),\n    config=ACPConfig(agent_name='sub'),\n)\nrun_async(run_acp_stdio_server(svc))",
        encoding="utf-8",
    )
    runner = CliRunner()
    res = runner.invoke(
        cli,
        ["ai", "send", "hi", "--command", f"{sys.executable} {agent_script}", "--cwd", str(tmp_path), "--json"],
    )
    assert res.exit_code == 0, res.output
    payload = decode_json(res.output.encode("utf-8"))
    assert payload["text"] == "cli-reply"
    assert payload["result"]["stopReason"] == "end_turn"

    ws_calls: dict[str, Any] = {}

    class FakeWebSocketACPClient:
        def __init__(self, url: str, *, bearer_token: str | None, timeout_s: float) -> None:
            ws_calls["url"] = url
            ws_calls["bearer_token"] = bearer_token
            ws_calls["timeout_s"] = timeout_s

        async def __aenter__(self) -> "FakeWebSocketACPClient":
            return self

        async def __aexit__(self, *_exc: object) -> None:
            return None

        async def initialize(self) -> dict[str, Any]:
            return {"protocolVersion": 1, "agentInfo": {"name": "ws-acp"}}

        async def new_session(self, cwd: str) -> dict[str, Any]:
            ws_calls["cwd"] = cwd
            return {"sessionId": "sess-ws-1"}

        async def prompt(self, session_id: str, message: str, *, on_update: Any = None) -> dict[str, Any]:
            ws_calls["session_id"] = session_id
            ws_calls["message"] = message
            if on_update is not None:
                on_update(
                    ACPSessionUpdate(
                        session_update="agent_message_chunk",
                        content=ACPContentBlock(type="text", text="ws-reply"),
                    )
                )
            return {"stopReason": "end_turn"}

    send_mod = importlib.import_module("vertebra.cli.ai.send")
    monkeypatch.setattr(
        send_mod.ACPClient,
        "from_websocket",
        classmethod(
            lambda _cls, url, *, bearer_token=None, timeout_s=30.0: FakeWebSocketACPClient(
                url, bearer_token=bearer_token, timeout_s=timeout_s
            )
        ),
    )
    ws_res = runner.invoke(
        cli,
        [
            "ai",
            "send",
            "hello-ws",
            "--url",
            "ws://127.0.0.1:8000/agent/acp",
            "--token",
            "test-token-placeholder",
            "--cwd",
            str(tmp_path),
            "--timeout",
            "12",
            "--json",
        ],
    )
    assert ws_res.exit_code == 0, ws_res.output
    ws_payload = decode_json(ws_res.output.encode("utf-8"))
    assert ws_payload["sessionId"] == "sess-ws-1"
    assert ws_payload["text"] == "ws-reply"
    assert ws_calls == {
        "url": "ws://127.0.0.1:8000/agent/acp",
        "bearer_token": "test-token-placeholder",
        "timeout_s": 12.0,
        "cwd": str(tmp_path.resolve()),
        "session_id": "sess-ws-1",
        "message": "hello-ws",
    }


@pytest.mark.parametrize(
    ("args", "expected_fragment"),
    [
        (["ai", "send", "hi", "--command", "echo ok", "--url", "ws://127.0.0.1:8000/acp"], "mutually exclusive"),
        (["ai", "send", "hi", "--command", "echo ok", "--app", "pkg:app"], "mutually exclusive"),
        (["ai", "send", "hi", "--command", "echo ok", "--tenant", "acme"], "only supported for A2A"),
        (["ai", "send", "hi", "--command", "echo ok", "--context-id", "ctx-1"], "only supported for A2A"),
        (["ai", "send", "hi", "--command", "echo ok", "--skill-id", "ops"], "only supported for A2A"),
        (["ai", "send", "hi", "--url", "ws://127.0.0.1:8000/acp", "--tenant", "acme"], "only supported for A2A"),
    ],
    ids=[
        "command-and-url",
        "command-and-app",
        "command-with-tenant",
        "command-with-context-id",
        "command-with-skill-id",
        "ws-url-with-tenant",
    ],
)
def test_vtb_ai_send_acp_rejects_conflicting_and_a2a_only_flags(
    args: list[str],
    expected_fragment: str,
) -> None:
    """Vtb ai send rejects mutually exclusive target flags and A2A-only options on ACP targets."""
    runner = CliRunner()
    res = runner.invoke(cli, args)
    assert res.exit_code == 2
    assert expected_fragment in res.output


async def test_acp_stdio_bridge_drains_inflight_responses_without_close_send() -> None:
    """WebSocket-like transports lacking close_send drain pending request responses before closing."""

    class _NoHalfCloseTransport:
        def __init__(self, inner: Any) -> None:
            self._inner = inner

        async def send(self, payload: bytes) -> None:
            await self._inner.send(payload)

        async def receive(self) -> AsyncIterator[bytes]:
            async for frame in self._inner.receive():
                yield frame

        async def aclose(self) -> None:
            await self._inner.aclose()

    client_t, server_t = create_memory_acp_pair()
    ws_like = _NoHalfCloseTransport(client_t)

    async def delayed_server() -> None:
        async for raw in server_t.receive():
            req = decode_json(raw)
            await asyncio.sleep(0.05)
            await server_t.send(
                encode_json_bytes({"jsonrpc": "2.0", "id": req["id"], "result": {"protocolVersion": 1}})
            )
            break

    out = io.StringIO()
    async with asyncio.timeout(2.0):
        async with TaskGroup() as tg:
            tg.start_soon(delayed_server)
            await run_acp_stdio_bridge_async(
                url="wss://agent.example.com/acp",
                stdin=io.StringIO('{"jsonrpc":"2.0","id":42,"method":"initialize","params":{"protocolVersion":1}}\n'),
                stdout=out,
                transport=ws_like,
                drain_timeout_s=2.0,
            )

    decoded = decode_json(out.getvalue().strip().encode("utf-8"))
    assert decoded["id"] == 42
    assert decoded["result"] == {"protocolVersion": 1}


def test_prefixed_binary_stream_readinto_prefers_read1() -> None:
    """_PrefixedBinaryStream.readinto delegates to underlying.read1 to avoid blocking on pipes."""

    class _Read1Stream:
        def __init__(self, chunk: bytes) -> None:
            self._chunk = chunk
            self.read1_calls = 0
            self.read_calls = 0

        def read1(self, size: int) -> bytes:
            self.read1_calls += 1
            data, self._chunk = self._chunk[:size], self._chunk[size:]
            return data

        def read(self, _size: int) -> bytes:
            self.read_calls += 1
            raise AssertionError("read() must not be called when read1() is available")

    underlying = _Read1Stream(b"second-frame\n")
    stream = _PrefixedBinaryStream(b"first-frame\n", underlying)
    buf = bytearray(64)

    n1 = stream.readinto(buf)
    assert bytes(buf[:n1]) == b"first-frame\n"
    assert underlying.read1_calls == 0

    n2 = stream.readinto(buf)
    assert bytes(buf[:n2]) == b"second-frame\n"
    assert underlying.read1_calls == 1
    assert underlying.read_calls == 0


async def test_stdio_bounded_readline_rejects_oversized_frames(monkeypatch: pytest.MonkeyPatch) -> None:
    """StdioACPTransport, run_agent_stdio, and run_acp_stdio_bridge_async enforce bounded line reads."""
    valid_init = encode_json_bytes(
        {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": 1}}
    )
    oversized = b'{"jsonrpc":"2.0","id":9,"method":"ping","params":{"pad":"' + (b"x" * 256) + b'"}}'
    raw_bytes = oversized + b"\n" + valid_init + b"\n"

    fake_stdin = io.TextIOWrapper(io.BytesIO(raw_bytes), encoding="utf-8")
    monkeypatch.setattr(sys, "stdin", fake_stdin)

    transport = StdioACPTransport(max_message_bytes=128)
    frames = [frame async for frame in transport.receive()]
    assert len(frames) == 2
    assert len(frames[0]) > 128
    assert frames[1].strip() == valid_init

    fake_stdin_2 = io.TextIOWrapper(io.BytesIO(oversized + b"\n"), encoding="utf-8")
    monkeypatch.setattr(sys, "stdin", fake_stdin_2)
    dual_app = Vertebra(
        plugins=[
            AgentPlugin(
                AgentPluginConfig(
                    runtime=AgentRuntime(agent=Agent(name="bounded"), model_provider=_EchoProvider()),
                    acp=ACPConfig(agent_name="bounded"),
                )
            )
        ]
    )
    err_frames: list[bytes] = []

    async def capture_err(data: bytes) -> None:
        err_frames.append(data)

    assert await run_agent_stdio(dual_app, stdout=capture_err, max_message_bytes=128) == 1
    assert decode_json(err_frames[0])["error"]["code"] == -32600

    client_t, server_t = create_memory_acp_pair()
    acp_service = ACPService(
        runtime=AgentRuntime(agent=Agent(name="bounded-bridge"), model_provider=_EchoProvider()),
        config=ACPConfig(agent_name="bounded-bridge"),
    )
    bridge_out = io.StringIO()
    bridge_in = io.StringIO(raw_bytes.decode("utf-8"))
    async with TaskGroup() as tg:
        tg.start_soon(acp_service.serve_connection, server_t)
        await run_acp_stdio_bridge_async(
            url="wss://agent.example.com/acp",
            stdin=bridge_in,
            stdout=bridge_out,
            transport=client_t,
            max_message_bytes=128,
        )
    out_lines = [line for line in bridge_out.getvalue().splitlines() if line.strip()]
    assert len(out_lines) == 2
    assert decode_json(out_lines[0].encode("utf-8"))["error"]["code"] == -32600
    assert decode_json(out_lines[1].encode("utf-8"))["result"]["agentInfo"]["name"] == "bounded-bridge"


def test_vtb_run_stdio_isolates_protocol_stdout_from_stray_prints(tmp_path: Path) -> None:
    """Real vtb run APP --stdio redirects print() to stderr while keeping JSON-RPC framing clean on stdout."""
    app_file = tmp_path / "noisy_stdio_app.py"
    app_file.write_text(
        "from vertebra import Vertebra\nfrom vertebra.agent.acp import ACPConfig\nfrom vertebra.agent.agents import Agent\nfrom vertebra.agent.plugin import AgentPlugin, AgentPluginConfig\nfrom vertebra.agent.runtime import AgentRuntime, ModelDelta\nprint('stray-import-print')\nclass NoisyProvider:\n    async def stream_chat(self, *args, **kwargs):\n        print('stray-turn-print')\n        yield ModelDelta(event_type='delta', text='clean-reply')\napp = Vertebra(\n    plugins=[\n        AgentPlugin(\n            AgentPluginConfig(\n                runtime=AgentRuntime(agent=Agent(name='noisy'), model_provider=NoisyProvider()),\n                acp=ACPConfig(agent_name='noisy'),\n            )\n        )\n    ]\n)",
        encoding="utf-8",
    )
    env = dict(os.environ)
    src_py = str(Path(__file__).resolve().parents[4] / "python")
    env["PYTHONPATH"] = f"{tmp_path}{os.pathsep}{src_py}"
    init_req = (
        encode_json_bytes({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": 1}}).decode(
            "utf-8"
        )
        + "\n"
    )
    proc = subprocess.run(
        [
            sys.executable,
            "-c",
            "from vertebra.cli import cli; cli()",
            "run",
            "noisy_stdio_app:app",
            "--stdio",
        ],
        input=init_req,
        capture_output=True,
        text=True,
        env=env,
        timeout=20,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    stdout_lines = [line for line in proc.stdout.splitlines() if line.strip()]
    assert len(stdout_lines) == 1
    assert decode_json(stdout_lines[0].encode("utf-8"))["result"]["agentInfo"]["name"] == "noisy"
    assert "stray-import-print" not in proc.stdout
    assert "stray-import-print" in proc.stderr


async def test_run_acp_stdio_server_shields_cleanup_on_cancellation() -> None:
    """Cancelling run_acp_stdio_server still awaits _cleanup_connection_sessions to completion."""
    cleaned = False
    started = asyncio.Event()

    class _TrackingStdioService(ACPService):
        def build_connection(
            self,
            transport: Any,
            *,
            context: Any = None,
            initial_state: Any = None,
            on_state_change: Any = None,
        ) -> Any:
            started.set()
            return super().build_connection(
                transport,
                context=context,
                initial_state=initial_state,
                on_state_change=on_state_change,
            )

        async def _cleanup_connection_sessions(self, connection: Any) -> None:
            nonlocal cleaned
            loop = asyncio.get_running_loop()
            tick: asyncio.Future[None] = loop.create_future()
            loop.call_soon(tick.set_result, None)
            await tick
            cleaned = True
            await super()._cleanup_connection_sessions(connection)

    async def _waiting_stdin() -> AsyncIterator[bytes]:
        await asyncio.Event().wait()
        yield b""

    service = _TrackingStdioService(
        runtime=AgentRuntime(agent=Agent(name="stdio-cancel"), model_provider=_EchoProvider()),
        config=ACPConfig(agent_name="stdio-cancel"),
    )
    task = asyncio.create_task(run_acp_stdio_server(service, stdin=_waiting_stdin()))
    await asyncio.wait_for(started.wait(), timeout=2.0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert cleaned is True
