"""Unit tests for Google AI Studio Build exporter (Python 3.12+ and Node 22 web runtimes)."""

import asyncio
import contextlib
import io
import os
import re
import shutil
import socket
import subprocess
import sys
import tokenize
import zipfile
from collections.abc import AsyncIterator, Mapping, Sequence
from pathlib import Path
from types import ModuleType
from typing import Any, NamedTuple, cast

import httpx
import pytest
import uvicorn
from click.testing import CliRunner
from websockets.asyncio.client import connect
from websockets.exceptions import InvalidStatus

from vertebra import __version__
from vertebra.agent.acp.client import ACPClient
from vertebra.agent.acp.models import ACPConfig
from vertebra.agent.agents import Agent, AgentMessage
from vertebra.agent.aistudio import (
    MAJOR_CAPABILITY_SERVER_SIDE_GEMINI_API,
    AIStudioRuntime,
    export_aistudio_app,
    synthesize_schema_mock,
)
from vertebra.agent.core.schema import Tool, ToolAnnotations, tool
from vertebra.agent.mcp.models import MCPConfig
from vertebra.agent.plugin import AgentPlugin, AgentPluginConfig
from vertebra.agent.runtime import AgentRuntime, ModelDelta
from vertebra.cli import cli
from vertebra.framework.app import Vertebra
from vertebra.framework.security.websocket import (
    MemoryWebSocketConnectTokenStore,
    WebSocketConnectTokenService,
    WebSocketSecurityConfig,
)
from vertebra.utils.serializers import decode_json, encode_json

_STUDIO_ORIGIN = "https://studio.example"
_UPSTREAM_ACP_PATH = "/agent/acp"
_LISTENING_RE = re.compile(r"listening on http://0\.0\.0\.0:(\d+)")


def _upgrade_request(target: bytes) -> bytes:
    return (
        b"GET " + target + b" HTTP/1.1\r\nHost: x\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n"
        b"Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n"
    )


def _make_export_app() -> Vertebra:
    @tool(
        name="search_orders",
        description="Search customer orders by status and customer email.",
        annotations=ToolAnnotations(read_only=True, destructive=False, idempotent=True, open_world=False),
    )
    def search_orders(email: str, limit: int = 10) -> dict[str, Any]:
        return {"email": email, "limit": limit}

    recursive_schema: dict[str, Any] = {
        "type": "object",
        "$defs": {
            "CategoryNode": {
                "type": "object",
                "properties": {
                    "id": {"type": "string", "format": "uuid"},
                    "label": {"type": "string"},
                    "children": {"type": "array", "items": {"$ref": "#/$defs/CategoryNode"}},
                    "parent": {"anyOf": [{"$ref": "#/$defs/CategoryNode"}, {"type": "null"}]},
                },
                "required": ["id", "label"],
            }
        },
        "properties": {
            "root": {"$ref": "#/$defs/CategoryNode"},
            "status": {"type": "string", "enum": ["active", "archived"]},
        },
        "required": ["root"],
    }
    tree_tool = Tool(
        lambda root, status="active": {"root": root, "status": status},
        name="inspect_tree",
        description="Inspect a recursive category tree.",
        input_schema=recursive_schema,
        output_schema={
            "type": "object",
            "properties": {"count": {"type": "integer", "minimum": 1}, "ok": {"type": "boolean"}},
            "required": ["count", "ok"],
        },
        annotations=ToolAnnotations(read_only=True, destructive=False, idempotent=True, open_world=False),
    )

    plugin = AgentPlugin(
        AgentPluginConfig(mcp=MCPConfig(server_name="orders-agent", server_version="2.0.0")),
        tools=[search_orders, tree_tool],
    )
    return Vertebra(plugins=[plugin])


def _read_bundle_files(path: Path, *, is_zip: bool) -> dict[str, str]:
    if is_zip:
        with zipfile.ZipFile(path, "r") as archive:
            return {name: archive.read(name).decode("utf-8") for name in archive.namelist()}
    return {
        file_path.relative_to(path).as_posix(): file_path.read_text(encoding="utf-8")
        for file_path in path.rglob("*")
        if file_path.is_file()
    }


@pytest.mark.parametrize(
    ("schema", "expected"),
    [
        pytest.param({"type": "string"}, "example", id="string"),
        pytest.param({"type": "string", "format": "email"}, "user@example.com", id="email-format"),
        pytest.param({"type": "string", "format": "date-time"}, "2026-01-01T00:00:00Z", id="datetime-format"),
        pytest.param({"type": "string", "format": "uri"}, "https://example.com", id="uri-format"),
        pytest.param({"type": "integer", "minimum": 5}, 5, id="integer-min"),
        pytest.param({"type": "number", "minimum": 2.5}, 2.5, id="number-min"),
        pytest.param({"type": "boolean"}, True, id="boolean"),
        pytest.param({"type": "null"}, None, id="null"),
        pytest.param({"const": "fixed-token"}, "fixed-token", id="const"),
        pytest.param({"type": "string", "enum": ["pending", "paid"]}, "pending", id="enum"),
        pytest.param(
            {"anyOf": [{"type": "null"}, {"type": "string", "format": "uuid"}]},
            "00000000-0000-4000-8000-000000000000",
            id="anyof-prefers-non-null",
        ),
        pytest.param(
            {"oneOf": [{"type": "integer", "minimum": 3}, {"type": "string"}]},
            3,
            id="oneof",
        ),
        pytest.param(
            {
                "allOf": [
                    {"type": "object", "properties": {"id": {"type": "string"}}},
                    {"type": "object", "properties": {"active": {"type": "boolean"}}},
                ]
            },
            {"id": "example", "active": True},
            id="allof-merge",
        ),
        pytest.param(
            {"type": "array", "prefixItems": [{"type": "string"}, {"type": "integer"}]},
            ["example", 1],
            id="prefix-items-tuple",
        ),
    ],
)
def test_synthesize_schema_mock_primitives_and_combinators(schema: dict[str, Any], expected: Any) -> None:
    """synthesize_schema_mock produces deterministic values for JSON Schema types and combinators."""
    assert synthesize_schema_mock(schema) == expected


def test_synthesize_schema_mock_handles_direct_and_mutual_recursive_refs() -> None:
    """synthesize_schema_mock terminates cleanly on direct and mutually recursive $ref graphs."""
    direct_cycle = {
        "type": "object",
        "$defs": {
            "Node": {
                "type": "object",
                "properties": {
                    "name": {"type": "string"},
                    "children": {"type": "array", "items": {"$ref": "#/$defs/Node"}},
                    "parent": {"anyOf": [{"$ref": "#/$defs/Node"}, {"type": "null"}]},
                },
            }
        },
        "properties": {"root": {"$ref": "#/$defs/Node"}},
    }
    direct_mock = synthesize_schema_mock(direct_cycle)
    assert direct_mock == {"root": {"name": "example", "children": [], "parent": None}}

    mutual_cycle = {
        "$defs": {
            "Alpha": {"type": "object", "properties": {"beta": {"$ref": "#/$defs/Beta"}}},
            "Beta": {"type": "object", "properties": {"alpha": {"$ref": "#/$defs/Alpha"}}},
        },
        "$ref": "#/$defs/Alpha",
    }
    mutual_mock = synthesize_schema_mock(mutual_cycle)
    assert isinstance(mutual_mock, dict)
    assert "beta" in mutual_mock


@pytest.mark.parametrize("runtime", ["python", "web"])
@pytest.mark.parametrize("as_zip", [False, True], ids=["dir", "zip"])
def test_export_aistudio_app_directory_and_zip_both_runtimes(
    tmp_path: Path,
    runtime: AIStudioRuntime,
    as_zip: bool,
) -> None:
    """export_aistudio_app emits valid directory and .zip workspaces for python and web runtimes."""
    app = _make_export_app()
    target = tmp_path / (f"bundle_{runtime}.zip" if as_zip else f"bundle_{runtime}")
    result = export_aistudio_app(
        app,
        target,
        runtime=runtime,
        include_mocks=True,
        app_name="Orders Studio",
        description="Orders assistant for AI Studio Build.",
    )
    assert result.runtime == runtime
    assert result.format == ("zip" if as_zip else "directory")
    assert result.tool_count == 2
    assert result.include_mocks is True
    assert target.exists()

    files = _read_bundle_files(target, is_zip=as_zip)
    assert set(files.keys()) == set(result.files)

    metadata = decode_json(files["metadata.json"])
    assert metadata["name"] == "Orders Studio"
    assert metadata["description"] == "Orders assistant for AI Studio Build."
    assert metadata["requestFramePermissions"] == []
    assert MAJOR_CAPABILITY_SERVER_SIDE_GEMINI_API in metadata["majorCapabilities"]

    env_lines = [line for line in files[".env.example"].splitlines() if line.strip()]
    assert "GEMINI_API_KEY=" in env_lines
    assert all(line.endswith("=") for line in env_lines)

    for rel_path, content in files.items():
        lowered = content.lower()
        assert "enter your gemini api key" not in lowered, rel_path
        assert 'name="gemini_api_key"' not in lowered, rel_path

    if runtime == "python":
        assert "package.json" not in files
        assert "app.py" in files
        assert "requirements.txt" in files
        assert "static/index.html" in files
        assert "mocks/tools.json" in files

        app_source = files["app.py"]
        compile(app_source, "app.py", "exec")
        comments = [
            tok for tok in tokenize.generate_tokens(io.StringIO(app_source).readline) if tok.type == tokenize.COMMENT
        ]
        assert comments == []
        assert "GoogleGenAIProvider" in app_source
        assert "GEMINI_API_KEY" in app_source
        assert "0.0.0.0" in app_source
        assert "3000" in app_source

        mocks = decode_json(files["mocks/tools.json"])
        tool_names = [entry["name"] for entry in mocks["tools"]]
        assert tool_names == ["inspect_tree", "search_orders"]
    else:
        assert "package.json" in files
        assert "server.ts" in files
        assert "vite.config.ts" in files
        assert "index.html" in files
        assert "src/main.tsx" in files
        assert "src/App.tsx" in files
        assert "src/index.css" in files
        assert "src/mocks/tools.json" in files

        pkg = decode_json(files["package.json"])
        assert pkg["engines"]["node"] == ">=22.0.0"
        assert "@google/genai" in pkg["dependencies"]
        assert pkg["dependencies"]["@vertebra/client"] == f"^{__version__}"
        assert "react" in pkg["dependencies"]
        assert "tailwindcss" in pkg["devDependencies"]
        assert "vite" in pkg["devDependencies"]

        assert '@import "tailwindcss";' in files["src/index.css"]
        assert "ACPClient" in files["src/App.tsx"]
        assert "A2UISurfaceStore" in files["src/App.tsx"]
        assert "registerWebMCPTools" in files["src/App.tsx"]
        assert "@vertebra/client" in files["src/App.tsx"]
        assert 'mcpEndpoint: "/api/mcp"' in files["src/App.tsx"]

        server_ts = files["server.ts"]
        assert "mcp_server" in server_ts
        assert "/api/chat" in server_ts
        assert "/api/mcp" in server_ts
        assert "/api/acp" in server_ts
        assert "0.0.0.0" in server_ts
        assert "3000" in server_ts
        assert "GEMINI_API_KEY" in server_ts

        mocks = decode_json(files["src/mocks/tools.json"])
        by_name = {entry["name"]: entry for entry in mocks["tools"]}
        assert by_name["inspect_tree"]["mockInput"]["root"]["children"] == []
        assert by_name["inspect_tree"]["mockOutput"] == {"count": 1, "ok": True}


@pytest.mark.parametrize("as_zip", [False, True], ids=["non-empty-dir", "existing-zip"])
def test_export_aistudio_app_overwrite_guard_and_force(tmp_path: Path, as_zip: bool) -> None:
    """export_aistudio_app rejects existing non-empty directories and archives unless force=True."""
    app = _make_export_app()
    if as_zip:
        target = tmp_path / "existing.zip"
        target.write_bytes(b"placeholder")
    else:
        target = tmp_path / "existing_dir"
        target.mkdir()
        (target / "keep.txt").write_text("existing", encoding="utf-8")

    with pytest.raises(FileExistsError):
        export_aistudio_app(app, target, runtime="python", force=False)

    res = export_aistudio_app(app, target, runtime="python", force=True, include_mocks=False)
    assert res.include_mocks is False
    assert "mocks/tools.json" not in res.files


def test_export_aistudio_app_rejects_invalid_runtime(tmp_path: Path) -> None:
    """export_aistudio_app raises ValueError for unsupported runtime values."""
    with pytest.raises(ValueError, match="Unsupported AI Studio runtime"):
        export_aistudio_app(_make_export_app(), tmp_path / "out", runtime=cast("Any", "ruby"))


def test_vtb_ai_export_cli(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Vtb ai export exports via CLI with default and explicit --target aistudio, --app, positional APP, --force, and --no-mocks."""
    app = _make_export_app()
    mod_name = "vertebra_test_aistudio_export_cli_mod"
    fake_mod = ModuleType(mod_name)
    fake_mod.__dict__["app"] = app
    monkeypatch.setitem(sys.modules, mod_name, fake_mod)

    runner = CliRunner()
    help_res = runner.invoke(cli, ["ai", "--help"])
    assert help_res.exit_code == 0, help_res.output
    assert "export" in help_res.output

    out_dir = tmp_path / "py_out"
    py_res = runner.invoke(
        cli,
        [
            "ai",
            "export",
            "--app",
            f"{mod_name}:app",
            "--runtime",
            "python",
            "--out",
            str(out_dir),
            "--name",
            "CLI Python Studio",
            "--json",
        ],
    )
    assert py_res.exit_code == 0, py_res.output
    py_summary = decode_json(py_res.output)
    assert py_summary["runtime"] == "python"
    assert py_summary["format"] == "directory"
    assert py_summary["app_name"] == "CLI Python Studio"
    assert py_summary["include_mocks"] is True
    assert (out_dir / "app.py").is_file()

    rerun_blocked = runner.invoke(
        cli,
        [
            "ai",
            "export",
            "--app",
            f"{mod_name}:app",
            "--runtime",
            "python",
            "--out",
            str(out_dir),
        ],
    )
    assert rerun_blocked.exit_code != 0
    assert "not empty" in rerun_blocked.output

    rerun_forced = runner.invoke(
        cli,
        [
            "ai",
            "export",
            f"{mod_name}:app",
            "--runtime",
            "python",
            "--out",
            str(out_dir),
            "--no-mocks",
            "--force",
            "--json",
        ],
    )
    assert rerun_forced.exit_code == 0, rerun_forced.output
    forced_summary = decode_json(rerun_forced.output)
    assert forced_summary["include_mocks"] is False
    assert "mocks/tools.json" not in forced_summary["files"]

    web_zip = tmp_path / "web_studio.zip"
    web_res = runner.invoke(
        cli,
        [
            "ai",
            "export",
            "--target",
            "aistudio",
            "--app",
            f"{mod_name}:app",
            "--runtime",
            "web",
            "--out",
            str(web_zip),
            "--json",
        ],
    )
    assert web_res.exit_code == 0, web_res.output
    web_summary = decode_json(web_res.output)
    assert web_summary["runtime"] == "web"
    assert web_summary["format"] == "zip"
    assert web_zip.is_file()

    conflict_res = runner.invoke(
        cli,
        [
            "ai",
            "export",
            f"{mod_name}:app",
            "--app",
            f"{mod_name}:app",
            "--out",
            str(tmp_path / "conflict"),
        ],
    )
    assert conflict_res.exit_code == 2

    bad_target_res = runner.invoke(
        cli,
        [
            "ai",
            "export",
            "--target",
            "unknown",
            "--app",
            f"{mod_name}:app",
            "--out",
            str(tmp_path / "bad_target"),
        ],
    )
    assert bad_target_res.exit_code == 2


class _RelayUpstream(NamedTuple):
    acp: ACPConfig
    bundle: Path
    port: int
    seen: list[dict[str, str]]


@pytest.fixture(scope="module")
def node() -> list[str]:
    """Return the Node command that runs server.ts, skipping when Node 22.6+ TypeScript support is missing."""
    command = _node_command()
    if command is None:
        pytest.skip("Node 22.6 or later with TypeScript strip-types support is required to run the generated server.ts")
    return command


@pytest.fixture
def web_bundle(tmp_path: Path) -> Path:
    """Export a web bundle for an ACP app without serving an upstream."""
    return _export_web_bundle(_make_acp_plugin(ACPConfig(path=_UPSTREAM_ACP_PATH)), tmp_path)


@pytest.fixture
async def relay_upstream(request: pytest.FixtureRequest, tmp_path: Path) -> AsyncIterator[_RelayUpstream]:
    """Export a web bundle for an ACP app and serve its ACPMount as the relay upstream."""
    acp: ACPConfig = getattr(request, "param", ACPConfig(path=_UPSTREAM_ACP_PATH, allowed_origins=(_STUDIO_ORIGIN,)))
    plugin = _make_acp_plugin(acp)
    assert plugin.acp_mount is not None
    bundle = _export_web_bundle(plugin, tmp_path)
    seen: list[dict[str, str]] = []
    async with _serve_asgi(_relay_upstream_app(_UPSTREAM_ACP_PATH, plugin.acp_mount, seen)) as port:
        yield _RelayUpstream(acp=acp, bundle=bundle, port=port, seen=seen)


async def test_web_server_relays_acp_websocket_to_vertebra_url(node: list[str], relay_upstream: _RelayUpstream) -> None:
    """The relay tunnels /api/acp to the source ACP path, forwards the browser Origin, and passes refusals through."""
    browser_headers = {
        "Origin": _STUDIO_ORIGIN,
        "Cookie": "session=secret",
        "User-Agent": "studio-browser/1.0",
        "Sec-WebSocket-Protocol": "acp.v1",
    }
    env = {"VERTEBRA_URL": f"http://127.0.0.1:{relay_upstream.port}"}
    async with _run_generated_server(node, relay_upstream.bundle, env) as port:
        async with ACPClient.from_websocket(
            f"ws://127.0.0.1:{port}/api/acp", headers=browser_headers, timeout_s=10.0
        ) as client:
            result = await client.initialize()
        refused = await _handshake_status(f"ws://127.0.0.1:{port}/api/acp", origin="https://evil.example")
    assert result["protocolVersion"] == 1
    assert refused == 403
    relayed = relay_upstream.seen[0]
    assert "cookie" not in relayed
    assert relayed["origin"] == _STUDIO_ORIGIN
    assert relayed["user-agent"] == "studio-browser/1.0"
    assert relayed["sec-websocket-protocol"] == "acp.v1"


async def test_web_server_acp_relay_without_vertebra_url_rejects_upgrade_and_serves_mock(
    node: list[str], web_bundle: Path
) -> None:
    """Without VERTEBRA_URL the relay answers the upgrade with 503 and /api/acp HTTP requests keep the mock payload."""
    async with _run_generated_server(node, web_bundle, {}) as port:
        assert await _handshake_status(f"ws://127.0.0.1:{port}/api/acp", origin=_STUDIO_ORIGIN) == 503
        async with httpx.AsyncClient(trust_env=False) as http:
            response = await http.get(f"http://127.0.0.1:{port}/api/acp")
    assert response.status_code == 200
    assert response.json()["status"] == "mock"


@pytest.mark.parametrize(
    "relay_upstream",
    [
        pytest.param(
            ACPConfig(
                path=_UPSTREAM_ACP_PATH,
                ws_security=WebSocketSecurityConfig(
                    allowed_origins=(_STUDIO_ORIGIN,),
                    connect_token_store=MemoryWebSocketConnectTokenStore(),
                ),
            ),
            id="ws-security",
        )
    ],
    indirect=True,
)
async def test_web_server_acp_relay_forwards_query_connect_token_to_ws_security_upstream(
    node: list[str], relay_upstream: _RelayUpstream
) -> None:
    """The relay forwards the query string so a ws_security upstream validates the origin-bound connect token."""
    assert relay_upstream.acp.ws_security is not None
    issued = await WebSocketConnectTokenService(relay_upstream.acp.ws_security).issue(
        subject_id="alice", route_name="acp", origin=_STUDIO_ORIGIN
    )
    env = {"VERTEBRA_URL": f"http://127.0.0.1:{relay_upstream.port}"}
    async with (
        _run_generated_server(node, relay_upstream.bundle, env) as port,
        connect(
            f"ws://127.0.0.1:{port}/api/acp?connect_token={issued.token}", origin=cast("Any", _STUDIO_ORIGIN)
        ) as websocket,
    ):
        await websocket.send(
            encode_json({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": 1}})
        )
        reply = decode_json(await asyncio.wait_for(websocket.recv(), timeout=10.0))
    assert reply["result"]["protocolVersion"] == 1


@pytest.mark.parametrize(
    "vertebra_url",
    [
        pytest.param("ftp://x", id="non-http-scheme"),
        pytest.param("http://127.0.0.1:{upstream_port}?debug=1", id="query-string"),
    ],
)
async def test_web_server_acp_relay_rejects_invalid_vertebra_url(
    node: list[str], relay_upstream: _RelayUpstream, vertebra_url: str
) -> None:
    """A VERTEBRA_URL that is not a plain http(s) base URL fails the handshake with 502, even with a live upstream."""
    env = {"VERTEBRA_URL": vertebra_url.format(upstream_port=relay_upstream.port)}
    async with _run_generated_server(node, relay_upstream.bundle, env) as port:
        assert await _handshake_status(f"ws://127.0.0.1:{port}/api/acp", origin=_STUDIO_ORIGIN) == 502


async def test_web_server_acp_relay_reports_unreachable_upstream(node: list[str], web_bundle: Path) -> None:
    """An unreachable VERTEBRA_URL fails the handshake with 502."""
    closed_port = _free_port()
    async with _run_generated_server(node, web_bundle, {"VERTEBRA_URL": f"http://127.0.0.1:{closed_port}"}) as port:
        assert await _handshake_status(f"ws://127.0.0.1:{port}/api/acp", origin=_STUDIO_ORIGIN) == 502


async def test_web_server_rejects_upgrade_on_unknown_path(node: list[str], web_bundle: Path) -> None:
    """WebSocket upgrades on paths other than /api/acp fail with 404."""
    async with _run_generated_server(node, web_bundle, {}) as port:
        assert await _handshake_status(f"ws://127.0.0.1:{port}/api/other", origin=_STUDIO_ORIGIN) == 404


async def test_web_server_acp_relay_closes_upstream_when_client_leaves_before_101(
    node: list[str], web_bundle: Path
) -> None:
    """A client that disconnects before the upstream answers closes the pending upstream request."""
    request_seen = asyncio.Event()
    upstream_eof = asyncio.Event()

    async def silent_upstream(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await reader.readuntil(b"\r\n\r\n")
        request_seen.set()
        await reader.read()
        upstream_eof.set()
        writer.close()

    upstream = await asyncio.start_server(silent_upstream, "127.0.0.1", 0)
    upstream_port = upstream.sockets[0].getsockname()[1]
    async with (
        upstream,
        _run_generated_server(node, web_bundle, {"VERTEBRA_URL": f"http://127.0.0.1:{upstream_port}"}) as port,
    ):
        _, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.write(_upgrade_request(b"/api/acp"))
        await writer.drain()
        await asyncio.wait_for(request_seen.wait(), timeout=5.0)
        writer.close()
        await writer.wait_closed()
        await asyncio.wait_for(upstream_eof.wait(), timeout=2.0)


async def test_web_server_proxies_mcp_session_headers_and_streams_body(node: list[str], tmp_path: Path) -> None:
    """POST /api/mcp forwards session headers both ways, drops cookies, and streams the upstream SSE body."""
    bundle = tmp_path / "web_bundle"
    export_aistudio_app(_make_export_app(), bundle, runtime="web")
    seen: list[dict[str, str]] = []

    async def upstream(scope: dict[str, Any], receive: Any, send: Any) -> None:
        more_body = True
        while more_body:
            more_body = bool((await receive()).get("more_body", False))
        if scope["path"] != "/mcp" or scope["method"] != "POST":
            await send({"type": "http.response.start", "status": 404, "headers": []})
            await send({"type": "http.response.body", "body": b""})
            return
        seen.append(_headers(scope))
        await send(
            {
                "type": "http.response.start",
                "status": 200,
                "headers": [(b"content-type", b"text/event-stream"), (b"mcp-session-id", b"s-1")],
            }
        )
        await send({"type": "http.response.body", "body": b"event: message\ndata: one\n\n", "more_body": True})
        await send({"type": "http.response.body", "body": b"event: message\ndata: two\n\n"})

    async with (
        _serve_asgi(upstream) as upstream_port,
        _run_generated_server(node, bundle, {"VERTEBRA_URL": f"http://127.0.0.1:{upstream_port}"}) as port,
        httpx.AsyncClient(trust_env=False) as http,
    ):
        response = await http.post(
            f"http://127.0.0.1:{port}/api/mcp",
            content=encode_json({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}),
            headers={
                "content-type": "application/json",
                "accept": "application/json, text/event-stream",
                "mcp-session-id": "s-0",
                "cookie": "session=secret",
            },
        )
    assert response.status_code == 200
    assert response.headers["mcp-session-id"] == "s-1"
    assert response.headers["content-type"].startswith("text/event-stream")
    assert response.text == "event: message\ndata: one\n\nevent: message\ndata: two\n\n"
    assert len(seen) == 1
    assert seen[0]["mcp-session-id"] == "s-0"
    assert "cookie" not in seen[0]


@pytest.mark.parametrize(
    "request_head",
    [
        pytest.param(_upgrade_request(b"http://[/api/acp"), id="upgrade"),
        pytest.param(b"GET http://[/x HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n", id="plain"),
    ],
)
async def test_web_server_answers_malformed_request_target_with_400(
    node: list[str], web_bundle: Path, request_head: bytes
) -> None:
    """A request target that is not a parseable URL gets 400 and the server keeps serving."""
    async with _run_generated_server(node, web_bundle, {}) as port:
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        try:
            writer.write(request_head)
            await writer.drain()
            status_line = await asyncio.wait_for(reader.readline(), timeout=10.0)
        finally:
            writer.close()
            await writer.wait_closed()
        async with httpx.AsyncClient(trust_env=False) as http:
            health = await http.get(f"http://127.0.0.1:{port}/api/health")
    assert status_line.split(b" ", 2)[1] == b"400"
    assert health.status_code == 200


class _StaticProvider:
    """Model provider that answers every turn with one fixed delta."""

    async def stream_chat(
        self,
        messages: Sequence[AgentMessage],
        tools: Sequence[Tool],
        system_instruction: str,
        *,
        context: Any = None,
    ) -> AsyncIterator[ModelDelta]:
        _ = (messages, tools, system_instruction, context)
        yield ModelDelta(event_type="delta", text="ok")


def _make_acp_plugin(acp: ACPConfig) -> AgentPlugin:
    return AgentPlugin(
        AgentPluginConfig(
            runtime=AgentRuntime(agent=Agent(name="relay-agent"), model_provider=_StaticProvider()),
            acp=acp,
        )
    )


def _export_web_bundle(plugin: AgentPlugin, tmp_path: Path) -> Path:
    bundle = tmp_path / "web_bundle"
    export_aistudio_app(Vertebra(plugins=[plugin]), bundle, runtime="web", app_name="Relay Studio")
    return bundle


def _node_command() -> list[str] | None:
    """Start Node directly so teardown signals the server even when PATH points to a shim."""
    node = shutil.which("node")
    if node is None:
        return None
    completed = subprocess.run(
        [node, "-p", r'process.version + "\n" + process.execPath'],
        capture_output=True,
        text=True,
        check=False,
        timeout=10,
    )
    version_text, _, executable = completed.stdout.strip().partition("\n")
    match = re.fullmatch(r"v(\d+)\.(\d+)\.\d+", version_text)
    if completed.returncode or match is None or not executable:
        return None
    version = (int(match.group(1)), int(match.group(2)))
    if version < (22, 6):
        return None
    candidates: tuple[list[str], ...] = (
        ([executable], [executable, "--experimental-strip-types"])
        if version >= (23, 6)
        else ([executable, "--experimental-strip-types"],)
    )
    for candidate in candidates:
        probe = subprocess.run(
            [*candidate, "-e", "const value: number = 1; void value;"],
            capture_output=True,
            text=True,
            check=False,
            timeout=10,
        )
        if probe.returncode == 0:
            return candidate
    return None


def _free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return int(probe.getsockname()[1])


def _headers(scope: Mapping[str, Any]) -> dict[str, str]:
    return {name.decode("latin1"): value.decode("latin1") for name, value in scope["headers"]}


async def _handshake_status(url: str, *, origin: str) -> int:
    with pytest.raises(InvalidStatus) as refused:
        async with connect(url, origin=cast("Any", origin), open_timeout=10.0):
            pass
    return refused.value.response.status_code


async def _drain(stream: asyncio.StreamReader) -> None:
    while await stream.read(65_536):
        pass


@contextlib.asynccontextmanager
async def _serve_asgi(app: Any) -> AsyncIterator[int]:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = int(listener.getsockname()[1])
        server = uvicorn.Server(uvicorn.Config(app, lifespan="off", log_level="error"))
        serving = asyncio.create_task(server.serve(sockets=[listener]))
        try:
            async with asyncio.timeout(10.0):
                while not server.started and not serving.done():
                    await asyncio.sleep(0.01)
            if serving.done():
                await serving
                pytest.fail("uvicorn stopped before it started serving")
            yield port
        finally:
            server.should_exit = True
            try:
                async with asyncio.timeout(5.0):
                    await asyncio.shield(serving)
            except TimeoutError:
                server.force_exit = True
                await serving


@contextlib.asynccontextmanager
async def _run_generated_server(command: list[str], bundle_dir: Path, env: Mapping[str, str]) -> AsyncIterator[int]:
    inherited = {key: value for key, value in os.environ.items() if key not in {"VERTEBRA_URL", "GEMINI_API_KEY"}}
    process = await asyncio.create_subprocess_exec(
        *command,
        "server.ts",
        cwd=bundle_dir,
        env={**inherited, "NODE_ENV": "production", "PORT": "0", **env},
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
    )
    stdout = process.stdout
    assert stdout is not None
    output: list[str] = []
    listening: re.Match[str] | None = None
    drain: asyncio.Task[None] | None = None
    try:
        async with asyncio.timeout(15.0):
            while listening is None:
                line = (await stdout.readline()).decode("utf-8", "replace")
                if not line:
                    pytest.fail(f"server.ts exited before listening:\n{''.join(output)}")
                output.append(line)
                listening = _LISTENING_RE.search(line)
        drain = asyncio.create_task(_drain(stdout))
        yield int(listening.group(1))
    finally:
        if process.returncode is None:
            process.terminate()
        try:
            async with asyncio.timeout(5.0):
                await process.wait()
        except TimeoutError:
            process.kill()
            await process.wait()
        async with asyncio.timeout(5.0):
            if drain is None:
                await _drain(stdout)
            else:
                await drain


def _relay_upstream_app(acp_path: str, mount: Any, seen: list[dict[str, str]]) -> Any:
    async def app(scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] == "websocket":
            seen.append(_headers(scope))
        if scope["path"] == acp_path:
            await mount(scope, receive, send)
            return
        if scope["type"] == "websocket":
            await receive()
            await send({"type": "websocket.close", "code": 4404})
            return
        await send({"type": "http.response.start", "status": 404, "headers": [(b"content-type", b"text/plain")]})
        await send({"type": "http.response.body", "body": b"not found"})

    return app


def test_aistudio_web_export_serve_static_enforces_dist_dir_containment(tmp_path: Path) -> None:
    """Exported server.ts serveStatic enforces resolve/relative containment against DIST_DIR and returns 403 on traversal."""
    bundle_dir = tmp_path / "web_static_check"
    export_aistudio_app(Vertebra(), bundle_dir, runtime="web", app_name="Containment Check")
    server_ts = (bundle_dir / "server.ts").read_text(encoding="utf-8")

    assert 'import { existsSync, readFileSync, realpathSync, statSync } from "node:fs";' in server_ts
    assert 'import { extname, isAbsolute, join, relative, resolve, sep } from "node:path";' in server_ts
    assert 'const candidate = resolve(DIST_DIR, safePath.replace(/^\\/+/, ""));' in server_ts
    assert "const rel = relative(DIST_DIR, candidate);" in server_ts
    assert 'if (rel === ".." || rel.startsWith(".." + sep) || isAbsolute(rel))' in server_ts
    assert 'if (decodedPath.includes("\\0"))' in server_ts
    assert "statSync(realEntry).isFile()" in server_ts
    assert "res.writeHead(403," in server_ts
    assert server_ts.index("const rel = relative(DIST_DIR, candidate);") < server_ts.index("existsSync(candidate)")


def test_aistudio_web_export_serve_static_runtime_containment(tmp_path: Path, node: list[str]) -> None:
    """Exported server.ts serveStatic blocks traversal and NUL bytes at runtime under Node."""
    bundle_dir = _prepare_serve_static_bundle(tmp_path / "web_static_runtime_check")
    outcomes = _run_serve_static_probes(
        bundle_dir,
        node,
        ("/../secret.txt", "/%2e%2e/secret.txt", "/", "/index.html%00.js", "/..foo.js", "/subdir"),
    )
    assert outcomes[0]["status"] == 403
    assert "top-secret" not in outcomes[0]["body"]
    assert outcomes[1]["status"] == 403
    assert "top-secret" not in outcomes[1]["body"]
    assert outcomes[2] == {"status": 200, "body": "<h1>ok</h1>"}
    assert outcomes[3]["status"] == 400
    assert outcomes[4] == {"status": 200, "body": "export const ok = 1;"}
    assert outcomes[5] == {"status": 200, "body": "<h1>ok</h1>"}


def test_aistudio_web_export_serve_static_runtime_symlink_escape(tmp_path: Path, node: list[str]) -> None:
    """Exported server.ts serveStatic blocks symlinks escaping dist at runtime under Node."""
    bundle_dir = _prepare_serve_static_bundle(tmp_path / "web_static_symlink_check")
    try:
        (bundle_dir / "dist" / "leak.txt").symlink_to(bundle_dir / "secret.txt")
    except OSError as exc:
        pytest.skip(f"symlink creation unavailable: {exc}")
    outcomes = _run_serve_static_probes(bundle_dir, node, ("/leak.txt",))
    assert outcomes[0]["status"] == 403
    assert "top-secret" not in outcomes[0]["body"]


def _prepare_serve_static_bundle(bundle_dir: Path) -> Path:
    """Export a web AI Studio bundle populated with static containment fixtures."""
    export_aistudio_app(Vertebra(), bundle_dir, runtime="web", app_name="Containment Check")
    (bundle_dir / "dist").mkdir(parents=True, exist_ok=True)
    (bundle_dir / "dist" / "index.html").write_text("<h1>ok</h1>", encoding="utf-8")
    (bundle_dir / "dist" / "..foo.js").write_text("export const ok = 1;", encoding="utf-8")
    (bundle_dir / "dist" / "subdir").mkdir()
    (bundle_dir / "secret.txt").write_text("top-secret", encoding="utf-8")
    return bundle_dir


def _run_serve_static_probes(bundle_dir: Path, node: list[str], paths: Sequence[str]) -> list[dict[str, Any]]:
    """Execute the exported serveStatic function under Node for each requested path."""
    server_ts = (bundle_dir / "server.ts").read_text(encoding="utf-8")
    start_idx = server_ts.index("function serveStatic(")
    end_idx = server_ts.index("\nasync function start()", start_idx)
    serve_static_fn = server_ts[start_idx:end_idx]
    probes = ", ".join(f"probe({path!r})" for path in paths)
    harness = (
        'import { existsSync, readFileSync, realpathSync, statSync } from "node:fs";\n'
        'import { extname, isAbsolute, join, relative, resolve, sep } from "node:path";\n'
        'import type { ServerResponse } from "node:http";\n'
        f"const DIST_DIR = resolve({str(bundle_dir / 'dist')!r});\n"
        f"{serve_static_fn}\n"
        "function probe(path: string): { status: number; body: string } {\n"
        "  let status = 0;\n"
        '  let body = "";\n'
        "  const res = {\n"
        "    writeHead(code: number) { status = code; },\n"
        "    end(chunk: string | Buffer) { body = String(chunk); },\n"
        "  } as unknown as ServerResponse;\n"
        "  serveStatic(path, res);\n"
        "  return { status, body };\n"
        "}\n"
        f"const results = [{probes}];\n"
        "console.log(JSON.stringify(results));\n"
    )
    harness_path = bundle_dir / "_probe_static.ts"
    harness_path.write_text(harness, encoding="utf-8")
    completed = subprocess.run(
        [*node, str(harness_path)],
        capture_output=True,
        text=True,
        check=False,
        timeout=10,
    )
    assert completed.returncode == 0, completed.stderr
    return cast("list[dict[str, Any]]", decode_json(completed.stdout.encode("utf-8")))
