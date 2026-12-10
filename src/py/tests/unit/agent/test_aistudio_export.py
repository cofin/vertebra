"""Unit tests for Google AI Studio Build exporter (Python 3.12+ and Node 22 web runtimes)."""

from __future__ import annotations

import io
import sys
import tokenize
import zipfile
from pathlib import Path
from types import ModuleType
from typing import Any, cast

import pytest
from click.testing import CliRunner

from vertebra.agent.aistudio import (
    MAJOR_CAPABILITY_SERVER_SIDE_GEMINI_API,
    AIStudioRuntime,
    export_aistudio_app,
    synthesize_schema_mock,
)
from vertebra.agent.core.schema import Tool, ToolAnnotations, tool
from vertebra.agent.mcp.models import MCPConfig
from vertebra.agent.plugin import AgentPlugin, AgentPluginConfig
from vertebra.cli import cli
from vertebra.framework._app import Vertebra
from vertebra.utils.serializers import decode_json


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
        assert "@vertebra/client" in pkg["dependencies"]
        assert "react" in pkg["dependencies"]
        assert "tailwindcss" in pkg["devDependencies"]
        assert "vite" in pkg["devDependencies"]

        assert '@import "tailwindcss";' in files["src/index.css"]
        assert "ACPClient" in files["src/App.tsx"]
        assert "A2UISurfaceStore" in files["src/App.tsx"]
        assert "registerWebMCPTools" in files["src/App.tsx"]
        assert "@vertebra/client" in files["src/App.tsx"]

        server_ts = files["server.ts"]
        assert "@google/genai" in server_ts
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


def test_vtb_ai_export_aistudio_cli(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """vtb ai export aistudio exports via CLI with --app, positional APP, --force, and --no-mocks."""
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
            "aistudio",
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
    assert (out_dir / "app.py").is_file()

    rerun_blocked = runner.invoke(
        cli,
        [
            "ai",
            "export",
            "aistudio",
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
            "aistudio",
            f"{mod_name}:app",
            "--runtime",
            "python",
            "--out",
            str(out_dir),
            "--no-mocks",
            "--force",
        ],
    )
    assert rerun_forced.exit_code == 0, rerun_forced.output

    web_zip = tmp_path / "web_studio.zip"
    web_res = runner.invoke(
        cli,
        [
            "ai",
            "export",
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
            "aistudio",
            f"{mod_name}:app",
            "--app",
            f"{mod_name}:app",
            "--out",
            str(tmp_path / "conflict"),
        ],
    )
    assert conflict_res.exit_code == 2
