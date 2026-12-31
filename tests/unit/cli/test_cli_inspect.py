"""Unit tests for ``vtb info``, ``vtb routes``, ``vtb schema``, and single entry-point discovery."""

import importlib.metadata
import json
import sys
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any

import click
import pytest
from click.testing import CliRunner

import vertebra
from vertebra import Vertebra, WebSocket, get, post, websocket
from vertebra.agent import mcp as vertebra_mcp
from vertebra.agent.core.schema import tool as mcp_tool
from vertebra.agent.mcp.models import MCPConfig
from vertebra.agent.mcp.skills import SkillZipExportEntry, SkillZipExportResult, export_skill_zips
from vertebra.agent.plugin import AgentPlugin, AgentPluginConfig
from vertebra.cli import _build_cli, cli
from vertebra.cli import inspect_cmd as inspect_cmd_module
from vertebra.cli.errors import EXIT_CONFIG_ERROR
from vertebra.framework.asyncapi import AsyncAPIConfig, AsyncAPIPlugin, AsyncAPISpecBuilder, AsyncChannelDef
from vertebra.framework.openapi import OpenAPIConfig, OpenAPIPlugin
from vertebra.framework.plugins import CLIPlugin, InitPlugin
from vertebra.framework.routing.router import http_query


class _SampleCLIInitPlugin(InitPlugin, CLIPlugin):
    """Test plugin implementing both InitPlugin and CLIPlugin protocols."""

    def on_cli_init(self, cli_group: click.Group) -> None:
        _ = cli_group


def _register_module_app(
    monkeypatch: pytest.MonkeyPatch,
    module_name: str,
    app_obj: Any,
    *,
    attr: str = "app",
) -> str:
    """Register an in-memory module exposing ``app_obj`` and return its ``module:attr`` path."""
    mod = ModuleType(module_name)
    setattr(mod, attr, app_obj)
    monkeypatch.setitem(sys.modules, module_name, mod)
    return f"{module_name}:{attr}"


def _build_sample_app(*, with_openapi: bool = True, with_asyncapi: bool = True, debug: bool = False) -> Vertebra:
    """Build a native Vertebra application with mixed routes, tags, and plugins."""

    @get("/users", tags=("users",))
    def list_users() -> dict[str, list[str]]:
        """List all users."""
        return {"users": []}

    @post("/users", tags=("users",))
    def create_user() -> dict[str, str]:
        """Create a user."""
        return {"status": "created"}

    @get("/health", tags=("ops",))
    def health() -> dict[str, str]:
        """Health check."""
        return {"status": "ok"}

    plugins: list[Any] = [_SampleCLIInitPlugin()]
    if with_openapi:
        plugins.append(OpenAPIPlugin(OpenAPIConfig(title="Inspect Test API", version="1.2.3")))
    if with_asyncapi:
        plugins.append(
            AsyncAPIPlugin(
                AsyncAPIConfig(title="Inspect Realtime API", version="1.2.3"),
                channels={
                    "notifications": AsyncChannelDef(
                        address="/ws/notifications",
                        protocol="ws",
                        description="Live user notifications",
                    ),
                },
            )
        )

    return Vertebra(
        route_handlers=[create_user, list_users, health],
        plugins=plugins,
        debug=debug,
    )


@pytest.fixture
def runner() -> CliRunner:
    """Return a Click CLI test runner."""
    return CliRunner()


@pytest.mark.parametrize(
    "command_name",
    ["info", "routes", "schema", "shell"],
    ids=["info", "routes", "schema", "shell"],
)
def test_cli_help_lists_inspect_commands(runner: CliRunner, command_name: str) -> None:
    """Verify ``vtb --help`` lists ``info``, ``routes``, ``schema``, and ``shell``."""
    result = runner.invoke(cli, ["--help"])
    assert result.exit_code == 0, result.output
    assert command_name in result.output


def test_info_json_native_app(runner: CliRunner, monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify ``vtb --app mod:app info --json`` emits complete app metadata and plugin protocol tags."""
    app = _build_sample_app(with_openapi=True, with_asyncapi=False, debug=True)
    app_path = _register_module_app(monkeypatch, "test_inspect_info_json_mod", app)

    result = runner.invoke(cli, ["--app", app_path, "info", "--json"])
    assert result.exit_code == 0, result.output

    payload = json.loads(result.output)
    assert payload["app_path"] == app_path
    assert payload["app_type"] == "vertebra.framework.app.core.Vertebra"
    assert payload["vertebra_version"] == vertebra.__version__
    assert isinstance(payload["python_version"], str) and payload["python_version"]
    assert payload["debug"] is True
    assert payload["route_count"] == len(app.routes)
    assert payload["mount_count"] == 0

    plugins_by_name = {entry["name"]: entry["protocols"] for entry in payload["plugins"]}
    assert "OpenAPIPlugin" in plugins_by_name
    assert set(plugins_by_name["OpenAPIPlugin"]) == {"init", "receive_route"}
    assert "_SampleCLIInitPlugin" in plugins_by_name
    assert set(plugins_by_name["_SampleCLIInitPlugin"]) == {"init", "cli"}
    assert "MsgspecDIPlugin" in plugins_by_name
    assert set(plugins_by_name["MsgspecDIPlugin"]) == {"serialization", "di", "openapi"}


def test_info_text_mode_native_app(runner: CliRunner, monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify ``vtb --app mod:app info`` emits a readable summary table in text mode."""
    app = _build_sample_app(with_openapi=True, with_asyncapi=False)
    app_path = _register_module_app(monkeypatch, "test_inspect_info_text_mod", app)

    result = runner.invoke(cli, ["--app", app_path, "info"])
    assert result.exit_code == 0, result.output
    assert app_path in result.output
    assert "vertebra.framework.app.core.Vertebra" in result.output
    assert "OpenAPIPlugin" in result.output
    assert "_SampleCLIInitPlugin" in result.output


@pytest.mark.parametrize(
    ("extra_args", "expected_pairs"),
    [
        (["--method", "GET", "--tag", "users"], [("GET", "/users")]),
        (["--method", "get", "--tag", "USERS"], [("GET", "/users")]),
        (["--method", "POST"], [("POST", "/users")]),
        (["--tag", "ops"], [("GET", "/health")]),
        ([], [("GET", "/health"), ("GET", "/users"), ("POST", "/users")]),
    ],
    ids=["get-users", "case-insensitive", "post-only", "tag-ops", "all-sorted"],
)
def test_routes_json_filtering_and_sorting(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    extra_args: list[str],
    expected_pairs: list[tuple[str, str]],
) -> None:
    """Verify ``vtb routes --json`` filters case-insensitively and sorts by ``(path, method)``."""
    app = _build_sample_app(with_openapi=False, with_asyncapi=False)
    app_path = _register_module_app(monkeypatch, "test_inspect_routes_json_mod", app)

    result = runner.invoke(cli, ["--app", app_path, "routes", *extra_args, "--json"])
    assert result.exit_code == 0, result.output

    payload = json.loads(result.output)
    assert [(entry["method"], entry["path"]) for entry in payload] == expected_pairs


@pytest.mark.parametrize(
    ("extra_args", "expected_output"),
    [
        (["--json"], "[]"),
        (["--format", "json"], "[]"),
        (["--format", "JSON"], "[]"),
        ([], "No routes matched."),
        (["--format", "table"], "No routes matched."),
        (["--format", "tree"], "No routes matched."),
    ],
    ids=["empty-json-flag", "empty-format-json", "empty-format-JSON", "empty-default", "empty-table", "empty-tree"],
)
def test_routes_zero_matches(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    extra_args: list[str],
    expected_output: str,
) -> None:
    """Verify ``vtb routes`` emits ``[]`` in JSON mode and ``No routes matched.`` in table/tree modes when empty."""
    app = _build_sample_app(with_openapi=False, with_asyncapi=False)
    app_path = _register_module_app(monkeypatch, "test_inspect_routes_empty_mod", app)

    result = runner.invoke(cli, ["--app", app_path, "routes", "--method", "DELETE", *extra_args])
    assert result.exit_code == 0, result.output
    assert result.output.strip() == expected_output


def _build_routes_format_app() -> Vertebra:
    """Build a native Vertebra app with root, nested, named, query, and websocket routes."""

    @get("/", name="home")
    def home() -> dict[str, str]:
        return {"ok": "true"}

    @get("/api/v1/users", name="list_users", tags=("users",))
    def list_users() -> dict[str, list[str]]:
        return {"users": []}

    @post("/api/v1/users", tags=("users",))
    def create_user() -> dict[str, str]:
        return {"status": "created"}

    @get("/api/v1/users/{id:int}", name="get_user", tags=("users", "detail"))
    def get_user(id: int) -> dict[str, int]:
        return {"id": id}

    @http_query("/api/v1/users/search", name="search_users", tags=("users",))
    def search_users() -> dict[str, list[str]]:
        return {"matches": []}

    @websocket("/ws/chat", name="chat_ws", tags=("realtime",))
    async def chat_ws(ws: WebSocket) -> None:
        await ws.accept()
        await ws.close()

    return Vertebra(route_handlers=[home, create_user, list_users, get_user, search_users, chat_ws])


@pytest.mark.parametrize(
    "format_args",
    [
        [],
        ["--format", "table"],
        ["--format", "TABLE"],
    ],
    ids=["default", "format-table", "format-TABLE"],
)
def test_routes_table_format_and_columns(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    format_args: list[str],
) -> None:
    """Verify ``vtb routes`` table output includes METHOD, PATH, NAME, TYPE, HANDLER, and TAGS."""
    app = _build_routes_format_app()
    app_path = _register_module_app(monkeypatch, "test_inspect_routes_table_mod", app)

    result = runner.invoke(cli, ["--app", app_path, "routes", *format_args])
    assert result.exit_code == 0, result.output

    lines = [line for line in result.output.splitlines() if line.strip()]
    headers = lines[0].split()
    assert headers == ["METHOD", "PATH", "NAME", "TYPE", "HANDLER", "TAGS"]

    assert "home" in result.output
    assert "list_users" in result.output
    assert "chat_ws" in result.output
    assert "WEBSOCKET" in result.output
    assert "websocket" in result.output
    assert "QUERY" in result.output
    assert "http" in result.output

    post_line = next(line for line in lines[2:] if line.startswith("POST "))
    assert " - " in post_line


@pytest.mark.parametrize(
    "format_args",
    [
        ["--format", "tree"],
        ["--format", "Tree"],
    ],
    ids=["format-tree", "format-Tree"],
)
def test_routes_tree_format_hierarchy(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    format_args: list[str],
) -> None:
    """Verify ``vtb routes --format tree`` renders a rooted, sorted path-segment hierarchy."""
    app = _build_routes_format_app()
    app_path = _register_module_app(monkeypatch, "test_inspect_routes_tree_mod", app)

    result = runner.invoke(cli, ["--app", app_path, "routes", *format_args])
    assert result.exit_code == 0, result.output

    lines = result.output.splitlines()
    assert lines[0] == "/"
    assert any(line.startswith("├── [GET] (http)") and "name=home" in line for line in lines)
    assert "├── api" in lines
    assert "│   └── v1" in lines
    assert "│       └── users" in lines
    assert any("├── [GET] (http)" in line and "name=list_users" in line and "tags=users" in line for line in lines)
    assert any("├── [POST] (http)" in line and "name=" not in line and "tags=users" in line for line in lines)
    assert any("├── search" in line for line in lines)
    assert any("└── {id:int}" in line for line in lines)
    assert "└── ws" in lines
    assert "    └── chat" in lines
    assert any(
        "[WEBSOCKET] (websocket)" in line and "name=chat_ws" in line and "tags=realtime" in line for line in lines
    )

    api_idx = lines.index("├── api")
    ws_idx = lines.index("└── ws")
    assert api_idx < ws_idx


@pytest.mark.parametrize(
    "format_args",
    [
        ["--json"],
        ["--format", "json"],
        ["--format", "JSON"],
        ["--json", "--format", "json"],
        ["--json", "--format", "JSON"],
    ],
    ids=["json-flag", "format-json", "format-JSON", "json-and-format-json", "json-and-format-JSON"],
)
def test_routes_json_formats_and_fields(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    format_args: list[str],
) -> None:
    """Verify ``--json`` and ``--format json`` emit identical payloads with ``name`` and ``type`` fields."""
    app = _build_routes_format_app()
    app_path = _register_module_app(monkeypatch, "test_inspect_routes_all_json_mod", app)

    result = runner.invoke(cli, ["--app", app_path, "routes", *format_args])
    assert result.exit_code == 0, result.output

    payload = json.loads(result.output)
    assert [(entry["method"], entry["path"], entry["name"], entry["type"]) for entry in payload] == [
        ("GET", "/", "home", "http"),
        ("GET", "/api/v1/users", "list_users", "http"),
        ("POST", "/api/v1/users", "", "http"),
        ("QUERY", "/api/v1/users/search", "search_users", "http"),
        ("GET", "/api/v1/users/{id:int}", "get_user", "http"),
        ("WEBSOCKET", "/ws/chat", "chat_ws", "websocket"),
    ]
    for entry in payload:
        assert set(entry.keys()) == {"method", "path", "handler", "name", "type", "tags"}
    ws_entry = next(entry for entry in payload if entry["method"] == "WEBSOCKET")
    assert ws_entry["tags"] == ["realtime"]


@pytest.mark.parametrize(
    "conflict_args",
    [
        ["--json", "--format", "table"],
        ["--json", "--format", "tree"],
        ["--json", "--format", "TABLE"],
    ],
    ids=["json-table", "json-tree", "json-TABLE"],
)
def test_routes_json_and_non_json_format_conflict(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    conflict_args: list[str],
) -> None:
    """Verify combining ``--json`` with ``--format table|tree`` fails with ``EXIT_CONFIG_ERROR``."""
    app = _build_routes_format_app()
    app_path = _register_module_app(monkeypatch, "test_inspect_routes_conflict_mod", app)

    result = runner.invoke(cli, ["--app", app_path, "routes", *conflict_args])
    assert result.exit_code == EXIT_CONFIG_ERROR
    assert "Cannot combine --json with --format" in result.output


@pytest.mark.parametrize(
    ("filter_args", "expected_method", "expected_path", "expected_type"),
    [
        (["--method", "websocket"], "WEBSOCKET", "/ws/chat", "websocket"),
        (["--method", "query"], "QUERY", "/api/v1/users/search", "http"),
        (["--tag", "realtime"], "WEBSOCKET", "/ws/chat", "websocket"),
    ],
    ids=["method-websocket", "method-query", "tag-realtime"],
)
@pytest.mark.parametrize(
    "format_name",
    ["table", "tree", "json"],
    ids=["table", "tree", "json"],
)
def test_routes_filtering_across_formats(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    filter_args: list[str],
    expected_method: str,
    expected_path: str,
    expected_type: str,
    format_name: str,
) -> None:
    """Verify ``--method`` and ``--tag`` filters work across ``table``, ``tree``, and ``json``."""
    app = _build_routes_format_app()
    app_path = _register_module_app(monkeypatch, "test_inspect_routes_filter_fmt_mod", app)

    result = runner.invoke(cli, ["--app", app_path, "routes", *filter_args, "--format", format_name])
    assert result.exit_code == 0, result.output

    if format_name == "json":
        payload = json.loads(result.output)
        assert len(payload) == 1
        assert payload[0]["method"] == expected_method
        assert payload[0]["path"] == expected_path
        assert payload[0]["type"] == expected_type
    else:
        assert expected_method in result.output
        assert expected_type in result.output
        if format_name == "table":
            assert expected_path in result.output
        else:
            last_segment = expected_path.strip("/").split("/")[-1]
            assert last_segment in result.output


def test_routes_text_table_and_host_framework_routes(runner: CliRunner, monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify ``vtb routes`` extracts names, types, and deduplicates ``websocket_routes`` on host apps."""

    def host_ping() -> str:
        return "pong"

    def host_submit() -> str:
        return "ok"

    def host_ws() -> None:
        return None

    def host_asgi() -> None:
        return None

    litestar_like_route = SimpleNamespace(
        path="/ping",
        route_handler_map={
            "GET": (SimpleNamespace(fn=host_ping, name="litestar_ping", tags=("meta",)), None),
        },
    )
    litestar_ws_route = SimpleNamespace(
        path="/ws/live",
        scope_type="websocket",
        route_handler=SimpleNamespace(fn=host_ws, name="litestar_ws", tags=("realtime",)),
    )
    litestar_asgi_route = SimpleNamespace(
        path="/raw",
        scope_type="http",
        route_handler=SimpleNamespace(fn=host_asgi, name="litestar_asgi", tags=()),
    )
    starlette_like_route = SimpleNamespace(
        path="/submit",
        methods={"POST", "PUT"},
        endpoint=host_submit,
        name="starlette_submit",
        tags=["forms"],
    )
    host_app = SimpleNamespace(
        routes=[starlette_like_route, litestar_like_route, litestar_ws_route, litestar_asgi_route],
        websocket_routes=[litestar_ws_route],
        mounts=(),
        plugins=(),
    )
    app_path = _register_module_app(monkeypatch, "test_inspect_host_routes_mod", host_app)

    json_result = runner.invoke(cli, ["--app", app_path, "routes", "--json"])
    assert json_result.exit_code == 0, json_result.output
    rows = json.loads(json_result.output)
    assert [(row["method"], row["path"], row["name"], row["type"]) for row in rows] == [
        ("GET", "/ping", "litestar_ping", "http"),
        ("ASGI", "/raw", "litestar_asgi", "asgi"),
        ("POST", "/submit", "starlette_submit", "http"),
        ("PUT", "/submit", "starlette_submit", "http"),
        ("WS", "/ws/live", "litestar_ws", "websocket"),
    ]

    text_result = runner.invoke(cli, ["--app", app_path, "routes"])
    assert text_result.exit_code == 0, text_result.output
    assert "METHOD" in text_result.output
    assert "NAME" in text_result.output
    assert "TYPE" in text_result.output
    assert "litestar_ping" in text_result.output
    assert "websocket" in text_result.output
    assert "asgi" in text_result.output


def test_schema_openapi_to_output_file(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Verify ``vtb schema --type openapi --output <nested>`` creates parents and writes OpenAPI 3.1 JSON."""
    app = _build_sample_app(with_openapi=True, with_asyncapi=False)
    app_path = _register_module_app(monkeypatch, "test_inspect_schema_openapi_mod", app)
    out_file = tmp_path / "schemas" / "v1" / "out.json"

    result = runner.invoke(
        cli,
        ["--app", app_path, "schema", "--type", "openapi", "--output", str(out_file)],
    )
    assert result.exit_code == 0, result.output
    assert out_file.is_file()

    doc = json.loads(out_file.read_text(encoding="utf-8"))
    assert doc["openapi"].startswith("3.1")
    assert doc["info"]["title"] == "Inspect Test API"
    assert "/users" in doc["paths"]
    assert "get" in doc["paths"]["/users"]
    assert "post" in doc["paths"]["/users"]
    assert "/health" in doc["paths"]


def test_schema_openapi_without_plugin_and_litestar_fallback(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify OpenAPI schema builds without ``OpenAPIPlugin`` and supports Litestar ``to_schema()``."""
    native_app = _build_sample_app(with_openapi=False, with_asyncapi=False)
    native_path = _register_module_app(monkeypatch, "test_inspect_schema_no_plugin_mod", native_app)

    native_result = runner.invoke(cli, ["--app", native_path, "schema", "--type", "openapi"])
    assert native_result.exit_code == 0, native_result.output
    native_doc = json.loads(native_result.output)
    assert native_doc["openapi"].startswith("3.1")
    assert "/users" in native_doc["paths"]

    litestar_host = SimpleNamespace(
        openapi_schema=SimpleNamespace(
            to_schema=lambda: {"openapi": "3.1.0", "info": {"title": "Host", "version": "1.0.0"}, "paths": {}},
        ),
    )
    host_path = _register_module_app(monkeypatch, "test_inspect_schema_litestar_mod", litestar_host)

    host_result = runner.invoke(cli, ["--app", host_path, "schema", "--type", "openapi"])
    assert host_result.exit_code == 0, host_result.output
    host_doc = json.loads(host_result.output)
    assert host_doc["info"]["title"] == "Host"


@pytest.mark.parametrize(
    ("with_plugin", "use_state_builder", "expected_channel"),
    [
        (True, False, "notifications"),
        (False, True, "events"),
        (False, False, None),
    ],
    ids=["with-plugin", "state-builder-fallback", "empty-skeleton"],
)
def test_schema_asyncapi_modes(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    with_plugin: bool,
    use_state_builder: bool,
    expected_channel: str | None,
) -> None:
    """Verify ``vtb schema --type asyncapi`` with plugin, state builder, and empty 3.1.0 skeleton."""
    app = _build_sample_app(with_openapi=False, with_asyncapi=with_plugin)
    if use_state_builder:
        builder = AsyncAPISpecBuilder()
        builder.add_channel("events", AsyncChannelDef(address="/sse/events", protocol="sse"))
        app.state["asyncapi_builder"] = builder
    app_path = _register_module_app(monkeypatch, f"test_inspect_asyncapi_{with_plugin}_{use_state_builder}", app)

    result = runner.invoke(cli, ["--app", app_path, "schema", "--type", "asyncapi"])
    assert result.exit_code == 0, result.output

    doc = json.loads(result.output)
    assert doc["asyncapi"] == "3.1.0"
    if expected_channel is not None:
        assert expected_channel in doc["channels"]
    else:
        assert doc["channels"] == {}


def test_schema_yaml_missing_and_present(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Verify ``vtb schema --format yaml`` fails cleanly without PyYAML and writes YAML when available."""
    app = _build_sample_app(with_openapi=True, with_asyncapi=False)
    app_path = _register_module_app(monkeypatch, "test_inspect_schema_yaml_mod", app)

    monkeypatch.setattr(inspect_cmd_module, "import_optional", lambda _name: None)
    missing_result = runner.invoke(cli, ["--app", app_path, "schema", "--type", "openapi", "--format", "yaml"])
    assert missing_result.exit_code == EXIT_CONFIG_ERROR
    assert "YAML export requires PyYAML." in missing_result.output

    fake_yaml = SimpleNamespace(
        safe_dump=lambda doc, *, sort_keys=False: f"openapi: {doc['openapi']}\nsort_keys: {sort_keys}\n",
    )
    monkeypatch.setattr(inspect_cmd_module, "import_optional", lambda _name: fake_yaml)
    yaml_out = tmp_path / "nested" / "spec.yaml"
    ok_result = runner.invoke(
        cli,
        ["--app", app_path, "schema", "--type", "openapi", "--format", "yaml", "--output", str(yaml_out)],
    )
    assert ok_result.exit_code == 0, ok_result.output
    assert "openapi: 3.1" in yaml_out.read_text(encoding="utf-8")


@pytest.mark.parametrize(
    ("subcommand", "app_args"),
    [
        ("info", []),
        ("routes", []),
        ("schema", []),
        ("info", ["--app", "nonexistent_inspect_module_xyz:app"]),
        ("routes", ["--app", "nonexistent_inspect_module_xyz:app"]),
        ("schema", ["--app", "nonexistent_inspect_module_xyz:app"]),
    ],
    ids=[
        "info-missing-app",
        "routes-missing-app",
        "schema-missing-app",
        "info-unresolvable-app",
        "routes-unresolvable-app",
        "schema-unresolvable-app",
    ],
)
def test_inspect_commands_error_on_missing_or_invalid_app(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    subcommand: str,
    app_args: list[str],
) -> None:
    """Verify missing ``--app`` or unresolvable import path exits non-zero with ``CLIError``."""
    monkeypatch.delenv("VERTEBRA_APP", raising=False)
    monkeypatch.delenv("LITESTAR_APP", raising=False)

    result = runner.invoke(cli, ["--app-dir", str(tmp_path), *app_args, subcommand])
    assert result.exit_code != 0


def test_build_cli_scans_entry_points_once(runner: CliRunner, monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify fresh ``_build_cli()`` plus ``--help`` scans ``entry_points(group='vertebra.cli')`` once."""
    calls: list[str] = []

    def fake_entry_points(*, group: str = "") -> list[Any]:
        calls.append(group)
        return []

    monkeypatch.setattr(importlib.metadata, "entry_points", fake_entry_points)

    fresh_group = _build_cli()
    assert calls == []

    first = runner.invoke(fresh_group, ["--help"])
    assert first.exit_code == 0, first.output
    second = runner.invoke(fresh_group, ["--help"])
    assert second.exit_code == 0, second.output
    assert calls == ["vertebra.cli"]


def test_shell_command_loads_native_app_locals(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ``vtb shell`` launches an interactive shell with ``app`` and ``env`` bound."""
    app = _build_sample_app(with_openapi=False, with_asyncapi=False)
    app_path = _register_module_app(monkeypatch, "test_inspect_shell_native_mod", app)
    captured: dict[str, Any] = {}

    def fake_interact(*, banner: str = "", local: dict[str, Any] | None = None) -> None:
        captured["banner"] = banner
        captured["local"] = local or {}

    monkeypatch.setattr("code.interact", fake_interact)
    res = runner.invoke(cli, ["shell", "--app", app_path])
    assert res.exit_code == 0, res.output
    assert captured["local"]["app"] is app
    assert captured["local"]["env"].app_path == app_path
    assert app_path in captured["banner"]


def test_schema_output_atomic_write_preserves_existing_file_on_crash(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Verify ``vtb schema --output`` leaves the existing file intact and cleans up temp files on write failure."""
    app = _build_sample_app(with_openapi=True, with_asyncapi=False)
    app_path = _register_module_app(monkeypatch, "test_inspect_atomic_schema_mod", app)
    out_file = tmp_path / "openapi.json"
    out_file.write_text('{"previous": true}\n', encoding="utf-8")

    def _fail_replace(_self: Path, _target: Any) -> Path:
        msg = "simulated mid-write crash"
        raise OSError(msg)

    monkeypatch.setattr(Path, "replace", _fail_replace)
    res = runner.invoke(cli, ["--app", app_path, "schema", "--output", str(out_file)])
    assert res.exit_code != 0
    assert out_file.read_text(encoding="utf-8") == '{"previous": true}\n'
    assert list(tmp_path.glob("*.tmp")) == []


def _build_mcp_schema_app() -> Vertebra:
    @mcp_tool(name="greet_utf8", description="Say hi — résumé")
    def greet_utf8() -> str:
        return "hi"

    plugin = AgentPlugin(AgentPluginConfig(mcp=MCPConfig(server_name="schema-bounds-test")), tools=[greet_utf8])
    return Vertebra(plugins=[plugin])


@pytest.mark.parametrize("compact", [False, True], ids=["pretty", "compact"])
def test_schema_mcp_max_spec_bytes_enforces_utf8_ceiling(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    compact: bool,
) -> None:
    """Verify ``vtb schema --type mcp --max-spec-bytes`` enforces UTF-8 byte limits before writing ``--output``."""
    app_path = _register_module_app(monkeypatch, f"test_inspect_mcp_max_bytes_{compact}", _build_mcp_schema_app())
    base_args = ["--app", app_path, "schema", "--type", "mcp"]
    if compact:
        base_args.append("--compact")

    baseline = runner.invoke(cli, base_args)
    assert baseline.exit_code == 0, baseline.output
    rendered = baseline.output.removesuffix("\n")
    rendered_bytes = len(rendered.encode("utf-8"))
    assert rendered_bytes > len(rendered)

    ok_file = tmp_path / f"ok_{compact}.json"
    ok_res = runner.invoke(cli, [*base_args, "--max-spec-bytes", str(rendered_bytes), "--output", str(ok_file)])
    assert ok_res.exit_code == 0, ok_res.output
    assert ok_file.read_text(encoding="utf-8") == rendered + "\n"

    missing_out = tmp_path / f"blocked_{compact}.json"
    fail_res = runner.invoke(
        cli,
        [*base_args, "--max-spec-bytes", str(rendered_bytes - 1), "--output", str(missing_out)],
    )
    assert fail_res.exit_code != 0
    assert not missing_out.exists()
    assert f"{rendered_bytes} bytes" in fail_res.output
    assert f"{rendered_bytes - 1} bytes" in fail_res.output

    existing_out = tmp_path / f"existing_{compact}.json"
    existing_out.write_text('{"keep": true}\n', encoding="utf-8")
    overwrite_fail = runner.invoke(
        cli,
        [*base_args, "--max-spec-bytes", str(rendered_bytes - 1), "--output", str(existing_out)],
    )
    assert overwrite_fail.exit_code != 0
    assert existing_out.read_text(encoding="utf-8") == '{"keep": true}\n'


@pytest.mark.parametrize(
    ("extra_args", "expected_message"),
    [
        (["--type", "openapi", "--max-spec-bytes", "1000"], "--max-spec-bytes is only supported with --type mcp."),
        (["--type", "mcp", "--max-spec-bytes", "0"], "--max-spec-bytes must be a positive integer."),
        (["--type", "mcp", "--max-spec-bytes", "-1"], "--max-spec-bytes must be a positive integer."),
    ],
    ids=["openapi-unsupported", "zero-limit", "negative-limit"],
)
def test_schema_max_spec_bytes_rejects_invalid_options(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    extra_args: list[str],
    expected_message: str,
) -> None:
    """Verify invalid ``--max-spec-bytes`` usage exits with ``EXIT_CONFIG_ERROR``."""
    app_path = _register_module_app(monkeypatch, "test_inspect_mcp_max_bytes_invalid", _build_mcp_schema_app())
    res = runner.invoke(cli, ["--app", app_path, "schema", *extra_args])
    assert res.exit_code == EXIT_CONFIG_ERROR
    assert expected_message in res.output


def test_mcp_package_exports_skill_zip_symbols() -> None:
    """Verify ``vertebra.agent.mcp`` exports ``export_skill_zips`` and its result structs."""
    assert "SkillZipExportEntry" in vertebra_mcp.__all__
    assert "SkillZipExportResult" in vertebra_mcp.__all__
    assert "export_skill_zips" in vertebra_mcp.__all__
    assert vertebra_mcp.SkillZipExportEntry is SkillZipExportEntry
    assert vertebra_mcp.SkillZipExportResult is SkillZipExportResult
    assert vertebra_mcp.export_skill_zips is export_skill_zips
