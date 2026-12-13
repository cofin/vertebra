"""Unit tests for ``vtb info``, ``vtb routes``, ``vtb schema``, and single entry-point discovery."""

from __future__ import annotations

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
from vertebra import CLIPlugin, InitPlugin, Vertebra, get, post
from vertebra.cli import _build_cli, cli
from vertebra.cli import inspect_cmd as inspect_cmd_module
from vertebra.cli.errors import EXIT_CONFIG_ERROR
from vertebra.framework.asyncapi import AsyncAPIConfig, AsyncAPIPlugin, AsyncAPISpecBuilder, AsyncChannelDef
from vertebra.framework.openapi import OpenAPIConfig, OpenAPIPlugin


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
    ["info", "routes", "schema"],
    ids=["info", "routes", "schema"],
)
def test_cli_help_lists_inspect_commands(runner: CliRunner, command_name: str) -> None:
    """Verify ``vtb --help`` lists ``info``, ``routes``, and ``schema``."""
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
    ("as_json", "expected_output"),
    [
        (True, "[]"),
        (False, "No routes matched."),
    ],
    ids=["empty-json", "empty-text"],
)
def test_routes_zero_matches(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    as_json: bool,
    expected_output: str,
) -> None:
    """Verify ``vtb routes`` emits ``[]`` in JSON mode and ``No routes matched.`` in text mode when empty."""
    app = _build_sample_app(with_openapi=False, with_asyncapi=False)
    app_path = _register_module_app(monkeypatch, "test_inspect_routes_empty_mod", app)
    args = ["--app", app_path, "routes", "--method", "DELETE"]
    if as_json:
        args.append("--json")

    result = runner.invoke(cli, args)
    assert result.exit_code == 0, result.output
    assert result.output.strip() == expected_output


def test_routes_text_table_and_host_framework_routes(runner: CliRunner, monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify ``vtb routes`` renders text tables and extracts routes from host-framework-shaped apps."""

    def host_ping() -> str:
        return "pong"

    def host_submit() -> str:
        return "ok"

    litestar_like_route = SimpleNamespace(
        path="/ping",
        route_handler_map={
            "GET": (SimpleNamespace(fn=host_ping, tags=("meta",)), None),
        },
    )
    starlette_like_route = SimpleNamespace(
        path="/submit",
        methods={"POST", "PUT"},
        endpoint=host_submit,
        tags=["forms"],
    )
    host_app = SimpleNamespace(routes=[starlette_like_route, litestar_like_route], mounts=(), plugins=())
    app_path = _register_module_app(monkeypatch, "test_inspect_host_routes_mod", host_app)

    json_result = runner.invoke(cli, ["--app", app_path, "routes", "--json"])
    assert json_result.exit_code == 0, json_result.output
    rows = json.loads(json_result.output)
    assert [(row["method"], row["path"]) for row in rows] == [
        ("GET", "/ping"),
        ("POST", "/submit"),
        ("PUT", "/submit"),
    ]

    text_result = runner.invoke(cli, ["--app", app_path, "routes"])
    assert text_result.exit_code == 0, text_result.output
    assert "METHOD" in text_result.output
    assert "/ping" in text_result.output
    assert "/submit" in text_result.output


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
    """Verify ``vtb schema --type asyncapi`` with plugin, state builder, and empty 3.0.0 skeleton."""
    app = _build_sample_app(with_openapi=False, with_asyncapi=with_plugin)
    if use_state_builder:
        builder = AsyncAPISpecBuilder()
        builder.add_channel("events", AsyncChannelDef(address="/sse/events", protocol="sse"))
        app.state["asyncapi_builder"] = builder
    app_path = _register_module_app(monkeypatch, f"test_inspect_asyncapi_{with_plugin}_{use_state_builder}", app)

    result = runner.invoke(cli, ["--app", app_path, "schema", "--type", "asyncapi"])
    assert result.exit_code == 0, result.output

    doc = json.loads(result.output)
    assert doc["asyncapi"] == "3.0.0"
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
