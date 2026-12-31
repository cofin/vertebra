"""Verify the server lifespan hands every mounted LiveState ticket mount to the ingress."""

import contextlib
import gc
import importlib
import importlib.metadata
import subprocess
import sys
import time
import tomllib
import types
from collections.abc import Mapping
from pathlib import Path
from typing import Any, cast

import click
import httpx2
import pytest
from click.testing import CliRunner
from django.apps import apps as django_apps
from django.conf import settings as django_settings
from django.core.handlers.wsgi import WSGIHandler

from tests.unit.extensions.django._isolation import isolated_django_settings
from vertebra import Vertebra
from vertebra._vertebra import Response
from vertebra.cli import _build_cli
from vertebra.cli.alchemy import prepare_alchemy_cli_context
from vertebra.cli.db import DatabaseCLIGroup
from vertebra.cli.init import init as init_command
from vertebra.cli.plugin_registry import (
    VertebraExtensionGroup,
    VertebraGroup,
    discover_entry_point_commands,
    ensure_vertebra_integration,
    enter_app_server_lifespan,
    register_app_cli_plugins,
)
from vertebra.extensions.alchemy import AlchemyPlugin, AsyncAlchemyConfig
from vertebra.extensions.sqlspec import SQLiteSyncConfig, SQLSpecPlugin
from vertebra.framework.realtime.auth import (
    LIVE_STATE_PROTOCOL,
    LiveStateTicketMount,
    RealtimeSession,
    WebViewOriginPolicy,
)
from vertebra.framework.realtime.live import LiveState, LiveStateRoom
from vertebra.framework.security import Principal, SecurityContext
from vertebra.framework.security.websocket import MemoryWebSocketConnectTokenStore, is_valid_connect_token
from vertebra.supervisor.integration import extract_offload_config_json
from vertebra.utils.serializers import decode_json, encode_json

REALTIME_MOUNT_FIELDS = {
    "path_prefix",
    "audience",
    "origins",
    "protocols",
    "socket_credentials",
    "cookie_credentials",
    "recheck_ms",
    "max_pending",
    "allow_insecure_loopback",
}


class _Doc(LiveState):
    """A room state for the root-mount ticket grant."""

    title: str = "Draft"


async def _authenticate(_headers: Mapping[str, str]) -> RealtimeSession | None:
    return RealtimeSession(Principal(subject="editor"), time.time() + 60)


async def _resolve(_context: SecurityContext, _topic: str) -> LiveStateRoom | None:
    return None


def _mount(**options: Any) -> LiveStateTicketMount:
    return LiveStateTicketMount(
        audience="it",
        origins=WebViewOriginPolicy(dev_origins=("http://localhost:5173",), allow_credentials=True),
        authenticate=_authenticate,
        resolve_room=_resolve,
        **options,
    )


def test_lifespan_adds_realtime_mounts(monkeypatch: pytest.MonkeyPatch) -> None:
    """The offload JSON carries one entry with exactly the fields the Rust parser reads."""
    monkeypatch.delenv("VERTEBRA_OFFLOAD_CONFIG", raising=False)
    app = Vertebra()
    app.mount(
        "/live",
        _mount(
            socket_authenticate=_authenticate,
            protocols=("app.v2",),
            recheck_seconds=0.2,
            max_pending=128,
            allow_insecure_loopback=True,
        ),
    )
    with enter_app_server_lifespan(app) as offload:
        assert offload is not None
        (entry,) = decode_json(offload)["realtime_mounts"]
    assert set(entry) == REALTIME_MOUNT_FIELDS
    assert entry == {
        "path_prefix": "/live",
        "audience": "it",
        "origins": ["http://localhost:5173"],
        "protocols": ["app.v2", LIVE_STATE_PROTOCOL],
        "socket_credentials": True,
        "cookie_credentials": True,
        "recheck_ms": 200,
        "max_pending": 128,
        "allow_insecure_loopback": True,
    }


def test_lifespan_preserves_existing_offload_keys(monkeypatch: pytest.MonkeyPatch) -> None:
    """Existing offload keys survive next to the realtime mounts."""
    inherited = {"cors": {"allow_origins": ["https://app.test"]}}
    monkeypatch.setenv("VERTEBRA_OFFLOAD_CONFIG", encode_json(inherited))
    app = Vertebra(cross_origin_isolation="require-corp")
    app.mount("/live", _mount())
    with enter_app_server_lifespan(app) as offload:
        assert offload is not None
        config = decode_json(offload)
    assert config["cors"] == inherited["cors"]
    assert config["cross_origin_isolation"]["mode"] == "require-corp"
    assert [entry["path_prefix"] for entry in config["realtime_mounts"]] == ["/live"]


def test_app_without_realtime_mount_leaves_offload_untouched(monkeypatch: pytest.MonkeyPatch) -> None:
    """An app with no realtime mount passes the inherited JSON through byte for byte."""
    raw = '{"cors":{"allow_origins":[]},  "static_mounts":[]}'
    monkeypatch.setenv("VERTEBRA_OFFLOAD_CONFIG", raw)
    with enter_app_server_lifespan(Vertebra()) as offload:
        assert offload == raw


def test_nested_app_mount_prefix_is_joined(monkeypatch: pytest.MonkeyPatch) -> None:
    """A mount inside a nested app is offloaded under the joined prefix."""
    monkeypatch.delenv("VERTEBRA_OFFLOAD_CONFIG", raising=False)
    inner = Vertebra()
    inner.mount("/live", _mount())
    app = Vertebra()
    app.mount("/api", inner)
    with enter_app_server_lifespan(app) as offload:
        assert offload is not None
        assert [entry["path_prefix"] for entry in decode_json(offload)["realtime_mounts"]] == ["/api/live"]


def test_ensure_vertebra_integration_excludes_quart_from_flask() -> None:
    """Quart ASGI apps with url_map and view_functions are never treated as Flask apps."""

    class Quart:
        __module__ = "quart.app"

        def __init__(self) -> None:
            self.url_map: dict[str, Any] = {}
            self.view_functions: dict[str, Any] = {}
            self.extensions: dict[str, Any] = {}

        async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
            _ = (scope, receive, send)

    quart_app = Quart()
    ensure_vertebra_integration(quart_app, native=True)
    assert "vertebra" not in quart_app.extensions


def test_ensure_vertebra_integration_excludes_async_duck_typed_flask() -> None:
    """An async ASGI app duck-typing url_map and view_functions is excluded from Flask integration."""

    class _AsyncFlaskLike:
        def __init__(self) -> None:
            self.url_map: dict[str, Any] = {}
            self.view_functions: dict[str, Any] = {}
            self.extensions: dict[str, Any] = {}

        async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
            _ = (scope, receive, send)

    app = _AsyncFlaskLike()
    ensure_vertebra_integration(app, native=True)
    assert "vertebra" not in app.extensions


def test_django_handler_integration_exports_offload_config(
    tmp_path: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Django WSGIHandler/ASGIHandler wires VertebraPlugin and exports OffloadPlan JSON."""
    static_dir = tmp_path / "static"
    static_dir.mkdir()
    monkeypatch.delenv("VERTEBRA_OFFLOAD_CONFIG", raising=False)
    with isolated_django_settings(
        MIDDLEWARE=["django.middleware.gzip.GZipMiddleware"],
        CORS_ALLOWED_ORIGINS=["https://django.example.test"],
        STATIC_URL="/static/",
        STATIC_ROOT=str(static_dir),
    ):
        monkeypatch.delattr(django_settings, "_vertebra_plugin", raising=False)
        monkeypatch.delattr(django_settings, "_vertebra_offload_config_json", raising=False)
        if django_apps.ready:
            with contextlib.suppress(LookupError):
                monkeypatch.setattr(django_apps.get_app_config("vertebra_django"), "plugin", None, raising=False)

        handler = WSGIHandler()
        with enter_app_server_lifespan(handler) as offload:
            assert offload is not None
            parsed = decode_json(offload)
            assert parsed["compression"]["backend"] == "gzip"
            assert parsed["cors"]["allow_origins"] == ["https://django.example.test"]
            assert parsed["static_mounts"][0]["path_prefix"] == "/static"
            assert extract_offload_config_json(handler) == offload


def test_duplicate_prefix_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    """Two mounts that resolve to the same prefix are a configuration error."""
    monkeypatch.delenv("VERTEBRA_OFFLOAD_CONFIG", raising=False)
    inner = Vertebra()
    inner.mount("/live", _mount())
    app = Vertebra()
    app.mount("/api/live", _mount())
    app.mount("/api", inner)
    with pytest.raises(ValueError, match="/api/live"), enter_app_server_lifespan(app):
        pass


async def test_root_mount_stays_on_asgi(monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture) -> None:
    """A LiveState mount at ``/`` does not abort startup; it skips the ingress and grants tickets over ASGI."""
    monkeypatch.delenv("VERTEBRA_OFFLOAD_CONFIG", raising=False)
    store = MemoryWebSocketConnectTokenStore()
    room = LiveStateRoom("root:doc", _Doc())

    async def resolve(_context: SecurityContext, topic: str) -> LiveStateRoom | None:
        return room if topic == "doc" else None

    root_mount = LiveStateTicketMount(
        audience="it",
        origins=WebViewOriginPolicy(tauri=True),
        store=store,
        authenticate=_authenticate,
        resolve_room=resolve,
    )
    app = Vertebra()
    app.mount("/", root_mount)
    app.mount("/live", _mount())
    with caplog.at_level("INFO", logger="vertebra"), enter_app_server_lifespan(app) as offload:
        assert offload is not None
        assert [entry["path_prefix"] for entry in decode_json(offload)["realtime_mounts"]] == ["/live"]
    assert any("root" in record.getMessage() and "ASGI" in record.getMessage() for record in caplog.records)

    async with httpx2.AsyncClient(transport=httpx2.ASGITransport(app=root_mount), base_url="https://api.test") as http:
        response = await http.post(
            "/ticket", headers={"Origin": "tauri://localhost", "Authorization": "Bearer x"}, json={"topic": "doc"}
        )
    assert response.status_code == 200
    ticket = response.json()["ticket"]
    assert ticket.startswith("wsct.")
    assert is_valid_connect_token(ticket)
    assert store.pending_count == 1


def test_extension_group_isolates_app_plugins_and_load_errors_across_invocations(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify consecutive CliRunner invocations on singleton cli never bleed plugin commands or stale errors."""

    class _PluginA:
        def on_cli_init(self, cli_group: click.Group) -> None:
            @cli_group.command("only-a")
            def only_a() -> None:
                click.echo("from-a")

    class _PluginB:
        def on_cli_init(self, cli_group: click.Group) -> None:
            @cli_group.command("only-b")
            def only_b() -> None:
                click.echo("from-b")

    mod_a = types.ModuleType("_test_singleton_bleed_a")
    mod_a.__dict__["app"] = Vertebra(plugins=[_PluginA()])
    mod_b = types.ModuleType("_test_singleton_bleed_b")
    mod_b.__dict__["app"] = Vertebra(plugins=[_PluginB()])
    monkeypatch.setitem(sys.modules, "_test_singleton_bleed_a", mod_a)
    monkeypatch.setitem(sys.modules, "_test_singleton_bleed_b", mod_b)

    singleton_cli = _build_cli()
    runner = CliRunner()

    res_a = runner.invoke(singleton_cli, ["--app", "_test_singleton_bleed_a:app", "only-a"])
    assert res_a.exit_code == 0, res_a.output
    assert "from-a" in res_a.output
    assert "only-a" not in singleton_cli.commands

    res_b_leaked = runner.invoke(singleton_cli, ["--app", "_test_singleton_bleed_b:app", "only-a"])
    assert res_b_leaked.exit_code != 0
    assert "No such command" in res_b_leaked.output

    res_b = runner.invoke(singleton_cli, ["--app", "_test_singleton_bleed_b:app", "only-b"])
    assert res_b.exit_code == 0, res_b.output
    assert "from-b" in res_b.output

    res_broken = runner.invoke(singleton_cli, ["--app", "nonexistent_bleed_mod_xyz:app", "missing-cmd"])
    assert res_broken.exit_code == 2
    assert "Failed to load application" in res_broken.output

    res_clean = runner.invoke(singleton_cli, ["--app", "_test_singleton_bleed_a:app", "truly-missing-cmd"])
    assert res_clean.exit_code != 0
    assert "Failed to load application" not in res_clean.output
    assert "No such command" in res_clean.output


def test_register_app_cli_plugins_uses_weakset_not_id_reuse() -> None:
    """Verify garbage-collected plugins are removed from weak-ref tracking so new instances are never skipped."""
    calls: list[int] = []

    class _EphemeralPlugin:
        def __init__(self, marker: int) -> None:
            self.marker = marker

        def on_cli_init(self, cli_group: click.Group) -> None:
            _ = cli_group
            calls.append(self.marker)

    group = VertebraGroup(name="vtb")
    first = _EphemeralPlugin(1)
    assert register_app_cli_plugins(group, Vertebra(plugins=[first])) == ["_EphemeralPlugin"]
    assert register_app_cli_plugins(group, Vertebra(plugins=[first])) == []
    assert len(group._registered_plugins) == 1

    del first
    gc.collect()
    assert len(group._registered_plugins) == 0

    second = _EphemeralPlugin(2)
    assert register_app_cli_plugins(group, Vertebra(plugins=[second])) == ["_EphemeralPlugin"]
    assert calls == [1, 2]


def test_discover_entry_point_commands_does_not_shadow_lazy_subcommands(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Entry-point commands and factory hooks cannot shadow registered or lazy built-in subcommands."""
    group = VertebraExtensionGroup(
        name="vtb",
        lazy_subcommands={"doctor": ("vertebra.cli.doctor", "doctor"), "build": ("vertebra.cli.build", "build")},
    )

    @click.command("doctor")
    def _shadow_doctor() -> None:
        click.echo("shadow")

    @click.command("build")
    def _shadow_build() -> None:
        click.echo("shadow-build")

    @click.command("custom-ext")
    def _custom_ext() -> None:
        click.echo("custom")

    class _FakeEntryPoint:
        def __init__(self, name: str, value: Any) -> None:
            self.name = name
            self._value = value

        def load(self) -> Any:
            return self._value

    entries = [
        _FakeEntryPoint("doctor", _shadow_doctor),
        _FakeEntryPoint("build", lambda _grp: _shadow_build),
        _FakeEntryPoint("custom-ext", _custom_ext),
    ]
    monkeypatch.setattr(importlib.metadata, "entry_points", lambda *, group: entries if group == "vtb.test" else [])

    registered = discover_entry_point_commands(group, group="vtb.test")
    assert "doctor" not in registered
    assert "doctor" not in group.commands
    assert "build" not in group.commands
    assert "custom-ext" in registered
    assert group.commands["custom-ext"] is _custom_ext


def test_extension_group_list_commands_includes_app_plugins_and_dedups_by_identity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """list_commands exposes context-scoped app plugin commands and tracks plugins by identity, not equality."""
    seen: list[str] = []

    class _EqualPlugin:
        def __init__(self, label: str) -> None:
            self.label = label

        def __eq__(self, other: object) -> bool:
            return isinstance(other, _EqualPlugin)

        def __hash__(self) -> int:
            return 1

        def on_cli_init(self, cli_group: click.Group) -> None:
            seen.append(self.label)

            @cli_group.command(f"plug-{self.label}")
            def _cmd() -> None:
                click.echo(self.label)

    p1 = _EqualPlugin("one")
    p2 = _EqualPlugin("two")
    assert p1 == p2

    mod = types.ModuleType("_test_list_commands_identity")
    mod.__dict__["app"] = Vertebra(plugins=[p1, p2])
    monkeypatch.setitem(sys.modules, "_test_list_commands_identity", mod)

    root = _build_cli()
    with click.Context(root, info_name="vtb") as ctx:
        ctx.params["app_path"] = "_test_list_commands_identity:app"
        names = root.list_commands(ctx)
        assert "plug-one" in names
        assert "plug-two" in names
        assert root.list_commands(ctx) == names
    assert seen == ["one", "two"]
    assert "plug-one" not in root.commands
    assert "plug-two" not in root.commands


def test_extension_group_merges_lazy_group_with_scoped_plugin_group_without_shadowing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Loading a lazy click.Group after list_commands keeps built-in and plugin subcommands without eager import."""
    load_count = 0

    @click.group("lazygrp")
    def _builtin_group() -> None:
        return None

    @_builtin_group.command("builtin")
    def _builtin_cmd() -> None:
        click.echo("builtin")

    @_builtin_group.command("shared")
    def _builtin_shared() -> None:
        click.echo("builtin-shared")

    class _LazyModule(types.ModuleType):
        def __getattr__(self, name: str) -> Any:
            nonlocal load_count
            if name == "lazygrp":
                load_count += 1
                return _builtin_group
            raise AttributeError(name)

    plugin_extra_holder: list[click.Command] = []

    class _GroupPlugin:
        def on_cli_init(self, cli_group: click.Group) -> None:
            @cli_group.group("lazygrp")
            def _plugin_group() -> None:
                return None

            @_plugin_group.command("extra")
            def _extra() -> None:
                click.echo("extra")

            @_plugin_group.command("shared")
            def _shadow() -> None:
                click.echo("shadow")

            plugin_extra_holder.append(_extra)

    monkeypatch.setitem(sys.modules, "_test_lazy_cli_group_mod", _LazyModule("_test_lazy_cli_group_mod"))
    app_mod = types.ModuleType("_test_lazy_cli_group_app")
    app_mod.__dict__["app"] = Vertebra(plugins=[_GroupPlugin()])
    monkeypatch.setitem(sys.modules, "_test_lazy_cli_group_app", app_mod)

    root = _build_cli()
    root._lazy_subcommands["lazygrp"] = ("_test_lazy_cli_group_mod", "lazygrp")
    with click.Context(root, info_name="vtb") as ctx:
        ctx.params["app_path"] = "_test_lazy_cli_group_app:app"
        names = root.list_commands(ctx)
        assert "lazygrp" in names
        assert load_count == 0
        assert "lazygrp" not in root.commands

        resolved = root.get_command(ctx, "lazygrp")
        assert isinstance(resolved, click.Group)
        assert load_count == 1
        assert resolved.commands["builtin"] is _builtin_cmd
        assert resolved.commands["shared"] is _builtin_shared
        assert resolved.commands["extra"] is plugin_extra_holder[0]
        assert root.get_command(ctx, "lazygrp") is resolved
        assert "extra" not in _builtin_group.commands


def test_unified_vtb_db_lazy_stub_auto_detection_and_backend_disambiguation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Unified ``vtb db`` is lazy, removes top-level ``sqlspec``, auto-detects unique plugins, and disambiguates."""
    root = _build_cli()
    assert "db" in root._lazy_subcommands
    assert "sqlspec" not in root._lazy_subcommands

    sqlspec_app = Vertebra(
        plugins=[
            SQLSpecPlugin(
                SQLiteSyncConfig(
                    path=":memory:",
                    bind_key="only_sqlspec",
                    share_pool=False,
                    migration_config={"enabled": True, "script_location": "migrations"},
                )
            )
        ]
    )
    alchemy_app = Vertebra(
        plugins=[
            AlchemyPlugin(config=AsyncAlchemyConfig(connection_string="sqlite:///:memory:", bind_key="only_alchemy"))
        ]
    )
    both_app = Vertebra(
        plugins=[
            SQLSpecPlugin(
                SQLiteSyncConfig(
                    path=":memory:",
                    bind_key="dual_sqlspec",
                    share_pool=False,
                    migration_config={"enabled": True, "script_location": "migrations"},
                )
            ),
            AlchemyPlugin(config=AsyncAlchemyConfig(connection_string="sqlite:///:memory:", bind_key="dual_alchemy")),
        ]
    )

    for mod_name, target_app in (
        ("_test_unified_db_sqlspec", sqlspec_app),
        ("_test_unified_db_alchemy", alchemy_app),
        ("_test_unified_db_both", both_app),
    ):
        mod = types.ModuleType(mod_name)
        cast("Any", mod).app = target_app
        monkeypatch.setitem(sys.modules, mod_name, mod)

    runner = CliRunner()

    sqlspec_res = runner.invoke(_build_cli(), ["--app", "_test_unified_db_sqlspec:app", "db", "show-config"])
    assert sqlspec_res.exit_code == 0, sqlspec_res.output
    assert "only_sqlspec" in sqlspec_res.output

    removed_res = runner.invoke(_build_cli(), ["--app", "_test_unified_db_sqlspec:app", "sqlspec", "show-config"])
    assert removed_res.exit_code != 0

    alchemy_res = runner.invoke(_build_cli(), ["--app", "_test_unified_db_alchemy:app", "db", "show-config"])
    assert alchemy_res.exit_code == 0, alchemy_res.output
    assert "only_alchemy" in alchemy_res.output

    ambiguous_res = runner.invoke(_build_cli(), ["--app", "_test_unified_db_both:app", "db", "show-config"])
    assert ambiguous_res.exit_code != 0
    assert "--backend" in ambiguous_res.output

    disamb_sqlspec = runner.invoke(
        _build_cli(), ["--app", "_test_unified_db_both:app", "db", "--backend", "sqlspec", "show-config"]
    )
    assert disamb_sqlspec.exit_code == 0, disamb_sqlspec.output
    assert "dual_sqlspec" in disamb_sqlspec.output

    disamb_alchemy = runner.invoke(
        _build_cli(), ["--app", "_test_unified_db_both:app", "db", "--backend", "alchemy", "show-config"]
    )
    assert disamb_alchemy.exit_code == 0, disamb_alchemy.output
    assert "dual_alchemy" in disamb_alchemy.output

    standalone = VertebraExtensionGroup(name="vtb")
    SQLSpecPlugin(SQLiteSyncConfig(path=":memory:", share_pool=False)).on_cli_init(standalone)
    AlchemyPlugin(config=AsyncAlchemyConfig(connection_string="sqlite:///:memory:")).on_cli_init(standalone)
    db_cmd = standalone.commands["db"]
    assert isinstance(db_cmd, DatabaseCLIGroup)
    assert db_cmd.registered_backends == frozenset({"sqlspec", "alchemy"})
    assert "sqlspec" not in standalone.commands


@pytest.mark.parametrize(
    ("blocked_module", "expected_package"),
    [
        pytest.param("sqlspec", "sqlspec", id="missing-sqlspec"),
        pytest.param("sqlspec.cli", "sqlspec[cli]", id="missing-sqlspec-cli-extra"),
    ],
)
def test_sqlspec_cli_distinguishes_missing_package_from_missing_cli_extra(
    blocked_module: str,
    expected_package: str,
) -> None:
    """Missing ``sqlspec`` vs missing ``sqlspec[cli]`` raises distinct MissingDependencyError packages."""
    script = (
        "import importlib.abc, sys\n"
        f"blocked = {blocked_module!r}\n"
        "class _Block(importlib.abc.MetaPathFinder):\n"
        "    def find_spec(self, fullname, path, target=None):\n"
        "        if fullname == blocked or fullname.startswith(blocked + '.'):\n"
        "            raise ImportError(f'blocked {fullname}')\n"
        "        return None\n"
        "sys.meta_path.insert(0, _Block())\n"
        "from vertebra.typing import MissingDependencyError\n"
        "try:\n"
        "    import vertebra.cli.sqlspec\n"
        "except MissingDependencyError as exc:\n"
        f"    assert exc.install_package == {expected_package!r}, exc.install_package\n"
        "else:\n"
        "    raise AssertionError('Expected MissingDependencyError')\n"
    )
    proc = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=False)
    assert proc.returncode == 0, proc.stderr


@pytest.mark.parametrize(
    ("template", "db", "expected_deps"),
    [
        pytest.param("default", "none", ["vertebra-server"], id="default-none"),
        pytest.param("default", "sqlite", ["vertebra-server", "vertebra-sqlite", "sqlspec"], id="default-sqlite"),
        pytest.param("default", "postgres", ["vertebra-server", "vertebra-postgres", "sqlspec"], id="default-postgres"),
        pytest.param("web", "none", ["vertebra-server", "vertebra-bundler"], id="web-none"),
        pytest.param(
            "web",
            "sqlite",
            ["vertebra-server", "vertebra-bundler", "vertebra-sqlite", "sqlspec"],
            id="web-sqlite",
        ),
    ],
)
def test_vtb_init_scaffolds_complete_project(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    template: str,
    db: str,
    expected_deps: list[str],
) -> None:
    """``vtb init`` validates choices and emits pyproject, .gitignore, tests, and runnable app.py."""
    runner = CliRunner()
    project_dir = tmp_path / f"demo_{template}_{db}"
    result = runner.invoke(init_command, [str(project_dir), "--template", template, "--db", db])
    assert result.exit_code == 0, result.output

    pyproject = tomllib.loads((project_dir / "pyproject.toml").read_text(encoding="utf-8"))
    assert pyproject["project"]["requires-python"] == ">=3.12"
    assert pyproject["project"]["dependencies"] == expected_deps
    assert pyproject["tool"]["uv"]["package"] is False
    assert pyproject["tool"]["vertebra"]["app"] == "app:app"
    assert (project_dir / ".gitignore").is_file()
    assert (project_dir / "tests" / "test_app.py").is_file()

    app_source = (project_dir / "app.py").read_text(encoding="utf-8")
    assert "app.static(" not in app_source
    if template == "web":
        assert (project_dir / "index.html").is_file()
        assert (project_dir / "src" / "main.ts").is_file()
        assert (project_dir / "package.json").is_file()
        assert pyproject["tool"]["vertebra"]["entry"] == "src/main.ts"
        assert pyproject["tool"]["vertebra"]["outdir"] == "dist"
        assert "StaticFilesPlugin" in app_source

    if db != "postgres":
        (project_dir / "dist").mkdir(exist_ok=True)
        monkeypatch.syspath_prepend(str(project_dir))
        monkeypatch.delitem(sys.modules, "app", raising=False)
        try:
            loaded = importlib.import_module("app")
            assert isinstance(loaded.app, Vertebra)
            if template == "web":
                assert any(type(p).__name__ == "StaticFilesPlugin" for p in loaded.app.plugins)
                index_resp = loaded.index()
                assert isinstance(index_resp, Response)
                assert index_resp.status == 200
                headers = {k.lower(): v for k, v in index_resp.headers}
                assert b"text/html" in headers[b"content-type"]
                assert bytes(index_resp.body) == (project_dir / "index.html").read_bytes()
            if db == "sqlite":
                assert any(type(p).__name__ == "SQLSpecPlugin" for p in loaded.app.plugins)
        finally:
            sys.modules.pop("app", None)


@pytest.mark.parametrize(
    ("args", "expected_fragment"),
    [
        pytest.param(["--template", "invalid"], "Invalid value for '--template'", id="bad-template"),
        pytest.param(["--db", "oracle"], "Invalid value for '--db'", id="bad-db"),
    ],
)
def test_vtb_init_rejects_invalid_choices(tmp_path: Path, args: list[str], expected_fragment: str) -> None:
    """``vtb init`` rejects unknown ``--template`` and ``--db`` values via click.Choice."""
    runner = CliRunner()
    result = runner.invoke(init_command, [str(tmp_path / "bad_proj"), *args])
    assert result.exit_code == 2
    assert expected_fragment in result.output


def test_db_plugins_on_cli_init_stays_lazy_without_sqlspec_cli_or_alchemy_cli() -> None:
    """SQLSpecPlugin and AlchemyPlugin on_cli_init register lazy db backends without importing CLI modules."""
    script = (
        "import importlib.abc, sys, types\n"
        "import click\n"
        "from click.testing import CliRunner\n"
        "class _Block(importlib.abc.MetaPathFinder):\n"
        "    def find_spec(self, fullname, path, target=None):\n"
        "        if fullname in ('sqlspec.cli', 'vertebra.cli.sqlspec', 'vertebra.cli.alchemy') "
        "or fullname.startswith('sqlspec.cli.'):\n"
        "            raise ImportError(f'blocked {fullname}')\n"
        "        return None\n"
        "sys.meta_path.insert(0, _Block())\n"
        "from vertebra import Vertebra\n"
        "from vertebra.cli import _build_cli\n"
        "from vertebra.cli.db import DatabaseCLIGroup\n"
        "from vertebra.cli.plugin_registry import VertebraExtensionGroup\n"
        "from vertebra.extensions.alchemy import AlchemyPlugin, AsyncAlchemyConfig\n"
        "from vertebra.extensions.sqlspec import SQLiteSyncConfig, SQLSpecPlugin\n"
        "class _PingPlugin:\n"
        "    def on_cli_init(self, cli_group: click.Group) -> None:\n"
        "        @cli_group.command('ping')\n"
        "        def _ping() -> None:\n"
        "            click.echo('pong')\n"
        "sqlspec_plugin = SQLSpecPlugin(SQLiteSyncConfig(path=':memory:', share_pool=False))\n"
        "alchemy_plugin = AlchemyPlugin(config=AsyncAlchemyConfig(connection_string='sqlite:///:memory:'))\n"
        "standalone = VertebraExtensionGroup(name='vtb')\n"
        "sqlspec_plugin.on_cli_init(standalone)\n"
        "alchemy_plugin.on_cli_init(standalone)\n"
        "db_cmd = standalone.commands['db']\n"
        "assert isinstance(db_cmd, DatabaseCLIGroup)\n"
        "assert db_cmd.registered_backends == frozenset({'sqlspec', 'alchemy'})\n"
        "assert 'vertebra.cli.sqlspec' not in sys.modules\n"
        "assert 'vertebra.cli.alchemy' not in sys.modules\n"
        "mod = types.ModuleType('_test_lazy_sqlspec_help_app')\n"
        "mod.app = Vertebra(plugins=[sqlspec_plugin, alchemy_plugin, _PingPlugin()])\n"
        "sys.modules['_test_lazy_sqlspec_help_app'] = mod\n"
        "root = _build_cli()\n"
        "with click.Context(root, info_name='vtb') as ctx:\n"
        "    ctx.params['app_path'] = '_test_lazy_sqlspec_help_app:app'\n"
        "    names = root.list_commands(ctx)\n"
        "    assert 'db' in names and 'ping' in names\n"
        "res = CliRunner().invoke(_build_cli(), ['--app', '_test_lazy_sqlspec_help_app:app', 'ping'])\n"
        "assert res.exit_code == 0, res.output\n"
        "assert 'pong' in res.output\n"
        "assert 'vertebra.cli.sqlspec' not in sys.modules\n"
        "assert 'vertebra.cli.alchemy' not in sys.modules\n"
        "assert 'sqlspec.cli' not in sys.modules\n"
    )
    proc = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=False)
    assert proc.returncode == 0, proc.stderr


def test_vtb_db_command_app_and_app_dir_overrides_ignore_cwd_registered_backends(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Command-level ``vtb db --app`` and ``--app-dir`` detect backends solely from the overridden app."""
    cwd_dir = tmp_path / "cwd_alchemy"
    cwd_dir.mkdir()
    (cwd_dir / "app.py").write_text(
        "from vertebra import Vertebra\n"
        "from vertebra.extensions.alchemy import AlchemyPlugin, AsyncAlchemyConfig\n"
        "app = Vertebra(\n"
        "    plugins=[AlchemyPlugin(config=AsyncAlchemyConfig(connection_string='sqlite:///:memory:', bind_key='cwd_alchemy'))]\n"
        ")\n",
        encoding="utf-8",
    )

    other_dir = tmp_path / "other_sqlspec"
    other_dir.mkdir()
    (other_dir / "pyproject.toml").write_text(
        '[tool.vertebra]\napp = "other_sqlspec_mod:app"\n',
        encoding="utf-8",
    )
    (other_dir / "other_sqlspec_mod.py").write_text(
        "from vertebra import Vertebra\n"
        "from vertebra.extensions.sqlspec import SQLiteSyncConfig, SQLSpecPlugin\n"
        "app = Vertebra(\n"
        "    plugins=[\n"
        "        SQLSpecPlugin(\n"
        "            SQLiteSyncConfig(\n"
        "                path=':memory:',\n"
        "                bind_key='dir_sqlspec',\n"
        "                share_pool=False,\n"
        "                migration_config={'enabled': True, 'script_location': 'migrations'},\n"
        "            )\n"
        "        )\n"
        "    ]\n"
        ")\n",
        encoding="utf-8",
    )

    cmd_sqlspec_mod = types.ModuleType("_test_cmd_override_sqlspec")
    cast("Any", cmd_sqlspec_mod).app = Vertebra(
        plugins=[
            SQLSpecPlugin(
                SQLiteSyncConfig(
                    path=":memory:",
                    bind_key="cmd_sqlspec",
                    share_pool=False,
                    migration_config={"enabled": True, "script_location": "migrations"},
                )
            )
        ]
    )
    plain_mod = types.ModuleType("_test_cmd_override_plain")
    cast("Any", plain_mod).app = Vertebra()

    monkeypatch.setitem(sys.modules, "_test_cmd_override_sqlspec", cmd_sqlspec_mod)
    monkeypatch.setitem(sys.modules, "_test_cmd_override_plain", plain_mod)
    monkeypatch.delitem(sys.modules, "app", raising=False)
    monkeypatch.delitem(sys.modules, "other_sqlspec_mod", raising=False)
    monkeypatch.chdir(cwd_dir)
    monkeypatch.delenv("VERTEBRA_APP", raising=False)
    monkeypatch.delenv("VERTEBRA_DB_BACKEND", raising=False)
    monkeypatch.delenv("SQLSPEC_CONFIG", raising=False)
    monkeypatch.delenv("ALCHEMY_CONFIG", raising=False)

    runner = CliRunner()
    try:
        override_app_res = runner.invoke(
            _build_cli(),
            ["db", "--app", "_test_cmd_override_sqlspec:app", "show-config"],
        )
        assert override_app_res.exit_code == 0, override_app_res.output
        assert "cmd_sqlspec" in override_app_res.output
        assert "cwd_alchemy" not in override_app_res.output

        override_dir_res = runner.invoke(
            _build_cli(),
            ["db", "--app-dir", str(other_dir), "show-config"],
        )
        assert override_dir_res.exit_code == 0, override_dir_res.output
        assert "dir_sqlspec" in override_dir_res.output
        assert "cwd_alchemy" not in override_dir_res.output

        plain_res = runner.invoke(
            _build_cli(),
            ["db", "--app", "_test_cmd_override_plain:app", "show-config"],
        )
        assert plain_res.exit_code != 0
        assert "No database backend could be detected" in plain_res.output
    finally:
        sys.modules.pop("app", None)
        sys.modules.pop("other_sqlspec_mod", None)


@pytest.mark.parametrize(
    ("backend", "via_env"),
    [
        pytest.param("sqlspec", False, id="flag-sqlspec"),
        pytest.param("sqlspec", True, id="env-sqlspec"),
        pytest.param("alchemy", False, id="flag-alchemy"),
        pytest.param("alchemy", True, id="env-alchemy"),
    ],
)
def test_vtb_db_explicit_backend_still_resolves_command_app_override(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    backend: str,
    via_env: bool,
) -> None:
    """Explicit ``--backend`` or ``VERTEBRA_DB_BACKEND`` still loads command-level ``--app`` before context setup."""
    cwd_dir = tmp_path / "cwd_other"
    cwd_dir.mkdir()
    (cwd_dir / "app.py").write_text(
        "from vertebra import Vertebra\n"
        "from vertebra.extensions.alchemy import AlchemyPlugin, AsyncAlchemyConfig\n"
        "from vertebra.extensions.sqlspec import SQLiteSyncConfig, SQLSpecPlugin\n"
        "app = Vertebra(\n"
        "    plugins=[\n"
        "        SQLSpecPlugin(\n"
        "            SQLiteSyncConfig(\n"
        "                path=':memory:',\n"
        "                bind_key='stale_cwd_sqlspec',\n"
        "                share_pool=False,\n"
        "                migration_config={'enabled': True, 'script_location': 'migrations'},\n"
        "            )\n"
        "        ),\n"
        "        AlchemyPlugin(config=AsyncAlchemyConfig(connection_string='sqlite:///:memory:', bind_key='stale_cwd_alchemy')),\n"
        "    ]\n"
        ")\n",
        encoding="utf-8",
    )

    target_mod = types.ModuleType(f"_test_explicit_backend_{backend}_{via_env}")
    if backend == "sqlspec":
        cast("Any", target_mod).app = Vertebra(
            plugins=[
                SQLSpecPlugin(
                    SQLiteSyncConfig(
                        path=":memory:",
                        bind_key="override_target_sqlspec",
                        share_pool=False,
                        migration_config={"enabled": True, "script_location": "migrations"},
                    )
                )
            ]
        )
        expected_key = "override_target_sqlspec"
        stale_key = "stale_cwd_sqlspec"
    else:
        cast("Any", target_mod).app = Vertebra(
            plugins=[
                AlchemyPlugin(
                    config=AsyncAlchemyConfig(
                        connection_string="sqlite:///:memory:",
                        bind_key="override_target_alchemy",
                    )
                )
            ]
        )
        expected_key = "override_target_alchemy"
        stale_key = "stale_cwd_alchemy"

    monkeypatch.setitem(sys.modules, target_mod.__name__, target_mod)
    monkeypatch.delitem(sys.modules, "app", raising=False)
    monkeypatch.chdir(cwd_dir)
    monkeypatch.delenv("VERTEBRA_APP", raising=False)
    monkeypatch.delenv("SQLSPEC_CONFIG", raising=False)
    monkeypatch.delenv("ALCHEMY_CONFIG", raising=False)
    if via_env:
        monkeypatch.setenv("VERTEBRA_DB_BACKEND", backend)
        args = ["db", "--app", f"{target_mod.__name__}:app", "show-config"]
    else:
        monkeypatch.delenv("VERTEBRA_DB_BACKEND", raising=False)
        args = ["db", "--backend", backend, "--app", f"{target_mod.__name__}:app", "show-config"]

    try:
        res = CliRunner().invoke(_build_cli(), args)
        assert res.exit_code == 0, res.output
        assert expected_key in res.output
        assert stale_key not in res.output
    finally:
        sys.modules.pop("app", None)


def test_vtb_db_alchemy_config_option_skips_plugin_configs_and_survives_cmd_app_override(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``prepare_alchemy_cli_context`` skips plugin configs when ``config_path`` is set, matching SQLSpec."""
    plugin_app = Vertebra(
        plugins=[
            AlchemyPlugin(config=AsyncAlchemyConfig(connection_string="sqlite:///:memory:", bind_key="from_plugin_app"))
        ]
    )
    app_mod = types.ModuleType("_test_alchemy_cfg_override_app")
    cast("Any", app_mod).app = plugin_app
    cfg_mod = types.ModuleType("_test_alchemy_cfg_override_target")
    cast("Any", cfg_mod).override_cfg = AsyncAlchemyConfig(
        connection_string="sqlite:///:memory:",
        bind_key="from_explicit_config",
    )
    monkeypatch.setitem(sys.modules, "_test_alchemy_cfg_override_app", app_mod)
    monkeypatch.setitem(sys.modules, "_test_alchemy_cfg_override_target", cfg_mod)
    monkeypatch.delenv("ALCHEMY_CONFIG", raising=False)
    monkeypatch.delenv("VERTEBRA_DB_BACKEND", raising=False)

    root_cmd = click.Group("vtb")
    with click.Context(root_cmd) as ctx:
        ctx.obj = {
            "app": types.SimpleNamespace(app=plugin_app, app_path="_test_alchemy_cfg_override_app:app"),
            "config_path": "_test_alchemy_cfg_override_target:override_cfg",
        }
        prepare_alchemy_cli_context(ctx)
        assert "configs" not in ctx.obj

    runner = CliRunner()
    root_app_res = runner.invoke(
        _build_cli(),
        [
            "--app",
            "_test_alchemy_cfg_override_app:app",
            "db",
            "--config",
            "_test_alchemy_cfg_override_target:override_cfg",
            "show-config",
        ],
    )
    assert root_app_res.exit_code == 0, root_app_res.output
    assert "from_explicit_config" in root_app_res.output
    assert "from_plugin_app" not in root_app_res.output

    cmd_app_res = runner.invoke(
        _build_cli(),
        [
            "db",
            "--app",
            "_test_alchemy_cfg_override_app:app",
            "--config",
            "_test_alchemy_cfg_override_target:override_cfg",
            "show-config",
        ],
    )
    assert cmd_app_res.exit_code == 0, cmd_app_res.output
    assert "from_explicit_config" in cmd_app_res.output
    assert "from_plugin_app" not in cmd_app_res.output
