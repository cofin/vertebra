"""CLI smoke tests."""

import importlib
import logging
import os
import stat
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import click
import pytest
from click.testing import CliRunner

from vertebra import Vertebra
from vertebra.cli import _build_cli, cli
from vertebra.cli.db import DatabaseCLIGroup
from vertebra.cli.errors import EXIT_CONFIG_ERROR, EXIT_STARTUP_FAILURE
from vertebra.cli.launch import write_text_atomic
from vertebra.telemetry.logging_setup import configure_logging as real_configure_logging
from vertebra.utils.serializers import decode_json


def test_cli_help_shows_commands(runner: CliRunner) -> None:
    """Verify ``vtb --help`` lists ``run``, ``dev``, ``init``, and ``js``."""
    result = runner.invoke(cli, ["--help"])
    assert result.exit_code == 0, result.output
    assert "run" in result.output
    assert "dev" in result.output
    assert "init" in result.output
    assert "js" in result.output


def test_cli_tree_enforces_no_single_command_groups_or_deep_nesting() -> None:
    """Enforce PY-15 anti-sprawl invariants across the built-in ``vtb`` Click command tree."""
    allowed_nested_groups: frozenset[tuple[str, ...]] = frozenset({("ai", "models")})
    removed_top_level = {"flask", "security", "sqlspec"}
    fresh_cli = _build_cli()
    root_ctx = click.Context(fresh_cli, info_name="vtb")
    top_names = set(fresh_cli.list_commands(root_ctx))
    assert removed_top_level.isdisjoint(top_names)
    assert "db" in top_names

    def _audit(group: click.Group, ctx: click.Context, path: tuple[str, ...]) -> None:
        names = group.list_commands(ctx)
        if path and not isinstance(group, DatabaseCLIGroup):
            assert len(names) >= 2, f"Single-command CLI group is forbidden: {' '.join(path)}"
        for name in names:
            cmd = group.get_command(ctx, name)
            assert cmd is not None
            child_path = (*path, name)
            if isinstance(cmd, click.Group):
                if len(child_path) > 1:
                    assert child_path in allowed_nested_groups, (
                        f"Unexpected nested CLI subgroup {' '.join(child_path)!r}; keep vtb shallow (PY-15)."
                    )
                _audit(cmd, click.Context(cmd, info_name=name, parent=ctx), child_path)

    _audit(fresh_cli, root_ctx, ())


def test_cli_version(runner: CliRunner) -> None:
    """Verify ``vtb --version`` prints a version string."""
    result = runner.invoke(cli, ["--version"])
    assert result.exit_code == 0, result.output
    assert any(ch.isdigit() for ch in result.output)


@pytest.mark.parametrize(
    "option",
    ["--host", "--port", "--workers", "--asgi", "--no-banner"],
    ids=["host", "port", "workers", "asgi", "no-banner"],
)
def test_run_help_shows_options(runner: CliRunner, option: str) -> None:
    """Verify ``vtb run --help`` displays key options."""
    result = runner.invoke(cli, ["run", "--help"])
    assert result.exit_code == 0, result.output
    assert option in result.output, f"Expected {option!r} in help output"


@pytest.mark.parametrize(
    "option",
    ["--host", "--port", "--log-level", "--asgi", "--no-reload", "--no-banner", "--verbose"],
    ids=["host", "port", "log-level", "asgi", "no-reload", "no-banner", "verbose"],
)
def test_dev_help_shows_options(runner: CliRunner, option: str) -> None:
    """Verify ``vtb dev --help`` displays development mode help and dev-specific options."""
    result = runner.invoke(cli, ["dev", "--help"])
    assert result.exit_code == 0, result.output
    assert "development mode" in result.output.lower()
    assert option in result.output, f"Expected {option!r} in help output"


def test_run_command_has_no_dev_flag(runner: CliRunner) -> None:
    """Verify the run command does not have a ``--dev`` flag."""
    result = runner.invoke(cli, ["run", "--help"])
    assert result.exit_code == 0, result.output
    assert "--dev" not in result.output


def test_run_sets_topology_env(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    register_stub_app: Callable[..., Vertebra],
    fake_supervisor: Callable[..., dict[str, Any]],
) -> None:
    """Verify ``vtb run`` sets ``VERTEBRA_TOPOLOGY`` and resolves workers."""
    run_module = importlib.import_module("vertebra.cli.run")
    launch_module = importlib.import_module("vertebra.cli.launch")
    register_stub_app("sample_app")
    captured = fake_supervisor(run_module)
    monkeypatch.setattr(run_module, "render_banner", lambda **kwargs: None)
    monkeypatch.setattr(launch_module, "is_free_threaded_runtime", lambda: False)

    runner.invoke(cli, ["run", "sample_app:app", "--no-banner"])
    assert captured["env"]["VERTEBRA_TOPOLOGY"] == "embedded"
    assert captured["env"]["VERTEBRA_WORKERS"] == "0"

    runner.invoke(cli, ["run", "sample_app:app", "--topology", "shm", "--no-banner"])
    assert captured["env"]["VERTEBRA_TOPOLOGY"] == "shm"
    assert captured["env"]["VERTEBRA_WORKERS"] == "1"

    runner.invoke(cli, ["run", "sample_app:app", "--workers", "4", "--no-banner"])
    assert captured["env"]["VERTEBRA_TOPOLOGY"] == "shm"
    assert captured["env"]["VERTEBRA_WORKERS"] == "4"

    runner.invoke(cli, ["run", "sample_app:app", "--workers", "4", "--topology", "embedded", "--no-banner"])
    assert captured["env"]["VERTEBRA_TOPOLOGY"] == "embedded"
    assert captured["env"]["VERTEBRA_WORKERS"] == "4"

    monkeypatch.setattr(launch_module, "is_free_threaded_runtime", lambda: True)
    runner.invoke(cli, ["run", "sample_app:app", "--workers", "4", "--no-banner"])
    assert captured["env"]["VERTEBRA_TOPOLOGY"] == "embedded"
    assert captured["env"]["VERTEBRA_WORKERS"] == "4"

    runner.invoke(cli, ["run", "sample_app:app", "--threads", "8", "--no-banner"])
    assert captured["env"]["VERTEBRA_THREADS"] == "8"


def test_dev_sets_vertebra_dev_env(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    register_stub_app: Callable[..., Vertebra],
    fake_supervisor: Callable[..., dict[str, Any]],
) -> None:
    """Verify ``vtb dev`` sets ``VERTEBRA_DEV=1`` and starts with a single worker."""
    dev_module = importlib.import_module("vertebra.cli.dev")
    register_stub_app("sample_app")
    captured = fake_supervisor(dev_module)
    monkeypatch.setattr(dev_module, "render_banner", lambda **kwargs: None)
    monkeypatch.setattr(dev_module, "_start_frontend_dev", lambda *args, **kwargs: (None, None))

    result = runner.invoke(cli, ["dev", "sample_app:app", "--no-banner"])

    assert result.exit_code == 0, result.output
    assert captured["env"]["VERTEBRA_DEV"] == "1"
    assert captured["env"]["VERTEBRA_WORKERS"] == "1"


_LOGGING_ENV_KEYS = (
    "VERTEBRA_LOG_LEVEL",
    "VERTEBRA_LOG_FORMAT",
    "VERTEBRA_ACCESS_LOG",
    "VERTEBRA_ACCESS_LOG_FORMAT",
)

_PYPROJECT_QUIET_JSON = """
[tool.vertebra.logging]
level = "warning"
format = "json"
access_log_enabled = false
"""

_PYPROJECT_DEBUG_JSON = """
[tool.vertebra.logging]
level = "debug"
format = "json"
access_log_enabled = false
access_log_format = "json"
"""

_FAILING_APP_SOURCE = """
import contextlib

from vertebra import Vertebra


class FailingPlugin:
    @contextlib.contextmanager
    def server_lifespan(self, app):
        raise RuntimeError("db unreachable")
        yield


app = Vertebra(plugins=[FailingPlugin()])
"""

_HEALTHY_APP_SOURCE = """
import contextlib

from vertebra import Vertebra


class HealthyPlugin:
    @contextlib.contextmanager
    def server_lifespan(self, app):
        yield


app = Vertebra(plugins=[HealthyPlugin()])


@app.get("/ping")
def ping() -> str:
    return "pong"
"""


@pytest.fixture
def launch(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    register_stub_app: Callable[..., Vertebra],
    fake_supervisor: Callable[..., dict[str, Any]],
) -> dict[str, Any]:
    """Stub the server launch seams of ``vtb run`` and ``vtb dev`` inside an empty project directory."""
    captured = fake_supervisor("vertebra.cli.run", "vertebra.cli.dev")
    captured["banners"] = []
    real_render_banner = importlib.import_module("vertebra.cli.banner").render_banner

    def recording_render_banner(**kwargs: Any) -> None:
        captured["banners"].append(kwargs)
        real_render_banner(**kwargs)

    for module_name in ("vertebra.cli.run", "vertebra.cli.dev"):
        monkeypatch.setattr(importlib.import_module(module_name), "render_banner", recording_render_banner)
    monkeypatch.setattr(
        importlib.import_module("vertebra.cli.dev"), "_start_frontend_dev", lambda *args, **kwargs: (None, None)
    )
    monkeypatch.setattr(
        importlib.import_module("vertebra.cli.workers"), "execute_worker_cli", lambda *args, **kwargs: 0
    )
    for key in _LOGGING_ENV_KEYS:
        monkeypatch.delenv(key, raising=False)
    register_stub_app("sample_app")
    monkeypatch.chdir(tmp_path)
    monkeypatch.syspath_prepend(str(tmp_path))
    return captured


@pytest.fixture
def dev_launch(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    register_stub_app: Callable[..., Vertebra],
    fake_supervisor: Callable[..., dict[str, Any]],
) -> dict[str, Any]:
    """Stub the ``vtb dev`` launch seams inside an empty project directory."""
    dev_module = importlib.import_module("vertebra.cli.dev")
    captured = fake_supervisor(dev_module)

    def fake_configure_logging(**kwargs: Any) -> None:
        captured["logging"] = kwargs

    monkeypatch.setattr(dev_module, "configure_logging", fake_configure_logging)
    monkeypatch.setattr(dev_module, "_start_frontend_dev", lambda *args, **kwargs: (None, None))
    for key in _LOGGING_ENV_KEYS:
        monkeypatch.delenv(key, raising=False)
    register_stub_app("sample_app")
    monkeypatch.chdir(tmp_path)
    return captured


@pytest.mark.parametrize("command", ["run", "dev"])
@pytest.mark.parametrize(
    "option", ["--log-level", "--log-format", "--access-log", "--no-access-log", "--access-log-format"]
)
def test_help_shows_logging_options(runner: CliRunner, command: str, option: str) -> None:
    """Verify ``vtb run --help`` and ``vtb dev --help`` list the logging options."""
    result = runner.invoke(cli, [command, "--help"])
    assert result.exit_code == 0, result.output
    assert option in result.output, f"Expected {option!r} in {command} --help output"


@pytest.mark.parametrize("command", ["run", "dev"])
@pytest.mark.parametrize(
    ("pyproject", "inherited", "args", "expected", "absent"),
    [
        (
            _PYPROJECT_QUIET_JSON,
            {},
            ["--log-level", "debug", "--log-format", "plain", "--access-log"],
            {"VERTEBRA_LOG_LEVEL": "debug", "VERTEBRA_LOG_FORMAT": "plain", "VERTEBRA_ACCESS_LOG": "1"},
            ("VERTEBRA_ACCESS_LOG_FORMAT",),
        ),
        (
            _PYPROJECT_DEBUG_JSON,
            {"VERTEBRA_LOG_LEVEL": "error"},
            [],
            {
                "VERTEBRA_LOG_LEVEL": "debug",
                "VERTEBRA_LOG_FORMAT": "json",
                "VERTEBRA_ACCESS_LOG": "0",
                "VERTEBRA_ACCESS_LOG_FORMAT": "json",
            },
            (),
        ),
        (
            None,
            {"VERTEBRA_LOG_LEVEL": "debug", "VERTEBRA_LOG_FORMAT": "json"},
            [],
            {"VERTEBRA_LOG_LEVEL": "debug", "VERTEBRA_LOG_FORMAT": "json"},
            ("VERTEBRA_ACCESS_LOG", "VERTEBRA_ACCESS_LOG_FORMAT"),
        ),
        (
            None,
            {},
            [],
            {"VERTEBRA_LOG_LEVEL": "info", "VERTEBRA_LOG_FORMAT": "auto"},
            ("VERTEBRA_ACCESS_LOG", "VERTEBRA_ACCESS_LOG_FORMAT"),
        ),
        (None, {}, ["--no-access-log"], {"VERTEBRA_ACCESS_LOG": "0"}, ("VERTEBRA_ACCESS_LOG_FORMAT",)),
        (
            None,
            {"VERTEBRA_ACCESS_LOG": "1"},
            ["--no-access-log", "--access-log-format", "json"],
            {"VERTEBRA_ACCESS_LOG": "0", "VERTEBRA_ACCESS_LOG_FORMAT": "json"},
            (),
        ),
        (
            None,
            {"VERTEBRA_ACCESS_LOG": "0", "VERTEBRA_ACCESS_LOG_FORMAT": "combined"},
            [],
            {"VERTEBRA_ACCESS_LOG": "0", "VERTEBRA_ACCESS_LOG_FORMAT": "combined"},
            (),
        ),
    ],
    ids=[
        "cli-over-pyproject",
        "pyproject-over-inherited-env",
        "inherited-env-preserved",
        "defaults",
        "no-access-log",
        "cli-over-inherited-access-log",
        "inherited-access-log-preserved",
    ],
)
def test_logging_option_precedence(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: "Path",
    launch: dict[str, Any],
    command: str,
    pyproject: str | None,
    inherited: dict[str, str],
    args: list[str],
    expected: dict[str, str],
    absent: tuple[str, ...],
) -> None:
    """Verify CLI flags beat ``[tool.vertebra.logging]``, which beats inherited ``VERTEBRA_LOG_*`` values."""
    if pyproject is not None:
        (tmp_path / "pyproject.toml").write_text(pyproject)
    for key, value in inherited.items():
        monkeypatch.setenv(key, value)

    result = runner.invoke(cli, [command, "sample_app:app", "--no-banner", *args])

    assert result.exit_code == 0, result.output
    env = launch["env"]
    assert {key: env.get(key) for key in expected} == expected
    assert [key for key in absent if key in env] == []


@pytest.mark.parametrize("command", ["run", "dev"])
def test_log_format_rejects_unknown_choice(runner: CliRunner, launch: dict[str, Any], command: str) -> None:
    """Verify ``--log-format`` rejects values outside auto, plain, json, and rich."""
    result = runner.invoke(cli, [command, "sample_app:app", "--log-format", "yaml"])

    assert result.exit_code == 2, result.output
    assert "env" not in launch


@pytest.mark.parametrize(
    ("args", "mode"),
    [
        (["run", "sample_app:app"], "serve"),
        (["run", "sample_app:app", "--worker-only"], "worker"),
        (["dev", "sample_app:app"], "dev"),
    ],
    ids=["run", "run-worker-only", "dev"],
)
def test_banner_is_silent_at_warning_level(
    runner: CliRunner, launch: dict[str, Any], args: list[str], mode: str
) -> None:
    """Verify the banner receives the effective log level and prints nothing at ``warning``."""
    result = runner.invoke(cli, [*args, "--log-level", "warning"])

    assert result.exit_code == 0, result.output
    assert [(banner["mode"], banner["log_level"]) for banner in launch["banners"]] == [(mode, "warning")]
    assert result.output.strip() == ""


@pytest.mark.parametrize(
    ("command", "args", "tls", "mode", "url"),
    [
        ("run", [], False, "serve", "http://127.0.0.1:8000"),
        ("run", ["--host", "::1", "--port", "9000"], False, "serve", "http://[::1]:9000"),
        ("run", ["--host", "0.0.0.0", "--port", "8443"], True, "serve", "https://0.0.0.0:8443"),
        ("dev", ["--host", "::1", "--port", "9000"], False, "dev", "http://[::1]:9000"),
    ],
    ids=["run-default", "run-ipv6", "run-tls", "dev-ipv6"],
)
def test_banner_receives_startup_summary(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: "Path",
    launch: dict[str, Any],
    command: str,
    args: list[str],
    tls: bool,
    mode: str,
    url: str,
) -> None:
    """Verify the banner renders a ``StartupSummary`` built from the resolved application and launch env."""
    module_name = f"healthy_startup_app_{command}"
    (tmp_path / f"{module_name}.py").write_text(_HEALTHY_APP_SOURCE)
    monkeypatch.delitem(sys.modules, module_name, raising=False)
    tls_args: list[str] = []
    if tls:
        cert, key = tmp_path / "cert.pem", tmp_path / "key.pem"
        cert.write_text("test-token-placeholder")
        key.write_text("test-token-placeholder")
        tls_args = ["--tls-cert", str(cert), "--tls-key", str(key)]

    result = runner.invoke(cli, [command, f"{module_name}:app", *args, *tls_args])
    sys.modules.pop(module_name, None)

    assert result.exit_code == 0, result.output
    assert len(launch["banners"]) == 1
    summary = launch["banners"][0]["summary"]
    assert (summary.mode, summary.url, summary.app_path) == (mode, url, f"{module_name}:app")
    assert summary.route_count == 1
    assert "HealthyPlugin" in summary.plugins
    assert summary.topology == launch["env"]["VERTEBRA_TOPOLOGY"]
    assert f"vertebra {mode} | {module_name}:app | {url}" in result.output
    assert "1 route" in result.output


_TLS_ENV_KEYS = ("VERTEBRA_TLS_CERT", "VERTEBRA_TLS_KEY", "VERTEBRA_TLS_PROFILE")


@pytest.fixture
def tls_files(monkeypatch: pytest.MonkeyPatch, tmp_path: "Path") -> "tuple[Path, Path]":
    """Create placeholder certificate and key files and clear inherited ``VERTEBRA_TLS_*`` values."""
    for key in _TLS_ENV_KEYS:
        monkeypatch.delenv(key, raising=False)
    cert, key_file = tmp_path / "cert.pem", tmp_path / "key.pem"
    cert.write_text("test-token-placeholder")
    key_file.write_text("test-token-placeholder")
    return cert, key_file


def test_run_help_shows_tls_profile_choices(runner: CliRunner) -> None:
    """Verify ``vtb run --help`` lists ``--tls-profile`` with its choices and default."""
    result = runner.invoke(cli, ["run", "--help"])

    assert result.exit_code == 0, result.output
    assert "--tls-profile [compatible|strict]" in result.output
    assert "[default: compatible]" in result.output


@pytest.mark.parametrize(
    ("with_tls", "inherited", "args", "expected"),
    [
        (False, None, [], "compatible"),
        (True, None, [], "compatible"),
        (True, None, ["--tls-profile", "compatible"], "compatible"),
        (True, None, ["--tls-profile", "strict"], "strict"),
        (True, None, ["--tls-profile", "STRICT"], "strict"),
        (True, "strict", [], "strict"),
        (True, "Strict", [], "strict"),
        (True, "", [], "compatible"),
        (True, "strict", ["--tls-profile", "compatible"], "compatible"),
        (False, "compatible", [], "compatible"),
    ],
    ids=[
        "default-plaintext",
        "default-tls",
        "explicit-compatible",
        "explicit-strict",
        "strict-any-case",
        "inherited-strict",
        "inherited-strict-any-case",
        "inherited-blank",
        "flag-over-inherited",
        "inherited-compatible-plaintext",
    ],
)
def test_run_forwards_tls_profile(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    launch: dict[str, Any],
    tls_files: "tuple[Path, Path]",
    with_tls: bool,
    inherited: str | None,
    args: list[str],
    expected: str,
) -> None:
    """Verify ``vtb run`` exports the flag, then inherited ``VERTEBRA_TLS_PROFILE``, then ``compatible``."""
    cert, key_file = tls_files
    if inherited is not None:
        monkeypatch.setenv("VERTEBRA_TLS_PROFILE", inherited)
    tls_args = ["--tls-cert", str(cert), "--tls-key", str(key_file)] if with_tls else []

    result = runner.invoke(cli, ["run", "sample_app:app", "--no-banner", *tls_args, *args])

    assert result.exit_code == 0, result.output
    env = launch["env"]
    assert env["VERTEBRA_TLS_PROFILE"] == expected
    assert ("VERTEBRA_TLS_CERT" in env, "VERTEBRA_TLS_KEY" in env) == (with_tls, with_tls)


def test_run_strict_tls_profile_accepts_inherited_certificate_and_key(
    runner: CliRunner, monkeypatch: pytest.MonkeyPatch, launch: dict[str, Any], tls_files: "tuple[Path, Path]"
) -> None:
    """Verify a certificate and key inherited from the environment satisfy ``--tls-profile strict``."""
    cert, key_file = tls_files
    monkeypatch.setenv("VERTEBRA_TLS_CERT", str(cert))
    monkeypatch.setenv("VERTEBRA_TLS_KEY", str(key_file))

    result = runner.invoke(cli, ["run", "sample_app:app", "--no-banner", "--tls-profile", "strict"])

    assert result.exit_code == 0, result.output
    env = launch["env"]
    assert (env["VERTEBRA_TLS_PROFILE"], env["VERTEBRA_TLS_CERT"], env["VERTEBRA_TLS_KEY"]) == (
        "strict",
        str(cert),
        str(key_file),
    )


@pytest.mark.parametrize(
    ("inherited", "args", "expected_error"),
    [
        (None, ["--tls-profile", "strict"], "--tls-profile strict requires both --tls-cert and --tls-key"),
        ("strict", [], "--tls-profile strict requires both --tls-cert and --tls-key"),
        (None, ["--tls-profile", "strict", "--tls-cert", "cert.pem"], "Both --tls-cert and --tls-key must be"),
        (None, ["--tls-profile", "modern"], "'modern' is not one of 'compatible', 'strict'"),
        ("modern", [], "'modern' is not one of 'compatible', 'strict'"),
    ],
    ids=[
        "strict-flag-plaintext",
        "strict-inherited-plaintext",
        "strict-cert-only",
        "unknown-flag",
        "unknown-inherited",
    ],
)
def test_run_rejects_unusable_tls_profile(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    launch: dict[str, Any],
    tls_files: "tuple[Path, Path]",
    inherited: str | None,
    args: list[str],
    expected_error: str,
) -> None:
    """Verify ``strict`` without a certificate and key, and unknown profile names, are usage errors."""
    if inherited is not None:
        monkeypatch.setenv("VERTEBRA_TLS_PROFILE", inherited)

    result = runner.invoke(cli, ["run", "sample_app:app", "--no-banner", *args])

    assert result.exit_code == 2, result.output
    assert expected_error in " ".join(result.output.split())
    assert "env" not in launch


@pytest.mark.parametrize(
    ("command", "args"),
    [("run", []), ("dev", ["--log-format", "plain"])],
    ids=["run", "dev"],
)
def test_parent_lifespan_failure_logs_once_and_exits_78(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: "Path",
    launch: dict[str, Any],
    command: str,
    args: list[str],
) -> None:
    """Verify a real ``Vertebra`` lifespan failure skips the banner, logs one traceback, and exits ``78``."""
    module_name = f"failing_startup_app_{command}"
    (tmp_path / f"{module_name}.py").write_text(_FAILING_APP_SOURCE)
    monkeypatch.delitem(sys.modules, module_name, raising=False)

    result = runner.invoke(cli, [command, f"{module_name}:app", *args])
    sys.modules.pop(module_name, None)

    assert result.exit_code == 78, result.output
    assert launch["banners"] == []
    assert "env" not in launch
    assert result.output.count("Application startup failed: db unreachable") == 1
    assert result.output.count("Traceback (most recent call last)") == 1
    assert result.output.count("RuntimeError: db unreachable") == 1


@pytest.mark.parametrize("command", ["run", "dev"])
def test_supervisor_failure_is_not_reported_as_startup_failure(
    runner: CliRunner, monkeypatch: pytest.MonkeyPatch, launch: dict[str, Any], command: str
) -> None:
    """Verify errors raised after the lifespan is entered keep their own exit path."""

    def failing_run_supervisor(**kwargs: Any) -> int:
        msg = "supervisor crashed"
        raise RuntimeError(msg)

    monkeypatch.setattr(importlib.import_module(f"vertebra.cli.{command}"), "run_supervisor", failing_run_supervisor)

    result = runner.invoke(cli, [command, "sample_app:app", "--no-banner"])

    assert result.exit_code != 78, result.output
    assert isinstance(result.exception, RuntimeError)
    assert "Application startup failed" not in result.output


@pytest.mark.parametrize(
    ("command", "args"),
    [("run", []), ("dev", ["--log-format", "plain"])],
    ids=["run", "dev"],
)
@pytest.mark.parametrize(
    ("mode", "source", "target_attr", "expected_detail"),
    [
        ("missing-module", None, "app", "No module named"),
        ("missing-attr", "other = 1\n", "app", "has no attribute 'app'"),
        (
            "factory-raises",
            "def create_app():\n    raise RuntimeError('factory boom')\n",
            "create_app",
            "factory boom",
        ),
        ("bad-syntax", "def broken(:\n", "app", "invalid syntax"),
    ],
    ids=["missing-module", "missing-attr", "factory-raises", "bad-syntax"],
)
def test_parent_import_and_factory_failures_exit_78(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: "Path",
    launch: dict[str, Any],
    command: str,
    args: list[str],
    mode: str,
    source: str | None,
    target_attr: str,
    expected_detail: str,
) -> None:
    """Verify missing modules, missing attrs, syntax errors, and failing factories exit ``78`` cleanly."""
    module_name = f"broken_{mode.replace('-', '_')}_{command}"
    if source is not None:
        (tmp_path / f"{module_name}.py").write_text(source, encoding="utf-8")
    monkeypatch.delitem(sys.modules, module_name, raising=False)

    result = runner.invoke(cli, [command, f"{module_name}:{target_attr}", *args])
    sys.modules.pop(module_name, None)

    assert result.exit_code == 78, result.output
    assert launch["banners"] == []
    assert "env" not in launch
    assert result.output.count("Application startup failed:") == 1
    assert result.output.count("Traceback (most recent call last)") == 1
    assert expected_detail in result.output


def test_run_stdio_broken_app_exits_78(runner: CliRunner, launch: dict[str, Any]) -> None:
    """Verify ``vtb run --stdio`` converts broken app import errors into ``EXIT_STARTUP_FAILURE``."""
    result = runner.invoke(cli, ["run", "broken_stdio_mod:app", "--stdio"])

    assert result.exit_code == 78, result.output
    assert "Failed to load application 'broken_stdio_mod:app'" in result.output
    assert "No module named 'broken_stdio_mod'" in result.output
    assert isinstance(result.exception, SystemExit)


@pytest.mark.parametrize(
    ("env_key", "env_val", "expected_msg"),
    [
        ("VERTEBRA_LOG_LEVEL", "verbose", "Unsupported log level"),
        ("VERTEBRA_LOG_FORMAT", "yaml", "Unsupported log format"),
    ],
    ids=["invalid-log-level", "invalid-log-format"],
)
def test_run_invalid_logging_env_exits_config_error(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    launch: dict[str, Any],
    env_key: str,
    env_val: str,
    expected_msg: str,
) -> None:
    """Verify invalid ``VERTEBRA_LOG_*`` env vars exit ``2`` with a ``CLIError``."""
    monkeypatch.setenv(env_key, env_val)

    result = runner.invoke(cli, ["run", "sample_app:app", "--no-banner"])

    assert result.exit_code == 2, result.output
    assert expected_msg in " ".join(result.output.split())
    assert "env" not in launch


@pytest.mark.parametrize(
    ("filename", "content", "expected_msg"),
    [
        ("invalid.toml", "not = [valid toml\n", "Invalid config file"),
        ("invalid.json", "{not-json", "Invalid config file"),
        ("missing.toml", None, "does not exist"),
        ("unsupported.yaml", "key: value\n", "Invalid config file"),
    ],
    ids=["invalid-toml", "invalid-json", "missing-file", "unsupported-ext"],
)
def test_run_invalid_config_file_exits_config_error(
    runner: CliRunner,
    tmp_path: "Path",
    launch: dict[str, Any],
    filename: str,
    content: str | None,
    expected_msg: str,
) -> None:
    """Verify invalid or unreadable ``--config`` files exit ``2`` with a ``CLIError``."""
    config_file = tmp_path / filename
    if content is not None:
        config_file.write_text(content, encoding="utf-8")

    result = runner.invoke(cli, ["run", "sample_app:app", "--no-banner", "--config", str(config_file)])

    assert result.exit_code == 2, result.output
    assert expected_msg in " ".join(result.output.split())
    assert "env" not in launch


def test_run_worker_only_passes_startup_summary_to_banner(
    runner: CliRunner,
    launch: dict[str, Any],
) -> None:
    """Verify ``vtb run --worker-only`` renders a populated ``StartupSummary``."""
    result = runner.invoke(
        cli,
        ["run", "sample_app:app", "--worker-only", "--health-host", "127.0.0.1", "--health-port", "9191"],
    )

    assert result.exit_code == 0, result.output
    assert len(launch["banners"]) == 1
    summary = launch["banners"][0]["summary"]
    assert summary is not None
    assert summary.app_path == "sample_app:app"
    assert summary.url == "http://127.0.0.1:9191"
    assert summary.mode == "worker"
    assert summary.topology == "worker"
    assert summary.workers == 1
    assert summary.threads == 1
    assert summary.interface == "worker"
    assert summary.loop == "auto"


def test_subcommand_with_broken_app_exits_config_error(runner: CliRunner, launch: dict[str, Any]) -> None:
    """Verify ``vtb --app broken:app info`` exits ``2`` with a concise application load error."""
    result = runner.invoke(cli, ["--app", "broken_subcmd_mod:app", "info"])

    assert result.exit_code == 2, result.output
    assert "Failed to load application 'broken_subcmd_mod:app'" in " ".join(result.output.split())


def test_root_getattr_raises_actionable_vertebra_server_hint(monkeypatch: pytest.MonkeyPatch) -> None:
    """Accessing a server-only export without vertebra.framework raises ModuleNotFoundError with install hint."""
    import vertebra

    monkeypatch.delattr(vertebra, "Vertebra", raising=False)
    monkeypatch.setitem(sys.modules, "vertebra.framework", None)
    monkeypatch.setitem(sys.modules, "vertebra.framework.app", None)
    with pytest.raises(ModuleNotFoundError, match=r"uv add vertebra-server"):
        vertebra.__getattr__("Vertebra")


@pytest.mark.parametrize(
    ("argv", "forbidden_modules"),
    [
        (["--version"], ("vertebra.cli.run", "vertebra.cli.convert", "vertebra.cli.doctor", "vertebra.cli.build")),
        (["doctor", "--help"], ("vertebra.cli.run", "vertebra.cli.convert", "vertebra.cli.build")),
        (["build", "--help"], ("vertebra.cli.run", "vertebra.cli.convert", "vertebra.cli.doctor")),
    ],
    ids=["version", "doctor-help", "build-help"],
)
def test_lazy_cli_startup_avoids_unrelated_subcommands_and_user_app(
    tmp_path: "Path",
    argv: list[str],
    forbidden_modules: tuple[str, ...],
) -> None:
    """Verify fresh Python subprocess CLI invocations load subcommands lazily and skip user app.py."""
    (tmp_path / "app.py").write_text("raise RuntimeError('user app must not be imported')\n", encoding="utf-8")
    probe = (
        "import json, sys\n"
        "from click.testing import CliRunner\n"
        "from vertebra.cli import cli\n"
        f"res = CliRunner().invoke(cli, {argv!r})\n"
        "print(json.dumps({'exit_code': res.exit_code, 'loaded': sorted(sys.modules.keys())}))\n"
    )
    proc = subprocess.run(
        [sys.executable, "-c", probe],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=True,
    )
    payload = decode_json(proc.stdout.splitlines()[-1])
    assert payload["exit_code"] == 0, proc.stdout + proc.stderr
    loaded = set(payload["loaded"])
    assert "app" not in loaded
    for forbidden in forbidden_modules:
        assert forbidden not in loaded, f"Unexpected eager import of {forbidden!r} for {argv!r}"


@pytest.mark.skipif(os.name == "nt", reason="POSIX permission bits are not enforced on Windows")
@pytest.mark.parametrize("mode", [0o600, 0o644, 0o750])
def test_write_text_atomic_preserves_existing_file_mode(tmp_path: "Path", mode: int) -> None:
    """Verify write_text_atomic keeps existing target permission bits and leaves no temp files."""
    target = tmp_path / "config.txt"
    target.write_text("initial", encoding="utf-8")
    target.chmod(mode)

    write_text_atomic(target, "updated")

    assert target.read_text(encoding="utf-8") == "updated"
    assert stat.S_IMODE(target.stat().st_mode) == mode
    assert list(tmp_path.glob(".config.txt.*.tmp")) == []


@pytest.mark.parametrize(
    ("stderr_is_tty", "inherited", "args", "access_log", "access_log_format"),
    [
        (True, {}, [], "1", "tty"),
        (True, {}, ["--no-access-log"], "0", None),
        (True, {}, ["--log-format", "json"], "1", None),
        (True, {}, ["--access-log-format", "json"], "1", "json"),
        (True, {"VERTEBRA_ACCESS_LOG": "0"}, [], "0", None),
        (True, {"VERTEBRA_ACCESS_LOG_FORMAT": "combined"}, [], "1", "combined"),
        (False, {}, [], None, None),
    ],
    ids=[
        "tty-default",
        "tty-no-access-log",
        "tty-json-log-format",
        "tty-explicit-access-log-format",
        "tty-inherited-access-log-off",
        "tty-inherited-access-log-format",
        "stderr-not-a-tty",
    ],
)
def test_dev_tty_access_log_defaults(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    dev_launch: dict[str, Any],
    stderr_is_tty: bool,
    inherited: dict[str, str],
    args: list[str],
    access_log: str | None,
    access_log_format: str | None,
) -> None:
    """Verify interactive TTY mode enables ``tty`` access logs unless a flag or inherited env decides otherwise."""
    dev_module = importlib.import_module("vertebra.cli.dev")
    monkeypatch.setattr(
        dev_module,
        "sys",
        SimpleNamespace(stderr=SimpleNamespace(isatty=lambda: stderr_is_tty), exit=sys.exit),
    )
    for key, value in inherited.items():
        monkeypatch.setenv(key, value)

    result = runner.invoke(cli, ["dev", "sample_app:app", "--no-banner", *args])

    assert result.exit_code == 0, result.output
    env = dev_launch["env"]
    assert env.get("VERTEBRA_ACCESS_LOG") == access_log
    assert env.get("VERTEBRA_ACCESS_LOG_FORMAT") == access_log_format


@pytest.mark.parametrize(
    ("args", "expected"),
    [
        (
            ["--verbose"],
            {"level": "info", "mode": "dev", "log_format": "auto", "tracebacks_show_locals": True},
        ),
        (
            ["--log-level", "DEBUG", "--log-format", "JSON"],
            {"level": "debug", "mode": "dev", "log_format": "json", "tracebacks_show_locals": False},
        ),
    ],
    ids=["verbose", "explicit-level-and-format"],
)
def test_dev_configures_parent_logging(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    dev_launch: dict[str, Any],
    args: list[str],
    expected: dict[str, Any],
) -> None:
    """Verify ``vtb dev`` forwards the effective level, format, and ``--verbose`` traceback settings."""
    monkeypatch.delenv("VERTEBRA_TRACEBACKS_SHOW_LOCALS", raising=False)

    result = runner.invoke(cli, ["dev", "sample_app:app", "--no-banner", *args])

    assert result.exit_code == 0, result.output
    assert dev_launch["logging"] == expected
    expected_env = "1" if expected["tracebacks_show_locals"] else None
    assert dev_launch["env"].get("VERTEBRA_TRACEBACKS_SHOW_LOCALS") == expected_env


@pytest.mark.parametrize(
    ("with_queue", "expected_exit"),
    [(False, EXIT_CONFIG_ERROR), (True, 0)],
    ids=["reject-without-queue", "accept-di-queue"],
)
def test_dev_with_workers_preflight_checks_queue_service(
    runner: CliRunner,
    register_stub_app: Callable[..., Vertebra],
    dev_launch: dict[str, Any],
    with_queue: bool,
    expected_exit: int,
) -> None:
    """Verify ``vtb dev --with-workers`` checks for a configured QueueService before starting the supervisor."""
    mod_name = "_vtb_test_dev_di_queue" if with_queue else "_vtb_test_dev_no_queue"
    register_stub_app(mod_name, with_queue=with_queue)

    result = runner.invoke(cli, ["dev", f"{mod_name}:app", "--with-workers", "--no-banner"])

    assert result.exit_code == expected_exit, result.output
    if with_queue:
        assert dev_launch["env"]["VERTEBRA_WITH_WORKERS"] == "1"
    else:
        assert "env" not in dev_launch
        assert "QueuePlugin" in result.output


@pytest.mark.parametrize(("host", "target"), [("0.0.0.0", "127.0.0.1"), ("::", "[::1]"), ("::1", "[::1]")])
def test_dev_notifies_listener_on_backend_only_apps(
    runner: CliRunner,
    dev_launch: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
    host: str,
    target: str,
) -> None:
    """Verify ``vtb dev`` passes loopback HMR URLs and client dev dir for backend-only apps."""

    def start(*args: Any, **kwargs: Any) -> tuple[None, None]:
        dev_launch["frontend"] = kwargs
        return None, None

    monkeypatch.setattr(importlib.import_module("vertebra.cli.dev"), "_start_frontend_dev", start)
    result = runner.invoke(
        cli, ["dev", "sample_app:app", "--no-banner", "--no-reload", "--host", host, "--port", "8083"]
    )
    assert result.exit_code == 0, result.output
    assert dev_launch["frontend"]["hmr_base_url"] == f"http://{target}:8083"
    assert dev_launch["frontend"]["watch_codegen"] is False
    assert Path(dev_launch["env"]["VERTEBRA_DEV_CLIENT_DIR"]).name == "bundle"
    assert "VERTEBRA_STATIC_DIR" not in dev_launch["env"]


@pytest.mark.parametrize(
    ("args", "expect_locals"),
    [
        pytest.param(["--log-format", "plain"], False, id="plain"),
        pytest.param(["--log-format", "pretty"], False, id="pretty"),
        pytest.param(["--log-format", "pretty", "--verbose"], True, id="pretty-verbose"),
    ],
)
def test_dev_broken_app_import_exits_78(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    dev_launch: dict[str, Any],
    args: list[str],
    expect_locals: bool,
) -> None:
    """Verify ``vtb dev`` exits ``78`` and logs root-cause diagnostics across plain and pretty formats."""
    dev_module = importlib.import_module("vertebra.cli.dev")
    monkeypatch.setattr(dev_module, "configure_logging", real_configure_logging)
    monkeypatch.setenv("NO_COLOR", "1")
    root = logging.getLogger()
    old_handlers = root.handlers[:]
    old_level = root.level
    try:
        result = runner.invoke(cli, ["dev", "broken_dev_mod:app", *args])
    finally:
        root.handlers = old_handlers
        root.level = old_level

    assert result.exit_code == EXIT_STARTUP_FAILURE, result.output
    assert "env" not in dev_launch
    normalized = " ".join(result.output.split())
    assert "Application startup failed" in normalized
    assert "Traceback (most recent call last)" in normalized
    assert "ModuleNotFoundError: No module named 'broken_dev_mod'" in normalized
    if expect_locals:
        assert "broken_dev_mod" in result.output


@pytest.mark.parametrize(
    ("env_key", "env_val", "expected_msg"),
    [
        ("VERTEBRA_LOG_LEVEL", "verbose", "Unsupported log level"),
        ("VERTEBRA_LOG_FORMAT", "yaml", "Unsupported log format"),
    ],
    ids=["invalid-log-level", "invalid-log-format"],
)
def test_dev_invalid_logging_env_exits_config_error(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    dev_launch: dict[str, Any],
    env_key: str,
    env_val: str,
    expected_msg: str,
) -> None:
    """Verify invalid ``VERTEBRA_LOG_*`` env vars in ``vtb dev`` exit ``2`` with a ``CLIError``."""
    dev_module = importlib.import_module("vertebra.cli.dev")
    monkeypatch.setattr(dev_module, "configure_logging", real_configure_logging)
    monkeypatch.setenv(env_key, env_val)

    result = runner.invoke(cli, ["dev", "sample_app:app", "--no-banner"])

    assert result.exit_code == EXIT_CONFIG_ERROR, result.output
    assert expected_msg in " ".join(result.output.split())
    assert "env" not in dev_launch


@pytest.mark.parametrize(
    ("extra_args", "expected_bot_loops"),
    [([], "1"), (["--no-bots"], "0")],
    ids=["default-bots-enabled", "no-bots-disabled"],
)
def test_dev_sets_vertebra_bot_loops_env(
    runner: CliRunner,
    dev_launch: dict[str, Any],
    extra_args: list[str],
    expected_bot_loops: str,
) -> None:
    """Verify ``vtb dev`` sets ``VERTEBRA_BOT_LOOPS=1`` by default and ``0`` with ``--no-bots``."""
    result = runner.invoke(cli, ["dev", "sample_app:app", "--no-banner", *extra_args])

    assert result.exit_code == 0, result.output
    assert dev_launch["env"]["VERTEBRA_BOT_LOOPS"] == expected_bot_loops


def test_worker_boot_never_imports_click_or_cli() -> None:
    """Importing worker and supervisor modules in a fresh interpreter imports neither click nor vertebra.cli."""
    src_py = str(Path(__file__).resolve().parents[3] / "python")
    env = {**os.environ, "PYTHONPATH": src_py}
    proc = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys, vertebra.supervisor._worker, vertebra.supervisor._supervisor, "
                "vertebra.telemetry.logging_setup; "
                "assert 'click' not in sys.modules, 'click imported'; "
                "assert 'vertebra.cli' not in sys.modules, 'vertebra.cli imported'; "
                "assert 'rich' not in sys.modules, 'rich imported'"
            ),
        ],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
