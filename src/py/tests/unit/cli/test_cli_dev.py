"""Tests for the dev CLI command."""

import importlib
import logging
import sys
import types
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

import pytest
from click.testing import CliRunner

from vertebra.cli import cli
from vertebra.cli.errors import EXIT_CONFIG_ERROR, EXIT_STARTUP_FAILURE
from vertebra.framework import Vertebra
from vertebra.framework.di import Provider
from vertebra.framework.queues import QueueConfig, QueueService
from vertebra.telemetry.logging_setup import configure_logging as real_configure_logging

if TYPE_CHECKING:
    from pathlib import Path


@pytest.fixture
def runner() -> CliRunner:
    """Return a Click CLI test runner."""
    return CliRunner()


def test_dev_command_exists(runner: CliRunner) -> None:
    """Verify the dev command is registered and shows help."""
    result = runner.invoke(cli, ["dev", "--help"])
    assert result.exit_code == 0, result.output
    assert "development mode" in result.output.lower()


@pytest.mark.parametrize(
    "option",
    ["--host", "--port", "--log-level", "--asgi", "--no-reload", "--no-banner", "--verbose"],
    ids=["host", "port", "log-level", "asgi", "no-reload", "no-banner", "verbose"],
)
def test_dev_command_has_expected_options(runner: CliRunner, option: str) -> None:
    """Verify the dev command exposes expected options."""
    result = runner.invoke(cli, ["dev", "--help"])
    assert result.exit_code == 0, result.output
    assert option in result.output, f"Expected {option!r} in dev --help output"


def test_run_command_has_no_dev_flag(runner: CliRunner) -> None:
    """Verify the run command does not have a ``--dev`` flag."""
    result = runner.invoke(cli, ["run", "--help"])
    assert result.exit_code == 0, result.output
    assert "--dev" not in result.output


def test_cli_help_lists_dev_and_js(runner: CliRunner) -> None:
    """Verify CLI help lists ``dev``, ``js``, ``run``, and ``init`` commands."""
    result = runner.invoke(cli, ["--help"])
    assert result.exit_code == 0, result.output
    assert "dev" in result.output
    assert "js" in result.output
    assert "run" in result.output
    assert "init" in result.output


@pytest.fixture
def dev_launch(monkeypatch: pytest.MonkeyPatch, tmp_path: "Path") -> dict[str, Any]:
    """Stub the ``vtb dev`` launch seams inside an empty project directory."""
    dev_module = importlib.import_module("vertebra.cli.dev")
    captured: dict[str, Any] = {}

    def fake_run_supervisor(**kwargs: Any) -> int:
        captured["env"] = kwargs["env"]
        return 0

    def fake_configure_logging(**kwargs: Any) -> None:
        captured["logging"] = kwargs

    monkeypatch.setattr(dev_module, "build_server_command", lambda: ["vertebra-server"])
    monkeypatch.setattr(dev_module, "run_supervisor", fake_run_supervisor)
    monkeypatch.setattr(dev_module, "configure_logging", fake_configure_logging)
    monkeypatch.setattr(dev_module, "_start_frontend_dev", lambda *args, **kwargs: (None, None))
    for key in ("VERTEBRA_LOG_LEVEL", "VERTEBRA_LOG_FORMAT", "VERTEBRA_ACCESS_LOG", "VERTEBRA_ACCESS_LOG_FORMAT"):
        monkeypatch.delenv(key, raising=False)
    mod = types.ModuleType("sample_app")
    mod.__dict__["app"] = Vertebra()
    monkeypatch.setitem(sys.modules, "sample_app", mod)
    monkeypatch.chdir(tmp_path)
    return captured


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
            {
                "level": "info",
                "mode": "dev",
                "log_format": "auto",
                "tracebacks_show_locals": True,
            },
        ),
        (
            ["--log-level", "DEBUG", "--log-format", "JSON"],
            {
                "level": "debug",
                "mode": "dev",
                "log_format": "json",
                "tracebacks_show_locals": False,
            },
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


def test_dev_with_workers_preflight_rejects_app_without_queue_before_supervisor(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    dev_launch: dict[str, Any],
) -> None:
    """Vtb dev --with-workers fails with EXIT_CONFIG_ERROR before run_supervisor when no QueueService is configured."""
    mod_name = "_vtb_test_dev_no_queue"
    mod = types.ModuleType(mod_name)
    mod.__dict__["app"] = Vertebra()
    monkeypatch.setitem(sys.modules, mod_name, mod)

    result = runner.invoke(cli, ["dev", f"{mod_name}:app", "--with-workers", "--no-banner"])

    assert result.exit_code == EXIT_CONFIG_ERROR, result.output
    assert "env" not in dev_launch
    assert "QueuePlugin" in result.output


def test_dev_with_workers_preflight_accepts_di_registered_queue_service(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    dev_launch: dict[str, Any],
) -> None:
    """Vtb dev --with-workers proceeds to run_supervisor when QueueService is registered via DI."""
    qs = QueueService(QueueConfig(backend_url="memory://"))
    mod_name = "_vtb_test_dev_di_queue"
    mod = types.ModuleType(mod_name)
    mod.__dict__["app"] = Vertebra(
        dependencies={QueueService: Provider.value(qs, key=QueueService, scope="app")},
    )
    monkeypatch.setitem(sys.modules, mod_name, mod)

    result = runner.invoke(cli, ["dev", f"{mod_name}:app", "--with-workers", "--no-banner"])

    assert result.exit_code == 0, result.output
    assert dev_launch["env"]["VERTEBRA_WITH_WORKERS"] == "1"


@pytest.mark.parametrize(("host", "target"), [("0.0.0.0", "127.0.0.1"), ("::", "[::1]"), ("::1", "[::1]")])
def test_dev_notifies_listener_on_backend_only_apps(
    runner: CliRunner, dev_launch: dict[str, Any], monkeypatch: pytest.MonkeyPatch, host: str, target: str
) -> None:
    from pathlib import Path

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
    [
        ([], "1"),
        (["--no-bots"], "0"),
    ],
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
    import os
    import subprocess
    from pathlib import Path

    src_py = str(Path(__file__).resolve().parents[3])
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
