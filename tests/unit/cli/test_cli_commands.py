"""Unit tests for newly added and hardened CLI commands and flags."""

import functools
import importlib.metadata
import io
import logging
import os
import runpy
import subprocess
import sys
import types
from collections.abc import AsyncIterator, Callable, Generator, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any, cast

import click
import pytest
from click.testing import CliRunner

import vertebra.cli.litestar as litestar_cli_mod
from vertebra import Vertebra
from vertebra._vertebra import Response
from vertebra.build.packaging.standalone import StandaloneBuilder
from vertebra.build.packaging.targets import BuildTarget
from vertebra.cli import cli
from vertebra.cli import run as cli_run_mod
from vertebra.cli.banner import render_banner
from vertebra.cli.errors import EXIT_CONFIG_ERROR, EXIT_STARTUP_FAILURE, CLIError
from vertebra.cli.init import init as init_command
from vertebra.cli.launch import ServerLaunchEnv
from vertebra.cli.litestar import build_litestar_run_command
from vertebra.cli.plugin_registry import (
    CLIPlugin,
    CLIPluginProtocol,
    VertebraEnv,
    VertebraExtensionGroup,
    VertebraGroup,
    discover_entry_point_commands,
    ensure_vertebra_integration,
)
from vertebra.cli.theme import Console
from vertebra.cli.workers import execute_worker_cli
from vertebra.extensions.litestar.plugin import VertebraPlugin
from vertebra.framework.plugins import CLIPlugin as FrameworkCLIPlugin
from vertebra.framework.plugins import CLIPluginProtocol as FrameworkCLIPluginProtocol
from vertebra.framework.queues import QueueConfig, QueuePlugin
from vertebra.server.dispatch.handlers import compile_handler_table
from vertebra.server.lanes import WorkerRunner
from vertebra.server.mounts.spec import resolve_mount_target
from vertebra.server.routing.paths import make_handler_id
from vertebra.server.worker import Worker, WorkerStartupError
from vertebra.supervisor import _supervisor as supervisor_mod
from vertebra.supervisor import _worker as supervisor_worker
from vertebra.supervisor import resolve_shutdown_timeout_ms
from vertebra.utils.module_loader import import_app, is_app_factory, resolve_app


def test_vtb_init_default_scaffolding(tmp_path: Path) -> None:
    """Verify vtb init creates pyproject.toml and app.py for default template."""
    runner = CliRunner()
    app_dir = tmp_path / "my_app"
    result = runner.invoke(cli, ["init", str(app_dir)])
    assert result.exit_code == 0
    assert app_dir.is_dir()
    pyproject = (app_dir / "pyproject.toml").read_text(encoding="utf-8")
    assert 'name = "' in pyproject
    assert 'dependencies = ["vertebra-server"]' in pyproject
    assert "[tool.vertebra]" in pyproject
    assert 'app = "app:app"' in pyproject
    assert "entry =" not in pyproject

    _check_generated_health_route(app_dir / "app.py")


def test_vtb_init_web_template_scaffolding(tmp_path: Path) -> None:
    """Verify vtb init --template web creates src/main.ts and sets entry."""
    runner = CliRunner()
    app_dir = tmp_path / "web_app"
    result = runner.invoke(cli, ["init", str(app_dir), "--template", "web"])
    assert result.exit_code == 0
    assert app_dir.is_dir()
    pyproject = (app_dir / "pyproject.toml").read_text(encoding="utf-8")
    assert 'entry = "src/main.ts"' in pyproject
    assert (app_dir / "src" / "main.ts").is_file()
    _check_generated_health_route(app_dir / "app.py", web=True)


def _check_generated_health_route(path: Path, *, web: bool = False) -> None:
    """Import the generated app and invoke the registered health and web index routes."""
    source = path.read_text(encoding="utf-8")
    if web:
        assert "from vertebra import Response, Vertebra, get" in source
        assert "Vertebra(route_handlers=[index, health], plugins=_plugins)" in source
    else:
        assert "from vertebra import Vertebra, get" in source
        assert "Vertebra(route_handlers=[health])" in source
    assert '@get("/health")' in source
    app = runpy.run_path(str(path))["app"]
    assert isinstance(app, Vertebra)
    table = compile_handler_table(app._handlers)
    handler = table[make_handler_id("GET", "/health")]
    assert handler.invoker(None) == {"status": "ok"}
    if web:
        index_handler = table[make_handler_id("GET", "/")]
        index_resp = index_handler.invoker(None)
        assert isinstance(index_resp, Response)
        assert index_resp.status == 200
        headers = {k.lower(): v for k, v in index_resp.headers}
        assert b"text/html" in headers[b"content-type"]
        assert bytes(index_resp.body) == (path.parent / "index.html").read_bytes()


def test_vtb_init_refuses_non_empty_directory(tmp_path: Path) -> None:
    """Verify vtb init fails when target directory is non-empty."""
    runner = CliRunner()
    app_dir = tmp_path / "existing_app"
    app_dir.mkdir()
    (app_dir / "existing.txt").write_text("content", encoding="utf-8")

    result = runner.invoke(cli, ["init", str(app_dir)])
    assert result.exit_code != 0


def test_server_launch_env_to_environ() -> None:
    """Verify ServerLaunchEnv populates all required VERTEBRA_* environment variables."""
    launch_env = ServerLaunchEnv(
        app_path="demo:app",
        host="0.0.0.0",
        port=9000,
        workers=4,
        log_level="debug",
        dev=True,
        native=True,
    )
    env = launch_env.to_environ()
    assert env["VERTEBRA_APP"] == "demo:app"
    assert env["LITESTAR_APP"] == "demo:app"
    assert env["VERTEBRA_HOST"] == "0.0.0.0"
    assert env["VERTEBRA_PORT"] == "9000"
    assert env["VERTEBRA_WORKERS"] == "4"
    assert env["VERTEBRA_LOG_LEVEL"] == "debug"
    assert env["VERTEBRA_DEV"] == "1"
    assert env["VERTEBRA_NATIVE"] == "1"
    assert "PYTHONPATH" in env


@pytest.mark.parametrize(
    ("workers", "expected_topology"),
    [
        (2, "shm"),
        (1, "embedded"),
    ],
)
def test_server_launch_env_windows_auto_topology(
    monkeypatch: pytest.MonkeyPatch,
    workers: int,
    expected_topology: str,
) -> None:
    """Verify ServerLaunchEnv resolves auto topology to shm for multi-worker Windows runs."""
    real_cwd = Path.cwd()
    monkeypatch.setattr(os, "name", "nt")
    monkeypatch.setattr("vertebra.cli.launch.Path.cwd", lambda: real_cwd)
    monkeypatch.setattr("vertebra.cli.launch.is_free_threaded_runtime", lambda: False)
    monkeypatch.delenv("VERTEBRA_TOPOLOGY", raising=False)
    env = ServerLaunchEnv(app_path="demo:app", host="127.0.0.1", port=8000, workers=workers).to_environ()
    assert env["VERTEBRA_TOPOLOGY"] == expected_topology


def test_cli_error_show_with_custom_file() -> None:
    """Verify CLIError.show respects custom file argument."""
    stream = io.StringIO()
    err = CLIError("Test failure message", hint="Try doing X")
    err.show(file=stream)
    rendered = stream.getvalue()
    assert "Test failure message" in rendered
    assert "Try doing X" in rendered


def test_standalone_builder_records_profile(tmp_path: Path) -> None:
    """Verify StandaloneBuilder records profile in build-manifest.json."""
    project_dir = tmp_path / "app"
    project_dir.mkdir()
    (project_dir / "pyproject.toml").write_text('[project]\nname = "test"\n', encoding="utf-8")
    (project_dir / "main.py").write_text("def run(): pass\n", encoding="utf-8")

    target = BuildTarget.detect_host()
    out = tmp_path / "out"
    builder = StandaloneBuilder(project_dir, target=target, entrypoint="main:run", profile="debug")
    builder.build(out)

    manifest_text = (out / "build-manifest.json").read_text(encoding="utf-8")
    assert '"profile": "debug"' in manifest_text


def test_render_banner_without_log_level() -> None:
    """Verify render_banner executes cleanly without log_level."""
    stream = io.StringIO()
    vc = Console(file=stream, force_terminal=True)
    render_banner(mode="serve", host="127.0.0.1", port=8000, workers=1, vc=vc)
    output = stream.getvalue()
    assert len(output) > 0


def _register_stub_demo_app(monkeypatch: pytest.MonkeyPatch) -> None:
    mod = types.ModuleType("demo")
    mod.__dict__["app"] = Vertebra()
    monkeypatch.setitem(sys.modules, "demo", mod)


def test_vtb_run_preserves_env_workers_topology_and_threads(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    fake_supervisor: Callable[..., dict[str, Any]],
) -> None:
    """Verify omitting --workers, --topology, and --threads preserves VERTEBRA_* env vars."""
    _register_stub_demo_app(monkeypatch)
    captured = fake_supervisor(cli_run_mod, server_cmd=["/bin/true"])
    monkeypatch.setenv("VERTEBRA_WORKERS", "4")
    monkeypatch.setenv("VERTEBRA_TOPOLOGY", "shm")
    monkeypatch.setenv("VERTEBRA_THREADS", "2")

    result = runner.invoke(cli, ["run", "demo:app", "--no-banner"])
    assert result.exit_code == 0, result.output
    assert captured["env"]["VERTEBRA_WORKERS"] == "4"
    assert captured["env"]["VERTEBRA_TOPOLOGY"] == "shm"
    assert captured["env"]["VERTEBRA_THREADS"] == "2"

    monkeypatch.setattr("vertebra.cli.launch.is_free_threaded_runtime", lambda: False)
    auto_result = runner.invoke(cli, ["run", "demo:app", "--topology", "auto", "--workers", "4", "--no-banner"])
    assert auto_result.exit_code == 0, auto_result.output
    assert captured["env"]["VERTEBRA_TOPOLOGY"] == "shm"
    assert captured["env"]["VERTEBRA_WORKERS"] == "4"


def test_vtb_run_jit_flag_sets_python_jit_on_gil_and_skips_freethreaded(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    fake_supervisor: Callable[..., dict[str, Any]],
) -> None:
    """Verify --jit configures PYTHON_JIT=1 on GIL builds and skips free-threaded builds."""
    _register_stub_demo_app(monkeypatch)
    captured = fake_supervisor(cli_run_mod, server_cmd=["/bin/true"])
    monkeypatch.setattr(cli_run_mod, "is_free_threaded_runtime", lambda: False)

    jit_on = runner.invoke(cli, ["run", "demo:app", "--jit", "--no-banner"])
    assert jit_on.exit_code == 0, jit_on.output
    assert captured["env"]["PYTHON_JIT"] == "1"

    jit_off = runner.invoke(cli, ["run", "demo:app", "--no-jit", "--no-banner"])
    assert jit_off.exit_code == 0, jit_off.output
    assert captured["env"]["PYTHON_JIT"] == "0"

    monkeypatch.setattr(cli_run_mod, "is_free_threaded_runtime", lambda: True)
    monkeypatch.delenv("PYTHON_JIT", raising=False)
    jit_ft = runner.invoke(cli, ["run", "demo:app", "--jit", "--no-banner"])
    assert jit_ft.exit_code == 0, jit_ft.output
    assert captured["env"].get("PYTHON_JIT") != "1"


def test_worker_main_asgi_app_avoids_double_mount(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify VERTEBRA_NATIVE=0 routes Vertebra once as ASGI without double-mounting or native handlers."""
    captured: list[tuple[dict[int, Any], list[tuple[str, Any, str]]]] = []

    async def raw_asgi(scope: dict[str, Any], receive: Any, send: Any) -> None:
        _ = (scope, receive, send)

    mounted_app = Vertebra()
    mounted_app.mount("/", raw_asgi, protocol="asgi")

    native_app = Vertebra()

    @native_app.get("/hello")
    def hello() -> bytes:
        return b"ok"

    def fake_run_worker(handlers: dict[int, Any], *, mounts: list[tuple[str, Any, str]], **_kwargs: Any) -> None:
        captured.append((dict(handlers), list(mounts)))

    monkeypatch.setenv("VERTEBRA_SERVER_ACTIVE", "0")
    monkeypatch.delenv("VERTEBRA_SERVER_ACTIVE")
    monkeypatch.setattr(supervisor_worker, "run_worker", fake_run_worker)

    monkeypatch.setenv("VERTEBRA_APP", "demo:mounted")
    monkeypatch.setenv("VERTEBRA_NATIVE", "0")
    monkeypatch.setattr(supervisor_worker, "import_app", lambda _path: mounted_app)
    supervisor_worker.main()
    handlers_mounted, mounts_mounted = captured[-1]
    assert handlers_mounted == {}
    assert len(mounts_mounted) == 1
    assert mounts_mounted[0][1] is raw_asgi

    monkeypatch.setenv("VERTEBRA_APP", "demo:native")
    monkeypatch.setenv("VERTEBRA_NATIVE", "0")
    monkeypatch.setattr(supervisor_worker, "import_app", lambda _path: native_app)
    supervisor_worker.main()
    handlers_native_off, mounts_native_off = captured[-1]
    assert handlers_native_off == {}
    assert len(mounts_native_off) == 1
    assert callable(mounts_native_off[0][1])

    monkeypatch.setenv("VERTEBRA_APP", "demo:raw")
    monkeypatch.setenv("VERTEBRA_NATIVE", "1")
    monkeypatch.setattr(supervisor_worker, "import_app", lambda _path: raw_asgi)
    supervisor_worker.main()
    handlers_raw, mounts_raw = captured[-1]
    assert handlers_raw == {}
    assert len(mounts_raw) == 1
    assert mounts_raw[0][1] is raw_asgi


def test_find_server_binary_honors_cargo_target_dir_and_newest_release(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify find_server_binary prioritizes CARGO_TARGET_DIR and freshest release artifacts."""
    monkeypatch.delenv("VERTEBRA_SERVER_BINARY", raising=False)
    fake_repo = tmp_path / "repo"
    stale_bin = fake_repo / "src" / "rs" / "target" / "release" / "vertebra-server"
    stale_bin.parent.mkdir(parents=True)
    stale_bin.write_bytes(b"stale")
    os.utime(stale_bin, ns=(1_000_000_000, 1_000_000_000))

    cargo_target = tmp_path / "cargo-out"
    fresh_bin = cargo_target / "release" / "vertebra-server"
    fresh_bin.parent.mkdir(parents=True)
    fresh_bin.write_bytes(b"fresh")
    os.utime(fresh_bin, ns=(2_000_000_000, 2_000_000_000))

    monkeypatch.setattr(supervisor_mod, "find_repo_root", lambda _start: fake_repo)
    monkeypatch.setenv("CARGO_TARGET_DIR", str(cargo_target))
    assert supervisor_mod.find_server_binary() == str(fresh_bin)


def test_resolve_worker_targets_registers_dev_welcome_route_when_vertebra_dev_enabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify resolve_worker_targets finalizes the GET / welcome route when VERTEBRA_DEV=1."""
    monkeypatch.setenv("VERTEBRA_DEV", "1")
    app = Vertebra()

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    handlers, mounts = supervisor_worker.resolve_worker_targets(app, native=True)
    root_id = make_handler_id("GET", "/")
    assert root_id in handlers
    assert mounts == []
    resp = handlers[root_id]()
    assert isinstance(resp, Response)
    assert resp.status == 200
    assert (b"content-type", b"text/html; charset=utf-8") in resp.headers
    assert b"/health" in bytes(resp.body)


def test_resolve_worker_targets_omits_dev_welcome_route_in_production(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify resolve_worker_targets omits the GET / welcome route when debug=False and VERTEBRA_DEV is unset."""
    monkeypatch.delenv("VERTEBRA_DEV", raising=False)
    app = Vertebra(debug=False)

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    handlers, _ = supervisor_worker.resolve_worker_targets(app, native=True)
    assert make_handler_id("GET", "/") not in handlers


async def test_resolve_worker_targets_asgi_fallback_serves_dev_welcome_route(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify resolve_worker_targets(native=False) ASGI fallback serves GET / in dev mode."""
    monkeypatch.setenv("VERTEBRA_DEV", "1")
    app = Vertebra()

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    _, mounts = supervisor_worker.resolve_worker_targets(app, native=False)
    assert len(mounts) == 1
    asgi_adapter = mounts[0][1]

    sent: list[dict[str, Any]] = []

    async def receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(msg: dict[str, Any]) -> None:
        sent.append(msg)

    await asgi_adapter({"type": "http", "method": "GET", "path": "/"}, receive, send)
    start_msg = next(m for m in sent if m["type"] == "http.response.start")
    body_msg = next(m for m in sent if m["type"] == "http.response.body")
    assert start_msg["status"] == 200
    assert (b"content-type", b"text/html; charset=utf-8") in start_msg["headers"]
    assert b"VERTEBRA" in body_msg["body"]


def test_worker_init_finalizes_dev_welcome_route_on_app_instance(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify Worker(app) calls ensure_dev_welcome_route on Vertebra instances."""
    monkeypatch.delenv("VERTEBRA_DEV", raising=False)
    app = Vertebra(debug=True)
    worker = Worker(app)
    assert make_handler_id("GET", "/") in worker._handlers


def test_vertebra_extension_group_plugin_cli_and_auto_integration(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    runner: CliRunner,
    fake_supervisor: Callable[..., dict[str, Any]],
) -> None:
    """Verify `vtb --app ...` loads CLIPlugin commands with injected app/env, supports optional APP on `vtb run`, and auto-attaches VertebraPlugin."""
    app_module = tmp_path / "custom_cli_app.py"
    app_module.write_text(
        "import click\n"
        "from vertebra import Vertebra\n"
        "from vertebra.cli.plugin_registry import CLIPlugin, VertebraEnv\n\n"
        "class SeedPlugin(CLIPlugin):\n"
        "    def on_cli_init(self, cli: click.Group) -> None:\n"
        "        @cli.command('seed-data')\n"
        "        def seed_data(app: Vertebra, env: VertebraEnv) -> None:\n"
        "            click.echo(f'seeded:{type(app).__name__}:{env.app_path}')\n\n"
        "app = Vertebra(plugins=[SeedPlugin()])\n"
        "@app.get('/ok')\n"
        "def ok() -> dict[str, str]:\n"
        "    return {'ok': 'yes'}\n",
        encoding="utf-8",
    )

    plugin_res = runner.invoke(
        cli,
        ["--app-dir", str(tmp_path), "--app", "custom_cli_app:app", "seed-data"],
    )
    assert plugin_res.exit_code == 0, plugin_res.output
    assert "seeded:Vertebra:custom_cli_app:app" in plugin_res.output

    captured = fake_supervisor(cli_run_mod, server_cmd=["/bin/true"])

    run_res = runner.invoke(
        cli,
        ["--app-dir", str(tmp_path), "--app", "custom_cli_app:app", "run", "--no-banner"],
    )
    assert run_res.exit_code == 0, run_res.output
    assert captured["env"]["VERTEBRA_APP"] == "custom_cli_app:app"

    litestar_app_mod = tmp_path / "unmodified_ls.py"
    litestar_app_mod.write_text(
        "from litestar import Litestar, get\n"
        "from litestar.config.compression import CompressionConfig\n\n"
        "@get('/auto', sync_to_thread=False)\n"
        "def auto_route() -> dict[str, str]:\n"
        "    return {'auto': 'attached'}\n\n"
        "app = Litestar(\n"
        "    route_handlers=[auto_route],\n"
        "    compression_config=CompressionConfig(backend='gzip', minimum_size=128),\n"
        ")\n",
        encoding="utf-8",
    )

    ls_run_res = runner.invoke(
        cli,
        ["--app-dir", str(tmp_path), "--app", "unmodified_ls:app", "run", "--no-banner"],
    )
    assert ls_run_res.exit_code == 0, ls_run_res.output
    assert captured["env"]["VERTEBRA_APP"] == "unmodified_ls:app"
    assert "VERTEBRA_OFFLOAD_CONFIG" in captured["env"]

    class _FakeStarletteApp:
        def __init__(self) -> None:
            self.routes: list[Any] = []
            self.user_middleware: list[Any] = []
            self.exception_handlers: dict[Any, Any] = {}
            self.state = type("State", (), {})()
            self.router = type("Router", (), {"routes": self.routes})()

        async def __call__(self, _scope: Any, _receive: Any, _send: Any) -> None:
            return None

    fake_st = _FakeStarletteApp()
    ensure_vertebra_integration(fake_st, native=True)
    assert getattr(fake_st, "__vertebra_fastpath__", None) is not None


def test_supervisor_import_in_fresh_interpreter_and_worker_module_help() -> None:
    """Fresh import of vertebra.supervisor has no circular import and -m _worker --help emits no runpy warning."""
    import_proc = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "from vertebra.supervisor import build_server_command, find_repo_root, "
                "find_server_binary, run_supervisor, worker_main; "
                "assert all(callable(fn) for fn in (build_server_command, find_repo_root, find_server_binary, run_supervisor, worker_main))"
            ),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert import_proc.returncode == 0, import_proc.stderr

    help_proc = subprocess.run(
        [sys.executable, "-W", "error::RuntimeWarning", "-m", "vertebra.supervisor._worker", "--help"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert help_proc.returncode == 0, help_proc.stderr
    assert "RuntimeWarning" not in help_proc.stderr


class _RecordCollector(logging.Handler):
    """Collect emitted log records for assertions without touching root logger handlers."""

    def __init__(self) -> None:
        super().__init__(level=logging.DEBUG)
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


@contextmanager
def _isolated_worker_logging() -> Generator[list[logging.LogRecord]]:
    """Empty the root logger inside the test call phase and collect ``vertebra.worker.0`` records.

    Pytest attaches its capture handlers to the root logger for the call phase, after
    fixture setup, so the root logger is emptied here instead of in a fixture.
    """
    root = logging.getLogger()
    saved_handlers = list(root.handlers)
    saved_level = root.level
    root.handlers.clear()
    root.setLevel(logging.WARNING)
    worker_logger = logging.getLogger("vertebra.worker.0")
    collector = _RecordCollector()
    worker_logger.addHandler(collector)
    try:
        yield collector.records
    finally:
        worker_logger.removeHandler(collector)
        root.handlers[:] = saved_handlers
        root.setLevel(saved_level)


@pytest.fixture
def worker_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Set the environment ``supervisor._worker.main`` reads and restore it after the test."""
    monkeypatch.setenv("VERTEBRA_SERVER_ACTIVE", "0")
    monkeypatch.delenv("VERTEBRA_SERVER_ACTIVE")
    monkeypatch.setenv("VERTEBRA_APP", "dummy:app")
    monkeypatch.setenv("VERTEBRA_WORKER_ID", "0")
    monkeypatch.setenv("VERTEBRA_TRANSPORT_MODE", "inprocess")
    monkeypatch.setenv("VERTEBRA_LOG_LEVEL", "info")
    monkeypatch.setenv("VERTEBRA_LOG_FORMAT", "plain")
    monkeypatch.delenv("VERTEBRA_DEV", raising=False)
    monkeypatch.setattr(sys, "argv", ["vertebra-worker"])


@pytest.mark.parametrize("user_handler", [False, True], ids=["default_logging", "user_root_handler"])
def test_supervisor_worker_main_bootstraps_logging_and_preserves_user_handlers(
    monkeypatch: pytest.MonkeyPatch,
    worker_env: None,
    user_handler: bool,
) -> None:
    """Verify supervisor._worker.main configures logging after app import and keeps user root handlers."""
    root = logging.getLogger()
    custom_handler = logging.StreamHandler(io.StringIO())
    custom_handler.setLevel(logging.ERROR)
    handlers_seen_by_import: list[list[logging.Handler]] = []

    def fake_import_app(_path: str) -> object:
        handlers_seen_by_import.append(list(root.handlers))
        if user_handler:
            root.addHandler(custom_handler)
            root.setLevel(logging.ERROR)
        return object()

    monkeypatch.setattr(supervisor_worker, "import_app", fake_import_app)
    monkeypatch.setattr(supervisor_worker, "resolve_worker_targets", lambda *_args, **_kwargs: ({}, []))
    monkeypatch.setattr(supervisor_worker, "run_worker", lambda *_args, **_kwargs: None)

    with _isolated_worker_logging() as records:
        supervisor_worker.main()
        root_handlers = list(root.handlers)
        root_level = root.level

    assert handlers_seen_by_import == [[]]
    starting = [record for record in records if record.getMessage().startswith("starting, app=")]
    if user_handler:
        assert root_handlers == [custom_handler]
        assert custom_handler.level == logging.ERROR
        assert root_level == logging.ERROR
        assert starting == []
    else:
        assert len(root_handlers) == 1
        assert root_level == logging.INFO
        assert len(starting) == 1
        assert starting[0].levelno == logging.INFO
        assert starting[0].getMessage() == "starting, app='dummy:app', mode=inprocess"


@pytest.mark.parametrize("failing_seam", ["import_app", "resolve_worker_targets"])
def test_supervisor_worker_main_exits_78_with_single_traceback_on_import_failure(
    monkeypatch: pytest.MonkeyPatch,
    worker_env: None,
    failing_seam: str,
) -> None:
    """Verify supervisor._worker.main logs one root-cause traceback and exits 78 when app import fails."""
    failure = ModuleNotFoundError("no_such_mod")
    run_calls: list[object] = []

    def raise_failure(*_args: object, **_kwargs: object) -> object:
        raise failure

    monkeypatch.setattr(supervisor_worker, "import_app", lambda _path: object())
    monkeypatch.setattr(supervisor_worker, "resolve_worker_targets", lambda *_args, **_kwargs: ({}, []))
    monkeypatch.setattr(supervisor_worker, failing_seam, raise_failure)
    monkeypatch.setattr(supervisor_worker, "run_worker", lambda *_args, **_kwargs: run_calls.append(object()))

    root_handler_count = 0
    with _isolated_worker_logging() as records, pytest.raises(SystemExit) as exc_info:
        try:
            supervisor_worker.main()
        finally:
            root_handler_count = len(logging.getLogger().handlers)

    assert exc_info.value.code == supervisor_worker.EXIT_STARTUP_FAILURE == EXIT_STARTUP_FAILURE == 78
    assert run_calls == []
    assert root_handler_count == 1
    error_records = [record for record in records if record.levelno >= logging.ERROR]
    assert len(error_records) == 1
    message = error_records[0].getMessage()
    assert "Worker startup failed during import of 'dummy:app'" in message
    assert "no_such_mod" in message
    assert isinstance(error_records[0].exc_info, tuple)
    assert error_records[0].exc_info[0] is ModuleNotFoundError
    assert error_records[0].exc_info[1] is failure


@pytest.mark.parametrize("chained", [True, False], ids=["with_cause", "without_cause"])
def test_supervisor_worker_main_exits_78_on_worker_startup_error(
    monkeypatch: pytest.MonkeyPatch,
    worker_env: None,
    chained: bool,
) -> None:
    """Verify supervisor._worker.main exits 78 and logs the WorkerStartupError root cause exactly once."""
    startup_error = WorkerStartupError("/api", "lifespan")
    root_cause = RuntimeError("db down")

    def raise_startup_error(*_args: object, **_kwargs: object) -> None:
        if chained:
            raise startup_error from root_cause
        raise startup_error

    monkeypatch.setattr(supervisor_worker, "import_app", lambda _path: object())
    monkeypatch.setattr(supervisor_worker, "resolve_worker_targets", lambda *_args, **_kwargs: ({}, []))
    monkeypatch.setattr(supervisor_worker, "run_worker", raise_startup_error)

    with _isolated_worker_logging() as records, pytest.raises(SystemExit) as exc_info:
        supervisor_worker.main()

    assert exc_info.value.code == supervisor_worker.EXIT_STARTUP_FAILURE == 78
    error_records = [record for record in records if record.levelno >= logging.ERROR]
    assert len(error_records) == 1
    message = error_records[0].getMessage()
    assert "Worker startup failed (lifespan for '/api')" in message
    assert isinstance(error_records[0].exc_info, tuple)
    if chained:
        assert "db down" in message
        assert error_records[0].exc_info[0] is RuntimeError
        assert error_records[0].exc_info[1] is root_cause
    else:
        assert error_records[0].exc_info[0] is WorkerStartupError
        assert error_records[0].exc_info[1] is startup_error


class _FailingRsgiInitApp:
    """RSGI application whose ``__rsgi_init__`` hook fails during worker startup."""

    def __rsgi_init__(self) -> None:
        msg = "rsgi init boom"
        raise RuntimeError(msg)

    async def __rsgi__(self, _scope: Any, _proto: Any) -> None:
        return None


async def _failing_lifespan_asgi(scope: dict[str, Any], receive: Any, _send: Any) -> None:
    """ASGI application whose lifespan startup raises."""
    if scope["type"] == "lifespan":
        await receive()
        msg = "boom"
        raise RuntimeError(msg)


@pytest.mark.parametrize(
    ("mount", "expected_phase"),
    [
        (("/api", _failing_lifespan_asgi, "asgi"), "lifespan"),
        (("/rsgi", _FailingRsgiInitApp(), "rsgi"), "rsgi_init"),
        (("/broken", "nonexistent_vertebra_mount_pkg_xyz:app", "asgi"), "import"),
    ],
    ids=["lifespan", "rsgi_init", "import"],
)
def test_supervisor_worker_startup_error_chains_cause_without_pre_raise_logging(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    mount: tuple[str, Any, str],
    expected_phase: str,
) -> None:
    """Verify Worker.run chains the root cause on WorkerStartupError and emits zero error records itself."""
    monkeypatch.setenv("VERTEBRA_LIFESPAN_TIMEOUT", "0.05")
    monkeypatch.setattr("vertebra.server.worker.runtime.get_request_notify_fd", lambda: -1)
    monkeypatch.setattr("vertebra.server.worker.runner.get_batch", lambda _timeout: [])

    worker = Worker({}, mounts=[mount], max_batches=1)
    with caplog.at_level(logging.DEBUG, logger="vertebra.server.worker"), pytest.raises(WorkerStartupError) as exc_info:
        worker.run()

    assert exc_info.value.prefix == mount[0]
    assert exc_info.value.phase == expected_phase
    assert exc_info.value.__cause__ is not None
    assert [
        record.getMessage()
        for record in caplog.records
        if record.name == "vertebra.server.worker" and record.levelno >= logging.ERROR
    ] == []


class _FailingServerLifespanContext:
    """Context manager whose ``__enter__`` raises during server lifespan startup."""

    def __enter__(self) -> None:
        msg = "plugin lifespan boom"
        raise RuntimeError(msg)

    def __exit__(self, *_exc: object) -> None:
        return None


class _FailingServerLifespanPlugin:
    """Plugin whose ``server_lifespan`` raises during startup."""

    def server_lifespan(self, _app: Any) -> _FailingServerLifespanContext:
        return _FailingServerLifespanContext()


@pytest.mark.parametrize(
    ("case", "oneshot_job", "expected_prefix", "expected_detail"),
    [
        (
            "missing-module",
            None,
            "Worker startup failed during import of",
            "No module named 'missing_worker_mod_xyz'",
        ),
        (
            "missing-attr",
            None,
            "Worker startup failed during import of",
            "has no attribute 'missing_app'",
        ),
        (
            "failing-factory",
            None,
            "Worker startup failed during import of",
            "factory boom",
        ),
        (
            "lifespan-error-serve",
            None,
            "Worker startup failed during lifespan startup for",
            "plugin lifespan boom",
        ),
        (
            "lifespan-error-oneshot",
            "sync_all",
            "Worker startup failed during lifespan startup for",
            "plugin lifespan boom",
        ),
        (
            "worker-startup-error-serve",
            None,
            "Worker startup failed for",
            "db down",
        ),
        (
            "worker-startup-error-oneshot",
            "sync_all",
            "Worker startup failed for",
            "queue init failed",
        ),
        (
            "improper-configuration-serve",
            None,
            "Worker startup failed for",
            "No QueueService configured",
        ),
    ],
    ids=[
        "missing-module",
        "missing-attr",
        "failing-factory",
        "lifespan-error-serve",
        "lifespan-error-oneshot",
        "worker-startup-error-serve",
        "worker-startup-error-oneshot",
        "improper-configuration-serve",
    ],
)
def test_execute_worker_cli_startup_failures_exit_78(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    case: str,
    oneshot_job: str | None,
    expected_prefix: str,
    expected_detail: str,
) -> None:
    """Verify execute_worker_cli logs one root-cause error and returns 78 on import and startup failures."""
    mod_name = f"_test_worker_cli_failure_{case.replace('-', '_')}"
    mod: Any = types.ModuleType(mod_name)
    app_target = f"{mod_name}:app"
    run_until_stopped = False

    if case == "missing-module":
        app_target = "missing_worker_mod_xyz:app"
    elif case == "missing-attr":
        app_target = f"{mod_name}:missing_app"
    elif case == "failing-factory":

        def create_app() -> Vertebra:
            msg = "factory boom"
            raise RuntimeError(msg)

        mod.create_app = create_app
        app_target = f"{mod_name}:create_app"
    elif case in {"lifespan-error-serve", "lifespan-error-oneshot"}:
        mod.app = Vertebra(plugins=[_FailingServerLifespanPlugin()])
    elif case == "worker-startup-error-serve":
        mod.app = Vertebra(plugins=[QueuePlugin(QueueConfig(backend_url="memory://"), auto_register_tasks=False)])
        run_until_stopped = True

        async def _raise_worker_startup(self: WorkerRunner, **_kwargs: Any) -> None:
            msg = "db down"
            raise WorkerStartupError("/api", "lifespan") from RuntimeError(msg)

        monkeypatch.setattr(WorkerRunner, "run", _raise_worker_startup)
    elif case == "worker-startup-error-oneshot":
        mod.app = Vertebra()

        async def _raise_oneshot_startup(_app: Any, _job: str, *, payload: Any = None) -> int:
            msg = "queue init failed"
            raise WorkerStartupError("/", "lifespan") from RuntimeError(msg)

        monkeypatch.setattr(WorkerRunner, "run_oneshot", staticmethod(_raise_oneshot_startup))
    elif case == "improper-configuration-serve":
        mod.app = Vertebra()

    if case != "missing-module":
        monkeypatch.setitem(sys.modules, mod_name, mod)

    with caplog.at_level(logging.ERROR, logger="vertebra.cli.workers"):
        code = execute_worker_cli(
            app_target,
            oneshot_job=oneshot_job,
            run_until_stopped=run_until_stopped,
        )

    assert code == EXIT_STARTUP_FAILURE == 78
    error_records = [
        record for record in caplog.records if record.name == "vertebra.cli.workers" and record.levelno >= logging.ERROR
    ]
    assert len(error_records) == 1
    message = error_records[0].getMessage()
    assert expected_prefix in message
    assert expected_detail in message
    assert error_records[0].exc_info is not None


@pytest.mark.parametrize("exc_type", [KeyError, ValueError], ids=["key-error", "value-error"])
def test_execute_worker_cli_propagates_post_lifespan_oneshot_errors(
    monkeypatch: pytest.MonkeyPatch,
    exc_type: type[Exception],
) -> None:
    """Verify post-lifespan KeyError and ValueError from oneshot execution propagate instead of returning 78."""
    mod_name = f"_test_worker_cli_propagate_{exc_type.__name__.lower()}"
    mod: Any = types.ModuleType(mod_name)
    mod.app = Vertebra()
    monkeypatch.setitem(sys.modules, mod_name, mod)

    async def _raise_err(_app: Any, _job: str, *, payload: Any = None) -> int:
        raise exc_type("unknown job")

    monkeypatch.setattr(WorkerRunner, "run_oneshot", staticmethod(_raise_err))

    with pytest.raises(exc_type, match="unknown job"):
        execute_worker_cli(f"{mod_name}:app", oneshot_job="missing_job")


@pytest.mark.parametrize(
    "conflicting_flag",
    [["--with-workers"], ["--oneshot-job", "sync_all"]],
)
def test_vtb_run_worker_only_rejects_conflicting_flags(
    conflicting_flag: list[str],
) -> None:
    """Vtb run --worker-only rejects --with-workers and --oneshot-job with exit code 2."""
    runner = CliRunner()
    res = runner.invoke(
        cli,
        ["run", "sample_app:app", "--worker-only", "--no-banner", *conflicting_flag],
    )
    assert res.exit_code == 2
    assert "cannot be combined" in res.output


def test_vtb_run_worker_only_invokes_execute_worker_cli_without_server_spawn(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    fake_execute_worker_cli: Callable[..., dict[str, Any]],
) -> None:
    """Vtb run --worker-only dispatches to execute_worker_cli with run_until_stopped=True and health_probe."""
    recorded = fake_execute_worker_cli()

    def fail_supervisor(**_kwargs: Any) -> int:
        msg = "run_supervisor must not be called in --worker-only mode"
        raise AssertionError(msg)

    monkeypatch.setattr(cli_run_mod, "run_supervisor", fail_supervisor)

    res = runner.invoke(
        cli,
        [
            "run",
            "sample_app:app",
            "--worker-only",
            "--host",
            "127.0.0.1",
            "--port",
            "9099",
            "--queues",
            "default,emails",
            "--lane-concurrency",
            "default=4,emails=2",
            "--drain-timeout",
            "15000",
            "--no-banner",
        ],
    )
    assert res.exit_code == 0, res.output
    assert recorded == {
        "app_path": "sample_app:app",
        "queues": "default,emails",
        "concurrency": "4,2",
        "drain_timeout_s": 15.0,
        "oneshot_job": None,
        "payload": None,
        "run_until_stopped": True,
        "health_probe": ("127.0.0.1", 9099),
    }


@pytest.mark.parametrize(
    ("worker_flags", "expected_concurrency", "expected_probe"),
    [
        pytest.param(["--port", "9099"], "10,10", ("127.0.0.1", 9099), id="probe-falls-back-to-host-and-port"),
        pytest.param(
            ["--port", "9099", "--health-port", "9191"], "10,10", ("127.0.0.1", 9191), id="health-port-overrides-port"
        ),
        pytest.param(
            ["--health-host", "0.0.0.0", "--health-port", "9191"],
            "10,10",
            ("0.0.0.0", 9191),
            id="health-host-and-port",
        ),
        pytest.param(["--concurrency", "3"], "3,3", ("127.0.0.1", 8000), id="concurrency-applies-to-every-lane"),
        pytest.param(
            ["--concurrency", "3", "--lane-concurrency", "emails=7"],
            "3,7",
            ("127.0.0.1", 8000),
            id="lane-entry-wins-over-concurrency",
        ),
    ],
)
def test_vtb_run_worker_only_health_probe_and_concurrency_options(
    runner: CliRunner,
    fake_execute_worker_cli: Callable[..., dict[str, Any]],
    worker_flags: list[str],
    expected_concurrency: str,
    expected_probe: tuple[str, int],
) -> None:
    """Vtb run --worker-only takes its probe address from --health-host/--health-port and its lane default from --concurrency."""
    recorded = fake_execute_worker_cli()

    res = runner.invoke(
        cli,
        ["run", "sample_app:app", "--worker-only", "--queues", "default,emails", "--no-banner", *worker_flags],
    )

    assert res.exit_code == 0, res.output
    assert (recorded["concurrency"], recorded["health_probe"]) == (expected_concurrency, expected_probe)


@pytest.mark.parametrize("health_flag", [["--health-port", "9191"], ["--health-host", "0.0.0.0"]])
def test_vtb_run_rejects_health_probe_options_without_worker_only(health_flag: list[str]) -> None:
    """Vtb run rejects --health-host and --health-port unless --worker-only is set."""
    res = CliRunner().invoke(cli, ["run", "sample_app:app", "--no-banner", *health_flag])

    assert res.exit_code == 2
    assert "require --worker-only" in res.output


def test_vtb_run_help_points_to_dev_for_reload() -> None:
    """Vtb run --help names vtb dev as the command that provides auto-reload."""
    res = CliRunner().invoke(cli, ["run", "--help"])

    assert res.exit_code == 0
    assert "vtb dev" in res.output


def test_embedded_python_runtime_detection_guard_and_env_apply(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify packaged binary detection, static-interpreter guard, and loader path injection."""
    pkg_bin_dir = Path(supervisor_mod.__file__).resolve().parent.parent / "bin"
    pkg_bin = pkg_bin_dir / "vertebra-server"
    dev_bin = tmp_path / "target" / "release" / "vertebra-server"

    monkeypatch.delenv("VERTEBRA_SERVER_BINARY", raising=False)
    assert supervisor_mod.is_packaged_server_binary(pkg_bin) is True
    assert supervisor_mod.is_packaged_server_binary(dev_bin) is False

    monkeypatch.setenv("VERTEBRA_SERVER_BINARY", str(pkg_bin))
    assert supervisor_mod.is_packaged_server_binary(pkg_bin) is False
    monkeypatch.delenv("VERTEBRA_SERVER_BINARY", raising=False)

    monkeypatch.setattr("vertebra.supervisor._supervisor.sys.platform", "linux")
    monkeypatch.setattr("vertebra.supervisor._supervisor.sys.base_prefix", str(tmp_path / "pyhome"))
    monkeypatch.setattr(
        "vertebra.supervisor._supervisor.sysconfig.get_config_var",
        {
            "LIBDIR": str(tmp_path / "pyhome" / "lib"),
            "LDLIBRARY": "libpython3.12.so.1.0",
            "ENABLE_SHARED": 1,
        }.get,
    )
    detected = supervisor_mod.EmbeddedPythonRuntime.detect()
    assert detected.is_shared is True
    assert detected.python_home == tmp_path / "pyhome"
    detected.require_shared_library(pkg_bin)

    standalone_lib = tmp_path / "standalone-home" / "lib" / "libpython3.12.so"
    standalone_lib.parent.mkdir(parents=True)
    standalone_lib.write_bytes(b"ELF")
    monkeypatch.setattr("vertebra.supervisor._supervisor.sys.base_prefix", str(tmp_path / "standalone-home"))
    monkeypatch.setattr(
        "vertebra.supervisor._supervisor.sysconfig.get_config_var",
        {
            "LIBDIR": str(standalone_lib.parent),
            "LDLIBRARY": "libpython3.12.so",
            "ENABLE_SHARED": None,
        }.get,
    )
    assert supervisor_mod.EmbeddedPythonRuntime.detect().is_shared is True

    monkeypatch.setattr(
        "vertebra.supervisor._supervisor.sysconfig.get_config_var",
        {
            "LIBDIR": str(tmp_path / "missing-home" / "lib"),
            "LDLIBRARY": "libpython3.12.so",
            "ENABLE_SHARED": None,
        }.get,
    )
    assert supervisor_mod.EmbeddedPythonRuntime.detect().is_shared is False

    monkeypatch.setattr("vertebra.supervisor._supervisor.sys.platform", "darwin")
    monkeypatch.setattr(
        "vertebra.supervisor._supervisor.sysconfig.get_config_var",
        {
            "LIBDIR": "/Library/Frameworks/Python.framework/Versions/3.12/lib",
            "LDLIBRARY": "Python.framework/Versions/3.12/Python",
            "ENABLE_SHARED": 0,
            "PYTHONFRAMEWORK": "Python",
        }.get,
    )
    assert supervisor_mod.EmbeddedPythonRuntime.detect().is_shared is True
    monkeypatch.setattr("vertebra.supervisor._supervisor.sys.platform", "linux")

    monkeypatch.setattr("vertebra.supervisor._supervisor.sys.base_prefix", str(tmp_path / "pyhome"))

    linux_env: dict[str, str] = {"LD_LIBRARY_PATH": "/existing/lib"}
    detected.apply(linux_env)
    assert linux_env["PYTHONHOME"] == str(tmp_path / "pyhome")
    assert linux_env["LD_LIBRARY_PATH"] == f"{tmp_path / 'pyhome' / 'lib'}{os.pathsep}/existing/lib"

    mac_rt = supervisor_mod.EmbeddedPythonRuntime(
        python_home=tmp_path / "pyhome",
        library_dir=tmp_path / "pyhome" / "lib",
        library_name="libpython3.12.dylib",
        is_shared=True,
        platform="darwin",
    )
    mac_env: dict[str, str] = {"DYLD_LIBRARY_PATH": "/opt/lib"}
    mac_rt.apply(mac_env)
    assert mac_env["DYLD_LIBRARY_PATH"] == f"{tmp_path / 'pyhome' / 'lib'}{os.pathsep}/opt/lib"

    win_rt = supervisor_mod.EmbeddedPythonRuntime(
        python_home=tmp_path / "pyhome",
        library_dir=tmp_path / "pyhome",
        library_name="python312.dll",
        is_shared=True,
        platform="win32",
    )
    win_env: dict[str, str] = {"PATH": "/usr/bin"}
    win_rt.apply(win_env)
    assert win_env["PATH"] == f"{tmp_path / 'pyhome'}{os.pathsep}/usr/bin"
    win_rt.require_shared_library(pkg_bin)

    static_rt = supervisor_mod.EmbeddedPythonRuntime(
        python_home=tmp_path / "static-home",
        library_dir=None,
        library_name="libpython3.12.a",
        is_shared=False,
        platform="linux",
    )
    static_rt.require_shared_library(dev_bin)
    with pytest.raises(SystemExit, match="shared libpython"):
        static_rt.require_shared_library(pkg_bin)

    monkeypatch.setattr(supervisor_mod, "find_server_binary", lambda: str(pkg_bin))
    monkeypatch.setattr(supervisor_mod.EmbeddedPythonRuntime, "detect", classmethod(lambda cls: static_rt))
    runner = CliRunner()
    app_file = tmp_path / "sample_cli_app.py"
    app_file.write_text('"""Minimal app."""\nfrom vertebra import Vertebra\napp = Vertebra()\n')
    monkeypatch.syspath_prepend(str(tmp_path))
    res = runner.invoke(cli, ["run", "sample_cli_app:app", "--no-banner"])
    assert res.exit_code == 2
    assert "shared libpython" in res.output

    recorded_env: dict[str, str] = {}

    class _FakePopen:
        pid = 4242

        def __init__(self, _cmd: list[str], env: dict[str, str], **kwargs: Any) -> None:
            recorded_env.update(env)
            recorded_env["_start_new_session"] = str(kwargs.get("start_new_session"))

        def poll(self) -> int | None:
            return None

        def wait(self, timeout: float | None = None) -> int:
            return 0

    monkeypatch.setattr(supervisor_mod.EmbeddedPythonRuntime, "detect", classmethod(lambda cls: detected))
    monkeypatch.setattr("vertebra.supervisor._supervisor.subprocess.Popen", _FakePopen)
    exit_code = supervisor_mod.run_supervisor(server_cmd=[str(dev_bin)], env={"CUSTOM_VAR": "1"})
    assert exit_code == 0
    assert recorded_env["PYTHONHOME"] == str(tmp_path / "pyhome")
    assert recorded_env["LD_LIBRARY_PATH"].startswith(str(tmp_path / "pyhome" / "lib"))


def test_cli_plugin_reexports_match_framework_definitions() -> None:
    """Verify CLIPlugin and CLIPluginProtocol in plugin_registry match framework._plugins."""
    assert CLIPlugin is FrameworkCLIPlugin
    assert CLIPluginProtocol is FrameworkCLIPluginProtocol

    class CustomCLIPlugin(CLIPlugin):
        def on_cli_init(self, cli: click.Group) -> None:
            _ = cli

    plugin = CustomCLIPlugin()
    assert isinstance(plugin, CLIPlugin)
    assert isinstance(plugin, FrameworkCLIPlugin)
    assert isinstance(plugin, CLIPluginProtocol)
    assert isinstance(plugin, FrameworkCLIPluginProtocol)


def test_vertebra_extension_group_subgroup_class_and_injection(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify @ext_group.group() creates plain VertebraGroup subgroups with app/env/ctx injection."""
    monkeypatch.setattr(sys, "path", list(sys.path))
    module_name = "subgroup_inject_app"
    monkeypatch.delitem(sys.modules, module_name, raising=False)
    app_file = tmp_path / f"{module_name}.py"
    app_file.write_text("from vertebra import Vertebra\napp = Vertebra()\n", encoding="utf-8")

    @click.group(cls=VertebraExtensionGroup, name="vtb")
    @click.option("--app", "app_path", default=None)
    @click.option("--app-dir", "app_dir", type=click.Path(exists=True, file_okay=False, path_type=Path), default=None)
    def ext_group(app_path: str | None = None, app_dir: Path | None = None) -> None:
        _ = (app_path, app_dir)

    @ext_group.group()
    def sub() -> None:
        """Subgroup for injection test."""

    @sub.group()
    def nested() -> None:
        """Nested subgroup for injection test."""

    @sub.command()
    def ping(app: Vertebra, env: VertebraEnv, ctx: click.Context) -> None:
        click.echo(f"{type(app).__name__}:{env.app_path}:{isinstance(ctx, click.Context)}")

    assert VertebraGroup.group_class is VertebraGroup
    assert type(sub) is VertebraGroup
    assert not isinstance(sub, VertebraExtensionGroup)
    assert type(nested) is VertebraGroup
    assert not isinstance(nested, VertebraExtensionGroup)

    runner = CliRunner()
    result = runner.invoke(
        ext_group,
        ["--app-dir", str(tmp_path), "--app", f"{module_name}:app", "sub", "ping"],
    )
    assert result.exit_code == 0, result.output
    assert f"Vertebra:{module_name}:app:True" in result.output


def test_vertebra_extension_group_scans_entry_points_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify entry_points(group='vertebra.cli') is scanned only once per extension group."""
    calls: list[str] = []

    class _HealthyEntryPoint:
        name = "ep-hello"

        def load(self) -> click.Command:
            @click.command("ep-hello")
            def ep_hello() -> None:
                click.echo("hello-from-ep")

            return ep_hello

    def fake_entry_points(*, group: str = "") -> list[Any]:
        calls.append(group)
        if group == "vertebra.cli":
            return [_HealthyEntryPoint()]
        return []

    monkeypatch.setattr(importlib.metadata, "entry_points", fake_entry_points)

    ext_group = VertebraExtensionGroup(name="vtb")
    ctx = ext_group.make_context("vtb", ["ep-hello"])
    assert "ep-hello" in ext_group.list_commands(ctx)
    assert ext_group.get_command(ctx, "ep-hello") is not None
    ext_group.format_help(ctx, ctx.make_formatter())
    ext_group.make_context("vtb", ["ep-hello"])
    assert discover_entry_point_commands(ext_group) == []

    runner = CliRunner()
    help_res = runner.invoke(ext_group, ["--help"])
    assert help_res.exit_code == 0, help_res.output
    cmd_res = runner.invoke(ext_group, ["ep-hello"])
    assert cmd_res.exit_code == 0, cmd_res.output
    assert "hello-from-ep" in cmd_res.output

    assert calls.count("vertebra.cli") == 1

    discover_entry_point_commands(ext_group, group="vertebra.other")
    discover_entry_point_commands(ext_group, group="vertebra.other")
    assert calls.count("vertebra.other") == 1


@pytest.mark.parametrize(
    ("exc_factory", "expected_fragment"),
    [
        (lambda: RuntimeError("boom"), "boom"),
        (lambda: ImportError("missing dep"), "missing dep"),
    ],
    ids=["runtime-error", "import-error"],
)
def test_discover_entry_point_commands_logs_warning_and_loads_healthy_plugins(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    exc_factory: Any,
    expected_fragment: str,
) -> None:
    """Verify broken entry points emit warning and debug traceback while healthy plugins still load."""

    class _BrokenEntryPoint:
        name = "broken-plugin"

        def load(self) -> Any:
            raise exc_factory()

    class _HealthyEntryPoint:
        name = "healthy-cmd"

        def load(self) -> click.Command:
            @click.command("healthy-cmd")
            def healthy_cmd() -> None:
                click.echo("healthy-ok")

            return healthy_cmd

    def fake_entry_points(*, group: str = "") -> list[Any]:
        if group == "vertebra.cli":
            return [_BrokenEntryPoint(), _HealthyEntryPoint()]
        return []

    monkeypatch.setattr(importlib.metadata, "entry_points", fake_entry_points)

    ext_group = VertebraExtensionGroup(name="vtb")
    with caplog.at_level(logging.DEBUG, logger="vertebra.cli.plugin_registry"):
        runner = CliRunner()
        res = runner.invoke(ext_group, ["healthy-cmd"])

    assert res.exit_code == 0, res.output
    assert "healthy-ok" in res.output

    warning_messages = [rec.getMessage() for rec in caplog.records if rec.levelno == logging.WARNING]
    assert any("broken-plugin" in msg and expected_fragment in msg for msg in warning_messages)

    debug_records = [rec for rec in caplog.records if rec.levelno == logging.DEBUG]
    assert any("broken-plugin" in rec.getMessage() and rec.exc_info is not None for rec in debug_records)


@pytest.mark.parametrize(
    ("broken_source", "expected_error_fragment"),
    [
        ("def broken(:\napp = None\n", "invalid syntax"),
        ("import nonexistent_vertebra_test_dep_xyz\napp = None\n", "nonexistent_vertebra_test_dep_xyz"),
    ],
    ids=["syntax-error", "import-error"],
)
def test_broken_app_allows_help_and_init_but_surfaces_error_on_missing_or_app_commands(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    broken_source: str,
    expected_error_fragment: str,
) -> None:
    """Verify --help and init survive broken app.py while plugin and app-dependent commands surface the load error."""
    monkeypatch.setattr(sys, "path", list(sys.path))
    monkeypatch.delitem(sys.modules, "app", raising=False)
    monkeypatch.delenv("VERTEBRA_APP", raising=False)
    monkeypatch.delenv("LITESTAR_APP", raising=False)
    monkeypatch.setattr(importlib.metadata, "entry_points", lambda **_kwargs: [])

    bad_dir = tmp_path / "broken_project"
    bad_dir.mkdir()
    (bad_dir / "app.py").write_text(broken_source, encoding="utf-8")

    empty_dir = tmp_path / "empty_project"
    empty_dir.mkdir()

    @click.group(cls=VertebraExtensionGroup, name="vtb")
    @click.option("--app", "app_path", default=None)
    @click.option("--app-dir", "app_dir", type=click.Path(exists=True, file_okay=False, path_type=Path), default=None)
    def test_cli(app_path: str | None = None, app_dir: Path | None = None) -> None:
        _ = (app_path, app_dir)

    @test_cli.command("inspect-app")
    def inspect_app(app: Vertebra, env: VertebraEnv) -> None:
        click.echo(f"{app}:{env.app_path}")

    test_cli.add_command(init_command)

    runner = CliRunner()
    monkeypatch.chdir(bad_dir)

    with caplog.at_level(logging.DEBUG, logger="vertebra.cli.plugin_registry"):
        help_res = runner.invoke(test_cli, ["--help"])
    assert help_res.exit_code == 0, help_res.output
    assert any("Deferred application load error" in rec.getMessage() for rec in caplog.records)

    init_target = tmp_path / "scaffolded_demo"
    init_res = runner.invoke(test_cli, ["init", str(init_target)])
    assert init_res.exit_code == 0, init_res.output
    assert (init_target / "app.py").is_file()

    missing_cmd_res = runner.invoke(test_cli, ["plugin-seed"])
    assert missing_cmd_res.exit_code == EXIT_CONFIG_ERROR
    assert "Failed to load application" in missing_cmd_res.output
    assert expected_error_fragment in missing_cmd_res.output
    assert "No such command" not in missing_cmd_res.output

    app_cmd_res = runner.invoke(test_cli, ["inspect-app"])
    assert app_cmd_res.exit_code == EXIT_CONFIG_ERROR
    assert "Failed to load application" in app_cmd_res.output
    assert expected_error_fragment in app_cmd_res.output

    monkeypatch.chdir(empty_dir)
    unknown_res = runner.invoke(test_cli, ["truly-unknown"])
    assert unknown_res.exit_code != 0
    assert "No such command" in unknown_res.output


class _SampleAppHolder:
    """Helper class with bound factory methods and non-factory callable instances."""

    def build_zero_arg(self) -> Vertebra:
        return Vertebra()

    def build_app(self, *, debug: bool = False) -> Vertebra:
        _ = debug
        return Vertebra()

    def build_required(self, name: str) -> Vertebra:
        _ = name
        return Vertebra()


class _CallableASGIApp:
    """Simulated callable ASGI app instance (e.g. Litestar/FastAPI/Starlette)."""

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        _ = (scope, receive, send)


class _CallableWSGIApp:
    """Simulated callable WSGI app instance (e.g. Flask/Django)."""

    def __call__(self, environ: Any, start_response: Any) -> list[bytes]:
        _ = (environ, start_response)
        return []


def _zero_arg_factory() -> Vertebra:
    return Vertebra()


def _defaulted_factory(settings: str | None = None, *, debug: bool = False) -> Vertebra:
    _ = (settings, debug)
    return Vertebra()


def _required_pos_factory(name: str) -> Vertebra:
    _ = name
    return Vertebra()


def _required_kwonly_factory(*, env: str) -> Vertebra:
    _ = env
    return Vertebra()


def _varargs_wrapper(*args: Any, **kwargs: Any) -> Any:
    return (args, kwargs)


def _wsgi_function(environ: Any, start_response: Any) -> list[bytes]:
    _ = (environ, start_response)
    return []


async def _asgi_function(scope: Any, receive: Any, send: Any) -> None:
    _ = (scope, receive, send)


async def _async_zero_arg() -> Vertebra:
    return Vertebra()


def _generator_factory() -> Iterator[Vertebra]:
    yield Vertebra()


async def _async_generator_factory() -> AsyncIterator[Vertebra]:
    yield Vertebra()


def _defaulted_wsgi_function(environ: Any = None, start_response: Any = None) -> list[bytes]:
    _ = (environ, start_response)
    return []


def _kwargs_only_function(**kwargs: Any) -> Any:
    return kwargs


def _partial_source_with_default(name: str, verbose: bool = False) -> Vertebra:
    _ = (name, verbose)
    return Vertebra()


@pytest.mark.parametrize(
    ("target", "expected"),
    [
        pytest.param(_zero_arg_factory, True, id="zero-arg-function"),
        pytest.param(_SampleAppHolder().build_zero_arg, True, id="bound-method-zero-arg"),
        pytest.param(functools.partial(_required_pos_factory, "prod"), True, id="partial-zero-remaining-params"),
        pytest.param(_defaulted_factory, False, id="multi-default-function-requires-explicit-parens"),
        pytest.param(_SampleAppHolder().build_app, False, id="bound-method-defaulted-requires-explicit-parens"),
        pytest.param(_defaulted_wsgi_function, False, id="defaulted-wsgi-function"),
        pytest.param(_kwargs_only_function, False, id="kwargs-only-function"),
        pytest.param(functools.partial(_partial_source_with_default, "prod"), False, id="partial-with-optional-param"),
        pytest.param(None, False, id="none"),
        pytest.param(Vertebra(), False, id="vertebra-instance"),
        pytest.param(_SampleAppHolder, False, id="class-type"),
        pytest.param(_CallableASGIApp(), False, id="callable-asgi-object"),
        pytest.param(_CallableWSGIApp(), False, id="callable-wsgi-object"),
        pytest.param(type("RsgiObj", (), {"__rsgi__": lambda self: None})(), False, id="rsgi-attr"),
        pytest.param(type("WsgiAttrObj", (), {"wsgi_app": lambda self: None})(), False, id="wsgi-attr"),
        pytest.param(_asgi_function, False, id="asgi-coroutine-function"),
        pytest.param(_async_zero_arg, False, id="async-zero-arg-function"),
        pytest.param(_generator_factory, False, id="generator-function"),
        pytest.param(_async_generator_factory, False, id="async-generator-function"),
        pytest.param(_wsgi_function, False, id="wsgi-two-arg-function"),
        pytest.param(_required_pos_factory, False, id="required-positional-param"),
        pytest.param(_required_kwonly_factory, False, id="required-kwonly-param"),
        pytest.param(_SampleAppHolder().build_required, False, id="bound-method-required-param"),
        pytest.param(_varargs_wrapper, False, id="var-positional-wrapper"),
        pytest.param(functools.partial(_varargs_wrapper), False, id="partial-varargs-wrapper"),
    ],
)
def test_is_app_factory_detection(target: Any, expected: bool) -> None:
    """Verify is_app_factory only accepts zero-parameter synchronous callables for implicit invocation."""
    assert is_app_factory(target) is expected


def test_import_app_resolve_app_env_and_mounts_handle_factories(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify import_app, resolve_app, VertebraEnv, and resolve_mount_target invoke factories safely once."""
    mod_name = "vtb_factory_test_mod"
    mod_file = tmp_path / f"{mod_name}.py"
    mod_file.write_text(
        "from vertebra import Vertebra\ncalls = {'create': 0, 'defaults': 0, 'wsgi_factory': 0, 'inner_wsgi': 0}\ndirect_app = Vertebra()\ndef create_app():\n    calls['create'] += 1\n    return Vertebra()\ndef create_with_defaults(env='dev', *, debug=False):\n    calls['defaults'] += 1\n    return Vertebra()\nasync def asgi_app(scope, receive, send):\n    raise AssertionError('asgi_app must not be invoked during import')\ndef wsgi_app(environ, start_response):\n    raise AssertionError('wsgi_app must not be invoked during import')\ndef varargs_app(*args):\n    raise AssertionError('varargs_app must not be invoked during import')\ndef create_wsgi_app():\n    calls['wsgi_factory'] += 1\n    def inner(environ, start_response):\n        calls['inner_wsgi'] += 1\n        return [b'ok']\n    return inner"
        "\n",
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.delitem(sys.modules, mod_name, raising=False)

    app_from_factory, is_factory = resolve_app(f"{mod_name}:create_app")
    assert isinstance(app_from_factory, Vertebra)
    assert is_factory is True

    app_explicit, is_explicit_factory = resolve_app(f"{mod_name}:create_app()")
    assert isinstance(app_explicit, Vertebra)
    assert is_explicit_factory is True

    app_defaults_implicit, is_defaults_implicit = resolve_app(f"{mod_name}:create_with_defaults")
    assert callable(app_defaults_implicit)
    assert is_defaults_implicit is False

    app_defaults, is_defaults_factory = resolve_app(f"{mod_name}:create_with_defaults()")
    assert isinstance(app_defaults, Vertebra)
    assert is_defaults_factory is True

    raw_fn = import_app(f"{mod_name}:create_app", call_factory=False)
    assert callable(raw_fn)
    assert not isinstance(raw_fn, Vertebra)

    asgi_target, asgi_is_factory = resolve_app(f"{mod_name}:asgi_app")
    assert callable(asgi_target)
    assert asgi_is_factory is False

    wsgi_target, wsgi_is_factory = resolve_app(f"{mod_name}:wsgi_app")
    assert callable(wsgi_target)
    assert wsgi_is_factory is False

    varargs_target, varargs_is_factory = resolve_app(f"{mod_name}:varargs_app")
    assert callable(varargs_target)
    assert varargs_is_factory is False

    env_factory = VertebraEnv.from_env(f"{mod_name}:create_app")
    assert env_factory.is_app_factory is True
    assert isinstance(env_factory.app, Vertebra)

    env_direct = VertebraEnv.from_env(f"{mod_name}:direct_app")
    assert env_direct.is_app_factory is False
    assert isinstance(env_direct.app, Vertebra)

    mounted_implicit = resolve_mount_target(f"{mod_name}:create_wsgi_app")
    mounted_explicit = resolve_mount_target(f"{mod_name}:create_wsgi_app()")
    assert callable(mounted_implicit)
    assert callable(mounted_explicit)

    with pytest.raises(ValueError, match="not callable"):
        resolve_mount_target(f"{mod_name}:direct_app()")

    mod = sys.modules[mod_name]
    assert mod.calls["create"] == 3
    assert mod.calls["defaults"] == 1
    assert mod.calls["wsgi_factory"] == 2
    assert mod.calls["inner_wsgi"] == 0


@pytest.mark.parametrize(
    ("drain_ms", "shutdown_ms", "expected"),
    [
        pytest.param(0, None, 30_000, id="zero-drain-default-floor"),
        pytest.param(10_000, None, 30_000, id="short-drain-default-floor"),
        pytest.param(25_000, None, 30_000, id="boundary-drain-default-floor"),
        pytest.param(30_000, None, 35_000, id="30s-drain-adds-5s-grace"),
        pytest.param(60_000, None, 65_000, id="60s-drain-adds-5s-grace"),
        pytest.param(10_000, 10_000, 10_000, id="explicit-equal-to-drain"),
        pytest.param(10_000, 20_000, 20_000, id="explicit-above-drain"),
    ],
)
def test_resolve_shutdown_timeout_ms_valid(drain_ms: int, shutdown_ms: int | None, expected: int) -> None:
    """Verify resolve_shutdown_timeout_ms derives safe defaults and accepts valid explicit bounds."""
    assert resolve_shutdown_timeout_ms(drain_ms, shutdown_ms) == expected


@pytest.mark.parametrize(
    ("drain_ms", "shutdown_ms"),
    [
        pytest.param(-1, None, id="negative-drain"),
        pytest.param(10_000, 9_999, id="shutdown-below-drain"),
        pytest.param(60_000, 30_000, id="explicit-30s-below-60s-drain"),
    ],
)
def test_resolve_shutdown_timeout_ms_invalid(drain_ms: int, shutdown_ms: int | None) -> None:
    """Verify resolve_shutdown_timeout_ms rejects negative drain or shutdown < drain."""
    with pytest.raises(ValueError):
        resolve_shutdown_timeout_ms(drain_ms, shutdown_ms)


def test_vtb_run_and_litestar_run_shutdown_timeout_resolution_and_errors(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    fake_supervisor: Callable[..., dict[str, Any]],
) -> None:
    """Verify vtb run and Litestar run derive shutdown_timeout_ms >= drain_timeout_ms and fail loudly on invalid pairs."""
    _register_stub_demo_app(monkeypatch)
    captured = fake_supervisor(cli_run_mod, litestar_cli_mod)

    ok_res = runner.invoke(cli, ["run", "demo:app", "--drain-timeout", "60000", "--no-banner"])
    assert ok_res.exit_code == 0, ok_res.output
    assert (captured["drain_timeout_ms"], captured["shutdown_timeout_ms"]) == (60_000, 65_000)

    bad_res = runner.invoke(
        cli,
        ["run", "demo:app", "--drain-timeout", "60000", "--shutdown-timeout", "30000", "--no-banner"],
    )
    assert bad_res.exit_code == EXIT_CONFIG_ERROR
    assert "shutdown_timeout_ms" in bad_res.output

    monkeypatch.setenv("LITESTAR_APP", "demo:app")
    plugin_group = click.Group("litestar")
    VertebraPlugin().on_cli_init(plugin_group)

    ls_ok = runner.invoke(plugin_group, ["run", "--drain-timeout", "45000", "--no-banner"])
    assert ls_ok.exit_code == 0, ls_ok.output
    assert (captured["drain_timeout_ms"], captured["shutdown_timeout_ms"]) == (45_000, 50_000)

    ls_bad = runner.invoke(
        plugin_group,
        ["run", "--drain-timeout", "45000", "--shutdown-timeout", "10000", "--no-banner"],
    )
    assert ls_bad.exit_code == EXIT_CONFIG_ERROR
    assert "shutdown_timeout_ms" in ls_bad.output


def test_entry_point_registries_for_litestar_cli_and_agent_host_adapters(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify lazy entry-point discovery for Litestar CLI builder and AgentPlugin host adapters."""
    from vertebra.agent import plugin as agent_plugin_mod
    from vertebra.extensions.litestar import plugin as litestar_plugin_mod

    builder_calls: list[Any] = []

    def _fake_cli_builder(plugin: Any, enter_lifespan: Any) -> click.Command:
        builder_calls.append((plugin, enter_lifespan))

        @click.command("run")
        def _cmd() -> None:
            return None

        return _cmd

    class _FakeCliEP:
        name = "run"

        def load(self) -> Any:
            return _fake_cli_builder

    adapter_calls: list[tuple[Any, Any]] = []

    def _fake_host_adapter(plugin: Any, app_config: Any) -> Any:
        adapter_calls.append((plugin, app_config))
        return app_config

    class _FakeHostEP:
        name = "tests.unit.cli"

        def load(self) -> Any:
            return _fake_host_adapter

    def _fake_entry_points(*, group: str) -> list[Any]:
        if group == "vertebra.cli.litestar":
            return [_FakeCliEP()]
        if group == "vertebra.agent.host_adapters":
            return [_FakeHostEP()]
        return []

    monkeypatch.setattr(litestar_plugin_mod, "_LITESTAR_CLI_BUILDER", None)
    monkeypatch.setattr(agent_plugin_mod, "_HOST_ADAPTERS", {})
    monkeypatch.setattr(agent_plugin_mod, "_HOST_ADAPTER_LOADED_GROUPS", set())
    monkeypatch.setattr(importlib.metadata, "entry_points", _fake_entry_points)

    target_group = click.Group("litestar")
    vtb_plugin = VertebraPlugin()
    vtb_plugin.on_cli_init(target_group)
    assert "run" in target_group.commands
    assert builder_calls == [(vtb_plugin, litestar_plugin_mod.enter_litestar_server_lifespan)]

    class _MockHostAppConfig:
        pass

    mock_cfg = _MockHostAppConfig()
    agent_plugin = agent_plugin_mod.AgentPlugin()
    assert agent_plugin.on_app_init(mock_cfg) is mock_cfg
    assert adapter_calls == [(agent_plugin, mock_cfg)]


def test_resolve_app_and_run_literal_factory_args_and_no_parent_exec(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    runner: CliRunner,
    fake_supervisor: Callable[..., dict[str, Any]],
) -> None:
    """Verify resolve_app handles literal factory args, rejects **kwargs, and vtb run avoids eager parent call."""
    mod_name = "vtb_literal_factory_probe_mod"
    mod_file = tmp_path / f"{mod_name}.py"
    mod_file.write_text(
        "from vertebra import Vertebra\n"
        "calls = []\n"
        "def create_app(env: str, *, retries: int = 1) -> Vertebra:\n"
        "    calls.append((env, retries))\n"
        "    app = Vertebra()\n"
        "    app.state['env'] = env\n"
        "    app.state['retries'] = retries\n"
        "    return app\n",
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.delitem(sys.modules, mod_name, raising=False)
    try:
        resolved_app, is_factory = resolve_app(f"{mod_name}:create_app('prod', retries=3)")
        assert isinstance(resolved_app, Vertebra)
        assert is_factory is True
        assert resolved_app.state["env"] == "prod"
        assert resolved_app.state["retries"] == 3
        assert sys.modules[mod_name].calls == [("prod", 3)]

        with pytest.raises(ValueError, match="kwargs"):
            resolve_app(f"{mod_name}:create_app(**extra)")

        flask_mod_name = "vtb_flask_lazy_run_probe_mod"
        flask_file = tmp_path / f"{flask_mod_name}.py"
        flask_file.write_text(
            "calls = []\n"
            "def create_flask(env: str = 'dev', *, retries: int = 1):\n"
            "    calls.append((env, retries))\n"
            "    from flask import Flask\n"
            "    return Flask(env)\n",
            encoding="utf-8",
        )
        monkeypatch.delitem(sys.modules, flask_mod_name, raising=False)
        bad_kw_res = runner.invoke(
            cli,
            ["run", "--app", f"{flask_mod_name}:create_flask(**extra)", "--no-banner"],
        )
        assert bad_kw_res.exit_code != 0
        assert "kwargs" in bad_kw_res.output
        assert flask_mod_name not in sys.modules

        captured = fake_supervisor(cli_run_mod, server_cmd=["/bin/true"])
        run_res = runner.invoke(
            cli,
            ["run", "--app", f"{flask_mod_name}:create_flask('staging', retries=2)", "--no-banner"],
        )
        assert run_res.exit_code == 0, run_res.output
        assert captured["env"]["VERTEBRA_APP"] == f"{flask_mod_name}:create_flask('staging', retries=2)"
        assert sys.modules[flask_mod_name].calls == [("staging", 2)]
    finally:
        sys.modules.pop(mod_name, None)
        sys.modules.pop("vtb_flask_lazy_run_probe_mod", None)


def test_vtb_build_help_lists_vacpack_02_options() -> None:
    """Verify vtb build --help lists all 10 vacpack 0.2.0 options without adding top-level commands."""
    runner = CliRunner()
    top_help = runner.invoke(cli, ["--help"])
    assert top_help.exit_code == 0, top_help.output
    assert "vacpack" not in top_help.output.lower()
    assert "prefetch" not in top_help.output.lower()

    build_help = runner.invoke(cli, ["build", "--help"])
    assert build_help.exit_code == 0, build_help.output
    for option in (
        "--compression",
        "--compression-level",
        "--python-size",
        "--min-macos",
        "--lockfile",
        "--no-lock",
        "--extra",
        "--all-extras",
        "--group",
        "--cache-dir",
    ):
        assert option in build_help.output
    assert ".tar.zst" in build_help.output


class _ReadOnlyLitestarApp:
    """Minimal app stub exposing read-only ``debug`` and ``pdb_on_exception`` properties."""

    @property
    def debug(self) -> bool:
        """Always report debug mode disabled and forbid assignment."""
        return False

    @property
    def pdb_on_exception(self) -> bool:
        """Always report PDB mode disabled and forbid assignment."""
        return False


class _DummyLitestarPlugin:
    """Minimal plugin stub exposing ``finalized_app``."""

    def __init__(self, app: Any) -> None:
        self._finalized_app = app

    @property
    def finalized_app(self) -> Any:
        """Return the finalized app stub."""
        return self._finalized_app


class _DummyLitestarEnv:
    """Minimal Litestar CLI environment stub."""

    def __init__(
        self,
        app: Any,
        *,
        app_path: str = "demo:app",
        debug: bool = False,
        pdb: bool = False,
    ) -> None:
        self.app = app
        self.app_path = app_path
        self.debug = debug
        self.pdb = pdb


@contextmanager
def _noop_lifespan(*_args: Any, **_kwargs: Any) -> Generator[None]:
    """No-op lifespan context manager for CLI unit tests."""
    yield


@pytest.mark.parametrize(
    ("cli_flags", "env_debug", "env_pdb", "expected_during_factory", "expected_in_supervisor"),
    [
        (["--debug"], False, False, ("1", None), ("1", None)),
        (["--pdb"], False, False, (None, "1"), (None, "1")),
        (["--debug", "--pdb"], False, False, ("1", "1"), ("1", "1")),
        ([], True, False, (None, None), ("1", None)),
        ([], False, True, (None, None), (None, "1")),
        ([], True, True, (None, None), ("1", "1")),
    ],
    ids=["flag-debug", "flag-pdb", "flag-both", "env-debug", "env-pdb", "env-both"],
)
def test_litestar_run_sets_debug_and_pdb_env_without_mutating_app_and_restores_env(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    fake_supervisor: Callable[..., dict[str, Any]],
    cli_flags: list[str],
    env_debug: bool,
    env_pdb: bool,
    expected_during_factory: tuple[str | None, str | None],
    expected_in_supervisor: tuple[str | None, str | None],
) -> None:
    """Flags set env before ``raw_env()`` runs, app properties stay untouched, and env restores on exit."""
    for key in ("LITESTAR_DEBUG", "LITESTAR_PDB", "LITESTAR_PORT", "LITESTAR_HOST", "LITESTAR_APP", "VERTEBRA_APP"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("LITESTAR_PORT", "9999")
    monkeypatch.setenv("LITESTAR_HOST", "0.0.0.0")
    monkeypatch.setenv("LITESTAR_APP", "initial:app")
    monkeypatch.setenv("VERTEBRA_APP", "initial_vtb:app")

    app = _ReadOnlyLitestarApp()
    observed_during_factory: list[tuple[str | None, str | None]] = []
    observed_during_supervisor: list[tuple[str | None, str | None]] = []

    def _raw_env_factory() -> _DummyLitestarEnv:
        observed_during_factory.append((os.environ.get("LITESTAR_DEBUG"), os.environ.get("LITESTAR_PDB")))
        return _DummyLitestarEnv(app, app_path="factory:app", debug=env_debug, pdb=env_pdb)

    def _on_supervisor(_kwargs: dict[str, Any]) -> None:
        observed_during_supervisor.append((os.environ.get("LITESTAR_DEBUG"), os.environ.get("LITESTAR_PDB")))
        assert os.environ.get("LITESTAR_PORT") == "8123"
        assert os.environ.get("LITESTAR_HOST") == "127.0.0.2"
        assert os.environ.get("LITESTAR_APP") == "factory:app"
        assert os.environ.get("VERTEBRA_APP") == "factory:app"

    fake_supervisor(litestar_cli_mod, on_call=_on_supervisor)
    cmd = build_litestar_run_command(cast("Any", _DummyLitestarPlugin(app)), _noop_lifespan)
    group = click.Group("litestar")
    group.add_command(cmd)

    result = runner.invoke(
        group,
        ["run", "--no-banner", "--port", "8123", "--host", "127.0.0.2", *cli_flags],
        obj=_raw_env_factory,
    )

    assert result.exit_code == 0, result.output
    assert observed_during_factory == [expected_during_factory]
    assert observed_during_supervisor == [expected_in_supervisor]
    assert app.debug is False
    assert app.pdb_on_exception is False
    assert os.environ.get("LITESTAR_DEBUG") is None
    assert os.environ.get("LITESTAR_PDB") is None
    assert os.environ.get("LITESTAR_PORT") == "9999"
    assert os.environ.get("LITESTAR_HOST") == "0.0.0.0"
    assert os.environ.get("LITESTAR_APP") == "initial:app"
    assert os.environ.get("VERTEBRA_APP") == "initial_vtb:app"


def test_litestar_run_restores_env_when_raw_env_factory_raises(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Environment mutations made before ``raw_env()`` are reverted if the factory raises."""
    monkeypatch.delenv("LITESTAR_DEBUG", raising=False)
    monkeypatch.delenv("LITESTAR_PDB", raising=False)

    def _boom() -> _DummyLitestarEnv:
        assert os.environ.get("LITESTAR_DEBUG") == "1"
        assert os.environ.get("LITESTAR_PDB") == "1"
        msg = "boom"
        raise RuntimeError(msg)

    cmd = build_litestar_run_command(cast("Any", _DummyLitestarPlugin(_ReadOnlyLitestarApp())), _noop_lifespan)
    group = click.Group("litestar")
    group.add_command(cmd)

    result = runner.invoke(group, ["run", "--no-banner", "--debug", "--pdb"], obj=_boom)

    assert result.exit_code != 0
    assert isinstance(result.exception, RuntimeError)
    assert os.environ.get("LITESTAR_DEBUG") is None
    assert os.environ.get("LITESTAR_PDB") is None
    assert os.environ.get("LITESTAR_FORCE_DEBUG") is None
    assert os.environ.get("LITESTAR_FORCE_PDB") is None


def test_supervisor_forwards_sighup_enforces_sigterm_timeout_and_uses_killpg(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Supervisor starts POSIX children in a new session, forwards SIGHUP via os.kill, and escalates via killpg."""
    import signal

    from vertebra.supervisor import _supervisor as supervisor_mod

    sent_signals: list[tuple[int, int]] = []
    killpg_calls: list[tuple[int, int]] = []
    captured_kwargs: dict[str, Any] = {}
    installed_handlers: dict[int, Any] = {}

    class _HangingProc:
        pid = 9001

        def __init__(self, _cmd: list[str], **kwargs: Any) -> None:
            captured_kwargs.update(kwargs)
            self.sent: list[int] = []
            self.waits = 0

        def poll(self) -> int | None:
            return None

        def send_signal(self, signum: int) -> None:
            self.sent.append(signum)

        def kill(self) -> None:
            self.sent.append(-9)

        def wait(self, timeout: float | None = None) -> int:
            self.waits += 1
            if self.waits == 1:
                if hasattr(signal, "SIGHUP") and signal.SIGHUP in installed_handlers:
                    installed_handlers[signal.SIGHUP](signal.SIGHUP, None)
                installed_handlers[signal.SIGTERM](signal.SIGTERM, None)
            if timeout is not None and self.waits <= 3:
                raise subprocess.TimeoutExpired(cmd="server", timeout=timeout)
            return -9

    sup_any: Any = supervisor_mod
    monkeypatch.setattr(sup_any.subprocess, "Popen", _HangingProc)
    monkeypatch.setattr(sup_any.os, "kill", lambda pid, sig: sent_signals.append((pid, sig)))
    monkeypatch.setattr(sup_any.os, "killpg", lambda pgid, sig: killpg_calls.append((pgid, sig)))
    monkeypatch.setattr(sup_any.signal, "getsignal", lambda _sig: signal.SIG_DFL)
    monkeypatch.setattr(sup_any.signal, "signal", installed_handlers.__setitem__)
    monkeypatch.setattr(
        supervisor_mod.EmbeddedPythonRuntime,
        "require_shared_library",
        lambda self, _binary: None,
    )

    rc = supervisor_mod.run_supervisor(
        server_cmd=["/bin/true"],
        env={},
        drain_timeout_ms=10,
        shutdown_timeout_ms=10,
    )
    assert rc == -9
    if os.name == "posix":
        assert captured_kwargs.get("start_new_session") is True
        assert sent_signals == [(9001, signal.SIGHUP)]
        assert killpg_calls == [(9001, signal.SIGKILL)]


def test_litestar_run_exports_force_env_warns_readonly_debug_and_uses_public_helpers(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    fake_supervisor: Callable[..., dict[str, Any]],
) -> None:
    """Litestar run exports FORCE env vars, warns on read-only debug=False, and reuses public litestar.cli helpers."""
    monkeypatch.delenv("LITESTAR_FORCE_DEBUG", raising=False)
    monkeypatch.delenv("LITESTAR_FORCE_PDB", raising=False)
    app = _ReadOnlyLitestarApp()
    seen: dict[str, Any] = {}

    def _on_supervisor(_kwargs: dict[str, Any]) -> None:
        seen["force_debug"] = os.environ.get("LITESTAR_FORCE_DEBUG")
        seen["force_pdb"] = os.environ.get("LITESTAR_FORCE_PDB")

    fake_supervisor(litestar_cli_mod, on_call=_on_supervisor)
    fake_cli = types.SimpleNamespace(
        isatty=lambda: True,
        show_app_info=lambda target: seen.setdefault("shown", target),
        validate_ssl_file_paths=lambda c, k: (c, k),
        create_ssl_files=lambda c, k: (c, k),
    )
    monkeypatch.setitem(sys.modules, "litestar.cli", fake_cli)
    monkeypatch.setattr(
        litestar_cli_mod,
        "render_banner",
        lambda **kwargs: seen.setdefault("banner_log_level", kwargs.get("log_level")),
    )
    preflight_calls: list[Any] = []
    monkeypatch.setattr(litestar_cli_mod, "preflight_colocated_workers", preflight_calls.append)

    cmd = build_litestar_run_command(cast("Any", _DummyLitestarPlugin(app)), _noop_lifespan)
    group = click.Group("litestar")
    group.add_command(cmd)
    result = runner.invoke(
        group,
        ["run", "--debug", "--pdb", "--log-level", "warning", "--with-workers"],
        obj=_DummyLitestarEnv(app, app_path="demo:app"),
    )
    assert result.exit_code == 0, result.output
    assert seen["force_debug"] == "1"
    assert seen["force_pdb"] == "1"
    assert seen["banner_log_level"] == "warning"
    assert seen["shown"] is app
    assert preflight_calls == [app]
    assert "read-only debug property" in result.output
    assert os.environ.get("LITESTAR_FORCE_DEBUG") is None
    assert os.environ.get("LITESTAR_FORCE_PDB") is None
