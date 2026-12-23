"""Unit tests for co-located WorkerRunner in vtb run / vtb dev and vtb run --oneshot-job."""

import asyncio
import socket
import sys
import threading
import time
import types
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

from vertebra.cli import cli
from vertebra.cli import dev as cli_dev_mod
from vertebra.cli import run as cli_run_mod
from vertebra.cli import workers as cli_workers_mod
from vertebra.cli.errors import EXIT_CONFIG_ERROR
from vertebra.cli.launch import ServerLaunchEnv, load_workers_pyproject_config
from vertebra.framework import Vertebra
from vertebra.framework.di import Provider
from vertebra.framework.queues import QueueConfig, QueueService, task
from vertebra.server.lanes import QUEUE_SERVICE_STATE_KEY, WorkerRunner
from vertebra.server.platform import HealthProbeServer, LameDuckController, ZPagesRegistry
from vertebra.server.worker import Worker
from vertebra.server.worker.runtime import resolve_colocated_queue_service
from vertebra.telemetry.otel import EventLoopRecorder
from vertebra.utils.serializers import decode_json


@pytest.fixture
def runner() -> CliRunner:
    """Return a Click CLI test runner."""
    return CliRunner()


def _register_stub_app(monkeypatch: pytest.MonkeyPatch, module_name: str, *, with_queue: bool = True) -> None:
    dependencies: dict[Any, Any] = {}
    if with_queue:
        qs = QueueService(QueueConfig(backend_url="memory://"))
        dependencies[QueueService] = Provider.value(qs, key=QueueService, scope="app")
    mod = types.ModuleType(module_name)
    mod.__dict__["app"] = Vertebra(dependencies=dependencies)
    monkeypatch.setitem(sys.modules, module_name, mod)


def test_vtb_run_with_workers_cli_flags_populate_server_launch_env(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify vtb run --with-workers --queues --lane-concurrency populates ServerLaunchEnv."""
    captured: dict[str, Any] = {}
    _register_stub_app(monkeypatch, "sample_app")

    monkeypatch.setattr(cli_run_mod, "build_server_command", lambda: ["vertebra-server"])

    def fake_supervisor(*, server_cmd: list[str], env: dict[str, str], **_kwargs: Any) -> int:
        captured["cmd"] = server_cmd
        captured["env"] = dict(env)
        return 0

    monkeypatch.setattr(cli_run_mod, "run_supervisor", fake_supervisor)

    res = runner.invoke(
        cli,
        [
            "run",
            "sample_app:app",
            "--with-workers",
            "--queues",
            "default,embeddings",
            "--lane-concurrency",
            "default=4,embeddings=1",
            "--no-banner",
        ],
    )
    assert res.exit_code == 0, res.output
    assert captured["env"]["VERTEBRA_WITH_WORKERS"] == "1"
    assert captured["env"]["VERTEBRA_WORKER_QUEUES"] == "default,embeddings"
    assert captured["env"]["VERTEBRA_WORKER_LANE_CONCURRENCY"] == "default=4,embeddings=1"


def test_vtb_dev_with_workers_cli_flags_populate_server_launch_env(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify vtb dev --with-workers --queues --lane-concurrency populates ServerLaunchEnv."""
    captured: dict[str, Any] = {}
    _register_stub_app(monkeypatch, "sample_app")

    monkeypatch.setattr(cli_dev_mod, "build_server_command", lambda: ["vertebra-server"])
    monkeypatch.setattr(cli_dev_mod, "_start_frontend_dev", lambda *args, **kwargs: (None, None))

    def fake_supervisor(*, server_cmd: list[str], env: dict[str, str], **_kwargs: Any) -> int:
        captured["cmd"] = server_cmd
        captured["env"] = dict(env)
        return 0

    monkeypatch.setattr(cli_dev_mod, "run_supervisor", fake_supervisor)

    res = runner.invoke(
        cli,
        [
            "dev",
            "sample_app:app",
            "--with-workers",
            "--queues",
            "default,agent",
            "--lane-concurrency",
            "default=2,agent=1",
            "--no-banner",
        ],
    )
    assert res.exit_code == 0, res.output
    assert captured["env"]["VERTEBRA_WITH_WORKERS"] == "1"
    assert captured["env"]["VERTEBRA_WORKER_QUEUES"] == "default,agent"
    assert captured["env"]["VERTEBRA_WORKER_LANE_CONCURRENCY"] == "default=2,agent=1"


def test_pyproject_tool_vertebra_workers_config_resolution(
    runner: CliRunner,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify [tool.vertebra.workers] in pyproject.toml configures ServerLaunchEnv by default."""
    pyproject = tmp_path / "pyproject.toml"
    pyproject.write_text(
        """
[project]
name = "demo"

[tool.vertebra.workers]
enabled_in_run = true
queues = ["default", "embeddings"]
lanes = { default = 8, embeddings = 1 }
""".strip()
        + "\n",
        encoding="utf-8",
    )
    with_workers, queues, lane_map = load_workers_pyproject_config(tmp_path)
    assert with_workers is True
    assert queues == ("default", "embeddings")
    assert lane_map == {"default": 8, "embeddings": 1}

    launch_env = ServerLaunchEnv(
        app_path="demo:app",
        host="127.0.0.1",
        port=8000,
        with_workers=with_workers,
        worker_queues=queues,
        worker_lane_concurrency=lane_map,
    )
    env = launch_env.to_environ(base={})
    assert env["VERTEBRA_WITH_WORKERS"] == "1"
    assert env["VERTEBRA_WORKER_QUEUES"] == "default,embeddings"
    assert env["VERTEBRA_WORKER_LANE_CONCURRENCY"] == "default=8,embeddings=1"

    lanes = WorkerRunner.parse_lane_concurrency(
        env["VERTEBRA_WORKER_QUEUES"],
        env["VERTEBRA_WORKER_LANE_CONCURRENCY"],
    )
    by_name = {lane.queue_name: lane for lane in lanes}
    assert by_name["default"].concurrency == 8
    assert by_name["embeddings"].concurrency == 1

    monkeypatch.chdir(tmp_path)
    _register_stub_app(monkeypatch, "demo")
    monkeypatch.setattr(cli_run_mod, "build_server_command", lambda: ["vertebra-server"])
    captured: dict[str, Any] = {}

    def _fake_run_supervisor(*, env: dict[str, str], **_kw: Any) -> int:
        captured["env"] = dict(env)
        return 0

    monkeypatch.setattr(cli_run_mod, "run_supervisor", _fake_run_supervisor)
    res = runner.invoke(cli, ["run", "demo:app", "--no-banner"])
    assert res.exit_code == 0, res.output
    assert captured["env"]["VERTEBRA_WITH_WORKERS"] == "1"
    assert captured["env"]["VERTEBRA_WORKER_QUEUES"] == "default,embeddings"
    assert captured["env"]["VERTEBRA_WORKER_LANE_CONCURRENCY"] == "default=8,embeddings=1"


def test_vtb_workers_run_oneshot_with_payload(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify vtb run app:app --oneshot-job <job> --payload <json> executes job and exits 0."""
    received_payloads: list[Any] = []

    class DummyApp:
        def __init__(self) -> None:
            self.jobs = {
                "backfill_vectors": self._run_backfill,
            }
            self.state: dict[str, Any] = {}

        async def _run_backfill(self, payload: dict[str, Any] | None = None) -> None:
            received_payloads.append(payload)

    dummy_app = DummyApp()
    monkeypatch.setattr("vertebra.cli.workers.import_app", lambda _path: dummy_app)

    res = runner.invoke(
        cli,
        [
            "run",
            "app:app",
            "--oneshot-job",
            "backfill_vectors",
            "--payload",
            '{"batch":100}',
        ],
    )
    assert res.exit_code == 0, res.output
    assert received_payloads == [{"batch": 100}]


def test_worker_starts_and_drains_colocated_worker_runner(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify Worker.run starts and drains a co-located WorkerRunner when VERTEBRA_WITH_WORKERS=1."""
    lifecycle_events: list[tuple[str, Any]] = []

    async def fake_run(self: WorkerRunner, **_kwargs: Any) -> None:
        lifecycle_events.append(("started", tuple(self.lanes.keys())))

    async def fake_stop(self: WorkerRunner) -> None:
        lifecycle_events.append(("stopped", self.is_stopping))

    monkeypatch.setattr(WorkerRunner, "run", fake_run)
    monkeypatch.setattr(WorkerRunner, "stop", fake_stop)
    monkeypatch.setenv("VERTEBRA_WITH_WORKERS", "1")
    monkeypatch.setenv("VERTEBRA_WORKER_QUEUES", "default,embeddings")
    monkeypatch.setenv("VERTEBRA_WORKER_LANE_CONCURRENCY", "default=4,embeddings=1")
    monkeypatch.setattr("vertebra.server.worker.runtime.get_request_notify_fd", lambda: -1)
    monkeypatch.setattr("vertebra.server.worker.runner.get_batch", lambda _timeout: [object()])
    monkeypatch.setattr(Worker, "_process_batch", lambda *args, **kwargs: None)

    worker = Worker({}, max_batches=1)
    worker.run()

    assert ("started", ("default", "embeddings")) in lifecycle_events
    assert any(evt[0] == "stopped" for evt in lifecycle_events)


def test_worker_binds_resolved_queue_service_from_app_state(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Worker.run resolves QueueService from VERTEBRA_QUEUE_SERVICE state and executes queued tasks."""
    qs = QueueService()
    executed: list[int] = []
    task_done = threading.Event()

    @task(lane="io")
    async def process_item(item_id: int) -> int:
        executed.append(item_id)
        task_done.set()
        return item_id * 2

    qs.register(process_item)
    asyncio.run(qs.enqueue("process_item", 21))

    app_double = type("AppWithQueue", (), {"state": {QUEUE_SERVICE_STATE_KEY: qs}})()

    batches_seen = 0

    def wait_and_yield_one_batch(_timeout: int) -> list[object]:
        nonlocal batches_seen
        batches_seen += 1
        if batches_seen == 1:
            assert task_done.wait(timeout=2.0)
        return [object()]

    monkeypatch.setenv("VERTEBRA_WITH_WORKERS", "1")
    monkeypatch.setenv("VERTEBRA_WORKER_QUEUES", "io")
    monkeypatch.setenv("VERTEBRA_WORKER_LANE_CONCURRENCY", "io=1")
    monkeypatch.setattr("vertebra.server.worker.runtime.get_request_notify_fd", lambda: -1)
    monkeypatch.setattr("vertebra.server.worker.runner.get_batch", wait_and_yield_one_batch)
    monkeypatch.setattr(Worker, "_process_batch", lambda *_args, **_kwargs: None)

    w = Worker({}, app_obj=app_double, max_batches=1)
    w.run()

    assert executed == [21]


def test_vtb_workers_run_continuous_mode_executes_queued_task_until_stopped(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """execute_worker_cli with run_until_stopped=True processes queued work and stops cleanly."""
    qs = QueueService()
    done_event = threading.Event()
    async_waiters: list[tuple[asyncio.AbstractEventLoop, asyncio.Event]] = []
    executed: list[str] = []

    @task(lane="io")
    async def process_job(label: str) -> None:
        executed.append(label)
        done_event.set()
        for target_loop, target_event in async_waiters:
            target_loop.call_soon_threadsafe(target_event.set)

    qs.register(process_job)
    asyncio.run(qs.enqueue("process_job", "continuous"))

    app_double = type("WorkerApp", (), {"state": {QUEUE_SERVICE_STATE_KEY: qs}})()
    monkeypatch.setattr(cli_workers_mod, "import_app", lambda _path: app_double)

    orig_run = WorkerRunner.run

    async def stop_after_task(self: WorkerRunner, **kwargs: Any) -> None:
        async_done_event = asyncio.Event()
        async_waiters.append((asyncio.get_running_loop(), async_done_event))
        if done_event.is_set():
            async_done_event.set()

        async def _trigger_stop() -> None:
            await asyncio.wait_for(async_done_event.wait(), timeout=2.0)
            self._stopping = True

        stopper = asyncio.create_task(_trigger_stop())
        try:
            await orig_run(self, **kwargs)
        finally:
            await stopper

    monkeypatch.setattr(WorkerRunner, "run", stop_after_task)

    code = cli_workers_mod.execute_worker_cli(
        "worker_app:app",
        queues="io",
        concurrency="1",
        drain_timeout_s=2.0,
        run_until_stopped=True,
    )

    assert code == 0
    assert executed == ["continuous"]


@pytest.mark.parametrize(
    ("method", "path", "draining", "expected_status"),
    [
        ("GET", "/healthz", False, 200),
        ("GET", "/readyz", False, 200),
        ("GET", "/statusz", False, 200),
        ("GET", "/varz", False, 200),
        ("POST", "/healthz", False, 405),
        ("GET", "/missing", False, 404),
        ("GET", "/healthz", True, 503),
        ("GET", "/readyz", True, 503),
    ],
)
def test_health_probe_server_endpoints_and_lame_duck(
    method: str,
    path: str,
    draining: bool,
    expected_status: int,
) -> None:
    """HealthProbeServer responds with expected HTTP status codes across endpoints and drain mode."""
    zpages = ZPagesRegistry("vertebra-worker", lame_duck=LameDuckController())
    if draining:
        zpages.lame_duck.enter_lame_duck()

    async def _run_probe_check() -> None:
        probe = HealthProbeServer(zpages, host="127.0.0.1", port=0)
        await probe.start()
        try:
            reader, writer = await asyncio.open_connection("127.0.0.1", probe.bound_port)
            try:
                writer.write(
                    f"{method} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n".encode("ascii")
                )
                await writer.drain()
                raw = await reader.read()
            finally:
                writer.close()
                await writer.wait_closed()
            status_line = raw.split(b"\r\n", 1)[0].decode("ascii")
            assert f" {expected_status} " in status_line
            if expected_status == 405:
                assert b"Allow: GET\r\n" in raw
        finally:
            await probe.stop()

    asyncio.run(_run_probe_check())


def test_vtb_run_worker_only_serves_health_probe_and_exits_cleanly(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """execute_worker_cli with health_probe serves HTTP /healthz until signalled."""
    qs = QueueService()
    app_state: dict[str, Any] = {QUEUE_SERVICE_STATE_KEY: qs}
    app_double = type("WorkerOnlyApp", (), {"state": app_state})()
    monkeypatch.setattr(cli_workers_mod, "import_app", lambda _path: app_double)

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe_sock:
        probe_sock.bind(("127.0.0.1", 0))
        probe_port = probe_sock.getsockname()[1]

    probe_ready = threading.Event()
    orig_set_var = ZPagesRegistry.set_var

    def signal_probe_ready(self: ZPagesRegistry, key: str, value: Any) -> None:
        orig_set_var(self, key, value)
        if key == "worker_state" and value == "ready":
            probe_ready.set()

    monkeypatch.setattr(ZPagesRegistry, "set_var", signal_probe_ready)

    result_box: list[int] = []

    def run_worker_only_thread() -> None:
        code = cli_workers_mod.execute_worker_cli(
            "worker_only_app:app",
            queues="io",
            concurrency="1",
            drain_timeout_s=2.0,
            run_until_stopped=True,
            health_probe=("127.0.0.1", probe_port),
        )
        result_box.append(code)

    thread = threading.Thread(target=run_worker_only_thread, daemon=True)
    thread.start()
    try:
        assert probe_ready.wait(timeout=5.0)
        with socket.create_connection(("127.0.0.1", probe_port), timeout=2.0) as client:
            client.sendall(b"GET /healthz HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")
            response_bytes = client.recv(4096)

        assert b"200 OK" in response_bytes
        runner = app_state.get("vertebra_worker_runner")
        assert runner is not None
        runner._stopping = True
        thread.join(timeout=3.0)
        assert not thread.is_alive()
    finally:
        runner = app_state.get("vertebra_worker_runner")
        if runner is not None:
            runner._stopping = True
        thread.join(timeout=1.0)

    assert result_box == [0]


@pytest.mark.parametrize(
    ("zpages", "zpages_token", "base", "expected_enabled", "expected_token"),
    [
        (False, None, {}, None, None),
        (True, " test-token-placeholder ", {}, "1", "test-token-placeholder"),
        (True, "   ", {}, "1", None),
        (
            False,
            None,
            {"VERTEBRA_ZPAGES_ENABLED": "1", "VERTEBRA_ZPAGES_TOKEN": "test-token-placeholder"},
            "1",
            "test-token-placeholder",
        ),
    ],
)
def test_server_launch_env_zpages_options(
    zpages: bool,
    zpages_token: str | None,
    base: dict[str, str],
    expected_enabled: str | None,
    expected_token: str | None,
) -> None:
    """ServerLaunchEnv emits VERTEBRA_ZPAGES_* only when configured and preserves base overrides."""
    launch_env = ServerLaunchEnv(
        app_path="app:app",
        host="127.0.0.1",
        port=8000,
        zpages=zpages,
        zpages_token=zpages_token,
    )
    env = launch_env.to_environ(base=base)
    if expected_enabled is None:
        assert "VERTEBRA_ZPAGES_ENABLED" not in env
    else:
        assert env["VERTEBRA_ZPAGES_ENABLED"] == expected_enabled
    if expected_token is None:
        assert "VERTEBRA_ZPAGES_TOKEN" not in env
    else:
        assert env["VERTEBRA_ZPAGES_TOKEN"] == expected_token


def test_vtb_run_zpages_cli_flags_populate_server_launch_env(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify vtb run --zpages --zpages-token forwards Z-Pages env vars to the supervisor."""
    captured: dict[str, Any] = {}
    _register_stub_app(monkeypatch, "sample_app")

    monkeypatch.setattr(cli_run_mod, "build_server_command", lambda: ["vertebra-server"])

    def fake_supervisor(*, server_cmd: list[str], env: dict[str, str], **_kwargs: Any) -> int:
        captured["cmd"] = server_cmd
        captured["env"] = dict(env)
        return 0

    monkeypatch.setattr(cli_run_mod, "run_supervisor", fake_supervisor)

    res = runner.invoke(
        cli,
        [
            "run",
            "sample_app:app",
            "--zpages",
            "--zpages-token",
            "test-token-placeholder",
            "--no-banner",
        ],
    )
    assert res.exit_code == 0, res.output
    assert captured["env"]["VERTEBRA_ZPAGES_ENABLED"] == "1"
    assert captured["env"]["VERTEBRA_ZPAGES_TOKEN"] == "test-token-placeholder"


def test_vtb_run_worker_only_rejects_zpages_token(runner: CliRunner) -> None:
    """Verify vtb run --worker-only --zpages-token fails closed with EXIT_CONFIG_ERROR."""
    res = runner.invoke(
        cli,
        [
            "run",
            "sample_app:app",
            "--worker-only",
            "--zpages-token",
            "test-token-placeholder",
        ],
    )
    assert res.exit_code == EXIT_CONFIG_ERROR, res.output
    assert "--zpages-token cannot be combined with --worker-only" in res.output


def _http_get_json(port: int, path: str) -> tuple[int, dict[str, Any]]:
    """Perform a simple HTTP/1.1 GET request against 127.0.0.1 and decode the JSON body."""
    with socket.create_connection(("127.0.0.1", port), timeout=2.0) as client:
        client.sendall(f"GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n".encode("ascii"))
        chunks: list[bytes] = []
        while True:
            chunk = client.recv(4096)
            if not chunk:
                break
            chunks.append(chunk)
    raw = b"".join(chunks)
    header_bytes, _, body_bytes = raw.partition(b"\r\n\r\n")
    status_line = header_bytes.split(b"\r\n", 1)[0].decode("ascii")
    status_code = int(status_line.split(" ", 2)[1])
    payload = decode_json(body_bytes)
    assert isinstance(payload, dict)
    return status_code, payload


def _allocate_ephemeral_port() -> int:
    """Bind an ephemeral localhost TCP port and return its port number."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


@pytest.mark.parametrize("telemetry_env", ["1", "true"])
def test_vtb_run_worker_only_exports_loop_telemetry_when_enabled(
    monkeypatch: pytest.MonkeyPatch,
    telemetry_env: str,
) -> None:
    """execute_worker_cli samples loop lag and exports loop_telemetry on /varz when enabled."""
    monkeypatch.setenv("VERTEBRA_LOOP_TELEMETRY", telemetry_env)
    monkeypatch.setenv("VERTEBRA_LOOP_TELEMETRY_INTERVAL", "0.01")

    qs = QueueService()
    app_state: dict[str, Any] = {QUEUE_SERVICE_STATE_KEY: qs}
    app_double = type("WorkerOnlyTelemetryApp", (), {"state": app_state})()
    monkeypatch.setattr(cli_workers_mod, "import_app", lambda _path: app_double)

    probe_port = _allocate_ephemeral_port()
    probe_ready = threading.Event()
    orig_set_var = ZPagesRegistry.set_var

    def signal_probe_ready(self: ZPagesRegistry, key: str, value: Any) -> None:
        orig_set_var(self, key, value)
        if key == "worker_state" and value == "ready":
            probe_ready.set()

    monkeypatch.setattr(ZPagesRegistry, "set_var", signal_probe_ready)

    result_box: list[int] = []

    def run_worker_only_thread() -> None:
        code = cli_workers_mod.execute_worker_cli(
            "worker_only_telemetry_app:app",
            queues="io",
            concurrency="1",
            drain_timeout_s=2.0,
            run_until_stopped=True,
            health_probe=("127.0.0.1", probe_port),
        )
        result_box.append(code)

    thread = threading.Thread(target=run_worker_only_thread, daemon=True)
    thread.start()
    try:
        assert probe_ready.wait(timeout=5.0)
        deadline = time.monotonic() + 2.0
        payload: dict[str, Any] = {}
        while time.monotonic() < deadline:
            status_code, payload = _http_get_json(probe_port, "/varz")
            assert status_code == 200
            worker_telemetry = payload.get("loop_telemetry", {}).get("worker", {})
            if "0" in worker_telemetry.get("shards", {}):
                break
            time.sleep(0.01)

        assert "loop_telemetry" in payload
        worker_telemetry = payload["loop_telemetry"]["worker"]
        shard = worker_telemetry["shards"]["0"]
        assert shard["lag_ms"] >= 0.0
        assert shard["active_tasks"] >= 1
        assert worker_telemetry["lag_histogram"]["count"] >= 1
        assert isinstance(app_state.get("vertebra_loop_recorder"), EventLoopRecorder)

        runner = app_state.get("vertebra_worker_runner")
        assert runner is not None
        runner._stopping = True
        thread.join(timeout=3.0)
        assert not thread.is_alive()
    finally:
        runner = app_state.get("vertebra_worker_runner")
        if runner is not None:
            runner._stopping = True
        thread.join(timeout=1.0)

    assert result_box == [0]


@pytest.mark.parametrize("telemetry_env", [None, "0", "false"])
def test_vtb_run_worker_only_omits_loop_telemetry_when_disabled(
    monkeypatch: pytest.MonkeyPatch,
    telemetry_env: str | None,
) -> None:
    """execute_worker_cli omits loop_telemetry from /varz and state when VERTEBRA_LOOP_TELEMETRY is off."""
    if telemetry_env is None:
        monkeypatch.delenv("VERTEBRA_LOOP_TELEMETRY", raising=False)
    else:
        monkeypatch.setenv("VERTEBRA_LOOP_TELEMETRY", telemetry_env)

    qs = QueueService()
    app_state: dict[str, Any] = {QUEUE_SERVICE_STATE_KEY: qs}
    app_double = type("WorkerOnlyNoTelemetryApp", (), {"state": app_state})()
    monkeypatch.setattr(cli_workers_mod, "import_app", lambda _path: app_double)

    probe_port = _allocate_ephemeral_port()
    probe_ready = threading.Event()
    orig_set_var = ZPagesRegistry.set_var

    def signal_probe_ready(self: ZPagesRegistry, key: str, value: Any) -> None:
        orig_set_var(self, key, value)
        if key == "worker_state" and value == "ready":
            probe_ready.set()

    monkeypatch.setattr(ZPagesRegistry, "set_var", signal_probe_ready)

    result_box: list[int] = []

    def run_worker_only_thread() -> None:
        code = cli_workers_mod.execute_worker_cli(
            "worker_only_no_telemetry_app:app",
            queues="io",
            concurrency="1",
            drain_timeout_s=2.0,
            run_until_stopped=True,
            health_probe=("127.0.0.1", probe_port),
        )
        result_box.append(code)

    thread = threading.Thread(target=run_worker_only_thread, daemon=True)
    thread.start()
    try:
        assert probe_ready.wait(timeout=5.0)
        status_code, payload = _http_get_json(probe_port, "/varz")
        assert status_code == 200
        assert "loop_telemetry" not in payload
        assert "vertebra_loop_recorder" not in app_state

        runner = app_state.get("vertebra_worker_runner")
        assert runner is not None
        runner._stopping = True
        thread.join(timeout=3.0)
        assert not thread.is_alive()
    finally:
        runner = app_state.get("vertebra_worker_runner")
        if runner is not None:
            runner._stopping = True
        thread.join(timeout=1.0)

    assert result_box == [0]


@pytest.mark.parametrize("raw_interval", ["invalid", "0", "-1", "nan", "inf"])
def test_vtb_run_worker_only_invalid_loop_telemetry_interval_falls_back(
    monkeypatch: pytest.MonkeyPatch,
    raw_interval: str,
) -> None:
    """Invalid VERTEBRA_LOOP_TELEMETRY_INTERVAL values fall back to 1.0s and still attach recorder."""
    monkeypatch.setenv("VERTEBRA_LOOP_TELEMETRY", "1")
    monkeypatch.setenv("VERTEBRA_LOOP_TELEMETRY_INTERVAL", raw_interval)

    qs = QueueService()
    app_state: dict[str, Any] = {QUEUE_SERVICE_STATE_KEY: qs}
    app_double = type("WorkerOnlyInvalidIntervalApp", (), {"state": app_state})()
    monkeypatch.setattr(cli_workers_mod, "import_app", lambda _path: app_double)

    probe_port = _allocate_ephemeral_port()
    probe_ready = threading.Event()
    observed_intervals: list[float] = []
    orig_interval = Worker._loop_telemetry_interval
    orig_set_var = ZPagesRegistry.set_var

    def capture_interval() -> float:
        resolved = orig_interval()
        observed_intervals.append(resolved)
        return resolved

    def signal_probe_ready(self: ZPagesRegistry, key: str, value: Any) -> None:
        orig_set_var(self, key, value)
        if key == "worker_state" and value == "ready":
            probe_ready.set()

    monkeypatch.setattr(Worker, "_loop_telemetry_interval", staticmethod(capture_interval))
    monkeypatch.setattr(ZPagesRegistry, "set_var", signal_probe_ready)

    result_box: list[int] = []

    def run_worker_only_thread() -> None:
        code = cli_workers_mod.execute_worker_cli(
            "worker_only_invalid_interval_app:app",
            queues="io",
            concurrency="1",
            drain_timeout_s=2.0,
            run_until_stopped=True,
            health_probe=("127.0.0.1", probe_port),
        )
        result_box.append(code)

    thread = threading.Thread(target=run_worker_only_thread, daemon=True)
    thread.start()
    try:
        assert probe_ready.wait(timeout=5.0)
        status_code, payload = _http_get_json(probe_port, "/varz")
        assert status_code == 200
        assert "loop_telemetry" in payload
        assert "worker" in payload["loop_telemetry"]
        assert isinstance(app_state.get("vertebra_loop_recorder"), EventLoopRecorder)
        assert observed_intervals == [1.0]

        runner = app_state.get("vertebra_worker_runner")
        assert runner is not None
        runner._stopping = True
        thread.join(timeout=3.0)
        assert not thread.is_alive()
    finally:
        runner = app_state.get("vertebra_worker_runner")
        if runner is not None:
            runner._stopping = True
        thread.join(timeout=1.0)

    assert result_box == [0]


@pytest.mark.parametrize(
    ("state_keys", "expected_controller", "expected_healthz"),
    [
        pytest.param(("zpages",), "registry", 503, id="registry-without-controller"),
        pytest.param(("zpages", "lame_duck"), "state", 200, id="registry-and-separate-controller"),
        pytest.param(("lame_duck",), "state", 503, id="controller-without-registry"),
    ],
)
def test_execute_worker_cli_drains_through_the_controller_its_zpages_registry_reports(
    state_keys: tuple[str, ...],
    expected_controller: str,
    expected_healthz: int,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The worker CLI uses the registry's own drain controller unless application state names a separate one."""
    registry = ZPagesRegistry("orders-worker")
    controllers = {"registry": registry.lame_duck, "state": LameDuckController()}
    available: dict[str, Any] = {"zpages": registry, "lame_duck": controllers["state"]}
    app_state: dict[str, Any] = {QUEUE_SERVICE_STATE_KEY: QueueService(), **{key: available[key] for key in state_keys}}
    app_double = type("WorkerOnlyApp", (), {"state": app_state})()
    monkeypatch.setattr(cli_workers_mod, "import_app", lambda _path: app_double)

    exit_code = cli_workers_mod.execute_worker_cli(
        "worker_only_app:app",
        queues="io",
        concurrency="1",
        drain_timeout_s=1.0,
    )

    assert exit_code == 0
    assert app_state["vertebra_lame_duck"] is controllers[expected_controller]
    assert app_state["vertebra_worker_runner"].lame_duck is controllers[expected_controller]
    controllers[expected_controller].enter_lame_duck()
    healthz_status, _healthz_body = app_state["vertebra_zpages"].handle_zpage("/healthz")
    assert healthz_status == expected_healthz


@pytest.mark.parametrize(
    ("env_value", "expected_drain_s"),
    [
        pytest.param("12500", 12.5, id="configured-drain-timeout-ms"),
        pytest.param("0", 0.0, id="zero-drain-timeout-ms"),
        pytest.param("invalid", 5.0, id="invalid-falls-back-to-default"),
        pytest.param(None, 5.0, id="unset-falls-back-to-default"),
    ],
)
def test_colocated_worker_runner_honors_vertebra_drain_timeout_ms(
    env_value: str | None,
    expected_drain_s: float,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify Worker.run configures co-located WorkerRunner lane drain_timeout_s from VERTEBRA_DRAIN_TIMEOUT_MS."""
    observed_timeouts: list[float] = []

    async def fake_run(self: WorkerRunner, **_kwargs: Any) -> None:
        observed_timeouts.extend(lane.drain_timeout_s for lane in self.lanes.values())

    async def fake_stop(self: WorkerRunner) -> None:
        return None

    monkeypatch.setattr(WorkerRunner, "run", fake_run)
    monkeypatch.setattr(WorkerRunner, "stop", fake_stop)
    monkeypatch.setenv("VERTEBRA_WITH_WORKERS", "1")
    monkeypatch.setenv("VERTEBRA_WORKER_QUEUES", "default")
    if env_value is None:
        monkeypatch.delenv("VERTEBRA_DRAIN_TIMEOUT_MS", raising=False)
    else:
        monkeypatch.setenv("VERTEBRA_DRAIN_TIMEOUT_MS", env_value)
    monkeypatch.setattr("vertebra.server.worker.runtime.get_request_notify_fd", lambda: -1)
    monkeypatch.setattr("vertebra.server.worker.runner.get_batch", lambda _timeout: [object()])
    monkeypatch.setattr(Worker, "_process_batch", lambda *_args, **_kwargs: None)

    Worker({}, max_batches=1).run()
    assert observed_timeouts == [expected_drain_s]


def test_execute_worker_cli_and_colocated_worker_wire_queue_config_on_drain(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify QueueConfig.on_drain is forwarded into WorkerRunner by both worker CLI and co-located Worker."""
    drain_calls: list[str] = []

    async def on_drain_cb() -> None:
        drain_calls.append("drained")

    qs = QueueService(config=QueueConfig(on_drain=on_drain_cb))
    app_state: dict[str, Any] = {QUEUE_SERVICE_STATE_KEY: qs}
    app_double = type("DrainApp", (), {"state": app_state})()
    monkeypatch.setattr(cli_workers_mod, "import_app", lambda _path: app_double)

    exit_code = cli_workers_mod.execute_worker_cli(
        "drain_app:app",
        queues="io",
        concurrency="1",
        drain_timeout_s=1.0,
    )
    assert exit_code == 0
    assert app_state["vertebra_worker_runner"].on_drain is on_drain_cb
    assert drain_calls == ["drained"]

    monkeypatch.setenv("VERTEBRA_WITH_WORKERS", "1")
    monkeypatch.setenv("VERTEBRA_WORKER_QUEUES", "io")
    monkeypatch.setattr("vertebra.server.worker.runtime.get_request_notify_fd", lambda: -1)
    monkeypatch.setattr("vertebra.server.worker.runner.get_batch", lambda _timeout: [object()])
    monkeypatch.setattr(Worker, "_process_batch", lambda *_args, **_kwargs: None)

    Worker({}, app_obj=app_double, max_batches=1).run()
    assert drain_calls == ["drained", "drained"]


def test_worker_resolves_app_di_queue_service_even_with_stateful_mount_lacking_queue() -> None:
    """A mounted sub-app with an empty state dict does not hide a DI-registered QueueService on the root app."""
    qs = QueueService(QueueConfig(backend_url="memory://"))
    root_app = Vertebra(
        dependencies={QueueService: Provider.value(qs, key=QueueService, scope="app")},
    )
    sub_app = type("MountedSubApp", (), {"state": {}})()
    worker = Worker({}, mounts=[("/sub", sub_app, "asgi")], app_obj=root_app, max_batches=1)

    assert resolve_colocated_queue_service(worker, lifespan_states={}) is qs


def test_vtb_run_with_workers_preflight_rejects_app_without_queue_before_supervisor(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Vtb run --with-workers fails with EXIT_CONFIG_ERROR before run_supervisor when no QueueService is configured."""
    mod_name = "_vtb_test_run_no_queue"
    mod = types.ModuleType(mod_name)
    mod.__dict__["app"] = Vertebra()
    monkeypatch.setitem(sys.modules, mod_name, mod)
    monkeypatch.setattr(cli_run_mod, "build_server_command", lambda: ["vertebra-server"])

    supervisor_called = False

    def fail_if_called(**_kwargs: Any) -> int:
        nonlocal supervisor_called
        supervisor_called = True
        return 0

    monkeypatch.setattr(cli_run_mod, "run_supervisor", fail_if_called)

    res = runner.invoke(cli, ["run", f"{mod_name}:app", "--with-workers", "--no-banner"])
    assert res.exit_code == EXIT_CONFIG_ERROR, res.output
    assert supervisor_called is False
    assert "QueuePlugin" in res.output


def test_vtb_run_with_workers_preflight_accepts_di_registered_queue_service(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Vtb run --with-workers passes preflight and invokes run_supervisor for DI-registered QueueService."""
    qs = QueueService(QueueConfig(backend_url="memory://"))
    mod_name = "_vtb_test_run_di_queue"
    mod = types.ModuleType(mod_name)
    mod.__dict__["app"] = Vertebra(
        dependencies={QueueService: Provider.value(qs, key=QueueService, scope="app")},
    )
    monkeypatch.setitem(sys.modules, mod_name, mod)
    monkeypatch.setattr(cli_run_mod, "build_server_command", lambda: ["vertebra-server"])

    called: list[dict[str, str]] = []

    def fake_supervisor(*, env: dict[str, str], **_kwargs: Any) -> int:
        called.append(dict(env))
        return 0

    monkeypatch.setattr(cli_run_mod, "run_supervisor", fake_supervisor)

    res = runner.invoke(cli, ["run", f"{mod_name}:app", "--with-workers", "--no-banner"])
    assert res.exit_code == 0, res.output
    assert len(called) == 1
    assert called[0]["VERTEBRA_WITH_WORKERS"] == "1"


def test_vtb_run_with_workers_preflight_checks_mounted_apps(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Vtb run --with-workers --mount passes when a mount provides QueueService and fails when none do."""
    base_mod_name = "_vtb_test_run_mount_base"
    base_mod = types.ModuleType(base_mod_name)
    base_mod.__dict__["app"] = Vertebra()

    qs = QueueService(QueueConfig(backend_url="memory://"))
    sub_with_q_name = "_vtb_test_run_mount_with_queue"
    sub_with_q = types.ModuleType(sub_with_q_name)
    sub_with_q.__dict__["app"] = Vertebra(
        dependencies={QueueService: Provider.value(qs, key=QueueService, scope="app")},
    )

    sub_no_q_name = "_vtb_test_run_mount_no_queue"
    sub_no_q = types.ModuleType(sub_no_q_name)
    sub_no_q.__dict__["app"] = Vertebra()

    monkeypatch.setitem(sys.modules, base_mod_name, base_mod)
    monkeypatch.setitem(sys.modules, sub_with_q_name, sub_with_q)
    monkeypatch.setitem(sys.modules, sub_no_q_name, sub_no_q)
    monkeypatch.setattr(cli_run_mod, "build_server_command", lambda: ["vertebra-server"])

    supervisor_calls = 0

    def fake_supervisor(**_kwargs: Any) -> int:
        nonlocal supervisor_calls
        supervisor_calls += 1
        return 0

    monkeypatch.setattr(cli_run_mod, "run_supervisor", fake_supervisor)

    ok_res = runner.invoke(
        cli,
        ["run", f"{base_mod_name}:app", "--mount", f"/sub={sub_with_q_name}:app", "--with-workers", "--no-banner"],
    )
    assert ok_res.exit_code == 0, ok_res.output
    assert supervisor_calls == 1

    fail_res = runner.invoke(
        cli,
        ["run", f"{base_mod_name}:app", "--mount", f"/sub={sub_no_q_name}:app", "--with-workers", "--no-banner"],
    )
    assert fail_res.exit_code == EXIT_CONFIG_ERROR, fail_res.output
    assert supervisor_calls == 1


@pytest.mark.parametrize(
    ("mount_target", "expected_fragment"),
    [
        pytest.param("not_a_valid_mount_target", "module:attr", id="malformed-in-app-mount"),
        pytest.param("_vtb_test_run_broken_mount:broken_factory()", "boom-factory", id="broken-factory-mount"),
    ],
)
def test_vtb_run_with_workers_preflight_fails_closed_on_malformed_or_broken_mount(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    mount_target: str,
    expected_fragment: str,
) -> None:
    """Vtb run --with-workers fails closed with EXIT_CONFIG_ERROR on malformed or failing mount targets."""
    broken_mod_name = "_vtb_test_run_broken_mount"
    broken_mod = types.ModuleType(broken_mod_name)

    def broken_factory() -> Any:
        msg = "boom-factory"
        raise RuntimeError(msg)

    broken_mod.__dict__["broken_factory"] = broken_factory

    base_mod_name = "_vtb_test_run_bad_mount_base"
    base_mod = types.ModuleType(base_mod_name)
    base_app = Vertebra()
    base_app._mounts.append(("/sub", mount_target, "auto"))
    base_mod.__dict__["app"] = base_app

    monkeypatch.setitem(sys.modules, broken_mod_name, broken_mod)
    monkeypatch.setitem(sys.modules, base_mod_name, base_mod)
    monkeypatch.setattr(cli_run_mod, "build_server_command", lambda: ["vertebra-server"])

    supervisor_called = False

    def fail_if_called(**_kwargs: Any) -> int:
        nonlocal supervisor_called
        supervisor_called = True
        return 0

    monkeypatch.setattr(cli_run_mod, "run_supervisor", fail_if_called)

    res = runner.invoke(cli, ["run", f"{base_mod_name}:app", "--with-workers", "--no-banner"])
    assert res.exit_code == EXIT_CONFIG_ERROR, res.output
    assert supervisor_called is False
    assert expected_fragment in res.output


@pytest.mark.parametrize(
    ("args", "expected_fragment"),
    [
        (["run", "demo:app", "--payload", '{"a":1}'], "--oneshot-job"),
        (["run", "demo:app", "--oneshot-job", "job1", "--payload", "{not-json"], "--payload"),
    ],
    ids=["payload-without-oneshot", "invalid-payload-json"],
)
def test_vtb_run_payload_validation_errors(
    runner: CliRunner,
    args: list[str],
    expected_fragment: str,
) -> None:
    """Vtb run rejects --payload without --oneshot-job and rejects invalid JSON payloads."""
    res = runner.invoke(cli, args)
    assert res.exit_code == 2
    assert expected_fragment in res.output


@pytest.mark.parametrize("failure_mode", ["stop-raises", "cancelled"], ids=["stop-raises", "cancelled"])
def test_execute_worker_cli_shields_probe_server_stop_on_runner_failure(
    monkeypatch: pytest.MonkeyPatch,
    failure_mode: str,
) -> None:
    """Verify probe_server.stop() still executes under shield_cleanup if runner.stop() raises or cancels."""
    events: list[str] = []

    class _FakeProbeServer:
        def __init__(self, *_args: Any, **_kwargs: Any) -> None:
            self.bound_port = 18080

        async def start(self) -> None:
            events.append("probe:start")

        async def stop(self) -> None:
            events.append("probe:stop")

    async def _fake_run(self: WorkerRunner, **_kwargs: Any) -> None:
        _ = self
        events.append("runner:run")
        if failure_mode == "cancelled":
            raise asyncio.CancelledError

    async def _fake_stop(self: WorkerRunner) -> None:
        _ = self
        events.append("runner:stop")
        if failure_mode == "stop-raises":
            msg = "runner drain failure"
            raise RuntimeError(msg)

    qs = QueueService(QueueConfig(backend_url="memory://"))
    app = Vertebra(dependencies={QueueService: Provider.value(qs, key=QueueService, scope="app")})

    monkeypatch.setattr(cli_workers_mod, "import_app", lambda _path: app)
    monkeypatch.setattr(cli_workers_mod, "HealthProbeServer", _FakeProbeServer)
    monkeypatch.setattr(WorkerRunner, "run", _fake_run)
    monkeypatch.setattr(WorkerRunner, "stop", _fake_stop)

    if failure_mode == "stop-raises":
        with pytest.raises(RuntimeError, match="runner drain failure"):
            cli_workers_mod.execute_worker_cli(
                "demo:app",
                run_until_stopped=True,
                health_probe=("127.0.0.1", 0),
            )
    else:
        with pytest.raises(asyncio.CancelledError):
            cli_workers_mod.execute_worker_cli(
                "demo:app",
                run_until_stopped=True,
                health_probe=("127.0.0.1", 0),
            )

    assert events == ["probe:start", "runner:run", "runner:stop", "probe:stop"]
