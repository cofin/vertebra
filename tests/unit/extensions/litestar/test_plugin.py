"""Unit tests for VertebraPlugin, TaskGroup-compatible AsgiRunner, and BuildOrchestrator ecosystem export."""

import abc
import asyncio
import contextlib
import inspect
import os
import subprocess
import sys
import threading
import warnings
from collections.abc import AsyncGenerator, AsyncIterator, Callable, Generator, Iterator, Sequence
from datetime import timedelta
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import TYPE_CHECKING, Any

import click
import pytest
from a2a.server.agent_execution import AgentExecutor
from a2a.types import AgentCapabilities as ProtoAgentCapabilities
from a2a.types import AgentCard as ProtoAgentCard
from a2a.types import AgentInterface as ProtoAgentInterface
from click.testing import CliRunner
from litestar import Litestar, Request, get, post
from litestar.channels import ChannelsPlugin
from litestar.channels.backends.memory import MemoryChannelsBackend
from litestar.cli.main import litestar_group as litestar_cli_group
from litestar.config.compression import CompressionConfig
from litestar.config.cors import CORSConfig
from litestar.plugins import CLIPlugin, InitPlugin
from litestar.response import Stream
from litestar.static_files import create_static_files_router
from litestar.stores.base import Store
from litestar.testing import AsyncTestClient, TestClient

from tests._support.resp_server import Resp3FakeServer
from tests._support.resp_server import resp3_server as resp3_server
from vertebra._vertebra import Request as NativeRequest
from vertebra.agent.a2a import A2ABindingsConfig, A2AConfig, A2AService, AgentCard, FileUriPolicy
from vertebra.agent.agents import AgentMessage
from vertebra.agent.confirmation import CacheConfirmationStore
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.schema import Tool
from vertebra.agent.hooks import BaseRuntimeHook
from vertebra.agent.mcp import MCPConfig
from vertebra.agent.plugin import AgentPlugin, AgentPluginConfig
from vertebra.agent.runtime import AgentRuntime, GenerationOptions, ModelDelta
from vertebra.agent.sessions import BufferedSessionStore, MemorySessionStore
from vertebra.agent.workflow import Edge, Workflow, WorkflowContext, node
from vertebra.agent.workflow_store import CacheWorkflowCheckpointStore
from vertebra.build import BuildOrchestrator
from vertebra.cache import AsyncCacheStore, SyncCacheStore
from vertebra.cli import litestar as litestar_cli_mod
from vertebra.db.adapters.redis import AsyncRedisDriver, RedisConfig
from vertebra.db.adapters.valkey import AsyncValkeyDriver, ValkeyConfig
from vertebra.extensions.litestar import (
    MemoryStore,
    ObjectKVStore,
    ObjectStoreFileSystemAdapter,
    ResponseCacheStore,
    VertebraConfig,
    VertebraPlugin,
    enter_litestar_server_lifespan,
)
from vertebra.extensions.litestar.agent import on_litestar_app_init
from vertebra.extensions.litestar.channels import ChannelsBackend, create_channels_plugin
from vertebra.extensions.litestar.mcp import LitestarA2AMount, create_mcp_plugin
from vertebra.extensions.litestar.store import RedisStore, ValkeyStore, _RedisStoreImpl, _ValkeyStoreImpl
from vertebra.server.channels import ChannelBus
from vertebra.server.loops import EventLoopPool
from vertebra.server.protocols.asgi.runner import AsgiRunner
from vertebra.server.responses.background import schedule_coros
from vertebra.server.routing.compiled import get_attached_fastpath
from vertebra.storage import AsyncObjectStore, LocalConfig, MemoryConfig, StreamingStorageResponse
from vertebra.typing import ImproperConfigurationError, MissingDependencyError
from vertebra.utils.concurrency import CancelScope, TaskGroup
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import decode_json, encode_msgpack_bytes

if TYPE_CHECKING:
    from litestar_mcp import A2AConfig as LitestarA2AConfig
    from litestar_mcp import LitestarA2A, LitestarMCP
    from litestar_mcp import MCPConfig as LitestarMCPConfig

    _LITESTAR_MCP_MOD: Any
else:
    _LITESTAR_MCP_MOD = import_optional("litestar_mcp")
    LitestarA2AConfig: Any = getattr(_LITESTAR_MCP_MOD, "A2AConfig", None)
    LitestarA2A: Any = getattr(_LITESTAR_MCP_MOD, "LitestarA2A", object)
    LitestarMCP: Any = getattr(_LITESTAR_MCP_MOD, "LitestarMCP", object)
    LitestarMCPConfig: Any = getattr(_LITESTAR_MCP_MOD, "MCPConfig", None)

_requires_litestar_mcp = pytest.mark.skipif(_LITESTAR_MCP_MOD is None, reason="litestar-mcp is not installed")


class _LifecycleTrackerPlugin(CLIPlugin):
    """Test CLIPlugin recording entry and exit of server_lifespan."""

    __slots__ = ("entered", "exited", "seen_app_env")

    def __init__(self) -> None:
        self.entered = False
        self.exited = False
        self.seen_app_env: str | None = None

    def on_cli_init(self, cli: click.Group) -> None:
        _ = cli

    @contextlib.contextmanager
    def server_lifespan(self, app: Any) -> Generator[None]:
        _ = app
        self.entered = True
        self.seen_app_env = os.environ.get("LITESTAR_APP")
        try:
            yield
        finally:
            self.exited = True


def test_litestar_plugin_on_app_init_and_server_lifespan(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify VertebraPlugin preserves standalone Python compression and strips it only when vertebra-server is active."""
    monkeypatch.setenv("LITESTAR_APP", "")
    monkeypatch.delenv("LITESTAR_APP", raising=False)
    monkeypatch.delenv("VERTEBRA_SERVER_ACTIVE", raising=False)
    monkeypatch.delenv("VERTEBRA_RUST_OFFLOAD", raising=False)
    tracker = _LifecycleTrackerPlugin()
    vtb_plugin = VertebraPlugin(VertebraConfig(enable_health_endpoint=True, health_path="/_vtb/healthz"))

    @get("/ping", sync_to_thread=False)
    def ping() -> dict[str, str]:
        return {"status": "pong"}

    standalone_app = Litestar(
        route_handlers=[ping],
        plugins=[vtb_plugin, tracker],
        compression_config=CompressionConfig(backend="zstd", minimum_size=512),
        cors_config=CORSConfig(allow_origins=["https://console.example.com"]),
    )

    assert standalone_app.compression_config is not None
    assert standalone_app.state["_vertebra_offloaded_compression_config"] is not None
    assert standalone_app.state["_vertebra_offloaded_cors_config"] is not None
    assert vtb_plugin.offload_plan is not None
    assert vtb_plugin.offload_plan.compression is not None
    assert vtb_plugin.offload_plan.compression.backend == "zstd"
    vtb_plugin.on_cli_init(None)

    with enter_litestar_server_lifespan(standalone_app, app_path="example.app:app"):
        assert tracker.entered is True
        assert tracker.seen_app_env == "example.app:app"
        assert os.environ["LITESTAR_APP"] == "example.app:app"
    assert tracker.exited is True

    monkeypatch.setenv("VERTEBRA_SERVER_ACTIVE", "1")
    active_plugin = VertebraPlugin(VertebraConfig(enable_health_endpoint=True, health_path="/_vtb/healthz"))
    active_app = Litestar(
        route_handlers=[ping],
        plugins=[active_plugin],
        compression_config=CompressionConfig(backend="zstd", minimum_size=512),
        cors_config=CORSConfig(allow_origins=["https://console.example.com"]),
    )
    assert active_app.compression_config is None
    assert active_plugin.offload_plan is not None
    exported_cfg = decode_json(active_app.state["vertebra_offload_config_json"])
    assert exported_cfg["compression"]["backend"] == "zstd"
    assert exported_cfg["cors"]["allow_origins"] == ["https://console.example.com"]

    disabled_plugin = VertebraPlugin(
        VertebraConfig(
            offload_compression=False,
            offload_cors=False,
            offload_static_files=False,
            offload_openapi=False,
        )
    )
    app_no_offload = Litestar(
        route_handlers=[ping],
        plugins=[disabled_plugin],
        compression_config=CompressionConfig(backend="zstd", minimum_size=512),
        cors_config=CORSConfig(allow_origins=["https://console.example.com"]),
    )
    assert app_no_offload.compression_config is not None
    assert app_no_offload.cors_config is not None
    assert disabled_plugin.offload_plan is not None
    assert disabled_plugin.offload_plan.compression is None
    assert disabled_plugin.offload_plan.cors is None
    assert disabled_plugin.offload_plan.static_mounts == ()
    assert disabled_plugin.offload_plan.openapi is None


def test_asgi_runner_invokes_attached_vertebra_fastpath(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify AsgiRunner invokes __vertebra_fastpath__ directly for eligible routes and falls back for unmatched paths."""
    monkeypatch.delenv("VERTEBRA_SERVER_ACTIVE", raising=False)
    vtb_plugin = VertebraPlugin()

    @get("/accelerated", sync_to_thread=False)
    def accelerated() -> dict[str, str]:
        return {"fast": "yes"}

    litestar_app = Litestar(route_handlers=[accelerated], plugins=[vtb_plugin])
    bypass = get_attached_fastpath(litestar_app)
    assert bypass is not None

    class _FastPathOnlyAsgiWrapper:
        def __init__(self, inner: Any, fastpath: Any) -> None:
            self._inner = inner
            self.__vertebra_fastpath__ = fastpath
            self.fallback_paths: list[str] = []

        async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
            if scope["path"] == "/accelerated":
                raise AssertionError("outer ASGI router must be bypassed for eligible fastpath routes")
            self.fallback_paths.append(scope["path"])
            await self._inner(scope, receive, send)

    wrapper = _FastPathOnlyAsgiWrapper(litestar_app, bypass)
    runner = AsgiRunner(wrapper)
    try:
        responses = runner(
            [
                NativeRequest.from_parts("GET", "/accelerated", b"", request_id=1, handler_id=1),
                NativeRequest.from_parts("GET", "/missing", b"", request_id=2, handler_id=1),
            ]
        )
        assert len(responses) == 2
        assert responses[0].status == 200
        assert decode_json(bytes(responses[0].body)) == {"fast": "yes"}
        assert responses[1].status == 404
        assert wrapper.fallback_paths == ["/missing"]
    finally:
        runner.close()


def test_asgi_runner_supports_task_group() -> None:
    """Verify AsgiRunner executes handlers that spawn TaskGroup without RuntimeError."""
    results_log: list[str] = []

    @get("/concurrent")
    async def concurrent_handler() -> dict[str, int]:
        async def child_worker(label: str) -> None:
            await asyncio.sleep(0)
            results_log.append(label)

        async with TaskGroup() as tg:
            tg.start_soon(child_worker, "w1")
            tg.start_soon(child_worker, "w2")
        return {"count": len(results_log)}

    app = Litestar(route_handlers=[concurrent_handler])

    runner = AsgiRunner(app)
    try:
        responses = runner([NativeRequest.from_parts("GET", "/concurrent", b"", request_id=1, handler_id=1)])
        assert len(responses) == 1
        assert responses[0].status == 200
        assert sorted(results_log) == ["w1", "w2"]
    finally:
        runner.close()


def test_drive_coro_promotes_yielded_coroutine_to_asyncio_task() -> None:
    """Verify _drive_coro promotes a coroutine that yields into a real asyncio.Task for structured concurrency."""
    observed: dict[str, Any] = {"has_task": False}
    finished = threading.Event()

    async def yielded_then_task_group() -> None:
        try:
            await asyncio.sleep(0)
            async with TaskGroup() as tg:
                observed["has_task"] = asyncio.current_task() is not None
                _ = tg
        finally:
            finished.set()

    pool = EventLoopPool(size=1)
    try:
        schedule_coros(pool, [yielded_then_task_group()])
        assert finished.wait(timeout=2.0)
    finally:
        pool.stop()

    assert observed["has_task"] is True


def test_build_orchestrator_exports_litestar_vite_and_asyncapi(tmp_path: Path) -> None:
    """Verify BuildOrchestrator exports litestar-vite and litestar-asyncapi schemas when present on the app."""

    class _StubVitePlugin:
        __slots__ = ()

        def export_vite_metadata(self) -> dict[str, Any]:
            return {"ssr": False, "base": "/static/", "entry": "src/main.ts"}

    class _StubAsyncAPIPlugin:
        __slots__ = ()

        def export_asyncapi_schema(self) -> dict[str, Any]:
            return {"asyncapi": "3.0.0", "info": {"title": "Events", "version": "1.0.0"}}

    @get("/status", sync_to_thread=False)
    def status_handler() -> dict[str, str]:
        return {"ok": "true"}

    app = Litestar(route_handlers=[status_handler])
    app.state["vite_plugin"] = _StubVitePlugin()
    app.state["asyncapi_plugin"] = _StubAsyncAPIPlugin()

    orchestrator = BuildOrchestrator(tmp_path)
    exported = orchestrator.export_litestar_artifacts(app, output_dir=tmp_path)

    assert "vite" in exported
    assert "asyncapi" in exported
    assert decode_json(exported["vite"].read_text(encoding="utf-8"))["entry"] == "src/main.ts"
    assert decode_json(exported["asyncapi"].read_text(encoding="utf-8"))["asyncapi"] == "3.0.0"


def test_litestar_plugin_ensure_finalized_populates_openapi_and_binds_asgi_runner(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify AsgiRunner finalizes VertebraPlugin lazily so __vertebra_fastpath__ and OpenAPI offload bind cleanly."""
    monkeypatch.setenv("VERTEBRA_SERVER_ACTIVE", "1")
    plugin = VertebraPlugin()

    @get("/ready-fast", sync_to_thread=False)
    def ready_fast() -> dict[str, str]:
        return {"mode": "direct"}

    app = Litestar(
        route_handlers=[ready_fast],
        plugins=[plugin],
        compression_config=CompressionConfig(backend="br", minimum_size=256),
    )

    runner = AsgiRunner(app)
    try:
        plugin.ensure_finalized(app)
        assert get_attached_fastpath(app) is not None
        exported = decode_json(app.state["vertebra_offload_config_json"])
        assert exported["compression"]["backend"] == "brotli"
        assert exported["openapi"]["schema_path"] == "/schema/openapi.json"
        assert '"/ready-fast"' in exported["openapi"]["body"]
        assert runner.dispatch_app is not app
    finally:
        runner.close()


@pytest.fixture
def litestar_cli_app(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[dict[str, Any]]:
    """Write a Litestar app module, stub the supervisor, and restore the global `run` command afterwards."""
    captured: dict[str, Any] = {}

    def fake_build_cmd() -> list[str]:
        return ["/bin/true"]

    def fake_supervisor(*, server_cmd: list[str], env: dict[str, str], **_kwargs: Any) -> int:
        captured["cmd"] = server_cmd
        captured["env"] = dict(env)
        return 0

    monkeypatch.setattr(litestar_cli_mod, "build_server_command", fake_build_cmd)
    monkeypatch.setattr(litestar_cli_mod, "run_supervisor", fake_supervisor)
    (tmp_path / "ls_cli_app.py").write_text(
        "from litestar import Litestar, get\n"
        "from litestar.config.compression import CompressionConfig\n"
        "from vertebra.extensions.litestar import VertebraConfig, VertebraPlugin\n\n"
        "@get('/hello', sync_to_thread=False)\n"
        "def hello() -> dict[str, str]:\n"
        "    return {'hello': 'world'}\n\n"
        "app = Litestar(\n"
        "    route_handlers=[hello],\n"
        "    plugins=[VertebraPlugin(VertebraConfig())],\n"
        "    compression_config=CompressionConfig(backend='zstd', minimum_size=256),\n"
        ")\n",
        encoding="utf-8",
    )
    litestar_group = litestar_cli_group
    original_run = litestar_group.commands.get("run")
    orig_sys_path = list(sys.path)
    for key in ("LITESTAR_APP", "LITESTAR_APP_DIR", "VERTEBRA_APP", "VERTEBRA_APP_DIR"):
        prev = os.environ.get(key)
        if prev is None:
            monkeypatch.setenv(key, "")
            monkeypatch.delenv(key, raising=False)
        else:
            monkeypatch.setenv(key, prev)
    try:
        yield captured
    finally:
        if original_run is not None:
            litestar_group.commands["run"] = original_run
        sys.path[:] = orig_sys_path
        sys.modules.pop("ls_cli_app", None)


def test_vertebra_plugin_overrides_litestar_cli_run_command(tmp_path: Path, litestar_cli_app: dict[str, Any]) -> None:
    """Verify loading the app through `litestar` binds the Vertebra `run` command, which launches the supervisor."""
    runner = CliRunner()
    help_result = runner.invoke(
        litestar_cli_group,
        ["--app-dir", str(tmp_path), "--app", "ls_cli_app:app", "run", "--help"],
    )
    assert help_result.exit_code == 0, help_result.output
    assert "--topology" in help_result.output
    assert "--drain-timeout" in help_result.output
    assert litestar_cli_app == {}

    run_result = runner.invoke(
        litestar_cli_group,
        [
            "--app-dir",
            str(tmp_path),
            "--app",
            "ls_cli_app:app",
            "run",
            "--port",
            "8123",
            "--workers",
            "2",
            "--topology",
            "shm",
            "--no-banner",
        ],
    )
    assert run_result.exit_code == 0, run_result.output
    env = litestar_cli_app["env"]
    assert litestar_cli_app["cmd"] == ["/bin/true"]
    assert env["VERTEBRA_APP"] == "ls_cli_app:app"
    assert env["VERTEBRA_PORT"] == "8123"
    assert env["VERTEBRA_WORKERS"] == "2"
    assert env["VERTEBRA_TOPOLOGY"] == "shm"
    assert decode_json(env["VERTEBRA_OFFLOAD_CONFIG"])["compression"]["backend"] == "zstd"


def test_channels_backend_accepts_engine_neutral_bus() -> None:
    """Litestar ChannelsPlugin builds on engine-neutral ChannelsBackend without monkeypatching."""
    assert issubclass(ChannelsBackend, ChannelBus)
    bus = ChannelBus(history=2)
    plugin = create_channels_plugin(bus, channels=["orders"])
    assert isinstance(plugin, ChannelsPlugin)
    assert isinstance(plugin._backend, ChannelsBackend)
    assert plugin._backend.notification_source is None


async def test_channels_stream_disconnect_releases_queue() -> None:
    """Cancelled Litestar consumers release queues through the protected cleanup hook."""

    class TrackedBackend(ChannelsBackend):
        def __init__(self) -> None:
            super().__init__()
            self.active: set[asyncio.Queue[tuple[str, bytes] | None]] = set()

        def _register_stream_queue(self) -> asyncio.Queue[tuple[str, bytes] | None]:
            queue = super()._register_stream_queue()
            self.active.add(queue)
            return queue

        def _unregister_stream_queue(self, queue: asyncio.Queue[tuple[str, bytes] | None]) -> None:
            super()._unregister_stream_queue(queue)
            self.active.discard(queue)

    backend = TrackedBackend()
    await backend.on_startup()
    await backend.subscribe(["orders"])
    stream = backend.stream_events()
    pending = asyncio.create_task(anext(stream))
    await asyncio.sleep(0)
    assert len(backend.active) == 1
    pending.cancel()
    with pytest.raises(asyncio.CancelledError):
        await pending
    assert not backend.active
    async with CancelScope() as scope:
        scope.cancel()
        await backend.unsubscribe(["orders"])
        await backend.on_shutdown()
    assert backend.channels == ()


@pytest.fixture
def litestar_tls_cli(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[click.Group, dict[str, str]]:
    """Build a bare CLI group with the Vertebra `run` command and a capturing supervisor stub."""
    captured_env: dict[str, str] = {}

    def fake_build_cmd() -> list[str]:
        return ["/bin/true"]

    def fake_supervisor(*, server_cmd: list[str], env: dict[str, str], **_kwargs: Any) -> int:
        _ = server_cmd
        captured_env.update(env)
        return 0

    monkeypatch.setattr(litestar_cli_mod, "build_server_command", fake_build_cmd)
    monkeypatch.setattr(litestar_cli_mod, "run_supervisor", fake_supervisor)
    for key in ("VERTEBRA_TLS_CERT", "VERTEBRA_TLS_KEY", "VERTEBRA_TLS_PROFILE"):
        monkeypatch.delenv(key, raising=False)
    (tmp_path / "present.crt").write_text("CERT", encoding="utf-8")
    (tmp_path / "present.key").write_text("KEY", encoding="utf-8")
    group = click.Group("litestar")
    VertebraPlugin().on_cli_init(group)
    return group, captured_env


@pytest.mark.parametrize(
    ("tls_args", "expected_error"),
    [
        (
            ["--ssl-certfile", "present.crt"],
            "Both --ssl-certfile and --ssl-keyfile must be provided together",
        ),
        (
            ["--ssl-keyfile", "missing.key"],
            "Both --ssl-certfile and --ssl-keyfile must be provided together",
        ),
        (
            ["--ssl-certfile", "missing.crt", "--ssl-keyfile", "missing.key"],
            "SSL certificate file does not exist",
        ),
        (
            ["--ssl-certfile", "present.crt", "--ssl-keyfile", "missing.key"],
            "SSL key file does not exist",
        ),
    ],
    ids=["only-certfile", "only-keyfile", "missing-certfile", "missing-keyfile"],
)
def test_litestar_cli_run_rejects_invalid_tls_cert_and_key(
    tmp_path: Path,
    litestar_tls_cli: tuple[click.Group, dict[str, str]],
    tls_args: list[str],
    expected_error: str,
) -> None:
    """Litestar run enforces mutual --ssl-certfile/--ssl-keyfile flags and file existence before launching."""
    group, captured_env = litestar_tls_cli
    resolved_args = [str(tmp_path / arg) if not arg.startswith("--") else arg for arg in tls_args]
    result = CliRunner().invoke(group, ["run", "--no-banner", *resolved_args])
    assert result.exit_code == 2, result.output
    assert expected_error in result.output
    assert captured_env == {}


def test_litestar_cli_run_self_signed_accepts_missing_tls_files(
    tmp_path: Path, litestar_tls_cli: tuple[click.Group, dict[str, str]]
) -> None:
    """Litestar run with --create-self-signed-cert accepts missing cert/key paths and exports them resolved."""
    group, captured_env = litestar_tls_cli
    missing_cert = tmp_path / "missing.crt"
    missing_key = tmp_path / "missing.key"
    result = CliRunner().invoke(
        group,
        [
            "run",
            "--no-banner",
            "--ssl-certfile",
            str(missing_cert),
            "--ssl-keyfile",
            str(missing_key),
            "--create-self-signed-cert",
        ],
    )
    assert result.exit_code == 0, result.output
    assert captured_env["VERTEBRA_TLS_CERT"] == str(missing_cert.resolve())
    assert captured_env["VERTEBRA_TLS_KEY"] == str(missing_key.resolve())
    assert captured_env["VERTEBRA_SELF_SIGNED_CERT"] == "1"


@pytest.mark.parametrize(
    ("with_tls", "inherited", "args", "expected"),
    [
        (False, None, [], "compatible"),
        (True, None, [], "compatible"),
        (True, None, ["--tls-profile", "strict"], "strict"),
        (True, None, ["--tls-profile", "Strict"], "strict"),
        (True, "strict", [], "strict"),
        (True, "strict", ["--tls-profile", "compatible"], "compatible"),
    ],
    ids=[
        "default-plaintext",
        "default-tls",
        "explicit-strict",
        "strict-any-case",
        "inherited-strict",
        "flag-over-inherited",
    ],
)
def test_litestar_cli_run_forwards_tls_profile(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    litestar_tls_cli: tuple[click.Group, dict[str, str]],
    with_tls: bool,
    inherited: str | None,
    args: list[str],
    expected: str,
) -> None:
    """Litestar run exports the --tls-profile flag, then inherited VERTEBRA_TLS_PROFILE, then compatible."""
    group, captured_env = litestar_tls_cli
    if inherited is not None:
        monkeypatch.setenv("VERTEBRA_TLS_PROFILE", inherited)
    tls_args = (
        ["--ssl-certfile", str(tmp_path / "present.crt"), "--ssl-keyfile", str(tmp_path / "present.key")]
        if with_tls
        else []
    )
    result = CliRunner().invoke(group, ["run", "--no-banner", *tls_args, *args])
    assert result.exit_code == 0, result.output
    assert captured_env["VERTEBRA_TLS_PROFILE"] == expected
    assert ("VERTEBRA_TLS_CERT" in captured_env, "VERTEBRA_TLS_KEY" in captured_env) == (with_tls, with_tls)


@pytest.mark.parametrize(
    ("inherited", "args", "expected_error"),
    [
        (None, ["--tls-profile", "strict"], "--tls-profile strict requires both --ssl-certfile and --ssl-keyfile"),
        ("strict", [], "--tls-profile strict requires both --ssl-certfile and --ssl-keyfile"),
        (None, ["--tls-profile", "modern"], "'modern' is not one of 'compatible', 'strict'"),
        ("modern", [], "'modern' is not one of 'compatible', 'strict'"),
    ],
    ids=["strict-flag-plaintext", "strict-inherited-plaintext", "unknown-flag", "unknown-inherited"],
)
def test_litestar_cli_run_rejects_unusable_tls_profile(
    monkeypatch: pytest.MonkeyPatch,
    litestar_tls_cli: tuple[click.Group, dict[str, str]],
    inherited: str | None,
    args: list[str],
    expected_error: str,
) -> None:
    """Litestar run treats strict without a certificate and key, and unknown profile names, as usage errors."""
    group, captured_env = litestar_tls_cli
    if inherited is not None:
        monkeypatch.setenv("VERTEBRA_TLS_PROFILE", inherited)
    result = CliRunner().invoke(group, ["run", "--no-banner", *args])
    assert result.exit_code == 2, result.output
    assert expected_error in " ".join(result.output.split())
    assert captured_env == {}


@pytest.mark.parametrize("config", [None, ""])
@pytest.mark.parametrize("adapter_name", ["ObjectKVStore", "ObjectStoreFileSystemAdapter"])
def test_object_store_requires_explicit_config(config: Any, adapter_name: str) -> None:
    """Both public adapters fail closed without an explicit storage configuration."""
    adapters: dict[str, Callable[[Any], Any]] = {
        "ObjectKVStore": ObjectKVStore,
        "ObjectStoreFileSystemAdapter": ObjectStoreFileSystemAdapter,
    }
    adapter = adapters[adapter_name]
    with pytest.raises(ImproperConfigurationError):
        adapter(config)


@pytest.mark.parametrize("namespace", ["", "..", "a/b", "a\\b", "a.b", "équipe"])
def test_object_store_rejects_invalid_namespace(namespace: str) -> None:
    """Each invalid namespace is rejected independently using a real native store."""
    root = ObjectKVStore(AsyncObjectStore(MemoryConfig()))
    with pytest.raises(ValueError):
        root.with_namespace(namespace)


async def test_object_store_crud_and_namespace_deletion() -> None:
    """Logical keys and descendant namespaces stay confined through multiple delete pages."""
    storage = AsyncObjectStore(MemoryConfig())
    root = ObjectKVStore(storage)
    child = root.with_namespace("s1")
    sibling = root.with_namespace("s10")
    descendant = child.with_namespace("child")
    await child.set("text", "héllo")
    assert await child.get("text") == "héllo".encode()
    await child.set("text", b"replacement")
    assert await child.get("text") == b"replacement"
    await child.delete("text")
    await child.delete("text")
    assert await child.get("text") is None
    assert not await child.exists("text")
    assert await child.expires_in("text") is None
    for index in range(1005):
        await child.set(str(index), b"paged")
    await descendant.set("descendant", b"child")
    await sibling.set("preserved", b"sibling")
    await root.set("s1/child", b"root-key")
    await storage.put("unrelated", b"outside")
    await child.delete_all()
    assert await descendant.get("descendant") is None
    assert await child.get("0") is None
    assert await child.get("1004") is None
    assert await sibling.get("preserved") == b"sibling"
    assert await root.get("s1/child") == b"root-key"
    await root.delete_all()
    assert await storage.list() == [await storage.head("unrelated")]


@pytest.mark.parametrize(
    ("key", "value", "expected"),
    [("", b"", b""), ("../child/ü", b"\xff\x00", b"\xff\x00"), ("text", "héllo", "héllo".encode())],
    ids=["empty-key", "traversal-unicode-key", "text-value"],
)
async def test_object_store_round_trips_logical_keys(key: str, value: bytes | str, expected: bytes) -> None:
    """Each logical key round-trips byte-exact inside its namespace and is removed by namespace deletion."""
    root = ObjectKVStore(AsyncObjectStore(MemoryConfig()))
    child = root.with_namespace("s1")
    await child.set(key, value)
    assert await child.get(key) == expected
    assert await child.exists(key)
    await child.delete_all()
    assert await child.get(key) is None


async def test_object_store_local_ttl_survives_reconstruction(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Wall-clock expiry and renewals persist even when Local discards object attributes."""
    clock = [1000.0]
    monkeypatch.setattr("vertebra.extensions.litestar.store.time.time", lambda: clock[0])
    config = LocalConfig(root=tmp_path)
    cache = ObjectKVStore(config)
    await cache.set("ttl", b"value", expires_in=timedelta(milliseconds=1500))
    cache = ObjectKVStore(AsyncObjectStore(config))
    assert await cache.expires_in("ttl") == 1
    clock[0] = 1000.6
    assert await cache.expires_in("ttl") == 0
    assert await cache.get("ttl", renew_for=2) == b"value"
    cache = ObjectKVStore(config)
    clock[0] = 1001.5
    assert await cache.get("ttl") == b"value"
    clock[0] = 1002.6
    assert await cache.get("ttl") is None
    assert not await cache.exists("ttl")
    assert await cache.expires_in("ttl") is None
    await cache.set("immortal", b"forever")
    assert await cache.get("immortal", renew_for=1) == b"forever"
    assert await cache.expires_in("immortal") is None
    await cache.set("overwrite", b"old", expires_in=1)
    await cache.set("overwrite", b"new")
    clock[0] += 100
    assert await ObjectKVStore(config).get("overwrite") == b"new"
    assert await cache.expires_in("overwrite") is None
    await cache.set("fraction", b"rounded", expires_in=timedelta(microseconds=1))
    assert await cache.get("fraction") == b"rounded"
    clock[0] += 0.001
    assert await cache.get("fraction") is None


async def test_object_store_metadata(monkeypatch: pytest.MonkeyPatch) -> None:
    """Persistent metadata and the authoritative envelope are inspectable."""
    monkeypatch.setattr("vertebra.extensions.litestar.store.time.time", lambda: 1000.0)
    storage = AsyncObjectStore(MemoryConfig())
    cache = ObjectKVStore(storage)
    await cache.set("ttl", b"payload", expires_in=2)
    object_key = "vertebra-store/~74746c"
    metadata = await storage.head(object_key)
    assert metadata.attributes["vertebra-expires-at-ms"] == "1002000"
    assert await storage.get(object_key) == b"VTBSTORE\x01" + encode_msgpack_bytes((1002000, b"payload"))


@pytest.mark.parametrize("ttl", [0, -1, timedelta(microseconds=-1)])
async def test_object_store_immediate_expiry(tmp_path: Path, ttl: int | timedelta) -> None:
    """Each nonpositive duration immediately expires on the real Local backend."""
    cache = ObjectKVStore(LocalConfig(root=tmp_path))
    await cache.set("immediate", b"expired", expires_in=ttl)
    assert await cache.get("immediate") is None


@pytest.mark.parametrize(
    "corrupt",
    [b"raw", b"VTBSTORE\x02", b"VTBSTORE\x01\xc1", b"VTBSTORE\x01" + encode_msgpack_bytes(("wrong", 1))],
    ids=["wrong-magic", "unsupported-version", "malformed-msgpack", "invalid-envelope-types"],
)
async def test_object_store_invalid_envelopes(corrupt: bytes) -> None:
    """Each malformed native payload fails explicitly at the public Store seam."""
    storage = AsyncObjectStore(MemoryConfig())
    cache = ObjectKVStore(storage)
    await storage.put("vertebra-store/~74746c", corrupt)
    with pytest.raises(ValueError):
        await cache.get("ttl")


@pytest.mark.parametrize("path", ["/../secret", "/nested/../../secret", "/../publicity/secret"])
@pytest.mark.parametrize("operation", ["info", "open"])
async def test_static_object_store_rejects_traversal(path: str, operation: str) -> None:
    """Each path and operation independently rejects escape from the virtual root."""
    storage = AsyncObjectStore(MemoryConfig())
    await storage.put("public/app.js", b"public")
    await storage.put("publicity/secret", b"secret")
    adapter = ObjectStoreFileSystemAdapter(storage, base_path="public")
    with pytest.raises(FileNotFoundError):
        await getattr(adapter, operation)(path)


async def test_static_object_store_reader_and_routes() -> None:
    """Litestar consumes the native async reader for GET/HEAD with a confined virtual root."""
    storage = AsyncObjectStore(MemoryConfig())
    payload = b"console.log('storage');"
    await storage.put("public/app.js", payload)
    await storage.put("public/équipe/item", b"nested")
    await storage.put("publicity/secret", b"secret")
    adapter = ObjectStoreFileSystemAdapter(storage, base_path="public")
    assert (await adapter.info("/"))["type"] == "directory"
    assert (await adapter.info("/équipe"))["type"] == "directory"
    assert isinstance((await adapter.info("/app.js"))["mtime"], float)
    assert (await adapter.info("/./app.js"))["size"] == len(payload)
    reader = await adapter.open(Path("/app.js"))
    async with reader:
        assert await reader.read(7) == payload[:7]
        assert reader.tell() == 7
        reader.seek(0)
        assert await reader.read() == payload
    assert reader.closed
    with pytest.raises(ValueError):
        await adapter.open("app.js", "w")
    with pytest.raises(ValueError):
        ObjectStoreFileSystemAdapter(storage, base_path="../public")
    with pytest.raises(FileNotFoundError):
        await adapter.info("missing")
    static_router_kwargs: dict[str, Any] = {"path": "/assets", "directories": ["/"], "file_system": adapter}
    if "resolve_symlinks" in inspect.signature(create_static_files_router).parameters:
        static_router_kwargs["resolve_symlinks"] = False
    routes = create_static_files_router(**static_router_kwargs)
    async with AsyncTestClient(Litestar(route_handlers=[routes])) as client:
        response = await client.get("/assets/app.js")
        assert response.status_code == 200
        assert response.content == payload
        assert response.headers["content-length"] == str(len(payload))
        response = await client.head("/assets/app.js")
        assert response.status_code == 200
        assert response.content == b""
        assert response.headers["content-length"] == str(len(payload))
        assert (await client.get("/assets/missing")).status_code == 404


async def test_static_object_store_explicit_range_handler() -> None:
    """A supported Litestar Stream bridges storage full, partial, and unsatisfiable responses."""
    storage = AsyncObjectStore(MemoryConfig())
    payload = b"0123456789abcdefghij"
    await storage.put("app.js", payload)

    @get("/download")
    async def download(request: Request[Any, Any, Any]) -> Stream:
        response = await StreamingStorageResponse.from_async_store(
            storage, "app.js", range_header=request.headers.get("range")
        )

        async def chunks() -> AsyncIterator[bytes]:
            async for chunk in response.aiter_chunks():
                yield bytes(chunk)

        headers = dict(response.headers)
        if response.content_range is not None:
            headers["content-range"] = response.content_range
        return Stream(
            chunks(),
            status_code=response.status_code,
            headers=headers,
            media_type=response.content_type or response.media_type,
        )

    async with AsyncTestClient(Litestar(route_handlers=[download])) as client:
        response = await client.get("/download")
        assert response.status_code == 200
        assert response.content == payload
        response = await client.get("/download", headers={"range": "bytes=0-7"})
        assert response.status_code == 206
        assert response.content == payload[:8]
        assert response.headers["content-range"] == f"bytes 0-7/{len(payload)}"
        assert response.headers["content-length"] == "8"
        response = await client.get("/download", headers={"range": "bytes=9999-"})
        assert response.status_code == 416
        assert response.content == b""
        assert response.headers["content-range"] == f"bytes */{len(payload)}"


@pytest.mark.parametrize("backend_kind", ["memory", "local"])
async def test_litestar_store_and_fs_adapter_preserve_percent_and_tilde_keys(
    tmp_path: Path,
    backend_kind: str,
) -> None:
    """ObjectKVStore and ObjectStoreFileSystemAdapter preserve literal %25 and ~ keys without unquoting."""
    cfg = MemoryConfig() if backend_kind == "memory" else LocalConfig(root=tmp_path / "store")
    storage = AsyncObjectStore(cfg)
    kv_store = ObjectKVStore(storage, namespace="cache")

    await kv_store.set("user~1%25a", b"ok-1")
    await kv_store.set("rate%25limit~bucket", b"ok-2")
    assert await kv_store.get("user~1%25a") == b"ok-1"
    assert await kv_store.exists("rate%25limit~bucket") is True
    await kv_store.delete_all()
    assert await kv_store.get("user~1%25a") is None
    assert await kv_store.exists("rate%25limit~bucket") is False

    await storage.put("public/dir%25v1~beta/rate%25limit~doc.txt", b"raw-bytes")
    adapter = ObjectStoreFileSystemAdapter(storage, base_path="public")
    dir_info = await adapter.info("dir%25v1~beta")
    assert dir_info["type"] == "directory"
    file_info = await adapter.info("dir%25v1~beta/rate%25limit~doc.txt")
    assert file_info["type"] == "file"
    assert file_info["size"] == 9
    async with await adapter.open("dir%25v1~beta/rate%25limit~doc.txt") as reader:
        assert await reader.read() == b"raw-bytes"


def test_litestar_plugin_never_mutates_litestar_class_attribute() -> None:
    """Attaching VertebraPlugin stores fastpath on app.state without mutating type(app)."""

    @get("/ping", sync_to_thread=False)
    def ping() -> dict[str, bool]:
        return {"ok": True}

    plugin = VertebraPlugin()
    accelerated_app = Litestar(route_handlers=[ping], plugins=[plugin])
    plugin.ensure_finalized(accelerated_app)

    plain_app = Litestar(route_handlers=[ping])
    assert get_attached_fastpath(accelerated_app) is not None
    assert not hasattr(Litestar, "__vertebra_fastpath__")
    assert get_attached_fastpath(plain_app) is None


@pytest.mark.parametrize("store_kind", ["valkey", "redis"])
async def test_valkey_and_redis_store_operations_isolation_and_invalidation(
    resp3_server: "Resp3FakeServer",
    store_kind: str,
) -> None:
    """Verify ValkeyStore and RedisStore satisfy Litestar Store protocol, prefix isolation, and L1 invalidation."""
    litestar_base_store = Store

    url = resp3_server.valkey_url if store_kind == "valkey" else resp3_server.redis_url
    store_cls = ValkeyStore if store_kind == "valkey" else RedisStore

    store1: ValkeyStore | RedisStore = (
        ValkeyStore(config_or_url=ValkeyConfig.from_url(url), key_prefix="tenant1")
        if store_kind == "valkey"
        else RedisStore(config_or_url=RedisConfig.from_url(url), key_prefix="tenant1")
    )
    store2 = store_cls.from_url(url, key_prefix="tenant2")

    assert isinstance(store1, litestar_base_store)
    assert _ValkeyStoreImpl._resolve_driver_classes() == (AsyncValkeyDriver, ValkeyConfig)
    assert _RedisStoreImpl._resolve_driver_classes() == (AsyncRedisDriver, RedisConfig)

    try:
        await store1.set("session", b"token-123", expires_in=30)
        await store2.set("session", b"token-456", expires_in=30)

        assert await store1.get("session") == b"token-123"
        assert await store2.get("session") == b"token-456"
        assert await store1.exists("session") is True
        assert await store1.expires_in("session") is not None

        await store1.set_many({"k1": b"v1", "k2": b"v2"})
        assert await store1.get_many(["k1", "k2", "absent"]) == {"k1": b"v1", "k2": b"v2", "absent": None}

        await store1.delete("k1")
        assert await store1.get("k1") is None
        assert await store1.get("k2") == b"v2"

        await store1.delete_all()
        assert await store1.get("session") is None
        assert await store1.get("k2") is None
        assert await store2.get("session") == b"token-456"

        for cmd in resp3_server.commands:
            assert cmd[0].upper() != b"FLUSHDB"

        await store2.set("user:1", b"alice", expires_in=60)
        assert await store2.get("user:1") == b"alice"
        assert "tenant2:user:1" in store2._cache.l1_snapshot()
        store2.driver.handle_invalidation_push(["tenant2:user:1"])
        assert "tenant2:user:1" not in store2._cache.l1_snapshot()
    finally:
        await store1.close()
        await store2.close()


async def test_swap_memory_channels_before_lifespan_regardless_of_plugin_order() -> None:
    """Registering ChannelsPlugin before VertebraPlugin swaps _backend in on_app_init and delivers messages."""
    channels_plugin = ChannelsPlugin(
        backend=MemoryChannelsBackend(history=4),
        channels=["events"],
        create_ws_route_handlers=True,
    )
    vtb_plugin = VertebraPlugin(VertebraConfig(swap_memory_channels=True))

    @post("/publish", sync_to_thread=False)
    def publish_event() -> dict[str, bool]:
        channels_plugin.publish({"event": "order_created"}, channels=["events"])
        return {"published": True}

    app = Litestar(route_handlers=[publish_event], plugins=[channels_plugin, vtb_plugin])

    assert isinstance(channels_plugin._backend, ChannelsBackend)

    async with AsyncTestClient(app=app) as client:
        ws_ctx: Any = await client.websocket_connect("/events")
        if hasattr(ws_ctx, "__aenter__"):
            async with ws_ctx as ws:
                resp = await client.post("/publish")
                assert resp.status_code == 201
                assert await ws.receive_json() == {"event": "order_created"}
        else:
            with ws_ctx as ws:
                resp = await client.post("/publish")
                assert resp.status_code == 201
                assert ws.receive_json() == {"event": "order_created"}


@pytest.mark.parametrize(
    ("swap_enabled", "use_custom_backend", "expected_swapped"),
    [
        (False, False, False),
        (True, True, False),
        (True, False, True),
    ],
    ids=["swap-disabled", "custom-backend-preserved", "memory-backend-swapped"],
)
def test_swap_memory_channels_policy(
    swap_enabled: bool,
    use_custom_backend: bool,
    expected_swapped: bool,
) -> None:
    """VertebraPlugin only replaces MemoryChannelsBackend when swap_memory_channels=True."""

    class _CustomBackend(ChannelsBackend):
        __slots__ = ()

    initial_backend: Any = _CustomBackend() if use_custom_backend else MemoryChannelsBackend(history=2)
    channels_plugin = ChannelsPlugin(backend=initial_backend, channels=["events"])
    vtb_plugin = VertebraPlugin(VertebraConfig(swap_memory_channels=swap_enabled))
    Litestar(route_handlers=[], plugins=[channels_plugin, vtb_plugin])

    if expected_swapped:
        assert type(channels_plugin._backend) is ChannelsBackend
    else:
        assert channels_plugin._backend is initial_backend


async def test_litestar_stores_subclass_base_store_without_deprecation_warnings() -> None:
    """MemoryStore, ResponseCacheStore, ValkeyStore, and RedisStore subclass Store directly with zero DeprecationWarnings."""
    for store_cls in (MemoryStore, ResponseCacheStore, ValkeyStore, RedisStore):
        assert issubclass(store_cls, Store)

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", DeprecationWarning)
        mem = MemoryStore()
        resp_cache = ResponseCacheStore()
        await mem.set("ttl_key", "hello", expires_in=timedelta(milliseconds=40))
        assert await mem.get("ttl_key") == b"hello"
        await asyncio.sleep(0.06)
        assert await mem.get("ttl_key") is None

        await resp_cache.set("resp", b"cached", expires_in=10)
        assert await resp_cache.get("resp") == b"cached"
        await mem.close()
        await resp_cache.close()

    abc_warnings = [w for w in caught if "ABC.register" in str(w.message) or "register" in str(w.message).lower()]
    assert abc_warnings == []


@pytest.mark.parametrize(
    "module_name",
    [
        "vertebra.extensions.litestar.config",
        "vertebra.extensions.litestar.plugin",
        "vertebra.extensions.litestar.store",
        "vertebra.extensions.litestar.channels",
        "vertebra.extensions.litestar.offload",
        "vertebra.extensions.litestar.openapi",
        "vertebra.extensions.litestar.router",
        "vertebra.extensions.litestar.fastpath",
    ],
)
def test_core_litestar_modules_import_with_litestar_blocked(module_name: str) -> None:
    """Core Litestar integration modules import cleanly when litestar is blocked in sys.modules."""
    script = (
        "import importlib, sys\n"
        "from types import SimpleNamespace\n"
        "for mod in (\n"
        "    'litestar', 'litestar.stores', 'litestar.stores.base', 'litestar.channels',\n"
        "    'litestar.channels.backends', 'litestar.channels.backends.base', 'litestar.response',\n"
        "    'litestar.response.base', 'litestar.utils', 'litestar.utils.scope', 'litestar.utils.scope.state',\n"
        "):\n"
        "    sys.modules[mod] = None\n"
        f"imported = importlib.import_module({module_name!r})\n"
        "from vertebra.typing import MissingDependencyError\n"
        f"if {module_name!r} == 'vertebra.extensions.litestar.store':\n"
        "    try:\n"
        "        imported.MemoryStore()\n"
        "    except MissingDependencyError:\n"
        "        pass\n"
        "    else:\n"
        "        raise AssertionError('Expected MissingDependencyError for MemoryStore')\n"
        f"elif {module_name!r} == 'vertebra.extensions.litestar.channels':\n"
        "    try:\n"
        "        imported.ChannelsBackend()\n"
        "    except MissingDependencyError:\n"
        "        pass\n"
        "    else:\n"
        "        raise AssertionError('Expected MissingDependencyError for ChannelsBackend')\n"
        f"elif {module_name!r} == 'vertebra.extensions.litestar.openapi':\n"
        "    try:\n"
        "        imported.build_docs_route_handlers()\n"
        "    except MissingDependencyError:\n"
        "        pass\n"
        "    else:\n"
        "        raise AssertionError('Expected MissingDependencyError for build_docs_route_handlers')\n"
        f"elif {module_name!r} == 'vertebra.extensions.litestar.fastpath':\n"
        "    for fn in (\n"
        "        lambda: getattr(imported, 'ASGIResponse'),\n"
        "        lambda: getattr(imported, 'ScopeState'),\n"
        "        lambda: imported.preseed_scope_body({}, b''),\n"
        "    ):\n"
        "        try:\n"
        "            fn()\n"
        "        except MissingDependencyError:\n"
        "            pass\n"
        "        else:\n"
        "            raise AssertionError('Expected MissingDependencyError for litestar fastpath host types')\n"
        f"elif {module_name!r} == 'vertebra.extensions.litestar.plugin':\n"
        "    from vertebra.extensions.litestar.config import VertebraConfig\n"
        "    app_cfg = SimpleNamespace(\n"
        "        state={}, route_handlers=[], compression_config=None,\n"
        "        cors_config=None, before_send=None, plugins=[], lifespan=[],\n"
        "    )\n"
        "    try:\n"
        "        imported.VertebraPlugin(VertebraConfig(enable_health_endpoint=True)).on_app_init(app_cfg)\n"
        "    except MissingDependencyError:\n"
        "        pass\n"
        "    else:\n"
        "        raise AssertionError('Expected MissingDependencyError for health endpoint when litestar is blocked')\n"
    )
    proc = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr


@pytest.mark.parametrize("tier", ["url", "l1_url"])
async def test_response_cache_preserves_shared_tier_within_namespaces(tier: str) -> None:
    from uuid import uuid4

    from vertebra._vertebra import SharedCache

    name = f"vtb-litestar-{uuid4().hex[:12]}"
    url = f"shm://{name}"
    parent = ResponseCacheStore(url=url) if tier == "url" else ResponseCacheStore(l1_url=url)
    child = parent.with_namespace("items")
    peer = parent.with_namespace("items")
    try:
        await child.set("id", b"child")
        assert await peer.get("id") == b"child"
        assert await parent.get("id") is None
    finally:
        await child.close()
        await peer.close()
        await parent.close()
        handle = SharedCache(name, capacity_bytes=65536, max_entries=16)
        handle.close()
        handle.unlink()


@pytest.mark.parametrize("mcp_mode", ["disabled", "real_litestar_mcp", "duck_typed_writable", "duck_typed_readonly"])
async def test_litestar_agent_extension_forwards_hooks_options_and_shutdown(mcp_mode: str) -> None:
    """on_litestar_app_init registers shutdown hooks without MCP, populates state, and duck-types litestar-mcp."""
    if mcp_mode != "disabled" and _LITESTAR_MCP_MOD is None:
        pytest.skip("litestar-mcp is not installed")
    events: list[str] = []

    class TrackingHook(BaseRuntimeHook):
        def __init__(self, name: str) -> None:
            self.name = name

    class TrackingProvider:
        async def aclose(self) -> None:
            events.append("provider:aclose")

        async def stream_chat(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
        ) -> AsyncIterator[ModelDelta]:
            yield ModelDelta(event_type="delta", text="ok")

    class TrackingBufferedStore(BufferedSessionStore):
        async def flush(self, session_id: str | None = None, *, owner: str | None = None) -> None:
            events.append("session_store:flush")
            await super().flush(session_id, owner=owner)

    @node
    async def step_one(ctx: WorkflowContext, seed: Any) -> str:
        return f"done:{seed}"

    @node
    async def step_two(ctx: WorkflowContext, prior: str) -> str:
        return prior

    wf = Workflow("litestar_wf", (Edge(source=step_one, target=step_two),))
    wf_cache = AsyncCacheStore("memory://", key_prefix="vtb:test:ls_wf:")
    confirm_cache = SyncCacheStore("memory://")
    wf_store = CacheWorkflowCheckpointStore(wf_cache, key_prefix="vtb:test:ls_wf:")
    confirm_store = CacheConfirmationStore(confirm_cache)
    backing_sessions = MemorySessionStore()
    buffered_sessions = TrackingBufferedStore(backing_sessions)

    hook_primary = TrackingHook("primary")
    hook_mcp = TrackingHook("mcp")
    provider = TrackingProvider()

    @get("/ping", opt={"mcp_tool": "ping_tool"})
    async def ping_handler() -> dict[str, str]:
        """Health ping tool."""
        return {"status": "ok"}

    class DuckTypedWritableMCP(LitestarMCP):
        def __init__(self) -> None:
            super().__init__(LitestarMCPConfig(name="duck-mcp", tasks=False))
            self.hooks: list[Any] = [hook_mcp]
            self.generation_options: GenerationOptions | None = GenerationOptions(temperature=0.3, max_tokens=64)
            self.service_tier: str | None = "priority"

    class DuckTypedReadOnlyMCP(LitestarMCP):
        def __init__(self) -> None:
            super().__init__(LitestarMCPConfig(name="duck-ro-mcp", tasks=False))
            self._hooks: tuple[Any, ...] = (hook_mcp,)
            self.runtime = SimpleNamespace(
                hooks=[],
                generation_options=GenerationOptions(temperature=0.5),
                service_tier="flex",
            )

        @property
        def hooks(self) -> tuple[Any, ...]:
            return self._hooks

    try:
        mcp_cfg = None if mcp_mode == "disabled" else MCPConfig(server_name="litestar-agent-mcp")
        plugin = AgentPlugin(
            AgentPluginConfig(
                mcp=mcp_cfg,
                runtime=AgentRuntime(model_provider=provider),
                session_store=buffered_sessions,
                hooks=(hook_primary,),
                workflows=(wf,),
                workflow_store=wf_store,
                confirmation_store=confirm_store,
            )
        )
        await buffered_sessions.save("anonymous", "ls-sess", [AgentMessage(role="user", content="hello")])

        if mcp_mode == "disabled":
            plugins: list[Any] = [plugin]
            host_mcp: Any = None
        elif mcp_mode == "real_litestar_mcp":
            host_mcp = create_mcp_plugin(name="litestar-agent-mcp", enable_tasks=False)
            plugins = [host_mcp, plugin]
        elif mcp_mode == "duck_typed_writable":
            host_mcp = DuckTypedWritableMCP()
            plugins = [host_mcp, plugin]
        else:
            host_mcp = DuckTypedReadOnlyMCP()
            plugins = [host_mcp, plugin]

        app = Litestar(route_handlers=[ping_handler], plugins=plugins)
        assert app.on_shutdown.count(plugin.chat_controller.aclose) == 1
        assert app.on_shutdown.count(plugin.runtime.aclose) == 1
        assert app.on_shutdown.index(plugin.chat_controller.aclose) < app.on_shutdown.index(plugin.runtime.aclose)

        on_litestar_app_init(plugin, SimpleNamespace(on_shutdown=app.on_shutdown, state={}))
        assert app.on_shutdown.count(plugin.chat_controller.aclose) == 1
        assert app.on_shutdown.count(plugin.runtime.aclose) == 1

        assert app.state["workflow_store"] is wf_store
        assert app.state["workflow_engine"] is plugin.workflow_engine
        assert app.state["confirmation_store"] is confirm_store

        if mcp_mode in ("duck_typed_writable", "duck_typed_readonly"):
            assert plugin.runtime.hooks == (hook_primary, hook_mcp)
            assert app.state["agent_hooks"] == (hook_primary, hook_mcp)
            assert app.state["agent_generation_options"] is not None
            if mcp_mode == "duck_typed_writable":
                assert host_mcp.hooks == [hook_mcp, hook_primary]
                assert app.state["agent_service_tier"] == "priority"
            else:
                assert host_mcp.runtime.hooks == [hook_primary, hook_mcp]
                assert app.state["agent_service_tier"] == "flex"
        else:
            assert plugin.runtime.hooks == (hook_primary,)
            assert app.state["agent_hooks"] == (hook_primary,)

        with TestClient(app=app) as client:
            resp = client.get("/ping")
            assert resp.status_code == 200

        assert events == ["session_store:flush", "provider:aclose"]
        flushed = await backing_sessions.load("anonymous", "ls-sess")
        assert flushed is not None
        assert [m.content for m in flushed] == ["hello"]
    finally:
        await wf_cache.aclose()
        confirm_cache.close()


@_requires_litestar_mcp
@pytest.mark.parametrize("use_custom_policy", [False, True], ids=["default-fail-closed", "custom-allow-prefixes"])
def test_litestar_extension_forwards_a2a_file_uri_policy(use_custom_policy: bool) -> None:
    """on_litestar_app_init records a2a_file_uri_policy in app state and forwards it to duck-typed LitestarA2A."""
    policy = FileUriPolicy.allow_prefixes("https://cdn.example.com/") if use_custom_policy else None
    a2a_cfg = A2AConfig(file_uri_policy=policy)

    class NoopExecutor(AgentExecutor):
        async def execute(self, context: Any, event_queue: Any) -> None:
            return None

        async def cancel(self, context: Any, event_queue: Any) -> None:
            return None

    class DuckTypedWritableA2A(LitestarA2A):
        def __init__(self) -> None:
            super().__init__(
                ProtoAgentCard(
                    name="host-agent",
                    description="host",
                    version="1.0",
                    capabilities=ProtoAgentCapabilities(),
                    default_input_modes=["text/plain"],
                    default_output_modes=["text/plain"],
                    supported_interfaces=[
                        ProtoAgentInterface(
                            url="https://agents.example.com/host-a2a",
                            protocol_binding="JSONRPC",
                            protocol_version="1.0",
                        )
                    ],
                ),
                NoopExecutor(),
                LitestarA2AConfig(
                    path="/host-a2a",
                    agent_card_path="/.well-known/host-agent-card.json",
                    enable_http_json=False,
                ),
            )
            self.file_uri_policy: FileUriPolicy | None = None

    class DuckTypedReadOnlyA2A(LitestarA2A):
        def __init__(self) -> None:
            super().__init__(
                ProtoAgentCard(
                    name="ro-agent",
                    description="ro",
                    version="1.0",
                    capabilities=ProtoAgentCapabilities(),
                    default_input_modes=["text/plain"],
                    default_output_modes=["text/plain"],
                    supported_interfaces=[
                        ProtoAgentInterface(
                            url="https://agents.example.com/ro-a2a",
                            protocol_binding="JSONRPC",
                            protocol_version="1.0",
                        )
                    ],
                ),
                NoopExecutor(),
                LitestarA2AConfig(
                    path="/ro-a2a",
                    agent_card_path="/.well-known/ro-agent-card.json",
                    enable_http_json=False,
                ),
            )

        @property
        def file_uri_policy(self) -> FileUriPolicy | None:
            return None

    host_writable = DuckTypedWritableA2A()
    host_readonly = DuckTypedReadOnlyA2A()
    plugin = AgentPlugin(AgentPluginConfig(mcp=None, a2a=a2a_cfg))

    @get("/health")
    async def health() -> dict[str, str]:
        """Health check."""
        return {"ok": "true"}

    app = Litestar(route_handlers=[health], plugins=[host_writable, host_readonly, plugin])
    expected_policy = policy if policy is not None else FileUriPolicy()
    assert app.state["a2a_file_uri_policy"] == expected_policy
    assert host_writable.file_uri_policy == expected_policy
    assert host_readonly.file_uri_policy is None


@_requires_litestar_mcp
@pytest.mark.parametrize("case", ["v1-prefix", "dynamic-handler"])
def test_agent_plugin_rejects_litestar_a2a_v03_collisions(case: str) -> None:
    """AgentPlugin rejects LitestarA2A /v1 HTTP+JSON prefixes and dynamic handler collisions."""

    class NoopExecutor(AgentExecutor):
        async def execute(self, context: Any, event_queue: Any) -> None:
            return None

        async def cancel(self, context: Any, event_queue: Any) -> None:
            return None

    class DynamicLitestarA2A(LitestarA2A):
        _dynamic_handlers: list[Any]

    host_path = "/rest" if case == "v1-prefix" else "/host"
    card = ProtoAgentCard(
        name="host-agent",
        description="host",
        version="1.0",
        capabilities=ProtoAgentCapabilities(),
        default_input_modes=["text/plain"],
        default_output_modes=["text/plain"],
        supported_interfaces=[
            ProtoAgentInterface(
                url=f"https://agents.example.com{host_path}",
                protocol_binding="JSONRPC",
                protocol_version="1.0",
            )
        ],
    )
    if case == "v1-prefix":
        host: LitestarA2A = LitestarA2A(
            card,
            NoopExecutor(),
            LitestarA2AConfig(path="/rest", agent_card_path="/host-card", enable_http_json=True),
        )
        http_json_path = "/rest/v1"
    else:

        @get("/rest/v1/tasks/{id:str}")
        async def dynamic_v03_task(id: str) -> dict[str, str]:
            return {"id": id}

        dynamic_host = DynamicLitestarA2A(
            card,
            NoopExecutor(),
            LitestarA2AConfig(path="/host", agent_card_path="/host-card", enable_http_json=False),
        )
        dynamic_host._dynamic_handlers = [dynamic_v03_task]
        host = dynamic_host
        http_json_path = "/rest"

    plugin = AgentPlugin(
        AgentPluginConfig(
            mcp=None,
            a2a=A2AConfig(
                path="/rpc",
                agent_card_path="/card",
                base_url="https://native.example.test",
                agent_card=AgentCard(name="Native"),
            ),
            a2a_bindings=A2ABindingsConfig(http_json_path=http_json_path),
        )
    )
    with pytest.raises(ValueError, match="A2A route collision:"):
        Litestar(plugins=[host, plugin])


@pytest.mark.parametrize("target", ["agent-plugin", "litestar-mount"])
def test_a2a_missing_sdk_hints_pin_1_4_1(monkeypatch: pytest.MonkeyPatch, target: str) -> None:
    """Missing a2a-sdk raises MissingDependencyError pinning a2a-sdk[signing]>=1.4.1."""
    if target == "agent-plugin":
        monkeypatch.setitem(sys.modules, "vertebra.agent.a2a.sdk", None)
        plugin = AgentPlugin(
            AgentPluginConfig(
                mcp=None,
                a2a=A2AConfig(path="/rpc", agent_card_path="/card", agent_card=AgentCard(name="Native")),
            )
        )
        service = A2AService(A2AConfig(path="/rpc", agent_card_path="/card", agent_card=AgentCard(name="Native")))
        with pytest.raises(MissingDependencyError) as exc_info:
            plugin._build_a2a_handler(service)
    else:
        if _LITESTAR_MCP_MOD is None:
            pytest.skip("litestar-mcp is not installed")
        monkeypatch.setitem(sys.modules, "litestar_mcp.a2a.plugin", None)
        card = ProtoAgentCard(
            name="host-agent",
            description="host",
            version="1.0",
            capabilities=ProtoAgentCapabilities(),
            default_input_modes=["text/plain"],
            default_output_modes=["text/plain"],
            supported_interfaces=[
                ProtoAgentInterface(
                    url="https://agents.example.com/host-a2a",
                    protocol_binding="JSONRPC",
                    protocol_version="1.0",
                )
            ],
        )

        class NoopExecutor(AgentExecutor):
            async def execute(self, context: Any, event_queue: Any) -> None:
                return None

            async def cancel(self, context: Any, event_queue: Any) -> None:
                return None

        mount = LitestarA2AMount(agent_card=card, request_handler=NoopExecutor())
        with pytest.raises(MissingDependencyError) as exc_info:
            mount.build_plugin()

    assert "a2a-sdk[signing]>=1.4.1" in exc_info.value.hint


def test_vertebra_plugin_binds_installed_litestar_bases() -> None:
    """VertebraPlugin instances satisfy installed InitPlugin and CLIPlugin checks."""
    plugin = VertebraPlugin()
    assert isinstance(plugin, VertebraPlugin)
    assert isinstance(plugin, InitPlugin)
    assert isinstance(plugin, CLIPlugin)
    assert type(plugin) is VertebraPlugin
    app = Litestar(plugins=[plugin])
    assert app.plugins.get(VertebraPlugin) is plugin


@pytest.mark.parametrize("mode", ["plain_v3", "cli_inherits_init", "missing_module"])
def test_vertebra_plugin_lazy_subclass_binding(monkeypatch: pytest.MonkeyPatch, mode: str) -> None:
    """VertebraPlugin lazily binds plain Litestar 3 plugin bases, subclasses cleanly, and falls back when absent."""
    if mode == "missing_module":
        monkeypatch.setitem(sys.modules, "litestar.plugins", None)
        missing_plugin = VertebraPlugin()
        assert isinstance(missing_plugin, VertebraPlugin)
        assert type(missing_plugin) is VertebraPlugin
        return

    fake_plugins: Any = ModuleType("litestar.plugins")

    class FakeInitPlugin:
        def on_app_init(self, app_config: Any) -> Any:
            raise AssertionError("base InitPlugin.on_app_init must not shadow VertebraPlugin")

    fake_cli_cls: type[Any]
    if mode == "cli_inherits_init":

        class _FakeCLIInheriting(FakeInitPlugin):
            def on_cli_init(self, cli: Any) -> None:
                raise AssertionError("base CLIPlugin.on_cli_init must not shadow VertebraPlugin")

            def server_lifespan(self, app: Any) -> Generator[None]:
                raise AssertionError("base CLIPlugin.server_lifespan must not shadow VertebraPlugin")

        fake_cli_cls = _FakeCLIInheriting
    else:

        class _FakeCLIStandalone:
            def on_cli_init(self, cli: Any) -> None:
                raise AssertionError("base CLIPlugin.on_cli_init must not shadow VertebraPlugin")

            def server_lifespan(self, app: Any) -> Generator[None]:
                raise AssertionError("base CLIPlugin.server_lifespan must not shadow VertebraPlugin")

        fake_cli_cls = _FakeCLIStandalone

    fake_plugins.InitPlugin = FakeInitPlugin
    fake_plugins.CLIPlugin = fake_cli_cls
    monkeypatch.setitem(sys.modules, "litestar.plugins", fake_plugins)

    class CustomVertebraPlugin(VertebraPlugin):
        __slots__ = ("cli_calls",)

        def __init__(self) -> None:
            super().__init__()
            self.cli_calls = 0

        def on_cli_init(self, cli: Any) -> None:
            _ = cli
            self.cli_calls += 1

    plugin: Any = VertebraPlugin()
    assert all(isinstance(plugin, base) for base in (VertebraPlugin, FakeInitPlugin, fake_cli_cls))
    plugin.on_cli_init(None)

    sub: Any = CustomVertebraPlugin()
    assert all(isinstance(sub, base) for base in (CustomVertebraPlugin, VertebraPlugin, FakeInitPlugin, fake_cli_cls))
    sub.on_cli_init(None)
    assert sub.cli_calls == 1


@pytest.mark.parametrize(
    ("start", "end", "expected"),
    [
        (0, -1, b"0123456789"),
        (3, -1, b"3456789"),
        (2, 5, b"234"),
        (5, 5, b""),
        (6, 5, b""),
        (7, 99, b"789"),
        (10, -1, b""),
        (15, 20, b""),
    ],
    ids=[
        "full",
        "start-to-eof",
        "exclusive-slice",
        "empty-equal-bounds",
        "inverted-bounds",
        "end-past-eof",
        "start-at-eof",
        "start-past-eof",
    ],
)
async def test_object_store_fs_adapter_read_bytes(start: int, end: int, expected: bytes) -> None:
    """ObjectStoreFileSystemAdapter.read_bytes applies Litestar 3 half-open [start, end) semantics."""
    storage = AsyncObjectStore(MemoryConfig())
    await storage.put("public/data.bin", b"0123456789")
    adapter = ObjectStoreFileSystemAdapter(storage, base_path="public")
    info = await adapter.info("/data.bin")
    assert info["islink"] is False
    assert info["is_symlink"] is False
    assert await adapter.read_bytes("/data.bin", start=start, end=end) == expected


@pytest.mark.parametrize(
    ("chunksize", "start", "end", "expected"),
    [
        (4, 0, -1, [b"0123", b"4567", b"89"]),
        (2, 2, 7, [b"23", b"45", b"6"]),
        (3, 7, 99, [b"789"]),
        (4, 10, -1, []),
        (4, 5, 5, []),
        (4, 6, 5, []),
    ],
    ids=[
        "full-chunked",
        "range-chunked",
        "end-past-eof",
        "start-at-eof",
        "empty-equal-bounds",
        "inverted-bounds",
    ],
)
async def test_object_store_fs_adapter_iter(chunksize: int, start: int, end: int, expected: list[bytes]) -> None:
    """ObjectStoreFileSystemAdapter.iter yields bounded chunks over [start, end)."""
    storage = AsyncObjectStore(MemoryConfig())
    await storage.put("public/data.bin", b"0123456789")
    adapter = ObjectStoreFileSystemAdapter(storage, base_path="public")
    chunks = [chunk async for chunk in adapter.iter("/data.bin", chunksize, start=start, end=end)]
    assert chunks == expected


@pytest.mark.parametrize(
    ("method", "args", "kwargs"),
    [
        ("iter", (0,), {}),
        ("iter", (-2,), {}),
        ("iter", (4,), {"start": -1}),
        ("iter", (4,), {"end": -2}),
        ("read_bytes", (), {"start": -1}),
        ("read_bytes", (), {"end": -2}),
    ],
    ids=["iter-zero", "iter-negative", "iter-neg-start", "iter-neg-end", "read-neg-start", "read-neg-end"],
)
async def test_object_store_fs_adapter_rejects_invalid_ranges(
    method: str, args: tuple[Any, ...], kwargs: dict[str, Any]
) -> None:
    """read_bytes and iter raise ValueError for nonpositive chunksize or invalid negative bounds."""
    storage = AsyncObjectStore(MemoryConfig())
    await storage.put("public/data.bin", b"0123456789")
    adapter = ObjectStoreFileSystemAdapter(storage, base_path="public")
    with pytest.raises(ValueError):
        if method == "iter":
            _ = [chunk async for chunk in adapter.iter("/data.bin", *args, **kwargs)]
        else:
            await adapter.read_bytes("/data.bin", *args, **kwargs)


@pytest.mark.parametrize("mode", ["abc_v3", "missing_attr", "missing_module"])
async def test_object_store_fs_adapter_lazy_base_filesystem_binding(monkeypatch: pytest.MonkeyPatch, mode: str) -> None:
    """ObjectStoreFileSystemAdapter subclasses Litestar 3 BaseFileSystem ABC lazily and falls back cleanly."""
    if mode == "missing_module":
        monkeypatch.setitem(sys.modules, "litestar.file_system", None)
        adapter = ObjectStoreFileSystemAdapter("memory://")
        assert type(adapter) is ObjectStoreFileSystemAdapter
        return

    fake_fs_mod = ModuleType("litestar.file_system")
    if mode == "missing_attr":
        monkeypatch.setitem(sys.modules, "litestar.file_system", fake_fs_mod)
        adapter = ObjectStoreFileSystemAdapter("memory://")
        assert type(adapter) is ObjectStoreFileSystemAdapter
        return

    class FakeBaseFileSystem(abc.ABC):
        @abc.abstractmethod
        async def info(self, path: str | os.PathLike[str], **kwargs: Any) -> dict[str, Any]:
            raise NotImplementedError

        @abc.abstractmethod
        async def read_bytes(self, path: str | os.PathLike[str], start: int = 0, end: int = -1) -> bytes:
            raise NotImplementedError

        @abc.abstractmethod
        def iter(
            self, path: str | os.PathLike[str], chunksize: int, start: int = 0, end: int = -1
        ) -> AsyncGenerator[bytes, None]:
            raise NotImplementedError

    fake_fs_mod_any: Any = fake_fs_mod
    fake_fs_mod_any.BaseFileSystem = FakeBaseFileSystem
    monkeypatch.setitem(sys.modules, "litestar.file_system", fake_fs_mod)
    storage = AsyncObjectStore(MemoryConfig())
    await storage.put("public/a.txt", b"hello")
    adapter = ObjectStoreFileSystemAdapter(storage, base_path="public")
    assert isinstance(adapter, ObjectStoreFileSystemAdapter)
    assert isinstance(adapter, FakeBaseFileSystem)
    assert getattr(type(adapter), "__abstractmethods__", frozenset()) == frozenset()
    assert await adapter.read_bytes("/a.txt") == b"hello"


def test_litestar_plugin_missing_click_degrades_gracefully(monkeypatch: pytest.MonkeyPatch) -> None:
    """Missing click (Litestar 3 split extra) disables CLI builder lookup without raising ImportError."""
    import vertebra.extensions.litestar.plugin as plugin_mod

    monkeypatch.setattr(plugin_mod, "_LITESTAR_CLI_BUILDER", None)
    monkeypatch.setitem(sys.modules, "click", None)
    monkeypatch.delitem(sys.modules, "vertebra.cli.litestar", raising=False)

    plugin = VertebraPlugin()
    assert plugin_mod._resolve_litestar_cli_builder() is None
    registered: list[tuple[Any, str]] = []
    fake_cli = SimpleNamespace(name="litestar", add_command=lambda cmd, name: registered.append((cmd, name)))
    plugin.on_cli_init(fake_cli)
    assert registered == []


def test_litestar_plugin_finalized_app_retries_after_failure_and_omits_slots_for_unslotted_base(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """VertebraPlugin exposes finalized_app only after success and omits __slots__ for unslotted bases."""
    import vertebra.extensions.litestar.plugin as plugin_mod

    plugin = VertebraPlugin()
    initial_app: Any = plugin.finalized_app
    assert initial_app is None
    attempts = 0
    plugin_mod_any: Any = plugin_mod
    original_offload = plugin_mod_any.offload_middlewares

    def _flaky_offload(*args: Any, **kwargs: Any) -> Any:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            msg = "transient failure"
            raise RuntimeError(msg)
        return original_offload(*args, **kwargs)

    monkeypatch.setattr(plugin_mod, "offload_middlewares", _flaky_offload)
    target = SimpleNamespace(state={}, routes=[])
    with pytest.raises(RuntimeError, match="transient failure"):
        plugin.ensure_finalized(target)
    first_app: Any = plugin.finalized_app
    assert first_app is None
    plugin.ensure_finalized(target)
    second_app: Any = plugin.finalized_app
    assert second_app is target
    assert attempts == 2

    class _UnslottedInit:
        pass

    class _UnslottedCLI:
        pass

    fake_plugins_mod = SimpleNamespace(InitPlugin=_UnslottedInit, CLIPlugin=_UnslottedCLI)
    monkeypatch.setitem(sys.modules, "litestar.plugins", fake_plugins_mod)
    monkeypatch.setattr(plugin_mod, "_PLUGIN_SUBCLASS_CACHE", {})

    class _DummyBase:
        __slots__ = ()

    subcls = plugin_mod._resolve_plugin_subclass(_DummyBase)
    assert "__slots__" not in subcls.__dict__
