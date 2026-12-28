"""Tests for the Vite subprocess manager and neutral framework Vite/storage/channel/queue modules."""

import asyncio
import gc
import importlib
import importlib.util
import socket
import sys
import weakref
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch

import pytest

import vertebra
import vertebra.framework.frontend.vite as vite_module
from vertebra.build._orchestrator import DevServerProcess, run_vite_build
from vertebra.di import TypeDependency
from vertebra.framework import Vertebra
from vertebra.framework.frontend.assets import AssetManifest, ManifestEntry
from vertebra.framework.frontend.vite import (
    ComponentResponse,
    FragmentEngine,
    ViteBridge,
    ViteConfig,
    VitePlugin,
    clear_vite_bridges,
    get_active_vite_bridge,
    get_vertebra_client_path,
    get_vertebra_client_vite_aliases,
    register_vite_bridge,
    vite_asset,
    vite_fragment,
    vite_hmr_client,
)
from vertebra.framework.queues import (
    MemoryQueueBackend,
    QueueConfig,
    QueueService,
    attach_queue_service,
    get_queue_service,
    queue_lifespan,
)
from vertebra.framework.realtime.channels import ChannelBus, ChannelMessage
from vertebra.framework.storage import AsyncStorageRegistry, MemoryConfig, SyncStorageRegistry
from vertebra.server.lanes import LaneConfig


def test_vite_dev_server_proxy_url() -> None:
    server = DevServerProcess(Path("/tmp"), 5173)
    assert server.proxy_url == "http://127.0.0.1:5173"


def test_vite_dev_server_not_running_initially() -> None:
    server = DevServerProcess(Path("/tmp"), 5173)
    assert not server.is_running


def test_vite_dev_server_stop_when_not_started() -> None:
    """Stopping a server that was never started should be a no-op."""
    server = DevServerProcess(Path("/tmp"), 5173)
    server.stop()
    assert not server.is_running


def test_vite_dev_server_proxy_url_custom_port() -> None:
    server = DevServerProcess(Path("/tmp"), 3000)
    assert server.proxy_url == "http://127.0.0.1:3000"


def test_vite_dev_server_resolve_command_no_vite_no_npx() -> None:
    """Should raise RuntimeError when neither vite nor npx is found."""
    server = DevServerProcess(Path("/tmp"), 5173)
    with patch("shutil.which", return_value=None):
        try:
            server._resolve_command()
        except RuntimeError as exc:
            assert "Vite not found" in str(exc)
        else:
            raise AssertionError("Expected RuntimeError")


def test_vite_dev_server_resolve_command_uses_vite() -> None:
    server = DevServerProcess(Path("/tmp"), 5173)
    with patch("shutil.which", side_effect=lambda x: "/usr/bin/vite" if x == "vite" else None):
        cmd = server._resolve_command()
        assert "/usr/bin/vite" in cmd
        assert "--port 5173" in cmd


def test_vite_dev_server_resolve_command_falls_back_to_npx() -> None:
    server = DevServerProcess(Path("/tmp"), 5173)

    def mock_which(name: str) -> str | None:
        if name == "npx":
            return "/usr/bin/npx"
        return None

    with patch("shutil.which", side_effect=mock_which):
        cmd = server._resolve_command()
        assert "npx" in cmd
        assert "vite" in cmd


def test_run_vite_build_raises_when_vite_missing() -> None:
    with patch("shutil.which", return_value=None):
        try:
            run_vite_build(Path("/tmp"))
        except RuntimeError as exc:
            assert "Vite not found" in str(exc)
        else:
            raise AssertionError("Expected RuntimeError")


@pytest.mark.parametrize(
    "module_name",
    [
        "vertebra.framework.frontend.vite",
        "vertebra.framework.storage",
        "vertebra.framework.realtime.channels",
        "vertebra.framework.queues._asgi",
    ],
)
def test_neutral_framework_modules_import_without_optional_hosts(module_name: str) -> None:
    blocked = {
        "litestar": None,
        "starlette": None,
        "fastapi": None,
        "flask": None,
        "django": None,
    }
    saved = sys.modules.pop(module_name, None)
    try:
        with patch.dict(sys.modules, blocked):
            mod = importlib.import_module(module_name)
            assert mod is not None
    finally:
        if saved is not None:
            sys.modules[module_name] = saved


def test_vite_bridge_dev_hmr_manifest_escaping_and_registry(tmp_path: Path) -> None:
    clear_vite_bridges()
    try:
        dev_cfg = ViteConfig(
            manifest_path=str(tmp_path / "missing-manifest.json"),
            dev_mode=True,
            dev_server_url='http://localhost:5173/"bad"',
            csp_nonce='nonce-"123"<',
        )
        dev_bridge = ViteBridge(dev_cfg)
        assert dev_bridge.manifest is None
        hmr_html = dev_bridge.hmr_client_tag()
        assert "&quot;bad&quot;" in hmr_html
        assert "/@vite/client" in hmr_html
        assert "nonce-&quot;123&quot;&lt;" in hmr_html

        dev_asset_html = dev_bridge.asset_tags('src/main.ts?x="1"')
        assert "&quot;1&quot;" in dev_asset_html
        assert "http://localhost:5173/" in dev_asset_html

        register_vite_bridge(dev_bridge)
        assert get_active_vite_bridge() is dev_bridge
        assert vite_hmr_client() == hmr_html
        assert vite_asset("src/app.ts") == dev_bridge.asset_tags("src/app.ts")

        manifest = AssetManifest(
            entries={
                "src/main.ts": ManifestEntry(
                    file="assets/main-abc12345.js",
                    is_entry=True,
                    css=("assets/main-def67890.css",),
                    integrity="sha384-test",
                ),
            }
        )
        prod_bridge = ViteBridge(
            ViteConfig(asset_url='/static/"v1"/', dev_mode=False),
            manifest=manifest,
        )
        assert prod_bridge.hmr_client_tag() == ""
        prod_html = prod_bridge.asset_tags("src/main.ts")
        assert "assets/main-def67890.css" in prod_html
        assert "assets/main-abc12345.js" in prod_html
        assert "&quot;v1&quot;" in prod_html
        assert 'integrity="sha384-test"' in prod_html

        with pytest.raises(ValueError, match="empty"):
            prod_bridge.asset_tags("   ")
        with pytest.raises(KeyError, match="Unknown Vite bridge"):
            get_active_vite_bridge("unknown-bridge")

        client_path = get_vertebra_client_path()
        aliases = get_vertebra_client_vite_aliases()
        expected_keys = (
            "@vertebra/client",
            "@vertebra/client/react",
            "@vertebra/client/vue",
            "@vertebra/client/svelte",
            "@vertebra/client/vite",
            "@vertebra/client/router",
            "@vertebra/client/webmcp",
            "@vertebra/client/htmx",
        )
        for key in expected_keys:
            assert key in aliases
            assert str(client_path) in aliases[key]
            assert Path(aliases[key]).exists()
    finally:
        clear_vite_bridges()


@pytest.mark.parametrize("registry_cls", [SyncStorageRegistry, AsyncStorageRegistry])
def test_storage_registry_lookup_and_missing_alias_diagnostics(
    registry_cls: type[SyncStorageRegistry] | type[AsyncStorageRegistry],
) -> None:
    registry = registry_cls({"uploads": MemoryConfig(), "avatars": "memory://"})
    assert registry.names() == ("uploads", "avatars")
    assert "uploads" in registry
    assert len(registry) == 2
    assert registry["uploads"] is registry.get("uploads")
    assert registry.get("avatars") is registry["avatars"]

    with pytest.raises(KeyError, match="avatars") as exc_info:
        registry.get("missing-bucket")
    assert "uploads" in str(exc_info.value)
    assert "missing-bucket" in str(exc_info.value)


async def test_channel_bus_multi_subscriber_broadcast_and_unsubscribe_cleanup() -> None:
    bus = ChannelBus()
    await bus.on_startup()
    await bus.subscribe(["events"])

    sub1_q = bus._register_stream_queue()
    sub2_q = bus._register_stream_queue()
    sub1_ref = weakref.ref(sub1_q)
    sub2_ref = weakref.ref(sub2_q)

    await bus.publish(b"hello", ["events"])
    assert await sub1_q.get() == ("events", b"hello")
    assert await sub2_q.get() == ("events", b"hello")

    bus.close_subscriber(sub1_q)
    del sub1_q
    await bus.publish(b"second", ["events"])
    assert await sub2_q.get() == ("events", b"second")

    await bus.unsubscribe(["events"])
    assert "events" not in bus._subscribers

    bus.close_subscriber(sub2_q)
    del sub2_q
    await bus.unsubscribe(["events"])
    assert not bus._queues
    assert not bus._subscribers
    assert sub1_ref() is None
    assert sub2_ref() is None

    received: list[ChannelMessage] = []

    async def _consume_one() -> None:
        async with bus.subscription(["live"]) as stream:
            async for msg in stream:
                received.append(msg)
                break

    task = asyncio.create_task(_consume_one())
    await asyncio.sleep(0.02)
    await bus.publish("payload-1", ["live"])
    await task
    assert received == [ChannelMessage(channel="live", data=b"payload-1")]
    assert not bus._queues
    assert not bus._subscribers
    await bus.aclose()


class _TrackedMemoryBackend(MemoryQueueBackend):
    """MemoryQueueBackend recording close invocations for lifespan verification."""

    def __init__(self) -> None:
        super().__init__()
        self.close_calls = 0

    async def close(self) -> None:
        self.close_calls += 1
        await super().close()


@pytest.mark.parametrize("raise_on_body", [False, True])
async def test_asgi_queue_helpers_and_lifespan_cleanup(raise_on_body: bool) -> None:
    app = SimpleNamespace(state=SimpleNamespace())
    backend = _TrackedMemoryBackend()
    service = QueueService(config=QueueConfig(), backend=backend)
    attached = attach_queue_service(app, service)
    assert attached is service
    assert get_queue_service(app) is service

    lanes = [LaneConfig(queue_name="default", concurrency=1, lane_kind="io")]
    if raise_on_body:
        with pytest.raises(RuntimeError, match="boom"):
            async with queue_lifespan(app, lanes=lanes, run_worker=True) as active:
                assert active is service
                await asyncio.sleep(0.02)
                raise RuntimeError("boom")
    else:
        async with queue_lifespan(app, lanes=lanes, run_worker=True) as active:
            assert active is service
            await asyncio.sleep(0.02)

    assert backend.close_calls == 1


def test_vite_plugin_registers_bridge_di_and_active_lookup(tmp_path: Path) -> None:
    """VitePlugin registers ViteBridge and ViteConfig in state, DI, and active bridge lookup."""
    clear_vite_bridges()
    try:
        cfg = ViteConfig(manifest_path=str(tmp_path / "manifest.json"), dev_mode=True)
        plugin = VitePlugin(cfg)
        app = Vertebra(plugins=[plugin])

        @app.get("/assets")
        def asset_tag(bridge: TypeDependency[ViteBridge], vite_cfg: TypeDependency[ViteConfig]) -> str:
            assert vite_cfg is cfg
            return bridge.asset_tags("src/main.ts")

        assert app.plugins.get(VitePlugin) is plugin
        assert app.state["vite_bridge"] is plugin.bridge
        assert app.state["vite_config"] is cfg
        assert get_active_vite_bridge() is plugin.bridge
        assert app.dependency_context is not None
        assert app.dependency_context.solve_sync(ViteBridge) is plugin.bridge
        assert app.dependency_context.solve_sync(ViteConfig) is cfg
        assert app.dependency_context.solve_sync("vite") is plugin.bridge
        assert "src/main.ts" in vite_asset("src/main.ts")
    finally:
        clear_vite_bridges()


def test_vite_plugin_wires_fragment_engine_and_reexports_vite_fragment() -> None:
    """ViteBridge and VitePlugin expose FragmentEngine in state/DI and re-export vite_fragment."""
    clear_vite_bridges()
    try:
        manifest = AssetManifest(
            entries={
                "src/Widget.tsx": ManifestEntry(
                    file="assets/widget-12345678.js",
                    is_entry=True,
                    css=("assets/widget.css",),
                )
            }
        )
        custom_engine = FragmentEngine(manifest=manifest, asset_url="/cdn/")
        plugin = VitePlugin(
            ViteConfig(asset_url="/cdn/", dev_mode=False), manifest=manifest, fragment_engine=custom_engine
        )
        app = Vertebra(plugins=[plugin])

        assert plugin.fragment_engine is custom_engine
        assert plugin.bridge.fragment_engine is custom_engine
        assert app.state["fragment_engine"] is custom_engine
        assert app.dependency_context is not None
        assert app.dependency_context.solve_sync(FragmentEngine) is custom_engine

        fragment_html = vite_fragment("src/Widget.tsx", {"count": 5}, mode="island")
        assert '<link rel="stylesheet" href="/cdn/assets/widget.css">' in fragment_html
        assert '<vertebra-island data-component="src/Widget.tsx">' in fragment_html
        assert '{"count":5}' in fragment_html

        resp = ComponentResponse(html=fragment_html, component="src/Widget.tsx", mode="island")
        assert resp.to_headers()["Content-Type"] == "text/html; charset=utf-8"
    finally:
        clear_vite_bridges()


def test_get_vertebra_client_path_bundled_fallback_outside_repo_cwd(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """get_vertebra_client_path resolves bundled vertebra/client when cwd is outside a source checkout."""
    assert vertebra.__file__ is not None
    assert vite_module.__file__ is not None
    site_packages = tmp_path / "site-packages"
    bundled_client = site_packages / "vertebra" / "client"
    bundled_client.mkdir(parents=True)
    vertebra_root = Path(vertebra.__file__).resolve().parent
    rel_from_vertebra = Path(vite_module.__file__).resolve().relative_to(vertebra_root)
    fake_vite = site_packages / "vertebra" / rel_from_vertebra
    fake_vite.parent.mkdir(parents=True)
    fake_vite.touch()

    out_of_repo = tmp_path / "outside"
    out_of_repo.mkdir()
    monkeypatch.chdir(out_of_repo)
    monkeypatch.setattr(vite_module, "__file__", str(fake_vite))

    assert get_vertebra_client_path() == bundled_client.resolve()


def test_vite_dev_server_drains_large_stdout_and_stderr_without_deadlock(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """DevServerProcess continuously drains >128 KiB from stdout and stderr pipes and joins threads on stop."""
    with socket.create_server(("127.0.0.1", 0)) as ready_server:
        ready_port = ready_server.getsockname()[1]
        script = tmp_path / "noisy_vite.py"
        script.write_text(
            "import socket, sys\n"
            "payload = 'x' * 1024\n"
            "for i in range(160):\n"
            "    sys.stdout.write(f'stdout-line-{i}: {payload}\\n')\n"
            "    sys.stderr.write(f'stderr-line-{i}: {payload}\\n')\n"
            "sys.stdout.flush()\n"
            "sys.stderr.flush()\n"
            f"with socket.create_connection(('127.0.0.1', {ready_port}), timeout=10.0) as sock:\n"
            "    sock.sendall(b'ready')\n"
            "    sock.recv(1)\n",
            encoding="utf-8",
        )
        accepted: list[socket.socket] = []

        def _wait_ready(self: DevServerProcess, timeout: float = 10.0) -> bool:
            _ = self
            ready_server.settimeout(timeout)
            try:
                conn, _addr = ready_server.accept()
            except TimeoutError:
                return False
            conn.settimeout(10.0)
            accepted.append(conn)
            received = bytearray()
            while len(received) < 5:
                chunk = conn.recv(5 - len(received))
                if not chunk:
                    break
                received.extend(chunk)
            return bytes(received) == b"ready"

        monkeypatch.setattr(DevServerProcess, "_resolve_argv", lambda _self: [sys.executable, str(script)])
        monkeypatch.setattr(DevServerProcess, "_wait_for_ready", _wait_ready)

        server = DevServerProcess(tmp_path, ready_port)
        try:
            server.start()
            assert server.is_running
            assert server._stdout_thread is not None
            assert server._stderr_thread is not None
        finally:
            try:
                server.stop()
            finally:
                for conn in accepted:
                    conn.close()

    stopped: DevServerProcess = server
    assert not stopped.is_running
    assert stopped._stdout_thread is None
    assert stopped._stderr_thread is None
    assert len(server.stdout_lines) <= 100
    assert len(server.stderr_lines) <= 100
    assert any(line.startswith("stdout-line-159:") for line in server.stdout_lines)
    assert any(line.startswith("stderr-line-159:") for line in server.stderr_lines)


def test_asset_manifest_resolve_entry_caches_graph_and_substitutes_nonces(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AssetManifest.resolve_entry walks the dependency graph once and substitutes distinct CSP nonces."""
    manifest = AssetManifest(
        entries={
            "src/main.ts": ManifestEntry(
                file="assets/main-11111111.js",
                is_entry=True,
                imports=("_shared.js",),
                css=("assets/main.css",),
                integrity="sha384-main",
            ),
            "_shared.js": ManifestEntry(
                file="assets/shared-22222222.js",
                css=("assets/shared.css",),
                integrity="sha384-shared",
            ),
        }
    )

    walk_count = 0
    real_build = AssetManifest._build_entry_resolution

    def _counting_build(self: AssetManifest, *args: Any, **kwargs: Any) -> Any:
        nonlocal walk_count
        walk_count += 1
        return real_build(self, *args, **kwargs)

    monkeypatch.setattr(AssetManifest, "_build_entry_resolution", _counting_build)

    plain = manifest.resolve_entry("src/main.ts", asset_url="/static/")
    plain_again = manifest.resolve_entry("src/main.ts", asset_url="/static/")
    nonce_a = manifest.resolve_entry("src/main.ts", asset_url="/static/", csp_nonce="alpha&1")
    nonce_b = manifest.resolve_entry("src/main.ts", asset_url="/static/", csp_nonce='beta"2')

    assert walk_count == 1
    assert plain is plain_again
    assert 'nonce="alpha&amp;1"' in nonce_a.to_html()
    assert 'nonce="beta&quot;2"' in nonce_b.to_html()
    assert "nonce=" not in plain.to_html()

    with pytest.raises(KeyError):
        manifest.resolve_entry("missing.ts")


async def test_vite_bridge_early_hints_isolated_per_concurrent_task() -> None:
    """Concurrent tasks calling ViteBridge.asset_tags read isolated early_hints via ContextVar."""
    manifest = AssetManifest(
        entries={
            "a.ts": ManifestEntry(file="assets/a-11111111.js", is_entry=True, css=("assets/a.css",)),
            "b.ts": ManifestEntry(file="assets/b-22222222.js", is_entry=True, css=("assets/b.css",)),
        }
    )
    bridge = ViteBridge(ViteConfig(asset_url="/static/", dev_mode=False), manifest=manifest)
    both_resolved = asyncio.Event()
    ready_count = 0

    async def _worker(entry: str) -> tuple[str, ...]:
        nonlocal ready_count
        bridge.asset_tags(entry)
        ready_count += 1
        if ready_count == 2:
            both_resolved.set()
        await both_resolved.wait()
        return bridge.early_hints.links

    links_a, links_b = await asyncio.gather(_worker("a.ts"), _worker("b.ts"))
    assert any("a-11111111.js" in link for link in links_a)
    assert not any("b-22222222.js" in link for link in links_a)
    assert any("b-22222222.js" in link for link in links_b)
    assert not any("a-11111111.js" in link for link in links_b)
    assert bridge.early_hints.links == ()

    async def _fresh_reader() -> tuple[str, ...]:
        return bridge.early_hints.links

    assert await asyncio.create_task(_fresh_reader()) == ()


def test_asset_manifest_resolve_entry_invalidates_on_in_place_mutation() -> None:
    """Mutating AssetManifest.entries in place invalidates cached entry and imported-chunk resolutions."""
    entries = {
        "main.ts": ManifestEntry(file="assets/main-1.js", is_entry=True, imports=("chunk.ts",)),
        "chunk.ts": ManifestEntry(file="assets/chunk-1.js"),
    }
    manifest = AssetManifest(entries=entries)
    first = manifest.resolve_entry("main.ts", asset_url="/static/")
    assert "assets/main-1.js" in first.to_html()
    assert "assets/chunk-1.js" in first.to_html()

    entries["chunk.ts"] = ManifestEntry(file="assets/chunk-2.js")
    second = manifest.resolve_entry("main.ts", asset_url="/static/")
    assert "assets/chunk-2.js" in second.to_html()
    assert "assets/chunk-1.js" not in second.to_html()


def test_vite_bridge_asset_tags_preserves_early_hints_tuple_and_prunes_dead_refs() -> None:
    """ViteBridge.asset_tags keeps tuple identity on unchanged early_hints and prunes dead bridge weakrefs on write."""
    manifest = AssetManifest(
        entries={
            "a.ts": ManifestEntry(file="assets/a-11111111.js", is_entry=True, css=("assets/a.css",)),
            "b.ts": ManifestEntry(file="assets/b-22222222.js", is_entry=True, css=("assets/b.css",)),
        }
    )
    token = vite_module._VITE_EARLY_HINTS.set(())
    try:
        ephemeral = ViteBridge(ViteConfig(asset_url="/static/", dev_mode=False), manifest=manifest)
        ephemeral_ref = weakref.ref(ephemeral)
        ephemeral.asset_tags("a.ts")
        first = vite_module._VITE_EARLY_HINTS.get()
        assert len(first) == 1

        ephemeral.asset_tags("a.ts")
        assert vite_module._VITE_EARLY_HINTS.get() is first

        live = ViteBridge(ViteConfig(asset_url="/static/", dev_mode=False), manifest=manifest)
        live.asset_tags("a.ts")
        second = vite_module._VITE_EARLY_HINTS.get()
        assert len(second) == 2

        live.asset_tags("a.ts")
        assert vite_module._VITE_EARLY_HINTS.get() is second

        del ephemeral
        gc.collect()
        assert ephemeral_ref() is None

        live.asset_tags("b.ts")
        third = vite_module._VITE_EARLY_HINTS.get()
        assert len(third) == 1
        assert third[0][0]() is live
    finally:
        vite_module._VITE_EARLY_HINTS.reset(token)
