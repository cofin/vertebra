"""Tests for the BuildOrchestrator."""

import importlib
import shutil
import socket
import subprocess
import textwrap
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch

import pytest
from click.testing import CliRunner

from vertebra.build import (
    BuildConfig,
    BuildEntryConfig,
    BuildOrchestrator,
    BundleConfig,
    BundleDevConfig,
    BundleOutput,
    Bundler,
    BundleResult,
    JsConfig,
)
from vertebra.build import _orchestrator as orch_mod
from vertebra.build._orchestrator import _codegen_config_snapshot
from vertebra.build.import_map import ImportMapGenerator
from vertebra.build.spa import export_static_spa
from vertebra.cli.build import build
from vertebra.framework.frontend.assets import AssetManifest
from vertebra.utils.serializers import decode_json, encode_json


@pytest.fixture
def tmp_project(tmp_path: Path) -> Path:
    """Create a minimal project directory."""
    (tmp_path / "pyproject.toml").write_text(
        "[project]\nname = 'test'\n",
        encoding="utf-8",
    )
    return tmp_path


def test_find_available_port_finds_open_port() -> None:
    """Should return a port in the requested range."""
    port = BuildOrchestrator._find_available_port(start=15000, end=15100)
    assert 15000 <= port < 15100


def test_find_available_port_skips_occupied_port() -> None:
    """Should skip a port that is already in use."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        occupied_port = sock.getsockname()[1]
        port = BuildOrchestrator._find_available_port(start=occupied_port, end=occupied_port + 10)
        assert port != occupied_port


def test_find_available_port_raises_when_no_port_available() -> None:
    """Should raise RuntimeError when range is exhausted."""
    with pytest.raises(RuntimeError, match="No available port"):
        BuildOrchestrator._find_available_port(start=1, end=1)


def test_resolve_dev_port_returns_explicit_config_port(tmp_project: Path) -> None:
    """Should return the port from config when set."""
    config = BuildConfig(dev_port=9999)
    orchestrator = BuildOrchestrator(tmp_project, config)
    assert orchestrator._resolve_dev_port() == 9999


def test_resolve_dev_port_auto_selects_when_no_config(tmp_project: Path) -> None:
    """Should auto-select a port when config has no dev_port."""
    config = BuildConfig(dev_port=None)
    orchestrator = BuildOrchestrator(tmp_project, config)
    port = orchestrator._resolve_dev_port()
    assert 5173 <= port < 5200


def test_build_returns_false_with_no_entry(tmp_project: Path) -> None:
    """Should return False when no entry point is configured."""
    config = BuildConfig(entry="")
    orchestrator = BuildOrchestrator(tmp_project, config)
    assert orchestrator.build() is False


def test_build_returns_true_with_entry(tmp_project: Path) -> None:
    """Should return True when entry point is set (with mocked bundler)."""
    config = BuildConfig(entry="src/main.ts", bundler="native")
    orchestrator = BuildOrchestrator(tmp_project, config)

    with patch.object(orchestrator, "_run_bundler"):
        assert orchestrator.build() is True


def test_run_bundler_falls_back_to_vite_on_import_error(tmp_project: Path) -> None:
    """Should fall back to Vite when native bundler raises ImportError."""
    config = BuildConfig(entry="src/main.ts", bundler="native")
    orchestrator = BuildOrchestrator(tmp_project, config)

    with (
        patch.object(orchestrator, "_run_native", side_effect=ImportError("no native")),
        patch.object(orchestrator, "_run_vite") as mock_vite,
    ):
        orchestrator._run_bundler(dev=False)
        mock_vite.assert_called_once_with(dev=False)


def test_run_bundler_uses_vite_directly_when_configured(tmp_project: Path) -> None:
    """Should use Vite directly when bundler is set to 'vite'."""
    config = BuildConfig(entry="src/main.ts", bundler="vite")
    orchestrator = BuildOrchestrator(tmp_project, config)

    with patch.object(orchestrator, "_run_vite") as mock_vite:
        orchestrator._run_bundler(dev=False)
        mock_vite.assert_called_once_with(dev=False)


def test_run_bundler_noop_when_no_entry(tmp_project: Path) -> None:
    """Should do nothing when there is no entry point."""
    config = BuildConfig(entry="")
    orchestrator = BuildOrchestrator(tmp_project, config)

    with patch.object(orchestrator, "_run_native") as mock_native:
        orchestrator._run_bundler(dev=False)
        mock_native.assert_not_called()


def test_build_config_load_from_directory_and_vtb_section(tmp_path: Path) -> None:
    """BuildConfig.load should accept a project directory and support [tool.vtb]."""
    (tmp_path / "pyproject.toml").write_text(
        textwrap.dedent(
            """
            [tool.vtb]
            app = "example.app:app"
            entry = "src/main.ts"
            outdir = "static/dist"
            codegen = true
            codegen_output = "frontend/generated"
            dev_port = 4242
            """
        ),
        encoding="utf-8",
    )

    cfg = BuildConfig.load(tmp_path)
    assert cfg.app == "example.app:app"
    assert cfg.entry == "src/main.ts"
    assert cfg.outdir == "static/dist"
    assert cfg.codegen is True
    assert cfg.codegen_output == "frontend/generated"
    assert cfg.dev_port == 4242
    assert cfg.precompress is True

    (tmp_path / "pyproject.toml").write_text("[tool.vtb]\nprecompress = false\n", encoding="utf-8")
    assert BuildConfig.load(tmp_path).precompress is False
    (tmp_path / "pyproject.toml").write_text('[tool.vtb]\nprecompress = "no"\n', encoding="utf-8")
    with pytest.raises(ValueError, match="precompress must be true or false"):
        BuildConfig.load(tmp_path)


def test_codegen_only_writes_generated_files(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """codegen_only() should emit TypeScript, Zod, and manifest artifacts."""
    app_module = tmp_path / "codegen_only_sample_app.py"
    app_module.write_text(
        textwrap.dedent(
            """
            import msgspec
            from vertebra.framework.app import Vertebra

            class User(msgspec.Struct):
                id: int
                name: str

            app = Vertebra()

            @app.get("/users/{user_id}")
            def get_user(user_id: int) -> User:
                return User(id=user_id, name="Ada")
            """
        ),
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))

    cfg = BuildConfig(app="codegen_only_sample_app:app", codegen=True, codegen_output="generated")
    orch = BuildOrchestrator(tmp_path, config=cfg)

    output_dir = orch.codegen_only()

    assert (output_dir / "types.d.ts").exists()
    assert (output_dir / "schemas.zod.ts").exists()
    assert (output_dir / "manifest.json").exists()
    routes_ts = (output_dir / "routes.ts").read_text(encoding="utf-8")
    assert "export const routes = {" in routes_ts
    assert '"get.users.by_user_id": { method: "GET", path: "/users/{user_id}" }' in routes_ts
    assert "} as const;" in routes_ts


def test_codegen_only_uses_runtime_app_override(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """codegen_only() should accept an app path override from the runtime."""
    app_module = tmp_path / "sample_runtime_app.py"
    app_module.write_text(
        textwrap.dedent(
            """
            import msgspec
            from vertebra.framework.app import Vertebra

            class Health(msgspec.Struct):
                status: str

            app = Vertebra()

            @app.get("/health")
            def health() -> Health:
                return Health(status="ok")
            """
        ),
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))

    cfg = BuildConfig(codegen=True, codegen_output="generated")
    orch = BuildOrchestrator(tmp_path, config=cfg, app_path="sample_runtime_app:app")

    output_dir = orch.codegen_only()

    assert (output_dir / "types.d.ts").exists()
    assert (output_dir / "schemas.zod.ts").exists()
    assert not (output_dir / "schemas.valibot.ts").exists()
    assert (output_dir / "manifest.json").exists()
    routes_ts = (output_dir / "routes.ts").read_text(encoding="utf-8")
    assert "export const routes = {" in routes_ts
    assert '"get.health": { method: "GET", path: "/health" }' in routes_ts
    assert "} as const;" in routes_ts


def test_codegen_only_respects_configured_targets_and_override(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """codegen_only() should honor codegen_targets and explicit target overrides including empty tuples."""
    app_module = tmp_path / "targets_sample_app.py"
    app_module.write_text(
        textwrap.dedent(
            """
            import msgspec
            from vertebra.framework.app import Vertebra

            class Item(msgspec.Struct):
                id: int
                label: str

            app = Vertebra()

            @app.get("/items/{item_id}")
            def get_item(item_id: int) -> Item:
                return Item(id=item_id, label="widget")
            """
        ),
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))

    cfg = BuildConfig(
        app="targets_sample_app:app",
        codegen=True,
        codegen_output="generated-valibot",
        codegen_targets=("valibot", "openapi", "protobuf"),
    )
    orch = BuildOrchestrator(tmp_path, config=cfg)

    output_dir = orch.codegen_only()
    assert (output_dir / "types.d.ts").is_file()
    assert (output_dir / "routes.ts").is_file()
    assert (output_dir / "manifest.json").is_file()
    assert (output_dir / "schemas.valibot.ts").is_file()
    assert (output_dir / "openapi.json").is_file()
    assert (output_dir / "service.proto").is_file()
    assert not (output_dir / "schemas.zod.ts").exists()
    assert "import * as v from 'valibot';" in (output_dir / "schemas.valibot.ts").read_text(encoding="utf-8")

    empty_dir = tmp_path / "generated-empty"
    orch.codegen_only(output_dir=empty_dir, targets=())
    assert (empty_dir / "types.d.ts").is_file()
    assert (empty_dir / "routes.ts").is_file()
    assert (empty_dir / "manifest.json").is_file()
    assert not (empty_dir / "schemas.valibot.ts").exists()
    assert not (empty_dir / "schemas.zod.ts").exists()
    assert not (empty_dir / "openapi.json").exists()
    assert not (empty_dir / "service.proto").exists()


def test_cli_build_invokes_orchestrator(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The CLI build command should hand off frontend builds to the orchestrator."""
    called: list[Path] = []

    class FakeOrchestrator:
        def __init__(self, project_dir: Path) -> None:
            called.append(project_dir)

        def build(self) -> bool:
            return True

    build_module = importlib.import_module("vertebra.cli.build")
    monkeypatch.setattr(build_module, "BuildOrchestrator", FakeOrchestrator)

    runner = CliRunner()
    result = runner.invoke(build, ["--project-dir", str(tmp_path)])

    assert result.exit_code == 0, result.output
    assert called == [tmp_path.resolve()]


def test_native_build_real_extension_writes_bundle(tmp_path: Path) -> None:
    """Real vertebra.build._native extension build should compile TypeScript entry to dist."""
    src_dir = tmp_path / "src"
    src_dir.mkdir()
    (src_dir / "main.ts").write_text("export const answer: number = 42;\n", encoding="utf-8")

    config = BuildConfig(entry="src/main.ts", outdir="dist", bundler="native")
    orch = BuildOrchestrator(tmp_path, config)
    assert orch.build() is True
    output_js = tmp_path / "dist" / "main.js"
    assert output_js.is_file()
    assert "42" in output_js.read_text(encoding="utf-8")


def test_native_dev_retains_watcher_and_rebuilds_on_change(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """BuildOrchestrator.dev() should keep native watcher alive and rebuild on source change."""
    import vertebra.build._native as bundler_mod

    src_dir = tmp_path / "src"
    src_dir.mkdir()
    main_ts = src_dir / "main.ts"
    main_ts.write_text("export const answer: number = 42;\n", encoding="utf-8")

    poll_ready = threading.Event()
    write_applied = threading.Event()
    rebuilt = threading.Event()
    orig_bundler_cls = bundler_mod.Bundler

    class _BundlerProxy:
        def __init__(self, config: Any = None, *, dev_config: Any = None) -> None:
            self._inner = orig_bundler_cls(config, dev_config=dev_config)

        def build(self, config: Any = None) -> Any:
            result = self._inner.build(config)
            if write_applied.is_set():
                rebuilt.set()
            return result

        def poll_events(self, timeout_ms: int) -> Any:
            poll_ready.set()
            return self._inner.poll_events(timeout_ms)

        def __getattr__(self, name: str) -> Any:
            return getattr(self._inner, name)

    monkeypatch.setattr(bundler_mod, "Bundler", _BundlerProxy)

    config = BuildConfig(entry="src/main.ts", outdir="dist", bundler="native")
    orch = BuildOrchestrator(tmp_path, config)
    orch.dev()
    try:
        assert orch.is_watching is True
        output_js = tmp_path / "dist" / "main.js"
        assert output_js.is_file()
        assert "42" in output_js.read_text(encoding="utf-8")

        assert poll_ready.wait(timeout=2.0)
        write_applied.set()
        main_ts.write_text("export const answer: number = 99;\n", encoding="utf-8")

        assert rebuilt.wait(timeout=3.0)
        assert "99" in output_js.read_text(encoding="utf-8")
    finally:
        orch.stop()
        assert orch.is_watching is False


@pytest.mark.skipif(shutil.which("bun") is None, reason="Isolated dev exports use Bun's browser bundler")
def test_isolated_dev_reuses_one_sdk_client_copy(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Isolated dev mode copies the SDK client once per session and passes it to every rebuild."""
    pytest.importorskip("vertebra.build._native")
    src_dir = tmp_path / "src"
    src_dir.mkdir()
    main_ts = src_dir / "main.ts"
    main_ts.write_text('document.body.dataset.ready = "0";\n', encoding="utf-8")
    copies: list[Path] = []
    clients: list[Path | None] = []
    exported = threading.Semaphore(0)
    real_sync = ImportMapGenerator.sync_wheel_client
    real_export = export_static_spa

    def counting_sync(output_dir: Path) -> Path | None:
        copies.append(output_dir)
        return real_sync(output_dir)

    def counting_export(*args: Any, **kwargs: Any) -> Path:
        clients.append(kwargs.get("sdk_client"))
        try:
            return real_export(*args, **kwargs)
        finally:
            exported.release()

    monkeypatch.setattr(ImportMapGenerator, "sync_wheel_client", staticmethod(counting_sync))
    monkeypatch.setattr("vertebra.build._orchestrator.export_static_spa", counting_export)
    config = BuildConfig(entry="src/main.ts", outdir="dist", bundler="native")
    orch = BuildOrchestrator(tmp_path, config, frontend_prefix="/app")
    orch.dev()
    try:
        assert exported.acquire(timeout=10.0)
        for value in ("1", "2"):
            main_ts.write_text(f'document.body.dataset.ready = "{value}";\n', encoding="utf-8")
            assert exported.acquire(timeout=10.0)
    finally:
        orch.stop()
    assert copies == [tmp_path / ".vertebra" / "dev-sdk"]
    assert len(clients) >= 3 and len(set(clients)) == 1


def test_public_bundler_facade_config_first_api(tmp_path: Path) -> None:
    """Public vertebra.build.Bundler accepts BundleConfig at init and supports context management."""
    src_dir = tmp_path / "src"
    src_dir.mkdir()
    entry = src_dir / "main.ts"
    entry.write_text("export const answer: number = 7;\n", encoding="utf-8")
    outdir = tmp_path / "dist"

    bundle_cfg = BundleConfig(entry=str(entry), outdir=str(outdir), minify=True, sourcemap=True)
    dev_cfg = BundleDevConfig(entry=str(entry), watch_dirs=[str(src_dir)])

    with Bundler(bundle_cfg, dev_config=dev_cfg) as bundler:
        assert bundler.config is not None
        assert bundler.config.entry == str(entry)
        assert bundler.dev_config is not None
        result = bundler.build()
        assert isinstance(result, BundleResult)
        matching_outputs: list[object] = [out for out in result.outputs if out.path == "main.js"]
        assert matching_outputs
        assert all(isinstance(out, BundleOutput) for out in matching_outputs)
        bundler.start_dev()
        assert bundler.is_dev_mode() is True
    assert bundler.is_dev_mode() is False

    override_outdir = tmp_path / "dist-override"
    override_cfg = BundleConfig(entry=str(entry), outdir=str(override_outdir), minify=False, sourcemap=False)
    override_res = Bundler(bundle_cfg).build(override_cfg)
    assert override_res.outputs
    assert (override_outdir / "main.js").is_file()

    via_factory = Bundler.from_config(bundle_cfg)
    assert via_factory.build().outputs
    assert "7" in (outdir / "main.js").read_text(encoding="utf-8")

    with pytest.raises(ValueError, match="BundleConfig"):
        Bundler().build()
    with pytest.raises(ValueError, match="BundleDevConfig"):
        Bundler().start_dev()


def test_native_build_multi_entry_with_service_worker(tmp_path: Path) -> None:
    """BuildOrchestrator.build() passes resolved_entries including service-worker to native Bundler."""
    app_dir = tmp_path / "frontend"
    sw_dir = tmp_path / "workers"
    app_dir.mkdir()
    sw_dir.mkdir()
    (app_dir / "app.ts").write_text("export const version: number = 1;\n", encoding="utf-8")
    (sw_dir / "sw.ts").write_text("self.addEventListener('install', () => {});\n", encoding="utf-8")

    config = BuildConfig(
        outdir="dist",
        bundler="native",
        entry_configs=(
            BuildEntryConfig(src="frontend/app.ts", target="browser"),
            BuildEntryConfig(src="workers/sw.ts", target="service-worker", output="sw.js", hash=False),
        ),
    )
    orch = BuildOrchestrator(tmp_path, config)
    assert orch.build() is True
    assert (tmp_path / "dist" / "app.js").is_file()
    assert (tmp_path / "dist" / "sw.js").is_file()
    assert "install" in (tmp_path / "dist" / "sw.js").read_text(encoding="utf-8")


def test_native_dev_collects_watch_dirs_for_all_entries(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Native dev mode collects watch roots across all resolved entry parent directories."""
    import vertebra.build._native as bundler_mod

    (tmp_path / "src").mkdir()
    (tmp_path / "workers").mkdir()
    (tmp_path / "src" / "main.ts").write_text("export const main = 1;\n", encoding="utf-8")
    (tmp_path / "workers" / "sw.ts").write_text("export const sw = 2;\n", encoding="utf-8")

    captured_dev_configs: list[Any] = []
    orig_bundler = bundler_mod.Bundler

    class _CapturingBundler:
        def __init__(self, config: Any = None, *, dev_config: Any = None) -> None:
            captured_dev_configs.append(dev_config)
            self._inner = orig_bundler(config, dev_config=dev_config)

        def __getattr__(self, name: str) -> Any:
            return getattr(self._inner, name)

    monkeypatch.setattr(bundler_mod, "Bundler", _CapturingBundler)

    config = BuildConfig(
        entry="src/main.ts",
        outdir="dist",
        bundler="native",
        entry_configs=(BuildEntryConfig(src="workers/sw.ts", target="service-worker"),),
    )
    orch = BuildOrchestrator(tmp_path, config)
    orch.dev()
    try:
        assert len(captured_dev_configs) == 1
        watch_dirs = set(captured_dev_configs[0].watch_dirs)
        assert str((tmp_path / "src").resolve()) in watch_dirs
        assert str((tmp_path / "workers").resolve()) in watch_dirs
    finally:
        orch.stop()


def test_native_build_with_frontend_root_and_worker_entry(tmp_path: Path) -> None:
    """BuildOrchestrator.build() resolves frontend_root browser and worker entries into project outdir."""
    fe_root = tmp_path / "frontend"
    (fe_root / "src" / "workers").mkdir(parents=True)
    (fe_root / "src" / "main.ts").write_text("export const mode: string = 'browser';\n", encoding="utf-8")
    (fe_root / "src" / "workers" / "compute.ts").write_text(
        "self.onmessage = () => self.postMessage(42);\n",
        encoding="utf-8",
    )

    config = BuildConfig(
        frontend_root="frontend",
        outdir="dist",
        bundler="native",
        entry_configs=(
            BuildEntryConfig(src="src/main.ts", target="browser"),
            BuildEntryConfig(src="src/workers/compute.ts", target="worker", output="compute.worker.js"),
        ),
    )
    orch = BuildOrchestrator(tmp_path, config)
    assert orch.build() is True
    assert (tmp_path / "dist" / "main.js").is_file()
    assert (tmp_path / "dist" / "compute.worker.js").is_file()
    assert not (fe_root / "dist").exists()
    assert "postMessage" in (tmp_path / "dist" / "compute.worker.js").read_text(encoding="utf-8")


def test_native_dev_watches_frontend_root_src_public_and_html_template_parent(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Native dev mode watches frontend_root/src, entry parents, html_template parent, and frontend_root/public."""
    import vertebra.build._native as bundler_mod

    fe_root = tmp_path / "frontend"
    (fe_root / "src").mkdir(parents=True)
    (fe_root / "workers").mkdir(parents=True)
    (fe_root / "public").mkdir(parents=True)
    (fe_root / "templates").mkdir(parents=True)
    (fe_root / "src" / "main.ts").write_text("export const main = 1;\n", encoding="utf-8")
    (fe_root / "workers" / "calc.ts").write_text("self.postMessage(1);\n", encoding="utf-8")
    (fe_root / "templates" / "index.html").write_text(
        "<!doctype html><html><head></head><body><div id='app'></div></body></html>\n",
        encoding="utf-8",
    )

    captured_dev_configs: list[Any] = []
    orig_bundler = bundler_mod.Bundler

    class _CapturingBundler:
        def __init__(self, config: Any = None, *, dev_config: Any = None) -> None:
            captured_dev_configs.append(dev_config)
            self._inner = orig_bundler(config, dev_config=dev_config)

        def __getattr__(self, name: str) -> Any:
            return getattr(self._inner, name)

    monkeypatch.setattr(bundler_mod, "Bundler", _CapturingBundler)
    monkeypatch.setattr("vertebra.build._orchestrator.export_static_spa", lambda *_args, **_kwargs: tmp_path / "dist")

    config = BuildConfig(
        frontend_root="frontend",
        entry="src/main.ts",
        outdir="dist",
        bundler="native",
        html_template="templates/index.html",
        entry_configs=(BuildEntryConfig(src="workers/calc.ts", target="worker"),),
    )
    orch = BuildOrchestrator(tmp_path, config, frontend_prefix="/app")
    orch.dev()
    try:
        assert len(captured_dev_configs) == 1
        watch_dirs = set(captured_dev_configs[0].watch_dirs)
        assert str((fe_root / "src").resolve()) in watch_dirs
        assert str((fe_root / "workers").resolve()) in watch_dirs
        assert str((fe_root / "public").resolve()) in watch_dirs
        assert str((fe_root / "templates").resolve()) in watch_dirs
        assert str(fe_root.resolve()) not in watch_dirs
    finally:
        orch.stop()


@pytest.mark.parametrize("dev", [False, True])
def test_vite_delegates_cwd_to_frontend_root(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    dev: bool,
) -> None:
    """BuildOrchestrator passes resolved frontend_root to Vite dev server and build runner."""
    fe_root = tmp_path / "frontend"
    fe_root.mkdir()
    captured_roots: list[Path] = []

    class _FakeDevServer:
        def __init__(self, project_dir: Path, port: int, *, base: str | None = None) -> None:
            captured_roots.append(project_dir)
            self.proxy_url = f"http://127.0.0.1:{port}"
            self.base = base

        def start(self) -> None:
            return None

        def stop(self) -> None:
            return None

    def _fake_vite_build(project_dir: Path) -> None:
        captured_roots.append(project_dir)

    monkeypatch.setattr("vertebra.build._orchestrator.DevServerProcess", _FakeDevServer)
    monkeypatch.setattr("vertebra.build._orchestrator.run_vite_build", _fake_vite_build)

    config = BuildConfig(frontend_root="frontend", entry="src/main.ts", bundler="vite", dev_port=5188)
    orch = BuildOrchestrator(tmp_path, config, frontend_prefix="/app")
    if dev:
        orch.dev()
        orch.stop()
    else:
        assert orch.build() is True

    assert captured_roots == [fe_root.resolve()]


@pytest.mark.parametrize(
    ("has_lockfile", "has_node_modules", "expect_install"),
    [
        (True, False, True),
        (True, True, False),
        (False, False, False),
    ],
)
def test_resolve_js_deps_checks_frontend_root_lockfile_and_writes_project_vertebra_dir(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    has_lockfile: bool,
    has_node_modules: bool,
    expect_install: bool,
) -> None:
    """_resolve_js_deps inspects frontend_root lockfile/node_modules while keeping .vertebra at project root."""
    fe_root = tmp_path / "frontend"
    fe_root.mkdir()
    if has_lockfile:
        (fe_root / "vertebra-js.lock").write_text('{"version":1,"packages":{}}\n', encoding="utf-8")
    if has_node_modules:
        (fe_root / "node_modules").mkdir()

    install_calls: list[tuple[Path, bool, bool]] = []

    def _fake_install(project_dir: Path, *, frozen: bool = False, offline: bool = False) -> None:
        install_calls.append((project_dir, frozen, offline))

    monkeypatch.setattr("vertebra.build._orchestrator.install_js_dependencies", _fake_install)

    config = BuildConfig(
        frontend_root="frontend",
        entry="src/main.ts",
        js=JsConfig(dependencies=("preact@^10.0.0",)),
    )
    orch = BuildOrchestrator(tmp_path, config)
    orch._resolve_js_deps()

    if expect_install:
        assert install_calls == [(tmp_path.resolve(), True, True)]
        assert not (tmp_path / ".vertebra" / "import_map.json").exists()
    else:
        assert install_calls == []
        assert (tmp_path / ".vertebra" / "import_map.json").is_file()
        assert not (fe_root / ".vertebra").exists()


def test_codegen_watcher_reloads_edited_app_from_source(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import os
    import sys

    from vertebra.build.codegen.watch import HmrNotifier

    module = tmp_path / "watch_reload_app.py"
    source = 'from vertebra import Vertebra\napp = Vertebra()\n@app.get("/one")\ndef read() -> str:\n    return "ok"\n'
    module.write_text(source)
    monkeypatch.syspath_prepend(str(tmp_path))
    updated = threading.Event()
    monkeypatch.setattr(HmrNotifier, "notify_types_update", lambda self: updated.set())
    orch = BuildOrchestrator(
        tmp_path,
        BuildConfig(app="watch_reload_app:app", codegen=True, codegen_output="gen"),
        hmr_base_url="http://localhost",
    )
    routes = tmp_path / "gen/routes.ts"
    try:
        orch.dev(watch_codegen=False)
        initial_watch = orch.is_watching
        assert not initial_watch
        assert '"/one"' in routes.read_text()
        orch.dev()
        watching = orch.is_watching
        assert watching
        stamp = module.stat().st_mtime_ns
        module.write_text(source.replace("/one", "/two"))
        os.utime(module, ns=(stamp, stamp + 1))
        assert updated.wait(12)
        assert '"/two"' in routes.read_text()
        assert '"/one"' not in routes.read_text()
    finally:
        orch.stop()
        orch.stop()
        sys.modules.pop("watch_reload_app", None)
    assert not orch.is_watching


def test_dev_css_changes_use_browser_paths(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from vertebra.build.codegen.watch import HmrNotifier

    src = tmp_path / "src"
    src.mkdir()
    css = src / "styles.css"
    css.write_text("body { color: blue }")
    (src / "main.ts").write_text("export const name = 'demo';")
    paths: list[str] = []
    changed = threading.Event()

    def record_css(self: HmrNotifier, path: str) -> None:
        paths.append(path)
        changed.set()

    monkeypatch.setattr(HmrNotifier, "notify_css_update", record_css)
    orch = BuildOrchestrator(tmp_path, BuildConfig(entry="src/main.ts", dev_port=5173), hmr_base_url="http://localhost")
    try:
        orch.dev()
        css.write_text("body { color: red }")
        assert changed.wait(5)
        assert paths == ["src/styles.css"]
    finally:
        orch.stop()


def test_native_bundler_multifile_graph_sourcemap_and_quickjs(tmp_path: Path) -> None:
    """Bundler.build resolves relative, re-export, tsconfig @/*, and node_modules imports with combined source maps."""
    bundler_mod = pytest.importorskip("vertebra.build._native")

    src_dir = tmp_path / "src"
    utils_dir = src_dir / "utils"
    pkg_dir = tmp_path / "node_modules" / "pkg-esm"
    test_dir = tmp_path / "tests"
    utils_dir.mkdir(parents=True)
    pkg_dir.mkdir(parents=True)
    test_dir.mkdir()

    (tmp_path / "tsconfig.json").write_text(
        encode_json({"compilerOptions": {"baseUrl": ".", "paths": {"@/*": ["src/*"]}}}),
        encoding="utf-8",
    )
    (src_dir / "leaf.ts").write_text("export const leafValue: string = 'leaf';\n", encoding="utf-8")
    (src_dir / "reexport.ts").write_text("export { leafValue } from './leaf';\n", encoding="utf-8")
    (utils_dir / "format.ts").write_text(
        "export function wrap(value: string): string { return `[${value}]`; }\n",
        encoding="utf-8",
    )
    (pkg_dir / "package.json").write_text(
        encode_json({"name": "pkg-esm", "type": "module", "exports": {".": "./index.js"}}),
        encoding="utf-8",
    )
    (pkg_dir / "index.js").write_text("export const pkgLabel = 'pkg-esm';\n", encoding="utf-8")
    entry_path = src_dir / "main.ts"
    entry_path.write_text(
        "import { leafValue } from './reexport';\n"
        "import { wrap } from '@/utils/format';\n"
        "import { pkgLabel } from 'pkg-esm';\n"
        "export const summary: string = wrap(`${leafValue}:${pkgLabel}`);\n",
        encoding="utf-8",
    )

    outdir = tmp_path / "dist"
    config = BundleConfig(
        entry=str(entry_path),
        outdir=str(outdir),
        minify=False,
        sourcemap=True,
        project_root=str(tmp_path),
        manifest=True,
    )
    result = Bundler(config).build()
    assert any(output.path == "main.js" for output in result.outputs)

    bundled_js = (outdir / "main.js").read_text(encoding="utf-8")
    assert "from './reexport'" not in bundled_js
    assert "from '@/utils/format'" not in bundled_js
    assert "from 'pkg-esm'" not in bundled_js
    assert "pkg-esm" in bundled_js

    source_map = decode_json((outdir / "main.js.map").read_text(encoding="utf-8"))
    sources = source_map["sources"]
    assert "src/leaf.ts" in sources
    assert "src/reexport.ts" in sources
    assert "src/utils/format.ts" in sources
    assert "node_modules/pkg-esm/index.js" in sources
    assert "src/main.ts" in sources

    js_test_file = test_dir / "bundle.test.js"
    js_test_file.write_text(
        "import { summary } from '../dist/main.js';\n"
        "describe('bundled graph', () => {\n"
        "  it('evaluates linked modules', () => {\n"
        "    expect(summary).toBe('[leaf:pkg-esm]');\n"
        "  });\n"
        "});\n",
        encoding="utf-8",
    )
    report = bundler_mod.run_js_tests([str(js_test_file)], str(tmp_path))
    assert report.ok is True
    assert report.passed == 1
    assert report.failed == 0


@pytest.mark.parametrize(
    ("specifier", "importer_name"),
    [
        ("./does-not-exist", "main.ts"),
        ("missing-pkg", "feature.ts"),
    ],
)
def test_native_bundler_missing_module_raises_with_context(
    tmp_path: Path,
    specifier: str,
    importer_name: str,
) -> None:
    """Bundler.build fails with RuntimeError naming both the missing specifier and importing file."""
    pytest.importorskip("vertebra.build._native")
    src_dir = tmp_path / "src"
    src_dir.mkdir()
    entry_path = src_dir / importer_name
    entry_path.write_text(
        f"import {{ missing }} from '{specifier}';\nexport const value = missing;\n",
        encoding="utf-8",
    )
    config = BundleConfig(
        entry=str(entry_path),
        outdir=str(tmp_path / "dist"),
        minify=False,
        sourcemap=False,
        project_root=str(tmp_path),
    )
    with pytest.raises(RuntimeError) as exc_info:
        Bundler(config).build()
    message = str(exc_info.value)
    assert specifier in message
    assert importer_name in message


@pytest.mark.parametrize("sdk_available", [True, False])
def test_native_build_orchestrator_writes_manifest_and_maps_sdk_aliases(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    sdk_available: bool,
) -> None:
    """BuildOrchestrator.build() passes project_root, aliases, and manifest=True while guarding None wheel sync."""
    import vertebra.build._native as bundler_mod

    fe_root = tmp_path / "frontend"
    src_dir = fe_root / "src"
    src_dir.mkdir(parents=True)
    (src_dir / "helper.ts").write_text("export const prefix: string = 'app';\n", encoding="utf-8")
    if sdk_available:
        (src_dir / "main.ts").write_text(
            "import { prefix } from './helper';\n"
            "import { DEFAULT_CSRF_COOKIE_NAME } from '@vertebra/client/csrf';\n"
            "export const label: string = `${prefix}:${DEFAULT_CSRF_COOKIE_NAME}`;\n",
            encoding="utf-8",
        )
    else:
        monkeypatch.setattr(ImportMapGenerator, "sync_wheel_client", staticmethod(lambda _output_dir: None))
        (src_dir / "main.ts").write_text(
            "import { prefix } from './helper';\nexport const label: string = `${prefix}:local`;\n",
            encoding="utf-8",
        )

    captured_configs: list[BundleConfig] = []
    orig_bundler = bundler_mod.Bundler

    class _CapturingBundler:
        def __init__(self, config: BundleConfig, *, dev_config: Any = None) -> None:
            captured_configs.append(config)
            self._inner = orig_bundler(config, dev_config=dev_config)

        def __getattr__(self, name: str) -> Any:
            return getattr(self._inner, name)

    monkeypatch.setattr(bundler_mod, "Bundler", _CapturingBundler)

    config = BuildConfig(frontend_root="frontend", entry="src/main.ts", outdir="dist", bundler="native")
    orch = BuildOrchestrator(tmp_path, config)
    assert orch.build() is True

    assert len(captured_configs) == 1
    bundle_cfg = captured_configs[0]
    assert bundle_cfg.project_root == str(fe_root.resolve())
    assert bundle_cfg.manifest is True
    if sdk_available:
        assert "@vertebra/client" in bundle_cfg.aliases
        assert "@vertebra/client/csrf" in bundle_cfg.aliases
        assert Path(bundle_cfg.aliases["@vertebra/client"]).is_file()
        assert Path(bundle_cfg.aliases["@vertebra/client/csrf"]).is_file()
        assert "vtb_csrf" in (tmp_path / "dist" / "main.js").read_text(encoding="utf-8")
    else:
        assert bundle_cfg.aliases == {}

    manifest = AssetManifest.from_file(tmp_path / "dist")
    assert "src/main.ts" in manifest.entries
    entry = manifest.entries["src/main.ts"]
    assert entry.file == "main.js"
    assert entry.is_entry is True
    assert entry.integrity is not None
    assert entry.integrity.startswith("sha256-")


def test_codegen_reload_parity_explicit_overrides_and_invalid_config_recovery(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Initial and subprocess reload honor pyproject.toml edits, explicit overrides, and preserve output on invalid config."""
    monkeypatch.syspath_prepend(str(tmp_path))
    (tmp_path / "sample_app.py").write_text(
        textwrap.dedent(
            """\
            from vertebra.framework.app import Vertebra

            app = Vertebra()

            @app.get("/api/orders")
            def list_orders() -> list[str]:
                return []

            @app.get("/internal/debug")
            def debug_info() -> str:
                return "debug"
            """
        ),
        encoding="utf-8",
    )
    pyproject = tmp_path / "pyproject.toml"
    pyproject.write_text(
        textwrap.dedent(
            """\
            [tool.vertebra]
            codegen = true
            app = "sample_app:app"
            codegen_output = "gen_v1"
            codegen_targets = ["openapi", "protobuf"]
            codegen_only_routes = ["/api/*"]
            codegen_openapi_title = "Orders V1"
            codegen_protobuf_service = "OrdersV1"
            """
        ),
        encoding="utf-8",
    )

    orch = BuildOrchestrator(tmp_path)
    out_v1 = orch.codegen_only()
    assert out_v1 == tmp_path / "gen_v1"
    openapi_v1 = decode_json((out_v1 / "openapi.json").read_text(encoding="utf-8"))
    assert openapi_v1["info"]["title"] == "Orders V1"
    assert list(openapi_v1["paths"]) == ["/api/orders"]
    assert "service OrdersV1 {" in (out_v1 / "service.proto").read_text(encoding="utf-8")

    override_out = tmp_path / "override_gen"
    orch.codegen_only(output_dir=override_out, targets=("valibot",))
    assert (override_out / "schemas.valibot.ts").is_file()
    assert not (override_out / "openapi.json").exists()
    assert "debug_info" not in (override_out / "schemas.valibot.ts").read_text(encoding="utf-8")

    pyproject.write_text(
        textwrap.dedent(
            """\
            [tool.vertebra]
            codegen = true
            app = "sample_app:app"
            codegen_output = "gen_v2"
            codegen_targets = ["openapi", "protobuf"]
            codegen_only_routes = ["/api/*"]
            codegen_openapi_title = "Orders V2"
            codegen_protobuf_service = "OrdersV2"
            """
        ),
        encoding="utf-8",
    )
    assert orch._run_codegen_subprocess() is True
    out_v2 = tmp_path / "gen_v2"
    openapi_v2 = decode_json((out_v2 / "openapi.json").read_text(encoding="utf-8"))
    assert openapi_v2["info"]["title"] == "Orders V2"
    assert list(openapi_v2["paths"]) == ["/api/orders"]
    assert "service OrdersV2 {" in (out_v2 / "service.proto").read_text(encoding="utf-8")

    before_invalid = (out_v2 / "openapi.json").read_text(encoding="utf-8")
    pyproject.write_text(
        textwrap.dedent(
            """\
            [tool.vertebra]
            codegen = true
            app = "sample_app:app"
            codegen_output = "gen_v2"
            codegen_openapi_title = "   "
            """
        ),
        encoding="utf-8",
    )
    assert orch._run_codegen_subprocess() is False
    assert (out_v2 / "openapi.json").read_text(encoding="utf-8") == before_invalid

    pyproject.write_text(
        textwrap.dedent(
            """\
            [tool.vertebra]
            codegen = true
            app = "sample_app:app"
            codegen_output = "gen_v2"
            codegen_targets = ["openapi"]
            codegen_openapi_title = "Recovered V3"
            """
        ),
        encoding="utf-8",
    )
    assert orch._run_codegen_subprocess() is True
    openapi_v3 = decode_json((out_v2 / "openapi.json").read_text(encoding="utf-8"))
    assert openapi_v3["info"]["title"] == "Recovered V3"


def test_codegen_reload_without_pyproject_uses_serialized_snapshot(tmp_path: Path) -> None:
    """Projects without pyproject.toml pass a serialized codegen snapshot to the reload child."""
    (tmp_path / "snap_app.py").write_text(
        textwrap.dedent(
            """\
            from vertebra.framework.app import Vertebra

            app = Vertebra()

            @app.get("/ping")
            def ping() -> str:
                return "pong"
            """
        ),
        encoding="utf-8",
    )
    cfg = BuildConfig(
        codegen=True,
        app="snap_app:app",
        codegen_output="snap_out",
        codegen_targets=("openapi",),
        codegen_openapi_title="Snapshot API",
    )
    orch = BuildOrchestrator(tmp_path, cfg)
    assert orch._run_codegen_subprocess() is True
    doc = decode_json((tmp_path / "snap_out" / "openapi.json").read_text(encoding="utf-8"))
    assert doc["info"]["title"] == "Snapshot API"


def test_frozen_bundler_concurrent_access_and_mutable_config_setters(tmp_path: Path) -> None:
    """Frozen Bundler allows concurrent build/transform/dev calls without BorrowMutError while config DTOs remain mutable."""
    native = pytest.importorskip("vertebra.build._native")

    src_dir = tmp_path / "src"
    src_dir.mkdir()
    entry_path = src_dir / "main.ts"
    entry_path.write_text("export const answer: number = 42;\n", encoding="utf-8")

    entry_spec = native.BundleEntrySpec(str(entry_path))
    entry_spec.hash = True
    entry_spec.output_name = "app.js"
    assert entry_spec.hash is True
    assert entry_spec.output_name == "app.js"

    bundle_cfg = native.BundleConfig(entry=str(entry_path), outdir=str(tmp_path / "dist-0"), minify=False)
    bundle_cfg.minify = True
    bundle_cfg.manifest = True
    assert bundle_cfg.minify is True
    assert bundle_cfg.manifest is True

    dev_cfg = native.BundleDevConfig(entry=str(entry_path), watch_dirs=[str(src_dir)])
    dev_cfg.hmr_port = 5199
    dev_cfg.debounce_ms = 50
    assert dev_cfg.hmr_port == 5199
    assert dev_cfg.debounce_ms == 50

    npm_cfg = native.NpmInstallConfig(str(tmp_path), {"preact": "^10.0.0"})
    npm_cfg.offline = True
    npm_cfg.frozen = True
    assert npm_cfg.offline is True
    assert npm_cfg.frozen is True

    ssr_bundle = tmp_path / "ssr.js"
    ssr_bundle.write_text(
        'globalThis.__ssr_render = (c, p) => ({ head: [], body: c + ":" + (p.id ?? 0) });\n',
        encoding="utf-8",
    )
    ssr_pool = native.SSRPool(str(ssr_bundle), pool_size=2)
    bundler = native.Bundler(bundle_cfg, dev_config=dev_cfg)

    thread_count = 6
    barrier = threading.Barrier(thread_count)

    def _worker(idx: int) -> None:
        barrier.wait()
        transformed = bundler.transform_file(f"mod_{idx}.ts", f"export const v{idx}: number = {idx};\n")
        assert f"v{idx}" in transformed
        per_thread_cfg = native.BundleConfig(
            entry=str(entry_path),
            outdir=str(tmp_path / f"dist-{idx}"),
            minify=False,
        )
        res = bundler.build(per_thread_cfg)
        assert res.outputs
        rendered = ssr_pool.render("Page", f'{{"id": {idx}}}')
        assert rendered.body == f"Page:{idx}"
        if idx == 0:
            bundler.start_dev()
            assert bundler.is_dev_mode() is True
            assert bundler.hmr_url() == "ws://localhost:5199/hmr"
            bundler.poll_events(1)
            bundler.stop_dev()
            assert bundler.is_dev_mode() is False
        else:
            bundler.poll_events(1)
            _ = bundler.is_dev_mode()

    try:
        with ThreadPoolExecutor(max_workers=thread_count) as executor:
            futures = [executor.submit(_worker, i) for i in range(thread_count)]
            for future in futures:
                future.result()
    finally:
        bundler.stop_dev()
        ssr_pool.shutdown()


def test_orchestrator_build_codegen_vite_and_native_branches(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Exercise BuildOrchestrator production, static, Vite fallback, codegen, and dev watch paths."""
    project = tmp_path / "project"
    (project / "src").mkdir(parents=True)
    entry = project / "src/main.ts"
    entry.write_text("export {};", encoding="utf-8")

    no_fe_orch = BuildOrchestrator(project, BuildConfig(entries=(), codegen=False))
    assert no_fe_orch.build() is False
    assert no_fe_orch.dev_proxy_url is None
    assert no_fe_orch.is_watching is False

    cfg = BuildConfig(
        entry_configs=(BuildEntryConfig(src="src/main.ts", target="browser"),),
        codegen=True,
        app="myapp:app",
        bundler="native",
        js=JsConfig(dependencies=("alpinejs@3.14.0",)),
    )
    snapshot = _codegen_config_snapshot(cfg)
    assert isinstance(snapshot["codegen_targets"], list)

    orch = BuildOrchestrator(project, cfg, hmr_base_url="http://127.0.0.1:8000")
    assert orch._normalize_css_hmr_path("src/a.css", project) == "src/a.css"
    assert orch._normalize_css_hmr_path(str(project / "src/a.css"), project) == "src/a.css"
    assert orch._normalize_css_hmr_path(str(tmp_path / "external.css"), project) == "external.css"

    vite_exports = orch.export_litestar_artifacts(
        SimpleNamespace(
            plugins=SimpleNamespace(plugins=[SimpleNamespace(export_vite_metadata=lambda: {"entry": "a.js"})]),
            state={"asyncapi": SimpleNamespace(export_asyncapi_schema=lambda: {"asyncapi": "3.0.0"})},
        ),
        output_dir=tmp_path / "artifacts",
    )
    assert set(vite_exports) == {"vite", "asyncapi"}
    assert (tmp_path / "artifacts/litestar-vite.json").is_file()
    assert (tmp_path / "artifacts/asyncapi.json").is_file()

    assert BuildOrchestrator(project, BuildConfig(dev_port=5199))._resolve_dev_port() == 5199
    auto_port = orch._resolve_dev_port()
    assert 5173 <= auto_port < 5200
    with pytest.raises(RuntimeError, match="No available port"):
        BuildOrchestrator._find_available_port(start=5199, end=5199)

    vite_build_calls: list[Path] = []
    monkeypatch.setattr(orch_mod, "run_vite_build", vite_build_calls.append)
    monkeypatch.setattr(orch_mod, "ensure_module", lambda *_a, **_kw: (_ for _ in ()).throw(ImportError("no native")))
    monkeypatch.setattr(ImportMapGenerator, "write", staticmethod(lambda *_a, **_kw: None))
    monkeypatch.setattr(ImportMapGenerator, "sync_wheel_client", staticmethod(lambda *_a, **_kw: None))
    monkeypatch.setattr(orch, "_run_codegen", lambda **_kw: None)

    assert orch.build() is True
    assert vite_build_calls == [project.resolve()]

    (project / "vertebra-js.lock").write_text("{}", encoding="utf-8")
    install_calls: list[tuple[Path, bool, bool]] = []
    monkeypatch.setattr(
        orch_mod,
        "install_js_dependencies",
        lambda p, *, frozen, offline: install_calls.append((p, frozen, offline)),
    )
    orch._resolve_js_deps()
    assert install_calls == [(project.resolve(), True, True)]

    monkeypatch.setattr(
        subprocess,
        "run",
        lambda *_a, **_kw: subprocess.CompletedProcess([], 0, stdout="", stderr=""),
    )
    assert orch._run_codegen_subprocess() is True

    monkeypatch.setattr(
        subprocess,
        "run",
        lambda *_a, **_kw: subprocess.CompletedProcess([], 1, stdout="", stderr="syntax error"),
    )
    assert orch._run_codegen_subprocess() is False

    monkeypatch.setattr(
        subprocess,
        "run",
        lambda *_a, **_kw: (_ for _ in ()).throw(subprocess.TimeoutExpired("python", 30)),
    )
    assert orch._run_codegen_subprocess() is False

    events_notified: list[tuple[str, str]] = []
    done_event = threading.Event()

    class _FakeBundler:
        def is_dev_mode(self) -> bool:
            return True

        def __init__(self, _cfg: Any, dev_config: Any = None) -> None:
            self.dev_config = dev_config
            self.stopped = False
            self._polls = 0

        def build(self) -> Any:
            return SimpleNamespace(outputs=["app.js"], duration_ms=5)

        def start_dev(self) -> None:
            return None

        def poll_events(self, _timeout: int) -> list[str]:
            self._polls += 1
            if self._polls == 1:
                return [str(project / "src/style.css")]
            if self._polls == 2:
                return [str(project / "src/main.ts")]
            if self._polls == 3:
                raise RuntimeError("transient poll error")
            done_event.set()
            orch._stop_event.wait(timeout=2.0)
            return []

        def stop_dev(self) -> None:
            self.stopped = True

    fake_native = SimpleNamespace(
        BundleEntrySpec=SimpleNamespace,
        BundleConfig=SimpleNamespace,
        BundleDevConfig=lambda **kw: SimpleNamespace(extensions=["ts", "js"], **kw),
        Bundler=_FakeBundler,
    )

    class _FakeNotifier:
        def __init__(self, _base: str) -> None:
            pass

        def notify_css_update(self, path: str) -> None:
            events_notified.append(("css", path))

        def notify_reload(self, *, reason: str) -> None:
            events_notified.append(("reload", reason))

        def notify_types_update(self) -> None:
            events_notified.append(("types", ""))

    monkeypatch.setattr(orch_mod, "ensure_module", lambda *_a, **_kw: fake_native)
    monkeypatch.setattr(orch_mod, "HmrNotifier", _FakeNotifier)
    orch._run_native(dev=True)
    try:
        assert done_event.wait(timeout=2.0)
    finally:
        orch.stop()
    assert ("css", "src/style.css") in events_notified
    assert ("reload", "src/main.ts") in events_notified

    monkeypatch.setattr(orch_mod, "export_static_spa", lambda proj, *_a, **_kw: proj / "dist")
    assert orch.build_static() == project.resolve() / "dist"

    class _FakeViteServer:
        def __init__(self, _root: Path, port: int, *, base: str | None = None) -> None:
            del base
            self.proxy_url = f"http://127.0.0.1:{port}"
            self.started = False
            self.stopped = False

        def start(self) -> None:
            self.started = True

        def stop(self) -> None:
            self.stopped = True

    monkeypatch.setattr(orch_mod, "DevServerProcess", _FakeViteServer)
    vite_orch = BuildOrchestrator(
        project,
        BuildConfig(entry_configs=(BuildEntryConfig(src="src/main.ts", target="browser"),), bundler="vite"),
    )
    vite_orch._run_vite(dev=True)
    assert vite_orch.dev_proxy_url == "http://127.0.0.1:5173"
    vite_orch.stop()

    no_app_orch = BuildOrchestrator(project, BuildConfig(codegen=True, app=""))
    no_app_orch._run_codegen()

    emitted_routes: list[Any] = []

    class _FakeCodegenPlugin:
        def __init__(self, _cfg: Any) -> None:
            pass

        def emit_all(self, routes: Any, *, app: Any = None) -> None:
            del app
            emitted_routes.extend(routes)

    monkeypatch.setattr(orch_mod, "import_app", lambda _path: SimpleNamespace(plugins=None, state=None))
    monkeypatch.setattr(orch_mod, "RouteCollector", lambda: SimpleNamespace(collect=lambda _app: ["r1"]))
    monkeypatch.setattr(orch_mod, "CodegenPlugin", _FakeCodegenPlugin)
    cg_out = BuildOrchestrator(project, BuildConfig(codegen=True, app="pkg:app")).codegen_only(
        output_dir=tmp_path / "cg_out"
    )
    assert cg_out == tmp_path / "cg_out"
    assert emitted_routes == ["r1"]

    monkeypatch.setattr(orch_mod, "import_app", lambda _path: (_ for _ in ()).throw(RuntimeError("bad app")))
    with pytest.raises(RuntimeError, match="bad app"):
        BuildOrchestrator(project, BuildConfig(codegen=True, app="pkg:bad"))._run_codegen()

    captured_cb: list[Any] = []

    class _FakeCodegenWatcher:
        def __init__(self, _dir: Path, cb: Any) -> None:
            captured_cb.append(cb)
            self.is_running = True

        def start(self) -> None:
            return None

        def stop(self) -> None:
            self.is_running = False

    monkeypatch.setattr(orch_mod, "CodegenWatcher", _FakeCodegenWatcher)
    dev_orch = BuildOrchestrator(
        project,
        BuildConfig(entries=(), codegen=True, app="pkg:app"),
        hmr_base_url="http://127.0.0.1:8000",
    )
    monkeypatch.setattr(dev_orch, "_run_codegen", lambda **_kw: None)
    monkeypatch.setattr(dev_orch, "_run_codegen_subprocess", lambda **_kw: True)
    dev_orch.dev(watch_codegen=True)
    assert bool(dev_orch.is_watching)
    captured_cb[0]()
    assert ("types", "") in events_notified
    dev_orch.stop()

    assert isinstance(BuildOrchestrator._render_routes_ts([]), str)
