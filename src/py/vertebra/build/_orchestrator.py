"""Build orchestrator for Vertebra frontend integration.

Defaults to the native bundler (Rolldown via vertebra.build._native) and
runs Vite when the native extension is unavailable.
"""

import atexit
import contextlib
import logging
import os
import socket
import subprocess
import sys
import threading
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from vertebra.build._vite import DevServerProcess, run_vite_build
from vertebra.build.codegen.metadata import RouteCollector, RouteMetadata
from vertebra.build.codegen.plugin import CodegenConfig, CodegenPlugin
from vertebra.build.codegen.typescript import render_routes_ts
from vertebra.build.codegen.watch import CodegenWatcher, HmrNotifier
from vertebra.build.config import BuildConfig
from vertebra.build.import_map import ImportMapGenerator, load_client_subpaths
from vertebra.build.npm import install_js_dependencies
from vertebra.build.spa import export_static_spa
from vertebra.utils.module_loader import ensure_module, import_app
from vertebra.utils.serializers import encode_json, format_json

__all__ = ("BuildOrchestrator",)

logger = logging.getLogger("vertebra.build")


_CODEGEN_SUBPROCESS_SCRIPT = """
import json
import os
import sys
from pathlib import Path
from vertebra.build import BuildConfig, BuildOrchestrator

payload = json.loads(sys.argv[1])
project = Path(payload["project"])
pyproject = project / "pyproject.toml"
if pyproject.is_file():
    config = BuildConfig.load(pyproject)
else:
    snapshot = dict(payload.get("snapshot") or {})
    for tuple_key in ("codegen_targets", "codegen_only_routes", "codegen_exclude_routes"):
        if tuple_key in snapshot and snapshot[tuple_key] is not None:
            snapshot[tuple_key] = tuple(snapshot[tuple_key])
    config = BuildConfig(codegen=True, **snapshot)
app_path = payload.get("explicit_app") or config.app or payload.get("fallback_app") or None
output_dir = Path(payload["output_dir"]) if payload.get("output_dir") else None
raw_targets = payload.get("targets")
targets = tuple(raw_targets) if raw_targets is not None else None
sys.dont_write_bytecode = True
sys.pycache_prefix = os.devnull
BuildOrchestrator(project, config, app_path=app_path).codegen_only(output_dir=output_dir, targets=targets)
"""

_CODEGEN_SNAPSHOT_FIELDS: tuple[str, ...] = (
    "app",
    "codegen_output",
    "codegen_targets",
    "codegen_enable_typescript",
    "codegen_enable_routes",
    "codegen_enable_manifest",
    "codegen_enable_procedures",
    "codegen_enable_inertia_types",
    "codegen_enable_asyncapi",
    "codegen_enable_channels",
    "codegen_enable_zod",
    "codegen_enable_valibot",
    "codegen_enable_openapi",
    "codegen_enable_protobuf",
    "codegen_only_routes",
    "codegen_exclude_routes",
    "codegen_openapi_title",
    "codegen_openapi_version",
    "codegen_protobuf_package",
    "codegen_protobuf_service",
    "codegen_csrf_cookie_name",
    "codegen_csrf_header_name",
)


def _codegen_config_snapshot(config: BuildConfig) -> dict[str, Any]:
    """Serialize BuildConfig codegen fields into a JSON-compatible dictionary."""
    snapshot: dict[str, Any] = {}
    for field in _CODEGEN_SNAPSHOT_FIELDS:
        value = getattr(config, field)
        snapshot[field] = list(value) if isinstance(value, tuple) else value
    return snapshot


class BuildOrchestrator:
    """Orchestrate frontend builds native-first, then Vite."""

    def __init__(
        self,
        project_dir: Path,
        config: BuildConfig | None = None,
        *,
        app_path: str | None = None,
        hmr_base_url: str | None = None,
        frontend_prefix: str | None = None,
    ) -> None:
        self.project_dir = project_dir.resolve()
        self.config = config or BuildConfig.load(self.project_dir)
        self._explicit_app_path = app_path
        self._app_path = app_path or self.config.app
        self._hmr_base_url = hmr_base_url
        self._frontend_base = frontend_prefix.rstrip("/") + "/" if frontend_prefix is not None else None
        self._dev_port: int | None = None
        self._vite_server: DevServerProcess | None = None
        self._native_bundler: Any = None
        self._dev_sdk_client: Path | None = None
        self._dev_watch_thread: threading.Thread | None = None
        self._stop_event = threading.Event()
        self._codegen_watcher: CodegenWatcher | None = None

    @property
    def is_watching(self) -> bool:
        """Return True while code generation or the native bundler watches for changes."""
        if self._codegen_watcher is not None and self._codegen_watcher.is_running:
            return True
        return (
            self._native_bundler is not None
            and getattr(self._native_bundler, "is_dev_mode", False)
            and self._dev_watch_thread is not None
            and self._dev_watch_thread.is_alive()
        )

    @property
    def dev_proxy_url(self) -> str | None:
        """Return the upstream selected after Vite is ready."""
        return self._vite_server.proxy_url if self._vite_server is not None else None

    def stop(self) -> None:
        """Stop background dev watchers, dev threads, and Vite server processes."""
        self._stop_event.set()
        atexit.unregister(self.stop)
        if self._codegen_watcher is not None:
            self._codegen_watcher.stop()
            self._codegen_watcher = None
        if self._dev_watch_thread is not None and self._dev_watch_thread.is_alive():
            self._dev_watch_thread.join(timeout=1.0)
            self._dev_watch_thread = None
        if self._native_bundler is not None:
            with contextlib.suppress(Exception):
                self._native_bundler.stop_dev()
            self._native_bundler = None
        if self._vite_server is not None:
            with contextlib.suppress(Exception):
                self._vite_server.stop()
            self._vite_server = None

    def build(self) -> bool:
        """Run a production build, returning True if a frontend entry was built."""
        if not self.config.has_frontend:
            return False
        if self.config.codegen:
            self._run_codegen()
        if self.config.js.dependencies or self.config.js.dev_dependencies:
            self._resolve_js_deps()
        self._run_bundler(dev=False)
        return True

    def build_static(
        self,
        *,
        entry: str | None = None,
        api_base_url: str | None = None,
        asset_base_url: str | None = None,
    ) -> Path:
        """Build a browser module graph and publish a portable static SPA."""
        if self.config.codegen:
            self._run_codegen()
        return export_static_spa(
            self.project_dir,
            self.config,
            entry=entry,
            api_base_url=api_base_url,
            asset_base_url=asset_base_url,
        )

    def dev(self, *, watch_codegen: bool = True) -> None:
        """Build configured assets and watch for source changes until stopped."""
        if self.config.has_frontend:
            self._dev_port = self._resolve_dev_port()
        if self.config.codegen:
            self._run_codegen()
        if self.config.has_frontend:
            if self.config.js.dependencies or self.config.js.dev_dependencies:
                self._resolve_js_deps()
            self._run_bundler(dev=True)
        if self.config.codegen and watch_codegen and self._app_path and not self._stop_event.is_set():
            notifier = HmrNotifier(self._hmr_base_url) if self._hmr_base_url else None

            def on_python_change() -> None:
                if self._run_codegen_subprocess() and notifier is not None and not self._stop_event.is_set():
                    notifier.notify_types_update()

            self._codegen_watcher = CodegenWatcher(self.project_dir, on_python_change)
            self._codegen_watcher.start()
            atexit.register(self.stop)

    def _run_codegen_subprocess(
        self,
        *,
        output_dir: Path | None = None,
        targets: Sequence[str] | None = None,
    ) -> bool:
        """Reload the app from source even for same-size edits within one timestamp tick."""
        project = str(self.project_dir)
        env = os.environ.copy()
        env["PYTHONPATH"] = os.pathsep.join(filter(None, (project, env.get("PYTHONPATH"))))
        payload: dict[str, Any] = {
            "project": project,
            "explicit_app": self._explicit_app_path,
            "fallback_app": self._app_path or "",
            "output_dir": str(output_dir) if output_dir is not None else None,
            "targets": list(targets) if targets is not None else None,
        }
        if not (self.project_dir / "pyproject.toml").is_file():
            payload["snapshot"] = _codegen_config_snapshot(self.config)
        command = [
            sys.executable,
            "-c",
            _CODEGEN_SUBPROCESS_SCRIPT,
            encode_json(payload),
        ]
        try:
            result = subprocess.run(
                command, cwd=project, env=env, capture_output=True, text=True, check=False, timeout=30
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            logger.warning("Code generation failed: %s", exc)
            return False
        if result.returncode:
            logger.warning("Code generation failed: %s", result.stderr.strip())
            return False
        return True

    def _normalize_css_hmr_path(self, raw_path: str, frontend_root: Path) -> str:
        path = Path(raw_path)
        if not path.is_absolute():
            return path.as_posix()
        resolved = path.resolve()
        for root in (frontend_root, self.project_dir):
            if resolved.is_relative_to(root):
                return resolved.relative_to(root).as_posix()
        return path.name

    def codegen_only(
        self,
        *,
        output_dir: Path | None = None,
        targets: Sequence[str] | None = None,
    ) -> Path:
        """Run only type codegen and return the output directory."""
        codegen_cfg = CodegenConfig.from_build(
            self.config,
            project_dir=self.project_dir,
            output_dir=output_dir,
            targets=targets,
        )
        out = codegen_cfg.output_dir
        out.mkdir(parents=True, exist_ok=True)
        self._run_codegen(output_dir=output_dir, targets=targets)
        return out

    def export_litestar_artifacts(
        self,
        app: Any,
        *,
        output_dir: Path | None = None,
    ) -> dict[str, Path]:
        """Auto-export litestar-vite and litestar-asyncapi artifacts when present on app."""
        out = output_dir or (self.project_dir / self.config.codegen_output)
        out.mkdir(parents=True, exist_ok=True)
        exported: dict[str, Path] = {}

        candidates: list[Any] = []
        plugins = getattr(app, "plugins", None)
        if plugins is not None:
            raw_list = getattr(plugins, "plugins", plugins)
            if isinstance(raw_list, (list, tuple, set)):
                candidates.extend(raw_list)
        state = getattr(app, "state", None)
        if isinstance(state, dict) or (state is not None and hasattr(state, "values")):
            candidates.extend(state.values())

        for item in candidates:
            vite_fn = getattr(item, "export_vite_metadata", None)
            if callable(vite_fn) and "vite" not in exported:
                vite_path = out / "litestar-vite.json"
                vite_path.write_text(format_json(vite_fn(), indent=2), encoding="utf-8")
                exported["vite"] = vite_path

            asyncapi_fn = getattr(item, "export_asyncapi_schema", None)
            if callable(asyncapi_fn) and "asyncapi" not in exported:
                asyncapi_path = out / "asyncapi.json"
                asyncapi_path.write_text(format_json(asyncapi_fn(), indent=2), encoding="utf-8")
                exported["asyncapi"] = asyncapi_path

        return exported

    @staticmethod
    def _find_available_port(start: int = 5173, end: int = 5200) -> int:
        for port in range(start, end):
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                try:
                    sock.bind(("127.0.0.1", port))
                except OSError:
                    continue
                else:
                    return port
        msg = f"No available port in range {start}-{end}"
        raise RuntimeError(msg)

    def _resolve_dev_port(self) -> int:
        if self.config.dev_port is not None:
            return self.config.dev_port
        port = self._find_available_port()
        logger.info("Auto-selected dev port: %d", port)
        return port

    def _run_bundler(self, *, dev: bool) -> None:
        if not self.config.has_frontend:
            return
        if self.config.bundler == "native":
            try:
                self._run_native(dev=dev)
            except ImportError:
                logger.warning("Native bundler unavailable, falling back to Vite")
                self._run_vite(dev=dev)
        else:
            self._run_vite(dev=dev)

    def _run_native(self, *, dev: bool) -> None:
        bundler_mod = ensure_module("vertebra.build._native", package="vertebra-core[bundler]", extra="bundler")
        resolved_entries = self.config.resolved_entries
        if not resolved_entries:
            return
        frontend_root = self.config.resolve_frontend_root(self.project_dir)
        resolved_entry_paths = [
            self.config.resolve_frontend_path(self.project_dir, item.src, field_name="entry src")
            for item in resolved_entries
        ]
        primary_entry = str(resolved_entry_paths[0])
        entry_specs = [
            bundler_mod.BundleEntrySpec(
                entry=str(entry_path),
                target=item.target,
                output_name=item.output,
                hash=bool(item.hash) if item.hash is not None else False,
            )
            for item, entry_path in zip(resolved_entries, resolved_entry_paths, strict=True)
        ]
        aliases: dict[str, str] = {}
        if self._frontend_base is None and not (frontend_root / "node_modules" / "@vertebra" / "client").is_dir():
            sdk_dir = ImportMapGenerator.sync_wheel_client(self.project_dir / ".vertebra")
            if sdk_dir is not None:
                for subpath, file, _ in load_client_subpaths(sdk_dir / "package.json"):
                    target = sdk_dir / file.removeprefix("./")
                    if target.is_file():
                        specifier = "@vertebra/client" + ("" if subpath == "." else subpath.removeprefix("."))
                        aliases[specifier] = str(target)
        bundle_config = bundler_mod.BundleConfig(
            entry=primary_entry,
            outdir=str(self.project_dir / self.config.outdir),
            minify=True,
            sourcemap=True,
            entries=entry_specs,
            project_root=str(frontend_root),
            aliases=aliases,
            manifest=True,
        )
        dev_config = None
        if dev:
            roots: set[Path] = {
                frontend_root / "src",
                *(entry_path.parent for entry_path in resolved_entry_paths),
            }
            if self.config.html_template is not None:
                template_path = self.config.resolve_frontend_path(
                    self.project_dir,
                    self.config.html_template,
                    field_name="html_template",
                )
                roots.add(template_path.parent)
            if self._frontend_base is not None:
                roots.add(frontend_root / "public")
            watch_dirs = sorted(str(directory) for directory in roots if directory.is_dir())
            if not watch_dirs:
                watch_dirs = [str(frontend_root / "src")]
            dev_config = bundler_mod.BundleDevConfig(
                entry=primary_entry,
                watch_dirs=watch_dirs,
                hmr_port=self._dev_port or 5173,
            )
            if self._frontend_base is not None:
                dev_config.extensions = [
                    *dev_config.extensions,
                    "wasm",
                    "html",
                    "css",
                    "json",
                    "svg",
                    "png",
                    "jpg",
                    "webp",
                ]
            elif "css" not in dev_config.extensions:
                dev_config.extensions = [*dev_config.extensions, "css"]
        bundler = bundler_mod.Bundler(bundle_config, dev_config=dev_config)
        if dev and self._frontend_base is not None:
            self._dev_sdk_client = ImportMapGenerator.sync_wheel_client(self.project_dir / ".vertebra" / "dev-sdk")

        def build() -> None:
            if dev and self._frontend_base is not None:
                export_static_spa(
                    self.project_dir,
                    self.config,
                    asset_base_url=self._frontend_base,
                    development=True,
                    sdk_client=self._dev_sdk_client,
                )
            else:
                result = bundler.build()
                logger.info("Build: %d files in %dms", len(result.outputs), result.duration_ms)

        build()

        if dev:
            self._stop_event.clear()
            self._native_bundler = bundler
            bundler.start_dev()
            atexit.register(self.stop)

            notifier = HmrNotifier(self._hmr_base_url) if self._hmr_base_url else None

            def _dev_loop() -> None:
                while not self._stop_event.is_set():
                    try:
                        changed = bundler.poll_events(200)
                    except Exception:
                        if self._stop_event.is_set():
                            break
                        logger.warning("Native bundler poll error", exc_info=True)
                        continue
                    if not changed:
                        continue
                    try:
                        build()
                        if notifier is not None:
                            if self._frontend_base is None and all(path.lower().endswith(".css") for path in changed):
                                for path in changed:
                                    notifier.notify_css_update(self._normalize_css_hmr_path(path, frontend_root))
                            else:
                                notifier.notify_reload(reason=self._normalize_css_hmr_path(changed[0], frontend_root))
                    except Exception:
                        logger.exception("Rebuild on file change failed")

            self._dev_watch_thread = threading.Thread(
                target=_dev_loop,
                name="vertebra-bundler-dev-watch",
                daemon=True,
            )
            self._dev_watch_thread.start()

    def _run_vite(self, *, dev: bool) -> None:
        frontend_root = self.config.resolve_frontend_root(self.project_dir)
        if dev:
            self._vite_server = DevServerProcess(frontend_root, self._dev_port or 5173, base=self._frontend_base)
            self._vite_server.start()
            if self._frontend_base is None:
                os.environ["VERTEBRA_VITE_PROXY"] = self._vite_server.proxy_url
            atexit.register(self.stop)
        else:
            run_vite_build(frontend_root)

    def _resolve_js_deps(self) -> None:
        frontend_root = self.config.resolve_frontend_root(self.project_dir)
        lockfile = frontend_root / "vertebra-js.lock"
        if lockfile.is_file() and not (frontend_root / "node_modules").is_dir():
            install_js_dependencies(self.project_dir, frozen=True, offline=True)
            return
        vertebra_dir = self.project_dir / ".vertebra"
        ImportMapGenerator.write(self.config.js, vertebra_dir, include_client=True)
        ImportMapGenerator.sync_wheel_client(vertebra_dir)

    def _run_codegen(
        self,
        *,
        output_dir: Path | None = None,
        targets: Sequence[str] | None = None,
    ) -> None:
        if not self._app_path:
            logger.warning("No app path configured for codegen")
            return

        codegen_cfg = CodegenConfig.from_build(
            self.config,
            project_dir=self.project_dir,
            output_dir=output_dir,
            targets=targets,
        )
        out = codegen_cfg.output_dir
        out.mkdir(parents=True, exist_ok=True)

        logger.info("Running type codegen -> %s", out)

        try:
            app = import_app(self._app_path)
            collector = RouteCollector()
            routes = collector.collect(app)

            CodegenPlugin(codegen_cfg).emit_all(routes, app=app)
            self.export_litestar_artifacts(app, output_dir=out)

            logger.info("Codegen complete: %d routes", len(routes))
        except Exception:
            logger.exception("Codegen failed")
            raise

    @staticmethod
    def _render_routes_ts(routes: Sequence[RouteMetadata]) -> str:
        """Render typed TypeScript HTTP and WebSocket route registries and wsUrl helper."""
        return render_routes_ts(routes)
