"""Build orchestrator for Vertebra frontend integration.

Defaults to the native bundler (Oxc via vertebra.build._native) and
runs Vite when the native extension is unavailable.
"""

import atexit
import collections
import contextlib
import logging
import os
import signal
import socket
import subprocess
import sys
import threading
import time
from collections.abc import Sequence
from pathlib import Path
from typing import IO, Any

from vertebra.build.codegen.metadata import RouteCollector, RouteMetadata
from vertebra.build.codegen.plugin import CodegenConfig, CodegenPlugin
from vertebra.build.codegen.typescript import render_routes_ts
from vertebra.build.codegen.watch import CodegenWatcher, HmrNotifier
from vertebra.build.config import BuildConfig
from vertebra.build.executor import PackageManager, build_node_path_env, build_vite_argv
from vertebra.build.import_map import ImportMapGenerator
from vertebra.build.npm import install_js_dependencies
from vertebra.build.spa import export_static_spa, sdk_aliases
from vertebra.utils.module_loader import ensure_module, import_app
from vertebra.utils.serializers import encode_json, format_json

__all__ = ("BuildOrchestrator", "DevServerProcess", "run_vite_build")

logger = logging.getLogger("vertebra.build")

_STARTUP_TIMEOUT = 30.0
_SHUTDOWN_TIMEOUT = 5.0
_EOF_GRACE_TIMEOUT = 1.0
_STDERR_RING_LIMIT = 100
_STDOUT_RING_LIMIT = 100


_CODEGEN_SUBPROCESS_SCRIPT = """
import os
import sys
from pathlib import Path
from vertebra.build import BuildConfig, BuildOrchestrator
from vertebra.utils.serializers import decode_json

payload = decode_json(sys.argv[1])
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
        self._vite_proxy_url_set: str | None = None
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
        is_dev_mode = getattr(self._native_bundler, "is_dev_mode", None)
        return (
            self._native_bundler is not None
            and callable(is_dev_mode)
            and bool(is_dev_mode())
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
        if self._vite_proxy_url_set is not None:
            if os.environ.get("VERTEBRA_VITE_PROXY") == self._vite_proxy_url_set:
                os.environ.pop("VERTEBRA_VITE_PROXY", None)
            self._vite_proxy_url_set = None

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
            aliases = sdk_aliases(ImportMapGenerator.sync_wheel_client(self.project_dir / ".vertebra"))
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
                self._vite_proxy_url_set = self._vite_server.proxy_url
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


class DevServerProcess:
    """Manage a Vite dev server subprocess lifecycle."""

    __slots__ = (
        "_base",
        "_manager",
        "_port",
        "_process",
        "_project_dir",
        "_stderr_ring",
        "_stderr_thread",
        "_stdout_ring",
        "_stdout_thread",
    )

    def __init__(
        self,
        project_dir: Path,
        port: int,
        *,
        base: str | None = None,
        manager: PackageManager | None = None,
    ) -> None:
        """Configure optional loopback binding, base prefix, and package manager for a Vite dev server."""
        self._project_dir = project_dir
        self._port = port
        self._base = base
        self._manager: PackageManager | None = manager
        self._process: subprocess.Popen[str] | None = None
        self._stderr_ring: collections.deque[str] = collections.deque(maxlen=_STDERR_RING_LIMIT)
        self._stderr_thread: threading.Thread | None = None
        self._stdout_ring: collections.deque[str] = collections.deque(maxlen=_STDOUT_RING_LIMIT)
        self._stdout_thread: threading.Thread | None = None

    @property
    def proxy_url(self) -> str:
        """URL to proxy requests to while the dev server is running."""
        return f"http://127.0.0.1:{self._port}"

    @property
    def is_running(self) -> bool:
        """Return ``True`` if the subprocess is still alive."""
        return self._process is not None and self._process.poll() is None

    @property
    def stderr_lines(self) -> tuple[str, ...]:
        """Return up to the last 100 stderr lines captured from the dev server process."""
        return tuple(self._stderr_ring)

    @property
    def stdout_lines(self) -> tuple[str, ...]:
        """Return up to the last 100 stdout lines captured from the dev server process."""
        return tuple(self._stdout_ring)

    def start(self) -> None:
        """Start the Vite dev server and block until it accepts connections."""
        if self._base is not None:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
                probe.bind(("127.0.0.1", self._port))
        argv = self._resolve_argv()
        env = build_node_path_env(self._project_dir, extra_env={"BROWSER": "none", "PORT": str(self._port)})
        self._stderr_ring.clear()
        self._stdout_ring.clear()

        self._process = subprocess.Popen(
            argv,
            cwd=self._project_dir,
            env=env,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE if self._base is None else None,
            stderr=subprocess.PIPE,
            text=True,
            start_new_session=True,
        )

        if self._process.stdout is not None:
            self._stdout_thread = threading.Thread(
                target=self._drain_stream,
                args=(self._process.stdout, self._stdout_ring),
                name="vertebra-vite-stdout",
                daemon=True,
            )
            self._stdout_thread.start()

        if self._process.stderr is not None:
            self._stderr_thread = threading.Thread(
                target=self._drain_stderr,
                args=(self._process.stderr,),
                name="vertebra-vite-stderr",
                daemon=True,
            )
            self._stderr_thread.start()

        if not self._wait_for_ready():
            self.stop()
            tail = "\n".join(self._stderr_ring)
            msg = f"Vite failed to start on port {self._port}"
            if tail:
                msg = f"{msg}\n{tail}"
            raise RuntimeError(msg)

        logger.info("Vite dev server ready on port %d", self._port)

    def stop(self) -> None:
        """Gracefully stop the Vite subprocess via stdin EOF, then SIGTERM and SIGKILL on timeout."""
        process = self._process
        self._process = None
        if process is None:
            self._join_drain_threads()
            return

        if process.poll() is None:
            logger.info("Stopping Vite (pid %d)", process.pid)
            self._close_stdin_eof(process)
            try:
                process.wait(timeout=_EOF_GRACE_TIMEOUT)
            except subprocess.TimeoutExpired:
                self._terminate_process_group(process)

        self._close_pipes(process)
        self._join_drain_threads()

    @staticmethod
    def _drain_stream(stream: IO[str], ring: collections.deque[str]) -> None:
        try:
            for line in stream:
                ring.append(line.rstrip("\r\n"))
        except (OSError, ValueError):
            pass

    def _drain_stderr(self, stream: IO[str]) -> None:
        self._drain_stream(stream, self._stderr_ring)

    def _join_drain_threads(self) -> None:
        self._join_stdout_thread()
        self._join_stderr_thread()

    def _join_stdout_thread(self) -> None:
        thread = self._stdout_thread
        self._stdout_thread = None
        if thread is not None and thread.is_alive():
            thread.join(timeout=1.0)

    def _join_stderr_thread(self) -> None:
        thread = self._stderr_thread
        self._stderr_thread = None
        if thread is not None and thread.is_alive():
            thread.join(timeout=1.0)

    @staticmethod
    def _close_stdin_eof(process: subprocess.Popen[str]) -> None:
        if process.stdin is not None:
            with contextlib.suppress(OSError, ValueError):
                process.stdin.close()

    @staticmethod
    def _close_pipes(process: subprocess.Popen[str]) -> None:
        for stream in (process.stdin, process.stdout, process.stderr):
            if stream is not None:
                with contextlib.suppress(OSError, ValueError):
                    stream.close()

    @staticmethod
    def _terminate_process_group(process: subprocess.Popen[str]) -> None:
        try:
            if hasattr(os, "killpg"):
                os.killpg(os.getpgid(process.pid), signal.SIGTERM)
            else:
                process.terminate()
        except (OSError, ProcessLookupError):
            return

        try:
            process.wait(timeout=_SHUTDOWN_TIMEOUT)
        except subprocess.TimeoutExpired:
            try:
                if hasattr(os, "killpg"):
                    os.killpg(os.getpgid(process.pid), signal.SIGKILL)
                else:
                    process.kill()
            except (OSError, ProcessLookupError):
                pass
            with contextlib.suppress(subprocess.TimeoutExpired):
                process.wait(timeout=2)

    def _resolve_argv(self) -> list[str]:
        options = ("--host", "127.0.0.1", "--strictPort", "--base", self._base) if self._base is not None else ()
        return _resolve_vite_argv(
            "--port", str(self._port), *options, project_dir=self._project_dir, manager=self._manager
        )

    def _resolve_command(self) -> str:
        return " ".join(self._resolve_argv())

    def _wait_for_ready(self, timeout: float = _STARTUP_TIMEOUT) -> bool:
        deadline = time.monotonic() + timeout
        interval = 0.1

        while time.monotonic() < deadline:
            if self._process is not None and self._process.poll() is not None:
                return False

            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                s.settimeout(0.5)
                try:
                    s.connect(("127.0.0.1", self._port))
                except (ConnectionRefusedError, OSError):
                    pass
                else:
                    return True

            time.sleep(interval)
            interval = min(interval * 1.5, 1.0)

        return False


def run_vite_build(project_dir: Path, *, manager: PackageManager | None = None) -> None:
    """Run a one-shot Vite production build."""
    cmd = _resolve_vite_argv("build", project_dir=project_dir, manager=manager)
    env = build_node_path_env(project_dir)
    result = subprocess.run(cmd, cwd=project_dir, env=env, check=False, timeout=300)
    if result.returncode != 0:
        msg = f"Vite build exited with status {result.returncode}"
        raise RuntimeError(msg)


def _resolve_vite_argv(
    *args: str,
    project_dir: Path | None = None,
    manager: PackageManager | None = None,
) -> list[str]:
    """Resolve the command argument list for invoking Vite."""
    return build_vite_argv(*args, project_dir=project_dir or Path.cwd(), manager=manager)
