"""Watch helpers for codegen-driven frontend development backed by Rust SourceWatcher."""

import asyncio
import contextlib
import inspect
import logging
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

from vertebra.framework.frontend.dev import HmrNotifier
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import encode_json

__all__ = ("CodegenWatcher", "HmrEventRouter", "HmrNotifier", "classify_file")

logger = logging.getLogger(__name__)

_IGNORED_PATH_PARTS = frozenset(
    {
        ".agent",
        ".agents",
        ".git",
        ".mypy_cache",
        ".pytest_cache",
        ".ruff_cache",
        ".venv",
        "__pycache__",
        "build",
        "dist",
        "node_modules",
        "target",
    }
)

_PYTHON_EXTS = frozenset({".py", ".pyi"})
_FRONTEND_EXTS = frozenset({".ts", ".tsx", ".js", ".jsx", ".css", ".scss", ".less", ".vue", ".svelte"})
_CONFIG_NAMES = frozenset({"pyproject.toml", "package.json", "tsconfig.json"})


def classify_file(filepath: str) -> str:
    """Classify a file into ``'python'``, ``'frontend'``, ``'config'``, or ``'unknown'``."""
    p = Path(filepath)
    if p.name in _CONFIG_NAMES:
        return "config"
    suffix = p.suffix.lower()
    if suffix in _PYTHON_EXTS:
        return "python"
    if suffix in _FRONTEND_EXTS:
        return "frontend"
    return "unknown"


class CodegenWatcher:
    """Watch Python source files via native Rust SourceWatcher (with mtime fallback) and rerun a callback."""

    def __init__(
        self,
        project_dir: Path,
        callback: Callable[[], None],
        *,
        poll_interval: float = 0.5,
    ) -> None:
        self.project_dir = project_dir.resolve()
        self.callback = callback
        self.poll_interval = poll_interval
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._native_watcher: Any = None
        self._snapshot: dict[str, int] = {}

    @property
    def uses_native_watcher(self) -> bool:
        """Return True when backed by the Rust notify-based SourceWatcher."""
        return self._native_watcher is not None

    @property
    def is_running(self) -> bool:
        """Return whether the watcher thread is alive."""
        return self._thread is not None and self._thread.is_alive()

    def start(self) -> None:
        """Start watching Python source files using native SourceWatcher when available."""
        if self.is_running:
            return
        self._stop_event.clear()
        self._native_watcher = self._try_create_native_watcher()
        if self._native_watcher is None:
            self._snapshot = self._take_snapshot()
        target = self._native_watch_loop if self._native_watcher is not None else self._watch_loop
        self._thread = threading.Thread(
            target=target,
            name="vertebra-codegen-watch",
            daemon=True,
        )
        self._thread.start()

    def stop(self) -> None:
        """Stop the watcher thread and release native OS file descriptors."""
        self._stop_event.set()
        if self._native_watcher is not None:
            with contextlib.suppress(Exception):
                self._native_watcher.stop()
        if self._thread is not None:
            self._thread.join(timeout=max(self.poll_interval * 2, 0.2))
        self._native_watcher = None

    def _try_create_native_watcher(self) -> Any:
        bundler_mod = import_optional("vertebra.build._native")
        if bundler_mod is None:
            return None
        debounce_ms = max(int(self.poll_interval * 1000), 20)
        watcher = bundler_mod.SourceWatcher([str(self.project_dir)], ["py", "pyi", "toml"], debounce_ms)
        try:
            watcher.start()
        except (OSError, RuntimeError):
            return None
        return watcher

    def _native_watch_loop(self) -> None:
        """Poll events from native SourceWatcher in a background thread."""
        watcher = self._native_watcher
        if watcher is None:
            return
        timeout_ms = max(int(self.poll_interval * 1000), 25)
        try:
            while not self._stop_event.is_set():
                try:
                    changed = watcher.poll_events(timeout_ms)
                except Exception:
                    if self._stop_event.is_set():
                        break
                    logger.warning("CodegenWatcher poll error", exc_info=True)
                    continue
                if not changed:
                    continue
                relevant = [p for p in changed if _is_watched_codegen_file(Path(p))]
                if not relevant:
                    continue
                try:
                    self.callback()
                except Exception:
                    logger.exception("Codegen watcher callback failed")
        finally:
            with contextlib.suppress(Exception):
                watcher.stop()

    def _watch_loop(self) -> None:
        while not self._stop_event.wait(self.poll_interval):
            snapshot = self._take_snapshot()
            if snapshot == self._snapshot:
                continue
            self._snapshot = snapshot
            try:
                self.callback()
            except Exception:
                logger.exception("Codegen watcher callback failed")
            self._snapshot = self._take_snapshot()

    def _take_snapshot(self) -> dict[str, int]:
        snapshot: dict[str, int] = {}
        for root, directories, files in self.project_dir.walk():
            directories[:] = [name for name in directories if name not in _IGNORED_PATH_PARTS]
            for name in files:
                if name.endswith((".py", ".pyi")) or name == "pyproject.toml":
                    path = root / name
                    with contextlib.suppress(OSError):
                        snapshot[str(path)] = path.stat().st_mtime_ns
        return snapshot


class HmrEventRouter:
    """Route HMR events from the file watcher based on file type."""

    def __init__(
        self,
        bridge: Any = None,
        on_hmr_update: Callable[[list[str]], None] | None = None,
    ) -> None:
        self._bridge = bridge
        self._on_hmr_update = on_hmr_update
        self._hmr_clients: set[Any] = set()
        self._lock = threading.Lock()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._pending_tasks: set[asyncio.Task[None]] = set()

    @property
    def client_count(self) -> int:
        """Return the number of connected HMR clients."""
        with self._lock:
            return len(self._hmr_clients)

    def subscribe(self, ws: Any) -> None:
        """Register a WebSocket client for HMR broadcasts."""
        with self._lock:
            self._hmr_clients.add(ws)

    def unsubscribe(self, ws: Any) -> None:
        """Remove a WebSocket client from HMR broadcasts."""
        with self._lock:
            self._hmr_clients.discard(ws)

    def route_event(self, changed_files: list[str]) -> None:
        """Route file changes to config, python, and frontend handlers once each in order."""
        grouped: dict[str, list[str]] = {
            "config": [],
            "python": [],
            "frontend": [],
        }
        seen_by_category: dict[str, set[str]] = {
            "config": set(),
            "python": set(),
            "frontend": set(),
        }

        for filepath in changed_files:
            category = classify_file(filepath)
            if category in grouped and filepath not in seen_by_category[category]:
                seen_by_category[category].add(filepath)
                grouped[category].append(filepath)

        if grouped["config"]:
            self._broadcast({"type": "full-reload", "reason": "config change"})

        if grouped["python"] and self._bridge is not None:
            self._bridge.invalidate(changed_files=[Path(p) for p in grouped["python"]])

        if grouped["frontend"]:
            updates = [{"path": f, "timestamp": time.time()} for f in grouped["frontend"]]
            self._broadcast({"type": "update", "updates": updates})
            if self._on_hmr_update:
                self._on_hmr_update(grouped["frontend"])

    def set_event_loop(self, loop: asyncio.AbstractEventLoop) -> None:
        """Bind an asyncio event loop for broadcasting to WebSocket clients."""
        with self._lock:
            self._loop = loop

    def _broadcast(self, message: dict[str, Any]) -> None:
        payload = encode_json(message)
        with self._lock:
            loop = self._loop
        if loop is None:
            logger.warning("Skipping HMR broadcast %r because no event loop is bound", message.get("type"))
            return

        def _schedule_send() -> None:
            task = loop.create_task(self._send_to_clients(payload))
            self._pending_tasks.add(task)
            task.add_done_callback(self._pending_tasks.discard)

        try:
            loop.call_soon_threadsafe(_schedule_send)
        except RuntimeError:
            logger.warning("Skipping HMR broadcast %r because the event loop is closed", message.get("type"))

    async def _send_to_clients(self, payload: str) -> None:
        with self._lock:
            clients = list(self._hmr_clients)
        stale: list[Any] = []
        for client in clients:
            try:
                await client.send_text(payload)
            except Exception:
                logger.debug("Failed to deliver HMR payload to client; marking stale", exc_info=True)
                stale.append(client)
        if stale:
            with self._lock:
                for client in stale:
                    self._hmr_clients.discard(client)
            for client in stale:
                close_fn = getattr(client, "close", None)
                if callable(close_fn):
                    try:
                        maybe_awaitable = close_fn()
                        if inspect.isawaitable(maybe_awaitable):
                            await maybe_awaitable
                    except Exception:
                        logger.debug("Failed to close stale HMR client", exc_info=True)


def _should_watch(path: Path) -> bool:
    return not any(part in _IGNORED_PATH_PARTS for part in path.parts)


def _is_watched_codegen_file(path: Path) -> bool:
    if not _should_watch(path):
        return False
    return path.suffix.lower() in _PYTHON_EXTS or path.name == "pyproject.toml"
