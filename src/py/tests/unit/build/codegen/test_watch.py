"""Tests for HMR event routing and file classification."""

import asyncio
import gc
import os
import threading
from pathlib import Path
from types import SimpleNamespace

import pytest

from vertebra.build.codegen import watch as watch_mod
from vertebra.build.codegen.watch import (
    CodegenWatcher,
    HmrEventRouter,
    _is_watched_codegen_file,
    _should_watch,
    classify_file,
)
from vertebra.utils.serializers import decode_json


class _RecordingBridge:
    """Concrete bridge double recording invalidate calls."""

    def __init__(self) -> None:
        self.changed_files: list[list[Path]] = []

    def invalidate(self, *, changed_files: list[Path]) -> None:
        self.changed_files.append(changed_files)


class _RecordingClient:
    """Concrete WebSocket client double recording broadcast payloads."""

    def __init__(self) -> None:
        self.messages: list[str] = []

    async def send_text(self, payload: str) -> None:
        self.messages.append(payload)


class _FailingClient:
    """Concrete WebSocket client double that raises ConnectionError on send."""

    async def send_text(self, payload: str) -> None:
        raise ConnectionError("gone")


def test_classify_file_classify_python_file() -> None:
    assert classify_file("src/app.py") == "python"
    assert classify_file("src/types.pyi") == "python"


def test_classify_file_classify_frontend_file() -> None:
    assert classify_file("src/App.tsx") == "frontend"
    assert classify_file("src/style.css") == "frontend"
    assert classify_file("src/main.js") == "frontend"
    assert classify_file("src/Component.vue") == "frontend"
    assert classify_file("src/Component.svelte") == "frontend"


def test_classify_file_classify_frontend_extra_extensions() -> None:
    assert classify_file("src/index.ts") == "frontend"
    assert classify_file("src/Component.jsx") == "frontend"
    assert classify_file("src/styles.scss") == "frontend"
    assert classify_file("src/theme.less") == "frontend"


def test_classify_file_classify_config_file() -> None:
    assert classify_file("pyproject.toml") == "config"
    assert classify_file("package.json") == "config"
    assert classify_file("tsconfig.json") == "config"


def test_classify_file_classify_config_nested() -> None:
    assert classify_file("some/deep/dir/pyproject.toml") == "config"


def test_classify_file_classify_unknown() -> None:
    assert classify_file("README.md") == "unknown"
    assert classify_file("image.png") == "unknown"
    assert classify_file("data.csv") == "unknown"


def test_classify_file_classify_case_insensitive_extension() -> None:
    assert classify_file("src/App.PY") == "python"
    assert classify_file("src/App.TSX") == "frontend"


def test_hmr_event_router_clients_subscribe_unsubscribe() -> None:
    router = HmrEventRouter()
    mock_ws = object()
    router.subscribe(mock_ws)
    assert router.client_count == 1
    router.unsubscribe(mock_ws)
    assert router.client_count == 0


def test_hmr_event_router_clients_unsubscribe_missing_client_is_noop() -> None:
    router = HmrEventRouter()
    router.unsubscribe(object())
    assert router.client_count == 0


def test_hmr_event_router_clients_multiple_clients() -> None:
    router = HmrEventRouter()
    ws1, ws2, ws3 = object(), object(), object()
    router.subscribe(ws1)
    router.subscribe(ws2)
    router.subscribe(ws3)
    assert router.client_count == 3
    router.unsubscribe(ws2)
    assert router.client_count == 2


def test_hmr_event_router_routing_routes_python_to_bridge() -> None:
    bridge = _RecordingBridge()
    router = HmrEventRouter(bridge=bridge)

    router.route_event(["src/app.py", "src/models.py"])

    assert bridge.changed_files == [[Path("src/app.py"), Path("src/models.py")]]


def test_hmr_event_router_routing_routes_frontend_to_callback() -> None:
    updates: list[list[str]] = []
    router = HmrEventRouter(on_hmr_update=updates.append)

    router.route_event(["src/App.tsx", "src/style.css"])

    assert updates == [["src/App.tsx", "src/style.css"]]


async def test_hmr_event_router_routing_config_triggers_full_reload() -> None:
    bridge = _RecordingBridge()
    updates: list[list[str]] = []
    client = _RecordingClient()
    router = HmrEventRouter(bridge=bridge, on_hmr_update=updates.append)
    loop = asyncio.get_running_loop()
    router.set_event_loop(loop)
    router.subscribe(client)

    before = set(asyncio.all_tasks(loop))
    router.route_event(["pyproject.toml"])
    ready: asyncio.Future[None] = loop.create_future()
    loop.call_soon(ready.set_result, None)
    await ready
    await asyncio.gather(*(t for t in asyncio.all_tasks(loop) if t not in before))

    assert len(client.messages) == 1
    assert decode_json(client.messages[0]) == {"type": "full-reload", "reason": "config change"}
    assert bridge.changed_files == []
    assert updates == []


def test_hmr_event_router_routing_mixed_files_routes_both() -> None:
    bridge = _RecordingBridge()
    updates: list[list[str]] = []
    router = HmrEventRouter(bridge=bridge, on_hmr_update=updates.append)

    router.route_event(["src/app.py", "src/App.tsx", "src/style.css"])

    assert bridge.changed_files == [[Path("src/app.py")]]
    assert updates == [["src/App.tsx", "src/style.css"]]


def test_hmr_event_router_routing_unknown_files_ignored() -> None:
    bridge = _RecordingBridge()
    updates: list[list[str]] = []
    router = HmrEventRouter(bridge=bridge, on_hmr_update=updates.append)

    router.route_event(["README.md", "image.png"])

    assert bridge.changed_files == []
    assert updates == []


def test_hmr_event_router_routing_empty_changeset_is_noop() -> None:
    bridge = _RecordingBridge()
    router = HmrEventRouter(bridge=bridge)
    router.route_event([])
    assert bridge.changed_files == []


async def test_hmr_event_router_broadcast_sends_to_clients() -> None:
    """Verify public HMR routing delivers JSON payloads to clients and prunes failing sockets."""
    router = HmrEventRouter()
    good_ws = _RecordingClient()
    bad_ws = _FailingClient()
    loop = asyncio.get_running_loop()
    router.set_event_loop(loop)
    router.subscribe(good_ws)
    router.subscribe(bad_ws)

    before = set(asyncio.all_tasks(loop))
    router.route_event(["src/App.tsx"])
    ready: asyncio.Future[None] = loop.create_future()
    loop.call_soon(ready.set_result, None)
    await ready
    await asyncio.gather(*(t for t in asyncio.all_tasks(loop) if t not in before))

    assert len(good_ws.messages) == 1
    payload = decode_json(good_ws.messages[0])
    assert payload["type"] == "update"
    assert [item["path"] for item in payload["updates"]] == ["src/App.tsx"]
    assert router.client_count == 1


async def test_hmr_event_router_broadcast_from_thread_tracks_pending_tasks_across_gc() -> None:
    """Broadcast tasks scheduled from a background thread stay referenced across gc.collect and discard when done."""
    started = asyncio.Event()
    release = asyncio.Event()

    class _GatedClient:
        def __init__(self) -> None:
            self.messages: list[str] = []

        async def send_text(self, payload: str) -> None:
            started.set()
            await release.wait()
            self.messages.append(payload)

    router = HmrEventRouter()
    client = _GatedClient()
    loop = asyncio.get_running_loop()
    router.set_event_loop(loop)
    router.subscribe(client)

    worker = threading.Thread(target=router.route_event, args=(["pyproject.toml"],))
    worker.start()
    worker.join(timeout=2.0)
    assert not worker.is_alive()

    await asyncio.wait_for(started.wait(), timeout=2.0)
    gc.collect()
    assert len(router._pending_tasks) == 1

    release.set()
    await asyncio.gather(*tuple(router._pending_tasks))
    drained: asyncio.Future[None] = loop.create_future()
    loop.call_soon(drained.set_result, None)
    await drained

    assert len(router._pending_tasks) == 0
    assert len(client.messages) == 1
    assert decode_json(client.messages[0]) == {"type": "full-reload", "reason": "config change"}


def test_codegen_watcher_and_hmr_event_router_branches(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Exercise file classification, CodegenWatcher mtime/native loops, and HmrEventRouter."""
    assert classify_file("pyproject.toml") == "config"
    assert classify_file("app/views.py") == "python"
    assert classify_file("src/App.tsx") == "frontend"
    assert classify_file("README.md") == "unknown"

    assert _should_watch(Path("src/app.py")) is True
    assert _should_watch(Path(".git/config")) is False
    assert _is_watched_codegen_file(Path("src/app.py")) is True
    assert _is_watched_codegen_file(Path("pyproject.toml")) is True
    assert _is_watched_codegen_file(Path("src/app.css")) is False
    assert _is_watched_codegen_file(Path("__pycache__/app.py")) is False

    project = tmp_path / "watch_proj"
    project.mkdir()
    py_file = project / "app.py"
    py_file.write_text("x = 1\n", encoding="utf-8")

    monkeypatch.setattr(watch_mod, "import_optional", lambda _name: None)
    called = threading.Event()
    call_count = 0

    def _flaky_callback() -> None:
        nonlocal call_count
        call_count += 1
        called.set()
        if call_count == 1:
            raise RuntimeError("callback failure recovered")

    watcher = CodegenWatcher(project, _flaky_callback, poll_interval=0.02)
    unchanged_polled = threading.Event()
    snapshot_calls = 0
    orig_take_snapshot = watcher._take_snapshot

    def _tracked_snapshot() -> dict[str, int]:
        nonlocal snapshot_calls
        snapshot = orig_take_snapshot()
        snapshot_calls += 1
        if snapshot_calls >= 2:
            unchanged_polled.set()
        return snapshot

    monkeypatch.setattr(watcher, "_take_snapshot", _tracked_snapshot)
    watcher.start()
    try:
        watcher.start()
        assert bool(watcher.is_running)
        assert not bool(watcher.uses_native_watcher)
        assert unchanged_polled.wait(timeout=2.0)
        prev_mtime_ns = py_file.stat().st_mtime_ns
        py_file.write_text("x = 2\n", encoding="utf-8")
        bumped_ns = prev_mtime_ns + 1_000_000_000
        os.utime(py_file, ns=(bumped_ns, bumped_ns))
        assert called.wait(timeout=2.0)
    finally:
        watcher.stop()
    assert not bool(watcher.is_running)

    native_called = threading.Event()
    poll_recovered = threading.Event()

    class _FakeSourceWatcher:
        def __init__(self, _dirs: list[str], _exts: list[str], _debounce: int) -> None:
            self._polls = 0
            self._stop_event = threading.Event()
            self.stopped = False

        def start(self) -> None:
            return None

        def poll_events(self, _timeout: int) -> list[str]:
            self._polls += 1
            if self._polls == 1:
                return [str(project / "README.md")]
            if self._polls == 2:
                return [str(py_file)]
            if self._polls == 3:
                raise RuntimeError("poll glitch")
            poll_recovered.set()
            self._stop_event.wait(timeout=2.0)
            return []

        def stop(self) -> None:
            self.stopped = True
            self._stop_event.set()

    monkeypatch.setattr(watch_mod, "import_optional", lambda _name: SimpleNamespace(SourceWatcher=_FakeSourceWatcher))
    native_watcher = CodegenWatcher(project, native_called.set, poll_interval=0.02)
    native_watcher.start()
    try:
        assert native_watcher.uses_native_watcher is True
        assert native_called.wait(timeout=2.0)
        assert poll_recovered.wait(timeout=2.0)
    finally:
        native_watcher.stop()

    class _FailingStartWatcher(_FakeSourceWatcher):
        def start(self) -> None:
            raise OSError("inotify limit")

    monkeypatch.setattr(watch_mod, "import_optional", lambda _name: SimpleNamespace(SourceWatcher=_FailingStartWatcher))
    fallback_watcher = CodegenWatcher(project, lambda: None, poll_interval=0.05)
    fallback_watcher.start()
    assert fallback_watcher.uses_native_watcher is False
    fallback_watcher.stop()

    invalidated: list[list[Path]] = []
    hmr_updates: list[list[str]] = []
    router = HmrEventRouter(
        bridge=SimpleNamespace(invalidate=lambda *, changed_files: invalidated.append(changed_files)),
        on_hmr_update=hmr_updates.append,
    )
    router.route_event(["pyproject.toml", "pyproject.toml", "a.py", "a.py", "b.ts", "notes.md"])
    assert invalidated == [[Path("a.py")]]
    assert hmr_updates == [["b.ts"]]

    async def _exercise_router_broadcast() -> None:
        loop = asyncio.get_running_loop()
        router.set_event_loop(loop)
        delivered: list[str] = []
        closed_flags: list[str] = []

        class _GoodClient:
            async def send_text(self, payload: str) -> None:
                delivered.append(payload)

        class _AsyncStaleClient:
            async def send_text(self, _payload: str) -> None:
                raise ConnectionError("gone")

            async def close(self) -> None:
                closed_flags.append("async")

        class _SyncStaleClient:
            async def send_text(self, _payload: str) -> None:
                raise ConnectionError("gone")

            def close(self) -> None:
                closed_flags.append("sync")
                raise RuntimeError("close error suppressed")

        good = _GoodClient()
        stale_a = _AsyncStaleClient()
        stale_s = _SyncStaleClient()
        router.subscribe(good)
        router.subscribe(stale_a)
        router.subscribe(stale_s)
        assert router.client_count == 3

        before = set(asyncio.all_tasks(loop))
        router.route_event(["pyproject.toml", "app.css"])
        ready: asyncio.Future[None] = loop.create_future()
        loop.call_soon(ready.set_result, None)
        await ready
        await asyncio.gather(*(task for task in asyncio.all_tasks(loop) if task not in before))
        assert router.client_count == 1
        assert len(delivered) == 2
        assert set(closed_flags) == {"async", "sync"}
        router.unsubscribe(good)
        assert router.client_count == 0

    asyncio.run(_exercise_router_broadcast())

    closed_loop = asyncio.new_event_loop()
    closed_loop.close()
    router.set_event_loop(closed_loop)
    router.route_event(["pyproject.toml"])
