"""Tests for codegen watch and HMR notification helpers."""

import threading
import urllib.request
from pathlib import Path
from typing import Any

import pytest

from vertebra.build.codegen.watch import CodegenWatcher, HmrNotifier
from vertebra.utils.serializers import decode_json


class _DummyResponse:
    def __enter__(self) -> "_DummyResponse":
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        return None


def test_hmr_notifier_posts_to_signal_endpoint(monkeypatch: pytest.MonkeyPatch) -> None:
    """HmrNotifier.notify() should POST to the Rust signal endpoint."""
    calls: list[urllib.request.Request] = []

    def fake_urlopen(request: urllib.request.Request, *, timeout: float) -> _DummyResponse:
        calls.append(request)
        assert timeout == 1
        return _DummyResponse()

    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen)

    notifier = HmrNotifier("http://127.0.0.1:9000")
    notifier.notify()

    notifier.notify_types_update("v1")
    notifier.notify_reload("page.html")
    notifier.notify_reload()
    notifier.notify_update([])
    notifier.notify_update(["a.css", "b.CSS"])
    notifier.notify_update(["x.js", "a.css"])
    assert all(request.get_header("Content-type") == "application/json" for request in calls)
    events = []
    for request in calls:
        assert isinstance(request.data, bytes)
        events.append(decode_json(request.data))
    assert events == [
        {"type": "types-update"},
        {"type": "types-update", "version": "v1"},
        {"type": "full-reload", "reason": "page.html", "path": "page.html"},
        {"type": "full-reload"},
        {"type": "css-update", "path": "a.css"},
        {"type": "css-update", "path": "b.CSS"},
        {"type": "update", "path": "x.js", "updates": ["x.js", "a.css"]},
    ]
    assert calls[0].full_url == "http://127.0.0.1:9000/__vertebra/hmr/signal"
    assert calls[0].get_method() == "POST"


def test_hmr_notifier_swallows_delivery_errors(monkeypatch: pytest.MonkeyPatch) -> None:
    """Notifier failures should be debug-logged, not raised to the caller."""

    def fake_urlopen(request: urllib.request.Request, *, timeout: float) -> _DummyResponse:
        raise OSError("connection refused")

    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen)

    notifier = HmrNotifier("http://127.0.0.1:9999")
    notifier.notify()


def test_codegen_watcher_native_detects_changes(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """CodegenWatcher with native SourceWatcher should detect file modification and invoke callback."""
    src_file = tmp_path / "app.py"
    src_file.write_text("x = 1\n", encoding="utf-8")

    ready = threading.Event()
    event = threading.Event()
    orig_try_create = CodegenWatcher._try_create_native_watcher

    class _NativeWatcherProxy:
        def __init__(self, inner: Any) -> None:
            self._inner = inner

        def poll_events(self, timeout_ms: int) -> Any:
            ready.set()
            return self._inner.poll_events(timeout_ms)

        def __getattr__(self, name: str) -> Any:
            return getattr(self._inner, name)

    def wrapped_try_create(self: CodegenWatcher) -> Any:
        native = orig_try_create(self)
        if native is not None:
            return _NativeWatcherProxy(native)
        ready.set()
        return None

    monkeypatch.setattr(CodegenWatcher, "_try_create_native_watcher", wrapped_try_create)

    def on_change() -> None:
        event.set()

    watcher = CodegenWatcher(tmp_path, on_change, poll_interval=0.05)
    watcher.start()
    try:
        assert ready.wait(timeout=2.0)
        src_file.write_text("x = 2\n", encoding="utf-8")
        assert event.wait(timeout=2.0)
    finally:
        watcher.stop()


def test_codegen_watcher_detects_pyproject_toml_in_polling_mode(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Polling fallback watches pyproject.toml edits in addition to Python files."""
    pyproject = tmp_path / "pyproject.toml"
    pyproject.write_text("[tool.vertebra]\ncodegen = true\n", encoding="utf-8")

    monkeypatch.setattr(CodegenWatcher, "_try_create_native_watcher", lambda self: None)
    triggered = threading.Event()
    watcher = CodegenWatcher(tmp_path, triggered.set, poll_interval=0.02)
    watcher.start()
    try:
        pyproject.write_text('[tool.vertebra]\ncodegen = true\ncodegen_openapi_title = "V2"\n', encoding="utf-8")
        assert triggered.wait(timeout=2.0)
    finally:
        watcher.stop()


def test_hmr_event_router_processes_mixed_events_in_order_and_closes_failed_subscribers(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """HmrEventRouter delivers config, python, and frontend once each, logs missing loop, and closes failed clients."""
    import asyncio
    import logging

    from vertebra.build.codegen.watch import HmrEventRouter

    order: list[str] = []

    class _Bridge:
        def invalidate(self, *, changed_files: list[Path]) -> None:
            order.append(f"python:{[p.name for p in changed_files]}")

    frontend_batches: list[list[str]] = []

    def on_frontend(files: list[str]) -> None:
        order.append(f"frontend:{files}")
        frontend_batches.append(files)

    router = HmrEventRouter(bridge=_Bridge(), on_hmr_update=on_frontend)
    with caplog.at_level(logging.WARNING, logger="vertebra.build.codegen.watch"):
        router.route_event(["pyproject.toml", "app.py", "app.py", "src/main.ts", "src/main.ts", "pyproject.toml"])
    assert any("no event loop" in record.message for record in caplog.records)
    assert order == ["python:['app.py']", "frontend:['src/main.ts']"]
    assert frontend_batches == [["src/main.ts"]]

    received: list[dict[str, Any]] = []
    close_calls: list[str] = []

    class _HealthyClient:
        async def send_text(self, payload: str) -> None:
            received.append(decode_json(payload))

        async def close(self) -> None:
            close_calls.append("healthy")

    class _FailingClient:
        async def send_text(self, payload: str) -> None:
            _ = payload
            raise RuntimeError("broken pipe")

        async def close(self) -> None:
            close_calls.append("failing")
            raise RuntimeError("close failed")

    async def exercise() -> None:
        loop = asyncio.get_running_loop()
        router.set_event_loop(loop)
        healthy = _HealthyClient()
        failing = _FailingClient()
        router.subscribe(healthy)
        router.subscribe(failing)
        order.clear()
        router.route_event(["pyproject.toml", "src/a.ts", "app.py", "src/a.ts", "pyproject.toml"])
        await asyncio.sleep(0.05)
        assert router.client_count == 1
        assert close_calls == ["failing"]
        event_types = [msg["type"] for msg in received]
        assert event_types == ["full-reload", "update"]
        assert order == ["python:['app.py']", "frontend:['src/a.ts']"]

    asyncio.run(exercise())
