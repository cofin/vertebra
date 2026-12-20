"""Tests for HMR event routing and file classification."""

import asyncio
from pathlib import Path

from vertebra.build.codegen.watch import HmrEventRouter, classify_file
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
    import gc
    import threading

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
    await asyncio.sleep(0)

    assert len(router._pending_tasks) == 0
    assert len(client.messages) == 1
    assert decode_json(client.messages[0]) == {"type": "full-reload", "reason": "config change"}
