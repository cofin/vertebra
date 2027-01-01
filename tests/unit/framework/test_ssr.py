"""Tests for SSR execution backends."""

import asyncio
import os
import signal
import socket
import subprocess
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, cast
from unittest.mock import MagicMock, patch

import pytest

from vertebra._vertebra import Request
from vertebra.di import TypeDependency
from vertebra.framework import Vertebra
from vertebra.framework.frontend import ssr as ssr_module
from vertebra.framework.frontend.ssr import (
    AsyncEmbeddedSSRClient,
    AsyncSidecarSSRClient,
    AsyncSSRClient,
    AsyncStdioSSRClient,
    CircuitBreakerOpenError,
    CircuitState,
    IPCTimeoutError,
    IPCWorkerCrashError,
    SSRCircuitBreaker,
    SSRConfig,
    SSRPlugin,
    SSRRenderTimeoutError,
    SSRResult,
    StdioIPCTransport,
    SyncEmbeddedSSRClient,
    SyncSidecarSSRClient,
    SyncSSRClient,
    create_async_ssr_client,
    create_ssr_client,
    create_sync_ssr_client,
    render_page_shell,
)
from vertebra.server.dispatch.handlers import compile_handler_spec
from vertebra.server.routing.paths import make_handler_id


def test_create_ssr_client_native_mode_fallback_on_import_error() -> None:
    with (
        patch("vertebra.framework.frontend.ssr.SyncEmbeddedSSRClient", side_effect=ImportError),
        patch("vertebra.framework.frontend.ssr.SyncSidecarSSRClient") as mock_sidecar,
    ):
        mock_sidecar.return_value = MagicMock(spec=SyncSidecarSSRClient)
        client = create_ssr_client(mode="native", entry="/tmp/ssr.js", sidecar_port=19999)
        assert client is not None
        mock_sidecar.assert_called_once_with("/tmp/ssr.js", 19999)


def test_create_ssr_client_sidecar_mode_creates_sidecar() -> None:
    with patch("vertebra.framework.frontend.ssr.SyncSidecarSSRClient") as mock:
        mock.return_value = MagicMock(spec=SyncSidecarSSRClient)
        client = create_ssr_client(mode="sidecar", entry="/tmp/ssr.js", sidecar_port=19999)
        assert client is not None
        mock.assert_called_once_with("/tmp/ssr.js", 19999)


def test_create_ssr_client_native_mode_with_init_error_falls_back() -> None:
    with (
        patch("vertebra.framework.frontend.ssr.SyncEmbeddedSSRClient", side_effect=RuntimeError("boom")),
        patch("vertebra.framework.frontend.ssr.SyncSidecarSSRClient") as mock_sidecar,
    ):
        mock_sidecar.return_value = MagicMock(spec=SyncSidecarSSRClient)
        client = create_ssr_client(mode="native", entry="/tmp/ssr.js")
        assert client is not None
        mock_sidecar.assert_called_once()


def _make_sidecar_client(port: int = 13714) -> SyncSidecarSSRClient:
    """Create a SyncSidecarSSRClient without starting a process."""
    client = SyncSidecarSSRClient.__new__(SyncSidecarSSRClient)
    client._port = port
    client._process = None
    client._entry = "ssr.js"
    client._sync_http = None
    client._stdout_thread = None
    client._stderr_thread = None
    return client


def test_sidecar_ssr_client_stop_already_exited() -> None:
    client = _make_sidecar_client()
    mock_proc = MagicMock(spec=subprocess.Popen)
    mock_proc.poll.return_value = 0
    mock_proc.stdin = None
    mock_proc.stdout = None
    mock_proc.stderr = None
    client._process = mock_proc
    client.stop()
    mock_proc.terminate.assert_not_called()


def test_sidecar_ssr_client_start_no_runtime_raises() -> None:
    with (
        patch("shutil.which", return_value=None),
        pytest.raises(RuntimeError, match="Node.js or Bun required"),
    ):
        SyncSidecarSSRClient("ssr.js", port=19999)


def test_native_ssr_client_with_real_pool(tmp_path: Path) -> None:
    """SyncEmbeddedSSRClient should use real SSRPool to render component and return SSRResult."""
    bundle_file = tmp_path / "ssr.js"
    bundle_file.write_text(
        """
        globalThis.__ssr_render = function(component, props) {
            return {
                head: ["<title>" + (props.title || "Default") + "</title>"],
                body: "<h1>" + component + "</h1>"
            };
        };
        """,
        encoding="utf-8",
    )
    client = SyncEmbeddedSSRClient(str(bundle_file), pool_size=2)
    try:
        res = client.render({"component": "Home", "title": "My Title"})
        assert res.head == ["<title>My Title</title>"]
        assert res.body == "<h1>Home</h1>"
        client.invalidate(["ssr.js"])
    finally:
        client.stop()


@pytest.mark.parametrize(
    ("template", "expect_head"),
    [
        ("<html><head><!--ssr-head--></head><body><!--ssr-body--></body></html>", True),
        ("<html><head></head><body></body></html>", True),
        ("<html><head></head><body>", True),
        ("<html><head>@inertiaHead</head><body>@inertia</body></html>", True),
        ("<html><head><!--ssr-head--></head><body><!--ssr-body--><!--inertia--></body></html>", True),
    ],
    ids=[
        "ssr-body-marker-only",
        "plain-head-and-body-without-markers",
        "body-open-tag-without-closing-tag",
        "inertia-directive-markers",
        "both-ssr-body-and-inertia-markers",
    ],
)
def test_render_page_shell_always_emits_escaped_data_page_once(template: str, expect_head: bool) -> None:
    """Verify render_page_shell emits a single escaped data-page script across all template layouts."""
    page = {
        "component": "Pages/Home",
        "props": {"xss": "</script><script>alert(1)</script>"},
        "url": "/?q=1",
        "version": "v1",
    }
    ssr_res = SSRResult(head=["<title>SSR Title</title>"], body="<h1>Rendered</h1>")
    html = render_page_shell(page, ssr_res, template)
    assert html.count('<script data-page="app"') == 1
    assert "</script><script>alert(1)</script>" not in html
    assert "\\u003c/script\\u003e" in html
    assert "<h1>Rendered</h1>" in html
    if expect_head:
        assert "<title>SSR Title</title>" in html


async def test_ssr_plugin_registers_embedded_client_di_and_stops_on_shutdown(tmp_path: Path) -> None:
    """SSRPlugin registers SSRConfig and SSR clients in DI and stops owned clients during shutdown."""
    bundle_file = tmp_path / "ssr-plugin.js"
    bundle_file.write_text(
        """
        globalThis.__ssr_render = function(component, props) {
            return { head: ["<title>Plugin SSR</title>"], body: "<main>" + component + "</main>" };
        };
        """,
        encoding="utf-8",
    )
    cfg = SSRConfig(mode="native", entry=str(bundle_file), pool_size=1)
    plugin = SSRPlugin(cfg, async_mode=False)
    app = Vertebra(plugins=[plugin])

    @app.get("/ssr-check")
    def ssr_check(ssr_cfg: TypeDependency[SSRConfig], client: TypeDependency[SyncSSRClient]) -> str:
        assert ssr_cfg is cfg
        return client.render({"component": "Landing"}).body

    assert app.plugins.get(SSRPlugin) is plugin
    assert app.state["ssr_config"] is cfg
    assert app.dependency_context is not None
    assert app.dependency_context.solve_sync(SSRConfig) is cfg
    sync_client = app.dependency_context.solve_sync("ssr_client")
    assert sync_client is app.dependency_context.solve_sync(SyncSSRClient)
    spec = compile_handler_spec(app._handlers[make_handler_id("GET", "/ssr-check")])
    assert spec.invoker(Request.from_parts("GET", "/ssr-check", b"")) == "<main>Landing</main>"

    await app.shutdown()


class _RecordingSSRClient(SyncSSRClient):
    """Synchronous SSR client that renders the component name and counts `stop` calls."""

    def __init__(self) -> None:
        self.stops = 0

    def render(self, page: dict[str, Any]) -> SSRResult:
        return SSRResult(body=f"<main>{page['component']}</main>")

    def invalidate(self, paths: list[str] | None = None) -> None:
        _ = paths

    def stop(self) -> None:
        self.stops += 1


@pytest.mark.parametrize(
    ("plugin_built", "expected_stops"),
    [pytest.param(True, 1, id="client-built-from-config"), pytest.param(False, 0, id="caller-supplied-client")],
)
async def test_ssr_plugin_stops_only_the_client_it_built(
    plugin_built: bool, expected_stops: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Shutdown stops an SSR client built from SSRConfig and leaves a caller-supplied client running."""
    client = _RecordingSSRClient()
    monkeypatch.setattr(ssr_module, "create_ssr_client", lambda **_options: client)
    plugin = SSRPlugin(SSRConfig(mode="native", entry="bundle.js")) if plugin_built else SSRPlugin(client=client)
    app = Vertebra(plugins=[plugin])
    assert app.dependency_context is not None
    resolved = app.dependency_context.solve_sync(SyncSSRClient)
    assert resolved.render({"component": "Landing"}).body == "<main>Landing</main>"
    await app.shutdown()
    assert client.stops == expected_stops


def test_ssr_circuit_breaker_state_transitions_and_context_managers() -> None:
    """SSRCircuitBreaker transitions CLOSED -> OPEN -> HALF_OPEN -> CLOSED/OPEN using a monotonic clock."""
    now = [100.0]

    def _state(cb: SSRCircuitBreaker) -> CircuitState:
        return cb.state

    def _can_execute(cb: SSRCircuitBreaker) -> bool:
        return cb.can_execute

    breaker = SSRCircuitBreaker(failure_threshold=2, reset_timeout=10.0, clock=lambda: now[0])

    assert _state(breaker) is CircuitState.CLOSED
    assert _can_execute(breaker) is True

    with pytest.raises(RuntimeError, match="boom-1"), breaker:
        raise RuntimeError("boom-1")
    assert _state(breaker) is CircuitState.CLOSED
    assert breaker.failure_count == 1

    with pytest.raises(RuntimeError, match="boom-2"), breaker:
        raise RuntimeError("boom-2")
    assert _state(breaker) is CircuitState.OPEN
    assert _can_execute(breaker) is False

    with pytest.raises(CircuitBreakerOpenError) as exc_info, breaker:
        pass
    assert exc_info.value.retry_after is not None
    assert exc_info.value.retry_after > 0.0

    now[0] = 110.0
    assert _state(breaker) is CircuitState.HALF_OPEN
    assert _can_execute(breaker) is True
    assert breaker.allow_request() is True
    assert breaker.allow_request() is False

    breaker.record_failure()
    assert _state(breaker) is CircuitState.OPEN

    now[0] = 125.0
    assert breaker.allow_request() is True
    breaker.record_success()
    assert _state(breaker) is CircuitState.CLOSED
    assert breaker.failure_count == 0

    with pytest.raises(ValueError, match="failure_threshold"):
        SSRCircuitBreaker(failure_threshold=0)
    with pytest.raises(ValueError, match="reset_timeout"):
        SSRCircuitBreaker(reset_timeout=-1.0)


async def test_ssr_circuit_breaker_async_context_manager() -> None:
    """SSRCircuitBreaker async context manager records successes, trips on failures, and blocks when open."""

    def _state(cb: SSRCircuitBreaker) -> CircuitState:
        return cb.state

    breaker = SSRCircuitBreaker(failure_threshold=1, reset_timeout=30.0)
    async with breaker:
        pass
    assert _state(breaker) is CircuitState.CLOSED

    with pytest.raises(RuntimeError, match="async-fail"):
        async with breaker:
            raise RuntimeError("async-fail")
    assert _state(breaker) is CircuitState.OPEN

    with pytest.raises(CircuitBreakerOpenError):
        async with breaker:
            pass


def test_ssr_circuit_breaker_concurrent_half_open_probe_allows_exactly_one_thread() -> None:
    """Under concurrent barrier contention after cooldown, exactly one thread wins the HALF_OPEN probe."""
    now = [10.0]

    def _state(cb: SSRCircuitBreaker) -> CircuitState:
        return cb.state

    breaker = SSRCircuitBreaker(failure_threshold=1, reset_timeout=5.0, clock=lambda: now[0])
    breaker.record_failure()
    assert _state(breaker) is CircuitState.OPEN

    now[0] = 15.0
    thread_count = 8
    barrier = threading.Barrier(thread_count)
    results: list[bool] = [False] * thread_count

    def _worker(idx: int) -> None:
        barrier.wait()
        results[idx] = breaker.allow_request()

    threads = [threading.Thread(target=_worker, args=(i,)) for i in range(thread_count)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert sum(results) == 1
    assert _state(breaker) is CircuitState.HALF_OPEN
    breaker.record_success()
    assert _state(breaker) is CircuitState.CLOSED


async def test_stdio_ipc_transport_correlation_stderr_ring_timeout_and_crash_restart(tmp_path: Path) -> None:
    """StdioIPCTransport correlates NDJSON responses, drains stderr into a 100-line deque, and caps restarts."""
    worker_script = tmp_path / "ndjson_worker.py"
    worker_script.write_text(
        "import json, sys, time\nfor line in sys.stdin:\n    msg = json.loads(line)\n    req_id = msg['id']\n    mode = msg.get('mode', 'ok')\n    if mode == 'stderr_burst':\n        for i in range(130):\n            sys.stderr.write(f'err-line-{i}\\n')\n        sys.stderr.flush()\n        sys.stdout.write(json.dumps({'id': req_id, 'result': {'body': 'drained'}}) + '\\n')\n        sys.stdout.flush()\n    elif mode == 'slow':\n        time.sleep(0.5)\n        sys.stdout.write(json.dumps({'id': req_id, 'result': {'body': 'late'}}) + '\\n')\n        sys.stdout.flush()\n    elif mode == 'crash':\n        sys.stderr.write('fatal-crash-marker\\n')\n        sys.stderr.flush()\n        sys.exit(2)\n    else:\n        page = msg.get('page', {})\n        comp = page.get('component', 'Unknown')\n        sys.stdout.write(json.dumps({'id': req_id, 'result': {'head': ['<title>Stdio</title>'], 'body': f'<h1>{comp}</h1>'}}) + '\\n')\n        sys.stdout.flush()",
        encoding="utf-8",
    )

    transport = StdioIPCTransport(
        (sys.executable, str(worker_script)),
        default_timeout=2.0,
        max_restarts=1,
    )
    try:
        res_a, res_b = await asyncio.gather(
            transport.send_request({"page": {"component": "First"}}),
            transport.send_request({"page": {"component": "Second"}}),
        )
        assert res_a["body"] == "<h1>First</h1>"
        assert res_b["body"] == "<h1>Second</h1>"

        drained = await transport.send_request({"mode": "stderr_burst"})
        assert drained["body"] == "drained"
        await asyncio.sleep(0.05)
        tail = transport.stderr_tail
        assert len(tail) == 100
        assert tail[-1] == "err-line-129"
        assert tail[0] == "err-line-30"

        with pytest.raises(IPCTimeoutError):
            await transport.send_request({"mode": "slow"}, timeout=0.05)

        with pytest.raises(IPCWorkerCrashError) as crash_info:
            await transport.send_request({"mode": "crash"})
        assert crash_info.value.returncode == 2
        assert "fatal-crash-marker" in crash_info.value.stderr_tail

        recovered = await transport.send_request({"page": {"component": "Recovered"}})
        assert recovered["body"] == "<h1>Recovered</h1>"
        assert transport.restart_count == 1

        with pytest.raises(IPCWorkerCrashError):
            await transport.send_request({"mode": "crash"})

        with pytest.raises(IPCWorkerCrashError, match="exceeded max restarts"):
            await transport.send_request({"page": {"component": "Blocked"}})
    finally:
        await transport.close()


async def test_async_stdio_ssr_client_and_ssr_plugin_circuit_breaker_wiring(tmp_path: Path) -> None:
    """AsyncStdioSSRClient renders over stdio IPC and SSRPlugin registers SSRCircuitBreaker in state and DI."""
    worker_script = tmp_path / "stdio_ssr.py"
    worker_script.write_text(
        "import json, sys\nfor line in sys.stdin:\n    msg = json.loads(line)\n    comp = msg.get('page', {}).get('component', 'None')\n    out = {'id': msg['id'], 'result': {'head': ['<meta name=\"ssr\">'], 'body': f'<div>{comp}</div>'}}\n    sys.stdout.write(json.dumps(out) + '\\n')\n    sys.stdout.flush()",
        encoding="utf-8",
    )

    cfg = SSRConfig(
        mode="stdio",
        sidecar_command=(sys.executable, str(worker_script)),
        timeout=2.0,
        circuit_breaker_enabled=True,
        circuit_breaker_failure_threshold=4,
        circuit_breaker_reset_timeout=15.0,
    )
    plugin = SSRPlugin(cfg, async_mode=True)
    app = Vertebra(plugins=[plugin])

    assert isinstance(plugin.client, AsyncStdioSSRClient)
    assert isinstance(plugin.circuit_breaker, SSRCircuitBreaker)
    assert app.state["ssr_circuit_breaker"] is plugin.circuit_breaker
    assert app.dependency_context is not None
    assert app.dependency_context.solve_sync(SSRCircuitBreaker) is plugin.circuit_breaker
    assert app.dependency_context.solve_sync("ssr_circuit_breaker") is plugin.circuit_breaker

    rendered = await plugin.client.render({"component": "Dashboard"})
    assert rendered.head == ['<meta name="ssr">']
    assert rendered.body == "<div>Dashboard</div>"

    await app.shutdown()
    assert plugin.client.transport.is_running is False


async def test_async_stdio_ssr_client_maps_ipc_timeout_to_ssr_render_timeout() -> None:
    """AsyncStdioSSRClient translates IPCTimeoutError into SSRRenderTimeoutError."""

    class _TimeoutTransport:
        @property
        def is_running(self) -> bool:
            return True

        async def start(self) -> None:
            return None

        async def send_request(self, payload: dict[str, Any], *, timeout: float | None = None) -> dict[str, Any]:
            _ = (payload, timeout)
            raise IPCTimeoutError("timed out")

        async def close(self) -> None:
            return None

    client = AsyncStdioSSRClient(transport=_TimeoutTransport(), timeout=0.1)
    with pytest.raises(SSRRenderTimeoutError):
        await client.render({"component": "SlowPage"})


def test_render_page_shell_escapes_csp_nonce_preventing_attribute_breakout() -> None:
    """render_page_shell HTML-escapes csp_nonce on both data-page and static-props script tags."""
    malicious_nonce = 'abc" onload="alert(1)'
    page = {"component": "Pages/Home", "props": {}, "url": "/", "version": "v1"}
    rendered = render_page_shell(
        page,
        SSRResult(body="<main>ok</main>"),
        csp_nonce=malicious_nonce,
        static_props={"app": "Vertebra"},
    )
    expected_attr = 'nonce="abc&quot; onload=&quot;alert(1)"'
    assert rendered.count(expected_attr) == 2
    assert 'onload="alert(1)"' not in rendered


def test_ssr_client_factories_and_plugin_forward_timeout_ms() -> None:
    """SSRConfig.timeout_ms is forwarded through sync/async client factories and SSRPlugin."""
    with patch("vertebra.framework.frontend.ssr.SyncEmbeddedSSRClient") as mock_sync:
        mock_sync.return_value = MagicMock(spec=SyncEmbeddedSSRClient)
        create_sync_ssr_client(mode="native", entry="/tmp/ssr.js", pool_size=2, timeout_ms=4321)
        mock_sync.assert_called_once_with("/tmp/ssr.js", 2, timeout_ms=4321)

    with patch("vertebra.framework.frontend.ssr.AsyncEmbeddedSSRClient") as mock_async:
        mock_async.return_value = MagicMock(spec=AsyncEmbeddedSSRClient)
        create_async_ssr_client(mode="native", entry="/tmp/ssr.js", pool_size=3, timeout_ms=5432)
        mock_async.assert_called_once_with("/tmp/ssr.js", 3, timeout_ms=5432)

    cfg = SSRConfig(mode="native", entry="/tmp/ssr.js", pool_size=2, timeout_ms=2750)
    with patch("vertebra.framework.frontend.ssr.SyncEmbeddedSSRClient") as mock_sync:
        mock_sync.return_value = MagicMock(spec=SyncEmbeddedSSRClient)
        SyncSSRClient.from_config(cfg)
        mock_sync.assert_called_once_with("/tmp/ssr.js", 2, timeout_ms=2750)

    with patch("vertebra.framework.frontend.ssr.AsyncEmbeddedSSRClient") as mock_async:
        mock_async.return_value = MagicMock(spec=AsyncEmbeddedSSRClient)
        AsyncSSRClient.from_config(cfg)
        mock_async.assert_called_once_with("/tmp/ssr.js", 2, timeout_ms=2750)

    with patch("vertebra.framework.frontend.ssr.AsyncEmbeddedSSRClient") as mock_async:
        mock_async.return_value = MagicMock(spec=AsyncEmbeddedSSRClient)
        SSRPlugin(cfg, async_mode=True)
        mock_async.assert_called_once_with("/tmp/ssr.js", 2, timeout_ms=2750)

    with patch("vertebra.framework.frontend.ssr.SyncEmbeddedSSRClient") as mock_sync:
        mock_sync.return_value = MagicMock(spec=SyncEmbeddedSSRClient)
        SSRPlugin(cfg, async_mode=False)
        mock_sync.assert_called_once_with("/tmp/ssr.js", 2, timeout_ms=2750)


async def test_stdio_ipc_transport_large_payload_cancellation_cleanup_and_reader_recovery(tmp_path: Path) -> None:
    """StdioIPCTransport handles >128 KiB NDJSON lines, cleans _pending on cancel, and respawns after reader failure."""
    with pytest.raises(ValueError, match="max_line_bytes"):
        StdioIPCTransport((sys.executable, "-c", "pass"), max_line_bytes=512)

    worker_script = tmp_path / "ipc_recovery_worker.py"
    worker_script.write_text(
        "import json, os, sys, time\nfor line in sys.stdin:\n    msg = json.loads(line)\n    req_id = msg['id']\n    mode = msg.get('mode', 'echo')\n    if mode == 'large':\n        body = 'X' * int(msg['size'])\n        sys.stdout.write(json.dumps({'id': req_id, 'result': {'body': body, 'pid': os.getpid()}}) + '\\n')\n        sys.stdout.flush()\n    elif mode == 'slow':\n        time.sleep(0.5)\n        sys.stdout.write(json.dumps({'id': req_id, 'result': {'body': 'late', 'pid': os.getpid()}}) + '\\n')\n        sys.stdout.flush()\n    else:\n        sys.stdout.write(json.dumps({'id': req_id, 'result': {'body': 'ok', 'pid': os.getpid()}}) + '\\n')\n        sys.stdout.flush()",
        encoding="utf-8",
    )

    large_transport = StdioIPCTransport(
        (sys.executable, str(worker_script)),
        default_timeout=5.0,
    )
    try:
        large_size = 200 * 1024
        large_res = await large_transport.send_request({"mode": "large", "size": large_size})
        assert len(large_res["body"]) == large_size

        slow_task = asyncio.create_task(large_transport.send_request({"mode": "slow"}, timeout=5.0))
        await asyncio.sleep(0.05)
        assert len(large_transport._pending) == 1
        slow_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await slow_task
        assert len(large_transport._pending) == 0

        after_cancel = await large_transport.send_request({"mode": "echo"})
        assert after_cancel["body"] == "ok"
    finally:
        await large_transport.close()

    bounded_transport = StdioIPCTransport(
        (sys.executable, str(worker_script)),
        default_timeout=3.0,
        max_restarts=2,
        max_line_bytes=2048,
    )

    def _is_running(transport: StdioIPCTransport) -> bool:
        return transport.is_running

    try:
        initial = await bounded_transport.send_request({"mode": "echo"})
        first_pid = initial["pid"]
        assert _is_running(bounded_transport) is True

        with pytest.raises(IPCWorkerCrashError):
            await bounded_transport.send_request({"mode": "large", "size": 8192})

        assert _is_running(bounded_transport) is False
        assert bounded_transport._process is None

        recovered = await bounded_transport.send_request({"mode": "echo"})
        assert recovered["body"] == "ok"
        assert recovered["pid"] != first_pid
        assert bounded_transport.restart_count == 1
        assert _is_running(bounded_transport) is True
    finally:
        await bounded_transport.close()


def test_native_ssr_pool_concurrent_render_invalidate_and_full_key_isolation(tmp_path: Path) -> None:
    """Native SSRPool isolates separator-ambiguous cache keys and supports concurrent render/invalidate calls."""
    native = pytest.importorskip("vertebra.build._native")

    bundle_file = tmp_path / "ssr-concurrent.js"
    bundle_file.write_text(
        """
        globalThis.__ssr_render = function(component, props) {
            return {
                head: ["<title>" + component + "</title>"],
                body: component + "|" + JSON.stringify(props)
            };
        };
        """,
        encoding="utf-8",
    )

    pool = native.SSRPool(str(bundle_file), pool_size=2)
    try:
        res_a = pool.render("a:b", '{"v":"c"}')
        res_b = pool.render("a", '{"v":"b:c"}')
        assert res_a.body == 'a:b|{"v":"c"}'
        assert res_b.body == 'a|{"v":"b:c"}'
        assert pool.cache_len == 2

        thread_count = 6
        barrier = threading.Barrier(thread_count)

        def _worker(idx: int) -> None:
            barrier.wait()
            for step in range(4):
                if idx == 0 and step % 2 == 0:
                    pool.invalidate()
                rendered = pool.render(f"Comp{idx}", f'{{"step":{step}}}')
                assert rendered.body == f'Comp{idx}|{{"step":{step}}}'

        with ThreadPoolExecutor(max_workers=thread_count) as executor:
            futures = [executor.submit(_worker, i) for i in range(thread_count)]
            for future in futures:
                future.result()

        assert pool.generation >= 2
    finally:
        pool.shutdown()


async def test_sidecar_ssr_clients_reuse_pooled_http_client_and_close_on_stop() -> None:
    """SyncSidecarSSRClient and AsyncSidecarSSRClient reuse pooled native HTTP clients and close them on stop/aclose."""
    request_count = 0

    class _Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            nonlocal request_count
            length = int(self.headers.get("Content-Length", "0"))
            _ = self.rfile.read(length)
            request_count += 1
            body = f'{{"head": ["<title>R{request_count}</title>"], "body": "<p>ok-{request_count}</p>"}}'.encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: Any) -> None:
            _ = (format, args)

    server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    port = server.server_address[1]
    thread = threading.Thread(
        target=server.serve_forever,
        kwargs={"poll_interval": 0.01},
        daemon=True,
    )
    thread.start()
    try:
        sync_client = _make_sidecar_client(port=port)
        sync_client._sync_http = None
        r1 = sync_client.render({"component": "Home"})
        rendered_sync: SyncSidecarSSRClient = sync_client
        pool_ref = rendered_sync._sync_http
        assert pool_ref is not None
        r2 = rendered_sync.render({"component": "About"})
        assert rendered_sync._sync_http is pool_ref
        assert r1.body == "<p>ok-1</p>"
        assert r2.body == "<p>ok-2</p>"
        rendered_sync.stop()
        stopped_sync: SyncSidecarSSRClient = rendered_sync
        assert pool_ref.closed is True
        assert stopped_sync._sync_http is None

        async_client = AsyncSidecarSSRClient.__new__(AsyncSidecarSSRClient)
        async_client._port = port
        async_client._process = None
        async_client._entry = "ssr.js"
        async_client._sync_http = None
        async_client._async_http = None
        async_client._stdout_thread = None
        async_client._stderr_thread = None
        ar1 = await async_client.render({"component": "Async1"})
        rendered_async: AsyncSidecarSSRClient = async_client
        async_pool_ref = rendered_async._async_http
        assert async_pool_ref is not None
        ar2 = await rendered_async.render({"component": "Async2"})
        assert rendered_async._async_http is async_pool_ref
        assert ar1.body == "<p>ok-3</p>"
        assert ar2.body == "<p>ok-4</p>"
        await rendered_async.aclose()
        closed_async: AsyncSidecarSSRClient = rendered_async
        assert async_pool_ref.closed is True
        assert closed_async._async_http is None
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2.0)


async def test_stdio_ipc_transport_resets_worker_on_drain_timeout_and_preserves_on_lock_cancel(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """StdioIPCTransport keeps the worker alive on pre-write cancel, and restarts cleanly on mid-drain timeout."""
    worker_script = tmp_path / "echo_worker.py"
    worker_script.write_text(
        "import json, os, sys\n"
        "for raw in sys.stdin:\n"
        "    msg = json.loads(raw)\n"
        "    resp = {'id': msg['id'], 'result': {'pid': os.getpid(), 'tag': msg.get('tag', '')}}\n"
        "    sys.stdout.write(json.dumps(resp) + '\\n')\n"
        "    sys.stdout.flush()\n",
        encoding="utf-8",
    )
    transport = StdioIPCTransport([sys.executable, str(worker_script)], default_timeout=2.0, max_restarts=3)
    try:
        first = await transport.send_request({"tag": "init"})
        first_pid = first["pid"]
        assert transport.is_running is True

        write_lock = transport._get_write_lock()
        await write_lock.acquire()
        waiting_on_lock = asyncio.Event()
        orig_acquire = write_lock.acquire

        async def _tracked_acquire() -> bool:
            waiting_on_lock.set()
            return await orig_acquire()

        monkeypatch.setattr(write_lock, "acquire", _tracked_acquire)
        try:
            blocked_task = asyncio.create_task(transport.send_request({"tag": "blocked"}, timeout=2.0))
            await asyncio.wait_for(waiting_on_lock.wait(), timeout=2.0)
            blocked_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await blocked_task
        finally:
            monkeypatch.setattr(write_lock, "acquire", orig_acquire)
            write_lock.release()

        still_same = await transport.send_request({"tag": "after-lock-cancel"})
        assert still_same["pid"] == first_pid

        proc = transport._process
        assert proc is not None and proc.stdin is not None

        async def _stalled_drain() -> None:
            await asyncio.Event().wait()

        monkeypatch.setattr(proc.stdin, "drain", _stalled_drain)
        with pytest.raises(IPCTimeoutError):
            await transport.send_request({"tag": "stall"}, timeout=0.05)

        after_timeout: StdioIPCTransport = transport
        assert after_timeout.is_running is False
        recovered = await transport.send_request({"tag": "recovered"})
        assert recovered["tag"] == "recovered"
        assert recovered["pid"] != first_pid
        assert transport.restart_count == 1
    finally:
        await transport.close()


def test_ssr_sidecar_drains_large_stdout_and_stderr_without_deadlock(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SyncSidecarSSRClient drains >128 KiB on stdout and stderr pipes without hanging and joins threads on stop."""
    with socket.create_server(("127.0.0.1", 0)) as ready_server:
        ready_port = ready_server.getsockname()[1]
        script = tmp_path / "noisy_ssr_sidecar.py"
        script.write_text(
            "import socket, sys\n"
            "payload = 'y' * 1024\n"
            "for i in range(160):\n"
            "    sys.stdout.write(f'ssr-stdout-{i}: {payload}\\n')\n"
            "    sys.stderr.write(f'ssr-stderr-{i}: {payload}\\n')\n"
            "sys.stdout.flush()\n"
            "sys.stderr.flush()\n"
            f"with socket.create_connection(('127.0.0.1', {ready_port}), timeout=10.0) as sock:\n"
            "    sock.sendall(b'ready')\n"
            "    sock.recv(1)\n",
            encoding="utf-8",
        )
        accepted: list[socket.socket] = []

        def _wait_ready(self: SyncSidecarSSRClient, timeout: float | None = None) -> bool:
            _ = self
            ready_server.settimeout(timeout if timeout is not None else 10.0)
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

        monkeypatch.setattr("vertebra.framework.frontend.ssr.shutil.which", lambda _name: sys.executable)
        monkeypatch.setattr(SyncSidecarSSRClient, "_wait_for_health", _wait_ready)

        client: SyncSidecarSSRClient | None = None
        try:
            client = SyncSidecarSSRClient(str(script), port=ready_port)
            assert client._process is not None
            assert client._stdout_thread is not None
            assert client._stderr_thread is not None
        finally:
            try:
                if client is not None:
                    client.stop()
            finally:
                for conn in accepted:
                    conn.close()

    assert client is not None
    stopped: SyncSidecarSSRClient = client
    assert stopped._process is None
    assert stopped._stdout_thread is None
    assert stopped._stderr_thread is None
    assert len(client.stdout_lines) <= 100
    assert len(client.stderr_lines) <= 100
    assert any(line.startswith("ssr-stdout-159:") for line in client.stdout_lines)
    assert any(line.startswith("ssr-stderr-159:") for line in client.stderr_lines)


def test_ssr_sidecar_startup_failure_reports_stderr_tail_and_cleans_up(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SyncSidecarSSRClient includes captured stderr tail when the sidecar exits during startup."""
    script = tmp_path / "failing_ssr_sidecar.py"
    script.write_text(
        "import sys\nsys.stderr.write('boom-startup-error\\n')\nsys.stderr.flush()\nsys.exit(1)\n",
        encoding="utf-8",
    )
    with socket.create_server(("127.0.0.1", 0)) as probe:
        unused_port = probe.getsockname()[1]

    monkeypatch.setattr("vertebra.framework.frontend.ssr.shutil.which", lambda _name: sys.executable)
    with pytest.raises(RuntimeError, match="boom-startup-error"):
        SyncSidecarSSRClient(str(script), port=unused_port)


@pytest.mark.parametrize(("force", "expected_call"), [(False, "terminate"), (True, "kill")])
def test_ssr_signal_process_falls_back_without_killpg_and_sigkill(
    monkeypatch: pytest.MonkeyPatch,
    force: bool,
    expected_call: str,
) -> None:
    """_signal_process falls back to terminate/kill without os.killpg and to SIGTERM without SIGKILL."""
    calls: list[str] = []

    class _FakeProcess:
        pid = 4321

        def terminate(self) -> None:
            calls.append("terminate")

        def kill(self) -> None:
            calls.append("kill")

    monkeypatch.delattr(os, "killpg", raising=False)
    monkeypatch.delattr(signal, "SIGKILL", raising=False)
    assert SyncSidecarSSRClient._signal_process(cast("Any", _FakeProcess()), force=force) is True
    assert calls == [expected_call]


def test_ssr_signal_process_uses_sigterm_when_sigkill_absent_with_killpg(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_signal_process passes SIGTERM to os.killpg when force=True and signal.SIGKILL is absent."""
    sent: list[tuple[int, int]] = []

    class _FakeProcess:
        pid = 4321

    monkeypatch.delattr(signal, "SIGKILL", raising=False)
    monkeypatch.setattr(os, "getpgid", lambda pid: pid + 1, raising=False)
    monkeypatch.setattr(os, "killpg", lambda pgid, sig: sent.append((pgid, sig)), raising=False)
    assert SyncSidecarSSRClient._signal_process(cast("Any", _FakeProcess()), force=True) is True
    assert sent == [(4322, signal.SIGTERM)]
