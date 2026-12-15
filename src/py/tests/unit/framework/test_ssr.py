"""Tests for SSR execution backends."""

import asyncio
import sys
import threading
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from vertebra._vertebra import Request
from vertebra.framework import Vertebra
from vertebra.framework.app import _make_handler_id
from vertebra.framework.di import TypeDependency
from vertebra.framework.frontend import ssr as ssr_module
from vertebra.framework.frontend.ssr import (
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


def test_ssr_result_basic() -> None:
    r = SSRResult(head=["<title>Test</title>"], body="<div>hello</div>")
    assert r.head == ["<title>Test</title>"]
    assert r.body == "<div>hello</div>"


def test_ssr_result_empty() -> None:
    r = SSRResult(head=[], body="")
    assert r.head == []
    assert r.body == ""


def test_create_ssr_client_no_entry_returns_none() -> None:
    assert create_ssr_client(entry=None) is None


def test_create_ssr_client_empty_entry_returns_none() -> None:
    assert create_ssr_client(entry="") is None


def test_create_ssr_client_native_mode_fallback_on_import_error() -> None:
    with (
        patch("vertebra.framework.frontend.ssr.SyncEmbeddedSSRClient", side_effect=ImportError),
        patch("vertebra.framework.frontend.ssr.SyncSidecarSSRClient") as mock_sidecar,
    ):
        mock_sidecar.return_value = MagicMock()
        client = create_ssr_client(mode="native", entry="/tmp/ssr.js", sidecar_port=19999)
        assert client is not None
        mock_sidecar.assert_called_once_with("/tmp/ssr.js", 19999)


def test_create_ssr_client_sidecar_mode_creates_sidecar() -> None:
    with patch("vertebra.framework.frontend.ssr.SyncSidecarSSRClient") as mock:
        mock.return_value = MagicMock()
        client = create_ssr_client(mode="sidecar", entry="/tmp/ssr.js", sidecar_port=19999)
        assert client is not None
        mock.assert_called_once_with("/tmp/ssr.js", 19999)


def test_create_ssr_client_native_mode_with_init_error_falls_back() -> None:
    with (
        patch("vertebra.framework.frontend.ssr.SyncEmbeddedSSRClient", side_effect=RuntimeError("boom")),
        patch("vertebra.framework.frontend.ssr.SyncSidecarSSRClient") as mock_sidecar,
    ):
        mock_sidecar.return_value = MagicMock()
        client = create_ssr_client(mode="native", entry="/tmp/ssr.js")
        assert client is not None
        mock_sidecar.assert_called_once()


def _make_sidecar_client(port: int = 13714) -> SyncSidecarSSRClient:
    """Create a SyncSidecarSSRClient without starting a process."""
    client = SyncSidecarSSRClient.__new__(SyncSidecarSSRClient)
    client._port = port
    client._process = None
    client._entry = "ssr.js"
    return client


def test_sidecar_ssr_client_base_url() -> None:
    client = _make_sidecar_client()
    assert client._base_url == "http://127.0.0.1:13714"


def test_sidecar_ssr_client_base_url_custom_port() -> None:
    client = _make_sidecar_client(port=9999)
    assert client._base_url == "http://127.0.0.1:9999"


def test_sidecar_ssr_client_stop_already_exited() -> None:
    client = _make_sidecar_client()
    mock_proc = MagicMock()
    mock_proc.poll.return_value = 0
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


@pytest.mark.anyio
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
    spec = compile_handler_spec(app._handlers[_make_handler_id("GET", "/ssr-check")])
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
@pytest.mark.anyio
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


@pytest.mark.anyio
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


@pytest.mark.anyio
async def test_stdio_ipc_transport_correlation_stderr_ring_timeout_and_crash_restart(tmp_path: Path) -> None:
    """StdioIPCTransport correlates NDJSON responses, drains stderr into a 100-line deque, and caps restarts."""
    worker_script = tmp_path / "ndjson_worker.py"
    worker_script.write_text(
        "\n".join(
            [
                "import json, sys, time",
                "for line in sys.stdin:",
                "    msg = json.loads(line)",
                "    req_id = msg['id']",
                "    mode = msg.get('mode', 'ok')",
                "    if mode == 'stderr_burst':",
                "        for i in range(130):",
                "            sys.stderr.write(f'err-line-{i}\\n')",
                "        sys.stderr.flush()",
                "        sys.stdout.write(json.dumps({'id': req_id, 'result': {'body': 'drained'}}) + '\\n')",
                "        sys.stdout.flush()",
                "    elif mode == 'slow':",
                "        time.sleep(0.5)",
                "        sys.stdout.write(json.dumps({'id': req_id, 'result': {'body': 'late'}}) + '\\n')",
                "        sys.stdout.flush()",
                "    elif mode == 'crash':",
                "        sys.stderr.write('fatal-crash-marker\\n')",
                "        sys.stderr.flush()",
                "        sys.exit(2)",
                "    else:",
                "        page = msg.get('page', {})",
                "        comp = page.get('component', 'Unknown')",
                "        sys.stdout.write(json.dumps({'id': req_id, 'result': {'head': ['<title>Stdio</title>'], 'body': f'<h1>{comp}</h1>'}}) + '\\n')",
                "        sys.stdout.flush()",
            ]
        ),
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


@pytest.mark.anyio
async def test_async_stdio_ssr_client_and_ssr_plugin_circuit_breaker_wiring(tmp_path: Path) -> None:
    """AsyncStdioSSRClient renders over stdio IPC and SSRPlugin registers SSRCircuitBreaker in state and DI."""
    worker_script = tmp_path / "stdio_ssr.py"
    worker_script.write_text(
        "\n".join(
            [
                "import json, sys",
                "for line in sys.stdin:",
                "    msg = json.loads(line)",
                "    comp = msg.get('page', {}).get('component', 'None')",
                "    out = {'id': msg['id'], 'result': {'head': ['<meta name=\"ssr\">'], 'body': f'<div>{comp}</div>'}}",
                "    sys.stdout.write(json.dumps(out) + '\\n')",
                "    sys.stdout.flush()",
            ]
        ),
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


@pytest.mark.anyio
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
        mock_sync.return_value = MagicMock()
        create_sync_ssr_client(mode="native", entry="/tmp/ssr.js", pool_size=2, timeout_ms=4321)
        mock_sync.assert_called_once_with("/tmp/ssr.js", 2, timeout_ms=4321)

    with patch("vertebra.framework.frontend.ssr.AsyncEmbeddedSSRClient") as mock_async:
        mock_async.return_value = MagicMock()
        create_async_ssr_client(mode="native", entry="/tmp/ssr.js", pool_size=3, timeout_ms=5432)
        mock_async.assert_called_once_with("/tmp/ssr.js", 3, timeout_ms=5432)

    cfg = SSRConfig(mode="native", entry="/tmp/ssr.js", pool_size=2, timeout_ms=2750)
    with patch("vertebra.framework.frontend.ssr.SyncEmbeddedSSRClient") as mock_sync:
        mock_sync.return_value = MagicMock()
        SyncSSRClient.from_config(cfg)
        mock_sync.assert_called_once_with("/tmp/ssr.js", 2, timeout_ms=2750)

    with patch("vertebra.framework.frontend.ssr.AsyncEmbeddedSSRClient") as mock_async:
        mock_async.return_value = MagicMock()
        AsyncSSRClient.from_config(cfg)
        mock_async.assert_called_once_with("/tmp/ssr.js", 2, timeout_ms=2750)

    with patch("vertebra.framework.frontend.ssr.AsyncEmbeddedSSRClient") as mock_async:
        mock_async.return_value = MagicMock()
        SSRPlugin(cfg, async_mode=True)
        mock_async.assert_called_once_with("/tmp/ssr.js", 2, timeout_ms=2750)

    with patch("vertebra.framework.frontend.ssr.SyncEmbeddedSSRClient") as mock_sync:
        mock_sync.return_value = MagicMock()
        SSRPlugin(cfg, async_mode=False)
        mock_sync.assert_called_once_with("/tmp/ssr.js", 2, timeout_ms=2750)


@pytest.mark.anyio
async def test_stdio_ipc_transport_large_payload_cancellation_cleanup_and_reader_recovery(tmp_path: Path) -> None:
    """StdioIPCTransport handles >128 KiB NDJSON lines, cleans _pending on cancel, and respawns after reader failure."""
    with pytest.raises(ValueError, match="max_line_bytes"):
        StdioIPCTransport((sys.executable, "-c", "pass"), max_line_bytes=512)

    worker_script = tmp_path / "ipc_recovery_worker.py"
    worker_script.write_text(
        "\n".join(
            [
                "import json, os, sys, time",
                "for line in sys.stdin:",
                "    msg = json.loads(line)",
                "    req_id = msg['id']",
                "    mode = msg.get('mode', 'echo')",
                "    if mode == 'large':",
                "        body = 'X' * int(msg['size'])",
                "        sys.stdout.write(json.dumps({'id': req_id, 'result': {'body': body, 'pid': os.getpid()}}) + '\\n')",
                "        sys.stdout.flush()",
                "    elif mode == 'slow':",
                "        time.sleep(0.5)",
                "        sys.stdout.write(json.dumps({'id': req_id, 'result': {'body': 'late', 'pid': os.getpid()}}) + '\\n')",
                "        sys.stdout.flush()",
                "    else:",
                "        sys.stdout.write(json.dumps({'id': req_id, 'result': {'body': 'ok', 'pid': os.getpid()}}) + '\\n')",
                "        sys.stdout.flush()",
            ]
        ),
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
