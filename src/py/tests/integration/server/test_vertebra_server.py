"""End-to-end streaming acceptance tests against live embedded and SHM vertebra-server."""

import contextlib
import json
import os
import socket
import subprocess
import time
from collections.abc import Generator, Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
from websockets.sync.client import connect

from tests.integration.server.conftest import (
    LiveServerHandle,
    _reserve_ephemeral_port,
    http_get,
    http_request,
    kill_process_group,
    launch_vertebra_server,
    recv_until_eof,
    serve_vtb_run,
    spawn_vtb_run,
)


@pytest.mark.parametrize(
    ("route_path", "expected_first", "expected_second"),
    [
        ("/asgi/sse", b"asgi-first", b"asgi-second"),
        ("/rsgi/stream", b"data: rsgi-first\n\n", b"data: rsgi-second\n\n"),
        ("/native/sse", b"data: native-first\n\n", b"data: native-second\n\n"),
    ],
)
def test_vertebra_server_progressive_streaming_before_gate_release(
    live_vertebra_server: LiveServerHandle,
    route_path: str,
    expected_first: bytes,
    expected_second: bytes,
) -> None:
    """Verify first stream chunk arrives over TCP while the async gate remains open."""
    stream_id = f"{live_vertebra_server.topology}-{route_path.strip('/').replace('/', '-')}"
    request_head = (
        f"GET {route_path}?id={stream_id} HTTP/1.1\r\n"
        f"Host: {live_vertebra_server.host}:{live_vertebra_server.port}\r\n"
        "Accept: text/event-stream\r\n"
        "Connection: close\r\n\r\n"
    ).encode("ascii")

    with socket.create_connection((live_vertebra_server.host, live_vertebra_server.port), timeout=5.0) as stream_sock:
        stream_sock.settimeout(5.0)
        stream_sock.sendall(request_head)

        received_before_gate = _recv_until_contains(stream_sock, expected_first)
        assert received_before_gate.startswith(b"HTTP/1.1 200")
        header_part = received_before_gate.split(b"\r\n\r\n", 1)[0].lower()
        assert b"content-type: text/event-stream" in header_part
        assert expected_second not in received_before_gate

        _release_gate(live_vertebra_server, stream_id)

        remaining = recv_until_eof(stream_sock)
        combined = received_before_gate + remaining
        assert expected_second in combined


def _recv_until_contains(sock: socket.socket, marker: bytes) -> bytes:
    """Read from sock until marker appears in the accumulated byte stream."""
    buf = bytearray()
    while marker not in buf:
        chunk = sock.recv(4096)
        if not chunk:
            msg = f"Socket closed before marker {marker!r} arrived; received={bytes(buf)!r}"
            raise AssertionError(msg)
        buf.extend(chunk)
    return bytes(buf)


def _release_gate(handle: LiveServerHandle, stream_id: str) -> None:
    """Open the server-side asyncio.Event gate for stream_id over a separate HTTP connection."""
    req = (
        f"POST /gate/open?id={stream_id} HTTP/1.1\r\n"
        f"Host: {handle.host}:{handle.port}\r\n"
        "Content-Length: 0\r\n"
        "Connection: close\r\n\r\n"
    ).encode("ascii")
    with socket.create_connection((handle.host, handle.port), timeout=5.0) as gate_sock:
        gate_sock.settimeout(5.0)
        gate_sock.sendall(req)
        resp = recv_until_eof(gate_sock)
        assert resp.startswith(b"HTTP/1.1 200"), f"Gate release failed: {resp!r}"
        assert b"opened" in resp


_FAILING_LIFESPAN_MODULE = (
    "async def app(scope, receive, send):\n"
    "    if scope['type'] == 'lifespan':\n"
    "        await receive()\n"
    "        await send({'type': 'lifespan.startup.failed', 'message': 'startup broken'})\n"
    "        return\n"
    "    await send({'type': 'http.response.start', 'status': 200, 'headers': []})\n"
    "    await send({'type': 'http.response.body', 'body': b'ok', 'more_body': False})\n"
)

_HEALTH_ONLY_MODULE = (
    "from vertebra.framework import Vertebra\n"
    "\n"
    "app = Vertebra()\n"
    "\n"
    "\n"
    "@app.get('/health')\n"
    "def health() -> bytes:\n"
    "    return b'ok'\n"
)


def _healthy_server_stderr(tmp_path: Path, topology: str, extra_env: dict[str, str]) -> str:
    """Run a health-only app until ``/health`` answers, stop it, and return everything written to ``stderr``."""
    with serve_vtb_run(tmp_path, topology, "logging_probe_app", _HEALTH_ONLY_MODULE, extra_env) as run:
        pass
    stderr = (tmp_path / "stderr.log").read_text(encoding="utf-8")
    assert run.healthy, f"vertebra-server ({topology}) never became healthy; stderr={stderr}"
    return stderr


_LIFECYCLE_MODULE = """\
import os
from pathlib import Path

from vertebra import Vertebra, get
from vertebra._vertebra import Request, Response
from vertebra.framework.middleware import NextHandler

MARKERS = Path(os.environ["LIFECYCLE_MARKER_DIR"])


class Refused(Exception):
    pass


async def tag_response(request: Request, call_next: NextHandler) -> Response:
    response = await call_next(request)
    response.append_header("x-lifecycle-mw", "ran")
    return response


def refused(request: Request, exc: Refused) -> dict[str, str]:
    return {"handled": "refused"}


@get("/health")
def health() -> bytes:
    return b"ok"


@get("/boot")
def boot() -> bytes:
    return app.state["boot"].encode()


@get("/refuse")
def refuse() -> bytes:
    raise Refused


async def on_start() -> None:
    app.state["boot"] = "booted"
    (MARKERS / "startup").write_text(str(os.getpid()))


async def on_stop() -> None:
    (MARKERS / "shutdown").write_text(str(os.getpid()))


sub = Vertebra()
sub.on_startup(lambda: (MARKERS / "sub-startup").write_text("1"))
app = Vertebra(
    route_handlers=[health, boot, refuse],
    middleware=[tag_response],
    exception_handlers={Refused: refused},
    on_startup=[on_start],
    on_shutdown=[on_stop],
)
app.mount("/sub", sub)
"""


@pytest.mark.parametrize("topology", ["embedded", "shm"])
def test_vertebra_server_runs_app_lifecycle_and_middleware(tmp_path: Path, topology: str) -> None:
    """``vtb run`` starts apps, applies middleware/handlers, and drains on SIGTERM."""
    markers = tmp_path / "markers"
    markers.mkdir()
    with serve_vtb_run(
        tmp_path, topology, "lifecycle_app", _LIFECYCLE_MODULE, {"LIFECYCLE_MARKER_DIR": str(markers)}
    ) as run:
        boot_head, boot_body = http_get(run.port, "/boot")
        refuse_head, refuse_body = http_get(run.port, "/refuse")
    stderr = (tmp_path / "stderr.log").read_text(encoding="utf-8")

    assert (boot_head.split(b"\r\n")[0], boot_body) == (b"http/1.1 200 ok", b"booted"), stderr
    assert b"x-lifecycle-mw: ran" in boot_head, stderr
    assert b"x-lifecycle-mw: ran" in refuse_head, stderr
    assert json.loads(refuse_body) == {"handled": "refused"}, stderr
    assert (markers / "sub-startup").exists(), stderr
    assert (markers / "shutdown").read_text() == (markers / "startup").read_text(), stderr
    assert run.proc.returncode == 0, stderr


@pytest.mark.parametrize("topology", ["embedded", "shm"])
def test_vertebra_server_aborts_startup_when_lifespan_fails(
    tmp_path: Path,
    topology: str,
) -> None:
    """Embedded and SHM topologies exit ``78`` with one root-cause traceback when lifespan startup fails."""
    port = _reserve_ephemeral_port()
    proc = spawn_vtb_run(tmp_path, topology, "failing_lifespan_app", _FAILING_LIFESPAN_MODULE, port, {})
    try:
        proc.wait(timeout=10.0)
    except subprocess.TimeoutExpired:
        kill_process_group(proc)
        proc.wait()
        msg = f"vertebra-server ({topology}) hung or respawned infinitely on failing lifespan"
        raise AssertionError(msg) from None

    stdout = (tmp_path / "stdout.log").read_text(encoding="utf-8")
    stderr = (tmp_path / "stderr.log").read_text(encoding="utf-8")
    combined_output = f"{stdout}\n{stderr}"
    assert proc.returncode == 78, f"Expected exit 78 for {topology}; stdout={stdout} stderr={stderr}"
    assert "No module named '_socket'" not in combined_output
    assert "startup broken" in combined_output
    assert combined_output.count("Traceback (most recent call last):") == 1, combined_output
    assert 'Error: "' not in combined_output
    assert "SHM worker exited with permanent startup failure" not in combined_output
    assert "embedded Python worker thread terminated unexpectedly" not in combined_output
    assert "Python worker thread 0 failed" not in combined_output


@pytest.mark.parametrize("topology", ["embedded", "shm"])
def test_vertebra_server_aborts_startup_before_lifespan_when_app_import_fails(
    tmp_path: Path,
    topology: str,
) -> None:
    """A module that raises on import exits ``78`` with one traceback and no Rust ``Error:`` wrapper line."""
    port = _reserve_ephemeral_port()
    source = "raise RuntimeError('import exploded')\n"
    proc = spawn_vtb_run(tmp_path, topology, "failing_import_lifespan_app", source, port, {})
    try:
        proc.wait(timeout=10.0)
    except subprocess.TimeoutExpired:
        kill_process_group(proc)
        proc.wait()
        msg = f"vertebra-server ({topology}) hung on failing app import"
        raise AssertionError(msg) from None

    stdout = (tmp_path / "stdout.log").read_text(encoding="utf-8")
    stderr = (tmp_path / "stderr.log").read_text(encoding="utf-8")
    combined_output = f"{stdout}\n{stderr}"
    assert proc.returncode == 78, f"Expected exit 78 for {topology}; stdout={stdout} stderr={stderr}"
    assert "import exploded" in combined_output
    assert combined_output.count("Traceback (most recent call last):") == 1, combined_output
    assert 'Error: "' not in combined_output


@pytest.mark.parametrize("topology", ["embedded", "shm"])
@pytest.mark.parametrize(
    ("level", "expect_startup_line"),
    [("info", True), ("warning", False)],
)
def test_vertebra_server_logging_level_controls_rust_startup_line(
    tmp_path: Path,
    topology: str,
    level: str,
    expect_startup_line: bool,
) -> None:
    """``VERTEBRA_LOG_LEVEL`` drives Rust tracing on ``stderr`` when ``RUST_LOG`` is unset."""
    stderr = _healthy_server_stderr(tmp_path, topology, {"VERTEBRA_LOG_LEVEL": level})
    assert ("vertebra-server starting" in stderr) is expect_startup_line, stderr


@pytest.mark.parametrize("topology", ["embedded", "shm"])
def test_vertebra_server_logging_json_format_emits_json_rust_lines(
    tmp_path: Path,
    topology: str,
) -> None:
    """``VERTEBRA_LOG_FORMAT=json`` makes Rust tracing lines on ``stderr`` parse as JSON objects."""
    stderr = _healthy_server_stderr(tmp_path, topology, {"VERTEBRA_LOG_LEVEL": "info", "VERTEBRA_LOG_FORMAT": "json"})
    startup_lines = [line for line in stderr.splitlines() if "vertebra-server starting" in line]
    assert startup_lines, stderr
    records = [json.loads(line) for line in startup_lines]
    assert all(isinstance(record, dict) for record in records)
    assert records[0]["level"] == "INFO"
    assert records[0]["fields"]["message"] == "vertebra-server starting"


_HUB_FIXTURE_MODULE = """
from vertebra._vertebra import TopicSubscription, sse_drain_detached, sse_open_topic, sse_publish
from vertebra.agent.core.sse import SseFrame, SseStreamBroker
from vertebra.framework.realtime.streams import scoped_topic
from vertebra.framework import Vertebra

app = Vertebra()


@app.get("/health")
def health() -> bytes:
    return b"ok"


@app.get("/hub/stream/{name}")
async def hub_stream(name: str, owner: str = "o", cursor: str = "", cap: int = 8) -> object:
    topic = scoped_topic("test", name)
    sse_open_topic(topic, owner=owner, replay_capacity=cap)
    return (
        200,
        {"x-hub": "1"},
        TopicSubscription(
            topic,
            replay="cursor" if cursor else "live",
            cursor=cursor,
            owner=owner,
            prelude=b": hello\\n\\n",
            max_owner_streams=2,
            rejection=(503, b'{"error":"full"}'),
            notify_detach=True,
        ),
    )


@app.post("/hub/publish/{name}")
async def hub_publish(name: str, id: str, data: str, terminal: int = 0, burst: int = 0) -> bytes:
    topic = scoped_topic("test", name)
    if burst:
        for index in range(burst):
            sse_publish(topic, f"{id}-{index}", "", b"x")
    else:
        sse_publish(topic, id, "", data.encode("utf-8"), terminal=bool(terminal))
    return b"ok"


_PY_BROKER = SseStreamBroker()


@app.get("/py/stream/{name}")
async def py_stream(name: str) -> object:
    stream = _PY_BROKER.attach(name, prelude=[SseFrame(data=b"ready")], heartbeat_seconds=0.05)
    return (200, {"content-type": "text/event-stream"}, stream)


@app.post("/py/publish/{name}")
async def py_publish(name: str, id: str) -> bytes:
    _PY_BROKER.publish(name, SseFrame(id=id, data=b"v"), terminal=True)
    return b"ok"


@app.get("/hub/detached")
def hub_detached() -> bytes:
    return ",".join(sse_drain_detached()).encode("utf-8")
"""


@pytest.fixture(scope="module", params=["embedded", "shm"])
def hub_server(request: pytest.FixtureRequest, tmp_path_factory: pytest.TempPathFactory) -> Iterator[LiveServerHandle]:
    """Run the hub fixture app on vertebra-server in each topology."""
    with launch_vertebra_server(
        _HUB_FIXTURE_MODULE,
        str(request.param),
        tmp_path_factory,
        extra_env={"VERTEBRA_PUBLIC_REALTIME": "1"},
    ) as handle:
        yield handle


def _http(handle: LiveServerHandle, method: str, target: str) -> bytes:
    """Send one request on a fresh connection and return the whole response."""
    with socket.create_connection((handle.host, handle.port), timeout=5.0) as sock:
        sock.settimeout(5.0)
        sock.sendall(
            f"{method} {target} HTTP/1.1\r\nHost: {handle.host}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".encode()
        )
        return recv_until_eof(sock)


def _publish(handle: LiveServerHandle, name: str, event_id: str, data: str, *, terminal: bool = False) -> None:
    response = _http(handle, "POST", f"/hub/publish/{name}?id={event_id}&data={data}&terminal={int(terminal)}")
    assert response.startswith(b"HTTP/1.1 200"), response


@contextlib.contextmanager
def _hub_stream(handle: LiveServerHandle, target: str) -> Generator[socket.socket]:
    sock = socket.create_connection((handle.host, handle.port), timeout=5.0)
    sock.settimeout(5.0)
    sock.sendall(
        f"GET {target} HTTP/1.1\r\nHost: {handle.host}\r\nAccept: text/event-stream\r\nConnection: close\r\n\r\n".encode()
    )
    try:
        yield sock
    finally:
        sock.close()


def _sse_body(raw: bytes) -> bytes:
    """Return the event bytes of a chunked SSE response, without status line, headers, or chunk framing."""
    body = raw.split(b"\r\n\r\n", 1)[1] if raw.startswith(b"HTTP/") else raw
    out = bytearray()
    while body:
        size_line, sep, rest = body.partition(b"\r\n")
        if not sep or len(rest) < int(size_line, 16):
            break
        size = int(size_line, 16)
        out += rest[:size]
        body = rest[size + 2 :]
    return bytes(out)


def _recv_events_until(sock: socket.socket, marker: bytes, seed: bytes = b"") -> bytes:
    """Read until the de-chunked event bytes contain ``marker``; return all raw bytes read."""
    buf = bytearray(seed)
    while marker not in _sse_body(bytes(buf)):
        chunk = sock.recv(4096)
        if not chunk:
            msg = f"Socket closed before {marker!r}; received={bytes(buf)!r}"
            raise AssertionError(msg)
        buf.extend(chunk)
    return bytes(buf)


def _stream_name(handle: LiveServerHandle, label: str) -> str:
    return f"{handle.topology}-{label}-{time.monotonic_ns()}"


def test_hub_stream_delivers_prelude_then_published_events(hub_server: LiveServerHandle) -> None:
    """A hub stream sends its prelude, then events published from separate requests, with SSE headers."""
    name = _stream_name(hub_server, "order")
    with _hub_stream(hub_server, f"/hub/stream/{name}") as sock:
        head = _recv_until_contains(sock, b": hello\n\n")
        headers = head.split(b"\r\n\r\n", 1)[0].lower()
        assert head.startswith(b"HTTP/1.1 200")
        assert b"content-type: text/event-stream" in headers
        assert b"x-hub: 1" in headers
        assert b"content-length" not in headers
        for index in range(3):
            _publish(hub_server, name, f"e{index}", f"v{index}")
        body = _sse_body(_recv_events_until(sock, b"data: v2\n\n", head))
        assert body == b": hello\n\nid: e0\ndata: v0\n\nid: e1\ndata: v1\n\nid: e2\ndata: v2\n\n"


def test_hub_stream_replays_after_cursor_and_terminal_closes(hub_server: LiveServerHandle) -> None:
    """A reconnect replays after its cursor; a terminal event ends the stream without a client close."""
    name = _stream_name(hub_server, "replay")
    with _hub_stream(hub_server, f"/hub/stream/{name}") as sock:
        _recv_until_contains(sock, b": hello\n\n")
        for index in range(1, 5):
            _publish(hub_server, name, str(index), f"v{index}")
        _recv_events_until(sock, b"data: v4\n\n")
    with _hub_stream(hub_server, f"/hub/stream/{name}?cursor=2") as sock:
        raw = _recv_events_until(sock, b"data: v4\n\n")
        assert _sse_body(raw) == b": hello\n\nid: 3\ndata: v3\n\nid: 4\ndata: v4\n\n"
        _publish(hub_server, name, "5", "done", terminal=True)
        rest = recv_until_eof(sock)
        assert _sse_body(raw + rest).endswith(b"id: 5\ndata: done\n\n")


def test_hub_stream_signals_replay_window_exceeded(hub_server: LiveServerHandle) -> None:
    """A cursor that fell out of the ring yields the resync frame and the stream ends."""
    name = _stream_name(hub_server, "window")
    with _hub_stream(hub_server, f"/hub/stream/{name}") as sock:
        _recv_until_contains(sock, b": hello")
        response = _http(hub_server, "POST", f"/hub/publish/{name}?id=b&data=x&burst=20")
        assert response.startswith(b"HTTP/1.1 200")
        _recv_events_until(sock, b"id: b-19\n")
    with _hub_stream(hub_server, f"/hub/stream/{name}?cursor=b-0") as sock:
        body = _sse_body(recv_until_eof(sock))
    assert body == b": hello\n\nevent: resync\ndata:\n\n"


def test_hub_owner_limit_and_other_owner(hub_server: LiveServerHandle) -> None:
    """A third stream for one owner gets the 503 body; another owner on the topic gets 404."""
    name = _stream_name(hub_server, "owner")
    with (
        _hub_stream(hub_server, f"/hub/stream/{name}?owner=lim") as first,
        _hub_stream(hub_server, f"/hub/stream/{name}?owner=lim") as second,
    ):
        _recv_until_contains(first, b": hello")
        _recv_until_contains(second, b": hello")
        third = _http(hub_server, "GET", f"/hub/stream/{name}?owner=lim")
        assert third.startswith(b"HTTP/1.1 503")
        assert third.endswith(b'{"error":"full"}')
        other = _http(hub_server, "GET", f"/hub/stream/{name}?owner=someone-else")
        assert other.startswith(b"HTTP/1.1 404")


def test_hub_detach_notice_reaches_worker(hub_server: LiveServerHandle) -> None:
    """Closing a hub stream queues a detach notice that the worker drains."""
    name = _stream_name(hub_server, "detach")
    with _hub_stream(hub_server, f"/hub/stream/{name}") as sock:
        _recv_until_contains(sock, b": hello")
    deadline = time.monotonic() + 10.0
    seen = b""
    while time.monotonic() < deadline:
        seen += _http(hub_server, "GET", "/hub/detached").split(b"\r\n\r\n", 1)[1]
        if f"test:{name}".encode() in seen:
            return
        time.sleep(0.05)
    msg = f"detach notice for {name} never reached the worker: {seen!r}"
    raise AssertionError(msg)


def test_public_sse_route_cannot_read_scoped_topic_and_u2028_is_one_line(hub_server: LiveServerHandle) -> None:
    """The public SSE route never sees scoped events, and U+2028 stays inside one data line."""
    name = _stream_name(hub_server, "public")
    with (
        _hub_stream(hub_server, f"/hub/stream/{name}") as scoped,
        _hub_stream(hub_server, f"/__vertebra/sse/test:{name}") as public,
    ):
        _recv_until_contains(scoped, b": hello")
        _publish(hub_server, name, "u", "a%E2%80%A8b")
        body = _sse_body(_recv_events_until(scoped, b"data: a\xe2\x80\xa8b\n\n"))
        assert body.endswith(b"id: u\ndata: a\xe2\x80\xa8b\n\n")
        public.settimeout(0.5)
        with contextlib.suppress(TimeoutError, socket.timeout):
            leaked = public.recv(65536)
            assert b"id: u" not in leaked


_A2A_FIXTURE_MODULE = """
import asyncio

from vertebra.agent.a2a import A2AConfig, AgentCard
from vertebra.agent.a2a.models import Artifact, Message, TaskStatus
from vertebra.agent.core.schema import tool
from vertebra.agent.mcp.models import MCPConfig
from vertebra.agent.plugin import AgentPlugin, AgentPluginConfig
from vertebra.agent.runtime import AgentRuntime, ModelDelta
from vertebra.framework import Vertebra


async def execute(message: Message, context_id: str | None, task_id: str) -> tuple[TaskStatus, tuple[Artifact, ...]]:
    if message.message_id.startswith("slow-"):
        await asyncio.sleep(0.2)
    return TaskStatus(state="completed"), ()


class ScriptedProvider:
    async def stream_chat(self, messages, tools, system_instruction, *, context=None):
        for index in range(5):
            yield ModelDelta(event_type="delta", text=f"chunk {index}")


plugin = AgentPlugin(
    AgentPluginConfig(
        mcp=MCPConfig(allowed_hosts=("127.0.0.1",)),
        a2a=A2AConfig(agent_card=AgentCard(name="live-a2a")),
        runtime=AgentRuntime(model_provider=ScriptedProvider()),
    )
)
plugin.a2a_service.executor = execute
app = Vertebra()


@app.get("/health")
def health() -> bytes:
    return b"ok"


@app.post("/mcp-tools/{name}")
def add_tool(name: str) -> bytes:
    @tool(name=name)
    def added() -> str:
        return name

    plugin.mcp_registry.register_tool(added)
    return b"ok"


plugin.mount_native(app)
"""


@pytest.fixture(scope="module", params=["embedded", "shm"])
def a2a_server(request: pytest.FixtureRequest, tmp_path_factory: pytest.TempPathFactory) -> Iterator[LiveServerHandle]:
    """Run a plain native A2A app on vertebra-server in each topology."""
    with launch_vertebra_server(_A2A_FIXTURE_MODULE, str(request.param), tmp_path_factory) as handle:
        yield handle


def test_a2a_jsonrpc_send_message_replies_on_live_server(a2a_server: LiveServerHandle) -> None:
    """A JSON-RPC SendMessage on a live server completes the task and answers within the timeout."""
    body = (
        b'{"jsonrpc":"2.0","id":"req","method":"SendMessage","params":{"message":'
        b'{"role":"ROLE_USER","messageId":"live-m1","parts":[{"text":"hello"}]}}}'
    )
    with socket.create_connection((a2a_server.host, a2a_server.port), timeout=10.0) as sock:
        sock.settimeout(10.0)
        sock.sendall(
            (
                f"POST /a2a HTTP/1.1\r\nHost: {a2a_server.host}\r\nContent-Type: application/json\r\n"
                f"A2A-Version: 1.0\r\nContent-Length: {len(body)}\r\nConnection: close\r\n\r\n"
            ).encode()
            + body
        )
        response = recv_until_eof(sock)
    assert response.startswith(b"HTTP/1.1 200"), response
    assert b'"id":"req"' in response
    assert b"TASK_STATE_COMPLETED" in response


def _post_json(handle: LiveServerHandle, path: str, body: bytes, extra: dict[str, str] | None = None) -> socket.socket:
    """Send a JSON POST and return the open socket."""
    head = "".join(f"{key}: {value}\r\n" for key, value in (extra or {}).items())
    sock = socket.create_connection((handle.host, handle.port), timeout=10.0)
    sock.settimeout(10.0)
    sock.sendall(
        (
            f"POST {path} HTTP/1.1\r\nHost: {handle.host}\r\nContent-Type: application/json\r\n{head}"
            f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n"
        ).encode()
        + body
    )
    return sock


def test_a2a_v1_streaming_message_over_hub(a2a_server: LiveServerHandle) -> None:
    """A v1.0 JSON-RPC SendStreamingMessage streams the snapshot, then events, and ends at the terminal state."""
    body = (
        b'{"jsonrpc":"2.0","id":"s1","method":"SendStreamingMessage","params":{"message":'
        b'{"role":"ROLE_USER","messageId":"slow-1","parts":[{"text":"hello"}]}}}'
    )
    with _post_json(a2a_server, "/a2a", body, {"A2A-Version": "1.0", "Accept": "text/event-stream"}) as sock:
        raw = recv_until_eof(sock)
    assert raw.startswith(b"HTTP/1.1 200"), raw
    events = [line for line in _sse_body(raw).split(b"\n") if line.startswith(b"data: ")]
    assert b"TASK_STATE_WORKING" in events[0]
    assert all(b'"id":"s1"' in event for event in events)
    assert b"TASK_STATE_COMPLETED" in events[-1]


def test_mcp_listen_stream_over_hub(a2a_server: LiveServerHandle) -> None:
    """A subscriptions/listen stream starts with the acknowledgement and then receives a list_changed notification."""
    from vertebra.agent.mcp.client import mcp_request_headers
    from vertebra.agent.mcp.protocol import stateless_request_meta
    from vertebra.utils.serializers import encode_json_bytes

    frame = {
        "jsonrpc": "2.0",
        "id": 5,
        "method": "subscriptions/listen",
        "params": {"_meta": stateless_request_meta(), "notifications": {"toolsListChanged": True}},
    }
    request_headers = {**mcp_request_headers(frame), "Accept": "application/json, text/event-stream"}
    with _post_json(a2a_server, "/mcp", encode_json_bytes(frame), request_headers) as sock:
        first = _recv_events_until(sock, b"notifications/subscriptions/acknowledged")
        assert first.startswith(b"HTTP/1.1 200"), first
        name = f"live_{a2a_server.topology}_{time.monotonic_ns()}"
        assert _http(a2a_server, "POST", f"/mcp-tools/{name}").startswith(b"HTTP/1.1 200")
        raw = _recv_events_until(sock, b"notifications/tools/list_changed", first)
    assert b'"io.modelcontextprotocol/subscriptionId":5' in _sse_body(raw)


def _get_stream(handle: LiveServerHandle, target: str, last_event_id: str = "") -> bytes:
    cursor = f"Last-Event-ID: {last_event_id}\r\n" if last_event_id else ""
    with socket.create_connection((handle.host, handle.port), timeout=10.0) as sock:
        sock.settimeout(10.0)
        sock.sendall(
            f"GET {target} HTTP/1.1\r\nHost: {handle.host}\r\nAccept: text/event-stream\r\n{cursor}"
            "Connection: close\r\n\r\n".encode()
        )
        return _sse_body(recv_until_eof(sock))


def test_controller_turn_stream_over_hub(a2a_server: LiveServerHandle) -> None:
    """A queued turn streams to its terminal frame; a reconnect with Last-Event-ID reads only later frames."""
    with _post_json(a2a_server, "/agent/turns/async", b'{"message":"hello"}') as sock:
        ticket = recv_until_eof(sock)
    assert ticket.startswith(b"HTTP/1.1 202"), ticket
    stream_url = ticket.split(b'"stream_url":"', 1)[1].split(b'"', 1)[0].decode()
    everything = _get_stream(a2a_server, stream_url)
    assert b"event: done\n" in everything
    frames = [frame for frame in everything.split(b"\n\n") if frame]
    later = [frame for frame in _get_stream(a2a_server, stream_url, "2").split(b"\n\n") if frame]
    assert later == frames[2:]


def test_hub_burst_keeps_order_under_slow_reader(hub_server: LiveServerHandle) -> None:
    """A 2,000-event burst to a slow reader arrives in order, or as an in-order prefix ending in the resync frame."""
    name = _stream_name(hub_server, "burst")
    with _hub_stream(hub_server, f"/hub/stream/{name}?cap=4096") as sock:
        _recv_until_contains(sock, b": hello")
        assert _http(hub_server, "POST", f"/hub/publish/{name}?id=b&data=x&burst=2000").startswith(b"HTTP/1.1 200")
        buf = bytearray()
        body = b""
        while True:
            time.sleep(0.0005)
            chunk = sock.recv(1024)
            buf.extend(chunk)
            body = _sse_body(bytes(buf))
            if b"id: b-1999\n" in body or b"event: resync" in body or not chunk:
                break
    ids = [int(line.removeprefix(b"id: b-")) for line in body.split(b"\n") if line.startswith(b"id: b-")]
    assert ids == list(range(len(ids)))
    assert len(ids) == 2000 or body.endswith(b"event: resync\ndata:\n\n")


def test_python_broker_stream_keeps_alive_and_delivers_on_native_route(hub_server: LiveServerHandle) -> None:
    """A Python-broker stream on a native route sends keepalives while idle, then the published terminal event."""
    name = _stream_name(hub_server, "py")
    with _hub_stream(hub_server, f"/py/stream/{name}") as sock:
        raw = _recv_events_until(sock, b": keepalive\n\n")
        assert _http(hub_server, "POST", f"/py/publish/{name}?id=p1").startswith(b"HTTP/1.1 200")
        body = _sse_body(raw + recv_until_eof(sock))
    assert body.startswith(b"data: ready\n\n: keepalive\n\n")
    assert body.endswith(b"id: p1\ndata: v\n\n")


_SYNC_ROUTES_WITH_WEBSOCKET_MODULE = """
from vertebra import Vertebra, WebSocket

app = Vertebra()


@app.get("/health")
def health() -> str:
    return "ok"


@app.websocket("/ws")
async def echo(socket: WebSocket) -> None:
    await socket.accept()
    message = await socket.receive_text()
    await socket.send_text(f"echo:{message}")
    await socket.close()
"""


@pytest.mark.parametrize("topology", ["embedded", "shm"])
def test_vertebra_server_serves_native_websocket_route_beside_sync_http_routes(
    tmp_path: Path,
    topology: str,
) -> None:
    """A native WebSocket route completes its handshake when every HTTP route of the app is sync."""
    with serve_vtb_run(tmp_path, topology, "sync_routes_websocket_app", _SYNC_ROUTES_WITH_WEBSOCKET_MODULE) as run:
        assert run.healthy, (tmp_path / "stderr.log").read_text(encoding="utf-8")
        with connect(f"ws://127.0.0.1:{run.port}/ws", open_timeout=5.0) as client:
            client.send("hi")
            assert client.recv(timeout=5.0) == "echo:hi"


_SHM_BACKPRESSURE_MODULE = """
import asyncio
import time
from collections.abc import AsyncIterator

from vertebra import Vertebra

app = Vertebra()

_STATE = {
    "produced": 0,
    "completed": False,
    "cancel_closed_at": 0.0,
}


@app.get("/health")
def health() -> str:
    return "ok"


@app.get("/slow-stream")
async def slow_stream() -> tuple[int, dict[str, str], AsyncIterator[bytes]]:
    _STATE["produced"] = 0
    _STATE["completed"] = False

    async def _gen() -> AsyncIterator[bytes]:
        for idx in range(64):
            _STATE["produced"] = idx + 1
            yield f"{idx:04d}:".encode() + (b"x" * 262139)
        _STATE["completed"] = True

    return (
        200,
        {"content-type": "application/octet-stream"},
        _gen(),
    )


@app.get("/cancel-stream")
async def cancel_stream() -> tuple[int, dict[str, str], AsyncIterator[bytes]]:
    _STATE["cancel_closed_at"] = 0.0

    async def _gen() -> AsyncIterator[bytes]:
        try:
            yield b"first-chunk\\n"
            await asyncio.Event().wait()
        finally:
            _STATE["cancel_closed_at"] = time.monotonic()

    return (
        200,
        {"content-type": "text/plain"},
        _gen(),
    )


@app.get("/state")
def get_state() -> dict[str, object]:
    return {
        "produced": _STATE["produced"],
        "completed": _STATE["completed"],
        "cancel_closed": _STATE["cancel_closed_at"] > 0.0,
    }
"""


def test_vertebra_server_shm_slow_consumer_and_prompt_disconnect(tmp_path: Path) -> None:
    """Verify SHM slow-reader backpressure without 500 overflow, sibling concurrency, and prompt cancel."""
    with serve_vtb_run(
        tmp_path,
        "shm",
        "shm_backpressure_app",
        _SHM_BACKPRESSURE_MODULE,
        extra_env={"VERTEBRA_STREAM_QUEUE_DEPTH": "2"},
    ) as run:
        assert run.healthy, (tmp_path / "stderr.log").read_text(encoding="utf-8")

        slow_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        slow_sock.settimeout(5.0)
        slow_sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1024)
        slow_sock.connect(("127.0.0.1", run.port))
        with slow_sock:
            slow_sock.sendall(
                f"GET /slow-stream HTTP/1.1\r\nHost: 127.0.0.1:{run.port}\r\nConnection: close\r\n\r\n".encode()
            )
            first_bytes = _recv_until_contains(slow_sock, b"0000:")
            assert first_bytes.startswith(b"HTTP/1.1 200")

            health_head, health_body = http_get(run.port, "/health")
            assert health_head.startswith(b"http/1.1 200")
            assert health_body == b"ok"

            time.sleep(0.05)
            _, state_raw = http_get(run.port, "/state")
            state = json.loads(state_raw)
            assert 1 <= state["produced"] < 64, f"expected generator to pause under slow reader, got {state}"

            rest = bytearray(first_bytes)
            while True:
                piece = slow_sock.recv(65536)
                if not piece:
                    break
                rest.extend(piece)

        head, wire_rest = bytes(rest).split(b"\r\n\r\n", 1)
        assert head.startswith(b"HTTP/1.1 200")
        decoded = bytearray()
        if b"transfer-encoding: chunked" in head.lower():
            pos = 0
            while True:
                crlf = wire_rest.find(b"\r\n", pos)
                if crlf == -1:
                    break
                size = int(wire_rest[pos:crlf].split(b";", 1)[0], 16)
                pos = crlf + 2
                if size == 0:
                    break
                decoded.extend(wire_rest[pos : pos + size])
                pos += size + 2
        else:
            decoded.extend(wire_rest)

        expected = b"".join(f"{idx:04d}:".encode() + (b"x" * 262139) for idx in range(64))
        assert bytes(decoded) == expected

        with socket.create_connection(("127.0.0.1", run.port), timeout=5.0) as cancel_sock:
            cancel_sock.settimeout(5.0)
            cancel_sock.sendall(
                f"GET /cancel-stream HTTP/1.1\r\nHost: 127.0.0.1:{run.port}\r\nConnection: close\r\n\r\n".encode()
            )
            _recv_until_contains(cancel_sock, b"first-chunk")
            disconnected_at = time.monotonic()

        deadline = time.monotonic() + 0.4
        closed_observed = False
        while time.monotonic() < deadline:
            _, state_raw = http_get(run.port, "/state")
            if json.loads(state_raw)["cancel_closed"]:
                closed_observed = True
                break
            time.sleep(0.01)

        elapsed = time.monotonic() - disconnected_at
        assert closed_observed, f"worker generator was not cancelled promptly ({elapsed:.3f}s)"


_MULTI_WORKER_PID_MODULE = """\
import os

from vertebra.framework import Vertebra

app = Vertebra()


@app.get("/health")
def health() -> bytes:
    return b"ok"


@app.get("/pid")
def pid() -> dict[str, int]:
    return {"pid": os.getpid()}
"""


def test_vertebra_server_shm_multi_worker_roundtrip(tmp_path: Path) -> None:
    """Verify 2-worker SHM ``vtb run`` serves sequential and concurrent HTTP requests from worker processes."""
    with serve_vtb_run(tmp_path, "shm", "multi_worker_pid_app", _MULTI_WORKER_PID_MODULE, workers=2) as run:
        assert run.healthy, (tmp_path / "stderr.log").read_text(encoding="utf-8")

        def _fetch_pid(request_index: int) -> int:
            _ = request_index
            status, _, body, _ = http_request(run.port, "GET", "/pid")
            assert status == 200
            payload = json.loads(body)
            worker_pid = payload["pid"]
            assert isinstance(worker_pid, int) and worker_pid > 0
            return worker_pid

        sequential_pids = [_fetch_pid(idx) for idx in range(12)]
        with ThreadPoolExecutor(max_workers=4) as pool:
            concurrent_pids = list(pool.map(_fetch_pid, range(12)))

        observed_pids = set(sequential_pids) | set(concurrent_pids)
        assert len(observed_pids) == 2
        assert run.proc.pid not in observed_pids
        assert os.getpid() not in observed_pids


_TASK_PRIMITIVES_NATIVE_MODULE = """\
import asyncio
from collections.abc import AsyncIterator
import anyio

from vertebra.framework import Vertebra

app = Vertebra()
STATE = {"disconnect_cancelled": False}


@app.get("/health")
def health() -> bytes:
    return b"ok"


@app.get("/primitives")
async def primitives() -> dict[str, object]:
    seen_task = asyncio.current_task() is not None
    async with asyncio.timeout(5.0):
        async with asyncio.TaskGroup() as tg:
            child = tg.create_task(asyncio.sleep(0, result="tg-ok"))
        with anyio.fail_after(5.0):
            await asyncio.sleep(0)
    self_cancel_ok = False
    task = asyncio.current_task()
    assert task is not None
    task.cancel("probe")
    try:
        await asyncio.sleep(0)
    except asyncio.CancelledError:
        task.uncancel()
        self_cancel_ok = True
    return {"task": seen_task, "child": child.result(), "cancel": self_cancel_ok}


@app.get("/disconnect")
async def disconnect_stream() -> tuple[int, dict[str, str], AsyncIterator[bytes]]:
    async def _gen() -> AsyncIterator[bytes]:
        try:
            yield b"first-chunk\\n"
            while True:
                await asyncio.sleep(0.05)
                yield b"tick\\n"
        finally:
            STATE["disconnect_cancelled"] = True

    return (200, {"content-type": "text/plain"}, _gen())


@app.get("/state")
def state() -> dict[str, bool]:
    return dict(STATE)
"""


_TASK_PRIMITIVES_RSGI_MODULE = """\
import asyncio
import json
import anyio

from vertebra._vertebra import RSGIProtocolClosed
from vertebra.framework import Vertebra

STATE = {"disconnect_cancelled": False}


class _RsgiApp:
    async def __rsgi__(self, scope, proto):
        path = scope.path
        if path == "/state":
            proto.write_bytes(200, [(b"content-type", b"application/json")], json.dumps(STATE).encode())
            return
        if path == "/primitives":
            seen_task = asyncio.current_task() is not None
            async with asyncio.timeout(5.0):
                async with asyncio.TaskGroup() as tg:
                    child = tg.create_task(asyncio.sleep(0, result="tg-ok"))
                with anyio.fail_after(5.0):
                    await asyncio.sleep(0)
            task = asyncio.current_task()
            assert task is not None
            task.cancel("probe")
            self_cancel_ok = False
            try:
                await asyncio.sleep(0)
            except asyncio.CancelledError:
                task.uncancel()
                self_cancel_ok = True
            payload = json.dumps({"task": seen_task, "child": child.result(), "cancel": self_cancel_ok}).encode()
            proto.write_bytes(200, [(b"content-type", b"application/json")], payload)
            return
        if path == "/disconnect":
            writer = proto.writer(200, [(b"content-type", b"text/plain")])
            try:
                await writer.write_bytes(b"first-chunk\\n")
                while True:
                    await asyncio.sleep(0.05)
                    await writer.write_bytes(b"tick\\n")
            except (RSGIProtocolClosed, ConnectionResetError, OSError):
                pass
            finally:
                STATE["disconnect_cancelled"] = True
            return
        proto.write_bytes(404, [], b"not found")


app = Vertebra()


@app.get("/health")
def health() -> bytes:
    return b"ok"


app.mount("/rsgi", _RsgiApp(), protocol="rsgi")
"""


_STARLETTE_BASE_MW_MODULE = """\
import asyncio
import anyio
from starlette.applications import Starlette
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.responses import JSONResponse, PlainTextResponse, StreamingResponse
from starlette.routing import Route

STATE = {"disconnect_cancelled": False}


class AddHeaderMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request, call_next):
        response = await call_next(request)
        response.headers["x-mw"] = "starlette-base"
        return response


async def health(request):
    _ = request
    return PlainTextResponse("ok")


async def primitives(request):
    _ = request
    seen_task = asyncio.current_task() is not None
    async with asyncio.timeout(5.0):
        async with asyncio.TaskGroup() as tg:
            child = tg.create_task(asyncio.sleep(0, result="tg-ok"))
        with anyio.fail_after(5.0):
            await asyncio.sleep(0)
    task = asyncio.current_task()
    assert task is not None
    task.cancel("probe")
    self_cancel_ok = False
    try:
        await asyncio.sleep(0)
    except asyncio.CancelledError:
        task.uncancel()
        self_cancel_ok = True
    return JSONResponse({"task": seen_task, "child": child.result(), "cancel": self_cancel_ok})


async def disconnect_stream(request):
    _ = request
    async def _gen():
        try:
            yield b"first-chunk\\n"
            while True:
                await asyncio.sleep(0.05)
                yield b"tick\\n"
        finally:
            STATE["disconnect_cancelled"] = True

    return StreamingResponse(_gen(), media_type="text/plain")


async def state(request):
    _ = request
    return JSONResponse(STATE)


app = Starlette(
    routes=[
        Route("/health", health),
        Route("/primitives", primitives),
        Route("/disconnect", disconnect_stream),
        Route("/state", state),
    ]
)
app.add_middleware(AddHeaderMiddleware)
"""


_FASTAPI_HTTP_MW_MODULE = """\
import asyncio
import anyio
from fastapi import FastAPI, Request
from fastapi.responses import PlainTextResponse, StreamingResponse

app = FastAPI()
STATE = {"disconnect_cancelled": False}


@app.middleware("http")
async def add_header(request: Request, call_next):
    response = await call_next(request)
    response.headers["x-mw"] = "fastapi-http"
    return response


@app.get("/health")
async def health():
    return PlainTextResponse("ok")


@app.get("/primitives")
async def primitives():
    seen_task = asyncio.current_task() is not None
    async with asyncio.timeout(5.0):
        async with asyncio.TaskGroup() as tg:
            child = tg.create_task(asyncio.sleep(0, result="tg-ok"))
        with anyio.fail_after(5.0):
            await asyncio.sleep(0)
    task = asyncio.current_task()
    assert task is not None
    task.cancel("probe")
    self_cancel_ok = False
    try:
        await asyncio.sleep(0)
    except asyncio.CancelledError:
        task.uncancel()
        self_cancel_ok = True
    return {"task": seen_task, "child": child.result(), "cancel": self_cancel_ok}


@app.get("/disconnect")
async def disconnect_stream():
    async def _gen():
        try:
            yield b"first-chunk\\n"
            while True:
                await asyncio.sleep(0.05)
                yield b"tick\\n"
        finally:
            STATE["disconnect_cancelled"] = True

    return StreamingResponse(_gen(), media_type="text/plain")


@app.get("/state")
async def state():
    return STATE
"""


@pytest.mark.parametrize("topology", ["embedded", "shm"])
@pytest.mark.parametrize(
    ("app_kind", "module_source", "prefix", "expected_mw_header"),
    [
        ("native", _TASK_PRIMITIVES_NATIVE_MODULE, "", None),
        ("rsgi", _TASK_PRIMITIVES_RSGI_MODULE, "/rsgi", None),
        ("starlette", _STARLETTE_BASE_MW_MODULE, "", "starlette-base"),
        ("fastapi", _FASTAPI_HTTP_MW_MODULE, "", "fastapi-http"),
    ],
    ids=["native", "rsgi", "starlette-base-mw", "fastapi-http-mw"],
)
def test_vertebra_server_request_task_primitives_and_middleware(
    tmp_path: Path,
    topology: str,
    app_kind: str,
    module_source: str,
    prefix: str,
    expected_mw_header: str | None,
) -> None:
    """Native, RSGI, Starlette BaseHTTPMiddleware, and FastAPI HTTP middleware run inside a current task."""
    case_dir = tmp_path / f"{topology}_{app_kind}"
    case_dir.mkdir(parents=True, exist_ok=True)
    with serve_vtb_run(
        case_dir,
        topology,
        f"task_app_{app_kind}",
        module_source,
    ) as run:
        assert run.healthy, (case_dir / "stderr.log").read_text(encoding="utf-8")

        for _ in range(3):
            status, headers, body, _ = http_request(run.port, "GET", f"{prefix}/primitives")
            assert status == 200, f"{app_kind} ({topology}) returned {status}: {body!r}"
            payload = json.loads(body)
            assert payload == {"task": True, "child": "tg-ok", "cancel": True}
            if expected_mw_header is not None:
                assert headers.get("x-mw") == expected_mw_header

        with socket.create_connection(("127.0.0.1", run.port), timeout=5.0) as cancel_sock:
            cancel_sock.settimeout(5.0)
            cancel_sock.sendall(
                f"GET {prefix}/disconnect HTTP/1.1\r\nHost: 127.0.0.1:{run.port}\r\nConnection: close\r\n\r\n".encode()
            )
            first = _recv_until_contains(cancel_sock, b"first-chunk")
            assert first.startswith(b"HTTP/1.1 200")

        deadline = time.monotonic() + 2.0
        cancelled_seen = False
        while time.monotonic() < deadline:
            status, _, state_body, _ = http_request(run.port, "GET", f"{prefix}/state")
            if status == 200 and json.loads(state_body).get("disconnect_cancelled"):
                cancelled_seen = True
                break
            time.sleep(0.02)
        assert cancelled_seen, f"{app_kind} ({topology}) did not observe client disconnect"
