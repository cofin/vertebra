"""Drive authorized LiveState sockets through a running vertebra-server in both topologies."""

import contextlib
import os
import signal
import subprocess
import sys
import textwrap
import time
import urllib.error
import urllib.request
from collections.abc import Iterator
from pathlib import Path

import msgspec
import pytest
from websockets.exceptions import ConnectionClosed, InvalidStatus
from websockets.sync.client import ClientConnection, connect
from websockets.sync.connection import Connection
from websockets.typing import Origin, Subprotocol

import vertebra.cli as _vtb_cli
from tests.integration.server.conftest import _reserve_ephemeral_port, _wait_until_healthy
from vertebra.framework.realtime.live import LiveState, StateDeltaFrame, StateOpcode
from vertebra.framework.security.websocket import CONNECT_TOKEN_PREFIX, is_valid_connect_token
from vertebra.supervisor import EmbeddedPythonRuntime, find_server_binary
from vertebra.utils.serializers import decode_json, encode_json_bytes

ORIGIN = "http://localhost:5173"
LIVE_STATE = "vertebra.livestate.v1"

_REALTIME_APP = textwrap.dedent(
    """\
    import time
    from collections.abc import Mapping
    from pathlib import Path

    from vertebra.framework.app import Vertebra
    from vertebra.framework.realtime.live import LiveState, LiveStateRoom
    from vertebra.framework.realtime.auth import LiveStateTicketMount, RealtimeSession, WebViewOriginPolicy
    from vertebra.framework.security import Principal, SecurityContext

    REVOKED = Path(__file__).with_name("revoked")


    class Document(LiveState):
        title: str = "Draft"


    async def authenticate(headers: Mapping[str, str]) -> RealtimeSession | None:
        credential = headers.get("authorization")
        if credential == "Bearer verified":
            return RealtimeSession(Principal(subject="editor"), time.time() + 60)
        if credential == "Bearer brief":
            return RealtimeSession(Principal(subject="brief"), time.time() + 1.5)
        return None


    async def resolve_room(_context: SecurityContext, topic: str) -> LiveStateRoom | None:
        if topic != "doc" or REVOKED.exists():
            return None
        return room


    live = LiveStateTicketMount(
        audience="it",
        origins=WebViewOriginPolicy(dev_origins=("http://localhost:5173",)),
        authenticate=authenticate,
        resolve_room=resolve_room,
        recheck_seconds=0.2,
        allow_insecure_loopback=True,
    )
    room = LiveStateRoom("doc", Document(), publish_fn=live.publish)

    app = Vertebra()
    app.mount("/live", live)


    @app.get("/health")
    def health() -> bytes:
        return b"ok"


    @app.post("/bump")
    async def bump() -> bytes:
        room.state.title = "x" * 5000
        await room.broadcast_pending()
        return b"bumped"


    @app.post("/revoke")
    def revoke() -> bytes:
        REVOKED.touch()
        return b"revoked"
    """
)


class Title(LiveState):
    """Client-side mirror of the fixture document, for its field id."""

    title: str = "Draft"


class _TicketResponse(msgspec.Struct, frozen=True):
    ticket: str


class RealtimeServer(msgspec.Struct, frozen=True):
    """A running server and the directory that holds its app module."""

    port: int
    topology: str
    app_dir: Path

    @property
    def base(self) -> str:
        """Return the HTTP base URL."""
        return f"http://127.0.0.1:{self.port}"


def _command(port: int, topology: str, workers: int, module: str) -> list[str]:
    return [
        sys.executable,
        "-c",
        "from vertebra.cli import cli; cli()",
        "run",
        "--host",
        "127.0.0.1",
        "--port",
        str(port),
        "--workers",
        str(workers),
        "--topology",
        topology,
        "--no-banner",
        f"{module}:app",
    ]


def _environment(app_dir: Path) -> dict[str, str]:
    repo_root = Path(__file__).resolve().parents[5]
    try:
        binary_path = find_server_binary()
    except SystemExit:
        pytest.fail("vertebra-server binary is not built; run make dev")
    env = dict(os.environ)
    env["VERTEBRA_SERVER_BINARY"] = str(binary_path)
    EmbeddedPythonRuntime.detect().apply(env)
    env["VERTEBRA_SHM_PROFILE"] = "compact"
    env["VERTEBRA_PUBLIC_REALTIME"] = "1"
    env.pop("VERTEBRA_OFFLOAD_CONFIG", None)
    vtb_pkg_root = str(Path(_vtb_cli.__file__).resolve().parents[2])
    env["PYTHONPATH"] = os.pathsep.join(
        [str(app_dir), vtb_pkg_root, *(p for p in sys.path if p), str(repo_root / "src" / "py")]
    )
    return env


def _write_app(app_dir: Path, module: str) -> None:
    (app_dir / f"{module}.py").write_text(_REALTIME_APP, encoding="utf-8")


def _stop(proc: subprocess.Popen[str]) -> None:
    if proc.poll() is None:
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.killpg(proc.pid, signal.SIGTERM)
        try:
            proc.wait(timeout=5.0)
        except subprocess.TimeoutExpired:
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.killpg(proc.pid, signal.SIGKILL)
            proc.wait(timeout=2.0)


@pytest.fixture(scope="module", params=[("embedded", 1), ("shm", 2)], ids=["embedded", "shm"])
def server(request: pytest.FixtureRequest, tmp_path_factory: pytest.TempPathFactory) -> Iterator[RealtimeServer]:
    """Start vertebra-server with the realtime fixture app."""
    topology, workers = request.param
    app_dir = tmp_path_factory.mktemp(f"vtb_rt_{topology}")
    module = f"vtb_realtime_app_{topology}"
    _write_app(app_dir, module)
    port = _reserve_ephemeral_port()
    proc = subprocess.Popen(
        _command(port, topology, workers, module),
        cwd=str(Path(__file__).resolve().parents[5]),
        env=_environment(app_dir),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )
    try:
        _wait_until_healthy("127.0.0.1", port, proc)
        yield RealtimeServer(port=port, topology=topology, app_dir=app_dir)
    finally:
        _stop(proc)


def _post(url: str, *, headers: dict[str, str] | None = None, body: bytes = b"") -> tuple[int, dict[str, str], bytes]:
    request = urllib.request.Request(url, data=body, headers=headers or {}, method="POST")
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            return response.status, {k.lower(): v for k, v in response.headers.items()}, response.read()
    except urllib.error.HTTPError as error:
        return error.code, {k.lower(): v for k, v in error.headers.items()}, error.read()


def _ticket(server: RealtimeServer, topic: str = "doc", credential: str = "Bearer verified") -> str:
    status, headers, body = _post(
        f"{server.base}/live/ticket",
        headers={"Origin": ORIGIN, "Authorization": credential, "Content-Type": "application/json"},
        body=encode_json_bytes({"topic": topic}),
    )
    assert status == 200, body
    assert headers["cache-control"] == "no-store"
    response: _TicketResponse = decode_json(body, type=_TicketResponse)
    assert response.ticket.startswith(CONNECT_TOKEN_PREFIX)
    assert is_valid_connect_token(response.ticket)
    assert len(response.ticket) == 71
    return response.ticket


def _connect(server: RealtimeServer, ticket: str, *, topic: str = "doc", origin: str = ORIGIN) -> ClientConnection:
    return connect(
        f"ws://127.0.0.1:{server.port}/live/{topic}",
        subprotocols=[Subprotocol(LIVE_STATE), Subprotocol(ticket)],
        origin=Origin(origin),
        open_timeout=10,
    )


def _rejected(server: RealtimeServer, ticket: str, **options: str) -> int:
    with pytest.raises(InvalidStatus) as rejected:
        _connect(server, ticket, **options).close()
    return rejected.value.response.status_code


def _receive(socket: Connection, *, timeout: float = 5) -> StateDeltaFrame:
    message = socket.recv(timeout=timeout)
    assert isinstance(message, bytes)
    return StateDeltaFrame.decode(message)


def _close_code(socket: Connection, *, within: float) -> int:
    deadline = time.monotonic() + within
    with pytest.raises(ConnectionClosed) as closed:
        while True:
            socket.recv(timeout=max(0.01, deadline - time.monotonic()))
    assert closed.value.rcvd is not None
    return closed.value.rcvd.code


def _sync(socket: Connection) -> StateDeltaFrame:
    socket.send(StateDeltaFrame(opcode=StateOpcode.SYNC_REQUEST, state_id=0).encode())
    frame = _receive(socket)
    assert frame.opcode == StateOpcode.SYNC_RESPONSE
    return frame


def test_ticket_upgrade_and_sync(server: RealtimeServer) -> None:
    """A minted ticket upgrades with the LiveState protocol and the room answers a sync request."""
    with _connect(server, _ticket(server)) as socket:
        assert socket.subprotocol == LIVE_STATE
        frame = _sync(socket)
        assert "title" in frame.value


def test_ticket_is_single_use(server: RealtimeServer) -> None:
    """A redeemed ticket cannot open a second socket."""
    ticket = _ticket(server)
    with _connect(server, ticket):
        pass
    assert _rejected(server, ticket) == 401


def test_twenty_tickets_redeem_across_workers(server: RealtimeServer) -> None:
    """Tickets minted on any worker redeem at the ingress."""
    for _ in range(20):
        with _connect(server, _ticket(server)) as socket:
            assert socket.subprotocol == LIVE_STATE


def test_wrong_origin_and_wrong_topic_are_rejected(server: RealtimeServer) -> None:
    """An unlisted origin is forbidden and a ticket for another topic is unauthorized."""
    assert _rejected(server, _ticket(server), origin="http://localhost:9999") == 403
    assert _rejected(server, _ticket(server), topic="elsewhere") == 401


def test_client_delta_fans_out_to_second_socket(server: RealtimeServer) -> None:
    """A field change from one socket reaches both sockets once, as binary."""
    with _connect(server, _ticket(server)) as first, _connect(server, _ticket(server)) as second:
        state_id = _sync(first).state_id
        change = StateDeltaFrame(
            opcode=StateOpcode.FIELD_SET,
            state_id=state_id,
            field_id=Title.compute_field_id("title"),
            timestamp_ns=time.time_ns(),
            value=f"from-{server.topology}",
        ).encode()
        first.send(change)
        for socket in (first, second):
            frame = _receive(socket)
            assert (frame.opcode, frame.value) == (StateOpcode.FIELD_SET, f"from-{server.topology}")
        with pytest.raises(TimeoutError):
            second.recv(timeout=0.3)


def test_server_broadcast_of_5kb_frame_reaches_all_sockets(server: RealtimeServer) -> None:
    """A 5,000-character server-side change reaches every socket of the room."""
    with _connect(server, _ticket(server)) as first, _connect(server, _ticket(server)) as second:
        status, _, _ = _post(f"{server.base}/bump")
        assert status == 200
        for socket in (first, second):
            message = socket.recv(timeout=5)
            assert isinstance(message, bytes)
            assert len(message) > 5000


def test_recheck_closes_with_1008_after_revocation(server: RealtimeServer) -> None:
    """Once the resolver denies the room the next recheck closes the socket with 1008."""
    with _connect(server, _ticket(server)) as socket:
        try:
            assert _post(f"{server.base}/revoke")[0] == 200
            assert _close_code(socket, within=2) == 1008
        finally:
            (server.app_dir / "revoked").unlink(missing_ok=True)


def test_session_expiry_closes_with_1008(server: RealtimeServer) -> None:
    """A socket closes with 1008 when its session expires."""
    with _connect(server, _ticket(server, credential="Bearer brief")) as socket:
        assert _close_code(socket, within=3) == 1008


def test_text_frame_closes_with_1003(server: RealtimeServer) -> None:
    """A text frame closes the socket with 1003."""
    with _connect(server, _ticket(server)) as socket:
        socket.send("text")
        assert _close_code(socket, within=3) == 1003


def test_public_topic_endpoints_cannot_read_rooms(server: RealtimeServer) -> None:
    """A wildcard public pub/sub socket receives nothing when a room broadcasts."""
    with (
        connect(f"ws://127.0.0.1:{server.port}/__vertebra/ws/*", open_timeout=10) as public,
        _connect(server, _ticket(server)) as room_socket,
    ):
        assert _post(f"{server.base}/bump")[0] == 200
        assert isinstance(room_socket.recv(timeout=5), bytes)
        with pytest.raises(TimeoutError):
            public.recv(timeout=0.5)


def test_embedded_multi_process_refuses_realtime_mounts(tmp_path: Path) -> None:
    """Embedded mode with several worker processes exits before serving and names the fix."""
    module = "vtb_realtime_app_refused"
    _write_app(tmp_path, module)
    proc = subprocess.run(
        _command(_reserve_ephemeral_port(), "embedded", 2, module),
        cwd=str(Path(__file__).resolve().parents[5]),
        env=_environment(tmp_path),
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert proc.returncode != 0
    assert "--topology shm" in proc.stderr + proc.stdout
