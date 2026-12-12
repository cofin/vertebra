"""End-to-end protocol children, WebSockets, lifespans, and discovery documents of nested ``Vertebra`` mounts."""

from pathlib import Path

import pytest
from websockets.exceptions import InvalidStatus
from websockets.sync.client import connect

from tests.integration.server.conftest import http_get, serve_vtb_run

_MODULE_NAME = "nested_children_app"

_NESTED_CHILDREN_MODULE = """\
import os
from pathlib import Path

from vertebra import Vertebra, WebSocket
from vertebra.server._discovery import DiscoveryDocument

MARKER = Path(os.environ["NESTED_MARKER_FILE"])
DATA_FILE = os.environ["NESTED_DATA_FILE"]


def mark(label):
    def hook():
        with MARKER.open("a", encoding="utf-8") as handle:
            handle.write(label + "\\n")

    return hook


async def asgi_child(scope, receive, send):
    if scope["type"] == "lifespan":
        while True:
            message = await receive()
            if message["type"] == "lifespan.startup":
                await send({"type": "lifespan.startup.complete"})
            elif message["type"] == "lifespan.shutdown":
                await send({"type": "lifespan.shutdown.complete"})
                return
    if scope["type"] == "websocket":
        await receive()
        await send({"type": "websocket.accept"})
        while True:
            message = await receive()
            if message["type"] == "websocket.disconnect":
                return
            await send({"type": "websocket.send", "text": "asgi:" + message["text"]})
    body = f"{scope['root_path']}|{scope['path']}".encode()
    await send(
        {
            "type": "http.response.start",
            "status": 200,
            "headers": [(b"content-type", b"text/plain"), (b"content-length", str(len(body)).encode())],
        }
    )
    await send({"type": "http.response.body", "body": body})


def wsgi_child(environ, start_response):
    body = f"{environ['SCRIPT_NAME']}|{environ['PATH_INFO']}".encode()
    start_response("200 OK", [("content-type", "text/plain"), ("content-length", str(len(body)))])
    return [body]


class RsgiChild:
    async def __rsgi__(self, scope, protocol):
        headers = [("content-type", "application/octet-stream")]
        if scope.path.endswith("/part"):
            protocol.response_file_range(206, headers, DATA_FILE, 2, 5)
        else:
            protocol.response_file(200, headers, DATA_FILE)


async def echo(socket: WebSocket, label: str) -> None:
    await socket.accept()
    async for text in socket.iter_text():
        await socket.send_text(label + text)


deep = Vertebra(on_startup=[mark("deep:start")], on_shutdown=[mark("deep:stop")])
sub = Vertebra(
    on_startup=[mark("sub:start")],
    on_shutdown=[mark("sub:stop")],
    discovery_documents=[DiscoveryDocument(path="/.well-known/init", body=b'{"doc":"init"}')],
)


@sub.get("/publish")
def publish() -> bytes:
    sub.publish_discovery_document(DiscoveryDocument(path="/.well-known/nested", body=b'{"doc":"nested"}'))
    return b"published"


@sub.websocket("/ws")
async def sub_ws(socket: WebSocket) -> None:
    await echo(socket, "sub:")


sub.mount("/asgi", asgi_child, protocol="asgi")
sub.mount("/wsgi", wsgi_child, protocol="wsgi")
sub.mount("/rsgi", RsgiChild(), protocol="rsgi")
sub.mount("/deep", deep)

lazy_ws_app = Vertebra()


@lazy_ws_app.websocket("/ws")
async def lazy_ws(socket: WebSocket) -> None:
    await echo(socket, "lazy:")


app = Vertebra()


@app.get("/health")
def health() -> bytes:
    return b"ok"


app.mount("/sub", sub)
app.mount("/lazyws", "nested_children_app:lazy_ws_app")
"""

_FILE_BYTES = b"0123456789"


def _ws_echo(port: int, path: str, text: str) -> str:
    """Open a WebSocket at ``path``, send ``text``, and return the first frame received."""
    with connect(f"ws://127.0.0.1:{port}{path}", open_timeout=5.0, close_timeout=2.0) as socket:
        socket.send(text)
        return str(socket.recv(timeout=5.0))


def _ws_rejection_status(port: int, path: str) -> int:
    """Return the HTTP status the server answers a WebSocket handshake at ``path`` with."""
    with pytest.raises(InvalidStatus) as rejection:
        connect(f"ws://127.0.0.1:{port}{path}", open_timeout=5.0)
    return rejection.value.response.status_code


def _status_and_body(port: int, target: str) -> tuple[bytes, bytes]:
    """Return the status line and body of ``GET target``."""
    head, body = http_get(port, target)
    return head.split(b"\r\n", 1)[0], body


@pytest.mark.parametrize("topology", ["embedded", "shm"])
def test_nested_vertebra_children(tmp_path: Path, topology: str) -> None:
    """``vtb run`` serves protocol children, WebSockets, lifespans, and discovery documents of nested mounts."""
    marker = tmp_path / "lifecycle.txt"
    data_file = tmp_path / "data.bin"
    data_file.write_bytes(_FILE_BYTES)
    with serve_vtb_run(
        tmp_path,
        topology,
        _MODULE_NAME,
        _NESTED_CHILDREN_MODULE,
        {"NESTED_MARKER_FILE": str(marker), "NESTED_DATA_FILE": str(data_file)},
    ) as run:
        port = run.port
        started = marker.read_text(encoding="utf-8").splitlines() if marker.exists() else []
        http = {
            target: _status_and_body(port, target)
            for target in ("/sub/asgi/x", "/sub/wsgi/x", "/sub/rsgi/file", "/sub/rsgi/part")
        }
        sockets = {path: _ws_echo(port, path, "ping") for path in ("/sub/asgi/ws", "/sub/ws", "/lazyws/ws")}
        unmatched_ws = _ws_rejection_status(port, "/sub/other")
        init_docs = [_status_and_body(port, target) for target in ("/sub/.well-known/init", "/.well-known/init")]
        published = _status_and_body(port, "/sub/publish")
        nested_docs = [_status_and_body(port, target) for target in ("/sub/.well-known/nested", "/.well-known/nested")]
    stderr = (tmp_path / "stderr.log").read_text(encoding="utf-8")

    assert started == ["sub:start", "deep:start"], stderr
    assert http == {
        "/sub/asgi/x": (b"http/1.1 200 ok", b"/sub/asgi|/x"),
        "/sub/wsgi/x": (b"http/1.1 200 ok", b"/sub/wsgi|/x"),
        "/sub/rsgi/file": (b"http/1.1 200 ok", _FILE_BYTES),
        "/sub/rsgi/part": (b"http/1.1 206 partial content", _FILE_BYTES[2:5]),
    }, stderr
    assert sockets == {"/sub/asgi/ws": "asgi:ping", "/sub/ws": "sub:ping", "/lazyws/ws": "lazy:ping"}, stderr
    assert "Task exception was never retrieved" not in stderr, stderr
    assert unmatched_ws == 404, stderr
    assert init_docs[0] == (b"http/1.1 200 ok", b'{"doc":"init"}'), stderr
    assert init_docs[1][0] == b"http/1.1 404 not found", stderr
    assert published == (b"http/1.1 200 ok", b"published"), stderr
    assert nested_docs[0] == (b"http/1.1 200 ok", b'{"doc":"nested"}'), stderr
    assert nested_docs[1][0] == b"http/1.1 404 not found", stderr
    assert marker.read_text(encoding="utf-8").splitlines()[-2:] == ["deep:stop", "sub:stop"], stderr
    assert run.proc.returncode == 0, stderr
