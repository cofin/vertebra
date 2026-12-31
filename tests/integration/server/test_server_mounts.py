"""End-to-end live-server tests for mounts, root middleware, request.app, nesting, and trailing slashes."""

import contextlib
import importlib.util
import json
import shutil
import subprocess
import sys
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from websockets.exceptions import InvalidStatus
from websockets.sync.client import connect

from tests.integration.server.conftest import HttpExchange, http_get, http_request, serve_vtb_run
from vertebra.testing import SyncTestClient

_MOUNTS_SOURCE = """\
import os
from collections.abc import Iterator
from pathlib import Path

from vertebra import Vertebra, get
from vertebra._vertebra import Request, Response
from vertebra.framework.frontend.static import StaticFilesConfig, StaticFilesPlugin
from vertebra.framework.middleware import CORSConfig, NextHandler

_CHUNKS = (b"one", b"two", b"three")


async def asgi_app(scope, receive, send):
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
        message = await receive()
        await send({"type": "websocket.send", "text": "echo:" + message["text"]})
        await send({"type": "websocket.close", "code": 1000})
        return
    if scope["path"].endswith("/stream"):
        await send(
            {
                "type": "http.response.start",
                "status": 200,
                "headers": [(b"content-type", b"text/plain")],
                "trailers": True,
            }
        )
        for chunk in _CHUNKS:
            await send({"type": "http.response.body", "body": chunk, "more_body": True})
        await send({"type": "http.response.body", "body": b"", "more_body": False})
        await send({"type": "http.response.trailers", "headers": [(b"x-check", b"done")], "more_trailers": False})
        return
    await send({"type": "http.response.start", "status": 200, "headers": [(b"content-type", b"text/plain")]})
    await send({"type": "http.response.body", "body": b"asgi-one"})


class RsgiApp:
    async def __rsgi__(self, scope, protocol):
        if scope.path.endswith("/stream"):
            writer = protocol.writer(200, [("content-type", "text/plain")])
            for chunk in _CHUNKS:
                await writer.write_bytes(chunk)
            return
        if scope.path.endswith("/protocol"):
            protocol.write_str(200, [("content-type", "text/plain")], type(protocol).__name__)
            return
        protocol.write_str(200, [("content-type", "text/plain")], "rsgi-one")


def wsgi_chunks() -> Iterator[bytes]:
    yield from _CHUNKS


def wsgi_app(environ, start_response):
    start_response("200 OK", [("Content-Type", "text/plain")])
    if environ["PATH_INFO"].endswith("/stream"):
        return wsgi_chunks()
    return [b"wsgi-one"]


async def root_mark(request: Request, call_next: NextHandler) -> Response:
    response = await call_next(request)
    response.append_header("x-root-mw", request.path)
    return response


@get("/health")
def health() -> bytes:
    return b"ok"


def mounted(root: Vertebra) -> Vertebra:
    root.mount("/asgi", asgi_app, protocol="asgi")
    root.mount("/rsgi", RsgiApp(), protocol="rsgi")
    root.mount("/wsgi", wsgi_app, protocol="wsgi")
    return root
"""

_WRAPPED_APP_MODULE = (
    _MOUNTS_SOURCE
    + """

app = mounted(Vertebra(route_handlers=[health], middleware=[root_mark]))
"""
)

_CONTROL_APP_MODULE = (
    _MOUNTS_SOURCE
    + """

app = mounted(
    Vertebra(
        route_handlers=[health],
        cors_config=CORSConfig(allow_origins=("https://root.example",)),
        plugins=[
            StaticFilesPlugin(
                StaticFilesConfig(path="/static", directories=(Path(os.environ["MOUNT_STATIC_DIR"]),))
            )
        ],
    )
)
"""
)

_STATIC_BYTES = b"served beside the mounts\n"
_UNARY_BODIES = {"asgi": b"asgi-one", "rsgi": b"rsgi-one", "wsgi": b"wsgi-one"}
_NATIVE_RSGI_PROTOCOL = b"RsgiHttpProtocol"

_REQUEST_APP_MODULE = """\
from vertebra import Vertebra, get
from vertebra._vertebra import Request, Response
from vertebra.framework.middleware import NextHandler


class Boom(Exception):
    pass


def label(request: Request) -> str:
    if request.app is app:
        return "root"
    if request.app is sub:
        return "sub"
    return repr(request.app)


async def root_mark(request: Request, call_next: NextHandler) -> Response:
    response = await call_next(request)
    response.append_header("x-root-mw-app", label(request))
    return response


async def sub_mark(request: Request, call_next: NextHandler) -> Response:
    response = await call_next(request)
    response.append_header("x-sub-mw-app", label(request))
    return response


def on_boom(request: Request, exc: Boom) -> Response:
    return Response(500, label(request).encode(), [("content-type", "text/plain")], request.request_id)


@get("/health")
def health() -> bytes:
    return b"ok"


@get("/which")
def root_which(request: Request) -> str:
    return label(request)


@get("/which")
def sub_which(request: Request) -> str:
    return label(request)


@get("/boom")
def sub_boom() -> str:
    raise Boom


sub = Vertebra(route_handlers=[sub_which, sub_boom], middleware=[sub_mark], exception_handlers={Boom: on_boom})
app = Vertebra(route_handlers=[health, root_which], middleware=[root_mark])
app.mount("/sub", sub)
"""

_ROOT_APP_MODULE = """\
import os

from vertebra import Vertebra
from vertebra.framework.frontend.static import StaticFilesConfig, StaticFilesPlugin
from vertebra.framework.middleware import CORSConfig
from vertebra.server.discovery import DiscoveryDocument


def answered_by_worker(response, _request) -> None:
    response.append_header("x-answered-by", "worker")


app = Vertebra(
    before_send=[answered_by_worker],
    cors_config=CORSConfig(allow_origins=("https://root.example",)),
    plugins=[StaticFilesPlugin(StaticFilesConfig(path="/static", directories=(os.environ["ROOT_STATIC_DIR"],)))],
)


@app.get("/health")
def health() -> bytes:
    return b"ok"


@app.get("/sync")
def sync_handler() -> tuple[int, dict[str, str], bytes]:
    return 200, {"x-handler": "sync"}, b'{"ok":true}'


@app.get("/publish")
def publish() -> bytes:
    app.publish_discovery_document(DiscoveryDocument(path="/.well-known/late", body=b'{"doc":"late"}'))
    app.publish_discovery_document(DiscoveryDocument(path="/.well-known/clash", body=b'{"doc":"root-clash"}'))
    app.publish_discovery_document(DiscoveryDocument(path="/.well-known/sentinel", body=b'{"doc":"sentinel-late"}'))
    return b"published"


app.publish_discovery_document(DiscoveryDocument(path="/.well-known/root", body=b'{"doc":"root"}'))
app.publish_discovery_document(DiscoveryDocument(path="/.well-known/sentinel", body=b'{"doc":"sentinel-import"}'))

shadow = Vertebra()


@shadow.get("/only-shadow")
def only_shadow() -> bytes:
    return b"shadow"


shadow.publish_discovery_document(DiscoveryDocument(path="/.well-known/root", body=b'{"doc":"shadow"}'))
shadow.publish_discovery_document(DiscoveryDocument(path="/.well-known/clash", body=b'{"doc":"shadow-clash"}'))
if os.environ.get("ROOT_MOUNT") == "yes":
    app.mount("/", shadow)

extra = Vertebra()
extra.publish_discovery_document(DiscoveryDocument(path="/.well-known/extra", body=b'{"doc":"extra"}'))
"""

_SENTINEL_DEADLINE_SECONDS = 5.0

_NESTED_CHILDREN_MODULE_NAME = "nested_children_app"
_NESTED_CHILDREN_MODULE = """\
import os
from pathlib import Path

from vertebra import Vertebra, WebSocket
from vertebra.server.discovery import DiscoveryDocument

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
            protocol.write_file_range(206, headers, DATA_FILE, 2, 5)
        else:
            protocol.write_file(200, headers, DATA_FILE)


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

_TRAILING_SLASH_MODULE_NAME = "trailing_slash_app"
_TRAILING_SLASH_MODULE = """\
import os

from vertebra import Route, Vertebra
from vertebra._vertebra import Request
from vertebra.framework.frontend.static import StaticFilesConfig, StaticFilesPlugin
from vertebra.server.discovery import DiscoveryDocument


def describe(name):
    def handler(request: Request) -> dict[str, object]:
        return {
            "route": name,
            "path": request.path,
            "raw_path": request.raw_path.decode("latin-1"),
            "params": dict(request.path_params),
        }

    return handler


app = Vertebra(
    plugins=[
        StaticFilesPlugin(
            StaticFilesConfig(path="/site", directories=(os.environ["TRAILING_SITE_DIR"],), html_mode=True)
        )
    ],
)


@app.get("/health")
def health() -> bytes:
    return b"ok"


app.get("/users")(describe("users"))
app.get("/items/")(describe("items"))
app.get("/p/{x:int}")(describe("p"))
app.get("/files/{rest:path}")(describe("files"))
app.get("/files/readme")(describe("readme"))
app.post("/postonly")(describe("postonly"))
app.add_route(Route(method="GET", path="/strict/", handler=describe("strict-slash"), preserve_trailing_slash=True))
app.add_route(Route(method="GET", path="/strict", handler=describe("strict"), preserve_trailing_slash=True))
app.add_route(Route(method="GET", path="/only", handler=describe("only"), preserve_trailing_slash=True))
app.publish_discovery_document(DiscoveryDocument(path="/.well-known/doc", body=b'{"doc":true}'))
"""

_TRAILING_REQUESTS = (
    ("GET", "/users"),
    ("GET", "/users/"),
    ("GET", "/users//"),
    ("GET", "/users///"),
    ("GET", "/users/?q=1"),
    ("GET", "/items"),
    ("GET", "/items/"),
    ("GET", "/p/1"),
    ("GET", "/p/1/"),
    ("GET", "/p/1//"),
    ("GET", "/files/a/b"),
    ("GET", "/files/a/b/"),
    ("GET", "/files/readme/"),
    ("GET", "/files/"),
    ("GET", "/"),
    ("GET", "/nope/"),
    ("POST", "/users/"),
    ("HEAD", "/users/"),
    ("GET", "/postonly/"),
    ("POST", "/postonly/"),
    ("GET", "/strict"),
    ("GET", "/strict/"),
    ("GET", "/strict//"),
    ("GET", "/only/"),
    ("GET", "/.well-known/doc/"),
    ("GET", "/site/"),
    ("GET", "/site/page.txt"),
)

_LITESTAR_SHAPES = frozenset(
    {
        "/users",
        "/users/",
        "/users//",
        "/users///",
        "/users/?q=1",
        "/items",
        "/items/",
        "/p/1",
        "/p/1/",
        "/p/1//",
        "/files/a/b",
        "/files/a/b/",
        "/files/readme/",
        "/files/",
        "/",
        "/nope/",
        "/postonly/",
    }
)

type Observed = tuple[int, str, bytes]


@contextlib.contextmanager
def _serving_h2c(tmp_path: Path, topology: str, module_name: str, module_source: str) -> Iterator[int]:
    """Run ``module_source`` under ``vtb run`` with cleartext HTTP/2 enabled until the context exits."""
    with serve_vtb_run(tmp_path, topology, module_name, module_source, {"VERTEBRA_H2C": "1"}) as run:
        stderr_log = tmp_path / "stderr.log"
        assert run.healthy, f"vertebra-server ({topology}) never became healthy; stderr={stderr_log.read_text('utf-8')}"
        yield run.port


def _curl_http2_verbose(port: int, target: str) -> str:
    """Fetch ``target`` over cleartext HTTP/2 with prior knowledge and return curl verbose stderr."""
    completed = subprocess.run(
        [
            "curl",
            "-sS",
            "-v",
            "-o",
            "/dev/null",
            "--http2-prior-knowledge",
            "--max-time",
            "5",
            f"http://127.0.0.1:{port}{target}",
        ],
        capture_output=True,
        check=True,
        text=True,
    )
    return completed.stderr


def _await_body(port: int, target: str, expected: bytes) -> HttpExchange:
    """Wait for the ingress cache to serve ``expected`` without the worker ``x-answered-by`` header."""
    deadline = time.monotonic() + _SENTINEL_DEADLINE_SECONDS
    response = http_request(port, "GET", target)
    while (
        (response[0], response[2]) != (200, expected) or "x-answered-by" in response[1]
    ) and time.monotonic() < deadline:
        time.sleep(0.05)
        response = http_request(port, "GET", target)
    return response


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


def _route_name(body: bytes) -> str | None:
    """Return the ``route`` field of a handler JSON body, or ``None`` for any other body."""
    try:
        decoded: Any = json.loads(body)
    except ValueError:
        return None
    return decoded.get("route") if isinstance(decoded, dict) else None


def _in_process(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> dict[tuple[str, str], Observed]:
    """Answer every trailing-slash request through ``SyncTestClient`` for the module ``vtb run`` serves."""
    spec = importlib.util.spec_from_file_location(
        _TRAILING_SLASH_MODULE_NAME, tmp_path / f"{_TRAILING_SLASH_MODULE_NAME}.py"
    )
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, _TRAILING_SLASH_MODULE_NAME, module)
    spec.loader.exec_module(module)
    observed: dict[tuple[str, str], Observed] = {}
    with SyncTestClient(module.app) as client:
        for method, target in _TRAILING_REQUESTS:
            response = client.request(method, target)
            observed[method, target] = (response.status_code, response.headers.get("allow", ""), response.content)
    return observed


def _litestar() -> dict[tuple[str, str], tuple[int, str | None]]:
    """Answer the shared trailing-slash route shapes through Litestar ``TestClient``."""
    litestar = pytest.importorskip("litestar")
    from litestar.testing import TestClient

    def describe(name: str, path: str, *, method: Any = litestar.get) -> Any:
        def handler() -> dict[str, str]:
            return {"route": name}

        return method(path, name=name, sync_to_thread=False, status_code=200)(handler)

    app = litestar.Litestar(
        [
            describe("users", "/users"),
            describe("items", "/items/"),
            describe("p", "/p/{x:int}"),
            describe("files", "/files/{rest:path}"),
            describe("readme", "/files/readme"),
            describe("postonly", "/postonly", method=litestar.post),
        ]
    )
    observed: dict[tuple[str, str], tuple[int, str | None]] = {}
    with TestClient(app) as client:
        for method, target in _TRAILING_REQUESTS:
            if target in _LITESTAR_SHAPES:
                response = client.request(method, target, follow_redirects=False)
                observed[method, target] = (response.status_code, _route_name(response.content))
    return observed


@pytest.mark.parametrize("topology", ["embedded", "shm"])
def test_root_middleware_wraps_protocol_mount_responses(tmp_path: Path, topology: str) -> None:
    """Root Python middleware runs around unary and streamed ASGI, RSGI, and WSGI mount responses."""
    curl_available = shutil.which("curl") is not None
    h2_trace: str | None = None
    with _serving_h2c(tmp_path, topology, f"mount_mw_wrapped_{topology}", _WRAPPED_APP_MODULE) as port:
        exchanges: dict[str, HttpExchange] = {
            f"{mount}/{kind}": http_request(port, "GET", f"/{mount}/{kind}")
            for mount in _UNARY_BODIES
            for kind in ("one", "stream")
        }
        rsgi_protocol = http_request(port, "GET", "/rsgi/protocol")
        with connect(f"ws://127.0.0.1:{port}/asgi/ws", open_timeout=5.0) as client:
            client.send("hi")
            echoed = client.recv(timeout=5.0)
        if curl_available:
            h2_trace = _curl_http2_verbose(port, "/asgi/stream")
    stderr = (tmp_path / "stderr.log").read_text(encoding="utf-8")

    for mount, body in _UNARY_BODIES.items():
        status, headers, unary_body, _ = exchanges[f"{mount}/one"]
        assert (status, unary_body) == (200, body), stderr
        assert headers.get("x-root-mw") == f"/{mount}/one", stderr
        status, headers, stream_body, chunks = exchanges[f"{mount}/stream"]
        assert (status, stream_body) == (200, b"onetwothree"), stderr
        assert headers.get("x-root-mw") == f"/{mount}/stream", stderr
        assert chunks == [b"one", b"two", b"three"], (mount, stderr)
    assert rsgi_protocol[0] == 200, stderr
    assert rsgi_protocol[2] != _NATIVE_RSGI_PROTOCOL, stderr
    assert echoed == "echo:hi", stderr
    assert "Task exception was never retrieved" not in stderr, stderr
    if h2_trace is None:
        pytest.skip("curl is not installed; HTTP/2 trailer row not exercised")
    assert "< x-root-mw: /asgi/stream" in h2_trace, h2_trace
    assert "< x-check: done" in h2_trace, h2_trace


@pytest.mark.parametrize("topology", ["embedded", "shm"])
def test_offloaded_cors_and_static_files_answer_beside_native_mounts(
    tmp_path: Path, topology: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Offloaded CORS and static files answer around mounts the worker serves natively."""
    static_dir = tmp_path / "static"
    static_dir.mkdir()
    (static_dir / "hello.txt").write_bytes(_STATIC_BYTES)
    monkeypatch.setenv("MOUNT_STATIC_DIR", str(static_dir))
    with _serving_h2c(tmp_path, topology, f"mount_mw_control_{topology}", _CONTROL_APP_MODULE) as port:
        exchanges = {
            mount: http_request(port, "GET", f"/{mount}/one", {"Origin": "https://root.example"})
            for mount in _UNARY_BODIES
        }
        static = http_request(port, "GET", "/static/hello.txt")
        rsgi_protocol = http_request(port, "GET", "/rsgi/protocol")
    stderr = (tmp_path / "stderr.log").read_text(encoding="utf-8")

    for mount, body in _UNARY_BODIES.items():
        status, headers, unary_body, _ = exchanges[mount]
        assert (status, unary_body) == (200, body), stderr
        assert "x-root-mw" not in headers, stderr
        assert headers.get("access-control-allow-origin") == "https://root.example", (mount, stderr)
    assert (static[0], static[2]) == (200, _STATIC_BYTES), stderr
    assert (rsgi_protocol[0], rsgi_protocol[2]) == (200, _NATIVE_RSGI_PROTOCOL), stderr
    assert "Task exception was never retrieved" not in stderr, stderr


@pytest.mark.parametrize("topology", ["embedded", "shm"])
def test_request_app_is_the_serving_app(tmp_path: Path, topology: str) -> None:
    """``request.app`` points to the root or mounted app serving the route, middleware, or exception handler."""
    module_name = f"vtb_request_app_{topology}"
    exchanges: dict[str, HttpExchange] = {}
    with serve_vtb_run(tmp_path, topology, module_name, _REQUEST_APP_MODULE) as run:
        if run.healthy:
            exchanges = {
                "root": http_request(run.port, "GET", "/which"),
                "sub": http_request(run.port, "GET", "/sub/which"),
                "boom": http_request(run.port, "GET", "/sub/boom"),
            }
    stderr = (tmp_path / "stderr.log").read_text(encoding="utf-8")
    assert run.healthy, f"vertebra-server ({topology}) never became healthy; stderr={stderr}"

    root_status, root_headers, root_body, _ = exchanges["root"]
    sub_status, sub_headers, sub_body, _ = exchanges["sub"]
    boom_status, _, boom_body, _ = exchanges["boom"]
    assert (root_status, root_body, root_headers.get("x-root-mw-app")) == (200, b"root", "root"), stderr
    assert (sub_status, sub_body) == (200, b"sub"), stderr
    assert sub_headers.get("x-root-mw-app") == "root", stderr
    assert sub_headers.get("x-sub-mw-app") == "sub", stderr
    assert (boom_status, boom_body) == (500, b"sub"), stderr


@pytest.mark.parametrize("topology", ["embedded", "shm"])
@pytest.mark.parametrize("with_mount", [True, False], ids=["root-mount", "no-mount"])
def test_root_app_regressions(tmp_path: Path, topology: str, with_mount: bool) -> None:
    """Runtime discovery publications reach ingress with or without a root mount."""
    static_dir = tmp_path / "public"
    static_dir.mkdir()
    (static_dir / "hello.txt").write_bytes(b"hello static\n")
    with serve_vtb_run(
        tmp_path,
        topology,
        "root_regressions_app",
        _ROOT_APP_MODULE,
        {"ROOT_STATIC_DIR": str(static_dir), "ROOT_MOUNT": "yes" if with_mount else "no"},
    ) as run:
        port = run.port
        sync_status, sync_headers, sync_body, _ = http_request(port, "GET", "/sync", {"Origin": "https://root.example"})
        static = http_request(port, "GET", "/static/hello.txt")
        only_shadow = http_request(port, "GET", "/only-shadow")
        extra_document = http_request(port, "GET", "/.well-known/extra")
        publish = http_request(port, "GET", "/publish")
        sentinel_document = _await_body(port, "/.well-known/sentinel", b'{"doc":"sentinel-late"}')
        late_document = http_request(port, "GET", "/.well-known/late")
        clash_document = http_request(port, "GET", "/.well-known/clash")
        root_document = http_request(port, "GET", "/.well-known/root")
    stderr = (tmp_path / "stderr.log").read_text(encoding="utf-8")

    assert (sync_status, sync_body) == (200, b'{"ok":true}'), stderr
    assert sync_headers["x-handler"] == "sync", stderr
    assert "content-type" not in sync_headers, stderr
    assert sync_headers["access-control-allow-origin"] == "https://root.example", stderr
    assert (static[0], static[2]) == (200, b"hello static\n"), stderr
    assert (sentinel_document[0], sentinel_document[2]) == (200, b'{"doc":"sentinel-late"}'), stderr
    assert (root_document[0], root_document[2]) == (200, b'{"doc":"root"}'), stderr
    for document in (root_document, late_document, clash_document, sentinel_document):
        assert "x-answered-by" not in document[1], stderr
    if with_mount:
        assert (only_shadow[0], only_shadow[2]) == (200, b"shadow"), stderr
    else:
        assert only_shadow[0] == 404, stderr
    assert extra_document[0] == 404, stderr
    assert (publish[0], publish[2]) == (200, b"published"), stderr
    assert (late_document[0], late_document[2]) == (200, b'{"doc":"late"}'), stderr
    assert (clash_document[0], clash_document[2]) == (200, b'{"doc":"root-clash"}'), stderr
    assert run.proc.returncode == 0, stderr


@pytest.mark.parametrize("topology", ["embedded", "shm"])
def test_nested_vertebra_children(tmp_path: Path, topology: str) -> None:
    """``vtb run`` serves protocol children, WebSockets, lifespans, and discovery documents of nested mounts."""
    marker = tmp_path / "lifecycle.txt"
    data_file = tmp_path / "data.bin"
    data_file.write_bytes(_FILE_BYTES)
    with serve_vtb_run(
        tmp_path,
        topology,
        _NESTED_CHILDREN_MODULE_NAME,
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


@pytest.mark.parametrize("topology", ["embedded", "shm"])
def test_trailing_slashes_route_like_the_test_client_and_litestar(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, topology: str
) -> None:
    """``vtb run`` serves each trailing-slash shape with the status and body ``SyncTestClient`` gives."""
    site = tmp_path / "site"
    site.mkdir()
    (site / "index.html").write_bytes(b"<p>index</p>")
    (site / "page.txt").write_bytes(b"page")
    monkeypatch.setenv("TRAILING_SITE_DIR", str(site))

    with serve_vtb_run(
        tmp_path,
        topology,
        _TRAILING_SLASH_MODULE_NAME,
        _TRAILING_SLASH_MODULE,
        {"TRAILING_SITE_DIR": str(site)},
    ) as run:
        served = {(method, target): http_request(run.port, method, target) for method, target in _TRAILING_REQUESTS}
    stderr = (tmp_path / "stderr.log").read_text(encoding="utf-8")
    assert run.healthy, stderr
    expected = _in_process(tmp_path, monkeypatch)
    shared = _litestar()

    for (method, target), (status, headers, body, _chunks) in served.items():
        want_status, want_allow, want_body = expected[method, target]
        label = f"{method} {target}"
        assert status == want_status, f"{label}\n{stderr}"
        assert headers.get("allow", "") == want_allow, label
        if status < 400:
            assert body == want_body, label
        if (method, target) in shared:
            assert (status, _route_name(body) if status < 400 else None) == shared[method, target], label

    assert json.loads(served["GET", "/users//"][2]) == {
        "route": "users",
        "path": "/users",
        "raw_path": "/users//",
        "params": {},
    }
    assert json.loads(served["GET", "/files/a/b/"][2])["params"] == {"rest": "a/b"}
    assert _route_name(served["GET", "/strict//"][2]) == "strict-slash"
    assert served["GET", "/.well-known/doc/"][2] == b'{"doc":true}'
    assert served["GET", "/site/"][2] == b"<p>index</p>"
