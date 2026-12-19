"""End-to-end tests for root Python middleware around ASGI, RSGI, and WSGI mounts under ``vtb run``."""

import contextlib
import shutil
import subprocess
from collections.abc import Iterator
from pathlib import Path

import pytest
from websockets.sync.client import connect

from tests.integration.server.conftest import HttpExchange, http_request, serve_vtb_run

_MOUNTS_SOURCE = """\
import os
from collections.abc import Iterator
from pathlib import Path

from vertebra import CORSConfig, NextHandler, Vertebra, get
from vertebra._vertebra import Request, Response
from vertebra.framework.frontend.static import StaticFilesConfig, StaticFilesPlugin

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
            transport = protocol.response_stream(200, [("content-type", "text/plain")])
            for chunk in _CHUNKS:
                await transport.send_bytes(chunk)
            return
        if scope.path.endswith("/protocol"):
            protocol.response_str(200, [("content-type", "text/plain")], type(protocol).__name__)
            return
        protocol.response_str(200, [("content-type", "text/plain")], "rsgi-one")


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

_WRAPPED_ROOT_SOURCE = """

app = mounted(Vertebra(route_handlers=[health], middleware=[root_mark]))
"""

_CONTROL_ROOT_SOURCE = """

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

_WRAPPED_APP_MODULE = _MOUNTS_SOURCE + _WRAPPED_ROOT_SOURCE

_CONTROL_APP_MODULE = _MOUNTS_SOURCE + _CONTROL_ROOT_SOURCE

_STATIC_BYTES = b"served beside the mounts\n"

_UNARY_BODIES = {"asgi": b"asgi-one", "rsgi": b"rsgi-one", "wsgi": b"wsgi-one"}

_NATIVE_RSGI_PROTOCOL = b"RsgiHttpProtocol"


@contextlib.contextmanager
def _serving(tmp_path: Path, topology: str, module_name: str, module_source: str) -> Iterator[int]:
    """Run ``module_source`` under ``vtb run`` with cleartext HTTP/2 enabled until the context exits.

    Yields:
        The port of the healthy server.
    """
    with serve_vtb_run(tmp_path, topology, module_name, module_source, {"VERTEBRA_H2C": "1"}) as run:
        stderr_log = tmp_path / "stderr.log"
        assert run.healthy, f"vertebra-server ({topology}) never became healthy; stderr={stderr_log.read_text('utf-8')}"
        yield run.port


def _curl_http2_verbose(port: int, target: str) -> str:
    """Fetch ``target`` over cleartext HTTP/2 with prior knowledge.

    Returns:
        curl's verbose ``stderr``, which lists response headers and trailers as ``< name: value`` lines.
    """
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


@pytest.mark.parametrize("topology", ["embedded", "shm"])
def test_root_middleware_wraps_protocol_mount_responses(tmp_path: Path, topology: str) -> None:
    """Root Python middleware runs around unary and streamed ASGI, RSGI, and WSGI mount responses."""
    curl_available = shutil.which("curl") is not None
    h2_trace: str | None = None
    with _serving(tmp_path, topology, f"mount_mw_wrapped_{topology}", _WRAPPED_APP_MODULE) as port:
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
    """Offloaded CORS and static files answer around mounts the worker serves natively.

    The RSGI mount names the protocol object it receives: the native one here, a Python shim
    when root Python middleware wraps the mount.
    """
    static_dir = tmp_path / "static"
    static_dir.mkdir()
    (static_dir / "hello.txt").write_bytes(_STATIC_BYTES)
    monkeypatch.setenv("MOUNT_STATIC_DIR", str(static_dir))
    with _serving(tmp_path, topology, f"mount_mw_control_{topology}", _CONTROL_APP_MODULE) as port:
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
