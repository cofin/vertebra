"""End-to-end tests for mounted ``Vertebra`` apps served by ``vtb run`` in embedded and SHM topologies."""

import gzip
import importlib.util
import re
import shutil
import subprocess
import sys
from pathlib import Path
from types import ModuleType

import pytest

from tests.integration.server.conftest import HttpExchange, http_request, serve_vtb_run
from vertebra.testing import SyncTestClient

_NESTED_APP_MODULE = """\
import os
from collections.abc import AsyncIterator
from pathlib import Path

from vertebra import Vertebra, get
from vertebra._vertebra import Request, Response
from vertebra.framework.frontend.static import StaticFilesConfig, StaticFilesPlugin
from vertebra.framework.middleware import AllowedHostsConfig, CompressionConfig, CORSConfig, NextHandler


class SubFailure(Exception):
    pass


async def root_mark(request: Request, call_next: NextHandler) -> Response:
    response = await call_next(request)
    response.append_header("x-root-mw", request.path)
    return response


async def sub_mark(request: Request, call_next: NextHandler) -> Response:
    response = await call_next(request)
    response.append_header("x-sub-mw", request.path)
    return response


async def sub_explode(request: Request, call_next: NextHandler) -> Response:
    if request.path == "/mwboom":
        raise SubFailure
    return await call_next(request)


def sub_failure(request: Request, exc: SubFailure) -> Response:
    return Response(418, b"sub-handled", [("content-type", "text/plain")], request.request_id)


def sub_not_found(request: Request, exc: Exception) -> Response:
    return Response(404, b"sub-404", [("content-type", "text/plain")], request.request_id)


@get("/health")
def health() -> bytes:
    return b"ok"


@get("/ping")
def root_ping() -> str:
    return "root"


@get("/ping")
def sub_ping(request: Request) -> str:
    return request.path


@get("/version")
def sub_version(request: Request) -> str:
    return request.http_version


@get("/items/{item_id:int}")
def sub_item(item_id: int) -> dict[str, int]:
    return {"item_id": item_id}


@get("/boom")
def sub_boom() -> str:
    raise SubFailure


@get("/mwboom")
def sub_mwboom() -> str:
    return "unreachable"


async def stream_chunks() -> AsyncIterator[bytes]:
    for chunk in (b"one", b"two", b"three"):
        yield chunk


@get("/stream")
async def sub_stream() -> tuple[int, list[tuple[str, str]], AsyncIterator[bytes]]:
    return 200, [("content-type", "text/plain")], stream_chunks()


@get("/stream")
async def zip_stream() -> tuple[int, list[tuple[str, str]], AsyncIterator[bytes]]:
    return 200, [("content-type", "text/plain")], stream_chunks()


@get("/big")
def zip_big(request: Request) -> Response:
    return Response(200, b"compressible " * 100, [("content-type", "text/plain")], request.request_id)


@get("/ping")
def deep_ping() -> str:
    return "deep"


@get("/ping")
def lazy_ping() -> str:
    return "lazy"


deep = Vertebra(route_handlers=[deep_ping])
lazy_sub = Vertebra(route_handlers=[lazy_ping])
zipped = Vertebra(
    route_handlers=[zip_stream, zip_big],
    compression_config=CompressionConfig(minimum_size=0),
)
sub = Vertebra(
    route_handlers=[sub_ping, sub_version, sub_item, sub_boom, sub_mwboom, sub_stream],
    middleware=[sub_mark, sub_explode],
    exception_handlers={SubFailure: sub_failure, 404: sub_not_found},
    cors_config=CORSConfig(allow_origins=("https://sub.example",)),
    allowed_hosts_config=AllowedHostsConfig(allowed_hosts=("127.0.0.1", "sub.allowed")),
    plugins=[
        StaticFilesPlugin(
            StaticFilesConfig(path="/static", directories=(Path(os.environ["NESTED_STATIC_DIR"]),))
        )
    ],
)
sub.mount("/deep", deep)
app = Vertebra(
    route_handlers=[health, root_ping],
    middleware=[root_mark],
    cors_config=CORSConfig(allow_origins=("https://root.example",)),
)
app.mount("/sub", sub)
app.mount("/lazy", f"{__name__}:lazy_sub")
app.mount("/zip", zipped)
"""

_STATIC_BYTES = b"hello from the mounted app\n"

_BIG_BODY = b"compressible " * 100

_H2Exchange = tuple[dict[str, str], str, list[int]]


def _curl_http2(port: int, target: str, headers: dict[str, str] | None = None) -> _H2Exchange:
    """Fetch ``target`` over cleartext HTTP/2 with prior knowledge.

    Returns:
        The lower-cased response headers, the response body decoded as UTF-8, and the sizes of the
        non-empty DATA payloads curl received, in order.
    """
    header_args = [arg for name, value in (headers or {}).items() for arg in ("-H", f"{name}: {value}")]
    completed = subprocess.run(
        [
            "curl",
            "-sS",
            "-i",
            "--http2-prior-knowledge",
            "--max-time",
            "5",
            "--trace-ascii",
            "%",
            *header_args,
            f"http://127.0.0.1:{port}{target}",
        ],
        capture_output=True,
        check=True,
    )
    head, _, body = completed.stdout.decode("utf-8").partition("\r\n\r\n")
    parsed: dict[str, str] = {}
    for line in head.split("\r\n")[1:]:
        name, _, value = line.partition(":")
        parsed[name.strip().lower()] = value.strip()
    data_sizes = [int(size) for size in re.findall(rb"<= Recv data, (\d+) bytes", completed.stderr) if int(size)]
    return parsed, body, data_sizes


def _reference_item_status(tmp_path: Path, module_name: str, monkeypatch: pytest.MonkeyPatch) -> int:
    """Return the status ``SyncTestClient`` gives ``GET /sub/items/x`` on the same app module.

    Returns:
        The in-process test client's status code.
    """
    with SyncTestClient(_load_app_module(tmp_path, module_name, monkeypatch).app) as client:
        return client.get("/sub/items/x", headers={"Host": "127.0.0.1"}).status_code


def _load_app_module(tmp_path: Path, module_name: str, monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    """Import the app module ``serve_vtb_run`` wrote to ``tmp_path``.

    Returns:
        The imported module, registered in ``sys.modules`` for the duration of the test.
    """
    spec = importlib.util.spec_from_file_location(module_name, tmp_path / f"{module_name}.py")
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, module_name, module)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize("topology", ["embedded", "shm"])
def test_nested_vertebra_http(tmp_path: Path, topology: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """A mounted ``Vertebra`` app serves its routes, middleware, handlers, built-ins, and static files under the server."""
    static_dir = tmp_path / "static"
    static_dir.mkdir()
    (static_dir / "hello.txt").write_bytes(_STATIC_BYTES)
    monkeypatch.setenv("NESTED_STATIC_DIR", str(static_dir))
    module_name = f"nested_http_app_{topology}"
    curl_available = shutil.which("curl") is not None
    exchanges: dict[str, HttpExchange] = {}
    h2_version: str | None = None
    h2_stream: _H2Exchange | None = None
    with serve_vtb_run(tmp_path, topology, module_name, _NESTED_APP_MODULE, {"VERTEBRA_H2C": "1"}) as run:
        port = run.port
        if run.healthy:
            exchanges = {
                "root": http_request(port, "GET", "/ping"),
                "sub": http_request(port, "GET", "/sub/ping"),
                "item": http_request(port, "GET", "/sub/items/3"),
                "item_bad": http_request(port, "GET", "/sub/items/x"),
                "missing": http_request(port, "GET", "/sub/nope"),
                "post": http_request(port, "POST", "/sub/ping", {"Content-Length": "0"}),
                "boom": http_request(port, "GET", "/sub/boom"),
                "mwboom": http_request(port, "GET", "/sub/mwboom"),
                "cors": http_request(port, "GET", "/sub/ping", {"Origin": "https://sub.example"}),
                "evil_host": http_request(port, "GET", "/sub/ping", {"Host": "evil.example"}),
                "allowed_host": http_request(port, "GET", "/sub/ping", {"Host": "sub.allowed"}),
                "root_evil_host": http_request(port, "GET", "/ping", {"Host": "evil.example"}),
                "static": http_request(port, "GET", "/sub/static/hello.txt"),
                "deep": http_request(port, "GET", "/sub/deep/ping"),
                "lazy": http_request(port, "GET", "/lazy/ping"),
                "stream": http_request(port, "GET", "/sub/stream", {"Origin": "https://sub.example"}),
                "zip_stream": http_request(port, "GET", "/zip/stream", {"Accept-Encoding": "gzip"}),
                "zip_big": http_request(port, "GET", "/zip/big", {"Accept-Encoding": "gzip"}),
                "version": http_request(port, "GET", "/sub/version"),
            }
            if curl_available:
                h2_version = _curl_http2(port, "/sub/version")[1]
                h2_stream = _curl_http2(port, "/sub/stream", {"Origin": "https://sub.example"})
    stderr = (tmp_path / "stderr.log").read_text(encoding="utf-8")
    assert run.healthy, f"vertebra-server ({topology}) never became healthy; stderr={stderr}"

    def status_body(name: str) -> tuple[int, bytes]:
        return exchanges[name][0], exchanges[name][2]

    assert status_body("root") == (200, b"root"), stderr
    assert exchanges["root"][1].get("x-root-mw") == "/ping", stderr
    assert status_body("sub") == (200, b"/ping"), stderr
    assert exchanges["sub"][1].get("x-root-mw") == "/sub/ping", stderr
    assert exchanges["sub"][1].get("x-sub-mw") == "/ping", stderr
    assert status_body("item") == (200, b'{"item_id":3}'), stderr
    assert exchanges["item_bad"][0] == _reference_item_status(tmp_path, module_name, monkeypatch), stderr
    assert status_body("missing") == (404, b"sub-404"), stderr
    assert exchanges["post"][0] == 405, stderr
    assert exchanges["post"][1].get("allow") == "GET", stderr
    assert status_body("boom") == status_body("mwboom") == (418, b"sub-handled"), stderr
    assert exchanges["cors"][1].get("access-control-allow-origin") == "https://sub.example", stderr
    assert exchanges["evil_host"][0] == 400, stderr
    assert status_body("allowed_host") == (200, b"/ping"), stderr
    assert status_body("root_evil_host") == (200, b"root"), stderr
    assert status_body("static") == (200, _STATIC_BYTES), stderr
    assert status_body("deep") == (200, b"deep"), stderr
    assert status_body("lazy") == (200, b"lazy"), stderr
    assert status_body("stream") == (200, b"onetwothree"), stderr
    assert exchanges["stream"][1].get("access-control-allow-origin") == "https://sub.example", stderr
    assert exchanges["stream"][1].get("transfer-encoding") == "chunked", stderr
    assert exchanges["stream"][3] == [b"one", b"two", b"three"], stderr
    assert status_body("zip_stream") == (200, b"onetwothree"), stderr
    assert "content-encoding" not in exchanges["zip_stream"][1], stderr
    assert exchanges["zip_stream"][3] == [b"one", b"two", b"three"], stderr
    assert exchanges["zip_big"][0] == 200, stderr
    assert exchanges["zip_big"][1].get("content-encoding") == "gzip", stderr
    assert gzip.decompress(exchanges["zip_big"][2]) == _BIG_BODY, stderr
    assert status_body("version") == (200, b"1.1"), stderr
    assert run.proc.returncode == 0, stderr
    if h2_version is None:
        pytest.skip("curl is not installed; HTTP/2 row not exercised")
    assert h2_version == "2", stderr
    assert h2_stream is not None
    assert h2_stream[0].get("access-control-allow-origin") == "https://sub.example", stderr
    assert h2_stream[1] == "onetwothree", stderr
    assert h2_stream[2] == [3, 3, 5], stderr


_CATCH_ALL_APP_MODULE = """\
from vertebra import Vertebra, get
from vertebra._vertebra import Request, Response


@get("/health")
def health() -> bytes:
    return b"ok"


@get("/{rest:path}")
def root_catch_all(request: Request) -> str:
    return "parent:" + request.path


@get("/admin/{rest:path}")
def admin_catch_all(request: Request) -> str:
    return "parent:" + request.path


@get("/api/{rest:path}")
def api_catch_all(request: Request) -> str:
    return "parent:" + request.path


@get("/blog/static")
def blog_static(request: Request) -> str:
    return "parent:" + request.path


@get("/shop/x/{rest:path}")
def shop_catch_all(request: Request) -> str:
    return "parent:" + request.path


@get("/")
def mounted_root(request: Request) -> str:
    return "mount:" + request.path


@get("/users")
def mounted_users(request: Request) -> str:
    return "mount:" + request.path


def mounted_not_found(request: Request, exc: Exception) -> Response:
    return Response(404, b"mount-404", [("content-type", "text/plain")], request.request_id)


async def asgi_app(scope, receive, send):
    if scope["type"] != "http":
        return
    await send({"type": "http.response.start", "status": 200, "headers": [(b"content-type", b"text/plain")]})
    await send({"type": "http.response.body", "body": ("asgi:" + scope["path"]).encode()})


def mounted() -> Vertebra:
    return Vertebra(route_handlers=[mounted_root, mounted_users], exception_handlers={404: mounted_not_found})


app = Vertebra(route_handlers=[health, root_catch_all, admin_catch_all, api_catch_all, blog_static, shop_catch_all])
app.mount("/admin", mounted())
app.mount("/blog", mounted())
app.mount("/shop", mounted())
app.mount("/api", asgi_app, protocol="asgi")
"""

_CATCH_ALL_EXPECTED = {
    "/admin/users": (200, b"mount:/users"),
    "/admin": (200, b"mount:/"),
    "/admin/": (200, b"mount:/"),
    "/admin/nope": (404, b"mount-404"),
    "/other/z": (200, b"parent:/other/z"),
    "/blog/static": (200, b"parent:/blog/static"),
    "/blog/users": (200, b"mount:/users"),
    "/shop/x/y": (200, b"parent:/shop/x/y"),
    "/shop/users": (200, b"mount:/users"),
    "/api/users": (200, b"asgi:/users"),
    "/api": (200, b"asgi:/"),
    "/api/": (200, b"asgi:/"),
}


def _serve_requests(
    tmp_path: Path,
    module_name: str,
    module_source: str,
    requests: list[tuple[str, str]],
) -> tuple[bool, dict[tuple[str, str], tuple[int, bytes]], str]:
    """Run ``module_source`` under ``vtb run`` and send each ``(method, target)`` once it is healthy.

    Returns:
        Whether ``/health`` answered, the ``(status, body)`` served for each request, and the server's ``stderr``.
    """
    served: dict[tuple[str, str], tuple[int, bytes]] = {}
    with serve_vtb_run(tmp_path, "embedded", module_name, module_source) as run:
        if run.healthy:
            for method, target in requests:
                status, _, body, _ = http_request(run.port, method, target)
                served[method, target] = (status, body)
    return run.healthy, served, (tmp_path / "stderr.log").read_text(encoding="utf-8")


def test_mount_shadows_parent_catch_all_at_its_prefix(tmp_path: Path) -> None:
    """A parent catch-all at a mount's prefix starts cleanly and yields that prefix to the mount."""
    healthy, served, stderr = _serve_requests(
        tmp_path, "catch_all_mount_app", _CATCH_ALL_APP_MODULE, [("GET", target) for target in _CATCH_ALL_EXPECTED]
    )
    assert healthy, f"vertebra-server never became healthy; stderr={stderr}"
    assert {target: result for (_, target), result in served.items()} == _CATCH_ALL_EXPECTED, stderr


_SHARED_PREFIX_APP_MODULE = """\
from vertebra import Vertebra, get, post, route
from vertebra._vertebra import Request


@get("/health")
def health() -> bytes:
    return b"ok"


@get("/admin")
def admin_page(request: Request) -> str:
    return "parent:" + request.path


@get("/admin/{item_id}")
def admin_item(item_id: str) -> str:
    return "parent-item:" + item_id


@get("/admin/{item_id}/edit")
def admin_edit(item_id: str) -> str:
    return "parent-edit:" + item_id


@get("/{slug}")
def page(slug: str) -> str:
    return "parent-page:" + slug


@get("/")
def admin_root(request: Request) -> str:
    return "admin:" + request.path


@post("/")
def admin_create(request: Request) -> str:
    return "admin-post:" + request.path


@get("/{item_id}/x")
def admin_item_x(request: Request) -> str:
    return "admin:" + request.path


@route("/trace", http_method="TRACE")
def admin_trace(request: Request) -> str:
    return "admin-trace:" + request.method


@get("/")
def spa_index(request: Request) -> str:
    return "spa:" + request.path


@get("/{rest:path}")
def spa_page(request: Request) -> str:
    return "spa:" + request.path


app = Vertebra(route_handlers=[health, admin_page, admin_item, admin_edit, page])
app.mount("/admin", Vertebra(route_handlers=[admin_root, admin_create, admin_item_x, admin_trace]))
app.mount("/", Vertebra(route_handlers=[spa_index, spa_page]))
"""

_SHARED_PREFIX_REQUESTS = [
    (method, target)
    for method in ("GET", "HEAD", "POST", "TRACE", "PURGE")
    for target in (
        "/admin",
        "/admin/",
        "/admin/5",
        "/admin/5/",
        "/admin/5/edit",
        "/admin/5/x",
        "/admin/x/y",
        "/admin/trace",
        "/foo",
        "/foo/",
        "/",
        "/x/y",
    )
]


def test_mount_and_parent_routes_share_a_prefix(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Parent exact and parameter routes beside a mount answer as ``SyncTestClient`` does, per method.

    The mount takes every method its parent routes do not serve, ``TRACE`` and extension methods included.
    """
    module_name = "shared_prefix_mount_app"
    healthy, served, stderr = _serve_requests(tmp_path, module_name, _SHARED_PREFIX_APP_MODULE, _SHARED_PREFIX_REQUESTS)
    assert healthy, f"vertebra-server never became healthy; stderr={stderr}"
    reference: dict[tuple[str, str], tuple[int, bytes]] = {}
    with SyncTestClient(_load_app_module(tmp_path, module_name, monkeypatch).app) as client:
        for method, target in _SHARED_PREFIX_REQUESTS:
            response = client.request(method, target, headers={"Host": "127.0.0.1"})
            reference[method, target] = (response.status_code, response.content)
    assert served == reference, stderr
    assert reference["GET", "/admin/"] == reference["GET", "/admin"] == (200, b"parent:/admin")
    assert reference["POST", "/admin/"] == (200, b"admin-post:/")
    assert reference["GET", "/admin/5/"] == (200, b"parent-item:5")
    assert reference["GET", "/admin/5/x"] == (200, b"admin:/5/x")
    assert reference["GET", "/foo/"] == (200, b"parent-page:foo")
    assert reference["GET", "/x/y"] == (200, b"spa:/x/y")
    assert reference["TRACE", "/admin/trace"] == (200, b"admin-trace:TRACE")
