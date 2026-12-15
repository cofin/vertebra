"""End-to-end trailing-slash routing under ``vtb run`` against ``SyncTestClient`` and Litestar."""

import importlib.util
import json
import sys
from pathlib import Path
from typing import Any

import pytest

from tests.integration.server.conftest import http_request, serve_vtb_run
from vertebra.testing import SyncTestClient

_MODULE_NAME = "trailing_slash_app"

_APP_MODULE = """\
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

_REQUESTS = (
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


def _route_name(body: bytes) -> str | None:
    """Return the ``route`` field of a handler's JSON body, or ``None`` for any other body."""
    try:
        decoded: Any = json.loads(body)
    except ValueError:
        return None
    return decoded.get("route") if isinstance(decoded, dict) else None


def _in_process(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> dict[tuple[str, str], Observed]:
    """Answer every request through ``SyncTestClient`` for the module ``vtb run`` serves.

    Returns:
        The status, ``allow`` header, and body for each ``(method, target)``.
    """
    spec = importlib.util.spec_from_file_location(_MODULE_NAME, tmp_path / f"{_MODULE_NAME}.py")
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, _MODULE_NAME, module)
    spec.loader.exec_module(module)
    observed: dict[tuple[str, str], Observed] = {}
    with SyncTestClient(module.app) as client:
        for method, target in _REQUESTS:
            response = client.request(method, target)
            observed[method, target] = (response.status_code, response.headers.get("allow", ""), response.content)
    return observed


def _litestar() -> dict[tuple[str, str], tuple[int, str | None]]:
    """Answer the shared route shapes through Litestar's ``TestClient``.

    Returns:
        The status and the ``route`` field of the body for each ``(method, target)`` Litestar shares.
    """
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
        for method, target in _REQUESTS:
            if target in _LITESTAR_SHAPES:
                response = client.request(method, target, follow_redirects=False)
                observed[method, target] = (response.status_code, _route_name(response.content))
    return observed


@pytest.mark.parametrize("topology", ["embedded", "shm"])
def test_trailing_slashes_route_like_the_test_client_and_litestar(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, topology: str
) -> None:
    """``vtb run`` serves each trailing-slash shape with the status and body ``SyncTestClient`` gives.

    A path ending in slashes serves the route without them, a catch-all captures no trailing slash,
    a route registered with its trailing slash keeps it, and a static directory request still serves
    its index. The routes both frameworks declare answer with Litestar's status and route, without
    a redirect. The ingress writes its own 404 body, so only the status of a miss is compared.
    """
    site = tmp_path / "site"
    site.mkdir()
    (site / "index.html").write_bytes(b"<p>index</p>")
    (site / "page.txt").write_bytes(b"page")
    monkeypatch.setenv("TRAILING_SITE_DIR", str(site))

    with serve_vtb_run(tmp_path, topology, _MODULE_NAME, _APP_MODULE, {"TRAILING_SITE_DIR": str(site)}) as run:
        served = {(method, target): http_request(run.port, method, target) for method, target in _REQUESTS}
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
