"""End-to-end tests for ``request.app`` under ``vtb run`` in embedded and SHM topologies."""

from pathlib import Path

import pytest

from tests.integration.server.conftest import HttpExchange, http_request, serve_vtb_run

_REQUEST_APP_MODULE = """\
from vertebra import NextHandler, Vertebra, get
from vertebra._vertebra import Request, Response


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


@pytest.mark.parametrize("topology", ["embedded", "shm"])
def test_request_app_is_the_serving_app(tmp_path: Path, topology: str) -> None:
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
