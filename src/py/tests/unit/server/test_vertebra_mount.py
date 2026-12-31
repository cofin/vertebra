"""Unit tests for the runner that serves a mounted ``Vertebra`` app under the worker."""

import asyncio
import concurrent.futures
import threading
from collections.abc import AsyncIterator, Iterator
from typing import Any

import pytest

from vertebra import FromQuery, Route, Vertebra, get, post
from vertebra._vertebra import STREAM_FLAG_FINAL, Request, Response
from vertebra._vertebra._testing import TestResponseSink as NativeSink
from vertebra.framework.exceptions import NotAuthorizedException
from vertebra.framework.middleware import NextHandler
from vertebra.server import responses
from vertebra.server.discovery import DiscoveryDocument
from vertebra.server.dispatch.batch import _MOUNT_HANDLER_MASK, dispatch_batch, partition_batch
from vertebra.server.loops import EventLoopPool
from vertebra.server.mounts.middleware import wrap_mount_runners
from vertebra.server.mounts.runners import MountedAppRunner
from vertebra.server.mounts.spec import instantiate_mount_runners
from vertebra.server.protocols.asgi.runner import AsgiRunner
from vertebra.server.protocols.detect import detect_interface
from vertebra.server.protocols.rsgi.adapter import RsgiAdapter
from vertebra.server.protocols.wsgi.adapter import WsgiAdapter
from vertebra.server.worker import build_exception_context, resolve_app_middlewares
from vertebra.server.worker.lifespan import enter_shared_lifespan
from vertebra.testing import AsyncTestClient
from vertebra.utils.serializers import decode_json, encode_json_bytes


def _runner(
    app: Vertebra,
    prefix: str = "/sub",
    *,
    joined_prefix: str | None = None,
    children: tuple[tuple[str, str, Any, str], ...] = (),
    parent: Vertebra | None = None,
    inherit_state: bool = True,
    inherit_before_send: bool = True,
    child_options: tuple[Any, ...] = (),
) -> MountedAppRunner:
    """Build a runner for ``app`` the way the worker resolves a mounted app."""
    parent_app = parent if parent is not None else Vertebra()
    return MountedAppRunner(
        app,
        prefix=prefix,
        joined_prefix=prefix if joined_prefix is None else joined_prefix,
        context=build_exception_context(app, None),
        middlewares=resolve_app_middlewares(app, rust_offload_active=False),
        children=children,
        parent_middlewares=resolve_app_middlewares(parent_app),
        parent_context=build_exception_context(parent_app, None),
        inherit_state=inherit_state,
        inherit_before_send=inherit_before_send,
        child_options=child_options,
    )


def _mounted(sub: Vertebra, prefix: str = "/sub") -> Vertebra:
    """Mount ``sub`` at ``prefix`` under an empty root app."""
    root = Vertebra()
    root.mount(prefix, sub)
    return root


def _header(response: Response, name: str) -> str | None:
    """Return the first value of header ``name`` on a native response."""
    wanted = name.lower().encode("latin-1")
    for key, value in response.headers:
        if key.lower() == wanted:
            return value.decode("latin-1")
    return None


async def _status_and_body(runner: MountedAppRunner, request: Request) -> tuple[int, bytes]:
    """Return the status and body bytes the runner produces for ``request``."""
    response = await runner.handle(request)
    return response.status, bytes(response.body)


def _build_core_sub() -> Vertebra:
    """Create a mounted app with path, query, typed, version, state, and guarded routes."""

    def token_guard(request: Request) -> None:
        if request.headers.get("x-token") != "secret":
            raise NotAuthorizedException(detail="missing token")

    @get("/ping", name="ping")
    def ping(request: Request) -> dict[str, str]:
        return {"path": request.path, "url": request.url_for("ping")}

    @get("/items/{item_id:int}")
    def read_item(item_id: int) -> dict[str, int]:
        return {"id": item_id}

    @get("/q")
    def query(x: FromQuery[str]) -> dict[str, str]:
        return {"x": x}

    @get("/echo/{name}")
    def echo(request: Request, name: str) -> dict[str, str]:
        return {"name": name, "path": request.path}

    @get("/version")
    def version(request: Request) -> dict[str, str]:
        return {"version": request.http_version}

    @get("/state")
    def state(request: Request) -> dict[str, bool]:
        return {"leaked": "parent_key" in request.state}

    @get("/guarded", guards=[token_guard])
    def guarded() -> dict[str, bool]:
        return {"ok": True}

    def not_found(request: Request, exc: Exception) -> Response:
        return Response(404, b"mounted-404", [("content-type", "text/plain")], request.request_id)

    return Vertebra(
        route_handlers=[ping, read_item, query, echo, version, state, guarded],
        exception_handlers={404: not_found},
    )


@pytest.mark.parametrize(
    "path",
    [
        "/sub/ping",
        "/sub/items/3",
        "/sub/items/x",
        "/sub/q?x=a%20b",
        "/sub/echo/a%20b",
        "/sub/nope",
        "/sub/guarded",
        "/sub/version",
    ],
)
async def test_handle_matches_test_client(path: str) -> None:
    """The runner answers each mounted route with the status and body the test client gives."""
    sub = _build_core_sub()
    async with AsyncTestClient(_mounted(sub)) as client:
        expected = await client.get(path)
    status, body = await _status_and_body(_runner(sub), Request.from_parts("GET", path))
    assert (status, body) == (expected.status_code, expected.content)


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        ("/sub/ping", b'{"path":"/ping","url":"/ping"}'),
        ("/sub/items/3", b'{"id":3}'),
        ("/sub/q?x=a%20b", b'{"x":"a b"}'),
        ("/sub/nope", b"mounted-404"),
    ],
)
async def test_handle_strips_prefix_and_runs_mounted_app(path: str, expected: bytes) -> None:
    """The mounted app sees the stripped path, its own routes, its query bytes, and its own 404."""
    status, body = await _status_and_body(_runner(_build_core_sub()), Request.from_parts("GET", path))
    assert body == expected
    assert status == (404 if path == "/sub/nope" else 200)


@pytest.mark.parametrize("path", ["/sub", "/sub/"])
async def test_handle_dispatches_bare_prefix_as_root(path: str) -> None:
    """The bare prefix dispatches to the mounted app's ``/`` route."""

    @get("/")
    def index(request: Request) -> str:
        return request.path

    status, body = await _status_and_body(_runner(Vertebra(route_handlers=[index])), Request.from_parts("GET", path))
    assert (status, body) == (200, b"/")


@pytest.mark.parametrize("suffix", ["/items/", "//items/"])
async def test_mounted_handler_preserves_raw_path(suffix: str) -> None:
    """Native handlers see the normalized route and the original suffix bytes."""

    @get("/items")
    def items(request: Request) -> dict[str, str]:
        return {"path": request.path, "raw": request.raw_path.decode("ascii")}

    runner = _runner(Vertebra(route_handlers=[items]))
    status, body = await _status_and_body(runner, Request.from_parts("GET", f"/sub{suffix}"))
    assert status == 200
    assert decode_json(body) == {"path": "/items", "raw": suffix}


async def test_handle_reports_mounted_method_not_allowed() -> None:
    """A wrong method under the prefix returns the mounted app's 405 with ``Allow``."""
    response = await _runner(_build_core_sub()).handle(Request.from_parts("POST", "/sub/ping"))
    assert response.status == 405
    assert _header(response, "allow") == "GET"


async def test_parent_and_child_routes_with_same_path_do_not_collide() -> None:
    """Parent and child both define ``GET /ping`` and each keeps its own handler."""

    @get("/ping")
    def parent_ping() -> str:
        return "parent"

    @get("/ping")
    def child_ping() -> str:
        return "child"

    sub = Vertebra(route_handlers=[child_ping])
    parent = Vertebra(route_handlers=[parent_ping])
    status, body = await _status_and_body(_runner(sub, parent=parent), Request.from_parts("GET", "/sub/ping"))
    assert (status, body) == (200, b"child")


async def test_mounted_middleware_sees_stripped_path() -> None:
    """Mounted middleware runs around the mounted route with the stripped path."""

    async def record_path(request: Request, call_next: NextHandler) -> Response:
        response = await call_next(request)
        response.append_header("x-mounted-path", request.path)
        return response

    @get("/ping")
    def ping() -> str:
        return "pong"

    sub = Vertebra(route_handlers=[ping], middleware=[record_path])
    response = await _runner(sub).handle(Request.from_parts("GET", "/sub/ping"))
    assert response.status == 200
    assert _header(response, "x-mounted-path") == "/ping"


async def test_mounted_middleware_exception_uses_mounted_handler() -> None:
    """An exception from mounted middleware renders through the mounted app's exception handlers."""

    async def explode(request: Request, call_next: NextHandler) -> Response:
        msg = "middleware failure"
        raise ValueError(msg)

    def on_value_error(request: Request, exc: Exception) -> Response:
        return Response(418, f"mounted:{exc}".encode(), [("content-type", "text/plain")], request.request_id)

    @get("/ping")
    def ping() -> str:
        return "pong"

    sub = Vertebra(route_handlers=[ping], middleware=[explode], exception_handlers={ValueError: on_value_error})
    async with AsyncTestClient(_mounted(sub)) as client:
        expected = await client.get("/sub/ping")
    status, body = await _status_and_body(_runner(sub), Request.from_parts("GET", "/sub/ping"))
    assert (status, body) == (expected.status_code, expected.content) == (418, b"mounted:middleware failure")


@pytest.mark.parametrize("version", ["1.0", "1.1", "2", "3"])
async def test_rebuilt_request_keeps_http_version(version: str) -> None:
    """The mounted handler sees the HTTP version of the source request."""
    source = Request.from_parts("GET", "/sub/version", http_version=version)
    status, body = await _status_and_body(_runner(_build_core_sub()), source)
    assert (status, body) == (200, f'{{"version":"{version}"}}'.encode())


@pytest.mark.parametrize(
    ("inherit_state", "expected_body"),
    [(True, b'{"leaked":true}'), (False, b'{"leaked":false}')],
    ids=["inherit-default", "inherit-disabled"],
)
async def test_rebuilt_request_state_inheritance(inherit_state: bool, expected_body: bytes) -> None:
    """Mounted requests inherit parent ``request.state`` by default and can opt out."""
    source = Request.from_parts("GET", "/sub/state")
    source.state["parent_key"] = True
    status, body = await _status_and_body(_runner(_build_core_sub(), inherit_state=inherit_state), source)
    assert (status, body) == (200, expected_body)


async def test_rebuilt_request_keeps_request_id_and_marks_source() -> None:
    """The response keeps the source request ID, and the source request is marked as mount-matched."""
    source = Request.from_parts("GET", "/sub/ping", request_id=4242)
    response = await _runner(_build_core_sub()).handle(source)
    assert response.request_id == 4242
    assert source.state["_vertebra_mount_matched"] is True


@pytest.mark.parametrize(
    "bodies",
    [(b'{"v":1}',), (b'{"v":1}', b'{"v":2}')],
    ids=["published-after-start", "republished-same-path"],
)
async def test_handle_serves_discovery_documents_published_after_start(bodies: tuple[bytes, ...]) -> None:
    """A document published after the runner is built is served, and a republished one serves its new body."""
    sub = _build_core_sub()
    runner = _runner(sub)
    for body in bodies:
        sub.publish_discovery_document(DiscoveryDocument(path="/.well-known/x.json", body=body))
        response = await runner.handle(Request.from_parts("GET", "/sub/.well-known/x.json"))
        assert (response.status, bytes(response.body)) == (200, body)


def _normalize_prefix(raw_prefix: str) -> str:
    """Normalize a declared mount prefix to ``""`` or ``"/segment"`` without a trailing slash."""
    stripped = raw_prefix.strip("/")
    return f"/{stripped}" if stripped else ""


def _build_tree(
    app: Vertebra,
    prefix: str,
    joined_prefix: str,
    parent: Vertebra,
    *,
    mount_index: int = 0,
) -> MountedAppRunner:
    """Build a runner for ``app`` with a runner for every mount declared inside it."""
    children: list[tuple[str, str, Any, str]] = []
    child_opts: list[Any] = []
    for idx, (raw_prefix, target, declared) in enumerate(app.mounts):
        opts = app.mount_options_at(idx)
        child_opts.append(opts)
        relative = _normalize_prefix(raw_prefix)
        child_joined = f"{joined_prefix}{relative}"
        if isinstance(target, Vertebra):
            children.append(
                (relative, child_joined, _build_tree(target, relative, child_joined, app, mount_index=idx), "vertebra")
            )
            continue
        protocol = detect_interface(target) if declared == "auto" else declared
        if protocol == "asgi":
            child_runner: Any = AsgiRunner(target, mount_prefix=child_joined)
        elif protocol == "rsgi":
            child_runner = RsgiAdapter(target, mount_prefix=child_joined)
        else:
            child_runner = WsgiAdapter(target, mount_prefix=child_joined)
        child_runner._inherit_state = opts.inherit_state
        child_runner._inherit_before_send = opts.inherit_before_send
        children.append((relative, child_joined, child_runner, protocol))
    parent_opts = parent.mount_options_at(mount_index)
    return _runner(
        app,
        prefix,
        joined_prefix=joined_prefix,
        children=tuple(children),
        parent=parent,
        inherit_state=parent_opts.inherit_state,
        inherit_before_send=parent_opts.inherit_before_send,
        child_options=tuple(child_opts),
    )


def _root_runner(root: Vertebra) -> MountedAppRunner:
    """Return the runner for the single ``Vertebra`` mount on ``root``."""
    raw_prefix, sub, _ = root.mounts[0]
    prefix = _normalize_prefix(raw_prefix)
    return _build_tree(sub, prefix, prefix, root)


async def _asgi_echo(scope: dict[str, Any], receive: Any, send: Any) -> None:
    """ASGI app answering with its scope's ``root_path`` and ``path``."""
    if scope["type"] != "http":
        return
    await receive()
    body = encode_json_bytes({"kind": "asgi", "root_path": scope["root_path"], "path": scope["path"]})
    await send({"type": "http.response.start", "status": 200, "headers": [(b"content-type", b"application/json")]})
    await send({"type": "http.response.body", "body": body})


def _wsgi_echo(environ: dict[str, Any], start_response: Any) -> list[bytes]:
    """WSGI app answering with its environ's ``SCRIPT_NAME`` and ``PATH_INFO``."""
    start_response("200 OK", [("content-type", "application/json")])
    return [
        encode_json_bytes(
            {"kind": "wsgi", "script_name": environ.get("SCRIPT_NAME", ""), "path_info": environ.get("PATH_INFO", "")}
        )
    ]


class _RsgiEcho:
    """RSGI app answering with its scope's path."""

    async def __rsgi__(self, scope: Any, protocol: Any) -> None:
        await protocol.read()
        protocol.write_bytes(200, [("content-type", "application/json")], encode_json_bytes({"path": scope.path}))


def _build_children_root() -> Vertebra:
    """Create a root with a mounted app holding nested ``Vertebra``, ASGI, WSGI, and RSGI children."""

    @get("/ping")
    def deeper_ping(request: Request) -> dict[str, str]:
        return {"app": "deeper", "path": request.path}

    @get("/ping")
    def deep_ping(request: Request) -> dict[str, str]:
        return {"app": "deep", "path": request.path}

    @get("/{rest:path}")
    def sub_catchall(rest: str) -> dict[str, str]:
        return {"app": "sub", "rest": rest}

    deeper = Vertebra(route_handlers=[deeper_ping])
    deep = Vertebra(route_handlers=[deep_ping])
    deep.mount("/deeper", deeper)
    sub = Vertebra(route_handlers=[sub_catchall])
    sub.mount("/deep", deep)
    sub.mount("/asgi", _asgi_echo)
    sub.mount("/wsgi", _wsgi_echo, protocol="wsgi")
    sub.mount("/rsgi", _RsgiEcho())
    return _mounted(sub)


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        ("/sub/deep/ping", {"app": "deep", "path": "/ping"}),
        ("/sub/deep/deeper/ping", {"app": "deeper", "path": "/ping"}),
        ("/sub/asgi/x", {"kind": "asgi", "root_path": "/sub/asgi", "path": "/x"}),
        ("/sub/wsgi/x", {"kind": "wsgi", "script_name": "/sub/wsgi", "path_info": "/x"}),
        ("/sub/asgi/items/", {"kind": "asgi", "root_path": "/sub/asgi", "path": "/items/"}),
        ("/sub//asgi//items/", {"kind": "asgi", "root_path": "/sub/asgi", "path": "//items/"}),
        ("/sub/wsgi/items/", {"kind": "wsgi", "script_name": "/sub/wsgi", "path_info": "/items/"}),
        ("/sub//wsgi//items/", {"kind": "wsgi", "script_name": "/sub/wsgi", "path_info": "//items/"}),
        ("/sub/rsgi/x", None),
        ("/sub/other", {"app": "sub", "rest": "other"}),
    ],
)
async def test_children_route_like_test_client(path: str, expected: dict[str, str] | None) -> None:
    """Children at every depth and protocol answer as the test client answers them."""
    root = _build_children_root()
    async with AsyncTestClient(root) as client:
        reference = await client.get(path)
    response = await _root_runner(root).handle(Request.from_parts("GET", path))
    assert (response.status, bytes(response.body)) == (reference.status_code, reference.content)
    assert response.status == 200
    if expected is not None:
        assert decode_json(bytes(response.body)) == expected


@pytest.mark.parametrize(
    ("child_prefix", "route_path", "path", "reaches_child"),
    [
        ("/files", "/files/{rest:path}", "/sub/files/x", True),
        ("/files/static", "/files/{rest:path}", "/sub/files/static/x", True),
        ("/files/static", "/files/{rest:path}", "/sub/files/other", False),
        ("/asgi", "/{rest:path}", "/sub/asgi/x", True),
        ("/asgi", "/a/b/{rest:path}", "/sub/asgi/x", True),
        ("/asgi", "/asgi/x", "/sub/asgi/x", False),
    ],
)
async def test_child_precedence_against_parent_routes(
    child_prefix: str,
    route_path: str,
    path: str,
    reaches_child: bool,
) -> None:
    """A child wins over a catch-all with no more static segments, and loses to plain routes."""
    sub = Vertebra(route_handlers=[Route(method="GET", path=route_path, handler=lambda: {"app": "sub"})])
    sub.mount(child_prefix, _asgi_echo)
    root = _mounted(sub)
    async with AsyncTestClient(root) as client:
        reference = await client.get(path)
    response = await _root_runner(root).handle(Request.from_parts("GET", path))
    assert (response.status, bytes(response.body)) == (reference.status_code, reference.content)
    assert (decode_json(bytes(response.body)).get("kind") == "asgi") is reaches_child


@pytest.mark.parametrize(("path", "expected_status"), [("/a/x", 200), ("/a/y", 404)])
async def test_root_child_under_mounted_app(path: str, expected_status: int) -> None:
    """A ``/`` child of the app at ``/a`` serves every path its parent's routes leave."""

    @get("/x")
    def x_route(request: Request) -> dict[str, str]:
        return {"app": "child", "path": request.path}

    child = Vertebra(route_handlers=[x_route])
    sub = Vertebra()
    sub.mount("/", child)
    root = _mounted(sub, "/a")
    async with AsyncTestClient(root) as client:
        reference = await client.get(path)
    response = await _root_runner(root).handle(Request.from_parts("GET", path))
    assert (response.status, bytes(response.body)) == (reference.status_code, reference.content)
    assert response.status == expected_status


@pytest.mark.parametrize("path", ["/sub/asgi/x", "/sub/asgi/y"])
async def test_child_mount_wins_over_parent_method_mismatch_and_not_found(path: str) -> None:
    """A child takes paths that would otherwise be the parent's 404 or 405."""

    @post("/asgi/x")
    def post_only() -> str:
        return "post"

    sub = Vertebra(route_handlers=[post_only])
    sub.mount("/asgi", _asgi_echo)
    response = await _root_runner(_mounted(sub)).handle(Request.from_parts("GET", path))
    assert decode_json(bytes(response.body))["kind"] == "asgi"


async def _asgi_boom(scope: dict[str, Any], receive: Any, send: Any) -> None:
    """ASGI app that raises ``ValueError`` for every HTTP request."""
    msg = "child failure"
    raise ValueError(msg)


def _wsgi_boom(environ: dict[str, Any], start_response: Any) -> list[bytes]:
    """WSGI app that raises ``ValueError`` for every request."""
    msg = "child failure"
    raise ValueError(msg)


def _wsgi_yield_boom(environ: dict[str, Any], start_response: Any) -> Iterator[bytes]:
    """WSGI app that yields a body chunk and then raises ``ValueError``."""
    start_response("200 OK", [("content-type", "application/octet-stream")])
    yield b"partial"
    msg = "child failure"
    raise ValueError(msg)


def _wsgi_write_boom(environ: dict[str, Any], start_response: Any) -> list[bytes]:
    """WSGI app that sends a body chunk through ``write`` and then raises ``ValueError``."""
    write = start_response("200 OK", [("content-type", "application/octet-stream")])
    write(b"partial")
    msg = "child failure"
    raise ValueError(msg)


class _RsgiBoom:
    """RSGI app that raises ``ValueError`` for every request."""

    async def __rsgi__(self, scope: Any, protocol: Any) -> None:
        msg = "child failure"
        raise ValueError(msg)


def _on_value_error(request: Request, exc: Exception) -> Response:
    """Answer a ``ValueError`` with ``418`` and the error message."""
    return Response(418, f"mounted handler: {exc}".encode(), [("content-type", "text/plain")], request.request_id)


def _build_failing_sub(target: str, *, with_handler: bool, with_middleware: bool) -> Vertebra:
    """Create a mounted app whose ``/child/x`` raises ``ValueError`` from a route or a ``target`` child mount."""

    @get("/child/x")
    def route_boom() -> None:
        msg = "child failure"
        raise ValueError(msg)

    sub = Vertebra(
        route_handlers=[route_boom] if target == "route" else (),
        middleware=[_path_recorder("x-mounted-path")] if with_middleware else None,
        exception_handlers={ValueError: _on_value_error} if with_handler else None,
    )
    children: dict[str, tuple[Any, str]] = {
        "asgi": (_asgi_boom, "asgi"),
        "wsgi": (_wsgi_boom, "wsgi"),
        "wsgi_yield": (_wsgi_yield_boom, "wsgi"),
        "wsgi_write": (_wsgi_write_boom, "wsgi"),
        "rsgi": (_RsgiBoom(), "rsgi"),
    }
    if target != "route":
        child, protocol = children[target]
        sub.mount("/child", child, protocol=protocol)
    return sub


@pytest.mark.parametrize(
    ("target", "with_handler", "with_middleware", "expected_status", "expected_body"),
    [
        *(
            (protocol, with_handler, with_middleware, 500, b"Internal Server Error")
            for protocol in ("wsgi", "wsgi_yield", "wsgi_write", "asgi", "rsgi")
            for with_handler in (True, False)
            for with_middleware in (False, True)
        ),
        ("route", True, False, 418, b"mounted handler: child failure"),
    ],
)
async def test_child_exception_answers_like_test_client(
    target: str,
    with_handler: bool,
    with_middleware: bool,
    expected_status: int,
    expected_body: bytes,
) -> None:
    """A raising child answers ``500`` as a top-level mount does; a raising route uses the mounted app's handler."""
    root = _mounted(_build_failing_sub(target, with_handler=with_handler, with_middleware=with_middleware))
    async with AsyncTestClient(root) as client:
        reference = await client.get("/sub/child/x")
    response = await _root_runner(root).handle(Request.from_parts("GET", "/sub/child/x"))
    assert (response.status, bytes(response.body), _header(response, "content-type")) == (
        expected_status,
        expected_body,
        "text/plain",
    )
    assert (reference.status_code, reference.content, reference.headers["content-type"]) == (
        expected_status,
        expected_body,
        "text/plain",
    )


def _path_recorder(header: str) -> Any:
    """Return middleware that adds the request path it saw as response header ``header``."""

    async def record(request: Request, call_next: NextHandler) -> Response:
        response = await call_next(request)
        response.append_header(header, request.path)
        return response

    return record


def _build_wrapped_root(*, root_middleware: tuple[Any, ...] = (), before_send: tuple[Any, ...] = ()) -> Vertebra:
    """Create a root with middleware and hooks around a mounted app with its own middleware."""

    @get("/ping")
    def ping() -> str:
        return "pong"

    sub = Vertebra(route_handlers=[ping], middleware=[_path_recorder("x-mounted-path")])
    root = Vertebra(middleware=list(root_middleware), before_send=list(before_send))
    root.mount("/sub", sub)
    return root


async def _run(runner: MountedAppRunner, request: Request) -> list[Response]:
    """Run ``request`` through root middleware and the runner, collecting submitted responses."""
    submitted: list[Response] = []
    await runner.run(request, submitted.append)
    return submitted


async def test_run_wraps_mounted_app_in_root_middleware() -> None:
    """Root middleware sees the full path and mounted middleware sees the stripped path."""
    root = _build_wrapped_root(root_middleware=(_path_recorder("x-root-path"),))
    async with AsyncTestClient(root) as client:
        reference = await client.get("/sub/ping")
    submitted = await _run(_root_runner(root), Request.from_parts("GET", "/sub/ping", request_id=77))
    assert len(submitted) == 1
    response = submitted[0]
    assert response.request_id == 77
    assert (response.status, bytes(response.body)) == (reference.status_code, reference.content)
    assert _header(response, "x-root-path") == reference.headers["x-root-path"] == "/sub/ping"
    assert _header(response, "x-mounted-path") == reference.headers["x-mounted-path"] == "/ping"


@pytest.mark.parametrize(
    ("inherit_before_send", "expected_header"),
    [(True, "ran"), (False, None)],
    ids=["inherit-default", "inherit-disabled"],
)
async def test_run_root_before_send_on_mounted_response(
    inherit_before_send: bool,
    expected_header: str | None,
) -> None:
    """Root ``before_send`` hooks run on mounted responses by default and skip when disabled."""

    def mark(response: Response, request: Request) -> None:
        response.append_header("x-root-hook", "ran")

    @get("/ping")
    def ping() -> str:
        return "pong"

    sub = Vertebra(route_handlers=[ping], middleware=[_path_recorder("x-mounted-path")])
    root = Vertebra(before_send=(mark,))
    root.mount("/sub", sub, inherit_before_send=inherit_before_send)
    submitted = await _run(_root_runner(root), Request.from_parts("GET", "/sub/ping"))
    assert _header(submitted[0], "x-root-hook") == expected_header


async def test_run_root_short_circuit_keeps_mounted_app_from_running() -> None:
    """Root middleware that answers itself keeps the mounted app from running."""

    async def deny(request: Request, call_next: NextHandler) -> Response:
        return Response(403, b"denied", [("content-type", "text/plain")], request.request_id)

    submitted = await _run(
        _root_runner(_build_wrapped_root(root_middleware=(deny,))),
        Request.from_parts("GET", "/sub/ping", request_id=9),
    )
    assert [(r.status, bytes(r.body), r.request_id) for r in submitted] == [(403, b"denied", 9)]
    assert _header(submitted[0], "x-mounted-path") is None


async def test_run_streams_mounted_handler_frames(monkeypatch: pytest.MonkeyPatch) -> None:
    """A streamed mounted response reaches the stream sink in order and ends with the final flag."""
    frames: list[tuple[int, int, int, bytes]] = []
    monkeypatch.setattr(
        responses.streaming,
        "submit_stream_frame",
        lambda req_id, status, flags, _headers, chunk: frames.append((req_id, status, flags, bytes(chunk))),
    )

    async def chunks() -> AsyncIterator[bytes]:
        yield b"alpha"
        yield b"beta"

    @get("/stream")
    async def stream() -> tuple[int, list[tuple[str, str]], AsyncIterator[bytes]]:
        return 200, [("content-type", "text/plain")], chunks()

    sub = Vertebra(route_handlers=[stream])
    root = Vertebra(middleware=[_path_recorder("x-root-path")])
    root.mount("/sub", sub)
    submitted = await _run(_root_runner(root), Request.from_parts("GET", "/sub/stream", request_id=31))
    assert submitted == []
    assert [chunk for req_id, _, _, chunk in frames if req_id == 31] == [b"", b"alpha", b"beta", b""]
    assert frames[-1][2] & STREAM_FLAG_FINAL


def test_dispatch_batch_schedules_vertebra_mount() -> None:
    """``dispatch_batch`` runs a ``"vertebra"`` mount entry through the runner on the event loop pool."""
    root = _build_wrapped_root(root_middleware=(_path_recorder("x-root-path"),))
    mounts: list[tuple[str, Any, str]] = [("/sub", _root_runner(root), "vertebra")]
    pool = EventLoopPool(size=1)
    try:
        batch = [Request.from_parts("GET", "/sub/ping", request_id=5, handler_id=_MOUNT_HANDLER_MASK | 0)]
        with NativeSink() as collector:
            dispatch_batch(partition_batch(batch, {}, mounts), mounts, pool)
            submitted = collector.wait_for(1)
    finally:
        pool.stop()
    assert (submitted[0].request_id, submitted[0].status, bytes(submitted[0].body)) == (5, 200, b"pong")
    assert _header(submitted[0], "x-root-path") == "/sub/ping"


def test_dispatch_batch_vertebra_mount_requires_scheduler() -> None:
    """A ``"vertebra"`` mount entry without an event loop pool raises ``RuntimeError``."""
    mounts: list[tuple[str, Any, str]] = [("/sub", _root_runner(_build_wrapped_root()), "vertebra")]
    batch = [Request.from_parts("GET", "/sub/ping", handler_id=_MOUNT_HANDLER_MASK | 0)]
    with pytest.raises(RuntimeError, match="EventLoopPool"):
        dispatch_batch(partition_batch(batch, {}, mounts), mounts, None)


_ROOT_LATE_DOCUMENT = DiscoveryDocument(path="/.well-known/late", body=b'{"doc":"root"}')


@pytest.mark.parametrize(
    ("mounted_holds_path", "method", "if_none_match", "expected"),
    [
        (False, "GET", "", (200, b'{"doc":"root"}')),
        (True, "GET", "", (200, b'{"doc":"root"}')),
        (True, "HEAD", "", (200, b"")),
        (True, "GET", _ROOT_LATE_DOCUMENT.etag, (304, b"")),
    ],
    ids=["no-clash", "root-wins-over-mount", "head", "not-modified"],
)
def test_dispatch_batch_serves_root_discovery_document_over_root_mount(
    mounted_holds_path: bool,
    method: str,
    if_none_match: str,
    expected: tuple[int, bytes],
) -> None:
    """A document the root publishes while serving answers in place of the app mounted at ``/``.

    The root's ``before_send`` runs on the document response, as in the test client.
    """

    def mark(response: Response, request: Request) -> None:
        response.append_header("x-root-hook", "ran")

    mounted = Vertebra()
    root = Vertebra(before_send=[mark])
    root.mount("/", mounted)
    mounts: list[tuple[str, Any, str]] = [("", _root_runner(root), "vertebra")]
    if mounted_holds_path:
        mounted.publish_discovery_document(DiscoveryDocument(path="/.well-known/late", body=b'{"doc":"mounted"}'))
    root.publish_discovery_document(_ROOT_LATE_DOCUMENT)
    headers = [("if-none-match", if_none_match)] if if_none_match else []
    batch = [
        Request.from_parts(
            method, "/.well-known/late", request_id=9, handler_id=_MOUNT_HANDLER_MASK | 0, headers=headers
        )
    ]
    pool = EventLoopPool(size=1)
    try:
        with NativeSink() as collector:
            dispatch_batch(
                partition_batch(batch, {}, mounts, discovery_documents=root._discovery_documents),
                mounts,
                pool,
                exception_context=build_exception_context(root, None),
            )
            submitted = collector.wait_for(1)
    finally:
        pool.stop()
    response = submitted[0]
    assert (response.request_id, response.status, bytes(response.body)) == (9, *expected)
    assert _header(response, "etag") == _ROOT_LATE_DOCUMENT.etag
    assert _header(response, "x-root-hook") == "ran"


@pytest.mark.parametrize(
    ("preflight", "expected_group"),
    [
        ((("access-control-allow-origin", "*"),), "discovery"),
        ((), "mount"),
    ],
    ids=["preflight-document", "document-without-preflight"],
)
def test_partition_batch_sends_options_to_a_document_only_with_preflight_headers(
    preflight: tuple[tuple[str, str], ...], expected_group: str
) -> None:
    """``OPTIONS`` for a root document without preflight headers reaches the ``/`` mount, as past the ingress."""
    root = Vertebra()
    root.mount("/", Vertebra())
    root.publish_discovery_document(
        DiscoveryDocument(path="/.well-known/late", body=b"{}", preflight_headers=preflight)
    )
    mounts: list[tuple[str, Any, str]] = [("", _root_runner(root), "vertebra")]
    batch = [Request.from_parts("OPTIONS", "/.well-known/late", handler_id=_MOUNT_HANDLER_MASK | 0)]

    plan = partition_batch(batch, {}, mounts, discovery_documents=root._discovery_documents)

    groups = {
        "discovery": [idx for idx, _req, _doc in plan.discovery],
        "mount": [idx for idx, _req in plan.mounts.get("", [])],
    }
    assert groups == {"discovery": [], "mount": []} | {expected_group: [0]}


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        ("/tenants/42/items/7", {"item_id": 7, "path": "/items/7"}),
        ("/tenants/42", {"item_id": 0, "path": "/"}),
    ],
)
async def test_handle_strips_parameterized_prefix_and_binds_child_params(
    path: str,
    expected: dict[str, int | str],
) -> None:
    """A parameterized mount prefix strips by segment count and passes dict path params to ``Request.from_parts``."""

    @get("/")
    def index(request: Request) -> dict[str, int | str]:
        return {"item_id": 0, "path": request.path}

    @get("/items/{item_id:int}")
    def read_item(request: Request, item_id: int) -> dict[str, int | str]:
        return {"item_id": item_id, "path": request.path}

    sub = Vertebra(route_handlers=[index, read_item])
    runner = _runner(sub, prefix="/tenants/{tenant_id:int}")
    response = await runner.handle(Request.from_parts("GET", path))
    assert response.status == 200
    assert decode_json(bytes(response.body)) == expected


@pytest.mark.parametrize(
    ("method", "preflight", "expected_status", "expected_body"),
    [
        ("GET", (), 200, b'{"doc":"mounted"}'),
        ("OPTIONS", (("access-control-allow-origin", "*"),), 204, b""),
        ("OPTIONS", (), 200, b"child-options"),
    ],
    ids=["get-doc-wins", "options-preflight-wins", "options-without-preflight-falls-through"],
)
async def test_mounted_discovery_document_precedence_over_root_child(
    method: str,
    preflight: tuple[tuple[str, str], ...],
    expected_status: int,
    expected_body: bytes,
) -> None:
    """Mounted discovery documents beat child mounts for ``GET`` and preflight ``OPTIONS`` only."""
    child = Vertebra(
        route_handlers=[Route(method="OPTIONS", path="/.well-known/x.json", handler=lambda: "child-options")]
    )
    sub = Vertebra()
    sub.mount("/", child)
    sub.publish_discovery_document(
        DiscoveryDocument(path="/.well-known/x.json", body=b'{"doc":"mounted"}', preflight_headers=preflight)
    )
    root = _mounted(sub)
    response = await _root_runner(root).handle(Request.from_parts(method, "/sub/.well-known/x.json"))
    assert (response.status, bytes(response.body)) == (expected_status, expected_body)


@pytest.mark.parametrize("protocol", ["asgi", "wsgi"])
async def test_nested_mount_forwards_concrete_prefix_and_path_params(protocol: str) -> None:
    """A protocol child sees the concrete root and any captures from both mount levels."""

    async def capture(scope: dict[str, Any], receive: Any, send: Any) -> None:
        await receive()
        body = encode_json_bytes([scope["root_path"], scope["path"], scope["path_params"]])
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": body})

    sub = Vertebra()
    if protocol == "asgi":
        sub.mount("/projects/{project_id:int}", capture, protocol="asgi")
    else:
        sub.mount("/projects/{project_id:int}", _wsgi_echo, protocol="wsgi")
    runner = _root_runner(_mounted(sub, "/tenants/{tenant_id:int}"))
    req = Request.from_parts("GET", "/tenants//42//projects/9//tasks/", path_params={"tenant_id": "42"})
    response = await runner.handle(req)
    assert response.status == 200
    payload = decode_json(bytes(response.body))
    if protocol == "asgi":
        assert payload == ["/tenants/42/projects/9", "//tasks/", {"tenant_id": "42", "project_id": "9"}]
    else:
        assert payload == {"kind": "wsgi", "script_name": "/tenants/42/projects/9", "path_info": "//tasks/"}


@pytest.mark.parametrize("protocol", ["vertebra", "asgi", "rsgi", "wsgi"])
async def test_nested_mount_streams_progressively(
    monkeypatch: pytest.MonkeyPatch,
    protocol: str,
) -> None:
    """Streaming responses from nested sub-apps submit frames chunk-by-chunk without full buffering."""
    first_chunk_submitted_async = asyncio.Event()
    first_chunk_submitted_thread = threading.Event()
    frames: list[tuple[int, int, int, bytes]] = []

    def record_frame(req_id: int, status: int, flags: int, _headers: Any, chunk: bytes | memoryview) -> None:
        raw = bytes(chunk)
        frames.append((req_id, status, flags, raw))
        if raw == b"chunk-1":
            first_chunk_submitted_async.set()
            first_chunk_submitted_thread.set()

    monkeypatch.setattr(responses.streaming, "submit_stream_frame", record_frame)

    @get("/stream")
    async def vertebra_stream() -> tuple[int, list[tuple[str, str]], AsyncIterator[bytes]]:
        async def gen() -> AsyncIterator[bytes]:
            yield b"chunk-1"
            await asyncio.wait_for(first_chunk_submitted_async.wait(), timeout=2.0)
            yield b"chunk-2"

        return 200, [("content-type", "text/plain")], gen()

    async def asgi_stream(scope: dict[str, Any], receive: Any, send: Any) -> None:
        await receive()
        await send({"type": "http.response.start", "status": 200, "headers": [(b"content-type", b"text/plain")]})
        await send({"type": "http.response.body", "body": b"chunk-1", "more_body": True})
        await asyncio.wait_for(first_chunk_submitted_async.wait(), timeout=2.0)
        await send({"type": "http.response.body", "body": b"chunk-2", "more_body": False})

    class _RsgiStream:
        async def __rsgi__(self, scope: Any, proto: Any) -> None:
            await proto.read()
            writer = proto.writer(200, [("content-type", "text/plain")])
            await writer.write_bytes(b"chunk-1")
            await asyncio.wait_for(first_chunk_submitted_async.wait(), timeout=2.0)
            await writer.write_bytes(b"chunk-2")

    def wsgi_stream(environ: dict[str, Any], start_response: Any) -> Iterator[bytes]:
        start_response("200 OK", [("Content-Type", "text/plain")])

        def gen() -> Iterator[bytes]:
            yield b"chunk-1"
            assert first_chunk_submitted_thread.wait(timeout=2.0)
            yield b"chunk-2"

        return gen()

    sub = Vertebra()
    if protocol == "vertebra":
        grandchild = Vertebra(route_handlers=[vertebra_stream])
        sub.mount("/child", grandchild)
        target_path = "/sub/child/stream"
    elif protocol == "asgi":
        sub.mount("/child", asgi_stream, protocol="asgi")
        target_path = "/sub/child/data"
    elif protocol == "rsgi":
        sub.mount("/child", _RsgiStream(), protocol="rsgi")
        target_path = "/sub/child/data"
    else:
        sub.mount("/child", wsgi_stream, protocol="wsgi")
        target_path = "/sub/child/data"

    root = _mounted(sub)
    submitted = await _run(_root_runner(root), Request.from_parts("GET", target_path, request_id=77))
    assert submitted == []
    req_frames = [frame for frame in frames if frame[0] == 77]
    assert [chunk for _, _, _, chunk in req_frames if chunk] == [b"chunk-1", b"chunk-2"]
    assert req_frames[-1][2] & STREAM_FLAG_FINAL


@pytest.mark.parametrize("protocol", ["vertebra", "asgi", "rsgi", "wsgi"])
@pytest.mark.parametrize("inherit_state", [True, False], ids=["inherit", "isolated"])
async def test_nested_mount_shares_root_state_and_runs_before_send_once(
    protocol: str,
    inherit_state: bool,
) -> None:
    """Nested sub-apps inherit root ``request.state`` and execute ``before_send`` child-then-root once."""

    async def inject_user(request: Request, call_next: NextHandler) -> Response:
        request.state["user"] = "alice"
        return await call_next(request)

    def hook(header_name: str, marker: str) -> Any:
        def _apply(response: Response, _request: Request) -> None:
            response.append_header(header_name, marker)

        return _apply

    @get("/who")
    def vertebra_who(request: Request) -> dict[str, Any]:
        return {"user": request.state.get("user")}

    async def asgi_who(scope: dict[str, Any], receive: Any, send: Any) -> None:
        await receive()
        user = scope.get("state", {}).get("user")
        body = encode_json_bytes({"user": user})
        await send({"type": "http.response.start", "status": 200, "headers": [(b"content-type", b"application/json")]})
        await send({"type": "http.response.body", "body": body})

    class _RsgiWho:
        async def __rsgi__(self, scope: Any, proto: Any) -> None:
            await proto.read()
            state = getattr(scope, "state", {})
            proto.write_bytes(
                200, [("content-type", "application/json")], encode_json_bytes({"user": state.get("user")})
            )

    def wsgi_who(environ: dict[str, Any], start_response: Any) -> list[bytes]:
        state = environ.get("vertebra.state") or {}
        start_response("200 OK", [("Content-Type", "application/json")])
        return [encode_json_bytes({"user": state.get("user")})]

    sub = Vertebra(before_send=[hook("x-hook-order", "parent")])
    if protocol == "vertebra":
        grandchild = Vertebra(route_handlers=[vertebra_who], before_send=[hook("x-hook-order", "child")])
        sub.mount("/child", grandchild, inherit_state=inherit_state)
        path = "/sub/child/who"
        expected_hooks = ["child", "parent", "root"]
    elif protocol == "asgi":
        sub.mount("/child", asgi_who, protocol="asgi", inherit_state=inherit_state)
        path = "/sub/child/who"
        expected_hooks = ["parent", "root"]
    elif protocol == "rsgi":
        sub.mount("/child", _RsgiWho(), protocol="rsgi", inherit_state=inherit_state)
        path = "/sub/child/who"
        expected_hooks = ["parent", "root"]
    else:
        sub.mount("/child", wsgi_who, protocol="wsgi", inherit_state=inherit_state)
        path = "/sub/child/who"
        expected_hooks = ["parent", "root"]

    root = Vertebra(middleware=[inject_user], before_send=[hook("x-hook-order", "root")])
    root.mount("/sub", sub)
    submitted = await _run(_root_runner(root), Request.from_parts("GET", path, request_id=88))
    assert len(submitted) == 1
    assert decode_json(bytes(submitted[0].body)) == {"user": "alice" if inherit_state else None}
    assert [v.decode("latin-1") for k, v in submitted[0].headers if k.lower() == b"x-hook-order"] == expected_hooks


@pytest.mark.parametrize("protocol", ["asgi", "rsgi", "wsgi"])
async def test_top_level_protocol_mount_without_middleware_runs_root_before_send(protocol: str) -> None:
    """Top-level protocol mounts run root ``before_send`` hooks even when no HTTP middleware is registered."""

    def add_root_hook(response: Response, _request: Request) -> None:
        response.append_header("x-root-before-send", "yes")

    async def asgi_app(scope: dict[str, Any], receive: Any, send: Any) -> None:
        await receive()
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"ok"})

    class _RsgiApp:
        async def __rsgi__(self, scope: Any, proto: Any) -> None:
            await proto.read()
            proto.write_bytes(200, [], b"ok")

    def wsgi_app(environ: dict[str, Any], start_response: Any) -> list[bytes]:
        start_response("200 OK", [])
        return [b"ok"]

    root = Vertebra(before_send=[add_root_hook])
    if protocol == "asgi":
        root.mount("/proto", asgi_app, protocol="asgi")
    elif protocol == "rsgi":
        root.mount("/proto", _RsgiApp(), protocol="rsgi")
    else:
        root.mount("/proto", wsgi_app, protocol="wsgi")

    pool = EventLoopPool(size=1)
    try:
        instantiated = instantiate_mount_runners(root.mounts, pool)
        wrapped = wrap_mount_runners(
            instantiated,
            middlewares=resolve_app_middlewares(root),
            context=build_exception_context(root, None),
            scheduler=pool,
        )
        batch = [Request.from_parts("GET", "/proto/ping", request_id=91, handler_id=_MOUNT_HANDLER_MASK | 0)]
        with NativeSink() as collector:
            dispatch_batch(partition_batch(batch, {}, wrapped), wrapped, pool)
            submitted = collector.wait_for(1)
    finally:
        pool.stop()
    assert len(submitted) == 1
    assert (submitted[0].status, bytes(submitted[0].body)) == (200, b"ok")
    assert _header(submitted[0], "x-root-before-send") == "yes"


@pytest.mark.parametrize(
    ("first_prefix", "second_prefix"),
    [
        pytest.param("/api", "/api/", id="trailing-slash"),
        pytest.param("/api", "api", id="missing-leading-slash"),
        pytest.param("/api//v1/", "api/v1", id="repeated-slashes"),
    ],
)
def test_mount_subapp_rejects_duplicate_normalized_prefixes(first_prefix: str, second_prefix: str) -> None:
    """Equivalent non-root mount prefixes normalize identically and reject duplicate registrations."""
    root = Vertebra()
    root.mount(first_prefix, Vertebra())
    with pytest.raises(ValueError, match="Duplicate mount prefix"):
        root.mount(second_prefix, Vertebra())


@pytest.mark.parametrize(
    ("bad_prefix", "protocol", "match"),
    [
        pytest.param("/api?x=1", "auto", "Query strings and fragments", id="query-prefix"),
        pytest.param("/api#top", "auto", "Query strings and fragments", id="fragment-prefix"),
        pytest.param("/api\n", "auto", "Control characters", id="control-prefix"),
        pytest.param("/api", "grpc", "Invalid mount protocol", id="invalid-protocol"),
    ],
)
def test_mount_subapp_rejects_malformed_prefixes_and_protocols(
    bad_prefix: str,
    protocol: str,
    match: str,
) -> None:
    """mount_subapp validates prefix syntax and mount protocol eagerly."""
    root = Vertebra()
    with pytest.raises(ValueError, match=match):
        root.mount(bad_prefix, Vertebra(), protocol=protocol)


def test_dynamic_plugin_init_and_receive_route_ordering_across_mounted_apps() -> None:
    """on_app_init runs in registration order for appended/inserted children and receive_route replays mounted routes."""
    init_order: list[str] = []
    received_paths: list[str] = []

    class _ChildPlugin:
        def __init__(self, label: str) -> None:
            self.label = label

        def on_app_init(self, app_config: Any) -> Any:
            init_order.append(self.label)
            return app_config

    class _ParentPlugin:
        def on_app_init(self, app_config: Any) -> Any:
            init_order.append("parent")
            app_config.plugins.insert(1, _ChildPlugin("inserted-child"))
            app_config.plugins.append(_ChildPlugin("appended-child"))
            return app_config

    class _TrailingPlugin:
        def on_app_init(self, app_config: Any) -> Any:
            init_order.append("trailing")
            return app_config

    class _RouteCollectorPlugin:
        def receive_route(self, route: Any) -> None:
            received_paths.append(route.path)

    @get("/root-item")
    def root_item() -> dict[str, bool]:
        return {"root": True}

    @get("/sub-item")
    def sub_item() -> dict[str, bool]:
        return {"sub": True}

    sub = Vertebra(route_handlers=[sub_item])
    root = Vertebra(route_handlers=[root_item], plugins=[_ParentPlugin(), _TrailingPlugin()])
    root.mount("/sub", sub)
    root.register(_RouteCollectorPlugin())

    assert init_order == ["parent", "inserted-child", "trailing", "appended-child"]
    assert received_paths == ["/root-item", "/sub-item"]


def test_shared_lifespan_serializes_concurrent_shutdown_and_reentry_startup() -> None:
    """A new entrant waiting during shutdown never overlaps app.startup() with app.shutdown()."""
    events: list[str] = []
    shutdown_entered = threading.Event()
    release_shutdown = threading.Event()
    first_entered = threading.Event()
    release_first = threading.Event()
    first_shutdown = True

    async def _on_startup() -> None:
        events.append("startup")

    async def _on_shutdown() -> None:
        nonlocal first_shutdown
        events.append("shutdown_begin")
        if first_shutdown:
            first_shutdown = False
            shutdown_entered.set()
            await asyncio.to_thread(release_shutdown.wait, 5.0)
        events.append("shutdown_end")

    app = Vertebra(on_startup=[_on_startup], on_shutdown=[_on_shutdown])

    def _worker_one() -> None:
        with enter_shared_lifespan(app, loop=None):
            first_entered.set()
            release_first.wait(timeout=5.0)

    def _worker_two() -> None:
        with enter_shared_lifespan(app, loop=None):
            events.append("worker_two_active")

    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as executor:
        fut1 = executor.submit(_worker_one)
        assert first_entered.wait(timeout=5.0)
        release_first.set()
        assert shutdown_entered.wait(timeout=5.0)

        fut2 = executor.submit(_worker_two)
        threading.Event().wait(0.05)
        assert events == ["startup", "shutdown_begin"]

        release_shutdown.set()
        fut1.result(timeout=5.0)
        fut2.result(timeout=5.0)

    assert events == [
        "startup",
        "shutdown_begin",
        "shutdown_end",
        "startup",
        "worker_two_active",
        "shutdown_begin",
        "shutdown_end",
    ]
