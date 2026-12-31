"""Unit tests for Vertebra TestClient and AsyncTestClient HTTP routing, cookies, mounts, and multipart."""

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from concurrent.futures import ThreadPoolExecutor
from io import BytesIO
from pathlib import Path
from typing import Any, Literal, cast

import msgspec
import pytest

import vertebra
import vertebra.testing
from vertebra import (
    Controller,
    FromCookie,
    FromHeader,
    FromQuery,
    NamedDependency,
    Provider,
    Route,
    Router,
    UploadFile,
    Vertebra,
    delete,
    get,
    head,
    options,
    patch,
    post,
    put,
    route,
)
from vertebra._vertebra import HttpStatusError, Request, Response
from vertebra.framework.frontend.assets import AssetManifest, ManifestEntry
from vertebra.framework.frontend.static import SPAConfig, SPAPlugin
from vertebra.framework.params import JSONBody, MsgPackBody
from vertebra.framework.routing.router import http_query
from vertebra.server.discovery import DiscoveryDocument
from vertebra.testing import (
    AsyncTestClient,
    SyncTestClient,
    TestResponse,
    create_async_test_client,
    create_test_client,
)
from vertebra.testing._response import ResponseHeaders
from vertebra.utils.serializers import encode_json_bytes, encode_msgpack_bytes


class ItemPayload(msgspec.Struct, frozen=True):
    """Typed request and response payload for JSON and MessagePack body tests."""

    name: str
    qty: int


class GreeterService:
    """App-scoped dependency used to test DI scopes and overrides."""

    def greet(self, name: str) -> str:
        """Return a standard greeting."""
        return f"hello:{name}"


class ItemController(Controller):
    """Controller testing prefix composition, path params, verbs, and controller DI."""

    path = "/items"
    dependencies = {"greeter": Provider(GreeterService, scope="app")}

    @get("/{item_id:int}", name="items.detail")
    def get_item(
        self,
        item_id: int,
        request: Request,
        greeter: NamedDependency[GreeterService],
        tag: FromQuery[str] = "default",
        x_client: FromHeader[str] = "anon",
        session: FromCookie[str] = "none",
    ) -> dict[str, Any]:
        """Return path, query, header, cookie, DI, and ``url_for`` details."""
        return {
            "id": item_id,
            "tag": tag,
            "client": x_client,
            "session": session,
            "greeting": greeter.greet("item"),
            "self_url": request.url_for("items.detail", item_id=item_id),
        }

    @post("", status_code=201)
    async def create_item(self, payload: JSONBody[ItemPayload]) -> ItemPayload:
        """Accept a JSON body and echo the decoded ``ItemPayload``."""
        return payload

    @put("/{item_id:int}")
    def replace_item(self, item_id: int, payload: JSONBody[ItemPayload]) -> dict[str, Any]:
        """Replace an item via ``PUT``."""
        return {"id": item_id, "name": payload.name, "qty": payload.qty}

    @patch("/{item_id:int}")
    async def patch_item(self, item_id: int, payload: JSONBody[dict[str, Any]]) -> dict[str, Any]:
        """Partially update an item via ``PATCH``."""
        return {"id": item_id, "patch": payload}

    @delete("/{item_id:int}", status_code=204)
    def delete_item(self, item_id: int) -> None:
        """Delete an item returning 204 No Content."""
        del item_id

    @head("/ping")
    def head_ping(self) -> Response:
        """Answer a ``HEAD`` request with custom headers."""
        return Response(200, b"ignored-body", headers=[("x-ping", "pong")])

    @options("/ping")
    def options_ping(self) -> Response:
        """Answer an ``OPTIONS`` request with allowed verbs."""
        return Response(204, b"", headers=[("allow", "GET, HEAD, OPTIONS")])


def _build_core_app() -> Vertebra:
    """Construct a sample application exercising controllers, routers, msgpack, and precedence."""

    @get("/static/me")
    def static_me() -> dict[str, str]:
        return {"route": "static"}

    @get("/static/{slug}")
    def param_slug(slug: str) -> dict[str, str]:
        return {"route": "param", "slug": slug}

    @get("/files/{filepath:path}")
    def catchall_files(filepath: str) -> dict[str, str]:
        return {"filepath": filepath}

    @post("/msgpack")
    def decode_mp(payload: MsgPackBody[ItemPayload]) -> dict[str, Any]:
        return {"name": payload.name, "qty": payload.qty}

    @route("/any", http_method="ANY")
    def any_method(request: Request) -> dict[str, str]:
        return {"method": request.method}

    @get("/raw-bytes")
    def raw_bytes() -> bytes:
        return b"raw-payload"

    @get("/plain-text")
    def plain_text() -> str:
        return "plain-hello"

    @get("/tuple-response")
    def tuple_response() -> tuple[int, list[tuple[str, str]], bytes]:
        return 202, [("x-tuple", "yes")], b"accepted"

    sub_router = Router(path="/v1", route_handlers=[ItemController])
    app = Vertebra(
        route_handlers=[
            sub_router,
            static_me,
            param_slug,
            catchall_files,
            decode_mp,
            any_method,
            raw_bytes,
            plain_text,
            tuple_response,
            Route(
                method="GET",
                path="/strict/",
                handler=lambda: {"slash": True},
                preserve_trailing_slash=True,
            ),
            Route(
                method="GET",
                path="/strict",
                handler=lambda: {"slash": False},
                preserve_trailing_slash=True,
            ),
            Route(
                method="GET",
                path="/relaxed",
                handler=lambda: {"relaxed": True},
                preserve_trailing_slash=False,
            ),
        ],
    )
    app.publish_discovery_document(
        DiscoveryDocument(
            path="/.well-known/service.json",
            body=b'{"service":"vertebra"}',
            preflight_headers=(("access-control-allow-origin", "*"),),
        )
    )
    return app


_CLIENT_MODES = pytest.mark.parametrize("mode", ["sync", "async"])


class _UnifiedWebSocket:
    """Async adapter over either ``SyncWebSocketTestSession`` (via a dedicated thread) or ``AsyncWebSocketTestSession``."""

    def __init__(self, inner: Any, pool: ThreadPoolExecutor | None) -> None:
        self._inner = inner
        self._pool = pool

    async def _call(self, fn: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        if self._pool is None:
            return await fn(*args, **kwargs)
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(self._pool, lambda: fn(*args, **kwargs))

    async def __aenter__(self) -> "_UnifiedWebSocket":
        if self._pool is None:
            self._session = await self._inner.__aenter__()
        else:
            loop = asyncio.get_running_loop()
            self._session = await loop.run_in_executor(self._pool, self._inner.__enter__)
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> Any:
        if self._pool is None:
            return await self._inner.__aexit__(exc_type, exc, tb)
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(self._pool, self._inner.__exit__, exc_type, exc, tb)

    @property
    def session(self) -> Any:
        return self._session

    @property
    def accepted_subprotocol(self) -> str | None:
        return cast("str | None", self._session.accepted_subprotocol)

    @property
    def accepted_headers(self) -> Any:
        return self._session.accepted_headers

    @property
    def closed(self) -> bool:
        return bool(self._session.closed)

    @property
    def close_code(self) -> int | None:
        return cast("int | None", self._session.close_code)

    @property
    def close_reason(self) -> str | None:
        return cast("str | None", self._session.close_reason)

    async def send_text(self, text: str) -> None:
        await self._call(self._session.send_text, text)

    async def send_bytes(self, data: bytes) -> None:
        await self._call(self._session.send_bytes, data)

    async def send_json(self, data: Any) -> None:
        await self._call(self._session.send_json, data)

    async def receive_text(self) -> str:
        return str(await self._call(self._session.receive_text))

    async def receive_bytes(self) -> bytes:
        return bytes(await self._call(self._session.receive_bytes))

    async def receive_json(self) -> Any:
        return await self._call(self._session.receive_json)

    async def close(self, code: int = 1000, reason: str = "") -> None:
        await self._call(self._session.close, code=code, reason=reason)


class _UnifiedClient:
    """Async facade executing identical assertions against ``SyncTestClient`` or ``AsyncTestClient``."""

    def __init__(self, mode: Literal["sync", "async"], app: Vertebra, **kwargs: Any) -> None:
        self.mode = mode
        self._pool: ThreadPoolExecutor | None = ThreadPoolExecutor(max_workers=1) if mode == "sync" else None
        self._client: Any = SyncTestClient(app, **kwargs) if mode == "sync" else create_async_test_client(app, **kwargs)

    async def __aenter__(self) -> "_UnifiedClient":
        if self._pool is None:
            await self._client.__aenter__()
        else:
            loop = asyncio.get_running_loop()
            await loop.run_in_executor(self._pool, self._client.__enter__)
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> Any:
        if self._pool is None:
            return await self._client.__aexit__(exc_type, exc, tb)
        loop = asyncio.get_running_loop()
        try:
            return await loop.run_in_executor(self._pool, self._client.__exit__, exc_type, exc, tb)
        finally:
            self._pool.shutdown(wait=True)

    @property
    def cookies(self) -> Any:
        return self._client.cookies

    async def _req(self, method: str, *args: Any, **kwargs: Any) -> TestResponse:
        fn = getattr(self._client, method)
        if self._pool is None:
            res: TestResponse = await fn(*args, **kwargs)
            return res
        loop = asyncio.get_running_loop()
        return cast("TestResponse", await loop.run_in_executor(self._pool, lambda: fn(*args, **kwargs)))

    async def get(self, *args: Any, **kwargs: Any) -> TestResponse:
        return await self._req("get", *args, **kwargs)

    async def post(self, *args: Any, **kwargs: Any) -> TestResponse:
        return await self._req("post", *args, **kwargs)

    async def put(self, *args: Any, **kwargs: Any) -> TestResponse:
        return await self._req("put", *args, **kwargs)

    async def patch(self, *args: Any, **kwargs: Any) -> TestResponse:
        return await self._req("patch", *args, **kwargs)

    async def delete(self, *args: Any, **kwargs: Any) -> TestResponse:
        return await self._req("delete", *args, **kwargs)

    async def head(self, *args: Any, **kwargs: Any) -> TestResponse:
        return await self._req("head", *args, **kwargs)

    async def options(self, *args: Any, **kwargs: Any) -> TestResponse:
        return await self._req("options", *args, **kwargs)

    def websocket_connect(self, *args: Any, **kwargs: Any) -> _UnifiedWebSocket:
        return _UnifiedWebSocket(self._client.websocket_connect(*args, **kwargs), self._pool)

    def shutdown_pool(self) -> None:
        if self._pool is not None:
            self._pool.shutdown(wait=True)


def test_lazy_modules_includes_testing() -> None:
    """Verify ``vertebra.testing`` is registered in ``vertebra.__lazy_modules__``."""
    assert "vertebra.testing" in vertebra.__lazy_modules__


@_CLIENT_MODES
async def test_client_routes_params_verbs_and_url_for(mode: Literal["sync", "async"]) -> None:
    """Exercise sync/async routes, Controller, Router, params, msgpack, verbs, and ``url_for``."""
    app = _build_core_app()
    async with _UnifiedClient(mode, app, headers={"x-client": "suite"}, cookies={"session": "s1"}) as client:
        res = await client.get("/v1/items/9", params={"tag": "alpha"})
        assert isinstance(res, TestResponse)
        assert res.status_code == 200
        assert res.status == 200
        assert res.is_success
        assert res.raise_for_status() is res
        assert res.json() == {
            "id": 9,
            "tag": "alpha",
            "client": "suite",
            "session": "s1",
            "greeting": "hello:item",
            "self_url": "/v1/items/9",
        }
        assert res.headers["Content-Type"] == "application/json"
        assert "content-type" in res.headers

        created = await client.post("/v1/items", json={"name": "bolt", "qty": 3})
        assert created.status_code == 201
        assert created.json() == {"name": "bolt", "qty": 3}

        replaced = await client.put("/v1/items/4", json={"name": "nut", "qty": 5})
        assert replaced.status_code == 200
        assert replaced.json() == {"id": 4, "name": "nut", "qty": 5}

        patched = await client.patch("/v1/items/4", json={"qty": 8})
        assert patched.status_code == 200
        assert patched.json() == {"id": 4, "patch": {"qty": 8}}

        deleted = await client.delete("/v1/items/4")
        assert deleted.status_code == 204
        assert deleted.content == b""
        assert deleted.body == b""

        head_res = await client.head("/v1/items/ping")
        assert head_res.status_code == 200
        assert head_res.headers["x-ping"] == "pong"
        assert head_res.content == b""

        opt_res = await client.options("/v1/items/ping")
        assert opt_res.status_code == 204
        assert opt_res.headers["allow"] == "GET, HEAD, OPTIONS"

        mp_res = await client.post(
            "/msgpack",
            content=encode_msgpack_bytes(ItemPayload(name="gear", qty=2)),
            headers={"content-type": "application/msgpack"},
        )
        assert mp_res.status_code == 200
        assert mp_res.json() == {"name": "gear", "qty": 2}

        assert (await client.get("/raw-bytes")).content == b"raw-payload"
        assert (await client.get("/plain-text")).text == "plain-hello"
        tup_res = await client.get("/tuple-response")
        assert tup_res.status_code == 202
        assert tup_res.headers["x-tuple"] == "yes"
        assert tup_res.text == "accepted"


def test_routing_precedence_trailing_slash_404_405_and_discovery() -> None:
    """Verify matchit precedence, trailing-slash semantics, 404/405 responses, ANY, and discovery documents."""
    app = _build_core_app()
    with create_test_client(app) as client:
        assert client.get("/static/me").json() == {"route": "static"}
        assert client.get("/static/other").json() == {"route": "param", "slug": "other"}
        assert client.get("/files/a/b/c.txt").json() == {"filepath": "a/b/c.txt"}
        assert client.get("/files").status_code == 404

        assert client.get("/strict/").json() == {"slash": True}
        assert client.get("/strict").json() == {"slash": False}
        assert client.get("/relaxed").json() == {"relaxed": True}
        assert client.get("/relaxed/").json() == {"relaxed": True}

        assert client.post("/any").json() == {"method": "POST"}
        assert client.delete("/any").json() == {"method": "DELETE"}

        missing = client.get("/does-not-exist")
        assert missing.status_code == 404
        assert not missing.is_success
        with pytest.raises(HttpStatusError) as exc_info:
            missing.raise_for_status()
        assert exc_info.value.status_code == 404

        bad_converter = client.get("/v1/items/abc")
        assert bad_converter.status_code == 404

        wrong_method = client.post("/static/me")
        assert wrong_method.status_code == 405
        assert wrong_method.headers["allow"] == "GET"

        multi_method = client.post("/v1/items/1")
        assert multi_method.status_code == 405
        assert multi_method.headers["allow"] == "DELETE, GET, PATCH, PUT"

        doc_res = client.get("/.well-known/service.json")
        assert doc_res.status_code == 200
        assert doc_res.json() == {"service": "vertebra"}
        etag = doc_res.headers["etag"]

        not_modified = client.get("/.well-known/service.json", headers={"if-none-match": etag})
        assert not_modified.status_code == 304
        assert not_modified.content == b""

        doc_head = client.head("/.well-known/service.json")
        assert doc_head.status_code == 200
        assert doc_head.content == b""

        doc_opt = client.options("/.well-known/service.json")
        assert doc_opt.status_code == 204
        assert doc_opt.headers["access-control-allow-origin"] == "*"


def test_discovery_document_republished_at_same_path_serves_new_body() -> None:
    """A document republished at its path after the first request serves its new body."""
    app = _build_core_app()
    with create_test_client(app) as client:
        assert client.get("/.well-known/service.json").json() == {"service": "vertebra"}
        app.publish_discovery_document(DiscoveryDocument(path="/.well-known/service.json", body=b'{"service":"v2"}'))
        assert client.get("/.well-known/service.json").json() == {"service": "v2"}


def test_cookie_jar_persistence_overrides_and_max_age_deletion() -> None:
    """Verify multi-value Set-Cookie parsing, jar persistence, per-request overrides, and Max-Age=0 removal."""

    @post("/login")
    def login() -> Response:
        return Response(
            200,
            b"logged-in",
            headers=[
                ("set-cookie", "session=abc123; Path=/; HttpOnly"),
                ("set-cookie", "prefs=dark; Path=/"),
            ],
        )

    @get("/whoami")
    def whoami(request: Request) -> dict[str, str]:
        return {"cookie_header": request.headers.get("cookie") or ""}

    @post("/logout")
    def logout() -> Response:
        return Response(
            200,
            b"logged-out",
            headers=[("set-cookie", "session=; Max-Age=0; Path=/")],
        )

    app = Vertebra(route_handlers=[login, whoami, logout])

    with SyncTestClient(app) as client:
        login_res = client.post("/login")
        assert login_res.get_headers("set-cookie") == [
            "session=abc123; Path=/; HttpOnly",
            "prefs=dark; Path=/",
        ]
        assert login_res.cookies == {"session": "abc123", "prefs": "dark"}
        assert client.cookies == {"session": "abc123", "prefs": "dark"}

        who_res = client.get("/whoami")
        assert who_res.json()["cookie_header"] == "session=abc123; prefs=dark"

        override_res = client.get("/whoami", cookies={"session": "temp"})
        assert override_res.json()["cookie_header"] == "session=temp; prefs=dark"
        assert client.cookies["session"] == "abc123"

        logout_res = client.post("/logout")
        assert logout_res.cookies == {}
        assert client.cookies == {"prefs": "dark"}

        after_logout = client.get("/whoami")
        assert after_logout.json()["cookie_header"] == "prefs=dark"


def _make_asgi_echo_app(
    label: str,
    *,
    events: list[str] | None = None,
    state_value: str | None = None,
    support_lifespan: bool = True,
    fail_startup: bool = False,
) -> Any:
    """Create a minimal ASGI 3.0 application echoing scope details and optionally participating in lifespan."""

    async def asgi_app(scope: dict[str, Any], receive: Any, send: Any) -> None:
        scope_type = scope["type"]
        if scope_type == "lifespan":
            if not support_lifespan:
                return
            while True:
                event = await receive()
                if event["type"] == "lifespan.startup":
                    if events is not None:
                        events.append(f"start:{label}")
                    if fail_startup:
                        await send({"type": "lifespan.startup.failed", "message": f"{label} startup boom"})
                        return
                    if state_value is not None:
                        scope["state"][label] = state_value
                    await send({"type": "lifespan.startup.complete"})
                elif event["type"] == "lifespan.shutdown":
                    if events is not None:
                        events.append(f"stop:{label}")
                    await send({"type": "lifespan.shutdown.complete"})
                    return

        if scope_type == "http":
            body_chunks: list[bytes] = []
            while True:
                msg = await receive()
                if msg.get("body"):
                    body_chunks.append(bytes(msg["body"]))
                if not msg.get("more_body", False):
                    break
            raw_headers = [(k.decode("latin-1"), v.decode("latin-1")) for k, v in scope.get("headers", ())]
            payload = encode_json_bytes(
                {
                    "label": label,
                    "method": scope["method"],
                    "path": scope["path"],
                    "root_path": scope.get("root_path", ""),
                    "query_string": bytes(scope.get("query_string", b"")).decode("latin-1"),
                    "scheme": scope.get("scheme", ""),
                    "server": list(scope["server"]) if scope.get("server") is not None else None,
                    "client": list(scope["client"]) if scope.get("client") is not None else None,
                    "state": dict(scope.get("state", {})),
                    "headers": raw_headers,
                    "body": b"".join(body_chunks).decode("utf-8"),
                }
            )
            await send(
                {
                    "type": "http.response.start",
                    "status": 200,
                    "headers": [(b"content-type", b"application/json")],
                }
            )
            await send({"type": "http.response.body", "body": payload, "more_body": False})

    return asgi_app


def _make_wsgi_echo_app(label: str) -> Any:
    """Create a WSGI callable returning path, authority, cookie, and body metadata."""

    def wsgi_app(environ: dict[str, Any], start_response: Any) -> list[bytes]:
        raw_body = environ["wsgi.input"].read() if "wsgi.input" in environ else b""
        payload = encode_json_bytes(
            {
                "label": label,
                "method": environ.get("REQUEST_METHOD", ""),
                "script_name": environ.get("SCRIPT_NAME", ""),
                "path_info": environ.get("PATH_INFO", ""),
                "query_string": environ.get("QUERY_STRING", ""),
                "scheme": environ.get("wsgi.url_scheme", ""),
                "server_name": environ.get("SERVER_NAME", ""),
                "server_port": environ.get("SERVER_PORT", ""),
                "cookie": environ.get("HTTP_COOKIE", ""),
                "body": raw_body.decode("utf-8") if isinstance(raw_body, bytes) else str(raw_body),
            }
        )
        headers: list[tuple[str, str]] = [("content-type", "application/json")]
        if environ.get("PATH_INFO") == "/set-cookie":
            headers.append(("set-cookie", f"{label}_sid=wsgi-cookie; Path=/"))
        start_response("200 OK", headers)
        return [payload]

    return wsgi_app


class _RsgiEchoApp:
    """RSGI ``__rsgi__`` object echoing scope attributes and setting cookies on ``/set-cookie``."""

    def __init__(self, label: str) -> None:
        self._label = label

    async def __rsgi__(self, scope: Any, protocol: Any) -> None:
        body_bytes = await protocol.read()
        payload = encode_json_bytes(
            {
                "label": self._label,
                "method": scope.method,
                "path": scope.path,
                "query_string": scope.query_string,
                "scheme": scope.scheme,
                "server": scope.server,
                "client": scope.client,
                "cookie": scope.headers.get("cookie", ""),
                "body": bytes(body_bytes).decode("utf-8"),
            }
        )
        headers = [("content-type", "application/json")]
        if scope.path == "/set-cookie":
            headers.append(("set-cookie", f"{self._label}_sid=rsgi-cookie; Path=/"))
        protocol.write_bytes(200, headers, payload)


def _build_prefix_precedence_app() -> Vertebra:
    """Create a ``Vertebra`` app combining native routes and overlapping mounted prefixes."""

    @get("/api/health")
    def api_health() -> dict[str, str]:
        return {"source": "native", "path": "/api/health"}

    app = Vertebra(route_handlers=[api_health])
    app.mount("/api", _make_asgi_echo_app("api-v1"))
    app.mount("/api/v2", _make_asgi_echo_app("api-v2"))
    return app


@_CLIENT_MODES
@pytest.mark.parametrize(
    ("path", "expected_status", "expected_source", "expected_root", "expected_subpath"),
    [
        ("/api/health", 200, "native", None, "/api/health"),
        ("/api", 200, "api-v1", "/api", "/"),
        ("/api/", 200, "api-v1", "/api", "/"),
        ("/api/users", 200, "api-v1", "/api", "/users"),
        ("/api/v2", 200, "api-v2", "/api/v2", "/"),
        ("/api/v2/items", 200, "api-v2", "/api/v2", "/items"),
        ("/apiv2", 404, None, None, None),
        ("/api-docs", 404, None, None, None),
    ],
)
async def test_client_mount_prefix_boundaries_and_native_precedence(
    mode: Literal["sync", "async"],
    path: str,
    expected_status: int,
    expected_source: str | None,
    expected_root: str | None,
    expected_subpath: str | None,
) -> None:
    """Verify longest segment-boundary mount matching and native route precedence across both test clients."""
    app = _build_prefix_precedence_app()
    async with _UnifiedClient(mode, app) as client:
        res = await client.get(path)
        assert res.status_code == expected_status
        if expected_status == 200:
            body = res.json()
            if expected_source == "native":
                assert body == {"source": "native", "path": expected_subpath}
            else:
                assert body["label"] == expected_source
                assert body["root_path"] == expected_root
                assert body["path"] == expected_subpath


@pytest.mark.parametrize(
    ("mount_prefix", "path", "expected_body"),
    [
        ("/files/static", "/files/static/a", {"label": "child", "root_path": "/files/static", "path": "/a"}),
        ("/files/static", "/files/other", {"rest": "other"}),
        ("/files", "/files/a", {"label": "child", "root_path": "/files", "path": "/a"}),
        ("/", "/files/a", {"rest": "a"}),
    ],
)
def test_sync_client_catchall_route_versus_child_mount_precedence(
    mount_prefix: str,
    path: str,
    expected_body: dict[str, str],
) -> None:
    """A child mount beats a catch-all route whose static prefix has no more segments than the mount's."""

    @get("/files/{rest:path}")
    def read_file(rest: str) -> dict[str, str]:
        return {"rest": rest}

    app = Vertebra(route_handlers=[read_file])
    app.mount(mount_prefix, _make_asgi_echo_app("child"))
    with SyncTestClient(app) as client:
        res = client.get(path)
        assert res.status_code == 200
        body = res.json()
        assert {key: body[key] for key in expected_body} == expected_body


@pytest.mark.parametrize(
    ("url", "expected_path", "expected_query", "expected_scheme", "expected_server"),
    [
        ("/sub", "/", "", "http", ["testserver", 80]),
        ("/sub/", "/", "", "http", ["testserver", 80]),
        ("/sub/items?x=1", "/items", "x=1", "http", ["testserver", 80]),
        ("https://api.example.test:8443/sub/info?k=v", "/info", "k=v", "https", ["api.example.test", 8443]),
        ("https://api.example.test/sub/info", "/info", "", "https", ["api.example.test", 443]),
    ],
)
def test_sync_client_asgi_mount_root_path_and_authority(
    url: str,
    expected_path: str,
    expected_query: str,
    expected_scheme: str,
    expected_server: list[Any],
) -> None:
    """Verify ASGI mounts receive stripped ``path``, ``root_path``, ``query_string``, ``scheme``, and ``server``."""
    app = Vertebra()
    app.mount("/sub", _make_asgi_echo_app("sub"))

    with SyncTestClient(app) as client:
        res = client.get(url)
        assert res.status_code == 200
        body = res.json()
        assert body["root_path"] == "/sub"
        assert body["path"] == expected_path
        assert body["query_string"] == expected_query
        assert body["scheme"] == expected_scheme
        assert body["server"] == expected_server


@pytest.mark.parametrize("suffix", ["/items/", "//items/"])
@pytest.mark.parametrize(
    ("prefix", "root_key", "path_key"),
    [("/asgi", "root_path", "path"), ("/wsgi", "script_name", "path_info")],
)
def test_sync_client_mount_preserves_path_suffix(prefix: str, root_key: str, path_key: str, suffix: str) -> None:
    """Mounted applications keep repeated and trailing slashes in their relative paths."""
    app = Vertebra()
    app.mount("/asgi", _make_asgi_echo_app("api"))
    app.mount("/wsgi", _make_wsgi_echo_app("legacy"), protocol="wsgi")

    with SyncTestClient(app) as client:
        response = client.get(f"{prefix}{suffix}?page=1")

    assert response.status_code == 200
    payload = response.json()
    assert payload[root_key] == prefix
    assert payload[path_key] == suffix
    assert payload["query_string"] == "page=1"


def _build_wsgi_rsgi_cookie_app() -> Vertebra:
    """Build a ``Vertebra`` app combining root cookie routes with ASGI, WSGI, and RSGI mounts."""

    @get("/root/whoami")
    def root_whoami(request: Request) -> dict[str, str]:
        return {"cookie": request.headers.get("cookie") or ""}

    @get("/root/set")
    def root_set() -> Response:
        return Response(200, b"ok", [("set-cookie", "root_sid=from-root; Path=/")])

    async def asgi_cookie_app(scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] == "lifespan":
            return
        del receive
        headers_map = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in scope.get("headers", ())}
        resp_headers = [(b"content-type", b"application/json")]
        if scope["path"] == "/set-cookie":
            resp_headers.append((b"set-cookie", b"asgi_sid=asgi-cookie; Path=/"))
        await send({"type": "http.response.start", "status": 200, "headers": resp_headers})
        await send(
            {
                "type": "http.response.body",
                "body": encode_json_bytes({"cookie": headers_map.get("cookie", "")}),
                "more_body": False,
            }
        )

    app = Vertebra(route_handlers=[root_whoami, root_set])
    app.mount("/asgi", asgi_cookie_app, protocol="asgi")
    app.mount("/wsgi", _make_wsgi_echo_app("legacy"), protocol="wsgi")
    app.mount("/rsgi", _RsgiEchoApp("fast"), protocol="rsgi")
    return app


@_CLIENT_MODES
async def test_client_wsgi_rsgi_dispatch_and_bidirectional_cookies(mode: Literal["sync", "async"]) -> None:
    """Verify WSGI/RSGI mount dispatch, RSGI client address forwarding, and bidirectional cookie round-trips."""
    app = _build_wsgi_rsgi_cookie_app()

    async with _UnifiedClient(mode, app) as client:
        wsgi_res = await client.get("https://api.example.test:8443/wsgi/set-cookie?a=1")
        assert wsgi_res.status_code == 200
        wsgi_body = wsgi_res.json()
        assert wsgi_body["script_name"] == "/wsgi"
        assert wsgi_body["path_info"] == "/set-cookie"
        assert wsgi_body["query_string"] == "a=1"
        assert wsgi_body["scheme"] == "https"
        assert wsgi_body["server_name"] == "api.example.test"
        assert wsgi_body["server_port"] == "8443"
        assert client.cookies["legacy_sid"] == "wsgi-cookie"

        rsgi_res = await client.post(
            "https://api.example.test:8443/rsgi/set-cookie?b=2",
            content=b"hello-rsgi",
            client=("10.20.30.40", 9001),
        )
        assert rsgi_res.status_code == 200
        rsgi_body = rsgi_res.json()
        assert rsgi_body["path"] == "/set-cookie"
        assert rsgi_body["query_string"] == "b=2"
        assert rsgi_body["scheme"] == "https"
        assert rsgi_body["server"] == "api.example.test:8443"
        assert rsgi_body["client"] == "10.20.30.40:9001"
        assert rsgi_body["body"] == "hello-rsgi"
        assert "legacy_sid=wsgi-cookie" in rsgi_body["cookie"]
        assert client.cookies["fast_sid"] == "rsgi-cookie"

        asgi_res = await client.get("/asgi/set-cookie")
        assert asgi_res.status_code == 200
        assert client.cookies["asgi_sid"] == "asgi-cookie"

        root_res = await client.get("/root/whoami")
        assert root_res.status_code == 200
        root_cookie = root_res.json()["cookie"]
        assert "legacy_sid=wsgi-cookie" in root_cookie
        assert "fast_sid=rsgi-cookie" in root_cookie
        assert "asgi_sid=asgi-cookie" in root_cookie

        assert (await client.get("/root/set")).status_code == 200
        assert client.cookies["root_sid"] == "from-root"

        after_wsgi = (await client.get("/wsgi/check")).json()["cookie"]
        after_rsgi = (await client.get("/rsgi/check")).json()["cookie"]
        after_asgi = (await client.get("/asgi/check")).json()["cookie"]
        assert "root_sid=from-root" in after_wsgi
        assert "root_sid=from-root" in after_rsgi
        assert "root_sid=from-root" in after_asgi


def _build_dynamic_shell_spa_with_mount_app(tmp_path: Path) -> Vertebra:
    """Build a Vertebra app combining a dynamic-shell SPAPlugin at ``/`` with a mounted sub-app at ``/sub``."""
    manifest = AssetManifest(entries={"src/main.ts": ManifestEntry(file="assets/main-12345678.js", is_entry=True)})

    sub = Vertebra()

    @sub.get("/x")
    def sub_get() -> dict[str, str]:
        return {"method": "GET", "source": "sub"}

    @sub.post("/x")
    def sub_post() -> dict[str, str]:
        return {"method": "POST", "source": "sub"}

    app = Vertebra(plugins=[SPAPlugin(SPAConfig(directory=tmp_path, path="/", manifest=manifest))])
    app.mount("/sub", sub)
    return app


@_CLIENT_MODES
async def test_client_dynamic_shell_spa_does_not_shadow_mounted_subapp(
    mode: Literal["sync", "async"],
    tmp_path: Path,
) -> None:
    """Verify both clients dispatch GET and POST on mounted sub-apps without dynamic-shell SPA shadowing."""
    app = _build_dynamic_shell_spa_with_mount_app(tmp_path)

    async with _UnifiedClient(mode, app) as client:
        get_resp = await client.get("/sub/x", headers={"Accept": "text/html"})
        assert get_resp.status_code == 200
        assert get_resp.json() == {"method": "GET", "source": "sub"}

        post_resp = await client.post("/sub/x")
        assert post_resp.status_code == 200
        assert post_resp.json() == {"method": "POST", "source": "sub"}

        spa_resp = await client.get("/dashboard", headers={"Accept": "text/html"})
        assert spa_resp.status_code == 200
        assert "main-12345678.js" in spa_resp.text

        unmounted_post = await client.post("/dashboard")
        assert unmounted_post.status_code == 405


def _make_asgi_param_echo_app() -> Callable[[dict[str, Any], Any, Any], Any]:
    """Build an ASGI echo app returning ``root_path``, ``path``, ``raw_path``, and ``path_params``."""

    async def asgi_app(scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] == "lifespan":
            while True:
                event = await receive()
                if event["type"] == "lifespan.startup":
                    await send({"type": "lifespan.startup.complete"})
                elif event["type"] == "lifespan.shutdown":
                    await send({"type": "lifespan.shutdown.complete"})
                    return
        body = encode_json_bytes(
            {
                "root_path": scope.get("root_path"),
                "path": scope.get("path"),
                "raw_path": scope.get("raw_path", b"").decode("latin-1"),
                "path_params": dict(scope.get("path_params") or {}),
            }
        )
        await send(
            {
                "type": "http.response.start",
                "status": 200,
                "headers": [(b"content-type", b"application/json")],
            }
        )
        await send({"type": "http.response.body", "body": body})

    return asgi_app


@pytest.mark.parametrize(
    ("request_path", "expected_status", "expected_root", "expected_path", "expected_params"),
    [
        pytest.param("/tenants/42/orders", 200, "/tenants/42", "/orders", {"tenant_id": "42"}, id="param-subpath"),
        pytest.param("/tenants/42", 200, "/tenants/42", "/", {"tenant_id": "42"}, id="param-mount-root"),
        pytest.param(
            "/tenants//42/orders/", 200, "/tenants/42", "/orders/", {"tenant_id": "42"}, id="param-normalized"
        ),
        pytest.param("/tenants/abc/orders", 404, None, None, None, id="non-int-mismatch"),
    ],
)
@pytest.mark.parametrize("with_middleware", [False, True], ids=["direct", "middleware"])
def test_parameterized_asgi_mount_populates_root_path_and_path_params(
    request_path: str,
    expected_status: int,
    expected_root: str | None,
    expected_path: str | None,
    expected_params: dict[str, str] | None,
    with_middleware: bool,
) -> None:
    """Verify parameterized ASGI mounts forward concrete ``root_path`` and ``scope['path_params']``."""

    async def passthrough_mw(request: Request, call_next: Callable[[Request], Awaitable[Response]]) -> Response:
        return await call_next(request)

    app = Vertebra(middleware=[passthrough_mw] if with_middleware else [])
    app.mount("/tenants/{tenant_id:int}", _make_asgi_param_echo_app(), protocol="asgi")

    with SyncTestClient(app) as client:
        res = client.get(request_path)
        assert res.status_code == expected_status
        if expected_status == 200:
            payload = res.json()
            assert payload["root_path"] == expected_root
            assert payload["path"] == expected_path
            assert payload["raw_path"] == expected_path
            assert payload["path_params"] == expected_params


async def test_parameterized_mounts_across_vertebra_wsgi_and_rsgi_targets() -> None:
    """Verify concrete ``root_path`` and ``path_params`` propagation across Vertebra, WSGI, and RSGI mounts."""
    nested_vertebra = Vertebra()

    @nested_vertebra.get("/orders/{order_id:int}")
    def get_order(order_id: int, request: Request) -> dict[str, Any]:
        return {"order_id": order_id, "path_params": dict(request.path_params), "path": request.path}

    nested_vertebra.mount("/projects/{project_id:int}", _make_asgi_param_echo_app(), protocol="asgi")

    def wsgi_app(environ: Mapping[str, Any], start_response: Callable[..., Any]) -> list[bytes]:
        start_response("200 OK", [("Content-Type", "application/json")])
        return [
            encode_json_bytes(
                {
                    "script_name": environ.get("SCRIPT_NAME"),
                    "path_info": environ.get("PATH_INFO"),
                }
            )
        ]

    class RsgiParamEcho:
        async def __rsgi__(self, scope: Any, protocol: Any) -> None:
            protocol.write_bytes(
                200,
                [("content-type", "application/json")],
                encode_json_bytes({"path": scope.path}),
            )

    root = Vertebra()
    root.mount("/tenants/{tenant_id:int}", nested_vertebra)
    root.mount("/wsgi/{tenant_id:int}", wsgi_app, protocol="wsgi")
    root.mount("/rsgi/{tenant_id:int}", RsgiParamEcho(), protocol="rsgi")

    async with AsyncTestClient(root) as client:
        vtb_res = await client.get("/tenants/42/orders/7")
        assert vtb_res.status_code == 200
        assert vtb_res.json() == {
            "order_id": 7,
            "path_params": {"tenant_id": "42", "order_id": "7"},
            "path": "/orders/7",
        }

        grandchild_res = await client.get("/tenants/42/projects/9/tasks")
        assert grandchild_res.status_code == 200
        assert grandchild_res.json() == {
            "root_path": "/tenants/42/projects/9",
            "path": "/tasks",
            "raw_path": "/tasks",
            "path_params": {"tenant_id": "42", "project_id": "9"},
        }

        repeated = await client.get("/tenants//42//projects//9//tasks/")
        assert repeated.status_code == 200
        assert repeated.json() == {
            "root_path": "/tenants/42/projects/9",
            "path": "//tasks/",
            "raw_path": "//tasks/",
            "path_params": {"tenant_id": "42", "project_id": "9"},
        }

        wsgi_res = await client.get("/wsgi/15/items")
        assert wsgi_res.status_code == 200
        assert wsgi_res.json() == {"script_name": "/wsgi/15", "path_info": "/items"}

        rsgi_res = await client.get("/rsgi/19/status")
        assert rsgi_res.status_code == 200
        assert rsgi_res.json() == {"path": "/status"}

        assert (await client.get("/wsgi/not-an-int/items")).status_code == 404
        assert (await client.get("/rsgi/not-an-int/status")).status_code == 404


@pytest.mark.parametrize(
    ("request_path", "expected_payload"),
    [
        pytest.param(
            "/users//42/",
            {"id": 42, "path": "/users/42", "raw_path": "/users//42/"},
            id="double-slash-and-trailing-slash",
        ),
        pytest.param(
            "/strict//",
            {"strict": True, "path": "/strict", "raw_path": "/strict//"},
            id="preserve-trailing-slash-collapsed",
        ),
        pytest.param(
            "/strict/",
            {"strict": True, "path": "/strict", "raw_path": "/strict/"},
            id="preserve-trailing-slash-exact",
        ),
        pytest.param(
            "/strict",
            {"strict": False, "path": "/strict", "raw_path": "/strict"},
            id="preserve-trailing-slash-bare",
        ),
    ],
)
@pytest.mark.parametrize("with_middleware", [False, True], ids=["direct", "middleware"])
def test_litestar_path_normalization_and_raw_path_preservation(
    request_path: str,
    expected_payload: dict[str, Any],
    with_middleware: bool,
) -> None:
    """Verify ``request.path`` is Litestar-normalized while ``request.raw_path`` remains verbatim."""

    @get("/users/{user_id:int}")
    def get_user(user_id: int, request: Request) -> dict[str, Any]:
        return {
            "id": user_id,
            "path": request.path,
            "raw_path": request.raw_path.decode("latin-1"),
        }

    def strict_slash(request: Request) -> dict[str, Any]:
        return {"strict": True, "path": request.path, "raw_path": request.raw_path.decode("latin-1")}

    def strict_bare(request: Request) -> dict[str, Any]:
        return {"strict": False, "path": request.path, "raw_path": request.raw_path.decode("latin-1")}

    async def passthrough_mw(request: Request, call_next: Callable[[Request], Awaitable[Response]]) -> Response:
        return await call_next(request)

    app = Vertebra(
        route_handlers=[
            get_user,
            Route(method="GET", path="/strict/", handler=strict_slash, preserve_trailing_slash=True),
            Route(method="GET", path="/strict", handler=strict_bare, preserve_trailing_slash=True),
        ],
        middleware=[passthrough_mw] if with_middleware else [],
    )

    with SyncTestClient(app) as client:
        res = client.get(request_path)
        assert res.status_code == 200
        assert res.json() == expected_payload


@pytest.mark.parametrize(
    ("method", "request_path", "expected_status", "expected_body", "expected_allow"),
    [
        pytest.param("PROPFIND", "/dav/a", 200, {"method": "PROPFIND", "item": "a"}, None, id="propfind"),
        pytest.param("PURGE", "/dav/cache-key", 200, {"method": "PURGE", "item": "cache-key"}, None, id="purge"),
        pytest.param("DELETE", "/dav/a", 405, None, "PROPFIND, PURGE", id="custom-method-405"),
    ],
)
def test_custom_http_methods_through_test_client(
    method: str,
    request_path: str,
    expected_status: int,
    expected_body: dict[str, str] | None,
    expected_allow: str | None,
) -> None:
    """Verify custom HTTP verbs route through PyO3 ``Router`` and appear in ``405 Allow`` headers."""

    @route("/dav/{item}", http_method=["PROPFIND", "PURGE"])
    def dav_handler(item: str, request: Request) -> dict[str, str]:
        return {"method": request.method, "item": item}

    app = Vertebra(route_handlers=[dav_handler])

    with SyncTestClient(app) as client:
        res = client.request(method, request_path)
        assert res.status_code == expected_status
        if expected_body is not None:
            assert res.json() == expected_body
        if expected_allow is not None:
            assert res.headers["allow"] == expected_allow


@pytest.mark.parametrize("name", ["hello%2Fworld", "hello%20world"])
def test_wsgi_mount_splits_before_decoding_parameters(name: str) -> None:
    """Escapes inside the mount prefix cannot move the boundary of PATH_INFO."""
    app = Vertebra()
    app.mount("/org/{name}", _make_wsgi_echo_app("legacy"), protocol="wsgi")
    with SyncTestClient(app) as client:
        response = client.get(f"/org/{name}/my%20files/")
    assert response.status_code == 200
    payload = response.json()
    assert payload["script_name"] == f"/org/{name}"
    assert payload["path_info"] == "/my files/"


def test_mount_precedence_ignores_parameter_name_length() -> None:
    """Equally specific templates tie by registration order."""
    app = Vertebra()
    app.mount("/org/{id}", _make_wsgi_echo_app("first"), protocol="wsgi")
    app.mount("/{username}/bob", _make_wsgi_echo_app("second"), protocol="wsgi")
    with SyncTestClient(app) as client:
        assert client.get("/org/bob/files").json()["label"] == "first"


@pytest.mark.parametrize("registration", ["app_decorator", "router_decorator", "standalone_decorator"])
def test_sync_test_client_query_routes_and_payload(registration: str) -> None:
    """Verify ``SyncTestClient.query`` delivers typed JSON payloads and query params and enforces 405 Allow."""
    app = Vertebra()

    if registration == "app_decorator":

        @app.query("/search")
        def search(data: JSONBody[ItemPayload], limit: FromQuery[str], request: Request) -> dict[str, Any]:
            return {"method": request.method, "name": data.name, "qty": data.qty, "limit": limit}

    elif registration == "router_decorator":
        router = Router(path="/api")

        @router.query("/search")
        def search_router(data: JSONBody[ItemPayload], limit: FromQuery[str], request: Request) -> dict[str, Any]:
            return {"method": request.method, "name": data.name, "qty": data.qty, "limit": limit}

        app.register(router)
    else:

        @http_query("/search")
        def search_standalone(data: JSONBody[ItemPayload], limit: FromQuery[str], request: Request) -> dict[str, Any]:
            return {"method": request.method, "name": data.name, "qty": data.qty, "limit": limit}

        app.register(search_standalone)

    target = "/api/search" if registration == "router_decorator" else "/search"
    with SyncTestClient(app) as client:
        res = client.query(target, json={"name": "widget", "qty": 3}, params={"limit": "5"})
        assert res.status_code == 200
        assert res.json() == {"method": "QUERY", "name": "widget", "qty": 3, "limit": "5"}

        disallowed = client.post(target, json={"name": "widget", "qty": 3})
        assert disallowed.status_code == 405
        assert "QUERY" in disallowed.headers["allow"]


@pytest.mark.parametrize(
    ("payload_mode", "kwargs", "expected_body"),
    [
        pytest.param("json", {"json": {"name": "widget", "qty": 3}}, '{"name":"widget","qty":3}', id="json"),
        pytest.param("content", {"content": b"filter=active"}, "filter=active", id="content"),
        pytest.param("data", {"data": {"q": "status"}}, "q=status", id="form-data"),
    ],
)
async def test_async_test_client_query_preserves_payload_and_metadata(
    payload_mode: str,
    kwargs: dict[str, Any],
    expected_body: str,
) -> None:
    """Verify ``AsyncTestClient.query`` forwards body payloads, params, headers, cookies, and client info."""

    @http_query("/search")
    async def search(
        request: Request,
        limit: FromQuery[str],
        x_trace: FromHeader[str],
        session: FromCookie[str],
    ) -> dict[str, Any]:
        return {
            "mode": payload_mode,
            "method": request.method,
            "body": (request.body or b"").decode("utf-8"),
            "limit": limit,
            "trace": x_trace,
            "cookie": session,
            "client": list(request.client) if request.client is not None else None,
        }

    app = Vertebra(route_handlers=[search])
    async with AsyncTestClient(app) as client:
        res = await client.query(
            "/search",
            params={"limit": "10"},
            headers={"x-trace": "test-token-placeholder"},
            cookies={"session": "test-token-placeholder"},
            client=("10.0.0.9", 4321),
            **kwargs,
        )
        assert res.status_code == 200
        assert res.json() == {
            "mode": payload_mode,
            "method": "QUERY",
            "body": expected_body,
            "limit": "10",
            "trace": "test-token-placeholder",
            "cookie": "test-token-placeholder",
            "client": ["10.0.0.9", 4321],
        }


@_CLIENT_MODES
@pytest.mark.parametrize(
    ("files_factory", "data_arg", "expected_files", "expected_fields"),
    [
        pytest.param(
            lambda: {"doc": b"raw-bytes"},
            None,
            [{"name": "doc", "filename": "doc", "content_type": "application/octet-stream", "content": "raw-bytes"}],
            {},
            id="raw-bytes",
        ),
        pytest.param(
            lambda: {"doc": ("hello.txt", "hello-text", "text/plain")},
            {"author": "ada"},
            [{"name": "doc", "filename": "hello.txt", "content_type": "text/plain", "content": "hello-text"}],
            {"author": "ada"},
            id="tuple-with-data",
        ),
        pytest.param(
            lambda: {
                "stream": (
                    "io.bin",
                    BytesIO(b"streamed"),
                    "application/octet-stream",
                    {"x-part": "test-token-placeholder"},
                )
            },
            {"tags": ["alpha", "beta"]},
            [
                {
                    "name": "stream",
                    "filename": "io.bin",
                    "content_type": "application/octet-stream",
                    "content": "streamed",
                }
            ],
            {"tags": ["alpha", "beta"]},
            id="bytesio-4tuple-and-list-data",
        ),
        pytest.param(
            lambda: [("items", ("one.txt", b"1")), ("items", ("two.txt", b"2", "text/plain"))],
            None,
            [
                {"name": "items", "filename": "one.txt", "content_type": "application/octet-stream", "content": "1"},
                {"name": "items", "filename": "two.txt", "content_type": "text/plain", "content": "2"},
            ],
            {},
            id="sequence-of-tuples",
        ),
    ],
)
async def test_client_encodes_multipart_files_and_form_data(
    mode: Literal["sync", "async"],
    files_factory: Callable[[], Any],
    data_arg: dict[str, Any] | None,
    expected_files: list[dict[str, Any]],
    expected_fields: dict[str, Any],
) -> None:
    """Verify both clients encode RFC 7578 multipart payloads from ``files=`` and ``data=``."""

    @post("/inspect-upload")
    def inspect_upload(request: Request) -> dict[str, Any]:
        parts = request.parse_multipart()
        files_out: list[dict[str, Any]] = []
        fields_out: dict[str, Any] = {}
        for name, filename, content_type, value, is_file in parts:
            if is_file:
                assert isinstance(value, bytes)
                files_out.append(
                    {
                        "name": name,
                        "filename": filename,
                        "content_type": content_type,
                        "content": value.decode("utf-8"),
                    }
                )
            elif name in fields_out:
                existing = fields_out[name]
                if isinstance(existing, list):
                    existing.append(value)
                else:
                    fields_out[name] = [existing, value]
            else:
                fields_out[name] = value
        return {"files": files_out, "fields": fields_out, "ct": request.headers.get("content-type", "")}

    @post("/upload-file")
    def upload_file(file: UploadFile) -> dict[str, Any]:
        return {"filename": file.filename, "size": file.size}

    app = Vertebra(route_handlers=[inspect_upload, upload_file])

    async with _UnifiedClient(mode, app) as client:
        res = await client.post("/inspect-upload", data=data_arg, files=files_factory())
        assert res.status_code == 200
        payload = res.json()
        assert payload["ct"].startswith("multipart/form-data; boundary=")
        assert payload["files"] == expected_files
        assert payload["fields"] == expected_fields

        with pytest.raises(ValueError, match="Cannot combine 'files' with 'content' or 'json'"):
            await client.post("/upload-file", json={"a": 1}, files={"file": b"x"})


class _SpyRouter:
    """Thin proxy counting calls to PyO3 ``Router.resolve``."""

    def __init__(self, inner: Any) -> None:
        self._inner = inner
        self.calls: list[tuple[str, str]] = []

    def resolve(self, method: str, path: str) -> Any:
        self.calls.append((method, path))
        return self._inner.resolve(method, path)


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_single_radix_lookup_through_middleware_and_rewrite_fallback(mode: Literal["sync", "async"]) -> None:
    """Verify TestClient resolves the PyO3 Router once through middleware unless method or path is rewritten."""

    @get("/original")
    def original() -> dict[str, str]:
        return {"route": "original"}

    @get("/rewritten")
    def rewritten() -> dict[str, str]:
        return {"route": "rewritten"}

    @post("/original")
    def original_post() -> dict[str, str]:
        return {"route": "original-post"}

    async def passthrough_mw(request: Request, next_handler: Any) -> Any:
        response = await next_handler(request)
        response.append_header("x-mw", "seen")
        return response

    app = Vertebra(route_handlers=[original, rewritten, original_post], middleware=[passthrough_mw])
    async with _UnifiedClient(mode, app) as client:
        spy = _SpyRouter(client._client._router)
        client._client._router = spy
        res = await client.get("/original")
        assert res.status_code == 200
        assert res.json() == {"route": "original"}
        assert res.headers["x-mw"] == "seen"
        assert spy.calls == [("GET", "/original")]

    async def rewrite_path_mw(request: Request, next_handler: Any) -> Any:
        if request.path == "/original":
            rewritten_req = Request.from_parts(
                request.method,
                "/rewritten",
                request_id=request.request_id,
                headers=request.headers.items(),
            )
            return await next_handler(rewritten_req)
        return await next_handler(request)

    app_rewrite_path = Vertebra(route_handlers=[original, rewritten], middleware=[rewrite_path_mw])
    async with _UnifiedClient(mode, app_rewrite_path) as client:
        spy = _SpyRouter(client._client._router)
        client._client._router = spy
        res = await client.get("/original")
        assert res.status_code == 200
        assert res.json() == {"route": "rewritten"}
        assert spy.calls == [("GET", "/original"), ("GET", "/rewritten")]

    async def rewrite_method_mw(request: Request, next_handler: Any) -> Any:
        if request.method == "GET":
            rewritten_req = Request.from_parts(
                "POST",
                request.raw_path.decode(),
                request_id=request.request_id,
                headers=request.headers.items(),
            )
            return await next_handler(rewritten_req)
        return await next_handler(request)

    app_rewrite_method = Vertebra(route_handlers=[original, original_post], middleware=[rewrite_method_mw])
    async with _UnifiedClient(mode, app_rewrite_method) as client:
        spy = _SpyRouter(client._client._router)
        client._client._router = spy
        res = await client.get("/original")
        assert res.status_code == 200
        assert res.json() == {"route": "original-post"}
        assert spy.calls == [("GET", "/original"), ("POST", "/original")]


def test_response_headers_get_all_o1_indexed_copy() -> None:
    """Verify ``ResponseHeaders.get_all`` uses O(1) ``_grouped`` lookup and returns a fresh mutable list copy."""
    pairs: list[tuple[str, str]] = [(f"X-Custom-{idx}", f"val-{idx}") for idx in range(47)]
    pairs.insert(5, ("Set-Cookie", "a=1; Path=/"))
    pairs.insert(20, ("set-cookie", "b=2; Path=/"))
    pairs.insert(40, ("SET-COOKIE", "c=3; Path=/"))

    headers = ResponseHeaders(pairs)
    assert headers._grouped["set-cookie"] == ("a=1; Path=/", "b=2; Path=/", "c=3; Path=/")

    first = headers.get_all("SET-COOKIE")
    assert first == ["a=1; Path=/", "b=2; Path=/", "c=3; Path=/"]

    first.append("mutated=1")
    first.clear()
    assert headers.get_all("set-cookie") == ["a=1; Path=/", "b=2; Path=/", "c=3; Path=/"]
    assert headers.get_all("x-missing") == []


@pytest.mark.parametrize("method", ["get", "head", "options"])
def test_sync_test_client_rejects_json_kwarg_on_read_methods(method: str) -> None:
    """SyncTestClient rejects json= on GET, HEAD, and OPTIONS."""
    app = Vertebra()

    @app.get("/ping")
    def ping() -> dict[str, bool]:
        return {"ok": True}

    with SyncTestClient(app) as sync_client:
        sync_fn = getattr(sync_client, method)
        with pytest.raises(TypeError, match="json"):
            sync_fn("/ping", json={"unexpected": True})


@pytest.mark.parametrize("method", ["get", "head", "options"])
async def test_async_test_client_rejects_json_kwarg_on_read_methods(method: str) -> None:
    """AsyncTestClient rejects json= on GET, HEAD, and OPTIONS."""
    app = Vertebra()

    @app.get("/ping")
    def ping() -> dict[str, bool]:
        return {"ok": True}

    async with AsyncTestClient(app) as async_client:
        async_fn = getattr(async_client, method)
        with pytest.raises(TypeError, match="json"):
            await async_fn("/ping", json={"unexpected": True})
