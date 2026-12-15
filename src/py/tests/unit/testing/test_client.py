"""Unit tests for in-process ``vertebra.testing`` clients, router, and response wrapper."""

import asyncio
import sys
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Mapping
from decimal import Decimal
from io import BytesIO
from pathlib import Path
from types import ModuleType
from typing import Any

import msgspec
import pytest

import vertebra
import vertebra.testing
from vertebra import (
    Controller,
    CORSConfig,
    FromCookie,
    FromHeader,
    FromQuery,
    HTTPException,
    JSONBody,
    MsgPackBody,
    NamedDependency,
    NotAuthorizedException,
    PermissionDeniedException,
    ProblemDetailsConfig,
    ProblemDetailsException,
    ProblemDetailsPlugin,
    Provider,
    Route,
    Router,
    State,
    TypeDependency,
    Vertebra,
    delete,
    get,
    head,
    http_query,
    options,
    patch,
    post,
    put,
    route,
)
from vertebra._vertebra import HttpStatusError, Request, Response
from vertebra.build._assets import AssetManifest, ManifestEntry
from vertebra.framework.exceptions import WebSocketDisconnect
from vertebra.framework.frontend.static import SPAConfig, SPAPlugin
from vertebra.framework.realtime.auth import (
    LiveStatePlugin,
    LiveStateTicketMount,
    MemoryRealtimeTicketStore,
    RealtimeSession,
    WebViewOriginPolicy,
)
from vertebra.framework.realtime.live import LiveState, LiveStateRoom, StateDeltaFrame, StateOpcode
from vertebra.framework.security import Principal, SecurityContext
from vertebra.framework.security.websocket import WebSocketCloseCodes
from vertebra.server.discovery import DiscoveryDocument
from vertebra.testing import (
    AsyncTestClient,
    AsyncWebSocketTestSession,
    SyncTestClient,
    SyncWebSocketTestSession,
    TestResponse,
    WebSocketDenialError,
    create_async_test_client,
    create_test_client,
)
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


class OverrideGreeterService(GreeterService):
    """Test double overriding ``GreeterService``."""

    def greet(self, name: str) -> str:
        """Return an overridden greeting."""
        return f"override:{name}"


class DomainFailure(Exception):
    """Custom domain exception mapped via ``exception_handlers``."""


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


def test_lazy_modules_includes_testing() -> None:
    """Verify ``vertebra.testing`` is registered in ``vertebra.__lazy_modules__``."""
    assert "vertebra.testing" in vertebra.__lazy_modules__


def test_sync_client_routes_params_verbs_and_url_for() -> None:
    """Exercise sync/async routes, Controller, Router, params, msgpack, verbs, and ``url_for``."""
    app = _build_core_app()
    with SyncTestClient(app, headers={"x-client": "suite"}, cookies={"session": "s1"}) as client:
        res = client.get("/v1/items/9", params={"tag": "alpha"})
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

        created = client.post("/v1/items", json={"name": "bolt", "qty": 3})
        assert created.status_code == 201
        assert created.json() == {"name": "bolt", "qty": 3}

        replaced = client.put("/v1/items/4", json={"name": "nut", "qty": 5})
        assert replaced.status_code == 200
        assert replaced.json() == {"id": 4, "name": "nut", "qty": 5}

        patched = client.patch("/v1/items/4", json={"qty": 8})
        assert patched.status_code == 200
        assert patched.json() == {"id": 4, "patch": {"qty": 8}}

        deleted = client.delete("/v1/items/4")
        assert deleted.status_code == 204
        assert deleted.content == b""
        assert deleted.body == b""

        head_res = client.head("/v1/items/ping")
        assert head_res.status_code == 200
        assert head_res.headers["x-ping"] == "pong"
        assert head_res.content == b""

        opt_res = client.options("/v1/items/ping")
        assert opt_res.status_code == 204
        assert opt_res.headers["allow"] == "GET, HEAD, OPTIONS"

        mp_res = client.post(
            "/msgpack",
            content=encode_msgpack_bytes(ItemPayload(name="gear", qty=2)),
            headers={"content-type": "application/msgpack"},
        )
        assert mp_res.status_code == 200
        assert mp_res.json() == {"name": "gear", "qty": 2}

        assert client.get("/raw-bytes").content == b"raw-payload"
        assert client.get("/plain-text").text == "plain-hello"
        tup_res = client.get("/tuple-response")
        assert tup_res.status_code == 202
        assert tup_res.headers["x-tuple"] == "yes"
        assert tup_res.text == "accepted"


@pytest.mark.anyio
async def test_async_client_routes_params_verbs_and_url_for() -> None:
    """Exercise the same routing, params, msgpack, verbs, and ``url_for`` flow via ``AsyncTestClient``."""
    app = _build_core_app()
    async with create_async_test_client(app, headers={"x-client": "async-suite"}) as client:
        res = await client.get("/v1/items/12", params={"tag": "beta"}, cookies={"session": "s2"})
        assert res.status_code == 200
        assert res.json() == {
            "id": 12,
            "tag": "beta",
            "client": "async-suite",
            "session": "s2",
            "greeting": "hello:item",
            "self_url": "/v1/items/12",
        }

        created = await client.post("/v1/items", json={"name": "pin", "qty": 6})
        assert created.status_code == 201
        assert created.json() == {"name": "pin", "qty": 6}

        patched = await client.patch("/v1/items/12", json={"name": "pin-2"})
        assert patched.status_code == 200
        assert patched.json() == {"id": 12, "patch": {"name": "pin-2"}}

        head_res = await client.head("/v1/items/ping")
        assert head_res.status_code == 200
        assert head_res.content == b""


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


@pytest.mark.anyio
async def test_di_scopes_generator_teardown_and_overrides() -> None:
    """Verify app, request, and handler DI scopes, generator teardown, and dependency overrides."""
    events: list[str] = []
    app_counter = 0
    req_counter = 0
    handler_counter = 0

    def provide_app_id() -> str:
        nonlocal app_counter
        app_counter += 1
        return f"app-{app_counter}"

    def provide_req_resource() -> Iterator[str]:
        nonlocal req_counter
        req_counter += 1
        token = f"req-{req_counter}"
        events.append(f"enter:{token}")
        try:
            yield token
        finally:
            events.append(f"exit:{token}")

    async def provide_handler_token() -> AsyncIterator[str]:
        nonlocal handler_counter
        handler_counter += 1
        token = f"hdl-{handler_counter}"
        events.append(f"enter:{token}")
        try:
            yield token
        finally:
            events.append(f"exit:{token}")

    @get("/scoped")
    async def scoped(
        app_id: NamedDependency[str],
        req_res: NamedDependency[str],
        hdl_tok: NamedDependency[str],
        greeter: TypeDependency[GreeterService],
    ) -> dict[str, str]:
        return {
            "app_id": app_id,
            "req_res": req_res,
            "hdl_tok": hdl_tok,
            "greeting": greeter.greet("di"),
        }

    app = Vertebra(
        route_handlers=[scoped],
        dependencies={
            "app_id": Provider(provide_app_id, scope="app"),
            "req_res": Provider(provide_req_resource, scope="request"),
            "hdl_tok": Provider(provide_handler_token, scope="handler"),
            GreeterService: Provider(OverrideGreeterService, scope="app"),
        },
    )

    async with AsyncTestClient(app) as client:
        first = (await client.get("/scoped")).json()
        second = (await client.get("/scoped")).json()

    assert first == {
        "app_id": "app-1",
        "req_res": "req-1",
        "hdl_tok": "hdl-1",
        "greeting": "override:di",
    }
    assert second == {
        "app_id": "app-1",
        "req_res": "req-2",
        "hdl_tok": "hdl-2",
        "greeting": "override:di",
    }
    assert events == [
        "enter:req-1",
        "enter:hdl-1",
        "exit:hdl-1",
        "exit:req-1",
        "enter:req-2",
        "enter:hdl-2",
        "exit:hdl-2",
        "exit:req-2",
    ]


def _build_reused_di_app(events: list[str]) -> Vertebra:
    """Build an app whose ``/di`` route needs an app-scoped generator and a request-scoped provider.

    Args:
        events: Receives ``enter:app-N`` / ``exit:app-N`` for each app-scoped lifecycle.

    Returns:
        The configured application.
    """
    app_count = 0

    def provide_app_resource() -> Iterator[str]:
        nonlocal app_count
        app_count += 1
        token = f"app-{app_count}"
        events.append(f"enter:{token}")
        try:
            yield token
        finally:
            events.append(f"exit:{token}")

    @get("/di")
    def di_route(app_res: NamedDependency[str], req_id: NamedDependency[str]) -> dict[str, str]:
        return {"app_res": app_res, "req_id": req_id}

    return Vertebra(
        route_handlers=[di_route],
        dependencies={
            "app_res": Provider(provide_app_resource, scope="app"),
            "req_id": Provider(lambda: "req", scope="request"),
        },
    )


_REUSED_DI_EVENTS = ["enter:app-1", "exit:app-1", "enter:app-2", "exit:app-2", "enter:app-3", "exit:app-3"]


@pytest.mark.parametrize("reuse", ["new_client", "reentered_client"])
def test_sync_client_reused_app_resolves_dependencies_in_every_lifespan(reuse: str) -> None:
    """Verify an app reused across sequential or re-entered ``SyncTestClient`` lifespans keeps resolving DI."""
    events: list[str] = []
    app = _build_reused_di_app(events)
    client = SyncTestClient(app)
    for round_index in range(1, 4):
        active = client if reuse == "reentered_client" else SyncTestClient(app)
        with active:
            res = active.get("/di")
            assert res.status_code == 200
            assert res.json() == {"app_res": f"app-{round_index}", "req_id": "req"}
    assert events == _REUSED_DI_EVENTS


@pytest.mark.anyio
@pytest.mark.parametrize("reuse", ["new_client", "reentered_client"])
async def test_async_client_reused_app_resolves_dependencies_in_every_lifespan(reuse: str) -> None:
    """Verify an app reused across sequential or re-entered ``AsyncTestClient`` lifespans keeps resolving DI."""
    events: list[str] = []
    app = _build_reused_di_app(events)
    client = AsyncTestClient(app)
    for round_index in range(1, 4):
        active = client if reuse == "reentered_client" else AsyncTestClient(app)
        async with active:
            res = await active.get("/di")
            assert res.status_code == 200
            assert res.json() == {"app_res": f"app-{round_index}", "req_id": "req"}
    assert events == _REUSED_DI_EVENTS


def _build_guarded_app() -> Vertebra:
    """Construct an app with sync and async guards for both sync and async client tests."""

    def sync_token_guard(request: Request) -> None:
        if request.headers.get("x-token") != "secret":
            raise NotAuthorizedException(detail="missing token")

    async def async_role_guard(request: Request) -> None:
        if request.headers.get("x-role") != "admin":
            raise PermissionDeniedException(detail="admin required")

    @get("/sync-guarded", guards=[sync_token_guard])
    def sync_guarded() -> dict[str, bool]:
        return {"ok": True}

    @get("/async-guarded", guards=[sync_token_guard, async_role_guard])
    async def async_guarded() -> dict[str, bool]:
        return {"admin": True}

    return Vertebra(route_handlers=[sync_guarded, async_guarded])


def test_sync_client_guards_allow_and_deny() -> None:
    """Verify sync and async guards enforce 401 and 403 rejections through ``SyncTestClient``."""
    app = _build_guarded_app()
    with SyncTestClient(app) as client:
        assert client.get("/sync-guarded").status_code == 401
        assert client.get("/sync-guarded", headers={"x-token": "secret"}).json() == {"ok": True}
        assert client.get("/async-guarded", headers={"x-token": "secret"}).status_code == 403
        assert client.get("/async-guarded", headers={"x-token": "secret", "x-role": "admin"}).json() == {"admin": True}


@pytest.mark.anyio
async def test_async_client_guards_allow_and_deny() -> None:
    """Verify sync and async guards enforce 401 and 403 rejections through ``AsyncTestClient``."""
    app = _build_guarded_app()
    async with AsyncTestClient(app) as aclient:
        assert (await aclient.get("/async-guarded")).status_code == 401
        assert (await aclient.get("/async-guarded", headers={"x-token": "secret"})).status_code == 403
        allowed = await aclient.get("/async-guarded", headers={"x-token": "secret", "x-role": "admin"})
        assert allowed.status_code == 200
        assert allowed.json() == {"admin": True}


def _build_exception_app(seen_after: list[str]) -> Vertebra:
    """Construct an app with custom exception handlers, ProblemDetailsPlugin, hooks, and type_encoders."""

    def handle_domain(_request: Request, exc: DomainFailure) -> Response:
        return Response(418, f"teapot:{exc}".encode(), headers=[("content-type", "text/plain")])

    def record_after(exc: Exception, _request: Request) -> None:
        seen_after.append(type(exc).__name__)

    def add_trace_header(response: Response, _request: Request) -> Response:
        response.set_header_if_absent("x-hook", "ran")
        return response

    @get("/domain-error")
    def fail_domain() -> str:
        raise DomainFailure("broken")

    @get("/problem")
    def fail_problem() -> str:
        raise ProblemDetailsException(detail="quota exceeded", status_code=429, title="Quota")

    @get("/server-crash")
    async def crash() -> str:
        raise RuntimeError("unexpected crash")

    @get("/decimal")
    def decimal_payload() -> dict[str, Any]:
        return {"amount": Decimal("12.50")}

    @post("/validated")
    def validated(payload: JSONBody[ItemPayload]) -> ItemPayload:
        return payload

    return Vertebra(
        route_handlers=[fail_domain, fail_problem, crash, decimal_payload, validated],
        exception_handlers={DomainFailure: handle_domain},
        after_exception=[record_after],
        before_send=[add_trace_header],
        type_encoders={Decimal: str},
        plugins=[ProblemDetailsPlugin(ProblemDetailsConfig(enable_for_all_http_exceptions=True))],
    )


def test_sync_client_exception_handlers_problem_details_and_hooks() -> None:
    """Verify custom exception handlers, ProblemDetailsPlugin, before_send, after_exception, and encoders."""
    seen_after: list[str] = []
    app = _build_exception_app(seen_after)

    with SyncTestClient(app) as client:
        dec_res = client.get("/decimal")
        assert dec_res.status_code == 200
        assert dec_res.json() == {"amount": "12.50"}
        assert dec_res.headers["x-hook"] == "ran"

        dom_res = client.get("/domain-error")
        assert dom_res.status_code == 418
        assert dom_res.text == "teapot:broken"
        assert dom_res.headers["x-hook"] == "ran"

        prob_res = client.get("/problem")
        assert prob_res.status_code == 429
        assert prob_res.headers["content-type"] == "application/problem+json"
        assert prob_res.json()["title"] == "Quota"
        assert prob_res.headers["x-hook"] == "ran"

        not_found = client.get("/unknown")
        assert not_found.status_code == 404
        assert not_found.headers["content-type"] == "application/problem+json"
        assert not_found.headers["x-hook"] == "ran"

        crash_res = client.get("/server-crash")
        assert crash_res.status_code == 500
        assert crash_res.headers["x-hook"] == "ran"

    assert seen_after == ["DomainFailure", "ProblemDetailsException", "NotFoundException", "RuntimeError"]


@pytest.mark.anyio
async def test_async_client_raise_server_exceptions_and_validation() -> None:
    """Verify ``raise_server_exceptions=True`` re-raises server errors but not HTTP or validation errors."""
    seen_after: list[str] = []
    app = _build_exception_app(seen_after)

    async with AsyncTestClient(app, raise_server_exceptions=True) as strict_client:
        assert (await strict_client.get("/problem")).status_code == 429
        bad_body = await strict_client.post("/validated", json={"name": "x"})
        assert bad_body.status_code == 400
        with pytest.raises(RuntimeError, match="unexpected crash"):
            await strict_client.get("/server-crash")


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


def _build_streaming_app(direct_notified: list[int]) -> Vertebra:
    """Construct an app with sync/async streaming and SSE endpoints."""

    class DirectHook:
        def __call__(self, response: Response, _request: Request) -> Response:
            return response

        def on_direct_submit(self, _request: Request, status_code: int) -> None:
            direct_notified.append(status_code)

    @get("/sync-lines")
    def sync_lines() -> Iterator[bytes]:
        yield b"alpha\n"
        yield b"beta\n"

    @get("/sync-sse")
    def sync_sse() -> tuple[int, list[tuple[str, str]], Iterator[bytes]]:
        def gen() -> Iterator[bytes]:
            yield b": keep-alive\n\n"
            yield b"id: 1\nevent: update\ndata: line-1\ndata: line-2\nretry: 1500\n\n"
            yield b"data: done\n\n"

        return 200, [("content-type", "text/event-stream")], gen()

    @get("/async-sse")
    async def async_sse() -> tuple[int, list[tuple[str, str]], AsyncIterator[bytes]]:
        async def agen() -> AsyncIterator[bytes]:
            await asyncio.sleep(0)
            yield b'data: {"step":1}\n\n'
            yield b'event: finish\ndata: {"step":2}\n\n'

        return 200, [("content-type", "text/event-stream")], agen()

    @get("/bare-async-gen")
    async def bare_async_gen() -> AsyncIterator[bytes]:
        yield b"part-1-"
        yield b"part-2"

    return Vertebra(
        route_handlers=[sync_lines, sync_sse, async_sse, bare_async_gen],
        before_send=[DirectHook()],
    )


def test_sync_client_streaming_and_sse_responses() -> None:
    """Verify sync and async generator streaming and SSE parsing via ``SyncTestClient``."""
    direct_notified: list[int] = []
    app = _build_streaming_app(direct_notified)

    with SyncTestClient(app) as client:
        lines_res = client.get("/sync-lines")
        assert lines_res.content == b"alpha\nbeta\n"
        assert list(lines_res.iter_bytes()) == [b"alpha\n", b"beta\n"]
        assert list(lines_res.iter_bytes(chunk_size=4)) == [b"alph", b"a\nbe", b"ta\n"]
        assert list(lines_res.iter_lines()) == ["alpha", "beta"]

        sse_res = client.get("/sync-sse")
        assert sse_res.headers["content-type"] == "text/event-stream"
        assert list(sse_res.iter_sse()) == [
            {"event": "update", "data": "line-1\nline-2", "id": "1", "retry": 1500},
            {"event": "message", "data": "done"},
        ]

        async_res_from_sync = client.get("/async-sse")
        assert list(async_res_from_sync.iter_sse()) == [
            {"event": "message", "data": '{"step":1}'},
            {"event": "finish", "data": '{"step":2}'},
        ]

    assert direct_notified == [200, 200, 200]


@pytest.mark.anyio
async def test_async_client_streaming_and_sse_responses() -> None:
    """Verify async generator streaming and SSE parsing via ``AsyncTestClient`` without nested ``asyncio.run``."""
    direct_notified: list[int] = []
    app = _build_streaming_app(direct_notified)

    async with AsyncTestClient(app) as aclient:
        async_sse_res = await aclient.get("/async-sse")
        assert async_sse_res.status_code == 200
        assert async_sse_res.headers["content-type"] == "text/event-stream"
        assert list(async_sse_res.iter_sse()) == [
            {"event": "message", "data": '{"step":1}'},
            {"event": "finish", "data": '{"step":2}'},
        ]

        bare_res = await aclient.get("/bare-async-gen")
        assert bare_res.content == b"part-1-part-2"
        assert list(bare_res.iter_bytes()) == [b"part-1-", b"part-2"]

    assert direct_notified == [200, 200]


def test_sync_client_lifespan_shared_event_loop_and_direct_calls() -> None:
    """Verify ``SyncTestClient`` runs startup/requests/shutdown on one loop and works directly outside ``with``."""
    lifecycle: list[str] = []
    loop_ids: list[int] = []

    def _make_app() -> Vertebra:
        candidate = Vertebra()

        @candidate.on_startup
        async def on_start() -> None:
            lifecycle.append("startup")
            loop_ids.append(id(asyncio.get_running_loop()))
            candidate.state["ready"] = True

        @candidate.on_shutdown
        async def on_stop() -> None:
            lifecycle.append("shutdown")
            loop_ids.append(id(asyncio.get_running_loop()))
            candidate.state["ready"] = False

        @candidate.get("/status")
        async def status(state: State) -> dict[str, Any]:
            loop_ids.append(id(asyncio.get_running_loop()))
            return {"ready": state.get("ready", False)}

        @candidate.get("/sync-status")
        def sync_status() -> dict[str, bool]:
            return {"ok": True}

        return candidate

    with SyncTestClient(_make_app()) as client:
        assert lifecycle == ["startup"]
        res = client.get("/status")
        assert res.json() == {"ready": True}
    assert lifecycle == ["startup", "shutdown"]
    assert len(set(loop_ids)) == 1

    direct_client = SyncTestClient(_make_app(), run_lifespan=False)
    assert direct_client.get("/sync-status").json() == {"ok": True}
    assert direct_client.get("/status").json() == {"ready": False}
    assert lifecycle == ["startup", "shutdown"]


@pytest.mark.anyio
async def test_async_client_lifespan_hooks_and_sync_guard_error() -> None:
    """Verify ``AsyncTestClient`` runs startup/shutdown hooks and ``SyncTestClient`` rejects entering a running loop."""
    lifecycle: list[str] = []

    def _make_app() -> Vertebra:
        candidate = Vertebra()

        @candidate.on_startup
        async def boot() -> None:
            lifecycle.append("up")
            candidate.state["started"] = True

        @candidate.on_shutdown
        async def teardown() -> None:
            lifecycle.append("down")
            candidate.state["started"] = False

        @candidate.get("/ready")
        async def ready(state: State) -> dict[str, bool]:
            return {"started": bool(state.get("started"))}

        return candidate

    lifespan_app = _make_app()
    async with AsyncTestClient(lifespan_app) as client:
        assert lifecycle == ["up"]
        assert (await client.get("/ready")).json() == {"started": True}

    assert lifecycle == ["up", "down"]
    assert lifespan_app.state["started"] is False

    async with AsyncTestClient(_make_app(), run_lifespan=False) as no_life_client:
        assert (await no_life_client.get("/ready")).json() == {"started": False}
    assert lifecycle == ["up", "down"]

    with pytest.raises(RuntimeError, match="SyncTestClient.*AsyncTestClient"), SyncTestClient(_make_app()):
        pass

    direct_sync_client = SyncTestClient(_make_app(), run_lifespan=False)
    with pytest.raises(RuntimeError, match="SyncTestClient.*AsyncTestClient"):
        direct_sync_client.get("/ready")


def test_http_exception_raises_no_server_exception_in_strict_mode() -> None:
    """Verify ``HTTPException`` returns its status even when ``raise_server_exceptions=True``."""

    @get("/deny")
    def deny() -> str:
        raise HTTPException(status_code=403, detail="forbidden")

    @get("/explode")
    def explode() -> str:
        raise ValueError("kaboom")

    app = Vertebra(route_handlers=[deny, explode])
    with SyncTestClient(app, raise_server_exceptions=True) as client:
        denied = client.get("/deny")
        assert denied.status_code == 403
        assert denied.json()["detail"] == "forbidden"
        with pytest.raises(ValueError, match="kaboom"):
            client.get("/explode")


def _build_unserializable_app(seen_after: list[str]) -> Vertebra:
    """Construct an app with sync, async, and awaitable-returning handlers producing unserializable values."""

    def record_after(exc: Exception, _request: Request) -> None:
        seen_after.append(type(exc).__name__)

    def add_trace_header(response: Response, _request: Request) -> Response:
        response.set_header_if_absent("x-hook", "ran")
        return response

    @get("/bad-sync")
    def bad_sync() -> Any:
        return object()

    @get("/bad-async")
    async def bad_async() -> Any:
        return object()

    async def _produce_unserializable() -> Any:
        return object()

    @get("/bad-awaitable")
    def bad_awaitable() -> Any:
        return _produce_unserializable()

    return Vertebra(
        route_handlers=[bad_sync, bad_async, bad_awaitable],
        after_exception=[record_after],
        before_send=[add_trace_header],
    )


def test_sync_client_unserializable_response_policy_and_strict_mode() -> None:
    """Verify coercion failures route through exception hooks when lenient and raise ``TypeError`` when strict."""
    seen_after: list[str] = []
    app = _build_unserializable_app(seen_after)

    with SyncTestClient(app, raise_server_exceptions=False) as client:
        for path in ("/bad-sync", "/bad-async", "/bad-awaitable"):
            res = client.get(path)
            assert res.status_code == 500
            assert res.headers["x-hook"] == "ran"

    assert seen_after == ["TypeError", "TypeError", "TypeError"]

    with SyncTestClient(app, raise_server_exceptions=True) as strict_client:
        for path in ("/bad-sync", "/bad-async", "/bad-awaitable"):
            with pytest.raises(TypeError):
                strict_client.get(path)


@pytest.mark.anyio
async def test_async_client_unserializable_response_policy_and_strict_mode() -> None:
    """Verify ``AsyncTestClient`` routes coercion failures to 500 + hooks or raises ``TypeError`` when strict."""
    seen_after: list[str] = []
    app = _build_unserializable_app(seen_after)

    async with AsyncTestClient(app, raise_server_exceptions=False) as client:
        for path in ("/bad-sync", "/bad-async", "/bad-awaitable"):
            res = await client.get(path)
            assert res.status_code == 500
            assert res.headers["x-hook"] == "ran"

    assert seen_after == ["TypeError", "TypeError", "TypeError"]

    async with AsyncTestClient(app, raise_server_exceptions=True) as strict_client:
        for path in ("/bad-sync", "/bad-async", "/bad-awaitable"):
            with pytest.raises(TypeError):
                await strict_client.get(path)


def test_stream_errors_surface_when_raise_server_exceptions_enabled() -> None:
    """Verify mid-stream sync and async generator errors surface when ``raise_server_exceptions=True``."""

    @get("/broken-sync-stream")
    def broken_sync_stream() -> Iterator[bytes]:
        yield b"part-1"
        msg = "sync stream failed"
        raise RuntimeError(msg)

    @get("/broken-async-stream")
    async def broken_async_stream() -> AsyncIterator[bytes]:
        yield b"part-1"
        msg = "async stream failed"
        raise RuntimeError(msg)

    app = Vertebra(route_handlers=[broken_sync_stream, broken_async_stream])

    with SyncTestClient(app, raise_server_exceptions=False) as lenient:
        sync_res = lenient.get("/broken-sync-stream")
        assert sync_res.status_code == 200
        assert sync_res.content == b"part-1"

        async_res = lenient.get("/broken-async-stream")
        assert async_res.status_code == 200
        assert async_res.content == b"part-1"

    with SyncTestClient(app, raise_server_exceptions=True) as strict:
        with pytest.raises(RuntimeError, match="Streaming response terminated with an error"):
            strict.get("/broken-sync-stream")
        with pytest.raises(RuntimeError, match="Streaming response terminated with an error"):
            strict.get("/broken-async-stream")


@pytest.mark.anyio
async def test_async_client_stream_errors_surface_when_strict() -> None:
    """Verify ``AsyncTestClient`` surfaces mid-stream generator errors when ``raise_server_exceptions=True``."""

    @get("/broken-async-stream")
    async def broken_async_stream() -> AsyncIterator[bytes]:
        yield b"chunk-1"
        msg = "async stream failed"
        raise RuntimeError(msg)

    app = Vertebra(route_handlers=[broken_async_stream])

    async with AsyncTestClient(app, raise_server_exceptions=False) as lenient:
        res = await lenient.get("/broken-async-stream")
        assert res.status_code == 200
        assert res.content == b"chunk-1"

    async with AsyncTestClient(app, raise_server_exceptions=True) as strict:
        with pytest.raises(RuntimeError, match="Streaming response terminated with an error"):
            await strict.get("/broken-async-stream")


def test_testing_package_exports_sync_test_client_without_alias() -> None:
    """Verify ``vertebra.testing`` exports ``SyncTestClient`` and ``AsyncTestClient`` with no ``TestClient`` alias."""
    assert "SyncTestClient" in vertebra.testing.__all__
    assert "AsyncTestClient" in vertebra.testing.__all__
    assert "TestClient" not in vertebra.testing.__all__
    assert not hasattr(vertebra.testing, "TestClient")

    app = Vertebra()
    assert isinstance(create_test_client(app, run_lifespan=False), SyncTestClient)
    assert isinstance(create_async_test_client(app, run_lifespan=False), AsyncTestClient)


class _TicketLiveState(LiveState):
    """Minimal LiveState model for testing mounted ``LiveStateTicketMount`` HTTP ticket issuance."""

    title: str = "Mount Test"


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
        body_bytes = await protocol()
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
        protocol.response_bytes(200, headers, payload)


def _build_prefix_precedence_app() -> Vertebra:
    """Create a ``Vertebra`` app combining native routes and overlapping mounted prefixes."""

    @get("/api/health")
    def api_health() -> dict[str, str]:
        return {"source": "native", "path": "/api/health"}

    app = Vertebra(route_handlers=[api_health])
    app.mount("/api", _make_asgi_echo_app("api-v1"))
    app.mount("/api/v2", _make_asgi_echo_app("api-v2"))
    return app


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
def test_sync_client_mount_prefix_boundaries_and_native_precedence(
    path: str,
    expected_status: int,
    expected_source: str | None,
    expected_root: str | None,
    expected_subpath: str | None,
) -> None:
    """Verify longest segment-boundary mount matching and native route precedence in ``SyncTestClient``."""
    app = _build_prefix_precedence_app()
    with SyncTestClient(app) as client:
        res = client.get(path)
        assert res.status_code == expected_status
        if expected_status == 200:
            body = res.json()
            if expected_source == "native":
                assert body == {"source": "native", "path": expected_subpath}
            else:
                assert body["label"] == expected_source
                assert body["root_path"] == expected_root
                assert body["path"] == expected_subpath


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("path", "expected_status", "expected_source", "expected_root", "expected_subpath"),
    [
        ("/api/health", 200, "native", None, "/api/health"),
        ("/api/users", 200, "api-v1", "/api", "/users"),
        ("/api/v2/items", 200, "api-v2", "/api/v2", "/items"),
        ("/apiv2", 404, None, None, None),
    ],
)
async def test_async_client_mount_prefix_boundaries_and_native_precedence(
    path: str,
    expected_status: int,
    expected_source: str | None,
    expected_root: str | None,
    expected_subpath: str | None,
) -> None:
    """Verify longest segment-boundary mount matching and native route precedence in ``AsyncTestClient``."""
    app = _build_prefix_precedence_app()
    async with AsyncTestClient(app) as client:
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


def _build_live_state_ticket_app(*, allow_insecure_loopback: bool = False) -> Vertebra:
    """Build a ``Vertebra`` app mounting a ``LiveStateTicketMount`` at ``/_live``."""
    room = LiveStateRoom("team:doc", _TicketLiveState())

    async def authenticate(headers: Mapping[str, str]) -> RealtimeSession | None:
        if headers.get("authorization") != "Bearer test-token-placeholder":
            return None
        return RealtimeSession(Principal(subject="editor", tenant_id="team"), time.time() + 60.0)

    async def resolve_room(context: SecurityContext, topic: str) -> LiveStateRoom | None:
        if context.principal and context.principal.tenant_id == "team" and topic == "doc":
            return room
        return None

    mount = LiveStateTicketMount(
        audience="demo",
        origins=WebViewOriginPolicy(browser_origins=("https://app.example.test",)),
        authenticate=authenticate,
        resolve_room=resolve_room,
        store=MemoryRealtimeTicketStore(),
        allow_insecure_loopback=allow_insecure_loopback,
    )
    app = Vertebra()
    app.mount("/_live", mount)
    return app


def test_sync_client_live_state_ticket_mount_dispatch() -> None:
    """Verify ``LiveStateTicketMount`` ``POST /_live/ticket`` honors per-request HTTPS and loopback security checks."""
    strict_app = _build_live_state_ticket_app(allow_insecure_loopback=False)
    auth_headers = {
        "origin": "https://app.example.test",
        "authorization": "Bearer test-token-placeholder",
    }

    with SyncTestClient(strict_app) as client:
        denied = client.post("/_live/ticket", headers=auth_headers, json={"topic": "doc"})
        assert denied.status_code == 403

        granted = client.post(
            "https://api.example.test:8443/_live/ticket",
            headers=auth_headers,
            json={"topic": "doc"},
        )
        assert granted.status_code == 200
        assert isinstance(granted.json()["ticket"], str)
        assert granted.json()["ticket"]

    loopback_app = _build_live_state_ticket_app(allow_insecure_loopback=True)
    with SyncTestClient(loopback_app, base_url="http://127.0.0.1:8000") as loopback_client:
        res = loopback_client.post("/_live/ticket", headers=auth_headers, json={"topic": "doc"})
        assert res.status_code == 200
        assert res.json()["ticket"]


@pytest.mark.anyio
async def test_async_client_live_state_ticket_mount_dispatch() -> None:
    """Verify ``AsyncTestClient`` dispatches ``LiveStateTicketMount`` ``POST /_live/ticket`` over HTTPS URLs."""
    app = _build_live_state_ticket_app(allow_insecure_loopback=False)
    auth_headers = {
        "origin": "https://app.example.test",
        "authorization": "Bearer test-token-placeholder",
    }
    async with AsyncTestClient(app) as client:
        res = await client.post(
            "https://api.example.test:8443/_live/ticket",
            headers=auth_headers,
            json={"topic": "doc"},
        )
        assert res.status_code == 200
        assert res.json()["ticket"]


@pytest.mark.parametrize("run_lifespan", [True, False])
def test_sync_client_asgi_mount_lifespan_order_state_and_unsupported(run_lifespan: bool) -> None:
    """Verify LIFO mount lifespan ordering, ``scope['state']`` propagation, and unsupported-lifespan tolerance."""
    events: list[str] = []

    def root_start() -> None:
        events.append("start:root")

    def root_stop() -> None:
        events.append("stop:root")

    app = Vertebra(on_startup=[root_start], on_shutdown=[root_stop])
    app.mount("/a/long", _make_asgi_echo_app("a-long", events=events, state_value="alpha"))
    app.mount("/b", _make_asgi_echo_app("b-short", events=events, state_value="beta"))
    app.mount("/plain", _make_asgi_echo_app("plain", support_lifespan=False))

    with SyncTestClient(app, run_lifespan=run_lifespan) as client:
        res_a = client.get("/a/long/check")
        res_b = client.get("/b/check")
        res_plain = client.get("/plain/check")
        assert res_a.status_code == 200
        assert res_b.status_code == 200
        assert res_plain.status_code == 200
        if run_lifespan:
            assert res_a.json()["state"] == {"a-long": "alpha"}
            assert res_b.json()["state"] == {"b-short": "beta"}
        else:
            assert res_a.json()["state"] == {}
            assert res_b.json()["state"] == {}

    if run_lifespan:
        assert events == [
            "start:root",
            "start:a-long",
            "start:b-short",
            "stop:b-short",
            "stop:a-long",
            "stop:root",
        ]
    else:
        assert events == []


@pytest.mark.anyio
async def test_async_client_mount_lifespan_startup_failure_unwinds_lifo() -> None:
    """Verify a failing mount lifespan unwinds earlier started mounts and root app in LIFO order."""
    events: list[str] = []

    async def root_start() -> None:
        events.append("start:root")

    async def root_stop() -> None:
        events.append("stop:root")

    app = Vertebra(on_startup=[root_start], on_shutdown=[root_stop])
    app.mount("/first/long", _make_asgi_echo_app("first", events=events, state_value="ok"))
    app.mount("/second", _make_asgi_echo_app("second", events=events, fail_startup=True))

    with pytest.raises(RuntimeError, match="second startup boom"):
        async with AsyncTestClient(app):
            pass

    assert events == [
        "start:root",
        "start:first",
        "start:second",
        "stop:first",
        "stop:root",
    ]


def test_sync_client_nested_vertebra_mounts_and_single_lazy_factory_resolution(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify multi-level nested ``Vertebra`` mounts, accumulated ``root_path``, LIFO hooks, and single lazy factory call."""
    events: list[str] = []
    factory_calls: list[int] = []

    def create_lazy_asgi() -> Any:
        factory_calls.append(1)
        return _make_asgi_echo_app("lazy-admin", events=events, state_value="admin-ready")

    fake_module_name = "_vertebra_test_lazy_mount_mod"
    fake_module = ModuleType(fake_module_name)
    fake_module.__dict__["create_lazy_asgi"] = create_lazy_asgi
    monkeypatch.setitem(sys.modules, fake_module_name, fake_module)

    @get("/ping")
    def v1_ping() -> dict[str, str]:
        return {"layer": "v1"}

    v1_app = Vertebra(
        route_handlers=[v1_ping],
        on_startup=[lambda: events.append("start:v1")],
        on_shutdown=[lambda: events.append("stop:v1")],
    )
    v1_app.mount("/admin", f"{fake_module_name}:create_lazy_asgi()", lazy=True)

    root_app = Vertebra(
        on_startup=[lambda: events.append("start:root")],
        on_shutdown=[lambda: events.append("stop:root")],
    )
    root_app.mount("/v1", v1_app)

    with SyncTestClient(root_app) as client:
        assert len(factory_calls) == 1

        ping_res = client.get("/v1/ping")
        assert ping_res.status_code == 200
        assert ping_res.json() == {"layer": "v1"}

        admin_res = client.get("https://api.example.test:8443/v1/admin/users?role=owner")
        assert admin_res.status_code == 200
        body = admin_res.json()
        assert body["root_path"] == "/v1/admin"
        assert body["path"] == "/users"
        assert body["query_string"] == "role=owner"
        assert body["scheme"] == "https"
        assert body["server"] == ["api.example.test", 8443]
        assert body["state"] == {"lazy-admin": "admin-ready"}

        @get("/added-later")
        def added_later() -> dict[str, bool]:
            return {"added": True}

        root_app.register(added_later)
        assert client.get("/added-later").json() == {"added": True}
        second_admin = client.get("/v1/admin/users")
        assert second_admin.status_code == 200
        assert second_admin.json()["state"] == {"lazy-admin": "admin-ready"}
        assert len(factory_calls) == 1

    assert events == [
        "start:root",
        "start:v1",
        "start:lazy-admin",
        "stop:lazy-admin",
        "stop:v1",
        "stop:root",
    ]


@pytest.mark.anyio
async def test_async_client_nested_vertebra_mounts_and_invalid_lazy_mount() -> None:
    """Verify nested ``Vertebra`` mounts in ``AsyncTestClient`` and invalid lazy mount error propagation."""
    events: list[str] = []

    v1_app = Vertebra(
        on_startup=[lambda: events.append("start:v1")],
        on_shutdown=[lambda: events.append("stop:v1")],
    )
    v1_app.mount("/admin", _make_asgi_echo_app("admin", events=events, state_value="nested-ok"))

    root_app = Vertebra(
        on_startup=[lambda: events.append("start:root")],
        on_shutdown=[lambda: events.append("stop:root")],
    )
    root_app.mount("/v1", v1_app)

    async with AsyncTestClient(root_app) as client:
        res = await client.get("/v1/admin/audit?page=2")
        assert res.status_code == 200
        body = res.json()
        assert body["root_path"] == "/v1/admin"
        assert body["path"] == "/audit"
        assert body["query_string"] == "page=2"
        assert body["state"] == {"admin": "nested-ok"}

    assert events == [
        "start:root",
        "start:v1",
        "start:admin",
        "stop:admin",
        "stop:v1",
        "stop:root",
    ]

    bad_import_app = Vertebra()
    bad_import_app.mount("/broken", "nonexistent_vertebra_mount_pkg_xyz:app", lazy=True)
    with pytest.raises(ImportError):
        AsyncTestClient(bad_import_app)

    bad_spec_app = Vertebra()
    with pytest.raises(ValueError, match="module:attr"):
        bad_spec_app.mount("/broken", "missing_colon_spec", lazy=True)


def test_sync_and_async_clients_mount_dispatch_with_active_middleware() -> None:
    """Verify mounted sub-apps run inside active app middleware and receive per-request URL authority."""
    observed_mount_flags: list[bool] = []

    async def custom_header_middleware(request: Request, call_next: Callable[[Request], Any]) -> Response:
        response: Response = await call_next(request)
        observed_mount_flags.append(bool(request.state.get("_vertebra_mount_matched", False)))
        response.append_header("x-outer-mw", "applied")
        return response

    v1_app = Vertebra()
    v1_app.mount("/admin", _make_asgi_echo_app("mw-admin", state_value="mw-state"))

    app = Vertebra(
        cors_config=CORSConfig(allow_origins=("https://frontend.example.test",)),
        middleware=[custom_header_middleware],
    )
    app.mount("/sub", _make_asgi_echo_app("mw-sub", state_value="sub-state"))
    app.mount("/v1", v1_app)

    with SyncTestClient(app) as client:
        res = client.get(
            "https://api.example.test:8443/sub/info",
            headers={"origin": "https://frontend.example.test"},
        )
        assert res.status_code == 200
        assert res.headers["x-outer-mw"] == "applied"
        assert res.headers["access-control-allow-origin"] == "https://frontend.example.test"
        body = res.json()
        assert body["scheme"] == "https"
        assert body["server"] == ["api.example.test", 8443]
        assert body["root_path"] == "/sub"
        assert body["path"] == "/info"
        assert body["state"] == {"mw-sub": "sub-state"}

        nested_res = client.get(
            "https://api.example.test:8443/v1/admin/panel",
            headers={"origin": "https://frontend.example.test"},
        )
        assert nested_res.status_code == 200
        assert nested_res.headers["x-outer-mw"] == "applied"
        assert nested_res.headers["access-control-allow-origin"] == "https://frontend.example.test"
        nested_body = nested_res.json()
        assert nested_body["root_path"] == "/v1/admin"
        assert nested_body["path"] == "/panel"
        assert nested_body["scheme"] == "https"
        assert nested_body["server"] == ["api.example.test", 8443]
        assert nested_body["state"] == {"mw-admin": "mw-state"}

    assert observed_mount_flags == [True, True]


@pytest.mark.anyio
async def test_async_client_mount_dispatch_with_active_middleware() -> None:
    """Verify ``AsyncTestClient`` wraps mounted sub-app responses in active app middleware."""

    async def tag_middleware(request: Request, call_next: Callable[[Request], Any]) -> Response:
        response: Response = await call_next(request)
        response.append_header("x-async-mw", "ok")
        return response

    app = Vertebra(middleware=[tag_middleware])
    app.mount("/sub", _make_asgi_echo_app("async-mw-sub"))

    async with AsyncTestClient(app) as client:
        res = await client.get("https://api.example.test:8443/sub/check")
        assert res.status_code == 200
        assert res.headers["x-async-mw"] == "ok"
        body = res.json()
        assert body["scheme"] == "https"
        assert body["server"] == ["api.example.test", 8443]
        assert body["path"] == "/check"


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


def test_sync_client_wsgi_rsgi_dispatch_and_bidirectional_cookies() -> None:
    """Verify WSGI/RSGI mount dispatch, RSGI client address forwarding, and cookie round-trips in ``SyncTestClient``."""
    app = _build_wsgi_rsgi_cookie_app()

    with SyncTestClient(app) as client:
        wsgi_res = client.get("https://api.example.test:8443/wsgi/set-cookie?a=1")
        assert wsgi_res.status_code == 200
        wsgi_body = wsgi_res.json()
        assert wsgi_body["script_name"] == "/wsgi"
        assert wsgi_body["path_info"] == "/set-cookie"
        assert wsgi_body["query_string"] == "a=1"
        assert wsgi_body["scheme"] == "https"
        assert wsgi_body["server_name"] == "api.example.test"
        assert wsgi_body["server_port"] == "8443"
        assert client.cookies["legacy_sid"] == "wsgi-cookie"

        rsgi_res = client.post(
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

        asgi_res = client.get("/asgi/set-cookie")
        assert asgi_res.status_code == 200
        assert client.cookies["asgi_sid"] == "asgi-cookie"

        root_res = client.get("/root/whoami")
        assert root_res.status_code == 200
        root_cookie = root_res.json()["cookie"]
        assert "legacy_sid=wsgi-cookie" in root_cookie
        assert "fast_sid=rsgi-cookie" in root_cookie
        assert "asgi_sid=asgi-cookie" in root_cookie

        assert client.get("/root/set").status_code == 200
        assert client.cookies["root_sid"] == "from-root"

        after_wsgi = client.get("/wsgi/check").json()["cookie"]
        after_rsgi = client.get("/rsgi/check").json()["cookie"]
        after_asgi = client.get("/asgi/check").json()["cookie"]
        assert "root_sid=from-root" in after_wsgi
        assert "root_sid=from-root" in after_rsgi
        assert "root_sid=from-root" in after_asgi


@pytest.mark.anyio
async def test_async_client_wsgi_rsgi_dispatch_and_bidirectional_cookies() -> None:
    """Verify WSGI/RSGI mount dispatch, RSGI client address forwarding, and cookie round-trips in ``AsyncTestClient``."""
    app = _build_wsgi_rsgi_cookie_app()

    async with AsyncTestClient(app) as client:
        wsgi_res = await client.get("/wsgi/set-cookie")
        assert wsgi_res.status_code == 200
        assert client.cookies["legacy_sid"] == "wsgi-cookie"

        rsgi_res = await client.get("/rsgi/set-cookie", client=("192.0.2.5", 7777))
        assert rsgi_res.status_code == 200
        assert rsgi_res.json()["client"] == "192.0.2.5:7777"
        assert "legacy_sid=wsgi-cookie" in rsgi_res.json()["cookie"]
        assert client.cookies["fast_sid"] == "rsgi-cookie"

        root_res = await client.get("/root/whoami")
        assert "legacy_sid=wsgi-cookie" in root_res.json()["cookie"]
        assert "fast_sid=rsgi-cookie" in root_res.json()["cookie"]


def _build_failing_mount_app(
    protocol: str,
    *,
    with_middleware: bool = False,
    exception_handlers: dict[Any, Any] | None = None,
) -> Vertebra:
    """Build an app with a mounted ASGI, WSGI, or RSGI callable that raises ``ValueError``.

    ``wsgi_yield`` and ``wsgi_write`` mount WSGI apps that send ``b"partial"`` before raising.
    """

    async def failing_asgi(scope: dict[str, Any], receive: Any, send: Any) -> None:
        del receive, send
        if scope["type"] == "lifespan":
            return
        msg = "asgi mount exploded"
        raise ValueError(msg)

    def failing_wsgi(environ: dict[str, Any], start_response: Any) -> list[bytes]:
        del environ, start_response
        msg = "wsgi mount exploded"
        raise ValueError(msg)

    def failing_wsgi_yield(environ: dict[str, Any], start_response: Any) -> Iterator[bytes]:
        del environ
        start_response("200 OK", [("content-type", "application/octet-stream")])
        yield b"partial"
        msg = "wsgi_yield mount exploded"
        raise ValueError(msg)

    def failing_wsgi_write(environ: dict[str, Any], start_response: Any) -> list[bytes]:
        del environ
        write = start_response("200 OK", [("content-type", "application/octet-stream")])
        write(b"partial")
        msg = "wsgi_write mount exploded"
        raise ValueError(msg)

    class FailingRsgi:
        async def __rsgi__(self, scope: Any, protocol_obj: Any) -> None:
            del scope, protocol_obj
            msg = "rsgi mount exploded"
            raise ValueError(msg)

    async def passthrough_mw(request: Request, call_next: Callable[[Request], Any]) -> Response:
        response: Response = await call_next(request)
        response.append_header("x-mw", "seen")
        return response

    app = Vertebra(middleware=[passthrough_mw] if with_middleware else None, exception_handlers=exception_handlers)
    if protocol == "asgi":
        app.mount("/boom", failing_asgi, protocol="asgi")
    elif protocol == "wsgi":
        app.mount("/boom", failing_wsgi, protocol="wsgi")
    elif protocol == "wsgi_yield":
        app.mount("/boom", failing_wsgi_yield, protocol="wsgi")
    elif protocol == "wsgi_write":
        app.mount("/boom", failing_wsgi_write, protocol="wsgi")
    else:
        app.mount("/boom", FailingRsgi(), protocol="rsgi")
    return app


@pytest.mark.parametrize("protocol", ["asgi", "wsgi", "rsgi"])
@pytest.mark.parametrize("with_middleware", [False, True])
def test_sync_client_mount_exception_handling(protocol: str, with_middleware: bool) -> None:
    """Verify ASGI, WSGI, and RSGI mount errors return 500 or re-raise per ``raise_server_exceptions``."""
    app = _build_failing_mount_app(protocol, with_middleware=with_middleware)

    with SyncTestClient(app, raise_server_exceptions=False) as lenient:
        res = lenient.get("/boom/fail")
        assert res.status_code == 500
        assert res.text == "Internal Server Error"
        if with_middleware:
            assert res.headers["x-mw"] == "seen"

    with (
        SyncTestClient(app, raise_server_exceptions=True) as strict,
        pytest.raises(ValueError, match=f"{protocol} mount exploded"),
    ):
        strict.get("/boom/fail")


@pytest.mark.anyio
@pytest.mark.parametrize("protocol", ["asgi", "wsgi", "rsgi"])
@pytest.mark.parametrize("with_middleware", [False, True])
async def test_async_client_mount_exception_handling(protocol: str, with_middleware: bool) -> None:
    """Verify ASGI, WSGI, and RSGI mount errors in ``AsyncTestClient`` respect ``raise_server_exceptions``."""
    app = _build_failing_mount_app(protocol, with_middleware=with_middleware)

    async with AsyncTestClient(app, raise_server_exceptions=False) as lenient:
        res = await lenient.get("/boom/fail")
        assert res.status_code == 500
        assert res.text == "Internal Server Error"
        if with_middleware:
            assert res.headers["x-mw"] == "seen"

    async with AsyncTestClient(app, raise_server_exceptions=True) as strict:
        with pytest.raises(ValueError, match=f"{protocol} mount exploded"):
            await strict.get("/boom/fail")


def _on_mounted_value_error(request: Request, exc: Exception) -> Response:
    """Answer a ``ValueError`` from a mounted app's child with ``418`` and the error message."""
    return Response(418, f"mounted handler: {exc}".encode(), [("content-type", "text/plain")], request.request_id)


def _build_nested_failing_mount_root(protocol: str, *, with_handler: bool, with_middleware: bool) -> Vertebra:
    """Mount at ``/sub`` a ``Vertebra`` app whose ``/boom`` child raises ``ValueError``."""
    sub = _build_failing_mount_app(
        protocol,
        with_middleware=with_middleware,
        exception_handlers={ValueError: _on_mounted_value_error} if with_handler else None,
    )
    root = Vertebra()
    root.mount("/sub", sub)
    return root


_NESTED_MOUNT_ERROR_CASES = pytest.mark.parametrize(
    ("protocol", "with_handler", "with_middleware"),
    [
        (protocol, with_handler, with_middleware)
        for protocol in ("wsgi", "wsgi_yield", "wsgi_write", "asgi", "rsgi")
        for with_handler in (True, False)
        for with_middleware in (False, True)
    ],
)


@_NESTED_MOUNT_ERROR_CASES
def test_sync_client_answers_nested_mount_errors_like_top_level_mounts(
    protocol: str,
    with_handler: bool,
    with_middleware: bool,
) -> None:
    """A raising child of a mounted app answers a plain ``500`` and bypasses the mounted app's handlers."""
    root = _build_nested_failing_mount_root(protocol, with_handler=with_handler, with_middleware=with_middleware)

    with SyncTestClient(root) as client:
        res = client.get("/sub/boom/fail")

    assert (res.status_code, res.content, res.headers["content-type"]) == (500, b"Internal Server Error", "text/plain")

    with (
        SyncTestClient(root, raise_server_exceptions=True) as strict,
        pytest.raises(ValueError, match=f"{protocol} mount exploded"),
    ):
        strict.get("/sub/boom/fail")


@pytest.mark.anyio
@_NESTED_MOUNT_ERROR_CASES
async def test_async_client_answers_nested_mount_errors_like_top_level_mounts(
    protocol: str,
    with_handler: bool,
    with_middleware: bool,
) -> None:
    """``AsyncTestClient`` answers a raising child of a mounted app with a plain ``500``."""
    root = _build_nested_failing_mount_root(protocol, with_handler=with_handler, with_middleware=with_middleware)

    async with AsyncTestClient(root) as client:
        res = await client.get("/sub/boom/fail")

    assert (res.status_code, res.content, res.headers["content-type"]) == (500, b"Internal Server Error", "text/plain")


def _build_echo_websocket_app(
    *,
    seen_disconnects: list[dict[str, Any]] | None = None,
) -> Vertebra:
    """Build an app mounting a full-duplex ASGI WebSocket echo app at ``/ws``."""

    async def ws_asgi(scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] == "lifespan":
            while True:
                event = await receive()
                if event["type"] == "lifespan.startup":
                    scope["state"]["started"] = "yes"
                    await send({"type": "lifespan.startup.complete"})
                elif event["type"] == "lifespan.shutdown":
                    await send({"type": "lifespan.shutdown.complete"})
                    return
        if scope["type"] != "websocket":
            await send({"type": "http.response.start", "status": 404, "headers": []})
            await send({"type": "http.response.body", "body": b""})
            return
        connect_event = await receive()
        assert connect_event["type"] == "websocket.connect"
        offered = list(scope.get("subprotocols", ()))
        selected = offered[0] if offered else None
        headers_dict = {k.decode("latin-1"): v.decode("latin-1") for k, v in scope.get("headers", ())}
        accept_msg: dict[str, Any] = {
            "type": "websocket.accept",
            "headers": [
                (b"x-ws-scheme", scope["scheme"].encode("latin-1")),
                (b"set-cookie", b"ws_session=accepted-cookie; Path=/"),
            ],
        }
        if selected is not None:
            accept_msg["subprotocol"] = selected
        await send(accept_msg)
        while True:
            event = await receive()
            if event["type"] == "websocket.disconnect":
                if seen_disconnects is not None:
                    seen_disconnects.append(dict(event))
                return
            if event.get("text") == "__scope__":
                payload = {
                    "scheme": scope["scheme"],
                    "path": scope["path"],
                    "root_path": scope["root_path"],
                    "query_string": scope["query_string"].decode("latin-1"),
                    "server": list(scope["server"]),
                    "client": list(scope["client"]) if scope["client"] is not None else None,
                    "subprotocols": offered,
                    "sec_websocket_protocol": headers_dict.get("sec-websocket-protocol"),
                    "cookie": headers_dict.get("cookie"),
                    "state": dict(scope.get("state", {})),
                }
                await send({"type": "websocket.send", "text": msgspec.json.encode(payload).decode("utf-8")})
            elif event.get("text") == "__bytes_json__":
                await send({"type": "websocket.send", "bytes": encode_json_bytes({"from": "bytes"})})
            elif event.get("text") is not None:
                await send({"type": "websocket.send", "text": f"echo:{event['text']}"})
            elif event.get("bytes") is not None:
                await send({"type": "websocket.send", "bytes": b"bin:" + bytes(event["bytes"])})

    app = Vertebra()
    app.mount("/ws", ws_asgi, protocol="asgi")
    return app


def test_websocket_exports_and_denial_inheritance() -> None:
    """Verify WebSocket session classes and denial errors are exported from ``vertebra.testing``."""
    assert "AsyncWebSocketTestSession" in vertebra.testing.__all__
    assert "SyncWebSocketTestSession" in vertebra.testing.__all__
    assert "WebSocketDenialError" in vertebra.testing.__all__
    assert issubclass(WebSocketDenialError, WebSocketDisconnect)

    denial = WebSocketDenialError(403, headers=[("X-Reason", "denied")], body=b"forbidden")
    assert denial.status_code == 403
    assert denial.code == 1008
    assert denial.body == b"forbidden"
    assert denial.headers["x-reason"] == "denied"
    assert denial.response.status_code == 403
    assert denial.response.text == "forbidden"


@pytest.mark.parametrize("use_context", [True, False])
def test_sync_client_websocket_full_duplex_and_close(use_context: bool) -> None:
    """Verify ``SyncTestClient.websocket_connect`` full-duplex text/bytes/JSON, subprotocols, cookies, and close."""
    seen_disconnects: list[dict[str, Any]] = []
    app = _build_echo_websocket_app(seen_disconnects=seen_disconnects)

    def _exercise(client: SyncTestClient) -> None:
        with client.websocket_connect(
            "/ws/chat",
            subprotocols=("v1.proto", "v2.proto"),
            params={"room": "alpha"},
            cookies={"sid": "cookie-1"},
        ) as ws:
            assert isinstance(ws, SyncWebSocketTestSession)
            assert ws.accepted_subprotocol == "v1.proto"
            assert ws.accepted_headers["x-ws-scheme"] == "ws"
            initial_closed = ws.closed
            assert not initial_closed
            assert client.cookies["ws_session"] == "accepted-cookie"

            ws.send_text("hello")
            assert ws.receive_text() == "echo:hello"

            ws.send_bytes(b"\x01\x02")
            assert ws.receive_bytes() == b"bin:\x01\x02"

            ws.send_json({"ok": True, "count": 3})
            assert ws.receive_text() == 'echo:{"ok":true,"count":3}'

            ws.send_text("__bytes_json__")
            assert ws.receive_json() == {"from": "bytes"}

            ws.send_text("__scope__")
            scope_info = ws.receive_json()
            assert scope_info["scheme"] == "ws"
            assert scope_info["path"] == "/chat"
            assert scope_info["root_path"] == "/ws"
            assert scope_info["query_string"] == "room=alpha"
            assert scope_info["subprotocols"] == ["v1.proto", "v2.proto"]
            assert scope_info["sec_websocket_protocol"] == "v1.proto, v2.proto"
            assert scope_info["cookie"] == "sid=cookie-1"

            ws.send_bytes(b"raw")
            with pytest.raises(TypeError, match="bytes frame"):
                ws.receive_text()

            ws.send_text("text-only")
            with pytest.raises(TypeError, match="text frame"):
                ws.receive_bytes()

            ws.close(code=1001, reason="going-away")
            assert ws.closed
            assert ws.close_code == 1001
            assert ws.close_reason == "going-away"

        assert seen_disconnects[-1]["type"] == "websocket.disconnect"
        assert seen_disconnects[-1]["code"] == 1001

    if use_context:
        with SyncTestClient(app) as client:
            _exercise(client)
    else:
        _exercise(SyncTestClient(app))


@pytest.mark.anyio
@pytest.mark.parametrize("use_context", [True, False])
async def test_async_client_websocket_full_duplex_and_close(use_context: bool) -> None:
    """Verify ``AsyncTestClient.websocket_connect`` full-duplex text/bytes/JSON, subprotocols, and clean teardown."""
    seen_disconnects: list[dict[str, Any]] = []
    app = _build_echo_websocket_app(seen_disconnects=seen_disconnects)

    async def _exercise(client: AsyncTestClient) -> None:
        before_tasks = set(asyncio.all_tasks())
        async with client.websocket_connect(
            "/ws/chat",
            subprotocols=("v1.proto",),
            params={"room": "beta"},
            headers={"sec-websocket-protocol": "custom.explicit"},
            cookies={"sid": "cookie-2"},
        ) as ws:
            assert isinstance(ws, AsyncWebSocketTestSession)
            assert ws.accepted_subprotocol == "v1.proto"
            assert client.cookies["ws_session"] == "accepted-cookie"

            await ws.send_text("hi")
            assert await ws.receive_text() == "echo:hi"

            await ws.send_bytes(b"xy")
            assert await ws.receive_bytes() == b"bin:xy"

            await ws.send_text("__scope__")
            scope_info = await ws.receive_json()
            assert scope_info["sec_websocket_protocol"] == "custom.explicit"
            assert scope_info["cookie"] == "sid=cookie-2"
            assert scope_info["query_string"] == "room=beta"

            await ws.send_json({"nested": [1, 2]})
            assert await ws.receive_text() == 'echo:{"nested":[1,2]}'

        assert seen_disconnects[-1] == {"type": "websocket.disconnect", "code": 1000}
        assert set(asyncio.all_tasks()) == before_tasks

    if use_context:
        async with AsyncTestClient(app) as client:
            await _exercise(client)
    else:
        await _exercise(AsyncTestClient(app))


@pytest.mark.parametrize(
    ("base_url", "connect_url", "expected_scheme", "expected_server"),
    [
        ("http://testserver", "/ws/ping", "ws", ["testserver", 80]),
        ("https://secure.example.test", "/ws/ping", "wss", ["secure.example.test", 443]),
        ("http://testserver", "ws://direct.example.test:9001/ws/ping", "ws", ["direct.example.test", 9001]),
        ("http://testserver", "wss://direct.example.test:9443/ws/ping", "wss", ["direct.example.test", 9443]),
    ],
)
def test_websocket_scheme_and_server_resolution(
    base_url: str,
    connect_url: str,
    expected_scheme: str,
    expected_server: list[Any],
) -> None:
    """Verify ``http``/``https`` base URLs map to ``ws``/``wss`` and explicit ``ws``/``wss`` URLs pass through."""
    app = _build_echo_websocket_app()
    with SyncTestClient(app, base_url=base_url) as client, client.websocket_connect(connect_url) as ws:
        ws.send_text("__scope__")
        scope_info = ws.receive_json()
        assert scope_info["scheme"] == expected_scheme
        assert scope_info["server"] == expected_server


def _build_nested_websocket_app() -> Vertebra:
    """Build a nested ``root -> /v1 -> /ws`` app with ASGI lifespan state on the leaf WebSocket mount."""

    async def leaf_ws(scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] == "lifespan":
            while True:
                event = await receive()
                if event["type"] == "lifespan.startup":
                    scope["state"]["db_ready"] = True
                    await send({"type": "lifespan.startup.complete"})
                elif event["type"] == "lifespan.shutdown":
                    await send({"type": "lifespan.shutdown.complete"})
                    return
        await receive()
        await send({"type": "websocket.accept"})
        await send(
            {
                "type": "websocket.send",
                "text": msgspec.json.encode(
                    {
                        "root_path": scope["root_path"],
                        "path": scope["path"],
                        "state": dict(scope["state"]),
                    }
                ).decode("utf-8"),
            }
        )
        await receive()

    v1_app = Vertebra()
    v1_app.mount("/ws", leaf_ws, protocol="asgi")
    root_app = Vertebra()
    root_app.mount("/v1", v1_app)
    return root_app


def test_sync_and_async_nested_websocket_mount_root_path_and_state() -> None:
    """Verify nested ``root -> /v1 -> /ws`` accumulates ``root_path='/v1/ws'`` and preserves lifespan state."""
    app = _build_nested_websocket_app()
    with SyncTestClient(app) as client, client.websocket_connect("/v1/ws/stream") as ws:
        info = ws.receive_json()
        assert info == {"root_path": "/v1/ws", "path": "/stream", "state": {"db_ready": True}}


@pytest.mark.anyio
async def test_async_nested_websocket_mount_root_path_and_state() -> None:
    """Verify ``AsyncTestClient`` preserves nested ``root -> /v1 -> /ws`` root_path and lifespan state."""
    app = _build_nested_websocket_app()
    async with AsyncTestClient(app) as client, client.websocket_connect("/v1/ws/stream") as ws:
        info = await ws.receive_json()
        assert info == {"root_path": "/v1/ws", "path": "/stream", "state": {"db_ready": True}}


@pytest.mark.parametrize("status_code", [401, 403])
def test_sync_client_websocket_http_denial_and_cookies(status_code: int) -> None:
    """Verify pre-upgrade ``websocket.http.response.*`` denial raises ``WebSocketDenialError`` and updates cookies."""

    async def denying_ws(scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] == "lifespan":
            return
        await receive()
        await send(
            {
                "type": "websocket.http.response.start",
                "status": status_code,
                "headers": [
                    (b"content-type", b"text/plain"),
                    (b"set-cookie", f"denial_marker={status_code}; Path=/".encode("latin-1")),
                ],
            }
        )
        await send({"type": "websocket.http.response.body", "body": b"deny:", "more_body": True})
        await send({"type": "websocket.http.response.body", "body": str(status_code).encode("ascii")})

    app = Vertebra()
    app.mount("/deny", denying_ws, protocol="asgi")

    with SyncTestClient(app) as client:
        with pytest.raises(WebSocketDenialError) as exc_info, client.websocket_connect("/deny/room"):
            pass
        denial = exc_info.value
        assert denial.status_code == status_code
        assert denial.body == f"deny:{status_code}".encode("ascii")
        assert denial.response.status_code == status_code
        assert denial.response.text == f"deny:{status_code}"
        assert denial.headers["content-type"] == "text/plain"
        assert client.cookies["denial_marker"] == str(status_code)


@pytest.mark.anyio
@pytest.mark.parametrize("status_code", [401, 403])
async def test_async_client_websocket_http_denial_and_cookies(status_code: int) -> None:
    """Verify ``AsyncTestClient`` raises ``WebSocketDenialError`` and updates jar cookies without leaking tasks."""

    async def denying_ws(scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] == "lifespan":
            return
        await receive()
        await send(
            {
                "type": "websocket.http.response.start",
                "status": status_code,
                "headers": [(b"set-cookie", f"async_deny={status_code}; Path=/".encode("latin-1"))],
            }
        )
        await send({"type": "websocket.http.response.body", "body": b"rejected"})

    app = Vertebra()
    app.mount("/deny", denying_ws, protocol="asgi")

    async with AsyncTestClient(app) as client:
        before_tasks = set(asyncio.all_tasks())
        with pytest.raises(WebSocketDenialError) as exc_info:
            async with client.websocket_connect("/deny/room"):
                pass
        assert exc_info.value.status_code == status_code
        assert exc_info.value.body == b"rejected"
        assert client.cookies["async_deny"] == str(status_code)
        assert set(asyncio.all_tasks()) == before_tasks


@pytest.mark.parametrize("close_code", [4401, 4403, 1013])
@pytest.mark.parametrize("stage", ["pre_accept", "post_accept"])
def test_sync_client_websocket_close_code_preservation(close_code: int, stage: str) -> None:
    """Verify pre-accept and post-accept custom close codes preserve ``4401``, ``4403``, and ``1013``."""

    async def closing_ws(scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] == "lifespan":
            return
        await receive()
        if stage == "pre_accept":
            await send({"type": "websocket.close", "code": close_code, "reason": f"pre-{close_code}"})
            return
        await send({"type": "websocket.accept"})
        await send({"type": "websocket.send", "text": "before-close"})
        await send({"type": "websocket.close", "code": close_code, "reason": f"post-{close_code}"})

    app = Vertebra()
    app.mount("/close", closing_ws, protocol="asgi")

    with SyncTestClient(app) as client:
        if stage == "pre_accept":
            with pytest.raises(WebSocketDisconnect) as exc_info, client.websocket_connect("/close/room"):
                pass
            assert not isinstance(exc_info.value, WebSocketDenialError)
            assert exc_info.value.code == close_code
            assert exc_info.value.reason == f"pre-{close_code}"
        else:
            with client.websocket_connect("/close/room") as ws:
                assert ws.receive_text() == "before-close"
                with pytest.raises(WebSocketDisconnect) as exc_info:
                    ws.receive_text()
                assert exc_info.value.code == close_code
                assert exc_info.value.reason == f"post-{close_code}"
                assert ws.close_code == close_code
                assert ws.close_reason == f"post-{close_code}"
                assert ws.closed


@pytest.mark.anyio
@pytest.mark.parametrize("close_code", [4401, 4403, 1013])
@pytest.mark.parametrize("stage", ["pre_accept", "post_accept"])
async def test_async_client_websocket_close_code_preservation(close_code: int, stage: str) -> None:
    """Verify ``AsyncTestClient`` preserves custom pre-accept and post-accept close codes ``4401``/``4403``/``1013``."""

    async def closing_ws(scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] == "lifespan":
            return
        await receive()
        if stage == "pre_accept":
            await send({"type": "websocket.close", "code": close_code, "reason": f"pre-{close_code}"})
            return
        await send({"type": "websocket.accept"})
        await send({"type": "websocket.close", "code": close_code, "reason": f"post-{close_code}"})

    app = Vertebra()
    app.mount("/close", closing_ws, protocol="asgi")

    async with AsyncTestClient(app) as client:
        if stage == "pre_accept":
            with pytest.raises(WebSocketDisconnect) as exc_info:
                async with client.websocket_connect("/close/room"):
                    pass
            assert exc_info.value.code == close_code
            assert exc_info.value.reason == f"pre-{close_code}"
        else:
            async with client.websocket_connect("/close/room") as ws:
                with pytest.raises(WebSocketDisconnect) as exc_info:
                    await ws.receive_text()
                assert exc_info.value.code == close_code
                assert exc_info.value.reason == f"post-{close_code}"
                assert ws.close_code == close_code
                assert ws.close_reason == f"post-{close_code}"
                assert ws.closed


def _build_live_state_mount(*, epoch_state: dict[str, bool] | None = None) -> LiveStateTicketMount:
    """Build a ``LiveStateTicketMount`` for topic ``doc`` with explicit ``WebSocketCloseCodes``.

    Args:
        epoch_state: Mutable flag map; ``{"unavailable": True}`` makes the epoch lookup raise.

    Returns:
        The configured mount.
    """
    room = LiveStateRoom("team:doc", _TicketLiveState())

    async def authenticate(headers: Mapping[str, str]) -> RealtimeSession | None:
        if headers.get("authorization") != "Bearer test-token-placeholder":
            return None
        return RealtimeSession(
            Principal(subject="editor", tenant_id="team"),
            time.time() + 60.0,
            security_epoch=1,
        )

    async def resolve_room(context: SecurityContext, topic: str) -> LiveStateRoom | None:
        if context.principal and context.principal.tenant_id == "team" and topic == "doc":
            return room
        return None

    def current_epoch(subject: str) -> int:
        del subject
        if epoch_state is not None and epoch_state.get("unavailable", False):
            msg = "epoch store unavailable"
            raise RuntimeError(msg)
        return 1

    return LiveStateTicketMount(
        audience="demo",
        origins=WebViewOriginPolicy(browser_origins=("https://app.example.test",)),
        authenticate=authenticate,
        resolve_room=resolve_room,
        store=MemoryRealtimeTicketStore(),
        current_security_epoch=current_epoch,
        close_codes=WebSocketCloseCodes(),
    )


def _build_live_state_ws_app(*, epoch_state: dict[str, bool] | None = None, via_plugin: bool = False) -> Vertebra:
    """Build a ``Vertebra`` app serving ``_build_live_state_mount()`` at ``/_live``.

    Args:
        epoch_state: Mutable flag map; ``{"unavailable": True}`` makes the epoch lookup raise.
        via_plugin: Register the mount through ``LiveStatePlugin`` instead of ``app.mount``.

    Returns:
        The configured application.
    """
    mount = _build_live_state_mount(epoch_state=epoch_state)
    if via_plugin:
        return Vertebra(plugins=[LiveStatePlugin(mount)])
    app = Vertebra()
    app.mount("/_live", mount)
    return app


@pytest.mark.parametrize("via_plugin", [False, True])
def test_sync_client_live_state_ticket_mount_websocket_end_to_end(via_plugin: bool) -> None:
    """Verify end-to-end ``LiveStateTicketMount`` ticket exchange, ``SYNC_REQUEST``/``SYNC_RESPONSE``, and denials."""
    epoch_state = {"unavailable": False}
    app = _build_live_state_ws_app(epoch_state=epoch_state, via_plugin=via_plugin)
    auth_headers = {
        "origin": "https://app.example.test",
        "authorization": "Bearer test-token-placeholder",
    }
    origin_headers = {"origin": "https://app.example.test"}

    with SyncTestClient(app, base_url="https://api.example.test") as client:
        ticket_res = client.post("/_live/ticket", headers=auth_headers, json={"topic": "doc"})
        assert ticket_res.status_code == 200
        ticket = ticket_res.json()["ticket"]

        with client.websocket_connect(
            "/_live/doc",
            headers=origin_headers,
            subprotocols=("vertebra.livestate.v1", f"vertebra.ticket.{ticket}"),
        ) as ws:
            assert ws.accepted_subprotocol == "vertebra.livestate.v1"
            ws.send_bytes(StateDeltaFrame(opcode=StateOpcode.SYNC_REQUEST, state_id=0).encode())
            reply = StateDeltaFrame.decode(ws.receive_bytes())
            assert reply.opcode == StateOpcode.SYNC_RESPONSE

        with (
            pytest.raises(WebSocketDenialError) as unauth_http,
            client.websocket_connect(
                "/_live/doc",
                headers=origin_headers,
            ),
        ):
            pass
        assert unauth_http.value.status_code == 401

        with (
            pytest.raises(WebSocketDisconnect) as unauth_close,
            client.websocket_connect(
                "/_live/doc",
                headers=origin_headers,
                extensions={},
            ),
        ):
            pass
        assert unauth_close.value.code == 4401

        with (
            pytest.raises(WebSocketDenialError) as forbidden_http,
            client.websocket_connect(
                "/_live/doc",
                headers={"origin": "https://evil.example.test"},
            ),
        ):
            pass
        assert forbidden_http.value.status_code == 403

        with (
            pytest.raises(WebSocketDisconnect) as forbidden_close,
            client.websocket_connect(
                "/_live/doc",
                headers={"origin": "https://evil.example.test"},
                extensions={},
            ),
        ):
            pass
        assert forbidden_close.value.code == 4403

        ticket_for_outage_res = client.post("/_live/ticket", headers=auth_headers, json={"topic": "doc"})
        assert ticket_for_outage_res.status_code == 200
        outage_ticket = ticket_for_outage_res.json()["ticket"]
        epoch_state["unavailable"] = True

        with (
            pytest.raises(WebSocketDisconnect) as unavailable_close,
            client.websocket_connect(
                "/_live/doc",
                headers=origin_headers,
                subprotocols=("vertebra.livestate.v1", f"vertebra.ticket.{outage_ticket}"),
                extensions={},
            ),
        ):
            pass
        assert unavailable_close.value.code == 1013


@pytest.mark.anyio
@pytest.mark.parametrize("via_plugin", [False, True])
async def test_async_client_live_state_ticket_mount_websocket_end_to_end(via_plugin: bool) -> None:
    """Verify ``AsyncTestClient`` end-to-end ``LiveStateTicketMount`` handshake, sync frames, and denials."""
    app = _build_live_state_ws_app(via_plugin=via_plugin)
    auth_headers = {
        "origin": "https://app.example.test",
        "authorization": "Bearer test-token-placeholder",
    }
    origin_headers = {"origin": "https://app.example.test"}

    async with AsyncTestClient(app, base_url="https://api.example.test") as client:
        before_tasks = set(asyncio.all_tasks())
        ticket_res = await client.post("/_live/ticket", headers=auth_headers, json={"topic": "doc"})
        assert ticket_res.status_code == 200
        ticket = ticket_res.json()["ticket"]

        async with client.websocket_connect(
            "/_live/doc",
            headers=origin_headers,
            subprotocols=("vertebra.livestate.v1", f"vertebra.ticket.{ticket}"),
        ) as ws:
            assert ws.accepted_subprotocol == "vertebra.livestate.v1"
            await ws.send_bytes(StateDeltaFrame(opcode=StateOpcode.SYNC_REQUEST, state_id=0).encode())
            reply = StateDeltaFrame.decode(await ws.receive_bytes())
            assert reply.opcode == StateOpcode.SYNC_RESPONSE

        with pytest.raises(WebSocketDenialError) as unauth_http:
            async with client.websocket_connect("/_live/doc", headers=origin_headers):
                pass
        assert unauth_http.value.status_code == 401

        with pytest.raises(WebSocketDisconnect) as unauth_close:
            async with client.websocket_connect("/_live/doc", headers=origin_headers, extensions={}):
                pass
        assert unauth_close.value.code == 4401

        assert set(asyncio.all_tasks()) == before_tasks


def test_sync_client_nested_live_state_plugin_mount() -> None:
    """Verify a nested ``LiveStatePlugin`` mount binds tickets to the full ``/api/_live`` root, not ``/_live``."""
    mount = _build_live_state_mount()
    outer = Vertebra()
    outer.mount("/_live", mount)
    outer.mount("/api", Vertebra(plugins=[LiveStatePlugin(mount)]))
    auth_headers = {
        "origin": "https://app.example.test",
        "authorization": "Bearer test-token-placeholder",
    }
    origin_headers = {"origin": "https://app.example.test"}

    with SyncTestClient(outer, base_url="https://api.example.test") as client:
        ticket_res = client.post("/api/_live/ticket", headers=auth_headers, json={"topic": "doc"})
        assert ticket_res.status_code == 200
        ticket_subprotocols = ("vertebra.livestate.v1", f"vertebra.ticket.{ticket_res.json()['ticket']}")

        with client.websocket_connect("/api/_live/doc", headers=origin_headers, subprotocols=ticket_subprotocols) as ws:
            assert ws.accepted_subprotocol == "vertebra.livestate.v1"
            ws.send_bytes(StateDeltaFrame(opcode=StateOpcode.SYNC_REQUEST, state_id=0).encode())
            reply = StateDeltaFrame.decode(ws.receive_bytes())
            assert reply.opcode == StateOpcode.SYNC_RESPONSE

        with (
            pytest.raises(WebSocketDenialError) as reused,
            client.websocket_connect("/api/_live/doc", headers=origin_headers, subprotocols=ticket_subprotocols),
        ):
            pass
        assert reused.value.status_code == 401

        root_tickets = [
            client.post("/_live/ticket", headers=auth_headers, json={"topic": "doc"}).json()["ticket"] for _ in range(2)
        ]
        with (
            pytest.raises(WebSocketDenialError) as cross_mount,
            client.websocket_connect(
                "/api/_live/doc",
                headers=origin_headers,
                subprotocols=("vertebra.livestate.v1", f"vertebra.ticket.{root_tickets[0]}"),
            ),
        ):
            pass
        assert cross_mount.value.status_code == 401

        with client.websocket_connect(
            "/_live/doc",
            headers=origin_headers,
            subprotocols=("vertebra.livestate.v1", f"vertebra.ticket.{root_tickets[1]}"),
        ) as root_ws:
            assert root_ws.accepted_subprotocol == "vertebra.livestate.v1"


async def _asgi_sse_app(scope: dict[str, Any], receive: Any, send: Any) -> None:
    """ASGI app streaming two SSE events across two ``http.response.body`` messages."""
    if scope["type"] != "http":
        return
    await receive()
    await send(
        {
            "type": "http.response.start",
            "status": 200,
            "headers": [(b"content-type", b"text/event-stream")],
        }
    )
    await send({"type": "http.response.body", "body": b"event: tick\ndata: 1\n\n", "more_body": True})
    await send({"type": "http.response.body", "body": b"data: 2\n\n", "more_body": False})


def _build_mounted_sse_app() -> Vertebra:
    """Build a root app mounting an ASGI SSE app at ``/events`` and a nested ``Vertebra`` SSE app at ``/sub``."""

    @get("/tick")
    async def tick() -> tuple[int, list[tuple[str, str]], AsyncIterator[bytes]]:
        async def gen() -> AsyncIterator[bytes]:
            yield b"event: tick\ndata: 1\n\n"
            yield b"data: 2\n\n"

        return 200, [("content-type", "text/event-stream")], gen()

    app = Vertebra()
    app.mount("/events", _asgi_sse_app, protocol="asgi")
    app.mount("/sub", Vertebra(route_handlers=[tick]))
    return app


_MOUNTED_SSE_EVENTS = [{"event": "tick", "data": "1"}, {"event": "message", "data": "2"}]


def test_sync_client_mounted_sse_responses() -> None:
    """Verify ``iter_sse()`` reads every event from mounted ASGI and nested ``Vertebra`` SSE responses."""
    with SyncTestClient(_build_mounted_sse_app()) as client:
        for path in ("/events/stream", "/sub/tick"):
            res = client.get(path)
            assert res.status_code == 200
            assert res.headers["content-type"] == "text/event-stream"
            assert list(res.iter_sse()) == _MOUNTED_SSE_EVENTS


@pytest.mark.anyio
async def test_async_client_mounted_sse_responses() -> None:
    """Verify ``AsyncTestClient`` ``iter_sse()`` reads every event from mounted ASGI and nested ``Vertebra`` SSE."""
    async with AsyncTestClient(_build_mounted_sse_app()) as client:
        for path in ("/events/stream", "/sub/tick"):
            res = await client.get(path)
            assert res.status_code == 200
            assert res.headers["content-type"] == "text/event-stream"
            assert list(res.iter_sse()) == _MOUNTED_SSE_EVENTS


@pytest.mark.parametrize("prefix", ["/", "/api"])
def test_native_route_serves_http_while_covering_asgi_mount_serves_websocket(prefix: str) -> None:
    """Verify a native ``GET`` route wins over an ASGI mount for HTTP while the mount receives the WebSocket."""

    async def ws_path_app(scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] != "websocket":
            return
        await receive()
        await send({"type": "websocket.accept"})
        await send({"type": "websocket.send", "text": encode_json_bytes({"path": scope["path"]}).decode()})
        await receive()

    native_path = prefix.rstrip("/") + "/status"
    app = Vertebra()

    @app.get(native_path)
    def native_status() -> dict[str, str]:
        return {"served_by": "native"}

    app.mount(prefix, ws_path_app, protocol="asgi")

    with SyncTestClient(app) as client:
        res = client.get(native_path)
        assert res.status_code == 200
        assert res.json() == {"served_by": "native"}
        with client.websocket_connect(native_path) as ws:
            assert ws.receive_json() == {"path": "/status"}


def test_websocket_cookie_forwarding_and_unmatched_404() -> None:
    """Verify client cookie jar forwarding into ``scope['headers']`` and 404 denial on unmatched paths."""
    app = _build_echo_websocket_app()

    @app.get("/login")
    def login() -> Response:
        resp = Response(200, b"ok")
        resp.append_header("set-cookie", "jar_token=from-http; Path=/")
        return resp

    with SyncTestClient(app) as client:
        assert client.get("/login").status_code == 200
        with client.websocket_connect("/ws/session", cookies={"extra": "ws-only"}) as ws:
            ws.send_text("__scope__")
            cookie_header = ws.receive_json()["cookie"]
            assert "jar_token=from-http" in cookie_header
            assert "extra=ws-only" in cookie_header

        with pytest.raises(WebSocketDenialError) as missing, client.websocket_connect("/no-such-ws"):
            pass
        assert missing.value.status_code == 404
        assert missing.value.body == b"Not Found"


@pytest.mark.parametrize("stage", ["pre_accept", "post_accept"])
@pytest.mark.parametrize("raise_server_exceptions", [True, False])
def test_sync_client_websocket_server_exception_propagation(stage: str, raise_server_exceptions: bool) -> None:
    """Verify pre-accept and post-accept ASGI exceptions honor ``raise_server_exceptions``."""

    async def crashing_ws(scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] == "lifespan":
            return
        await receive()
        if stage == "pre_accept":
            msg = "ws pre-accept boom"
            raise RuntimeError(msg)
        await send({"type": "websocket.accept"})
        await receive()
        msg = "ws post-accept boom"
        raise RuntimeError(msg)

    app = Vertebra()
    app.mount("/boom", crashing_ws, protocol="asgi")

    with SyncTestClient(app, raise_server_exceptions=raise_server_exceptions) as client:
        if stage == "pre_accept":
            if raise_server_exceptions:
                with pytest.raises(RuntimeError, match="ws pre-accept boom"), client.websocket_connect("/boom/ws"):
                    pass
            else:
                with pytest.raises(WebSocketDisconnect) as exc_info, client.websocket_connect("/boom/ws"):
                    pass
                assert exc_info.value.code == 1011
                assert exc_info.value.reason == "Internal Server Error"
        else:
            with client.websocket_connect("/boom/ws") as ws:
                ws.send_text("trigger")
                if raise_server_exceptions:
                    with pytest.raises(RuntimeError, match="ws post-accept boom"):
                        ws.receive_text()
                else:
                    with pytest.raises(WebSocketDisconnect) as exc_info:
                        ws.receive_text()
                    assert exc_info.value.code == 1011
                    assert exc_info.value.reason == "Internal Server Error"


@pytest.mark.anyio
async def test_sync_client_websocket_connect_inside_running_loop_raises() -> None:
    """Verify calling ``SyncTestClient.websocket_connect`` inside an active event loop raises ``RuntimeError``."""
    app = _build_echo_websocket_app()
    client = SyncTestClient(app)
    with pytest.raises(RuntimeError, match="AsyncTestClient"), client.websocket_connect("/ws/chat"):
        pass


@pytest.mark.anyio
async def test_websocket_post_accept_server_close_sets_state_before_receive() -> None:
    """Verify post-accept server close updates close_code/closed and rejects send_* without calling receive_*."""
    server_closed = asyncio.Event()

    async def closing_ws(scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] == "lifespan":
            return
        await receive()
        await send({"type": "websocket.accept"})
        await send({"type": "websocket.close", "code": 4401, "reason": "session-revoked"})
        server_closed.set()

    app = Vertebra()
    app.mount("/ws", closing_ws, protocol="asgi")

    async with AsyncTestClient(app) as client, client.websocket_connect("/ws/room") as ws:
        await asyncio.wait_for(server_closed.wait(), timeout=1.0)
        assert ws.closed is True
        assert ws.close_code == 4401
        assert ws.close_reason == "session-revoked"
        with pytest.raises(WebSocketDisconnect) as exc_info:
            await ws.send_text("too-late")
        assert exc_info.value.code == 4401
        assert exc_info.value.reason == "session-revoked"

    assert ws.close_code == 4401
    assert ws.close_reason == "session-revoked"


def test_websocket_mount_resolution_blocks_fallback_past_longer_wsgi_mount() -> None:
    """Verify a longer WSGI mount denies WebSocket upgrades with 404 instead of falling through to shorter ASGI."""

    def wsgi_app(environ: dict[str, Any], start_response: Any) -> list[bytes]:
        del environ
        start_response("200 OK", [("Content-Type", "text/plain")])
        return [b"wsgi"]

    app = Vertebra()
    app.mount("/api", _make_asgi_echo_app("ws-api"), protocol="asgi")
    app.mount("/api/legacy", wsgi_app, protocol="wsgi")

    with SyncTestClient(app) as client:
        with pytest.raises(WebSocketDenialError) as exc_info, client.websocket_connect("/api/legacy/ws"):
            pass
        assert exc_info.value.status_code == 404


class _RsgiWebSocketEchoApp:
    """RSGI app answering HTTP with a label and echoing WebSocket frames.

    WebSocket paths: ``/deny`` closes before accepting with HTTP 401, ``/ignore`` returns
    without accepting, and every other path sends its scope as JSON, upper-cases text,
    echoes bytes, and closes with ``4001`` after ``"bye"``.
    """

    def __init__(self, label: str) -> None:
        self._label = label

    async def __rsgi__(self, scope: Any, protocol: Any) -> None:
        if scope.proto != "ws":
            protocol.response_str(200, [("content-type", "text/plain")], self._label)
            return
        if scope.path == "/deny":
            protocol.close(401)
            return
        if scope.path == "/ignore":
            return
        transport = await protocol.accept()
        scope_fields = {
            "label": self._label,
            "proto": scope.proto,
            "rsgi_version": scope.rsgi_version,
            "path": scope.path,
            "root_path": scope.root_path,
            "query_string": scope.query_string,
            "scheme": scope.scheme,
            "client": scope.client,
            "authority": scope.authority,
        }
        await transport.send_str(encode_json_bytes(scope_fields).decode())
        while True:
            message = await transport.receive()
            if message.kind == 0:
                return
            if message.kind == 1:
                await transport.send_bytes(message.data)
                continue
            if message.data == "bye":
                protocol.close(4001)
                return
            await transport.send_str(message.data.upper())


def _build_rsgi_websocket_app(layout: str) -> Vertebra:
    """Build an app serving ``_RsgiWebSocketEchoApp`` under ``layout``.

    Args:
        layout: ``"prefix"`` mounts at ``/rsgi``, ``"nested"`` at ``/outer`` + ``/rsgi``,
            ``"shadow"`` at ``/api/rsgi`` over an ASGI mount at ``/api``, and ``"root"`` at ``/``.

    Returns:
        The configured application.
    """
    app = Vertebra()
    if layout == "prefix":
        app.mount("/rsgi", _RsgiWebSocketEchoApp("rsgi"), protocol="rsgi")
    elif layout == "nested":
        inner = Vertebra()
        inner.mount("/rsgi", _RsgiWebSocketEchoApp("rsgi"), protocol="rsgi")
        app.mount("/outer", inner)
    elif layout == "shadow":
        app.mount("/api", _make_asgi_echo_app("ws-api"), protocol="asgi")
        app.mount("/api/rsgi", _RsgiWebSocketEchoApp("rsgi"), protocol="rsgi")
    else:
        app.mount("/", _RsgiWebSocketEchoApp("rsgi"), protocol="rsgi")
    return app


_RSGI_WS_LAYOUTS = [("prefix", "/rsgi"), ("nested", "/outer/rsgi"), ("shadow", "/api/rsgi"), ("root", "")]


@pytest.mark.parametrize(("layout", "root_path"), _RSGI_WS_LAYOUTS)
def test_sync_client_rsgi_mount_websocket(layout: str, root_path: str) -> None:
    """Verify ``websocket_connect`` reaches RSGI mounts with an RSGI ``ws`` scope, frame echo, and close codes."""
    app = _build_rsgi_websocket_app(layout)
    with SyncTestClient(app, base_url="https://api.example.test", client=("10.1.2.3", 4567)) as client:
        assert client.get(f"{root_path}/plain").text == "rsgi"
        with client.websocket_connect(f"{root_path}/room?x=1") as ws:
            assert ws.receive_json() == {
                "label": "rsgi",
                "proto": "ws",
                "rsgi_version": "1.6",
                "path": "/room",
                "root_path": root_path,
                "query_string": "x=1",
                "scheme": "wss",
                "client": "10.1.2.3:4567",
                "authority": "api.example.test",
            }
            ws.send_text("hello")
            assert ws.receive_text() == "HELLO"
            ws.send_bytes(b"\x00\x01")
            assert ws.receive_bytes() == b"\x00\x01"
            ws.send_text("bye")
            with pytest.raises(WebSocketDisconnect) as closed:
                ws.receive_text()
            assert closed.value.code == 4001

        with client.websocket_connect(f"{root_path}/room") as ws:
            ws.receive_json()
            ws.close()

        for denied_path, status in (("/deny", 401), ("/ignore", 403)):
            with pytest.raises(WebSocketDenialError) as denial, client.websocket_connect(f"{root_path}{denied_path}"):
                pass
            assert denial.value.status_code == status


@pytest.mark.anyio
@pytest.mark.parametrize(("layout", "root_path"), _RSGI_WS_LAYOUTS)
async def test_async_client_rsgi_mount_websocket(layout: str, root_path: str) -> None:
    """Verify ``AsyncTestClient.websocket_connect`` reaches RSGI mounts and preserves pre-accept rejection."""
    app = _build_rsgi_websocket_app(layout)
    async with AsyncTestClient(app) as client:
        async with client.websocket_connect(f"{root_path}/room") as ws:
            scope_fields = await ws.receive_json()
            assert (scope_fields["path"], scope_fields["root_path"], scope_fields["scheme"]) == (
                "/room",
                root_path,
                "ws",
            )
            await ws.send_text("hi")
            assert await ws.receive_text() == "HI"
        with pytest.raises(WebSocketDenialError) as denial:
            async with client.websocket_connect(f"{root_path}/deny"):
                pass
        assert denial.value.status_code == 401


@pytest.mark.parametrize("prefix", ["/", "/api"])
def test_native_route_serves_http_while_covering_rsgi_mount_serves_websocket(prefix: str) -> None:
    """Verify a native ``GET`` route wins over an RSGI mount for HTTP while the mount receives the WebSocket."""
    native_path = prefix.rstrip("/") + "/status"
    app = Vertebra()

    @app.get(native_path)
    def native_status() -> dict[str, str]:
        return {"served_by": "native"}

    app.mount(prefix, _RsgiWebSocketEchoApp("rsgi"), protocol="rsgi")

    with SyncTestClient(app) as client:
        res = client.get(native_path)
        assert res.json() == {"served_by": "native"}
        with client.websocket_connect(native_path) as ws:
            assert ws.receive_json()["path"] == "/status"


@pytest.mark.anyio
async def test_websocket_handshake_timeout_cancels_server_task() -> None:
    """Verify hung ASGI WebSocket handshakes time out with TimeoutError and cancel the server task cleanly."""
    cancelled = False

    async def hung_ws(scope: dict[str, Any], receive: Any, send: Any) -> None:
        nonlocal cancelled
        del send
        if scope["type"] == "lifespan":
            return
        await receive()
        try:
            await asyncio.sleep(60.0)
        except asyncio.CancelledError:
            cancelled = True
            raise

    app = Vertebra()
    app.mount("/hang", hung_ws, protocol="asgi")

    async with AsyncTestClient(app) as client:
        before_tasks = set(asyncio.all_tasks())
        with pytest.raises(TimeoutError):
            async with client.websocket_connect("/hang/ws", handshake_timeout=0.05):
                pass
        assert cancelled is True
        assert set(asyncio.all_tasks()) == before_tasks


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


def test_sync_client_dynamic_shell_spa_does_not_shadow_mounted_subapp(tmp_path: Path) -> None:
    """Verify SyncTestClient dispatches GET and POST on mounted sub-apps without dynamic-shell SPA shadowing."""
    app = _build_dynamic_shell_spa_with_mount_app(tmp_path)

    with SyncTestClient(app) as sync_client:
        get_resp = sync_client.get("/sub/x", headers={"Accept": "text/html"})
        assert get_resp.status_code == 200
        assert get_resp.json() == {"method": "GET", "source": "sub"}

        post_resp = sync_client.post("/sub/x")
        assert post_resp.status_code == 200
        assert post_resp.json() == {"method": "POST", "source": "sub"}

        spa_resp = sync_client.get("/dashboard", headers={"Accept": "text/html"})
        assert spa_resp.status_code == 200
        assert "main-12345678.js" in spa_resp.text

        unmounted_post = sync_client.post("/dashboard")
        assert unmounted_post.status_code == 405


@pytest.mark.anyio
async def test_async_client_dynamic_shell_spa_does_not_shadow_mounted_subapp(tmp_path: Path) -> None:
    """Verify AsyncTestClient dispatches GET and POST on mounted sub-apps without dynamic-shell SPA shadowing."""
    app = _build_dynamic_shell_spa_with_mount_app(tmp_path)

    async with AsyncTestClient(app) as async_client:
        async_get = await async_client.get("/sub/x", headers={"Accept": "text/html"})
        assert async_get.status_code == 200
        assert async_get.json() == {"method": "GET", "source": "sub"}

        async_post = await async_client.post("/sub/x")
        assert async_post.status_code == 200
        assert async_post.json() == {"method": "POST", "source": "sub"}

        spa_resp = await async_client.get("/dashboard", headers={"Accept": "text/html"})
        assert spa_resp.status_code == 200
        assert "main-12345678.js" in spa_resp.text

        unmounted_post = await async_client.post("/dashboard")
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


@pytest.mark.anyio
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
            protocol.response_bytes(
                200,
                [("content-type", "application/json")],
                encode_json_bytes({"root_path": scope.root_path, "path": scope.path}),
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
        assert rsgi_res.json() == {"root_path": "/rsgi/19", "path": "/status"}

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


@pytest.mark.anyio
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
def test_sync_client_encodes_multipart_files_and_form_data(
    files_factory: Callable[[], Any],
    data_arg: dict[str, Any] | None,
    expected_files: list[dict[str, Any]],
    expected_fields: dict[str, Any],
) -> None:
    """Verify SyncTestClient encodes RFC 7578 multipart payloads from ``files=`` and ``data=``."""
    from vertebra import UploadFile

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

    with SyncTestClient(app) as sync_client:
        res_sync = sync_client.post("/inspect-upload", data=data_arg, files=files_factory())
        assert res_sync.status_code == 200
        payload = res_sync.json()
        assert payload["ct"].startswith("multipart/form-data; boundary=")
        assert payload["files"] == expected_files
        assert payload["fields"] == expected_fields

        with pytest.raises(ValueError, match="Cannot combine 'files' with 'content' or 'json'"):
            sync_client.post("/upload-file", json={"a": 1}, files={"file": b"x"})


@pytest.mark.anyio
async def test_async_client_encodes_multipart_files_and_form_data() -> None:
    """Verify AsyncTestClient encodes RFC 7578 multipart payloads from ``files=`` and ``data=``."""

    @post("/inspect-upload")
    async def inspect_upload(request: Request) -> dict[str, Any]:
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
            else:
                fields_out[name] = value
        return {"files": files_out, "fields": fields_out, "ct": request.headers.get("content-type", "")}

    app = Vertebra(route_handlers=[inspect_upload])

    async with AsyncTestClient(app) as async_client:
        res_async = await async_client.post(
            "/inspect-upload",
            data={"author": "ada"},
            files={"doc": ("hello.txt", "hello-text", "text/plain")},
        )
        assert res_async.status_code == 200
        payload = res_async.json()
        assert payload["ct"].startswith("multipart/form-data; boundary=")
        assert payload["files"] == [
            {"name": "doc", "filename": "hello.txt", "content_type": "text/plain", "content": "hello-text"}
        ]
        assert payload["fields"] == {"author": "ada"}
