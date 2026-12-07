"""Unit tests for in-process ``vertebra.testing`` clients, router, and response wrapper."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Iterator
from decimal import Decimal
from typing import Any

import msgspec
import pytest

import vertebra
from vertebra import (
    Controller,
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
    options,
    patch,
    post,
    put,
    route,
)
from vertebra._vertebra import HttpStatusError, Request, Response
from vertebra.server._discovery import DiscoveryDocument
from vertebra.testing import (
    AsyncTestClient,
    TestClient,
    TestResponse,
    create_async_test_client,
    create_test_client,
)
from vertebra.utils.serializers import encode_msgpack_bytes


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
    with TestClient(app, headers={"x-client": "suite"}, cookies={"session": "s1"}) as client:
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
    """Verify sync and async guards enforce 401 and 403 rejections through ``TestClient``."""
    app = _build_guarded_app()
    with TestClient(app) as client:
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

    with TestClient(app) as client:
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

    with TestClient(app) as client:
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
    """Verify sync and async generator streaming and SSE parsing via ``TestClient``."""
    direct_notified: list[int] = []
    app = _build_streaming_app(direct_notified)

    with TestClient(app) as client:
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
    """Verify ``TestClient`` runs startup/requests/shutdown on one loop and works directly outside ``with``."""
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

    with TestClient(_make_app()) as client:
        assert lifecycle == ["startup"]
        res = client.get("/status")
        assert res.json() == {"ready": True}
    assert lifecycle == ["startup", "shutdown"]
    assert len(set(loop_ids)) == 1

    direct_client = TestClient(_make_app(), run_lifespan=False)
    assert direct_client.get("/sync-status").json() == {"ok": True}
    assert direct_client.get("/status").json() == {"ready": False}
    assert lifecycle == ["startup", "shutdown"]


@pytest.mark.anyio
async def test_async_client_lifespan_hooks_and_sync_guard_error() -> None:
    """Verify ``AsyncTestClient`` runs startup/shutdown hooks and ``TestClient`` rejects entering a running loop."""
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

    with pytest.raises(RuntimeError, match="AsyncTestClient"), TestClient(_make_app()):
        pass


def test_http_exception_raises_no_server_exception_in_strict_mode() -> None:
    """Verify ``HTTPException`` returns its status even when ``raise_server_exceptions=True``."""

    @get("/deny")
    def deny() -> str:
        raise HTTPException(status_code=403, detail="forbidden")

    @get("/explode")
    def explode() -> str:
        raise ValueError("kaboom")

    app = Vertebra(route_handlers=[deny, explode])
    with TestClient(app, raise_server_exceptions=True) as client:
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

    with TestClient(app, raise_server_exceptions=False) as client:
        for path in ("/bad-sync", "/bad-async", "/bad-awaitable"):
            res = client.get(path)
            assert res.status_code == 500
            assert res.headers["x-hook"] == "ran"

    assert seen_after == ["TypeError", "TypeError", "TypeError"]

    with TestClient(app, raise_server_exceptions=True) as strict_client:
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

    with TestClient(app, raise_server_exceptions=False) as lenient:
        sync_res = lenient.get("/broken-sync-stream")
        assert sync_res.status_code == 200
        assert sync_res.content == b"part-1"

        async_res = lenient.get("/broken-async-stream")
        assert async_res.status_code == 200
        assert async_res.content == b"part-1"

    with TestClient(app, raise_server_exceptions=True) as strict:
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
