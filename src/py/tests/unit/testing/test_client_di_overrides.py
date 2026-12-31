"""Unit tests for Vertebra TestClient DI overrides, guards, lifespan hooks, and exception handling."""

import asyncio
import sys
from collections.abc import AsyncIterator, Callable, Iterator
from decimal import Decimal
from types import ModuleType
from typing import Any, Literal

import pytest

from tests.unit.testing.test_client_http import (
    _CLIENT_MODES,
    GreeterService,
    ItemPayload,
    _make_asgi_echo_app,
    _UnifiedClient,
)
from vertebra import HTTPException, NamedDependency, Provider, State, Vertebra, get, post
from vertebra._vertebra import Request, Response
from vertebra.di import TypeDependency
from vertebra.framework.exceptions import NotAuthorizedException, PermissionDeniedException
from vertebra.framework.middleware import CORSConfig
from vertebra.framework.params import JSONBody
from vertebra.framework.problem_details import ProblemDetailsConfig, ProblemDetailsException, ProblemDetailsPlugin
from vertebra.testing import (
    AsyncTestClient,
    SyncTestClient,
)


class OverrideGreeterService(GreeterService):
    """Test double overriding ``GreeterService``."""

    def greet(self, name: str) -> str:
        """Return an overridden greeting."""
        return f"override:{name}"


class DomainFailure(Exception):
    """Custom domain exception mapped via ``exception_handlers``."""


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
            "app_id": Provider(provide_app_id, scope="app", sync_to_thread=False),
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
            "req_id": Provider(lambda: "req", scope="request", sync_to_thread=False),
        },
    )


_REUSED_DI_EVENTS = ["enter:app-1", "exit:app-1", "enter:app-2", "exit:app-2", "enter:app-3", "exit:app-3"]


@_CLIENT_MODES
@pytest.mark.parametrize("reuse", ["new_client", "reentered_client"])
async def test_client_reused_app_resolves_dependencies_in_every_lifespan(
    mode: Literal["sync", "async"],
    reuse: str,
) -> None:
    """Verify an app reused across sequential or re-entered client lifespans keeps resolving DI."""
    events: list[str] = []
    app = _build_reused_di_app(events)
    if mode == "sync":

        def _run_sync() -> None:
            client = SyncTestClient(app)
            for round_index in range(1, 4):
                active = client if reuse == "reentered_client" else SyncTestClient(app)
                with active:
                    res = active.get("/di")
                    assert res.status_code == 200
                    assert res.json() == {"app_res": f"app-{round_index}", "req_id": "req"}

        await asyncio.to_thread(_run_sync)
    else:
        aclient = AsyncTestClient(app)
        for round_index in range(1, 4):
            aactive = aclient if reuse == "reentered_client" else AsyncTestClient(app)
            async with aactive:
                res = await aactive.get("/di")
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


@_CLIENT_MODES
async def test_client_guards_allow_and_deny(mode: Literal["sync", "async"]) -> None:
    """Verify sync and async guards enforce 401 and 403 rejections across both test clients."""
    app = _build_guarded_app()
    async with _UnifiedClient(mode, app) as client:
        assert (await client.get("/sync-guarded")).status_code == 401
        assert (await client.get("/sync-guarded", headers={"x-token": "secret"})).json() == {"ok": True}
        assert (await client.get("/async-guarded")).status_code == 401
        assert (await client.get("/async-guarded", headers={"x-token": "secret"})).status_code == 403
        allowed = await client.get("/async-guarded", headers={"x-token": "secret", "x-role": "admin"})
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


@_CLIENT_MODES
@pytest.mark.parametrize("path", ["/bad-sync", "/bad-async", "/bad-awaitable"])
async def test_client_unserializable_response_policy_and_strict_mode(
    mode: Literal["sync", "async"],
    path: str,
) -> None:
    """Verify coercion failures route through exception hooks when lenient and raise ``TypeError`` when strict."""
    seen_after: list[str] = []
    app = _build_unserializable_app(seen_after)

    async with _UnifiedClient(mode, app, raise_server_exceptions=False) as client:
        res = await client.get(path)
        assert res.status_code == 500
        assert res.headers["x-hook"] == "ran"

    assert seen_after == ["TypeError"]

    async with _UnifiedClient(mode, app, raise_server_exceptions=True) as strict_client:
        with pytest.raises(TypeError):
            await strict_client.get(path)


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


@_CLIENT_MODES
async def test_client_mount_dispatch_with_active_middleware(mode: Literal["sync", "async"]) -> None:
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

    async with _UnifiedClient(mode, app) as client:
        res = await client.get(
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

        nested_res = await client.get(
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


@_CLIENT_MODES
@pytest.mark.parametrize("protocol", ["asgi", "wsgi", "rsgi"])
@pytest.mark.parametrize("with_middleware", [False, True])
async def test_client_mount_exception_handling(
    mode: Literal["sync", "async"],
    protocol: str,
    with_middleware: bool,
) -> None:
    """Verify ASGI, WSGI, and RSGI mount errors return 500 or re-raise per ``raise_server_exceptions``."""
    app = _build_failing_mount_app(protocol, with_middleware=with_middleware)

    async with _UnifiedClient(mode, app, raise_server_exceptions=False) as lenient:
        res = await lenient.get("/boom/fail")
        assert res.status_code == 500
        assert res.text == "Internal Server Error"
        if with_middleware:
            assert res.headers["x-mw"] == "seen"

    async with _UnifiedClient(mode, app, raise_server_exceptions=True) as strict:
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


@_CLIENT_MODES
@_NESTED_MOUNT_ERROR_CASES
async def test_client_answers_nested_mount_errors_like_top_level_mounts(
    mode: Literal["sync", "async"],
    protocol: str,
    with_handler: bool,
    with_middleware: bool,
) -> None:
    """A raising child of a mounted app answers a plain ``500`` and bypasses the mounted app's handlers."""
    root = _build_nested_failing_mount_root(protocol, with_handler=with_handler, with_middleware=with_middleware)

    async with _UnifiedClient(mode, root) as client:
        res = await client.get("/sub/boom/fail")

    assert (res.status_code, res.content, res.headers["content-type"]) == (500, b"Internal Server Error", "text/plain")

    async with _UnifiedClient(mode, root, raise_server_exceptions=True) as strict:
        with pytest.raises(ValueError, match=f"{protocol} mount exploded"):
            await strict.get("/sub/boom/fail")
