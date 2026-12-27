"""Tests for vertebra.server.dispatch.handlers compilation, argument resolution, DI, and guards."""

import base64
import gc
import sqlite3
import threading
import weakref
from collections.abc import AsyncIterator, Callable, Iterator, Sequence
from dataclasses import dataclass
from typing import Annotated, Any, cast

import msgspec
import pytest

from tests._support.http import JWT_SECRET, dispatch_collect, hs256_token, make_request
from vertebra._vertebra import RawJsonResponse, RawMsgPackResponse, Request, Response
from vertebra.di import (
    Dependency,
    DependencyKey,
    DIContext,
    DIRegistrationError,
    DIRegistry,
    MissingProviderError,
    Provider,
    TypeDependency,
)
from vertebra.framework.app import Vertebra
from vertebra.framework.exceptions import NotFoundException
from vertebra.framework.middleware import NextHandler
from vertebra.framework.params import (
    FromCookie,
    FromHeader,
    FromPath,
    FromQuery,
    HeaderParameter,
    JSONBody,
    MsgPackBody,
    ParamConflictError,
    ParamValidationError,
    QueryParameter,
    RequestBody,
    SkipValidation,
)
from vertebra.framework.queues.background import BackgroundResponse
from vertebra.framework.routing.response_cache import CACHE_FOREVER, ResponseCacheConfig, default_cache_key_builder
from vertebra.framework.routing.router import (
    Controller,
    ParamSpec,
    Router,
    _compile_path_extractor,
    get,
    handler_id,
    post,
)
from vertebra.framework.security import (
    JWTAuthGuard,
    Principal,
    RateLimitConfig,
    SecurityConfig,
    SecurityContext,
    SecurityPlugin,
    requires_role,
)
from vertebra.framework.stores import MemoryStore
from vertebra.server.dispatch.arguments import _ParamPlan
from vertebra.server.dispatch.batch import BatchDispatchPlan, partition_batch
from vertebra.server.dispatch.exceptions import ExceptionDispatchContext, _PreparedExceptionDispatch
from vertebra.server.dispatch.guards import _GuardArg, _GuardPlan
from vertebra.server.dispatch.handlers import (
    HandlerSpec,
    _CompiledHandlerPlan,
    _ResolvedHandlerContext,
    compile_handler_spec,
    compile_handler_table,
)
from vertebra.server.dispatch.websocket import WebSocketRouteMatch
from vertebra.server.offload import (
    AllowedHostsOffloadSpec,
    CompressionOffloadSpec,
    CorsOffloadSpec,
    JwksOffloadSpec,
    OffloadPlan,
    OpenApiOffloadSpec,
    ProxyHeadersOffloadSpec,
    RequestLoggingOffloadSpec,
    decode_ingress_jwt_claims,
)
from vertebra.server.protocols.asgi._websocket import WebSocketHandshakeResult
from vertebra.server.protocols.asgi.queues import AsgiResponse
from vertebra.server.realtime.sessions import RealtimeRequest, _Entry
from vertebra.server.responses import ResponseContentType, _AsyncErrorStub
from vertebra.server.routing.compiled import (
    CompiledHandlerPlan,
    CompiledRoute,
    CompiledRouteBase,
    QueryParamSpec,
    serialize_fastpath_special_result,
)
from vertebra.server.routing.paths import ExtractedRoute
from vertebra.testing import AsyncTestClient, SyncTestClient
from vertebra.utils.serializers import decode_json, encode_json_bytes, encode_msgpack_bytes


def test_handler_spec_invoker_no_params() -> None:
    def h() -> str:
        return "ok"

    spec = compile_handler_spec(h)
    assert spec.invoker(make_request()) == "ok"


@pytest.mark.parametrize(
    "bad_handler",
    [
        pytest.param(lambda body: body, id="unannotated_body"),
        pytest.param(lambda req: req, id="unannotated_req"),
    ],
)
def test_compile_handler_spec_rejects_unannotated_and_any(bad_handler: Callable[..., Any]) -> None:
    with pytest.raises(DIRegistrationError):
        compile_handler_spec(bad_handler)

    def bare_any(ctx: Any) -> None:
        pass

    with pytest.raises(DIRegistrationError):
        compile_handler_spec(bare_any)


def test_compile_handler_spec_identifies_params_and_async() -> None:
    def sync_no_args() -> None:
        pass

    def sync_with_args(request: Request) -> None:
        pass

    async def async_no_args() -> None:
        pass

    async def async_with_args(request: Request, body: RequestBody[bytes]) -> None:
        pass

    assert (compile_handler_spec(sync_no_args).has_params, compile_handler_spec(sync_no_args).is_async) == (
        False,
        False,
    )
    assert (compile_handler_spec(sync_with_args).has_params, compile_handler_spec(sync_with_args).is_async) == (
        True,
        False,
    )
    assert (compile_handler_spec(async_no_args).has_params, compile_handler_spec(async_no_args).is_async) == (
        False,
        True,
    )
    assert (compile_handler_spec(async_with_args).has_params, compile_handler_spec(async_with_args).is_async) == (
        True,
        True,
    )


class _OrderInput(msgspec.Struct, frozen=True, gc=False):
    """Typed request payload for native dispatch tests."""

    sku: str
    qty: int


class _OrderOutput(msgspec.Struct, frozen=True, gc=False):
    """Typed response payload for native dispatch tests."""

    order_id: int
    sku: str
    qty: int
    tenant: str
    source: str


class _TenantService:
    """Service resolved via hierarchical DI."""

    def __init__(self, prefix: str = "acme") -> None:
        self.prefix = prefix

    def format_tenant(self, raw_tenant: str) -> str:
        return f"{self.prefix}:{raw_tenant}"


def test_shared_root_handler_uses_each_apps_dependencies() -> None:
    """Compile all apps after registration so cross-app mutation affects observable dispatch."""

    @get("/")
    def home(service: Annotated[str, Dependency("service")] = "default") -> dict[str, str]:
        return {"service": service}

    apps = (
        Vertebra(route_handlers=[home], dependencies={"service": Provider.value("one", key="service")}),
        Vertebra(route_handlers=[home], dependencies={"service": Provider.value("two", key="service")}),
        Vertebra(route_handlers=[home]),
    )
    batch = [make_request(handler_id=handler_id("GET", "/"), path="/")]
    for app, expected in zip(apps, ("one", "two", "default"), strict=True):
        compiled = compile_handler_table(app._handlers)
        replies = dispatch_collect(partition_batch(batch, compiled, []))
        assert replies[0].status == 200
        assert decode_json(replies[0].body) == {"service": expected}


def test_route_dependency_does_not_mutate_root_app_registry() -> None:
    """A route-local DI provider does not leak into the root app DIRegistry and defaults fall back safely."""

    @get("/", dependencies={_TenantService: Provider.value(_TenantService())})
    def home(service: TypeDependency[_TenantService]) -> dict[str, str]:
        return {"prefix": service.prefix}

    @get("/other")
    def other(service: TypeDependency[_TenantService | None] = None) -> dict[str, str | None]:
        return {"prefix": service.prefix if service else None}

    @get("/missing")
    def missing(service: TypeDependency[_TenantService]) -> dict[str, str]:
        return {"prefix": service.prefix}

    app = Vertebra(route_handlers=[home, other])
    compiled = compile_handler_table(app._handlers)
    batch = [make_request(handler_id=handler_id("GET", path), path=path) for path in ("/", "/other")]
    replies = dispatch_collect(partition_batch(batch, compiled, []))
    assert [decode_json(reply.body) for reply in replies] == [{"prefix": "acme"}, {"prefix": None}]
    assert _TenantService not in app.dependency_registry.providers

    app_missing = Vertebra(route_handlers=[missing])
    with pytest.raises(MissingProviderError):
        compile_handler_table(app_missing._handlers)


def test_router_and_controller_bindings_preserve_guard_order_and_dispatch() -> None:
    """Ensure nested guards short-circuit and the effective controller callable keeps its signature."""
    guard_calls: list[str] = []

    def record_guard(layer: str) -> Callable[[Request], bool]:
        def guard(request: Request) -> bool:
            guard_calls.append(layer)
            return request.headers.get("x-deny") != layer

        return guard

    @get("/{item_id:int}", status_code=202)
    def item(item_id: int, service: Annotated[str, Dependency("service")]) -> dict[str, str | int]:
        return {"id": item_id, "service": service}

    class ItemController(Controller):
        path = "/items"
        guards = (record_guard("controller"),)

        def __init__(self, service: TypeDependency[_TenantService]) -> None:
            self.service = service

        @get("/{item_id:int}", guards=(record_guard("route"),))
        def details(self, item_id: int) -> dict[str, str | int]:
            guard_calls.append("handler")
            return {"id": item_id, "service": self.service.prefix}

    app = Vertebra(
        guards=(record_guard("app"),),
        route_handlers=[
            Router(
                "/outer",
                guards=(record_guard("outer"),),
                dependencies={_TenantService: Provider.value(_TenantService("outer"))},
                route_handlers=[
                    Router("/inner", guards=(record_guard("inner"),), route_handlers=[ItemController]),
                ],
            ),
            Router(
                "/first",
                dependencies={"service": Provider.value("first", key="service", scope="request")},
                route_handlers=[item],
            ),
            Router(
                "/second",
                dependencies={"service": Provider.value("second", key="service", scope="request")},
                route_handlers=[item],
            ),
        ],
    )
    compiled = compile_handler_table(app._handlers)
    template = "/outer/inner/items/{item_id:int}"
    request = make_request(handler_id=handler_id("GET", template), path="/outer/inner/items/42")
    replies = dispatch_collect(partition_batch([request], compiled, []))
    assert decode_json(replies[0].body) == {"id": 42, "service": "outer"}
    assert guard_calls == ["app", "outer", "inner", "controller", "route", "handler"]

    guard_calls.clear()
    denied_request = make_request(
        handler_id=handler_id("GET", template),
        path="/outer/inner/items/42",
        headers={"x-deny": "inner"},
    )
    replies = dispatch_collect(partition_batch([denied_request], compiled, []))
    assert replies[0].status == 403
    assert guard_calls == ["app", "outer", "inner"]

    batch = [
        make_request(handler_id=handler_id("GET", f"/{prefix}/{{item_id:int}}"), path=f"/{prefix}/7")
        for prefix in ("first", "second")
    ]
    replies = dispatch_collect(partition_batch(batch, compiled, []))
    assert [(reply.status, decode_json(reply.body)) for reply in replies] == [
        (202, {"id": 7, "service": "first"}),
        (202, {"id": 7, "service": "second"}),
    ]


def test_native_dispatch_typed_params_json_msgpack_di_guards_and_generator_teardown() -> None:
    """Verify native dispatch with typed path/query/header/cookie, Struct bodies, DI, generators, and guards."""
    cleanup_log: list[str] = []

    def provide_sync_tx() -> Iterator[str]:
        cleanup_log.append("tx_open")
        try:
            yield "sync-tx"
        finally:
            cleanup_log.append("tx_close")

    async def provide_async_audit(request: Request) -> AsyncIterator[str]:
        cleanup_log.append(f"audit_open:{request.path}")
        try:
            yield "async-audit"
        finally:
            cleanup_log.append(f"audit_close:{request.path}")

    def provide_principal(request: Request) -> Principal:
        role = request.headers.get("x-role") or "guest"
        return Principal(subject="u-1", roles=frozenset({role}))

    class OrderController(Controller):
        path = "/orders"
        dependencies = {_TenantService: Provider.value(_TenantService("ctrl"))}

        @post("/{order_id:int}", status_code=201)
        def create_order(
            self,
            order_id: int,
            payload: _OrderInput,
            tenant_svc: TypeDependency[_TenantService],
            tx: Annotated[str, Dependency("sync_tx")],
            source: FromQuery[str] = "web",
            x_tenant: Annotated[str, HeaderParameter("x-tenant")] = "default",
            session_id: FromCookie[str] = "anon",
        ) -> _OrderOutput:
            return _OrderOutput(
                order_id=order_id,
                sku=payload.sku,
                qty=payload.qty,
                tenant=f"{tenant_svc.format_tenant(x_tenant)}:{session_id}",
                source=f"{source}:{tx}",
            )

        @post("/msgpack/{order_id:int}")
        def create_order_msgpack(
            self,
            order_id: int,
            payload: MsgPackBody[_OrderInput],
            x_trace: FromHeader[str] = "none",
        ) -> dict[str, Any]:
            return {"id": order_id, "sku": payload.sku, "qty": payload.qty, "trace": x_trace}

        @get("/async-promoted/{order_id:int}")
        def sync_handler_with_async_dep(
            self,
            order_id: int,
            audit: Annotated[str, Dependency("async_audit")],
        ) -> dict[str, Any]:
            return {"id": order_id, "audit": audit}

        @get("/admin", guards=(requires_role("admin"),))
        def admin_only(self) -> dict[str, bool]:
            return {"admin": True}

    app = Vertebra(
        route_handlers=[OrderController],
        dependencies={
            "sync_tx": Provider(provide_sync_tx, scope="request"),
            "async_audit": Provider(provide_async_audit, scope="request"),
            "principal": Provider(provide_principal, scope="request", sync_to_thread=False),
        },
    )
    compiled = compile_handler_table(app._handlers)

    create_hid = next(hid for hid, info in app.handler_index.items() if info.path == "/orders/{order_id:int}")
    msgpack_hid = next(hid for hid, info in app.handler_index.items() if info.path == "/orders/msgpack/{order_id:int}")
    promoted_hid = next(
        hid for hid, info in app.handler_index.items() if info.path == "/orders/async-promoted/{order_id:int}"
    )
    admin_hid = next(hid for hid, info in app.handler_index.items() if info.path == "/orders/admin")

    assert compiled[create_hid].is_async is False
    assert compiled[create_hid].status_code == 201
    assert compiled[promoted_hid].is_async is True

    batch = [
        make_request(
            handler_id=create_hid,
            request_id=1,
            method="POST",
            path="/orders/42",
            query="source=mobile",
            headers={"x-tenant": "eu", "Cookie": "session_id=s-99; theme=dark"},
            body=encode_json_bytes(_OrderInput(sku="SKU-7", qty=3)),
        ),
        make_request(
            handler_id=msgpack_hid,
            request_id=2,
            method="POST",
            path="/orders/msgpack/77",
            headers={"x-trace": "tr-1"},
            body=encode_msgpack_bytes(_OrderInput(sku="MP-1", qty=5)),
        ),
        make_request(
            handler_id=promoted_hid,
            request_id=3,
            method="GET",
            path="/orders/async-promoted/15",
        ),
        make_request(
            handler_id=admin_hid,
            request_id=4,
            method="GET",
            path="/orders/admin",
            headers={"x-role": "guest"},
        ),
        make_request(
            handler_id=admin_hid,
            request_id=5,
            method="GET",
            path="/orders/admin",
            headers={"x-role": "admin"},
        ),
    ]

    plan = partition_batch(batch, compiled, [])
    assert len(plan.sync_native) == 4
    assert len(plan.async_native) == 1
    results = dispatch_collect(plan)
    by_id = {r.request_id: r for r in results}
    assert by_id[1].status == 201
    assert decode_json(by_id[1].body, type=_OrderOutput) == _OrderOutput(
        order_id=42,
        sku="SKU-7",
        qty=3,
        tenant="ctrl:eu:s-99",
        source="mobile:sync-tx",
    )
    assert by_id[2].status == 200
    assert decode_json(by_id[2].body) == {"id": 77, "sku": "MP-1", "qty": 5, "trace": "tr-1"}
    assert by_id[3].status == 200
    assert decode_json(by_id[3].body) == {"id": 15, "audit": "async-audit"}
    assert by_id[4].status == 403
    assert by_id[5].status == 200
    assert decode_json(by_id[5].body) == {"admin": True}
    assert cleanup_log == [
        "tx_open",
        "tx_close",
        "audit_open:/orders/async-promoted/15",
        "audit_close:/orders/async-promoted/15",
    ]


def test_dispatch_scalar_query_default_never_uses_implicit_di() -> None:
    """Bare scalar parameters bind as query parameters even when a DI provider has the same name."""

    @get("/search")
    def search(service: str) -> dict[str, str]:
        return {"service": service}

    app = Vertebra(
        route_handlers=[search],
        dependencies={"service": Provider.value("injected-secret", key="service")},
    )
    compiled = compile_handler_table(app._handlers)
    hid = handler_id("GET", "/search")
    batch = [
        make_request(handler_id=hid, request_id=1, path="/search", query="service=from-query"),
        make_request(handler_id=hid, request_id=2, path="/search"),
    ]
    replies = dispatch_collect(partition_batch(batch, compiled, []))
    assert replies[0].status == 200
    assert decode_json(replies[0].body) == {"service": "from-query"}
    assert replies[1].status == 400


def test_dispatch_shared_provider_and_handler_request_param_and_conflict() -> None:
    """Provider and handler share one validated RequestParams header value; conflicting types fail at compile time."""

    def provide_tenant_label(x_tenant: FromHeader[str]) -> str:
        return f"prov:{x_tenant}"

    @get("/tenant")
    def tenant_route(
        label: Annotated[str, Dependency("tenant_label")],
        tenant: Annotated[str, HeaderParameter("X-Tenant")],
    ) -> dict[str, str]:
        return {"label": label, "tenant": tenant}

    app = Vertebra(
        route_handlers=[tenant_route],
        dependencies={"tenant_label": Provider(provide_tenant_label, scope="request", sync_to_thread=False)},
    )
    compiled = compile_handler_table(app._handlers)
    hid = handler_id("GET", "/tenant")
    req = make_request(handler_id=hid, request_id=1, path="/tenant", headers={"X-Tenant": "acme"})
    replies = dispatch_collect(partition_batch([req], compiled, []))
    assert replies[0].status == 200
    assert decode_json(replies[0].body) == {"label": "prov:acme", "tenant": "acme"}

    @get("/tenant-conflict")
    def conflicting_route(
        label: Annotated[str, Dependency("tenant_label")],
        tenant: Annotated[int, HeaderParameter("X-Tenant")],
    ) -> dict[str, Any]:
        return {"label": label, "tenant": tenant}

    conflict_app = Vertebra(
        route_handlers=[conflicting_route],
        dependencies={"tenant_label": Provider(provide_tenant_label, scope="request", sync_to_thread=False)},
    )
    with pytest.raises(ParamConflictError):
        compile_handler_table(conflict_app._handlers)


def test_dispatch_guard_generator_teardown_on_deny_and_unauthenticated_seed() -> None:
    """Denying guard tears down request-scoped generator Principal; unauthenticated seed avoids DIScopeError."""
    teardown_events: list[str] = []

    def provide_principal_gen(request: Request) -> Iterator[Principal]:
        teardown_events.append("enter")
        try:
            role = request.headers.get("x-role") or "guest"
            yield Principal(subject="u-gen", roles=frozenset({role}))
        finally:
            teardown_events.append("exit")

    @get("/guarded", guards=(requires_role("admin"),))
    def guarded() -> dict[str, bool]:
        return {"ok": True}

    app = Vertebra(
        route_handlers=[guarded],
        dependencies={Principal: Provider(provide_principal_gen, scope="request")},
    )
    compiled = compile_handler_table(app._handlers)
    hid = handler_id("GET", "/guarded")
    denied_req = make_request(handler_id=hid, request_id=1, path="/guarded", headers={"x-role": "guest"})
    replies = dispatch_collect(partition_batch([denied_req], compiled, []))
    assert replies[0].status == 403
    assert teardown_events == ["enter", "exit"]

    observed_contexts: list[SecurityContext] = []

    def capture_security_context(sec_ctx: SecurityContext) -> bool:
        observed_contexts.append(sec_ctx)
        return True

    @get("/guarded-unauth", guards=(capture_security_context, requires_role("admin")))
    def guarded_unauth(tag: Annotated[str, Dependency("tag")]) -> dict[str, str]:
        return {"tag": tag}

    unauth_app = Vertebra(
        route_handlers=[guarded, guarded_unauth],
        dependencies={"tag": Provider.value("ok", key="tag", scope="request")},
    )
    unauth_compiled = compile_handler_table(unauth_app._handlers)
    unauth_di_req = make_request(
        handler_id=handler_id("GET", "/guarded-unauth"),
        request_id=2,
        path="/guarded-unauth",
    )
    unauth_req = make_request(handler_id=hid, request_id=3, path="/guarded")
    unauth_replies = dispatch_collect(partition_batch([unauth_di_req, unauth_req], unauth_compiled, []))
    assert observed_contexts == [SecurityContext(principal=None)]
    assert [reply.status for reply in unauth_replies] == [403, 403]


def test_dispatch_one_shot_struct_validation_and_400_on_constraint_failure() -> None:
    """One-shot RequestParams validates path, constrained query, header, cookie, and JSON body together."""

    @post("/items/{item_id:int}")
    def update_item(
        item_id: int,
        payload: JSONBody[_OrderInput],
        limit: Annotated[int, QueryParameter("limit", ge=1, le=50)] = 10,
        x_trace: FromHeader[str] = "none",
        session: FromCookie[str] = "anon",
    ) -> dict[str, Any]:
        return {
            "id": item_id,
            "sku": payload.sku,
            "qty": payload.qty,
            "limit": limit,
            "trace": x_trace,
            "session": session,
        }

    app = Vertebra(route_handlers=[update_item])
    compiled = compile_handler_table(app._handlers)
    hid = handler_id("POST", "/items/{item_id:int}")
    body = encode_json_bytes(_OrderInput(sku="K1", qty=2))
    batch = [
        make_request(
            handler_id=hid,
            request_id=1,
            method="POST",
            path="/items/9",
            query="limit=25",
            headers={"x-trace": "t-1", "Cookie": "session=s-7"},
            body=body,
        ),
        make_request(
            handler_id=hid,
            request_id=2,
            method="POST",
            path="/items/9",
            query="limit=99",
            headers={"x-trace": "t-1", "Cookie": "session=s-7"},
            body=body,
        ),
    ]
    replies = dispatch_collect(partition_batch(batch, compiled, []))
    assert replies[0].status == 200
    assert decode_json(replies[0].body) == {
        "id": 9,
        "sku": "K1",
        "qty": 2,
        "limit": 25,
        "trace": "t-1",
        "session": "s-7",
    }
    assert replies[1].status == 400


def test_dispatch_sync_fast_path_vs_provider_async_and_sync_to_thread_promotion() -> None:
    """Pure sync DI stays synchronous; async DI and sync_to_thread providers promote to async DI."""

    def provide_sync() -> str:
        return "sync-val"

    def provide_threaded() -> str:
        return "threaded-val"

    async def provide_async() -> str:
        return "async-val"

    @get("/sync-inline")
    def sync_inline_route(val: Annotated[str, Dependency("sync_dep")]) -> dict[str, str]:
        return {"val": val}

    @get("/sync", sync_to_thread=True)
    def sync_route(val: Annotated[str, Dependency("sync_dep")]) -> dict[str, str]:
        return {"val": val}

    @get("/threaded", sync_to_thread=True)
    def threaded_route(val: Annotated[str, Dependency("threaded_dep")]) -> dict[str, str]:
        return {"val": val}

    @get("/async", sync_to_thread=True)
    def async_route(val: Annotated[str, Dependency("async_dep")]) -> dict[str, str]:
        return {"val": val}

    app = Vertebra(
        route_handlers=[sync_inline_route, sync_route, threaded_route, async_route],
        dependencies={
            "sync_dep": Provider(provide_sync, scope="request", sync_to_thread=False),
            "threaded_dep": Provider(provide_threaded, scope="request", sync_to_thread=True),
            "async_dep": Provider(provide_async, scope="request"),
        },
    )
    compiled = compile_handler_table(app._handlers)
    sync_inline_hid = handler_id("GET", "/sync-inline")
    sync_hid = handler_id("GET", "/sync")
    threaded_hid = handler_id("GET", "/threaded")
    async_hid = handler_id("GET", "/async")

    assert compiled[sync_inline_hid].is_async is False
    assert compiled[sync_inline_hid].sync_to_thread is False
    assert compiled[sync_hid].is_async is False
    assert compiled[sync_hid].sync_to_thread is True
    assert compiled[threaded_hid].is_async is True
    assert compiled[threaded_hid].sync_to_thread is False
    assert compiled[async_hid].is_async is True
    assert compiled[async_hid].sync_to_thread is False

    batch = [
        make_request(handler_id=sync_inline_hid, request_id=1, path="/sync-inline"),
        make_request(handler_id=sync_hid, request_id=2, path="/sync"),
        make_request(handler_id=threaded_hid, request_id=3, path="/threaded"),
        make_request(handler_id=async_hid, request_id=4, path="/async"),
    ]
    plan = partition_batch(batch, compiled, [])
    assert len(plan.sync_native) == 1
    assert len(plan.sync_thread) == 1
    assert len(plan.async_native) == 2
    replies = dispatch_collect(plan)
    by_id = {r.request_id: r for r in replies}
    assert [decode_json(by_id[req_id].body) for req_id in (1, 2, 3, 4)] == [
        {"val": "sync-val"},
        {"val": "sync-val"},
        {"val": "threaded-val"},
        {"val": "async-val"},
    ]


class _PathParamsStubRequest:
    """Minimal request double for verifying zero-copy path_params identity reuse."""

    def __init__(self, path: str, path_params: dict[str, str]) -> None:
        self.path = path
        self.path_params = path_params


def _make_routed_request(
    *,
    handler_id: int = 1,
    request_id: int = 1,
    method: str = "GET",
    path: str = "/test",
    headers: dict[str, str] | None = None,
    query: str | None = None,
    path_params: dict[str, str] | None = None,
) -> Request:
    """Build a native Request carrying explicit path_params via Request.from_parts."""
    full_path = f"{path}?{query}" if query else path
    header_pairs = list(headers.items()) if headers else None
    return Request.from_parts(
        method,
        full_path,
        request_id=request_id,
        handler_id=handler_id,
        headers=header_pairs,
        path_params=path_params,
    )


def test_flat_invoker_positional_single_multi_and_sequence_query() -> None:
    """Compiled flat invokers execute single-param, multi-param, and sequence query handlers with exact errors."""

    @get("/single")
    def single(limit: FromQuery[int]) -> dict[str, int]:
        return {"limit": limit}

    @get("/items/{item_id:int}")
    def typed_multi(
        item_id: FromPath[int],
        q: FromQuery[str] = "all",
        x_tenant: FromHeader[str] = "public",
    ) -> dict[str, Any]:
        return {"item_id": item_id, "q": q, "tenant": x_tenant}

    @get("/raw/{item_id}")
    def untyped_int(item_id: FromPath[int]) -> dict[str, int]:
        return {"item_id": item_id}

    @get("/search")
    def search(tags: FromQuery[list[str]], page: FromQuery[int] = 1) -> dict[str, Any]:
        return {"tags": tags, "page": page}

    app = Vertebra(route_handlers=[single, typed_multi, untyped_int, search])
    compiled = compile_handler_table(app._handlers)

    single_hid = handler_id("GET", "/single")
    multi_hid = handler_id("GET", "/items/{item_id:int}")
    raw_hid = handler_id("GET", "/raw/{item_id}")
    search_hid = handler_id("GET", "/search")

    assert compiled[single_hid].invoker is not None
    assert compiled[multi_hid].invoker is not None
    assert compiled[raw_hid].invoker is not None
    assert compiled[search_hid].invoker is not None

    with pytest.raises(ParamValidationError):
        compiled[single_hid].invoker(make_request(handler_id=single_hid, path="/single", query="limit=bad"))

    with pytest.raises(NotFoundException):
        compiled[multi_hid].invoker(
            _make_routed_request(handler_id=multi_hid, path="/items/not-int", path_params={"item_id": "not-int"})
        )

    with pytest.raises(ParamValidationError):
        compiled[raw_hid].invoker(
            _make_routed_request(handler_id=raw_hid, path="/raw/not-int", path_params={"item_id": "not-int"})
        )

    with pytest.raises(ParamValidationError):
        compiled[search_hid].invoker(make_request(handler_id=search_hid, path="/search", query="tags=a&page=bad"))

    batch = [
        make_request(handler_id=single_hid, request_id=1, path="/single", query="limit=15"),
        _make_routed_request(
            handler_id=multi_hid,
            request_id=2,
            path="/items/7",
            query="q=open",
            headers={"X-Tenant": "acme"},
            path_params={"item_id": "7"},
        ),
        _make_routed_request(handler_id=raw_hid, request_id=3, path="/raw/42", path_params={"item_id": "42"}),
        make_request(
            handler_id=search_hid,
            request_id=4,
            path="/search",
            query="tags=py&tags=rs&page=2&page=3",
        ),
        _make_routed_request(handler_id=multi_hid, request_id=5, path="/items/bad", path_params={"item_id": "bad"}),
        _make_routed_request(handler_id=raw_hid, request_id=6, path="/raw/bad", path_params={"item_id": "bad"}),
    ]
    replies = {r.request_id: r for r in dispatch_collect(partition_batch(batch, compiled, []))}

    assert replies[1].status == 200
    assert decode_json(replies[1].body) == {"limit": 15}
    assert replies[2].status == 200
    assert decode_json(replies[2].body) == {"item_id": 7, "q": "open", "tenant": "acme"}
    assert replies[3].status == 200
    assert decode_json(replies[3].body) == {"item_id": 42}
    assert replies[4].status == 200
    assert decode_json(replies[4].body) == {"tags": ["py", "rs"], "page": 3}
    assert replies[5].status == 404
    assert replies[6].status == 400


def test_flat_invoker_zero_arg_handler_with_layer_parameters_and_fallbacks() -> None:
    """0-arg handlers with layer parameters and handlers mixing Request/Body/SkipValidation remain intact."""

    @get("/ping")
    def ping() -> dict[str, bool]:
        return {"ok": True}

    @post("/mixed")
    def mixed(
        request: Request,
        payload: JSONBody[_OrderInput],
        note: SkipValidation[FromQuery[str]] = "none",
    ) -> dict[str, Any]:
        return {"method": request.method, "sku": payload.sku, "qty": payload.qty, "note": note}

    router = Router(path="/api", route_handlers=[ping], parameters=[HeaderParameter("X-Api-Key", annotation=str)])
    app = Vertebra(route_handlers=[router, mixed])
    compiled = compile_handler_table(app._handlers)

    ping_hid = handler_id("GET", "/api/ping")
    mixed_hid = handler_id("POST", "/mixed")
    assert compiled[ping_hid].invoker is not None

    with pytest.raises(ParamValidationError):
        compiled[ping_hid].invoker(make_request(handler_id=ping_hid, path="/api/ping"))

    batch = [
        make_request(
            handler_id=ping_hid,
            request_id=1,
            path="/api/ping",
            headers={"X-Api-Key": "test-token-placeholder"},
        ),
        make_request(handler_id=ping_hid, request_id=2, path="/api/ping"),
        make_request(
            handler_id=mixed_hid,
            request_id=3,
            method="POST",
            path="/mixed",
            query="note=hello",
            body=encode_json_bytes({"sku": "ABC", "qty": 3}),
        ),
    ]
    replies = {r.request_id: r for r in dispatch_collect(partition_batch(batch, compiled, []))}

    assert replies[1].status == 200
    assert decode_json(replies[1].body) == {"ok": True}
    assert replies[2].status == 400
    assert replies[3].status == 200
    assert decode_json(replies[3].body) == {"method": "POST", "sku": "ABC", "qty": 3, "note": "hello"}


@pytest.mark.parametrize(
    ("segments", "path", "populated_params", "expected_from_path"),
    [
        (
            ("items", ParamSpec(name="item_id", param_type="str")),
            "/items/from-path",
            {"item_id": "from-router"},
            {"item_id": "from-path"},
        ),
        (
            ("orgs", ParamSpec(name="org_id", param_type="str"), "items", ParamSpec(name="item_id", param_type="str")),
            "/orgs/acme/items/99",
            {"org_id": "router-org", "item_id": "router-item"},
            {"org_id": "acme", "item_id": "99"},
        ),
    ],
    ids=["single_untyped_segment", "multi_untyped_segments"],
)
def test_compile_path_extractor_untyped_reuses_path_params_and_falls_back(
    segments: tuple[str | ParamSpec, ...],
    path: str,
    populated_params: dict[str, str],
    expected_from_path: dict[str, str],
) -> None:
    """Untyped path templates return request.path_params directly when complete and fall back to request.path."""
    extractor = _compile_path_extractor(segments)

    stub = _PathParamsStubRequest(path="/unrelated", path_params=dict(populated_params))
    reused = extractor(cast("Request", stub))
    assert reused is stub.path_params

    populated_req = _make_routed_request(path="/unrelated", path_params=populated_params)
    assert extractor(populated_req) == populated_params

    synthetic_req = make_request(path=path)
    assert extractor(synthetic_req) == expected_from_path

    if len(populated_params) > 1:
        partial_req = _make_routed_request(path=path, path_params={"org_id": "only-one"})
        assert extractor(partial_req) == expected_from_path

    bad_req = make_request(path="/wrong/prefix")
    with pytest.raises(NotFoundException):
        extractor(bad_req)


class _CycleCarrier:
    """Weakref-capable callable used to form reference cycles through compiled server structs."""

    def __init__(self) -> None:
        self.target: Any = None

    def __call__(self, *_args: Any, **_kwargs: Any) -> Any:
        return self.target


class _FastpathTupleStruct(msgspec.Struct, frozen=True):
    """Struct exposing ``to_fastpath_tuple`` for fastpath special-result dispatch tests."""

    payload: bytes

    def to_fastpath_tuple(self) -> tuple[int, list[tuple[bytes, bytes]], bytes]:
        return (201, [(b"content-type", b"text/plain")], self.payload)


class _PlainStruct(msgspec.Struct, frozen=True):
    """Plain struct without ``to_fastpath_tuple``."""

    value: str


@pytest.mark.parametrize(
    ("struct_cls", "expected_gc"),
    [
        pytest.param(_ParamPlan, True, id="param_plan"),
        pytest.param(AsgiResponse, True, id="asgi_response"),
        pytest.param(WebSocketHandshakeResult, True, id="websocket_handshake_result"),
        pytest.param(BatchDispatchPlan, True, id="batch_dispatch_plan"),
        pytest.param(ExceptionDispatchContext, True, id="exception_dispatch_context"),
        pytest.param(_PreparedExceptionDispatch, True, id="prepared_exception_dispatch"),
        pytest.param(CompiledRouteBase, True, id="compiled_route_base"),
        pytest.param(CompiledRoute, True, id="compiled_route"),
        pytest.param(QueryParamSpec, True, id="query_param_spec"),
        pytest.param(CompiledHandlerPlan, True, id="compiled_handler_plan"),
        pytest.param(_GuardArg, True, id="guard_arg"),
        pytest.param(_GuardPlan, True, id="guard_plan"),
        pytest.param(HandlerSpec, True, id="handler_spec"),
        pytest.param(_ResolvedHandlerContext, True, id="resolved_handler_context"),
        pytest.param(_CompiledHandlerPlan, True, id="compiled_handler_plan_internal"),
        pytest.param(OffloadPlan, True, id="offload_plan"),
        pytest.param(RealtimeRequest, True, id="realtime_request"),
        pytest.param(_Entry, True, id="realtime_entry"),
        pytest.param(ResponseContentType, True, id="response_content_type"),
        pytest.param(ExtractedRoute, True, id="extracted_route"),
        pytest.param(WebSocketRouteMatch, True, id="websocket_route_match"),
        pytest.param(CompressionOffloadSpec, False, id="compression_offload_spec_acyclic"),
        pytest.param(CorsOffloadSpec, False, id="cors_offload_spec_acyclic"),
        pytest.param(OpenApiOffloadSpec, False, id="openapi_offload_spec_acyclic"),
        pytest.param(ProxyHeadersOffloadSpec, False, id="proxy_headers_offload_spec_acyclic"),
        pytest.param(AllowedHostsOffloadSpec, False, id="allowed_hosts_offload_spec_acyclic"),
        pytest.param(RequestLoggingOffloadSpec, False, id="request_logging_offload_spec_acyclic"),
        pytest.param(_AsyncErrorStub, False, id="async_error_stub_acyclic"),
    ],
)
def test_server_struct_gc_configuration(struct_cls: type[msgspec.Struct], expected_gc: bool) -> None:
    """Cyclic-capable server structs enable cyclic GC while verified acyclic structs keep gc=False."""
    assert struct_cls.__struct_config__.gc is expected_gc


@pytest.mark.parametrize(
    "factory",
    [
        pytest.param(
            lambda carrier: CompiledHandlerPlan(
                fn=carrier,
                is_async=False,
                status_code=200,
                media_type="application/json",
                path_param_names=(),
                query_params=(),
                body_param=None,
                body_type=Any,
                json_headers=(),
                text_headers=(),
                raw_bytes_headers=(),
            ),
            id="compiled_handler_plan_cycle",
        ),
        pytest.param(
            lambda carrier: HandlerSpec(
                has_params=False,
                is_async=False,
                param_names=(),
                invoker=carrier,
            ),
            id="handler_spec_cycle",
        ),
    ],
)
def test_server_struct_reference_cycle_is_collected(factory: Callable[[_CycleCarrier], Any]) -> None:
    """Reference cycles passing through CompiledHandlerPlan or HandlerSpec are collected by gc.collect()."""
    carrier = _CycleCarrier()
    holder = factory(carrier)
    carrier.target = holder
    ref = weakref.ref(carrier)
    del holder
    del carrier
    gc.collect()
    assert ref() is None


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        pytest.param(
            _FastpathTupleStruct(payload=b"ok"),
            (201, [(b"content-type", b"text/plain")], b"ok"),
            id="struct_with_fastpath_tuple",
        ),
        pytest.param(_PlainStruct(value="plain"), None, id="plain_struct"),
        pytest.param({"value": "plain"}, None, id="dict_non_struct"),
        pytest.param(None, None, id="none"),
    ],
)
def test_serialize_fastpath_special_result_uses_is_struct(
    value: Any,
    expected: tuple[int, list[tuple[bytes, bytes]], bytes] | None,
) -> None:
    """serialize_fastpath_special_result identifies fastpath structs via msgspec.inspect.is_struct."""
    assert serialize_fastpath_special_result(value) == expected


class _SessionProbe:
    """Expose request teardown results without opening a database connection."""

    def __init__(self, *, enabled: bool = True) -> None:
        self.enabled = enabled
        self.observed: list[tuple[int | None, BaseException | None]] = []

    def route_requires_session_teardown(
        self, registry: DIRegistry | None, direct_keys: Sequence[DependencyKey], *, has_di_context: bool = False
    ) -> bool:
        return self.enabled and (has_di_context or "session" in direct_keys)

    def session(self, ctx: DIContext) -> str:
        ctx.add_teardown(self.record)
        return ctx.scope

    def record(self, ctx: DIContext, exc: BaseException | None) -> None:
        self.observed.append((ctx.response_status, exc))


class _StatusPayload(msgspec.Struct, frozen=True, gc=False):
    status: int


@dataclass(frozen=True)
class _StatusCodePayload:
    status_code: int


@pytest.mark.parametrize("is_async", [False, True])
@pytest.mark.parametrize(
    ("result", "expected"),
    [
        ({"ok": True}, 201),
        (_StatusPayload(status=500), 201),
        (_StatusCodePayload(status_code=404), 201),
        (Response(status=400, body=b"bad"), 400),
        (BackgroundResponse(content=Response(status=400), background=()), 400),
        ((409, [], b"conflict"), 409),
        (RawJsonResponse(b"{}"), 201),
        (RawMsgPackResponse(b"\x80", status=202), 202),
    ],
)
def test_flagged_route_records_response_status_before_request_scope_exit(
    is_async: bool, result: Any, expected: int
) -> None:
    """Teardown sees the status sent to the client, including route defaults."""
    probe = _SessionProbe()

    def sync_handler(session: Annotated[str, Dependency("session")]) -> Any:
        return result

    async def async_handler(session: Annotated[str, Dependency("session")]) -> Any:
        return result

    handler = get("/", status_code=201)(async_handler if is_async else sync_handler)
    app = Vertebra(
        route_handlers=[handler],
        state={"sqlspec_plugin": probe},
        dependencies={"session": Provider(probe.session, scope="request", sync_to_thread=False)},
    )
    compiled = compile_handler_table(app._handlers)
    hid = handler_id("GET", "/")
    (response,) = dispatch_collect(partition_batch([make_request(handler_id=hid)], compiled, []))
    assert response.status == expected
    assert probe.observed == [(expected, None)]


@pytest.mark.parametrize("is_async", [False, True])
@pytest.mark.parametrize("guarded", [False, True])
@pytest.mark.parametrize("scope", ["request", "handler"])
def test_scoped_route_records_response_status_for_dynamic_session(is_async: bool, guarded: bool, scope: str) -> None:
    """A handler solving a session dynamically needs status even across nested scopes."""
    probe = _SessionProbe()

    def service() -> str:
        return scope

    def guard() -> bool:
        return True

    def sync_handler(ctx: DIContext, value: Annotated[str, Dependency("service")], count: FromQuery[int] = 1) -> str:
        session = ctx.solve_sync("session")
        assert isinstance(session, str)
        assert value == scope
        return session * count

    async def async_handler(
        ctx: DIContext, value: Annotated[str, Dependency("service")], count: FromQuery[int] = 1
    ) -> str:
        session = ctx.solve_sync("session")
        assert isinstance(session, str)
        assert value == scope
        return session * count

    handler = get("/", guards=(guard,) if guarded else (), status_code=202)(async_handler if is_async else sync_handler)
    app = Vertebra(
        route_handlers=[handler],
        state={"sqlspec_plugin": probe},
        dependencies={
            "service": Provider(service, scope=scope, sync_to_thread=False),
            "session": Provider(probe.session, scope="request", sync_to_thread=False),
        },
    )
    compiled = compile_handler_table(app._handlers)
    req = make_request(handler_id=handler_id("GET", "/"), query="count=2")
    (response,) = dispatch_collect(partition_batch([req], compiled, []))
    assert (response.status, response.body) == (202, b"requestrequest")
    assert probe.observed == [(202, None)]


@pytest.mark.parametrize("direct", [True, False])
@pytest.mark.parametrize("mode", ["ok", "disabled", "denied", "error"])
def test_context_aware_guard_owns_a_live_request_scope(direct: bool, mode: str) -> None:
    """A guard may be the only consumer of a session, before a rejection or handler error."""
    probe = _SessionProbe(enabled=mode != "disabled")
    called = False

    def context_guard(ctx: DIContext) -> bool:
        return ctx.solve_sync("session") == "request" and mode != "denied"

    def dependent_guard(session: Annotated[str, Dependency("session")]) -> bool:
        return session == "request" and mode != "denied"

    @get("/", guards=(context_guard if direct else dependent_guard,), status_code=202)
    def handler() -> str:
        nonlocal called
        called = True
        if mode == "error":
            raise NotFoundException
        return "ok"

    app = Vertebra(
        route_handlers=[handler],
        state={"sqlspec_plugin": probe},
        dependencies={"session": Provider(probe.session, scope="request", sync_to_thread=False)},
    )
    compiled = compile_handler_table(app._handlers)
    req = make_request(handler_id=handler_id("GET", "/"))
    (response,) = dispatch_collect(partition_batch([req], compiled, []))
    assert called is (mode != "denied")
    assert response.status == {"denied": 403, "error": 404}.get(mode, 202)
    ((observed, error),) = probe.observed
    assert observed == (202 if mode == "ok" else None)
    assert (error is not None) is (mode in {"denied", "error"})


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
def test_uncached_route_keeps_unwrapped_handler_spec_invoker(is_async: bool) -> None:
    """Uncached routes (cache=False) compile identically without any cache wrapper or store allocation."""

    def sync_plain(name: FromQuery[str] = "world") -> dict[str, str]:
        return {"hello": name}

    async def async_plain(name: FromQuery[str] = "world") -> dict[str, str]:
        return {"hello": name}

    app = Vertebra()
    decorator = app.get("/uncached", cache=False)
    registered_handler = decorator(async_plain if is_async else sync_plain)
    uncached_spec = compile_handler_spec(app._handlers[handler_id("GET", "/uncached")])
    bare_fn = async_plain if is_async else sync_plain
    bare_spec = compile_handler_spec(bare_fn)

    assert "response_cache" not in app.stores
    assert not hasattr(registered_handler, "__vertebra_response_cache__")
    assert uncached_spec.invoker.__name__ == bare_spec.invoker.__name__
    assert uncached_spec.is_async is is_async

    cached_app = Vertebra()
    cached_app.get("/cached", cache=True)(async_plain if is_async else sync_plain)
    cached_spec = compile_handler_spec(cached_app._handlers[handler_id("GET", "/cached")])
    expected_name = "_invoke_cached_async" if is_async else "_invoke_cached_sync"
    assert cached_spec.invoker.__name__ == expected_name
    assert cached_spec.is_async is is_async


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize(
    ("cache_setting", "use_custom_builder"),
    [
        (True, False),
        (30, False),
        (CACHE_FOREVER, False),
        ("callable", False),
        (True, True),
    ],
    ids=["default-bool", "int-30", "forever", "callable-ttl", "custom-key-builder"],
)
def test_compiled_response_cache_hits_and_ttl_via_sync_test_client(
    is_async: bool,
    cache_setting: Any,
    use_custom_builder: bool,
) -> None:
    """SyncTestClient caches sync and async routes in app.stores and skips re-invocation on hits."""
    calls = 0

    def ttl_for_request(_request: Any) -> int:
        return 15

    def custom_key(request: Any) -> str:
        return f"custom:{request.method}:{request.path}"

    effective_cache: Any = ttl_for_request if cache_setting == "callable" else cache_setting
    key_builder = custom_key if use_custom_builder else None

    def sync_handler() -> dict[str, Any]:
        nonlocal calls
        calls += 1
        return {"count": calls}

    async def async_handler() -> dict[str, Any]:
        nonlocal calls
        calls += 1
        return {"count": calls}

    app = Vertebra(response_cache_config=ResponseCacheConfig(default_expiration=45))
    app.get("/items", cache=effective_cache, cache_key_builder=key_builder)(async_handler if is_async else sync_handler)

    with SyncTestClient(app) as client:
        first = client.get("/items")
        second = client.get("/items")

    assert first.status_code == 200
    assert second.status_code == 200
    assert first.json() == {"count": 1}
    assert second.json() == {"count": 1}
    assert calls == 1

    store = app.stores["response_cache"]
    entries = list(store._entries.items())
    assert len(entries) == 1
    raw_key, (_payload, expires_at) = entries[0]
    stored_key = raw_key.removeprefix("vertebra:")
    if use_custom_builder:
        assert stored_key == "custom:GET:/items"
    else:
        assert stored_key.startswith("v2:")
    if cache_setting == CACHE_FOREVER:
        assert expires_at is None
    else:
        assert expires_at is not None


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize(
    ("cache_setting", "use_custom_builder"),
    [
        (True, False),
        (30, False),
        (CACHE_FOREVER, False),
        ("callable", False),
        (True, True),
    ],
    ids=["default-bool", "int-30", "forever", "callable-ttl", "custom-key-builder"],
)
async def test_compiled_response_cache_hits_and_ttl_via_async_test_client(
    is_async: bool,
    cache_setting: Any,
    use_custom_builder: bool,
) -> None:
    """AsyncTestClient caches sync and async routes in app.stores and honors TTL policies."""
    calls = 0

    def ttl_for_request(_request: Any) -> int:
        return 15

    def custom_key(request: Any) -> str:
        return f"custom:{request.method}:{request.path}"

    effective_cache: Any = ttl_for_request if cache_setting == "callable" else cache_setting
    key_builder = custom_key if use_custom_builder else None

    def sync_handler() -> dict[str, Any]:
        nonlocal calls
        calls += 1
        return {"count": calls}

    async def async_handler() -> dict[str, Any]:
        nonlocal calls
        calls += 1
        return {"count": calls}

    app = Vertebra(response_cache_config=ResponseCacheConfig(default_expiration=45))
    app.get("/items", cache=effective_cache, cache_key_builder=key_builder)(async_handler if is_async else sync_handler)

    async with AsyncTestClient(app) as client:
        first = await client.get("/items")
        second = await client.get("/items")

    assert first.status_code == 200
    assert second.status_code == 200
    assert first.json() == {"count": 1}
    assert second.json() == {"count": 1}
    assert calls == 1

    store = app.stores["response_cache"]
    keys = list(store._entries.keys())
    assert len(keys) == 1
    stored_key = keys[0].removeprefix("vertebra:")
    if use_custom_builder:
        assert stored_key == "custom:GET:/items"
    else:
        assert stored_key.startswith("v2:")
    ttl_remaining = await store.expires_in(stored_key)
    if cache_setting == CACHE_FOREVER:
        assert ttl_remaining is None
    else:
        assert ttl_remaining is not None and ttl_remaining > 0


def test_compiled_response_cache_key_isolation_and_query_canonicalization() -> None:
    """Distinct hosts, schemes, and paths do not collide, while reordered queries share a cache entry."""
    calls = 0

    app = Vertebra()

    @app.get("/a/b", cache=True)
    def path_a_b(c: FromQuery[str] = "") -> dict[str, Any]:
        nonlocal calls
        calls += 1
        return {"route": "a/b", "c": c, "call": calls}

    @app.get("/a", cache=True)
    def path_a(
        request: Request,
        b: FromQuery[str] = "",
        a: FromQuery[str] = "",
    ) -> dict[str, Any]:
        nonlocal calls
        calls += 1
        return {
            "route": "a",
            "a": a,
            "b": b,
            "host": request.headers.get("host"),
            "scheme": request.scheme,
            "call": calls,
        }

    with SyncTestClient(app, base_url="http://alpha.example") as alpha_http:
        r1 = alpha_http.get("/a?b=2&a=1")
        r2 = alpha_http.get("/a?a=1&b=2")
        assert r1.json()["call"] == 1
        assert r2.json()["call"] == 1

        r_host = alpha_http.get("/a?a=1&b=2", headers={"Host": "beta.example"})
        assert r_host.json()["call"] == 2
        assert r_host.json()["host"] == "beta.example"

        r_ab = alpha_http.get("/a/b?c=1")
        assert r_ab.json()["call"] == 3
        r_a_delim = alpha_http.get("/a?b=c=1")
        assert r_a_delim.json()["call"] == 4

    with SyncTestClient(app, base_url="https://alpha.example") as alpha_https:
        r_https = alpha_https.get("/a?a=1&b=2")
        assert r_https.json()["call"] == 5
        assert r_https.json()["scheme"] == "https"


class StreamingResponse:
    """Minimal StreamingResponse stand-in exposing status_code and body_iterator."""

    def __init__(self, body_iterator: Any, *, status_code: int = 200) -> None:
        self.status_code = status_code
        self.headers: list[tuple[str, str]] = [("content-type", "text/plain")]
        self.body_iterator = body_iterator


class EventStream:
    """Minimal EventStream stand-in exposing status and stream."""

    def __init__(self, stream: Any, *, status: int = 200) -> None:
        self.status = status
        self.headers: list[tuple[str, str]] = [("content-type", "text/event-stream")]
        self.stream = stream


class FileResponse:
    """Minimal FileResponse stand-in verifying no caching or attribute buffering occurs."""

    def __init__(self, path: str, *, status_code: int = 200) -> None:
        self.path = path
        self.status_code = status_code


@pytest.mark.parametrize(
    "case",
    [
        "set-cookie-mixed-case",
        "set-cookie-multiple",
        "status-400",
        "status-503",
        "exception",
        "sync-generator",
        "async-generator",
        "streaming-response",
        "event-stream",
        "zero-ttl",
    ],
)
async def test_compiled_response_cache_skips_uncacheable_responses(case: str) -> None:
    """Responses with Set-Cookie, errors, streams, or zero TTL bypass caching cleanly."""
    calls = 0

    def build_sync_result() -> Any:
        nonlocal calls
        calls += 1
        if case == "set-cookie-mixed-case":
            return Response(
                status=200, body=f"c-{calls}".encode(), headers=[("Set-Cookie", "sid=test-token-placeholder")]
            )
        if case == "set-cookie-multiple":
            return Response(
                status=200,
                body=f"c-{calls}".encode(),
                headers=[("SET-COOKIE", "a=1"), ("set-cookie", "b=2")],
            )
        if case == "status-400":
            return Response(status=400, body=f"err-{calls}".encode())
        if case == "status-503":
            return Response(status=503, body=f"err-{calls}".encode())
        if case == "exception":
            raise NotFoundException(detail=f"missing-{calls}")
        if case == "sync-generator":

            def gen() -> Iterator[bytes]:
                yield f"chunk-{calls}".encode()

            return gen()
        if case == "streaming-response":

            def stream_gen() -> Iterator[bytes]:
                yield f"stream-{calls}".encode()

            return StreamingResponse(stream_gen())
        if case == "event-stream":

            async def sse_gen() -> AsyncIterator[bytes]:
                yield f"data: {calls}\n\n".encode()

            return EventStream(sse_gen())
        return {"call": calls}

    async def async_gen_handler() -> AsyncIterator[bytes]:
        nonlocal calls
        calls += 1
        yield f"async-{calls}".encode()

    app = Vertebra()
    ttl_setting: Any = 0 if case == "zero-ttl" else True
    if case == "async-generator":
        app.get("/target", cache=ttl_setting)(async_gen_handler)
    else:
        app.get("/target", cache=ttl_setting)(build_sync_result)

    async with AsyncTestClient(app) as client:
        first = await client.get("/target")
        second = await client.get("/target")

    assert calls == 2
    assert app.stores["response_cache"]._entries == {}
    if case in {"set-cookie-mixed-case", "set-cookie-multiple"}:
        assert first.status_code == 200
        assert first.text == "c-1"
        assert second.text == "c-2"
    elif case == "status-400":
        assert (first.status_code, second.status_code) == (400, 400)
        assert (first.text, second.text) == ("err-1", "err-2")
    elif case == "status-503":
        assert (first.status_code, second.status_code) == (503, 503)
    elif case == "exception":
        assert (first.status_code, second.status_code) == (404, 404)
    elif case == "sync-generator":
        assert (first.text, second.text) == ("chunk-1", "chunk-2")
    elif case == "async-generator":
        assert (first.text, second.text) == ("async-1", "async-2")
    elif case == "streaming-response":
        assert (first.text, second.text) == ("stream-1", "stream-2")
    elif case == "event-stream":
        assert (first.text, second.text) == ("data: 1\n\n", "data: 2\n\n")
    else:
        assert (first.json(), second.json()) == ({"call": 1}, {"call": 2})


def test_compiled_response_cache_skips_file_response_without_materializing() -> None:
    """FileResponse objects pass through _invoke_cached_sync without caching or coercion."""
    calls = 0
    app = Vertebra()

    @app.get("/file", cache=True)
    def file_route() -> Any:
        nonlocal calls
        calls += 1
        return FileResponse(f"/tmp/file-{calls}.txt")

    spec = compile_handler_spec(app._handlers[handler_id("GET", "/file")])
    req = make_request(handler_id=handler_id("GET", "/file"), path="/file")
    first = spec.invoker(req)
    second = spec.invoker(req)

    assert isinstance(first, FileResponse)
    assert isinstance(second, FileResponse)
    assert first.path == "/tmp/file-1.txt"
    assert second.path == "/tmp/file-2.txt"
    assert calls == 2
    assert app.stores["response_cache"]._entries == {}


@pytest.mark.parametrize(
    "corrupt_payload",
    [b"\xc1\xff\xfe", encode_msgpack_bytes([999]), encode_msgpack_bytes([50, [], b"bad-status"])],
    ids=["invalid-msgpack", "wrong-tuple-arity", "invalid-http-status"],
)
def test_compiled_response_cache_corrupt_bytes_fail_open_sync(corrupt_payload: bytes) -> None:
    """Corrupt or incompatible cached bytes fail open on the sync MemoryStore fast path."""
    calls = 0

    app = Vertebra()

    @app.get("/items", cache=True)
    def sync_handler() -> dict[str, int]:
        nonlocal calls
        calls += 1
        return {"fresh": calls}

    store = app.stores["response_cache"]
    probe_req = Request.from_parts("GET", "/items", headers=[("Host", "testserver")])
    cache_key = default_cache_key_builder(probe_req)
    store._cache._state.set(cache_key, corrupt_payload, 60.0)

    with SyncTestClient(app) as client:
        first = client.get("/items")
        second = client.get("/items")

    assert first.status_code == 200
    assert second.status_code == 200
    assert first.json() == {"fresh": 1}
    assert second.json() == {"fresh": 1}
    assert calls == 1


@pytest.mark.parametrize(
    "corrupt_payload",
    [b"\xc1\xff\xfe", encode_msgpack_bytes([999]), encode_msgpack_bytes([50, [], b"bad-status"])],
    ids=["invalid-msgpack", "wrong-tuple-arity", "invalid-http-status"],
)
async def test_compiled_response_cache_corrupt_bytes_fail_open_async(corrupt_payload: bytes) -> None:
    """Corrupt or incompatible cached bytes fail open on the async cache path and recompute."""
    calls = 0

    app = Vertebra()

    @app.get("/items", cache=True)
    async def async_handler() -> dict[str, int]:
        nonlocal calls
        calls += 1
        return {"fresh": calls}

    store = app.stores["response_cache"]
    probe_req = Request.from_parts("GET", "/items", headers=[("Host", "testserver")])
    cache_key = default_cache_key_builder(probe_req)
    await store.set(cache_key, corrupt_payload, expires_in=60)

    async with AsyncTestClient(app) as client:
        first = await client.get("/items")
        second = await client.get("/items")

    assert first.status_code == 200
    assert second.status_code == 200
    assert first.json() == {"fresh": 1}
    assert second.json() == {"fresh": 1}
    assert calls == 1


class _AsyncOnlyMemoryStore(MemoryStore):
    """Subclass overriding get/set/delete to force the async response-cache path."""

    async def get(self, key: str, renew_for: Any = None) -> bytes | None:
        return await super().get(key, renew_for=renew_for)

    async def set(self, key: str, value: str | bytes, expires_in: Any = None) -> None:
        await super().set(key, value, expires_in=expires_in)

    async def delete(self, key: str) -> None:
        await super().delete(key)


@pytest.mark.parametrize("is_async", [False, True], ids=["sync-handler", "async-handler"])
@pytest.mark.parametrize("guard_is_async", [False, True], ids=["sync-guard", "async-guard"])
@pytest.mark.parametrize("use_async_store", [False, True], ids=["memory-store", "async-store"])
async def test_compiled_response_cache_runs_guards_before_cache_hit(
    is_async: bool,
    guard_is_async: bool,
    use_async_store: bool,
) -> None:
    """Route guards run before cache lookups, share request DI on misses, and skip handler DI on hits."""
    guard_calls = 0
    handler_calls = 0
    shared_dep_calls = 0
    handler_only_dep_calls = 0

    def provide_shared(request: Request) -> str:
        nonlocal shared_dep_calls
        shared_dep_calls += 1
        return f"shared:{request.headers.get('x-allow')}:{shared_dep_calls}"

    def provide_handler_only() -> str:
        nonlocal handler_only_dep_calls
        handler_only_dep_calls += 1
        return f"handler-dep:{handler_only_dep_calls}"

    def sync_guard(
        request: Request,
        shared: Annotated[str, Dependency("shared")],
    ) -> bool:
        nonlocal guard_calls
        guard_calls += 1
        return request.headers.get("x-allow") == "yes" and shared.startswith("shared:yes:")

    async def async_guard(
        request: Request,
        shared: Annotated[str, Dependency("shared")],
    ) -> bool:
        nonlocal guard_calls
        guard_calls += 1
        return request.headers.get("x-allow") == "yes" and shared.startswith("shared:yes:")

    def sync_handler(
        shared: Annotated[str, Dependency("shared")],
        extra: Annotated[str, Dependency("handler_only")],
    ) -> dict[str, Any]:
        nonlocal handler_calls
        handler_calls += 1
        return {"count": handler_calls, "shared": shared, "extra": extra}

    async def async_handler(
        shared: Annotated[str, Dependency("shared")],
        extra: Annotated[str, Dependency("handler_only")],
    ) -> dict[str, Any]:
        nonlocal handler_calls
        handler_calls += 1
        return {"count": handler_calls, "shared": shared, "extra": extra}

    stores = {"response_cache": _AsyncOnlyMemoryStore()} if use_async_store else None
    app = Vertebra(
        stores=stores,
        dependencies={
            "shared": Provider(provide_shared, scope="request", sync_to_thread=False),
            "handler_only": Provider(provide_handler_only, scope="request", sync_to_thread=False),
        },
    )
    app.get(
        "/secret",
        cache=True,
        guards=[async_guard if guard_is_async else sync_guard],
    )(async_handler if is_async else sync_handler)

    async with AsyncTestClient(app) as client:
        warmed = await client.get("/secret", headers={"x-allow": "yes"})
        denied = await client.get("/secret", headers={"x-allow": "no"})
        hit = await client.get("/secret", headers={"x-allow": "yes"})

    assert warmed.status_code == 200
    assert warmed.json() == {"count": 1, "shared": "shared:yes:1", "extra": "handler-dep:1"}
    assert denied.status_code == 403
    assert "handler-dep" not in denied.text
    assert hit.status_code == 200
    assert hit.json() == {"count": 1, "shared": "shared:yes:1", "extra": "handler-dep:1"}
    assert guard_calls == 3
    assert handler_calls == 1
    assert shared_dep_calls == 3
    assert handler_only_dep_calls == 1


@pytest.mark.parametrize("is_async", [False, True], ids=["sync-handler", "async-handler"])
def test_compiled_response_cache_enforces_security_plugin_guards_on_cache_hit(is_async: bool) -> None:
    """SecurityPlugin auth policy, role guards, and rate limits run before returning cached responses."""
    handler_calls = 0

    def sync_admin_view() -> dict[str, Any]:
        nonlocal handler_calls
        handler_calls += 1
        return {"secret": "classified", "calls": handler_calls}

    async def async_admin_view() -> dict[str, Any]:
        nonlocal handler_calls
        handler_calls += 1
        return {"secret": "classified", "calls": handler_calls}

    plugin = SecurityPlugin(
        SecurityConfig(
            require_default=True,
            rate_limit=RateLimitConfig(requests_per_window=2, window_seconds=60),
        ),
        jwt_auth=JWTAuthGuard(secret=JWT_SECRET),
    )
    app = Vertebra(plugins=[plugin])
    app.get("/admin/report", cache=True, guards=[requires_role("admin")])(
        async_admin_view if is_async else sync_admin_view
    )

    admin_token = hs256_token({"sub": "admin-1", "roles": ["admin"]})
    viewer_token = hs256_token({"sub": "viewer-1", "roles": ["viewer"]})

    with SyncTestClient(app) as client:
        first = client.get(
            "/admin/report",
            headers={"authorization": f"Bearer {admin_token}", "x-forwarded-for": "198.51.100.1"},
        )
        unauth = client.get(
            "/admin/report",
            headers={"x-forwarded-for": "198.51.100.2"},
        )
        forbidden = client.get(
            "/admin/report",
            headers={"authorization": f"Bearer {viewer_token}", "x-forwarded-for": "198.51.100.3"},
        )
        cached = client.get(
            "/admin/report",
            headers={"authorization": f"Bearer {admin_token}", "x-forwarded-for": "198.51.100.1"},
        )
        throttled = client.get(
            "/admin/report",
            headers={"authorization": f"Bearer {admin_token}", "x-forwarded-for": "198.51.100.1"},
        )

    assert first.status_code == 200
    assert first.json() == {"secret": "classified", "calls": 1}
    assert unauth.status_code == 401
    assert "classified" not in unauth.text
    assert forbidden.status_code == 403
    assert "classified" not in forbidden.text
    assert cached.status_code == 200
    assert cached.json() == {"secret": "classified", "calls": 1}
    assert throttled.status_code == 429
    assert "classified" not in throttled.text
    assert handler_calls == 1


@pytest.mark.parametrize("is_async", [False, True], ids=["sync-handler", "async-handler"])
def test_compiled_response_cache_runs_route_and_router_middleware_before_cache_hit(is_async: bool) -> None:
    """Router and route middleware run before guards and cache lookups on both misses and hits."""
    events: list[str] = []
    mw_seq = 0
    handler_calls = 0

    async def router_mw(request: Request, call_next: NextHandler) -> Response:
        events.append("router_mw:before")
        if request.headers.get("x-block-router") == "1":
            events.append("router_mw:blocked")
            return Response(status=403, body=b"blocked-by-router-mw")
        resp = await call_next(request)
        events.append("router_mw:after")
        return resp

    async def route_mw(request: Request, call_next: NextHandler) -> Response:
        nonlocal mw_seq
        mw_seq += 1
        seq = mw_seq
        events.append(f"route_mw:before:{seq}")
        if request.headers.get("x-block-route") == "1":
            events.append(f"route_mw:blocked:{seq}")
            return Response(status=403, body=b"blocked-by-route-mw")
        resp = await call_next(request)
        resp.append_header("x-route-mw-seq", str(seq))
        events.append(f"route_mw:after:{seq}")
        return resp

    def check_guard(request: Request) -> bool:
        events.append("guard")
        return request.headers.get("x-guard") == "ok"

    def sync_item() -> dict[str, Any]:
        nonlocal handler_calls
        handler_calls += 1
        events.append("handler")
        return {"value": "cached-data", "calls": handler_calls}

    async def async_item() -> dict[str, Any]:
        nonlocal handler_calls
        handler_calls += 1
        events.append("handler")
        return {"value": "cached-data", "calls": handler_calls}

    route_decorator = get(
        "/item",
        cache=True,
        guards=[check_guard],
        middleware=[route_mw],
    )
    router = Router(
        "/api",
        route_handlers=[route_decorator(async_item if is_async else sync_item)],
        middleware=[router_mw],
    )
    app = Vertebra(route_handlers=[router])

    with SyncTestClient(app) as client:
        first = client.get("/api/item", headers={"x-guard": "ok"})
        blocked_router = client.get("/api/item", headers={"x-guard": "ok", "x-block-router": "1"})
        blocked_route = client.get("/api/item", headers={"x-guard": "ok", "x-block-route": "1"})
        blocked_guard = client.get("/api/item", headers={"x-guard": "deny"})
        second = client.get("/api/item", headers={"x-guard": "ok"})

    assert first.status_code == 200
    assert first.json() == {"value": "cached-data", "calls": 1}
    assert first.headers["x-route-mw-seq"] == "1"

    assert blocked_router.status_code == 403
    assert blocked_router.text == "blocked-by-router-mw"

    assert blocked_route.status_code == 403
    assert blocked_route.text == "blocked-by-route-mw"

    assert blocked_guard.status_code == 403
    assert "cached-data" not in blocked_guard.text

    assert second.status_code == 200
    assert second.json() == {"value": "cached-data", "calls": 1}
    assert second.headers["x-route-mw-seq"] == "4"
    assert handler_calls == 1
    assert events == [
        "router_mw:before",
        "route_mw:before:1",
        "guard",
        "handler",
        "route_mw:after:1",
        "router_mw:after",
        "router_mw:before",
        "router_mw:blocked",
        "router_mw:before",
        "route_mw:before:2",
        "route_mw:blocked:2",
        "router_mw:after",
        "router_mw:before",
        "route_mw:before:3",
        "guard",
        "route_mw:after:3",
        "router_mw:after",
        "router_mw:before",
        "route_mw:before:4",
        "guard",
        "route_mw:after:4",
        "router_mw:after",
    ]


@pytest.mark.parametrize("is_async", [False, True], ids=["sync-handler", "async-handler"])
@pytest.mark.parametrize("use_async_store", [False, True], ids=["memory-store", "async-store"])
async def test_compiled_response_cache_skips_store_write_when_request_di_teardown_fails(
    is_async: bool,
    use_async_store: bool,
) -> None:
    """A failing request-scoped DI teardown must not leave a 200 response cached."""
    calls = 0

    def failing_teardown() -> Iterator[str]:
        try:
            yield "ok"
        finally:
            msg = "commit failed"
            raise RuntimeError(msg)

    def allow_guard(_request: Request) -> bool:
        return True

    def sync_handler(token: Annotated[str, Dependency("tx")]) -> dict[str, Any]:
        nonlocal calls
        calls += 1
        return {"token": token, "calls": calls}

    async def async_handler(token: Annotated[str, Dependency("tx")]) -> dict[str, Any]:
        nonlocal calls
        calls += 1
        return {"token": token, "calls": calls}

    stores = {"response_cache": _AsyncOnlyMemoryStore()} if use_async_store else None
    app = Vertebra(
        stores=stores,
        dependencies={"tx": Provider(failing_teardown, scope="request")},
    )
    app.get("/tx", cache=True, guards=[allow_guard])(async_handler if is_async else sync_handler)

    async with AsyncTestClient(app) as client:
        first = await client.get("/tx")
        second = await client.get("/tx")

    assert first.status_code == 500
    assert second.status_code == 500
    assert calls == 2
    assert app.stores["response_cache"]._entries == {}


@pytest.mark.parametrize("guard_uses_req_scope", [False, True], ids=["stateless-guard", "di-guard"])
async def test_compiled_response_cache_sync_to_thread_preserves_thread_affinity_on_async_store(
    guard_uses_req_scope: bool,
) -> None:
    """Guarded cached sync_to_thread routes keep request DI setup, handler, and teardown on one thread."""
    guard_calls = 0
    db_opens = 0
    handler_calls = 0
    observed_threads: list[tuple[int, int, int]] = []

    def open_sqlite() -> Iterator[tuple[sqlite3.Connection, int]]:
        nonlocal db_opens
        db_opens += 1
        open_tid = threading.get_ident()
        conn = sqlite3.connect(":memory:")
        try:
            conn.execute("CREATE TABLE t (v TEXT)")
            conn.execute("INSERT INTO t VALUES ('ok')")
            yield conn, open_tid
        finally:
            close_tid = threading.get_ident()
            conn.close()
            observed_threads.append((open_tid, close_tid, open_tid))

    def stateless_guard(request: Request) -> bool:
        nonlocal guard_calls
        guard_calls += 1
        return request.headers.get("x-ok") == "1"

    def di_guard(
        request: Request,
        db: Annotated[tuple[sqlite3.Connection, int], Dependency("sqlite_conn")],
    ) -> bool:
        nonlocal guard_calls
        guard_calls += 1
        conn, _ = db
        row = conn.execute("SELECT v FROM t").fetchone()
        return request.headers.get("x-ok") == "1" and row == ("ok",)

    def sync_query(db: Annotated[tuple[sqlite3.Connection, int], Dependency("sqlite_conn")]) -> dict[str, Any]:
        nonlocal handler_calls
        handler_calls += 1
        conn, open_tid = db
        handler_tid = threading.get_ident()
        assert handler_tid == open_tid
        row = conn.execute("SELECT v FROM t").fetchone()
        return {"value": row[0], "calls": handler_calls}

    app = Vertebra(
        stores={"response_cache": _AsyncOnlyMemoryStore()},
        dependencies={"sqlite_conn": Provider(open_sqlite, scope="request")},
    )
    app.get(
        "/db",
        cache=True,
        sync_to_thread=True,
        guards=[di_guard if guard_uses_req_scope else stateless_guard],
    )(sync_query)

    async with AsyncTestClient(app) as client:
        first = await client.get("/db", headers={"x-ok": "1"})
        denied = await client.get("/db", headers={"x-ok": "0"})
        hit = await client.get("/db", headers={"x-ok": "1"})

    assert first.status_code == 200
    assert first.json() == {"value": "ok", "calls": 1}
    assert denied.status_code == 403
    assert hit.status_code == 200
    assert hit.json() == {"value": "ok", "calls": 1}
    assert guard_calls == 3
    assert handler_calls == 1
    assert all(open_tid == close_tid for open_tid, close_tid, _ in observed_threads)
    assert db_opens == (3 if guard_uses_req_scope else 1)


def test_jwks_offload_spec_serialization_and_decode_ingress_jwt_claims() -> None:
    """Verify JwksOffloadSpec offload JSON schema and base64url ingress claims header decoding."""
    spec = JwksOffloadSpec(
        jwks_uri="https://issuer.example/.well-known/jwks.json",
        issuers=("https://issuer.example",),
        audiences=("vertebra-api",),
        algorithms=("RS256", "ES256"),
        cache_ttl_secs=120,
        refresh_cooldown_secs=5,
        leeway_secs=30,
        protected_prefixes=("/api",),
        exclude_paths=("/healthz", "/readyz"),
        claims_header="x-vertebra-jwt-claims",
        subject_header="x-vertebra-jwt-sub",
        required=True,
    )
    plan = OffloadPlan(jwks=spec)
    decoded_plan = decode_json(plan.to_server_config_json())
    assert decoded_plan["jwks"] == {
        "jwks_uri": "https://issuer.example/.well-known/jwks.json",
        "static_jwks_json": None,
        "issuers": ["https://issuer.example"],
        "audiences": ["vertebra-api"],
        "algorithms": ["RS256", "ES256"],
        "cache_ttl_secs": 120,
        "refresh_cooldown_secs": 5,
        "leeway_secs": 30,
        "protected_prefixes": ["/api"],
        "exclude_paths": ["/healthz", "/readyz"],
        "claims_header": "x-vertebra-jwt-claims",
        "subject_header": "x-vertebra-jwt-sub",
        "required": True,
    }

    claims_payload = {"sub": "user-99", "iss": "https://issuer.example", "roles": ["admin"]}
    encoded = base64.urlsafe_b64encode(encode_json_bytes(claims_payload)).rstrip(b"=").decode("ascii")

    assert decode_ingress_jwt_claims({"X-Vertebra-Jwt-Claims": encoded}) == claims_payload
    assert decode_ingress_jwt_claims([(b"x-vertebra-jwt-claims", encoded.encode("ascii"))]) == claims_payload
    assert (
        decode_ingress_jwt_claims([(b"x-custom-claims", encoded.encode("ascii"))], header_name="X-Custom-Claims")
        == claims_payload
    )
    assert decode_ingress_jwt_claims({}) is None
    assert decode_ingress_jwt_claims({"x-vertebra-jwt-claims": "not-valid-b64!!!"}) is None
    non_dict = base64.urlsafe_b64encode(b"[1,2,3]").rstrip(b"=").decode("ascii")
    assert decode_ingress_jwt_claims({"x-vertebra-jwt-claims": non_dict}) is None


@pytest.mark.parametrize(
    "state_key",
    ["sqlspec_plugin", "alchemy_plugin", "custom_session_plugin", "session_teardown_plugins"],
)
def test_route_captures_response_status_queries_all_session_teardown_plugins(state_key: str) -> None:
    """_route_captures_response_status queries sqlspec_plugin, alchemy_plugin, and any session-teardown plugin."""
    probe = _SessionProbe()
    disabled_probe = _SessionProbe(enabled=False)

    @get("/with-session", status_code=201)
    def with_session(session: Annotated[str, Dependency("session")]) -> str:
        return session

    @get("/without-session", status_code=200)
    def without_session() -> str:
        return "plain"

    state_payload: dict[str, Any] = {"sqlspec_plugin": disabled_probe}
    if state_key == "session_teardown_plugins":
        state_payload[state_key] = [probe]
    else:
        state_payload[state_key] = probe

    app = Vertebra(
        route_handlers=[with_session, without_session],
        state=state_payload,
        dependencies={"session": Provider(probe.session, scope="request", sync_to_thread=False)},
    )
    compiled = compile_handler_table(app._handlers)
    req_with = make_request(handler_id=handler_id("GET", "/with-session"))
    req_without = make_request(handler_id=handler_id("GET", "/without-session"))
    responses = dispatch_collect(partition_batch([req_with, req_without], compiled, []))
    by_status = [r.status for r in responses]
    assert by_status == [201, 200]
    assert probe.observed == [(201, None)]


def test_sync_fast_zero_dep_and_single_arg_specialization() -> None:
    """Zero-dep and 1-arg sync fast paths return identical results and preserve error semantics."""
    app_calls = 0
    req_calls = 0

    def make_app_val() -> str:
        nonlocal app_calls
        app_calls += 1
        return f"app-{app_calls}"

    def make_req_val(x_hdr: FromHeader[str] = "default") -> str:
        nonlocal req_calls
        req_calls += 1
        return f"req-{x_hdr}-{req_calls}"

    @get("/zero")
    def zero_arg() -> str:
        return "zero"

    @get("/req-only")
    def req_only(request: Request) -> str:
        return request.path

    @get("/app-di")
    def single_app_di(val: Annotated[str, Dependency("app_val")]) -> str:
        return val

    @get("/req-di")
    def single_req_di(val: Annotated[str, Dependency("req_val")]) -> str:
        return val

    @get("/multi")
    def multi_arg(
        app_v: Annotated[str, Dependency("app_val")],
        req_v: Annotated[str, Dependency("req_val")],
    ) -> str:
        return f"{app_v}+{req_v}"

    app = Vertebra(
        route_handlers=[zero_arg, req_only, single_app_di, single_req_di, multi_arg],
        dependencies={
            "app_val": Provider(make_app_val, scope="app", sync_to_thread=False),
            "req_val": Provider(make_req_val, scope="request", sync_to_thread=False),
        },
    )
    compiled = compile_handler_table(app._handlers)
    assert compiled[handler_id("GET", "/zero")].invoker(make_request(path="/zero")) == "zero"
    assert compiled[handler_id("GET", "/req-only")].invoker(make_request(path="/req-only")) == "/req-only"
    assert compiled[handler_id("GET", "/app-di")].invoker(make_request(path="/app-di")) == "app-1"
    assert compiled[handler_id("GET", "/app-di")].invoker(make_request(path="/app-di")) == "app-1"
    assert (
        compiled[handler_id("GET", "/req-di")].invoker(make_request(path="/req-di", headers={"x-hdr": "hi"}))
        == "req-hi-1"
    )
    assert (
        compiled[handler_id("GET", "/multi")].invoker(make_request(path="/multi", headers={"x-hdr": "yo"}))
        == "app-1+req-yo-2"
    )
    assert app_calls == 1
    assert req_calls == 2
