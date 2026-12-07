"""Unit tests for DI v3 integration across Route, Router, Controller, and ProcedureRouter."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Callable, Generator
from typing import Any, cast

import msgspec
import pytest

from vertebra._vertebra import Request
from vertebra.framework._exceptions import RouteNameCollisionError
from vertebra.framework._router import (
    Controller,
    Route,
    Router,
    delete,
    get,
    head,
    options,
    patch,
    post,
    put,
    route,
)
from vertebra.framework.di import (
    Dependency,
    DIContext,
    DIRegistrationError,
    DIRegistry,
    DIScopeError,
    MissingProviderError,
    NamedDependency,
    Provider,
    ProviderKind,
    TypeDependency,
    inspect_callable_bindings,
    provide,
)
from vertebra.framework.procedures import (
    Procedure,
    ProcedureRouter,
    mutation,
    query,
    subscription,
)
from vertebra.framework.security import PermissionDeniedError, Principal, SecurityContext, requires_role
from vertebra.utils.serializers import encode_grpc_frame_into, encode_json_bytes


class Repo:
    """Sample repository service for DI v3 tests."""

    def __init__(self, label: str) -> None:
        """Store repository label."""
        self.label = label


class AuditService:
    """Sample secondary service for sequence provider tests."""

    def __init__(self, tag: str) -> None:
        """Store audit service tag."""
        self.tag = tag


class Session:
    """Sample session resource managed by a generator provider."""

    def __init__(self, name: str) -> None:
        """Store session identifier."""
        self.name = name
        self.closed = False


class CreateItemInput(msgspec.Struct, frozen=True):
    """Sample RPC input payload struct."""

    title: str
    count: int = 1


class CreateItemOutput(msgspec.Struct, frozen=True):
    """Sample RPC output payload struct."""

    summary: str


def _make_rpc_request(
    label: str = "req-1",
    *,
    path: str = "/_rpc/call",
    body: bytes = b"",
    headers: list[tuple[str, str]] | None = None,
) -> Request:
    """Build a native Request carrying an identifying header for procedure tests."""
    all_headers: list[tuple[str, str]] = [("content-type", "application/json"), ("x-req-label", label)]
    if headers:
        all_headers = [pair for pair in all_headers if pair[0] not in {k.lower() for k, _ in headers}]
        all_headers.extend(headers)
    return Request.from_parts("POST", path, body, headers=all_headers)


@provide(key="repo", scope="request")
def _provide_repo() -> Repo:
    return Repo("router-default")


@provide(scope="request")
def _provide_audit() -> AuditService:
    return AuditService("audit-default")


@pytest.mark.parametrize(
    ("dep_input", "expected_keys"),
    [
        ([_provide_repo, _provide_audit], {"repo", AuditService}),
        ({"repo": _provide_repo, AuditService: _provide_audit}, {"repo", AuditService}),
        ({"repo": lambda: Repo("callable")}, {"repo"}),
        (None, set()),
    ],
)
def test_router_normalizes_dependency_inputs(
    dep_input: Any,
    expected_keys: set[Any],
) -> None:
    """Router accepts sequences of Providers, mappings of Providers/callables, or None."""
    router = Router("/api", dependencies=dep_input)
    assert set(router.dependencies.keys()) == expected_keys
    assert all(isinstance(prov, Provider) for prov in router.dependencies.values())


@pytest.mark.parametrize("decorator", [get, post, put, delete, patch, head, options])
def test_route_decorators_accept_provider_sequences(
    decorator: Callable[..., Callable[[Callable[..., Any]], Callable[..., Any]]],
) -> None:
    """All HTTP route decorators normalize sequence Provider declarations onto Route."""

    def handler() -> str:
        return "ok"

    decorated = decorator("/items", dependencies=[_provide_repo, _provide_audit])(handler)

    routes: list[Route] = getattr(decorated, "__vertebra_routes__", [])
    assert len(routes) == 1
    assert set(routes[0].dependencies.keys()) == {"repo", AuditService}
    assert all(isinstance(prov, Provider) for prov in routes[0].dependencies.values())


def test_route_post_init_normalizes_raw_dependencies() -> None:
    """Direct Route construction normalizes sequence or callable mapping dependencies."""

    def handler() -> str:
        return "ok"

    seq_route = Route(
        method="get",
        path="/items/",
        handler=handler,
        dependencies=cast("Any", [_provide_repo]),
    )
    assert seq_route.method == "GET"
    assert seq_route.path == "/items"
    assert isinstance(seq_route.dependencies["repo"], Provider)

    map_route = Route(
        method="POST",
        path="/items",
        handler=handler,
        dependencies=cast("Any", {"repo": lambda: Repo("inline")}),
    )
    assert isinstance(map_route.dependencies["repo"], Provider)
    assert map_route.dependencies["repo"].resolved_key == "repo"


def test_layered_dependency_override_precedence() -> None:
    """Inner dependencies (Route > Controller > inner Router > outer Router) override outer ones."""
    outer_repo = Provider(lambda: Repo("outer-router"), key="repo", scope="request")
    inner_repo = Provider(lambda: Repo("inner-router"), key="repo", scope="request")
    ctrl_repo = Provider(lambda: Repo("controller"), key="repo", scope="request")
    route_repo = Provider(lambda: Repo("route"), key="repo", scope="request")
    ctrl_audit = Provider(lambda: AuditService("controller-audit"), key=AuditService, scope="request")

    class ItemController(Controller):
        path = "/items"
        dependencies = [ctrl_repo, ctrl_audit]

        @get("/from-controller")
        def from_controller(self, repo: NamedDependency[Repo]) -> str:
            return repo.label

        @get("/from-route", dependencies=[route_repo])
        def from_route(self, repo: NamedDependency[Repo]) -> str:
            return repo.label

    @get("/from-inner-router")
    def from_inner(repo: NamedDependency[Repo]) -> str:
        return repo.label

    inner_router = Router("/v1", dependencies=[inner_repo], route_handlers=[ItemController, from_inner])
    outer_router = Router("/api", dependencies=[outer_repo], route_handlers=[inner_router])

    routes_by_path = {route.path: route for route in outer_router.routes}

    assert routes_by_path["/api/v1/from-inner-router"].dependencies["repo"] is inner_repo
    assert routes_by_path["/api/v1/items/from-controller"].dependencies["repo"] is ctrl_repo
    assert routes_by_path["/api/v1/items/from-controller"].dependencies[AuditService] is ctrl_audit
    assert routes_by_path["/api/v1/items/from-route"].dependencies["repo"] is route_repo


@pytest.mark.parametrize("is_async_method", [False, True])
def test_constructor_injected_controller_registers_provider_and_dependency_marker(
    is_async_method: bool,
) -> None:
    """Constructor-injected Controller registers a request-scoped Provider and Dependency marker."""

    class RepoController(Controller):
        path = "/repos"
        dependencies = [_provide_repo]

        def __init__(self, repo: NamedDependency[Repo]) -> None:
            self.repo = repo

        if is_async_method:

            @get("/info")
            async def info(self) -> str:
                return self.repo.label

        else:

            @get("/info")
            def info(self) -> str:
                return self.repo.label

    routes = RepoController.get_routes()
    assert len(routes) == 1
    route = routes[0]
    ctrl_key = f"__controller_{RepoController.__qualname__}__"

    assert ctrl_key in route.dependencies
    ctrl_provider = route.dependencies[ctrl_key]
    assert isinstance(ctrl_provider, Provider)
    assert ctrl_provider.fn is RepoController
    assert ctrl_provider.resolved_key == ctrl_key
    assert ctrl_provider.resolved_kind == "named"
    assert ctrl_provider.scope == "request"

    bindings = inspect_callable_bindings(route.handler)
    assert len(bindings) == 1
    self_binding = bindings[0]
    assert self_binding.name == "_controller_self"
    assert self_binding.annotation is RepoController
    assert self_binding.marker == Dependency(ctrl_key)
    assert self_binding.dependency_key == ctrl_key
    assert self_binding.dependency_kind == "named"


def test_default_only_controller_binds_singleton_instance() -> None:
    """Controller whose constructor has only non-DI defaults binds a singleton instance."""
    init_count = 0

    class StaticController(Controller):
        path = "/static"

        def __init__(self, label: str = "fixed") -> None:
            nonlocal init_count
            init_count += 1
            self.label = label

        @get("/label")
        def get_label(self) -> str:
            return self.label

    routes = StaticController.get_routes()
    assert len(routes) == 1
    assert init_count == 1
    assert routes[0].dependencies == {}
    assert routes[0].handler() == "fixed"


def test_controller_procedures_resolve_constructor_injection_end_to_end() -> None:
    """Constructor-injected Controller procedures resolve through ProcedureRouter.call."""
    created_repos: list[Repo] = []

    @provide(key="repo", scope="request")
    def make_repo() -> Repo:
        repo = Repo(f"req-{len(created_repos) + 1}")
        created_repos.append(repo)
        return repo

    class ItemProcedureController(Controller):
        dependencies = [make_repo]

        def __init__(self, repo: NamedDependency[Repo]) -> None:
            self.repo = repo

        @query(name="items.describe")
        async def describe(self, item: CreateItemInput, req: Request) -> CreateItemOutput:
            return CreateItemOutput(summary=f"{self.repo.label}:{item.title}:{req.headers.get('x-req-label') or ''}")

    router = ProcedureRouter()
    router.register(ItemProcedureController)

    proc = router.procedures["items.describe"]
    assert proc.input_type is CreateItemInput
    assert proc.output_type is CreateItemOutput

    async def _run() -> None:
        first = await router.call("items.describe", {"title": "alpha"}, request=_make_rpc_request("r1"))
        second = await router.call("items.describe", {"title": "beta"}, request=_make_rpc_request("r2"))
        assert first == CreateItemOutput(summary="req-1:alpha:r1")
        assert second == CreateItemOutput(summary="req-2:beta:r2")

    asyncio.run(_run())
    assert len(created_repos) == 2


def test_procedure_router_call_generators_request_seed_and_app_scope() -> None:
    """ProcedureRouter.call runs request/handler generator teardown and caches router-owned app scope."""
    events: list[str] = []
    app_builds = 0

    @provide(key="app_repo", scope="app")
    def make_app_repo() -> Generator[Repo, None, None]:
        nonlocal app_builds
        app_builds += 1
        events.append(f"app-enter-{app_builds}")
        try:
            yield Repo(f"app-{app_builds}")
        finally:
            events.append(f"app-exit-{app_builds}")

    @provide(key="session", scope="request")
    def make_session() -> Generator[Session, None, None]:
        sess = Session("req-session")
        events.append("req-enter")
        try:
            yield sess
        finally:
            sess.closed = True
            events.append("req-exit")

    @provide(key="audit", scope="handler")
    async def make_audit() -> AsyncGenerator[AuditService, None]:
        events.append("handler-enter")
        try:
            yield AuditService("handler-audit")
        finally:
            events.append("handler-exit")

    router = ProcedureRouter(dependencies=[make_app_repo, make_session, make_audit])

    @router.mutation()
    async def create_item(
        payload: CreateItemInput,
        app_repo: NamedDependency[Repo],
        session: NamedDependency[Session],
        audit: NamedDependency[AuditService],
        req: Request,
    ) -> str:
        events.append(f"call-{payload.title}")
        assert not session.closed
        return f"{app_repo.label}|{session.name}|{audit.tag}|{payload.title}|{req.headers.get('x-req-label') or ''}"

    assert router.procedures["create_item"].input_type is CreateItemInput

    async def _run() -> None:
        res1 = await router.call("create_item", {"title": "one"}, request=_make_rpc_request("r1"))
        res2 = await router.call("create_item", {"title": "two"}, request=_make_rpc_request("r2"))

        assert res1 == "app-1|req-session|handler-audit|one|r1"
        assert res2 == "app-1|req-session|handler-audit|two|r2"
        assert app_builds == 1
        assert events == [
            "app-enter-1",
            "req-enter",
            "handler-enter",
            "call-one",
            "handler-exit",
            "req-exit",
            "req-enter",
            "handler-enter",
            "call-two",
            "handler-exit",
            "req-exit",
        ]

        await router.aclose()
        assert events[-1] == "app-exit-1"
        await router.aclose()

    asyncio.run(_run())


def test_procedure_router_reuses_external_app_di_context() -> None:
    """ProcedureRouter reuses an external app_di_context without copying singletons or closing it."""
    builds = 0
    closed = False

    @provide(scope="app")
    def make_repo() -> Generator[Repo, None, None]:
        nonlocal builds, closed
        builds += 1
        try:
            yield Repo(f"shared-{builds}")
        finally:
            closed = True

    app_registry = DIRegistry([make_repo]).freeze()

    async def _run() -> None:
        async with DIContext(app_registry, "app") as app_ctx:
            expected_repo = await app_ctx.solve(Repo)
            router = ProcedureRouter(di_registry=app_registry, app_di_context=app_ctx)

            @router.query()
            async def read_repo(repo: TypeDependency[Repo]) -> Repo:
                return repo

            got_first = await router.call("read_repo")
            got_second = await router.call("read_repo")

            assert got_first is expected_repo
            assert got_second is expected_repo
            assert builds == 1
            assert not closed

    asyncio.run(_run())
    assert closed


@pytest.mark.parametrize(
    ("proc_name", "expected_value"),
    [
        ("implicit_repo", "d"),
        ("reserved_request", "x"),
        ("reserved_req", "y"),
        ("unannotated_request", "z"),
    ],
)
def test_procedure_router_disables_implicit_name_di_and_reserved_request_kwargs(
    proc_name: str,
    expected_value: str,
) -> None:
    """Procedures never silently inject DI by parameter name or reserved request/req kwargs."""
    router = ProcedureRouter(
        dependencies=[
            Provider(lambda: Repo("should-not-inject"), key="repo", scope="request"),
        ],
    )

    @router.query(name="implicit_repo")
    def implicit_repo(repo: str = "d") -> str:
        return repo

    @router.query(name="reserved_request")
    def reserved_request(request: str = "x") -> str:
        return request

    @router.query(name="reserved_req")
    def reserved_req(req: str = "y") -> str:
        return req

    @router.query(name="unannotated_request")
    def unannotated_request(request: Any = "z") -> Any:
        return request

    result = asyncio.run(router.call(proc_name, request=_make_rpc_request("req-ignored")))
    assert result == expected_value


def test_procedure_decorators_and_missing_provider_behavior() -> None:
    """Standalone procedure decorators accept Provider sequences and raise on missing required deps."""

    @query(dependencies=[_provide_repo])
    def read_with_default(
        repo: NamedDependency[Repo],
        optional_audit: TypeDependency[AuditService] | None = None,
    ) -> tuple[str, AuditService | None]:
        return repo.label, optional_audit

    @mutation()
    def missing_dep(repo: NamedDependency[Repo]) -> str:
        return repo.label

    @subscription(dependencies=[_provide_audit])
    async def stream_items(audit: TypeDependency[AuditService]) -> AsyncGenerator[str, None]:
        yield audit.tag

    router = ProcedureRouter()
    router.register(read_with_default)
    router.register(missing_dep)
    router.register(stream_items)

    async def _run() -> None:
        label, opt = await router.call("read_with_default")
        assert label == "router-default"
        assert opt is None

        with pytest.raises(MissingProviderError):
            await router.call("missing_dep")

        stream = await router.call("stream_items")
        items = [chunk async for chunk in stream]
        assert items == ["audit-default"]

    asyncio.run(_run())

    proc = Procedure(
        name="direct",
        kind="query",
        fn=lambda: "ok",
        dependencies=cast("Any", [_provide_repo]),
    )
    assert isinstance(proc.dependencies["repo"], Provider)


def test_procedure_router_teardown_on_exception_and_optional_request_seed() -> None:
    """Generator dependencies unwind in LIFO order on failure and optional Request seed defaults cleanly."""
    events: list[str] = []

    @provide(key="session", scope="request")
    def make_session() -> Generator[Session, None, None]:
        events.append("enter-session")
        try:
            yield Session("s1")
        finally:
            events.append("exit-session")

    router = ProcedureRouter(dependencies=[make_session])

    @router.mutation()
    async def failing_op(session: NamedDependency[Session]) -> None:
        events.append(f"body-{session.name}")
        msg = "simulated-failure"
        raise RuntimeError(msg)

    @router.query()
    async def optional_req(req: Request | None = None) -> str:
        return "none" if req is None else (req.headers.get("x-req-label") or "present")

    async def _run() -> None:
        with pytest.raises(RuntimeError, match="simulated-failure"):
            await router.call("failing_op")

        assert events == ["enter-session", "body-s1", "exit-session"]
        assert await router.call("optional_req") == "none"
        assert await router.call("optional_req", request=_make_rpc_request("req-opt")) == "req-opt"

    asyncio.run(_run())


def test_procedure_router_per_call_di_registry_and_app_context_overrides() -> None:
    """ProcedureRouter.call honors per-call di_registry and app_di_context overrides without leaking state."""
    override_repo = Provider(lambda: Repo("override-app"), key="repo", scope="app")
    override_registry = DIRegistry([override_repo]).freeze()

    router = ProcedureRouter()

    @router.query()
    async def read_repo(repo: NamedDependency[Repo]) -> str:
        return repo.label

    async def _run() -> None:
        async with DIContext(override_registry, "app") as override_ctx:
            result = await router.call(
                "read_repo",
                di_registry=override_registry,
                app_di_context=override_ctx,
            )
            assert result == "override-app"

    asyncio.run(_run())


@pytest.mark.parametrize("async_guard", [False, True], ids=["sync-guard", "async-guard"])
def test_procedure_router_call_denies_when_guard_returns_false(async_guard: bool) -> None:
    """A procedure guard returning False rejects the call before the procedure body runs."""
    calls: list[str] = []

    def deny_sync() -> bool:
        calls.append("guard")
        return False

    async def deny_async() -> bool:
        calls.append("guard")
        return False

    router = ProcedureRouter(guards=[deny_async if async_guard else deny_sync])

    @router.query()
    async def read_secret() -> str:
        calls.append("body")
        return "secret"

    with pytest.raises(PermissionDeniedError, match="read_secret"):
        asyncio.run(router.call("read_secret"))
    assert calls == ["guard"]


def test_route_multi_method_decorator() -> None:
    """@route registers one Route entry per declared HTTP method."""

    @route("/ping", http_method=("GET", "HEAD", "OPTIONS"), opt={"public": True})
    def ping() -> str:
        return "pong"

    attached: list[Route] = getattr(ping, "__vertebra_routes__", [])
    assert [entry.method for entry in attached] == ["GET", "HEAD", "OPTIONS"]
    assert all(entry.opt == {"public": True} for entry in attached)


def test_procedure_router_compiled_di_guards_rbac_and_before_payload() -> None:
    """ProcedureRouter runs compiled DI, RBAC, Procedure, and DIContext guards before payload coercion."""
    events: list[str] = []

    @provide("request", key="audit_flag")
    def make_flag() -> str:
        events.append("dep-resolved")
        return "allowed"

    @provide("handler", key="handler_only")
    def make_handler_only() -> str:
        return "nope"

    def di_guard(
        audit_flag: NamedDependency[str],
        proc: Procedure,
        ctx: DIContext,
    ) -> bool:
        events.append(f"guard:{audit_flag}:{proc.name}:{proc.opt.get('tier')}:{ctx.scope}")
        return audit_flag == "allowed"

    @provide("request", key=SecurityContext)
    def make_security_context(req: Request) -> SecurityContext:
        if req.headers.get("x-role") == "admin":
            return SecurityContext(principal=Principal(subject="alice", roles=frozenset({"admin"})))
        return SecurityContext(principal=None)

    router = ProcedureRouter(
        dependencies=[make_flag, make_handler_only, make_security_context],
        opt={"tier": "gold"},
    )

    @router.mutation(guards=[requires_role("admin"), di_guard])
    async def update_item(payload: CreateItemInput, ctx: DIContext) -> str:
        events.append(f"body:{payload.title}:{ctx.scope}")
        return payload.title

    @router.query(guards=[lambda bad: True])
    async def ok_unmarked() -> str:
        return "ok"

    def bad_scope_guard(val: NamedDependency[str]) -> bool:
        return bool(val)

    bad_scope_guard.__annotations__["val"] = NamedDependency[str]
    bad_router = ProcedureRouter(dependencies=[Provider(lambda: "x", key="val", scope="handler")])

    @bad_router.query(guards=[bad_scope_guard])
    async def bad_proc() -> str:
        return "unreachable"

    async def _run() -> None:
        unauth_req = _make_rpc_request("unauth")
        with pytest.raises(PermissionDeniedError):
            await router.call("update_item", b"{invalid-json", request=unauth_req)
        assert events == []

        admin_req = _make_rpc_request("admin", headers=[("x-role", "admin")])
        result = await router.call("update_item", {"title": "widget"}, request=admin_req)
        assert result == "widget"
        assert events == [
            "dep-resolved",
            "guard:allowed:update_item:gold:request",
            "body:widget:handler",
        ]

        with pytest.raises(DIScopeError):
            await bad_router.call("bad_proc")

    asyncio.run(_run())


def test_procedure_router_decodes_json_and_grpc_request_bodies() -> None:
    """ProcedureRouter decodes JSON and gRPC framed bodies directly from native Request."""
    router = ProcedureRouter()

    @router.mutation()
    async def echo_item(payload: CreateItemInput) -> CreateItemOutput:
        return CreateItemOutput(summary=f"{payload.title}:{payload.count}")

    async def _run() -> None:
        json_req = Request.from_parts(
            "POST",
            "/_rpc/echo_item",
            encode_json_bytes({"title": "bolt", "count": 4}),
            headers=[("content-type", "application/json")],
        )
        assert await router.call("echo_item", request=json_req) == CreateItemOutput(summary="bolt:4")

        grpc_frame = bytes(
            encode_grpc_frame_into(CreateItemInput(title="nut", count=9), format="application/grpc+json")
        )
        grpc_req = Request.from_parts(
            "POST",
            "/vertebra.rpc.ProcedureService/echo_item",
            grpc_frame,
            headers=[("content-type", "application/grpc+json")],
        )
        assert await router.call("echo_item", request=grpc_req) == CreateItemOutput(summary="nut:9")

    asyncio.run(_run())


def test_router_controller_route_and_procedures_bind_mapping_keyed_anonymous_providers() -> None:
    """Router, Controller, @get, and ProcedureRouter bind mapping-keyed anonymous Providers and reject unkeyed sequences."""

    class StoreFactory:
        """Callable object without ``__name__`` producing tagged string labels."""

        def __init__(self, prefix: str) -> None:
            self.prefix = prefix
            self.count = 0

        def __call__(self) -> str:
            self.count += 1
            return f"{self.prefix}-{self.count}"

    router_store = {"layer": "router"}
    ctrl_store = {"layer": "controller"}
    route_store = {"layer": "route"}
    factory = StoreFactory("req")
    factory_provider = Provider(factory, scope="request")
    assert factory_provider.resolved_key == ""

    class StoreController(Controller):
        path = "/stores"
        dependencies = {
            "store": Provider(lambda: ctrl_store, scope="request"),
            "decorated": provide(scope="app")(lambda: "ctrl-dec"),
        }

        @get("/from-controller")
        def from_controller(self, store: NamedDependency[dict[str, str]]) -> dict[str, str]:
            return store

        @get(
            "/from-route",
            dependencies={
                "store": Provider(lambda: route_store, scope="handler"),
                Repo: Provider(lambda: Repo("typed-route"), scope="request"),
            },
        )
        def from_route(self, store: NamedDependency[dict[str, str]], repo: TypeDependency[Repo]) -> str:
            return f"{store['layer']}:{repo.label}"

    router = Router(
        "/api",
        dependencies={
            "store": Provider(lambda: router_store, scope="request"),
            "factory": factory_provider,
        },
        route_handlers=[StoreController],
    )
    assert router.dependencies["store"].resolved_key == "store"
    assert router.dependencies["store"].resolved_kind is ProviderKind.NAMED
    assert router.dependencies["store"].scope == "request"
    assert router.dependencies["factory"].resolved_key == "factory"
    assert router.dependencies["factory"].scope == "request"

    routes_by_path = {entry.path: entry for entry in router.routes}
    ctrl_route = routes_by_path["/api/stores/from-controller"]
    assert ctrl_route.dependencies["store"].resolved_key == "store"
    assert ctrl_route.dependencies["store"].scope == "request"
    assert ctrl_route.dependencies["store"]() is ctrl_store
    assert ctrl_route.dependencies["decorated"].resolved_key == "decorated"
    assert ctrl_route.dependencies["decorated"].scope == "app"
    assert ctrl_route.dependencies["factory"].resolved_key == "factory"

    override_route = routes_by_path["/api/stores/from-route"]
    assert override_route.dependencies["store"].resolved_key == "store"
    assert override_route.dependencies["store"].scope == "handler"
    assert override_route.dependencies["store"]() is route_store
    assert override_route.dependencies[Repo].resolved_key is Repo
    assert override_route.dependencies[Repo].resolved_kind is ProviderKind.TYPE
    assert override_route.dependencies[Repo].scope == "request"

    with pytest.raises(DIRegistrationError, match="Cannot infer named key for anonymous provider"):
        Router("/bad", dependencies=[Provider(lambda: router_store, scope="request")])

    proc_router = ProcedureRouter(
        dependencies={
            "store": Provider(lambda: router_store, scope="app"),
            "factory": factory_provider,
        }
    )

    @proc_router.query()
    async def read_store(store: NamedDependency[dict[str, str]], factory: NamedDependency[str]) -> str:
        return f"{store['layer']}:{factory}"

    async def _run() -> None:
        assert await proc_router.call("read_store") == "router:req-1"
        assert await proc_router.call("read_store") == "router:req-2"
        await proc_router.aclose()

    asyncio.run(_run())


@pytest.mark.parametrize("decorator", [get, post, put, delete, patch, head, options])
def test_route_decorators_propagate_name_and_include_in_schema(
    decorator: Callable[..., Callable[[Callable[..., Any]], Callable[..., Any]]],
) -> None:
    """All HTTP route decorators store explicit name and include_in_schema flags on Route."""

    def handler() -> str:
        return "ok"

    decorated = decorator("/items", name="items.op", include_in_schema=False)(handler)
    routes: list[Route] = getattr(decorated, "__vertebra_routes__", [])
    assert len(routes) == 1
    assert routes[0].name == "items.op"
    assert routes[0].include_in_schema is False


@pytest.mark.parametrize("bad_name", ["", "   ", "\t\n"])
def test_route_rejects_empty_or_whitespace_name(bad_name: str) -> None:
    """Route and route() reject empty or whitespace-only explicit route names."""

    def handler() -> str:
        return "ok"

    with pytest.raises(ValueError, match="non-empty"):
        Route(method="GET", path="/items", handler=handler, name=bad_name)

    with pytest.raises(ValueError, match="non-empty"):
        route("/items", http_method="GET", name=bad_name)


def test_multi_method_route_decorator_rejects_shared_name() -> None:
    """@route with multiple HTTP methods rejects an explicit shared route name."""
    with pytest.raises(RouteNameCollisionError, match="items.shared"):
        route("/items", http_method=("GET", "POST"), name="items.shared")

    @route("/items", http_method="POST", name="items.create", include_in_schema=False)
    def create_item() -> str:
        return "created"

    attached: list[Route] = getattr(create_item, "__vertebra_routes__", [])
    assert len(attached) == 1
    assert attached[0].name == "items.create"
    assert attached[0].include_in_schema is False


def test_route_name_and_include_in_schema_propagate_across_layers() -> None:
    """Route.with_context, Controller, and Router preserve name and layer include_in_schema overrides."""

    class HiddenController(Controller):
        path = "/internal"
        include_in_schema = False

        @get("/metrics", name="internal.metrics")
        def metrics(self) -> str:
            return "ok"

    class VisibleController(Controller):
        path = "/public"

        @get("/status", name="public.status")
        def status(self) -> str:
            return "ok"

        @get("/secret", name="public.secret", include_in_schema=False)
        def secret(self) -> str:
            return "ok"

    public_router = Router("/v1", route_handlers=[HiddenController, VisibleController])
    by_name = {entry.name: entry for entry in public_router.routes}
    assert by_name["internal.metrics"].path == "/v1/internal/metrics"
    assert by_name["internal.metrics"].include_in_schema is False
    assert by_name["public.status"].path == "/v1/public/status"
    assert by_name["public.status"].include_in_schema is True
    assert by_name["public.secret"].path == "/v1/public/secret"
    assert by_name["public.secret"].include_in_schema is False

    hidden_router = Router("/admin", include_in_schema=False, route_handlers=[VisibleController])
    hidden_by_name = {entry.name: entry for entry in hidden_router.routes}
    assert hidden_by_name["public.status"].path == "/admin/public/status"
    assert hidden_by_name["public.status"].include_in_schema is False
    assert hidden_by_name["public.secret"].include_in_schema is False

    base_route = Route(method="GET", path="/ping", handler=lambda: "pong", name="ping", include_in_schema=False)
    prefixed = base_route.with_context(prefix="/api")
    assert prefixed.name == "ping"
    assert prefixed.include_in_schema is False
    assert prefixed.path == "/api/ping"
