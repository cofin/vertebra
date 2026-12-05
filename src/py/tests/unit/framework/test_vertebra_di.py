"""Unit tests for Vertebra DI v3 root registry, app context lifecycle, State seed, and exports."""

from __future__ import annotations

import asyncio
import inspect
from collections.abc import AsyncGenerator, Generator
from typing import TYPE_CHECKING, Any, cast, get_type_hints

import pytest

import vertebra
import vertebra.framework
from vertebra._vertebra import Request
from vertebra.framework._app import Vertebra
from vertebra.framework._plugins import InitPlugin
from vertebra.framework._router import Controller, Router, get
from vertebra.framework.di import (
    DIContext,
    DIRegistry,
    DivergenceError,
    DivergenceWarning,
    Provider,
    TypeDependency,
    provide,
)
from vertebra.framework.params import HeaderParameter, QueryParameter
from vertebra.framework.procedures import query
from vertebra.framework.security import Principal, SecurityContext

if TYPE_CHECKING:
    from vertebra.framework._config import AppConfig


class _AppResource:
    """Test resource managed at app scope."""

    def __init__(self, label: str) -> None:
        self.label = label


class _AppConfigBox:
    """Secondary app-scoped value consumed by a shared app provider."""

    def __init__(self, value: str) -> None:
        self.value = value


class _DerivedAppService:
    """Shared app-scoped service depending on _AppConfigBox."""

    def __init__(self, box: _AppConfigBox) -> None:
        self.box = box


class _RequestTenant:
    """Request-scoped test value overridden across sibling routes."""

    def __init__(self, tenant: str) -> None:
        self.tenant = tenant


class _PluginService:
    """Service added post-init via extend_dependencies or imperative plugin registration."""

    def __init__(self, tag: str) -> None:
        self.tag = tag


class _FakeRpcRequest:
    """Minimal request stub for invoking _rpc_http_handler directly."""

    def __init__(self, body: bytes = b"", headers: dict[str, str] | None = None) -> None:
        self.body = body
        self.headers = headers or {}
        self.request_id = 1


_EXPECTED_NEW_EXPORTS: tuple[str, ...] = (
    "Body",
    "BodyKwarg",
    "CookieParameter",
    "DIContext",
    "DIRegistry",
    "Dependency",
    "FromCookie",
    "FromHeader",
    "FromPath",
    "FromQuery",
    "HeaderParameter",
    "JSONBody",
    "KwargDefinition",
    "LayerParameters",
    "MsgPackBody",
    "NamedDependency",
    "ParameterKwarg",
    "PathParameter",
    "PreparedDIContext",
    "Provider",
    "ProviderKind",
    "ProviderPlan",
    "QueryParameter",
    "RawBody",
    "RequestBody",
    "SkipValidation",
    "State",
    "TypeDependency",
    "head",
    "options",
    "provide",
    "route",
)

_REMOVED_LEGACY_EXPORTS: tuple[str, ...] = (
    "Container",
    "DependencyGraph",
    "FromBody",
    "Inject",
    "Parameter",
    "Provide",
)


@pytest.mark.parametrize("target_module", [vertebra, vertebra.framework])
@pytest.mark.parametrize("symbol", _EXPECTED_NEW_EXPORTS)
def test_clean_break_exports_present(target_module: Any, symbol: str) -> None:
    """Top-level vertebra and vertebra.framework lazily export DI v3, State, and unified params."""
    assert symbol in target_module.__all__
    value = getattr(target_module, symbol)
    assert value is not None


@pytest.mark.parametrize("target_module", [vertebra, vertebra.framework])
@pytest.mark.parametrize("legacy_symbol", _REMOVED_LEGACY_EXPORTS)
def test_clean_break_legacy_di_exports_removed(target_module: Any, legacy_symbol: str) -> None:
    """Legacy DI v2 symbols are removed from vertebra and vertebra.framework."""
    assert legacy_symbol not in target_module.__all__
    assert not hasattr(target_module, legacy_symbol)


def test_framework_lazy_modules_includes_params() -> None:
    """vertebra.framework.__lazy_modules__ includes vertebra.framework.params."""
    assert "vertebra.framework.params" in vertebra.framework.__lazy_modules__


def test_state_subclass_contract_and_app_seed() -> None:
    """Vertebra wraps state in concrete State(dict) seeded at app scope alongside Vertebra."""
    state_cls = vertebra.State
    app = Vertebra(state={"k": 1})

    assert isinstance(app.state, state_cls)
    assert isinstance(app.state, dict)
    assert app.state["k"] == 1
    assert app.dependency_context is not None
    assert app.dependency_context.solve_sync(state_cls) is app.state
    assert app.dependency_context.solve_sync(Vertebra) is app

    app.state["k"] = 2
    assert app.dependency_context.solve_sync(state_cls)["k"] == 2


@pytest.mark.parametrize("is_async_gen", [False, True])
def test_root_app_singleton_shared_across_routes_and_closed_in_shutdown(is_async_gen: bool) -> None:
    """Two routes sharing an app-scoped generator instantiate it once and close it once on shutdown."""
    enters = 0
    exits = 0

    if is_async_gen:

        @provide(scope="app")
        async def make_resource() -> AsyncGenerator[_AppResource, None]:
            nonlocal enters, exits
            enters += 1
            try:
                yield _AppResource(f"async-{enters}")
            finally:
                exits += 1

    else:

        @provide(scope="app")
        def make_resource() -> Generator[_AppResource, None, None]:
            nonlocal enters, exits
            enters += 1
            try:
                yield _AppResource(f"sync-{enters}")
            finally:
                exits += 1

    @get("/first")
    async def first(res: TypeDependency[_AppResource]) -> str:
        return res.label

    @get("/second")
    async def second(res: TypeDependency[_AppResource]) -> str:
        return res.label

    app = Vertebra(route_handlers=[first, second], dependencies=[make_resource])

    async def _run() -> None:
        assert app.dependency_context is not None
        handlers = list(app._handlers.values())
        assert len(handlers) == 2

        resolved: list[_AppResource] = []
        for fn in handlers:
            wrapped = cast("Any", fn)
            assert wrapped.__vertebra_app_di_context__ is app.dependency_context
            route_registry: DIRegistry = wrapped.__vertebra_di_registry__
            req_idx: int = wrapped.__vertebra_request_scope_index__
            handler_idx: int = wrapped.__vertebra_handler_scope_index__
            assert isinstance(route_registry, DIRegistry)
            assert route_registry.is_frozen
            assert req_idx == 1
            assert handler_idx == 2
            async with (
                DIContext(
                    route_registry,
                    "request",
                    parent=app.dependency_context,
                    scope_index=req_idx,
                    allow_lazy_seeds=True,
                ) as req_ctx,
                DIContext(
                    route_registry,
                    "handler",
                    parent=req_ctx,
                    scope_index=handler_idx,
                    allow_lazy_seeds=True,
                ) as handler_ctx,
            ):
                resolved.append(await handler_ctx.solve(_AppResource))

        assert resolved[0] is resolved[1]
        assert enters == 1
        assert exits == 0

        await app.shutdown()
        assert exits == 1

        await app.shutdown()
        assert exits == 1

    asyncio.run(_run())


def test_sibling_routes_may_override_request_scope_without_divergence() -> None:
    """Two routes on different routers or controllers overriding a request provider succeed."""

    @provide(scope="request")
    def default_tenant() -> _RequestTenant:
        return _RequestTenant("default")

    @provide(scope="request")
    def alpha_tenant() -> _RequestTenant:
        return _RequestTenant("alpha")

    @provide(scope="request")
    def beta_tenant() -> _RequestTenant:
        return _RequestTenant("beta")

    @get("/info")
    async def route_a(tenant: TypeDependency[_RequestTenant]) -> str:
        return tenant.tenant

    router_a = Router("/a", route_handlers=[route_a], dependencies=[alpha_tenant])

    class BetaController(Controller):
        path = "/b"
        dependencies = [beta_tenant]

        @get("/info")
        async def route_b(self, tenant: TypeDependency[_RequestTenant]) -> str:
            return tenant.tenant

    app = Vertebra(route_handlers=[router_a, BetaController], dependencies=[default_tenant])
    assert len(app.routes) == 2

    async def _run() -> None:
        seen: list[str] = []
        for fn in app._handlers.values():
            route_registry: DIRegistry = cast("Any", fn).__vertebra_di_registry__
            async with DIContext(
                route_registry,
                "request",
                parent=app.dependency_context,
                allow_lazy_seeds=True,
            ) as req_ctx:
                tenant = await req_ctx.solve(_RequestTenant)
                seen.append(tenant.tenant)
        assert seen == ["alpha", "beta"]
        await app.shutdown()

    asyncio.run(_run())


def test_app_scope_override_on_route_divergence_policies() -> None:
    """di_check_graph_divergence warns by default, raises when 'raise', and respects False/ignore."""

    @provide(scope="app")
    def base_box() -> _AppConfigBox:
        return _AppConfigBox("base")

    @provide(scope="app")
    def alt_box() -> _AppConfigBox:
        return _AppConfigBox("alt")

    @provide(scope="app")
    def shared_service(box: TypeDependency[_AppConfigBox]) -> _DerivedAppService:
        return _DerivedAppService(box)

    @get("/ok")
    async def ok_route(svc: TypeDependency[_DerivedAppService]) -> str:
        return svc.box.value

    @get("/bad", dependencies=[alt_box])
    async def bad_route(svc: TypeDependency[_DerivedAppService]) -> str:
        return svc.box.value

    strict_app = Vertebra(dependencies=[base_box, shared_service], di_check_graph_divergence="raise")
    strict_app.register(ok_route)
    assert len(strict_app.routes) == 1
    with pytest.raises(DivergenceError):
        strict_app.register(bad_route)
    assert len(strict_app.routes) == 1

    warn_app = Vertebra(dependencies=[base_box, shared_service])
    assert warn_app.di_check_graph_divergence == "warn"
    warn_app.register(ok_route)
    with pytest.warns(DivergenceWarning):
        warn_app.register(bad_route)
    assert len(warn_app.routes) == 2

    ignored_app = Vertebra(
        dependencies=[base_box, shared_service],
        di_check_graph_divergence="raise",
        di_check_graph_divergence_ignore=(_AppConfigBox, _DerivedAppService),
    )
    ignored_app.register(ok_route)
    ignored_app.register(bad_route)
    assert len(ignored_app.routes) == 2

    disabled_app = Vertebra(dependencies=[base_box, shared_service], di_check_graph_divergence=False)
    disabled_app.register(ok_route)
    disabled_app.register(bad_route)
    assert len(disabled_app.routes) == 2


def test_layered_opt_parameters_and_type_encoders() -> None:
    """opt, parameters, and type_encoders merge outer-to-inner across App, Router, Controller, and Route."""

    def enc_app(v: Any) -> str:
        return f"app:{v}"

    def enc_router(v: Any) -> str:
        return f"router:{v}"

    def enc_route(v: Any) -> str:
        return f"route:{v}"

    class CustomA:
        pass

    class CustomB:
        pass

    class ItemsController(Controller):
        path = "/items"
        opt = {"layer": "controller", "ctrl_only": True}
        parameters = [QueryParameter("limit", ge=1, le=100)]
        type_encoders = {CustomB: enc_router}

        @get(
            "/list",
            opt={"layer": "route"},
            parameters=[QueryParameter("limit", le=50)],
            type_encoders={CustomA: enc_route},
        )
        def list_items(self) -> str:
            return "ok"

    router = Router(
        "/v1",
        route_handlers=[ItemsController],
        opt={"layer": "router", "router_only": 1},
        parameters=[HeaderParameter("X-Tenant", annotation=str, required=False)],
        type_encoders={CustomA: enc_router},
    )
    assert router.path == "/v1"

    app = Vertebra(
        route_handlers=[router],
        opt={"layer": "app", "app_only": "yes"},
        parameters=[HeaderParameter("X-Trace", annotation=str, required=False)],
        type_encoders={CustomA: enc_app},
    )
    resolved = app.routes[0]
    assert resolved.path == "/v1/items/list"
    assert resolved.opt == {
        "layer": "route",
        "app_only": "yes",
        "router_only": 1,
        "ctrl_only": True,
    }
    assert resolved.type_encoders[CustomA] is enc_route
    assert resolved.type_encoders[CustomB] is enc_router
    limit_kw = resolved.parameters.get("query", "limit")
    assert limit_kw is not None
    assert limit_kw.ge == 1
    assert limit_kw.le == 50
    assert resolved.parameters.get("header", "x-tenant") is not None
    assert resolved.parameters.get("header", "x-trace") is not None


def test_extend_dependencies_and_imperative_plugin_preserve_app_singletons() -> None:
    """Post-init extend_dependencies and imperative register(plugin) preserve existing app singletons."""
    builds = 0

    @provide(scope="app")
    def make_resource() -> _AppResource:
        nonlocal builds
        builds += 1
        return _AppResource(f"orig-{builds}")

    app = Vertebra(dependencies=[make_resource])
    assert app.dependency_context is not None
    original = app.dependency_context.solve_sync(_AppResource)
    assert builds == 1

    same_registry = app.extend_dependencies({})
    assert same_registry is app.dependency_registry

    @provide(scope="app")
    def make_ext_service() -> _PluginService:
        return _PluginService("extended")

    updated_registry = app.extend_dependencies([make_ext_service])
    assert updated_registry is app.dependency_registry
    assert app.dependency_context.solve_sync(_PluginService).tag == "extended"
    assert app.dependency_context.solve_sync(_AppResource) is original
    assert builds == 1

    class _DynamicDepPlugin(InitPlugin):
        def on_app_init(self, app_config: AppConfig) -> AppConfig:
            @provide(scope="app")
            def make_box() -> _AppConfigBox:
                return _AppConfigBox("from-plugin")

            app_config.dependencies[_AppConfigBox] = make_box
            return app_config

    app.register(_DynamicDepPlugin())
    assert app.dependency_context.solve_sync(_AppConfigBox).value == "from-plugin"
    assert app.dependency_context.solve_sync(_AppResource) is original
    assert builds == 1


def test_extend_dependencies_rejects_divergent_app_override() -> None:
    """extend_dependencies raises DivergenceError when overriding an app provider on an existing route."""

    @provide(scope="app")
    def box_v1() -> _AppConfigBox:
        return _AppConfigBox("v1")

    @provide(scope="app")
    def box_v2() -> _AppConfigBox:
        return _AppConfigBox("v2")

    @get("/box")
    async def read_box(box: TypeDependency[_AppConfigBox]) -> str:
        return box.value

    app = Vertebra(route_handlers=[read_box], dependencies=[box_v1], di_check_graph_divergence="raise")
    before_registry = app.dependency_registry

    with pytest.raises(DivergenceError):
        app.extend_dependencies([box_v2])

    assert app.dependency_registry is before_registry


@pytest.mark.parametrize("override_scope", ["request", "handler"])
def test_user_provider_overrides_builtin_principal_seed(override_scope: str) -> None:
    """User Principal provider replaces built-in seed and is excluded from validate_scope seed_keys."""

    def build_principal() -> Principal:
        return Principal(subject="test-token-placeholder")

    app = Vertebra(
        dependencies={Principal: Provider(build_principal, key=Principal, scope=override_scope)},
    )

    @get("/me")
    async def me(principal: TypeDependency[Principal]) -> str:
        return principal.subject

    app.register(me)

    provider = app.dependency_registry.providers[Principal]
    assert provider.is_seed is False
    assert provider.scope == override_scope
    assert app.dependency_registry.providers[Request].is_seed is True
    assert app.dependency_registry.providers[SecurityContext].is_seed is True

    async def _run() -> None:
        fn = cast("Any", next(iter(app._handlers.values())))
        route_registry: DIRegistry = fn.__vertebra_di_registry__
        req_idx: int = fn.__vertebra_request_scope_index__
        handler_idx: int = fn.__vertebra_handler_scope_index__
        async with (
            DIContext(
                route_registry,
                "request",
                parent=app.dependency_context,
                scope_index=req_idx,
                allow_lazy_seeds=True,
            ) as req_ctx,
            DIContext(
                route_registry,
                "handler",
                parent=req_ctx,
                scope_index=handler_idx,
                allow_lazy_seeds=True,
            ) as handler_ctx,
        ):
            resolved = await handler_ctx.solve(Principal)
            assert resolved.subject == "test-token-placeholder"
        await app.shutdown()

    asyncio.run(_run())


def test_custom_dependency_scopes_without_app_scope() -> None:
    """Omitting 'app' from dependency_scopes sets app_di_context to None and validates request root."""

    @provide(scope="request")
    def make_tenant() -> _RequestTenant:
        return _RequestTenant("no-app")

    @get("/tenant")
    async def read_tenant(tenant: TypeDependency[_RequestTenant]) -> str:
        return tenant.tenant

    app = Vertebra(
        route_handlers=[read_tenant],
        dependencies=[make_tenant],
        dependency_scopes=("request", "handler"),
    )

    assert app.dependency_context is None
    assert app.dependency_scopes == ("request", "handler")
    fn = cast("Any", next(iter(app._handlers.values())))
    assert fn.__vertebra_app_di_context__ is None
    assert fn.__vertebra_request_scope_index__ == 0
    assert fn.__vertebra_handler_scope_index__ == 1

    asyncio.run(app.shutdown())


def test_rpc_http_handler_typed_request_and_di_v3_resolution() -> None:
    """_rpc_http_handler annotates request: Request and shares app DI context with call_procedure."""
    enters = 0
    exits = 0

    @provide(scope="app")
    def make_resource() -> Generator[_AppResource, None, None]:
        nonlocal enters, exits
        enters += 1
        try:
            yield _AppResource(f"rpc-{enters}")
        finally:
            exits += 1

    @query()
    async def fetch_info(res: TypeDependency[_AppResource], request: Request | None = None) -> dict[str, Any]:
        return {"label": res.label, "has_request": request is not None}

    app = Vertebra(route_handlers=[fetch_info], dependencies=[make_resource])

    rpc_route = next(route for route in app.routes if route.path == "/_rpc/fetch_info" and route.method == "POST")
    hints = get_type_hints(inspect.unwrap(rpc_route.handler))
    assert hints["request"] is Request

    async def _run() -> None:
        direct_res = await app.call_procedure("fetch_info")
        assert direct_res == {"label": "rpc-1", "has_request": False}

        http_res = await rpc_route.handler(_FakeRpcRequest())
        assert http_res == {"label": "rpc-1", "has_request": True}

        assert enters == 1
        assert exits == 0

        await app.shutdown()
        assert exits == 1

    asyncio.run(_run())
