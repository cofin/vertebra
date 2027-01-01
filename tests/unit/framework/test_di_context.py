"""Unit tests for DI v3 DIContext runtime resolution, concurrency, and LIFO teardown."""

import asyncio
import contextvars
import inspect
import sqlite3
import threading
import time
from collections.abc import AsyncGenerator, Generator, MutableMapping
from concurrent.futures import ThreadPoolExecutor
from typing import Annotated, Any, cast

import msgspec
import pytest

from vertebra.di import (
    Dependency,
    DependencyKey,
    DIContext,
    DIContextClosedError,
    DIException,
    DIRegistrationError,
    DIRegistry,
    DIResolutionError,
    DIScopeError,
    DivergenceError,
    MissingSeedError,
    NamedDependency,
    Provider,
    ScopeMismatchError,
    TypeDependency,
)
from vertebra.di import _context as _di_context_mod
from vertebra.di._context import PreparedDIContext
from vertebra.framework.params import FromHeader, FromQuery, ParamKey
from vertebra.framework.plugins import MsgspecDIPlugin
from vertebra.typing import Empty

_TENANT_CTX: contextvars.ContextVar[str] = contextvars.ContextVar("di_test_tenant_ctx", default="unset")


class AppConfig:
    """Sample app-scoped configuration dependency."""

    def __init__(self, label: str = "prod") -> None:
        """Store configuration label."""
        self.label = label


class RequestSession:
    """Sample request-scoped session depending on AppConfig."""

    def __init__(self, config: TypeDependency[AppConfig], seq: int) -> None:
        """Store parent config and session sequence."""
        self.config = config
        self.seq = seq


class HandlerUnit:
    """Sample handler-scoped unit of work depending on RequestSession."""

    def __init__(self, session: TypeDependency[RequestSession], seq: int) -> None:
        """Store parent session and handler sequence."""
        self.session = session
        self.seq = seq


class SamplePrincipal:
    """Sample optional request-scoped seed type."""

    def __init__(self, token: str) -> None:
        """Store principal token."""
        self.token = token


class AppSeed:
    """Sample app-scoped seed type."""

    def __init__(self, env: str) -> None:
        """Store environment name."""
        self.env = env


def test_three_scope_hierarchy_sync_lifecycle_and_properties() -> None:
    """Verify app -> request -> handler contexts cache per scope and close at matching exits."""
    events: list[str] = []
    counts = {"app": 0, "request": 0, "handler": 0}

    def make_app() -> Generator[AppConfig, None, None]:
        counts["app"] += 1
        cfg = AppConfig(f"app-{counts['app']}")
        events.append(f"enter:{cfg.label}")
        try:
            yield cfg
        finally:
            events.append(f"exit:{cfg.label}")

    def make_request(cfg: TypeDependency[AppConfig]) -> Generator[RequestSession, None, None]:
        counts["request"] += 1
        session = RequestSession(cfg, counts["request"])
        events.append(f"enter:req-{session.seq}")
        try:
            yield session
        finally:
            events.append(f"exit:req-{session.seq}")

    def make_handler(session: TypeDependency[RequestSession]) -> Generator[HandlerUnit, None, None]:
        counts["handler"] += 1
        unit = HandlerUnit(session, counts["handler"])
        events.append(f"enter:hdl-{unit.seq}")
        try:
            yield unit
        finally:
            events.append(f"exit:hdl-{unit.seq}")

    registry = DIRegistry(
        "three_scope_sync",
        [
            Provider.seed(AppSeed, scope="app"),
            Provider(make_app, kind="type", scope="app"),
            Provider(make_request, kind="type", scope="request"),
            Provider(make_handler, kind="type", scope="handler"),
        ],
    ).freeze()

    app_seed = AppSeed("staging")
    with DIContext(registry, "app", seeds={AppSeed: app_seed}) as app_ctx:
        assert app_ctx.scope == "app"
        assert app_ctx.scope_index == 0
        assert app_ctx.registry is registry
        assert app_ctx.parent is None
        assert app_ctx.seeds[AppSeed] is app_seed

        seen_configs: list[AppConfig] = []
        seen_sessions: list[RequestSession] = []
        seen_units: list[HandlerUnit] = []

        for _ in range(2):
            with DIContext(registry, "request", parent=app_ctx) as req_ctx:
                assert req_ctx.scope == "request"
                assert req_ctx.scope_index == 1
                assert req_ctx.parent is app_ctx

                with DIContext(registry, "handler", parent=req_ctx) as hdl_ctx:
                    assert hdl_ctx.scope == "handler"
                    assert hdl_ctx.scope_index == 2
                    assert hdl_ctx.parent is req_ctx

                    unit_a = hdl_ctx.solve_sync(HandlerUnit)
                    unit_b = hdl_ctx.solve_sync(HandlerUnit)
                    assert unit_a is unit_b
                    seen_units.append(unit_a)
                    seen_sessions.append(unit_a.session)
                    seen_configs.append(unit_a.session.config)

                assert req_ctx.solve_sync(RequestSession) is seen_sessions[-1]

        assert seen_configs[0] is seen_configs[1]
        assert seen_sessions[0] is not seen_sessions[1]
        assert seen_units[0] is not seen_units[1]
        assert counts == {"app": 1, "request": 2, "handler": 2}
        assert "exit:app-1" not in events

    assert events == [
        "enter:app-1",
        "enter:req-1",
        "enter:hdl-1",
        "exit:hdl-1",
        "exit:req-1",
        "enter:req-2",
        "enter:hdl-2",
        "exit:hdl-2",
        "exit:req-2",
        "exit:app-1",
    ]


async def test_three_scope_hierarchy_async_and_solve_many() -> None:
    """Verify async resolution and solve_many across app, request, and handler scopes."""
    events: list[str] = []

    async def make_app() -> AsyncGenerator[AppConfig, None]:
        events.append("enter:app")
        try:
            yield AppConfig("async-app")
        finally:
            events.append("exit:app")

    async def make_request(cfg: TypeDependency[AppConfig]) -> AsyncGenerator[RequestSession, None]:
        events.append("enter:req")
        try:
            yield RequestSession(cfg, 1)
        finally:
            events.append("exit:req")

    async def make_handler(session: TypeDependency[RequestSession]) -> HandlerUnit:
        events.append("make:hdl")
        return HandlerUnit(session, 1)

    registry = DIRegistry(
        "three_scope_async",
        [
            Provider(make_app, kind="type", scope="app"),
            Provider(make_request, kind="type", scope="request"),
            Provider(make_handler, kind="type", scope="handler"),
        ],
    ).freeze()

    async with (
        DIContext(registry, "app") as app_ctx,
        DIContext(registry, "request", parent=app_ctx) as req_ctx,
        DIContext(registry, "handler", parent=req_ctx) as hdl_ctx,
    ):
        cfg, session, unit = await hdl_ctx.solve_many(AppConfig, RequestSession, HandlerUnit)
        assert unit.session is session
        assert session.config is cfg
        assert await hdl_ctx.solve_many() == ()

    assert events == ["enter:app", "enter:req", "make:hdl", "exit:req", "exit:app"]


async def test_strict_scope_enforcement_prevents_request_leak_into_app() -> None:
    """Resolving a request generator inside an app-only context raises ScopeMismatchError without leaking."""
    entered = False
    exited = False

    def make_request() -> Generator[str, None, None]:
        nonlocal entered, exited
        entered = True
        try:
            yield "req-value"
        finally:
            exited = True

    registry = DIRegistry(
        "strict_scope",
        [Provider(make_request, key="req_gen", scope="request")],
    ).freeze()

    with DIContext(registry, "app") as app_ctx:
        with pytest.raises(ScopeMismatchError):
            app_ctx.solve_sync("req_gen")
        with pytest.raises(ScopeMismatchError):
            await app_ctx.solve("req_gen")

    assert entered is False
    assert exited is False


def test_context_init_validation_and_prevalidated_scope_index() -> None:
    """Verify auto-freeze, scope validation errors, lazy seed guard, pre-validated scope_index, and closed errors."""
    unfrozen = DIRegistry("unfrozen", ())
    auto_ctx = DIContext(unfrozen, "app")
    assert unfrozen.is_frozen is True
    closed_before = auto_ctx.closed
    assert closed_before is False
    auto_ctx.close()
    closed_after = auto_ctx.closed
    assert closed_after is True

    registry = DIRegistry("init_val", ())
    registry.register_seed(SamplePrincipal, scope="request")
    registry.register(Provider(lambda: "ok", key="req_val", scope="request", sync_to_thread=False))
    registry.freeze()

    with pytest.raises(DIScopeError):
        DIContext(registry, "unknown_scope")

    with pytest.raises(DIScopeError):
        DIContext(registry, "request")

    with pytest.raises(DIRegistrationError):
        DIContext(registry, "app", seeds={SamplePrincipal: SamplePrincipal("test-token-placeholder")})

    with DIContext(registry, "app") as app_ctx:
        with pytest.raises(MissingSeedError) as missing_err:
            DIContext(registry, "request", parent=app_ctx)
        assert missing_err.value.key is SamplePrincipal
        assert missing_err.value.provider.scope == "request"

        with pytest.raises(DIScopeError):
            DIContext(registry, "handler", parent=app_ctx)

        req_ctx = DIContext(registry, "request", parent=app_ctx, allow_lazy_seeds=True)
        with pytest.raises(DIScopeError):
            req_ctx.solve_sync("req_val")
        req_ctx.__enter__()
        with pytest.raises(DIScopeError):
            DIContext(registry, "request", parent=req_ctx, allow_lazy_seeds=True)

        prevalidated_index = registry.validate_scope("request", parent_scope="app")
        with DIContext(
            registry,
            "request",
            parent=app_ctx,
            scope_index=prevalidated_index,
            allow_lazy_seeds=True,
        ) as fast_req_ctx:
            assert fast_req_ctx.scope_index == 1
            assert fast_req_ctx.solve_sync("req_val") == "ok"

        req_ctx.close()
        req_ctx.close()
        assert req_ctx.closed is True
        with pytest.raises(DIContextClosedError):
            req_ctx.solve_sync("req_val")
        with pytest.raises(DIContextClosedError):
            DIContext(registry, "handler", parent=req_ctx)


@pytest.mark.parametrize(
    ("supply_seed", "seed_value"),
    [
        (True, SamplePrincipal("test-token-placeholder")),
        (True, None),
        (False, None),
    ],
)
def test_seed_resolution_and_has_seed(supply_seed: bool, seed_value: Any) -> None:
    """Verify has_seed and seed lookup for present, None-valued, and absent runtime seeds."""

    def read_principal(principal: SamplePrincipal) -> SamplePrincipal | None:
        return principal

    registry = DIRegistry("seeds", ())
    registry.register_seed(SamplePrincipal, scope="request")
    registry.register(Provider(read_principal, key="read_principal", scope="handler", sync_to_thread=False))
    registry.freeze()

    seeds: dict[DependencyKey, Any] | None = {SamplePrincipal: seed_value} if supply_seed else None
    with (
        DIContext(registry, "app") as app_ctx,
        DIContext(registry, "request", parent=app_ctx, seeds=seeds, allow_lazy_seeds=True) as req_ctx,
        DIContext(registry, "handler", parent=req_ctx, allow_lazy_seeds=True) as hdl_ctx,
    ):
        assert app_ctx.has_seed(SamplePrincipal) is False
        assert req_ctx.has_seed(SamplePrincipal) is supply_seed
        assert hdl_ctx.has_seed(SamplePrincipal) is supply_seed

        if supply_seed:
            assert hdl_ctx.solve_sync("read_principal") is seed_value
        else:
            with pytest.raises(MissingSeedError):
                hdl_ctx.solve_sync("read_principal")


@pytest.mark.parametrize(
    ("request_params", "handler_params", "expected", "expect_error"),
    [
        ({("header", "x-tenant"): "acme"}, None, ("acme", 10), False),
        ({("header", "x-tenant"): "acme", ("query", "limit"): 25}, None, ("acme", 25), False),
        ({("header", "x-tenant"): "parent-co"}, {("header", "x-tenant"): "child-co"}, ("child-co", 10), False),
        ({("header", "x-tenant"): "acme", ("query", "limit"): None}, None, ("acme", None), False),
        ({}, None, None, True),
    ],
)
async def test_provider_request_param_forwarding_from_parent_and_defaults(
    request_params: dict[ParamKey, Any],
    handler_params: dict[ParamKey, Any] | None,
    expected: tuple[str, int | None] | None,
    expect_error: bool,
) -> None:
    """Verify request-parameter lookup walks ancestor contexts, applies defaults, and raises on missing required."""

    def read_tenant_and_limit(
        x_tenant: FromHeader[str],
        limit: FromQuery[int | None] = 10,
    ) -> tuple[str, int | None]:
        return (x_tenant, limit)

    registry = DIRegistry(
        "req_params",
        [Provider(read_tenant_and_limit, key="tenant_info", scope="handler", sync_to_thread=False)],
    ).freeze()

    async with (
        DIContext(registry, "app") as app_ctx,
        DIContext(registry, "request", parent=app_ctx, request_params=request_params) as req_ctx,
        DIContext(registry, "handler", parent=req_ctx, request_params=handler_params) as hdl_ctx,
    ):
        if expect_error:
            with pytest.raises(DIScopeError):
                hdl_ctx.solve_sync("tenant_info")
            with pytest.raises(DIScopeError):
                await hdl_ctx.solve("tenant_info")
        else:
            assert hdl_ctx.solve_sync("tenant_info") == expected
            assert await hdl_ctx.solve("tenant_info") == expected


def test_solve_sync_fast_pure_sync_chain_and_error_guards() -> None:
    """Verify zero-allocation solve_sync_fast delegates outer scopes, caches diamond deps, and rejects unsafe graphs."""
    app_calls = 0
    leaf_calls = 0
    uncached_calls = 0

    def make_app() -> AppConfig:
        nonlocal app_calls
        app_calls += 1
        return AppConfig(f"fast-{app_calls}")

    def make_leaf(cfg: TypeDependency[AppConfig], x_tenant: FromHeader[str]) -> str:
        nonlocal leaf_calls
        leaf_calls += 1
        return f"{cfg.label}:{x_tenant}:{leaf_calls}"

    def make_branch_a(leaf: Annotated[str, Dependency(key="leaf")]) -> str:
        return f"A({leaf})"

    def make_branch_b(leaf: Annotated[str, Dependency(key="leaf")]) -> str:
        return f"B({leaf})"

    def make_combined(
        a: Annotated[str, Dependency(key="branch_a")],
        b: Annotated[str, Dependency(key="branch_b")],
        principal: SamplePrincipal,
    ) -> str:
        return f"{a}+{b}+{principal.token}"

    def make_counter() -> int:
        nonlocal uncached_calls
        uncached_calls += 1
        return uncached_calls

    def make_gen() -> Generator[str, None, None]:
        yield "gen"

    async def make_async() -> str:
        return "async"

    registry = DIRegistry("fast_sync", ())
    registry.register_seed(SamplePrincipal, scope="request")
    registry.register_many(
        [
            Provider(make_app, kind="type", scope="app", sync_to_thread=False),
            Provider(make_leaf, key="leaf", scope="request", sync_to_thread=False),
            Provider(make_branch_a, key="branch_a", scope="request", sync_to_thread=False),
            Provider(make_branch_b, key="branch_b", scope="request", sync_to_thread=False),
            Provider(make_combined, key="combined", scope="request", sync_to_thread=False),
            Provider(make_counter, key="counter", scope="request", sync_to_thread=False),
            Provider(make_gen, key="gen_dep", scope="request"),
            Provider(make_async, key="async_dep", scope="request"),
        ]
    )
    registry.freeze()

    assert registry.is_pure_sync_no_gen(("combined",)) is True
    assert registry.is_pure_sync_no_gen(("gen_dep",)) is False
    assert registry.is_pure_sync_no_gen(("async_dep",)) is False

    with DIContext(registry, "app") as app_ctx:
        principal = SamplePrincipal("test-token-placeholder")
        cache: dict[DependencyKey, Any] = {}
        first = DIContext.solve_sync_fast(
            registry,
            1,
            "combined",
            parent=app_ctx,
            seeds={SamplePrincipal: principal},
            request_params={("header", "x-tenant"): "acme"},
            local_cache=cache,
        )
        assert first == "A(fast-1:acme:1)+B(fast-1:acme:1)+test-token-placeholder"
        assert app_calls == 1
        assert leaf_calls == 1

        second = DIContext.solve_sync_fast(
            registry,
            1,
            "combined",
            parent=app_ctx,
            seeds={SamplePrincipal: principal},
            request_params={("header", "x-tenant"): "acme"},
        )
        assert second == "A(fast-1:acme:2)+B(fast-1:acme:2)+test-token-placeholder"
        assert app_calls == 1
        assert leaf_calls == 2

        c1 = DIContext.solve_sync_fast(registry, 1, "counter", parent=app_ctx, local_cache=cache)
        c2 = DIContext.solve_sync_fast(registry, 1, "counter", parent=app_ctx, local_cache=cache)
        assert (c1, c2) == (1, 1)

        with pytest.raises(ScopeMismatchError):
            DIContext.solve_sync_fast(registry, 0, "leaf")
        with pytest.raises(ScopeMismatchError):
            DIContext.solve_sync_fast(registry, 1, AppConfig, parent=None)
        with pytest.raises(MissingSeedError):
            DIContext.solve_sync_fast(
                registry,
                1,
                "combined",
                parent=app_ctx,
                request_params={("header", "x-tenant"): "acme"},
            )
        with pytest.raises(DIScopeError):
            DIContext.solve_sync_fast(registry, 1, "leaf", parent=app_ctx)
        with pytest.raises(DIScopeError):
            DIContext.solve_sync_fast(registry, 1, "gen_dep", parent=app_ctx)
        with pytest.raises(DIScopeError):
            DIContext.solve_sync_fast(registry, 1, "async_dep", parent=app_ctx)


def test_rebind_registry_preserves_cache_and_teardowns_and_rejects_divergence() -> None:
    """Verify rebind_registry preserves solved app instances and teardowns while rejecting unfrozen or divergent graphs."""
    events: list[str] = []
    a_calls = 0

    def make_a() -> Generator[AppConfig, None, None]:
        nonlocal a_calls
        a_calls += 1
        cfg = AppConfig(f"A-{a_calls}")
        events.append("enter:A")
        try:
            yield cfg
        finally:
            events.append("exit:A")

    def make_b(a: TypeDependency[AppConfig]) -> str:
        return f"B({a.label})"

    provider_a = Provider(make_a, kind="type", scope="app")
    provider_b = Provider(make_b, key="provider_b", scope="app", sync_to_thread=False)
    base_registry = DIRegistry("base", [provider_a]).freeze()
    extended_registry = base_registry.merge([provider_b], name="extended").freeze()
    unfrozen_registry = base_registry.merge([provider_b], name="unfrozen")
    divergent_registry = DIRegistry(
        "divergent",
        [
            Provider(lambda: AppConfig("other"), key=AppConfig, scope="app", sync_to_thread=False),
            provider_b,
        ],
    ).freeze()

    with DIContext(extended_registry, "app") as app_ctx:
        first_a = app_ctx.solve_sync(AppConfig)
        assert first_a.label == "A-1"

        with pytest.raises(DIRegistrationError):
            app_ctx.rebind_registry(unfrozen_registry)
        with pytest.raises(DivergenceError):
            app_ctx.rebind_registry(divergent_registry)
        assert app_ctx.registry is extended_registry

        extended_v2 = extended_registry.merge(
            [Provider(lambda: "extra", key="extra", scope="app", sync_to_thread=False)],
            name="extended_v2",
        ).freeze()
        app_ctx.rebind_registry(extended_v2)
        assert app_ctx.registry is extended_v2

        second_a = app_ctx.solve_sync(AppConfig)
        assert second_a is first_a
        assert a_calls == 1
        assert app_ctx.solve_sync("provider_b") == "B(A-1)"
        assert app_ctx.solve_sync("extra") == "extra"

    assert events == ["enter:A", "exit:A"]
    with pytest.raises(DIContextClosedError):
        app_ctx.rebind_registry(extended_registry)


@pytest.mark.parametrize("async_close", [False, True])
async def test_reopen_closed_root_context_builds_fresh_instances_and_keeps_seeds(async_close: bool) -> None:
    """Verify reopen() lets a closed root context serve child scopes again with fresh app instances and kept seeds."""
    events: list[str] = []
    calls = 0

    def make_config() -> Generator[AppConfig, None, None]:
        nonlocal calls
        calls += 1
        label = f"A-{calls}"
        events.append(f"enter:{label}")
        try:
            yield AppConfig(label)
        finally:
            events.append(f"exit:{label}")

    registry = DIRegistry(
        "reopen",
        [
            Provider.seed("tenant", scope="app"),
            Provider(make_config, kind="type", scope="app"),
            Provider(lambda: "req", key="req_value", scope="request", sync_to_thread=False),
        ],
    ).freeze()
    app_ctx = DIContext(registry, "app", seeds={"tenant": "acme"})
    app_ctx.reopen()
    assert app_ctx.solve_sync(AppConfig).label == "A-1"

    for expected in ("A-1", "A-2", "A-3"):
        if expected != "A-1":
            app_ctx.reopen()
            assert not app_ctx.closed
        with DIContext(registry, "request", parent=app_ctx) as req_ctx:
            assert req_ctx.solve_sync(AppConfig).label == expected
            assert req_ctx.solve_sync("req_value") == "req"
        assert app_ctx.seeds["tenant"] == "acme"
        if async_close:
            await app_ctx.aclose()
        else:
            app_ctx.close()
        assert app_ctx.closed
        with pytest.raises(DIContextClosedError):
            DIContext(registry, "request", parent=app_ctx)

    assert events == ["enter:A-1", "exit:A-1", "enter:A-2", "exit:A-2", "enter:A-3", "exit:A-3"]


async def test_solve_sync_rejects_async_subgraph_and_sync_close_rejects_async_gen() -> None:
    """Verify solve_sync rejects direct or transitive async subgraphs and sync close rejects async generators."""

    async def make_async_leaf() -> str:
        return "async-leaf"

    def make_sync_wrapper(leaf: Annotated[str, Dependency(key="async_leaf")]) -> str:
        return f"wrapped:{leaf}"

    async def make_async_gen() -> AsyncGenerator[str, None]:
        yield "agen-val"

    sync_closed = False

    def make_sync_gen() -> Generator[str, None, None]:
        nonlocal sync_closed
        try:
            yield "sgen-val"
        finally:
            sync_closed = True

    registry = DIRegistry(
        "async_reject",
        [
            Provider(make_async_leaf, key="async_leaf", scope="request"),
            Provider(make_sync_wrapper, key="sync_wrapper", scope="request", sync_to_thread=False),
            Provider(make_async_gen, key="agen", scope="request"),
            Provider(make_sync_gen, key="sgen", scope="request"),
        ],
        scopes=("request",),
    ).freeze()

    ctx = DIContext(registry, "request")
    ctx.__enter__()
    with pytest.raises(DIScopeError):
        ctx.solve_sync("async_leaf")
    with pytest.raises(DIScopeError):
        ctx.solve_sync("sync_wrapper")
    with pytest.raises(DIScopeError):
        ctx.solve_sync("agen")

    assert await ctx.solve("sgen") == "sgen-val"
    assert await ctx.solve("agen") == "agen-val"
    with pytest.raises(DIScopeError):
        ctx.close()
    assert sync_closed is True


async def test_lifo_exception_propagation_across_sync_and_async_generators() -> None:
    """Verify LIFO exception throwing across mixed sync and async generators preserves exact unwind order."""
    events: list[str] = []

    def gen_a() -> Generator[str, None, None]:
        try:
            yield "A"
        except ValueError:
            events.append("A_err")
            raise

    async def gen_b() -> AsyncGenerator[str, None]:
        try:
            yield "B"
        except ValueError:
            events.append("B_err")
            raise

    registry = DIRegistry(
        "lifo",
        [
            Provider(gen_a, key="gen_a", scope="request"),
            Provider(gen_b, key="gen_b", scope="request"),
        ],
        scopes=("request",),
    ).freeze()

    with pytest.raises(ValueError, match="boom"):
        async with DIContext(registry, "request") as ctx:
            assert await ctx.solve("gen_a") == "A"
            assert await ctx.solve("gen_b") == "B"
            raise ValueError("boom")

    assert events == ["B_err", "A_err"]


@pytest.mark.parametrize("use_async", [False, True])
async def test_lifo_teardown_swallowed_exception_still_propagates_from_scope_exit(use_async: bool) -> None:
    """Verify a generator that swallows the body exception hides it from earlier generators but not from the caller."""
    events: list[str] = []

    def gen_a() -> Generator[str, None, None]:
        try:
            yield "A"
        except BaseException:
            events.append("A_err")
            raise
        else:
            events.append("A_clean")

    def sync_suppressor() -> Generator[str, None, None]:
        try:
            yield "B"
        except ValueError:
            events.append("B_suppressed")

    async def async_suppressor() -> AsyncGenerator[str, None]:
        try:
            yield "B"
        except ValueError:
            events.append("B_suppressed")

    registry = DIRegistry(
        "swallow",
        [
            Provider(gen_a, key="gen_a", scope="request"),
            Provider(async_suppressor if use_async else sync_suppressor, key="gen_b", scope="request"),
        ],
        scopes=("request",),
    ).freeze()

    body_exc = ValueError("swallow-me")
    with pytest.raises(ValueError, match="swallow-me") as raised:
        if use_async:
            async with DIContext(registry, "request") as ctx:
                assert await ctx.solve("gen_a") == "A"
                assert await ctx.solve("gen_b") == "B"
                raise body_exc
        else:
            with DIContext(registry, "request") as ctx:
                assert ctx.solve_sync("gen_a") == "A"
                assert ctx.solve_sync("gen_b") == "B"
                raise body_exc

    assert raised.value is body_exc
    assert events == ["B_suppressed", "A_err"]


@pytest.mark.parametrize("mode", ["sync", "async", "sync_via_async"])
async def test_double_yield_generator_raises_di_exception(mode: str) -> None:
    """Verify any generator yielding a second time during teardown is closed and raises DIException."""

    def bad_sync() -> Generator[int, None, None]:
        yield 1
        yield 2

    async def bad_async() -> AsyncGenerator[int, None]:
        yield 1
        yield 2

    provider = Provider(bad_async if mode == "async" else bad_sync, key="bad", scope="request")
    registry = DIRegistry("double_yield", [provider], scopes=("request",)).freeze()

    if mode == "sync":
        with pytest.raises(DIException, match="yielded more than once"), DIContext(registry, "request") as ctx:
            assert ctx.solve_sync("bad") == 1
    else:
        with pytest.raises(DIException, match="yielded more than once"):
            async with DIContext(registry, "request") as ctx:
                assert await ctx.solve("bad") == 1


@pytest.mark.parametrize("is_async", [False, True])
async def test_empty_generator_without_yield_raises_di_exception(is_async: bool) -> None:
    """Verify a generator provider returning without yielding raises DIException."""
    empty_values: tuple[int, ...] = ()

    def empty_sync() -> Generator[int, None, None]:
        yield from empty_values

    async def empty_async() -> AsyncGenerator[int, None]:
        for value in empty_values:
            yield value

    registry = DIRegistry(
        "empty_gen",
        [Provider(empty_async if is_async else empty_sync, key="empty", scope="request")],
        scopes=("request",),
    ).freeze()

    async with DIContext(registry, "request") as ctx:
        if is_async:
            with pytest.raises(DIException, match="did not yield"):
                await ctx.solve("empty")
        else:
            with pytest.raises(DIException, match="did not yield"):
                ctx.solve_sync("empty")


async def test_sync_to_thread_runs_off_main_thread_and_copies_contextvars() -> None:
    """Verify sync_to_thread callables and sync generators run off the main thread and copy ContextVars."""
    main_tid = threading.get_ident()
    outer_token = _TENANT_CTX.set("outer-tenant")
    teardown_seen: list[tuple[int, str, str]] = []

    def threaded_callable() -> tuple[int, str]:
        return (threading.get_ident(), _TENANT_CTX.get())

    def threaded_generator() -> Generator[tuple[int, str], None, None]:
        enter_tid = threading.get_ident()
        inner_token = _TENANT_CTX.set("inner-tenant")
        try:
            yield (enter_tid, _TENANT_CTX.get())
        finally:
            before_reset = _TENANT_CTX.get()
            _TENANT_CTX.reset(inner_token)
            after_reset = _TENANT_CTX.get()
            teardown_seen.append((threading.get_ident(), before_reset, after_reset))

    registry = DIRegistry(
        "threaded",
        [
            Provider(threaded_callable, key="threaded_fn", scope="request", sync_to_thread=True),
            Provider(threaded_generator, key="threaded_gen", scope="request"),
        ],
        scopes=("request",),
    ).freeze()

    try:
        async with DIContext(registry, "request") as ctx:
            fn_tid, fn_tenant = await ctx.solve("threaded_fn")
            assert fn_tid != main_tid
            assert fn_tenant == "outer-tenant"

            gen_tid, gen_tenant = await ctx.solve("threaded_gen")
            assert gen_tid != main_tid
            assert gen_tenant == "inner-tenant"
            assert _TENANT_CTX.get() == "inner-tenant"

        assert len(teardown_seen) == 1
        exit_tid, before_reset, after_reset = teardown_seen[0]
        assert exit_tid != main_tid
        assert before_reset == "inner-tenant"
        assert after_reset == "outer-tenant"
    finally:
        _TENANT_CTX.reset(outer_token)


@pytest.mark.parametrize("mode", ["sync", "async_separate_loops"])
def test_concurrent_app_scope_init_runs_once_across_eight_threads(mode: str) -> None:
    """Verify 8 threads behind a Barrier solving one app provider initialize it strictly once."""
    thread_count = 8
    barrier = threading.Barrier(thread_count)
    init_calls = 0
    init_lock = threading.Lock()
    results: list[Any] = [None] * thread_count

    def make_sync_app() -> object:
        nonlocal init_calls
        time.sleep(0.02)
        with init_lock:
            init_calls += 1
        return object()

    async def make_async_app() -> object:
        nonlocal init_calls
        await asyncio.sleep(0.02)
        with init_lock:
            init_calls += 1
        return object()

    provider = (
        Provider(make_async_app, key="shared_app", scope="app")
        if mode == "async_separate_loops"
        else Provider(make_sync_app, key="shared_app", scope="app", sync_to_thread=False)
    )
    registry = DIRegistry("concurrent_app", [provider]).freeze()
    with DIContext(registry, "app") as app_ctx:

        def worker(slot: int) -> None:
            barrier.wait(timeout=5.0)
            if mode == "async_separate_loops":
                results[slot] = asyncio.run(app_ctx.solve("shared_app"))
            else:
                results[slot] = app_ctx.solve_sync("shared_app")

        with ThreadPoolExecutor(max_workers=thread_count) as executor:
            futures = [executor.submit(worker, idx) for idx in range(thread_count)]
            for fut in futures:
                fut.result(timeout=10.0)

    assert init_calls == 1
    first = results[0]
    assert first is not None
    assert all(item is first for item in results)


async def test_concurrent_init_failure_recovers_without_wedging_waiters() -> None:
    """Verify a failed first provider init resets cell state to UNSET so subsequent callers recover."""
    attempts = 0

    async def flaky_app() -> str:
        nonlocal attempts
        attempts += 1
        await asyncio.sleep(0.01)
        if attempts == 1:
            raise RuntimeError("transient-startup-error")
        return f"recovered-{attempts}"

    registry = DIRegistry("flaky", [Provider(flaky_app, key="flaky", scope="app")]).freeze()

    async with DIContext(registry, "app") as app_ctx:
        with pytest.raises(RuntimeError, match="transient-startup-error"):
            await app_ctx.solve("flaky")
        assert await app_ctx.solve("flaky") == "recovered-2"
        assert await app_ctx.solve("flaky") == "recovered-2"
        assert attempts == 2


async def test_handler_scope_caches_within_context_and_isolates_siblings() -> None:
    """Verify providers always cache within their owning scope and instantiate fresh across sibling scopes."""
    events: list[str] = []
    counter = 0

    def make_scoped() -> Generator[str, None, None]:
        nonlocal counter
        counter += 1
        label = f"inst-{counter}"
        events.append(f"enter:{label}")
        try:
            yield label
        finally:
            events.append(f"exit:{label}")

    registry = DIRegistry("handler_cache", [Provider(make_scoped, key="scoped", scope="handler")]).freeze()

    async with DIContext(registry, "app") as app_ctx, DIContext(registry, "request", parent=app_ctx) as req_ctx:
        async with DIContext(registry, "handler", parent=req_ctx) as first_ctx:
            assert await first_ctx.solve("scoped") == "inst-1"
            assert await first_ctx.solve("scoped") == "inst-1"
        async with DIContext(registry, "handler", parent=req_ctx) as second_ctx:
            assert await second_ctx.solve("scoped") == "inst-2"

    assert events == ["enter:inst-1", "exit:inst-1", "enter:inst-2", "exit:inst-2"]


async def test_teardown_replacement_exception_and_direct_aclose_with_exc() -> None:
    """Verify independent LIFO teardown passes the original body exception to each generator and direct aclose works."""
    events: list[str] = []

    def gen_a() -> Generator[str, None, None]:
        try:
            yield "A"
        except RuntimeError:
            events.append("A_runtime")
            raise
        except ValueError:
            events.append("A_value")
            raise

    async def gen_b_replace() -> AsyncGenerator[str, None]:
        try:
            yield "B"
        except ValueError as err:
            events.append("B_replace")
            raise RuntimeError("cleanup-failed") from err

    async def gen_b_passthrough() -> AsyncGenerator[str, None]:
        try:
            yield "B"
        except ValueError:
            events.append("B_value")
            raise

    replace_registry = DIRegistry(
        "replace",
        [
            Provider(gen_a, key="gen_a", scope="request"),
            Provider(gen_b_replace, key="gen_b", scope="request"),
        ],
        scopes=("request",),
    ).freeze()

    with pytest.raises(RuntimeError, match="cleanup-failed"):
        async with DIContext(replace_registry, "request") as ctx:
            await ctx.solve_many("gen_a", "gen_b")
            raise ValueError("initial")

    assert events == ["B_replace", "A_value"]

    events.clear()
    passthrough_registry = DIRegistry(
        "passthrough",
        [
            Provider(gen_a, key="gen_a", scope="request"),
            Provider(gen_b_passthrough, key="gen_b", scope="request"),
        ],
        scopes=("request",),
    ).freeze()

    direct_ctx = DIContext(passthrough_registry, "request")
    direct_ctx.__enter__()
    await direct_ctx.solve_many("gen_a", "gen_b")
    await direct_ctx.aclose(ValueError("direct"))
    await direct_ctx.aclose(ValueError("ignored-second-close"))
    assert events == ["B_value", "A_value"]


class OptionalSeedCarrier(msgspec.Struct):
    """Sample msgspec.Struct depending on an optional seed and a default_factory field."""

    principal: SamplePrincipal | None = None
    tags: NamedDependency[list[str]] = msgspec.field(default_factory=list)


@pytest.mark.parametrize("supply_seed", [False, True])
async def test_optional_and_defaulted_seed_resolution_across_sync_async_and_fast(supply_seed: bool) -> None:
    """Optional and defaulted seed parameters fall back cleanly when absent from an active scope."""
    fallback = SamplePrincipal("fallback-token")

    def read_optional_default(principal: SamplePrincipal | None = None) -> str:
        return principal.token if principal is not None else "anonymous"

    def read_optional_no_default(principal: SamplePrincipal | None) -> str:
        return principal.token if principal is not None else "anonymous-union"

    def read_default_non_none(principal: SamplePrincipal = fallback) -> str:
        return principal.token

    def read_type_dep_optional(principal: TypeDependency[SamplePrincipal | None] = None) -> str:
        return principal.token if principal is not None else "anonymous-marker"

    registry = DIRegistry("opt_seeds", (), di_plugins=(MsgspecDIPlugin(),))
    registry.register_seed(SamplePrincipal, scope="request")
    registry.register_many(
        [
            Provider(read_optional_default, key="opt_default", scope="handler", sync_to_thread=False),
            Provider(read_optional_no_default, key="opt_union", scope="handler", sync_to_thread=False),
            Provider(read_default_non_none, key="default_fallback", scope="handler", sync_to_thread=False),
            Provider(read_type_dep_optional, key="opt_marker", scope="handler", sync_to_thread=False),
            Provider(OptionalSeedCarrier, key=OptionalSeedCarrier, scope="handler"),
        ]
    )
    registry.freeze()

    provided = SamplePrincipal("live-token")
    seeds: dict[DependencyKey, Any] | None = {SamplePrincipal: provided} if supply_seed else None

    async with (
        DIContext(registry, "app") as app_ctx,
        DIContext(registry, "request", parent=app_ctx, seeds=seeds, allow_lazy_seeds=True) as req_ctx,
        DIContext(registry, "handler", parent=req_ctx, allow_lazy_seeds=True) as hdl_ctx,
    ):
        expected_opt = "live-token" if supply_seed else "anonymous"
        expected_union = "live-token" if supply_seed else "anonymous-union"
        expected_fallback = "live-token" if supply_seed else "fallback-token"
        expected_marker = "live-token" if supply_seed else "anonymous-marker"

        assert hdl_ctx.solve_sync("opt_default") == expected_opt
        assert await hdl_ctx.solve("opt_default") == expected_opt
        assert hdl_ctx.solve_sync("opt_union") == expected_union
        assert await hdl_ctx.solve("opt_union") == expected_union
        assert hdl_ctx.solve_sync("default_fallback") == expected_fallback
        assert await hdl_ctx.solve("default_fallback") == expected_fallback
        assert hdl_ctx.solve_sync("opt_marker") == expected_marker
        assert await hdl_ctx.solve("opt_marker") == expected_marker

        carrier = await hdl_ctx.solve(OptionalSeedCarrier)
        assert carrier.principal is (provided if supply_seed else None)
        assert carrier.tags == []

        fast_val = DIContext.solve_sync_fast(registry, 2, "opt_default", parent=req_ctx)
        assert fast_val == expected_opt
        fast_carrier = DIContext.solve_sync_fast(registry, 2, OptionalSeedCarrier, parent=req_ctx)
        assert fast_carrier.principal is (provided if supply_seed else None)
        assert fast_carrier.tags == []


class FactorySeedCarrier(msgspec.Struct):
    """Struct whose seed-typed field declares a default_factory."""

    principal: SamplePrincipal = msgspec.field(default_factory=lambda: SamplePrincipal("factory-token"))


@pytest.mark.parametrize(
    ("supply_seed", "expected_token"),
    [
        pytest.param(False, "factory-token", id="absent-seed-runs-factory"),
        pytest.param(True, "live-token", id="seed-wins"),
    ],
)
async def test_default_factory_seed_field_runs_factory_only_when_seed_absent(
    supply_seed: bool, expected_token: str
) -> None:
    """A seed-typed field with default_factory is left out of the call when unseeded, so its factory runs."""
    registry = DIRegistry("factory_seed", (), di_plugins=(MsgspecDIPlugin(),))
    registry.register_seed(SamplePrincipal, scope="request")
    registry.register(Provider(FactorySeedCarrier, key=FactorySeedCarrier, scope="handler"))
    registry.freeze()
    seeds: dict[DependencyKey, Any] | None = {SamplePrincipal: SamplePrincipal("live-token")} if supply_seed else None

    async with (
        DIContext(registry, "app") as app_ctx,
        DIContext(registry, "request", parent=app_ctx, seeds=seeds, allow_lazy_seeds=True) as req_ctx,
        DIContext(registry, "handler", parent=req_ctx, allow_lazy_seeds=True) as sync_ctx,
        DIContext(registry, "handler", parent=req_ctx, allow_lazy_seeds=True) as async_ctx,
    ):
        assert sync_ctx.solve_sync(FactorySeedCarrier).principal.token == expected_token
        assert (await async_ctx.solve(FactorySeedCarrier)).principal.token == expected_token
        fast_carrier = DIContext.solve_sync_fast(registry, 2, FactorySeedCarrier, parent=req_ctx)
        assert fast_carrier.principal.token == expected_token


class _FactoryMarkedInit:
    """Class whose plugin-synthesized signature marks `tags` as factory-defaulted without a factory."""

    def __init__(self, tags: list[str]) -> None:
        self.tags = tags


class _FactoryMarkingPlugin:
    """DI plugin reporting an `Empty` default for a class that has no default factories."""

    def has_typed_init(self, type_: Any) -> bool:
        return type_ is _FactoryMarkedInit

    def get_typed_init(self, type_: Any) -> tuple[inspect.Signature, dict[str, Any]]:
        parameter = inspect.Parameter("tags", inspect.Parameter.KEYWORD_ONLY, default=Empty, annotation=list[str])
        return inspect.Signature([parameter]), {"tags": list[str]}


def test_plugin_signature_with_factory_default_and_no_factory_is_rejected() -> None:
    """A plugin signature that marks a parameter factory-defaulted must come with a factory to run."""
    registry = DIRegistry("factory_plugin", (), di_plugins=(_FactoryMarkingPlugin(),))
    registry.register(Provider(_FactoryMarkedInit, key=_FactoryMarkedInit, scope="app"))
    with pytest.raises(DIRegistrationError, match="factory-defaulted without a default factory"):
        registry.freeze()


def test_prepared_context_and_scope_auto_inference() -> None:
    """PreparedDIContext freezes registries, nests with PreparedDIContext parents, and infers scopes."""
    registry = DIRegistry(
        "prepared",
        [Provider(lambda: AppConfig("prepared"), key=AppConfig, scope="app", sync_to_thread=False)],
    )
    prepared_app = PreparedDIContext(registry)
    prepared_req = PreparedDIContext(registry, parent=prepared_app)
    prepared_hdl = PreparedDIContext(registry, parent=prepared_req)
    assert registry.is_frozen is True
    assert prepared_app.scope == "app"
    assert prepared_app.scope_index == 0
    assert prepared_req.scope == "request"
    assert prepared_req.scope_index == 1
    assert prepared_hdl.scope == "handler"
    assert prepared_hdl.scope_index == 2

    with (
        prepared_app.create() as app_ctx,
        prepared_req.create(parent=app_ctx) as req_ctx,
        prepared_hdl.create(parent=req_ctx) as hdl_ctx,
    ):
        assert app_ctx.scope == "app"
        assert req_ctx.scope == "request"
        assert hdl_ctx.scope == "handler"
        assert hdl_ctx.solve_sync(AppConfig).label == "prepared"
        with pytest.raises(DIScopeError):
            hdl_ctx.enter_nested()

    with prepared_app.create() as app_ctx:
        bound_req = PreparedDIContext(registry, parent=app_ctx)
        with bound_req.create() as req_ctx, req_ctx.enter_nested() as hdl_ctx:
            assert req_ctx.scope == "request"
            assert hdl_ctx.scope == "handler"


def test_atomic_seed_and_enter_nested_missing_seed_guard() -> None:
    """seed() validates all keys before mutating, rejects duplicates/closed contexts, and unlocks enter_nested()."""
    registry = DIRegistry("atomic_seed", ())
    registry.register_seed(SamplePrincipal, "request")
    registry.register_seed("trace_id", "request")
    registry.freeze()

    with DIContext(registry, "app") as app_ctx:
        with DIContext(registry, "request", parent=app_ctx, allow_lazy_seeds=True) as req_ctx:
            assert req_ctx.missing_seeds == frozenset({SamplePrincipal, "trace_id"})

            with pytest.raises(MissingSeedError):
                req_ctx.enter_nested()

            with pytest.raises(DIRegistrationError):
                req_ctx.seed({SamplePrincipal: SamplePrincipal("p1"), "undeclared": "x"})
            assert req_ctx.has_seed(SamplePrincipal) is False
            assert req_ctx.missing_seeds == frozenset({SamplePrincipal, "trace_id"})

            principal = SamplePrincipal("p1")
            req_ctx.seed({SamplePrincipal: principal})
            assert req_ctx.has_seed(SamplePrincipal) is True
            assert req_ctx.missing_seeds == frozenset({"trace_id"})

            with pytest.raises(DIRegistrationError):
                req_ctx.seed({"trace_id": "t1", SamplePrincipal: SamplePrincipal("dup")})
            assert req_ctx.has_seed("trace_id") is False

            req_ctx.seed({"trace_id": "t1"})
            assert req_ctx.missing_seeds == frozenset()
            with req_ctx.enter_nested() as hdl_ctx:
                assert hdl_ctx.get(SamplePrincipal) is principal
                assert hdl_ctx.get("trace_id") == "t1"

        with pytest.raises(DIContextClosedError):
            req_ctx.seed({})


async def test_get_has_solved_solve_arguments_and_inject() -> None:
    """Verify get, has_solved, solve_arguments, and inject including args/kwargs, DIContext, and sync_to_thread."""
    main_tid = threading.get_ident()

    def make_svc(cfg: TypeDependency[AppConfig]) -> str:
        return f"svc:{cfg.label}"

    registry = DIRegistry(
        "inject",
        [
            Provider(lambda: AppConfig("live"), key=AppConfig, scope="app", sync_to_thread=False),
            Provider(make_svc, key="svc", scope="request", sync_to_thread=False),
        ],
    )
    registry.freeze()

    def target_sync(
        prefix: str,
        svc: Annotated[str, Dependency("svc")],
        ctx: DIContext,
        x_tag: FromHeader[str],
        suffix: str = "end",
    ) -> tuple[str, str, str, str, int]:
        return (prefix, svc, f"{ctx.scope}:{x_tag}", suffix, threading.get_ident())

    async with (
        DIContext(registry, "app") as app_ctx,
        DIContext(registry, "request", parent=app_ctx, request_params={("header", "x-tag"): "v3"}) as req_ctx,
    ):
        assert app_ctx.has_solved(AppConfig) is False
        assert req_ctx.has_solved(AppConfig) is False
        with pytest.raises(DIResolutionError, match="has not been resolved"):
            req_ctx.get(AppConfig)

        with pytest.raises(DIResolutionError, match="does not declare"):
            await req_ctx.solve_arguments(target_sync, supplied=("nonexistent",))

        resolved_args = await req_ctx.solve_arguments(target_sync, supplied=("prefix",))
        assert resolved_args == {"svc": "svc:live", "ctx": req_ctx, "x_tag": "v3"}
        assert app_ctx.has_solved(AppConfig) is True
        assert req_ctx.has_solved(AppConfig) is False
        assert req_ctx.has_solved("svc") is True
        assert req_ctx.get(AppConfig).label == "live"

        prefix, svc, tag_info, suffix, tid = await req_ctx.inject(
            target_sync,
            args=("hello",),
            kwargs={"suffix": "done"},
            sync_to_thread=True,
        )
        assert (prefix, svc, tag_info, suffix) == ("hello", "svc:live", "request:v3", "done")
        assert tid != main_tid

        _, _, _, inline_suffix, inline_tid = await req_ctx.inject(
            target_sync,
            args=("hi",),
            kwargs={"suffix": "inline"},
            sync_to_thread=False,
        )
        assert inline_suffix == "inline"
        assert inline_tid == main_tid


@pytest.mark.parametrize("use_async", [False, True])
@pytest.mark.parametrize("include_base_exc", [False, True])
async def test_teardown_collects_multiple_errors_into_exception_group(
    use_async: bool,
    include_base_exc: bool,
) -> None:
    """Independent LIFO teardown runs all generators and groups multiple failures into (Base)ExceptionGroup."""
    closed: list[str] = []

    class _CustomBaseError(BaseException):
        pass

    def make_first() -> Generator[str, None, None]:
        try:
            yield "first"
        finally:
            closed.append("first")
            if include_base_exc:
                raise _CustomBaseError("base-fail")
            raise ValueError("first-fail")

    def make_second() -> Generator[str, None, None]:
        try:
            yield "second"
        finally:
            closed.append("second")
            raise RuntimeError("second-fail")

    registry = DIRegistry(
        "exc_group",
        [
            Provider(make_first, key="first", scope="request"),
            Provider(make_second, key="second", scope="request"),
        ],
        scopes=("request",),
    ).freeze()

    expected_group = BaseExceptionGroup if (use_async or include_base_exc) else ExceptionGroup
    with pytest.raises(expected_group) as exc_info:
        if use_async:
            async with DIContext(registry, "request") as ctx:
                await ctx.solve_many("first", "second")
        else:
            with DIContext(registry, "request") as ctx:
                ctx.solve_sync("first")
                ctx.solve_sync("second")

    assert closed == ["second", "first"]
    assert len(exc_info.value.exceptions) == 2
    assert isinstance(exc_info.value.exceptions[0], RuntimeError)
    assert isinstance(exc_info.value.exceptions[1], _CustomBaseError if include_base_exc else ValueError)


async def test_async_teardown_shields_remaining_generators_from_mid_teardown_cancel() -> None:
    """Cancelling the task mid-teardown finishes in-flight and earlier generators before propagating cancellation."""
    events: list[str] = []
    teardown_started = asyncio.Event()
    allow_finish = asyncio.Event()

    async def gen_first() -> AsyncGenerator[str, None]:
        try:
            yield "first"
        finally:
            await asyncio.sleep(0)
            events.append("exit:first")

    async def gen_second() -> AsyncGenerator[str, None]:
        try:
            yield "second"
        finally:
            teardown_started.set()
            await allow_finish.wait()
            events.append("exit:second")

    registry = DIRegistry(
        "cancel_shield",
        [
            Provider(gen_first, key="first", scope="request"),
            Provider(gen_second, key="second", scope="request"),
        ],
        scopes=("request",),
    ).freeze()

    async def runner() -> None:
        async with DIContext(registry, "request") as ctx:
            await ctx.solve_many("first", "second")

    task = asyncio.create_task(runner())
    await teardown_started.wait()
    task.cancel()
    await asyncio.sleep(0)
    allow_finish.set()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert events == ["exit:second", "exit:first"]


class _ForbiddenLock:
    """Test lock guard raising AssertionError if acquired on a lock-free fast path."""

    def __enter__(self) -> None:
        msg = "Lock must not be acquired on _CELL_READY fast path"
        raise AssertionError(msg)

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        return None


@pytest.mark.parametrize("cached_value", [AppConfig("ready"), None], ids=["instance", "none-value"])
async def test_lock_free_ready_cell_fast_path_skips_locks_sync_and_async(cached_value: Any) -> None:
    """Ready cells return cached values lock-free in _resolve_plan_sync and _resolve_plan_async."""
    sync_calls = 0
    async_calls = 0

    def make_sync() -> Any:
        nonlocal sync_calls
        sync_calls += 1
        return cached_value

    async def make_async() -> Any:
        nonlocal async_calls
        async_calls += 1
        return cached_value

    sync_provider = Provider(make_sync, key="sync_app", scope="app", sync_to_thread=False)
    async_provider = Provider(make_async, key="async_app", scope="app")
    registry = DIRegistry("lock_free", [sync_provider, async_provider]).freeze()

    async with DIContext(registry, "app") as app_ctx, DIContext(registry, "request", parent=app_ctx) as req_ctx:
        assert app_ctx.solve_sync("sync_app") is cached_value
        assert await app_ctx.solve("async_app") is cached_value
        assert sync_calls == 1
        assert async_calls == 1

        orig_ctx_lock = app_ctx._lock
        assert app_ctx._cells is not None
        sync_cell = app_ctx._cells[(sync_provider, registry.predecessors_of(sync_provider))]
        async_cell = app_ctx._cells[(async_provider, registry.predecessors_of(async_provider))]
        orig_sync_cond = sync_cell._cond
        orig_async_cond = async_cell._cond
        forbidden: Any = _ForbiddenLock()
        try:
            app_ctx._lock = forbidden
            sync_cell._cond = forbidden
            async_cell._cond = forbidden

            assert app_ctx.solve_sync("sync_app") is cached_value
            assert req_ctx.solve_sync("sync_app") is cached_value
            assert await app_ctx.solve("sync_app") is cached_value
            assert await req_ctx.solve("sync_app") is cached_value
            assert await app_ctx.solve("async_app") is cached_value
            assert await req_ctx.solve("async_app") is cached_value
        finally:
            app_ctx._lock = orig_ctx_lock
            sync_cell._cond = orig_sync_cond
            async_cell._cond = orig_async_cond

        assert sync_calls == 1
        assert async_calls == 1


@pytest.mark.parametrize("mode", ["sync", "async_separate_loops"])
def test_concurrent_reads_of_ready_app_provider_hit_lock_free_path(mode: str) -> None:
    """Eight threads concurrently reading a ready app-scoped provider observe the published value without locking."""
    thread_count = 8
    barrier = threading.Barrier(thread_count)
    init_calls = 0
    expected = AppConfig("published")
    results: list[Any] = [None] * thread_count

    def make_sync() -> AppConfig:
        nonlocal init_calls
        init_calls += 1
        return expected

    async def make_async() -> AppConfig:
        nonlocal init_calls
        init_calls += 1
        return expected

    provider = (
        Provider(make_async, key="ready_app", scope="app")
        if mode == "async_separate_loops"
        else Provider(make_sync, key="ready_app", scope="app", sync_to_thread=False)
    )
    registry = DIRegistry("ready_reads", [provider]).freeze()
    app_ctx = DIContext(registry, "app")
    app_ctx.__enter__()
    if mode == "async_separate_loops":
        assert asyncio.run(app_ctx.solve("ready_app")) is expected
    else:
        assert app_ctx.solve_sync("ready_app") is expected

    orig_ctx_lock = app_ctx._lock
    assert app_ctx._cells is not None
    cell = app_ctx._cells[(provider, registry.predecessors_of(provider))]
    orig_cell_cond = cell._cond
    forbidden: Any = _ForbiddenLock()
    app_ctx._lock = forbidden
    cell._cond = forbidden

    def worker(slot: int) -> None:
        barrier.wait(timeout=5.0)
        if mode == "async_separate_loops":
            results[slot] = asyncio.run(app_ctx.solve("ready_app"))
        else:
            results[slot] = app_ctx.solve_sync("ready_app")

    try:
        with ThreadPoolExecutor(max_workers=thread_count) as executor:
            futures = [executor.submit(worker, idx) for idx in range(thread_count)]
            for fut in futures:
                fut.result(timeout=10.0)
    finally:
        app_ctx._lock = orig_ctx_lock
        cell._cond = orig_cell_cond
        app_ctx.close()

    assert init_calls == 1
    assert all(item is expected for item in results)


async def test_outer_scope_seed_resolution_and_missing_or_mismatched_scope_errors() -> None:
    """Outer-scope seeds resolve from inner scopes and report owning scope or scope mismatch cleanly."""

    def read_app_seed(seed: AppSeed) -> str:
        return seed.env

    registry = DIRegistry("outer_seeds", ())
    registry.register_seed(AppSeed, scope="app")
    registry.register_seed(SamplePrincipal, scope="request")
    registry.register(Provider(read_app_seed, key="read_env", scope="request", sync_to_thread=False))
    registry.freeze()

    app_seed = AppSeed("production")
    async with (
        DIContext(registry, "app", seeds={AppSeed: app_seed}) as seeded_app,
        DIContext(registry, "request", parent=seeded_app, allow_lazy_seeds=True) as seeded_req,
    ):
        assert seeded_req.solve_sync("read_env") == "production"
        assert await seeded_req.solve("read_env") == "production"
        assert DIContext.solve_sync_fast(registry, 1, "read_env", parent=seeded_app) == "production"

    async with (
        DIContext(registry, "app", allow_lazy_seeds=True) as empty_app,
        DIContext(registry, "request", parent=empty_app, allow_lazy_seeds=True) as empty_req,
    ):
        with pytest.raises(MissingSeedError) as sync_err:
            empty_req.solve_sync("read_env")
        assert sync_err.value.provider.scope == "app"

        with pytest.raises(MissingSeedError) as async_err:
            await empty_req.solve("read_env")
        assert async_err.value.provider.scope == "app"

        with pytest.raises(MissingSeedError) as fast_err:
            DIContext.solve_sync_fast(registry, 1, "read_env", parent=empty_app)
        assert fast_err.value.provider.scope == "app"

    with pytest.raises(ScopeMismatchError, match="does not match"):
        DIContext.solve_sync_fast(registry, 1, "read_env", parent=None)

    with pytest.raises(DIScopeError, match="outermost scope 'app'"):
        DIContext(registry, "request", allow_lazy_seeds=True)

    with pytest.raises(ScopeMismatchError, match="does not match"):
        DIContext.solve_sync_fast(registry, 0, SamplePrincipal)


@pytest.mark.parametrize("close_mode", ["sync", "async"])
async def test_lazy_child_context_allocation_and_unused_close(close_mode: str) -> None:
    """Root DIContext allocates _lock eagerly; unused child request scope skips _lock, _cells, _values, and _teardown."""

    def make_req() -> str:
        return "req-val"

    registry = DIRegistry(
        "lazy_child",
        [Provider(make_req, key="req_dep", scope="request", sync_to_thread=False)],
    ).freeze()

    with DIContext(registry, "app") as app_ctx:
        assert app_ctx._lock is not None
        assert app_ctx._cells is None
        assert app_ctx._values is None
        assert app_ctx._teardown is None
        assert app_ctx.missing_seeds == frozenset()
        assert app_ctx.has_solved("req_dep") is False
        with pytest.raises(DIResolutionError):
            app_ctx.get("req_dep")

        req_ctx = DIContext(registry, "request", parent=app_ctx)
        req_ctx.__enter__()
        assert req_ctx._lock is None
        assert req_ctx._cells is None
        assert req_ctx._values is None
        assert req_ctx._teardown is None
        assert req_ctx.missing_seeds == frozenset()
        assert req_ctx.has_solved("req_dep") is False
        with pytest.raises(DIResolutionError):
            req_ctx.get("req_dep")

        if close_mode == "sync":
            req_ctx.close()
        else:
            await req_ctx.aclose()

        assert req_ctx.closed is True
        assert req_ctx._lock is None
        assert req_ctx._cells is None
        assert req_ctx._values is None
        assert req_ctx._teardown is None

        with pytest.raises(DIContextClosedError):
            req_ctx.solve_sync("req_dep")
        with pytest.raises(DIContextClosedError):
            await req_ctx.solve("req_dep")


def _raw_attr(ctx: DIContext, name: str) -> Any:
    """Read a private DIContext slot dynamically to avoid stale type narrowing across mutations."""
    return getattr(ctx, name)


def test_seed_drain_and_rebind_registry_compute_missing_seeds_lazily() -> None:
    """Lazy missing_seeds updates after seed() and rebind_registry() and blocks enter_nested(allow_lazy_seeds=False)."""
    registry_v1 = DIRegistry("v1", ())
    registry_v1.register_seed(AppSeed, scope="app")
    registry_v1.register_seed(SamplePrincipal, scope="request")
    registry_v1.freeze()

    registry_v2 = registry_v1.merge(
        [Provider(lambda: "extra", key="extra_dep", scope="request", sync_to_thread=False)],
        name="v2",
    ).freeze()

    with DIContext(registry_v1, "app", allow_lazy_seeds=True) as app_ctx:
        assert app_ctx.missing_seeds == frozenset({AppSeed})
        with pytest.raises(MissingSeedError):
            app_ctx.enter_nested(allow_lazy_seeds=False)

        app_ctx.seed({AppSeed: AppSeed("prod")})
        assert app_ctx.missing_seeds == frozenset()

        with DIContext(registry_v1, "request", parent=app_ctx, allow_lazy_seeds=True) as req_ctx:
            assert _raw_attr(req_ctx, "_lock") is None
            assert req_ctx.missing_seeds == frozenset({SamplePrincipal})
            with pytest.raises(MissingSeedError):
                req_ctx.enter_nested(allow_lazy_seeds=False)

            req_ctx.seed({SamplePrincipal: SamplePrincipal("test-token-placeholder")})
            assert _raw_attr(req_ctx, "_lock") is not None
            assert req_ctx.missing_seeds == frozenset()

            req_ctx.rebind_registry(registry_v2)
            assert req_ctx.missing_seeds == frozenset()
            assert req_ctx.solve_sync("extra_dep") == "extra"


@pytest.mark.parametrize("scope_kind", ["root", "child"])
def test_concurrent_solve_sync_initializes_once_on_root_and_child(scope_kind: str) -> None:
    """Concurrent solve_sync calls across threads lazily initialize lock/cells once on root and shared child scopes."""
    thread_count = 8
    barrier = threading.Barrier(thread_count)
    init_calls = 0
    count_lock = threading.Lock()
    target_scope = "app" if scope_kind == "root" else "session"

    def make_dep() -> AppConfig:
        nonlocal init_calls
        with count_lock:
            init_calls += 1
        return AppConfig(f"{scope_kind}-shared")

    registry = DIRegistry(
        "concurrent_solve",
        [Provider(make_dep, key="shared_dep", scope=target_scope, sync_to_thread=False)],
        scopes=("app", "session", "request", "handler"),
    ).freeze()
    app_ctx = DIContext(registry, "app")
    app_ctx.__enter__()
    target_ctx = app_ctx if scope_kind == "root" else DIContext(registry, "session", parent=app_ctx)
    if target_ctx is not app_ctx:
        target_ctx.__enter__()
    results: list[Any] = [None] * thread_count

    def worker(idx: int) -> None:
        barrier.wait(timeout=5.0)
        results[idx] = target_ctx.solve_sync("shared_dep")

    try:
        with ThreadPoolExecutor(max_workers=thread_count) as executor:
            futures = [executor.submit(worker, i) for i in range(thread_count)]
            for fut in futures:
                fut.result(timeout=10.0)
    finally:
        if target_ctx is not app_ctx:
            target_ctx.close()
        app_ctx.close()

    assert init_calls == 1
    assert all(item is results[0] for item in results)


@pytest.mark.parametrize("scope_kind", ["root", "child"])
def test_concurrent_close_vs_solve_sync_generator_never_leaks(scope_kind: str) -> None:
    """Racing close() against solve_sync() on a generator provider yields clean teardown or DIContextClosedError with zero leaks."""
    target_scope = "app" if scope_kind == "root" else "request"
    total_entered = 0
    total_exited = 0
    count_lock = threading.Lock()

    def make_gen() -> Generator[str, None, None]:
        nonlocal total_entered, total_exited
        with count_lock:
            total_entered += 1
        try:
            yield "resource"
        finally:
            with count_lock:
                total_exited += 1

    registry = DIRegistry("concurrent_close", [Provider(make_gen, key="gen_dep", scope=target_scope)]).freeze()

    for _ in range(25):
        app_ctx = DIContext(registry, "app")
        app_ctx.__enter__()
        target_ctx = app_ctx if scope_kind == "root" else DIContext(registry, "request", parent=app_ctx)
        if target_ctx is not app_ctx:
            target_ctx.__enter__()
        barrier = threading.Barrier(5)

        def solver(ctx: DIContext = target_ctx, sync_barrier: threading.Barrier = barrier) -> str | None:
            sync_barrier.wait(timeout=5.0)
            try:
                val: str = ctx.solve_sync("gen_dep")
            except DIContextClosedError:
                return None
            else:
                return val

        def closer(ctx: DIContext = target_ctx, sync_barrier: threading.Barrier = barrier) -> None:
            sync_barrier.wait(timeout=5.0)
            ctx.close()

        try:
            with ThreadPoolExecutor(max_workers=5) as executor:
                solve_futs = [executor.submit(solver) for _ in range(4)]
                close_fut = executor.submit(closer)
                close_fut.result(timeout=10.0)
                outcomes = [fut.result(timeout=10.0) for fut in solve_futs]
            assert all(item in (None, "resource") for item in outcomes)
            assert target_ctx.closed is True
        finally:
            if target_ctx is not app_ctx:
                target_ctx.close()
            app_ctx.close()

    assert total_entered == total_exited


def _assert_scope_cleared(scope: DIContext, key: object) -> None:
    assert scope.response_status is None
    assert scope.get_attachment(key) is None


def test_attachments_lazy_and_isolated() -> None:
    """Only writes allocate storage, and every scope owns its values."""
    key = object()
    with DIContext(DIRegistry("attachments", ())) as app:
        app.set_attachment(key, "shared")
        with app.enter_nested() as request:
            assert request.get_attachment(key, "absent") == "absent"
            assert request.pop_attachment(key) is None
            assert request._attachments is None
            assert request._teardown_callbacks is None
            request.set_attachment(key, "private")
            assert request.get_attachment(key) == "private"
            assert request.pop_attachment(key) == "private"
            assert request.get_attachment(key) is None
            request.set_attachment(key, "discard")
            request.response_status = 204
            assert request._lock is None
        _assert_scope_cleared(request, key)
        assert app.get_attachment(key) == "shared"
    assert app.get_attachment(key) is None


def test_concurrent_first_attachments_share_one_child_mapping() -> None:
    """Concurrent producers retain every key without allocating a child scope lock."""
    writers = 8
    start = threading.Barrier(writers)
    with DIContext(DIRegistry("concurrent_attach", ())) as app, app.enter_nested() as child:

        def attach(index: int) -> None:
            start.wait(timeout=5)
            child.set_attachment(index, str(index))

        with ThreadPoolExecutor(max_workers=writers) as pool:
            list(pool.map(attach, range(writers)))
        assert [child.get_attachment(i) for i in range(writers)] == [str(i) for i in range(writers)]
        assert child._lock is None
    assert child.get_attachment(0) is None


@pytest.mark.parametrize("mode", ["with", "async with", "close", "aclose"])
async def test_child_scope_teardown_callbacks_lifo(mode: str) -> None:
    """Callbacks see the scope's status and run before its generator providers."""
    events: list[str] = []

    def resource() -> Generator[int]:
        try:
            yield 42
        finally:
            events.append("provider cleanup")

    def record(ctx: DIContext, exc: BaseException | None) -> None:
        assert exc is None
        assert ctx.response_status == 201
        events.append(ctx.get_attachment("name"))

    registry = DIRegistry("callbacks", [Provider(resource, key="resource", scope="request")])
    with DIContext(registry) as app:
        request = app.enter_nested()
        request.add_teardown(record)
        request.add_teardown(lambda ctx, exc: events.append("last"))
        request.set_attachment("name", "first")
        request.response_status = 201
        if mode == "with":
            with request:
                assert request.solve_sync("resource") == 42
                assert not request.closed
        elif mode == "async with":
            async with request:
                assert request.solve_sync("resource") == 42
                assert not request.closed
        elif mode == "close":
            request.__enter__()
            assert request.solve_sync("resource") == 42
            request.close()
        else:
            request.__enter__()
            assert request.solve_sync("resource") == 42
            await request.aclose()
        request.close()
        _assert_scope_cleared(request, "name")
        assert events == ["last", "first", "provider cleanup"]
        with pytest.raises(DIContextClosedError):
            request.add_teardown(record)


@pytest.mark.parametrize("use_async", [True, False])
async def test_teardown_callback_receives_body_exception_and_runs_remaining(use_async: bool) -> None:
    """Callback failures preserve the original exception for every remaining callback."""
    seen: list[BaseException | None] = []
    error = ValueError("body")

    def fail(ctx: DIContext, exc: BaseException | None) -> None:
        seen.append(exc)
        raise RuntimeError("callback")

    def resource() -> Generator[int]:
        try:
            yield 1
        except ValueError as exc:
            seen.append(exc)
            raise

    ctx = DIContext(DIRegistry("callback_err", [Provider(resource, key="resource", scope="app")]))
    ctx.response_status = 409
    ctx.set_attachment("key", "value")
    ctx.add_teardown(lambda _, exc: seen.append(exc))
    ctx.add_teardown(fail)
    with pytest.raises(RuntimeError, match="callback"):
        if use_async:
            async with ctx:
                assert ctx.solve_sync("resource") == 1
                raise error
        else:
            with ctx:
                assert ctx.solve_sync("resource") == 1
                raise error
    assert seen == [error, error, error]
    _assert_scope_cleared(ctx, "key")
    ctx.reopen()
    ctx.close()
    assert len(seen) == 3


@pytest.mark.parametrize("is_async", [True, False])
@pytest.mark.filterwarnings("error")
def test_async_teardown_callback_in_sync_scope_raises_di_scope_error(is_async: bool) -> None:
    """Sync close rejects declared async callbacks and closes any unexpected coroutine."""
    results: list[Any] = []

    async def unexpected() -> None:
        pytest.fail("sync close ran an awaitable")

    def callback(ctx: DIContext, exc: BaseException | None) -> Any:
        results.append(unexpected())
        return results[-1]

    ctx = DIContext(DIRegistry("async_cb", ()))
    ctx.add_teardown(callback, is_async=is_async)
    with pytest.raises(DIScopeError, match="async DIContext teardown callback"):
        ctx.close()
    if is_async:
        assert not results
    else:
        assert inspect.getcoroutinestate(results[0]) == inspect.CORO_CLOSED


async def test_cancellation_when_callback_finishes_still_unwinds_the_scope() -> None:
    """A cancellation racing callback completion waits for all registered cleanup."""
    seen: list[str] = []

    async def cancel_close(ctx: DIContext, exc: BaseException | None) -> None:
        await asyncio.sleep(0)
        closing.cancel()
        seen.append("cancelled")

    ctx = DIContext(DIRegistry("cancel_cb", ()))
    ctx.response_status = 202
    ctx.add_teardown(lambda *_: seen.append("finished"))
    ctx.add_teardown(cancel_close, is_async=True)
    closing = asyncio.create_task(ctx.aclose())
    with pytest.raises(asyncio.CancelledError):
        await closing
    assert seen == ["cancelled", "finished"]
    assert ctx.response_status is None


def test_compiled_scope_owns_request_seeds_and_isolates_lazy_seeding() -> None:
    registry = DIRegistry("compiled_seeds", ())
    registry.register_seed(SamplePrincipal, scope="request")
    registry.freeze()
    principal = SamplePrincipal("alice")
    idx = registry.validate_scope("request", parent_scope="app")
    seeds: dict[DependencyKey, Any] = {SamplePrincipal: principal}
    with (
        DIContext(registry, "app") as app,
        DIContext._create_fast(registry, "request", idx, parent=app, seeds=seeds) as first,
        DIContext._create_fast(registry, "request", idx, parent=app) as second,
        DIContext._create_fast(registry, "request", idx, parent=app) as third,
    ):
        assert first._seeds is seeds
        assert first._seeds_view is None
        assert first.seeds[SamplePrincipal] is principal
        assert first.seeds is first.seeds
        with pytest.raises(TypeError):
            cast("MutableMapping[DependencyKey, Any]", first.seeds)[SamplePrincipal] = None
        second.seed(seeds)
        assert second.seeds[SamplePrincipal] is principal
        assert SamplePrincipal not in third.seeds


async def test_single_request_scopes_use_plain_dict_without_provider_cells() -> None:
    """Request and handler scopes store values in _values without allocating _ProviderCell and dedup async gathers."""
    async_calls = 0
    flaky_calls = 0

    def make_app() -> AppConfig:
        return AppConfig("app-cell")

    def make_req_sync() -> str:
        return "req-sync"

    async_started = asyncio.Event()
    async_release = asyncio.Event()

    async def make_req_async() -> object:
        nonlocal async_calls
        async_calls += 1
        async_started.set()
        await async_release.wait()
        return object()

    async def make_hdl_async() -> str:
        return "hdl-async"

    async def make_flaky() -> str:
        nonlocal flaky_calls
        flaky_calls += 1
        if flaky_calls == 1:
            msg = "transient"
            raise RuntimeError(msg)
        return "recovered"

    req_sync_prov = Provider(make_req_sync, key="req_sync", scope="request", sync_to_thread=False)
    hdl_async_prov = Provider(make_hdl_async, key="hdl_async", scope="handler")
    registry = DIRegistry(
        "single_req",
        [
            Provider(make_app, key="app_dep", scope="app", sync_to_thread=False),
            req_sync_prov,
            Provider(make_req_async, key="req_async", scope="request"),
            Provider(make_flaky, key="req_flaky", scope="request"),
            hdl_async_prov,
        ],
    ).freeze()

    async with (
        DIContext(registry, "app") as app_ctx,
        DIContext(registry, "request", parent=app_ctx) as req_ctx,
        DIContext(registry, "handler", parent=req_ctx) as hdl_ctx,
    ):
        assert app_ctx.solve_sync("app_dep").label == "app-cell"
        assert _raw_attr(app_ctx, "_cells") is not None
        assert _raw_attr(app_ctx, "_values") is None

        assert req_ctx.solve_sync("req_sync") == "req-sync"
        assert _raw_attr(req_ctx, "_cells") is None
        req_key = (req_sync_prov, registry.predecessors_of(req_sync_prov))
        assert _raw_attr(req_ctx, "_values") == {req_key: "req-sync"}
        assert req_ctx.has_solved("req_sync") is True
        assert req_ctx.get("req_sync") == "req-sync"

        pending = [
            asyncio.create_task(req_ctx.solve("req_async")),
            asyncio.create_task(req_ctx.solve("req_async")),
            asyncio.create_task(req_ctx.solve("req_async")),
        ]
        await asyncio.wait_for(async_started.wait(), timeout=2.0)
        async_release.set()
        first, second, third = await asyncio.gather(*pending)
        assert first is second is third
        assert async_calls == 1
        assert _raw_attr(req_ctx, "_cells") is None
        assert req_ctx.has_solved("req_async") is True
        assert req_ctx.get("req_async") is first

        assert await hdl_ctx.solve("hdl_async") == "hdl-async"
        assert _raw_attr(hdl_ctx, "_cells") is None
        hdl_key = (hdl_async_prov, registry.predecessors_of(hdl_async_prov))
        assert _raw_attr(hdl_ctx, "_values") == {hdl_key: "hdl-async"}

        with pytest.raises(RuntimeError, match="transient"):
            await req_ctx.solve("req_flaky")
        assert req_ctx.has_solved("req_flaky") is False
        assert await req_ctx.solve("req_flaky") == "recovered"
        assert flaky_calls == 2

    assert _raw_attr(req_ctx, "_values") is None
    assert _raw_attr(hdl_ctx, "_values") is None


def test_single_request_di_concurrent_values_init_and_setdefault_contention() -> None:
    """Concurrent sync/async solves share one _values dict and honor setdefault winners on contention."""

    def _make_sync_provider(idx: int) -> Provider:
        def _provide() -> str:
            return f"sync-{idx}"

        return Provider(_provide, key=f"s{idx}", scope="request", sync_to_thread=False)

    def _make_shared_obj() -> object:
        return object()

    providers: list[Provider] = [
        *(_make_sync_provider(idx) for idx in range(4)),
        Provider(_make_shared_obj, key="shared_sync", scope="request", sync_to_thread=False),
    ]

    def _make_async_provider(idx: int) -> Provider:
        async def _provide() -> str:
            return f"async-{idx}"

        return Provider(_provide, key=f"a{idx}", scope="request")

    providers.extend(_make_async_provider(idx) for idx in range(4))
    raced_calls = 0

    async def _make_raced() -> object:
        nonlocal raced_calls
        raced_calls += 1
        return object()

    providers.append(Provider(_make_raced, key="raced", scope="request"))
    registry = DIRegistry("concurrent_values", providers, scopes=("request",)).freeze()

    for _ in range(10):
        with DIContext(registry, "request") as req_ctx:
            barrier = threading.Barrier(8, timeout=5.0)

            def _solve_distinct(idx: int, ctx: DIContext = req_ctx, gate: threading.Barrier = barrier) -> Any:
                gate.wait(timeout=5.0)
                if idx < 4:
                    return ctx.solve_sync(f"s{idx}")
                return asyncio.run(ctx.solve(f"a{idx - 4}"))

            with ThreadPoolExecutor(max_workers=8) as pool:
                results = list(pool.map(_solve_distinct, range(8), timeout=5.0))
            assert results == [*(f"sync-{i}" for i in range(4)), *(f"async-{i}" for i in range(4))]
            values = _raw_attr(req_ctx, "_values")
            assert isinstance(values, dict)
            assert {cache_key[0].key for cache_key in values} == {
                *(f"s{i}" for i in range(4)),
                *(f"a{i}" for i in range(4)),
            }

    with DIContext(registry, "request") as shared_ctx:
        shared_barrier = threading.Barrier(8, timeout=5.0)

        def _solve_shared(_idx: int) -> object:
            shared_barrier.wait(timeout=5.0)
            return shared_ctx.solve_sync("shared_sync")

        with ThreadPoolExecutor(max_workers=8) as pool:
            shared_results = list(pool.map(_solve_shared, range(8), timeout=5.0))
        assert all(item is shared_results[0] for item in shared_results)

    winner = object()

    class _ContendedValues(dict[Any, Any]):
        def __init__(self) -> None:
            super().__init__()
            self._injected = False

        def setdefault(self, key: Any, default: Any = None) -> Any:
            if isinstance(key, tuple) and key[0].key == "raced" and not self._injected:
                self._injected = True
                super().__setitem__(key, winner)
                return winner
            return super().setdefault(key, default)

    async def _run_raced() -> None:
        async with DIContext(registry, "request") as ctx:
            object.__setattr__(ctx, "_values", _ContendedValues())
            assert await ctx.solve("raced") is winner
            assert raced_calls == 0

    asyncio.run(_run_raced())


async def test_sync_generator_teardown_uses_dedicated_executor_and_copies_contextvars() -> None:
    """Sync generator teardown finishes on a dedicated executor even when the default pool is saturated."""
    var: contextvars.ContextVar[str] = contextvars.ContextVar("dedicated_exec_var", default="before")
    outer_token = var.set("before")
    pool_worker_tids: list[int] = []
    enter_tids: list[int] = []
    teardown_tids: list[int] = []
    blocker_started = asyncio.Event()
    release_blocker = threading.Event()
    loop = asyncio.get_running_loop()

    def make_gen() -> Generator[str, None, None]:
        enter_tids.append(threading.get_ident())
        var.set("from-gen")
        try:
            yield "resource"
        finally:
            teardown_tids.append(threading.get_ident())

    def block_default_pool() -> None:
        pool_worker_tids.append(threading.get_ident())
        loop.call_soon_threadsafe(blocker_started.set)
        release_blocker.wait(timeout=5.0)

    registry = DIRegistry(
        "dedicated_teardown",
        [Provider(make_gen, key="gen", scope="request")],
        scopes=("request",),
    ).freeze()
    custom_pool = ThreadPoolExecutor(max_workers=1)
    loop.set_default_executor(custom_pool)
    ctx = DIContext(registry, "request")
    ctx.__enter__()
    blocker_future: asyncio.Future[None] | None = None
    try:
        assert await ctx.solve("gen") == "resource"
        assert var.get() == "from-gen"

        blocker_future = loop.run_in_executor(None, block_default_pool)
        await asyncio.wait_for(blocker_started.wait(), timeout=2.0)

        await asyncio.wait_for(ctx.aclose(), timeout=2.0)
        assert len(enter_tids) == 1
        assert teardown_tids == enter_tids
        assert teardown_tids[0] not in pool_worker_tids
    finally:
        release_blocker.set()
        if blocker_future is not None:
            await blocker_future
        custom_pool.shutdown(wait=True)
        var.reset(outer_token)


def test_predecessor_keyed_cache_isolation_across_child_registries() -> None:
    """Shared outer provider caches separately per predecessor tuple across divergent child registries."""

    def make_a(b: NamedDependency[str]) -> dict[str, str]:
        return {"b": b}

    shared_a = Provider(make_a, key="a", scope="app", sync_to_thread=False)
    b1 = Provider(lambda: "b1", key="b", scope="app", sync_to_thread=False)
    b2 = Provider(lambda: "b2", key="b", scope="app", sync_to_thread=False)
    reg_one = DIRegistry("one", [b1, shared_a]).freeze()
    reg_two = DIRegistry("two", [b2, shared_a]).freeze()

    with DIContext(reg_one, "app") as app_ctx:
        with DIContext(reg_one, "request", parent=app_ctx) as req_one:
            first = req_one.solve_sync("a")
        with DIContext(reg_two, "request", parent=app_ctx) as req_two:
            second = req_two.solve_sync("a")
        with DIContext(reg_one, "request", parent=app_ctx) as req_one_again:
            third = req_one_again.solve_sync("a")

    assert first == {"b": "b1"}
    assert second == {"b": "b2"}
    assert first is not second
    assert third is first


async def test_reentrancy_guard_and_exception_notes() -> None:
    """Dynamic resolution inside a provider raises DIResolutionError; create and teardown errors include __notes__."""
    holder: list[DIContext] = []

    def reentrant_sync() -> str:
        return cast("str", holder[0].solve_sync("leaf"))

    async def reentrant_async() -> str:
        return cast("str", await holder[0].solve("leaf"))

    def failing_teardown() -> Generator[str, None, None]:
        try:
            yield "ok"
        finally:
            msg = "teardown-boom"
            raise RuntimeError(msg)

    registry = DIRegistry(
        "reentrant",
        [
            Provider(lambda: "leaf-val", key="leaf", scope="request", sync_to_thread=False),
            Provider(reentrant_sync, key="bad_sync", scope="request", sync_to_thread=False),
            Provider(reentrant_async, key="bad_async", scope="request"),
            Provider(failing_teardown, key="bad_teardown", scope="request"),
        ],
        scopes=("request",),
    ).freeze()

    async with DIContext(registry, "request") as ctx:
        holder.append(ctx)
        with pytest.raises(DIResolutionError, match="inside the provider") as sync_exc:
            ctx.solve_sync("bad_sync")
        assert any("bad_sync" in note for note in sync_exc.value.__notes__)

        with pytest.raises(DIResolutionError, match="inside the provider") as async_exc:
            await ctx.solve("bad_async")
        assert any("bad_async" in note for note in async_exc.value.__notes__)

    with pytest.raises(RuntimeError, match="teardown-boom") as td_exc:
        async with DIContext(registry, "request") as td_ctx:
            assert await td_ctx.solve("bad_teardown") == "ok"
    assert any("tearing down dependency" in note and "bad_teardown" in note for note in td_exc.value.__notes__)


def test_out_of_order_parent_close_raises_di_scope_error() -> None:
    """Closing a parent DIContext before its child raises DIScopeError on both exits."""
    registry = DIRegistry("close_order", ()).freeze()
    app_ctx = DIContext(registry, "app")
    app_ctx.__enter__()
    req_ctx = DIContext(registry, "request", parent=app_ctx)
    req_ctx.__enter__()

    with pytest.raises(DIScopeError, match="reverse order"):
        app_ctx.close()
    with pytest.raises(DIScopeError, match="closed after its parent"):
        req_ctx.close()


def test_post_entry_registry_creation_rejected_for_nested_context() -> None:
    """Creating a new DIRegistry after entering the root DIContext prevents nesting it beneath that root."""
    base_reg = DIRegistry("base", ()).freeze()
    with DIContext(base_reg, "app") as app_ctx:
        late_reg = DIRegistry("late", ()).freeze()
        with pytest.raises(DIRegistrationError, match="created after"):
            DIContext(late_reg, "request", parent=app_ctx)


def test_prepared_context_create_validates_parent_and_ancestor_seeds() -> None:
    """PreparedDIContext.create validates missing/mismatched/out-of-order parents and ancestor lazy seeds."""
    reg = DIRegistry("prep", ()).freeze()
    prep_app = PreparedDIContext(reg, "app")
    prep_req = PreparedDIContext(reg, "request", parent=prep_app)
    with pytest.raises(DIScopeError, match="outermost scope"):
        prep_req.create()

    other_reg = DIRegistry("other", (), scopes=("app", "req")).freeze()
    with DIContext(other_reg, "app") as other_app, pytest.raises(DIScopeError, match="declares scopes"):
        prep_req.create(parent=other_app)

    prep_hdl = PreparedDIContext(reg, "handler", parent=prep_req)
    with DIContext(reg, "app") as app_ctx:
        with pytest.raises(DIScopeError, match="out of order"):
            prep_hdl.create(parent=app_ctx)
        late_reg = DIRegistry("late_prep", ()).freeze()
        prep_late_req = PreparedDIContext(late_reg, "request", parent=prep_app)
        with pytest.raises(DIRegistrationError, match="created after"):
            prep_late_req.create(parent=app_ctx)

    seeded_reg = DIRegistry("seeded", [Provider.seed("app_seed", scope="app")]).freeze()
    with (
        DIContext(seeded_reg, "app", allow_lazy_seeds=True) as seeded_app,
        DIContext(seeded_reg, "request", parent=seeded_app, allow_lazy_seeds=True) as seeded_req,
        pytest.raises(MissingSeedError),
    ):
        DIContext(seeded_reg, "handler", parent=seeded_req, allow_lazy_seeds=False)


def test_rebind_registry_advances_entered_at_for_nested_registries() -> None:
    """Rebinding an entered root DIContext permits child registries derived from the rebound registry."""
    base_reg = DIRegistry("base", ()).freeze()
    with DIContext(base_reg, "app") as app_ctx:
        extended = base_reg.merge(
            [Provider(lambda: "v1", key="cfg", scope="app", sync_to_thread=False)],
            name="ext",
        ).freeze()
        app_ctx.rebind_registry(extended)
        child_reg = extended.merge(
            [Provider(lambda: "r1", key="req", scope="request", sync_to_thread=False)],
            name="route",
        ).freeze()
        with DIContext(child_reg, "request", parent=app_ctx) as req_ctx:
            assert req_ctx.solve_sync("cfg") == "v1"
            assert req_ctx.solve_sync("req") == "r1"


async def test_sync_generator_teardown_clears_running_provider_slot() -> None:
    """Sync generator async teardown can resolve dependencies without false re-entrancy while enter still rejects it."""
    holder: list[DIContext] = []
    seen_teardown: list[str] = []

    def bad_enter() -> Generator[str, None, None]:
        holder[0].solve_sync("helper")
        yield "never"

    def good_gen() -> Generator[str, None, None]:
        try:
            yield "ok"
        finally:
            seen_teardown.append(holder[0].solve_sync("helper"))

    registry = DIRegistry(
        "sync_gen_slot",
        [
            Provider(lambda: "helped", key="helper", scope="app", sync_to_thread=False),
            Provider(bad_enter, key="bad", scope="request"),
            Provider(good_gen, key="good", scope="request"),
        ],
    ).freeze()

    async with DIContext(registry, "app") as app_ctx:
        holder.append(app_ctx)
        async with DIContext(registry, "request", parent=app_ctx) as req_ctx:
            with pytest.raises(DIResolutionError, match="inside the provider"):
                await req_ctx.solve("bad")
            assert await req_ctx.solve("good") == "ok"
    assert seen_teardown == ["helped"]


@pytest.mark.parametrize("close_sync", [False, True], ids=["async-close", "sync-close"])
async def test_sync_generator_async_preserves_thread_affinity_and_contextvar_resets(close_sync: bool) -> None:
    """Async-entered sync generators share one worker thread across enter/exit and propagate ContextVar resets."""
    unset_var: contextvars.ContextVar[str] = contextvars.ContextVar("di_unset_var")
    preset_var: contextvars.ContextVar[str] = contextvars.ContextVar("di_preset_var")
    after_var: contextvars.ContextVar[str] = contextvars.ContextVar("di_after_var", default="init")
    nested_var: contextvars.ContextVar[str] = contextvars.ContextVar("di_nested_var")
    preset_token = preset_var.set("outer")
    after_token = after_var.set("init")
    tids: list[int] = []

    def make_db() -> Generator[sqlite3.Connection, None, None]:
        tids.append(threading.get_ident())
        conn = sqlite3.connect(":memory:")
        tok_unset = unset_var.set("set-in-gen")
        tok_preset = preset_var.set("inner")
        tok_nested = nested_var.set("level-1")
        try:
            yield conn
        finally:
            tids.append(threading.get_ident())
            conn.close()
            unset_var.reset(tok_unset)
            preset_var.reset(tok_preset)
            nested_var.reset(tok_nested)
            after_var.set("cleaned")

    def make_child(db: NamedDependency[sqlite3.Connection]) -> Generator[int, None, None]:
        _ = db
        tok = nested_var.set("level-2")
        try:
            yield 1
        finally:
            nested_var.reset(tok)

    registry = DIRegistry(
        "affinity_and_ctxvars",
        [
            Provider(make_db, key="db", scope="request"),
            Provider(make_child, key="child", scope="request"),
        ],
        scopes=("request",),
    ).freeze()
    try:
        ctx = DIContext(registry, "request")
        ctx.__enter__()
        assert await ctx.solve("child") == 1
        assert unset_var.get() == "set-in-gen"
        assert preset_var.get() == "inner"
        assert nested_var.get() == "level-2"
        if close_sync:
            ctx.close()
        else:
            await ctx.aclose()
        assert len(tids) == 2
        assert tids[0] == tids[1]
        with pytest.raises(LookupError):
            unset_var.get()
        with pytest.raises(LookupError):
            nested_var.get()
        assert preset_var.get() == "outer"
        assert after_var.get() == "cleaned"
    finally:
        preset_var.reset(preset_token)
        after_var.reset(after_token)


def test_sharded_child_tracking_concurrent_requests_and_out_of_order_close() -> None:
    """Long-lived app scopes shard concurrent child tracking and still report all unclosed children."""
    registry = DIRegistry("sharded_children", ()).freeze()
    with DIContext(registry, "app") as app_ctx:
        assert app_ctx._child_shards is not None
        assert len(app_ctx._child_shards) == 64

        barrier = threading.Barrier(8)

        def worker(_idx: int) -> None:
            barrier.wait()
            for _ in range(25):
                with DIContext(registry, "request", parent=app_ctx) as req_ctx:
                    with DIContext(registry, "handler", parent=req_ctx):
                        pass
                    assert req_ctx._lock is None

        with ThreadPoolExecutor(max_workers=8) as pool:
            futures = [pool.submit(worker, idx) for idx in range(8)]
            for fut in futures:
                fut.result()

        leaked_a = DIContext(registry, "request", parent=app_ctx).__enter__()
        leaked_b = DIContext(registry, "request", parent=app_ctx).__enter__()
        try:
            with pytest.raises(DIScopeError) as exc_info:
                app_ctx.close()
            message = str(exc_info.value)
            assert repr(leaked_a) in message
            assert repr(leaked_b) in message
        finally:
            with pytest.raises(DIScopeError, match="after its parent"):
                leaked_a.close()
            with pytest.raises(DIScopeError, match="after its parent"):
                leaked_b.close()


def test_request_handler_nesting_keeps_request_lock_unallocated_and_checks_close_order() -> None:
    """Nesting a handler context inside a request scope avoids allocating req_ctx._lock and catches early close."""
    registry = DIRegistry(
        "req_lock_free",
        [Provider(lambda: "v", key="val", scope="request", sync_to_thread=False)],
    ).freeze()
    with DIContext(registry, "app") as app_ctx:
        with DIContext(registry, "request", parent=app_ctx) as req_ctx:
            assert req_ctx._lock is None
            assert req_ctx.solve_sync("val") == "v"
            assert req_ctx._lock is None
            with DIContext(registry, "handler", parent=req_ctx) as hdl_ctx:
                assert req_ctx._lock is None
                assert hdl_ctx.solve_sync("val") == "v"
            assert req_ctx._lock is None
        assert req_ctx._lock is None

        req_early = DIContext(registry, "request", parent=app_ctx).__enter__()
        hdl_open = DIContext(registry, "handler", parent=req_early).__enter__()
        try:
            with pytest.raises(DIScopeError, match=r"1 nested context\(s\)"):
                req_early.close()
        finally:
            with pytest.raises(DIScopeError, match="after its parent"):
                hdl_open.close()


async def test_sync_gen_overflow_is_bounded_and_releases_without_deadlock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Sync generator executor pool caps overflow executors and unblocks waiting tasks when slots release."""
    _di_context_mod._shutdown_sync_gen_pool()
    monkeypatch.setattr(_di_context_mod, "_SYNC_GEN_POOL_SHUTDOWN", False)
    monkeypatch.setattr(_di_context_mod, "_SYNC_GEN_IDLE_EXECUTORS", [])
    monkeypatch.setattr(_di_context_mod, "_MAX_SYNC_GEN_POOL_SIZE", 2)
    monkeypatch.setattr(_di_context_mod, "_MAX_SYNC_GEN_OVERFLOW_SIZE", 2)
    monkeypatch.setattr(_di_context_mod, "_SYNC_GEN_ACTIVE_POOL_COUNT", 0)
    monkeypatch.setattr(_di_context_mod, "_SYNC_GEN_ACTIVE_OVERFLOW_COUNT", 0)

    lock = threading.Lock()
    active = 0
    peak_active = 0
    all_four_in = asyncio.Event()
    release_first_wave = asyncio.Event()
    fifth_acquired = asyncio.Event()
    entered_count = 0

    def make_gen() -> Generator[int, None, None]:
        nonlocal active, peak_active
        with lock:
            active += 1
            peak_active = max(peak_active, active)
            current = active
        try:
            yield current
        finally:
            with lock:
                active -= 1

    registry = DIRegistry(
        "bounded_overflow",
        [Provider(make_gen, key="gen", scope="request")],
        scopes=("request",),
    ).freeze()

    async def hold_slot(idx: int) -> None:
        nonlocal entered_count
        async with DIContext(registry, "request") as ctx:
            await ctx.solve("gen")
            if idx < 4:
                entered_count += 1
                if entered_count == 4:
                    all_four_in.set()
                await release_first_wave.wait()
            else:
                fifth_acquired.set()

    wave_one = [asyncio.create_task(hold_slot(i)) for i in range(4)]
    await asyncio.wait_for(all_four_in.wait(), timeout=2.0)
    assert _di_context_mod._SYNC_GEN_ACTIVE_POOL_COUNT == 2
    assert _di_context_mod._SYNC_GEN_ACTIVE_OVERFLOW_COUNT == 2

    waiter_tasks = [asyncio.create_task(hold_slot(i)) for i in range(4, 6)]
    await asyncio.sleep(0.05)
    assert not fifth_acquired.is_set()

    cancelled_waiter = asyncio.create_task(hold_slot(6))
    await asyncio.sleep(0.02)
    cancelled_waiter.cancel()
    with pytest.raises(asyncio.CancelledError):
        await cancelled_waiter

    release_first_wave.set()
    await asyncio.wait_for(asyncio.gather(*wave_one, *waiter_tasks), timeout=2.0)

    assert peak_active <= 4
    assert _di_context_mod._SYNC_GEN_ACTIVE_POOL_COUNT == 0
    assert _di_context_mod._SYNC_GEN_ACTIVE_OVERFLOW_COUNT == 0
    _di_context_mod._shutdown_sync_gen_pool()
