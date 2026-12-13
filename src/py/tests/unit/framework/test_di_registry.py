"""Unit tests for DI v3 DIRegistry graph compilation, validation, and divergence checks."""

from __future__ import annotations

import functools
import inspect
from collections.abc import AsyncGenerator, Generator
from typing import Annotated, Any

import msgspec
import pytest

from vertebra.framework.di import DIContext, DIScopeError
from vertebra.framework.di._core import (
    DEFAULT_SCOPES,
    CaptiveDependencyError,
    CircularDependencyError,
    Dependency,
    DIRegistrationError,
    DivergenceError,
    DivergenceWarning,
    MissingProviderError,
    NamedDependency,
    Provider,
    ProviderKind,
    ScopeMismatchError,
    TypeDependency,
    provide,
)
from vertebra.framework.di._registry import (
    DIRegistry,
    ProviderPlan,
    ValueGraphDivergence,
    check_divergence,
    coerce_dependencies,
)
from vertebra.framework.params import Body, FromCookie, FromHeader, FromQuery, HeaderParameter, RequestBody
from vertebra.server._args import _can_solve_subgraph_sync_fast


class FakeRequest:
    """Sample framework request type registered as a request-scoped seed."""


class FakeAppState:
    """Sample framework state type registered as an app-scoped seed."""


class FakePrincipal:
    """Sample optional principal type registered as a request-scoped seed."""


class SampleRepo:
    """Sample repository service registered by type."""


class SampleService:
    """Sample service depending on SampleRepo."""

    def __init__(self, repo: TypeDependency[SampleRepo]) -> None:
        """Store injected repository."""
        self.repo = repo


class StructConfig(msgspec.Struct, frozen=True):
    """Sample msgspec.Struct provider inspected via DIPlugin."""

    repo: TypeDependency[SampleRepo]
    tenant: FromHeader[str]


class RecordingMsgspecDIPlugin:
    """MsgspecDIPlugin-shaped test plugin recording inspected struct types."""

    def __init__(self) -> None:
        """Initialize call log."""
        self.inspected: list[type[Any]] = []

    def has_typed_init(self, type_: Any) -> bool:
        """Return True for concrete msgspec.Struct subclasses."""
        return inspect.isclass(type_) and issubclass(type_, msgspec.Struct) and type_ is not msgspec.Struct

    def get_typed_init(self, type_: Any) -> tuple[inspect.Signature, dict[str, Any]]:
        """Synthesize an inspect.Signature and hint map from msgspec struct fields."""
        self.inspected.append(type_)
        parameters: list[inspect.Parameter] = []
        hints: dict[str, Any] = {}
        for field in msgspec.structs.fields(type_):
            default = field.default if field.default is not msgspec.NODEFAULT else inspect.Parameter.empty
            parameters.append(
                inspect.Parameter(
                    name=field.name,
                    kind=inspect.Parameter.POSITIONAL_OR_KEYWORD,
                    default=default,
                    annotation=field.type,
                )
            )
            hints[field.name] = field.type
        return inspect.Signature(parameters=parameters), hints


def _make_config() -> str:
    return "cfg"


def _make_db(cfg: Annotated[str, Dependency("config")]) -> str:
    return f"db:{cfg}"


def _make_repo() -> SampleRepo:
    return SampleRepo()


def _make_alt_repo() -> SampleRepo:
    return SampleRepo()


def _make_session(repo: TypeDependency[SampleRepo]) -> str:
    return f"session:{type(repo).__name__}"


def _make_alt_session(repo: TypeDependency[SampleRepo]) -> str:
    return f"alt-session:{type(repo).__name__}"


def _make_sync_gen() -> Generator[str, None, None]:
    yield "sync-gen"


async def _make_async_val() -> str:
    return "async-val"


async def _make_async_gen() -> AsyncGenerator[str, None]:
    yield "async-gen"


def test_mapping_and_sequence_registration_and_topological_freeze() -> None:
    """Mapping and sequence declarations coerce and freeze in dependency-first topological order."""
    mapping_reg = DIRegistry(
        {
            "db": Provider(_make_db, scope="request"),
            "config": Provider(_make_config, scope="app"),
        }
    ).freeze()

    assert mapping_reg.is_frozen is True
    assert mapping_reg.scopes == DEFAULT_SCOPES
    assert mapping_reg.topological_order.index("config") < mapping_reg.topological_order.index("db")

    db_plan = mapping_reg.get_plan("db")
    assert isinstance(db_plan, ProviderPlan)
    assert db_plan.key == "db"
    assert db_plan.scope_index == 1
    assert db_plan.dep_params == (("cfg", "config"),)
    assert db_plan.seed_params == ()
    assert db_plan.request_params == ()
    assert db_plan.default_params == ()
    assert db_plan.is_subgraph_async is False
    assert db_plan.is_subgraph_generator is False
    assert db_plan.requires_thread is False

    seq_reg = DIRegistry(
        [
            Provider(_make_repo, scope="app"),
            Provider(SampleService, scope="request"),
        ]
    ).freeze()

    assert seq_reg.topological_order.index(SampleRepo) < seq_reg.topological_order.index(SampleService)
    assert seq_reg.get_plan(SampleService).dep_params == (("repo", SampleRepo),)
    assert seq_reg.plans[SampleService] is seq_reg.get_plan(SampleService)


def test_coerce_dependencies_mapping_sequence_and_errors() -> None:
    """coerce_dependencies normalizes None, mappings, and Provider sequences while rejecting invalid entries."""
    assert coerce_dependencies(None) == {}

    from_map = coerce_dependencies({"a": _make_config, SampleRepo: Provider(_make_repo, scope="app")})
    assert set(from_map) == {"a", SampleRepo}
    assert from_map["a"].resolved_key == "a"
    assert from_map[SampleRepo].scope == "app"

    from_seq = coerce_dependencies([Provider(_make_config, key="a", scope="app")])
    assert list(from_seq) == ["a"]

    bad_value_map: Any = {"a": 123}
    bad_seq: Any = [_make_config]
    bad_str: Any = "not-a-sequence"
    with pytest.raises(DIRegistrationError):
        coerce_dependencies({"": _make_config})
    with pytest.raises(DIRegistrationError):
        coerce_dependencies(bad_value_map)
    with pytest.raises(DIRegistrationError):
        coerce_dependencies(bad_seq)
    with pytest.raises(DIRegistrationError):
        coerce_dependencies(bad_str)


def test_register_variants_and_immutability_after_freeze() -> None:
    """register supports key+callable, Provider, class shorthand, and rejects mutation after freeze."""
    reg = DIRegistry()
    p_repo = reg.register(Provider(_make_repo), scope="app")
    p_svc = reg.register(SampleService, scope="request")
    p_named = reg.register("cfg", _make_config, scope="app")
    assert p_repo.resolved_key is SampleRepo
    assert p_repo.scope == "app"
    assert p_svc.resolved_key is SampleService
    assert p_named.resolved_key == "cfg"

    with pytest.raises(DIRegistrationError):
        reg.get_plan("cfg")
    with pytest.raises(DIRegistrationError):
        reg.is_pure_sync_no_gen(["cfg"])
    with pytest.raises(DIRegistrationError):
        reg.collect_request_param_declarations(["cfg"])

    frozen = reg.freeze()
    assert frozen is reg
    assert reg.freeze() is reg

    with pytest.raises(DIRegistrationError):
        reg.register("other", _make_config)
    with pytest.raises(DIRegistrationError):
        reg.register_seed(FakeRequest)
    with pytest.raises(DIRegistrationError):
        reg.register_many({"other": _make_config})
    with pytest.raises(MissingProviderError):
        reg.get_plan("does-not-exist")


@pytest.mark.parametrize(
    ("bad_scopes",),
    [
        ((),),
        (("app", "app"),),
        (("app", ""),),
        ("app",),
    ],
)
def test_invalid_scopes_rejected(bad_scopes: Any) -> None:
    """Empty, duplicate, non-string, or string-as-sequence scopes raise DIRegistrationError."""
    with pytest.raises(DIRegistrationError):
        DIRegistry(scopes=bad_scopes)


def test_unknown_provider_scope_rejected() -> None:
    """Registering a provider or seed with a scope absent from registry scopes raises DIRegistrationError."""
    reg = DIRegistry(scopes=("app", "job"))
    with pytest.raises(DIRegistrationError):
        reg.register("cfg", Provider(_make_config, scope="request"))
    with pytest.raises(DIRegistrationError):
        reg.register_seed(FakeRequest, scope="request")
    with pytest.raises(DIRegistrationError):
        reg.register_many({"cfg": Provider(_make_config, scope="handler")})
    assert len(reg.providers) == 0


def test_cycle_detection_rejects_mutual_and_self_cycles() -> None:
    """freeze() detects mutual and self cycles via TopologicalSorter and raises CircularDependencyError."""

    def prov_a(b: Annotated[str, Dependency("b")]) -> str:
        return b

    def prov_b(a: Annotated[str, Dependency("a")]) -> str:
        return a

    reg = DIRegistry({"a": prov_a, "b": prov_b})
    with pytest.raises(CircularDependencyError) as exc_info:
        reg.freeze()

    assert "a" in exc_info.value.cycle
    assert "b" in exc_info.value.cycle
    assert "'a'" in str(exc_info.value)
    assert "'b'" in str(exc_info.value)
    assert reg.is_frozen is False

    def self_cycle(me: Annotated[str, Dependency("me")]) -> str:
        return me

    with pytest.raises(CircularDependencyError) as self_exc:
        DIRegistry({"me": self_cycle}).freeze()
    assert "me" in self_exc.value.cycle


def test_missing_provider_with_and_without_default() -> None:
    """Missing explicit dependencies raise MissingProviderError unless a default value is present."""

    def needs_missing(missing: NamedDependency[str]) -> str:
        return missing

    with pytest.raises(MissingProviderError) as exc_info:
        DIRegistry({"consumer": needs_missing}).freeze()
    assert exc_info.value.key == "missing"

    def optional_missing(missing: NamedDependency[str] = "fallback") -> str:
        return missing

    reg = DIRegistry({"consumer": optional_missing}).freeze()
    plan = reg.get_plan("consumer")
    assert plan.dep_params == ()
    assert plan.default_params == (("missing", "fallback"),)


@pytest.mark.parametrize(
    ("outer_scope", "inner_scope"),
    [
        ("app", "request"),
        ("app", "handler"),
        ("request", "handler"),
    ],
)
def test_captive_dependency_rejected(outer_scope: str, inner_scope: str) -> None:
    """Longer-lived providers cannot depend on narrower-scoped providers."""

    def inner() -> str:
        return "inner"

    def outer(dep: Annotated[str, Dependency("inner")]) -> str:
        return dep

    reg = DIRegistry(
        {
            "inner": Provider(inner, scope=inner_scope),
            "outer": Provider(outer, scope=outer_scope),
        }
    )
    with pytest.raises(CaptiveDependencyError) as exc_info:
        reg.freeze()

    assert exc_info.value.provider_key == "outer"
    assert exc_info.value.provider_scope == outer_scope
    assert exc_info.value.dependency_key == "inner"
    assert exc_info.value.dependency_scope == inner_scope
    assert outer_scope in str(exc_info.value)
    assert inner_scope in str(exc_info.value)


@pytest.mark.parametrize(
    ("annotation",),
    [
        (FromHeader[str],),
        (FromQuery[int],),
        (FromCookie[str],),
        (RequestBody[dict[str, Any]],),
        (Annotated[str, HeaderParameter("X-Api-Key")],),
        (Annotated[bytes, Body(media_type="application/octet-stream")],),
    ],
)
def test_app_scoped_provider_request_param_rejected_as_captive(annotation: Any) -> None:
    """App-scoped providers declaring request parameter markers fail with CaptiveDependencyError."""

    def bad_app_provider(value: Any) -> str:
        return str(value)

    bad_app_provider.__annotations__["value"] = annotation

    reg = DIRegistry({"bad": Provider(bad_app_provider, scope="app")})
    with pytest.raises(CaptiveDependencyError) as exc_info:
        reg.freeze()
    assert exc_info.value.provider_scope == "app"
    assert exc_info.value.dependency_scope == "request"


def test_app_scoped_provider_capturing_request_seed_rejected() -> None:
    """App-scoped providers cannot capture request-scoped framework seeds."""

    def bad_app(req: FakeRequest) -> str:
        return str(req)

    reg = DIRegistry({"bad": Provider(bad_app, scope="app")})
    reg.register_seed(FakeRequest, scope="request")

    with pytest.raises(CaptiveDependencyError) as exc_info:
        reg.freeze()
    assert exc_info.value.provider_scope == "app"
    assert exc_info.value.dependency_scope == "request"


def test_provider_request_params_and_transitive_collection() -> None:
    """Request/handler providers record request_params and collect_request_param_declarations walks diamond DAGs."""

    def tenant_provider(x_tenant: FromHeader[str]) -> str:
        return x_tenant

    def auth_provider(
        tenant: Annotated[str, Dependency("tenant")],
        token: Annotated[str, HeaderParameter("X-Auth-Token")] = "test-token-placeholder",
    ) -> str:
        return f"{tenant}:{token}"

    def audit_provider(
        tenant: Annotated[str, Dependency("tenant")],
        page: FromQuery[int] = 1,
    ) -> str:
        return f"{tenant}:{page}"

    def combined_provider(
        auth: Annotated[str, Dependency("auth")],
        audit: Annotated[str, Dependency("audit")],
    ) -> str:
        return f"{auth}|{audit}"

    reg = DIRegistry(
        {
            "tenant": Provider(tenant_provider, scope="request"),
            "auth": Provider(auth_provider, scope="request"),
            "audit": Provider(audit_provider, scope="handler"),
            "combined": Provider(combined_provider, scope="handler"),
        }
    ).freeze()

    tenant_plan = reg.get_plan("tenant")
    assert len(tenant_plan.request_params) == 1
    assert tenant_plan.request_params[0].location == "header"
    assert tenant_plan.request_params[0].wire_name == "x-tenant"

    collected = reg.collect_request_param_declarations(["combined"])
    keys = [decl.param_key for decl in collected]
    assert keys.count(("header", "x-tenant")) == 1
    assert ("header", "x-auth-token") in keys
    assert ("query", "page") in keys


def test_variadic_and_implicit_name_rejection() -> None:
    """Variadic signatures raise DIRegistrationError; unmarked parameters matching providers raise MissingProviderError."""

    def bad_args(*args: int) -> int:
        return len(args)

    def bad_kwargs(**kwargs: Any) -> int:
        return len(kwargs)

    with pytest.raises(DIRegistrationError):
        DIRegistry({"bad": bad_args}).freeze()
    with pytest.raises(DIRegistrationError):
        DIRegistry({"bad": bad_kwargs}).freeze()

    def implicit_named(db: str) -> str:
        return db

    with pytest.raises(MissingProviderError) as named_exc:
        DIRegistry({"db": _make_config, "svc": implicit_named}).freeze()
    assert named_exc.value.key == "db"

    def implicit_typed(repo: SampleRepo) -> SampleRepo:
        return repo

    with pytest.raises(MissingProviderError) as typed_exc:
        DIRegistry([Provider(_make_repo, scope="app"), Provider(implicit_typed, key="svc")]).freeze()
    assert typed_exc.value.key == "repo"


def test_framework_seed_resolution_without_dependency_marker() -> None:
    """Bare annotations matching registered is_seed=True providers populate seed_params."""

    def auth(
        req: FakeRequest,
        state: FakeAppState,
        principal: FakePrincipal | None = None,
        explicit_req: TypeDependency[FakeRequest | None] = None,
    ) -> tuple[Any, ...]:
        return (req, state, principal, explicit_req)

    reg = DIRegistry(
        [
            Provider.seed(FakeAppState, scope="app"),
            Provider.seed(FakeRequest, scope="request"),
            Provider.seed(FakePrincipal, scope="request"),
            Provider(auth, key="auth", scope="request"),
        ]
    ).freeze()

    plan = reg.get_plan("auth")
    assert plan.dep_params == ()
    assert plan.seed_params == (
        ("req", FakeRequest),
        ("state", FakeAppState),
        ("principal", FakePrincipal),
        ("explicit_req", FakeRequest),
    )
    assert reg.get_plan(FakeRequest).provider.is_seed is True


def test_validate_scope_ordering_and_seed_ownership() -> None:
    """validate_scope returns scope index and rejects unknown scopes, bad parent ordering, and wrong-scope seeds."""
    reg = DIRegistry()
    reg.register_seed(FakeAppState, scope="app")
    reg.register_seed(FakeRequest, scope="request")
    reg.register("cfg", _make_config, scope="app")
    reg.freeze()

    assert reg.validate_scope("app", seed_keys=[FakeAppState]) == 0
    assert reg.validate_scope("request", parent_scope="app", seed_keys=[FakeRequest]) == 1
    assert reg.validate_scope("handler", parent_scope="request") == 2
    assert reg.validate_scope("handler", parent_scope="app") == 2

    with pytest.raises(ScopeMismatchError):
        reg.validate_scope("unknown")
    with pytest.raises(ScopeMismatchError):
        reg.validate_scope("request", parent_scope="unknown")
    with pytest.raises(ScopeMismatchError):
        reg.validate_scope("app", parent_scope="request")
    with pytest.raises(ScopeMismatchError):
        reg.validate_scope("request", parent_scope="request")
    with pytest.raises(ScopeMismatchError):
        reg.validate_scope("app", seed_keys=[FakeRequest])
    with pytest.raises(ScopeMismatchError):
        reg.validate_scope("request", seed_keys=[FakeAppState])


def test_subgraph_flags_and_is_pure_sync_no_gen() -> None:
    """Async, generator, and sync_to_thread flags propagate transitively and gate is_pure_sync_no_gen."""

    def sync_consumer(cfg: Annotated[str, Dependency("cfg")]) -> str:
        return cfg

    def async_consumer(val: Annotated[str, Dependency("async_val")]) -> str:
        return val

    def gen_consumer(val: Annotated[str, Dependency("sync_gen")]) -> str:
        return val

    def thread_consumer(val: Annotated[str, Dependency("threaded")]) -> str:
        return val

    def async_gen_consumer(val: Annotated[str, Dependency("async_gen")]) -> str:
        return val

    reg = DIRegistry(
        {
            "cfg": Provider(_make_config, scope="app"),
            "sync_consumer": Provider(sync_consumer, scope="request"),
            "async_val": Provider(_make_async_val, scope="request"),
            "async_consumer": Provider(async_consumer, scope="handler"),
            "sync_gen": Provider(_make_sync_gen, scope="request"),
            "gen_consumer": Provider(gen_consumer, scope="handler"),
            "async_gen": Provider(_make_async_gen, scope="request"),
            "async_gen_consumer": Provider(async_gen_consumer, scope="handler"),
            "threaded": provide(key="threaded", scope="request", sync_to_thread=True)(_make_config),
            "thread_consumer": Provider(thread_consumer, scope="handler"),
        }
    ).freeze()

    assert reg.is_pure_sync_no_gen([]) is True
    assert reg.is_pure_sync_no_gen(["cfg", "sync_consumer"]) is True
    assert reg.is_pure_sync_no_gen(["async_consumer"]) is False
    assert reg.is_pure_sync_no_gen(["gen_consumer"]) is False
    assert reg.is_pure_sync_no_gen(["async_gen_consumer"]) is False
    assert reg.is_pure_sync_no_gen(["thread_consumer"]) is False

    assert reg.get_plan("async_consumer").is_subgraph_async is True
    assert reg.get_plan("async_consumer").is_subgraph_generator is False
    assert reg.get_plan("gen_consumer").is_subgraph_generator is True
    assert reg.get_plan("gen_consumer").is_subgraph_async is False
    assert reg.get_plan("async_gen_consumer").is_subgraph_async is True
    assert reg.get_plan("async_gen_consumer").is_subgraph_generator is True
    assert reg.get_plan("thread_consumer").requires_thread is True
    assert reg.get_plan("thread_consumer").is_subgraph_async is False


def test_check_divergence_app_vs_request_scopes() -> None:
    """shared_scopes=('app',) permits sibling request overrides while rejecting app-scope divergence."""
    base = DIRegistry(
        {
            SampleRepo: Provider(_make_repo, scope="app"),
            "session": Provider(_make_session, scope="request"),
            "handler_dep": Provider(_make_config, scope="handler"),
        }
    ).freeze()

    route_a = base.merge({"session": Provider(_make_session, scope="request")}).freeze()
    route_b = base.merge({"session": Provider(_make_alt_session, scope="request")}).freeze()

    route_a.check_divergence(route_b, shared_scopes=("app",))

    with pytest.raises(DivergenceError) as req_div:
        route_a.check_divergence(route_b)
    assert req_div.value.provider_key == "session"
    assert req_div.value.scope == "request"

    route_c = base.merge({SampleRepo: Provider(_make_alt_repo, scope="app")}).freeze()
    with pytest.raises(DivergenceError) as app_div:
        route_a.check_divergence(route_c, shared_scopes=("app",))
    assert app_div.value.provider_key is SampleRepo
    assert app_div.value.scope == "app"

    extended = base.merge({"new_app_dep": Provider(_make_config, scope="app")}).freeze()
    extended.check_divergence(base, shared_scopes=("app",))

    rescoped = base.merge({SampleRepo: Provider(_make_repo, scope="request")}).freeze()
    with pytest.raises(DivergenceError):
        base.check_divergence(rescoped, shared_scopes=("app",))


def test_check_divergence_transitive_and_validation_errors() -> None:
    """Transitive app dependency divergence is detected; unfrozen or invalid shared_scopes raise."""

    def app_wrapper(repo: TypeDependency[SampleRepo]) -> str:
        return type(repo).__name__

    reg_a = DIRegistry(
        {
            SampleRepo: Provider(_make_repo, scope="app"),
            "wrapper": Provider(app_wrapper, scope="app"),
            "req": Provider(_make_session, scope="request"),
        }
    ).freeze()

    reg_b = DIRegistry(
        {
            SampleRepo: Provider(_make_alt_repo, scope="app"),
            "wrapper": Provider(app_wrapper, scope="app"),
            "req": Provider(_make_session, scope="request"),
        }
    ).freeze()

    with pytest.raises(DivergenceError) as exc_info:
        reg_a.check_divergence(reg_b, shared_scopes=("request",))
    assert exc_info.value.provider_key == "req"
    assert exc_info.value.scope == "request"

    unfrozen = DIRegistry()
    with pytest.raises(DIRegistrationError):
        reg_a.check_divergence(unfrozen)
    bad_shared: Any = "app"
    with pytest.raises(DIRegistrationError):
        reg_a.check_divergence(reg_a, shared_scopes=bad_shared)
    with pytest.raises(ScopeMismatchError):
        reg_a.check_divergence(reg_a, shared_scopes=("nonexistent",))


def test_registry_name_get_provider_register_callable_check_target_and_module_divergence() -> None:
    """DIRegistry supports name, get_provider, register_callable, check_target, and module-level check_divergence."""
    reg_a = DIRegistry(name="route_a")
    assert reg_a.name == "route_a"
    assert reg_a.get_provider(SampleRepo) is None
    reg_a.register_callable(_make_repo, scope="app")
    reg_a.register_callable(_make_session, key="session", scope="request")
    assert reg_a.get_provider(SampleRepo) is not None
    reg_a.freeze()

    def good_handler(session: NamedDependency[str], repo: TypeDependency[SampleRepo]) -> str:
        return f"{session}:{repo}"

    def bad_missing(missing: NamedDependency[str]) -> str:
        return missing

    def bad_captive(session: NamedDependency[str]) -> str:
        return session

    checked = reg_a.check_target(good_handler, scope="handler")
    assert len(checked.parameters) == 2
    with pytest.raises(MissingProviderError):
        reg_a.check_target(bad_missing, scope="handler")
    with pytest.raises(CaptiveDependencyError):
        reg_a.check_target(bad_captive, scope="app")

    reg_b = DIRegistry({SampleRepo: Provider(_make_alt_repo, scope="app")}, name="route_b").freeze()
    findings = check_divergence((reg_a, reg_b), shared_scopes=("app",))
    assert len(findings) == 1
    assert isinstance(findings[0], ValueGraphDivergence)
    assert findings[0].left_registry == "route_a"
    assert findings[0].right_registry == "route_b"
    assert findings[0].key is SampleRepo
    assert check_divergence((reg_a, reg_b), shared_scopes=("app",), ignore=(SampleRepo,)) == ()

    with pytest.warns(DivergenceWarning):
        check_divergence((reg_a, reg_b), shared_scopes=("app",), on_divergence="warn")
    with pytest.raises(DivergenceError):
        check_divergence((reg_a, reg_b), shared_scopes=("app",), on_divergence="raise")


def test_di_plugin_integration_and_merge_deduplication() -> None:
    """DIPlugin inspects msgspec.Struct providers during freeze and deduplicates across merge."""
    plugin = RecordingMsgspecDIPlugin()
    base = DIRegistry(
        [Provider(_make_repo, scope="app")],
        di_plugins=[plugin],
    )
    child = base.merge(
        [Provider(StructConfig, scope="request")],
        di_plugins=[plugin],
    ).freeze()

    assert child.di_plugins == (plugin,)
    assert StructConfig in plugin.inspected

    plan = child.get_plan(StructConfig)
    assert plan.dep_params == (("repo", SampleRepo),)
    assert len(plan.request_params) == 1
    assert plan.request_params[0].param_key == ("header", "tenant")

    direct_bindings = child.resolve_callable_bindings(StructConfig)
    assert [binding.name for binding in direct_bindings] == ["repo", "tenant"]


def test_mapping_and_keyed_registration_bind_anonymous_providers() -> None:
    """Mapping and keyed registration bind deferred anonymous Providers while unkeyed paths reject them."""

    class CallableFactory:
        """Callable object without ``__name__`` for deferred-key provider tests."""

        def __call__(self) -> str:
            return "from-callable-object"

    store = {"k": "v"}
    repo = SampleRepo()
    callable_obj = CallableFactory()

    reg = DIRegistry(
        {
            "store": Provider(lambda: store, scope="app"),
            "callable_obj": Provider(callable_obj, scope="request"),
            "partial_val": Provider(functools.partial(lambda x: x * 2, 21), scope="app"),
            "decorated": provide(scope="app")(lambda: "dec"),
            SampleRepo: Provider(lambda: repo, scope="app"),
        }
    )
    assert reg.providers["store"].resolved_key == "store"
    assert reg.providers["store"].resolved_kind is ProviderKind.NAMED
    assert reg.providers["store"].scope == "app"
    assert reg.providers["callable_obj"].resolved_key == "callable_obj"
    assert reg.providers["callable_obj"].resolved_kind is ProviderKind.NAMED
    assert reg.providers["callable_obj"].scope == "request"
    assert reg.providers["partial_val"].resolved_key == "partial_val"
    assert reg.providers["partial_val"].resolved_kind is ProviderKind.NAMED
    assert reg.providers["decorated"].resolved_key == "decorated"
    assert reg.providers["decorated"].resolved_kind is ProviderKind.NAMED
    assert reg.providers[SampleRepo].resolved_key is SampleRepo
    assert reg.providers[SampleRepo].resolved_kind is ProviderKind.TYPE
    assert reg.providers[SampleRepo].scope == "app"

    registered_named = reg.register("explicit", Provider(lambda: store, scope="app"))
    assert registered_named.resolved_key == "explicit"
    assert registered_named.resolved_kind is ProviderKind.NAMED
    assert registered_named.scope == "app"

    registered_rescoped = reg.register("rescoped", Provider(lambda: store, scope="handler"), scope="request")
    assert registered_rescoped.resolved_key == "rescoped"
    assert registered_rescoped.scope == "request"

    registered_callable = reg.register_callable(lambda: store, key="via_callable", scope="app")
    assert registered_callable.resolved_key == "via_callable"
    assert registered_callable.scope == "app"

    with pytest.raises(DIRegistrationError, match="Cannot infer named key for anonymous provider"):
        coerce_dependencies([Provider(lambda: 1)])
    with pytest.raises(DIRegistrationError, match="Cannot infer named key for anonymous provider"):
        reg.register(Provider(lambda: 1))
    with pytest.raises(DIRegistrationError, match="Cannot infer named key for anonymous provider"):
        reg.register(Provider(callable_obj, scope="request"))
    with pytest.raises(DIRegistrationError, match="Cannot infer named key for anonymous provider"):
        reg.register(lambda: 1)
    with pytest.raises(DIRegistrationError, match="Cannot infer named key for anonymous provider"):
        reg.register_callable(lambda: 1)

    reg.freeze()
    assert reg.get_plan("store").provider.scope == "app"
    assert reg.get_plan(SampleRepo).provider.resolved_kind is ProviderKind.TYPE


@pytest.mark.anyio
async def test_provider_injects_di_context_sync_and_async() -> None:
    """A provider receives its owning scope even when a nested scope resolves it."""

    def sync(di_context: DIContext) -> DIContext:
        return di_context

    async def optional(di_context: DIContext | None = None) -> DIContext | None:
        return di_context

    def explicit(di_context: Annotated[DIContext, Dependency("sync")]) -> DIContext:
        return di_context

    registry = DIRegistry(
        [
            Provider(sync, key="sync", scope="request"),
            Provider(optional, key="optional", scope="request"),
            Provider(explicit, key="explicit", scope="handler"),
        ]
    ).freeze()
    for key in ("sync", "optional"):
        plan = registry.get_plan(key)
        assert plan.context_param == "di_context"
        assert plan.is_subgraph_context_aware
        assert plan.has_params
        assert not plan.dep_params
        assert not registry.is_pure_sync_no_gen([key])
    assert registry.get_plan("explicit").context_param is None
    with DIContext(registry, "request") as request, request.enter_nested() as handler:
        assert handler.solve_sync("sync") is request
        assert handler.solve_sync("explicit") is request
        assert await handler.solve("optional") is request


def test_transitive_context_aware_flag_and_sync_fast_check() -> None:
    """Both the provider and its dependent require a real request context."""

    def leaf(ctx: DIContext) -> str:
        return ctx.scope

    def parent(value: Annotated[str, Dependency("leaf")]) -> str:
        return value

    registry = DIRegistry(
        [
            Provider(leaf, key="leaf", scope="request"),
            Provider(parent, key="parent", scope="request"),
        ]
    ).freeze()
    for key in ("leaf", "parent"):
        assert registry.get_plan(key).is_subgraph_context_aware
        assert not registry.is_pure_sync_no_gen([key])
        assert not _can_solve_subgraph_sync_fast(
            registry, key, req_scope_index=1, handler_scope_index=2, app_scope_index=0
        )
        with pytest.raises(DIScopeError, match="DIContext-aware"):
            DIContext.solve_sync_fast(registry, 1, key)
    with DIContext(registry, "request") as request:
        assert request.solve_sync("parent") == "request"


def test_provider_with_two_di_context_parameters_is_rejected() -> None:
    """A provider has a single scope owner."""

    def ambiguous(first: DIContext, second: DIContext | None) -> str:
        return first.scope

    with pytest.raises(DIRegistrationError, match="more than one DIContext parameter"):
        DIRegistry([Provider(ambiguous, key="ambiguous")]).freeze()
