"""Unit tests for DI v3 DIRegistry graph compilation, validation, and divergence checks."""

import dataclasses
import functools
import inspect
from collections.abc import AsyncGenerator, Generator
from datetime import datetime
from decimal import Decimal
from pathlib import Path, PurePosixPath
from typing import Annotated, Any, NamedTuple, TypedDict
from uuid import UUID

import msgspec
import pytest
from sqlspec.driver import AsyncRoutingSession, SyncRoutingSession

from vertebra._vertebra import Request, Response
from vertebra.di import DIContext, DIScopeError
from vertebra.di.core import (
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
    TypeDependency,
    inspect_callable_bindings,
    provide,
)
from vertebra.di.registry import (
    DIRegistry,
    ProviderPlan,
    ValueGraphDivergence,
    check_divergence,
    coerce_dependencies,
)
from vertebra.extensions.alchemy import (
    AlchemyPlugin,
    AsyncAlchemyConfig,
    SyncAlchemyConfig,
    create_alchemy_plugin,
    create_async_alchemy_config,
    create_sync_alchemy_config,
)
from vertebra.extensions.broker.plugin import BrokerPlugin
from vertebra.extensions.broker.transport import BrokerConfig
from vertebra.extensions.sqlspec import (
    ProxyAsyncConfig,
    SQLiteAsyncConfig,
    SQLiteAsyncDriver,
    SQLiteSyncConfig,
    SQLiteSyncDriver,
    SQLSpecBindingOptions,
    SQLSpecObjectStoreBackend,
    SQLSpecPlugin,
)
from vertebra.extensions.sqlspec.storage import get_object_store_registry
from vertebra.framework.app import State
from vertebra.framework.config import AppConfig as FrameworkAppConfig
from vertebra.framework.params import Body, FromCookie, FromHeader, FromQuery, HeaderParameter, RequestBody
from vertebra.framework.params._multipart import UploadFile
from vertebra.framework.storage import StoragePlugin
from vertebra.server.dispatch.arguments import (
    _is_bare_di_eligible_type,
    can_solve_subgraph_sync_fast,
    compile_handler_param_plans,
)
from vertebra.storage import SyncObjectStore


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
    coerced = coerce_dependencies(
        {
            "db": Provider(_make_db, scope="request", sync_to_thread=False),
            "config": Provider(_make_config, scope="app", sync_to_thread=False),
        }
    )
    mapping_reg = DIRegistry("mapping", coerced.values()).freeze()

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
        "seq",
        [
            Provider(_make_repo, kind="type", scope="app", sync_to_thread=False),
            Provider(SampleService, kind="type", scope="request"),
        ],
    ).freeze()

    assert seq_reg.topological_order.index(SampleRepo) < seq_reg.topological_order.index(SampleService)
    assert seq_reg.get_plan(SampleService).dep_params == (("repo", SampleRepo),)
    assert seq_reg.plans[SampleService] is seq_reg.get_plan(SampleService)


def test_coerce_dependencies_mapping_sequence_and_errors() -> None:
    """coerce_dependencies normalizes None, mappings, and Provider sequences while rejecting invalid entries."""
    assert coerce_dependencies(None) == {}

    from_map = coerce_dependencies(
        {
            "a": Provider(_make_config, scope="app", sync_to_thread=False),
            SampleRepo: Provider(_make_repo, kind="type", scope="app", sync_to_thread=False),
        }
    )
    assert set(from_map) == {"a", SampleRepo}
    assert from_map["a"].key == "a"
    assert from_map[SampleRepo].scope == "app"

    from_seq = coerce_dependencies([Provider(_make_config, key="a", scope="app", sync_to_thread=False)])
    assert list(from_seq) == ["a"]

    bad_value_map: Any = {"a": 123}
    bad_seq: Any = [_make_config]
    bad_str: Any = "not-a-sequence"
    with pytest.raises(DIRegistrationError):
        coerce_dependencies({"a": _make_config})
    with pytest.raises(DIRegistrationError):
        coerce_dependencies({"": Provider(_make_config, sync_to_thread=False)})
    with pytest.raises(DIRegistrationError):
        coerce_dependencies(bad_value_map)
    with pytest.raises(DIRegistrationError):
        coerce_dependencies(bad_seq)
    with pytest.raises(DIRegistrationError):
        coerce_dependencies(bad_str)


def test_register_variants_and_immutability_after_freeze() -> None:
    """Register enforces override flag, register_callable wraps callables, and freeze locks mutation."""
    reg = DIRegistry("variants", ())
    repo_provider = Provider(_make_repo, kind="type", scope="app", sync_to_thread=False)
    svc_provider = Provider(SampleService, kind="type", scope="request")
    reg.register(repo_provider)
    reg.register(svc_provider)
    reg.register_callable(_make_config, key="cfg", scope="app", sync_to_thread=False)

    assert reg.get_provider(SampleRepo) is repo_provider
    assert reg.get_provider(SampleService) is svc_provider
    cfg_provider = reg.get_provider("cfg")
    assert cfg_provider is not None
    assert cfg_provider.key == "cfg"

    alt_repo = Provider(_make_alt_repo, kind="type", scope="app", sync_to_thread=False)
    with pytest.raises(DIRegistrationError, match="override=True"):
        reg.register(alt_repo)
    reg.register(alt_repo, override=True)
    assert reg.get_provider(SampleRepo) is alt_repo

    with pytest.raises(DIRegistrationError):
        reg.get_plan("cfg")
    with pytest.raises(DIRegistrationError):
        reg.is_pure_sync_no_gen(["cfg"])
    with pytest.raises(DIRegistrationError):
        reg.collect_request_param_declarations(["cfg"])

    frozen = reg.freeze()
    assert frozen is reg
    assert reg.freeze() is reg
    assert reg.predecessors_of(alt_repo) == frozenset()
    assert reg.predecessors_of(svc_provider) == frozenset({alt_repo})
    with pytest.raises(DIRegistrationError, match="does not declare"):
        reg.predecessors_of(repo_provider)

    with pytest.raises(DIRegistrationError):
        reg.register(Provider(_make_config, key="other", sync_to_thread=False))
    with pytest.raises(DIRegistrationError):
        reg.register_seed(FakeRequest)
    with pytest.raises(DIRegistrationError):
        reg.register_many({"other": Provider(_make_config, sync_to_thread=False)})
    with pytest.raises(MissingProviderError):
        reg.get_plan("does-not-exist")


@pytest.mark.parametrize(
    "bad_scopes",
    [
        (),
        ("app", "app"),
        ("app", ""),
        "app",
    ],
)
def test_invalid_scopes_rejected(bad_scopes: Any) -> None:
    """Empty, duplicate, non-string, or string-as-sequence scopes raise DIRegistrationError."""
    with pytest.raises(DIRegistrationError):
        DIRegistry("bad", (), scopes=bad_scopes)


def test_unknown_provider_scope_rejected() -> None:
    """Registering a provider or seed with a scope absent from registry scopes raises DIRegistrationError."""
    reg = DIRegistry("custom", (), scopes=("app", "job"))
    with pytest.raises(DIRegistrationError):
        reg.register(Provider(_make_config, key="cfg", scope="request", sync_to_thread=False))
    with pytest.raises(DIRegistrationError):
        reg.register_seed(FakeRequest, scope="request")
    with pytest.raises(DIRegistrationError):
        reg.register_many({"cfg": Provider(_make_config, scope="handler", sync_to_thread=False)})
    assert len(reg.providers) == 0


def test_cycle_detection_rejects_mutual_and_self_cycles() -> None:
    """freeze() detects mutual and self cycles in reversed dependency order."""

    def prov_a(b: Annotated[str, Dependency("b")]) -> str:
        return b

    def prov_b(a: Annotated[str, Dependency("a")]) -> str:
        return a

    reg = DIRegistry(
        "cycle",
        [
            Provider(prov_a, key="a", sync_to_thread=False),
            Provider(prov_b, key="b", sync_to_thread=False),
        ],
    )
    with pytest.raises(CircularDependencyError) as exc_info:
        reg.freeze()

    assert exc_info.value.cycle[0] == exc_info.value.cycle[-1]
    assert set(exc_info.value.cycle) == {"a", "b"}
    assert len(exc_info.value.cycle) == 3
    assert exc_info.value.registry_name == "cycle"
    assert "'a'" in str(exc_info.value)
    assert "'b'" in str(exc_info.value)
    assert reg.is_frozen is False

    def self_cycle(me: Annotated[str, Dependency("me")]) -> str:
        return me

    with pytest.raises(CircularDependencyError) as self_exc:
        DIRegistry("self_cycle", [Provider(self_cycle, key="me", sync_to_thread=False)]).freeze()
    assert self_exc.value.cycle == ("me", "me")


def test_missing_provider_with_and_without_default() -> None:
    """Missing explicit dependencies raise MissingProviderError unless a default value is present."""

    def needs_missing(missing: NamedDependency[str]) -> str:
        return missing

    with pytest.raises(MissingProviderError) as exc_info:
        DIRegistry("missing", [Provider(needs_missing, key="consumer", sync_to_thread=False)]).freeze()
    assert exc_info.value.key == "missing"

    def optional_missing(missing: NamedDependency[str] = "fallback") -> str:
        return missing

    reg = DIRegistry("optional", [Provider(optional_missing, key="consumer", sync_to_thread=False)]).freeze()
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
        "captive",
        [
            Provider(inner, key="inner", scope=inner_scope, sync_to_thread=False),
            Provider(outer, key="outer", scope=outer_scope, sync_to_thread=False),
        ],
    )
    with pytest.raises(CaptiveDependencyError) as exc_info:
        reg.freeze()

    assert exc_info.value.dependency_key == "inner"
    assert exc_info.value.registry_name == "captive"
    assert outer_scope in str(exc_info.value)
    assert inner_scope in str(exc_info.value)


@pytest.mark.parametrize(
    "annotation",
    [
        FromHeader[str],
        FromQuery[int],
        FromCookie[str],
        RequestBody[dict[str, Any]],
        Annotated[str, HeaderParameter("X-Api-Key")],
        Annotated[bytes, Body(media_type="application/octet-stream")],
    ],
)
def test_app_scoped_provider_request_param_rejected_as_captive(annotation: Any) -> None:
    """App-scoped providers declaring request parameter markers fail with CaptiveDependencyError."""

    def bad_app_provider(value: Any) -> str:
        return str(value)

    bad_app_provider.__annotations__["value"] = annotation

    reg = DIRegistry("captive_req", [Provider(bad_app_provider, key="bad", scope="app", sync_to_thread=False)])
    with pytest.raises(CaptiveDependencyError) as exc_info:
        reg.freeze()
    assert "app" in str(exc_info.value)
    assert "request" in str(exc_info.value)


def test_app_scoped_provider_capturing_request_seed_rejected() -> None:
    """App-scoped providers cannot capture request-scoped framework seeds."""

    def bad_app(req: FakeRequest) -> str:
        return str(req)

    reg = DIRegistry("captive_seed", [Provider(bad_app, key="bad", scope="app", sync_to_thread=False)])
    reg.register_seed(FakeRequest, scope="request")

    with pytest.raises(CaptiveDependencyError) as exc_info:
        reg.freeze()
    assert exc_info.value.dependency_key is FakeRequest
    assert "app" in str(exc_info.value)
    assert "request" in str(exc_info.value)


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
        "req_params",
        [
            Provider(tenant_provider, key="tenant", scope="request", sync_to_thread=False),
            Provider(auth_provider, key="auth", scope="request", sync_to_thread=False),
            Provider(audit_provider, key="audit", scope="handler", sync_to_thread=False),
            Provider(combined_provider, key="combined", scope="handler", sync_to_thread=False),
        ],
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
    """Variadic signatures and unmarked provider parameters raise DIRegistrationError."""

    def bad_args(*args: int) -> int:
        return len(args)

    def bad_kwargs(**kwargs: Any) -> int:
        return len(kwargs)

    with pytest.raises(DIRegistrationError):
        DIRegistry("bad_args", [Provider(bad_args, key="bad", sync_to_thread=False)]).freeze()
    with pytest.raises(DIRegistrationError):
        DIRegistry("bad_kwargs", [Provider(bad_kwargs, key="bad", sync_to_thread=False)]).freeze()

    def implicit_named(db: str) -> str:
        return db

    with pytest.raises(DIRegistrationError, match="not marked as a dependency"):
        DIRegistry(
            "implicit_named",
            [
                Provider(_make_config, key="db", sync_to_thread=False),
                Provider(implicit_named, key="svc", sync_to_thread=False),
            ],
        ).freeze()

    def implicit_typed(repo: SampleRepo) -> SampleRepo:
        return repo

    with pytest.raises(DIRegistrationError, match="not marked as a dependency"):
        DIRegistry(
            "implicit_typed",
            [
                Provider(_make_repo, kind="type", scope="app", sync_to_thread=False),
                Provider(implicit_typed, key="svc", sync_to_thread=False),
            ],
        ).freeze()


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
        "seeds",
        [
            Provider.seed(FakeAppState, scope="app"),
            Provider.seed(FakeRequest, scope="request"),
            Provider.seed(FakePrincipal, scope="request"),
            Provider(auth, key="auth", scope="request", sync_to_thread=False),
        ],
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
    reg = DIRegistry("scopes", ())
    reg.register_seed(FakeAppState, scope="app")
    reg.register_seed(FakeRequest, scope="request")
    reg.register_callable(_make_config, key="cfg", scope="app", sync_to_thread=False)
    reg.freeze()

    assert reg.validate_scope("app", seed_keys=[FakeAppState]) == 0
    assert reg.validate_scope("request", parent_scope="app", seed_keys=[FakeRequest]) == 1
    assert reg.validate_scope("handler", parent_scope="request") == 2
    assert reg.validate_scope("handler", parent_scope="app") == 2

    with pytest.raises(DIScopeError):
        reg.validate_scope("unknown")
    with pytest.raises(DIScopeError):
        reg.validate_scope("request", parent_scope="unknown")
    with pytest.raises(DIScopeError):
        reg.validate_scope("app", parent_scope="request")
    with pytest.raises(DIScopeError):
        reg.validate_scope("request", parent_scope="request")
    with pytest.raises(DIRegistrationError):
        reg.validate_scope("app", seed_keys=[FakeRequest])
    with pytest.raises(DIRegistrationError):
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
        "flags",
        [
            Provider(_make_config, key="cfg", scope="app", sync_to_thread=False),
            Provider(sync_consumer, key="sync_consumer", scope="request", sync_to_thread=False),
            Provider(_make_async_val, key="async_val", scope="request"),
            Provider(async_consumer, key="async_consumer", scope="handler", sync_to_thread=False),
            Provider(_make_sync_gen, key="sync_gen", scope="request"),
            Provider(gen_consumer, key="gen_consumer", scope="handler", sync_to_thread=False),
            Provider(_make_async_gen, key="async_gen", scope="request"),
            Provider(async_gen_consumer, key="async_gen_consumer", scope="handler", sync_to_thread=False),
            provide(key="threaded", scope="request", sync_to_thread=True)(_make_config),
            Provider(thread_consumer, key="thread_consumer", scope="handler", sync_to_thread=False),
        ],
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
    """check_divergence compares shared providers by predecessor sets across checked scopes."""
    shared_repo = Provider(_make_repo, key=SampleRepo, scope="app", sync_to_thread=False)
    shared_session = Provider(_make_session, key="session", scope="request", sync_to_thread=False)
    base = DIRegistry(
        "base",
        [
            shared_repo,
            shared_session,
            Provider(_make_config, key="handler_dep", scope="handler", sync_to_thread=False),
        ],
    ).freeze()

    route_a = base.merge(
        {"session": Provider(_make_session, key="session", scope="request", sync_to_thread=False)},
        name="route_a",
    ).freeze()
    route_b = base.merge(
        {"session": Provider(_make_alt_session, key="session", scope="request", sync_to_thread=False)},
        name="route_b",
    ).freeze()

    check_divergence((route_a, route_b), scopes=("app",), raise_on_divergence=True)

    route_c = base.merge(
        {SampleRepo: Provider(_make_alt_repo, key=SampleRepo, scope="app", sync_to_thread=False)},
        name="route_c",
    ).freeze()
    with pytest.raises(DivergenceError) as app_div:
        check_divergence((base, route_c), scopes=("request",), raise_on_divergence=True)
    assert isinstance(app_div.value.finding, ValueGraphDivergence)
    assert app_div.value.finding.key == "session"
    assert app_div.value.finding.provider is shared_session
    assert app_div.value.finding.first_registry == "base"
    assert app_div.value.finding.registry == "route_c"
    assert SampleRepo in app_div.value.finding.bindings

    extended = base.merge(
        {"new_app_dep": Provider(_make_config, key="new_app_dep", scope="app", sync_to_thread=False)},
        name="extended",
    ).freeze()
    check_divergence((extended, base), scopes=("app",), raise_on_divergence=True)


def test_check_divergence_transitive_and_validation_errors() -> None:
    """Transitive app dependency divergence is detected; string scopes raise DIRegistrationError."""

    def app_wrapper(repo: TypeDependency[SampleRepo]) -> str:
        return type(repo).__name__

    shared_wrapper = Provider(app_wrapper, key="wrapper", scope="app", sync_to_thread=False)
    shared_req = Provider(_make_session, key="req", scope="request", sync_to_thread=False)
    reg_a = DIRegistry(
        "reg_a",
        [
            Provider(_make_repo, key=SampleRepo, scope="app", sync_to_thread=False),
            shared_wrapper,
            shared_req,
        ],
    )
    reg_b = DIRegistry(
        "reg_b",
        [
            Provider(_make_alt_repo, key=SampleRepo, scope="app", sync_to_thread=False),
            shared_wrapper,
            shared_req,
        ],
    )

    with pytest.raises(DivergenceError) as exc_info:
        check_divergence((reg_a, reg_b), scopes=("request",), raise_on_divergence=True)
    assert exc_info.value.finding.key == "req"
    assert exc_info.value.finding.provider is shared_req

    assert reg_a.is_frozen is True
    assert reg_b.is_frozen is True

    bad_shared: Any = "app"
    with pytest.raises(DIRegistrationError):
        check_divergence((reg_a, reg_b), scopes=bad_shared)


def test_registry_name_get_provider_register_callable_check_target_and_module_divergence() -> None:
    """DIRegistry supports name, get_provider, register_callable, check_target, and module-level check_divergence."""
    reg_a = DIRegistry("route_a", ())
    assert reg_a.name == "route_a"
    assert reg_a.get_provider(SampleRepo) is None
    reg_a.register_callable(_make_repo, key=SampleRepo, scope="app", sync_to_thread=False)
    reg_a.register_callable(_make_session, key="session", scope="request", sync_to_thread=False)
    assert reg_a.get_provider(SampleRepo) is not None
    reg_a.freeze()

    def good_handler(session: NamedDependency[str], repo: TypeDependency[SampleRepo]) -> str:
        return f"{session}:{repo}"

    def bad_missing(missing: NamedDependency[str]) -> str:
        return missing

    reg_a.check_target(good_handler)
    with pytest.raises(MissingProviderError):
        reg_a.check_target(bad_missing)

    shared_session = reg_a.get_provider("session")
    assert shared_session is not None
    reg_b = DIRegistry(
        "route_b",
        [
            Provider(_make_alt_repo, key=SampleRepo, scope="app", sync_to_thread=False),
            shared_session,
        ],
    ).freeze()

    check_divergence((reg_a, reg_b), scopes=("request",), ignore=("session",), raise_on_divergence=True)

    with pytest.warns(DivergenceWarning):
        check_divergence((reg_a, reg_b), scopes=("request",))
    with pytest.raises(DivergenceError) as div_exc:
        check_divergence((reg_a, reg_b), scopes=("request",), raise_on_divergence=True)
    assert div_exc.value.finding.first_registry == "route_a"
    assert div_exc.value.finding.registry == "route_b"
    assert div_exc.value.finding.key == "session"


def test_di_plugin_integration_and_merge_deduplication() -> None:
    """DIPlugin inspects msgspec.Struct providers during freeze and deduplicates across merge."""
    plugin = RecordingMsgspecDIPlugin()
    base = DIRegistry(
        "base",
        [Provider(_make_repo, kind="type", scope="app", sync_to_thread=False)],
        di_plugins=[plugin],
    )
    child = base.merge(
        [Provider(StructConfig, kind="type", scope="request")],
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

    coerced = coerce_dependencies(
        {
            "store": Provider(lambda: store, scope="app", sync_to_thread=False),
            "callable_obj": Provider(callable_obj, scope="request", sync_to_thread=False),
            "partial_val": Provider(functools.partial(lambda x: x * 2, 21), scope="app", sync_to_thread=False),
            "decorated": provide(scope="app", sync_to_thread=False)(lambda: "dec"),
            SampleRepo: Provider(lambda: repo, scope="app", sync_to_thread=False),
        }
    )
    reg = DIRegistry("anon", coerced.values())
    assert reg.providers["store"].key == "store"
    assert reg.providers["store"].kind is ProviderKind.NAMED
    assert reg.providers["store"].scope == "app"
    assert reg.providers["callable_obj"].key == "callable_obj"
    assert reg.providers["callable_obj"].kind is ProviderKind.NAMED
    assert reg.providers["callable_obj"].scope == "request"
    assert reg.providers["partial_val"].key == "partial_val"
    assert reg.providers["partial_val"].kind is ProviderKind.NAMED
    assert reg.providers["decorated"].key == "decorated"
    assert reg.providers["decorated"].kind is ProviderKind.NAMED
    assert reg.providers[SampleRepo].key is SampleRepo
    assert reg.providers[SampleRepo].kind is ProviderKind.TYPE
    assert reg.providers[SampleRepo].scope == "app"

    reg.register(Provider(lambda: store, key="explicit", scope="app", sync_to_thread=False))
    explicit_provider = reg.get_provider("explicit")
    assert explicit_provider is not None
    assert explicit_provider.key == "explicit"
    assert explicit_provider.kind is ProviderKind.NAMED
    assert explicit_provider.scope == "app"

    reg.register_callable(lambda: store, key="via_callable", scope="app", sync_to_thread=False)
    via_callable = reg.get_provider("via_callable")
    assert via_callable is not None
    assert via_callable.key == "via_callable"
    assert via_callable.scope == "app"

    with pytest.raises(DIRegistrationError, match="Cannot infer a name key"):
        coerce_dependencies([Provider(lambda: 1, sync_to_thread=False)])
    with pytest.raises(DIRegistrationError, match="Cannot infer a name key"):
        reg.register(Provider(lambda: 1, sync_to_thread=False))
    with pytest.raises(DIRegistrationError, match="Cannot infer a name key"):
        reg.register(Provider(callable_obj, scope="request", sync_to_thread=False))

    reg.freeze()
    assert reg.get_plan("store").provider.scope == "app"
    assert reg.get_plan(SampleRepo).provider.kind is ProviderKind.TYPE


async def test_provider_injects_di_context_sync_and_async() -> None:
    """A provider receives its owning scope even when a nested scope resolves it."""

    def sync(di_context: DIContext) -> DIContext:
        return di_context

    async def optional(di_context: DIContext | None = None) -> DIContext | None:
        return di_context

    def explicit(di_context: Annotated[DIContext, Dependency("sync")]) -> DIContext:
        return di_context

    registry = DIRegistry(
        "ctx",
        [
            Provider(sync, key="sync", scope="request", sync_to_thread=False),
            Provider(optional, key="optional", scope="request"),
            Provider(explicit, key="explicit", scope="handler", sync_to_thread=False),
        ],
    ).freeze()
    for key in ("sync", "optional"):
        plan = registry.get_plan(key)
        assert plan.context_param == "di_context"
        assert plan.is_subgraph_context_aware
        assert plan.has_params
        assert not plan.dep_params
        assert not registry.is_pure_sync_no_gen([key])
    assert registry.get_plan("explicit").context_param is None
    with (
        DIContext(registry, "app") as app,
        app.enter_nested() as request,
        request.enter_nested() as handler,
    ):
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
        "ctx_flag",
        [
            Provider(leaf, key="leaf", scope="request", sync_to_thread=False),
            Provider(parent, key="parent", scope="request", sync_to_thread=False),
        ],
    ).freeze()
    for key in ("leaf", "parent"):
        assert registry.get_plan(key).is_subgraph_context_aware
        assert not registry.is_pure_sync_no_gen([key])
        assert not can_solve_subgraph_sync_fast(
            registry, key, req_scope_index=1, handler_scope_index=2, app_scope_index=0
        )
        with pytest.raises(DIScopeError, match="DIContext-aware"):
            DIContext.solve_sync_fast(registry, 1, key)
    with DIContext(registry, "app") as app, app.enter_nested() as request:
        assert request.solve_sync("parent") == "request"


def test_provider_with_two_di_context_parameters_is_rejected() -> None:
    """A provider has a single scope owner."""

    def ambiguous(first: DIContext, second: DIContext | None) -> str:
        return first.scope

    with pytest.raises(DIRegistrationError, match="more than one DIContext parameter"):
        DIRegistry("ambig", [Provider(ambiguous, key="ambiguous", sync_to_thread=False)]).freeze()


class _BareService:
    """Custom service class eligible for bare type-based DI."""


class _UnregisteredService:
    """Unregistered custom class not bound in the DI registry."""


class _BodyPayload(msgspec.Struct):
    """Structured body model that must remain a request body, never bare DI."""

    name: str


@dataclasses.dataclass
class _DataclassPayload:
    """Dataclass model that must remain a request body, never bare DI."""

    name: str


class _TypedDictPayload(TypedDict):
    """TypedDict model excluded from bare DI."""

    name: str


class _NamedTuplePayload(NamedTuple):
    """Typing NamedTuple model excluded from bare DI."""

    name: str


def test_bare_di_resolves_unique_exact_and_named_non_scalar_providers() -> None:
    """Bare non-scalar annotations resolve uniquely registered providers by exact key or return_type."""

    def make_service() -> _BareService:
        return _BareService()

    exact_reg = DIRegistry(
        "bare_exact",
        [Provider(make_service, key=_BareService, scope="request", sync_to_thread=False)],
    ).freeze()

    def exact_handler(svc: _BareService, maybe_svc: _BareService | None = None) -> None:
        _ = (svc, maybe_svc)

    exact_plans, _, _, _, _, _, _ = compile_handler_param_plans(
        inspect_callable_bindings(exact_handler),
        handler_name="exact_handler",
        route_registry=exact_reg,
        path_param_names=frozenset(),
        bound_route=None,
    )
    assert [(p.name, p.kind, p.di_key) for p in exact_plans] == [
        ("svc", "di", _BareService),
        ("maybe_svc", "di", _BareService),
    ]

    named_reg = DIRegistry(
        "bare_named",
        [Provider(make_service, key="primary_service", scope="request", sync_to_thread=False)],
    ).freeze()

    def named_handler(svc: _BareService) -> None:
        _ = svc

    named_plans, _, _, _, _, _, _ = compile_handler_param_plans(
        inspect_callable_bindings(named_handler),
        handler_name="named_handler",
        route_registry=named_reg,
        path_param_names=frozenset(),
        bound_route=None,
    )
    assert [(p.name, p.kind, p.di_key) for p in named_plans] == [("svc", "di", "primary_service")]


def test_bare_di_rejects_ambiguous_return_type_and_advises_named_dependency() -> None:
    """Multiple providers returning the same non-scalar type raise DIRegistrationError on bare annotation."""

    def make_primary() -> _BareService:
        return _BareService()

    def make_secondary() -> _BareService:
        return _BareService()

    reg = DIRegistry(
        "bare_ambig",
        [
            Provider(make_primary, key="primary_svc", scope="request", sync_to_thread=False),
            Provider(make_secondary, key="secondary_svc", scope="request", sync_to_thread=False),
        ],
    ).freeze()

    def ambiguous_handler(svc: _BareService) -> None:
        _ = svc

    with pytest.raises(DIRegistrationError, match="NamedDependency"):
        compile_handler_param_plans(
            inspect_callable_bindings(ambiguous_handler),
            handler_name="ambiguous_handler",
            route_registry=reg,
            path_param_names=frozenset(),
            bound_route=None,
        )

    def explicit_handler(primary_svc: NamedDependency[_BareService]) -> None:
        _ = primary_svc

    plans, _, _, _, _, _, _ = compile_handler_param_plans(
        inspect_callable_bindings(explicit_handler),
        handler_name="explicit_handler",
        route_registry=reg,
        path_param_names=frozenset(),
        bound_route=None,
    )
    assert [(p.name, p.kind, p.di_key) for p in plans] == [("primary_svc", "di", "primary_svc")]


@pytest.mark.parametrize(
    ("annotation", "expected_kind"),
    [
        pytest.param(str, "param", id="str"),
        pytest.param(int, "param", id="int"),
        pytest.param(float, "param", id="float"),
        pytest.param(bool, "param", id="bool"),
        pytest.param(UUID, "param", id="uuid"),
        pytest.param(datetime, "param", id="datetime"),
        pytest.param(Decimal, "param", id="decimal"),
        pytest.param(_BodyPayload, "param", id="msgspec-struct"),
        pytest.param(_DataclassPayload, "param", id="dataclass"),
        pytest.param(list[str], "param", id="list"),
        pytest.param(Request, "request", id="request"),
        pytest.param(State, "seed", id="state"),
    ],
)
def test_bare_di_never_hijacks_scalars_structs_collections_or_framework_seeds(
    annotation: Any,
    expected_kind: str,
) -> None:
    """Bare DI never matches scalars, bodies, collections, framework seeds, or parameter names alone."""

    def provide_value() -> Any:
        return "secret"

    reg = DIRegistry(
        "bare_guard",
        [
            Provider(provide_value, key="item", scope="request", sync_to_thread=False),
            Provider(lambda: "s", key=str, scope="request", sync_to_thread=False),
            Provider(lambda: 1, key=int, scope="request", sync_to_thread=False),
            Provider(lambda: _BodyPayload(name="x"), key=_BodyPayload, scope="request", sync_to_thread=False),
            Provider(lambda: _DataclassPayload(name="x"), key=_DataclassPayload, scope="request", sync_to_thread=False),
        ],
    ).freeze()

    def handler(item: Any) -> None:
        _ = item

    handler.__annotations__["item"] = annotation
    plans, _, _, _, _, _, _ = compile_handler_param_plans(
        inspect_callable_bindings(handler),
        handler_name="handler",
        route_registry=reg,
        path_param_names=frozenset(),
        bound_route=None,
    )
    assert len(plans) == 1
    assert plans[0].kind == expected_kind
    assert plans[0].kind != "di"
    assert plans[0].di_key != "item"


@pytest.mark.parametrize(
    "annotation",
    [
        pytest.param(bytes, id="bytes"),
        pytest.param(dict[str, Any], id="dict"),
        pytest.param(Any, id="any"),
        pytest.param(_UnregisteredService, id="unregistered-custom-class"),
    ],
)
def test_bare_di_does_not_hijack_unsupported_or_unregistered_types(annotation: Any) -> None:
    """Unsupported builtins, Any, and unregistered classes stay rejected instead of falling back to DI."""

    def provide_value() -> Any:
        return "secret"

    reg = DIRegistry(
        "bare_guard_unsupported",
        [
            Provider(provide_value, key="item", scope="request", sync_to_thread=False),
            Provider(lambda: b"raw", key=bytes, scope="request", sync_to_thread=False),
            Provider(lambda: {"k": 1}, key=dict, scope="request", sync_to_thread=False),
        ],
    ).freeze()

    def handler(item: Any) -> None:
        _ = item

    handler.__annotations__["item"] = annotation
    with pytest.raises(DIRegistrationError, match="unsupported annotation"):
        compile_handler_param_plans(
            inspect_callable_bindings(handler),
            handler_name="handler",
            route_registry=reg,
            path_param_names=frozenset(),
            bound_route=None,
        )


def test_sqlspec_plugin_unified_constructor_auto_discovery_and_bare_di_routing(tmp_path: Path) -> None:
    """SQLSpecPlugin accepts *configs/store/typed options, auto-discovers Broker/Storage, and enables bare DI."""
    primary_cfg = SQLiteAsyncConfig(path=str(tmp_path / "primary.db"), share_pool=False, replicas=True)
    proxy_cfg = ProxyAsyncConfig(SQLiteAsyncConfig(path=":memory:", share_pool=False, bind_key="proxied"))
    mem_store = SyncObjectStore("memory://")
    broker_plugin = BrokerPlugin(BrokerConfig(pool_size=2, max_overflow=0), async_mode=True)
    storage_plugin = StoragePlugin(SyncObjectStore("memory://"))

    sqlspec_plugin = SQLSpecPlugin(
        primary_cfg,
        proxy_cfg,
        store=mem_store,
        storage_alias="lake",
        config_options={"proxied": SQLSpecBindingOptions(commit_mode="manual")},
    )
    app_config = FrameworkAppConfig()
    app_config = broker_plugin.on_app_init(app_config)
    app_config = storage_plugin.on_app_init(app_config)
    app_config = sqlspec_plugin.on_app_init(app_config)

    assert sqlspec_plugin.broker is broker_plugin.transport
    assert proxy_cfg.broker is broker_plugin.transport
    assert sqlspec_plugin.storage_plugin is storage_plugin
    storage_reg = get_object_store_registry()
    assert isinstance(storage_reg.get("lake"), SQLSpecObjectStoreBackend)
    assert isinstance(storage_reg.get("default"), SQLSpecObjectStoreBackend)

    reg = DIRegistry("sqlspec_bare_di", coerce_dependencies(app_config.dependencies).values()).freeze()

    def routed_handler(db: SQLiteAsyncDriver, routed: AsyncRoutingSession) -> None:
        _ = (db, routed)

    plans, _, _, _, _, _, _ = compile_handler_param_plans(
        inspect_callable_bindings(routed_handler),
        handler_name="routed_handler",
        route_registry=reg,
        path_param_names=frozenset(),
        bound_route=None,
    )
    assert [(p.name, p.kind, p.di_key) for p in plans] == [
        ("db", "di", SQLiteAsyncDriver),
        ("routed", "di", AsyncRoutingSession),
    ]

    sync_replica_plugin = SQLSpecPlugin(
        SQLiteSyncConfig(path=str(tmp_path / "sync_primary.db"), share_pool=False, replicas=True)
    )
    sync_app_cfg = sync_replica_plugin.on_app_init(FrameworkAppConfig())
    sync_reg = DIRegistry("sqlspec_sync_bare_di", coerce_dependencies(sync_app_cfg.dependencies).values()).freeze()

    def sync_routed_handler(db: SQLiteSyncDriver, routed: SyncRoutingSession) -> None:
        _ = (db, routed)

    sync_plans, _, _, _, _, _, _ = compile_handler_param_plans(
        inspect_callable_bindings(sync_routed_handler),
        handler_name="sync_routed_handler",
        route_registry=sync_reg,
        path_param_names=frozenset(),
        bound_route=None,
    )
    assert [(p.name, p.kind, p.di_key) for p in sync_plans] == [
        ("db", "di", SQLiteSyncDriver),
        ("routed", "di", SyncRoutingSession),
    ]


def test_app_config_and_alchemy_default_framework_alignment() -> None:
    """AppConfig exposes auth/websocket_middleware and Alchemy factories default to framework='vertebra'."""
    cfg = FrameworkAppConfig()
    assert cfg.auth is None
    assert cfg.websocket_middleware == []

    async_cfg = create_async_alchemy_config("sqlite:///:memory:")
    sync_cfg = create_sync_alchemy_config("sqlite:///:memory:")
    plugin = create_alchemy_plugin(async_cfg)
    assert isinstance(async_cfg, AsyncAlchemyConfig)
    assert isinstance(sync_cfg, SyncAlchemyConfig)
    assert isinstance(plugin, AlchemyPlugin)
    assert async_cfg.connection_string == "sqlite+vertebra_async:///:memory:"
    assert sync_cfg.connection_string == "sqlite+vertebra:///:memory:"


@pytest.mark.parametrize(
    ("candidate", "expect_param_plan"),
    [
        pytest.param(_TypedDictPayload, False, id="typed-dict"),
        pytest.param(_NamedTuplePayload, False, id="named-tuple"),
        pytest.param(Path, False, id="path"),
        pytest.param(PurePosixPath, False, id="pure-posix-path"),
        pytest.param(Response, False, id="response"),
        pytest.param(UploadFile, True, id="upload-file"),
    ],
)
def test_bare_di_excludes_typeddict_namedtuple_paths_response_and_upload_file(
    candidate: type[Any],
    expect_param_plan: bool,
) -> None:
    """TypedDict, NamedTuple, Path/PurePosixPath, Response, and UploadFile are never bare-DI eligible."""
    assert _is_bare_di_eligible_type(candidate) is False

    def _provide_placeholder() -> object:
        return object()

    reg = DIRegistry(
        "bare_exclusions",
        [Provider(_provide_placeholder, key=candidate, scope="request", sync_to_thread=False)],
    ).freeze()

    def handler(item: Any) -> None:
        _ = item

    handler.__annotations__["item"] = candidate
    if expect_param_plan:
        plans, _, _, _, _, _, _ = compile_handler_param_plans(
            inspect_callable_bindings(handler),
            handler_name="handler",
            route_registry=reg,
            path_param_names=frozenset(),
            bound_route=None,
        )
        assert len(plans) == 1
        assert plans[0].kind == "param"
        assert plans[0].kind != "di"
    else:
        with pytest.raises(DIRegistrationError, match="unsupported annotation"):
            compile_handler_param_plans(
                inspect_callable_bindings(handler),
                handler_name="handler",
                route_registry=reg,
                path_param_names=frozenset(),
                bound_route=None,
            )
