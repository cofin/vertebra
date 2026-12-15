"""Unit tests for DI v3 core exceptions, markers, Provider, @provide, and callable inspection."""

import asyncio
import functools
import inspect
from collections.abc import AsyncGenerator, AsyncIterator, Generator, Iterator
from typing import Annotated, Any

import msgspec
import pytest

from vertebra.framework.app.offload import _RouteLayers
from vertebra.framework.auth.accounts import LocalAccountState, PasswordPolicy
from vertebra.framework.auth.accounts.models import _LocalAccountStateBase
from vertebra.framework.auth.api_keys import APIKeyConfig
from vertebra.framework.auth.local import LocalAuthConfig
from vertebra.framework.auth.oauth import OAuthCompletion, OAuthProvider
from vertebra.framework.di import (
    DEFAULT_SCOPES,
    CaptiveDependencyError,
    CircularDependencyError,
    Dependency,
    DependencyBinding,
    DIContext,
    DIContextClosedError,
    DIException,
    DIGraphError,
    DIRegistrationError,
    DIRegistry,
    DIResolutionError,
    DIScopeError,
    DivergenceError,
    DivergenceWarning,
    InjectionParameter,
    InjectionTarget,
    MissingProviderError,
    MissingSeedError,
    NamedDependency,
    Provider,
    ProviderKind,
    RequestParameter,
    ScopeMismatchError,
    TypeDependency,
    extract_dependency_marker,
    inspect_callable_bindings,
    provide,
)
from vertebra.framework.di._context import _TeardownEntry
from vertebra.framework.di.registry import ProviderPlan, ValueGraphDivergence, coerce_dependencies
from vertebra.framework.email.base import EmailMessage, EmailReceipt, WebhookEvent
from vertebra.framework.email.providers import HttpResponseData
from vertebra.framework.frontend.htmx import HTMXResponse
from vertebra.framework.params import FromQuery, SkipValidation
from vertebra.framework.params.markers import _SkipValidation
from vertebra.framework.plugins import FieldDefinition, MsgspecDIPlugin
from vertebra.framework.problem_details import ProblemDetailsConfig
from vertebra.framework.realtime.auth import RealtimeSession, RealtimeTicket, RoomSocket, _UpgradeHeaders
from vertebra.framework.realtime.live import StateDeltaFrame
from vertebra.framework.routing.procedures import Procedure, ProcedureRouter, _ProcGuardArg, _ProcGuardPlan
from vertebra.framework.routing.router import Route
from vertebra.framework.security.config import RateLimitConfig
from vertebra.framework.security.policy import Authenticated, PresentedCredential
from vertebra.framework.security.websocket import IssuedWebSocketConnectToken, WebSocketHandshakeResult
from vertebra.framework.sessions import ServerSideSessionConfig
from vertebra.typing import VertebraError


class SampleService:
    """Sample non-scalar service class for DI provider tests."""


class SampleRequest:
    """Sample framework request class for seed provider tests."""


class CustomState(dict[str, Any]):
    """Sample dict subclass representing non-scalar application state."""


class SkipValidationLookalike(msgspec.Struct, frozen=True, gc=False):
    """Unrelated metadata that must not be mistaken for the framework _SkipValidation metadata."""


SkipValidationLookalike.__name__ = "_SkipValidation"


type AliasNamedService = Annotated[SampleService, Dependency("aliased_svc")]
type GenericTypeDep[T] = Annotated[T, Dependency(kind="type")]


class SampleStruct(msgspec.Struct):
    """Sample msgspec Struct for fallback struct field inspection tests."""

    service: TypeDependency[SampleService]
    tag: NamedDependency[str] = "default-tag"
    items: list[int] = msgspec.field(default_factory=list)


class FactoryDefaultStruct(msgspec.Struct):
    """Struct whose field default is built by an explicit ``default_factory``."""

    items: list[int] = msgspec.field(default_factory=list)


class MutableLiteralStruct(msgspec.Struct):
    """Struct whose mutable literal default is copied per instance by msgspec."""

    items: list[int] = []


class FactoryQueryStruct(msgspec.Struct):
    """Struct whose request-parameter field default is built by a ``default_factory``."""

    tags: FromQuery[list[str]] = msgspec.field(default_factory=list)


def _build_forward_ref_struct() -> type[msgspec.Struct]:
    """Build a struct whose annotation names a function-local class, forcing the frame-locals fallback."""

    class LocalItem:
        """Function-local element type that module-level hint resolution cannot see."""

    class ForwardRefStruct(msgspec.Struct):
        """Struct with an unresolvable forward reference and a factory default."""

        label: str = "static"
        items: "list[LocalItem]" = msgspec.field(default_factory=list)

    return ForwardRefStruct


def _init_with_renamed_receiver(instance: Any, service: TypeDependency[SampleService], tag: str = "x") -> None:
    """Initializer whose bound receiver is not named ``self``."""
    instance.service = service
    instance.tag = tag


RenamedReceiverService: type[Any] = type(
    "RenamedReceiverService",
    (),
    {"__init__": _init_with_renamed_receiver},
)


class VariadicInitService:
    """Class whose initializer absorbs the receiver into ``*args``."""

    def __init__(*args: Any) -> None:
        """Accept any positional arguments."""


class CustomPluginModel:
    """Custom model whose initializer is synthesized by a DIPlugin."""


class StubDIPlugin:
    """Test DIPlugin returning a synthesized initializer signature for CustomPluginModel."""

    def has_typed_init(self, type_: Any) -> bool:
        """Return True only for CustomPluginModel."""
        return type_ is CustomPluginModel

    def get_typed_init(self, type_: Any) -> tuple[inspect.Signature, dict[str, Any]]:
        """Synthesize a typed signature with a marker and a default."""
        sig = inspect.Signature(
            parameters=[
                inspect.Parameter(
                    name="svc",
                    kind=inspect.Parameter.POSITIONAL_OR_KEYWORD,
                    annotation=TypeDependency[SampleService],
                ),
                inspect.Parameter(
                    name="token",
                    kind=inspect.Parameter.KEYWORD_ONLY,
                    default="test-token-placeholder",
                    annotation=NamedDependency[str],
                ),
            ]
        )
        hints: dict[str, Any] = {
            "svc": TypeDependency[SampleService],
            "token": NamedDependency[str],
        }
        return sig, hints


_INVALID_KEY: Any = 42
_INVALID_KIND: Any = "invalid"


def _unannotated_fn() -> object:
    return object()


_unannotated_fn.__annotations__.clear()


def _any_return_fn() -> Any:
    return object()


def _none_return_fn() -> None:
    return None


def _sync_service_fn() -> SampleService:
    return SampleService()


def _sync_scalar_fn() -> str:
    return "test-token-placeholder"


async def _async_db_fn() -> SampleService:
    return SampleService()


def _iter_service_fn() -> Iterator[SampleService]:
    yield SampleService()


def _gen_service_fn() -> Generator[SampleService, Any, Any]:
    yield SampleService()


async def _async_iter_service_fn() -> AsyncIterator[SampleService]:
    yield SampleService()


async def _async_gen_service_fn() -> AsyncGenerator[SampleService, Any]:
    yield SampleService()


def test_default_scopes_constant() -> None:
    """DEFAULT_SCOPES defines app, request, and handler in outer-to-inner order."""
    assert DEFAULT_SCOPES == ("app", "request", "handler")


def test_di_exception_hierarchy_and_attributes() -> None:
    """All DI v3 exception classes inherit from DIException with graph and resolution subtrees."""
    assert issubclass(DIException, VertebraError)
    assert issubclass(DIGraphError, DIException)
    assert issubclass(DIResolutionError, DIException)
    assert issubclass(DIRegistrationError, DIGraphError)
    assert issubclass(ScopeMismatchError, DIResolutionError)
    assert issubclass(MissingSeedError, DIResolutionError)
    assert issubclass(DIScopeError, DIResolutionError)
    assert issubclass(DIContextClosedError, DIResolutionError)
    assert issubclass(DivergenceWarning, UserWarning)

    cycle_err = CircularDependencyError(("a", SampleService, "a"))
    assert isinstance(cycle_err, DIGraphError)
    assert cycle_err.cycle == ("a", SampleService, "a")

    missing_err = MissingProviderError("db", "get_user")
    assert isinstance(missing_err, DIGraphError)
    assert missing_err.key == "db"
    assert missing_err.consumer == "get_user"

    captive_err = CaptiveDependencyError(SampleService, "app", "session", "request")
    assert isinstance(captive_err, DIGraphError)
    assert captive_err.provider_key is SampleService
    assert captive_err.provider_scope == "app"
    assert captive_err.dependency_key == "session"
    assert captive_err.dependency_scope == "request"

    div_err = DivergenceError(SampleService, "app")
    assert isinstance(div_err, DIGraphError)
    assert div_err.provider_key is SampleService
    assert div_err.scope == "app"

    seed_err = MissingSeedError("token", scope="request")
    assert isinstance(seed_err, DIResolutionError)
    assert seed_err.keys == ("token",)
    assert seed_err.scope == "request"


@pytest.mark.parametrize(
    ("kwargs", "expected_key", "expected_kind"),
    [
        ({}, None, ProviderKind.NAMED),
        ({"key": "db"}, "db", ProviderKind.NAMED),
        ({"key": SampleService}, SampleService, ProviderKind.TYPE),
        ({"key": "db", "kind": "named"}, "db", ProviderKind.NAMED),
        ({"kind": "type"}, None, ProviderKind.TYPE),
        ({"kind": ProviderKind.TYPE}, None, ProviderKind.TYPE),
    ],
)
def test_dependency_marker_valid(
    kwargs: dict[str, Any],
    expected_key: Any,
    expected_kind: ProviderKind,
) -> None:
    """Valid Dependency markers populate key and normalize kind to ProviderKind."""
    marker = Dependency(**kwargs)
    assert marker.key == expected_key
    assert marker.kind is expected_kind
    assert isinstance(hash(marker), int)


@pytest.mark.parametrize(
    "kwargs",
    [
        {"key": "db", "kind": "type"},
        {"key": SampleService, "kind": "named"},
        {"key": ""},
        {"key": 42},
        {"kind": "invalid"},
    ],
)
def test_dependency_marker_invalid_raises(kwargs: dict[str, Any]) -> None:
    """Mismatched or malformed Dependency marker arguments raise DIRegistrationError."""
    with pytest.raises(DIRegistrationError):
        Dependency(**kwargs)


@pytest.mark.parametrize(
    ("annotation", "expected_base", "expected_marker", "expected_skip"),
    [
        (NamedDependency[int], int, Dependency(kind="named"), False),
        (TypeDependency[SampleService], SampleService, Dependency(kind="type"), False),
        (
            SkipValidation[Annotated[SampleService, Dependency("k")]],
            SampleService,
            Dependency("k", kind="named"),
            True,
        ),
        (
            SkipValidation[NamedDependency[SampleService]],
            SampleService,
            Dependency(kind="named"),
            True,
        ),
        (
            NamedDependency[SkipValidation[SampleService]],
            SampleService,
            Dependency(kind="named"),
            True,
        ),
        (
            AliasNamedService,
            SampleService,
            Dependency("aliased_svc", kind="named"),
            False,
        ),
        (
            GenericTypeDep[SampleService],
            SampleService,
            Dependency(kind="type"),
            False,
        ),
        (Annotated[SampleService, _SkipValidation], SampleService, None, True),
        (Annotated[SampleService, SkipValidationLookalike()], SampleService, None, False),
        (Annotated[SampleService, SkipValidationLookalike], SampleService, None, False),
        (SampleService, SampleService, None, False),
        (Annotated[int, "unrelated"], int, None, False),
    ],
)
def test_extract_dependency_marker(
    annotation: Any,
    expected_base: Any,
    expected_marker: Dependency | None,
    expected_skip: bool,
) -> None:
    """extract_dependency_marker unwraps Annotated, PEP 695 aliases, Dependency, and SkipValidation.

    Skip-validation is recognized by the framework marker type, so a same-named unrelated class is ignored.
    """
    base_type, marker, skip_validation = extract_dependency_marker(annotation)
    assert base_type is expected_base
    assert marker == expected_marker
    assert skip_validation is expected_skip


def test_provide_parenthesized_and_provider_call() -> None:
    """@provide() uses parenthesized Litestar v3 decorator form and Provider delegates __call__."""
    bare_type = provide()(_sync_service_fn)
    assert isinstance(bare_type, Provider)
    assert bare_type.resolved_key is SampleService
    assert bare_type.resolved_kind is ProviderKind.TYPE
    assert bare_type.scope == "handler"
    assert bare_type.return_type is SampleService
    assert bare_type.is_async is False
    assert bare_type.is_generator is False
    assert bare_type.is_async_generator is False
    assert isinstance(bare_type(), SampleService)

    positional_scope = provide("app")(_sync_scalar_fn)
    assert positional_scope.resolved_key == "_sync_scalar_fn"
    assert positional_scope.resolved_kind is ProviderKind.NAMED
    assert positional_scope.scope == "app"
    assert positional_scope.return_type is str
    assert positional_scope() == "test-token-placeholder"

    param_async = provide(scope="request", key="db", sync_to_thread=False)(_async_db_fn)
    assert param_async.resolved_key == "db"
    assert param_async.resolved_kind is ProviderKind.NAMED
    assert param_async.scope == "request"
    assert param_async.is_async is True
    assert param_async.is_generator is False
    assert param_async.is_async_generator is False
    assert param_async.sync_to_thread is False

    class_provider = provide()(SampleService)
    assert class_provider.resolved_key is SampleService
    assert class_provider.resolved_kind is ProviderKind.TYPE
    assert class_provider.return_type is SampleService

    invalid_scope: Any = _sync_service_fn
    with pytest.raises(DIRegistrationError):
        provide(invalid_scope)
    assert invalid_scope is _sync_service_fn

    mutable_ref: Any = bare_type
    with pytest.raises(AttributeError):
        mutable_ref.scope = "app"


@pytest.mark.parametrize(
    ("fn", "expected_async", "expected_gen", "expected_async_gen"),
    [
        (_iter_service_fn, False, True, False),
        (_gen_service_fn, False, True, False),
        (_async_iter_service_fn, True, False, True),
        (_async_gen_service_fn, True, False, True),
    ],
)
def test_provider_generator_return_unwrapping(
    fn: Any,
    expected_async: bool,
    expected_gen: bool,
    expected_async_gen: bool,
) -> None:
    """Generator and iterator return annotations unwrap to the yielded type."""
    provider = Provider(fn, scope="request")
    assert provider.return_type is SampleService
    assert provider.resolved_key is SampleService
    assert provider.resolved_kind == "type"
    assert provider.is_async is expected_async
    assert provider.is_generator is expected_gen
    assert provider.is_async_generator is expected_async_gen


@pytest.mark.parametrize(
    "kwargs",
    [
        {"fn": _unannotated_fn, "kind": "type"},
        {"fn": _any_return_fn, "kind": "type"},
        {"fn": _none_return_fn, "kind": "type"},
        {"fn": lambda: 1, "kind": "type"},
        {"fn": None},
        {"fn": _sync_service_fn, "is_seed": True},
        {"fn": _sync_service_fn, "key": "db", "kind": "type"},
        {"fn": _sync_service_fn, "key": SampleService, "kind": "named"},
        {"fn": _sync_service_fn, "scope": ""},
        {"fn": lambda: 1, "key": ""},
    ],
)
def test_provider_validation_errors(kwargs: dict[str, Any]) -> None:
    """Invalid Provider configurations raise DIRegistrationError at construction time."""
    with pytest.raises(DIRegistrationError):
        Provider(**kwargs)


def test_anonymous_provider_defers_key_binding_and_rejects_unkeyed_registration() -> None:
    """Anonymous callables construct with deferred empty key, reject unkeyed registration, and bind in mappings."""

    class StoreFactory:
        """Callable object without ``__name__`` producing per-call values."""

        def __init__(self) -> None:
            self.calls = 0

        def __call__(self) -> dict[str, int]:
            self.calls += 1
            return {"call": self.calls}

    factory = StoreFactory()
    lambda_provider = Provider(fn=lambda: 1)
    named_lambda = Provider(lambda: 2, kind="named", scope="app")
    decorated_lambda = provide(scope="app")(lambda: 3)
    callable_obj_provider = Provider(factory, scope="request")
    partial_lambda = Provider(functools.partial(lambda x: x + 1, 4), scope="app")

    for anon_provider in (
        lambda_provider,
        named_lambda,
        decorated_lambda,
        callable_obj_provider,
        partial_lambda,
    ):
        assert anon_provider.resolved_key == ""
        assert anon_provider.resolved_kind is ProviderKind.NAMED

    assert lambda_provider() == 1
    assert partial_lambda() == 5

    reg = DIRegistry()
    with pytest.raises(DIRegistrationError, match="Cannot infer named key for anonymous provider"):
        reg.register(lambda_provider)
    with pytest.raises(DIRegistrationError, match="Cannot infer named key for anonymous provider"):
        reg.register(lambda_provider, scope="app")
    with pytest.raises(DIRegistrationError, match="Cannot infer named key for anonymous provider"):
        reg.register(lambda: 1)
    with pytest.raises(DIRegistrationError, match="Cannot infer named key for anonymous provider"):
        reg.register_callable(lambda: 1)
    with pytest.raises(DIRegistrationError, match="Cannot infer named key for anonymous provider"):
        coerce_dependencies([lambda_provider])
    with pytest.raises(DIRegistrationError, match="Cannot infer named key for anonymous provider"):
        coerce_dependencies([callable_obj_provider])
    with pytest.raises(DIRegistrationError, match="Cannot infer named key for anonymous provider"):
        coerce_dependencies([partial_lambda])

    store = {"env": "test"}
    bound = DIRegistry(
        {
            "store": Provider(lambda: store, scope="app"),
            "factory": callable_obj_provider,
            "decorated": decorated_lambda,
            "partial": partial_lambda,
        }
    ).freeze()
    assert bound.providers["store"].resolved_key == "store"
    assert bound.providers["store"].resolved_kind is ProviderKind.NAMED
    assert bound.providers["store"].scope == "app"
    assert bound.providers["factory"].resolved_key == "factory"
    assert bound.providers["factory"].scope == "request"
    assert bound.providers["decorated"].resolved_key == "decorated"
    assert bound.providers["partial"].resolved_key == "partial"

    with DIContext(bound, "app") as app_ctx, DIContext(bound, "request", parent=app_ctx) as req_ctx:
        assert req_ctx.solve_sync("store") is store
        assert req_ctx.solve_sync("factory") == {"call": 1}
        assert req_ctx.solve_sync("decorated") == 3
        assert req_ctx.solve_sync("partial") == 5


@pytest.mark.parametrize(
    ("key", "scope", "expected_kind"),
    [
        (SampleRequest, "request", ProviderKind.TYPE),
        ("task_id", "request", ProviderKind.NAMED),
        (CustomState, "app", ProviderKind.TYPE),
    ],
)
def test_provider_seed(key: Any, scope: str, expected_kind: ProviderKind) -> None:
    """Provider.seed and Provider(fn=None, key=...) build seed providers that reject __call__."""
    seed = Provider.seed(key, scope)
    assert seed.is_seed is True
    assert seed.fn is None
    assert seed.scope == scope
    assert seed.resolved_key == key
    assert seed.resolved_kind is expected_kind

    implicit_seed = Provider(key=key, scope=scope)
    assert implicit_seed.is_seed is True
    assert implicit_seed.resolved_key == key

    default_scope_seed = Provider.seed(key)
    assert default_scope_seed.scope == "handler"

    with pytest.raises(DIResolutionError):
        seed()


def test_provider_value_and_scalar_guard() -> None:
    """Provider.value infers non-scalar class keys and accepts explicit keys for scalars."""
    svc = SampleService()
    svc_provider = Provider.value(svc)
    assert svc_provider.scope == "app"
    assert svc_provider.resolved_key is SampleService
    assert svc_provider.resolved_kind is ProviderKind.TYPE
    assert svc_provider.return_type is SampleService
    assert svc_provider.fn is not None
    assert svc_provider() is svc
    assert inspect_callable_bindings(svc_provider.fn) == ()

    state = CustomState(env="test")
    state_provider = Provider.value(state)
    assert state_provider.resolved_key is CustomState
    assert state_provider.resolved_kind is ProviderKind.TYPE

    token_provider = Provider.value("test-token-placeholder", key="api_token", scope="request")
    assert token_provider.scope == "request"
    assert token_provider.resolved_key == "api_token"
    assert token_provider.resolved_kind is ProviderKind.NAMED
    assert token_provider.fn is not None
    assert token_provider() == "test-token-placeholder"


def test_injection_target_from_callable() -> None:
    """InjectionTarget.from_callable builds public InjectionParameter and RequestParameter entries."""

    def handler(
        svc: TypeDependency[SampleService],
        tag: NamedDependency[str] = "default",
        page: FromQuery[int] = 1,
    ) -> str:
        return f"{svc}:{tag}:{page}"

    target = InjectionTarget.from_callable(handler, scope="handler")
    assert target.scope == "handler"
    assert len(target.parameters) == 2
    assert isinstance(target.parameters[0], InjectionParameter)
    assert target.parameters[0].key is SampleService
    assert target.parameters[0].kind is ProviderKind.TYPE
    assert target.parameters[1].key == "tag"
    assert target.parameters[1].is_optional is True
    assert len(target.request_parameters) == 1
    assert isinstance(target.request_parameters[0], RequestParameter)
    assert target.request_parameters[0].location == "query"
    assert target.request_parameters[0].wire_name == "page"


@pytest.mark.parametrize(
    "scalar_value",
    [
        "text",
        123,
        3.14,
        True,
        b"raw",
        {"k": "v"},
        [1, 2],
        (1, 2),
        {1, 2},
    ],
)
def test_provider_value_rejects_unkeyed_scalars(scalar_value: Any) -> None:
    """Provider.value raises DIRegistrationError for builtin scalars when key is omitted."""
    with pytest.raises(DIRegistrationError):
        Provider.value(scalar_value)


def test_di_resolves_type_checking_only_markers(monkeypatch: pytest.MonkeyPatch) -> None:
    """String annotations can use DI markers imported only for static analysis."""

    def consume(named: "NamedDependency[SampleService]", typed: "TypeDependency[SampleService]") -> None:
        pass

    monkeypatch.delitem(globals(), "NamedDependency")
    monkeypatch.delitem(globals(), "TypeDependency")
    named, typed = inspect_callable_bindings(consume)
    assert named.dependency_key == "named"
    assert typed.dependency_key is SampleService


def test_di_marker_fallback_preserves_application_names(monkeypatch: pytest.MonkeyPatch) -> None:
    """A user-defined marker in the function namespace takes precedence over DI defaults."""

    def consume(custom: "NamedDependency[SampleService]", typed: "TypeDependency[SampleService]") -> None:
        pass

    monkeypatch.setitem(globals(), "NamedDependency", list)
    monkeypatch.delitem(globals(), "TypeDependency")
    custom, typed = inspect_callable_bindings(consume)
    assert custom.annotation == list[SampleService]
    assert custom.dependency_key is None
    assert typed.dependency_key is SampleService


def test_inspect_callable_bindings_uses_resolved_dependency_hints() -> None:
    """A registered callable retains its dependency key after the defining namespace disappears."""

    class Service:
        pass

    def handler(svc: Any) -> None:
        pass

    handler.__annotations__["svc"] = "TypeDependency[UnavailableService]"
    signature = inspect.signature(handler)
    (unresolved,) = inspect_callable_bindings(handler, signature=signature)
    assert unresolved.dependency_key is None

    (resolved,) = inspect_callable_bindings(handler, signature=signature, hints={"svc": TypeDependency[Service]})
    assert resolved.dependency_key is Service


def test_inspect_callable_bindings_di_plugin_and_fallbacks() -> None:
    """inspect_callable_bindings consults DIPlugin first, then msgspec.Struct, then __init__."""
    plugin = StubDIPlugin()
    plugin_bindings = inspect_callable_bindings(CustomPluginModel, di_plugins=(plugin,))
    assert len(plugin_bindings) == 2

    svc_binding, token_binding = plugin_bindings
    assert isinstance(svc_binding, DependencyBinding)
    assert svc_binding.name == "svc"
    assert svc_binding.annotation is SampleService
    assert svc_binding.dependency_key is SampleService
    assert svc_binding.dependency_kind == "type"
    assert svc_binding.has_default is False

    assert token_binding.name == "token"
    assert token_binding.annotation is str
    assert token_binding.dependency_key == "token"
    assert token_binding.dependency_kind == "named"
    assert token_binding.has_default is True
    assert token_binding.default == "test-token-placeholder"

    struct_bindings = inspect_callable_bindings(SampleStruct)
    assert [binding.name for binding in struct_bindings] == ["service", "tag", "items"]
    assert struct_bindings[0].dependency_key is SampleService
    assert struct_bindings[1].dependency_key == "tag"
    assert struct_bindings[1].has_default is True
    assert struct_bindings[1].default == "default-tag"
    assert struct_bindings[1].default_factory is None
    assert struct_bindings[2].has_default is True
    assert struct_bindings[2].default is None
    assert struct_bindings[2].default_factory is list

    assert inspect_callable_bindings(SampleService) == ()


def _solve_twice_fast(registry: DIRegistry, key: Any) -> tuple[Any, Any]:
    """Resolve ``key`` twice through the allocation-free sync fast path."""
    scope_index = registry.validate_scope("handler")
    return (
        DIContext.solve_sync_fast(registry, scope_index, key),
        DIContext.solve_sync_fast(registry, scope_index, key),
    )


def _solve_twice_in_context(registry: DIRegistry, key: Any) -> tuple[Any, Any]:
    """Resolve ``key`` across two distinct handler-scoped ``DIContext`` instances."""
    with DIContext(registry, "handler") as first_ctx, DIContext(registry, "handler") as second_ctx:
        return first_ctx.solve_sync(key), second_ctx.solve_sync(key)


def _solve_twice_async(registry: DIRegistry, key: Any) -> tuple[Any, Any]:
    """Resolve ``key`` across two distinct asynchronous ``DIContext`` instances."""

    async def _run() -> tuple[Any, Any]:
        async with DIContext(registry, "handler") as first_ctx, DIContext(registry, "handler") as second_ctx:
            return await first_ctx.solve(key), await second_ctx.solve(key)

    return asyncio.run(_run())


@pytest.mark.parametrize(
    "solve_twice",
    [_solve_twice_fast, _solve_twice_in_context, _solve_twice_async],
    ids=["solve_sync_fast", "build_kwargs_sync", "build_kwargs_async"],
)
def test_request_param_default_factory_is_fresh_per_resolution(solve_twice: Any) -> None:
    """An absent factory-backed request parameter is left to the struct, so each instance gets its own default."""
    registry = DIRegistry([Provider(FactoryQueryStruct, key="filters", scope="handler")]).freeze()
    (declaration,) = registry.get_plan("filters").request_params
    assert declaration.has_default is True
    assert declaration.default is None
    assert declaration.default_factory is list

    first, second = solve_twice(registry, "filters")
    assert first.tags == []
    assert first.tags is not second.tags
    first.tags.append("a")
    assert second.tags == []


def test_request_param_default_factory_yields_to_supplied_value() -> None:
    """A supplied request parameter still wins over the struct field factory."""
    registry = DIRegistry([Provider(FactoryQueryStruct, key="filters", scope="handler")]).freeze()
    resolved = DIContext.solve_sync_fast(
        registry,
        registry.validate_scope("handler"),
        "filters",
        request_params={("query", "tags"): ["a", "b"]},
    )
    assert resolved.tags == ["a", "b"]


@pytest.mark.parametrize(
    "struct_cls",
    [FactoryDefaultStruct, MutableLiteralStruct, _build_forward_ref_struct()],
    ids=["default_factory", "mutable_literal", "forward_ref_fallback"],
)
@pytest.mark.parametrize("solve_twice", [_solve_twice_fast, _solve_twice_in_context], ids=["fast", "context"])
def test_struct_default_factory_is_fresh_per_resolution(
    struct_cls: type[msgspec.Struct],
    solve_twice: Any,
) -> None:
    """Two resolved struct instances never share a factory-built default."""
    items_binding = inspect_callable_bindings(struct_cls)[-1]
    assert items_binding.name == "items"
    assert items_binding.has_default is True
    assert items_binding.default is None
    assert items_binding.default_factory is list
    assert isinstance(hash(items_binding), int)

    registry = DIRegistry([Provider(struct_cls, key="cfg", scope="handler")]).freeze()
    assert all(name != "items" for name, _ in registry.get_plan("cfg").default_params)

    first, second = solve_twice(registry, "cfg")
    assert first is not second
    assert first.items == []
    assert first.items is not second.items
    first.items.append(1)
    assert second.items == []


@pytest.mark.parametrize(
    ("target", "expected"),
    [
        (RenamedReceiverService, [("service", False), ("tag", False)]),
        (VariadicInitService, [("args", True)]),
    ],
)
def test_inspect_callable_bindings_receiver_handling(target: Any, expected: list[tuple[str, bool]]) -> None:
    """The bound receiver is dropped by position, while a leading ``*args`` stays visible as variadic."""
    bindings = inspect_callable_bindings(target)
    assert [(b.name, b.is_variadic) for b in bindings] == expected


@pytest.mark.parametrize(
    "build",
    [
        lambda: Provider.seed(_INVALID_KEY),
        lambda: Provider.seed(""),
        lambda: Provider.value(SampleService(), key=""),
        lambda: Provider.value(SampleService(), key=_INVALID_KEY),
        lambda: provide(key="db", kind="type")(_sync_service_fn),
        lambda: provide(key=SampleService, kind="named")(_sync_service_fn),
        lambda: provide(kind=_INVALID_KIND)(_sync_service_fn),
    ],
)
def test_provider_factories_reject_invalid_key_and_kind(build: Any) -> None:
    """Provider.seed, Provider.value, and provide reject malformed key/kind through Provider validation."""
    with pytest.raises(DIRegistrationError):
        build()


def test_inspect_callable_bindings_variadic_capture() -> None:
    """Variadic *args and **kwargs are captured with is_variadic=True instead of dropped."""

    def bad(normal: int, *args: int, **kwargs: str) -> None:
        return None

    bindings = inspect_callable_bindings(bad)
    assert [(b.name, b.is_variadic) for b in bindings] == [
        ("normal", False),
        ("args", True),
        ("kwargs", True),
    ]


def test_provider_annotated_with_function_local_class_resolves() -> None:
    """Providers annotated with a function-local class resolve through frame-local hint evaluation."""

    class LocalToken:
        """Function-local dependency class invisible to module-level globals."""

        def __init__(self, value: str) -> None:
            self.value = value

    def make_token() -> "LocalToken":
        return LocalToken("local-ok")

    def read_token(token: "TypeDependency[LocalToken]") -> str:
        return f"seen:{token.value}"

    registry = DIRegistry(
        [
            Provider(make_token, scope="app"),
            Provider(read_token, key="reader", scope="request"),
        ]
    ).freeze()

    token_plan = registry.get_plan(LocalToken)
    reader_plan = registry.get_plan("reader")
    assert token_plan.provider.resolved_key is LocalToken
    assert token_plan.has_params is False
    assert reader_plan.dep_params == (("token", LocalToken),)
    assert reader_plan.has_params is True

    with DIContext(registry, "app") as app_ctx, DIContext(registry, "request", parent=app_ctx) as req_ctx:
        assert req_ctx.solve_sync("reader") == "seen:local-ok"
        assert DIContext.solve_sync_fast(registry, 1, "reader", parent=app_ctx) == "seen:local-ok"


def test_provider_plan_has_params_precomputed_for_all_param_kinds() -> None:
    """ProviderPlan.has_params is precomputed False for parameterless/seed plans and True when any param exists."""

    def zero_args() -> str:
        return "zero"

    def with_dep(base: Annotated[str, Dependency("zero")]) -> str:
        return base

    def with_seed(req: SampleRequest) -> str:
        return repr(req)

    def with_query(page: FromQuery[int] = 1) -> int:
        return page

    def with_default(label: str = "x") -> str:
        return label

    registry = DIRegistry()
    registry.register_seed(SampleRequest, scope="request")
    registry.register_many(
        [
            Provider(zero_args, key="zero", scope="app"),
            Provider(with_dep, key="dep", scope="app"),
            Provider(with_seed, key="seed_user", scope="request"),
            Provider(with_query, key="query_user", scope="request"),
            Provider(with_default, key="default_user", scope="app"),
        ]
    )
    registry.freeze()

    assert registry.get_plan(SampleRequest).has_params is False
    assert registry.get_plan("zero").has_params is False
    assert registry.get_plan("dep").has_params is True
    assert registry.get_plan("seed_user").has_params is True
    assert registry.get_plan("query_user").has_params is True
    assert registry.get_plan("default_user").has_params is True


@pytest.mark.anyio
async def test_di_container_topological_resolution_and_cycle_detection() -> None:
    """Verify DIRegistry topological compilation, app/request scopes, and cycle detection."""
    calls = 0

    def provide_config() -> dict[str, str]:
        nonlocal calls
        calls += 1
        return {"env": "prod"}

    async def provide_service(config: NamedDependency[dict[str, str]]) -> str:
        return f"svc:{config['env']}"

    registry = DIRegistry(
        {
            "config": Provider(provide_config, key="config", scope="app"),
            "service": Provider(provide_service, key="service", scope="request"),
        }
    ).freeze()
    assert registry.topological_order == ("config", "service")
    async with (
        DIContext(registry, "app") as app_ctx,
        DIContext(registry, "request", parent=app_ctx) as req_ctx,
    ):
        assert await req_ctx.solve("service") == "svc:prod"
        assert await req_ctx.solve("service") == "svc:prod"
    assert calls == 1

    def provide_a(b: NamedDependency[Any]) -> Any:
        return b

    def provide_b(a: NamedDependency[Any]) -> Any:
        return a

    cycle_registry = DIRegistry()
    cycle_registry.register(Provider(provide_a, key="a", scope="handler"))
    cycle_registry.register(Provider(provide_b, key="b", scope="handler"))
    with pytest.raises(CircularDependencyError, match="Circular dependency"):
        cycle_registry.freeze()


@pytest.mark.anyio
async def test_di_type_resolution_generators_inject_markers_and_scopes() -> None:
    """Verify type-indexed DI resolution, Dependency markers, sync/async generator teardown, and uncached providers."""
    events: list[str] = []

    class DbConfig(msgspec.Struct, frozen=True, gc=False):
        dsn: str = "sqlite:///:memory:"

    class SyncSession:
        def __init__(self, dsn: str) -> None:
            self.dsn = dsn

    class AsyncSession:
        def __init__(self, dsn: str) -> None:
            self.dsn = dsn

    def provide_sync_session(cfg: Annotated[DbConfig, Dependency("replica_cfg")]) -> Iterator[SyncSession]:
        events.append("sync_enter")
        try:
            yield SyncSession(cfg.dsn)
        finally:
            events.append("sync_exit")

    async def provide_async_session(cfg: TypeDependency[DbConfig]) -> AsyncIterator[AsyncSession]:
        events.append("async_enter")
        try:
            yield AsyncSession(cfg.dsn)
        finally:
            events.append("async_exit")

    counter = 0

    def provide_uncached_id() -> int:
        nonlocal counter
        counter += 1
        return counter

    registry = DIRegistry(
        [
            Provider.value(DbConfig(dsn="postgres://primary"), key=DbConfig, scope="app"),
            Provider.value(DbConfig(dsn="postgres://replica"), key="replica_cfg", scope="app"),
            Provider(provide_sync_session, key=SyncSession, kind="type", scope="request"),
            Provider(provide_async_session, key=AsyncSession, kind="type", scope="request"),
            Provider(provide_uncached_id, key="uncached_id", scope="handler"),
        ]
    ).freeze()

    with (
        DIContext(registry, "app") as app_ctx,
        DIContext(registry, "request", parent=app_ctx) as sync_scope,
    ):
        s1 = sync_scope.solve_sync(SyncSession)
        s2 = sync_scope.solve_sync(SyncSession)
        assert s1 is s2
        assert s1.dsn == "postgres://replica"
        with DIContext(registry, "handler", parent=sync_scope) as h1:
            t1 = h1.solve_sync("uncached_id")
            assert h1.solve_sync("uncached_id") == t1
        with DIContext(registry, "handler", parent=sync_scope) as h2:
            t2 = h2.solve_sync("uncached_id")
        assert (t1, t2) == (1, 2)
        assert "sync_exit" not in events
    assert events == ["sync_enter", "sync_exit"]

    events.clear()
    async with (
        DIContext(registry, "app") as app_ctx,
        DIContext(registry, "request", parent=app_ctx) as async_scope,
    ):
        a1 = await async_scope.solve(AsyncSession)
        a2 = await async_scope.solve(AsyncSession)
        assert a1 is a2
        assert a1.dsn == "postgres://primary"
        assert "async_exit" not in events
    assert events == ["async_enter", "async_exit"]

    rpc = ProcedureRouter(
        dependencies={
            "primary": Provider.value(DbConfig(dsn="postgres://rpc-primary"), key="primary", scope="request")
        },
        di_registry=registry,
    )

    @rpc.query()
    async def read_dsn(cfg: Annotated[DbConfig, Dependency("primary")]) -> str:
        return cfg.dsn

    assert isinstance(read_dsn, Procedure)
    assert await rpc.call("read_dsn") == "postgres://rpc-primary"
    await rpc.aclose()


@pytest.mark.parametrize(
    "struct_cls",
    [
        _RouteLayers,
        FieldDefinition,
        Route,
        PasswordPolicy,
        _LocalAccountStateBase,
        LocalAccountState,
        APIKeyConfig,
        LocalAuthConfig,
        OAuthProvider,
        OAuthCompletion,
        _TeardownEntry,
        Dependency,
        InjectionParameter,
        RequestParameter,
        InjectionTarget,
        DependencyBinding,
        Provider,
        ValueGraphDivergence,
        ProviderPlan,
        EmailMessage,
        EmailReceipt,
        WebhookEvent,
        HttpResponseData,
        HTMXResponse,
        StateDeltaFrame,
        ProblemDetailsConfig,
        Procedure,
        _ProcGuardArg,
        _ProcGuardPlan,
        RealtimeSession,
        RealtimeTicket,
        RoomSocket,
        _UpgradeHeaders,
        RateLimitConfig,
        PresentedCredential,
        Authenticated,
        IssuedWebSocketConnectToken,
        WebSocketHandshakeResult,
        ServerSideSessionConfig,
    ],
    ids=lambda cls: cls.__name__,
)
def test_cyclic_capable_framework_structs_enable_gc(struct_cls: type[msgspec.Struct]) -> None:
    """Audited cyclic-capable framework structs enable GC tracking."""
    assert struct_cls.__struct_config__.gc is True


@pytest.mark.parametrize(
    ("candidate", "expected"),
    [
        (SampleStruct, True),
        (msgspec.Struct, False),
        (SampleService, False),
        (int, False),
        ("not-a-type", False),
    ],
    ids=["concrete_struct", "base_struct", "plain_class", "builtin_type", "non_type"],
)
def test_msgspec_di_plugin_has_typed_init(candidate: Any, expected: bool) -> None:
    """MsgspecDIPlugin recognizes concrete msgspec.Struct subclasses via is_struct_type."""
    assert MsgspecDIPlugin().has_typed_init(candidate) is expected
