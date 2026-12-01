"""Unit tests for DI v3 core exceptions, markers, Provider, @provide, and callable inspection."""

from __future__ import annotations

import asyncio
import inspect
from collections.abc import AsyncGenerator, AsyncIterator, Generator, Iterator
from typing import Annotated, Any

import msgspec
import pytest

from vertebra.framework.di import (
    DEFAULT_SCOPES,
    CaptiveDependencyError,
    CircularDependencyError,
    Dependency,
    DependencyBinding,
    DIContext,
    DIDivergenceError,
    DIError,
    DIRegistrationError,
    DIRegistry,
    DIScopeError,
    MissingProviderError,
    NamedDependency,
    Provider,
    TypeDependency,
    extract_dependency_marker,
    inspect_callable_bindings,
    provide,
)
from vertebra.framework.params import FromQuery, SkipValidation, SkipValidationMarker
from vertebra.typing import VertebraError


class SampleService:
    """Sample non-scalar service class for DI provider tests."""


class SampleRequest:
    """Sample framework request class for seed provider tests."""


class CustomState(dict[str, Any]):
    """Sample dict subclass representing non-scalar application state."""


class SkipValidationLookalike(msgspec.Struct, frozen=True, gc=False):
    """Unrelated marker that must not be mistaken for the framework SkipValidationMarker."""


SkipValidationLookalike.__name__ = "SkipValidationMarker"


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
        items: list[LocalItem] = msgspec.field(default_factory=list)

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
    """All seven DI exception classes inherit from DIError and expose structured metadata."""
    assert issubclass(DIError, VertebraError)
    assert issubclass(DIRegistrationError, DIError)
    assert issubclass(DIScopeError, DIError)

    cycle_err = CircularDependencyError(("a", SampleService, "a"))
    assert isinstance(cycle_err, DIError)
    assert cycle_err.cycle == ("a", SampleService, "a")

    missing_err = MissingProviderError("db", "get_user")
    assert isinstance(missing_err, DIError)
    assert missing_err.key == "db"
    assert missing_err.consumer == "get_user"

    captive_err = CaptiveDependencyError(SampleService, "app", "session", "request")
    assert isinstance(captive_err, DIError)
    assert captive_err.provider_key is SampleService
    assert captive_err.provider_scope == "app"
    assert captive_err.dependency_key == "session"
    assert captive_err.dependency_scope == "request"

    div_err = DIDivergenceError(SampleService, "app")
    assert isinstance(div_err, DIError)
    assert div_err.provider_key is SampleService
    assert div_err.scope == "app"


@pytest.mark.parametrize(
    ("kwargs", "expected_key", "expected_kind", "expected_skip"),
    [
        ({}, None, None, False),
        ({"key": "db"}, "db", "named", False),
        ({"key": SampleService}, SampleService, "type", False),
        ({"key": "db", "kind": "named", "skip_validation": True}, "db", "named", True),
        ({"kind": "type"}, None, "type", False),
    ],
)
def test_dependency_marker_valid(
    kwargs: dict[str, Any],
    expected_key: Any,
    expected_kind: Any,
    expected_skip: bool,
) -> None:
    """Valid Dependency markers populate key, inferred kind, and skip_validation cleanly."""
    marker = Dependency(**kwargs)
    assert marker.key == expected_key
    assert marker.kind == expected_kind
    assert marker.skip_validation is expected_skip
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
            Annotated[SampleService, Dependency("k", skip_validation=True)],
            SampleService,
            Dependency("k", kind="named", skip_validation=True),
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
        (Annotated[SampleService, SkipValidationMarker], SampleService, None, True),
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


def test_provide_bare_and_parameterized() -> None:
    """@provide works bare and parameterized, producing frozen Providers with accurate metadata."""
    bare_type = provide(_sync_service_fn)
    assert isinstance(bare_type, Provider)
    assert bare_type.resolved_key is SampleService
    assert bare_type.resolved_kind == "type"
    assert bare_type.scope == "handler"
    assert bare_type.return_type is SampleService
    assert bare_type.is_async is False
    assert bare_type.is_generator is False
    assert bare_type.is_async_generator is False

    bare_named = provide(_sync_scalar_fn)
    assert bare_named.resolved_key == "_sync_scalar_fn"
    assert bare_named.resolved_kind == "named"
    assert bare_named.return_type is str

    param_async = provide(scope="request", key="db", use_cache=False, sync_to_thread=False)(_async_db_fn)
    assert param_async.resolved_key == "db"
    assert param_async.resolved_kind == "named"
    assert param_async.scope == "request"
    assert param_async.is_async is True
    assert param_async.is_generator is False
    assert param_async.is_async_generator is False
    assert param_async.use_cache is False
    assert param_async.sync_to_thread is False

    class_provider = provide(SampleService)
    assert class_provider.resolved_key is SampleService
    assert class_provider.resolved_kind == "type"
    assert class_provider.return_type is SampleService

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
        {"dependency": _unannotated_fn, "kind": "type"},
        {"dependency": _any_return_fn, "kind": "type"},
        {"dependency": _none_return_fn, "kind": "type"},
        {"dependency": None, "is_seed": False},
        {"dependency": _sync_service_fn, "key": "db", "kind": "type"},
        {"dependency": _sync_service_fn, "key": SampleService, "kind": "named"},
        {"dependency": _sync_service_fn, "scope": ""},
        {"dependency": lambda: 1},
    ],
)
def test_provider_validation_errors(kwargs: dict[str, Any]) -> None:
    """Invalid Provider configurations raise DIRegistrationError at construction time."""
    with pytest.raises(DIRegistrationError):
        Provider(**kwargs)


@pytest.mark.parametrize(
    ("key", "scope", "expected_kind"),
    [
        (SampleRequest, "request", "type"),
        ("task_id", "request", "named"),
        (CustomState, "app", "type"),
    ],
)
def test_provider_seed(key: Any, scope: str, expected_kind: str) -> None:
    """Provider.seed constructs seed providers with dependency=None and resolved key/kind."""
    seed = Provider.seed(key, scope=scope)
    assert seed.is_seed is True
    assert seed.dependency is None
    assert seed.scope == scope
    assert seed.resolved_key == key
    assert seed.resolved_kind == expected_kind


def test_provider_value_and_scalar_guard() -> None:
    """Provider.value infers non-scalar class keys and accepts explicit keys for scalars."""
    svc = SampleService()
    svc_provider = Provider.value(svc)
    assert svc_provider.scope == "app"
    assert svc_provider.resolved_key is SampleService
    assert svc_provider.resolved_kind == "type"
    assert svc_provider.return_type is SampleService
    assert svc_provider.dependency is not None
    assert svc_provider.dependency() is svc
    assert inspect_callable_bindings(svc_provider.dependency) == ()

    state = CustomState(env="test")
    state_provider = Provider.value(state)
    assert state_provider.resolved_key is CustomState
    assert state_provider.resolved_kind == "type"

    token_provider = Provider.value("test-token-placeholder", key="api_token", scope="request")
    assert token_provider.scope == "request"
    assert token_provider.resolved_key == "api_token"
    assert token_provider.resolved_kind == "named"
    assert token_provider.dependency is not None
    assert token_provider.dependency() == "test-token-placeholder"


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
    """Resolve ``key`` twice through an entered ``DIContext``."""
    with DIContext(registry, "handler") as ctx:
        return ctx.solve_sync(key), ctx.solve_sync(key)


def _solve_twice_async(registry: DIRegistry, key: Any) -> tuple[Any, Any]:
    """Resolve ``key`` twice through the asynchronous ``DIContext`` path."""

    async def _run() -> tuple[Any, Any]:
        async with DIContext(registry, "handler") as ctx:
            return await ctx.solve(key), await ctx.solve(key)

    return asyncio.run(_run())


@pytest.mark.parametrize(
    "solve_twice",
    [_solve_twice_fast, _solve_twice_in_context, _solve_twice_async],
    ids=["solve_sync_fast", "build_kwargs_sync", "build_kwargs_async"],
)
def test_request_param_default_factory_is_fresh_per_resolution(solve_twice: Any) -> None:
    """An absent factory-backed request parameter is left to the struct, so each instance gets its own default."""
    registry = DIRegistry([Provider(FactoryQueryStruct, key="filters", scope="handler", use_cache=False)]).freeze()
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
    registry = DIRegistry([Provider(FactoryQueryStruct, key="filters", scope="handler", use_cache=False)]).freeze()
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

    registry = DIRegistry([Provider(struct_cls, key="cfg", scope="handler", use_cache=False)]).freeze()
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
        lambda: provide(_sync_service_fn, key="db", kind="type"),
        lambda: provide(key=SampleService, kind="named")(_sync_service_fn),
        lambda: provide(_sync_service_fn, kind=_INVALID_KIND),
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
