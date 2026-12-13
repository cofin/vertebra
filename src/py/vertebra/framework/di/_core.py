"""Core DI v3 exceptions, markers, Provider descriptors, target metadata, and callable inspection."""

import contextlib
import enum
import functools
import inspect
import types
import typing
from collections.abc import (
    AsyncGenerator,
    AsyncIterable,
    AsyncIterator,
    Callable,
    Generator,
    Iterable,
    Iterator,
    Mapping,
    Sequence,
)
from typing import Annotated, Any, Final, Literal, TypeVar, Union, get_args, get_origin

import msgspec
from msgspec.inspect import is_struct_type

from vertebra.typing import Empty, VertebraError
from vertebra.utils.module_loader import ensure_module

__all__ = (
    "DEFAULT_SCOPES",
    "CaptiveDependencyError",
    "CircularDependencyError",
    "DIContextClosedError",
    "DIException",
    "DIGraphError",
    "DIRegistrationError",
    "DIResolutionError",
    "DIScopeError",
    "Dependency",
    "DependencyBinding",
    "DependencyKey",
    "DependencyKind",
    "DivergenceError",
    "DivergenceWarning",
    "InjectionParameter",
    "InjectionTarget",
    "MissingProviderError",
    "MissingSeedError",
    "NamedDependency",
    "Provider",
    "ProviderKind",
    "RequestParameter",
    "Scope",
    "ScopeMismatchError",
    "TypeDependency",
    "extract_dependency_marker",
    "format_dependency_key",
    "inspect_callable_bindings",
    "provide",
    "unwrap_optional_type",
)

type DependencyKey = str | type[Any]
type Scope = Literal["app", "request", "handler"]

DEFAULT_SCOPES: Final[tuple[str, ...]] = ("app", "request", "handler")


class ProviderKind(enum.StrEnum):
    """Kind of registry key used to resolve a dependency or provider."""

    NAMED = "named"
    """Resolved by explicit string key or Python parameter name."""
    TYPE = "type"
    """Resolved by concrete Python type identity."""


type DependencyKind = ProviderKind | Literal["named", "type"]


class DIException(VertebraError):
    """Base exception for dependency injection registration, graph, and runtime errors."""


class DIGraphError(DIException):
    """Base exception for dependency registration and static graph validation errors."""


class DIRegistrationError(DIGraphError):
    """Raised when a provider or dependency marker declaration is invalid."""


class CircularDependencyError(DIGraphError):
    """Raised when a dependency graph contains a cycle."""

    cycle: tuple[DependencyKey, ...]

    def __init__(self, cycle: Sequence[DependencyKey], message: str | None = None) -> None:
        """Initialize the cycle error with the ordered cycle path."""
        self.cycle = tuple(cycle)
        if message is None:
            formatted = " -> ".join(format_dependency_key(item) for item in self.cycle)
            message = f"Circular dependency detected: {formatted}"
        super().__init__(message)


class MissingProviderError(DIGraphError):
    """Raised when a required dependency key has no registered provider."""

    key: DependencyKey
    consumer: str

    def __init__(
        self,
        key: DependencyKey,
        consumer: str = "",
        message: str | None = None,
    ) -> None:
        """Initialize the missing provider error with target key and consumer description."""
        self.key = key
        self.consumer = consumer
        if message is None:
            key_label = format_dependency_key(key)
            if consumer:
                message = f"No provider registered for dependency {key_label} required by {consumer}"
            else:
                message = f"No provider registered for dependency {key_label}"
        super().__init__(message)


class CaptiveDependencyError(DIGraphError):
    """Raised when a longer-lived scope depends on a shorter-lived scope."""

    provider_key: DependencyKey
    provider_scope: str
    dependency_key: DependencyKey
    dependency_scope: str

    def __init__(
        self,
        provider_key: DependencyKey,
        provider_scope: str,
        dependency_key: DependencyKey,
        dependency_scope: str,
        message: str | None = None,
    ) -> None:
        """Initialize the captive dependency error with outer and inner scope metadata."""
        self.provider_key = provider_key
        self.provider_scope = provider_scope
        self.dependency_key = dependency_key
        self.dependency_scope = dependency_scope
        if message is None:
            message = (
                f"Captive dependency: provider {format_dependency_key(provider_key)} "
                f"in scope {provider_scope!r} cannot depend on "
                f"{format_dependency_key(dependency_key)} in narrower scope {dependency_scope!r}"
            )
        super().__init__(message)


class DivergenceError(DIGraphError):
    """Raised when registries sharing an outer scope disagree on a provider graph."""

    provider_key: DependencyKey
    scope: str
    divergences: tuple[Any, ...]

    def __init__(
        self,
        provider_key: DependencyKey,
        scope: str,
        message: str | None = None,
        *,
        divergences: Sequence[Any] = (),
    ) -> None:
        """Initialize the divergence error with the conflicting provider key and shared scope."""
        self.provider_key = provider_key
        self.scope = scope
        self.divergences = tuple(divergences)
        if message is None:
            message = (
                f"Registry divergence for shared scope {scope!r} on provider {format_dependency_key(provider_key)}"
            )
        super().__init__(message)


class DivergenceWarning(UserWarning):
    """Warning emitted when registries sharing an outer scope diverge under warn mode."""


class DIResolutionError(DIException):
    """Base exception for runtime dependency resolution errors."""


class ScopeMismatchError(DIResolutionError):
    """Raised when a scope name, hierarchy transition, or provider scope does not match."""


class MissingSeedError(DIResolutionError):
    """Raised when one or more declared scope seeds have not been supplied."""

    keys: tuple[DependencyKey, ...]
    scope: str

    def __init__(
        self,
        keys: DependencyKey | Sequence[DependencyKey],
        scope: str = "",
        message: str | None = None,
    ) -> None:
        """Initialize the missing seed error with missing key metadata and owning scope."""
        if isinstance(keys, (str, type)):
            resolved_keys: tuple[DependencyKey, ...] = (keys,)
        else:
            resolved_keys = tuple(keys)
        self.keys = resolved_keys
        self.scope = scope
        if message is None:
            labels = ", ".join(format_dependency_key(item) for item in resolved_keys)
            if scope:
                message = f"Missing required seed(s) {labels} for scope {scope!r}"
            else:
                message = f"Missing required seed(s) {labels}"
        super().__init__(message)


class DIScopeError(DIResolutionError):
    """Raised when a dependency cannot be resolved in the active execution mode or scope."""


class DIContextClosedError(DIResolutionError):
    """Raised when an operation is attempted on a closed ``DIContext``."""


class Dependency(msgspec.Struct, frozen=True, cache_hash=True):
    """Explicit dependency injection marker attached via ``typing.Annotated``."""

    key: DependencyKey | None = None
    """Optional explicit registry key (string name or Python type)."""
    kind: DependencyKind | None = None
    """Resolution kind; defaults to ``ProviderKind.TYPE`` for type keys and ``ProviderKind.NAMED`` otherwise."""

    def __post_init__(self) -> None:
        """Validate key/kind consistency and normalize ``kind`` to a ``ProviderKind``."""
        inferred_kind = self._validate_key_and_kind(self.key, self.kind, subject="Dependency")
        resolved_kind = inferred_kind if inferred_kind is not None else ProviderKind.NAMED
        if self.kind is not resolved_kind:
            msgspec.structs.force_setattr(self, "kind", resolved_kind)

    @staticmethod
    def _validate_key_and_kind(
        key: Any,
        kind: Any,
        *,
        subject: str,
    ) -> ProviderKind | None:
        """Validate dependency key and kind compatibility and return normalized ``ProviderKind`` when known."""
        normalized_kind: ProviderKind | None
        if kind is None:
            normalized_kind = None
        elif isinstance(kind, ProviderKind):
            normalized_kind = kind
        elif kind == "named":
            normalized_kind = ProviderKind.NAMED
        elif kind == "type":
            normalized_kind = ProviderKind.TYPE
        else:
            msg = f"{subject} kind must be 'named' or 'type', got {kind!r}"
            raise DIRegistrationError(msg)

        if key is None:
            return normalized_kind

        if isinstance(key, str):
            if not key:
                msg = f"{subject} key string must be non-empty"
                raise DIRegistrationError(msg)
            if normalized_kind is ProviderKind.TYPE:
                msg = f"{subject} with string key {key!r} cannot declare kind='type'"
                raise DIRegistrationError(msg)
            return ProviderKind.NAMED

        if isinstance(key, type):
            if normalized_kind is ProviderKind.NAMED:
                msg = f"{subject} with type key {key.__qualname__!r} cannot declare kind='named'"
                raise DIRegistrationError(msg)
            return ProviderKind.TYPE

        msg = f"{subject} key must be a non-empty str or type, got {key!r}"
        raise DIRegistrationError(msg)


class InjectionParameter(msgspec.Struct, frozen=True):
    """Public descriptor for a single dependency-injected parameter on an ``InjectionTarget``."""

    name: str
    """Parameter name declared on the target callable."""
    key: DependencyKey
    """Canonical dependency key resolved for this parameter."""
    kind: ProviderKind = ProviderKind.NAMED
    """Resolution kind (``ProviderKind.NAMED`` or ``ProviderKind.TYPE``)."""
    annotation: Any = Any
    """Unwrapped base annotation of the parameter."""
    has_default: bool = False
    """Whether the parameter provides a default value or factory."""
    default: Any = None
    """Static default value when ``has_default`` is True."""
    allows_none: bool = False
    """Whether ``None`` is accepted by the parameter annotation."""
    is_optional: bool = False
    """Whether an absent provider or seed may fall back cleanly."""


class RequestParameter(msgspec.Struct, frozen=True):
    """Public descriptor for a single request parameter consumed by an ``InjectionTarget``."""

    name: str
    """Parameter name declared on the target callable."""
    location: str
    """Wire location (``path``, ``query``, ``header``, ``cookie``, or ``body``)."""
    wire_name: str
    """Wire parameter name read from the incoming request."""
    annotation: Any = Any
    """Target Python type annotation used for decoding and validation."""
    has_default: bool = False
    """Whether the parameter supplies a default value."""
    default: Any = None
    """Static default value when ``has_default`` is True."""
    required: bool = True
    """Whether the parameter must be present on incoming requests."""


class InjectionTarget(msgspec.Struct, frozen=True):
    """Public validation target representing a callable's dependency and request parameters."""

    name: str
    """Human-readable identifier for diagnostic messages."""
    scope: str = "handler"
    """Execution scope name in which this target resolves its dependencies."""
    parameters: tuple[InjectionParameter, ...] = ()
    """Ordered dependency parameters required by this target."""
    request_parameters: tuple[RequestParameter, ...] = ()
    """Ordered explicit request parameters consumed by this target."""
    fn: Callable[..., Any] | None = None
    """Optional underlying callable inspected to build this target."""

    @classmethod
    def from_callable(
        cls,
        fn: Callable[..., Any],
        *,
        scope: str = "handler",
        name: str | None = None,
        di_plugins: Sequence[Any] = (),
        seed_keys: Iterable[DependencyKey] = (),
    ) -> "InjectionTarget":
        """Inspect ``fn`` and construct an ``InjectionTarget`` capturing its dependencies and request parameters."""
        params_mod = ensure_module("vertebra.framework.params")
        seed_key_set = frozenset(seed_keys)
        bindings = inspect_callable_bindings(fn, di_plugins=di_plugins)
        dep_params: list[InjectionParameter] = []
        req_params: list[RequestParameter] = []
        target_name = str(name or getattr(fn, "__qualname__", None) or getattr(fn, "__name__", None) or repr(fn))

        for binding in bindings:
            if binding.is_variadic:
                continue
            unwrapped = unwrap_optional_type(binding.annotation)
            allows_none = unwrapped is not binding.annotation or binding.annotation is type(None)
            if binding.marker is not None:
                if binding.dependency_key is None:
                    if binding.has_default:
                        continue
                    msg = (
                        f"Target {target_name!r} parameter {binding.name!r} "
                        "declares a TypeDependency marker without a concrete type annotation"
                    )
                    raise DIRegistrationError(msg)
                dep_kind = binding.dependency_kind or (
                    ProviderKind.TYPE if isinstance(binding.dependency_key, type) else ProviderKind.NAMED
                )
                dep_params.append(
                    InjectionParameter(
                        name=binding.name,
                        key=binding.dependency_key,
                        kind=dep_kind,
                        annotation=binding.annotation,
                        has_default=binding.has_default,
                        default=binding.default,
                        allows_none=allows_none,
                        is_optional=binding.has_default,
                    )
                )
                continue

            if isinstance(unwrapped, type) and unwrapped in seed_key_set:
                dep_params.append(
                    InjectionParameter(
                        name=binding.name,
                        key=unwrapped,
                        kind=ProviderKind.TYPE,
                        annotation=binding.annotation,
                        has_default=binding.has_default,
                        default=binding.default,
                        allows_none=allows_none,
                        is_optional=binding.has_default or allows_none,
                    )
                )
                continue

            decl = params_mod.extract_param_declaration(
                binding.name,
                binding.raw_annotation,
                has_default=binding.has_default,
                default=binding.default,
                default_factory=binding.default_factory,
                require_explicit_marker=True,
            )
            if decl is not None:
                req_params.append(
                    RequestParameter(
                        name=decl.param_name,
                        location=decl.location,
                        wire_name=decl.wire_name,
                        annotation=decl.annotation,
                        has_default=decl.has_default,
                        default=decl.default,
                        required=not (decl.has_default or allows_none),
                    )
                )

        return cls(
            name=target_name,
            scope=scope,
            parameters=tuple(dep_params),
            request_parameters=tuple(req_params),
            fn=fn,
        )


class DependencyBinding(msgspec.Struct, frozen=True):
    """Precomputed parameter descriptor produced by callable inspection.

    ``default`` holds a static default value shared by every call. ``default_factory`` is set instead when the
    owning ``msgspec.Struct`` field builds its default per construction; such a binding reports
    ``has_default=True`` with ``default=None``, and consumers leave the argument out so the struct applies its
    own factory.
    """

    name: str
    """Parameter or struct field name."""
    annotation: Any = Any
    """Base annotation after unwrapping ``Annotated`` and PEP 695 aliases."""
    raw_annotation: Any = Any
    """Original resolved annotation preserving ``Annotated`` metadata."""
    marker: Dependency | None = None
    """Explicit ``Dependency`` marker attached to the parameter, if any."""
    dependency_key: DependencyKey | None = None
    """Resolved registry key derived from ``marker`` and ``annotation``."""
    dependency_kind: ProviderKind | None = None
    """Resolved ``ProviderKind`` when ``marker`` is present."""
    skip_validation: bool = False
    """True when ``SkipValidation`` wraps the parameter annotation."""
    has_default: bool = False
    """True when the parameter defines a static default or default factory."""
    default: Any = None
    """Static default value when ``has_default`` is True and ``default_factory`` is None."""
    default_factory: Callable[[], Any] | None = None
    """Zero-argument factory producing per-call defaults for ``msgspec.Struct`` fields."""
    is_variadic: bool = False
    """True for ``*args`` or ``**kwargs`` parameters."""
    is_keyword_only: bool = False
    """True when the callable accepts this parameter only by name."""


class Provider(msgspec.Struct, frozen=True):
    """Immutable dependency provider descriptor with scope, return type, and callable flags."""

    fn: Callable[..., Any] | None = None
    """Callable or class invoked to produce the dependency value, or ``None`` for a seed provider."""
    kind: DependencyKind | None = None
    """Optional lookup kind (``ProviderKind.NAMED`` or ``ProviderKind.TYPE``)."""
    scope: str = "handler"
    """Scope name controlling instance lifetime, caching, and teardown."""
    key: DependencyKey | None = None
    """Optional explicit registry key (string name or Python type)."""
    sync_to_thread: bool | None = None
    """Whether to run synchronous callables or generators on a worker thread during async resolution."""
    signature: inspect.Signature | None = None
    """Optional explicit ``inspect.Signature`` override used when inspecting ``fn``."""
    is_seed: bool = False
    """True when this provider represents an externally seeded value with no callable factory."""
    return_type: type[Any] | None = None
    """Concrete class return type inferred from annotations or provided explicitly."""
    is_async: bool = False
    """True when ``fn`` is a coroutine function or async generator function."""
    is_generator: bool = False
    """True when ``fn`` is a synchronous generator function."""
    is_async_generator: bool = False
    """True when ``fn`` is an asynchronous generator function."""
    resolved_key: DependencyKey = ""
    """Canonical registry key computed during initialization, or ``""`` when deferred to mapping registration."""
    resolved_kind: ProviderKind = ProviderKind.NAMED
    """Canonical ``ProviderKind`` computed during initialization."""

    def __post_init__(self) -> None:
        """Validate provider configuration and precompute resolved key, kind, and callable flags."""
        scope: Any = self.scope
        if not isinstance(scope, str) or not scope:
            msg = f"Provider scope must be a non-empty string, got {scope!r}"
            raise DIRegistrationError(msg)

        normalized_kind = Dependency._validate_key_and_kind(self.key, self.kind, subject="Provider")
        if self.kind is not None and normalized_kind is not None and self.kind is not normalized_kind:
            msgspec.structs.force_setattr(self, "kind", normalized_kind)

        if self.is_seed and self.fn is not None:
            msg = "Seed provider must not define a callable fn"
            raise DIRegistrationError(msg)

        if self.fn is None:
            if self.key is None:
                msg = "Seed provider requires an explicit key"
                raise DIRegistrationError(msg)
            seed_kind = ProviderKind.TYPE if isinstance(self.key, type) else ProviderKind.NAMED
            seed_return_type = self.key if isinstance(self.key, type) else self.return_type
            msgspec.structs.force_setattr(self, "is_seed", True)
            msgspec.structs.force_setattr(self, "resolved_key", self.key)
            msgspec.structs.force_setattr(self, "resolved_kind", seed_kind)
            msgspec.structs.force_setattr(self, "return_type", seed_return_type)
            msgspec.structs.force_setattr(self, "is_async", False)
            msgspec.structs.force_setattr(self, "is_generator", False)
            msgspec.structs.force_setattr(self, "is_async_generator", False)
            return

        dep: object = self.fn
        if not callable(dep):
            msg = f"Provider fn must be callable, got {dep!r}"
            raise DIRegistrationError(msg)

        is_gen, is_async_gen, is_async = self._inspect_callable_flags(dep)
        inferred_return = self.return_type if self.return_type is not None else self._infer_provider_type(dep)
        resolved_key, resolved_kind = self._resolve_provider_key_and_kind(
            dep=dep,
            key=self.key,
            kind=normalized_kind,
            return_type=inferred_return,
        )

        msgspec.structs.force_setattr(self, "return_type", inferred_return)
        msgspec.structs.force_setattr(self, "is_generator", is_gen)
        msgspec.structs.force_setattr(self, "is_async_generator", is_async_gen)
        msgspec.structs.force_setattr(self, "is_async", is_async)
        msgspec.structs.force_setattr(self, "resolved_key", resolved_key)
        msgspec.structs.force_setattr(self, "resolved_kind", resolved_kind)

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        """Invoke the underlying provider callable directly, raising for seed providers."""
        if self.is_seed or self.fn is None:
            msg = f"Cannot call seed provider {format_dependency_key(self.resolved_key)}"
            raise DIResolutionError(msg)
        return self.fn(*args, **kwargs)

    @classmethod
    def seed(cls, key: DependencyKey, scope: str = "handler") -> "Provider":
        """Construct a seed provider whose value is supplied externally at scope entry."""
        return cls(
            fn=None,
            kind=ProviderKind.TYPE if isinstance(key, type) else ProviderKind.NAMED,
            scope=scope,
            key=key,
            is_seed=True,
        )

    @classmethod
    def value(
        cls,
        instance: Any,
        *,
        key: DependencyKey | None = None,
        scope: str = "app",
    ) -> "Provider":
        """Construct a constant provider returning a pre-built instance."""
        instance_type = type(instance)
        if key is None:
            if instance_type in _BUILTIN_SCALAR_TYPES:
                msg = f"Provider.value requires an explicit key for builtin scalar type {instance_type.__name__!r}"
                raise DIRegistrationError(msg)
            resolved_key: DependencyKey = instance_type
        else:
            resolved_key = key

        def _constant() -> Any:
            return instance

        return cls(
            fn=_constant,
            kind=ProviderKind.TYPE if isinstance(resolved_key, type) else ProviderKind.NAMED,
            scope=scope,
            key=resolved_key,
            return_type=instance_type if instance_type not in _BUILTIN_SCALAR_TYPES else None,
        )

    @staticmethod
    def _inspect_callable_flags(dep: Callable[..., Any]) -> tuple[bool, bool, bool]:
        """Return ``(is_generator, is_async_generator, is_async)`` for a provider callable."""
        if inspect.isclass(dep):
            return False, False, False

        unwrapped = _resolve_callable_target(dep)
        is_gen = inspect.isgeneratorfunction(unwrapped)
        is_async_gen = inspect.isasyncgenfunction(unwrapped)
        is_async = inspect.iscoroutinefunction(unwrapped) or is_async_gen
        return is_gen, is_async_gen, is_async

    @staticmethod
    def _resolve_provider_key_and_kind(
        *,
        dep: Callable[..., Any],
        key: DependencyKey | None,
        kind: ProviderKind | None,
        return_type: type[Any] | None,
    ) -> tuple[DependencyKey, ProviderKind]:
        """Resolve the canonical registry key and kind for a non-seed provider.

        Anonymous callables without an explicit ``key`` resolve to ``("", ProviderKind.NAMED)`` so
        mapping-based declarations can bind the key at registration time.
        """
        if key is not None:
            resolved_kind = ProviderKind.TYPE if isinstance(key, type) else ProviderKind.NAMED
            return key, resolved_kind

        if kind is ProviderKind.TYPE:
            if return_type is None or return_type is type(None):
                msg = f"Cannot infer type key for provider {dep!r}: add a concrete return annotation or specify key=..."
                raise DIRegistrationError(msg)
            return return_type, ProviderKind.TYPE

        if kind is ProviderKind.NAMED:
            return Provider._infer_provider_name(dep), ProviderKind.NAMED

        if return_type is not None and return_type not in _BUILTIN_SCALAR_TYPES:
            return return_type, ProviderKind.TYPE

        return Provider._infer_provider_name(dep), ProviderKind.NAMED

    @staticmethod
    def _infer_provider_name(dep: Callable[..., Any]) -> str:
        """Infer a named dependency key from a callable name, returning ``""`` for anonymous callables."""
        base_dep: Any = dep
        while isinstance(base_dep, functools.partial):
            base_dep = base_dep.func
        name = getattr(base_dep, "__name__", None)
        if not isinstance(name, str) or not name or name == "<lambda>":
            return ""
        return name

    @staticmethod
    def _infer_provider_type(fn: Callable[..., Any]) -> type[Any] | None:
        """Infer the concrete class type produced by a provider callable or class."""
        if inspect.isclass(fn):
            return fn
        target = _resolve_callable_target(fn)
        hints = _safe_get_type_hints(target)
        ret = hints.get("return", inspect.Parameter.empty)
        if ret is inspect.Parameter.empty:
            try:
                ret = inspect.signature(fn).return_annotation
            except (TypeError, ValueError):
                return None
        if ret is inspect.Parameter.empty or ret is None or ret is type(None) or ret is Any:
            return None
        base_ret, _, _ = extract_dependency_marker(ret)
        origin = get_origin(base_ret)
        if origin in _GENERATOR_ORIGINS:
            args = get_args(base_ret)
            if args:
                base_ret, _, _ = extract_dependency_marker(args[0])
        if base_ret is None or base_ret is type(None) or base_ret is Any:
            return None
        if inspect.isclass(base_ret):
            return base_ret
        return None


def provide(
    scope: str = "handler",
    kind: DependencyKind | None = None,
    key: DependencyKey | None = None,
    sync_to_thread: bool | None = None,
    signature: inspect.Signature | None = None,
) -> Callable[[Callable[..., Any]], Provider]:
    """Return a decorator wrapping a callable or class in a ``Provider`` descriptor."""
    scope_val: Any = scope
    if not isinstance(scope_val, str) or not scope_val:
        msg = (
            f"provide() expects a non-empty scope string as its first argument, got {scope_val!r}; "
            "use @provide() with parentheses or Provider(fn, ...)"
        )
        raise DIRegistrationError(msg)

    def _decorator(target: Callable[..., Any]) -> Provider:
        return Provider(
            fn=target,
            kind=kind,
            scope=scope,
            key=key,
            sync_to_thread=sync_to_thread,
            signature=signature,
        )

    return _decorator


def extract_dependency_marker(annotation: Any) -> tuple[Any, Dependency | None, bool]:
    """Unwrap nested ``Annotated`` and PEP 695 aliases into ``(base_type, Dependency | None, skip_validation)``."""
    return _extract_dependency_marker(annotation, seen_aliases=set())


def format_dependency_key(key: DependencyKey) -> str:
    """Format a dependency key for human-readable error messages."""
    if isinstance(key, type):
        return f"{key.__module__}.{key.__qualname__}"
    return repr(key)


def unwrap_optional_type(annotation: Any) -> Any:
    """Return the non-None member of a single-member Optional union, or the original annotation."""
    origin = get_origin(annotation)
    if origin is Union or origin is types.UnionType:
        non_none = [arg for arg in get_args(annotation) if arg is not type(None)]
        if len(non_none) == 1:
            return non_none[0]
    return annotation


def inspect_callable_bindings(
    fn: Callable[..., Any],
    *,
    di_plugins: Sequence[Any] = (),
    signature: inspect.Signature | None = None,
    hints: Mapping[str, Any] | None = None,
) -> tuple[DependencyBinding, ...]:
    """Inspect dependency bindings, reusing resolved hints when a signature is supplied."""
    if signature is not None:
        if hints is None:
            hint_target = (
                fn.__init__
                if (inspect.isclass(fn) and fn.__init__ is not object.__init__)
                else _resolve_callable_target(fn)
            )
            hints = _safe_get_type_hints(hint_target)
        return _bindings_from_signature(signature, hints, skip_receiver=False)

    if inspect.isclass(fn):
        for plugin in di_plugins:
            has_typed_init = getattr(plugin, "has_typed_init", None)
            if callable(has_typed_init) and has_typed_init(fn):
                sig, plugin_hints = plugin.get_typed_init(fn)
                factory_map = _struct_factory_map(fn) if is_struct_type(fn) else None
                return _bindings_from_signature(
                    sig,
                    plugin_hints,
                    skip_receiver=False,
                    from_di_plugin=True,
                    factory_map=factory_map,
                )

        if is_struct_type(fn) and fn is not msgspec.Struct:
            return _bindings_from_struct(fn)

        if fn.__init__ is object.__init__:
            if fn.__new__ is object.__new__:
                return ()
            try:
                sig = inspect.signature(fn)
            except (TypeError, ValueError):
                return ()
            hints = _safe_get_type_hints(fn.__new__)
            return _bindings_from_signature(sig, hints, skip_receiver=False)

        try:
            sig = inspect.signature(fn.__init__)
        except (TypeError, ValueError):
            return ()
        hints = _safe_get_type_hints(fn.__init__)
        return _bindings_from_signature(sig, hints, skip_receiver=True)

    try:
        sig = inspect.signature(fn)
    except (TypeError, ValueError):
        return ()

    hint_target = _resolve_callable_target(fn)
    hints = _safe_get_type_hints(hint_target)
    return _bindings_from_signature(sig, hints, skip_receiver=False)


_T = TypeVar("_T")
NamedDependency = Annotated[_T, Dependency(kind=ProviderKind.NAMED)]
TypeDependency = Annotated[_T, Dependency(kind=ProviderKind.TYPE)]

_BUILTIN_SCALAR_TYPES: Final[frozenset[type[Any]]] = frozenset(
    {
        str,
        int,
        float,
        bool,
        bytes,
        bytearray,
        memoryview,
        dict,
        list,
        tuple,
        set,
        frozenset,
        complex,
        type(None),
        object,
    }
)

_GENERATOR_ORIGINS: Final[frozenset[Any]] = frozenset(
    {
        Iterator,
        Iterable,
        Generator,
        AsyncIterator,
        AsyncIterable,
        AsyncGenerator,
        typing.Iterator,
        typing.Iterable,
        typing.Generator,
        typing.AsyncIterator,
        typing.AsyncIterable,
        typing.AsyncGenerator,
    }
)


def _resolve_callable_target(fn: Callable[..., Any]) -> Any:
    """Resolve a partial or callable object instance to its underlying function target."""
    target: Any = fn.func if isinstance(fn, functools.partial) else fn
    if inspect.isroutine(target) or inspect.isclass(target):
        return target
    if callable(target):
        return target.__call__
    return target


def _expand_type_alias(annotation: Any, seen_aliases: set[int]) -> Any:
    """Expand a PEP 695 ``TypeAliasType`` or parameterized alias application one step."""
    if isinstance(annotation, typing.TypeAliasType):
        alias_id = id(annotation)
        if alias_id in seen_aliases:
            return annotation
        seen_aliases.add(alias_id)
        return annotation.__value__

    origin = get_origin(annotation)
    if isinstance(origin, typing.TypeAliasType):
        alias_id = id(origin)
        if alias_id in seen_aliases:
            return annotation
        seen_aliases.add(alias_id)
        args = get_args(annotation)
        value = origin.__value__
        type_params = origin.__type_params__
        param_map = dict(zip(type_params, args, strict=False))
        if value in param_map:
            return param_map[value]
        value_params: tuple[Any, ...] = getattr(value, "__parameters__", ())
        if value_params:
            ordered_args = tuple(param_map.get(param, param) for param in value_params)
            if len(ordered_args) == 1:
                return value[ordered_args[0]]
            return value[ordered_args]
        return value

    return annotation


def _extract_dependency_marker(
    annotation: Any,
    *,
    seen_aliases: set[int],
) -> tuple[Any, Dependency | None, bool]:
    """Recursively unwrap PEP 695 aliases and ``Annotated`` metadata layers."""
    expanded = _expand_type_alias(annotation, seen_aliases)
    if expanded is not annotation:
        return _extract_dependency_marker(expanded, seen_aliases=seen_aliases)

    origin = get_origin(annotation)
    if origin is not Annotated:
        return annotation, None, False

    args = get_args(annotation)
    if not args:
        return annotation, None, False

    base_type = args[0]
    skip_marker = _skip_validation_marker_type()
    found_dep: Dependency | None = None
    found_skip = False
    for meta in args[1:]:
        if isinstance(meta, Dependency):
            if found_dep is None:
                found_dep = meta
        elif isinstance(meta, type) and issubclass(meta, Dependency):
            if found_dep is None:
                found_dep = meta()
        elif isinstance(meta, skip_marker) or (isinstance(meta, type) and issubclass(meta, skip_marker)):
            found_skip = True

    inner_base, inner_dep, inner_skip = _extract_dependency_marker(base_type, seen_aliases=seen_aliases)
    merged_dep = found_dep if found_dep is not None else inner_dep
    skip_validation = found_skip or inner_skip
    return inner_base, merged_dep, skip_validation


@functools.cache
def _skip_validation_marker_type() -> type[Any]:
    """Return the internal ``_SkipValidation`` metadata class owned by ``vertebra.framework.params``.

    ``vertebra.framework.params`` imports ``Dependency`` from this module, so the class is looked up on
    first use and cached instead of being imported at module load.
    """
    marker_type: type[Any] = ensure_module("vertebra.framework.params._markers")._SkipValidation
    return marker_type


def _resolve_binding_dependency(
    name: str,
    base_type: Any,
    marker: Dependency | None,
) -> tuple[DependencyKey | None, ProviderKind | None]:
    """Resolve dependency key and kind from an explicit ``Dependency`` marker.

    A parameterized generic class such as ``Client[Session]`` resolves under its origin class, the key its
    provider is registered with.
    """
    if marker is None:
        return None, None
    marker_kind = (
        marker.kind
        if isinstance(marker.kind, ProviderKind)
        else (ProviderKind(marker.kind) if marker.kind is not None else ProviderKind.NAMED)
    )
    if marker.key is not None:
        return marker.key, ProviderKind.TYPE if isinstance(marker.key, type) else ProviderKind.NAMED
    if marker_kind is ProviderKind.TYPE:
        candidate = unwrap_optional_type(base_type)
        if not isinstance(candidate, type):
            origin = get_origin(candidate)
            if isinstance(origin, type):
                candidate = origin
        if isinstance(candidate, type):
            return candidate, ProviderKind.TYPE
        return None, ProviderKind.TYPE
    return name, ProviderKind.NAMED


def _struct_factory_map(struct_cls: type[msgspec.Struct]) -> dict[str, Callable[[], Any]]:
    """Extract per-field default_factory callables from a msgspec.Struct subclass."""
    try:
        rows = [
            (field.name, field.default_factory)
            for field in msgspec.structs.fields(struct_cls)
            if field.default_factory is not msgspec.NODEFAULT
        ]
    except (NameError, TypeError):
        rows = [
            (name, factory)
            for name, _ann, _default, factory in _local_struct_fields(struct_cls)
            if factory is not msgspec.NODEFAULT
        ]
    return dict(rows)


def _bindings_from_signature(
    sig: inspect.Signature,
    hints: Mapping[str, Any],
    *,
    skip_receiver: bool,
    from_di_plugin: bool = False,
    factory_map: dict[str, Callable[[], Any]] | None = None,
) -> tuple[DependencyBinding, ...]:
    """Convert an ``inspect.Signature`` and resolved type hints into ``DependencyBinding`` entries.

    ``skip_receiver`` drops the leading positional parameter of an unbound ``__init__`` whatever its name;
    a leading ``*args`` is kept so variadic initializers stay visible to callers.
    """
    bindings: list[DependencyBinding] = []
    for index, (name, param) in enumerate(sig.parameters.items()):
        if (
            skip_receiver
            and index == 0
            and param.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
        ):
            continue
        raw_ann = hints.get(name, param.annotation)
        has_default = param.default is not inspect.Parameter.empty
        if from_di_plugin and param.default is Empty:
            default_value = None
            default_factory: Callable[[], Any] | None = factory_map.get(name) if factory_map is not None else None
            if default_factory is None:
                msg = f"DI plugin signature marks parameter {name!r} as factory-defaulted without a default factory"
                raise DIRegistrationError(msg)
        else:
            default_value = param.default if has_default else None
            default_factory = None
        bindings.append(
            _build_binding(
                name,
                Any if raw_ann is inspect.Parameter.empty else raw_ann,
                has_default=has_default,
                default=default_value,
                default_factory=default_factory,
                is_variadic=param.kind in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD),
                is_keyword_only=param.kind is inspect.Parameter.KEYWORD_ONLY,
            )
        )
    return tuple(bindings)


def _bindings_from_struct(struct_cls: type[msgspec.Struct]) -> tuple[DependencyBinding, ...]:
    """Extract ``DependencyBinding`` descriptors for a ``msgspec.Struct`` subclass.

    A field declared with ``default_factory`` (or a mutable literal that msgspec copies per instance) carries
    the factory on the binding without calling it, so every construction receives its own default.
    """
    try:
        struct_fields = [
            (field.name, field.type, field.default, field.default_factory)
            for field in msgspec.structs.fields(struct_cls)
        ]
    except (NameError, TypeError):
        struct_fields = _local_struct_fields(struct_cls)

    return tuple(
        _build_binding(
            name,
            raw_ann,
            has_default=default is not msgspec.NODEFAULT or factory is not msgspec.NODEFAULT,
            default=None if default is msgspec.NODEFAULT else default,
            default_factory=None if factory is msgspec.NODEFAULT else factory,
        )
        for name, raw_ann, default, factory in struct_fields
    )


def _local_struct_fields(struct_cls: type[msgspec.Struct]) -> list[tuple[str, Any, Any, Any]]:
    """Return ``(name, annotation, default, default_factory)`` rows when forward references need frame locals.

    Missing defaults and factories are reported as ``msgspec.NODEFAULT``, matching ``msgspec.structs.fields``.
    """
    field_names = struct_cls.__struct_fields__
    struct_defaults: tuple[Any, ...] = getattr(struct_cls, "__struct_defaults__", ())
    default_offset = len(field_names) - len(struct_defaults)
    hints = _safe_get_type_hints(struct_cls)

    rows: list[tuple[str, Any, Any, Any]] = []
    for index, name in enumerate(field_names):
        default: Any = msgspec.NODEFAULT
        factory: Any = msgspec.NODEFAULT
        if index >= default_offset:
            raw_default = struct_defaults[index - default_offset]
            factory_fn = getattr(raw_default, "factory", None)
            if callable(factory_fn):
                factory = factory_fn
            else:
                default = raw_default
        rows.append((name, hints.get(name, Any), default, factory))
    return rows


def _build_binding(
    name: str,
    raw_annotation: Any,
    *,
    has_default: bool,
    default: Any,
    default_factory: Callable[[], Any] | None = None,
    is_variadic: bool = False,
    is_keyword_only: bool = False,
) -> DependencyBinding:
    """Build one ``DependencyBinding`` from a parameter or struct field annotation and its default."""
    base_type, marker, skip_validation = extract_dependency_marker(raw_annotation)
    dep_key, dep_kind = _resolve_binding_dependency(name, base_type, marker)
    return DependencyBinding(
        name=name,
        annotation=base_type,
        raw_annotation=raw_annotation,
        marker=marker,
        dependency_key=dep_key,
        dependency_kind=dep_kind,
        skip_validation=skip_validation,
        has_default=has_default,
        default=default,
        default_factory=default_factory,
        is_variadic=is_variadic,
        is_keyword_only=is_keyword_only,
    )


def _safe_get_type_hints(target: Any) -> dict[str, Any]:
    """Extract resolved type hints with ``include_extras=True`` and caller-local fallback."""
    unwrapped = inspect.unwrap(target)
    localns = dict(getattr(unwrapped, "__globals__", {}) or {})
    with contextlib.suppress(TypeError, ValueError):
        localns.update(inspect.getclosurevars(unwrapped).nonlocals)
    try:
        return typing.get_type_hints(unwrapped, globalns=localns, localns=localns, include_extras=True)
    except (NameError, TypeError, AttributeError, ValueError, SyntaxError, KeyError):
        frame = inspect.currentframe()
        try:
            caller = frame.f_back if frame is not None else None
            depth = 0
            while caller is not None and depth < 12:
                if caller.f_code.co_filename != __file__:
                    for name, value in caller.f_locals.items():
                        localns.setdefault(name, value)
                caller = caller.f_back
                depth += 1
            localns.setdefault("NamedDependency", NamedDependency)
            localns.setdefault("TypeDependency", TypeDependency)
        finally:
            del frame
        try:
            return typing.get_type_hints(unwrapped, globalns=localns, localns=localns, include_extras=True)
        except (NameError, TypeError, AttributeError, ValueError, SyntaxError, KeyError):
            raw_annotations = dict(getattr(unwrapped, "__annotations__", getattr(target, "__annotations__", {})) or {})
            resolved: dict[str, Any] = {}
            for key, val in raw_annotations.items():
                if isinstance(val, str):
                    try:
                        resolved[key] = eval(val, localns, localns)
                    except (NameError, TypeError, AttributeError, ValueError, SyntaxError, KeyError):
                        resolved[key] = val
                else:
                    resolved[key] = val
            return resolved
