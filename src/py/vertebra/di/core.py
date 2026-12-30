"""Core DI exceptions, markers, Provider descriptors, target metadata, and callable inspection."""

import asyncio
import contextlib
import contextvars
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
from typing import TYPE_CHECKING, Annotated, Any, Final, Literal, TypeVar, Union, cast, get_args, get_origin

import msgspec
from msgspec.inspect import is_struct_type

from vertebra.di._helpers import (
    _bounded_repr,
    _describe_callable,
    _describe_provider,
    _format_key,
    _format_key_chain,
    _format_scope_chain,
    _suggest_key,
)
from vertebra.typing import Empty, VertebraError

if TYPE_CHECKING:
    from vertebra.di._context import DIContext
    from vertebra.di.registry import ValueGraphDivergence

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
    "register_param_extractor",
    "register_skip_validation_marker",
    "unwrap_optional_type",
)

type DependencyKey = str | type[Any]
type Scope = Literal["app", "request", "handler"]

DEFAULT_SCOPES: Final[tuple[str, ...]] = ("app", "request", "handler")
_DEFAULT_SCOPE: Final[str] = "handler"
_INJECTION_TARGET_CACHE_ATTR: Final[str] = "__vertebra_injection_target__"

_PARAM_EXTRACTOR: Callable[..., Any] | None = None
_SKIP_VALIDATION_MARKER: type[Any] | None = None


def register_param_extractor(extractor: Callable[..., Any]) -> None:
    """Register the optional parameter declaration extractor owned by the framework layer."""
    global _PARAM_EXTRACTOR
    _PARAM_EXTRACTOR = extractor


def register_skip_validation_marker(marker_type: type[Any]) -> None:
    """Register the optional skip-validation metadata marker owned by the framework layer."""
    global _SKIP_VALIDATION_MARKER
    _SKIP_VALIDATION_MARKER = marker_type


class ProviderKind(enum.StrEnum):
    """Kind of registry key used to resolve a dependency or provider."""

    NAMED = "named"
    """Resolved by explicit string key or Python parameter name."""
    TYPE = "type"
    """Resolved by concrete Python type identity."""


type DependencyKind = ProviderKind | Literal["named", "type"]


class _CallableForm(enum.Enum):
    ASYNC = enum.auto()
    SYNC = enum.auto()
    ASYNC_GENERATOR = enum.auto()
    GENERATOR = enum.auto()
    SEED = enum.auto()

    @classmethod
    def from_callable(cls, fn: Any) -> "_CallableForm":
        """Classify a callable, class, or functools.partial by invocation form."""
        target = _unwrap_partial(fn)
        if isinstance(target, type):
            return cls.SYNC
        target_type: Any = type(target)
        call = target if inspect.isroutine(target) else (target_type.__call__ if callable(target) else None)
        if inspect.isasyncgenfunction(call):
            return cls.ASYNC_GENERATOR
        if inspect.iscoroutinefunction(call):
            return cls.ASYNC
        if inspect.isgeneratorfunction(call):
            return cls.GENERATOR
        return cls.SYNC


class DIException(VertebraError):
    """Base exception for dependency injection registration, graph, and runtime errors."""


class DIGraphError(DIException):
    """Base exception for dependency registration and static graph validation errors."""


class DIRegistrationError(DIGraphError):
    """Raised when a provider or dependency marker declaration is invalid."""


class MissingProviderError(DIGraphError):
    """Raised when a dependency has no provider registered in the registry."""

    key: Any
    path: tuple[Any, ...]
    registry_name: str | None

    def __init__(
        self,
        key: Any,
        *,
        path: tuple[Any, ...] = (),
        registry_name: str | None = None,
        known_keys: Iterable[Any] = (),
        required_by: "Provider | InjectionTarget | None" = None,
    ) -> None:
        """Initialize the missing provider error with path, owner, and close-match suggestions."""
        self.key = key
        self.path = path
        self.registry_name = registry_name
        subject = (
            "No provider is registered" if registry_name is None else f"Registry {registry_name!r} has no provider"
        )
        message = f"{subject} for dependency {_format_key(key)}."
        if required_by is not None and required_by.fn is not None:
            message += f"\n  required by: {_describe_callable(required_by.fn)}"
        if len(path) > 1:
            message += f"\n  dependency path: {_format_key_chain(path)}"
        message += _suggest_key(key, known_keys)
        super().__init__(message)


class CircularDependencyError(DIGraphError):
    """Raised when a dependency graph contains a cycle."""

    cycle: tuple[Any, ...]
    registry_name: str | None

    def __init__(self, cycle: tuple[Any, ...] | Sequence[Any], *, registry_name: str | None = None) -> None:
        """Initialize the cycle error with the ordered cycle path."""
        self.cycle = tuple(cycle)
        self.registry_name = registry_name
        message = f"Circular dependency detected: {_format_key_chain(self.cycle)}."
        message += "\n  Every provider in this cycle depends on itself, directly or indirectly,"
        message += "\n  so none of them can ever be resolved. Break the cycle by removing one of"
        message += "\n  these dependencies."
        if registry_name is not None:
            message += f"\n  registry: {registry_name!r}"
        super().__init__(message)


class CaptiveDependencyError(DIGraphError):
    """Raised when a provider depends on a value from a narrower scope."""

    dependency_key: Any
    registry_name: str

    def __init__(
        self,
        key: Any,
        *,
        provider: "Provider",
        dependency_key: Any,
        dependency_provider: "Provider",
        scopes: tuple[str, ...],
        registry_name: str,
    ) -> None:
        """Initialize the captive dependency error with outer and inner provider metadata."""
        self.dependency_key = dependency_key
        self.registry_name = registry_name
        message = (
            f"Provider {_format_key(key)} with scope {provider.scope!r} depends on "
            f"{_format_key(dependency_key)} with scope {dependency_provider.scope!r}. "
            f"Since scope {dependency_provider.scope!r} descends from scope {provider.scope!r}, "
            f"providers with scope {provider.scope!r} cannot depend on values from "
            f"scope {dependency_provider.scope!r}"
        )
        message += f"\n  provider:   {_describe_provider(provider)}"
        message += f"\n  dependency: {_describe_provider(dependency_provider)}"
        message += f"\n  scope order: {_format_scope_chain(scopes)}"
        message += f"\n  registry: {registry_name!r}"
        super().__init__(message)


class DivergenceError(DIGraphError):
    """Raised when shared-scope registries diverge on provider predecessors."""

    finding: "ValueGraphDivergence"

    def __init__(self, finding: "ValueGraphDivergence") -> None:
        """Initialize the divergence error with its ``ValueGraphDivergence`` finding."""
        self.finding = finding
        super().__init__(str(finding))


class DivergenceWarning(UserWarning):
    """Warning emitted when shared-scope registries diverge on provider predecessors."""


class DIResolutionError(DIException):
    """Base exception for runtime dependency resolution errors."""


class ScopeMismatchError(DIResolutionError):
    """Raised when a provider's scope is not entered by the requesting context chain."""

    key: Any
    provider: "Provider"
    context_scope: str
    entered_scopes: tuple[str, ...]

    def __init__(
        self,
        key: Any,
        *,
        provider: "Provider",
        context_scope: str,
        entered_scopes: tuple[str, ...],
        scopes: tuple[str, ...],
        registry_name: str,
    ) -> None:
        """Initialize the scope mismatch error with provider and active scope chain metadata."""
        self.key = key
        self.provider = provider
        self.context_scope = context_scope
        self.entered_scopes = entered_scopes
        message = (
            f"Cannot resolve dependency {_format_key(key)} through scope {context_scope!r}. "
            f"Its scope {provider.scope!r} does not match that of the current context, "
            "or any of its parents."
        )
        message += f"\n  provider: {_describe_provider(provider)}"
        message += f"\n  entered scopes: {_format_scope_chain(entered_scopes)}"
        message += f"\n  scope order: {_format_scope_chain(scopes)}"
        message += f"\n  registry: {registry_name!r}"
        super().__init__(message)


class MissingSeedError(DIResolutionError):
    """Raised when a context has no value for a seed declared at its scope."""

    key: Any
    provider: "Provider"
    registry_name: str

    def __init__(
        self,
        key: Any,
        *,
        provider: "Provider",
        seeded: Iterable[Any],
        owner: "DIContext | None",
        registry_name: str,
    ) -> None:
        """Initialize the missing seed error with seed provider and owning context details."""
        self.key = key
        self.provider = provider
        self.registry_name = registry_name
        seeded_labels = [_format_key(seeded_key) for seeded_key in seeded]
        message = (
            f"Registry {registry_name!r} declares {_format_key(key)} as a seed at scope"
            f" {provider.scope!r}, but context {owner} was not provided the value."
            f" (seeded={seeded_labels})"
        )
        super().__init__(message)


class DIScopeError(DIResolutionError):
    """Raised when a scope is entered out of order, skipped, repeated, not entered, or unknown."""


class DIContextClosedError(DIResolutionError):
    """Raised when a ``DIContext`` is used after it was closed."""


class Dependency(msgspec.Struct, frozen=True, cache_hash=True):
    """Explicit dependency injection marker attached via ``typing.Annotated``."""

    key: DependencyKey | None = None
    """Optional explicit registry key (string name or Python type)."""
    kind: DependencyKind | None = None
    """Resolution kind; defaults to ``ProviderKind.TYPE`` for type keys and ``ProviderKind.NAMED`` otherwise."""

    def __post_init__(self) -> None:
        """Validate key/kind consistency and normalize ``kind`` to a ``ProviderKind``."""
        inferred_kind = self._validate_key_and_kind(self.key, self.kind, subject=lambda: repr(self))
        resolved_kind = inferred_kind if inferred_kind is not None else ProviderKind.NAMED
        if self.kind is not resolved_kind:
            msgspec.structs.force_setattr(self, "kind", resolved_kind)

    @staticmethod
    def _validate_key_and_kind(
        key: Any,
        kind: Any,
        *,
        subject: Callable[[], str],
    ) -> ProviderKind | None:
        """Validate dependency key and kind consistency and return normalized ``ProviderKind``."""
        normalized_kind: ProviderKind | None
        if kind is None:
            normalized_kind = None
        elif isinstance(kind, ProviderKind):
            normalized_kind = kind
        else:
            try:
                normalized_kind = ProviderKind(kind)
            except ValueError:
                known = ", ".join(repr(member.value) for member in ProviderKind)
                msg = f"{subject()}: Unknown kind {kind!r}, expected one of {known}"
                raise DIRegistrationError(msg) from None

        if key is None:
            return normalized_kind

        if isinstance(key, str):
            if not key:
                msg = f"{subject()}: key string must be non-empty"
                raise DIRegistrationError(msg)
            if normalized_kind is ProviderKind.TYPE:
                msg = f"{subject()}: String key does not match specified kind 'type'"
                raise DIRegistrationError(msg)
            return ProviderKind.NAMED

        if isinstance(key, type):
            if normalized_kind is ProviderKind.NAMED:
                msg = f"{subject()}: Type key does not match specified kind 'named'"
                raise DIRegistrationError(msg)
            return ProviderKind.TYPE

        msg = f"{subject()}: key must be a non-empty str or type, got {key!r}"
        raise DIRegistrationError(msg)


class InjectionParameter(msgspec.Struct, frozen=True):
    """Public descriptor for a single dependency-injected parameter on a provider or target."""

    parameter_name: str
    """Parameter name declared on the callable."""
    key: DependencyKey
    """Canonical dependency key resolved for this parameter."""
    kind: ProviderKind = ProviderKind.NAMED
    """Resolution kind (``ProviderKind.NAMED`` or ``ProviderKind.TYPE``)."""
    optional: bool = False
    """Whether the parameter has a default value and may be omitted when unbound."""


class RequestParameter(msgspec.Struct, frozen=True):
    """Public descriptor for a single request parameter consumed by a provider or target."""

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


class DependencyBinding(msgspec.Struct, frozen=True):
    """Precomputed parameter descriptor produced by callable inspection."""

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
    is_positional_only: bool = False
    """True when the callable accepts this parameter only positionally."""
    is_bound_partial: bool = False
    """True when the parameter is bound by keyword on a ``functools.partial``."""


class Provider:
    """Dependency factory descriptor using object identity in the value graph."""

    def __init__(
        self,
        fn: Callable[..., Any] | None,
        kind: DependencyKind | None = None,
        scope: str = _DEFAULT_SCOPE,
        key: DependencyKey | None = None,
        sync_to_thread: bool | None = None,
        signature: inspect.Signature | None = None,
        *,
        return_type: type[Any] | None = None,
    ) -> None:
        """Initialize a provider descriptor or seed declaration."""
        if isinstance(fn, Provider):
            msg = f"{fn!r} is already a Provider"
            raise DIRegistrationError(msg)

        scope_val: Any = scope
        if not isinstance(scope_val, str) or not scope_val:
            msg = f"Provider scope must be a non-empty string, got {scope_val!r}"
            raise DIRegistrationError(msg)

        def _subject() -> str:
            return _describe_callable(fn) if fn is not None else f"seed {_format_key(key)}"

        self.kind: ProviderKind = (
            Dependency._validate_key_and_kind(key, kind, subject=lambda: f"Provider {_subject()}") or ProviderKind.NAMED
        )
        self.fn: Callable[..., Any] | None = fn
        self.scope: str = scope
        self._explicit_key: DependencyKey | None = key
        self.signature: inspect.Signature | None = signature
        self._resolved: bool = False
        self.is_seed: bool = False
        self._cached_hints: dict[str, Any] | None = None

        if fn is None:
            if key is None:
                msg = (
                    "Missing key for provider without factory. Providers without a factory callable are "
                    "considered seed values, and require a key. Declare it as Provider.seed(<key>)"
                )
                raise DIRegistrationError(msg)
            if signature is not None:
                msg = f"Provider {_subject()} is given a signature, but has no factory callable it could describe"
                raise DIRegistrationError(msg)
            self._form = _CallableForm.SEED
            self.sync_to_thread: bool | None = False
            self._raw_sync_to_thread: bool | None = False
            self.is_async = False
            self.is_generator = False
            self.is_async_generator = False
            self.return_type: type[Any] | None = key if isinstance(key, type) else return_type
            self.dependencies = ()
            self.non_di_parameters = ()
            self.request_parameters = ()
            self._resolved = True
            self.is_seed = True
            return

        raw_fn: object = fn
        if not callable(raw_fn):
            msg = f"Provider fn must be callable, got {raw_fn!r}"
            raise DIRegistrationError(msg)

        self._form = _CallableForm.from_callable(fn)
        self.sync_to_thread = _should_run_sync_in_thread(
            fn,
            self._form,
            sync_to_thread,
            role="Provider",
            how="on the provider",
        )
        self._raw_sync_to_thread = sync_to_thread
        self.is_generator = self._form is _CallableForm.GENERATOR
        self.is_async_generator = self._form is _CallableForm.ASYNC_GENERATOR
        self.is_async = self._form in (_CallableForm.ASYNC, _CallableForm.ASYNC_GENERATOR)
        if return_type is not None:
            self.return_type = return_type
        else:
            unwrapped = _unwrap_partial(fn)
            if isinstance(unwrapped, type):
                self.return_type = unwrapped
            else:
                hints, resolved = _get_type_hints_with_status(_resolve_callable_target(fn), strict=False)
                self._cached_hints = hints if resolved else None
                self.return_type = self._infer_return_class(fn, hints=hints)

        functools.update_wrapper(self, fn, updated=())
        with contextlib.suppress(AttributeError):
            if self._form is _CallableForm.ASYNC:
                inspect.markcoroutinefunction(self)

    @classmethod
    def seed(cls, key: DependencyKey, scope: str = _DEFAULT_SCOPE) -> "Provider":
        """Create a seed provider whose value is supplied externally at context creation."""
        return cls(None, scope=scope, key=key)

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
            sync_to_thread=False,
            return_type=instance_type if instance_type not in _BUILTIN_SCALAR_TYPES else None,
        )

    @functools.cached_property
    def key(self) -> DependencyKey:
        """Return the canonical registry key this provider supplies."""
        return self._explicit_key if self._explicit_key is not None else self._infer_key()

    @functools.cached_property
    def dependencies(self) -> tuple[InjectionParameter, ...]:
        """Return sub-dependencies declared by this provider."""
        self.resolve_signature()
        return self.dependencies

    @functools.cached_property
    def non_di_parameters(self) -> tuple[str, ...]:
        """Return parameter names bound by keyword on a ``functools.partial``."""
        self.resolve_signature()
        return self.non_di_parameters

    @functools.cached_property
    def request_parameters(self) -> tuple[RequestParameter, ...]:
        """Return explicit request parameters declared by this provider."""
        self.resolve_signature()
        return self.request_parameters

    def resolve_signature(self, signature: inspect.Signature | None = None) -> None:
        """Inspect and validate parameter metadata from the provider callable once."""
        if self._resolved:
            return
        if self.fn is None:
            self._resolved = True
            return
        active_sig = self.signature if self.signature is not None else signature
        self.dependencies, self.non_di_parameters, self.request_parameters = _injection_parameters_from_fn(
            self.fn,
            strict=True,
            signature=active_sig,
            hints=self._cached_hints,
        )
        if active_sig is not None:
            self.signature = active_sig
        self._resolved = True

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        """Invoke the underlying factory callable directly."""
        if self.is_seed or self.fn is None:
            msg = f"Dependency {_format_key(self.key)} is declared as a seed and has no callable"
            raise DIResolutionError(msg)
        return self.fn(*args, **kwargs)

    def __repr__(self) -> str:
        """Return a diagnostic representation without triggering lazy key inference."""
        name = type(self).__name__
        if self._form is _CallableForm.SEED:
            return f"{name}.seed({self._explicit_key!r}, scope={self.scope!r})"
        arguments = [_bounded_repr.repr(self.fn), f"kind={self.kind.value!r}", f"scope={self.scope!r}"]
        cached_key = vars(self).get("key", self._explicit_key)
        if cached_key is not None:
            arguments.append(f"key={cached_key!r}")
        if self._form is _CallableForm.SYNC:
            arguments.append(f"sync_to_thread={self.sync_to_thread!r}")
        return f"{name}({', '.join(arguments)})"

    def _infer_key(self) -> DependencyKey:
        """Infer a named key from ``__name__`` or a type key from the return annotation."""
        target = _unwrap_partial(self.fn)
        if self.kind is ProviderKind.NAMED:
            name = getattr(target, "__name__", None)
            if not isinstance(name, str) or not name or name == "<lambda>":
                msg = (
                    f"Cannot infer a name key for {_describe_callable(self.fn)}: it has no '__name__'."
                    "\n  Pass an explicit key, e.g. provide(key='my_dependency')."
                )
                raise DIRegistrationError(msg)
            return name

        if isinstance(target, type):
            return target

        ret = self._read_return_annotation()
        if ret is inspect.Parameter.empty or ret is Empty:
            msg = (
                f"Cannot infer a type key for {_describe_callable(self.fn)}: it has no return "
                "annotation. Annotate the return type, or pass an explicit key, e.g. "
                "'provide(kind='type', key=Database)'."
            )
            raise DIRegistrationError(msg)

        base_ret, _, _ = extract_dependency_marker(ret)
        if self._form in (_CallableForm.ASYNC_GENERATOR, _CallableForm.GENERATOR):
            is_async = self._form is _CallableForm.ASYNC_GENERATOR
            origins = _ASYNC_GENERATOR_ORIGINS if is_async else _SYNC_GENERATOR_ORIGINS
            origin = get_origin(base_ret)
            args = get_args(base_ret)
            if origin not in origins or not args:
                kind_label = "async" if is_async else "sync"
                msg = (
                    f"Cannot infer a type key for {kind_label} generator provider "
                    f"{_describe_callable(self.fn)}: missing type parameter for its return annotation {ret!r}."
                )
                raise DIRegistrationError(msg)
            base_ret, _, _ = extract_dependency_marker(args[0])

        if base_ret is None or base_ret is type(None) or base_ret is Any or isinstance(base_ret, (bool, int, str)):
            msg = (
                f"Cannot infer a type key for {_describe_callable(self.fn)} "
                f"with constant return annotation {base_ret!r}"
            )
            raise DIRegistrationError(msg)
        origin = get_origin(base_ret)
        if origin is Union or origin is types.UnionType:
            msg = (
                f"Cannot infer a type key for {_describe_callable(self.fn)} with union return annotation: "
                f"{base_ret!r}. A provider can only provide one key."
            )
            raise DIRegistrationError(msg)
        if isinstance(origin, type) and not isinstance(base_ret, type):
            return origin
        return cast("DependencyKey", base_ret)

    def _read_return_annotation(self) -> Any:
        """Read the resolved return annotation of ``self.fn`` without evaluating arbitrary expressions."""
        if self.fn is None:
            return inspect.Parameter.empty
        hints = self._cached_hints
        if hints is None:
            target = _resolve_callable_target(self.fn)
            hints, resolved = _get_type_hints_with_status(target, strict=False)
            if resolved:
                self._cached_hints = hints
        if "return" in hints:
            return hints["return"]
        try:
            sig = self.signature if self.signature is not None else inspect.signature(self.fn)
        except (TypeError, ValueError):
            return inspect.Parameter.empty
        return sig.return_annotation

    @staticmethod
    def _infer_return_class(fn: Callable[..., Any], *, hints: Mapping[str, Any] | None = None) -> type[Any] | None:
        """Return a concrete class annotation produced by ``fn`` when trivially available."""
        target_unwrapped = _unwrap_partial(fn)
        if isinstance(target_unwrapped, type):
            return target_unwrapped
        resolved_hints = (
            hints if hints is not None else _get_type_hints_safe(_resolve_callable_target(fn), strict=False)
        )
        ret = resolved_hints.get("return", inspect.Parameter.empty)
        if ret is inspect.Parameter.empty or ret is None or ret is type(None) or ret is Any:
            return None
        base_ret, _, _ = extract_dependency_marker(ret)
        origin = get_origin(base_ret)
        if origin in _GENERATOR_ORIGINS:
            args = get_args(base_ret)
            if args:
                base_ret, _, _ = extract_dependency_marker(args[0])
        return base_ret if inspect.isclass(base_ret) else None


class InjectionTarget:
    """Callable wrapped with inspected dependency metadata for ``inject`` and ``check_target``."""

    def __init__(self, fn: Callable[..., Any], signature: inspect.Signature | None = None) -> None:
        """Wrap ``fn`` as an injection target."""
        if isinstance(fn, InjectionTarget):
            msg = f"{fn!r} is already an InjectionTarget."
            raise DIRegistrationError(msg)
        if isinstance(fn, Provider):
            msg = (
                f"{fn!r} is a Provider, not an injection target."
                f"\n  Resolve it instead: 'await context.solve({fn.key!r})'."
            )
            raise DIRegistrationError(msg)
        self._fn = fn
        self.dependencies, self.non_di_parameters, self.request_parameters = _injection_parameters_from_fn(
            fn,
            strict=False,
            signature=signature,
        )
        self._context_parameters: tuple[str, ...] = (
            tuple(
                binding.name
                for binding in inspect_callable_bindings(fn, signature=signature)
                if not binding.is_bound_partial
                and not binding.is_variadic
                and binding.marker is None
                and _is_di_context_annotation(binding.annotation)
            )
            if self.non_di_parameters
            else ()
        )
        try:
            active_sig = signature if signature is not None else inspect.signature(fn)
        except (TypeError, ValueError) as exc:
            msg = f"Cannot inspect the signature of {_describe_callable(fn)}: {exc!r}"
            raise DIRegistrationError(msg) from exc
        if isinstance(fn, functools.partial) and signature is not None:
            active_sig = _shape_signature_to_partial(fn, signature)
        self._signature = active_sig
        params = tuple(active_sig.parameters.values())
        self._positional_names: tuple[str, ...] = tuple(
            p.name
            for p in params
            if p.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
        )
        self._parameter_names: frozenset[str] = frozenset(
            p.name for p in params if p.kind not in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD)
        )
        self._takes_any_keyword: bool = any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params)
        self._form = _CallableForm.from_callable(fn)
        functools.update_wrapper(self, fn, updated=())
        with contextlib.suppress(AttributeError):
            if self._form is _CallableForm.ASYNC:
                inspect.markcoroutinefunction(self)

    @property
    def fn(self) -> Callable[..., Any]:
        """Return the wrapped callable."""
        return self._fn

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        """Invoke the wrapped callable directly."""
        return self._fn(*args, **kwargs)

    def __repr__(self) -> str:
        """Return a diagnostic representation of this target."""
        return f"{type(self).__name__}({_bounded_repr.repr(self._fn)})"

    async def _call(self, args: tuple[Any, ...], kwargs: dict[str, Any], *, sync_to_thread: bool | None) -> Any:
        """Invoke the target callable with resolved keyword arguments."""
        offload = _should_run_sync_in_thread(
            self._fn,
            self._form,
            sync_to_thread,
            role="Injection target",
            how="on the call to inject",
        )
        if self._form is _CallableForm.ASYNC:
            return await self._fn(*args, **kwargs)
        if offload:
            call_ctx = contextvars.copy_context()
            bound = functools.partial(self._fn, *args, **kwargs)
            return await asyncio.to_thread(call_ctx.run, bound)
        return self._fn(*args, **kwargs)

    @staticmethod
    def _for_callable(fn: Callable[..., Any]) -> "InjectionTarget":
        """Return a cached ``InjectionTarget`` for ``fn`` when attribute storage is supported."""
        if isinstance(fn, InjectionTarget):
            return fn
        kept = getattr(fn, _INJECTION_TARGET_CACHE_ATTR, None)
        if isinstance(kept, InjectionTarget) and kept._fn is fn:
            return kept
        target = InjectionTarget(fn)
        with contextlib.suppress(AttributeError, TypeError):
            setattr(fn, _INJECTION_TARGET_CACHE_ATTR, target)
        return target


def provide(
    scope: str = _DEFAULT_SCOPE,
    kind: DependencyKind | None = None,
    key: DependencyKey | None = None,
    sync_to_thread: bool | None = None,
    signature: inspect.Signature | None = None,
) -> Callable[[Callable[..., Any]], Provider]:
    """Return a decorator wrapping a callable or class in a ``Provider``."""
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
    """Unwrap nested ``Annotated``, union members, and PEP 695 aliases into ``(base, marker, skip_validation)``."""
    return _extract_dependency_marker(annotation, seen_aliases=set())


def format_dependency_key(key: DependencyKey) -> str:
    """Format a dependency key for human-readable error messages."""
    return _format_key(key)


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
    bound_partial = _bound_keywords_of_partial(fn)
    if signature is not None:
        active_sig = _shape_signature_to_partial(fn, signature) if isinstance(fn, functools.partial) else signature
        if hints is None:
            unwrapped_fn = _unwrap_partial(fn)
            hint_target = (
                unwrapped_fn.__init__
                if (inspect.isclass(unwrapped_fn) and unwrapped_fn.__init__ is not object.__init__)
                else _resolve_callable_target(fn)
            )
            hints = _get_type_hints_safe(hint_target, strict=False)
        return _bindings_from_signature(active_sig, hints, skip_receiver=False, bound_partial=bound_partial)

    unwrapped_fn = _unwrap_partial(fn)
    if inspect.isclass(unwrapped_fn) and not isinstance(fn, functools.partial):
        for plugin in di_plugins:
            has_typed_init = getattr(plugin, "has_typed_init", None)
            if callable(has_typed_init) and has_typed_init(unwrapped_fn):
                sig, plugin_hints = plugin.get_typed_init(unwrapped_fn)
                factory_map = _struct_factory_map(unwrapped_fn) if is_struct_type(unwrapped_fn) else None
                return _bindings_from_signature(
                    sig,
                    plugin_hints,
                    skip_receiver=False,
                    from_di_plugin=True,
                    factory_map=factory_map,
                )

        if is_struct_type(unwrapped_fn) and unwrapped_fn is not msgspec.Struct:
            return _bindings_from_struct(unwrapped_fn)

        if unwrapped_fn.__init__ is object.__init__:
            if unwrapped_fn.__new__ is object.__new__:
                return ()
            try:
                sig = inspect.signature(unwrapped_fn)
            except (TypeError, ValueError):
                return ()
            hints = _get_type_hints_safe(unwrapped_fn.__new__, strict=False)
            return _bindings_from_signature(sig, hints, skip_receiver=False)

        try:
            sig = inspect.signature(unwrapped_fn.__init__)
        except (TypeError, ValueError):
            return ()
        hints = _get_type_hints_safe(unwrapped_fn.__init__, strict=False)
        return _bindings_from_signature(sig, hints, skip_receiver=True)

    try:
        sig = inspect.signature(fn)
    except (TypeError, ValueError):
        return ()

    hint_target = (
        unwrapped_fn.__init__
        if (inspect.isclass(unwrapped_fn) and unwrapped_fn.__init__ is not object.__init__)
        else _resolve_callable_target(fn)
    )
    hints = _get_type_hints_safe(hint_target, strict=False)
    return _bindings_from_signature(sig, hints, skip_receiver=False, bound_partial=bound_partial)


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

_SYNC_GENERATOR_ORIGINS: Final[frozenset[Any]] = frozenset(
    {Iterator, Iterable, Generator, typing.Iterator, typing.Iterable, typing.Generator}
)
_ASYNC_GENERATOR_ORIGINS: Final[frozenset[Any]] = frozenset(
    {AsyncIterator, AsyncIterable, AsyncGenerator, typing.AsyncIterator, typing.AsyncIterable, typing.AsyncGenerator}
)
_GENERATOR_ORIGINS: Final[frozenset[Any]] = _SYNC_GENERATOR_ORIGINS | _ASYNC_GENERATOR_ORIGINS


def _extract_param_declaration(
    name: str,
    raw_annotation: Any,
    *,
    has_default: bool,
    default: Any,
    default_factory: Callable[[], Any] | None = None,
    require_explicit_marker: bool = True,
) -> Any:
    """Invoke the registered framework parameter extractor when present, else return ``None``."""
    extractor = _PARAM_EXTRACTOR
    if extractor is None:
        return None
    return extractor(
        name,
        raw_annotation,
        has_default=has_default,
        default=default,
        default_factory=default_factory,
        require_explicit_marker=require_explicit_marker,
    )


def _should_run_sync_in_thread(
    fn: Callable[..., Any],
    form: _CallableForm,
    sync_to_thread: bool | None,
    *,
    role: str,
    how: str,
) -> bool:
    """Enforce Litestar 3.0 ``sync_to_thread`` declaration rules."""
    if form is not _CallableForm.SYNC:
        if sync_to_thread is not None:
            reason = "a sync generator function" if form is _CallableForm.GENERATOR else "not a synchronous callable"
            msg = f"sync_to_thread={sync_to_thread} has no effect on {fn} because it is {reason}"
            raise DIRegistrationError(msg)
        return False

    if sync_to_thread is not None:
        return bool(sync_to_thread)

    if isinstance(_unwrap_partial(fn), type):
        return False

    msg = (
        f"Missing 'sync_to_thread' on synchronous {role.lower()} {fn}. "
        f"Specify sync_to_thread=True or sync_to_thread=False {how}."
    )
    raise DIRegistrationError(msg)


def _unwrap_partial(fn: Any) -> Any:
    """Unwrap nested ``functools.partial`` wrappers to the inner callable."""
    while isinstance(fn, functools.partial):
        fn = fn.func
    return fn


def _bound_keywords_of_partial(fn: Any) -> frozenset[str]:
    """Return parameter names bound by keyword on nested ``functools.partial`` wrappers."""
    bound: set[str] = set()
    while isinstance(fn, functools.partial):
        bound.update(fn.keywords)
        fn = fn.func
    return frozenset(bound)


def _shape_signature_to_partial(fn: functools.partial[Any], signature: inspect.Signature) -> inspect.Signature:
    """Trim an explicit wrapped signature down to the remaining parameters of ``fn``."""
    try:
        shape = inspect.signature(fn)
    except (TypeError, ValueError) as exc:
        msg = f"Cannot inspect the signature of {_describe_callable(fn)}: {exc!r}"
        raise DIRegistrationError(msg) from exc
    return inspect.Signature(
        parameters=[
            signature.parameters[name].replace(kind=param.kind, default=param.default)
            if name in signature.parameters
            else param
            for name, param in shape.parameters.items()
        ],
        return_annotation=signature.return_annotation,
    )


def _resolve_callable_target(fn: Callable[..., Any]) -> Any:
    """Resolve a partial or callable instance to its underlying function or class."""
    target = _unwrap_partial(fn)
    if inspect.isroutine(target) or inspect.isclass(target):
        return target
    if callable(target):
        target_type: Any = type(target)
        return target_type.__call__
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


def _extract_annotated_layer(
    annotation: Any,
    *,
    seen_aliases: set[int],
) -> tuple[Any, Dependency | None, bool]:
    """Unwrap PEP 695 aliases and ``Annotated`` layers, rejecting duplicate ``Dependency`` markers."""
    expanded = _expand_type_alias(annotation, seen_aliases)
    if expanded is not annotation:
        return _extract_annotated_layer(expanded, seen_aliases=seen_aliases)

    origin = get_origin(annotation)
    if origin is not Annotated:
        return annotation, None, False

    args = get_args(annotation)
    if not args:
        return annotation, None, False

    base_type = args[0]
    skip_marker = _SKIP_VALIDATION_MARKER
    found_deps: list[Dependency] = []
    found_skip = False
    for meta in args[1:]:
        if isinstance(meta, Dependency):
            found_deps.append(meta)
        elif isinstance(meta, type) and issubclass(meta, Dependency):
            found_deps.append(meta())
        elif skip_marker is not None and (
            isinstance(meta, skip_marker) or (isinstance(meta, type) and issubclass(meta, skip_marker))
        ):
            found_skip = True

    if len(found_deps) > 1:
        msg = f"Annotation {annotation!r} carries more than one dependency marker"
        raise DIRegistrationError(msg)

    inner_base, inner_dep, inner_skip = _extract_annotated_layer(base_type, seen_aliases=seen_aliases)
    if found_deps and inner_dep is not None:
        msg = f"Annotation {annotation!r} carries more than one dependency marker"
        raise DIRegistrationError(msg)
    merged_dep = found_deps[0] if found_deps else inner_dep
    return inner_base, merged_dep, found_skip or inner_skip


def _extract_dependency_marker(
    annotation: Any,
    *,
    seen_aliases: set[int],
) -> tuple[Any, Dependency | None, bool]:
    """Extract a ``Dependency`` marker from ``annotation`` or a single marked union member."""
    base_type, marker, skip_validation = _extract_annotated_layer(annotation, seen_aliases=seen_aliases)
    origin = get_origin(base_type)
    if origin is Union or origin is types.UnionType:
        members = get_args(base_type)
        marked_members: list[tuple[int, Any, Dependency, bool]] = []
        for idx, member in enumerate(members):
            m_base, m_dep, m_skip = _extract_annotated_layer(member, seen_aliases=set(seen_aliases))
            if m_dep is not None:
                marked_members.append((idx, m_base, m_dep, m_skip))
        if marker is not None and marked_members:
            msg = (
                f"Annotation {annotation!r} contains a dependency marker on the union as well "
                "as a member of it. A parameter may only declare one dependency"
            )
            raise DIRegistrationError(msg)
        if len(marked_members) > 1:
            msg = (
                f"Annotation {annotation!r} contains a dependency marker on more than one "
                "member of the union. A parameter may only declare one dependency"
            )
            raise DIRegistrationError(msg)
        if marked_members:
            idx, m_base, m_dep, m_skip = marked_members[0]
            rebuilt = [m_base if i == idx else member for i, member in enumerate(members)]
            merged_union = rebuilt[0]
            for part in rebuilt[1:]:
                merged_union = merged_union | part
            return merged_union, m_dep, skip_validation or m_skip
    return base_type, marker, skip_validation


def _resolve_binding_dependency(
    name: str,
    base_type: Any,
    marker: Dependency | None,
) -> tuple[DependencyKey | None, ProviderKind | None]:
    """Resolve dependency key and kind from an explicit ``Dependency`` marker."""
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


def _is_di_context_annotation(annotation: Any) -> bool:
    """Return True when ``annotation`` resolves to a ``DIContext`` class."""
    inner = unwrap_optional_type(annotation)
    return isinstance(inner, type) and getattr(inner, "__vertebra_di_context__", False) is True


def _injection_parameters_from_fn(
    fn: Callable[..., Any],
    *,
    strict: bool,
    signature: inspect.Signature | None = None,
    hints: Mapping[str, Any] | None = None,
) -> tuple[tuple[InjectionParameter, ...], tuple[str, ...], tuple[RequestParameter, ...]]:
    """Extract dependency parameters, non-DI parameter names, and request parameters from ``fn``."""
    bindings = inspect_callable_bindings(fn, signature=signature, hints=hints)
    dependencies: list[InjectionParameter] = []
    non_di: list[str] = []
    request_parameters: list[RequestParameter] = []
    for binding in bindings:
        if binding.is_variadic:
            if strict:
                msg = (
                    f"Provider {_describe_callable(fn)} declares variadic parameter {binding.name!r}. "
                    "A provider cannot declare *args or **kwargs."
                )
                raise DIRegistrationError(msg)
            if binding.marker is not None:
                msg = (
                    f"Parameter {binding.name!r} of {_describe_callable(fn)} is marked as a dependency "
                    "but is variadic, so it could never be filled"
                )
                raise DIRegistrationError(msg)
            continue

        if binding.is_bound_partial:
            non_di.append(binding.name)
            continue

        if binding.marker is not None:
            if binding.is_positional_only:
                msg = (
                    f"Parameter {binding.name!r} of {_describe_callable(fn)} is marked as a dependency "
                    "but is a positional-only parameter. Dependencies are always passed as keyword arguments."
                )
                raise DIRegistrationError(msg)
            dep_key = binding.dependency_key
            if dep_key is None:
                msg = (
                    f"Parameter {binding.name!r} of {_describe_callable(fn)} declares a TypeDependency marker "
                    "without a concrete type annotation"
                )
                raise DIRegistrationError(msg)
            dep_kind = binding.dependency_kind or (
                ProviderKind.TYPE if isinstance(dep_key, type) else ProviderKind.NAMED
            )
            decl = _extract_param_declaration(
                binding.name,
                binding.raw_annotation,
                has_default=binding.has_default,
                default=binding.default,
                default_factory=binding.default_factory,
                require_explicit_marker=True,
            )
            if decl is not None:
                msg = (
                    f"Parameter {binding.name!r} of {_describe_callable(fn)} is marked as both a dependency "
                    "and a request parameter. A parameter may only declare one dependency"
                )
                raise DIRegistrationError(msg)
            dependencies.append(
                InjectionParameter(
                    parameter_name=binding.name,
                    key=dep_key,
                    kind=dep_kind,
                    optional=binding.has_default,
                )
            )
            continue

        decl = _extract_param_declaration(
            binding.name,
            binding.raw_annotation,
            has_default=binding.has_default,
            default=binding.default,
            default_factory=binding.default_factory,
            require_explicit_marker=True,
        )
        if decl is not None:
            unwrapped = unwrap_optional_type(binding.annotation)
            allows_none = unwrapped is not binding.annotation or binding.annotation is type(None)
            request_parameters.append(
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
            continue

        non_di.append(binding.name)

    return tuple(dependencies), tuple(non_di), tuple(request_parameters)


def _struct_factory_map(struct_cls: type[msgspec.Struct]) -> dict[str, Callable[[], Any]]:
    """Extract per-field ``default_factory`` callables from a ``msgspec.Struct`` subclass."""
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
    bound_partial: frozenset[str] = frozenset(),
) -> tuple[DependencyBinding, ...]:
    """Convert an ``inspect.Signature`` and resolved type hints into ``DependencyBinding`` entries."""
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
                is_positional_only=param.kind is inspect.Parameter.POSITIONAL_ONLY,
                is_bound_partial=name in bound_partial,
            )
        )
    return tuple(bindings)


def _bindings_from_struct(struct_cls: type[msgspec.Struct]) -> tuple[DependencyBinding, ...]:
    """Extract ``DependencyBinding`` descriptors for a ``msgspec.Struct`` subclass."""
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
    """Return struct field tuples when forward references fail ``msgspec.structs.fields``."""
    field_names = struct_cls.__struct_fields__
    struct_defaults: tuple[Any, ...] = getattr(struct_cls, "__struct_defaults__", ())
    default_offset = len(field_names) - len(struct_defaults)
    hints = _get_type_hints_safe(struct_cls, strict=False)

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
    is_positional_only: bool = False,
    is_bound_partial: bool = False,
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
        is_positional_only=is_positional_only,
        is_bound_partial=is_bound_partial,
    )


def _get_type_hints_with_status(target: Any, *, strict: bool) -> tuple[dict[str, Any], bool]:
    """Resolve type hints and report whether full evaluation succeeded without raw fallback."""
    unwrapped = inspect.unwrap(target)
    globalns = dict(getattr(unwrapped, "__globals__", {}) or {})
    localns = dict(globalns)
    with contextlib.suppress(TypeError, ValueError):
        localns.update(inspect.getclosurevars(unwrapped).nonlocals)
    try:
        return typing.get_type_hints(unwrapped, globalns=globalns, localns=localns, include_extras=True), True
    except (NameError, TypeError, AttributeError, ValueError, SyntaxError, KeyError) as exc:
        if strict:
            msg = f"Cannot resolve type annotations for {_describe_callable(target)}: {exc}"
            raise DIRegistrationError(msg) from exc
        raw = getattr(unwrapped, "__annotations__", getattr(target, "__annotations__", None))
        return (dict(raw) if isinstance(raw, Mapping) else {}), False


def _get_type_hints_safe(target: Any, *, strict: bool) -> dict[str, Any]:
    """Resolve type hints using standard globals and closure nonlocals without stack walks or eval."""
    return _get_type_hints_with_status(target, strict=strict)[0]
