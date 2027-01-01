"""Internal cross-cutting type aliases, exceptions, and library shims for Vertebra.

These types are shared across multiple subpackages (server/, framework/, etc.).
Import from here to avoid defining the same alias in multiple places.
Includes lazy compatibility shims for optional dependencies.
"""

import contextlib
import enum
import sys
import threading
from collections.abc import Awaitable, Callable, Mapping
from enum import Enum
from importlib.util import find_spec
from typing import (
    TYPE_CHECKING,
    Any,
    ClassVar,
    Final,
    Protocol,
    runtime_checkable,
)

__all__ = (
    "ATTRS_INSTALLED",
    "NUMPY_INSTALLED",
    "PYDANTIC_INSTALLED",
    "UNSET",
    "UUID_UTILS_INSTALLED",
    "UVLOOP_INSTALLED",
    "AttrsInstance",
    "BaseModel",
    "BaseStruct",
    "CamelizedBaseStruct",
    "DataclassProtocol",
    "Empty",
    "EmptyType",
    "FrozenBaseStruct",
    "FrozenCamelizedStruct",
    "HandlerID",
    "ImproperConfigurationError",
    "IntegrityError",
    "LazyLoadError",
    "LifecycleHook",
    "MissingDependencyError",
    "NumpyArray",
    "OptionalDependency",
    "PreconditionError",
    "RawHeaders",
    "Struct",
    "ToolPolicyError",
    "ToolProvider",
    "UnsupportedBackendError",
    "VertebraError",
    "attrs_asdict",
    "attrs_asdict_stub",
    "attrs_has",
    "dependency_flag",
    "module_available",
    "reset_dependency_cache",
)


class VertebraError(Exception):
    """Base exception for Vertebra runtime and configuration errors."""


class ToolPolicyError(VertebraError, PermissionError):
    """An adapter tool operation is denied by its explicit execution policy."""


@runtime_checkable
class ToolProvider(Protocol):
    """Supply typed asynchronous operations and side-effect-free approval policy."""

    def operations(self) -> Mapping[str, Callable[..., Awaitable[Any]]]:
        """Return named operation callables without resolving external resources."""
        ...

    def confirmation_reason(self, operation_name: str, arguments: Mapping[str, Any]) -> str | None:
        """Return an approval reason or raise ToolPolicyError for a denied operation."""
        ...


class MissingDependencyError(VertebraError, ImportError):
    """Raised when an optional dependency is required but unavailable."""

    def __init__(
        self,
        package: str,
        *,
        install_package: str | None = None,
        extra: str | None = None,
    ) -> None:
        self.package = package
        self.install_package = install_package or (f"vertebra-core[{extra}]" if extra else package)
        self.message = f"Optional dependency '{package}' is required but not installed."
        self.hint = f"Install it with: uv add {self.install_package}"
        super().__init__(self.message)

    def show(self, file: object = None) -> None:
        """Render the missing dependency warning and installation hint."""
        theme: Any = sys.modules.get("vertebra.cli.theme")
        if theme is None:
            loader: Any = sys.modules.get("vertebra.utils.module_loader")
            if loader is not None:
                theme = loader.import_optional("vertebra.cli.theme")
        if theme is not None:
            target = theme.Console(file=file) if file is not None else theme.console
            target.warning(str(self))
            if self.hint:
                target.step(self.hint)
            return
        stream: Any = file if file is not None else sys.stderr
        print(str(self), file=stream)
        if self.hint:
            print(self.hint, file=stream)


class ImproperConfigurationError(VertebraError, ValueError):
    """Raised when configuration is invalid."""


class PreconditionError(VertebraError, OSError):
    """Raised when a conditional storage or resource precondition fails."""


class IntegrityError(VertebraError, OSError):
    """Raised when an object storage content receipt or verified read mismatches an expected digest."""


class LazyLoadError(RuntimeError, VertebraError):
    """Raised when accessing an unloaded ORM attribute while lazy loading is disabled."""


class UnsupportedBackendError(VertebraError):
    """Raised when a requested backend, driver, or provider is not supported."""


class OptionalDependency:
    """Boolean-like wrapper that evaluates module availability lazily with generation-cached lookups."""

    __slots__ = ("_cached_generation", "_cached_value", "module_name")

    def __init__(self, module_name: str) -> None:
        self.module_name = module_name
        self._cached_generation: int = -1
        self._cached_value: bool = False

    def __bool__(self) -> bool:
        if module_available is _default_module_available:
            gen = _DEPENDENCY_CACHE_GENERATION
            if self._cached_generation == gen:
                return self._cached_value
            value = _default_module_available(self.module_name)
            with _DEPENDENCY_CACHE_LOCK:
                if gen == _DEPENDENCY_CACHE_GENERATION:
                    self._cached_value = value
                    self._cached_generation = gen
            return value
        return module_available(self.module_name)

    def __repr__(self) -> str:
        status = "available" if bool(self) else "missing"
        return f"OptionalDependency(module='{self.module_name}', status='{status}')"


class EmptyType(Enum):
    """A sentinel type for empty values."""

    Empty = enum.auto()


Empty = EmptyType.Empty
UNSET: Final = EmptyType.Empty

HandlerID = int
"""Stable uint64 handler identifier (FNV-1a of method + path)."""

RawHeaders = list[tuple[str, str]]
"""HTTP headers as a list of (name, value) string pairs."""

LifecycleHook = Callable[[], Any | Awaitable[Any]]
"""Sync or async callable invoked at startup/shutdown."""


@runtime_checkable
class DataclassProtocol(Protocol):
    """Protocol for instance checking dataclasses."""

    __dataclass_fields__: ClassVar[dict[str, Any]]


class _FallbackBaseModel:
    """Placeholder implementation for Pydantic BaseModel."""

    model_fields: ClassVar[dict[str, Any]] = {}
    __slots__ = ("__dict__", "__pydantic_extra__", "__pydantic_fields_set__", "__pydantic_private__")

    def __init__(self, **data: Any) -> None:
        for key, value in data.items():
            setattr(self, key, value)

    def model_dump(
        self,
        *,
        mode: str = "python",
        **kwargs: Any,
    ) -> dict[str, Any]:
        """Return non-private instance attributes as a dictionary."""
        _ = (mode, kwargs)
        return {k: v for k, v in self.__dict__.items() if not k.startswith("_")}


_MISSING_MODULE: Final = object()
_DEPENDENCY_CACHE_GENERATION: int = 0
_DEPENDENCY_CACHE_LOCK: Final[threading.Lock] = threading.Lock()
_LAZY_ATTR_LOCK: Final[threading.Lock] = threading.Lock()
_dependency_cache: dict[str, bool] = {}


def is_initialized_module(module: Any) -> bool:
    """Return True when ``module`` is loaded and not currently mid-initialization."""
    return module is not None and not getattr(getattr(module, "__spec__", None), "_initializing", False)


def module_available(module_name: str) -> bool:
    """Return True if the given module can be resolved."""
    global _dependency_cache
    cached_mod = sys.modules.get(module_name, _MISSING_MODULE)
    if cached_mod is None:
        return False
    if cached_mod is not _MISSING_MODULE and is_initialized_module(cached_mod):
        return True

    cached = _dependency_cache.get(module_name)
    if cached is not None:
        return cached

    generation = _DEPENDENCY_CACHE_GENERATION
    try:
        is_available = find_spec(module_name) is not None
    except (ModuleNotFoundError, ValueError):
        is_available = False

    with _DEPENDENCY_CACHE_LOCK:
        if generation == _DEPENDENCY_CACHE_GENERATION:
            updated = dict(_dependency_cache)
            updated[module_name] = is_available
            _dependency_cache = updated
    return is_available


_default_module_available = module_available


def reset_dependency_cache(module_name: str | None = None) -> None:
    """Clear cached availability flags for one module or the entire cache."""
    global _DEPENDENCY_CACHE_GENERATION, _dependency_cache
    with _DEPENDENCY_CACHE_LOCK:
        _DEPENDENCY_CACHE_GENERATION += 1
        if module_name is None:
            _dependency_cache = {}
            return
        if module_name in _dependency_cache:
            updated = dict(_dependency_cache)
            updated.pop(module_name, None)
            _dependency_cache = updated


def dependency_flag(module_name: str) -> OptionalDependency:
    """Return a lazily evaluated flag for the supplied module name."""
    return OptionalDependency(module_name)


def attrs_asdict_stub(*args: Any, **kwargs: Any) -> dict[str, Any]:
    """Placeholder implementation for attrs.asdict."""
    _ = (args, kwargs)
    return {}


ATTRS_INSTALLED = dependency_flag("attrs")
NUMPY_INSTALLED = dependency_flag("numpy")
PYDANTIC_INSTALLED = dependency_flag("pydantic")
UVLOOP_INSTALLED = dependency_flag("uvloop")
UUID_UTILS_INSTALLED = dependency_flag("uuid_utils")


def _attrs_has_stub(obj: Any) -> bool:
    """Placeholder implementation for attrs.has."""
    _ = obj
    return False


_MSGSPEC_TYPING_ATTRS = frozenset(
    {
        "BaseStruct",
        "CamelizedBaseStruct",
        "FrozenBaseStruct",
        "FrozenCamelizedStruct",
        "Struct",
    }
)

_LAZY_TYPING_ATTRS = _MSGSPEC_TYPING_ATTRS | frozenset(
    {
        "AttrsInstance",
        "BaseModel",
        "NumpyArray",
        "attrs_asdict",
        "attrs_has",
    }
)

if TYPE_CHECKING:
    import msgspec
    from msgspec import Struct

    class BaseStruct(Struct, omit_defaults=True, repr_omit_defaults=True):
        """Mutable base struct for state objects with default cyclic-GC tracking."""

        def to_dict(self) -> dict[str, Any]:
            """Convert struct fields to a Python dictionary."""
            return msgspec.structs.asdict(self)

    class CamelizedBaseStruct(BaseStruct, rename="camel"):
        """Mutable base struct with camelCase wire field names and default cyclic-GC tracking."""

    class FrozenBaseStruct(Struct, frozen=True, omit_defaults=True, repr_omit_defaults=True):
        """Immutable base struct for configs, metadata, and wire models with default cyclic-GC tracking."""

        def to_dict(self) -> dict[str, Any]:
            """Convert struct fields to a Python dictionary."""
            return msgspec.structs.asdict(self)

    class FrozenCamelizedStruct(FrozenBaseStruct, rename="camel", frozen=True):
        """Immutable base struct with camelCase wire field names and default cyclic-GC tracking."""

    BaseModel = _FallbackBaseModel
    AttrsInstance: Any = Any
    attrs_asdict: Callable[..., Any] = attrs_asdict_stub
    attrs_has: Callable[[Any], bool] = _attrs_has_stub
    NumpyArray: Any = Any


def __getattr__(name: str) -> Any:
    """Lazy-resolve optional third-party types and helpers on first access."""
    if name not in _LAZY_TYPING_ATTRS:
        msg = f"module {__name__!r} has no attribute {name!r}"
        raise AttributeError(msg)

    with _LAZY_ATTR_LOCK:
        module_globals = globals()
        if name in module_globals:
            return module_globals[name]

        if name in _MSGSPEC_TYPING_ATTRS:
            import msgspec as _msgspec
            from msgspec import Struct as _RealStruct

            class _BaseStruct(_RealStruct, omit_defaults=True, repr_omit_defaults=True):
                """Mutable base struct for state objects with default cyclic-GC tracking."""

                def to_dict(self) -> dict[str, Any]:
                    """Convert struct fields to a Python dictionary."""
                    return _msgspec.structs.asdict(self)

            class _CamelizedBaseStruct(_BaseStruct, rename="camel"):
                """Mutable base struct with camelCase wire field names and default cyclic-GC tracking."""

            class _FrozenBaseStruct(_RealStruct, frozen=True, omit_defaults=True, repr_omit_defaults=True):
                """Immutable base struct for configs, metadata, and wire models with default cyclic-GC tracking."""

                def to_dict(self) -> dict[str, Any]:
                    """Convert struct fields to a Python dictionary."""
                    return _msgspec.structs.asdict(self)

            class _FrozenCamelizedStruct(_FrozenBaseStruct, rename="camel", frozen=True):
                """Immutable base struct with camelCase wire field names and default cyclic-GC tracking."""

            _BaseStruct.__name__ = _BaseStruct.__qualname__ = "BaseStruct"
            _CamelizedBaseStruct.__name__ = _CamelizedBaseStruct.__qualname__ = "CamelizedBaseStruct"
            _FrozenBaseStruct.__name__ = _FrozenBaseStruct.__qualname__ = "FrozenBaseStruct"
            _FrozenCamelizedStruct.__name__ = _FrozenCamelizedStruct.__qualname__ = "FrozenCamelizedStruct"

            module_globals["Struct"] = _RealStruct
            module_globals["BaseStruct"] = _BaseStruct
            module_globals["CamelizedBaseStruct"] = _CamelizedBaseStruct
            module_globals["FrozenBaseStruct"] = _FrozenBaseStruct
            module_globals["FrozenCamelizedStruct"] = _FrozenCamelizedStruct
            return module_globals[name]

        if name == "BaseModel":
            resolved: Any = _FallbackBaseModel
            if PYDANTIC_INSTALLED:
                with contextlib.suppress(ImportError):
                    from pydantic import BaseModel as _RealBaseModel

                    resolved = _RealBaseModel
            module_globals["BaseModel"] = resolved
            return resolved

        if name in {"AttrsInstance", "attrs_asdict", "attrs_has"}:
            resolved_instance: Any = Any
            resolved_asdict: Callable[..., Any] = attrs_asdict_stub
            resolved_has: Callable[[Any], bool] = _attrs_has_stub
            if ATTRS_INSTALLED:
                with contextlib.suppress(ImportError):
                    from attrs import AttrsInstance as _RealAttrsInstance
                    from attrs import asdict as _real_attrs_asdict
                    from attrs import has as _real_attrs_has

                    resolved_instance = _RealAttrsInstance
                    resolved_asdict = _real_attrs_asdict
                    resolved_has = _real_attrs_has
            module_globals["AttrsInstance"] = resolved_instance
            module_globals["attrs_asdict"] = resolved_asdict
            module_globals["attrs_has"] = resolved_has
            return module_globals[name]

        resolved_np: Any = Any
        if NUMPY_INSTALLED:
            with contextlib.suppress(ImportError):
                from numpy import ndarray as real_numpy_array

                resolved_np = real_numpy_array
        module_globals["NumpyArray"] = resolved_np
        return resolved_np
