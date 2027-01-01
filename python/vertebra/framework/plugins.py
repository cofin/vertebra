"""Runtime-checkable plugin protocols, registry, and default msgspec DI plugin.

Defines the six Litestar-parity plugin protocols (init, CLI, receive-route,
serialization, DI, and OpenAPI schema), the immutable ``PluginRegistry`` bucketed
container, ``FieldDefinition``, and ``MsgspecDIPlugin``.
"""

import contextlib
import inspect
import threading
from collections.abc import Generator, Iterator, Sequence
from typing import (
    TYPE_CHECKING,
    Annotated,
    Any,
    ClassVar,
    Generic,
    Protocol,
    Self,
    cast,
    get_args,
    get_origin,
    get_type_hints,
    overload,
    runtime_checkable,
)

import msgspec

from vertebra.typing import Empty, ImproperConfigurationError
from vertebra.utils.serializers import schema_components
from vertebra.utils.type_guards import is_msgspec_struct_type

if TYPE_CHECKING:
    import click
    from typing_extensions import TypeVar as _TypeVar

    from vertebra._vertebra import Request
    from vertebra.framework.app import HandlerInfo, Vertebra
    from vertebra.framework.config import AppConfig
    from vertebra.framework.routing.router import Route

    ConfigT = _TypeVar("ConfigT", bound="PluginConfig | None", default=None)

__all__ = (
    "CLIPlugin",
    "CLIPluginProtocol",
    "ConfigurablePlugin",
    "DIPlugin",
    "FieldDefinition",
    "InitPlugin",
    "InitPluginProtocol",
    "MsgspecDIPlugin",
    "OpenAPISchemaPlugin",
    "PluginConfig",
    "PluginProtocol",
    "PluginRegistry",
    "ReceiveRoutePlugin",
    "RouteLabels",
    "SerializationPlugin",
    "TypePlugin",
)


class FieldDefinition(msgspec.Struct, frozen=True, kw_only=True):
    """Normalized description of a typed parameter or model field annotation."""

    annotation: Any
    name: str = ""
    default: Any = Empty
    metadata: tuple[Any, ...] = ()
    origin: Any = None
    args: tuple[Any, ...] = ()

    @classmethod
    def from_annotation(
        cls,
        annotation: Any,
        *,
        name: str = "",
        default: Any = Empty,
    ) -> "FieldDefinition":
        """Build a ``FieldDefinition`` after unwrapping ``typing.Annotated`` layers."""
        unwrapped = annotation
        collected_metadata: list[Any] = []
        while get_origin(unwrapped) is Annotated:
            annotated_args = get_args(unwrapped)
            if not annotated_args:
                break
            unwrapped = annotated_args[0]
            collected_metadata.extend(annotated_args[1:])
        return cls(
            annotation=unwrapped,
            name=name,
            default=default,
            metadata=tuple(collected_metadata),
            origin=get_origin(unwrapped),
            args=get_args(unwrapped),
        )


@runtime_checkable
class InitPluginProtocol(Protocol):
    """Protocol for plugins that customize ``AppConfig`` prior to application freeze."""

    def on_app_init(self, app_config: "AppConfig") -> "AppConfig":
        """Mutate or replace ``app_config`` during application initialization."""
        ...


class InitPlugin(InitPluginProtocol):
    """Base class for plugins that hook into ``AppConfig`` initialization."""

    __slots__ = ()

    def on_app_init(self, app_config: "AppConfig") -> "AppConfig":
        """Return ``app_config`` unchanged by default."""
        return app_config


class PluginConfig:
    """Base configuration object for configurable plugins."""

    plugin_class: ClassVar[type["ConfigurablePlugin[Any]"]]

    def merge(self, outer: Any) -> Self:
        """Merge an outer configuration with this configuration, returning ``self`` by default."""
        _ = outer
        return self


class _TypePluginBase(InitPlugin):
    """Shared runtime implementation for ``TypePlugin``."""

    supported_type: ClassVar[Any]

    def is_supported_type(self, type_: Any) -> bool:
        """Return True when ``type_`` is a class matching or subclassing ``supported_type``."""
        if not isinstance(type_, type):
            return False
        try:
            return issubclass(type_, self.supported_type)
        except TypeError:
            return False

    def decode(self, type_: Any, value: Any, config: Any) -> Any:
        """Decode ``value`` into ``type_`` using ``config``."""
        raise NotImplementedError

    def encode(self, value: Any, config: Any) -> Any:
        """Encode ``value`` into a msgspec-compatible value using ``config``."""
        raise NotImplementedError

    def on_app_init(self, app_config: "AppConfig") -> "AppConfig":
        """Verify ``supported_type`` requires custom msgspec handling during app initialization.

        Raises:
            ImproperConfigurationError: If ``msgspec`` natively decodes and encodes ``supported_type``.
        """
        try:
            is_custom = isinstance(msgspec.inspect.type_info(self.supported_type), msgspec.inspect.CustomType)
        except TypeError:
            is_custom = False
        if not is_custom:
            msg = (
                f"{type(self).__name__} supports {self.supported_type!r}, which msgspec decodes and encodes without it"
            )
            raise ImproperConfigurationError(msg)
        return app_config


if TYPE_CHECKING:

    class ConfigurablePlugin(Generic[ConfigT]):
        """Base class for plugins parameterized by a ``PluginConfig`` type."""

    class TypePlugin(_TypePluginBase, ConfigurablePlugin[ConfigT]):
        """Base class for plugins that encode and decode custom types not handled by msgspec."""

        def decode(self, type_: Any, value: Any, config: ConfigT | None) -> Any: ...

        def encode(self, value: Any, config: ConfigT | None) -> Any: ...

else:

    class ConfigurablePlugin[ConfigT: "PluginConfig | None"]:
        """Base class for plugins parameterized by a ``PluginConfig`` type."""

    class TypePlugin[ConfigT: "PluginConfig | None"](_TypePluginBase, ConfigurablePlugin[ConfigT]):
        """Base class for plugins that encode and decode custom types not handled by msgspec."""


@runtime_checkable
class CLIPluginProtocol(Protocol):
    """Protocol implemented by plugins that contribute subcommands or overrides to the CLI."""

    def on_cli_init(self, cli: "click.Group") -> None:
        """Register plugin subcommands or options on the root Click group."""
        ...


class CLIPlugin(CLIPluginProtocol):
    """Base class for plugins that extend the Vertebra CLI and server lifespan."""

    __slots__ = ()

    def on_cli_init(self, cli: "click.Group") -> None:
        """Register or override commands on the root Click group."""
        _ = cli

    @contextlib.contextmanager
    def server_lifespan(self, app: Any) -> Generator[None]:
        """Wrap the supervised server lifecycle around ``app``."""
        _ = app
        yield


@runtime_checkable
class ReceiveRoutePlugin(Protocol):
    """Protocol for plugins notified as each route is registered on an application."""

    def receive_route(self, route: "Route") -> None:
        """Observe or record a route attached to the application."""
        ...


@runtime_checkable
class SerializationPlugin(Protocol):
    """Protocol for plugins supplying serialization DTOs or codecs for custom types."""

    def supports_type(self, field_definition: Any) -> bool:
        """Return True when this plugin handles serialization for ``field_definition``."""
        ...

    def create_dto_for_type(self, field_definition: Any) -> Any:
        """Return the DTO or codec target for ``field_definition``."""
        ...


@runtime_checkable
class DIPlugin(Protocol):
    """Protocol for plugins synthesizing typed initializer signatures for dependency injection."""

    def has_typed_init(self, type_: Any) -> bool:
        """Return True when this plugin can inspect ``type_`` as an injectable initializer."""
        ...

    def get_typed_init(self, type_: Any) -> tuple[inspect.Signature, dict[str, Any]]:
        """Return the synthesized ``inspect.Signature`` and resolved type hints for ``type_``."""
        ...


@runtime_checkable
class OpenAPISchemaPlugin(Protocol):
    """Protocol for plugins generating OpenAPI JSON Schema dictionaries for custom fields."""

    def is_plugin_supported_field(self, field_definition: Any) -> bool:
        """Return True when this plugin generates an OpenAPI schema for ``field_definition``."""
        ...

    def to_openapi_schema(self, field_definition: Any, schema_creator: Any = None) -> dict[str, Any]:
        """Build and return an OpenAPI JSON Schema dictionary for ``field_definition``."""
        ...


type PluginProtocol = (
    InitPluginProtocol | CLIPluginProtocol | ReceiveRoutePlugin | SerializationPlugin | DIPlugin | OpenAPISchemaPlugin
)


class PluginRegistry:
    """Immutable bucketed registry of application plugins."""

    __slots__ = (
        "_cli",
        "_di",
        "_init",
        "_openapi",
        "_plugins",
        "_receive_route",
        "_serialization",
    )

    def __init__(self, plugins: Sequence[Any] = ()) -> None:
        """Deduplicate plugin instances by object identity and bucket them by protocol."""
        seen_ids: set[int] = set()
        unique_plugins: list[Any] = []
        init_plugins: list[InitPluginProtocol] = []
        cli_plugins: list[CLIPluginProtocol] = []
        receive_route_plugins: list[ReceiveRoutePlugin] = []
        serialization_plugins: list[SerializationPlugin] = []
        di_plugins: list[DIPlugin] = []
        openapi_plugins: list[OpenAPISchemaPlugin] = []

        for plugin in plugins:
            plugin_id = id(plugin)
            if plugin_id in seen_ids:
                continue
            seen_ids.add(plugin_id)
            unique_plugins.append(plugin)
            if isinstance(plugin, InitPluginProtocol):
                init_plugins.append(plugin)
            if isinstance(plugin, CLIPluginProtocol):
                cli_plugins.append(plugin)
            if isinstance(plugin, ReceiveRoutePlugin):
                receive_route_plugins.append(plugin)
            if isinstance(plugin, SerializationPlugin):
                serialization_plugins.append(plugin)
            if isinstance(plugin, DIPlugin):
                di_plugins.append(plugin)
            if isinstance(plugin, OpenAPISchemaPlugin):
                openapi_plugins.append(plugin)

        self._plugins = tuple(unique_plugins)
        self._init = tuple(init_plugins)
        self._cli = tuple(cli_plugins)
        self._receive_route = tuple(receive_route_plugins)
        self._serialization = tuple(serialization_plugins)
        self._di = tuple(di_plugins)
        self._openapi = tuple(openapi_plugins)

    @property
    def plugins(self) -> tuple[Any, ...]:
        """Registered plugin instances in registration order."""
        return self._plugins

    @property
    def init(self) -> tuple[InitPluginProtocol, ...]:
        """Registered InitPluginProtocol instances in registration order."""
        return self._init

    @property
    def cli(self) -> tuple[CLIPluginProtocol, ...]:
        """Registered CLIPluginProtocol instances in registration order."""
        return self._cli

    @property
    def receive_route(self) -> tuple[ReceiveRoutePlugin, ...]:
        """Registered ReceiveRoutePlugin instances in registration order."""
        return self._receive_route

    @property
    def serialization(self) -> tuple[SerializationPlugin, ...]:
        """Registered SerializationPlugin instances in registration order."""
        return self._serialization

    @property
    def di(self) -> tuple[DIPlugin, ...]:
        """Registered DIPlugin instances in registration order."""
        return self._di

    @property
    def openapi(self) -> tuple[OpenAPISchemaPlugin, ...]:
        """Registered OpenAPISchemaPlugin instances in registration order."""
        return self._openapi

    @overload
    def get[P](self, plugin: type[P]) -> P: ...

    @overload
    def get(self, plugin: str) -> Any: ...

    def get(self, plugin: type[Any] | str) -> Any:
        """Look up a registered plugin by exact class, base class, short name, or qualname."""
        found = self._find(plugin)
        if found is Empty:
            msg = f"Plugin {plugin!r} is not registered"
            raise KeyError(msg)
        return found

    def __contains__(self, item: Any) -> bool:
        """Return True when a plugin instance, class, or registered name is present."""
        if any(entry is item for entry in self._plugins):
            return True
        if isinstance(item, (type, str)):
            return self._find(item) is not Empty
        return any(entry == item for entry in self._plugins)

    def __iter__(self) -> Iterator[Any]:
        """Iterate over registered plugins in registration order."""
        return iter(self._plugins)

    def __len__(self) -> int:
        """Return the number of registered plugins."""
        return len(self._plugins)

    def __bool__(self) -> bool:
        """Return True when at least one plugin is registered."""
        return bool(self._plugins)

    def __getitem__(self, index: int) -> Any:
        """Return the registered plugin at ``index``."""
        return self._plugins[index]

    def _find(self, plugin: type[Any] | str) -> Any:
        if isinstance(plugin, str):
            for entry in self._plugins:
                entry_cls = type(entry)
                if f"{entry_cls.__module__}.{entry_cls.__qualname__}" == plugin:
                    return entry
            for entry in self._plugins:
                entry_cls = type(entry)
                if plugin in (entry_cls.__qualname__, entry_cls.__name__):
                    return entry
            return Empty
        for entry in self._plugins:
            if type(entry) is plugin:
                return entry
        for entry in self._plugins:
            if isinstance(entry, plugin):
                return entry
        return Empty


class RouteLabels:
    """Lookup from a request's matched handler to its ``"<METHOD> <route template>"`` label.

    Labels are read from ``Vertebra.handler_index``, so the number of distinct labels equals the
    number of registered routes however many concrete URLs are requested. One instance may be
    bound to several applications; handler ids derive from the method and route template, so
    their indexes merge without conflict.
    """

    __slots__ = ("_apps", "_handler_count", "_labels", "_lock", "_unindexed")

    _MAX_UNINDEXED: int = 4096

    def __init__(self) -> None:
        """Create an empty lookup that labels nothing until an application is bound."""
        self._lock = threading.Lock()
        self._apps: tuple[Vertebra, ...] = ()
        self._labels: dict[int, str] = {}
        self._unindexed: frozenset[int] = frozenset()
        self._handler_count = 0

    def bind(self, app: "Vertebra") -> None:
        """Index the routes registered on ``app``; suitable as an ``on_app_ready`` callback."""
        with self._lock:
            apps = self._apps if any(bound is app for bound in self._apps) else (*self._apps, app)
            self._load([bound.handler_index for bound in apps])
            self._apps = apps

    def label_for(self, request: "Request") -> str | None:
        """Return the label of the route ``request`` matched, or ``None`` when it matched no indexed route.

        A route registered after ``bind`` is picked up on its first request. A handler id that is
        still unknown after that reload is remembered and answered without rebuilding the labels
        until the number of registered handlers changes.
        """
        handler_id = request.handler_id
        label = self._labels.get(handler_id)
        if label is not None or not handler_id:
            return label
        apps = self._apps
        if not apps:
            return None
        if handler_id in self._unindexed:
            current_total = (
                len(apps[0].handler_index) if len(apps) == 1 else sum(len(bound.handler_index) for bound in apps)
            )
            if current_total == self._handler_count:
                return self._labels.get(handler_id)
        with self._lock:
            label = self._labels.get(handler_id)
            if label is not None:
                return label
            indexes = [bound.handler_index for bound in self._apps]
            total_handlers = sum(map(len, indexes))
            if handler_id in self._unindexed and total_handlers == self._handler_count:
                return None
            self._load(indexes, total_handlers=total_handlers)
            label = self._labels.get(handler_id)
            if label is None:
                if len(self._unindexed) >= self._MAX_UNINDEXED:
                    self._unindexed = frozenset((handler_id,))
                else:
                    self._unindexed = self._unindexed | {handler_id}
            return label

    def _load(
        self,
        indexes: "list[dict[int, HandlerInfo]]",
        *,
        total_handlers: int | None = None,
    ) -> None:
        labels: dict[int, str] = {}
        for index in indexes:
            for handler_id, info in index.items():
                labels[handler_id] = f"{info.method} {info.path}"
        self._labels = labels
        self._unindexed = self._unindexed - labels.keys()
        self._handler_count = sum(map(len, indexes)) if total_handlers is None else total_handlers


class MsgspecDIPlugin(DIPlugin, OpenAPISchemaPlugin, SerializationPlugin):
    """Built-in plugin integrating ``msgspec.Struct`` with DI, OpenAPI, and serialization."""

    __slots__ = ()

    def has_typed_init(self, type_: Any) -> bool:
        """Return True when ``type_`` is a concrete ``msgspec.Struct`` subclass."""
        return is_msgspec_struct_type(type_) and type_ is not msgspec.Struct

    def get_typed_init(self, type_: Any) -> tuple[inspect.Signature, dict[str, Any]]:
        """Synthesize an ``inspect.Signature`` and resolved type hints for a ``msgspec.Struct``."""
        if not self.has_typed_init(type_):
            msg = f"Expected a msgspec.Struct subclass, got {type_!r}"
            raise TypeError(msg)
        struct_fields = msgspec.structs.fields(type_)
        try:
            resolved_hints = get_type_hints(type_, include_extras=True)
        except (NameError, TypeError):
            resolved_hints = {}
        native_parameters = inspect.signature(type_).parameters
        parameters: list[inspect.Parameter] = []
        type_hints: dict[str, Any] = {}
        for field_info in struct_fields:
            annotation = resolved_hints.get(field_info.name, field_info.type)
            type_hints[field_info.name] = annotation
            if field_info.default is not msgspec.NODEFAULT:
                default: Any = field_info.default
            elif field_info.default_factory is not msgspec.NODEFAULT:
                default = Empty
            else:
                default = inspect.Parameter.empty
            native_param = native_parameters.get(field_info.name)
            kind = native_param.kind if native_param is not None else inspect.Parameter.POSITIONAL_OR_KEYWORD
            parameters.append(
                inspect.Parameter(
                    name=field_info.name,
                    kind=kind,
                    default=default,
                    annotation=annotation,
                )
            )
        return inspect.Signature(parameters=parameters), type_hints

    def is_plugin_supported_field(self, field_definition: Any) -> bool:
        """Return True when ``field_definition`` resolves to a ``msgspec.Struct`` subclass."""
        return self.has_typed_init(self._unwrap_field_type(field_definition))

    def to_openapi_schema(self, field_definition: Any, schema_creator: Any = None) -> dict[str, Any]:
        """Build an OpenAPI JSON Schema dictionary for a ``msgspec.Struct`` field or type."""
        struct_type = self._unwrap_field_type(field_definition)
        if not self.has_typed_init(struct_type):
            msg = f"Expected a msgspec.Struct subclass, got {struct_type!r}"
            raise TypeError(msg)
        ref_template = "#/components/schemas/{name}" if schema_creator is not None else "#/$defs/{name}"
        schemas, components = schema_components((struct_type,), ref_template=ref_template)
        root_key: str | None = None
        if schemas:
            ref_value = schemas[0].get("$ref")
            if isinstance(ref_value, str):
                root_key = ref_value.rsplit("/", 1)[-1]
        if root_key is None or root_key not in components:
            root_key = getattr(struct_type, "__name__", None)
        if root_key is not None and root_key in components:
            schema = dict(components[root_key])
            if schema_creator is None:
                nested = {name: dict(definition) for name, definition in components.items() if name != root_key}
                if nested:
                    schema["$defs"] = nested
            return schema
        return dict(schemas[0]) if schemas else {"type": "object"}

    def supports_type(self, field_definition: Any) -> bool:
        """Return True when ``field_definition`` resolves to a ``msgspec.Struct`` subclass."""
        return self.has_typed_init(self._unwrap_field_type(field_definition))

    def create_dto_for_type(self, field_definition: Any) -> type[msgspec.Struct]:
        """Return the unwrapped ``msgspec.Struct`` class for ``field_definition``."""
        struct_type = self._unwrap_field_type(field_definition)
        if not self.has_typed_init(struct_type):
            msg = f"Expected a msgspec.Struct subclass, got {struct_type!r}"
            raise TypeError(msg)
        return cast("type[msgspec.Struct]", struct_type)

    @staticmethod
    def _unwrap_field_type(field_definition: Any) -> Any:
        candidate = field_definition.annotation if isinstance(field_definition, FieldDefinition) else field_definition
        while get_origin(candidate) is Annotated:
            annotated_args = get_args(candidate)
            if not annotated_args:
                break
            candidate = annotated_args[0]
        return candidate
