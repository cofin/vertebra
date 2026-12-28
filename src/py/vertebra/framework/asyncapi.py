"""AsyncAPI 3.1.0 specification generator for WebSocket, SSE, and pub/sub channels."""

import inspect
import re
import typing
from collections.abc import (
    AsyncGenerator,
    AsyncIterable,
    AsyncIterator,
    Awaitable,
    Callable,
    Coroutine,
    Generator,
    Iterator,
    Mapping,
    Sequence,
)
from types import MappingProxyType
from typing import TYPE_CHECKING, Annotated, Any, Literal, get_args, get_origin
from urllib.parse import quote
from uuid import UUID

import msgspec

from vertebra._vertebra import Request, Response
from vertebra.di import Provider
from vertebra.di.core import unwrap_optional_type
from vertebra.framework.plugins import InitPlugin, ReceiveRoutePlugin
from vertebra.framework.routing.router import Controller, Route, Router, is_servable_websocket_handler, normalize_path
from vertebra.utils.serializers import format_json, schema_components

if TYPE_CHECKING:
    from vertebra.framework.config import AppConfig
    from vertebra.framework.realtime.channels import ChannelBus

__all__ = (
    "AsyncAPIConfig",
    "AsyncAPIPlugin",
    "AsyncAPISpecBuilder",
    "AsyncChannelDef",
    "AsyncOperationDef",
    "AsyncServerDef",
)


class AsyncServerDef(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """AsyncAPI 3.1.0 server definition describing a realtime broker or WebSocket/SSE host."""

    host: str
    """Hostname and optional port serving the realtime protocol (for example ``localhost:8000``)."""
    protocol: Literal["ws", "wss", "http", "https", "redis", "valkey", "shm-pubsub"] = "ws"
    """Wire protocol exposed by this server."""
    pathname: str = ""
    """Optional base pathname prefixed before channel addresses."""
    description: str = ""
    """Human-readable description of this server environment."""
    protocol_version: str | None = None
    """Optional protocol version identifier emitted as ``protocolVersion``."""


class AsyncOperationDef(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """AsyncAPI 3.1.0 operation definition binding a ``send`` or ``receive`` action to a channel."""

    action: Literal["send", "receive"]
    """Direction of the operation from the application's perspective (``send`` or ``receive``)."""
    channel: str
    """Registered channel name referenced via ``#/channels/<channel>``."""
    summary: str = ""
    """Short one-line summary describing the operation."""
    description: str = ""
    """Detailed human-readable description of the operation."""
    messages: tuple[str, ...] = ()
    """Optional message keys inside the target channel referenced by this operation."""
    reply: dict[str, Any] | None = None
    """Optional AsyncAPI 3.1 ``reply`` object defining the request-reply target channel and messages."""


class AsyncChannelDef(msgspec.Struct, frozen=True, kw_only=True):
    """AsyncAPI 3.1.0 channel definition for WebSocket, SSE, or pub/sub topics."""

    address: str
    """Channel route or topic address, optionally containing ``{param}`` placeholders."""
    protocol: Literal["ws", "wss", "sse", "shm-pubsub", "valkey", "redis"] = "ws"
    """Transport protocol associated with this channel."""
    description: str = ""
    """Human-readable description of the channel."""
    message_schema: dict[str, Any] = msgspec.field(default_factory=dict)
    """Fallback JSON Schema used when distinct ``receive_schema``/``send_schema`` payloads are omitted."""
    receive_schema: dict[str, Any] = msgspec.field(default_factory=dict)
    """JSON Schema describing inbound messages received from clients on this channel."""
    send_schema: dict[str, Any] = msgspec.field(default_factory=dict)
    """JSON Schema describing outbound messages sent by the server on this channel."""
    parameters: dict[str, dict[str, Any]] = msgspec.field(default_factory=dict)
    """AsyncAPI channel parameter definitions keyed by ``{param}`` placeholder name."""


class AsyncAPIConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """AsyncAPI 3.1.0 document configuration."""

    title: str = "Vertebra Realtime API"
    """Document title placed in ``info.title``."""
    version: str = "0.1.0"
    """Document API version placed in ``info.version``."""
    asyncapi_version: str = "3.1.0"
    """AsyncAPI specification version string."""
    schema_path: str = "/asyncapi.json"
    """HTTP GET path mounted by ``AsyncAPIPlugin`` to serve the live specification."""


class AsyncAPISpecBuilder:
    """Constructs AsyncAPI 3.1.0 specifications from registered servers, channels, and operations."""

    __slots__ = ("_channels", "_config", "_operations", "_servers")

    def __init__(self, config: AsyncAPIConfig | None = None) -> None:
        """Initialize builder with AsyncAPI configuration."""
        self._config = config or AsyncAPIConfig()
        self._servers: dict[str, AsyncServerDef] = {}
        self._channels: dict[str, AsyncChannelDef] = {}
        self._operations: dict[str, AsyncOperationDef] = {}

    @property
    def config(self) -> AsyncAPIConfig:
        """Active AsyncAPI 3.1.0 specification configuration."""
        return self._config

    @property
    def servers(self) -> MappingProxyType[str, AsyncServerDef]:
        """Read-only mapping of registered AsyncServerDef entries keyed by server name."""
        return MappingProxyType(self._servers)

    @property
    def channels(self) -> MappingProxyType[str, AsyncChannelDef]:
        """Read-only mapping of registered AsyncChannelDef entries keyed by channel name."""
        return MappingProxyType(self._channels)

    @property
    def operations(self) -> MappingProxyType[str, AsyncOperationDef]:
        """Read-only mapping of explicitly registered AsyncOperationDef entries keyed by operation name."""
        return MappingProxyType(self._operations)

    @classmethod
    def from_channels(cls, bus: "ChannelBus", config: AsyncAPIConfig | None = None) -> "AsyncAPISpecBuilder":
        """Build an AsyncAPISpecBuilder from a ChannelBus instance."""
        builder = cls(config=config)
        channels = bus.channels if hasattr(bus, "channels") else ()
        for name in channels:
            builder.add_channel(name, AsyncChannelDef(address=f"/channels/{name}", protocol="ws"))
        return builder

    def add_server(self, name: str, server: AsyncServerDef) -> None:
        """Register an AsyncServerDef under ``name``."""
        self._servers[name] = server

    def add_channel(self, name: str, channel: AsyncChannelDef) -> None:
        """Register an AsyncChannelDef under ``name``."""
        self._channels[name] = channel

    def add_operation(self, name: str, operation: AsyncOperationDef) -> None:
        """Register an explicit AsyncOperationDef under ``name``."""
        self._operations[name] = operation

    def build(self) -> dict[str, Any]:
        """Return the complete AsyncAPI 3.1.0 specification dictionary."""
        doc: dict[str, Any] = {
            "asyncapi": self._config.asyncapi_version,
            "info": {
                "title": self._config.title,
                "version": self._config.version,
            },
        }

        if self._servers:
            servers_obj: dict[str, Any] = {}
            for name, srv in self._servers.items():
                srv_entry: dict[str, Any] = {
                    "host": srv.host,
                    "protocol": srv.protocol,
                }
                if srv.pathname:
                    srv_entry["pathname"] = srv.pathname
                if srv.description:
                    srv_entry["description"] = srv.description
                if srv.protocol_version is not None:
                    srv_entry["protocolVersion"] = srv.protocol_version
                servers_obj[name] = srv_entry
            doc["servers"] = servers_obj

        channels_obj: dict[str, Any] = {}
        channel_messages: dict[str, dict[str, Any]] = {}
        for name, ch in self._channels.items():
            normalized_addr, extracted_params = _extract_address_parameters(ch.address)
            merged_params: dict[str, dict[str, Any]] = {**extracted_params, **ch.parameters}
            messages = _build_channel_messages(ch)
            channel_messages[name] = messages
            channel_entry: dict[str, Any] = {
                "address": normalized_addr,
                "description": ch.description,
                "bindings": _protocol_bindings(ch.protocol),
                "messages": messages,
            }
            if merged_params:
                channel_entry["parameters"] = merged_params
            channels_obj[name] = channel_entry

        doc["channels"] = channels_obj
        doc["operations"] = self._build_operations(channel_messages)
        return doc

    def to_json(self) -> str:
        """Serialize the complete AsyncAPI 3.1.0 specification dictionary to formatted JSON."""
        return format_json(self.build())

    def _build_operations(self, channel_messages: Mapping[str, dict[str, Any]]) -> dict[str, Any]:
        """Emit explicit operations and auto-synthesize default send/receive operations per channel."""
        operations_obj: dict[str, Any] = {}
        declared_pairs: set[tuple[str, str]] = set()

        for op_name, op in self._operations.items():
            declared_pairs.add((op.channel, op.action))
            escaped_op_ch = _escape_json_pointer_fragment_token(op.channel)
            op_entry: dict[str, Any] = {
                "action": op.action,
                "channel": {"$ref": f"#/channels/{escaped_op_ch}"},
            }
            if op.summary:
                op_entry["summary"] = op.summary
            if op.description:
                op_entry["description"] = op.description
            if op.messages:
                op_entry["messages"] = [
                    {"$ref": f"#/channels/{escaped_op_ch}/messages/{_escape_json_pointer_fragment_token(msg_key)}"}
                    for msg_key in op.messages
                ]
            if op.reply is not None:
                op_entry["reply"] = dict(op.reply)
            operations_obj[op_name] = op_entry

        for ch_name, ch in self._channels.items():
            msgs = channel_messages.get(ch_name, {})
            if ch.protocol == "sse":
                actions: tuple[Literal["send", "receive"], ...] = ("send",)
            else:
                actions = ("receive", "send")
            escaped_ch = _escape_json_pointer_fragment_token(ch_name)
            for action in actions:
                if (ch_name, action) in declared_pairs:
                    continue
                op_name = f"{action}_{ch_name}"
                while op_name in operations_obj:
                    op_name = f"{op_name}_auto"
                msg_key = action if action in msgs else next(iter(msgs), "default")
                operations_obj[op_name] = {
                    "action": action,
                    "channel": {"$ref": f"#/channels/{escaped_ch}"},
                    "messages": [
                        {"$ref": f"#/channels/{escaped_ch}/messages/{_escape_json_pointer_fragment_token(msg_key)}"}
                    ],
                }

        return operations_obj


class AsyncAPIPlugin(InitPlugin, ReceiveRoutePlugin):
    """First-party plugin managing AsyncAPI 3.1.0 channel discovery and schema route mounting."""

    __slots__ = (
        "_builder",
        "_channel_bus",
        "_config",
        "_explicit_channels",
        "_schema_path",
    )

    def __init__(
        self,
        config: AsyncAPIConfig | None = None,
        *,
        channel_bus: "ChannelBus | None" = None,
        channels: Mapping[str, AsyncChannelDef] | None = None,
        servers: Mapping[str, AsyncServerDef] | None = None,
        operations: Mapping[str, AsyncOperationDef] | None = None,
    ) -> None:
        """Initialize the AsyncAPI plugin with optional configuration, bus, servers, channels, and operations."""
        self._config = config or AsyncAPIConfig()
        self._builder = AsyncAPISpecBuilder(config=self._config)
        self._channel_bus = channel_bus
        self._explicit_channels: dict[str, AsyncChannelDef] = dict(channels) if channels else {}
        self._schema_path = normalize_path(self._config.schema_path)
        if servers:
            for srv_name, srv in servers.items():
                self._builder.add_server(srv_name, srv)
        self._import_bus_channels(channel_bus)
        for name, channel in self._explicit_channels.items():
            self._builder.add_channel(name, channel)
        if operations:
            for op_name, op in operations.items():
                self._builder.add_operation(op_name, op)

    @property
    def config(self) -> AsyncAPIConfig:
        """Active AsyncAPI 3.1.0 configuration."""
        return self._config

    @property
    def builder(self) -> AsyncAPISpecBuilder:
        """Incremental AsyncAPISpecBuilder accumulated across app init and route registration."""
        return self._builder

    def on_app_init(self, app_config: "AppConfig") -> "AppConfig":
        """Populate state, import configured and bus channels, and mount the AsyncAPI schema route."""
        app_config.state["asyncapi_plugin"] = self
        app_config.state["asyncapi_builder"] = self._builder
        app_config.dependencies.setdefault(
            AsyncAPIConfig,
            Provider.value(self._config, key=AsyncAPIConfig, scope="app"),
        )
        app_config.dependencies.setdefault(
            AsyncAPISpecBuilder,
            Provider.value(self._builder, key=AsyncAPISpecBuilder, scope="app"),
        )
        bus = self._channel_bus if self._channel_bus is not None else app_config.state.get("channels")
        self._import_bus_channels(bus)
        for name, channel in self._explicit_channels.items():
            self._builder.add_channel(name, channel)

        occupied = self._collect_occupied_get_paths(app_config.route_handlers)
        if self._schema_path not in occupied:
            app_config.route_handlers.append(
                Route(
                    method="GET",
                    path=self._config.schema_path,
                    handler=self._make_asyncapi_schema_handler(self._builder),
                    tags=(),
                )
            )
        return app_config

    def receive_route(self, route: Route) -> None:
        """Inspect a registered route and record realtime WebSocket, SSE, or channel endpoints.

        A WebSocket route's ``receives`` and ``sends`` options document its messages;
        without them, the message schemas are inferred from the handler signature. A native
        WebSocket route with ``include_in_schema=False`` gets no channel; other realtime
        routes are documented regardless of that flag.
        """
        if normalize_path(route.path) == self._schema_path:
            return
        if not route.include_in_schema and is_servable_websocket_handler(route.handler):
            return
        method_upper = route.method.upper()
        lowered_tags = {tag.lower() for tag in route.tags}
        is_sse_route = (
            "sse" in lowered_tags or _is_sse_media_type(route.media_type) or _is_sse_return_annotation(route.handler)
        )
        if method_upper not in _REALTIME_METHODS and not (lowered_tags & _REALTIME_TAGS) and not is_sse_route:
            return

        normalized_address, path_params = _extract_address_parameters(route.path)
        channel_name = _channel_name_from_path(route.path, route.handler)
        if channel_name in self._explicit_channels:
            return

        protocol: Literal["ws", "sse"] = "sse" if is_sse_route else "ws"
        description = inspect.getdoc(route.handler) or ""
        receive_schema, send_schema, enriched_params = _inspect_handler_schemas(route.handler, path_params)
        options = route.websocket
        if options is not None and (options.receives is not None or options.sends is not None):
            receive_schema = _annotation_to_json_schema(options.receives) if options.receives is not None else {}
            send_schema = _annotation_to_json_schema(options.sends) if options.sends is not None else {}
        self._builder.add_channel(
            channel_name,
            AsyncChannelDef(
                address=normalized_address,
                protocol=protocol,
                description=description,
                receive_schema=receive_schema,
                send_schema=send_schema,
                parameters=enriched_params,
            ),
        )

    def _import_bus_channels(self, bus: Any) -> None:
        """Register channels discovered from a ChannelBus-like object without overwriting explicit channels."""
        if bus is None or not hasattr(bus, "channels"):
            return
        for name in bus.channels:
            if name not in self._explicit_channels and name not in self._builder.channels:
                self._builder.add_channel(name, AsyncChannelDef(address=f"/channels/{name}", protocol="ws"))

    @staticmethod
    def _collect_occupied_get_paths(route_handlers: Sequence[Any]) -> set[str]:
        """Collect normalized GET/ANY route paths already present in ``route_handlers``."""
        occupied: set[str] = set()
        for item in route_handlers:
            routes: Sequence[Route] = ()
            if isinstance(item, Route):
                routes = (item,)
            elif isinstance(item, Router):
                routes = item.routes
            elif isinstance(item, Controller):
                routes = type(item).get_routes(item)
            elif isinstance(item, type) and issubclass(item, Controller):
                routes = item.get_routes(None)
            elif callable(item):
                attached = getattr(item, "__vertebra_routes__", None)
                if attached:
                    routes = attached
            for route in routes:
                if route.method.upper() in {"GET", "ANY"}:
                    occupied.add(normalize_path(route.path))
        return occupied

    @staticmethod
    def _make_asyncapi_schema_handler(builder: AsyncAPISpecBuilder) -> Callable[[], dict[str, Any]]:
        """Build the GET handler returning the live AsyncAPI specification dictionary."""

        def _asyncapi_schema() -> dict[str, Any]:
            return builder.build()

        _asyncapi_schema.__name__ = "asyncapi_schema"
        _asyncapi_schema.__qualname__ = "Vertebra.asyncapi_schema"
        return _asyncapi_schema


_REALTIME_METHODS: frozenset[str] = frozenset({"WS", "WEBSOCKET"})
_REALTIME_TAGS: frozenset[str] = frozenset({"ws", "websocket", "sse", "realtime", "channel"})
_PATH_PARAM_RE = re.compile(r"\{([A-Za-z_][A-Za-z0-9_]*)(?::([A-Za-z0-9_]+))?\}")
_CONVERTER_SCHEMA: dict[str, dict[str, Any]] = {
    "int": {"type": "integer"},
    "float": {"type": "number"},
    "str": {"type": "string"},
    "path": {"type": "string"},
    "uuid": {"type": "string", "format": "uuid"},
}
_STREAM_ORIGINS: tuple[Any, ...] = (
    AsyncIterator,
    AsyncGenerator,
    AsyncIterable,
    Iterator,
    Generator,
    Awaitable,
)
_IGNORED_PARAM_NAMES: frozenset[str] = frozenset({"self", "cls", "request", "ws", "websocket", "socket"})
_DI_MARKER_NAMES: frozenset[str] = frozenset({"Dependency", "Provide"})
_SSE_RESPONSE_TYPE_NAMES: frozenset[str] = frozenset({"ServerSentEvent", "EventSourceResponse"})


def _escape_json_pointer_fragment_token(token: str) -> str:
    """Escape a JSON Pointer token per RFC 6901 and percent-encode URI fragment delimiters."""
    escaped = token.replace("~", "~0").replace("/", "~1")
    return quote(escaped, safe="-._~!$&'()*+,;=:@")


def _is_sse_media_type(media_type: str | None) -> bool:
    """Return True when ``media_type`` specifies ``text/event-stream`` (ignoring parameters)."""
    if not isinstance(media_type, str):
        return False
    return media_type.split(";", 1)[0].strip().lower() == "text/event-stream"


def _is_sse_return_annotation(handler: Any) -> bool:
    """Return True when ``handler`` is annotated as returning ``ServerSentEvent`` or ``EventSourceResponse``."""
    if not callable(handler):
        return False
    try:
        hints = typing.get_type_hints(handler, include_extras=True)
    except (NameError, TypeError, AttributeError, ValueError):
        hints = getattr(handler, "__annotations__", {}) or {}
    ann = hints.get("return")
    if ann is None:
        try:
            ann = inspect.signature(handler).return_annotation
        except (TypeError, ValueError):
            return False
    while ann is not None:
        origin = get_origin(ann)
        if origin is Annotated:
            args = get_args(ann)
            ann = args[0] if args else None
            continue
        if origin is Coroutine:
            args = get_args(ann)
            ann = args[2] if len(args) == 3 else None
            continue
        if isinstance(ann, str):
            base = ann.strip().split("[", 1)[0].strip().rsplit(".", 1)[-1]
            return base in _SSE_RESPONSE_TYPE_NAMES
        if getattr(ann, "__name__", "") in _SSE_RESPONSE_TYPE_NAMES:
            return True
        return getattr(origin, "__name__", "") in _SSE_RESPONSE_TYPE_NAMES
    return False


def _protocol_bindings(protocol: str) -> dict[str, dict[str, Any]]:
    """Build AsyncAPI 3.0 protocol-keyed channel bindings."""
    if protocol in {"ws", "wss"}:
        return {"ws": {}}
    if protocol == "sse":
        return {"http": {}}
    return {protocol: {}}


def _build_channel_messages(channel: AsyncChannelDef) -> dict[str, Any]:
    """Build the AsyncAPI 3.0 ``messages`` object for a channel definition."""
    if channel.receive_schema or channel.send_schema:
        messages: dict[str, Any] = {}
        if channel.receive_schema:
            messages["receive"] = {"payload": channel.receive_schema}
        if channel.send_schema:
            messages["send"] = {"payload": channel.send_schema}
        if channel.message_schema:
            messages["default"] = {"payload": channel.message_schema}
        return messages
    return {"default": {"payload": channel.message_schema or {"type": "object"}}}


def _extract_address_parameters(address: str) -> tuple[str, dict[str, dict[str, Any]]]:
    """Normalize ``{name:converter}`` placeholders to ``{name}`` and return extracted parameter specs."""
    params: dict[str, dict[str, Any]] = {}

    def _replace(match: re.Match[str]) -> str:
        param_name = match.group(1)
        converter = match.group(2)
        param_spec: dict[str, Any] = {"description": f"Path parameter {param_name}"}
        if converter and converter.lower() in _CONVERTER_SCHEMA:
            param_spec["schema"] = dict(_CONVERTER_SCHEMA[converter.lower()])
        params[param_name] = param_spec
        return f"{{{param_name}}}"

    normalized = _PATH_PARAM_RE.sub(_replace, address)
    return normalized, params


def _channel_name_from_path(path: str, handler: Any) -> str:
    """Derive a stable AsyncAPI channel key from a route path and handler."""
    cleaned = _PATH_PARAM_RE.sub(r"\1", path).strip("/").replace("/", "_")
    return cleaned or getattr(handler, "__name__", "root")


def _inspect_handler_schemas(
    handler: Any,
    path_params: Mapping[str, dict[str, Any]],
) -> tuple[dict[str, Any], dict[str, Any], dict[str, dict[str, Any]]]:
    """Extract optional receive/send JSON Schemas and enriched path parameter schemas from a route handler."""
    enriched_params: dict[str, dict[str, Any]] = {k: dict(v) for k, v in path_params.items()}
    if not callable(handler):
        return {}, {}, enriched_params

    try:
        hints = typing.get_type_hints(handler, include_extras=True)
    except (NameError, TypeError, AttributeError, ValueError):
        hints = getattr(handler, "__annotations__", {}) or {}

    try:
        sig = inspect.signature(handler)
    except (TypeError, ValueError):
        return {}, {}, enriched_params

    receive_schema: dict[str, Any] = {}
    for param_name, param in sig.parameters.items():
        ann = hints.get(param_name, param.annotation)
        if param_name in enriched_params:
            if "schema" not in enriched_params[param_name]:
                param_schema = _annotation_to_json_schema(ann)
                if param_schema:
                    enriched_params[param_name]["schema"] = param_schema
            continue
        if (
            param_name in _IGNORED_PARAM_NAMES
            or _is_skipped_receive_annotation(ann)
            or type(param.default).__name__ in _DI_MARKER_NAMES
        ):
            continue
        if not receive_schema:
            candidate = _annotation_to_json_schema(ann)
            if candidate:
                receive_schema = candidate

    raw_return = hints.get("return", sig.return_annotation)
    send_schema = _annotation_to_json_schema(_unwrap_send_annotation(raw_return))
    return receive_schema, send_schema, enriched_params


def _is_skipped_receive_annotation(annotation: Any) -> bool:
    """Return True when a handler parameter annotation represents a framework/DI/non-payload object."""
    if annotation is inspect.Parameter.empty or annotation is None or annotation is Any:
        return True
    origin = get_origin(annotation)
    if origin is Annotated:
        args = get_args(annotation)
        if any(type(meta).__name__ in _DI_MARKER_NAMES for meta in args[1:]):
            return True
        return _is_skipped_receive_annotation(args[0]) if args else True
    if annotation in {Request, Response, type(None)}:
        return True
    unwrapped = unwrap_optional_type(annotation)
    if unwrapped is not annotation:
        return _is_skipped_receive_annotation(unwrapped)
    name = getattr(annotation, "__name__", "")
    return name in {"Request", "Response", "WebSocket", "WebSocketConnectAuthorization", "State", "Session"}


def _unwrap_send_annotation(annotation: Any) -> Any:
    """Unwrap streaming or coroutine return annotations to the yielded/returned message payload type."""
    if annotation is inspect.Parameter.empty or annotation is None or annotation is Any:
        return None
    origin = get_origin(annotation)
    if origin is Annotated:
        args = get_args(annotation)
        return _unwrap_send_annotation(args[0]) if args else None
    if origin is Coroutine:
        args = get_args(annotation)
        return _unwrap_send_annotation(args[2]) if len(args) == 3 else None
    if origin in _STREAM_ORIGINS:
        args = get_args(annotation)
        return _unwrap_send_annotation(args[0]) if args else None
    if annotation in {Response, type(None)}:
        return None
    return annotation


def _annotation_to_json_schema(annotation: Any) -> dict[str, Any]:
    """Convert a Python/msgspec type annotation into a self-contained JSON Schema dictionary."""
    if annotation is None or annotation is inspect.Parameter.empty or annotation is Any:
        return {}
    origin = get_origin(annotation)
    if origin is Annotated:
        args = get_args(annotation)
        return _annotation_to_json_schema(args[0]) if args else {}
    if annotation is UUID:
        return {"type": "string", "format": "uuid"}
    if isinstance(annotation, str):
        return {}
    try:
        schemas, components = schema_components((annotation,))
    except (TypeError, ValueError, msgspec.ValidationError):
        return {}
    if not schemas:
        return {}
    root = dict(schemas[0])
    ref = root.get("$ref")
    if isinstance(ref, str) and ref.startswith("#/$defs/"):
        def_name = ref.removeprefix("#/$defs/")
        if def_name in components:
            resolved = dict(components[def_name])
            remaining = {k: v for k, v in components.items() if k != def_name}
            if remaining:
                resolved["$defs"] = remaining
            return resolved
    if components:
        root["$defs"] = dict(components)
    return root
