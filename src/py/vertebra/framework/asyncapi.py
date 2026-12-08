"""AsyncAPI 3.0.0 specification generator for WebSocket, SSE, and pub/sub channels."""

from __future__ import annotations

import inspect
from collections.abc import Callable, Mapping, Sequence
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Literal

import msgspec

from vertebra.framework._plugins import InitPlugin, ReceiveRoutePlugin
from vertebra.framework._router import Controller, Route, Router, normalize_path
from vertebra.framework.di import Provider
from vertebra.utils.serializers import format_json

if TYPE_CHECKING:
    from vertebra.framework._config import AppConfig
    from vertebra.framework.channels import ChannelBus

__all__ = (
    "AsyncAPIConfig",
    "AsyncAPIPlugin",
    "AsyncAPISpecBuilder",
    "AsyncChannelDef",
)


class AsyncChannelDef(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """AsyncAPI 3.0.0 channel definition for WebSocket, SSE, or pub/sub topics."""

    address: str
    protocol: Literal["ws", "wss", "sse", "shm-pubsub", "valkey", "redis"] = "ws"
    description: str = ""
    message_schema: dict[str, Any] = msgspec.field(default_factory=dict)


class AsyncAPIConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """AsyncAPI 3.0.0 document configuration."""

    title: str = "Vertebra Realtime API"
    version: str = "0.1.0"
    asyncapi_version: str = "3.0.0"
    schema_path: str = "/asyncapi.json"


class AsyncAPISpecBuilder:
    """Constructs AsyncAPI 3.0.0 specifications from registered event channels."""

    __slots__ = ("_channels", "_config")

    def __init__(self, config: AsyncAPIConfig | None = None) -> None:
        """Initialize builder with AsyncAPI configuration."""
        self._config = config or AsyncAPIConfig()
        self._channels: dict[str, AsyncChannelDef] = {}

    @property
    def config(self) -> AsyncAPIConfig:
        """Active AsyncAPI 3.0.0 specification configuration."""
        return self._config

    @property
    def channels(self) -> MappingProxyType[str, AsyncChannelDef]:
        """Read-only mapping of registered AsyncChannelDef entries keyed by channel name."""
        return MappingProxyType(self._channels)

    @classmethod
    def from_channels(cls, bus: ChannelBus, config: AsyncAPIConfig | None = None) -> AsyncAPISpecBuilder:
        """Build an AsyncAPISpecBuilder from a ChannelBus instance."""
        builder = cls(config=config)
        channels = bus.channels if hasattr(bus, "channels") else ()
        for name in channels:
            builder.add_channel(name, AsyncChannelDef(address=f"/channels/{name}", protocol="ws"))
        return builder

    def add_channel(self, name: str, channel: AsyncChannelDef) -> None:
        """Register an AsyncChannelDef under name."""
        self._channels[name] = channel

    def build(self) -> dict[str, Any]:
        """Return the complete AsyncAPI 3.0.0 specification dictionary."""
        channels_obj: dict[str, Any] = {}
        for name, ch in self._channels.items():
            channels_obj[name] = {
                "address": ch.address,
                "description": ch.description,
                "bindings": {"protocol": ch.protocol},
                "messages": {"default": {"payload": ch.message_schema or {"type": "object"}}},
            }
        return {
            "asyncapi": self._config.asyncapi_version,
            "info": {
                "title": self._config.title,
                "version": self._config.version,
            },
            "channels": channels_obj,
        }

    def to_json(self) -> str:
        """Serialize the complete AsyncAPI 3.0.0 specification dictionary to formatted JSON."""
        return format_json(self.build())


class AsyncAPIPlugin(InitPlugin, ReceiveRoutePlugin):
    """First-party plugin managing AsyncAPI 3.0.0 channel discovery and schema route mounting."""

    __slots__ = ("_builder", "_channel_bus", "_config", "_explicit_channels", "_schema_path")

    def __init__(
        self,
        config: AsyncAPIConfig | None = None,
        *,
        channel_bus: ChannelBus | None = None,
        channels: Mapping[str, AsyncChannelDef] | None = None,
    ) -> None:
        """Initialize the AsyncAPI plugin with optional configuration, bus, and explicit channels."""
        self._config = config or AsyncAPIConfig()
        self._builder = AsyncAPISpecBuilder(config=self._config)
        self._channel_bus = channel_bus
        self._explicit_channels: dict[str, AsyncChannelDef] = dict(channels) if channels else {}
        self._schema_path = normalize_path(self._config.schema_path)
        self._import_bus_channels(channel_bus)
        for name, channel in self._explicit_channels.items():
            self._builder.add_channel(name, channel)

    @property
    def config(self) -> AsyncAPIConfig:
        """Active AsyncAPI 3.0.0 configuration."""
        return self._config

    @property
    def builder(self) -> AsyncAPISpecBuilder:
        """Incremental AsyncAPISpecBuilder accumulated across app init and route registration."""
        return self._builder

    def on_app_init(self, app_config: AppConfig) -> AppConfig:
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
        """Inspect a registered route and record realtime WebSocket, SSE, or channel endpoints."""
        if normalize_path(route.path) == self._schema_path:
            return
        method_upper = route.method.upper()
        lowered_tags = {tag.lower() for tag in route.tags}
        if method_upper not in _REALTIME_METHODS and not (lowered_tags & _REALTIME_TAGS):
            return

        channel_name = route.path.strip("/").replace("/", "_") or getattr(route.handler, "__name__", "root")
        if channel_name in self._explicit_channels:
            return

        protocol: Literal["ws", "sse"] = "sse" if "sse" in lowered_tags else "ws"
        description = inspect.getdoc(route.handler) or ""
        self._builder.add_channel(
            channel_name,
            AsyncChannelDef(
                address=route.path,
                protocol=protocol,
                description=description,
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
