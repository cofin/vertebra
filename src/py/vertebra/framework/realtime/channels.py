"""Framework channel bus and first-party channels backend across 5 notification transports."""

from collections.abc import Iterable
from typing import TYPE_CHECKING, Any, Self, cast

from vertebra.db.driver import (
    AsyncChangeSource,
    AsyncNotificationSource,
    SyncNotificationSource,
)
from vertebra.di import Provider
from vertebra.framework.plugins import InitPlugin
from vertebra.server.channels import ChannelBus, ChannelEnvelope, ChannelMessage
from vertebra.utils.module_loader import import_optional

if TYPE_CHECKING:
    from vertebra.db.cdc import ChangeFeed
    from vertebra.framework.config import AppConfig
    from vertebra.typing import LifecycleHook

__all__ = (
    "ChannelBus",
    "ChannelEnvelope",
    "ChannelMessage",
    "ChannelsBackend",
    "ChannelsPlugin",
    "create_channels_backend",
)


class ChannelsBackend(ChannelBus):
    """Unified first-party channels backend supporting Memory, Redis, Valkey, Postgres, and Oracle."""

    __slots__ = ()

    @classmethod
    def from_url(
        cls,
        url: str,
        *,
        history: int = 0,
        node_id: str | None = None,
        maxsize: int = 256,
        change_feed: "ChangeFeed | None" = None,
        native_pubsub: bool = False,
        pubsub_topic_prefix: str = "",
        **kwargs: Any,
    ) -> Self:
        """Create a ChannelsBackend instance automatically selected from a backend connection URL."""
        return cast(
            "Self",
            create_channels_backend(
                url=url,
                history=history,
                node_id=node_id,
                maxsize=maxsize,
                change_feed=change_feed,
                native_pubsub=native_pubsub,
                pubsub_topic_prefix=pubsub_topic_prefix,
                **kwargs,
            ),
        )


def create_channels_backend(
    backend: str | ChannelBus | None = "memory",
    *,
    url: str | None = None,
    history: int = 0,
    notification_source: AsyncNotificationSource | None = None,
    sync_notification_source: SyncNotificationSource | None = None,
    change_source: AsyncChangeSource | None = None,
    change_feed: "ChangeFeed | None" = None,
    node_id: str | None = None,
    maxsize: int = 256,
    native_pubsub: bool = False,
    pubsub_topic_prefix: str = "",
    **kwargs: Any,
) -> ChannelsBackend:
    """Instantiate a ChannelsBackend wired to the requested transport capability."""
    if isinstance(backend, ChannelsBackend):
        return backend
    if isinstance(backend, ChannelBus):
        return ChannelsBackend(
            backend=backend._backend_kind,
            history=history or backend._max_history,
            notification_source=notification_source if notification_source is not None else backend.notification_source,
            sync_notification_source=(
                sync_notification_source if sync_notification_source is not None else backend.sync_notification_source
            ),
            change_source=change_source if change_source is not None else backend.change_source,
            change_feed=change_feed if change_feed is not None else backend.change_feed,
            node_id=node_id if node_id is not None else backend.node_id,
            maxsize=maxsize if maxsize != 256 else backend._maxsize,
            native_pubsub=native_pubsub or backend._native_pubsub,
            pubsub_topic_prefix=pubsub_topic_prefix or backend._pubsub_topic_prefix,
        )

    resolved_backend = (backend or "memory").lower()
    if url is not None:
        lowered_url = url.lower()
        if lowered_url.startswith(("redis://", "rediss://")):
            resolved_backend = "redis"
        elif lowered_url.startswith(("valkey://", "valkeys://")):
            resolved_backend = "valkey"
        elif lowered_url.startswith(("postgres://", "postgresql://")):
            resolved_backend = "postgres"
        elif lowered_url.startswith("oracle://"):
            resolved_backend = "oracle"
        elif lowered_url.startswith("memory://"):
            resolved_backend = "memory"

    async_source = notification_source
    sync_source = sync_notification_source

    if async_source is None and sync_source is None:
        if resolved_backend == "redis":
            redis_mod = import_optional("vertebra.db.adapters.redis")
            if redis_mod is not None:
                config_cls = redis_mod.RedisConfig
                async_driver_cls = redis_mod.AsyncRedisDriver
                sync_driver_cls = redis_mod.SyncRedisDriver
                async_source_cls = redis_mod.AsyncRedisNotificationSource
                sync_source_cls = redis_mod.SyncRedisNotificationSource
                cfg = config_cls(url=url, **kwargs) if url else config_cls(**kwargs)
                async_source = async_source_cls(async_driver_cls(cfg))
                sync_source = sync_source_cls(sync_driver_cls(cfg))
        elif resolved_backend == "valkey":
            valkey_mod = import_optional("vertebra.db.adapters.valkey")
            if valkey_mod is not None:
                config_cls = valkey_mod.ValkeyConfig
                async_driver_cls = valkey_mod.AsyncValkeyDriver
                sync_driver_cls = valkey_mod.SyncValkeyDriver
                async_source_cls = valkey_mod.AsyncValkeyNotificationSource
                sync_source_cls = valkey_mod.SyncValkeyNotificationSource
                cfg = config_cls(url=url, **kwargs) if url else config_cls(**kwargs)
                async_source = async_source_cls(async_driver_cls(cfg))
                sync_source = sync_source_cls(sync_driver_cls(cfg))
        elif resolved_backend in ("postgres", "postgresql"):
            pg_mod = import_optional("vertebra.db.adapters.postgres")
            if pg_mod is not None:
                config_cls = pg_mod.PostgreSQLConfig
                async_driver_cls = pg_mod.AsyncPostgreSQLDriver
                sync_driver_cls = pg_mod.SyncPostgreSQLDriver
                async_source_cls = pg_mod.AsyncPostgresNotificationSource
                sync_source_cls = pg_mod.SyncPostgresNotificationSource
                cfg = config_cls(dsn=url, **kwargs) if url else config_cls(**kwargs)
                async_source = async_source_cls(async_driver_cls(cfg))
                sync_source = sync_source_cls(sync_driver_cls(cfg))
        elif resolved_backend == "oracle":
            oracle_mod = import_optional("vertebra.db.adapters.oracle")
            if oracle_mod is not None:
                config_cls = oracle_mod.OracleConfig
                async_driver_cls = oracle_mod.AsyncOracleDriver
                sync_driver_cls = oracle_mod.SyncOracleDriver
                async_source_cls = oracle_mod.AsyncOracleNotificationSource
                sync_source_cls = oracle_mod.SyncOracleNotificationSource
                cfg = config_cls(dsn=url, **kwargs) if url else config_cls(**kwargs)
                async_source = async_source_cls(async_driver_cls(cfg))
                sync_source = sync_source_cls(sync_driver_cls(cfg))

    return ChannelsBackend(
        backend=resolved_backend,
        history=history,
        notification_source=async_source,
        sync_notification_source=sync_source,
        change_source=change_source,
        change_feed=change_feed,
        node_id=node_id,
        maxsize=maxsize,
        native_pubsub=native_pubsub,
        pubsub_topic_prefix=pubsub_topic_prefix,
    )


class ChannelsPlugin(InitPlugin):
    """Init plugin wiring a ChannelsBackend into application state, DI, and lifespan pump hooks."""

    __slots__ = ("_backend", "_change_channel", "_channels", "_dependency_key", "_start_pumps", "_state_key")

    def __init__(
        self,
        backend: str | ChannelBus | None = "memory",
        *,
        url: str | None = None,
        history: int = 0,
        channels: Iterable[str] | None = None,
        state_key: str = "channels",
        dependency_key: str = "channels",
        start_pumps: bool = True,
        change_channel: str | None = None,
        native_pubsub: bool = False,
        pubsub_topic_prefix: str = "",
        **kwargs: Any,
    ) -> None:
        """Initialize the channels plugin and construct or wrap its backing ChannelBus."""
        self._backend: ChannelBus = (
            backend
            if isinstance(backend, ChannelBus)
            else create_channels_backend(
                backend,
                url=url,
                history=history,
                native_pubsub=native_pubsub,
                pubsub_topic_prefix=pubsub_topic_prefix,
                **kwargs,
            )
        )
        self._channels: tuple[str, ...] = tuple(channels) if channels is not None else ()
        self._state_key = state_key
        self._dependency_key = dependency_key
        self._start_pumps = bool(start_pumps)
        self._change_channel = change_channel

    @property
    def backend(self) -> ChannelBus:
        """Managed ChannelBus / ChannelsBackend instance wired into application state and DI."""
        return self._backend

    def on_app_init(self, app_config: "AppConfig") -> "AppConfig":
        """Attach the channels backend to app state, dependencies, and startup/shutdown lifecycle."""
        backend = self._backend
        app_config.state[self._state_key] = backend
        if isinstance(backend, ChannelsBackend):
            app_config.dependencies.setdefault(
                ChannelsBackend,
                Provider.value(backend, key=ChannelsBackend, scope="app"),
            )
        app_config.dependencies.setdefault(
            ChannelBus,
            Provider.value(backend, key=ChannelBus, scope="app"),
        )
        app_config.dependencies.setdefault(
            self._dependency_key,
            Provider.value(backend, key=self._dependency_key, scope="app"),
        )
        app_config.on_startup.append(cast("LifecycleHook", self._on_startup))
        app_config.on_shutdown.append(cast("LifecycleHook", self._on_shutdown))
        return app_config

    async def _on_startup(self) -> None:
        await self._backend.on_startup()
        if self._channels:
            await self._backend.subscribe(self._channels)
        if self._start_pumps:
            self._backend.start_pumps(change_channel=self._change_channel)

    async def _on_shutdown(self) -> None:
        await self._backend.aclose()
