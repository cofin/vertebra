"""Application init plugin wiring ``DatabaseRegistry`` state, DI providers, and shutdown hooks."""

from collections.abc import Mapping
from typing import TYPE_CHECKING

from vertebra.db.registry import DatabaseRegistry
from vertebra.di import Provider
from vertebra.framework.plugins import InitPlugin

if TYPE_CHECKING:
    from collections.abc import Callable

    from vertebra.db.driver import BaseDatabaseConfig
    from vertebra.db.registry import AnyDatabaseConfig, AnyDatabaseDriver, AnySyncDatabaseDriver
    from vertebra.framework.config import AppConfig

__all__ = ("DatabasePlugin",)


class DatabasePlugin(InitPlugin):
    """Init plugin registering database aliases, DI v3 providers, and lazy shutdown."""

    __slots__ = ("_registry", "_state_key")

    def __init__(
        self,
        databases: "Mapping[str, AnyDatabaseConfig | BaseDatabaseConfig | str] | AnyDatabaseConfig | BaseDatabaseConfig | str | None" = None,
        *,
        registry: DatabaseRegistry | None = None,
        alias: str = "default",
        state_key: str = "db_registry",
    ) -> None:
        """Initialize the database plugin and register any supplied configs or URLs.

        Args:
            databases: Single database config/URL, mapping of alias to config/URL, or ``None``.
            registry: Optional pre-existing ``DatabaseRegistry`` to populate and manage.
            alias: Alias name used when ``databases`` is a single config or URL string.
            state_key: Key under ``app.state`` where the ``DatabaseRegistry`` is stored.
        """
        self._registry = registry if registry is not None else DatabaseRegistry()
        self._state_key = state_key
        if databases is None:
            return
        if isinstance(databases, Mapping):
            for name, config_or_url in databases.items():
                self._registry.register(name, config_or_url)
        else:
            self._registry.register(alias, databases)

    @property
    def registry(self) -> DatabaseRegistry:
        """Managed ``DatabaseRegistry`` holding registered database aliases and drivers."""
        return self._registry

    @property
    def aliases(self) -> tuple[str, ...]:
        """Registered database alias names in registration order."""
        return self._registry.names

    def on_app_init(self, app_config: "AppConfig") -> "AppConfig":
        """Attach registry state, per-alias DI v3 providers, and lazy shutdown cleanup to ``app_config``."""
        app_config.state[self._state_key] = self._registry
        app_config.state["database_plugin"] = self
        app_config.dependencies.setdefault(
            DatabaseRegistry,
            Provider.value(self._registry, key=DatabaseRegistry, scope="app"),
        )
        app_config.dependencies.setdefault(
            "db_registry",
            Provider.value(self._registry, key="db_registry", scope="app"),
        )
        for name in self._registry.names:
            async_key = "db_driver" if name == "default" else f"{name}_driver"
            sync_key = "db_sync_driver" if name == "default" else f"{name}_sync_driver"
            app_config.dependencies.setdefault(
                async_key,
                Provider(
                    self._make_async_driver_provider(self._registry, name),
                    key=async_key,
                    scope="app",
                    sync_to_thread=False,
                ),
            )
            app_config.dependencies.setdefault(
                sync_key,
                Provider(
                    self._make_sync_driver_provider(self._registry, name),
                    key=sync_key,
                    scope="app",
                    sync_to_thread=False,
                ),
            )
        app_config.on_shutdown.append(self.aclose)
        return app_config

    async def aclose(self) -> None:
        """Close all opened drivers on the managed ``DatabaseRegistry``."""
        await self._registry.aclose()

    @staticmethod
    def _make_async_driver_provider(registry: DatabaseRegistry, alias: str) -> "Callable[[], AnyDatabaseDriver]":
        """Return a zero-argument callable resolving the async driver for ``alias``."""

        def _provide_driver() -> "AnyDatabaseDriver":
            return registry.get_driver(alias)

        return _provide_driver

    @staticmethod
    def _make_sync_driver_provider(registry: DatabaseRegistry, alias: str) -> "Callable[[], AnySyncDatabaseDriver]":
        """Return a zero-argument callable resolving the sync driver for ``alias``."""

        def _provide_sync_driver() -> "AnySyncDatabaseDriver":
            return registry.get_sync_driver(alias)

        return _provide_sync_driver
