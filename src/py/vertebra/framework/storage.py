"""Framework-neutral synchronous and asynchronous object storage registries."""

from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any

from vertebra.di import Provider
from vertebra.framework.plugins import InitPlugin
from vertebra.storage import (
    AsyncObjectStore,
    AzureConfig,
    GCSConfig,
    HTTPConfig,
    LocalConfig,
    MemoryConfig,
    OCIConfig,
    R2Config,
    S3Config,
    StorageConfig,
    SyncObjectStore,
)

if TYPE_CHECKING:
    from vertebra.framework.config import AppConfig

__all__ = (
    "AsyncObjectStore",
    "AsyncStorageRegistry",
    "AzureConfig",
    "GCSConfig",
    "HTTPConfig",
    "LocalConfig",
    "MemoryConfig",
    "OCIConfig",
    "R2Config",
    "S3Config",
    "StorageConfig",
    "StoragePlugin",
    "SyncObjectStore",
    "SyncStorageRegistry",
)

type StorageInput = SyncObjectStore | AsyncObjectStore | StorageConfig | str


class SyncStorageRegistry:
    """Named registry of Vertebra ``SyncObjectStore`` backends."""

    __slots__ = ("_default", "_stores")

    def __init__(
        self,
        stores: Mapping[str, StorageInput] | StorageInput | None = None,
        *,
        default_store: StorageInput | None = None,
        default_name: str = "default",
    ) -> None:
        self._stores: dict[str, SyncObjectStore] = {}
        self._default = default_name
        if isinstance(stores, Mapping):
            for alias, store in stores.items():
                self.register(alias, store, default=(alias == default_name))
        elif stores is not None:
            self.register(default_name, stores, default=True)
        elif default_store is not None:
            self.register(default_name, default_store, default=True)

    @property
    def default_name(self) -> str:
        """Default storage alias used when ``get()`` is called without a name."""
        return self._default

    def register(
        self,
        name: str,
        store: StorageInput,
        *,
        default: bool = False,
    ) -> None:
        """Register a named ``SyncObjectStore`` backend under ``name``."""
        raw_store: Any = store
        if isinstance(raw_store, SyncObjectStore):
            sync_store = raw_store
        elif isinstance(raw_store, AsyncObjectStore):
            sync_store = raw_store.to_sync()
        elif isinstance(raw_store, _STORAGE_CONFIGS):
            sync_store = SyncObjectStore.from_config(raw_store)
        elif isinstance(raw_store, str):
            sync_store = SyncObjectStore(raw_store)
        else:
            msg = f"Expected SyncObjectStore, AsyncObjectStore, StorageConfig or URI, got {type(raw_store)!r}"
            raise TypeError(msg)

        self._stores[name] = sync_store
        if default or len(self._stores) == 1:
            self._default = name

    def get(self, name: str | None = None) -> SyncObjectStore:
        """Return the ``SyncObjectStore`` registered under ``name`` or raise ``KeyError``."""
        target = self._default if name is None else name
        if target not in self._stores:
            available = ", ".join(sorted(self._stores)) or "<none>"
            msg = f"Unknown storage alias {target!r}; registered aliases: {available}"
            raise KeyError(msg)
        return self._stores[target]

    def names(self) -> tuple[str, ...]:
        """Return all registered storage alias names in insertion order."""
        return tuple(self._stores.keys())

    def close(self) -> None:
        """Close all registered synchronous object stores."""
        for store in self._stores.values():
            store.close()

    async def aclose(self) -> None:
        """Asynchronously close all registered synchronous object stores."""
        self.close()

    def __getitem__(self, name: str) -> SyncObjectStore:
        """Return the ``SyncObjectStore`` registered under ``name``."""
        return self.get(name)

    def __contains__(self, name: object) -> bool:
        """Return ``True`` when ``name`` is a registered storage alias."""
        return isinstance(name, str) and name in self._stores

    def __len__(self) -> int:
        """Return the number of registered storage backends."""
        return len(self._stores)


class AsyncStorageRegistry:
    """Named registry of Vertebra ``AsyncObjectStore`` backends."""

    __slots__ = ("_default", "_stores")

    def __init__(
        self,
        stores: Mapping[str, StorageInput] | StorageInput | None = None,
        *,
        default_store: StorageInput | None = None,
        default_name: str = "default",
    ) -> None:
        self._stores: dict[str, AsyncObjectStore] = {}
        self._default = default_name
        if isinstance(stores, Mapping):
            for alias, store in stores.items():
                self.register(alias, store, default=(alias == default_name))
        elif stores is not None:
            self.register(default_name, stores, default=True)
        elif default_store is not None:
            self.register(default_name, default_store, default=True)

    @property
    def default_name(self) -> str:
        """Default storage alias used when ``get()`` is called without a name."""
        return self._default

    def register(
        self,
        name: str,
        store: StorageInput,
        *,
        default: bool = False,
    ) -> None:
        """Register a named ``AsyncObjectStore`` backend under ``name``."""
        raw_store: Any = store
        if isinstance(raw_store, AsyncObjectStore):
            async_store = raw_store
        elif isinstance(raw_store, SyncObjectStore):
            async_store = raw_store.to_async()
        elif isinstance(raw_store, _STORAGE_CONFIGS):
            async_store = AsyncObjectStore.from_config(raw_store)
        elif isinstance(raw_store, str):
            async_store = AsyncObjectStore(raw_store)
        else:
            msg = f"Expected AsyncObjectStore, SyncObjectStore, StorageConfig or URI, got {type(raw_store)!r}"
            raise TypeError(msg)

        self._stores[name] = async_store
        if default or len(self._stores) == 1:
            self._default = name

    def get(self, name: str | None = None) -> AsyncObjectStore:
        """Return the ``AsyncObjectStore`` registered under ``name`` or raise ``KeyError``."""
        target = self._default if name is None else name
        if target not in self._stores:
            available = ", ".join(sorted(self._stores)) or "<none>"
            msg = f"Unknown storage alias {target!r}; registered aliases: {available}"
            raise KeyError(msg)
        return self._stores[target]

    def names(self) -> tuple[str, ...]:
        """Return all registered storage alias names in insertion order."""
        return tuple(self._stores.keys())

    def close(self) -> None:
        """Close all registered asynchronous object stores."""
        for store in self._stores.values():
            store.close()

    async def aclose(self) -> None:
        """Asynchronously close all registered asynchronous object stores."""
        for store in self._stores.values():
            await store.aclose()

    def __getitem__(self, name: str) -> AsyncObjectStore:
        """Return the ``AsyncObjectStore`` registered under ``name``."""
        return self.get(name)

    def __contains__(self, name: object) -> bool:
        """Return ``True`` when ``name`` is a registered storage alias."""
        return isinstance(name, str) and name in self._stores

    def __len__(self) -> int:
        """Return the number of registered storage backends."""
        return len(self._stores)


class StoragePlugin(InitPlugin):
    """Init plugin registering AsyncStorageRegistry, SyncStorageRegistry, and object store DI providers."""

    __slots__ = ("_async_registry", "_default_name", "_state_key", "_sync_registry")

    def __init__(
        self,
        stores: Mapping[str, StorageInput] | StorageInput | None = None,
        *,
        async_registry: AsyncStorageRegistry | None = None,
        sync_registry: SyncStorageRegistry | None = None,
        default_name: str = "default",
        state_key: str = "storage_registry",
    ) -> None:
        """Initialize the storage plugin with single or multi-alias storage configurations."""
        self._default_name = default_name
        self._state_key = state_key
        self._async_registry = (
            async_registry if async_registry is not None else AsyncStorageRegistry(default_name=default_name)
        )
        self._sync_registry = (
            sync_registry if sync_registry is not None else SyncStorageRegistry(default_name=default_name)
        )
        if async_registry is not None and sync_registry is None:
            for alias in async_registry.names():
                self._sync_registry.register(
                    alias,
                    async_registry.get(alias).to_sync(),
                    default=(alias == async_registry.default_name),
                )
        elif sync_registry is not None and async_registry is None:
            for alias in sync_registry.names():
                self._async_registry.register(
                    alias,
                    sync_registry.get(alias).to_async(),
                    default=(alias == sync_registry.default_name),
                )
        if stores is not None:
            items = stores.items() if isinstance(stores, Mapping) else ((default_name, stores),)
            for alias, item in items:
                is_default = alias == default_name or not isinstance(stores, Mapping)
                if isinstance(item, SyncObjectStore):
                    self._sync_registry.register(alias, item, default=is_default)
                    self._async_registry.register(alias, item.to_async(), default=is_default)
                else:
                    self._async_registry.register(alias, item, default=is_default)
                    self._sync_registry.register(
                        alias,
                        self._async_registry.get(alias).to_sync(),
                        default=is_default,
                    )

    @property
    def async_registry(self) -> AsyncStorageRegistry:
        """Managed asynchronous object store registry."""
        return self._async_registry

    @property
    def sync_registry(self) -> SyncStorageRegistry:
        """Managed synchronous object store registry."""
        return self._sync_registry

    @property
    def names(self) -> tuple[str, ...]:
        """Registered storage alias names in insertion order."""
        return self._async_registry.names()

    def close(self) -> None:
        """Close all object stores managed by this plugin."""
        self._async_registry.close()
        self._sync_registry.close()

    async def aclose(self) -> None:
        """Asynchronously close all object stores managed by this plugin."""
        await self._async_registry.aclose()
        self._sync_registry.close()

    def on_app_init(self, app_config: "AppConfig") -> "AppConfig":
        """Register storage registries and per-alias object store DI providers."""
        app_config.state[self._state_key] = self._async_registry
        app_config.state["sync_storage_registry"] = self._sync_registry
        app_config.state["storage_plugin"] = self

        app_config.dependencies.setdefault(
            AsyncStorageRegistry,
            Provider.value(self._async_registry, key=AsyncStorageRegistry, scope="app"),
        )
        app_config.dependencies.setdefault(
            self._state_key,
            Provider.value(self._async_registry, key=self._state_key, scope="app"),
        )
        app_config.dependencies.setdefault(
            SyncStorageRegistry,
            Provider.value(self._sync_registry, key=SyncStorageRegistry, scope="app"),
        )
        app_config.dependencies.setdefault(
            "sync_storage_registry",
            Provider.value(self._sync_registry, key="sync_storage_registry", scope="app"),
        )

        default_alias = self._async_registry.default_name
        if default_alias in self._async_registry:
            app_config.dependencies.setdefault(
                AsyncObjectStore,
                Provider(
                    self._async_store_provider(self._async_registry, default_alias),
                    key=AsyncObjectStore,
                    scope="app",
                    sync_to_thread=False,
                ),
            )
        if default_alias in self._sync_registry:
            app_config.dependencies.setdefault(
                SyncObjectStore,
                Provider(
                    self._sync_store_provider(self._sync_registry, default_alias),
                    key=SyncObjectStore,
                    scope="app",
                    sync_to_thread=False,
                ),
            )
        for alias in self._async_registry.names():
            async_key = "storage" if alias == default_alias else f"{alias}_storage"
            app_config.dependencies.setdefault(
                async_key,
                Provider(
                    self._async_store_provider(self._async_registry, alias),
                    key=async_key,
                    scope="app",
                    sync_to_thread=False,
                ),
            )
        for alias in self._sync_registry.names():
            sync_key = "sync_storage" if alias == default_alias else f"{alias}_sync_storage"
            app_config.dependencies.setdefault(
                sync_key,
                Provider(
                    self._sync_store_provider(self._sync_registry, alias),
                    key=sync_key,
                    scope="app",
                    sync_to_thread=False,
                ),
            )
        if self.aclose not in app_config.on_shutdown:
            app_config.on_shutdown.append(self.aclose)
        return app_config

    @staticmethod
    def _async_store_provider(registry: AsyncStorageRegistry, alias: str) -> Callable[[], AsyncObjectStore]:
        def provide_async_store() -> AsyncObjectStore:
            return registry.get(alias)

        return provide_async_store

    @staticmethod
    def _sync_store_provider(registry: SyncStorageRegistry, alias: str) -> Callable[[], SyncObjectStore]:
        def provide_sync_store() -> SyncObjectStore:
            return registry.get(alias)

        return provide_sync_store


_STORAGE_CONFIGS = (
    LocalConfig,
    S3Config,
    GCSConfig,
    AzureConfig,
    OCIConfig,
    R2Config,
    HTTPConfig,
    MemoryConfig,
)
