"""Framework-neutral synchronous and asynchronous object storage registries."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING

from vertebra.framework._plugins import InitPlugin
from vertebra.framework.di import Provider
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
    from vertebra.framework._config import AppConfig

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
        """Return the default registered storage alias."""
        return self._default

    def register(
        self,
        name: str,
        store: StorageInput,
        *,
        default: bool = False,
    ) -> None:
        """Register a named ``SyncObjectStore`` backend under ``name``."""
        if isinstance(store, SyncObjectStore):
            sync_store = store
        elif isinstance(store, AsyncObjectStore):
            sync_store = store.to_sync()
        elif isinstance(store, _STORAGE_CONFIGS):
            sync_store = SyncObjectStore.from_config(store)
        elif isinstance(store, str):
            sync_store = SyncObjectStore(store)
        else:
            msg = f"Expected SyncObjectStore, AsyncObjectStore, StorageConfig or URI, got {type(store)!r}"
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
        """Return the default registered storage alias."""
        return self._default

    def register(
        self,
        name: str,
        store: StorageInput,
        *,
        default: bool = False,
    ) -> None:
        """Register a named ``AsyncObjectStore`` backend under ``name``."""
        if isinstance(store, AsyncObjectStore):
            async_store = store
        elif isinstance(store, SyncObjectStore):
            async_store = store.to_async()
        elif isinstance(store, _STORAGE_CONFIGS):
            async_store = AsyncObjectStore.from_config(store)
        elif isinstance(store, str):
            async_store = AsyncObjectStore(store)
        else:
            msg = f"Expected AsyncObjectStore, SyncObjectStore, StorageConfig or URI, got {type(store)!r}"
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
            async_registry if async_registry is not None else AsyncStorageRegistry(stores, default_name=default_name)
        )
        self._sync_registry = (
            sync_registry if sync_registry is not None else SyncStorageRegistry(stores, default_name=default_name)
        )
        if stores is not None and async_registry is not None:
            if isinstance(stores, Mapping):
                for alias, item in stores.items():
                    self._async_registry.register(alias, item, default=(alias == default_name))
            else:
                self._async_registry.register(default_name, stores, default=True)
        if stores is not None and sync_registry is not None:
            if isinstance(stores, Mapping):
                for alias, item in stores.items():
                    self._sync_registry.register(alias, item, default=(alias == default_name))
            else:
                self._sync_registry.register(default_name, stores, default=True)

    @property
    def async_registry(self) -> AsyncStorageRegistry:
        """Return the managed AsyncStorageRegistry."""
        return self._async_registry

    @property
    def sync_registry(self) -> SyncStorageRegistry:
        """Return the managed SyncStorageRegistry."""
        return self._sync_registry

    @property
    def names(self) -> tuple[str, ...]:
        """Return all registered storage alias names."""
        return self._async_registry.names()

    def on_app_init(self, app_config: AppConfig) -> AppConfig:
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

        if len(self._async_registry) > 0:
            default_alias = self._async_registry.default_name
            if default_alias in self._async_registry:
                default_async = self._async_registry.get(default_alias)
                app_config.dependencies.setdefault(
                    AsyncObjectStore,
                    Provider.value(default_async, key=AsyncObjectStore, scope="app"),
                )
                app_config.dependencies.setdefault(
                    "storage",
                    Provider.value(default_async, key="storage", scope="app"),
                )
            if default_alias in self._sync_registry:
                default_sync = self._sync_registry.get(default_alias)
                app_config.dependencies.setdefault(
                    SyncObjectStore,
                    Provider.value(default_sync, key=SyncObjectStore, scope="app"),
                )
                app_config.dependencies.setdefault(
                    "sync_storage",
                    Provider.value(default_sync, key="sync_storage", scope="app"),
                )

        for alias in self._async_registry.names():
            async_key = "storage" if alias == "default" else f"{alias}_store"
            app_config.dependencies.setdefault(
                async_key,
                Provider(_make_async_store_provider(self._async_registry, alias), key=async_key, scope="app"),
            )
        for alias in self._sync_registry.names():
            sync_key = "sync_storage" if alias == "default" else f"{alias}_sync_store"
            app_config.dependencies.setdefault(
                sync_key,
                Provider(_make_sync_store_provider(self._sync_registry, alias), key=sync_key, scope="app"),
            )
        return app_config


def _make_async_store_provider(registry: AsyncStorageRegistry, alias: str) -> Callable[[], AsyncObjectStore]:
    def provide_async_store() -> AsyncObjectStore:
        return registry.get(alias)

    return provide_async_store


def _make_sync_store_provider(registry: SyncStorageRegistry, alias: str) -> Callable[[], SyncObjectStore]:
    def provide_sync_store() -> SyncObjectStore:
        return registry.get(alias)

    return provide_sync_store
