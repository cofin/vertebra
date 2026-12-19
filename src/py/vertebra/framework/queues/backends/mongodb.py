"""MongoDB task queue backend over SyncMongoDBQueueStore and AsyncMongoDBQueueStore."""

from vertebra.db.adapters.mongodb import AsyncMongoDBDriver, SyncMongoDBDriver
from vertebra.db.adapters.mongodb.config import MongoDBConfig
from vertebra.db.adapters.mongodb.queue import (
    AsyncMongoDBQueueStore,
    SyncMongoDBQueueStore,
)
from vertebra.framework.queues.backends.sql import (
    _SqlQueueBackendBase,
    unpack_queue_settings,
)
from vertebra.framework.queues.base import (
    QueueBackendSettings,
    QueueConfig,
    make_claim_id,
)
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import ensure_module

__all__ = ("MongoDBQueueBackend",)


class MongoDBQueueBackend(_SqlQueueBackendBase):
    """MongoDB task queue backend using atomic findOneAndUpdate over native stores."""

    __slots__ = (
        "_claim_id",
        "_config",
        "_mongodb_config",
        "_owned_driver",
        "_owned_sync_driver",
        "_store",
        "_sync_store",
    )

    _async_store_label = "AsyncMongoDBQueueStore"
    _sync_store_label = "SyncMongoDBQueueStore"

    def __init__(
        self,
        config: QueueConfig | QueueBackendSettings | None = None,
        *,
        mongodb_config: MongoDBConfig | None = None,
        driver: AsyncMongoDBDriver | None = None,
        sync_driver: SyncMongoDBDriver | None = None,
        store: AsyncMongoDBQueueStore | None = None,
        sync_store: SyncMongoDBQueueStore | None = None,
    ) -> None:
        """Bind the queue backend to native MongoDB queue stores, drivers, or a DSN."""
        store, sync_store, driver, sync_driver = unpack_queue_settings(config, store, sync_store, driver, sync_driver)
        self._config = config or QueueConfig()
        self._claim_id = make_claim_id(self._config.consumer_name)
        self._mongodb_config = mongodb_config
        self._owned_driver: AsyncMongoDBDriver | None = None
        self._owned_sync_driver: SyncMongoDBDriver | None = None
        if store is not None or sync_store is not None:
            self._store: AsyncMongoDBQueueStore | None = store
            self._sync_store: SyncMongoDBQueueStore | None = sync_store
        elif driver is not None or sync_driver is not None:
            self._store = AsyncMongoDBQueueStore(driver) if driver is not None else None
            self._sync_store = SyncMongoDBQueueStore(sync_driver) if sync_driver is not None else None
        else:
            ensure_module("vertebra.db.adapters.mongodb._native", package="vertebra-core[mongodb]", extra="mongodb")
            dsn = (self._mongodb_config.url if self._mongodb_config is not None else self._config.backend_url).strip()
            if (
                not dsn
                or dsn.lower() in ("mongodb://", "mongodb+srv://")
                or (self._mongodb_config is None and not dsn.lower().startswith(("mongodb://", "mongodb+srv://")))
            ):
                msg = "MongoDBQueueBackend requires a configured MongoDB DSN, driver, or store"
                raise ImproperConfigurationError(msg)
            resolved_cfg = self._mongodb_config or MongoDBConfig.from_url(dsn)
            async_drv = AsyncMongoDBDriver(resolved_cfg)
            sync_drv = SyncMongoDBDriver(resolved_cfg)
            self._owned_driver = async_drv
            self._owned_sync_driver = sync_drv
            self._store = AsyncMongoDBQueueStore(async_drv)
            self._sync_store = SyncMongoDBQueueStore(sync_drv)

    @property
    def mongodb_config(self) -> MongoDBConfig | None:
        """Optional explicit ``MongoDBConfig`` bound to this backend."""
        return self._mongodb_config

    @property
    def store(self) -> AsyncMongoDBQueueStore | None:
        """Active asynchronous native MongoDB queue store, or ``None`` if unset."""
        return self._store

    @property
    def sync_store(self) -> SyncMongoDBQueueStore | None:
        """Active synchronous native MongoDB queue store, or ``None`` if unset."""
        return self._sync_store

    async def close(self) -> None:
        """Close MongoDB drivers owned by this backend, leaving caller-owned resources open."""
        owned = self._owned_driver
        owned_sync = self._owned_sync_driver
        self._owned_driver = None
        self._owned_sync_driver = None
        if owned is not None:
            await owned.close()
        if owned_sync is not None:
            owned_sync.close()
