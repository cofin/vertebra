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
from vertebra.framework.queues.base import QueueBackendSettings, QueueConfig
from vertebra.typing import ImproperConfigurationError

__all__ = ("MongoDBQueueBackend",)


class MongoDBQueueBackend(_SqlQueueBackendBase[AsyncMongoDBQueueStore, SyncMongoDBQueueStore]):
    """MongoDB task queue backend using atomic findOneAndUpdate over native stores."""

    __slots__ = ("_mongodb_config",)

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
        self._init_base(config)
        self._mongodb_config = mongodb_config

        def _resolve_config() -> MongoDBConfig:
            dsn = (self._mongodb_config.url if self._mongodb_config is not None else self._config.backend_url).strip()
            if (
                not dsn
                or dsn.lower() in ("mongodb://", "mongodb+srv://")
                or (self._mongodb_config is None and not dsn.lower().startswith(("mongodb://", "mongodb+srv://")))
            ):
                msg = "MongoDBQueueBackend requires a configured MongoDB DSN, driver, or store"
                raise ImproperConfigurationError(msg)
            return self._mongodb_config or MongoDBConfig.from_url(dsn)

        self._bind_remote_stores(
            store=store,
            sync_store=sync_store,
            driver=driver,
            sync_driver=sync_driver,
            make_async_store=AsyncMongoDBQueueStore,
            make_sync_store=SyncMongoDBQueueStore,
            native_module="vertebra.db.adapters.mongodb._native",
            extra_package="vertebra-core[mongodb]",
            extra="mongodb",
            resolve_config=_resolve_config,
            async_driver_factory=AsyncMongoDBDriver,
            sync_driver_factory=SyncMongoDBDriver,
        )

    @property
    def mongodb_config(self) -> MongoDBConfig | None:
        """Optional explicit ``MongoDBConfig`` bound to this backend."""
        return self._mongodb_config
