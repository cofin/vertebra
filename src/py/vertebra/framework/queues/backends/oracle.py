"""Oracle Database task queue backend using FOR UPDATE SKIP LOCKED and DLQ persistence."""

from vertebra.db.adapters.oracle import AsyncOracleDriver, SyncOracleDriver
from vertebra.db.adapters.oracle.config import OracleConfig
from vertebra.db.adapters.oracle.notify import (
    AsyncOracleNotificationSource,
    SyncOracleNotificationSource,
)
from vertebra.db.adapters.oracle.queue import (
    AsyncOracleQueueStore,
    SyncOracleQueueStore,
)
from vertebra.framework.queues.backends.sql import (
    _SqlQueueBackendBase,
    unpack_queue_settings,
)
from vertebra.framework.queues.base import QueueBackendSettings, QueueConfig

__all__ = ("OracleQueueBackend",)


class OracleQueueBackend(_SqlQueueBackendBase[AsyncOracleQueueStore, SyncOracleQueueStore]):
    """Oracle Database queue backend using FOR UPDATE SKIP LOCKED over native stores."""

    __slots__ = ("_oracle_config",)

    _async_store_label = "AsyncOracleQueueStore"
    _sync_store_label = "SyncOracleQueueStore"

    def __init__(
        self,
        config: QueueConfig | QueueBackendSettings | None = None,
        *,
        oracle_config: OracleConfig | None = None,
        driver: AsyncOracleDriver | None = None,
        sync_driver: SyncOracleDriver | None = None,
        store: AsyncOracleQueueStore | None = None,
        sync_store: SyncOracleQueueStore | None = None,
    ) -> None:
        """Bind the queue backend to native Oracle queue stores, drivers, or a DSN."""
        store, sync_store, driver, sync_driver = unpack_queue_settings(config, store, sync_store, driver, sync_driver)
        self._init_base(config)
        self._oracle_config = oracle_config
        self._bind_remote_backend(
            store=store,
            sync_store=sync_store,
            driver=driver,
            sync_driver=sync_driver,
            make_async_store=lambda drv: AsyncOracleQueueStore(
                drv, notification_source=AsyncOracleNotificationSource(drv)
            ),
            make_sync_store=lambda drv: SyncOracleQueueStore(
                drv, notification_source=SyncOracleNotificationSource(drv)
            ),
            native_module="vertebra.db.adapters.oracle._native",
            extra_package="vertebra-core[oracle]",
            extra="oracle",
            explicit_config=self._oracle_config,
            raw_dsn=self._config.backend_url,
            empty_schemes=("oracle://",),
            config_factory=lambda dsn: OracleConfig(dsn=dsn),
            error_message="OracleQueueBackend requires a configured Oracle DSN, driver, or store",
            async_driver_factory=AsyncOracleDriver,
            sync_driver_factory=SyncOracleDriver,
            strip_dsn=False,
            require_scheme_prefix=False,
        )
