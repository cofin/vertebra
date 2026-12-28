"""PostgreSQL queue backend with SKIP LOCKED, zero-poll LISTEN/NOTIFY, and DLQ persistence."""

from vertebra.db.adapters.postgres import AsyncPostgreSQLDriver, SyncPostgreSQLDriver
from vertebra.db.adapters.postgres.config import PostgreSQLConfig
from vertebra.db.adapters.postgres.notify import (
    AsyncPostgresNotificationSource,
    SyncPostgresNotificationSource,
)
from vertebra.db.adapters.postgres.queue import (
    AsyncPostgresQueueStore,
    SyncPostgresQueueStore,
)
from vertebra.framework.queues.backends.sql import (
    _SqlQueueBackendBase,
    unpack_queue_settings,
)
from vertebra.framework.queues.base import QueueBackendSettings, QueueConfig

__all__ = ("PostgreSQLQueueBackend",)


class PostgreSQLQueueBackend(_SqlQueueBackendBase[AsyncPostgresQueueStore, SyncPostgresQueueStore]):
    """PostgreSQL queue backend using FOR UPDATE SKIP LOCKED and LISTEN/NOTIFY over native stores."""

    __slots__ = ("_direct_dsn", "_postgres_config")

    _async_store_label = "AsyncPostgresQueueStore"
    _sync_store_label = "SyncPostgresQueueStore"

    def __init__(
        self,
        config: QueueConfig | QueueBackendSettings | None = None,
        *,
        postgres_config: PostgreSQLConfig | None = None,
        driver: AsyncPostgreSQLDriver | None = None,
        sync_driver: SyncPostgreSQLDriver | None = None,
        store: AsyncPostgresQueueStore | None = None,
        sync_store: SyncPostgresQueueStore | None = None,
    ) -> None:
        """Bind the queue backend to native PostgreSQL queue stores, drivers, or a DSN."""
        store, sync_store, driver, sync_driver = unpack_queue_settings(config, store, sync_store, driver, sync_driver)
        self._init_base(config)
        self._postgres_config = postgres_config
        self._direct_dsn = postgres_config.effective_direct_dsn if postgres_config else self._config.backend_url
        self._bind_remote_backend(
            store=store,
            sync_store=sync_store,
            driver=driver,
            sync_driver=sync_driver,
            make_async_store=lambda drv: AsyncPostgresQueueStore(
                drv, notification_source=AsyncPostgresNotificationSource(drv)
            ),
            make_sync_store=lambda drv: SyncPostgresQueueStore(
                drv, notification_source=SyncPostgresNotificationSource(drv)
            ),
            native_module="vertebra.db.adapters.postgres._native",
            extra_package="vertebra-core[postgres]",
            extra="postgres",
            explicit_config=self._postgres_config,
            raw_dsn=self._direct_dsn,
            empty_schemes=("postgres://", "postgresql://"),
            config_factory=lambda dsn: PostgreSQLConfig(dsn=dsn),
            error_message="PostgreSQLQueueBackend requires a configured PostgreSQL DSN, driver, or store",
            async_driver_factory=AsyncPostgreSQLDriver,
            sync_driver_factory=SyncPostgreSQLDriver,
            strip_dsn=False,
            require_scheme_prefix=False,
        )

    @property
    def direct_dsn(self) -> str:
        """Direct primary PostgreSQL connection DSN used for LISTEN/NOTIFY."""
        return self._direct_dsn
