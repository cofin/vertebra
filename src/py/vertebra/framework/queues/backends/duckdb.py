"""DuckDB task queue backend backed by native SQL queue stores with lazy schema initialization."""

import os
from typing import Any, Final, Self

from vertebra.db.adapters.duckdb import AsyncDuckDBDriver, SyncDuckDBDriver
from vertebra.db.adapters.duckdb.config import DuckDBConfig
from vertebra.db.adapters.duckdb.queue import (
    AsyncDuckDBQueueStore,
    SyncDuckDBQueueStore,
)
from vertebra.framework.queues.backends.sql import (
    _SqlQueueBackendBase,
    unpack_queue_settings,
)
from vertebra.framework.queues.base import QueueBackendSettings, QueueConfig
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import ensure_module

__all__ = (
    "DUCKDB_QUEUE_DDL",
    "DuckDBQueueBackend",
)

DUCKDB_QUEUE_DDL: Final[str] = """
CREATE TABLE IF NOT EXISTS vertebra_queue_jobs (
    job_id VARCHAR PRIMARY KEY,
    queue VARCHAR NOT NULL,
    task_name VARCHAR NOT NULL,
    payload BLOB NOT NULL,
    attempt INTEGER NOT NULL DEFAULT 1,
    max_attempts INTEGER NOT NULL DEFAULT 3,
    status VARCHAR NOT NULL DEFAULT 'ready',
    scheduled_at_ms BIGINT,
    lease_until_ms BIGINT NOT NULL DEFAULT 0,
    worker_id VARCHAR,
    headers VARCHAR,
    metadata VARCHAR,
    cancel_requested BOOLEAN NOT NULL DEFAULT FALSE,
    last_error VARCHAR,
    priority INTEGER NOT NULL DEFAULT 0,
    expires_at_ms BIGINT,
    completed_at_ms BIGINT,
    heartbeat_at_ms BIGINT,
    result BLOB,
    error VARCHAR,
    created_at_ms BIGINT NOT NULL,
    updated_at_ms BIGINT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_vertebra_queue_jobs_claim ON vertebra_queue_jobs (queue, status, scheduled_at_ms, lease_until_ms);
CREATE INDEX IF NOT EXISTS idx_vertebra_queue_jobs_stale ON vertebra_queue_jobs (status, lease_until_ms);
CREATE INDEX IF NOT EXISTS idx_vertebra_queue_jobs_expires ON vertebra_queue_jobs (status, expires_at_ms);
CREATE INDEX IF NOT EXISTS idx_vertebra_queue_jobs_terminal ON vertebra_queue_jobs (status, completed_at_ms);

CREATE TABLE IF NOT EXISTS vertebra_queue_leases (
    lease_key VARCHAR PRIMARY KEY,
    owner_id VARCHAR NOT NULL,
    expires_at_ms BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS vertebra_queue_unique_keys (
    unique_key VARCHAR PRIMARY KEY,
    expires_at_ms BIGINT,
    job_id VARCHAR,
    task_name VARCHAR,
    created_at_ms BIGINT
);
"""


class DuckDBQueueBackend(_SqlQueueBackendBase[AsyncDuckDBQueueStore, SyncDuckDBQueueStore]):
    """DuckDB task queue backend over ``SyncDuckDBQueueStore`` and ``AsyncDuckDBQueueStore``."""

    __slots__ = ("_dsn", "_duckdb_config", "_owned_sync_driver")

    _async_store_label = "AsyncDuckDBQueueStore"
    _sync_store_label = "SyncDuckDBQueueStore"
    _default_nack_delay_seconds = 0.0
    _pass_now_ms_to_promote = True

    def __init__(
        self,
        config: QueueConfig | QueueBackendSettings | DuckDBConfig | str | os.PathLike[str] | None = None,
        *,
        dsn: str | os.PathLike[str] | None = None,
        duckdb_config: DuckDBConfig | None = None,
        driver: AsyncDuckDBDriver | SyncDuckDBDriver | None = None,
        sync_driver: SyncDuckDBDriver | None = None,
        store: AsyncDuckDBQueueStore | SyncDuckDBQueueStore | None = None,
        sync_store: SyncDuckDBQueueStore | None = None,
        auto_create_schema: bool = True,
    ) -> None:
        """Bind the DuckDB queue backend to a DSN, DuckDBConfig, driver, or pre-built queue store."""
        queue_cfg, resolved_duckdb_cfg, resolved_dsn = self._normalize_embedded_init_config(
            config, dsn, duckdb_config, DuckDBConfig, lambda cfg: f"duckdb:///{cfg.resolved_path()}"
        )
        unpacked_store, unpacked_sync_store, unpacked_driver, unpacked_sync_driver = unpack_queue_settings(
            queue_cfg, store, sync_store, driver, sync_driver
        )
        self._init_base(
            queue_cfg,
            default_backend_url=resolved_dsn or "duckdb:///:memory:",
            auto_create_schema=auto_create_schema,
        )
        self._dsn: str | None = resolved_dsn
        self._duckdb_config: DuckDBConfig | None = resolved_duckdb_cfg
        self._owned_sync_driver: SyncDuckDBDriver | None = None

        if unpacked_store is not None or unpacked_sync_store is not None:
            self._bind_stores(unpacked_store, unpacked_sync_store)
        elif unpacked_driver is not None or unpacked_sync_driver is not None:
            self._bind_drivers(unpacked_driver, unpacked_sync_driver)
        else:
            ensure_module("vertebra.db.adapters.duckdb._native", package="vertebra-core[duckdb]", extra="duckdb")
            effective_dsn = resolved_dsn
            if effective_dsn is None and resolved_duckdb_cfg is None:
                raw_url = self._config.backend_url
                if raw_url and raw_url != "memory://":
                    effective_dsn = raw_url
            final_duckdb_cfg = resolved_duckdb_cfg or _resolve_duckdb_config(effective_dsn)
            self._duckdb_config = final_duckdb_cfg
            self._dsn = effective_dsn or f"duckdb:///{final_duckdb_cfg.resolved_path()}"
            async_drv = AsyncDuckDBDriver(final_duckdb_cfg)
            self._store = AsyncDuckDBQueueStore(async_drv)
            self._owns_store = True

            def _make_sync_store() -> SyncDuckDBQueueStore:
                sync_drv = SyncDuckDBDriver(final_duckdb_cfg, _client=async_drv._require_client().to_sync())
                self._owned_sync_driver = sync_drv
                return SyncDuckDBQueueStore(sync_drv)

            self._sync_store_factory = _make_sync_store

    @classmethod
    def from_settings(
        cls,
        settings: QueueConfig | QueueBackendSettings,
        *,
        duckdb_config: DuckDBConfig | None = None,
        auto_create_schema: bool = True,
    ) -> Self:
        """Construct a ``DuckDBQueueBackend`` from ``QueueConfig`` or ``QueueBackendSettings``."""
        return cls(settings, duckdb_config=duckdb_config, auto_create_schema=auto_create_schema)

    @property
    def dsn(self) -> str | None:
        """Resolved DuckDB DSN or path string bound to this backend."""
        return self._dsn

    @property
    def duckdb_config(self) -> DuckDBConfig | None:
        """Resolved ``DuckDBConfig`` when constructed from config, DSN, or driver."""
        return self._duckdb_config

    def _close_owned_sync_store(self) -> None:
        owned_sync = self._owned_sync_driver
        self._owned_sync_driver = None
        if owned_sync is not None:
            owned_sync._closed = True
            owned_sync._bind_client(None)

    def _bind_stores(self, store: Any, sync_store: Any) -> None:
        if isinstance(store, SyncDuckDBQueueStore):
            self._sync_store = store
            client = getattr(store._driver, "_client", None)
            if client is not None and hasattr(client, "to_async"):
                async_drv = AsyncDuckDBDriver(store._driver.config, _client=client.to_async())
                self._store = AsyncDuckDBQueueStore(
                    async_drv,
                    table_name=store.table_name,
                    lease_table_name=store.lease_table_name,
                    unique_keys_table_name=store.unique_keys_table_name,
                )
            self._duckdb_config = store._driver.config
            return
        self._store = store
        if sync_store is not None:
            self._sync_store = sync_store
        elif isinstance(store, AsyncDuckDBQueueStore):
            client = getattr(store._driver, "_client", None)
            if client is not None and hasattr(client, "to_sync"):
                sync_drv = SyncDuckDBDriver(store._driver.config, _client=client.to_sync())
                self._sync_store = SyncDuckDBQueueStore(
                    sync_drv,
                    table_name=store.table_name,
                    lease_table_name=store.lease_table_name,
                    unique_keys_table_name=store.unique_keys_table_name,
                )
            self._duckdb_config = store._driver.config

    def _bind_drivers(self, driver: Any, sync_driver: Any) -> None:
        if isinstance(driver, SyncDuckDBDriver):
            self._sync_store = SyncDuckDBQueueStore(driver)
            client = getattr(driver, "_client", None)
            if client is not None and hasattr(client, "to_async"):
                async_drv = AsyncDuckDBDriver(driver.config, _client=client.to_async())
                self._store = AsyncDuckDBQueueStore(async_drv)
            self._duckdb_config = driver.config
            return
        if driver is not None:
            self._store = AsyncDuckDBQueueStore(driver)
            self._duckdb_config = getattr(driver, "config", self._duckdb_config)
            if sync_driver is not None:
                self._sync_store = SyncDuckDBQueueStore(sync_driver)
            else:
                client = getattr(driver, "_client", None)
                if client is not None and hasattr(client, "to_sync"):
                    sync_drv = SyncDuckDBDriver(driver.config, _client=client.to_sync())
                    self._sync_store = SyncDuckDBQueueStore(sync_drv)
            return
        if sync_driver is not None:
            self._sync_store = SyncDuckDBQueueStore(sync_driver)
            self._duckdb_config = getattr(sync_driver, "config", self._duckdb_config)
            client = getattr(sync_driver, "_client", None)
            if client is not None and hasattr(client, "to_async"):
                async_drv = AsyncDuckDBDriver(sync_driver.config, _client=client.to_async())
                self._store = AsyncDuckDBQueueStore(async_drv)


def _resolve_duckdb_config(dsn: str | None) -> DuckDBConfig:
    """Resolve a DuckDB DSN URI, filesystem path, or None into a ``DuckDBConfig``."""
    if dsn is None:
        return DuckDBConfig(path=":memory:", database=":memory:")
    trimmed = dsn.strip()
    if trimmed in ("", ":memory:", "duckdb://", "duckdb:///", "duckdb:///:memory:"):
        return DuckDBConfig(path=":memory:", database=":memory:")
    if trimmed.startswith("duckdb:"):
        return DuckDBConfig.from_url(trimmed)
    if "://" in trimmed:
        msg = "DuckDBQueueBackend requires a configured DuckDB DSN, driver, or store"
        raise ImproperConfigurationError(msg)
    return DuckDBConfig(path=trimmed, database=trimmed)
