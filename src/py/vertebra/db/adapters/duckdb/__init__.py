"""Native DuckDB 2.0 adapter (`vertebra.db.adapters.duckdb._native`) with bootstrap statements and shared-memory Arrow IPC helpers."""

from typing import TYPE_CHECKING

from vertebra.utils.module_loader import lazy_exports

if TYPE_CHECKING:
    from vertebra.db.adapters.duckdb.config import (
        DuckDBConfig,
        DuckDBSecretConfig,
        duckdb_bootstrap_statements,
    )
    from vertebra.db.adapters.duckdb.core import DUCKDB_DIALECT_TAG, DuckDBCore
    from vertebra.db.adapters.duckdb.driver import AsyncDuckDBDriver, SyncDuckDBDriver
    from vertebra.db.adapters.duckdb.pipeline import (
        AsyncDuckDBPipeline,
        SyncDuckDBPipeline,
    )
    from vertebra.db.adapters.duckdb.queue import (
        AsyncDuckDBQueueStore,
        SyncDuckDBQueueStore,
    )
    from vertebra.db.arrow import (
        ArrowCursor,
        read_arrow_shm,
        write_arrow_shm,
    )

__all__ = (
    "DUCKDB_DIALECT_TAG",
    "ArrowCursor",
    "AsyncDuckDBDriver",
    "AsyncDuckDBPipeline",
    "AsyncDuckDBQueueStore",
    "DuckDBConfig",
    "DuckDBCore",
    "DuckDBSecretConfig",
    "SyncDuckDBDriver",
    "SyncDuckDBPipeline",
    "SyncDuckDBQueueStore",
    "duckdb_bootstrap_statements",
    "read_arrow_shm",
    "write_arrow_shm",
)

__lazy_modules__ = [
    "vertebra.db.adapters.duckdb.config",
    "vertebra.db.adapters.duckdb.core",
    "vertebra.db.adapters.duckdb.driver",
    "vertebra.db.adapters.duckdb.pipeline",
    "vertebra.db.adapters.duckdb.queue",
    "vertebra.db.arrow",
]

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "DUCKDB_DIALECT_TAG": ("vertebra.db.adapters.duckdb.core", "DUCKDB_DIALECT_TAG"),
    "ArrowCursor": ("vertebra.db.arrow", "ArrowCursor"),
    "AsyncDuckDBDriver": ("vertebra.db.adapters.duckdb.driver", "AsyncDuckDBDriver"),
    "AsyncDuckDBPipeline": ("vertebra.db.adapters.duckdb.pipeline", "AsyncDuckDBPipeline"),
    "AsyncDuckDBQueueStore": ("vertebra.db.adapters.duckdb.queue", "AsyncDuckDBQueueStore"),
    "DuckDBConfig": ("vertebra.db.adapters.duckdb.config", "DuckDBConfig"),
    "DuckDBCore": ("vertebra.db.adapters.duckdb.core", "DuckDBCore"),
    "DuckDBSecretConfig": ("vertebra.db.adapters.duckdb.config", "DuckDBSecretConfig"),
    "SyncDuckDBDriver": ("vertebra.db.adapters.duckdb.driver", "SyncDuckDBDriver"),
    "SyncDuckDBPipeline": ("vertebra.db.adapters.duckdb.pipeline", "SyncDuckDBPipeline"),
    "SyncDuckDBQueueStore": ("vertebra.db.adapters.duckdb.queue", "SyncDuckDBQueueStore"),
    "duckdb_bootstrap_statements": ("vertebra.db.adapters.duckdb.config", "duckdb_bootstrap_statements"),
    "read_arrow_shm": ("vertebra.db.arrow", "read_arrow_shm"),
    "write_arrow_shm": ("vertebra.db.arrow", "write_arrow_shm"),
}

__getattr__, __dir__ = lazy_exports(__name__, __all__, _EXPORT_MAP)
