"""Pure-Rust-backed IBM Db2 LUW (DRDA) driver, connection pools, and Arrow cursor support."""

from typing import TYPE_CHECKING

from vertebra.utils.module_loader import lazy_exports

if TYPE_CHECKING:
    from vertebra.db.adapters.db2.config import DB2Config
    from vertebra.db.adapters.db2.core import DB2_DIALECT_TAG, DB2Core
    from vertebra.db.adapters.db2.driver import (
        AsyncDB2Driver,
        AsyncDB2Pool,
        SyncDB2Driver,
        SyncDB2Pool,
    )
    from vertebra.db.adapters.db2.pipeline import AsyncDB2Pipeline, SyncDB2Pipeline
    from vertebra.db.arrow import ArrowCursor

__all__ = (
    "DB2_DIALECT_TAG",
    "ArrowCursor",
    "AsyncDB2Driver",
    "AsyncDB2Pipeline",
    "AsyncDB2Pool",
    "DB2Config",
    "DB2Core",
    "SyncDB2Driver",
    "SyncDB2Pipeline",
    "SyncDB2Pool",
)

__lazy_modules__ = [
    "vertebra.db.adapters.db2.config",
    "vertebra.db.adapters.db2.core",
    "vertebra.db.adapters.db2.driver",
    "vertebra.db.adapters.db2.pipeline",
    "vertebra.db.arrow",
]

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "DB2_DIALECT_TAG": ("vertebra.db.adapters.db2.core", "DB2_DIALECT_TAG"),
    "ArrowCursor": ("vertebra.db.arrow", "ArrowCursor"),
    "AsyncDB2Driver": ("vertebra.db.adapters.db2.driver", "AsyncDB2Driver"),
    "AsyncDB2Pipeline": ("vertebra.db.adapters.db2.pipeline", "AsyncDB2Pipeline"),
    "AsyncDB2Pool": ("vertebra.db.adapters.db2.driver", "AsyncDB2Pool"),
    "DB2Config": ("vertebra.db.adapters.db2.config", "DB2Config"),
    "DB2Core": ("vertebra.db.adapters.db2.core", "DB2Core"),
    "SyncDB2Driver": ("vertebra.db.adapters.db2.driver", "SyncDB2Driver"),
    "SyncDB2Pipeline": ("vertebra.db.adapters.db2.pipeline", "SyncDB2Pipeline"),
    "SyncDB2Pool": ("vertebra.db.adapters.db2.driver", "SyncDB2Pool"),
}

__getattr__, __dir__ = lazy_exports(__name__, __all__, _EXPORT_MAP)
