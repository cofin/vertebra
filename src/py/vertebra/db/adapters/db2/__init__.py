"""Pure-Rust-backed IBM Db2 LUW (DRDA) driver, connection pools, and Arrow cursor support."""

from __future__ import annotations

from typing import TYPE_CHECKING

from vertebra.utils.module_loader import lazy_exports

if TYPE_CHECKING:
    from vertebra.db.adapters.db2.config import Db2Config
    from vertebra.db.adapters.db2.core import DB2_DIALECT_TAG, Db2Core
    from vertebra.db.adapters.db2.driver import (
        AsyncDb2Driver,
        AsyncDb2Pool,
        SyncDb2Driver,
        SyncDb2Pool,
    )
    from vertebra.db.arrow import ArrowCursor

__all__ = (
    "DB2_DIALECT_TAG",
    "ArrowCursor",
    "AsyncDb2Driver",
    "AsyncDb2Pool",
    "Db2Config",
    "Db2Core",
    "SyncDb2Driver",
    "SyncDb2Pool",
)

__lazy_modules__ = [
    "vertebra.db.adapters.db2.config",
    "vertebra.db.adapters.db2.core",
    "vertebra.db.adapters.db2.driver",
    "vertebra.db.arrow",
]

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "DB2_DIALECT_TAG": ("vertebra.db.adapters.db2.core", "DB2_DIALECT_TAG"),
    "ArrowCursor": ("vertebra.db.arrow", "ArrowCursor"),
    "AsyncDb2Driver": ("vertebra.db.adapters.db2.driver", "AsyncDb2Driver"),
    "AsyncDb2Pool": ("vertebra.db.adapters.db2.driver", "AsyncDb2Pool"),
    "Db2Config": ("vertebra.db.adapters.db2.config", "Db2Config"),
    "Db2Core": ("vertebra.db.adapters.db2.core", "Db2Core"),
    "SyncDb2Driver": ("vertebra.db.adapters.db2.driver", "SyncDb2Driver"),
    "SyncDb2Pool": ("vertebra.db.adapters.db2.driver", "SyncDb2Pool"),
}

__getattr__, __dir__ = lazy_exports(__name__, __all__, _EXPORT_MAP)
