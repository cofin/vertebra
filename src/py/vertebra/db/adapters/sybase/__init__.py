"""Pure-Rust-backed SAP ASE / Sybase (TDS 5.0) driver, placeholder rewriter, and Arrow cursor support."""

from typing import TYPE_CHECKING

from vertebra.utils.module_loader import lazy_exports

if TYPE_CHECKING:
    from vertebra.db.adapters.sybase.config import SybaseConfig
    from vertebra.db.adapters.sybase.core import (
        SYBASE_DIALECT_TAG,
        SybaseCore,
        rewrite_sybase_placeholders,
    )
    from vertebra.db.adapters.sybase.driver import AsyncSybaseDriver, SyncSybaseDriver
    from vertebra.db.adapters.sybase.pipeline import AsyncSybasePipeline, SyncSybasePipeline
    from vertebra.db.arrow import ArrowCursor

__all__ = (
    "SYBASE_DIALECT_TAG",
    "ArrowCursor",
    "AsyncSybaseDriver",
    "AsyncSybasePipeline",
    "SybaseConfig",
    "SybaseCore",
    "SyncSybaseDriver",
    "SyncSybasePipeline",
    "rewrite_sybase_placeholders",
)

__lazy_modules__ = [
    "vertebra.db.adapters.sybase.config",
    "vertebra.db.adapters.sybase.core",
    "vertebra.db.adapters.sybase.driver",
    "vertebra.db.adapters.sybase.pipeline",
    "vertebra.db.arrow",
]

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "SYBASE_DIALECT_TAG": ("vertebra.db.adapters.sybase.core", "SYBASE_DIALECT_TAG"),
    "ArrowCursor": ("vertebra.db.arrow", "ArrowCursor"),
    "AsyncSybaseDriver": ("vertebra.db.adapters.sybase.driver", "AsyncSybaseDriver"),
    "AsyncSybasePipeline": ("vertebra.db.adapters.sybase.pipeline", "AsyncSybasePipeline"),
    "SybaseConfig": ("vertebra.db.adapters.sybase.config", "SybaseConfig"),
    "SybaseCore": ("vertebra.db.adapters.sybase.core", "SybaseCore"),
    "SyncSybaseDriver": ("vertebra.db.adapters.sybase.driver", "SyncSybaseDriver"),
    "SyncSybasePipeline": ("vertebra.db.adapters.sybase.pipeline", "SyncSybasePipeline"),
    "rewrite_sybase_placeholders": ("vertebra.db.adapters.sybase.core", "rewrite_sybase_placeholders"),
}

__getattr__, __dir__ = lazy_exports(__name__, __all__, _EXPORT_MAP)
