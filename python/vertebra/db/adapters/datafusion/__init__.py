"""Embedded Apache DataFusion analytics federation adapter."""

from typing import TYPE_CHECKING

from vertebra.utils.module_loader import lazy_exports

if TYPE_CHECKING:
    from vertebra.db.adapters.datafusion.config import (
        DataFusionConfig,
        DataFusionMode,
        TableFormat,
        TableRegistration,
    )
    from vertebra.db.adapters.datafusion.core import DataFusionCore
    from vertebra.db.adapters.datafusion.driver import (
        ARROW_STREAM_MEDIA_TYPE,
        DataFusionEngine,
    )
    from vertebra.db.adapters.datafusion.providers import (
        RELATIONAL_DIALECT_SPECS,
        LakeTableDataset,
        RelationalDialectSpec,
        RelationalPredicateTranslator,
        RelationalTableDataset,
        TranslatedFilter,
    )

__all__ = (
    "ARROW_STREAM_MEDIA_TYPE",
    "RELATIONAL_DIALECT_SPECS",
    "DataFusionConfig",
    "DataFusionCore",
    "DataFusionEngine",
    "DataFusionMode",
    "LakeTableDataset",
    "RelationalDialectSpec",
    "RelationalPredicateTranslator",
    "RelationalTableDataset",
    "TableFormat",
    "TableRegistration",
    "TranslatedFilter",
)

__lazy_modules__ = [
    "vertebra.db.adapters.datafusion.config",
    "vertebra.db.adapters.datafusion.core",
    "vertebra.db.adapters.datafusion.driver",
    "vertebra.db.adapters.datafusion.providers",
]

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "ARROW_STREAM_MEDIA_TYPE": ("vertebra.db.adapters.datafusion.driver", "ARROW_STREAM_MEDIA_TYPE"),
    "DataFusionConfig": ("vertebra.db.adapters.datafusion.config", "DataFusionConfig"),
    "DataFusionCore": ("vertebra.db.adapters.datafusion.core", "DataFusionCore"),
    "DataFusionEngine": ("vertebra.db.adapters.datafusion.driver", "DataFusionEngine"),
    "DataFusionMode": ("vertebra.db.adapters.datafusion.config", "DataFusionMode"),
    "LakeTableDataset": ("vertebra.db.adapters.datafusion.providers", "LakeTableDataset"),
    "RELATIONAL_DIALECT_SPECS": ("vertebra.db.adapters.datafusion.providers", "RELATIONAL_DIALECT_SPECS"),
    "RelationalDialectSpec": ("vertebra.db.adapters.datafusion.providers", "RelationalDialectSpec"),
    "RelationalPredicateTranslator": ("vertebra.db.adapters.datafusion.providers", "RelationalPredicateTranslator"),
    "RelationalTableDataset": ("vertebra.db.adapters.datafusion.providers", "RelationalTableDataset"),
    "TableFormat": ("vertebra.db.adapters.datafusion.config", "TableFormat"),
    "TableRegistration": ("vertebra.db.adapters.datafusion.config", "TableRegistration"),
    "TranslatedFilter": ("vertebra.db.adapters.datafusion.providers", "TranslatedFilter"),
}

__getattr__, __dir__ = lazy_exports(__name__, __all__, _EXPORT_MAP)
