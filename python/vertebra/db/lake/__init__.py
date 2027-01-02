"""Pure-Rust Apache Iceberg and DuckLake lakehouse engine for Vertebra."""

from typing import TYPE_CHECKING

from vertebra.utils.module_loader import lazy_exports

if TYPE_CHECKING:
    from vertebra.db.lake.catalog import (
        AsyncLakeCatalog,
        AsyncLakeTable,
        LakeScanHandle,
        ProjectionResult,
        SyncLakeCatalog,
        SyncLakeTable,
        TableSnapshot,
        project_ducklake_to_iceberg,
        project_iceberg_to_ducklake,
    )
    from vertebra.db.lake.config import (
        DuckLakeCatalogConfig,
        IcebergCatalogConfig,
        LakeScanOptions,
        LakeWriteOptions,
    )

__all__ = (
    "AsyncLakeCatalog",
    "AsyncLakeTable",
    "DuckLakeCatalogConfig",
    "IcebergCatalogConfig",
    "LakeScanHandle",
    "LakeScanOptions",
    "LakeWriteOptions",
    "ProjectionResult",
    "SyncLakeCatalog",
    "SyncLakeTable",
    "TableSnapshot",
    "project_ducklake_to_iceberg",
    "project_iceberg_to_ducklake",
)

__lazy_modules__ = [
    "vertebra.db.lake.catalog",
    "vertebra.db.lake.config",
]

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "AsyncLakeCatalog": ("vertebra.db.lake.catalog", "AsyncLakeCatalog"),
    "AsyncLakeTable": ("vertebra.db.lake.catalog", "AsyncLakeTable"),
    "DuckLakeCatalogConfig": ("vertebra.db.lake.config", "DuckLakeCatalogConfig"),
    "IcebergCatalogConfig": ("vertebra.db.lake.config", "IcebergCatalogConfig"),
    "LakeScanHandle": ("vertebra.db.lake.catalog", "LakeScanHandle"),
    "LakeScanOptions": ("vertebra.db.lake.config", "LakeScanOptions"),
    "LakeWriteOptions": ("vertebra.db.lake.config", "LakeWriteOptions"),
    "ProjectionResult": ("vertebra.db.lake.catalog", "ProjectionResult"),
    "SyncLakeCatalog": ("vertebra.db.lake.catalog", "SyncLakeCatalog"),
    "SyncLakeTable": ("vertebra.db.lake.catalog", "SyncLakeTable"),
    "TableSnapshot": ("vertebra.db.lake.catalog", "TableSnapshot"),
    "project_ducklake_to_iceberg": ("vertebra.db.lake.catalog", "project_ducklake_to_iceberg"),
    "project_iceberg_to_ducklake": ("vertebra.db.lake.catalog", "project_iceberg_to_ducklake"),
}

__getattr__, __dir__ = lazy_exports(__name__, __all__, _EXPORT_MAP)
