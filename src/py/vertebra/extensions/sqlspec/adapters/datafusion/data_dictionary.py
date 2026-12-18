"""Apache DataFusion synchronous and asynchronous SQLSpec data dictionaries."""

import re
from typing import Any, ClassVar, Final, cast

from sqlspec.data_dictionary import (
    ColumnMetadata,
    DialectConfig,
    FeatureFlags,
    ForeignKeyMetadata,
    IndexMetadata,
    TableMetadata,
    VersionInfo,
)
from sqlspec.driver import AsyncDataDictionaryBase, SyncDataDictionaryBase

from vertebra.extensions.sqlspec.adapters.datafusion.core import datafusion_row_value

__all__ = (
    "DATAFUSION_CONFIG",
    "DataFusionAsyncDataDictionary",
    "DataFusionSyncDataDictionary",
)

DATAFUSION_CONFIG: Final[DialectConfig] = DialectConfig(
    name="datafusion",
    feature_versions={},
    feature_flags=cast(
        "FeatureFlags",
        {
            "supports_transactions": False,
            "supports_indexes": False,
            "supports_foreign_keys": False,
            "supports_returning": False,
            "supports_cte": True,
            "supports_window_functions": True,
            "supports_arrow": True,
        },
    ),
    type_mappings={
        "json": "VARCHAR",
        "uuid": "VARCHAR",
        "text": "VARCHAR",
        "boolean": "BOOLEAN",
        "integer": "BIGINT",
        "float": "DOUBLE",
        "timestamp": "TIMESTAMP",
        "blob": "BYTEA",
    },
    version_pattern=re.compile(r"(\d+)\.(\d+)\.(\d+)"),
    default_schema="public",
    parameter_style="numeric",
)

_VERSION_SQL: Final[str] = "SELECT version()"
_TABLES_SQL: Final[str] = (
    "SELECT table_schema, table_name, table_type "
    "FROM information_schema.tables "
    "WHERE table_schema = $1 "
    "ORDER BY table_name"
)
_COLUMNS_FOR_TABLE_SQL: Final[str] = (
    "SELECT table_schema, table_name, column_name, data_type, is_nullable, ordinal_position "
    "FROM information_schema.columns "
    "WHERE table_schema = $1 AND table_name = $2 "
    "ORDER BY ordinal_position"
)
_COLUMNS_FOR_SCHEMA_SQL: Final[str] = (
    "SELECT table_schema, table_name, column_name, data_type, is_nullable, ordinal_position "
    "FROM information_schema.columns "
    "WHERE table_schema = $1 "
    "ORDER BY table_name, ordinal_position"
)


class DataFusionSyncDataDictionary(SyncDataDictionaryBase):
    """Synchronous Apache DataFusion data dictionary backed by `information_schema`."""

    __slots__ = ()

    dialect: ClassVar[str] = "datafusion"

    def get_dialect_config(self) -> DialectConfig:
        """Return the static DataFusion `DialectConfig` without querying upstream registries."""
        return DATAFUSION_CONFIG

    def resolve_ddl_dialect(self, driver: Any) -> str | None:
        """Return `'postgres'` so SQLGlot parses DataFusion DDL accurately."""
        return "postgres"

    def get_version(self, driver: Any) -> VersionInfo | None:
        """Query `SELECT version()` and parse the semantic version tuple."""
        raw = driver.select_value_or_none(_VERSION_SQL)
        return _parse_version(raw)

    def get_tables(self, driver: Any, schema: str | None = None) -> list[TableMetadata]:
        """List registered tables in `schema` (defaulting to `'public'`) from `information_schema.tables`."""
        target_schema = self.resolve_schema(schema) or "public"
        rows = driver.select(_TABLES_SQL, target_schema)
        return [_build_table_metadata(row) for row in rows]

    def get_columns(
        self,
        driver: Any,
        table: str | None = None,
        schema: str | None = None,
    ) -> list[ColumnMetadata]:
        """List columns ordered by zero-based `ordinal_position` with Arrow `data_type` names intact."""
        target_schema = self.resolve_schema(schema) or "public"
        if table is not None:
            rows = driver.select(_COLUMNS_FOR_TABLE_SQL, target_schema, table)
        else:
            rows = driver.select(_COLUMNS_FOR_SCHEMA_SQL, target_schema)
        return [_build_column_metadata(row) for row in rows]

    def get_indexes(
        self,
        driver: Any,
        table: str | None = None,
        schema: str | None = None,
    ) -> list[IndexMetadata]:
        """Return an empty list because DataFusion does not maintain B-tree secondary indexes."""
        return []

    def get_foreign_keys(
        self,
        driver: Any,
        table: str | None = None,
        schema: str | None = None,
    ) -> list[ForeignKeyMetadata]:
        """Return an empty list because DataFusion does not enforce foreign key constraints."""
        return []

    def get_optimal_type(self, driver: Any, type_category: str) -> str:
        """Resolve the preferred DataFusion SQL type for `type_category`."""
        return DATAFUSION_CONFIG.type_mappings.get(type_category.lower(), "VARCHAR")

    def list_available_features(self) -> list[str]:
        """Return the sorted list of DataFusion capability flag names."""
        return sorted(DATAFUSION_CONFIG.feature_flags.keys())

    def get_feature_flag(self, driver: Any, feature: str) -> bool:
        """Return whether DataFusion supports `feature`."""
        return bool(DATAFUSION_CONFIG.feature_flags.get(feature, False))


class DataFusionAsyncDataDictionary(AsyncDataDictionaryBase):
    """Asynchronous Apache DataFusion data dictionary backed by `information_schema`."""

    __slots__ = ()

    dialect: ClassVar[str] = "datafusion"

    def get_dialect_config(self) -> DialectConfig:
        """Return the static DataFusion `DialectConfig` without querying upstream registries."""
        return DATAFUSION_CONFIG

    def resolve_ddl_dialect(self, driver: Any) -> str | None:
        """Return `'postgres'` so SQLGlot parses DataFusion DDL accurately."""
        return "postgres"

    async def get_version(self, driver: Any) -> VersionInfo | None:
        """Query `SELECT version()` asynchronously and parse the semantic version tuple."""
        raw = await driver.select_value_or_none(_VERSION_SQL)
        return _parse_version(raw)

    async def get_tables(self, driver: Any, schema: str | None = None) -> list[TableMetadata]:
        """List registered tables asynchronously from `information_schema.tables`."""
        target_schema = self.resolve_schema(schema) or "public"
        rows = await driver.select(_TABLES_SQL, target_schema)
        return [_build_table_metadata(row) for row in rows]

    async def get_columns(
        self,
        driver: Any,
        table: str | None = None,
        schema: str | None = None,
    ) -> list[ColumnMetadata]:
        """List columns asynchronously ordered by `ordinal_position` with Arrow `data_type` names intact."""
        target_schema = self.resolve_schema(schema) or "public"
        if table is not None:
            rows = await driver.select(_COLUMNS_FOR_TABLE_SQL, target_schema, table)
        else:
            rows = await driver.select(_COLUMNS_FOR_SCHEMA_SQL, target_schema)
        return [_build_column_metadata(row) for row in rows]

    async def get_indexes(
        self,
        driver: Any,
        table: str | None = None,
        schema: str | None = None,
    ) -> list[IndexMetadata]:
        """Return an empty list because DataFusion does not maintain B-tree secondary indexes."""
        return []

    async def get_foreign_keys(
        self,
        driver: Any,
        table: str | None = None,
        schema: str | None = None,
    ) -> list[ForeignKeyMetadata]:
        """Return an empty list because DataFusion does not enforce foreign key constraints."""
        return []

    async def get_optimal_type(self, driver: Any, type_category: str) -> str:
        """Resolve the preferred DataFusion SQL type for `type_category`."""
        return DATAFUSION_CONFIG.type_mappings.get(type_category.lower(), "VARCHAR")

    def list_available_features(self) -> list[str]:
        """Return the sorted list of DataFusion capability flag names."""
        return sorted(DATAFUSION_CONFIG.feature_flags.keys())

    async def get_feature_flag(self, driver: Any, feature: str) -> bool:
        """Return whether DataFusion supports `feature`."""
        return bool(DATAFUSION_CONFIG.feature_flags.get(feature, False))


def _parse_version(raw: Any) -> VersionInfo | None:
    if raw is None:
        return None
    match = DATAFUSION_CONFIG.version_pattern.search(str(raw))
    if match is None:
        return None
    return VersionInfo(int(match.group(1)), int(match.group(2)), int(match.group(3)))


def _build_table_metadata(row: Any) -> TableMetadata:
    schema_name = str(datafusion_row_value(row, "table_schema", 0) or "public")
    table_name = str(datafusion_row_value(row, "table_name", 1) or "")
    table_type = str(datafusion_row_value(row, "table_type", 2) or "BASE TABLE")
    return {
        "schema_name": schema_name,
        "table_schema": schema_name,
        "table_name": table_name,
        "table_type": table_type,
    }


def _build_column_metadata(row: Any) -> ColumnMetadata:
    schema_name = str(datafusion_row_value(row, "table_schema", 0) or "public")
    table_name = str(datafusion_row_value(row, "table_name", 1) or "")
    column_name = str(datafusion_row_value(row, "column_name", 2) or "")
    data_type = str(datafusion_row_value(row, "data_type", 3) or "")
    raw_nullable = datafusion_row_value(row, "is_nullable", 4)
    is_nullable = raw_nullable.upper() == "YES" if isinstance(raw_nullable, str) else bool(raw_nullable)
    raw_pos = datafusion_row_value(row, "ordinal_position", 5)
    ordinal_position = int(raw_pos) if raw_pos is not None else 0
    return {
        "schema_name": schema_name,
        "table_name": table_name,
        "column_name": column_name,
        "data_type": data_type,
        "is_nullable": is_nullable,
        "ordinal_position": ordinal_position,
    }
