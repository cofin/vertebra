"""Databricks SQL synchronous and asynchronous SQLSpec data dictionaries over Unity Catalog."""

from collections.abc import Mapping
from typing import Any, ClassVar, Final, cast

from sqlspec.data_dictionary import (
    ColumnMetadata,
    ForeignKeyMetadata,
    IndexMetadata,
    TableMetadata,
    VersionInfo,
)
from sqlspec.data_dictionary.dialects.databricks.config import (
    DATABRICKS_CONFIG,
    parse_databricks_catalog_scope,
    parse_databricks_describe_columns,
    parse_databricks_foreign_keys,
    parse_databricks_show_tables,
    quote_databricks_identifier,
)
from sqlspec.data_dictionary.dialects.databricks.dictionary import (
    DatabricksSyncDataDictionary as _UpstreamDatabricksSyncDataDictionary,
)
from sqlspec.driver import AsyncDataDictionaryBase
from sqlspec.exceptions import NotFoundError, OperationalError, PermissionDeniedError, SQLParsingError

__all__ = (
    "DatabricksAsyncDataDictionary",
    "DatabricksSyncDataDictionary",
)

_FALLBACK_ERROR_MARKERS: Final[tuple[str, ...]] = (
    "system.information_schema",
    "information_schema",
    "table_or_view_not_found",
    "insufficient_permissions",
    "insufficient_privileges",
    "permission_denied",
    "uc_not_enabled",
    "hive_metastore",
)


class DatabricksSyncDataDictionary(_UpstreamDatabricksSyncDataDictionary):
    """Databricks synchronous SQLSpec data dictionary backed by SQLSpec's Unity Catalog dialect."""

    __slots__ = ()

    dialect: ClassVar[str] = "databricks"


class DatabricksAsyncDataDictionary(AsyncDataDictionaryBase):
    """Databricks asynchronous SQLSpec data dictionary over Unity Catalog with SHOW/DESCRIBE fallback."""

    __slots__ = ()

    dialect: ClassVar[str] = "databricks"

    async def get_version(self, driver: Any) -> VersionInfo | None:
        """Read and cache the Databricks Runtime version asynchronously."""
        key = id(driver)
        if key in self._version_fetch_attempted:
            return self._version_cache.get(key)
        value = await driver.select_value_or_none(self.get_query("version", "current"))
        version = self.parse_version_with_pattern(DATABRICKS_CONFIG.version_pattern, str(value)) if value else None
        self.cache_version(key, version)
        return version

    async def get_feature_flag(self, driver: Any, feature: str) -> bool:
        """Resolve static Databricks feature flags locally and probe versions only when gated."""
        static_flag = DATABRICKS_CONFIG.get_feature_flag(feature)
        if static_flag is not None:
            return static_flag
        if DATABRICKS_CONFIG.get_feature_version(feature) is None:
            return False
        return self.resolve_feature_flag(feature, await self.get_version(driver))

    async def get_optimal_type(self, driver: Any, type_category: str) -> str:
        """Choose the Databricks SQL type for a logical type category."""
        _ = driver
        return DATABRICKS_CONFIG.get_optimal_type(type_category)

    def list_available_features(self) -> list[str]:
        """List advertised Databricks feature flag names."""
        return list(DATABRICKS_CONFIG.feature_flags)

    async def get_tables(self, driver: Any, schema: str | None = None) -> list[TableMetadata]:
        """List tables from ``system.information_schema`` with ``SHOW TABLES`` fallback."""
        catalog_name, schema_name, _ = await self._catalog_scope(driver, schema, None, operation="tables")
        if _is_hive_metastore(catalog_name):
            return await self._show_tables(driver, catalog_name=catalog_name, schema_name=schema_name)
        should_fallback = False
        tables: list[TableMetadata] = []
        try:
            tables = cast(
                "list[TableMetadata]",
                await driver.select(
                    self.get_query("tables", "by_schema"),
                    catalog_name=catalog_name,
                    schema_name=schema_name,
                    schema_type=TableMetadata,
                ),
            )
        except Exception as exc:
            if not _should_fallback_to_show(exc):
                raise
            should_fallback = True
        if should_fallback:
            return await self._show_tables(driver, catalog_name=catalog_name, schema_name=schema_name)
        return tables

    async def get_columns(
        self, driver: Any, table: str | None = None, schema: str | None = None
    ) -> list[ColumnMetadata]:
        """List columns from ``system.information_schema`` with ``DESCRIBE TABLE`` fallback."""
        catalog_name, schema_name, table_name = await self._catalog_scope(driver, schema, table, operation="columns")
        if _is_hive_metastore(catalog_name):
            return await self._describe_columns(
                driver, catalog_name=catalog_name, schema_name=schema_name, table_name=table_name
            )
        should_fallback = False
        columns: list[ColumnMetadata] = []
        try:
            if table_name is not None:
                columns = cast(
                    "list[ColumnMetadata]",
                    await driver.select(
                        self.get_query("columns", "by_table"),
                        catalog_name=catalog_name,
                        schema_name=schema_name,
                        table_name=table_name,
                        schema_type=ColumnMetadata,
                    ),
                )
            else:
                columns = cast(
                    "list[ColumnMetadata]",
                    await driver.select(
                        self.get_query("columns", "by_schema"),
                        catalog_name=catalog_name,
                        schema_name=schema_name,
                        schema_type=ColumnMetadata,
                    ),
                )
        except Exception as exc:
            if not _should_fallback_to_show(exc):
                raise
            should_fallback = True
        if should_fallback:
            return await self._describe_columns(
                driver, catalog_name=catalog_name, schema_name=schema_name, table_name=table_name
            )
        return columns

    async def get_indexes(
        self, driver: Any, table: str | None = None, schema: str | None = None
    ) -> list[IndexMetadata]:
        """Return no secondary indexes for Delta Lake tables."""
        _ = driver, table, schema
        return []

    async def get_foreign_keys(
        self, driver: Any, table: str | None = None, schema: str | None = None
    ) -> list[ForeignKeyMetadata]:
        """List Unity Catalog foreign key metadata, returning empty for legacy catalogs."""
        catalog_name, schema_name, table_name = await self._catalog_scope(
            driver, schema, table, operation="foreign_keys"
        )
        if _is_hive_metastore(catalog_name):
            return []
        try:
            if table_name is not None:
                rows = await driver.select(
                    self.get_query("foreign_keys", "by_table"),
                    catalog_name=catalog_name,
                    schema_name=schema_name,
                    table_name=table_name,
                )
            else:
                rows = await driver.select(
                    self.get_query("foreign_keys", "by_schema"),
                    catalog_name=catalog_name,
                    schema_name=schema_name,
                )
        except Exception as exc:
            if not _should_fallback_to_show(exc):
                raise
            return []
        return parse_databricks_foreign_keys(rows)

    async def _catalog_scope(
        self,
        driver: Any,
        schema: str | None,
        table: str | None,
        *,
        operation: str,
    ) -> tuple[str | None, str | None, str | None]:
        """Resolve catalog, schema, and table names, querying current session defaults when omitted."""
        catalog_name, schema_name, table_name = parse_databricks_catalog_scope(schema, table)
        if catalog_name is None or schema_name is None:
            session = await driver.select_one_or_none(self.get_query("schemas", "current"))
            if isinstance(session, Mapping):
                normalized = {str(key).lower(): value for key, value in session.items()}
                if catalog_name is None and normalized.get("catalog_name") is not None:
                    catalog_name = str(normalized["catalog_name"])
                if schema_name is None and normalized.get("schema_name") is not None:
                    schema_name = str(normalized["schema_name"])
        if table_name is None:
            self._log_schema_introspect(driver, schema_name=schema_name, table_name=None, operation=operation)
        else:
            self._log_table_describe(driver, schema_name=schema_name, table_name=table_name, operation=operation)
        return catalog_name, schema_name, table_name

    async def _show_tables(
        self, driver: Any, *, catalog_name: str | None, schema_name: str | None
    ) -> list[TableMetadata]:
        """Fall back to ``SHOW TABLES`` when ``system.information_schema`` is unavailable."""
        scope = _format_schema_scope(catalog_name, schema_name)
        rows = await driver.select(f"SHOW TABLES IN {scope}" if scope is not None else "SHOW TABLES")
        return parse_databricks_show_tables(rows, catalog_name=catalog_name, schema_name=schema_name)

    async def _describe_columns(
        self,
        driver: Any,
        *,
        catalog_name: str | None,
        schema_name: str | None,
        table_name: str | None,
    ) -> list[ColumnMetadata]:
        """Fall back to ``DESCRIBE TABLE`` when ``system.information_schema`` is unavailable."""
        if table_name is not None:
            qualified = _format_qualified_table(catalog_name, schema_name, table_name)
            rows = await driver.select(f"DESCRIBE TABLE {qualified}")
            return parse_databricks_describe_columns(
                rows, catalog_name=catalog_name, schema_name=schema_name, table_name=table_name
            )
        lookup_schema = _format_schema_scope(catalog_name, schema_name)
        discovered_tables = await self.get_tables(driver, schema=lookup_schema)
        columns: list[ColumnMetadata] = []
        for entry in discovered_tables:
            entry_table = str(entry.get("table_name") or "").strip()
            if not entry_table:
                continue
            raw_catalog = entry.get("table_catalog")
            entry_catalog = str(raw_catalog) if raw_catalog is not None else catalog_name
            raw_schema = entry.get("schema_name") or entry.get("table_schema")
            entry_schema = str(raw_schema) if raw_schema is not None else schema_name
            qualified = _format_qualified_table(entry_catalog, entry_schema, entry_table)
            rows = await driver.select(f"DESCRIBE TABLE {qualified}")
            columns.extend(
                parse_databricks_describe_columns(
                    rows, catalog_name=entry_catalog, schema_name=entry_schema, table_name=entry_table
                )
            )
        return columns


def _is_hive_metastore(catalog_name: str | None) -> bool:
    """Return whether `catalog_name` targets the legacy ``hive_metastore`` catalog."""
    return catalog_name is not None and catalog_name.strip().lower() == "hive_metastore"


def _should_fallback_to_show(exc: Exception) -> bool:
    """Return whether `exc` warrants falling back from ``information_schema`` to SHOW/DESCRIBE."""
    if isinstance(exc, (PermissionDeniedError, NotFoundError)):
        return True
    if isinstance(exc, (SQLParsingError, OperationalError)):
        message = str(exc).lower()
        return any(marker in message for marker in _FALLBACK_ERROR_MARKERS)
    return False


def _format_schema_scope(catalog_name: str | None, schema_name: str | None) -> str | None:
    """Format an optional ``catalog.schema`` or ``schema`` scope with backtick quoting."""
    if catalog_name is not None and schema_name is not None:
        return f"{quote_databricks_identifier(catalog_name)}.{quote_databricks_identifier(schema_name)}"
    if schema_name is not None:
        return quote_databricks_identifier(schema_name)
    return None


def _format_qualified_table(catalog_name: str | None, schema_name: str | None, table_name: str) -> str:
    """Format a 1-, 2-, or 3-part backtick-quoted table identifier."""
    if catalog_name is not None and schema_name is not None:
        parts: tuple[str, ...] = (catalog_name, schema_name, table_name)
    elif schema_name is not None:
        parts = (schema_name, table_name)
    else:
        parts = (table_name,)
    return ".".join(quote_databricks_identifier(part) for part in parts)
