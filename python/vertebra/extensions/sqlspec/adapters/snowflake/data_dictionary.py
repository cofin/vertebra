"""Snowflake SQL synchronous and asynchronous SQLSpec data dictionaries."""

from collections.abc import Mapping, Sequence
from typing import Any, ClassVar, Final, NamedTuple, cast

from sqlspec.data_dictionary import (
    ColumnMetadata,
    ForeignKeyMetadata,
    IndexMetadata,
    MetadataCapability,
    MetadataCapabilityProfile,
    MetadataFidelity,
    MetadataSource,
    MetadataSupport,
    TableMetadata,
    VersionInfo,
)
from sqlspec.data_dictionary.dialects.snowflake.config import (
    SNOWFLAKE_CONFIG,
    format_snowflake_identifier,
    format_snowflake_show_scope,
    match_snowflake_catalog_rows,
    parse_snowflake_imported_keys,
    qualify_snowflake_information_schema,
    snowflake_scope_exactness,
)
from sqlspec.data_dictionary.dialects.snowflake.dictionary import (
    SnowflakeSyncDataDictionary as _UpstreamSnowflakeSyncDataDictionary,
)
from sqlspec.driver import AsyncDataDictionaryBase
from sqlspec.utils.text import split_qualified_identifier

__all__ = (
    "SnowflakeAsyncDataDictionary",
    "SnowflakeSyncDataDictionary",
)

_SUPPORTED: Final[frozenset[str]] = frozenset(
    {
        "schemas",
        "objects",
        "tables",
        "columns",
        "constraints",
        "views",
        "routines",
        "sequences",
        "ddl",
    }
)
_DATABASE_QUALIFIED_PARTS: Final[int] = 3


class _CatalogScope(NamedTuple):
    database_name: str | None
    schema_name: str | None
    table_name: str | None
    scope: str
    schema_exact: bool
    table_exact: bool


class SnowflakeSyncDataDictionary(_UpstreamSnowflakeSyncDataDictionary):
    """Snowflake synchronous SQLSpec data dictionary backed by SQLSpec's Snowflake dialect."""

    __slots__ = ()

    dialect: ClassVar[str] = "snowflake"


class SnowflakeAsyncDataDictionary(AsyncDataDictionaryBase):
    """Snowflake asynchronous SQLSpec data dictionary over INFORMATION_SCHEMA and SHOW keys."""

    __slots__ = ()

    dialect: ClassVar[str] = "snowflake"

    async def get_metadata_capabilities(
        self,
        driver: Any,
        domains: Sequence[str] | None = None,
    ) -> MetadataCapabilityProfile:
        """Report implemented Snowflake catalog domains and unsupported secondary indexes."""
        _ = driver
        requested = (
            tuple(domains)
            if domains is not None
            else tuple(sorted(_SUPPORTED | {"indexes", "privileges", "dependencies"}))
        )
        return MetadataCapabilityProfile(
            self.dialect,
            adapter=type(self).__name__,
            capabilities=tuple(_capability(domain) for domain in requested),
        )

    async def get_version(self, driver: Any) -> VersionInfo | None:
        """Read and cache ``CURRENT_VERSION()`` asynchronously."""
        key = id(driver)
        if key in self._version_fetch_attempted:
            return self._version_cache.get(key)
        value = await driver.select_value_or_none(self.get_query("version", "current"))
        version = self.parse_version_with_pattern(SNOWFLAKE_CONFIG.version_pattern, str(value)) if value else None
        self.cache_version(key, version)
        return version

    async def get_feature_flag(self, driver: Any, feature: str) -> bool:
        """Resolve static Snowflake feature flags locally and probe versions only when gated."""
        static_flag = SNOWFLAKE_CONFIG.get_feature_flag(feature)
        if static_flag is not None:
            return static_flag
        if SNOWFLAKE_CONFIG.get_feature_version(feature) is None:
            return False
        return self.resolve_feature_flag(feature, await self.get_version(driver))

    async def get_optimal_type(self, driver: Any, type_category: str) -> str:
        """Choose the Snowflake SQL type for a logical type category."""
        _ = driver
        return SNOWFLAKE_CONFIG.get_optimal_type(type_category)

    def list_available_features(self) -> list[str]:
        """List advertised Snowflake feature flag names."""
        return list(SNOWFLAKE_CONFIG.feature_flags)

    async def get_tables(self, driver: Any, schema: str | None = None) -> list[TableMetadata]:
        """List tables from Snowflake ``INFORMATION_SCHEMA.TABLES``."""
        scope = await self._catalog_scope(driver, schema, None, operation="tables")
        query = self.get_query("tables", "by_schema")
        query = query.copy(qualify_snowflake_information_schema(query.raw_sql, scope.database_name))
        rows = await driver.select(query, schema_name=scope.schema_name, schema_type=TableMetadata)
        return cast("list[TableMetadata]", self._matching_rows(rows, scope, by_table=False))

    async def get_columns(
        self,
        driver: Any,
        table: str | None = None,
        schema: str | None = None,
    ) -> list[ColumnMetadata]:
        """List columns from Snowflake ``INFORMATION_SCHEMA.COLUMNS``."""
        scope = await self._catalog_scope(driver, schema, table, operation="columns")
        params: dict[str, Any] = {"schema_name": scope.schema_name}
        operation = "by_schema"
        if scope.table_name is not None:
            operation = "by_table"
            params["table_name"] = scope.table_name
        query = self.get_query("columns", operation)
        query = query.copy(qualify_snowflake_information_schema(query.raw_sql, scope.database_name))
        rows = await driver.select(query, schema_type=ColumnMetadata, **params)
        return cast("list[ColumnMetadata]", self._matching_rows(rows, scope, by_table=True))

    async def get_indexes(
        self,
        driver: Any,
        table: str | None = None,
        schema: str | None = None,
    ) -> list[IndexMetadata]:
        """Return no secondary indexes for standard Snowflake tables."""
        _ = (driver, table, schema)
        return []

    async def get_foreign_keys(
        self,
        driver: Any,
        table: str | None = None,
        schema: str | None = None,
    ) -> list[ForeignKeyMetadata]:
        """Read ordered imported-key metadata via ``SHOW IMPORTED KEYS``."""
        _, schema_name, table_name, scope = _resolve_snowflake_catalog_scope(schema, table)
        if table_name is None:
            self._log_schema_introspect(driver, schema_name=schema_name, table_name=None, operation="foreign_keys")
        else:
            self._log_table_describe(driver, schema_name=schema_name, table_name=table_name, operation="foreign_keys")
        rows = await driver.select(f"SHOW IMPORTED KEYS {scope}")
        return parse_snowflake_imported_keys(rows, table_name=table_name)

    async def _catalog_scope(
        self,
        driver: Any,
        schema: str | None,
        table: str | None,
        *,
        operation: str,
    ) -> _CatalogScope:
        """Resolve catalog names, reading the session database and schema when unqualified."""
        database_name, schema_name, table_name, scope = _resolve_snowflake_catalog_scope(schema, table)
        schema_exact, table_exact = snowflake_scope_exactness(schema, table)
        if schema_name is None:
            session = await driver.select_one_or_none(self.get_query("schemas", "current"))
            if isinstance(session, Mapping):
                normalized = {str(key).lower(): value for key, value in session.items()}
                if database_name is None and normalized.get("database_name") is not None:
                    database_name = str(normalized["database_name"])
                if normalized.get("schema_name") is not None:
                    schema_name = str(normalized["schema_name"])
        if table_name is None:
            self._log_schema_introspect(driver, schema_name=schema_name, table_name=None, operation=operation)
        else:
            self._log_table_describe(driver, schema_name=schema_name, table_name=table_name, operation=operation)
        return _CatalogScope(database_name, schema_name, table_name, scope, schema_exact, table_exact)

    @staticmethod
    def _matching_rows(rows: Sequence[Any], scope: _CatalogScope, *, by_table: bool) -> list[dict[str, Any]]:
        return match_snowflake_catalog_rows(
            rows,
            schema_name=scope.schema_name,
            schema_exact=scope.schema_exact,
            table_name=scope.table_name if by_table else None,
            table_exact=scope.table_exact,
        )


def _resolve_snowflake_catalog_scope(
    schema: str | None,
    table: str | None,
) -> tuple[str | None, str | None, str | None, str]:
    """Resolve exact catalog identity and SHOW scope from Snowflake identifiers."""
    database_name = None
    schema_name = None
    if schema is not None:
        schema_parts = split_qualified_identifier(format_snowflake_identifier(schema))
        schema_name = schema_parts[-1]
        if len(schema_parts) > 1:
            database_name = schema_parts[-2]
    table_name = None
    if table is not None:
        table_parts = split_qualified_identifier(format_snowflake_identifier(table))
        table_name = table_parts[-1]
        if len(table_parts) > 1:
            schema_name = table_parts[-2]
            database_name = table_parts[-3] if len(table_parts) >= _DATABASE_QUALIFIED_PARTS else None
    scope = format_snowflake_show_scope(schema_name, table_name, database_name=database_name)
    return database_name, schema_name, table_name, scope


def _capability(domain: str) -> MetadataCapability:
    if domain in _SUPPORTED:
        return MetadataCapability(
            domain=domain,
            support=MetadataSupport.SUPPORTED,
            fidelity=MetadataFidelity.NATIVE,
            source=MetadataSource.CATALOG,
        )
    return MetadataCapability.unsupported(domain)
