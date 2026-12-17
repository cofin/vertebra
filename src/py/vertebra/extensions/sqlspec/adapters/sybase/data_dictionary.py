"""SAP ASE / Sybase synchronous and asynchronous data dictionaries."""

from collections.abc import Sequence
from typing import TYPE_CHECKING, ClassVar, cast

from sqlspec.data_dictionary import (
    ColumnMetadata,
    ForeignKeyMetadata,
    IndexMetadata,
    MetadataCapabilityProfile,
    MetadataSource,
    ObjectIdentity,
    TableMetadata,
    dependency_edges_from_foreign_keys,
    sort_dependencies,
)
from sqlspec.data_dictionary.dialects.sybase import (
    SYBASE_CONFIG,
    SybaseVersionInfo,
    build_column_metadata,
    build_foreign_key_metadata,
    build_index_metadata,
    build_sybase_metadata_capability_profile,
    list_sybase_available_features,
    merge_sybase_table_lists,
    parse_sybase_version,
    resolve_sybase_feature_flag,
)
from sqlspec.data_dictionary.dialects.sybase.dictionary import (
    SybaseSyncDataDictionary as _UpstreamSybaseSyncDataDictionary,
)
from sqlspec.driver import AsyncDataDictionaryBase

if TYPE_CHECKING:
    from sqlspec.driver import AsyncDriverAdapterBase

__all__ = (
    "SybaseAsyncDataDictionary",
    "SybaseSyncDataDictionary",
    "SybaseVersionInfo",
)


class SybaseSyncDataDictionary(_UpstreamSybaseSyncDataDictionary):
    """Synchronous SAP ASE / Sybase data dictionary backed by SQLSpec's shared dialect base."""

    __slots__ = ()

    dialect: ClassVar[str] = "sybase"


class SybaseAsyncDataDictionary(AsyncDataDictionaryBase):
    """Asynchronous SAP ASE / Sybase data dictionary built on public ``AsyncDataDictionaryBase``."""

    __slots__ = ()

    dialect: ClassVar[str] = "sybase"

    async def get_metadata_capabilities(
        self,
        driver: "AsyncDriverAdapterBase",
        domains: "Sequence[str] | None" = None,
    ) -> MetadataCapabilityProfile:
        """Return the SAP ASE / Sybase data-dictionary capability profile."""
        _ = driver
        return build_sybase_metadata_capability_profile(type(self).__name__, domains)

    async def get_version(self, driver: "AsyncDriverAdapterBase") -> SybaseVersionInfo | None:
        """Fetch and cache SAP ASE version information asynchronously."""
        driver_id = id(driver)
        if driver_id in self._version_fetch_attempted:
            return cast("SybaseVersionInfo | None", self._version_cache.get(driver_id))

        version_row = await driver.select_one_or_none(self.get_query("version", "current"))
        version_info = parse_sybase_version(version_row)
        self.cache_version(driver_id, version_info)
        return version_info

    async def get_feature_flag(self, driver: "AsyncDriverAdapterBase", feature: str) -> bool:
        """Return whether SAP ASE supports ``feature`` for the connected server version."""
        version_info = await self.get_version(driver)
        return resolve_sybase_feature_flag(feature, version_info)

    async def get_optimal_type(self, driver: "AsyncDriverAdapterBase", type_category: str) -> str:
        """Return the optimal SAP ASE column type for ``type_category``."""
        _ = driver
        return SYBASE_CONFIG.get_optimal_type(type_category)

    def list_available_features(self) -> list[str]:
        """Return the list of feature flags supported by the SAP ASE dialect."""
        return list_sybase_available_features()

    async def get_tables(
        self,
        driver: "AsyncDriverAdapterBase",
        schema: str | None = None,
    ) -> list[TableMetadata]:
        """Return SAP ASE tables sorted in foreign-key dependency order with catalog fallback."""
        schema_name = self.resolve_schema(schema)
        self._log_schema_introspect(driver, schema_name=schema_name, table_name=None, operation="tables")

        ordered_rows = await driver.select(
            self.get_query("tables", "by_schema"),
            schema_name=schema_name,
            table_name=None,
            schema_type=TableMetadata,
        )
        all_rows = await driver.select(
            self.get_query("tables", "all_by_schema"),
            schema_name=schema_name,
            table_name=None,
            schema_type=TableMetadata,
        )
        rows = merge_sybase_table_lists(ordered_rows, all_rows)
        table_rows = {
            ObjectIdentity(
                row.get("table_name", ""),
                "table",
                schema=row.get("schema_name"),
                dialect="sybase",
                source=MetadataSource.CATALOG,
            ): row
            for row in rows
            if row.get("table_name") and row.get("table_type", "TABLE").upper() != "VIEW"
        }
        if not table_rows:
            return rows

        identities = sorted(table_rows, key=lambda node: (node.schema or "", node.name))
        foreign_keys = await self.get_foreign_keys(driver, schema=schema_name)
        edges = tuple(
            edge
            for edge in dependency_edges_from_foreign_keys(foreign_keys, dialect="sybase")
            if edge.from_object in table_rows and edge.to_object in table_rows
        )
        dependencies: dict[ObjectIdentity, set[ObjectIdentity]] = {node: set() for node in identities}
        for edge in edges:
            dependencies[edge.from_object].add(edge.to_object)
        ordered = sort_dependencies(identities, edges).ordered
        levels: dict[ObjectIdentity, int] = {}
        result: list[TableMetadata] = []
        for node in ordered:
            level = max((levels[parent] + 1 for parent in dependencies[node]), default=0)
            levels[node] = level
            result.append({**table_rows[node], "dependency_level": level, "level": level})
        result.extend(
            {**table_rows[node], "dependency_level": 0, "level": 0} for node in identities if node not in levels
        )
        result.extend(row for row in rows if row.get("table_type", "TABLE").upper() == "VIEW")
        return result

    async def get_columns(
        self,
        driver: "AsyncDriverAdapterBase",
        table: str | None = None,
        schema: str | None = None,
    ) -> list[ColumnMetadata]:
        """Return SAP ASE column metadata for ``table`` or all tables in ``schema``."""
        schema_name = self.resolve_schema(schema)
        if table is None:
            self._log_schema_introspect(driver, schema_name=schema_name, table_name=None, operation="columns")
            rows = await driver.select(
                self.get_query("columns", "by_schema"),
                schema_name=schema_name,
                table_name=None,
            )
        else:
            table_name = self.resolve_identifier(table)
            self._log_table_describe(driver, schema_name=schema_name, table_name=table_name, operation="columns")
            rows = await driver.select(
                self.get_query("columns", "by_table"),
                schema_name=schema_name,
                table_name=table_name,
            )
        return build_column_metadata(rows)

    async def get_indexes(
        self,
        driver: "AsyncDriverAdapterBase",
        table: str | None = None,
        schema: str | None = None,
    ) -> list[IndexMetadata]:
        """Return SAP ASE index metadata for ``table`` or all tables in ``schema``."""
        schema_name = self.resolve_schema(schema)
        if table is None:
            self._log_schema_introspect(driver, schema_name=schema_name, table_name=None, operation="indexes")
            rows = await driver.select(
                self.get_query("indexes", "by_schema"),
                schema_name=schema_name,
                table_name=None,
            )
        else:
            table_name = self.resolve_identifier(table)
            self._log_table_describe(driver, schema_name=schema_name, table_name=table_name, operation="indexes")
            rows = await driver.select(
                self.get_query("indexes", "by_table"),
                schema_name=schema_name,
                table_name=table_name,
            )
        return build_index_metadata(rows)

    async def get_foreign_keys(
        self,
        driver: "AsyncDriverAdapterBase",
        table: str | None = None,
        schema: str | None = None,
    ) -> list[ForeignKeyMetadata]:
        """Return SAP ASE foreign-key metadata for ``table`` or all tables in ``schema``."""
        schema_name = self.resolve_schema(schema)
        if table is None:
            self._log_schema_introspect(driver, schema_name=schema_name, table_name=None, operation="foreign_keys")
            rows = await driver.select(
                self.get_query("foreign_keys", "by_schema"),
                schema_name=schema_name,
                table_name=None,
            )
        else:
            table_name = self.resolve_identifier(table)
            self._log_table_describe(driver, schema_name=schema_name, table_name=table_name, operation="foreign_keys")
            rows = await driver.select(
                self.get_query("foreign_keys", "by_table"),
                schema_name=schema_name,
                table_name=table_name,
            )
        return build_foreign_key_metadata(rows)
