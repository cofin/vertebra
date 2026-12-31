"""Unit tests for Vertebra SQLSpec adapter data dictionaries."""

import importlib
from collections.abc import Mapping
from typing import Any
from unittest.mock import AsyncMock, Mock

import pytest
from sqlspec.builder import QueryBuilder
from sqlspec.core import SQL, Statement, StatementConfig, StatementFilter
from sqlspec.data_dictionary import MetadataResult, MetadataSupport, TableMetadata, get_dialect_config
from sqlspec.data_dictionary.dialects.bigquery.dictionary import (
    BigQueryAsyncDataDictionary as UpstreamBigQueryAsyncDataDictionary,
)
from sqlspec.data_dictionary.dialects.bigquery.dictionary import (
    BigQuerySyncDataDictionary as UpstreamBigQuerySyncDataDictionary,
)
from sqlspec.data_dictionary.dialects.duckdb.dictionary import (
    DuckDBAsyncDataDictionary as UpstreamDuckDBAsyncDataDictionary,
)
from sqlspec.data_dictionary.dialects.duckdb.dictionary import (
    DuckDBSyncDataDictionary as UpstreamDuckDBSyncDataDictionary,
)
from sqlspec.data_dictionary.dialects.mssql.dictionary import (
    MssqlAsyncDataDictionary as UpstreamMssqlAsyncDataDictionary,
)
from sqlspec.data_dictionary.dialects.mssql.dictionary import (
    MssqlSyncDataDictionary as UpstreamMssqlSyncDataDictionary,
)
from sqlspec.data_dictionary.dialects.mysql.dictionary import (
    MySQLAsyncDataDictionary as UpstreamMySQLAsyncDataDictionary,
)
from sqlspec.data_dictionary.dialects.mysql.dictionary import (
    MySQLSyncDataDictionary as UpstreamMySQLSyncDataDictionary,
)
from sqlspec.data_dictionary.dialects.oracle.dictionary import (
    OracleAsyncDataDictionary as UpstreamOracleAsyncDataDictionary,
)
from sqlspec.data_dictionary.dialects.oracle.dictionary import (
    OracleSyncDataDictionary as UpstreamOracleSyncDataDictionary,
)
from sqlspec.data_dictionary.dialects.postgres.dictionary import (
    PostgresAsyncDataDictionary as UpstreamPostgresAsyncDataDictionary,
)
from sqlspec.data_dictionary.dialects.postgres.dictionary import (
    PostgresSyncDataDictionary as UpstreamPostgresSyncDataDictionary,
)
from sqlspec.data_dictionary.dialects.spanner.dictionary import (
    SpannerAsyncDataDictionary as UpstreamSpannerAsyncDataDictionary,
)
from sqlspec.data_dictionary.dialects.spanner.dictionary import (
    SpannerSyncDataDictionary as UpstreamSpannerSyncDataDictionary,
)
from sqlspec.data_dictionary.dialects.sqlite.dictionary import (
    SqliteAsyncDataDictionary as UpstreamSqliteAsyncDataDictionary,
)
from sqlspec.data_dictionary.dialects.sqlite.dictionary import (
    SqliteSyncDataDictionary as UpstreamSqliteSyncDataDictionary,
)
from sqlspec.driver import (
    AsyncDataDictionaryBase,
    SyncDataDictionaryBase,
)
from sqlspec.typing import StatementParameters

from vertebra.typing import (
    ImproperConfigurationError,
)

_MERGED_DD_ADAPTERS = frozenset({"db2", "duckdb", "mssql", "mysql", "postgres", "sqlite"})


@pytest.mark.parametrize("adapter", ["oracle", "postgres"])
async def test_catalog_index_columns_decode_text_and_buffers(adapter: str) -> None:
    """Drivers may supply JSON-encoded columns, native arrays, or an unparsed catalog value."""
    submod = "driver" if adapter in _MERGED_DD_ADAPTERS else "data_dictionary"
    module = importlib.import_module(f"vertebra.extensions.sqlspec.adapters.{adapter}.{submod}")
    sync = getattr(module, f"{adapter.title()}SyncDataDictionary")()
    asynchronous = getattr(module, f"{adapter.title()}AsyncDataDictionary")()
    key = "COLUMNS" if adapter == "oracle" else "columns"
    payload = b'["id","name"]'
    rows = [
        {key: value} for value in (payload.decode(), payload, bytearray(payload), memoryview(payload), ["price"], "bad")
    ]
    expected = [["id", "name"]] * 4 + [["price"], "bad"]
    driver = Mock(spec=["select"])
    driver.select.side_effect = [rows, []]
    assert [row["columns"] for row in sync.get_indexes(driver, table="orders")] == expected
    driver.select = AsyncMock(side_effect=[rows, []])
    result = await asynchronous.get_indexes(driver, table="orders")
    assert [row["columns"] for row in result] == expected
    assert rows[0][key] == payload.decode()


@pytest.mark.parametrize(
    ("adapter_name", "sync_name", "async_name"),
    [
        ("postgres", "PostgresSyncDataDictionary", "PostgresAsyncDataDictionary"),
        ("oracle", "OracleSyncDataDictionary", "OracleAsyncDataDictionary"),
        ("sqlite", "SQLiteSyncDataDictionary", "SQLiteAsyncDataDictionary"),
        ("mysql", "MySQLSyncDataDictionary", "MySQLAsyncDataDictionary"),
        ("mssql", "MSSQLSyncDataDictionary", "MSSQLAsyncDataDictionary"),
        ("duckdb", "DuckDBSyncDataDictionary", "DuckDBAsyncDataDictionary"),
        ("bigquery", "BigQuerySyncDataDictionary", "BigQueryAsyncDataDictionary"),
        ("spanner", "SpannerSyncDataDictionary", "SpannerAsyncDataDictionary"),
    ],
)
def test_core_adapter_data_dictionaries_bases_and_dialect_config(
    adapter_name: str,
    sync_name: str,
    async_name: str,
) -> None:
    """Data dictionaries inherit expected upstream bases and expose dialect config and features."""
    submod = "driver" if adapter_name in _MERGED_DD_ADAPTERS else "data_dictionary"
    dd_module = importlib.import_module(f"vertebra.extensions.sqlspec.adapters.{adapter_name}.{submod}")
    sync_cls = getattr(dd_module, sync_name)
    async_cls = getattr(dd_module, async_name)

    upstream_bases: dict[str, tuple[type[Any], type[Any]]] = {
        "mysql": (UpstreamMySQLSyncDataDictionary, UpstreamMySQLAsyncDataDictionary),
        "sqlite": (UpstreamSqliteSyncDataDictionary, UpstreamSqliteAsyncDataDictionary),
        "postgres": (UpstreamPostgresSyncDataDictionary, UpstreamPostgresAsyncDataDictionary),
        "oracle": (UpstreamOracleSyncDataDictionary, UpstreamOracleAsyncDataDictionary),
        "spanner": (UpstreamSpannerSyncDataDictionary, UpstreamSpannerAsyncDataDictionary),
        "duckdb": (UpstreamDuckDBSyncDataDictionary, UpstreamDuckDBAsyncDataDictionary),
        "mssql": (UpstreamMssqlSyncDataDictionary, UpstreamMssqlAsyncDataDictionary),
        "bigquery": (UpstreamBigQuerySyncDataDictionary, UpstreamBigQueryAsyncDataDictionary),
    }
    expected_sync_base, expected_async_base = upstream_bases[adapter_name]
    assert issubclass(sync_cls, expected_sync_base)
    assert issubclass(async_cls, expected_async_base)
    assert issubclass(sync_cls, SyncDataDictionaryBase)
    assert issubclass(async_cls, AsyncDataDictionaryBase)
    if adapter_name != "mysql":
        sync_dd = sync_cls()
        async_dd = async_cls()
        assert sync_dd.get_dialect_config() is get_dialect_config(adapter_name)
        assert async_dd.get_dialect_config() is get_dialect_config(adapter_name)
        assert len(sync_dd.list_available_features()) > 0


@pytest.mark.parametrize(
    ("schema", "expected_table", "expected_schema_bind"),
    [
        (None, "user_json_duality_views", None),
        ("hr", "all_json_duality_views", "HR"),
    ],
)
async def test_oracle_get_json_duality_views_sync_and_async(
    schema: str | None,
    expected_table: str,
    expected_schema_bind: str | None,
) -> None:
    """Oracle `get_json_duality_views` dispatches expected catalog queries and handles missing 26ai views."""
    from vertebra.extensions.sqlspec.adapters.oracle.data_dictionary import (
        OracleAsyncDataDictionary,
        OracleSyncDataDictionary,
    )

    sample_row = {
        "VIEW_NAME": "ORDERS_DV",
        "ROOT_TABLE_NAME": "ORDERS",
        "ROOT_TABLE_OWNER": "HR",
        "ALLOW_INSERT": "1",
        "ALLOW_UPDATE": "1",
        "ALLOW_DELETE": "0",
    }

    class _SyncDualityDriverSpy:
        def __init__(self, rows: list[dict[str, Any]] | None = None, error: Exception | None = None) -> None:
            self.calls: list[tuple[str, dict[str, Any]]] = []
            self._rows = rows or []
            self._error = error

        def select(self, statement: Any, **kwargs: Any) -> list[dict[str, Any]]:
            raw_sql = statement.raw_sql if hasattr(statement, "raw_sql") else str(statement)
            self.calls.append((raw_sql, dict(kwargs)))
            if self._error is not None:
                raise self._error
            return list(self._rows)

    class _AsyncDualityDriverSpy:
        def __init__(self, rows: list[dict[str, Any]] | None = None, error: Exception | None = None) -> None:
            self.calls: list[tuple[str, dict[str, Any]]] = []
            self._rows = rows or []
            self._error = error

        async def select(self, statement: Any, **kwargs: Any) -> list[dict[str, Any]]:
            raw_sql = statement.raw_sql if hasattr(statement, "raw_sql") else str(statement)
            self.calls.append((raw_sql, dict(kwargs)))
            if self._error is not None:
                raise self._error
            return list(self._rows)

    sync_dd = OracleSyncDataDictionary()
    sync_driver: Any = _SyncDualityDriverSpy(rows=[sample_row])
    sync_views = sync_dd.get_json_duality_views(sync_driver, schema=schema)
    assert len(sync_views) == 1
    assert sync_views[0]["view_name"] == "ORDERS_DV"
    assert sync_views[0]["root_table_name"] == "ORDERS"
    assert expected_table in sync_driver.calls[0][0]
    if expected_schema_bind is None:
        assert "schema_name" not in sync_driver.calls[0][1]
    else:
        assert sync_driver.calls[0][1]["schema_name"] == expected_schema_bind

    ora942_sync: Any = _SyncDualityDriverSpy(error=RuntimeError("ORA-00942: table or view does not exist"))
    assert sync_dd.get_json_duality_views(ora942_sync, schema=schema) == []

    async_dd = OracleAsyncDataDictionary()
    async_driver: Any = _AsyncDualityDriverSpy(rows=[sample_row])
    async_views = await async_dd.get_json_duality_views(async_driver, schema=schema)
    assert len(async_views) == 1
    assert async_views[0]["view_name"] == "ORDERS_DV"
    assert expected_table in async_driver.calls[0][0]
    if expected_schema_bind is None:
        assert "schema_name" not in async_driver.calls[0][1]
    else:
        assert async_driver.calls[0][1]["schema_name"] == expected_schema_bind

    ora942_async: Any = _AsyncDualityDriverSpy(error=RuntimeError("ORA-00942: table or view does not exist"))
    assert await async_dd.get_json_duality_views(ora942_async, schema=schema) == []


async def test_postgres_and_oracle_data_dictionary_version_cache_and_bindings() -> None:
    """Postgres and Oracle data dictionaries cache driver versions cleanly across `__slots__`."""
    from vertebra.extensions.sqlspec.adapters.oracle.data_dictionary import (
        OracleAsyncDataDictionary,
        OracleSyncDataDictionary,
    )
    from vertebra.extensions.sqlspec.adapters.postgres.driver import (
        PostgresAsyncDataDictionary,
        PostgresSyncDataDictionary,
    )

    class _SyncVersionSpy:
        def __init__(self, version_row: dict[str, str]) -> None:
            self.version_calls = 0
            self.select_calls: list[dict[str, object]] = []
            self._version_row = version_row

        def select_one_or_none(
            self,
            statement: Statement | QueryBuilder,
            /,
            *parameters: "StatementParameters | StatementFilter",
            schema_type: type[object] | None = None,
            statement_config: StatementConfig | None = None,
            **kwargs: object,
        ) -> dict[str, str] | None:
            _ = (statement, parameters, schema_type, statement_config, kwargs)
            self.version_calls += 1
            return self._version_row

        def select_value_or_none(
            self,
            statement: Statement | QueryBuilder,
            /,
            *parameters: "StatementParameters | StatementFilter",
            value_type: type[object] | None = None,
            statement_config: StatementConfig | None = None,
            **kwargs: object,
        ) -> str | None:
            _ = (parameters, value_type, statement_config, kwargs)
            statement_text = statement.raw_sql if isinstance(statement, SQL) else str(statement)
            if "autonomous" in statement_text.lower() or "sys_context" in statement_text.lower():
                return None
            self.version_calls += 1
            return self._version_row.get("version")

        def select_value(
            self,
            statement: Statement | QueryBuilder,
            /,
            *parameters: "StatementParameters | StatementFilter",
            value_type: type[object] | None = None,
            statement_config: StatementConfig | None = None,
            **kwargs: object,
        ) -> str | None:
            _ = (statement, parameters, value_type, statement_config, kwargs)
            return None

        def select(
            self,
            statement: Statement | QueryBuilder,
            /,
            *parameters: "StatementParameters | StatementFilter",
            statement_config: StatementConfig | None = None,
            **kwargs: object,
        ) -> list[dict[str, object]]:
            _ = (statement, parameters, statement_config)
            self.select_calls.append(dict(kwargs))
            return []

    class _AsyncVersionSpy:
        def __init__(self, version_row: dict[str, str]) -> None:
            self.version_calls = 0
            self.select_calls: list[dict[str, object]] = []
            self._version_row = version_row

        async def select_one_or_none(
            self,
            statement: Statement | QueryBuilder,
            /,
            *parameters: "StatementParameters | StatementFilter",
            schema_type: type[object] | None = None,
            statement_config: StatementConfig | None = None,
            **kwargs: object,
        ) -> dict[str, str] | None:
            _ = (statement, parameters, schema_type, statement_config, kwargs)
            self.version_calls += 1
            return self._version_row

        async def select_value_or_none(
            self,
            statement: Statement | QueryBuilder,
            /,
            *parameters: "StatementParameters | StatementFilter",
            value_type: type[object] | None = None,
            statement_config: StatementConfig | None = None,
            **kwargs: object,
        ) -> str | None:
            _ = (parameters, value_type, statement_config, kwargs)
            statement_text = statement.raw_sql if isinstance(statement, SQL) else str(statement)
            if "autonomous" in statement_text.lower() or "sys_context" in statement_text.lower():
                return None
            self.version_calls += 1
            return self._version_row.get("version")

        async def select_value(
            self,
            statement: Statement | QueryBuilder,
            /,
            *parameters: "StatementParameters | StatementFilter",
            value_type: type[object] | None = None,
            statement_config: StatementConfig | None = None,
            **kwargs: object,
        ) -> str | None:
            _ = (statement, parameters, value_type, statement_config, kwargs)
            return None

        async def select(
            self,
            statement: Statement | QueryBuilder,
            /,
            *parameters: "StatementParameters | StatementFilter",
            statement_config: StatementConfig | None = None,
            **kwargs: object,
        ) -> list[dict[str, object]]:
            _ = (statement, parameters, statement_config)
            self.select_calls.append(dict(kwargs))
            return []

    pg_sync = PostgresSyncDataDictionary()
    pg_sync_drv: Any = _SyncVersionSpy({"version": "PostgreSQL 16.4"})
    assert pg_sync.get_optimal_type(pg_sync_drv, "jsonb") == "JSONB"
    assert pg_sync.get_feature_flag(pg_sync_drv, "supports_partitioning") is True
    assert pg_sync_drv.version_calls == 1
    pg_sync.get_tables(pg_sync_drv)
    assert pg_sync_drv.select_calls[-1] == {
        "schema_name": "public",
        "table_name": None,
        "schema_type": TableMetadata,
    }

    pg_async = PostgresAsyncDataDictionary()
    pg_async_drv: Any = _AsyncVersionSpy({"version": "PostgreSQL 16.4"})
    assert await pg_async.get_optimal_type(pg_async_drv, "json") == "JSONB"
    assert await pg_async.get_feature_flag(pg_async_drv, "supports_jsonb") is True
    assert pg_async_drv.version_calls == 1

    ora_sync = OracleSyncDataDictionary()
    ora_sync_drv: Any = _SyncVersionSpy({"version": "23.4.0.0.0"})
    assert ora_sync.get_optimal_type(ora_sync_drv, "json") == "BLOB"
    assert ora_sync.get_feature_flag(ora_sync_drv, "supports_vectors") is True
    assert ora_sync_drv.version_calls == 1

    ora_async = OracleAsyncDataDictionary()
    ora_async_drv: Any = _AsyncVersionSpy({"version": "19.18.0.0.0"})
    assert await ora_async.get_optimal_type(ora_async_drv, "json") == "BLOB"
    assert await ora_async.get_feature_flag(ora_async_drv, "supports_vectors") is False
    assert ora_async_drv.version_calls == 1


@pytest.mark.parametrize(
    ("adapter_name", "sync_name", "async_name", "version_row", "type_category", "expected_type", "expected_domain"),
    [
        (
            "mssql",
            "MSSQLSyncDataDictionary",
            "MSSQLAsyncDataDictionary",
            {"product_version": "17.0.1000.1"},
            "json",
            "JSON",
            "tables",
        ),
        (
            "mssql",
            "MSSQLSyncDataDictionary",
            "MSSQLAsyncDataDictionary",
            {"product_version": "16.0.1000.1"},
            "uuid",
            "UNIQUEIDENTIFIER",
            "system",
        ),
        ("duckdb", "DuckDBSyncDataDictionary", "DuckDBAsyncDataDictionary", "v1.2.0", "json", "JSON", "dependencies"),
        ("duckdb", "DuckDBSyncDataDictionary", "DuckDBAsyncDataDictionary", "v1.2.0", "blob", "BLOB", "extensions"),
        ("bigquery", "BigQuerySyncDataDictionary", "BigQueryAsyncDataDictionary", None, "json", "JSON", "tables"),
        ("bigquery", "BigQuerySyncDataDictionary", "BigQueryAsyncDataDictionary", None, "boolean", "BOOL", "system"),
        (
            "spanner",
            "SpannerSyncDataDictionary",
            "SpannerAsyncDataDictionary",
            None,
            "text",
            "STRING(MAX)",
            "change_streams",
        ),
        (
            "spanner",
            "SpannerSyncDataDictionary",
            "SpannerAsyncDataDictionary",
            None,
            "blob",
            "BYTES(MAX)",
            "property_graphs",
        ),
    ],
)
async def test_extended_data_dictionary_capabilities_and_optimal_types(
    adapter_name: str,
    sync_name: str,
    async_name: str,
    version_row: dict[str, str] | str | None,
    type_category: str,
    expected_type: str,
    expected_domain: str,
) -> None:
    """MSSQL, DuckDB, BigQuery, and Spanner sync/async data dictionaries align capabilities and optimal types."""
    submod = "driver" if adapter_name in _MERGED_DD_ADAPTERS else "data_dictionary"
    dd_module = importlib.import_module(f"vertebra.extensions.sqlspec.adapters.{adapter_name}.{submod}")
    sync_dd = getattr(dd_module, sync_name)()
    async_dd = getattr(dd_module, async_name)()

    class _SyncProbeDriver:
        def select_one_or_none(
            self,
            statement: Statement | QueryBuilder,
            /,
            *parameters: "StatementParameters | StatementFilter",
            schema_type: type[object] | None = None,
            statement_config: StatementConfig | None = None,
            **kwargs: object,
        ) -> dict[str, str] | str | None:
            _ = (statement, parameters, schema_type, statement_config, kwargs)
            return version_row

        def select_value_or_none(
            self,
            statement: Statement | QueryBuilder,
            /,
            *parameters: "StatementParameters | StatementFilter",
            value_type: type[object] | None = None,
            statement_config: StatementConfig | None = None,
            **kwargs: object,
        ) -> dict[str, str] | str | None:
            _ = (statement, parameters, value_type, statement_config, kwargs)
            return version_row

    class _AsyncProbeDriver:
        async def select_one_or_none(
            self,
            statement: Statement | QueryBuilder,
            /,
            *parameters: "StatementParameters | StatementFilter",
            schema_type: type[object] | None = None,
            statement_config: StatementConfig | None = None,
            **kwargs: object,
        ) -> dict[str, str] | str | None:
            _ = (statement, parameters, schema_type, statement_config, kwargs)
            return version_row

        async def select_value_or_none(
            self,
            statement: Statement | QueryBuilder,
            /,
            *parameters: "StatementParameters | StatementFilter",
            value_type: type[object] | None = None,
            statement_config: StatementConfig | None = None,
            **kwargs: object,
        ) -> dict[str, str] | str | None:
            _ = (statement, parameters, value_type, statement_config, kwargs)
            return version_row

    sync_drv: Any = _SyncProbeDriver()
    async_drv: Any = _AsyncProbeDriver()

    sync_caps = sync_dd.get_metadata_capabilities(sync_drv)
    async_caps = await async_dd.get_metadata_capabilities(async_drv)
    assert sync_caps.dialect == adapter_name
    assert async_caps.dialect == adapter_name
    assert sync_caps.get(expected_domain) is not None
    assert async_caps.get(expected_domain) is not None
    assert sync_dd.get_optimal_type(sync_drv, type_category) == expected_type
    assert await async_dd.get_optimal_type(async_drv, type_category) == expected_type


@pytest.mark.parametrize(
    ("dialect", "expected_profile_dialect", "expected_schema", "expected_json_type", "supports_graphs"),
    [
        ("googlesql", "spanner", "", "JSON", True),
        ("spangres", "spangres", "public", "JSONB", False),
    ],
)
async def test_spanner_data_dictionary_dual_dialect_dispatch(
    dialect: str,
    expected_profile_dialect: str,
    expected_schema: str,
    expected_json_type: str,
    supports_graphs: bool,
) -> None:
    """Spanner sync/async data dictionaries dispatch cleanly across GoogleSQL and Spangres dialects."""
    from vertebra.extensions.sqlspec.adapters.spanner.data_dictionary import (
        SpannerAsyncDataDictionary,
        SpannerSyncDataDictionary,
    )

    class _SyncSpannerSpy:
        def __init__(self, dialect_name: str) -> None:
            self.dialect = dialect_name
            self.queries: list[str] = []

        def select(self, sql: str, params: Mapping[str, Any] | None = None) -> list[dict[str, Any]]:
            _ = params
            self.queries.append(sql)
            return [
                {
                    "table_name": "accounts",
                    "column_name": "id",
                    "data_type": "INT64",
                    "index_name": "PRIMARY_KEY",
                    "columns": ["id"],
                }
            ]

    class _AsyncSpannerSpy:
        def __init__(self, dialect_name: str) -> None:
            self.dialect = dialect_name
            self.queries: list[str] = []

        async def select(self, sql: str, params: Mapping[str, Any] | None = None) -> list[dict[str, Any]]:
            _ = params
            self.queries.append(sql)
            return [
                {
                    "table_name": "accounts",
                    "column_name": "id",
                    "data_type": "INT64",
                    "index_name": "PRIMARY_KEY",
                    "columns": ["id"],
                }
            ]

    sync_dd = SpannerSyncDataDictionary(dialect=dialect)
    async_dd = SpannerAsyncDataDictionary(dialect=dialect)
    sync_drv: Any = _SyncSpannerSpy(dialect)
    async_drv: Any = _AsyncSpannerSpy(dialect)

    assert sync_dd.dialect == expected_profile_dialect
    assert async_dd.dialect == expected_profile_dialect
    assert sync_dd.get_dialect_config() is get_dialect_config("spanner")
    assert sync_dd.get_optimal_type(sync_drv, "json") == expected_json_type
    assert await async_dd.get_optimal_type(async_drv, "json") == expected_json_type
    assert sync_dd.get_feature_flag(sync_drv, "supports_interleaved_tables") is True
    assert await async_dd.get_feature_flag(async_drv, "supports_interleaved_tables") is True

    sync_caps = sync_dd.get_metadata_capabilities(sync_drv)
    async_caps = await async_dd.get_metadata_capabilities(async_drv)
    assert sync_caps.dialect == expected_profile_dialect
    assert async_caps.dialect == expected_profile_dialect
    expected_graph_support = MetadataSupport.SUPPORTED if supports_graphs else MetadataSupport.UNSUPPORTED
    sync_graph_cap = sync_dd.get_metadata_capabilities(sync_drv, domains=("property_graphs",)).get("property_graphs")
    async_graph_cap = (await async_dd.get_metadata_capabilities(async_drv, domains=("property_graphs",))).get(
        "property_graphs"
    )
    assert sync_graph_cap.support == expected_graph_support
    assert async_graph_cap.support == expected_graph_support

    tables = sync_dd.get_tables(sync_drv)
    cols = sync_dd.get_columns(sync_drv, table="accounts")
    idxs = sync_dd.get_indexes(sync_drv, table="accounts")
    assert tables[0].get("schema_name") == expected_schema
    assert cols[0].get("column_name") == "id"
    assert idxs[0].get("index_name") == "PRIMARY_KEY"

    async_tables = await async_dd.get_tables(async_drv)
    async_cols = await async_dd.get_columns(async_drv, table="accounts")
    async_idxs = await async_dd.get_indexes(async_drv, table="accounts")
    assert async_tables[0].get("schema_name") == expected_schema
    assert async_cols[0].get("column_name") == "id"
    assert async_idxs[0].get("index_name") == "PRIMARY_KEY"

    sync_streams = sync_dd.get_change_streams(sync_drv, schema=expected_schema)
    async_streams = await async_dd.get_change_streams(async_drv, schema=expected_schema)
    assert isinstance(sync_streams, MetadataResult)
    assert isinstance(async_streams, MetadataResult)
    assert sync_streams.domain == "change_streams"
    assert async_streams.domain == "change_streams"
    assert len(sync_streams.items) == 1
    assert len(async_streams.items) == 1


@pytest.mark.parametrize(
    ("kwargs", "valid"),
    [
        ({"project": "proj-test", "dataset": "ds_test", "region": "us"}, True),
        ({"dataset": "analytics_prod"}, True),
        ({"region": "europe-west1"}, True),
        ({"project": ""}, False),
        ({"project": "   "}, False),
        ({"project": "bad project"}, False),
        ({"project": "proj;DROP"}, False),
        ({"project": "proj..name"}, False),
        ({"dataset": ""}, False),
        ({"dataset": "bad dataset"}, False),
        ({"dataset": "ds`bad"}, False),
        ({"dataset": "proj.ds"}, False),
        ({"region": ""}, False),
        ({"region": "us central1"}, False),
    ],
)
def test_bigquery_metadata_scope_validation(kwargs: dict[str, Any], valid: bool) -> None:
    """BigQueryMetadataScope validates project, dataset, and region scopes with ImproperConfigurationError."""
    from vertebra.extensions.sqlspec.adapters.bigquery.data_dictionary import BigQueryMetadataScope

    if valid:
        scope = BigQueryMetadataScope(**kwargs)
        assert scope.project == kwargs.get("project")
        assert scope.dataset == kwargs.get("dataset")
        assert scope.region == kwargs.get("region")
    else:
        with pytest.raises(ImproperConfigurationError):
            BigQueryMetadataScope(**kwargs)
