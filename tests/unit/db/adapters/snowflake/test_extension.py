"""Unit tests for Snowflake DB-API 2.0, SQLAlchemy sync/async dialects, Alembic, and SQLSpec adapters."""

from collections.abc import Mapping, Sequence
from typing import Any, cast

import pytest
from alembic.ddl.impl import DefaultImpl
from sqlalchemy import JSON, Column, ForeignKey, Identity, Integer, MetaData, String, Table, exc, select
from sqlalchemy.dialects import registry
from sqlalchemy.engine.url import make_url
from sqlalchemy.pool import NullPool
from sqlalchemy.schema import CreateTable
from sqlspec.exceptions import DialectNotSupportedError, QueryTimeoutError

from vertebra._vertebra import InterfaceError, OperationalError
from vertebra.db.adapters.snowflake import AsyncSnowflakeDriver, SnowflakeConfig, SyncSnowflakeDriver
from vertebra.db.dbapi import SyncDBAPIConnection
from vertebra.db.dbapi._sync import _BEGIN_ROUTED_DIALECTS, _CA_FIELD_BY_DIALECT, _DBAPI_DIALECTS
from vertebra.db.driver import SNOWFLAKE_DIALECT_TAG
from vertebra.extensions.alchemy.config import normalize_alchemy_url
from vertebra.extensions.broker.transport import BaseBrokerTransport
from vertebra.extensions.sqlalchemy.alembic.impl import SnowflakeAlembicImpl
from vertebra.extensions.sqlalchemy.dialects import (
    ALL_DIALECT_SCHEMES,
    DIALECT_DESCRIPTORS,
    AsyncSnowflakeDialect,
    SyncSnowflakeDialect,
)
from vertebra.extensions.sqlalchemy.dialects.snowflake import (
    ARRAY,
    NUMBER,
    OBJECT,
    TIMESTAMP_LTZ,
    TIMESTAMP_NTZ,
    TIMESTAMP_TZ,
    VARIANT,
    SnowflakeCompiler,
    SnowflakeDDLCompiler,
    SnowflakeExecutionContext,
    SnowflakeIdentifierPreparer,
    SnowflakeTypeCompiler,
)
from vertebra.extensions.sqlalchemy.dialects.snowflake.types import resolve_snowflake_type
from vertebra.extensions.sqlspec import SnowflakeAsyncConfig as TopLevelSnowflakeAsyncConfig
from vertebra.extensions.sqlspec import SnowflakeSyncConfig as TopLevelSnowflakeSyncConfig
from vertebra.extensions.sqlspec.adapters.snowflake import (
    SnowflakeAsyncConfig,
    SnowflakeAsyncDataDictionary,
    SnowflakeAsyncDriver,
    SnowflakeEventQueueStore,
    SnowflakeLitestarStore,
    SnowflakeSyncConfig,
    SnowflakeSyncDataDictionary,
    SnowflakeSyncDriver,
    build_connection_config,
    driver_profile,
    is_snowflake_table_missing,
    map_snowflake_exception,
    qualify_snowflake_table,
    quote_snowflake_identifier,
    split_snowflake_table_name,
)
from vertebra.extensions.sqlspec.adapters.snowflake.reconcile import downgrade, reconcile
from vertebra.typing import ImproperConfigurationError


def test_snowflake_dbapi_registration_and_tls_normalization() -> None:
    """Verify DB-API allowlists, TLS ca_pem/ssl_ca normalization, and unsupported connect_args rejection."""
    assert "snowflake" in _DBAPI_DIALECTS
    assert "snowflake" not in _BEGIN_ROUTED_DIALECTS
    assert _CA_FIELD_BY_DIALECT["snowflake"] == ("ca_pem", "bytes")
    assert SNOWFLAKE_DIALECT_TAG == 17
    assert BaseBrokerTransport._DIALECT_TAGS["snowflake"] == 17
    assert normalize_alchemy_url("snowflake://alice@xy12345/db/pub", is_async=False) == (
        "snowflake+vertebra://alice@xy12345/db/pub"
    )
    assert normalize_alchemy_url("snowflake://alice@xy12345/db/pub", is_async=True) == (
        "snowflake+vertebra_async://alice@xy12345/db/pub"
    )
    assert TopLevelSnowflakeSyncConfig is SnowflakeSyncConfig
    assert TopLevelSnowflakeAsyncConfig is SnowflakeAsyncConfig

    pem = "-----BEGIN CERTIFICATE-----\nTEST\n-----END CERTIFICATE-----\n"
    conn = SyncDBAPIConnection(
        "snowflake://alice:pw@xy12345/analytics/public?warehouse=WH",
        ssl_ca=pem,
        share_pool=False,
    )
    try:
        cfg = conn.config
        assert isinstance(cfg, SnowflakeConfig)
        assert cfg.ca_pem == pem.encode("utf-8")
        assert cfg.warehouse == "WH"
    finally:
        conn.close()

    with pytest.raises(InterfaceError, match="Unsupported connect_args for 'snowflake'"):
        SyncDBAPIConnection(
            "snowflake://alice:pw@xy12345/analytics/public",
            unknown_snowflake_arg="bad",
            share_pool=False,
        )


def test_snowflake_sqlalchemy_dialect_registration_and_alembic() -> None:
    """Verify SQLAlchemy sync/async Snowflake dialects and SnowflakeAlembicImpl registration."""
    assert "snowflake+vertebra" in ALL_DIALECT_SCHEMES
    assert "snowflake+vertebra_async" in ALL_DIALECT_SCHEMES
    assert DIALECT_DESCRIPTORS["snowflake+vertebra"] is SyncSnowflakeDialect
    assert DIALECT_DESCRIPTORS["snowflake+vertebra_async"] is AsyncSnowflakeDialect
    assert registry.load("snowflake.vertebra") is SyncSnowflakeDialect
    assert registry.load("snowflake.vertebra_async") is AsyncSnowflakeDialect

    assert DefaultImpl.get_by_dialect(SyncSnowflakeDialect()) is SnowflakeAlembicImpl
    assert SnowflakeAlembicImpl.__dialect__ == "snowflake"
    assert SnowflakeAlembicImpl.transactional_ddl is False

    url_sync = make_url("snowflake+vertebra://alice:pw@xy12345/analytics/public")
    url_async = make_url("snowflake+vertebra_async://alice:pw@xy12345/analytics/public")
    assert SyncSnowflakeDialect.get_pool_class(url_sync) is NullPool
    assert AsyncSnowflakeDialect.get_pool_class(url_async) is NullPool

    _, sync_kwargs = SyncSnowflakeDialect().create_connect_args(url_sync)
    assert sync_kwargs["autocommit"] is True
    _, explicit_kwargs = SyncSnowflakeDialect().create_connect_args(
        make_url("snowflake+vertebra://alice:pw@xy12345/analytics/public?autocommit=false")
    )
    assert "autocommit" not in explicit_kwargs or explicit_kwargs["autocommit"] is False


def test_snowflake_sqlalchemy_ddl_select_types_and_disconnect() -> None:
    """Verify Snowflake DDL, SELECT, types, identifier quoting, and disconnect classification."""
    dialect = SyncSnowflakeDialect()
    assert dialect.statement_compiler is SnowflakeCompiler
    assert dialect.ddl_compiler is SnowflakeDDLCompiler
    assert dialect.type_compiler_cls is SnowflakeTypeCompiler
    assert dialect.preparer is SnowflakeIdentifierPreparer
    assert dialect.execution_ctx_cls is SnowflakeExecutionContext

    metadata = MetaData()
    parent = Table(
        "accounts",
        metadata,
        Column("id", Integer, primary_key=True),
        schema="analytics.core",
    )
    events = Table(
        "events",
        metadata,
        Column("id", Integer, Identity(start=10, increment=2), primary_key=True),
        Column("account_id", Integer, ForeignKey(parent.c.id), nullable=False),
        Column("amount", NUMBER(12, 2), nullable=False),
        Column("payload", VARIANT()),
        Column("attrs", OBJECT()),
        Column("tags", ARRAY()),
        Column("created_ntz", TIMESTAMP_NTZ(6)),
        Column("created_ltz", TIMESTAMP_LTZ(3)),
        Column("created_tz", TIMESTAMP_TZ()),
        Column("label", String(64), comment="Event label"),
        schema="analytics.core",
        snowflake_cluster_by=["account_id", "created_ntz"],
        snowflake_data_retention_time_in_days=7,
        comment="Event table",
    )

    ddl_sql = str(CreateTable(events).compile(dialect=dialect))
    assert "CREATE TABLE analytics.core.events" in ddl_sql
    assert "IDENTITY(10, 2)" in ddl_sql
    assert "NUMBER(12, 2)" in ddl_sql
    assert "VARIANT" in ddl_sql
    assert "OBJECT" in ddl_sql
    assert "ARRAY" in ddl_sql
    assert "TIMESTAMP_NTZ(6)" in ddl_sql
    assert "TIMESTAMP_LTZ(3)" in ddl_sql
    assert "TIMESTAMP_TZ" in ddl_sql
    assert "VARCHAR(64)" in ddl_sql
    assert "CLUSTER BY (account_id, created_ntz)" in ddl_sql
    assert "DATA_RETENTION_TIME_IN_DAYS = 7" in ddl_sql
    assert "COMMENT = 'Event table'" in ddl_sql

    stmt = (
        select(events.c.id, events.c.label)
        .where(events.c.label.ilike("%alpha%"))
        .where(events.c.label.regexp_match("^a"))
        .limit(10)
        .offset(5)
    )
    compiled = stmt.compile(dialect=dialect)
    sql_text = str(compiled)
    assert "ILIKE :label_1" in sql_text
    assert "RLIKE :label_2" in sql_text
    assert "LIMIT :param_1 OFFSET :param_2" in sql_text

    resolved_num = resolve_snowflake_type(dialect.ischema_names, "NUMBER(18, 4)")
    assert isinstance(resolved_num, NUMBER)
    assert resolved_num.precision == 18
    assert resolved_num.scale == 4
    resolved_fixed = resolve_snowflake_type(dialect.ischema_names, "FIXED", numeric_precision=12, numeric_scale=2)
    assert isinstance(resolved_fixed, NUMBER)
    assert resolved_fixed.precision == 12
    assert resolved_fixed.scale == 2
    assert isinstance(resolve_snowflake_type(dialect.ischema_names, "VARIANT"), VARIANT)
    assert isinstance(resolve_snowflake_type(dialect.ischema_names, "OBJECT"), OBJECT)
    assert isinstance(resolve_snowflake_type(dialect.ischema_names, "ARRAY"), ARRAY)
    assert isinstance(resolve_snowflake_type(dialect.ischema_names, "TIMESTAMP_TZ(9)"), TIMESTAMP_TZ)

    json_table = Table("docs", metadata, Column("body", JSON))
    key_sql = str(select(json_table.c.body["user"]).compile(dialect=dialect, compile_kwargs={"literal_binds": True}))
    assert "GET_PATH(docs.body, 'user')" in key_sql
    idx_sql = str(select(json_table.c.body[0]).compile(dialect=dialect, compile_kwargs={"literal_binds": True}))
    assert "GET_PATH(docs.body, '[0]')" in idx_sql
    path_sql = str(
        select(json_table.c.body[("user", "roles", 1)].as_integer()).compile(
            dialect=dialect, compile_kwargs={"literal_binds": True}
        )
    )
    assert "CAST(GET_PATH(docs.body, 'user.roles[1]') AS INTEGER)" in path_sql

    preparer = SnowflakeIdentifierPreparer(dialect)
    assert preparer.quote("warehouse") == '"warehouse"'
    assert preparer.quote('my"col') == '"my""col"'
    assert preparer.quote_schema("analytics.core") == "analytics.core"
    with pytest.raises(exc.CompileError, match="control characters"):
        preparer.quote("bad\x00name")

    assert dialect.is_disconnect(RuntimeError("HTTP 503 Service Unavailable")) is True
    assert dialect.is_disconnect(RuntimeError("Session no longer exists")) is True
    assert dialect.is_disconnect(RuntimeError("SQL compilation error: syntax error")) is False


def test_snowflake_sqlalchemy_uppercase_reflection_and_missing_table_errors() -> None:
    """Verify Snowflake reflection normalizes uppercase INFORMATION_SCHEMA/SHOW keys and maps 002003 errors."""
    dialect = SyncSnowflakeDialect()
    dialect.default_schema_name = "PUBLIC"

    class _FakeMappingResult:
        def __init__(self, rows: list[dict[str, Any]]) -> None:
            self._rows = rows

        def mappings(self) -> "_FakeMappingResult":
            return self

        def all(self) -> list[dict[str, Any]]:
            return list(self._rows)

        def first(self) -> dict[str, Any] | None:
            return self._rows[0] if self._rows else None

    class _FakeReflectionConnection:
        def __init__(self, *, missing_table: bool = False) -> None:
            self.missing_table = missing_table

        def scalar(self, stmt: Any, params: Mapping[str, Any] | None = None) -> Any:
            _ = (stmt, params)
            return None if self.missing_table else 1

        def execute(self, stmt: Any, params: Mapping[str, Any] | None = None) -> _FakeMappingResult:
            _ = params
            sql = str(stmt).upper()
            if "INFORMATION_SCHEMA.COLUMNS" in sql:
                return _FakeMappingResult(
                    [
                        {
                            "COLUMN_NAME": "ID",
                            "DATA_TYPE": "FIXED",
                            "IS_NULLABLE": "NO",
                            "COLUMN_DEFAULT": None,
                            "CHARACTER_MAXIMUM_LENGTH": None,
                            "NUMERIC_PRECISION": 18,
                            "NUMERIC_SCALE": 0,
                            "IS_IDENTITY": "YES",
                            "IDENTITY_START": 1,
                            "IDENTITY_INCREMENT": 1,
                            "COMMENT": "primary id",
                        },
                        {
                            "COLUMN_NAME": "AMOUNT",
                            "DATA_TYPE": "NUMBER",
                            "IS_NULLABLE": "YES",
                            "COLUMN_DEFAULT": "0",
                            "CHARACTER_MAXIMUM_LENGTH": None,
                            "NUMERIC_PRECISION": 12,
                            "NUMERIC_SCALE": 2,
                            "IS_IDENTITY": "NO",
                            "IDENTITY_START": None,
                            "IDENTITY_INCREMENT": None,
                            "COMMENT": None,
                        },
                    ]
                )
            if "SELECT COMMENT FROM" in sql:
                return _FakeMappingResult([{"COMMENT": "orders table"}])
            if self.missing_table and sql.startswith("SHOW "):
                raise exc.ProgrammingError(sql, {}, RuntimeError("002003 (42S02): Object does not exist"))
            if sql.startswith("SHOW PRIMARY KEYS"):
                return _FakeMappingResult([{"COLUMN_NAME": "ID", "KEY_SEQUENCE": 1, "CONSTRAINT_NAME": "PK_ORDERS"}])
            if sql.startswith("SHOW IMPORTED KEYS"):
                return _FakeMappingResult(
                    [
                        {
                            "FK_NAME": "FK_ACCT",
                            "KEY_SEQUENCE": 1,
                            "FK_DATABASE_NAME": "SALES_DB",
                            "FK_SCHEMA_NAME": "PUBLIC",
                            "FK_COLUMN_NAME": "ACCOUNT_ID",
                            "PK_DATABASE_NAME": "CORE_DB",
                            "PK_SCHEMA_NAME": "DIM",
                            "PK_TABLE_NAME": "ACCOUNTS",
                            "PK_COLUMN_NAME": "ID",
                        }
                    ]
                )
            if sql.startswith("SHOW UNIQUE KEYS"):
                return _FakeMappingResult([{"COLUMN_NAME": "CODE", "KEY_SEQUENCE": 1, "CONSTRAINT_NAME": "UQ_CODE"}])
            return _FakeMappingResult([])

    conn = cast("Any", _FakeReflectionConnection())
    cols = dialect.get_columns(conn, "ORDERS")
    assert [c["name"] for c in cols] == ["ID", "AMOUNT"]
    assert cols[0]["nullable"] is False
    assert cols[0].get("autoincrement") is True
    assert cols[0].get("comment") == "primary id"
    assert isinstance(cols[0]["type"], NUMBER)
    assert cols[0]["type"].precision == 18
    assert cols[1]["nullable"] is True
    assert isinstance(cols[1]["type"], NUMBER)
    assert cols[1]["type"].scale == 2

    assert dialect.get_table_comment(conn, "ORDERS") == {"text": "orders table"}
    assert dialect.get_pk_constraint(conn, "ORDERS") == {"constrained_columns": ["ID"], "name": "PK_ORDERS"}
    fks = dialect.get_foreign_keys(conn, "ORDERS")
    assert fks == [
        {
            "name": "FK_ACCT",
            "constrained_columns": ["ACCOUNT_ID"],
            "referred_schema": "CORE_DB.DIM",
            "referred_table": "ACCOUNTS",
            "referred_columns": ["ID"],
        }
    ]
    assert dialect.get_unique_constraints(conn, "ORDERS") == [{"name": "UQ_CODE", "column_names": ["CODE"]}]

    missing_conn = cast("Any", _FakeReflectionConnection(missing_table=True))
    with pytest.raises(exc.NoSuchTableError):
        dialect.get_pk_constraint(missing_conn, "NO_SUCH_TBL")
    with pytest.raises(exc.NoSuchTableError):
        dialect.get_foreign_keys(missing_conn, "NO_SUCH_TBL")
    with pytest.raises(exc.NoSuchTableError):
        dialect.get_unique_constraints(missing_conn, "NO_SUCH_TBL")


def test_snowflake_sqlspec_config_driver_stores_and_helpers() -> None:
    """Verify SQLSpec Snowflake configs, drivers, data dictionaries, stores, and reconciler."""
    profile = driver_profile()
    assert profile.name == "vertebra_snowflake"
    assert profile.default_dialect == "snowflake"

    cfg_url = build_connection_config(
        {
            "url": "snowflake://alice:pw@xy12345/analytics/public?warehouse=WH",
            "share_pool": True,
        }
    )
    assert cfg_url.account == "xy12345"
    assert cfg_url.user == "alice"
    assert cfg_url.database == "analytics"
    assert cfg_url.schema == "public"

    cfg_override = build_connection_config(
        {
            "url": "snowflake://alice:pw@xy12345/analytics/public?warehouse=WH",
            "username": "bob",
            "share_pool": True,
        }
    )
    assert cfg_override.user == "bob"

    with pytest.raises(ImproperConfigurationError, match="Unsupported Snowflake pool/connection parameter"):
        build_connection_config({"account": "xy12345", "bogus": 1})

    assert quote_snowflake_identifier('analytics.public.my"tbl') == '"analytics"."public"."my""tbl"'
    assert split_snowflake_table_name("db.sch.tbl") == ("db", "sch", "tbl")
    assert qualify_snowflake_table(SnowflakeConfig(account="a", database="DB", schema="SCH"), "events") == (
        '"DB"."SCH"."events"'
    )
    assert is_snowflake_table_missing(
        RuntimeError("SQL compilation error: Object 'T' does not exist or not authorized")
    )

    sync_cfg = SnowflakeSyncConfig(
        connection_config={
            "account": "xy12345",
            "host": "https://custom.privatelink.snowflakecomputing.com",
            "warehouse": "WH",
            "database": "APP",
            "schema": "PUBLIC",
        }
    )
    derived_same_acct = sync_cfg.derive_pool(warehouse="WH_2")
    assert derived_same_acct.driver_config.host == "https://custom.privatelink.snowflakecomputing.com"
    derived_new_acct = sync_cfg.derive_pool(account="other_acct")
    assert derived_new_acct.driver_config.account == "other_acct"
    assert derived_new_acct.driver_config.host is None

    async_cfg = SnowflakeAsyncConfig(
        connection_config={"account": "xy12345", "warehouse": "WH", "database": "APP", "schema": "PUBLIC"}
    )
    assert sync_cfg.driver_type is SnowflakeSyncDriver
    assert async_cfg.driver_type is SnowflakeAsyncDriver
    assert SnowflakeSyncDriver._data_dictionary_cls is SnowflakeSyncDataDictionary
    assert SnowflakeAsyncDriver._data_dictionary_cls is SnowflakeAsyncDataDictionary

    events_store = SnowflakeEventQueueStore(sync_cfg)
    assert "CREATE TABLE IF NOT EXISTS" in events_store.create_statements()[0]
    assert "TIMESTAMP_TZ" in events_store.create_statements()[0]

    litestar_store = SnowflakeLitestarStore(sync_cfg)
    targets = litestar_store.get_schema_targets()
    assert len(targets) == 1
    assert "CREATE TABLE IF NOT EXISTS" in str(targets[0].create_statement)

    assert callable(reconcile)
    assert callable(downgrade)

    mapped = map_snowflake_exception(RuntimeError("001003: SQL compilation error"))
    assert mapped is not None
    assert type(mapped).__name__ == "SQLParsingError"

    class _CodedTimeoutError(Exception):
        error_code = "000604"
        sqlstate = "57014"

    assert isinstance(map_snowflake_exception(_CodedTimeoutError("timeout")), QueryTimeoutError)

    class _Hyt00Error(Exception):
        sqlstate = "HYT00"

    assert isinstance(map_snowflake_exception(_Hyt00Error("timed out")), QueryTimeoutError)
    assert isinstance(map_snowflake_exception(OperationalError("statement timed out")), QueryTimeoutError)

    sync_stateless = SnowflakeSyncDriver(SyncSnowflakeDriver(SnowflakeConfig(account="xy12345", token="tok")))
    with pytest.raises(DialectNotSupportedError):
        sync_stateless.begin()

    sync_dict = SnowflakeSyncDataDictionary()
    assert isinstance(sync_dict.list_available_features(), list)
    assert sync_dict.get_metadata_capabilities(None).dialect == "snowflake"


async def test_snowflake_async_data_dictionary_and_stateless_begin() -> None:
    """Verify SnowflakeAsyncDataDictionary queries and SnowflakeAsyncDriver stateless begin() mapping."""
    async_stateless = SnowflakeAsyncDriver(AsyncSnowflakeDriver(SnowflakeConfig(account="xy12345", token="tok")))
    with pytest.raises(DialectNotSupportedError):
        await async_stateless.begin()

    class _FakeAsyncDriver:
        async def select_value_or_none(self, query: Any, **kwargs: Any) -> Any:
            _ = (query, kwargs)
            return "8.12.1"

        async def select_one_or_none(self, query: Any, **kwargs: Any) -> Any:
            _ = (query, kwargs)
            return {"DATABASE_NAME": "ANALYTICS", "SCHEMA_NAME": "PUBLIC"}

        async def select(self, query: Any, **kwargs: Any) -> Sequence[dict[str, Any]]:
            _ = kwargs
            sql = str(getattr(query, "raw_sql", query)).upper()
            if "INFORMATION_SCHEMA.TABLES" in sql:
                return [{"table_name": "ORDERS", "schema_name": "PUBLIC", "table_type": "BASE TABLE"}]
            if "INFORMATION_SCHEMA.COLUMNS" in sql:
                return [
                    {
                        "column_name": "ID",
                        "data_type": "NUMBER",
                        "is_nullable": "NO",
                        "table_name": "ORDERS",
                        "schema_name": "PUBLIC",
                    }
                ]
            if "SHOW IMPORTED KEYS" in sql:
                return [
                    {
                        "fk_name": "FK_1",
                        "fk_table_name": "ORDERS",
                        "fk_column_name": "USER_ID",
                        "pk_table_name": "USERS",
                        "pk_column_name": "ID",
                    }
                ]
            return []

    async_dict = SnowflakeAsyncDataDictionary()
    assert isinstance(async_dict.list_available_features(), list)
    profile = await async_dict.get_metadata_capabilities(cast("Any", None))
    assert profile.dialect == "snowflake"

    fake_drv = _FakeAsyncDriver()
    ver = await async_dict.get_version(fake_drv)
    assert ver is not None
    assert (ver.major, ver.minor, ver.patch) == (8, 12, 1)
    assert isinstance(await async_dict.get_optimal_type(fake_drv, "json"), str)
    assert await async_dict.get_indexes(fake_drv, table="ORDERS", schema="PUBLIC") == []
    tables = await async_dict.get_tables(fake_drv, schema="PUBLIC")
    assert len(tables) == 1
    columns = await async_dict.get_columns(fake_drv, table="ORDERS", schema="PUBLIC")
    assert len(columns) == 1
    fks = await async_dict.get_foreign_keys(fake_drv, table="ORDERS", schema="PUBLIC")
    assert len(fks) == 1
