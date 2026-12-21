"""Cross-engine database, analytical, and cache driver contract conformance suite."""

import contextlib
import os
import sys
import time
import uuid
from collections.abc import AsyncIterator, Callable, Iterator, Mapping, Sequence
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, cast

import pyarrow as pa
import pyarrow.ipc as pa_ipc
import pytest
from msgspec import structs

import vertebra.db.adapters.datafusion.driver as datafusion_driver_mod
from vertebra._vertebra import BigQueryError, NotSupportedError, SpannerError
from vertebra.db import (
    ArrowCursor,
    AsyncDatabaseDriver,
    AsyncPipelineCapable,
    BaseDatabaseConfig,
    DatabaseError,
    DatabaseRegistry,
    IntegrityError,
    InterfaceError,
    NotFoundError,
    OperationalError,
    ProgrammingError,
    SyncDatabaseDriver,
    SyncPipelineCapable,
    provide_driver,
)
from vertebra.db.adapters.bigquery import (
    AsyncBigQueryDriver,
    BigQueryConfig,
    BigQueryCore,
    SyncBigQueryDriver,
)
from vertebra.db.adapters.databricks import (
    AsyncDatabricksDriver,
    DatabricksConfig,
    SyncDatabricksDriver,
)
from vertebra.db.adapters.datafusion import (
    DataFusionConfig,
    DataFusionEngine,
    TableRegistration,
)
from vertebra.db.adapters.db2 import (
    AsyncDB2Driver,
    DB2Config,
    SyncDB2Driver,
)
from vertebra.db.adapters.duckdb import (
    AsyncDuckDBDriver,
    DuckDBConfig,
    SyncDuckDBDriver,
)
from vertebra.db.adapters.mongodb import (
    AsyncMongoDBDriver,
    MongoDBConfig,
    SyncMongoDBDriver,
    bson_size,
    encode_bson,
)
from vertebra.db.adapters.mssql import (
    AsyncMSSQLDriver,
    MSSQLConfig,
    SyncMSSQLDriver,
)
from vertebra.db.adapters.mysql import (
    AsyncMySQLDriver,
    MySQLConfig,
    SyncMySQLDriver,
)
from vertebra.db.adapters.oracle import (
    AsyncOracleDriver,
    OracleConfig,
    SyncOracleDriver,
)
from vertebra.db.adapters.postgres import (
    AsyncPostgreSQLDriver,
    PgJSON,
    PostgreSQLConfig,
    SyncPostgreSQLDriver,
)
from vertebra.db.adapters.redis import (
    AsyncRedisDriver,
    RedisConfig,
    SyncRedisDriver,
)
from vertebra.db.adapters.spanner import (
    AsyncSpannerDriver,
    SpannerConfig,
    SpannerCore,
    SyncSpannerDriver,
)
from vertebra.db.adapters.sqlite import (
    AsyncSQLiteDriver,
    SQLiteConfig,
    SyncSQLiteDriver,
)
from vertebra.db.adapters.sybase import (
    AsyncSybaseDriver,
    SybaseConfig,
    SyncSybaseDriver,
)
from vertebra.db.adapters.valkey import (
    AsyncValkeyDriver,
    SyncValkeyDriver,
    ValkeyConfig,
)
from vertebra.typing import (
    FrozenBaseStruct,
    ImproperConfigurationError,
    MissingDependencyError,
    reset_dependency_cache,
)
from vertebra.utils.module_loader import ensure_module, import_optional
from vertebra.utils.serializers import decode_json, encode_json


class _RollbackSentinelError(RuntimeError):
    """Sentinel exception used to verify transaction rollback semantics."""


class ConformanceItemRow(FrozenBaseStruct, frozen=True, gc=False):
    """Typed row schema used to validate `schema_type` hydration across SQL drivers."""

    id: int
    """Primary key identifier."""
    label: str
    """Human-readable item label."""
    amount: int | None = None
    """Optional integer quantity."""


_ITEMS_DDL = "CREATE TABLE {table} (id BIGINT PRIMARY KEY, label TEXT NOT NULL, amount BIGINT)"

_TYPES_DDL = (
    "CREATE TABLE {table} ("
    "id BIGINT PRIMARY KEY, "
    "val_int BIGINT, "
    "val_float DOUBLE PRECISION, "
    "val_decimal TEXT, "
    "val_bool INTEGER, "
    "val_text TEXT, "
    "val_bytes BLOB, "
    "val_ts TEXT, "
    "val_json TEXT"
    ")"
)

_DUCKDB_ITEMS_DDL = "CREATE TABLE {table} (id BIGINT PRIMARY KEY, label VARCHAR NOT NULL, amount BIGINT)"

_DUCKDB_TYPES_DDL = (
    "CREATE TABLE {table} ("
    "id BIGINT PRIMARY KEY, "
    "val_int BIGINT, "
    "val_float DOUBLE, "
    "val_decimal DECIMAL(18, 4), "
    "val_bool BOOLEAN, "
    "val_text VARCHAR, "
    "val_bytes BLOB, "
    "val_ts TIMESTAMPTZ, "
    "val_json VARCHAR"
    ")"
)

_POSTGRES_TYPES_DDL = (
    "CREATE TABLE {table} ("
    "id BIGINT PRIMARY KEY, "
    "val_int BIGINT, "
    "val_float DOUBLE PRECISION, "
    "val_decimal NUMERIC(18, 4), "
    "val_bool BOOLEAN, "
    "val_text TEXT, "
    "val_bytes BYTEA, "
    "val_ts TIMESTAMPTZ, "
    "val_json JSONB"
    ")"
)

_MYSQL_ITEMS_DDL = "CREATE TABLE {table} (id BIGINT PRIMARY KEY, label VARCHAR(255) NOT NULL, amount BIGINT)"

_MYSQL_TYPES_DDL = (
    "CREATE TABLE {table} ("
    "id BIGINT PRIMARY KEY, "
    "val_int BIGINT, "
    "val_float DOUBLE, "
    "val_decimal DECIMAL(20, 4), "
    "val_bool BOOLEAN, "
    "val_text TEXT, "
    "val_bytes BLOB, "
    "val_ts DATETIME(6), "
    "val_json JSON"
    ")"
)

_BIGQUERY_ITEMS_DDL = "CREATE TABLE {table} (id INT64, label STRING NOT NULL, amount INT64)"

_BIGQUERY_TYPES_DDL = (
    "CREATE TABLE {table} ("
    "id INT64, "
    "val_int INT64, "
    "val_float FLOAT64, "
    "val_decimal NUMERIC, "
    "val_bool BOOL, "
    "val_text STRING, "
    "val_bytes BYTES, "
    "val_ts TIMESTAMP, "
    "val_json JSON"
    ")"
)

_DATABRICKS_ITEMS_DDL = "CREATE TABLE {table} (id BIGINT, label STRING NOT NULL, amount BIGINT)"

_DATABRICKS_TYPES_DDL = (
    "CREATE TABLE {table} ("
    "id BIGINT, "
    "val_int BIGINT, "
    "val_float DOUBLE, "
    "val_decimal DECIMAL(18, 4), "
    "val_bool BOOLEAN, "
    "val_text STRING, "
    "val_bytes BINARY, "
    "val_ts TIMESTAMP, "
    "val_json STRING"
    ")"
)

_SPANNER_ITEMS_DDL = (
    "CREATE TABLE {table} (id INT64 NOT NULL, label STRING(MAX) NOT NULL, amount INT64) PRIMARY KEY (id)"
)

_SPANNER_TYPES_DDL = (
    "CREATE TABLE {table} ("
    "id INT64 NOT NULL, "
    "val_int INT64, "
    "val_float FLOAT64, "
    "val_decimal NUMERIC, "
    "val_bool BOOL, "
    "val_text STRING(MAX), "
    "val_bytes BYTES(MAX), "
    "val_ts TIMESTAMP, "
    "val_json JSON"
    ") PRIMARY KEY (id)"
)

_MSSQL_ITEMS_DDL = "CREATE TABLE {table} (id BIGINT PRIMARY KEY, label NVARCHAR(255) NOT NULL, amount BIGINT)"

_MSSQL_TYPES_DDL = (
    "CREATE TABLE {table} ("
    "id BIGINT PRIMARY KEY, "
    "val_int BIGINT, "
    "val_float FLOAT, "
    "val_decimal DECIMAL(38, 4), "
    "val_bool BIT, "
    "val_text NVARCHAR(MAX), "
    "val_bytes VARBINARY(MAX), "
    "val_ts DATETIMEOFFSET, "
    "val_json NVARCHAR(MAX)"
    ")"
)

_SYBASE_ITEMS_DDL = "CREATE TABLE {table} (id BIGINT PRIMARY KEY, label UNIVARCHAR(255) NOT NULL, amount BIGINT NULL)"

_SYBASE_TYPES_DDL = (
    "CREATE TABLE {table} ("
    "id BIGINT PRIMARY KEY, "
    "val_int BIGINT NULL, "
    "val_float FLOAT NULL, "
    "val_decimal NUMERIC(18, 4) NULL, "
    "val_bool BIT DEFAULT 0 NOT NULL, "
    "val_text UNIVARCHAR(255) NULL, "
    "val_bytes VARBINARY(255) NULL, "
    "val_ts BIGDATETIME NULL, "
    "val_json VARCHAR(1000) NULL"
    ")"
)

_ORACLE_ITEMS_DDL = "CREATE TABLE {table} (id NUMBER(19) PRIMARY KEY, label VARCHAR2(255) NOT NULL, amount NUMBER(19))"

_ORACLE_TYPES_DDL = (
    "CREATE TABLE {table} ("
    "id NUMBER(19) PRIMARY KEY, "
    "val_int NUMBER(19), "
    "val_float BINARY_DOUBLE, "
    "val_decimal NUMBER(18, 6), "
    "val_bool BOOLEAN, "
    "val_text CLOB, "
    "val_bytes RAW(2000), "
    "val_ts TIMESTAMP WITH TIME ZONE, "
    "val_json JSON"
    ")"
)

_DB2_ITEMS_DDL = "CREATE TABLE {table} (id BIGINT NOT NULL PRIMARY KEY, label VARCHAR(255) NOT NULL, amount BIGINT)"

_DB2_TYPES_DDL = (
    "CREATE TABLE {table} ("
    "id BIGINT NOT NULL PRIMARY KEY, "
    "val_int BIGINT, "
    "val_float DOUBLE, "
    "val_decimal DECIMAL(18, 4), "
    "val_bool BOOLEAN, "
    "val_text VARCHAR(255), "
    "val_bytes VARBINARY(2048), "
    "val_ts TIMESTAMP, "
    "val_json VARCHAR(4000)"
    ")"
)


class EngineConformanceSpec(FrozenBaseStruct, frozen=True, gc=False):
    """Declarative specification for a synchronous/asynchronous SQL or analytical adapter pair."""

    engine: str
    """Canonical adapter identifier (`sqlite`, `postgres`, `oracle`, `mysql`, `mssql`, `db2`, `duckdb`, `bigquery`, `databricks`, `spanner`)."""
    config_cls: type[BaseDatabaseConfig]
    """Adapter configuration struct subclassing `BaseDatabaseConfig`."""
    sync_driver_cls: type[SyncDatabaseDriver[Any]]
    """Paired synchronous driver subclassing `SyncDatabaseDriver`."""
    async_driver_cls: type[AsyncDatabaseDriver[Any]]
    """Paired asynchronous driver subclassing `AsyncDatabaseDriver`."""
    sample_url: str
    """Canonical DSN URL parsed by `DatabaseRegistry.parse_url` and `config_cls.from_url`."""
    probe_sql: str = "SELECT 1"
    """Connectivity probe statement returning integer `1`."""
    placeholder_style: str = "qmark"
    """Positional placeholder syntax (`qmark`, `dollar`, `colon`, `at_p`, `at_upper_p`)."""
    items_ddl: str = _ITEMS_DDL
    """Engine-specific DDL template provisioning the conformance items table."""
    types_ddl: str = _TYPES_DDL
    """Engine-specific DDL template provisioning the conformance types table."""
    items_table: str = "vtb_conformance_items"
    """Per-test items table name rendered into `items_ddl`."""
    types_table: str = "vtb_conformance_types"
    """Per-test types table name rendered into `types_ddl`."""
    supports_pipeline: bool = False
    """Whether the driver pair implements `SyncPipelineCapable` and `AsyncPipelineCapable`."""
    duplicate_or_constraint_sql: tuple[str, tuple[Any, ...]] | None = None
    """Optional `(sql, params)` statement triggering a constraint error when primary keys are unenforced."""
    constraint_error_types: tuple[type[DatabaseError], ...] = (IntegrityError,)
    """Typed `DatabaseError` subclasses expected on primary-key or `NOT NULL` constraint violations."""
    invalid_sql_error_types: tuple[type[DatabaseError], ...] = (ProgrammingError, OperationalError)
    """Typed `DatabaseError` subclasses expected when querying a nonexistent relation."""
    native_extension_module: str | None = None
    """Compiled native Rust PyO3 extension module required for live wire execution, if any."""
    env_dsn_vars: tuple[str, ...] = ()
    """Environment variable names providing live external or emulator DSNs."""
    container_fixture: str | None = None
    """Optional `pytest-databases` configuration fixture in `conftest.py` used when `VERTEBRA_CONFORMANCE_DOCKER=1`."""

    def render_items_ddl(self) -> str:
        """Render the engine-specific items table DDL using `self.items_table`."""
        return self.items_ddl.format(table=self.items_table)

    def render_types_ddl(self) -> str:
        """Render the engine-specific types table DDL using `self.types_table`."""
        return self.types_ddl.format(table=self.types_table)

    def bind_scalar_case(self, type_case: "ScalarTypeCase") -> Any:
        """Encode `type_case.input_value` for engines requiring explicit `JSON` parameter descriptors."""
        if self.engine in {"bigquery", "spanner"} and type_case.comparison_kind == "json":
            return {"type": "JSON", "value": encode_json(type_case.input_value)}
        if self.engine == "postgres" and type_case.comparison_kind == "json":
            return PgJSON(type_case.input_value)
        return type_case.input_value

    def typed_null_int64(self) -> Any:
        """Return an engine-appropriate `NULL` parameter value targeting a nullable `INT64` / `BIGINT` column."""
        if self.engine in {"bigquery", "spanner"}:
            return {"type": "INT64", "value": None}
        return None

    def format_sql(self, sql: str) -> str:
        """Rewrite `?` placeholders outside quoted literals into this engine's `placeholder_style`."""
        if self.placeholder_style == "qmark":
            return sql
        out: list[str] = []
        param_index = 0
        idx = 0
        length = len(sql)
        while idx < length:
            ch = sql[idx]
            if ch in {"'", '"'}:
                quote = ch
                out.append(ch)
                idx += 1
                while idx < length:
                    cur = sql[idx]
                    out.append(cur)
                    if cur == quote:
                        if idx + 1 < length and sql[idx + 1] == quote:
                            out.append(sql[idx + 1])
                            idx += 2
                            continue
                        idx += 1
                        break
                    idx += 1
                continue
            if ch == "?":
                param_index += 1
                if self.placeholder_style == "dollar":
                    out.append(f"${param_index}")
                elif self.placeholder_style == "colon":
                    out.append(f":{param_index}")
                elif self.placeholder_style == "at_p":
                    out.append(f"@p{param_index}")
                elif self.placeholder_style == "at_upper_p":
                    out.append(f"@P{param_index}")
                else:
                    msg = f"Unsupported placeholder_style: {self.placeholder_style!r}"
                    raise ValueError(msg)
                idx += 1
                continue
            out.append(ch)
            idx += 1
        return "".join(out)


class ScalarTypeCase(FrozenBaseStruct, frozen=True, gc=False):
    """Parameterized scalar or structured bind-and-decode test case."""

    name: str
    """Short pytest parameter identifier."""
    column: str
    """Target column in `vtb_conformance_types`."""
    input_value: Any
    """Python value bound as a query parameter."""
    value_type: type[Any] | None
    """Optional `value_type` passed to `select_value`."""
    comparison_kind: str
    """Assertion mode (`null`, `exact`, `float`, `bool`, `bytes`, `datetime`, `json`)."""


class CacheConformanceSpec(FrozenBaseStruct, frozen=True, gc=False):
    """Declarative specification for a RESP3 cache adapter pair."""

    engine: str
    """Cache adapter identifier (`redis` or `valkey`)."""
    config_cls: type[Any]
    """Configuration class (`RedisConfig` or `ValkeyConfig`)."""
    sync_driver_cls: type[Any]
    """Synchronous RESP3 driver class."""
    async_driver_cls: type[Any]
    """Asynchronous RESP3 driver class."""
    tcp_url: str
    """Canonical TCP URL used to verify URL parsing and shared pool keys."""
    env_dsn_vars: tuple[str, ...] = ()
    """Environment variables holding a live server URL, checked in order."""
    container_fixture: str | None = None
    """Optional `pytest-databases` configuration fixture in `conftest.py` used when `VERTEBRA_CONFORMANCE_DOCKER=1`."""
    native_extension_module: str | None = None
    """Optional native PyO3 extension module required for live conformance."""


class DocumentConformanceSpec(FrozenBaseStruct, frozen=True, gc=False):
    """Declarative specification for a non-SQL document database adapter pair."""

    engine: str
    """Document adapter identifier (`mongodb`)."""
    config_cls: type[Any]
    """Configuration class (`MongoDBConfig`)."""
    sync_driver_cls: type[Any]
    """Synchronous document driver class."""
    async_driver_cls: type[Any]
    """Asynchronous document driver class."""
    tcp_url: str
    """Canonical TCP URL used to verify URL parsing and shared pool keys."""
    srv_url: str
    """Canonical SRV URL used to verify URL parsing and shared pool keys."""
    env_dsn_vars: tuple[str, ...] = ()
    """Environment variables holding a live server URL, checked in order."""
    container_fixture: str | None = None
    """Optional `pytest-databases` configuration fixture in `conftest.py` used when `VERTEBRA_CONFORMANCE_DOCKER=1`."""
    native_extension_module: str | None = None
    """Optional native PyO3 extension module required for live conformance."""


class _StubDataFusionFrame:
    """Minimal DataFusion DataFrame stand-in returning a registered `pyarrow.Table`."""

    def __init__(self, table: pa.Table) -> None:
        self._table = table

    def to_arrow_table(self) -> pa.Table:
        """Return the underlying `pyarrow.Table`."""
        return self._table


class _StubDataFusionSessionContext:
    """In-process session context double exercising `DataFusionEngine` table registration and Arrow execution."""

    def __init__(self) -> None:
        self.registered: dict[str, pa.Table] = {}

    def register_table(self, name: str, table: pa.Table) -> None:
        """Record a normalized `pyarrow.Table` under `name`."""
        self.registered[name] = table

    def sql(self, query: str) -> _StubDataFusionFrame:
        """Return the first registered table referenced in `query`."""
        for name, table in self.registered.items():
            if name in query:
                return _StubDataFusionFrame(table)
        msg = f"No registered table matched query: {query!r}"
        raise KeyError(msg)


ENGINE_SPECS: tuple[EngineConformanceSpec, ...] = (
    EngineConformanceSpec(
        engine="sqlite",
        config_cls=SQLiteConfig,
        sync_driver_cls=SyncSQLiteDriver,
        async_driver_cls=AsyncSQLiteDriver,
        sample_url="sqlite:////tmp/vtb_conformance_sample.sqlite3",
        placeholder_style="qmark",
        supports_pipeline=True,
        native_extension_module="vertebra.db.adapters.sqlite._native",
    ),
    EngineConformanceSpec(
        engine="postgres",
        config_cls=PostgreSQLConfig,
        sync_driver_cls=SyncPostgreSQLDriver,
        async_driver_cls=AsyncPostgreSQLDriver,
        sample_url="postgresql://vtb:secret@127.0.0.1:5432/vtb",
        placeholder_style="dollar",
        types_ddl=_POSTGRES_TYPES_DDL,
        supports_pipeline=True,
        native_extension_module="vertebra.db.adapters.postgres._native",
        env_dsn_vars=("VERTEBRA_CONFORMANCE_POSTGRES_DSN",),
        container_fixture="vtb_postgres_config",
    ),
    EngineConformanceSpec(
        engine="oracle",
        config_cls=OracleConfig,
        sync_driver_cls=SyncOracleDriver,
        async_driver_cls=AsyncOracleDriver,
        sample_url="oracle://system:secret@127.0.0.1:1521/FREEPDB1",
        probe_sql="SELECT 1 FROM DUAL",
        placeholder_style="colon",
        items_ddl=_ORACLE_ITEMS_DDL,
        types_ddl=_ORACLE_TYPES_DDL,
        supports_pipeline=True,
        native_extension_module="vertebra.db.adapters.oracle._native",
        env_dsn_vars=("VERTEBRA_CONFORMANCE_ORACLE_DSN",),
        container_fixture="vtb_oracle_config",
    ),
    EngineConformanceSpec(
        engine="mysql",
        config_cls=MySQLConfig,
        sync_driver_cls=SyncMySQLDriver,
        async_driver_cls=AsyncMySQLDriver,
        sample_url="mysql://vtb:secret@127.0.0.1:3306/vtb",
        placeholder_style="qmark",
        items_ddl=_MYSQL_ITEMS_DDL,
        types_ddl=_MYSQL_TYPES_DDL,
        supports_pipeline=True,
        native_extension_module="vertebra.db.adapters.mysql._native",
        env_dsn_vars=("VERTEBRA_CONFORMANCE_MYSQL_DSN",),
        container_fixture="vtb_mysql_config",
    ),
    EngineConformanceSpec(
        engine="mariadb",
        config_cls=MySQLConfig,
        sync_driver_cls=SyncMySQLDriver,
        async_driver_cls=AsyncMySQLDriver,
        sample_url="mariadb://vtb:secret@127.0.0.1:3306/vtb",
        placeholder_style="qmark",
        items_ddl=_MYSQL_ITEMS_DDL,
        types_ddl=_MYSQL_TYPES_DDL,
        supports_pipeline=True,
        native_extension_module="vertebra.db.adapters.mysql._native",
        env_dsn_vars=("VERTEBRA_CONFORMANCE_MARIADB_DSN",),
        container_fixture="vtb_mariadb_config",
    ),
    EngineConformanceSpec(
        engine="mssql",
        config_cls=MSSQLConfig,
        sync_driver_cls=SyncMSSQLDriver,
        async_driver_cls=AsyncMSSQLDriver,
        sample_url="mssql://sa:secret@127.0.0.1:1433/master",
        placeholder_style="at_upper_p",
        items_ddl=_MSSQL_ITEMS_DDL,
        types_ddl=_MSSQL_TYPES_DDL,
        supports_pipeline=True,
        native_extension_module="vertebra.db.adapters.mssql._native",
        env_dsn_vars=("VERTEBRA_CONFORMANCE_MSSQL_DSN",),
        container_fixture="vtb_mssql_config",
    ),
    EngineConformanceSpec(
        engine="db2",
        config_cls=DB2Config,
        sync_driver_cls=SyncDB2Driver,
        async_driver_cls=AsyncDB2Driver,
        sample_url="db2://db2inst1:secret@127.0.0.1:50000/testdb",
        probe_sql="SELECT 1 FROM SYSIBM.SYSDUMMY1",
        placeholder_style="qmark",
        items_ddl=_DB2_ITEMS_DDL,
        types_ddl=_DB2_TYPES_DDL,
        supports_pipeline=False,
        native_extension_module="vertebra.db.adapters.db2._native",
        env_dsn_vars=("VERTEBRA_CONFORMANCE_DB2_DSN",),
        container_fixture="vtb_db2_config",
    ),
    EngineConformanceSpec(
        engine="sybase",
        config_cls=SybaseConfig,
        sync_driver_cls=SyncSybaseDriver,
        async_driver_cls=AsyncSybaseDriver,
        sample_url="sybase://sa:secret@127.0.0.1:5000/master",
        placeholder_style="qmark",
        items_ddl=_SYBASE_ITEMS_DDL,
        types_ddl=_SYBASE_TYPES_DDL,
        supports_pipeline=False,
        native_extension_module="vertebra.db.adapters.sybase._native",
        env_dsn_vars=("VERTEBRA_CONFORMANCE_SYBASE_DSN",),
        container_fixture="vtb_sybase_config",
    ),
    EngineConformanceSpec(
        engine="duckdb",
        config_cls=DuckDBConfig,
        sync_driver_cls=SyncDuckDBDriver,
        async_driver_cls=AsyncDuckDBDriver,
        sample_url="duckdb:////tmp/vtb_conformance_sample.duckdb",
        placeholder_style="qmark",
        items_ddl=_DUCKDB_ITEMS_DDL,
        types_ddl=_DUCKDB_TYPES_DDL,
        supports_pipeline=True,
        native_extension_module="vertebra.db.adapters.duckdb._native",
    ),
    EngineConformanceSpec(
        engine="bigquery",
        config_cls=BigQueryConfig,
        sync_driver_cls=SyncBigQueryDriver,
        async_driver_cls=AsyncBigQueryDriver,
        sample_url="bigquery://test-project/test_dataset?location=US",
        placeholder_style="qmark",
        items_ddl=_BIGQUERY_ITEMS_DDL,
        types_ddl=_BIGQUERY_TYPES_DDL,
        duplicate_or_constraint_sql=(
            "INSERT INTO {table} (id, label, amount) VALUES (?, ?, ?)",
            (1, None, 20),
        ),
        constraint_error_types=(BigQueryError,),
        invalid_sql_error_types=(BigQueryError,),
        native_extension_module="vertebra.db.adapters.bigquery._native",
        env_dsn_vars=("VERTEBRA_CONFORMANCE_BIGQUERY_DSN",),
    ),
    EngineConformanceSpec(
        engine="databricks",
        config_cls=DatabricksConfig,
        sync_driver_cls=SyncDatabricksDriver,
        async_driver_cls=AsyncDatabricksDriver,
        sample_url="databricks://example.cloud.databricks.com/main/default?http_path=/sql/1.0/endpoints/abc123",
        placeholder_style="qmark",
        items_ddl=_DATABRICKS_ITEMS_DDL,
        types_ddl=_DATABRICKS_TYPES_DDL,
        constraint_error_types=(IntegrityError, DatabaseError),
        invalid_sql_error_types=(ProgrammingError, OperationalError),
        native_extension_module="vertebra.db.adapters.databricks._native",
        env_dsn_vars=("VERTEBRA_CONFORMANCE_DATABRICKS_DSN",),
    ),
    EngineConformanceSpec(
        engine="spanner",
        config_cls=SpannerConfig,
        sync_driver_cls=SyncSpannerDriver,
        async_driver_cls=AsyncSpannerDriver,
        sample_url="spanner://projects/test-project/instances/test-instance/databases/test-db",
        placeholder_style="at_p",
        items_ddl=_SPANNER_ITEMS_DDL,
        types_ddl=_SPANNER_TYPES_DDL,
        constraint_error_types=(SpannerError,),
        invalid_sql_error_types=(SpannerError,),
        native_extension_module="vertebra.db.adapters.spanner._native",
        env_dsn_vars=("VERTEBRA_CONFORMANCE_SPANNER_DSN", "SPANNER_EMULATOR_HOST"),
    ),
)

SCALAR_TYPE_CASES: tuple[ScalarTypeCase, ...] = (
    ScalarTypeCase(
        name="null",
        column="val_text",
        input_value=None,
        value_type=None,
        comparison_kind="null",
    ),
    ScalarTypeCase(
        name="int64",
        column="val_int",
        input_value=(1 << 40) + 7,
        value_type=int,
        comparison_kind="exact",
    ),
    ScalarTypeCase(
        name="float64",
        column="val_float",
        input_value=3.141592653589793,
        value_type=float,
        comparison_kind="float",
    ),
    ScalarTypeCase(
        name="decimal",
        column="val_decimal",
        input_value=Decimal("12345.6789"),
        value_type=Decimal,
        comparison_kind="exact",
    ),
    ScalarTypeCase(
        name="bool_true",
        column="val_bool",
        input_value=True,
        value_type=bool,
        comparison_kind="bool",
    ),
    ScalarTypeCase(
        name="bool_false",
        column="val_bool",
        input_value=False,
        value_type=bool,
        comparison_kind="bool",
    ),
    ScalarTypeCase(
        name="utf8_text",
        column="val_text",
        input_value="Vertebra 脊椎 🚀 café",
        value_type=str,
        comparison_kind="exact",
    ),
    ScalarTypeCase(
        name="binary_bytes",
        column="val_bytes",
        input_value=b"\x00\x01\xfe\xffvtb",
        value_type=bytes,
        comparison_kind="bytes",
    ),
    ScalarTypeCase(
        name="tz_datetime",
        column="val_ts",
        input_value=datetime(2026, 11, 4, 20, 30, 15, tzinfo=UTC),
        value_type=datetime,
        comparison_kind="datetime",
    ),
    ScalarTypeCase(
        name="json_dict",
        column="val_json",
        input_value={"nested": [1, True], "tag": "vtb"},
        value_type=None,
        comparison_kind="json",
    ),
    ScalarTypeCase(
        name="json_list",
        column="val_json",
        input_value=["alpha", 42, {"ok": True}],
        value_type=None,
        comparison_kind="json",
    ),
)

CACHE_ENGINE_SPECS: tuple[CacheConformanceSpec, ...] = (
    CacheConformanceSpec(
        engine="redis",
        config_cls=RedisConfig,
        sync_driver_cls=SyncRedisDriver,
        async_driver_cls=AsyncRedisDriver,
        tcp_url="redis://127.0.0.1:6379/2",
        env_dsn_vars=("VERTEBRA_CONFORMANCE_REDIS_DSN",),
        container_fixture="vtb_redis_config",
        native_extension_module="vertebra.db.adapters.redis._native",
    ),
    CacheConformanceSpec(
        engine="valkey",
        config_cls=ValkeyConfig,
        sync_driver_cls=SyncValkeyDriver,
        async_driver_cls=AsyncValkeyDriver,
        tcp_url="valkey://127.0.0.1:6379/2",
        env_dsn_vars=("VERTEBRA_CONFORMANCE_VALKEY_DSN",),
        container_fixture="vtb_valkey_config",
        native_extension_module="vertebra.db.adapters.valkey._native",
    ),
)

DOCUMENT_ENGINE_SPECS: tuple[DocumentConformanceSpec, ...] = (
    DocumentConformanceSpec(
        engine="mongodb",
        config_cls=MongoDBConfig,
        sync_driver_cls=SyncMongoDBDriver,
        async_driver_cls=AsyncMongoDBDriver,
        tcp_url="mongodb://127.0.0.1:27017/vtb_conformance",
        srv_url="mongodb+srv://cluster.example.net/vtb_conformance?retryWrites=false",
        env_dsn_vars=("VERTEBRA_CONFORMANCE_MONGODB_DSN",),
        container_fixture="vtb_mongodb_config",
        native_extension_module="vertebra.db.adapters.mongodb._native",
    ),
)


_CONFORMANCE_DOCKER_ENV = "VERTEBRA_CONFORMANCE_DOCKER"
POSTGRES_CONFORMANCE_VERSIONS: tuple[str, ...] = ("14", "15", "16", "17", "18", "19")


def _parse_conformance_env_filter(env: Mapping[str, str], key: str) -> tuple[str, ...]:
    """Return stripped non-empty comma-separated filter tokens from ``env[key]``."""
    return tuple(token.strip() for token in env.get(key, "").split(",") if token.strip())


def _expand_live_engine_variants(
    specs: Sequence[EngineConformanceSpec],
    *,
    env: Mapping[str, str] | None = None,
) -> list[tuple[str, EngineConformanceSpec]]:
    """Expand ``postgres`` across selected major versions `14`–`19` and honor env engine filters."""
    resolved_env = os.environ if env is None else env
    selected_engines = _parse_conformance_env_filter(resolved_env, "VERTEBRA_CONFORMANCE_ENGINES")
    selected_pg_versions = _parse_conformance_env_filter(resolved_env, "VERTEBRA_CONFORMANCE_POSTGRES_VERSION")
    unknown_versions = [v for v in selected_pg_versions if v not in POSTGRES_CONFORMANCE_VERSIONS]
    if unknown_versions:
        msg = f"Unsupported VERTEBRA_CONFORMANCE_POSTGRES_VERSION entries: {unknown_versions}"
        raise ValueError(msg)

    variants: list[tuple[str, EngineConformanceSpec]] = []
    for spec in specs:
        if selected_engines and spec.engine not in selected_engines:
            continue
        if spec.engine != "postgres":
            variants.append((spec.engine, spec))
            continue
        versions = (
            tuple(v for v in POSTGRES_CONFORMANCE_VERSIONS if v in selected_pg_versions)
            if selected_pg_versions
            else POSTGRES_CONFORMANCE_VERSIONS
        )
        for version in versions:
            versioned_spec = structs.replace(
                spec,
                env_dsn_vars=(f"VERTEBRA_CONFORMANCE_POSTGRES_{version}_DSN", *spec.env_dsn_vars),
                container_fixture=f"vtb_postgres_{version}_config",
            )
            variants.append((f"postgres-{version}", versioned_spec))
    return variants


def _build_live_engine_params(
    specs: Sequence[EngineConformanceSpec] = ENGINE_SPECS,
    *,
    env: Mapping[str, str] | None = None,
) -> list[Any]:
    """Build fixture parameters with stable IDs for all expanded engine variants.

    Args:
        specs: Engine specs to parametrize.
        env: Optional environment mapping overriding ``VERTEBRA_CONFORMANCE_ENGINES`` and PostgreSQL version filters.

    Returns:
        One ``pytest.param`` per spec variant with stable parameter IDs.
    """
    return [pytest.param(spec, id=param_id) for param_id, spec in _expand_live_engine_variants(specs, env=env)]


def _require_native_module(spec: EngineConformanceSpec) -> None:
    """Skip locally, or fail under Docker conformance, when the native module is missing.

    Args:
        spec: Engine spec whose ``native_extension_module`` is checked.

    Raises:
        pytest.skip.Exception: When the module is missing and ``VERTEBRA_CONFORMANCE_DOCKER`` is not ``"1"``.
        pytest.fail.Exception: When the module is missing and ``VERTEBRA_CONFORMANCE_DOCKER`` is ``"1"``.
    """
    if spec.native_extension_module is None:
        return
    try:
        ensure_module(spec.native_extension_module)
    except MissingDependencyError:
        reason = f"{spec.engine} conformance requires the {spec.native_extension_module} native module"
        if os.environ.get(_CONFORMANCE_DOCKER_ENV) == "1":
            pytest.fail(reason, pytrace=False)
        pytest.skip(reason)


def _resolve_live_config(
    spec: EngineConformanceSpec,
    tmp_path: Path,
    request: pytest.FixtureRequest,
) -> BaseDatabaseConfig:
    """Resolve a live configuration for ``spec``, checking its native module before credential skips."""
    _require_native_module(spec)
    if spec.engine == "sqlite":
        db_path = tmp_path / "vtb_conformance.sqlite3"
        return SQLiteConfig.from_url(f"sqlite:///{db_path}")
    if spec.engine == "duckdb":
        db_path = tmp_path / "vtb_conformance.duckdb"
        return DuckDBConfig.from_url(f"duckdb:///{db_path}")
    if spec.engine == "bigquery":
        dsn = os.environ.get("VERTEBRA_CONFORMANCE_BIGQUERY_DSN", "").strip()
        if not dsn:
            pytest.skip("BigQuery conformance requires VERTEBRA_CONFORMANCE_BIGQUERY_DSN")
        return BigQueryConfig.from_url(dsn)
    if spec.engine == "databricks":
        dsn = os.environ.get("VERTEBRA_CONFORMANCE_DATABRICKS_DSN", "").strip()
        if not dsn:
            pytest.skip("Databricks conformance requires VERTEBRA_CONFORMANCE_DATABRICKS_DSN")
        return DatabricksConfig.from_url(dsn)
    if spec.engine == "spanner":
        dsn = os.environ.get("VERTEBRA_CONFORMANCE_SPANNER_DSN", "").strip()
        emulator = os.environ.get("SPANNER_EMULATOR_HOST", "").strip()
        if not dsn and not emulator:
            pytest.skip("Spanner conformance requires VERTEBRA_CONFORMANCE_SPANNER_DSN or SPANNER_EMULATOR_HOST")
        resolved_dsn = dsn or (
            f"spanner://projects/test-project/instances/test-instance/databases/test-db?endpoint=http://{emulator}"
        )
        return SpannerConfig.from_url(resolved_dsn)
    for env_key in spec.env_dsn_vars:
        env_dsn = os.environ.get(env_key, "").strip()
        if env_dsn:
            return spec.config_cls.from_url(env_dsn)
    selected_engines = _parse_conformance_env_filter(os.environ, "VERTEBRA_CONFORMANCE_ENGINES")
    if spec.container_fixture is not None and (
        os.environ.get(_CONFORMANCE_DOCKER_ENV) == "1" or spec.engine in selected_engines
    ):
        fixture_cfg = request.getfixturevalue(spec.container_fixture)
        assert isinstance(fixture_cfg, BaseDatabaseConfig)
        return fixture_cfg
    if spec.engine == "mysql":
        mysql_mod = ensure_module("vertebra.db.adapters.mysql._native", package="vertebra-core[mysql]", extra="mysql")
        loopback_server = mysql_mod.MySQLWireTestServer()
        request.addfinalizer(loopback_server.close)
        return MySQLConfig.from_url(loopback_server.dsn)
    if spec.engine == "mariadb":
        pytest.skip("MariaDB conformance requires VERTEBRA_CONFORMANCE_MARIADB_DSN or VERTEBRA_CONFORMANCE_DOCKER=1")
    if spec.engine == "mssql":
        pytest.skip("MSSQL conformance requires VERTEBRA_CONFORMANCE_MSSQL_DSN or VERTEBRA_CONFORMANCE_DOCKER=1")
    if spec.engine == "sybase":
        pytest.skip("Sybase conformance requires VERTEBRA_CONFORMANCE_SYBASE_DSN or VERTEBRA_CONFORMANCE_DOCKER=1")
    if spec.engine == "oracle":
        pytest.skip("Oracle conformance requires VERTEBRA_CONFORMANCE_ORACLE_DSN or VERTEBRA_CONFORMANCE_DOCKER=1")
    if spec.engine == "db2":
        pytest.skip("Db2 conformance requires VERTEBRA_CONFORMANCE_DB2_DSN or VERTEBRA_CONFORMANCE_DOCKER=1")
    if spec.engine == "postgres":
        pytest.skip(f"PostgreSQL conformance requires {' or '.join(spec.env_dsn_vars)} or {_CONFORMANCE_DOCKER_ENV}=1")
    return spec.config_cls.from_url(spec.sample_url)


def _assert_scalar_case_value(type_case: ScalarTypeCase, actual: Any) -> None:
    """Assert that `actual` decoded from the driver matches `type_case`."""
    if type_case.comparison_kind == "null":
        assert actual is None
        return
    if type_case.comparison_kind == "float":
        assert isinstance(actual, float)
        assert actual == pytest.approx(type_case.input_value)
        return
    if type_case.comparison_kind == "bool":
        assert isinstance(actual, bool)
        assert actual is type_case.input_value
        return
    if type_case.comparison_kind == "bytes":
        assert isinstance(actual, bytes)
        assert actual == type_case.input_value
        return
    if type_case.comparison_kind == "datetime":
        assert isinstance(actual, datetime)
        assert actual.tzinfo is not None
        assert actual == type_case.input_value
        return
    if type_case.comparison_kind == "json":
        decoded = decode_json(actual) if isinstance(actual, (str, bytes)) else actual
        assert decoded == type_case.input_value
        return
    assert type(actual) is type(type_case.input_value)
    assert actual == type_case.input_value


def _lowercase_columns(columns: tuple[str, ...]) -> tuple[str, ...]:
    """Normalize driver-reported column names to lowercase for assertion."""
    return tuple(col.lower() for col in columns)


def _batch_row_total(batches: list[Any]) -> int:
    """Count total rows across streamed PyArrow RecordBatches or fallback row slices."""
    return sum(int(batch.num_rows) if hasattr(batch, "num_rows") else len(batch) for batch in batches)


async def _collect_async_batches(stream: AsyncIterator[Any]) -> list[Any]:
    """Materialize an asynchronous stream of Arrow record batches into a list."""
    return [batch async for batch in stream]


def _drop_conformance_tables_sync(
    driver: SyncDatabaseDriver[Any],
    spec: EngineConformanceSpec,
) -> None:
    """Drop per-test conformance tables synchronously across all supported SQL dialects."""
    tables = (spec.items_table, spec.types_table)
    if isinstance(driver, SyncSpannerDriver):
        with contextlib.suppress(DatabaseError, SpannerError):
            driver.update_ddl([f"DROP TABLE IF EXISTS {table}" for table in tables])
        return
    if isinstance(driver, SyncOracleDriver):
        for table in tables:
            with contextlib.suppress(DatabaseError):
                driver.execute(f"DROP TABLE IF EXISTS {table} PURGE")
        return
    if isinstance(driver, SyncSybaseDriver):
        for table in tables:
            with contextlib.suppress(DatabaseError):
                driver.execute(f"IF OBJECT_ID('{table}') IS NOT NULL DROP TABLE {table}")
        return
    for table in tables:
        with contextlib.suppress(DatabaseError, BigQueryError, SpannerError):
            driver.execute(f"DROP TABLE IF EXISTS {table}")


async def _drop_conformance_tables_async(
    driver: AsyncDatabaseDriver[Any],
    spec: EngineConformanceSpec,
) -> None:
    """Drop per-test conformance tables asynchronously across all supported SQL dialects."""
    tables = (spec.items_table, spec.types_table)
    if isinstance(driver, AsyncSpannerDriver):
        with contextlib.suppress(DatabaseError, SpannerError):
            await driver.update_ddl([f"DROP TABLE IF EXISTS {table}" for table in tables])
        return
    if isinstance(driver, AsyncOracleDriver):
        for table in tables:
            with contextlib.suppress(DatabaseError):
                await driver.execute(f"DROP TABLE IF EXISTS {table} PURGE")
        return
    if isinstance(driver, AsyncSybaseDriver):
        for table in tables:
            with contextlib.suppress(DatabaseError):
                await driver.execute(f"IF OBJECT_ID('{table}') IS NOT NULL DROP TABLE {table}")
        return
    for table in tables:
        with contextlib.suppress(DatabaseError, BigQueryError, SpannerError):
            await driver.execute(f"DROP TABLE IF EXISTS {table}")


@pytest.fixture(params=_build_live_engine_params())
def sync_sql_driver(
    request: pytest.FixtureRequest,
    tmp_path: Path,
    unique_table_name: Callable[..., str],
) -> Iterator[tuple[EngineConformanceSpec, SyncDatabaseDriver[Any]]]:
    """Open, verify, and provision a live synchronous SQL/analytical driver for conformance testing."""
    spec: EngineConformanceSpec = request.param
    config = _resolve_live_config(spec, tmp_path, request)
    run_spec = structs.replace(
        spec,
        items_table=unique_table_name("ci", max_len=30),
        types_table=unique_table_name("ct", max_len=30),
    )
    registry = DatabaseRegistry()
    driver = provide_driver(config, sync=True, registry=registry)
    assert isinstance(driver, run_spec.sync_driver_cls)
    driver.connect()
    try:
        assert driver.select_value(run_spec.probe_sql, value_type=int) == 1
        try:
            if isinstance(driver, SyncSpannerDriver):
                driver.update_ddl(
                    [
                        f"DROP TABLE IF EXISTS {run_spec.items_table}",
                        f"DROP TABLE IF EXISTS {run_spec.types_table}",
                        run_spec.render_items_ddl(),
                        run_spec.render_types_ddl(),
                    ]
                )
            else:
                _drop_conformance_tables_sync(driver, run_spec)
                driver.execute(run_spec.render_items_ddl())
                driver.execute(run_spec.render_types_ddl())
            yield run_spec, driver
        finally:
            _drop_conformance_tables_sync(driver, run_spec)
    finally:
        driver.close()


@pytest.fixture(params=_build_live_engine_params())
async def async_sql_driver(
    request: pytest.FixtureRequest,
    tmp_path: Path,
    unique_table_name: Callable[..., str],
) -> AsyncIterator[tuple[EngineConformanceSpec, AsyncDatabaseDriver[Any]]]:
    """Open, verify, and provision a live asynchronous SQL/analytical driver for conformance testing."""
    spec: EngineConformanceSpec = request.param
    config = _resolve_live_config(spec, tmp_path, request)
    run_spec = structs.replace(
        spec,
        items_table=unique_table_name("ci", max_len=30),
        types_table=unique_table_name("ct", max_len=30),
    )
    registry = DatabaseRegistry()
    driver = provide_driver(config, sync=False, registry=registry)
    assert isinstance(driver, run_spec.async_driver_cls)
    await driver.connect()
    try:
        assert await driver.select_value(run_spec.probe_sql, value_type=int) == 1
        try:
            if isinstance(driver, AsyncSpannerDriver):
                await driver.update_ddl(
                    [
                        f"DROP TABLE IF EXISTS {run_spec.items_table}",
                        f"DROP TABLE IF EXISTS {run_spec.types_table}",
                        run_spec.render_items_ddl(),
                        run_spec.render_types_ddl(),
                    ]
                )
            else:
                await _drop_conformance_tables_async(driver, run_spec)
                await driver.execute(run_spec.render_items_ddl())
                await driver.execute(run_spec.render_types_ddl())
            yield run_spec, driver
        finally:
            await _drop_conformance_tables_async(driver, run_spec)
    finally:
        await driver.close()


@pytest.mark.parametrize("spec", ENGINE_SPECS, ids=[s.engine for s in ENGINE_SPECS])
def test_engine_url_parsing_and_pool_key_contract(spec: EngineConformanceSpec) -> None:
    """Every SQL/analytical config parses its canonical URL and computes a deterministic pool key."""
    parsed = DatabaseRegistry.parse_url(spec.sample_url)
    direct = spec.config_cls.from_url(spec.sample_url)
    assert isinstance(parsed, spec.config_cls)
    assert parsed == direct
    key = parsed.pool_key()
    assert key is not None
    assert isinstance(key, tuple)
    assert DatabaseRegistry.pool_fingerprint(spec.sample_url) == key


@pytest.mark.parametrize("spec", ENGINE_SPECS, ids=[s.engine for s in ENGINE_SPECS])
async def test_engine_driver_resolution_and_provide_driver(
    spec: EngineConformanceSpec,
    tmp_path: Path,
) -> None:
    """Every SQL/analytical config resolves its paired sync/async driver classes and registers cleanly."""
    selected_engines = _parse_conformance_env_filter(os.environ, "VERTEBRA_CONFORMANCE_ENGINES")
    if selected_engines and spec.engine not in selected_engines:
        pytest.skip(f"{spec.engine} conformance excluded by VERTEBRA_CONFORMANCE_ENGINES")
    url = (
        f"sqlite:///{tmp_path / 'reg.sqlite3'}"
        if spec.engine == "sqlite"
        else (f"duckdb:///{tmp_path / 'reg.duckdb'}" if spec.engine == "duckdb" else spec.sample_url)
    )
    config = DatabaseRegistry.parse_url(url)
    assert isinstance(config, BaseDatabaseConfig)
    sync_cls, async_cls = config.resolve_driver_classes()
    assert sync_cls is spec.sync_driver_cls
    assert async_cls is spec.async_driver_cls

    registry = DatabaseRegistry()
    registry.register(spec.engine, config)
    if spec.engine == "duckdb":
        _require_native_module(spec)
    sync_driver = provide_driver(spec.engine, sync=True, registry=registry)
    async_driver = provide_driver(spec.engine, sync=False, registry=registry)
    try:
        assert isinstance(sync_driver, spec.sync_driver_cls)
        assert isinstance(async_driver, spec.async_driver_cls)
    finally:
        sync_driver.close()
        await async_driver.close()


@pytest.mark.parametrize("type_case", SCALAR_TYPE_CASES, ids=[c.name for c in SCALAR_TYPE_CASES])
def test_sync_scalar_and_structured_types(
    sync_sql_driver: tuple[EngineConformanceSpec, SyncDatabaseDriver[Any]],
    type_case: ScalarTypeCase,
) -> None:
    """Synchronous drivers round-trip all mandatory scalar and structured Python values."""
    spec, driver = sync_sql_driver
    inserted = driver.execute(
        spec.format_sql(f"INSERT INTO {spec.types_table} (id, {type_case.column}) VALUES (?, ?)"),
        (1, spec.bind_scalar_case(type_case)),
    )
    assert inserted == 1
    actual = driver.select_value(
        spec.format_sql(f"SELECT {type_case.column} FROM {spec.types_table} WHERE id = ?"),
        (1,),
        value_type=type_case.value_type,
    )
    _assert_scalar_case_value(type_case, actual)


@pytest.mark.parametrize("type_case", SCALAR_TYPE_CASES, ids=[c.name for c in SCALAR_TYPE_CASES])
async def test_async_scalar_and_structured_types(
    async_sql_driver: tuple[EngineConformanceSpec, AsyncDatabaseDriver[Any]],
    type_case: ScalarTypeCase,
) -> None:
    """Asynchronous drivers round-trip all mandatory scalar and structured Python values."""
    spec, driver = async_sql_driver
    inserted = await driver.execute(
        spec.format_sql(f"INSERT INTO {spec.types_table} (id, {type_case.column}) VALUES (?, ?)"),
        (1, spec.bind_scalar_case(type_case)),
    )
    assert inserted == 1
    actual = await driver.select_value(
        spec.format_sql(f"SELECT {type_case.column} FROM {spec.types_table} WHERE id = ?"),
        (1,),
        value_type=type_case.value_type,
    )
    _assert_scalar_case_value(type_case, actual)


def test_sync_execution_contract(
    sync_sql_driver: tuple[EngineConformanceSpec, SyncDatabaseDriver[Any]],
) -> None:
    """Synchronous drivers satisfy `execute*` and `select*` return shapes and `NotFoundError` semantics."""
    spec, driver = sync_sql_driver
    items_table = spec.items_table
    insert_sql = spec.format_sql(f"INSERT INTO {items_table} (id, label, amount) VALUES (?, ?, ?)")
    single_count = driver.execute(
        insert_sql,
        (1, "alpha", 10),
    )
    assert isinstance(single_count, int)
    assert single_count == 1

    batch_count = driver.execute_many(
        insert_sql,
        [(2, "beta", 20), (3, "gamma", spec.typed_null_int64())],
    )
    assert isinstance(batch_count, int)
    assert batch_count == 2

    tuples = driver.execute_tuples(f"SELECT id, label FROM {items_table} ORDER BY id")
    assert tuples == [(1, "alpha"), (2, "beta"), (3, "gamma")]

    by_id_sql = spec.format_sql(f"SELECT id, label FROM {items_table} WHERE id = ?")
    described = driver.execute_with_description(by_id_sql, (1,))
    assert isinstance(described, tuple)
    assert len(described) == 2
    rows, cols = described
    assert rows == [(1, "alpha")]
    assert _lowercase_columns(cols) == ("id", "label")

    le_sql = spec.format_sql(f"SELECT id, label, amount FROM {items_table} WHERE id <= ? ORDER BY id")
    dict_rows = driver.select(le_sql, (2,))
    assert dict_rows == [
        {"id": 1, "label": "alpha", "amount": 10},
        {"id": 2, "label": "beta", "amount": 20},
    ]

    struct_rows = driver.select(
        le_sql,
        (2,),
        schema_type=ConformanceItemRow,
    )
    assert struct_rows == [
        ConformanceItemRow(id=1, label="alpha", amount=10),
        ConformanceItemRow(id=2, label="beta", amount=20),
    ]

    found = driver.select_one(
        spec.format_sql(f"SELECT id, label, amount FROM {items_table} WHERE id = ?"),
        (1,),
        schema_type=ConformanceItemRow,
    )
    assert found == ConformanceItemRow(id=1, label="alpha", amount=10)

    with pytest.raises(NotFoundError) as missing_one_exc:
        driver.select_one(by_id_sql, (999,))
    assert isinstance(missing_one_exc.value, DatabaseError)
    assert isinstance(missing_one_exc.value, ValueError)

    assert driver.select_one_or_none(by_id_sql, (999,)) is None
    assert driver.select_one_or_none(by_id_sql, (2,)) == {
        "id": 2,
        "label": "beta",
    }

    amount_sql = spec.format_sql(f"SELECT amount FROM {items_table} WHERE id = ?")
    assert driver.select_value(amount_sql, (2,)) == 20
    assert driver.select_value(amount_sql, (3,)) is None
    with pytest.raises(NotFoundError):
        driver.select_value(amount_sql, (999,))


async def test_async_execution_contract(
    async_sql_driver: tuple[EngineConformanceSpec, AsyncDatabaseDriver[Any]],
) -> None:
    """Asynchronous drivers satisfy `execute*` and `select*` return shapes and `NotFoundError` semantics."""
    spec, driver = async_sql_driver
    items_table = spec.items_table
    insert_sql = spec.format_sql(f"INSERT INTO {items_table} (id, label, amount) VALUES (?, ?, ?)")
    single_count = await driver.execute(
        insert_sql,
        (1, "alpha", 10),
    )
    assert isinstance(single_count, int)
    assert single_count == 1

    batch_count = await driver.execute_many(
        insert_sql,
        [(2, "beta", 20), (3, "gamma", spec.typed_null_int64())],
    )
    assert isinstance(batch_count, int)
    assert batch_count == 2

    tuples = await driver.execute_tuples(f"SELECT id, label FROM {items_table} ORDER BY id")
    assert tuples == [(1, "alpha"), (2, "beta"), (3, "gamma")]

    by_id_sql = spec.format_sql(f"SELECT id, label FROM {items_table} WHERE id = ?")
    described = await driver.execute_with_description(by_id_sql, (1,))
    assert isinstance(described, tuple)
    assert len(described) == 2
    rows, cols = described
    assert rows == [(1, "alpha")]
    assert _lowercase_columns(cols) == ("id", "label")

    le_sql = spec.format_sql(f"SELECT id, label, amount FROM {items_table} WHERE id <= ? ORDER BY id")
    dict_rows = await driver.select(le_sql, (2,))
    assert dict_rows == [
        {"id": 1, "label": "alpha", "amount": 10},
        {"id": 2, "label": "beta", "amount": 20},
    ]

    struct_rows = await driver.select(
        le_sql,
        (2,),
        schema_type=ConformanceItemRow,
    )
    assert struct_rows == [
        ConformanceItemRow(id=1, label="alpha", amount=10),
        ConformanceItemRow(id=2, label="beta", amount=20),
    ]

    found = await driver.select_one(
        spec.format_sql(f"SELECT id, label, amount FROM {items_table} WHERE id = ?"),
        (1,),
        schema_type=ConformanceItemRow,
    )
    assert found == ConformanceItemRow(id=1, label="alpha", amount=10)

    with pytest.raises(NotFoundError) as missing_one_exc:
        await driver.select_one(by_id_sql, (999,))
    assert isinstance(missing_one_exc.value, DatabaseError)
    assert isinstance(missing_one_exc.value, ValueError)

    assert await driver.select_one_or_none(by_id_sql, (999,)) is None
    assert await driver.select_one_or_none(by_id_sql, (2,)) == {
        "id": 2,
        "label": "beta",
    }

    amount_sql = spec.format_sql(f"SELECT amount FROM {items_table} WHERE id = ?")
    assert await driver.select_value(amount_sql, (2,)) == 20
    assert await driver.select_value(amount_sql, (3,)) is None
    with pytest.raises(NotFoundError):
        await driver.select_value(amount_sql, (999,))


def test_sync_transaction_commit_and_rollback(
    sync_sql_driver: tuple[EngineConformanceSpec, SyncDatabaseDriver[Any]],
) -> None:
    """Synchronous `with driver.transaction():` commits clean blocks and rolls back on exception."""
    spec, driver = sync_sql_driver
    items_table = spec.items_table
    insert_sql = spec.format_sql(f"INSERT INTO {items_table} (id, label, amount) VALUES (?, ?, ?)")
    with driver.transaction():
        driver.execute(
            insert_sql,
            (10, "committed", 100),
        )
    assert driver.select_value(spec.format_sql(f"SELECT label FROM {items_table} WHERE id = ?"), (10,)) == "committed"

    with pytest.raises(_RollbackSentinelError), driver.transaction():
        driver.execute(
            insert_sql,
            (11, "rolled_back", 200),
        )
        raise _RollbackSentinelError("abort transaction")

    assert driver.select_one_or_none(spec.format_sql(f"SELECT id FROM {items_table} WHERE id = ?"), (11,)) is None


async def test_async_transaction_commit_and_rollback(
    async_sql_driver: tuple[EngineConformanceSpec, AsyncDatabaseDriver[Any]],
) -> None:
    """Asynchronous `async with driver.transaction():` commits clean blocks and rolls back on exception."""
    spec, driver = async_sql_driver
    items_table = spec.items_table
    insert_sql = spec.format_sql(f"INSERT INTO {items_table} (id, label, amount) VALUES (?, ?, ?)")
    async with driver.transaction():
        await driver.execute(
            insert_sql,
            (10, "committed", 100),
        )
    assert (
        await driver.select_value(spec.format_sql(f"SELECT label FROM {items_table} WHERE id = ?"), (10,))
        == "committed"
    )

    with pytest.raises(_RollbackSentinelError):
        async with driver.transaction():
            await driver.execute(
                insert_sql,
                (11, "rolled_back", 200),
            )
            raise _RollbackSentinelError("abort transaction")

    assert await driver.select_one_or_none(spec.format_sql(f"SELECT id FROM {items_table} WHERE id = ?"), (11,)) is None


def test_sync_typed_database_errors(
    sync_sql_driver: tuple[EngineConformanceSpec, SyncDatabaseDriver[Any]],
) -> None:
    """Synchronous drivers map constraint violations and invalid SQL to `DatabaseError` subclasses."""
    spec, driver = sync_sql_driver
    items_table = spec.items_table
    insert_sql = spec.format_sql(f"INSERT INTO {items_table} (id, label, amount) VALUES (?, ?, ?)")
    driver.execute(
        insert_sql,
        (1, "primary", 10),
    )
    constraint_template, constraint_params = spec.duplicate_or_constraint_sql or (
        "INSERT INTO {table} (id, label, amount) VALUES (?, ?, ?)",
        (1, "duplicate", 20),
    )
    constraint_sql = constraint_template.format(table=items_table)
    with pytest.raises(spec.constraint_error_types) as dup_exc:
        driver.execute(
            spec.format_sql(constraint_sql),
            constraint_params,
        )
    assert isinstance(dup_exc.value, DatabaseError)

    with pytest.raises(spec.invalid_sql_error_types) as bad_sql_exc:
        driver.select("SELECT * FROM vtb_nonexistent_table_for_error_conformance")
    assert isinstance(bad_sql_exc.value, DatabaseError)


async def test_async_typed_database_errors(
    async_sql_driver: tuple[EngineConformanceSpec, AsyncDatabaseDriver[Any]],
) -> None:
    """Asynchronous drivers map constraint violations and invalid SQL to `DatabaseError` subclasses."""
    spec, driver = async_sql_driver
    items_table = spec.items_table
    insert_sql = spec.format_sql(f"INSERT INTO {items_table} (id, label, amount) VALUES (?, ?, ?)")
    await driver.execute(
        insert_sql,
        (1, "primary", 10),
    )
    constraint_template, constraint_params = spec.duplicate_or_constraint_sql or (
        "INSERT INTO {table} (id, label, amount) VALUES (?, ?, ?)",
        (1, "duplicate", 20),
    )
    constraint_sql = constraint_template.format(table=items_table)
    with pytest.raises(spec.constraint_error_types) as dup_exc:
        await driver.execute(
            spec.format_sql(constraint_sql),
            constraint_params,
        )
    assert isinstance(dup_exc.value, DatabaseError)

    with pytest.raises(spec.invalid_sql_error_types) as bad_sql_exc:
        await driver.select("SELECT * FROM vtb_nonexistent_table_for_error_conformance")
    assert isinstance(bad_sql_exc.value, DatabaseError)


def test_sync_arrow_data_plane_roundtrip(
    sync_sql_driver: tuple[EngineConformanceSpec, SyncDatabaseDriver[Any]],
) -> None:
    """Synchronous drivers support `load_from_arrow`, `select_to_arrow`, and `stream_arrow_batches`."""
    spec, driver = sync_sql_driver
    items_table = spec.items_table
    source = pa.Table.from_pylist(
        [
            {"id": 1, "label": "arrow_a", "amount": 11},
            {"id": 2, "label": "arrow_b", "amount": 22},
            {"id": 3, "label": "arrow_c", "amount": 33},
        ]
    )
    if spec.engine == "sybase":
        with pytest.raises(NotSupportedError):
            driver.load_from_arrow(items_table, source)
        driver.execute_many(
            spec.format_sql(f"INSERT INTO {items_table} (id, label, amount) VALUES (?, ?, ?)"),
            [(1, "arrow_a", 11), (2, "arrow_b", 22), (3, "arrow_c", 33)],
        )
    else:
        loaded = driver.load_from_arrow(items_table, source)
        assert loaded == 3

    with driver.select_to_arrow(
        f"SELECT id, label, amount FROM {items_table} ORDER BY id",
        threshold_rows=1,
    ) as cursor:
        assert isinstance(cursor, ArrowCursor)
        assert cursor.row_count == 3
        assert cursor.to_pylist() == [
            {"id": 1, "label": "arrow_a", "amount": 11},
            {"id": 2, "label": "arrow_b", "amount": 22},
            {"id": 3, "label": "arrow_c", "amount": 33},
        ]
        if spec.engine != "sybase":
            driver.execute(f"DELETE FROM {items_table} WHERE 1=1")
            reloaded = driver.load_from_arrow(items_table, cursor)
            assert reloaded == 3

    batches = list(
        driver.stream_arrow_batches(
            f"SELECT id, label, amount FROM {items_table} ORDER BY id",
            batch_size=2,
        )
    )
    assert len(batches) == 2
    assert _batch_row_total(batches) == 3


async def test_async_arrow_data_plane_roundtrip(
    async_sql_driver: tuple[EngineConformanceSpec, AsyncDatabaseDriver[Any]],
) -> None:
    """Asynchronous drivers support `load_from_arrow`, `select_to_arrow`, and `stream_arrow_batches`."""
    spec, driver = async_sql_driver
    items_table = spec.items_table
    source = pa.Table.from_pylist(
        [
            {"id": 1, "label": "arrow_a", "amount": 11},
            {"id": 2, "label": "arrow_b", "amount": 22},
            {"id": 3, "label": "arrow_c", "amount": 33},
        ]
    )
    if spec.engine == "sybase":
        with pytest.raises(NotSupportedError):
            await driver.load_from_arrow(items_table, source)
        await driver.execute_many(
            spec.format_sql(f"INSERT INTO {items_table} (id, label, amount) VALUES (?, ?, ?)"),
            [(1, "arrow_a", 11), (2, "arrow_b", 22), (3, "arrow_c", 33)],
        )
    else:
        loaded = await driver.load_from_arrow(items_table, source)
        assert loaded == 3

    with await driver.select_to_arrow(
        f"SELECT id, label, amount FROM {items_table} ORDER BY id",
        threshold_rows=1,
    ) as cursor:
        assert isinstance(cursor, ArrowCursor)
        assert cursor.row_count == 3
        assert cursor.to_pylist() == [
            {"id": 1, "label": "arrow_a", "amount": 11},
            {"id": 2, "label": "arrow_b", "amount": 22},
            {"id": 3, "label": "arrow_c", "amount": 33},
        ]
        if spec.engine != "sybase":
            await driver.execute(f"DELETE FROM {items_table} WHERE 1=1")
            reloaded = await driver.load_from_arrow(items_table, cursor)
            assert reloaded == 3

    batches = await _collect_async_batches(
        driver.stream_arrow_batches(
            f"SELECT id, label, amount FROM {items_table} ORDER BY id",
            batch_size=2,
        )
    )
    assert len(batches) == 2
    assert _batch_row_total(batches) == 3


def test_sync_cancel_idle_is_idempotent(
    sync_sql_driver: tuple[EngineConformanceSpec, SyncDatabaseDriver[Any]],
) -> None:
    """Synchronous `cancel()` is an idempotent no-op when no query is in flight."""
    spec, driver = sync_sql_driver
    driver.cancel()
    driver.cancel()
    assert driver.select_value(spec.probe_sql, value_type=int) == 1


async def test_async_cancel_idle_is_idempotent(
    async_sql_driver: tuple[EngineConformanceSpec, AsyncDatabaseDriver[Any]],
) -> None:
    """Asynchronous `cancel()` is an idempotent no-op when no query is in flight."""
    spec, driver = async_sql_driver
    await driver.cancel()
    await driver.cancel()
    assert await driver.select_value(spec.probe_sql, value_type=int) == 1


def test_sync_pipeline_capability(
    sync_sql_driver: tuple[EngineConformanceSpec, SyncDatabaseDriver[Any]],
) -> None:
    """Drivers advertising `SyncPipelineCapable` execute queued commands in order on `results()`."""
    spec, driver = sync_sql_driver
    if not spec.supports_pipeline:
        assert not isinstance(driver, SyncPipelineCapable)
        return
    assert isinstance(driver, SyncPipelineCapable)
    items_table = spec.items_table
    insert_sql = spec.format_sql(f"INSERT INTO {items_table} (id, label, amount) VALUES (?, ?, ?)")
    with driver.pipeline() as pipe:
        pipe.execute(insert_sql, (1, "piped_a", 5))
        pipe.execute(insert_sql, (2, "piped_b", 6))
        pipe.select(f"SELECT id, label FROM {items_table} ORDER BY id")
        results = pipe.results()
    assert len(results) == 3
    assert results[2] == [{"id": 1, "label": "piped_a"}, {"id": 2, "label": "piped_b"}]


async def test_async_pipeline_capability(
    async_sql_driver: tuple[EngineConformanceSpec, AsyncDatabaseDriver[Any]],
) -> None:
    """Drivers advertising `AsyncPipelineCapable` execute queued commands in order on `results()`."""
    spec, driver = async_sql_driver
    if not spec.supports_pipeline:
        assert not isinstance(driver, AsyncPipelineCapable)
        return
    assert isinstance(driver, AsyncPipelineCapable)
    items_table = spec.items_table
    insert_sql = spec.format_sql(f"INSERT INTO {items_table} (id, label, amount) VALUES (?, ?, ?)")
    async with driver.pipeline() as pipe:
        pipe.execute(insert_sql, (1, "piped_a", 5))
        pipe.execute(insert_sql, (2, "piped_b", 6))
        pipe.select(f"SELECT id, label FROM {items_table} ORDER BY id")
        results = await pipe.results()
    assert len(results) == 3
    assert results[2] == [{"id": 1, "label": "piped_a"}, {"id": 2, "label": "piped_b"}]


@pytest.mark.parametrize(
    ("url", "expected_partitions", "expected_memory_mb"),
    [
        ("datafusion://in_process", 4, 512),
        ("datafusion://in_process?target_partitions=2&memory_limit_mb=1024", 2, 1024),
    ],
    ids=["default", "custom_partitions"],
)
def test_datafusion_config_and_registry_conformance(
    url: str,
    expected_partitions: int,
    expected_memory_mb: int,
) -> None:
    """`DataFusionConfig` parses URLs, exposes `pool_key`, and resolves `DataFusionEngine` via `provide_driver`."""
    parsed = DatabaseRegistry.parse_url(url)
    assert isinstance(parsed, DataFusionConfig)
    assert parsed.target_partitions == expected_partitions
    assert parsed.memory_limit_mb == expected_memory_mb
    assert parsed.pool_key() == (
        "datafusion",
        "in_process",
        expected_partitions,
        expected_memory_mb,
    )
    assert parsed.resolve_driver_classes() == (DataFusionEngine, DataFusionEngine)

    registry = DatabaseRegistry()
    sync_engine = provide_driver(parsed, sync=True, registry=registry)
    async_engine = provide_driver(parsed, sync=False, registry=registry)
    assert isinstance(sync_engine, DataFusionEngine)
    assert isinstance(async_engine, DataFusionEngine)
    assert sync_engine.config == parsed


@pytest.mark.parametrize(
    "bad_url",
    [
        "datafusion://pgwire_fdw",
        "datafusion://localhost:5432",
        "datafusion://in_process?mode=pgwire_fdw",
        "datafusion://in_process?pgwire_host=127.0.0.1",
        "datafusion://in_process?pgwire_port=5434",
        "datafusion://in_process?require_mtls_for_pgwire=true",
    ],
)
def test_datafusion_config_rejects_pgwire_conformance(bad_url: str) -> None:
    """`DataFusionConfig` rejects pgwire_fdw URLs, hosts, and query parameters."""
    with pytest.raises(ImproperConfigurationError):
        DatabaseRegistry.parse_url(bad_url)


def test_datafusion_fails_closed_when_optional_dependency_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`DataFusionEngine` raises `MissingDependencyError` when `datafusion` is absent and no context is injected."""
    monkeypatch.setattr(datafusion_driver_mod, "import_optional", lambda _name: None)

    def _raise_missing(module_name: str, *, package: str | None = None, extra: str | None = None) -> Any:
        if module_name == "datafusion":
            raise MissingDependencyError(package or "datafusion", extra=extra)
        return ensure_module(module_name, package=package, extra=extra)

    monkeypatch.setattr(datafusion_driver_mod, "ensure_module", _raise_missing)
    engine = DataFusionEngine(DataFusionConfig())
    reg = engine.register_arrow_table("items", pa.Table.from_pylist([{"id": 1}]))
    assert reg == TableRegistration(name="items", uri="arrow://items", format="arrow")
    assert engine.explain_plan("SELECT id FROM items")["referenced_tables"] == ["items"]

    with pytest.raises(MissingDependencyError):
        engine.execute_arrow("SELECT id FROM items")
    with pytest.raises(MissingDependencyError):
        engine.execute_dicts("SELECT id FROM items")


@pytest.mark.parametrize("input_kind", ["pyarrow_table", "arrow_cursor"])
def test_datafusion_table_registration_and_arrow_execution(input_kind: str) -> None:
    """`DataFusionEngine` normalizes PyArrow tables and `ArrowCursor` inputs for federated execution."""
    rows = [{"id": 1, "label": "north"}, {"id": 2, "label": "south"}]
    ctx = _StubDataFusionSessionContext()
    engine = DataFusionEngine(DataFusionConfig(), ctx=ctx)
    table_input: Any = (
        pa.Table.from_pylist(rows)
        if input_kind == "pyarrow_table"
        else ArrowCursor.from_rows(rows, ["id", "label"], threshold_rows=1)
    )
    try:
        reg = engine.register_arrow_table("federated_items", table_input)
        assert reg.name == "federated_items"
        assert "federated_items" in engine.tables
        assert engine.execute_dicts("SELECT id, label FROM federated_items") == rows
        ipc_bytes = engine.stream_arrow_ipc("SELECT id, label FROM federated_items")
        stream_table = pa_ipc.open_stream(pa.py_buffer(ipc_bytes)).read_all()
        assert stream_table.to_pylist() == rows
    finally:
        if isinstance(table_input, ArrowCursor):
            table_input.close()


@pytest.mark.parametrize("cache_spec", CACHE_ENGINE_SPECS, ids=[s.engine for s in CACHE_ENGINE_SPECS])
async def test_cache_config_url_pool_key_and_provide_driver(cache_spec: CacheConformanceSpec) -> None:
    """`RedisConfig` and `ValkeyConfig` parse URLs, expose `pool_key`, and resolve drivers via `provide_driver`."""
    if cache_spec.native_extension_module is not None and import_optional(cache_spec.native_extension_module) is None:
        pytest.skip(f"{cache_spec.engine} conformance requires the {cache_spec.native_extension_module} native module")
    parsed = DatabaseRegistry.parse_url(cache_spec.tcp_url)
    assert isinstance(parsed, BaseDatabaseConfig)
    assert isinstance(parsed, cache_spec.config_cls)
    assert parsed == cache_spec.config_cls.from_url(cache_spec.tcp_url)
    key = parsed.pool_key()
    assert key == (cache_spec.engine, cache_spec.tcp_url)
    assert parsed.resolve_driver_classes() == (cache_spec.sync_driver_cls, cache_spec.async_driver_cls)

    registry = DatabaseRegistry()
    sync_first = provide_driver(parsed, sync=True, registry=registry)
    sync_second = provide_driver(parsed, sync=True, registry=registry)
    async_driver = provide_driver(parsed, sync=False, registry=registry)
    try:
        assert isinstance(sync_first, cache_spec.sync_driver_cls)
        assert isinstance(async_driver, cache_spec.async_driver_cls)
        assert sync_first is sync_second
    finally:
        sync_first.close()
        await async_driver.close()


def _resolve_cache_config(
    cache_spec: CacheConformanceSpec,
    request: pytest.FixtureRequest,
) -> BaseDatabaseConfig:
    """Resolve a live `RedisConfig` or `ValkeyConfig` from an env DSN or `pytest-databases` container, skipping otherwise."""
    selected_engines = _parse_conformance_env_filter(os.environ, "VERTEBRA_CONFORMANCE_ENGINES")
    if selected_engines and cache_spec.engine not in selected_engines:
        pytest.skip(f"{cache_spec.engine} conformance excluded by VERTEBRA_CONFORMANCE_ENGINES")
    if cache_spec.native_extension_module is not None:
        try:
            ensure_module(cache_spec.native_extension_module)
        except MissingDependencyError:
            reason = f"{cache_spec.engine} conformance requires the {cache_spec.native_extension_module} native module"
            if os.environ.get(_CONFORMANCE_DOCKER_ENV) == "1":
                pytest.fail(reason, pytrace=False)
            pytest.skip(reason)
    for env_key in cache_spec.env_dsn_vars:
        value = os.environ.get(env_key, "").strip()
        if value:
            return cast("BaseDatabaseConfig", cache_spec.config_cls.from_url(value))
    if cache_spec.container_fixture is not None and os.environ.get(_CONFORMANCE_DOCKER_ENV) == "1":
        fixture_cfg = request.getfixturevalue(cache_spec.container_fixture)
        assert isinstance(fixture_cfg, cache_spec.config_cls)
        return cast("BaseDatabaseConfig", fixture_cfg)
    pytest.skip(
        f"{cache_spec.engine} conformance requires {' or '.join(cache_spec.env_dsn_vars)} or {_CONFORMANCE_DOCKER_ENV}=1"
    )


@pytest.mark.parametrize("cache_spec", CACHE_ENGINE_SPECS, ids=[s.engine for s in CACHE_ENGINE_SPECS])
def test_sync_cache_roundtrip_and_pipeline(
    cache_spec: CacheConformanceSpec,
    request: pytest.FixtureRequest,
    unique_table_name: Callable[..., str],
) -> None:
    """Synchronous `Redis` and `Valkey` drivers support CRUD, TTL, `scan`, and pipelining."""
    prefix = unique_table_name("cache")
    alpha_key = f"{prefix}:alpha"
    beta_key = f"{prefix}:beta"
    gamma_key = f"{prefix}:gamma"
    driver = cache_spec.sync_driver_cls(_resolve_cache_config(cache_spec, request))
    try:
        driver.delete(alpha_key)
        driver.delete(beta_key)
        driver.delete(gamma_key)
        driver.set(alpha_key, "one", ex=60)
        driver.set(beta_key, b"two")
        assert driver.get(alpha_key) == b"one"
        assert driver.pttl(alpha_key) > 0
        cursor, keys = driver.scan(match=f"{prefix}:*")
        assert cursor == 0
        assert sorted(keys) == [alpha_key, beta_key]

        replies = driver.execute_pipeline(
            [
                ("SET", gamma_key, "three"),
                ("GET", gamma_key),
                ("DEL", beta_key),
            ]
        )
        assert replies[1] == b"three"
        assert driver.get(beta_key) is None
        assert driver.delete(alpha_key) is True
        assert driver.delete(alpha_key) is False
        driver.delete(gamma_key)
    finally:
        for key in (alpha_key, beta_key, gamma_key):
            with contextlib.suppress(DatabaseError):
                driver.delete(key)
        driver.close()


@pytest.mark.parametrize("cache_spec", CACHE_ENGINE_SPECS, ids=[s.engine for s in CACHE_ENGINE_SPECS])
async def test_async_cache_roundtrip_and_pipeline(
    cache_spec: CacheConformanceSpec,
    request: pytest.FixtureRequest,
    unique_table_name: Callable[..., str],
) -> None:
    """Asynchronous `Redis` and `Valkey` drivers support CRUD, TTL, `scan`, and pipelining."""
    prefix = unique_table_name("cache")
    alpha_key = f"{prefix}:alpha"
    beta_key = f"{prefix}:beta"
    gamma_key = f"{prefix}:gamma"
    driver = cache_spec.async_driver_cls(_resolve_cache_config(cache_spec, request))
    try:
        await driver.delete(alpha_key)
        await driver.delete(beta_key)
        await driver.delete(gamma_key)
        await driver.set(alpha_key, "one", ex=60)
        await driver.set(beta_key, b"two")
        assert await driver.get(alpha_key) == b"one"
        assert await driver.pttl(alpha_key) > 0
        cursor, keys = await driver.scan(match=f"{prefix}:*")
        assert cursor == 0
        assert sorted(keys) == [alpha_key, beta_key]

        replies = await driver.execute_pipeline(
            [
                ("SET", gamma_key, "three"),
                ("GET", gamma_key),
                ("DEL", beta_key),
            ]
        )
        assert replies[1] == b"three"
        assert await driver.get(beta_key) is None
        assert await driver.delete(alpha_key) is True
        assert await driver.delete(alpha_key) is False
        await driver.delete(gamma_key)
    finally:
        for key in (alpha_key, beta_key, gamma_key):
            with contextlib.suppress(DatabaseError):
                await driver.delete(key)
        await driver.close()


@pytest.mark.parametrize("url_attr", ["tcp_url", "srv_url"])
@pytest.mark.parametrize("doc_spec", DOCUMENT_ENGINE_SPECS, ids=[s.engine for s in DOCUMENT_ENGINE_SPECS])
async def test_document_config_url_pool_key_and_provide_driver(
    doc_spec: DocumentConformanceSpec,
    url_attr: str,
) -> None:
    """`MongoDBConfig` parses TCP and SRV URLs, exposes `pool_key`, and resolves drivers via `provide_driver`."""
    url: str = getattr(doc_spec, url_attr)
    parsed = DatabaseRegistry.parse_url(url)
    assert isinstance(parsed, BaseDatabaseConfig)
    assert isinstance(parsed, doc_spec.config_cls)
    assert parsed == doc_spec.config_cls.from_url(url)
    key = parsed.pool_key()
    assert key is not None
    assert key[0] == doc_spec.engine
    assert parsed.resolve_driver_classes() == (doc_spec.sync_driver_cls, doc_spec.async_driver_cls)

    registry = DatabaseRegistry()
    sync_first = provide_driver(parsed, sync=True, registry=registry)
    sync_second = provide_driver(parsed, sync=True, registry=registry)
    async_driver = provide_driver(parsed, sync=False, registry=registry)
    try:
        assert isinstance(sync_first, doc_spec.sync_driver_cls)
        assert isinstance(async_driver, doc_spec.async_driver_cls)
        assert sync_first is sync_second
    finally:
        sync_first.close()
        await async_driver.close()


def _resolve_document_config(
    doc_spec: DocumentConformanceSpec,
    request: pytest.FixtureRequest,
) -> BaseDatabaseConfig:
    """Resolve a live `MongoDBConfig` from an env DSN or `pytest-databases` container, skipping otherwise."""
    selected_engines = _parse_conformance_env_filter(os.environ, "VERTEBRA_CONFORMANCE_ENGINES")
    if selected_engines and doc_spec.engine not in selected_engines:
        pytest.skip(f"{doc_spec.engine} conformance excluded by VERTEBRA_CONFORMANCE_ENGINES")
    if doc_spec.native_extension_module is not None:
        try:
            ensure_module(doc_spec.native_extension_module)
        except MissingDependencyError:
            reason = f"{doc_spec.engine} conformance requires the {doc_spec.native_extension_module} native module"
            if os.environ.get(_CONFORMANCE_DOCKER_ENV) == "1":
                pytest.fail(reason, pytrace=False)
            pytest.skip(reason)
    for env_key in doc_spec.env_dsn_vars:
        value = os.environ.get(env_key, "").strip()
        if value:
            return cast("BaseDatabaseConfig", doc_spec.config_cls.from_url(value))
    if doc_spec.container_fixture is not None and os.environ.get(_CONFORMANCE_DOCKER_ENV) == "1":
        fixture_cfg = request.getfixturevalue(doc_spec.container_fixture)
        assert isinstance(fixture_cfg, doc_spec.config_cls)
        return cast("BaseDatabaseConfig", fixture_cfg)
    pytest.skip(
        f"{doc_spec.engine} conformance requires {' or '.join(doc_spec.env_dsn_vars)} or {_CONFORMANCE_DOCKER_ENV}=1"
    )


def _build_typed_bson_document(native: Any) -> tuple[dict[str, Any], dict[str, Any]]:
    """Construct a typed BSON payload and its expected round-trip values."""
    oid = native.ObjectId()
    dec = native.Decimal128("12345.6789")
    i64_value = 1 << 40
    ts = datetime(2026, 11, 4, 20, 30, 15, tzinfo=UTC)
    uid = uuid.uuid4()
    doc: dict[str, Any] = {
        "kind": "typed",
        "oid": oid,
        "dec": dec,
        "i64": native.Int64(i64_value),
        "ts": ts,
        "uid": uid,
    }
    expected: dict[str, Any] = {
        "oid": oid,
        "dec": dec,
        "i64_value": i64_value,
        "ts": ts,
        "uid": uid,
    }
    return doc, expected


def _assert_typed_bson_roundtrip(fetched: Mapping[str, Any], expected: Mapping[str, Any]) -> None:
    """Assert typed BSON values round-tripped without loss."""
    assert fetched["oid"] == expected["oid"]
    assert fetched["dec"] == expected["dec"]
    assert int(fetched["i64"]) == expected["i64_value"]
    assert fetched["ts"] == expected["ts"]
    assert fetched["uid"] == expected["uid"]


@pytest.mark.parametrize("doc_spec", DOCUMENT_ENGINE_SPECS, ids=[s.engine for s in DOCUMENT_ENGINE_SPECS])
def test_sync_document_roundtrip_and_arrow(
    doc_spec: DocumentConformanceSpec,
    request: pytest.FixtureRequest,
) -> None:
    """Synchronous document drivers support commands, cursors, raw BSON, typed BSON, listing, and Arrow export."""
    cfg = _resolve_document_config(doc_spec, request)
    native = ensure_module(doc_spec.native_extension_module or "vertebra.db.adapters.mongodb._native")
    collection = f"vtb_conformance_sync_{uuid.uuid4().hex[:12]}"
    driver = doc_spec.sync_driver_cls(cfg)
    try:
        assert driver.ping() is True
        raw_ping = driver.run_raw_command(encode_bson({"ping": 1}))
        assert isinstance(raw_ping, bytes)
        assert len(raw_ping) >= 5

        typed_doc, expected_typed = _build_typed_bson_document(native)
        assert bson_size(typed_doc) == len(encode_bson(typed_doc))

        item_docs = [
            {"kind": "item", "idx": 1, "label": "alpha"},
            {"kind": "item", "idx": 2, "label": "beta"},
            {"kind": "item", "idx": 3, "label": "gamma"},
        ]
        insert_res = driver.run_command({"insert": collection, "documents": [*item_docs, typed_doc]})
        assert insert_res.get("n") == 4

        with driver.run_cursor_command({"find": collection, "filter": {"kind": "item"}}, batch_size=2) as cmd_cur:
            cmd_docs = cmd_cur.fetch_all()
        assert len(cmd_docs) == 3

        with driver.find(
            collection,
            {"kind": "item"},
            projection={"_id": 0, "idx": 1, "label": 1},
            sort={"idx": -1},
            limit=2,
        ) as ordered_cur:
            ordered = ordered_cur.fetch_all()
        assert ordered == [
            {"idx": 3, "label": "gamma"},
            {"idx": 2, "label": "beta"},
        ]

        with driver.find(collection, {"kind": "typed"}) as typed_cur:
            fetched_typed = typed_cur.fetch_one()
        assert fetched_typed is not None
        _assert_typed_bson_roundtrip(fetched_typed, expected_typed)

        with driver.find(collection, {"kind": "item"}, raw=True) as raw_cur:
            raw_docs = raw_cur.fetch_all()
        assert len(raw_docs) == 3
        assert all(isinstance(entry, bytes) for entry in raw_docs)

        pipeline = [
            {"$match": {"kind": "item"}},
            {"$project": {"_id": 0, "idx": 1, "doubled": {"$multiply": ["$idx", 2]}}},
            {"$sort": {"idx": 1}},
        ]
        with driver.aggregate(collection, pipeline, max_time_ms=5000, allow_disk_use=True) as agg_cur:
            agg_docs = agg_cur.fetch_all()
        assert agg_docs == [
            {"idx": 1, "doubled": 2},
            {"idx": 2, "doubled": 4},
            {"idx": 3, "doubled": 6},
        ]

        assert driver.list_databases(name_only=True)
        listed_collections = driver.list_collections(name_only=True)
        assert any(entry.get("name") == collection for entry in listed_collections)
        assert collection in driver.list_collection_names()

        with driver.find_arrow(
            collection,
            {"kind": "item"},
            schema={"idx": "int64", "label": "utf8"},
            sort={"idx": 1},
        ) as arrow_cur:
            assert isinstance(arrow_cur, ArrowCursor)
            assert arrow_cur.columns == ["idx", "label"]
            assert arrow_cur.row_count == 3
            assert arrow_cur.to_pylist() == [
                {"idx": 1, "label": "alpha"},
                {"idx": 2, "label": "beta"},
                {"idx": 3, "label": "gamma"},
            ]

        with driver.find_arrow(
            collection,
            {"kind": "missing"},
            schema={"idx": "int64", "label": "utf8"},
        ) as empty_cur:
            assert isinstance(empty_cur, ArrowCursor)
            assert empty_cur.columns == ["idx", "label"]
            assert empty_cur.row_count == 0
            assert empty_cur.to_pylist() == []
    finally:
        with contextlib.suppress(DatabaseError):
            driver.run_command({"drop": collection})
        driver.close()


@pytest.mark.parametrize("doc_spec", DOCUMENT_ENGINE_SPECS, ids=[s.engine for s in DOCUMENT_ENGINE_SPECS])
async def test_async_document_roundtrip_and_arrow(
    doc_spec: DocumentConformanceSpec,
    request: pytest.FixtureRequest,
) -> None:
    """Asynchronous document drivers mirror commands, async iteration, typed BSON, listing, and Arrow export."""
    cfg = _resolve_document_config(doc_spec, request)
    native = ensure_module(doc_spec.native_extension_module or "vertebra.db.adapters.mongodb._native")
    collection = f"vtb_conformance_async_{uuid.uuid4().hex[:12]}"
    driver = doc_spec.async_driver_cls(cfg)
    try:
        assert await driver.ping() is True
        raw_ping = await driver.run_raw_command(encode_bson({"ping": 1}))
        assert isinstance(raw_ping, bytes)
        assert len(raw_ping) >= 5

        typed_doc, expected_typed = _build_typed_bson_document(native)
        assert bson_size(typed_doc) == len(encode_bson(typed_doc))

        item_docs = [
            {"kind": "item", "idx": 1, "label": "alpha"},
            {"kind": "item", "idx": 2, "label": "beta"},
            {"kind": "item", "idx": 3, "label": "gamma"},
        ]
        insert_res = await driver.run_command({"insert": collection, "documents": [*item_docs, typed_doc]})
        assert insert_res.get("n") == 4

        async with await driver.run_cursor_command(
            {"find": collection, "filter": {"kind": "item"}}, batch_size=2
        ) as cmd_cur:
            cmd_docs = await cmd_cur.fetch_all()
        assert len(cmd_docs) == 3

        async with await driver.find(
            collection,
            {"kind": "item"},
            projection={"_id": 0, "idx": 1, "label": 1},
            sort={"idx": 1},
            limit=2,
        ) as find_cur:
            iterated = [doc async for doc in find_cur]
        assert iterated == [
            {"idx": 1, "label": "alpha"},
            {"idx": 2, "label": "beta"},
        ]

        async with await driver.find(collection, {"kind": "typed"}) as typed_cur:
            fetched_typed = await typed_cur.fetch_one()
        assert fetched_typed is not None
        _assert_typed_bson_roundtrip(fetched_typed, expected_typed)

        async with await driver.find(collection, {"kind": "item"}, raw=True) as raw_cur:
            raw_docs = await raw_cur.fetch_all()
        assert len(raw_docs) == 3
        assert all(isinstance(entry, bytes) for entry in raw_docs)

        pipeline = [
            {"$match": {"kind": "item"}},
            {"$project": {"_id": 0, "idx": 1, "label": 1}},
            {"$sort": {"idx": 1}},
        ]
        async with await driver.aggregate(collection, pipeline, max_time_ms=5000, allow_disk_use=True) as agg_cur:
            agg_docs = await agg_cur.fetch_all()
        assert agg_docs == [
            {"idx": 1, "label": "alpha"},
            {"idx": 2, "label": "beta"},
            {"idx": 3, "label": "gamma"},
        ]

        assert await driver.list_databases(name_only=True)
        listed_collections = await driver.list_collections(name_only=True)
        assert any(entry.get("name") == collection for entry in listed_collections)
        assert collection in await driver.list_collection_names()

        with await driver.aggregate_arrow(
            collection,
            pipeline,
            schema={"idx": "int64", "label": "utf8"},
            max_time_ms=5000,
            allow_disk_use=True,
        ) as arrow_cur:
            assert isinstance(arrow_cur, ArrowCursor)
            assert arrow_cur.columns == ["idx", "label"]
            assert arrow_cur.row_count == 3
            assert arrow_cur.to_pylist() == [
                {"idx": 1, "label": "alpha"},
                {"idx": 2, "label": "beta"},
                {"idx": 3, "label": "gamma"},
            ]

        with await driver.aggregate_arrow(
            collection,
            [{"$match": {"kind": "missing"}}],
            schema={"idx": "int64", "label": "utf8"},
        ) as empty_cur:
            assert isinstance(empty_cur, ArrowCursor)
            assert empty_cur.columns == ["idx", "label"]
            assert empty_cur.row_count == 0
            assert empty_cur.to_pylist() == []
    finally:
        with contextlib.suppress(DatabaseError):
            await driver.run_command({"drop": collection})
        await driver.aclose()


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("doc_spec", DOCUMENT_ENGINE_SPECS, ids=[s.engine for s in DOCUMENT_ENGINE_SPECS])
async def test_close_with_open_cursor_returns_promptly(
    doc_spec: DocumentConformanceSpec,
    mode: str,
    request: pytest.FixtureRequest,
) -> None:
    """Closing a document driver while a `batch_size=1` server cursor is open returns within 5 seconds."""
    cfg = _resolve_document_config(doc_spec, request)
    collection = f"vtb_conformance_close_{mode}_{uuid.uuid4().hex[:12]}"
    seed_docs = [
        {"kind": "close_probe", "seq": 1},
        {"kind": "close_probe", "seq": 2},
        {"kind": "close_probe", "seq": 3},
    ]
    try:
        if mode == "sync":
            driver = doc_spec.sync_driver_cls(cfg)
            driver.run_command({"insert": collection, "documents": seed_docs})
            cursor = driver.find(collection, {"kind": "close_probe"}, batch_size=1)
            first_doc = cursor.fetch_one()
            assert first_doc is not None
            started = time.monotonic()
            driver.close()
            elapsed = time.monotonic() - started
            assert elapsed < 5.0
            with pytest.raises(InterfaceError):
                cursor.fetch_all()
        else:
            async_driver = doc_spec.async_driver_cls(cfg)
            await async_driver.run_command({"insert": collection, "documents": seed_docs})
            async_cursor = await async_driver.find(collection, {"kind": "close_probe"}, batch_size=1)
            first_async_doc = await async_cursor.fetch_one()
            assert first_async_doc is not None
            started = time.monotonic()
            await async_driver.aclose()
            elapsed = time.monotonic() - started
            assert elapsed < 5.0
            with pytest.raises(InterfaceError):
                await async_cursor.fetch_all()
    finally:
        cleanup_driver = doc_spec.sync_driver_cls(cfg)
        try:
            with contextlib.suppress(DatabaseError):
                cleanup_driver.run_command({"drop": collection})
        finally:
            cleanup_driver.close()


def test_gcp_conformance_specs_encode_typed_null_json_and_error_contracts() -> None:
    """BigQuery and Spanner conformance specs produce valid typed NULL, JSON scalar, and DatabaseError contracts."""
    by_engine = {spec.engine: spec for spec in ENGINE_SPECS}
    bq_spec = by_engine["bigquery"]
    sp_spec = by_engine["spanner"]
    json_cases = {case.name: case for case in SCALAR_TYPE_CASES if case.comparison_kind == "json"}

    for spec in ENGINE_SPECS:
        assert all(issubclass(err_cls, DatabaseError) for err_cls in spec.constraint_error_types)
        assert all(issubclass(err_cls, DatabaseError) for err_cls in spec.invalid_sql_error_types)

    assert bq_spec.constraint_error_types == (BigQueryError,)
    assert sp_spec.constraint_error_types == (SpannerError,)

    bq_params = decode_json(
        BigQueryCore.encode_parameters_json(
            (
                1,
                bq_spec.bind_scalar_case(json_cases["json_dict"]),
                bq_spec.bind_scalar_case(json_cases["json_list"]),
                bq_spec.typed_null_int64(),
            )
        )
        or "[]"
    )
    assert bq_params[1] == {"type": "JSON", "value": encode_json(json_cases["json_dict"].input_value)}
    assert bq_params[2] == {"type": "JSON", "value": encode_json(json_cases["json_list"].input_value)}
    assert bq_params[3] == {"type": "INT64", "value": None}

    sp_params = decode_json(
        SpannerCore.encode_parameters_json(
            (
                1,
                sp_spec.bind_scalar_case(json_cases["json_dict"]),
                sp_spec.bind_scalar_case(json_cases["json_list"]),
                sp_spec.typed_null_int64(),
            )
        )
        or "{}"
    )
    assert sp_params["p2"] == {"type": "JSON", "value": encode_json(json_cases["json_dict"].input_value)}
    assert sp_params["p3"] == {"type": "JSON", "value": encode_json(json_cases["json_list"].input_value)}
    assert sp_params["p4"] == {"type": "INT64", "value": None}


@pytest.mark.parametrize(
    ("module_name", "docker_env", "expected_outcome"),
    [
        ("vertebra._vtb_conformance_absent", None, "skip"),
        ("vertebra._vtb_conformance_absent", "1", "fail"),
        ("vertebra._vtb_conformance_absent", "0", "skip"),
        ("json", "1", "ok"),
        (None, "1", "ok"),
    ],
    ids=[
        "missing_local",
        "missing_docker",
        "missing_docker_zero",
        "present",
        "no_module",
    ],
)
def test_require_native_module_outcome_by_docker_mode(
    monkeypatch: pytest.MonkeyPatch,
    module_name: str | None,
    docker_env: str | None,
    expected_outcome: str,
) -> None:
    """``_require_native_module`` skips missing modules locally and fails under Docker conformance."""
    base_spec = next(spec for spec in ENGINE_SPECS if spec.engine == "sqlite")
    spec = structs.replace(
        base_spec,
        native_extension_module=module_name,
    )
    if docker_env is None:
        monkeypatch.delenv(_CONFORMANCE_DOCKER_ENV, raising=False)
    else:
        monkeypatch.setenv(_CONFORMANCE_DOCKER_ENV, docker_env)
    if module_name is not None:
        reset_dependency_cache(module_name)
    expected_reason = "sqlite conformance requires the vertebra._vtb_conformance_absent native module"
    if expected_outcome == "skip":
        with pytest.raises(pytest.skip.Exception) as skip_exc:
            _require_native_module(spec)
        assert str(skip_exc.value) == expected_reason
    elif expected_outcome == "fail":
        with pytest.raises(pytest.fail.Exception) as fail_exc:
            _require_native_module(spec)
        assert str(fail_exc.value) == expected_reason
    else:
        _require_native_module(spec)


def test_live_engine_params_emit_unmarked_params() -> None:
    """``_build_live_engine_params`` emits unmarked ``pytest.param`` entries for every spec variant."""
    base_spec = next(spec for spec in ENGINE_SPECS if spec.engine == "sqlite")
    absent_spec = structs.replace(
        base_spec,
        engine="absent",
        native_extension_module="vertebra._vtb_conformance_absent",
    )
    present_spec = structs.replace(
        base_spec,
        engine="present",
        native_extension_module="json",
    )
    params = _build_live_engine_params((absent_spec, present_spec), env={})
    assert [param.id for param in params] == ["absent", "present"]
    assert [param.marks for param in params] == [(), ()]


def test_resolve_live_config_checks_native_module_before_credentials(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    request: pytest.FixtureRequest,
) -> None:
    """``_resolve_live_config`` checks the native module before BigQuery credential skips."""
    bq_spec = next(spec for spec in ENGINE_SPECS if spec.engine == "bigquery")
    spec = structs.replace(bq_spec, native_extension_module="vertebra._vtb_conformance_absent")
    monkeypatch.delenv("VERTEBRA_CONFORMANCE_BIGQUERY_DSN", raising=False)
    monkeypatch.delenv(_CONFORMANCE_DOCKER_ENV, raising=False)
    reset_dependency_cache("vertebra._vtb_conformance_absent")
    with pytest.raises(pytest.skip.Exception) as skip_exc:
        _resolve_live_config(spec, tmp_path, request)
    assert str(skip_exc.value) == "bigquery conformance requires the vertebra._vtb_conformance_absent native module"


def test_mssql_driver_raises_missing_dependency_when_wheel_absent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify SyncMSSQLDriver and AsyncMSSQLDriver fail loud with MissingDependencyError when vertebra.db.adapters.mssql._native is absent."""
    monkeypatch.setitem(sys.modules, "vertebra.db.adapters.mssql._native", None)
    reset_dependency_cache("vertebra.db.adapters.mssql._native")
    try:
        with pytest.raises(MissingDependencyError, match=r"vertebra-core\[mssql\]"):
            SyncMSSQLDriver()
        with pytest.raises(MissingDependencyError, match=r"vertebra-core\[mssql\]"):
            AsyncMSSQLDriver()
    finally:
        reset_dependency_cache("vertebra.db.adapters.mssql._native")


async def test_sybase_driver_raises_missing_dependency_when_wheel_absent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify SyncSybaseDriver and AsyncSybaseDriver fail loud with MissingDependencyError when vertebra.db.adapters.sybase._native is absent."""
    monkeypatch.setitem(sys.modules, "vertebra.db.adapters.sybase._native", None)
    reset_dependency_cache("vertebra.db.adapters.sybase._native")
    try:
        with pytest.raises(MissingDependencyError, match=r"vertebra-core\[sybase\]"):
            SyncSybaseDriver().connect()
        with pytest.raises(MissingDependencyError, match=r"vertebra-core\[sybase\]"):
            await AsyncSybaseDriver().connect()
    finally:
        reset_dependency_cache("vertebra.db.adapters.sybase._native")


def test_redis_driver_raises_missing_dependency_when_wheel_absent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify SyncRedisDriver and AsyncRedisDriver fail loud with MissingDependencyError when vertebra.db.adapters.redis._native is absent."""
    monkeypatch.setitem(sys.modules, "vertebra.db.adapters.redis._native", None)
    reset_dependency_cache("vertebra.db.adapters.redis._native")
    try:
        with pytest.raises(MissingDependencyError, match=r"vertebra-core\[redis\]"):
            SyncRedisDriver()
        with pytest.raises(MissingDependencyError, match=r"vertebra-core\[redis\]"):
            AsyncRedisDriver()
    finally:
        reset_dependency_cache("vertebra.db.adapters.redis._native")


def test_valkey_driver_raises_missing_dependency_when_wheel_absent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify SyncValkeyDriver and AsyncValkeyDriver fail loud with MissingDependencyError when vertebra.db.adapters.valkey._native is absent."""
    monkeypatch.setitem(sys.modules, "vertebra.db.adapters.valkey._native", None)
    reset_dependency_cache("vertebra.db.adapters.valkey._native")
    try:
        with pytest.raises(MissingDependencyError, match=r"vertebra-core\[valkey\]"):
            SyncValkeyDriver()
        with pytest.raises(MissingDependencyError, match=r"vertebra-core\[valkey\]"):
            AsyncValkeyDriver()
    finally:
        reset_dependency_cache("vertebra.db.adapters.valkey._native")


def test_postgres_conformance_spec_and_version_matrix() -> None:
    """PostgreSQL conformance enables pipelines, native types DDL, and expands 14..19."""
    pg_spec = next(spec for spec in ENGINE_SPECS if spec.engine == "postgres")
    assert pg_spec.supports_pipeline is True
    assert pg_spec.native_extension_module == "vertebra.db.adapters.postgres._native"
    assert "BYTEA" in pg_spec.types_ddl
    assert "NUMERIC(18, 4)" in pg_spec.types_ddl
    assert "TIMESTAMPTZ" in pg_spec.types_ddl
    assert "JSONB" in pg_spec.types_ddl
    assert "BLOB" not in pg_spec.types_ddl

    params = _build_live_engine_params((pg_spec,), env={})
    assert [param.id for param in params] == [
        "postgres-14",
        "postgres-15",
        "postgres-16",
        "postgres-17",
        "postgres-18",
        "postgres-19",
    ]
    assert all(param.marks == () for param in params)
    assert [param.values[0].container_fixture for param in params] == [
        "vtb_postgres_14_config",
        "vtb_postgres_15_config",
        "vtb_postgres_16_config",
        "vtb_postgres_17_config",
        "vtb_postgres_18_config",
        "vtb_postgres_19_config",
    ]


@pytest.mark.parametrize(
    ("env", "expected_ids"),
    [
        (
            {"VERTEBRA_CONFORMANCE_ENGINES": "postgres", "VERTEBRA_CONFORMANCE_POSTGRES_VERSION": "17"},
            ["postgres-17"],
        ),
        (
            {"VERTEBRA_CONFORMANCE_ENGINES": "postgres", "VERTEBRA_CONFORMANCE_POSTGRES_VERSION": "14, 18"},
            ["postgres-14", "postgres-18"],
        ),
        (
            {"VERTEBRA_CONFORMANCE_ENGINES": "sqlite, postgres", "VERTEBRA_CONFORMANCE_POSTGRES_VERSION": "16"},
            ["sqlite", "postgres-16"],
        ),
    ],
)
def test_live_engine_params_honor_engine_and_pg_version_env_filters(
    env: dict[str, str],
    expected_ids: list[str],
) -> None:
    """Verify conformance collection filters engines and PostgreSQL versions without pytest -k deselections."""
    params = _build_live_engine_params(ENGINE_SPECS, env=env)
    assert [param.id for param in params] == expected_ids


def test_live_engine_params_reject_unknown_postgres_version() -> None:
    """Verify unsupported VERTEBRA_CONFORMANCE_POSTGRES_VERSION tokens fail immediately at collection."""
    with pytest.raises(ValueError, match="Unsupported VERTEBRA_CONFORMANCE_POSTGRES_VERSION"):
        _build_live_engine_params(ENGINE_SPECS, env={"VERTEBRA_CONFORMANCE_POSTGRES_VERSION": "99"})


@pytest.mark.parametrize(
    ("cache_spec", "engines_env", "should_skip"),
    [
        (CACHE_ENGINE_SPECS[0], "postgres", True),
        (CACHE_ENGINE_SPECS[1], "postgres", True),
        (CACHE_ENGINE_SPECS[0], "redis", False),
        (CACHE_ENGINE_SPECS[1], "postgres,valkey", False),
    ],
)
def test_resolve_cache_config_honors_engine_env_filter(
    cache_spec: CacheConformanceSpec,
    engines_env: str,
    should_skip: bool,
    monkeypatch: pytest.MonkeyPatch,
    request: pytest.FixtureRequest,
) -> None:
    """Verify `_resolve_cache_config` skips non-selected cache engines before starting Docker fixtures."""
    monkeypatch.setattr(sys.modules[__name__], "ensure_module", lambda _module_name: None)
    monkeypatch.setenv("VERTEBRA_CONFORMANCE_ENGINES", engines_env)
    monkeypatch.setenv(cache_spec.env_dsn_vars[0], cache_spec.tcp_url)
    if should_skip:
        with pytest.raises(pytest.skip.Exception, match="excluded by VERTEBRA_CONFORMANCE_ENGINES"):
            _resolve_cache_config(cache_spec, request)
        return
    resolved = _resolve_cache_config(cache_spec, request)
    assert isinstance(resolved, cache_spec.config_cls)
    assert resolved == cache_spec.config_cls.from_url(cache_spec.tcp_url)


@pytest.mark.parametrize(
    ("doc_spec", "engines_env", "should_skip"),
    [
        (DOCUMENT_ENGINE_SPECS[0], "postgres", True),
        (DOCUMENT_ENGINE_SPECS[0], "mongodb", False),
        (DOCUMENT_ENGINE_SPECS[0], "postgres,mongodb", False),
    ],
)
def test_resolve_document_config_honors_engine_env_filter(
    doc_spec: DocumentConformanceSpec,
    engines_env: str,
    should_skip: bool,
    monkeypatch: pytest.MonkeyPatch,
    request: pytest.FixtureRequest,
) -> None:
    """Verify `_resolve_document_config` skips non-selected document engines before starting Docker fixtures."""
    monkeypatch.setattr(sys.modules[__name__], "ensure_module", lambda _module_name: None)
    monkeypatch.setenv("VERTEBRA_CONFORMANCE_ENGINES", engines_env)
    monkeypatch.setenv(doc_spec.env_dsn_vars[0], doc_spec.tcp_url)
    if should_skip:
        with pytest.raises(pytest.skip.Exception, match="excluded by VERTEBRA_CONFORMANCE_ENGINES"):
            _resolve_document_config(doc_spec, request)
        return
    resolved = _resolve_document_config(doc_spec, request)
    assert isinstance(resolved, doc_spec.config_cls)
    assert resolved == doc_spec.config_cls.from_url(doc_spec.tcp_url)


@pytest.mark.parametrize(
    "type_case",
    [case for case in SCALAR_TYPE_CASES if case.comparison_kind == "json"],
    ids=[case.name for case in SCALAR_TYPE_CASES if case.comparison_kind == "json"],
)
def test_postgres_conformance_wraps_json_cases_with_pg_json(type_case: ScalarTypeCase) -> None:
    """PostgreSQL conformance binds dicts and heterogeneous JSON lists via ``PgJSON``."""
    pg_spec = next(spec for spec in ENGINE_SPECS if spec.engine == "postgres")
    bound = pg_spec.bind_scalar_case(type_case)
    assert isinstance(bound, PgJSON)
    assert bound.value == type_case.input_value
