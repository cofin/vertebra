"""Engine-parametrized contract tests for Vertebra SQLSpec adapters."""

import asyncio
import contextlib
import inspect
import json
import sqlite3
import subprocess
import sys
import threading
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Generator, Mapping, Sequence
from contextlib import asynccontextmanager, contextmanager, nullcontext
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta, timezone
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, ClassVar, Literal, NoReturn, cast
from unittest.mock import AsyncMock, Mock
from uuid import UUID

import msgspec
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from sqlalchemy import Column, MetaData, String, Table, bindparam, column, create_engine, delete, insert, select, table
from sqlalchemy.dialects.postgresql import ARRAY, JSONB
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.engine.interfaces import BindTyping
from sqlalchemy.ext.asyncio import create_async_engine
from sqlglot import parse_one
from sqlspec import SQL, SQLResult, StatementConfig, StatementStack, sql
from sqlspec.core import ArrowResult, ParameterStyle, StackResult, TypedParameter
from sqlspec.core._pipeline import StatementPipelineRegistry
from sqlspec.core.cache import get_cache_config
from sqlspec.core.filters import LimitOffsetFilter, NullFilter
from sqlspec.core.hashing import hash_optimized_expression
from sqlspec.data_dictionary import MetadataCapabilityProfile, VersionInfo, get_data_dictionary_loader
from sqlspec.data_dictionary.dialects.db2.dictionary import Db2AsyncDataDictionary as UpstreamDb2AsyncDataDictionary
from sqlspec.data_dictionary.dialects.db2.dictionary import Db2SyncDataDictionary as UpstreamDb2SyncDataDictionary
from sqlspec.exceptions import (
    CheckViolationError,
    ConnectionTimeoutError,
    DatabaseConnectionError,
    DataError,
    DeadlockError,
    DialectNotSupportedError,
    ForeignKeyViolationError,
    IntegrityError,
    MigrationError,
    NotFoundError,
    NotNullViolationError,
    OperationalError,
    OperationCancelledError,
    PermissionDeniedError,
    QueryTimeoutError,
    SerializationConflictError,
    SQLParsingError,
    SQLSpecError,
    StackExecutionError,
    TransactionError,
    UniqueViolationError,
)
from sqlspec.exceptions import DialectNotSupportedError as SQLSpecDialectNotSupportedError
from sqlspec.exceptions import ImproperConfigurationError as SQLSpecImproperConfigurationError
from sqlspec.exceptions import NotFoundError as SQLSpecNotFoundError
from sqlspec.extensions.litestar.store import CompanionIndex
from sqlspec.migrations.context import MigrationContext
from sqlspec.migrations.runner import AsyncMigrationRunner, SyncMigrationRunner
from sqlspec.migrations.schema import DropStatement
from sqlspec.utils.adapters import resolve_adapter_name, resolve_extension_store_class
from sqlspec.utils.schema import to_schema as sqlspec_to_schema

import vertebra.db.adapters.oracle._native as _oracle_native
from tests._support import enter_context, settle
from tests._support.sql import (
    CountingAsyncCursor,
    CountingSyncCursor,
    FakeAsyncPool,
    FakeCursorWithRowId,
    FakeSyncPool,
    InMemoryBigQueryEngine,
    RecordingAsyncConn,
    RecordingAsyncCursor,
    RecordingSyncConn,
    RecordingSyncCursor,
    SavepointAsyncConn,
    SavepointSyncConn,
    SimulatedAsyncCoreDriver,
    SimulatedSyncCoreDriver,
    StoreFakeSpannerClient,
    TrackingStream,
)
from tests._support.sql_adapters.bigquery import MockBigQueryRestServer
from tests._support.sql_adapters.oracle import (
    StubAsyncOracleClient,
    StubAsyncOracleCursor,
    StubAsyncOraclePool,
    StubSyncOracleClient,
    StubSyncOracleCursor,
    StubSyncOraclePool,
    reserve_closed_local_port,
)
from tests._support.sql_adapters.spanner import (
    ClosableFakeSpannerClient,
    FakeAsyncSpannerClient,
    in_process_spanner_wire_server,
)
from tests.unit.db.adapters.postgres._doubles.ports import (
    CountingAsyncPool,
    CountingSyncPool,
    FakeAsyncPostgresPool,
    FakePostgresCluster,
    FakeSyncPostgresPool,
)
from vertebra._vertebra import ArrowCursor as RustArrowCursor
from vertebra._vertebra import (
    BigQueryError,
    BigQueryRowError,
    ConnectionFailure,
    DatabaseError,
    GoogleCloudAuthError,
    GoogleCloudError,
    NotSupportedError,
    QueryCancelledError,
    RawJsonResponse,
    RawMsgPackResponse,
    SerializationFailure,
    SpannerAbortedError,
    SpannerError,
    SyncGcpTokenCache,
)
from vertebra._vertebra import IntegrityError as NativeIntegrityError
from vertebra._vertebra import NotFoundError as NativeNotFoundError
from vertebra.db.adapters.bigquery import AsyncBigQueryDriver as CoreAsyncBigQueryDriver
from vertebra.db.adapters.bigquery import BigQueryConfig, BigQueryDryRunResult, ObjectRef, ObjectTableConfig
from vertebra.db.adapters.bigquery import SyncBigQueryDriver as CoreSyncBigQueryDriver
from vertebra.db.adapters.bigquery._native import SyncBigQueryCursor
from vertebra.db.adapters.databricks import DatabricksConfig
from vertebra.db.adapters.datafusion.config import DataFusionConfig, TableRegistration
from vertebra.db.adapters.datafusion.driver import DataFusionEngine
from vertebra.db.adapters.db2 import AsyncDB2Driver, DB2Config, SyncDB2Driver
from vertebra.db.adapters.duckdb import AsyncDuckDBDriver, DuckDBConfig, DuckDBSecretConfig, SyncDuckDBDriver
from vertebra.db.adapters.mssql import AsyncMSSQLDriver, MSSQLConfig, SyncMSSQLDriver
from vertebra.db.adapters.mysql import AsyncMySQLDriver, MySQLConfig, SyncMySQLDriver
from vertebra.db.adapters.oracle import AsyncOracleDriver, OracleConfig, SyncOracleDriver
from vertebra.db.adapters.postgres import AsyncPostgreSQLDriver, PostgreSQLConfig, SyncPostgreSQLDriver
from vertebra.db.adapters.postgres.types import PgJSON, PostgresQueryResult
from vertebra.db.adapters.spanner import (
    AsyncSpannerDriver,
    Mutation,
    MutationGroup,
    SpannerConfig,
    StalenessBound,
    SyncSpannerDriver,
)
from vertebra.db.adapters.spanner._native import SyncSpannerCursor
from vertebra.db.adapters.spanner.farmhash import farm_fingerprint64
from vertebra.db.adapters.sqlite import AsyncSQLiteDriver, SQLiteConfig, SyncSQLiteDriver
from vertebra.db.adapters.sybase import AsyncSybaseDriver, SybaseConfig, SyncSybaseDriver
from vertebra.db.arrow import ArrowCursor
from vertebra.db.dbapi import AsyncDBAPIConnection, SyncDBAPIConnection, connect
from vertebra.db.rls import TenantPredicate, TenantScopeConfig
from vertebra.extensions.sqlalchemy.dialects import AsyncPostgreSQLDialect, SyncPostgreSQLDialect
from vertebra.extensions.sqlalchemy.types import PgVector
from vertebra.extensions.sqlspec.adapters.bigquery import (
    BigQueryAsyncConfig,
    BigQueryAsyncDataDictionary,
    BigQueryAsyncDriver,
    BigQueryConnection,
    BigQueryConnectionQueryJob,
    BigQueryMetadataScope,
    BigQuerySyncConfig,
    BigQuerySyncDataDictionary,
    BigQuerySyncDriver,
)
from vertebra.extensions.sqlspec.adapters.bigquery import core as bq_core
from vertebra.extensions.sqlspec.adapters.bigquery import driver as bq_driver_mod
from vertebra.extensions.sqlspec.adapters.bigquery.core import (
    compile_bigquery_statement,
    encode_typed_bigquery_parameters,
    is_compound_googlesql_script,
)
from vertebra.extensions.sqlspec.adapters.bigquery.core import (
    default_statement_config as bigquery_default_statement_config,
)
from vertebra.extensions.sqlspec.adapters.bigquery.driver import _open_cursor
from vertebra.extensions.sqlspec.adapters.databricks.config import (
    DatabricksAsyncConfig,
    DatabricksAsyncConnectionContext,
    DatabricksAsyncSessionContext,
    DatabricksConnectionParams,
    DatabricksDriverFeatures,
    DatabricksPoolParams,
    DatabricksSyncConfig,
    DatabricksSyncConnectionContext,
    DatabricksSyncSessionContext,
)
from vertebra.extensions.sqlspec.adapters.databricks.core import (
    build_connection_config as build_databricks_connection_config,
)
from vertebra.extensions.sqlspec.adapters.databricks.core import (
    databricks_row_value,
    is_databricks_table_missing,
    qualify_databricks_table,
    quote_databricks_identifier,
    split_databricks_table_name,
)
from vertebra.extensions.sqlspec.adapters.databricks.core import (
    driver_profile as databricks_driver_profile,
)
from vertebra.extensions.sqlspec.adapters.databricks.data_dictionary import (
    DatabricksAsyncDataDictionary,
    DatabricksSyncDataDictionary,
    _format_qualified_table,
)
from vertebra.extensions.sqlspec.adapters.databricks.driver import DatabricksAsyncDriver, DatabricksSyncDriver
from vertebra.extensions.sqlspec.adapters.datafusion.config import (
    DataFusionAsyncConfig,
    DataFusionAsyncConnectionContext,
    DataFusionAsyncSessionContext,
    DataFusionConnectionParams,
    DataFusionDriverFeatures,
    DataFusionPoolParams,
    DataFusionSyncConfig,
    DataFusionSyncConnectionContext,
    DataFusionSyncSessionContext,
)
from vertebra.extensions.sqlspec.adapters.datafusion.core import (
    build_connection_config as build_datafusion_connection_config,
)
from vertebra.extensions.sqlspec.adapters.datafusion.core import (
    coerce_table_registrations,
    datafusion_row_value,
    enable_information_schema,
    is_datafusion_table_missing,
    quote_datafusion_identifier,
)
from vertebra.extensions.sqlspec.adapters.datafusion.core import (
    default_statement_config as datafusion_default_statement_config,
)
from vertebra.extensions.sqlspec.adapters.datafusion.core import (
    driver_profile as datafusion_driver_profile,
)
from vertebra.extensions.sqlspec.adapters.datafusion.core import (
    escape_sql_literal as datafusion_escape_sql_literal,
)
from vertebra.extensions.sqlspec.adapters.datafusion.core import (
    split_schema_and_table as datafusion_split_schema_and_table,
)
from vertebra.extensions.sqlspec.adapters.datafusion.data_dictionary import (
    DATAFUSION_CONFIG,
    DataFusionAsyncDataDictionary,
    DataFusionSyncDataDictionary,
)
from vertebra.extensions.sqlspec.adapters.datafusion.driver import DataFusionAsyncDriver, DataFusionSyncDriver
from vertebra.extensions.sqlspec.adapters.db2.config import (
    DB2AsyncConfig,
    DB2AsyncConnectionContext,
    DB2AsyncSessionContext,
    DB2ConnectionParams,
    DB2DriverFeatures,
    DB2PoolParams,
    DB2SyncConfig,
    DB2SyncConnectionContext,
    DB2SyncSessionContext,
)
from vertebra.extensions.sqlspec.adapters.db2.core import (
    build_connection_config as build_db2_connection_config,
)
from vertebra.extensions.sqlspec.adapters.db2.core import (
    db2_row_value,
    db2_table_ref,
    extract_db2_sqlcode,
    is_db2_table_missing,
    quote_db2_identifier,
    split_db2_table_name,
)
from vertebra.extensions.sqlspec.adapters.db2.core import (
    driver_profile as db2_driver_profile,
)
from vertebra.extensions.sqlspec.adapters.db2.core import (
    escape_sql_literal as db2_escape_sql_literal,
)
from vertebra.extensions.sqlspec.adapters.db2.driver import (
    DB2AsyncDataDictionary,
    DB2AsyncDriver,
    DB2SyncDataDictionary,
    DB2SyncDriver,
    Db2VersionInfo,
)
from vertebra.extensions.sqlspec.adapters.duckdb import (
    DUCKDB_COPY_FILENAME_FOLLOWS_QUERY,
    DuckDBAsyncConfig,
    DuckDBAsyncDataDictionary,
    DuckDBAsyncDriver,
    DuckDBConnectionParams,
    DuckDBDriverFeatures,
    DuckDBEventQueueStore,
    DuckDBLitestarStore,
    DuckDBPoolParams,
    DuckDBSyncConfig,
    DuckDBSyncDataDictionary,
    DuckDBSyncDriver,
    build_duckdb_copy_sql,
    description_has_arrow_divergent_types,
    duckdb_copy_filename_follows_query,
    order_duckdb_copy_parameters,
)
from vertebra.extensions.sqlspec.adapters.duckdb import build_connection_config as build_duckdb_connection_config
from vertebra.extensions.sqlspec.adapters.duckdb.core import map_duckdb_exception
from vertebra.extensions.sqlspec.adapters.mssql import AzureEntraTokenProvider as SQLSpecMSSQLAzureEntraTokenProvider
from vertebra.extensions.sqlspec.adapters.mssql import (
    MSSQLAsyncConfig,
    MSSQLAsyncDataDictionary,
    MSSQLAsyncDriver,
    MSSQLConnectionParams,
    MSSQLEventQueueStore,
    MSSQLLitestarStore,
    MSSQLPoolParams,
    MSSQLSyncConfig,
    MSSQLSyncDataDictionary,
    MSSQLSyncDriver,
    rewrite_mssql_placeholders,
)
from vertebra.extensions.sqlspec.adapters.mssql import build_connection_config as build_mssql_connection_config
from vertebra.extensions.sqlspec.adapters.mssql.core import build_session_context_sql, build_tenant_predicate_sql
from vertebra.extensions.sqlspec.adapters.mssql.core import quote_bracket_identifier as mssql_quote_bracket_identifier
from vertebra.extensions.sqlspec.adapters.mysql import (
    MySQLAsyncConfig,
    MySQLAsyncDataDictionary,
    MySQLAsyncDriver,
    MySQLEventQueueStore,
    MySQLLitestarStore,
    MySQLSyncConfig,
    MySQLSyncDataDictionary,
    MySQLSyncDriver,
)
from vertebra.extensions.sqlspec.adapters.mysql import build_statement_config as build_mysql_statement_config
from vertebra.extensions.sqlspec.adapters.mysql.core import mysql_table_options
from vertebra.extensions.sqlspec.adapters.oracle import (
    OracleAsyncConfig,
    OracleConnectionParams,
    OracleDriverFeatures,
    OraclePoolParams,
    OracleSessionContextConfig,
    OracleSyncConfig,
    build_duality_etag_update_sql,
    extract_duality_view_etag,
    inject_duality_view_etag,
)
from vertebra.extensions.sqlspec.adapters.oracle import OracleAsyncDriver as SQLSpecOracleAsyncDriver
from vertebra.extensions.sqlspec.adapters.oracle import OracleSyncDriver as SQLSpecOracleSyncDriver
from vertebra.extensions.sqlspec.adapters.oracle.core import build_oracle_statement_config
from vertebra.extensions.sqlspec.adapters.oracle.driver import (
    _execute_accepts_suspend_on_success,
    _oracle_cache_hit_callables,
)
from vertebra.extensions.sqlspec.adapters.postgres import (
    PostgresAsyncConfig,
    PostgresConnectionParams,
    PostgresDriverFeatures,
    PostgresPoolParams,
    PostgresSyncConfig,
)
from vertebra.extensions.sqlspec.adapters.postgres import PostgresAsyncDriver as SQLSpecPostgresAsyncDriver
from vertebra.extensions.sqlspec.adapters.postgres import PostgresSyncDriver as SQLSpecPostgresSyncDriver
from vertebra.extensions.sqlspec.adapters.postgres.core import (
    build_postgres_statement_config,
    coerce_postgres_json_casts,
    compile_postgres_numeric_transport,
)
from vertebra.extensions.sqlspec.adapters.spanner import (
    SpangresAsyncConfig,
    SpangresSyncConfig,
    SpannerAsyncConfig,
    SpannerAsyncDataDictionary,
    SpannerAsyncDriver,
    SpannerConnection,
    SpannerLitestarStore,
    SpannerSyncConfig,
    SpannerSyncDataDictionary,
    SpannerSyncDriver,
    encode_spanner_parameters,
)
from vertebra.extensions.sqlspec.adapters.spanner import SpannerAsyncDriver as SQLSpecAsyncSpannerDriver
from vertebra.extensions.sqlspec.adapters.spanner import SpannerSyncDriver as SQLSpecSyncSpannerDriver
from vertebra.extensions.sqlspec.adapters.spanner.core import (
    compile_spanner_statement,
    farm_fingerprint_shard,
    farmhash_fingerprint64,
    normalize_spanner_dialect,
)
from vertebra.extensions.sqlspec.adapters.spanner.core import (
    default_statement_config as spanner_default_statement_config,
)
from vertebra.extensions.sqlspec.adapters.sqlite import (
    SQLiteAsyncConfig,
    SQLiteAsyncDataDictionary,
    SQLiteAsyncDriver,
    SQLiteEventQueueStore,
    SQLiteLitestarStore,
    SQLiteSyncConfig,
    SQLiteSyncDataDictionary,
    SQLiteSyncDriver,
    datetime_to_julian,
    julian_to_datetime,
)
from vertebra.extensions.sqlspec.adapters.sqlite.core import (
    default_statement_config as sqlite_default_statement_config,
)
from vertebra.extensions.sqlspec.adapters.sqlite.core import driver_profile as sqlite_driver_profile
from vertebra.extensions.sqlspec.adapters.sqlite.core import extension_pragma_statements
from vertebra.extensions.sqlspec.adapters.sybase.config import (
    SybaseAsyncConfig,
    SybaseAsyncConnectionContext,
    SybaseAsyncSessionContext,
    SybaseConnectionParams,
    SybaseDriverFeatures,
    SybasePoolParams,
    SybaseSyncConfig,
    SybaseSyncConnectionContext,
    SybaseSyncSessionContext,
)
from vertebra.extensions.sqlspec.adapters.sybase.core import (
    SYBASE_TABLE_NOT_FOUND_ERROR,
    extract_sybase_error_number,
    is_sybase_table_missing,
    map_sybase_exception,
    rewrite_sybase_placeholders,
    sybase_row_value,
    sybase_table_ref,
)
from vertebra.extensions.sqlspec.adapters.sybase.core import (
    build_connection_config as build_sybase_connection_config,
)
from vertebra.extensions.sqlspec.adapters.sybase.core import (
    driver_profile as sybase_driver_profile,
)
from vertebra.extensions.sqlspec.adapters.sybase.core import (
    escape_sql_literal as sybase_escape_sql_literal,
)
from vertebra.extensions.sqlspec.adapters.sybase.core import (
    quote_bracket_identifier as sybase_quote_bracket_identifier,
)
from vertebra.extensions.sqlspec.adapters.sybase.core import (
    split_schema_and_table as sybase_split_schema_and_table,
)
from vertebra.extensions.sqlspec.adapters.sybase.data_dictionary import (
    SybaseAsyncDataDictionary,
    SybaseSyncDataDictionary,
    SybaseVersionInfo,
    _rewrite_sybase_cross_joins,
)
from vertebra.extensions.sqlspec.adapters.sybase.driver import SybaseAsyncDriver, SybaseSyncDriver
from vertebra.extensions.sqlspec.driver import helpers as helpers_mod
from vertebra.extensions.sqlspec.driver import native_statement_config
from vertebra.extensions.sqlspec.driver.base import BaseAsyncDriver, BaseSyncDriver
from vertebra.extensions.sqlspec.driver.config import AsyncAdapterConfig, SyncAdapterConfig
from vertebra.extensions.sqlspec.driver.helpers import ensure_utc
from vertebra.extensions.sqlspec.driver.helpers import map_native_database_exception as shared_mapper
from vertebra.extensions.sqlspec.statement import build_cached_statement_config
from vertebra.extensions.sqlspec.storage import SQLSpecObjectStoreBackend
from vertebra.storage import MemoryConfig, SyncObjectStore
from vertebra.typing import ImproperConfigurationError, MissingDependencyError
from vertebra.utils.module_loader import import_module, import_optional
from vertebra.utils.serializers import decode_json, decode_msgpack, encode_json

if TYPE_CHECKING:
    from types import ModuleType


class _DummyConnection:
    """Minimal connection double for reconciler context validation."""


class _StubCodeError(Exception):
    """Test error carrying optional DB-API ``errno``, ``sqlstate``, ``sqlcode``, ``status_code``, and ``error_class``."""

    def __init__(self, message: str, **attrs: Any) -> None:
        super().__init__(message)
        for key, value in attrs.items():
            if value is not None:
                setattr(self, key, value)


class _HttpStatusError(_StubCodeError):
    """Test error carrying an HTTP ``status_code`` attribute for BigQuery mapping."""


class _CodedSpannerError(SpannerError):
    """Test subclass enabling explicit gRPC ``code`` attachment on ``SpannerError``."""


def _make_spanner_error(message: str, code: int | None = None) -> SpannerError:
    """Create a ``SpannerError`` with an optional gRPC numeric status code."""
    if code is None:
        return SpannerError(message)
    exc = _CodedSpannerError(message)
    exc.code = code
    return exc


def _sqlite_exception_cases() -> tuple[tuple[BaseException, type[Exception] | None], ...]:
    """Return SQLite native error translation cases."""
    return (
        (RuntimeError("UNIQUE constraint failed: users.email"), UniqueViolationError),
        (RuntimeError("FOREIGN KEY constraint failed"), ForeignKeyViolationError),
        (RuntimeError("NOT NULL constraint failed: users.name"), NotNullViolationError),
        (RuntimeError("CHECK constraint failed: pos"), CheckViolationError),
        (RuntimeError("database is locked (SQLITE_BUSY)"), OperationalError),
        (RuntimeError("SQLITE_INTERRUPT"), OperationCancelledError),
        (RuntimeError("no such table: missing"), SQLParsingError),
    )


def _mysql_exception_cases() -> tuple[tuple[BaseException, type[Exception] | None], ...]:
    """Return MySQL native error translation cases."""
    return (
        (_StubCodeError("Duplicate entry", errno=1062), UniqueViolationError),
        (_StubCodeError("Cannot add child row", errno=1452), ForeignKeyViolationError),
        (_StubCodeError("Column cannot be null", errno=1048), NotNullViolationError),
        (_StubCodeError("Check constraint violated", errno=3819), CheckViolationError),
        (_StubCodeError("Deadlock found", errno=1213), DeadlockError),
        (_StubCodeError("Lock wait timeout exceeded", errno=1205), QueryTimeoutError),
        (_StubCodeError("Lost connection", errno=2013), ConnectionTimeoutError),
        (_StubCodeError("Access denied", errno=1045), PermissionDeniedError),
    )


def _mssql_exception_cases() -> tuple[tuple[BaseException, type[Exception] | None], ...]:
    """Return MSSQL native error translation cases."""
    return (
        (_StubCodeError("Violation of PRIMARY KEY", errno=2627), UniqueViolationError),
        (_StubCodeError("FOREIGN KEY constraint conflict", errno=547), ForeignKeyViolationError),
        (_StubCodeError("CHECK constraint conflict", errno=547), CheckViolationError),
        (_StubCodeError("Cannot insert NULL", errno=515), NotNullViolationError),
        (_StubCodeError("Snapshot isolation conflict", errno=3960), SerializationConflictError),
        (_StubCodeError("Deadlock victim", errno=1205), DeadlockError),
        (_StubCodeError("Login failed", errno=18456), PermissionDeniedError),
        (_StubCodeError("Timeout", sqlstate="HYT00"), QueryTimeoutError),
        (_StubCodeError("Link failure", sqlstate="08S01"), DatabaseConnectionError),
    )


def _duckdb_exception_cases() -> tuple[tuple[BaseException, type[Exception] | None], ...]:
    """Return DuckDB native error translation cases."""
    return (
        (RuntimeError("Constraint Error: Duplicate key violates primary key constraint"), UniqueViolationError),
        (RuntimeError("Catalog Error: Table items does not exist!"), NotFoundError),
        (RuntimeError("Binder Error: Referenced column missing"), SQLParsingError),
        (RuntimeError("TransactionContext Error: Conflict on commit"), SerializationConflictError),
        (RuntimeError("Conversion Error: Could not convert string to INT32"), DataError),
        (RuntimeError("InterruptException: Interrupted"), OperationCancelledError),
    )


def _postgres_exception_cases() -> tuple[tuple[BaseException, type[Exception] | None], ...]:
    """Return PostgreSQL native error translation cases."""
    return (
        (_StubCodeError("duplicate key value violates unique constraint", sqlstate="23505"), UniqueViolationError),
        (
            _StubCodeError("insert or update violates foreign key constraint", sqlstate="23503"),
            ForeignKeyViolationError,
        ),
        (_StubCodeError("null value in column violates not-null constraint", sqlstate="23502"), NotNullViolationError),
        (_StubCodeError("new row violates check constraint", sqlstate="23514"), CheckViolationError),
        (_StubCodeError("deadlock detected", sqlstate="40P01"), DeadlockError),
        (_StubCodeError("could not serialize access", sqlstate="40001"), SerializationConflictError),
        (_StubCodeError("relation does not exist", sqlstate="42P01"), SQLParsingError),
    )


def _oracle_exception_cases() -> tuple[tuple[BaseException, type[Exception] | None], ...]:
    """Return Oracle native error translation cases."""
    return (
        (RuntimeError("ORA-00001: unique constraint violated"), UniqueViolationError),
        (RuntimeError("ORA-02291: integrity constraint violated - parent key not found"), ForeignKeyViolationError),
        (RuntimeError("ORA-01400: cannot insert NULL"), NotNullViolationError),
        (RuntimeError("ORA-02290: check constraint violated"), CheckViolationError),
        (RuntimeError("ORA-00060: deadlock detected while waiting for resource"), DeadlockError),
        (RuntimeError("ORA-08177: can't serialize access for this transaction"), SerializationConflictError),
        (RuntimeError("ORA-00942: table or view does not exist"), SQLParsingError),
    )


def _bigquery_exception_cases() -> tuple[tuple[BaseException, type[Exception] | None], ...]:
    """Return BigQuery native and HTTP status error translation cases."""
    return (
        (NotSupportedError("unsupported feature"), DialectNotSupportedError),
        (GoogleCloudAuthError("missing adc"), PermissionDeniedError),
        (BigQueryRowError("bad row"), DataError),
        (_HttpStatusError("forbidden", status_code=403), PermissionDeniedError),
        (_HttpStatusError("missing", status_code=404), NotFoundError),
        (_HttpStatusError("timeout", status_code=408), ConnectionTimeoutError),
        (_HttpStatusError("gateway timeout", status_code=504), QueryTimeoutError),
        (_HttpStatusError("conflict", status_code=409), IntegrityError),
        (_HttpStatusError("rate limited", status_code=429), OperationalError),
        (_HttpStatusError("syntax error", status_code=400), SQLParsingError),
        (_HttpStatusError("bad input", status_code=400), DataError),
        (BigQueryError("network connect refused"), DatabaseConnectionError),
    )


def _spanner_exception_cases() -> tuple[tuple[BaseException, type[Exception] | None], ...]:
    """Return Spanner gRPC and native error translation cases."""
    return (
        (SQLSpecError("already-sqlspec"), None),
        (SpannerAbortedError("transaction aborted"), SerializationConflictError),
        (_make_spanner_error("aborted by lock", 10), SerializationConflictError),
        (_make_spanner_error("already exists row", 6), UniqueViolationError),
        (_make_spanner_error("failed precondition", 9), IntegrityError),
        (_make_spanner_error("row not found", 5), DataError),
        (_make_spanner_error("permission denied", 7), PermissionDeniedError),
        (_make_spanner_error("unauthenticated token", 16), PermissionDeniedError),
        (_make_spanner_error("deadline exceeded", 4), QueryTimeoutError),
        (_make_spanner_error("client cancelled", 1), OperationCancelledError),
        (_make_spanner_error("service unavailable", 14), DatabaseConnectionError),
        (_make_spanner_error("unimplemented feature", 12), DialectNotSupportedError),
        (_make_spanner_error("syntax error near FROM", 3), SQLParsingError),
        (_make_spanner_error("invalid argument type", 3), DataError),
        (_make_spanner_error("unknown internal error"), OperationalError),
    )


def _db2_exception_cases() -> tuple[tuple[BaseException, type[Exception] | None], ...]:
    """Return IBM Db2 SQLSTATE, SQLCODE, and native error translation cases."""
    return (
        (SQLSpecError("already mapped"), None),
        (NotSupportedError("unsupported feature"), DialectNotSupportedError),
        (QueryCancelledError("query cancelled"), OperationCancelledError),
        (SerializationFailure("serialization conflict"), SerializationConflictError),
        (ConnectionFailure("connection lost"), DatabaseConnectionError),
        (_StubCodeError("duplicate key", sqlstate="23505"), UniqueViolationError),
        (RuntimeError("SQL0803N One or more values are not valid SQLSTATE=23505"), UniqueViolationError),
        (_StubCodeError("foreign key violation", sqlstate="23503"), ForeignKeyViolationError),
        (_StubCodeError("fk530", sqlcode=-530), ForeignKeyViolationError),
        (_StubCodeError("fk531", sqlcode=-531), ForeignKeyViolationError),
        (_StubCodeError("fk532", sqlcode=-532), ForeignKeyViolationError),
        (_StubCodeError("null value", sqlstate="23502"), NotNullViolationError),
        (_StubCodeError("null407", sqlcode=-407), NotNullViolationError),
        (_StubCodeError("check constraint", sqlstate="23513"), CheckViolationError),
        (_StubCodeError("chk2", sqlstate="23514"), CheckViolationError),
        (_StubCodeError("chk545", sqlcode=-545), CheckViolationError),
        (RuntimeError('SQL0911N rolled back because of a deadlock. Reason code "2". SQLSTATE=40001'), DeadlockError),
        (RuntimeError('SQL0911N rolled back because of timeout. Reason code "68". SQLSTATE=40001'), QueryTimeoutError),
        (_StubCodeError("serialization", sqlstate="40001"), SerializationConflictError),
        (_StubCodeError("deadlock_40p01", sqlstate="40P01"), DeadlockError),
        (
            RuntimeError('SQL0913N Unsuccessful execution caused by deadlock or timeout. Reason code "2".'),
            DeadlockError,
        ),
        (
            RuntimeError('SQL0913N Unsuccessful execution caused by deadlock or timeout. Reason code "68".'),
            QueryTimeoutError,
        ),
        (_StubCodeError("lock913", sqlcode=-913), SerializationConflictError),
        (RuntimeError("SQL30081N A communication error has been detected."), DatabaseConnectionError),
        (_StubCodeError("comm", sqlcode=-30081), DatabaseConnectionError),
        (RuntimeError("SQL30082N Security processing failed with reason 24."), PermissionDeniedError),
        (_StubCodeError("sec", sqlcode=-30082), PermissionDeniedError),
        (_StubCodeError("timeout", sqlstate="57014"), QueryTimeoutError),
        (_StubCodeError("interrupt", sqlcode=-952), QueryTimeoutError),
        (_StubCodeError("missing", sqlstate="42704"), NotFoundError),
        (RuntimeError("SQL0204N undefined object"), NotFoundError),
        (_StubCodeError("syntax", sqlstate="42601"), SQLParsingError),
        (_StubCodeError("conn", sqlstate="08001"), DatabaseConnectionError),
        (_StubCodeError("auth", sqlstate="28000"), PermissionDeniedError),
        (_StubCodeError("trunc", sqlstate="22001"), DataError),
        (_StubCodeError("resource", sqlstate="57011"), OperationalError),
        (ValueError("plain"), None),
    )


def _sybase_exception_cases() -> tuple[tuple[BaseException, type[Exception] | None], ...]:
    """Return SAP ASE / Sybase error number and native error translation cases."""
    return (
        (SQLSpecError("already mapped"), None),
        (NotSupportedError("unsupported feature"), DialectNotSupportedError),
        (QueryCancelledError("query cancelled"), OperationCancelledError),
        (SerializationFailure("serialization conflict"), SerializationConflictError),
        (ConnectionFailure("connection lost"), DatabaseConnectionError),
        (NativeNotFoundError("missing"), NotFoundError),
        (_StubCodeError("duplicate index row", errno=2601), UniqueViolationError),
        (RuntimeError("Msg 2601, Level 14: Attempt to insert duplicate key row in VARCHAR(102)"), UniqueViolationError),
        (RuntimeError("(2627, 'Unique constraint violation on VARCHAR(102)')"), UniqueViolationError),
        (RuntimeError("Msg 546: Foreign key constraint failed"), ForeignKeyViolationError),
        (_StubCodeError("foreign key conflict", errno=547), ForeignKeyViolationError),
        (_StubCodeError("CHECK constraint conflict", errno=547), CheckViolationError),
        (RuntimeError("Msg 548: Check constraint failed"), CheckViolationError),
        (_StubCodeError("column does not allow nulls", errno=233), NotNullViolationError),
        (RuntimeError("Msg 515: Attempt to insert NULL value"), NotNullViolationError),
        (_StubCodeError("deadlock victim", errno=1205), DeadlockError),
        (_StubCodeError("lock timeout", errno=1222), QueryTimeoutError),
        (RuntimeError("Msg 12205: Could not acquire a lock"), QueryTimeoutError),
        (RuntimeError("(-2, 'Timeout expired')"), QueryTimeoutError),
        (RuntimeError("Msg 3906: Attempt to begin transaction in database failed"), TransactionError),
        (RuntimeError("Msg 207: Invalid column name 'x'"), NotFoundError),
        (_StubCodeError("table not found", errno=208), NotFoundError),
        (RuntimeError("Msg 102: Incorrect syntax near 'FROM'"), SQLParsingError),
        (RuntimeError("Msg 105: Unclosed quote"), SQLParsingError),
        (RuntimeError("Msg 156: Incorrect syntax near the keyword"), SQLParsingError),
        (RuntimeError("Msg 11021: Parsing error"), SQLParsingError),
        (_StubCodeError("login failed", errno=4002), PermissionDeniedError),
        (RuntimeError("Msg 18456: Login failed for user"), PermissionDeniedError),
        (RuntimeError("Msg 4060: Cannot open database"), DatabaseConnectionError),
        (RuntimeError("Msg 20002: Adaptive Server connection failed"), DatabaseConnectionError),
        (RuntimeError("Msg 20009: Unable to connect"), DatabaseConnectionError),
        (RuntimeError("Msg 1105: Can't allocate space"), OperationalError),
        (RuntimeError("Msg 2762: Command not allowed in multi-statement transaction"), OperationalError),
        (ValueError("plain"), None),
    )


def _databricks_exception_cases() -> tuple[tuple[BaseException, type[Exception] | None], ...]:
    """Return Databricks error class, HTTP status, and native error translation cases."""
    return (
        (SQLSpecError("already mapped"), None),
        (NotSupportedError("unsupported feature"), DialectNotSupportedError),
        (QueryCancelledError("query cancelled"), OperationCancelledError),
        (SerializationFailure("serialization conflict"), SerializationConflictError),
        (ConnectionFailure("connection lost"), DatabaseConnectionError),
        (RuntimeError("PARSE_SYNTAX_ERROR near FROM"), SQLParsingError),
        (RuntimeError("TABLE_OR_VIEW_NOT_FOUND missing_tbl"), NotFoundError),
        (RuntimeError("CONCURRENT_APPEND on delta table"), SerializationConflictError),
        (_HttpStatusError("auth", status_code=401), PermissionDeniedError),
        (_HttpStatusError("forbidden", status_code=403), PermissionDeniedError),
        (_HttpStatusError("missing", status_code=404), NotFoundError),
        (_HttpStatusError("req timeout", status_code=408), QueryTimeoutError),
        (_HttpStatusError("gateway timeout", status_code=504), QueryTimeoutError),
        (_HttpStatusError("conflict", status_code=409), IntegrityError),
        (_HttpStatusError("rate limited", status_code=429), OperationalError),
        (_HttpStatusError("syntax error", status_code=400), SQLParsingError),
        (_HttpStatusError("mismatched input 'FROM'", status_code=400), SQLParsingError),
        (_HttpStatusError("unexpected token ';'", status_code=400), SQLParsingError),
        (_HttpStatusError("Databricks SQL error: invalid cast", status_code=400), DataError),
        (_HttpStatusError("bad input", status_code=400), DataError),
        (_StubCodeError("bad", error_class="PARSE_SYNTAX_ERROR"), SQLParsingError),
        (_StubCodeError("missing", error_class="TABLE_OR_VIEW_NOT_FOUND"), NotFoundError),
        (_StubCodeError("missing", error_class="SCHEMA_NOT_FOUND"), NotFoundError),
        (_StubCodeError("denied", error_class="PERMISSION_DENIED"), PermissionDeniedError),
        (_StubCodeError("delta", error_class="DELTA_CONCURRENT_APPEND"), SerializationConflictError),
        (_StubCodeError("check", error_class="CHECK_CONSTRAINT_VIOLATION"), CheckViolationError),
        (_StubCodeError("null", error_class="NOT_NULL_CONSTRAINT_VIOLATION"), NotNullViolationError),
        (_StubCodeError("expired", error_class="SESSION_EXPIRED"), DatabaseConnectionError),
        (_StubCodeError("slow", error_class="TIMED_OUT"), QueryTimeoutError),
        (ValueError("plain"), None),
    )


def _snowflake_exception_cases() -> tuple[tuple[BaseException, type[Exception] | None], ...]:
    """Return Snowflake SQLSTATE, vendor code, HTTP status, and native error translation cases."""
    return (
        (SQLSpecError("already mapped"), None),
        (NotSupportedError("unsupported feature"), DialectNotSupportedError),
        (QueryCancelledError("query cancelled"), OperationCancelledError),
        (SerializationFailure("serialization conflict"), SerializationConflictError),
        (ConnectionFailure("connection lost"), DatabaseConnectionError),
        (_StubCodeError("duplicate", sqlstate="23505"), UniqueViolationError),
        (_StubCodeError("fk violation", sqlstate="23503"), ForeignKeyViolationError),
        (_StubCodeError("not null", sqlstate="23502"), NotNullViolationError),
        (_StubCodeError("check", sqlstate="23514"), CheckViolationError),
        (_StubCodeError("missing table", sqlstate="42S02"), NotFoundError),
        (_StubCodeError("syntax", sqlstate="42000"), SQLParsingError),
        (_StubCodeError("timeout", sqlstate="HYT00"), QueryTimeoutError),
        (_StubCodeError("cancelled", sqlstate="57014"), OperationCancelledError),
        (_StubCodeError("conn", sqlstate="08001"), DatabaseConnectionError),
        (_StubCodeError("auth", sqlstate="28000"), PermissionDeniedError),
        (_StubCodeError("data", sqlstate="22003"), DataError),
        (_StubCodeError("syntax", error_code="001003"), SQLParsingError),
        (_StubCodeError("missing", error_code="002003"), NotFoundError),
        (_StubCodeError("denied", error_code="003001"), PermissionDeniedError),
        (_StubCodeError("timeout", error_code="000604"), QueryTimeoutError),
        (_StubCodeError("null", error_code="100072"), NotNullViolationError),
        (_StubCodeError("expired", error_code="390112"), DatabaseConnectionError),
        (_HttpStatusError("auth", status_code=401), PermissionDeniedError),
        (_HttpStatusError("forbidden", status_code=403), PermissionDeniedError),
        (_HttpStatusError("missing", status_code=404), NotFoundError),
        (_HttpStatusError("timeout", status_code=504), QueryTimeoutError),
        (_HttpStatusError("conflict", status_code=409), IntegrityError),
        (_HttpStatusError("rate limited", status_code=429), OperationalError),
        (_HttpStatusError("SQL compilation error", status_code=422), SQLParsingError),
        (_HttpStatusError("bad input", status_code=400), DataError),
        (ValueError("plain"), None),
    )


def _datafusion_exception_cases() -> tuple[tuple[BaseException, type[Exception] | None], ...]:
    """Return Apache DataFusion native and message error translation cases."""
    return (
        (SQLSpecError("already mapped"), None),
        (NotSupportedError("unsupported feature"), DialectNotSupportedError),
        (QueryCancelledError("query cancelled"), OperationCancelledError),
        (SerializationFailure("serialization conflict"), SerializationConflictError),
        (ConnectionFailure("connection lost"), DatabaseConnectionError),
        (RuntimeError("Table 'missing' does not exist"), NotFoundError),
        (RuntimeError("Error during planning: table 'datafusion.public.missing' not found"), NotFoundError),
        (RuntimeError("Schema 'custom' does not exist"), NotFoundError),
        (RuntimeError("SQL parser error: expected identifier"), SQLParsingError),
        (RuntimeError("Schema error: No field named foo"), SQLParsingError),
        (RuntimeError("Arrow error: cannot cast utf8 to int64"), DataError),
        (RuntimeError("table already exists"), UniqueViolationError),
        (RuntimeError("This feature is not implemented: ROLLUP"), DialectNotSupportedError),
        (RuntimeError("Execution cancelled by user"), OperationCancelledError),
        (ValueError("plain"), None),
    )


class ReconcileVariantExpectation(msgspec.Struct, frozen=True):
    """Declarative expectations for one events/Litestar store reconcile hook variant."""

    config_class: str | None = None
    extension_config: "Mapping[str, Any]" = msgspec.field(default_factory=dict)
    expected_events_schema: str | None = None
    expected_events_table: str | None = None
    expected_litestar_schema: str | None = None
    expected_litestar_table: str | None = None
    events_create_substrings: tuple[str, ...] = ()
    litestar_create_substrings: tuple[str, ...] = ()
    events_drop_substrings: tuple[str, ...] = ("DROP TABLE IF EXISTS",)
    litestar_drop_substrings: tuple[str, ...] = ("DROP TABLE IF EXISTS",)
    expected_drop_count: int | None = None
    ordered_drop_index_first: bool = False
    expected_events_drops: tuple[str, ...] = ()
    expected_litestar_drops: tuple[str, ...] = ()
    events_companion_statement_substrings: tuple[str, ...] | None = ()
    events_companion_index_count: int | None = None
    events_companion_ddl_substrings: tuple[str, ...] = ()
    events_companion_ddl_forbidden: tuple[str, ...] = ()
    litestar_companion_index_count: int = 1
    litestar_companion_name: str | None = None
    litestar_companion_ddl_substrings: tuple[str, ...] = ()
    litestar_companion_ddl_forbidden: tuple[str, ...] = ()


class EventStoreContractExpectation(msgspec.Struct, frozen=True):
    """Declarative expectations for per-engine EventQueueStore and LitestarStore DDL and validation."""

    extension_config: "Mapping[str, Any]" = msgspec.field(default_factory=dict)
    column_types: tuple[str, str, str] | None = None
    string_type_checks: tuple[tuple[int, str], ...] = ()
    integer_type: str | None = None
    timestamp_default: str | None = None
    expected_create_count: int | None = None
    create_substrings: tuple[str, ...] = ()
    create_forbidden: tuple[str, ...] = ()
    expected_drop_statements: tuple[str, ...] = ()
    drop_substrings: tuple[str, ...] = ()
    drop_forbidden: tuple[str, ...] = ()
    index_existence_target: tuple[str | None, str] | None = None
    litestar_table_ddl_substrings: tuple[str, ...] = ()
    litestar_table_ddl_forbidden: tuple[str, ...] = ()
    litestar_drop_statements: tuple[str, ...] = ()
    litestar_invalid_table_names: tuple[tuple[str, type[Exception]], ...] = ()


class AdapterContractCase(msgspec.Struct, frozen=True):
    """Declarative per-engine contract specification shared across SQLSpec adapter tests."""

    engine: str
    prefix: str
    adapter_name: str
    dialect: str
    wrong_adapter_engine: str
    sync_config_kwargs: "Mapping[str, Any]"
    async_config_kwargs: "Mapping[str, Any]"
    exception_cases_factory: "Callable[[], tuple[tuple[BaseException, type[Exception] | None], ...]]"
    reconcile_variants: tuple[ReconcileVariantExpectation, ...]
    statement_config_dialect: str | None = None
    statement_config_style: ParameterStyle = ParameterStyle.QMARK
    statement_config_factory: str = "default_statement_config"
    has_build_statement_config: bool = True
    extra_statement_config_dialects: tuple[tuple[str, ParameterStyle], ...] = ()
    driver_profile_name: str | None = None
    event_store_expectation: EventStoreContractExpectation | None = None
    reconcile_module_hooks: tuple[str, ...] = ("reconcile", "downgrade")
    events_reconcile_hooks: tuple[str, ...] = (
        "get_schema_targets",
        "companion_index_statement",
        "downgrade_drops",
    )
    litestar_reconcile_hooks: tuple[str, ...] = (
        "get_schema_targets",
        "get_companion_indexes",
        "downgrade_drops",
    )
    extra_lazy_exports: tuple[tuple[str, str], ...] = ()
    optional_package_override: str | None = None

    @property
    def module_path(self) -> str:
        """Return the adapter package import path."""
        return f"vertebra.extensions.sqlspec.adapters.{self.engine}"

    @property
    def optional_package(self) -> str:
        """Return the optional native driver extension module name for this engine."""
        return self.optional_package_override or f"vertebra.db.adapters.{self.engine}._native"

    @property
    def migration_spec(self) -> str:
        """Return the ``add_extension_migrations`` target specification string."""
        return f"vertebra.extensions.sqlspec:adapters/{self.engine}"

    @property
    def lazy_exports(self) -> tuple[tuple[str, str], ...]:
        """Return standard and engine-specific ``(symbol_name, submodule)`` lazy export pairs."""
        prefix = self.prefix
        dd_mod = (
            "driver" if self.engine in {"db2", "duckdb", "mssql", "mysql", "postgres", "sqlite"} else "data_dictionary"
        )
        standard = (
            (f"{prefix}SyncConfig", "config"),
            (f"{prefix}AsyncConfig", "config"),
            (f"{prefix}SyncDriver", "driver"),
            (f"{prefix}AsyncDriver", "driver"),
            (f"{prefix}SyncDataDictionary", dd_mod),
            (f"{prefix}AsyncDataDictionary", dd_mod),
            (f"{prefix}SyncConnectionContext", "config"),
            (f"{prefix}AsyncConnectionContext", "config"),
            (f"{prefix}SyncSessionContext", "config"),
            (f"{prefix}AsyncSessionContext", "config"),
            (f"{prefix}ConnectionParams", "config"),
            (f"{prefix}PoolParams", "config"),
            (f"{prefix}DriverFeatures", "config"),
            (f"{prefix}EventQueueStore", "events"),
            (f"{prefix}LitestarStore", "litestar"),
        )
        return standard + self.extra_lazy_exports

    def ensure_available(self) -> None:
        """Skip with a dependency reason when the engine's optional wheel is absent."""
        pytest.importorskip(
            self.optional_package,
            reason=f"optional extension {self.optional_package!r} is required for {self.engine} adapter contracts",
        )

    def load_symbol(self, submodule: str, name: str) -> Any:
        """Import and return ``name`` from ``<module_path>.<submodule>``."""
        return getattr(import_module(f"{self.module_path}.{submodule}"), name)

    def make_sync_config(self, config_class: str | None = None, **overrides: Any) -> Any:
        """Instantiate the engine's synchronous SQLSpec config with optional overrides."""
        config_cls = self.load_symbol("config", config_class or f"{self.prefix}SyncConfig")
        return config_cls(**{**self.sync_config_kwargs, **overrides})

    def make_async_config(self, config_class: str | None = None, **overrides: Any) -> Any:
        """Instantiate the engine's asynchronous SQLSpec config with optional overrides."""
        config_cls = self.load_symbol("config", config_class or f"{self.prefix}AsyncConfig")
        return config_cls(**{**self.async_config_kwargs, **overrides})

    def make_sync_driver(self, connection: Any) -> Any:
        """Instantiate the engine's synchronous SQLSpec driver bound to ``connection``."""
        driver_cls = self.load_symbol("driver", f"{self.prefix}SyncDriver")
        return driver_cls(connection)

    def make_async_driver(self, connection: Any) -> Any:
        """Instantiate the engine's asynchronous SQLSpec driver bound to ``connection``."""
        driver_cls = self.load_symbol("driver", f"{self.prefix}AsyncDriver")
        return driver_cls(connection)

    def load_reconcile_module(self) -> "ModuleType":
        """Import and return the engine's ``reconcile`` module."""
        return cast("ModuleType", import_module(f"{self.module_path}.reconcile"))

    def load_exception_mapper(self) -> "Callable[[BaseException], Exception | None]":
        """Import and return the engine's native exception mapper."""
        mapper: Callable[[BaseException], Exception | None] = self.load_symbol(
            "core",
            f"map_{self.engine}_exception",
        )
        return mapper


def _postgres_or_oracle_reconcile_variants(
    *,
    events_ddl_substrings: tuple[str, ...],
    litestar_ddl_substrings: tuple[str, ...],
    ddl_forbidden: tuple[str, ...] = (),
) -> tuple[ReconcileVariantExpectation, ...]:
    """Build bare and schema-qualified reconcile expectations shared by Postgres and Oracle."""
    return (
        ReconcileVariantExpectation(
            extension_config={
                "events": {"queue_table": "sqlspec_event_queue"},
                "litestar": {"session_table": "litestar_session"},
            },
            expected_events_schema=None,
            expected_events_table="sqlspec_event_queue",
            expected_litestar_schema=None,
            expected_litestar_table="litestar_session",
            expected_drop_count=2,
            ordered_drop_index_first=True,
            events_drop_substrings=("DROP INDEX", "DROP TABLE"),
            litestar_drop_substrings=("DROP INDEX", "DROP TABLE"),
            events_companion_index_count=1,
            events_companion_ddl_substrings=events_ddl_substrings,
            events_companion_ddl_forbidden=ddl_forbidden,
            litestar_companion_index_count=1,
            litestar_companion_ddl_substrings=litestar_ddl_substrings,
            litestar_companion_ddl_forbidden=ddl_forbidden,
        ),
        ReconcileVariantExpectation(
            extension_config={
                "events": {"queue_table": "app_schema.event_q"},
                "litestar": {"session_table": "app_schema.sess_tbl"},
            },
            expected_events_schema="app_schema",
            expected_events_table="event_q",
            expected_litestar_schema="app_schema",
            expected_litestar_table="sess_tbl",
            expected_drop_count=2,
            ordered_drop_index_first=True,
            events_drop_substrings=("DROP INDEX", "DROP TABLE"),
            litestar_drop_substrings=("DROP INDEX", "DROP TABLE"),
            events_companion_index_count=1,
            events_companion_ddl_substrings=events_ddl_substrings,
            events_companion_ddl_forbidden=ddl_forbidden,
            litestar_companion_index_count=1,
            litestar_companion_ddl_substrings=litestar_ddl_substrings,
            litestar_companion_ddl_forbidden=ddl_forbidden,
        ),
    )


ENGINE_CASES: dict[str, AdapterContractCase] = {
    "sqlite": AdapterContractCase(
        engine="sqlite",
        prefix="SQLite",
        adapter_name="vertebra_sqlite",
        dialect="sqlite",
        wrong_adapter_engine="mysql",
        sync_config_kwargs={"database": ":memory:"},
        async_config_kwargs={"database": ":memory:"},
        exception_cases_factory=_sqlite_exception_cases,
        statement_config_style=ParameterStyle.QMARK,
        has_build_statement_config=False,
        driver_profile_name="vertebra_sqlite",
        reconcile_variants=(
            ReconcileVariantExpectation(
                litestar_companion_ddl_substrings=("WHERE expires_at IS NOT NULL",),
            ),
        ),
    ),
    "mysql": AdapterContractCase(
        engine="mysql",
        prefix="MySQL",
        adapter_name="vertebra_mysql",
        dialect="mysql",
        wrong_adapter_engine="sqlite",
        sync_config_kwargs={"url": "mysql://user:pw@127.0.0.1:3306/appdb"},
        async_config_kwargs={"url": "mysql://user:pw@127.0.0.1:3306/appdb"},
        exception_cases_factory=_mysql_exception_cases,
        statement_config_style=ParameterStyle.QMARK,
        driver_profile_name="vertebra_mysql",
        reconcile_variants=(
            ReconcileVariantExpectation(
                extension_config={
                    "litestar": {"table_options": "ROW_FORMAT=DYNAMIC", "index_options": "USING BTREE"},
                    "events": {"queue_table": "app.vtb_events", "table_options": "ENGINE=InnoDB"},
                },
                expected_events_schema="app",
                expected_events_table="vtb_events",
                events_create_substrings=("ENGINE=InnoDB",),
                events_companion_statement_substrings=(
                    "ALTER TABLE app.vtb_events ADD INDEX idx_app_vtb_events_channel_status",
                ),
                litestar_companion_ddl_substrings=(
                    "CREATE INDEX idx_litestar_session_expires_at ON litestar_session (expires_at) USING BTREE",
                ),
            ),
        ),
    ),
    "mssql": AdapterContractCase(
        engine="mssql",
        prefix="MSSQL",
        adapter_name="vertebra_mssql",
        dialect="tsql",
        wrong_adapter_engine="sqlite",
        sync_config_kwargs={"url": "mssql://sa:Passw0rd@127.0.0.1:1433/appdb"},
        async_config_kwargs={"url": "mssql://sa:Passw0rd@127.0.0.1:1433/appdb"},
        exception_cases_factory=_mssql_exception_cases,
        statement_config_style=ParameterStyle.QMARK,
        driver_profile_name="vertebra_mssql",
        reconcile_variants=(
            ReconcileVariantExpectation(
                extension_config={
                    "litestar": {"session_table": "app.vtb_sessions"},
                    "events": {"queue_table": "app.vtb_events"},
                },
                expected_events_schema="app",
                expected_events_table="vtb_events",
                expected_litestar_schema="app",
                expected_litestar_table="vtb_sessions",
                events_drop_substrings=("IF OBJECT_ID", "DROP TABLE"),
                litestar_drop_substrings=("IF OBJECT_ID", "DROP TABLE"),
                events_companion_statement_substrings=(
                    "IF NOT EXISTS (SELECT 1 FROM sys.indexes",
                    "CREATE INDEX idx_app_vtb_events_channel_status",
                ),
                litestar_companion_name="IX_vtb_sessions_expires_at",
                litestar_companion_ddl_substrings=(
                    "IF NOT EXISTS (SELECT 1 FROM sys.indexes",
                    "WHERE expires_at IS NOT NULL",
                ),
            ),
        ),
    ),
    "duckdb": AdapterContractCase(
        engine="duckdb",
        prefix="DuckDB",
        adapter_name="vertebra_duckdb",
        dialect="duckdb",
        wrong_adapter_engine="mysql",
        sync_config_kwargs={"database": ":memory:contract_sync"},
        async_config_kwargs={"database": ":memory:contract_async"},
        exception_cases_factory=_duckdb_exception_cases,
        statement_config_style=ParameterStyle.QMARK,
        has_build_statement_config=False,
        driver_profile_name="DuckDB",
        reconcile_variants=(
            ReconcileVariantExpectation(
                litestar_companion_name="idx_litestar_session_expires_at",
            ),
        ),
    ),
    "postgres": AdapterContractCase(
        engine="postgres",
        prefix="Postgres",
        adapter_name="vertebra_postgres",
        dialect="postgres",
        wrong_adapter_engine="sqlite",
        sync_config_kwargs={"dsn": "postgresql://user:pw@127.0.0.1:5432/appdb"},
        async_config_kwargs={"dsn": "postgresql://user:pw@127.0.0.1:5432/appdb"},
        exception_cases_factory=_postgres_exception_cases,
        statement_config_style=ParameterStyle.NUMERIC,
        statement_config_factory="build_postgres_statement_config",
        has_build_statement_config=False,
        events_reconcile_hooks=(
            "get_schema_targets",
            "get_companion_indexes",
            "companion_index_statement",
            "downgrade_drops",
        ),
        reconcile_variants=_postgres_or_oracle_reconcile_variants(
            events_ddl_substrings=("WHERE status = 'pending'",),
            litestar_ddl_substrings=("WHERE expires_at IS NOT NULL",),
        ),
    ),
    "oracle": AdapterContractCase(
        engine="oracle",
        prefix="Oracle",
        adapter_name="vertebra_oracle",
        dialect="oracle",
        wrong_adapter_engine="sqlite",
        sync_config_kwargs={"dsn": "oracle://user:pw@127.0.0.1:1521/FREEPDB1"},
        async_config_kwargs={"dsn": "oracle://user:pw@127.0.0.1:1521/FREEPDB1"},
        exception_cases_factory=_oracle_exception_cases,
        statement_config_style=ParameterStyle.NAMED_COLON,
        statement_config_factory="build_oracle_statement_config",
        has_build_statement_config=False,
        events_reconcile_hooks=(
            "get_schema_targets",
            "get_companion_indexes",
            "companion_index_statement",
            "downgrade_drops",
        ),
        reconcile_variants=_postgres_or_oracle_reconcile_variants(
            events_ddl_substrings=("SQLCODE NOT IN (-955, -1408)",),
            litestar_ddl_substrings=("SQLCODE NOT IN (-955, -1408)",),
            ddl_forbidden=("IF NOT EXISTS",),
        ),
    ),
    "bigquery": AdapterContractCase(
        engine="bigquery",
        prefix="BigQuery",
        adapter_name="vertebra_bigquery",
        dialect="bigquery",
        wrong_adapter_engine="sqlite",
        sync_config_kwargs={"project_id": "proj-test", "dataset_id": "ds_test"},
        async_config_kwargs={"project_id": "proj-async", "dataset_id": "ds_async"},
        exception_cases_factory=_bigquery_exception_cases,
        statement_config_style=ParameterStyle.NAMED_AT,
        driver_profile_name="BigQuery",
        event_store_expectation=EventStoreContractExpectation(
            extension_config={"events": {"queue_table": "vertebra_event_queue"}},
            create_substrings=("PARTITION BY DATE(available_at)", "CLUSTER BY"),
            expected_drop_statements=("DROP TABLE IF EXISTS `proj-test`.`ds_test`.`vertebra_event_queue`",),
        ),
        reconcile_variants=(
            ReconcileVariantExpectation(
                extension_config={
                    "litestar": {"session_table": "vtb_sessions", "partition_expiration_days": 7},
                    "events": {"queue_table": "vtb_events", "require_partition_filter": True},
                },
                expected_events_schema="ds_test",
                expected_litestar_schema="ds_test",
                events_create_substrings=(
                    "CREATE TABLE IF NOT EXISTS `proj-test`.`ds_test`.",
                    "CLUSTER BY ",
                    "PARTITION BY DATE(",
                ),
                litestar_create_substrings=(
                    "CREATE TABLE IF NOT EXISTS `proj-test`.`ds_test`.",
                    "CLUSTER BY ",
                    "PARTITION BY DATE(",
                ),
                expected_drop_count=1,
                events_drop_substrings=("DROP TABLE IF EXISTS `proj-test`.`ds_test`.",),
                litestar_drop_substrings=("DROP TABLE IF EXISTS `proj-test`.`ds_test`.",),
                events_companion_statement_substrings=None,
                litestar_companion_index_count=0,
            ),
        ),
        extra_lazy_exports=(("BigQueryConnection", "core"),),
    ),
    "spanner": AdapterContractCase(
        engine="spanner",
        prefix="Spanner",
        adapter_name="vertebra_spanner",
        dialect="spanner",
        wrong_adapter_engine="sqlite",
        sync_config_kwargs={"project_id": "proj-spanner", "instance_id": "inst-spanner", "database_id": "db-spanner"},
        async_config_kwargs={"project_id": "proj-async", "instance_id": "inst-async", "database_id": "db-async"},
        exception_cases_factory=_spanner_exception_cases,
        statement_config_style=ParameterStyle.NAMED_AT,
        has_build_statement_config=False,
        extra_statement_config_dialects=(
            ("googlesql", ParameterStyle.NAMED_AT),
            ("spangres", ParameterStyle.NUMERIC),
        ),
        event_store_expectation=EventStoreContractExpectation(
            create_substrings=("ROW DELETION POLICY",),
            litestar_table_ddl_substrings=("ROW DELETION POLICY",),
        ),
        reconcile_variants=(
            ReconcileVariantExpectation(
                extension_config={
                    "litestar": {"session_table": "vtb_sessions"},
                    "events": {"queue_table": "vtb_events"},
                },
                expected_events_table="vtb_events",
                expected_litestar_table="vtb_sessions",
                events_create_substrings=("ROW DELETION POLICY",),
                litestar_create_substrings=("ROW DELETION POLICY",),
                expected_drop_count=2,
                ordered_drop_index_first=True,
                expected_events_drops=(
                    "DROP INDEX IF EXISTS idx_vtb_events_channel_status",
                    "DROP TABLE IF EXISTS vtb_events",
                ),
                expected_litestar_drops=(
                    "DROP INDEX IF EXISTS idx_vtb_sessions_expires_at",
                    "DROP TABLE IF EXISTS vtb_sessions",
                ),
                events_companion_statement_substrings=("STORING (",),
                litestar_companion_name="idx_vtb_sessions_expires_at",
                litestar_companion_ddl_substrings=("CREATE NULL_FILTERED INDEX IF NOT EXISTS",),
            ),
            ReconcileVariantExpectation(
                config_class="SpangresSyncConfig",
                extension_config={
                    "litestar": {"session_table": "vtb_sessions"},
                    "events": {"queue_table": "vtb_events"},
                },
                expected_events_table="vtb_events",
                expected_litestar_table="vtb_sessions",
                events_create_substrings=("TTL INTERVAL",),
                litestar_create_substrings=("TTL INTERVAL",),
                expected_drop_count=2,
                ordered_drop_index_first=True,
                expected_events_drops=(
                    "DROP INDEX IF EXISTS idx_vtb_events_channel_status",
                    "DROP TABLE IF EXISTS vtb_events",
                ),
                expected_litestar_drops=(
                    "DROP INDEX IF EXISTS idx_vtb_sessions_expires_at",
                    "DROP TABLE IF EXISTS vtb_sessions",
                ),
                events_companion_statement_substrings=("INCLUDE (",),
                litestar_companion_name="idx_vtb_sessions_expires_at",
                litestar_companion_ddl_substrings=("WHERE expires_at IS NOT NULL",),
            ),
        ),
        extra_lazy_exports=(
            ("SpangresSyncConfig", "config"),
            ("SpangresAsyncConfig", "config"),
            ("SpannerConnection", "core"),
            ("SpannerConnectionBatch", "core"),
        ),
    ),
    "db2": AdapterContractCase(
        engine="db2",
        prefix="DB2",
        adapter_name="vertebra_db2",
        dialect="db2",
        wrong_adapter_engine="sqlite",
        sync_config_kwargs={"url": "db2://db2inst1:pw@127.0.0.1:50000/appdb"},
        async_config_kwargs={"url": "db2://db2inst1:pw@127.0.0.1:50000/appdb"},
        exception_cases_factory=_db2_exception_cases,
        statement_config_style=ParameterStyle.QMARK,
        driver_profile_name="vertebra_db2",
        event_store_expectation=EventStoreContractExpectation(
            extension_config={
                "events": {"queue_table": "app.vtb_events"},
                "litestar": {"session_table": "app.vtb_sessions"},
            },
            column_types=("VARCHAR(2048)", "VARCHAR(1024)", "TIMESTAMP"),
            string_type_checks=((64, "VARCHAR(64)"),),
            integer_type="INTEGER",
            timestamp_default="CURRENT TIMESTAMP",
            expected_create_count=2,
            create_substrings=(
                "42710",
                '"APP"."VTB_EVENTS"',
                "event_id VARCHAR(64) NOT NULL PRIMARY KEY",
                "VARCHAR(2048)",
                "CURRENT TIMESTAMP",
            ),
            create_forbidden=("IF NOT EXISTS",),
            drop_substrings=("BEGIN", "DROP TABLE", "42704"),
            drop_forbidden=("DROP TABLE IF EXISTS",),
            index_existence_target=("APP", "VTB_EVENTS"),
            litestar_table_ddl_substrings=("BLOB(10M) NOT NULL", "DEFAULT CURRENT TIMESTAMP"),
            litestar_invalid_table_names=(
                ("", ValueError),
                ("   ", ValueError),
                (" lead", ValueError),
                ("a.b.c", ValueError),
                ("bad-name", ValueError),
                ('"unterminated', ValueError),
                ("a." + "x" * 200, ValueError),
            ),
        ),
        reconcile_variants=(
            ReconcileVariantExpectation(
                extension_config={
                    "litestar": {"session_table": "app.vtb_sessions"},
                    "events": {"queue_table": "app.vtb_events"},
                },
                expected_events_schema="APP",
                expected_events_table="VTB_EVENTS",
                expected_litestar_schema="APP",
                expected_litestar_table="VTB_SESSIONS",
                events_drop_substrings=("BEGIN", "DROP TABLE"),
                litestar_drop_substrings=("BEGIN", "DROP TABLE"),
                litestar_companion_name="IX_VTB_SESSIONS_EXP",
                litestar_companion_ddl_substrings=('CREATE INDEX "APP"."IX_VTB_SESSIONS_EXP"',),
            ),
        ),
    ),
    "sybase": AdapterContractCase(
        engine="sybase",
        prefix="Sybase",
        adapter_name="vertebra_sybase",
        dialect="sybase",
        wrong_adapter_engine="sqlite",
        sync_config_kwargs={"url": "sybase://sa:pw@127.0.0.1:5000/appdb"},
        async_config_kwargs={"url": "sybase://sa:pw@127.0.0.1:5000/appdb"},
        exception_cases_factory=_sybase_exception_cases,
        statement_config_style=ParameterStyle.QMARK,
        driver_profile_name="vertebra_sybase",
        event_store_expectation=EventStoreContractExpectation(
            extension_config={
                "events": {"queue_table": "app.custom_events"},
                "litestar": {"session_table": "app.vtb_sessions"},
            },
            column_types=("TEXT", "TEXT", "BIGDATETIME"),
            string_type_checks=((64, "VARCHAR(64)"), (4000, "TEXT")),
            integer_type="INT",
            timestamp_default="GETUTCDATE()",
            expected_create_count=2,
            create_substrings=(
                "IF OBJECT_ID('[app].[custom_events]') IS NULL EXECUTE(",
                "DEFAULT ''pending'' NOT NULL",
                "DEFAULT GETUTCDATE() NOT NULL",
                "metadata_json TEXT NULL",
                "dbo.sysindexes",
                "EXECUTE(",
            ),
            expected_drop_statements=(
                "IF OBJECT_ID('[app].[custom_events]') IS NOT NULL DROP TABLE [app].[custom_events]",
            ),
            drop_forbidden=("DROP TABLE IF EXISTS",),
            litestar_drop_statements=(
                "IF OBJECT_ID('[app].[vtb_sessions]') IS NOT NULL DROP TABLE [app].[vtb_sessions]",
            ),
            litestar_invalid_table_names=(
                ("a.b.c", ValueError),
                ("   ", ValueError),
            ),
        ),
        reconcile_variants=(
            ReconcileVariantExpectation(
                extension_config={
                    "litestar": {"session_table": "app.vtb_sessions"},
                    "events": {"queue_table": "app.vtb_events"},
                },
                expected_events_schema="app",
                expected_events_table="vtb_events",
                expected_litestar_schema="app",
                expected_litestar_table="vtb_sessions",
                events_drop_substrings=("IF OBJECT_ID", "DROP TABLE"),
                litestar_drop_substrings=("IF OBJECT_ID", "DROP TABLE"),
                events_companion_statement_substrings=("dbo.sysindexes",),
                litestar_companion_name="IX_vtb_sessions_expires_at",
                litestar_companion_ddl_substrings=("dbo.sysindexes", "CREATE INDEX IX_vtb_sessions_expires_at"),
                litestar_companion_ddl_forbidden=("WHERE expires_at IS NOT NULL",),
            ),
        ),
    ),
    "databricks": AdapterContractCase(
        engine="databricks",
        prefix="Databricks",
        adapter_name="vertebra_databricks",
        dialect="databricks",
        wrong_adapter_engine="sqlite",
        sync_config_kwargs={
            "host": "adb-1.azuredatabricks.net",
            "http_path": "/sql/1.0/warehouses/abc123",
            "token": "dapi-test",
        },
        async_config_kwargs={
            "host": "adb-1.azuredatabricks.net",
            "http_path": "/sql/1.0/warehouses/abc123",
            "token": "dapi-test",
        },
        exception_cases_factory=_databricks_exception_cases,
        statement_config_style=ParameterStyle.QMARK,
        driver_profile_name="vertebra_databricks",
        event_store_expectation=EventStoreContractExpectation(
            column_types=("STRING", "STRING", "TIMESTAMP"),
            string_type_checks=((64, "STRING"),),
            integer_type="INT",
            timestamp_default="CURRENT_TIMESTAMP()",
            expected_create_count=1,
            create_substrings=(
                "attempts INT NOT NULL DEFAULT 0",
                "acknowledged_at TIMESTAMP",
                "TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')",
            ),
            create_forbidden=("CREATE INDEX",),
            litestar_invalid_table_names=(
                ("a.b.c.d", ImproperConfigurationError),
                ("bad; DROP TABLE x", ValueError),
                ("123bad", ValueError),
                ("a" * 64, ValueError),
                ("main.123bad.tbl", ValueError),
                ("tbl\x00x", ValueError),
            ),
        ),
        reconcile_variants=(
            ReconcileVariantExpectation(
                expected_drop_count=1,
                events_companion_statement_substrings=None,
                events_companion_index_count=0,
                litestar_companion_index_count=0,
            ),
        ),
    ),
    "snowflake": AdapterContractCase(
        engine="snowflake",
        prefix="Snowflake",
        adapter_name="vertebra_snowflake",
        dialect="snowflake",
        wrong_adapter_engine="sqlite",
        sync_config_kwargs={
            "account": "xy12345.us-east-1",
            "warehouse": "COMPUTE_WH",
            "database": "ANALYTICS",
            "schema": "PUBLIC",
            "token": "pat-test",
        },
        async_config_kwargs={
            "account": "xy12345.us-east-1",
            "warehouse": "COMPUTE_WH",
            "database": "ANALYTICS",
            "schema": "PUBLIC",
            "token": "pat-test",
        },
        exception_cases_factory=_snowflake_exception_cases,
        statement_config_style=ParameterStyle.QMARK,
        driver_profile_name="vertebra_snowflake",
        event_store_expectation=EventStoreContractExpectation(
            column_types=("VARCHAR", "VARCHAR", "TIMESTAMP_TZ"),
            string_type_checks=((64, "VARCHAR"),),
            integer_type="INTEGER",
            timestamp_default="CURRENT_TIMESTAMP()",
            expected_create_count=1,
            create_substrings=(
                "attempts INTEGER NOT NULL DEFAULT 0",
                "acknowledged_at TIMESTAMP_TZ",
            ),
            create_forbidden=("CREATE INDEX",),
            litestar_invalid_table_names=(
                ("a.b.c.d", ImproperConfigurationError),
                ("bad; DROP TABLE x", ValueError),
                ("123bad", ValueError),
                ("a" * 64, ValueError),
                ("main.123bad.tbl", ValueError),
                ("tbl\x00x", ValueError),
            ),
        ),
        reconcile_variants=(
            ReconcileVariantExpectation(
                expected_drop_count=1,
                events_companion_statement_substrings=None,
                events_companion_index_count=0,
                litestar_companion_index_count=0,
            ),
        ),
    ),
    "datafusion": AdapterContractCase(
        engine="datafusion",
        prefix="DataFusion",
        adapter_name="vertebra_datafusion",
        dialect="datafusion",
        wrong_adapter_engine="sqlite",
        optional_package_override="datafusion",
        sync_config_kwargs={},
        async_config_kwargs={},
        exception_cases_factory=_datafusion_exception_cases,
        statement_config_dialect="postgres",
        statement_config_style=ParameterStyle.NUMERIC,
        driver_profile_name="vertebra_datafusion",
        event_store_expectation=EventStoreContractExpectation(
            extension_config={
                "events": {"queue_table": "public.df_events"},
                "litestar": {"session_table": "df_sessions"},
            },
            expected_create_count=1,
            create_substrings=("CREATE TABLE IF NOT EXISTS", "VARCHAR", "TIMESTAMP"),
            create_forbidden=("CREATE INDEX",),
            expected_drop_statements=("DROP TABLE IF EXISTS public.df_events",),
            litestar_table_ddl_forbidden=("CREATE INDEX",),
            litestar_drop_statements=('DROP TABLE IF EXISTS "df_sessions"',),
            litestar_invalid_table_names=(
                ("", ValueError),
                (" lead", ValueError),
                ("a.b.c", ValueError),
                ("bad-name!", ValueError),
                ("a" * 200, ValueError),
            ),
        ),
        reconcile_variants=(
            ReconcileVariantExpectation(
                expected_drop_count=1,
                events_companion_statement_substrings=None,
                events_companion_index_count=0,
                litestar_companion_index_count=0,
            ),
        ),
    ),
}

ENGINES: tuple[str, ...] = tuple(ENGINE_CASES)


def _get_case(engine: str) -> AdapterContractCase:
    """Resolve an engine contract case after ensuring its optional wheel is installed."""
    case = ENGINE_CASES[engine]
    case.ensure_available()
    return case


@pytest.mark.parametrize("engine", ENGINES)
def test_adapter_statement_config_isolates_codecs(engine: str) -> None:
    """All 12 adapters isolate default statement_config codecs and expose expected driver profiles."""
    case = _get_case(engine)
    core = import_module(f"{case.module_path}.core")
    factory = getattr(core, case.statement_config_factory)
    expected_dialect = case.statement_config_dialect or case.dialect
    first = factory()
    assert first.dialect == expected_dialect
    assert first.parameter_config.default_execution_parameter_style == case.statement_config_style
    assert first.parameter_config.json_serializer is encode_json
    assert first.parameter_config.json_deserializer is decode_json
    if case.has_build_statement_config:
        custom = core.build_statement_config(json_serializer=repr, json_deserializer=str)
        assert custom.parameter_config.json_serializer is repr
        assert custom.parameter_config.json_deserializer is str
    first.parameter_config.type_coercion_map[bytes] = repr
    second = factory()
    assert first.parameter_config is not second.parameter_config
    assert bytes not in second.parameter_config.type_coercion_map
    assert second.parameter_config.json_serializer is encode_json
    assert second.parameter_config.json_deserializer is decode_json
    if engine == "bigquery":
        assert core.BIGQUERY_STATEMENT_CONFIG.parameter_config.json_serializer is encode_json
        assert second.parameter_config.allow_mixed_parameter_styles
        assert not second.parameter_config.strict_named_parameters
    for extra_dialect, extra_style in case.extra_statement_config_dialects:
        dialect_first = factory(extra_dialect)
        assert dialect_first.parameter_config.default_execution_parameter_style == extra_style
        dialect_first.parameter_config.type_coercion_map[bytes] = repr
        dialect_second = factory(extra_dialect)
        assert dialect_first.parameter_config is not dialect_second.parameter_config
        assert bytes not in dialect_second.parameter_config.type_coercion_map
        assert dialect_second.parameter_config.json_serializer is encode_json
        assert dialect_second.parameter_config.json_deserializer is decode_json
    if case.driver_profile_name is not None:
        raw_profile = core.driver_profile
        profile = raw_profile() if callable(raw_profile) else raw_profile
        assert profile.name == case.driver_profile_name
        assert profile.default_style == case.statement_config_style


@pytest.mark.parametrize(
    "engine",
    [eng for eng, spec in ENGINE_CASES.items() if spec.event_store_expectation is not None],
)
def test_adapter_event_and_litestar_store_contracts(engine: str) -> None:
    """Verify declarative EventQueueStore and LitestarStore DDL, drops, and table name validation."""
    case = _get_case(engine)
    expect = case.event_store_expectation
    assert expect is not None
    cfg_overrides: dict[str, Any] = {}
    if expect.extension_config:
        cfg_overrides["extension_config"] = dict(expect.extension_config)
    cfg = case.make_sync_config(**cfg_overrides)
    try:
        events_cls = case.load_symbol("events", f"{case.prefix}EventQueueStore")
        litestar_cls = case.load_symbol("litestar", f"{case.prefix}LitestarStore")
        events_store = events_cls(cfg)
        litestar_store = litestar_cls(cfg)

        assert events_store.adapter_name == case.adapter_name
        if hasattr(events_store, "dialect"):
            assert events_store.dialect == case.dialect
        assert litestar_store.adapter_name == case.adapter_name
        if expect.column_types is not None:
            assert events_store._column_types() == expect.column_types
        for size, expected_type in expect.string_type_checks:
            assert events_store._string_type(size) == expected_type
        if expect.integer_type is not None:
            assert events_store._integer_type() == expect.integer_type
        if expect.timestamp_default is not None:
            assert events_store._timestamp_default() == expect.timestamp_default
        if expect.index_existence_target is not None:
            assert events_store._index_existence_target() == expect.index_existence_target

        create_stmts = events_store.create_statements()
        if expect.expected_create_count is not None:
            assert len(create_stmts) == expect.expected_create_count
        joined_create = "\n".join(create_stmts)
        for snippet in expect.create_substrings:
            assert snippet in joined_create
        for forbidden in expect.create_forbidden:
            assert forbidden not in joined_create

        drop_stmts = [item.statement for item in events_store.downgrade_drops()]
        if expect.expected_drop_statements:
            assert drop_stmts == list(expect.expected_drop_statements)
        joined_drops = "\n".join(drop_stmts)
        for snippet in expect.drop_substrings:
            assert snippet in joined_drops
        for forbidden in expect.drop_forbidden:
            assert forbidden not in joined_drops

        litestar_ddl = (
            litestar_store._table_ddl()
            if hasattr(litestar_store, "_table_ddl")
            else litestar_store.create_statements()[0]
        )
        for snippet in expect.litestar_table_ddl_substrings:
            assert snippet in litestar_ddl
        for forbidden in expect.litestar_table_ddl_forbidden:
            assert forbidden not in litestar_ddl
        if expect.litestar_drop_statements:
            assert [item.statement for item in litestar_store.downgrade_drops()] == list(
                expect.litestar_drop_statements
            )

        for bad_name, expected_exc in expect.litestar_invalid_table_names:
            with pytest.raises(expected_exc):
                litestar_cls._ensure_table_name(bad_name)
    finally:
        if hasattr(cfg, "close"):
            cfg.close()


@pytest.mark.parametrize("engine", ENGINES)
def test_adapter_registration_and_lazy_exports(engine: str) -> None:
    """Verify PEP 562 lazy exports, adapter registration, dialect, and core extension store wiring."""
    case = _get_case(engine)
    pkg = import_module(case.module_path)
    for symbol, submodule in case.lazy_exports:
        defining_mod = import_module(f"{case.module_path}.{submodule}")
        assert getattr(pkg, symbol) is getattr(defining_mod, symbol)
    with pytest.raises(AttributeError):
        _ = pkg.NonExistentAdapterSymbol

    events_cls = case.load_symbol("events", f"{case.prefix}EventQueueStore")
    litestar_cls = case.load_symbol("litestar", f"{case.prefix}LitestarStore")

    for cfg in (case.make_sync_config(), case.make_async_config()):
        assert resolve_adapter_name(cfg) == case.adapter_name
        assert cfg.dialect == case.dialect
        assert (
            resolve_extension_store_class(
                cfg,
                extension="events",
                store_attr="events_store_class",
                store_suffix="EventQueueStore",
            )
            is events_cls
        )
        assert (
            resolve_extension_store_class(
                cfg,
                extension="litestar",
                store_attr="litestar_store_class",
                store_suffix="Store",
            )
            is litestar_cls
        )


@pytest.mark.parametrize("engine", ENGINES)
def test_adapter_reconcile_hooks(engine: str) -> None:
    """Verify events and Litestar store reconcile hooks, companion indexes, drops, and lazy Litestar isolation."""
    case = _get_case(engine)
    reconcile_mod = case.load_reconcile_module()
    for hook_name in case.reconcile_module_hooks:
        assert callable(getattr(reconcile_mod, hook_name))
    assert not hasattr(reconcile_mod, "down")

    events_cls = case.load_symbol("events", f"{case.prefix}EventQueueStore")
    litestar_cls = case.load_symbol("litestar", f"{case.prefix}LitestarStore")

    def _check_store(
        store: Any,
        hooks: tuple[str, ...],
        expected_table: str | None,
        expected_schema: str | None,
        create_substrings: tuple[str, ...],
        expected_drops: tuple[str, ...],
        drop_substrings: tuple[str, ...],
        companion_count: int | None,
        companion_name: str | None,
        companion_ddl_substrings: tuple[str, ...],
        companion_ddl_forbidden: tuple[str, ...],
        variant: ReconcileVariantExpectation,
    ) -> None:
        for hook_name in hooks:
            assert callable(getattr(store, hook_name))
        targets = store.get_schema_targets()
        assert len(targets) == 1
        target = targets[0]
        if expected_table is not None:
            assert target.table_name == expected_table and target.schema == expected_schema
        elif expected_schema is not None:
            assert target.schema == expected_schema
        if create_substrings:
            assert isinstance(target.create_statement, str)
            for snippet in create_substrings:
                assert snippet in target.create_statement
        drops = store.downgrade_drops()
        assert all(isinstance(item, DropStatement) for item in drops)
        if variant.expected_drop_count is not None:
            assert len(drops) == variant.expected_drop_count
        if expected_drops:
            assert [item.statement for item in drops] == list(expected_drops)
        else:
            for snippet in drop_substrings:
                assert any(snippet in item.statement for item in drops)
        if variant.ordered_drop_index_first:
            assert "DROP INDEX" in drops[0].statement and "DROP TABLE" in drops[1].statement
        if companion_count is not None:
            companions = store.get_companion_indexes()
            assert len(companions) == companion_count
            if companions:
                companion = companions[0]
                assert isinstance(companion, CompanionIndex)
                if companion_name is not None:
                    assert companion.name == companion_name
                if expected_table is not None:
                    assert companion.table == expected_table and companion.schema == expected_schema
                for snippet in companion_ddl_substrings:
                    assert snippet in companion.ddl
                for forbidden in companion_ddl_forbidden:
                    assert forbidden not in companion.ddl

    for variant in case.reconcile_variants:
        cfg_overrides: dict[str, Any] = (
            {"extension_config": dict(variant.extension_config)} if variant.extension_config else {}
        )
        cfg = case.make_sync_config(config_class=variant.config_class, **cfg_overrides)

        events_store = events_cls(cfg)
        _check_store(
            events_store,
            case.events_reconcile_hooks,
            variant.expected_events_table,
            variant.expected_events_schema,
            variant.events_create_substrings,
            variant.expected_events_drops,
            variant.events_drop_substrings,
            variant.events_companion_index_count,
            None,
            variant.events_companion_ddl_substrings,
            variant.events_companion_ddl_forbidden,
            variant,
        )
        if variant.events_companion_statement_substrings is None:
            assert events_store.companion_index_statement() is None
        elif variant.events_companion_statement_substrings:
            companion_stmt = events_store.companion_index_statement()
            assert companion_stmt is not None
            for snippet in variant.events_companion_statement_substrings:
                assert snippet in companion_stmt

        _check_store(
            litestar_cls(cfg),
            case.litestar_reconcile_hooks,
            variant.expected_litestar_table,
            variant.expected_litestar_schema,
            variant.litestar_create_substrings,
            variant.expected_litestar_drops,
            variant.litestar_drop_substrings,
            variant.litestar_companion_index_count,
            variant.litestar_companion_name,
            variant.litestar_companion_ddl_substrings,
            variant.litestar_companion_ddl_forbidden,
            variant,
        )

    proc = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys; "
                f"import {case.module_path}.reconcile; "
                "assert 'litestar' not in sys.modules; "
                f"assert '{case.module_path}.litestar' not in sys.modules"
            ),
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0


@pytest.mark.parametrize("engine", ENGINES)
def test_adapter_migrations_discovery(engine: str, tmp_path: "Path") -> None:
    """Verify ``add_extension_migrations`` discovery and reconciler ``MigrationContext`` error contracts."""
    case = _get_case(engine)
    migrations_dir = tmp_path / f"{engine}_migrations"
    migrations_dir.mkdir()
    migration_config = {"script_location": str(migrations_dir)}

    sync_cfg = case.make_sync_config(migration_config=migration_config)
    async_cfg = case.make_async_config(migration_config=migration_config)
    for cfg, expected_runner in (
        (sync_cfg, SyncMigrationRunner),
        (async_cfg, AsyncMigrationRunner),
    ):
        for extension_name in ("litestar", "events"):
            cfg.add_extension_migrations(
                extension_name,
                case.migration_spec,
                migration_mode="reconcile",
            )
        commands = cfg.get_migration_commands()
        assert [desc.name for desc in commands.extension_reconcilers] == ["litestar", "events"]
        assert all(desc.module_path.name == "reconcile.py" for desc in commands.extension_reconcilers)
        assert isinstance(commands.runner, expected_runner)

    reconcile_mod = case.load_reconcile_module()
    sync_driver = case.make_sync_driver(_DummyConnection())
    async_driver = case.make_async_driver(_DummyConnection())
    wrong_case = _get_case(case.wrong_adapter_engine)
    wrong_cfg = wrong_case.make_sync_config()

    for bad_ctx in (
        MigrationContext(config=None, driver=sync_driver),
        MigrationContext(config=sync_cfg, driver=None),
        MigrationContext(config=sync_cfg, driver=sync_driver, extension_config={"migration_mode": "invalid"}),
        MigrationContext(config=async_cfg, driver=sync_driver),
        MigrationContext(config=sync_cfg, driver=async_driver),
        MigrationContext(config=wrong_cfg, driver=sync_driver),
    ):
        with pytest.raises(MigrationError):
            reconcile_mod.reconcile(bad_ctx)
        with pytest.raises(MigrationError):
            reconcile_mod.downgrade(bad_ctx)


@pytest.mark.parametrize("engine", ENGINES)
def test_adapter_exception_mapping(engine: str) -> None:
    """Verify deterministic native driver error translation onto the SQLSpec exception hierarchy."""
    case = _get_case(engine)
    mapper = case.load_exception_mapper()
    for exc, expected_cls in case.exception_cases_factory():
        mapped = mapper(exc)
        if expected_cls is None:
            assert mapped is None, f"{engine}: expected None for {exc!r}, got {mapped!r}"
        else:
            assert isinstance(mapped, expected_cls), (
                f"{engine}: expected {expected_cls.__name__} for {exc!r}, got {mapped!r}"
            )


@pytest.mark.parametrize("engine", ["postgres", "oracle", "sqlite", "duckdb", "bigquery", "spanner"])
async def test_adapter_connection_and_spanner_session_strict_cleanup_never_swallows_errors(
    engine: str,
    mode: Literal["sync", "async"],
) -> None:
    """Postgres, Oracle, SQLite, DuckDB, BigQuery, and Spanner surface rollback/reset failures and chain body errors."""
    case = _get_case(engine)
    expected_label = {
        "postgres": "PostgreSQL",
        "oracle": "Oracle",
        "sqlite": "SQLite",
        "duckdb": "DuckDB",
        "bigquery": "BigQuery",
        "spanner": "Spanner",
    }[engine]

    class _SyncFailingCleanupConn:
        def __init__(self, *, fail_rollback: bool = False, fail_reset: bool = False) -> None:
            self.in_transaction = False
            self.is_connected = True
            self._fail_rollback = fail_rollback
            self._fail_reset = fail_reset

        def begin(self) -> None:
            self.in_transaction = True

        def rollback(self) -> None:
            if self._fail_rollback:
                raise RuntimeError(f"{engine} {mode} conn rollback boom")
            self.in_transaction = False

        def reset_session(self) -> None:
            if self._fail_reset:
                raise RuntimeError(f"{engine} {mode} conn reset boom")

        def close(self) -> None:
            return None

    class _AsyncFailingCleanupConn:
        def __init__(self, *, fail_rollback: bool = False, fail_reset: bool = False) -> None:
            self._inner = _SyncFailingCleanupConn(fail_rollback=fail_rollback, fail_reset=fail_reset)

        @property
        def in_transaction(self) -> bool:
            return self._inner.in_transaction

        @property
        def is_connected(self) -> bool:
            return self._inner.is_connected

        async def begin(self) -> None:
            self._inner.begin()

        async def rollback(self) -> None:
            self._inner.rollback()

        async def reset_session(self) -> None:
            self._inner.reset_session()

        async def close(self) -> None:
            return None

    conn_cls = _AsyncFailingCleanupConn if mode == "async" else _SyncFailingCleanupConn

    def _make_config(conn: Any) -> Any:
        overrides: dict[str, Any] = {"share_pool": False}
        if engine in {"postgres", "oracle"}:
            overrides["driver_features"] = {"reset_session_on_release": True}
            overrides["connection_instance"] = conn
        elif engine == "sqlite":
            overrides["reset_session_on_release"] = True
        else:
            overrides["reset_session_on_release"] = True
            overrides["connection_instance"] = conn
            if engine == "duckdb":
                overrides["database"] = f":memory:duck_strict_{mode}"
        cfg = case.make_async_config(**overrides) if mode == "async" else case.make_sync_config(**overrides)
        if engine == "sqlite":
            cfg.connection_instance = conn
        return cfg

    with pytest.raises(RuntimeError, match=f"{engine} {mode} conn rollback boom") as rb_info:
        async with enter_context(mode, _make_config(conn_cls(fail_rollback=True)).provide_connection()) as leased:
            await settle(mode, leased.begin())
    assert any(expected_label in note for note in (rb_info.value.__notes__ or []))

    with pytest.raises(RuntimeError, match=f"{engine} {mode} conn reset boom") as reset_info:
        async with enter_context(mode, _make_config(conn_cls(fail_reset=True)).provide_connection()):
            pass
    assert any(expected_label in note for note in (reset_info.value.__notes__ or []))

    with pytest.raises(ValueError, match="body boom") as body_info:
        async with enter_context(
            mode, _make_config(conn_cls(fail_rollback=True, fail_reset=True)).provide_connection()
        ) as leased:
            await settle(mode, leased.begin())
            raise ValueError("body boom")
    body_notes = body_info.value.__notes__ or []
    assert any(expected_label in note and "rollback boom" in note for note in body_notes)
    assert any(expected_label in note and "reset boom" in note for note in body_notes)

    if engine == "spanner":
        with pytest.raises(RuntimeError, match=f"spanner {mode} conn rollback boom") as sp_info:
            async with enter_context(mode, _make_config(conn_cls(fail_rollback=True)).provide_session()) as sp_drv:
                await settle(mode, sp_drv.begin())
        assert any("Spanner" in note for note in (sp_info.value.__notes__ or []))

        with pytest.raises(ValueError, match="spanner tx body boom") as sp_body_info:
            async with enter_context(
                mode, _make_config(conn_cls(fail_rollback=True)).provide_session(transaction=True)
            ):
                raise ValueError("spanner tx body boom")
        assert any("Spanner" in note and "rollback boom" in note for note in (sp_body_info.value.__notes__ or []))


@pytest.mark.parametrize(
    ("engine", "canonical_name"),
    [
        ("bigquery", "BigQueryConnection"),
        ("spanner", "SpannerConnection"),
    ],
)
def test_gcp_adapter_signature_namespace_and_zero_shim_aliases(
    engine: str,
    canonical_name: str,
) -> None:
    """Verify GCP adapter configs expose canonical connection names in signature namespaces without shim aliases."""
    case = _get_case(engine)
    pkg = import_module(case.module_path)
    core_mod = import_module(f"{case.module_path}.core")
    adapters_pkg = import_module("vertebra.extensions.sqlspec.adapters")
    retired_name = f"{canonical_name}Shim"

    conn_cls = getattr(core_mod, canonical_name)
    assert getattr(pkg, canonical_name) is conn_cls
    assert getattr(adapters_pkg, canonical_name) is conn_cls
    assert not hasattr(core_mod, retired_name)
    assert not hasattr(pkg, retired_name)
    assert not hasattr(adapters_pkg, retired_name)

    for cfg in (case.make_sync_config(), case.make_async_config()):
        namespace = cfg.get_signature_namespace()
        assert namespace[canonical_name] is conn_cls
        assert retired_name not in namespace


@pytest.mark.parametrize(
    ("module_path", "canonical_name", "retired_prefix", "suffix"),
    [
        ("vertebra.extensions.sqlspec.driver.contexts", "DriverSyncCursorContext", "_Native", "SyncCursorContext"),
        ("vertebra.extensions.sqlspec.driver.contexts", "DriverAsyncCursorContext", "_Native", "AsyncCursorContext"),
        ("vertebra.extensions.sqlspec.driver.base", "_DriverSyncRowSource", "_Vertebra", "SyncRowSource"),
        ("vertebra.extensions.sqlspec.driver.base", "_DriverAsyncRowSource", "_Vertebra", "AsyncRowSource"),
    ],
)
def test_driver_internal_cursor_and_row_source_names_have_zero_aliases(
    module_path: str,
    canonical_name: str,
    retired_prefix: str,
    suffix: str,
) -> None:
    """Verify renamed SQLSpec driver cursor-context and row-source internals expose canonical names only."""
    driver_pkg = import_module("vertebra.extensions.sqlspec.driver")
    defining_mod = import_module(module_path)
    retired_name = f"{retired_prefix}{suffix}"

    assert getattr(defining_mod, canonical_name) is not None
    assert not hasattr(driver_pkg, canonical_name)
    assert not hasattr(defining_mod, retired_name)
    assert not hasattr(driver_pkg, retired_name)


@pytest.mark.parametrize("engine", ["bigquery", "spanner"])
@pytest.mark.parametrize("kind", ["sync-driver", "async-driver", "sync-config", "async-config"])
def test_gcp_configured_tenant_predicate_rejected_before_constructor_effects(
    engine: str,
    kind: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Unsupported tenant isolation fails before base, core, resolver, or native constructor effects."""
    case = _get_case(engine)
    pkg = import_module(case.module_path)

    def forbidden(*args: Any, **kwargs: Any) -> Any:
        pytest.fail("Constructor performed a side effect before rejecting tenant isolation")

    class ForbiddenCore:
        def __getattribute__(self, name: str) -> Any:
            forbidden(name)

    for base in (BaseSyncDriver, BaseAsyncDriver, SyncAdapterConfig, AsyncAdapterConfig):
        monkeypatch.setattr(base, "__init__", forbidden)

    sync_driver_cls = getattr(pkg, f"{case.prefix}SyncDriver")
    async_driver_cls = getattr(pkg, f"{case.prefix}AsyncDriver")
    sync_cfg_cls = getattr(pkg, f"{case.prefix}SyncConfig")
    async_cfg_cls = getattr(pkg, f"{case.prefix}AsyncConfig")
    if engine == "bigquery":
        cfg_mod = import_module("vertebra.extensions.sqlspec.adapters.bigquery.config")
        monkeypatch.setattr(cfg_mod, "_merge_connection_config", forbidden)
    else:
        monkeypatch.setattr(sync_cfg_cls, "resolve_spanner_config", forbidden)
        monkeypatch.setattr(async_cfg_cls, "resolve_spanner_config", forbidden)
    for ctor in (sync_driver_cls, async_driver_cls, sync_cfg_cls, async_cfg_cls):
        monkeypatch.setattr(ctor, "__setattr__", forbidden)

    predicate = TenantPredicate(table_alias="t", tenant_value="tenant")
    constructors: dict[str, Callable[[], Any]] = {
        "sync-driver": lambda: sync_driver_cls(ForbiddenCore(), tenant_predicate=predicate),
        "async-driver": lambda: async_driver_cls(ForbiddenCore(), tenant_predicate=predicate),
        "sync-config": lambda: sync_cfg_cls(tenant_predicate=predicate),
        "async-config": lambda: async_cfg_cls(tenant_predicate=predicate),
    }
    with pytest.raises(NotSupportedError):
        constructors[kind]()


@pytest.mark.parametrize(
    ("engine", "scope", "resolver_path", "cfg_path", "kwargs", "dsn"),
    [
        pytest.param(
            "bigquery",
            "https://www.googleapis.com/auth/bigquery",
            "vertebra.extensions.sqlspec.adapters.bigquery.config:resolve_bigquery_config",
            "vertebra.db.adapters.bigquery:BigQueryConfig",
            {"project_id": "proj-a", "dataset_id": "ds_a"},
            "bigquery://proj-a/ds_a",
            id="bigquery",
        ),
        pytest.param(
            "spanner",
            "https://www.googleapis.com/auth/spanner.data",
            "vertebra.extensions.sqlspec.adapters.spanner.config:resolve_spanner_config",
            "vertebra.db.adapters.spanner:SpannerConfig",
            {"project_id": "p", "instance_id": "i", "database_id": "d"},
            "spanner://p/i/d",
            id="spanner",
        ),
    ],
)
@pytest.mark.parametrize("source_kind", ["kwargs", "mapping", "dsn", "config", "sync_adapter", "async_adapter"])
def test_gcp_resolve_config_forwards_token_cache(
    engine: str,
    scope: str,
    resolver_path: str,
    cfg_path: str,
    kwargs: dict[str, str],
    dsn: str,
    source_kind: str,
) -> None:
    """Verify GCP config resolvers and SQLSpec adapter configs preserve shared GcpTokenCache instances."""
    res_mod, res_name = resolver_path.split(":")
    cfg_mod, cfg_name = cfg_path.split(":")
    resolver = getattr(import_module(res_mod), res_name)
    cfg_cls = getattr(import_module(cfg_mod), cfg_name)
    case = _get_case(engine)
    pkg = import_module(case.module_path)

    cache = SyncGcpTokenCache({"access_token": f"sqlspec-{engine}-tok"}, [scope], allow_ambient_adc=False)
    if source_kind == "kwargs":
        assert resolver(**kwargs, token_cache=cache).token_cache is cache
    elif source_kind == "mapping":
        assert resolver({**kwargs, "token_cache": cache}).token_cache is cache
    elif source_kind == "dsn":
        assert resolver(dsn, token_cache=cache).token_cache is cache
    elif source_kind == "config":
        assert resolver(cfg_cls(**kwargs), token_cache=cache).token_cache is cache
    elif source_kind == "sync_adapter":
        adapter_sync = getattr(pkg, f"{case.prefix}SyncConfig")(**kwargs, token_cache=cache)
        assert adapter_sync.driver_config.token_cache is cache
    else:
        adapter_async = getattr(pkg, f"{case.prefix}AsyncConfig")(**kwargs, token_cache=cache)
        assert adapter_async.driver_config.token_cache is cache


@pytest.mark.parametrize("engine", ["bigquery", "spanner"])
def test_gcp_resolve_last_inserted_id_returns_none(engine: str, mode: Literal["sync", "async"]) -> None:
    """BigQuery and Spanner SQLSpec drivers override resolve_last_inserted_id to return None."""
    case = _get_case(engine)
    pkg = import_module(case.module_path)
    driver_cls = getattr(pkg, f"{case.prefix}{'Sync' if mode == 'sync' else 'Async'}Driver")
    driver = driver_cls(object())
    assert driver.resolve_last_inserted_id(FakeCursorWithRowId()) is None


@pytest.mark.parametrize("engine", ["sqlite", "mysql"])
@pytest.mark.parametrize("use_custom_serializer", [False, True], ids=["default_serializer", "custom_serializer"])
def test_adapter_driver_profile_and_statement_config_reuse_identity(engine: str, use_custom_serializer: bool) -> None:
    """Verify repeated `driver_profile()` and cached statement configs match and share pipeline keys."""
    core_mod = import_module(f"vertebra.extensions.sqlspec.adapters.{engine}.core")
    profile_fn = core_mod.driver_profile
    first_profile, second_profile = profile_fn(), profile_fn()
    assert first_profile.custom_type_coercions == second_profile.custom_type_coercions
    assert first_profile.custom_type_coercions[type(None)] is second_profile.custom_type_coercions[type(None)]
    assert first_profile.custom_type_coercions[type(None)](None) is None

    def _custom_serializer(value: Any) -> str:
        return str(encode_json(value))

    serializer = _custom_serializer if use_custom_serializer else None
    if engine == "mysql":
        first = core_mod.build_statement_config(json_serializer=serializer)
        second = core_mod.build_statement_config(json_serializer=serializer)
    else:
        first = build_cached_statement_config(engine, profile_fn, json_serializer=serializer)
        second = build_cached_statement_config(engine, profile_fn, json_serializer=serializer)
    first.freeze()
    second.freeze()
    assert first == second and hash(first) == hash(second)
    assert first.parameter_config.type_coercion_map[type(None)] is second.parameter_config.type_coercion_map[type(None)]
    assert first.parameter_config.type_coercion_map[type(None)](None) is None

    registry = StatementPipelineRegistry()
    first_proc, second_proc = registry.resolve_processor(first), registry.resolve_processor(second)
    assert first_proc is not None and first_proc is second_proc
    assert registry._fingerprint_config(first) == registry._fingerprint_config(second)
    assert len(registry._pipelines) == 1

    if engine == "sqlite" and not use_custom_serializer:
        default_first, default_second = core_mod.default_statement_config(), core_mod.default_statement_config()
        default_first.freeze()
        default_second.freeze()
        assert default_first == default_second and hash(default_first) == hash(default_second)
        assert registry.resolve_processor(default_first) is registry.resolve_processor(default_second)


@pytest.mark.parametrize(
    "probe",
    [
        pytest.param(
            "import sys; import vertebra.extensions.sqlspec.adapters.bigquery as bq; "
            "cfg = bq.BigQuerySyncConfig(project_id='p', dataset_id='d'); "
            "assert cfg.project_id == 'p' and 'pyarrow' not in sys.modules",
            id="bigquery",
        ),
        pytest.param(
            "import sys; import vertebra.extensions.sqlspec.adapters.spanner as sp; "
            "cfg = sp.SpannerSyncConfig(project_id='p', instance_id='i', database_id='d'); "
            "acfg = sp.SpannerAsyncConfig(project_id='p', instance_id='i', database_id='d'); "
            "assert cfg.dialect == 'spanner' and acfg.dialect == 'spanner' and 'pyarrow' not in sys.modules",
            id="spanner",
        ),
    ],
)
def test_adapter_cloud_config_import_does_not_eagerly_import_pyarrow(probe: str) -> None:
    """Verify BigQuery and Spanner config imports do not eagerly load ``pyarrow``."""
    proc = subprocess.run([sys.executable, "-c", probe], capture_output=True, text=True, check=False)
    assert proc.returncode == 0, proc.stderr


@pytest.mark.parametrize("engine", ["bigquery", "spanner"])
@pytest.mark.parametrize("method_name", ["select_to_arrow", "load_from_arrow"])
async def test_adapter_cloud_arrow_missing_pyarrow_raises_missing_dependency_error(
    engine: str,
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
    method_name: str,
) -> None:
    """Verify BigQuery and Spanner Arrow methods raise ``MissingDependencyError`` naming ``arrow`` without ``pyarrow``."""
    monkeypatch.setitem(sys.modules, "pyarrow", None)
    case = _get_case(engine)
    pkg = import_module(case.module_path)
    cfg_cls: Any = getattr(pkg, f"{case.prefix}{'Async' if mode == 'async' else 'Sync'}Config")
    conn: Any = RecordingAsyncConn() if mode == "async" else RecordingSyncConn()
    if engine == "bigquery":
        cfg = cfg_cls(project_id="proj-test", dataset_id="ds_test", connection_instance=conn)
    else:
        cfg = cfg_cls(
            project_id="proj-spanner", instance_id="inst-spanner", database_id="db-spanner", connection_instance=conn
        )
    async with enter_context(mode, cfg.provide_session()) as driver:
        with pytest.raises(MissingDependencyError, match="arrow"):
            if method_name == "select_to_arrow":
                await settle(mode, driver.select_to_arrow("SELECT 1"))
            else:
                await settle(mode, driver.load_from_arrow("items", b"arrow-bytes"))


@pytest.mark.parametrize("case", tuple(ENGINE_CASES.values()), ids=lambda c: c.engine)
def test_adapter_zero_replica_config_disables_read_routing_and_derive_pool_is_non_mutating(
    case: AdapterContractCase,
    mode: Literal["sync", "async"],
) -> None:
    """Verify zero-replica configs disable read routing and ``derive_pool`` clones without mutating parents."""
    pkg = import_module(case.module_path)
    cfg_cls: Any = getattr(pkg, f"{case.prefix}{'Async' if mode == 'async' else 'Sync'}Config")
    kwargs = dict(case.async_config_kwargs if mode == "async" else case.sync_config_kwargs)
    cfg = cfg_cls(**kwargs)
    assert cfg.supports_read_routing is False

    original_bind_key = cfg.bind_key
    original_conn_cfg = dict(cfg.connection_config)
    derived = cfg.derive_pool(bind_key=f"{case.engine}_derived")
    assert derived is not cfg
    assert derived.bind_key == f"{case.engine}_derived"
    assert derived.supports_read_routing is False
    assert cfg.bind_key == original_bind_key
    assert cfg.connection_config == original_conn_cfg


@pytest.mark.parametrize("engine", ["postgres", "oracle", "spanner"])
def test_adapter_core_reexports_shared_map_native_database_exception(engine: str) -> None:
    """Verify ``adapters/{postgres,oracle,spanner}/core.py`` re-export the shared ``driver._helpers`` mapper."""
    core_mod = import_module(f"vertebra.extensions.sqlspec.adapters.{engine}.core")
    assert core_mod.map_native_database_exception is shared_mapper
    assert "map_native_database_exception" in core_mod.__all__


_LAZY_EXPORT_PACKAGES: tuple[str, ...] = (
    "vertebra.extensions.sqlspec",
    "vertebra.extensions.sqlspec.adapters",
    "vertebra.extensions.sqlspec.adapters.bigquery",
    "vertebra.extensions.sqlspec.adapters.databricks",
    "vertebra.extensions.sqlspec.adapters.datafusion",
    "vertebra.extensions.sqlspec.adapters.db2",
    "vertebra.extensions.sqlspec.adapters.duckdb",
    "vertebra.extensions.sqlspec.adapters.mssql",
    "vertebra.extensions.sqlspec.adapters.mysql",
    "vertebra.extensions.sqlspec.adapters.oracle",
    "vertebra.extensions.sqlspec.adapters.postgres",
    "vertebra.extensions.sqlspec.adapters.snowflake",
    "vertebra.extensions.sqlspec.adapters.spanner",
    "vertebra.extensions.sqlspec.adapters.sqlite",
    "vertebra.extensions.sqlspec.adapters.sybase",
)


@pytest.mark.parametrize("package_name", _LAZY_EXPORT_PACKAGES)
def test_grouped_lazy_exports_resolve_every_all_symbol(package_name: str) -> None:
    """Verify every ``__all__`` symbol across all 14 SQLSpec packages resolves cleanly."""
    module = import_module(package_name)
    exports = cast("tuple[str, ...]", module.__all__)
    assert len(exports) > 0
    for name in exports:
        value = getattr(module, name)
        assert value is not None, f"{package_name}.{name} resolved to None"
    dir_entries = set(dir(module))
    assert set(exports).issubset(dir_entries)


def _instrument_cache_hit_state(adapter: Any, mode: str) -> dict[str, int]:
    """Wrap the first two callables in ``adapter._cache_hit_state`` to count cached invocations."""
    counts = {"fetch": 0, "dml": 0}
    orig_fetch, orig_dml, orig_mapper, *rest = adapter._cache_hit_state
    asynchronous = mode == "async"

    def _wrap(fn: Any, key: str) -> Any:
        if asynchronous:

            async def _async(*args: Any, **kwargs: Any) -> Any:
                counts[key] += 1
                return await fn(*args, **kwargs)

            return _async

        def _sync(*args: Any, **kwargs: Any) -> Any:
            counts[key] += 1
            return fn(*args, **kwargs)

        return _sync

    runner = BaseAsyncDriver._run_cached_statement if asynchronous else BaseSyncDriver._run_cached_statement
    adapter.set_cached_statement_executor(
        runner, state=(_wrap(orig_fetch, "fetch"), _wrap(orig_dml, "dml"), orig_mapper, *rest)
    )
    return counts


def _assert_signature_probe_cached(
    monkeypatch: pytest.MonkeyPatch,
    action: Callable[[], Any],
    *,
    expected_count: int = 3,
) -> None:
    """Verify repeated calls invoke ``inspect.signature`` at most once."""
    helpers_mod._fn_accepts_param_cached.cache_clear()
    calls = 0
    real_signature = inspect.signature

    def _counting_signature(obj: Any, *args: Any, **kwargs: Any) -> Any:
        nonlocal calls
        calls += 1
        return real_signature(obj, *args, **kwargs)

    monkeypatch.setattr(inspect, "signature", _counting_signature)
    for _ in range(expected_count):
        action()
    assert calls == 1


@pytest.mark.parametrize("engine", ["sqlite", "duckdb"])
async def test_sqlite_and_duckdb_raw_select_executor_skips_sql_result_and_preserves_wire_formats(
    engine: Literal["sqlite", "duckdb"],
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Real SQLite and DuckDB drivers bypass SQLResult on warm select* calls while preserving wire formats."""

    @dataclass
    class _ItemRow:
        id: int
        name: str

    class _ItemStruct(msgspec.Struct, frozen=True, gc=False, kw_only=True):
        id: int
        name: str

    if engine == "sqlite":
        cfg_cls: type[Any] = SQLiteAsyncConfig if mode == "async" else SQLiteSyncConfig
        cfg: Any = cfg_cls(database=":memory:", share_pool=False)
        ddl = "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL, payload JSON NOT NULL);"
    else:
        cfg_cls = DuckDBAsyncConfig if mode == "async" else DuckDBSyncConfig
        cfg = cfg_cls(database=":memory:", threads=1, share_pool=False)
        ddl = "CREATE TABLE items (id INTEGER, name VARCHAR, payload JSON);"

    original_create = SQLResult.create_cached_select
    create_calls = 0

    def _spy_create_cached_select(*args: Any, **kwargs: Any) -> Any:
        nonlocal create_calls
        create_calls += 1
        return original_create(*args, **kwargs)

    monkeypatch.setattr(SQLResult, "create_cached_select", staticmethod(_spy_create_cached_select))

    try:
        async with enter_context(mode, cfg.provide_session()) as driver:
            assert driver._raw_select_executor is not None
            await settle(mode, driver.execute_script(ddl))
            await settle(
                mode,
                driver.execute_many(
                    "INSERT INTO items (id, name, payload) VALUES (?, ?, ?)",
                    [(1, "alpha", '{"k": 1}'), (2, "beta", '{"k": 2}')],
                ),
            )
            if engine == "sqlite":
                await settle(mode, driver.commit())

            await settle(mode, driver.select("SELECT id, name FROM items ORDER BY id"))
            await settle(mode, driver.select_one("SELECT id, name FROM items WHERE id = ?", 1))
            await settle(mode, driver.select_one_or_none("SELECT id, name FROM items WHERE id = ?", 999))
            await settle(mode, driver.select_value("SELECT name FROM items WHERE id = ?", 1))
            await settle(mode, driver.select_value_or_none("SELECT name FROM items WHERE id = ?", 999))
            await settle(mode, driver.select("SELECT id, name FROM items ORDER BY id", schema_type=_ItemRow))
            create_calls = 0

            assert await settle(mode, driver.select("SELECT id, name FROM items ORDER BY id")) == [
                {"id": 1, "name": "alpha"},
                {"id": 2, "name": "beta"},
            ]
            assert await settle(mode, driver.select_one("SELECT id, name FROM items WHERE id = ?", 1)) == {
                "id": 1,
                "name": "alpha",
            }
            assert await settle(mode, driver.select_one_or_none("SELECT id, name FROM items WHERE id = ?", 2)) == {
                "id": 2,
                "name": "beta",
            }
            assert await settle(mode, driver.select_one_or_none("SELECT id, name FROM items WHERE id = ?", 999)) is None
            assert await settle(mode, driver.select_value("SELECT name FROM items WHERE id = ?", 1)) == "alpha"
            assert await settle(mode, driver.select_value_or_none("SELECT name FROM items WHERE id = ?", 999)) is None
            assert await settle(
                mode, driver.select("SELECT id, name FROM items ORDER BY id", schema_type=_ItemRow)
            ) == [
                _ItemRow(id=1, name="alpha"),
                _ItemRow(id=2, name="beta"),
            ]
            assert create_calls == 0

            assert await settle(
                mode, driver.select("SELECT id, name FROM items ORDER BY id", schema_type=_ItemStruct)
            ) == [
                _ItemStruct(id=1, name="alpha"),
                _ItemStruct(id=2, name="beta"),
            ]
            wire_json = await settle(
                mode, driver.execute("SELECT id, name FROM items ORDER BY id", return_format="json_bytes")
            )
            assert isinstance(wire_json, RawJsonResponse)
            assert msgspec.json.decode(wire_json) == [{"id": 1, "name": "alpha"}, {"id": 2, "name": "beta"}]

            wire_msgpack = await settle(
                mode, driver.execute("SELECT id, name FROM items ORDER BY id", return_format="msgpack_bytes")
            )
            assert isinstance(wire_msgpack, RawMsgPackResponse)
            assert msgspec.msgpack.decode(wire_msgpack) == [{"id": 1, "name": "alpha"}, {"id": 2, "name": "beta"}]

            raw_value = await settle(mode, driver.select_raw_json_value("SELECT payload FROM items WHERE id = ?", 1))
            assert isinstance(raw_value, RawJsonResponse)
            assert bytes(raw_value) == b'{"k": 1}'

            raw_row = await settle(
                mode, driver.select_one("SELECT payload FROM items WHERE id = ?", 1, json_decode_mode="raw")
            )
            assert isinstance(raw_row["payload"], msgspec.Raw)
            assert msgspec.json.decode(raw_row["payload"]) == {"k": 1}
    finally:
        await settle(mode, cfg.close())


@pytest.mark.parametrize("engine", ["sqlite", "duckdb"])
async def test_sqlite_and_duckdb_raw_select_executor_disabled_for_subclass_overrides(
    engine: Literal["sqlite", "duckdb"],
    mode: Literal["sync", "async"],
) -> None:
    """Subclassing SQLite or DuckDB drivers with custom execute or with_cursor disables _raw_select_executor."""
    execute_calls = 0
    if engine == "sqlite":
        base_cls: type[Any] = SQLiteAsyncDriver if mode == "async" else SQLiteSyncDriver
        native: Any = (
            AsyncSQLiteDriver(SQLiteConfig(database=":memory:"))
            if mode == "async"
            else SyncSQLiteDriver(SQLiteConfig(database=":memory:"))
        )
    else:
        base_cls = DuckDBAsyncDriver if mode == "async" else DuckDBSyncDriver
        native = (
            AsyncDuckDBDriver(DuckDBConfig(database=":memory:", threads=1))
            if mode == "async"
            else SyncDuckDBDriver(DuckDBConfig(database=":memory:", threads=1))
        )

    if mode == "sync":

        def _exec_sync(self: Any, statement: Any, /, *parameters: Any, **kwargs: Any) -> Any:
            nonlocal execute_calls
            execute_calls += 1
            return base_cls.execute(self, statement, *parameters, **kwargs)

        def _cursor_sync(self: Any, connection: Any) -> Any:
            return base_cls.with_cursor(self, connection)

        exec_driver: Any = type("_ExecuteSubSync", (base_cls,), {"execute": _exec_sync})(native)
        cursor_driver: Any = type("_CursorSubSync", (base_cls,), {"with_cursor": _cursor_sync})(native)
    else:

        async def _exec_async(self: Any, statement: Any, /, *parameters: Any, **kwargs: Any) -> Any:
            nonlocal execute_calls
            execute_calls += 1
            return await base_cls.execute(self, statement, *parameters, **kwargs)

        def _cursor_async(self: Any, connection: Any) -> Any:
            return base_cls.with_cursor(self, connection)

        exec_driver = type("_ExecuteSubAsync", (base_cls,), {"execute": _exec_async})(native)
        cursor_driver = type("_CursorSubAsync", (base_cls,), {"with_cursor": _cursor_async})(native)

    try:
        assert exec_driver._raw_select_executor is None
        assert cursor_driver._raw_select_executor is None
        assert await settle(mode, exec_driver.select_one("SELECT 1 AS a")) == {"a": 1}
        assert await settle(mode, exec_driver.select_one("SELECT 1 AS a")) == {"a": 1}
        assert execute_calls == 2
    finally:
        await settle(mode, native.close())


async def test_duckdb_raw_select_executor_dynamic_secrets(mode: Literal["sync", "async"]) -> None:
    """Dynamic DuckDB secrets bind execute_with_description for raw selects and rotate generations."""
    token_state = {"generation": 1}

    class _RotatingBearerProvider:
        @property
        def generation(self) -> int:
            return token_state["generation"]

        def __call__(self) -> dict[str, Any]:
            return {"bearer_token": f"bearer-tok-{self.generation}"}

    secret = DuckDBSecretConfig(
        name="vtb_sqlspec_raw_secret",
        secret_type="http",
        value_provider=_RotatingBearerProvider(),
        scope="https://datasets.example.com/",
    )
    native: Any = (
        SyncDuckDBDriver(DuckDBConfig(secrets=(secret,), threads=1))
        if mode == "sync"
        else AsyncDuckDBDriver(DuckDBConfig(secrets=(secret,), threads=1))
    )
    try:
        driver: Any = DuckDBSyncDriver(native) if mode == "sync" else DuckDBAsyncDriver(native)
        assert driver._raw_select_executor is not None
        assert driver._cache_hit_state[0] == native.execute_with_description

        assert await settle(mode, driver.select_value("SELECT 1")) == 1
        assert await settle(mode, driver.select_value("SELECT 1")) == 1
        assert native._secret_generations["vtb_sqlspec_raw_secret"] == 1
        token_state["generation"] = 2
        assert await settle(mode, driver.select_value("SELECT 1")) == 1
        assert native._secret_generations["vtb_sqlspec_raw_secret"] == 2
    finally:
        await settle(mode, native.close())


class _FakePGVersionCursorState:
    """Shared state and metadata application helper for sync/async fake PostgreSQL cursors."""

    def __init__(self, driver: Any) -> None:
        self._driver = driver
        self._rows: list[tuple[Any, ...]] = []
        self.description: tuple[tuple[Any, ...], ...] | None = None
        self.rowcount: int = -1
        self.arraysize: int = 1
        self.lastrowid: Any = None

    def _apply(self, result: tuple[list[tuple[Any, ...]], Any]) -> None:
        rows, cols = result
        if cols is not None:
            self._rows = list(rows)
            self.description = tuple((str(col), None, None, None, None, None, None) for col in cols)
            self.rowcount = len(self._rows)
        else:
            self._rows = []
            self.description = None
            self.rowcount = 0


class _FakePGVersionCursor(_FakePGVersionCursorState):
    """Minimal sync DB-API cursor double backed by a fake PostgreSQL driver."""

    def execute(self, sql: str, parameters: Any = ()) -> None:
        self._apply(self._driver.execute_with_description(sql, parameters))

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._rows.pop(0) if self._rows else None

    def fetchall(self) -> list[tuple[Any, ...]]:
        out = list(self._rows)
        self._rows.clear()
        return out

    def close(self) -> None:
        self._rows.clear()


class _AsyncFakePGVersionCursor(_FakePGVersionCursorState):
    """Async DB-API cursor double backed by an async fake PostgreSQL driver."""

    async def execute(self, sql: str, parameters: Any = ()) -> None:
        self._apply(await self._driver.execute_with_description(sql, parameters))

    async def fetchone(self) -> tuple[Any, ...] | None:
        return self._rows.pop(0) if self._rows else None

    async def fetchall(self) -> list[tuple[Any, ...]]:
        out = list(self._rows)
        self._rows.clear()
        return out

    async def close(self) -> None:
        self._rows.clear()


def _pg_metadata_response(sql: str) -> tuple[list[tuple[Any, ...]], Any]:
    lowered = sql.lower()
    if "pg_catalog.version" in lowered:
        return [("PostgreSQL 16.4 on x86_64",)], ("version",)
    if "current_schema" in lowered:
        return [("public",)], ("schema",)
    if "standard_conforming_strings" in lowered:
        return [("on",)], ("standard_conforming_strings",)
    if "show transaction isolation level" in lowered:
        return [("read committed",)], ("transaction_isolation",)
    return [], None


class _FakePGMetaSyncDriver:
    """Sync fake PostgreSQL driver responding to SQLAlchemy dialect inspection queries."""

    in_transaction: bool = False

    def __init__(self) -> None:
        self.queries: list[str] = []

    def cursor(self, *, lazy_begin: bool = False) -> _FakePGVersionCursor:
        _ = lazy_begin
        return _FakePGVersionCursor(self)

    def execute_with_description(self, sql: str, parameters: Any = ()) -> tuple[list[tuple[Any, ...]], Any]:
        _ = parameters
        self.queries.append(sql)
        return _pg_metadata_response(sql)

    def execute(self, sql: str, parameters: Any = ()) -> int:
        _ = parameters
        self.queries.append(sql)
        return 0

    def commit(self) -> None:
        return None

    def rollback(self) -> None:
        return None

    def close(self) -> None:
        return None


class _FakePGMetaAsyncDriver:
    """Async fake PostgreSQL driver responding to SQLAlchemy dialect inspection queries."""

    in_transaction: bool = False

    def __init__(self) -> None:
        self.queries: list[str] = []

    def cursor(self, *, lazy_begin: bool = False) -> _AsyncFakePGVersionCursor:
        _ = lazy_begin
        return _AsyncFakePGVersionCursor(self)

    async def execute_with_description(self, sql: str, parameters: Any = ()) -> tuple[list[tuple[Any, ...]], Any]:
        _ = parameters
        self.queries.append(sql)
        return _pg_metadata_response(sql)

    async def execute(self, sql: str, parameters: Any = ()) -> int:
        _ = parameters
        self.queries.append(sql)
        return 0

    async def commit(self) -> None:
        return None

    async def rollback(self) -> None:
        return None

    async def close(self) -> None:
        return None


def _build_pg_adapter(
    mode: Literal["sync", "async"], cluster: FakePostgresCluster, pool: Any = None
) -> tuple[Any, Any]:
    """Create ``(native_driver, sqlspec_adapter)`` pair for PostgreSQL compiler tests."""
    cfg = PostgreSQLConfig(dsn="postgresql://localhost:5432/app")
    if mode == "async":
        native: Any = AsyncPostgreSQLDriver(cfg, pool=pool if pool is not None else FakeAsyncPostgresPool(cluster))
        adapter: Any = SQLSpecPostgresAsyncDriver(native, statement_config=PostgresAsyncConfig(cfg).statement_config)
        return native, adapter
    native = SyncPostgreSQLDriver(cfg, pool=pool if pool is not None else FakeSyncPostgresPool(cluster))
    adapter = SQLSpecPostgresSyncDriver(native, statement_config=PostgresSyncConfig(cfg).statement_config)
    return native, adapter


async def test_postgres_execute_many_and_stack_many_compile_numeric_filters_and_typed_params(
    mode: Literal["sync", "async"],
) -> None:
    """Sync and async execute_many and StatementStack.push_execute_many compile $N binds, filters, and TypedParameter."""
    cluster = FakePostgresCluster()
    cluster._conn.execute("CREATE TABLE items (id INTEGER, name TEXT, deleted_at TEXT)")
    seen_transforms: list[str] = []

    def transformer(expression: Any, parameters: Any) -> tuple[Any, Any]:
        seen_transforms.append(type(expression).__name__)
        return expression, parameters

    native, adapter = _build_pg_adapter(mode, cluster)
    custom_cfg = adapter.statement_config.replace(enable_parsing=True, statement_transformers=[transformer])
    try:
        inserted = await settle(
            mode,
            adapter.execute_many(
                "INSERT INTO items (id, name, deleted_at) VALUES (?, ?, ?)",
                [
                    (TypedParameter(1, int, "id"), TypedParameter("alpha", str, "name"), None),
                    (TypedParameter(2, int, "id"), "beta", "2026-01-01"),
                ],
                statement_config=custom_cfg,
            ),
        )
        assert inserted.rows_affected == 2
        assert seen_transforms == ["Insert"]
        assert [(sql, params) for sql, params, _ in cluster.recorded_queries] == [
            ("INSERT INTO items (id, name, deleted_at) VALUES ($1, $2, $3)", (1, "alpha", None)),
            ("INSERT INTO items (id, name, deleted_at) VALUES ($1, $2, $3)", (2, "beta", "2026-01-01")),
        ]

        cluster.recorded_queries.clear()
        updated = await settle(
            mode,
            adapter.execute_many(
                "UPDATE items SET name = ? WHERE id = ?",
                [
                    (TypedParameter("alpha-v2", str, "name"), TypedParameter(1, int, "id")),
                    (TypedParameter("beta-v2", str, "name"), TypedParameter(2, int, "id")),
                ],
                NullFilter("deleted_at"),
            ),
        )
        assert updated.rows_affected == 1
        assert [(sql, params) for sql, params, _ in cluster.recorded_queries] == [
            ("UPDATE items SET name = $1 WHERE id = $2 AND deleted_at IS NULL", ("alpha-v2", 1)),
            ("UPDATE items SET name = $1 WHERE id = $2 AND deleted_at IS NULL", ("beta-v2", 2)),
        ]

        cluster.recorded_queries.clear()
        stack_results = await settle(
            mode,
            adapter.execute_stack(
                StatementStack().push_execute_many(
                    "UPDATE items SET name = ? WHERE id = ?",
                    [
                        (TypedParameter("alpha-v3", str, "name"), TypedParameter(1, int, "id")),
                        (TypedParameter("beta-v3", str, "name"), TypedParameter(2, int, "id")),
                    ],
                    NullFilter("deleted_at"),
                )
            ),
        )
        assert stack_results[0].rows_affected == 1
        assert [(sql, params) for sql, params, _ in cluster.recorded_queries if sql.startswith("UPDATE")] == [
            ("UPDATE items SET name = $1 WHERE id = $2 AND deleted_at IS NULL", ("alpha-v3", 1)),
            ("UPDATE items SET name = $1 WHERE id = $2 AND deleted_at IS NULL", ("beta-v3", 2)),
        ]
        assert cluster._conn.execute("SELECT id, name FROM items ORDER BY id").fetchall() == [
            (1, "alpha-v3"),
            (2, "beta"),
        ]
    finally:
        await settle(mode, native.close())


@pytest.mark.parametrize("method_name", ["select_one", "select_one_or_none", "select_value"])
async def test_postgres_select_one_family_forwards_statement_config(
    mode: Literal["sync", "async"],
    method_name: str,
) -> None:
    """select_one, select_one_or_none, and select_value forward statement_config to select."""
    cluster = _seed_cluster()
    seen_transforms: list[str] = []

    def transformer(expression: Any, parameters: Any) -> tuple[Any, Any]:
        seen_transforms.append(type(expression).__name__)
        return expression, parameters

    native, adapter = _build_pg_adapter(mode, cluster)
    override_cfg = adapter.statement_config.replace(enable_parsing=True, statement_transformers=[transformer])
    try:
        fn = getattr(adapter, method_name)
        out = await settle(
            mode,
            fn("SELECT name FROM items WHERE id = ?", TypedParameter(7, int, "id"), statement_config=override_cfg),
        )
        assert out == ("alpha" if method_name == "select_value" else {"name": "alpha"})
        assert seen_transforms == ["Select"]
        assert cluster.recorded_queries[-1][:2] == ("SELECT name FROM items WHERE id = $1", (7,))
    finally:
        await settle(mode, native.close())


async def test_postgres_autocommit_isolation_and_bind_casts(mode: Literal["sync", "async"]) -> None:
    """Verify PostgreSQL AUTOCOMMIT isolation, BindTyping.RENDER_CASTS, and Core DML compilation."""
    asynchronous = mode == "async"
    dialect_cls: Any = AsyncPostgreSQLDialect if asynchronous else SyncPostgreSQLDialect
    dialect = dialect_cls(dbapi=dialect_cls.import_dbapi())
    assert dialect.bind_typing is BindTyping.RENDER_CASTS
    assert "AUTOCOMMIT" in dialect.get_isolation_level_values(None)

    meta = MetaData()
    tbl = Table(
        "records",
        meta,
        Column("id", PG_UUID()),
        Column("payload", JSONB()),
        Column("tags", ARRAY(String())),
        Column("vec", PgVector(3)),
    )
    sel_sql = str(
        select(tbl)
        .where(
            tbl.c.id == bindparam("id", "00000000-0000-0000-0000-000000000001", type_=PG_UUID()),
            tbl.c.payload == bindparam("payload", {"k": "v"}, type_=JSONB()),
            tbl.c.tags == bindparam("tags", ["a"], type_=ARRAY(String())),
            tbl.c.vec == bindparam("vec", [1.0, 2.0, 3.0], type_=PgVector(3)),
        )
        .compile(dialect=dialect)
    )
    assert "::UUID" in sel_sql and "::JSONB" in sel_sql and "::VARCHAR[]" in sel_sql and "::VECTOR" in sel_sql
    del_sql = str(delete(tbl).where(tbl.c.id == bindparam("id", type_=PG_UUID())).compile(dialect=dialect))
    assert del_sql == "DELETE FROM records WHERE records.id = $1::UUID"
    ins_sql = str(
        insert(tbl)
        .values(id="00000000-0000-0000-0000-000000000001", payload={"k": "v"})
        .returning(tbl.c.id)
        .compile(dialect=dialect)
    )
    assert "INSERT INTO records" in ins_sql and "RETURNING records.id" in ins_sql

    if asynchronous:
        async_driver = _FakePGMetaAsyncDriver()
        async_raw = AsyncDBAPIConnection("postgresql+vertebra_async://localhost/app", driver=async_driver)
        async_engine = create_async_engine(
            "postgresql+vertebra_async://localhost/app",
            isolation_level="AUTOCOMMIT",
            async_creator=lambda: async_raw,
        )

        def _set_read_committed(sync_proxy: Any) -> None:
            dbapi_conn = sync_proxy.connection.dbapi_connection
            assert dbapi_conn is not None
            async_engine.dialect.set_isolation_level(dbapi_conn, "READ COMMITTED")

        try:
            async with async_engine.connect() as async_conn:
                proxied = await async_conn.get_raw_connection()
                raw_conn = proxied.dbapi_connection
                assert raw_conn is not None
                assert async_engine.dialect.detect_autocommit_setting(raw_conn) is True
                async_autocommit_before = async_raw.autocommit
                assert async_autocommit_before is True
                assert not any("SET SESSION CHARACTERISTICS" in q for q in async_driver.queries)
                await async_conn.run_sync(_set_read_committed)
                assert async_raw.autocommit is False
                assert any(
                    "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL READ COMMITTED" in q
                    for q in async_driver.queries
                )
        finally:
            await async_engine.dispose()
        return

    sync_driver = _FakePGMetaSyncDriver()
    sync_raw = SyncDBAPIConnection("postgresql+vertebra://localhost/app", driver=sync_driver)
    sync_engine = create_engine(
        "postgresql+vertebra://localhost/app",
        isolation_level="AUTOCOMMIT",
        creator=lambda: sync_raw,
    )
    try:
        with sync_engine.connect() as sync_conn:
            raw_conn = sync_conn.connection.dbapi_connection
            assert raw_conn is not None
            assert sync_engine.dialect.detect_autocommit_setting(raw_conn) is True
            sync_autocommit_before = sync_raw.autocommit
            assert sync_autocommit_before is True
            assert not any("SET SESSION CHARACTERISTICS" in q for q in sync_driver.queries)
            sync_engine.dialect.set_isolation_level(raw_conn, "READ COMMITTED")
            assert sync_raw.autocommit is False
            assert any(
                "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL READ COMMITTED" in q
                for q in sync_driver.queries
            )
    finally:
        sync_engine.dispose()


@pytest.mark.parametrize(
    ("code", "expected"),
    [
        ("57P01", True),
        ("57P02", True),
        ("57P03", True),
        ("08006", True),
        ("40001", False),
        ("40P01", False),
        ("23505", False),
    ],
)
def test_postgres_is_disconnect(mode: Literal["sync", "async"], code: str, expected: bool) -> None:
    """Verify PostgreSQL 57P01-57P03 and 08* disconnect detection."""
    dialect_cls: Any = AsyncPostgreSQLDialect if mode == "async" else SyncPostgreSQLDialect
    dialect = dialect_cls()
    assert dialect.insert_executemany_returning is True
    assert dialect_cls(use_insertmanyvalues=False).insert_executemany_returning is False

    class _PGStateErr(Exception):
        sqlstate: str

    err = _PGStateErr("pg state")
    err.sqlstate = code
    assert dialect.is_disconnect(err) is expected

    class _BrokenStrErr(Exception):
        def __str__(self) -> str:
            raise RuntimeError("boom")

    assert dialect.is_disconnect(_BrokenStrErr()) is False


async def test_postgres_server_version(mode: Literal["sync", "async"]) -> None:
    """Verify PostgreSQL dialect parses server_version_info and keeps insert_executemany_returning enabled."""
    if mode == "async":
        async_engine = create_async_engine(
            "postgresql+vertebra_async://localhost/app",
            async_creator=lambda: AsyncDBAPIConnection(
                "postgresql+vertebra_async://localhost/app", driver=_FakePGMetaAsyncDriver()
            ),
        )
        try:
            async with async_engine.connect():
                assert async_engine.dialect.server_version_info == (16, 4)
                assert async_engine.dialect.insert_executemany_returning is True
        finally:
            await async_engine.dispose()
        return

    sync_engine = create_engine(
        "postgresql+vertebra://localhost/app",
        creator=lambda: SyncDBAPIConnection("postgresql+vertebra://localhost/app", driver=_FakePGMetaSyncDriver()),
    )
    try:
        with sync_engine.connect():
            assert sync_engine.dialect.server_version_info == (16, 4)
            assert sync_engine.dialect.insert_executemany_returning is True
    finally:
        sync_engine.dispose()


async def test_postgres_native_cursor_cache_hit_crud_typed_param_and_dbapi(mode: Literal["sync", "async"]) -> None:
    """Verify PostgreSQL SQLSpec cache hit performs one native execute, CRUD/many/TypedParameter/errors, and DB-API cursor."""
    cluster = FakePostgresCluster()
    cluster._conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, payload TEXT)")
    cluster._conn.execute("INSERT INTO items (id, name, payload) VALUES (7, 'alpha', '{\"k\": 1}')")
    counts = {"execute": 0, "fetchall": 0}

    class _SyncCountingCursor(CountingSyncCursor):
        def __init__(self, inner: Any) -> None:
            super().__init__(inner, counts)

        def execute(
            self,
            sql: str,
            params: Any = None,
            *,
            parameter_oids: Any = None,
            timeout: Any = None,
        ) -> None:
            self._bump("execute")
            if "DUPLICATE_TRIGGER" in sql:
                err = NativeIntegrityError("duplicate key value violates unique constraint")
                err.sqlstate = "23505"
                raise err
            assert self._inner is not None
            self._inner.execute(sql, params, parameter_oids=parameter_oids, timeout=timeout)

    class _AsyncCountingCursor(CountingAsyncCursor):
        def __init__(self, inner: Any) -> None:
            super().__init__(inner, counts)

        async def execute(
            self,
            sql: str,
            params: Any = None,
            *,
            parameter_oids: Any = None,
            timeout: Any = None,
        ) -> None:
            self._bump("execute")
            if "DUPLICATE_TRIGGER" in sql:
                err = NativeIntegrityError("duplicate key value violates unique constraint")
                err.sqlstate = "23505"
                raise err
            await self._inner.execute(sql, params, parameter_oids=parameter_oids, timeout=timeout)

    pool: Any = (
        CountingAsyncPool(cluster, cursor_wrapper=_AsyncCountingCursor)
        if mode == "async"
        else CountingSyncPool(cluster, cursor_wrapper=_SyncCountingCursor)
    )
    native, adapter = _build_pg_adapter(mode, cluster, pool=pool)
    try:
        assert await settle(mode, adapter.select("SELECT 1 AS a")) == [{"a": 1}]
        assert await settle(mode, adapter.select("SELECT id, name FROM items WHERE id = ?", 7)) == [
            {"id": 7, "name": "alpha"}
        ]
        counts["execute"] = 0
        counts["fetchall"] = 0
        assert await settle(mode, adapter.select("SELECT id, name FROM items WHERE id = ?", 7)) == [
            {"id": 7, "name": "alpha"}
        ]
        assert counts["execute"] == 1 and counts["fetchall"] == 1

        upd = await settle(mode, adapter.execute("UPDATE items SET name = ? WHERE id = ?", ("beta", 7)))
        assert upd.rows_affected == 1

        many = await settle(
            mode,
            adapter.execute_many(
                "INSERT INTO items (id, name, payload) VALUES (?, ?, ?)",
                [(10, "x", "{}"), (11, "y", "{}"), (12, "z", "{}")],
            ),
        )
        assert many.rows_affected == 3

        await settle(
            mode,
            adapter.execute(
                "INSERT INTO items (id, name, payload) VALUES (?, ?, ?)",
                (20, "json-row", TypedParameter('{"nested": true}', str, "payload")),
            ),
        )
        assert (
            await settle(mode, adapter.select_value("SELECT payload FROM items WHERE id = ?", 20)) == '{"nested": true}'
        )

        with pytest.raises(UniqueViolationError):
            await settle(mode, adapter.execute("INSERT INTO items (id) VALUES (7) /* DUPLICATE_TRIGGER */"))

        dbapi: Any = (
            AsyncDBAPIConnection(
                "postgres+vertebra_async://localhost/app", driver=native, share_pool=False, autocommit=True
            )
            if mode == "async"
            else SyncDBAPIConnection(
                "postgres+vertebra://localhost/app", driver=native, share_pool=False, autocommit=True
            )
        )
        try:
            assert isinstance(dbapi.cursor(), _AsyncCountingCursor if mode == "async" else _SyncCountingCursor)
        finally:
            await settle(mode, dbapi.close())
    finally:
        await settle(mode, native.close())


def test_sqlite_core_julian_and_pragmas() -> None:
    """Verify SQLite Julian Day timestamps, driver profile codecs, and PRAGMA rendering."""
    assert sqlite_driver_profile().extras["json_serializer"] is encode_json
    assert sqlite_driver_profile().extras["json_deserializer"] is decode_json
    now = datetime(2026, 11, 16, 12, 30, 0, tzinfo=UTC)
    julian = datetime_to_julian(now)
    assert julian is not None
    restored = julian_to_datetime(julian)
    assert restored is not None
    assert abs((restored - now).total_seconds()) < 1e-3
    assert julian_to_datetime("2026-11-16T12:30:00") == datetime(2026, 11, 16, 12, 30, 0, tzinfo=UTC)

    class _FakeCfg:
        extension_config = {
            "litestar": {"pragma_profile": True, "pragma_overrides": {"synchronous": "NORMAL"}},
        }

    pragmas = extension_pragma_statements(_FakeCfg(), "litestar")
    assert any(stmt.startswith("PRAGMA foreign_keys = ON") for stmt in pragmas)
    assert "PRAGMA synchronous = NORMAL" in pragmas


async def test_sqlite_real_driver_execution_dictionary_and_litestar(
    tmp_path: Path,
    mode: Literal["sync", "async"],
) -> None:
    """Execute real SQLite sync and async queries, transactions, DataDictionary inspection, and Litestar sessions."""
    cfg_cls: type[Any] = SQLiteAsyncConfig if mode == "async" else SQLiteSyncConfig
    driver_cls: type[Any] = SQLiteAsyncDriver if mode == "async" else SQLiteSyncDriver
    dd_cls: type[Any] = SQLiteAsyncDataDictionary if mode == "async" else SQLiteSyncDataDictionary
    cfg = cfg_cls(
        database=str(tmp_path / f"sqlspec_unit_{mode}.db"),
        extension_config={"litestar": {"pragma_profile": True}},
    )
    try:
        async with enter_context(mode, cfg.provide_session()) as driver:
            assert isinstance(driver, driver_cls)
            assert isinstance(driver.data_dictionary, dd_cls)
            await settle(
                mode,
                driver.execute_script("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL, meta TEXT);"),
            )
            await settle(
                mode,
                driver.execute_many(
                    "INSERT INTO items (id, name, meta) VALUES (?, ?, ?)", [(1, "alpha", "{}"), (2, "beta", "{}")]
                ),
            )
            await settle(mode, driver.commit())
            assert await settle(
                mode, driver.select_one("SELECT id, name FROM items WHERE id = :item_id", {"item_id": 2})
            ) == {
                "id": 2,
                "name": "beta",
            }
            version = await settle(mode, driver.data_dictionary.get_version(driver))
            assert version is not None and version.major >= 3
            columns = await settle(mode, driver.data_dictionary.get_columns(driver, "items"))
            assert [col["column_name"] for col in columns] == ["id", "name", "meta"]

        if mode == "sync":
            litestar_store = SQLiteLitestarStore(cfg)
            await litestar_store.create_table()
            await litestar_store.set("sess-1", b"payload", expires_in=timedelta(seconds=60))
            assert await litestar_store.get("sess-1") == b"payload"
            await litestar_store.delete("sess-1")
            assert await litestar_store.get("sess-1") is None
            assert SQLiteEventQueueStore(cfg)._column_types() == ("TEXT", "TEXT", "TIMESTAMP")
    finally:
        await settle(mode, cfg.close())


@pytest.mark.parametrize(
    ("statement", "params", "is_many", "expected_sql", "expected_params"),
    [
        (
            "select * from t where a = :a and b = :b and c = :a",
            ({"a": 1, "b": 2},),
            False,
            "select * from t where a = ? and b = ? and c = ?",
            (1, 2, 1),
        ),
        (
            "select * from t where a = ?",
            (1,),
            False,
            "select * from t where a = ?",
            [1],
        ),
        (
            "insert into t values (:a, :b)",
            ([{"a": 1, "b": 2}, {"a": 3, "b": 4}],),
            True,
            "insert into t values (?, ?)",
            [(1, 2), (3, 4)],
        ),
        (
            "select 1",
            (),
            False,
            "select 1",
            [],
        ),
    ],
)
def test_sqlite_default_statement_config_executes_qmark_only(
    statement: str,
    params: tuple[Any, ...],
    is_many: bool,
    expected_sql: str,
    expected_params: Any,
) -> None:
    """Verify SQLite profile and statement config accept `:name` input and compile to `?` execution."""
    profile = sqlite_driver_profile()
    assert profile.supported_execution_styles == frozenset({ParameterStyle.QMARK})
    assert profile.supported_styles == {ParameterStyle.QMARK, ParameterStyle.NAMED_COLON}

    stmt_cfg = sqlite_default_statement_config()
    assert stmt_cfg.parameter_config.supported_execution_parameter_styles == frozenset({ParameterStyle.QMARK})
    assert stmt_cfg.parameter_config.supported_parameter_styles == {
        ParameterStyle.QMARK,
        ParameterStyle.NAMED_COLON,
    }

    compiled_sql, compiled_params = SQL(
        statement,
        *params,
        statement_config=stmt_cfg,
        is_many=is_many,
    ).compile()
    assert compiled_sql == expected_sql
    assert compiled_params == expected_params


async def test_sqlite_named_parameters_execute_many_and_arrow(mode: Literal["sync", "async"]) -> None:
    """Verify `:name` bindings, literal strings, `execute_many`, and `select_to_arrow` round-trip in sync and async."""
    cfg_cls: type[Any] = SQLiteAsyncConfig if mode == "async" else SQLiteSyncConfig
    cfg = cfg_cls(database=":memory:", share_pool=False)
    batch = [{"a": 1, "b": "one"}, {"a": 2, "b": "two"}, {"a": 3, "b": "three"}]
    try:
        async with enter_context(mode, cfg.provide_session()) as driver:
            assert await settle(mode, driver.select_one("select :a as a, :b as b, :a as c", {"a": 1, "b": 2})) == {
                "a": 1,
                "b": 2,
                "c": 1,
            }
            assert await settle(mode, driver.select_one("select :a as a, ':x' as lit", {"a": 1})) == {
                "a": 1,
                "lit": ":x",
            }
            await settle(mode, driver.execute_script("CREATE TABLE pairs (a INTEGER PRIMARY KEY, b TEXT NOT NULL);"))
            res = await settle(mode, driver.execute_many("INSERT INTO pairs (a, b) VALUES (:a, :b)", batch))
            assert res.rows_affected == 3
            assert await settle(mode, driver.select("SELECT a, b FROM pairs ORDER BY a")) == batch
            arrow_result = await settle(mode, driver.select_to_arrow("select :a as a", {"a": 7}))
            assert arrow_result.to_dict() == [{"a": 7}]
    finally:
        await settle(mode, cfg.close())


async def test_sqlite_concurrent_sessions_yield_distinct_drivers_and_share_shared_memory_broker(
    mode: Literal["sync", "async"],
) -> None:
    """Verify concurrent sessions yield distinct drivers while shared `:memory:` URIs reuse the registry broker."""
    cfg_cls: type[Any] = SQLiteAsyncConfig if mode == "async" else SQLiteSyncConfig
    driver_cls: type[Any] = SQLiteAsyncDriver if mode == "async" else SQLiteSyncDriver
    cfg = cfg_cls(connection_config={"database": "file::memory:?cache=shared", "uri": True}, share_pool=True)
    try:
        async with (
            enter_context(mode, cfg.provide_session("primary", timeout=5)) as drv1,
            enter_context(mode, cfg.provide_session("primary")) as drv2,
        ):
            assert drv1 is not drv2
            assert isinstance(drv1, driver_cls) and isinstance(drv2, driver_cls)
            assert drv1.native_driver is drv2.native_driver
            tbl = f"shared_{mode}"
            await settle(mode, drv1.execute_script(f"CREATE TABLE IF NOT EXISTS {tbl} (id INTEGER PRIMARY KEY);"))
            await settle(mode, drv1.execute(f"INSERT INTO {tbl} (id) VALUES (?)", (1,)))
            assert await settle(mode, drv2.select_one(f"SELECT id FROM {tbl} WHERE id = ?", (1,))) == {"id": 1}
    finally:
        await settle(mode, cfg.close())


@pytest.mark.parametrize("config_cls", [SQLiteSyncConfig, SQLiteAsyncConfig])
@pytest.mark.parametrize("tx_mode", ["IMMEDIATE", "EXCLUSIVE"])
def test_sqlite_readonly_uri_rejects_non_deferred_transaction_mode(
    tmp_path: Path,
    config_cls: type[Any],
    tx_mode: str,
) -> None:
    """Verify read-only SQLite URIs reject non-`DEFERRED` `default_transaction_mode` with `ImproperConfigurationError`."""
    ro_uri = f"file:{tmp_path / 'ro.db'}?mode=ro"
    with pytest.raises(ImproperConfigurationError, match="DEFERRED"):
        config_cls(
            connection_config={"database": ro_uri, "uri": True},
            driver_features={"default_transaction_mode": tx_mode},
            share_pool=False,
        )


async def test_sqlite_reset_session_on_release_and_connection_hooks(
    tmp_path: Path,
    mode: Literal["sync", "async"],
) -> None:
    """Verify `reset_session_on_release=True` rolls back uncommitted work, cleans temp tables, and runs hooks."""
    cfg_cls: type[Any] = SQLiteAsyncConfig if mode == "async" else SQLiteSyncConfig
    hooks: list[Any] = []
    cfg = cfg_cls(
        database=str(tmp_path / f"reset_{mode}.db"),
        share_pool=False,
        reset_session_on_release=True,
        driver_features={"pragmas": {"cache_size": -2000}, "on_connection_create": hooks.append},
    )
    try:
        async with enter_context(mode, cfg.provide_session()) as drv:
            await settle(mode, drv.execute("CREATE TABLE t_reset (id INTEGER PRIMARY KEY);"))
            await settle(mode, drv.begin())
            await settle(mode, drv.execute("INSERT INTO t_reset (id) VALUES (?)", (1,)))
            assert drv.native_driver.in_transaction is True
        assert len(hooks) == 1
        async with enter_context(mode, cfg.provide_connection()) as conn:
            assert conn is hooks[0]
            assert conn.in_transaction is False
            assert await settle(mode, conn.select("SELECT id FROM t_reset")) == []
    finally:
        await settle(mode, cfg.close())


async def test_sqlite_replicas_read_routing_and_select_to_storage(
    tmp_path: Path,
    mode: Literal["sync", "async"],
) -> None:
    """Verify SQLite `replicas=` routes read sessions to read-only replicas and streams `select_to_storage`."""
    primary_path = tmp_path / f"primary_{mode}.db"
    replica_path = tmp_path / f"replica_{mode}.db"
    for db_file, label in ((primary_path, "from-primary"), (replica_path, "from-replica")):
        seed_cfg = SQLiteSyncConfig(database=str(db_file), share_pool=False)
        with seed_cfg.provide_session() as drv:
            drv.execute("CREATE TABLE notes (id INTEGER PRIMARY KEY, label TEXT NOT NULL);")
            drv.execute("INSERT INTO notes (id, label) VALUES (?, ?)", (1, label))
            drv.commit()
        seed_cfg.close()

    cfg_cls: type[Any] = SQLiteAsyncConfig if mode == "async" else SQLiteSyncConfig
    cfg = cfg_cls(database=str(primary_path), share_pool=False, replicas=[f"file:{replica_path}?mode=ro"])
    try:
        assert cfg.has_replicas is True
        async with enter_context(mode, cfg.provide_replica_session()) as rep_drv:
            assert await settle(mode, rep_drv.select_one("SELECT label FROM notes WHERE id = ?", (1,))) == {
                "label": "from-replica"
            }
        routing = cfg.provide_routing_session()
        assert await settle(mode, routing.select("SELECT label FROM notes WHERE id = ?", (1,))) == [
            {"label": "from-replica"}
        ]
        await settle(mode, routing.execute("INSERT INTO notes (id, label) VALUES (2, 'written-primary')"))
        async with enter_context(mode, cfg.provide_session()) as pri_drv:
            assert await settle(mode, pri_drv.select_one("SELECT label FROM notes WHERE id = ?", (2,))) == {
                "label": "written-primary"
            }
            export_path = tmp_path / f"sqlite_{mode}_export.parquet"
            job = await settle(
                mode, pri_drv.select_to_storage("SELECT id, label FROM notes", export_path, format_hint="parquet")
            )
            assert export_path.exists()
            assert job.telemetry.get("rows_processed") == 2
    finally:
        await settle(mode, cfg.close())


@pytest.mark.parametrize("cfg_cls", [SQLiteSyncConfig, SQLiteAsyncConfig])
def test_sqlite_derive_pool_explicit_url_overrides_connection_config_overrides_database(
    cfg_cls: type[Any],
) -> None:
    """Explicit url= in derive_pool takes precedence over connection_config_overrides['database']."""
    base = cfg_cls(database="orig.db", share_pool=False)
    derived = base.derive_pool(connection_config_overrides={"database": "a.db"}, url="sqlite:///b.db")
    assert derived.driver_config.path == "b.db"
    assert base.driver_config.path == "orig.db"


@pytest.mark.parametrize("cfg_cls", [SQLiteSyncConfig, SQLiteAsyncConfig])
def test_sqlite_prebuilt_config_share_pool_defaults(cfg_cls: type[Any]) -> None:
    """Pre-built SQLiteConfig(':memory:') defaults share_pool to False while file-backed and explicit True stay True."""
    assert cfg_cls(SQLiteConfig(database=":memory:")).share_pool is False
    assert cfg_cls(SQLiteConfig(database=":memory:"), share_pool=True).share_pool is True
    assert cfg_cls(SQLiteConfig(database="/tmp/x.sqlite")).share_pool is True


def test_duckdb_connection_cache_settings_are_opt_in() -> None:
    options = ("parquet_metadata_cache", "httpfs_connection_caching", "enable_http_metadata_cache")
    defaults = build_duckdb_connection_config()
    for name in options:
        assert getattr(defaults, name) is False
        explicit = build_duckdb_connection_config(connection_config={name: True})
        assert getattr(explicit, name) is True
        assert all(not getattr(explicit, other) for other in options if other != name)


def test_duckdb_copy_ordering_arrow_divergence_savepoints_and_stores() -> None:
    """Verify DuckDB `:memory:<id>`, COPY SQL lexical bind ordering, Arrow bypass detection, and stores."""
    cfg = DuckDBSyncConfig(database=":memory:analytics_a", threads=1)
    built = build_duckdb_connection_config(connection_config={"memory_id": "iso_one", "memory_limit": "512MiB"})
    assert built.database == ":memory:iso_one"
    assert built.memory_limit_mb == 512

    copy_sql = build_duckdb_copy_sql("SELECT id FROM events WHERE kind = ?", "parquet")
    assert copy_sql is not None
    assert "FORMAT PARQUET" in copy_sql.upper()
    assert duckdb_copy_filename_follows_query() is DUCKDB_COPY_FILENAME_FOLLOWS_QUERY
    assert order_duckdb_copy_parameters(["click"], "/tmp/out.parquet") == ("click", "/tmp/out.parquet")
    assert order_duckdb_copy_parameters(["click"], "/tmp/out.parquet", filename_follows_query=False) == (
        "/tmp/out.parquet",
        "click",
    )

    assert description_has_arrow_divergent_types([("big", "HUGEINT")]) is True
    assert description_has_arrow_divergent_types([("fixed", "INT[3]")]) is True
    assert description_has_arrow_divergent_types([("id", "INTEGER")]) is False

    conn = RecordingSyncConn()
    driver = DuckDBSyncDriver(conn)
    compiled_copy, copy_params = driver.prepare_copy_to_query(
        "SELECT * FROM events WHERE user_id = ?",
        7,
        destination="s3://bucket/out.csv",
        file_format="csv",
    )
    assert "FORMAT CSV" in compiled_copy.upper()
    assert copy_params == (7, "s3://bucket/out.csv")
    assert driver.should_bypass_arrow_materialization([("attrs", "MAP(VARCHAR, INT)")]) is True
    driver.create_savepoint("sp_duck")
    driver.release_savepoint("sp_duck")
    driver.rollback_to_savepoint("sp_duck")
    assert isinstance(driver.data_dictionary, DuckDBSyncDataDictionary)

    ev_store = DuckDBEventQueueStore(cfg)
    assert ev_store._column_types() == ("VARCHAR", "VARCHAR", "TIMESTAMP")
    lit_store = DuckDBLitestarStore(cfg)
    assert "CREATE TABLE IF NOT EXISTS" in lit_store._table_ddl()

    for namespace_cfg in (cfg, DuckDBAsyncConfig(database=":memory:analytics_async_ns", threads=1, share_pool=False)):
        namespace = namespace_cfg.get_signature_namespace()
        assert namespace["DuckDBConnectionParams"] is DuckDBConnectionParams
        assert namespace["DuckDBPoolParams"] is DuckDBPoolParams
        assert namespace["DuckDBDriverFeatures"] is DuckDBDriverFeatures


async def test_duckdb_async_driver_dictionary() -> None:
    """Verify `DuckDBAsyncDriver` exposes `DuckDBAsyncDataDictionary` and executes savepoints."""
    conn = RecordingAsyncConn()
    driver = DuckDBAsyncDriver(conn)
    await driver.create_savepoint("sp_async_duck")
    await driver.release_savepoint("sp_async_duck")
    await driver.rollback_to_savepoint("sp_async_duck")
    assert ("execute", "SAVEPOINT sp_async_duck", None) in conn.calls
    assert isinstance(driver.data_dictionary, DuckDBAsyncDataDictionary)


async def test_duckdb_uuid_decimal_and_datetime_parameters_round_trip(mode: Literal["sync", "async"]) -> None:
    """Verify UUID, Decimal, and datetime parameters round-trip through DuckDB SQLSpec profile coercions."""
    sample_uuid = UUID("12345678-1234-5678-1234-567812345678")
    sample_decimal = Decimal("12345.67")
    sample_dt = datetime(2026, 4, 15, 10, 30, 45, tzinfo=UTC)
    sample_naive_dt = sample_dt.replace(tzinfo=None)
    cfg_cls: type[Any] = DuckDBAsyncConfig if mode == "async" else DuckDBSyncConfig
    cfg = cfg_cls(database=":memory:", share_pool=False)
    try:
        async with enter_context(mode, cfg.provide_session()) as session:
            assert UUID(str(await settle(mode, session.select_value("select ?::uuid", sample_uuid)))) == sample_uuid
            assert await settle(mode, session.select_value("select ?::decimal(10,2)", sample_decimal)) == sample_decimal
            assert await settle(mode, session.select_value("select ?::timestamp", sample_dt)) == sample_naive_dt
            assert await settle(mode, session.select_value("select ?::timestamptz", sample_dt)) == sample_dt
    finally:
        await settle(mode, cfg.close())


def test_duckdb_prepare_copy_to_query_orders_parameters(mode: Literal["sync", "async"]) -> None:
    """Verify `prepare_copy_to_query` orders query parameters and destination using SQLSpec compiled output."""
    driver: DuckDBSyncDriver | DuckDBAsyncDriver = (
        DuckDBSyncDriver(RecordingSyncConn()) if mode == "sync" else DuckDBAsyncDriver(RecordingAsyncConn())
    )
    destination = "s3://bucket/events.parquet"
    copy_sql_with_param, params_with_param = driver.prepare_copy_to_query(
        "SELECT id FROM events WHERE user_id = ?",
        42,
        destination=destination,
        file_format="parquet",
    )
    assert "FORMAT PARQUET" in copy_sql_with_param.upper()
    expected_with_param = (42, destination) if duckdb_copy_filename_follows_query() else (destination, 42)
    assert params_with_param == expected_with_param

    copy_sql_no_param, params_no_param = driver.prepare_copy_to_query(
        "SELECT id FROM events",
        destination=destination,
        file_format="parquet",
    )
    assert "FORMAT PARQUET" in copy_sql_no_param.upper()
    assert params_no_param == (destination,)


async def test_duckdb_session_context_isolation_streams_and_mark_closed(mode: Literal["sync", "async"]) -> None:
    """Verify sync/async DuckDB session contexts yield distinct drivers, close open streams, and mark closed."""
    conn: Any = RecordingAsyncConn() if mode == "async" else RecordingSyncConn()
    cfg_cls: type[Any] = DuckDBAsyncConfig if mode == "async" else DuckDBSyncConfig
    driver_cls: type[Any] = DuckDBAsyncDriver if mode == "async" else DuckDBSyncDriver
    cfg = cfg_cls(database=f":memory:unit_{mode}_sess", share_pool=False, connection_instance=conn)
    stream = TrackingStream()
    async with (
        enter_context(mode, cfg.provide_session("primary", timeout=5)) as d1,
        enter_context(mode, cfg.provide_session("primary")) as d2,
    ):
        assert d1 is not d2
        assert isinstance(d1, driver_cls) and isinstance(d2, driver_cls)
        assert d1.native_driver is conn and d2.native_driver is conn
        compiled_copy, copy_params = d1.prepare_copy_to_query(
            "SELECT * FROM events WHERE user_id = ?",
            11,
            destination="/tmp/out.parquet",
        )
        assert "FORMAT PARQUET" in compiled_copy.upper()
        assert copy_params == (11, "/tmp/out.parquet")
        d1._register_open_stream(stream)
    assert stream.closed is True
    for closed_drv in (d1, d2):
        with pytest.raises(SQLSpecImproperConfigurationError, match="already closed"):
            _ = closed_drv.connection.execute("SELECT 1")
    async with enter_context(mode, cfg.provide_connection("primary", timeout=5)) as conn_ref:
        assert conn_ref is conn


async def test_duckdb_reset_session_on_release_and_hooks(mode: Literal["sync", "async"]) -> None:
    """Verify `reset_session_on_release=True` rolls back, resets settings, and runs extension/secret/create hooks."""
    conn: Any = RecordingAsyncConn() if mode == "async" else RecordingSyncConn()
    cfg_cls: type[Any] = DuckDBAsyncConfig if mode == "async" else DuckDBSyncConfig
    hooks: list[Any] = []
    secret_name = f"s3_{mode}_test"
    cfg = cfg_cls(
        database=f":memory:unit_{mode}_reset",
        share_pool=False,
        connection_instance=conn,
        reset_session_on_release=True,
        driver_features={
            "extensions": ["json"],
            "secrets": [{"name": secret_name, "secret_type": "s3", "value": {"region": "us-east-1"}}],
            "on_connection_create": hooks.append,
        },
    )
    async with enter_context(mode, cfg.provide_session()) as drv:
        await settle(mode, drv.begin())
        assert conn.in_transaction is True
    assert hooks == [conn]
    assert not cast("bool", conn.in_transaction)
    assert "rollback" in conn.tx_events
    assert ("execute", 'LOAD "json"', None) in conn.calls
    assert any(f"CREATE OR REPLACE TEMPORARY SECRET {secret_name}" in sql for _, sql, _ in conn.calls)
    assert ("execute", "RESET search_path", None) in conn.calls
    async with enter_context(mode, cfg.provide_connection()) as leased:
        assert cast("object", leased) is conn
    assert len(hooks) == 1
    assert cast("Any", conn).calls.count(("execute", "RESET search_path", None)) == 2


@pytest.mark.parametrize("config_cls", [DuckDBSyncConfig, DuckDBAsyncConfig])
@pytest.mark.parametrize(
    "bad_replicas",
    [
        True,
        [False],
        [":memory:"],
        [":memory:rep_loop"],
        [""],
        [{"threads": 2}],
    ],
)
def test_duckdb_replicas_reject_in_memory_and_boolean_shorthands(
    config_cls: type[Any],
    bad_replicas: Any,
) -> None:
    """Verify DuckDB adapters reject boolean and in-memory `:memory:` replica loops cleanly."""
    with pytest.raises(ImproperConfigurationError, match="DuckDB replicas require"):
        config_cls(
            database=":memory:primary_mem",
            replicas=bad_replicas,
            share_pool=False,
        )


@pytest.mark.parametrize("config_cls", [DuckDBSyncConfig, DuckDBAsyncConfig])
def test_duckdb_replicas_reject_same_file_loop(config_cls: type[Any], tmp_path: Path) -> None:
    """Verify DuckDB adapters reject read replicas pointing at the read-write primary file."""
    pri_file = tmp_path / "primary.duckdb"
    with pytest.raises(ImproperConfigurationError, match="separate snapshot"):
        config_cls(
            database=str(pri_file),
            replicas=[str(pri_file)],
            share_pool=False,
        )


async def test_duckdb_replicas_routing_and_derive_pool(tmp_path: Path, mode: Literal["sync", "async"]) -> None:
    """Verify DuckDB `replicas=` routing, `read_only` preservation, and `derive_pool` specialization."""
    pri_file = tmp_path / f"analytics_primary_{mode}.duckdb"
    rep_file = tmp_path / f"analytics_replica_{mode}.duckdb"
    alt_file = tmp_path / f"analytics_derived_{mode}.duckdb"
    conn_cls: type[Any] = RecordingAsyncConn if mode == "async" else RecordingSyncConn
    cfg_cls: type[Any] = DuckDBAsyncConfig if mode == "async" else DuckDBSyncConfig
    pri_conn = conn_cls(rows=[{"src": "primary"}], columns=["src"])
    rep_conn = conn_cls(rows=[{"src": "replica"}], columns=["src"])
    hooks: list[Any] = []
    hook = hooks.append
    replicas: Any = [{"database": str(rep_file)}] if mode == "async" else [str(rep_file)]
    cfg = cfg_cls(
        database=str(pri_file),
        share_pool=False,
        connection_instance=pri_conn,
        reset_session_on_release=True,
        driver_features={"on_connection_create": hook},
        replicas=replicas,
    )
    assert cfg.has_replicas is True
    replica_cfg = cfg.replica_groups["default"].specs[0].config
    assert type(replica_cfg) is cfg_cls
    assert replica_cfg.driver_config.database == str(rep_file)
    assert replica_cfg.driver_config.read_only is True
    assert replica_cfg.connection_config.get("read_only") is True
    assert replica_cfg.driver_features.get("reset_session_on_release") is True
    assert replica_cfg.driver_features.get("on_connection_create") is hook
    replica_cfg.connection_instance = cast("Any", rep_conn)

    derived_from_replica = replica_cfg.derive_pool(threads=2)
    assert type(derived_from_replica) is cfg_cls
    assert derived_from_replica.driver_config.read_only is True
    assert derived_from_replica.driver_config.threads == 2
    assert derived_from_replica.driver_config.database == str(rep_file)

    derived = cfg.derive_pool(database=str(alt_file), read_only=True)
    assert type(derived) is cfg_cls
    assert derived.driver_config.database == str(alt_file)
    assert derived.driver_config.read_only is True
    assert derived.driver_features.get("reset_session_on_release") is True

    async with enter_context(mode, cfg.provide_replica_session()) as rep_drv:
        assert await settle(mode, rep_drv.select("SELECT 'replica' AS src")) == [{"src": "replica"}]
    routing = cfg.provide_routing_session()
    assert await settle(mode, routing.select("SELECT src FROM events")) == [{"src": "replica"}]
    await settle(mode, routing.execute("INSERT INTO events (id) VALUES (1)"))
    assert any(call[1] == "SELECT src FROM events" for call in rep_conn.calls)
    assert any(call[1] == "INSERT INTO events (id) VALUES (1)" for call in pri_conn.calls)


class _DuckDBNestedItem(msgspec.Struct, frozen=True, rename="camel"):
    item_name: str
    item_count: int


class _DuckDBInventoryRow(msgspec.Struct, frozen=True):
    item: _DuckDBNestedItem


def test_duckdb_nested_msgspec_schema_and_builder_pushdown() -> None:
    """Verify SQLSpec driver.to_schema default normalize_nested=True, ASOF join preservation, and scope hashing."""
    cfg = DuckDBSyncConfig(database=":memory:duck_nested_schema", threads=1)
    try:
        with cfg.provide_session() as session:
            row = session.select_one(
                "SELECT {'item_name': ?, 'item_count': ?} AS item",
                "Pencil",
                2,
            )
            expected = _DuckDBInventoryRow(item=_DuckDBNestedItem(item_name="Pencil", item_count=2))
            assert session.to_schema(row, schema_type=_DuckDBInventoryRow) == expected
            with pytest.raises(msgspec.ValidationError, match="itemName"):
                session.to_schema(row, schema_type=_DuckDBInventoryRow, normalize_nested=False)
            with pytest.raises(msgspec.ValidationError, match="itemName"):
                sqlspec_to_schema(row, schema_type=_DuckDBInventoryRow)
            assert sqlspec_to_schema(row, schema_type=_DuckDBInventoryRow, normalize_nested=True) == expected
    finally:
        cfg.close()

    asof_sql = "SELECT u.id, o.price FROM users u ASOF JOIN orders o ON u.ts >= o.ts WHERE o.price > 10"
    builder = sql.select("*", dialect="duckdb")
    builder.set_expression(parse_one(asof_sql, read="duckdb"))
    rendered = " ".join(builder.build().sql.split())
    assert 'ON "u"."ts" >= "o"."ts" WHERE "o"."price" > 10' in rendered

    outer_filter = parse_one("SELECT x FROM (SELECT x + 1 AS x FROM (SELECT 1 AS x)) WHERE x = 1")
    inner_filter = parse_one("SELECT x FROM (SELECT x + 1 AS x FROM (SELECT 1 AS x) WHERE x = 1)")
    assert hash_optimized_expression(outer_filter, "duckdb") != hash_optimized_expression(inner_filter, "duckdb")


async def test_duckdb_connection_sql_reset_stages_surface_and_chain_errors(mode: Literal["sync", "async"]) -> None:
    """DuckDB sync and async SQL reset stages run completely, surface cleanup errors, and attach notes on body failure."""

    class _SyncDuckResetConn:
        def __init__(self, *, fail_baseline: bool = False) -> None:
            self.closed = False
            self.in_transaction = False
            self.executed: list[str] = []
            self._fail_baseline = fail_baseline
            self._baseline_captured = False

        def select(self, sql: str) -> list[dict[str, Any]]:
            if "duckdb_databases()" in sql:
                if self._fail_baseline:
                    raise RuntimeError(f"duckdb {mode} baseline boom")
                if not self._baseline_captured:
                    self._baseline_captured = True
                    return [{"database_name": "memory"}]
                return [{"database_name": "memory"}, {"database_name": "extra_db"}]
            if "current_database()" in sql:
                return [{"db": "memory"}]
            if "duckdb_tables()" in sql:
                return [{"table_name": "tmp_tbl"}]
            return []

        def execute(self, sql: str) -> None:
            self.executed.append(sql)
            if "DROP TABLE" in sql:
                raise RuntimeError(f"duckdb {mode} temp table drop boom")
            if "DETACH DATABASE" in sql:
                raise RuntimeError(f"duckdb {mode} detach boom")

    class _AsyncDuckResetConn:
        def __init__(self, *, fail_baseline: bool = False) -> None:
            self._inner = _SyncDuckResetConn(fail_baseline=fail_baseline)

        @property
        def closed(self) -> bool:
            return self._inner.closed

        @property
        def in_transaction(self) -> bool:
            return self._inner.in_transaction

        @property
        def executed(self) -> list[str]:
            return self._inner.executed

        async def select(self, sql: str) -> list[dict[str, Any]]:
            return self._inner.select(sql)

        async def execute(self, sql: str) -> None:
            self._inner.execute(sql)

    conn_cls: type[Any] = _AsyncDuckResetConn if mode == "async" else _SyncDuckResetConn
    cfg_cls: type[Any] = DuckDBAsyncConfig if mode == "async" else DuckDBSyncConfig

    conn = conn_cls()
    cfg = cfg_cls(
        database=f":memory:duck_sql_reset_{mode}",
        connection_instance=conn,
        share_pool=False,
        reset_session_on_release=True,
    )
    with pytest.raises(RuntimeError, match=f"duckdb {mode} temp table drop boom") as clean_exit_info:
        async with enter_context(mode, cfg.provide_connection()):
            pass
    assert "RESET search_path" in conn.executed
    assert any("DETACH DATABASE" in stmt for stmt in conn.executed)
    clean_notes = clean_exit_info.value.__notes__ or []
    assert any("temp table cleanup failed" in note for note in clean_notes)
    assert any(f"duckdb {mode} detach boom" in note for note in clean_notes)

    conn_body = conn_cls()
    cfg_body = cfg_cls(
        database=f":memory:duck_sql_reset_body_{mode}",
        connection_instance=conn_body,
        share_pool=False,
        reset_session_on_release=True,
    )
    with pytest.raises(ValueError, match=f"duckdb {mode} body boom") as body_info:
        async with enter_context(mode, cfg_body.provide_connection()):
            raise ValueError(f"duckdb {mode} body boom")
    assert "RESET search_path" in conn_body.executed
    body_notes = body_info.value.__notes__ or []
    assert any("session reset failed" in note and "temp table drop boom" in note for note in body_notes)

    bad_baseline_cfg = cfg_cls(
        database=f":memory:duck_bad_baseline_{mode}",
        connection_instance=conn_cls(fail_baseline=True),
        share_pool=False,
        reset_session_on_release=True,
    )
    with pytest.raises(RuntimeError, match=f"duckdb {mode} baseline boom"):
        async with enter_context(mode, bad_baseline_cfg.provide_connection()):
            pass


@pytest.mark.parametrize("cfg_cls", [DuckDBSyncConfig, DuckDBAsyncConfig])
def test_duckdb_prebuilt_config_share_pool_defaults(cfg_cls: type[Any]) -> None:
    """Pre-built DuckDBConfig(':memory:') defaults share_pool to False while file-backed and explicit True stay True."""
    assert cfg_cls(DuckDBConfig(database=":memory:")).share_pool is False
    assert cfg_cls(DuckDBConfig(database=":memory:"), share_pool=True).share_pool is True
    assert cfg_cls(DuckDBConfig(database="/tmp/x.duckdb")).share_pool is True
    assert cfg_cls(DuckDBConfig(path="/tmp/x.duckdb")).share_pool is True


@pytest.mark.parametrize(
    "message",
    [
        "IO Error: No files found that match the pattern; table does not exist",
        "IO Error: Permission denied opening /data/file.parquet",
        "IO Error: Connection reset while reading remote file",
        "Out of Memory Error: failed to allocate buffer (out of range)",
        "Out of Memory Error: invalid input buffer size",
    ],
)
def test_duckdb_io_and_oom_errors_take_precedence_over_substring_mappings(message: str) -> None:
    """IO Error and Out of Memory map to OperationalError even when secondary keywords appear."""
    mapped = map_duckdb_exception(RuntimeError(message))
    assert isinstance(mapped, OperationalError)


class FailingRollbackSyncConn(RecordingSyncConn):
    """Sync recording connection double whose ``rollback`` raises a configurable exception."""

    def __init__(
        self,
        *,
        error: Exception | None = None,
        rows: list[dict[str, Any]] | None = None,
        columns: list[str] | None = None,
        scalar: Any = None,
    ) -> None:
        super().__init__(rows=rows, columns=columns, scalar=scalar)
        self._rollback_error = error if error is not None else RuntimeError("sync rollback failure")

    def rollback(self) -> None:
        """Record rollback attempt and raise the configured exception."""
        self.tx_events.append("rollback")
        raise self._rollback_error


class FailingRollbackAsyncConn(RecordingAsyncConn):
    """Async recording connection double whose ``rollback`` raises a configurable exception."""

    def __init__(
        self,
        *,
        error: Exception | None = None,
        rows: list[dict[str, Any]] | None = None,
        columns: list[str] | None = None,
        scalar: Any = None,
    ) -> None:
        super().__init__(rows=rows, columns=columns, scalar=scalar)
        self._rollback_error = error if error is not None else RuntimeError("async rollback failure")

    async def rollback(self) -> None:
        """Record rollback attempt and raise the configured exception asynchronously."""
        self.tx_events.append("rollback")
        raise self._rollback_error


def test_mysql_core_driver_dictionary_events_and_litestar() -> None:
    """Verify MySQL `QMARK` compilation, DDL options, MariaDB feature flags, and stores."""
    stmt_cfg = build_mysql_statement_config()
    assert stmt_cfg.dialect == "mysql"
    assert stmt_cfg.parameter_config.default_execution_parameter_style == ParameterStyle.QMARK

    compiled = SQL("SELECT * FROM docs WHERE id = :id", {"id": 42}, statement_config=stmt_cfg).compile()
    assert "?" in compiled[0]
    assert compiled[1] == (42,)

    assert mysql_table_options({"table_options": "ROW_FORMAT=DYNAMIC"}) == " ROW_FORMAT=DYNAMIC"

    conn = RecordingSyncConn(rows=[{"id": 1, "name": "row1"}], columns=["id", "name"])
    driver = MySQLSyncDriver(conn)
    result = driver.execute("SELECT id, name FROM docs WHERE id = ?", TypedParameter(1, int, semantic_name="INT"))
    assert result.all() == [{"id": 1, "name": "row1"}]
    assert list(conn.calls[-1][2]) == [1]

    many_result = driver.execute_many("INSERT INTO docs (id) VALUES (?)", [(1,), (2,)])
    assert conn.calls[-1][0] in {"execute_many", "executemany"}
    assert conn.calls[-1][2] == [(1,), (2,)]
    assert many_result.rows_affected == 2

    dict_sync = MySQLSyncDataDictionary()
    maria_conn = RecordingSyncConn(scalar="11.7.2-MariaDB")
    maria_drv = MySQLSyncDriver(maria_conn)
    assert dict_sync.get_feature_flag(maria_drv, "supports_vector") is True

    mysql8_conn = RecordingSyncConn(scalar="8.4.3")
    mysql8_drv = MySQLSyncDriver(mysql8_conn)
    assert dict_sync.get_feature_flag(mysql8_drv, "supports_vector") is False

    cfg = MySQLSyncConfig(url="mysql://user:pw@127.0.0.1:3306/app")
    ev_store = MySQLEventQueueStore(cfg)
    assert ev_store._column_types() == ("JSON", "JSON", "DATETIME(6)")
    assert "ADD INDEX" in (ev_store._index_ddl() or "")
    lit_store = MySQLLitestarStore(cfg)
    ddl = lit_store._table_ddl()
    assert "LONGBLOB NOT NULL" in ddl
    assert "DATETIME(6)" in ddl


async def test_mysql_async_driver_dispatch() -> None:
    """Verify `MySQLAsyncDriver` executes parameterized `?` queries asynchronously."""
    conn = RecordingAsyncConn(rows=[{"id": 9}], columns=["id"])
    driver = MySQLAsyncDriver(conn)
    selected = await driver.select("SELECT id FROM items WHERE id = ?", (9,))
    assert selected == [{"id": 9}]
    assert conn.calls[-1][2] == [9]

    dict_async = MySQLAsyncDataDictionary()
    maria_drv = MySQLAsyncDriver(RecordingAsyncConn(scalar="11.7.2-MariaDB"))
    assert await dict_async.get_feature_flag(maria_drv, "supports_vector") is True
    mysql8_drv = MySQLAsyncDriver(RecordingAsyncConn(scalar="8.4.3"))
    assert await dict_async.get_feature_flag(mysql8_drv, "supports_vector") is False
    mysql9_drv = MySQLAsyncDriver(RecordingAsyncConn(scalar="9.0.1"))
    assert await dict_async.get_feature_flag(mysql9_drv, "supports_vector") is True


async def test_mysql_native_cursor_cache_hit_crud_json_error_and_dbapi(mode: Literal["sync", "async"]) -> None:
    """Verify MySQL SQLSpec cache hit performs one native execute, CRUD/many/JSON/errors, and DB-API cursor."""
    raw = sqlite3.connect(":memory:")
    raw.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, payload TEXT, flag INTEGER, ts TEXT)")
    raw.execute("INSERT INTO items (id, name, payload, flag, ts) VALUES (7, 'alpha', '{\"k\": 1}', 1, '2026-01-01')")
    raw.commit()
    cfg = MySQLConfig(dsn="mysql://localhost:3306/app")
    direct_writes: list[tuple[Any, ...]] = []
    counts = {"execute": 0, "fetchall": 0}

    def _adapt_param(val: Any) -> Any:
        return val.isoformat() if isinstance(val, datetime) else val

    class _SyncCountingMySQLCursor(CountingSyncCursor):
        def __init__(self) -> None:
            super().__init__(raw.cursor(), counts)

        def execute(self, sql: str, params: Any = None) -> Any:
            if "DUPLICATE_TRIGGER" in sql:
                self._bump("execute")
                raise NativeIntegrityError("ERROR 1062 (23000): Duplicate entry '7' for key 'PRIMARY'")
            super().execute(sql, [_adapt_param(p) for p in params] if params else ())
            return self

        def executemany(self, sql: str, params_seq: Any) -> Any:
            super().executemany(sql, [[_adapt_param(p) for p in row] for row in params_seq])
            return self

    class _SyncFakeMySQLClient:
        in_transaction: bool = False
        is_closed: bool = False

        def execute_dml(self, sql: str, params: tuple[Any, ...]) -> tuple[int, int | None]:
            direct_writes.append(params)
            return raw.execute(sql, params).rowcount, None

        def cursor(self, *, lazy_begin: bool = False) -> _SyncCountingMySQLCursor:
            _ = lazy_begin
            return _SyncCountingMySQLCursor()

        def close(self) -> None:
            raw.close()

    class _AsyncFakeMySQLClient:
        in_transaction: bool = False
        is_closed: bool = False

        async def execute_dml(self, sql: str, params: tuple[Any, ...]) -> tuple[int, int | None]:
            direct_writes.append(params)
            return raw.execute(sql, params).rowcount, None

        def cursor(self, *, lazy_begin: bool = False) -> CountingAsyncCursor:
            _ = lazy_begin
            return CountingAsyncCursor(_SyncCountingMySQLCursor())

        async def close(self) -> None:
            raw.close()

    aware_ts = datetime(2026, 4, 15, 10, 30, 45, tzinfo=UTC)
    native: Any = (
        AsyncMySQLDriver(cfg, client=cast("Any", _AsyncFakeMySQLClient()))
        if mode == "async"
        else SyncMySQLDriver(cfg, client=cast("Any", _SyncFakeMySQLClient()))
    )
    adapter: Any = (
        MySQLAsyncDriver(native, statement_config=MySQLAsyncConfig(cfg).statement_config)
        if mode == "async"
        else MySQLSyncDriver(native, statement_config=MySQLSyncConfig(cfg).statement_config)
    )
    try:
        assert await settle(mode, adapter.select("SELECT 1 AS a")) == [{"a": 1}]
        assert await settle(mode, adapter.select("SELECT id, name FROM items WHERE id = ?", 7)) == [
            {"id": 7, "name": "alpha"}
        ]
        counts["execute"] = 0
        counts["fetchall"] = 0
        assert await settle(mode, adapter.select("SELECT id, name FROM items WHERE id = ?", 7)) == [
            {"id": 7, "name": "alpha"}
        ]
        assert counts["execute"] == 1 and counts["fetchall"] == 1

        upd = await settle(mode, adapter.execute("UPDATE items SET name = ? WHERE id = ?", ("beta", 7)))
        assert upd.rows_affected == 1
        assert adapter._cache_hit_callables() == (native.execute_with_description, native.execute_dml)
        assert not direct_writes
        counts["execute"] = 0
        cached = await settle(mode, adapter.execute("UPDATE items SET name = ? WHERE id = ?", ("gamma", 7)))
        assert cached.rows_affected == 1
        assert direct_writes == [("gamma", 7)]
        assert counts["execute"] == 0
        assert raw.execute("SELECT name FROM items WHERE id = 7").fetchone() == ("gamma",)

        assert (
            await settle(mode, adapter.execute_many("INSERT INTO items (id, name) VALUES (?, ?)", []))
        ).rows_affected == 0
        many = await settle(
            mode,
            adapter.execute_many(
                "INSERT INTO items (id, name, payload, flag, ts) VALUES (?, ?, ?, ?, ?)",
                [
                    (10, "x", "{}", True, aware_ts),
                    (11, "y", "{}", False, aware_ts),
                    (12, "z", "{}", True, aware_ts),
                ],
            ),
        )
        assert many.rows_affected == 3

        await settle(
            mode,
            adapter.execute(
                "INSERT INTO items (id, name, payload, flag, ts) VALUES (?, ?, ?, ?, ?)",
                (20, "json-row", {"nested": True}, TypedParameter(True, bool), aware_ts),
            ),
        )
        row = await settle(mode, adapter.select_one("SELECT payload, flag, ts FROM items WHERE id = ?", 20))
        assert row is not None
        assert decode_json(row["payload"]) == {"nested": True}
        assert row["flag"] == 1
        assert row["ts"] == aware_ts.replace(tzinfo=None).isoformat()

        with pytest.raises(UniqueViolationError):
            await settle(mode, adapter.execute("INSERT INTO items (id) VALUES (7) /* DUPLICATE_TRIGGER */"))

        dbapi: Any = (
            AsyncDBAPIConnection("mysql+vertebra_async://localhost/app", driver=native, share_pool=False)
            if mode == "async"
            else SyncDBAPIConnection("mysql+vertebra://localhost/app", driver=native, share_pool=False)
        )
        try:
            cur = dbapi.cursor()
            assert isinstance(cur, CountingAsyncCursor if mode == "async" else _SyncCountingMySQLCursor)
        finally:
            await settle(mode, dbapi.close())
    finally:
        await settle(mode, native.close())


async def test_mysql_session_context_isolation_and_mark_closed(mode: Literal["sync", "async"]) -> None:
    """Verify sync/async MySQL session contexts yield distinct drivers and mark them closed on exit."""
    conn: Any = RecordingAsyncConn() if mode == "async" else RecordingSyncConn()
    cfg_cls: type[Any] = MySQLAsyncConfig if mode == "async" else MySQLSyncConfig
    driver_cls: type[Any] = MySQLAsyncDriver if mode == "async" else MySQLSyncDriver
    cfg = cfg_cls(url="mysql://user:pw@127.0.0.1:3306/appdb", share_pool=False, connection_instance=conn)
    async with (
        enter_context(mode, cfg.provide_session("primary", timeout=5)) as d1,
        enter_context(mode, cfg.provide_session("primary")) as d2,
    ):
        assert d1 is not d2
        assert isinstance(d1, driver_cls) and isinstance(d2, driver_cls)
        assert d1.native_driver is conn and d2.native_driver is conn
    for closed_drv in (d1, d2):
        with pytest.raises(SQLSpecImproperConfigurationError, match="already closed"):
            _ = closed_drv.connection.execute("SELECT 1")


async def test_mysql_reset_session_on_release_and_connection_hooks(mode: Literal["sync", "async"]) -> None:
    """Verify `reset_session_on_release=True` rolls back uncommitted state, runs `RESET CONNECTION`, and invokes hooks."""
    conn: Any = RecordingAsyncConn() if mode == "async" else RecordingSyncConn()
    cfg_cls: type[Any] = MySQLAsyncConfig if mode == "async" else MySQLSyncConfig
    hooks: list[Any] = []
    cfg = cfg_cls(
        url="mysql://user:pw@127.0.0.1:3306/appdb",
        share_pool=False,
        connection_instance=conn,
        reset_session_on_release=True,
        driver_features={"on_connection_create": hooks.append},
    )
    async with enter_context(mode, cfg.provide_session()) as drv:
        await settle(mode, drv.begin())
        assert conn.in_transaction is True
    assert hooks == [conn]
    assert not cast("bool", conn.in_transaction)
    assert "rollback" in conn.tx_events
    assert ("execute", "RESET CONNECTION", None) in conn.calls
    async with enter_context(mode, cfg.provide_connection()) as leased:
        assert cast("object", leased) is conn
    assert len(hooks) == 1
    assert cast("Any", conn).calls.count(("execute", "RESET CONNECTION", None)) == 2


@pytest.mark.parametrize("config_cls", [MySQLSyncConfig, MySQLAsyncConfig])
def test_mysql_replicas_reject_boolean_shorthand(config_cls: type[Any]) -> None:
    """Verify MySQL adapters reject `replicas=True` shorthand with `ImproperConfigurationError`."""
    with pytest.raises(ImproperConfigurationError, match="explicit replica"):
        config_cls(url="mysql://user:pw@127.0.0.1:3306/appdb", replicas=True, share_pool=False)


async def test_mysql_replicas_routing_and_replica_session(mode: Literal["sync", "async"]) -> None:
    """Verify MySQL `replicas=` routes reads to replicas and writes to primary for sync and async configs."""
    conn_cls: type[Any] = RecordingAsyncConn if mode == "async" else RecordingSyncConn
    cfg_cls: type[Any] = MySQLAsyncConfig if mode == "async" else MySQLSyncConfig
    pri_conn = conn_cls(rows=[{"src": "primary"}], columns=["src"])
    rep_conn = conn_cls(rows=[{"src": "replica"}], columns=["src"])
    replicas: Any = (
        ["mysql://user:pw@127.0.0.3:3308/appdb"] if mode == "async" else [{"host": "127.0.0.2", "port": 3307}]
    )
    cfg = cfg_cls(
        url="mysql://user:pw@127.0.0.1:3306/appdb",
        share_pool=False,
        connection_instance=pri_conn,
        replicas=replicas,
    )
    assert cfg.has_replicas is True
    replica_cfg = cfg.replica_groups["default"].specs[0].config
    params = replica_cfg.driver_config.parse_dsn_params_sync()
    assert (params["host"], params["port"]) == (("127.0.0.3", 3308) if mode == "async" else ("127.0.0.2", 3307))
    replica_cfg.connection_instance = cast("Any", rep_conn)

    async with enter_context(mode, cfg.provide_replica_session()) as rep_drv:
        assert await settle(mode, rep_drv.select("SELECT 'replica' AS src")) == [{"src": "replica"}]
    routing = cfg.provide_routing_session()
    assert await settle(mode, routing.select("SELECT src FROM notes")) == [{"src": "replica"}]
    await settle(mode, routing.execute("INSERT INTO notes (id) VALUES (1)"))
    assert any(call[1] == "SELECT src FROM notes" for call in rep_conn.calls)
    assert any(call[1] == "INSERT INTO notes (id) VALUES (1)" for call in pri_conn.calls)


async def test_mysql_session_exit_closes_streams_when_rollback_raises_and_chains_notes(
    mode: Literal["sync", "async"],
) -> None:
    """Verify MySQL session exit closes streams even if rollback raises and chains notes via `add_note`."""
    conn: Any = FailingRollbackAsyncConn() if mode == "async" else FailingRollbackSyncConn()
    cfg_cls: type[Any] = MySQLAsyncConfig if mode == "async" else MySQLSyncConfig
    cfg = cfg_cls(
        url="mysql://user:pw@127.0.0.1:3306/appdb",
        share_pool=False,
        connection_instance=conn,
        reset_session_on_release=True,
    )
    stream = TrackingStream()
    with pytest.raises(ValueError, match="body boom") as exc_info:
        async with enter_context(mode, cfg.provide_session()) as drv:
            drv._register_open_stream(stream)
            await settle(mode, drv.begin())
            raise ValueError("body boom")
    assert stream.closed is True
    assert any(f"{mode} rollback failure" in note for note in (exc_info.value.__notes__ or []))
    with pytest.raises(SQLSpecImproperConfigurationError, match="already closed"):
        _ = drv.connection.execute("SELECT 1")


async def test_mysql_enter_failure_releases_lease_and_marks_driver_closed(mode: Literal["sync", "async"]) -> None:
    """Verify connection/hook/prepare failures during `__enter__`/`__aenter__` release leases and close drivers."""
    events: list[str] = []
    pool_cls: type[Any] = FakeAsyncPool if mode == "async" else FakeSyncPool
    conn_cls: type[Any] = RecordingAsyncConn if mode == "async" else RecordingSyncConn
    cfg_cls: type[Any] = MySQLAsyncConfig if mode == "async" else MySQLSyncConfig

    def _fail_connect(_conn: Any) -> None:
        raise DatabaseConnectionError("Unknown MySQL server host 'bad-host'")

    cfg = cfg_cls(
        url="mysql://user:pw@bad-host:3306/appdb",
        share_pool=False,
        connection_instance=pool_cls(conn_cls, events=events),
        driver_features={"on_connection_create": _fail_connect},
    )
    with pytest.raises(DatabaseConnectionError, match="bad-host"):
        async with enter_context(mode, cfg.provide_session()):
            pass
    assert events == [f"{mode}_acquire", f"{mode}_release"]

    constructed_drivers: list[Any] = []

    def _fail_prepare(self: Any, driver: Any) -> Any:
        _ = self
        constructed_drivers.append(driver)
        raise PermissionDeniedError("Access denied for user 'svc'")

    tracking_cls: Any = type("_TrackingConfig", (cfg_cls,), {"_prepare_driver": _fail_prepare})

    events.clear()
    prepare_cfg = tracking_cls(
        url="mysql://svc:bad@127.0.0.1:3306/appdb",
        share_pool=False,
        connection_instance=pool_cls(conn_cls, events=events),
    )
    with pytest.raises(PermissionDeniedError, match="Access denied"):
        async with enter_context(mode, prepare_cfg.provide_session()):
            pass
    assert events == [f"{mode}_acquire", f"{mode}_release"]
    assert len(constructed_drivers) == 1
    with pytest.raises(SQLSpecImproperConfigurationError, match="already closed"):
        _ = constructed_drivers[0].connection.execute("SELECT 1")


async def test_mssql_core_odbc_rewrites_savepoints_and_stores(mode: Literal["sync", "async"]) -> None:
    """Verify MSSQL ODBC parsing, `@P1` placeholder rewrite, T-SQL savepoints, and store DDL."""
    if mode == "sync":
        built = build_mssql_connection_config(
            connection_config={
                "connection_string": "Server=db.internal,14330;Database=sales;Uid=svc;Pwd=secret;ApplicationIntent=ReadOnly;TrustServerCertificate=yes"
            }
        )
        assert (built.host, built.port, built.database) == ("db.internal", 14330, "sales")
        assert built.read_only_intent is True and built.trust_server_certificate is True
        rewritten, count = rewrite_mssql_placeholders("SELECT '?' AS q, * FROM t WHERE a = ? AND b = $2")
        assert rewritten == "SELECT '?' AS q, * FROM t WHERE a = @P1 AND b = @P2" and count == 2
        assert mssql_quote_bracket_identifier("dbo].users") == "[dbo]].users]"

        cfg = MSSQLSyncConfig(url="mssql://sa:pw@127.0.0.1:1433/app")
        ev_store = MSSQLEventQueueStore(cfg)
        assert ev_store._column_types() == ("NVARCHAR(MAX)", "NVARCHAR(MAX)", "DATETIMEOFFSET(6)")
        assert "IF OBJECT_ID" in ev_store._wrap_create_statement("CREATE TABLE q (id NVARCHAR(64))", "table")
        lit_ddl = MSSQLLitestarStore(cfg)._table_ddl()
        assert "VARBINARY(MAX) NOT NULL" in lit_ddl and "WHERE expires_at IS NOT NULL" in lit_ddl

    conn: Any = RecordingAsyncConn() if mode == "async" else RecordingSyncConn(rows=[{"v": 1}], columns=["v"])
    driver: Any = (MSSQLAsyncDriver if mode == "async" else MSSQLSyncDriver)(conn)
    await settle(mode, driver.create_savepoint(f"sp_{mode}"))
    if mode == "sync":
        driver.release_savepoint(f"sp_{mode}")
    await settle(mode, driver.rollback_to_savepoint(f"sp_{mode}"))
    assert ("execute", f"SAVE TRANSACTION sp_{mode}", None) in conn.calls
    assert ("execute", f"ROLLBACK TRANSACTION sp_{mode}", None) in conn.calls
    assert isinstance(driver.data_dictionary, MSSQLAsyncDataDictionary if mode == "async" else MSSQLSyncDataDictionary)


async def test_mssql_native_cursor_cache_hit_crud_output_error_and_dbapi(mode: Literal["sync", "async"]) -> None:
    """Verify MSSQL SQLSpec cache hit performs one native execute, CRUD/many/OUTPUT/errors, and DB-API cursor."""
    raw = sqlite3.connect(":memory:")
    raw.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
    raw.execute("INSERT INTO items (id, name) VALUES (7, 'alpha')")
    raw.commit()
    cfg = MSSQLConfig(host="127.0.0.1", port=1433, database="app")
    direct_writes: list[tuple[Any, ...]] = []
    counts = {"execute": 0, "fetchall": 0}

    class _SyncCountingMSSQLCursor(CountingSyncCursor):
        def __init__(self) -> None:
            super().__init__(raw.cursor(), counts)

        def execute(self, sql: str, params: Any = None) -> Any:
            if "DUPLICATE_TRIGGER" in sql:
                self._bump("execute")
                raise NativeIntegrityError("Msg 2627, Level 14, State 1: Violation of PRIMARY KEY constraint")
            bound = tuple(params) if params else ()
            if "OUTPUT INSERTED.id" in sql:
                super().execute(sql.replace(" OUTPUT INSERTED.id", "") + " RETURNING id", bound)
                return self
            super().execute(sql, bound)
            return self

        def executemany(self, sql: str, params_seq: Any) -> Any:
            super().executemany(sql, [tuple(row) for row in params_seq])
            return self

    class _SyncFakeMSSQLClient:
        in_transaction: bool = False
        closed: bool = False

        def execute(self, sql: str, params: tuple[Any, ...]) -> int:
            direct_writes.append(params)
            return raw.execute(sql, params).rowcount

        def cursor(self, *, lazy_begin: bool = False) -> _SyncCountingMSSQLCursor:
            _ = lazy_begin
            return _SyncCountingMSSQLCursor()

        def close(self) -> None:
            raw.close()

    class _AsyncFakeMSSQLClient:
        in_transaction: bool = False
        closed: bool = False

        async def execute(self, sql: str, params: tuple[Any, ...]) -> int:
            direct_writes.append(params)
            return raw.execute(sql, params).rowcount

        def cursor(self, *, lazy_begin: bool = False) -> CountingAsyncCursor:
            _ = lazy_begin
            return CountingAsyncCursor(_SyncCountingMSSQLCursor())

        async def close(self) -> None:
            raw.close()

    native: Any = (
        AsyncMSSQLDriver(cfg, client=cast("Any", _AsyncFakeMSSQLClient()))
        if mode == "async"
        else SyncMSSQLDriver(cfg, client=cast("Any", _SyncFakeMSSQLClient()))
    )
    adapter: Any = (
        MSSQLAsyncDriver(native, statement_config=MSSQLAsyncConfig(cfg).statement_config)
        if mode == "async"
        else MSSQLSyncDriver(native, statement_config=MSSQLSyncConfig(cfg).statement_config)
    )
    try:
        assert await settle(mode, adapter.select("SELECT 1 AS a")) == [{"a": 1}]
        assert await settle(mode, adapter.select("SELECT id, name FROM items WHERE id = ?", 7)) == [
            {"id": 7, "name": "alpha"}
        ]
        counts["execute"] = 0
        counts["fetchall"] = 0
        assert await settle(mode, adapter.select("SELECT id, name FROM items WHERE id = ?", 7)) == [
            {"id": 7, "name": "alpha"}
        ]
        assert counts["execute"] == 1 and counts["fetchall"] == 1

        upd = await settle(mode, adapter.execute("UPDATE items SET name = ? WHERE id = ?", ("beta", 7)))
        assert upd.rows_affected == 1
        assert adapter._cache_hit_callables() == (native.execute_with_description, native.execute_dml)
        assert not direct_writes
        counts["execute"] = 0
        cached = await settle(mode, adapter.execute("UPDATE items SET name = ? WHERE id = ?", ("gamma", 7)))
        assert cached.rows_affected == 1
        assert direct_writes == [("gamma", 7)]
        assert counts["execute"] == 0
        assert raw.execute("SELECT name FROM items WHERE id = 7").fetchone() == ("gamma",)

        assert (
            await settle(mode, adapter.execute_many("INSERT INTO items (id, name) VALUES (?, ?)", []))
        ).rows_affected == 0
        many = await settle(
            mode,
            adapter.execute_many("INSERT INTO items (id, name) VALUES (?, ?)", [(10, "x"), (11, "y"), (12, "z")]),
        )
        assert many.rows_affected == 3

        assert await settle(
            mode, adapter.select("INSERT INTO items (id, name) OUTPUT INSERTED.id VALUES (?, ?)", (30, "out-row"))
        ) == [{"id": 30}]

        with pytest.raises(UniqueViolationError):
            await settle(
                mode, adapter.execute("INSERT INTO items (id, name) VALUES (7, 'dup') /* DUPLICATE_TRIGGER */")
            )

        dbapi: Any = (
            AsyncDBAPIConnection("mssql+vertebra_async://localhost/app", driver=native, share_pool=False)
            if mode == "async"
            else SyncDBAPIConnection("mssql+vertebra://localhost/app", driver=native, share_pool=False)
        )
        try:
            cur = dbapi.cursor()
            assert isinstance(cur, CountingAsyncCursor if mode == "async" else _SyncCountingMSSQLCursor)
        finally:
            await settle(mode, dbapi.close())
    finally:
        await settle(mode, native.close())


async def test_mssql_session_context_isolation_streams_and_mark_closed(mode: Literal["sync", "async"]) -> None:
    """Verify sync/async MSSQL session contexts yield distinct drivers, close open streams, and mark closed."""
    conn: Any = RecordingAsyncConn() if mode == "async" else RecordingSyncConn()
    cfg_cls: type[Any] = MSSQLAsyncConfig if mode == "async" else MSSQLSyncConfig
    driver_cls: type[Any] = MSSQLAsyncDriver if mode == "async" else MSSQLSyncDriver
    cfg = cfg_cls(
        url="mssql://sa:test-token-placeholder@127.0.0.1:1433/appdb", share_pool=False, connection_instance=conn
    )
    stream = TrackingStream()
    async with (
        enter_context(mode, cfg.provide_session("primary", timeout=5)) as d1,
        enter_context(mode, cfg.provide_session("primary")) as d2,
    ):
        assert d1 is not d2
        assert isinstance(d1, driver_cls) and isinstance(d2, driver_cls)
        assert d1.native_driver is conn and d2.native_driver is conn
        d1._register_open_stream(stream)
    assert stream.closed is True
    for closed_drv in (d1, d2):
        with pytest.raises(SQLSpecImproperConfigurationError, match="already closed"):
            _ = closed_drv.connection.execute("SELECT 1")


async def test_mssql_reset_session_on_release_and_connection_hooks(mode: Literal["sync", "async"]) -> None:
    """Verify `reset_session_on_release=True` rolls back state, executes `sp_reset_connection`, and runs hooks."""
    conn: Any = RecordingAsyncConn() if mode == "async" else RecordingSyncConn()
    cfg_cls: type[Any] = MSSQLAsyncConfig if mode == "async" else MSSQLSyncConfig
    hooks: list[Any] = []
    cfg = cfg_cls(
        url="mssql://sa:test-token-placeholder@127.0.0.1:1433/appdb",
        share_pool=False,
        connection_instance=conn,
        reset_session_on_release=True,
        driver_features={"on_connection_create": hooks.append},
    )
    async with enter_context(mode, cfg.provide_session()) as drv:
        await settle(mode, drv.begin())
        assert conn.in_transaction is True
    assert hooks == [conn]
    assert not cast("bool", conn.in_transaction)
    assert "rollback" in conn.tx_events
    assert ("execute", "EXEC sp_reset_connection", None) in conn.calls
    async with enter_context(mode, cfg.provide_connection()) as leased:
        assert cast("object", leased) is conn
    assert len(hooks) == 1
    assert cast("Any", conn).calls.count(("execute", "EXEC sp_reset_connection", None)) == 2


@pytest.mark.parametrize("config_cls", [MSSQLSyncConfig, MSSQLAsyncConfig])
def test_mssql_replicas_reject_boolean_shorthand(config_cls: type[Any]) -> None:
    """Verify MSSQL adapters reject `replicas=True` shorthand with `ImproperConfigurationError`."""
    with pytest.raises(ImproperConfigurationError, match="explicit replica"):
        config_cls(
            url="mssql://sa:test-token-placeholder@127.0.0.1:1433/appdb",
            replicas=True,
            share_pool=False,
        )


async def test_mssql_replicas_routing_and_derive_pool(mode: Literal["sync", "async"]) -> None:
    """Verify MSSQL `replicas=` routes reads/writes and `derive_pool` preserves concrete specialization."""
    conn_cls: type[Any] = RecordingAsyncConn if mode == "async" else RecordingSyncConn
    cfg_cls: type[Any] = MSSQLAsyncConfig if mode == "async" else MSSQLSyncConfig
    pri_conn = conn_cls(rows=[{"src": "primary"}], columns=["src"])
    rep_conn = conn_cls(rows=[{"src": "replica"}], columns=["src"])
    hooks: list[Any] = []
    hook = hooks.append
    replicas: Any = (
        ["mssql://sa:test-token-placeholder@127.0.0.3:1435/appdb"]
        if mode == "async"
        else [{"host": "127.0.0.2", "port": 1434}]
    )
    cfg = cfg_cls(
        url="mssql://sa:test-token-placeholder@127.0.0.1:1433/appdb",
        share_pool=False,
        connection_instance=pri_conn,
        reset_session_on_release=True,
        driver_features={"on_connection_create": hook},
        replicas=replicas,
    )
    assert cfg.has_replicas is True
    replica_cfg = cfg.replica_groups["default"].specs[0].config
    assert type(replica_cfg) is cfg_cls
    expected_host, expected_port = ("127.0.0.3", 1435) if mode == "async" else ("127.0.0.2", 1434)
    assert (replica_cfg.driver_config.host, replica_cfg.driver_config.port) == (expected_host, expected_port)
    assert replica_cfg.driver_config.database == "appdb"
    assert replica_cfg.driver_features.get("reset_session_on_release") is True
    assert replica_cfg.driver_features.get("on_connection_create") is hook
    replica_cfg.connection_instance = cast("Any", rep_conn)

    derived = cfg.derive_pool(host="127.0.0.4", port=1436)
    assert type(derived) is cfg_cls
    assert (derived.driver_config.host, derived.driver_config.port) == ("127.0.0.4", 1436)
    assert derived.driver_features.get("reset_session_on_release") is True

    async with enter_context(mode, cfg.provide_replica_session()) as rep_drv:
        assert await settle(mode, rep_drv.select("SELECT 'replica' AS src")) == [{"src": "replica"}]
    routing = cfg.provide_routing_session()
    assert await settle(mode, routing.select("SELECT src FROM notes")) == [{"src": "replica"}]
    await settle(mode, routing.execute("INSERT INTO notes (id) VALUES (1)"))
    assert any(call[1] == "SELECT src FROM notes" for call in rep_conn.calls)
    assert any(call[1] == "INSERT INTO notes (id) VALUES (1)" for call in pri_conn.calls)


async def test_mssql_session_exit_releases_and_rolls_back_on_savepoint_error(mode: Literal["sync", "async"]) -> None:
    """Verify savepoint/session exit errors roll back uncommitted transactions, release leases, and close drivers."""
    events: list[str] = []

    class _FailingReleaseSyncConn(RecordingSyncConn):
        def release_savepoint(self, name: str) -> None:
            _ = name
            raise RuntimeError("savepoint release boom")

    class _FailingReleaseAsyncConn(RecordingAsyncConn):
        async def release_savepoint(self, name: str) -> None:
            _ = name
            raise RuntimeError("savepoint release boom")

    conn: Any = _FailingReleaseAsyncConn() if mode == "async" else _FailingReleaseSyncConn()
    pool_cls: type[Any] = FakeAsyncPool if mode == "async" else FakeSyncPool
    cfg_cls: type[Any] = MSSQLAsyncConfig if mode == "async" else MSSQLSyncConfig
    cfg = cfg_cls(
        url="mssql://sa:test-token-placeholder@127.0.0.1:1433/appdb",
        share_pool=False,
        connection_instance=pool_cls(conn, events=events),
        reset_session_on_release=True,
    )
    with pytest.raises(RuntimeError, match="savepoint release boom"):
        async with enter_context(mode, cfg.provide_session()) as drv:
            await settle(mode, drv.begin())
            await settle(mode, drv.create_savepoint("sp_1"))
            await settle(mode, drv.release_savepoint("sp_1"))
    assert events == [f"{mode}_acquire", f"{mode}_release"]
    assert conn.in_transaction is False
    assert "rollback" in conn.tx_events
    with pytest.raises(SQLSpecImproperConfigurationError, match="already closed"):
        _ = drv.connection.execute("SELECT 1")


@pytest.mark.parametrize(
    ("raw_encrypt", "expected_encryption"),
    [
        (True, "required"),
        (False, "off"),
        ("1", "required"),
        ("0", "off"),
        ("strict", "strict"),
        ("optional", "optional"),
    ],
)
def test_mssql_build_connection_config_coerces_encrypt_and_maps_dict_kwargs(
    raw_encrypt: bool | str,
    expected_encryption: str,
) -> None:
    """`build_connection_config` coerces boolean/string `encrypt` and maps `MSSQLConnectionParams` dict kwargs."""
    cfg = build_mssql_connection_config(
        connection_config={
            "server": "sql.corp.example,14331",
            "db": "analytics",
            "uid": "svc_reader",
            "pwd": "secret-placeholder",
            "encrypt": raw_encrypt,
            "hostname_in_certificate": "cert.corp.example",
            "appname": "reporting-svc",
            "application_intent": "ReadOnly",
            "trust": "yes",
            "min_size": 2,
            "max_size": 8,
        }
    )
    assert cfg.host == "sql.corp.example"
    assert cfg.port == 14331
    assert cfg.database == "analytics"
    assert cfg.user == "svc_reader"
    assert cfg.encryption == expected_encryption
    assert cfg.server_name == "cert.corp.example"
    assert cfg.application_name == "reporting-svc"
    assert cfg.read_only_intent is True
    assert cfg.trust_server_certificate is True
    assert cfg.pool_min_size == 2
    assert cfg.pool_max_size == 8
    assert SQLSpecMSSQLAzureEntraTokenProvider.__name__ == "AzureEntraTokenProvider"


@pytest.mark.parametrize(
    "param_key",
    sorted({*MSSQLConnectionParams.__annotations__, *MSSQLPoolParams.__annotations__}),
)
def test_mssql_sqlspec_param_typeddict_keys_are_not_rejected_as_unknown(param_key: str) -> None:
    """Every key the MSSQL parameter TypedDicts declare reaches value validation instead of the unknown-key error."""
    message = ""
    try:
        MSSQLSyncConfig(
            connection_config={"host": "127.0.0.1", "database": "master", param_key: None},
            share_pool=False,
        )
    except (ImproperConfigurationError, TypeError) as exc:
        message = str(exc)

    assert "parameter(s)" not in message


@pytest.mark.parametrize("config_cls", [MSSQLSyncConfig, MSSQLAsyncConfig])
@pytest.mark.parametrize(
    ("bad_params", "expected_match"),
    [
        ({"authentication": "ActiveDirectoryPassword"}, "ActiveDirectoryPassword"),
        ({"fedauth": "ActiveDirectoryPassword"}, "ActiveDirectoryPassword"),
        (
            {"connection_string": "Server=db.internal;Authentication=ActiveDirectoryPassword;"},
            "AzureEntraTokenProvider",
        ),
        (
            {"connection_string": "Server=db.internal;FedAuth=ActiveDirectoryPassword;"},
            "ActiveDirectoryPassword",
        ),
        ({"authentication": "UnsupportedMode"}, "Unsupported MSSQL authentication"),
        ({"fedauth": "UnknownFedAuth"}, "Unsupported MSSQL fedauth"),
        (
            {"authentication": "ActiveDirectoryDefault", "fedauth": "ActiveDirectoryServicePrincipal"},
            "Conflicting MSSQL",
        ),
        ({"authentication": "SqlPassword", "client_id": "cid"}, "SqlPassword"),
        ({"pool_recycle": 300}, "pool_recycle"),
        ({"unknown_mssql_opt": True}, "unknown_mssql_opt"),
        ({"extra": {"unsupported_nested": 1}}, "unsupported_nested"),
    ],
)
def test_mssql_sqlspec_rejects_unsupported_and_entra_params(
    config_cls: type[Any],
    bad_params: dict[str, Any],
    expected_match: str,
) -> None:
    """`MSSQLSyncConfig` and `MSSQLAsyncConfig` fail loudly on unsupported and Entra ROPC keys."""
    with pytest.raises(ImproperConfigurationError, match=expected_match):
        config_cls(
            connection_config={"host": "127.0.0.1", "database": "master", **bad_params},
            share_pool=False,
        )


@pytest.mark.parametrize("config_cls", [MSSQLSyncConfig, MSSQLAsyncConfig])
@pytest.mark.parametrize(
    ("entra_params", "expected_provider_attrs", "expected_aad_token"),
    [
        (
            {
                "client_id": "cid-placeholder",
                "client_secret": "test-token-placeholder",
                "tenant_id": "contoso.onmicrosoft.com",
            },
            {
                "client_id": "cid-placeholder",
                "client_secret": "test-token-placeholder",
                "tenant_id": "contoso.onmicrosoft.com",
            },
            None,
        ),
        (
            {"fedauth": "ActiveDirectoryDefault"},
            {"scope": "https://database.windows.net/.default"},
            None,
        ),
        (
            {
                "authentication": "ActiveDirectoryServicePrincipal",
                "client_id": "sp-client",
                "client_secret": "test-token-placeholder",
                "tenant_id": "contoso.onmicrosoft.com",
                "authority_host": "https://login.microsoftonline.com",
                "scope": "https://custom.database.windows.net/.default",
            },
            {
                "client_id": "sp-client",
                "tenant_id": "contoso.onmicrosoft.com",
                "authority_host": "https://login.microsoftonline.com",
                "scope": "https://custom.database.windows.net/.default",
            },
            None,
        ),
        (
            {
                "authentication": "ActiveDirectoryWorkloadIdentity",
                "client_id": "wi-client",
                "tenant_id": "contoso.onmicrosoft.com",
                "federated_token_file": "/var/run/secrets/azure/tokens/azure-identity-token",
            },
            {
                "client_id": "wi-client",
                "tenant_id": "contoso.onmicrosoft.com",
                "federated_token_file": "/var/run/secrets/azure/tokens/azure-identity-token",
            },
            None,
        ),
        (
            {
                "fedauth": "ActiveDirectoryManagedIdentity",
                "imds_endpoint": "http://169.254.169.254/metadata/identity/oauth2/token",
                "token_endpoint": "https://login.microsoftonline.com/contoso/oauth2/v2.0/token",
            },
            {
                "imds_endpoint": "http://169.254.169.254/metadata/identity/oauth2/token",
                "token_endpoint": "https://login.microsoftonline.com/contoso/oauth2/v2.0/token",
            },
            None,
        ),
        (
            {"authentication": "ActiveDirectoryInteractive"},
            {"scope": "https://database.windows.net/.default"},
            None,
        ),
        (
            {
                "connection_string": (
                    "Server=127.0.0.1;Database=master;"
                    "Authentication=ActiveDirectoryServicePrincipal;"
                    "tenant_id=contoso.onmicrosoft.com;client_id=odbc-client;"
                    "client_secret=test-token-placeholder;"
                )
            },
            {"tenant_id": "contoso.onmicrosoft.com", "client_id": "odbc-client"},
            None,
        ),
        (
            {"access_token": "test-token-placeholder"},
            None,
            "test-token-placeholder",
        ),
        (
            {"aad_token": "test-token-placeholder"},
            None,
            "test-token-placeholder",
        ),
        (
            {"connection_string": "Server=127.0.0.1;Database=master;access_token=test-token-placeholder;"},
            None,
            "test-token-placeholder",
        ),
    ],
)
def test_mssql_sqlspec_forwards_non_ropc_entra_params(
    config_cls: type[Any],
    entra_params: dict[str, Any],
    expected_provider_attrs: dict[str, Any] | None,
    expected_aad_token: str | None,
) -> None:
    """`MSSQLSyncConfig` and `MSSQLAsyncConfig` forward non-ROPC Entra params and `access_token`."""
    cfg = config_cls(
        connection_config={"host": "127.0.0.1", "database": "master", **entra_params},
        share_pool=False,
    )
    driver_cfg = cfg.driver_config
    assert driver_cfg.aad_token == expected_aad_token
    if expected_provider_attrs is None:
        assert driver_cfg.token_provider is None
    else:
        assert isinstance(driver_cfg.token_provider, SQLSpecMSSQLAzureEntraTokenProvider)
        for attr, expected_val in expected_provider_attrs.items():
            assert getattr(driver_cfg.token_provider, attr) == expected_val


def test_mssql_sqlspec_explicit_token_provider_takes_precedence() -> None:
    """Explicit `token_provider` is preserved without synthesis or `access_token` fallback."""
    explicit = SQLSpecMSSQLAzureEntraTokenProvider(
        fetcher=lambda _scope: ("test-token-placeholder", 9999.0),
    )
    cfg = build_mssql_connection_config(
        connection_config={
            "host": "127.0.0.1",
            "database": "master",
            "token_provider": explicit,
            "access_token": "test-token-placeholder-ignored",
            "client_id": "cid-ignored",
        }
    )
    assert cfg.token_provider == explicit.with_default_scope("https://database.windows.net/.default")
    assert cfg.aad_token is None


@pytest.mark.parametrize("config_cls", [MSSQLSyncConfig, MSSQLAsyncConfig])
@pytest.mark.parametrize(
    ("url", "dict_kwargs", "expected_attrs", "expected_aad_token"),
    [
        (
            "mssql://127.0.0.1:1433/master?authentication=ActiveDirectoryServicePrincipal&tenant_id=url-tenant&client_id=url-client",
            {"client_secret": "test-token-placeholder"},
            {
                "tenant_id": "url-tenant",
                "client_id": "url-client",
                "client_secret": "test-token-placeholder",
            },
            None,
        ),
        (
            "mssql://127.0.0.1:1433/master?authentication=ActiveDirectoryServicePrincipal&tenant_id=url-tenant&client_id=url-client&scope=https://custom.scope/.default",
            {"client_id": "override-client", "client_secret": "test-token-placeholder"},
            {
                "tenant_id": "url-tenant",
                "client_id": "override-client",
                "client_secret": "test-token-placeholder",
                "scope": "https://custom.scope/.default",
            },
            None,
        ),
        (
            "mssql://127.0.0.1:1433/master?tenant_id=url-tenant&authority_host=https://login.microsoftonline.us",
            {"fedauth": "ActiveDirectoryWorkloadIdentity", "client_id": "wi-client"},
            {
                "tenant_id": "url-tenant",
                "client_id": "wi-client",
                "authority_host": "https://login.microsoftonline.us",
            },
            None,
        ),
        (
            "mssql://127.0.0.1:1433/master?aad_token=test-token-placeholder&tenant_id=url-tenant",
            {"client_id": "dict-client"},
            {"tenant_id": "url-tenant", "client_id": "dict-client"},
            "test-token-placeholder",
        ),
    ],
    ids=[
        "url-tenant-client-with-dict-secret",
        "dict-client-overrides-url-client-preserving-tenant-and-scope",
        "url-tenant-authority-with-dict-fedauth-and-client",
        "url-aad-token-and-tenant-with-dict-client",
    ],
)
def test_mssql_sqlspec_merges_url_entra_params_with_dict_kwargs(
    config_cls: type[Any],
    url: str,
    dict_kwargs: dict[str, Any],
    expected_attrs: dict[str, Any],
    expected_aad_token: str | None,
) -> None:
    """Entra URL query params are preserved and overridden selectively by dict kwargs."""
    cfg = config_cls(
        connection_config={"url": url, **dict_kwargs},
        share_pool=False,
    )
    driver_cfg = cfg.driver_config
    assert driver_cfg.aad_token == expected_aad_token
    assert isinstance(driver_cfg.token_provider, SQLSpecMSSQLAzureEntraTokenProvider)
    for attr, expected_val in expected_attrs.items():
        assert getattr(driver_cfg.token_provider, attr) == expected_val


def test_mssql_sqlspec_url_entra_conflict_and_overrides_merge() -> None:
    """Conflicting URL and dict Entra auth modes fail, while `overrides` merges cleanly with URL params."""
    with pytest.raises(ImproperConfigurationError, match="Conflicting MSSQL authentication and fedauth modes"):
        build_mssql_connection_config(
            connection_config={
                "url": "mssql://127.0.0.1:1433/master?fedauth=ActiveDirectoryDefault",
                "authentication": "ActiveDirectoryServicePrincipal",
            }
        )

    merged_cfg = build_mssql_connection_config(
        connection_config={
            "url": "mssql://127.0.0.1:1433/master?tenant_id=url-tenant&client_id=url-client",
        },
        overrides={"client_id": "override-client", "client_secret": "test-token-placeholder"},
    )
    assert isinstance(merged_cfg.token_provider, SQLSpecMSSQLAzureEntraTokenProvider)
    assert merged_cfg.token_provider.tenant_id == "url-tenant"
    assert merged_cfg.token_provider.client_id == "override-client"
    assert merged_cfg.token_provider.client_secret == "test-token-placeholder"


@pytest.mark.parametrize(
    "ca_pem_value",
    [
        "-----BEGIN CERTIFICATE-----\nMIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8A\n-----END CERTIFICATE-----\n",
        b"-----BEGIN CERTIFICATE-----\nMIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8A\n-----END CERTIFICATE-----\n",
    ],
)
@pytest.mark.parametrize("via", ["connection_config", "overrides", "sync_config", "async_config"])
def test_mssql_sqlspec_forwards_ca_pem(ca_pem_value: str | bytes, via: str) -> None:
    """`build_connection_config` and SQLSpec MSSQL configs forward `str` and `bytes` `ca_pem`."""
    expected_bytes = ca_pem_value.encode("utf-8") if isinstance(ca_pem_value, str) else ca_pem_value
    if via == "connection_config":
        cfg = build_mssql_connection_config(
            connection_config={"host": "127.0.0.1", "database": "master", "ca_pem": ca_pem_value}
        )
    elif via == "overrides":
        cfg = build_mssql_connection_config(
            connection_config={"host": "127.0.0.1", "database": "master"},
            overrides={"ca_pem": ca_pem_value},
        )
    elif via == "sync_config":
        cfg = MSSQLSyncConfig(
            connection_config={"host": "127.0.0.1", "database": "master", "ca_pem": ca_pem_value},
            share_pool=False,
        ).driver_config
    else:
        cfg = MSSQLAsyncConfig(
            connection_config={"host": "127.0.0.1", "database": "master", "ca_pem": ca_pem_value},
            share_pool=False,
        ).driver_config

    assert cfg.ca_pem == expected_bytes


async def test_mssql_driver_apply_tenant_predicate(mode: Literal["sync", "async"]) -> None:
    """MSSQL sync and async drivers bind sp_set_session_context and return the tenant predicate."""
    scope = TenantScopeConfig(setting_name="tenant_ctx", tenant_column="org_id", parameter_cast="UNIQUEIDENTIFIER")
    default_predicate = TenantPredicate(tenant_value="tenant-42")
    scoped_predicate = TenantPredicate(table_alias="o", tenant_value="org-9", config=scope)
    bad_predicate = TenantPredicate(tenant_value="tenant-x", config=TenantScopeConfig(setting_name="bad\x00key"))

    conn: Any = RecordingAsyncConn() if mode == "async" else RecordingSyncConn()
    driver: Any = (MSSQLAsyncDriver if mode == "async" else MSSQLSyncDriver)(conn)
    assert await settle(mode, driver.apply_tenant_predicate(default_predicate)) == "tenant_id = ?"
    assert (
        await settle(mode, driver.apply_tenant_predicate(scoped_predicate)) == "o.org_id = CAST(? AS UNIQUEIDENTIFIER)"
    )
    assert conn.calls == [
        (
            "execute",
            "EXEC sys.sp_set_session_context @key = ?, @value = ?, @read_only = ?",
            ("app.tenant_id", "tenant-42", 1),
        ),
        ("execute", "EXEC sys.sp_set_session_context @key = ?, @value = ?, @read_only = ?", ("tenant_ctx", "org-9", 1)),
    ]
    with pytest.raises(ImproperConfigurationError):
        await settle(mode, driver.apply_tenant_predicate(bad_predicate))
    assert len(conn.calls) == 2


def test_mssql_session_context_and_tenant_predicate_helpers() -> None:
    """Verify build_session_context_sql and build_tenant_predicate_sql validation and rendering."""
    scope = TenantScopeConfig(
        setting_name="app'tenant",
        tenant_column="org_id",
        parameter_cast="UNIQUEIDENTIFIER",
    )
    sql, binds = build_session_context_sql("t-1", scope, read_only=False)
    assert sql == "EXEC sys.sp_set_session_context @key = ?, @value = ?, @read_only = ?"
    assert binds == ("app'tenant", "t-1", 0)

    predicate = TenantPredicate(table_alias="o", tenant_value="t-1", config=scope)
    assert build_tenant_predicate_sql(predicate, placeholder="@P1") == "o.org_id = CAST(@P1 AS UNIQUEIDENTIFIER)"
    assert (
        build_tenant_predicate_sql(predicate, use_session_context=True)
        == "o.org_id = CAST(SESSION_CONTEXT(N'app''tenant') AS UNIQUEIDENTIFIER)"
    )
    plain = TenantPredicate(tenant_value="t-1")
    assert (
        build_tenant_predicate_sql(plain, use_session_context=True) == "tenant_id = SESSION_CONTEXT(N'app.tenant_id')"
    )


@pytest.mark.parametrize("bad_key", ["", "   ", "k" * 129, "bad\x00key"])
def test_mssql_session_context_rejects_invalid_setting_name(bad_key: str) -> None:
    """Reject empty, whitespace, oversized, and NUL-byte session context keys."""
    scope = TenantScopeConfig(setting_name=bad_key)
    with pytest.raises(ImproperConfigurationError):
        build_session_context_sql("tenant-1", scope)
    with pytest.raises(ImproperConfigurationError):
        build_tenant_predicate_sql(TenantPredicate(tenant_value="tenant-1", config=scope), use_session_context=True)


_TEST_CA_PEM = (
    "-----BEGIN CERTIFICATE-----\n"
    "MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAtestplaceholder\n"
    "-----END CERTIFICATE-----\n"
)


class _AttrError(Exception):
    """Test exception carrying optional Db2 ``sqlstate`` and ``sqlcode`` attributes."""

    def __init__(
        self,
        message: str,
        *,
        sqlstate: str | None = None,
        sqlcode: int | None = None,
    ) -> None:
        super().__init__(message)
        if sqlstate is not None:
            self.sqlstate = sqlstate
        if sqlcode is not None:
            self.sqlcode = sqlcode


class _ResetHookSyncConn(RecordingSyncConn):
    """Sync recording double exposing a ``reset_session()`` hook."""

    def __init__(self, *, fail_reset: bool = False) -> None:
        super().__init__()
        self.reset_calls = 0
        self._fail_reset = fail_reset

    def reset_session(self) -> None:
        self.reset_calls += 1
        if self._fail_reset:
            msg = "sync reset failed"
            raise RuntimeError(msg)


class _ResetHookAsyncConn(RecordingAsyncConn):
    """Async recording double exposing a ``reset_session()`` hook."""

    def __init__(self, *, fail_reset: bool = False) -> None:
        super().__init__()
        self.reset_calls = 0
        self._fail_reset = fail_reset

    async def reset_session(self) -> None:
        self.reset_calls += 1
        if self._fail_reset:
            msg = "async reset failed"
            raise RuntimeError(msg)


def _sample_token_provider() -> bytes:
    return b"test-token-placeholder"


def test_db2_driver_profile_supported_styles() -> None:
    """Verify Db2 driver profile supported parameter styles."""
    profile = db2_driver_profile()
    assert profile.supported_execution_styles == frozenset({ParameterStyle.QMARK})
    assert profile.supported_styles == frozenset(
        {ParameterStyle.QMARK, ParameterStyle.NAMED_COLON, ParameterStyle.NAMED_PYFORMAT}
    )


def test_db2_build_connection_config_urls_odbc_aliases_and_errors() -> None:
    """Verify URL, ODBC, alias, extra flattening, broker injection, and error validation."""
    plain = build_db2_connection_config(
        connection_config={"url": "db2://db2inst1:test-token-placeholder@db2.internal:50000/appdb"}
    )
    assert isinstance(plain, DB2Config)
    assert plain.host == "db2.internal"
    assert plain.port == 50000
    assert plain.database == "appdb"
    assert plain.user == "db2inst1"
    assert plain.effective_tls_enabled is False

    secure = build_db2_connection_config(
        connection_config={"url": "db2s://db2inst1:test-token-placeholder@db2.internal:50001/appdb"},
        overrides={"ssl_server_certificate": _TEST_CA_PEM},
    )
    assert secure.effective_tls_enabled is True
    assert secure.port == 50001
    assert secure.ca_pem == _TEST_CA_PEM.encode("utf-8")

    odbc = build_db2_connection_config(
        connection_config={
            "connection_string": (
                "DATABASE=SALES;HOSTNAME=odbc.internal;PORT=50002;"
                "UID=svc;PWD=test-token-placeholder;SECURITY=SSL;CURRENTSCHEMA=APP;"
            ),
            "hostname": "explicit.internal",
            "connect_timeout": 4.5,
            "extra": {"application_name": "billing-worker"},
            "driver": "ignored",
            "share_pool": False,
        },
        driver_features={"reset_session_on_release": True},
        broker="broker-placeholder",
    )
    assert odbc.database == "SALES"
    assert odbc.host == "explicit.internal"
    assert odbc.port == 50002
    assert odbc.user == "svc"
    assert odbc.password == "test-token-placeholder"
    assert odbc.security == "SSL"
    assert odbc.current_schema == "APP"
    assert odbc.connect_timeout_ms == 4500
    assert odbc.application_name == "billing-worker"
    assert cast("Any", odbc.broker) == "broker-placeholder"

    aliased = build_db2_connection_config(
        connection_config={
            "hostname": "alias.internal",
            "database": "aliasdb",
            "uid": "aliasuser",
            "pwd": "test-token-placeholder",
        }
    )
    assert aliased.host == "alias.internal"
    assert aliased.user == "aliasuser"
    assert aliased.password == "test-token-placeholder"

    override_aliases = build_db2_connection_config(
        connection_config={"host": "a", "database": "d1", "user": "u1"},
        overrides={"hostname": "b", "dbname": "d2", "username": "u2"},
    )
    assert override_aliases.host == "b"
    assert override_aliases.database == "d2"
    assert override_aliases.user == "u2"

    override_dsn = build_db2_connection_config(
        connection_config={"url": "db2://a.internal:50000/d1"},
        overrides={"dsn": "db2://b.internal:50001/d2"},
    )
    assert override_dsn.host == "b.internal"
    assert override_dsn.port == 50001
    assert override_dsn.database == "d2"

    with pytest.raises(ImproperConfigurationError, match="Unsupported DB2 pool/connection parameter"):
        build_db2_connection_config(connection_config={"unknown_param": 123})

    with pytest.raises(ImproperConfigurationError, match="extra"):
        build_db2_connection_config(connection_config={"extra": "not-a-mapping"})

    with pytest.raises(ImproperConfigurationError):
        build_db2_connection_config(connection_config={"host": "", "database": "appdb"})


@pytest.mark.parametrize(
    ("raw_name", "expected_split", "expected_ref"),
    [
        ("orders", (None, "ORDERS"), '"ORDERS"'),
        ("sales.orders", ("SALES", "ORDERS"), '"SALES"."ORDERS"'),
        ('"MixedSchema"."MixedTable"', ("MixedSchema", "MixedTable"), '"MixedSchema"."MixedTable"'),
        ('app."MixedTable"', ("APP", "MixedTable"), '"APP"."MixedTable"'),
        ('"My""Schema".items', ('My"Schema', "ITEMS"), '"My""Schema"."ITEMS"'),
    ],
)
def test_db2_identifier_and_value_helpers(
    raw_name: str,
    expected_split: tuple[str | None, str],
    expected_ref: str,
) -> None:
    """Verify Db2 identifier upper-folding, quoted case preservation, and value helpers."""
    assert split_db2_table_name(raw_name) == expected_split
    assert db2_table_ref(raw_name) == expected_ref


@pytest.mark.parametrize(
    "invalid_name",
    ["   ", "app.", '"App".', "a.b.c", '"a"."b"."c"', ".app", "app..tbl"],
)
def test_db2_split_table_name_rejects_malformed_identifiers(invalid_name: str) -> None:
    """Reject empty, trailing-dot, leading-dot, and >2-part Db2 identifiers."""
    with pytest.raises(ImproperConfigurationError):
        split_db2_table_name(invalid_name)


def test_db2_misc_value_helpers_and_empty_table_rejection() -> None:
    """Verify quoting, SQL literal escaping, UTC normalization, row extraction, and missing table check."""
    with pytest.raises(ImproperConfigurationError, match="Table name must not be empty"):
        split_db2_table_name("   ")

    assert quote_db2_identifier('a"b') == '"a""b"'
    assert db2_escape_sql_literal("O'Reilly") == "O''Reilly"

    naive = datetime(2026, 1, 2, 3, 4, 5)
    assert ensure_utc(naive) == datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
    offset_dt = datetime(2026, 1, 2, 5, 4, 5, tzinfo=timezone(timedelta(hours=2)))
    assert ensure_utc(offset_dt) == datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
    assert ensure_utc("2026-01-02T03:04:05+00:00") == datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)

    assert db2_row_value({"ID": 7}, "id", 0) == 7
    assert db2_row_value(("alpha", "beta"), "second", 1) == "beta"

    assert is_db2_table_missing(_AttrError("missing", sqlstate="42704")) is True
    assert is_db2_table_missing(_AttrError("SQL0204N table not defined")) is True
    assert is_db2_table_missing(RuntimeError("unrelated")) is False
    assert extract_db2_sqlcode(RuntimeError("SQL30081N communication error")) == -30081
    assert extract_db2_sqlcode(RuntimeError("SQL30082N security error")) == -30082


def test_db2_data_dictionary_and_typed_dicts() -> None:
    """Verify Db2 data dictionary inheritance and TypedDict key definitions."""
    sync_dd = DB2SyncDataDictionary()
    async_dd = DB2AsyncDataDictionary()
    assert sync_dd.dialect == "db2"
    assert async_dd.dialect == "db2"
    assert isinstance(sync_dd, UpstreamDb2SyncDataDictionary)
    assert isinstance(async_dd, UpstreamDb2AsyncDataDictionary)
    assert Db2VersionInfo is not None

    assert "current_schema" in DB2ConnectionParams.__annotations__
    assert "token_provider" in DB2ConnectionParams.__annotations__
    assert "pool_max_size" in DB2PoolParams.__annotations__
    assert "reset_session_on_release" in DB2DriverFeatures.__annotations__


async def test_db2_connection_context_rollback_reset_and_exceptions(mode: Literal["sync", "async"]) -> None:
    """Verify sync and async connection contexts roll back, reset schema or hook, and preserve primary errors."""
    rec_cls: type[Any] = RecordingAsyncConn if mode == "async" else RecordingSyncConn
    reset_cls: type[Any] = _ResetHookAsyncConn if mode == "async" else _ResetHookSyncConn
    pool_cls: type[Any] = FakeAsyncPool if mode == "async" else FakeSyncPool
    cfg_cls: type[Any] = DB2AsyncConfig if mode == "async" else DB2SyncConfig
    ctx_cls: type[Any] = DB2AsyncConnectionContext if mode == "async" else DB2SyncConnectionContext
    dsn = "db2://db2inst1:test-token-placeholder@127.0.0.1:50000/appdb"

    conn_default = rec_cls()
    await settle(mode, conn_default.begin())
    cfg_default = cfg_cls(dsn, connection_instance=pool_cls(conn_default), reset_session_on_release=True)
    async with enter_context(mode, ctx_cls(cfg_default)) as acquired:
        assert cast("Any", acquired) is conn_default
    assert "rollback" in conn_default.tx_events
    assert ("execute", "SET CURRENT SCHEMA = USER", None) in conn_default.calls

    conn_schema = rec_cls()
    cfg_schema = cfg_cls(
        f"{dsn}?current_schema=APP_SCHEMA",
        connection_instance=pool_cls(conn_schema),
        reset_session_on_release=True,
    )
    async with enter_context(mode, ctx_cls(cfg_schema)):
        pass
    assert ("execute", 'SET CURRENT SCHEMA = "APP_SCHEMA"', None) in conn_schema.calls

    hook_conn = reset_cls()
    cfg_hook = cfg_cls(dsn, connection_instance=pool_cls(hook_conn), reset_session_on_release=True)
    async with enter_context(mode, ctx_cls(cfg_hook)):
        pass
    assert hook_conn.reset_calls == 1
    assert not any("SET CURRENT SCHEMA" in call[1] for call in hook_conn.calls)

    failing_conn = reset_cls(fail_reset=True)
    cfg_fail = cfg_cls(dsn, connection_instance=pool_cls(failing_conn), reset_session_on_release=True)
    with pytest.raises(ValueError, match="primary failure") as exc_info:
        async with enter_context(mode, ctx_cls(cfg_fail)):
            raise ValueError("primary failure")
    assert any(f"{mode} reset failed" in note for note in getattr(exc_info.value, "__notes__", []))


async def test_db2_driver_queries_savepoints_transactions_and_raw_json(mode: Literal["sync", "async"]) -> None:
    """Verify sync and async Db2 drivers execute queries, transactions, savepoints, and raw JSON projection."""
    rec_cls: type[Any] = RecordingAsyncConn if mode == "async" else RecordingSyncConn
    sp_cls: type[Any] = SavepointAsyncConn if mode == "async" else SavepointSyncConn
    driver_cls: type[Any] = DB2AsyncDriver if mode == "async" else DB2SyncDriver
    dd_cls: type[Any] = DB2AsyncDataDictionary if mode == "async" else DB2SyncDataDictionary

    conn = rec_cls(rows=[{"id": 1, "name": "alice"}], columns=["id", "name"])
    driver = driver_cls(conn)
    assert driver.dialect == "db2"
    assert isinstance(driver.data_dictionary, dd_cls)
    assert driver.data_dictionary is driver.data_dictionary

    row = await settle(mode, driver.select_one("SELECT id, name FROM users WHERE id = ?", (1,)))
    assert row == {"id": 1, "name": "alice"}

    batch_res = await settle(mode, driver.execute_many("INSERT INTO users (id) VALUES (?)", [(1,), (2,)]))
    assert batch_res.rows_affected == 2

    await settle(mode, driver.begin())
    await settle(mode, driver.create_savepoint("sp_one"))
    await settle(mode, driver.rollback_to_savepoint("sp_one"))
    await settle(mode, driver.release_savepoint("sp_one"))
    await settle(mode, driver.commit())
    await settle(mode, driver.begin())
    await settle(mode, driver.rollback())
    assert conn.tx_events == ["begin", "commit", "begin", "rollback"]
    assert ("execute", "SAVEPOINT sp_one ON ROLLBACK RETAIN CURSORS", None) in conn.calls
    assert ("execute", "ROLLBACK TO SAVEPOINT sp_one", None) in conn.calls
    assert ("execute", "RELEASE SAVEPOINT sp_one", None) in conn.calls

    with pytest.raises(TransactionError):
        await settle(mode, driver.create_savepoint("bad; DROP TABLE users"))

    native_sp_conn = sp_cls()
    native_driver = driver_cls(native_sp_conn)
    await settle(mode, native_driver.create_savepoint("sp_native"))
    await settle(mode, native_driver.rollback_to_savepoint("sp_native"))
    await settle(mode, native_driver.release_savepoint("sp_native"))
    assert native_sp_conn.savepoints == [
        ("savepoint", "sp_native"),
        ("rollback", "sp_native"),
        ("release", "sp_native"),
    ]

    assert isinstance(driver._map_exception(_AttrError("dup", sqlstate="23505")), UniqueViolationError)
    assert isinstance(driver._map_exception(ConnectionFailure("lost")), DatabaseConnectionError)

    raw_kwargs: dict[str, Any] = {"rows": [{"payload": '{"ok": true}'}], "columns": ["payload"]}
    if mode == "sync":
        raw_kwargs["scalar"] = '{"ok": true}'
    raw_driver = driver_cls(rec_cls(**raw_kwargs))
    raw_resp = await settle(mode, raw_driver.select_raw_json_value("SELECT payload FROM docs WHERE id = ?", (1,)))
    assert raw_resp is not None
    assert raw_resp.body == b'{"ok": true}'


def test_db2_config_construction_derive_pool_replicas_and_sync_lifecycle() -> None:
    """Verify DB2SyncConfig construction, derive_pool preservation, replica parsing, and session lifecycle."""
    from_url = DB2SyncConfig("db2://db2inst1:test-token-placeholder@primary.internal:50000/appdb")
    assert from_url.driver_config.host == "primary.internal"
    assert from_url.driver_config.database == "appdb"

    from_odbc = DB2SyncConfig("DATABASE=SALES;HOSTNAME=odbc.internal;PORT=50002;UID=svc;PWD=test-token-placeholder;")
    assert from_odbc.driver_config.host == "odbc.internal"
    assert from_odbc.driver_config.port == 50002
    assert from_odbc.driver_config.database == "SALES"

    from_dict = DB2SyncConfig({"host": "dict.internal", "database": "dictdb"}, min_size=2, max_size=8)
    assert from_dict.driver_config.host == "dict.internal"
    assert from_dict.driver_config.pool_min_size == 2
    assert from_dict.driver_config.pool_max_size == 8

    explicit = DB2Config(
        host="primary.internal",
        port=50001,
        database="appdb",
        security="kerberos+ssl",
        ca_pem=_TEST_CA_PEM.encode("utf-8"),
        token_provider=_sample_token_provider,
    )
    hook_calls: list[Any] = []
    on_create = hook_calls.append
    parent = DB2SyncConfig(
        explicit,
        driver_features={
            "on_connection_create": on_create,
            "reset_session_on_release": True,
        },
        replicas=["db2s://replica1.internal:50001/appdb"],
    )
    assert parent.has_replicas is True
    default_replicas = parent.replica_groups["default"].configs
    assert len(default_replicas) == 1
    replica_cfg = default_replicas[0]
    assert replica_cfg.driver_config.host == "replica1.internal"
    assert replica_cfg.driver_config.ca_pem == _TEST_CA_PEM.encode("utf-8")
    assert replica_cfg.driver_config.security == "kerberos+ssl"
    assert replica_cfg.driver_config.token_provider is _sample_token_provider

    derived = parent.derive_pool(host="replica2.internal", driver_features_overrides={"enable_events": True})
    assert derived.driver_config.host == "replica2.internal"
    assert derived.driver_config.ca_pem == _TEST_CA_PEM.encode("utf-8")
    assert derived.driver_config.security == "kerberos+ssl"
    assert derived.driver_config.token_provider is _sample_token_provider
    assert derived.driver_features["reset_session_on_release"] is True
    assert derived.driver_features["on_connection_create"] is on_create
    assert "enable_events" not in parent.driver_features

    derived_pool_only = parent.derive_pool(pool_max_size=20)
    assert derived_pool_only.driver_config.host == "primary.internal"
    assert derived_pool_only.driver_config.port == 50001
    assert derived_pool_only.driver_config.database == "appdb"
    assert derived_pool_only.driver_config.security == "kerberos+ssl"
    assert derived_pool_only.driver_config.ca_pem == _TEST_CA_PEM.encode("utf-8")
    assert derived_pool_only.driver_config.token_provider is _sample_token_provider
    assert derived_pool_only.driver_config.pool_max_size == 20

    prod_cfg = DB2SyncConfig(
        DB2Config(
            host="db2.prod",
            port=50001,
            database="appdb",
            security="ssl",
            ca_pem=_TEST_CA_PEM.encode("utf-8"),
        )
    )
    prod_derived = prod_cfg.derive_pool(pool_max_size=20)
    assert prod_derived.driver_config.host == "db2.prod"
    assert prod_derived.driver_config.port == 50001
    assert prod_derived.driver_config.database == "appdb"
    assert prod_derived.driver_config.security == "ssl"
    assert prod_derived.driver_config.ca_pem == _TEST_CA_PEM.encode("utf-8")
    assert prod_derived.driver_config.pool_max_size == 20

    with pytest.raises(ImproperConfigurationError):
        DB2SyncConfig("db2://127.0.0.1:50000/appdb", replicas=True)
    with pytest.raises(ImproperConfigurationError, match="empty"):
        DB2SyncConfig("db2://127.0.0.1:50000/appdb", replicas=["   "])
    with pytest.raises(ImproperConfigurationError, match="db2://"):
        DB2SyncConfig("db2://127.0.0.1:50000/appdb", replicas=["postgres://replica:5432/appdb"])

    ns = parent.get_signature_namespace()
    assert ns["DB2Config"] is DB2Config
    assert ns["SyncDB2Driver"] is SyncDB2Driver
    assert ns["DB2SyncDriver"] is DB2SyncDriver
    assert ns["DB2SyncConnectionContext"] is DB2SyncConnectionContext
    assert ns["DB2SyncSessionContext"] is DB2SyncSessionContext
    assert ns["DB2ConnectionParams"] is DB2ConnectionParams
    assert ns["DB2PoolParams"] is DB2PoolParams
    assert ns["DB2DriverFeatures"] is DB2DriverFeatures

    conn = RecordingSyncConn(rows=[{"v": 42}], columns=["v"])
    live_cfg = DB2SyncConfig(
        "db2://127.0.0.1:50000/appdb",
        connection_instance=FakeSyncPool(conn),
    )
    with live_cfg.provide_connection() as raw:
        assert cast("Any", raw) is conn
    with live_cfg.provide_session() as session:
        assert isinstance(session, DB2SyncDriver)
        assert session.select_one("SELECT 42 AS v") == {"v": 42}


async def test_db2_async_config_lifecycle_and_signature_namespace() -> None:
    """Verify DB2AsyncConfig provide_connection, provide_session, and signature namespace."""
    conn = RecordingAsyncConn(rows=[{"v": 99}], columns=["v"])
    cfg = DB2AsyncConfig(
        "db2://db2inst1:test-token-placeholder@127.0.0.1:50000/appdb",
        connection_instance=FakeAsyncPool(conn),
        replicas=["replica.internal:50000/appdb"],
    )
    assert cfg.has_replicas is True
    async_replicas = cfg.replica_groups["default"].configs
    assert len(async_replicas) == 1
    assert async_replicas[0].driver_config.host == "replica.internal"

    ns = cfg.get_signature_namespace()
    assert ns["DB2Config"] is DB2Config
    assert ns["AsyncDB2Driver"] is AsyncDB2Driver
    assert ns["DB2AsyncDriver"] is DB2AsyncDriver
    assert ns["DB2AsyncConnectionContext"] is DB2AsyncConnectionContext
    assert ns["DB2AsyncSessionContext"] is DB2AsyncSessionContext

    async with cfg.provide_connection() as raw:
        assert cast("Any", raw) is conn
    async with cfg.provide_session() as session:
        assert isinstance(session, DB2AsyncDriver)
        assert await session.select_one("SELECT 99 AS v") == {"v": 99}


_DUMMY_PEM = b"-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n"


_DUMMY_KEY_PEM = b"-----BEGIN PRIVATE KEY-----\nMIIB\n-----END PRIVATE KEY-----\n"


class _FakeAsyncDictionaryDriver:
    """Async driver double returning canned catalog rows for ``SybaseAsyncDataDictionary`` tests."""

    def __init__(self) -> None:
        self.version_calls: int = 0
        self.select_calls: list[tuple[str, dict[str, Any]]] = []

    async def select_one_or_none(self, sql: Any, **kwargs: Any) -> dict[str, Any] | None:
        _ = sql, kwargs
        self.version_calls += 1
        return {"version": "Adaptive Server Enterprise/16.0 SP04 PL02/EBF 30000"}

    async def select(self, sql: Any, **kwargs: Any) -> list[dict[str, Any]]:
        text = str(sql)
        self.select_calls.append((text, dict(kwargs)))
        schema_type = kwargs.get("schema_type")
        if schema_type is not None:
            if "sysreferences" in text.lower() or "tables" in text.lower() or len(self.select_calls) == 1:
                return [
                    {"schema_name": "dbo", "table_name": "orders", "table_type": "TABLE"},
                    {"schema_name": "dbo", "table_name": "users", "table_type": "TABLE"},
                ]
            return [
                {"schema_name": "dbo", "table_name": "users", "table_type": "TABLE"},
                {"schema_name": "dbo", "table_name": "active_users", "table_type": "VIEW"},
            ]
        if "sysreferences" in text.lower():
            return [
                {
                    "schema_name": "dbo",
                    "constraint_name": "fk_orders_user",
                    "table_name": "orders",
                    "column_name": "user_id",
                    "referenced_schema": "dbo",
                    "referenced_table": "users",
                    "referenced_column": "id",
                }
            ]
        if "syscolumns" in text.lower():
            return [
                {
                    "table_name": "users",
                    "column_name": "id",
                    "data_type": "int",
                    "is_nullable": "NO",
                    "column_default": None,
                }
            ]
        if "sysindexes" in text.lower():
            return [
                {
                    "table_name": "users",
                    "index_name": "pk_users",
                    "column_name": "id",
                    "is_unique": True,
                    "is_primary": True,
                }
            ]
        return []


class _SyncPingAndResetConn(RecordingSyncConn):
    """Sync connection double supporting ping, optional reset_session hook, and failure injection."""

    def __init__(
        self,
        *,
        with_reset_hook: bool = False,
        fail_rollback: bool = False,
        fail_reset: bool = False,
    ) -> None:
        super().__init__(rows=[{"id": 1, "name": "alpha"}], columns=["id", "name"])
        self._client: object = object()
        self.ping_count: int = 0
        self.reset_calls: int = 0
        self._fail_rollback = fail_rollback
        self._fail_reset = fail_reset
        if with_reset_hook:
            self.reset_session = self._do_reset_session

    def _do_reset_session(self) -> None:
        self.reset_calls += 1
        if self._fail_reset:
            msg = "reset hook failed"
            raise RuntimeError(msg)

    def ping(self) -> bool:
        self.ping_count += 1
        return True

    def rollback(self) -> None:
        if self._fail_rollback:
            msg = "rollback failed"
            raise RuntimeError(msg)
        super().rollback()

    def execute(self, sql: str, parameters: Any = None, **kwargs: Any) -> int:
        if self._fail_reset and sql == "SET ROWCOUNT 0":
            msg = "reset sql failed"
            raise RuntimeError(msg)
        return super().execute(sql, parameters, **kwargs)


class _AsyncPingAndResetConn(RecordingAsyncConn):
    """Async connection double supporting ping, optional reset_session hook, and failure injection."""

    def __init__(self, *, with_reset_hook: bool = False, fail_rollback: bool = False, fail_reset: bool = False) -> None:
        super().__init__(rows=[{"id": 1, "name": "alpha"}], columns=["id", "name"])
        self._client: object = object()
        self.ping_count = self.reset_calls = 0
        self._fail_rollback, self._fail_reset = fail_rollback, fail_reset
        if with_reset_hook:
            self.reset_session = self._do_reset_session

    async def _do_reset_session(self) -> None:
        self.reset_calls += 1
        if self._fail_reset:
            raise RuntimeError("async reset hook failed")

    async def ping(self) -> bool:
        self.ping_count += 1
        return True

    async def rollback(self) -> None:
        if self._fail_rollback:
            raise RuntimeError("async rollback failed")
        await super().rollback()

    async def execute(self, sql: str, parameters: Any = None, **kwargs: Any) -> int:
        if self._fail_reset and sql == "SET ROWCOUNT 0":
            raise RuntimeError("async reset sql failed")
        return await super().execute(sql, parameters, **kwargs)


def test_sybase_driver_profile_and_placeholders() -> None:
    """Verify Sybase sybase_driver_profile supported styles and placeholder rewriting."""
    profile = sybase_driver_profile()
    assert profile.supported_execution_styles == frozenset({ParameterStyle.QMARK})
    assert profile.supported_styles == {
        ParameterStyle.QMARK,
        ParameterStyle.NAMED_COLON,
        ParameterStyle.NAMED_PYFORMAT,
        ParameterStyle.POSITIONAL_PYFORMAT,
    }
    rewritten, count = rewrite_sybase_placeholders("SELECT '?' AS q, * FROM items WHERE a = :a AND b = ?")
    assert rewritten == "SELECT '?' AS q, * FROM items WHERE a = ? AND b = ?"
    assert count == 2


def test_sybase_build_connection_config_urls_aliases_broker_and_validation() -> None:
    """Verify build_sybase_connection_config handles URLs, aliases, extra flattening, broker, and TLS rules."""
    broker_sentinel = object()
    cfg = build_sybase_connection_config(
        connection_config={
            "url": "sybases://sa:test-token-placeholder@db.internal:5001/sales",
            "share_pool": True,
            "driver": "sybase",
            "extra": {"charset": "iso_1", "statement_cache_size": 64},
        },
        driver_features={"reset_session_on_release": True},
        broker=broker_sentinel,
        overrides={"connect_timeout": 2.5},
    )
    assert isinstance(cfg, SybaseConfig)
    assert cfg.host == "db.internal"
    assert cfg.port == 5001
    assert cfg.database == "sales"
    assert cfg.user == "sa"
    assert cfg.password == "test-token-placeholder"
    assert cfg.tls_mode == "verify-full"
    assert cfg.charset == "iso_1"
    assert cfg.statement_cache_capacity == 64
    assert cfg.connect_timeout_ms == 2500
    assert cfg.broker is broker_sentinel

    aliased = build_sybase_connection_config(
        connection_config={
            "server": "ase-host.local:5010",
            "uid": "app_user",
            "pwd": "test-token-placeholder",
            "db": "analytics",
            "timeout": 4,
        }
    )
    assert aliased.host == "ase-host.local"
    assert aliased.port == 5010
    assert aliased.user == "app_user"
    assert aliased.password == "test-token-placeholder"
    assert aliased.database == "analytics"
    assert aliased.connect_timeout_ms == 4000

    plain_url = build_sybase_connection_config(connection_config={"dsn": "sybase://127.0.0.1:5000/master"})
    assert plain_url.tls_mode == "disable"

    str_pem_cfg = build_sybase_connection_config(
        connection_config={
            "host": "ase-host.local",
            "database": "analytics",
            "ca_pem": _DUMMY_PEM.decode("utf-8"),
        }
    )
    assert str_pem_cfg.ca_pem == _DUMMY_PEM

    with pytest.raises(ImproperConfigurationError, match="Unsupported Sybase pool/connection parameter"):
        build_sybase_connection_config(connection_config={"nonexistent_option": 123})

    with pytest.raises(ImproperConfigurationError, match="extra"):
        build_sybase_connection_config(connection_config={"extra": "not-a-mapping"})

    with pytest.raises(ImproperConfigurationError, match="strict"):
        build_sybase_connection_config(connection_config={"tls_profile": "strict", "tls_mode": "disable"})

    with pytest.raises(ImproperConfigurationError, match="mTLS"):
        build_sybase_connection_config(connection_config={"client_cert_pem": _DUMMY_PEM})


def test_sybase_identifier_and_value_helpers() -> None:
    """Verify bracket quoting, schema splitting, UTC normalization, and row extraction."""
    assert sybase_quote_bracket_identifier("dbo].users") == "[dbo]].users]"
    assert sybase_quote_bracket_identifier("[orders]") == "[orders]"
    assert sybase_quote_bracket_identifier('"a]]b"') == "[a]]]]b]"
    assert sybase_quote_bracket_identifier('[a""b]') == '[a""b]'
    assert sybase_quote_bracket_identifier("[a]]b]") == "[a]]b]"
    assert sybase_escape_sql_literal("O'Brien") == "O''Brien"
    assert sybase_split_schema_and_table("users") == ("dbo", "users")
    assert sybase_split_schema_and_table("sales.orders") == ("sales", "orders")
    assert sybase_split_schema_and_table("[sales].[orders]") == ("sales", "orders")
    assert sybase_table_ref("sales.orders") == "[sales].[orders]"

    with pytest.raises(ImproperConfigurationError, match="empty"):
        sybase_split_schema_and_table("   ")
    with pytest.raises(ValueError, match="at most 2 parts"):
        sybase_split_schema_and_table("db.dbo.users")

    naive = datetime(2026, 1, 15, 12, 0, 0)
    assert ensure_utc(naive) == datetime(2026, 1, 15, 12, 0, 0, tzinfo=UTC)
    offset_dt = datetime(2026, 1, 15, 14, 0, 0, tzinfo=timezone(timedelta(hours=2)))
    assert ensure_utc(offset_dt) == datetime(2026, 1, 15, 12, 0, 0, tzinfo=UTC)
    assert ensure_utc("2026-01-15T12:00:00") == datetime(2026, 1, 15, 12, 0, 0, tzinfo=UTC)

    assert sybase_row_value({"ID": 7}, "id", 0) == 7
    assert sybase_row_value((10, 20), "second", 1) == 20
    assert is_sybase_table_missing(RuntimeError(f"Msg {SYBASE_TABLE_NOT_FOUND_ERROR}: items not found")) is True
    assert is_sybase_table_missing(RuntimeError("items not found. Specify owner.objectname")) is True
    assert is_sybase_table_missing(RuntimeError("Msg 102: syntax error")) is False


def test_sybase_extract_error_number_from_errno_attribute() -> None:
    """Verify extract_sybase_error_number prefers numeric errno attributes."""

    class _ErrWithErrno(Exception):
        errno = 2601

    assert extract_sybase_error_number(_ErrWithErrno("dup")) == 2601
    assert isinstance(map_sybase_exception(_ErrWithErrno("dup")), UniqueViolationError)
    varchar_err = RuntimeError("Msg 2601, Level 14: Duplicate key in VARCHAR(102)")
    assert extract_sybase_error_number(varchar_err) == 2601
    assert isinstance(map_sybase_exception(varchar_err), UniqueViolationError)
    paren_first = RuntimeError("(2627, 'Unique violation in VARCHAR(102)')")
    assert extract_sybase_error_number(paren_first) == 2627


async def test_sybase_data_dictionaries() -> None:
    """Verify sync and async Sybase data dictionaries expose dialect metadata and async catalog queries."""
    sync_dd = SybaseSyncDataDictionary()
    async_dd = SybaseAsyncDataDictionary()
    assert sync_dd.dialect == "sybase"
    assert async_dd.dialect == "sybase"
    assert sync_dd.list_available_features() == async_dd.list_available_features()
    assert len(async_dd.list_available_features()) > 0

    fake_driver = _FakeAsyncDictionaryDriver()
    typed_driver = cast("Any", fake_driver)

    assert await async_dd.get_optimal_type(typed_driver, "text") == sync_dd.get_optimal_type(typed_driver, "text")
    caps = await async_dd.get_metadata_capabilities(typed_driver)
    assert caps.dialect == "sybase"

    version = await async_dd.get_version(typed_driver)
    assert isinstance(version, SybaseVersionInfo)
    assert version.major == 16
    assert await async_dd.get_version(typed_driver) is version
    assert fake_driver.version_calls == 1

    flag = await async_dd.get_feature_flag(typed_driver, async_dd.list_available_features()[0])
    assert isinstance(flag, bool)

    tables = await async_dd.get_tables(typed_driver, schema="dbo")
    table_names = [row.get("table_name") for row in tables]
    assert table_names.index("users") < table_names.index("orders")
    assert "active_users" in table_names

    columns = await async_dd.get_columns(typed_driver, table="users", schema="dbo")
    assert len(columns) == 1
    assert columns[0].get("column_name") == "id"

    indexes = await async_dd.get_indexes(typed_driver, table="users", schema="dbo")
    assert len(indexes) == 1
    assert indexes[0].get("index_name") == "pk_users"

    fks = await async_dd.get_foreign_keys(typed_driver, table="orders", schema="dbo")
    assert len(fks) == 1
    assert fks[0].referenced_table == "users"


@pytest.mark.parametrize("with_reset_hook", [False, True])
async def test_sybase_connection_context_rollback_reset_and_error_propagation(
    mode: Literal["sync", "async"],
    with_reset_hook: bool,
) -> None:
    """Verify Sybase sync/async connection contexts roll back open txns, reset sessions, and preserve primary errors."""
    conn_cls: type[Any] = _SyncPingAndResetConn if mode == "sync" else _AsyncPingAndResetConn
    cfg_cls: type[Any] = SybaseSyncConfig if mode == "sync" else SybaseAsyncConfig
    ctx_cls: type[Any] = SybaseSyncConnectionContext if mode == "sync" else SybaseAsyncConnectionContext

    conn = conn_cls(with_reset_hook=with_reset_hook)
    cfg = cfg_cls(connection_instance=conn, driver_features={"reset_session_on_release": True})
    async with enter_context(mode, ctx_cls(cfg)) as acquired:
        assert cast("Any", acquired) is conn
        await settle(mode, conn.begin())

    assert "rollback" in conn.tx_events
    if with_reset_hook:
        assert conn.reset_calls == 1
        assert ("execute", "SET ROWCOUNT 0", None) not in conn.calls
    else:
        assert ("execute", "SET ROWCOUNT 0", None) in conn.calls

    failing_conn = conn_cls(with_reset_hook=with_reset_hook, fail_rollback=True, fail_reset=True)
    failing_cfg = cfg_cls(connection_instance=failing_conn, driver_features={"reset_session_on_release": True})
    with pytest.raises(ValueError, match="primary failure") as exc_info:
        async with enter_context(mode, ctx_cls(failing_cfg)):
            await settle(mode, failing_conn.begin())
            raise ValueError("primary failure")
    assert exc_info.value.__notes__

    reset_only_conn = conn_cls(with_reset_hook=with_reset_hook, fail_reset=True)
    reset_only_cfg = cfg_cls(connection_instance=reset_only_conn, driver_features={"reset_session_on_release": True})
    with pytest.raises(RuntimeError, match="reset"):
        async with enter_context(mode, ctx_cls(reset_only_cfg)):
            pass


async def test_sybase_driver_queries_transactions_savepoints_and_errors(mode: Literal["sync", "async"]) -> None:
    """Verify Sybase sync/async drivers execute queries, transactions, ASE savepoints, and exception mapping."""
    conn: Any = (
        RecordingSyncConn(rows=[{"id": 1, "name": "alpha"}], columns=["id", "name"])
        if mode == "sync"
        else RecordingAsyncConn(rows=[{"id": 1, "name": "alpha"}], columns=["id", "name"])
    )
    driver: Any = SybaseSyncDriver(conn) if mode == "sync" else SybaseAsyncDriver(conn)
    assert driver.dialect == "sybase"
    assert isinstance(driver.data_dictionary, SybaseSyncDataDictionary if mode == "sync" else SybaseAsyncDataDictionary)

    row = await settle(mode, driver.select_one("SELECT id, name FROM users WHERE id = ?", 1))
    assert row == {"id": 1, "name": "alpha"}

    many_res = await settle(
        mode, driver.execute_many("INSERT INTO users (id, name) VALUES (?, ?)", [(2, "beta"), (3, "gamma")])
    )
    assert many_res.rows_affected == 2

    await settle(mode, driver.begin())
    await settle(mode, driver.create_savepoint("sp_one"))
    await settle(mode, driver.release_savepoint("sp_one"))
    await settle(mode, driver.rollback_to_savepoint("sp_one"))
    await settle(mode, driver.commit())
    await settle(mode, driver.begin())
    await settle(mode, driver.rollback())
    assert conn.tx_events == ["begin", "commit", "begin", "rollback"]
    assert ("execute", "SAVE TRANSACTION sp_one", None) in conn.calls
    assert ("execute", "ROLLBACK TRANSACTION sp_one", None) in conn.calls

    with pytest.raises(SQLSpecError):
        await settle(mode, driver.create_savepoint("bad name; DROP TABLE users"))

    native_conn: Any = SavepointSyncConn() if mode == "sync" else SavepointAsyncConn()
    native_driver: Any = SybaseSyncDriver(native_conn) if mode == "sync" else SybaseAsyncDriver(native_conn)
    await settle(mode, native_driver.create_savepoint("sp_native"))
    await settle(mode, native_driver.release_savepoint("sp_native"))
    await settle(mode, native_driver.rollback_to_savepoint("sp_native"))
    assert native_conn.savepoints == [
        ("savepoint", "sp_native"),
        ("release", "sp_native"),
        ("rollback", "sp_native"),
    ]

    if mode == "sync":

        class _FailingSyncConn(RecordingSyncConn):
            def execute(self, sql: str, parameters: Any = None, **kwargs: Any) -> int:
                _ = sql, parameters, kwargs
                raise RuntimeError("Msg 2601: Cannot insert duplicate key row")

        with pytest.raises(UniqueViolationError):
            SybaseSyncDriver(_FailingSyncConn()).execute("INSERT INTO users (id) VALUES (?)", 1)
    else:

        class _FailingAsyncConn(RecordingAsyncConn):
            async def execute(self, sql: str, parameters: Any = None, **kwargs: Any) -> int:
                _ = sql, parameters, kwargs
                raise RuntimeError("Msg 1205: Deadlock detected")

        with pytest.raises(DeadlockError):
            await SybaseAsyncDriver(_FailingAsyncConn()).execute("UPDATE users SET name = ? WHERE id = ?", ("x", 1))


@pytest.mark.parametrize("config_cls", [SybaseSyncConfig, SybaseAsyncConfig])
def test_sybase_config_init_derive_pool_tls_replicas_and_namespace(
    config_cls: type[SybaseSyncConfig] | type[SybaseAsyncConfig],
) -> None:
    """Verify SybaseSyncConfig and SybaseAsyncConfig init, TLS preservation on derive_pool, replicas, and namespace."""
    params: SybaseConnectionParams = {
        "host": "ase-primary.internal",
        "port": 5000,
        "database": "app",
        "user": "svc",
        "password": "test-token-placeholder",
        "tls_mode": "verify-full",
        "tls_profile": "strict",
        "ca_pem": _DUMMY_PEM,
        "client_cert_pem": _DUMMY_PEM,
        "client_key_pem": _DUMMY_KEY_PEM,
        "server_name": "ase.internal",
    }
    cfg = config_cls(
        params,
        min_size=2,
        max_size=8,
        driver_features={"reset_session_on_release": True},
    )
    assert cfg.driver_config.host == "ase-primary.internal"
    assert cfg.driver_config.tls_mode == "verify-full"
    assert cfg.driver_config.tls_profile == "strict"
    assert cfg.driver_config.ca_pem == _DUMMY_PEM

    derived = cfg.derive_pool(host="ase-replica.internal")
    assert derived.driver_config.host == "ase-replica.internal"
    assert derived.driver_config.port == 5000
    assert derived.driver_config.database == "app"
    assert derived.driver_config.tls_mode == "verify-full"
    assert derived.driver_config.tls_profile == "strict"
    assert derived.driver_config.ca_pem == _DUMMY_PEM
    assert derived.driver_config.client_cert_pem == _DUMMY_PEM
    assert derived.driver_config.client_key_pem == _DUMMY_KEY_PEM
    assert derived.driver_config.server_name == "ase.internal"
    assert derived.driver_features["reset_session_on_release"] is True

    derived_mutated = cfg.derive_pool(driver_features_overrides={"reset_session_on_release": False})
    assert derived_mutated.driver_features["reset_session_on_release"] is False
    assert cfg.driver_features["reset_session_on_release"] is True

    derived_url = cfg.derive_pool(url="sybase://ase-url-replica.internal:5001/app_ro")
    assert derived_url.driver_config.host == "ase-url-replica.internal"
    assert derived_url.driver_config.port == 5001
    assert derived_url.driver_config.database == "app_ro"
    assert derived_url.driver_config.user == "svc"
    assert derived_url.driver_config.password == "test-token-placeholder"
    assert derived_url.driver_config.tls_mode == "verify-full"
    assert derived_url.driver_config.tls_profile == "strict"
    assert derived_url.driver_config.ca_pem == _DUMMY_PEM
    assert derived_url.driver_config.client_cert_pem == _DUMMY_PEM
    assert derived_url.driver_config.client_key_pem == _DUMMY_KEY_PEM
    assert derived_url.driver_config.server_name == "ase.internal"

    derived_url_override = cfg.derive_pool(
        url="sybase://other:other-token-placeholder@ase-url2.internal:5002/other_db?tls_mode=disable&tls_profile=compatible"
    )
    assert derived_url_override.driver_config.user == "other"
    assert derived_url_override.driver_config.password == "other-token-placeholder"
    assert derived_url_override.driver_config.tls_mode == "disable"
    assert derived_url_override.driver_config.tls_profile == "compatible"
    assert derived_url_override.driver_config.ca_pem == _DUMMY_PEM

    url_cfg = config_cls("sybases://sa:test-token-placeholder@db.internal:5000/master")
    assert url_cfg.driver_config.tls_mode == "verify-full"

    replica_cfg = config_cls(
        "sybase://sa:test-token-placeholder@primary:5000/app",
        replicas=["replica1:5000/app", "sybases://sa:test-token-placeholder@replica2:5001/app"],
    )
    assert replica_cfg.has_replicas is True
    replicas = replica_cfg.replica_groups["default"].configs
    assert len(replicas) == 2
    assert replicas[0].driver_config.host == "replica1"
    assert replicas[0].driver_config.user == "sa"
    assert replicas[0].driver_config.password == "test-token-placeholder"
    assert replicas[1].driver_config.tls_mode == "verify-full"

    explicit_instance_cfg = config_cls(
        SybaseConfig(
            host="ase-obj.internal",
            port=5000,
            database="app",
            user="svc",
            password="test-token-placeholder",
            tls_mode="verify-full",
            ca_pem=_DUMMY_PEM,
        )
    )
    derived_obj = explicit_instance_cfg.derive_pool(query_timeout_ms=12_000)
    assert derived_obj.driver_config.host == "ase-obj.internal"
    assert derived_obj.driver_config.ca_pem == _DUMMY_PEM
    assert derived_obj.driver_config.query_timeout_ms == 12_000

    with pytest.raises(ImproperConfigurationError):
        config_cls("sybase://sa:test-token-placeholder@primary:5000/app", replicas=True)

    with pytest.raises(ImproperConfigurationError, match="empty"):
        config_cls("sybase://sa:test-token-placeholder@primary:5000/app", replicas=["   "])

    with pytest.raises(ImproperConfigurationError, match="sybase://"):
        config_cls("sybase://sa:test-token-placeholder@primary:5000/app", replicas=["mssql://replica:1433/app"])

    ns = cfg.get_signature_namespace()
    assert ns["SybaseConnectionParams"] is SybaseConnectionParams
    assert ns["SybaseDriverFeatures"] is SybaseDriverFeatures
    assert ns["SybasePoolParams"] is SybasePoolParams
    assert ns["SybaseConfig"] is SybaseConfig
    if config_cls is SybaseSyncConfig:
        assert ns["SyncSybaseDriver"] is SyncSybaseDriver
        assert ns["SybaseSyncDriver"] is SybaseSyncDriver
        assert ns["SybaseSyncConnectionContext"] is SybaseSyncConnectionContext
        assert ns["SybaseSyncSessionContext"] is SybaseSyncSessionContext
    else:
        assert ns["AsyncSybaseDriver"] is AsyncSybaseDriver
        assert ns["SybaseAsyncDriver"] is SybaseAsyncDriver
        assert ns["SybaseAsyncConnectionContext"] is SybaseAsyncConnectionContext
        assert ns["SybaseAsyncSessionContext"] is SybaseAsyncSessionContext


async def test_sybase_config_provide_connection_and_session_lifecycle(mode: Literal["sync", "async"]) -> None:
    """Verify provide_connection yields native driver for ping and provide_session cleans up on exit."""
    conn_cls: type[Any] = _AsyncPingAndResetConn if mode == "async" else _SyncPingAndResetConn
    cfg_cls: type[Any] = SybaseAsyncConfig if mode == "async" else SybaseSyncConfig
    driver_cls: type[Any] = SybaseAsyncDriver if mode == "async" else SybaseSyncDriver

    conn = conn_cls()
    cfg = cfg_cls(connection_instance=conn, driver_features={"reset_session_on_release": True})
    async with enter_context(mode, cfg.provide_connection()) as acquired:
        assert cast("Any", acquired) is conn
        assert await settle(mode, acquired.ping()) is True
    assert conn.ping_count == 1
    assert ("execute", "SET ROWCOUNT 0", None) in conn.calls

    conn.calls.clear()
    async with enter_context(mode, cfg.provide_session()) as session:
        assert isinstance(session, driver_cls)
        assert await settle(mode, session.select_one("SELECT id, name FROM users")) == {"id": 1, "name": "alpha"}
    assert ("execute", "SET ROWCOUNT 0", None) in conn.calls


async def test_sybase_connection_context_connects_unconnected_driver_on_first_acquire(
    mode: Literal["sync", "async"],
) -> None:
    """Verify sync and async Sybase connection contexts call connect() once when _client is None."""

    class _LazySyncDriver:
        def __init__(self) -> None:
            self._client: object | None = None
            self._closed: bool = False
            self.connect_calls: int = 0

        def connect(self) -> "_LazySyncDriver":
            self.connect_calls += 1
            self._client = object()
            return self

    class _LazyAsyncDriver:
        def __init__(self) -> None:
            self._client: object | None = None
            self._closed: bool = False
            self.connect_calls: int = 0

        async def connect(self) -> "_LazyAsyncDriver":
            self.connect_calls += 1
            self._client = object()
            return self

    driver: Any = _LazyAsyncDriver() if mode == "async" else _LazySyncDriver()
    cfg_cls: type[Any] = SybaseAsyncConfig if mode == "async" else SybaseSyncConfig
    cfg = cfg_cls(connection_instance=driver)
    async with enter_context(mode, cfg.provide_connection()):
        pass
    async with enter_context(mode, cfg.provide_connection()):
        pass
    assert driver.connect_calls == 1


@pytest.mark.parametrize("dd_cls", [SybaseSyncDataDictionary, SybaseAsyncDataDictionary])
@pytest.mark.parametrize(
    ("category", "operation", "expects_join_rewrite"),
    [
        ("version", "current", False),
        ("tables", "by_schema", False),
        ("tables", "all_by_schema", False),
        ("columns", "by_table", True),
        ("columns", "by_schema", True),
        ("indexes", "by_table", True),
        ("indexes", "by_schema", True),
        ("foreign_keys", "by_table", True),
        ("foreign_keys", "by_schema", True),
    ],
)
def test_sybase_data_dictionary_normalizes_queries_for_sap_ase(
    dd_cls: type[SybaseSyncDataDictionary | SybaseAsyncDataDictionary],
    category: str,
    operation: str,
    expects_join_rewrite: bool,
) -> None:
    """Verify Sybase data dictionary rewrites CROSS JOIN clauses and strips trailing semicolons for SAP ASE."""
    dd = dd_cls()
    sql_text = dd.get_query_text(category, operation)
    query = dd.get_query(category, operation)
    assert "CROSS JOIN" not in sql_text.upper()
    assert "CROSS JOIN" not in query.raw_sql.upper()
    assert " AS level" not in sql_text
    assert " AS level" not in query.raw_sql
    assert not sql_text.rstrip().endswith(";")
    assert not query.raw_sql.rstrip().endswith(";")
    if category == "tables":
        assert "AS [level]" in sql_text
        assert "AS [level]" in query.raw_sql
    if expects_join_rewrite:
        assert "ON 1 = 1" in sql_text
        assert "ON 1 = 1" in query.raw_sql


@pytest.mark.parametrize(
    ("sql_text", "expected_sql"),
    [
        (
            "SELECT * FROM sysindexes i CROSS JOIN (SELECT db_id() AS id) k",
            "SELECT * FROM sysindexes i JOIN (SELECT db_id() AS id) k ON 1 = 1",
        ),
        (
            "SELECT * FROM a CROSS JOIN (SELECT COALESCE(db_id(), 1) AS id, ')' AS p) k WHERE k.id > 0",
            "SELECT * FROM a JOIN (SELECT COALESCE(db_id(), 1) AS id, ')' AS p) k ON 1 = 1 WHERE k.id > 0",
        ),
        (
            "SELECT * FROM a CROSS JOIN (SELECT 'foo''bar)' AS tag) t1 CROSS JOIN (SELECT (1 + (2)) AS n) t2",
            "SELECT * FROM a JOIN (SELECT 'foo''bar)' AS tag) t1 ON 1 = 1 JOIN (SELECT (1 + (2)) AS n) t2 ON 1 = 1",
        ),
        (
            "SELECT 'CROSS JOIN (SELECT 1) x' AS note FROM a",
            "SELECT 'CROSS JOIN (SELECT 1) x' AS note FROM a",
        ),
        (
            "SELECT * FROM a CROSS JOIN (SELECT * FROM b CROSS JOIN (SELECT 1) inner_k) outer_k",
            "SELECT * FROM a JOIN (SELECT * FROM b JOIN (SELECT 1) inner_k ON 1 = 1) outer_k ON 1 = 1",
        ),
        (
            "SELECT * FROM a CROSS JOIN (unclosed",
            "SELECT * FROM a CROSS JOIN (unclosed",
        ),
    ],
)
def test_sybase_rewrite_cross_joins_handles_nested_parens_and_literals(
    sql_text: str,
    expected_sql: str,
) -> None:
    """Verify balanced-paren CROSS JOIN rewriting handles nesting, string literals, and unclosed parens."""
    assert _rewrite_sybase_cross_joins(sql_text) == expected_sql


class FakeDataDictionaryDriver:
    """Minimal sync driver double returning pattern-matched rows for data-dictionary tests."""

    def __init__(
        self,
        responses: dict[str, Any] | None = None,
        *,
        version: str | None = "15.4.0",
        one_row: dict[str, Any] | None = None,
    ) -> None:
        self.responses: dict[str, Any] = dict(responses or {})
        self.version = version
        self._one_row = dict(one_row) if one_row is not None else {"catalog_name": "main", "schema_name": "analytics"}
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def select_value_or_none(self, sql: Any, **kwargs: Any) -> Any:
        """Record call and return the configured server version."""
        self.calls.append((str(sql), dict(kwargs)))
        return self.version

    def select_one_or_none(self, sql: Any, **kwargs: Any) -> dict[str, Any] | None:
        """Record call and return the configured single-row metadata dict."""
        self.calls.append((str(sql), dict(kwargs)))
        return dict(self._one_row)

    def select(self, sql: Any, **kwargs: Any) -> list[Any]:
        """Record call and return the first pattern-matched response list or raise configured error."""
        text = str(sql)
        self.calls.append((text, dict(kwargs)))
        for key, value in self.responses.items():
            if key in text:
                if isinstance(value, Exception):
                    raise value
                return list(value)
        return []


class FakeAsyncDataDictionaryDriver:
    """Minimal async driver double returning pattern-matched rows for async data-dictionary tests."""

    def __init__(
        self,
        responses: dict[str, Any] | None = None,
        *,
        version: str | None = "15.4.0",
        one_row: dict[str, Any] | None = None,
    ) -> None:
        self._sync = FakeDataDictionaryDriver(responses, version=version, one_row=one_row)

    @property
    def responses(self) -> dict[str, Any]:
        """Return configured pattern-to-response mapping."""
        return self._sync.responses

    @property
    def version(self) -> str | None:
        """Return configured server version string."""
        return self._sync.version

    @property
    def calls(self) -> list[tuple[str, dict[str, Any]]]:
        """Return recorded query calls."""
        return self._sync.calls

    async def select_value_or_none(self, sql: Any, **kwargs: Any) -> Any:
        """Record async call and return the configured server version."""
        return self._sync.select_value_or_none(sql, **kwargs)

    async def select_one_or_none(self, sql: Any, **kwargs: Any) -> dict[str, Any] | None:
        """Record async call and return the configured single-row metadata dict."""
        return self._sync.select_one_or_none(sql, **kwargs)

    async def select(self, sql: Any, **kwargs: Any) -> list[Any]:
        """Record async call and return the first pattern-matched response list or raise configured error."""
        return self._sync.select(sql, **kwargs)


class _ItemRecord(msgspec.Struct):
    """Typed record used to verify Databricks SQLSpec schema decoding."""

    id: int
    name: str


class _ErrorWithMeta(Exception):
    """Test exception carrying optional Databricks error class and HTTP status."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        error_class: str | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.error_class = error_class


class _DatabricksSyncConnDouble(RecordingSyncConn):
    """Recording sync double supporting native Arrow and optional REST begin rejection."""

    def __init__(
        self,
        *,
        rows: list[dict[str, Any]] | None = None,
        columns: list[str] | None = None,
        stateless_rest: bool = False,
        fail_execute: Exception | None = None,
    ) -> None:
        super().__init__(rows=rows, columns=columns)
        self.stateless_rest = stateless_rest
        self.fail_execute = fail_execute
        self.arrow_calls: list[tuple[str, Any]] = []

    def begin(self) -> None:
        if self.stateless_rest:
            msg = "Databricks transactions are not supported in stateless REST mode"
            raise NotSupportedError(msg)
        super().begin()

    def execute_with_description(
        self,
        sql: str,
        parameters: Any = None,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        if self.fail_execute is not None:
            raise self.fail_execute
        return super().execute_with_description(sql, parameters, **kwargs)

    def select_to_arrow(self, sql: str, parameters: Any = None, **kwargs: Any) -> ArrowCursor:
        _ = kwargs
        self.arrow_calls.append((sql, parameters))
        cols = self.columns or (list(self.rows[0].keys()) if self.rows else ["id", "name"])
        tuple_rows = [tuple(row[col] for col in cols) for row in self.rows]
        return ArrowCursor.from_rows(tuple_rows, columns=cols, threshold_rows=1)


class _DatabricksAsyncConnDouble(RecordingAsyncConn):
    """Recording async double supporting native Arrow and optional REST begin rejection."""

    def __init__(
        self,
        *,
        rows: list[dict[str, Any]] | None = None,
        columns: list[str] | None = None,
        stateless_rest: bool = False,
        fail_execute: Exception | None = None,
    ) -> None:
        super().__init__(rows=rows, columns=columns)
        self.stateless_rest = stateless_rest
        self.fail_execute = fail_execute
        self.arrow_calls: list[tuple[str, Any]] = []

    async def begin(self) -> None:
        if self.stateless_rest:
            msg = "Databricks transactions are not supported in stateless REST mode"
            raise NotSupportedError(msg)
        await super().begin()

    async def execute_with_description(
        self,
        sql: str,
        parameters: Any = None,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        if self.fail_execute is not None:
            raise self.fail_execute
        return await super().execute_with_description(sql, parameters, **kwargs)

    async def select_to_arrow(self, sql: str, parameters: Any = None, **kwargs: Any) -> ArrowCursor:
        _ = kwargs
        self.arrow_calls.append((sql, parameters))
        cols = self.columns or (list(self.rows[0].keys()) if self.rows else ["id", "name"])
        tuple_rows = [tuple(row[col] for col in cols) for row in self.rows]
        return ArrowCursor.from_rows(tuple_rows, columns=cols, threshold_rows=1)


def test_databricks_driver_profile_supported_styles() -> None:
    """Verify Databricks parameter profile supported styles and native list expansion flag."""
    profile = databricks_driver_profile()
    assert profile.supported_execution_styles == frozenset({ParameterStyle.QMARK})
    assert profile.supported_styles == frozenset(
        {ParameterStyle.QMARK, ParameterStyle.NAMED_COLON, ParameterStyle.NAMED_PYFORMAT}
    )
    assert profile.default_dialect == "databricks"
    assert profile.has_native_list_expansion is False


def test_databricks_build_connection_config_urls_aliases_and_errors() -> None:
    """Verify `build_databricks_connection_config` normalizes URLs, aliases, extra maps, brokers, and rejects unknowns."""
    broker_sentinel = object()
    from_url_cfg = build_databricks_connection_config(
        connection_config={
            "url": "databricks://test-token-placeholder@adb-123.azuredatabricks.net/main/analytics?warehouse_id=wh1",
            "dsn": "databricks://ignored@other.example.com/x/y",
            "share_pool": True,
            "min_size": 1,
            "max_size": 4,
            "driver": "databricks",
        },
        driver_features={"enable_events": True},
        broker=broker_sentinel,
        overrides={"schema": "reporting"},
    )
    assert from_url_cfg.host == "https://adb-123.azuredatabricks.net"
    assert from_url_cfg.token == "test-token-placeholder"
    assert from_url_cfg.warehouse_id == "wh1"
    assert from_url_cfg.catalog == "main"
    assert from_url_cfg.schema == "reporting"
    assert from_url_cfg.broker is broker_sentinel

    def token_fn() -> str:
        return "test-token-placeholder"

    alias_cfg = build_databricks_connection_config(
        connection_config={
            "server_hostname": "ws.cloud.databricks.com",
            "access_token": "test-token-placeholder",
            "credentials_provider": token_fn,
            "extra": {"warehouse_id": "wh2", "catalog": "prod"},
        }
    )
    assert alias_cfg.host == "ws.cloud.databricks.com"
    assert alias_cfg.token == "test-token-placeholder"
    assert alias_cfg.token_provider is token_fn
    assert alias_cfg.warehouse_id == "wh2"
    assert alias_cfg.catalog == "prod"

    pem_bytes = b"-----BEGIN CERTIFICATE-----\ntest\n-----END CERTIFICATE-----\n"
    str_pem_cfg = build_databricks_connection_config(
        connection_config={
            "host": "ws.cloud.databricks.com",
            "warehouse_id": "wh2",
            "ca_pem": pem_bytes.decode("utf-8"),
        }
    )
    assert str_pem_cfg.ca_pem == pem_bytes

    with pytest.raises(ImproperConfigurationError, match="extra"):
        build_databricks_connection_config(connection_config={"extra": "not-a-mapping"})

    with pytest.raises(ImproperConfigurationError, match="Unsupported Databricks pool/connection parameter"):
        build_databricks_connection_config(connection_config={"host": "ws.example.com", "bogus_opt": 1})


@pytest.mark.parametrize(
    ("raw_name", "expected"),
    [
        ("events", (None, None, "events")),
        ("analytics.events", (None, "analytics", "events")),
        ("main.analytics.events", ("main", "analytics", "events")),
        ("`main`.`analytics`.`events`", ("main", "analytics", "events")),
        ("`my..table`", (None, None, "my..table")),
        ("`main`.`my..table`", (None, "main", "my..table")),
    ],
)
def test_databricks_split_table_name_valid(raw_name: str, expected: tuple[str | None, str | None, str]) -> None:
    """Verify 1-, 2-, and 3-part Unity Catalog table name splitting."""
    assert split_databricks_table_name(raw_name) == expected


@pytest.mark.parametrize(
    "bad_name",
    [
        "",
        "   ",
        "a.b.c.d",
        "main..events",
        ".events",
        "events.",
        "main. .events",
        "` `.events",
        "main\x00events",
        "main\nevents",
        "main\x1fevents",
        "main\x7fevents",
    ],
)
def test_databricks_split_table_name_rejects_invalid(bad_name: str) -> None:
    """Verify empty, malformed, control-char, or >3-segment table identifiers raise `ImproperConfigurationError`."""
    with pytest.raises(ImproperConfigurationError):
        split_databricks_table_name(bad_name)


@pytest.mark.parametrize(
    "bad_ident", ["", "   ", "main..events", ".events", "events.", "bad\x00id", "bad\nid", "a\x7fb"]
)
def test_databricks_quote_identifier_rejects_invalid(bad_ident: str) -> None:
    """Verify `quote_databricks_identifier` rejects empty segments and ASCII control characters."""
    with pytest.raises(ImproperConfigurationError):
        quote_databricks_identifier(bad_ident)


def test_databricks_identifier_value_and_storage_helpers() -> None:
    """Verify quoting, table qualification, UTC coercion, row extraction, and missing table checks."""
    assert quote_databricks_identifier("main.analytics.my`tbl") == "`main`.`analytics`.`my``tbl`"

    cfg = DatabricksConfig(host="ws.example.com", warehouse_id="wh1", catalog="main", schema="analytics")
    assert qualify_databricks_table(cfg, "orders") == "`main`.`analytics`.`orders`"
    assert qualify_databricks_table(cfg, "sales.orders") == "`main`.`sales`.`orders`"
    assert qualify_databricks_table(cfg, "raw.sales.orders") == "`raw`.`sales`.`orders`"
    assert qualify_databricks_table({"schema": "s1"}, "orders") == "`s1`.`orders`"
    assert qualify_databricks_table(None, "orders") == "`orders`"

    naive = datetime(2026, 1, 2, 3, 4, 5)
    assert ensure_utc(naive) == datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
    offset_dt = datetime(2026, 1, 2, 5, 4, 5, tzinfo=timezone(timedelta(hours=2)))
    assert ensure_utc(offset_dt) == datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
    assert ensure_utc("2026-01-02T03:04:05Z") == datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)

    assert databricks_row_value({"ID": 9}, "id", 0) == 9
    assert databricks_row_value((10, 20), "second", 1) == 20
    assert databricks_row_value(_ItemRecord(id=5, name="x"), "name", 1) == "x"

    assert is_databricks_table_missing(RuntimeError("TABLE_OR_VIEW_NOT_FOUND: main.s.t")) is True
    assert is_databricks_table_missing(RuntimeError("Table cannot be found")) is True
    assert is_databricks_table_missing(RuntimeError("Relation does not exist")) is True
    assert is_databricks_table_missing(RuntimeError("permission denied")) is False


async def test_databricks_data_dictionaries_sync_and_async() -> None:
    """Verify sync and async Databricks data dictionaries including metadata getters and SHOW/DESCRIBE fallback."""
    sync_dd = DatabricksSyncDataDictionary()
    async_dd = DatabricksAsyncDataDictionary()
    assert sync_dd.dialect == "databricks"
    assert async_dd.dialect == "databricks"
    assert sync_dd.list_available_features() == async_dd.list_available_features()
    assert len(async_dd.list_available_features()) > 0

    sync_driver = FakeDataDictionaryDriver(
        {
            "tables": [{"table_name": "orders", "table_schema": "analytics", "table_catalog": "main"}],
            "columns": [{"column_name": "id", "data_type": "BIGINT", "is_nullable": "NO"}],
        }
    )
    assert sync_dd.get_optimal_type(sync_driver, "json") == await async_dd.get_optimal_type(sync_driver, "json")
    assert sync_dd.get_indexes(sync_driver, "orders") == []

    async_driver = FakeAsyncDataDictionaryDriver(
        {
            "information_schema.tables": [
                {"table_name": "orders", "schema_name": "analytics", "table_catalog": "main"}
            ],
            "information_schema.columns": [
                {"column_name": "id", "data_type": "BIGINT", "is_nullable": "NO", "table_name": "orders"}
            ],
            "table_constraints": [],
        }
    )
    version = await async_dd.get_version(async_driver)
    assert version is not None
    assert await async_dd.get_version(async_driver) == version
    assert isinstance(await async_dd.get_feature_flag(async_driver, "supports_json"), bool)
    assert await async_dd.get_indexes(async_driver, "orders") == []
    tables = await async_dd.get_tables(async_driver, schema="main.analytics")
    assert len(tables) == 1
    assert tables[0].get("table_name") == "orders"
    columns = await async_dd.get_columns(async_driver, table="orders", schema="main.analytics")
    assert len(columns) == 1
    assert columns[0].get("column_name") == "id"
    assert await async_dd.get_foreign_keys(async_driver, table="orders", schema="main.analytics") == []

    fallback_driver = FakeAsyncDataDictionaryDriver(
        {
            "information_schema": PermissionDeniedError("system.information_schema denied"),
            "SHOW TABLES": [{"database": "legacy", "tableName": "events", "isTemporary": False}],
            "DESCRIBE TABLE": [{"col_name": "event_id", "data_type": "string", "comment": ""}],
        }
    )
    fallback_tables = await async_dd.get_tables(fallback_driver, schema="hive_metastore.legacy")
    assert len(fallback_tables) == 1
    assert fallback_tables[0].get("table_name") == "events"
    fallback_cols = await async_dd.get_columns(fallback_driver, table="events", schema="hive_metastore.legacy")
    assert len(fallback_cols) == 1
    assert fallback_cols[0].get("column_name") == "event_id"


@pytest.mark.parametrize(
    ("catalog_name", "schema_name", "table_name", "expected"),
    [
        ("main", "analytics", "orders", "`main`.`analytics`.`orders`"),
        (None, "analytics", "orders", "`analytics`.`orders`"),
        ("main", None, "orders", "`orders`"),
        (None, None, "orders", "`orders`"),
    ],
)
def test_databricks_format_qualified_table(
    catalog_name: str | None,
    schema_name: str | None,
    table_name: str,
    expected: str,
) -> None:
    """Verify `_format_qualified_table` omits `catalog_name` whenever `schema_name` is `None`."""
    assert _format_qualified_table(catalog_name, schema_name, table_name) == expected


async def test_databricks_connection_context_cleanup_rest_vs_thrift(mode: Literal["sync", "async"]) -> None:
    """Verify contexts skip rollback on stateless REST connections and roll back open Thrift transactions."""
    conn_cls: type[Any] = _DatabricksAsyncConnDouble if mode == "async" else _DatabricksSyncConnDouble
    pool_cls: type[Any] = FakeAsyncPool if mode == "async" else FakeSyncPool
    cfg_cls: type[Any] = DatabricksAsyncConfig if mode == "async" else DatabricksSyncConfig
    ctx_cls: type[Any] = DatabricksAsyncConnectionContext if mode == "async" else DatabricksSyncConnectionContext

    rest_conn = conn_cls(stateless_rest=True)
    rest_cfg = cfg_cls(
        host="ws.example.com",
        warehouse_id="wh1",
        connection_instance=pool_cls(rest_conn),
        driver_features={"reset_session_on_release": True},
    )
    async with enter_context(mode, ctx_cls(rest_cfg)) as conn:
        assert cast("Any", conn) is rest_conn
        assert conn.in_transaction is False
    assert rest_conn.tx_events == []
    assert rest_conn.calls == []

    thrift_conn = conn_cls(stateless_rest=False)
    thrift_cfg = cfg_cls(
        host="ws.example.com",
        http_path="/sql/protocolv1/o/1/cluster",
        protocol="thrift",
        connection_instance=pool_cls(thrift_conn),
    )
    with pytest.raises(RuntimeError, match="boom"):
        async with enter_context(mode, ctx_cls(thrift_cfg)) as conn:
            await settle(mode, conn.begin())
            raise RuntimeError("boom")
    assert thrift_conn.tx_events == ["begin", "rollback"]


async def test_databricks_driver_queries_arrow_transactions_and_errors(mode: Literal["sync", "async"]) -> None:
    """Verify sync and async Databricks drivers execute QMARK queries, Arrow results, transactions, and error mapping."""
    conn_cls: type[Any] = _DatabricksAsyncConnDouble if mode == "async" else _DatabricksSyncConnDouble
    driver_cls: type[Any] = DatabricksAsyncDriver if mode == "async" else DatabricksSyncDriver
    dd_cls: type[Any] = DatabricksAsyncDataDictionary if mode == "async" else DatabricksSyncDataDictionary

    conn = conn_cls(rows=[{"id": 1, "name": "alpha"}], columns=["id", "name"])
    driver = driver_cls(conn)
    assert driver.dialect == "databricks"
    assert driver.resolve_last_inserted_id(None) is None
    assert isinstance(driver.data_dictionary, dd_cls)

    records = await settle(mode, driver.select("SELECT id, name FROM items WHERE id = ?", 1, schema_type=_ItemRecord))
    assert records == [_ItemRecord(id=1, name="alpha")]

    arrow_result = await settle(mode, driver.select_to_arrow("SELECT id, name FROM items WHERE id = ?", 1))
    assert arrow_result.rows_affected == 1
    assert arrow_result.to_dict() == [{"id": 1, "name": "alpha"}]
    assert len(conn.arrow_calls) == 1

    await settle(mode, driver.begin())
    if mode == "sync":
        await settle(mode, driver.commit())
        assert conn.tx_events == ["begin", "commit"]
    else:
        await settle(mode, driver.rollback())
        assert conn.tx_events == ["begin", "rollback"]

    rest_driver = driver_cls(conn_cls(stateless_rest=True))
    with pytest.raises(DialectNotSupportedError):
        await settle(mode, rest_driver.begin())

    err = (
        _ErrorWithMeta("denied", status_code=403)
        if mode == "async"
        else _ErrorWithMeta("missing", error_class="TABLE_OR_VIEW_NOT_FOUND")
    )
    expected_err = PermissionDeniedError if mode == "async" else NotFoundError
    with pytest.raises(expected_err):
        await settle(mode, driver_cls(conn_cls(fail_execute=err)).select("SELECT * FROM missing_tbl"))


@pytest.mark.parametrize("config_cls", [DatabricksSyncConfig, DatabricksAsyncConfig])
def test_databricks_config_accepts_and_inherits_tls_identity(config_cls: Any) -> None:
    """Typed TLS parameters reach ``DatabricksConfig`` and survive URL and endpoint overrides."""
    params: DatabricksConnectionParams = {
        "host": "https://ws1.cloud.databricks.com",
        "warehouse_id": "wh1",
        "token": "test-token-placeholder",
        "tls_profile": "strict",
        "client_cert_pem": _DUMMY_PEM,
        "client_key_pem": _DUMMY_PEM,
    }
    config = config_cls(connection_config=params)
    from_object = config_cls(config.driver_config)
    for candidate in (
        config,
        config.derive_pool(query_timeout_ms=9_000),
        config.derive_pool(url="databricks://ws2.cloud.databricks.com?warehouse_id=wh2"),
        from_object.derive_pool(host="https://ws3.cloud.databricks.com"),
    ):
        assert candidate.driver_config.tls_profile == "strict"
        assert candidate.driver_config.client_cert_pem == _DUMMY_PEM
        assert candidate.driver_config.client_key_pem == _DUMMY_PEM

    url_override = config.derive_pool(
        url="databricks://ws2.cloud.databricks.com?warehouse_id=wh2&tls_profile=compatible"
    )
    assert url_override.driver_config.tls_profile == "compatible"


async def test_databricks_configs_derive_pool_replicas_and_lifecycle() -> None:
    """Verify Databricks sync/async configs, replica parsing, `derive_pool`, and session/connection lifecycles."""
    parent_features: dict[str, Any] = {"reset_session_on_release": False}
    sync_cfg = DatabricksSyncConfig(
        "databricks://test-token-placeholder@ws1.cloud.databricks.com/main/analytics?warehouse_id=wh1",
        driver_features=parent_features,
    )
    assert sync_cfg.driver_config.host == "https://ws1.cloud.databricks.com"
    assert sync_cfg.driver_config.catalog == "main"
    assert sync_cfg.driver_config.schema == "analytics"
    assert sync_cfg.driver_config.token == "test-token-placeholder"

    derived = sync_cfg.derive_pool(
        warehouse_id="wh2",
        driver_features_overrides={"reset_session_on_release": True},
    )
    assert derived.driver_config.host == "https://ws1.cloud.databricks.com"
    assert derived.driver_config.warehouse_id == "wh2"
    assert derived.driver_config.catalog == "main"
    assert derived.driver_config.schema == "analytics"
    assert derived.driver_config.token == "test-token-placeholder"
    assert derived.driver_features["reset_session_on_release"] is True
    assert sync_cfg.driver_features["reset_session_on_release"] is False

    def alt_provider() -> str:
        return "test-token-placeholder"

    derived_token = sync_cfg.derive_pool(warehouse_id="wh3", access_token="override-token-placeholder")
    assert derived_token.driver_config.warehouse_id == "wh3"
    assert derived_token.driver_config.token == "override-token-placeholder"
    assert sync_cfg.driver_config.token == "test-token-placeholder"

    derived_provider = sync_cfg.derive_pool(warehouse_id="wh4", credentials_provider=alt_provider)
    assert derived_provider.driver_config.warehouse_id == "wh4"
    assert derived_provider.driver_config.token_provider is alt_provider
    assert sync_cfg.driver_config.token_provider is None

    pem_bytes = b"-----BEGIN CERTIFICATE-----\ntest\n-----END CERTIFICATE-----\n"
    rich_cfg = DatabricksSyncConfig(
        "databricks://test-token-placeholder@ws1.cloud.databricks.com/main/analytics?warehouse_id=wh1&protocol=thrift&disposition=inline",
        ca_pem=pem_bytes,
    )
    derived_url = rich_cfg.derive_pool(url="databricks://ws2.cloud.databricks.com?warehouse_id=wh2")
    assert derived_url.driver_config.host == "https://ws2.cloud.databricks.com"
    assert derived_url.driver_config.warehouse_id == "wh2"
    assert derived_url.driver_config.catalog == "main"
    assert derived_url.driver_config.schema == "analytics"
    assert derived_url.driver_config.token == "test-token-placeholder"
    assert derived_url.driver_config.protocol == "thrift"
    assert derived_url.driver_config.disposition == "inline"
    assert derived_url.driver_config.ca_pem == pem_bytes

    derived_url_override = rich_cfg.derive_pool(
        url="databricks://override-token-placeholder@ws3.cloud.databricks.com/other/sch?warehouse_id=wh3&protocol=rest"
    )
    assert derived_url_override.driver_config.token == "override-token-placeholder"
    assert derived_url_override.driver_config.catalog == "other"
    assert derived_url_override.driver_config.schema == "sch"
    assert derived_url_override.driver_config.protocol == "rest"
    assert derived_url_override.driver_config.disposition == "inline"
    assert derived_url_override.driver_config.ca_pem == pem_bytes

    explicit_cfg = DatabricksSyncConfig(
        DatabricksConfig(
            host="https://ws-obj.cloud.databricks.com",
            warehouse_id="wh-obj",
            catalog="obj_cat",
            schema="obj_sch",
            token="test-token-placeholder",
            ca_pem=pem_bytes,
        )
    )
    derived_obj = explicit_cfg.derive_pool(query_timeout_ms=9_000)
    assert derived_obj.driver_config.host == "https://ws-obj.cloud.databricks.com"
    assert derived_obj.driver_config.warehouse_id == "wh-obj"
    assert derived_obj.driver_config.catalog == "obj_cat"
    assert derived_obj.driver_config.schema == "obj_sch"
    assert derived_obj.driver_config.ca_pem == pem_bytes
    assert derived_obj.driver_config.query_timeout_ms == 9_000

    replica_cfg = DatabricksSyncConfig(
        host="ws1.cloud.databricks.com",
        warehouse_id="wh1",
        replicas=["databricks://test-token-placeholder@ws2.cloud.databricks.com/main/analytics?warehouse_id=wh2"],
    )
    assert replica_cfg.has_replicas is True
    default_group = replica_cfg.replica_groups["default"]
    assert len(default_group.configs) == 1
    assert default_group.configs[0].driver_config.host == "https://ws2.cloud.databricks.com"

    with pytest.raises(ImproperConfigurationError):
        DatabricksSyncConfig(host="ws1.cloud.databricks.com", warehouse_id="wh1", replicas=True)
    with pytest.raises(ImproperConfigurationError, match="empty"):
        DatabricksSyncConfig(host="ws1.cloud.databricks.com", warehouse_id="wh1", replicas=["   "])
    with pytest.raises(ImproperConfigurationError, match="databricks://"):
        DatabricksSyncConfig(
            host="ws1.cloud.databricks.com",
            warehouse_id="wh1",
            replicas=["https://ws2.cloud.databricks.com"],
        )

    ns = sync_cfg.get_signature_namespace()
    assert ns["DatabricksConnectionParams"] is DatabricksConnectionParams
    assert ns["DatabricksPoolParams"] is DatabricksPoolParams
    assert ns["DatabricksDriverFeatures"] is DatabricksDriverFeatures
    assert ns["DatabricksSyncDriver"] is DatabricksSyncDriver
    assert ns["DatabricksSyncConnectionContext"] is DatabricksSyncConnectionContext
    assert ns["DatabricksSyncSessionContext"] is DatabricksSyncSessionContext

    seen_hooks: list[Any] = []
    sync_conn = _DatabricksSyncConnDouble(rows=[{"id": 7, "name": "ok"}], columns=["id", "name"])
    live_sync_cfg = DatabricksSyncConfig(
        host="ws1.cloud.databricks.com",
        warehouse_id="wh1",
        connection_instance=FakeSyncPool(sync_conn),
        driver_features={"on_connection_create": seen_hooks.append},
    )
    with live_sync_cfg.provide_connection() as raw_conn:
        assert cast("Any", raw_conn) is sync_conn
    with live_sync_cfg.provide_session() as session:
        assert isinstance(session, DatabricksSyncDriver)
        assert session.select("SELECT id, name FROM t") == [{"id": 7, "name": "ok"}]
    assert seen_hooks == [sync_conn]

    async_conn = _DatabricksAsyncConnDouble(rows=[{"id": 8, "name": "async-ok"}], columns=["id", "name"])
    live_async_cfg = DatabricksAsyncConfig(
        host="ws1.cloud.databricks.com",
        warehouse_id="wh1",
        connection_instance=FakeAsyncPool(async_conn),
    )
    async_ns = live_async_cfg.get_signature_namespace()
    assert async_ns["DatabricksAsyncDriver"] is DatabricksAsyncDriver
    assert async_ns["DatabricksAsyncConnectionContext"] is DatabricksAsyncConnectionContext
    assert async_ns["DatabricksAsyncSessionContext"] is DatabricksAsyncSessionContext
    async with live_async_cfg.provide_connection() as raw_async_conn:
        assert cast("Any", raw_async_conn) is async_conn
    async with live_async_cfg.provide_session() as async_session:
        assert isinstance(async_session, DatabricksAsyncDriver)
        assert await async_session.select("SELECT id, name FROM t") == [{"id": 8, "name": "async-ok"}]


_REQUIRES_DATAFUSION = pytest.mark.skipif(
    import_optional("datafusion") is None,
    reason="optional 'datafusion' package not installed",
)


class _MetricRow(msgspec.Struct):
    """Typed projection model for `to_schema()` verification."""

    id: int
    label: str


def _write_sample_sources(tmp_path: Path) -> tuple[Path, Path, Path]:
    """Write matching Parquet, CSV, and NDJSON files under `tmp_path`."""
    parquet_path = tmp_path / "metrics.parquet"
    pq.write_table(
        pa.table({"id": [1, 2, 3], "label": ["alpha", "beta", "gamma"]}),
        parquet_path,
    )
    csv_path = tmp_path / "items.csv"
    csv_path.write_text("id,label\n10,ten\n20,twenty\n", encoding="utf-8")
    ndjson_path = tmp_path / "events.ndjson"
    ndjson_path.write_text(
        '{"id": 100, "label": "click"}\n{"id": 200, "label": "view"}\n',
        encoding="utf-8",
    )
    return parquet_path, csv_path, ndjson_path


def test_datafusion_driver_profile_and_numeric_compilation() -> None:
    """Verify NUMERIC/$1 profile and postgres SQLGlot AST parameter compilation."""
    profile = datafusion_driver_profile()
    assert profile.supported_execution_styles == frozenset({ParameterStyle.NUMERIC})
    assert profile.default_dialect == "postgres"

    stmt = SQL("SELECT id FROM metrics WHERE id = ?", 7, statement_config=datafusion_default_statement_config())
    compiled_sql, compiled_params = stmt.compile()
    assert "$1" in compiled_sql
    assert compiled_params == [7]
    assert stmt.returns_rows() is True


def test_datafusion_build_connection_config() -> None:
    """Verify URL/DSN handling, overrides, ignored pool/broker keys, and invalid key rejection."""
    default_cfg = build_datafusion_connection_config()
    assert default_cfg == DataFusionConfig()

    from_url = build_datafusion_connection_config(
        connection_config={
            "url": "datafusion://in_process?target_partitions=2&memory_limit_mb=256",
            "dsn": "datafusion://in_process?target_partitions=8",
            "share_pool": True,
            "min_size": 1,
            "max_size": 4,
            "driver": "datafusion",
        },
        driver_features={"enable_events": True},
        broker=object(),
        overrides={"memory_limit_mb": 1024, "target_partitions": None},
    )
    assert from_url.mode == "in_process"
    assert from_url.target_partitions == 2
    assert from_url.memory_limit_mb == 1024

    from_extra = build_datafusion_connection_config(
        connection_config={"extra": {"target_partitions": 6, "memory_limit_mb": 768}},
    )
    assert from_extra.target_partitions == 6
    assert from_extra.memory_limit_mb == 768

    with pytest.raises(ImproperConfigurationError, match="Unsupported DataFusion pool/connection parameter"):
        build_datafusion_connection_config(connection_config={"unknown_flag": True})

    with pytest.raises(ImproperConfigurationError, match="must be a mapping"):
        build_datafusion_connection_config(connection_config={"extra": ["not", "a", "mapping"]})

    with pytest.raises(ImproperConfigurationError, match="pgwire_fdw"):
        build_datafusion_connection_config(connection_config={"mode": "pgwire_fdw"})

    with pytest.raises(ImproperConfigurationError, match="host:port"):
        build_datafusion_connection_config(connection_config={"url": "datafusion://localhost:50051"})


def test_datafusion_coerce_table_registrations_and_helpers(tmp_path: Path) -> None:
    """Verify table registration coercion across formats plus identifier and value helpers."""
    parquet_path, csv_path, ndjson_path = _write_sample_sources(tmp_path)

    from_mapping = coerce_table_registrations(
        {
            "metrics": str(parquet_path),
            "items": {"uri": str(csv_path), "format": "csv"},
            "events": TableRegistration(name="ignored_alias", uri=str(ndjson_path), format="ndjson"),
            "mem": TableRegistration(name="mem", uri="arrow://mem", format="arrow"),
            "remote": "s3://analytics-bucket/data/sales.parquet",
        }
    )
    by_name = {reg.name: reg for reg in from_mapping}
    assert by_name["metrics"].format == "parquet"
    assert by_name["items"].format == "csv"
    assert by_name["events"].format == "ndjson"
    assert by_name["mem"].format == "arrow"
    assert by_name["remote"].uri == "s3://analytics-bucket/data/sales.parquet"

    from_seq = coerce_table_registrations(
        [
            TableRegistration(name="t1", uri=str(parquet_path), format="parquet"),
            {"name": "t2", "uri": str(csv_path)},
        ]
    )
    assert [(reg.name, reg.format) for reg in from_seq] == [("t1", "parquet"), ("t2", "csv")]
    assert coerce_table_registrations(None) == ()

    with pytest.raises(ImproperConfigurationError):
        coerce_table_registrations({"bad": {"uri": ""}})

    assert quote_datafusion_identifier("public.metrics") == '"public"."metrics"'
    assert datafusion_split_schema_and_table("metrics") == ("public", "metrics")
    assert datafusion_split_schema_and_table("analytics.metrics") == ("analytics", "metrics")
    with pytest.raises(ImproperConfigurationError, match="must not be empty"):
        datafusion_split_schema_and_table("   ")
    with pytest.raises(ImproperConfigurationError, match="at most two parts"):
        datafusion_split_schema_and_table("catalog.analytics.metrics")
    assert datafusion_escape_sql_literal("o'hare") == "o''hare"

    naive_dt = datetime(2026, 5, 1, 12, 0, 0)
    assert ensure_utc(naive_dt) == naive_dt.replace(tzinfo=UTC)
    offset_dt = datetime(2026, 5, 1, 14, 0, 0, tzinfo=timezone(timedelta(hours=2)))
    assert ensure_utc(offset_dt) == datetime(2026, 5, 1, 12, 0, 0, tzinfo=UTC)
    assert ensure_utc("2026-05-01T12:00:00Z") == datetime(2026, 5, 1, 12, 0, 0, tzinfo=UTC)

    assert datafusion_row_value({"Table_Name": "metrics"}, "table_name", 0) == "metrics"
    assert datafusion_row_value(("public", "metrics"), "table_name", 1) == "metrics"


def test_datafusion_is_table_missing() -> None:
    """Verify table-missing detection across DataFusion planning and schema error messages."""
    assert is_datafusion_table_missing(Exception("Error during planning: table 'datafusion.public.t' not found"))
    assert is_datafusion_table_missing(Exception("schema 's' does not exist"))
    assert not is_datafusion_table_missing(Exception("SQL parser error"))


@_REQUIRES_DATAFUSION
def test_datafusion_enable_information_schema_live() -> None:
    """Verify `enable_information_schema` exposes registered tables on a live engine."""
    engine = DataFusionEngine(DataFusionConfig())
    engine.register_arrow_table("metrics", pa.table({"id": [1], "label": ["ok"]}))
    enable_information_schema(engine)
    rows = engine.execute_dicts(
        "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public'",
    )
    assert any(row["table_name"] == "metrics" for row in rows)


async def test_datafusion_data_dictionary_metadata_offline(mode: Literal["sync", "async"]) -> None:
    """Verify sync and async DataFusion data dictionary metadata without the optional `datafusion` package."""
    driver: Any = (
        DataFusionAsyncDriver(RecordingAsyncConn()) if mode == "async" else DataFusionSyncDriver(RecordingSyncConn())
    )
    dd: Any = driver.data_dictionary
    assert isinstance(dd, DataFusionAsyncDataDictionary if mode == "async" else DataFusionSyncDataDictionary)
    assert dd.get_dialect_config() is DATAFUSION_CONFIG
    assert dd.resolve_schema(None) == "public"
    assert dd.resolve_ddl_dialect(driver) == "postgres"
    assert dd.list_available_features() == sorted(DATAFUSION_CONFIG.feature_flags.keys())
    assert await settle(mode, dd.get_feature_flag(driver, "supports_arrow")) is True
    assert await settle(mode, dd.get_feature_flag(driver, "supports_transactions")) is False
    assert await settle(mode, dd.get_feature_flag(driver, "supports_cte")) is True
    assert await settle(mode, dd.get_feature_flag(driver, "supports_indexes")) is False
    assert await settle(mode, dd.get_optimal_type(driver, "integer")) == "BIGINT"
    assert await settle(mode, dd.get_optimal_type(driver, "blob")) == "BYTEA"
    assert await settle(mode, dd.get_optimal_type(driver, "unknown")) == "VARCHAR"


@_REQUIRES_DATAFUSION
async def test_datafusion_data_dictionary_live(mode: Literal["sync", "async"]) -> None:
    """Verify sync and async DataFusion data dictionaries against a live in-process engine."""
    engine = DataFusionEngine(DataFusionConfig())
    engine.register_arrow_table("orders", pa.table({"id": [1, 2], "label": ["a", "b"]}))
    enable_information_schema(engine)

    driver: Any = DataFusionAsyncDriver(engine) if mode == "async" else DataFusionSyncDriver(engine)
    dd: Any = driver.data_dictionary
    assert isinstance(dd, DataFusionAsyncDataDictionary if mode == "async" else DataFusionSyncDataDictionary)
    version = await settle(mode, dd.get_version(driver))
    assert isinstance(version, VersionInfo)
    assert version.major >= 40
    tables = await settle(mode, dd.get_tables(driver))
    assert any(t.get("table_name") == "orders" and t.get("table_schema") == "public" for t in tables)
    cols = await settle(mode, dd.get_columns(driver, table="orders"))
    assert [c.get("column_name") for c in cols] == ["id", "label"]
    assert [c.get("ordinal_position") for c in cols] == [0, 1]
    assert cols[0].get("data_type") == "Int64"
    assert await settle(mode, dd.get_indexes(driver, table="orders")) == []
    assert await settle(mode, dd.get_foreign_keys(driver, table="orders")) == []


@_REQUIRES_DATAFUSION
async def test_datafusion_driver_live_queries_ddl_dml_arrow_and_transactions(
    mode: Literal["sync", "async"],
    tmp_path: Path,
) -> None:
    """Verify live DataFusion sync/async SQL execution, Arrow output, DDL/DML counts, and tx errors."""
    parquet_path, csv_path, ndjson_path = _write_sample_sources(tmp_path)
    engine = DataFusionEngine(DataFusionConfig())
    engine.register_arrow_table("mem_metrics", pa.table({"id": [1, 2], "label": ["one", "two"]}))
    engine.register_table(TableRegistration(name="pq_metrics", uri=str(parquet_path), format="parquet"))
    engine.register_table(TableRegistration(name="csv_items", uri=str(csv_path), format="csv"))
    engine.register_table(TableRegistration(name="json_events", uri=str(ndjson_path), format="ndjson"))
    enable_information_schema(engine)

    driver: Any = DataFusionAsyncDriver(engine) if mode == "async" else DataFusionSyncDriver(engine)
    assert driver.dialect == "datafusion"
    assert driver._native_projections_enabled is False

    assert await settle(mode, driver.select("SELECT id, label FROM mem_metrics WHERE id = $1", 2)) == [
        {"id": 2, "label": "two"}
    ]
    assert await settle(mode, driver.select_one("SELECT id, label FROM pq_metrics WHERE id = ?", 3)) == {
        "id": 3,
        "label": "gamma",
    }
    assert await settle(mode, driver.select_one("SELECT id, label FROM csv_items WHERE id = ?", 10)) == {
        "id": 10,
        "label": "ten",
    }
    assert await settle(mode, driver.select_one("SELECT id, label FROM json_events WHERE id = ?", 200)) == {
        "id": 200,
        "label": "view",
    }
    projected = await settle(
        mode, driver.select("SELECT id, label FROM pq_metrics ORDER BY id", schema_type=_MetricRow)
    )
    assert projected == [_MetricRow(1, "alpha"), _MetricRow(2, "beta"), _MetricRow(3, "gamma")]

    arrow_res = await settle(mode, driver.select_to_arrow("SELECT id, label FROM pq_metrics WHERE id >= ?", 2))
    assert isinstance(arrow_res.data, pa.Table)
    assert arrow_res.rows_affected == 2
    assert arrow_res.data.to_pylist() == [{"id": 2, "label": "beta"}, {"id": 3, "label": "gamma"}]

    tbl = f"{mode}_scratch"
    assert (await settle(mode, driver.execute(f"CREATE TABLE {tbl} (id BIGINT, label VARCHAR)"))).rows_affected == 0
    assert (
        await settle(mode, driver.execute(f"INSERT INTO {tbl} VALUES (1, $1), (2, $2)", "a", "b"))
    ).rows_affected == 2
    assert await settle(mode, driver.select_one(f"SELECT count(*) AS count FROM {tbl}")) == {"count": 2}

    with pytest.raises(NotFoundError):
        await settle(mode, driver.select("SELECT * FROM does_not_exist_table"))


@_REQUIRES_DATAFUSION
@pytest.mark.parametrize(
    ("method_name", "args", "match"),
    [
        ("begin", (), "does not support transactions"),
        ("commit", (), "does not support transactions"),
        ("rollback", (), "does not support transactions"),
        ("create_savepoint", ("sp1",), "does not support transactions or savepoints"),
        ("release_savepoint", ("sp1",), "does not support transactions or savepoints"),
        ("rollback_to_savepoint", ("sp1",), "does not support transactions or savepoints"),
    ],
)
async def test_datafusion_driver_rejects_transactions_and_savepoints(
    mode: Literal["sync", "async"],
    method_name: str,
    args: tuple[str, ...],
    match: str,
) -> None:
    """Verify DataFusion sync and async drivers reject transaction and savepoint methods."""
    engine = DataFusionEngine(DataFusionConfig())
    driver: Any = DataFusionAsyncDriver(engine) if mode == "async" else DataFusionSyncDriver(engine)
    with pytest.raises(DialectNotSupportedError, match=match):
        await settle(mode, getattr(driver, method_name)(*args))


async def test_datafusion_driver_delegates_to_recording_doubles(mode: Literal["sync", "async"]) -> None:
    """Verify sync and async drivers delegate `.cursor()`, `select_to_arrow()`, and tx hooks on doubles."""
    conn_cls: type[Any] = RecordingAsyncConn if mode == "async" else RecordingSyncConn
    driver_cls: type[Any] = DataFusionAsyncDriver if mode == "async" else DataFusionSyncDriver
    conn = conn_cls(rows=[{"id": 1, "label": "alpha"}, {"id": 2, "label": "beta"}], columns=["id", "label"])
    driver = driver_cls(conn)
    await settle(mode, driver.begin())
    await settle(mode, driver.commit())
    await settle(mode, driver.rollback())
    assert conn.tx_events == ["begin", "commit", "rollback"]
    arrow_res = await settle(mode, driver.select_to_arrow("SELECT id, label FROM items"))
    assert arrow_res.rows_affected == 2
    assert isinstance(arrow_res.data, pa.Table)
    assert arrow_res.data.to_pylist() == [{"id": 1, "label": "alpha"}, {"id": 2, "label": "beta"}]


@_REQUIRES_DATAFUSION
async def test_datafusion_cursor_fetchone_fetchmany_and_fetchall(mode: Literal["sync", "async"]) -> None:
    """Verify sync and async DataFusion cursors track row index across fetchone, fetchmany, fetchall, and re-execute."""
    engine = DataFusionEngine(DataFusionConfig())
    engine.register_arrow_table("nums", pa.table({"id": [1, 2, 3, 4, 5]}))
    driver: Any = DataFusionAsyncDriver(engine) if mode == "async" else DataFusionSyncDriver(engine)
    async with enter_context(mode, driver.with_cursor(engine)) as cursor:
        await settle(mode, cursor.execute("SELECT id FROM nums ORDER BY id"))
        assert await settle(mode, cursor.fetchone()) == (1,)
        assert await settle(mode, cursor.fetchmany(2)) == [(2,), (3,)]
        assert await settle(mode, cursor.fetchmany(0)) == []
        assert await settle(mode, cursor.fetchall()) == [(4,), (5,)]
        assert await settle(mode, cursor.fetchone()) is None
        assert await settle(mode, cursor.fetchmany(2)) == []
        await settle(mode, cursor.execute("SELECT id FROM nums WHERE id <= 2 ORDER BY id"))
        assert await settle(mode, cursor.fetchone()) == (1,)
        assert await settle(mode, cursor.fetchall()) == [(2,)]


def test_datafusion_derive_pool_url_preserves_new_url_query_params() -> None:
    """Verify `derive_pool(url=...)` uses the new URL's query params instead of parent settings."""
    parent = DataFusionSyncConfig(connection_config={"target_partitions": 2, "memory_limit_mb": 256})
    try:
        derived_url = parent.derive_pool(url="datafusion://in_process?target_partitions=6&memory_limit_mb=512")
        try:
            assert derived_url.driver_config.target_partitions == 6
            assert derived_url.driver_config.memory_limit_mb == 512
        finally:
            derived_url.close()

        derived_override = parent.derive_pool(
            dsn="datafusion://in_process?target_partitions=6&memory_limit_mb=512",
            memory_limit_mb=1024,
        )
        try:
            assert derived_override.driver_config.target_partitions == 6
            assert derived_override.driver_config.memory_limit_mb == 1024
        finally:
            derived_override.close()
    finally:
        parent.close()


@_REQUIRES_DATAFUSION
async def test_datafusion_config_registers_files_arrow_and_object_stores(
    mode: Literal["sync", "async"],
    tmp_path: Path,
) -> None:
    """Verify sync and async configs register local files, Arrow tables, and object stores on sessions."""
    parquet_path, csv_path, ndjson_path = _write_sample_sources(tmp_path)
    mem_store = SyncObjectStore(MemoryConfig())
    sink = pa.BufferOutputStream()
    pq.write_table(pa.table({"id": [9], "label": ["from_store"]}), sink)
    mem_store.put("datasets/remote.parquet", sink.getvalue().to_pybytes())

    hook_calls: list[Any] = []
    connection_config: dict[str, Any] = {
        "target_partitions": 2,
        "memory_limit_mb": 256,
        "object_stores": {"s3://test-bucket": mem_store},
        "arrow_tables": {"arrow_ds": pa.table({"id": [42], "label": ["arrow_val"]})},
        "tables": {
            "pq_ds": str(parquet_path),
            "csv_ds": str(csv_path),
            "ndjson_ds": str(ndjson_path),
            "store_ds": "s3://test-bucket/datasets/remote.parquet",
        },
    }
    cfg_cls: type[Any] = DataFusionAsyncConfig if mode == "async" else DataFusionSyncConfig
    cfg = cfg_cls(connection_config=connection_config, driver_features={"on_connection_create": hook_calls.append})
    try:
        assert cfg.dialect == "datafusion"
        assert cfg.supports_transactions is False
        namespace = cfg.get_signature_namespace()
        assert namespace["DataFusionConnectionParams"] is DataFusionConnectionParams
        assert namespace["DataFusionPoolParams"] is DataFusionPoolParams
        assert namespace["DataFusionDriverFeatures"] is DataFusionDriverFeatures
        if mode == "sync":
            assert namespace["DataFusionSyncConnectionContext"] is DataFusionSyncConnectionContext
            assert namespace["DataFusionSyncSessionContext"] is DataFusionSyncSessionContext
        else:
            assert namespace["DataFusionAsyncConnectionContext"] is DataFusionAsyncConnectionContext
            assert namespace["DataFusionAsyncSessionContext"] is DataFusionAsyncSessionContext

        async with enter_context(mode, cfg.provide_session()) as session:
            assert await settle(mode, session.select_one("SELECT id, label FROM pq_ds WHERE id = ?", 1)) == {
                "id": 1,
                "label": "alpha",
            }
            assert await settle(mode, session.select_one("SELECT id, label FROM csv_ds WHERE id = ?", 10)) == {
                "id": 10,
                "label": "ten",
            }
            assert await settle(mode, session.select_one("SELECT id, label FROM ndjson_ds WHERE id = ?", 100)) == {
                "id": 100,
                "label": "click",
            }
            assert await settle(mode, session.select_one("SELECT id, label FROM arrow_ds WHERE id = $1", 42)) == {
                "id": 42,
                "label": "arrow_val",
            }
            assert await settle(mode, session.select_one("SELECT id, label FROM store_ds WHERE id = $1", 9)) == {
                "id": 9,
                "label": "from_store",
            }
            table_names = {t.get("table_name") for t in await settle(mode, session.data_dictionary.get_tables(session))}
            assert {"pq_ds", "csv_ds", "ndjson_ds", "arrow_ds", "store_ds"}.issubset(table_names)

        assert len(hook_calls) == 1
        assert isinstance(hook_calls[0], DataFusionEngine)
        if mode == "sync":
            derived = cfg.derive_pool(target_partitions=4)
            assert derived.driver_config.target_partitions == 4
            assert cfg.driver_config.target_partitions == 2
            derived.close()
        else:
            assert isinstance(cfg.create_driver(), DataFusionAsyncDriver)
    finally:
        await settle(mode, cfg.close())


def test_datafusion_config_rejects_pgwire_and_replicas() -> None:
    """Verify DataFusion configs reject unsupported `mode='pgwire_fdw'` and `replicas=True`."""
    with pytest.raises(ImproperConfigurationError, match="pgwire_fdw"):
        DataFusionSyncConfig(connection_config={"mode": "pgwire_fdw"})

    with pytest.raises(ImproperConfigurationError, match="read replicas"):
        DataFusionSyncConfig(replicas=True)

    with pytest.raises(ImproperConfigurationError, match="read replicas"):
        DataFusionAsyncConfig(replicas=True)


async def test_postgres_inherits_direct_cached_calls(mode: Literal["sync", "async"]) -> None:
    """The PostgreSQL adapter registers the native pair without a cursor wrapper."""
    is_async = mode == "async"
    driver_type = SQLSpecPostgresAsyncDriver if is_async else SQLSpecPostgresSyncDriver
    base = BaseAsyncDriver if is_async else BaseSyncDriver
    native = Mock(spec=["execute_with_description", "execute_dml", "cursor"])
    make_call = AsyncMock if is_async else Mock
    native.execute_with_description = make_call(return_value=([(7,)], ("n",)))
    native.execute_dml = make_call(return_value=(2, None))
    driver = driver_type(native)
    assert driver_type._cache_hit_callables is base._cache_hit_callables
    fetch, dml, *_ = driver._cache_hit_state
    assert fetch is native.execute_with_description
    assert dml is native.execute_dml
    assert await settle(mode, fetch("SELECT 7 AS n", ())) == ([(7,)], ("n",))
    assert await settle(mode, dml("UPDATE t SET n = 7", ())) == (2, None)
    native.cursor.assert_not_called()


class _PostgresForwardingSpySyncContext:
    """Context double recording forwarded positional and keyword arguments."""

    __slots__ = ()

    recorded: ClassVar[list[tuple[tuple[Any, ...], dict[str, Any]]]] = []

    def __init__(self, config: Any, *args: Any, **kwargs: Any) -> None:
        type(self).recorded.append((args, {"config": config, **kwargs}))

    def __enter__(self) -> str:
        return "forwarded-sync"

    def __exit__(self, *_exc: Any) -> None:
        return None


class _PostgresForwardingSpyAsyncContext:
    """Async context double recording forwarded positional and keyword arguments."""

    __slots__ = ()

    recorded: ClassVar[list[tuple[tuple[Any, ...], dict[str, Any]]]] = []

    def __init__(self, config: Any, *args: Any, **kwargs: Any) -> None:
        type(self).recorded.append((args, {"config": config, **kwargs}))

    async def __aenter__(self) -> str:
        return "forwarded-async"

    async def __aexit__(self, *_exc: Any) -> None:
        return None


class _ResettableFakePostgresCluster(FakePostgresCluster):
    """FakePostgresCluster subclass handling PostgreSQL ``RESET`` and ``DISCARD`` control statements in memory."""

    def execute_sql(
        self,
        sql: str,
        parameters: Sequence[Any] | None,
        *,
        session_vars: dict[str, str],
        tx_vars: dict[str, str] | None,
        in_tx: bool,
        pid: int,
        timeout: float | None = None,
    ) -> PostgresQueryResult:
        """Record ``RESET ...`` and ``DISCARD ...`` statements and clear session state without passing them to SQLite."""
        normalized_sql = sql.strip().upper()
        if normalized_sql.startswith(("RESET ", "DISCARD ")):
            command_tag = "DISCARD ALL" if normalized_sql == "DISCARD ALL" else "RESET"
            with self._lock:
                self.recorded_queries.append((sql, tuple(parameters or ()), timeout))
                session_vars.clear()
            return PostgresQueryResult(
                columns=(),
                rows=(),
                affected_rows=0,
                command_tag=command_tag,
                transaction_status="T" if in_tx else "I",
            )
        return super().execute_sql(
            sql,
            parameters,
            session_vars=session_vars,
            tx_vars=tx_vars,
            in_tx=in_tx,
            pid=pid,
            timeout=timeout,
        )


@pytest.mark.parametrize("raise_on_exit", [False, True], ids=["clean-exit", "error-exit"])
async def test_postgres_configs_distinct_sessions_stream_close_and_reset_on_release(
    mode: Literal["sync", "async"],
    raise_on_exit: bool,
) -> None:
    """PostgresSyncConfig and PostgresAsyncConfig create distinct drivers, close streams, rollback, reset, and mark closed."""
    cluster = _ResettableFakePostgresCluster()
    cluster._conn.execute("CREATE TABLE pg_items (id INTEGER)")
    features: PostgresDriverFeatures = {"reset_session_on_release": True, "pooler_mode": "session"}
    conn_params: PostgresConnectionParams = {
        "host": "db.internal",
        "port": 5432,
        "user": "alice",
        "password": "test-token-placeholder",
        "database": "app",
        "statement_cache_size": 64,
        "server_settings": {"TimeZone": "UTC"},
    }
    pool_params: PostgresPoolParams = {"min_size": 1, "max_size": 4}
    native_cls: type[Any] = AsyncPostgreSQLDriver if mode == "async" else SyncPostgreSQLDriver
    pool_cls: type[Any] = FakeAsyncPostgresPool if mode == "async" else FakeSyncPostgresPool
    cfg_cls: type[Any] = PostgresAsyncConfig if mode == "async" else PostgresSyncConfig
    driver_cls: type[Any] = SQLSpecPostgresAsyncDriver if mode == "async" else SQLSpecPostgresSyncDriver

    native = native_cls(PostgreSQLConfig(dsn="postgresql://localhost:5432/app"), pool=pool_cls(cluster))
    cfg = cfg_cls(
        conn_params,
        pool_config=pool_params,
        connection_instance=native,
        share_pool=False,
        driver_features=features,
    )
    assert cfg.driver_config.max_prepared_statements == 64
    assert cfg.driver_config.max_size == 4
    assert cfg.driver_config.session_gucs.get("TimeZone") == "UTC"

    stream = TrackingStream()
    with pytest.raises(RuntimeError, match="session failure") if raise_on_exit else contextlib.nullcontext():
        async with enter_context(mode, cfg.provide_session()) as d1, enter_context(mode, cfg.provide_session()) as d2:
            assert d1 is not d2
            assert isinstance(d1, driver_cls)
            d1._register_open_stream(stream)
            await settle(mode, d1.begin())
            assert d1.connection.in_transaction is True
            if raise_on_exit:
                raise RuntimeError("session failure")
    assert stream.closed_errors == [raise_on_exit]
    assert d1.connection is not native and d2.connection is not native
    assert native.in_transaction is False
    assert sum(1 for sql, _, _ in cluster.recorded_queries if sql == "RESET ALL") == 2

    async with enter_context(mode, cfg.provide_connection()) as conn:
        assert conn is native
        await settle(mode, conn.begin())
        assert conn.in_transaction is True
    assert native.in_transaction is False
    assert sum(1 for sql, _, _ in cluster.recorded_queries if sql == "RESET ALL") == 3
    await settle(mode, cfg.close())


async def test_postgres_provide_session_and_connection_forward_args_and_route_replicas(
    mode: Literal["sync", "async"],
) -> None:
    """PostgresSyncConfig and PostgresAsyncConfig forward session/connection kwargs, route replicas, and preserve direct state."""
    primary_cluster = _ResettableFakePostgresCluster()
    replica_cluster = _ResettableFakePostgresCluster()
    primary_cluster._conn.execute("CREATE TABLE pg_routes (id INTEGER)")
    replica_cluster._conn.execute("CREATE TABLE pg_routes (id INTEGER)")
    replica_cluster._conn.execute("INSERT INTO pg_routes VALUES (99)")
    replica_cluster._conn.commit()

    features: PostgresDriverFeatures = {"reset_session_on_release": True, "pooler_mode": "transaction"}
    spy_ctx: type[Any] = _PostgresForwardingSpyAsyncContext if mode == "async" else _PostgresForwardingSpySyncContext
    cfg_cls: type[Any] = PostgresAsyncConfig if mode == "async" else PostgresSyncConfig
    native_cls: type[Any] = AsyncPostgreSQLDriver if mode == "async" else SyncPostgreSQLDriver
    pool_cls: type[Any] = FakeAsyncPostgresPool if mode == "async" else FakeSyncPostgresPool
    spy_ctx.recorded = []

    spy_cls: Any = type(
        "_SpyPostgresConfig",
        (cfg_cls,),
        {"__slots__": (), "_session_context_class": spy_ctx, "_connection_context_class": spy_ctx},
    )
    spy_cfg = spy_cls(dsn="postgresql://primary.internal:6432/app", share_pool=False)
    async with enter_context(mode, spy_cfg.provide_session("read-only", timeout=12)) as sess_val:
        assert str(sess_val) == f"forwarded-{mode}"
    async with enter_context(mode, spy_cfg.provide_connection("direct", isolation="REPEATABLE READ")) as conn_val:
        assert str(conn_val) == f"forwarded-{mode}"
    assert spy_ctx.recorded[0][0] == ("read-only",)
    assert spy_ctx.recorded[0][1]["timeout"] == 12
    assert spy_ctx.recorded[1][0] == ("direct",)
    assert spy_ctx.recorded[1][1]["isolation"] == "REPEATABLE READ"

    primary_native = native_cls(
        PostgreSQLConfig(
            dsn="postgresql://pgbouncer.internal:6432/app",
            direct_dsn="postgresql://primary-direct.internal:5432/app",
            pooler_mode="transaction",
        ),
        pool=pool_cls(primary_cluster),
    )
    replica_native = native_cls(
        PostgreSQLConfig(
            dsn="postgresql://replica-pooler.internal:6432/app",
            direct_dsn="postgresql://replica-direct.internal:5432/app",
            pooler_mode="transaction",
        ),
        pool=pool_cls(replica_cluster),
    )
    replica_cfg = cfg_cls(
        replica_native.config,
        connection_instance=replica_native,
        share_pool=False,
        is_replica=True,
        driver_features=features,
    )
    primary_cfg = cfg_cls(
        primary_native.config,
        connection_instance=primary_native,
        share_pool=False,
        replicas=[replica_cfg],
        driver_features=features,
    )
    async with enter_context(mode, primary_cfg.provide_replica_session()) as rep_driver:
        assert await settle(mode, rep_driver.select("SELECT id FROM pg_routes")) == [{"id": 99}]
    assert len(primary_cluster.recorded_queries) == 0

    routing = primary_cfg.provide_routing_session()
    assert await settle(mode, routing.select("SELECT id FROM pg_routes")) == [{"id": 99}]
    await settle(mode, routing.execute("INSERT INTO pg_routes VALUES ($1)", 7))
    assert any("INSERT INTO pg_routes" in sql for sql, _, _ in primary_cluster.recorded_queries)

    direct_cfg = primary_cfg.derive_direct_config()
    assert direct_cfg.driver_config.dsn == "postgresql://primary-direct.internal:5432/app"
    assert direct_cfg.driver_config.pooler_mode == "session"
    assert direct_cfg.driver_features.get("reset_session_on_release") is True
    assert direct_cfg.has_replicas is True
    direct_replica = direct_cfg.replica_groups["default"].specs[0].config
    assert direct_replica.is_replica is True
    assert direct_replica.driver_config.dsn == "postgresql://replica-direct.internal:5432/app"
    assert direct_replica.driver_features.get("reset_session_on_release") is True
    await settle(mode, primary_cfg.close())


@pytest.mark.parametrize("engine", ["postgres", "oracle"])
async def test_postgres_and_oracle_session_cleanup_surfaces_rollback_and_chains_notes(
    engine: str,
    mode: Literal["sync", "async"],
) -> None:
    """Postgres and Oracle session contexts surface rollback failures with engine labels and keep body errors primary."""
    expected_label = "PostgreSQL" if engine == "postgres" else "Oracle"

    class _SyncRollbackConn:
        def __init__(self, *, fail_rollback: bool) -> None:
            self.in_transaction = False
            self._fail_rollback = fail_rollback
            self.rollbacks = 0

        def begin(self) -> None:
            self.in_transaction = True

        def rollback(self) -> None:
            self.rollbacks += 1
            if self._fail_rollback:
                raise RuntimeError(f"{engine} {mode} rollback boom")
            self.in_transaction = False

        def close(self) -> None:
            return None

    class _AsyncRollbackConn:
        def __init__(self, *, fail_rollback: bool) -> None:
            self._inner = _SyncRollbackConn(fail_rollback=fail_rollback)

        @property
        def in_transaction(self) -> bool:
            return self._inner.in_transaction

        @property
        def rollbacks(self) -> int:
            return self._inner.rollbacks

        async def begin(self) -> None:
            self._inner.begin()

        async def rollback(self) -> None:
            self._inner.rollback()

        async def close(self) -> None:
            return None

    conn_cls: type[Any] = _AsyncRollbackConn if mode == "async" else _SyncRollbackConn

    def _build_config(conn: Any) -> Any:
        if engine == "postgres":
            cfg_cls: type[Any] = PostgresAsyncConfig if mode == "async" else PostgresSyncConfig
            return cfg_cls(
                {"dsn": "postgresql://localhost:5432/app"},
                connection_instance=conn,
                share_pool=False,
                driver_features={"reset_session_on_release": True},
            )
        ora_cls: type[Any] = OracleAsyncConfig if mode == "async" else OracleSyncConfig
        return ora_cls(
            {
                "host": "ora.internal",
                "port": 1521,
                "service_name": "FREEPDB1",
                "user": "app_user",
                "password": "test-token-placeholder",
            },
            connection_instance=conn,
            share_pool=False,
            driver_features={"reset_session_on_release": True},
        )

    clean_conn = conn_cls(fail_rollback=False)
    async with enter_context(mode, _build_config(clean_conn).provide_session()) as clean_drv:
        await settle(mode, clean_drv.begin())
    assert clean_conn.rollbacks == 1 and clean_conn.in_transaction is False

    with pytest.raises(RuntimeError, match=f"{engine} {mode} rollback boom") as rb_exc_info:
        async with enter_context(mode, _build_config(conn_cls(fail_rollback=True)).provide_session()) as fail_drv:
            await settle(mode, fail_drv.begin())
    assert any(expected_label in note for note in (rb_exc_info.value.__notes__ or []))

    with pytest.raises(ValueError, match="body boom") as body_exc_info:
        async with enter_context(mode, _build_config(conn_cls(fail_rollback=True)).provide_session()) as body_drv:
            await settle(mode, body_drv.begin())
            raise ValueError("body boom")
    assert any(
        expected_label in note and f"{engine} {mode} rollback boom" in note
        for note in (body_exc_info.value.__notes__ or [])
    )


_OMITTED_STRATEGY: Any = object()


@pytest.mark.parametrize(
    ("strategy", "expected_sql"),
    [
        (_OMITTED_STRATEGY, "RESET ALL"),
        ("RESET ALL", "RESET ALL"),
        ("reset all", "RESET ALL"),
        ("DISCARD ALL", "DISCARD ALL"),
        ("discard all", "DISCARD ALL"),
        (None, None),
    ],
    ids=["omitted", "reset-all", "reset-all-lower", "discard-all", "discard-all-lower", "disabled-none"],
)
async def test_postgres_session_reset_statement_strategy(
    mode: Literal["sync", "async"],
    strategy: Any,
    expected_sql: str | None,
) -> None:
    """PostgresSyncConfig and PostgresAsyncConfig enforce session_reset_statement on release and across derivation."""
    cluster = _ResettableFakePostgresCluster()
    features: dict[str, Any] = {"reset_session_on_release": True, "pooler_mode": "transaction"}
    if strategy is not _OMITTED_STRATEGY:
        features["session_reset_statement"] = strategy

    pg_config = PostgreSQLConfig(
        dsn="postgresql://pgbouncer.internal:6432/app",
        direct_dsn="postgresql://primary-direct.internal:5432/app",
        pooler_mode="transaction",
    )
    native_cls: type[Any] = AsyncPostgreSQLDriver if mode == "async" else SyncPostgreSQLDriver
    pool_cls: type[Any] = FakeAsyncPostgresPool if mode == "async" else FakeSyncPostgresPool
    cfg_cls: type[Any] = PostgresAsyncConfig if mode == "async" else PostgresSyncConfig

    native = native_cls(pg_config, pool=pool_cls(cluster))
    cfg = cfg_cls(
        pg_config,
        connection_instance=native,
        share_pool=False,
        driver_features=cast("PostgresDriverFeatures", features),
    )
    assert cfg.driver_features.get("session_reset_statement") == expected_sql

    async with enter_context(mode, cfg.provide_session()) as driver:
        await settle(mode, driver.begin())
        assert driver.connection.in_transaction is True
    assert native.in_transaction is False

    async with enter_context(mode, cfg.provide_connection()) as conn:
        await settle(mode, conn.begin())
        assert conn.in_transaction is True
    assert native.in_transaction is False

    reset_queries = [q for q, _, _ in cluster.recorded_queries if q in ("RESET ALL", "DISCARD ALL")]
    assert reset_queries == ([] if expected_sql is None else [expected_sql, expected_sql])

    for derived in (
        cfg.derive_direct_config(),
        cfg.derive_pool(max_size=8),
        cfg.derive_pool(dsn="postgresql://replica.internal:5432/app"),
    ):
        assert "session_reset_statement" in derived.driver_features
        assert derived.driver_features["session_reset_statement"] == expected_sql
    await settle(mode, cfg.close())


@pytest.mark.parametrize("invalid_statement", ["", "RESET", "DISCARD", "SELECT 1", 123, True])
def test_postgres_session_reset_statement_rejects_invalid_values(
    mode: Literal["sync", "async"],
    invalid_statement: Any,
) -> None:
    """Invalid session_reset_statement values raise ImproperConfigurationError during config init and derivation."""
    config_cls: type[PostgresSyncConfig | PostgresAsyncConfig] = (
        PostgresAsyncConfig if mode == "async" else PostgresSyncConfig
    )
    with pytest.raises(ImproperConfigurationError, match="session_reset_statement"):
        config_cls(
            dsn="postgresql://localhost:5432/app",
            share_pool=False,
            driver_features=cast(
                "PostgresDriverFeatures",
                {"reset_session_on_release": True, "session_reset_statement": invalid_statement},
            ),
        )

    with pytest.raises(ImproperConfigurationError, match="session_reset_statement"):
        config_cls(
            PostgreSQLConfig(dsn="postgresql://localhost:5432/app"),
            share_pool=False,
            driver_features=cast(
                "PostgresDriverFeatures",
                {"session_reset_statement": invalid_statement},
            ),
        )

    valid_cfg = config_cls(
        dsn="postgresql://localhost:5432/app",
        share_pool=False,
        driver_features={"reset_session_on_release": True},
    )
    with pytest.raises(ImproperConfigurationError, match="session_reset_statement"):
        valid_cfg.derive_pool(
            dsn="postgresql://replica.internal:5432/app",
            driver_features_overrides={"session_reset_statement": invalid_statement},
        )


@pytest.mark.parametrize(
    "engine_name",
    ["postgres", "mysql", "mssql", "db2", "sybase", "databricks", "datafusion", "oracle"],
)
async def test_newly_enabled_engines_hit_raw_select_executor(
    mode: Literal["sync", "async"],
    engine_name: str,
) -> None:
    """Verify warm `select()` and `select_one()` hit `_raw_select_executor` on all 8 newly enabled engines."""
    drivers: dict[str, tuple[type[Any], type[Any]]] = {
        "postgres": (SQLSpecPostgresSyncDriver, SQLSpecPostgresAsyncDriver),
        "mysql": (MySQLSyncDriver, MySQLAsyncDriver),
        "mssql": (MSSQLSyncDriver, MSSQLAsyncDriver),
        "db2": (DB2SyncDriver, DB2AsyncDriver),
        "sybase": (SybaseSyncDriver, SybaseAsyncDriver),
        "databricks": (DatabricksSyncDriver, DatabricksAsyncDriver),
        "datafusion": (DataFusionSyncDriver, DataFusionAsyncDriver),
        "oracle": (SQLSpecOracleSyncDriver, SQLSpecOracleAsyncDriver),
    }
    is_async = mode == "async"
    driver_cls = drivers[engine_name][1 if is_async else 0]
    assert driver_cls._enable_raw_select_executor is True

    class _RawSelectCursor:
        def __init__(self) -> None:
            self.description = (("n", None, None, None, None, None, None),)
            self.rowcount = 1
            self.lastrowid = None

        def execute(self, _sql: str, _params: Any = None) -> None:
            return None

        def fetchall(self) -> list[tuple[int]]:
            return [(7,)]

        def close(self) -> None:
            return None

    class _AsyncRawSelectCursor:
        def __init__(self) -> None:
            self.description = (("n", None, None, None, None, None, None),)
            self.rowcount = 1
            self.lastrowid = None

        async def execute(self, _sql: str, _params: Any = None) -> None:
            return None

        async def fetchall(self) -> list[tuple[int]]:
            return [(7,)]

        async def close(self) -> None:
            return None

    class _SyncNative:
        def execute_with_description(
            self, _sql: str, _params: Any = (), *, list_names: bool = False
        ) -> tuple[list[tuple[int]], tuple[str] | list[str]]:
            return ([(7,)], ["n"] if list_names else ("n",))

        def execute_dml(self, _sql: str, _params: Any = ()) -> tuple[int, None]:
            return (1, None)

        def cursor(self) -> _RawSelectCursor:
            return _RawSelectCursor()

        def checkout_cursor(self) -> Any:
            @contextlib.contextmanager
            def _ctx() -> Any:
                yield _RawSelectCursor()

            return _ctx()

    class _AsyncNative:
        async def execute_with_description(
            self, _sql: str, _params: Any = (), *, list_names: bool = False
        ) -> tuple[list[tuple[int]], tuple[str] | list[str]]:
            return ([(7,)], ["n"] if list_names else ("n",))

        async def execute_dml(self, _sql: str, _params: Any = ()) -> tuple[int, None]:
            return (1, None)

        def cursor(self) -> _AsyncRawSelectCursor:
            return _AsyncRawSelectCursor()

        def checkout_cursor(self) -> Any:
            @contextlib.asynccontextmanager
            async def _ctx() -> Any:
                yield _AsyncRawSelectCursor()

            return _ctx()

    driver = driver_cls(_AsyncNative() if is_async else _SyncNative())
    assert driver._raw_select_executor is not None
    raw_hits = 0
    orig_raw = driver._raw_select_executor

    if is_async:

        async def _counting_raw(*args: Any, **kwargs: Any) -> Any:
            nonlocal raw_hits
            raw_hits += 1
            return await orig_raw(*args, **kwargs)

        driver._raw_select_executor = _counting_raw
    else:

        def _counting_raw_sync(*args: Any, **kwargs: Any) -> Any:
            nonlocal raw_hits
            raw_hits += 1
            return orig_raw(*args, **kwargs)

        driver._raw_select_executor = _counting_raw_sync

    sql = "SELECT 7 AS n"
    assert await settle(mode, driver.select(sql)) == [{"n": 7}]
    assert await settle(mode, driver.select(sql)) == [{"n": 7}]
    assert await settle(mode, driver.select_one(sql)) == {"n": 7}
    assert raw_hits == 2


@pytest.mark.parametrize(
    ("raw_value", "expected"),
    [
        ([], PgJSON([])),
        ((1, 2), PgJSON((1, 2))),
        (True, PgJSON(True)),
        (42, PgJSON(42)),
        (3.5, PgJSON(3.5)),
        ({"a": (1, 2)}, PgJSON({"a": (1, 2)})),
        ('{"already": true}', '{"already": true}'),
        (None, None),
    ],
)
def test_postgres_json_cast_and_typed_parameter_coercion(raw_value: Any, expected: Any) -> None:
    """PostgreSQL JSON/JSONB casts and TypedParameter coercions wrap containers and scalars in PgJSON."""
    coerced = coerce_postgres_json_casts([raw_value, "plain"], {1: "JSONB"})
    assert coerced == [expected, "plain"]
    many_coerced = coerce_postgres_json_casts([[raw_value, "plain"]], {1: "JSON"}, is_many=True)
    assert many_coerced == [[expected, "plain"]]
    stmt_cfg = build_postgres_statement_config()
    type_map = stmt_cfg.parameter_config.type_coercion_map or {}
    unwrap = type_map[TypedParameter]
    assert unwrap(TypedParameter(raw_value, type(raw_value), semantic_name="JSONB")) == expected


def _seed_cluster() -> FakePostgresCluster:
    """Create a FakePostgresCluster pre-seeded with the test ``items`` table."""
    cluster = FakePostgresCluster()
    cluster._conn.execute("CREATE TABLE items (id INTEGER, name TEXT)")
    cluster._conn.execute("INSERT INTO items (id, name) VALUES (7, 'alpha')")
    return cluster


@pytest.mark.parametrize("builder", [build_postgres_statement_config, build_oracle_statement_config])
def test_native_statement_configuration_isolated_across_cache_modes(
    builder: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Reuse bind planning without sharing mutable SQLSpec configuration between drivers."""
    cache = get_cache_config()
    for enabled in (True, False, True):
        monkeypatch.setattr(cache, "compiled_cache_enabled", enabled)
        config = builder()
        assert config.enable_caching is enabled
        assert builder(config) is config
        parameters = config.parameter_config
        assert parameters.json_serializer is encode_json
        assert parameters.json_deserializer is decode_json
        assert parameters.allow_mixed_parameter_styles
        assert parameters.type_coercion_map.pop(TypedParameter)(TypedParameter(42, int)) == 42
        other = builder()
        assert other is not config
        assert TypedParameter in other.parameter_config.type_coercion_map


def test_postgres_and_oracle_typed_parameters_preserve_native_bind_styles() -> None:
    """Named and positional binds reach each engine in its native placeholder syntax."""
    params = {"x": TypedParameter(7, int)}
    postgres = SQL("SELECT :x AS n", params, statement_config=build_postgres_statement_config())
    assert postgres.compile() == ("SELECT $1 AS n", (7,))
    oracle = build_oracle_statement_config()
    named = SQL("SELECT :x AS n FROM dual", params, statement_config=oracle)
    assert named.compile() == ("SELECT :x AS n FROM dual", {"x": 7})
    positional = SQL("SELECT :1 AS n FROM dual", TypedParameter(9, int), statement_config=oracle)
    assert positional.compile() == ("SELECT :1 AS n FROM dual", [9])


def test_postgres_sqlspec_execution_style_is_numeric() -> None:
    """Both sync and async PostgreSQL SQLSpec adapters default directly to NUMERIC ($N) binds."""
    assert SQLSpecPostgresSyncDriver._execution_parameter_style is ParameterStyle.NUMERIC
    assert SQLSpecPostgresAsyncDriver._execution_parameter_style is ParameterStyle.NUMERIC
    sync_cfg = SQLSpecPostgresSyncDriver._default_statement_config().parameter_config
    async_cfg = SQLSpecPostgresAsyncDriver._default_statement_config().parameter_config
    assert sync_cfg.default_execution_parameter_style is ParameterStyle.NUMERIC
    assert async_cfg.default_execution_parameter_style is ParameterStyle.NUMERIC


def test_compile_postgres_numeric_transport_preserves_transformers_filters_and_unwraps_typed() -> None:
    """Helper preserves statement_transformers, applies StatementFilters once, and unwraps TypedParameter."""
    cluster = _seed_cluster()
    pool = FakeSyncPostgresPool(cluster)
    native = SyncPostgreSQLDriver(PostgreSQLConfig(dsn="postgresql://localhost:5432/app"), pool=pool)
    seen_transforms: list[tuple[str, Any]] = []

    def transformer(expression: Any, parameters: Any) -> tuple[Any, Any]:
        seen_transforms.append((type(expression).__name__, parameters))
        return expression, parameters

    cfg = SQLSpecPostgresSyncDriver._default_statement_config().replace(
        enable_parsing=True,
        statement_transformers=[transformer],
    )
    adapter = SQLSpecPostgresSyncDriver(native, statement_config=cfg)
    try:
        prepared, compiled_sql, bound = compile_postgres_numeric_transport(
            adapter,
            SQL("SELECT id, name FROM items WHERE id = ?", TypedParameter(7, int, "item_id"), statement_config=cfg),
            (LimitOffsetFilter(limit=10, offset=5),),
        )
        assert prepared.statement_config is cfg
        assert compiled_sql == "SELECT id, name FROM items WHERE id = $1 LIMIT $2 OFFSET $3"
        assert tuple(bound) == (7, 10, 5)
        assert len(seen_transforms) >= 1

        rows = adapter.select(
            "SELECT id, name FROM items WHERE id = ?",
            TypedParameter(7, int, "item_id"),
            LimitOffsetFilter(limit=5, offset=0),
        )
        assert rows == [{"id": 7, "name": "alpha"}]
        assert cluster.recorded_queries[-1][:2] == (
            "SELECT id, name FROM items WHERE id = $1 LIMIT $2 OFFSET $3",
            (7, 5, 0),
        )
    finally:
        native.close()


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_postgres_stack_and_rls_emit_numeric_dollar_binds(mode: Literal["sync", "async"]) -> None:
    """Sync and async SQLSpec pipeline stacks and tenant RLS setters execute with $N binds and unwrapped params."""
    cluster = FakePostgresCluster()
    cluster._conn.execute("CREATE TABLE items (id INTEGER, name TEXT)")
    pool_cls: dict[Literal["sync", "async"], type[Any]] = {
        "sync": FakeSyncPostgresPool,
        "async": FakeAsyncPostgresPool,
    }
    native_cls: dict[Literal["sync", "async"], type[Any]] = {
        "sync": SyncPostgreSQLDriver,
        "async": AsyncPostgreSQLDriver,
    }
    adapter_cls: dict[Literal["sync", "async"], type[Any]] = {
        "sync": SQLSpecPostgresSyncDriver,
        "async": SQLSpecPostgresAsyncDriver,
    }
    config_cls: dict[Literal["sync", "async"], type[Any]] = {
        "sync": PostgresSyncConfig,
        "async": PostgresAsyncConfig,
    }
    native = native_cls[mode](
        PostgreSQLConfig(dsn="postgresql://localhost:5432/app"),
        pool=pool_cls[mode](cluster),
    )
    try:
        adapter = adapter_cls[mode](
            native,
            statement_config=config_cls[mode](native.config).statement_config,
        )
        results = await settle(
            mode,
            adapter.execute_stack(
                StatementStack()
                .push_execute("INSERT INTO items (id, name) VALUES (?, ?)", TypedParameter(7, int, "id"), "alpha")
                .push_execute("SELECT id, name FROM items WHERE id = ?", 7, LimitOffsetFilter(limit=1, offset=0))
            ),
        )
        assert results[0].rows_affected == 1
        assert results[1].get_result().get_data() == [{"id": 7, "name": "alpha"}]
        assert [(sql, params) for sql, params, _ in cluster.recorded_queries[:2]] == [
            ("INSERT INTO items (id, name) VALUES ($1, $2)", (7, "alpha")),
            ("SELECT id, name FROM items WHERE id = $1 LIMIT $2 OFFSET $3", (7, 1, 0)),
        ]

        cluster.recorded_queries.clear()
        predicate_sql = await settle(
            mode,
            adapter.apply_tenant_predicate(TenantPredicate(table_alias="o", tenant_value="acme")),
        )
        assert predicate_sql == "o.tenant_id = $1"
        assert [(sql, params) for sql, params, _ in cluster.recorded_queries] == [
            ("SELECT set_config($1, $2, $3)", ("app.tenant_id", "acme", True))
        ]
    finally:
        await settle(mode, native.close())


@pytest.mark.parametrize("dialect_cls", [SyncPostgreSQLDialect, AsyncPostgreSQLDialect])
def test_sqlalchemy_postgres_dialects_compile_numeric_dollar(dialect_cls: type[Any]) -> None:
    """Both sync and async SQLAlchemy PostgreSQL dialects use numeric_dollar and compile $1..$N binds."""
    assert dialect_cls.default_paramstyle == "numeric_dollar"
    assert dialect_cls.paramstyle == "numeric_dollar"
    assert dialect_cls.import_dbapi().paramstyle == "numeric_dollar"

    dialect = dialect_cls(dbapi=dialect_cls.import_dbapi())
    assert dialect.paramstyle == "numeric_dollar"
    assert dialect.positional is True

    items = table("items", column("id"), column("name"))
    stmt = select(items.c.id).where(
        items.c.id == bindparam("id", 7),
        items.c.name == bindparam("name", "alpha"),
    )
    compiled = stmt.compile(dialect=dialect)
    assert "$1" in compiled.string
    assert "$2" in compiled.string
    assert compiled.positiontup == ["id", "name"]


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("code_value", [None, "abc"])
async def test_postgres_repeated_named_colon_parameter_compiles_to_reused_numeric_placeholder(
    mode: Literal["sync", "async"],
    code_value: str | None,
) -> None:
    """Repeated :name binds compile to reused $N placeholders with one positional parameter value."""
    cluster = FakePostgresCluster()
    cfg = PostgreSQLConfig(dsn="postgresql://localhost:5432/app")
    if mode == "async":
        native: Any = AsyncPostgreSQLDriver(cfg, pool=FakeAsyncPostgresPool(cluster))
        adapter: Any = SQLSpecPostgresAsyncDriver(
            native,
            statement_config=PostgresAsyncConfig(cfg).statement_config,
        )
    else:
        native = SyncPostgreSQLDriver(cfg, pool=FakeSyncPostgresPool(cluster))
        adapter = SQLSpecPostgresSyncDriver(
            native,
            statement_config=PostgresSyncConfig(cfg).statement_config,
        )

    try:
        _, compiled_sql, bound = compile_postgres_numeric_transport(
            adapter,
            "SELECT * FROM t WHERE (:code IS NULL OR code = :code)",
            ({"code": code_value},),
        )
        assert compiled_sql == "SELECT * FROM t WHERE ($1 IS NULL OR code = $1)"
        assert tuple(bound) == (code_value,)

        _, multi_sql, multi_bound = compile_postgres_numeric_transport(
            adapter,
            "SELECT * FROM t WHERE (:code IS NULL OR code = :code) AND (tenant = :tenant OR fallback = :tenant)",
            ({"code": code_value, "tenant": "acme"},),
        )
        assert multi_sql == "SELECT * FROM t WHERE ($1 IS NULL OR code = $1) AND (tenant = $2 OR fallback = $2)"
        assert tuple(multi_bound) == (code_value, "acme")
    finally:
        await settle(mode, native.close())


class _FakeOracleCursor:
    """Minimal sync Oracle cursor double backed by `_FakeOracleClient`."""

    def __init__(self, client: "_FakeOracleClient") -> None:
        self._client = client
        self.description: tuple[tuple[Any, ...], ...] | None = None
        self.rowcount: int = -1
        self.lastrowid: Any = None
        self.out_binds: dict[str, Any] = {}
        self._rows: list[tuple[Any, ...]] = []

    def execute(self, sql: str, params: Any = None, *, out_binds: Any = None) -> int:
        _ = out_binds
        upper = sql.lstrip().upper()
        if upper.startswith(("SELECT", "WITH")):
            self._client.executed.append((sql, params, {"select": True}))
            cols = list(self._client.rows[0].keys()) if self._client.rows else []
            self.description = tuple((col, None, None, None, None, None, None) for col in cols)
            self._rows = [tuple(row.get(col) for col in cols) for row in self._client.rows]
            self.rowcount = -1
            return 0
        self._client.executed.append((sql, params, {}))
        self.description = None
        self._rows = []
        self.rowcount = 1
        return 1

    def executemany(self, sql: str, parameter_sets: Any) -> int:
        batch = list(parameter_sets)
        self._client.executed.append((sql, batch, {"many": True}))
        self.description = None
        self._rows = []
        self.rowcount = len(batch)
        return len(batch)

    def fetchall(self) -> list[tuple[Any, ...]]:
        rows = self._rows
        self._rows = []
        return rows

    def close(self) -> None:
        return None


class _FakeOracleSessionlessCursor(_FakeOracleCursor):
    """Fake Oracle cursor accepting `suspend_on_success` for 26ai sessionless tests."""

    def execute(
        self,
        sql: str,
        params: Any = None,
        *,
        suspend_on_success: bool = False,
        out_binds: Any = None,
    ) -> int:
        if suspend_on_success:
            _ = out_binds
            self._client.executed.append((sql, params, {"suspend_on_success": True}))
            self.description = None
            self._rows = []
            self.rowcount = 1
            return 1
        return super().execute(sql, params, out_binds=out_binds)


class _FakeAsyncOracleCursor:
    """Async Oracle cursor double delegating to `_FakeOracleCursor`."""

    def __init__(self, client: "_FakeAsyncOracleClient") -> None:
        self._sync = _FakeOracleCursor(client._sync)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._sync, name)

    async def execute(self, sql: str, params: Any = None, *, out_binds: Any = None) -> int:
        return self._sync.execute(sql, params, out_binds=out_binds)

    async def executemany(self, sql: str, parameter_sets: Any) -> int:
        return self._sync.executemany(sql, parameter_sets)

    async def fetchall(self) -> list[tuple[Any, ...]]:
        return self._sync.fetchall()

    async def close(self) -> None:
        return None


class _FakeAsyncOracleSessionlessCursor(_FakeAsyncOracleCursor):
    """Async fake Oracle cursor accepting `suspend_on_success` for 26ai sessionless tests."""

    def __init__(self, client: "_FakeAsyncOracleClient") -> None:
        self._sync = _FakeOracleSessionlessCursor(client._sync)

    async def execute(
        self, sql: str, params: Any = None, *, suspend_on_success: bool = False, out_binds: Any = None
    ) -> int:
        return cast("_FakeOracleSessionlessCursor", self._sync).execute(
            sql, params, suspend_on_success=suspend_on_success, out_binds=out_binds
        )


class _FakeOracleClient:
    """In-memory fake Oracle connection double for SQLSpec adapter session and 26ai lifecycle tests."""

    def __init__(self, *, rows: list[dict[str, Any]] | None = None, supports_sessionless: bool = True) -> None:
        self.executed: list[tuple[str, Any, dict[str, Any]]] = []
        self.rows: list[dict[str, Any]] = list(rows) if rows is not None else []
        self.in_transaction: bool = False
        self.rollbacks: int = 0
        self.commits: int = 0
        self.closed: bool = False
        self.transaction_priority: Any = None
        self.client_identifier: str | None = None
        self.sessionless_calls: list[tuple[str, Any]] = []
        self._supports_sessionless = supports_sessionless

    def begin(self) -> None:
        self.in_transaction = True

    def commit(self) -> None:
        self.in_transaction = False
        self.commits += 1

    def rollback(self) -> None:
        self.in_transaction = False
        self.rollbacks += 1

    def execute(self, sql: str, params: Any = None) -> int:
        self.executed.append((sql, params, {}))
        return 1

    def select(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        self.executed.append((sql, params, {"select": True}))
        return list(self.rows)

    def query_with_columns(self, sql: str, params: Any = None) -> tuple[list[dict[str, Any]], list[str]]:
        self.executed.append((sql, params, {"select": True}))
        cols = list(self.rows[0].keys()) if self.rows else []
        return list(self.rows), cols

    @contextlib.contextmanager
    def checkout_cursor(self) -> Any:
        cursor = _FakeOracleCursor(self)
        try:
            yield cursor
        finally:
            cursor.close()

    def close(self) -> None:
        self.closed = True


class _FakeOracleSessionlessClient(_FakeOracleClient):
    """Fake Oracle connection exposing native 26ai sessionless transaction methods."""

    @contextlib.contextmanager
    def checkout_cursor(self) -> Any:
        cursor = _FakeOracleSessionlessCursor(self)
        try:
            yield cursor
        finally:
            cursor.close()

    def execute(self, sql: str, params: Any = None, *, suspend_on_success: bool = False) -> int:
        self.executed.append((sql, params, {"suspend_on_success": suspend_on_success}))
        return 1

    def begin_sessionless_transaction(
        self,
        transaction_id: bytes | None = None,
        *,
        timeout: int = 60,
        defer_round_trip: bool = True,
    ) -> bytes:
        txid = transaction_id if transaction_id is not None else b"generated-txid"
        self.in_transaction = True
        self.sessionless_calls.append(("begin", (txid, timeout, defer_round_trip)))
        return txid

    def resume_sessionless_transaction(
        self,
        transaction_id: bytes,
        *,
        timeout: int = 60,
        defer_round_trip: bool = True,
    ) -> bytes:
        self.in_transaction = True
        self.sessionless_calls.append(("resume", (transaction_id, timeout, defer_round_trip)))
        return transaction_id

    def suspend_sessionless_transaction(self) -> None:
        self.in_transaction = False
        self.sessionless_calls.append(("suspend", None))


class _FakeAsyncOracleClient:
    """Async fake Oracle connection delegating to `_FakeOracleClient`."""

    def __init__(self, *, rows: list[dict[str, Any]] | None = None, supports_sessionless: bool = True) -> None:
        self._sync = _FakeOracleClient(rows=rows, supports_sessionless=supports_sessionless)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._sync, name)

    def __setattr__(self, name: str, value: Any) -> None:
        if name == "_sync":
            super().__setattr__(name, value)
        else:
            setattr(self._sync, name, value)

    async def begin(self) -> None:
        self._sync.begin()

    async def commit(self) -> None:
        self._sync.commit()

    async def rollback(self) -> None:
        self._sync.rollback()

    async def execute(self, sql: str, params: Any = None) -> int:
        return self._sync.execute(sql, params)

    async def select(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        return self._sync.select(sql, params)

    async def query_with_columns(self, sql: str, params: Any = None) -> tuple[list[dict[str, Any]], list[str]]:
        return self._sync.query_with_columns(sql, params)

    @contextlib.asynccontextmanager
    async def checkout_cursor(self) -> Any:
        cursor = _FakeAsyncOracleCursor(self)
        try:
            yield cursor
        finally:
            await cursor.close()

    async def close(self) -> None:
        self._sync.close()


class _FakeAsyncOracleSessionlessClient(_FakeAsyncOracleClient):
    """Async fake Oracle connection exposing native 26ai sessionless transaction methods."""

    @contextlib.asynccontextmanager
    async def checkout_cursor(self) -> Any:
        cursor = _FakeAsyncOracleSessionlessCursor(self)
        try:
            yield cursor
        finally:
            await cursor.close()

    async def execute(self, sql: str, params: Any = None, *, suspend_on_success: bool = False) -> int:
        self.executed.append((sql, params, {"suspend_on_success": suspend_on_success}))
        return 1

    async def begin_sessionless_transaction(
        self, transaction_id: bytes | None = None, *, timeout: int = 60, defer_round_trip: bool = True
    ) -> bytes:
        txid = transaction_id if transaction_id is not None else b"async-generated-txid"
        self.in_transaction = True
        self.sessionless_calls.append(("begin", (txid, timeout, defer_round_trip)))
        return txid

    async def resume_sessionless_transaction(
        self, transaction_id: bytes, *, timeout: int = 60, defer_round_trip: bool = True
    ) -> bytes:
        self.in_transaction = True
        self.sessionless_calls.append(("resume", (transaction_id, timeout, defer_round_trip)))
        return transaction_id

    async def suspend_sessionless_transaction(self) -> None:
        self.in_transaction = False
        self.sessionless_calls.append(("suspend", None))


@pytest.mark.parametrize("raise_on_exit", [False, True], ids=["clean-exit", "error-exit"])
async def test_oracle_session_isolation_cleanup_hook_and_reset_on_release(
    mode: Literal["sync", "async"],
    raise_on_exit: bool,
) -> None:
    """OracleSyncConfig and OracleAsyncConfig isolate sessions, close streams, apply hooks, rollback, reset, and mark closed."""
    hook = OracleSessionContextConfig(
        client_identifier="tenant-user-42",
        contexts={"APP_CTX": {"TENANT_ID": "acme"}},
        reset_package=True,
        reset_on_release=True,
    )
    features: OracleDriverFeatures = {"reset_session_on_release": True, "session_context_hook": hook}
    conn_params: OracleConnectionParams = {
        "host": "ora.internal",
        "port": 1521,
        "service_name": "FREEPDB1",
        "user": "app_user",
        "password": "test-token-placeholder",
        "stmtcachesize": 128,
    }
    pool_params: OraclePoolParams = {"min_size": 1, "max_size": 5}
    conn: Any = _FakeAsyncOracleClient() if mode == "async" else _FakeOracleClient()
    cfg_cls: type[Any] = OracleAsyncConfig if mode == "async" else OracleSyncConfig
    driver_cls: type[Any] = SQLSpecOracleAsyncDriver if mode == "async" else SQLSpecOracleSyncDriver

    cfg = cfg_cls(
        conn_params,
        pool_config=pool_params,
        connection_instance=conn,
        share_pool=False,
        driver_features=features,
    )
    assert cfg.driver_config.statement_cache_size == 128
    assert cfg.driver_config.pool_max_size == 5

    stream = TrackingStream()
    with pytest.raises(RuntimeError, match="oracle session error") if raise_on_exit else contextlib.nullcontext():
        async with enter_context(mode, cfg.provide_session()) as d1, enter_context(mode, cfg.provide_session()) as d2:
            assert d1 is not d2
            assert isinstance(d1, driver_cls)
            d1._register_open_stream(stream)
            await settle(mode, d1.begin())
            assert conn.in_transaction is True
            if raise_on_exit:
                raise RuntimeError("oracle session error")

    assert stream.closed_errors == [raise_on_exit]
    assert d1.connection is not conn and d2.connection is not conn
    assert not cast("bool", conn.in_transaction) and conn.rollbacks >= 1
    sql_log = [sql for sql, _, _ in conn.executed]
    for marker in (
        "DBMS_SESSION.SET_IDENTIFIER",
        "DBMS_SESSION.SET_CONTEXT",
        "DBMS_SESSION.CLEAR_IDENTIFIER",
        "DBMS_SESSION.CLEAR_CONTEXT",
        "DBMS_SESSION.RESET_PACKAGE",
    ):
        assert any(marker in sql for sql in sql_log)

    async with enter_context(mode, cfg.provide_connection()) as leased:
        assert cast("Any", leased) is conn
        await settle(mode, leased.begin())
    assert not cast("bool", conn.in_transaction) and conn.client_identifier is None
    await settle(mode, cfg.close())


async def test_oracle_replicas_routing_session_and_fallback(mode: Literal["sync", "async"]) -> None:
    """OracleSyncConfig and OracleAsyncConfig route replica reads and primary writes cleanly."""
    client_cls: type[Any] = _FakeAsyncOracleClient if mode == "async" else _FakeOracleClient
    cfg_cls: type[Any] = OracleAsyncConfig if mode == "async" else OracleSyncConfig
    primary_conn = client_cls()
    replica_conn = client_cls(rows=[{"id": 42}])
    replica_cfg = cfg_cls(
        "oracle://scott:test-token-placeholder@replica.internal:1521/FREEPDB1",
        connection_instance=replica_conn,
        share_pool=False,
        is_replica=True,
    )
    primary_cfg = cfg_cls(
        "oracle://scott:test-token-placeholder@primary.internal:1521/FREEPDB1",
        connection_instance=primary_conn,
        share_pool=False,
        replicas=[replica_cfg],
    )
    assert primary_cfg.has_replicas is True
    async with enter_context(mode, primary_cfg.provide_replica_session()) as rep_driver:
        assert await settle(mode, rep_driver.select("SELECT id FROM orders_view")) == [{"id": 42}]
    assert len(primary_conn.executed) == 0

    routing = primary_cfg.provide_routing_session()
    assert await settle(mode, routing.select("SELECT id FROM orders_view")) == [{"id": 42}]
    await settle(mode, routing.execute("INSERT INTO orders_view (id) VALUES (:1)", 7))
    assert any("INSERT INTO orders_view" in sql for sql, _, _ in primary_conn.executed)
    await settle(mode, primary_cfg.close())


@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        ({"_metadata": {"etag": "ABC123"}}, "ABC123"),
        ({"DATA": {"_metadata": {"etag": "DEF456"}, "name": "order"}}, "DEF456"),
        ({"data": '{"_metadata": {"etag": "GHI789"}}'}, "GHI789"),
        ('{"_metadata": {"etag": "JKL012"}}', "JKL012"),
        (b'{"data": {"_metadata": {"etag": "MNO345"}}}', "MNO345"),
        ({"id": 1}, None),
        ("not-json", None),
    ],
)
def test_oracle_duality_view_etag_extract_inject_and_update_sql(
    payload: Mapping[str, Any] | str | bytes,
    expected: str | None,
) -> None:
    """Oracle 26ai Duality View helpers extract, inject, and validate optimistic-concurrency UPDATE SQL."""
    assert extract_duality_view_etag(payload) == expected

    doc: dict[str, Any] = {"orderId": 10, "_metadata": {"asof": "123"}}
    injected = inject_duality_view_etag(doc, "ETAG99")
    assert injected["_metadata"] == {"asof": "123", "etag": "ETAG99"}
    assert "_metadata" in doc and "etag" not in doc["_metadata"]

    sql = build_duality_etag_update_sql("APP.ORDERS_DV", id_column="ORDER_ID", data_column="DOC", etag_param="etag")
    assert sql == (
        "UPDATE APP.ORDERS_DV SET DOC = :data WHERE ORDER_ID = :id AND JSON_VALUE(DOC, '$._metadata.etag') = :etag"
    )
    with pytest.raises(ImproperConfigurationError):
        build_duality_etag_update_sql("ORDERS_DV; DROP TABLE users")
    with pytest.raises(ImproperConfigurationError):
        build_duality_etag_update_sql("ORDERS_DV", id_column="ID = 1 OR 1=1")


async def test_oracle_26ai_sessionless_transaction_priority_and_unsupported_error(
    mode: Literal["sync", "async"],
) -> None:
    """Sessionless transactions, suspend_on_success, transaction priority, and DialectNotSupportedError behave cleanly."""
    conn: Any = _FakeAsyncOracleSessionlessClient() if mode == "async" else _FakeOracleSessionlessClient()
    driver_cls: type[Any] = SQLSpecOracleAsyncDriver if mode == "async" else SQLSpecOracleSyncDriver
    driver = driver_cls(conn)

    await settle(mode, driver.set_transaction_priority("HIGH"))
    assert conn.transaction_priority == "HIGH"
    with pytest.raises(ImproperConfigurationError):
        await settle(mode, driver.set_transaction_priority("CRITICAL"))

    async with enter_context(mode, driver.sessionless_transaction("tx-order-1", timeout=30)) as txid:
        assert txid == b"tx-order-1"
        assert driver.sessionless_transaction_id == b"tx-order-1"
        await settle(mode, driver.execute("INSERT INTO orders VALUES (:id)", id=1))
    assert driver.sessionless_transaction_id is None
    assert [op for op, _ in conn.sessionless_calls] == ["begin", "suspend"]

    with pytest.raises(RuntimeError, match="boom"):
        async with enter_context(
            mode, driver.sessionless_transaction("tx-order-1", resume=True, rollback_on_error=True)
        ):
            raise RuntimeError("boom")
    assert conn.rollbacks == 1 and driver.sessionless_transaction_id is None

    await settle(mode, driver.begin_sessionless_transaction("tx-order-2"))
    await settle(mode, driver.execute("UPDATE orders SET status = :s", s="done", suspend_on_success=True))
    assert conn.executed[-1][2]["suspend_on_success"] is True
    assert driver.sessionless_transaction_id is None

    with pytest.raises(ImproperConfigurationError):
        await settle(mode, driver.begin_sessionless_transaction("x" * 65))
    with pytest.raises(ImproperConfigurationError):
        await settle(mode, driver.begin_sessionless_transaction("tx-ok", timeout=0))

    unsupported = driver_cls(_FakeAsyncOracleClient() if mode == "async" else _FakeOracleClient())
    with pytest.raises(SQLSpecDialectNotSupportedError, match="sessionless"):
        await settle(mode, unsupported.begin_sessionless_transaction("tx-unsupported"))
    with pytest.raises(SQLSpecDialectNotSupportedError, match="sessionless"):
        await settle(mode, unsupported.resume_sessionless_transaction("tx-unsupported"))
    with pytest.raises(SQLSpecDialectNotSupportedError, match="sessionless"):
        await settle(mode, unsupported.suspend_sessionless_transaction())
    with pytest.raises(SQLSpecDialectNotSupportedError, match="sessionless"):
        await settle(mode, unsupported.execute("UPDATE orders SET status = :s", s="done", suspend_on_success=True))


class _CountingOracleSyncCursor(CountingSyncCursor):
    """Proxy around a sync Oracle cursor counting native execute and fetchall calls."""

    def __init__(self, inner: Any, counts: dict[str, int]) -> None:
        super().__init__(inner, counts)

    def execute(self, sql: str, params: Any = (), *, out_binds: Any = None) -> Any:
        if out_binds is not None:
            self._bump("execute")
            assert self._inner is not None
            return self._inner.execute(sql, params, out_binds=out_binds)
        return super().execute(sql, params)

    @property
    def out_binds(self) -> Any:
        assert self._inner is not None
        return self._inner.out_binds


class _CountingOracleAsyncCursor(CountingAsyncCursor):
    """Proxy around an async Oracle cursor counting native execute and fetchall calls."""

    def __init__(self, inner: Any, counts: dict[str, int]) -> None:
        super().__init__(inner, counts)

    async def execute(self, sql: str, params: Any = (), *, out_binds: Any = None) -> Any:
        if out_binds is not None:
            self._bump("execute")
            return await self._inner.execute(sql, params, out_binds=out_binds)
        return await super().execute(sql, params)

    @property
    def out_binds(self) -> Any:
        return self._inner.out_binds


class _CountingOracleDriverProxyBase:
    """Shared proxy state wrapping an Oracle driver with `checkout_cursor()` call counting."""

    def __init__(self, inner: Any) -> None:
        self._inner = inner
        self.config = inner.config
        self.counts: dict[str, int] = {}
        self.checkout_calls: int = 0
        self.execute_with_description = inner.execute_with_description
        self.execute_dml = inner.execute_dml

    @property
    def _last_out_binds(self) -> Any:
        return self._inner.out_binds

    @_last_out_binds.setter
    def _last_out_binds(self, value: Any) -> None:
        self._inner._last_out_binds = value

    @property
    def out_binds(self) -> Any:
        return self._last_out_binds


class _CountingOracleSyncDriverProxy(_CountingOracleDriverProxyBase):
    """Proxy around `SyncOracleDriver` wrapping `checkout_cursor()` with call counting."""

    @contextlib.contextmanager
    def checkout_cursor(self, *, lazy_begin: bool = False) -> Generator[_CountingOracleSyncCursor]:
        self.checkout_calls += 1
        with self._inner.checkout_cursor(lazy_begin=lazy_begin) as cur:
            yield _CountingOracleSyncCursor(cur, self.counts)


class _CountingOracleAsyncDriverProxy(_CountingOracleDriverProxyBase):
    """Proxy around `AsyncOracleDriver` wrapping `checkout_cursor()` with call counting."""

    @contextlib.asynccontextmanager
    async def checkout_cursor(self, *, lazy_begin: bool = False) -> AsyncGenerator[_CountingOracleAsyncCursor]:
        self.checkout_calls += 1
        async with self._inner.checkout_cursor(lazy_begin=lazy_begin) as cur:
            yield _CountingOracleAsyncCursor(cur, self.counts)


class _OracleMatrixStubClient(StubSyncOracleClient):
    """Stub Oracle client servicing SELECT, UPDATE, execute_many, RETURNING INTO, and ORA-00001."""

    def query(
        self,
        sql: str,
        params: Any = None,
        *,
        fetch_decimals: bool = False,
        enable_lowercase_column_names: bool | None = None,
        out_binds: Any = None,
    ) -> _oracle_native.OracleQueryResult:
        _ = (fetch_decimals, enable_lowercase_column_names, out_binds)
        self.calls.append(("query", {"sql": sql, "params": params}))
        if "FROM dual" in sql:
            return _oracle_native.OracleQueryResult(
                [_oracle_native.OracleColumn("A", "NUMBER")],
                [(1,)],
                rowcount=1,
            )
        return _oracle_native.OracleQueryResult([], [], rowcount=0)

    def execute(
        self,
        sql: str,
        params: Any = None,
        *,
        out_binds: Any = None,
        fetch_decimals: bool = False,
        enable_lowercase_column_names: bool | None = None,
    ) -> _oracle_native.OracleQueryResult:
        _ = (fetch_decimals, enable_lowercase_column_names)
        self.calls.append(("execute", {"sql": sql, "params": params, "out_binds": out_binds}))
        if "DUP_FAIL" in sql:
            raise NativeIntegrityError("ORA-00001: unique constraint violated")
        if "RETURNING" in sql.upper():
            return _oracle_native.OracleQueryResult([], [], rowcount=1, out_binds={"id": 42})
        if sql.strip().upper().startswith("UPDATE"):
            return _oracle_native.OracleQueryResult([], [], rowcount=2)
        return _oracle_native.OracleQueryResult([], [], rowcount=1)


async def test_oracle_sqlspec_single_call_rows_dml_many_returning_and_errors(mode: Literal["sync", "async"]) -> None:
    """Cache hits avoid cursors on SELECT and retain cursor semantics for batched writes and OUT binds."""
    session, proxy, _ = _build_oracle_cache_hit_fixture(mode, client_factory=_OracleMatrixStubClient)

    assert await settle(mode, session.select("SELECT 1 AS a FROM dual")) == [{"a": 1}]
    proxy.counts.clear()
    assert await settle(mode, session.select("SELECT 1 AS a FROM dual")) == [{"a": 1}]
    assert proxy.counts == {}

    typed_res = await settle(
        mode, session.execute("UPDATE items SET name = :name", name=TypedParameter("updated", str))
    )
    assert typed_res.rows_affected == 2

    many_res = await settle(
        mode,
        session.execute_many(
            "INSERT INTO items (id, name) VALUES (:id, :name)",
            [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}, {"id": 3, "name": "c"}],
        ),
    )
    assert many_res.rows_affected == 3

    out_var = _oracle_native.OracleOutBindVar("NUMBER")
    ret_res = await settle(
        mode,
        session.execute(
            "INSERT INTO items (name) VALUES (:name) RETURNING id INTO :id",
            {"name": "alpha", "id": out_var},
        ),
    )
    assert ret_res.all() == [{"id": 42}]
    assert out_var.getvalue() == 42
    assert proxy.out_binds == {"id": 42}

    with pytest.raises(UniqueViolationError):
        await settle(mode, session.execute("INSERT INTO DUP_FAIL (id) VALUES (:id)", id=1))


async def test_oracle_sqlspec_pooled_session_checks_out_and_returns_one_client_per_statement(
    mode: Literal["sync", "async"],
) -> None:
    """Verify two statements on a pooled Oracle SQLSpec session each check out and return one client."""

    class _CountingSyncPool(StubSyncOraclePool):
        def __init__(self) -> None:
            super().__init__(min_size=1, max_size=4)
            self.acquire_count = 0

        def acquire(self, **kwargs: Any) -> Any:
            self.acquire_count += 1
            return super().acquire(**kwargs)

    class _CountingAsyncPool(StubAsyncOraclePool):
        def __init__(self) -> None:
            super().__init__(min_size=1, max_size=4)
            self.acquire_count = 0

        async def acquire(self, **kwargs: Any) -> Any:
            self.acquire_count += 1
            return await super().acquire(**kwargs)

    if mode == "sync":
        pool: Any = _CountingSyncPool()
        client: Any = _OracleMatrixStubClient()
        native_cls: type[Any] = SyncOracleDriver
        session_cls: type[Any] = SQLSpecOracleSyncDriver
    else:
        pool = _CountingAsyncPool()
        client = StubAsyncOracleClient()
        client._sync = _OracleMatrixStubClient()
        native_cls = AsyncOracleDriver
        session_cls = SQLSpecOracleAsyncDriver
    pool._idle = [client]
    pool.created_clients = [client]
    session = session_cls(native_cls(OracleConfig(), pool=pool))

    assert await settle(mode, session.select("SELECT 1 AS a FROM dual")) == [{"a": 1}]
    assert pool.borrowed_size == 0 and pool.acquire_count == 1
    assert await settle(mode, session.select("SELECT 1 AS a FROM dual")) == [{"a": 1}]
    assert pool.borrowed_size == 0 and pool.acquire_count == 2


class _NoCheckoutCursorOracleConnection:
    """Minimal connection double omitting `checkout_cursor`."""


def _build_oracle_cache_hit_fixture(
    mode: str,
    *,
    client_factory: Callable[[], StubSyncOracleClient] | None = None,
    statement_config: StatementConfig | None = None,
) -> tuple[Any, Any, Any]:
    """Build `(adapter, proxy, stub_client)` for sync or async Oracle cache-hit tests."""
    if mode == "sync":
        client = client_factory() if client_factory is not None else StubSyncOracleClient()
        native = SyncOracleDriver(OracleConfig(), client=client)
        proxy: Any = _CountingOracleSyncDriverProxy(native)
        adapter: Any = SQLSpecOracleSyncDriver(proxy, statement_config=statement_config)
        return adapter, proxy, client
    async_client = StubAsyncOracleClient()
    if client_factory is not None:
        async_client._sync = client_factory()
    async_native = AsyncOracleDriver(OracleConfig(), client=async_client)
    async_proxy: Any = _CountingOracleAsyncDriverProxy(async_native)
    async_adapter: Any = SQLSpecOracleAsyncDriver(async_proxy, statement_config=statement_config)
    return async_adapter, async_proxy, async_client


@pytest.mark.parametrize(
    ("sql", "expected_key", "other_key"),
    [
        ("SELECT 1 AS a FROM dual", "fetch", "dml"),
        ("UPDATE t SET a = 2", "dml", "fetch"),
    ],
    ids=["select", "update"],
)
async def test_oracle_cache_hit_makes_one_native_call_without_checkout(
    mode: Literal["sync", "async"],
    sql: str,
    expected_key: str,
    other_key: str,
) -> None:
    """A cached query or write invokes its native method without checking out a cursor."""
    adapter, proxy, client = _build_oracle_cache_hit_fixture(mode, client_factory=_OracleMatrixStubClient)
    counts = _instrument_cache_hit_state(adapter, mode)

    await settle(mode, adapter.execute(sql))
    before_checkouts = proxy.checkout_calls
    client.calls.clear()
    counts["fetch"] = counts["dml"] = 0

    await settle(mode, adapter.execute(sql))
    assert counts[expected_key] == 1 and counts[other_key] == 0
    assert proxy.checkout_calls == before_checkouts
    operation = "fetch_rows" if expected_key == "fetch" else "execute_dml"
    assert [name for name, _ in client.calls].count(operation) == 1


@pytest.mark.parametrize(
    ("sql", "result_factory"),
    [
        (
            "SELECT 1 AS a FROM dual",
            lambda: _oracle_native.OracleQueryResult([_oracle_native.OracleColumn("A", "NUMBER")], [(1,)], rowcount=1),
        ),
        (
            "SELECT a FROM empty_items",
            lambda: _oracle_native.OracleQueryResult([_oracle_native.OracleColumn("A", "NUMBER")], [], rowcount=0),
        ),
        ("UPDATE t SET a = 2", lambda: _oracle_native.OracleQueryResult([], [], rowcount=2)),
        (
            "INSERT INTO t (a) VALUES (1)",
            lambda: _oracle_native.OracleQueryResult([], [], rowcount=1, lastrowid="AAAR3sAAEAAAACXAAB"),
        ),
    ],
    ids=["select", "empty_select", "update", "insert"],
)
async def test_oracle_cache_hit_result_matches_method_path(
    mode: Literal["sync", "async"],
    sql: str,
    result_factory: Callable[[], _oracle_native.OracleQueryResult],
) -> None:
    """Verify cached executor results match the method path across select, empty select, update, and insert."""
    exec_adapter, _, exec_client = _build_oracle_cache_hit_fixture(mode)
    method_adapter, _, method_client = _build_oracle_cache_hit_fixture(mode)
    method_adapter.set_cached_statement_executor(None)
    counts = _instrument_cache_hit_state(exec_adapter, mode)

    exec_client.queued_results.extend([result_factory(), result_factory()])
    method_client.queued_results.extend([result_factory(), result_factory()])

    await settle(mode, exec_adapter.execute(sql))
    await settle(mode, method_adapter.execute(sql))
    counts["fetch"] = counts["dml"] = 0

    exec_res = await settle(mode, exec_adapter.execute(sql))
    method_res = await settle(mode, method_adapter.execute(sql))

    assert counts["fetch"] + counts["dml"] == 1
    assert exec_res.all() == method_res.all() and exec_res.column_names == method_res.column_names
    assert (
        exec_res.rows_affected == method_res.rows_affected and exec_res.last_inserted_id == method_res.last_inserted_id
    )
    if sql.startswith("INSERT"):
        assert exec_res.last_inserted_id == "AAAR3sAAEAAAACXAAB"


async def test_oracle_cache_hit_records_out_binds(mode: Literal["sync", "async"]) -> None:
    """Verify cached runs update `connection._last_out_binds` to cursor `out_binds` and clear it to `None`."""
    adapter, proxy, client = _build_oracle_cache_hit_fixture(mode)
    counts = _instrument_cache_hit_state(adapter, mode)
    first_sql, second_sql = "UPDATE out_bind_tbl SET a = 1", "UPDATE out_bind_tbl SET a = 2"
    client.queued_results.extend(
        [
            _oracle_native.OracleQueryResult([], [], rowcount=1, out_binds={"out": 99}),
            _oracle_native.OracleQueryResult([], [], rowcount=1, out_binds=None),
            _oracle_native.OracleQueryResult([], [], rowcount=1, out_binds={"out": 99}),
            _oracle_native.OracleQueryResult([], [], rowcount=1, out_binds=None),
        ]
    )
    await settle(mode, adapter.execute(first_sql))
    await settle(mode, adapter.execute(second_sql))
    counts["fetch"] = counts["dml"] = 0

    await settle(mode, adapter.execute(first_sql))
    assert counts["dml"] == 1 and proxy._last_out_binds == {"out": 99}
    await settle(mode, adapter.execute(second_sql))
    assert counts["dml"] == 2 and proxy._last_out_binds is None


async def test_oracle_cached_out_vars_require_cursors(mode: Literal["sync", "async"]) -> None:
    """An OUT descriptor on a cached statement still populates the variable and the connection."""
    adapter, proxy, _ = _build_oracle_cache_hit_fixture(mode, client_factory=_OracleMatrixStubClient)
    sql = "INSERT INTO items (name) VALUES (:name) RETURNING id INTO :id"
    _, run_dml, *_ = adapter._cache_hit_state
    out = _oracle_native.OracleOutBindVar("NUMBER")
    rowcount, _ = await settle(mode, run_dml(sql, {"name": "b", "id": out}))
    assert proxy.checkout_calls == 1 and rowcount == 1 and out.getvalue() == 42 and proxy.out_binds == {"id": 42}
    await settle(mode, adapter.execute("SELECT 1 AS a FROM dual"))
    proxy._last_out_binds = {"id": 99}
    before = proxy.checkout_calls
    await settle(mode, adapter.execute("SELECT 1 AS a FROM dual"))
    assert proxy.checkout_calls == before and proxy.out_binds is None


async def test_oracle_execute_response_and_sessionless_options(mode: Literal["sync", "async"]) -> None:
    """Response options leave ordinary bind names available and reject incompatible sessionless requests."""
    adapter, proxy, client = _build_oracle_cache_hit_fixture(mode, client_factory=_OracleMatrixStubClient)
    sql = "SELECT 1 AS a FROM dual"
    json = await settle(mode, adapter.execute(sql, return_format="json_bytes", response_status=201))
    packed = await settle(mode, adapter.execute(sql, return_format="msgpack_bytes", response_status=202))
    assert isinstance(json, RawJsonResponse) and isinstance(packed, RawMsgPackResponse)
    assert (json.status, packed.status) == (201, 202) and decode_json(json) == decode_msgpack(packed) == [{"a": 1}]
    await settle(mode, adapter.execute("SELECT :response_status AS a FROM dual", response_status=22))
    assert client.calls[-1][1]["params"] == {"response_status": 22}
    before = proxy.checkout_calls
    client.calls.clear()
    with pytest.raises(ValueError, match="return_format cannot be combined"):
        await settle(mode, adapter.execute(sql, return_format="json_bytes", suspend_on_success=True))
    with pytest.raises(ValueError, match="json_decode_mode"):
        await settle(mode, adapter.execute(sql, json_decode_mode="bad", suspend_on_success=True))
    assert proxy.checkout_calls == before and client.calls == []


async def test_oracle_cache_hit_not_registered_with_execution_args(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify Oracle adapters route cached runs through with_cursor when `statement_config.execution_args` is non-empty."""
    config = build_oracle_statement_config().replace(execution_args={"out_binds": {"out": "NUMBER"}})
    adapter, _, _ = _build_oracle_cache_hit_fixture(
        mode, client_factory=_OracleMatrixStubClient, statement_config=config
    )
    adapter_cls = type(adapter)
    with_cursor_calls = 0
    orig_with_cursor = adapter_cls.with_cursor

    def _counted_with_cursor(self: Any, connection: Any) -> Any:
        nonlocal with_cursor_calls
        with_cursor_calls += 1
        return orig_with_cursor(self, connection)

    monkeypatch.setattr(adapter_cls, "with_cursor", _counted_with_cursor)
    first = await settle(mode, adapter.execute("SELECT 1 AS a FROM dual"))
    with_cursor_calls = 0
    second = await settle(mode, adapter.execute("SELECT 1 AS a FROM dual"))
    assert with_cursor_calls == 1 and first.all() == [{"a": 1}] and second.all() == [{"a": 1}]


async def test_oracle_cache_hit_not_registered_without_checkout_cursor(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify Oracle adapters route cached runs through with_cursor when the connection lacks `checkout_cursor` at init."""
    conn: Any = _NoCheckoutCursorOracleConnection()
    adapter_cls: type[Any] = SQLSpecOracleSyncDriver if mode == "sync" else SQLSpecOracleAsyncDriver
    adapter: Any = adapter_cls(conn)
    _, proxy, _ = _build_oracle_cache_hit_fixture(mode, client_factory=_OracleMatrixStubClient)
    conn.checkout_cursor = proxy.checkout_cursor

    with_cursor_calls = 0
    orig_with_cursor = adapter_cls.with_cursor

    def _counted_with_cursor(self: Any, connection: Any) -> Any:
        nonlocal with_cursor_calls
        with_cursor_calls += 1
        return orig_with_cursor(self, connection)

    monkeypatch.setattr(adapter_cls, "with_cursor", _counted_with_cursor)
    await settle(mode, adapter.execute("SELECT 1 AS a FROM dual"))
    with_cursor_calls = 0
    cached = await settle(mode, adapter.execute("SELECT 1 AS a FROM dual"))
    assert with_cursor_calls == 1 and cached.all() == [{"a": 1}]


async def test_oracle_cache_hit_errors_match_method_path(mode: Literal["sync", "async"]) -> None:
    """Verify native errors on a cached statement map identically to the method path and preserve `__cause__`."""
    exec_adapter, exec_proxy, exec_client = _build_oracle_cache_hit_fixture(mode)
    method_adapter, _, method_client = _build_oracle_cache_hit_fixture(mode)
    method_adapter.set_cached_statement_executor(None)
    counts = _instrument_cache_hit_state(exec_adapter, mode)

    exec_native_err = NativeIntegrityError("ORA-00001: unique constraint violated")
    method_native_err = NativeIntegrityError("ORA-00001: unique constraint violated")
    sql = "INSERT INTO err_tbl (id) VALUES (1)"
    exec_client.queued_results.extend([_oracle_native.OracleQueryResult([], [], rowcount=1), exec_native_err])
    method_client.queued_results.extend([_oracle_native.OracleQueryResult([], [], rowcount=1), method_native_err])

    await settle(mode, exec_adapter.execute(sql))
    await settle(mode, method_adapter.execute(sql))
    before_checkouts = exec_proxy.checkout_calls
    counts["fetch"] = counts["dml"] = 0

    with pytest.raises(UniqueViolationError) as exec_exc_info:
        await settle(mode, exec_adapter.execute(sql))
    with pytest.raises(UniqueViolationError) as method_exc_info:
        await settle(mode, method_adapter.execute(sql))

    assert type(exec_exc_info.value) is type(method_exc_info.value)
    assert exec_exc_info.value.__cause__ is exec_native_err
    assert counts["dml"] == 1 and exec_proxy.checkout_calls == before_checkouts


async def test_oracle_suspend_on_success_skips_executor(mode: Literal["sync", "async"]) -> None:
    """Verify `execute(..., suspend_on_success=True)` bypasses the cache-hit executor."""
    adapter: Any = (
        SQLSpecOracleSyncDriver(_FakeOracleSessionlessClient())
        if mode == "sync"
        else SQLSpecOracleAsyncDriver(_FakeAsyncOracleSessionlessClient())
    )
    counts = _instrument_cache_hit_state(adapter, mode)
    sql = "UPDATE sessionless_orders SET status = 'done'"
    await settle(mode, adapter.execute(sql, suspend_on_success=True))
    await settle(mode, adapter.execute(sql, suspend_on_success=True))
    assert counts["fetch"] == 0 and counts["dml"] == 0


@pytest.mark.parametrize("hook_name", ["with_cursor", "resolve_last_inserted_id"])
async def test_oracle_subclass_overriding_watched_hook_declines_executor(
    mode: Literal["sync", "async"], hook_name: str
) -> None:
    """Verify subclasses of OracleSyncDriver/OracleAsyncDriver overriding a watched hook invoke it on a cached execute."""
    base_cls: type[Any] = SQLSpecOracleSyncDriver if mode == "sync" else SQLSpecOracleAsyncDriver
    override_calls = 0

    def _override(self: Any, *args: Any, **kwargs: Any) -> Any:
        nonlocal override_calls
        override_calls += 1
        return getattr(base_cls, hook_name)(self, *args, **kwargs)

    sub_cls = type(f"SubOracle_{mode}_{hook_name}", (base_cls,), {hook_name: _override})
    if hook_name == "resolve_last_inserted_id":
        _, proxy, client = _build_oracle_cache_hit_fixture(mode)
        client.queued_results.extend(
            [
                _oracle_native.OracleQueryResult([], [], rowcount=1, lastrowid="AAAR3sAAEAAAACXAAB"),
                _oracle_native.OracleQueryResult([], [], rowcount=1, lastrowid="AAAR3sAAEAAAACXAAB"),
            ]
        )
        sql = "INSERT INTO t (a) VALUES (1)"
    else:
        _, proxy, _ = _build_oracle_cache_hit_fixture(mode, client_factory=_OracleMatrixStubClient)
        sql = "SELECT 1 AS a FROM dual"

    adapter = sub_cls(proxy)
    await settle(mode, adapter.execute(sql))
    override_calls = 0
    await settle(mode, adapter.execute(sql))
    assert override_calls == 1


class _RealDriverSessionlessStubCursor(StubSyncOracleCursor):
    """Sync cursor double exposing `suspend_on_success` matching native `SyncOracleCursor`."""

    def __init__(self, owner: "_RealDriverSessionlessSyncClient", **kwargs: Any) -> None:
        super().__init__(owner, **kwargs)
        self._owner = owner

    def execute(
        self, sql: str, params: Any = (), *, out_binds: Any = None, suspend_on_success: bool = False
    ) -> "_RealDriverSessionlessStubCursor":
        _ = out_binds
        self._owner.executed.append((sql, params, suspend_on_success))
        self.rowcount = 1
        if suspend_on_success:
            self._owner.in_transaction = False
        return self


class _RealDriverSessionlessAsyncStubCursor(StubAsyncOracleCursor):
    """Async cursor double exposing `suspend_on_success` matching native `AsyncOracleCursor`."""

    def __init__(self, sync_cursor: _RealDriverSessionlessStubCursor) -> None:
        super().__init__(sync_cursor)
        self._sessionless_cursor = sync_cursor

    async def execute(
        self, sql: str, params: Any = (), *, out_binds: Any = None, suspend_on_success: bool = False
    ) -> "_RealDriverSessionlessAsyncStubCursor":
        self._sessionless_cursor.execute(sql, params, out_binds=out_binds, suspend_on_success=suspend_on_success)
        return self


class _RealDriverSessionlessSyncClient(StubSyncOracleClient):
    """Sync client double backing real `SyncOracleDriver` sessionless/priority tests."""

    def __init__(self) -> None:
        super().__init__()
        self.executed: list[tuple[str, Any, bool]] = []
        self.priorities: list[str] = []
        self.sessionless_ops: list[tuple[str, Any]] = []

    def cursor(self, **kwargs: Any) -> _RealDriverSessionlessStubCursor:
        return _RealDriverSessionlessStubCursor(self, **kwargs)

    def set_transaction_priority(self, priority: str) -> None:
        self.priorities.append(priority)

    def begin_sessionless_transaction(
        self, transaction_id: bytes | None = None, *, timeout: int = 60, defer_round_trip: bool = True
    ) -> bytes:
        txid = transaction_id or b"generated-txid"
        self.in_transaction = True
        self.sessionless_ops.append(("begin", (txid, timeout, defer_round_trip)))
        return txid

    def resume_sessionless_transaction(
        self, transaction_id: bytes, *, timeout: int = 60, defer_round_trip: bool = True
    ) -> bytes:
        self.in_transaction = True
        self.sessionless_ops.append(("resume", (transaction_id, timeout, defer_round_trip)))
        return transaction_id

    def suspend_sessionless_transaction(self) -> None:
        self.in_transaction = False
        self.sessionless_ops.append(("suspend", None))


class _RealDriverSessionlessAsyncClient(StubAsyncOracleClient):
    """Async client double backing real `AsyncOracleDriver` sessionless/priority tests."""

    def __init__(self) -> None:
        super().__init__()
        self._sessionless_sync = _RealDriverSessionlessSyncClient()
        self._sync = self._sessionless_sync

    def cursor(self, **kwargs: Any) -> _RealDriverSessionlessAsyncStubCursor:
        return _RealDriverSessionlessAsyncStubCursor(self._sessionless_sync.cursor(**kwargs))

    async def set_transaction_priority(self, priority: str) -> None:
        self._sessionless_sync.set_transaction_priority(priority)

    async def begin_sessionless_transaction(self, *args: Any, **kwargs: Any) -> bytes:
        return self._sessionless_sync.begin_sessionless_transaction(*args, **kwargs)

    async def resume_sessionless_transaction(self, *args: Any, **kwargs: Any) -> bytes:
        return self._sessionless_sync.resume_sessionless_transaction(*args, **kwargs)

    async def suspend_sessionless_transaction(self) -> None:
        self._sessionless_sync.suspend_sessionless_transaction()


async def test_oracle_sqlspec_detects_native_suspend_on_success_and_priority(mode: Literal["sync", "async"]) -> None:
    """SQLSpec Oracle drivers detect native suspend_on_success and set_transaction_priority on real drivers."""
    native_cfg = OracleConfig(
        host="127.0.0.1",
        port=reserve_closed_local_port(),
        service_name="FREEPDB1",
        user="hr",
        password="test-token-placeholder",
    )
    native_cls: type[Any] = AsyncOracleDriver if mode == "async" else SyncOracleDriver
    sqlspec_cls: type[Any] = SQLSpecOracleAsyncDriver if mode == "async" else SQLSpecOracleSyncDriver

    real_driver = native_cls(native_cfg)
    try:
        async with enter_context(mode, real_driver.checkout_cursor()) as native_cursor:
            assert _execute_accepts_suspend_on_success(real_driver) is True
            assert _execute_accepts_suspend_on_success(native_cursor) is True
    finally:
        await settle(mode, real_driver.close())

    stub: Any = _RealDriverSessionlessAsyncClient() if mode == "async" else _RealDriverSessionlessSyncClient()
    sync_view = stub._sessionless_sync if mode == "async" else stub
    driver = native_cls(OracleConfig(), client=stub)
    sqlspec_driver = sqlspec_cls(driver)
    assert _execute_accepts_suspend_on_success(driver) is True
    if mode == "async":
        assert callable(getattr(driver, "set_transaction_priority", None))
        await driver.set_transaction_priority("MEDIUM")
    await settle(mode, sqlspec_driver.set_transaction_priority("HIGH"))
    assert sync_view.priorities == (["MEDIUM", "HIGH"] if mode == "async" else ["HIGH"])

    txid = await settle(mode, sqlspec_driver.begin_sessionless_transaction(f"tx-real-{mode}"))
    assert txid == f"tx-real-{mode}".encode()
    await settle(mode, sqlspec_driver.execute("UPDATE orders SET status = :s", s="done", suspend_on_success=True))
    assert sync_view.executed[-1][2] is True
    assert sqlspec_driver.sessionless_transaction_id is None


def test_oracle_suspend_on_success_signature_probe_is_cached(monkeypatch: pytest.MonkeyPatch) -> None:
    """Repeated `_execute_accepts_suspend_on_success` checks reuse cached signature inspection."""

    class _Conn:
        def execute(self, sql: str, params: Any = None, *, suspend_on_success: bool = False) -> None:
            _ = (sql, params, suspend_on_success)

    conn = _Conn()
    _assert_signature_probe_cached(monkeypatch, lambda: _execute_accepts_suspend_on_success(conn))


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_cache_hit_callables_list_names_native_out_bind_and_cursor_only(
    mode: Literal["sync", "async"],
) -> None:
    """_oracle_cache_hit_callables and _cached_fetch_rows honor list_names across native, out-bind, and cursor-only paths."""
    is_async = mode == "async"
    routes: list[tuple[str, bool]] = []

    class _Cursor:
        def __init__(self, *, empty_desc: bool = False) -> None:
            self.description = None if empty_desc else (("id", None, None, None, None, None, None),)
            self.rowcount = 1
            self.lastrowid = None
            self.out_binds: dict[str, Any] = {}

        def execute(self, _sql: str, _params: Any = None) -> Any:
            routes.append(("cursor", True))
            if is_async:

                async def _done() -> None:
                    return None

                return _done()
            return None

        def fetchall(self) -> Any:
            if is_async:

                async def _rows() -> list[tuple[int]]:
                    return [(11,)]

                return _rows()
            return [(11,)]

    def _make_checkout(*, empty_desc: bool = False) -> Any:
        if is_async:

            @contextlib.asynccontextmanager
            async def _actx() -> AsyncGenerator[_Cursor, None]:
                yield _Cursor(empty_desc=empty_desc)

            return _actx()

        @contextlib.contextmanager
        def _sctx() -> Generator[_Cursor, None, None]:
            yield _Cursor(empty_desc=empty_desc)

        return _sctx()

    class _FullConn:
        _last_out_binds: Any = {"stale": 1}

        def execute_with_description(self, _sql: str, _params: Any = (), *, list_names: bool = False) -> Any:
            routes.append(("native", list_names))
            result: tuple[list[tuple[int]], tuple[str, ...] | list[str]] = ([(7,)], ["id"] if list_names else ("id",))
            if is_async:

                async def _coro() -> Any:
                    return result

                return _coro()
            return result

        def execute_dml(self, _sql: str, _params: Any = ()) -> Any:
            return (1, None)

        def checkout_cursor(self) -> Any:
            return _make_checkout()

    class _CursorOnlyConn:
        def __init__(self, *, empty_desc: bool = False) -> None:
            self._empty_desc = empty_desc

        def checkout_cursor(self) -> Any:
            return _make_checkout(empty_desc=self._empty_desc)

    driver_cls: Any = SQLSpecOracleAsyncDriver if is_async else SQLSpecOracleSyncDriver
    full_conn = _FullConn()
    full_driver = driver_cls(full_conn)
    pair = _oracle_cache_hit_callables(full_driver)
    assert pair is not None
    run_fetch, _ = pair

    assert await settle(mode, run_fetch("SELECT 7 AS id FROM dual", ())) == ([(7,)], ("id",))
    assert full_conn._last_out_binds is None
    assert await settle(mode, run_fetch("SELECT 7 AS id FROM dual", (), list_names=True)) == ([(7,)], ["id"])

    out_var = _oracle_native.OracleOutBindVar(int)
    assert await settle(mode, run_fetch("SELECT :v AS id FROM dual", {"v": out_var}, list_names=True)) == (
        [(11,)],
        ["id"],
    )
    assert await settle(mode, run_fetch("SELECT :v AS id FROM dual", {"v": out_var})) == ([(11,)], ("id",))
    assert routes == [("native", False), ("native", True), ("cursor", True), ("cursor", True)]

    cursor_driver = driver_cls(_CursorOnlyConn())
    cursor_pair = _oracle_cache_hit_callables(cursor_driver)
    assert cursor_pair is not None
    cursor_fetch, _ = cursor_pair
    assert await settle(mode, cursor_fetch("SELECT 11 AS id FROM dual", (), list_names=True)) == ([(11,)], ["id"])
    assert await settle(mode, cursor_fetch("SELECT 11 AS id FROM dual", ())) == ([(11,)], ("id",))

    empty_driver = driver_cls(_CursorOnlyConn(empty_desc=True))
    assert await settle(mode, empty_driver._cached_fetch_rows("BEGIN NULL; END;", (), list_names=True)) == ([], [])


def test_bigquery_sync_config_driver_data_dictionary_and_connection_shim() -> None:
    """Verify BigQuerySyncConfig, BigQuerySyncDriver, BigQueryDataDictionary, and BigQueryConnection."""
    engine = InMemoryBigQueryEngine()
    core_sync = SimulatedSyncCoreDriver(engine)
    storage = SQLSpecObjectStoreBackend("memory://bq-stage")

    cfg = BigQuerySyncConfig(
        project_id="test-proj",
        dataset_id="app_ds",
        storage_backend=storage,
        connection_instance=core_sync,
    )
    driver = cfg.create_driver()
    assert isinstance(driver, BigQuerySyncDriver)
    assert driver.dialect == "bigquery"

    tables = driver.data_dictionary.get_tables(driver)
    assert len(tables) == 1
    assert tables[0]["table_name"] == "metrics"

    columns = driver.data_dictionary.get_columns(driver, "metrics")
    assert columns[0]["column_name"] == "id"

    partitions = driver.data_dictionary.get_partitions(driver, "metrics")
    assert cast("dict[str, Any]", partitions[0])["partition_id"] == "20261102"

    arrow_cur = driver.select_to_arrow("SELECT id, name, score FROM metrics")
    assert arrow_cur.rows_affected == 2
    appended = driver.load_from_arrow("metrics", arrow_cur)
    assert appended.telemetry["rows_processed"] == 2

    with pytest.raises(SQLSpecNotFoundError):
        driver.select_one(
            "SELECT store_key FROM vertebra_kv_store WHERE store_key = @store_key", {"store_key": "missing"}
        )
    assert (
        driver.select_one_or_none(
            "SELECT store_key FROM vertebra_kv_store WHERE store_key = @store_key",
            {"store_key": "missing"},
        )
        is None
    )

    arrow_export = driver.select_to_arrow("SELECT id, name, score FROM metrics")
    storage.write_arrow_sync("exports/metrics.parquet", arrow_export.data, file_format="parquet")
    exported_table = storage.read_arrow_sync("exports/metrics.parquet", file_format="parquet")
    assert exported_table.num_rows == 4
    loaded = driver.load_from_arrow("metrics", exported_table)
    assert loaded.telemetry["rows_processed"] == 4

    dry = driver.dry_run("SELECT * FROM metrics")
    assert dry.cache_hit is True
    assert dry.estimated_cost_usd == 0.0

    stack_out = driver.execute_stack(
        StatementStack()
        .push_execute("CREATE TABLE IF NOT EXISTS t1 (id INT64)")
        .push_execute("SELECT id, name FROM metrics")
    )
    assert len(stack_out) == 2

    conn = cfg.create_connection()
    assert isinstance(conn, BigQueryConnection)
    assert conn.project == "test-proj"
    assert conn.dataset_id == "app_ds"
    job = conn.query("SELECT id, name FROM metrics")
    assert len(job.result()) == 8
    assert job.job_id == "job-sim-1"


@pytest.mark.parametrize("config_created", [False, True])
async def test_bigquery_statement_stack_preserves_rows_over_native_rest_port(
    mode: Literal["sync", "async"],
    config_created: bool,
) -> None:
    """Real BigQuery sync and async driver requests retain each SQLSpec read result and session transaction."""
    core_cls: dict[Literal["sync", "async"], type[Any]] = {
        "sync": CoreSyncBigQueryDriver,
        "async": CoreAsyncBigQueryDriver,
    }
    config_cls: dict[Literal["sync", "async"], type[Any]] = {
        "sync": BigQuerySyncConfig,
        "async": BigQueryAsyncConfig,
    }
    driver_cls: dict[Literal["sync", "async"], type[Any]] = {
        "sync": BigQuerySyncDriver,
        "async": BigQueryAsyncDriver,
    }
    server = MockBigQueryRestServer()
    core = core_cls[mode](BigQueryConfig(project_id="test-proj", rest_endpoint=f"http://{server.host_port}"))
    driver = (
        config_cls[mode](project_id="test-proj", connection_instance=core).create_driver()
        if config_created
        else driver_cls[mode](core)
    )
    try:
        result = await settle(
            mode,
            driver.execute_stack(
                StatementStack()
                .push_execute("SELECT id FROM metrics WHERE id >= @min_id", min_id=1)
                .push_execute("SELECT name FROM metrics")
            ),
        )
        assert len(result) == 2
        assert [item.rows_affected for item in result] == [2, 2]
        assert result[0].get_result().get_data()[0]["id"] == 1
        assert result[1].get_result().get_data()[1]["name"] == "beta"
        single = await settle(
            mode,
            driver.execute_stack(StatementStack().push_execute("SELECT id FROM metrics WHERE id >= @min_id", min_id=2)),
        )
        assert single[0].get_result().get_data()[1]["id"] == 2
        arrow = (
            await settle(
                mode,
                driver.execute_stack(
                    StatementStack().push_execute_arrow("SELECT id FROM metrics WHERE id >= @min_id", min_id=1)
                ),
            )
        )[0]
        assert arrow.is_arrow_result()
        assert arrow.rows_affected == 2
        assert [row["id"] for row in arrow.get_result().data.to_pylist()] == [1, 2]
        assert arrow.get_result().statement.named_parameters == {"min_id": 1}
        queries = [request["body"].get("query", "") for request in server.requests]
        assert any("BEGIN TRANSACTION" in query for query in queries)
        assert any("COMMIT TRANSACTION" in query for query in queries)
        assert sum("FROM metrics" in query for query in queries) == 4
        bound_request = next(
            request["body"] for request in server.requests if "min_id" in request["body"].get("query", "")
        )
        assert "@min_id" in bound_request["query"]
        assert bound_request["queryParameters"][0]["name"] == "min_id"
        assert bound_request["queryParameters"][0]["parameterValue"]["value"] == "1"
    finally:
        await settle(mode, core.close())
        server.close()


class _ArrowOptionsBigQueryClient:
    """External Storage Read client port recording native Arrow request options."""

    def __init__(self) -> None:
        self.requests: list[tuple[Any, ...]] = []

    def query(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
        _ = (args, kwargs)
        return {"session_id": "arrow-options-session"}

    def dry_run(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
        _ = (args, kwargs)
        return {}

    def read_table_arrow(
        self,
        project_id: str,
        dataset_id: str,
        table_id: str,
        selected_fields: Sequence[str] | None = None,
        row_restriction: str | None = None,
        max_streams: int = 4,
        compression: str = "LZ4_FRAME",
    ) -> RustArrowCursor:
        self.requests.append(
            (project_id, dataset_id, table_id, selected_fields, row_restriction, max_streams, compression)
        )
        raise RuntimeError("external Arrow read reached")

    def append_arrow(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
        _ = (args, kwargs)
        raise NotImplementedError

    def cursor(self, **kwargs: Any) -> NoReturn:
        _ = kwargs
        raise AssertionError("Arrow options client double does not serve cursors")

    def close(self) -> None:
        return None


class _AsyncArrowOptionsBigQueryClient:
    """Async Storage Read client port sharing the exact native request observations."""

    def __init__(self, sync: _ArrowOptionsBigQueryClient) -> None:
        self.sync = sync

    async def query(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
        return self.sync.query(*args, **kwargs)

    async def dry_run(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
        return self.sync.dry_run(*args, **kwargs)

    async def read_table_arrow(self, *args: Any, **kwargs: Any) -> RustArrowCursor:
        return self.sync.read_table_arrow(*args, **kwargs)

    async def append_arrow(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
        return self.sync.append_arrow(*args, **kwargs)

    def cursor(self, **kwargs: Any) -> NoReturn:
        self.sync.cursor(**kwargs)

    def close(self) -> None:
        self.sync.close()


async def test_bigquery_arrow_stack_preserves_native_storage_options(mode: Literal["sync", "async"]) -> None:
    """BigQuery sync and async stack options reach the real native driver's external Storage Read port."""
    client = _ArrowOptionsBigQueryClient()
    core_cls: dict[Literal["sync", "async"], type[Any]] = {
        "sync": CoreSyncBigQueryDriver,
        "async": CoreAsyncBigQueryDriver,
    }
    driver_cls: dict[Literal["sync", "async"], type[Any]] = {
        "sync": BigQuerySyncDriver,
        "async": BigQueryAsyncDriver,
    }
    bound_client: Any = client if mode == "sync" else _AsyncArrowOptionsBigQueryClient(client)
    core = core_cls[mode](BigQueryConfig(project_id="test-proj", dataset_id="analytics"), client=bound_client)
    driver = driver_cls[mode](core)
    try:
        with pytest.raises((RuntimeError, StackExecutionError), match="external Arrow read reached"):
            await settle(
                mode,
                driver.execute_stack(
                    StatementStack().push_execute_arrow(
                        "metrics", selected_fields=["id"], row_restriction="id = 7", max_streams=1
                    )
                ),
            )
        assert client.requests == [
            ("test-proj", "analytics", "metrics", ["id"], "id = 7", 1, core.config.arrow_compression)
        ]
    finally:
        await settle(mode, core.close())


@pytest.mark.parametrize(
    "method_name",
    [
        "execute",
        "execute_many",
        "execute_stack",
        "select",
        "select_one",
        "select_one_or_none",
        "select_value",
        "dry_run",
    ],
)
async def test_bigquery_driver_rejects_per_call_tenant_id(mode: Literal["sync", "async"], method_name: str) -> None:
    """Sync and async BigQuery query methods raise NotSupportedError when tenant_id is supplied."""
    engine = InMemoryBigQueryEngine()
    driver_factories: dict[Literal["sync", "async"], Callable[[], Any]] = {
        "sync": lambda: BigQuerySyncDriver(SimulatedSyncCoreDriver(engine)),
        "async": lambda: BigQueryAsyncDriver(SimulatedAsyncCoreDriver(engine)),
    }
    driver = driver_factories[mode]()
    calls: dict[str, Callable[[], Any]] = {
        "execute": lambda: driver.execute("SELECT 1", tenant_id="tenant-a"),
        "execute_many": lambda: driver.execute_many("INSERT INTO metrics VALUES (1)", [(1,)], tenant_id="tenant-a"),
        "execute_stack": lambda: driver.execute_stack(StatementStack().push_execute("SELECT 1"), tenant_id="tenant-a"),
        "select": lambda: driver.select("SELECT 1", tenant_id="tenant-a"),
        "select_one": lambda: driver.select_one("SELECT 1", tenant_id="tenant-a"),
        "select_one_or_none": lambda: driver.select_one_or_none("SELECT 1", tenant_id="tenant-a"),
        "select_value": lambda: driver.select_value("SELECT 1", tenant_id="tenant-a"),
        "dry_run": lambda: driver.dry_run("SELECT 1", tenant_id="tenant-a"),
    }
    with pytest.raises(NotSupportedError, match="Tenant session enforcement is unsupported for BigQuery"):
        await settle(mode, calls[method_name]())
    assert engine.executed_sql == []


async def test_bigquery_execute_many_compiles_parameters_and_maps_arrow_dry_run_exceptions(
    mode: Literal["sync", "async"],
) -> None:
    """BigQuery drivers compile execute_many parameters and map native errors on select_to_arrow, load_from_arrow, and dry_run."""
    recorded_many: list[tuple[str, list[Any]]] = []

    class _ManyRecordingSyncDriver(SimulatedSyncCoreDriver):
        def execute_many(self, sql: str, parameter_sets: Sequence[Mapping[str, Any] | Sequence[Any]]) -> int:
            recorded_many.append((sql, [dict(p) if isinstance(p, Mapping) else list(p) for p in parameter_sets]))
            return len(parameter_sets)

    class _ManyRecordingAsyncDriver(SimulatedAsyncCoreDriver):
        async def execute_many(self, sql: str, parameter_sets: Sequence[Mapping[str, Any] | Sequence[Any]]) -> int:
            recorded_many.append((sql, [dict(p) if isinstance(p, Mapping) else list(p) for p in parameter_sets]))
            return len(parameter_sets)

    class _FailingSyncCore(SimulatedSyncCoreDriver):
        def select_to_arrow(self, sql: str, parameters: Any = None, **_kwargs: Any) -> ArrowCursor:
            _ = (sql, parameters)
            raise BigQueryError("Permission denied on dataset")

        def load_from_arrow(self, table_name: str, data: Any, **_kwargs: Any) -> int:
            _ = (table_name, data)
            raise BigQueryError("Permission denied on dataset")

        def dry_run(self, sql: str, parameters: Any = None) -> BigQueryDryRunResult:
            _ = (sql, parameters)
            raise BigQueryError("Permission denied on dataset")

    class _FailingAsyncCore(SimulatedAsyncCoreDriver):
        async def select_to_arrow(self, sql: str, parameters: Any = None, **_kwargs: Any) -> ArrowCursor:
            _ = (sql, parameters)
            raise BigQueryError("Permission denied on dataset")

        async def load_from_arrow(self, table_name: str, data: Any, **_kwargs: Any) -> int:
            _ = (table_name, data)
            raise BigQueryError("Permission denied on dataset")

        async def dry_run(self, sql: str, parameters: Any = None) -> BigQueryDryRunResult:
            _ = (sql, parameters)
            raise BigQueryError("Permission denied on dataset")

    engine = InMemoryBigQueryEngine()
    driver_cls: type[Any] = BigQueryAsyncDriver if mode == "async" else BigQuerySyncDriver
    many_core_cls: type[Any] = _ManyRecordingAsyncDriver if mode == "async" else _ManyRecordingSyncDriver
    fail_core_cls: type[Any] = _FailingAsyncCore if mode == "async" else _FailingSyncCore

    driver = driver_cls(many_core_cls(engine))
    if mode == "sync":
        await settle(
            mode,
            driver.execute_many(
                "INSERT INTO metrics (id, name, score) VALUES (?, ?, ?)",
                [(10, "ten", 1.5), (20, "twenty", 2.5)],
            ),
        )
        compiled_sql, compiled_sets = recorded_many[0]
        assert "@" in compiled_sql and "?" not in compiled_sql
        assert list(compiled_sets[0].values()) == [10, "ten", 1.5]
        assert list(compiled_sets[1].values()) == [20, "twenty", 2.5]
    else:
        await settle(
            mode,
            driver.execute_many(
                "INSERT INTO metrics (id, name, score) VALUES (:id, :name, :score)",
                [{"id": 30, "name": "thirty", "score": 3.5}, {"id": 40, "name": "forty", "score": 4.5}],
            ),
        )
        compiled_sql, compiled_sets = recorded_many[0]
        assert "@id" in compiled_sql and ":id" not in compiled_sql
        assert compiled_sets == [{"id": 30, "name": "thirty", "score": 3.5}, {"id": 40, "name": "forty", "score": 4.5}]

    sample_tbl = pa.table({"id": [1], "name": ["x"], "score": [1.0]})
    failing = driver_cls(fail_core_cls(engine))
    with pytest.raises(PermissionDeniedError):
        await settle(mode, failing.select_to_arrow("SELECT * FROM metrics"))
    with pytest.raises(PermissionDeniedError):
        await settle(mode, failing.load_from_arrow("metrics", sample_tbl))
    with pytest.raises(PermissionDeniedError):
        await settle(mode, failing.dry_run("SELECT * FROM metrics"))


class _RecordingBigQuerySyncCursor(RecordingSyncCursor):
    """PEP 249 cursor adapter recording calls onto `_RecordingBigQuerySyncNative`."""

    def __init__(self, driver: "_RecordingBigQuerySyncNative") -> None:
        super().__init__(driver, group_call_args=True, fallback_column=None, select_rowcount=None)
        self.query_metadata: dict[str, Any] | None = None

    def execute(self, sql: str, parameters: Any = None) -> "_RecordingBigQuerySyncCursor":
        super().execute(sql, parameters)
        self.query_metadata = dict(self._driver.last_query_metadata)
        return self

    def executemany(self, sql: str, parameter_sets: Any) -> "_RecordingBigQuerySyncCursor":
        super().executemany(sql, list(parameter_sets or []))
        self.query_metadata = dict(self._driver.last_query_metadata)
        return self


class _RecordingBigQueryAsyncCursor(RecordingAsyncCursor):
    """Async PEP 249 cursor adapter recording calls onto `_RecordingBigQueryAsyncNative`."""

    def __init__(self, driver: "_RecordingBigQueryAsyncNative") -> None:
        super().__init__(driver, group_call_args=True, fallback_column=None, select_rowcount=None)
        self.query_metadata: dict[str, Any] | None = None

    async def execute(self, sql: str, parameters: Any = None) -> "_RecordingBigQueryAsyncCursor":
        await super().execute(sql, parameters)
        self.query_metadata = dict(getattr(self._driver, "last_query_metadata", {}))
        return self

    async def executemany(self, sql: str, parameter_sets: Any) -> "_RecordingBigQueryAsyncCursor":
        await super().executemany(sql, list(parameter_sets or []))
        self.query_metadata = dict(getattr(self._driver, "last_query_metadata", {}))
        return self


class _RecordingBigQuerySyncNative:
    """Offline double simulating native `SyncBigQueryDriver` calls for SQLSpec adapter verification."""

    def __init__(self) -> None:
        self.project_id = "proj-test"
        self.dataset_id = "ds_test"
        self.calls: list[tuple[str, Any, dict[str, Any]]] = []
        self.description_rows: list[Any] = []
        self.description_cols: list[str] = []
        self.select_rows: list[dict[str, Any]] = []
        self.last_query_metadata: dict[str, Any] = {
            "job_id": "job-123",
            "session_id": "sess-456",
            "total_bytes_processed": 1024,
            "total_bytes_billed": 1048576,
            "cache_hit": True,
            "num_dml_affected_rows": 2,
        }
        self.closed = False
        self._session_id: str | None = None
        self._in_transaction: bool = False
        self._client: Any = None

    def connect(self) -> None:
        self.closed = False

    def close(self) -> None:
        self.closed = True

    def cursor(self) -> _RecordingBigQuerySyncCursor:
        return _RecordingBigQuerySyncCursor(self)

    def _after_query(self, metadata: dict[str, Any]) -> None:
        self.last_query_metadata = dict(metadata)

    def execute(self, sql: str, parameters: Any = None, **kwargs: Any) -> int:
        self.calls.append(("execute", (sql, parameters), dict(kwargs)))
        return 1

    def execute_many(self, sql: str, param_sets: Any = None, **kwargs: Any) -> int:
        batch = list(param_sets or [])
        self.calls.append(("execute_many", (sql, batch), dict(kwargs)))
        return len(batch)

    def execute_script(self, sql: str, parameters: Any = None, **kwargs: Any) -> list[dict[str, Any]]:
        self.calls.append(("execute_script", (sql, parameters), dict(kwargs)))
        return [{"ok": True}]

    def execute_with_description(self, sql: str, parameters: Any = None, **kwargs: Any) -> tuple[list[Any], list[str]]:
        self.calls.append(("execute_with_description", (sql, parameters), dict(kwargs)))
        return self.description_rows, self.description_cols

    def select(self, sql: str, parameters: Any = None, **kwargs: Any) -> list[dict[str, Any]]:
        self.calls.append(("select", (sql, parameters), dict(kwargs)))
        return list(self.select_rows)

    def select_to_arrow(self, sql: str, parameters: Any = None, **kwargs: Any) -> ArrowCursor:
        self.calls.append(("select_to_arrow", (sql, parameters), dict(kwargs)))
        return ArrowCursor.from_rows([{"id": 1, "label": "ok"}], threshold_rows=1)

    def load_from_arrow(self, table: str, payload: bytes, **kwargs: Any) -> int:
        self.calls.append(("load_from_arrow", (table, len(payload)), dict(kwargs)))
        return 3

    def dry_run(self, sql: str, parameters: Any = None) -> BigQueryDryRunResult:
        self.calls.append(("dry_run", (sql, parameters), {}))
        return BigQueryDryRunResult(total_bytes_processed=2048, total_bytes_billed=2048, cache_hit=False)

    def create_object_table(self, config: ObjectTableConfig, *, if_not_exists: bool = True) -> None:
        self.calls.append(("create_object_table", config.table_name, {"if_not_exists": if_not_exists}))

    def list_object_table_refs(self, config: ObjectTableConfig, **kwargs: Any) -> list[ObjectRef]:
        self.calls.append(("list_object_table_refs", config.table_name, dict(kwargs)))
        return [
            ObjectRef(
                uri="gs://bkt/obj.json",
                version="7",
                content_type="application/json",
                size=64,
                updated="2026-11-16T00:00:00Z",
                signed_url="https://signed.invalid/obj.json",
            )
        ]

    def begin(self) -> None:
        self.calls.append(("begin", None, {}))

    def commit(self) -> None:
        self.calls.append(("commit", None, {}))

    def rollback(self) -> None:
        self.calls.append(("rollback", None, {}))


class _RecordingBigQueryAsyncNative:
    """Offline async double delegating to `_RecordingBigQuerySyncNative`."""

    def __init__(self) -> None:
        self._sync = _RecordingBigQuerySyncNative()
        self._sync.project_id, self._sync.dataset_id = "proj-async", "ds_async"

    def __getattr__(self, name: str) -> Any:
        return getattr(self._sync, name)

    def __setattr__(self, name: str, value: Any) -> None:
        if name == "_sync":
            super().__setattr__(name, value)
        else:
            setattr(self._sync, name, value)

    async def close(self) -> None:
        self._sync.closed = True

    def cursor(self) -> _RecordingBigQueryAsyncCursor:
        return _RecordingBigQueryAsyncCursor(self)

    async def execute(self, sql: str, parameters: Any = None, **kwargs: Any) -> int:
        return self._sync.execute(sql, parameters, **kwargs)

    async def execute_many(self, sql: str, param_sets: Any = None, **kwargs: Any) -> int:
        return self._sync.execute_many(sql, param_sets, **kwargs)

    async def execute_script(self, sql: str, parameters: Any = None, **kwargs: Any) -> list[dict[str, Any]]:
        return self._sync.execute_script(sql, parameters, **kwargs)

    async def execute_with_description(
        self, sql: str, parameters: Any = None, **kwargs: Any
    ) -> tuple[list[Any], list[str]]:
        return self._sync.execute_with_description(sql, parameters, **kwargs)

    async def select(self, sql: str, parameters: Any = None, **kwargs: Any) -> list[dict[str, Any]]:
        return self._sync.select(sql, parameters, **kwargs)

    async def select_to_arrow(self, sql: str, parameters: Any = None, **kwargs: Any) -> ArrowCursor:
        self._sync.calls.append(("select_to_arrow", (sql, parameters), dict(kwargs)))
        return ArrowCursor.from_rows([{"id": 2, "label": "async"}], threshold_rows=1)

    async def load_from_arrow(self, table: str, payload: bytes, **kwargs: Any) -> int:
        self._sync.calls.append(("load_from_arrow", (table, len(payload)), dict(kwargs)))
        return 4

    async def dry_run(self, sql: str, parameters: Any = None) -> BigQueryDryRunResult:
        self._sync.calls.append(("dry_run", (sql, parameters), {}))
        return BigQueryDryRunResult(total_bytes_processed=4096, total_bytes_billed=4096, cache_hit=True)


def test_bigquery_config_identity_connection_instance_and_tenant_rejection() -> None:
    """Verify BigQuery ``connection_instance`` preservation, connection shim metadata, and tenant rejection."""
    native = _RecordingBigQuerySyncNative()
    sync_cfg = BigQuerySyncConfig(
        project_id="proj-test",
        dataset_id="ds_test",
        connection_instance=native,
    )

    drv = sync_cfg.create_driver()
    assert isinstance(drv, BigQuerySyncDriver)
    assert drv.connection is native
    shim = sync_cfg.create_connection()
    assert isinstance(shim, BigQueryConnection)
    job = shim.query("SELECT @id AS id", {"id": 1})
    assert isinstance(job, BigQueryConnectionQueryJob)
    assert job.job_id == "job-123"
    assert job.session_id == "sess-456"
    assert job.cache_hit is True
    assert job.total_bytes_processed == 1024

    with pytest.raises(NotSupportedError):
        BigQuerySyncConfig(project_id="p", dataset_id="d", tenant_predicate=object())

    with pytest.raises(NotSupportedError):
        BigQueryAsyncConfig(project_id="p", dataset_id="d", tenant_predicate=object())


def test_bigquery_statement_config_typed_parameters_and_compound_scripts() -> None:
    """Verify `@name` GoogleSQL compilation, `TypedParameter` encoding, and procedural script detection."""
    stmt_cfg = bigquery_default_statement_config()
    assert isinstance(stmt_cfg, StatementConfig)
    assert stmt_cfg.dialect == "bigquery"
    assert stmt_cfg.parameter_config.default_execution_parameter_style == ParameterStyle.NAMED_AT

    encoded = encode_typed_bigquery_parameters(
        {
            "vec": TypedParameter([0.1, 0.2], list, semantic_name="ARRAY<FLOAT64>"),
            "meta": TypedParameter({"ok": True}, dict, semantic_name="JSON"),
            "id": 9,
        }
    )
    assert encoded["vec"] == {"type": "ARRAY<FLOAT64>", "values": [0.1, 0.2]}
    assert encoded["meta"] == {"type": "JSON", "value": '{"ok":true}'}
    assert encoded["id"] == 9

    compound = "DECLARE x INT64 DEFAULT 1; BEGIN SELECT x; END;"
    assert is_compound_googlesql_script(compound) is True
    assert is_compound_googlesql_script("SELECT 'DECLARE BEGIN END'; SELECT 1;") is False


async def test_bigquery_driver_zero_row_arrow_object_table_and_dry_run(mode: Literal["sync", "async"]) -> None:
    """Verify zero-row metadata, compound script routing, Arrow I/O, ObjectTable RPCs, and dry-run delegation."""
    is_async = mode == "async"
    native: Any = _RecordingBigQueryAsyncNative() if is_async else _RecordingBigQuerySyncNative()
    native.description_rows = [{"id": 2}] if is_async else []
    native.description_cols = ["id"] if is_async else ["id", "title"]
    cfg_cls: type[Any] = BigQueryAsyncConfig if is_async else BigQuerySyncConfig
    cfg = cfg_cls(project_id="proj-test", dataset_id="ds_test", connection_instance=native)

    async with enter_context(mode, cfg.provide_session()) as driver:
        res = await settle(mode, driver.execute("SELECT id, title FROM items WHERE id = @id", {"id": 5}))
        if is_async:
            assert res.get_data() == [{"id": 2}]
        else:
            assert res.data == [] and res.column_names == ["id", "title"]

        arrow_res = await settle(
            mode,
            driver.select_to_arrow(
                "SELECT id, label FROM items", selected_fields=["id", "label"], max_streams=2, threshold_rows=10
            ),
        )
        assert isinstance(arrow_res.data, pa.Table) and arrow_res.rows_affected == 1
        assert native.calls[-1][0] == "select_to_arrow"
        assert native.calls[-1][2] == {"threshold_rows": 10, "selected_fields": ["id", "label"], "max_streams": 2}

        tbl = pa.table({"id": [1, 2], "name": ["a", "b"]})
        job = await settle(mode, driver.load_from_arrow("`proj-test`.`ds_test`.`items`", tbl, overwrite=not is_async))
        assert job.telemetry is not None and job.telemetry["rows_processed"] == (4 if is_async else 3)
        assert native.calls[-1][0] == "load_from_arrow"
        assert native.calls[-1][2] == {
            "mode": "PENDING",
            "write_disposition": "WRITE_APPEND" if is_async else "WRITE_TRUNCATE",
        }

        dry = await settle(mode, driver.dry_run("SELECT 1"))
        assert dry.cache_hit is is_async and dry.total_bytes_processed == (4096 if is_async else 2048)

        if not is_async:
            compound_sql = "DECLARE v INT64 DEFAULT 1; BEGIN SELECT v; END;"
            script_res = driver.execute_script(compound_sql)
            assert script_res.total_statements == 1 and script_res.successful_statements == 1
            assert native.calls[-1][0] == "execute" and native.calls[-1][1][0] == compound_sql

            ot_cfg = ObjectTableConfig(
                table_name="`proj-test`.`ds_test`.`assets`", connection_id="us.conn", uris=("gs://bkt/*",)
            )
            driver.create_object_table(ot_cfg)
            refs = driver.list_object_table_refs(ot_cfg, limit=5)
            assert (
                len(refs) == 1
                and isinstance(refs[0], ObjectRef)
                and refs[0].uri == "gs://bkt/obj.json"
                and refs[0].version == "7"
            )
            with pytest.raises(NotImplementedError):
                driver.create_savepoint("sp_unsupported")


def test_bigquery_data_dictionary_metadata_scope_and_feature_flags() -> None:
    """Verify `BigQueryMetadataScope` and data dictionary version, tables, and feature capability flags."""
    scope = BigQueryMetadataScope(project="proj-test", dataset="ds_test", region="us")
    assert scope.project == "proj-test"
    assert scope.dataset == "ds_test"
    assert scope.region == "us"

    native = _RecordingBigQuerySyncNative()
    native.select_rows = [{"table_name": "events", "table_type": "BASE TABLE", "schema_name": "ds_test"}]
    native.description_rows = [{"table_name": "events", "table_type": "BASE TABLE", "schema_name": "ds_test"}]
    native.description_cols = ["table_name", "table_type", "schema_name"]
    driver = BigQuerySyncDriver(native)

    dd = BigQuerySyncDataDictionary()
    assert dd.get_feature_flag(driver, "supports_json") is True
    assert dd.get_feature_flag(driver, "supports_vectors") is True
    assert dd.get_feature_flag(driver, "supports_transactions") is True
    assert dd.get_feature_flag(driver, "supports_savepoints") is False
    tables = dd.get_tables(driver, schema="ds_test")
    assert len(tables) == 1
    assert tables[0]["table_name"] == "events"
    assert isinstance(BigQueryAsyncDataDictionary(), BigQueryAsyncDataDictionary)


async def test_bigquery_sessions_create_distinct_drivers_and_mark_closed(mode: Literal["sync", "async"]) -> None:
    """Verify repeated `provide_session` entries yield fresh drivers and mark exited drivers closed."""
    native: Any = _RecordingBigQueryAsyncNative() if mode == "async" else _RecordingBigQuerySyncNative()
    cfg_cls: type[Any] = BigQueryAsyncConfig if mode == "async" else BigQuerySyncConfig
    cfg = cfg_cls(
        project_id="proj-test",
        dataset_id="ds_test",
        connection_instance=native,
        driver_features={"reset_session_on_release": True},
    )
    async with enter_context(
        mode, cfg.provide_session(statement_config=bigquery_default_statement_config())
    ) as driver_one:
        assert cast("object", driver_one.connection) is native
    assert not driver_one.connection and repr(driver_one.connection) == "<ClosedConnection>"

    async with enter_context(mode, cfg.provide_session()) as driver_two:
        assert driver_two is not driver_one and cast("object", driver_two.connection) is native
    assert not driver_two.connection and repr(driver_two.connection) == "<ClosedConnection>"
    assert cast("Any", native).calls == []

    async with enter_context(mode, cfg.provide_connection("ignored-arg", custom_flag=True)) as conn:
        assert conn is native


def test_bigquery_reset_session_on_release_clears_active_session() -> None:
    """Verify `reset_session_on_release=True` resets active session state without failing on stateless REST."""
    sync_native = _RecordingBigQuerySyncNative()
    sync_native._session_id = "sess-sync-1"
    sync_native._in_transaction = True
    sync_native._client = object()
    sync_cfg = BigQuerySyncConfig(
        project_id="proj-test",
        dataset_id="ds_test",
        connection_instance=sync_native,
        reset_session_on_release=True,
    )
    with sync_cfg.provide_session():
        pass
    assert cast("str | None", sync_native._session_id) is None
    assert not sync_native._in_transaction
    assert any("ABORT_SESSION" in call[1][0] for call in sync_native.calls if call[0] == "execute")


@pytest.mark.parametrize(
    ("replica_spec", "expected_project", "expected_dataset"),
    [
        ("bigquery://reader-proj/ds_ro", "reader-proj", "ds_ro"),
        ({"project": "reader-dict", "dataset_id": "ds_dict"}, "reader-dict", "ds_dict"),
        ("reader-plain-project", "reader-plain-project", "ds_primary"),
    ],
)
def test_bigquery_replicas_routing_and_validation(
    mode: Literal["sync", "async"],
    replica_spec: str | dict[str, Any],
    expected_project: str,
    expected_dataset: str | None,
) -> None:
    """Verify `replicas=` configures derived replica pools and rejects boolean `replicas=True`."""
    cfg_cls: type[Any] = BigQueryAsyncConfig if mode == "async" else BigQuerySyncConfig
    primary = cfg_cls(project_id="primary-proj", dataset_id="ds_primary", replicas=[replica_spec])
    assert "default" in primary.replica_groups
    replica_cfg = primary.replica_groups["default"].specs[0].config
    assert isinstance(replica_cfg, cfg_cls) and replica_cfg.is_replica is True
    assert (replica_cfg.project_id, replica_cfg.dataset_id) == (expected_project, expected_dataset)
    with pytest.raises((ImproperConfigurationError, SQLSpecImproperConfigurationError)):
        cfg_cls(project_id="primary-proj", dataset_id="ds_primary", replicas=True)


async def test_bigquery_select_to_storage_native_export_and_streaming(mode: Literal["sync", "async"]) -> None:
    """Verify `select_to_storage` uses native `EXPORT DATA` for GCS and streams local destinations."""
    native: Any = _RecordingBigQueryAsyncNative() if mode == "async" else _RecordingBigQuerySyncNative()
    native.select_rows = [{"id": 1, "label": "row-1"}]
    native.description_rows = [{"id": 1, "label": "row-1"}]
    native.description_cols = ["id", "label"]
    cfg_cls: type[Any] = BigQueryAsyncConfig if mode == "async" else BigQuerySyncConfig
    cfg = cfg_cls(
        project_id="proj-test",
        dataset_id="ds_test",
        connection_instance=native,
        driver_features={"native_export_connection": "proj-test.us.conn1"},
    )
    async with enter_context(mode, cfg.provide_session()) as driver:
        gcs_uri = "gcs://bkt/part-*.parquet" if mode == "async" else "gs://my-bucket/out/*.parquet"
        gcs_job = await settle(mode, driver.select_to_storage("SELECT id, label FROM items", gcs_uri))
        assert gcs_job.telemetry is not None and gcs_job.telemetry["extra"] == {"native_export": True}
        assert native.calls[-1][0] == "execute" and "EXPORT DATA" in native.calls[-1][1][0]
        assert gcs_uri.replace("gcs://", "gs://") in native.calls[-1][1][0]

        if mode == "sync":
            s3_job = await settle(
                mode,
                driver.select_to_storage("SELECT id, label FROM items", "s3://my-bucket/out/*.csv", format_hint="csv"),
            )
            assert s3_job.telemetry is not None and "WITH CONNECTION `proj-test.us.conn1`" in native.calls[-1][1][0]

        stream_job = await settle(
            mode,
            driver.select_to_storage(
                "SELECT id, label FROM items", f"memory://{mode}-export/items.parquet", format_hint="parquet"
            ),
        )
        assert stream_job.telemetry is not None


class _CountingBigQueryCursor(CountingSyncCursor):
    """Sync counting PEP 249 cursor verifying single-execute, fetchall, close, and metadata behavior."""

    def __init__(
        self,
        *,
        rows: list[tuple[Any, ...]] | None = None,
        description: tuple[tuple[Any, ...], ...] | None = None,
        rowcount: int = 0,
        query_metadata: dict[str, Any] | None = None,
        error: BaseException | None = None,
    ) -> None:
        super().__init__(rows=rows, description=description, rowcount=rowcount, error=error)
        self._initial_metadata = dict(query_metadata) if query_metadata is not None else None
        self.query_metadata: dict[str, Any] | None = None

    def execute(self, sql: str, params: Any = None) -> Any:
        super().execute(sql, params)
        self.query_metadata = dict(self._initial_metadata) if self._initial_metadata is not None else None
        return self

    def executemany(self, sql: str, params_seq: Any) -> Any:
        batch = list(params_seq)
        if self._error is not None:
            self.executemany_calls.append((sql, batch))
            raise self._error
        super().executemany(sql, batch)
        self.query_metadata = dict(self._initial_metadata) if self._initial_metadata is not None else None
        return self


class _AsyncCountingBigQueryCursor(CountingAsyncCursor):
    """Async counting PEP 249 cursor delegating to `_CountingBigQueryCursor`."""

    def __init__(self, **kwargs: Any) -> None:
        super().__init__(_CountingBigQueryCursor(**kwargs))

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


class _CountingBigQueryConnection:
    """Connection double yielding counting cursors and recording `_after_query` metadata updates."""

    def __init__(self, *, asynchronous: bool = False, **kwargs: Any) -> None:
        self._asynchronous = asynchronous
        self._rows = kwargs.get("rows")
        self._description = kwargs.get("description")
        self._rowcount = kwargs.get("rowcount", 0)
        self._query_metadata = kwargs.get("query_metadata")
        self._error = kwargs.get("error")
        self.cursors: list[_CountingBigQueryCursor | _AsyncCountingBigQueryCursor] = []
        self.last_query_metadata: dict[str, Any] = {}

    def cursor(self) -> _CountingBigQueryCursor | _AsyncCountingBigQueryCursor:
        cls = _AsyncCountingBigQueryCursor if self._asynchronous else _CountingBigQueryCursor
        cur = cls(
            rows=self._rows,
            description=self._description,
            rowcount=self._rowcount,
            query_metadata=self._query_metadata,
            error=self._error,
        )
        self.cursors.append(cur)
        return cur

    def _after_query(self, metadata: dict[str, Any]) -> None:
        self.last_query_metadata = dict(metadata)


async def test_bigquery_cached_bound_queries_use_native_calls(
    mode: Literal["sync", "async"], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Cache hits send one bound request and record fresh job metadata without opening a cursor."""
    server = MockBigQueryRestServer()
    config = BigQueryConfig(project_id="test-proj", rest_endpoint=f"http://{server.host_port}")
    native = CoreSyncBigQueryDriver(config) if mode == "sync" else CoreAsyncBigQueryDriver(config)
    adapter = BigQuerySyncDriver if mode == "sync" else BigQueryAsyncDriver
    driver = adapter(native, statement_config=native_statement_config("bigquery", ParameterStyle.QMARK))
    read = "SELECT id FROM metrics WHERE id >= ?"
    update = "UPDATE metrics SET score = 2 WHERE id = ?"

    def unexpected_cursor(*args: Any, **kwargs: Any) -> NoReturn:
        pytest.fail("cached execution opened a cursor")

    try:
        named = adapter(native)
        named_read = "SELECT id FROM metrics WHERE id >= @item_id"
        for value in (1, 2):
            await settle(mode, named.execute(named_read, item_id=value))
            assert server.requests[-1]["body"]["queryParameters"][0]["parameterValue"]["value"] == str(value)
        await settle(mode, driver.execute(read, (1,)))
        await settle(mode, driver.execute(update, (1,)))
        server.requests.clear()
        monkeypatch.setattr(type(native), "cursor", unexpected_cursor)
        rows = await settle(mode, driver.execute(read, (2,)))
        assert [row["id"] for row in rows.all()] == [1, 2]
        assert native.last_query_metadata["total_rows"] == 2
        result = await settle(mode, driver.execute(update, (3,)))
        assert result.rows_affected == 1
        assert result.last_inserted_id is None
        assert native.last_query_metadata["num_dml_affected_rows"] == 1
        assert [request["body"]["queryParameters"][0]["parameterValue"]["value"] for request in server.requests] == [
            "2",
            "3",
        ]
    finally:
        await settle(mode, native.close())
        server.close()


async def test_bigquery_native_cursor_cache_hit_rows_and_cost_metadata(mode: Literal["sync", "async"]) -> None:
    """Repeated select performs one execute and one fetchall on cache hit and updates last_query_metadata."""
    metadata = {
        "job_id": "job-bq-77",
        "session_id": "sess-bq-99",
        "total_bytes_processed": 4096,
        "total_bytes_billed": 10485760,
        "cache_hit": True,
    }
    conn = _CountingBigQueryConnection(
        asynchronous=(mode == "async"),
        rows=[(1,)],
        description=(("a", None, None, None, None, None, None),),
        query_metadata=metadata,
    )
    driver: Any = BigQueryAsyncDriver(conn) if mode == "async" else BigQuerySyncDriver(conn)
    assert await settle(mode, driver.select("SELECT 1 AS a")) == [{"a": 1}]
    assert await settle(mode, driver.select("SELECT 1 AS a")) == [{"a": 1}]
    assert len(conn.cursors) == 2
    second_cursor = conn.cursors[1]
    assert len(second_cursor.execute_calls) == 1
    assert second_cursor.fetchall_calls == 1 and second_cursor.close_calls == 1
    assert conn.last_query_metadata == metadata


async def test_bigquery_native_cursor_dml_execute_many_and_script(mode: Literal["sync", "async"]) -> None:
    """Verify UPDATE rowcount, execute_many batching, and two-statement execute_script on native cursor."""
    driver_cls: type[Any] = BigQueryAsyncDriver if mode == "async" else BigQuerySyncDriver
    dml_conn = _CountingBigQueryConnection(asynchronous=(mode == "async"), rowcount=5)
    many_conn = _CountingBigQueryConnection(asynchronous=(mode == "async"))
    script_conn = _CountingBigQueryConnection(asynchronous=(mode == "async"))

    dml_res = await settle(
        mode, driver_cls(dml_conn).execute("UPDATE items SET active = @a WHERE id = @id", {"a": True, "id": 1})
    )
    many_res = await settle(
        mode,
        driver_cls(many_conn).execute_many("INSERT INTO items (id) VALUES (@id)", [{"id": 1}, {"id": 2}, {"id": 3}]),
    )
    script_res = await settle(mode, driver_cls(script_conn).execute_script("SELECT 1; SELECT 2;"))
    assert dml_res.rows_affected == 5
    assert many_res.rows_affected == 3 and len(many_conn.cursors[0].executemany_calls) == 1
    assert script_res.total_statements == 2 and script_res.successful_statements == 2
    assert len(script_conn.cursors[0].execute_calls) == 2


def test_bigquery_compile_statement_typed_date_parameter() -> None:
    """compile_bigquery_statement compiles once and encodes a date TypedParameter with its BigQuery type."""
    target_date = date(2026, 11, 20)
    stmt = SQL(
        "SELECT @d AS d",
        {"d": TypedParameter(target_date, date, semantic_name="DATE")},
        statement_config=bigquery_default_statement_config(),
    )
    compiled_sql, compiled_params = compile_bigquery_statement(stmt)
    assert "SELECT" in compiled_sql
    assert compiled_params == {"d": {"type": "DATE", "value": target_date}}


async def test_bigquery_native_cursor_invalid_query_maps_to_sql_parsing_error(mode: Literal["sync", "async"]) -> None:
    """Syntax error BigQueryError raised by the native cursor maps to SQLParsingError."""
    conn = _CountingBigQueryConnection(
        asynchronous=(mode == "async"),
        error=BigQueryError("HTTP 400: Syntax error: Unexpected identifier SELEC"),
    )
    driver: Any = BigQueryAsyncDriver(conn) if mode == "async" else BigQuerySyncDriver(conn)
    with pytest.raises(SQLParsingError):
        await settle(mode, driver.execute("SELEC 1"))


def test_bigquery_dbapi_cursor_is_native() -> None:
    """BigQuery DB-API connect().cursor() returns SyncBigQueryCursor."""
    conn = connect("bigquery://proj/ds?rest_endpoint=http://127.0.0.1:9050", autocommit=True)
    cursor = conn.cursor()
    try:
        assert isinstance(cursor, SyncBigQueryCursor)
    finally:
        cursor.close()
        if conn._driver is not None:
            conn._driver.close()


@pytest.mark.parametrize(
    ("sql", "kind", "rows", "description", "rowcount"),
    [
        pytest.param("SELECT 1 AS a", "fetch", [(1,)], (("a", None, None, None, None, None, None),), 0, id="select"),
        pytest.param("UPDATE items SET active = TRUE WHERE id = 1", "dml", None, None, 5, id="update"),
    ],
)
async def test_bigquery_cache_hit_makes_one_adapter_call_and_one_cursor(
    mode: Literal["sync", "async"],
    sql: str,
    kind: str,
    rows: list[tuple[Any, ...]] | None,
    description: tuple[tuple[Any, ...], ...] | None,
    rowcount: int,
) -> None:
    """A cached BigQuery statement invokes one adapter callable and opens and closes one cursor."""
    conn = _CountingBigQueryConnection(
        asynchronous=(mode == "async"), rows=rows, description=description, rowcount=rowcount
    )
    adapter: Any = BigQueryAsyncDriver(conn) if mode == "async" else BigQuerySyncDriver(conn)
    counts = _instrument_cache_hit_state(adapter, mode)
    await settle(mode, adapter.execute(sql))
    conn.cursors.clear()
    counts["fetch"] = counts["dml"] = 0
    await settle(mode, adapter.execute(sql))

    assert counts[kind] == 1 and counts["dml" if kind == "fetch" else "fetch"] == 0
    assert len(conn.cursors) == 1 and len(conn.cursors[0].execute_calls) == 1 and conn.cursors[0].close_calls == 1


@pytest.mark.parametrize(
    ("sql", "rows", "description", "rowcount"),
    [
        pytest.param("SELECT 1 AS a", [(1,)], (("a", None, None, None, None, None, None),), 0, id="select"),
        pytest.param(
            "SELECT 1 AS a WHERE FALSE", [], (("a", None, None, None, None, None, None),), 0, id="empty_select"
        ),
        pytest.param("UPDATE items SET active = TRUE WHERE id = 1", None, None, 5, id="update"),
    ],
)
async def test_bigquery_cache_hit_result_matches_method_path(
    mode: Literal["sync", "async"],
    sql: str,
    rows: list[tuple[Any, ...]] | None,
    description: tuple[tuple[Any, ...], ...] | None,
    rowcount: int,
) -> None:
    """Cached BigQuery executor results match the method path across selects, empty selects, and DML."""
    driver_cls: type[Any] = BigQueryAsyncDriver if mode == "async" else BigQuerySyncDriver
    fast_adapter = driver_cls(
        _CountingBigQueryConnection(
            asynchronous=(mode == "async"), rows=rows, description=description, rowcount=rowcount
        )
    )
    method_adapter = driver_cls(
        _CountingBigQueryConnection(
            asynchronous=(mode == "async"), rows=rows, description=description, rowcount=rowcount
        )
    )
    method_adapter.set_cached_statement_executor(None)
    await settle(mode, fast_adapter.execute(sql))
    await settle(mode, method_adapter.execute(sql))
    fast_res = await settle(mode, fast_adapter.execute(sql))
    method_res = await settle(mode, method_adapter.execute(sql))
    assert fast_res.all() == method_res.all()
    assert fast_res.column_names == method_res.column_names
    assert fast_res.rows_affected == method_res.rows_affected
    assert fast_res.last_inserted_id == method_res.last_inserted_id is None


async def test_bigquery_cache_hit_records_query_metadata(mode: Literal["sync", "async"]) -> None:
    """Cached BigQuery execution forwards cursor query_metadata to connection._after_query."""
    metadata = {
        "job_id": "job-bq-cached",
        "session_id": "sess-bq-cached",
        "total_bytes_processed": 100,
        "total_bytes_billed": 10,
        "cache_hit": False,
    }
    conn = _CountingBigQueryConnection(
        asynchronous=(mode == "async"),
        rows=[(1,)],
        description=(("a", None, None, None, None, None, None),),
        query_metadata=metadata,
    )
    adapter: Any = BigQueryAsyncDriver(conn) if mode == "async" else BigQuerySyncDriver(conn)
    await settle(mode, adapter.execute("SELECT 1 AS a"))
    conn.last_query_metadata.clear()
    await settle(mode, adapter.execute("SELECT 1 AS a"))
    assert conn.last_query_metadata == metadata


async def test_bigquery_cache_hit_error_records_no_metadata_and_matches_method_path(
    mode: Literal["sync", "async"],
) -> None:
    """Failed cached BigQuery runs map errors identically, record no metadata, and close the cursor."""
    native_error = BigQueryError("HTTP 400: Syntax error: Unexpected identifier SELEC")
    metadata = {"job_id": "job-bq-ok", "total_bytes_billed": 10, "cache_hit": False}
    fast_conn = _CountingBigQueryConnection(
        asynchronous=(mode == "async"),
        rows=[(1,)],
        description=(("a", None, None, None, None, None, None),),
        query_metadata=metadata,
    )
    method_conn = _CountingBigQueryConnection(
        asynchronous=(mode == "async"),
        rows=[(1,)],
        description=(("a", None, None, None, None, None, None),),
        query_metadata=metadata,
    )
    driver_cls: type[Any] = BigQueryAsyncDriver if mode == "async" else BigQuerySyncDriver
    fast_adapter, method_adapter = driver_cls(fast_conn), driver_cls(method_conn)
    method_adapter.set_cached_statement_executor(None)

    await settle(mode, fast_adapter.execute("SELECT 1 AS a"))
    await settle(mode, method_adapter.execute("SELECT 1 AS a"))
    fast_conn.last_query_metadata.clear()
    method_conn.last_query_metadata.clear()
    fast_conn._error = method_conn._error = native_error
    with pytest.raises(SQLParsingError) as fast_exc:
        await settle(mode, fast_adapter.execute("SELECT 1 AS a"))
    with pytest.raises(SQLParsingError) as method_exc:
        await settle(mode, method_adapter.execute("SELECT 1 AS a"))

    assert type(fast_exc.value) is type(method_exc.value)
    assert fast_exc.value.__cause__ is native_error
    assert fast_conn.last_query_metadata == {}
    assert fast_conn.cursors[-1].close_calls == 1


async def test_bigquery_cache_hit_not_registered_without_cursor(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """BigQuery adapters route cached runs through with_cursor when connection provides no cursor at init."""

    class _NoCursorBigQueryConnection:
        pass

    conn: Any = _NoCursorBigQueryConnection()
    adapter_cls: type[Any] = BigQueryAsyncDriver if mode == "async" else BigQuerySyncDriver
    adapter = adapter_cls(conn)
    conn.cursor = _CountingBigQueryConnection(
        asynchronous=(mode == "async"),
        rows=[(1,)],
        description=(("a", None, None, None, None, None, None),),
    ).cursor

    with_cursor_calls = 0
    orig_with_cursor = adapter_cls.with_cursor

    def _counted_with_cursor(self: Any, connection: Any) -> Any:
        nonlocal with_cursor_calls
        with_cursor_calls += 1
        return orig_with_cursor(self, connection)

    monkeypatch.setattr(adapter_cls, "with_cursor", _counted_with_cursor)
    await settle(mode, adapter.execute("SELECT 1 AS a"))
    with_cursor_calls = 0
    cached = await settle(mode, adapter.execute("SELECT 1 AS a"))
    assert with_cursor_calls == 1 and cached.all() == [{"a": 1}]


@pytest.mark.parametrize("config_cls", [BigQuerySyncConfig, BigQueryAsyncConfig])
@pytest.mark.parametrize(
    ("factory", "expected_session", "expected_key"),
    [
        (lambda cls: cls(project_id="test-proj", session_enabled=True), True, None),
        (lambda cls: cls(dsn="bigquery://test-proj/app_ds", session_enabled=True), True, None),
        (lambda cls: cls(project_id="test-proj", connection_config={"session_enabled": True}), True, None),
        (lambda cls: cls({"project_id": "test-proj", "session_enabled": True}), True, None),
        (
            lambda cls: cls(
                project_id="test-proj",
                driver_features={"session_enabled": True, "tenant_session_key": "org_id"},
            ),
            True,
            "org_id",
        ),
        (
            lambda cls: cls(project_id="test-proj").derive_pool(session_enabled=True, tenant_session_key="org_id"),
            True,
            "org_id",
        ),
        (lambda cls: cls(project_id="test-proj", session_enabled=False), False, None),
    ],
    ids=["kwarg", "dsn", "connection_config", "mapping", "driver_features", "derive_pool", "disabled"],
)
def test_bigquery_config_preserves_session_enabled_and_tenant_key(
    config_cls: type[BigQuerySyncConfig] | type[BigQueryAsyncConfig],
    factory: Callable[[Any], Any],
    expected_session: bool,
    expected_key: str | None,
) -> None:
    """SQLSpec BigQuery configs persist session_enabled and tenant_session_key into driver_features."""
    cfg = factory(config_cls)
    assert cfg.driver_features.get("session_enabled") is expected_session
    assert cfg.driver_features.get("tenant_session_key") == expected_key


@pytest.mark.parametrize("use_dsn", [False, True])
async def test_bigquery_session_mode_propagates_tenant_id_and_reuses_session(
    mode: Literal["sync", "async"],
    use_dsn: bool,
) -> None:
    """Session-enabled BigQuery SQLSpec drivers emit DECLARE once per session and SET on tenant switches."""
    requests_log: list[dict[str, Any]] = []
    session_counter = 0

    class _SessionAwareHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            _ = (format, args)

        def do_GET(self) -> None:
            requests_log.append({"method": "GET", "path": self.path, "body": {}})
            job_id = self.path.split("/queries/", 1)[-1].split("?", 1)[0]
            self._send_json(
                200,
                {
                    "jobComplete": True,
                    "jobReference": {"projectId": "test-proj", "jobId": job_id, "location": "US"},
                    "schema": {"fields": []},
                    "rows": [],
                    "totalRows": "0",
                    "numDmlAffectedRows": "1",
                },
            )

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            raw_body = self.rfile.read(length).decode("utf-8") if length > 0 else "{}"
            body = json.loads(raw_body) if raw_body else {}
            requests_log.append({"method": "POST", "path": self.path, "body": body})
            query_cfg = body.get("configuration", {}).get("query", {})
            sql = str(query_cfg.get("query") or body.get("query") or "")
            conn_props = query_cfg.get("connectionProperties") or body.get("connectionProperties") or []
            session_id = next((p.get("value") for p in conn_props if p.get("key") == "session_id"), None)
            nonlocal session_counter
            if bool(query_cfg.get("createSession") or body.get("createSession")) and not session_id:
                session_counter += 1
                session_id = f"bq-session-{session_counter}"
            resp: dict[str, Any] = {
                "jobComplete": True,
                "jobReference": {"projectId": "test-proj", "jobId": f"job-{len(requests_log)}", "location": "US"},
                "totalBytesProcessed": "1024",
                "cacheHit": False,
            }
            if session_id:
                if self.path.rstrip("/").endswith("/jobs"):
                    resp["statistics"] = {"sessionInfo": {"sessionId": session_id}}
                else:
                    resp["sessionInfo"] = {"sessionId": session_id}
            if sql.lstrip().upper().startswith("SELECT"):
                resp.update(
                    {
                        "schema": {
                            "fields": [
                                {"name": "id", "type": "INT64", "mode": "NULLABLE"},
                                {"name": "name", "type": "STRING", "mode": "NULLABLE"},
                            ]
                        },
                        "rows": [{"f": [{"v": "1"}, {"v": "alpha"}]}, {"f": [{"v": "2"}, {"v": "beta"}]}],
                        "totalRows": "2",
                    }
                )
            else:
                resp.update({"schema": {"fields": []}, "rows": [], "totalRows": "0", "numDmlAffectedRows": "1"})
            self._send_json(200, resp)

        def _send_json(self, status: int, payload: dict[str, Any]) -> None:
            encoded = json.dumps(payload).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

    server = HTTPServer(("127.0.0.1", 0), _SessionAwareHandler)
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
    thread.start()
    try:
        core_cls: type[Any] = CoreSyncBigQueryDriver if mode == "sync" else CoreAsyncBigQueryDriver
        cfg_cls: type[Any] = BigQuerySyncConfig if mode == "sync" else BigQueryAsyncConfig
        rest_endpoint = f"http://127.0.0.1:{server.server_port}"
        core_cfg = BigQueryConfig(project_id="test-proj", dataset_id="app_ds", rest_endpoint=rest_endpoint)
        core = core_cls(core_cfg)
        try:
            sqlspec_cfg = (
                cfg_cls(
                    dsn=f"bigquery://test-proj/app_ds?rest_endpoint={rest_endpoint}",
                    session_enabled=True,
                    connection_instance=core,
                )
                if use_dsn
                else cfg_cls(
                    project_id="test-proj",
                    dataset_id="app_ds",
                    rest_endpoint=rest_endpoint,
                    session_enabled=True,
                    tenant_session_key="org_id",
                    connection_instance=core,
                )
            )
            expected_var = "tenant_id" if use_dsn else "org_id"
            driver: Any = sqlspec_cfg.create_driver()

            first = await settle(mode, driver.select("SELECT id, name FROM metrics", tenant_id="tenant-a"))
            assert len(first) == 2
            assert core.session_id == "bq-session-1"

            post_bodies = [req["body"] for req in requests_log if req["method"] == "POST"]
            assert len(post_bodies) == 2
            declare_cfg = post_bodies[0].get("configuration", {}).get("query", post_bodies[0])
            assert bool(declare_cfg.get("createSession", False)) is True
            assert declare_cfg.get("query") == f"DECLARE {expected_var} STRING DEFAULT @tenant_id"
            assert declare_cfg["queryParameters"][0]["name"] == "tenant_id"
            assert declare_cfg["queryParameters"][0]["parameterValue"]["value"] == "tenant-a"

            query_cfg = post_bodies[1].get("configuration", {}).get("query", post_bodies[1])
            assert bool(query_cfg.get("createSession", False)) is False
            assert query_cfg.get("connectionProperties") == [{"key": "session_id", "value": "bq-session-1"}]
            assert query_cfg.get("query") == "SELECT id, name FROM metrics"

            second = await settle(mode, driver.execute("UPDATE metrics SET score = 1.0", tenant_id="tenant-b"))
            assert second.rows_affected >= 0
            post_bodies = [req["body"] for req in requests_log if req["method"] == "POST"]
            set_cfg = post_bodies[2].get("configuration", {}).get("query", post_bodies[2])
            assert bool(set_cfg.get("createSession", False)) is False
            assert set_cfg.get("connectionProperties") == [{"key": "session_id", "value": "bq-session-1"}]
            assert set_cfg.get("query") == f"SET {expected_var} = @tenant_id"
            assert set_cfg["queryParameters"][0]["parameterValue"]["value"] == "tenant-b"

            def _assert_set_tenant(expected_tenant: str) -> None:
                bodies = [req["body"] for req in requests_log if req["method"] == "POST"]
                assert any(
                    (cfg := body.get("configuration", {}).get("query", body)).get("query")
                    == f"SET {expected_var} = @tenant_id"
                    and cfg["queryParameters"][0]["parameterValue"]["value"] == expected_tenant
                    for body in bodies
                )

            assert (
                len(
                    await settle(
                        mode,
                        driver.execute_stack(
                            StatementStack().push_execute("SELECT id FROM metrics"), tenant_id="tenant-c"
                        ),
                    )
                )
                == 1
            )
            _assert_set_tenant("tenant-c")
            many_res = await settle(
                mode,
                driver.execute_many(
                    "INSERT INTO metrics (id, name, score) VALUES (@id, @name, @score)",
                    [{"id": 3, "name": "gamma", "score": 7.5}],
                    tenant_id="tenant-d",
                ),
            )
            assert many_res.rows_affected == 1
            _assert_set_tenant("tenant-d")
            script_res = await settle(
                mode, driver.execute_script("SELECT id FROM metrics; SELECT name FROM metrics", tenant_id="tenant-e")
            )
            assert script_res.rows_affected >= 0
            _assert_set_tenant("tenant-e")
            post_bodies = [req["body"] for req in requests_log if req["method"] == "POST"]
            assert not any(
                (body.get("configuration", {}).get("query", body)).get("query", "").startswith("DECLARE ")
                for body in post_bodies[1:]
            )

            with pytest.raises(NotSupportedError, match="metadata-only"):
                await settle(mode, driver.dry_run("SELECT 1", tenant_id="tenant-a"))
        finally:
            await settle(mode, core.close())
    finally:
        server.shutdown()
        server.server_close()


@pytest.mark.parametrize("bad_key", ["123bad", "bad-key", "tenant; DROP TABLE x"])
async def test_bigquery_session_mode_rejects_invalid_tenant_session_key(
    mode: Literal["sync", "async"],
    bad_key: str,
) -> None:
    """Invalid tenant_session_key identifiers raise ImproperConfigurationError before issuing queries."""
    engine = InMemoryBigQueryEngine()
    core: Any = SimulatedSyncCoreDriver(engine) if mode == "sync" else SimulatedAsyncCoreDriver(engine)
    driver: Any = (
        BigQuerySyncDriver(core, driver_features={"session_enabled": True, "tenant_session_key": bad_key})
        if mode == "sync"
        else BigQueryAsyncDriver(core, driver_features={"session_enabled": True, "tenant_session_key": bad_key})
    )
    with pytest.raises(ImproperConfigurationError, match="Invalid BigQuery tenant_session_key"):
        await settle(mode, driver.select("SELECT 1", tenant_id="tenant-a"))
    assert engine.executed_sql == []


async def test_bigquery_session_disabled_config_rejects_tenant_id(mode: Literal["sync", "async"]) -> None:
    """Explicit session_enabled=False on BigQuery configs keeps rejecting tenant_id calls."""
    engine = InMemoryBigQueryEngine()
    core: Any = SimulatedSyncCoreDriver(engine) if mode == "sync" else SimulatedAsyncCoreDriver(engine)
    cfg: Any = (
        BigQuerySyncConfig(project_id="test-proj", session_enabled=False, connection_instance=core)
        if mode == "sync"
        else BigQueryAsyncConfig(project_id="test-proj", session_enabled=False, connection_instance=core)
    )
    driver = cfg.create_driver()
    with pytest.raises(NotSupportedError, match="Tenant session enforcement is unsupported for BigQuery"):
        await settle(mode, driver.select("SELECT 1", tenant_id="tenant-a"))
    assert engine.executed_sql == []


async def test_bigquery_pending_tenant_id_cleared_on_prepare_and_cursor_open_errors(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Exceptions during prepare_statement or with_cursor setup must clear _pending_tenant_id."""
    engine = InMemoryBigQueryEngine()
    core: Any = SimulatedSyncCoreDriver(engine) if mode == "sync" else SimulatedAsyncCoreDriver(engine)
    driver_cls: type[Any] = BigQueryAsyncDriver if mode == "async" else BigQuerySyncDriver
    driver = driver_cls(core, driver_features={"session_enabled": True})
    base_cls: type[Any] = BaseAsyncDriver if mode == "async" else BaseSyncDriver

    def _fail_prepare(*_args: Any, **_kwargs: Any) -> NoReturn:
        raise ValueError("prepare boom")

    with monkeypatch.context() as mp:
        mp.setattr(base_cls, "prepare_statement", _fail_prepare)
        with pytest.raises(ValueError, match="prepare boom"):
            driver.prepare_statement("SELECT 1", kwargs={"tenant_id": "tenant-leaked"})
        assert driver._pending_tenant_id is None

    bad_driver = driver_cls(core, driver_features={"session_enabled": True, "tenant_session_key": "123bad"})
    bad_driver._pending_tenant_id = "tenant-leaked"
    with pytest.raises(ImproperConfigurationError, match="Invalid BigQuery tenant_session_key"):
        async with enter_context(mode, bad_driver.with_cursor(core)):
            pass
    assert bad_driver._pending_tenant_id is None

    def _fail_open_cursor(*_args: Any, **_kwargs: Any) -> NoReturn:
        raise RuntimeError("open cursor boom")

    with monkeypatch.context() as mp:
        mp.setattr(bq_driver_mod, "_open_cursor", _fail_open_cursor)
        driver._pending_tenant_id = "tenant-leaked"
        with pytest.raises(RuntimeError, match="open cursor boom"):
            async with enter_context(mode, driver.with_cursor(core)):
                pass
        assert driver._pending_tenant_id is None

    await settle(mode, driver.select("SELECT 1 AS ok"))
    assert not any("tenant_id" in sql for sql in engine.executed_sql)


def test_bigquery_open_cursor_signature_probe_is_cached(monkeypatch: pytest.MonkeyPatch) -> None:
    """Repeated `_open_cursor(..., create_session=True)` calls reuse cached signature detection."""
    seen: list[bool] = []

    class _SessionConn:
        def cursor(self, *, create_session: bool = False) -> str:
            seen.append(create_session)
            return "cursor"

    conn = _SessionConn()
    _assert_signature_probe_cached(monkeypatch, lambda: _open_cursor(conn, create_session=True))
    assert seen == [True, True, True]


def test_bigquery_core_parameters_scripts_config_and_exceptions() -> None:
    """Exercise BigQuery core typed encoding, script detection, config resolution, and exception mapping."""
    assert bq_core.build_profile().name == "BigQuery"
    assert bq_core.default_statement_config() is not None

    encoded = bq_core.encode_typed_bigquery_parameters(
        {
            "json_obj": TypedParameter({"a": 1}, original_type=dict),
            "flag": TypedParameter(True),
            "num": TypedParameter(7),
            "flt": TypedParameter(1.5),
            "dec": TypedParameter(Decimal("12.34")),
            "raw": TypedParameter(memoryview(b"abc")),
            "ts": TypedParameter(datetime(2026, 1, 1, tzinfo=UTC)),
            "dt": TypedParameter(date(2026, 1, 1)),
            "tm": TypedParameter(time(12, 30)),
            "empty_arr": TypedParameter([]),
            "int_arr": TypedParameter([1, 2]),
            "struct_val": TypedParameter({"x": TypedParameter(5), "y": "ok"}, semantic_name="STRUCT"),
            "mv": memoryview(b"z"),
        }
    )
    assert encoded["json_obj"]["type"] == "JSON"
    assert encoded["flag"]["type"] == "BOOL"
    assert encoded["num"]["type"] == "INT64"
    assert encoded["flt"]["type"] == "FLOAT64"
    assert encoded["dec"]["type"] == "NUMERIC"
    assert encoded["raw"] == {"type": "BYTES", "value": b"abc"}
    assert encoded["ts"]["type"] == "TIMESTAMP"
    assert encoded["dt"]["type"] == "DATE"
    assert encoded["tm"]["type"] == "TIME"
    assert encoded["empty_arr"] == {"type": "ARRAY<STRING>", "values": []}
    assert encoded["int_arr"] == {"type": "ARRAY<INT64>", "values": [1, 2]}
    assert encoded["struct_val"]["fields"]["x"] == {"type": "INT64", "value": 5}
    assert encoded["mv"] == b"z"

    assert bq_core.encode_typed_bigquery_parameters(None) is None
    assert bq_core.encode_typed_bigquery_parameters([memoryview(b"a")]) == [b"a"]
    assert bq_core.encode_typed_bigquery_parameters(99) == 99
    assert bq_core.encode_typed_bigquery_many(None) == []
    assert bq_core.encode_typed_bigquery_many([{"a": 1}]) == [{"a": 1}]
    assert bq_core.encode_typed_bigquery_many({"a": 1}) == [{"a": 1}]

    sql_text, params = bq_core.compile_bigquery_statement(
        SQL("SELECT 1", statement_config=bq_core.BIGQUERY_STATEMENT_CONFIG)
    )
    assert "SELECT 1" in sql_text
    assert params is None

    assert bq_core.is_compound_googlesql_script("") is False
    assert bq_core.is_compound_googlesql_script("SELECT 'BEGIN END' -- DECLARE x") is False
    assert bq_core.is_compound_googlesql_script("DECLARE x INT64 DEFAULT 1; SELECT x;") is True
    assert bq_core.is_compound_googlesql_script("BEGIN SELECT 1; END;") is True

    assert bq_core.positive_int_or_none(None, "x") is None
    assert bq_core.positive_int_or_none(5, "x") == 5

    assert bq_core.quote_bigquery_identifier(" my_col ") == "`my_col`"
    with pytest.raises(ImproperConfigurationError):
        bq_core.quote_bigquery_identifier("   ")

    nested_src = SimpleNamespace(
        connection_instance=SimpleNamespace(config=SimpleNamespace(effective_project_id="p-eff", dataset_id="ds1"))
    )
    assert bq_core.resolve_project_id(nested_src) == "p-eff"
    assert bq_core.resolve_dataset_id(nested_src) == "ds1"
    assert bq_core.qualify_store_table(nested_src, "events") == "`p-eff`.`ds1`.`events`"
    assert bq_core.qualify_store_table({"dataset_id": "ds2"}, "events") == "`ds2`.`events`"
    assert bq_core.qualify_store_table({}, "ds3.events") == "`ds3`.`events`"

    part, opts = bq_core.bigquery_partition_clauses(
        "created_at", enabled=True, expiration_days=7, require_filter=True, cluster_by=("channel",)
    )
    assert "PARTITION BY DATE(created_at)" in part
    assert "CLUSTER BY channel" in part
    assert "partition_expiration_days = 7" in opts
    assert "require_partition_filter = TRUE" in opts
    assert bq_core.bigquery_partition_clauses("created_at", enabled=False, cluster_by=("id",)) == (
        "\nCLUSTER BY id",
        "",
    )

    existing_cfg = BigQueryConfig(project_id="proj-a")
    assert bq_core.resolve_bigquery_config(existing_cfg) is existing_cfg
    assert bq_core.resolve_bigquery_config("bigquery://proj-b/ds-b").project_id == "proj-b"
    with pytest.raises(ImproperConfigurationError, match="bigquery:// or bq://"):
        bq_core.resolve_bigquery_config("postgres://localhost/db")
    mapped_cfg = bq_core.resolve_bigquery_config(
        {"project": "proj-c", "dataset": "ds-c", "statement_cache_size": 32, "rest_endpoint": "http://localhost:9050"}
    )
    assert mapped_cfg.project_id == "proj-c"
    assert mapped_cfg.dataset_id == "ds-c"

    assert bq_core.parse_utc_timestamp(None).tzinfo == UTC
    assert bq_core.parse_utc_timestamp(datetime(2026, 1, 1)).tzinfo == UTC
    assert bq_core.parse_utc_timestamp(1_700_000_000).tzinfo == UTC
    assert bq_core.parse_utc_timestamp("2026-01-01T00:00:00Z").tzinfo == UTC
    with pytest.raises(DataError):
        bq_core.parse_utc_timestamp(object())

    job_cfg = SimpleNamespace(
        query_parameters=[
            SimpleNamespace(name="p1", value=10, type_="INT64"),
            SimpleNamespace(name="arr", values=[1, 2], array_type="INT64"),
            SimpleNamespace(
                name="st",
                sub_parameters={"a": SimpleNamespace(name=None, value="v", type_="STRING")},
            ),
            SimpleNamespace(
                name="st_seq",
                sub_parameters=[SimpleNamespace(name="k", value=1, type_="INT64")],
            ),
            SimpleNamespace(name=None, value="pos", type_=None),
        ],
        maximum_bytes_billed=1024,
        labels={"env": "test"},
        destination="p.d.t",
        write_disposition="WRITE_TRUNCATE",
    )
    merged, job_kwargs = bq_core.extract_bigquery_job_config({"base": 1}, job_cfg)
    assert isinstance(merged, dict)
    assert merged["p1"] == {"type": "INT64", "value": 10}
    assert merged["arr"] == {"type": "ARRAY<INT64>", "values": [1, 2]}
    assert merged["st"]["type"] == "STRUCT"
    assert merged["st_seq"]["fields"]["k"] == {"type": "INT64", "value": 1}
    assert job_kwargs == {
        "maximum_bytes_billed": 1024,
        "job_labels": {"env": "test"},
        "destination_table": "p.d.t",
        "write_disposition": "WRITE_TRUNCATE",
    }

    assert bq_core.is_bigquery_table_missing(SQLSpecNotFoundError("missing")) is True
    assert bq_core.is_bigquery_table_missing(RuntimeError("HTTP 404 table not found")) is True
    assert bq_core.is_bigquery_table_missing(RuntimeError("other")) is False

    existing_err = SQLSpecError("already")
    assert bq_core.map_bigquery_exception(existing_err) is existing_err
    assert isinstance(bq_core.map_bigquery_exception(NotSupportedError("no")), DialectNotSupportedError)
    assert isinstance(bq_core.map_bigquery_exception(GoogleCloudAuthError("auth")), PermissionDeniedError)
    assert isinstance(bq_core.map_bigquery_exception(BigQueryRowError("row")), DataError)
    assert isinstance(bq_core.map_bigquery_exception(RuntimeError("HTTP 403 denied")), PermissionDeniedError)
    assert isinstance(bq_core.map_bigquery_exception(RuntimeError("HTTP 404 missing")), SQLSpecNotFoundError)
    assert isinstance(
        bq_core.map_bigquery_exception(RuntimeError("HTTP 408 query deadline exceeded")), QueryTimeoutError
    )
    assert isinstance(
        bq_core.map_bigquery_exception(RuntimeError("HTTP 408 connect timed out")), ConnectionTimeoutError
    )
    assert isinstance(bq_core.map_bigquery_exception(RuntimeError("HTTP 409 already exists")), IntegrityError)
    assert isinstance(bq_core.map_bigquery_exception(RuntimeError("HTTP 503 unavailable")), OperationalError)
    assert isinstance(bq_core.map_bigquery_exception(RuntimeError("HTTP 400 syntax error")), SQLParsingError)
    assert isinstance(bq_core.map_bigquery_exception(RuntimeError("HTTP 400 bad value")), DataError)
    assert isinstance(bq_core.map_bigquery_exception(BigQueryError("permission denied")), PermissionDeniedError)
    assert isinstance(bq_core.map_bigquery_exception(BigQueryError("table does not exist")), SQLSpecNotFoundError)
    assert isinstance(bq_core.map_bigquery_exception(BigQueryError("invalid query")), SQLParsingError)
    assert isinstance(bq_core.map_bigquery_exception(GoogleCloudError("network error")), DatabaseConnectionError)
    assert isinstance(bq_core.map_bigquery_exception(DatabaseError("generic failure")), OperationalError)
    assert bq_core.map_bigquery_exception(ValueError("plain")) is None


@pytest.mark.parametrize("bad_int", [0, -1, True, "5"])
def test_bigquery_core_positive_int_or_none_rejects_invalid(bad_int: Any) -> None:
    """BigQuery positive_int_or_none rejects non-positive, boolean, and non-integer inputs."""
    with pytest.raises(ImproperConfigurationError):
        bq_core.positive_int_or_none(bad_int, "x")


def test_bigquery_connection_and_query_job_branches(monkeypatch: pytest.MonkeyPatch) -> None:
    """Exercise BigQueryConnection wrapper methods and BigQueryConnectionQueryJob accessors."""
    calls: list[str] = []

    class _FakeBQDriver:
        project_id = "proj-x"
        dataset_id = "ds-x"
        config = SimpleNamespace(location="EU")
        last_query_metadata = {
            "job_id": "job-1",
            "session_id": "sess-1",
            "total_bytes_processed": 512,
            "total_bytes_billed": 1024,
            "cache_hit": True,
            "num_dml_affected_rows": 2,
        }

        def connect(self) -> None:
            calls.append("connect")

        def close(self) -> None:
            calls.append("close")

        def select(self, _sql: str, _params: Any = None, **_kw: Any) -> list[dict[str, Any]]:
            calls.append("select")
            return [{"id": 1, "name": "a"}]

        def cursor(self, **_kw: Any) -> str:
            calls.append("cursor")
            return "cur"

        def execute(self, _sql: str, _params: Any = None, **_kw: Any) -> int:
            calls.append("execute")
            return 3

        def execute_with_description(
            self, _sql: str, _params: Any = None, **_kw: Any
        ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
            calls.append("execute_with_description")
            return [(1,)], ("id",)

        def execute_script(self, _sql: str, _params: Any = None) -> list[dict[str, Any]]:
            calls.append("execute_script")
            return [{"ok": True}]

        def dry_run(self, _sql: str, _params: Any = None) -> dict[str, int]:
            calls.append("dry_run")
            return {"bytes": 10}

        def select_to_arrow(self, _sql: str, _params: Any = None, **_kw: Any) -> str:
            calls.append("select_to_arrow")
            return "arrow"

        def load_from_arrow(self, _table: str, _data: Any, **_kw: Any) -> int:
            calls.append("load_from_arrow")
            return 4

        def begin(self) -> None:
            calls.append("begin")

        def commit(self) -> None:
            calls.append("commit")

        def rollback(self) -> None:
            calls.append("rollback")

        def _after_query(self, _meta: dict[str, Any]) -> None:
            calls.append("_after_query")

    with bq_core.BigQueryConnection(_FakeBQDriver()) as conn:
        assert conn.project == "proj-x"
        assert conn.dataset_id == "ds-x"
        assert conn.location == "EU"
        job = conn.query("SELECT 1", job_config=SimpleNamespace(maximum_bytes_billed=2048))
        assert job.job_id == "job-1"
        assert job.session_id == "sess-1"
        assert job.total_bytes_processed == 512
        assert job.total_bytes_billed == 1024
        assert job.cache_hit is True
        assert job.num_dml_affected_rows == 2
        assert job.result() == [{"id": 1, "name": "a"}]
        assert list(job) == [{"id": 1, "name": "a"}]
        assert len(job) == 1

        explicit_cursor = SimpleNamespace(to_arrow_table=lambda: "explicit-arrow")
        job_with_cursor = bq_core.BigQueryConnectionQueryJob([{"id": 1}], {}, arrow_cursor=cast("Any", explicit_cursor))
        assert job_with_cursor.to_arrow() == "explicit-arrow"
        monkeypatch.setattr(
            ArrowCursor,
            "from_rows",
            staticmethod(lambda _rows, **_kw: SimpleNamespace(to_arrow_table=lambda: "fallback-arrow")),
        )
        assert job.to_arrow() == "fallback-arrow"

        assert conn.cursor() == "cur"
        assert conn.execute("DELETE FROM t", job_config=SimpleNamespace(labels={"k": "v"})) == 3
        assert conn.execute("DELETE FROM t") == 3
        assert conn.execute_with_description("SELECT 1") == ([(1,)], ("id",))
        assert conn.select("SELECT 1") == [{"id": 1, "name": "a"}]
        assert conn.execute_script("BEGIN SELECT 1; END;") == [{"ok": True}]
        assert conn.dry_run("SELECT 1") == {"bytes": 10}
        assert conn.select_to_arrow("SELECT 1") == "arrow"
        assert conn.load_from_arrow("t", []) == 4
        conn.begin()
        conn.commit()
        conn.rollback()
        conn._after_query({})

    assert "connect" in calls and "close" in calls


@pytest.mark.parametrize("raw_value", [[], (1, 2), True, 42, {"k": "v"}])
def test_bigquery_declared_json_coercer_encodes_json_descriptor(raw_value: Any) -> None:
    """BigQuery declared JSON coercion tags values as JSON rather than untyped ARRAY<STRING>."""
    coerced = bq_core._coerce_declared_json(raw_value, "json")
    assert isinstance(coerced, TypedParameter)
    assert coerced.semantic_name == "JSON"
    encoded = bq_core.encode_typed_bigquery_parameters({"payload": coerced})
    assert encoded["payload"]["type"] == "JSON"
    assert isinstance(encoded["payload"]["value"], str)


class _ClosableFakeAsyncSpannerClient(FakeAsyncSpannerClient):
    """FakeAsyncSpannerClient implementing AsyncSpannerClientProtocol.close."""

    __slots__ = ()

    async def close(self) -> None:
        return None


def test_spanner_sync_config_sessions_connection_shim_and_data_dictionary() -> None:
    """Verify SpannerSyncConfig ReadOnly vs ReadWrite sessions, SpannerConnection, and SpannerDataDictionary."""
    core_driver = SyncSpannerDriver(
        SpannerConfig(
            project_id="test-proj",
            instance_id="test-inst",
            database_id="sqlspec-sync-db",
        ),
        client=ClosableFakeSpannerClient(),
    )
    config = SpannerSyncConfig(
        project_id="test-proj",
        instance_id="test-inst",
        database_id="sqlspec-sync-db",
        storage_backend="memory://",
        connection_instance=core_driver,
    )
    shim = config.create_connection()
    shim.update_ddl(
        [
            """
            CREATE TABLE parent_users (
                user_id STRING(64) NOT NULL,
                email STRING(256) NOT NULL
            ) PRIMARY KEY (user_id)
            """,
            """
            CREATE TABLE child_orders (
                user_id STRING(64) NOT NULL,
                order_id STRING(64) NOT NULL,
                total INT64 NOT NULL
            ) PRIMARY KEY (user_id, order_id),
            INTERLEAVE IN PARENT parent_users ON DELETE CASCADE
            """,
            """
            CREATE NULL_FILTERED INDEX idx_child_orders_total
            ON child_orders (total)
            """,
        ]
    )

    with shim.batch() as batch:
        batch.insert_or_update("parent_users", ("user_id", "email"), [("u1", "u1@example.com")])
        batch.insert_or_update("child_orders", ("user_id", "order_id", "total"), [("u1", "o1", 100)])

    rows = shim.execute_sql("SELECT user_id, email FROM parent_users WHERE user_id = @uid", {"uid": "u1"})
    assert len(rows) == 1
    assert rows[0]["email"] == "u1@example.com"

    with config.provide_session(transaction=False, staleness=StalenessBound.exact_staleness(500)) as ro_session:
        assert ro_session.is_read_only is True
        assert ro_session.in_transaction is False
        fetched = ro_session.select_one(
            "SELECT order_id, total FROM child_orders WHERE user_id = @uid",
            {"uid": "u1"},
        )
        assert fetched["total"] == 100
        with pytest.raises(NotFoundError):
            ro_session.select_one(
                "SELECT order_id, total FROM child_orders WHERE user_id = @uid",
                {"uid": "missing-user"},
            )
        assert (
            ro_session.select_one_or_none(
                "SELECT order_id, total FROM child_orders WHERE user_id = @uid",
                {"uid": "missing-user"},
            )
            is None
        )
        with pytest.raises(ImproperConfigurationError):
            ro_session.execute("DELETE FROM child_orders WHERE user_id = 'u1'")

    with config.provide_session(transaction=True) as rw_session:
        assert rw_session.is_read_only is False
        assert rw_session.in_transaction is True
        rw_session.execute(
            "INSERT INTO child_orders (user_id, order_id, total) VALUES (@uid, @oid, @total)",
            {"uid": "u1", "oid": "o2", "total": 250},
        )
        stack_out = rw_session.execute_stack(
            StatementStack()
            .push_execute("SELECT user_id, order_id, total FROM child_orders")
            .push_execute("SELECT COUNT(*) AS cnt FROM child_orders")
        )
        row_data = stack_out[0].get_result().get_data()
        assert len(row_data) == 2
        assert {row["order_id"] for row in row_data} == {"o1", "o2"}
        assert stack_out[1].get_result().get_data() == [{"cnt": 2}]

        dd = rw_session.data_dictionary
        tables = dd.get_tables(rw_session)
        assert any(t.get("table_name") == "parent_users" for t in tables)
        interleaved = dd.get_interleaved_tables(rw_session, "parent_users")
        assert len(interleaved) == 1
        assert interleaved[0]["table_name"] == "child_orders"
        assert interleaved[0]["parent_table_name"] == "parent_users"
        assert interleaved[0]["on_delete_action"] == "CASCADE"

        cols = dd.get_columns(rw_session, "child_orders")
        assert any(c.get("column_name") == "total" for c in cols)
        idxs = dd.get_indexes(rw_session, "child_orders")
        assert any(i.get("index_name") == "idx_child_orders_total" for i in idxs)

        export_arrow = rw_session.select_to_arrow(
            "SELECT user_id, order_id, total FROM child_orders ORDER BY order_id ASC"
        )
        backend = config.resolve_storage_backend()
        assert backend is not None
        backend.write_arrow_sync("backups/orders.parquet", export_arrow.data, file_format="parquet")
        assert export_arrow.rows_affected == 2

    pg_cfg = SpannerSyncConfig(
        dsn="spangres://proj/inst/db?endpoint=http://127.0.0.1:9010",
    )
    pg_dd = pg_cfg.provide_driver().data_dictionary
    assert pg_dd.dialect == "spangres"
    pg_sql = get_data_dictionary_loader().get_domain_query_text("spanner", "tables", "by_schema", mode="postgresql")
    assert pg_sql is not None
    assert "information_schema.tables" in pg_sql.lower()
    shim.close()


class _ArrowOptionsSpannerClient(ClosableFakeSpannerClient):
    """External Spanner client port recording partition and staleness options."""

    def __init__(self) -> None:
        super().__init__()
        self.arrow_requests: list[tuple[int, bool, str, int]] = []

    def partitioned_query(
        self,
        sql: str,
        params_json: str | None = None,
        max_partitions: int = 8,
        data_boost_enabled: bool = True,
        staleness_mode: str = "strong",
        staleness_ms: int = 0,
    ) -> dict[str, Any]:
        self.arrow_requests.append((max_partitions, data_boost_enabled, staleness_mode, staleness_ms))
        return super().partitioned_query(
            sql, params_json, max_partitions, data_boost_enabled, staleness_mode, staleness_ms
        )


@pytest.mark.parametrize("config_created", [False, True])
@pytest.mark.parametrize("dialect", ["googlesql", "spangres"])
async def test_spanner_native_driver_stack_results_and_batch_dml(
    mode: Literal["sync", "async"],
    config_created: bool,
    dialect: Literal["googlesql", "spangres"],
) -> None:
    """SQLSpec retains independent native Spanner reads and the raw batch DML contract in sync and async modes."""
    client = _ArrowOptionsSpannerClient()
    cfg = SpannerConfig(
        project_id="test-proj",
        instance_id="test-inst",
        database_id="stack-db" if mode == "sync" else "stack-async-db",
        dialect=dialect,
    )
    core: Any = (
        SyncSpannerDriver(cfg, client=client)
        if mode == "sync"
        else AsyncSpannerDriver(cfg, client=_ClosableFakeAsyncSpannerClient(client))
    )
    if config_created:
        cfg_cls = SpannerSyncConfig if mode == "sync" else SpannerAsyncConfig
        driver: Any = cfg_cls(core.config, connection_instance=core).create_driver()
    else:
        driver = SQLSpecSyncSpannerDriver(core) if mode == "sync" else SQLSpecAsyncSpannerDriver(core)
    select_sql = (
        "SELECT id FROM stack_items WHERE id = $1"
        if dialect == "spangres"
        else "SELECT id FROM stack_items WHERE id = @id"
    )
    args = (1,) if dialect == "spangres" else ()
    kwargs: dict[str, Any] = {} if dialect == "spangres" else {"id": 1}
    kwargs_two: dict[str, Any] = {} if dialect == "spangres" else {"id": 2}
    try:
        await settle(mode, core.update_ddl(["CREATE TABLE stack_items (id INT64 NOT NULL) PRIMARY KEY (id)"]))
        dml_res = await settle(
            mode,
            driver.execute_stack(
                StatementStack()
                .push_execute("INSERT INTO stack_items (id) VALUES (1)")
                .push_execute("INSERT INTO stack_items (id) VALUES (2)")
            ),
        )
        assert [item.rows_affected for item in dml_res] == [1, 1]
        result = await settle(
            mode,
            driver.execute_stack(
                StatementStack()
                .push_execute(select_sql, *args, **kwargs)
                .push_execute("SELECT COUNT(*) AS n FROM stack_items")
            ),
        )
        assert result[0].get_result().get_data() == [{"id": 1}]
        assert result[1].get_result().get_data() == [{"n": 2}]
        single = await settle(
            mode,
            driver.execute_stack(
                StatementStack().push_execute(select_sql, *((2,) if dialect == "spangres" else ()), **kwargs_two)
            ),
        )
        assert single[0].get_result().get_data() == [{"id": 2}]
        bound = StalenessBound.exact_staleness(750)
        arrow = (
            await settle(
                mode,
                driver.execute_stack(
                    StatementStack().push_execute_arrow(
                        select_sql, *args, data_boost=False, max_partitions=2, staleness=bound, **kwargs
                    )
                ),
            )
        )[0]
        assert arrow.is_arrow_result()
        assert arrow.rows_affected == 1
        assert arrow.get_result().data.to_pylist() == [{"id": 1}]
        assert arrow.get_result().statement.operation_type == "SELECT"
        assert client.arrow_requests == [(2, False, bound.mode, bound.effective_value())]
    finally:
        await settle(mode, core.close())


class _StalenessAndThreadTrackingSpannerClient(StoreFakeSpannerClient):
    """External Spanner client port recording staleness bounds and caller thread identities."""

    def __init__(self) -> None:
        super().__init__()
        self.read_staleness: list[tuple[str, int]] = []
        self.call_threads: list[int] = []

    def query(
        self,
        sql: str,
        params_json: str | None = None,
        staleness_mode: str = "strong",
        staleness_ms: int = 0,
    ) -> dict[str, Any]:
        self.call_threads.append(threading.get_ident())
        self.read_staleness.append((staleness_mode, staleness_ms))
        return super().query(
            sql,
            params_json=params_json,
            staleness_mode=staleness_mode,
            staleness_ms=staleness_ms,
        )

    def execute_dml(
        self,
        sql: str,
        params_json: str | None = None,
        request_tag: str | None = None,
        transaction_tag: str | None = None,
    ) -> int:
        self.call_threads.append(threading.get_ident())
        return super().execute_dml(
            sql,
            params_json=params_json,
            request_tag=request_tag,
            transaction_tag=transaction_tag,
        )

    def apply_mutations(
        self,
        mutations_json: str,
        transaction_tag: str | None = None,
        exclude_txn_from_change_streams: bool = False,
        max_commit_delay_ms: int | None = None,
    ) -> dict[str, Any]:
        self.call_threads.append(threading.get_ident())
        return super().apply_mutations(
            mutations_json,
            transaction_tag=transaction_tag,
            exclude_txn_from_change_streams=exclude_txn_from_change_streams,
            max_commit_delay_ms=max_commit_delay_ms,
        )

    def update_ddl(self, statements: Sequence[str]) -> str:
        self.call_threads.append(threading.get_ident())
        return super().update_ddl(statements)


async def test_spanner_sync_and_async_select_value_routes_through_active_snapshot(
    mode: Literal["sync", "async"],
) -> None:
    """ReadOnly snapshot sessions route select_value through _active_snapshot with the bound StalenessBound."""
    raw_client = _StalenessAndThreadTrackingSpannerClient()
    sp_cfg = SpannerConfig(project_id="test-proj", instance_id="test-inst", database_id=f"snap-val-{mode}")
    core: Any = (
        AsyncSpannerDriver(sp_cfg, client=_ClosableFakeAsyncSpannerClient(raw_client))
        if mode == "async"
        else SyncSpannerDriver(sp_cfg, client=raw_client)
    )
    cfg: Any = (SpannerAsyncConfig if mode == "async" else SpannerSyncConfig)(core.config, connection_instance=core)
    bound = StalenessBound.exact_staleness(425)
    total = 27 if mode == "async" else 19
    try:
        await settle(
            mode,
            core.update_ddl(["CREATE TABLE counters (id STRING(32) NOT NULL, total INT64 NOT NULL) PRIMARY KEY (id)"]),
        )
        await settle(
            mode, core.execute("INSERT INTO counters (id, total) VALUES (@id, @total)", {"id": "c1", "total": total})
        )
        raw_client.read_staleness.clear()
        async with enter_context(mode, cfg.provide_session(transaction=False, staleness=bound)) as ro:
            assert await settle(
                mode, ro.select_value("SELECT total FROM counters WHERE id = @id", {"id": "c1"}, value_type=str)
            ) == str(total)
        assert raw_client.read_staleness == [(bound.mode, bound.effective_value())]
    finally:
        await settle(mode, core.close())


@pytest.mark.parametrize(
    ("config_cls", "dialect"),
    [
        (SpannerAsyncConfig, "googlesql"),
        (SpangresAsyncConfig, "spangres"),
    ],
)
async def test_spanner_async_config_native_execution_without_thread_pool(
    monkeypatch: pytest.MonkeyPatch,
    config_cls: type[SpannerAsyncConfig],
    dialect: Literal["googlesql", "spangres"],
) -> None:
    """SpannerAsyncConfig and SpangresAsyncConfig execute directly on AsyncSpannerDriver with zero thread offloading."""
    tracking_client = _StalenessAndThreadTrackingSpannerClient()
    async_core = AsyncSpannerDriver(
        SpannerConfig(
            project_id="test-proj",
            instance_id="test-inst",
            database_id="native-async-db",
            dialect=dialect,
        ),
        client=_ClosableFakeAsyncSpannerClient(tracking_client),
    )
    config = config_cls(
        project_id="test-proj",
        instance_id="test-inst",
        database_id="native-async-db",
        connection_instance=async_core,
        share_pool=False,
    )
    loop_tid = threading.get_ident()

    async def _forbidden_to_thread(*_args: Any, **_kwargs: Any) -> Any:
        msg = "asyncio.to_thread must not be used for native AsyncSpannerDriver execution"
        raise AssertionError(msg)

    monkeypatch.setattr(asyncio, "to_thread", _forbidden_to_thread)
    try:
        assert config._resolve_core_driver() is async_core
        await async_core.update_ddl(
            ["CREATE TABLE items (id STRING(64) NOT NULL, qty INT64 NOT NULL) PRIMARY KEY (id)"]
        )

        insert_sql = (
            "INSERT INTO items (id, qty) VALUES ($1, $2)"
            if dialect == "spangres"
            else "INSERT INTO items (id, qty) VALUES (@id, @qty)"
        )
        select_sql = (
            "SELECT qty FROM items WHERE id = $1" if dialect == "spangres" else "SELECT qty FROM items WHERE id = @id"
        )
        insert_params: Any = ("a", 10) if dialect == "spangres" else {"id": "a", "qty": 10}
        batch_params: Any = ("b", 20) if dialect == "spangres" else {"id": "b", "qty": 20}
        select_params: Any = ("b",) if dialect == "spangres" else {"id": "b"}

        tracking_client.call_threads.clear()
        async with config.provide_session(transaction=True) as tx_driver:
            await tx_driver.execute(insert_sql, insert_params)
            counts = await tx_driver.execute_batch_dml([(insert_sql, batch_params)])
            assert counts == [1]

        bound = StalenessBound.exact_staleness(250)
        async with config.provide_session(transaction=False, read_only=True, staleness=bound) as ro_driver:
            qty = await ro_driver.select_value(select_sql, select_params, value_type=int)
            assert qty == 20

        if dialect == "googlesql":
            kv_store = SpannerLitestarStore(config)
            await kv_store.create_table()
            await kv_store.set("sess-1", b"val-1", expires_in=timedelta(seconds=60))
            assert await kv_store.get("sess-1") == b"val-1"

        assert tracking_client.call_threads
        assert set(tracking_client.call_threads) == {loop_tid}
    finally:
        await async_core.close()


@pytest.mark.parametrize("config_cls", [SpannerAsyncConfig, SpangresAsyncConfig])
@pytest.mark.parametrize("sync_kind", ["sync_driver", "spanner_connection"])
async def test_spanner_async_rejects_sync_drivers(
    config_cls: type[SpannerAsyncConfig],
    sync_kind: Literal["sync_driver", "spanner_connection"],
) -> None:
    """Injecting SyncSpannerDriver or SpannerConnection into async configs or driver fails explicitly."""
    sync_core = SyncSpannerDriver(
        SpannerConfig(project_id="test-proj", instance_id="test-inst", database_id="reject-sync-db"),
        client=ClosableFakeSpannerClient(),
    )
    injected: Any = sync_core if sync_kind == "sync_driver" else SpannerConnection(sync_core)
    cfg = config_cls(
        project_id="test-proj",
        instance_id="test-inst",
        database_id="reject-sync-db",
        connection_instance=injected,
        share_pool=False,
    )
    try:
        with pytest.raises(ImproperConfigurationError, match="AsyncSpannerDriver"):
            cfg._resolve_core_driver()
        with pytest.raises(ImproperConfigurationError, match="AsyncSpannerDriver"):
            cfg.create_driver()
        with pytest.raises(ImproperConfigurationError, match="AsyncSpannerDriver"):
            async with cfg.provide_connection():
                pass
        with pytest.raises(ImproperConfigurationError, match="AsyncSpannerDriver"):
            async with cfg.provide_session():
                pass
        with pytest.raises(ImproperConfigurationError, match="AsyncSpannerDriver"):
            SpannerAsyncDriver(injected)
    finally:
        sync_core.close()


async def test_spanner_provide_session_rw_transactions_autocommit_and_snapshot_precedence(
    mode: Literal["sync", "async"],
) -> None:
    """provide_session begins/commits/rolls back RW transactions, defaults transaction=False to autocommit, and prioritizes active_snapshot."""
    fake_client = ClosableFakeSpannerClient()
    sp_cfg = SpannerConfig(project_id="test-proj", instance_id="test-inst", database_id=f"tx-lifecycle-{mode}")
    core: Any = (
        AsyncSpannerDriver(sp_cfg, client=_ClosableFakeAsyncSpannerClient(fake_client))
        if mode == "async"
        else SyncSpannerDriver(sp_cfg, client=fake_client)
    )
    cfg: Any = (SpannerAsyncConfig if mode == "async" else SpannerSyncConfig)(
        core.config, connection_instance=core, share_pool=False
    )
    try:
        async with enter_context(mode, cfg.provide_session(transaction=False)) as autocommit:
            assert autocommit.is_read_only is False and autocommit.in_transaction is False
            await settle(
                mode,
                autocommit.execute(
                    "CREATE TABLE ledger (id STRING(64) NOT NULL, amount INT64 NOT NULL) PRIMARY KEY (id)"
                ),
            )
            await settle(
                mode,
                autocommit.execute(
                    "INSERT INTO ledger (id, amount) VALUES (@id, @amount)", {"id": "row-0", "amount": 10}
                ),
            )

        before_tx = len(fake_client.begin_tx_calls)
        async with enter_context(mode, cfg.provide_session(transaction=True)) as rw:
            assert rw.in_transaction is True
            await settle(
                mode, rw.execute("INSERT INTO ledger (id, amount) VALUES (@id, @amount)", {"id": "row-1", "amount": 25})
            )
        assert len(fake_client.begin_tx_calls) == before_tx + 1 and len(fake_client.tx_rollbacks) == 0

        with pytest.raises(RuntimeError, match="abort tx"):
            async with enter_context(mode, cfg.provide_session(transaction=True)) as rw_fail:
                await settle(
                    mode,
                    rw_fail.execute(
                        "INSERT INTO ledger (id, amount) VALUES (@id, @amount)", {"id": "row-bad", "amount": 99}
                    ),
                )
                raise RuntimeError("abort tx")
        assert len(fake_client.tx_rollbacks) == 1

        async with enter_context(mode, cfg.provide_session(transaction=False, read_only=True)) as ro:
            assert ro.is_read_only is True
            rows = await settle(mode, ro.select("SELECT id, amount FROM ledger ORDER BY id"))
            assert [r["id"] for r in rows] == ["row-0", "row-1"]
    finally:
        await settle(mode, cfg.close())


async def test_spanner_farmhash_fingerprint_and_cached_core_close() -> None:
    """farmhash_fingerprint64 re-exports farm_fingerprint64, farm_fingerprint_shard delegates to it, and close() cleans cached cores."""
    assert farmhash_fingerprint64 is farm_fingerprint64
    medium_key = "user-session-identifier-with-forty-bytes"
    long_key = "x" * 96
    assert farm_fingerprint_shard(medium_key, 16) == abs(farm_fingerprint64(medium_key)) % 16
    assert farm_fingerprint_shard(long_key, 32) == abs(farm_fingerprint64(long_key)) % 32

    class _ClosableCoreStub:
        def __init__(self) -> None:
            self.closed_count = 0

        def close(self) -> None:
            self.closed_count += 1

    class _AsyncClosableCoreStub:
        def __init__(self) -> None:
            self.closed_count = 0

        async def close(self) -> None:
            self.closed_count += 1

    sync_stub = _ClosableCoreStub()
    sync_cfg = SpannerSyncConfig(project_id="p", instance_id="i", database_id="d", share_pool=False)
    cast("Any", sync_cfg)._cached_core = sync_stub
    sync_cfg.close()
    assert sync_stub.closed_count == 1
    assert sync_cfg._cached_core is None

    async_stub = _AsyncClosableCoreStub()
    sync_helper_stub = _ClosableCoreStub()
    async_cfg = SpannerAsyncConfig(project_id="p", instance_id="i", database_id="d", share_pool=False)
    cast("Any", async_cfg)._cached_core = async_stub
    cast("Any", async_cfg)._cached_sync_core = sync_helper_stub
    await async_cfg.close()
    assert async_stub.closed_count == 1
    assert sync_helper_stub.closed_count == 1
    assert async_cfg._cached_core is None
    assert async_cfg._cached_sync_core is None


class _RecordingSyncSnapshot:
    """Offline synchronous snapshot handle for ``SpannerSyncConfig.provide_session`` tests."""

    def __init__(self, parent: "_RecordingSpannerSyncNative", staleness: StalenessBound | None) -> None:
        self.parent = parent
        self.staleness = staleness
        self.closed = False

    def query(self, sql: str, parameters: Any = None, **kwargs: Any) -> list[dict[str, Any]]:
        self.parent.calls.append(("snapshot_query", (sql, parameters, self.staleness), dict(kwargs)))
        if self.parent.description_cols:
            return [dict(zip(self.parent.description_cols, row, strict=False)) for row in self.parent.description_rows]
        return list(self.parent.select_rows)

    def close(self) -> None:
        self.closed = True


class _RecordingSpannerSyncNative:
    """Offline synchronous double simulating ``SyncSpannerDriver`` calls."""

    def __init__(self, *, dialect: str = "googlesql") -> None:
        self.project_id = "proj-spanner"
        self.instance_id = "inst-spanner"
        self.database_id = "db-spanner"
        self.dialect = dialect
        self.spanner_dialect = dialect
        self.config = SpannerConfig(
            project_id="proj-spanner",
            instance_id="inst-spanner",
            database_id="db-spanner",
            dialect="spangres" if dialect == "spangres" else "googlesql",
        )
        self.calls: list[tuple[str, Any, dict[str, Any]]] = []
        self.select_rows: list[dict[str, Any]] = []
        self.description_rows: list[Any] = []
        self.description_cols: list[str] = []
        self.closed = False

    def close(self) -> None:
        self.closed = True

    def cursor(self, **kwargs: Any) -> RecordingSyncCursor:
        return RecordingSyncCursor(
            self,
            record_kwargs=kwargs,
            group_call_args=True,
            fallback_column=None,
            select_rowcount=None,
        )

    @contextmanager
    def snapshot(self, staleness: StalenessBound | None = None, *, multi_use: bool = True) -> Any:
        snap = _RecordingSyncSnapshot(self, staleness)
        self.calls.append(("snapshot", (staleness, multi_use), {}))
        try:
            yield snap
        finally:
            snap.close()

    def execute(self, sql: str, parameters: Any = None, **kwargs: Any) -> int:
        self.calls.append(("execute", (sql, parameters), dict(kwargs)))
        return 1

    def execute_many(self, sql: str, param_sets: Any = None, **kwargs: Any) -> int:
        batch = list(param_sets or [])
        self.calls.append(("execute_many", (sql, batch), dict(kwargs)))
        return len(batch)

    def execute_batch_dml(self, statements: Any, **kwargs: Any) -> list[int]:
        items = list(statements)
        self.calls.append(("execute_batch_dml", items, dict(kwargs)))
        return [1 for _ in items]

    def execute_partitioned_dml(self, sql: str, parameters: Any = None, **kwargs: Any) -> int:
        self.calls.append(("execute_partitioned_dml", (sql, parameters), dict(kwargs)))
        return 7

    def execute_script(self, sql: str, parameters: Any = None, **kwargs: Any) -> list[dict[str, Any]]:
        self.calls.append(("execute_script", (sql, parameters), dict(kwargs)))
        return [{"ok": True}]

    def execute_with_description(self, sql: str, parameters: Any = None, **kwargs: Any) -> tuple[list[Any], list[str]]:
        self.calls.append(("execute_with_description", (sql, parameters), dict(kwargs)))
        return self.description_rows, self.description_cols

    def select(self, sql: str, parameters: Any = None, **kwargs: Any) -> list[dict[str, Any]]:
        self.calls.append(("select", (sql, parameters), dict(kwargs)))
        return list(self.select_rows)

    def select_to_arrow(self, sql: str, parameters: Any = None, **kwargs: Any) -> ArrowCursor:
        self.calls.append(("select_to_arrow", (sql, parameters), dict(kwargs)))
        return ArrowCursor.from_rows([{"id": 1, "name": "alpha"}], threshold_rows=1)

    def load_from_arrow(self, table: str, source: Any, **kwargs: Any) -> int:
        self.calls.append(("load_from_arrow", (table, source), dict(kwargs)))
        return int(getattr(source, "num_rows", 2))

    def run_in_transaction(self, fn: Any, **kwargs: Any) -> Any:
        self.calls.append(("run_in_transaction", fn, dict(kwargs)))
        return fn(self)

    def apply_mutations(self, mutations: Any, **kwargs: Any) -> dict[str, Any]:
        items = list(mutations)
        self.calls.append(("apply_mutations", items, dict(kwargs)))
        return {"commit_timestamp": "2026-11-16T00:00:00Z"}

    def batch_write(self, mutation_groups: Any, **kwargs: Any) -> list[dict[str, Any]]:
        groups = list(mutation_groups)
        self.calls.append(("batch_write", groups, dict(kwargs)))
        return [{"status": "OK"} for _ in groups]

    def update_ddl(self, statements: Any, **kwargs: Any) -> str:
        stmts = [statements] if isinstance(statements, str) else list(statements)
        self.calls.append(("update_ddl", stmts, dict(kwargs)))
        return "operations/ddl-1"

    def begin(self) -> None:
        self.calls.append(("begin", None, {}))

    def commit(self) -> None:
        self.calls.append(("commit", None, {}))

    def rollback(self) -> None:
        self.calls.append(("rollback", None, {}))


class _RecordingAsyncSnapshot:
    """Offline asynchronous snapshot handle for ``SpannerAsyncConfig.provide_session`` tests."""

    def __init__(self, parent: "_RecordingSpannerAsyncNative", staleness: StalenessBound | None) -> None:
        self.parent = parent
        self.staleness = staleness
        self.closed = False

    async def query(self, sql: str, parameters: Any = None, **kwargs: Any) -> list[dict[str, Any]]:
        self.parent.calls.append(("snapshot_query", (sql, parameters, self.staleness), dict(kwargs)))
        if self.parent.description_cols:
            return [dict(zip(self.parent.description_cols, row, strict=False)) for row in self.parent.description_rows]
        return list(self.parent.select_rows)

    async def close(self) -> None:
        self.closed = True


class _RecordingSpannerAsyncNative:
    """Offline asynchronous double delegating to ``_RecordingSpannerSyncNative``."""

    def __init__(self, *, dialect: str = "googlesql") -> None:
        sync = _RecordingSpannerSyncNative(dialect=dialect)
        sync.project_id, sync.instance_id, sync.database_id = "proj-async", "inst-async", "db-async"
        sync.config = SpannerConfig(
            project_id="proj-async",
            instance_id="inst-async",
            database_id="db-async",
            dialect="spangres" if dialect == "spangres" else "googlesql",
        )
        self._sync = sync

    def __getattr__(self, name: str) -> Any:
        return getattr(self._sync, name)

    def __setattr__(self, name: str, value: Any) -> None:
        if name == "_sync":
            super().__setattr__(name, value)
        else:
            setattr(self._sync, name, value)

    async def close(self) -> None:
        self._sync.closed = True

    def cursor(self, **kwargs: Any) -> RecordingAsyncCursor:
        return RecordingAsyncCursor(
            self, record_kwargs=kwargs, group_call_args=True, fallback_column=None, select_rowcount=None
        )

    @asynccontextmanager
    async def snapshot(
        self, staleness: StalenessBound | None = None, *, multi_use: bool = True
    ) -> AsyncIterator[_RecordingAsyncSnapshot]:
        snap = _RecordingAsyncSnapshot(self, staleness)
        self._sync.calls.append(("snapshot", (staleness, multi_use), {}))
        try:
            yield snap
        finally:
            await snap.close()

    async def execute(self, sql: str, parameters: Any = None, **kwargs: Any) -> int:
        return self._sync.execute(sql, parameters, **kwargs)

    async def execute_batch_dml(self, statements: Any, **kwargs: Any) -> list[int]:
        return self._sync.execute_batch_dml(statements, **kwargs)

    async def execute_partitioned_dml(self, sql: str, parameters: Any = None, **kwargs: Any) -> int:
        self._sync.calls.append(("execute_partitioned_dml", (sql, parameters), dict(kwargs)))
        return 4

    async def execute_with_description(
        self, sql: str, parameters: Any = None, **kwargs: Any
    ) -> tuple[list[Any], list[str]]:
        return self._sync.execute_with_description(sql, parameters, **kwargs)

    async def select(self, sql: str, parameters: Any = None, **kwargs: Any) -> list[dict[str, Any]]:
        return self._sync.select(sql, parameters, **kwargs)

    async def select_to_arrow(self, sql: str, parameters: Any = None, **kwargs: Any) -> ArrowCursor:
        self._sync.calls.append(("select_to_arrow", (sql, parameters), dict(kwargs)))
        return ArrowCursor.from_rows([{"id": 2, "name": "beta"}], threshold_rows=1)

    async def load_from_arrow(self, table: str, source: Any, **kwargs: Any) -> int:
        self._sync.calls.append(("load_from_arrow", (table, source), dict(kwargs)))
        return int(getattr(source, "num_rows", 2))

    async def batch_write(self, mutation_groups: Any, **kwargs: Any) -> list[dict[str, Any]]:
        return self._sync.batch_write(mutation_groups, **kwargs)

    async def update_ddl(self, statements: Any, **kwargs: Any) -> str:
        stmts = [statements] if isinstance(statements, str) else list(statements)
        self._sync.calls.append(("update_ddl", stmts, dict(kwargs)))
        return "operations/ddl-async"

    async def begin(self) -> None:
        self._sync.begin()

    async def commit(self) -> None:
        self._sync.commit()

    async def rollback(self) -> None:
        self._sync.rollback()


def test_spanner_and_spangres_config_and_store_resolution() -> None:
    """Verify GoogleSQL and Spangres SQLSpec dialect wiring, adapter resolution, and shim unwrapping."""
    native = _RecordingSpannerSyncNative(dialect="googlesql")
    shim = SpannerConnection(cast("Any", native))
    assert shim.project_id == "proj-spanner"
    assert shim.database_path == "projects/proj-spanner/instances/inst-spanner/databases/db-spanner"

    sync_cfg = SpannerSyncConfig(
        project_id="proj-spanner",
        instance_id="inst-spanner",
        database_id="db-spanner",
        connection_instance=shim,
    )
    async_cfg = SpannerAsyncConfig(
        project_id="proj-async",
        instance_id="inst-async",
        database_id="db-async",
        connection_instance=_RecordingSpannerAsyncNative(dialect="googlesql"),
    )
    pg_sync_cfg = SpangresSyncConfig(
        project_id="proj-spanner",
        instance_id="inst-spanner",
        database_id="db-spanner",
        connection_instance=_RecordingSpannerSyncNative(dialect="spangres"),
    )
    pg_async_cfg = SpangresAsyncConfig(
        project_id="proj-async",
        instance_id="inst-async",
        database_id="db-async",
        connection_instance=_RecordingSpannerAsyncNative(dialect="spangres"),
    )
    pg_via_flag = SpannerSyncConfig(
        project_id="proj-spanner",
        instance_id="inst-spanner",
        database_id="db-spanner",
        dialect="postgresql",
    )

    assert sync_cfg.adapter_name == "vertebra_spanner"
    assert sync_cfg.dialect == "spanner"
    assert sync_cfg.spanner_dialect == "googlesql"
    assert sync_cfg._resolve_core_driver() is native
    assert async_cfg.dialect == "spanner"
    assert async_cfg.spanner_dialect == "googlesql"
    assert pg_sync_cfg.dialect == "spangres"
    assert pg_sync_cfg.spanner_dialect == "spangres"
    assert pg_async_cfg.dialect == "spangres"
    assert pg_via_flag.dialect == "spangres"
    assert pg_via_flag.spanner_dialect == "spangres"

    assert resolve_adapter_name(pg_sync_cfg) == "vertebra_spanner"


@pytest.mark.parametrize(
    "factory",
    [
        lambda: SpannerSyncConfig(project_id="p", instance_id="i", database_id="d", tenant_predicate="tenant_id = @t"),
        lambda: SpannerAsyncConfig(project_id="p", instance_id="i", database_id="d", tenant_id="t-1"),
        lambda: SpannerSyncConfig(
            project_id="p",
            instance_id="i",
            database_id="d",
            driver_features={"tenant_predicate": "tenant_id = @t"},
        ),
        lambda: SpannerSyncDriver(_RecordingSpannerSyncNative(), tenant_id="t-2"),
        lambda: SpannerAsyncDriver(_RecordingSpannerAsyncNative(), tenant_predicate="tenant_id = @t"),
    ],
)
def test_spanner_rejects_tenant_enforcement(factory: Any) -> None:
    """Confirm unsupported tenant session enforcement fails loudly with ``NotSupportedError``."""
    with pytest.raises(NotSupportedError, match="Tenant session enforcement"):
        factory()


def test_spanner_encode_parameters_googlesql_and_spangres() -> None:
    """Verify typed parameter encoding and Spangres ``$N`` to ``pN`` normalization."""
    ts = datetime(2026, 11, 16, 1, 2, 3, tzinfo=UTC)
    google_encoded = encode_spanner_parameters(
        {
            "@id": 42,
            "raw": b"payload",
            "meta": {"a": 1},
            "event_doc": {"type": "click", "value": 99},
            "empty_json": TypedParameter([], list, semantic_name="JSON"),
            "ts": ts,
            "wrapped": TypedParameter("ok", str, semantic_name="STRING"),
            "nums": TypedParameter([1, 2], list, semantic_name="ARRAY<INT64>"),
        },
        dialect="googlesql",
    )
    assert google_encoded["id"] == 42
    assert google_encoded["raw"] == {"type": "BYTES", "value": "cGF5bG9hZA=="}
    assert google_encoded["meta"] == {"type": "JSON", "value": '{"a":1}'}
    assert google_encoded["event_doc"] == {"type": "JSON", "value": '{"type":"click","value":99}'}
    assert google_encoded["empty_json"] == {"type": "JSON", "value": "[]"}
    assert google_encoded["ts"] == {"type": "TIMESTAMP", "value": "2026-11-16T01:02:03Z"}
    assert google_encoded["wrapped"] == {"type": "STRING", "value": "ok"}
    assert google_encoded["nums"] == {"type": "ARRAY", "array_type": "INT64", "value": [1, 2]}

    spangres_pos = encode_spanner_parameters([10, "hello"], dialect="spangres")
    assert spangres_pos == {"p1": 10, "p2": "hello"}

    spangres_named = encode_spanner_parameters({"$1": 99, "$2": "world"}, dialect="spangres")
    assert spangres_named == {"p1": 99, "p2": "world"}


async def test_spanner_provide_session_snapshot_read_only_and_rw_transaction(mode: Literal["sync", "async"]) -> None:
    """Verify ReadOnly snapshot guardrails, ReadWrite primitives, Arrow ops, and savepoint rejection."""
    is_async = mode == "async"
    native: Any = (
        _RecordingSpannerAsyncNative(dialect="googlesql")
        if is_async
        else _RecordingSpannerSyncNative(dialect="googlesql")
    )
    native.description_cols = ["id", "name"]
    native.description_rows = [(2, "bob")] if is_async else [(1, "alice")]
    staleness = StalenessBound.exact_staleness(5000)
    cfg_cls: type[Any] = SpannerAsyncConfig if is_async else SpannerSyncConfig
    cfg = cfg_cls(
        project_id="proj-spanner", instance_id="inst-spanner", database_id="db-spanner", connection_instance=native
    )

    async with enter_context(mode, cfg.provide_session(transaction=False, read_only=True, staleness=staleness)) as ro:
        assert ro.is_read_only is True and ro.in_transaction is False and ro.staleness is staleness
        selected = await settle(mode, ro.select("SELECT id, name FROM users WHERE id = @id", {"id": 1}))
        assert selected == ([{"id": 2, "name": "bob"}] if is_async else [{"id": 1, "name": "alice"}])
        for forbidden in (
            lambda: ro.execute("DELETE FROM users WHERE id = @id", {"id": 1}),
            lambda: ro.execute_partitioned_dml("DELETE FROM users WHERE TRUE"),
            lambda: ro.execute_batch_dml([("DELETE FROM users WHERE id = @id", {"id": 1})]),
            lambda: ro.batch_write([MutationGroup((Mutation("insert", "users", ("id",), ((1,),)),))]),
            lambda: ro.update_ddl("CREATE TABLE t (id INT64) PRIMARY KEY (id)"),
            lambda: ro.load_from_arrow("users", pa.table({"id": [1]})),
            ro.begin,
        ):
            with pytest.raises(ImproperConfigurationError, match="read-only Spanner snapshot"):
                await settle(mode, forbidden())
        arrow_res = await settle(
            mode, ro.select_to_arrow("SELECT id, name FROM users", data_boost=True, max_partitions=6)
        )
        assert isinstance(arrow_res, ArrowResult) and arrow_res.rows_affected == 1

    async with enter_context(mode, cfg.provide_session(transaction=True)) as rw:
        assert rw.is_read_only is False and rw.in_transaction is True
        pdml_count = await settle(
            mode,
            rw.execute_partitioned_dml(
                "DELETE FROM users WHERE active = @active", {"active": False}, exclude_txn_from_change_streams=True
            ),
        )
        assert pdml_count == (4 if is_async else 7)
        batch_counts = await settle(
            mode,
            rw.execute_batch_dml(
                [("INSERT INTO users (id) VALUES (@id)", {"id": 1})], request_tag="req-1", transaction_tag="tx-1"
            ),
        )
        assert batch_counts == [1]
        bw_res = await settle(
            mode,
            rw.batch_write(
                [MutationGroup((Mutation("insert", "users", ("id",), ((2,),)),))], exclude_txn_from_change_streams=True
            ),
        )
        assert bw_res == [{"status": "OK"}]
        bw_call = [c for c in native.calls if c[0] == "batch_write"][-1]
        assert "max_commit_delay_ms" not in bw_call[2] and bw_call[2] == {"exclude_txn_from_change_streams": True}
        assert await settle(mode, rw.update_ddl("ALTER TABLE users ADD COLUMN bio STRING(MAX)")) == (
            "operations/ddl-async" if is_async else "operations/ddl-1"
        )
        job = await settle(mode, rw.load_from_arrow("users", pa.table({"id": [10, 20]}), overwrite=True))
        assert job.telemetry.get("rows_processed") == 2
        assert [c for c in native.calls if c[0] == "load_from_arrow"][-1][2]["upsert"] is False
        with pytest.raises(NotSupportedError, match="savepoints"):
            await settle(mode, rw.create_savepoint("sp_1"))

    arrow_call = [c for c in native.calls if c[0] == "select_to_arrow"][-1]
    assert arrow_call[2]["data_boost_enabled"] is True and arrow_call[2]["max_partitions"] == 6


def test_spanner_statement_stack_batch_dml_and_arrow_bridge() -> None:
    """Verify pure DML ``StatementStack`` coalescing vs mixed fallback plus Arrow bridge semantics."""
    native = _RecordingSpannerSyncNative(dialect="googlesql")
    native.description_cols = ["cnt"]
    native.description_rows = [(2,)]
    drv = SpannerSyncDriver(native, read_only=False, in_transaction=True)

    dml_stack = (
        StatementStack()
        .push_execute("INSERT INTO events (id) VALUES (@id)", {"id": 1})
        .push_execute("INSERT INTO events (id) VALUES (@id)", {"id": 2})
    )
    results = drv.execute_stack(dml_stack)
    assert len(results) == 2
    for item in results:
        assert isinstance(item, StackResult)
        assert item.rows_affected == 1
    assert any(call[0] == "execute_batch_dml" and len(call[1]) == 2 for call in native.calls)

    native.calls.clear()
    mixed_stack = (
        StatementStack()
        .push_execute("SELECT COUNT(*) AS cnt FROM events")
        .push_execute("DELETE FROM events WHERE id = @id", {"id": 99})
    )
    mixed_results = drv.execute_stack(mixed_stack)
    assert len(mixed_results) == 2
    assert not any(call[0] == "execute_batch_dml" for call in native.calls)

    staleness = StalenessBound.exact_staleness(2500)
    arrow_res = drv.select_to_arrow(
        "SELECT id, name FROM users",
        data_boost=True,
        max_partitions=8,
        staleness=staleness,
    )
    assert isinstance(arrow_res, ArrowResult)
    assert arrow_res.rows_affected == 1
    arrow_call = [c for c in native.calls if c[0] == "select_to_arrow"][-1]
    assert arrow_call[2] == {
        "data_boost_enabled": True,
        "max_partitions": 8,
        "staleness": staleness,
    }

    tbl = pa.table({"id": [1, 2, 3]})
    job = drv.load_from_arrow("events", tbl, overwrite=False)
    assert job.status == "completed"
    assert job.telemetry.get("rows_processed") == 3
    load_call = [c for c in native.calls if c[0] == "load_from_arrow"][-1]
    assert load_call[2]["upsert"] is True


def test_spanner_data_dictionary_capabilities() -> None:
    """Verify GoogleSQL and Spangres data dictionary metadata capability profiles and column queries."""
    google_native = _RecordingSpannerSyncNative(dialect="googlesql")
    google_native.description_cols = ["table_name", "column_name", "data_type", "is_nullable", "column_default"]
    google_native.description_rows = [("users", "id", "INT64", "NO", None)]
    spangres_native = _RecordingSpannerSyncNative(dialect="spangres")
    spangres_native.description_cols = ["table_name", "column_name", "data_type", "is_nullable", "column_default"]
    spangres_native.description_rows = [("users", "id", "bigint", "NO", None)]

    google_sync_drv = SpannerSyncDriver(google_native)
    spangres_sync_drv = SpannerSyncDriver(spangres_native)
    google_async_drv = SpannerAsyncDriver(_RecordingSpannerAsyncNative(dialect="googlesql"))

    sync_dd = SpannerSyncDataDictionary()
    spangres_dd = SpannerSyncDataDictionary(dialect="spangres")
    async_dd = SpannerAsyncDataDictionary()

    assert sync_dd.get_version(google_sync_drv) is None
    cap_google = sync_dd.get_metadata_capabilities(google_sync_drv)
    cap_spangres = spangres_dd.get_metadata_capabilities(spangres_sync_drv)
    cap_async = asyncio.run(async_dd.get_metadata_capabilities(google_async_drv))

    assert isinstance(cap_google, MetadataCapabilityProfile)
    assert isinstance(cap_spangres, MetadataCapabilityProfile)
    assert isinstance(cap_async, MetadataCapabilityProfile)
    assert cap_google.dialect == "spanner"
    assert cap_spangres.dialect == "spangres"
    assert cap_google.get("columns") is not None
    assert cap_google.get("change_streams") is not None
    assert cap_google.get("property_graphs") is not None
    assert cap_spangres.get("columns") is not None

    google_cols = sync_dd.get_columns(google_sync_drv, table="users")
    spangres_cols = spangres_dd.get_columns(spangres_sync_drv, table="users")
    assert len(google_cols) == 1 and google_cols[0].get("column_name") == "id"
    assert len(spangres_cols) == 1 and spangres_cols[0].get("column_name") == "id"
    assert any("INFORMATION_SCHEMA.COLUMNS" in c[1][0].upper() for c in google_native.calls)
    assert any("INFORMATION_SCHEMA.COLUMNS" in c[1][0].upper() for c in spangres_native.calls)


async def test_spanner_sessions_distinct_drivers_closed_and_stale_reads(mode: Literal["sync", "async"]) -> None:
    """Verify concurrent/repeated ``provide_session`` returns distinct drivers, marks closed, and preserves stale reads."""
    native: Any = _RecordingSpannerAsyncNative() if mode == "async" else _RecordingSpannerSyncNative()
    cfg_cls: type[Any] = SpannerAsyncConfig if mode == "async" else SpannerSyncConfig
    cfg = cfg_cls(
        project_id="proj-spanner",
        instance_id="inst-spanner",
        database_id="db-spanner",
        connection_instance=native,
        reset_session_on_release=True,
    )
    async with enter_context(mode, cfg.provide_session()) as d1, enter_context(mode, cfg.provide_session()) as d2:
        assert d1 is not d2
        assert cast("object", d1.connection) is native and cast("object", d2.connection) is native
    assert not d1.connection and not d2.connection
    assert repr(d1.connection) == "<ClosedConnection>" and repr(d2.connection) == "<ClosedConnection>"

    async with enter_context(mode, cfg.provide_connection("ignored-arg", custom_flag=True)) as conn:
        assert conn is native

    staleness = StalenessBound.exact_staleness(2500)
    async with enter_context(
        mode, cfg.provide_session(transaction=False, read_only=True, staleness=staleness)
    ) as ro_drv:
        assert ro_drv.is_read_only is True and ro_drv.in_transaction is False and ro_drv.staleness is staleness
    assert not any(call[0] == "begin" for call in native.calls)

    with pytest.raises(RuntimeError, match="boom"):
        async with enter_context(mode, cfg.provide_session(transaction=True)) as tx_drv:
            assert tx_drv.in_transaction is True
            raise RuntimeError("boom")
    assert tx_drv.in_transaction is False
    assert any(call[0] == "rollback" for call in native.calls)


@pytest.mark.parametrize(
    ("replica_spec", "expected_project", "expected_instance", "expected_database"),
    [
        ("spanner://ro-proj/ro-inst/ro-db", "ro-proj", "ro-inst", "ro-db"),
        ("db-ro", "primary-proj", "primary-inst", "db-ro"),
        (
            {"database_id": "db-dict", "staleness": StalenessBound.exact_staleness(1500)},
            "primary-proj",
            "primary-inst",
            "db-dict",
        ),
    ],
)
def test_spanner_replicas_routing_and_validation(
    mode: Literal["sync", "async"],
    replica_spec: str | dict[str, Any],
    expected_project: str,
    expected_instance: str,
    expected_database: str,
) -> None:
    """Verify ``replicas=`` configures derived Spanner and Spangres replica pools and rejects ``replicas=True``."""
    cfg_cls: type[Any] = SpannerAsyncConfig if mode == "async" else SpannerSyncConfig
    pg_cls: type[Any] = SpangresAsyncConfig if mode == "async" else SpangresSyncConfig
    primary = cfg_cls(
        project_id="primary-proj", instance_id="primary-inst", database_id="db-primary", replicas=[replica_spec]
    )
    assert "default" in primary.replica_groups
    replica_cfg = primary.replica_groups["default"].specs[0].config
    assert isinstance(replica_cfg, cfg_cls) and replica_cfg.is_replica is True
    resolved = replica_cfg.resolve_spanner_config()
    assert (resolved.project_id, resolved.instance_id, resolved.database_id) == (
        expected_project,
        expected_instance,
        expected_database,
    )

    pg_replica = (
        pg_cls(project_id="primary-proj", instance_id="primary-inst", database_id="db-primary", replicas=[replica_spec])
        .replica_groups["default"]
        .specs[0]
        .config
    )
    assert isinstance(pg_replica, pg_cls) and pg_replica.dialect == "spangres"

    with pytest.raises((ImproperConfigurationError, SQLSpecImproperConfigurationError)):
        cfg_cls(project_id="primary-proj", instance_id="primary-inst", database_id="db-primary", replicas=True)


async def test_spanner_select_to_storage_streaming(tmp_path: Path, mode: Literal["sync", "async"]) -> None:
    """Verify ``select_to_storage`` streams rows through ``_select_for_storage`` and ``_write_storage_result``."""
    native: Any = _RecordingSpannerAsyncNative() if mode == "async" else _RecordingSpannerSyncNative()
    native.description_cols = ["id", "name"]
    native.description_rows = [(1, "alpha"), (2, "beta")]
    cfg_cls: type[Any] = SpannerAsyncConfig if mode == "async" else SpannerSyncConfig
    cfg = cfg_cls(
        project_id="proj-spanner", instance_id="inst-spanner", database_id="db-spanner", connection_instance=native
    )
    out = tmp_path / f"{mode}-export.parquet"
    async with enter_context(mode, cfg.provide_session()) as drv:
        job = await settle(mode, drv.select_to_storage("SELECT id, name FROM users", out, format_hint="parquet"))
    assert job.status == "completed" and out.exists() and job.telemetry.get("rows_processed") == 2


type _SpannerProjection = tuple[list[tuple[int]], tuple[str]]


class _CountingSpannerConnection:
    """Minimal Spanner connection double issuing counting sync or async cursors."""

    execute_with_description: Callable[[str, tuple[int]], _SpannerProjection | Awaitable[_SpannerProjection]]

    def __init__(
        self,
        *,
        asynchronous: bool = False,
        rows: list[tuple[Any, ...]] | None = None,
        description: tuple[tuple[Any, ...], ...] | None = None,
        rowcount: int = 0,
        error: BaseException | None = None,
    ) -> None:
        self.config = SpannerConfig(project_id="p", instance_id="i", database_id="d")
        self.dialect = "googlesql"
        self.spanner_dialect = "googlesql"
        self._asynchronous = asynchronous
        self._rows = rows
        self._description = description
        self._rowcount = rowcount
        self._error = error
        self.cursor_kwargs: list[dict[str, Any]] = []
        self.cursors: list[CountingSyncCursor] = []

    def cursor(self, **kwargs: Any) -> Any:
        self.cursor_kwargs.append(dict(kwargs))
        sync_cursor = CountingSyncCursor(
            rows=self._rows,
            description=self._description,
            rowcount=self._rowcount,
            error=self._error,
        )
        self.cursors.append(sync_cursor)
        return CountingAsyncCursor(sync_cursor) if self._asynchronous else sync_cursor


@pytest.mark.parametrize("dml_method", ["execute", "execute_dml"])
async def test_spanner_cached_bound_calls_respect_session(mode: Literal["sync", "async"], dml_method: str) -> None:
    """Cached reads and writes recheck session tags and read-only protection for each call."""
    connection = _CountingSpannerConnection(
        asynchronous=mode == "async",
        rows=[(1,)],
        description=(("a", None, None, None, None, None, None),),
    )
    calls: list[tuple[str, Any]] = []

    def fetch(sql: str, params: tuple[int]) -> _SpannerProjection:
        calls.append(("fetch", params))
        return [(2,)], ("a",)

    def dml(sql: str, params: Any) -> int | tuple[int, int]:
        calls.append(("dml", params))
        return 3 if dml_method == "execute" else (3, 99)

    async def async_fetch(sql: str, params: tuple[int]) -> _SpannerProjection:
        return fetch(sql, params)

    async def async_dml(sql: str, params: Any) -> int | tuple[int, int]:
        return dml(sql, params)

    connection.execute_with_description = fetch if mode == "sync" else async_fetch
    setattr(connection, dml_method, dml if mode == "sync" else async_dml)
    connection.spanner_dialect = "spangres"
    driver = SpannerSyncDriver(connection) if mode == "sync" else SpannerAsyncDriver(connection)
    read = "SELECT a FROM items WHERE id = $1"
    update = "UPDATE items SET a = 1 WHERE id = $1"
    await settle(mode, driver.execute(read, (1,)))
    await settle(mode, driver.execute(update, (1,)))
    connection.cursor_kwargs.clear()
    calls.clear()
    rows = await settle(mode, driver.execute(read, (2,)))
    assert rows.all() == [{"a": 2}]
    changed = await settle(mode, driver.execute(update, (3,)))
    assert changed.rows_affected == 3
    assert changed.last_inserted_id is None
    assert calls == [("fetch", (2,)), ("dml", (3,))]
    assert connection.cursor_kwargs == []
    driver.driver_features["transaction_tag"] = "tag"
    await settle(mode, driver.execute(read, (4,)))
    assert connection.cursor_kwargs == [{"transaction_tag": "tag"}]
    driver.driver_features.clear()
    driver._read_only = True
    with pytest.raises(ImproperConfigurationError, match="read-only"):
        await settle(mode, driver.execute(update, (5,)))
    assert len(calls) == 2


async def test_spanner_native_cursor_cache_hit_and_rows(mode: Literal["sync", "async"]) -> None:
    """Second identical select performs exactly one native execute and one fetchall."""
    conn = _CountingSpannerConnection(
        asynchronous=(mode == "async"),
        rows=[(1,)],
        description=(("a", None, None, None, None, None, None),),
    )
    driver: Any = SpannerAsyncDriver(conn) if mode == "async" else SpannerSyncDriver(conn)
    assert await settle(mode, driver.select("SELECT 1 AS a")) == [{"a": 1}]
    assert await settle(mode, driver.select("SELECT 1 AS a")) == [{"a": 1}]
    assert len(conn.cursors) == 2
    second_cursor = conn.cursors[1]
    assert len(second_cursor.execute_calls) == 1
    assert second_cursor.fetchall_calls == 1 and second_cursor.close_calls == 1


async def test_spanner_native_cursor_dml_returning_and_execute_many(mode: Literal["sync", "async"]) -> None:
    """Verify UPDATE rowcount, INSERT ... THEN RETURN rows, and execute_many batching."""
    driver_cls: type[Any] = SpannerAsyncDriver if mode == "async" else SpannerSyncDriver
    dml_conn = _CountingSpannerConnection(asynchronous=(mode == "async"), rowcount=4)
    ret_conn = _CountingSpannerConnection(
        asynchronous=(mode == "async"),
        rows=[(42,)],
        description=(("id", None, None, None, None, None, None),),
    )
    many_conn = _CountingSpannerConnection(asynchronous=(mode == "async"))

    dml_res = await settle(
        mode, driver_cls(dml_conn).execute("UPDATE users SET active = @a WHERE id = @id", {"a": True, "id": 1})
    )
    ret_rows = await settle(
        mode, driver_cls(ret_conn).select("INSERT INTO users (id) VALUES (@id) THEN RETURN id", {"id": 42})
    )
    many_res = await settle(
        mode,
        driver_cls(many_conn).execute_many("INSERT INTO users (id) VALUES (@id)", [{"id": 1}, {"id": 2}, {"id": 3}]),
    )
    assert dml_res.rows_affected == 4 and ret_rows == [{"id": 42}] and many_res.rows_affected == 3
    assert len(many_conn.cursors[0].executemany_calls) == 1
    batch_sql, batch_params = many_conn.cursors[0].executemany_calls[0]
    assert "INSERT INTO users" in batch_sql
    assert [decode_json(item) for item in batch_params] == [{"id": 1}, {"id": 2}, {"id": 3}]


@pytest.mark.parametrize("dialect", ["spanner", "spangres"])
def test_spanner_compile_statement_typed_parameter_and_cursor_tags(dialect: str) -> None:
    """compile_spanner_statement encodes TypedParameter timestamps and with_cursor forwards staleness and tags."""
    ts = datetime(2026, 11, 20, 12, 30, tzinfo=UTC)
    stmt_cfg = spanner_default_statement_config(dialect)
    sql_text = "SELECT $1 AS ts" if dialect == "spangres" else "SELECT @ts AS ts"
    params_arg: Any = (
        [TypedParameter(ts, semantic_name="TIMESTAMP")]
        if dialect == "spangres"
        else {"ts": TypedParameter(ts, semantic_name="TIMESTAMP")}
    )
    compiled_sql, params_json = compile_spanner_statement(
        SQL(sql_text, params_arg, statement_config=stmt_cfg), dialect=dialect
    )
    assert "SELECT" in compiled_sql and params_json is not None
    expected_key = "p1" if dialect == "spangres" else "ts"
    assert decode_json(params_json)[expected_key] == {"type": "TIMESTAMP", "value": "2026-11-20T12:30:00Z"}

    staleness = StalenessBound.exact_staleness(250)
    conn = _CountingSpannerConnection(rows=[(1,)], description=(("a", None, None, None, None, None, None),))
    driver = SpannerSyncDriver(
        conn,
        driver_features={"request_tag": "req-tag-1", "transaction_tag": "tx-tag-1"},
        staleness=staleness,
    )
    assert driver.select("SELECT 1 AS a") == [{"a": 1}]
    assert conn.cursor_kwargs == [{"staleness": staleness, "request_tag": "req-tag-1", "transaction_tag": "tx-tag-1"}]
    assert conn.cursors[0].close_calls == 1


async def test_spanner_native_cursor_already_exists_maps_to_unique_violation(mode: Literal["sync", "async"]) -> None:
    """Duplicate key SpannerError(code=6) raised by the cursor maps to UniqueViolationError."""
    conn = _CountingSpannerConnection(
        asynchronous=(mode == "async"), error=_make_spanner_error("Row already exists", code=6)
    )
    driver: Any = SpannerAsyncDriver(conn) if mode == "async" else SpannerSyncDriver(conn)
    with pytest.raises(UniqueViolationError):
        await settle(mode, driver.execute("INSERT INTO users (id) VALUES (1)"))


@pytest.mark.parametrize(
    "spanner_url",
    [
        "spanner://proj/inst/db?endpoint=http://127.0.0.1:9010",
        "spangres://proj/inst/db?endpoint=http://127.0.0.1:9010",
    ],
)
def test_spanner_dbapi_cursor_is_native(spanner_url: str) -> None:
    """Spanner DB-API connect().cursor() returns SyncSpannerCursor."""
    conn = connect(spanner_url)
    cursor = conn.cursor()
    try:
        assert isinstance(cursor, SyncSpannerCursor)
    finally:
        cursor.close()
        if conn._driver is not None:
            conn._driver.close()


@pytest.mark.parametrize(
    ("sql", "kind", "rows", "description", "rowcount"),
    [
        pytest.param("SELECT 1 AS a", "fetch", [(1,)], (("a", None, None, None, None, None, None),), 0, id="select"),
        pytest.param("UPDATE users SET active = TRUE WHERE id = 1", "dml", None, None, 3, id="update"),
    ],
)
async def test_spanner_cache_hit_makes_one_adapter_call_and_one_cursor(
    mode: Literal["sync", "async"],
    sql: str,
    kind: str,
    rows: list[tuple[Any, ...]] | None,
    description: tuple[tuple[Any, ...], ...] | None,
    rowcount: int,
) -> None:
    """A cached Spanner statement invokes one adapter callable and opens and closes one cursor."""
    conn = _CountingSpannerConnection(
        asynchronous=(mode == "async"), rows=rows, description=description, rowcount=rowcount
    )
    adapter: Any = SpannerAsyncDriver(conn) if mode == "async" else SpannerSyncDriver(conn)
    counts = _instrument_cache_hit_state(adapter, mode)
    await settle(mode, adapter.execute(sql))
    conn.cursor_kwargs.clear()
    conn.cursors.clear()
    counts["fetch"] = counts["dml"] = 0
    await settle(mode, adapter.execute(sql))

    assert counts[kind] == 1 and counts["dml" if kind == "fetch" else "fetch"] == 0
    assert len(conn.cursor_kwargs) == 1 and len(conn.cursors) == 1
    assert len(conn.cursors[0].execute_calls) == 1 and conn.cursors[0].close_calls == 1


@pytest.mark.parametrize(
    ("sql", "rows", "description", "rowcount"),
    [
        pytest.param("SELECT 1 AS a", [(1,)], (("a", None, None, None, None, None, None),), 0, id="select"),
        pytest.param(
            "SELECT 1 AS a WHERE FALSE", [], (("a", None, None, None, None, None, None),), 0, id="empty_select"
        ),
        pytest.param("UPDATE users SET active = TRUE WHERE id = 1", None, None, 4, id="update"),
        pytest.param(
            "INSERT INTO users (id) VALUES (42) THEN RETURN id",
            [(42,)],
            (("id", None, None, None, None, None, None),),
            0,
            id="dml_returning",
        ),
    ],
)
async def test_spanner_cache_hit_result_matches_method_path(
    mode: Literal["sync", "async"],
    sql: str,
    rows: list[tuple[Any, ...]] | None,
    description: tuple[tuple[Any, ...], ...] | None,
    rowcount: int,
) -> None:
    """Cached Spanner executor results match the method path across selects, empty selects, and DML."""
    driver_cls: type[Any] = SpannerAsyncDriver if mode == "async" else SpannerSyncDriver
    fast_adapter = driver_cls(
        _CountingSpannerConnection(
            asynchronous=(mode == "async"), rows=rows, description=description, rowcount=rowcount
        )
    )
    method_adapter = driver_cls(
        _CountingSpannerConnection(
            asynchronous=(mode == "async"), rows=rows, description=description, rowcount=rowcount
        )
    )
    method_adapter.set_cached_statement_executor(None)
    await settle(mode, fast_adapter.execute(sql))
    await settle(mode, method_adapter.execute(sql))
    fast_res = await settle(mode, fast_adapter.execute(sql))
    method_res = await settle(mode, method_adapter.execute(sql))
    assert fast_res.all() == method_res.all()
    assert fast_res.column_names == method_res.column_names
    assert fast_res.rows_affected == method_res.rows_affected
    assert fast_res.last_inserted_id == method_res.last_inserted_id is None


async def test_spanner_cache_hit_keeps_session_staleness_and_tags(mode: Literal["sync", "async"]) -> None:
    """Cached Spanner runs read session staleness and driver_features request_tag dynamically."""
    staleness = StalenessBound.exact_staleness(2500)
    conn = _CountingSpannerConnection(
        asynchronous=(mode == "async"), rows=[(1,)], description=(("a", None, None, None, None, None, None),)
    )
    driver_cls: type[Any] = SpannerAsyncDriver if mode == "async" else SpannerSyncDriver
    adapter = driver_cls(conn, staleness=staleness, driver_features={"request_tag": "first"})
    await settle(mode, adapter.execute("SELECT 1 AS a"))
    await settle(mode, adapter.execute("SELECT 1 AS a"))
    first_kwargs = dict(conn.cursor_kwargs[-1])
    adapter.driver_features["request_tag"] = "second"
    await settle(mode, adapter.execute("SELECT 1 AS a"))
    second_kwargs = dict(conn.cursor_kwargs[-1])
    assert first_kwargs["staleness"] == staleness and first_kwargs["request_tag"] == "first"
    assert second_kwargs["staleness"] == staleness and second_kwargs["request_tag"] == "second"


async def test_spanner_cache_hit_read_only_session_refuses_write(mode: Literal["sync", "async"]) -> None:
    """A read-only Spanner session refuses cached writes before creating a cursor and still runs reads."""
    conn = _CountingSpannerConnection(
        asynchronous=(mode == "async"), rows=[(1,)], description=(("a", None, None, None, None, None, None),)
    )
    cfg_cls: type[Any] = SpannerAsyncConfig if mode == "async" else SpannerSyncConfig
    config = cfg_cls(project_id="p", instance_id="i", database_id="d", connection_instance=conn)
    try:
        async with enter_context(mode, config.provide_session(read_only=False)) as writer:
            await settle(mode, writer.execute("UPDATE t SET a = 1"))
            await settle(mode, writer.execute("SELECT 1 AS a"))
        conn.cursor_kwargs.clear()
        async with enter_context(mode, config.provide_session(read_only=True)) as reader:
            with pytest.raises(ImproperConfigurationError, match="read-only Spanner snapshot"):
                await settle(mode, reader.execute("UPDATE t SET a = 1"))
            assert conn.cursor_kwargs == []
            result = await settle(mode, reader.execute("SELECT 1 AS a"))
    finally:
        await settle(mode, config.close())
    assert result.all() == [{"a": 1}] and result.column_names == ["a"] and len(conn.cursor_kwargs) == 1


async def test_spanner_cache_hit_not_registered_without_cursor() -> None:
    """Async Spanner adapter skips cache-hit registration and fails on with_cursor when connection lacks cursor()."""

    class _SyncOnlySpannerConnection:
        def __init__(self) -> None:
            self.config = SpannerConfig(project_id="p", instance_id="i", database_id="d")
            self.dialect = "googlesql"
            self.spanner_dialect = "googlesql"
            self._sync = _CountingSpannerConnection(
                rows=[(1,)], description=(("a", None, None, None, None, None, None),)
            )

    adapter = SpannerAsyncDriver(_SyncOnlySpannerConnection())
    assert adapter._cache_hit_callables() is None
    with pytest.raises(AttributeError, match="does not provide cursor"):
        await adapter.execute("SELECT 1 AS a")


@pytest.mark.parametrize("entry_mode", ["provide_session_kwarg", "driver_features", "driver_begin"])
@pytest.mark.parametrize("outcome", ["commit", "rollback"])
async def test_spanner_async_sqlspec_lazy_begin_lifecycle(
    entry_mode: Literal["provide_session_kwarg", "driver_features", "driver_begin"],
    outcome: Literal["commit", "rollback"],
) -> None:
    """Native async SQLSpec Spanner lazy_begin avoids BeginTransaction, inlines Begin on first SQL, and commits or rolls back."""
    with in_process_spanner_wire_server() as (endpoint, admin_endpoint, handler):
        begin_requests: list[Any] = []
        rollback_requests: list[Any] = []
        orig_begin = handler._begin_transaction
        orig_rollback = handler._rollback

        def _wrapped_begin(request_bytes: bytes, context: Any) -> bytes:
            begin_requests.append(handler._spanner_pb.BeginTransactionRequest.deserialize(request_bytes))
            return bytes(orig_begin(request_bytes, context))

        def _wrapped_rollback(request_bytes: bytes, context: Any) -> bytes:
            rollback_requests.append(handler._spanner_pb.RollbackRequest.deserialize(request_bytes))
            return bytes(orig_rollback(request_bytes, context))

        handler._begin_transaction = _wrapped_begin
        handler._rollback = _wrapped_rollback

        async_core = AsyncSpannerDriver(
            SpannerConfig(
                project_id="p", instance_id="i", database_id="d", endpoint=endpoint, admin_endpoint=admin_endpoint
            )
        )
        features: dict[str, Any] = {"lazy_begin": True} if entry_mode == "driver_features" else {}
        async_cfg = SpannerAsyncConfig(
            async_core.config, connection_instance=async_core, driver_features=features, share_pool=False
        )
        try:

            async def _exercise(session: SpannerAsyncDriver) -> None:
                assert session.lazy_begin is True and session.in_transaction is True and begin_requests == []
                assert async_core.active_transaction is not None and async_core.active_transaction.lazy_begin is True

                await session.execute("UPDATE items SET qty = 2 WHERE id = 1")
                assert begin_requests == []
                first_req = handler.sql_requests[-1]
                assert first_req.transaction._pb.WhichOneof("selector") == "begin"
                assert first_req.transaction.begin._pb.WhichOneof("mode") == "read_write"

                await session.execute("SELECT 1 AS ok")
                second_req = handler.sql_requests[-1]
                assert second_req.transaction._pb.WhichOneof("selector") == "id"
                assert second_req.transaction.id == async_core.transaction_id

                if outcome == "rollback":
                    raise RuntimeError("abort lazy tx")

            if entry_mode == "driver_begin":
                session = async_cfg.create_driver()
                await session.begin(lazy_begin=True)
                if outcome == "rollback":
                    with pytest.raises(RuntimeError, match="abort lazy tx"):
                        await _exercise(session)
                    await session.rollback()
                    assert len(rollback_requests) == 1
                else:
                    await _exercise(session)
                    await session.commit()
                    assert len(handler.commit_requests) == 1
            else:
                session_kwargs: dict[str, Any] = {"transaction": True}
                if entry_mode == "provide_session_kwarg":
                    session_kwargs["lazy_begin"] = True
                with pytest.raises(RuntimeError, match="abort lazy tx") if outcome == "rollback" else nullcontext():
                    async with async_cfg.provide_session(**session_kwargs) as session:
                        await _exercise(session)
                assert len(rollback_requests if outcome == "rollback" else handler.commit_requests) == 1

            assert async_core.active_transaction is None and begin_requests == []
        finally:
            await async_core.close()


async def test_spanner_cache_hit_errors_match_method_path(mode: Literal["sync", "async"]) -> None:
    """Native errors raised on a cached Spanner run map to the same SQLSpec exception class with __cause__."""
    native_error = _make_spanner_error("already exists", code=6)
    fast_conn = _CountingSpannerConnection(asynchronous=(mode == "async"), rowcount=1)
    method_conn = _CountingSpannerConnection(asynchronous=(mode == "async"), rowcount=1)
    driver_cls: type[Any] = SpannerAsyncDriver if mode == "async" else SpannerSyncDriver
    fast_adapter, method_adapter = driver_cls(fast_conn), driver_cls(method_conn)
    method_adapter.set_cached_statement_executor(None)

    await settle(mode, fast_adapter.execute("INSERT INTO users (id) VALUES (1)"))
    await settle(mode, method_adapter.execute("INSERT INTO users (id) VALUES (1)"))
    fast_conn._error = method_conn._error = native_error
    with pytest.raises(UniqueViolationError) as fast_exc:
        await settle(mode, fast_adapter.execute("INSERT INTO users (id) VALUES (1)"))
    with pytest.raises(UniqueViolationError) as method_exc:
        await settle(mode, method_adapter.execute("INSERT INTO users (id) VALUES (1)"))

    assert type(fast_exc.value) is type(method_exc.value)
    assert fast_exc.value.__cause__ is native_error
    assert fast_conn.cursors[-1].close_calls == 1


@pytest.mark.parametrize(
    ("expected_dialect", "mismatched_dialect"),
    [("googlesql", "spangres"), ("spangres", "googlesql")],
    ids=["spanner", "spangres"],
)
async def test_spanner_configs_reuse_statement_config_and_cache_holder_across_sessions(
    mode: Literal["sync", "async"],
    expected_dialect: Literal["googlesql", "spangres"],
    mismatched_dialect: Literal["googlesql", "spangres"],
) -> None:
    """Spanner and Spangres configs align dialect once and reuse StatementConfig and cache holder across sessions."""
    config_cls: type[Any] = (
        (SpangresAsyncConfig if expected_dialect == "spangres" else SpannerAsyncConfig)
        if mode == "async"
        else (SpangresSyncConfig if expected_dialect == "spangres" else SpannerSyncConfig)
    )
    conn = _CountingSpannerConnection(
        asynchronous=(mode == "async"), rows=[(1,)], description=(("a", None, None, None, None, None, None),)
    )
    conn.config = SpannerConfig(project_id="p", instance_id="i", database_id="d", dialect=expected_dialect)
    conn.dialect = expected_dialect
    conn.spanner_dialect = expected_dialect
    cfg = config_cls(
        project_id="p",
        instance_id="i",
        database_id="d",
        connection_instance=conn,
        statement_config=spanner_default_statement_config(mismatched_dialect),
    )
    assert normalize_spanner_dialect(cfg.statement_config.dialect) == expected_dialect
    initial_holder = cfg.driver_features["_statement_cache_holder"]

    try:
        async with enter_context(mode, cfg.provide_session()) as first:
            first_stmt, first_holder = first.statement_config, first._cache_holder
        async with enter_context(mode, cfg.provide_session()) as second:
            second_stmt, second_holder = second.statement_config, second._cache_holder
    finally:
        await settle(mode, cfg.close())

    assert first_stmt is cfg.statement_config and second_stmt is cfg.statement_config
    assert first_holder is initial_holder and second_holder is initial_holder


async def test_spanner_lazy_begin_signature_probe_is_cached(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Repeated `begin(lazy_begin=True)` calls reuse cached `callable_accepts_param` without re-inspecting."""
    seen: list[bool] = []

    class _SyncConn:
        def begin(self, *, lazy_begin: bool = False) -> None:
            seen.append(lazy_begin)

        def commit(self) -> None:
            return None

    class _AsyncConn:
        async def begin(self, *, lazy_begin: bool = False) -> None:
            seen.append(lazy_begin)

        async def commit(self) -> None:
            return None

    helpers_mod._fn_accepts_param_cached.cache_clear()
    calls = 0
    real_signature = inspect.signature

    def _counting_signature(obj: Any, *args: Any, **kwargs: Any) -> Any:
        nonlocal calls
        calls += 1
        return real_signature(obj, *args, **kwargs)

    monkeypatch.setattr(inspect, "signature", _counting_signature)
    driver: Any = SpannerAsyncDriver(_AsyncConn()) if mode == "async" else SpannerSyncDriver(_SyncConn())
    for _ in range(3):
        await settle(mode, driver.begin(lazy_begin=True))
        await settle(mode, driver.commit())
    assert seen == [True, True, True]
    assert calls == 1


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_spanner_session_context_lazy_begin_without_kwarg_support(mode: Literal["sync", "async"]) -> None:
    """Spanner session context with `lazy_begin=True` calls bare `begin()` when `lazy_begin` is unsupported."""
    events: list[str] = []

    class _SyncPlainConn:
        in_transaction = False

        def begin(self) -> None:
            self.in_transaction = True
            events.append("begin")

        def commit(self) -> None:
            self.in_transaction = False
            events.append("commit")

        def rollback(self) -> None:
            self.in_transaction = False
            events.append("rollback")

    class _AsyncPlainConn:
        in_transaction = False

        async def begin(self) -> None:
            self.in_transaction = True
            events.append("begin")

        async def commit(self) -> None:
            self.in_transaction = False
            events.append("commit")

        async def rollback(self) -> None:
            self.in_transaction = False
            events.append("rollback")

    cfg_cls: Any = SpannerSyncConfig if mode == "sync" else SpannerAsyncConfig
    cfg = cfg_cls(project_id="proj", instance_id="inst", database_id="db", share_pool=False)
    cfg.connection_instance = _SyncPlainConn() if mode == "sync" else _AsyncPlainConn()
    async with enter_context(mode, cfg.provide_session(transaction=True, lazy_begin=True)):
        assert events == ["begin"]
    assert "commit" in events
