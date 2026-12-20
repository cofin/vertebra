"""Unit tests for Vertebra SQLSpec StatementStack execution and pipelining."""

import subprocess
import sys
from pathlib import Path
from typing import Any, cast

import pyarrow as pa
import pytest
from sqlspec import SQL, StatementStack
from sqlspec.core.filters import NullFilter
from sqlspec.core.statement import StatementConfig
from sqlspec.data_dictionary import VersionInfo
from sqlspec.driver import AsyncDriverAdapterBase, SyncDriverAdapterBase
from sqlspec.exceptions import MigrationError
from sqlspec.migrations.context import MigrationContext
from sqlspec.migrations.loaders import load_reconcile_callable, load_reconcile_downgrade_callable

from tests._support.sql import NativeBindConnection
from tests.unit.db.adapters.postgres._doubles.ports import (
    FakeAsyncPostgresPool,
    FakePostgresCluster,
    FakeSyncPostgresPool,
)
from vertebra.db.adapters.mysql import AsyncMySQLDriver, MySQLConfig, SyncMySQLDriver
from vertebra.db.adapters.postgres import AsyncPostgreSQLDriver, PostgreSQLConfig, SyncPostgreSQLDriver
from vertebra.db.adapters.sqlite import AsyncSQLiteDriver, SyncSQLiteDriver
from vertebra.extensions.sqlspec.adapters import (
    MySQLAsyncConfig,
    MySQLSyncConfig,
    PostgresAsyncConfig,
    PostgresSyncConfig,
    SQLiteAsyncDriver,
    SQLiteSyncDriver,
)
from vertebra.extensions.sqlspec.adapters import (
    MySQLAsyncDriver as SQLSpecMySQLAsyncDriver,
)
from vertebra.extensions.sqlspec.adapters import (
    MySQLSyncDriver as SQLSpecMySQLSyncDriver,
)
from vertebra.extensions.sqlspec.adapters import (
    PostgresAsyncDriver as SQLSpecPostgresAsyncDriver,
)
from vertebra.extensions.sqlspec.adapters import (
    PostgresSyncDriver as SQLSpecPostgresSyncDriver,
)
from vertebra.extensions.sqlspec.adapters.oracle import OracleAsyncConfig, OracleSyncConfig
from vertebra.extensions.sqlspec.adapters.oracle import reconcile as oracle_reconcile
from vertebra.extensions.sqlspec.adapters.postgres import reconcile as postgres_reconcile


class _SyncPipelinePort(SyncSQLiteDriver):
    """SQLite database port exposing the native pipeline protocol and queued operations."""

    def __init__(self, *, result_count: int | None = None) -> None:
        super().__init__()
        self.pipeline_calls = 0
        self.result_count = result_count
        self.queued: list[tuple[str, str, object]] = []

    def pipeline(self) -> Any:
        self.pipeline_calls += 1
        port = self

        class Pipeline:
            def __enter__(self) -> Any:
                port.begin()
                return self

            def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
                if exc_type:
                    port.rollback()
                else:
                    port.commit()

            def select(self, sql: str, parameters: Any = None) -> None:
                port.queued.append(("select", sql, parameters))

            def execute(self, sql: str, parameters: Any = None) -> None:
                port.queued.append(("execute", sql, parameters))

            def results(self) -> list[Any]:
                results = [getattr(port, method)(sql, params) for method, sql, params in port.queued]
                return results[: port.result_count]

        return Pipeline()


class _AsyncPipelinePort(AsyncSQLiteDriver):
    """Async SQLite database port exposing native pipeline ordering and transactions."""

    def __init__(self, *, result_count: int | None = None) -> None:
        super().__init__()
        self.pipeline_calls = 0
        self.result_count = result_count
        self.queued: list[tuple[str, str, object]] = []

    def pipeline(self) -> Any:
        self.pipeline_calls += 1
        port = self

        class Pipeline:
            async def __aenter__(self) -> Any:
                await port.begin()
                return self

            async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
                if exc_type:
                    await port.rollback()
                else:
                    await port.commit()

            def select(self, sql: str, parameters: Any = None) -> None:
                port.queued.append(("select", sql, parameters))

            def execute(self, sql: str, parameters: Any = None) -> None:
                port.queued.append(("execute", sql, parameters))

            async def results(self) -> list[Any]:
                results = [await getattr(port, method)(sql, params) for method, sql, params in port.queued]
                return results[: port.result_count]

        return Pipeline()


@pytest.mark.parametrize("pipeline_capable", [False, True])
def test_sqlspec_stack_ordered_results_and_binds(pipeline_capable: bool) -> None:
    """The SQLSpec adapter preserves independent rows, DML counts, and SQL-bound parameters."""
    native = _SyncPipelinePort() if pipeline_capable else SyncSQLiteDriver()
    native.execute("CREATE TABLE stack_items (id INTEGER)")
    driver = SQLiteSyncDriver(native)
    try:
        result = driver.execute_stack(
            StatementStack()
            .push_execute("INSERT INTO stack_items VALUES (:id)", id=7)
            .push_execute(SQL("SELECT id FROM stack_items WHERE id = :id", id=7))
            .push_execute("WITH total AS (SELECT COUNT(*) AS n FROM stack_items) SELECT n FROM total")
        )
        assert [item.rows_affected for item in result] == [1, 1, 1]
        assert result[1].get_result().get_data() == [{"id": 7}]
        assert result[2].get_result().get_data() == [{"n": 1}]
        if isinstance(native, _SyncPipelinePort):
            assert native.pipeline_calls == 1
            assert [item[0] for item in native.queued] == ["execute", "select", "select"]
    finally:
        native.close()


@pytest.mark.parametrize("pipeline_capable", [False, True])
async def test_sqlspec_async_stack_ordered_results_and_binds(pipeline_capable: bool) -> None:
    """Async SQLSpec stack results retain every row set and bound SQL value in order."""
    native = _AsyncPipelinePort() if pipeline_capable else AsyncSQLiteDriver()
    await native.execute("CREATE TABLE stack_items (id INTEGER)")
    driver = SQLiteAsyncDriver(native)
    try:
        result = await driver.execute_stack(
            StatementStack()
            .push_execute("INSERT INTO stack_items VALUES (:id)", id=7)
            .push_execute(SQL("SELECT id FROM stack_items WHERE id = :id", id=7))
            .push_execute("WITH total AS (SELECT COUNT(*) AS n FROM stack_items) SELECT n FROM total")
        )
        assert [item.rows_affected for item in result] == [1, 1, 1]
        assert result[1].get_result().get_data() == [{"id": 7}]
        assert result[2].get_result().get_data() == [{"n": 1}]
        if isinstance(native, _AsyncPipelinePort):
            assert native.pipeline_calls == 1
            assert [item[0] for item in native.queued] == ["execute", "select", "select"]
    finally:
        await native.close()


@pytest.mark.parametrize("pipeline_capable", [False, True])
@pytest.mark.parametrize("continue_on_error", [False, True])
def test_sqlspec_stack_errors_roll_back_or_continue(continue_on_error: bool, pipeline_capable: bool) -> None:
    """Failed statements roll back fail-fast work or preserve subsequent independent operations."""
    native = _SyncPipelinePort() if pipeline_capable else SyncSQLiteDriver()
    native.execute("CREATE TABLE stack_items (id INTEGER)")
    driver = SQLiteSyncDriver(native)
    stack = (
        StatementStack()
        .push_execute("INSERT INTO stack_items VALUES (1)")
        .push_execute("INSERT INTO missing_table VALUES (2)")
        .push_execute("INSERT INTO stack_items VALUES (3)")
    )
    try:
        if continue_on_error:
            result = driver.execute_stack(stack, continue_on_error=True)
            assert len(result) == 3
            assert result[1].is_error()
            assert result[0].rows_affected == result[2].rows_affected == 1
            assert native.select("SELECT id FROM stack_items ORDER BY id") == [{"id": 1}, {"id": 3}]
            if isinstance(native, _SyncPipelinePort):
                assert native.pipeline_calls == 0
        else:
            with pytest.raises(Exception, match="missing_table"):
                driver.execute_stack(stack)
            assert native.select("SELECT id FROM stack_items") == []
            if isinstance(native, _SyncPipelinePort):
                assert native.pipeline_calls == 1
    finally:
        native.close()


@pytest.mark.parametrize("pipeline_capable", [False, True])
@pytest.mark.parametrize("continue_on_error", [False, True])
async def test_sqlspec_async_stack_errors_roll_back_or_continue(
    continue_on_error: bool, pipeline_capable: bool
) -> None:
    """Async failures propagate or occupy their ordered error slot while later work completes."""
    native = _AsyncPipelinePort() if pipeline_capable else AsyncSQLiteDriver()
    await native.execute("CREATE TABLE stack_items (id INTEGER)")
    driver = SQLiteAsyncDriver(native)
    stack = (
        StatementStack()
        .push_execute("INSERT INTO stack_items VALUES (1)")
        .push_execute("INSERT INTO missing_table VALUES (2)")
        .push_execute("INSERT INTO stack_items VALUES (3)")
    )
    try:
        if continue_on_error:
            result = await driver.execute_stack(stack, continue_on_error=True)
            assert len(result) == 3
            assert result[1].is_error()
            assert result[0].rows_affected == result[2].rows_affected == 1
            assert await native.select("SELECT id FROM stack_items ORDER BY id") == [{"id": 1}, {"id": 3}]
            if isinstance(native, _AsyncPipelinePort):
                assert native.pipeline_calls == 0
        else:
            with pytest.raises(Exception, match="missing_table"):
                await driver.execute_stack(stack)
            assert await native.select("SELECT id FROM stack_items") == []
            if isinstance(native, _AsyncPipelinePort):
                assert native.pipeline_calls == 1
    finally:
        await native.close()


@pytest.mark.parametrize("pipeline_capable", [False, True])
def test_sqlspec_stack_uses_processed_row_metadata(pipeline_capable: bool) -> None:
    """Comments, WITH DML, and RETURNING retain upstream row-producing classification."""
    native = _SyncPipelinePort() if pipeline_capable else SyncSQLiteDriver()
    native.execute("CREATE TABLE stack_items (id INTEGER)")
    driver = SQLiteSyncDriver(native)
    try:
        result = driver.execute_stack(
            StatementStack()
            .push_execute("/* insert result */ INSERT INTO stack_items VALUES (7) RETURNING id")
            .push_execute("WITH x AS (SELECT 1) UPDATE stack_items SET id = 9")
            .push_execute("/* independent read */ SELECT id FROM stack_items")
        )
        assert result[0].get_result().get_data() == [{"id": 7}]
        assert result[0].result_type == "INSERT"
        assert result[0].get_result().statement.operation_type == "INSERT"
        assert result[1].rows_affected == 1
        assert result[2].get_result().get_data() == [{"id": 9}]
        assert result[2].result_type == "SELECT"
        assert result[2].get_result().statement.operation_type == "SELECT"
        if isinstance(native, _SyncPipelinePort):
            assert [item[0] for item in native.queued] == ["select", "execute", "select"]
    finally:
        native.close()


@pytest.mark.parametrize("pipeline_capable", [False, True])
async def test_sqlspec_async_stack_uses_processed_row_metadata(pipeline_capable: bool) -> None:
    """Async dispatch follows SQLSpec row metadata through comments and mutations."""
    native = _AsyncPipelinePort() if pipeline_capable else AsyncSQLiteDriver()
    await native.execute("CREATE TABLE stack_items (id INTEGER)")
    driver = SQLiteAsyncDriver(native)
    try:
        result = await driver.execute_stack(
            StatementStack()
            .push_execute("/* insert result */ INSERT INTO stack_items VALUES (7) RETURNING id")
            .push_execute("WITH x AS (SELECT 1) UPDATE stack_items SET id = 9")
            .push_execute("/* independent read */ SELECT id FROM stack_items")
        )
        assert result[0].get_result().get_data() == [{"id": 7}]
        assert result[0].result_type == "INSERT"
        assert result[0].get_result().statement.operation_type == "INSERT"
        assert result[1].rows_affected == 1
        assert result[2].get_result().get_data() == [{"id": 9}]
        assert result[2].result_type == "SELECT"
        assert result[2].get_result().statement.operation_type == "SELECT"
        if isinstance(native, _AsyncPipelinePort):
            assert [item[0] for item in native.queued] == ["select", "execute", "select"]
    finally:
        await native.close()


def test_sqlspec_stack_non_execute_methods_use_sequential_fallback() -> None:
    """Batch, script, Arrow, and single-operation stacks retain their adapter result types."""
    native = _SyncPipelinePort()
    native.execute("CREATE TABLE stack_items (id INTEGER)")
    driver = SQLiteSyncDriver(native)
    try:
        result = driver.execute_stack(
            StatementStack()
            .push_execute_many("INSERT INTO stack_items VALUES (?)", [(1,), (2,)])
            .push_execute_script("INSERT INTO stack_items VALUES (3); INSERT INTO stack_items VALUES (4)")
            .push_execute_arrow("SELECT id FROM stack_items ORDER BY id")
        )
        assert result[0].rows_affected == 2
        assert result[1].result_type == "SCRIPT"
        assert result[2].is_arrow_result()
        assert result[2].get_result().data.to_pylist() == [{"id": i} for i in range(1, 5)]
        single = driver.execute_stack(StatementStack().push_execute("SELECT COUNT(*) AS n FROM stack_items"))
        assert single[0].get_result().get_data() == [{"n": 4}]
        assert native.pipeline_calls == 0
    finally:
        native.close()


async def test_sqlspec_async_stack_non_execute_methods_use_sequential_fallback() -> None:
    """Async batch, script, Arrow, and single-operation stacks bypass native pipelines."""
    native = _AsyncPipelinePort()
    await native.execute("CREATE TABLE stack_items (id INTEGER)")
    driver = SQLiteAsyncDriver(native)
    try:
        result = await driver.execute_stack(
            StatementStack()
            .push_execute_many("INSERT INTO stack_items VALUES (?)", [(1,), (2,)])
            .push_execute_script("INSERT INTO stack_items VALUES (3); INSERT INTO stack_items VALUES (4)")
            .push_execute_arrow("SELECT id FROM stack_items ORDER BY id")
        )
        assert result[0].rows_affected == 2
        assert result[1].result_type == "SCRIPT"
        assert result[2].is_arrow_result()
        assert result[2].get_result().data.to_pylist() == [{"id": i} for i in range(1, 5)]
        single = await driver.execute_stack(StatementStack().push_execute("SELECT COUNT(*) AS n FROM stack_items"))
        assert single[0].get_result().get_data() == [{"n": 4}]
        assert native.pipeline_calls == 0
    finally:
        await native.close()


def test_sqlspec_pipeline_result_count_mismatch_rolls_back() -> None:
    """Missing native results propagate before the pipeline transaction commits."""
    native = _SyncPipelinePort(result_count=1)
    native.execute("CREATE TABLE stack_items (id INTEGER)")
    driver = SQLiteSyncDriver(native)
    try:
        with pytest.raises(ValueError, match="zip"):
            driver.execute_stack(
                StatementStack()
                .push_execute("INSERT INTO stack_items VALUES (1)")
                .push_execute("SELECT id FROM stack_items")
            )
        assert native.select("SELECT id FROM stack_items") == []
    finally:
        native.close()


async def test_sqlspec_async_pipeline_result_count_mismatch_rolls_back() -> None:
    """Async native result omissions propagate and roll back queued writes."""
    native = _AsyncPipelinePort(result_count=1)
    await native.execute("CREATE TABLE stack_items (id INTEGER)")
    driver = SQLiteAsyncDriver(native)
    try:
        with pytest.raises(ValueError, match="zip"):
            await driver.execute_stack(
                StatementStack()
                .push_execute("INSERT INTO stack_items VALUES (1)")
                .push_execute("SELECT id FROM stack_items")
            )
        assert await native.select("SELECT id FROM stack_items") == []
    finally:
        await native.close()


class _AsyncNativeBindConnection:
    """Async DBAPI port retaining actual SQL and bind observations."""

    def __init__(self) -> None:
        self._sync = NativeBindConnection()
        self.raw = self._sync.raw
        self.calls = self._sync.calls
        self.is_closed = False
        self.closed = False

    @property
    def in_transaction(self) -> bool:
        return self._sync.in_transaction

    def connection(self) -> Any:
        return self

    def acquire(self) -> Any:
        return self

    def cursor(self, *, lazy_begin: bool = False) -> Any:
        cursor = self._sync.cursor(lazy_begin=lazy_begin)

        class Cursor:
            @property
            def description(self) -> Any:
                return cursor.description

            @property
            def rowcount(self) -> int:
                return int(cursor.rowcount)

            @property
            def lastrowid(self) -> Any:
                return cursor.lastrowid

            async def execute(self, sql: str, params: Any = None) -> "Cursor":
                cursor.execute(sql, params)
                return self

            async def executemany(self, sql: str, param_sets: Any) -> "Cursor":
                cursor.executemany(sql, param_sets)
                return self

            async def fetchone(self) -> Any:
                return cursor.fetchone()

            async def fetchmany(self, size: int = 1) -> list[Any]:
                return list(cursor.fetchmany(size))

            async def fetchall(self) -> list[Any]:
                return list(cursor.fetchall())

            async def close(self) -> None:
                cursor.close()

            async def __aenter__(self) -> Any:
                return self

            async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
                cursor.close()

        return Cursor()

    async def execute(self, sql: str, params: Any = None) -> int:
        return self._sync.execute(sql, params)

    async def execute_many(self, sql: str, param_sets: Any) -> int:
        total = 0
        for params in param_sets:
            total += await self.execute(sql, params)
        return total

    async def execute_with_description(self, sql: str, params: Any = None) -> tuple[list[tuple[Any, ...]], list[str]]:
        return self._sync.execute_with_description(sql, params)

    async def fetch_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        return self._sync.fetch_all(sql, params)

    async def begin(self) -> None:
        self._sync.begin()

    async def savepoint(self, name: str) -> None:
        self._sync.savepoint(name)

    async def release_savepoint(self, name: str) -> None:
        self._sync.release_savepoint(name)

    async def rollback_to_savepoint(self, name: str) -> None:
        self._sync.rollback_to_savepoint(name)

    async def commit(self) -> None:
        self._sync.commit()

    async def rollback(self) -> None:
        self._sync.rollback()

    async def close(self) -> None:
        self._sync.close()

    async def __aenter__(self) -> Any:
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        return None


@pytest.mark.parametrize("engine", ["postgres", "mysql"])
@pytest.mark.parametrize("config_defaults", [False, True])
def test_sqlspec_stack_preserves_native_dbapi_binds_and_rows(engine: str, config_defaults: bool) -> None:
    """Native driver execution retains placeholders, binds, row counts, and independent reads."""
    if engine == "postgres":
        cluster = FakePostgresCluster()
        cluster._conn.execute("CREATE TABLE stack_items (id INTEGER)")
        native: Any = SyncPostgreSQLDriver(
            PostgreSQLConfig(dsn="postgresql://localhost/db"),
            pool=FakeSyncPostgresPool(cluster),
        )
        config: Any = PostgresSyncConfig(native.config)
        driver: Any = SQLSpecPostgresSyncDriver(
            native, statement_config=config.statement_config if config_defaults else None
        )
        insert_sql = "INSERT INTO stack_items VALUES ($1)"
        update_sql = "UPDATE stack_items SET id = $1 WHERE id = $2"
        select_sql = "SELECT id FROM stack_items WHERE id = $1"
        try:
            result = driver.execute_stack(
                StatementStack().push_execute(insert_sql, 7).push_execute(update_sql, 9, 7).push_execute(select_sql, 9)
            )
            assert [item.rows_affected for item in result] == [1, 1, 1]
            assert result[2].get_result().get_data() == [{"id": 9}]
            assert [(sql, list(params)) for sql, params, _ in cluster.recorded_queries] == [
                (insert_sql, [7]),
                (update_sql, [9, 7]),
                (select_sql, [9]),
            ]
            assert cluster._conn.execute("SELECT id FROM stack_items").fetchall() == [(9,)]
        finally:
            native.close()
        return

    port = NativeBindConnection()
    native = SyncMySQLDriver(MySQLConfig(dsn="mysql://localhost/db"), client=cast("Any", port))
    config = MySQLSyncConfig(native.config)
    driver = SQLSpecMySQLSyncDriver(native, statement_config=config.statement_config if config_defaults else None)
    try:
        result = driver.execute_stack(
            StatementStack()
            .push_execute("INSERT INTO stack_items VALUES (%s)", 7)
            .push_execute("UPDATE stack_items SET id = %s WHERE id = %s", 9, 7)
            .push_execute("SELECT id FROM stack_items WHERE id = %s", 9)
        )
        assert [item.rows_affected for item in result] == [1, 1, 1]
        assert result[2].get_result().get_data() == [{"id": 9}]
        assert port.calls == [
            ("INSERT INTO stack_items VALUES (?)", [7]),
            ("UPDATE stack_items SET id = ? WHERE id = ?", [9, 7]),
            ("SELECT id FROM stack_items WHERE id = ?", [9]),
        ]
        assert port.raw.execute("SELECT id FROM stack_items").fetchall() == [(9,)]
    finally:
        native.close()


@pytest.mark.parametrize("engine", ["postgres", "mysql"])
@pytest.mark.parametrize("config_defaults", [False, True])
async def test_sqlspec_async_stack_preserves_native_dbapi_binds_and_rows(engine: str, config_defaults: bool) -> None:
    """Async native client ports observe engine placeholder syntax and complete ordered results."""
    if engine == "postgres":
        cluster = FakePostgresCluster()
        cluster._conn.execute("CREATE TABLE stack_items (id INTEGER)")
        native: Any = AsyncPostgreSQLDriver(
            PostgreSQLConfig(dsn="postgresql://localhost/db"),
            pool=FakeAsyncPostgresPool(cluster),
        )
        config: Any = PostgresAsyncConfig(native.config)
        driver: Any = SQLSpecPostgresAsyncDriver(
            native, statement_config=config.statement_config if config_defaults else None
        )
        insert_sql = "INSERT INTO stack_items VALUES ($1)"
        update_sql = "UPDATE stack_items SET id = $1 WHERE id = $2"
        select_sql = "SELECT id FROM stack_items WHERE id = $1"
        try:
            result = await driver.execute_stack(
                StatementStack().push_execute(insert_sql, 7).push_execute(update_sql, 9, 7).push_execute(select_sql, 9)
            )
            assert [item.rows_affected for item in result] == [1, 1, 1]
            assert result[2].get_result().get_data() == [{"id": 9}]
            assert [(sql, list(params)) for sql, params, _ in cluster.recorded_queries] == [
                (insert_sql, [7]),
                (update_sql, [9, 7]),
                (select_sql, [9]),
            ]
            assert all("$" in sql for sql, _, _ in cluster.recorded_queries)
            assert cluster._conn.execute("SELECT id FROM stack_items").fetchall() == [(9,)]
        finally:
            await native.close()
        return

    port = _AsyncNativeBindConnection()
    native = AsyncMySQLDriver(MySQLConfig(dsn="mysql://localhost/db"), client=cast("Any", port))
    config = MySQLAsyncConfig(native.config)
    driver = SQLSpecMySQLAsyncDriver(native, statement_config=config.statement_config if config_defaults else None)
    insert_sql = "INSERT INTO stack_items VALUES (%s)"
    update_sql = "UPDATE stack_items SET id = %s WHERE id = %s"
    select_sql = "SELECT id FROM stack_items WHERE id = %s"
    try:
        result = await driver.execute_stack(
            StatementStack().push_execute(insert_sql, 7).push_execute(update_sql, 9, 7).push_execute(select_sql, 9)
        )
        assert [item.rows_affected for item in result] == [1, 1, 1]
        assert result[2].get_result().get_data() == [{"id": 9}]
        assert [sql for sql, _ in port.calls] == [
            "INSERT INTO stack_items VALUES (?)",
            "UPDATE stack_items SET id = ? WHERE id = ?",
            "SELECT id FROM stack_items WHERE id = ?",
        ]
        assert [list(params) for _, params in port.calls] == [[7], [9, 7], [9]]
        assert all("?" in sql for sql, _ in port.calls)
        assert port.raw.execute("SELECT id FROM stack_items").fetchall() == [(9,)]
    finally:
        await native.close()


def test_sqlspec_explicit_statement_config_remains_authoritative() -> None:
    """Caller-owned statement configuration controls compilation and retains object identity."""
    port = NativeBindConnection()
    statement_config = SQL("SELECT 1").statement_config
    config = PostgresSyncConfig(PostgreSQLConfig(dsn="postgresql://localhost/db"), statement_config=statement_config)
    driver = SQLSpecPostgresSyncDriver(port, statement_config=config.statement_config)
    try:
        result = driver.execute_stack(StatementStack().push_execute("INSERT INTO stack_items VALUES (:id)", id=7))
        assert config.statement_config is statement_config
        assert driver.statement_config is statement_config
        assert result[0].rows_affected == 1
        assert port.calls[0][0] == "INSERT INTO stack_items VALUES (?)"
        assert list(port.calls[0][1]) == [7]
    finally:
        port.close()


async def test_sqlspec_async_explicit_statement_config_remains_authoritative() -> None:
    """Async native defaults yield to the caller's SQLSpec parameter configuration."""
    port = _AsyncNativeBindConnection()
    statement_config = SQL("SELECT 1").statement_config
    config = PostgresAsyncConfig(PostgreSQLConfig(dsn="postgresql://localhost/db"), statement_config=statement_config)
    driver = SQLSpecPostgresAsyncDriver(port, statement_config=config.statement_config)
    try:
        result = await driver.execute_stack(StatementStack().push_execute("INSERT INTO stack_items VALUES (:id)", id=7))
        assert config.statement_config is statement_config
        assert driver.statement_config is statement_config
        assert result[0].rows_affected == 1
        assert port.calls[0][0] == "INSERT INTO stack_items VALUES (?)"
        assert list(port.calls[0][1]) == [7]
    finally:
        await port.close()


@pytest.mark.parametrize("prebound", [False, True])
@pytest.mark.parametrize("override_config", [False, True])
def test_sqlspec_arrow_stack_prepares_binds_and_retains_statement(prebound: bool, override_config: bool) -> None:
    """Arrow stack binds use prepared SQL and keep execution options out of named parameters."""
    native = _SyncPipelinePort()
    driver = SQLiteSyncDriver(native)
    statement = SQL("SELECT :value AS value", value=7) if prebound else "SELECT :value AS value"
    options = {
        "return_format": "table",
        "native_only": True,
        "batch_size": 1,
        "arrow_schema": pa.schema([("value", pa.int64())]),
    }
    if override_config:
        options["statement_config"] = StatementConfig(dialect="sqlite")
    if not prebound:
        options["value"] = 7
    try:
        result = driver.execute_stack(StatementStack().push_execute_arrow(statement, **options))[0]
        assert result.is_arrow_result()
        assert result.get_result().data.to_pylist() == [{"value": 7}]
        prepared = result.get_result().statement
        assert prepared.named_parameters == {"value": 7}
        assert prepared.operation_type == "SELECT"
        if override_config:
            assert prepared.statement_config is options["statement_config"]
        assert native.pipeline_calls == 0
    finally:
        native.close()


@pytest.mark.parametrize("prebound", [False, True])
@pytest.mark.parametrize("override_config", [False, True])
async def test_sqlspec_async_arrow_stack_prepares_binds_and_retains_statement(
    prebound: bool, override_config: bool
) -> None:
    """Async Arrow stack execution retains prebound and keyword values with prepared metadata."""
    native = _AsyncPipelinePort()
    driver = SQLiteAsyncDriver(native)
    statement = SQL("SELECT :value AS value", value=7) if prebound else "SELECT :value AS value"
    options = {
        "return_format": "table",
        "native_only": True,
        "batch_size": 1,
        "arrow_schema": pa.schema([("value", pa.int64())]),
    }
    if override_config:
        options["statement_config"] = StatementConfig(dialect="sqlite")
    if not prebound:
        options["value"] = 7
    try:
        result = (await driver.execute_stack(StatementStack().push_execute_arrow(statement, **options)))[0]
        assert result.is_arrow_result()
        assert result.get_result().data.to_pylist() == [{"value": 7}]
        prepared = result.get_result().statement
        assert prepared.named_parameters == {"value": 7}
        assert prepared.operation_type == "SELECT"
        if override_config:
            assert prepared.statement_config is options["statement_config"]
        assert native.pipeline_calls == 0
    finally:
        await native.close()


@pytest.mark.parametrize("override_config", [False, True])
def test_sqlspec_batch_stack_compiles_native_binds(override_config: bool) -> None:
    """Batch stack processing applies the same native parameter profile as single execution."""
    if override_config:
        port = NativeBindConnection()
        driver = SQLSpecPostgresSyncDriver(port)
        config: StatementConfig | None = StatementConfig(dialect="postgres")
        try:
            result = driver.execute_stack(
                StatementStack().push_execute_many(
                    "INSERT INTO stack_items VALUES (?)", [(7,), (9,)], statement_config=config
                )
            )
            assert result[0].rows_affected == 2
            assert [sql for sql, _ in port.calls] == ["INSERT INTO stack_items VALUES (?)"] * 2
            assert [list(params) for _, params in port.calls] == [[7], [9]]
            assert port.raw.execute("SELECT id FROM stack_items ORDER BY id").fetchall() == [(7,), (9,)]
        finally:
            port.close()
        return

    cluster = FakePostgresCluster()
    cluster._conn.execute("CREATE TABLE stack_items (id INTEGER)")
    native = SyncPostgreSQLDriver(
        PostgreSQLConfig(dsn="postgresql://localhost/db"),
        pool=FakeSyncPostgresPool(cluster),
    )
    driver = SQLSpecPostgresSyncDriver(native)
    try:
        result = driver.execute_stack(
            StatementStack().push_execute_many("INSERT INTO stack_items VALUES (?)", [(7,), (9,)])
        )
        assert result[0].rows_affected == 2
        assert [sql for sql, _, _ in cluster.recorded_queries] == ["INSERT INTO stack_items VALUES ($1)"] * 2
        assert [list(params) for _, params, _ in cluster.recorded_queries] == [[7], [9]]
        assert cluster._conn.execute("SELECT id FROM stack_items ORDER BY id").fetchall() == [(7,), (9,)]
    finally:
        native.close()


@pytest.mark.parametrize("override_config", [False, True])
async def test_sqlspec_async_batch_stack_compiles_native_binds(override_config: bool) -> None:
    """Async batch stack parameters compile to native numeric binds or the explicit override."""
    if override_config:
        port = _AsyncNativeBindConnection()
        driver = SQLSpecPostgresAsyncDriver(port)
        config: StatementConfig | None = StatementConfig(dialect="postgres")
        try:
            result = await driver.execute_stack(
                StatementStack().push_execute_many(
                    "INSERT INTO stack_items VALUES (?)", [(7,), (9,)], statement_config=config
                )
            )
            assert result[0].rows_affected == 2
            assert [sql for sql, _ in port.calls] == ["INSERT INTO stack_items VALUES (?)"] * 2
            assert [list(params) for _, params in port.calls] == [[7], [9]]
            assert port.raw.execute("SELECT id FROM stack_items ORDER BY id").fetchall() == [(7,), (9,)]
        finally:
            await port.close()
        return

    cluster = FakePostgresCluster()
    cluster._conn.execute("CREATE TABLE stack_items (id INTEGER)")
    native = AsyncPostgreSQLDriver(
        PostgreSQLConfig(dsn="postgresql://localhost/db"),
        pool=FakeAsyncPostgresPool(cluster),
    )
    driver = SQLSpecPostgresAsyncDriver(native)
    try:
        result = await driver.execute_stack(
            StatementStack().push_execute_many("INSERT INTO stack_items VALUES (?)", [(7,), (9,)])
        )
        assert result[0].rows_affected == 2
        assert [sql for sql, _, _ in cluster.recorded_queries] == ["INSERT INTO stack_items VALUES ($1)"] * 2
        assert [list(params) for _, params, _ in cluster.recorded_queries] == [[7], [9]]
        assert cluster._conn.execute("SELECT id FROM stack_items ORDER BY id").fetchall() == [(7,), (9,)]
    finally:
        await native.close()


@pytest.mark.parametrize("sql_object", [False, True])
def test_sqlspec_batch_stack_applies_filters(sql_object: bool) -> None:
    """Batch filters constrain actual database updates for strings and existing SQL objects."""
    native = _SyncPipelinePort()
    native.execute("CREATE TABLE stack_items (id INTEGER)")
    native.execute_many("INSERT INTO stack_items VALUES (?)", [(None,), (1,)])
    driver = SQLiteSyncDriver(native)
    statement = SQL("UPDATE stack_items SET id = ?") if sql_object else "UPDATE stack_items SET id = ?"
    try:
        result = driver.execute_stack(StatementStack().push_execute_many(statement, [(7,), (9,)], NullFilter("id")))
        assert result[0].rows_affected == 1
        assert native.select("SELECT id FROM stack_items ORDER BY id") == [{"id": 1}, {"id": 7}]
        assert native.pipeline_calls == 0
    finally:
        native.close()


@pytest.mark.parametrize("sql_object", [False, True])
async def test_sqlspec_async_batch_stack_applies_filters(sql_object: bool) -> None:
    """Async batch filters preserve row scope when normalizing batched parameters."""
    native = _AsyncPipelinePort()
    await native.execute("CREATE TABLE stack_items (id INTEGER)")
    await native.execute_many("INSERT INTO stack_items VALUES (?)", [(None,), (1,)])
    driver = SQLiteAsyncDriver(native)
    statement = SQL("UPDATE stack_items SET id = ?") if sql_object else "UPDATE stack_items SET id = ?"
    try:
        result = await driver.execute_stack(
            StatementStack().push_execute_many(statement, [(7,), (9,)], NullFilter("id"))
        )
        assert result[0].rows_affected == 1
        assert await native.select("SELECT id FROM stack_items ORDER BY id") == [{"id": 1}, {"id": 7}]
        assert native.pipeline_calls == 0
    finally:
        await native.close()


class _RecordingBaseDataDictionary:
    def __init__(
        self,
        *,
        tables: list[dict[str, Any]] | None = None,
        indexes: list[dict[str, Any]] | None = None,
        columns: dict[str, list[dict[str, Any]]] | None = None,
        version: VersionInfo | None = None,
    ) -> None:
        self.tables: list[dict[str, Any]] = list(tables or [])
        self.indexes: list[dict[str, Any]] = list(indexes or [])
        self.columns: dict[str, list[dict[str, Any]]] = dict(columns or {})
        self.version = version or VersionInfo(23, 0, 0)
        self.calls: list[tuple[str, Any]] = []

    def _get_tables(self, schema: str | None = None) -> list[dict[str, Any]]:
        self.calls.append(("get_tables", schema))
        return list(self.tables)

    def _get_columns(self, table: str, schema: str | None = None) -> list[dict[str, Any]]:
        self.calls.append(("get_columns", (table, schema)))
        return list(self.columns.get(table, []))

    def _get_indexes(self, table: str, schema: str | None = None) -> list[dict[str, Any]]:
        self.calls.append(("get_indexes", (table, schema)))
        return list(self.indexes)

    def _get_version(self) -> VersionInfo:
        self.calls.append(("get_version", None))
        return self.version


class _RecordingMigrationDataDictionary(_RecordingBaseDataDictionary):
    def get_tables(self, _driver: Any, *, schema: str | None = None) -> list[dict[str, Any]]:
        return self._get_tables(schema)

    def get_columns(self, _driver: Any, table: str, *, schema: str | None = None) -> list[dict[str, Any]]:
        return self._get_columns(table, schema)

    def get_indexes(self, _driver: Any, *, table: str, schema: str | None = None) -> list[dict[str, Any]]:
        return self._get_indexes(table, schema)

    def get_version(self, _driver: Any) -> VersionInfo:
        return self._get_version()


class _RecordingAsyncMigrationDataDictionary(_RecordingBaseDataDictionary):
    async def get_tables(self, _driver: Any, *, schema: str | None = None) -> list[dict[str, Any]]:
        return self._get_tables(schema)

    async def get_columns(self, _driver: Any, table: str, *, schema: str | None = None) -> list[dict[str, Any]]:
        return self._get_columns(table, schema)

    async def get_indexes(self, _driver: Any, *, table: str, schema: str | None = None) -> list[dict[str, Any]]:
        return self._get_indexes(table, schema)

    async def get_version(self, _driver: Any) -> VersionInfo:
        return self._get_version()


class _RecordingSyncMigrationDriver(SyncDriverAdapterBase):
    def __init__(
        self,
        data_dictionary: _RecordingMigrationDataDictionary | None = None,
        *,
        select_rows: dict[str, list[Any]] | None = None,
        execute_error: Exception | None = None,
    ) -> None:
        super().__init__(connection=None, statement_config=StatementConfig())
        self._data_dictionary = data_dictionary or _RecordingMigrationDataDictionary()
        self.scripts: list[str] = []
        self.executed: list[tuple[str, Any]] = []
        self.selects: list[tuple[str, Any]] = []
        self._select_rows = dict(select_rows or {})
        self._execute_error = execute_error

    @property
    def data_dictionary(self) -> Any:
        return self._data_dictionary

    def begin(self) -> None:
        return None

    def commit(self) -> None:
        return None

    def rollback(self) -> None:
        return None

    def dispatch_execute(self, cursor: Any, statement: Any) -> Any:
        _ = (cursor, statement)
        raise NotImplementedError

    def dispatch_execute_many(self, cursor: Any, statement: Any) -> Any:
        _ = (cursor, statement)
        raise NotImplementedError

    def dispatch_special_handling(self, cursor: Any, statement: Any) -> Any:
        _ = (cursor, statement)
        return None

    def handle_database_exceptions(self) -> Any:
        raise NotImplementedError

    def with_cursor(self, connection: Any) -> Any:
        _ = connection
        raise NotImplementedError

    def execute_script(self, sql_text: Any, /, *parameters: Any, **kwargs: Any) -> Any:
        _ = (parameters, kwargs)
        self.scripts.append(str(sql_text))

    def execute(self, sql_text: Any, /, *parameters: Any, **kwargs: Any) -> Any:
        _ = kwargs
        param_arg = parameters[0] if parameters else None
        self.executed.append((str(sql_text), param_arg))
        if self._execute_error is not None:
            raise self._execute_error

    def select(self, sql_text: Any, /, *parameters: Any, **kwargs: Any) -> Any:
        _ = kwargs
        param_arg = parameters[0] if parameters else None
        sql_str = str(sql_text)
        self.selects.append((sql_str, param_arg))
        for marker, rows in self._select_rows.items():
            if marker in sql_str:
                return list(rows)
        return []


class _RecordingAsyncMigrationDriver(AsyncDriverAdapterBase):
    def __init__(
        self,
        data_dictionary: _RecordingAsyncMigrationDataDictionary | None = None,
        *,
        select_rows: dict[str, list[Any]] | None = None,
        execute_error: Exception | None = None,
    ) -> None:
        super().__init__(connection=None, statement_config=StatementConfig())
        self._data_dictionary = data_dictionary or _RecordingAsyncMigrationDataDictionary()
        self.scripts: list[str] = []
        self.executed: list[tuple[str, Any]] = []
        self.selects: list[tuple[str, Any]] = []
        self._select_rows = dict(select_rows or {})
        self._execute_error = execute_error

    @property
    def data_dictionary(self) -> Any:
        return self._data_dictionary

    async def begin(self) -> None:
        return None

    async def commit(self) -> None:
        return None

    async def rollback(self) -> None:
        return None

    async def dispatch_execute(self, cursor: Any, statement: Any) -> Any:
        _ = (cursor, statement)
        raise NotImplementedError

    async def dispatch_execute_many(self, cursor: Any, statement: Any) -> Any:
        _ = (cursor, statement)
        raise NotImplementedError

    async def dispatch_special_handling(self, cursor: Any, statement: Any) -> Any:
        _ = (cursor, statement)
        return None

    def handle_database_exceptions(self) -> Any:
        raise NotImplementedError

    def with_cursor(self, connection: Any) -> Any:
        _ = connection
        raise NotImplementedError

    async def execute_script(self, sql_text: Any, /, *parameters: Any, **kwargs: Any) -> Any:
        _ = (parameters, kwargs)
        self.scripts.append(str(sql_text))

    async def execute(self, sql_text: Any, /, *parameters: Any, **kwargs: Any) -> Any:
        _ = kwargs
        param_arg = parameters[0] if parameters else None
        self.executed.append((str(sql_text), param_arg))
        if self._execute_error is not None:
            raise self._execute_error

    async def select(self, sql_text: Any, /, *parameters: Any, **kwargs: Any) -> Any:
        _ = kwargs
        param_arg = parameters[0] if parameters else None
        sql_str = str(sql_text)
        self.selects.append((sql_str, param_arg))
        for marker, rows in self._select_rows.items():
            if marker in sql_str:
                return list(rows)
        return []


@pytest.mark.parametrize(
    ("engine", "is_async"),
    [
        ("postgres", False),
        ("postgres", True),
        ("oracle", False),
        ("oracle", True),
    ],
)
async def test_postgres_and_oracle_reconcile_roundtrip_sync_and_async(engine: str, is_async: bool) -> None:
    """Verify reconcile() and downgrade()/down() round-trips across Litestar and Events."""
    reconciler = postgres_reconcile if engine == "postgres" else oracle_reconcile

    def _make_cfg(ext_cfg: dict[str, Any]) -> Any:
        if engine == "postgres":
            return (
                PostgresAsyncConfig(dsn="postgresql://localhost:5432/app", share_pool=False, extension_config=ext_cfg)
                if is_async
                else PostgresSyncConfig(
                    dsn="postgresql://localhost:5432/app", share_pool=False, extension_config=ext_cfg
                )
            )
        return (
            OracleAsyncConfig(
                dsn="oracle://scott:tiger@localhost:1521/FREEPDB1", share_pool=False, extension_config=ext_cfg
            )
            if is_async
            else OracleSyncConfig(
                dsn="oracle://scott:tiger@localhost:1521/FREEPDB1", share_pool=False, extension_config=ext_cfg
            )
        )

    def _make_driver(
        dd: _RecordingMigrationDataDictionary | None = None,
        *,
        select_rows: dict[str, list[Any]] | None = None,
        execute_error: Exception | None = None,
    ) -> Any:
        if is_async:
            async_dd = _RecordingAsyncMigrationDataDictionary(
                tables=dd.tables if dd else None,
                indexes=dd.indexes if dd else None,
                columns=dd.columns if dd else None,
                version=dd.version if dd else None,
            )
            return _RecordingAsyncMigrationDriver(async_dd, select_rows=select_rows, execute_error=execute_error)
        return _RecordingSyncMigrationDriver(dd, select_rows=select_rows, execute_error=execute_error)

    async def _run(fn: Any, ctx: MigrationContext) -> None:
        res = fn(ctx)
        if is_async:
            assert res is not None
            await res
        else:
            assert res is None

    ls_cfg = _make_cfg({"litestar": {"session_table": "custom_sessions"}})
    ls_driver = _make_driver()
    await _run(reconciler.reconcile, MigrationContext(config=ls_cfg, driver=ls_driver))
    assert any("CREATE TABLE" in stmt and "custom_sessions" in stmt for stmt in ls_driver.scripts)
    assert any("expires_at" in stmt for stmt in ls_driver.scripts)

    ls_existing_dd = _RecordingMigrationDataDictionary(
        tables=[{"table_name": "custom_sessions"}],
        columns={
            "custom_sessions": [
                {"column_name": "session_id"},
                {"column_name": "data"},
                {"column_name": "expires_at"},
                {"column_name": "created_at"},
                {"column_name": "updated_at"},
            ]
        },
        indexes=[
            {
                "table_name": "custom_sessions",
                "index_name": ("idx_custom_sessions_expires_at" if engine == "postgres" else "idx_custom_sessions_exp"),
            }
        ],
    )
    ls_noop_driver = _make_driver(ls_existing_dd)
    await _run(reconciler.reconcile, MigrationContext(config=ls_cfg, driver=ls_noop_driver))
    assert ls_noop_driver.scripts == []

    await _run(reconciler.down, MigrationContext(config=ls_cfg, driver=ls_driver))
    assert any("DROP INDEX" in stmt for stmt in ls_driver.scripts)
    assert any("DROP TABLE" in stmt and "custom_sessions" in stmt for stmt in ls_driver.scripts)

    if engine == "postgres":
        notify_cfg = _make_cfg({"events": {"backend": "notify"}})
        notify_driver = _make_driver()
        await _run(reconciler.reconcile, MigrationContext(config=notify_cfg, driver=notify_driver))
        assert notify_driver.scripts == []

        ev_cfg = _make_cfg({"events": {"backend": "notify_queue", "queue_table": "vtb_events"}})
        ev_driver = _make_driver()
        await _run(reconciler.reconcile, MigrationContext(config=ev_cfg, driver=ev_driver))
        assert any("CREATE TABLE" in stmt and "vtb_events" in stmt for stmt in ev_driver.scripts)
        assert any("WHERE status = 'pending'" in stmt for stmt in ev_driver.scripts)
        await _run(reconciler.downgrade, MigrationContext(config=ev_cfg, driver=ev_driver))
        assert any("DROP TABLE" in stmt and "vtb_events" in stmt for stmt in ev_driver.scripts)
    else:
        aq_cfg = _make_cfg({"events": {"backend": "aq", "aq_queue": "vtb_aq_q"}})
        aq_driver = _make_driver()
        await _run(reconciler.reconcile, MigrationContext(config=aq_cfg, driver=aq_driver))
        assert any("CREATE TABLE" in stmt and "sqlspec_event_queue" in stmt for stmt in aq_driver.scripts)
        assert any("CREATE_QUEUE_TABLE" in sql_text for sql_text, _ in aq_driver.executed)
        assert any("CREATE_QUEUE(" in sql_text for sql_text, _ in aq_driver.executed)
        assert any("START_QUEUE(" in sql_text for sql_text, _ in aq_driver.executed)

        txq_cfg = _make_cfg({"events": {"backend": "txeventq", "aq_queue": "vtb_txq"}})
        txq_driver = _make_driver()
        await _run(reconciler.reconcile, MigrationContext(config=txq_cfg, driver=txq_driver))
        assert any("CREATE_TRANSACTIONAL_EVENT_QUEUE" in sql_text for sql_text, _ in txq_driver.executed)

        no_create_cfg = _make_cfg({"events": {"backend": "aq", "aq_queue": "vtb_aq_q", "create_schema": False}})
        existing_ev_dd = _RecordingMigrationDataDictionary(
            tables=[{"table_name": "sqlspec_event_queue"}],
            columns={
                "sqlspec_event_queue": [
                    {"column_name": "event_id"},
                    {"column_name": "channel"},
                    {"column_name": "payload_json"},
                    {"column_name": "metadata_json"},
                    {"column_name": "status"},
                    {"column_name": "available_at"},
                    {"column_name": "lease_expires_at"},
                    {"column_name": "attempts"},
                    {"column_name": "created_at"},
                ]
            },
            indexes=[{"table_name": "sqlspec_event_queue", "index_name": "idx_sqlspec_event_queue_ch_st"}],
        )
        with pytest.raises(MigrationError, match="create_schema=False"):
            await _run(
                reconciler.reconcile, MigrationContext(config=no_create_cfg, driver=_make_driver(existing_ev_dd))
            )

        priv_driver = _make_driver(execute_error=RuntimeError("ORA-01031: insufficient privileges"))
        with pytest.raises(MigrationError, match="DBMS_AQADM"):
            await _run(reconciler.reconcile, MigrationContext(config=aq_cfg, driver=priv_driver))


@pytest.mark.parametrize("engine", ["postgres", "oracle"])
def test_reconcile_module_isolation_and_error_semantics(engine: str) -> None:
    """Importing reconcile.py stays lazy on Litestar until reconciled and validates MigrationContext inputs."""
    cfg_cls_name = "PostgresSyncConfig" if engine == "postgres" else "OracleSyncConfig"
    dsn_literal = repr(
        "postgresql://localhost:5432/app" if engine == "postgres" else "oracle://scott:tiger@localhost:1521/FREEPDB1"
    )
    probe_script = (
        "import sys\n"
        f"import vertebra.extensions.sqlspec.adapters.{engine}.reconcile as rec\n"
        "from sqlspec.core import StatementConfig\n"
        "from sqlspec.driver import SyncDriverAdapterBase\n"
        "from sqlspec.migrations.context import MigrationContext\n"
        f"from vertebra.extensions.sqlspec.adapters.{engine} import {cfg_cls_name}\n"
        "assert 'litestar' not in sys.modules\n"
        "class _DD:\n"
        "    def get_tables(self, _d, *, schema=None): return []\n"
        "    def get_columns(self, _d, _t, *, schema=None): return []\n"
        "    def get_indexes(self, _d, *, table, schema=None): return []\n"
        "    def get_version(self, _d): return None\n"
        "class _Drv(SyncDriverAdapterBase):\n"
        "    def __init__(self):\n"
        "        super().__init__(connection=None, statement_config=StatementConfig())\n"
        "        self._dd = _DD()\n"
        "    @property\n"
        "    def data_dictionary(self): return self._dd\n"
        "    def begin(self): pass\n"
        "    def commit(self): pass\n"
        "    def rollback(self): pass\n"
        "    def dispatch_execute(self, _c, _s): raise NotImplementedError\n"
        "    def dispatch_execute_many(self, _c, _s): raise NotImplementedError\n"
        "    def dispatch_special_handling(self, _c, _s): return None\n"
        "    def handle_database_exceptions(self): raise NotImplementedError\n"
        "    def with_cursor(self, _c): raise NotImplementedError\n"
        "    def execute_script(self, _s): pass\n"
        "    def execute(self, _s, _p=None): pass\n"
        "    def select(self, _s, _p=None): return []\n"
        f"cfg = {cfg_cls_name}(dsn={dsn_literal}, share_pool=False, extension_config={{'events': {{'backend': 'poll_queue'}}}})\n"
        "rec.reconcile(MigrationContext(config=cfg, driver=_Drv()))\n"
        "assert 'litestar' not in sys.modules\n"
        "print('ISOLATED_OK')\n"
    )
    proc = subprocess.run(
        [sys.executable, "-c", probe_script],
        check=True,
        capture_output=True,
        text=True,
    )
    assert "ISOLATED_OK" in proc.stdout

    reconciler = postgres_reconcile if engine == "postgres" else oracle_reconcile
    sync_driver = _RecordingSyncMigrationDriver()
    async_driver = _RecordingAsyncMigrationDriver()

    with pytest.raises(MigrationError, match="context.config"):
        reconciler.reconcile(MigrationContext(config=None, driver=cast("Any", sync_driver)))

    sync_cfg: Any = (
        PostgresSyncConfig(dsn="postgresql://localhost:5432/app", share_pool=False)
        if engine == "postgres"
        else OracleSyncConfig(dsn="oracle://scott:tiger@localhost:1521/FREEPDB1", share_pool=False)
    )
    async_cfg: Any = (
        PostgresAsyncConfig(dsn="postgresql://localhost:5432/app", share_pool=False)
        if engine == "postgres"
        else OracleAsyncConfig(dsn="oracle://scott:tiger@localhost:1521/FREEPDB1", share_pool=False)
    )

    with pytest.raises(MigrationError, match="context.driver"):
        reconciler.reconcile(MigrationContext(config=sync_cfg, driver=None))

    with pytest.raises(MigrationError, match="sync-async mismatch"):
        reconciler.reconcile(MigrationContext(config=sync_cfg, driver=cast("Any", async_driver)))

    with pytest.raises(MigrationError, match="sync-async mismatch"):
        reconciler.reconcile(MigrationContext(config=async_cfg, driver=cast("Any", sync_driver)))

    with pytest.raises(MigrationError, match="migration_mode"):
        reconciler.reconcile(
            MigrationContext(
                config=sync_cfg,
                driver=cast("Any", sync_driver),
                extension_config={"litestar": {"migration_mode": "invalid_mode"}},
            )
        )


@pytest.mark.parametrize(
    ("engine", "use_path_spec"),
    [
        ("postgres", False),
        ("postgres", True),
        ("oracle", False),
        ("oracle", True),
    ],
)
def test_postgres_and_oracle_add_extension_migrations_discovery(engine: str, use_path_spec: bool) -> None:
    """Verify add_extension_migrations discovers and executes adapter reconcile.py for vertebra_* adapters."""
    reconcile_mod = postgres_reconcile if engine == "postgres" else oracle_reconcile
    assert reconcile_mod.__file__ is not None
    spec: str | Path = (
        Path(reconcile_mod.__file__).parent if use_path_spec else f"vertebra.extensions.sqlspec:adapters/{engine}"
    )
    cfg: Any = (
        PostgresSyncConfig(dsn="postgresql://localhost:5432/app", share_pool=False)
        if engine == "postgres"
        else OracleSyncConfig(dsn="oracle://scott:tiger@localhost:1521/FREEPDB1", share_pool=False)
    )
    cfg.add_extension_migrations("litestar", spec, settings={"session_table": "discovered_sessions"})
    cfg.add_extension_migrations("events", spec, settings={"backend": "poll_queue", "queue_table": "discovered_events"})

    commands = cfg.get_migration_commands()
    reconciler_names = [desc.name for desc in commands.extension_reconcilers]
    assert reconciler_names == ["litestar", "events"]

    driver = _RecordingSyncMigrationDriver()
    for desc in commands.extension_reconcilers:
        up_fn = load_reconcile_callable(desc.module_path, extension_name=desc.name)
        down_fn = load_reconcile_downgrade_callable(desc.module_path, extension_name=desc.name)
        assert callable(down_fn)
        ctx = MigrationContext.from_config(cfg)
        ctx.driver = cast("Any", driver)
        ctx.extension_config = dict(cfg.extension_config[desc.name])
        assert up_fn(ctx) is None
        assert down_fn(ctx) is None

    assert any("discovered_sessions" in stmt for stmt in driver.scripts)
    assert any("discovered_events" in stmt for stmt in driver.scripts)


def test_reconcile_runner_merges_nested_ctx_ext_override() -> None:
    """Verify _resolve_extension_targets merges nested ctx_ext[runner_ext] overrides and validates mappings."""
    from vertebra.extensions.sqlspec.reconcile import AdapterReconcilerSpec, _resolve_extension_targets

    cfg = PostgresSyncConfig(
        dsn="postgresql://localhost:5432/app",
        share_pool=False,
        extension_config={"litestar": {"session_table": "base_sessions", "manage_schema": True}},
    )
    runner_module = "_sqlspec_reconcile_litestar_" + ("a" * 32)
    spec = AdapterReconcilerSpec(
        label="PostgreSQL",
        supported_adapters=frozenset({"vertebra_postgres", "postgres"}),
        litestar_module="vertebra.extensions.sqlspec.adapters.postgres.litestar",
        litestar_class="PostgresLitestarStore",
        events_module="vertebra.extensions.sqlspec.adapters.postgres.events",
        events_class="PostgresEventQueueStore",
        fallback_extension_name="postgres",
    )

    ctx = MigrationContext(
        config=cfg,
        driver=cast("Any", _RecordingSyncMigrationDriver()),
        extension_config={"litestar": {"manage_schema": False}},
    )
    targets = _resolve_extension_targets(spec, ctx, cfg, module_name=runner_module)
    assert targets == [("litestar", {"session_table": "base_sessions", "manage_schema": False})]

    versioned_ctx = MigrationContext(
        config=cfg,
        driver=cast("Any", _RecordingSyncMigrationDriver()),
        extension_config={"litestar": {"migration_mode": "versioned"}},
    )
    assert _resolve_extension_targets(spec, versioned_ctx, cfg, module_name=runner_module) == []

    bad_ctx = MigrationContext(
        config=cfg,
        driver=cast("Any", _RecordingSyncMigrationDriver()),
        extension_config=cast("Any", {"litestar": "not-a-mapping"}),
    )
    with pytest.raises(MigrationError, match="must be a mapping"):
        _resolve_extension_targets(spec, bad_ctx, cfg, module_name=runner_module)


def test_all_twelve_litestar_stores_preformat_sql_without_per_call_table_ref(monkeypatch: pytest.MonkeyPatch) -> None:
    """All 12 adapter Litestar stores pre-format SQL in __init__ and reuse cached strings per query."""
    from datetime import UTC, datetime

    from vertebra.extensions.sqlspec.adapters.bigquery.litestar import BigQueryLitestarStore
    from vertebra.extensions.sqlspec.adapters.databricks.litestar import DatabricksLitestarStore
    from vertebra.extensions.sqlspec.adapters.datafusion.litestar import DataFusionLitestarStore
    from vertebra.extensions.sqlspec.adapters.db2.litestar import DB2LitestarStore
    from vertebra.extensions.sqlspec.adapters.duckdb.litestar import DuckDBLitestarStore
    from vertebra.extensions.sqlspec.adapters.mssql.litestar import MSSQLLitestarStore
    from vertebra.extensions.sqlspec.adapters.mysql.litestar import MySQLLitestarStore
    from vertebra.extensions.sqlspec.adapters.oracle.litestar import OracleLitestarStore
    from vertebra.extensions.sqlspec.adapters.postgres import litestar as pg_litestar
    from vertebra.extensions.sqlspec.adapters.postgres.litestar import PostgresLitestarStore
    from vertebra.extensions.sqlspec.adapters.spanner.litestar import SpannerLitestarStore
    from vertebra.extensions.sqlspec.adapters.sqlite.litestar import SQLiteLitestarStore
    from vertebra.extensions.sqlspec.adapters.sybase.litestar import SybaseLitestarStore

    class _Cfg:
        is_async = False

        def __init__(self, *, dialect: str = "postgres", dataset: str | None = None) -> None:
            self.dialect = dialect
            self.spanner_dialect = "googlesql" if dialect == "spanner" else None
            self.dataset = dataset
            self.connection_config = {"dataset": dataset} if dataset else {}
            self.extension_config = {"litestar": {"session_table": "app_sessions"}}

    pg_calls = 0
    real_pg_table_ref = cast("Any", pg_litestar).pg_table_ref

    def _counting_pg_table_ref(name: str) -> str:
        nonlocal pg_calls
        pg_calls += 1
        return cast("str", real_pg_table_ref(name))

    monkeypatch.setattr(pg_litestar, "pg_table_ref", _counting_pg_table_ref)

    stores: list[Any] = [
        PostgresLitestarStore(_Cfg(dialect="postgres")),
        SQLiteLitestarStore(_Cfg(dialect="sqlite")),
        MySQLLitestarStore(_Cfg(dialect="mysql")),
        DuckDBLitestarStore(_Cfg(dialect="duckdb")),
        BigQueryLitestarStore(_Cfg(dialect="bigquery", dataset="analytics")),
        DatabricksLitestarStore(_Cfg(dialect="databricks")),
        DataFusionLitestarStore(_Cfg(dialect="datafusion")),
        DB2LitestarStore(_Cfg(dialect="db2")),
        MSSQLLitestarStore(_Cfg(dialect="tsql")),
        OracleLitestarStore(_Cfg(dialect="oracle")),
        SpannerLitestarStore(_Cfg(dialect="spanner")),
        SybaseLitestarStore(_Cfg(dialect="sybase")),
    ]
    assert pg_calls == 1

    now = datetime(2026, 12, 20, 0, 0, tzinfo=UTC)
    for store in stores:
        get_a, _ = store._get_query("k1")
        get_b, _ = store._get_query("k2")
        set_a, _ = store._set_query("k1", b"v", store._encode_expires_at(now))
        set_b, _ = store._set_query("k2", b"w", store._encode_expires_at(now))
        del_a, _ = store._delete_query("k1")
        del_b, _ = store._delete_query("k2")
        exp_a, _ = store._delete_expired_query(now)
        exp_b, _ = store._delete_expired_query(now)
        assert get_a is get_b
        assert set_a is set_b
        assert del_a is del_b
        assert exp_a is exp_b
    assert pg_calls == 1


def test_sqlspec_store_preformats_dialect_sql_and_caches_session_kwarg_probe() -> None:
    """SQLSpecStore pre-formats DDL and query SQL in __init__ and caches Spanner session kwarg probes."""
    from datetime import UTC, datetime

    from vertebra.extensions.sqlspec.store import SQLSpecStore, _fn_accepts_session_kwargs

    class _FakeSpannerConfig:
        is_async = False
        spanner_dialect = "googlesql"

        def provide_session(self, *, transaction: bool = False, read_only: bool = False) -> Any:
            return (transaction, read_only)

    _fn_accepts_session_kwargs.cache_clear()
    store_a = SQLSpecStore(_FakeSpannerConfig(), table_name="kv_cache")
    store_b = SQLSpecStore(_FakeSpannerConfig(), table_name="kv_cache")
    assert store_a.ddl() is store_a.ddl()
    assert store_a.drop_ddl() is store_a.drop_ddl()
    now = datetime(2026, 12, 20, 0, 0, tzinfo=UTC)
    assert store_a._get_query("a", now)[0] is store_a._get_query("b", now)[0]
    assert store_a._set_query("a", b"1", None)[0] is store_a._set_query("b", b"2", None)[0]
    assert store_a._delete_query("a")[0] is store_a._delete_query("b")[0]
    assert store_a._supports_spanner_session_kwargs is True
    assert store_b._supports_spanner_session_kwargs is True
    assert _fn_accepts_session_kwargs.cache_info().hits >= 1
