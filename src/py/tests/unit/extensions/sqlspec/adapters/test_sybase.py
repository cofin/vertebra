"""Unit tests for Vertebra SQLSpec SAP ASE / Sybase adapter."""

from datetime import UTC, datetime, timedelta, timezone
from typing import Any, cast

import pytest
from sqlspec.core import ParameterStyle
from sqlspec.exceptions import (
    CheckViolationError,
    DatabaseConnectionError,
    DeadlockError,
    DialectNotSupportedError,
    ForeignKeyViolationError,
    NotFoundError,
    NotNullViolationError,
    OperationalError,
    OperationCancelledError,
    PermissionDeniedError,
    QueryTimeoutError,
    SerializationConflictError,
    SQLParsingError,
    SQLSpecError,
    TransactionError,
    UniqueViolationError,
)

from tests.unit.extensions.sqlspec.adapters._doubles import RecordingAsyncConn, RecordingSyncConn
from vertebra._vertebra import ConnectionFailure as NativeConnectionFailure
from vertebra._vertebra import NotFoundError as NativeNotFoundError
from vertebra._vertebra import NotSupportedError as NativeNotSupportedError
from vertebra._vertebra import QueryCancelledError as NativeQueryCancelledError
from vertebra._vertebra import SerializationFailure as NativeSerializationFailure
from vertebra.db.adapters.sybase import AsyncSybaseDriver, SybaseConfig, SyncSybaseDriver
from vertebra.extensions.sqlspec.adapters.sybase._typing import (
    SybaseAsyncConnectionContext,
    SybaseAsyncSessionContext,
    SybaseConnectionParams,
    SybaseDriverFeatures,
    SybasePoolParams,
    SybaseSyncConnectionContext,
    SybaseSyncSessionContext,
)
from vertebra.extensions.sqlspec.adapters.sybase.config import SybaseAsyncConfig, SybaseSyncConfig
from vertebra.extensions.sqlspec.adapters.sybase.core import (
    SYBASE_TABLE_NOT_FOUND_ERROR,
    build_connection_config,
    build_statement_config,
    default_statement_config,
    driver_profile,
    escape_sql_literal,
    extract_sybase_error_number,
    is_sybase_table_missing,
    map_sybase_exception,
    quote_bracket_identifier,
    rewrite_sybase_placeholders,
    split_schema_and_table,
    sybase_ensure_utc,
    sybase_row_value,
    sybase_table_ref,
)
from vertebra.extensions.sqlspec.adapters.sybase.data_dictionary import (
    SybaseAsyncDataDictionary,
    SybaseSyncDataDictionary,
    SybaseVersionInfo,
    _rewrite_sybase_cross_joins,
)
from vertebra.extensions.sqlspec.adapters.sybase.driver import SybaseAsyncDriver, SybaseSyncDriver
from vertebra.typing import ImproperConfigurationError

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

    async def _do_reset_session(self) -> None:
        self.reset_calls += 1
        if self._fail_reset:
            msg = "async reset hook failed"
            raise RuntimeError(msg)

    async def ping(self) -> bool:
        self.ping_count += 1
        return True

    async def rollback(self) -> None:
        if self._fail_rollback:
            msg = "async rollback failed"
            raise RuntimeError(msg)
        await super().rollback()

    async def execute(self, sql: str, parameters: Any = None, **kwargs: Any) -> int:
        if self._fail_reset and sql == "SET ROWCOUNT 0":
            msg = "async reset sql failed"
            raise RuntimeError(msg)
        return await super().execute(sql, parameters, **kwargs)


class _NativeSavepointSyncConn(RecordingSyncConn):
    """Sync connection double exposing native savepoint hook methods."""

    def __init__(self) -> None:
        super().__init__()
        self.savepoint_events: list[tuple[str, str]] = []

    def savepoint(self, name: str) -> None:
        self.savepoint_events.append(("savepoint", name))

    def release_savepoint(self, name: str) -> None:
        self.savepoint_events.append(("release_savepoint", name))

    def rollback_to_savepoint(self, name: str) -> None:
        self.savepoint_events.append(("rollback_to_savepoint", name))


class _NativeSavepointAsyncConn(RecordingAsyncConn):
    """Async connection double exposing native savepoint hook methods."""

    def __init__(self) -> None:
        super().__init__()
        self.savepoint_events: list[tuple[str, str]] = []

    async def savepoint(self, name: str) -> None:
        self.savepoint_events.append(("savepoint", name))

    async def release_savepoint(self, name: str) -> None:
        self.savepoint_events.append(("release_savepoint", name))

    async def rollback_to_savepoint(self, name: str) -> None:
        self.savepoint_events.append(("rollback_to_savepoint", name))


def test_sybase_driver_profile_statement_config_and_placeholders() -> None:
    """Verify driver_profile, StatementConfig codec isolation, and placeholder rewriting."""
    profile = driver_profile()
    assert profile.name == "vertebra_sybase"
    assert profile.default_style == ParameterStyle.QMARK
    assert profile.default_execution_style == ParameterStyle.QMARK
    assert profile.supported_execution_styles == frozenset({ParameterStyle.QMARK})
    assert profile.supported_styles == {
        ParameterStyle.QMARK,
        ParameterStyle.NAMED_COLON,
        ParameterStyle.NAMED_PYFORMAT,
        ParameterStyle.POSITIONAL_PYFORMAT,
    }
    assert profile.default_dialect == "sybase"

    default_a = default_statement_config()
    default_b = default_statement_config()

    def custom_ser(val: Any) -> str:
        return f"custom:{val}"

    custom_cfg = build_statement_config(json_serializer=custom_ser)
    assert default_a.dialect == "sybase"
    assert default_a is not default_b
    assert custom_cfg is not default_a
    assert default_statement_config().parameter_config.json_serializer is not custom_ser
    assert custom_cfg.parameter_config.json_serializer is custom_ser

    rewritten, count = rewrite_sybase_placeholders("SELECT '?' AS q, * FROM items WHERE a = :a AND b = ?")
    assert rewritten == "SELECT '?' AS q, * FROM items WHERE a = ? AND b = ?"
    assert count == 2


def test_sybase_build_connection_config_urls_aliases_broker_and_validation() -> None:
    """Verify build_connection_config handles URLs, aliases, extra flattening, broker, and TLS rules."""
    broker_sentinel = object()
    cfg = build_connection_config(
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

    aliased = build_connection_config(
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

    plain_url = build_connection_config(connection_config={"dsn": "sybase://127.0.0.1:5000/master"})
    assert plain_url.tls_mode == "disable"

    str_pem_cfg = build_connection_config(
        connection_config={
            "host": "ase-host.local",
            "database": "analytics",
            "ca_pem": _DUMMY_PEM.decode("utf-8"),
        }
    )
    assert str_pem_cfg.ca_pem == _DUMMY_PEM

    with pytest.raises(ImproperConfigurationError, match="Unsupported Sybase pool/connection parameter"):
        build_connection_config(connection_config={"nonexistent_option": 123})

    with pytest.raises(ImproperConfigurationError, match="extra"):
        build_connection_config(connection_config={"extra": "not-a-mapping"})

    with pytest.raises(ImproperConfigurationError, match="strict"):
        build_connection_config(connection_config={"tls_profile": "strict", "tls_mode": "disable"})

    with pytest.raises(ImproperConfigurationError, match="mTLS"):
        build_connection_config(connection_config={"client_cert_pem": _DUMMY_PEM})


def test_sybase_identifier_and_value_helpers() -> None:
    """Verify bracket quoting, schema splitting, UTC normalization, and row extraction."""
    assert quote_bracket_identifier("dbo].users") == "[dbo]].users]"
    assert quote_bracket_identifier("[orders]") == "[orders]"
    assert quote_bracket_identifier('"a]]b"') == "[a]]]]b]"
    assert quote_bracket_identifier('[a""b]') == '[a""b]'
    assert quote_bracket_identifier("[a]]b]") == "[a]]b]"
    assert escape_sql_literal("O'Brien") == "O''Brien"
    assert split_schema_and_table("users") == ("dbo", "users")
    assert split_schema_and_table("sales.orders") == ("sales", "orders")
    assert split_schema_and_table("[sales].[orders]") == ("sales", "orders")
    assert sybase_table_ref("sales.orders") == "[sales].[orders]"

    with pytest.raises(ImproperConfigurationError, match="empty"):
        split_schema_and_table("   ")
    with pytest.raises(ValueError, match="at most 2 parts"):
        split_schema_and_table("db.dbo.users")

    naive = datetime(2026, 1, 15, 12, 0, 0)
    assert sybase_ensure_utc(naive) == datetime(2026, 1, 15, 12, 0, 0, tzinfo=UTC)
    offset_dt = datetime(2026, 1, 15, 14, 0, 0, tzinfo=timezone(timedelta(hours=2)))
    assert sybase_ensure_utc(offset_dt) == datetime(2026, 1, 15, 12, 0, 0, tzinfo=UTC)
    assert sybase_ensure_utc("2026-01-15T12:00:00") == datetime(2026, 1, 15, 12, 0, 0, tzinfo=UTC)

    assert sybase_row_value({"ID": 7}, "id", 0) == 7
    assert sybase_row_value((10, 20), "second", 1) == 20
    assert is_sybase_table_missing(RuntimeError(f"Msg {SYBASE_TABLE_NOT_FOUND_ERROR}: items not found")) is True
    assert is_sybase_table_missing(RuntimeError("items not found. Specify owner.objectname")) is True
    assert is_sybase_table_missing(RuntimeError("Msg 102: syntax error")) is False


@pytest.mark.parametrize(
    ("exc", "expected_cls"),
    [
        (SQLSpecError("already mapped"), None),
        (NativeNotSupportedError("unsupported"), DialectNotSupportedError),
        (NativeQueryCancelledError("cancelled"), OperationCancelledError),
        (NativeSerializationFailure("conflict"), SerializationConflictError),
        (NativeConnectionFailure("dropped"), DatabaseConnectionError),
        (NativeNotFoundError("missing"), NotFoundError),
        (RuntimeError("Msg 2601: Cannot insert duplicate key row"), UniqueViolationError),
        (
            RuntimeError("Msg 2601, Level 14: Attempt to insert duplicate key row in VARCHAR(102)"),
            UniqueViolationError,
        ),
        (RuntimeError("(2627, 'Unique constraint violation on VARCHAR(102)')"), UniqueViolationError),
        (RuntimeError("Msg 546: Foreign key constraint failed"), ForeignKeyViolationError),
        (RuntimeError("Msg 547: Dependent foreign key constraint violation"), ForeignKeyViolationError),
        (RuntimeError("Msg 547: CHECK constraint violation on table t"), CheckViolationError),
        (RuntimeError("Msg 548: Check constraint failed"), CheckViolationError),
        (RuntimeError("Msg 233: The column does not allow nulls"), NotNullViolationError),
        (RuntimeError("Msg 515: Attempt to insert NULL value"), NotNullViolationError),
        (RuntimeError("Msg 1205: Your server command encountered a deadlock"), DeadlockError),
        (RuntimeError("Msg 1222: Lock request time out"), QueryTimeoutError),
        (RuntimeError("Msg 12205: Could not acquire a lock"), QueryTimeoutError),
        (RuntimeError("(-2, 'Timeout expired')"), QueryTimeoutError),
        (RuntimeError("Msg 3906: Attempt to begin transaction in database failed"), TransactionError),
        (RuntimeError("Msg 207: Invalid column name 'x'"), NotFoundError),
        (RuntimeError("Msg 208: items not found"), NotFoundError),
        (RuntimeError("Msg 102: Incorrect syntax near 'FROM'"), SQLParsingError),
        (RuntimeError("Msg 105: Unclosed quote"), SQLParsingError),
        (RuntimeError("Msg 156: Incorrect syntax near the keyword"), SQLParsingError),
        (RuntimeError("Msg 11021: Parsing error"), SQLParsingError),
        (RuntimeError("Msg 4002: Login failed"), PermissionDeniedError),
        (RuntimeError("Msg 18456: Login failed for user"), PermissionDeniedError),
        (RuntimeError("Msg 4060: Cannot open database"), DatabaseConnectionError),
        (RuntimeError("Msg 20002: Adaptive Server connection failed"), DatabaseConnectionError),
        (RuntimeError("Msg 20009: Unable to connect"), DatabaseConnectionError),
        (RuntimeError("Msg 1105: Can't allocate space"), OperationalError),
        (RuntimeError("Msg 2762: Command not allowed in multi-statement transaction"), OperationalError),
        (RuntimeError("unrecognized error without code"), None),
    ],
)
def test_sybase_map_exception(exc: BaseException, expected_cls: type[Exception] | None) -> None:
    """Verify native Vertebra and SAP ASE error numbers map to expected SQLSpec exceptions."""
    mapped = map_sybase_exception(exc)
    if expected_cls is None:
        assert mapped is None
    else:
        assert isinstance(mapped, expected_cls)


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


@pytest.mark.anyio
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
def test_sybase_sync_connection_context_rollback_reset_and_error_propagation(with_reset_hook: bool) -> None:
    """Verify SybaseSyncConnectionContext rolls back open transactions, resets sessions, and preserves primary errors."""
    conn = _SyncPingAndResetConn(with_reset_hook=with_reset_hook)
    cfg = SybaseSyncConfig(
        connection_instance=conn,
        driver_features={"reset_session_on_release": True},
    )
    with SybaseSyncConnectionContext(cfg) as acquired:
        assert cast("Any", acquired) is conn
        conn.begin()

    assert "rollback" in conn.tx_events
    if with_reset_hook:
        assert conn.reset_calls == 1
        assert ("execute", "SET ROWCOUNT 0", None) not in conn.calls
    else:
        assert ("execute", "SET ROWCOUNT 0", None) in conn.calls

    failing_conn = _SyncPingAndResetConn(with_reset_hook=with_reset_hook, fail_rollback=True, fail_reset=True)
    failing_cfg = SybaseSyncConfig(
        connection_instance=failing_conn,
        driver_features={"reset_session_on_release": True},
    )
    with pytest.raises(ValueError, match="primary failure") as exc_info, SybaseSyncConnectionContext(failing_cfg):
        failing_conn.begin()
        msg = "primary failure"
        raise ValueError(msg)
    assert exc_info.value.__notes__

    reset_only_conn = _SyncPingAndResetConn(with_reset_hook=with_reset_hook, fail_reset=True)
    reset_only_cfg = SybaseSyncConfig(
        connection_instance=reset_only_conn,
        driver_features={"reset_session_on_release": True},
    )
    with pytest.raises(RuntimeError, match="reset"), SybaseSyncConnectionContext(reset_only_cfg):
        pass


@pytest.mark.anyio
@pytest.mark.parametrize("with_reset_hook", [False, True])
async def test_sybase_async_connection_context_rollback_reset_and_error_propagation(with_reset_hook: bool) -> None:
    """Verify SybaseAsyncConnectionContext rolls back open transactions, resets sessions, and preserves primary errors."""
    conn = _AsyncPingAndResetConn(with_reset_hook=with_reset_hook)
    cfg = SybaseAsyncConfig(
        connection_instance=conn,
        driver_features={"reset_session_on_release": True},
    )
    async with SybaseAsyncConnectionContext(cfg) as acquired:
        assert cast("Any", acquired) is conn
        await conn.begin()

    assert "rollback" in conn.tx_events
    if with_reset_hook:
        assert conn.reset_calls == 1
        assert ("execute", "SET ROWCOUNT 0", None) not in conn.calls
    else:
        assert ("execute", "SET ROWCOUNT 0", None) in conn.calls

    failing_conn = _AsyncPingAndResetConn(with_reset_hook=with_reset_hook, fail_rollback=True, fail_reset=True)
    failing_cfg = SybaseAsyncConfig(
        connection_instance=failing_conn,
        driver_features={"reset_session_on_release": True},
    )
    with pytest.raises(ValueError, match="async primary") as exc_info:
        async with SybaseAsyncConnectionContext(failing_cfg):
            await failing_conn.begin()
            msg = "async primary"
            raise ValueError(msg)
    assert exc_info.value.__notes__


def test_sybase_sync_driver_queries_transactions_savepoints_and_errors() -> None:
    """Verify SybaseSyncDriver executes queries, transactions, ASE savepoints, and exception mapping."""
    conn = RecordingSyncConn(rows=[{"id": 1, "name": "alpha"}], columns=["id", "name"])
    driver = SybaseSyncDriver(conn)
    assert driver.dialect == "sybase"
    assert isinstance(driver.data_dictionary, SybaseSyncDataDictionary)

    row = driver.select_one("SELECT id, name FROM users WHERE id = ?", 1)
    assert row == {"id": 1, "name": "alpha"}

    many_res = driver.execute_many("INSERT INTO users (id, name) VALUES (?, ?)", [(2, "beta"), (3, "gamma")])
    assert many_res.rows_affected == 2

    driver.begin()
    driver.create_savepoint("sp_one")
    driver.release_savepoint("sp_one")
    driver.rollback_to_savepoint("sp_one")
    driver.commit()
    driver.begin()
    driver.rollback()
    assert conn.tx_events == ["begin", "commit", "begin", "rollback"]
    assert ("execute", "SAVE TRANSACTION sp_one", None) in conn.calls
    assert ("execute", "ROLLBACK TRANSACTION sp_one", None) in conn.calls

    with pytest.raises(SQLSpecError):
        driver.create_savepoint("bad name; DROP TABLE users")

    native_conn = _NativeSavepointSyncConn()
    native_driver = SybaseSyncDriver(native_conn)
    native_driver.create_savepoint("sp_native")
    native_driver.release_savepoint("sp_native")
    native_driver.rollback_to_savepoint("sp_native")
    assert native_conn.savepoint_events == [
        ("savepoint", "sp_native"),
        ("release_savepoint", "sp_native"),
        ("rollback_to_savepoint", "sp_native"),
    ]

    class _FailingSyncConn(RecordingSyncConn):
        def execute(self, sql: str, parameters: Any = None, **kwargs: Any) -> int:
            _ = sql, parameters, kwargs
            msg = "Msg 2601: Cannot insert duplicate key row"
            raise RuntimeError(msg)

    failing_driver = SybaseSyncDriver(_FailingSyncConn())
    with pytest.raises(UniqueViolationError):
        failing_driver.execute("INSERT INTO users (id) VALUES (?)", 1)


@pytest.mark.anyio
async def test_sybase_async_driver_queries_transactions_savepoints_and_errors() -> None:
    """Verify SybaseAsyncDriver executes async queries, transactions, ASE savepoints, and exception mapping."""
    conn = RecordingAsyncConn(rows=[{"id": 1, "name": "alpha"}], columns=["id", "name"])
    driver = SybaseAsyncDriver(conn)
    assert driver.dialect == "sybase"
    assert isinstance(driver.data_dictionary, SybaseAsyncDataDictionary)

    row = await driver.select_one("SELECT id, name FROM users WHERE id = ?", 1)
    assert row == {"id": 1, "name": "alpha"}

    many_res = await driver.execute_many("INSERT INTO users (id, name) VALUES (?, ?)", [(2, "beta"), (3, "gamma")])
    assert many_res.rows_affected == 2

    await driver.begin()
    await driver.create_savepoint("sp_async")
    await driver.release_savepoint("sp_async")
    await driver.rollback_to_savepoint("sp_async")
    await driver.commit()
    await driver.begin()
    await driver.rollback()
    assert conn.tx_events == ["begin", "commit", "begin", "rollback"]
    assert ("execute", "SAVE TRANSACTION sp_async", None) in conn.calls
    assert ("execute", "ROLLBACK TRANSACTION sp_async", None) in conn.calls

    with pytest.raises(SQLSpecError):
        await driver.create_savepoint("bad name; DROP TABLE users")

    native_conn = _NativeSavepointAsyncConn()
    native_driver = SybaseAsyncDriver(native_conn)
    await native_driver.create_savepoint("sp_native")
    await native_driver.release_savepoint("sp_native")
    await native_driver.rollback_to_savepoint("sp_native")
    assert native_conn.savepoint_events == [
        ("savepoint", "sp_native"),
        ("release_savepoint", "sp_native"),
        ("rollback_to_savepoint", "sp_native"),
    ]

    class _FailingAsyncConn(RecordingAsyncConn):
        async def execute(self, sql: str, parameters: Any = None, **kwargs: Any) -> int:
            _ = sql, parameters, kwargs
            msg = "Msg 1205: Deadlock detected"
            raise RuntimeError(msg)

    failing_driver = SybaseAsyncDriver(_FailingAsyncConn())
    with pytest.raises(DeadlockError):
        await failing_driver.execute("UPDATE users SET name = ? WHERE id = ?", ("x", 1))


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


@pytest.mark.anyio
async def test_sybase_config_provide_connection_and_session_lifecycle() -> None:
    """Verify provide_connection yields native driver for ping and provide_session cleans up on exit."""
    sync_conn = _SyncPingAndResetConn()
    sync_cfg = SybaseSyncConfig(
        connection_instance=sync_conn,
        driver_features={"reset_session_on_release": True},
    )
    with sync_cfg.provide_connection() as conn:
        assert cast("Any", conn) is sync_conn
        assert conn.ping() is True
    assert sync_conn.ping_count == 1
    assert ("execute", "SET ROWCOUNT 0", None) in sync_conn.calls

    sync_conn.calls.clear()
    with sync_cfg.provide_session() as session:
        assert isinstance(session, SybaseSyncDriver)
        assert session.select_one("SELECT id, name FROM users") == {"id": 1, "name": "alpha"}
    assert ("execute", "SET ROWCOUNT 0", None) in sync_conn.calls

    async_conn = _AsyncPingAndResetConn()
    async_cfg = SybaseAsyncConfig(
        connection_instance=async_conn,
        driver_features={"reset_session_on_release": True},
    )
    async with async_cfg.provide_connection() as aconn:
        assert cast("Any", aconn) is async_conn
        assert await aconn.ping() is True
    assert async_conn.ping_count == 1
    assert ("execute", "SET ROWCOUNT 0", None) in async_conn.calls

    async_conn.calls.clear()
    async with async_cfg.provide_session() as asession:
        assert isinstance(asession, SybaseAsyncDriver)
        assert await asession.select_one("SELECT id, name FROM users") == {"id": 1, "name": "alpha"}
    assert ("execute", "SET ROWCOUNT 0", None) in async_conn.calls


@pytest.mark.anyio
async def test_sybase_connection_context_connects_unconnected_driver_on_first_acquire() -> None:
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

    sync_driver = _LazySyncDriver()
    sync_cfg = SybaseSyncConfig(connection_instance=sync_driver)
    with sync_cfg.provide_connection():
        pass
    with sync_cfg.provide_connection():
        pass
    assert sync_driver.connect_calls == 1

    async_driver = _LazyAsyncDriver()
    async_cfg = SybaseAsyncConfig(connection_instance=async_driver)
    async with async_cfg.provide_connection():
        pass
    async with async_cfg.provide_connection():
        pass
    assert async_driver.connect_calls == 1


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
