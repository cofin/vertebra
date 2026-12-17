"""Unit tests for Vertebra SQLSpec IBM Db2 adapter."""

from datetime import UTC, datetime, timedelta, timezone
from typing import Any, cast

import pytest
from sqlspec.core import ParameterStyle
from sqlspec.data_dictionary.dialects.db2.dictionary import (
    Db2AsyncDataDictionary as UpstreamDb2AsyncDataDictionary,
)
from sqlspec.data_dictionary.dialects.db2.dictionary import (
    Db2SyncDataDictionary as UpstreamDb2SyncDataDictionary,
)
from sqlspec.exceptions import (
    CheckViolationError,
    DatabaseConnectionError,
    DataError,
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

from tests.unit.extensions.sqlspec._doubles import FakeAsyncPool, FakeSyncPool
from tests.unit.extensions.sqlspec.adapters._doubles import (
    RecordingAsyncConn,
    RecordingSyncConn,
)
from vertebra._vertebra import (
    ConnectionFailure,
    NotSupportedError,
    QueryCancelledError,
    SerializationFailure,
)
from vertebra.db.adapters.db2 import AsyncDB2Driver, DB2Config, SyncDB2Driver
from vertebra.extensions.sqlspec.adapters.db2._typing import (
    DB2AsyncConnectionContext,
    DB2AsyncSessionContext,
    DB2ConnectionParams,
    DB2DriverFeatures,
    DB2PoolParams,
    DB2SyncConnectionContext,
    DB2SyncSessionContext,
)
from vertebra.extensions.sqlspec.adapters.db2.config import (
    DB2AsyncConfig,
    DB2SyncConfig,
)
from vertebra.extensions.sqlspec.adapters.db2.core import (
    build_connection_config,
    build_statement_config,
    db2_ensure_utc,
    db2_json_dict,
    db2_row_value,
    db2_table_ref,
    default_statement_config,
    driver_profile,
    escape_sql_literal,
    extract_db2_sqlcode,
    is_db2_table_missing,
    map_db2_exception,
    quote_db2_identifier,
    split_db2_table_name,
)
from vertebra.extensions.sqlspec.adapters.db2.data_dictionary import (
    DB2AsyncDataDictionary,
    DB2SyncDataDictionary,
    Db2VersionInfo,
)
from vertebra.extensions.sqlspec.adapters.db2.driver import (
    DB2AsyncDriver,
    DB2SyncDriver,
)
from vertebra.typing import ImproperConfigurationError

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


class _SavepointSyncConn(RecordingSyncConn):
    """Sync recording double exposing native Db2 savepoint methods."""

    def __init__(self) -> None:
        super().__init__()
        self.savepoints: list[tuple[str, str]] = []

    def savepoint(self, name: str) -> None:
        self.savepoints.append(("savepoint", name))

    def release_savepoint(self, name: str) -> None:
        self.savepoints.append(("release", name))

    def rollback_to_savepoint(self, name: str) -> None:
        self.savepoints.append(("rollback", name))


class _SavepointAsyncConn(RecordingAsyncConn):
    """Async recording double exposing native Db2 savepoint methods."""

    def __init__(self) -> None:
        super().__init__()
        self.savepoints: list[tuple[str, str]] = []

    async def savepoint(self, name: str) -> None:
        self.savepoints.append(("savepoint", name))

    async def release_savepoint(self, name: str) -> None:
        self.savepoints.append(("release", name))

    async def rollback_to_savepoint(self, name: str) -> None:
        self.savepoints.append(("rollback", name))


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


def test_db2_driver_profile_and_statement_config_isolation() -> None:
    """Verify Db2 driver profile defaults and codec isolation across StatementConfig builds."""
    profile = driver_profile()
    assert profile.name == "vertebra_db2"
    assert profile.default_dialect == "db2"
    assert profile.default_style == ParameterStyle.QMARK
    assert profile.default_execution_style == ParameterStyle.QMARK
    assert profile.supported_execution_styles == frozenset({ParameterStyle.QMARK})
    assert profile.supported_styles == frozenset(
        {
            ParameterStyle.QMARK,
            ParameterStyle.NAMED_COLON,
            ParameterStyle.NAMED_PYFORMAT,
        }
    )

    first = default_statement_config()
    second = default_statement_config()
    assert first is not second
    assert first.dialect == "db2"
    assert first.parameter_config.default_execution_parameter_style == ParameterStyle.QMARK

    first.parameter_config.type_coercion_map[object] = str
    assert object not in second.parameter_config.type_coercion_map

    custom = build_statement_config(
        json_serializer=lambda value: f"custom:{value}",
        json_deserializer=lambda raw: {"raw": raw},
    )
    assert custom.parameter_config.json_serializer is not second.parameter_config.json_serializer
    assert custom.parameter_config.json_deserializer is not second.parameter_config.json_deserializer


def test_db2_build_connection_config_urls_odbc_aliases_and_errors() -> None:
    """Verify URL, ODBC, alias, extra flattening, broker injection, and error validation."""
    plain = build_connection_config(
        connection_config={"url": "db2://db2inst1:test-token-placeholder@db2.internal:50000/appdb"}
    )
    assert isinstance(plain, DB2Config)
    assert plain.host == "db2.internal"
    assert plain.port == 50000
    assert plain.database == "appdb"
    assert plain.user == "db2inst1"
    assert plain.effective_tls_enabled is False

    secure = build_connection_config(
        connection_config={"url": "db2s://db2inst1:test-token-placeholder@db2.internal:50001/appdb"},
        overrides={"ssl_server_certificate": _TEST_CA_PEM},
    )
    assert secure.effective_tls_enabled is True
    assert secure.port == 50001
    assert secure.ca_pem == _TEST_CA_PEM.encode("utf-8")

    odbc = build_connection_config(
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

    aliased = build_connection_config(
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

    override_aliases = build_connection_config(
        connection_config={"host": "a", "database": "d1", "user": "u1"},
        overrides={"hostname": "b", "dbname": "d2", "username": "u2"},
    )
    assert override_aliases.host == "b"
    assert override_aliases.database == "d2"
    assert override_aliases.user == "u2"

    override_dsn = build_connection_config(
        connection_config={"url": "db2://a.internal:50000/d1"},
        overrides={"dsn": "db2://b.internal:50001/d2"},
    )
    assert override_dsn.host == "b.internal"
    assert override_dsn.port == 50001
    assert override_dsn.database == "d2"

    with pytest.raises(ImproperConfigurationError, match="Unsupported DB2 pool/connection parameter"):
        build_connection_config(connection_config={"unknown_param": 123})

    with pytest.raises(ImproperConfigurationError, match="extra"):
        build_connection_config(connection_config={"extra": "not-a-mapping"})

    with pytest.raises(ImproperConfigurationError):
        build_connection_config(connection_config={"host": "", "database": "appdb"})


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
    """Verify quoting, SQL literal escaping, UTC normalization, JSON dict, row extraction, and missing table check."""
    with pytest.raises(ImproperConfigurationError, match="Table name must not be empty"):
        split_db2_table_name("   ")

    assert quote_db2_identifier('a"b') == '"a""b"'
    assert escape_sql_literal("O'Reilly") == "O''Reilly"

    naive = datetime(2026, 1, 2, 3, 4, 5)
    assert db2_ensure_utc(naive) == datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
    offset_dt = datetime(2026, 1, 2, 5, 4, 5, tzinfo=timezone(timedelta(hours=2)))
    assert db2_ensure_utc(offset_dt) == datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
    assert db2_ensure_utc("2026-01-02T03:04:05+00:00") == datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)

    assert db2_json_dict('{"k": 1}') == {"k": 1}
    assert db2_json_dict(b'{"k": 2}') == {"k": 2}
    assert db2_json_dict({"k": 3}) == {"k": 3}
    assert db2_json_dict(None) == {}

    assert db2_row_value({"ID": 7}, "id", 0) == 7
    assert db2_row_value(("alpha", "beta"), "second", 1) == "beta"

    assert is_db2_table_missing(_AttrError("missing", sqlstate="42704")) is True
    assert is_db2_table_missing(_AttrError("SQL0204N table not defined")) is True
    assert is_db2_table_missing(RuntimeError("unrelated")) is False


@pytest.mark.parametrize(
    ("exc", "expected_type"),
    [
        (NotSupportedError("unsupported"), DialectNotSupportedError),
        (QueryCancelledError("cancelled"), OperationCancelledError),
        (SerializationFailure("conflict"), SerializationConflictError),
        (ConnectionFailure("dropped"), DatabaseConnectionError),
        (_AttrError("duplicate", sqlstate="23505"), UniqueViolationError),
        (RuntimeError("SQL0803N One or more values are not valid SQLSTATE=23505"), UniqueViolationError),
        (_AttrError("fk", sqlstate="23503"), ForeignKeyViolationError),
        (_AttrError("fk530", sqlcode=-530), ForeignKeyViolationError),
        (_AttrError("fk531", sqlcode=-531), ForeignKeyViolationError),
        (_AttrError("fk532", sqlcode=-532), ForeignKeyViolationError),
        (_AttrError("null", sqlstate="23502"), NotNullViolationError),
        (_AttrError("null407", sqlcode=-407), NotNullViolationError),
        (_AttrError("chk1", sqlstate="23513"), CheckViolationError),
        (_AttrError("chk2", sqlstate="23514"), CheckViolationError),
        (_AttrError("chk545", sqlcode=-545), CheckViolationError),
        (RuntimeError('SQL0911N rolled back because of a deadlock. Reason code "2". SQLSTATE=40001'), DeadlockError),
        (RuntimeError('SQL0911N rolled back because of timeout. Reason code "68". SQLSTATE=40001'), QueryTimeoutError),
        (_AttrError("serialization", sqlstate="40001"), SerializationConflictError),
        (_AttrError("deadlock_40p01", sqlstate="40P01"), DeadlockError),
        (
            RuntimeError('SQL0913N Unsuccessful execution caused by deadlock or timeout. Reason code "2".'),
            DeadlockError,
        ),
        (
            RuntimeError('SQL0913N Unsuccessful execution caused by deadlock or timeout. Reason code "68".'),
            QueryTimeoutError,
        ),
        (_AttrError("lock913", sqlcode=-913), SerializationConflictError),
        (RuntimeError("SQL30081N A communication error has been detected."), DatabaseConnectionError),
        (_AttrError("comm", sqlcode=-30081), DatabaseConnectionError),
        (RuntimeError("SQL30082N Security processing failed with reason 24."), PermissionDeniedError),
        (_AttrError("sec", sqlcode=-30082), PermissionDeniedError),
        (_AttrError("timeout", sqlstate="57014"), QueryTimeoutError),
        (_AttrError("interrupt", sqlcode=-952), QueryTimeoutError),
        (_AttrError("missing", sqlstate="42704"), NotFoundError),
        (RuntimeError("SQL0204N undefined name"), NotFoundError),
        (_AttrError("syntax", sqlstate="42601"), SQLParsingError),
        (_AttrError("conn", sqlstate="08001"), DatabaseConnectionError),
        (_AttrError("auth", sqlstate="28000"), PermissionDeniedError),
        (_AttrError("trunc", sqlstate="22001"), DataError),
        (_AttrError("resource", sqlstate="57011"), OperationalError),
    ],
)
def test_db2_map_exception(exc: BaseException, expected_type: type[Exception]) -> None:
    """Verify Db2 SQLSTATE, SQLCODE, and native exception translation."""
    mapped = map_db2_exception(exc)
    assert isinstance(mapped, expected_type)


def test_db2_map_exception_passthrough_and_unknown() -> None:
    """Verify existing SQLSpecError instances, 5-digit SQLCODE extraction, and unrecognized exceptions."""
    assert extract_db2_sqlcode(RuntimeError("SQL30081N communication error")) == -30081
    assert extract_db2_sqlcode(RuntimeError("SQL30082N security error")) == -30082
    assert map_db2_exception(SQLSpecError("already mapped")) is None
    assert map_db2_exception(ValueError("generic")) is None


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


def test_db2_sync_connection_context_rollback_reset_and_exceptions() -> None:
    """Verify sync connection context rolls back, resets schema or hook, and preserves primary errors."""
    conn_default = RecordingSyncConn()
    conn_default.begin()
    cfg_default = DB2SyncConfig(
        "db2://db2inst1:test-token-placeholder@127.0.0.1:50000/appdb",
        connection_instance=FakeSyncPool(conn_default),
        reset_session_on_release=True,
    )
    with DB2SyncConnectionContext(cfg_default) as acquired:
        assert cast("Any", acquired) is conn_default
    assert "rollback" in conn_default.tx_events
    assert ("execute", "SET CURRENT SCHEMA = USER", None) in conn_default.calls

    conn_schema = RecordingSyncConn()
    cfg_schema = DB2SyncConfig(
        "db2://db2inst1:test-token-placeholder@127.0.0.1:50000/appdb?current_schema=APP_SCHEMA",
        connection_instance=FakeSyncPool(conn_schema),
        reset_session_on_release=True,
    )
    with DB2SyncConnectionContext(cfg_schema):
        pass
    assert ("execute", 'SET CURRENT SCHEMA = "APP_SCHEMA"', None) in conn_schema.calls

    hook_conn = _ResetHookSyncConn()
    cfg_hook = DB2SyncConfig(
        "db2://db2inst1:test-token-placeholder@127.0.0.1:50000/appdb",
        connection_instance=FakeSyncPool(hook_conn),
        reset_session_on_release=True,
    )
    with DB2SyncConnectionContext(cfg_hook):
        pass
    assert hook_conn.reset_calls == 1
    assert not any("SET CURRENT SCHEMA" in call[1] for call in hook_conn.calls)

    failing_conn = _ResetHookSyncConn(fail_reset=True)
    cfg_fail = DB2SyncConfig(
        "db2://db2inst1:test-token-placeholder@127.0.0.1:50000/appdb",
        connection_instance=FakeSyncPool(failing_conn),
        reset_session_on_release=True,
    )
    with pytest.raises(ValueError, match="primary failure") as exc_info, DB2SyncConnectionContext(cfg_fail):
        msg = "primary failure"
        raise ValueError(msg)
    assert any("sync reset failed" in note for note in getattr(exc_info.value, "__notes__", []))


@pytest.mark.anyio
async def test_db2_async_connection_context_rollback_reset_and_exceptions() -> None:
    """Verify async connection context rolls back, resets schema or hook, and preserves primary errors."""
    conn_default = RecordingAsyncConn()
    await conn_default.begin()
    cfg_default = DB2AsyncConfig(
        "db2://db2inst1:test-token-placeholder@127.0.0.1:50000/appdb",
        connection_instance=FakeAsyncPool(conn_default),
        reset_session_on_release=True,
    )
    async with DB2AsyncConnectionContext(cfg_default) as acquired:
        assert cast("Any", acquired) is conn_default
    assert "rollback" in conn_default.tx_events
    assert ("execute", "SET CURRENT SCHEMA = USER", None) in conn_default.calls

    conn_schema = RecordingAsyncConn()
    cfg_schema = DB2AsyncConfig(
        "db2://db2inst1:test-token-placeholder@127.0.0.1:50000/appdb?current_schema=FINANCE",
        connection_instance=FakeAsyncPool(conn_schema),
        reset_session_on_release=True,
    )
    async with DB2AsyncConnectionContext(cfg_schema):
        pass
    assert ("execute", 'SET CURRENT SCHEMA = "FINANCE"', None) in conn_schema.calls

    hook_conn = _ResetHookAsyncConn()
    cfg_hook = DB2AsyncConfig(
        "db2://db2inst1:test-token-placeholder@127.0.0.1:50000/appdb",
        connection_instance=FakeAsyncPool(hook_conn),
        reset_session_on_release=True,
    )
    async with DB2AsyncConnectionContext(cfg_hook):
        pass
    assert hook_conn.reset_calls == 1

    failing_conn = _ResetHookAsyncConn(fail_reset=True)
    cfg_fail = DB2AsyncConfig(
        "db2://db2inst1:test-token-placeholder@127.0.0.1:50000/appdb",
        connection_instance=FakeAsyncPool(failing_conn),
        reset_session_on_release=True,
    )
    with pytest.raises(ValueError, match="async primary") as exc_info:
        async with DB2AsyncConnectionContext(cfg_fail):
            msg = "async primary"
            raise ValueError(msg)
    assert any("async reset failed" in note for note in getattr(exc_info.value, "__notes__", []))


def test_db2_sync_driver_queries_savepoints_transactions_and_raw_json() -> None:
    """Verify DB2SyncDriver execution, transactions, savepoints, data_dictionary, and raw JSON projection."""
    conn = RecordingSyncConn(rows=[{"id": 1, "name": "alice"}], columns=["id", "name"])
    driver = DB2SyncDriver(conn)
    assert driver.dialect == "db2"
    assert isinstance(driver.data_dictionary, DB2SyncDataDictionary)
    assert driver.data_dictionary is driver.data_dictionary

    row = driver.select_one("SELECT id, name FROM users WHERE id = ?", (1,))
    assert row == {"id": 1, "name": "alice"}

    batch_res = driver.execute_many("INSERT INTO users (id) VALUES (?)", [(1,), (2,)])
    assert batch_res.rows_affected == 2

    driver.begin()
    driver.create_savepoint("sp_one")
    driver.rollback_to_savepoint("sp_one")
    driver.release_savepoint("sp_one")
    driver.commit()
    driver.begin()
    driver.rollback()

    assert conn.tx_events == ["begin", "commit", "begin", "rollback"]
    assert ("execute", "SAVEPOINT sp_one ON ROLLBACK RETAIN CURSORS", None) in conn.calls
    assert ("execute", "ROLLBACK TO SAVEPOINT sp_one", None) in conn.calls
    assert ("execute", "RELEASE SAVEPOINT sp_one", None) in conn.calls

    with pytest.raises(TransactionError):
        driver.create_savepoint("bad; DROP TABLE users")

    native_sp_conn = _SavepointSyncConn()
    native_driver = DB2SyncDriver(native_sp_conn)
    native_driver.create_savepoint("sp_native")
    native_driver.rollback_to_savepoint("sp_native")
    native_driver.release_savepoint("sp_native")
    assert native_sp_conn.savepoints == [
        ("savepoint", "sp_native"),
        ("rollback", "sp_native"),
        ("release", "sp_native"),
    ]

    assert isinstance(driver._map_exception(_AttrError("dup", sqlstate="23505")), UniqueViolationError)

    raw_conn = RecordingSyncConn(rows=[{"payload": '{"ok": true}'}], columns=["payload"], scalar='{"ok": true}')
    raw_driver = DB2SyncDriver(raw_conn)
    raw_resp = raw_driver.select_raw_json_value("SELECT payload FROM docs WHERE id = ?", (1,))
    assert raw_resp is not None
    assert raw_resp.body == b'{"ok": true}'


@pytest.mark.anyio
async def test_db2_async_driver_queries_savepoints_transactions_and_raw_json() -> None:
    """Verify DB2AsyncDriver execution, transactions, savepoints, data_dictionary, and raw JSON projection."""
    conn = RecordingAsyncConn(rows=[{"id": 1, "name": "bob"}], columns=["id", "name"])
    driver = DB2AsyncDriver(conn)
    assert driver.dialect == "db2"
    assert isinstance(driver.data_dictionary, DB2AsyncDataDictionary)
    assert driver.data_dictionary is driver.data_dictionary

    row = await driver.select_one("SELECT id, name FROM users WHERE id = ?", (1,))
    assert row == {"id": 1, "name": "bob"}

    batch_res = await driver.execute_many("INSERT INTO users (id) VALUES (?)", [(1,), (2,)])
    assert batch_res.rows_affected == 2

    await driver.begin()
    await driver.create_savepoint("sp_async")
    await driver.rollback_to_savepoint("sp_async")
    await driver.release_savepoint("sp_async")
    await driver.commit()
    await driver.begin()
    await driver.rollback()

    assert conn.tx_events == ["begin", "commit", "begin", "rollback"]
    assert ("execute", "SAVEPOINT sp_async ON ROLLBACK RETAIN CURSORS", None) in conn.calls
    assert ("execute", "ROLLBACK TO SAVEPOINT sp_async", None) in conn.calls
    assert ("execute", "RELEASE SAVEPOINT sp_async", None) in conn.calls

    with pytest.raises(TransactionError):
        await driver.create_savepoint("invalid-name!")

    native_sp_conn = _SavepointAsyncConn()
    native_driver = DB2AsyncDriver(native_sp_conn)
    await native_driver.create_savepoint("sp_native")
    await native_driver.rollback_to_savepoint("sp_native")
    await native_driver.release_savepoint("sp_native")
    assert native_sp_conn.savepoints == [
        ("savepoint", "sp_native"),
        ("rollback", "sp_native"),
        ("release", "sp_native"),
    ]

    assert isinstance(driver._map_exception(ConnectionFailure("lost")), DatabaseConnectionError)

    raw_conn = RecordingAsyncConn(rows=[{"payload": '{"ok": true}'}], columns=["payload"])
    raw_driver = DB2AsyncDriver(raw_conn)
    raw_resp = await raw_driver.select_raw_json_value("SELECT payload FROM docs WHERE id = ?", (1,))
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


@pytest.mark.anyio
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
