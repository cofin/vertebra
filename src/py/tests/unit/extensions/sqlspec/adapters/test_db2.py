"""Unit tests for Vertebra SQLSpec IBM Db2 adapter."""

from datetime import UTC, datetime, timedelta, timezone
from typing import Any, Literal, cast

import pytest
from sqlspec.core import ParameterStyle
from sqlspec.data_dictionary.dialects.db2.dictionary import (
    Db2AsyncDataDictionary as UpstreamDb2AsyncDataDictionary,
)
from sqlspec.data_dictionary.dialects.db2.dictionary import (
    Db2SyncDataDictionary as UpstreamDb2SyncDataDictionary,
)
from sqlspec.exceptions import (
    DatabaseConnectionError,
    TransactionError,
    UniqueViolationError,
)

from tests._support import enter_context, settle
from tests._support.sql import (
    FakeAsyncPool,
    FakeSyncPool,
    RecordingAsyncConn,
    RecordingSyncConn,
    SavepointAsyncConn,
    SavepointSyncConn,
)
from vertebra._vertebra import ConnectionFailure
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
    db2_ensure_utc,
    db2_row_value,
    db2_table_ref,
    driver_profile,
    escape_sql_literal,
    extract_db2_sqlcode,
    is_db2_table_missing,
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
    profile = driver_profile()
    assert profile.supported_execution_styles == frozenset({ParameterStyle.QMARK})
    assert profile.supported_styles == frozenset(
        {ParameterStyle.QMARK, ParameterStyle.NAMED_COLON, ParameterStyle.NAMED_PYFORMAT}
    )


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
    """Verify quoting, SQL literal escaping, UTC normalization, row extraction, and missing table check."""
    with pytest.raises(ImproperConfigurationError, match="Table name must not be empty"):
        split_db2_table_name("   ")

    assert quote_db2_identifier('a"b') == '"a""b"'
    assert escape_sql_literal("O'Reilly") == "O''Reilly"

    naive = datetime(2026, 1, 2, 3, 4, 5)
    assert db2_ensure_utc(naive) == datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
    offset_dt = datetime(2026, 1, 2, 5, 4, 5, tzinfo=timezone(timedelta(hours=2)))
    assert db2_ensure_utc(offset_dt) == datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
    assert db2_ensure_utc("2026-01-02T03:04:05+00:00") == datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)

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
