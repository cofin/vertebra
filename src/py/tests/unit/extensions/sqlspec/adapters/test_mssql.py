"""Unit tests for Vertebra SQLSpec MSSQL adapter."""

import sqlite3
from typing import Any, Literal, cast

import pytest
from sqlspec.exceptions import (
    ImproperConfigurationError as SQLSpecImproperConfigurationError,
)
from sqlspec.exceptions import (
    UniqueViolationError,
)
from sqlspec.migrations.context import MigrationContext

from tests._support import enter_context, settle
from tests._support.sql import (
    CountingAsyncCursor,
    CountingSyncCursor,
    FakeAsyncPool,
    FakeSyncPool,
    RecordingAsyncConn,
    RecordingSyncConn,
    TrackingStream,
)
from vertebra._vertebra import IntegrityError as NativeIntegrityError
from vertebra.db.adapters.mssql import AsyncMSSQLDriver, MSSQLConfig, SyncMSSQLDriver
from vertebra.db.dbapi import AsyncDBAPIConnection, SyncDBAPIConnection
from vertebra.db.rls import TenantPredicate, TenantScopeConfig
from vertebra.extensions.sqlspec.adapters.mssql import (
    AzureEntraTokenProvider as SQLSpecMSSQLAzureEntraTokenProvider,
)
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
from vertebra.extensions.sqlspec.adapters.mssql import (
    build_connection_config as build_mssql_connection_config,
)
from vertebra.extensions.sqlspec.adapters.mssql import (
    reconcile as mssql_reconcile,
)
from vertebra.extensions.sqlspec.adapters.mssql.core import (
    build_session_context_sql,
    build_tenant_predicate_sql,
    quote_bracket_identifier,
)
from vertebra.typing import ImproperConfigurationError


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
        assert quote_bracket_identifier("dbo].users") == "[dbo]].users]"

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
            AsyncDBAPIConnection("mssql+vtb_async://localhost/app", driver=native, share_pool=False)
            if mode == "async"
            else SyncDBAPIConnection("mssql+vtb://localhost/app", driver=native, share_pool=False)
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


def _mssql_catalog_result(
    existing_indexes: list[dict[str, Any]], sql: str, parameters: Any
) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
    lowered = sql.lower()
    if "from sys.tables" in lowered or "from information_schema.tables" in lowered:
        return [], ("schema_name", "table_name")
    if "from sys.indexes" in lowered:
        cols = ("schema_name", "table_name", "index_name", "type_desc", "is_unique", "is_primary")
        table_param = parameters[-1] if isinstance(parameters, (tuple, list)) and parameters else None
        matched = [row for row in existing_indexes if table_param is None or row["table_name"] == table_param]
        return [tuple(row[c] for c in cols) for row in matched], cols
    return [], ("value",)


class _RecordingMSSQLReconcileSyncConn(RecordingSyncConn):
    """Recording sync MSSQL connection serving T-SQL catalog table/index metadata for reconciliation tests."""

    def __init__(self, *, existing_indexes: list[dict[str, Any]] | None = None) -> None:
        super().__init__()
        self.existing_indexes = list(existing_indexes or [])

    def execute_with_description(
        self, sql: str, parameters: Any = None, **kwargs: Any
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        _ = kwargs
        self.calls.append(("execute_with_description", sql, parameters))
        return _mssql_catalog_result(self.existing_indexes, sql, parameters)


class _RecordingMSSQLReconcileAsyncConn(RecordingAsyncConn):
    """Recording async MSSQL connection serving T-SQL catalog table/index metadata for reconciliation tests."""

    def __init__(self, *, existing_indexes: list[dict[str, Any]] | None = None) -> None:
        super().__init__()
        self.existing_indexes = list(existing_indexes or [])

    async def execute_with_description(
        self, sql: str, parameters: Any = None, **kwargs: Any
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        _ = kwargs
        self.calls.append(("execute_with_description", sql, parameters))
        return _mssql_catalog_result(self.existing_indexes, sql, parameters)


@pytest.mark.parametrize("index_already_present", [False, True])
async def test_mssql_reconcile_companion_index_metadata_and_downgrade(
    mode: Literal["sync", "async"],
    index_already_present: bool,
) -> None:
    """Verify MSSQL reconcile checks `get_indexes()` via `metadata_has_index` and emits guarded T-SQL DDL."""
    existing_indexes = (
        [
            {
                "schema_name": "dbo",
                "table_name": "vtb_sessions",
                "index_name": "IX_vtb_sessions_expires_at",
                "type_desc": "NONCLUSTERED",
                "is_unique": 0,
                "is_primary": 0,
            },
            {
                "schema_name": "dbo",
                "table_name": "vtb_events",
                "index_name": "idx_vtb_events_channel_status",
                "type_desc": "NONCLUSTERED",
                "is_unique": 0,
                "is_primary": 0,
            },
        ]
        if index_already_present
        else []
    )
    ext_cfg: dict[str, Any] = {
        "litestar": {"session_table": "vtb_sessions"},
        "events": {"queue_table": "vtb_events"},
    }
    conn: Any = (
        _RecordingMSSQLReconcileAsyncConn(existing_indexes=existing_indexes)
        if mode == "async"
        else _RecordingMSSQLReconcileSyncConn(existing_indexes=existing_indexes)
    )
    cfg_cls: type[Any] = MSSQLAsyncConfig if mode == "async" else MSSQLSyncConfig
    driver_cls: type[Any] = MSSQLAsyncDriver if mode == "async" else MSSQLSyncDriver
    cfg = cfg_cls(
        url="mssql://sa:pw@127.0.0.1:1433/app",
        share_pool=False,
        connection_instance=conn,
        extension_config=ext_cfg,
    )
    ctx = MigrationContext(config=cfg, driver=driver_cls(conn))
    reconcile_fn: Any = mssql_reconcile.reconcile
    downgrade_fn: Any = mssql_reconcile.downgrade
    assert await settle(mode, reconcile_fn(ctx)) is None

    executed = [*conn.scripts, *(c[1] for c in conn.calls)]
    all_sql = "\n".join(executed)
    assert "CREATE TABLE [dbo].[vtb_sessions]" in all_sql
    assert "IF OBJECT_ID(N'[dbo].[vtb_events]', N'U') IS NULL BEGIN CREATE TABLE vtb_events" in all_sql
    assert any(
        "CREATE INDEX [IX_vtb_sessions_expires_at]" in s and "sys.indexes" in s and "CREATE TABLE" not in s
        for s in executed
    ) is (not index_already_present)
    assert any("CREATE INDEX idx_vtb_events_channel_status" in s and "sys.indexes" in s for s in executed) is (
        not index_already_present
    )

    conn.scripts.clear()
    conn.calls.clear()
    assert await settle(mode, downgrade_fn(ctx)) is None
    drop_sql = [c[1] for c in conn.calls if "DROP TABLE" in c[1]]
    assert len(drop_sql) == 2
    assert "[dbo].[vtb_events]" in drop_sql[0]
    assert "[dbo].[vtb_sessions]" in drop_sql[1]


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
