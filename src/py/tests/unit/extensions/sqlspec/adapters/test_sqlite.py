"""Unit tests for Vertebra SQLSpec SQLite adapter."""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Literal

import msgspec
import pytest
from sqlspec import SQLResult
from sqlspec.core import SQL, ParameterStyle
from sqlspec.migrations.context import MigrationContext

from tests._support import enter_context, settle
from vertebra._vertebra import RawJsonResponse, RawMsgPackResponse
from vertebra.db.adapters.sqlite import AsyncSQLiteDriver, SQLiteConfig, SyncSQLiteDriver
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
from vertebra.extensions.sqlspec.adapters.sqlite import (
    reconcile as sqlite_reconcile,
)
from vertebra.extensions.sqlspec.adapters.sqlite.core import (
    default_statement_config as sqlite_default_statement_config,
)
from vertebra.extensions.sqlspec.adapters.sqlite.core import (
    driver_profile as sqlite_driver_profile,
)
from vertebra.extensions.sqlspec.adapters.sqlite.core import (
    extension_pragma_statements,
)
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_json, encode_json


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


async def test_sqlite_reconcile_and_downgrade_live_stores(
    tmp_path: Path,
    mode: Literal["sync", "async"],
) -> None:
    """Run live SQLite reconcile -> PRAGMAs/companion indexes -> Litestar & Events CRUD -> downgrade."""
    cfg_cls: type[Any] = SQLiteAsyncConfig if mode == "async" else SQLiteSyncConfig
    cfg = cfg_cls(
        database=str(tmp_path / f"reconcile_{mode}.db"),
        extension_config={
            "litestar": {"session_table": "vtb_sessions", "pragma_profile": True},
            "events": {"queue_table": "vtb_events", "pragma_profile": True},
        },
    )
    reconcile_fn: Any = sqlite_reconcile.reconcile
    downgrade_fn: Any = sqlite_reconcile.downgrade
    try:
        async with enter_context(mode, cfg.provide_session()) as driver:
            ctx = MigrationContext(config=cfg, driver=driver)
            assert await settle(mode, reconcile_fn(ctx)) is None
            await settle(mode, driver.commit())

            fk_row = await settle(mode, driver.select_one("PRAGMA foreign_keys"))
            assert next(iter(fk_row.values())) == 1
            tables = {row["table_name"] for row in await settle(mode, driver.data_dictionary.get_tables(driver))}
            assert {"vtb_sessions", "vtb_events"} <= tables

            await settle(mode, driver.execute_script("DROP INDEX idx_vtb_sessions_expires_at;"))
            await settle(mode, driver.execute_script("DROP INDEX idx_vtb_events_channel_status;"))
            assert await settle(mode, reconcile_fn(ctx)) is None
            await settle(mode, driver.commit())

            lit_idx = await settle(mode, driver.data_dictionary.get_indexes(driver, table="vtb_sessions"))
            ev_idx = await settle(mode, driver.data_dictionary.get_indexes(driver, table="vtb_events"))
            assert any(row["index_name"] == "idx_vtb_sessions_expires_at" and row.get("is_partial") for row in lit_idx)
            assert any(row["index_name"] == "idx_vtb_events_channel_status" for row in ev_idx)

            await settle(
                mode,
                driver.execute(
                    "INSERT INTO vtb_events (event_id, channel, payload_json, status) VALUES (?, ?, ?, ?)",
                    ("ev-1", "ch-a", '{"ok":true}', "pending"),
                ),
            )
            await settle(mode, driver.commit())
            assert await settle(
                mode, driver.select_one("SELECT channel, status FROM vtb_events WHERE event_id = ?", ("ev-1",))
            ) == {
                "channel": "ch-a",
                "status": "pending",
            }

        lit_store = SQLiteLitestarStore(cfg)
        await lit_store.set("sess-a", b"hello", expires_in=timedelta(seconds=60))
        assert await lit_store.get("sess-a") == b"hello"
        await lit_store.delete("sess-a")
        assert await lit_store.get("sess-a") is None

        async with enter_context(mode, cfg.provide_session()) as driver:
            assert await settle(mode, downgrade_fn(MigrationContext(config=cfg, driver=driver))) is None
            await settle(mode, driver.commit())
            tables_after = {row["table_name"] for row in await settle(mode, driver.data_dictionary.get_tables(driver))}
            assert "vtb_sessions" not in tables_after and "vtb_events" not in tables_after
    finally:
        await settle(mode, cfg.close())


async def test_sqlite_add_extension_migrations_runner_integration(
    tmp_path: Path,
    mode: Literal["sync", "async"],
) -> None:
    """Verify `add_extension_migrations` discovers and runs SQLite reconcile/downgrade via MigrationCommands."""
    migrations_dir = tmp_path / "migrations"
    migrations_dir.mkdir()
    cfg_cls: type[Any] = SQLiteAsyncConfig if mode == "async" else SQLiteSyncConfig
    cfg = cfg_cls(database=":memory:", migration_config={"script_location": str(migrations_dir)})
    cfg.add_extension_migrations(
        "litestar",
        "vertebra.extensions.sqlspec:adapters/sqlite",
        settings={"session_table": "runner_sessions"},
        migration_mode="reconcile",
    )
    cfg.add_extension_migrations(
        "events",
        "vertebra.extensions.sqlspec:adapters/sqlite",
        settings={"queue_table": "runner_events"},
        migration_mode="reconcile",
    )
    try:
        commands = cfg.get_migration_commands()
        assert [desc.name for desc in commands.extension_reconcilers] == ["litestar", "events"]
        await settle(mode, commands.upgrade())
        async with enter_context(mode, cfg.provide_session()) as driver:
            tables = {row["table_name"] for row in await settle(mode, driver.data_dictionary.get_tables(driver))}
            assert {"runner_sessions", "runner_events"} <= tables
        await settle(mode, commands.downgrade("base"))
        async with enter_context(mode, cfg.provide_session()) as driver:
            tables_after = {row["table_name"] for row in await settle(mode, driver.data_dictionary.get_tables(driver))}
            assert not ({"runner_sessions", "runner_events"} & tables_after)
    finally:
        await settle(mode, cfg.close())


async def test_sqlite_raw_select_executor_skips_sql_result_and_preserves_wire_formats(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Real SQLite drivers bypass SQLResult on warm select* calls while preserving Struct, wire, and raw JSON."""

    @dataclass
    class _ItemRow:
        id: int
        name: str

    class _ItemStruct(msgspec.Struct, frozen=True, gc=False, kw_only=True):
        id: int
        name: str

    cfg: Any = (
        SQLiteSyncConfig(database=":memory:", share_pool=False)
        if mode == "sync"
        else SQLiteAsyncConfig(database=":memory:", share_pool=False)
    )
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
            await settle(
                mode,
                driver.execute_script(
                    "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL, payload JSON NOT NULL);"
                ),
            )
            await settle(
                mode,
                driver.execute_many(
                    "INSERT INTO items (id, name, payload) VALUES (?, ?, ?)",
                    [(1, "alpha", '{"k": 1}'), (2, "beta", '{"k": 2}')],
                ),
            )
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


async def test_sqlite_raw_select_executor_disabled_for_subclass_overrides(mode: Literal["sync", "async"]) -> None:
    """Subclassing SQLite drivers with custom execute or with_cursor leaves _raw_select_executor unset."""
    execute_calls = 0
    if mode == "sync":

        class _ExecuteSubSync(SQLiteSyncDriver):
            def execute(self, statement: Any, /, *parameters: Any, **kwargs: Any) -> Any:
                nonlocal execute_calls
                execute_calls += 1
                return super().execute(statement, *parameters, **kwargs)

        class _CursorSubSync(SQLiteSyncDriver):
            def with_cursor(self, connection: Any) -> Any:
                return super().with_cursor(connection)

        native: Any = SyncSQLiteDriver(SQLiteConfig(database=":memory:"))
        exec_driver: Any = _ExecuteSubSync(native)
        cursor_driver: Any = _CursorSubSync(native)
    else:

        class _ExecuteSubAsync(SQLiteAsyncDriver):
            async def execute(self, statement: Any, /, *parameters: Any, **kwargs: Any) -> Any:
                nonlocal execute_calls
                execute_calls += 1
                return await super().execute(statement, *parameters, **kwargs)

        class _CursorSubAsync(SQLiteAsyncDriver):
            def with_cursor(self, connection: Any) -> Any:
                return super().with_cursor(connection)

        native = AsyncSQLiteDriver(SQLiteConfig(database=":memory:"))
        exec_driver = _ExecuteSubAsync(native)
        cursor_driver = _CursorSubAsync(native)

    try:
        assert exec_driver._raw_select_executor is None
        assert cursor_driver._raw_select_executor is None
        assert await settle(mode, exec_driver.select_one("SELECT 1 AS a")) == {"a": 1}
        assert await settle(mode, exec_driver.select_one("SELECT 1 AS a")) == {"a": 1}
        assert execute_calls == 2
    finally:
        await settle(mode, native.close())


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
