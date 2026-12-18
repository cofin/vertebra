"""Unit tests for Vertebra SQLSpec DuckDB adapter."""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any, Literal, cast
from uuid import UUID

import msgspec
import pytest
from sqlglot import parse_one
from sqlspec import SQLResult, sql
from sqlspec.core.hashing import hash_optimized_expression
from sqlspec.exceptions import (
    ImproperConfigurationError as SQLSpecImproperConfigurationError,
)
from sqlspec.migrations.context import MigrationContext
from sqlspec.utils.schema import to_schema as sqlspec_to_schema

from tests.unit.db._doubles import settle
from tests.unit.extensions.sqlspec._doubles import TrackingStream, enter_context
from tests.unit.extensions.sqlspec.adapters._doubles import RecordingAsyncConn, RecordingSyncConn
from vertebra._vertebra import RawJsonResponse, RawMsgPackResponse
from vertebra.db.adapters.duckdb import AsyncDuckDBDriver, DuckDBConfig, DuckDBSecretConfig, SyncDuckDBDriver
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
from vertebra.extensions.sqlspec.adapters.duckdb import (
    build_connection_config as build_duckdb_connection_config,
)
from vertebra.extensions.sqlspec.adapters.duckdb import (
    reconcile as duckdb_reconcile,
)
from vertebra.extensions.sqlspec.adapters.duckdb.core import (
    build_statement_config,
    default_statement_config,
)
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_json, encode_json


def test_duckdb_connection_cache_settings_are_opt_in() -> None:
    options = ("parquet_metadata_cache", "httpfs_connection_caching", "enable_http_metadata_cache")
    defaults = build_duckdb_connection_config()
    for name in options:
        assert getattr(defaults, name) is False
        explicit = build_duckdb_connection_config(connection_config={name: True})
        assert getattr(explicit, name) is True
        assert all(not getattr(explicit, other) for other in options if other != name)


def test_duckdb_statement_config_keeps_custom_codecs_local() -> None:
    custom = build_statement_config(json_serializer=repr)
    assert custom.parameter_config.json_serializer is repr
    assert custom.parameter_config.json_deserializer is decode_json
    default = default_statement_config()
    assert default.parameter_config.json_serializer is encode_json
    assert default.parameter_config.json_deserializer is decode_json
    assert default.parameter_config is not default_statement_config().parameter_config


def test_duckdb_copy_ordering_arrow_divergence_savepoints_and_stores() -> None:
    """Verify DuckDB `:memory:<id>`, COPY SQL lexical bind ordering, Arrow bypass detection, and stores."""
    cfg = DuckDBSyncConfig(database=":memory:analytics_a")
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

    for namespace_cfg in (cfg, DuckDBAsyncConfig(database=":memory:analytics_async_ns", share_pool=False)):
        namespace = namespace_cfg.get_signature_namespace()
        assert namespace["DuckDBConnectionParams"] is DuckDBConnectionParams
        assert namespace["DuckDBPoolParams"] is DuckDBPoolParams
        assert namespace["DuckDBDriverFeatures"] is DuckDBDriverFeatures


@pytest.mark.anyio
async def test_duckdb_async_driver_dictionary() -> None:
    """Verify `DuckDBAsyncDriver` exposes `DuckDBAsyncDataDictionary` and executes savepoints."""
    conn = RecordingAsyncConn()
    driver = DuckDBAsyncDriver(conn)
    await driver.create_savepoint("sp_async_duck")
    await driver.release_savepoint("sp_async_duck")
    await driver.rollback_to_savepoint("sp_async_duck")
    assert ("execute", "SAVEPOINT sp_async_duck", None) in conn.calls
    assert isinstance(driver.data_dictionary, DuckDBAsyncDataDictionary)


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_duckdb_uuid_decimal_and_datetime_parameters_round_trip(mode: str) -> None:
    """Verify UUID, Decimal, and datetime parameters round-trip through DuckDB SQLSpec profile coercions."""
    sample_uuid = UUID("12345678-1234-5678-1234-567812345678")
    sample_decimal = Decimal("12345.67")
    sample_dt = datetime(2026, 4, 15, 10, 30, 45, tzinfo=UTC)
    sample_naive_dt = sample_dt.replace(tzinfo=None)
    if mode == "sync":
        cfg = DuckDBSyncConfig(database=":memory:", share_pool=False)
        try:
            with cfg.provide_session() as session:
                assert UUID(str(session.select_value("select ?::uuid", sample_uuid))) == sample_uuid
                assert session.select_value("select ?::decimal(10,2)", sample_decimal) == sample_decimal
                assert session.select_value("select ?::timestamp", sample_dt) == sample_naive_dt
                assert session.select_value("select ?::timestamptz", sample_dt) == sample_dt
        finally:
            cfg.close()
    else:
        acfg = DuckDBAsyncConfig(database=":memory:", share_pool=False)
        try:
            async with acfg.provide_session() as session:
                assert UUID(str(await session.select_value("select ?::uuid", sample_uuid))) == sample_uuid
                assert await session.select_value("select ?::decimal(10,2)", sample_decimal) == sample_decimal
                assert await session.select_value("select ?::timestamp", sample_dt) == sample_naive_dt
                assert await session.select_value("select ?::timestamptz", sample_dt) == sample_dt
        finally:
            await acfg.close()


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_duckdb_prepare_copy_to_query_orders_parameters(mode: str) -> None:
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


@pytest.mark.anyio
async def test_duckdb_session_context_isolation_streams_and_mark_closed() -> None:
    """Verify sync/async DuckDB session contexts yield distinct drivers, close open streams, and mark closed."""
    sync_conn = RecordingSyncConn()
    sync_cfg = DuckDBSyncConfig(
        database=":memory:unit_sync_sess",
        share_pool=False,
        connection_instance=sync_conn,
    )
    sync_stream = TrackingStream()
    with sync_cfg.provide_session("primary", timeout=5) as d1, sync_cfg.provide_session("primary") as d2:
        assert d1 is not d2
        assert isinstance(d1, DuckDBSyncDriver)
        assert isinstance(d2, DuckDBSyncDriver)
        assert d1.native_driver is sync_conn
        assert d2.native_driver is sync_conn
        compiled_copy, copy_params = d1.prepare_copy_to_query(
            "SELECT * FROM events WHERE user_id = ?",
            11,
            destination="/tmp/out.parquet",
        )
        assert "FORMAT PARQUET" in compiled_copy.upper()
        assert copy_params == (11, "/tmp/out.parquet")
        d1._register_open_stream(sync_stream)
    assert sync_stream.closed is True
    with pytest.raises(SQLSpecImproperConfigurationError, match="already closed"):
        _ = d1.connection.execute("SELECT 1")
    with pytest.raises(SQLSpecImproperConfigurationError, match="already closed"):
        _ = d2.connection.execute("SELECT 1")

    with sync_cfg.provide_connection("primary", timeout=5) as conn_ref:
        assert conn_ref is sync_conn

    async_conn = RecordingAsyncConn()
    async_cfg = DuckDBAsyncConfig(
        database=":memory:unit_async_sess",
        share_pool=False,
        connection_instance=async_conn,
    )
    async_stream = TrackingStream()
    async with async_cfg.provide_session("primary", timeout=5) as ad1, async_cfg.provide_session("primary") as ad2:
        assert ad1 is not ad2
        assert isinstance(ad1, DuckDBAsyncDriver)
        assert isinstance(ad2, DuckDBAsyncDriver)
        assert ad1.native_driver is async_conn
        assert ad2.native_driver is async_conn
        ad1._register_open_stream(async_stream)
    assert async_stream.closed is True
    with pytest.raises(SQLSpecImproperConfigurationError, match="already closed"):
        _ = ad1.connection.execute("SELECT 1")
    with pytest.raises(SQLSpecImproperConfigurationError, match="already closed"):
        _ = ad2.connection.execute("SELECT 1")

    async with async_cfg.provide_connection("primary", timeout=5) as aconn_ref:
        assert aconn_ref is async_conn


@pytest.mark.anyio
async def test_duckdb_reset_session_on_release_and_hooks() -> None:
    """Verify `reset_session_on_release=True` rolls back, resets settings, and runs extension/secret/create hooks."""
    sync_conn = RecordingSyncConn()
    sync_hooks: list[Any] = []
    sync_cfg = DuckDBSyncConfig(
        database=":memory:unit_sync_reset",
        share_pool=False,
        connection_instance=sync_conn,
        reset_session_on_release=True,
        driver_features={
            "extensions": ["json"],
            "secrets": [{"name": "s3_test", "secret_type": "s3", "value": {"region": "us-east-1"}}],
            "on_connection_create": sync_hooks.append,
        },
    )
    with sync_cfg.provide_session() as drv:
        drv.begin()
        in_tx_before = sync_conn.in_transaction
        assert in_tx_before is True
    assert len(sync_hooks) == 1
    assert sync_hooks[0] is sync_conn
    assert sync_conn.in_transaction is False
    assert "rollback" in sync_conn.tx_events
    assert ("execute", 'LOAD "json"', None) in sync_conn.calls
    assert any("CREATE OR REPLACE TEMPORARY SECRET s3_test" in sql for _, sql, _ in sync_conn.calls)
    assert ("execute", "RESET search_path", None) in sync_conn.calls

    with sync_cfg.provide_connection() as conn:
        leased_conn: object = conn
        assert leased_conn is sync_conn
    assert len(sync_hooks) == 1
    assert sync_conn.calls.count(("execute", "RESET search_path", None)) == 2

    async_conn = RecordingAsyncConn()
    async_hooks: list[Any] = []
    async_cfg = DuckDBAsyncConfig(
        database=":memory:unit_async_reset",
        share_pool=False,
        connection_instance=async_conn,
        reset_session_on_release=True,
        driver_features={
            "extensions": ["json"],
            "secrets": [{"name": "s3_async_test", "secret_type": "s3", "value": {"region": "us-west-2"}}],
            "on_connection_create": async_hooks.append,
        },
    )
    async with async_cfg.provide_session() as adrv:
        await adrv.begin()
        async_in_tx_before = async_conn.in_transaction
        assert async_in_tx_before is True
    assert len(async_hooks) == 1
    assert async_hooks[0] is async_conn
    assert async_conn.in_transaction is False
    assert "rollback" in async_conn.tx_events
    assert ("execute", 'LOAD "json"', None) in async_conn.calls
    assert any("CREATE OR REPLACE TEMPORARY SECRET s3_async_test" in sql for _, sql, _ in async_conn.calls)
    assert ("execute", "RESET search_path", None) in async_conn.calls

    async with async_cfg.provide_connection() as aconn:
        leased_aconn: object = aconn
        assert leased_aconn is async_conn
    assert len(async_hooks) == 1
    assert async_conn.calls.count(("execute", "RESET search_path", None)) == 2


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


@pytest.mark.anyio
async def test_duckdb_replicas_routing_and_derive_pool(tmp_path: Path) -> None:
    """Verify DuckDB `replicas=` routing, `read_only` preservation, and `derive_pool` specialization."""
    pri_file = tmp_path / "analytics_primary.duckdb"
    rep_file = tmp_path / "analytics_replica.duckdb"
    alt_file = tmp_path / "analytics_derived.duckdb"

    pri_sync_conn = RecordingSyncConn(rows=[{"src": "primary"}], columns=["src"])
    rep_sync_conn = RecordingSyncConn(rows=[{"src": "replica"}], columns=["src"])
    sync_hooks: list[Any] = []
    sync_hook = sync_hooks.append
    sync_cfg = DuckDBSyncConfig(
        database=str(pri_file),
        share_pool=False,
        connection_instance=pri_sync_conn,
        reset_session_on_release=True,
        driver_features={"on_connection_create": sync_hook},
        replicas=[str(rep_file)],
    )
    assert sync_cfg.has_replicas is True
    replica_cfg = sync_cfg.replica_groups["default"].specs[0].config
    assert type(replica_cfg) is DuckDBSyncConfig
    assert replica_cfg.driver_config.database == str(rep_file)
    assert replica_cfg.driver_config.read_only is True
    assert replica_cfg.connection_config.get("read_only") is True
    assert replica_cfg.driver_features.get("reset_session_on_release") is True
    assert replica_cfg.driver_features.get("on_connection_create") is sync_hook
    replica_cfg.connection_instance = cast("Any", rep_sync_conn)

    derived_from_replica = replica_cfg.derive_pool(threads=2)
    assert type(derived_from_replica) is DuckDBSyncConfig
    assert derived_from_replica.driver_config.read_only is True
    assert derived_from_replica.driver_config.threads == 2
    assert derived_from_replica.driver_config.database == str(rep_file)

    derived_sync = sync_cfg.derive_pool(database=str(alt_file), read_only=True)
    assert type(derived_sync) is DuckDBSyncConfig
    assert derived_sync.driver_config.database == str(alt_file)
    assert derived_sync.driver_config.read_only is True
    assert derived_sync.driver_features.get("reset_session_on_release") is True

    with sync_cfg.provide_replica_session() as rep_drv:
        assert rep_drv.select("SELECT 'replica' AS src") == [{"src": "replica"}]
    routing = sync_cfg.provide_routing_session()
    assert routing.select("SELECT src FROM events") == [{"src": "replica"}]
    routing.execute("INSERT INTO events (id) VALUES (1)")
    assert any(call[1] == "SELECT src FROM events" for call in rep_sync_conn.calls)
    assert any(call[1] == "INSERT INTO events (id) VALUES (1)" for call in pri_sync_conn.calls)

    pri_async_conn = RecordingAsyncConn(rows=[{"src": "primary"}], columns=["src"])
    rep_async_conn = RecordingAsyncConn(rows=[{"src": "replica"}], columns=["src"])
    async_cfg = DuckDBAsyncConfig(
        database=str(pri_file),
        share_pool=False,
        connection_instance=pri_async_conn,
        reset_session_on_release=True,
        replicas=[{"database": str(rep_file)}],
    )
    assert async_cfg.has_replicas is True
    async_replica_cfg = async_cfg.replica_groups["default"].specs[0].config
    assert type(async_replica_cfg) is DuckDBAsyncConfig
    assert async_replica_cfg.driver_config.database == str(rep_file)
    assert async_replica_cfg.driver_config.read_only is True
    assert async_replica_cfg.driver_features.get("reset_session_on_release") is True
    async_replica_cfg.connection_instance = cast("Any", rep_async_conn)

    derived_async = async_replica_cfg.derive_pool(threads=3)
    assert type(derived_async) is DuckDBAsyncConfig
    assert derived_async.driver_config.read_only is True
    assert derived_async.driver_config.threads == 3

    async with async_cfg.provide_replica_session() as arep_drv:
        assert await arep_drv.select("SELECT 'replica' AS src") == [{"src": "replica"}]
    arouting = async_cfg.provide_routing_session()
    assert await arouting.select("SELECT src FROM events") == [{"src": "replica"}]
    await arouting.execute("INSERT INTO events (id) VALUES (2)")
    assert any(call[1] == "SELECT src FROM events" for call in rep_async_conn.calls)
    assert any(call[1] == "INSERT INTO events (id) VALUES (2)" for call in pri_async_conn.calls)


@pytest.mark.anyio
@pytest.mark.parametrize("is_async_mode", [False, True])
async def test_duckdb_reconcile_and_downgrade_live_stores(is_async_mode: bool) -> None:
    """Run live DuckDB `:memory:` reconcile -> companion indexes -> Litestar & Events CRUD -> downgrade."""
    ext_cfg: dict[str, Any] = {
        "litestar": {"session_table": "vtb_sessions"},
        "events": {"queue_table": "vtb_events"},
    }
    if is_async_mode:
        cfg = DuckDBAsyncConfig(database=":memory:duck_reconcile_async", extension_config=ext_cfg)
        try:
            async with cfg.provide_session() as driver:
                ctx = MigrationContext(config=cfg, driver=driver)
                awaitable = duckdb_reconcile.reconcile(ctx)
                assert awaitable is not None
                await awaitable
                await driver.commit()

                tables = {row["table_name"] for row in await driver.data_dictionary.get_tables(driver)}
                assert {"vtb_sessions", "vtb_events"} <= tables

                await driver.execute_script("DROP INDEX idx_vtb_sessions_expires_at;")
                await driver.execute_script("DROP INDEX idx_vtb_events_channel_status;")
                re_awaitable = duckdb_reconcile.reconcile(ctx)
                assert re_awaitable is not None
                await re_awaitable
                await driver.commit()

                lit_idx = await driver.data_dictionary.get_indexes(driver, table="vtb_sessions")
                ev_idx = await driver.data_dictionary.get_indexes(driver, table="vtb_events")
                assert any(row["index_name"] == "idx_vtb_sessions_expires_at" for row in lit_idx)
                assert any(row["index_name"] == "idx_vtb_events_channel_status" for row in ev_idx)

                await driver.execute(
                    "INSERT INTO vtb_events (event_id, channel, payload_json, status) VALUES (?, ?, ?, ?)",
                    ("ev-1", "ch-a", '{"ok":true}', "pending"),
                )
                await driver.commit()
                ev_row = await driver.select_one("SELECT channel, status FROM vtb_events WHERE event_id = ?", ("ev-1",))
                assert ev_row == {"channel": "ch-a", "status": "pending"}

            lit_store = DuckDBLitestarStore(cfg)
            await lit_store.set("sess-a", b"hello", expires_in=timedelta(seconds=60))
            assert await lit_store.exists("sess-a") is True
            assert await lit_store.get("sess-a") == b"hello"
            await lit_store.delete("sess-a")
            assert await lit_store.get("sess-a") is None

            async with cfg.provide_session() as driver:
                down_awaitable = duckdb_reconcile.downgrade(MigrationContext(config=cfg, driver=driver))
                assert down_awaitable is not None
                await down_awaitable
                await driver.commit()
                tables_after = {row["table_name"] for row in await driver.data_dictionary.get_tables(driver)}
                assert "vtb_sessions" not in tables_after
                assert "vtb_events" not in tables_after
        finally:
            await cfg.close()
        return

    sync_cfg = DuckDBSyncConfig(database=":memory:duck_reconcile_sync", extension_config=ext_cfg)
    try:
        with sync_cfg.provide_session() as driver:
            ctx = MigrationContext(config=sync_cfg, driver=driver)
            assert duckdb_reconcile.reconcile(ctx) is None
            driver.commit()

            tables = {row["table_name"] for row in driver.data_dictionary.get_tables(driver)}
            assert {"vtb_sessions", "vtb_events"} <= tables

            driver.execute_script("DROP INDEX idx_vtb_sessions_expires_at;")
            driver.execute_script("DROP INDEX idx_vtb_events_channel_status;")
            assert duckdb_reconcile.reconcile(ctx) is None
            driver.commit()

            lit_idx = driver.data_dictionary.get_indexes(driver, table="vtb_sessions")
            ev_idx = driver.data_dictionary.get_indexes(driver, table="vtb_events")
            assert any(row["index_name"] == "idx_vtb_sessions_expires_at" for row in lit_idx)
            assert any(row["index_name"] == "idx_vtb_events_channel_status" for row in ev_idx)

            driver.execute(
                "INSERT INTO vtb_events (event_id, channel, payload_json, status) VALUES (?, ?, ?, ?)",
                ("ev-1", "ch-a", '{"ok":true}', "pending"),
            )
            driver.commit()
            ev_row = driver.select_one("SELECT channel, status FROM vtb_events WHERE event_id = ?", ("ev-1",))
            assert ev_row == {"channel": "ch-a", "status": "pending"}

        lit_store = DuckDBLitestarStore(sync_cfg)
        await lit_store.set("sess-s", b"sync-val", expires_in=timedelta(seconds=60))
        assert await lit_store.exists("sess-s") is True
        assert await lit_store.get("sess-s") == b"sync-val"
        await lit_store.delete("sess-s")
        assert await lit_store.get("sess-s") is None

        with sync_cfg.provide_session() as driver:
            assert duckdb_reconcile.downgrade(MigrationContext(config=sync_cfg, driver=driver)) is None
            driver.commit()
            tables_after = {row["table_name"] for row in driver.data_dictionary.get_tables(driver)}
            assert "vtb_sessions" not in tables_after
            assert "vtb_events" not in tables_after
    finally:
        sync_cfg.close()


@pytest.mark.anyio
@pytest.mark.parametrize("is_async_mode", [False, True])
async def test_duckdb_add_extension_migrations_runner_integration(tmp_path: Path, is_async_mode: bool) -> None:
    """Verify `add_extension_migrations` discovers and runs DuckDB reconcile/downgrade via MigrationCommands."""
    migrations_dir = tmp_path / "duckdb_migrations"
    migrations_dir.mkdir()

    if is_async_mode:
        cfg = DuckDBAsyncConfig(
            database=":memory:duck_runner_async",
            migration_config={"script_location": str(migrations_dir)},
        )
        cfg.add_extension_migrations(
            "litestar",
            "vertebra.extensions.sqlspec:adapters/duckdb",
            settings={"session_table": "runner_sessions"},
            migration_mode="reconcile",
        )
        cfg.add_extension_migrations(
            "events",
            "vertebra.extensions.sqlspec:adapters/duckdb",
            settings={"queue_table": "runner_events"},
            migration_mode="reconcile",
        )
        try:
            commands = cfg.get_migration_commands()
            assert [desc.name for desc in commands.extension_reconcilers] == ["litestar", "events"]
            upgrade_res = commands.upgrade()
            if upgrade_res is not None:
                await upgrade_res
            async with cfg.provide_session() as driver:
                tables = {row["table_name"] for row in await driver.data_dictionary.get_tables(driver)}
                assert {"runner_sessions", "runner_events"} <= tables
            downgrade_res = commands.downgrade("base")
            if downgrade_res is not None:
                await downgrade_res
            async with cfg.provide_session() as driver:
                tables_after = {row["table_name"] for row in await driver.data_dictionary.get_tables(driver)}
                assert not ({"runner_sessions", "runner_events"} & tables_after)
        finally:
            await cfg.close()
        return

    sync_cfg = DuckDBSyncConfig(
        database=":memory:duck_runner_sync",
        migration_config={"script_location": str(migrations_dir)},
    )
    sync_cfg.add_extension_migrations(
        "litestar",
        "vertebra.extensions.sqlspec:adapters/duckdb",
        settings={"session_table": "runner_sessions"},
        migration_mode="reconcile",
    )
    sync_cfg.add_extension_migrations(
        "events",
        "vertebra.extensions.sqlspec:adapters/duckdb",
        settings={"queue_table": "runner_events"},
        migration_mode="reconcile",
    )
    try:
        commands = sync_cfg.get_migration_commands()
        assert [desc.name for desc in commands.extension_reconcilers] == ["litestar", "events"]
        commands.upgrade()
        with sync_cfg.provide_session() as driver:
            tables = {row["table_name"] for row in driver.data_dictionary.get_tables(driver)}
            assert {"runner_sessions", "runner_events"} <= tables
        commands.downgrade("base")
        with sync_cfg.provide_session() as driver:
            tables_after = {row["table_name"] for row in driver.data_dictionary.get_tables(driver)}
            assert not ({"runner_sessions", "runner_events"} & tables_after)
    finally:
        sync_cfg.close()


class _DuckDBNestedItem(msgspec.Struct, frozen=True, rename="camel"):
    item_name: str
    item_count: int


class _DuckDBInventoryRow(msgspec.Struct, frozen=True):
    item: _DuckDBNestedItem


def test_nested_msgspec_schema_and_builder_pushdown() -> None:
    """Verify SQLSpec driver.to_schema default normalize_nested=True, ASOF join preservation, and scope hashing."""
    cfg = DuckDBSyncConfig(database=":memory:duck_nested_schema")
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


@pytest.mark.anyio
@pytest.mark.parametrize("is_async_mode", [False, True], ids=["sync", "async"])
async def test_duckdb_connection_sql_reset_stages_surface_and_chain_errors(is_async_mode: bool) -> None:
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
                    raise RuntimeError("duckdb sync baseline boom")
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
                raise RuntimeError("duckdb sync temp table drop boom")
            if "DETACH DATABASE" in sql:
                raise RuntimeError("duckdb sync detach boom")

    class _AsyncDuckResetConn:
        def __init__(self, *, fail_baseline: bool = False) -> None:
            self.closed = False
            self.in_transaction = False
            self.executed: list[str] = []
            self._fail_baseline = fail_baseline
            self._baseline_captured = False

        async def select(self, sql: str) -> list[dict[str, Any]]:
            if "duckdb_databases()" in sql:
                if self._fail_baseline:
                    raise RuntimeError("duckdb async baseline boom")
                if not self._baseline_captured:
                    self._baseline_captured = True
                    return [{"database_name": "memory"}]
                return [{"database_name": "memory"}, {"database_name": "extra_db"}]
            if "current_database()" in sql:
                return [{"db": "memory"}]
            if "duckdb_tables()" in sql:
                return [{"table_name": "tmp_tbl"}]
            return []

        async def execute(self, sql: str) -> None:
            self.executed.append(sql)
            if "DROP TABLE" in sql:
                raise RuntimeError("duckdb async temp table drop boom")
            if "DETACH DATABASE" in sql:
                raise RuntimeError("duckdb async detach boom")

    if not is_async_mode:
        conn = _SyncDuckResetConn()
        cfg = DuckDBSyncConfig(
            database=":memory:duck_sql_reset_sync",
            connection_instance=conn,
            share_pool=False,
            reset_session_on_release=True,
        )
        with (
            pytest.raises(RuntimeError, match="duckdb sync temp table drop boom") as clean_exit_info,
            cfg.provide_connection(),
        ):
            pass
        assert "RESET search_path" in conn.executed
        assert any("DETACH DATABASE" in stmt for stmt in conn.executed)
        clean_notes = clean_exit_info.value.__notes__ or []
        assert any("temp table cleanup failed" in note for note in clean_notes)
        assert any("duckdb sync detach boom" in note for note in clean_notes)

        conn_body = _SyncDuckResetConn()
        cfg_body = DuckDBSyncConfig(
            database=":memory:duck_sql_reset_body_sync",
            connection_instance=conn_body,
            share_pool=False,
            reset_session_on_release=True,
        )
        with (
            pytest.raises(ValueError, match="duckdb sync body boom") as body_info,
            cfg_body.provide_connection(),
        ):
            raise ValueError("duckdb sync body boom")
        assert "RESET search_path" in conn_body.executed
        body_notes = body_info.value.__notes__ or []
        assert any("DuckDB session reset failed" in note and "temp table drop boom" in note for note in body_notes)

        bad_baseline_cfg = DuckDBSyncConfig(
            database=":memory:duck_bad_baseline_sync",
            connection_instance=_SyncDuckResetConn(fail_baseline=True),
            share_pool=False,
            reset_session_on_release=True,
        )
        with (
            pytest.raises(RuntimeError, match="duckdb sync baseline boom"),
            bad_baseline_cfg.provide_connection(),
        ):
            pass
        return

    aconn = _AsyncDuckResetConn()
    acfg = DuckDBAsyncConfig(
        database=":memory:duck_sql_reset_async",
        connection_instance=aconn,
        share_pool=False,
        reset_session_on_release=True,
    )
    with pytest.raises(RuntimeError, match="duckdb async temp table drop boom") as async_clean_info:
        async with acfg.provide_connection():
            pass
    assert "RESET search_path" in aconn.executed
    assert any("DETACH DATABASE" in stmt for stmt in aconn.executed)
    async_clean_notes = async_clean_info.value.__notes__ or []
    assert any("async temp table cleanup failed" in note for note in async_clean_notes)
    assert any("duckdb async detach boom" in note for note in async_clean_notes)

    aconn_body = _AsyncDuckResetConn()
    acfg_body = DuckDBAsyncConfig(
        database=":memory:duck_sql_reset_body_async",
        connection_instance=aconn_body,
        share_pool=False,
        reset_session_on_release=True,
    )
    with pytest.raises(ValueError, match="duckdb async body boom") as async_body_info:
        async with acfg_body.provide_connection():
            raise ValueError("duckdb async body boom")
    assert "RESET search_path" in aconn_body.executed
    async_body_notes = async_body_info.value.__notes__ or []
    assert any(
        "DuckDB async session reset failed" in note and "temp table drop boom" in note for note in async_body_notes
    )

    bad_async_baseline_cfg = DuckDBAsyncConfig(
        database=":memory:duck_bad_baseline_async",
        connection_instance=_AsyncDuckResetConn(fail_baseline=True),
        share_pool=False,
        reset_session_on_release=True,
    )
    with pytest.raises(RuntimeError, match="duckdb async baseline boom"):
        async with bad_async_baseline_cfg.provide_connection():
            pass


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_duckdb_raw_select_executor_skips_sql_result_and_preserves_wire_formats(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Real DuckDB drivers bypass SQLResult on warm select* calls while preserving Struct, wire, and raw JSON."""

    @dataclass
    class _ItemRow:
        id: int
        name: str

    class _ItemStruct(msgspec.Struct, frozen=True, gc=False, kw_only=True):
        id: int
        name: str

    cfg: DuckDBSyncConfig | DuckDBAsyncConfig = (
        DuckDBSyncConfig(database=":memory:", share_pool=False)
        if mode == "sync"
        else DuckDBAsyncConfig(database=":memory:", share_pool=False)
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
                driver.execute_script("CREATE TABLE items (id INTEGER, name VARCHAR, payload JSON);"),
            )
            await settle(
                mode,
                driver.execute_many(
                    "INSERT INTO items (id, name, payload) VALUES (?, ?, ?)",
                    [(1, "alpha", '{"k": 1}'), (2, "beta", '{"k": 2}')],
                ),
            )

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


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_duckdb_raw_select_executor_dynamic_secrets_and_subclass_overrides(
    mode: Literal["sync", "async"],
) -> None:
    """Dynamic DuckDB secrets bind execute_with_description for raw selects and subclasses disable fast path."""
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
        SyncDuckDBDriver(DuckDBConfig(secrets=(secret,)))
        if mode == "sync"
        else AsyncDuckDBDriver(DuckDBConfig(secrets=(secret,)))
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

    execute_calls = 0
    if mode == "sync":

        class _ExecuteSubSync(DuckDBSyncDriver):
            def execute(self, statement: Any, /, *parameters: Any, **kwargs: Any) -> Any:
                nonlocal execute_calls
                execute_calls += 1
                return super().execute(statement, *parameters, **kwargs)

        class _CursorSubSync(DuckDBSyncDriver):
            def with_cursor(self, connection: Any) -> Any:
                return super().with_cursor(connection)

        plain_native: Any = SyncDuckDBDriver(DuckDBConfig(database=":memory:"))
        exec_driver: Any = _ExecuteSubSync(plain_native)
        cursor_driver: Any = _CursorSubSync(plain_native)
    else:

        class _ExecuteSubAsync(DuckDBAsyncDriver):
            async def execute(self, statement: Any, /, *parameters: Any, **kwargs: Any) -> Any:
                nonlocal execute_calls
                execute_calls += 1
                return await super().execute(statement, *parameters, **kwargs)

        class _CursorSubAsync(DuckDBAsyncDriver):
            def with_cursor(self, connection: Any) -> Any:
                return super().with_cursor(connection)

        plain_native = AsyncDuckDBDriver(DuckDBConfig(database=":memory:"))
        exec_driver = _ExecuteSubAsync(plain_native)
        cursor_driver = _CursorSubAsync(plain_native)

    try:
        assert exec_driver._raw_select_executor is None
        assert cursor_driver._raw_select_executor is None
        assert await settle(mode, exec_driver.select_one("SELECT 1 AS a")) == {"a": 1}
        assert await settle(mode, exec_driver.select_one("SELECT 1 AS a")) == {"a": 1}
        assert execute_calls == 2
    finally:
        await settle(mode, plain_native.close())
