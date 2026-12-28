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
from sqlspec.exceptions import OperationalError
from sqlspec.migrations.context import MigrationContext
from sqlspec.utils.schema import to_schema as sqlspec_to_schema

from tests._support import enter_context, settle
from tests._support.sql import RecordingAsyncConn, RecordingSyncConn, TrackingStream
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
from vertebra.extensions.sqlspec.adapters.duckdb.core import map_duckdb_exception
from vertebra.typing import ImproperConfigurationError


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


async def test_duckdb_reconcile_and_downgrade_live_stores(mode: Literal["sync", "async"]) -> None:
    """Run live DuckDB `:memory:` reconcile -> companion indexes -> Litestar & Events CRUD -> downgrade."""
    cfg_cls: type[Any] = DuckDBAsyncConfig if mode == "async" else DuckDBSyncConfig
    cfg = cfg_cls(
        database=f":memory:duck_reconcile_{mode}",
        extension_config={"litestar": {"session_table": "vtb_sessions"}, "events": {"queue_table": "vtb_events"}},
    )
    reconcile_fn: Any = duckdb_reconcile.reconcile
    downgrade_fn: Any = duckdb_reconcile.downgrade
    try:
        async with enter_context(mode, cfg.provide_session()) as driver:
            ctx = MigrationContext(config=cfg, driver=driver)
            assert await settle(mode, reconcile_fn(ctx)) is None
            await settle(mode, driver.commit())
            tables = {row["table_name"] for row in await settle(mode, driver.data_dictionary.get_tables(driver))}
            assert {"vtb_sessions", "vtb_events"} <= tables

            await settle(mode, driver.execute_script("DROP INDEX idx_vtb_sessions_expires_at;"))
            await settle(mode, driver.execute_script("DROP INDEX idx_vtb_events_channel_status;"))
            assert await settle(mode, reconcile_fn(ctx)) is None
            await settle(mode, driver.commit())

            lit_idx = await settle(mode, driver.data_dictionary.get_indexes(driver, table="vtb_sessions"))
            ev_idx = await settle(mode, driver.data_dictionary.get_indexes(driver, table="vtb_events"))
            assert any(row["index_name"] == "idx_vtb_sessions_expires_at" for row in lit_idx)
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

        lit_store = DuckDBLitestarStore(cfg)
        await lit_store.set("sess-a", b"hello", expires_in=timedelta(seconds=60))
        assert await lit_store.exists("sess-a") is True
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


async def test_duckdb_add_extension_migrations_runner_integration(
    tmp_path: Path,
    mode: Literal["sync", "async"],
) -> None:
    """Verify `add_extension_migrations` discovers and runs DuckDB reconcile/downgrade via MigrationCommands."""
    migrations_dir = tmp_path / "duckdb_migrations"
    migrations_dir.mkdir()
    cfg_cls: type[Any] = DuckDBAsyncConfig if mode == "async" else DuckDBSyncConfig
    cfg = cfg_cls(database=f":memory:duck_runner_{mode}", migration_config={"script_location": str(migrations_dir)})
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

    cfg: Any = (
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
