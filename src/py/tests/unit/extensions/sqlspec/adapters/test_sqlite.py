"""Unit tests for Vertebra SQLSpec SQLite adapter."""

import asyncio
import importlib.util
import sys
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from importlib import import_module
from pathlib import Path
from typing import Any, Literal

import msgspec
import pytest
from sqlspec import SQLResult
from sqlspec.config import ADKConfig
from sqlspec.core import SQL, ParameterStyle
from sqlspec.core._pipeline import StatementPipelineRegistry
from sqlspec.migrations.context import MigrationContext

from tests.unit.db._doubles import settle
from tests.unit.extensions.sqlspec._doubles import enter_context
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
from vertebra.extensions.sqlspec.adapters.sqlite.adk import (
    SQLiteADKConfig,
    SQLiteAsyncADKArtifactStore,
    SQLiteAsyncADKMemoryStore,
    SQLiteAsyncADKStore,
    SQLiteSyncADKArtifactStore,
    SQLiteSyncADKMemoryStore,
    SQLiteSyncADKStore,
)
from vertebra.extensions.sqlspec.adapters.sqlite.core import (
    cosine_similarity,
    extension_pragma_statements,
    pack_embedding,
    unpack_embedding,
    validate_fts_options,
)
from vertebra.extensions.sqlspec.adapters.sqlite.core import (
    default_statement_config as sqlite_default_statement_config,
)
from vertebra.extensions.sqlspec.adapters.sqlite.core import (
    driver_profile as sqlite_driver_profile,
)
from vertebra.extensions.sqlspec.statement import build_cached_statement_config
from vertebra.storage import ArtifactReference
from vertebra.typing import ImproperConfigurationError, MissingDependencyError
from vertebra.utils.serializers import decode_json, encode_json


def test_sqlite_statement_config_uses_vertebra_json_codecs() -> None:
    first = sqlite_default_statement_config()
    second = sqlite_default_statement_config()
    assert first.parameter_config is not second.parameter_config
    assert first.parameter_config.json_serializer is encode_json
    assert first.parameter_config.json_deserializer is decode_json
    assert sqlite_driver_profile().extras["json_serializer"] is encode_json
    assert sqlite_driver_profile().extras["json_deserializer"] is decode_json


def test_sqlite_core_julian_embeddings_pragmas_and_fts_validation() -> None:
    """Verify SQLite Julian Day timestamps, IEEE-754 vector packing, PRAGMA rendering, and FTS validation."""
    now = datetime(2026, 11, 16, 12, 30, 0, tzinfo=UTC)
    julian = datetime_to_julian(now)
    assert julian is not None
    restored = julian_to_datetime(julian)
    assert restored is not None
    assert abs((restored - now).total_seconds()) < 1e-3
    assert julian_to_datetime("2026-11-16T12:30:00") == datetime(2026, 11, 16, 12, 30, 0, tzinfo=UTC)

    blob = pack_embedding([1.0, 0.0, 0.5])
    assert blob is not None
    unpacked = unpack_embedding(blob)
    assert unpacked is not None
    assert cosine_similarity(unpacked, [1.0, 0.0, 0.5]) == pytest.approx(1.0, abs=1e-6)
    assert cosine_similarity([1.0, 0.0], [0.0, 1.0]) == pytest.approx(0.0, abs=1e-6)

    class _FakeCfg:
        extension_config = {
            "litestar": {"pragma_profile": True, "pragma_overrides": {"synchronous": "NORMAL"}},
            "adk": {"fts_tokenize": "porter unicode61", "fts_detail": "column"},
        }

    pragmas = extension_pragma_statements(_FakeCfg(), "litestar")
    assert any(stmt.startswith("PRAGMA foreign_keys = ON") for stmt in pragmas)
    assert "PRAGMA synchronous = NORMAL" in pragmas
    assert validate_fts_options(_FakeCfg()) == {"tokenize": "porter unicode61", "detail": "column"}

    class _BadFtsCfg:
        extension_config = {"adk": {"fts_detail": "bogus"}}

    with pytest.raises(ImproperConfigurationError):
        validate_fts_options(_BadFtsCfg())


def test_sqlite_real_driver_execution_dictionary_litestar_and_adk(tmp_path: Path) -> None:
    """Execute real SQLite queries, transactions, DataDictionary inspection, Litestar sessions, and ADK stores."""
    db_path = tmp_path / "sqlspec_unit.db"
    cfg = SQLiteSyncConfig(
        database=str(db_path),
        extension_config={"litestar": {"pragma_profile": True}},
    )
    with cfg.provide_session() as driver:
        assert isinstance(driver, SQLiteSyncDriver)
        driver.execute_script("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL, meta TEXT);")
        driver.execute_many(
            "INSERT INTO items (id, name, meta) VALUES (?, ?, ?)", [(1, "alpha", "{}"), (2, "beta", "{}")]
        )
        driver.commit()

        row = driver.select_one("SELECT id, name FROM items WHERE id = :item_id", {"item_id": 2})
        assert row == {"id": 2, "name": "beta"}

        version = driver.data_dictionary.get_version(driver)
        assert version is not None
        assert version.major >= 3
        columns = driver.data_dictionary.get_columns(driver, "items")
        assert [col["column_name"] for col in columns] == ["id", "name", "meta"]

    litestar_store = SQLiteLitestarStore(cfg)
    assert isinstance(SQLiteSyncDataDictionary(), SQLiteSyncDataDictionary)

    asyncio.run(litestar_store.create_table())
    asyncio.run(litestar_store.set("sess-1", b"payload", expires_in=timedelta(seconds=60)))
    assert asyncio.run(litestar_store.get("sess-1")) == b"payload"
    asyncio.run(litestar_store.delete("sess-1"))
    assert asyncio.run(litestar_store.get("sess-1")) is None

    events_store = SQLiteEventQueueStore(cfg)
    assert events_store._column_types() == ("TEXT", "TEXT", "TIMESTAMP")
    adk_store = SQLiteSyncADKStore(cfg)
    adk_store.create_tables()
    created = adk_store.create_session("s1", "demo_app", "user_1", {"step": 1})
    assert created["id"] == "s1"
    loaded = adk_store.get_session("demo_app", "user_1", "s1")
    assert loaded is not None
    assert loaded["state"] == {"step": 1}


@pytest.mark.anyio
async def test_sqlite_real_async_driver_execution(tmp_path: Path) -> None:
    """Verify real `SQLiteAsyncConfig` and `SQLiteAsyncDriver` async query and data-dictionary flows."""
    cfg = SQLiteAsyncConfig(database=str(tmp_path / "async_unit.db"))
    async with cfg.provide_session() as driver:
        assert isinstance(driver, SQLiteAsyncDriver)
        await driver.execute_script("CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT NOT NULL);")
        await driver.execute("INSERT INTO users (id, email) VALUES (?, ?)", (10, "a@example.com"))
        await driver.commit()
        found = await driver.select_one("SELECT email FROM users WHERE id = ?", (10,))
        assert found == {"email": "a@example.com"}
        version = await driver.data_dictionary.get_version(driver)
        assert version is not None
        assert isinstance(driver.data_dictionary, SQLiteAsyncDataDictionary)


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


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_sqlite_named_parameters_round_trip_through_session(mode: str) -> None:
    """Verify repeated `:name` bindings and literal `':x'` strings round-trip through SQLite sessions."""
    if mode == "sync":
        cfg = SQLiteSyncConfig(database=":memory:", share_pool=False)
        with cfg.provide_session() as driver:
            row = driver.select_one("select :a as a, :b as b, :a as c", {"a": 1, "b": 2})
            assert row == {"a": 1, "b": 2, "c": 1}
            literal_row = driver.select_one("select :a as a, ':x' as lit", {"a": 1})
            assert literal_row == {"a": 1, "lit": ":x"}
    else:
        acfg = SQLiteAsyncConfig(database=":memory:", share_pool=False)
        async with acfg.provide_session() as driver:
            row = await driver.select_one("select :a as a, :b as b, :a as c", {"a": 1, "b": 2})
            assert row == {"a": 1, "b": 2, "c": 1}
            literal_row = await driver.select_one("select :a as a, ':x' as lit", {"a": 1})
            assert literal_row == {"a": 1, "lit": ":x"}


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_sqlite_named_execute_many_inserts_all_rows(mode: str) -> None:
    """Verify `execute_many` with named dict batches inserts all rows and reports `rows_affected`."""
    batch = [
        {"a": 1, "b": "one"},
        {"a": 2, "b": "two"},
        {"a": 3, "b": "three"},
    ]
    if mode == "sync":
        cfg = SQLiteSyncConfig(database=":memory:", share_pool=False)
        with cfg.provide_session() as driver:
            driver.execute_script("CREATE TABLE pairs (a INTEGER PRIMARY KEY, b TEXT NOT NULL);")
            result = driver.execute_many("INSERT INTO pairs (a, b) VALUES (:a, :b)", batch)
            assert result.rows_affected == 3
            rows = driver.select("SELECT a, b FROM pairs ORDER BY a")
            assert rows == batch
    else:
        acfg = SQLiteAsyncConfig(database=":memory:", share_pool=False)
        async with acfg.provide_session() as driver:
            await driver.execute_script("CREATE TABLE pairs (a INTEGER PRIMARY KEY, b TEXT NOT NULL);")
            result = await driver.execute_many("INSERT INTO pairs (a, b) VALUES (:a, :b)", batch)
            assert result.rows_affected == 3
            rows = await driver.select("SELECT a, b FROM pairs ORDER BY a")
            assert rows == batch


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_sqlite_select_to_arrow_with_named_parameters(mode: str) -> None:
    """Verify `select_to_arrow` with `:name` parameters returns the expected single row in sync and async modes."""
    if mode == "sync":
        cfg = SQLiteSyncConfig(database=":memory:", share_pool=False)
        with cfg.provide_session() as driver:
            arrow_result = driver.select_to_arrow("select :a as a", {"a": 7})
            assert arrow_result.to_dict() == [{"a": 7}]
    else:
        acfg = SQLiteAsyncConfig(database=":memory:", share_pool=False)
        async with acfg.provide_session() as driver:
            arrow_result = await driver.select_to_arrow("select :a as a", {"a": 7})
            assert arrow_result.to_dict() == [{"a": 7}]


@pytest.mark.anyio
async def test_sqlite_concurrent_sessions_yield_distinct_drivers_and_share_shared_memory_broker() -> None:
    """Verify concurrent sessions yield distinct drivers while shared `:memory:` URIs reuse the registry broker."""
    sync_cfg = SQLiteSyncConfig(
        connection_config={"database": "file::memory:?cache=shared", "uri": True},
        share_pool=True,
    )
    with sync_cfg.provide_session("primary", timeout=5) as drv1, sync_cfg.provide_session("primary") as drv2:
        assert drv1 is not drv2
        assert isinstance(drv1, SQLiteSyncDriver)
        assert isinstance(drv2, SQLiteSyncDriver)
        assert drv1.native_driver is drv2.native_driver
        drv1.execute_script("CREATE TABLE IF NOT EXISTS shared_sync (id INTEGER PRIMARY KEY);")
        drv1.execute("INSERT INTO shared_sync (id) VALUES (?)", (1,))
        assert drv2.select_one("SELECT id FROM shared_sync WHERE id = ?", (1,)) == {"id": 1}
    sync_cfg.close()

    async_cfg = SQLiteAsyncConfig(
        connection_config={"database": "file::memory:?cache=shared", "uri": True},
        share_pool=True,
    )
    async with async_cfg.provide_session() as adrv1, async_cfg.provide_session() as adrv2:
        assert adrv1 is not adrv2
        assert isinstance(adrv1, SQLiteAsyncDriver)
        assert isinstance(adrv2, SQLiteAsyncDriver)
        assert adrv1.native_driver is adrv2.native_driver
        await adrv1.execute_script("CREATE TABLE IF NOT EXISTS shared_async (id INTEGER PRIMARY KEY);")
        await adrv1.execute("INSERT INTO shared_async (id) VALUES (?)", (2,))
        assert await adrv2.select_one("SELECT id FROM shared_async WHERE id = ?", (2,)) == {"id": 2}
    await async_cfg.close()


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


@pytest.mark.anyio
async def test_sqlite_reset_session_on_release_and_connection_hooks(tmp_path: Path) -> None:
    """Verify `reset_session_on_release=True` rolls back uncommitted work, cleans temp tables, and runs hooks."""
    sync_hooks: list[Any] = []
    sync_cfg = SQLiteSyncConfig(
        database=str(tmp_path / "reset_sync.db"),
        share_pool=False,
        reset_session_on_release=True,
        driver_features={"pragmas": {"cache_size": -2000}, "on_connection_create": sync_hooks.append},
    )
    with sync_cfg.provide_session() as drv:
        drv.execute("CREATE TABLE t_reset (id INTEGER PRIMARY KEY);")
        drv.begin()
        drv.execute("INSERT INTO t_reset (id) VALUES (?)", (1,))
        assert drv.native_driver.in_transaction is True
    assert len(sync_hooks) == 1
    with sync_cfg.provide_connection() as conn:
        assert conn is sync_hooks[0]
        assert conn.in_transaction is False
        assert conn.select("SELECT id FROM t_reset") == []
    sync_cfg.close()

    async_hooks: list[Any] = []
    async_cfg = SQLiteAsyncConfig(
        database=str(tmp_path / "reset_async.db"),
        share_pool=False,
        reset_session_on_release=True,
        driver_features={"pragmas": {"cache_size": -2000}, "on_connection_create": async_hooks.append},
    )
    async with async_cfg.provide_session() as adrv:
        await adrv.execute("CREATE TABLE t_reset_async (id INTEGER PRIMARY KEY);")
        await adrv.begin()
        await adrv.execute("INSERT INTO t_reset_async (id) VALUES (?)", (1,))
        assert adrv.native_driver.in_transaction is True
    assert len(async_hooks) == 1
    async with async_cfg.provide_connection() as aconn:
        assert aconn is async_hooks[0]
        assert aconn.in_transaction is False
        assert await aconn.select("SELECT id FROM t_reset_async") == []
    await async_cfg.close()


@pytest.mark.anyio
async def test_sqlite_replicas_read_routing_and_select_to_storage(tmp_path: Path) -> None:
    """Verify SQLite `replicas=` routes read sessions to read-only replicas and streams `select_to_storage`."""
    primary_path = tmp_path / "primary.db"
    replica_path = tmp_path / "replica.db"
    for db_file, label in ((primary_path, "from-primary"), (replica_path, "from-replica")):
        seed_cfg = SQLiteSyncConfig(database=str(db_file), share_pool=False)
        with seed_cfg.provide_session() as drv:
            drv.execute("CREATE TABLE notes (id INTEGER PRIMARY KEY, label TEXT NOT NULL);")
            drv.execute("INSERT INTO notes (id, label) VALUES (?, ?)", (1, label))
            drv.commit()
        seed_cfg.close()

    sync_cfg = SQLiteSyncConfig(
        database=str(primary_path),
        share_pool=False,
        replicas=[f"file:{replica_path}?mode=ro"],
    )
    assert sync_cfg.has_replicas is True
    with sync_cfg.provide_replica_session() as rep_drv:
        assert rep_drv.select_one("SELECT label FROM notes WHERE id = ?", (1,)) == {"label": "from-replica"}
    routing = sync_cfg.provide_routing_session()
    assert routing.select("SELECT label FROM notes WHERE id = ?", (1,)) == [{"label": "from-replica"}]
    routing.execute("INSERT INTO notes (id, label) VALUES (2, 'written-primary')")
    with sync_cfg.provide_session() as pri_drv:
        assert pri_drv.select_one("SELECT label FROM notes WHERE id = ?", (2,)) == {"label": "written-primary"}
        export_path = tmp_path / "sqlite_sync_export.parquet"
        job = pri_drv.select_to_storage("SELECT id, label FROM notes", export_path, format_hint="parquet")
        assert export_path.exists()
        assert job.telemetry.get("rows_processed") == 2
    sync_cfg.close()

    async_cfg = SQLiteAsyncConfig(
        database=str(primary_path),
        share_pool=False,
        replicas=[f"file:{replica_path}?mode=ro"],
    )
    assert async_cfg.has_replicas is True
    async with async_cfg.provide_replica_session() as arep_drv:
        assert await arep_drv.select_one("SELECT label FROM notes WHERE id = ?", (1,)) == {"label": "from-replica"}
    arouting = async_cfg.provide_routing_session()
    assert await arouting.select("SELECT label FROM notes WHERE id = ?", (1,)) == [{"label": "from-replica"}]
    async with async_cfg.provide_session() as apri_drv:
        async_export = tmp_path / "sqlite_async_export.parquet"
        ajob = await apri_drv.select_to_storage("SELECT id, label FROM notes", async_export, format_hint="parquet")
        assert async_export.exists()
        assert ajob.telemetry.get("rows_processed") == 2
    await async_cfg.close()


def test_sqlite_adk_config_and_missing_dependency(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify SQLite ADK aligned config keys and MissingDependencyError without google-adk."""
    adk_module = import_module("vertebra.extensions.sqlspec.adapters.sqlite.adk")

    expected_keys = {
        "memory_table",
        "enable_memory",
        "memory_use_fts",
        "memory_max_results",
        "memory_retention_days",
        "artifact_table",
        "use_fts",
        "owner_id_column",
        "pragma_overrides",
        "fts_tokenize",
        "fts_detail",
    }
    config_keys = set(SQLiteADKConfig.__optional_keys__) | set(ADKConfig.__optional_keys__)
    assert expected_keys <= config_keys

    adk_file = Path(adk_module.__file__ or "")
    spec = importlib.util.spec_from_file_location("_test_sqlite_adk_missing_dep", adk_file)
    assert spec is not None
    assert spec.loader is not None
    with monkeypatch.context() as mp:
        for mod_name in list(sys.modules):
            if mod_name == "google.adk" or mod_name.startswith("google.adk."):
                mp.setitem(sys.modules, mod_name, None)
            elif mod_name == "sqlspec.extensions.adk" or mod_name.startswith("sqlspec.extensions.adk."):
                mp.delitem(sys.modules, mod_name, raising=False)
        mp.setitem(sys.modules, "google.adk", None)
        isolated_mod = importlib.util.module_from_spec(spec)
        with pytest.raises(MissingDependencyError) as exc_info:
            spec.loader.exec_module(isolated_mod)
        assert exc_info.value.package == "google-adk"
        assert exc_info.value.install_package == "google-adk"


@pytest.mark.anyio
@pytest.mark.parametrize("is_async_mode", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("db_target", [":memory:", "file"])
async def test_sqlite_adk_session_deltas_events_and_missing_tables(
    tmp_path: Path,
    is_async_mode: bool,
    db_target: str,
) -> None:
    """Verify SQLite ADK session deltas, merged state returns, event limits, and missing-table behavior."""
    database = ":memory:" if db_target == ":memory:" else str(tmp_path / f"adk_{is_async_mode}.db")
    adk_ext: dict[str, Any] = {
        "adk": {
            "pragma_overrides": {"synchronous": "NORMAL"},
            "memory_retention_days": 30,
        }
    }
    ts1 = datetime(2026, 11, 17, 4, 0, tzinfo=UTC)
    ts2 = ts1 + timedelta(seconds=5)
    ev1: Any = {
        "id": "ev-1",
        "app_name": "app-1",
        "user_id": "user-1",
        "session_id": "sess-1",
        "invocation_id": "inv-1",
        "timestamp": ts1,
        "event_data": {"author": "user", "seq": 1},
    }
    ev2: Any = {
        "id": "ev-2",
        "app_name": "app-1",
        "user_id": "user-1",
        "session_id": "sess-1",
        "invocation_id": "inv-2",
        "timestamp": ts2,
        "event_data": {"author": "agent", "seq": 2},
    }
    bad_ev: Any = {**ev1, "user_id": "other-user"}
    missing_ev: Any = {**ev1, "session_id": "missing-sess"}

    if not is_async_mode:
        cfg = SQLiteSyncConfig(database=database, share_pool=False, extension_config=adk_ext)
        store = SQLiteSyncADKStore(cfg)
        assert store.get_session("app-1", "user-1", "sess-1") is None
        assert store.list_sessions("app-1", "user-1") == []
        assert store.get_events("app-1", "user-1", "sess-1") == []
        assert store.get_app_state("app-1") is None
        assert store.get_user_state("app-1", "user-1") is None
        assert store.get_metadata("schema_ver") is None

        store.create_tables()
        created = store.create_session(
            "sess-1",
            "app-1",
            "user-1",
            {"local": 1},
            app_state_delta={"app:theme": "dark"},
            user_state_delta={"user:lang": "en"},
        )
        assert created["state"] == {"local": 1, "app:theme": "dark", "user:lang": "en"}
        assert store.get_app_state("app-1") == {"app:theme": "dark"}
        assert store.get_user_state("app-1", "user-1") == {"user:lang": "en"}

        second = store.create_session("sess-2", "app-1", "user-1", {"local": 10})
        assert second["state"] == {"local": 10, "app:theme": "dark", "user:lang": "en"}

        updated = store.append_event_and_update_state(
            ev1,
            "app-1",
            "user-1",
            "sess-1",
            {"local": 2},
            app_state_delta={"app:count": 5},
            user_state_delta={"user:tier": "pro"},
        )
        assert updated["state"] == {
            "local": 2,
            "app:theme": "dark",
            "app:count": 5,
            "user:lang": "en",
            "user:tier": "pro",
        }
        store.append_event(ev2)
        assert [e["id"] for e in store.get_events("app-1", "user-1", "sess-1")] == ["ev-1", "ev-2"]
        assert [e["id"] for e in store.get_events("app-1", "user-1", "sess-1", limit=1)] == ["ev-2"]
        assert store.get_events("app-1", "user-1", "sess-1", limit=0) == []

        with pytest.raises(ValueError, match="event_record scope") as scope_exc:
            store.append_event_and_update_state(bad_ev, "app-1", "user-1", "sess-1", {})
        assert (
            str(scope_exc.value)
            == "event_record scope ('app-1', 'other-user', 'sess-1') does not match ('app-1', 'user-1', 'sess-1')"
        )
        with pytest.raises(ValueError, match="not found during append_event_and_update_state") as missing_sess_exc:
            store.append_event_and_update_state(missing_ev, "app-1", "user-1", "missing-sess", {})
        assert str(missing_sess_exc.value) == "Session missing-sess not found during append_event_and_update_state."
        with pytest.raises(ValueError, match="not found"):
            store.append_event(missing_ev)

        renewed = store.get_session("app-1", "user-1", "sess-1", renew_for=60)
        assert renewed is not None
        assert renewed["update_time"] >= updated["update_time"]
        store.set_metadata("schema_ver", "1")
        assert store.get_metadata("schema_ver") == "1"
        cfg.close()
        return

    acfg = SQLiteAsyncConfig(database=database, share_pool=False, extension_config=adk_ext)
    astore = SQLiteAsyncADKStore(acfg)
    assert await astore.get_session("app-1", "user-1", "sess-1") is None
    assert await astore.list_sessions("app-1", "user-1") == []
    assert await astore.get_events("app-1", "user-1", "sess-1") == []
    assert await astore.get_app_state("app-1") is None
    assert await astore.get_user_state("app-1", "user-1") is None
    assert await astore.get_metadata("schema_ver") is None

    await astore.create_tables()
    created_a = await astore.create_session(
        "sess-1",
        "app-1",
        "user-1",
        {"local": 1},
        app_state_delta={"app:theme": "dark"},
        user_state_delta={"user:lang": "en"},
    )
    assert created_a["state"] == {"local": 1, "app:theme": "dark", "user:lang": "en"}
    assert await astore.get_app_state("app-1") == {"app:theme": "dark"}
    assert await astore.get_user_state("app-1", "user-1") == {"user:lang": "en"}

    second_a = await astore.create_session("sess-2", "app-1", "user-1", {"local": 10})
    assert second_a["state"] == {"local": 10, "app:theme": "dark", "user:lang": "en"}

    updated_a = await astore.append_event_and_update_state(
        ev1,
        "app-1",
        "user-1",
        "sess-1",
        {"local": 2},
        app_state_delta={"app:count": 5},
        user_state_delta={"user:tier": "pro"},
    )
    assert updated_a["state"] == {
        "local": 2,
        "app:theme": "dark",
        "app:count": 5,
        "user:lang": "en",
        "user:tier": "pro",
    }
    await astore.append_event(ev2)
    assert [e["id"] for e in await astore.get_events("app-1", "user-1", "sess-1")] == ["ev-1", "ev-2"]
    assert [e["id"] for e in await astore.get_events("app-1", "user-1", "sess-1", limit=1)] == ["ev-2"]
    assert await astore.get_events("app-1", "user-1", "sess-1", limit=0) == []

    with pytest.raises(ValueError, match="event_record scope") as async_scope_exc:
        await astore.append_event_and_update_state(bad_ev, "app-1", "user-1", "sess-1", {})
    assert (
        str(async_scope_exc.value)
        == "event_record scope ('app-1', 'other-user', 'sess-1') does not match ('app-1', 'user-1', 'sess-1')"
    )
    with pytest.raises(ValueError, match="not found during append_event_and_update_state") as async_missing_sess_exc:
        await astore.append_event_and_update_state(missing_ev, "app-1", "user-1", "missing-sess", {})
    assert str(async_missing_sess_exc.value) == "Session missing-sess not found during append_event_and_update_state."
    with pytest.raises(ValueError, match="not found"):
        await astore.append_event(missing_ev)

    renewed_a = await astore.get_session("app-1", "user-1", "sess-1", renew_for=60)
    assert renewed_a is not None
    assert renewed_a["update_time"] >= updated_a["update_time"]
    await astore.set_metadata("schema_ver", "1")
    assert await astore.get_metadata("schema_ver") == "1"
    await acfg.close()


@pytest.mark.anyio
@pytest.mark.parametrize("is_async_mode", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("fts_key", ["memory_use_fts", "use_fts", "disabled"])
async def test_sqlite_adk_memory_search_and_owner_scoped_delete(
    tmp_path: Path,
    is_async_mode: bool,
    fts_key: str,
) -> None:
    """Verify SQLite ADK memory FTS5/LIKE search, cosine reranking, and owner-scoped delete_entries_by_session."""
    adk_cfg: dict[str, Any] = {
        "memory_table": "adk_memory_custom",
        "enable_memory": True,
        "memory_max_results": 10,
        "memory_retention_days": 14,
    }
    if fts_key != "disabled":
        adk_cfg[fts_key] = True
    else:
        adk_cfg["memory_use_fts"] = False

    now = datetime.now(UTC)
    old_ts = now - timedelta(days=30)
    entries: list[Any] = [
        {
            "id": "m1",
            "session_id": "s1",
            "app_name": "app-a",
            "user_id": "u1",
            "scope": "user",
            "event_id": "e1",
            "author": "user",
            "timestamp": now,
            "content_json": {"text": "postgres migration checklist"},
            "content_text": "postgres migration checklist",
            "metadata_json": {"tag": "db"},
            "inserted_at": now,
            "embedding": [0.1, 0.9],
        },
        {
            "id": "m2",
            "session_id": "s1",
            "app_name": "app-a",
            "user_id": "u2",
            "scope": "user",
            "event_id": "e2",
            "author": "user",
            "timestamp": now,
            "content_json": {"text": "postgres backup policy"},
            "content_text": "postgres backup policy",
            "metadata_json": None,
            "inserted_at": now,
            "embedding": [0.9, 0.1],
        },
        {
            "id": "m3",
            "session_id": "s1",
            "app_name": "app-b",
            "user_id": "u1",
            "scope": "app",
            "event_id": "e3",
            "author": "agent",
            "timestamp": old_ts,
            "content_json": {"text": "postgres shared knowledge"},
            "content_text": "postgres shared knowledge",
            "metadata_json": None,
            "inserted_at": old_ts,
            "embedding": [1.0, 0.0],
        },
        {
            "id": "m4",
            "session_id": "s2",
            "app_name": "app-a",
            "user_id": "u1",
            "scope": "user",
            "event_id": "e4",
            "author": "user",
            "timestamp": now,
            "content_json": {"text": "postgres connection pool"},
            "content_text": "postgres connection pool",
            "metadata_json": None,
            "inserted_at": now,
            "embedding": [0.95, 0.05],
        },
    ]

    if not is_async_mode:
        cfg = SQLiteSyncConfig(
            database=str(tmp_path / f"mem_sync_{fts_key}.db"),
            share_pool=False,
            extension_config={"adk": adk_cfg},
        )
        mem = SQLiteSyncADKMemoryStore(cfg)
        assert mem.use_fts is (fts_key != "disabled")
        mem.create_tables()
        assert mem.insert_memory_entries(entries) == 4
        assert mem.insert_memory_entries([entries[0]]) == 0

        hits = mem.search_entries("postgres", "app-a", "u1", embedding=[1.0, 0.0])
        assert [h["id"] for h in hits] == ["m4", "m1"]
        assert mem.search_entries("postgres", "app-a", "u1", scope_filter="app") == []

        deleted = mem.delete_entries_by_session("s1", "app-a", "u1")
        assert deleted == 1
        assert [h["id"] for h in mem.search_entries("postgres", "app-a", "u1")] == ["m4"]
        assert [h["id"] for h in mem.search_entries("postgres", "app-a", "u2")] == ["m2"]
        assert [h["id"] for h in mem.search_entries("postgres", "app-b", "u1")] == ["m3"]
        assert mem.delete_entries_older_than(7, app_name="app-b") == 1
        cfg.close()
        return

    acfg = SQLiteAsyncConfig(
        database=str(tmp_path / f"mem_async_{fts_key}.db"),
        share_pool=False,
        extension_config={"adk": adk_cfg},
    )
    amem = SQLiteAsyncADKMemoryStore(acfg)
    assert amem.use_fts is (fts_key != "disabled")
    await amem.create_tables()
    assert await amem.insert_memory_entries(entries) == 4
    assert await amem.insert_memory_entries([entries[0]]) == 0

    hits_a = await amem.search_entries("postgres", "app-a", "u1", embedding=[1.0, 0.0])
    assert [h["id"] for h in hits_a] == ["m4", "m1"]
    assert await amem.search_entries("postgres", "app-a", "u1", scope_filter="app") == []

    deleted_a = await amem.delete_entries_by_session("s1", "app-a", "u1")
    assert deleted_a == 1
    assert [h["id"] for h in await amem.search_entries("postgres", "app-a", "u1")] == ["m4"]
    assert [h["id"] for h in await amem.search_entries("postgres", "app-a", "u2")] == ["m2"]
    assert [h["id"] for h in await amem.search_entries("postgres", "app-b", "u1")] == ["m3"]
    assert await amem.delete_entries_older_than(7, app_name="app-b") == 1
    await acfg.close()


@pytest.mark.anyio
@pytest.mark.parametrize("is_async_mode", [False, True], ids=["sync", "async"])
async def test_sqlite_adk_artifact_versioning_and_retention(tmp_path: Path, is_async_mode: bool) -> None:
    """Verify SQLite ADK artifact versioning, ArtifactReference round-trip, key listing, and deletion."""
    now = datetime.now(UTC)
    old_ts = now - timedelta(days=10)
    v0_record: Any = {
        "app_name": "app-1",
        "user_id": "user-1",
        "session_id": "sess-1",
        "filename": "report.json",
        "version": 0,
        "mime_type": "application/json",
        "canonical_uri": "memory://artifacts/report_v0.json",
        "custom_metadata": {"stage": "draft"},
        "created_at": old_ts,
    }
    v1_ref = ArtifactReference(
        uri="memory://artifacts/report_v1.json",
        version=1,
        content_type="application/json",
        size=256,
        updated=now,
        signed_url="https://example.invalid/signed",
    )
    user_record: Any = {
        "app_name": "app-1",
        "user_id": "user-1",
        "session_id": None,
        "filename": "profile.txt",
        "version": 0,
        "mime_type": "text/plain",
        "canonical_uri": "memory://artifacts/profile.txt",
        "custom_metadata": None,
        "created_at": now,
    }

    if not is_async_mode:
        cfg = SQLiteSyncConfig(
            database=str(tmp_path / "art_sync.db"),
            share_pool=False,
            extension_config={"adk": {"artifact_table": "adk_artifacts_custom"}},
        )
        art = SQLiteSyncADKArtifactStore(cfg)
        art.create_table()
        assert art.get_next_version("app-1", "user-1", "report.json", session_id="sess-1") == 0
        art.insert_artifact(v0_record)
        assert art.get_next_version("app-1", "user-1", "report.json", session_id="sess-1") == 1
        art.insert_artifact_reference(
            "app-1",
            "user-1",
            "report.json",
            v1_ref,
            session_id="sess-1",
            custom_metadata={"stage": "final"},
        )
        art.insert_artifact(user_record)

        latest = art.get_artifact("app-1", "user-1", "report.json", session_id="sess-1")
        assert latest is not None
        assert latest["version"] == 1
        ref = art.get_artifact_reference("app-1", "user-1", "report.json", session_id="sess-1", version=1)
        assert ref is not None
        assert ref.uri == "memory://artifacts/report_v1.json"
        assert ref.size == 256
        assert art.list_artifact_keys("app-1", "user-1") == ["profile.txt"]
        assert art.list_artifact_keys("app-1", "user-1", session_id="sess-1") == ["profile.txt", "report.json"]
        assert [v["version"] for v in art.list_artifact_versions("app-1", "user-1", "report.json", "sess-1")] == [0, 1]

        pruned = art.delete_artifacts_older_than(now - timedelta(days=1), app_name="app-1")
        assert [p["version"] for p in pruned] == [0]
        removed = art.delete_artifact("app-1", "user-1", "report.json", session_id="sess-1")
        assert [r["version"] for r in removed] == [1]
        assert art.get_artifact("app-1", "user-1", "report.json", session_id="sess-1") is None
        cfg.close()
        return

    acfg = SQLiteAsyncConfig(
        database=str(tmp_path / "art_async.db"),
        share_pool=False,
        extension_config={"adk": {"artifact_table": "adk_artifacts_custom"}},
    )
    aart = SQLiteAsyncADKArtifactStore(acfg)
    await aart.create_table()
    assert await aart.get_next_version("app-1", "user-1", "report.json", session_id="sess-1") == 0
    await aart.insert_artifact(v0_record)
    assert await aart.get_next_version("app-1", "user-1", "report.json", session_id="sess-1") == 1
    await aart.insert_artifact_reference(
        "app-1",
        "user-1",
        "report.json",
        v1_ref,
        session_id="sess-1",
        custom_metadata={"stage": "final"},
    )
    await aart.insert_artifact(user_record)

    latest_a = await aart.get_artifact("app-1", "user-1", "report.json", session_id="sess-1")
    assert latest_a is not None
    assert latest_a["version"] == 1
    ref_a = await aart.get_artifact_reference("app-1", "user-1", "report.json", session_id="sess-1", version=1)
    assert ref_a is not None
    assert ref_a.uri == "memory://artifacts/report_v1.json"
    assert ref_a.size == 256
    assert await aart.list_artifact_keys("app-1", "user-1") == ["profile.txt"]
    assert await aart.list_artifact_keys("app-1", "user-1", session_id="sess-1") == ["profile.txt", "report.json"]
    assert [v["version"] for v in await aart.list_artifact_versions("app-1", "user-1", "report.json", "sess-1")] == [
        0,
        1,
    ]

    pruned_a = await aart.delete_artifacts_older_than(now - timedelta(days=1), app_name="app-1")
    assert [p["version"] for p in pruned_a] == [0]
    removed_a = await aart.delete_artifact("app-1", "user-1", "report.json", session_id="sess-1")
    assert [r["version"] for r in removed_a] == [1]
    assert await aart.get_artifact("app-1", "user-1", "report.json", session_id="sess-1") is None
    await acfg.close()


@pytest.mark.anyio
@pytest.mark.parametrize("is_async_mode", [False, True])
async def test_sqlite_reconcile_and_downgrade_live_stores(tmp_path: Path, is_async_mode: bool) -> None:
    """Run live SQLite reconcile -> PRAGMAs/companion indexes -> Litestar & Events CRUD -> downgrade."""
    db_path = tmp_path / ("reconcile_async.db" if is_async_mode else "reconcile_sync.db")
    ext_cfg: dict[str, Any] = {
        "litestar": {"session_table": "vtb_sessions", "pragma_profile": True},
        "events": {"queue_table": "vtb_events", "pragma_profile": True},
    }
    if is_async_mode:
        cfg = SQLiteAsyncConfig(database=str(db_path), extension_config=ext_cfg)
        try:
            async with cfg.provide_session() as driver:
                ctx = MigrationContext(config=cfg, driver=driver)
                awaitable = sqlite_reconcile.reconcile(ctx)
                assert awaitable is not None
                await awaitable
                await driver.commit()

                fk_row = await driver.select_one("PRAGMA foreign_keys")
                assert next(iter(fk_row.values())) == 1
                tables = {row["table_name"] for row in await driver.data_dictionary.get_tables(driver)}
                assert {"vtb_sessions", "vtb_events"} <= tables

                await driver.execute_script("DROP INDEX idx_vtb_sessions_expires_at;")
                await driver.execute_script("DROP INDEX idx_vtb_events_channel_status;")
                re_awaitable = sqlite_reconcile.reconcile(ctx)
                assert re_awaitable is not None
                await re_awaitable
                await driver.commit()

                lit_idx = await driver.data_dictionary.get_indexes(driver, table="vtb_sessions")
                ev_idx = await driver.data_dictionary.get_indexes(driver, table="vtb_events")
                assert any(
                    row["index_name"] == "idx_vtb_sessions_expires_at" and row.get("is_partial") for row in lit_idx
                )
                assert any(row["index_name"] == "idx_vtb_events_channel_status" for row in ev_idx)

                await driver.execute(
                    "INSERT INTO vtb_events (event_id, channel, payload_json, status) VALUES (?, ?, ?, ?)",
                    ("ev-1", "ch-a", '{"ok":true}', "pending"),
                )
                await driver.commit()
                ev_row = await driver.select_one("SELECT channel, status FROM vtb_events WHERE event_id = ?", ("ev-1",))
                assert ev_row == {"channel": "ch-a", "status": "pending"}

            lit_store = SQLiteLitestarStore(cfg)
            await lit_store.set("sess-a", b"hello", expires_in=timedelta(seconds=60))
            assert await lit_store.get("sess-a") == b"hello"
            await lit_store.delete("sess-a")
            assert await lit_store.get("sess-a") is None

            async with cfg.provide_session() as driver:
                down_awaitable = sqlite_reconcile.downgrade(MigrationContext(config=cfg, driver=driver))
                assert down_awaitable is not None
                await down_awaitable
                await driver.commit()
                tables_after = {row["table_name"] for row in await driver.data_dictionary.get_tables(driver)}
                assert "vtb_sessions" not in tables_after
                assert "vtb_events" not in tables_after
        finally:
            await cfg.close()
        return

    sync_cfg = SQLiteSyncConfig(database=str(db_path), extension_config=ext_cfg)
    try:
        with sync_cfg.provide_session() as driver:
            ctx = MigrationContext(config=sync_cfg, driver=driver)
            assert sqlite_reconcile.reconcile(ctx) is None
            driver.commit()

            fk_row = driver.select_one("PRAGMA foreign_keys")
            assert next(iter(fk_row.values())) == 1
            tables = {row["table_name"] for row in driver.data_dictionary.get_tables(driver)}
            assert {"vtb_sessions", "vtb_events"} <= tables

            driver.execute_script("DROP INDEX idx_vtb_sessions_expires_at;")
            driver.execute_script("DROP INDEX idx_vtb_events_channel_status;")
            assert sqlite_reconcile.reconcile(ctx) is None
            driver.commit()

            lit_idx = driver.data_dictionary.get_indexes(driver, table="vtb_sessions")
            ev_idx = driver.data_dictionary.get_indexes(driver, table="vtb_events")
            assert any(row["index_name"] == "idx_vtb_sessions_expires_at" and row.get("is_partial") for row in lit_idx)
            assert any(row["index_name"] == "idx_vtb_events_channel_status" for row in ev_idx)

            driver.execute(
                "INSERT INTO vtb_events (event_id, channel, payload_json, status) VALUES (?, ?, ?, ?)",
                ("ev-1", "ch-a", '{"ok":true}', "pending"),
            )
            driver.commit()
            ev_row = driver.select_one("SELECT channel, status FROM vtb_events WHERE event_id = ?", ("ev-1",))
            assert ev_row == {"channel": "ch-a", "status": "pending"}

        lit_store = SQLiteLitestarStore(sync_cfg)
        await lit_store.set("sess-s", b"sync-val", expires_in=timedelta(seconds=60))
        assert await lit_store.get("sess-s") == b"sync-val"

        with sync_cfg.provide_session() as driver:
            assert sqlite_reconcile.downgrade(MigrationContext(config=sync_cfg, driver=driver)) is None
            driver.commit()
            tables_after = {row["table_name"] for row in driver.data_dictionary.get_tables(driver)}
            assert "vtb_sessions" not in tables_after
            assert "vtb_events" not in tables_after
    finally:
        sync_cfg.close()


@pytest.mark.anyio
@pytest.mark.parametrize("is_async_mode", [False, True])
async def test_sqlite_add_extension_migrations_runner_integration(tmp_path: Path, is_async_mode: bool) -> None:
    """Verify `add_extension_migrations` discovers and runs SQLite reconcile/downgrade via MigrationCommands."""
    migrations_dir = tmp_path / "migrations"
    migrations_dir.mkdir()

    if is_async_mode:
        cfg = SQLiteAsyncConfig(
            database=":memory:",
            migration_config={"script_location": str(migrations_dir)},
        )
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
        cfg.add_extension_migrations(
            "adk",
            "vertebra.extensions.sqlspec:adapters/sqlite",
            migration_mode="reconcile",
        )
        try:
            commands = cfg.get_migration_commands()
            assert [desc.name for desc in commands.extension_reconcilers] == ["litestar", "events", "adk"]
            upgrade_res = commands.upgrade()
            if upgrade_res is not None:
                await upgrade_res
            async with cfg.provide_session() as driver:
                tables = {row["table_name"] for row in await driver.data_dictionary.get_tables(driver)}
                assert {"runner_sessions", "runner_events", "adk_session", "adk_memory"} <= tables
            downgrade_res = commands.downgrade("base")
            if downgrade_res is not None:
                await downgrade_res
            async with cfg.provide_session() as driver:
                tables_after = {row["table_name"] for row in await driver.data_dictionary.get_tables(driver)}
                assert not ({"runner_sessions", "runner_events", "adk_session", "adk_memory"} & tables_after)
        finally:
            await cfg.close()
        return

    sync_cfg = SQLiteSyncConfig(
        database=":memory:",
        migration_config={"script_location": str(migrations_dir)},
    )
    sync_cfg.add_extension_migrations(
        "litestar",
        "vertebra.extensions.sqlspec:adapters/sqlite",
        settings={"session_table": "runner_sessions"},
        migration_mode="reconcile",
    )
    sync_cfg.add_extension_migrations(
        "events",
        "vertebra.extensions.sqlspec:adapters/sqlite",
        settings={"queue_table": "runner_events"},
        migration_mode="reconcile",
    )
    sync_cfg.add_extension_migrations(
        "adk",
        "vertebra.extensions.sqlspec:adapters/sqlite",
        migration_mode="reconcile",
    )
    try:
        commands = sync_cfg.get_migration_commands()
        assert [desc.name for desc in commands.extension_reconcilers] == ["litestar", "events", "adk"]
        commands.upgrade()
        with sync_cfg.provide_session() as driver:
            tables = {row["table_name"] for row in driver.data_dictionary.get_tables(driver)}
            assert {"runner_sessions", "runner_events", "adk_session", "adk_memory"} <= tables
        commands.downgrade("base")
        with sync_cfg.provide_session() as driver:
            tables_after = {row["table_name"] for row in driver.data_dictionary.get_tables(driver)}
            assert not ({"runner_sessions", "runner_events", "adk_session", "adk_memory"} & tables_after)
    finally:
        sync_cfg.close()


@pytest.mark.anyio
@pytest.mark.parametrize("is_async_mode", [False, True], ids=["sync", "async"])
async def test_sqlite_adk_memory_like_wildcard_escaping(is_async_mode: bool) -> None:
    """SQLite non-FTS ADK memory LIKE escapes %, _, and \\ with ESCAPE '\\' and matches literally."""
    adk_ext: dict[str, Any] = {"memory_use_fts": False}
    now = datetime.now(UTC)
    entries: list[Any] = [
        {
            "id": "sq-1",
            "session_id": "s1",
            "app_name": "app",
            "user_id": "u1",
            "scope": "user",
            "event_id": "e1",
            "author": "user",
            "timestamp": now,
            "content_json": {"text": "rate 100% done"},
            "content_text": "rate 100% done",
            "metadata_json": None,
            "inserted_at": now,
            "embedding": None,
        },
        {
            "id": "sq-2",
            "session_id": "s1",
            "app_name": "app",
            "user_id": "u1",
            "scope": "user",
            "event_id": "e2",
            "author": "user",
            "timestamp": now,
            "content_json": {"text": "rate 1000 done"},
            "content_text": "rate 1000 done",
            "metadata_json": None,
            "inserted_at": now,
            "embedding": None,
        },
        {
            "id": "sq-3",
            "session_id": "s1",
            "app_name": "app",
            "user_id": "u1",
            "scope": "user",
            "event_id": "e3",
            "author": "user",
            "timestamp": now,
            "content_json": {"text": "literal 100%_a\\b match"},
            "content_text": "literal 100%_a\\b match",
            "metadata_json": None,
            "inserted_at": now,
            "embedding": None,
        },
        {
            "id": "sq-4",
            "session_id": "s1",
            "app_name": "app",
            "user_id": "u1",
            "scope": "user",
            "event_id": "e4",
            "author": "user",
            "timestamp": now,
            "content_json": {"text": "literal 1000xa\\b miss"},
            "content_text": "literal 1000xa\\b miss",
            "metadata_json": None,
            "inserted_at": now,
            "embedding": None,
        },
    ]

    if is_async_mode:
        cfg_async = SQLiteAsyncConfig(database=":memory:", share_pool=False, extension_config={"adk": adk_ext})
        try:
            store_async = SQLiteAsyncADKMemoryStore(cfg_async)
            sql, params = store_async._build_fallback_search_sql_and_params("100%_a\\b", True, "app", "u1", 10, "user")
            assert "content_text LIKE ? ESCAPE '\\'" in sql
            assert params == ("app", "u1", "%100\\%\\_a\\\\b%", 10)

            await store_async.create_tables()
            await store_async.insert_memory_entries(entries)
            pct_hits = await store_async.search_entries("100%", "app", "u1")
            combo_hits = await store_async.search_entries("100%_a\\b", "app", "u1")
        finally:
            await cfg_async.close()
    else:
        cfg_sync = SQLiteSyncConfig(database=":memory:", share_pool=False, extension_config={"adk": adk_ext})
        try:
            store_sync = SQLiteSyncADKMemoryStore(cfg_sync)
            sql, params = store_sync._build_fallback_search_sql_and_params("100%_a\\b", True, "app", "u1", 10, "user")
            assert "content_text LIKE ? ESCAPE '\\'" in sql
            assert params == ("app", "u1", "%100\\%\\_a\\\\b%", 10)

            store_sync.create_tables()
            store_sync.insert_memory_entries(entries)
            pct_hits = store_sync.search_entries("100%", "app", "u1")
            combo_hits = store_sync.search_entries("100%_a\\b", "app", "u1")
        finally:
            cfg_sync.close()

    assert {hit["id"] for hit in pct_hits} == {"sq-1", "sq-3"}
    assert [hit["id"] for hit in combo_hits] == ["sq-3"]


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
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

    cfg: SQLiteSyncConfig | SQLiteAsyncConfig = (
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


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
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


def _custom_sqlite_json_serializer(value: Any) -> str:
    return encode_json(value)


@pytest.mark.parametrize(
    "use_custom_serializer",
    [
        pytest.param(False, id="default_serializer"),
        pytest.param(True, id="custom_serializer"),
    ],
)
def test_sqlite_driver_profile_and_statement_config_reuse_identity(use_custom_serializer: bool) -> None:
    """Verify repeated `driver_profile()` and profile-built configs match and share pipeline keys."""
    first_profile = sqlite_driver_profile()
    second_profile = sqlite_driver_profile()
    assert first_profile.custom_type_coercions == second_profile.custom_type_coercions
    assert first_profile.custom_type_coercions[type(None)] is second_profile.custom_type_coercions[type(None)]
    assert first_profile.custom_type_coercions[type(None)](None) is None

    serializer = _custom_sqlite_json_serializer if use_custom_serializer else None
    first = build_cached_statement_config("sqlite", sqlite_driver_profile, json_serializer=serializer)
    second = build_cached_statement_config("sqlite", sqlite_driver_profile, json_serializer=serializer)
    first.freeze()
    second.freeze()

    assert first == second
    assert hash(first) == hash(second)
    assert first.parameter_config.type_coercion_map[type(None)] is second.parameter_config.type_coercion_map[type(None)]
    assert first.parameter_config.type_coercion_map[type(None)](None) is None

    registry = StatementPipelineRegistry()
    first_processor = registry.resolve_processor(first)
    second_processor = registry.resolve_processor(second)
    assert first_processor is not None
    assert first_processor is second_processor
    assert registry._fingerprint_config(first) == registry._fingerprint_config(second)
    assert len(registry._pipelines) == 1

    if not use_custom_serializer:
        default_first = sqlite_default_statement_config()
        default_second = sqlite_default_statement_config()
        default_first.freeze()
        default_second.freeze()
        assert default_first == default_second
        assert hash(default_first) == hash(default_second)
        assert registry.resolve_processor(default_first) is registry.resolve_processor(default_second)
