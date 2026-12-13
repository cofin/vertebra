"""Unit tests for Vertebra SQLSpec shared ADK store contracts and settings validation."""

from __future__ import annotations

from collections import UserDict
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, cast
from unittest.mock import Mock

import msgspec
import pytest
from sqlspec.exceptions import ImproperConfigurationError

from vertebra.extensions.sqlspec._adk import _exec
from vertebra.extensions.sqlspec._adk._exec import (
    ADKSQLDialect,
    ReturningStatement,
    WriteStatement,
    WriteThenSelectStatements,
    adk_settings,
    build_memory_scope_where,
    decode_json_dict,
)
from vertebra.extensions.sqlspec._adk.memory import _ADKMemoryStoreCore
from vertebra.extensions.sqlspec._adk.session import _ADKSessionStoreCore
from vertebra.extensions.sqlspec.adapters.bigquery import (
    BigQuerySyncADKMemoryStore,
    BigQuerySyncADKStore,
    BigQuerySyncConfig,
)
from vertebra.extensions.sqlspec.adapters.duckdb import (
    DuckDBAsyncADKArtifactStore,
    DuckDBAsyncADKMemoryStore,
    DuckDBAsyncConfig,
    DuckDBSyncADKArtifactStore,
    DuckDBSyncADKMemoryStore,
    DuckDBSyncConfig,
)
from vertebra.extensions.sqlspec.adapters.duckdb.adk import _row_to_memory as _duckdb_row_to_memory
from vertebra.extensions.sqlspec.adapters.mssql import MSSQLSyncADKMemoryStore, MSSQLSyncConfig
from vertebra.extensions.sqlspec.adapters.mysql import MySQLSyncADKMemoryStore, MySQLSyncConfig
from vertebra.extensions.sqlspec.adapters.oracle import (
    OracleAsyncADKArtifactStore,
    OracleAsyncConfig,
    OracleSyncADKArtifactStore,
    OracleSyncConfig,
)
from vertebra.extensions.sqlspec.adapters.postgres.adk import _row_to_stored_memory as _pg_row_to_stored_memory
from vertebra.extensions.sqlspec.adapters.spanner import SpannerSyncADKStore, SpannerSyncConfig
from vertebra.extensions.sqlspec.adapters.sqlite import (
    SQLiteAsyncADKMemoryStore,
    SQLiteAsyncADKStore,
    SQLiteAsyncConfig,
    SQLiteSyncADKMemoryStore,
    SQLiteSyncADKStore,
    SQLiteSyncConfig,
)
from vertebra.utils.serializers import decode_json


@pytest.mark.parametrize("buffer", [bytes, bytearray, memoryview])
def test_decode_json_dict_passes_buffers_directly_to_default_decoder(
    buffer: type[bytes | bytearray | memoryview], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Only a custom decoder needs a stripped text argument."""
    raw = buffer(b'  {"name":"Ada"}  ')
    decoder = Mock(wraps=decode_json)
    monkeypatch.setattr(_exec, "decode_json", decoder)
    assert decode_json_dict(raw) == {"name": "Ada"}
    assert decode_json_dict(raw, deserializer=decoder) == {"name": "Ada"}
    assert decoder.call_count == 2
    assert all(call.args[0] is raw for call in decoder.call_args_list)
    custom = Mock(return_value=42)
    assert decode_json_dict(raw, deserializer=custom) == {"value": 42}
    custom.assert_called_once_with('{"name":"Ada"}')
    for blank in (buffer(b""), buffer(b" \t\n\v\f\r")):
        assert decode_json_dict(blank) == {}
        assert decode_json_dict(blank, deserializer=custom) == {}
    assert decoder.call_count == 2
    assert custom.call_count == 1


def test_decode_json_dict_preserves_text_scalars_and_mapping_isolation() -> None:
    """JSON scalars are wrapped, while existing mappings become distinct shallow copies."""

    class ItemsOnly:
        def items(self) -> list[tuple[str, int]]:
            return [("value", 7)]

    original = {"nested": {"key": True}}
    decoded = decode_json_dict(original)
    assert decoded is not original and decoded["nested"] is original["nested"]
    assert decode_json_dict(UserDict(original)) == original
    assert decode_json_dict(ItemsOnly()) == {"value": 7}
    assert decode_json_dict(None) == {}
    assert decode_json_dict(object()) == {}
    assert decode_json_dict(" \t") == {}
    assert decode_json_dict("  [1, 2] ") == {"value": [1, 2]}
    assert decode_json_dict(memoryview(b"1-2-3")[::2]) == {"value": 123}
    assert decode_json_dict(b"null") == {"value": None}
    assert decode_json_dict("  Ada ", deserializer=lambda text: {"name": text}) == {"name": "Ada"}


@pytest.mark.anyio
async def test_sqlspec_adk_tuple_mapping_artifact_versions_session_scope_and_search_errors() -> None:
    """ADK stores map positional memory tuples accurately, return StoredArtifact dicts, scope Oracle keys, and propagate search errors."""
    ts = datetime(2026, 11, 16, 8, 0, tzinfo=UTC)
    ins_ts = datetime(2026, 11, 16, 8, 5, tzinfo=UTC)

    duck_tuple = (
        "m-1",
        "s-1",
        "app",
        "u-1",
        "user",
        "ev-1",
        "assistant",
        ts,
        '{"text": "hi"}',
        "hi",
        '{"tag": "v1"}',
        [0.25, 0.75],
        ins_ts,
    )
    duck_mem = _duckdb_row_to_memory(duck_tuple, deserializer=decode_json)
    assert duck_mem["metadata_json"] == {"tag": "v1"}
    assert duck_mem["embedding"] == [0.25, 0.75]
    assert duck_mem["inserted_at"] == ins_ts

    pg_tuple = (
        "m-2",
        "s-2",
        "app",
        "u-2",
        "user",
        "ev-2",
        "assistant",
        ts,
        '{"text": "pg"}',
        "pg",
        '{"k": "v"}',
        ins_ts,
        "[0.5, -0.5]",
    )
    pg_mem = _pg_row_to_stored_memory(pg_tuple)
    assert pg_mem["timestamp"] == ts
    assert pg_mem["inserted_at"] == ins_ts
    assert pg_mem["embedding"] == [0.5, -0.5]

    sample_art_rows = [
        {
            "app_name": "app",
            "user_id": "u1",
            "session_id": "s1",
            "filename": "report.pdf",
            "version": 1,
            "mime_type": "application/pdf",
            "canonical_uri": "memory://bucket/report_v1.pdf",
            "custom_metadata": '{"rev": 1}',
            "size": 128,
            "updated": ts,
            "signed_url": None,
            "created_at": ts,
        }
    ]

    class _StubSyncSessionDriver:
        def __init__(self, rows: list[dict[str, Any]], captured: list[tuple[str, Any]]) -> None:
            self._rows = rows
            self._captured = captured

        def select(self, query: str, *args: Any, **kwargs: Any) -> list[dict[str, Any]]:
            self._captured.append((query, args or kwargs))
            return list(self._rows)

    class _StubAsyncSessionDriver:
        def __init__(self, rows: list[dict[str, Any]], captured: list[tuple[str, Any]]) -> None:
            self._rows = rows
            self._captured = captured

        async def select(self, query: str, *args: Any, **kwargs: Any) -> list[dict[str, Any]]:
            self._captured.append((query, args or kwargs))
            return list(self._rows)

    class _StubSyncCfg:
        def __init__(self, rows: list[dict[str, Any]], *, fail_sql: str | None = None) -> None:
            self.extension_config: dict[str, Any] = {"adk": {"use_fts": True, "memory_use_fts": True}}
            self.rows = rows
            self.fail_sql = fail_sql
            self.captured: list[tuple[str, Any]] = []

        def provide_session(self, *_args: Any, **_kwargs: Any) -> Any:
            cfg = self

            class _Ctx:
                def __enter__(self) -> Any:
                    if cfg.fail_sql is not None:

                        class _FailingDriver:
                            def execute(self, *_a: Any, **_kw: Any) -> int:
                                return 0

                            def select(self, query: str, *_a: Any, **_kw: Any) -> list[dict[str, Any]]:
                                if cfg.fail_sql and cfg.fail_sql in query:
                                    raise RuntimeError("fts engine failure")
                                return []

                        return _FailingDriver()
                    return _StubSyncSessionDriver(cfg.rows, cfg.captured)

                def __exit__(self, *_exc: Any) -> None:
                    return None

            return _Ctx()

    class _StubAsyncCfg:
        def __init__(self, rows: list[dict[str, Any]], *, fail_sql: str | None = None) -> None:
            self.extension_config: dict[str, Any] = {"adk": {"use_fts": True, "memory_use_fts": True}}
            self.rows = rows
            self.fail_sql = fail_sql
            self.captured: list[tuple[str, Any]] = []

        def provide_session(self, *_args: Any, **_kwargs: Any) -> Any:
            cfg = self

            class _AsyncCtx:
                async def __aenter__(self) -> Any:
                    if cfg.fail_sql is not None:

                        class _FailingAsyncDriver:
                            async def execute(self, *_a: Any, **_kw: Any) -> int:
                                return 0

                            async def select(self, query: str, *_a: Any, **_kw: Any) -> list[dict[str, Any]]:
                                if cfg.fail_sql and cfg.fail_sql in query:
                                    raise RuntimeError("fts engine failure")
                                return []

                        return _FailingAsyncDriver()
                    return _StubAsyncSessionDriver(cfg.rows, cfg.captured)

                async def __aexit__(self, *_exc: Any) -> None:
                    return None

            return _AsyncCtx()

    duck_sync_art = DuckDBSyncADKArtifactStore(cast("DuckDBSyncConfig", _StubSyncCfg(sample_art_rows)))
    sync_versions = duck_sync_art.list_artifact_versions("app", "u1", "report.pdf", session_id="s1")
    assert len(sync_versions) == 1
    assert isinstance(sync_versions[0], dict)
    assert sync_versions[0]["canonical_uri"] == "memory://bucket/report_v1.pdf"

    duck_async_art = DuckDBAsyncADKArtifactStore(cast("DuckDBAsyncConfig", _StubAsyncCfg(sample_art_rows)))
    async_versions = await duck_async_art.list_artifact_versions("app", "u1", "report.pdf", session_id="s1")
    assert len(async_versions) == 1
    assert isinstance(async_versions[0], dict)
    assert async_versions[0]["version"] == 1

    ora_sync_cfg = _StubSyncCfg([{"filename": "a.txt"}, {"filename": "user:b.txt"}])
    ora_sync_art = OracleSyncADKArtifactStore(cast("OracleSyncConfig", ora_sync_cfg))
    assert ora_sync_art.list_artifact_keys("app", "u1", session_id="sess-9") == ["a.txt", "user:b.txt"]
    assert "session_id IN ('', :session_id)" in ora_sync_cfg.captured[-1][0]
    ora_sync_art.list_artifact_keys("app", "u1", session_id=None)
    assert "session_id = ''" in ora_sync_cfg.captured[-1][0]

    ora_async_cfg = _StubAsyncCfg([{"filename": "a.txt"}])
    ora_async_art = OracleAsyncADKArtifactStore(cast("OracleAsyncConfig", ora_async_cfg))
    assert await ora_async_art.list_artifact_keys("app", "u1", session_id="sess-9") == ["a.txt"]
    assert "session_id IN ('', :session_id)" in ora_async_cfg.captured[-1][0]
    await ora_async_art.list_artifact_keys("app", "u1", session_id=None)
    assert "session_id = ''" in ora_async_cfg.captured[-1][0]

    duck_fail_sync = DuckDBSyncADKMemoryStore(cast("DuckDBSyncConfig", _StubSyncCfg([], fail_sql="match_bm25")))
    with pytest.raises(RuntimeError, match="fts engine failure"):
        duck_fail_sync.search_entries("needle", "app", "u1")

    duck_fail_async = DuckDBAsyncADKMemoryStore(cast("DuckDBAsyncConfig", _StubAsyncCfg([], fail_sql="match_bm25")))
    with pytest.raises(RuntimeError, match="fts engine failure"):
        await duck_fail_async.search_entries("needle", "app", "u1")

    sqlite_fail_sync = SQLiteSyncADKMemoryStore(cast("SQLiteSyncConfig", _StubSyncCfg([], fail_sql="MATCH")))
    with pytest.raises(RuntimeError, match="fts engine failure"):
        sqlite_fail_sync.search_entries("needle", "app", "u1")

    sqlite_fail_async = SQLiteAsyncADKMemoryStore(cast("SQLiteAsyncConfig", _StubAsyncCfg([], fail_sql="MATCH")))
    with pytest.raises(RuntimeError, match="fts engine failure"):
        await sqlite_fail_async.search_entries("needle", "app", "u1")


@pytest.mark.parametrize("bad_value", ["invalid", "", ["a"], [], 123, False])
def test_adk_settings_rejects_malformed_non_mapping_extension_config(bad_value: Any) -> None:
    """adk_settings returns mutable copies for mappings/None and rejects non-mapping values with ImproperConfigurationError."""
    raw_cfg: dict[str, Any] = {"use_fts": True}

    class _CfgStub:
        def __init__(self, ext_cfg: dict[str, Any]) -> None:
            self.extension_config = ext_cfg

    assert adk_settings(cast("Any", _CfgStub({}))) == {}
    assert adk_settings(cast("Any", _CfgStub({"adk": None}))) == {}

    copied = adk_settings(cast("Any", _CfgStub({"adk": raw_cfg})))
    assert copied == {"use_fts": True}
    copied["use_fts"] = False
    assert raw_cfg["use_fts"] is True

    with pytest.raises(ImproperConfigurationError, match="expected a mapping"):
        adk_settings(cast("Any", _CfgStub({"adk": bad_value})))


@pytest.mark.parametrize(
    ("struct_cls", "positional_args", "keyword_args", "mutate_attr"),
    [
        pytest.param(
            ReturningStatement,
            ("INSERT INTO sessions VALUES ($1) RETURNING id", ["s1"]),
            {"sql": "INSERT INTO sessions VALUES ($1) RETURNING id", "params": ["s1"]},
            "sql",
            id="returning-statement",
        ),
        pytest.param(
            WriteThenSelectStatements,
            (
                "INSERT INTO sessions VALUES (:id)",
                {"id": "s1"},
                "SELECT id FROM sessions WHERE id = :id",
                {"id": "s1"},
            ),
            {
                "write_sql": "INSERT INTO sessions VALUES (:id)",
                "write_params": {"id": "s1"},
                "select_sql": "SELECT id FROM sessions WHERE id = :id",
                "select_params": {"id": "s1"},
            },
            "write_sql",
            id="write-then-select-statements",
        ),
        pytest.param(
            WriteStatement,
            ("UPDATE sessions SET state = ? WHERE id = ?", ("{}", "s1")),
            {"sql": "UPDATE sessions SET state = ? WHERE id = ?", "params": ("{}", "s1")},
            "params",
            id="write-statement",
        ),
    ],
)
def test_adk_write_plan_structs_are_frozen_msgspec_structs(
    struct_cls: type[ReturningStatement | WriteThenSelectStatements | WriteStatement],
    positional_args: tuple[Any, ...],
    keyword_args: dict[str, Any],
    mutate_attr: str,
) -> None:
    """ADK write plan value objects are frozen msgspec.Struct instances preserving positional and keyword fields."""
    positional = struct_cls(*positional_args)
    keyword = struct_cls(**keyword_args)

    assert isinstance(positional, msgspec.Struct)
    assert positional == keyword
    for attr_name, expected_value in keyword_args.items():
        assert getattr(positional, attr_name) == expected_value

    with pytest.raises(AttributeError):
        setattr(positional, mutate_attr, "mutated")


@pytest.mark.parametrize(
    ("dialect", "placeholder", "bound"),
    [
        (ADKSQLDialect("qmark"), "?", ("a", "u")),
        (ADKSQLDialect("dollar"), "$2", ("a", "u")),
        (ADKSQLDialect("colon", named_params=True), ":user_id", {"app_name": "a", "user_id": "u"}),
        (ADKSQLDialect("at", named_params=True), "@user_id", {"app_name": "a", "user_id": "u"}),
    ],
)
def test_dialect_scope_binds(dialect: ADKSQLDialect, placeholder: str, bound: object) -> None:
    """Scope predicates and parameter values agree for each placeholder convention."""
    where, pairs = build_memory_scope_where(dialect, "a", "u", "all")
    assert where == f"app_name = {dialect.param(1, 'app_name')} AND (user_id = {placeholder} OR scope = 'app')"
    assert dialect.bind(pairs) == bound
    where, pairs = build_memory_scope_where(dialect, "a", "u", "app")
    assert where == f"app_name = {dialect.param(1, 'app_name')} AND scope = 'app'"
    assert pairs == [("app_name", "a")]
    assert build_memory_scope_where(ADKSQLDialect("dollar"), "a", "u", "user", start_index=3) == (
        "app_name = $3 AND user_id = $4 AND scope = 'user'",
        [("app_name", "a"), ("user_id", "u")],
    )


@pytest.mark.parametrize(
    ("dialect", "offset", "page", "bound"),
    [
        (ADKSQLDialect("dollar"), 2, " LIMIT $2 OFFSET $3", ("a", 5, 2)),
        (
            ADKSQLDialect("qmark", limit_style="tsql_offset_fetch"),
            0,
            " OFFSET ? ROWS FETCH NEXT ? ROWS ONLY",
            ("a", 0, 5),
        ),
        (
            ADKSQLDialect("colon", named_params=True, limit_style="offset_fetch"),
            0,
            " FETCH NEXT :limit_val ROWS ONLY",
            {"app_name": "a", "limit_val": 5},
        ),
        (
            ADKSQLDialect("colon", named_params=True, limit_style="offset_fetch"),
            2,
            " OFFSET :offset_val ROWS FETCH NEXT :limit_val ROWS ONLY",
            {"app_name": "a", "limit_val": 5, "offset_val": 2},
        ),
    ],
)
def test_session_pagination(dialect: ADKSQLDialect, offset: int, page: str, bound: object) -> None:
    """List across users with a deterministic tie break and engine-specific paging."""

    class Sessions(_ADKSessionStoreCore):
        _adk_dialect = dialect
        _session_table = "sessions"

    store = Sessions()
    assert store._list_sessions_sql_and_params("a", None, limit=0) is None
    with pytest.raises(ValueError, match="offset requires a limit"):
        store._list_sessions_sql_and_params("a", None, offset=1)
    assert store._list_sessions_sql_and_params("a", None, limit=5, offset=offset, descending=False) == (
        f"SELECT id, app_name, user_id, state, create_time, update_time FROM sessions "
        f"WHERE app_name = {dialect.param(1, 'app_name')} ORDER BY update_time ASC, id ASC{page}",
        bound,
    )


def test_shared_session_sql() -> None:
    """Exercise scoped reads, cascading deletion and table-specific drop hooks."""

    class Sessions(_ADKSessionStoreCore):
        _adk_dialect = ADKSQLDialect("dollar", drop_semicolon=True, metadata_key_column="[key]")
        _session_table = "sessions"
        _events_table = "events"
        _app_state_table = "app_state"
        _user_state_table = "user_state"
        _metadata_table = "metadata"

        def _quote_table(self, name: str) -> str:
            return f'"{name}"'

    store = Sessions()
    assert store._drop_tables_sql() == [
        f'DROP TABLE IF EXISTS "{name}";' for name in ("metadata", "user_state", "app_state", "events", "sessions")
    ]
    assert store._get_app_state_sql_and_params("a") == ('SELECT state FROM "app_state" WHERE app_name = $1', ("a",))
    assert store._get_user_state_sql_and_params("a", "u") == (
        'SELECT state FROM "user_state" WHERE app_name = $1 AND user_id = $2',
        ("a", "u"),
    )
    assert store._get_metadata_sql_and_params("k") == ('SELECT value FROM "metadata" WHERE [key] = $1', ("k",))
    assert store._delete_session_sqls_and_params("a", "u", "s") == [
        ('DELETE FROM "sessions" WHERE app_name = $1 AND user_id = $2 AND id = $3', ("a", "u", "s"))
    ]

    class Explicit(Sessions):
        _adk_dialect = ADKSQLDialect(
            "qmark", delete_events_explicitly=True, delete_returning_clause=" RETURNING 1 AS deleted"
        )

        def _metadata_key_column(self) -> str:
            return '"key"'

        def _render_drop_table_sql(self, table_name: str) -> str:
            return f"DROP {table_name}"

        def _session_extra_where(
            self, *, table_kind: str, include_lookup_window: bool = False
        ) -> tuple[str, list[tuple[str, Any]]]:
            if include_lookup_window:
                return " AND create_time >= ?", [("window_start", 123)]
            return (" AND timestamp IS NOT NULL", []) if table_kind == "events" else ("", [])

        def _encode_session_timestamp(self, dt: datetime) -> str:
            return dt.isoformat()

    explicit = Explicit()
    assert explicit._drop_tables_sql()[-2:] == ["DROP events", "DROP sessions"]
    assert explicit._get_metadata_sql_and_params("k") == ('SELECT value FROM "metadata" WHERE "key" = ?', ("k",))
    query, binds = explicit._get_session_sql_and_params("a", "u", "s")
    assert query.endswith("WHERE app_name = ? AND user_id = ? AND id = ? AND create_time >= ?")
    assert binds == ("a", "u", "s", 123)
    assert explicit._delete_session_sqls_and_params("a", "u", "s") == [
        (
            'DELETE FROM "events" WHERE app_name = ? AND user_id = ? AND session_id = ? AND timestamp IS NOT NULL',
            ("a", "u", "s"),
        ),
        ('DELETE FROM "sessions" WHERE app_name = ? AND user_id = ? AND id = ?', ("a", "u", "s")),
    ]
    before = datetime(2025, 1, 1, tzinfo=UTC)
    assert explicit._delete_before_sql_and_params("events", "timestamp", before, "a") == (
        'DELETE FROM "events" WHERE timestamp < ? AND app_name = ? AND timestamp IS NOT NULL RETURNING 1 AS deleted',
        (before.isoformat(), "a"),
    )


def test_memory_cleanup_hooks() -> None:
    """Both delete paths honor partition predicates and return affected rows."""

    class Memory(_ADKMemoryStoreCore):
        _adk_dialect = ADKSQLDialect("at", named_params=True, delete_returning_clause=" RETURNING 1 AS deleted")
        _memory_table = "mem"

        def _memory_extra_where(self) -> tuple[str, list[tuple[str, Any]]]:
            return " AND timestamp >= @start", [("start", 123)]

        def _encode_memory_timestamp(self, dt: datetime) -> str:
            return dt.isoformat()

    store = Memory()
    assert store._drop_memory_table_sql() == ["DROP TABLE IF EXISTS mem"]
    assert store._delete_by_session_sql_and_params("s", "a", "u") == (
        "DELETE FROM mem WHERE session_id = @session_id AND app_name = @app_name AND user_id = @user_id"
        " AND timestamp >= @start RETURNING 1 AS deleted",
        {"session_id": "s", "app_name": "a", "user_id": "u", "start": 123},
    )
    start = datetime.now(UTC) - timedelta(days=2)
    sql, params = store._delete_older_than_sql_and_params(2, "a", "app")
    assert sql == (
        "DELETE FROM mem WHERE inserted_at < @cutoff AND app_name = @app_name AND scope = @scope"
        " AND timestamp >= @start RETURNING 1 AS deleted"
    )
    assert isinstance(params, dict)
    assert start <= datetime.fromisoformat(params.pop("cutoff")) <= datetime.now(UTC) - timedelta(days=2)
    assert params == {"app_name": "a", "scope": "app", "start": 123}


@pytest.mark.anyio
async def test_session_delta_roundtrip_across_sync_and_async_stores(tmp_path: Path) -> None:
    """Scoped deltas update matching keys and retain unrelated keys across transactions."""
    database = str(tmp_path / "deltas.sqlite")
    sync_config = SQLiteSyncConfig(database=database, share_pool=False)
    try:
        sync_store = SQLiteSyncADKStore(sync_config)
        sync_store.create_tables()
        sync_store.create_session(
            "s1",
            "app",
            "u",
            {},
            app_state_delta={"app:theme": "dark", "app:lang": "en"},
            user_state_delta={"user:active": False, "user:region": "US"},
        )
    finally:
        sync_config.close()
    async_config = SQLiteAsyncConfig(database=database, share_pool=False)
    try:
        async_store = SQLiteAsyncADKStore(async_config)
        session = await async_store.create_session(
            "s2",
            "app",
            "u",
            {"local": 2},
            app_state_delta={"app:lang": "fr"},
            user_state_delta={"user:active": True},
        )
        assert session["state"] == {
            "local": 2,
            "app:theme": "dark",
            "app:lang": "fr",
            "user:active": True,
            "user:region": "US",
        }
        assert await async_store.get_app_state("app") == {"app:theme": "dark", "app:lang": "fr"}
        assert await async_store.get_user_state("app", "u") == {"user:active": True, "user:region": "US"}
        assert await async_store.get_user_state("app", "other") is None
    finally:
        await async_config.close()


@pytest.mark.parametrize(("dialect", "column"), [("googlesql", "`key`"), ("spangres", '"key"')])
def test_spanner_metadata_key_is_per_configuration(dialect: str, column: str) -> None:
    """Each Spanner configuration resolves its reserved metadata column independently."""
    config = SpannerSyncConfig(
        project_id="test", instance_id="test", database_id="test", dialect=dialect, share_pool=False
    )
    try:
        store = SpannerSyncADKStore(config)
        sql, params = store._get_metadata_sql_and_params("v")
        assert sql.endswith(f" WHERE {column} = @key LIMIT 1")
        assert params == {"key": "v"}
    finally:
        config.close()


def test_bigquery_partition_filter_and_lookup_window() -> None:
    """Window session reads only and retain required partition filters for deletes."""
    config = BigQuerySyncConfig(
        project_id="proj",
        dataset_id="ds",
        share_pool=False,
        extension_config={"adk": {"require_partition_filter": True, "session_lookup_window_days": 7}},
    )
    try:
        sessions = BigQuerySyncADKStore(config)
        memory = BigQuerySyncADKMemoryStore(config)
        start = datetime.now(UTC) - timedelta(days=7)
        reads = [
            sessions._get_session_sql_and_params("a", "u", "s"),
            sessions._list_sessions_sql_and_params("a", "u", limit=3),
        ]
        for query in reads:
            assert query is not None
            sql, params = query
            assert " AND create_time IS NOT NULL AND create_time >= @window_start" in sql
            assert isinstance(params, dict)
            assert start <= datetime.fromisoformat(params["window_start"]) <= datetime.now(UTC) - timedelta(days=7)
        events, session = sessions._delete_session_sqls_and_params("a", "u", "s")
        assert events[0].endswith(" AND timestamp IS NOT NULL")
        assert session[0].endswith(" AND create_time IS NOT NULL")
        assert events[1] == session[1] == {"id": "s", "app_name": "a", "user_id": "u"}
        sql, cutoff_params = memory._delete_older_than_sql_and_params(7, "a", None)
        assert sql.endswith(" WHERE inserted_at < @cutoff AND app_name = @app_name AND timestamp IS NOT NULL")
        assert isinstance(cutoff_params, dict)
        assert datetime.fromisoformat(cutoff_params["cutoff"]).tzinfo == UTC
    finally:
        config.close()


@pytest.mark.parametrize(
    ("engine", "cutoff"),
    [
        ("mysql", "(UTC_TIMESTAMP(6) - INTERVAL ? DAY)"),
        ("mssql", "DATEADD(day, -?, SYSDATETIMEOFFSET())"),
    ],
)
def test_memory_retention_uses_the_database_clock(engine: str, cutoff: str) -> None:
    """Preserve server-side retention calculations and positional bind order."""
    if engine == "mysql":
        mysql = MySQLSyncConfig(url="mysql://test@127.0.0.1:3306/app", share_pool=False)
        try:
            sql, params = MySQLSyncADKMemoryStore(mysql)._delete_older_than_sql_and_params(14, "app", "user")
        finally:
            mysql.close()
    else:
        mssql = MSSQLSyncConfig(url="mssql://test@127.0.0.1:1433/app", share_pool=False)
        try:
            sql, params = MSSQLSyncADKMemoryStore(mssql)._delete_older_than_sql_and_params(14, "app", "user")
        finally:
            mssql.close()
    assert sql.endswith(f" WHERE inserted_at < {cutoff} AND app_name = ? AND scope = ?")
    assert params == (14, "app", "user")
