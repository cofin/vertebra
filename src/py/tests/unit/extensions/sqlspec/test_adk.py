"""Unit tests for Vertebra SQLSpec shared ADK store contracts and settings validation."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any, cast

import msgspec
import pytest
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.utils.serializers import from_json

from vertebra.extensions.sqlspec._adk._exec import (
    ReturningStatement,
    WriteStatement,
    WriteThenSelectStatements,
    adk_settings,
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
from vertebra.extensions.sqlspec.adapters.oracle import (
    OracleAsyncADKArtifactStore,
    OracleAsyncConfig,
    OracleSyncADKArtifactStore,
    OracleSyncConfig,
)
from vertebra.extensions.sqlspec.adapters.postgres.adk import _row_to_stored_memory as _pg_row_to_stored_memory
from vertebra.extensions.sqlspec.adapters.sqlite import (
    SQLiteAsyncADKMemoryStore,
    SQLiteAsyncConfig,
    SQLiteSyncADKMemoryStore,
    SQLiteSyncConfig,
)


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
    duck_mem = _duckdb_row_to_memory(duck_tuple, deserializer=from_json)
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
