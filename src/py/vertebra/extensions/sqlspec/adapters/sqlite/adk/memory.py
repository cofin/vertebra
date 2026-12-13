"""SQLite ADK memory stores with FTS5 and cosine embedding ranking."""

from __future__ import annotations

import logging
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, ClassVar, Literal, cast

from sqlspec.exceptions import SQLParsingError

from vertebra.extensions.sqlspec._adk import (
    AdapterAsyncADKMemoryStore,
    AdapterSyncADKMemoryStore,
    StoredMemory,
    adk_settings,
    escape_like_pattern,
    item_embedding,
)
from vertebra.extensions.sqlspec.adapters.sqlite.adk._common import (
    SQLITE_ADK_EXTENSION_OPTIONS,
    _SQLiteADKCommonMixin,
    is_missing_table_error,
)
from vertebra.extensions.sqlspec.adapters.sqlite.core import (
    JULIAN_EPOCH,
    build_sqlite_scope_clause,
    cosine_similarity,
    datetime_to_julian,
    format_fts_options,
    julian_to_datetime,
    pack_embedding,
    unpack_embedding,
    validate_fts_options,
)
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json, encode_json

if TYPE_CHECKING:
    from vertebra.extensions.sqlspec.adapters.sqlite.config import SQLiteAsyncConfig, SQLiteSyncConfig
else:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")

__all__ = (
    "SQLiteAsyncADKMemoryStore",
    "SQLiteSyncADKMemoryStore",
)

logger = logging.getLogger("vertebra.extensions.sqlspec.adapters.sqlite.adk")


class _SQLiteADKMemorySQLMixin(_SQLiteADKCommonMixin):
    """Shared SQLite DDL and query builders for synchronous and asynchronous ADK memory stores."""

    if not TYPE_CHECKING:
        __slots__ = ()

    extension_config_options: ClassVar[frozenset[str]] = SQLITE_ADK_EXTENSION_OPTIONS

    if TYPE_CHECKING:
        _enabled: bool
        _fts_options: dict[str, Any]
        _max_results: int
        _memory_table: str
        _owner_id_column_ddl: str | None
        _owner_id_column_name: str | None
        _use_fts: bool

        def _ensure_enabled(self) -> None: ...

    def _init_common(self, config: Any) -> None:
        super()._init_common(config)
        adk_cfg = adk_settings(config)
        if "memory_use_fts" not in adk_cfg and "use_fts" in adk_cfg:
            self._use_fts = bool(adk_cfg["use_fts"])
        self._fts_options = validate_fts_options(config)

    def _memory_index_statements(self) -> list[str]:
        return [
            f"CREATE INDEX IF NOT EXISTS idx_{self._memory_table}_app_scope_user_time ON {self._memory_table}(app_name, scope, user_id, timestamp DESC)",
            f"CREATE INDEX IF NOT EXISTS idx_{self._memory_table}_scope ON {self._memory_table}(app_name, scope)",
            f"CREATE INDEX IF NOT EXISTS idx_{self._memory_table}_session ON {self._memory_table}(session_id)",
        ]

    def _memory_fts_statements(self) -> dict[str, str]:
        if not self._use_fts:
            return {}
        opts = format_fts_options(self._fts_options)
        table = self._memory_table
        return {
            f"{table}_fts": (
                f"CREATE VIRTUAL TABLE IF NOT EXISTS {table}_fts USING fts5("
                f"content_text, content={table}, content_rowid=rowid{opts})"
            ),
            f"{table}_ai": (
                f"CREATE TRIGGER IF NOT EXISTS {table}_ai AFTER INSERT ON {table} BEGIN\n"
                f"    INSERT INTO {table}_fts(rowid, content_text) VALUES (new.rowid, new.content_text);\n"
                f"END"
            ),
            f"{table}_ad": (
                f"CREATE TRIGGER IF NOT EXISTS {table}_ad AFTER DELETE ON {table} BEGIN\n"
                f"    INSERT INTO {table}_fts({table}_fts, rowid, content_text) VALUES('delete', old.rowid, old.content_text);\n"
                f"END"
            ),
            f"{table}_au": (
                f"CREATE TRIGGER IF NOT EXISTS {table}_au AFTER UPDATE ON {table} BEGIN\n"
                f"    INSERT INTO {table}_fts({table}_fts, rowid, content_text) VALUES('delete', old.rowid, old.content_text);\n"
                f"    INSERT INTO {table}_fts(rowid, content_text) VALUES (new.rowid, new.content_text);\n"
                f"END"
            ),
        }

    def _memory_fts_rebuild_statement(self) -> str:
        return f"INSERT INTO {self._memory_table}_fts({self._memory_table}_fts) VALUES('rebuild')"

    def _build_memory_table_ddl(self) -> str:
        owner_line = f",\n    {self._owner_id_column_ddl}" if self._owner_id_column_ddl else ""
        index_lines = ";\n".join(self._memory_index_statements())
        fts_statements = self._memory_fts_statements()
        fts_clause = f"\n{';\n'.join(fts_statements.values())};" if fts_statements else ""
        return (
            f"CREATE TABLE IF NOT EXISTS {self._memory_table} (\n"
            f"    id TEXT PRIMARY KEY,\n"
            f"    session_id TEXT NOT NULL,\n"
            f"    app_name TEXT NOT NULL,\n"
            f"    user_id TEXT NOT NULL,\n"
            f"    scope TEXT NOT NULL DEFAULT 'user',\n"
            f"    event_id TEXT NOT NULL,\n"
            f"    author TEXT{owner_line},\n"
            f"    timestamp REAL NOT NULL,\n"
            f"    content_json TEXT NOT NULL,\n"
            f"    content_text TEXT NOT NULL,\n"
            f"    metadata_json TEXT,\n"
            f"    inserted_at REAL NOT NULL,\n"
            f"    embedding BLOB,\n"
            f"    UNIQUE (app_name, user_id, event_id)\n"
            f");\n"
            f"{index_lines};{fts_clause}"
        )

    def _drop_memory_table_sql(self) -> list[str]:
        if self._use_fts:
            return [
                f"DROP TRIGGER IF EXISTS {self._memory_table}_ai",
                f"DROP TRIGGER IF EXISTS {self._memory_table}_ad",
                f"DROP TRIGGER IF EXISTS {self._memory_table}_au",
                f"DROP TABLE IF EXISTS {self._memory_table}_fts",
                f"DROP TABLE IF EXISTS {self._memory_table}",
            ]
        return [f"DROP TABLE IF EXISTS {self._memory_table}"]

    def _build_insert_sql_and_params(
        self,
        entries: Sequence[StoredMemory],
        owner_id: object | None,
    ) -> tuple[str, list[tuple[Any, ...]]]:
        if self._owner_id_column_name:
            sql = (
                f"INSERT OR IGNORE INTO {self._memory_table} "
                f"(id, session_id, app_name, user_id, scope, event_id, author, {self._owner_id_column_name}, "
                "timestamp, content_json, content_text, metadata_json, inserted_at, embedding) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
            )
            params_list: list[tuple[Any, ...]] = [
                (
                    entry["id"],
                    entry["session_id"],
                    entry["app_name"],
                    entry["user_id"],
                    entry.get("scope", "user"),
                    entry["event_id"],
                    entry.get("author"),
                    owner_id,
                    datetime_to_julian(entry["timestamp"]),
                    encode_json(entry["content_json"]),
                    entry["content_text"],
                    encode_json(entry["metadata_json"]) if entry.get("metadata_json") is not None else None,
                    datetime_to_julian(entry["inserted_at"]),
                    pack_embedding(entry.get("embedding")),
                )
                for entry in entries
            ]
            return sql, params_list
        sql = (
            f"INSERT OR IGNORE INTO {self._memory_table} "
            "(id, session_id, app_name, user_id, scope, event_id, author, "
            "timestamp, content_json, content_text, metadata_json, inserted_at, embedding) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
        )
        params_list = [
            (
                entry["id"],
                entry["session_id"],
                entry["app_name"],
                entry["user_id"],
                entry.get("scope", "user"),
                entry["event_id"],
                entry.get("author"),
                datetime_to_julian(entry["timestamp"]),
                encode_json(entry["content_json"]),
                entry["content_text"],
                encode_json(entry["metadata_json"]) if entry.get("metadata_json") is not None else None,
                datetime_to_julian(entry["inserted_at"]),
                pack_embedding(entry.get("embedding")),
            )
            for entry in entries
        ]
        return sql, params_list

    def _build_fts_search_sql_and_params(
        self,
        query: str,
        app_name: str,
        user_id: str,
        fetch_limit: int,
        scope_filter: Literal["all", "user", "app"],
    ) -> tuple[str, tuple[Any, ...]]:
        where_scope, scope_params = build_sqlite_scope_clause("m.", app_name, user_id, scope_filter)
        fts_sql = (
            f"SELECT m.* FROM {self._memory_table} m "
            f"JOIN {self._memory_table}_fts fts ON m.rowid = fts.rowid "
            f"WHERE {where_scope} AND fts.content_text MATCH ? ORDER BY m.timestamp DESC LIMIT ?"
        )
        return fts_sql, (*scope_params, query, fetch_limit)

    def _build_fallback_search_sql_and_params(
        self,
        query: str,
        has_query: bool,
        app_name: str,
        user_id: str,
        fetch_limit: int,
        scope_filter: Literal["all", "user", "app"],
    ) -> tuple[str, tuple[Any, ...]]:
        where_scope, scope_params = build_sqlite_scope_clause("", app_name, user_id, scope_filter)
        if has_query:
            escaped = escape_like_pattern(query)
            sql = (
                f"SELECT * FROM {self._memory_table} WHERE {where_scope} AND content_text LIKE ? ESCAPE '\\' "
                "ORDER BY timestamp DESC LIMIT ?"
            )
            return sql, (*scope_params, f"%{escaped}%", fetch_limit)
        sql = (
            f"SELECT * FROM {self._memory_table} WHERE {where_scope} AND embedding IS NOT NULL "
            "ORDER BY timestamp DESC LIMIT ?"
        )
        return sql, (*scope_params, fetch_limit)

    def _delete_by_session_sql_and_params(
        self,
        session_id: str,
        app_name: str,
        user_id: str,
    ) -> tuple[str, tuple[str, str, str]]:
        sql = f"DELETE FROM {self._memory_table} WHERE session_id = ? AND app_name = ? AND user_id = ?"
        return sql, (session_id, app_name, user_id)

    def _delete_older_than_sql_and_params(
        self,
        days: int,
        app_name: str | None,
        scope: str | None,
    ) -> tuple[str, tuple[Any, ...]]:
        cutoff_julian = (datetime_to_julian(datetime.now(UTC)) or JULIAN_EPOCH) - days
        sql = f"DELETE FROM {self._memory_table} WHERE inserted_at < ?"
        params: list[Any] = [cutoff_julian]
        if app_name is not None:
            sql += " AND app_name = ?"
            params.append(app_name)
        if scope is not None:
            sql += " AND scope = ?"
            params.append(scope)
        return sql, tuple(params)

    def _missing_fts_objects_query(self) -> tuple[tuple[str, ...], str, tuple[str, ...]] | None:
        expected = tuple(self._memory_fts_statements())
        if not expected:
            return None
        placeholders = ", ".join("?" for _ in expected)
        sql = f"SELECT name FROM sqlite_master WHERE type IN ('table', 'trigger') AND lower(name) IN ({placeholders})"
        return expected, sql, tuple(name.lower() for name in expected)

    @staticmethod
    def _diff_missing_fts_objects(expected: tuple[str, ...], rows: Sequence[Mapping[str, Any]]) -> list[str]:
        present = {str(row["name"]).lower() for row in rows}
        return [name for name in expected if name.lower() not in present]

    def _has_memory_rows_sql(self) -> str:
        return f"SELECT 1 AS present FROM {self._memory_table} LIMIT 1"

    def _prepare_insert_memory_plan(
        self, entries: Sequence[StoredMemory], owner_id: object | None
    ) -> tuple[str, list[tuple[Any, ...]]] | None:
        self._ensure_enabled()
        if not entries:
            return None
        return self._build_insert_sql_and_params(entries, owner_id)

    def _prepare_search_plan(
        self,
        query: str,
        app_name: str,
        user_id: str,
        limit: int | None,
        scope_filter: Literal["all", "user", "app"],
        embedding: Sequence[float] | None,
    ) -> tuple[int, tuple[str, tuple[Any, ...]] | None, tuple[str, tuple[Any, ...]]] | None:
        self._ensure_enabled()
        has_query = bool(query and query.strip())
        if not has_query and embedding is None:
            return None
        effective_limit = limit if limit is not None else self._max_results
        fetch_limit = effective_limit if embedding is None else max(effective_limit * 5, 50)
        fts_plan = (
            self._build_fts_search_sql_and_params(query, app_name, user_id, fetch_limit, scope_filter)
            if has_query and self._use_fts
            else None
        )
        fallback_plan = self._build_fallback_search_sql_and_params(
            query, has_query, app_name, user_id, fetch_limit, scope_filter
        )
        return effective_limit, fts_plan, fallback_plan

    def _classify_fts_search_error(self, exc: Exception) -> Literal["fallback", "empty", "reraise"]:
        if is_missing_table_error(exc):
            if f"{self._memory_table}_fts" in str(exc).lower():
                logger.warning("FTS search failed; falling back to simple search: %s", exc)
                return "fallback"
            return "empty"
        if "no such module: fts5" in str(exc).lower():
            logger.warning("FTS5 unavailable; falling back to simple search: %s", exc)
            return "fallback"
        return "reraise"

    @staticmethod
    def _decode_and_rank_memory_rows(
        rows: Sequence[Mapping[str, Any]] | None,
        embedding: Sequence[float] | None,
        limit: int,
    ) -> list[StoredMemory]:
        records = [_SQLiteADKMemorySQLMixin._row_to_stored_memory(row) for row in (rows or ())]
        return _SQLiteADKMemorySQLMixin._rank_by_embedding(records, embedding, limit)

    @staticmethod
    def _row_to_stored_memory(row: Mapping[str, Any]) -> StoredMemory:
        """Convert a SQLite memory row mapping into a ``StoredMemory`` record."""
        raw_content = row.get("content_json")
        raw_meta = row.get("metadata_json")
        return cast(
            "StoredMemory",
            {
                "id": str(row["id"]),
                "session_id": str(row["session_id"]),
                "app_name": str(row["app_name"]),
                "user_id": str(row["user_id"]),
                "scope": str(row.get("scope") or "user"),
                "event_id": str(row["event_id"]),
                "author": row.get("author"),
                "timestamp": julian_to_datetime(row["timestamp"]),
                "content_json": decode_json(raw_content) if raw_content else {},
                "content_text": str(row["content_text"]),
                "metadata_json": decode_json(raw_meta) if raw_meta else None,
                "inserted_at": julian_to_datetime(row["inserted_at"]),
                "embedding": unpack_embedding(row.get("embedding")),
            },
        )

    @staticmethod
    def _rank_by_embedding(
        records: list[StoredMemory],
        embedding: Sequence[float] | None,
        limit: int,
    ) -> list[StoredMemory]:
        """Re-rank retrieved memory records by cosine similarity when an embedding is provided."""
        if embedding is not None and records:
            query_vec = [float(x) for x in embedding]
            records.sort(
                key=lambda item: (
                    cosine_similarity(query_vec, vec) if (vec := item_embedding(item)) is not None else -1.0
                ),
                reverse=True,
            )
            return records[:limit]
        return records[:limit]


class SQLiteSyncADKMemoryStore(_SQLiteADKMemorySQLMixin, AdapterSyncADKMemoryStore):
    """Synchronous SQLite ADK memory store with FTS5 and embedding cosine ranking."""

    __slots__ = ("_configured_driver_ids", "_fts_options", "_pragma_statements")

    def __init__(self, config: SQLiteSyncConfig, *, read_config: SQLiteSyncConfig | None = None) -> None:
        """Initialize the synchronous SQLite ADK memory store."""
        super().__init__(config, read_config=read_config)

    def reconcile_companion_objects_sync(self, driver: Any) -> None:
        """Create missing SQLite memory indexes and FTS5 companions without committing."""
        if not self._enabled:
            return
        for statement in self._memory_index_statements():
            driver.execute(statement)
        if not self._use_fts:
            return
        fts_statements = self._memory_fts_statements()
        missing = self._missing_fts_objects(driver)
        for name in missing:
            driver.execute(fts_statements[name])
        if missing and self._has_memory_rows(driver):
            driver.execute(self._memory_fts_rebuild_statement())

    def create_tables(self) -> None:
        """Create the SQLite ADK memory table, indexes, and optional FTS5 virtual table."""
        if not self._enabled:
            return
        if not self.create_schema_enabled:
            self.reconcile_schema()
            return
        with self._config.provide_session() as driver:
            self._prepare_driver_sync(driver)
            missing = self._missing_fts_objects(driver) if self._use_fts else []
            driver.execute_script(self._build_memory_table_ddl())
            if missing and self._has_memory_rows(driver):
                driver.execute(self._memory_fts_rebuild_statement())
            driver.commit()

    def insert_memory_entries(self, entries: list[StoredMemory], owner_id: object | None = None) -> int:
        """Bulk insert memory entries ignoring duplicate ``(app_name, user_id, event_id)`` rows."""
        plan = self._prepare_insert_memory_plan(entries, owner_id)
        if plan is None:
            return 0
        sql, params_list = plan
        with self._config.provide_session() as driver:
            self._prepare_driver_sync(driver)
            res = driver.execute_many(sql, params_list)
            driver.commit()
            return int(res.rows_affected or 0)

    def search_entries(
        self,
        query: str,
        app_name: str,
        user_id: str,
        limit: int | None = None,
        scope_filter: Literal["all", "user", "app"] = "all",
        embedding: Sequence[float] | None = None,
    ) -> list[StoredMemory]:
        """Search memory entries via FTS5 ``MATCH``, SQL ``LIKE``, or cosine vector reranking."""
        plan = self._prepare_search_plan(query, app_name, user_id, limit, scope_filter, embedding)
        if plan is None:
            return []
        effective_limit, fts_plan, fallback_plan = plan
        rows: list[dict[str, Any]] | None = None
        if fts_plan is not None:
            fts_sql, fts_params = fts_plan
            try:
                with self._provide_replica_session(primary=False) as driver:
                    self._prepare_driver_sync(driver)
                    rows = driver.select(fts_sql, *fts_params)
            except Exception as exc:
                action = self._classify_fts_search_error(exc)
                if action == "empty":
                    return []
                if action == "reraise":
                    raise
        if rows is None:
            fallback_sql, fallback_params = fallback_plan
            try:
                with self._provide_replica_session(primary=False) as driver:
                    self._prepare_driver_sync(driver)
                    rows = driver.select(fallback_sql, *fallback_params)
            except SQLParsingError as exc:
                if is_missing_table_error(exc):
                    return []
                raise
        return self._decode_and_rank_memory_rows(rows, embedding, effective_limit)

    def _missing_fts_objects(self, driver: Any) -> list[str]:
        query_plan = self._missing_fts_objects_query()
        if query_plan is None:
            return []
        expected, sql, params = query_plan
        rows = driver.select(sql, *params)
        return self._diff_missing_fts_objects(expected, rows)

    def _has_memory_rows(self, driver: Any) -> bool:
        return bool(driver.select(self._has_memory_rows_sql()))


class SQLiteAsyncADKMemoryStore(_SQLiteADKMemorySQLMixin, AdapterAsyncADKMemoryStore):
    """Asynchronous SQLite ADK memory store with FTS5 and embedding cosine ranking."""

    __slots__ = ("_configured_driver_ids", "_fts_options", "_pragma_statements")

    def __init__(self, config: SQLiteAsyncConfig, *, read_config: SQLiteAsyncConfig | None = None) -> None:
        """Initialize the asynchronous SQLite ADK memory store."""
        super().__init__(config, read_config=read_config)

    async def reconcile_companion_objects_async(self, driver: Any) -> None:
        """Create missing SQLite memory indexes and FTS5 companions asynchronously."""
        if not self._enabled:
            return
        for statement in self._memory_index_statements():
            await driver.execute(statement)
        if not self._use_fts:
            return
        fts_statements = self._memory_fts_statements()
        missing = await self._missing_fts_objects(driver)
        for name in missing:
            await driver.execute(fts_statements[name])
        if missing and await self._has_memory_rows(driver):
            await driver.execute(self._memory_fts_rebuild_statement())

    async def create_tables(self) -> None:
        """Create the SQLite ADK memory table asynchronously."""
        if not self._enabled:
            return
        if not self.create_schema_enabled:
            await self.reconcile_schema()
            return
        async with self._config.provide_session() as driver:
            await self._prepare_driver_async(driver)
            missing = await self._missing_fts_objects(driver) if self._use_fts else []
            await driver.execute_script(self._build_memory_table_ddl())
            if missing and await self._has_memory_rows(driver):
                await driver.execute(self._memory_fts_rebuild_statement())
            await driver.commit()

    async def insert_memory_entries(self, entries: list[StoredMemory], owner_id: object | None = None) -> int:
        """Bulk insert memory entries asynchronously ignoring duplicate ``(app_name, user_id, event_id)`` rows."""
        plan = self._prepare_insert_memory_plan(entries, owner_id)
        if plan is None:
            return 0
        sql, params_list = plan
        async with self._config.provide_session() as driver:
            await self._prepare_driver_async(driver)
            res = await driver.execute_many(sql, params_list)
            await driver.commit()
            return int(res.rows_affected or 0)

    async def search_entries(
        self,
        query: str,
        app_name: str,
        user_id: str,
        limit: int | None = None,
        scope_filter: Literal["all", "user", "app"] = "all",
        embedding: Sequence[float] | None = None,
    ) -> list[StoredMemory]:
        """Search memory entries asynchronously via FTS5 ``MATCH``, SQL ``LIKE``, or cosine reranking."""
        plan = self._prepare_search_plan(query, app_name, user_id, limit, scope_filter, embedding)
        if plan is None:
            return []
        effective_limit, fts_plan, fallback_plan = plan
        rows: list[dict[str, Any]] | None = None
        if fts_plan is not None:
            fts_sql, fts_params = fts_plan
            try:
                async with self._provide_replica_session(primary=False) as driver:
                    await self._prepare_driver_async(driver)
                    rows = await driver.select(fts_sql, *fts_params)
            except Exception as exc:
                action = self._classify_fts_search_error(exc)
                if action == "empty":
                    return []
                if action == "reraise":
                    raise
        if rows is None:
            fallback_sql, fallback_params = fallback_plan
            try:
                async with self._provide_replica_session(primary=False) as driver:
                    await self._prepare_driver_async(driver)
                    rows = await driver.select(fallback_sql, *fallback_params)
            except SQLParsingError as exc:
                if is_missing_table_error(exc):
                    return []
                raise
        return self._decode_and_rank_memory_rows(rows, embedding, effective_limit)

    async def _missing_fts_objects(self, driver: Any) -> list[str]:
        query_plan = self._missing_fts_objects_query()
        if query_plan is None:
            return []
        expected, sql, params = query_plan
        rows = await driver.select(sql, *params)
        return self._diff_missing_fts_objects(expected, rows)

    async def _has_memory_rows(self, driver: Any) -> bool:
        return bool(await driver.select(self._has_memory_rows_sql()))
