"""DuckDB ADK memory stores with `fts` BM25 and `list_cosine_similarity` ranking."""

from __future__ import annotations

import contextlib
import logging
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, cast

from vertebra.extensions.sqlspec._adk import (
    AdapterAsyncADKMemoryStore,
    AdapterSyncADKMemoryStore,
    StoredMemory,
    adk_settings,
    ensure_utc,
    escape_like_pattern,
    resolve_json_codecs,
    returns_when_table_missing,
    returns_when_table_missing_async,
)
from vertebra.extensions.sqlspec.adapters.duckdb.adk._common import (
    DUCKDB_ADK_EXTENSION_OPTIONS,
    duckdb_index_name,
)
from vertebra.extensions.sqlspec.adapters.duckdb.core import (
    build_duckdb_scope_where,
    duckdb_json_dict,
    duckdb_row_value,
    format_duckdb_identifier,
    is_duckdb_table_missing,
    split_schema_and_table,
)
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json, encode_json

if TYPE_CHECKING:
    from vertebra.extensions.sqlspec.adapters.duckdb.config import DuckDBAsyncConfig, DuckDBSyncConfig
else:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")

__all__ = (
    "DuckDBAsyncADKMemoryStore",
    "DuckDBSyncADKMemoryStore",
)

logger = logging.getLogger("vertebra.extensions.sqlspec.adapters.duckdb.adk")


class _DuckDBADKMemorySQLMixin:
    """Shared DuckDB DDL and SQL query builders for sync and async ADK memory stores."""

    __slots__ = ()

    adapter_name: ClassVar[str | None] = "vertebra_duckdb"
    _max_table_name_parts: ClassVar[int] = 2
    extension_config_options: ClassVar[frozenset[str]] = DUCKDB_ADK_EXTENSION_OPTIONS

    if TYPE_CHECKING:
        _enabled: bool
        _enable_vector: bool
        _json_deserializer: Any
        _json_serializer: Any
        _memory_table: str
        _use_fts: bool
        _max_results: int
        _owner_id_column_ddl: str | None
        _owner_id_column_name: str | None
        _config: Any

        def _ensure_enabled(self) -> None: ...

    def _init_common(self: Any, config: Any) -> None:
        self._json_serializer, self._json_deserializer = resolve_json_codecs(config)
        adk_cfg = adk_settings(config)
        if "memory_use_fts" not in adk_cfg and "use_fts" in adk_cfg:
            self._use_fts = bool(adk_cfg["use_fts"])
        self._enable_vector = bool(adk_cfg.get("enable_vector", True))

    def _memory_index_statements(self) -> list[str]:
        table_ref = format_duckdb_identifier(self._memory_table)
        idx_app_scope_user_time = duckdb_index_name(self._memory_table, "app_scope_user_time")
        idx_scope = duckdb_index_name(self._memory_table, "scope")
        idx_session = duckdb_index_name(self._memory_table, "session")
        return [
            f"CREATE INDEX IF NOT EXISTS {idx_app_scope_user_time} ON {table_ref}(app_name, scope, user_id, timestamp DESC)",
            f"CREATE INDEX IF NOT EXISTS {idx_scope} ON {table_ref}(app_name, scope)",
            f"CREATE INDEX IF NOT EXISTS {idx_session} ON {table_ref}(session_id)",
        ]

    def _build_memory_table_ddl(self) -> str:
        table_ref = format_duckdb_identifier(self._memory_table)
        owner_line = f",\n    {self._owner_id_column_ddl}" if self._owner_id_column_ddl else ""
        index_lines = ";\n".join(self._memory_index_statements())
        return (
            f"CREATE TABLE IF NOT EXISTS {table_ref} (\n"
            "    id VARCHAR(128) PRIMARY KEY,\n"
            "    session_id VARCHAR(128) NOT NULL,\n"
            "    app_name VARCHAR(128) NOT NULL,\n"
            "    user_id VARCHAR(128) NOT NULL,\n"
            "    scope VARCHAR(16) NOT NULL DEFAULT 'user',\n"
            "    event_id VARCHAR(128) NOT NULL,\n"
            f"    author VARCHAR(256){owner_line},\n"
            "    timestamp TIMESTAMPTZ NOT NULL,\n"
            "    content_json VARCHAR NOT NULL,\n"
            "    content_text TEXT NOT NULL,\n"
            "    metadata_json VARCHAR,\n"
            "    embedding FLOAT[],\n"
            "    inserted_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,\n"
            "    UNIQUE (app_name, user_id, event_id)\n"
            ");\n"
            f"{index_lines};"
        )

    def _drop_memory_table_sql(self) -> list[str]:
        return [f"DROP TABLE IF EXISTS {format_duckdb_identifier(self._memory_table)}"]

    def _fts_schema_name(self) -> str:
        schema, bare_table = split_schema_and_table(self._memory_table)
        return f"fts_{schema}_{bare_table}"

    def _fts_index_ddl(self, *, overwrite: bool) -> str:
        opts = self._render_fts_options(self._config, overwrite=overwrite)
        escaped_table = self._memory_table.replace("'", "''")
        return f"PRAGMA create_fts_index('{escaped_table}', 'id', 'content_text', {opts})"

    def _build_memory_insert_sql_and_params(
        self,
        entries: Sequence[StoredMemory],
        owner_id: object | None,
    ) -> tuple[str, list[tuple[Any, ...]]]:
        table_ref = format_duckdb_identifier(self._memory_table)
        emb_expr = "CASE WHEN ? IS NULL THEN NULL ELSE CAST(? AS FLOAT[]) END"
        if self._owner_id_column_name:
            owner_ident = format_duckdb_identifier(self._owner_id_column_name)
            sql = (
                f"INSERT INTO {table_ref} ("
                "id, session_id, app_name, user_id, scope, event_id, author, "
                f"{owner_ident}, timestamp, content_json, content_text, metadata_json, embedding, inserted_at"
                f") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, {emb_expr}, ?) "
                "ON CONFLICT (app_name, user_id, event_id) DO NOTHING RETURNING 1 AS inserted"
            )
        else:
            sql = (
                f"INSERT INTO {table_ref} ("
                "id, session_id, app_name, user_id, scope, event_id, author, "
                "timestamp, content_json, content_text, metadata_json, embedding, inserted_at"
                f") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, {emb_expr}, ?) "
                "ON CONFLICT (app_name, user_id, event_id) DO NOTHING RETURNING 1 AS inserted"
            )
        rows: list[tuple[Any, ...]] = []
        for entry in entries:
            emb_null, emb_val = self._embedding_bind_pair(entry)
            metadata_json = entry.get("metadata_json")
            meta_str = encode_json(metadata_json) if metadata_json is not None else None
            ts_iso = ensure_utc(entry["timestamp"]).isoformat()
            ins_iso = ensure_utc(entry["inserted_at"]).isoformat()
            content_str = encode_json(entry["content_json"])
            if self._owner_id_column_name:
                rows.append(
                    (
                        entry["id"],
                        entry["session_id"],
                        entry["app_name"],
                        entry["user_id"],
                        entry.get("scope", "user"),
                        entry["event_id"],
                        entry.get("author"),
                        owner_id,
                        ts_iso,
                        content_str,
                        entry["content_text"],
                        meta_str,
                        emb_null,
                        emb_val,
                        ins_iso,
                    )
                )
            else:
                rows.append(
                    (
                        entry["id"],
                        entry["session_id"],
                        entry["app_name"],
                        entry["user_id"],
                        entry.get("scope", "user"),
                        entry["event_id"],
                        entry.get("author"),
                        ts_iso,
                        content_str,
                        entry["content_text"],
                        meta_str,
                        emb_null,
                        emb_val,
                        ins_iso,
                    )
                )
        return sql, rows

    def _cosine_search_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        scope_filter: Literal["all", "user", "app"],
        embedding: Sequence[float],
        limit_value: int,
    ) -> tuple[str, tuple[Any, ...]]:
        dim = len(embedding)
        table_ref = format_duckdb_identifier(self._memory_table)
        where_scope, scope_params = build_duckdb_scope_where(app_name, user_id, scope_filter)
        vec_json = encode_json([float(x) for x in embedding])
        sql = (
            "SELECT id, session_id, app_name, user_id, scope, event_id, author, "
            "timestamp, content_json, content_text, metadata_json, CAST(embedding AS VARCHAR) AS embedding, inserted_at, "
            "list_cosine_similarity(embedding, CAST(? AS FLOAT[])) AS score "
            f"FROM {table_ref} "
            f"WHERE {where_scope} AND embedding IS NOT NULL AND len(embedding) = ? "
            "ORDER BY score DESC LIMIT ?"
        )
        return sql, (vec_json, *scope_params, dim, limit_value)

    def _fts_search_sql_and_params(
        self,
        query: str,
        app_name: str,
        user_id: str,
        scope_filter: Literal["all", "user", "app"],
        limit_value: int,
    ) -> tuple[str, tuple[Any, ...]]:
        table_ref = format_duckdb_identifier(self._memory_table)
        fts_macro = f"{format_duckdb_identifier(self._fts_schema_name())}.match_bm25"
        where_scope, scope_params = build_duckdb_scope_where(app_name, user_id, scope_filter, prefix="m")
        sql = (
            "SELECT m.id, m.session_id, m.app_name, m.user_id, m.scope, m.event_id, m.author, "
            "m.timestamp, m.content_json, m.content_text, m.metadata_json, "
            "CAST(m.embedding AS VARCHAR) AS embedding, m.inserted_at "
            f"FROM {table_ref} m "
            f"JOIN (SELECT id, {fts_macro}(id, ?, fields := 'content_text') AS score FROM {table_ref}) fts "
            f"ON m.id = fts.id WHERE {where_scope} AND fts.score IS NOT NULL "
            "ORDER BY fts.score DESC LIMIT ?"
        )
        return sql, (query, *scope_params, limit_value)

    def _ilike_search_sql_and_params(
        self,
        query: str,
        app_name: str,
        user_id: str,
        scope_filter: Literal["all", "user", "app"],
        limit_value: int,
    ) -> tuple[str, tuple[Any, ...]]:
        table_ref = format_duckdb_identifier(self._memory_table)
        where_scope, scope_params = build_duckdb_scope_where(app_name, user_id, scope_filter)
        has_query = bool(query and query.strip())
        if has_query:
            escaped = escape_like_pattern(query)
            sql = (
                "SELECT id, session_id, app_name, user_id, scope, event_id, author, "
                "timestamp, content_json, content_text, metadata_json, "
                "CAST(embedding AS VARCHAR) AS embedding, inserted_at "
                f"FROM {table_ref} WHERE {where_scope} AND content_text ILIKE ? ESCAPE '\\' ORDER BY timestamp DESC LIMIT ?"
            )
            return sql, (*scope_params, f"%{escaped}%", limit_value)
        sql = (
            "SELECT id, session_id, app_name, user_id, scope, event_id, author, "
            "timestamp, content_json, content_text, metadata_json, "
            "CAST(embedding AS VARCHAR) AS embedding, inserted_at "
            f"FROM {table_ref} WHERE {where_scope} ORDER BY timestamp DESC LIMIT ?"
        )
        return sql, (*scope_params, limit_value)

    def _delete_by_session_sql_and_params(
        self,
        session_id: str,
        app_name: str,
        user_id: str,
    ) -> tuple[str, tuple[str, str, str]]:
        table_ref = format_duckdb_identifier(self._memory_table)
        sql = f"DELETE FROM {table_ref} WHERE session_id = ? AND app_name = ? AND user_id = ? RETURNING 1 AS deleted"
        return sql, (session_id, app_name, user_id)

    def _delete_older_than_sql_and_params(
        self,
        days: int,
        app_name: str | None,
        scope: str | None,
    ) -> tuple[str, tuple[Any, ...]]:
        table_ref = format_duckdb_identifier(self._memory_table)
        cutoff = (datetime.now(UTC) - timedelta(days=int(days))).isoformat()
        clauses = ["inserted_at < ?"]
        params: list[Any] = [cutoff]
        if app_name is not None:
            clauses.append("app_name = ?")
            params.append(app_name)
        if scope is not None:
            clauses.append("scope = ?")
            params.append(scope)
        sql = f"DELETE FROM {table_ref} WHERE {' AND '.join(clauses)} RETURNING 1 AS deleted"
        return sql, tuple(params)

    def _is_table_missing(self, exc: Exception) -> bool:
        return is_duckdb_table_missing(exc)

    def _fts_index_exists_sql_and_params(self) -> tuple[str, tuple[str]]:
        return (
            "SELECT 1 AS present FROM information_schema.schemata WHERE lower(schema_name) = lower(?)",
            (self._fts_schema_name(),),
        )

    def _prepare_search_plans(
        self,
        query: str,
        app_name: str,
        user_id: str,
        limit: int | None,
        scope_filter: Literal["all", "user", "app"],
        embedding: Sequence[float] | None,
    ) -> (
        tuple[
            tuple[str, tuple[Any, ...]] | None,
            tuple[str, tuple[Any, ...]] | None,
            tuple[str, tuple[Any, ...]] | None,
        ]
        | None
    ):
        self._ensure_enabled()
        has_query = bool(query and query.strip())
        if not has_query and embedding is None:
            return None
        limit_value = limit if limit is not None else self._max_results
        if limit_value <= 0:
            return None
        vec_plan = (
            self._cosine_search_sql_and_params(app_name, user_id, scope_filter, embedding, limit_value)
            if self._enable_vector and embedding is not None and embedding
            else None
        )
        fts_plan = (
            self._fts_search_sql_and_params(query, app_name, user_id, scope_filter, limit_value)
            if has_query and self._use_fts
            else None
        )
        ilike_plan = (
            self._ilike_search_sql_and_params(query, app_name, user_id, scope_filter, limit_value)
            if has_query
            else None
        )
        return vec_plan, fts_plan, ilike_plan

    def _decode_memory_row(self, row: Any) -> StoredMemory:
        return _row_to_memory(row, deserializer=decode_json)

    @staticmethod
    def _format_duckdb_fts_option(value: object) -> str:
        if isinstance(value, bool):
            return "1" if value else "0"
        if isinstance(value, int):
            return str(value)
        if isinstance(value, str):
            escaped = value.replace("'", "''")
            return f"'{escaped}'"
        msg = f"DuckDB ADK memory_fts_options values must be str, int, or bool; got {type(value).__name__}"
        raise TypeError(msg)

    @staticmethod
    def _render_fts_options(config: Any, *, overwrite: bool) -> str:
        options: dict[str, object] = dict(_DUCKDB_FTS_DEFAULT_OPTIONS)
        adk_cfg = adk_settings(config)
        configured = adk_cfg.get("memory_fts_options") or adk_cfg.get("fts_options") or {}
        if isinstance(configured, Mapping):
            unknown = sorted(set(configured) - _DUCKDB_FTS_ALLOWED_OPTIONS)
            if unknown:
                msg = f"Unsupported DuckDB ADK memory_fts_options: {', '.join(unknown)}"
                raise ValueError(msg)
            options.update(configured)
        if overwrite:
            options["overwrite"] = 1
        order = _DUCKDB_FTS_REFRESH_OPTION_ORDER if overwrite else _DUCKDB_FTS_CREATE_OPTION_ORDER
        return ", ".join(
            f"{name}={_DuckDBADKMemorySQLMixin._format_duckdb_fts_option(options[name])}"
            for name in order
            if name in options
        )

    @staticmethod
    def _embedding_bind_pair(entry: StoredMemory) -> tuple[str | None, str]:
        raw_emb = entry.get("embedding")
        if raw_emb is None:
            return None, "[]"
        encoded = encode_json([float(x) for x in raw_emb])
        return encoded, encoded


class DuckDBSyncADKMemoryStore(_DuckDBADKMemorySQLMixin, AdapterSyncADKMemoryStore):
    """Synchronous DuckDB ADK memory store with `list_cosine_similarity` vector ranking and BM25 `fts`."""

    __slots__ = ("_enable_vector",)

    def __init__(self, config: DuckDBSyncConfig, *, read_config: DuckDBSyncConfig | None = None) -> None:
        """Initialize the synchronous DuckDB ADK memory store."""
        super().__init__(config, read_config=read_config)

    def reconcile_companion_objects_sync(self, driver: Any) -> None:
        """Create missing DuckDB memory companion indexes and FTS index without committing."""
        if not self._enabled:
            return
        for statement in self._memory_index_statements():
            driver.execute(statement)
        if self._use_fts and not self._fts_index_exists(driver) and self._ensure_fts_extension(driver):
            with contextlib.suppress(Exception):
                driver.execute(self._fts_index_ddl(overwrite=False))

    def create_tables(self) -> None:
        """Create the DuckDB memory table and optional FTS index synchronously."""
        if not self._enabled:
            return
        if not self.create_schema_enabled:
            self.reconcile_schema()
            return
        with self._config.provide_session() as driver:
            driver.execute_script(self._memory_table_ddl())
            driver.commit()
            if self._use_fts:
                self._refresh_fts_index(driver, overwrite=False)
        self.reconcile_schema(assume_existing=True)

    def insert_memory_entries(self, entries: list[StoredMemory], owner_id: object | None = None) -> int:
        """Bulk insert ADK memory entries with `(app_name, user_id, event_id)` deduplication synchronously."""
        self._ensure_enabled()
        if not entries:
            return 0
        sql, rows_params = self._build_memory_insert_sql_and_params(entries, owner_id)
        inserted = 0
        with self._config.provide_session() as driver:
            driver.begin()
            try:
                for params in rows_params:
                    res = driver.select(sql, *params)
                    inserted += len(res)
                driver.commit()
            except BaseException as exc:
                try:
                    driver.rollback()
                except Exception as rb_exc:
                    logger.debug("Sync DuckDB ADK memory rollback failed", exc_info=True)
                    exc.add_note(f"rollback failed: {rb_exc!r}")
                raise
            if self._use_fts and inserted > 0:
                self._refresh_fts_index(driver, overwrite=True)
        return inserted

    @returns_when_table_missing(list)
    def search_entries(
        self,
        query: str,
        app_name: str,
        user_id: str,
        limit: int | None = None,
        scope_filter: Literal["all", "user", "app"] = "all",
        embedding: Sequence[float] | None = None,
    ) -> list[StoredMemory]:
        """Search ADK memory via SQL `list_cosine_similarity`, DuckDB BM25 `fts`, or `ILIKE`."""
        plans = self._prepare_search_plans(query, app_name, user_id, limit, scope_filter, embedding)
        if plans is None:
            return []
        vec_plan, fts_plan, ilike_plan = plans
        rows: list[dict[str, Any]] | None = None
        if vec_plan is not None:
            vec_sql, vec_params = vec_plan
            with self._provide_replica_session(primary=False) as driver:
                rows = driver.select(vec_sql, *vec_params)

        if rows is None and fts_plan is not None:
            fts_sql, fts_params = fts_plan
            with self._provide_replica_session(primary=False) as driver:
                if self._ensure_fts_extension(driver):
                    rows = driver.select(fts_sql, *fts_params)

        if rows is None:
            if ilike_plan is None:
                return []
            ilike_sql, ilike_params = ilike_plan
            with self._provide_replica_session(primary=False) as driver:
                rows = driver.select(ilike_sql, *ilike_params)

        return [self._decode_memory_row(row) for row in (rows or ())]

    def _ensure_fts_extension(self, driver: Any) -> bool:
        with contextlib.suppress(Exception):
            driver.execute("LOAD fts")
            return True
        with contextlib.suppress(Exception):
            driver.execute("INSTALL fts")
        try:
            driver.execute("LOAD fts")
        except Exception as exc:
            logger.debug("DuckDB FTS extension unavailable: %s", exc, exc_info=True)
            return False
        return True

    def _refresh_fts_index(self, driver: Any, *, overwrite: bool) -> None:
        if not self._ensure_fts_extension(driver):
            return
        try:
            driver.execute(self._fts_index_ddl(overwrite=overwrite))
            driver.commit()
        except Exception as exc:
            logger.debug("DuckDB FTS index build skipped: %s", exc, exc_info=True)

    def _fts_index_exists(self, driver: Any) -> bool:
        sql, params = self._fts_index_exists_sql_and_params()
        return bool(driver.select(sql, *params))


class DuckDBAsyncADKMemoryStore(_DuckDBADKMemorySQLMixin, AdapterAsyncADKMemoryStore):
    """Asynchronous DuckDB ADK memory store with `list_cosine_similarity` vector ranking and BM25 `fts`."""

    __slots__ = ("_enable_vector",)

    def __init__(self, config: DuckDBAsyncConfig, *, read_config: DuckDBAsyncConfig | None = None) -> None:
        """Initialize the asynchronous DuckDB ADK memory store."""
        super().__init__(config, read_config=read_config)

    async def reconcile_companion_objects_async(self, driver: Any) -> None:
        """Create missing DuckDB memory companion indexes and FTS index without committing."""
        if not self._enabled:
            return
        for statement in self._memory_index_statements():
            await driver.execute(statement)
        if self._use_fts and not await self._fts_index_exists(driver) and await self._ensure_fts_extension(driver):
            with contextlib.suppress(Exception):
                await driver.execute(self._fts_index_ddl(overwrite=False))

    async def create_tables(self) -> None:
        """Create the DuckDB memory table and optional FTS index asynchronously."""
        if not self._enabled:
            return
        if not self.create_schema_enabled:
            await self.reconcile_schema()
            return
        ddl = await self._memory_table_ddl()
        async with self._config.provide_session() as driver:
            await driver.execute_script(ddl)
            await driver.commit()
            if self._use_fts:
                await self._refresh_fts_index(driver, overwrite=False)
        await self.reconcile_schema(assume_existing=True)

    async def insert_memory_entries(self, entries: list[StoredMemory], owner_id: object | None = None) -> int:
        """Bulk insert ADK memory entries with `(app_name, user_id, event_id)` deduplication asynchronously."""
        self._ensure_enabled()
        if not entries:
            return 0
        sql, rows_params = self._build_memory_insert_sql_and_params(entries, owner_id)
        inserted = 0
        async with self._config.provide_session() as driver:
            await driver.begin()
            try:
                for params in rows_params:
                    res = await driver.select(sql, *params)
                    inserted += len(res)
                await driver.commit()
            except BaseException as exc:
                try:
                    await driver.rollback()
                except Exception as rb_exc:
                    logger.debug("Async DuckDB ADK memory rollback failed", exc_info=True)
                    exc.add_note(f"rollback failed: {rb_exc!r}")
                raise
            if self._use_fts and inserted > 0:
                await self._refresh_fts_index(driver, overwrite=True)
        return inserted

    @returns_when_table_missing_async(list)
    async def search_entries(
        self,
        query: str,
        app_name: str,
        user_id: str,
        limit: int | None = None,
        scope_filter: Literal["all", "user", "app"] = "all",
        embedding: Sequence[float] | None = None,
    ) -> list[StoredMemory]:
        """Search ADK memory asynchronously via SQL `list_cosine_similarity`, BM25 `fts`, or `ILIKE`."""
        plans = self._prepare_search_plans(query, app_name, user_id, limit, scope_filter, embedding)
        if plans is None:
            return []
        vec_plan, fts_plan, ilike_plan = plans
        rows: list[dict[str, Any]] | None = None
        if vec_plan is not None:
            vec_sql, vec_params = vec_plan
            async with self._provide_replica_session(primary=False) as driver:
                rows = await driver.select(vec_sql, *vec_params)

        if rows is None and fts_plan is not None:
            fts_sql, fts_params = fts_plan
            async with self._provide_replica_session(primary=False) as driver:
                if await self._ensure_fts_extension(driver):
                    rows = await driver.select(fts_sql, *fts_params)

        if rows is None:
            if ilike_plan is None:
                return []
            ilike_sql, ilike_params = ilike_plan
            async with self._provide_replica_session(primary=False) as driver:
                rows = await driver.select(ilike_sql, *ilike_params)

        return [self._decode_memory_row(row) for row in (rows or ())]

    async def _ensure_fts_extension(self, driver: Any) -> bool:
        with contextlib.suppress(Exception):
            await driver.execute("LOAD fts")
            return True
        with contextlib.suppress(Exception):
            await driver.execute("INSTALL fts")
        try:
            await driver.execute("LOAD fts")
        except Exception as exc:
            logger.debug("DuckDB FTS extension unavailable: %s", exc, exc_info=True)
            return False
        return True

    async def _refresh_fts_index(self, driver: Any, *, overwrite: bool) -> None:
        if not await self._ensure_fts_extension(driver):
            return
        try:
            await driver.execute(self._fts_index_ddl(overwrite=overwrite))
            await driver.commit()
        except Exception as exc:
            logger.debug("DuckDB FTS index build skipped: %s", exc, exc_info=True)

    async def _fts_index_exists(self, driver: Any) -> bool:
        sql, params = self._fts_index_exists_sql_and_params()
        return bool(await driver.select(sql, *params))


_DUCKDB_FTS_ALLOWED_OPTIONS: Final[frozenset[str]] = frozenset(
    {"stemmer", "stopwords", "ignore", "strip_accents", "lower", "overwrite"}
)
_DUCKDB_FTS_CREATE_OPTION_ORDER: Final[tuple[str, ...]] = (
    "stemmer",
    "stopwords",
    "ignore",
    "strip_accents",
    "lower",
    "overwrite",
)
_DUCKDB_FTS_REFRESH_OPTION_ORDER: Final[tuple[str, ...]] = (
    "overwrite",
    "stemmer",
    "stopwords",
    "ignore",
    "strip_accents",
    "lower",
)
_DUCKDB_FTS_DEFAULT_OPTIONS: Final[dict[str, str | int]] = {
    "stemmer": "porter",
    "stopwords": "english",
    "strip_accents": 1,
    "lower": 1,
}


def _decode_embedding(raw: Any) -> list[float] | None:
    if raw is None:
        return None
    if isinstance(raw, str):
        raw = decode_json(raw) if raw else None
    if isinstance(raw, (list, tuple)):
        return [float(x) for x in raw]
    return None


def _row_to_memory(row: Any, *, deserializer: Callable[[Any], Any] = decode_json) -> StoredMemory:
    author = duckdb_row_value(row, "author", 6)
    meta_raw = duckdb_row_value(row, "metadata_json", 10)
    emb_raw = duckdb_row_value(row, "embedding", 11)
    return cast(
        "StoredMemory",
        {
            "id": str(duckdb_row_value(row, "id", 0)),
            "session_id": str(duckdb_row_value(row, "session_id", 1)),
            "app_name": str(duckdb_row_value(row, "app_name", 2)),
            "user_id": str(duckdb_row_value(row, "user_id", 3)),
            "scope": str(duckdb_row_value(row, "scope", 4)),
            "event_id": str(duckdb_row_value(row, "event_id", 5)),
            "author": str(author) if author is not None else None,
            "timestamp": ensure_utc(duckdb_row_value(row, "timestamp", 7)),
            "content_json": duckdb_json_dict(duckdb_row_value(row, "content_json", 8), deserializer=deserializer),
            "content_text": str(duckdb_row_value(row, "content_text", 9)),
            "metadata_json": duckdb_json_dict(meta_raw, deserializer=deserializer) if meta_raw is not None else None,
            "inserted_at": ensure_utc(duckdb_row_value(row, "inserted_at", 12)),
            "embedding": _decode_embedding(emb_raw),
        },
    )
