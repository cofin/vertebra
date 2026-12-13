"""MySQL and MariaDB ADK memory stores with FULLTEXT and native VECTOR search."""

from __future__ import annotations

import logging
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, cast

from vertebra.extensions.sqlspec._adk import (
    AdapterAsyncADKMemoryStore,
    AdapterSyncADKMemoryStore,
    StoredMemory,
    adk_settings,
    ensure_utc,
    escape_like_pattern,
    item_embedding,
    returns_when_table_missing,
    returns_when_table_missing_async,
)
from vertebra.extensions.sqlspec.adapters.mysql.adk._common import (
    MYSQL_ADK_EXTENSION_OPTIONS,
    index_name,
    naive_utc,
    resolve_mysql_json_codecs,
)
from vertebra.extensions.sqlspec.adapters.mysql.core import (
    build_mysql_scope_where,
    cosine_similarity,
    format_mysql_vector_literal,
    is_mysql_table_missing,
    mysql_json_dict,
    mysql_owner_id_column_parts,
    mysql_supports_native_vector,
    mysql_table_options,
    parse_mysql_vector,
)
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json

if TYPE_CHECKING:
    from vertebra.extensions.sqlspec.adapters.mysql.config import MySQLAsyncConfig, MySQLSyncConfig
else:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")

__all__ = (
    "MySQLAsyncADKMemoryStore",
    "MySQLSyncADKMemoryStore",
)

_logger = logging.getLogger(__name__)


class _MySQLADKMemorySQLMixin:
    """Shared MySQL/MariaDB DDL, vector/FTS query builders, and pruning SQL for ADK memory stores."""

    if not TYPE_CHECKING:
        __slots__ = ()

    adapter_name: ClassVar[str | None] = "vertebra_mysql"
    extension_config_options: ClassVar[frozenset[str]] = MYSQL_ADK_EXTENSION_OPTIONS
    _max_table_name_parts: ClassVar[int] = 2

    _config: Any
    _enabled: bool
    _memory_table: str
    _use_fts: bool
    _max_results: int
    _vector_dimensions: int
    _owner_id_column_ddl: str | None
    _owner_id_column_name: str | None
    _json_serializer: Any
    _json_deserializer: Any
    _vector_requested: bool
    _vector_resolved: bool
    _native_vector: bool
    _is_mariadb: bool

    def _init_common(self, config: Any) -> None:
        self._json_serializer, self._json_deserializer = resolve_mysql_json_codecs(config)
        (
            self._use_fts,
            self._vector_requested,
            self._vector_resolved,
            self._native_vector,
            self._is_mariadb,
        ) = self._resolve_memory_init_state(config, self._use_fts)

    def _cached_native_vector(self) -> bool | None:
        if self._vector_resolved:
            return self._native_vector
        if not self._vector_requested:
            self._vector_resolved = True
            self._native_vector = False
            return False
        return None

    def _record_probed_vector_support(self, raw_version: Any) -> bool:
        self._native_vector, self._is_mariadb = self._parse_probed_vector_support(raw_version)
        self._vector_resolved = True
        return self._native_vector

    def _validate_memory_search_args(
        self,
        query: str,
        limit: int | None,
        embedding: Sequence[float] | None,
    ) -> tuple[bool, int] | None:
        if not self._enabled:
            msg = "Memory store is disabled"
            raise RuntimeError(msg)
        has_query = bool(query and query.strip())
        if not has_query and embedding is None:
            return None
        limit_value = limit if limit is not None else self._max_results
        if limit_value <= 0:
            return None
        return has_query, limit_value

    def _build_memory_table_ddl(self) -> str:
        adk_cfg = adk_settings(self._config)
        table_options = mysql_table_options(adk_cfg, "memory_table_options")
        owner_line = ""
        fk_clause = ""
        if self._owner_id_column_ddl:
            col_def, fk_def = mysql_owner_id_column_parts(self._owner_id_column_ddl)
            owner_line = f"\n    {col_def},"
            if fk_def:
                fk_clause = f",\n    {fk_def}"
        fts_clause = (
            f",\n    FULLTEXT INDEX {index_name(self._memory_table, 'fts')} (content_text)" if self._use_fts else ""
        )
        embedding_col = f"VECTOR({max(1, int(self._vector_dimensions))})" if self._native_vector else "JSON"
        unique_key_name = index_name(self._memory_table, "app_user_event")
        return (
            f"CREATE TABLE IF NOT EXISTS {self._memory_table} (\n"
            "    id VARCHAR(128) PRIMARY KEY,\n"
            "    session_id VARCHAR(128) NOT NULL,\n"
            "    app_name VARCHAR(128) NOT NULL,\n"
            "    user_id VARCHAR(128) NOT NULL,\n"
            "    scope VARCHAR(16) NOT NULL DEFAULT 'user',\n"
            "    event_id VARCHAR(128) NOT NULL,\n"
            f"    author VARCHAR(256),{owner_line}\n"
            "    timestamp TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),\n"
            "    content_json JSON NOT NULL,\n"
            "    content_text LONGTEXT NOT NULL,\n"
            "    metadata_json JSON,\n"
            "    inserted_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),\n"
            f"    embedding {embedding_col},\n"
            f"    UNIQUE KEY {unique_key_name} (app_name, user_id, event_id),\n"
            f"    INDEX {index_name(self._memory_table, 'app_scope_user_time')} (app_name, scope, user_id, timestamp),\n"
            f"    INDEX {index_name(self._memory_table, 'scope')} (app_name, scope),\n"
            f"    INDEX {index_name(self._memory_table, 'session')} (session_id){fts_clause}{fk_clause}\n"
            f") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci{table_options};"
        )

    def _drop_memory_table_sql(self) -> list[str]:
        return [f"DROP TABLE IF EXISTS {self._memory_table}"]

    def _build_memory_insert_statement(
        self,
        entries: list[StoredMemory],
        owner_id: object | None,
    ) -> tuple[str, list[tuple[Any, ...]]]:
        if not self._native_vector:
            emb_expr = "?"
        elif self._is_mariadb:
            emb_expr = "VEC_FromText(?)"
        else:
            emb_expr = "STRING_TO_VECTOR(?)"
        if self._owner_id_column_name:
            sql = (
                f"INSERT IGNORE INTO {self._memory_table} "
                f"(id, session_id, app_name, user_id, scope, event_id, author, {self._owner_id_column_name}, "
                "timestamp, content_json, content_text, metadata_json, inserted_at, embedding) "
                f"VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, {emb_expr})"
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
                    naive_utc(entry["timestamp"]),
                    self._json_serializer(entry["content_json"]),
                    entry["content_text"],
                    self._json_serializer(entry["metadata_json"]) if entry.get("metadata_json") is not None else None,
                    naive_utc(entry["inserted_at"]),
                    format_mysql_vector_literal(entry.get("embedding")),
                )
                for entry in entries
            ]
            return sql, params_list
        sql = (
            f"INSERT IGNORE INTO {self._memory_table} "
            "(id, session_id, app_name, user_id, scope, event_id, author, "
            "timestamp, content_json, content_text, metadata_json, inserted_at, embedding) "
            f"VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, {emb_expr})"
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
                naive_utc(entry["timestamp"]),
                self._json_serializer(entry["content_json"]),
                entry["content_text"],
                self._json_serializer(entry["metadata_json"]) if entry.get("metadata_json") is not None else None,
                naive_utc(entry["inserted_at"]),
                format_mysql_vector_literal(entry.get("embedding")),
            )
            for entry in entries
        ]
        return sql, params_list

    def _build_memory_search_query(
        self,
        query: str,
        has_query: bool,
        app_name: str,
        user_id: str,
        limit_value: int,
        scope_filter: Literal["all", "user", "app"],
        embedding: Sequence[float] | None,
    ) -> tuple[str, tuple[Any, ...]]:
        where_scope, scope_params = build_mysql_scope_where(app_name, user_id, scope_filter)
        base_cols = (
            "id, session_id, app_name, user_id, scope, event_id, author, timestamp, "
            "content_json, content_text, metadata_json, inserted_at"
        )
        if self._native_vector and embedding is not None:
            vec_literal = format_mysql_vector_literal(embedding)
            dist_expr = (
                "VEC_DISTANCE_COSINE(embedding, VEC_FromText(?))"
                if self._is_mariadb
                else "DISTANCE(embedding, STRING_TO_VECTOR(?), 'COSINE')"
            )
            if has_query:
                if self._use_fts:
                    sql = (
                        f"SELECT {base_cols}, NULL AS embedding, {dist_expr} AS vector_distance "
                        f"FROM {self._memory_table} WHERE {where_scope} AND embedding IS NOT NULL "
                        "AND MATCH(content_text) AGAINST (? IN NATURAL LANGUAGE MODE) "
                        "ORDER BY vector_distance ASC LIMIT ?"
                    )
                    return sql, (vec_literal, *scope_params, query, limit_value)
                escaped = escape_like_pattern(query)
                sql = (
                    f"SELECT {base_cols}, NULL AS embedding, {dist_expr} AS vector_distance "
                    f"FROM {self._memory_table} WHERE {where_scope} AND embedding IS NOT NULL "
                    "AND content_text LIKE ? ESCAPE '\\\\' "
                    "ORDER BY vector_distance ASC LIMIT ?"
                )
                return sql, (vec_literal, *scope_params, f"%{escaped}%", limit_value)
            sql = (
                f"SELECT {base_cols}, NULL AS embedding, {dist_expr} AS vector_distance "
                f"FROM {self._memory_table} WHERE {where_scope} AND embedding IS NOT NULL "
                "ORDER BY vector_distance ASC LIMIT ?"
            )
            return sql, (vec_literal, *scope_params, limit_value)

        fetch_limit = limit_value if embedding is None else max(limit_value * 5, 50)
        if has_query:
            if self._use_fts:
                sql = (
                    f"SELECT {base_cols}, embedding "
                    f"FROM {self._memory_table} WHERE {where_scope} "
                    "AND MATCH(content_text) AGAINST (? IN NATURAL LANGUAGE MODE) "
                    "ORDER BY MATCH(content_text) AGAINST (? IN NATURAL LANGUAGE MODE) DESC, timestamp DESC LIMIT ?"
                )
                return sql, (*scope_params, query, query, fetch_limit)
            escaped = escape_like_pattern(query)
            sql = (
                f"SELECT {base_cols}, embedding "
                f"FROM {self._memory_table} WHERE {where_scope} AND content_text LIKE ? ESCAPE '\\\\' "
                "ORDER BY CASE WHEN content_text LIKE ? ESCAPE '\\\\' THEN 0 ELSE 1 END, timestamp DESC LIMIT ?"
            )
            return sql, (*scope_params, f"%{escaped}%", f"{escaped}%", fetch_limit)

        sql = (
            f"SELECT {base_cols}, embedding "
            f"FROM {self._memory_table} WHERE {where_scope} AND embedding IS NOT NULL "
            "ORDER BY timestamp DESC LIMIT ?"
        )
        return sql, (*scope_params, fetch_limit)

    def _decode_and_finalize_memory(
        self,
        rows: Sequence[Mapping[str, Any]],
        embedding: Sequence[float] | None,
        limit_value: int,
    ) -> list[StoredMemory]:
        records = [self._memory_row_to_record(row, deserializer=self._json_deserializer) for row in rows]
        if not self._native_vector and embedding is not None and records:
            query_vec = [float(x) for x in embedding]
            records.sort(
                key=lambda item: (
                    cosine_similarity(query_vec, vec) if (vec := item_embedding(item)) is not None else -1.0
                ),
                reverse=True,
            )
            return records[:limit_value]
        return records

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
        clauses = ["inserted_at < (UTC_TIMESTAMP(6) - INTERVAL ? DAY)"]
        params: list[Any] = [int(days)]
        if app_name is not None:
            clauses.append("app_name = ?")
            params.append(app_name)
        if scope is not None:
            clauses.append("scope = ?")
            params.append(scope)
        sql = f"DELETE FROM {self._memory_table} WHERE {' AND '.join(clauses)}"
        return sql, tuple(params)

    def _is_table_missing(self, exc: Exception) -> bool:
        return is_mysql_table_missing(exc)

    @staticmethod
    def _memory_row_to_record(row: Mapping[str, Any], *, deserializer: Any = decode_json) -> StoredMemory:
        """Decode a MySQL memory row mapping into a ``StoredMemory``."""
        metadata_val = row.get("metadata_json")
        return cast(
            "StoredMemory",
            {
                "id": str(row["id"]),
                "session_id": str(row["session_id"]),
                "app_name": str(row["app_name"]),
                "user_id": str(row["user_id"]),
                "scope": cast("Literal['user', 'app']", str(row.get("scope") or "user")),
                "event_id": str(row["event_id"]),
                "author": str(row["author"]) if row.get("author") is not None else None,
                "timestamp": ensure_utc(row["timestamp"]),
                "content_json": mysql_json_dict(row.get("content_json"), deserializer=deserializer),
                "content_text": str(row["content_text"]),
                "metadata_json": mysql_json_dict(metadata_val, deserializer=deserializer)
                if metadata_val is not None
                else None,
                "inserted_at": ensure_utc(row["inserted_at"]),
                "embedding": parse_mysql_vector(row.get("embedding")),
            },
        )

    @staticmethod
    def _resolve_memory_init_state(config: Any, default_use_fts: bool) -> tuple[bool, bool, bool, bool, bool]:
        """Compute initial `(use_fts, vector_requested, vector_resolved, native_vector, is_mariadb)` state."""
        adk_cfg = adk_settings(config)
        use_fts = (
            bool(adk_cfg["use_fts"]) if "memory_use_fts" not in adk_cfg and "use_fts" in adk_cfg else default_use_fts
        )
        use_vector_type = adk_cfg.get("use_vector_type")
        enable_vector_index = adk_cfg.get("enable_vector_index")
        explicit_vtype = adk_cfg.get("vector_index_type")
        explicit_native = isinstance(explicit_vtype, str) and explicit_vtype.strip().lower() in _EXPLICIT_VECTOR_MODES
        requested = (
            False if use_vector_type is False else bool(use_vector_type or enable_vector_index or explicit_native)
        )
        if not requested:
            return use_fts, False, True, False, False
        raw_version = adk_cfg.get("server_version")
        if raw_version is not None:
            version_text = str(raw_version)
            return use_fts, True, True, mysql_supports_native_vector(version_text), "mariadb" in version_text.lower()
        return use_fts, True, False, False, False

    @staticmethod
    def _parse_probed_vector_support(raw_version: Any) -> tuple[bool, bool]:
        """Return `(native_vector, is_mariadb)` from a probed `SELECT VERSION()` scalar."""
        version_text = str(raw_version) if raw_version is not None else None
        return mysql_supports_native_vector(version_text), bool(version_text and "mariadb" in version_text.lower())


class MySQLSyncADKMemoryStore(_MySQLADKMemorySQLMixin, AdapterSyncADKMemoryStore):
    """Synchronous MySQL/MariaDB ADK memory store with ``FULLTEXT`` and native ``VECTOR`` search."""

    __slots__ = (
        "_is_mariadb",
        "_native_vector",
        "_vector_requested",
        "_vector_resolved",
    )

    def __init__(self, config: MySQLSyncConfig, *, read_config: MySQLSyncConfig | None = None) -> None:
        """Initialize the synchronous MySQL ADK memory store."""
        super().__init__(config, read_config=read_config)

    def create_tables(self) -> None:
        """Create the MySQL memory table and optional ``FULLTEXT`` / ``VECTOR`` columns."""
        if not self._enabled:
            return
        if not self.create_schema_enabled:
            self.reconcile_schema()
            return
        with self._config.provide_session() as driver:
            self._resolve_native_vector_sync(driver)
            driver.execute_script(self._build_memory_table_ddl())
            driver.commit()

    def insert_memory_entries(self, entries: list[StoredMemory], owner_id: object | None = None) -> int:
        """Bulk insert memory entries ignoring duplicate ``(app_name, user_id, event_id)`` rows."""
        self._ensure_enabled()
        if not entries:
            return 0
        with self._config.provide_session() as driver:
            self._resolve_native_vector_sync(driver)
            sql, params_list = self._build_memory_insert_statement(entries, owner_id)
            res = driver.execute_many(sql, params_list)
            driver.commit()
            return int(res.rows_affected or 0)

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
        """Search memory entries using native ``VEC_DISTANCE_COSINE``, ``FULLTEXT``, ``LIKE``, or cosine fallback."""
        validated = self._validate_memory_search_args(query, limit, embedding)
        if validated is None:
            return []
        has_query, limit_value = validated
        with self._provide_replica_session(primary=False) as driver:
            self._resolve_native_vector_sync(driver)
            sql, params = self._build_memory_search_query(
                query, has_query, app_name, user_id, limit_value, scope_filter, embedding
            )
            rows = driver.select(sql, *params)
        return self._decode_and_finalize_memory(rows, embedding, limit_value)

    def _resolve_native_vector_sync(self, driver: Any) -> bool:
        cached = self._cached_native_vector()
        if cached is not None:
            return cached
        raw_version: Any = None
        try:
            raw_version = driver.select_value_or_none("SELECT VERSION()")
        except Exception:
            _logger.debug("Sync MySQL VERSION() probe failed", exc_info=True)
            raw_version = None
        return self._record_probed_vector_support(raw_version)


class MySQLAsyncADKMemoryStore(_MySQLADKMemorySQLMixin, AdapterAsyncADKMemoryStore):
    """Asynchronous MySQL/MariaDB ADK memory store with ``FULLTEXT`` and native ``VECTOR`` search."""

    __slots__ = (
        "_is_mariadb",
        "_native_vector",
        "_vector_requested",
        "_vector_resolved",
    )

    def __init__(self, config: MySQLAsyncConfig, *, read_config: MySQLAsyncConfig | None = None) -> None:
        """Initialize the asynchronous MySQL ADK memory store."""
        super().__init__(config, read_config=read_config)

    async def create_tables(self) -> None:
        """Create the MySQL memory table asynchronously."""
        if not self._enabled:
            return
        if not self.create_schema_enabled:
            await self.reconcile_schema()
            return
        async with self._config.provide_session() as driver:
            await self._resolve_native_vector_async(driver)
            await driver.execute_script(self._build_memory_table_ddl())
            await driver.commit()

    async def insert_memory_entries(self, entries: list[StoredMemory], owner_id: object | None = None) -> int:
        """Bulk insert memory entries asynchronously ignoring duplicates."""
        self._ensure_enabled()
        if not entries:
            return 0
        async with self._config.provide_session() as driver:
            await self._resolve_native_vector_async(driver)
            sql, params_list = self._build_memory_insert_statement(entries, owner_id)
            res = await driver.execute_many(sql, params_list)
            await driver.commit()
            return int(res.rows_affected or 0)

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
        """Search memory entries asynchronously via native ``VEC_DISTANCE_COSINE``, ``FULLTEXT``, or ``LIKE``."""
        validated = self._validate_memory_search_args(query, limit, embedding)
        if validated is None:
            return []
        has_query, limit_value = validated
        async with self._provide_replica_session(primary=False) as driver:
            await self._resolve_native_vector_async(driver)
            sql, params = self._build_memory_search_query(
                query, has_query, app_name, user_id, limit_value, scope_filter, embedding
            )
            rows = await driver.select(sql, *params)
        return self._decode_and_finalize_memory(rows, embedding, limit_value)

    async def _resolve_native_vector_async(self, driver: Any) -> bool:
        cached = self._cached_native_vector()
        if cached is not None:
            return cached
        raw_version: Any = None
        try:
            raw_version = await driver.select_value_or_none("SELECT VERSION()")
        except Exception:
            _logger.debug("Async MySQL VERSION() probe failed", exc_info=True)
            raw_version = None
        return self._record_probed_vector_support(raw_version)


_EXPLICIT_VECTOR_MODES: Final[frozenset[str]] = frozenset({"mysql_vector", "vector", "native"})
