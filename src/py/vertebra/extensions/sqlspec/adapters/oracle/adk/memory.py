"""Oracle ADK 23ai vector and Oracle Text FTS memory stores."""

from __future__ import annotations

import array
import math
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, ClassVar, Literal, cast

from vertebra.extensions.sqlspec._adk import (
    AdapterAsyncADKMemoryStore,
    AdapterSyncADKMemoryStore,
    StoredMemory,
    adk_settings,
    escape_like_pattern,
    resolve_json_codecs,
    returns_when_table_missing,
    returns_when_table_missing_async,
)
from vertebra.extensions.sqlspec.adapters.oracle.adk._common import (
    ORACLE_ADK_EXTENSION_OPTIONS,
    detect_storage_mode_async,
    detect_storage_mode_sync,
    oracle_adk_table_features,
    plsql_ignore_exists,
    plsql_ignore_missing,
)
from vertebra.extensions.sqlspec.adapters.oracle.core import (
    is_oracle_table_missing,
    is_oracle_unique_violation,
    oracle_ensure_utc,
    oracle_index_name,
    oracle_json_column_ddl,
    oracle_json_dumps,
    oracle_json_loads,
    oracle_row_value,
    oracle_table_ref,
    sanitize_oracle_text_query,
)
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from vertebra.extensions.sqlspec.adapters.oracle.config import OracleAsyncConfig, OracleSyncConfig
else:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")

__all__ = (
    "OracleAsyncADKMemoryStore",
    "OracleSyncADKMemoryStore",
)


class _OracleADKMemorySQLMixin:
    """Shared Oracle DDL and named-bind SQL builders for sync/async ADK memory stores."""

    __slots__ = ()

    extension_config_options: ClassVar[frozenset[str]] = ORACLE_ADK_EXTENSION_OPTIONS
    _unpack_params: ClassVar[bool] = False

    if TYPE_CHECKING:
        _config: Any
        _enabled: bool
        _fts_operator: str
        _json_deserializer: Any
        _json_serializer: Any
        _json_storage_override: str | None
        _max_results: int
        _memory_table: str
        _owner_id_column_ddl: str | None
        _owner_id_column_name: str | None
        _retention_days: int | None
        _use_fts: bool
        _vector_dim_override: int | None

        def _ensure_enabled(self) -> None: ...

    def _init_common(self: Any, config: Any) -> None:
        self._json_serializer, self._json_deserializer = resolve_json_codecs(config)
        adk_cfg = adk_settings(config)
        if "use_fts" in adk_cfg and "memory_use_fts" not in adk_cfg:
            self._use_fts = bool(adk_cfg["use_fts"])
        dims = adk_cfg.get("vector_dimensions")
        self._vector_dim_override = int(dims) if dims is not None else None
        self._json_storage_override = adk_cfg.get("json_storage")
        self._fts_operator = str(adk_cfg.get("fts_operator", "ACCUM"))
        retention = adk_cfg.get("retention_days", adk_cfg.get("memory_retention_days"))
        self._retention_days = int(retention) if retention is not None else None

    def _build_memory_table_ddl(self, storage_mode: str) -> str:
        return self._render_memory_table_ddl(
            self._memory_table,
            self._owner_id_column_ddl,
            storage_mode,
            adk_settings(self._config),
            vector_dimensions=self._vector_dim_override,
            use_fts=self._use_fts,
        )

    def _drop_memory_table_sql(self) -> list[str]:
        stmts = [
            plsql_ignore_missing(f"DROP INDEX {oracle_index_name('idx', self._memory_table, 'sess')}", code=-1418),
            plsql_ignore_missing(f"DROP INDEX {oracle_index_name('idx', self._memory_table, 'scope')}", code=-1418),
        ]
        if self._use_fts:
            stmts.append(
                plsql_ignore_missing(f"DROP INDEX {oracle_index_name('idx', self._memory_table, 'fts')}", code=-1418)
            )
        stmts.append(plsql_ignore_missing(f"DROP TABLE {oracle_table_ref(self._memory_table)}"))
        return stmts

    def _build_insert_sql_and_params(self, entry: StoredMemory, owner_id: object | None) -> tuple[str, dict[str, Any]]:
        table_ref = oracle_table_ref(self._memory_table)
        emb_col = ", embedding" if self._vector_dim_override else ""
        emb_bind = ", :embedding" if self._vector_dim_override else ""
        owner_col = (
            f", {oracle_table_ref(self._owner_id_column_name, 'owner column')}" if self._owner_id_column_name else ""
        )
        owner_bind = ", :owner_id" if self._owner_id_column_name else ""
        sql = (
            f"INSERT INTO {table_ref} "
            f"(id, session_id, app_name, user_id, scope, event_id, author{owner_col}, "
            f"timestamp{emb_col}, content_json, content_text, metadata_json, inserted_at) "
            f"VALUES (:id, :session_id, :app_name, :user_id, :scope, :event_id, :author{owner_bind}, "
            f":ts{emb_bind}, :content_json, :content_text, :metadata_json, :inserted_at)"
        )
        params: dict[str, Any] = {
            "id": entry["id"],
            "session_id": entry["session_id"],
            "app_name": entry["app_name"],
            "user_id": entry["user_id"],
            "scope": entry.get("scope", "user"),
            "event_id": entry["event_id"],
            "author": entry.get("author"),
            "ts": oracle_ensure_utc(entry["timestamp"]),
            "content_json": oracle_json_dumps(entry["content_json"], serializer=self._json_serializer),
            "content_text": entry["content_text"],
            "metadata_json": oracle_json_dumps(entry.get("metadata_json"), serializer=self._json_serializer)
            if entry.get("metadata_json") is not None
            else None,
            "inserted_at": oracle_ensure_utc(entry["inserted_at"]),
        }
        if self._vector_dim_override:
            emb_val = entry.get("embedding")
            params["embedding"] = array.array("f", [float(x) for x in emb_val]) if emb_val is not None else None
        if self._owner_id_column_name:
            params["owner_id"] = owner_id
        return sql, params

    def _build_search_sql_and_params(
        self,
        query: str,
        app_name: str,
        user_id: str,
        limit: int | None,
        scope_filter: Literal["all", "user", "app"],
        embedding: Sequence[float] | None,
    ) -> tuple[str, dict[str, Any], bool, int] | None:
        self._ensure_enabled()
        has_query = bool(query and query.strip())
        if not has_query and embedding is None:
            return None
        effective_limit = limit if limit is not None else self._max_results
        if effective_limit <= 0:
            return None
        table_ref = oracle_table_ref(self._memory_table)
        where_scope, scope_params = self._build_memory_scope_where(app_name, user_id, scope_filter)
        emb_col = "embedding" if self._vector_dim_override else "NULL AS embedding"

        if embedding is not None and self._vector_dim_override:
            vec_bind = array.array("f", [float(x) for x in embedding])
            if self._use_fts and has_query:
                fts_query = sanitize_oracle_text_query(query, operator=self._fts_operator)
                sql = (
                    f"WITH vec AS ("
                    f"  SELECT id, ROW_NUMBER() OVER (ORDER BY VECTOR_DISTANCE(embedding, :query_vector, COSINE)) AS r_v "
                    f"  FROM {table_ref} WHERE {where_scope} AND embedding IS NOT NULL FETCH FIRST :top_k ROWS ONLY"
                    f"), txt AS ("
                    f"  SELECT id, ROW_NUMBER() OVER (ORDER BY SCORE(1) DESC) AS r_t "
                    f"  FROM {table_ref} WHERE {where_scope} AND CONTAINS(content_text, :text_query, 1) > 0 FETCH FIRST :top_k ROWS ONLY"
                    f") "
                    f"SELECT m.id, m.session_id, m.app_name, m.user_id, m.scope, m.event_id, m.author, "
                    f"m.timestamp, m.content_json, m.content_text, m.metadata_json, m.inserted_at, m.{emb_col} "
                    f"FROM {table_ref} m LEFT JOIN vec ON m.id = vec.id LEFT JOIN txt ON m.id = txt.id "
                    f"WHERE vec.id IS NOT NULL OR txt.id IS NOT NULL "
                    f"ORDER BY (NVL(1.0 / (60 + vec.r_v), 0) + NVL(1.0 / (60 + txt.r_t), 0)) DESC "
                    f"FETCH FIRST :top_k ROWS ONLY"
                )
                return (
                    sql,
                    {**scope_params, "query_vector": vec_bind, "text_query": fts_query, "top_k": effective_limit},
                    False,
                    effective_limit,
                )
            sql = (
                f"SELECT id, session_id, app_name, user_id, scope, event_id, author, "
                f"timestamp, content_json, content_text, metadata_json, inserted_at, {emb_col} "
                f"FROM {table_ref} WHERE {where_scope} AND embedding IS NOT NULL "
                f"ORDER BY VECTOR_DISTANCE(embedding, :query_vector, COSINE) ASC "
                f"FETCH FIRST :top_k ROWS ONLY"
            )
            return sql, {**scope_params, "query_vector": vec_bind, "top_k": effective_limit}, False, effective_limit

        if self._use_fts:
            fts_query = sanitize_oracle_text_query(query, operator=self._fts_operator)
            if not fts_query:
                return None
            sql = (
                f"SELECT id, session_id, app_name, user_id, scope, event_id, author, "
                f"timestamp, content_json, content_text, metadata_json, inserted_at, {emb_col} "
                f"FROM {table_ref} WHERE {where_scope} AND CONTAINS(content_text, :text_query, 1) > 0 "
                f"ORDER BY SCORE(1) DESC, timestamp DESC FETCH FIRST :limit_val ROWS ONLY"
            )
            return (
                sql,
                {**scope_params, "text_query": fts_query, "limit_val": effective_limit},
                False,
                effective_limit,
            )

        escaped = escape_like_pattern(query.lower())
        sql = (
            f"SELECT id, session_id, app_name, user_id, scope, event_id, author, "
            f"timestamp, content_json, content_text, metadata_json, inserted_at, {emb_col} "
            f"FROM {table_ref} WHERE {where_scope} AND LOWER(content_text) LIKE :pattern ESCAPE '\\' "
            f"ORDER BY timestamp DESC FETCH FIRST :limit_val ROWS ONLY"
        )
        return (
            sql,
            {**scope_params, "pattern": f"%{escaped}%", "limit_val": effective_limit},
            embedding is not None,
            effective_limit,
        )

    def _delete_by_session_sql_and_params(
        self,
        session_id: str,
        app_name: str,
        user_id: str,
    ) -> tuple[str, dict[str, str]]:
        self._ensure_enabled()
        table_ref = oracle_table_ref(self._memory_table)
        sql = f"DELETE FROM {table_ref} WHERE session_id = :session_id AND app_name = :app_name AND user_id = :user_id"
        return sql, {"session_id": session_id, "app_name": app_name, "user_id": user_id}

    def _delete_older_than_sql_and_params(
        self,
        days: int,
        app_name: str | None,
        scope: str | None,
    ) -> tuple[str, dict[str, Any]]:
        self._ensure_enabled()
        table_ref = oracle_table_ref(self._memory_table)
        cutoff = datetime.now(UTC) - timedelta(days=days)
        params: dict[str, Any] = {"cutoff": cutoff}
        clauses = ["inserted_at < :cutoff"]
        if app_name is not None:
            params["app_name"] = app_name
            clauses.append("app_name = :app_name")
        if scope in {"user", "app"}:
            params["scope"] = scope
            clauses.append("scope = :scope")
        return f"DELETE FROM {table_ref} WHERE {' AND '.join(clauses)}", params

    def _is_table_missing(self, exc: Exception) -> bool:
        return is_oracle_table_missing(exc)

    def _decode_memory_row(self, row: Any) -> StoredMemory:
        return self._row_to_stored_memory(row, deserializer=self._json_deserializer)

    def _decode_search_rows(
        self,
        rows: Sequence[Any],
        *,
        post_sort_cosine: bool,
        embedding: Sequence[float] | None,
        effective_limit: int,
    ) -> list[StoredMemory]:
        records = [self._decode_memory_row(row) for row in rows]
        if post_sort_cosine and embedding is not None:
            return sorted(
                records,
                key=lambda rec: self._cosine_similarity(embedding, rec.get("embedding") or ()),
                reverse=True,
            )[:effective_limit]
        return records

    @staticmethod
    def _inserted_row_count(result: Any) -> int:
        return int(getattr(result, "rows_affected", 1) or 1)

    @staticmethod
    def _render_memory_table_ddl(
        memory_table: str,
        owner_id_ddl: str | None,
        storage_mode: str,
        adk_cfg: Mapping[str, Any],
        *,
        vector_dimensions: int | None,
        use_fts: bool,
    ) -> str:
        """Build PL/SQL idempotent DDL for Oracle ADK memory entries including optional 23ai ``VECTOR`` column."""
        table_ref = oracle_table_ref(memory_table)
        owner_col = f"{owner_id_ddl}, " if owner_id_ddl else ""
        emb_col = f"embedding VECTOR({int(vector_dimensions)}, FLOAT32), " if vector_dimensions else ""
        content_col = oracle_json_column_ddl("content_json", storage_mode, not_null=True)
        metadata_col = oracle_json_column_ddl("metadata_json", storage_mode, not_null=False)
        features = oracle_adk_table_features(adk_cfg, "memory")
        stmts = [
            plsql_ignore_exists(
                f"CREATE TABLE {table_ref} ("
                "id VARCHAR2(128) PRIMARY KEY, "
                "session_id VARCHAR2(128) NOT NULL, "
                "app_name VARCHAR2(128) NOT NULL, "
                "user_id VARCHAR2(128) NOT NULL, "
                "scope VARCHAR2(16) DEFAULT 'user' NOT NULL, "
                "event_id VARCHAR2(128) NOT NULL UNIQUE, "
                "author VARCHAR2(128), "
                f"{owner_col}"
                "timestamp TIMESTAMP WITH TIME ZONE NOT NULL, "
                f"{emb_col}"
                f"{content_col}, "
                "content_text CLOB NOT NULL, "
                f"{metadata_col}, "
                "inserted_at TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL"
                f"){features}"
            ),
            plsql_ignore_exists(
                f"CREATE INDEX {oracle_index_name('idx', memory_table, 'sess')} ON {table_ref} (session_id)"
            ),
            plsql_ignore_exists(
                f"CREATE INDEX {oracle_index_name('idx', memory_table, 'scope')} ON {table_ref} (app_name, scope, user_id, timestamp DESC)"
            ),
        ]
        if use_fts:
            stmts.append(
                plsql_ignore_exists(
                    f"CREATE INDEX {oracle_index_name('idx', memory_table, 'fts')} "
                    f"ON {table_ref} (content_text) INDEXTYPE IS CTXSYS.CONTEXT"
                )
            )
        return "\n".join(stmts)

    @staticmethod
    def _build_memory_scope_where(
        app_name: str, user_id: str, scope_filter: Literal["all", "user", "app"]
    ) -> tuple[str, dict[str, Any]]:
        """Build named-bind Oracle scope predicates for user/app/combined memory queries."""
        if scope_filter == "user":
            return "app_name = :app_name AND scope = 'user' AND user_id = :user_id", {
                "app_name": app_name,
                "user_id": user_id,
            }
        if scope_filter == "app":
            return "app_name = :app_name AND scope = 'app'", {"app_name": app_name}
        return "app_name = :app_name AND ((scope = 'user' AND user_id = :user_id) OR scope = 'app')", {
            "app_name": app_name,
            "user_id": user_id,
        }

    @staticmethod
    def _cosine_similarity(left: Sequence[float], right: Sequence[float]) -> float:
        """Compute cosine similarity between two equal-length dense float sequences."""
        if not left or len(left) != len(right):
            return 0.0
        dot = sum(float(a) * float(b) for a, b in zip(left, right, strict=True))
        norm_l = math.sqrt(sum(float(a) * float(a) for a in left))
        norm_r = math.sqrt(sum(float(b) * float(b) for b in right))
        return 0.0 if norm_l == 0.0 or norm_r == 0.0 else dot / (norm_l * norm_r)

    @staticmethod
    def _row_to_stored_memory(row: Any, *, deserializer: Any = None) -> StoredMemory:
        """Decode an Oracle memory row into a ``StoredMemory`` dictionary."""
        raw_content = oracle_row_value(row, "content_json", 8)
        raw_meta = oracle_row_value(row, "metadata_json", 10)
        raw_emb = oracle_row_value(row, "embedding", 12)
        embedding = [float(x) for x in raw_emb] if raw_emb is not None else None
        return cast(
            "StoredMemory",
            {
                "id": str(oracle_row_value(row, "id", 0)),
                "session_id": str(oracle_row_value(row, "session_id", 1)),
                "app_name": str(oracle_row_value(row, "app_name", 2)),
                "user_id": str(oracle_row_value(row, "user_id", 3)),
                "scope": str(oracle_row_value(row, "scope", 4)),
                "event_id": str(oracle_row_value(row, "event_id", 5)),
                "author": oracle_row_value(row, "author", 6),
                "timestamp": oracle_ensure_utc(oracle_row_value(row, "timestamp", 7)),
                "content_json": oracle_json_loads(raw_content, deserializer=deserializer) or {},
                "content_text": str(oracle_row_value(row, "content_text", 9) or ""),
                "metadata_json": oracle_json_loads(raw_meta, deserializer=deserializer)
                if raw_meta is not None
                else None,
                "inserted_at": oracle_ensure_utc(oracle_row_value(row, "inserted_at", 11)),
                "embedding": embedding,
            },
        )


class OracleSyncADKMemoryStore(_OracleADKMemorySQLMixin, AdapterSyncADKMemoryStore):
    """Synchronous Oracle ADK memory store with 23ai ``VECTOR_DISTANCE``, RRF fusion, and Oracle Text FTS."""

    __slots__ = (
        "_fts_operator",
        "_json_storage_override",
        "_retention_days",
        "_vector_dim_override",
    )

    def __init__(self, config: OracleSyncConfig, *, read_config: OracleSyncConfig | None = None) -> None:
        """Initialize the synchronous Oracle ADK memory store."""
        super().__init__(config, read_config=read_config)

    def insert_memory_entries(self, entries: list[StoredMemory], owner_id: object | None = None) -> int:
        """Bulk-insert memory entries ignoring ``ORA-00001`` duplicate ``event_id`` violations."""
        self._ensure_enabled()
        if not entries:
            return 0
        inserted = 0
        with self._config.provide_session() as driver:
            for entry in entries:
                sql, params = self._build_insert_sql_and_params(entry, owner_id)
                try:
                    res = driver.execute(sql, params)
                    inserted += self._inserted_row_count(res)
                except Exception as exc:
                    if is_oracle_unique_violation(exc):
                        continue
                    raise
            driver.commit()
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
        """Search Oracle memory entries using 23ai ``VECTOR_DISTANCE``, RRF, Oracle Text FTS, or ``LIKE``."""
        built = self._build_search_sql_and_params(query, app_name, user_id, limit, scope_filter, embedding)
        if built is None:
            return []
        sql, params, post_sort_cosine, effective_limit = built
        with self._provide_replica_session(primary=False) as driver:
            rows = driver.select(sql, params)
        return self._decode_search_rows(
            rows,
            post_sort_cosine=post_sort_cosine,
            embedding=embedding,
            effective_limit=effective_limit,
        )

    def _memory_table_ddl(self) -> str:
        mode = detect_storage_mode_sync(self._config, self._json_storage_override)
        return self._build_memory_table_ddl(mode)


class OracleAsyncADKMemoryStore(_OracleADKMemorySQLMixin, AdapterAsyncADKMemoryStore):
    """Asynchronous Oracle ADK memory store supporting 23ai vectors, RRF fusion, and Oracle Text."""

    __slots__ = (
        "_fts_operator",
        "_json_storage_override",
        "_retention_days",
        "_vector_dim_override",
    )

    def __init__(self, config: OracleAsyncConfig, *, read_config: OracleAsyncConfig | None = None) -> None:
        """Initialize the asynchronous Oracle ADK memory store."""
        super().__init__(config, read_config=read_config)

    async def insert_memory_entries(self, entries: list[StoredMemory], owner_id: object | None = None) -> int:
        """Asynchronously bulk-insert memory entries with duplicate suppression."""
        self._ensure_enabled()
        if not entries:
            return 0
        inserted = 0
        async with self._config.provide_session() as driver:
            for entry in entries:
                sql, params = self._build_insert_sql_and_params(entry, owner_id)
                try:
                    res = await driver.execute(sql, params)
                    inserted += self._inserted_row_count(res)
                except Exception as exc:
                    if is_oracle_unique_violation(exc):
                        continue
                    raise
            await driver.commit()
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
        """Asynchronously search Oracle memory entries via vectors, RRF, FTS, or ``LIKE``."""
        built = self._build_search_sql_and_params(query, app_name, user_id, limit, scope_filter, embedding)
        if built is None:
            return []
        sql, params, post_sort_cosine, effective_limit = built
        async with self._provide_replica_session(primary=False) as driver:
            rows = await driver.select(sql, params)
        return self._decode_search_rows(
            rows,
            post_sort_cosine=post_sort_cosine,
            embedding=embedding,
            effective_limit=effective_limit,
        )

    async def _memory_table_ddl(self) -> str:
        mode = await detect_storage_mode_async(self._config, self._json_storage_override)
        return self._build_memory_table_ddl(mode)
