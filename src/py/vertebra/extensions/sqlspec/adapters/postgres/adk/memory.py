"""PostgreSQL ADK vector, BM25, and full-text memory stores."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, cast

from vertebra.extensions.sqlspec._adk import (
    AdapterAsyncADKMemoryStore,
    AdapterSyncADKMemoryStore,
    StoredMemory,
    escape_like_pattern,
)
from vertebra.extensions.sqlspec.adapters.postgres.adk._common import POSTGRES_ADK_EXTENSION_OPTIONS
from vertebra.extensions.sqlspec.adapters.postgres.core import (
    POSTGRES_JSON_FALLBACK,
    is_pg_table_missing,
    pg_ensure_utc,
    pg_index_name,
    pg_json_dumps,
    pg_json_loads,
    pg_row_value,
    pg_table_ref,
    pg_vector_literal,
)
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from vertebra.extensions.sqlspec.adapters.postgres.config import PostgresAsyncConfig, PostgresSyncConfig
else:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")

__all__ = (
    "PostgresAsyncADKMemoryStore",
    "PostgresSyncADKMemoryStore",
)


class _PostgresADKMemorySQLMixin:
    """Shared PostgreSQL DDL and query builders for sync/async ADK memory stores."""

    __slots__ = ()

    extension_config_options: ClassVar[frozenset[str]] = POSTGRES_ADK_EXTENSION_OPTIONS

    if TYPE_CHECKING:
        _enable_bm25: bool
        _enabled: bool
        _json_deserializer: Any
        _json_serializer: Any
        _max_results: int
        _memory_table: str
        _owner_id_column_ddl: str | None
        _owner_id_column_name: str | None
        _scann_num_leaves: int
        _scann_quantizer: str
        _use_fts: bool
        _vector_dimensions: int
        _vector_index_type: str

        def _ensure_enabled(self) -> None: ...

    def _build_memory_table_ddl(self) -> str:
        return self._render_memory_table_ddl(
            self._memory_table,
            self._owner_id_column_ddl,
            vector_dimensions=self._vector_dimensions,
            vector_index_type=self._vector_index_type,
            scann_num_leaves=self._scann_num_leaves,
            scann_quantizer=self._scann_quantizer,
            enable_bm25=self._enable_bm25,
            use_fts=self._use_fts,
        )

    def _drop_memory_table_sql(self) -> list[str]:
        return [f"DROP TABLE IF EXISTS {pg_table_ref(self._memory_table)};"]

    def _build_insert_sql_and_params(self, entry: StoredMemory, owner_id: object | None) -> tuple[str, tuple[Any, ...]]:
        table_ref = pg_table_ref(self._memory_table)
        emb = entry.get("embedding")
        emb_bind: Any = pg_vector_literal(emb) if emb is not None else None
        content_json = pg_json_dumps(entry["content_json"], serializer=self._json_serializer)
        metadata_val = entry.get("metadata_json")
        metadata_json = (
            pg_json_dumps(metadata_val, serializer=self._json_serializer) if metadata_val is not None else None
        )
        if self._owner_id_column_name:
            owner_col = pg_table_ref(self._owner_id_column_name, "owner column")
            sql = (
                f"INSERT INTO {table_ref} (id, session_id, app_name, user_id, scope, event_id, author, "
                f"{owner_col}, timestamp, embedding, content_json, content_text, metadata_json, inserted_at) "
                "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10::vector, $11::jsonb, $12, $13::jsonb, $14) "
                "ON CONFLICT (app_name, user_id, event_id) DO NOTHING"
            )
            params: tuple[Any, ...] = (
                entry["id"],
                entry["session_id"],
                entry["app_name"],
                entry["user_id"],
                entry.get("scope", "user"),
                entry["event_id"],
                entry.get("author"),
                owner_id,
                pg_ensure_utc(entry["timestamp"]),
                emb_bind,
                content_json,
                entry["content_text"],
                metadata_json,
                pg_ensure_utc(entry["inserted_at"]),
            )
            return sql, params
        sql = (
            f"INSERT INTO {table_ref} (id, session_id, app_name, user_id, scope, event_id, author, "
            "timestamp, embedding, content_json, content_text, metadata_json, inserted_at) "
            "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9::vector, $10::jsonb, $11, $12::jsonb, $13) "
            "ON CONFLICT (app_name, user_id, event_id) DO NOTHING"
        )
        params = (
            entry["id"],
            entry["session_id"],
            entry["app_name"],
            entry["user_id"],
            entry.get("scope", "user"),
            entry["event_id"],
            entry.get("author"),
            pg_ensure_utc(entry["timestamp"]),
            emb_bind,
            content_json,
            entry["content_text"],
            metadata_json,
            pg_ensure_utc(entry["inserted_at"]),
        )
        return sql, params

    def _build_search_sql_and_params(
        self,
        query: str,
        app_name: str,
        user_id: str,
        limit: int | None,
        scope_filter: Literal["all", "user", "app"],
        embedding: Sequence[float] | None,
    ) -> tuple[str, tuple[Any, ...]] | None:
        self._ensure_enabled()
        has_query = bool(query and query.strip())
        if not has_query and embedding is None:
            return None
        effective_limit = limit if limit is not None else self._max_results
        if effective_limit <= 0:
            return None
        table_ref = pg_table_ref(self._memory_table)
        where_scope, scope_params = self._build_memory_scope_where(app_name, user_id, scope_filter)
        scope_count = len(scope_params)
        columns = (
            "id, session_id, app_name, user_id, scope, event_id, author, "
            "timestamp, content_json, content_text, metadata_json, inserted_at, embedding"
        )
        if embedding is not None and self._enable_bm25 and has_query:
            p_vec = f"${scope_count + 1}"
            p_txt = f"${scope_count + 2}"
            p_cand = f"${scope_count + 3}"
            p_lim = f"${scope_count + 4}"
            candidate_limit = max(effective_limit * 2, 50)
            m_cols = ", ".join(f"m.{col.strip()}" for col in columns.split(","))
            sql = (
                f"WITH vector_matches AS ("
                f"SELECT id, RANK() OVER (ORDER BY embedding <=> {p_vec}::vector) AS rank_vec "
                f"FROM {table_ref} WHERE {where_scope} AND embedding IS NOT NULL LIMIT {p_cand}"
                "), text_matches AS ("
                f"SELECT id, RANK() OVER (ORDER BY content_text <@> {p_txt}) AS rank_txt "
                f"FROM {table_ref} WHERE {where_scope} LIMIT {p_cand}"
                ") "
                f"SELECT {m_cols} FROM {table_ref} m "
                "LEFT JOIN vector_matches v ON m.id = v.id "
                "LEFT JOIN text_matches t ON m.id = t.id "
                "WHERE v.id IS NOT NULL OR t.id IS NOT NULL "
                "ORDER BY (COALESCE(1.0 / (60 + v.rank_vec), 0.0) + COALESCE(1.0 / (60 + t.rank_txt), 0.0)) DESC, "
                f"m.timestamp DESC LIMIT {p_lim}"
            )
            return sql, (*scope_params, pg_vector_literal(embedding), query, candidate_limit, effective_limit)
        if embedding is not None:
            p_vec = f"${scope_count + 1}"
            p_lim = f"${scope_count + 2}"
            sql = (
                f"SELECT {columns} FROM {table_ref} "
                f"WHERE {where_scope} AND embedding IS NOT NULL "
                f"ORDER BY embedding <=> {p_vec}::vector ASC, timestamp DESC LIMIT {p_lim}"
            )
            return sql, (*scope_params, pg_vector_literal(embedding), effective_limit)
        if self._use_fts:
            p_q = f"${scope_count + 1}"
            p_lim = f"${scope_count + 2}"
            sql = (
                f"SELECT {columns} FROM {table_ref} WHERE {where_scope} "
                f"AND to_tsvector('english', content_text) @@ plainto_tsquery('english', {p_q}) "
                f"ORDER BY ts_rank(to_tsvector('english', content_text), plainto_tsquery('english', {p_q})) DESC, "
                f"timestamp DESC LIMIT {p_lim}"
            )
            return sql, (*scope_params, query, effective_limit)
        p_q = f"${scope_count + 1}"
        p_lim = f"${scope_count + 2}"
        escaped = escape_like_pattern(query)
        sql = (
            f"SELECT {columns} FROM {table_ref} WHERE {where_scope} AND content_text ILIKE {p_q} ESCAPE '\\' "
            f"ORDER BY timestamp DESC LIMIT {p_lim}"
        )
        return sql, (*scope_params, f"%{escaped}%", effective_limit)

    def _delete_by_session_sql_and_params(
        self,
        session_id: str,
        app_name: str,
        user_id: str,
    ) -> tuple[str, tuple[str, str, str]]:
        self._ensure_enabled()
        table_ref = pg_table_ref(self._memory_table)
        sql = f"DELETE FROM {table_ref} WHERE session_id = $1 AND app_name = $2 AND user_id = $3"
        return sql, (session_id, app_name, user_id)

    def _delete_older_than_sql_and_params(
        self,
        days: int,
        app_name: str | None,
        scope: str | None,
    ) -> tuple[str, list[Any]]:
        self._ensure_enabled()
        table_ref = pg_table_ref(self._memory_table)
        cutoff = datetime.now(UTC) - timedelta(days=days)
        params: list[Any] = [cutoff]
        clauses = ["inserted_at < $1"]
        if app_name is not None:
            params.append(app_name)
            clauses.append(f"app_name = ${len(params)}")
        if scope in {"user", "app"}:
            params.append(scope)
            clauses.append(f"scope = ${len(params)}")
        sql = f"DELETE FROM {table_ref} WHERE {' AND '.join(clauses)}"
        return sql, params

    def _is_table_missing(self, exc: Exception) -> bool:
        return is_pg_table_missing(exc)

    def _decode_memory_row(self, row: Any) -> StoredMemory:
        return _row_to_stored_memory(row, deserializer=self._json_deserializer)

    @staticmethod
    def _memory_index_statements(
        memory_table: str,
        *,
        use_fts: bool,
        enable_bm25: bool,
        vector_index_type: str,
        scann_num_leaves: object,
        scann_quantizer: str,
    ) -> list[str]:
        """Build companion index DDL statements for the PostgreSQL ADK memory table."""
        table_ref = pg_table_ref(memory_table)
        stmts = [
            f"CREATE INDEX IF NOT EXISTS {pg_index_name('idx', memory_table, 'app_scope_user_time')} "
            f"ON {table_ref} (app_name, scope, user_id, timestamp DESC);",
            f"CREATE INDEX IF NOT EXISTS {pg_index_name('idx', memory_table, 'scope')} ON {table_ref} (app_name, scope);",
            f"CREATE INDEX IF NOT EXISTS {pg_index_name('idx', memory_table, 'session')} ON {table_ref} (session_id);",
        ]
        if use_fts:
            stmts.append(
                f"CREATE INDEX IF NOT EXISTS {pg_index_name('idx', memory_table, 'fts')} "
                f"ON {table_ref} USING GIN (to_tsvector('english', content_text));"
            )
        if enable_bm25:
            stmts.append(
                f"CREATE INDEX IF NOT EXISTS {pg_index_name('idx', memory_table, 'bm25')} "
                f"ON {table_ref} USING bm25 (content_text) WITH (text_config = 'english');"
            )
        if vector_index_type == "scann":
            if not isinstance(scann_num_leaves, int) or isinstance(scann_num_leaves, bool) or scann_num_leaves <= 0:
                msg = "extension_config['adk']['scann_num_leaves'] must be a positive integer"
                raise ImproperConfigurationError(msg)
            if scann_quantizer.upper() not in _VALID_SCANN_QUANTIZERS:
                msg = f"Invalid SCaNN quantizer '{scann_quantizer}'. Must be one of: SQ8, FP32, AH"
                raise ImproperConfigurationError(msg)
            stmts.append(
                f"CREATE INDEX IF NOT EXISTS {pg_index_name('idx', memory_table, 'scann')} "
                f"ON {table_ref} USING scann (embedding) "
                f"WITH (num_leaves = {scann_num_leaves}, quantizer = '{scann_quantizer}');"
            )
        elif vector_index_type == "ivfflat":
            stmts.append(
                f"CREATE INDEX IF NOT EXISTS {pg_index_name('idx', memory_table, 'ivfflat')} "
                f"ON {table_ref} USING ivfflat (embedding vector_cosine_ops);"
            )
        elif vector_index_type == "hnsw":
            stmts.append(
                f"CREATE INDEX IF NOT EXISTS {pg_index_name('idx', memory_table, 'hnsw')} "
                f"ON {table_ref} USING hnsw (embedding vector_cosine_ops);"
            )
        else:
            msg = f"Invalid vector_index_type '{vector_index_type}'. Must be one of: hnsw, ivfflat, scann"
            raise ImproperConfigurationError(msg)
        return stmts

    @staticmethod
    def _render_memory_table_ddl(
        memory_table: str,
        owner_id_ddl: str | None,
        *,
        vector_dimensions: int,
        vector_index_type: str,
        scann_num_leaves: object,
        scann_quantizer: str,
        enable_bm25: bool,
        use_fts: bool,
    ) -> str:
        """Build PostgreSQL DDL for ADK memory entries with pgvector and FTS/BM25 indexes."""
        table_ref = pg_table_ref(memory_table)
        owner_col = f"{owner_id_ddl}, " if owner_id_ddl else ""
        indexes = _PostgresADKMemorySQLMixin._memory_index_statements(
            memory_table,
            use_fts=use_fts,
            enable_bm25=enable_bm25,
            vector_index_type=vector_index_type,
            scann_num_leaves=scann_num_leaves,
            scann_quantizer=scann_quantizer,
        )
        create_stmt = (
            f"CREATE TABLE IF NOT EXISTS {table_ref} ("
            "id VARCHAR(128) PRIMARY KEY, "
            "session_id VARCHAR(128) NOT NULL, "
            "app_name VARCHAR(128) NOT NULL, "
            "user_id VARCHAR(128) NOT NULL, "
            "scope VARCHAR(16) NOT NULL DEFAULT 'user', "
            "event_id VARCHAR(128) NOT NULL, "
            "author VARCHAR(256), "
            f"{owner_col}"
            "timestamp TIMESTAMPTZ NOT NULL, "
            f"embedding VECTOR({int(vector_dimensions)}), "
            f"content_json {POSTGRES_JSON_FALLBACK} NOT NULL, "
            "content_text TEXT NOT NULL, "
            f"metadata_json {POSTGRES_JSON_FALLBACK}, "
            "inserted_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP, "
            "UNIQUE (app_name, user_id, event_id)"
            ");"
        )
        return "\n".join((create_stmt, *indexes))

    @staticmethod
    def _build_memory_scope_where(
        app_name: str, user_id: str, scope_filter: Literal["all", "user", "app"]
    ) -> tuple[str, tuple[Any, ...]]:
        """Build ``$N`` PostgreSQL scope predicates matching user, app, or combined memory scopes."""
        if scope_filter == "user":
            return "app_name = $1 AND scope = 'user' AND user_id = $2", (app_name, user_id)
        if scope_filter == "app":
            return "app_name = $1 AND scope = 'app'", (app_name,)
        return "app_name = $1 AND ((scope = 'user' AND user_id = $2) OR scope = 'app')", (app_name, user_id)


class PostgresSyncADKMemoryStore(_PostgresADKMemorySQLMixin, AdapterSyncADKMemoryStore):
    """Synchronous PostgreSQL ADK memory store supporting pgvector, BM25, and ``tsvector`` FTS."""

    __slots__ = ()

    def __init__(self, config: PostgresSyncConfig, *, read_config: PostgresSyncConfig | None = None) -> None:
        """Initialize synchronous PostgreSQL memory store settings."""
        super().__init__(config, read_config=read_config)


class PostgresAsyncADKMemoryStore(_PostgresADKMemorySQLMixin, AdapterAsyncADKMemoryStore):
    """Asynchronous PostgreSQL ADK memory store supporting pgvector, BM25, and ``tsvector`` FTS."""

    __slots__ = ()

    def __init__(self, config: PostgresAsyncConfig, *, read_config: PostgresAsyncConfig | None = None) -> None:
        """Initialize asynchronous PostgreSQL memory store settings."""
        super().__init__(config, read_config=read_config)


_VALID_SCANN_QUANTIZERS: Final[frozenset[str]] = frozenset({"SQ8", "FP32", "AH"})


def _row_to_stored_memory(row: Any, *, deserializer: Any = None) -> StoredMemory:
    """Decode a PostgreSQL memory row mapping into a ``StoredMemory`` dictionary."""
    raw_content = pg_row_value(row, "content_json", 8)
    raw_meta = pg_row_value(row, "metadata_json", 10)
    raw_embedding = pg_row_value(row, "embedding", 12)
    decoded_embedding: list[float] | None = None
    if raw_embedding is not None:
        if isinstance(raw_embedding, str):
            trimmed = raw_embedding.strip().strip("[]")
            decoded_embedding = [float(item) for item in trimmed.split(",") if item.strip()] if trimmed else []
        elif isinstance(raw_embedding, Sequence) and not isinstance(raw_embedding, (bytes, bytearray)):
            decoded_embedding = [float(item) for item in raw_embedding]
    return cast(
        "StoredMemory",
        {
            "id": str(pg_row_value(row, "id", 0)),
            "session_id": str(pg_row_value(row, "session_id", 1)),
            "app_name": str(pg_row_value(row, "app_name", 2)),
            "user_id": str(pg_row_value(row, "user_id", 3)),
            "scope": str(pg_row_value(row, "scope", 4)),
            "event_id": str(pg_row_value(row, "event_id", 5)),
            "author": pg_row_value(row, "author", 6),
            "timestamp": pg_ensure_utc(pg_row_value(row, "timestamp", 7)),
            "embedding": decoded_embedding,
            "content_json": pg_json_loads(raw_content, deserializer=deserializer) or {},
            "content_text": str(pg_row_value(row, "content_text", 9) or ""),
            "metadata_json": pg_json_loads(raw_meta, deserializer=deserializer) if raw_meta is not None else None,
            "inserted_at": pg_ensure_utc(pg_row_value(row, "inserted_at", 11)),
        },
    )
