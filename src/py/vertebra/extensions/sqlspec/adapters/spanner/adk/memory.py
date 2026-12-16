"""Cloud Spanner synchronous and asynchronous ADK memory stores with ScaNN, FTS, RRF, and Graph."""

from collections.abc import Callable, Mapping, Sequence
from datetime import datetime
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, cast

from vertebra.extensions.sqlspec.adapters.spanner.adk._common import (
    SPANNER_ADK_DIALECT,
    SPANNER_ADK_EXTENSION_OPTIONS,
    config_dialect,
    encode_json_text,
    json_expr,
    resolve_spanner_json_codecs,
    retention_ttl_days,
    row_deletion_suffix,
)
from vertebra.extensions.sqlspec.adapters.spanner.core import (
    is_spanner_table_missing,
    parse_utc_timestamp,
    validate_spanner_identifier,
)
from vertebra.extensions.sqlspec.adk import (
    AdapterAsyncADKMemoryStore,
    AdapterSyncADKMemoryStore,
    StoredMemory,
    adk_settings,
    decode_json_dict,
    escape_like_pattern,
    returns_when_table_missing,
    returns_when_table_missing_async,
)
from vertebra.extensions.sqlspec.adk.memory import _ADKMemoryStoreCore
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json

if TYPE_CHECKING:
    from vertebra.extensions.sqlspec.adapters.spanner.config import SpannerAsyncConfig, SpannerSyncConfig
else:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")

__all__ = (
    "SpannerAsyncADKMemoryStore",
    "SpannerSyncADKMemoryStore",
)


class _SpannerADKMemoryMixin(_ADKMemoryStoreCore):
    """Shared ScaNN vector, full-text ``TOKENIZE_FULLTEXT``, SQL RRF, and Spanner Graph helpers."""

    __slots__ = ()

    _adk_dialect = SPANNER_ADK_DIALECT

    adapter_name: ClassVar[str | None] = "vertebra_spanner"
    extension_config_options: ClassVar[frozenset[str]] = SPANNER_ADK_EXTENSION_OPTIONS
    _commit_after_write: ClassVar[bool] = False
    _unpack_params: ClassVar[bool] = False
    _write_session_kwargs_map: ClassVar[dict[str, Any]] = {"transaction": True}
    _read_session_kwargs_map: ClassVar[dict[str, Any]] = {"transaction": False, "read_only": True}

    def build_vector_index_sql(self, index_name: str | None = None) -> str:
        """Return a GoogleSQL ``CREATE VECTOR INDEX`` DDL using Spanner ``SCANN``."""
        store = cast("Any", self)
        table = validate_spanner_identifier(store._memory_table, "memory_table")
        resolved = validate_spanner_identifier(index_name or f"{table.replace('.', '_')}_vec_idx", "vector_index")
        leaves = max(1, int(getattr(store, "_scann_num_leaves", 100)))
        depth = int(getattr(store, "_scann_tree_depth", 2))
        distance_type = str(getattr(store, "_vector_distance_type", "COSINE"))
        return (
            f"CREATE VECTOR INDEX IF NOT EXISTS {resolved} ON {table}(embedding) "
            "WHERE embedding IS NOT NULL "
            f"OPTIONS (distance_type = '{distance_type}', tree_type = 'SCANN', tree_depth = {depth}, num_leaves = {leaves})"
        )

    def build_search_index_sql(self, index_name: str | None = None) -> str:
        """Return a GoogleSQL ``CREATE SEARCH INDEX`` DDL over ``content_tokens``."""
        store = cast("Any", self)
        table = validate_spanner_identifier(store._memory_table, "memory_table")
        resolved = validate_spanner_identifier(index_name or f"{table.replace('.', '_')}_fts_idx", "search_index")
        return f"CREATE SEARCH INDEX IF NOT EXISTS {resolved} ON {table}(content_tokens)"

    def build_property_graph_sql(self, graph_name: str | None = None) -> str:
        """Return a Spanner Graph DDL associating memory nodes via ``PROPERTY GRAPH``."""
        store = cast("Any", self)
        table = validate_spanner_identifier(store._memory_table, "memory_table")
        resolved = validate_spanner_identifier(graph_name or self._resolved_graph_name(), "graph_name")
        return f"CREATE OR REPLACE PROPERTY GRAPH {resolved} NODE TABLES ({table} KEY (id) LABEL Memory)"

    def build_vector_search_sql(
        self,
        *,
        app_name: str,
        user_id: str,
        scope_filter: Literal["all", "user", "app"] = "all",
        top_k: int = 20,
    ) -> tuple[str, dict[str, Any]]:
        """Build a Spanner SQL vector similarity search query ordered by distance."""
        store = cast("Any", self)
        table = validate_spanner_identifier(store._memory_table, "memory_table")
        dialect = config_dialect(store._config)
        where, pairs = self._build_memory_scope_where(app_name, user_id, scope_filter)
        params = dict(pairs)
        params["top_k"] = int(top_k)
        distance_expr = self._vector_distance_expression(dialect)
        sql = (
            "SELECT id, session_id, app_name, user_id, scope, event_id, author, timestamp, "
            "content_json, content_text, metadata_json, inserted_at, embedding, "
            f"{distance_expr} AS distance "
            f"FROM {table} WHERE {where} AND embedding IS NOT NULL "
            "ORDER BY distance ASC, timestamp DESC LIMIT @top_k"
        )
        return sql, params

    def build_fts_search_sql(
        self,
        *,
        app_name: str,
        user_id: str,
        query: str,
        scope_filter: Literal["all", "user", "app"] = "all",
        top_k: int = 20,
    ) -> tuple[str, dict[str, Any]]:
        """Build a Spanner full-text search query ordered by relevance score."""
        store = cast("Any", self)
        table = validate_spanner_identifier(store._memory_table, "memory_table")
        dialect = config_dialect(store._config)
        where, pairs = self._build_memory_scope_where(app_name, user_id, scope_filter)
        params = dict(pairs)
        params["query"] = query
        params["top_k"] = int(top_k)
        if dialect == "spangres":
            sql = (
                "SELECT id, session_id, app_name, user_id, scope, event_id, author, timestamp, "
                "content_json, content_text, metadata_json, inserted_at, embedding "
                f"FROM {table} "
                f"WHERE {where} AND to_tsvector('simple', content_text) @@ plainto_tsquery('simple', @query) "
                "ORDER BY ts_rank(to_tsvector('simple', content_text), plainto_tsquery('simple', @query)) DESC, "
                "timestamp DESC LIMIT @top_k"
            )
            return sql, params
        sql = (
            "SELECT id, session_id, app_name, user_id, scope, event_id, author, timestamp, "
            "content_json, content_text, metadata_json, inserted_at, embedding "
            f"FROM {table} WHERE {where} AND SEARCH(content_tokens, @query) "
            "ORDER BY SCORE(content_tokens, @query) DESC, timestamp DESC LIMIT @top_k"
        )
        return sql, params

    def build_text_search_sql(
        self,
        *,
        app_name: str,
        user_id: str,
        query: str,
        scope_filter: Literal["all", "user", "app"] = "all",
        top_k: int = 20,
    ) -> tuple[str, dict[str, Any]]:
        """Build a case-insensitive ``LIKE`` text match query ordered by timestamp."""
        store = cast("Any", self)
        table = validate_spanner_identifier(store._memory_table, "memory_table")
        where, pairs = self._build_memory_scope_where(app_name, user_id, scope_filter)
        params = dict(pairs)
        stripped = query.strip()
        params["pattern"] = f"%{escape_like_pattern(stripped.lower())}%" if stripped else "%"
        params["top_k"] = int(top_k)
        sql = (
            "SELECT id, session_id, app_name, user_id, scope, event_id, author, timestamp, "
            "content_json, content_text, metadata_json, inserted_at, embedding "
            f"FROM {table} WHERE {where} AND LOWER(content_text) LIKE @pattern "
            "ORDER BY timestamp DESC LIMIT @top_k"
        )
        return sql, params

    def build_hybrid_rrf_search_sql(
        self,
        *,
        app_name: str,
        user_id: str,
        query: str,
        scope_filter: Literal["all", "user", "app"] = "all",
        top_k: int = 10,
        rrf_k: int = 60,
    ) -> tuple[str, dict[str, Any]]:
        """Build a Spanner SQL CTE Reciprocal Rank Fusion query combining vector and text rankings."""
        store = cast("Any", self)
        table = validate_spanner_identifier(store._memory_table, "memory_table")
        dialect = config_dialect(store._config)
        where, pairs = self._build_memory_scope_where(app_name, user_id, scope_filter)
        params = dict(pairs)
        candidate_limit = max(int(top_k) * 2, 50)
        distance_expr = self._vector_distance_expression(dialect)
        params["candidate_limit"] = candidate_limit
        params["top_k"] = int(top_k)
        params["rrf_k"] = max(1, int(rrf_k))
        if dialect == "spangres":
            if store._use_fts:
                params["query"] = query
                text_cte = (
                    "SELECT id, RANK() OVER ("
                    "ORDER BY ts_rank(to_tsvector('simple', content_text), plainto_tsquery('simple', @query)) DESC"
                    ") AS rank_txt "
                    f"FROM {table} "
                    f"WHERE {where} AND to_tsvector('simple', content_text) @@ plainto_tsquery('simple', @query) "
                    "LIMIT @candidate_limit"
                )
            else:
                stripped = query.strip()
                params["pattern"] = f"%{escape_like_pattern(stripped.lower())}%" if stripped else "%"
                text_cte = (
                    "SELECT id, RANK() OVER (ORDER BY timestamp DESC) AS rank_txt "
                    f"FROM {table} "
                    f"WHERE {where} AND LOWER(content_text) LIKE @pattern "
                    "LIMIT @candidate_limit"
                )
        else:
            params["query"] = query
            text_cte = (
                "SELECT id, RANK() OVER (ORDER BY SCORE(content_tokens, @query) DESC) AS rank_txt "
                f"FROM {table} "
                f"WHERE {where} AND SEARCH(content_tokens, @query) "
                "LIMIT @candidate_limit"
            )
        sql = (
            "WITH vector_matches AS ("
            f"SELECT id, RANK() OVER (ORDER BY {distance_expr} ASC) AS rank_vec "
            f"FROM {table} "
            f"WHERE {where} AND embedding IS NOT NULL "
            "LIMIT @candidate_limit"
            "), "
            "text_matches AS ("
            f"{text_cte}"
            ") "
            "SELECT m.id, m.session_id, m.app_name, m.user_id, m.scope, m.event_id, m.author, "
            "m.timestamp, m.content_json, m.content_text, m.metadata_json, m.inserted_at, m.embedding, "
            "(COALESCE(1.0 / (@rrf_k + v.rank_vec), 0.0) + COALESCE(1.0 / (@rrf_k + t.rank_txt), 0.0)) AS rrf_score "
            f"FROM {table} m "
            "LEFT JOIN vector_matches v ON m.id = v.id "
            "LEFT JOIN text_matches t ON m.id = t.id "
            "WHERE v.id IS NOT NULL OR t.id IS NOT NULL "
            "ORDER BY rrf_score DESC, m.timestamp DESC "
            "LIMIT @top_k"
        )
        return sql, params

    def build_graph_search_sql(
        self,
        *,
        app_name: str,
        user_id: str,
        graph_name: str | None = None,
        top_k: int = 20,
    ) -> tuple[str, dict[str, Any]]:
        """Build a Spanner Graph ``GRAPH ... MATCH`` traversal query."""
        resolved = validate_spanner_identifier(graph_name or self._resolved_graph_name(), "graph_name")
        sql = (
            f"GRAPH {resolved} MATCH (m:Memory) "
            "WHERE m.app_name = @app_name AND m.user_id = @user_id "
            "RETURN m.id AS id, m.session_id AS session_id, m.app_name AS app_name, "
            "m.user_id AS user_id, m.scope AS scope, m.event_id AS event_id, m.author AS author, "
            "m.timestamp AS timestamp, m.content_json AS content_json, m.content_text AS content_text, "
            "m.metadata_json AS metadata_json, m.inserted_at AS inserted_at, m.embedding AS embedding "
            "ORDER BY m.timestamp DESC LIMIT @top_k"
        )
        return sql, {"app_name": app_name, "user_id": user_id, "top_k": int(top_k)}

    def _quote_table(self, name: str) -> str:
        return validate_spanner_identifier(name)

    def _encode_memory_timestamp(self, dt: datetime) -> str:
        return parse_utc_timestamp(dt).isoformat()

    def _init_common(self, config: Any) -> None:
        store = cast("Any", self)
        adk = adk_settings(config)
        if "use_fts" in adk and "memory_use_fts" not in adk:
            store._use_fts = bool(adk["use_fts"])
        (
            store._shard_count,
            store._memory_table_options,
            store._memory_ttl_days,
            store._vector_distance_type,
            store._vector_index_enabled,
            store._scann_tree_depth,
            store._enable_hybrid_search,
            store._enable_memory_graph,
            store._memory_graph_name,
        ) = self._extract_memory_store_options(config, store._memory_table)
        store._json_serializer, store._json_deserializer = resolve_spanner_json_codecs(config)

    def _resolved_graph_name(self) -> str:
        store = cast("Any", self)
        return str(
            getattr(
                store,
                "_memory_graph_name",
                f"{validate_spanner_identifier(store._memory_table, 'memory_table').replace('.', '_')}_graph",
            )
        )

    def _vector_distance_expression(self, dialect: Literal["googlesql", "spangres"]) -> str:
        store = cast("Any", self)
        if dialect == "spangres":
            return "spanner.cosine_distance(embedding, @query_embedding)"
        distance_type = getattr(store, "_vector_distance_type", "COSINE")
        if distance_type == "COSINE":
            return (
                "APPROX_COSINE_DISTANCE(embedding, @query_embedding, options => JSON '{\"num_leaves_to_search\": 10}')"
            )
        distance_fn = _SPANNER_DISTANCE_FUNCTIONS.get(distance_type, "APPROX_COSINE_DISTANCE")
        return f"{distance_fn}(embedding, @query_embedding)"

    def _build_memory_table_ddl(self) -> list[str]:
        store = cast("Any", self)
        return self._memory_ddl_statements(
            store._config,
            store._memory_table,
            store._owner_id_column_ddl,
            vector_dimensions=int(getattr(store, "_vector_dimensions", 768)),
            scann_num_leaves=int(getattr(store, "_scann_num_leaves", 100)),
            scann_tree_depth=int(getattr(store, "_scann_tree_depth", 2)),
            vector_distance_type=str(getattr(store, "_vector_distance_type", "COSINE")),
            use_fts=bool(getattr(store, "_use_fts", False)),
            graph_name=self._resolved_graph_name(),
            table_options=getattr(store, "_memory_table_options", None),
            ttl_days=getattr(store, "_memory_ttl_days", None),
        )

    def _is_table_missing(self, exc: Exception) -> bool:
        return is_spanner_table_missing(exc)

    def _decode_memory_row(self, row: Any) -> StoredMemory:
        mapping = row if isinstance(row, Mapping) else dict(row)
        return self._row_to_stored_memory(mapping, deserializer=self._json_deserializer)

    @staticmethod
    def _inserted_row_count(res: Any) -> int:
        affected = getattr(res, "rows_affected", None)
        return int(affected) if isinstance(affected, int) and affected > 0 else 1

    def _build_search_sql_and_params(
        self,
        query: str,
        app_name: str,
        user_id: str,
        limit: int | None,
        scope_filter: Literal["all", "user", "app"],
        embedding: Sequence[float] | None,
    ) -> tuple[str, dict[str, Any]] | None:
        store = cast("Any", self)
        if not store._enabled:
            return None
        has_query = bool(query and query.strip())
        if not has_query and embedding is None:
            return None
        top_k = limit if limit is not None else store._max_results
        if top_k <= 0:
            return None
        if embedding is not None and store._use_fts and has_query and store._enable_hybrid_search:
            sql, params = self.build_hybrid_rrf_search_sql(
                app_name=app_name,
                user_id=user_id,
                query=query,
                scope_filter=scope_filter,
                top_k=top_k,
            )
            params["query_embedding"] = [float(x) for x in embedding]
            return sql, params
        if embedding is not None:
            sql, params = self.build_vector_search_sql(
                app_name=app_name,
                user_id=user_id,
                scope_filter=scope_filter,
                top_k=top_k,
            )
            params["query_embedding"] = [float(x) for x in embedding]
            return sql, params
        if store._use_fts and has_query:
            return self.build_fts_search_sql(
                app_name=app_name,
                user_id=user_id,
                query=query,
                scope_filter=scope_filter,
                top_k=top_k,
            )
        return self.build_text_search_sql(
            app_name=app_name,
            user_id=user_id,
            query=query,
            scope_filter=scope_filter,
            top_k=top_k,
        )

    def _build_hybrid_rrf_sql_and_params(
        self,
        *,
        app_name: str,
        user_id: str,
        query: str,
        embedding: Sequence[float] | None,
        scope_filter: Literal["all", "user", "app"],
        top_k: int,
        rrf_k: int,
    ) -> tuple[str, dict[str, Any]] | None:
        store = cast("Any", self)
        if not store._enabled or top_k <= 0:
            return None
        has_query = bool(query and query.strip())
        if not has_query and embedding is None:
            return None
        if embedding is not None and has_query:
            sql, params = self.build_hybrid_rrf_search_sql(
                app_name=app_name,
                user_id=user_id,
                query=query,
                scope_filter=scope_filter,
                top_k=top_k,
                rrf_k=rrf_k,
            )
            params["query_embedding"] = [float(x) for x in embedding]
            return sql, params
        if embedding is not None:
            sql, params = self.build_vector_search_sql(
                app_name=app_name,
                user_id=user_id,
                scope_filter=scope_filter,
                top_k=top_k,
            )
            params["query_embedding"] = [float(x) for x in embedding]
            return sql, params
        if store._use_fts:
            return self.build_fts_search_sql(
                app_name=app_name,
                user_id=user_id,
                query=query,
                scope_filter=scope_filter,
                top_k=top_k,
            )
        return self.build_text_search_sql(
            app_name=app_name,
            user_id=user_id,
            query=query,
            scope_filter=scope_filter,
            top_k=top_k,
        )

    def _build_insert_entry_sql_and_params(
        self,
        entry: StoredMemory,
        owner_id: object | None,
    ) -> tuple[str, dict[str, Any]]:
        store = cast("Any", self)
        table = validate_spanner_identifier(store._memory_table, "memory_table")
        dialect = config_dialect(store._config)
        owner_col = (
            validate_spanner_identifier(store._owner_id_column_name, "owner_id_column")
            if store._owner_id_column_name
            else None
        )
        sql = self._memory_insert_sql(table, dialect, owner_col)
        emb_raw = entry.get("embedding")
        params: dict[str, Any] = {
            "id": entry["id"],
            "session_id": entry["session_id"],
            "app_name": entry["app_name"],
            "user_id": entry["user_id"],
            "scope": entry.get("scope", "user"),
            "event_id": entry["event_id"],
            "author": entry.get("author"),
            "timestamp": parse_utc_timestamp(entry["timestamp"]).isoformat(),
            "content_json": encode_json_text(entry.get("content_json", {}), serializer=store._json_serializer),
            "content_text": entry.get("content_text", ""),
            "metadata_json": (
                encode_json_text(entry["metadata_json"], serializer=store._json_serializer)
                if entry.get("metadata_json") is not None
                else None
            ),
            "inserted_at": parse_utc_timestamp(entry["inserted_at"]).isoformat(),
            "embedding": [float(x) for x in emb_raw] if emb_raw is not None else None,
        }
        if owner_col:
            params["owner_id"] = owner_id
        return sql, params

    @staticmethod
    def _row_to_stored_memory(
        row: Mapping[str, Any],
        *,
        deserializer: Callable[[str], Any] = decode_json,
    ) -> StoredMemory:
        emb_raw = row.get("embedding")
        embedding: list[float] | None
        if isinstance(emb_raw, str):
            parsed_emb = deserializer(emb_raw)
            embedding = [float(x) for x in parsed_emb] if isinstance(parsed_emb, Sequence) else None
        elif isinstance(emb_raw, Sequence) and not isinstance(emb_raw, (bytes, bytearray, memoryview)):
            embedding = [float(x) for x in emb_raw]
        else:
            embedding = None
        return cast(
            "StoredMemory",
            {
                "id": str(row.get("id") or ""),
                "session_id": str(row.get("session_id") or ""),
                "app_name": str(row.get("app_name") or ""),
                "user_id": str(row.get("user_id") or ""),
                "scope": str(row.get("scope") or "user"),
                "event_id": str(row.get("event_id") or ""),
                "author": row.get("author"),
                "timestamp": parse_utc_timestamp(row.get("timestamp")),
                "content_json": decode_json_dict(row.get("content_json"), deserializer=deserializer),
                "content_text": str(row.get("content_text") or ""),
                "metadata_json": (
                    decode_json_dict(row.get("metadata_json"), deserializer=deserializer)
                    if row.get("metadata_json") is not None
                    else None
                ),
                "inserted_at": parse_utc_timestamp(row.get("inserted_at")),
                "embedding": embedding,
            },
        )

    @staticmethod
    def _memory_ddl_statements(
        config: Any,
        memory_table: str,
        owner_id_ddl: str | None,
        *,
        vector_dimensions: int,
        scann_num_leaves: int,
        scann_tree_depth: int,
        vector_distance_type: str,
        use_fts: bool,
        graph_name: str | None,
        table_options: str | None,
        ttl_days: int | None,
    ) -> list[str]:
        table = validate_spanner_identifier(memory_table, "memory_table")
        dialect = config_dialect(config)
        validated_options = _SpannerADKMemoryMixin._validate_ddl_option(dialect, "memory_table_options", table_options)
        owner_col = f"{owner_id_ddl}, " if owner_id_ddl else ""
        dims = max(1, int(vector_dimensions))
        leaves = max(1, int(scann_num_leaves))
        ttl_clause = row_deletion_suffix(dialect, ttl_days, "inserted_at")
        options_clause = f" OPTIONS ({validated_options})" if validated_options else ""
        if dialect == "spangres":
            return [
                f"CREATE TABLE IF NOT EXISTS {table} ("
                "id VARCHAR(128) NOT NULL, "
                "session_id VARCHAR(128) NOT NULL, "
                "app_name VARCHAR(128) NOT NULL, "
                "user_id VARCHAR(128) NOT NULL, "
                f"{owner_col}"
                "scope VARCHAR(32) NOT NULL DEFAULT 'user', "
                "event_id VARCHAR(128) NOT NULL, "
                "author VARCHAR(128), "
                "timestamp TIMESTAMPTZ NOT NULL, "
                "content_json JSONB NOT NULL, "
                "content_text TEXT NOT NULL, "
                "metadata_json JSONB, "
                "inserted_at TIMESTAMPTZ NOT NULL, "
                "embedding REAL[], "
                "PRIMARY KEY (id)"
                f"){ttl_clause}"
            ]
        base_name = table.replace(".", "_")
        statements = [
            f"CREATE TABLE IF NOT EXISTS {table} ("
            "id STRING(128) NOT NULL, "
            "session_id STRING(128) NOT NULL, "
            "app_name STRING(128) NOT NULL, "
            "user_id STRING(128) NOT NULL, "
            f"{owner_col}"
            "scope STRING(32) NOT NULL DEFAULT 'user', "
            "event_id STRING(128) NOT NULL, "
            "author STRING(128), "
            "timestamp TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true), "
            "content_json JSON NOT NULL, "
            "content_text STRING(MAX) NOT NULL, "
            "content_tokens TOKENLIST AS (TOKENIZE_FULLTEXT(content_text)) HIDDEN, "
            "metadata_json JSON, "
            "inserted_at TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true), "
            f"embedding ARRAY<FLOAT32>(vector_length=>{dims})"
            f") PRIMARY KEY (id){options_clause}{ttl_clause}",
            f"CREATE VECTOR INDEX IF NOT EXISTS {base_name}_vec_idx ON {table}(embedding) "
            "WHERE embedding IS NOT NULL "
            f"OPTIONS (distance_type = '{vector_distance_type}', tree_depth = {scann_tree_depth}, num_leaves = {leaves})",
        ]
        if use_fts:
            statements.append(f"CREATE SEARCH INDEX IF NOT EXISTS {base_name}_fts_idx ON {table}(content_tokens)")
        if graph_name:
            safe_graph = validate_spanner_identifier(graph_name, "graph_name")
            statements.append(
                f"CREATE OR REPLACE PROPERTY GRAPH {safe_graph} NODE TABLES ({table} KEY (id) LABEL Memory)"
            )
        return statements

    @staticmethod
    def _memory_insert_sql(
        table: str,
        dialect: Literal["googlesql", "spangres"],
        owner_col: str | None,
    ) -> str:
        content_expr = json_expr("content_json", dialect)
        meta_expr = json_expr("metadata_json", dialect)
        cols = (
            "id, session_id, app_name, user_id"
            + (f", {owner_col}" if owner_col else "")
            + ", scope, event_id, author, timestamp, content_json, content_text, metadata_json, inserted_at, embedding"
        )
        vals = (
            "@id, @session_id, @app_name, @user_id"
            + (", @owner_id" if owner_col else "")
            + f", @scope, @event_id, @author, @timestamp, {content_expr}, @content_text, {meta_expr}, @inserted_at, @embedding"
        )
        if dialect == "spangres":
            return f"INSERT INTO {table} ({cols}) VALUES ({vals}) ON CONFLICT (id) DO NOTHING"
        return (
            f"MERGE INTO {table} AS target "
            "USING (SELECT @id AS id) AS source ON target.id = source.id "
            f"WHEN NOT MATCHED THEN INSERT ({cols}) VALUES ({vals})"
        )

    @staticmethod
    def _validate_ddl_option(
        dialect: Literal["googlesql", "spangres"],
        key: str,
        value: Any,
    ) -> str | None:
        if value is None:
            return None
        if not isinstance(value, str):
            msg = f"Spanner ADK extension config '{key}' must be a string"
            raise ImproperConfigurationError(msg)
        if not value.strip():
            return None
        if dialect == "spangres":
            msg = f"Spanner ADK extension config '{key}' uses GoogleSQL OPTIONS and is not supported under spangres"
            raise ImproperConfigurationError(msg)
        return value

    @staticmethod
    def _extract_memory_store_options(
        config: Any,
        memory_table: str,
    ) -> tuple[int, str | None, int | None, str, bool, int, bool, bool, str]:
        adk = adk_settings(config)
        dialect = config_dialect(config)
        memory_table_options = _SpannerADKMemoryMixin._validate_ddl_option(
            dialect, "memory_table_options", adk.get("memory_table_options")
        )
        raw_shard = adk.get("shard_count")
        shard_count = int(raw_shard) if isinstance(raw_shard, int) and raw_shard > 0 else 0
        raw_distance = str(adk.get("vector_distance_type") or "COSINE").upper()
        if raw_distance not in _SPANNER_DISTANCE_FUNCTIONS:
            msg = f"Unsupported Spanner vector_distance_type: {raw_distance!r}"
            raise ValueError(msg)
        raw_depth = adk.get("scann_tree_depth", 2)
        scann_tree_depth = int(raw_depth) if isinstance(raw_depth, int) and not isinstance(raw_depth, bool) else 2
        if scann_tree_depth not in {2, 3}:
            msg = f"scann_tree_depth must be 2 or 3, got {scann_tree_depth!r}"
            raise ValueError(msg)
        raw_graph = adk.get("memory_graph_name")
        base_name = validate_spanner_identifier(memory_table, "memory_table").replace(".", "_")
        graph_name = str(raw_graph) if raw_graph else f"{base_name}_graph"
        validate_spanner_identifier(graph_name, "memory_graph_name")
        return (
            shard_count,
            memory_table_options,
            retention_ttl_days(adk, "memory_ttl_seconds"),
            raw_distance,
            bool(adk.get("vector_index_enabled", False)),
            scann_tree_depth,
            bool(adk.get("enable_hybrid_search", True)),
            bool(adk.get("enable_memory_graph", False)),
            graph_name,
        )


class SpannerSyncADKMemoryStore(_SpannerADKMemoryMixin, AdapterSyncADKMemoryStore):
    """Cloud Spanner synchronous ADK memory store with ScaNN, FTS, SQL RRF, and Property Graph support."""

    __slots__ = (
        "_enable_hybrid_search",
        "_enable_memory_graph",
        "_memory_graph_name",
        "_memory_table_options",
        "_memory_ttl_days",
        "_scann_tree_depth",
        "_shard_count",
        "_vector_distance_type",
        "_vector_index_enabled",
    )

    def __init__(self, config: "SpannerSyncConfig", *, read_config: "SpannerSyncConfig | None" = None) -> None:
        """Initialize the synchronous Cloud Spanner ADK memory store."""
        super().__init__(config, read_config=read_config)

    def create_tables(self) -> None:
        """Create the Spanner memory table, ScaNN vector index, search index, and property graph."""
        if not self._enabled:
            return
        with self._config.provide_session(transaction=False) as driver:
            for stmt in self._build_memory_table_ddl():
                driver.execute(stmt)

    def insert_memory_entries(self, entries: list[StoredMemory], owner_id: object | None = None) -> int:
        """Insert memory records inside a ``ReadWrite`` transaction with deduplication on ``id``."""
        if not self._enabled or not entries:
            return 0
        inserted = 0
        with self._config.provide_session(transaction=True) as driver:
            for entry in entries:
                sql, params = self._build_insert_entry_sql_and_params(entry, owner_id)
                res = driver.execute(sql, params)
                inserted += self._inserted_row_count(res)
        return inserted

    @returns_when_table_missing(list)
    def hybrid_rrf_search(
        self,
        *,
        app_name: str,
        user_id: str,
        query: str = "",
        embedding: Sequence[float] | None = None,
        scope_filter: Literal["all", "user", "app"] = "all",
        top_k: int = 10,
        rrf_k: int = 60,
    ) -> list[StoredMemory]:
        """Combine vector and full-text rankings directly in Spanner SQL via CTE Reciprocal Rank Fusion."""
        built = self._build_hybrid_rrf_sql_and_params(
            app_name=app_name,
            user_id=user_id,
            query=query,
            embedding=embedding,
            scope_filter=scope_filter,
            top_k=top_k,
            rrf_k=rrf_k,
        )
        if built is None:
            return []
        sql, params = built
        with self._provide_replica_session(primary=False, transaction=False, read_only=True) as driver:
            rows = driver.select(sql, params)
        return [self._decode_memory_row(row) for row in rows]


class SpannerAsyncADKMemoryStore(_SpannerADKMemoryMixin, AdapterAsyncADKMemoryStore):
    """Cloud Spanner asynchronous ADK memory store with ScaNN, FTS, SQL RRF, and Property Graph support."""

    __slots__ = (
        "_enable_hybrid_search",
        "_enable_memory_graph",
        "_memory_graph_name",
        "_memory_table_options",
        "_memory_ttl_days",
        "_scann_tree_depth",
        "_shard_count",
        "_vector_distance_type",
        "_vector_index_enabled",
    )

    def __init__(self, config: "SpannerAsyncConfig", *, read_config: "SpannerAsyncConfig | None" = None) -> None:
        """Initialize the asynchronous Cloud Spanner ADK memory store."""
        super().__init__(config, read_config=read_config)

    async def create_tables(self) -> None:
        """Create the Spanner memory table, ScaNN vector index, search index, and property graph."""
        if not self._enabled:
            return
        async with self._config.provide_session(transaction=False) as driver:
            for stmt in self._build_memory_table_ddl():
                await driver.execute(stmt)

    async def insert_memory_entries(self, entries: list[StoredMemory], owner_id: object | None = None) -> int:
        """Insert memory records asynchronously inside a ``ReadWrite`` transaction."""
        if not self._enabled or not entries:
            return 0
        inserted = 0
        async with self._config.provide_session(transaction=True) as driver:
            for entry in entries:
                sql, params = self._build_insert_entry_sql_and_params(entry, owner_id)
                res = await driver.execute(sql, params)
                inserted += self._inserted_row_count(res)
        return inserted

    @returns_when_table_missing_async(list)
    async def hybrid_rrf_search(
        self,
        *,
        app_name: str,
        user_id: str,
        query: str = "",
        embedding: Sequence[float] | None = None,
        scope_filter: Literal["all", "user", "app"] = "all",
        top_k: int = 10,
        rrf_k: int = 60,
    ) -> list[StoredMemory]:
        """Combine vector and full-text rankings asynchronously in Spanner SQL via CTE Reciprocal Rank Fusion."""
        built = self._build_hybrid_rrf_sql_and_params(
            app_name=app_name,
            user_id=user_id,
            query=query,
            embedding=embedding,
            scope_filter=scope_filter,
            top_k=top_k,
            rrf_k=rrf_k,
        )
        if built is None:
            return []
        sql, params = built
        async with self._provide_replica_session(primary=False, transaction=False, read_only=True) as driver:
            rows = await driver.select(sql, params)
        return [self._decode_memory_row(row) for row in rows]


_SPANNER_DISTANCE_FUNCTIONS: Final[dict[str, str]] = {
    "COSINE": "APPROX_COSINE_DISTANCE",
    "EUCLIDEAN": "EUCLIDEAN_DISTANCE",
    "DOT_PRODUCT": "DOT_PRODUCT",
}
