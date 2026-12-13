"""BigQuery ADK memory stores with GoogleSQL ``VECTOR_SEARCH`` and ``SEARCH`` support."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, ClassVar, Literal, cast

from vertebra.extensions.sqlspec._adk import (
    AdapterAsyncADKMemoryStore,
    AdapterSyncADKMemoryStore,
    StoredMemory,
    adk_settings,
    decode_json_dict,
    escape_like_pattern,
)
from vertebra.extensions.sqlspec.adapters.bigquery.adk._common import (
    BIGQUERY_ADK_EXTENSION_OPTIONS,
    encode_json_text,
    partition_filter_clause,
    partition_settings,
)
from vertebra.extensions.sqlspec.adapters.bigquery.core import (
    bigquery_partition_clauses,
    is_bigquery_table_missing,
    parse_utc_timestamp,
    positive_int_or_none,
    qualify_store_table,
    quote_bigquery_identifier,
)
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json

if TYPE_CHECKING:
    from vertebra.extensions.sqlspec.adapters.bigquery.config import BigQueryAsyncConfig, BigQuerySyncConfig
else:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")

__all__ = (
    "BigQueryAsyncADKMemoryStore",
    "BigQuerySyncADKMemoryStore",
)


class _BigQueryADKMemoryMixin:
    """Shared SQL generation for BigQuery ``VECTOR_SEARCH`` and ``SEARCH`` ADK memory stores."""

    __slots__ = ()

    if TYPE_CHECKING:
        _json_deserializer: Any

    _max_table_name_parts: ClassVar[int] = 3
    adapter_name: ClassVar[str | None] = "vertebra_bigquery"
    extension_config_options: ClassVar[frozenset[str]] = BIGQUERY_ADK_EXTENSION_OPTIONS
    _commit_after_write: ClassVar[bool] = False
    _unpack_params: ClassVar[bool] = False

    def build_vector_index_sql(self, index_name: str | None = None) -> str:
        """Return a GoogleSQL ``CREATE VECTOR INDEX`` statement for the memory embedding column."""
        store = cast("Any", self)
        table_name = store._memory_table
        table_ref = qualify_store_table(store._config, table_name)
        resolved = quote_bigquery_identifier(index_name or f"{table_name.replace('.', '_')}_vec_idx")
        return (
            f"CREATE VECTOR INDEX IF NOT EXISTS {resolved} ON {table_ref}(embedding) "
            "OPTIONS(index_type = 'IVF', distance_type = 'COSINE')"
        )

    def build_search_index_sql(self, index_name: str | None = None) -> str:
        """Return a GoogleSQL ``CREATE SEARCH INDEX`` statement for full-text memory content."""
        store = cast("Any", self)
        table_name = store._memory_table
        table_ref = qualify_store_table(store._config, table_name)
        resolved = quote_bigquery_identifier(index_name or f"{table_name.replace('.', '_')}_fts_idx")
        return f"CREATE SEARCH INDEX IF NOT EXISTS {resolved} ON {table_ref}(content_text)"

    def build_vector_search_sql(
        self,
        *,
        app_name: str,
        user_id: str,
        scope_filter: str = "all",
        top_k: int = 20,
    ) -> tuple[str, dict[str, Any]]:
        """Build a GoogleSQL ``VECTOR_SEARCH`` query with ``top_k`` and scope filtering."""
        store = cast("Any", self)
        table_ref = qualify_store_table(store._config, store._memory_table)
        _, _, require_filter, _ = partition_settings(store._config)
        where, params = self._scope_sql_and_params(
            app_name, user_id, scope_filter, require_partition_filter=require_filter
        )
        params["top_k"] = top_k
        sql = (
            "SELECT base.id, base.session_id, base.app_name, base.user_id, base.scope, base.event_id, "
            "base.author, base.timestamp, base.content_json, base.content_text, base.metadata_json, "
            "base.inserted_at, base.embedding, distance "
            f"FROM VECTOR_SEARCH((SELECT * FROM {table_ref} WHERE {where}), "
            "'embedding', (SELECT @query_embedding AS embedding), top_k => @top_k, distance_type => 'COSINE') "
            "ORDER BY distance ASC LIMIT @top_k"
        )
        return sql, params

    def build_fts_search_sql(
        self,
        *,
        app_name: str,
        user_id: str,
        query: str,
        scope_filter: str = "all",
        top_k: int = 20,
    ) -> tuple[str, dict[str, Any]]:
        """Build a GoogleSQL ``SEARCH`` full-text query over ``content_text``."""
        store = cast("Any", self)
        table_ref = qualify_store_table(store._config, store._memory_table)
        _, _, require_filter, _ = partition_settings(store._config)
        where, params = self._scope_sql_and_params(
            app_name, user_id, scope_filter, require_partition_filter=require_filter
        )
        params["query"] = query
        params["top_k"] = top_k
        sql = (
            "SELECT id, session_id, app_name, user_id, scope, event_id, author, timestamp, "
            "content_json, content_text, metadata_json, inserted_at, embedding "
            f"FROM {table_ref} WHERE {where} AND SEARCH(content_text, @query) "
            "ORDER BY timestamp DESC LIMIT @top_k"
        )
        return sql, params

    def build_text_search_sql(
        self,
        *,
        app_name: str,
        user_id: str,
        query: str,
        scope_filter: str = "all",
        top_k: int = 20,
    ) -> tuple[str, dict[str, Any]]:
        """Build a GoogleSQL case-insensitive ``LIKE`` query ordered by ``timestamp DESC``."""
        store = cast("Any", self)
        table_ref = qualify_store_table(store._config, store._memory_table)
        _, _, require_filter, _ = partition_settings(store._config)
        where, params = self._scope_sql_and_params(
            app_name, user_id, scope_filter, require_partition_filter=require_filter
        )
        stripped = query.strip()
        params["pattern"] = f"%{escape_like_pattern(stripped)}%" if stripped else "%"
        params["top_k"] = top_k
        sql = (
            "SELECT id, session_id, app_name, user_id, scope, event_id, author, timestamp, "
            "content_json, content_text, metadata_json, inserted_at, embedding "
            f"FROM {table_ref} WHERE {where} AND LOWER(content_text) LIKE LOWER(@pattern) "
            "ORDER BY timestamp DESC LIMIT @top_k"
        )
        return sql, params

    def _build_memory_table_ddl(self) -> list[str]:
        store = cast("Any", self)
        return self._memory_ddl_statements(
            store._config,
            store._memory_table,
            store._owner_id_column_ddl,
            use_fts=store._use_fts,
        )

    def _drop_memory_table_sql(self) -> list[str]:
        store = cast("Any", self)
        return [f"DROP TABLE IF EXISTS {qualify_store_table(store._config, store._memory_table)}"]

    def _is_table_missing(self, exc: Exception) -> bool:
        return is_bigquery_table_missing(exc)

    def _decode_memory_row(self, row: Any) -> StoredMemory:
        return self._row_to_stored_memory(row, deserializer=self._json_deserializer)

    @staticmethod
    def _inserted_row_count(res: Any) -> int:
        affected = getattr(res, "rows_affected", None)
        return int(affected) if isinstance(affected, int) and affected > 0 else 1

    def _build_insert_memory_sql_and_params(
        self, entry: StoredMemory, owner_id: object | None
    ) -> tuple[str, dict[str, Any]]:
        store = cast("Any", self)
        table_ref = qualify_store_table(store._config, store._memory_table)
        owner_col = quote_bigquery_identifier(store._owner_id_column_name) if store._owner_id_column_name else None
        ts = parse_utc_timestamp(entry["timestamp"]).isoformat()
        ins_ts = parse_utc_timestamp(entry["inserted_at"]).isoformat()
        emb_raw = entry.get("embedding")
        emb = list(emb_raw) if emb_raw is not None else None
        params: dict[str, Any] = {
            "id": entry["id"],
            "session_id": entry["session_id"],
            "app_name": entry["app_name"],
            "user_id": entry["user_id"],
            "scope": entry.get("scope", "user"),
            "event_id": entry["event_id"],
            "author": entry.get("author"),
            "timestamp": ts,
            "content_json": encode_json_text(entry.get("content_json", {}), serializer=store._json_serializer),
            "content_text": entry.get("content_text", ""),
            "metadata_json": (
                encode_json_text(entry["metadata_json"], serializer=store._json_serializer)
                if entry.get("metadata_json") is not None
                else None
            ),
            "inserted_at": ins_ts,
            "embedding": emb,
        }
        if owner_col:
            params["owner_id"] = owner_id
            sql = (
                f"MERGE INTO {table_ref} AS target "
                "USING (SELECT @id AS id) AS source ON target.id = source.id "
                "WHEN NOT MATCHED THEN INSERT "
                f"(id, session_id, app_name, user_id, {owner_col}, scope, event_id, author, "
                "timestamp, content_json, content_text, metadata_json, inserted_at, embedding) "
                "VALUES (@id, @session_id, @app_name, @user_id, @owner_id, @scope, @event_id, @author, "
                "@timestamp, PARSE_JSON(@content_json), @content_text, "
                "PARSE_JSON(@metadata_json), @inserted_at, @embedding)"
            )
            return sql, params
        sql = (
            f"MERGE INTO {table_ref} AS target "
            "USING (SELECT @id AS id) AS source ON target.id = source.id "
            "WHEN NOT MATCHED THEN INSERT "
            "(id, session_id, app_name, user_id, scope, event_id, author, "
            "timestamp, content_json, content_text, metadata_json, inserted_at, embedding) "
            "VALUES (@id, @session_id, @app_name, @user_id, @scope, @event_id, @author, "
            "@timestamp, PARSE_JSON(@content_json), @content_text, "
            "PARSE_JSON(@metadata_json), @inserted_at, @embedding)"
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
        if embedding is not None:
            vec_sql, vec_params = self.build_vector_search_sql(
                app_name=app_name, user_id=user_id, scope_filter=scope_filter, top_k=top_k
            )
            vec_params["query_embedding"] = [float(x) for x in embedding]
            return vec_sql, vec_params
        if store._use_fts and has_query:
            return self.build_fts_search_sql(
                app_name=app_name, user_id=user_id, query=query, scope_filter=scope_filter, top_k=top_k
            )
        return self.build_text_search_sql(
            app_name=app_name, user_id=user_id, query=query, scope_filter=scope_filter, top_k=top_k
        )

    def _delete_by_session_sql_and_params(
        self, session_id: str, app_name: str, user_id: str
    ) -> tuple[str, dict[str, Any]]:
        store = cast("Any", self)
        table_ref = qualify_store_table(store._config, store._memory_table)
        _, _, require_filter, _ = partition_settings(store._config)
        part_filter = partition_filter_clause("timestamp", require_filter=require_filter)
        sql = (
            f"DELETE FROM {table_ref} "
            f"WHERE session_id = @session_id AND app_name = @app_name AND user_id = @user_id{part_filter}"
        )
        return sql, {"session_id": session_id, "app_name": app_name, "user_id": user_id}

    def _delete_older_than_sql_and_params(
        self, days: int, app_name: str | None, scope: str | None
    ) -> tuple[str, dict[str, Any]]:
        store = cast("Any", self)
        table_ref = qualify_store_table(store._config, store._memory_table)
        _, _, require_filter, _ = partition_settings(store._config)
        cutoff = (datetime.now(UTC) - timedelta(days=days)).isoformat()
        clauses = ["inserted_at < @cutoff"]
        params: dict[str, Any] = {"cutoff": cutoff}
        if app_name is not None:
            clauses.append("app_name = @app_name")
            params["app_name"] = app_name
        if scope is not None:
            clauses.append("scope = @scope")
            params["scope"] = scope
        part_filter = partition_filter_clause("timestamp", require_filter=require_filter)
        return f"DELETE FROM {table_ref} WHERE {' AND '.join(clauses)}{part_filter}", params

    @staticmethod
    def _memory_ddl_statements(config: Any, memory_table: str, owner_id_ddl: str | None, *, use_fts: bool) -> list[str]:
        with_partitioning, expiration_days, require_filter, _ = partition_settings(config)
        if expiration_days is None:
            adk = adk_settings(config)
            expiration_days = positive_int_or_none(adk.get("memory_retention_days"), "memory_retention_days")
        part_sql, opt_sql = bigquery_partition_clauses(
            "timestamp",
            enabled=with_partitioning,
            expiration_days=expiration_days,
            require_filter=require_filter,
            cluster_by=("app_name", "user_id", "session_id"),
        )
        table_ref = qualify_store_table(config, memory_table)
        owner_col = f"{owner_id_ddl}, " if owner_id_ddl else ""
        ddl = (
            f"CREATE TABLE IF NOT EXISTS {table_ref} ("
            "id STRING NOT NULL, "
            "session_id STRING NOT NULL, "
            "app_name STRING NOT NULL, "
            "user_id STRING NOT NULL, "
            f"{owner_col}"
            "scope STRING NOT NULL DEFAULT 'user', "
            "event_id STRING NOT NULL, "
            "author STRING, "
            "timestamp TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP(), "
            "content_json JSON NOT NULL, "
            "content_text STRING NOT NULL, "
            "metadata_json JSON, "
            "inserted_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP(), "
            "embedding ARRAY<FLOAT64>"
            f"){part_sql}{opt_sql}"
        )
        statements = [ddl]
        if use_fts:
            idx_name = quote_bigquery_identifier(f"{memory_table.replace('.', '_')}_fts_idx")
            statements.append(f"CREATE SEARCH INDEX IF NOT EXISTS {idx_name} ON {table_ref}(content_text)")
        return statements

    @staticmethod
    def _scope_sql_and_params(
        app_name: str,
        user_id: str,
        scope_filter: str,
        *,
        require_partition_filter: bool = False,
    ) -> tuple[str, dict[str, Any]]:
        params: dict[str, Any] = {"app_name": app_name, "user_id": user_id}
        if scope_filter == "user":
            where = "app_name = @app_name AND user_id = @user_id AND scope = 'user'"
        elif scope_filter == "app":
            where = "app_name = @app_name AND scope = 'app'"
        else:
            where = "app_name = @app_name AND (user_id = @user_id OR scope = 'app')"
        where += partition_filter_clause("timestamp", require_filter=require_partition_filter)
        return where, params

    @staticmethod
    def _row_to_stored_memory(row: dict[str, Any], *, deserializer: Any = None) -> StoredMemory:
        raw_embedding = row.get("embedding")
        embedding: list[float] | None = None
        if raw_embedding is not None:
            if isinstance(raw_embedding, str):
                loader = deserializer if callable(deserializer) else decode_json
                parsed = loader(raw_embedding)
                if isinstance(parsed, Sequence) and not isinstance(parsed, (str, bytes, bytearray)):
                    embedding = [float(x) for x in parsed]
            elif isinstance(raw_embedding, Sequence) and not isinstance(raw_embedding, (bytes, bytearray)):
                embedding = [float(x) for x in raw_embedding]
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
                "metadata_json": decode_json_dict(row.get("metadata_json"), deserializer=deserializer)
                if row.get("metadata_json") is not None
                else None,
                "inserted_at": parse_utc_timestamp(row.get("inserted_at")),
                "embedding": embedding,
            },
        )


class BigQuerySyncADKMemoryStore(_BigQueryADKMemoryMixin, AdapterSyncADKMemoryStore):
    """BigQuery synchronous ADK memory store with ``VECTOR_SEARCH`` and ``SEARCH`` support."""

    __slots__ = ()

    def __init__(self, config: BigQuerySyncConfig, *, read_config: BigQuerySyncConfig | None = None) -> None:
        """Initialize the synchronous BigQuery ADK memory store."""
        super().__init__(config, read_config=read_config)

    def insert_memory_entries(self, entries: list[StoredMemory], owner_id: object | None = None) -> int:
        """Insert memory records using ``MERGE`` deduplication on ``id``."""
        if not self._enabled or not entries:
            return 0
        inserted = 0
        with self._config.provide_session() as driver:
            for entry in entries:
                sql, params = self._build_insert_memory_sql_and_params(entry, owner_id)
                res = driver.execute(sql, params)
                inserted += self._inserted_row_count(res)
        return inserted


class BigQueryAsyncADKMemoryStore(_BigQueryADKMemoryMixin, AdapterAsyncADKMemoryStore):
    """BigQuery asynchronous ADK memory store with ``VECTOR_SEARCH`` and ``SEARCH`` support."""

    __slots__ = ()

    def __init__(self, config: BigQueryAsyncConfig, *, read_config: BigQueryAsyncConfig | None = None) -> None:
        """Initialize the asynchronous BigQuery ADK memory store."""
        super().__init__(config, read_config=read_config)

    async def insert_memory_entries(self, entries: list[StoredMemory], owner_id: object | None = None) -> int:
        """Insert memory records asynchronously using ``MERGE`` deduplication on ``id``."""
        if not self._enabled or not entries:
            return 0
        inserted = 0
        async with self._config.provide_session() as driver:
            for entry in entries:
                sql, params = self._build_insert_memory_sql_and_params(entry, owner_id)
                res = await driver.execute(sql, params)
                inserted += self._inserted_row_count(res)
        return inserted
