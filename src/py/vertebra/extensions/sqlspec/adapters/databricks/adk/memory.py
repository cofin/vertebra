"""Databricks SQL Delta Lake ADK memory stores with cosine similarity reranking."""

from collections.abc import Sequence
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, ClassVar, Literal, cast

from vertebra.extensions.sqlspec.adapters.databricks.adk._common import (
    DATABRICKS_ADK_DIALECT,
    DATABRICKS_ADK_EXTENSION_OPTIONS,
    cosine_similarity,
    drop_if_exists_sql,
    encode_json_text,
    resolve_databricks_json_codecs,
)
from vertebra.extensions.sqlspec.adapters.databricks.core import (
    databricks_ensure_utc,
    databricks_json_dict,
    databricks_row_value,
    is_databricks_table_missing,
    qualify_databricks_table,
    quote_databricks_identifier,
)
from vertebra.extensions.sqlspec.adk import (
    AdapterAsyncADKMemoryStore,
    AdapterSyncADKMemoryStore,
    StoredMemory,
    adk_bind_args,
    escape_like_pattern,
    item_embedding,
    returns_when_table_missing,
    returns_when_table_missing_async,
)
from vertebra.extensions.sqlspec.adk.memory import _ADKMemoryStoreCore
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json

if TYPE_CHECKING:
    from vertebra.extensions.sqlspec.adapters.databricks.config import DatabricksAsyncConfig, DatabricksSyncConfig
else:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")

__all__ = (
    "DatabricksAsyncADKMemoryStore",
    "DatabricksSyncADKMemoryStore",
)


class _DatabricksADKMemorySQLMixin(_ADKMemoryStoreCore):
    """Shared Delta Lake DDL, query builders, and cosine reranking for Databricks ADK memory stores."""

    if not TYPE_CHECKING:
        __slots__ = ()

    _adk_dialect = DATABRICKS_ADK_DIALECT
    adapter_name: ClassVar[str | None] = "vertebra_databricks"
    extension_config_options: ClassVar[frozenset[str]] = DATABRICKS_ADK_EXTENSION_OPTIONS
    _max_table_name_parts: ClassVar[int] = 3
    _commit_after_write: ClassVar[bool] = False
    _unpack_params: ClassVar[bool] = True

    if TYPE_CHECKING:
        _max_results: int
        _owner_id_column_ddl: str | None
        _owner_id_column_name: str | None

    def _init_common(self, config: Any) -> None:
        self._json_serializer, self._json_deserializer = resolve_databricks_json_codecs(config)

    def _quote_table(self, name: str) -> str:
        return qualify_databricks_table(self._config, name)

    def _render_drop_table_sql(self, table_name: str) -> str:
        return drop_if_exists_sql(table_name, config=self._config)

    def _is_table_missing(self, exc: Exception) -> bool:
        return is_databricks_table_missing(exc)

    def _encode_memory_timestamp(self, dt: datetime) -> datetime:
        return databricks_ensure_utc(dt)

    def _build_memory_table_ddl(self) -> list[str]:
        table_ref = self._quote_table(self._memory_table)
        owner_col = f"{self._owner_id_column_ddl}, " if self._owner_id_column_ddl else ""
        ddl = (
            f"CREATE TABLE IF NOT EXISTS {table_ref} ("
            "id STRING NOT NULL, "
            "session_id STRING NOT NULL, "
            "app_name STRING NOT NULL, "
            "user_id STRING NOT NULL, "
            f"{owner_col}"
            "scope STRING NOT NULL, "
            "event_id STRING NOT NULL, "
            "author STRING, "
            "timestamp TIMESTAMP NOT NULL, "
            "content_json STRING NOT NULL, "
            "content_text STRING NOT NULL, "
            "metadata_json STRING, "
            "inserted_at TIMESTAMP NOT NULL, "
            "embedding STRING"
            ")"
        )
        return [ddl]

    def _build_insert_sql_and_params(
        self, entry: StoredMemory, owner_id: object | None, /
    ) -> tuple[str, tuple[Any, ...]]:
        table_ref = self._quote_table(self._memory_table)
        ts = databricks_ensure_utc(entry["timestamp"])
        ins_ts = databricks_ensure_utc(entry["inserted_at"])
        meta = entry.get("metadata_json")
        emb_raw = entry.get("embedding")
        emb_json = (
            encode_json_text([float(x) for x in emb_raw], serializer=self._json_serializer)
            if emb_raw is not None
            else None
        )
        content_json = encode_json_text(entry.get("content_json", {}), serializer=self._json_serializer)
        metadata_json = encode_json_text(meta, serializer=self._json_serializer) if meta is not None else None
        if self._owner_id_column_name:
            owner_col = quote_databricks_identifier(self._owner_id_column_name)
            sql = (
                f"MERGE INTO {table_ref} t "
                "USING (SELECT ? AS id) s ON t.id = s.id "
                "WHEN NOT MATCHED THEN INSERT "
                f"(id, session_id, app_name, user_id, {owner_col}, scope, event_id, author, "
                "timestamp, content_json, content_text, metadata_json, inserted_at, embedding) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
            )
            params: tuple[Any, ...] = (
                entry["id"],
                entry["id"],
                entry["session_id"],
                entry["app_name"],
                entry["user_id"],
                owner_id,
                entry.get("scope", "user"),
                entry["event_id"],
                entry.get("author"),
                ts,
                content_json,
                entry.get("content_text", ""),
                metadata_json,
                ins_ts,
                emb_json,
            )
            return sql, params
        sql = (
            f"MERGE INTO {table_ref} t "
            "USING (SELECT ? AS id) s ON t.id = s.id "
            "WHEN NOT MATCHED THEN INSERT "
            "(id, session_id, app_name, user_id, scope, event_id, author, "
            "timestamp, content_json, content_text, metadata_json, inserted_at, embedding) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
        )
        params = (
            entry["id"],
            entry["id"],
            entry["session_id"],
            entry["app_name"],
            entry["user_id"],
            entry.get("scope", "user"),
            entry["event_id"],
            entry.get("author"),
            ts,
            content_json,
            entry.get("content_text", ""),
            metadata_json,
            ins_ts,
            emb_json,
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
        fetch_limit = effective_limit if embedding is None else max(effective_limit * 5, 50)
        table_ref = self._quote_table(self._memory_table)
        where, pairs = self._build_memory_scope_where(app_name, user_id, scope_filter)
        params: list[Any] = [val for _, val in pairs]
        if has_query:
            escaped = escape_like_pattern(query.strip().lower())
            where = f"{where} AND LOWER(content_text) LIKE ? ESCAPE '\\'"
            params.append(f"%{escaped}%")
        else:
            where = f"{where} AND embedding IS NOT NULL"
        params.append(fetch_limit)
        sql = (
            "SELECT id, session_id, app_name, user_id, scope, event_id, author, timestamp, "
            "content_json, content_text, metadata_json, inserted_at, embedding "
            f"FROM {table_ref} WHERE {where} ORDER BY timestamp DESC LIMIT ?"
        )
        return sql, tuple(params)

    def _decode_memory_row(self, row: Any) -> StoredMemory:
        raw_embedding = databricks_row_value(row, "embedding", 12)
        embedding: list[float] | None = None
        if raw_embedding is not None:
            if isinstance(raw_embedding, str):
                loader = self._json_deserializer if callable(self._json_deserializer) else decode_json
                parsed = loader(raw_embedding)
                if isinstance(parsed, Sequence) and not isinstance(parsed, (str, bytes, bytearray)):
                    embedding = [float(x) for x in parsed]
            elif isinstance(raw_embedding, Sequence) and not isinstance(raw_embedding, (bytes, bytearray)):
                embedding = [float(x) for x in raw_embedding]
        raw_meta = databricks_row_value(row, "metadata_json", 10)
        raw_author = databricks_row_value(row, "author", 6)
        raw_ts = databricks_row_value(row, "timestamp", 7)
        raw_ins = databricks_row_value(row, "inserted_at", 11)
        return cast(
            "StoredMemory",
            {
                "id": str(databricks_row_value(row, "id", 0) or ""),
                "session_id": str(databricks_row_value(row, "session_id", 1) or ""),
                "app_name": str(databricks_row_value(row, "app_name", 2) or ""),
                "user_id": str(databricks_row_value(row, "user_id", 3) or ""),
                "scope": cast("Literal['user', 'app']", str(databricks_row_value(row, "scope", 4) or "user")),
                "event_id": str(databricks_row_value(row, "event_id", 5) or ""),
                "author": str(raw_author) if raw_author is not None else None,
                "timestamp": databricks_ensure_utc(raw_ts) if raw_ts is not None else datetime.now(UTC),
                "content_json": databricks_json_dict(
                    databricks_row_value(row, "content_json", 8), deserializer=self._json_deserializer
                ),
                "content_text": str(databricks_row_value(row, "content_text", 9) or ""),
                "metadata_json": databricks_json_dict(raw_meta, deserializer=self._json_deserializer)
                if raw_meta is not None
                else None,
                "inserted_at": databricks_ensure_utc(raw_ins) if raw_ins is not None else datetime.now(UTC),
                "embedding": embedding,
            },
        )

    def _rank_memory_rows(
        self,
        rows: Sequence[Any],
        embedding: Sequence[float] | None,
        limit: int | None,
    ) -> list[StoredMemory]:
        effective_limit = limit if limit is not None else self._max_results
        records = [self._decode_memory_row(row) for row in rows]
        if embedding is not None and records:
            query_vec = [float(x) for x in embedding]
            records.sort(
                key=lambda item: (
                    cosine_similarity(query_vec, vec) if (vec := item_embedding(item)) is not None else -1.0
                ),
                reverse=True,
            )
        return records[:effective_limit]

    @staticmethod
    def _inserted_row_count(res: Any) -> int:
        affected = getattr(res, "rows_affected", None)
        if isinstance(affected, int) and not isinstance(affected, bool) and affected >= 0:
            return affected
        return 1


class DatabricksSyncADKMemoryStore(_DatabricksADKMemorySQLMixin, AdapterSyncADKMemoryStore):
    """Synchronous Databricks Delta Lake ADK memory store."""

    __slots__ = ()

    def __init__(self, config: "DatabricksSyncConfig", *, read_config: "DatabricksSyncConfig | None" = None) -> None:
        """Initialize the synchronous Databricks ADK memory store."""
        super().__init__(config, read_config=read_config)

    def insert_memory_entries(self, entries: list[StoredMemory], owner_id: object | None = None) -> int:
        """Insert memory entries using Delta Lake ``MERGE INTO`` deduplication on ``id``."""
        self._ensure_enabled()
        if not entries:
            return 0
        inserted = 0
        with self._config.provide_session() as driver:
            for entry in entries:
                sql, params = self._build_insert_sql_and_params(entry, owner_id)
                res = driver.execute(sql, *adk_bind_args(params, unpack=self._unpack_params))
                inserted += self._inserted_row_count(res)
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
        """Search memory entries with case-insensitive ``LIKE`` filtering and optional cosine reranking."""
        built = self._build_search_sql_and_params(query, app_name, user_id, limit, scope_filter, embedding)
        if built is None:
            return []
        sql, params = built
        with self._provide_replica_session(primary=False) as driver:
            rows = list(driver.select(sql, *adk_bind_args(params, unpack=self._unpack_params)))
        return self._rank_memory_rows(rows, embedding, limit)


class DatabricksAsyncADKMemoryStore(_DatabricksADKMemorySQLMixin, AdapterAsyncADKMemoryStore):
    """Asynchronous Databricks Delta Lake ADK memory store."""

    __slots__ = ()

    def __init__(self, config: "DatabricksAsyncConfig", *, read_config: "DatabricksAsyncConfig | None" = None) -> None:
        """Initialize the asynchronous Databricks ADK memory store."""
        super().__init__(config, read_config=read_config)

    async def insert_memory_entries(self, entries: list[StoredMemory], owner_id: object | None = None) -> int:
        """Insert memory entries asynchronously using Delta Lake ``MERGE INTO`` deduplication on ``id``."""
        self._ensure_enabled()
        if not entries:
            return 0
        inserted = 0
        async with self._config.provide_session() as driver:
            for entry in entries:
                sql, params = self._build_insert_sql_and_params(entry, owner_id)
                res = await driver.execute(sql, *adk_bind_args(params, unpack=self._unpack_params))
                inserted += self._inserted_row_count(res)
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
        """Search memory entries asynchronously with ``LIKE`` filtering and optional cosine reranking."""
        built = self._build_search_sql_and_params(query, app_name, user_id, limit, scope_filter, embedding)
        if built is None:
            return []
        sql, params = built
        async with self._provide_replica_session(primary=False) as driver:
            rows = list(await driver.select(sql, *adk_bind_args(params, unpack=self._unpack_params)))
        return self._rank_memory_rows(rows, embedding, limit)
