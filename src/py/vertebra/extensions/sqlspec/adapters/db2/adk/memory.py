"""IBM Db2 LUW ADK memory stores with ``LIKE ... ESCAPE`` search and cosine reranking."""

import math
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, ClassVar, Literal, cast

from vertebra.extensions.sqlspec.adapters.db2.adk._common import (
    DB2_ADK_DIALECT,
    DB2_ADK_EXTENSION_OPTIONS,
    JSON_COLUMN_TYPE,
    create_table_if_not_exists_sql,
    db2_naive_utc,
    drop_if_exists_sql,
    existing_index_names_async,
    existing_index_names_sync,
    missing_index_ddls,
    resolve_db2_json_codecs,
)
from vertebra.extensions.sqlspec.adapters.db2.core import (
    db2_ensure_utc,
    db2_json_dict,
    db2_row_value,
    db2_table_ref,
    is_db2_table_missing,
    quote_db2_identifier,
    split_db2_table_name,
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
    from vertebra.extensions.sqlspec.adapters.db2.config import DB2AsyncConfig, DB2SyncConfig
else:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")

__all__ = (
    "DB2AsyncADKMemoryStore",
    "DB2SyncADKMemoryStore",
)


def _cosine_similarity(left: Sequence[float], right: Sequence[float]) -> float:
    """Return cosine similarity between two equal-length numeric vectors."""
    if not left or len(left) != len(right):
        return -1.0
    dot = math.fsum(float(a) * float(b) for a, b in zip(left, right, strict=True))
    norm_l = math.sqrt(math.fsum(float(a) * float(a) for a in left))
    norm_r = math.sqrt(math.fsum(float(b) * float(b) for b in right))
    if norm_l == 0.0 or norm_r == 0.0:
        return -1.0
    return dot / (norm_l * norm_r)


def _decode_embedding(raw: Any, *, deserializer: Any = decode_json) -> list[float] | None:
    """Decode a stored JSON embedding vector from a Db2 ``CLOB`` value."""
    if raw is None:
        return None
    if isinstance(raw, Sequence) and not isinstance(raw, str | bytes | bytearray):
        return [float(v) for v in raw]
    if isinstance(raw, bytearray):
        raw = bytes(raw)
    if isinstance(raw, memoryview):
        raw = raw.tobytes()
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8")
    if isinstance(raw, str):
        stripped = raw.strip()
        if not stripped:
            return None
        parsed = deserializer(stripped)
        if isinstance(parsed, Sequence) and not isinstance(parsed, str | bytes | bytearray):
            return [float(v) for v in parsed]
    return None


class _DB2ADKMemorySQLMixin(_ADKMemoryStoreCore):
    """Shared IBM Db2 DDL and query builders for synchronous and asynchronous ADK memory stores."""

    if not TYPE_CHECKING:
        __slots__ = ()

    _adk_dialect = DB2_ADK_DIALECT
    adapter_name: ClassVar[str | None] = "vertebra_db2"
    extension_config_options: ClassVar[frozenset[str]] = DB2_ADK_EXTENSION_OPTIONS
    _max_table_name_parts: ClassVar[int] = 2

    _max_results: int
    _owner_id_column_ddl: str | None
    _owner_id_column_name: str | None

    def _quote_table(self, name: str) -> str:
        return db2_table_ref(name)

    def _render_drop_table_sql(self, table_name: str) -> str:
        return drop_if_exists_sql(table_name)

    def _encode_memory_timestamp(self, dt: "datetime") -> "datetime":
        return db2_naive_utc(dt)

    def _init_common(self, config: Any) -> None:
        self._json_serializer, self._json_deserializer = resolve_db2_json_codecs(config)

    def _build_memory_table_ddl(self) -> str:
        owner_line = f", {self._owner_id_column_ddl}" if self._owner_id_column_ddl else ""
        ddl = (
            f"CREATE TABLE {db2_table_ref(self._memory_table)} ("
            "id VARCHAR(128) NOT NULL PRIMARY KEY, "
            "session_id VARCHAR(128) NOT NULL, "
            "app_name VARCHAR(128) NOT NULL, "
            "user_id VARCHAR(128) NOT NULL, "
            "scope VARCHAR(16) NOT NULL DEFAULT 'user', "
            "event_id VARCHAR(128) NOT NULL, "
            "author VARCHAR(256), "
            "timestamp TIMESTAMP NOT NULL, "
            f"content_json {JSON_COLUMN_TYPE} NOT NULL, "
            f"content_text {JSON_COLUMN_TYPE} NOT NULL, "
            f"metadata_json {JSON_COLUMN_TYPE}, "
            "inserted_at TIMESTAMP NOT NULL DEFAULT CURRENT TIMESTAMP, "
            f"embedding {JSON_COLUMN_TYPE}{owner_line}, "
            "UNIQUE (app_name, user_id, event_id)"
            ")"
        )
        return create_table_if_not_exists_sql(ddl)

    def _memory_index_specs(self) -> list[tuple[str, str, str]]:
        _, table_name = split_db2_table_name(self._memory_table)
        return [
            (f"IDX_{table_name}_APP_USER", self._memory_table, "app_name, user_id"),
            (f"IDX_{table_name}_INSERTED", self._memory_table, "inserted_at"),
            (f"IDX_{table_name}_SESSION", self._memory_table, "session_id"),
        ]

    def _build_insert_sql_and_params(
        self,
        entry: Any,
        owner_id: object | None,
        /,
    ) -> tuple[str, tuple[Any, ...]]:
        table_ref = db2_table_ref(self._memory_table)
        meta = entry.get("metadata_json")
        raw_embedding = entry.get("embedding")
        emb_json = self._json_serializer(list(raw_embedding)) if raw_embedding is not None else None
        raw_inserted_at = entry.get("inserted_at")
        inserted_at = (
            db2_naive_utc(raw_inserted_at) if raw_inserted_at is not None else db2_naive_utc(datetime.now(UTC))
        )
        base_cols = (
            "id",
            "session_id",
            "app_name",
            "user_id",
            "scope",
            "event_id",
            "author",
            "timestamp",
            "content_json",
            "content_text",
            "metadata_json",
            "inserted_at",
            "embedding",
        )
        cast_exprs = [
            "CAST(? AS VARCHAR(128))",
            "CAST(? AS VARCHAR(128))",
            "CAST(? AS VARCHAR(128))",
            "CAST(? AS VARCHAR(128))",
            "CAST(? AS VARCHAR(16))",
            "CAST(? AS VARCHAR(128))",
            "CAST(? AS VARCHAR(256))",
            "CAST(? AS TIMESTAMP)",
            f"CAST(? AS {JSON_COLUMN_TYPE})",
            f"CAST(? AS {JSON_COLUMN_TYPE})",
            f"CAST(? AS {JSON_COLUMN_TYPE})",
            "CAST(? AS TIMESTAMP)",
            f"CAST(? AS {JSON_COLUMN_TYPE})",
        ]
        params: list[Any] = [
            entry["id"],
            entry["session_id"],
            entry["app_name"],
            entry["user_id"],
            entry.get("scope", "user"),
            entry["event_id"],
            entry.get("author"),
            db2_naive_utc(entry["timestamp"]),
            self._json_serializer(entry["content_json"]),
            entry["content_text"],
            self._json_serializer(meta) if meta is not None else None,
            inserted_at,
            emb_json,
        ]
        cols: list[str] = list(base_cols)
        if self._owner_id_column_name:
            owner_col = quote_db2_identifier(self._owner_id_column_name)
            cols.append(owner_col)
            cast_exprs.append("CAST(? AS VARCHAR(128))")
            params.append(owner_id)
        col_list = ", ".join(cols)
        src_vals = ", ".join(f"source.{col}" for col in cols)
        sql = (
            f"MERGE INTO {table_ref} AS target "
            f"USING (VALUES ({', '.join(cast_exprs)})) AS source ({col_list}) "
            "ON (target.app_name = source.app_name AND target.user_id = source.user_id "
            "AND target.event_id = source.event_id) "
            f"WHEN NOT MATCHED THEN INSERT ({col_list}) VALUES ({src_vals})"
        )
        return sql, tuple(params)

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
        limit_value = limit if limit is not None else self._max_results
        if limit_value <= 0:
            return None
        where_scope, pairs = self._build_memory_scope_where(app_name, user_id, scope_filter)
        params: list[Any] = [val for _, val in pairs]
        extra_where = ""
        if has_query:
            extra_where = " AND content_text LIKE ? ESCAPE '\\'"
            params.append(f"%{escape_like_pattern(query)}%")
        elif embedding is not None:
            extra_where = " AND embedding IS NOT NULL"
        fetch_limit = max(limit_value * 4, limit_value) if embedding is not None else limit_value
        params.append(fetch_limit)
        sql = (
            "SELECT id, session_id, app_name, user_id, scope, event_id, author, timestamp, "
            "content_json, content_text, metadata_json, inserted_at, embedding "
            f"FROM {db2_table_ref(self._memory_table)} "
            f"WHERE {where_scope}{extra_where} "
            "ORDER BY timestamp DESC OFFSET 0 ROWS FETCH NEXT ? ROWS ONLY"
        )
        return sql, tuple(params)

    def _rerank_decoded_rows(
        self,
        rows: Sequence[Any],
        embedding: Sequence[float] | None,
        limit: int | None,
    ) -> list[StoredMemory]:
        limit_value = limit if limit is not None else self._max_results
        items = [self._decode_memory_row(row) for row in rows]
        if embedding is None:
            return items[:limit_value]
        scored: list[tuple[float, int, StoredMemory]] = []
        for idx, item in enumerate(items):
            vec = item_embedding(item)
            score = _cosine_similarity(vec, embedding) if vec is not None else -1.0
            scored.append((score, -idx, item))
        scored.sort(key=lambda pair: (pair[0], pair[1]), reverse=True)
        return [item for _, _, item in scored[:limit_value]]

    def _is_table_missing(self, exc: Exception) -> bool:
        return is_db2_table_missing(exc)

    def _decode_memory_row(self, row: Any) -> StoredMemory:
        return self._row_to_memory(row, deserializer=self._json_deserializer)

    @staticmethod
    def _row_to_memory(row: Any, *, deserializer: Any = decode_json) -> StoredMemory:
        metadata_raw = db2_row_value(row, "metadata_json", 10)
        author_raw = db2_row_value(row, "author", 6)
        embedding_raw = db2_row_value(row, "embedding", 12)
        return cast(
            "StoredMemory",
            {
                "id": str(db2_row_value(row, "id", 0)),
                "session_id": str(db2_row_value(row, "session_id", 1)),
                "app_name": str(db2_row_value(row, "app_name", 2)),
                "user_id": str(db2_row_value(row, "user_id", 3)),
                "scope": cast("Literal['user', 'app']", str(db2_row_value(row, "scope", 4) or "user")),
                "event_id": str(db2_row_value(row, "event_id", 5)),
                "author": str(author_raw) if author_raw is not None else None,
                "timestamp": db2_ensure_utc(db2_row_value(row, "timestamp", 7)),
                "content_json": db2_json_dict(db2_row_value(row, "content_json", 8), deserializer=deserializer),
                "content_text": str(db2_row_value(row, "content_text", 9)),
                "metadata_json": db2_json_dict(metadata_raw, deserializer=deserializer)
                if metadata_raw is not None
                else None,
                "inserted_at": db2_ensure_utc(db2_row_value(row, "inserted_at", 11)),
                "embedding": _decode_embedding(embedding_raw, deserializer=deserializer),
            },
        )


class DB2SyncADKMemoryStore(_DB2ADKMemorySQLMixin, AdapterSyncADKMemoryStore):
    """Synchronous IBM Db2 ADK memory store."""

    __slots__ = ()

    def __init__(self, config: "DB2SyncConfig", *, read_config: "DB2SyncConfig | None" = None) -> None:
        """Initialize the synchronous IBM Db2 ADK memory store."""
        super().__init__(config, read_config=read_config)

    def reconcile_companion_objects_sync(self, driver: Any) -> None:
        """Create missing ADK memory companion indexes without committing when enabled."""
        if not self._enabled:
            return
        index_specs = self._memory_index_specs()
        existing = existing_index_names_sync(driver, index_specs)
        for ddl in missing_index_ddls(index_specs, existing):
            driver.execute(ddl)

    def create_tables(self) -> None:
        """Create idempotent IBM Db2 memory table and missing indexes."""
        if not self._enabled:
            return
        if not self.create_schema_enabled:
            self.reconcile_schema()
            return
        with self._config.provide_session() as driver:
            driver.execute_script(self._build_memory_table_ddl())
            self.reconcile_companion_objects_sync(driver)
            driver.commit()
        self.reconcile_schema(assume_existing=True)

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
        """Search memory entries matching ``query`` and optional cosine ``embedding``."""
        built = self._build_search_sql_and_params(query, app_name, user_id, limit, scope_filter, embedding)
        if built is None:
            return []
        sql, params = built
        with self._provide_replica_session(primary=False, **self._read_session_kwargs_map) as driver:
            self._prepare_driver_sync(driver)
            rows = list(driver.select(sql, *adk_bind_args(params, unpack=self._unpack_params)))
        return self._rerank_decoded_rows(rows, embedding, limit)


class DB2AsyncADKMemoryStore(_DB2ADKMemorySQLMixin, AdapterAsyncADKMemoryStore):
    """Asynchronous IBM Db2 ADK memory store."""

    __slots__ = ()

    def __init__(self, config: "DB2AsyncConfig", *, read_config: "DB2AsyncConfig | None" = None) -> None:
        """Initialize the asynchronous IBM Db2 ADK memory store."""
        super().__init__(config, read_config=read_config)

    async def reconcile_companion_objects_async(self, driver: Any) -> None:
        """Create missing ADK memory companion indexes asynchronously without committing when enabled."""
        if not self._enabled:
            return
        index_specs = self._memory_index_specs()
        existing = await existing_index_names_async(driver, index_specs)
        for ddl in missing_index_ddls(index_specs, existing):
            await driver.execute(ddl)

    async def create_tables(self) -> None:
        """Create idempotent IBM Db2 memory table and missing indexes asynchronously."""
        if not self._enabled:
            return
        if not self.create_schema_enabled:
            await self.reconcile_schema()
            return
        async with self._config.provide_session() as driver:
            await driver.execute_script(self._build_memory_table_ddl())
            await self.reconcile_companion_objects_async(driver)
            await driver.commit()
        await self.reconcile_schema(assume_existing=True)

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
        """Search memory entries asynchronously matching ``query`` and optional cosine ``embedding``."""
        built = self._build_search_sql_and_params(query, app_name, user_id, limit, scope_filter, embedding)
        if built is None:
            return []
        sql, params = built
        async with self._provide_replica_session(primary=False, **self._read_session_kwargs_map) as driver:
            await self._prepare_driver_async(driver)
            rows = list(await driver.select(sql, *adk_bind_args(params, unpack=self._unpack_params)))
        return self._rerank_decoded_rows(rows, embedding, limit)
