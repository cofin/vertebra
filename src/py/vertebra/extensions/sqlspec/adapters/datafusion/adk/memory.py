"""Apache DataFusion ADK memory stores."""

import math
from collections.abc import Callable, Sequence
from datetime import datetime
from typing import TYPE_CHECKING, Any, ClassVar, Literal, cast

from vertebra.extensions.sqlspec.adapters.datafusion.adk._common import (
    DATAFUSION_ADK_DIALECT,
    DATAFUSION_ADK_EXTENSION_OPTIONS,
    build_datafusion_schema_target,
    drop_if_exists_sql,
    resolve_datafusion_json_codecs,
)
from vertebra.extensions.sqlspec.adapters.datafusion.core import (
    datafusion_ensure_utc,
    datafusion_json_dict,
    datafusion_row_value,
    is_datafusion_table_missing,
    quote_datafusion_identifier,
)
from vertebra.extensions.sqlspec.adk import (
    AdapterAsyncADKMemoryStore,
    AdapterSyncADKMemoryStore,
    StoredMemory,
    adk_bind_args,
    ensure_utc,
    item_embedding,
    returns_when_table_missing,
    returns_when_table_missing_async,
)
from vertebra.extensions.sqlspec.adk.memory import _ADKMemoryStoreCore
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json, encode_json

if TYPE_CHECKING:
    from sqlspec.migrations.schema import SchemaTarget

    from vertebra.extensions.sqlspec.adapters.datafusion.config import DataFusionAsyncConfig, DataFusionSyncConfig
else:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")

__all__ = (
    "DataFusionAsyncADKMemoryStore",
    "DataFusionSyncADKMemoryStore",
)


def _cosine_similarity(left: Sequence[float], right: Sequence[float]) -> float:
    if len(left) != len(right) or not left:
        return -1.0
    dot = sum(float(a) * float(b) for a, b in zip(left, right, strict=True))
    norm_l = math.sqrt(sum(float(a) * float(a) for a in left))
    norm_r = math.sqrt(sum(float(b) * float(b) for b in right))
    if norm_l == 0.0 or norm_r == 0.0:
        return -1.0
    return dot / (norm_l * norm_r)


def _decode_embedding(raw: Any, deserializer: Callable[[str], Any] = decode_json) -> list[float] | None:
    if raw is None:
        return None
    if isinstance(raw, (bytes, bytearray, memoryview)):
        raw = bytes(raw).decode("utf-8")
    if isinstance(raw, str):
        if not raw.strip():
            return None
        parsed = deserializer(raw)
        if isinstance(parsed, Sequence) and not isinstance(parsed, (str, bytes, bytearray)):
            return [float(val) for val in parsed]
        return None
    if isinstance(raw, Sequence):
        return [float(val) for val in raw]
    return None


class _DataFusionADKMemorySQLMixin(_ADKMemoryStoreCore):
    """Shared Apache DataFusion DDL and `$1` SQL builders for ADK memory stores."""

    __slots__ = ()

    _adk_dialect = DATAFUSION_ADK_DIALECT
    adapter_name: ClassVar[str | None] = "vertebra_datafusion"
    extension_config_options: ClassVar[frozenset[str]] = DATAFUSION_ADK_EXTENSION_OPTIONS
    _max_table_name_parts: ClassVar[int] = 2
    _commit_after_write: ClassVar[bool] = False

    if TYPE_CHECKING:
        _max_results: int
        _owner_id_column_ddl: str | None
        _owner_id_column_name: str | None

    def _init_common(self, config: Any) -> None:
        self._json_serializer, self._json_deserializer = resolve_datafusion_json_codecs(config)

    def _quote_table(self, name: str) -> str:
        return quote_datafusion_identifier(name)

    def _render_drop_table_sql(self, table_name: str) -> str:
        return drop_if_exists_sql(table_name)

    def _encode_memory_timestamp(self, dt: datetime) -> str:
        return datafusion_ensure_utc(dt).isoformat()

    def _build_schema_targets(self) -> "list[SchemaTarget]":
        if not self._enabled:
            return []
        return [build_datafusion_schema_target(self._memory_table, self._build_memory_table_ddl())]

    def _build_memory_table_ddl(self) -> str:
        table_ref = quote_datafusion_identifier(self._memory_table)
        owner_line = f",\n    {self._owner_id_column_ddl}" if self._owner_id_column_ddl else ""
        return (
            f"CREATE TABLE IF NOT EXISTS {table_ref} (\n"
            "    id VARCHAR NOT NULL,\n"
            "    session_id VARCHAR NOT NULL,\n"
            "    app_name VARCHAR NOT NULL,\n"
            "    user_id VARCHAR NOT NULL,\n"
            "    scope VARCHAR NOT NULL DEFAULT 'user',\n"
            "    event_id VARCHAR NOT NULL,\n"
            "    author VARCHAR,\n"
            "    timestamp TIMESTAMP NOT NULL,\n"
            "    content_json VARCHAR NOT NULL,\n"
            "    content_text VARCHAR NOT NULL,\n"
            "    metadata_json VARCHAR,\n"
            "    embedding VARCHAR,\n"
            f"    inserted_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP{owner_line}\n"
            ")"
        )

    def _build_insert_sql_and_params(
        self,
        entry: Any,
        owner_id: object | None,
        /,
    ) -> tuple[str, tuple[Any, ...]]:
        table_ref = quote_datafusion_identifier(self._memory_table)
        serializer = getattr(self, "_json_serializer", None) or encode_json
        meta = entry.get("metadata_json")
        raw_embedding = item_embedding(entry)
        embedding_json = serializer([float(val) for val in raw_embedding]) if raw_embedding is not None else None
        inserted_raw = entry.get("inserted_at")
        inserted_iso = datafusion_ensure_utc(inserted_raw).isoformat() if inserted_raw is not None else None

        columns = [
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
            "embedding",
            "inserted_at",
        ]
        select_exprs = [
            "CAST($1 AS VARCHAR)",
            "CAST($2 AS VARCHAR)",
            "CAST($3 AS VARCHAR)",
            "CAST($4 AS VARCHAR)",
            "CAST($5 AS VARCHAR)",
            "CAST($6 AS VARCHAR)",
            "CAST($7 AS VARCHAR)",
            "CAST($8 AS TIMESTAMP)",
            "CAST($9 AS VARCHAR)",
            "CAST($10 AS VARCHAR)",
            "CAST($11 AS VARCHAR)",
            "CAST($12 AS VARCHAR)",
        ]
        params: list[Any] = [
            entry["id"],
            entry["session_id"],
            entry["app_name"],
            entry["user_id"],
            entry.get("scope", "user"),
            entry["event_id"],
            entry.get("author"),
            datafusion_ensure_utc(entry["timestamp"]).isoformat(),
            serializer(entry["content_json"]),
            entry["content_text"],
            serializer(meta) if meta is not None else None,
            embedding_json,
        ]
        if inserted_iso is not None:
            params.append(inserted_iso)
            select_exprs.append(f"CAST(${len(params)} AS TIMESTAMP)")
        else:
            select_exprs.append("CURRENT_TIMESTAMP")

        if self._owner_id_column_name:
            columns.append(quote_datafusion_identifier(self._owner_id_column_name))
            params.append(owner_id)
            select_exprs.append(f"${len(params)}")

        p_app = len(params) + 1
        p_user = len(params) + 2
        p_event = len(params) + 3
        params.extend((entry["app_name"], entry["user_id"], entry["event_id"]))
        sql = (
            f"INSERT INTO {table_ref} ({', '.join(columns)}) "
            f"SELECT {', '.join(select_exprs)} "
            f"WHERE NOT EXISTS (SELECT 1 FROM {table_ref} "
            f"WHERE app_name = ${p_app} AND user_id = ${p_user} AND event_id = ${p_event})"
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
        limit_value = limit if limit is not None else self._max_results
        if limit_value <= 0:
            return None

        where_scope, pairs = self._build_memory_scope_where(app_name, user_id, scope_filter)
        table_ref = quote_datafusion_identifier(self._memory_table)
        select_cols = (
            "id, session_id, app_name, user_id, scope, event_id, author, timestamp, "
            "content_json, content_text, metadata_json, embedding, inserted_at"
        )
        if embedding is not None:
            sql = (
                f"SELECT {select_cols} FROM {table_ref} "
                f"WHERE {where_scope} AND embedding IS NOT NULL "
                "ORDER BY timestamp DESC"
            )
            return sql, cast("tuple[Any, ...]", self._dialect.bind(pairs))

        cleaned_query = query.strip() if query else ""
        if not cleaned_query:
            return None
        pairs.append(("pattern", cleaned_query))
        pattern_param = self._dialect.param(len(pairs), "pattern")
        pairs.append(("limit", int(limit_value)))
        limit_param = self._dialect.param(len(pairs), "limit")
        sql = (
            f"SELECT {select_cols} FROM {table_ref} "
            f"WHERE {where_scope} AND STRPOS(LOWER(content_text), LOWER({pattern_param})) > 0 "
            f"ORDER BY timestamp DESC LIMIT {limit_param}"
        )
        return sql, cast("tuple[Any, ...]", self._dialect.bind(pairs))

    def _rerank_memory_results(
        self,
        items: list[StoredMemory],
        embedding: Sequence[float] | None,
        limit: int | None,
    ) -> list[StoredMemory]:
        limit_value = limit if limit is not None else self._max_results
        if embedding is None:
            return items[:limit_value]
        scored: list[tuple[float, int, StoredMemory]] = []
        for idx, item in enumerate(items):
            candidate = item_embedding(item)
            if candidate is None:
                continue
            scored.append((_cosine_similarity(embedding, candidate), -idx, item))
        scored.sort(key=lambda pair: (pair[0], pair[1]), reverse=True)
        return [item for _, _, item in scored[:limit_value]]

    def _is_table_missing(self, exc: Exception) -> bool:
        return is_datafusion_table_missing(exc)

    def _decode_memory_row(self, row: Any) -> StoredMemory:
        deserializer = getattr(self, "_json_deserializer", None) or decode_json
        return self._row_to_memory(row, deserializer=deserializer)

    @staticmethod
    def _row_to_memory(row: Any, *, deserializer: Callable[[str], Any] = decode_json) -> StoredMemory:
        metadata_raw = datafusion_row_value(row, "metadata_json", 10)
        embedding_raw = datafusion_row_value(row, "embedding", 11)
        author_raw = datafusion_row_value(row, "author", 6)
        return cast(
            "StoredMemory",
            {
                "id": str(datafusion_row_value(row, "id", 0)),
                "session_id": str(datafusion_row_value(row, "session_id", 1)),
                "app_name": str(datafusion_row_value(row, "app_name", 2)),
                "user_id": str(datafusion_row_value(row, "user_id", 3)),
                "scope": cast("Literal['user', 'app']", str(datafusion_row_value(row, "scope", 4) or "user")),
                "event_id": str(datafusion_row_value(row, "event_id", 5)),
                "author": str(author_raw) if author_raw is not None else None,
                "timestamp": ensure_utc(datafusion_row_value(row, "timestamp", 7)),
                "content_json": datafusion_json_dict(
                    datafusion_row_value(row, "content_json", 8),
                    deserializer=deserializer,
                ),
                "content_text": str(datafusion_row_value(row, "content_text", 9)),
                "metadata_json": (
                    datafusion_json_dict(metadata_raw, deserializer=deserializer) if metadata_raw is not None else None
                ),
                "inserted_at": ensure_utc(datafusion_row_value(row, "inserted_at", 12)),
                "embedding": _decode_embedding(embedding_raw, deserializer=deserializer),
            },
        )


class DataFusionSyncADKMemoryStore(_DataFusionADKMemorySQLMixin, AdapterSyncADKMemoryStore):
    """Synchronous Apache DataFusion ADK memory store with `STRPOS` substring search and cosine reranking."""

    __slots__ = ()

    def __init__(self, config: "DataFusionSyncConfig", *, read_config: "DataFusionSyncConfig | None" = None) -> None:
        """Initialize the synchronous DataFusion ADK memory store."""
        super().__init__(config, read_config=read_config)

    def reconcile_companion_objects_sync(self, driver: Any) -> None:
        """No-op companion reconciliation because DataFusion has no secondary indexes."""

    def drop_tables(self) -> None:
        """Drop the DataFusion ADK memory table if it exists without invoking transactions."""
        statements = self._drop_memory_table_sql()
        with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            self._prepare_driver_sync(driver)
            for statement in statements:
                driver.execute(statement)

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
        """Search memory entries matching a text query or reranked by embedding cosine similarity."""
        built = self._build_search_sql_and_params(query, app_name, user_id, limit, scope_filter, embedding)
        if built is None:
            return []
        sql, params = built
        with self._provide_replica_session(primary=False, **self._read_session_kwargs_map) as driver:
            self._prepare_driver_sync(driver)
            rows = list(driver.select(sql, *adk_bind_args(params, unpack=self._unpack_params)))
        decoded = [self._decode_memory_row(row) for row in rows]
        return self._rerank_memory_results(decoded, embedding, limit)

    def _schema_targets(self) -> "list[SchemaTarget]":
        return self._build_schema_targets()


class DataFusionAsyncADKMemoryStore(_DataFusionADKMemorySQLMixin, AdapterAsyncADKMemoryStore):
    """Asynchronous Apache DataFusion ADK memory store with `STRPOS` substring search and cosine reranking."""

    __slots__ = ()

    def __init__(self, config: "DataFusionAsyncConfig", *, read_config: "DataFusionAsyncConfig | None" = None) -> None:
        """Initialize the asynchronous DataFusion ADK memory store."""
        super().__init__(config, read_config=read_config)

    async def reconcile_companion_objects_async(self, driver: Any) -> None:
        """No-op async companion reconciliation because DataFusion has no secondary indexes."""

    async def drop_tables(self) -> None:
        """Asynchronously drop the DataFusion ADK memory table if it exists without invoking transactions."""
        statements = self._drop_memory_table_sql()
        async with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            await self._prepare_driver_async(driver)
            for statement in statements:
                await driver.execute(statement)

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
        """Asynchronously search memory entries matching a text query or reranked by cosine similarity."""
        built = self._build_search_sql_and_params(query, app_name, user_id, limit, scope_filter, embedding)
        if built is None:
            return []
        sql, params = built
        async with self._provide_replica_session(primary=False, **self._read_session_kwargs_map) as driver:
            await self._prepare_driver_async(driver)
            rows = list(await driver.select(sql, *adk_bind_args(params, unpack=self._unpack_params)))
        decoded = [self._decode_memory_row(row) for row in rows]
        return self._rerank_memory_results(decoded, embedding, limit)

    async def _schema_targets(self) -> "list[SchemaTarget]":
        return self._build_schema_targets()
