"""SAP ASE / Sybase ADK memory stores with ``LIKE`` keyword and in-Python cosine similarity search."""

import math
from typing import TYPE_CHECKING, Any, ClassVar, Literal, cast

from vertebra.extensions.sqlspec.adapters.sybase.adk._common import (
    JSON_COLUMN_TYPE,
    SYBASE_ADK_DIALECT,
    SYBASE_ADK_EXTENSION_OPTIONS,
    drop_if_exists_sql,
    existing_index_names_async,
    existing_index_names_sync,
    missing_index_ddls,
    resolve_sybase_json_codecs,
    wrap_create_table_sql,
)
from vertebra.extensions.sqlspec.adapters.sybase.core import (
    is_sybase_table_missing,
    quote_bracket_identifier,
    split_schema_and_table,
    sybase_ensure_utc,
    sybase_json_dict,
    sybase_row_value,
    sybase_table_ref,
)
from vertebra.extensions.sqlspec.adk import (
    AdapterAsyncADKMemoryStore,
    AdapterSyncADKMemoryStore,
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
    from collections.abc import Sequence
    from datetime import datetime

    from vertebra.extensions.sqlspec.adapters.sybase.config import SybaseAsyncConfig, SybaseSyncConfig
    from vertebra.extensions.sqlspec.adk import StoredMemory
else:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")

__all__ = (
    "SybaseAsyncADKMemoryStore",
    "SybaseSyncADKMemoryStore",
)

_EMBEDDING_CANDIDATE_MULTIPLIER = 10
_EMBEDDING_MIN_CANDIDATES = 100


def _cosine_similarity(left: "Sequence[float]", right: "Sequence[float]") -> float:
    """Compute cosine similarity between two equal-length float vectors."""
    if len(left) != len(right) or not left:
        return -1.0
    dot = sum(float(a) * float(b) for a, b in zip(left, right, strict=True))
    norm_left = math.sqrt(sum(float(a) * float(a) for a in left))
    norm_right = math.sqrt(sum(float(b) * float(b) for b in right))
    if norm_left == 0.0 or norm_right == 0.0:
        return -1.0
    return dot / (norm_left * norm_right)


def _decode_embedding(raw: Any, *, deserializer: Any = decode_json) -> list[float] | None:
    if raw is None:
        return None
    if isinstance(raw, (list, tuple)):
        return [float(v) for v in raw]
    if isinstance(raw, (bytes, bytearray, memoryview)):
        raw = bytes(raw).decode("utf-8")
    if isinstance(raw, str):
        stripped = raw.strip()
        if not stripped:
            return None
        parsed = deserializer(stripped)
        if isinstance(parsed, (list, tuple)):
            return [float(v) for v in parsed]
    return None


class _SybaseADKMemorySQLMixin(_ADKMemoryStoreCore):
    """Shared SAP ASE DDL and query builders for synchronous and asynchronous ADK memory stores."""

    if not TYPE_CHECKING:
        __slots__ = ()

    _adk_dialect = SYBASE_ADK_DIALECT
    adapter_name: ClassVar[str | None] = "vertebra_sybase"
    extension_config_options: ClassVar[frozenset[str]] = SYBASE_ADK_EXTENSION_OPTIONS
    _max_table_name_parts: ClassVar[int] = 2

    _max_results: int
    _owner_id_column_ddl: str | None
    _owner_id_column_name: str | None

    def _quote_table(self, name: str) -> str:
        return sybase_table_ref(name)

    def _render_drop_table_sql(self, table_name: str) -> str:
        return drop_if_exists_sql(table_name)

    def _encode_memory_timestamp(self, dt: "datetime") -> "datetime":
        return sybase_ensure_utc(dt)

    def _init_common(self, config: Any) -> None:
        self._json_serializer, self._json_deserializer = resolve_sybase_json_codecs(config)

    def _build_memory_table_ddl(self) -> str:
        owner_line = f", {self._owner_id_column_ddl}" if self._owner_id_column_ddl else ""
        create_sql = (
            f"CREATE TABLE {sybase_table_ref(self._memory_table)} ("
            "id VARCHAR(128) NOT NULL PRIMARY KEY, "
            "session_id VARCHAR(128) NOT NULL, "
            "app_name VARCHAR(128) NOT NULL, "
            "user_id VARCHAR(128) NOT NULL, "
            "scope VARCHAR(16) DEFAULT 'user' NOT NULL, "
            "event_id VARCHAR(128) NOT NULL, "
            "author VARCHAR(256) NULL, "
            "timestamp BIGDATETIME NOT NULL, "
            f"content_json {JSON_COLUMN_TYPE} NOT NULL, "
            f"content_text {JSON_COLUMN_TYPE} NOT NULL, "
            f"metadata_json {JSON_COLUMN_TYPE} NULL, "
            f"embedding {JSON_COLUMN_TYPE} NULL, "
            f"inserted_at BIGDATETIME DEFAULT GETUTCDATE() NOT NULL{owner_line}, "
            "UNIQUE (app_name, user_id, event_id)"
            ")"
        )
        return wrap_create_table_sql(self._memory_table, create_sql)

    def _memory_index_specs(self) -> list[tuple[str, str, str]]:
        _, table_name = split_schema_and_table(self._memory_table)
        return [
            (f"idx_{table_name}_app_user", self._memory_table, "app_name, user_id"),
            (f"idx_{table_name}_inserted_at", self._memory_table, "inserted_at"),
            (f"idx_{table_name}_session", self._memory_table, "session_id"),
            (f"idx_{table_name}_timestamp", self._memory_table, "timestamp DESC"),
        ]

    def _build_insert_sql_and_params(
        self,
        entry: "StoredMemory",
        owner_id: object | None,
        /,
    ) -> tuple[str, tuple[Any, ...]]:
        owner_col = f", {quote_bracket_identifier(self._owner_id_column_name)}" if self._owner_id_column_name else ""
        owner_param = ", ?" if self._owner_id_column_name else ""
        table_ref = sybase_table_ref(self._memory_table)
        sql = (
            f"INSERT INTO {table_ref} "
            f"(id, session_id, app_name, user_id, scope, event_id, author, timestamp, content_json, content_text, metadata_json, embedding{owner_col}) "
            f"SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?{owner_param} "
            f"WHERE NOT EXISTS (SELECT 1 FROM {table_ref} WHERE app_name = ? AND user_id = ? AND event_id = ?)"
        )
        meta = entry.get("metadata_json")
        raw_embedding = entry.get("embedding")
        embedding_json = self._json_serializer(list(raw_embedding)) if raw_embedding is not None else None
        row_params: tuple[Any, ...] = (
            entry["id"],
            entry["session_id"],
            entry["app_name"],
            entry["user_id"],
            entry.get("scope", "user"),
            entry["event_id"],
            entry.get("author"),
            sybase_ensure_utc(entry["timestamp"]),
            self._json_serializer(entry["content_json"]),
            entry["content_text"],
            self._json_serializer(meta) if meta is not None else None,
            embedding_json,
        )
        if self._owner_id_column_name:
            row_params = (*row_params, owner_id)
        return sql, (*row_params, entry["app_name"], entry["user_id"], entry["event_id"])

    def _build_search_sql_and_params(
        self,
        query: str,
        app_name: str,
        user_id: str,
        limit: int | None,
        scope_filter: Literal["all", "user", "app"],
        embedding: "Sequence[float] | None",
    ) -> tuple[str, tuple[Any, ...]] | None:
        self._ensure_enabled()
        limit_value = limit if limit is not None else self._max_results
        if limit_value <= 0:
            return None
        where_scope, scope_pairs = self._build_memory_scope_where(app_name, user_id, scope_filter)
        scope_params = tuple(value for _, value in scope_pairs)
        table_ref = sybase_table_ref(self._memory_table)
        cols = (
            "id, session_id, app_name, user_id, scope, event_id, author, timestamp, "
            "content_json, content_text, metadata_json, inserted_at, embedding"
        )
        has_query = bool(query and query.strip())
        if embedding is not None:
            candidate_limit = max(int(limit_value) * _EMBEDDING_CANDIDATE_MULTIPLIER, _EMBEDDING_MIN_CANDIDATES)
            where = f"{where_scope} AND embedding IS NOT NULL"
            params: tuple[Any, ...] = scope_params
            if has_query:
                escaped = escape_like_pattern(query)
                where = f"{where} AND content_text LIKE ? ESCAPE '\\'"
                params = (*scope_params, f"%{escaped}%")
            sql = f"SELECT TOP {candidate_limit} {cols} FROM {table_ref} WHERE {where} ORDER BY timestamp DESC"
            return sql, params
        if not has_query:
            return None
        escaped = escape_like_pattern(query)
        sql = (
            f"SELECT TOP {int(limit_value)} {cols} FROM {table_ref} "
            f"WHERE {where_scope} AND content_text LIKE ? ESCAPE '\\' ORDER BY timestamp DESC"
        )
        return sql, (*scope_params, f"%{escaped}%")

    def _rank_memory_rows(
        self,
        rows: "Sequence[Any]",
        *,
        limit: int | None,
        embedding: "Sequence[float] | None",
    ) -> "list[StoredMemory]":
        limit_value = limit if limit is not None else self._max_results
        decoded = [self._decode_memory_row(row) for row in rows]
        if embedding is not None:
            decoded.sort(
                key=lambda item: (
                    _cosine_similarity(embedding, vec) if (vec := item_embedding(item)) is not None else -1.0
                ),
                reverse=True,
            )
        return decoded[:limit_value]

    def _decode_memory_row(self, row: Any) -> "StoredMemory":
        return self._row_to_memory(row, deserializer=self._json_deserializer)

    def _is_table_missing(self, exc: Exception) -> bool:
        return is_sybase_table_missing(exc)

    @staticmethod
    def _row_to_memory(row: Any, *, deserializer: Any = decode_json) -> "StoredMemory":
        metadata_raw = sybase_row_value(row, "metadata_json", 10)
        author_raw = sybase_row_value(row, "author", 6)
        embedding_raw = sybase_row_value(row, "embedding", 12)
        return cast(
            "StoredMemory",
            {
                "id": str(sybase_row_value(row, "id", 0)),
                "session_id": str(sybase_row_value(row, "session_id", 1)),
                "app_name": str(sybase_row_value(row, "app_name", 2)),
                "user_id": str(sybase_row_value(row, "user_id", 3)),
                "scope": cast("Literal['user', 'app']", str(sybase_row_value(row, "scope", 4) or "user")),
                "event_id": str(sybase_row_value(row, "event_id", 5)),
                "author": str(author_raw) if author_raw is not None else None,
                "timestamp": sybase_ensure_utc(sybase_row_value(row, "timestamp", 7)),
                "content_json": sybase_json_dict(sybase_row_value(row, "content_json", 8), deserializer=deserializer),
                "content_text": str(sybase_row_value(row, "content_text", 9)),
                "metadata_json": sybase_json_dict(metadata_raw, deserializer=deserializer)
                if metadata_raw is not None
                else None,
                "inserted_at": sybase_ensure_utc(sybase_row_value(row, "inserted_at", 11)),
                "embedding": _decode_embedding(embedding_raw, deserializer=deserializer),
            },
        )


class SybaseSyncADKMemoryStore(_SybaseADKMemorySQLMixin, AdapterSyncADKMemoryStore):
    """Synchronous SAP ASE / Sybase ADK memory store with ``LIKE`` and in-Python cosine search."""

    __slots__ = ()

    def __init__(self, config: "SybaseSyncConfig", *, read_config: "SybaseSyncConfig | None" = None) -> None:
        """Initialize the synchronous SAP ASE / Sybase ADK memory store."""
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
        """Create idempotent SAP ASE memory table and missing indexes."""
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
        embedding: "Sequence[float] | None" = None,
    ) -> "list[StoredMemory]":
        """Search memory entries matching ``query`` or rank candidates by cosine similarity."""
        built = self._build_search_sql_and_params(query, app_name, user_id, limit, scope_filter, embedding)
        if built is None:
            return []
        sql, params = built
        with self._provide_replica_session(primary=False, **self._read_session_kwargs_map) as driver:
            self._prepare_driver_sync(driver)
            rows = list(driver.select(sql, *adk_bind_args(params, unpack=self._unpack_params)))
        return self._rank_memory_rows(rows, limit=limit, embedding=embedding)


class SybaseAsyncADKMemoryStore(_SybaseADKMemorySQLMixin, AdapterAsyncADKMemoryStore):
    """Asynchronous SAP ASE / Sybase ADK memory store with ``LIKE`` and in-Python cosine search."""

    __slots__ = ()

    def __init__(self, config: "SybaseAsyncConfig", *, read_config: "SybaseAsyncConfig | None" = None) -> None:
        """Initialize the asynchronous SAP ASE / Sybase ADK memory store."""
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
        """Create idempotent SAP ASE memory table and missing indexes asynchronously."""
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
        embedding: "Sequence[float] | None" = None,
    ) -> "list[StoredMemory]":
        """Search memory entries asynchronously by keyword or in-Python cosine similarity."""
        built = self._build_search_sql_and_params(query, app_name, user_id, limit, scope_filter, embedding)
        if built is None:
            return []
        sql, params = built
        async with self._provide_replica_session(primary=False, **self._read_session_kwargs_map) as driver:
            await self._prepare_driver_async(driver)
            rows = list(await driver.select(sql, *adk_bind_args(params, unpack=self._unpack_params)))
        return self._rank_memory_rows(rows, limit=limit, embedding=embedding)
