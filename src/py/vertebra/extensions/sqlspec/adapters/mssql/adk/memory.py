"""SQL Server (MSSQL) ADK memory stores."""

from typing import TYPE_CHECKING, Any, ClassVar, Literal, cast

from vertebra.extensions.sqlspec.adapters.mssql.adk._common import (
    JSON_FALLBACK_TYPE,
    MSSQL_ADK_DIALECT,
    MSSQL_ADK_EXTENSION_OPTIONS,
    detect_json_type_async,
    detect_json_type_sync,
    drop_if_exists_sql,
    existing_index_names_async,
    existing_index_names_sync,
    missing_index_ddls,
    resolve_json_init,
    resolve_mssql_json_codecs,
    resolve_vector_config,
)
from vertebra.extensions.sqlspec.adapters.mssql.core import (
    build_mssql_scope_where,
    escape_mssql_like,
    escape_sql_literal,
    is_mssql_table_missing,
    mssql_constraint_ref,
    mssql_ensure_utc,
    mssql_json_dict,
    mssql_row_value,
    mssql_table_ref,
    mssql_vector_distance_sql,
    mssql_vector_literal,
    quote_bracket_identifier,
    split_schema_and_table,
)
from vertebra.extensions.sqlspec.adk import (
    AdapterAsyncADKMemoryStore,
    AdapterSyncADKMemoryStore,
    StoredMemory,
    adk_settings,
    returns_when_table_missing,
    returns_when_table_missing_async,
)
from vertebra.extensions.sqlspec.adk.memory import _ADKMemoryStoreCore
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json

if TYPE_CHECKING:
    from collections.abc import Sequence

    from vertebra.extensions.sqlspec.adapters.mssql.config import MSSQLAsyncConfig, MSSQLSyncConfig
else:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")

__all__ = (
    "MSSQLAsyncADKMemoryStore",
    "MSSQLSyncADKMemoryStore",
)


class _MSSQLADKMemorySQLMixin(_ADKMemoryStoreCore):
    """Shared T-SQL DDL and query builders for synchronous and asynchronous ADK memory stores."""

    if not TYPE_CHECKING:
        __slots__ = ()

    _adk_dialect = MSSQL_ADK_DIALECT
    adapter_name: ClassVar[str | None] = "vertebra_mssql"
    extension_config_options: ClassVar[frozenset[str]] = MSSQL_ADK_EXTENSION_OPTIONS
    _max_table_name_parts: ClassVar[int] = 2

    _use_fts: bool
    _max_results: int
    _owner_id_column_ddl: str | None
    _owner_id_column_name: str | None
    _native_json: bool | None
    _json_column_type: str | None
    _vector_distance_type: str

    def _quote_table(self, name: str) -> str:
        return mssql_table_ref(name)

    def _render_drop_table_sql(self, table_name: str) -> str:
        return drop_if_exists_sql(table_name)

    def _memory_cutoff(self, days: int) -> tuple[str, int]:
        return "DATEADD(day, -?, SYSDATETIMEOFFSET())", int(days)

    def _init_common(self, config: Any) -> None:
        self._json_serializer, self._json_deserializer = resolve_mssql_json_codecs(config)
        self._native_json, self._json_column_type = resolve_json_init(config)
        vector_dimensions, self._vector_distance_type = resolve_vector_config(config)
        cast("Any", self)._vector_dimensions = vector_dimensions
        adk_cfg = adk_settings(config)
        if "memory_use_fts" not in adk_cfg and "use_fts" in adk_cfg:
            self._use_fts = bool(adk_cfg["use_fts"])

    def _configured_vector_dimensions(self) -> int | None:
        return cast("int | None", getattr(self, "_vector_dimensions", None))

    def _build_memory_table_ddl(self) -> str:
        json_col_type = self._json_column_type or JSON_FALLBACK_TYPE
        vector_dimensions = self._configured_vector_dimensions()
        embedding_line = (
            f",\n        embedding VECTOR({vector_dimensions}) NULL" if vector_dimensions is not None else ""
        )
        owner_line = f",\n        {self._owner_id_column_ddl}" if self._owner_id_column_ddl else ""
        schema_name, table_name = split_schema_and_table(self._memory_table)
        return (
            "IF NOT EXISTS ("
            f"SELECT 1 FROM sys.tables WHERE name = N'{escape_sql_literal(table_name)}' "
            f"AND schema_id = SCHEMA_ID(N'{escape_sql_literal(schema_name)}')"
            ")\nBEGIN\n"
            f"    CREATE TABLE {mssql_table_ref(self._memory_table)} (\n"
            "        id NVARCHAR(128) NOT NULL,\n"
            "        session_id NVARCHAR(128) NOT NULL,\n"
            "        app_name NVARCHAR(128) NOT NULL,\n"
            "        user_id NVARCHAR(128) NOT NULL,\n"
            f"        scope NVARCHAR(16) NOT NULL CONSTRAINT {mssql_constraint_ref('df', self._memory_table, 'scope')} DEFAULT N'user',\n"
            "        event_id NVARCHAR(128) NOT NULL,\n"
            "        author NVARCHAR(256) NULL,\n"
            "        timestamp DATETIMEOFFSET(6) NOT NULL,\n"
            f"        content_json {json_col_type} NOT NULL,\n"
            "        content_text NVARCHAR(MAX) NOT NULL,\n"
            f"        metadata_json {json_col_type} NULL,\n"
            f"        inserted_at DATETIMEOFFSET(6) NOT NULL CONSTRAINT {mssql_constraint_ref('df', self._memory_table, 'inserted_at')} DEFAULT SYSDATETIMEOFFSET(){embedding_line}{owner_line},\n"
            f"        CONSTRAINT {mssql_constraint_ref('pk', self._memory_table, 'id')} PRIMARY KEY (id),\n"
            f"        CONSTRAINT {mssql_constraint_ref('uq', self._memory_table, 'event_id')} UNIQUE (app_name, user_id, event_id)\n"
            "    );\n"
            "END;"
        )

    def _memory_index_specs(self) -> list[tuple[str, str, str]]:
        _, table_name = split_schema_and_table(self._memory_table)
        return [
            (f"idx_{table_name}_app_scope_user_time", self._memory_table, "app_name, scope, user_id, timestamp DESC"),
            (f"idx_{table_name}_scope", self._memory_table, "app_name, scope"),
            (f"idx_{table_name}_session", self._memory_table, "session_id"),
            (f"idx_{table_name}_timestamp", self._memory_table, "timestamp DESC"),
        ]

    def _serialize_vector_embedding(self, embedding: "Sequence[float]") -> str:
        vector_dimensions = self._configured_vector_dimensions()
        if vector_dimensions is None:
            msg = f"Vector embeddings are not configured for {type(self).__name__}"
            raise ImproperConfigurationError(msg)
        if isinstance(embedding, (str, bytes, bytearray)):
            msg = "MSSQL vector embedding must be a non-empty sequence of finite numbers"
            raise ImproperConfigurationError(msg)
        if len(embedding) != vector_dimensions:
            msg = f"Vector embedding dimension mismatch: expected {vector_dimensions}, got {len(embedding)}"
            raise ImproperConfigurationError(msg)
        return mssql_vector_literal(embedding)

    def _build_memory_insert_statement(
        self,
        entries: list[StoredMemory],
        owner_id: object | None,
    ) -> tuple[str, list[tuple[Any, ...]]]:
        vector_dimensions = self._configured_vector_dimensions()
        has_vector = vector_dimensions is not None
        embedding_col = ", embedding" if has_vector else ""
        embedding_param = f", CAST(? AS VECTOR({vector_dimensions}))" if has_vector else ""
        owner_col = f", {quote_bracket_identifier(self._owner_id_column_name)}" if self._owner_id_column_name else ""
        owner_param = ", ?" if self._owner_id_column_name else ""
        table_ref = mssql_table_ref(self._memory_table)
        sql = (
            f"INSERT INTO {table_ref} "
            f"(id, session_id, app_name, user_id, scope, event_id, author, timestamp, content_json, content_text, metadata_json{embedding_col}{owner_col}) "
            f"SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?{embedding_param}{owner_param} "
            f"WHERE NOT EXISTS (SELECT 1 FROM {table_ref} WITH (UPDLOCK, HOLDLOCK) "
            "WHERE app_name = ? AND user_id = ? AND event_id = ?)"
        )
        batch: list[tuple[Any, ...]] = []
        for entry in entries:
            meta = entry.get("metadata_json")
            row_params: tuple[Any, ...] = (
                entry["id"],
                entry["session_id"],
                entry["app_name"],
                entry["user_id"],
                entry.get("scope", "user"),
                entry["event_id"],
                entry.get("author"),
                mssql_ensure_utc(entry["timestamp"]),
                self._json_serializer(entry["content_json"]),
                entry["content_text"],
                self._json_serializer(meta) if meta is not None else None,
            )
            if has_vector:
                raw_embedding = entry.get("embedding")
                row_params = (
                    *row_params,
                    self._serialize_vector_embedding(raw_embedding) if raw_embedding is not None else None,
                )
            if self._owner_id_column_name:
                row_params = (*row_params, owner_id)
            batch.append((*row_params, entry["app_name"], entry["user_id"], entry["event_id"]))
        return sql, batch

    def _build_memory_search_query(
        self,
        query: str,
        app_name: str,
        user_id: str,
        limit_value: int,
        scope_filter: Literal["all", "user", "app"],
    ) -> tuple[str, tuple[Any, ...]]:
        where_scope, scope_params = build_mssql_scope_where(app_name, user_id, scope_filter)
        escaped = escape_mssql_like(query)
        sql = (
            "SELECT TOP (?) id, session_id, app_name, user_id, scope, event_id, author, timestamp, "
            "content_json, content_text, metadata_json, inserted_at "
            f"FROM {mssql_table_ref(self._memory_table)} "
            f"WHERE {where_scope} AND content_text LIKE ? ESCAPE N'\\' ORDER BY timestamp DESC"
        )
        return sql, (limit_value, *scope_params, f"%{escaped}%")

    def _build_memory_vector_search_query(
        self,
        app_name: str,
        user_id: str,
        limit_value: int,
        scope_filter: Literal["all", "user", "app"],
        vec_literal: str,
    ) -> tuple[str, tuple[Any, ...]]:
        where_scope, scope_params = build_mssql_scope_where(app_name, user_id, scope_filter)
        distance_expr = mssql_vector_distance_sql(
            "embedding",
            "?",
            metric=cast("Literal['cosine', 'euclidean', 'dot']", self._vector_distance_type),
            dimensions=self._configured_vector_dimensions(),
        )
        sql = (
            "SELECT TOP (?) id, session_id, app_name, user_id, scope, event_id, author, timestamp, "
            "content_json, content_text, metadata_json, inserted_at "
            f"FROM {mssql_table_ref(self._memory_table)} "
            f"WHERE {where_scope} AND embedding IS NOT NULL "
            f"ORDER BY {distance_expr} ASC, timestamp DESC"
        )
        return sql, (limit_value, *scope_params, vec_literal)

    def _prepare_memory_insert(
        self,
        entries: list[StoredMemory],
        owner_id: object | None,
    ) -> tuple[str, list[tuple[Any, ...]]] | None:
        if not self._enabled:
            msg = "Memory store is disabled"
            raise RuntimeError(msg)
        if not entries:
            return None
        return self._build_memory_insert_statement(entries, owner_id)

    def _prepare_memory_search(
        self,
        query: str,
        app_name: str,
        user_id: str,
        limit: int | None,
        scope_filter: Literal["all", "user", "app"],
        embedding: "Sequence[float] | None",
    ) -> tuple[str, tuple[Any, ...], int] | None:
        if not self._enabled:
            msg = "Memory store is disabled"
            raise RuntimeError(msg)
        if embedding is not None:
            vec_literal = self._serialize_vector_embedding(embedding)
            limit_value = limit if limit is not None else self._max_results
            if limit_value <= 0:
                return None
            sql, params = self._build_memory_vector_search_query(
                app_name, user_id, limit_value, scope_filter, vec_literal
            )
            return sql, params, limit_value
        if not query or not query.strip():
            return None
        limit_value = limit if limit is not None else self._max_results
        if limit_value <= 0:
            return None
        sql, params = self._build_memory_search_query(query, app_name, user_id, limit_value, scope_filter)
        return sql, params, limit_value

    def _decode_memory_rows(self, rows: "Sequence[Any]", limit_value: int) -> list[StoredMemory]:
        return [self._row_to_memory(row, deserializer=self._json_deserializer) for row in rows[:limit_value]]

    def _is_table_missing(self, exc: Exception) -> bool:
        return is_mssql_table_missing(exc)

    @staticmethod
    def _row_to_memory(row: Any, *, deserializer: Any = decode_json) -> StoredMemory:
        metadata_raw = mssql_row_value(row, "metadata_json", 10)
        author_raw = mssql_row_value(row, "author", 6)
        return cast(
            "StoredMemory",
            {
                "id": str(mssql_row_value(row, "id", 0)),
                "session_id": str(mssql_row_value(row, "session_id", 1)),
                "app_name": str(mssql_row_value(row, "app_name", 2)),
                "user_id": str(mssql_row_value(row, "user_id", 3)),
                "scope": cast("Literal['user', 'app']", str(mssql_row_value(row, "scope", 4) or "user")),
                "event_id": str(mssql_row_value(row, "event_id", 5)),
                "author": str(author_raw) if author_raw is not None else None,
                "timestamp": mssql_ensure_utc(mssql_row_value(row, "timestamp", 7)),
                "content_json": mssql_json_dict(mssql_row_value(row, "content_json", 8), deserializer=deserializer),
                "content_text": str(mssql_row_value(row, "content_text", 9)),
                "metadata_json": mssql_json_dict(metadata_raw, deserializer=deserializer)
                if metadata_raw is not None
                else None,
                "inserted_at": mssql_ensure_utc(mssql_row_value(row, "inserted_at", 11)),
                "embedding": None,
            },
        )


class MSSQLSyncADKMemoryStore(_MSSQLADKMemorySQLMixin, AdapterSyncADKMemoryStore):
    """Synchronous SQL Server ADK memory store with ``UPDLOCK, HOLDLOCK`` deduplication and ``LIKE`` search."""

    __slots__ = ("_json_column_type", "_native_json", "_vector_dimensions", "_vector_distance_type")

    def __init__(self, config: "MSSQLSyncConfig", *, read_config: "MSSQLSyncConfig | None" = None) -> None:
        """Initialize the synchronous SQL Server ADK memory store."""
        super().__init__(config, read_config=read_config)

    def prepare_schema_sync(self, driver: Any) -> None:
        """Resolve the SQL Server JSON column type for enabled memory stores on the supplied driver."""
        if self._enabled and self._json_column_type is None:
            self._json_column_type = detect_json_type_sync(driver, self._native_json)

    def reconcile_companion_objects_sync(self, driver: Any) -> None:
        """Create missing ADK memory companion indexes without committing when enabled."""
        if not self._enabled:
            return
        index_specs = self._memory_index_specs()
        existing = existing_index_names_sync(driver, index_specs)
        for ddl in missing_index_ddls(index_specs, existing):
            driver.execute(ddl)

    def create_tables(self) -> None:
        """Create idempotent T-SQL memory table and missing indexes."""
        if not self._enabled:
            return
        if not self.create_schema_enabled:
            self.reconcile_schema()
            return
        with self._config.provide_session() as driver:
            self.prepare_schema_sync(driver)
            driver.execute_script(self._build_memory_table_ddl())
            self.reconcile_companion_objects_sync(driver)
            driver.commit()
        self.reconcile_schema(assume_existing=True)

    def insert_memory_entries(self, entries: list[StoredMemory], owner_id: object | None = None) -> int:
        """Bulk-insert memory entries with ``UPDLOCK, HOLDLOCK`` deduplication."""
        prepared = self._prepare_memory_insert(entries, owner_id)
        if prepared is None:
            return 0
        sql, batch = prepared
        with self._config.provide_session() as driver:
            res = driver.execute_many(sql, batch)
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
        embedding: "Sequence[float] | None" = None,
    ) -> list[StoredMemory]:
        """Search memory entries matching ``query``."""
        prepared = self._prepare_memory_search(query, app_name, user_id, limit, scope_filter, embedding)
        if prepared is None:
            return []
        sql, params, limit_value = prepared
        with self._provide_replica_session(primary=False) as driver:
            rows = driver.select(sql, *params)
        return self._decode_memory_rows(rows, limit_value)


class MSSQLAsyncADKMemoryStore(_MSSQLADKMemorySQLMixin, AdapterAsyncADKMemoryStore):
    """Asynchronous SQL Server ADK memory store."""

    __slots__ = ("_json_column_type", "_native_json", "_vector_dimensions", "_vector_distance_type")

    def __init__(self, config: "MSSQLAsyncConfig", *, read_config: "MSSQLAsyncConfig | None" = None) -> None:
        """Initialize the asynchronous SQL Server ADK memory store."""
        super().__init__(config, read_config=read_config)

    async def prepare_schema_async(self, driver: Any) -> None:
        """Resolve the SQL Server JSON column type asynchronously for enabled memory stores."""
        if self._enabled and self._json_column_type is None:
            self._json_column_type = await detect_json_type_async(driver, self._native_json)

    async def reconcile_companion_objects_async(self, driver: Any) -> None:
        """Create missing ADK memory companion indexes asynchronously without committing when enabled."""
        if not self._enabled:
            return
        index_specs = self._memory_index_specs()
        existing = await existing_index_names_async(driver, index_specs)
        for ddl in missing_index_ddls(index_specs, existing):
            await driver.execute(ddl)

    async def create_tables(self) -> None:
        """Create idempotent T-SQL memory table and missing indexes asynchronously."""
        if not self._enabled:
            return
        if not self.create_schema_enabled:
            await self.reconcile_schema()
            return
        async with self._config.provide_session() as driver:
            await self.prepare_schema_async(driver)
            await driver.execute_script(self._build_memory_table_ddl())
            await self.reconcile_companion_objects_async(driver)
            await driver.commit()
        await self.reconcile_schema(assume_existing=True)

    async def insert_memory_entries(self, entries: list[StoredMemory], owner_id: object | None = None) -> int:
        """Bulk-insert memory entries asynchronously with ``UPDLOCK, HOLDLOCK`` deduplication."""
        prepared = self._prepare_memory_insert(entries, owner_id)
        if prepared is None:
            return 0
        sql, batch = prepared
        async with self._config.provide_session() as driver:
            res = await driver.execute_many(sql, batch)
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
        embedding: "Sequence[float] | None" = None,
    ) -> list[StoredMemory]:
        """Search memory entries asynchronously."""
        prepared = self._prepare_memory_search(query, app_name, user_id, limit, scope_filter, embedding)
        if prepared is None:
            return []
        sql, params, limit_value = prepared
        async with self._provide_replica_session(primary=False) as driver:
            rows = await driver.select(sql, *params)
        return self._decode_memory_rows(rows, limit_value)
