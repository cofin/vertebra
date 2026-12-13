"""Shared template-method ADK memory store bases for SQLSpec adapters."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, Literal

from vertebra.extensions.sqlspec._adk._exec import (
    ADKParams,
    _ADKSQLMixin,
    adk_bind_args,
    build_memory_scope_where,
    returns_when_table_missing,
    returns_when_table_missing_async,
    rows_affected,
)
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from sqlspec.extensions.adk import StoredMemory
    from sqlspec.extensions.adk.memory.store import BaseAsyncADKMemoryStore as _BaseAsyncADKMemoryStore
    from sqlspec.extensions.adk.memory.store import BaseSyncADKMemoryStore as _BaseSyncADKMemoryStore
else:
    _memory_store_mod = ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")
    _memory_types_mod = ensure_module("sqlspec.extensions.adk.memory", package="google-adk")
    _BaseAsyncADKMemoryStore = _memory_store_mod.BaseAsyncADKMemoryStore
    _BaseSyncADKMemoryStore = _memory_store_mod.BaseSyncADKMemoryStore
    StoredMemory = _memory_types_mod.StoredMemory

__all__ = (
    "AdapterAsyncADKMemoryStore",
    "AdapterSyncADKMemoryStore",
    "StoredMemory",
)


class _ADKMemoryStoreCore(_ADKSQLMixin):
    """Shared non-I/O hooks, statement plans, validation, and decoders for ADK memory stores."""

    __slots__ = ()

    if TYPE_CHECKING:
        _enabled: bool
        _memory_table: str

    def _ensure_enabled(self) -> None:
        if not self._enabled:
            msg = "Memory store is disabled"
            raise RuntimeError(msg)

    def _build_memory_table_ddl(self, *args: Any, **kwargs: Any) -> str | list[str]:
        raise NotImplementedError

    def _build_insert_sql_and_params(
        self, entry: Any, owner_id: object | None, /
    ) -> tuple[str, Sequence[Any] | Mapping[str, Any]]:
        raise NotImplementedError

    def _build_search_sql_and_params(
        self,
        query: str,
        app_name: str,
        user_id: str,
        limit: int | None,
        scope_filter: Literal["all", "user", "app"],
        embedding: Sequence[float] | None,
    ) -> tuple[str, *tuple[Any, ...]] | None:
        raise NotImplementedError

    def _drop_memory_table_sql(self) -> list[str]:
        return [self._render_drop_table_sql(self._memory_table)]

    def _memory_extra_where(self) -> tuple[str, list[tuple[str, Any]]]:
        return "", []

    def _encode_memory_timestamp(self, dt: datetime) -> Any:
        return dt

    def _memory_cutoff(self, days: int) -> tuple[str, Any]:
        cutoff = self._encode_memory_timestamp(datetime.now(UTC) - timedelta(days=int(days)))
        return self._dialect.param(1, "cutoff"), cutoff

    def _build_memory_scope_where(
        self, app_name: str, user_id: str, scope_filter: Literal["all", "user", "app"]
    ) -> tuple[str, list[tuple[str, Any]]]:
        where, pairs = build_memory_scope_where(self._dialect, app_name, user_id, scope_filter)
        extra, extra_pairs = self._memory_extra_where()
        pairs.extend(extra_pairs)
        return where + extra, pairs

    def _memory_delete(self, where: str, pairs: list[tuple[str, Any]]) -> tuple[str, ADKParams]:
        dialect = self._dialect
        extra, extra_pairs = self._memory_extra_where()
        pairs.extend(extra_pairs)
        sql = (
            f"DELETE FROM {self._quote_table(self._memory_table)} WHERE {where}{extra}{dialect.delete_returning_clause}"
        )
        return sql, dialect.bind(pairs)

    def _delete_by_session_sql_and_params(self, session_id: str, app_name: str, user_id: str) -> tuple[str, ADKParams]:
        dialect = self._dialect
        where = (
            f"session_id = {dialect.param(1, 'session_id')} AND app_name = {dialect.param(2, 'app_name')} "
            f"AND user_id = {dialect.param(3, 'user_id')}"
        )
        return self._memory_delete(where, [("session_id", session_id), ("app_name", app_name), ("user_id", user_id)])

    def _delete_older_than_sql_and_params(
        self, days: int, app_name: str | None, scope: str | None
    ) -> tuple[str, ADKParams]:
        cutoff_sql, cutoff = self._memory_cutoff(days)
        where = f"inserted_at < {cutoff_sql}"
        pairs = [("cutoff", cutoff)]
        for name, value in (("app_name", app_name), ("scope", scope)):
            if value is not None:
                pairs.append((name, value))
                where += f" AND {name} = {self._dialect.param(len(pairs), name)}"
        return self._memory_delete(where, pairs)

    def _decode_memory_row(self, row: Any) -> StoredMemory:
        raise NotImplementedError


class AdapterSyncADKMemoryStore(_ADKMemoryStoreCore, _BaseSyncADKMemoryStore[Any]):
    """Shared synchronous template-method ADK memory store."""

    __slots__ = ("_json_deserializer", "_json_serializer")

    def __init__(self, config: Any, *, read_config: Any | None = None) -> None:
        """Initialize the synchronous ADK memory store and resolve JSON codecs."""
        super().__init__(config, read_config=read_config)
        self._init_common(config)

    def create_tables(self) -> None:
        """Create the ADK memory table and indexes idempotently."""
        if not self._enabled:
            return
        if not self.create_schema_enabled:
            self.reconcile_schema()
            return
        with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            self._prepare_driver_sync(driver)
            ddl = self._memory_table_ddl()
            if isinstance(ddl, str):
                driver.execute_script(ddl)
            else:
                for stmt in ddl:
                    driver.execute(stmt)
            self._commit_sync(driver)

    def insert_memory_entries(self, entries: list[StoredMemory], owner_id: object | None = None) -> int:
        """Bulk-insert memory entries with dialect deduplication."""
        self._ensure_enabled()
        if not entries:
            return 0
        inserted = 0
        with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            self._prepare_driver_sync(driver)
            for entry in entries:
                sql, params = self._build_insert_sql_and_params(entry, owner_id)
                res = driver.execute(sql, *adk_bind_args(params, unpack=self._unpack_params))
                inserted += rows_affected(res)
            self._commit_sync(driver)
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
        """Search memory entries matching a text query and/or vector embedding."""
        built = self._build_search_sql_and_params(query, app_name, user_id, limit, scope_filter, embedding)
        if built is None:
            return []
        sql, params = built
        with self._provide_replica_session(primary=False, **self._read_session_kwargs_map) as driver:
            self._prepare_driver_sync(driver)
            rows = list(driver.select(sql, *adk_bind_args(params, unpack=self._unpack_params)))
        return [self._decode_memory_row(row) for row in rows]

    @returns_when_table_missing(0)
    def delete_entries_by_session(self, session_id: str, app_name: str, user_id: str) -> int:
        """Delete memory entries associated with ``session_id`` owned by ``app_name`` and ``user_id``."""
        self._ensure_enabled()
        sql, params = self._delete_by_session_sql_and_params(session_id, app_name, user_id)
        with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            self._prepare_driver_sync(driver)
            res = driver.execute(sql, *adk_bind_args(params, unpack=self._unpack_params))
            self._commit_sync(driver)
            return rows_affected(res)

    @returns_when_table_missing(0)
    def delete_entries_older_than(self, days: int, app_name: str | None = None, scope: str | None = None) -> int:
        """Delete memory entries older than ``days`` days."""
        self._ensure_enabled()
        sql, params = self._delete_older_than_sql_and_params(days, app_name, scope)
        with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            self._prepare_driver_sync(driver)
            res = driver.execute(sql, *adk_bind_args(params, unpack=self._unpack_params))
            self._commit_sync(driver)
            return rows_affected(res)

    def _memory_table_ddl(self) -> str | list[str]:
        """Return DDL statements creating the memory table and companion indexes."""
        return self._build_memory_table_ddl()


class AdapterAsyncADKMemoryStore(_ADKMemoryStoreCore, _BaseAsyncADKMemoryStore[Any]):
    """Shared asynchronous template-method ADK memory store."""

    __slots__ = ("_json_deserializer", "_json_serializer")

    def __init__(self, config: Any, *, read_config: Any | None = None) -> None:
        """Initialize the asynchronous ADK memory store and resolve JSON codecs."""
        super().__init__(config, read_config=read_config)
        self._init_common(config)

    async def create_tables(self) -> None:
        """Asynchronously create the ADK memory table and indexes idempotently."""
        if not self._enabled:
            return
        if not self.create_schema_enabled:
            await self.reconcile_schema()
            return
        async with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            await self._prepare_driver_async(driver)
            ddl = await self._memory_table_ddl()
            if isinstance(ddl, str):
                await driver.execute_script(ddl)
            else:
                for stmt in ddl:
                    await driver.execute(stmt)
            await self._commit_async(driver)

    async def insert_memory_entries(self, entries: list[StoredMemory], owner_id: object | None = None) -> int:
        """Asynchronously bulk-insert memory entries with dialect deduplication."""
        self._ensure_enabled()
        if not entries:
            return 0
        inserted = 0
        async with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            await self._prepare_driver_async(driver)
            for entry in entries:
                sql, params = self._build_insert_sql_and_params(entry, owner_id)
                res = await driver.execute(sql, *adk_bind_args(params, unpack=self._unpack_params))
                inserted += rows_affected(res)
            await self._commit_async(driver)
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
        """Asynchronously search memory entries matching a text query and/or vector embedding."""
        built = self._build_search_sql_and_params(query, app_name, user_id, limit, scope_filter, embedding)
        if built is None:
            return []
        sql, params = built
        async with self._provide_replica_session(primary=False, **self._read_session_kwargs_map) as driver:
            await self._prepare_driver_async(driver)
            rows = list(await driver.select(sql, *adk_bind_args(params, unpack=self._unpack_params)))
        return [self._decode_memory_row(row) for row in rows]

    @returns_when_table_missing_async(0)
    async def delete_entries_by_session(self, session_id: str, app_name: str, user_id: str) -> int:
        """Asynchronously delete memory entries associated with ``session_id``."""
        self._ensure_enabled()
        sql, params = self._delete_by_session_sql_and_params(session_id, app_name, user_id)
        async with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            await self._prepare_driver_async(driver)
            res = await driver.execute(sql, *adk_bind_args(params, unpack=self._unpack_params))
            await self._commit_async(driver)
            return rows_affected(res)

    @returns_when_table_missing_async(0)
    async def delete_entries_older_than(self, days: int, app_name: str | None = None, scope: str | None = None) -> int:
        """Asynchronously delete memory entries older than ``days`` days."""
        self._ensure_enabled()
        sql, params = self._delete_older_than_sql_and_params(days, app_name, scope)
        async with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            await self._prepare_driver_async(driver)
            res = await driver.execute(sql, *adk_bind_args(params, unpack=self._unpack_params))
            await self._commit_async(driver)
            return rows_affected(res)

    async def _memory_table_ddl(self) -> str | list[str]:
        """Return DDL statements creating the memory table and companion indexes."""
        return self._build_memory_table_ddl()
