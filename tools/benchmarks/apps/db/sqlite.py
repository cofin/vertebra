"""SQLite ``WorldDriver`` implementations (Vertebra native and stdlib ``sqlite3``/``aiosqlite``)."""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import sqlite3
import threading
import weakref
from typing import Any, Final

from tools.benchmarks.apps._data_backend import (
    WORLD_ROW_COUNT,
    DataBackendConfig,
    WorldRow,
)
from tools.benchmarks.apps.db.core import (
    _LoopInitLocks,
    mapping_to_world_row,
    normalize_sqlite_target,
    tuple_to_world_row,
)
from tools.benchmarks.apps.db.seed import (
    _SQLITE_COUNT_WORLD_SQL,
    _SQLITE_CREATE_WORLD_SQL,
    _SQLITE_INSERT_WORLD_SQL,
    _seed_sqlite_connection_inline,
    world_seed_rows,
)
from vertebra.db.adapters.sqlite import (
    AsyncSQLiteDriver,
    SQLiteConfig,
    SyncSQLiteDriver,
)
from vertebra.db.driver import DatabaseError
from vertebra.utils.module_loader import import_optional

__all__ = (
    "SQLiteWorldDriver",
    "Sqlite3WorldDriver",
)

_SQLITE_SELECT_WORLD_SQL: Final[str] = "SELECT id, randomnumber FROM world WHERE id = ?"
_SQLITE_UPDATE_WORLD_SQL: Final[str] = "UPDATE world SET randomnumber = ? WHERE id = ?"


class SQLiteWorldDriver:
    """Vertebra Rust SQLite ``WorldDriver`` using ``SyncSQLiteDriver`` and lazy ``AsyncSQLiteDriver``."""

    def __init__(self, config: DataBackendConfig, *, pool_size: int) -> None:
        self.db_target = normalize_sqlite_target(config.db_dsn)
        self.is_memory = self.db_target == ":memory:" or "mode=memory" in self.db_target
        self.sqlite_config = SQLiteConfig(
            path=self.db_target,
            wal_mode=not self.is_memory,
            synchronous="NORMAL",
            busy_timeout_ms=5000,
            max_readers=max(1, pool_size),
        )
        self._sync_lock = threading.Lock()
        self._sync_driver = SyncSQLiteDriver(self.sqlite_config)
        self._seed_native_sync(self._sync_driver)
        self._async_drivers: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, AsyncSQLiteDriver] = (
            weakref.WeakKeyDictionary()
        )
        self._loop_locks = _LoopInitLocks()

    def _seed_native_sync(self, driver: SyncSQLiteDriver) -> None:
        driver.execute(_SQLITE_CREATE_WORLD_SQL)
        existing = int(driver.select_value(_SQLITE_COUNT_WORLD_SQL))
        if existing < WORLD_ROW_COUNT:
            driver.execute("BEGIN")
            try:
                for row_id, random_num in world_seed_rows():
                    driver.execute(_SQLITE_INSERT_WORLD_SQL, (row_id, random_num))
                driver.execute("COMMIT")
            except BaseException:
                with contextlib.suppress(DatabaseError, RuntimeError):
                    driver.execute("ROLLBACK")
                raise

    async def _seed_native_async(self, driver: AsyncSQLiteDriver) -> None:
        await driver.execute(_SQLITE_CREATE_WORLD_SQL)
        existing = int(await driver.select_value(_SQLITE_COUNT_WORLD_SQL))
        if existing < WORLD_ROW_COUNT:
            await driver.execute("BEGIN")
            try:
                for row_id, random_num in world_seed_rows():
                    await driver.execute(_SQLITE_INSERT_WORLD_SQL, (row_id, random_num))
                await driver.execute("COMMIT")
            except BaseException:
                with contextlib.suppress(DatabaseError, RuntimeError):
                    await driver.execute("ROLLBACK")
                raise

    async def _ensure_async_driver(self) -> AsyncSQLiteDriver:
        loop = asyncio.get_running_loop()
        existing = self._async_drivers.get(loop)
        if existing is not None:
            return existing
        async with self._loop_locks.for_loop(loop):
            existing = self._async_drivers.get(loop)
            if existing is not None:
                return existing
            driver = AsyncSQLiteDriver(self.sqlite_config)
            if self.is_memory:
                await self._seed_native_async(driver)
            self._async_drivers[loop] = driver
            return driver

    def fetch_world_sync(self, row_id: int) -> WorldRow:
        with self._sync_lock:
            rec = self._sync_driver.select_one(_SQLITE_SELECT_WORLD_SQL, (row_id,))
        return mapping_to_world_row(rec)

    def fetch_worlds_sync(self, row_ids: list[int]) -> list[WorldRow]:
        with self._sync_lock:
            return [
                mapping_to_world_row(self._sync_driver.select_one(_SQLITE_SELECT_WORLD_SQL, (row_id,)))
                for row_id in row_ids
            ]

    def update_worlds_sync(self, updates: list[tuple[int, int]]) -> list[WorldRow]:
        updated: list[WorldRow] = []
        with self._sync_lock:
            self._sync_driver.execute("BEGIN IMMEDIATE")
            try:
                for row_id, new_value in updates:
                    _ = self._sync_driver.select_one(_SQLITE_SELECT_WORLD_SQL, (row_id,))
                    self._sync_driver.execute(_SQLITE_UPDATE_WORLD_SQL, (new_value, row_id))
                    updated.append(WorldRow(id=row_id, randomNumber=new_value))
                self._sync_driver.execute("COMMIT")
            except BaseException:
                with contextlib.suppress(DatabaseError, RuntimeError):
                    self._sync_driver.execute("ROLLBACK")
                raise
        return updated

    async def fetch_world_async(self, row_id: int) -> WorldRow:
        driver = await self._ensure_async_driver()
        rec = await driver.select_one(_SQLITE_SELECT_WORLD_SQL, (row_id,))
        return mapping_to_world_row(rec)

    async def fetch_worlds_async(self, row_ids: list[int]) -> list[WorldRow]:
        driver = await self._ensure_async_driver()
        rows: list[WorldRow] = []
        for row_id in row_ids:
            rec = await driver.select_one(_SQLITE_SELECT_WORLD_SQL, (row_id,))
            rows.append(mapping_to_world_row(rec))
        return rows

    async def update_worlds_async(self, updates: list[tuple[int, int]]) -> list[WorldRow]:
        driver = await self._ensure_async_driver()
        updated: list[WorldRow] = []
        for row_id, new_value in updates:
            _ = await driver.select_one(_SQLITE_SELECT_WORLD_SQL, (row_id,))
            await driver.execute(_SQLITE_UPDATE_WORLD_SQL, (new_value, row_id))
            updated.append(WorldRow(id=row_id, randomNumber=new_value))
        return updated

    def close(self) -> None:
        with self._sync_lock:
            self._sync_driver.close()
        with self._loop_locks.guard:
            drivers = list(self._async_drivers.values())
            self._async_drivers.clear()
        for drv in drivers:
            close_fn = getattr(drv, "close", None)
            if callable(close_fn) and not inspect.iscoroutinefunction(close_fn):
                close_fn()

    async def aclose(self) -> None:
        with self._loop_locks.guard:
            drivers = list(self._async_drivers.values())
            self._async_drivers.clear()
        try:
            for drv in drivers:
                await drv.close()
        finally:
            self.close()


class Sqlite3WorldDriver:
    """Stdlib ``sqlite3`` (sync) and lazy ``aiosqlite`` (async) ``WorldDriver``."""

    def __init__(self, config: DataBackendConfig) -> None:
        self.db_target = normalize_sqlite_target(config.db_dsn)
        self.is_memory = self.db_target == ":memory:" or "mode=memory" in self.db_target
        self._sync_lock = threading.Lock()
        self._sync_conn = sqlite3.connect(
            self.db_target,
            uri=self.db_target.startswith("file:"),
            check_same_thread=False,
            timeout=5.0,
        )
        _seed_sqlite_connection_inline(self._sync_conn, is_memory=self.is_memory)
        self._async_conns: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, Any] = weakref.WeakKeyDictionary()
        self._loop_locks = _LoopInitLocks()

    async def _ensure_async_conn(self) -> Any:
        loop = asyncio.get_running_loop()
        existing = self._async_conns.get(loop)
        if existing is not None:
            return existing
        async with self._loop_locks.for_loop(loop):
            existing = self._async_conns.get(loop)
            if existing is not None:
                return existing
            aiosqlite_mod = import_optional("aiosqlite")
            if aiosqlite_mod is None:
                msg = "aiosqlite is required for async stdlib SQLite benchmarks (install bench-comparators)"
                raise RuntimeError(msg)
            conn = await aiosqlite_mod.connect(
                self.db_target,
                uri=self.db_target.startswith("file:"),
                timeout=5.0,
            )
            if not self.is_memory:
                await conn.execute("PRAGMA journal_mode = WAL")
                await conn.execute("PRAGMA synchronous = NORMAL")
                await conn.execute("PRAGMA busy_timeout = 5000")
            else:
                await conn.execute(_SQLITE_CREATE_WORLD_SQL)
                async with conn.execute(_SQLITE_COUNT_WORLD_SQL) as cur:
                    row = await cur.fetchone()
                existing_count = int(row[0]) if row is not None else 0
                if existing_count < WORLD_ROW_COUNT:
                    await conn.executemany(_SQLITE_INSERT_WORLD_SQL, world_seed_rows())
                    await conn.commit()
            self._async_conns[loop] = conn
            return conn

    def fetch_world_sync(self, row_id: int) -> WorldRow:
        with self._sync_lock:
            rec = self._sync_conn.execute(_SQLITE_SELECT_WORLD_SQL, (row_id,)).fetchone()
        return tuple_to_world_row(rec, row_id)

    def fetch_worlds_sync(self, row_ids: list[int]) -> list[WorldRow]:
        with self._sync_lock:
            return [
                tuple_to_world_row(self._sync_conn.execute(_SQLITE_SELECT_WORLD_SQL, (row_id,)).fetchone(), row_id)
                for row_id in row_ids
            ]

    def update_worlds_sync(self, updates: list[tuple[int, int]]) -> list[WorldRow]:
        updated: list[WorldRow] = []
        with self._sync_lock:
            for row_id, new_value in updates:
                _ = self._sync_conn.execute(_SQLITE_SELECT_WORLD_SQL, (row_id,)).fetchone()
                self._sync_conn.execute(_SQLITE_UPDATE_WORLD_SQL, (new_value, row_id))
                updated.append(WorldRow(id=row_id, randomNumber=new_value))
            self._sync_conn.commit()
        return updated

    async def fetch_world_async(self, row_id: int) -> WorldRow:
        conn = await self._ensure_async_conn()
        async with conn.execute(_SQLITE_SELECT_WORLD_SQL, (row_id,)) as cur:
            rec = await cur.fetchone()
        return tuple_to_world_row(rec, row_id)

    async def fetch_worlds_async(self, row_ids: list[int]) -> list[WorldRow]:
        conn = await self._ensure_async_conn()
        rows: list[WorldRow] = []
        for row_id in row_ids:
            async with conn.execute(_SQLITE_SELECT_WORLD_SQL, (row_id,)) as cur:
                rec = await cur.fetchone()
            rows.append(tuple_to_world_row(rec, row_id))
        return rows

    async def update_worlds_async(self, updates: list[tuple[int, int]]) -> list[WorldRow]:
        conn = await self._ensure_async_conn()
        updated: list[WorldRow] = []
        for row_id, new_value in updates:
            async with conn.execute(_SQLITE_SELECT_WORLD_SQL, (row_id,)) as cur:
                _ = await cur.fetchone()
            await conn.execute(_SQLITE_UPDATE_WORLD_SQL, (new_value, row_id))
            updated.append(WorldRow(id=row_id, randomNumber=new_value))
        await conn.commit()
        return updated

    def close(self) -> None:
        with self._sync_lock:
            self._sync_conn.close()
        with self._loop_locks.guard:
            self._async_conns.clear()

    async def aclose(self) -> None:
        with self._loop_locks.guard:
            conns = list(self._async_conns.values())
            self._async_conns.clear()
        try:
            for conn in conns:
                await conn.close()
        finally:
            self.close()
