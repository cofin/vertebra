"""PostgreSQL ``WorldDriver`` implementations (Vertebra native and ``psycopg``/``asyncpg``)."""

from __future__ import annotations

import asyncio
import contextlib
import threading
import weakref
from collections.abc import AsyncGenerator
from typing import Any, Final

from anyio import CancelScope

from tools.benchmarks.apps._data_backend import DataBackendConfig, WorldRow
from tools.benchmarks.apps.db.core import (
    POSTGRES_BENCH_INSTALL_HINT,
    _LoopInitLocks,
    ensure_task_context,
    mapping_to_world_row,
    require_postgres_dsn,
    resolve_broker_transports,
    tuple_to_world_row,
)
from tools.benchmarks.apps.db.seed import (
    _PG_ADVISORY_LOCK_SQL,
    _PG_CREATE_WORLD_SQL,
    _PG_SEED_WORLD_SQL,
    _seed_pg_native_async,
    _seed_pg_native_sync,
)
from vertebra.db.adapters.postgres import (
    AsyncPostgreSQLDriver,
    PostgreSQLConfig,
    SyncPostgreSQLDriver,
)
from vertebra.db.driver import DatabaseError
from vertebra.utils.module_loader import import_optional

__all__ = (
    "PostgresWorldDriver",
    "PsycopgWorldDriver",
)

_PG_SELECT_WORLD_DOLLAR_SQL: Final[str] = "SELECT id, randomnumber FROM world WHERE id = $1"
_PG_UPDATE_WORLD_DOLLAR_SQL: Final[str] = "UPDATE world SET randomnumber = $1 WHERE id = $2"
_PG_SELECT_WORLD_PERCENT_SQL: Final[str] = "SELECT id, randomnumber FROM world WHERE id = %s"
_PG_UPDATE_WORLD_PERCENT_SQL: Final[str] = "UPDATE world SET randomnumber = %s WHERE id = %s"


class PostgresWorldDriver:
    """Vertebra Rust PostgreSQL ``WorldDriver`` using ``SyncPostgreSQLDriver`` and ``AsyncPostgreSQLDriver``."""

    def __init__(self, config: DataBackendConfig, *, pool_size: int) -> None:
        self.dsn = require_postgres_dsn(config.db_dsn)
        self.pool_size = max(1, pool_size)
        sync_broker, async_broker = resolve_broker_transports(config.broker_mode, pool_size=self.pool_size)
        self.broker = sync_broker
        self.async_broker = async_broker
        self.pg_config = PostgreSQLConfig.from_url(
            self.dsn,
            min_size=1,
            max_size=self.pool_size,
            broker=self.broker,
        )
        self.async_pg_config = PostgreSQLConfig.from_url(
            self.dsn,
            min_size=1,
            max_size=self.pool_size,
            broker=self.async_broker,
        )
        self._sync_lock = threading.Lock()
        self._sync_driver: SyncPostgreSQLDriver | None = None
        self._seeded = False
        self._seed_lock = threading.Lock()
        self._async_drivers: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, AsyncPostgreSQLDriver] = (
            weakref.WeakKeyDictionary()
        )
        self._loop_locks = _LoopInitLocks()

    def _ensure_sync_driver(self) -> SyncPostgreSQLDriver:
        with self._sync_lock:
            if self._sync_driver is None:
                self._sync_driver = SyncPostgreSQLDriver(self.pg_config)
            if not self._seeded:
                with self._seed_lock:
                    if not self._seeded:
                        _seed_pg_native_sync(self._sync_driver)
                        self._seeded = True
            return self._sync_driver

    async def _ensure_async_driver(self) -> AsyncPostgreSQLDriver:
        loop = asyncio.get_running_loop()
        existing = self._async_drivers.get(loop)
        if existing is not None:
            return existing
        async with self._loop_locks.for_loop(loop):
            existing = self._async_drivers.get(loop)
            if existing is not None:
                return existing
            driver = AsyncPostgreSQLDriver(self.async_pg_config)
            await driver.connect()
            if not self._seeded:
                await _seed_pg_native_async(driver)
                self._seeded = True
            self._async_drivers[loop] = driver
            return driver

    @contextlib.asynccontextmanager
    async def _checkout_async_client(self, driver: AsyncPostgreSQLDriver) -> AsyncGenerator[Any]:
        """Acquire one physical pooled client and at most one SHM broker lease for a multi-query request."""
        lease: Any = None
        if self.async_broker is not None:
            lease = await self.async_broker.acquire(bind_key="default")
        client: Any = None
        try:
            pool = driver.pool
            if pool is None:
                msg = "PostgreSQL driver pool is not initialized"
                raise RuntimeError(msg)
            client = await pool.acquire()
            yield client
        finally:
            try:
                if client is not None:
                    with CancelScope(shield=True):
                        await client.close()
            finally:
                if lease is not None:
                    with CancelScope(shield=True):
                        release_sync = getattr(lease, "release_sync", None)
                        if callable(release_sync):
                            release_sync()
                        else:
                            await lease.release()

    def fetch_world_sync(self, row_id: int) -> WorldRow:
        driver = self._ensure_sync_driver()
        rec = driver.select_one(_PG_SELECT_WORLD_DOLLAR_SQL, (row_id,))
        return mapping_to_world_row(rec)

    def fetch_worlds_sync(self, row_ids: list[int]) -> list[WorldRow]:
        driver = self._ensure_sync_driver()
        return [mapping_to_world_row(driver.select_one(_PG_SELECT_WORLD_DOLLAR_SQL, (row_id,))) for row_id in row_ids]

    def update_worlds_sync(self, updates: list[tuple[int, int]]) -> list[WorldRow]:
        driver = self._ensure_sync_driver()
        updated: list[WorldRow] = []
        for row_id, new_value in updates:
            _ = driver.select_one(_PG_SELECT_WORLD_DOLLAR_SQL, (row_id,))
            driver.execute(_PG_UPDATE_WORLD_DOLLAR_SQL, (new_value, row_id))
            updated.append(WorldRow(id=row_id, randomNumber=new_value))
        return updated

    async def fetch_world_async(self, row_id: int) -> WorldRow:
        driver = await self._ensure_async_driver()
        rec = await driver.select_one(_PG_SELECT_WORLD_DOLLAR_SQL, (row_id,))
        return mapping_to_world_row(rec)

    async def fetch_worlds_async(self, row_ids: list[int]) -> list[WorldRow]:
        driver = await self._ensure_async_driver()
        rows: list[WorldRow] = []
        async with self._checkout_async_client(driver) as client:
            for row_id in row_ids:
                recs = await client.fetch_dicts(_PG_SELECT_WORLD_DOLLAR_SQL, (row_id,))
                rows.append(mapping_to_world_row(recs[0]) if recs else WorldRow(id=row_id, randomNumber=1))
        return rows

    async def update_worlds_async(self, updates: list[tuple[int, int]]) -> list[WorldRow]:
        driver = await self._ensure_async_driver()
        sorted_updates = sorted(updates, key=lambda pair: pair[0])
        async with self._checkout_async_client(driver) as client:
            await client.begin()
            try:
                for row_id, new_value in sorted_updates:
                    _ = await client.fetch_dicts(_PG_SELECT_WORLD_DOLLAR_SQL, (row_id,))
                    await client.execute_dml(_PG_UPDATE_WORLD_DOLLAR_SQL, (new_value, row_id))
                await client.commit()
            except BaseException:
                with CancelScope(shield=True), contextlib.suppress(DatabaseError, RuntimeError):
                    await client.rollback()
                raise
        return [WorldRow(id=row_id, randomNumber=new_value) for row_id, new_value in updates]

    def close(self) -> None:
        with self._sync_lock:
            driver = self._sync_driver
            self._sync_driver = None
            if driver is not None:
                driver.close()
        with self._loop_locks.guard:
            self._async_drivers.clear()

    async def aclose(self) -> None:
        with self._loop_locks.guard:
            drivers = list(self._async_drivers.values())
            self._async_drivers.clear()
        try:
            for drv in drivers:
                await drv.close()
        finally:
            self.close()


class PsycopgWorldDriver:
    """Upstream ``psycopg`` / ``psycopg_pool`` (sync) and lazy ``asyncpg`` (async) ``WorldDriver``."""

    def __init__(self, config: DataBackendConfig, *, pool_size: int) -> None:
        self.dsn = require_postgres_dsn(config.db_dsn)
        self.pool_size = max(1, pool_size)
        self._sync_lock = threading.Lock()
        self._sync_pool: Any = None
        self._sync_conn: Any = None
        self._seeded = False
        self._seed_lock = threading.Lock()
        self._async_pools: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, Any] = weakref.WeakKeyDictionary()
        self._loop_locks = _LoopInitLocks()

    def _ensure_sync_resources(self) -> tuple[Any, Any]:
        with self._sync_lock:
            if self._sync_pool is None and self._sync_conn is None:
                psycopg_mod = import_optional("psycopg")
                if psycopg_mod is None:
                    msg = f"psycopg is required for stdlib sync PostgreSQL benchmarks ({POSTGRES_BENCH_INSTALL_HINT})"
                    raise RuntimeError(msg)
                psycopg_pool_mod = import_optional("psycopg_pool")
                if psycopg_pool_mod is not None and hasattr(psycopg_pool_mod, "ConnectionPool"):
                    self._sync_pool = psycopg_pool_mod.ConnectionPool(
                        self.dsn,
                        min_size=1,
                        max_size=self.pool_size,
                        open=True,
                    )
                else:
                    self._sync_conn = psycopg_mod.connect(self.dsn, autocommit=True)
            if not self._seeded:
                with self._seed_lock:
                    if not self._seeded:
                        if self._sync_pool is not None:
                            with self._sync_pool.connection() as conn:
                                conn.execute(_PG_ADVISORY_LOCK_SQL)
                                conn.execute(_PG_CREATE_WORLD_SQL)
                                conn.execute(_PG_SEED_WORLD_SQL)
                                conn.commit()
                        elif self._sync_conn is not None:
                            with self._sync_conn.transaction():
                                self._sync_conn.execute(_PG_ADVISORY_LOCK_SQL)
                                self._sync_conn.execute(_PG_CREATE_WORLD_SQL)
                                self._sync_conn.execute(_PG_SEED_WORLD_SQL)
                        self._seeded = True
            return self._sync_pool, self._sync_conn

    async def _ensure_async_pool(self) -> Any:
        loop = asyncio.get_running_loop()
        existing = self._async_pools.get(loop)
        if existing is not None:
            return existing
        async with self._loop_locks.for_loop(loop):
            existing = self._async_pools.get(loop)
            if existing is not None:
                return existing
            asyncpg_mod = import_optional("asyncpg")
            if asyncpg_mod is None:
                msg = f"asyncpg is required for stdlib async PostgreSQL benchmarks ({POSTGRES_BENCH_INSTALL_HINT})"
                raise RuntimeError(msg)
            pool = await asyncpg_mod.create_pool(self.dsn, min_size=1, max_size=self.pool_size)
            if not self._seeded:
                async with pool.acquire() as conn, conn.transaction():
                    await conn.execute(_PG_ADVISORY_LOCK_SQL)
                    await conn.execute(_PG_CREATE_WORLD_SQL)
                    await conn.execute(_PG_SEED_WORLD_SQL)
                self._seeded = True
            self._async_pools[loop] = pool
            return pool

    def fetch_world_sync(self, row_id: int) -> WorldRow:
        pool, conn = self._ensure_sync_resources()
        if pool is not None:
            with pool.connection() as pooled_conn:
                rec = pooled_conn.execute(_PG_SELECT_WORLD_PERCENT_SQL, (row_id,)).fetchone()
            return tuple_to_world_row(rec, row_id)
        with self._sync_lock:
            rec = conn.execute(_PG_SELECT_WORLD_PERCENT_SQL, (row_id,)).fetchone()
        return tuple_to_world_row(rec, row_id)

    def fetch_worlds_sync(self, row_ids: list[int]) -> list[WorldRow]:
        pool, conn = self._ensure_sync_resources()
        if pool is not None:
            with pool.connection() as pooled_conn:
                return [
                    tuple_to_world_row(pooled_conn.execute(_PG_SELECT_WORLD_PERCENT_SQL, (row_id,)).fetchone(), row_id)
                    for row_id in row_ids
                ]
        with self._sync_lock:
            return [
                tuple_to_world_row(conn.execute(_PG_SELECT_WORLD_PERCENT_SQL, (row_id,)).fetchone(), row_id)
                for row_id in row_ids
            ]

    def update_worlds_sync(self, updates: list[tuple[int, int]]) -> list[WorldRow]:
        pool, conn = self._ensure_sync_resources()
        updated: list[WorldRow] = []
        if pool is not None:
            with pool.connection() as pooled_conn:
                for row_id, new_value in updates:
                    _ = pooled_conn.execute(_PG_SELECT_WORLD_PERCENT_SQL, (row_id,)).fetchone()
                    pooled_conn.execute(_PG_UPDATE_WORLD_PERCENT_SQL, (new_value, row_id))
                    updated.append(WorldRow(id=row_id, randomNumber=new_value))
                pooled_conn.commit()
            return updated
        with self._sync_lock:
            for row_id, new_value in updates:
                _ = conn.execute(_PG_SELECT_WORLD_PERCENT_SQL, (row_id,)).fetchone()
                conn.execute(_PG_UPDATE_WORLD_PERCENT_SQL, (new_value, row_id))
                updated.append(WorldRow(id=row_id, randomNumber=new_value))
        return updated

    async def fetch_world_async(self, row_id: int) -> WorldRow:
        await ensure_task_context()
        pool = await self._ensure_async_pool()
        async with pool.acquire() as conn:
            rec = await conn.fetchrow(_PG_SELECT_WORLD_DOLLAR_SQL, row_id)
        return tuple_to_world_row(rec, row_id)

    async def fetch_worlds_async(self, row_ids: list[int]) -> list[WorldRow]:
        await ensure_task_context()
        pool = await self._ensure_async_pool()
        rows: list[WorldRow] = []
        async with pool.acquire() as conn:
            for row_id in row_ids:
                rec = await conn.fetchrow(_PG_SELECT_WORLD_DOLLAR_SQL, row_id)
                rows.append(tuple_to_world_row(rec, row_id))
        return rows

    async def update_worlds_async(self, updates: list[tuple[int, int]]) -> list[WorldRow]:
        await ensure_task_context()
        pool = await self._ensure_async_pool()
        sorted_updates = sorted(updates, key=lambda pair: pair[0])
        async with pool.acquire() as conn, conn.transaction():
            for row_id, new_value in sorted_updates:
                _ = await conn.fetchrow(_PG_SELECT_WORLD_DOLLAR_SQL, row_id)
                await conn.execute(_PG_UPDATE_WORLD_DOLLAR_SQL, new_value, row_id)
        return [WorldRow(id=row_id, randomNumber=new_value) for row_id, new_value in updates]

    def close(self) -> None:
        with self._sync_lock:
            pool = self._sync_pool
            conn = self._sync_conn
            self._sync_pool = None
            self._sync_conn = None
            try:
                if pool is not None:
                    pool.close()
            finally:
                if conn is not None:
                    conn.close()
        with self._loop_locks.guard:
            self._async_pools.clear()

    async def aclose(self) -> None:
        with self._loop_locks.guard:
            pools = list(self._async_pools.values())
            self._async_pools.clear()
        try:
            for pool in pools:
                await pool.close()
        finally:
            self.close()
