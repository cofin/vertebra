"""PostgreSQL ``WorldDriver`` implementations (Vertebra native, ``asyncpg``, and ``psycopg``)."""

import asyncio
import contextlib
import inspect
import threading
import weakref
from collections.abc import AsyncGenerator, Mapping
from typing import Any, Final, NoReturn

from tools.benchmarks.apps._data_backend import (
    AsyncDbItem,
    DataBackendConfig,
    FortuneRow,
    WorldRow,
    clamp_query_count,
)
from tools.benchmarks.apps.db.core import (
    POSTGRES_BENCH_INSTALL_HINT,
    FlatItemRow,
    _LoopInitLocks,
    aclose_loop_resources,
    flat_item_to_async_db_item,
    mapping_to_world_row,
    record_to_fortune_row,
    record_to_item_row,
    require_postgres_dsn,
    resolve_broker_transports,
    strip_shm_broker_dsn,
    tuple_to_world_row,
)
from tools.benchmarks.apps.db.seed import (
    _PG_ADVISORY_LOCK_SQL,
    _PG_CREATE_FORTUNE_SQL,
    _PG_CREATE_ITEMS_SQL,
    _PG_CREATE_WORLD_SQL,
    _PG_INSERT_FORTUNE_SQL,
    _PG_INSERT_ITEMS_SQL,
    _PG_SEED_WORLD_SQL,
    _seed_pg_native_async,
    _seed_pg_native_sync,
    fortune_seed_rows,
    item_seed_rows,
)
from vertebra._vertebra import NotFoundError, RawJsonResponse
from vertebra.db.adapters.postgres import (
    AsyncPostgreSQLDriver,
    PostgreSQLConfig,
    SyncPostgreSQLDriver,
)
from vertebra.db.driver import DatabaseError
from vertebra.utils.concurrency import shield_cleanup
from vertebra.utils.module_loader import import_optional

__all__ = (
    "AsyncpgWorldDriver",
    "PostgresWorldDriver",
    "PsycopgAsyncWorldDriver",
    "PsycopgWorldDriver",
)

_PG_SELECT_WORLD_DOLLAR_SQL: Final[str] = "SELECT id, randomnumber FROM world WHERE id = $1"
_PG_SELECT_WORLD_STRUCT_SQL: Final[str] = 'SELECT id, randomnumber AS "randomNumber" FROM world WHERE id = $1'
_PG_UPDATE_WORLD_DOLLAR_SQL: Final[str] = "UPDATE world SET randomnumber = $1 WHERE id = $2"
_PG_SELECT_WORLD_PERCENT_SQL: Final[str] = "SELECT id, randomnumber FROM world WHERE id = %s"
_PG_UPDATE_WORLD_PERCENT_SQL: Final[str] = "UPDATE world SET randomnumber = %s WHERE id = %s"
_PG_SELECT_FORTUNES_SQL: Final[str] = "SELECT id, message FROM fortune"
_PG_SELECT_ITEMS_DOLLAR_SQL: Final[str] = (
    "SELECT id, name, category, price, quantity, active, tags, rating_score, rating_count "
    "FROM items WHERE price BETWEEN $1 AND $2 ORDER BY id LIMIT $3"
)
_PG_SELECT_ITEMS_PERCENT_SQL: Final[str] = (
    "SELECT id, name, category, price, quantity, active, tags, rating_score, rating_count "
    "FROM items WHERE price BETWEEN %s AND %s ORDER BY id LIMIT %s"
)
_PG_INSERT_FORTUNE_PERCENT_SQL: Final[str] = (
    "INSERT INTO fortune (id, message) VALUES (%s, %s) ON CONFLICT (id) DO NOTHING"
)
_PG_INSERT_ITEMS_PERCENT_SQL: Final[str] = (
    "INSERT INTO items "
    "(id, name, category, price, quantity, active, tags, rating_score, rating_count) "
    "VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb, %s, %s) "
    "ON CONFLICT (id) DO NOTHING"
)


def _require_pg_bench_module(module_name: str, purpose: str) -> Any:
    """Import an optional PostgreSQL benchmark dependency or raise an actionable ``RuntimeError``."""
    try:
        module = import_optional(module_name)
    except (ImportError, OSError, RuntimeError) as exc:
        msg = f"{module_name} failed to load for {purpose} ({POSTGRES_BENCH_INSTALL_HINT}): {exc}"
        raise RuntimeError(msg) from exc
    if module is None:
        msg = f"{module_name} is required for {purpose} ({POSTGRES_BENCH_INSTALL_HINT})"
        raise RuntimeError(msg)
    return module


def _record_to_world_row(record: Any, fallback_id: int) -> WorldRow:
    """Convert either a mapping or positional ``world`` row into ``WorldRow``."""
    if isinstance(record, Mapping):
        return mapping_to_world_row(record)
    return tuple_to_world_row(record, fallback_id)


async def _seed_pg_asyncpg_pool(pool: Any) -> None:
    """Create and seed PostgreSQL ``world``, ``fortune``, and ``items`` via an ``asyncpg`` pool."""
    async with pool.acquire() as conn, conn.transaction():
        await conn.execute(_PG_ADVISORY_LOCK_SQL)
        await conn.execute(_PG_CREATE_WORLD_SQL)
        await conn.execute(_PG_SEED_WORLD_SQL)
        await conn.execute(_PG_CREATE_FORTUNE_SQL)
        await conn.executemany(_PG_INSERT_FORTUNE_SQL, fortune_seed_rows())
        await conn.execute(_PG_CREATE_ITEMS_SQL)
        await conn.executemany(_PG_INSERT_ITEMS_SQL, item_seed_rows())


def _seed_pg_psycopg_sync_conn(conn: Any, *, commit: bool) -> None:
    """Create and seed PostgreSQL ``world``, ``fortune``, and ``items`` on a sync ``psycopg`` connection."""
    conn.execute(_PG_ADVISORY_LOCK_SQL)
    conn.execute(_PG_CREATE_WORLD_SQL)
    conn.execute(_PG_SEED_WORLD_SQL)
    conn.execute(_PG_CREATE_FORTUNE_SQL)
    with conn.cursor() as cur:
        cur.executemany(_PG_INSERT_FORTUNE_PERCENT_SQL, fortune_seed_rows())
    conn.execute(_PG_CREATE_ITEMS_SQL)
    with conn.cursor() as cur:
        cur.executemany(_PG_INSERT_ITEMS_PERCENT_SQL, item_seed_rows())
    if commit:
        conn.commit()


async def _seed_pg_psycopg_async_pool(pool: Any) -> None:
    """Create and seed PostgreSQL ``world``, ``fortune``, and ``items`` via ``psycopg_pool.AsyncConnectionPool``."""
    async with pool.connection() as conn, conn.transaction():
        await conn.execute(_PG_ADVISORY_LOCK_SQL)
        await conn.execute(_PG_CREATE_WORLD_SQL)
        await conn.execute(_PG_SEED_WORLD_SQL)
        await conn.execute(_PG_CREATE_FORTUNE_SQL)
        async with conn.cursor() as cur:
            await cur.executemany(_PG_INSERT_FORTUNE_PERCENT_SQL, fortune_seed_rows())
        await conn.execute(_PG_CREATE_ITEMS_SQL)
        async with conn.cursor() as cur:
            await cur.executemany(_PG_INSERT_ITEMS_PERCENT_SQL, item_seed_rows())


async def _asyncpg_fetch_world(pool: Any, row_id: int) -> WorldRow:
    """Fetch a single ``world`` row using an ``asyncpg`` pool."""
    async with pool.acquire() as conn:
        rec = await conn.fetchrow(_PG_SELECT_WORLD_DOLLAR_SQL, row_id)
    return _record_to_world_row(rec, row_id)


async def _asyncpg_fetch_worlds(pool: Any, row_ids: list[int]) -> list[WorldRow]:
    """Fetch multiple ``world`` rows on one checked-out ``asyncpg`` connection."""
    rows: list[WorldRow] = []
    async with pool.acquire() as conn:
        for row_id in row_ids:
            rec = await conn.fetchrow(_PG_SELECT_WORLD_DOLLAR_SQL, row_id)
            rows.append(_record_to_world_row(rec, row_id))
    return rows


async def _asyncpg_update_worlds(pool: Any, updates: list[tuple[int, int]]) -> list[WorldRow]:
    """Read and update multiple ``world`` rows inside an ``asyncpg`` transaction."""
    sorted_updates = sorted(updates, key=lambda pair: pair[0])
    async with pool.acquire() as conn, conn.transaction():
        for row_id, new_value in sorted_updates:
            _ = await conn.fetchrow(_PG_SELECT_WORLD_DOLLAR_SQL, row_id)
            await conn.execute(_PG_UPDATE_WORLD_DOLLAR_SQL, new_value, row_id)
    return [WorldRow(id=row_id, randomNumber=new_value) for row_id, new_value in updates]


async def _asyncpg_fetch_fortunes(pool: Any) -> list[FortuneRow]:
    """Fetch all ``fortune`` rows using an ``asyncpg`` pool."""
    async with pool.acquire() as conn:
        recs = await conn.fetch(_PG_SELECT_FORTUNES_SQL)
    return [record_to_fortune_row(rec) for rec in recs]


async def _asyncpg_query_items(pool: Any, min_price: int, max_price: int, limit: int) -> list[AsyncDbItem]:
    """Query bounded ``items`` rows using an ``asyncpg`` pool."""
    async with pool.acquire() as conn:
        recs = await conn.fetch(_PG_SELECT_ITEMS_DOLLAR_SQL, min_price, max_price, limit)
    return [record_to_item_row(rec) for rec in recs]


def _psycopg_sync_fetch_worlds(conn: Any, row_ids: list[int]) -> list[WorldRow]:
    """Fetch multiple ``world`` rows on an open sync ``psycopg`` connection."""
    return [
        _record_to_world_row(conn.execute(_PG_SELECT_WORLD_PERCENT_SQL, (row_id,)).fetchone(), row_id)
        for row_id in row_ids
    ]


def _psycopg_sync_update_worlds(conn: Any, updates: list[tuple[int, int]], *, commit: bool) -> list[WorldRow]:
    """Read and update multiple ``world`` rows on an open sync ``psycopg`` connection."""
    updated: list[WorldRow] = []
    for row_id, new_value in updates:
        _ = conn.execute(_PG_SELECT_WORLD_PERCENT_SQL, (row_id,)).fetchone()
        conn.execute(_PG_UPDATE_WORLD_PERCENT_SQL, (new_value, row_id))
        updated.append(WorldRow(id=row_id, randomNumber=new_value))
    if commit:
        conn.commit()
    return updated


def _psycopg_sync_fetch_fortunes(conn: Any) -> list[FortuneRow]:
    """Fetch all ``fortune`` rows on an open sync ``psycopg`` connection."""
    recs = conn.execute(_PG_SELECT_FORTUNES_SQL).fetchall()
    return [record_to_fortune_row(rec) for rec in recs]


def _psycopg_sync_query_items(conn: Any, min_price: int, max_price: int, limit: int) -> list[AsyncDbItem]:
    """Query bounded ``items`` rows on an open sync ``psycopg`` connection."""
    recs = conn.execute(_PG_SELECT_ITEMS_PERCENT_SQL, (min_price, max_price, limit)).fetchall()
    return [record_to_item_row(rec) for rec in recs]


def _raise_asyncpg_sync_unsupported() -> NoReturn:
    """Raise a clear error when synchronous ``WorldDriver`` methods are invoked on ``AsyncpgWorldDriver``."""
    msg = (
        "AsyncpgWorldDriver is async-only and does not support synchronous WorldDriver calls; "
        "use an async server target or switch to db_adapter='psycopg' or 'native'."
    )
    raise RuntimeError(msg)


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
                    await shield_cleanup(client.close())
            finally:
                if lease is not None:
                    release_sync = getattr(lease, "release_sync", None)
                    if callable(release_sync):
                        release_sync()
                    else:
                        await shield_cleanup(lease.release())

    def fetch_world_sync(self, row_id: int) -> WorldRow:
        driver = self._ensure_sync_driver()
        rows: list[WorldRow] = driver.select(_PG_SELECT_WORLD_STRUCT_SQL, (row_id,), schema_type=WorldRow)
        if not rows:
            msg = "Query returned no rows"
            raise NotFoundError(msg)
        return rows[0]

    def fetch_worlds_sync(self, row_ids: list[int]) -> list[WorldRow]:
        driver = self._ensure_sync_driver()
        results: list[WorldRow] = []
        for row_id in row_ids:
            rows: list[WorldRow] = driver.select(_PG_SELECT_WORLD_STRUCT_SQL, (row_id,), schema_type=WorldRow)
            results.append(rows[0] if rows else WorldRow(id=row_id, randomNumber=1))
        return results

    def update_worlds_sync(self, updates: list[tuple[int, int]]) -> list[WorldRow]:
        driver = self._ensure_sync_driver()
        updated: list[WorldRow] = []
        for row_id, new_value in updates:
            rows: list[WorldRow] = driver.select(_PG_SELECT_WORLD_STRUCT_SQL, (row_id,), schema_type=WorldRow)
            self._require_world_row(rows)
            driver.execute(_PG_UPDATE_WORLD_DOLLAR_SQL, (new_value, row_id))
            updated.append(WorldRow(id=row_id, randomNumber=new_value))
        return updated

    def fetch_fortunes_sync(self) -> list[FortuneRow]:
        driver = self._ensure_sync_driver()
        rows: list[FortuneRow] = driver.select(_PG_SELECT_FORTUNES_SQL, schema_type=FortuneRow)
        return rows

    def query_items_sync(self, min_price: int, max_price: int, limit: int) -> list[AsyncDbItem]:
        resolved_limit = clamp_query_count(limit, default=50, maximum=50)
        if min_price > max_price:
            return []
        driver = self._ensure_sync_driver()
        rows: list[FlatItemRow] = driver.select(
            _PG_SELECT_ITEMS_DOLLAR_SQL, (min_price, max_price, resolved_limit), schema_type=FlatItemRow
        )
        return [flat_item_to_async_db_item(row) for row in rows]

    async def fetch_world_async(self, row_id: int) -> WorldRow:
        driver = await self._ensure_async_driver()
        rows: list[WorldRow] = await driver.select(_PG_SELECT_WORLD_STRUCT_SQL, (row_id,), schema_type=WorldRow)
        if not rows:
            msg = "Query returned no rows"
            raise NotFoundError(msg)
        return rows[0]

    async def fetch_worlds_async(self, row_ids: list[int]) -> list[WorldRow]:
        driver = await self._ensure_async_driver()
        rows: list[WorldRow] = []
        async with self._checkout_async_client(driver) as client:
            for row_id in row_ids:
                recs: list[WorldRow] = await client.fetch_structs(
                    _PG_SELECT_WORLD_STRUCT_SQL, (row_id,), schema_type=WorldRow
                )
                rows.append(recs[0] if recs else WorldRow(id=row_id, randomNumber=1))
        return rows

    async def update_worlds_async(self, updates: list[tuple[int, int]]) -> list[WorldRow]:
        driver = await self._ensure_async_driver()
        sorted_updates = sorted(updates, key=lambda pair: pair[0])
        async with self._checkout_async_client(driver) as client:
            await client.begin()
            try:
                for row_id, new_value in sorted_updates:
                    recs: list[WorldRow] = await client.fetch_structs(
                        _PG_SELECT_WORLD_STRUCT_SQL, (row_id,), schema_type=WorldRow
                    )
                    self._require_world_row(recs)
                    await client.execute_dml(_PG_UPDATE_WORLD_DOLLAR_SQL, (new_value, row_id))
                await client.commit()
            except BaseException:
                with contextlib.suppress(DatabaseError, RuntimeError):
                    await shield_cleanup(client.rollback())
                raise
        return [WorldRow(id=row_id, randomNumber=new_value) for row_id, new_value in updates]

    async def fetch_fortunes_async(self) -> list[FortuneRow]:
        driver = await self._ensure_async_driver()
        rows: list[FortuneRow] = await driver.select(_PG_SELECT_FORTUNES_SQL, schema_type=FortuneRow)
        return rows

    async def query_items_async(self, min_price: int, max_price: int, limit: int) -> list[AsyncDbItem]:
        resolved_limit = clamp_query_count(limit, default=50, maximum=50)
        if min_price > max_price:
            return []
        driver = await self._ensure_async_driver()
        rows: list[FlatItemRow] = await driver.select(
            _PG_SELECT_ITEMS_DOLLAR_SQL, (min_price, max_price, resolved_limit), schema_type=FlatItemRow
        )
        return [flat_item_to_async_db_item(row) for row in rows]

    async def query_items_json_bytes_async(self, min_price: int, max_price: int, limit: int) -> RawJsonResponse:
        """Fetch filtered ``items`` directly as a native ``RawJsonResponse``."""
        resolved_limit = clamp_query_count(limit, default=50, maximum=50)
        if min_price > max_price:
            return RawJsonResponse(b"[]")
        driver = await self._ensure_async_driver()
        return await driver.fetch_json_bytes(_PG_SELECT_ITEMS_DOLLAR_SQL, (min_price, max_price, resolved_limit))

    @staticmethod
    def _require_world_row(rows: list[WorldRow]) -> WorldRow:
        if not rows:
            msg = "Query returned no rows"
            raise NotFoundError(msg)
        return rows[0]

    def close(self) -> None:
        with self._sync_lock:
            driver = self._sync_driver
            self._sync_driver = None
            broker = self.broker
            self.broker = None
            if driver is not None:
                driver.close()
        if broker is not None:
            close_fn = getattr(broker, "close", None)
            if callable(close_fn):
                close_fn()
        with self._loop_locks.guard:
            self._async_drivers.clear()

    async def aclose(self) -> None:
        with self._loop_locks.guard:
            drivers = list(self._async_drivers.values())
            self._async_drivers.clear()
            async_broker = self.async_broker
            self.async_broker = None
        try:
            for drv in drivers:
                await drv.close()
        finally:
            try:
                if async_broker is not None:
                    close_fn = getattr(async_broker, "aclose", None) or getattr(async_broker, "close", None)
                    if callable(close_fn):
                        res = close_fn()
                        if inspect.isawaitable(res):
                            await res
            finally:
                self.close()


class AsyncpgWorldDriver:
    """Isolated raw ``asyncpg`` ``WorldDriver`` using lazy per-loop ``asyncpg.create_pool`` instances."""

    def __init__(self, config: DataBackendConfig, *, pool_size: int) -> None:
        self.dsn = strip_shm_broker_dsn(require_postgres_dsn(config.db_dsn))
        self.pool_size = max(1, pool_size)
        self._seeded = False
        self._async_pools: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, Any] = weakref.WeakKeyDictionary()
        self._loop_locks = _LoopInitLocks()

    async def _ensure_async_pool(self) -> Any:
        loop = asyncio.get_running_loop()
        with self._loop_locks.guard:
            existing = self._async_pools.get(loop)
        if existing is not None:
            return existing
        async with self._loop_locks.for_loop(loop):
            with self._loop_locks.guard:
                existing = self._async_pools.get(loop)
            if existing is not None:
                return existing
            asyncpg_mod = _require_pg_bench_module("asyncpg", "asyncpg PostgreSQL benchmarks")
            pool = await asyncpg_mod.create_pool(self.dsn, min_size=1, max_size=self.pool_size)
            try:
                if not self._seeded:
                    await _seed_pg_asyncpg_pool(pool)
                    self._seeded = True
            except BaseException:
                await pool.close()
                raise
            with self._loop_locks.guard:
                self._async_pools[loop] = pool
            return pool

    def fetch_world_sync(self, row_id: int) -> WorldRow:
        _raise_asyncpg_sync_unsupported()

    def fetch_worlds_sync(self, row_ids: list[int]) -> list[WorldRow]:
        _raise_asyncpg_sync_unsupported()

    def update_worlds_sync(self, updates: list[tuple[int, int]]) -> list[WorldRow]:
        _raise_asyncpg_sync_unsupported()

    def fetch_fortunes_sync(self) -> list[FortuneRow]:
        _raise_asyncpg_sync_unsupported()

    def query_items_sync(self, min_price: int, max_price: int, limit: int) -> list[AsyncDbItem]:
        _raise_asyncpg_sync_unsupported()

    async def fetch_world_async(self, row_id: int) -> WorldRow:
        pool = await self._ensure_async_pool()
        return await _asyncpg_fetch_world(pool, row_id)

    async def fetch_worlds_async(self, row_ids: list[int]) -> list[WorldRow]:
        pool = await self._ensure_async_pool()
        return await _asyncpg_fetch_worlds(pool, row_ids)

    async def update_worlds_async(self, updates: list[tuple[int, int]]) -> list[WorldRow]:
        pool = await self._ensure_async_pool()
        return await _asyncpg_update_worlds(pool, updates)

    async def fetch_fortunes_async(self) -> list[FortuneRow]:
        pool = await self._ensure_async_pool()
        return await _asyncpg_fetch_fortunes(pool)

    async def query_items_async(self, min_price: int, max_price: int, limit: int) -> list[AsyncDbItem]:
        resolved_limit = clamp_query_count(limit, default=50, maximum=50)
        if min_price > max_price:
            return []
        pool = await self._ensure_async_pool()
        return await _asyncpg_query_items(pool, min_price, max_price, resolved_limit)

    def close(self) -> None:
        with self._loop_locks.guard:
            self._async_pools.clear()

    async def aclose(self) -> None:
        with self._loop_locks.guard:
            pools = list(self._async_pools.items())
            self._async_pools.clear()
        await aclose_loop_resources(
            pools,
            self._close_pool,
            current_loop=asyncio.get_running_loop(),
            label="asyncpg.Pool",
        )

    @staticmethod
    async def _close_pool(pool: Any) -> None:
        await pool.close()


class PsycopgAsyncWorldDriver:
    """Isolated ``psycopg_pool`` ``WorldDriver`` using ``AsyncConnectionPool`` and ``ConnectionPool``."""

    def __init__(self, config: DataBackendConfig, *, pool_size: int) -> None:
        self.dsn = strip_shm_broker_dsn(require_postgres_dsn(config.db_dsn))
        self.pool_size = max(1, pool_size)
        self._sync_lock = threading.Lock()
        self._sync_pool: Any = None
        self._seeded = False
        self._seed_lock = threading.Lock()
        self._async_pools: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, Any] = weakref.WeakKeyDictionary()
        self._loop_locks = _LoopInitLocks()

    def _ensure_sync_pool(self) -> Any:
        with self._sync_lock:
            if self._sync_pool is None:
                _ = _require_pg_bench_module("psycopg", "psycopg sync PostgreSQL benchmarks")
                psycopg_pool_mod = _require_pg_bench_module("psycopg_pool", "psycopg sync PostgreSQL benchmarks")
                if not hasattr(psycopg_pool_mod, "ConnectionPool"):
                    msg = f"psycopg_pool.ConnectionPool is required for psycopg sync PostgreSQL benchmarks ({POSTGRES_BENCH_INSTALL_HINT})"
                    raise RuntimeError(msg)
                self._sync_pool = psycopg_pool_mod.ConnectionPool(
                    self.dsn,
                    min_size=1,
                    max_size=self.pool_size,
                    open=True,
                )
            if not self._seeded:
                with self._seed_lock:
                    if not self._seeded:
                        with self._sync_pool.connection() as conn:
                            _seed_pg_psycopg_sync_conn(conn, commit=True)
                        self._seeded = True
            return self._sync_pool

    async def _ensure_async_pool(self) -> Any:
        loop = asyncio.get_running_loop()
        existing = self._async_pools.get(loop)
        if existing is not None:
            return existing
        async with self._loop_locks.for_loop(loop):
            existing = self._async_pools.get(loop)
            if existing is not None:
                return existing
            _ = _require_pg_bench_module("psycopg", "psycopg async PostgreSQL benchmarks")
            psycopg_pool_mod = _require_pg_bench_module("psycopg_pool", "psycopg async PostgreSQL benchmarks")
            if not hasattr(psycopg_pool_mod, "AsyncConnectionPool"):
                msg = f"psycopg_pool.AsyncConnectionPool is required for psycopg async PostgreSQL benchmarks ({POSTGRES_BENCH_INSTALL_HINT})"
                raise RuntimeError(msg)
            pool = psycopg_pool_mod.AsyncConnectionPool(
                self.dsn,
                min_size=1,
                max_size=self.pool_size,
                open=False,
            )
            await pool.open()
            try:
                if not self._seeded:
                    await _seed_pg_psycopg_async_pool(pool)
                    self._seeded = True
            except BaseException:
                await pool.close()
                raise
            self._async_pools[loop] = pool
            return pool

    def fetch_world_sync(self, row_id: int) -> WorldRow:
        pool = self._ensure_sync_pool()
        with pool.connection() as conn:
            rec = conn.execute(_PG_SELECT_WORLD_PERCENT_SQL, (row_id,)).fetchone()
        return _record_to_world_row(rec, row_id)

    def fetch_worlds_sync(self, row_ids: list[int]) -> list[WorldRow]:
        pool = self._ensure_sync_pool()
        with pool.connection() as conn:
            return _psycopg_sync_fetch_worlds(conn, row_ids)

    def update_worlds_sync(self, updates: list[tuple[int, int]]) -> list[WorldRow]:
        pool = self._ensure_sync_pool()
        with pool.connection() as conn:
            return _psycopg_sync_update_worlds(conn, updates, commit=True)

    def fetch_fortunes_sync(self) -> list[FortuneRow]:
        pool = self._ensure_sync_pool()
        with pool.connection() as conn:
            return _psycopg_sync_fetch_fortunes(conn)

    def query_items_sync(self, min_price: int, max_price: int, limit: int) -> list[AsyncDbItem]:
        resolved_limit = clamp_query_count(limit, default=50, maximum=50)
        if min_price > max_price:
            return []
        pool = self._ensure_sync_pool()
        with pool.connection() as conn:
            return _psycopg_sync_query_items(conn, min_price, max_price, resolved_limit)

    async def fetch_world_async(self, row_id: int) -> WorldRow:
        pool = await self._ensure_async_pool()
        async with pool.connection() as conn:
            cur = await conn.execute(_PG_SELECT_WORLD_PERCENT_SQL, (row_id,))
            rec = await cur.fetchone()
        return _record_to_world_row(rec, row_id)

    async def fetch_worlds_async(self, row_ids: list[int]) -> list[WorldRow]:
        pool = await self._ensure_async_pool()
        rows: list[WorldRow] = []
        async with pool.connection() as conn:
            for row_id in row_ids:
                cur = await conn.execute(_PG_SELECT_WORLD_PERCENT_SQL, (row_id,))
                rec = await cur.fetchone()
                rows.append(_record_to_world_row(rec, row_id))
        return rows

    async def update_worlds_async(self, updates: list[tuple[int, int]]) -> list[WorldRow]:
        pool = await self._ensure_async_pool()
        sorted_updates = sorted(updates, key=lambda pair: pair[0])
        async with pool.connection() as conn, conn.transaction():
            for row_id, new_value in sorted_updates:
                cur = await conn.execute(_PG_SELECT_WORLD_PERCENT_SQL, (row_id,))
                _ = await cur.fetchone()
                await conn.execute(_PG_UPDATE_WORLD_PERCENT_SQL, (new_value, row_id))
        return [WorldRow(id=row_id, randomNumber=new_value) for row_id, new_value in updates]

    async def fetch_fortunes_async(self) -> list[FortuneRow]:
        pool = await self._ensure_async_pool()
        async with pool.connection() as conn:
            cur = await conn.execute(_PG_SELECT_FORTUNES_SQL)
            recs = await cur.fetchall()
        return [record_to_fortune_row(rec) for rec in recs]

    async def query_items_async(self, min_price: int, max_price: int, limit: int) -> list[AsyncDbItem]:
        resolved_limit = clamp_query_count(limit, default=50, maximum=50)
        if min_price > max_price:
            return []
        pool = await self._ensure_async_pool()
        async with pool.connection() as conn:
            cur = await conn.execute(_PG_SELECT_ITEMS_PERCENT_SQL, (min_price, max_price, resolved_limit))
            recs = await cur.fetchall()
        return [record_to_item_row(rec) for rec in recs]

    def close(self) -> None:
        with self._sync_lock:
            pool = self._sync_pool
            self._sync_pool = None
            if pool is not None:
                pool.close()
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


class PsycopgWorldDriver:
    """Upstream ``psycopg`` / ``psycopg_pool`` (sync) and lazy ``asyncpg`` (async) ``WorldDriver``."""

    def __init__(self, config: DataBackendConfig, *, pool_size: int) -> None:
        self.dsn = strip_shm_broker_dsn(require_postgres_dsn(config.db_dsn))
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
                psycopg_mod = _require_pg_bench_module("psycopg", "stdlib sync PostgreSQL benchmarks")
                try:
                    psycopg_pool_mod = import_optional("psycopg_pool")
                except (ImportError, OSError, RuntimeError):
                    psycopg_pool_mod = None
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
                                _seed_pg_psycopg_sync_conn(conn, commit=True)
                        elif self._sync_conn is not None:
                            with self._sync_conn.transaction():
                                _seed_pg_psycopg_sync_conn(self._sync_conn, commit=False)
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
            asyncpg_mod = _require_pg_bench_module("asyncpg", "stdlib async PostgreSQL benchmarks")
            pool = await asyncpg_mod.create_pool(self.dsn, min_size=1, max_size=self.pool_size)
            try:
                if not self._seeded:
                    await _seed_pg_asyncpg_pool(pool)
                    self._seeded = True
            except BaseException:
                await pool.close()
                raise
            self._async_pools[loop] = pool
            return pool

    def fetch_world_sync(self, row_id: int) -> WorldRow:
        pool, conn = self._ensure_sync_resources()
        if pool is not None:
            with pool.connection() as pooled_conn:
                rec = pooled_conn.execute(_PG_SELECT_WORLD_PERCENT_SQL, (row_id,)).fetchone()
            return _record_to_world_row(rec, row_id)
        with self._sync_lock:
            rec = conn.execute(_PG_SELECT_WORLD_PERCENT_SQL, (row_id,)).fetchone()
        return _record_to_world_row(rec, row_id)

    def fetch_worlds_sync(self, row_ids: list[int]) -> list[WorldRow]:
        pool, conn = self._ensure_sync_resources()
        if pool is not None:
            with pool.connection() as pooled_conn:
                return _psycopg_sync_fetch_worlds(pooled_conn, row_ids)
        with self._sync_lock:
            return _psycopg_sync_fetch_worlds(conn, row_ids)

    def update_worlds_sync(self, updates: list[tuple[int, int]]) -> list[WorldRow]:
        pool, conn = self._ensure_sync_resources()
        if pool is not None:
            with pool.connection() as pooled_conn:
                return _psycopg_sync_update_worlds(pooled_conn, updates, commit=True)
        with self._sync_lock:
            return _psycopg_sync_update_worlds(conn, updates, commit=False)

    def fetch_fortunes_sync(self) -> list[FortuneRow]:
        pool, conn = self._ensure_sync_resources()
        if pool is not None:
            with pool.connection() as pooled_conn:
                return _psycopg_sync_fetch_fortunes(pooled_conn)
        with self._sync_lock:
            return _psycopg_sync_fetch_fortunes(conn)

    def query_items_sync(self, min_price: int, max_price: int, limit: int) -> list[AsyncDbItem]:
        resolved_limit = clamp_query_count(limit, default=50, maximum=50)
        if min_price > max_price:
            return []
        pool, conn = self._ensure_sync_resources()
        if pool is not None:
            with pool.connection() as pooled_conn:
                return _psycopg_sync_query_items(pooled_conn, min_price, max_price, resolved_limit)
        with self._sync_lock:
            return _psycopg_sync_query_items(conn, min_price, max_price, resolved_limit)

    async def fetch_world_async(self, row_id: int) -> WorldRow:
        pool = await self._ensure_async_pool()
        return await _asyncpg_fetch_world(pool, row_id)

    async def fetch_worlds_async(self, row_ids: list[int]) -> list[WorldRow]:
        pool = await self._ensure_async_pool()
        return await _asyncpg_fetch_worlds(pool, row_ids)

    async def update_worlds_async(self, updates: list[tuple[int, int]]) -> list[WorldRow]:
        pool = await self._ensure_async_pool()
        return await _asyncpg_update_worlds(pool, updates)

    async def fetch_fortunes_async(self) -> list[FortuneRow]:
        pool = await self._ensure_async_pool()
        return await _asyncpg_fetch_fortunes(pool)

    async def query_items_async(self, min_price: int, max_price: int, limit: int) -> list[AsyncDbItem]:
        resolved_limit = clamp_query_count(limit, default=50, maximum=50)
        if min_price > max_price:
            return []
        pool = await self._ensure_async_pool()
        return await _asyncpg_query_items(pool, min_price, max_price, resolved_limit)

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
