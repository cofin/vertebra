"""Idempotent TechEmpower ``world`` table seeding helpers for SQLite and PostgreSQL."""

from __future__ import annotations

import contextlib
import sqlite3
from typing import Final

from tools.benchmarks.apps._data_backend import WORLD_ROW_COUNT
from vertebra.db.adapters.postgres import (
    AsyncPostgreSQLDriver,
    PostgreSQLConfig,
    SyncPostgreSQLDriver,
)
from vertebra.db.driver import DatabaseError

__all__ = (
    "seed_postgres_world_async",
    "seed_postgres_world_sync",
    "seed_sqlite_world_sync",
    "world_seed_rows",
)

_PG_SEED_ADVISORY_LOCK_KEY: Final[int] = 745_018_293
_PG_ADVISORY_LOCK_SQL: Final[str] = f"SELECT pg_advisory_xact_lock({_PG_SEED_ADVISORY_LOCK_KEY})"

_SQLITE_CREATE_WORLD_SQL: Final[str] = (
    "CREATE TABLE IF NOT EXISTS world (id INTEGER PRIMARY KEY, randomnumber INTEGER NOT NULL)"
)
_SQLITE_COUNT_WORLD_SQL: Final[str] = "SELECT COUNT(*) FROM world"
_SQLITE_INSERT_WORLD_SQL: Final[str] = "INSERT OR IGNORE INTO world (id, randomnumber) VALUES (?, ?)"

_PG_CREATE_WORLD_SQL: Final[str] = (
    "CREATE TABLE IF NOT EXISTS world (id INTEGER PRIMARY KEY, randomnumber INTEGER NOT NULL)"
)
_PG_SEED_WORLD_SQL: Final[str] = (
    "INSERT INTO world (id, randomnumber) "
    "SELECT g, ((g::BIGINT * 1103515245 + 12345) % 10000)::INT + 1 "
    "FROM generate_series(1, 10000) AS g "
    "ON CONFLICT (id) DO NOTHING"
)


def world_seed_rows() -> list[tuple[int, int]]:
    """Return the deterministic 10,000-row TechEmpower ``world`` seed dataset."""
    return [(idx, ((idx * 1_103_515_245 + 12_345) % WORLD_ROW_COUNT) + 1) for idx in range(1, WORLD_ROW_COUNT + 1)]


def seed_sqlite_world_sync(db_target: str) -> None:
    """Idempotently configure WAL pragmas and seed 10,000 ``world`` rows in SQLite."""
    is_uri = db_target.startswith("file:")
    conn = sqlite3.connect(db_target, uri=is_uri, timeout=5.0)
    try:
        if db_target != ":memory:" and "mode=memory" not in db_target:
            conn.execute("PRAGMA journal_mode = WAL")
            conn.execute("PRAGMA synchronous = NORMAL")
            conn.execute("PRAGMA busy_timeout = 5000")
        conn.execute(_SQLITE_CREATE_WORLD_SQL)
        existing = int(conn.execute(_SQLITE_COUNT_WORLD_SQL).fetchone()[0])
        if existing < WORLD_ROW_COUNT:
            conn.executemany(_SQLITE_INSERT_WORLD_SQL, world_seed_rows())
            conn.commit()
    finally:
        conn.close()


def _seed_sqlite_connection_inline(conn: sqlite3.Connection, *, is_memory: bool) -> None:
    """Idempotently configure pragmas and seed 10,000 ``world`` rows on an open ``sqlite3.Connection``."""
    if not is_memory:
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA synchronous = NORMAL")
        conn.execute("PRAGMA busy_timeout = 5000")
    conn.execute(_SQLITE_CREATE_WORLD_SQL)
    existing = int(conn.execute(_SQLITE_COUNT_WORLD_SQL).fetchone()[0])
    if existing < WORLD_ROW_COUNT:
        conn.executemany(_SQLITE_INSERT_WORLD_SQL, world_seed_rows())
        conn.commit()


def _seed_pg_native_sync(driver: SyncPostgreSQLDriver) -> None:
    """Create and seed the PostgreSQL ``world`` table under a transaction-scoped advisory lock."""
    driver.begin()
    try:
        driver.execute(_PG_ADVISORY_LOCK_SQL)
        driver.execute(_PG_CREATE_WORLD_SQL)
        driver.execute(_PG_SEED_WORLD_SQL)
        driver.commit()
    except BaseException:
        with contextlib.suppress(DatabaseError, RuntimeError):
            driver.rollback()
        raise


async def _seed_pg_native_async(driver: AsyncPostgreSQLDriver) -> None:
    """Asynchronously create and seed the PostgreSQL ``world`` table under an advisory lock."""
    await driver.begin()
    try:
        await driver.execute(_PG_ADVISORY_LOCK_SQL)
        await driver.execute(_PG_CREATE_WORLD_SQL)
        await driver.execute(_PG_SEED_WORLD_SQL)
        await driver.commit()
    except BaseException:
        with contextlib.suppress(DatabaseError, RuntimeError):
            await driver.rollback()
        raise


def seed_postgres_world_sync(dsn: str) -> None:
    """Idempotently create and seed the 10,000-row PostgreSQL ``world`` table via ``SyncPostgreSQLDriver``."""
    cfg = PostgreSQLConfig.from_url(dsn, min_size=1, max_size=2)
    with SyncPostgreSQLDriver(cfg) as drv:
        _seed_pg_native_sync(drv)


async def seed_postgres_world_async(dsn: str) -> None:
    """Idempotently create and seed the 10,000-row PostgreSQL ``world`` table via ``AsyncPostgreSQLDriver``."""
    cfg = PostgreSQLConfig.from_url(dsn, min_size=1, max_size=2)
    async with AsyncPostgreSQLDriver(cfg) as drv:
        await _seed_pg_native_async(drv)
