"""Idempotent TechEmpower and HttpArena benchmark table seeding helpers for SQLite and PostgreSQL."""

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
from vertebra.utils.serializers import encode_json

__all__ = (
    "fortune_seed_rows",
    "item_seed_rows",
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

_SQLITE_CREATE_FORTUNE_SQL: Final[str] = (
    "CREATE TABLE IF NOT EXISTS fortune (id INTEGER PRIMARY KEY, message TEXT NOT NULL)"
)
_SQLITE_COUNT_FORTUNE_SQL: Final[str] = "SELECT COUNT(*) FROM fortune"
_SQLITE_INSERT_FORTUNE_SQL: Final[str] = "INSERT OR IGNORE INTO fortune (id, message) VALUES (?, ?)"

_SQLITE_CREATE_ITEMS_SQL: Final[str] = (
    "CREATE TABLE IF NOT EXISTS items ("
    "id INTEGER PRIMARY KEY, "
    "name TEXT NOT NULL, "
    "category TEXT NOT NULL, "
    "price INTEGER NOT NULL, "
    "quantity INTEGER NOT NULL, "
    "active INTEGER NOT NULL, "
    "tags TEXT NOT NULL, "
    "rating_score REAL NOT NULL, "
    "rating_count INTEGER NOT NULL)"
)
_SQLITE_COUNT_ITEMS_SQL: Final[str] = "SELECT COUNT(*) FROM items"
_SQLITE_INSERT_ITEMS_SQL: Final[str] = (
    "INSERT OR IGNORE INTO items "
    "(id, name, category, price, quantity, active, tags, rating_score, rating_count) "
    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)"
)

_PG_CREATE_WORLD_SQL: Final[str] = (
    "CREATE TABLE IF NOT EXISTS world (id INTEGER PRIMARY KEY, randomnumber INTEGER NOT NULL)"
)
_PG_SEED_WORLD_SQL: Final[str] = (
    "INSERT INTO world (id, randomnumber) "
    "SELECT g, ((g::BIGINT * 1103515245 + 12345) % 10000)::INT + 1 "
    "FROM generate_series(1, 10000) AS g "
    "ON CONFLICT (id) DO NOTHING"
)

_PG_CREATE_FORTUNE_SQL: Final[str] = (
    "CREATE TABLE IF NOT EXISTS fortune (id INTEGER PRIMARY KEY, message TEXT NOT NULL)"
)
_PG_INSERT_FORTUNE_SQL: Final[str] = "INSERT INTO fortune (id, message) VALUES ($1, $2) ON CONFLICT (id) DO NOTHING"

_PG_CREATE_ITEMS_SQL: Final[str] = (
    "CREATE TABLE IF NOT EXISTS items ("
    "id INTEGER PRIMARY KEY, "
    "name TEXT NOT NULL, "
    "category TEXT NOT NULL, "
    "price INTEGER NOT NULL, "
    "quantity INTEGER NOT NULL, "
    "active BOOLEAN NOT NULL, "
    "tags JSONB NOT NULL, "
    "rating_score DOUBLE PRECISION NOT NULL, "
    "rating_count INTEGER NOT NULL)"
)
_PG_INSERT_ITEMS_SQL: Final[str] = (
    "INSERT INTO items "
    "(id, name, category, price, quantity, active, tags, rating_score, rating_count) "
    "VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8, $9) "
    "ON CONFLICT (id) DO NOTHING"
)

_CANONICAL_FORTUNES: Final[tuple[tuple[int, str], ...]] = (
    (1, "fortune: No such file or directory"),
    (2, "A computer scientist is someone who fixes things that aren't broken."),
    (3, "After enough decimal places, nobody gives a damn."),
    (4, "A bad random number generator: 1, 1, 1, 1, 1, 4.33e+67, 1, 1, 1"),
    (5, "A computer program does what you tell it to do, not what you want it to do."),
    (6, "Emacs is a nice operating system, but I prefer UNIX. — Tom Christaensen"),
    (7, "Any program that runs right is obsolete."),
    (8, "A list is only as strong as its weakest link. — Donald Knuth"),
    (9, "Feature: A bug with seniority."),
    (10, "Computers make very fast, very accurate mistakes."),
    (11, '<script>alert("This should not be displayed");</script>'),
    (12, "フレームワークのベンチマーク"),
)

_SYNTHETIC_FORTUNE_TEMPLATES: Final[tuple[str, ...]] = (
    'Keep "clean" & readable code — it\'s faster to debug under pressure than cleverness ({idx}).',
    'Benchmarks & profilers don\'t lie — "premature" guesses always cost latency ({idx}).',
    'Latency\'s tail hides in locks & queues — "small" stalls compound across workers ({idx}).',
    'Pools & leases keep connections bounded — don\'t let "unthrottled" tasks starve Postgres ({idx}).',
    "Escaping HTML entities like & and ' and \" — it's mandatory on every fortune row ({idx}).",
)

_ITEM_CATEGORIES: Final[tuple[str, ...]] = ("electronics", "books", "home", "sports", "tools")
_ITEM_TAG_POOL: Final[tuple[str, ...]] = ("featured", "sale", "popular", "new", "eco", "pro", "compact", "bundle")


def world_seed_rows() -> list[tuple[int, int]]:
    """Return the deterministic 10,000-row TechEmpower ``world`` seed dataset."""
    return [(idx, ((idx * 1_103_515_245 + 12_345) % WORLD_ROW_COUNT) + 1) for idx in range(1, WORLD_ROW_COUNT + 1)]


def fortune_seed_rows(count: int = 12) -> list[tuple[int, str]]:
    """Return ``count`` deterministic ``fortune`` rows (12 canonical TFB or 200 HttpArena rows)."""
    if count <= 0:
        return []
    rows: list[tuple[int, str]] = [(row_id, message) for row_id, message in _CANONICAL_FORTUNES[:count]]
    if count <= len(_CANONICAL_FORTUNES):
        return rows
    template_count = len(_SYNTHETIC_FORTUNE_TEMPLATES)
    for idx in range(len(_CANONICAL_FORTUNES) + 1, count + 1):
        template = _SYNTHETIC_FORTUNE_TEMPLATES[(idx - len(_CANONICAL_FORTUNES) - 1) % template_count]
        rows.append((idx, template.format(idx=idx)))
    return rows


def item_seed_rows(count: int = 100) -> list[tuple[int, str, str, int, int, bool, str, float, int]]:
    """Return ``count`` deterministic 9-column ``items`` seed tuples for SQLite and PostgreSQL."""
    if count <= 0:
        return []
    rows: list[tuple[int, str, str, int, int, bool, str, float, int]] = []
    category_count = len(_ITEM_CATEGORIES)
    tag_count = len(_ITEM_TAG_POOL)
    for idx in range(1, count + 1):
        category = _ITEM_CATEGORIES[(idx - 1) % category_count]
        tags_json = encode_json(
            [
                category,
                _ITEM_TAG_POOL[(idx - 1) % tag_count],
                _ITEM_TAG_POOL[(idx + 2) % tag_count],
            ]
        )
        rows.append(
            (
                idx,
                f"Item {idx:03d}",
                category,
                ((idx * 7) % 120) + 1,
                ((idx * 3) % 50) + 1,
                idx % 5 != 0,
                tags_json,
                round(3.0 + ((idx % 20) * 0.1), 1),
                10 + ((idx * 11) % 250),
            )
        )
    return rows


def seed_sqlite_world_sync(db_target: str, *, fortune_count: int = 12, item_count: int = 100) -> None:
    """Idempotently configure WAL pragmas and seed ``world``, ``fortune``, and ``items`` in SQLite."""
    is_uri = db_target.startswith("file:")
    conn = sqlite3.connect(db_target, uri=is_uri, timeout=5.0)
    try:
        is_memory = db_target == ":memory:" or "mode=memory" in db_target
        _seed_sqlite_connection_inline(
            conn,
            is_memory=is_memory,
            fortune_count=fortune_count,
            item_count=item_count,
        )
    finally:
        conn.close()


def _seed_sqlite_connection_inline(
    conn: sqlite3.Connection,
    *,
    is_memory: bool,
    fortune_count: int = 12,
    item_count: int = 100,
) -> None:
    """Idempotently configure pragmas and seed ``world``, ``fortune``, and ``items`` on an open connection."""
    if not is_memory:
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA synchronous = NORMAL")
        conn.execute("PRAGMA busy_timeout = 5000")
    conn.execute(_SQLITE_CREATE_WORLD_SQL)
    conn.execute(_SQLITE_CREATE_FORTUNE_SQL)
    conn.execute(_SQLITE_CREATE_ITEMS_SQL)
    dirty = False
    existing_world = int(conn.execute(_SQLITE_COUNT_WORLD_SQL).fetchone()[0])
    if existing_world < WORLD_ROW_COUNT:
        conn.executemany(_SQLITE_INSERT_WORLD_SQL, world_seed_rows())
        dirty = True
    existing_fortunes = int(conn.execute(_SQLITE_COUNT_FORTUNE_SQL).fetchone()[0])
    if existing_fortunes < fortune_count:
        conn.executemany(_SQLITE_INSERT_FORTUNE_SQL, fortune_seed_rows(fortune_count))
        dirty = True
    existing_items = int(conn.execute(_SQLITE_COUNT_ITEMS_SQL).fetchone()[0])
    if existing_items < item_count:
        conn.executemany(_SQLITE_INSERT_ITEMS_SQL, item_seed_rows(item_count))
        dirty = True
    if dirty:
        conn.commit()


def _seed_pg_native_sync(
    driver: SyncPostgreSQLDriver,
    *,
    fortune_count: int = 12,
    item_count: int = 100,
) -> None:
    """Create and seed PostgreSQL ``world``, ``fortune``, and ``items`` tables under an advisory lock."""
    driver.begin()
    try:
        driver.execute(_PG_ADVISORY_LOCK_SQL)
        driver.execute(_PG_CREATE_WORLD_SQL)
        driver.execute(_PG_SEED_WORLD_SQL)
        driver.execute(_PG_CREATE_FORTUNE_SQL)
        driver.execute_many(_PG_INSERT_FORTUNE_SQL, fortune_seed_rows(fortune_count))
        driver.execute(_PG_CREATE_ITEMS_SQL)
        driver.execute_many(_PG_INSERT_ITEMS_SQL, item_seed_rows(item_count))
        driver.commit()
    except BaseException:
        with contextlib.suppress(DatabaseError, RuntimeError):
            driver.rollback()
        raise


async def _seed_pg_native_async(
    driver: AsyncPostgreSQLDriver,
    *,
    fortune_count: int = 12,
    item_count: int = 100,
) -> None:
    """Asynchronously create and seed PostgreSQL ``world``, ``fortune``, and ``items`` under an advisory lock."""
    await driver.begin()
    try:
        await driver.execute(_PG_ADVISORY_LOCK_SQL)
        await driver.execute(_PG_CREATE_WORLD_SQL)
        await driver.execute(_PG_SEED_WORLD_SQL)
        await driver.execute(_PG_CREATE_FORTUNE_SQL)
        await driver.execute_many(_PG_INSERT_FORTUNE_SQL, fortune_seed_rows(fortune_count))
        await driver.execute(_PG_CREATE_ITEMS_SQL)
        await driver.execute_many(_PG_INSERT_ITEMS_SQL, item_seed_rows(item_count))
        await driver.commit()
    except BaseException:
        with contextlib.suppress(DatabaseError, RuntimeError):
            await driver.rollback()
        raise


def seed_postgres_world_sync(dsn: str, *, fortune_count: int = 12, item_count: int = 100) -> None:
    """Idempotently create and seed PostgreSQL ``world``, ``fortune``, and ``items`` via ``SyncPostgreSQLDriver``."""
    cfg = PostgreSQLConfig.from_url(dsn, min_size=1, max_size=2)
    with SyncPostgreSQLDriver(cfg) as drv:
        _seed_pg_native_sync(drv, fortune_count=fortune_count, item_count=item_count)


async def seed_postgres_world_async(dsn: str, *, fortune_count: int = 12, item_count: int = 100) -> None:
    """Idempotently create and seed PostgreSQL ``world``, ``fortune``, and ``items`` via ``AsyncPostgreSQLDriver``."""
    cfg = PostgreSQLConfig.from_url(dsn, min_size=1, max_size=2)
    async with AsyncPostgreSQLDriver(cfg) as drv:
        await _seed_pg_native_async(drv, fortune_count=fortune_count, item_count=item_count)
