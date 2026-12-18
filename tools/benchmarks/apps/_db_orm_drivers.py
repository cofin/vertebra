"""SQLSpec and Advanced Alchemy ``WorldDriver`` implementations for benchmark apps.

Supports both ``vertebra`` (Vertebra SQLSpec adapters and SQLAlchemy ``+vtb`` /
``+vtb_async`` dialects with ``SyncBrokerPool`` / ``AsyncBrokerPool``) and ``upstream``
(upstream ``sqlspec`` and vanilla SQLAlchemy) flavors across SQLite and PostgreSQL.
"""

import asyncio
import inspect
import logging
import threading
import weakref
from collections.abc import Callable, Mapping
from typing import Any, Final

import msgspec

from tools.benchmarks.apps._data_backend import (
    WORLD_ROW_COUNT,
    AsyncDbItem,
    AsyncDbRating,
    DataBackendConfig,
    FortuneRow,
    WorldRow,
    clamp_query_count,
)
from tools.benchmarks.apps.db.core import (
    POSTGRES_BENCH_INSTALL_HINT,
    WorldDriver,
    _LoopInitLocks,
    ensure_task_context,
    mapping_to_world_row,
    normalize_sqlite_target,
    parse_item_tags,
    record_to_fortune_row,
    record_to_item_row,
    require_postgres_dsn,
    resolve_async_broker_transport,
    resolve_benchmark_broker,
    resolve_sync_broker_transport,
    strip_shm_broker_dsn,
)
from tools.benchmarks.apps.db.seed import (
    _SQLITE_CREATE_FORTUNE_SQL,
    _SQLITE_CREATE_ITEMS_SQL,
    _SQLITE_CREATE_WORLD_SQL,
    _SQLITE_INSERT_FORTUNE_SQL,
    _SQLITE_INSERT_ITEMS_SQL,
    _SQLITE_INSERT_WORLD_SQL,
    fortune_seed_rows,
    item_seed_rows,
    seed_postgres_world_async,
    seed_postgres_world_sync,
    seed_sqlite_world_sync,
    world_seed_rows,
)
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import decode_json, encode_json

__all__ = (
    "AdvancedAlchemyWorldDriver",
    "SQLSpecWorldDriver",
    "build_orm_world_driver",
    "rewrite_sqlalchemy_url",
)

logger = logging.getLogger(__name__)


async def _invoke_close_callbacks(callbacks: list[Callable[[], Any]]) -> None:
    """Invoke close callbacks sequentially, isolating failures and re-raising the first error."""
    first_error: Exception | None = None
    for callback in callbacks:
        try:
            res = callback()
            if inspect.isawaitable(res):
                await res
        except Exception as exc:
            logger.debug("Benchmark handle close failed", exc_info=True)
            if first_error is None:
                first_error = exc
    if first_error is not None:
        raise first_error


_SQLITE_SELECT_SQL: Final[str] = "SELECT id, randomnumber FROM world WHERE id = ?"
_SQLITE_UPDATE_SQL: Final[str] = "UPDATE world SET randomnumber = ? WHERE id = ?"
_PG_SELECT_DOLLAR_SQL: Final[str] = "SELECT id, randomnumber FROM world WHERE id = $1"
_PG_UPDATE_DOLLAR_SQL: Final[str] = "UPDATE world SET randomnumber = $1 WHERE id = $2"
_PG_SELECT_PERCENT_SQL: Final[str] = "SELECT id, randomnumber FROM world WHERE id = %s"
_PG_UPDATE_PERCENT_SQL: Final[str] = "UPDATE world SET randomnumber = %s WHERE id = %s"
_SELECT_FORTUNES_SQL: Final[str] = "SELECT id, message FROM fortune"
_SQLITE_SELECT_ITEMS_SQL: Final[str] = (
    "SELECT id, name, category, price, quantity, active, tags, rating_score, rating_count "
    "FROM items WHERE price BETWEEN ? AND ? ORDER BY id LIMIT ?"
)
_PG_SELECT_ITEMS_DOLLAR_SQL: Final[str] = (
    "SELECT id, name, category, price, quantity, active, tags, rating_score, rating_count "
    "FROM items WHERE price BETWEEN $1 AND $2 ORDER BY id LIMIT $3"
)
_PG_SELECT_ITEMS_PERCENT_SQL: Final[str] = (
    "SELECT id, name, category, price, quantity, active, tags, rating_score, rating_count "
    "FROM items WHERE price BETWEEN %s AND %s ORDER BY id LIMIT %s"
)


def rewrite_sqlalchemy_url(
    backend: str,
    dsn: str,
    *,
    flavor: str,
    is_async: bool,
) -> str:
    """Rewrite a SQLite path or PostgreSQL DSN into the target SQLAlchemy dialect URL."""
    norm_backend = backend.strip().lower()
    norm_flavor = flavor.strip().lower()
    if norm_backend == "sqlite":
        target = normalize_sqlite_target(dsn)
        if norm_flavor == "vertebra":
            scheme = "sqlite+vtb_async" if is_async else "sqlite+vtb"
        else:
            scheme = "sqlite+aiosqlite" if is_async else "sqlite"
        if target == ":memory:":
            return f"{scheme}:///:memory:"
        return f"{scheme}:///{target}"

    if norm_backend == "postgres":
        cleaned = require_postgres_dsn(dsn)
        if norm_flavor != "vertebra":
            cleaned = strip_shm_broker_dsn(cleaned)
        _, remainder = cleaned.split("://", 1) if "://" in cleaned else ("postgresql", cleaned)
        if norm_flavor == "vertebra":
            scheme = "postgresql+vtb_async" if is_async else "postgresql+vtb"
        elif norm_flavor == "upstream_psycopg":
            scheme = "postgresql+psycopg"
        else:
            scheme = "postgresql+asyncpg" if is_async else "postgresql+psycopg"
        return f"{scheme}://{remainder}"

    msg = f"Unsupported SQLAlchemy backend: {backend!r}"
    raise ValueError(msg)


def _extract_count(row: Any) -> int:
    """Extract an integer count from a mapping or positional SQLSpec count row."""
    if isinstance(row, Mapping):
        return int(next(iter(row.values())))
    return int(row[0])


def _seed_sqlite_session_sqlspec_sync(session: Any) -> None:
    """Seed ``world``, ``fortune``, and ``items`` tables inside an open sync SQLSpec SQLite session."""
    session.execute(_SQLITE_CREATE_WORLD_SQL)
    session.execute(_SQLITE_CREATE_FORTUNE_SQL)
    session.execute(_SQLITE_CREATE_ITEMS_SQL)
    dirty = False
    if _extract_count(session.select_one("SELECT COUNT(*) AS cnt FROM world")) < WORLD_ROW_COUNT:
        for row_id, random_num in world_seed_rows():
            session.execute(_SQLITE_INSERT_WORLD_SQL, (row_id, random_num))
        dirty = True
    if _extract_count(session.select_one("SELECT COUNT(*) AS cnt FROM fortune")) < 12:
        for row_id, message in fortune_seed_rows():
            session.execute(_SQLITE_INSERT_FORTUNE_SQL, (row_id, message))
        dirty = True
    if _extract_count(session.select_one("SELECT COUNT(*) AS cnt FROM items")) < 100:
        for item_row in item_seed_rows():
            session.execute(_SQLITE_INSERT_ITEMS_SQL, item_row)
        dirty = True
    if dirty:
        commit_fn = getattr(session, "commit", None)
        if callable(commit_fn):
            commit_fn()


async def _seed_sqlite_session_sqlspec_async(session: Any) -> None:
    """Seed ``world``, ``fortune``, and ``items`` tables inside an open async SQLSpec SQLite session."""
    await session.execute(_SQLITE_CREATE_WORLD_SQL)
    await session.execute(_SQLITE_CREATE_FORTUNE_SQL)
    await session.execute(_SQLITE_CREATE_ITEMS_SQL)
    dirty = False
    if _extract_count(await session.select_one("SELECT COUNT(*) AS cnt FROM world")) < WORLD_ROW_COUNT:
        for row_id, random_num in world_seed_rows():
            await session.execute(_SQLITE_INSERT_WORLD_SQL, (row_id, random_num))
        dirty = True
    if _extract_count(await session.select_one("SELECT COUNT(*) AS cnt FROM fortune")) < 12:
        for row_id, message in fortune_seed_rows():
            await session.execute(_SQLITE_INSERT_FORTUNE_SQL, (row_id, message))
        dirty = True
    if _extract_count(await session.select_one("SELECT COUNT(*) AS cnt FROM items")) < 100:
        for item_row in item_seed_rows():
            await session.execute(_SQLITE_INSERT_ITEMS_SQL, item_row)
        dirty = True
    if dirty:
        commit_fn = getattr(session, "commit", None)
        if callable(commit_fn):
            result = commit_fn()
            if inspect.isawaitable(result):
                await result


class SQLSpecWorldDriver:
    """SQLSpec ``WorldDriver`` supporting ``vertebra`` and ``upstream`` SQLite/PostgreSQL adapters."""

    def __init__(self, config: DataBackendConfig, *, pool_size: int) -> None:
        if import_optional("sqlspec") is None:
            msg = "sqlspec is required when VTB_BENCH_DB_ADAPTER=sqlspec"
            raise RuntimeError(msg)

        self.config = config
        self.backend = config.db_backend.strip().lower()
        self.flavor = config.db_adapter_flavor.strip().lower()
        self.pool_size = max(1, pool_size)
        self.share_pool = config.broker_mode.strip().lower() == "shm_broker"
        self._sync_lock = threading.Lock()
        self._loop_locks = _LoopInitLocks()
        self._sync_cfg: Any = None
        self._sync_brokers: list[Any] = []
        self._async_cfgs: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, Any] = weakref.WeakKeyDictionary()
        self._async_brokers: list[Any] = []
        self._pg_seeded = False

        if self.backend == "sqlite":
            self.db_target = normalize_sqlite_target(config.db_dsn)
            self.is_memory = self.db_target == ":memory:" or "mode=memory" in self.db_target
            if not self.is_memory:
                seed_sqlite_world_sync(self.db_target)
        elif self.backend == "postgres":
            self.db_target = require_postgres_dsn(config.db_dsn)
            self.is_memory = False
        else:
            msg = f"SQLSpecWorldDriver supports sqlite or postgres (got {config.db_backend!r})"
            raise ValueError(msg)

    def _build_sync_config(self) -> Any:
        if self.backend == "sqlite":
            if self.flavor == "vertebra":
                mod = import_optional("vertebra.extensions.sqlspec.adapters.sqlite")
                if mod is None:
                    msg = "vertebra.extensions.sqlspec.adapters.sqlite is required for Vertebra SQLSpec SQLite"
                    raise RuntimeError(msg)
                return mod.SQLiteSyncConfig(
                    connection_config={"database": self.db_target},
                    share_pool=self.share_pool,
                )
            upstream_mod = import_optional("sqlspec.adapters.sqlite")
            if upstream_mod is None or not hasattr(upstream_mod, "SqliteConfig"):
                msg = "sqlspec.adapters.sqlite.SqliteConfig is required for upstream SQLSpec SQLite"
                raise RuntimeError(msg)
            return upstream_mod.SqliteConfig(connection_config={"database": self.db_target})

        if self.flavor == "vertebra":
            pg_mod = import_optional("vertebra.extensions.sqlspec.adapters.postgres")
            if pg_mod is None:
                msg = "vertebra.extensions.sqlspec.adapters.postgres is required for Vertebra SQLSpec PostgreSQL"
                raise RuntimeError(msg)
            broker = resolve_benchmark_broker(self.config.broker_mode, pool_size=self.pool_size)
            if broker is not None:
                self._sync_brokers.append(broker)
            return pg_mod.PostgresSyncConfig(
                connection_config={
                    "dsn": self.db_target,
                    "min_size": 1,
                    "max_size": self.pool_size,
                },
                share_pool=self.share_pool,
                broker=broker,
            )

        if self.flavor not in {"upstream", "upstream_asyncpg", "upstream_psycopg"}:
            msg = f"Unsupported SQLSpec db_adapter_flavor: {self.config.db_adapter_flavor!r}"
            raise ValueError(msg)

        if import_optional("psycopg") is None or import_optional("psycopg_pool") is None:
            msg = (
                "psycopg and psycopg_pool are required for upstream sync SQLSpec PostgreSQL "
                f"({POSTGRES_BENCH_INSTALL_HINT})"
            )
            raise RuntimeError(msg)
        psycopg_sqlspec = import_optional("sqlspec.adapters.psycopg")
        if psycopg_sqlspec is None or not hasattr(psycopg_sqlspec, "PsycopgSyncConfig"):
            msg = "sqlspec.adapters.psycopg.PsycopgSyncConfig is required for upstream sync SQLSpec PostgreSQL"
            raise RuntimeError(msg)
        clean_dsn = strip_shm_broker_dsn(self.db_target)
        upstream_cfg = psycopg_sqlspec.PsycopgSyncConfig(
            connection_config={"conninfo": clean_dsn, "min_size": 1, "max_size": self.pool_size}
        )
        if self.share_pool:
            sync_broker = resolve_sync_broker_transport(self.config.broker_mode, pool_size=self.pool_size)
            if sync_broker is not None:
                proxy_mod = import_optional("vertebra.extensions.sqlspec.plugin")
                if proxy_mod is None or not hasattr(proxy_mod, "ProxySyncConfig"):
                    msg = "vertebra.extensions.sqlspec.plugin.ProxySyncConfig is required for shm_broker SQLSpec"
                    raise RuntimeError(msg)
                self._sync_brokers.append(sync_broker)
                return proxy_mod.ProxySyncConfig(upstream_cfg, broker=sync_broker)
        return upstream_cfg

    def _build_async_config(self) -> Any:
        if self.backend == "sqlite":
            if self.flavor == "vertebra":
                mod = import_optional("vertebra.extensions.sqlspec.adapters.sqlite")
                if mod is None:
                    msg = "vertebra.extensions.sqlspec.adapters.sqlite is required for Vertebra SQLSpec SQLite"
                    raise RuntimeError(msg)
                return mod.SQLiteAsyncConfig(
                    connection_config={"database": self.db_target},
                    share_pool=self.share_pool,
                )
            if import_optional("aiosqlite") is None:
                msg = "aiosqlite is required for upstream async SQLSpec SQLite"
                raise RuntimeError(msg)
            aio_mod = import_optional("sqlspec.adapters.aiosqlite")
            if aio_mod is None or not hasattr(aio_mod, "AiosqliteConfig"):
                msg = "sqlspec.adapters.aiosqlite.AiosqliteConfig is required for upstream async SQLSpec SQLite"
                raise RuntimeError(msg)
            return aio_mod.AiosqliteConfig(connection_config={"database": self.db_target})

        if self.flavor == "vertebra":
            pg_mod = import_optional("vertebra.extensions.sqlspec.adapters.postgres")
            if pg_mod is None:
                msg = "vertebra.extensions.sqlspec.adapters.postgres is required for Vertebra SQLSpec PostgreSQL"
                raise RuntimeError(msg)
            async_broker = resolve_async_broker_transport(self.config.broker_mode, pool_size=self.pool_size)
            if async_broker is not None:
                with self._loop_locks.guard:
                    self._async_brokers.append(async_broker)
            return pg_mod.PostgresAsyncConfig(
                connection_config={
                    "dsn": self.db_target,
                    "min_size": 1,
                    "max_size": self.pool_size,
                },
                share_pool=self.share_pool,
                broker=async_broker,
            )

        clean_dsn = strip_shm_broker_dsn(self.db_target)
        if self.flavor == "upstream_psycopg":
            if import_optional("psycopg") is None or import_optional("psycopg_pool") is None:
                msg = (
                    "psycopg and psycopg_pool are required for upstream async SQLSpec PostgreSQL "
                    f"({POSTGRES_BENCH_INSTALL_HINT})"
                )
                raise RuntimeError(msg)
            psycopg_sqlspec = import_optional("sqlspec.adapters.psycopg")
            if psycopg_sqlspec is None or not hasattr(psycopg_sqlspec, "PsycopgAsyncConfig"):
                msg = "sqlspec.adapters.psycopg.PsycopgAsyncConfig is required for upstream async SQLSpec PostgreSQL"
                raise RuntimeError(msg)
            upstream_cfg = psycopg_sqlspec.PsycopgAsyncConfig(
                connection_config={"conninfo": clean_dsn, "min_size": 1, "max_size": self.pool_size}
            )
        elif self.flavor in {"upstream", "upstream_asyncpg"}:
            if import_optional("asyncpg") is None:
                msg = f"asyncpg is required for upstream async SQLSpec PostgreSQL ({POSTGRES_BENCH_INSTALL_HINT})"
                raise RuntimeError(msg)
            asyncpg_sqlspec = import_optional("sqlspec.adapters.asyncpg")
            if asyncpg_sqlspec is None or not hasattr(asyncpg_sqlspec, "AsyncpgConfig"):
                msg = "sqlspec.adapters.asyncpg.AsyncpgConfig is required for upstream async SQLSpec PostgreSQL"
                raise RuntimeError(msg)
            upstream_cfg = asyncpg_sqlspec.AsyncpgConfig(
                connection_config={"dsn": clean_dsn, "min_size": 1, "max_size": self.pool_size}
            )
        else:
            msg = f"Unsupported SQLSpec db_adapter_flavor: {self.config.db_adapter_flavor!r}"
            raise ValueError(msg)

        if self.share_pool:
            async_broker = resolve_async_broker_transport(self.config.broker_mode, pool_size=self.pool_size)
            if async_broker is not None:
                proxy_mod = import_optional("vertebra.extensions.sqlspec.plugin")
                if proxy_mod is None or not hasattr(proxy_mod, "ProxyAsyncConfig"):
                    msg = "vertebra.extensions.sqlspec.plugin.ProxyAsyncConfig is required for shm_broker SQLSpec"
                    raise RuntimeError(msg)
                with self._loop_locks.guard:
                    self._async_brokers.append(async_broker)
                return proxy_mod.ProxyAsyncConfig(upstream_cfg, broker=async_broker)
        return upstream_cfg

    def _ensure_sync_cfg(self) -> Any:
        with self._sync_lock:
            if self._sync_cfg is None:
                self._sync_cfg = self._build_sync_config()
            if self.backend == "postgres" and not self._pg_seeded:
                seed_postgres_world_sync(self.db_target)
                self._pg_seeded = True
            return self._sync_cfg

    async def _ensure_async_cfg(self) -> Any:
        loop = asyncio.get_running_loop()
        existing = self._async_cfgs.get(loop)
        if existing is not None:
            return existing
        async with self._loop_locks.for_loop(loop):
            existing = self._async_cfgs.get(loop)
            if existing is not None:
                return existing
            cfg = self._build_async_config()
            if self.backend == "postgres" and not self._pg_seeded:
                await seed_postgres_world_async(self.db_target)
                self._pg_seeded = True
            self._async_cfgs[loop] = cfg
            return cfg

    def _uses_percent_placeholders(self, *, is_async: bool) -> bool:
        if self.backend != "postgres":
            return False
        if self.flavor == "upstream_psycopg":
            return True
        return self.flavor in {"upstream", "upstream_asyncpg"} and not is_async

    def _select_sql(self, *, is_async: bool) -> str:
        if self.backend == "sqlite":
            return _SQLITE_SELECT_SQL
        return _PG_SELECT_PERCENT_SQL if self._uses_percent_placeholders(is_async=is_async) else _PG_SELECT_DOLLAR_SQL

    def _update_sql(self, *, is_async: bool) -> str:
        if self.backend == "sqlite":
            return _SQLITE_UPDATE_SQL
        return _PG_UPDATE_PERCENT_SQL if self._uses_percent_placeholders(is_async=is_async) else _PG_UPDATE_DOLLAR_SQL

    def _items_sql(self, *, is_async: bool) -> str:
        if self.backend == "sqlite":
            return _SQLITE_SELECT_ITEMS_SQL
        return (
            _PG_SELECT_ITEMS_PERCENT_SQL
            if self._uses_percent_placeholders(is_async=is_async)
            else _PG_SELECT_ITEMS_DOLLAR_SQL
        )

    def fetch_world_sync(self, row_id: int) -> WorldRow:
        cfg = self._ensure_sync_cfg()
        sql = self._select_sql(is_async=False)
        with cfg.provide_session() as session:
            if self.is_memory:
                _seed_sqlite_session_sqlspec_sync(session)
            rec = session.select_one(sql, row_id)
        return mapping_to_world_row(rec)

    def fetch_worlds_sync(self, row_ids: list[int]) -> list[WorldRow]:
        cfg = self._ensure_sync_cfg()
        sql = self._select_sql(is_async=False)
        with cfg.provide_session() as session:
            if self.is_memory:
                _seed_sqlite_session_sqlspec_sync(session)
            return [mapping_to_world_row(session.select_one(sql, row_id)) for row_id in row_ids]

    def update_worlds_sync(self, updates: list[tuple[int, int]]) -> list[WorldRow]:
        cfg = self._ensure_sync_cfg()
        select_sql = self._select_sql(is_async=False)
        update_sql = self._update_sql(is_async=False)
        updated: list[WorldRow] = []
        with cfg.provide_session() as session:
            if self.is_memory:
                _seed_sqlite_session_sqlspec_sync(session)
            for row_id, new_value in updates:
                _ = session.select_one(select_sql, row_id)
                session.execute(update_sql, new_value, row_id)
                updated.append(WorldRow(id=row_id, randomNumber=new_value))
            commit_fn = getattr(session, "commit", None)
            if callable(commit_fn):
                commit_fn()
        return updated

    def fetch_fortunes_sync(self) -> list[FortuneRow]:
        cfg = self._ensure_sync_cfg()
        with cfg.provide_session() as session:
            if self.is_memory:
                _seed_sqlite_session_sqlspec_sync(session)
            recs = session.select(_SELECT_FORTUNES_SQL)
        return [record_to_fortune_row(rec) for rec in recs]

    def query_items_sync(self, min_price: int, max_price: int, limit: int) -> list[AsyncDbItem]:
        resolved_limit = clamp_query_count(limit, default=50, maximum=50)
        if min_price > max_price:
            return []
        cfg = self._ensure_sync_cfg()
        sql = self._items_sql(is_async=False)
        with cfg.provide_session() as session:
            if self.is_memory:
                _seed_sqlite_session_sqlspec_sync(session)
            recs = session.select(sql, min_price, max_price, resolved_limit)
        return [record_to_item_row(rec) for rec in recs]

    async def fetch_world_async(self, row_id: int) -> WorldRow:
        if self.flavor != "vertebra":
            await ensure_task_context()
        cfg = await self._ensure_async_cfg()
        sql = self._select_sql(is_async=True)
        async with cfg.provide_session() as session:
            if self.is_memory:
                await _seed_sqlite_session_sqlspec_async(session)
            rec = await session.select_one(sql, row_id)
        return mapping_to_world_row(rec)

    async def fetch_worlds_async(self, row_ids: list[int]) -> list[WorldRow]:
        if self.flavor != "vertebra":
            await ensure_task_context()
        cfg = await self._ensure_async_cfg()
        sql = self._select_sql(is_async=True)
        rows: list[WorldRow] = []
        async with cfg.provide_session() as session:
            if self.is_memory:
                await _seed_sqlite_session_sqlspec_async(session)
            for row_id in row_ids:
                rec = await session.select_one(sql, row_id)
                rows.append(mapping_to_world_row(rec))
        return rows

    async def update_worlds_async(self, updates: list[tuple[int, int]]) -> list[WorldRow]:
        if self.flavor != "vertebra":
            await ensure_task_context()
        cfg = await self._ensure_async_cfg()
        select_sql = self._select_sql(is_async=True)
        update_sql = self._update_sql(is_async=True)
        updated: list[WorldRow] = []
        async with cfg.provide_session() as session:
            if self.is_memory:
                await _seed_sqlite_session_sqlspec_async(session)
            for row_id, new_value in updates:
                _ = await session.select_one(select_sql, row_id)
                await session.execute(update_sql, new_value, row_id)
                updated.append(WorldRow(id=row_id, randomNumber=new_value))
            commit_fn = getattr(session, "commit", None)
            if callable(commit_fn):
                res = commit_fn()
                if inspect.isawaitable(res):
                    await res
        return updated

    async def fetch_fortunes_async(self) -> list[FortuneRow]:
        if self.flavor != "vertebra":
            await ensure_task_context()
        cfg = await self._ensure_async_cfg()
        async with cfg.provide_session() as session:
            if self.is_memory:
                await _seed_sqlite_session_sqlspec_async(session)
            recs = await session.select(_SELECT_FORTUNES_SQL)
        return [record_to_fortune_row(rec) for rec in recs]

    async def query_items_async(self, min_price: int, max_price: int, limit: int) -> list[AsyncDbItem]:
        resolved_limit = clamp_query_count(limit, default=50, maximum=50)
        if min_price > max_price:
            return []
        if self.flavor != "vertebra":
            await ensure_task_context()
        cfg = await self._ensure_async_cfg()
        sql = self._items_sql(is_async=True)
        async with cfg.provide_session() as session:
            if self.is_memory:
                await _seed_sqlite_session_sqlspec_async(session)
            recs = await session.select(sql, min_price, max_price, resolved_limit)
        return [record_to_item_row(rec) for rec in recs]

    def close(self) -> None:
        with self._sync_lock:
            sync_cfg = self._sync_cfg
            self._sync_cfg = None
            sync_brokers = list(self._sync_brokers)
            self._sync_brokers.clear()
        if sync_cfg is not None:
            provider = getattr(sync_cfg, "provider", None)
            provider_close = getattr(provider, "close", None)
            if callable(provider_close):
                provider_close()
            close_pool = getattr(sync_cfg, "close_pool", None) or getattr(sync_cfg, "_close_pool", None)
            if callable(close_pool):
                close_pool()
        for broker in sync_brokers:
            close_fn = getattr(broker, "close", None)
            if callable(close_fn):
                close_fn()
        with self._loop_locks.guard:
            self._async_cfgs.clear()
            self._async_brokers.clear()

    async def aclose(self) -> None:
        with self._loop_locks.guard:
            cfgs = list(self._async_cfgs.values())
            self._async_cfgs.clear()
            async_brokers = list(self._async_brokers)
            self._async_brokers.clear()
        callbacks: list[Callable[[], Any]] = []
        for cfg in cfgs:
            provider = getattr(cfg, "provider", None)
            provider_close = getattr(provider, "close", None)
            if callable(provider_close):
                callbacks.append(provider_close)
            close_pool = getattr(cfg, "close_pool", None) or getattr(cfg, "_close_pool", None)
            if callable(close_pool):
                callbacks.append(close_pool)
        for broker in async_brokers:
            close_fn = getattr(broker, "aclose", None) or getattr(broker, "close", None)
            if callable(close_fn):
                callbacks.append(close_fn)
        callbacks.append(self.close)
        await _invoke_close_callbacks(callbacks)


class _AATypes(msgspec.Struct, frozen=True, kw_only=True):
    """Cached SQLAlchemy declarative models and Advanced Alchemy service classes."""

    base_cls: Any
    world_model_cls: Any
    fortune_model_cls: Any
    item_model_cls: Any
    world_sync_service_cls: Any
    world_async_service_cls: Any
    fortune_sync_service_cls: Any
    fortune_async_service_cls: Any
    item_sync_service_cls: Any
    item_async_service_cls: Any
    limit_offset_filter_cls: Any
    sa_mod: Any


_AA_MODEL_CACHE: dict[str, _AATypes] = {}
_AA_MODEL_LOCK = threading.Lock()


def _get_aa_types() -> _AATypes:
    """Lazily define declarative ``world``, ``fortune``, and ``items`` models and Advanced Alchemy services."""
    with _AA_MODEL_LOCK:
        cached = _AA_MODEL_CACHE.get("bundle")
        if cached is not None:
            return cached

        sa_mod = import_optional("sqlalchemy")
        sa_orm_mod = import_optional("sqlalchemy.orm")
        sa_pg_mod = import_optional("sqlalchemy.dialects.postgresql")
        aa_repo_mod = import_optional("advanced_alchemy.repository")
        aa_svc_mod = import_optional("advanced_alchemy.service")
        aa_filters_mod = import_optional("advanced_alchemy.filters")
        if sa_mod is None or sa_orm_mod is None or aa_repo_mod is None or aa_svc_mod is None or aa_filters_mod is None:
            msg = "sqlalchemy and advanced_alchemy are required when VTB_BENCH_DB_ADAPTER=advanced_alchemy"
            raise RuntimeError(msg)

        def _load_tags_impl(_self: Any, dialect: Any) -> Any:
            """Select PostgreSQL ``JSONB``, SQLite ``TEXT``, or generic ``JSON``."""
            if dialect.name == "postgresql" and sa_pg_mod is not None:
                return dialect.type_descriptor(sa_pg_mod.JSONB())
            if dialect.name == "sqlite":
                return dialect.type_descriptor(sa_mod.Text())
            return dialect.type_descriptor(sa_mod.JSON())

        def _tags_bind_param(_self: Any, value: Any, _dialect: Any) -> Any:
            """Encode Python tag sequences as JSON text without double-encoding strings."""
            if value is None or isinstance(value, str):
                return value
            if isinstance(value, msgspec.Raw):
                return bytes(value).decode("utf-8")
            return encode_json(value)

        def _tags_result_value(_self: Any, value: Any, _dialect: Any) -> Any:
            """Decode JSON text/bytes/Raw payloads while passing already-decoded lists through."""
            if value is None or isinstance(value, list):
                return value
            if isinstance(value, (bytes, bytearray, memoryview, msgspec.Raw)):
                value = bytes(value).decode("utf-8")
            if isinstance(value, str):
                stripped = value.strip()
                return decode_json(stripped) if stripped else []
            return value

        def _tags_bind_processor(self: Any, dialect: Any) -> Any:
            """Return a bind processor bypassing inner ``JSON`` double-encoding."""

            def _process(value: Any) -> Any:
                return self.process_bind_param(value, dialect)

            return _process

        def _tags_result_processor(self: Any, dialect: Any, _coltype: Any) -> Any:
            """Return a result processor tolerant of both decoded lists and raw JSON text."""

            def _process(value: Any) -> Any:
                return self.process_result_value(value, dialect)

            return _process

        item_tags_type_cls = type(
            "_ItemTagsType",
            (sa_mod.TypeDecorator,),
            {
                "__doc__": "Dialect-aware JSONB (PostgreSQL) and TEXT (SQLite) column type for ``items.tags``.",
                "impl": sa_mod.JSON,
                "cache_ok": True,
                "load_dialect_impl": _load_tags_impl,
                "process_bind_param": _tags_bind_param,
                "process_result_value": _tags_result_value,
                "bind_processor": _tags_bind_processor,
                "result_processor": _tags_result_processor,
            },
        )

        base_cls = type("_BenchWorldBase", (sa_orm_mod.DeclarativeBase,), {})
        world_model_cls = type(
            "BenchWorldModel",
            (base_cls,),
            {
                "__tablename__": "world",
                "id": sa_orm_mod.mapped_column(sa_mod.Integer, primary_key=True, autoincrement=False),
                "randomnumber": sa_orm_mod.mapped_column(sa_mod.Integer, nullable=False),
            },
        )
        fortune_model_cls = type(
            "FortuneModel",
            (base_cls,),
            {
                "__tablename__": "fortune",
                "id": sa_orm_mod.mapped_column(sa_mod.Integer, primary_key=True, autoincrement=False),
                "message": sa_orm_mod.mapped_column(sa_mod.Text, nullable=False),
            },
        )
        item_model_cls = type(
            "ItemModel",
            (base_cls,),
            {
                "__tablename__": "items",
                "id": sa_orm_mod.mapped_column(sa_mod.Integer, primary_key=True, autoincrement=False),
                "name": sa_orm_mod.mapped_column(sa_mod.Text, nullable=False),
                "category": sa_orm_mod.mapped_column(sa_mod.Text, nullable=False),
                "price": sa_orm_mod.mapped_column(sa_mod.Integer, nullable=False),
                "quantity": sa_orm_mod.mapped_column(sa_mod.Integer, nullable=False),
                "active": sa_orm_mod.mapped_column(sa_mod.Boolean, nullable=False),
                "tags": sa_orm_mod.mapped_column(item_tags_type_cls(), nullable=False),
                "rating_score": sa_orm_mod.mapped_column(sa_mod.Float, nullable=False),
                "rating_count": sa_orm_mod.mapped_column(sa_mod.Integer, nullable=False),
            },
        )

        world_sync_repo = type(
            "WorldSyncRepository", (aa_repo_mod.SQLAlchemySyncRepository,), {"model_type": world_model_cls}
        )
        world_async_repo = type(
            "WorldAsyncRepository",
            (aa_repo_mod.SQLAlchemyAsyncRepository,),
            {"model_type": world_model_cls},
        )
        fortune_sync_repo = type(
            "FortuneSyncRepository",
            (aa_repo_mod.SQLAlchemySyncRepository,),
            {"model_type": fortune_model_cls},
        )
        fortune_async_repo = type(
            "FortuneAsyncRepository",
            (aa_repo_mod.SQLAlchemyAsyncRepository,),
            {"model_type": fortune_model_cls},
        )
        item_sync_repo = type(
            "ItemSyncRepository", (aa_repo_mod.SQLAlchemySyncRepository,), {"model_type": item_model_cls}
        )
        item_async_repo = type(
            "ItemAsyncRepository",
            (aa_repo_mod.SQLAlchemyAsyncRepository,),
            {"model_type": item_model_cls},
        )

        bundle = _AATypes(
            base_cls=base_cls,
            world_model_cls=world_model_cls,
            fortune_model_cls=fortune_model_cls,
            item_model_cls=item_model_cls,
            world_sync_service_cls=type(
                "WorldSyncService",
                (aa_svc_mod.SQLAlchemySyncRepositoryService,),
                {"repository_type": world_sync_repo},
            ),
            world_async_service_cls=type(
                "WorldAsyncService",
                (aa_svc_mod.SQLAlchemyAsyncRepositoryService,),
                {"repository_type": world_async_repo},
            ),
            fortune_sync_service_cls=type(
                "FortuneSyncService",
                (aa_svc_mod.SQLAlchemySyncRepositoryService,),
                {"repository_type": fortune_sync_repo},
            ),
            fortune_async_service_cls=type(
                "FortuneAsyncService",
                (aa_svc_mod.SQLAlchemyAsyncRepositoryService,),
                {"repository_type": fortune_async_repo},
            ),
            item_sync_service_cls=type(
                "ItemSyncService",
                (aa_svc_mod.SQLAlchemySyncRepositoryService,),
                {"repository_type": item_sync_repo},
            ),
            item_async_service_cls=type(
                "ItemAsyncService",
                (aa_svc_mod.SQLAlchemyAsyncRepositoryService,),
                {"repository_type": item_async_repo},
            ),
            limit_offset_filter_cls=aa_filters_mod.LimitOffsetFilter,
            sa_mod=sa_mod,
        )
        _AA_MODEL_CACHE["bundle"] = bundle
        return bundle


def _item_model_to_row(model: Any) -> AsyncDbItem:
    """Convert an ORM ``ItemModel`` instance into ``AsyncDbItem``."""
    return AsyncDbItem(
        id=int(model.id),
        name=str(model.name),
        category=str(model.category),
        price=int(model.price),
        quantity=int(model.quantity),
        active=bool(model.active),
        tags=parse_item_tags(model.tags),
        rating=AsyncDbRating(
            score=float(model.rating_score),
            count=int(model.rating_count),
        ),
    )


class AdvancedAlchemyWorldDriver:
    """Advanced Alchemy ``WorldDriver`` supporting Vertebra ``+vtb``/``+vtb_async`` and vanilla SQLAlchemy."""

    def __init__(self, config: DataBackendConfig, *, pool_size: int) -> None:
        aa_types = _get_aa_types()
        self._base_cls = aa_types.base_cls
        self._model_cls = aa_types.world_model_cls
        self._fortune_model_cls = aa_types.fortune_model_cls
        self._item_model_cls = aa_types.item_model_cls
        self._sync_service_cls = aa_types.world_sync_service_cls
        self._async_service_cls = aa_types.world_async_service_cls
        self._fortune_sync_service_cls = aa_types.fortune_sync_service_cls
        self._fortune_async_service_cls = aa_types.fortune_async_service_cls
        self._item_sync_service_cls = aa_types.item_sync_service_cls
        self._item_async_service_cls = aa_types.item_async_service_cls
        self._limit_offset_filter_cls = aa_types.limit_offset_filter_cls
        self._sa = aa_types.sa_mod
        self.config = config
        self.backend = config.db_backend.strip().lower()
        self.flavor = config.db_adapter_flavor.strip().lower()
        self.pool_size = max(1, pool_size)
        self.use_broker_pool = self.flavor == "vertebra" and config.broker_mode.strip().lower() == "shm_broker"
        self._sync_lock = threading.Lock()
        self._loop_locks = _LoopInitLocks()
        self._sync_engine: Any = None
        self._sync_sessionmaker: Any = None
        self._sync_brokers: list[Any] = []
        self._async_engines: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, tuple[Any, Any]] = (
            weakref.WeakKeyDictionary()
        )
        self._async_brokers: list[Any] = []
        self._pg_seeded = False

        if self.backend == "sqlite":
            self.db_target = normalize_sqlite_target(config.db_dsn)
            self.is_memory = self.db_target == ":memory:" or "mode=memory" in self.db_target
            if not self.is_memory:
                seed_sqlite_world_sync(self.db_target)
        elif self.backend == "postgres":
            self.db_target = require_postgres_dsn(config.db_dsn)
            self.is_memory = False
        else:
            msg = f"AdvancedAlchemyWorldDriver supports sqlite or postgres (got {config.db_backend!r})"
            raise ValueError(msg)

        if self.flavor == "vertebra" and import_optional("vertebra.extensions.sqlalchemy") is None:
            msg = "vertebra.extensions.sqlalchemy is required for Vertebra Advanced Alchemy benchmarks"
            raise RuntimeError(msg)

    def _seed_sqlite_engine_sync(self, engine: Any) -> None:
        self._base_cls.metadata.create_all(engine)
        with engine.begin() as conn:
            existing_world = int(conn.execute(self._sa.text("SELECT COUNT(*) FROM world")).scalar_one())
            if existing_world < WORLD_ROW_COUNT:
                conn.execute(
                    self._sa.text("INSERT OR IGNORE INTO world (id, randomnumber) VALUES (:id, :rn)"),
                    [{"id": row_id, "rn": rn} for row_id, rn in world_seed_rows()],
                )
            existing_fortunes = int(conn.execute(self._sa.text("SELECT COUNT(*) FROM fortune")).scalar_one())
            if existing_fortunes < 12:
                conn.execute(
                    self._sa.text("INSERT OR IGNORE INTO fortune (id, message) VALUES (:id, :message)"),
                    [{"id": row_id, "message": message} for row_id, message in fortune_seed_rows()],
                )
            existing_items = int(conn.execute(self._sa.text("SELECT COUNT(*) FROM items")).scalar_one())
            if existing_items < 100:
                conn.execute(
                    self._sa.text(
                        "INSERT OR IGNORE INTO items "
                        "(id, name, category, price, quantity, active, tags, rating_score, rating_count) "
                        "VALUES (:id, :name, :category, :price, :quantity, :active, :tags, :rating_score, :rating_count)"
                    ),
                    [
                        {
                            "id": row[0],
                            "name": row[1],
                            "category": row[2],
                            "price": row[3],
                            "quantity": row[4],
                            "active": row[5],
                            "tags": row[6],
                            "rating_score": row[7],
                            "rating_count": row[8],
                        }
                        for row in item_seed_rows()
                    ],
                )

    async def _seed_sqlite_engine_async(self, engine: Any) -> None:
        async with engine.begin() as conn:
            await conn.run_sync(self._base_cls.metadata.create_all)
            existing_world = int((await conn.execute(self._sa.text("SELECT COUNT(*) FROM world"))).scalar_one())
            if existing_world < WORLD_ROW_COUNT:
                await conn.execute(
                    self._sa.text("INSERT OR IGNORE INTO world (id, randomnumber) VALUES (:id, :rn)"),
                    [{"id": row_id, "rn": rn} for row_id, rn in world_seed_rows()],
                )
            existing_fortunes = int((await conn.execute(self._sa.text("SELECT COUNT(*) FROM fortune"))).scalar_one())
            if existing_fortunes < 12:
                await conn.execute(
                    self._sa.text("INSERT OR IGNORE INTO fortune (id, message) VALUES (:id, :message)"),
                    [{"id": row_id, "message": message} for row_id, message in fortune_seed_rows()],
                )
            existing_items = int((await conn.execute(self._sa.text("SELECT COUNT(*) FROM items"))).scalar_one())
            if existing_items < 100:
                await conn.execute(
                    self._sa.text(
                        "INSERT OR IGNORE INTO items "
                        "(id, name, category, price, quantity, active, tags, rating_score, rating_count) "
                        "VALUES (:id, :name, :category, :price, :quantity, :active, :tags, :rating_score, :rating_count)"
                    ),
                    [
                        {
                            "id": row[0],
                            "name": row[1],
                            "category": row[2],
                            "price": row[3],
                            "quantity": row[4],
                            "active": row[5],
                            "tags": row[6],
                            "rating_score": row[7],
                            "rating_count": row[8],
                        }
                        for row in item_seed_rows()
                    ],
                )

    def _ensure_sync_sessionmaker(self) -> Any:
        with self._sync_lock:
            if self._sync_sessionmaker is not None:
                return self._sync_sessionmaker
            if self.backend == "postgres" and self.flavor != "vertebra" and import_optional("psycopg") is None:
                msg = (
                    f"psycopg is required for upstream sync Advanced Alchemy PostgreSQL ({POSTGRES_BENCH_INSTALL_HINT})"
                )
                raise RuntimeError(msg)
            sa_orm = import_optional("sqlalchemy.orm")
            assert sa_orm is not None
            url = rewrite_sqlalchemy_url(self.backend, self.db_target, flavor=self.flavor, is_async=False)
            engine_kwargs: dict[str, Any] = {}
            if self.flavor == "vertebra":
                engine_kwargs["connect_args"] = {"share_pool": False}
            if self.use_broker_pool:
                vtb_pool = import_optional("vertebra.extensions.sqlalchemy.pool")
                assert vtb_pool is not None
                sync_transport = resolve_sync_broker_transport(self.config.broker_mode, pool_size=self.pool_size)
                assert sync_transport is not None
                self._sync_brokers.append(sync_transport)
                engine_kwargs["poolclass"] = vtb_pool.SyncBrokerPool.bind_class(
                    broker=sync_transport,
                    url=url,
                )
                engine_kwargs["pool_size"] = self.pool_size
            elif not self.is_memory:
                engine_kwargs["pool_size"] = self.pool_size
            self._sync_engine = self._sa.create_engine(url, **engine_kwargs)
            if self.is_memory:
                self._seed_sqlite_engine_sync(self._sync_engine)
            elif self.backend == "postgres" and not self._pg_seeded:
                seed_postgres_world_sync(self.db_target)
                self._pg_seeded = True
            self._sync_sessionmaker = sa_orm.sessionmaker(bind=self._sync_engine, expire_on_commit=False)
            return self._sync_sessionmaker

    async def _ensure_async_sessionmaker(self) -> Any:
        loop = asyncio.get_running_loop()
        existing = self._async_engines.get(loop)
        if existing is not None:
            return existing[1]
        async with self._loop_locks.for_loop(loop):
            existing = self._async_engines.get(loop)
            if existing is not None:
                return existing[1]
            if self.backend == "sqlite" and self.flavor != "vertebra" and import_optional("aiosqlite") is None:
                msg = "aiosqlite is required for upstream async Advanced Alchemy SQLite"
                raise RuntimeError(msg)
            if self.backend == "postgres" and self.flavor == "upstream_psycopg" and import_optional("psycopg") is None:
                msg = f"psycopg is required for upstream async Advanced Alchemy PostgreSQL ({POSTGRES_BENCH_INSTALL_HINT})"
                raise RuntimeError(msg)
            if (
                self.backend == "postgres"
                and self.flavor in {"upstream", "upstream_asyncpg"}
                and import_optional("asyncpg") is None
            ):
                msg = f"asyncpg is required for upstream async Advanced Alchemy PostgreSQL ({POSTGRES_BENCH_INSTALL_HINT})"
                raise RuntimeError(msg)
            sa_async = import_optional("sqlalchemy.ext.asyncio")
            assert sa_async is not None
            url = rewrite_sqlalchemy_url(self.backend, self.db_target, flavor=self.flavor, is_async=True)
            engine_kwargs: dict[str, Any] = {}
            if self.flavor == "vertebra":
                engine_kwargs["connect_args"] = {"share_pool": False}
            if self.use_broker_pool:
                vtb_pool = import_optional("vertebra.extensions.sqlalchemy.pool")
                assert vtb_pool is not None
                async_transport = resolve_async_broker_transport(self.config.broker_mode, pool_size=self.pool_size)
                assert async_transport is not None
                with self._loop_locks.guard:
                    self._async_brokers.append(async_transport)
                engine_kwargs["poolclass"] = vtb_pool.AsyncBrokerPool.bind_class(
                    broker=async_transport,
                    url=url,
                )
                engine_kwargs["pool_size"] = self.pool_size
            elif not self.is_memory:
                engine_kwargs["pool_size"] = self.pool_size
            engine = sa_async.create_async_engine(url, **engine_kwargs)
            if self.is_memory:
                await self._seed_sqlite_engine_async(engine)
            elif self.backend == "postgres" and not self._pg_seeded:
                await seed_postgres_world_async(self.db_target)
                self._pg_seeded = True
            sessionmaker = sa_async.async_sessionmaker(bind=engine, expire_on_commit=False)
            self._async_engines[loop] = (engine, sessionmaker)
            return sessionmaker

    def fetch_world_sync(self, row_id: int) -> WorldRow:
        session_factory = self._ensure_sync_sessionmaker()
        with session_factory() as session:
            service = self._sync_service_cls(session=session)
            model = service.get(row_id)
            return WorldRow(id=int(model.id), randomNumber=int(model.randomnumber))

    def fetch_worlds_sync(self, row_ids: list[int]) -> list[WorldRow]:
        session_factory = self._ensure_sync_sessionmaker()
        with session_factory() as session:
            service = self._sync_service_cls(session=session)
            return [
                WorldRow(id=int(model.id), randomNumber=int(model.randomnumber))
                for model in (service.get(row_id) for row_id in row_ids)
            ]

    def update_worlds_sync(self, updates: list[tuple[int, int]]) -> list[WorldRow]:
        session_factory = self._ensure_sync_sessionmaker()
        updated: list[WorldRow] = []
        with session_factory() as session:
            service = self._sync_service_cls(session=session)
            for row_id, new_value in updates:
                model = service.get(row_id)
                model.randomnumber = new_value
                updated.append(WorldRow(id=row_id, randomNumber=new_value))
            session.commit()
        return updated

    def fetch_fortunes_sync(self) -> list[FortuneRow]:
        session_factory = self._ensure_sync_sessionmaker()
        with session_factory() as session:
            service = self._fortune_sync_service_cls(session=session)
            models = service.list()
            return [FortuneRow(id=int(model.id), message=str(model.message)) for model in models]

    def query_items_sync(self, min_price: int, max_price: int, limit: int) -> list[AsyncDbItem]:
        resolved_limit = clamp_query_count(limit, default=50, maximum=50)
        if min_price > max_price:
            return []
        session_factory = self._ensure_sync_sessionmaker()
        limit_filter = self._limit_offset_filter_cls(limit=resolved_limit, offset=0)
        with session_factory() as session:
            service = self._item_sync_service_cls(session=session)
            models = service.list(
                limit_filter,
                self._item_model_cls.price.between(min_price, max_price),
                order_by=[(self._item_model_cls.id, False)],
            )
            return [_item_model_to_row(model) for model in models]

    async def fetch_world_async(self, row_id: int) -> WorldRow:
        await ensure_task_context()
        session_factory = await self._ensure_async_sessionmaker()
        async with session_factory() as session:
            service = self._async_service_cls(session=session)
            model = await service.get(row_id)
            return WorldRow(id=int(model.id), randomNumber=int(model.randomnumber))

    async def fetch_worlds_async(self, row_ids: list[int]) -> list[WorldRow]:
        await ensure_task_context()
        session_factory = await self._ensure_async_sessionmaker()
        rows: list[WorldRow] = []
        async with session_factory() as session:
            service = self._async_service_cls(session=session)
            for row_id in row_ids:
                model = await service.get(row_id)
                rows.append(WorldRow(id=int(model.id), randomNumber=int(model.randomnumber)))
        return rows

    async def update_worlds_async(self, updates: list[tuple[int, int]]) -> list[WorldRow]:
        await ensure_task_context()
        session_factory = await self._ensure_async_sessionmaker()
        updated: list[WorldRow] = []
        async with session_factory() as session:
            service = self._async_service_cls(session=session)
            for row_id, new_value in updates:
                model = await service.get(row_id)
                model.randomnumber = new_value
                updated.append(WorldRow(id=row_id, randomNumber=new_value))
            await session.commit()
        return updated

    async def fetch_fortunes_async(self) -> list[FortuneRow]:
        await ensure_task_context()
        session_factory = await self._ensure_async_sessionmaker()
        async with session_factory() as session:
            service = self._fortune_async_service_cls(session=session)
            models = await service.list()
            return [FortuneRow(id=int(model.id), message=str(model.message)) for model in models]

    async def query_items_async(self, min_price: int, max_price: int, limit: int) -> list[AsyncDbItem]:
        resolved_limit = clamp_query_count(limit, default=50, maximum=50)
        if min_price > max_price:
            return []
        await ensure_task_context()
        session_factory = await self._ensure_async_sessionmaker()
        limit_filter = self._limit_offset_filter_cls(limit=resolved_limit, offset=0)
        async with session_factory() as session:
            service = self._item_async_service_cls(session=session)
            models = await service.list(
                limit_filter,
                self._item_model_cls.price.between(min_price, max_price),
                order_by=[(self._item_model_cls.id, False)],
            )
            return [_item_model_to_row(model) for model in models]

    def close(self) -> None:
        with self._sync_lock:
            sync_engine = self._sync_engine
            self._sync_engine = None
            self._sync_sessionmaker = None
            sync_brokers = list(self._sync_brokers)
            self._sync_brokers.clear()
            if sync_engine is not None:
                sync_engine.dispose()
        for broker in sync_brokers:
            close_fn = getattr(broker, "close", None)
            if callable(close_fn):
                close_fn()
        with self._loop_locks.guard:
            self._async_engines.clear()
            self._async_brokers.clear()

    async def aclose(self) -> None:
        with self._loop_locks.guard:
            entries = list(self._async_engines.values())
            self._async_engines.clear()
            async_brokers = list(self._async_brokers)
            self._async_brokers.clear()
        callbacks: list[Callable[[], Any]] = [engine.dispose for engine, _ in entries]
        for broker in async_brokers:
            close_fn = getattr(broker, "aclose", None) or getattr(broker, "close", None)
            if callable(close_fn):
                callbacks.append(close_fn)
        callbacks.append(self.close)
        await _invoke_close_callbacks(callbacks)


def build_orm_world_driver(config: DataBackendConfig, *, pool_size: int) -> WorldDriver:
    """Build the SQLSpec or Advanced Alchemy ``WorldDriver`` for ``config``."""
    adapter = config.db_adapter.strip().lower()
    if adapter == "sqlspec":
        return SQLSpecWorldDriver(config, pool_size=pool_size)
    if adapter == "advanced_alchemy":
        return AdvancedAlchemyWorldDriver(config, pool_size=pool_size)
    msg = f"Unsupported ORM db_adapter: {config.db_adapter!r}"
    raise ValueError(msg)
