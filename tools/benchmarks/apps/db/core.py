"""Shared ``WorldDriver`` protocol, DSN/row helpers, broker transport resolution, and factory."""

from __future__ import annotations

import asyncio
import os
import threading
import weakref
from collections.abc import Mapping, Sequence
from typing import Any, Final, Protocol, cast
from urllib.parse import urlsplit

from tools.benchmarks.apps._data_backend import DataBackendConfig, WorldRow
from vertebra.db.registry import DatabaseRegistry
from vertebra.extensions.broker import (
    AsyncSHMBrokerTransport,
    BrokerConfig,
    SyncSHMBrokerTransport,
)
from vertebra.utils.module_loader import ensure_module

__all__ = (
    "POSTGRES_BENCH_INSTALL_HINT",
    "WorldDriver",
    "_LoopInitLocks",
    "build_world_driver",
    "ensure_task_context",
    "is_postgres_dsn",
    "mapping_to_world_row",
    "normalize_sqlite_target",
    "require_postgres_dsn",
    "resolve_async_broker_transport",
    "resolve_benchmark_broker",
    "resolve_broker_transports",
    "resolve_sync_broker_transport",
    "tuple_to_world_row",
)

POSTGRES_BENCH_INSTALL_HINT: Final[str] = "uv sync --group postgres-bench"
_POSTGRES_SCHEMES: Final[tuple[str, ...]] = ("postgres://", "postgresql://", "postgresql+")


class WorldDriver(Protocol):
    """Protocol implemented by pluggable benchmark database drivers."""

    def fetch_world_sync(self, row_id: int) -> WorldRow:
        """Synchronously read a single World row by primary key."""
        ...

    def fetch_worlds_sync(self, row_ids: list[int]) -> list[WorldRow]:
        """Synchronously read multiple World rows in requested order."""
        ...

    def update_worlds_sync(self, updates: list[tuple[int, int]]) -> list[WorldRow]:
        """Synchronously read and update multiple World rows."""
        ...

    async def fetch_world_async(self, row_id: int) -> WorldRow:
        """Asynchronously read a single World row by primary key."""
        ...

    async def fetch_worlds_async(self, row_ids: list[int]) -> list[WorldRow]:
        """Asynchronously read multiple World rows in requested order."""
        ...

    async def update_worlds_async(self, updates: list[tuple[int, int]]) -> list[WorldRow]:
        """Asynchronously read and update multiple World rows."""
        ...

    def close(self) -> None:
        """Release synchronous resources and perform best-effort async cleanup."""
        ...

    async def aclose(self) -> None:
        """Asynchronously release pooled connections and synchronous handles."""
        ...


async def ensure_task_context() -> None:
    """Yield once when stepped synchronously outside an ``asyncio.Task`` (e.g. ``PyIter_Send``).

    Required before awaiting libraries such as SQLAlchemy ``AsyncAdaptedQueuePool`` or
    ``asyncpg`` that invoke ``asyncio.timeout()`` internally.
    """
    if asyncio.current_task() is None:
        await asyncio.sleep(0)


def is_postgres_dsn(dsn: str) -> bool:
    """Return True when ``dsn`` uses a PostgreSQL URI scheme."""
    lowered = dsn.strip().lower()
    return lowered.startswith(_POSTGRES_SCHEMES)


def require_postgres_dsn(dsn: str) -> str:
    """Validate and return a non-empty PostgreSQL DSN or raise actionable ``ValueError``."""
    cleaned = dsn.strip()
    if not cleaned:
        msg = (
            "PostgreSQL benchmark backend requires a non-empty VTB_BENCH_DB_DSN "
            "(launch local postgres:17-alpine via tools.benchmarks.fixtures.FixtureLauncher "
            "or export VTB_BENCH_DB_DSN=postgresql://postgres:bench@127.0.0.1:<port>/bench)"
        )
        raise ValueError(msg)
    return cleaned


def normalize_sqlite_target(raw_dsn: str) -> str:
    """Normalize a SQLite path or ``sqlite://`` URI while stripping accidental non-URI query params."""
    dsn = raw_dsn.strip()
    if not dsn or dsn == ":memory:":
        return ":memory:"
    if dsn.startswith("file:"):
        return dsn
    if "://" in dsn:
        parsed = urlsplit(dsn)
        raw_path = parsed.path
        if parsed.netloc == ":memory:" or (not parsed.netloc and raw_path in ("", "/", "/:memory:", ":memory:")):
            return ":memory:"
        if raw_path.startswith("//"):
            return raw_path[1:]
        if parsed.netloc:
            return f"{parsed.netloc}{raw_path}"
        return raw_path
    if "?" in dsn:
        return dsn.split("?", 1)[0]
    return dsn


class _LoopInitLocks:
    """Thread-safe registry owning per-event-loop initialization locks."""

    __slots__ = ("_locks", "guard")

    def __init__(self) -> None:
        self.guard = threading.Lock()
        self._locks: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock] = weakref.WeakKeyDictionary()

    def for_loop(self, loop: asyncio.AbstractEventLoop) -> asyncio.Lock:
        """Return the ``asyncio.Lock`` bound to ``loop``, creating one on first access."""
        with self.guard:
            lock = self._locks.get(loop)
            if lock is None:
                lock = asyncio.Lock()
                self._locks[loop] = lock
            return lock


def mapping_to_world_row(record: Mapping[str, Any]) -> WorldRow:
    """Convert a mapping row (``{"id": ..., "randomnumber": ...}``) to ``WorldRow``."""
    return WorldRow(id=int(record["id"]), randomNumber=int(record["randomnumber"]))


def tuple_to_world_row(record: Sequence[int] | None, fallback_id: int) -> WorldRow:
    """Convert a positional ``(id, randomnumber)`` row sequence to ``WorldRow``."""
    if record is None:
        return WorldRow(id=fallback_id, randomNumber=1)
    return WorldRow(id=int(record[0]), randomNumber=int(record[1]))


def _worker_broker_config(shm_name: str, *, pool_size: int) -> BrokerConfig:
    """Build a worker-role ``BrokerConfig`` aligned with ``BrokerHostHook`` env vars."""
    normalized_name = shm_name if shm_name.startswith("/") else f"/{shm_name}"
    raw_overflow = os.environ.get("VERTEBRA_BROKER_MAX_OVERFLOW", "0").strip()
    try:
        max_overflow = max(0, int(raw_overflow))
    except ValueError:
        max_overflow = 0
    return BrokerConfig(
        shm_name=normalized_name,
        role="worker",
        pool_size=max(1, pool_size),
        max_overflow=max_overflow,
        socket_path=os.environ.get("VERTEBRA_BROKER_SOCKET") or None,
        attach_secret=os.environ.get("VERTEBRA_BROKER_SECRET") or None,
    )


def resolve_sync_broker_transport(
    broker_mode: str,
    *,
    pool_size: int = 40,
) -> SyncSHMBrokerTransport | None:
    """Resolve a single sync SHM broker transport when ``broker_mode == 'shm_broker'``."""
    if broker_mode.strip().lower() != "shm_broker":
        return None
    shm_name = os.environ.get("VERTEBRA_BROKER_SHM", "").strip()
    shm_fd = os.environ.get("VERTEBRA_BROKER_SHM_FD", "").strip()
    if shm_name and not shm_fd:
        return SyncSHMBrokerTransport(_worker_broker_config(shm_name, pool_size=pool_size))
    native_broker = DatabaseRegistry.default_broker(pool_size=max(1, pool_size))
    return SyncSHMBrokerTransport(native=native_broker)


def resolve_async_broker_transport(
    broker_mode: str,
    *,
    pool_size: int = 40,
) -> AsyncSHMBrokerTransport | None:
    """Resolve a single async SHM broker transport when ``broker_mode == 'shm_broker'``."""
    if broker_mode.strip().lower() != "shm_broker":
        return None
    shm_name = os.environ.get("VERTEBRA_BROKER_SHM", "").strip()
    shm_fd = os.environ.get("VERTEBRA_BROKER_SHM_FD", "").strip()
    if shm_name and not shm_fd:
        return AsyncSHMBrokerTransport(_worker_broker_config(shm_name, pool_size=pool_size))
    native_broker = DatabaseRegistry.default_broker(pool_size=max(1, pool_size))
    return AsyncSHMBrokerTransport(native=native_broker)


def resolve_benchmark_broker(broker_mode: str, *, pool_size: int = 40) -> Any:
    """Resolve a sync-capable SHM broker handle when ``broker_mode == 'shm_broker'``."""
    if broker_mode.strip().lower() != "shm_broker":
        return None
    shm_name = os.environ.get("VERTEBRA_BROKER_SHM", "").strip()
    shm_fd = os.environ.get("VERTEBRA_BROKER_SHM_FD", "").strip()
    if shm_name and not shm_fd:
        return SyncSHMBrokerTransport(_worker_broker_config(shm_name, pool_size=pool_size))
    return DatabaseRegistry.default_broker(pool_size=max(1, pool_size))


def resolve_broker_transports(
    broker_mode: str,
    *,
    pool_size: int = 40,
) -> tuple[SyncSHMBrokerTransport | None, AsyncSHMBrokerTransport | None]:
    """Resolve paired sync and async SHM broker transports for SQLAlchemy ``SyncBrokerPool``."""
    if broker_mode.strip().lower() != "shm_broker":
        return None, None
    shm_name = os.environ.get("VERTEBRA_BROKER_SHM", "").strip()
    shm_fd = os.environ.get("VERTEBRA_BROKER_SHM_FD", "").strip()
    if shm_name and not shm_fd:
        broker_cfg = _worker_broker_config(shm_name, pool_size=pool_size)
        return SyncSHMBrokerTransport(broker_cfg), AsyncSHMBrokerTransport(broker_cfg)
    native_broker = DatabaseRegistry.default_broker(pool_size=max(1, pool_size))
    return (
        SyncSHMBrokerTransport(native=native_broker),
        AsyncSHMBrokerTransport(native=native_broker),
    )


def build_world_driver(config: DataBackendConfig, *, pool_size: int) -> WorldDriver:
    """Construct the ``WorldDriver`` matching ``config.db_backend`` and ``config.db_adapter``."""
    backend = config.db_backend.strip().lower()
    adapter = config.db_adapter.strip().lower()

    if adapter in {"sqlspec", "advanced_alchemy"}:
        orm_mod = ensure_module("tools.benchmarks.apps._db_orm_drivers")
        return cast("WorldDriver", orm_mod.build_orm_world_driver(config, pool_size=pool_size))

    if backend == "sqlite":
        if adapter == "native":
            sqlite_mod = ensure_module("tools.benchmarks.apps.db.sqlite")
            return cast("WorldDriver", sqlite_mod.SQLiteWorldDriver(config, pool_size=pool_size))
        if adapter == "stdlib":
            sqlite_mod = ensure_module("tools.benchmarks.apps.db.sqlite")
            return cast("WorldDriver", sqlite_mod.Sqlite3WorldDriver(config))
    elif backend == "postgres":
        if adapter == "native":
            postgres_mod = ensure_module("tools.benchmarks.apps.db.postgres")
            return cast("WorldDriver", postgres_mod.PostgresWorldDriver(config, pool_size=pool_size))
        if adapter == "stdlib":
            postgres_mod = ensure_module("tools.benchmarks.apps.db.postgres")
            return cast("WorldDriver", postgres_mod.PsycopgWorldDriver(config, pool_size=pool_size))

    msg = f"Unsupported db_backend/db_adapter combination: ({config.db_backend!r}, {config.db_adapter!r})"
    raise ValueError(msg)
