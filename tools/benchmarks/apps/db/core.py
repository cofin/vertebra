"""Shared ``WorldDriver`` protocol, DSN/row helpers, broker transport resolution, and factory."""

import asyncio
import contextlib
import logging
import os
import threading
import weakref
from collections.abc import Awaitable, Callable, Coroutine, Mapping, Sequence
from typing import Any, Final, Protocol, cast
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import msgspec

from tools.benchmarks.apps._data_backend import (
    AsyncDbItem,
    AsyncDbRating,
    DataBackendConfig,
    FortuneRow,
    WorldRow,
)
from vertebra._vertebra import LeaseBroker, NotFoundError
from vertebra.db.registry import DatabaseRegistry
from vertebra.extensions.broker import (
    AsyncBrokerTransport,
    BrokerConfig,
    SyncBrokerTransport,
)
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json

__all__ = (
    "PG_SELECT_ITEMS_DOLLAR_SQL",
    "PG_SELECT_ITEMS_PERCENT_SQL",
    "PG_SELECT_WORLD_DOLLAR_SQL",
    "PG_SELECT_WORLD_PERCENT_SQL",
    "PG_SELECT_WORLD_STRUCT_SQL",
    "PG_UPDATE_WORLD_DOLLAR_SQL",
    "PG_UPDATE_WORLD_PERCENT_SQL",
    "POSTGRES_BENCH_INSTALL_HINT",
    "SELECT_FORTUNES_SQL",
    "SQLITE_SELECT_ITEMS_SQL",
    "SQLITE_SELECT_WORLD_SQL",
    "SQLITE_SELECT_WORLD_STRUCT_SQL",
    "SQLITE_UPDATE_WORLD_SQL",
    "FlatItemRow",
    "LoopResourceCache",
    "WorldDriver",
    "aclose_loop_resources",
    "build_world_driver",
    "flat_item_to_async_db_item",
    "mapping_to_fortune_row",
    "mapping_to_item_row",
    "mapping_to_world_row",
    "normalize_sqlite_target",
    "parse_item_tags",
    "record_to_fortune_row",
    "record_to_item_row",
    "record_to_world_row",
    "require_postgres_dsn",
    "require_world_row",
    "resolve_async_broker_transport",
    "resolve_benchmark_broker",
    "resolve_broker_transports",
    "resolve_sync_broker_transport",
    "strip_shm_broker_dsn",
    "tuple_to_fortune_row",
    "tuple_to_item_row",
    "tuple_to_world_row",
)

POSTGRES_BENCH_INSTALL_HINT: Final[str] = "uv sync --group postgres-bench"
_ITEMS_COLUMNS: Final[str] = "id, name, category, price, quantity, active, tags, rating_score, rating_count"
SELECT_FORTUNES_SQL: Final[str] = "SELECT id, message FROM fortune"
SQLITE_SELECT_WORLD_SQL: Final[str] = "SELECT id, randomnumber FROM world WHERE id = ?"
SQLITE_SELECT_WORLD_STRUCT_SQL: Final[str] = 'SELECT id, randomnumber AS "randomNumber" FROM world WHERE id = ?'
SQLITE_UPDATE_WORLD_SQL: Final[str] = "UPDATE world SET randomnumber = ? WHERE id = ?"
SQLITE_SELECT_ITEMS_SQL: Final[str] = (
    f"SELECT {_ITEMS_COLUMNS} FROM items WHERE price BETWEEN ? AND ? ORDER BY id LIMIT ?"
)
PG_SELECT_WORLD_DOLLAR_SQL: Final[str] = "SELECT id, randomnumber FROM world WHERE id = $1"
PG_SELECT_WORLD_STRUCT_SQL: Final[str] = 'SELECT id, randomnumber AS "randomNumber" FROM world WHERE id = $1'
PG_UPDATE_WORLD_DOLLAR_SQL: Final[str] = "UPDATE world SET randomnumber = $1 WHERE id = $2"
PG_SELECT_ITEMS_DOLLAR_SQL: Final[str] = (
    f"SELECT {_ITEMS_COLUMNS} FROM items WHERE price BETWEEN $1 AND $2 ORDER BY id LIMIT $3"
)
PG_SELECT_WORLD_PERCENT_SQL: Final[str] = "SELECT id, randomnumber FROM world WHERE id = %s"
PG_UPDATE_WORLD_PERCENT_SQL: Final[str] = "UPDATE world SET randomnumber = %s WHERE id = %s"
PG_SELECT_ITEMS_PERCENT_SQL: Final[str] = (
    f"SELECT {_ITEMS_COLUMNS} FROM items WHERE price BETWEEN %s AND %s ORDER BY id LIMIT %s"
)
logger = logging.getLogger(__name__)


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

    def fetch_fortunes_sync(self) -> list[FortuneRow]:
        """Synchronously read all Fortune rows."""
        ...

    def query_items_sync(self, min_price: int, max_price: int, limit: int) -> list[AsyncDbItem]:
        """Synchronously query up to ``limit`` items within ``[min_price, max_price]``."""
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

    async def fetch_fortunes_async(self) -> list[FortuneRow]:
        """Asynchronously read all Fortune rows."""
        ...

    async def query_items_async(self, min_price: int, max_price: int, limit: int) -> list[AsyncDbItem]:
        """Asynchronously query up to ``limit`` items within ``[min_price, max_price]``."""
        ...

    def close(self) -> None:
        """Release synchronous resources and perform best-effort async cleanup."""
        ...

    async def aclose(self) -> None:
        """Asynchronously release pooled connections and synchronous handles."""
        ...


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


def strip_shm_broker_dsn(dsn: str) -> str:
    """Remove ``shm_broker`` query parameters from a DSN while preserving other query parameters."""
    cleaned = dsn.strip()
    if not cleaned or "?" not in cleaned:
        return cleaned
    try:
        parsed = urlsplit(cleaned)
    except ValueError:
        return cleaned
    if not parsed.query:
        return cleaned
    pairs = parse_qsl(parsed.query, keep_blank_values=True)
    filtered = [(key, value) for key, value in pairs if key.lower() != "shm_broker"]
    if len(filtered) == len(pairs):
        return cleaned
    return urlunsplit((parsed.scheme, parsed.netloc, parsed.path, urlencode(filtered), parsed.fragment))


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


class LoopResourceCache[ResourceT]:
    """Thread-safe cache owning per-event-loop resources and initialization locks."""

    __slots__ = ("_locks", "entries", "guard")

    def __init__(self) -> None:
        self.guard = threading.Lock()
        self._locks: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock] = weakref.WeakKeyDictionary()
        self.entries: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, ResourceT] = weakref.WeakKeyDictionary()

    def for_loop(self, loop: asyncio.AbstractEventLoop) -> asyncio.Lock:
        """Return the ``asyncio.Lock`` bound to ``loop``, creating one on first access."""
        with self.guard:
            lock = self._locks.get(loop)
            if lock is None:
                lock = asyncio.Lock()
                self._locks[loop] = lock
            return lock

    def get_or_create_sync(self, loop: asyncio.AbstractEventLoop, factory: Callable[[], ResourceT]) -> ResourceT:
        """Return the resource bound to ``loop``, creating it under ``guard`` on first access."""
        with self.guard:
            existing = self.entries.get(loop)
            if existing is None:
                existing = factory()
                self.entries[loop] = existing
            return existing

    async def get_or_create_async(self, factory: Callable[[], Awaitable[ResourceT]]) -> ResourceT:
        """Return the resource bound to the running loop, initializing it once per loop."""
        loop = asyncio.get_running_loop()
        with self.guard:
            existing = self.entries.get(loop)
        if existing is not None:
            return existing
        async with self.for_loop(loop):
            with self.guard:
                existing = self.entries.get(loop)
            if existing is not None:
                return existing
            resource = await factory()
            with self.guard:
                self.entries[loop] = resource
            return resource

    def drain(self) -> list[ResourceT]:
        """Snapshot and clear all cached loop-bound resources."""
        with self.guard:
            values = list(self.entries.values())
            self.entries.clear()
            return values

    def drain_items(self) -> list[tuple[asyncio.AbstractEventLoop, ResourceT]]:
        """Snapshot and clear all ``(loop, resource)`` entries."""
        with self.guard:
            items = list(self.entries.items())
            self.entries.clear()
            return items

    def clear(self) -> None:
        """Remove all cached loop-bound resources without closing them."""
        with self.guard:
            self.entries.clear()


async def aclose_loop_resources[ResourceT](
    items: Sequence[tuple[asyncio.AbstractEventLoop, ResourceT]],
    closer: Callable[[ResourceT], Coroutine[Any, Any, object]],
    *,
    current_loop: asyncio.AbstractEventLoop,
    label: str,
    timeout: float = 5.0,
) -> None:
    """Close loop-bound async resources on their owning loops without skipping later entries.

    Resources bound to ``current_loop`` are awaited directly. Resources bound to a
    different running loop are scheduled with ``asyncio.run_coroutine_threadsafe``
    and awaited up to ``timeout`` seconds. Resources whose owning loop is stopped or
    closed are skipped with a warning. Cleanup runs inside ``AsyncExitStack`` so a
    failure closing one resource never skips remaining entries.
    """
    async with contextlib.AsyncExitStack() as stack:
        for loop, resource in reversed(items):
            stack.push_async_callback(
                _aclose_single_loop_resource,
                loop,
                resource,
                closer,
                current_loop=current_loop,
                label=label,
                timeout=timeout,
            )


async def _aclose_single_loop_resource[ResourceT](
    loop: asyncio.AbstractEventLoop,
    resource: ResourceT,
    closer: Callable[[ResourceT], Coroutine[Any, Any, object]],
    *,
    current_loop: asyncio.AbstractEventLoop,
    label: str,
    timeout: float,
) -> None:
    """Close one loop-bound resource on its owning loop, logging a warning if stopped or closed."""
    if loop is current_loop and not loop.is_closed():
        await closer(resource)
        return
    if loop is not current_loop and not loop.is_closed() and loop.is_running():
        coro = closer(resource)
        try:
            future = asyncio.run_coroutine_threadsafe(coro, loop)
        except RuntimeError:
            coro.close()
            logger.warning(
                "Skipping async close for %s because its owning event loop closed before scheduling",
                label,
            )
            return
        await asyncio.wait_for(asyncio.wrap_future(future), timeout=timeout)
        return
    state = "closed" if loop.is_closed() else "not running"
    logger.warning(
        "Skipping async close for %s because its owning event loop is %s",
        label,
        state,
    )


def mapping_to_world_row(record: Mapping[str, Any]) -> WorldRow:
    """Convert a mapping row (``{"id": ..., "randomnumber": ...}``) to ``WorldRow``."""
    return WorldRow(id=int(record["id"]), randomNumber=int(record["randomnumber"]))


def tuple_to_world_row(record: Sequence[int] | None, fallback_id: int) -> WorldRow:
    """Convert a positional ``(id, randomnumber)`` row sequence to ``WorldRow``."""
    if record is None:
        return WorldRow(id=fallback_id, randomNumber=1)
    return WorldRow(id=int(record[0]), randomNumber=int(record[1]))


def parse_item_tags(raw_tags: object) -> list[str]:
    """Normalize a JSONB/JSON text payload or sequence of tags into ``list[str]``."""
    if raw_tags is None:
        return []
    if isinstance(raw_tags, (bytes, bytearray, memoryview, msgspec.Raw)):
        raw_tags = bytes(raw_tags).decode("utf-8")
    if isinstance(raw_tags, str):
        stripped = raw_tags.strip()
        if not stripped:
            return []
        decoded = decode_json(stripped)
        if isinstance(decoded, list):
            return [str(tag) for tag in decoded]
        return [str(decoded)]
    if isinstance(raw_tags, Sequence):
        return [str(tag) for tag in raw_tags]
    return [str(raw_tags)]


def mapping_to_fortune_row(record: Mapping[str, Any]) -> FortuneRow:
    """Convert a mapping row (``{"id": ..., "message": ...}``) to ``FortuneRow``."""
    return FortuneRow(id=int(record["id"]), message=str(record["message"]))


def tuple_to_fortune_row(record: Sequence[Any]) -> FortuneRow:
    """Convert a positional ``(id, message)`` row sequence to ``FortuneRow``."""
    return FortuneRow(id=int(record[0]), message=str(record[1]))


class FlatItemRow(msgspec.Struct, frozen=True):
    """Flat 9-column ``items`` row hydrated directly by native ``fetch_structs``."""

    id: int
    name: str
    category: str
    price: int
    quantity: int
    active: bool | int
    tags: list[str] | str
    rating_score: float
    rating_count: int


def flat_item_to_async_db_item(row: FlatItemRow) -> AsyncDbItem:
    """Convert a natively hydrated ``FlatItemRow`` into ``AsyncDbItem``."""
    tags = row.tags if isinstance(row.tags, list) else parse_item_tags(row.tags)
    return AsyncDbItem(
        id=row.id,
        name=row.name,
        category=row.category,
        price=row.price,
        quantity=row.quantity,
        active=bool(row.active),
        tags=tags,
        rating=AsyncDbRating(score=row.rating_score, count=row.rating_count),
    )


def mapping_to_item_row(record: Mapping[str, Any]) -> AsyncDbItem:
    """Convert a mapping row from the 9-column ``items`` table into ``AsyncDbItem``."""
    return AsyncDbItem(
        id=int(record["id"]),
        name=str(record["name"]),
        category=str(record["category"]),
        price=int(record["price"]),
        quantity=int(record["quantity"]),
        active=bool(record["active"]),
        tags=parse_item_tags(record["tags"]),
        rating=AsyncDbRating(
            score=float(record["rating_score"]),
            count=int(record["rating_count"]),
        ),
    )


def tuple_to_item_row(record: Sequence[Any]) -> AsyncDbItem:
    """Convert a 9-column positional ``items`` row sequence into ``AsyncDbItem``."""
    return AsyncDbItem(
        id=int(record[0]),
        name=str(record[1]),
        category=str(record[2]),
        price=int(record[3]),
        quantity=int(record[4]),
        active=bool(record[5]),
        tags=parse_item_tags(record[6]),
        rating=AsyncDbRating(
            score=float(record[7]),
            count=int(record[8]),
        ),
    )


def require_world_row(rows: list[WorldRow]) -> WorldRow:
    """Return the first ``WorldRow`` or raise ``NotFoundError`` when empty."""
    if not rows:
        msg = "Query returned no rows"
        raise NotFoundError(msg)
    return rows[0]


def record_to_world_row(record: Any, fallback_id: int) -> WorldRow:
    """Convert either a mapping or positional ``world`` row into ``WorldRow``."""
    if isinstance(record, Mapping):
        return mapping_to_world_row(record)
    return tuple_to_world_row(record, fallback_id)


def record_to_fortune_row(record: Any) -> FortuneRow:
    """Convert either a mapping or positional ``fortune`` row into ``FortuneRow``."""
    if isinstance(record, Mapping):
        return mapping_to_fortune_row(record)
    return tuple_to_fortune_row(record)


def record_to_item_row(record: Any) -> AsyncDbItem:
    """Convert either a mapping or positional 9-column ``items`` row into ``AsyncDbItem``."""
    if isinstance(record, Mapping):
        return mapping_to_item_row(record)
    return tuple_to_item_row(record)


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


def _resolve_broker_source(
    broker_mode: str,
    *,
    pool_size: int = 40,
) -> tuple[BrokerConfig | None, Any] | None:
    """Resolve worker ``BrokerConfig`` or process-local native broker when ``broker_mode == 'shm_broker'``."""
    if broker_mode.strip().lower() != "shm_broker":
        return None
    if os.environ.get("VERTEBRA_BROKER_SHM_FD", "").strip():
        return None, DatabaseRegistry.default_broker(pool_size=max(1, pool_size))
    legacy_shm = os.environ.get("VERTEBRA_BROKER_SHM", "").strip()
    if legacy_shm:
        return _worker_broker_config(legacy_shm, pool_size=pool_size), None
    named_shm = os.environ.get("VERTEBRA_BROKER_SHM_NAME", "").strip()
    if named_shm:
        normalized_named = named_shm if named_shm.startswith("/") else f"/{named_shm}"
        if LeaseBroker.probe_owner_pid(normalized_named) == os.getpid():
            return None, DatabaseRegistry.default_broker(pool_size=max(1, pool_size))
        return _worker_broker_config(normalized_named, pool_size=pool_size), None
    return None, DatabaseRegistry.default_broker(pool_size=max(1, pool_size))


def resolve_sync_broker_transport(
    broker_mode: str,
    *,
    pool_size: int = 40,
) -> SyncBrokerTransport | None:
    """Resolve a single sync SHM broker transport when ``broker_mode == 'shm_broker'``."""
    source = _resolve_broker_source(broker_mode, pool_size=pool_size)
    if source is None:
        return None
    broker_cfg, native_broker = source
    if broker_cfg is not None:
        return SyncBrokerTransport(broker_cfg)
    return SyncBrokerTransport(native=native_broker)


def resolve_async_broker_transport(
    broker_mode: str,
    *,
    pool_size: int = 40,
) -> AsyncBrokerTransport | None:
    """Resolve a single async SHM broker transport when ``broker_mode == 'shm_broker'``."""
    source = _resolve_broker_source(broker_mode, pool_size=pool_size)
    if source is None:
        return None
    broker_cfg, native_broker = source
    if broker_cfg is not None:
        return AsyncBrokerTransport(broker_cfg)
    return AsyncBrokerTransport(native=native_broker)


def resolve_benchmark_broker(broker_mode: str, *, pool_size: int = 40) -> Any:
    """Resolve a sync-capable SHM broker handle when ``broker_mode == 'shm_broker'``."""
    source = _resolve_broker_source(broker_mode, pool_size=pool_size)
    if source is None:
        return None
    broker_cfg, native_broker = source
    if broker_cfg is not None:
        return SyncBrokerTransport(broker_cfg)
    return native_broker


def resolve_broker_transports(
    broker_mode: str,
    *,
    pool_size: int = 40,
) -> tuple[SyncBrokerTransport | None, AsyncBrokerTransport | None]:
    """Resolve paired sync and async SHM broker transports for SQLAlchemy ``SyncBrokerPool``."""
    source = _resolve_broker_source(broker_mode, pool_size=pool_size)
    if source is None:
        return None, None
    broker_cfg, native_broker = source
    if broker_cfg is not None:
        return SyncBrokerTransport(broker_cfg), AsyncBrokerTransport(broker_cfg)
    return (
        SyncBrokerTransport(native=native_broker),
        AsyncBrokerTransport(native=native_broker),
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
        if adapter == "asyncpg":
            postgres_mod = ensure_module("tools.benchmarks.apps.db.postgres")
            return cast("WorldDriver", postgres_mod.AsyncpgWorldDriver(config, pool_size=pool_size))
        if adapter == "psycopg":
            postgres_mod = ensure_module("tools.benchmarks.apps.db.postgres")
            return cast("WorldDriver", postgres_mod.PsycopgAsyncWorldDriver(config, pool_size=pool_size))
        if adapter == "stdlib":
            postgres_mod = ensure_module("tools.benchmarks.apps.db.postgres")
            return cast("WorldDriver", postgres_mod.PsycopgWorldDriver(config, pool_size=pool_size))

    msg = f"Unsupported db_backend/db_adapter combination: ({config.db_backend!r}, {config.db_adapter!r})"
    raise ValueError(msg)
