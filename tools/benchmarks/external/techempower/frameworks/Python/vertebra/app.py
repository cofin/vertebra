"""Standalone TechEmpower Framework Benchmarks application for Vertebra.

Implements all seven Round 23 TechEmpower routes (``/json``, ``/plaintext``,
``/db``, ``/queries``, ``/fortunes``, ``/updates``, and ``/cached-queries``)
over ``Vertebra`` with native ``vertebra-postgres`` or ``SQLSpec`` adapters,
SHM ``LeaseBroker`` support, free-threaded runtime enforcement, and a deterministic
in-memory fallback when no PostgreSQL host or DSN is configured.
"""

import asyncio
import contextlib
import html
import os
import random
import sys
import threading
import weakref
from collections.abc import AsyncGenerator, Mapping, Sequence
from typing import Any, Final
from urllib.parse import quote

import msgspec
from anyio import CancelScope

from vertebra._vertebra import Response
from vertebra.db.adapters.postgres import AsyncPostgreSQLDriver, PostgreSQLConfig
from vertebra.db.driver import DatabaseError, NotFoundError
from vertebra.db.registry import DatabaseRegistry
from vertebra.extensions.broker import AsyncBrokerTransport, BrokerConfig
from vertebra.framework.app import Vertebra
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import encode_json_bytes

__all__ = (
    "FortuneRow",
    "HelloMessage",
    "TfbConfig",
    "WorldRow",
    "app",
    "clamp_query_count",
    "create_app",
    "load_tfb_config",
    "render_fortunes_html",
)

WORLD_ROW_COUNT: Final[int] = 10_000
_TRUTHY_VALUES: Final[frozenset[str]] = frozenset({"1", "true", "yes", "on"})
_VALID_DB_ADAPTERS: Final[frozenset[str]] = frozenset({"native", "sqlspec"})
_SELECT_WORLD_SQL: Final[str] = "SELECT id, randomnumber FROM world WHERE id = $1"
_UPDATE_WORLD_SQL: Final[str] = "UPDATE world SET randomnumber = $1 WHERE id = $2"
_SELECT_FORTUNES_SQL: Final[str] = "SELECT id, message FROM fortune"
_RUNTIME_FORTUNE_MESSAGE: Final[str] = "Additional fortune added at request time."
_FORTUNES_HTML_HEAD: Final[str] = (
    "<!DOCTYPE html><html><head><title>Fortunes</title></head><body><table><tr><th>id</th><th>message</th></tr>"
)
_FORTUNES_HTML_TAIL: Final[str] = "</table></body></html>"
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


class WorldRow(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Immutable TechEmpower ``world`` row payload."""

    id: int
    randomNumber: int


class HelloMessage(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Immutable TechEmpower ``/json`` message payload."""

    message: str = "Hello, World!"


class FortuneRow(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Immutable TechEmpower ``fortune`` row payload."""

    id: int
    message: str


class TfbConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Configuration bridged from TechEmpower and Vertebra environment variables."""

    dsn: str = ""
    db_adapter: str = "native"
    broker_mode: str = "none"
    pool_size: int = 40
    strict_free_threading: bool = False
    server_header: str = "vertebra"


def _parse_bool(raw: str | None) -> bool:
    """Return True when ``raw`` represents a truthy flag value."""
    if raw is None:
        return False
    return raw.strip().lower() in _TRUTHY_VALUES


def _parse_positive_int(raw: str | None, default: int) -> int:
    """Parse a positive integer string with a bounded fallback."""
    if raw is None or not raw.strip():
        return default
    try:
        parsed = int(raw.strip())
    except ValueError:
        return default
    return max(1, parsed)


def _resolve_postgres_dsn(source: Mapping[str, str]) -> str:
    """Build a PostgreSQL DSN from ``VTB_BENCH_DB_DSN``, ``DATABASE_URL``, or ``PG*`` env vars."""
    for key in ("VTB_BENCH_DB_DSN", "DATABASE_URL"):
        explicit = source.get(key, "").strip()
        if explicit:
            return explicit
    host = source.get("PGHOST", "").strip()
    if not host:
        return ""
    port = _parse_positive_int(source.get("PGPORT"), 5432)
    user = source.get("PGUSER", "benchmarkdbuser").strip() or "benchmarkdbuser"
    password = source.get("PGPASSWORD", "benchmarkdbpass")
    database = source.get("PGDATABASE", "hello_world").strip() or "hello_world"
    return f"postgresql://{quote(user, safe='')}:{quote(password, safe='')}@{host}:{port}/{quote(database, safe='')}"


def load_tfb_config(env: Mapping[str, str] | None = None) -> TfbConfig:
    """Load standalone TFB configuration from ``PG*`` and ``VTB_BENCH_*`` environment variables.

    Args:
        env: Optional environment mapping. Defaults to ``os.environ``.

    Returns:
        Frozen ``TfbConfig`` value object.

    Raises:
        ValueError: When ``VTB_BENCH_DB_ADAPTER`` is not ``"native"`` or ``"sqlspec"``.
    """
    source = os.environ if env is None else env
    db_adapter = source.get("VTB_BENCH_DB_ADAPTER", "native").strip().lower() or "native"
    if db_adapter not in _VALID_DB_ADAPTERS:
        valid = ", ".join(sorted(_VALID_DB_ADAPTERS))
        msg = f"Unsupported VTB_BENCH_DB_ADAPTER: {db_adapter!r}; expected one of: {valid}"
        raise ValueError(msg)
    broker_mode = source.get("VTB_BENCH_BROKER_MODE", "none").strip().lower() or "none"
    budget = _parse_positive_int(
        source.get("VTB_BENCH_TOTAL_POOL_BUDGET") or source.get("VTB_BENCH_POOL_SIZE"),
        40,
    )
    strict_free_threading = _parse_bool(source.get("VERTEBRA_STRICT_FREE_THREADING"))
    if broker_mode == "shm_broker":
        pool_size = budget
    else:
        raw_bench_workers = source.get("VTB_BENCH_WORKERS", "").strip()
        raw_env_workers = source.get("VERTEBRA_WORKERS", "").strip()
        threads = _parse_positive_int(source.get("VERTEBRA_THREADS"), 1)
        if raw_bench_workers:
            loops = _parse_positive_int(raw_bench_workers, 1)
        elif raw_env_workers == "0":
            loops = threads
        else:
            workers = _parse_positive_int(raw_env_workers, 1)
            loops = workers * threads if (strict_free_threading or _is_free_threaded_runtime()) else workers
        pool_size = max(1, budget // loops)
    server_header = (
        source.get("VERTEBRA_SERVER_HEADER", "").strip()
        or source.get("VTB_BENCH_SERVER_HEADER", "").strip()
        or "vertebra"
    )
    return TfbConfig(
        dsn=_resolve_postgres_dsn(source),
        db_adapter=db_adapter,
        broker_mode=broker_mode,
        pool_size=pool_size,
        strict_free_threading=strict_free_threading,
        server_header=server_header,
    )


def clamp_query_count(raw: str | int | None, *, default: int = 1, maximum: int = 500) -> int:
    """Parse and clamp a TechEmpower ``queries`` or ``count`` parameter into ``[1, maximum]``."""
    upper = max(1, maximum)
    fallback = min(max(1, default), upper)
    if raw is None or isinstance(raw, bool):
        return fallback
    if isinstance(raw, int):
        parsed = raw
    else:
        try:
            parsed = int(raw.strip())
        except (ValueError, AttributeError):
            return fallback
    if parsed < 1:
        return 1
    if parsed > upper:
        return upper
    return parsed


def render_fortunes_html(rows: Sequence[FortuneRow]) -> bytes:
    """Append the runtime fortune, sort ordinally by message, escape HTML, and encode UTF-8."""
    all_rows = [*rows, FortuneRow(id=0, message=_RUNTIME_FORTUNE_MESSAGE)]
    all_rows.sort(key=lambda row: row.message)
    rendered_rows = "".join(
        f"<tr><td>{row.id}</td><td>{html.escape(row.message, quote=True)}</td></tr>" for row in all_rows
    )
    return f"{_FORTUNES_HTML_HEAD}{rendered_rows}{_FORTUNES_HTML_TAIL}".encode()


def _is_free_threaded_runtime() -> bool:
    """Return True when the active Python runtime executes with the GIL disabled."""
    is_gil_enabled_fn = getattr(sys, "_is_gil_enabled", None)
    return callable(is_gil_enabled_fn) and not bool(is_gil_enabled_fn())


def _assert_free_threaded_runtime(*, strict: bool) -> None:
    """Verify the GIL is disabled when ``strict`` free-threading enforcement is enabled."""
    if strict and not _is_free_threaded_runtime():
        msg = "Strict free-threaded execution requires CPython with the GIL disabled (sys._is_gil_enabled() is True)"
        raise RuntimeError(msg)


def _next_different_random_number(rng: random.Random, current: int) -> int:
    """Sample a uniform random integer in ``[1, WORLD_ROW_COUNT]`` distinct from ``current``."""
    candidate = rng.randint(1, WORLD_ROW_COUNT - 1)
    return candidate + 1 if candidate >= current else candidate


def _mapping_to_world_row(record: Mapping[str, Any]) -> WorldRow:
    """Convert a database mapping row to ``WorldRow``."""
    return WorldRow(id=int(record["id"]), randomNumber=int(record["randomnumber"]))


def _require_world_row(records: Sequence[Mapping[str, Any]], row_id: int) -> WorldRow:
    """Return the first ``world`` row from ``records`` or raise ``NotFoundError``."""
    if not records:
        msg = f"World row {row_id} not found"
        raise NotFoundError(msg)
    return _mapping_to_world_row(records[0])


def _mapping_to_fortune_row(record: Mapping[str, Any]) -> FortuneRow:
    """Convert a database mapping row to ``FortuneRow``."""
    return FortuneRow(id=int(record["id"]), message=str(record["message"]))


def _resolve_async_broker(broker_mode: str, *, pool_size: int) -> AsyncBrokerTransport | None:
    """Resolve an ``AsyncBrokerTransport`` when ``broker_mode == 'shm_broker'``."""
    if broker_mode != "shm_broker":
        return None
    raw_overflow = os.environ.get("VERTEBRA_BROKER_MAX_OVERFLOW", "0").strip()
    try:
        max_overflow = max(0, int(raw_overflow))
    except ValueError:
        max_overflow = 0
    shm_name = (
        os.environ.get("VERTEBRA_BROKER_SHM_NAME", "").strip() or os.environ.get("VERTEBRA_BROKER_SHM", "").strip()
    )
    shm_fd = os.environ.get("VERTEBRA_BROKER_SHM_FD", "").strip()
    if shm_name and not shm_fd:
        normalized_name = shm_name if shm_name.startswith("/") else f"/{shm_name}"
        broker_cfg = BrokerConfig(
            shm_name=normalized_name,
            role="worker",
            pool_size=max(1, pool_size),
            max_overflow=max_overflow,
            socket_path=os.environ.get("VERTEBRA_BROKER_SOCKET") or None,
            attach_secret=os.environ.get("VERTEBRA_BROKER_SECRET") or None,
        )
        return AsyncBrokerTransport(broker_cfg)
    native_broker = DatabaseRegistry.default_broker(pool_size=max(1, pool_size), max_overflow=max_overflow)
    return AsyncBrokerTransport(native=native_broker)


class _LoopInitLocks:
    """Thread-safe registry of per-event-loop initialization locks."""

    __slots__ = ("_locks", "guard")

    def __init__(self) -> None:
        self.guard = threading.Lock()
        self._locks: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock] = weakref.WeakKeyDictionary()

    def for_loop(self, loop: asyncio.AbstractEventLoop) -> asyncio.Lock:
        """Return the ``asyncio.Lock`` associated with ``loop``."""
        with self.guard:
            lock = self._locks.get(loop)
            if lock is None:
                lock = asyncio.Lock()
                self._locks[loop] = lock
            return lock


class _TfbRepository:
    """Dual-mode TFB data access supporting PostgreSQL (native/SQLSpec) and in-memory fallback."""

    __slots__ = (
        "_async_brokers",
        "_cache",
        "_cache_lock",
        "_db_lock",
        "_loop_locks",
        "_memory_fortunes",
        "_memory_rows",
        "_native_drivers",
        "_rng_local",
        "_sqlspec_cfgs",
        "config",
    )

    def __init__(self, config: TfbConfig) -> None:
        self.config = config
        self._db_lock = threading.Lock()
        self._cache_lock = threading.Lock()
        self._rng_local = threading.local()
        self._loop_locks = _LoopInitLocks()
        self._cache: dict[int, WorldRow] = {}
        self._memory_rows: list[int] = (
            [((idx * 1_103_515_245 + 12_345) % WORLD_ROW_COUNT) + 1 for idx in range(WORLD_ROW_COUNT)]
            if not config.dsn
            else []
        )
        self._memory_fortunes: list[FortuneRow] = (
            [FortuneRow(id=row_id, message=message) for row_id, message in _CANONICAL_FORTUNES]
            if not config.dsn
            else []
        )
        self._native_drivers: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, AsyncPostgreSQLDriver] = (
            weakref.WeakKeyDictionary()
        )
        self._sqlspec_cfgs: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, Any] = weakref.WeakKeyDictionary()
        self._async_brokers: list[AsyncBrokerTransport] = []

    def _thread_rng(self) -> random.Random:
        """Return a thread-local PRNG avoiding shared mutex contention across threads."""
        rng: random.Random | None = getattr(self._rng_local, "rng", None)
        if rng is None:
            seed = 42 ^ (threading.get_ident() & 0xFFFF_FFFF)
            rng = random.Random(seed)
            self._rng_local.rng = rng
        return rng

    def _next_world_id(self) -> int:
        """Sample a random ``world`` primary key in ``[1, WORLD_ROW_COUNT]``."""
        return self._thread_rng().randint(1, WORLD_ROW_COUNT)

    async def _ensure_native_driver(self) -> AsyncPostgreSQLDriver:
        """Lazily initialize the per-event-loop ``AsyncPostgreSQLDriver``."""
        loop = asyncio.get_running_loop()
        with self._loop_locks.guard:
            existing = self._native_drivers.get(loop)
        if existing is not None:
            return existing
        async with self._loop_locks.for_loop(loop):
            with self._loop_locks.guard:
                existing = self._native_drivers.get(loop)
            if existing is not None:
                return existing
            broker = _resolve_async_broker(self.config.broker_mode, pool_size=self.config.pool_size)
            if broker is not None:
                with self._loop_locks.guard:
                    self._async_brokers.append(broker)
            pg_config = PostgreSQLConfig.from_url(
                self.config.dsn,
                min_size=1,
                max_size=self.config.pool_size,
                broker=broker,
            )
            driver = AsyncPostgreSQLDriver(pg_config)
            await driver.connect()
            with self._loop_locks.guard:
                self._native_drivers[loop] = driver
            return driver

    async def _ensure_sqlspec_config(self) -> Any:
        """Lazily initialize the per-event-loop SQLSpec ``PostgresAsyncConfig``."""
        loop = asyncio.get_running_loop()
        with self._loop_locks.guard:
            existing = self._sqlspec_cfgs.get(loop)
        if existing is not None:
            return existing
        async with self._loop_locks.for_loop(loop):
            with self._loop_locks.guard:
                existing = self._sqlspec_cfgs.get(loop)
            if existing is not None:
                return existing
            pg_mod: Any = import_optional("vertebra.extensions.sqlspec.adapters.postgres")
            if pg_mod is None:
                msg = "vertebra.extensions.sqlspec.adapters.postgres and sqlspec are required for vertebra-sqlspec"
                raise RuntimeError(msg)
            broker = _resolve_async_broker(self.config.broker_mode, pool_size=self.config.pool_size)
            cfg = pg_mod.PostgresAsyncConfig(
                connection_config={
                    "dsn": self.config.dsn,
                    "min_size": 1,
                    "max_size": self.config.pool_size,
                },
                share_pool=self.config.broker_mode == "shm_broker",
                broker=broker,
            )
            with self._loop_locks.guard:
                if broker is not None:
                    self._async_brokers.append(broker)
                self._sqlspec_cfgs[loop] = cfg
            return cfg

    @contextlib.asynccontextmanager
    async def _checkout_native_client(self, driver: AsyncPostgreSQLDriver) -> AsyncGenerator[Any]:
        """Acquire one pooled native client and optional SHM broker lease for multi-query requests."""
        lease: Any = None
        broker = driver.config.broker
        if broker is not None:
            lease = await broker.acquire(bind_key="default")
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
                        lease.release_sync()

    async def get_world(self) -> WorldRow:
        """Fetch one random ``world`` row."""
        row_id = self._next_world_id()
        if not self.config.dsn:
            with self._db_lock:
                return WorldRow(id=row_id, randomNumber=self._memory_rows[row_id - 1])
        if self.config.db_adapter == "sqlspec":
            cfg = await self._ensure_sqlspec_config()
            async with cfg.provide_session() as session:
                rec = await session.select_one(_SELECT_WORLD_SQL, (row_id,))
            return _mapping_to_world_row(rec)
        driver = await self._ensure_native_driver()
        rec = await driver.select_one(_SELECT_WORLD_SQL, (row_id,))
        return _mapping_to_world_row(rec)

    async def get_worlds(self, count: int) -> list[WorldRow]:
        """Fetch ``count`` random ``world`` rows."""
        rng = self._thread_rng()
        row_ids = [rng.randint(1, WORLD_ROW_COUNT) for _ in range(count)]
        if not self.config.dsn:
            with self._db_lock:
                return [WorldRow(id=row_id, randomNumber=self._memory_rows[row_id - 1]) for row_id in row_ids]
        if self.config.db_adapter == "sqlspec":
            cfg = await self._ensure_sqlspec_config()
            rows: list[WorldRow] = []
            async with cfg.provide_session() as session:
                for row_id in row_ids:
                    rec = await session.select_one(_SELECT_WORLD_SQL, (row_id,))
                    rows.append(_mapping_to_world_row(rec))
            return rows
        driver = await self._ensure_native_driver()
        native_rows: list[WorldRow] = []
        async with self._checkout_native_client(driver) as client:
            for row_id in row_ids:
                recs = await client.fetch_dicts(_SELECT_WORLD_SQL, (row_id,))
                native_rows.append(_require_world_row(recs, row_id))
        return native_rows

    async def update_worlds(self, count: int) -> list[WorldRow]:
        """Read and update ``count`` distinct random ``world`` rows and refresh cached entries."""
        rng = self._thread_rng()
        row_ids = rng.sample(range(1, WORLD_ROW_COUNT + 1), count)
        updated: list[WorldRow] = []
        if not self.config.dsn:
            with self._db_lock:
                for row_id in row_ids:
                    current_value = self._memory_rows[row_id - 1]
                    new_value = _next_different_random_number(rng, current_value)
                    self._memory_rows[row_id - 1] = new_value
                    updated.append(WorldRow(id=row_id, randomNumber=new_value))
        elif self.config.db_adapter == "sqlspec":
            cfg = await self._ensure_sqlspec_config()
            sorted_row_ids = sorted(row_ids)
            async with cfg.provide_session() as session:
                for row_id in sorted_row_ids:
                    rec = await session.select_one(_SELECT_WORLD_SQL, (row_id,))
                    new_value = _next_different_random_number(rng, int(rec["randomnumber"]))
                    await session.execute(_UPDATE_WORLD_SQL, (new_value, row_id))
                    updated.append(WorldRow(id=row_id, randomNumber=new_value))
                await session.commit()
        else:
            driver = await self._ensure_native_driver()
            sorted_row_ids = sorted(row_ids)
            async with self._checkout_native_client(driver) as client:
                await client.begin()
                try:
                    for row_id in sorted_row_ids:
                        recs = await client.fetch_dicts(_SELECT_WORLD_SQL, (row_id,))
                        existing_row = _require_world_row(recs, row_id)
                        new_value = _next_different_random_number(rng, existing_row.randomNumber)
                        await client.execute_dml(_UPDATE_WORLD_SQL, (new_value, row_id))
                        updated.append(WorldRow(id=row_id, randomNumber=new_value))
                    await client.commit()
                except BaseException:
                    with CancelScope(shield=True), contextlib.suppress(DatabaseError, RuntimeError):
                        await client.rollback()
                    raise
        with self._cache_lock:
            for row in updated:
                if row.id in self._cache:
                    self._cache[row.id] = row
        return updated

    async def get_cached_worlds(self, count: int) -> list[WorldRow]:
        """Fetch ``count`` ``world`` rows backed by the in-process cache."""
        rng = self._thread_rng()
        row_ids = [rng.randint(1, WORLD_ROW_COUNT) for _ in range(count)]
        missing_ids: list[int] = []
        with self._cache_lock:
            for row_id in row_ids:
                cached = self._cache.get(row_id)
                if cached is None:
                    missing_ids.append(row_id)
        fetched_map: dict[int, WorldRow] = {}
        if missing_ids:
            unique_missing = list(dict.fromkeys(missing_ids))
            if not self.config.dsn:
                with self._db_lock:
                    for row_id in unique_missing:
                        fetched_map[row_id] = WorldRow(id=row_id, randomNumber=self._memory_rows[row_id - 1])
            elif self.config.db_adapter == "sqlspec":
                cfg = await self._ensure_sqlspec_config()
                async with cfg.provide_session() as session:
                    for row_id in unique_missing:
                        rec = await session.select_one(_SELECT_WORLD_SQL, (row_id,))
                        fetched_map[row_id] = _mapping_to_world_row(rec)
            else:
                driver = await self._ensure_native_driver()
                async with self._checkout_native_client(driver) as client:
                    for row_id in unique_missing:
                        recs = await client.fetch_dicts(_SELECT_WORLD_SQL, (row_id,))
                        fetched_map[row_id] = _require_world_row(recs, row_id)
        with self._cache_lock:
            self._cache.update(fetched_map)
            return [self._cache[row_id] for row_id in row_ids]

    async def get_fortunes(self) -> list[FortuneRow]:
        """Fetch all ``fortune`` rows."""
        if not self.config.dsn:
            with self._db_lock:
                return list(self._memory_fortunes)
        if self.config.db_adapter == "sqlspec":
            cfg = await self._ensure_sqlspec_config()
            async with cfg.provide_session() as session:
                recs = await session.select(_SELECT_FORTUNES_SQL)
            return [_mapping_to_fortune_row(rec) for rec in recs]
        driver = await self._ensure_native_driver()
        recs = await driver.select(_SELECT_FORTUNES_SQL)
        return [_mapping_to_fortune_row(rec) for rec in recs]

    async def aclose(self) -> None:
        """Close open native drivers, SQLSpec pools, and broker transports."""
        with self._loop_locks.guard:
            drivers = list(self._native_drivers.values())
            self._native_drivers.clear()
            cfgs = list(self._sqlspec_cfgs.values())
            self._sqlspec_cfgs.clear()
            brokers = list(self._async_brokers)
            self._async_brokers.clear()
        async with contextlib.AsyncExitStack() as stack:
            for broker in reversed(brokers):
                stack.push_async_callback(broker.close)
            for cfg in reversed(cfgs):
                stack.push_async_callback(cfg.close_pool)
            for driver in reversed(drivers):
                stack.push_async_callback(driver.close)


def _build_headers(content_type: str, server_header: str) -> list[tuple[str, str]]:
    """Build response header tuples with optional ``Server`` header."""
    headers: list[tuple[str, str]] = [("content-type", content_type)]
    if server_header:
        headers.append(("server", server_header))
    return headers


def create_app(config: TfbConfig | None = None) -> Vertebra:
    """Create the standalone TechEmpower ``Vertebra`` application.

    Args:
        config: Optional ``TfbConfig`` override. Reads environment variables when omitted.

    Returns:
        Configured ``Vertebra`` instance exposing all seven TechEmpower routes.
    """
    resolved_config = load_tfb_config() if config is None else config
    repo = _TfbRepository(resolved_config)
    json_headers = _build_headers("application/json", resolved_config.server_header)
    text_headers = _build_headers("text/plain", resolved_config.server_header)
    html_headers = _build_headers("text/html; charset=utf-8", resolved_config.server_header)

    application = Vertebra()

    @application.on_startup
    def _verify_free_threaded_startup() -> None:
        """Enforce GIL-disabled execution when ``VERTEBRA_STRICT_FREE_THREADING`` is active."""
        _assert_free_threaded_runtime(strict=resolved_config.strict_free_threading)

    @application.on_shutdown
    async def _shutdown_repository() -> None:
        """Close PostgreSQL pools and broker transports during worker shutdown."""
        await repo.aclose()

    @application.get("/json")
    def json_endpoint() -> Response:
        """Serialize a fresh ``HelloMessage`` JSON payload per request."""
        return Response(200, encode_json_bytes(HelloMessage()), json_headers)

    @application.get("/plaintext")
    def plaintext_endpoint() -> Response:
        """Return the TechEmpower plaintext response."""
        return Response(200, b"Hello, World!", text_headers)

    @application.get("/db")
    async def db_endpoint() -> Response:
        """Return a single randomly selected ``world`` row as JSON."""
        row = await repo.get_world()
        return Response(200, encode_json_bytes(row), json_headers)

    @application.get("/queries")
    async def queries_endpoint(queries: str | None = None) -> Response:
        """Return ``queries`` randomly selected ``world`` rows clamped to ``[1, 500]``."""
        count = clamp_query_count(queries)
        rows = await repo.get_worlds(count)
        return Response(200, encode_json_bytes(rows), json_headers)

    @application.get("/fortunes")
    async def fortunes_endpoint() -> Response:
        """Render the sorted, HTML-escaped TechEmpower Fortunes table."""
        rows = await repo.get_fortunes()
        return Response(200, render_fortunes_html(rows), html_headers)

    @application.get("/updates")
    async def updates_endpoint(queries: str | None = None) -> Response:
        """Read and update ``queries`` random ``world`` rows clamped to ``[1, 500]``."""
        count = clamp_query_count(queries)
        rows = await repo.update_worlds(count)
        return Response(200, encode_json_bytes(rows), json_headers)

    @application.get("/cached-queries")
    async def cached_queries_endpoint(count: str | None = None, queries: str | None = None) -> Response:
        """Return ``count`` cached ``world`` rows clamped to ``[1, 500]``."""
        raw_count = count if count is not None else queries
        resolved_count = clamp_query_count(raw_count)
        rows = await repo.get_cached_worlds(resolved_count)
        return Response(200, encode_json_bytes(rows), json_headers)

    return application


app: Vertebra = create_app()
