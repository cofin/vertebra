"""Shared pluggable database, cache, and object storage backend for benchmark apps.

Provides matched connection pool budget parity across worker topologies,
multi-cloud object storage configuration (blocking MinIO), deterministic offline
memory and SQLite backends, real PostgreSQL and ORM/SQLSpec drivers, and
free-threaded GIL enforcement.
"""

import html
import os
import random
import sys
import tempfile
import threading
from collections.abc import Awaitable, Callable, Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, Protocol, runtime_checkable
from urllib.parse import parse_qs

import msgspec

from vertebra._vertebra import RawJsonResponse
from vertebra.storage import (
    AsyncObjectStore,
    AzureConfig,
    GCSConfig,
    LocalConfig,
    MemoryConfig,
    OCIConfig,
    R2Config,
    S3Config,
    StorageConfig,
    SyncObjectStore,
)
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import encode_json_bytes

if TYPE_CHECKING:
    from tools.benchmarks.apps.db.core import WorldDriver
    from vertebra.db.adapters.redis.driver import AsyncRedisDriver

__all__ = (
    "BINARY_MEDIA_TYPE",
    "FORBIDDEN_STORAGE_BACKENDS",
    "HEALTH_OK_PAYLOAD",
    "HTML_MEDIA_TYPE",
    "HTTP_STATUS_TEXT",
    "JSON_MEDIA_TYPE",
    "METHOD_NOT_ALLOWED_PAYLOAD",
    "NOT_FOUND_PAYLOAD",
    "OBJECT_ROUTE_PREFIX",
    "PLAINTEXT_PAYLOAD",
    "TEXT_MEDIA_TYPE",
    "VALID_DB_ADAPTERS",
    "VALID_DB_ADAPTER_FLAVORS",
    "VALID_DB_BACKENDS",
    "WORLD_ROW_COUNT",
    "AsyncDbItem",
    "AsyncDbRating",
    "AsyncDbResponse",
    "BenchHttpResponse",
    "DataBackend",
    "DataBackendConfig",
    "DataEndpointBundle",
    "FortuneRow",
    "HelloMessage",
    "ResponseFactory",
    "WorldRow",
    "assert_free_threaded_runtime",
    "build_http_headers",
    "build_http_headers_map",
    "clamp_query_count",
    "dispatch_http_async",
    "dispatch_http_sync",
    "encode_json_hello",
    "get_default_backend",
    "handle_object_async",
    "handle_object_sync",
    "load_backend_config",
    "parse_async_db_params",
    "parse_query_count",
    "render_fortunes_html",
    "resolve_pool_budget",
)

WORLD_ROW_COUNT: Final[int] = 10_000
JSON_MEDIA_TYPE: Final[str] = "application/json"
TEXT_MEDIA_TYPE: Final[str] = "text/plain"
HTML_MEDIA_TYPE: Final[str] = "text/html; charset=utf-8"
BINARY_MEDIA_TYPE: Final[str] = "application/octet-stream"
OBJECT_ROUTE_PREFIX: Final[str] = "/object/"
PLAINTEXT_PAYLOAD: Final[bytes] = b"Hello, World!"
NOT_FOUND_PAYLOAD: Final[bytes] = b"Not Found"
METHOD_NOT_ALLOWED_PAYLOAD: Final[bytes] = b"Method Not Allowed"
HEALTH_OK_PAYLOAD: Final[bytes] = b"ok"
HTTP_STATUS_TEXT: Final[dict[int, str]] = {
    200: "200 OK",
    404: "404 Not Found",
    405: "405 Method Not Allowed",
}
_MEDIA_TYPES: Final[tuple[str, ...]] = (
    JSON_MEDIA_TYPE,
    TEXT_MEDIA_TYPE,
    HTML_MEDIA_TYPE,
    BINARY_MEDIA_TYPE,
)
type ResponseFactory = Callable[[bytes, int, str], Any]
FORBIDDEN_STORAGE_BACKENDS: Final[frozenset[str]] = frozenset({"minio"})
VALID_CACHE_BACKENDS: Final[frozenset[str]] = frozenset({"memory", "redis"})
VALID_DB_BACKENDS: Final[frozenset[str]] = frozenset({"memory", "sqlite", "postgres"})
VALID_DB_ADAPTERS: Final[frozenset[str]] = frozenset(
    {"native", "asyncpg", "psycopg", "sqlspec", "advanced_alchemy", "stdlib"}
)
VALID_DB_ADAPTER_FLAVORS: Final[frozenset[str]] = frozenset(
    {"vertebra", "upstream", "upstream_asyncpg", "upstream_psycopg"}
)
_FORBIDDEN_STORAGE_ERROR: Final[str] = "MinIO is forbidden; use rustfs, floci_s3, floci_gcs, azurite, local, or memory"
_TRUTHY_VALUES: Final[frozenset[str]] = frozenset({"1", "true", "yes", "on"})
_RUNTIME_FORTUNE_MESSAGE: Final[str] = "Additional fortune added at request time."
_FORTUNES_HTML_HEAD: Final[str] = (
    "<!DOCTYPE html><html><head><title>Fortunes</title></head><body><table><tr><th>id</th><th>message</th></tr>"
)
_FORTUNES_HTML_TAIL: Final[str] = "</table></body></html>"


class WorldRow(msgspec.Struct, frozen=True, gc=False):
    """Immutable TechEmpower World table row."""

    id: int
    randomNumber: int


class HelloMessage(msgspec.Struct, frozen=True, gc=False):
    """Immutable TechEmpower JSON hello payload."""

    message: str = "Hello, World!"


class FortuneRow(msgspec.Struct, frozen=True, gc=False):
    """Immutable TechEmpower / HttpArena Fortune table row."""

    id: int
    message: str


class AsyncDbRating(msgspec.Struct, frozen=True, gc=False):
    """Nested item rating summary for ``/async-db`` benchmark responses."""

    score: float
    count: int


class AsyncDbItem(msgspec.Struct, frozen=True):
    """Immutable 9-column HttpArena ``items`` row with nested rating."""

    id: int
    name: str
    category: str
    price: int
    quantity: int
    active: bool
    tags: list[str]
    rating: AsyncDbRating


class AsyncDbResponse(msgspec.Struct, frozen=True):
    """Response envelope for the HttpArena ``/async-db`` benchmark route."""

    items: list[AsyncDbItem]
    count: int


class BenchHttpResponse(msgspec.Struct, frozen=True, gc=False):
    """Protocol-neutral HTTP response returned by shared benchmark route handlers."""

    status: int
    media_type: str
    body: bytes


class DataBackendConfig(msgspec.Struct, frozen=True, gc=False):
    """Configuration for the shared benchmark data, cache, and storage backend."""

    db_backend: str = "memory"
    db_adapter: str = "native"
    db_adapter_flavor: str = "vertebra"
    db_dsn: str = ""
    cache_backend: str = "memory"
    cache_dsn: str = ""
    storage_backend: str = "memory"
    storage_endpoint: str = ""
    storage_bucket: str = "vertebra-bench"
    storage_root: str = ""
    workers: int = 1
    broker_mode: str = "none"
    total_pool_budget: int = 40
    strict_free_threading: bool = False
    server_header: str = ""


def _parse_bool(raw: str | None) -> bool:
    """Return True when an environment flag string represents a truthy value."""
    if raw is None:
        return False
    return raw.strip().lower() in _TRUTHY_VALUES


def _parse_positive_int(raw: str | None, default: int) -> int:
    """Parse a positive integer string with a safe fallback."""
    if raw is None:
        return default
    try:
        parsed = int(raw.strip())
    except ValueError:
        return default
    return max(1, parsed)


def _validate_storage_backend(backend: str) -> str:
    """Normalize storage backend name and reject forbidden backends."""
    normalized = backend.strip().lower() or "memory"
    if normalized in FORBIDDEN_STORAGE_BACKENDS:
        raise ValueError(_FORBIDDEN_STORAGE_ERROR)
    return normalized


def _validate_db_choice(name: str, raw: str, allowed: frozenset[str], default: str) -> str:
    """Normalize and validate a database configuration selector against ``allowed``."""
    normalized = raw.strip().lower() or default
    if normalized not in allowed:
        valid = ", ".join(sorted(allowed))
        msg = f"Unsupported {name}: {raw!r}; expected one of: {valid}"
        raise ValueError(msg)
    return normalized


def load_backend_config(env: Mapping[str, str] | None = None) -> DataBackendConfig:
    """Load benchmark backend configuration from environment variables.

    Args:
        env: Optional mapping of environment variables. Defaults to ``os.environ``.

    Returns:
        Frozen ``DataBackendConfig`` populated from ``VTB_BENCH_*`` and
        ``VERTEBRA_STRICT_FREE_THREADING``.

    Raises:
        ValueError: If storage or database backend selectors are invalid or forbidden.
    """
    source = os.environ if env is None else env
    storage_backend = _validate_storage_backend(source.get("VTB_BENCH_STORAGE_BACKEND", "memory"))
    db_backend = _validate_db_choice(
        "db_backend", source.get("VTB_BENCH_DB_BACKEND", "memory"), VALID_DB_BACKENDS, "memory"
    )
    db_adapter = _validate_db_choice(
        "db_adapter", source.get("VTB_BENCH_DB_ADAPTER", "native"), VALID_DB_ADAPTERS, "native"
    )
    db_adapter_flavor = _validate_db_choice(
        "db_adapter_flavor",
        source.get("VTB_BENCH_DB_ADAPTER_FLAVOR", "vertebra"),
        VALID_DB_ADAPTER_FLAVORS,
        "vertebra",
    )
    cache_backend = _validate_db_choice(
        "cache_backend", source.get("VTB_BENCH_CACHE_BACKEND", "memory"), VALID_CACHE_BACKENDS, "memory"
    )
    broker_mode = source.get("VTB_BENCH_BROKER_MODE", "none").strip().lower() or "none"
    return DataBackendConfig(
        db_backend=db_backend,
        db_adapter=db_adapter,
        db_adapter_flavor=db_adapter_flavor,
        db_dsn=source.get("VTB_BENCH_DB_DSN", "").strip(),
        cache_backend=cache_backend,
        cache_dsn=source.get("VTB_BENCH_CACHE_DSN", "").strip(),
        storage_backend=storage_backend,
        storage_endpoint=source.get("VTB_BENCH_STORAGE_ENDPOINT", "").strip(),
        storage_bucket=source.get("VTB_BENCH_STORAGE_BUCKET", "vertebra-bench").strip() or "vertebra-bench",
        storage_root=source.get("VTB_BENCH_STORAGE_ROOT", "").strip(),
        workers=_parse_positive_int(source.get("VTB_BENCH_WORKERS"), 1),
        broker_mode=broker_mode,
        total_pool_budget=_parse_positive_int(source.get("VTB_BENCH_TOTAL_POOL_BUDGET"), 40),
        strict_free_threading=_parse_bool(source.get("VERTEBRA_STRICT_FREE_THREADING")),
        server_header=source.get("VTB_BENCH_SERVER_HEADER", "").strip(),
    )


def encode_json_hello() -> bytes:
    """Serialize a fresh ``HelloMessage`` payload per request for benchmark compliance."""
    return encode_json_bytes(HelloMessage())


def render_fortunes_html(rows: Sequence[FortuneRow]) -> bytes:
    """Append the runtime fortune, sort ordinally by message, escape HTML, and encode UTF-8."""
    all_rows = [*rows, FortuneRow(id=0, message=_RUNTIME_FORTUNE_MESSAGE)]
    all_rows.sort(key=lambda row: row.message)
    rendered_rows = "".join(
        f"<tr><td>{row.id}</td><td>{html.escape(row.message, quote=True)}</td></tr>" for row in all_rows
    )
    return f"{_FORTUNES_HTML_HEAD}{rendered_rows}{_FORTUNES_HTML_TAIL}".encode()


def resolve_pool_budget(workers: int, broker_mode: str, total_budget: int = 40) -> int:
    """Compute per-process connection pool size preserving total cluster budget parity.

    Args:
        workers: Number of worker processes.
        broker_mode: Pooling topology (``"shm_broker"``, ``"per_worker"``, or ``"none"``).
        total_budget: Total target connection budget across all workers.

    Returns:
        Connection pool size for the current process.
    """
    budget = max(1, total_budget)
    if broker_mode.strip().lower() == "shm_broker":
        return budget
    return max(1, budget // max(1, workers))


def clamp_query_count(raw: str | int | None, *, default: int = 1, maximum: int = 500) -> int:
    """Parse a TechEmpower query count parameter and clamp it to ``[1, maximum]``.

    Args:
        raw: Raw query parameter value from HTTP request or caller.
        default: Fallback value when ``raw`` is missing or invalid.
        maximum: Inclusive upper bound for the returned count.

    Returns:
        Clamped integer within ``[1, maximum]``.
    """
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


def _decode_query_params(raw_query_string: bytes | bytearray | str) -> dict[str, list[str]]:
    """Decode an ASGI, RSGI, or WSGI query string into a mapping of query parameter lists."""
    query_string = (
        raw_query_string.decode("latin-1")
        if isinstance(raw_query_string, (bytes, bytearray))
        else str(raw_query_string)
    )
    return parse_qs(query_string) if query_string else {}


def _parse_int_param(raw: str | None, default: int) -> int:
    """Parse an integer query parameter with safe fallback."""
    if raw is None or raw.strip() == "":
        return default
    try:
        return int(raw.strip())
    except ValueError:
        return default


def parse_query_count(raw_query_string: bytes | bytearray | str, key: str) -> int:
    """Extract and clamp a TechEmpower count parameter from a raw query string."""
    if not raw_query_string:
        return 1
    values = _decode_query_params(raw_query_string).get(key)
    return clamp_query_count(values[0] if values else None)


def parse_async_db_params(
    raw_query_string: bytes | bytearray | str | None = None,
    *,
    min_value: str | None = None,
    max_value: str | None = None,
    min_price: str | None = None,
    max_price: str | None = None,
    limit: str | None = None,
) -> tuple[int, int, int]:
    """Extract ``min``, ``max``, and clamped ``limit`` parameters for ``/async-db``."""
    if raw_query_string is not None:
        if not raw_query_string:
            return 0, 10_000, 50
        params = _decode_query_params(raw_query_string)
        min_values = params.get("min") or params.get("min_price")
        max_values = params.get("max") or params.get("max_price")
        limit_values = params.get("limit")
        raw_min = min_values[0] if min_values else None
        raw_max = max_values[0] if max_values else None
        raw_limit = limit_values[0] if limit_values else None
    else:
        raw_min = min_value if min_value is not None and min_value.strip() != "" else min_price
        raw_max = max_value if max_value is not None and max_value.strip() != "" else max_price
        raw_limit = limit
    return (
        _parse_int_param(raw_min, 0),
        _parse_int_param(raw_max, 10_000),
        clamp_query_count(raw_limit, default=50, maximum=50),
    )


def assert_free_threaded_runtime(*, strict: bool | None = None) -> bool:
    """Verify whether CPython is running with the GIL disabled.

    Args:
        strict: When True, raise ``RuntimeError`` if the GIL is enabled.
            When None, falls back to ``VERTEBRA_STRICT_FREE_THREADING``.

    Returns:
        True when the GIL is disabled, False otherwise.

    Raises:
        RuntimeError: If strict enforcement is active and the GIL is enabled.
    """
    is_gil_enabled_fn = getattr(sys, "_is_gil_enabled", None)
    gil_enabled = bool(is_gil_enabled_fn()) if callable(is_gil_enabled_fn) else True
    enforce_strict = _parse_bool(os.environ.get("VERTEBRA_STRICT_FREE_THREADING")) if strict is None else strict
    if gil_enabled and enforce_strict:
        msg = (
            "Free-threaded benchmark execution requires CPython with the GIL disabled "
            "(sys._is_gil_enabled() returned True while strict free-threading is enabled)"
        )
        raise RuntimeError(msg)
    return not gil_enabled


@runtime_checkable
class _JsonItemsCapable(Protocol):
    """Optional driver capability exposing direct native ``fetch_json_bytes`` item queries."""

    async def query_items_json_bytes_async(self, min_price: int, max_price: int, limit: int) -> RawJsonResponse:
        """Fetch filtered ``items`` directly as a native ``RawJsonResponse``."""
        ...


class DataBackend:
    """Thread-safe pluggable data, cache, and object storage backend for benchmark apps."""

    __slots__ = (
        "_async_store",
        "_cache",
        "_cache_lock",
        "_db_lock",
        "_driver",
        "_kv_cache",
        "_memory_fortunes",
        "_memory_items",
        "_memory_rows",
        "_redis_driver",
        "_rng_local",
        "_store_lock",
        "_sync_store",
        "config",
    )

    def __init__(self, config: DataBackendConfig | None = None) -> None:
        """Initialize the benchmark backend from an explicit or environment config."""
        resolved = load_backend_config() if config is None else config
        _validate_storage_backend(resolved.storage_backend)
        _validate_db_choice("db_backend", resolved.db_backend, VALID_DB_BACKENDS, "memory")
        _validate_db_choice("db_adapter", resolved.db_adapter, VALID_DB_ADAPTERS, "native")
        _validate_db_choice("db_adapter_flavor", resolved.db_adapter_flavor, VALID_DB_ADAPTER_FLAVORS, "vertebra")
        _validate_db_choice("cache_backend", resolved.cache_backend, VALID_CACHE_BACKENDS, "memory")
        self.config: DataBackendConfig = resolved
        self._db_lock = threading.Lock()
        self._cache_lock = threading.Lock()
        self._store_lock = threading.Lock()
        self._rng_local = threading.local()
        self._cache: dict[int, WorldRow] = {}
        self._kv_cache: dict[str, bytes] = {}
        self._memory_rows: list[int] = []
        self._memory_fortunes: list[FortuneRow] = []
        self._memory_items: list[AsyncDbItem] = []
        self._driver: WorldDriver | None = None
        self._redis_driver: AsyncRedisDriver | None = None
        self._sync_store: SyncObjectStore | None = None
        self._async_store: AsyncObjectStore | None = None
        self._init_database()

    def _init_database(self) -> None:
        """Initialize the configured database store with ``world``, ``fortune``, and ``items`` data."""
        backend = self.config.db_backend.strip().lower() or "memory"
        if backend == "memory":
            self._memory_rows = [
                ((idx * 1_103_515_245 + 12_345) % WORLD_ROW_COUNT) + 1 for idx in range(WORLD_ROW_COUNT)
            ]
            seed_mod = ensure_module("tools.benchmarks.apps.db.seed")
            core_mod = ensure_module("tools.benchmarks.apps.db.core")
            self._memory_fortunes = [
                FortuneRow(id=row_id, message=message) for row_id, message in seed_mod.fortune_seed_rows(12)
            ]
            self._memory_items = [core_mod.tuple_to_item_row(row) for row in seed_mod.item_seed_rows(100)]
            return
        db_core = ensure_module("tools.benchmarks.apps.db.core")
        self._driver = db_core.build_world_driver(self.config, pool_size=self.pool_size)

    @property
    def pool_size(self) -> int:
        """Return the resolved per-process connection pool size."""
        return resolve_pool_budget(
            self.config.workers,
            self.config.broker_mode,
            self.config.total_pool_budget,
        )

    def _thread_rng(self) -> random.Random:
        """Return a thread-local deterministic PRNG avoiding shared mutex contention."""
        rng: random.Random | None = getattr(self._rng_local, "rng", None)
        if rng is None:
            seed = 42 ^ (threading.get_ident() & 0xFFFF_FFFF)
            rng = random.Random(seed)
            self._rng_local.rng = rng
        return rng

    def build_storage_config(self) -> StorageConfig:
        """Build the Vertebra ``StorageConfig`` matching ``self.config.storage_backend``.

        Returns:
            Provider-specific ``StorageConfig`` struct.

        Raises:
            ValueError: If the configured storage backend is forbidden or unsupported.
        """
        backend = _validate_storage_backend(self.config.storage_backend)
        bucket = self.config.storage_bucket or "vertebra-bench"
        endpoint = self.config.storage_endpoint
        access_key = os.environ.get("AWS_ACCESS_KEY_ID", "test-token-placeholder")
        secret_key = os.environ.get("AWS_SECRET_ACCESS_KEY", "test-token-placeholder")

        if backend == "memory":
            return MemoryConfig(namespace=bucket)
        if backend == "local":
            root = self.config.storage_root or str(Path(tempfile.gettempdir()) / "vertebra-bench-storage")
            return LocalConfig(root=root, create_dirs=True)
        if backend == "rustfs":
            return S3Config(
                bucket=bucket,
                region="us-east-1",
                endpoint=endpoint or "http://127.0.0.1:9000",
                access_key_id=access_key,
                secret_access_key=secret_key,
                allow_http=True,
            )
        if backend in {"floci_s3", "floci_aws"}:
            return S3Config(
                bucket=bucket,
                region="us-east-1",
                endpoint=endpoint or "http://127.0.0.1:4566",
                access_key_id=access_key,
                secret_access_key=secret_key,
                allow_http=True,
            )
        if backend == "floci_gcs":
            return GCSConfig(
                bucket=bucket,
                endpoint=endpoint or "http://127.0.0.1:4566",
                allow_http=True,
                skip_signature=True,
            )
        if backend == "floci_oci":
            return OCIConfig(
                bucket=bucket,
                namespace="vertebra",
                endpoint=endpoint or "http://127.0.0.1:4566",
            )
        if backend in {"r2", "floci_r2"}:
            return R2Config(
                bucket=bucket,
                account_id="0" * 32,
                endpoint=endpoint or "http://127.0.0.1:4566",
                access_key_id=access_key,
                secret_access_key=secret_key,
                allow_http=True,
            )
        if backend == "azurite":
            azure_key = os.environ.get("AZURE_STORAGE_KEY", "test-token-placeholder")
            return AzureConfig(
                container=bucket,
                account="devstoreaccount1",
                access_key=azure_key,
                endpoint=endpoint or None,
                use_emulator=not bool(endpoint),
            )
        msg = f"Unsupported storage backend: {backend!r}"
        raise ValueError(msg)

    def _ensure_stores(self) -> tuple[SyncObjectStore, AsyncObjectStore]:
        """Lazily initialize paired sync and async object stores sharing one backend."""
        with self._store_lock:
            if self._sync_store is None:
                self._sync_store = SyncObjectStore(self.build_storage_config())
                self._async_store = self._sync_store.to_async()
            assert self._async_store is not None
            return self._sync_store, self._async_store

    def next_world_id(self) -> int:
        """Select a random World row ID in ``[1, WORLD_ROW_COUNT]``."""
        return self._thread_rng().randint(1, WORLD_ROW_COUNT)

    def get_world_sync(self) -> WorldRow:
        """Synchronously fetch a single random World row."""
        row_id = self.next_world_id()
        if self._driver is not None:
            return self._driver.fetch_world_sync(row_id)
        with self._db_lock:
            return WorldRow(id=row_id, randomNumber=self._memory_rows[row_id - 1])

    def get_worlds_sync(self, count: int) -> list[WorldRow]:
        """Synchronously fetch ``count`` random World rows."""
        resolved_count = clamp_query_count(count)
        rng = self._thread_rng()
        row_ids = [rng.randint(1, WORLD_ROW_COUNT) for _ in range(resolved_count)]
        if self._driver is not None:
            return self._driver.fetch_worlds_sync(row_ids)
        with self._db_lock:
            return [WorldRow(id=row_id, randomNumber=self._memory_rows[row_id - 1]) for row_id in row_ids]

    def update_worlds_sync(self, count: int) -> list[WorldRow]:
        """Synchronously read and update ``count`` random World rows."""
        resolved_count = clamp_query_count(count)
        rng = self._thread_rng()
        updates = [(rng.randint(1, WORLD_ROW_COUNT), rng.randint(1, WORLD_ROW_COUNT)) for _ in range(resolved_count)]
        if self._driver is not None:
            updated = self._driver.update_worlds_sync(updates)
        else:
            updated = []
            with self._db_lock:
                for row_id, new_value in updates:
                    self._memory_rows[row_id - 1] = new_value
                    updated.append(WorldRow(id=row_id, randomNumber=new_value))
        with self._cache_lock:
            for row in updated:
                if row.id in self._cache:
                    self._cache[row.id] = row
        return updated

    def get_cached_worlds_sync(self, count: int) -> list[WorldRow]:
        """Synchronously fetch ``count`` World rows using the process-local cache."""
        resolved_count = clamp_query_count(count)
        rng = self._thread_rng()
        row_ids = [rng.randint(1, WORLD_ROW_COUNT) for _ in range(resolved_count)]
        results: list[WorldRow] = []
        for row_id in row_ids:
            with self._cache_lock:
                cached = self._cache.get(row_id)
            if cached is not None:
                results.append(cached)
                continue
            if self._driver is not None:
                fetched = self._driver.fetch_world_sync(row_id)
            else:
                with self._db_lock:
                    fetched = WorldRow(id=row_id, randomNumber=self._memory_rows[row_id - 1])
            with self._cache_lock:
                self._cache[row_id] = fetched
            results.append(fetched)
        return results

    def get_fortunes_sync(self) -> list[FortuneRow]:
        """Synchronously fetch all Fortune rows."""
        if self._driver is not None:
            return self._driver.fetch_fortunes_sync()
        with self._db_lock:
            return list(self._memory_fortunes)

    def query_items_sync(self, min_price: int = 0, max_price: int = 10_000, limit: int = 50) -> list[AsyncDbItem]:
        """Synchronously query up to ``limit`` items within ``[min_price, max_price]``."""
        resolved_limit = clamp_query_count(limit, default=50, maximum=50)
        if min_price > max_price:
            return []
        if self._driver is not None:
            return self._driver.query_items_sync(min_price, max_price, resolved_limit)
        with self._db_lock:
            return [item for item in self._memory_items if min_price <= item.price <= max_price][:resolved_limit]

    def get_object_sync(self, key: str) -> bytes | None:
        """Synchronously read an object payload by key, returning None when absent."""
        sync_store, _ = self._ensure_stores()
        try:
            return sync_store.get(key)
        except (FileNotFoundError, KeyError):
            return None

    def put_object_sync(self, key: str, data: bytes) -> int:
        """Synchronously store an object payload and return the written byte count."""
        sync_store, _ = self._ensure_stores()
        result = sync_store.put(key, data)
        return int(result.size)

    async def get_world(self) -> WorldRow:
        """Asynchronously fetch a single random World row."""
        if self._driver is not None:
            return await self._driver.fetch_world_async(self.next_world_id())
        return self.get_world_sync()

    async def get_worlds(self, count: int) -> list[WorldRow]:
        """Asynchronously fetch ``count`` random World rows."""
        if self._driver is not None:
            resolved_count = clamp_query_count(count)
            rng = self._thread_rng()
            row_ids = [rng.randint(1, WORLD_ROW_COUNT) for _ in range(resolved_count)]
            return await self._driver.fetch_worlds_async(row_ids)
        return self.get_worlds_sync(count)

    async def update_worlds(self, count: int) -> list[WorldRow]:
        """Asynchronously read and update ``count`` random World rows."""
        if self._driver is not None:
            resolved_count = clamp_query_count(count)
            rng = self._thread_rng()
            updates = [
                (rng.randint(1, WORLD_ROW_COUNT), rng.randint(1, WORLD_ROW_COUNT)) for _ in range(resolved_count)
            ]
            updated = await self._driver.update_worlds_async(updates)
            with self._cache_lock:
                for row in updated:
                    if row.id in self._cache:
                        self._cache[row.id] = row
            return updated
        return self.update_worlds_sync(count)

    async def get_cached_worlds(self, count: int) -> list[WorldRow]:
        """Asynchronously fetch ``count`` World rows using the cache."""
        if self._driver is None:
            return self.get_cached_worlds_sync(count)
        resolved_count = clamp_query_count(count)
        rng = self._thread_rng()
        row_ids = [rng.randint(1, WORLD_ROW_COUNT) for _ in range(resolved_count)]
        results: list[WorldRow] = []
        for row_id in row_ids:
            with self._cache_lock:
                cached = self._cache.get(row_id)
            if cached is not None:
                results.append(cached)
                continue
            fetched = await self._driver.fetch_world_async(row_id)
            with self._cache_lock:
                self._cache[row_id] = fetched
            results.append(fetched)
        return results

    async def get_fortunes(self) -> list[FortuneRow]:
        """Asynchronously fetch all Fortune rows."""
        if self._driver is not None:
            return await self._driver.fetch_fortunes_async()
        return self.get_fortunes_sync()

    async def query_items(self, min_price: int = 0, max_price: int = 10_000, limit: int = 50) -> list[AsyncDbItem]:
        """Asynchronously query up to ``limit`` items within ``[min_price, max_price]``."""
        resolved_limit = clamp_query_count(limit, default=50, maximum=50)
        if min_price > max_price:
            return []
        if self._driver is not None:
            return await self._driver.query_items_async(min_price, max_price, resolved_limit)
        return self.query_items_sync(min_price, max_price, resolved_limit)

    async def query_items_json_bytes(
        self, min_price: int = 0, max_price: int = 10_000, limit: int = 50
    ) -> RawJsonResponse:
        """Asynchronously fetch up to ``limit`` items directly as a ``RawJsonResponse``."""
        resolved_limit = clamp_query_count(limit, default=50, maximum=50)
        if min_price > max_price:
            return RawJsonResponse(b"[]")
        driver: object = self._driver
        if isinstance(driver, _JsonItemsCapable):
            return await driver.query_items_json_bytes_async(min_price, max_price, resolved_limit)
        items = await self.query_items(min_price, max_price, resolved_limit)
        return RawJsonResponse(encode_json_bytes(items))

    async def get_object(self, key: str) -> bytes | None:
        """Asynchronously read an object payload by key, returning None when absent."""
        _, async_store = self._ensure_stores()
        try:
            return await async_store.get(key)
        except (FileNotFoundError, KeyError):
            return None

    async def put_object(self, key: str, data: bytes) -> int:
        """Asynchronously store an object payload and return the written byte count."""
        _, async_store = self._ensure_stores()
        result = await async_store.put(key, data)
        return int(result.size)

    def _ensure_redis_driver(self) -> "AsyncRedisDriver":
        """Lazily initialize the native ``AsyncRedisDriver`` for Redis cache benchmarks."""
        driver = self._redis_driver
        if driver is not None:
            return driver
        with self._cache_lock:
            driver = self._redis_driver
            if driver is None:
                driver_mod = ensure_module("vertebra.db.adapters.redis.driver")
                config_mod = ensure_module("vertebra.db.adapters.redis.config")
                dsn = self.config.cache_dsn or "redis://127.0.0.1:6379/0"
                driver = driver_mod.AsyncRedisDriver(config_mod.RedisConfig(url=dsn))
                self._redis_driver = driver
            return driver

    async def get_cache_key(self, key: str) -> bytes | None:
        """Asynchronously read a raw benchmark cache value from Redis or memory."""
        if self.config.cache_backend == "redis":
            return await self._ensure_redis_driver().get(key)
        with self._cache_lock:
            return self._kv_cache.get(key)

    async def seed_bench_fixtures(self) -> None:
        """Seed the default 4 KiB object and ``bench:key`` cache fixture."""
        await self.put_object("bench-4k", b"x" * 4096)
        if self.config.cache_backend == "redis":
            await self._ensure_redis_driver().set("bench:key", b"ok")
        else:
            with self._cache_lock:
                self._kv_cache["bench:key"] = b"ok"

    def _close_stores(self) -> None:
        """Close lazily initialized sync and async object stores."""
        with self._store_lock:
            if self._async_store is not None:
                self._async_store.close()
                self._async_store = None
            if self._sync_store is not None:
                self._sync_store.close()
                self._sync_store = None

    def close(self) -> None:
        """Release any open database driver or object storage resources."""
        if self._driver is not None:
            self._driver.close()
            self._driver = None
        self._close_stores()

    async def aclose(self) -> None:
        """Asynchronously release open database pools, Redis drivers, and object storage resources."""
        if self._driver is not None:
            await self._driver.aclose()
            self._driver = None
        with self._cache_lock:
            redis_driver = self._redis_driver
            self._redis_driver = None
        if redis_driver is not None:
            await redis_driver.close()
        self._close_stores()


def build_http_headers(content_type: str, server_header: str = "") -> list[tuple[str, str]]:
    """Build response header pairs with an optional ``Server`` header."""
    headers: list[tuple[str, str]] = [("content-type", content_type)]
    if server_header:
        headers.append(("server", server_header))
    return headers


def build_http_headers_map(server_header: str = "") -> dict[str, list[tuple[str, str]]]:
    """Precompute response header lists for all standard benchmark media types."""
    return {media_type: build_http_headers(media_type, server_header) for media_type in _MEDIA_TYPES}


def _object_not_found() -> BenchHttpResponse:
    return BenchHttpResponse(status=404, media_type=TEXT_MEDIA_TYPE, body=NOT_FOUND_PAYLOAD)


def _method_not_allowed() -> BenchHttpResponse:
    return BenchHttpResponse(status=405, media_type=TEXT_MEDIA_TYPE, body=METHOD_NOT_ALLOWED_PAYLOAD)


async def handle_object_async(
    backend: "DataBackend",
    key: str,
    method: str,
    read_body: Callable[[], Awaitable[bytes]],
) -> BenchHttpResponse:
    """Dispatch asynchronous ``GET``/``PUT /object/{key}`` requests."""
    if not key:
        return _object_not_found()
    if method == "GET":
        payload = await backend.get_object(key)
        if payload is None:
            return _object_not_found()
        return BenchHttpResponse(status=200, media_type=BINARY_MEDIA_TYPE, body=payload)
    if method == "PUT":
        size = await backend.put_object(key, await read_body())
        return BenchHttpResponse(
            status=200, media_type=JSON_MEDIA_TYPE, body=encode_json_bytes({"key": key, "size": size})
        )
    return _method_not_allowed()


def handle_object_sync(
    backend: "DataBackend",
    key: str,
    method: str,
    read_body: Callable[[], bytes],
) -> BenchHttpResponse:
    """Dispatch synchronous ``GET``/``PUT /object/{key}`` requests."""
    if not key:
        return _object_not_found()
    if method == "GET":
        payload = backend.get_object_sync(key)
        if payload is None:
            return _object_not_found()
        return BenchHttpResponse(status=200, media_type=BINARY_MEDIA_TYPE, body=payload)
    if method == "PUT":
        size = backend.put_object_sync(key, read_body())
        return BenchHttpResponse(
            status=200, media_type=JSON_MEDIA_TYPE, body=encode_json_bytes({"key": key, "size": size})
        )
    return _method_not_allowed()


async def dispatch_http_async(
    backend: "DataBackend",
    path: str,
    method: str,
    raw_query_string: bytes | bytearray | str,
    read_body: Callable[[], Awaitable[bytes]],
) -> BenchHttpResponse:
    """Dispatch the 10 shared HTTP benchmark routes asynchronously."""
    if path == "/json":
        return BenchHttpResponse(status=200, media_type=JSON_MEDIA_TYPE, body=encode_json_hello())
    if path == "/plaintext":
        return BenchHttpResponse(status=200, media_type=TEXT_MEDIA_TYPE, body=PLAINTEXT_PAYLOAD)
    if path == "/db":
        return BenchHttpResponse(
            status=200, media_type=JSON_MEDIA_TYPE, body=encode_json_bytes(await backend.get_world())
        )
    if path == "/queries":
        rows = await backend.get_worlds(parse_query_count(raw_query_string, "queries"))
        return BenchHttpResponse(status=200, media_type=JSON_MEDIA_TYPE, body=encode_json_bytes(rows))
    if path == "/updates":
        rows = await backend.update_worlds(parse_query_count(raw_query_string, "queries"))
        return BenchHttpResponse(status=200, media_type=JSON_MEDIA_TYPE, body=encode_json_bytes(rows))
    if path == "/cached-queries":
        rows = await backend.get_cached_worlds(parse_query_count(raw_query_string, "count"))
        return BenchHttpResponse(status=200, media_type=JSON_MEDIA_TYPE, body=encode_json_bytes(rows))
    if path == "/fortunes":
        return BenchHttpResponse(
            status=200,
            media_type=HTML_MEDIA_TYPE,
            body=render_fortunes_html(await backend.get_fortunes()),
        )
    if path == "/async-db":
        min_price, max_price, limit = parse_async_db_params(raw_query_string)
        items = await backend.query_items(min_price, max_price, limit)
        return BenchHttpResponse(
            status=200,
            media_type=JSON_MEDIA_TYPE,
            body=encode_json_bytes(AsyncDbResponse(items=items, count=len(items))),
        )
    if path == "/health":
        return BenchHttpResponse(status=200, media_type=TEXT_MEDIA_TYPE, body=HEALTH_OK_PAYLOAD)
    if path.startswith(OBJECT_ROUTE_PREFIX):
        return await handle_object_async(backend, path.removeprefix(OBJECT_ROUTE_PREFIX), method.upper(), read_body)
    return _object_not_found()


def dispatch_http_sync(
    backend: "DataBackend",
    path: str,
    method: str,
    raw_query_string: bytes | bytearray | str,
    read_body: Callable[[], bytes],
) -> BenchHttpResponse:
    """Dispatch the 10 shared HTTP benchmark routes synchronously."""
    if path == "/json":
        return BenchHttpResponse(status=200, media_type=JSON_MEDIA_TYPE, body=encode_json_hello())
    if path == "/plaintext":
        return BenchHttpResponse(status=200, media_type=TEXT_MEDIA_TYPE, body=PLAINTEXT_PAYLOAD)
    if path == "/db":
        return BenchHttpResponse(
            status=200, media_type=JSON_MEDIA_TYPE, body=encode_json_bytes(backend.get_world_sync())
        )
    if path == "/queries":
        rows = backend.get_worlds_sync(parse_query_count(raw_query_string, "queries"))
        return BenchHttpResponse(status=200, media_type=JSON_MEDIA_TYPE, body=encode_json_bytes(rows))
    if path == "/updates":
        rows = backend.update_worlds_sync(parse_query_count(raw_query_string, "queries"))
        return BenchHttpResponse(status=200, media_type=JSON_MEDIA_TYPE, body=encode_json_bytes(rows))
    if path == "/cached-queries":
        rows = backend.get_cached_worlds_sync(parse_query_count(raw_query_string, "count"))
        return BenchHttpResponse(status=200, media_type=JSON_MEDIA_TYPE, body=encode_json_bytes(rows))
    if path == "/fortunes":
        return BenchHttpResponse(
            status=200,
            media_type=HTML_MEDIA_TYPE,
            body=render_fortunes_html(backend.get_fortunes_sync()),
        )
    if path == "/async-db":
        min_price, max_price, limit = parse_async_db_params(raw_query_string)
        items = backend.query_items_sync(min_price, max_price, limit)
        return BenchHttpResponse(
            status=200,
            media_type=JSON_MEDIA_TYPE,
            body=encode_json_bytes(AsyncDbResponse(items=items, count=len(items))),
        )
    if path == "/health":
        return BenchHttpResponse(status=200, media_type=TEXT_MEDIA_TYPE, body=HEALTH_OK_PAYLOAD)
    if path.startswith(OBJECT_ROUTE_PREFIX):
        return handle_object_sync(backend, path.removeprefix(OBJECT_ROUTE_PREFIX), method.upper(), read_body)
    return _object_not_found()


class DataEndpointBundle:
    """Shared async/sync route handler constructors across benchmark web frameworks."""

    __slots__ = ("_backend", "_make_response")

    def __init__(self, backend: "DataBackend", make_response: ResponseFactory) -> None:
        self._backend = backend
        self._make_response = make_response

    def make_async_core(self) -> dict[str, Any]:
        """Build independent async handler closures for signature-bound frameworks."""
        backend = self._backend
        resp = self._make_response

        async def json_endpoint() -> Any:
            return resp(encode_json_hello(), 200, JSON_MEDIA_TYPE)

        async def plaintext_endpoint() -> Any:
            return resp(PLAINTEXT_PAYLOAD, 200, TEXT_MEDIA_TYPE)

        async def db_endpoint() -> Any:
            return resp(encode_json_bytes(await backend.get_world()), 200, JSON_MEDIA_TYPE)

        async def queries_endpoint(queries: str | None = None) -> Any:
            return resp(encode_json_bytes(await backend.get_worlds(clamp_query_count(queries))), 200, JSON_MEDIA_TYPE)

        async def updates_endpoint(queries: str | None = None) -> Any:
            return resp(
                encode_json_bytes(await backend.update_worlds(clamp_query_count(queries))), 200, JSON_MEDIA_TYPE
            )

        async def cached_queries_endpoint(count: str | None = None) -> Any:
            return resp(
                encode_json_bytes(await backend.get_cached_worlds(clamp_query_count(count))), 200, JSON_MEDIA_TYPE
            )

        async def fortunes_endpoint() -> Any:
            return resp(render_fortunes_html(await backend.get_fortunes()), 200, HTML_MEDIA_TYPE)

        async def async_db_endpoint(
            min: str | None = None,
            max: str | None = None,
            min_price: str | None = None,
            max_price: str | None = None,
            limit: str | None = None,
        ) -> Any:
            resolved_min, resolved_max, resolved_limit = parse_async_db_params(
                min_value=min,
                max_value=max,
                min_price=min_price,
                max_price=max_price,
                limit=limit,
            )
            items = await backend.query_items(resolved_min, resolved_max, resolved_limit)
            return resp(encode_json_bytes(AsyncDbResponse(items=items, count=len(items))), 200, JSON_MEDIA_TYPE)

        async def get_object_endpoint(key: str) -> Any:
            payload = await backend.get_object(key)
            if payload is None:
                return resp(NOT_FOUND_PAYLOAD, 404, TEXT_MEDIA_TYPE)
            return resp(payload, 200, BINARY_MEDIA_TYPE)

        async def health_endpoint() -> Any:
            return resp(HEALTH_OK_PAYLOAD, 200, TEXT_MEDIA_TYPE)

        return {
            "json": json_endpoint,
            "plaintext": plaintext_endpoint,
            "db": db_endpoint,
            "queries": queries_endpoint,
            "updates": updates_endpoint,
            "cached": cached_queries_endpoint,
            "fortunes": fortunes_endpoint,
            "async_db": async_db_endpoint,
            "get_object": get_object_endpoint,
            "health": health_endpoint,
        }

    def make_sync_core(self) -> dict[str, Any]:
        """Build independent sync handler closures for WSGI and native static routes."""
        backend = self._backend
        resp = self._make_response

        def json_endpoint() -> Any:
            return resp(encode_json_hello(), 200, JSON_MEDIA_TYPE)

        def plaintext_endpoint() -> Any:
            return resp(PLAINTEXT_PAYLOAD, 200, TEXT_MEDIA_TYPE)

        def db_endpoint() -> Any:
            return resp(encode_json_bytes(backend.get_world_sync()), 200, JSON_MEDIA_TYPE)

        def queries_endpoint(queries: str | None = None) -> Any:
            return resp(encode_json_bytes(backend.get_worlds_sync(clamp_query_count(queries))), 200, JSON_MEDIA_TYPE)

        def updates_endpoint(queries: str | None = None) -> Any:
            return resp(encode_json_bytes(backend.update_worlds_sync(clamp_query_count(queries))), 200, JSON_MEDIA_TYPE)

        def cached_queries_endpoint(count: str | None = None) -> Any:
            return resp(
                encode_json_bytes(backend.get_cached_worlds_sync(clamp_query_count(count))), 200, JSON_MEDIA_TYPE
            )

        def fortunes_endpoint() -> Any:
            return resp(render_fortunes_html(backend.get_fortunes_sync()), 200, HTML_MEDIA_TYPE)

        def async_db_endpoint(
            min: str | None = None,
            max: str | None = None,
            min_price: str | None = None,
            max_price: str | None = None,
            limit: str | None = None,
        ) -> Any:
            resolved_min, resolved_max, resolved_limit = parse_async_db_params(
                min_value=min,
                max_value=max,
                min_price=min_price,
                max_price=max_price,
                limit=limit,
            )
            items = backend.query_items_sync(resolved_min, resolved_max, resolved_limit)
            return resp(encode_json_bytes(AsyncDbResponse(items=items, count=len(items))), 200, JSON_MEDIA_TYPE)

        def get_object_endpoint(key: str) -> Any:
            payload = backend.get_object_sync(key)
            if payload is None:
                return resp(NOT_FOUND_PAYLOAD, 404, TEXT_MEDIA_TYPE)
            return resp(payload, 200, BINARY_MEDIA_TYPE)

        def health_endpoint() -> Any:
            return resp(HEALTH_OK_PAYLOAD, 200, TEXT_MEDIA_TYPE)

        return {
            "json": json_endpoint,
            "plaintext": plaintext_endpoint,
            "db": db_endpoint,
            "queries": queries_endpoint,
            "updates": updates_endpoint,
            "cached": cached_queries_endpoint,
            "fortunes": fortunes_endpoint,
            "async_db": async_db_endpoint,
            "get_object": get_object_endpoint,
            "health": health_endpoint,
        }

    async def put_payload_async(self, key: str, data: bytes) -> Any:
        """Persist an object asynchronously and return a JSON response."""
        size = await self._backend.put_object(key, data)
        return self._make_response(encode_json_bytes({"key": key, "size": size}), 200, JSON_MEDIA_TYPE)

    def put_payload_sync(self, key: str, data: bytes) -> Any:
        """Persist an object synchronously and return a JSON response."""
        size = self._backend.put_object_sync(key, data)
        return self._make_response(encode_json_bytes({"key": key, "size": size}), 200, JSON_MEDIA_TYPE)


_DEFAULT_BACKEND_LOCK = threading.Lock()
_DEFAULT_BACKEND: DataBackend | None = None


def get_default_backend() -> DataBackend:
    """Return the lazy process-local default ``DataBackend`` singleton."""
    global _DEFAULT_BACKEND
    with _DEFAULT_BACKEND_LOCK:
        if _DEFAULT_BACKEND is None:
            _DEFAULT_BACKEND = DataBackend(load_backend_config())
        return _DEFAULT_BACKEND
