"""Vertebra + Oracle APEX reactive islands, persistent offline HLC sync, and federated DataFusion queries."""

import asyncio
import html
import math
import re
import threading
import time
import uuid
from collections import OrderedDict
from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from contextlib import asynccontextmanager
from typing import Any, Final, Literal, Protocol, Self, runtime_checkable
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

import msgspec

from vertebra.cache import AsyncCacheStore
from vertebra.db.adapters.datafusion import DataFusionEngine, TableRegistration
from vertebra.db.adapters.datafusion.config import REDACTED_URI_QUERY_KEYS
from vertebra.db.adapters.datafusion.core import LAKE_FORMATS, RELATIONAL_FORMATS
from vertebra.extensions.ords.apex.session import ApexSessionContext, ApexSessionManager
from vertebra.extensions.ords.session import OraclePoolLike, validate_oracle_ident
from vertebra.extensions.sqlspec.store import SQLSpecStore
from vertebra.framework.realtime.live import HybridLogicalClock, LiveState
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.concurrency import shield_cleanup
from vertebra.utils.serializers import encode_json

__all__ = (
    "ApexFederatedQuery",
    "ApexFederatedSource",
    "ApexIslandRegistry",
    "ApexIslandSpec",
    "ApexOfflineMutation",
    "ApexOfflineSyncEngine",
    "ApexOfflineSyncResult",
    "ApexOfflineSyncStore",
    "CacheApexOfflineSyncStore",
    "MemoryApexOfflineSyncStore",
    "SQLSpecApexOfflineSyncStore",
)

_SAFE_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_-]{0,127}$")
_APEX_SYSTEM_BIND_KEYS: Final[frozenset[str]] = frozenset({"APP_ID", "APP_PAGE_ID", "APP_SESSION", "APP_USER"})
_RELATIONAL_FORMAT_SCHEMES: Final[dict[str, frozenset[str]]] = {
    "duckdb": frozenset({"duckdb"}),
    "postgres": frozenset({"postgres", "postgresql"}),
    "oracle": frozenset({"oracle"}),
    "bigquery": frozenset({"bigquery", "bq"}),
    "snowflake": frozenset({"snowflake"}),
    "spanner": frozenset({"spanner", "spangres", "spanner+googlesql", "spanner+spangres"}),
}


class ApexIslandSpec(msgspec.Struct, frozen=True, kw_only=True):
    """Specification for mounting a reactive Vertebra island inside an Oracle APEX region."""

    component_name: str
    region_static_id: str
    live_channel: str | None = None
    bound_page_items: tuple[str, ...] = ()
    props: dict[str, Any] = msgspec.field(default_factory=dict)

    def __post_init__(self) -> None:
        """Validate component name, region static ID, and bound page item identifiers."""
        if not _SAFE_IDENT_RE.match(self.component_name):
            raise ValueError(f"Invalid APEX island component_name: {self.component_name!r}")
        if not _SAFE_IDENT_RE.match(self.region_static_id):
            raise ValueError(f"Invalid APEX region_static_id: {self.region_static_id!r}")
        for item_name in self.bound_page_items:
            validate_oracle_ident(item_name, "bound APEX page item identifier")


class ApexIslandRegistry:
    """Renders ``<vertebra-island>`` mounts and synchronizes APEX page items with ``LiveState``."""

    __slots__ = ("_islands",)

    def __init__(self) -> None:
        """Initialize an empty APEX island registry."""
        self._islands: dict[str, ApexIslandSpec] = {}

    @property
    def islands(self) -> dict[str, ApexIslandSpec]:
        """Registered island specifications keyed by ``region_static_id``."""
        return dict(self._islands)

    def register(self, spec: ApexIslandSpec) -> ApexIslandSpec:
        """Register an ``ApexIslandSpec`` for an APEX region static ID."""
        self._islands[spec.region_static_id] = spec
        return spec

    def render_island_html(
        self,
        region_static_id: str,
        context: ApexSessionContext | None = None,
        *,
        extra_props: dict[str, Any] | None = None,
    ) -> str:
        """Render a ``<vertebra-island>`` HTML element hydrated with bound APEX page items."""
        spec = self._islands.get(region_static_id)
        if spec is None:
            raise KeyError(f"Unknown APEX island region_static_id: {region_static_id!r}")
        merged_props: dict[str, Any] = dict(spec.props)
        if context is not None:
            bound_values = {
                item: context.page_items[item] for item in spec.bound_page_items if item in context.page_items
            }
            if bound_values:
                merged_props["pageItems"] = bound_values
            merged_props["apexSession"] = {
                "appId": context.app_id,
                "pageId": context.page_id,
                "sessionId": context.session_id,
                "appUser": context.app_user,
            }
        if extra_props:
            merged_props.update(extra_props)
        attrs = [
            f'data-component="{html.escape(spec.component_name, quote=True)}"',
            f'data-region-id="{html.escape(spec.region_static_id, quote=True)}"',
            f'data-props="{html.escape(encode_json(merged_props), quote=True)}"',
        ]
        if spec.live_channel is not None:
            attrs.append(f'data-live-channel="{html.escape(spec.live_channel, quote=True)}"')
        if spec.bound_page_items:
            attrs.append(f'data-bound-items="{html.escape(",".join(spec.bound_page_items), quote=True)}"')
        return f"<vertebra-island {' '.join(attrs)}></vertebra-island>"

    @staticmethod
    def sync_context_to_live_state(
        context: ApexSessionContext, state: LiveState, *, item_to_field_map: dict[str, str] | None = None
    ) -> list[str]:
        """Push ``ApexSessionContext.page_items`` into a ``LiveState`` instance."""
        updated: list[str] = []
        mapping = item_to_field_map or {item: item.lower() for item in context.page_items}
        for item_name, field_name in mapping.items():
            if item_name in context.page_items:
                setattr(state, field_name, context.page_items[item_name])
                updated.append(field_name)
        return updated

    @staticmethod
    def sync_live_state_to_context(
        state: LiveState, context: ApexSessionContext, *, field_to_item_map: dict[str, str]
    ) -> ApexSessionContext:
        """Project ``LiveState`` fields back into an updated ``ApexSessionContext``."""
        snap = state.snapshot()
        merged_items = dict(context.page_items)
        for field_name, item_name in field_to_item_map.items():
            validate_oracle_ident(item_name, "APEX page item identifier")
            if field_name in snap and snap[field_name] is not None:
                merged_items[item_name] = str(snap[field_name])
        return msgspec.structs.replace(context, page_items=merged_items)


class ApexOfflineMutation(msgspec.Struct, frozen=True, kw_only=True):
    """Client mutation queued while an Oracle APEX browser client was offline."""

    mutation_id: str
    region_id: str
    operation: Literal["set_item", "row_upsert", "row_delete", "duality_patch"]
    hlc_timestamp: int
    item_name: str | None = None
    value: Any = None
    etag: str | None = None

    def __post_init__(self) -> None:
        """Validate ``item_name`` when ``operation`` is ``set_item``."""
        if self.operation == "set_item":
            if not self.item_name:
                raise ValueError(f"Invalid APEX page item identifier for set_item: {self.item_name!r}")
            validate_oracle_ident(self.item_name, "APEX page item identifier for set_item")


class ApexOfflineSyncResult(msgspec.Struct, frozen=True, kw_only=True):
    """Outcome of synchronizing an offline batch of Oracle APEX client mutations."""

    applied_ids: tuple[str, ...]
    conflict_ids: tuple[str, ...]
    server_hlc: int
    updated_context: ApexSessionContext


@runtime_checkable
class ApexOfflineSyncStore(Protocol):
    """Pluggable async persistence protocol for APEX offline sync watermarks, ETags, and HLC clocks."""

    async def get_watermark(self, scope: str, item_name: str) -> int | None:
        """Retrieve the persisted HLC watermark for ``item_name`` in ``scope``."""
        ...

    async def set_watermark(self, scope: str, item_name: str, hlc_timestamp: int) -> int:
        """Monotonically advance and return the stored watermark for ``item_name`` in ``scope``."""
        ...

    async def get_etag(self, scope: str, resource_key: str) -> str | None:
        """Retrieve the persisted ETag for ``resource_key`` in ``scope``."""
        ...

    async def set_etag(self, scope: str, resource_key: str, etag: str) -> None:
        """Persist or overwrite the ETag for ``resource_key`` in ``scope``."""
        ...

    async def compare_and_set_etag(
        self,
        scope: str,
        resource_key: str,
        expected_etag: str | None,
        new_etag: str,
    ) -> bool:
        """Atomically update the ETag for ``resource_key`` when the current value matches ``expected_etag``."""
        ...

    async def get_hlc(self, scope: str) -> int | None:
        """Retrieve the persisted packed 64-bit HLC value for ``scope``."""
        ...

    async def advance_hlc(self, scope: str, observed_hlc: int | None = None) -> int:
        """Atomically advance the HLC for ``scope`` (optionally merging ``observed_hlc``) and return the new value."""
        ...


class MemoryApexOfflineSyncStore:
    """In-memory bounded LRU implementation of ``ApexOfflineSyncStore``."""

    __slots__ = ("_batch_locks", "_clocks", "_etags", "_lock", "_max_tracked_entries", "_watermarks")

    def __init__(self, max_tracked_entries: int = 10_000) -> None:
        """Initialize an in-memory offline sync store bounded to ``max_tracked_entries`` per scope."""
        if max_tracked_entries < 1:
            raise ValueError("max_tracked_entries must be >= 1")
        self._max_tracked_entries = max_tracked_entries
        self._lock = threading.Lock()
        self._batch_locks: dict[str, asyncio.Lock] = {}
        self._watermarks: dict[str, OrderedDict[str, int]] = {}
        self._etags: dict[str, OrderedDict[str, str]] = {}
        self._clocks: dict[str, HybridLogicalClock] = {}

    async def get_watermark(self, scope: str, item_name: str) -> int | None:
        """Return the stored HLC watermark for ``item_name`` in ``scope``."""
        with self._lock:
            return self._scope_watermarks(scope).get(item_name)

    async def set_watermark(self, scope: str, item_name: str, hlc_timestamp: int) -> int:
        """Monotonically advance the watermark for ``item_name`` in ``scope``."""
        with self._lock:
            return self._set_watermark_unlocked(scope, item_name, hlc_timestamp)

    async def get_etag(self, scope: str, resource_key: str) -> str | None:
        """Return the stored ETag for ``resource_key`` in ``scope``."""
        with self._lock:
            return self._scope_etags(scope).get(resource_key)

    async def set_etag(self, scope: str, resource_key: str, etag: str) -> None:
        """Store or overwrite the ETag for ``resource_key`` in ``scope``."""
        with self._lock:
            self._set_etag_unlocked(scope, resource_key, etag)

    async def compare_and_set_etag(
        self,
        scope: str,
        resource_key: str,
        expected_etag: str | None,
        new_etag: str,
    ) -> bool:
        """Atomically update the ETag when the current stored value equals ``expected_etag``."""
        with self._lock:
            etags = self._scope_etags(scope)
            if etags.get(resource_key) != expected_etag:
                return False
            self._record_bounded(etags, resource_key, new_etag)
            return True

    async def get_hlc(self, scope: str) -> int | None:
        """Return the current packed HLC timestamp for ``scope``."""
        with self._lock:
            clock = self._clocks.get(scope)
            return None if clock is None else clock.pack()

    async def advance_hlc(self, scope: str, observed_hlc: int | None = None) -> int:
        """Advance the HLC for ``scope`` and return the updated packed 64-bit timestamp."""
        with self._lock:
            return self._advance_hlc_unlocked(scope, observed_hlc)

    def current_hlc_sync(self, scope: str) -> int:
        """Synchronously read the current packed HLC value for ``scope``."""
        with self._lock:
            return self._scope_clock(scope).pack()

    def set_etag_sync(self, scope: str, resource_key: str, etag: str) -> None:
        """Synchronously record an ETag in ``scope``."""
        with self._lock:
            self._set_etag_unlocked(scope, resource_key, etag)

    def set_watermark_sync(self, scope: str, item_name: str, hlc_timestamp: int) -> int:
        """Synchronously advance a monotonic watermark in ``scope``."""
        with self._lock:
            return self._set_watermark_unlocked(scope, item_name, hlc_timestamp)

    def advance_hlc_sync(self, scope: str, observed_hlc: int | None = None) -> int:
        """Synchronously advance the HLC clock in ``scope``."""
        with self._lock:
            return self._advance_hlc_unlocked(scope, observed_hlc)

    @asynccontextmanager
    async def _acquire_batch_lock(self, scope: str) -> AsyncGenerator[None]:
        with self._lock:
            lock = self._batch_locks.get(scope)
            if lock is None:
                lock = asyncio.Lock()
                self._batch_locks[scope] = lock
        async with lock:
            yield

    def _set_etag_unlocked(self, scope: str, resource_key: str, etag: str) -> None:
        self._record_bounded(self._scope_etags(scope), resource_key, etag)

    def _set_watermark_unlocked(self, scope: str, item_name: str, hlc_timestamp: int) -> int:
        watermarks = self._scope_watermarks(scope)
        existing = watermarks.get(item_name)
        effective = hlc_timestamp if existing is None or hlc_timestamp > existing else existing
        self._record_bounded(watermarks, item_name, effective)
        return effective

    def _advance_hlc_unlocked(self, scope: str, observed_hlc: int | None = None) -> int:
        clock = self._scope_clock(scope)
        return clock.tick() if observed_hlc is None else clock.receive(observed_hlc)

    def _scope_watermarks(self, scope: str) -> OrderedDict[str, int]:
        mapping = self._watermarks.get(scope)
        if mapping is None:
            mapping = OrderedDict()
            self._watermarks[scope] = mapping
        return mapping

    def _scope_etags(self, scope: str) -> OrderedDict[str, str]:
        mapping = self._etags.get(scope)
        if mapping is None:
            mapping = OrderedDict()
            self._etags[scope] = mapping
        return mapping

    def _scope_clock(self, scope: str) -> HybridLogicalClock:
        clock = self._clocks.get(scope)
        if clock is None:
            clock = HybridLogicalClock()
            self._clocks[scope] = clock
        return clock

    def _record_bounded[T](self, mapping: OrderedDict[str, T], key: str, value: T) -> None:
        if key in mapping:
            mapping.move_to_end(key)
        mapping[key] = value
        while len(mapping) > self._max_tracked_entries:
            mapping.popitem(last=False)


class _LeasedOfflineSyncStoreBase:
    """Shared bounded lease-key locking and read-modify-write primitives for durable sync stores."""

    __slots__ = ("_key_prefix", "_lock_timeout_seconds", "_lock_ttl_seconds", "_ttl_seconds")

    def __init__(
        self,
        *,
        key_prefix: str = "vtb:apex:sync:",
        ttl_seconds: float | None = None,
        lock_ttl_seconds: float = 5.0,
        lock_timeout_seconds: float = 2.0,
    ) -> None:
        if not key_prefix or not key_prefix.strip():
            raise ValueError("key_prefix must not be blank")
        if ttl_seconds is not None:
            _validate_positive_finite(ttl_seconds, "ttl_seconds")
        _validate_positive_finite(lock_ttl_seconds, "lock_ttl_seconds")
        _validate_positive_finite(lock_timeout_seconds, "lock_timeout_seconds")
        self._key_prefix = key_prefix
        self._ttl_seconds = ttl_seconds
        self._lock_ttl_seconds = float(lock_ttl_seconds)
        self._lock_timeout_seconds = float(lock_timeout_seconds)

    async def get_watermark(self, scope: str, item_name: str) -> int | None:
        """Retrieve the persisted HLC watermark for ``item_name`` in ``scope``."""
        raw = await self._kv_get(self._watermark_key(scope, item_name))
        return None if raw is None else int(raw.decode("ascii"))

    async def set_watermark(self, scope: str, item_name: str, hlc_timestamp: int) -> int:
        """Monotonically advance the watermark for ``item_name`` under a bounded lease lock."""
        key = self._watermark_key(scope, item_name)
        async with self._acquire_lease(scope, f"wm:{item_name}"):
            raw = await self._kv_get(key)
            existing = None if raw is None else int(raw.decode("ascii"))
            effective = hlc_timestamp if existing is None or hlc_timestamp > existing else existing
            await self._kv_set(key, str(effective).encode("ascii"), self._ttl_seconds)
            return effective

    async def get_etag(self, scope: str, resource_key: str) -> str | None:
        """Retrieve the persisted ETag for ``resource_key`` in ``scope``."""
        raw = await self._kv_get(self._etag_key(scope, resource_key))
        return None if raw is None else raw.decode("utf-8")

    async def set_etag(self, scope: str, resource_key: str, etag: str) -> None:
        """Persist or overwrite the ETag for ``resource_key`` under a bounded lease lock."""
        key = self._etag_key(scope, resource_key)
        async with self._acquire_lease(scope, f"etag:{resource_key}"):
            await self._kv_set(key, etag.encode("utf-8"), self._ttl_seconds)

    async def compare_and_set_etag(
        self,
        scope: str,
        resource_key: str,
        expected_etag: str | None,
        new_etag: str,
    ) -> bool:
        """Atomically compare-and-set the ETag for ``resource_key`` under a bounded lease lock."""
        key = self._etag_key(scope, resource_key)
        async with self._acquire_lease(scope, f"etag:{resource_key}"):
            raw = await self._kv_get(key)
            current = None if raw is None else raw.decode("utf-8")
            if current != expected_etag:
                return False
            await self._kv_set(key, new_etag.encode("utf-8"), self._ttl_seconds)
            return True

    async def get_hlc(self, scope: str) -> int | None:
        """Retrieve the persisted packed 64-bit HLC value for ``scope``."""
        raw = await self._kv_get(self._hlc_key(scope))
        return None if raw is None else int(raw.decode("ascii"))

    async def advance_hlc(self, scope: str, observed_hlc: int | None = None) -> int:
        """Atomically advance the HLC clock for ``scope`` under a bounded lease lock."""
        key = self._hlc_key(scope)
        async with self._acquire_lease(scope, "hlc"):
            raw = await self._kv_get(key)
            clock = HybridLogicalClock.unpack(int(raw.decode("ascii"))) if raw is not None else HybridLogicalClock()
            next_val = clock.tick() if observed_hlc is None else clock.receive(observed_hlc)
            await self._kv_set(key, str(next_val).encode("ascii"), self._ttl_seconds)
            return next_val

    def _watermark_key(self, scope: str, item_name: str) -> str:
        return f"{self._key_prefix}data:{scope}:wm:{item_name}"

    def _etag_key(self, scope: str, resource_key: str) -> str:
        return f"{self._key_prefix}data:{scope}:etag:{resource_key}"

    def _hlc_key(self, scope: str) -> str:
        return f"{self._key_prefix}data:{scope}:hlc"

    def _lock_key(self, scope: str, lock_name: str) -> str:
        return f"{self._key_prefix}lock:{scope}:{lock_name}"

    @asynccontextmanager
    async def _acquire_lease(self, scope: str, lock_name: str) -> AsyncGenerator[None]:
        lock_key = self._lock_key(scope, lock_name)
        token = uuid.uuid4().hex.encode("ascii")
        deadline = time.monotonic() + self._lock_timeout_seconds
        delay = 0.002
        while True:
            acquired_at = time.monotonic()
            if await self._kv_set_if_absent(lock_key, token, self._lock_ttl_seconds):
                lease_deadline = acquired_at + self._lock_ttl_seconds
                break
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                raise TimeoutError(f"Timed out acquiring APEX offline sync lease lock {lock_key!r}")
            await asyncio.sleep(min(delay, remaining))
            delay = min(delay * 1.5, 0.02)

        async def _release() -> None:
            if time.monotonic() >= lease_deadline:
                return
            current = await self._kv_get(lock_key)
            if current == token and time.monotonic() < lease_deadline:
                await self._kv_delete(lock_key)

        primary_exc: BaseException | None = None
        try:
            yield
        except BaseException as exc:
            primary_exc = exc
            raise
        finally:
            try:
                await shield_cleanup(_release())
            except Exception:
                if primary_exc is None:
                    raise

    async def _kv_get(self, key: str) -> bytes | None:
        raise NotImplementedError

    async def _kv_set(self, key: str, value: bytes, ttl_seconds: float | None) -> None:
        raise NotImplementedError

    async def _kv_set_if_absent(self, key: str, value: bytes, ttl_seconds: float) -> bool:
        raise NotImplementedError

    async def _kv_delete(self, key: str) -> None:
        raise NotImplementedError


class CacheApexOfflineSyncStore(_LeasedOfflineSyncStoreBase):
    """Durable ``ApexOfflineSyncStore`` backed by ``AsyncCacheStore`` with bounded lease-key locking."""

    __slots__ = ("_store",)

    def __init__(
        self,
        store: AsyncCacheStore,
        *,
        key_prefix: str = "vtb:apex:sync:",
        ttl_seconds: float | None = None,
        lock_ttl_seconds: float = 5.0,
        lock_timeout_seconds: float = 2.0,
    ) -> None:
        """Initialize an offline sync store backed by an ``AsyncCacheStore`` without an L1 tier."""
        if store._l1 is not None:
            raise ValueError(
                "CacheApexOfflineSyncStore requires an AsyncCacheStore without an L1 cache tier (l1_url=None)"
            )
        super().__init__(
            key_prefix=key_prefix,
            ttl_seconds=ttl_seconds,
            lock_ttl_seconds=lock_ttl_seconds,
            lock_timeout_seconds=lock_timeout_seconds,
        )
        self._store = store

    async def _kv_get(self, key: str) -> bytes | None:
        return await self._store.get(key)

    async def _kv_set(self, key: str, value: bytes, ttl_seconds: float | None) -> None:
        await self._store.set(key, value, ttl=ttl_seconds)

    async def _kv_set_if_absent(self, key: str, value: bytes, ttl_seconds: float) -> bool:
        return await self._store.set_if_absent(key, value, ttl=ttl_seconds)

    async def _kv_delete(self, key: str) -> None:
        await self._store.delete(key)


class SQLSpecApexOfflineSyncStore(_LeasedOfflineSyncStoreBase):
    """Durable ``ApexOfflineSyncStore`` backed by ``SQLSpecStore`` with bounded lease-key locking."""

    __slots__ = ("_store",)

    def __init__(
        self,
        store: SQLSpecStore,
        *,
        key_prefix: str = "vtb:apex:sync:",
        ttl_seconds: float | None = None,
        lock_ttl_seconds: float = 5.0,
        lock_timeout_seconds: float = 2.0,
    ) -> None:
        """Initialize an offline sync store backed by a ``SQLSpecStore``."""
        super().__init__(
            key_prefix=key_prefix,
            ttl_seconds=ttl_seconds,
            lock_ttl_seconds=lock_ttl_seconds,
            lock_timeout_seconds=lock_timeout_seconds,
        )
        self._store = store

    async def _kv_get(self, key: str) -> bytes | None:
        return await self._store.get(key)

    async def _kv_set(self, key: str, value: bytes, ttl_seconds: float | None) -> None:
        await self._store.set(key, value, expires_in=ttl_seconds)

    async def _kv_set_if_absent(self, key: str, value: bytes, ttl_seconds: float) -> bool:
        return await self._store.set_if_absent(key, value, expires_in=ttl_seconds)

    async def _kv_delete(self, key: str) -> None:
        await self._store.delete(key)


class ApexOfflineSyncEngine:
    """Reconciles offline Oracle APEX mutations using Hybrid Logical Clocks, ETags, and pluggable storage."""

    __slots__ = (
        "_lock",
        "_max_tracked_entries",
        "_memory_store",
        "_row_handler",
        "_scope",
        "_store",
    )

    def __init__(
        self,
        *,
        row_handler: Callable[[ApexSessionContext, ApexOfflineMutation], Awaitable[bool]] | None = None,
        max_tracked_entries: int = 10_000,
        store: ApexOfflineSyncStore | AsyncCacheStore | SQLSpecStore | None = None,
        scope: str = "default",
    ) -> None:
        """Initialize the offline sync engine with an optional persistent store and scope."""
        if max_tracked_entries < 1:
            raise ValueError("max_tracked_entries must be >= 1")
        if not scope or not scope.strip():
            raise ValueError("scope must not be blank")
        self._scope = scope.strip()
        self._max_tracked_entries = max_tracked_entries
        self._row_handler = row_handler
        self._lock = asyncio.Lock()
        if store is None:
            memory_store = MemoryApexOfflineSyncStore(max_tracked_entries=max_tracked_entries)
            self._store: ApexOfflineSyncStore = memory_store
            self._memory_store: MemoryApexOfflineSyncStore | None = memory_store
        elif isinstance(store, AsyncCacheStore):
            self._store = CacheApexOfflineSyncStore(store)
            self._memory_store = None
        elif isinstance(store, SQLSpecStore):
            self._store = SQLSpecApexOfflineSyncStore(store)
            self._memory_store = None
        elif isinstance(store, MemoryApexOfflineSyncStore):
            self._store = store
            self._memory_store = store
        else:
            self._store = store
            self._memory_store = None

    @property
    def store(self) -> ApexOfflineSyncStore:
        """Underlying offline sync persistence store."""
        return self._store

    @property
    def scope(self) -> str:
        """Namespace scope isolating watermarks, ETags, and HLC state."""
        return self._scope

    @property
    def current_hlc(self) -> int:
        """Current packed 64-bit Hybrid Logical Clock value for in-memory stores."""
        if self._memory_store is None:
            raise RuntimeError("current_hlc requires an in-memory store; await get_current_hlc() for async stores")
        return self._memory_store.current_hlc_sync(self._scope)

    async def get_current_hlc(self) -> int:
        """Asynchronously retrieve the current packed 64-bit HLC value from the backing store."""
        stored = await self._store.get_hlc(self._scope)
        return 0 if stored is None else stored

    def register_etag(self, resource_key: str, etag: str) -> None:
        """Synchronously record the server ETag for a resource when backed by ``MemoryApexOfflineSyncStore``."""
        _validate_non_blank(resource_key, "resource_key")
        _validate_non_blank(etag, "etag")
        if self._memory_store is None:
            raise RuntimeError(
                "register_etag requires an in-memory store; await register_etag_async() for async stores"
            )
        self._memory_store.set_etag_sync(self._scope, resource_key, etag)

    async def register_etag_async(self, resource_key: str, etag: str) -> None:
        """Asynchronously record the current server ETag for a resource in the backing store."""
        _validate_non_blank(resource_key, "resource_key")
        _validate_non_blank(etag, "etag")
        await self._store.set_etag(self._scope, resource_key, etag)

    def record_server_item_write(self, item_name: str, hlc_timestamp: int | None = None) -> int:
        """Synchronously record a server-side write watermark when backed by ``MemoryApexOfflineSyncStore``."""
        if self._memory_store is None:
            raise RuntimeError(
                "record_server_item_write requires an in-memory store; await record_server_item_write_async()"
            )
        with self._memory_store._lock:
            ts = self._memory_store._advance_hlc_unlocked(self._scope, hlc_timestamp)
            return self._memory_store._set_watermark_unlocked(self._scope, item_name, ts)

    async def record_server_item_write_async(self, item_name: str, hlc_timestamp: int | None = None) -> int:
        """Asynchronously record a server-side write watermark for ``item_name`` in the backing store."""
        ts = await self._store.advance_hlc(self._scope, hlc_timestamp)
        return await self._store.set_watermark(self._scope, item_name, ts)

    async def sync_batch(
        self,
        context: ApexSessionContext,
        mutations: Sequence[ApexOfflineMutation],
        *,
        pool: OraclePoolLike | None = None,
        live_state: LiveState | None = None,
    ) -> ApexOfflineSyncResult:
        """Replay offline APEX mutations in HLC order and persist accepted state to the backing store."""
        async with self._lock:
            if isinstance(self._store, _LeasedOfflineSyncStoreBase):
                async with self._store._acquire_lease(self._scope, "batch"):
                    return await self._sync_batch_locked(
                        context, mutations, pool=pool, live_state=live_state, has_batch_lease=True
                    )
            if isinstance(self._store, MemoryApexOfflineSyncStore):
                async with self._store._acquire_batch_lock(self._scope):
                    return await self._sync_batch_locked(
                        context, mutations, pool=pool, live_state=live_state, has_batch_lease=True
                    )
            return await self._sync_batch_locked(
                context, mutations, pool=pool, live_state=live_state, has_batch_lease=False
            )

    async def _sync_batch_locked(
        self,
        context: ApexSessionContext,
        mutations: Sequence[ApexOfflineMutation],
        *,
        pool: OraclePoolLike | None,
        live_state: LiveState | None,
        has_batch_lease: bool,
    ) -> ApexOfflineSyncResult:
        ordered = sorted(mutations, key=lambda m: m.hlc_timestamp)
        applied: list[str] = []
        conflicts: list[str] = []
        updated_items = dict(context.page_items)
        accepted_items: list[tuple[str, str | None]] = []
        delta_watermarks: dict[str, int] = {}
        delta_etags: dict[str, str] = {}
        observed_etags: dict[str, str | None] = {}
        etag_mutation_ids: dict[str, list[str]] = {}
        etag_item_names: dict[str, set[str]] = {}
        staged_live_updates: dict[str, str] = {}
        max_observed_hlc: int | None = None

        for mutation in ordered:
            max_observed_hlc = (
                mutation.hlc_timestamp
                if max_observed_hlc is None or mutation.hlc_timestamp > max_observed_hlc
                else max_observed_hlc
            )
            resource_key = f"{mutation.region_id}:{mutation.item_name or mutation.mutation_id}"
            if resource_key in delta_etags:
                expected_etag: str | None = delta_etags[resource_key]
            else:
                expected_etag = await self._store.get_etag(self._scope, resource_key)
                observed_etags[resource_key] = expected_etag

            supplied_etag = mutation.etag
            if supplied_etag is not None and not supplied_etag.strip():
                conflicts.append(mutation.mutation_id)
                continue
            if expected_etag is not None:
                if supplied_etag is None or supplied_etag != expected_etag:
                    conflicts.append(mutation.mutation_id)
                    continue
            elif supplied_etag is not None or mutation.operation != "set_item":
                conflicts.append(mutation.mutation_id)
                continue

            if mutation.operation == "set_item" and mutation.item_name is not None:
                item_name = mutation.item_name
                if item_name in delta_watermarks:
                    watermark: int | None = delta_watermarks[item_name]
                else:
                    watermark = await self._store.get_watermark(self._scope, item_name)
                if watermark is not None and mutation.hlc_timestamp <= watermark:
                    conflicts.append(mutation.mutation_id)
                    continue
                delta_watermarks[item_name] = mutation.hlc_timestamp
                if mutation.value is None:
                    updated_items.pop(item_name, None)
                    accepted_items.append((item_name, None))
                    if live_state is not None:
                        staged_live_updates[item_name.lower()] = ""
                else:
                    str_val = _serialize_item_value(mutation.value)
                    updated_items[item_name] = str_val
                    accepted_items.append((item_name, str_val))
                    if live_state is not None:
                        staged_live_updates[item_name.lower()] = str_val
                applied.append(mutation.mutation_id)
                if expected_etag is not None:
                    etag_item_names.setdefault(resource_key, set()).add(item_name)
            else:
                if self._row_handler is None or not await self._row_handler(context, mutation):
                    conflicts.append(mutation.mutation_id)
                    continue
                applied.append(mutation.mutation_id)

            if expected_etag is not None:
                delta_etags[resource_key] = f"hlc:{mutation.hlc_timestamp}:{mutation.mutation_id}"
                etag_mutation_ids.setdefault(resource_key, []).append(mutation.mutation_id)

        async def _commit_etags() -> None:
            nonlocal applied, accepted_items
            failed_cas_keys: list[str] = []
            for res_key, etag_val in delta_etags.items():
                cas_ok = await self._store.compare_and_set_etag(
                    self._scope,
                    res_key,
                    observed_etags.get(res_key),
                    etag_val,
                )
                if not cas_ok and self._memory_store is None:
                    failed_cas_keys.append(res_key)
            if failed_cas_keys:
                lost_ids = {mid for key in failed_cas_keys for mid in etag_mutation_ids.get(key, ())}
                lost_items = {item for key in failed_cas_keys for item in etag_item_names.get(key, ())}
                applied = [mid for mid in applied if mid not in lost_ids]
                for key in failed_cas_keys:
                    conflicts.extend(etag_mutation_ids.get(key, ()))
                accepted_items = [(k, v) for k, v in accepted_items if k not in lost_items]
                for lost_item in lost_items:
                    delta_watermarks.pop(lost_item, None)
                    staged_live_updates.pop(lost_item.lower(), None)
                    if lost_item in context.page_items:
                        updated_items[lost_item] = context.page_items[lost_item]
                    else:
                        updated_items.pop(lost_item, None)

        if not has_batch_lease:
            await _commit_etags()

        if pool is not None and accepted_items:
            statements: list[str] = []
            binds: dict[str, Any] = {}
            for idx, (item_name, item_val) in enumerate(accepted_items):
                k_bind, v_bind = f"item_k_{idx}", f"item_v_{idx}"
                statements.append(f"APEX_UTIL.SET_SESSION_STATE(:{k_bind}, :{v_bind});")
                binds[k_bind], binds[v_bind] = item_name, item_val
            plsql = f"BEGIN\n    {'\n    '.join(statements)}\nEND;"
            async with ApexSessionManager.acquire_scoped(
                pool, context, module="VertebraAPEX", action="apex.offline_sync"
            ) as conn:
                await conn.execute(plsql, binds)

        if has_batch_lease:
            await _commit_etags()

        for item_name, ts in delta_watermarks.items():
            await self._store.set_watermark(self._scope, item_name, ts)
        server_hlc = await self._store.advance_hlc(self._scope, max_observed_hlc)

        new_context = msgspec.structs.replace(context, page_items=updated_items)
        if live_state is not None:
            for attr_name, attr_value in staged_live_updates.items():
                setattr(live_state, attr_name, attr_value)
        return ApexOfflineSyncResult(
            applied_ids=tuple(applied),
            conflict_ids=tuple(conflicts),
            server_hlc=server_hlc,
            updated_context=new_context,
        )


class ApexFederatedSource(msgspec.Struct, frozen=True, kw_only=True):
    """External, lakehouse, or relational dataset registered for federated queries alongside an APEX session."""

    alias: str
    uri: str
    format: Literal[
        "parquet",
        "arrow",
        "csv",
        "ndjson",
        "postgres",
        "oracle",
        "duckdb",
        "bigquery",
        "snowflake",
        "spanner",
        "iceberg",
        "ducklake",
    ] = "parquet"
    source_table: str | None = None
    snapshot_id: int | None = None
    storage_options: dict[str, Any] = msgspec.field(default_factory=dict)
    table_partition_cols: tuple[tuple[str, str], ...] = ()
    file_extension: str | None = None
    catalog_uri: str | None = None

    def __post_init__(self) -> None:
        """Validate the federated table alias identifier."""
        validate_oracle_ident(self.alias, "federated table alias")

    def __repr__(self) -> str:
        """Return a redacted representation omitting URI credentials and storage option values."""
        safe_uri = _redact_federated_uri(self.uri)
        safe_catalog = _redact_federated_uri(self.catalog_uri) if self.catalog_uri is not None else None
        option_keys = sorted(str(k) for k in self.storage_options)
        return (
            f"ApexFederatedSource(alias={self.alias!r}, uri={safe_uri!r}, format={self.format!r}, "
            f"source_table={self.source_table!r}, snapshot_id={self.snapshot_id!r}, "
            f"storage_option_keys={option_keys!r}, table_partition_cols={self.table_partition_cols!r}, "
            f"file_extension={self.file_extension!r}, catalog_uri={safe_catalog!r})"
        )


class ApexFederatedQuery:
    """Federates Oracle APEX session and ORDS datasets with object stores, lakehouses, and relational drivers."""

    __slots__ = ("_engine",)

    def __init__(self, engine: DataFusionEngine | None = None) -> None:
        """Initialize the federated query coordinator with an optional ``DataFusionEngine``."""
        self._engine = engine or DataFusionEngine()

    def __enter__(self) -> Self:
        """Enter the federated query context manager."""
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        """Close owned relational drivers, lake catalogs, and async bridges upon exit."""
        self.close()

    @property
    def engine(self) -> DataFusionEngine:
        """Underlying ``DataFusionEngine``."""
        return self._engine

    def close(self) -> None:
        """Close owned relational drivers, lake catalogs, and async stream bridges."""
        self._engine.close()

    def register_source(
        self,
        source: ApexFederatedSource,
        *,
        driver: Any = None,
        schema: Any = None,
    ) -> TableRegistration:
        """Register a relational, lakehouse, file, object-store, or Arrow source in ``DataFusionEngine``."""
        if source.format in RELATIONAL_FORMATS:
            if driver is not None:
                has_driver_dialect = (
                    getattr(driver, "dialect", None) is not None
                    or getattr(getattr(driver, "config", None), "dialect", None) is not None
                )
                resolved_dialect: str | None = (
                    None if source.format == "spanner" and has_driver_dialect else source.format
                )
                return self._engine.register_relational_table(
                    source.alias,
                    driver,
                    table=source.source_table or source.alias,
                    dialect=resolved_dialect,
                    schema=schema,
                )
            if schema is not None:
                _validate_relational_uri_scheme(source.alias, source.uri, source.format)
                return self._engine.register_relational_table(
                    source.alias,
                    source.uri,
                    table=source.source_table,
                    dialect=None if source.format == "spanner" else source.format,
                    schema=schema,
                )
            reg = TableRegistration(
                name=source.alias,
                uri=source.uri,
                format=source.format,
                source_table=source.source_table,
                storage_options=dict(source.storage_options),
            )
            return self._engine.register_table(reg)

        if driver is not None:
            msg = f"driver is only supported for relational formats, not {source.format!r}"
            raise ImproperConfigurationError(msg)
        if schema is not None:
            msg = f"schema override is only supported for relational formats, not {source.format!r}"
            raise ImproperConfigurationError(msg)

        if source.format in LAKE_FORMATS:
            reg = TableRegistration(
                name=source.alias,
                uri=source.uri,
                format=source.format,
                storage_options=dict(source.storage_options),
                snapshot_id=source.snapshot_id,
                source_table=source.source_table,
                catalog_uri=source.catalog_uri,
            )
            return self._engine.register_lake_table(source.alias, reg, snapshot_id=source.snapshot_id)

        reg = TableRegistration(
            name=source.alias,
            uri=source.uri,
            format=source.format,
            table_partition_cols=source.table_partition_cols,
            file_extension=source.file_extension,
            storage_options=dict(source.storage_options),
            snapshot_id=source.snapshot_id,
            source_table=source.source_table,
            catalog_uri=source.catalog_uri,
        )
        return self._engine.register_table(reg)

    def build_federated_plan(self, context: ApexSessionContext, sql: str) -> dict[str, Any]:
        """Compile a DataFusion execution plan enriched with referenced ``ApexSessionContext`` bindings."""
        compiled_sql, param_values, logical_binds = self._compile_apex_binds_detailed(context, sql)
        plan = self._engine.explain_plan(compiled_sql, param_values=param_values or None)
        return self._enrich_plan(plan, context, logical_binds)

    async def abuild_federated_plan(self, context: ApexSessionContext, sql: str) -> dict[str, Any]:
        """Materialize pending async relational tables and return an enriched DataFusion execution plan."""
        compiled_sql, param_values, logical_binds = self._compile_apex_binds_detailed(context, sql)
        plan = await self._engine.aexplain_plan(compiled_sql, param_values=param_values or None)
        return self._enrich_plan(plan, context, logical_binds)

    def execute_arrow(self, context: ApexSessionContext, sql: str) -> Any:
        """Execute a federated SQL query with bound APEX session parameters and return a PyArrow Table."""
        compiled_sql, param_values = self._compile_apex_binds(context, sql)
        return self._engine.execute_arrow(compiled_sql, param_values=param_values or None)

    async def aexecute_arrow(self, context: ApexSessionContext, sql: str) -> Any:
        """Execute a federated SQL query asynchronously off the event loop and return a PyArrow Table."""
        compiled_sql, param_values = self._compile_apex_binds(context, sql)
        return await self._engine.aexecute_arrow(compiled_sql, param_values=param_values or None)

    def stream_arrow_ipc(self, context: ApexSessionContext, sql: str) -> bytes:
        """Execute a federated SQL query and serialize the result as Arrow IPC stream bytes."""
        compiled_sql, param_values = self._compile_apex_binds(context, sql)
        return self._engine.stream_arrow_ipc(compiled_sql, param_values=param_values or None)

    async def astream_arrow_ipc(self, context: ApexSessionContext, sql: str) -> bytes:
        """Execute a federated SQL query asynchronously and serialize the result as Arrow IPC stream bytes."""
        compiled_sql, param_values = self._compile_apex_binds(context, sql)
        return await self._engine.astream_arrow_ipc(compiled_sql, param_values=param_values or None)

    @staticmethod
    def _compile_apex_binds(context: ApexSessionContext, sql: str) -> tuple[str, dict[str, Any]]:
        """Compile Oracle APEX ``:BIND`` placeholders into DataFusion ``$BIND`` parameters."""
        compiled_sql, param_values, _ = ApexFederatedQuery._compile_apex_binds_detailed(context, sql)
        return compiled_sql, param_values

    @staticmethod
    def _compile_apex_binds_detailed(
        context: ApexSessionContext,
        sql: str,
    ) -> tuple[str, dict[str, Any], dict[str, Any]]:
        """Compile APEX ``:BIND`` placeholders returning ``(compiled_sql, param_values, logical_binds)``."""
        if not sql or not sql.strip():
            raise ValueError("Federated SQL query must not be blank")
        all_binds = _session_binds(context)
        upper_page_index: dict[str, list[str]] = {}
        for key in all_binds:
            if key not in _APEX_SYSTEM_BIND_KEYS:
                upper_page_index.setdefault(key.upper(), []).append(key)
        param_values: dict[str, Any] = {}
        logical_binds: dict[str, Any] = {}
        safe_placeholder_by_key: dict[str, str] = {}
        synthetic_idx = 0
        out: list[str] = []
        n = len(sql)
        i = 0

        while i < n:
            ch = sql[i]
            if ch == "'":
                end = _scan_single_quoted(sql, i)
                out.append(sql[i:end])
                i = end
                continue
            if ch == '"':
                end = _scan_double_quoted(sql, i)
                out.append(sql[i:end])
                i = end
                continue
            if ch == "$":
                end_dollar = _scan_dollar_quoted(sql, i)
                if end_dollar is not None:
                    out.append(sql[i:end_dollar])
                    i = end_dollar
                    continue
                out.append(ch)
                i += 1
                continue
            if ch == "-" and i + 1 < n and sql[i + 1] == "-":
                nl = sql.find("\n", i + 2)
                end = n if nl == -1 else nl + 1
                out.append(sql[i:end])
                i = end
                continue
            if ch == "/" and i + 1 < n and sql[i + 1] == "*":
                end = _scan_block_comment(sql, i)
                out.append(sql[i:end])
                i = end
                continue
            if ch == ":":
                if i + 1 < n and sql[i + 1] == ":":
                    j = i + 2
                    while j < n and sql[j] == ":":
                        j += 1
                    out.append(sql[i:j])
                    i = j
                    continue
                if i + 1 < n and sql[i + 1].isascii() and (sql[i + 1].isalpha() or sql[i + 1] == "_"):
                    j = i + 2
                    while j < n and sql[j].isascii() and (sql[j].isalnum() or sql[j] in ("_", "$", "#")):
                        j += 1
                    bind_name = sql[i + 1 : j]
                    canonical_key, value = _resolve_apex_bind(bind_name, all_binds, upper_page_index)
                    if "$" in canonical_key or "#" in canonical_key:
                        placeholder = safe_placeholder_by_key.get(canonical_key)
                        if placeholder is None:
                            while True:
                                candidate = f"__vtb_bind_{synthetic_idx}"
                                synthetic_idx += 1
                                if candidate not in all_binds and candidate not in param_values:
                                    placeholder = candidate
                                    safe_placeholder_by_key[canonical_key] = placeholder
                                    break
                    else:
                        placeholder = canonical_key
                    param_values[placeholder] = value
                    logical_binds[canonical_key] = value
                    out.append(f"${placeholder}")
                    i = j
                    continue
                out.append(":")
                i += 1
                continue
            out.append(ch)
            i += 1

        return "".join(out), param_values, logical_binds

    def _enrich_plan(
        self,
        plan: dict[str, Any],
        context: ApexSessionContext,
        used_binds: dict[str, Any],
    ) -> dict[str, Any]:
        alias_by_lower = {name.lower(): name for name in self._engine.tables}
        referenced_tables = [alias_by_lower.get(name.lower(), name) for name in plan.get("referenced_tables", ())]
        return {
            **plan,
            "referenced_tables": referenced_tables,
            "apex_session": {
                "app_id": context.app_id,
                "page_id": context.page_id,
                "session_id": context.session_id,
                "app_user": context.app_user,
            },
            "session_binds": dict(used_binds),
        }


def _session_binds(context: ApexSessionContext) -> dict[str, Any]:
    binds: dict[str, Any] = {k: v for k, v in context.page_items.items() if k.upper() not in _APEX_SYSTEM_BIND_KEYS}
    binds["APP_ID"] = context.app_id
    binds["APP_PAGE_ID"] = context.page_id
    binds["APP_SESSION"] = context.session_id
    binds["APP_USER"] = context.app_user
    return binds


def _resolve_apex_bind(
    bind_name: str,
    all_binds: dict[str, Any],
    upper_page_index: dict[str, list[str]],
) -> tuple[str, Any]:
    upper_name = bind_name.upper()
    if upper_name in _APEX_SYSTEM_BIND_KEYS:
        return upper_name, all_binds[upper_name]
    if bind_name in all_binds:
        return bind_name, all_binds[bind_name]
    matches = upper_page_index.get(upper_name, [])
    if len(matches) == 1:
        matched_key = matches[0]
        return matched_key, all_binds[matched_key]
    if len(matches) > 1:
        raise KeyError(f"Ambiguous APEX session parameter: :{bind_name}")
    raise KeyError(f"Unbound APEX session parameter: :{bind_name}")


def _scan_single_quoted(sql: str, start: int) -> int:
    n = len(sql)
    is_escape_str = (
        start > 0
        and sql[start - 1] in ("E", "e")
        and (start == 1 or not (sql[start - 2].isalnum() or sql[start - 2] in ("_", "$")))
    )
    i = start + 1
    while i < n:
        if is_escape_str and sql[i] == "\\" and i + 1 < n:
            i += 2
            continue
        if sql[i] == "'":
            if i + 1 < n and sql[i + 1] == "'":
                i += 2
                continue
            return i + 1
        i += 1
    raise ValueError("Unterminated SQL string literal")


def _scan_double_quoted(sql: str, start: int) -> int:
    n = len(sql)
    i = start + 1
    while i < n:
        if sql[i] == '"':
            if i + 1 < n and sql[i + 1] == '"':
                i += 2
                continue
            return i + 1
        i += 1
    raise ValueError("Unterminated SQL quoted identifier")


def _scan_dollar_quoted(sql: str, start: int) -> int | None:
    if start > 0 and (sql[start - 1].isalnum() or sql[start - 1] in ("_", "$", "#")):
        return None
    n = len(sql)
    if start + 1 >= n:
        return None
    if sql[start + 1] == "$":
        tag_end = start + 2
    elif sql[start + 1].isascii() and (sql[start + 1].isalpha() or sql[start + 1] == "_"):
        j = start + 2
        while j < n and sql[j].isascii() and (sql[j].isalnum() or sql[j] == "_"):
            j += 1
        if j >= n or sql[j] != "$":
            return None
        tag_end = j + 1
    else:
        return None
    tag = sql[start:tag_end]
    close_idx = sql.find(tag, tag_end)
    if close_idx == -1:
        raise ValueError("Unterminated SQL dollar-quoted string literal")
    return close_idx + len(tag)


def _scan_block_comment(sql: str, start: int) -> int:
    n = len(sql)
    i = start + 2
    depth = 1
    while i < n and depth > 0:
        if sql[i] == "/" and i + 1 < n and sql[i + 1] == "*":
            depth += 1
            i += 2
        elif sql[i] == "*" and i + 1 < n and sql[i + 1] == "/":
            depth -= 1
            i += 2
        else:
            i += 1
    if depth > 0:
        raise ValueError("Unterminated SQL block comment")
    return i


def _validate_relational_uri_scheme(alias: str, uri: str, source_format: str) -> None:
    cleaned = uri.strip()
    if not cleaned or "://" not in cleaned:
        msg = f"Relational table {alias!r} requires a valid database URI, got {uri!r}"
        raise ImproperConfigurationError(msg)
    scheme = urlparse(cleaned).scheme.lower()
    base_scheme = scheme.split("+", 1)[0]
    allowed = _RELATIONAL_FORMAT_SCHEMES.get(source_format, frozenset())
    if scheme not in allowed and base_scheme not in allowed:
        msg = f"URI scheme {scheme!r} does not match relational format {source_format!r} for table {alias!r}"
        raise ImproperConfigurationError(msg)


def _redact_federated_uri(uri: str) -> str:
    token = "[REDACTED]"
    parsed = urlparse(uri)
    redacted_query = parsed.query
    if parsed.query:
        pairs = parse_qsl(parsed.query, keep_blank_values=True)
        if any(k.lower() in REDACTED_URI_QUERY_KEYS for k, _ in pairs):
            redacted_pairs = [(k, token if k.lower() in REDACTED_URI_QUERY_KEYS else v) for k, v in pairs]
            redacted_query = urlencode(redacted_pairs)
    redacted_netloc = parsed.netloc
    if "@" in parsed.netloc:
        userinfo, host_part = parsed.netloc.rsplit("@", 1)
        if ":" in userinfo:
            username, _ = userinfo.split(":", 1)
            redacted_netloc = f"{username}:{token}@{host_part}"
        else:
            redacted_netloc = f"{token}@{host_part}"
    if redacted_netloc == parsed.netloc and redacted_query == parsed.query:
        return uri
    return urlunparse(parsed._replace(netloc=redacted_netloc, query=redacted_query))


def _validate_non_blank(value: str, label: str) -> None:
    if not value or not value.strip():
        raise ValueError(f"{label} must not be blank")


def _validate_positive_finite(value: float, label: str) -> None:
    if isinstance(value, bool) or not math.isfinite(value) or value <= 0.0:
        raise ValueError(f"{label} must be a finite positive number")


def _serialize_item_value(value: Any) -> str:
    if isinstance(value, str):
        return value
    if isinstance(value, (dict, list, tuple, bool)):
        return encode_json(value)
    return str(value)
