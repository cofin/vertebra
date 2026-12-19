"""Shared-memory connection broker transport and statement cache."""

import asyncio
import contextlib
import os
import re
import threading
import time
from collections import deque
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, Final, Literal, Self
from weakref import WeakKeyDictionary

import msgspec

from vertebra._vertebra import (
    BrokerAttachClient,
    BrokerEngineRegistry,
    LeaseBroker,
    NotSupportedError,
    ReclaimedLease,
    StatementCache,
    stable_hash64,
)
from vertebra.extensions.broker._config import (
    BrokerConfig,
    BrokerMetrics,
    ChannelMessage,
    PoolMetrics,
    StatementPlan,
)
from vertebra.extensions.broker._lease import (
    AsyncBrokerLeaseSource,
    AsyncConnectionLease,
    SyncBrokerLeaseSource,
    SyncConnectionLease,
    _BaseConnectionLease,
)
from vertebra.extensions.broker._stream import (
    AsyncBrokerStream,
    SyncBrokerStream,
)
from vertebra.extensions.broker.dbrpc import (
    DBRPC_VERSION,
    DBRPCOp,
    DBRPCRequest,
    DBRPCResponse,
    checked_response,
    encode_dbrpc_request,
)
from vertebra.extensions.broker.errors import (
    BrokerAttachError,
    BrokerAuthenticationError,
    BrokerSegmentInUseError,
    LeaseQuarantinedError,
)
from vertebra.utils.concurrency import SyncPool
from vertebra.utils.serializers import decode_msgpack, encode_msgpack_bytes

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Iterator

__all__ = (
    "AsyncBrokerLeaseSource",
    "AsyncBrokerStream",
    "AsyncBrokerTransport",
    "AsyncConnectionLease",
    "BrokerConfig",
    "BrokerMetrics",
    "ChannelMessage",
    "PoolMetrics",
    "StatementPlan",
    "SyncBrokerLeaseSource",
    "SyncBrokerStream",
    "SyncBrokerTransport",
    "SyncConnectionLease",
)


class _PoolRoute(msgspec.Struct, frozen=True, kw_only=True):
    """Primary and named read-replica route metadata for a broker pool."""

    pool_name: str
    primary_url: str
    replica_map: dict[str, str]
    replica_urls: dict[str, str]
    replica_bind_keys: tuple[str, ...]


class _BaseBrokerTransport:
    """Shared base for shared-memory connection broker transports."""

    _DIALECT_TAGS = {
        "postgresql": 1,
        "postgres": 1,
        "mysql": 2,
        "mariadb": 2,
        "sqlite": 3,
        "oracle": 4,
        "mssql": 5,
        "sqlserver": 5,
        "duckdb": 6,
        "bigquery": 7,
        "spanner": 8,
        "spangres": 9,
        "db2": 15,
        "sybase": 16,
        "ase": 16,
    }

    _SUPPORTED_BROKER_DIALECT_TAGS: Final[frozenset[int]] = frozenset({1, 2, 3, 4, 5, 6, 15, 16})
    _SAVEPOINT_NAME_RE: Final[re.Pattern[str]] = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$", re.ASCII)

    def __init__(
        self,
        config: BrokerConfig | None = None,
        *,
        native: LeaseBroker | None = None,
    ) -> None:
        config_omitted = config is None
        raw_cfg = config if config is not None else BrokerConfig()
        self._config = raw_cfg

        if raw_cfg.role not in ("owner", "worker"):
            raise ValueError(f"unsupported broker role: {raw_cfg.role!r}")

        self._created: bool = False
        self._native: LeaseBroker
        if native is not None:
            self._native = native
        elif self._config.role == "worker" and self._config.socket_path:
            self._native = self._attach_unix_socket(self._config.socket_path)
        elif self._config.shm_name:
            self._native, self._created = self._attach_named_segment(self._config.shm_name)
        elif self._config.role == "worker" or config_omitted:
            env_broker = LeaseBroker.from_env()
            if env_broker is not None:
                self._native = env_broker
            elif self._config.role == "worker":
                raise BrokerAttachError("worker broker role requires shm_name, socket_path, or inherited SHM FD")
            else:
                self._native = LeaseBroker(
                    self._config.pool_size,
                    self._config.max_overflow,
                    self._config.statement_cache_capacity,
                    max_partitions=self._config.max_partitions,
                    max_tracked_segments=self._config.max_tracked_segments,
                )
                self._created = True
        else:
            self._native = LeaseBroker(
                self._config.pool_size,
                self._config.max_overflow,
                self._config.statement_cache_capacity,
                max_partitions=self._config.max_partitions,
                max_tracked_segments=self._config.max_tracked_segments,
            )
            self._created = True

        colocated_cache = self._native.statement_cache()
        self._stmt_cache = (
            colocated_cache if colocated_cache is not None else StatementCache(self._config.statement_cache_capacity)
        )
        self._active_leases: dict[str, _BaseConnectionLease] = {}
        self._pinned_sessions: dict[str, _BaseConnectionLease] = {}
        self._tx_routes: dict[str, tuple[int, int]] = {}
        self._partitions: dict[str, int] = {}
        self._partition_names: dict[int, str] = {}
        self._pool_routes: dict[str, _PoolRoute] = {}
        self._route_cursors: dict[str, int] = {}
        self._pool_counters: dict[str, dict[str, int]] = {}
        self._lease_partitions: dict[tuple[int, int], str] = {}
        self._lease_partition_ids: dict[tuple[int, int], int] = {}
        self._quarantined_partitions: dict[tuple[int, int], str] = {}
        self._quarantined_partition_ids: dict[tuple[int, int], int] = {}
        self._request_seq = 0
        self._closed = False
        self._lock = threading.Lock()

    @property
    def config(self) -> BrokerConfig:
        """Return immutable broker configuration bound to this transport."""
        return self._config

    @property
    def owner_pid(self) -> int | None:
        """Return PID owning the attached named segment, when available."""
        return self._native.owner_pid

    @property
    def created(self) -> bool:
        """Return whether this transport created the underlying segment."""
        return self._created

    @property
    def shm_fd(self) -> int | None:
        """Return underlying shared-memory file descriptor when available."""
        return self._native.shm_fd

    @property
    def shm_size(self) -> int:
        """Return total size in bytes of the shared-memory broker region."""
        return self._native.shm_size

    @property
    def stmt_offset(self) -> int:
        """Return byte offset of the co-located statement cache within the SHM region."""
        return self._native.stmt_offset

    @property
    def stmt_capacity(self) -> int:
        """Return slot capacity of the co-located statement cache."""
        return self._native.stmt_capacity

    @classmethod
    def from_fd(
        cls,
        fd: int,
        size: int = 0,
        config: BrokerConfig | None = None,
    ) -> Self:
        """Attach a broker transport to an inherited shared-memory file descriptor."""
        cfg = config or BrokerConfig()
        native = LeaseBroker.from_fd(fd, size)
        return cls(config=cfg, native=native)

    def unlink(self) -> bool:
        """Unlink the owned POSIX shared-memory segment name while keeping active mappings valid."""
        return self._native.unlink()

    def register_partition(
        self,
        pool_key: str,
        pool_size: int | None = None,
        max_overflow: int | None = None,
    ) -> int:
        """Idempotently register a named partition keyed by deterministic ``stable_hash64(pool_key)``."""
        key_hash = stable_hash64(pool_key)
        eff_pool = self._config.pool_size if pool_size is None else pool_size
        eff_overflow = self._config.max_overflow if max_overflow is None else max_overflow
        try:
            part_id = self._native.register_partition(key_hash, eff_pool, eff_overflow)
        except (RuntimeError, ValueError) as exc:
            raise BrokerAttachError(f"failed to register partition {pool_key!r}: {exc}") from exc
        with self._lock:
            self._partitions[pool_key] = part_id
            self._partition_names[part_id] = pool_key
            self._pool_counters.setdefault(pool_key, self._empty_pool_counters())
        return part_id

    def register_pool_routes(
        self,
        pool_name: str,
        *,
        primary_url: str,
        replica_urls: Mapping[str, str] | Sequence[str] = (),
        pool_size: int | None = None,
        max_overflow: int | None = None,
    ) -> dict[str, int]:
        """Register primary and read-replica partitions and routing metadata for ``pool_name``."""
        if not pool_name:
            raise ValueError("pool_name must not be empty")
        replica_entries = _normalize_replica_urls(pool_name, replica_urls)
        routes: dict[str, int] = {
            pool_name: self.register_partition(pool_name, pool_size=pool_size, max_overflow=max_overflow),
        }
        for _, bind_key, _ in replica_entries:
            routes[bind_key] = self.register_partition(bind_key, pool_size=pool_size, max_overflow=max_overflow)
        route_state = _PoolRoute(
            pool_name=pool_name,
            primary_url=primary_url,
            replica_map={rname: bind_key for rname, bind_key, _ in replica_entries},
            replica_urls={rname: url for rname, _, url in replica_entries},
            replica_bind_keys=tuple(bind_key for _, bind_key, _ in replica_entries),
        )
        with self._lock:
            self._pool_routes[pool_name] = route_state
            self._route_cursors[pool_name] = 0
        return routes

    def resolve_route_bind_key(
        self,
        pool_name: str,
        *,
        role: str = "primary",
        replica_name: str | None = None,
    ) -> str:
        """Resolve the partition bind key for ``pool_name`` using ``role`` and optional ``replica_name``."""
        if role not in ("primary", "read"):
            raise ValueError(f"unsupported broker route role: {role!r}")
        with self._lock:
            route = self._pool_routes.get(pool_name)
            if replica_name is not None:
                if route is not None:
                    resolved = route.replica_map.get(replica_name)
                    if resolved is None:
                        raise KeyError(f"unknown replica {replica_name!r} for pool {pool_name!r}")
                    return resolved
                candidate = f"{pool_name}:replica:{replica_name}"
                if candidate in self._partitions:
                    return candidate
            elif role == "primary":
                return pool_name
            else:
                if route is not None and route.replica_bind_keys:
                    idx = self._route_cursors.get(pool_name, 0) % len(route.replica_bind_keys)
                    self._route_cursors[pool_name] = idx + 1
                    return route.replica_bind_keys[idx]
                return pool_name

        candidate = f"{pool_name}:replica:{replica_name}"
        if (
            self._native.partition_count() > 0
            and self._native.lookup_partition(self._bind_key_hash(candidate)) is not None
        ):
            return candidate
        raise KeyError(f"unknown replica {replica_name!r} for pool {pool_name!r}")

    def reclaim_worker(self, worker_pid: int) -> int:
        """Reclaim all leases held by a dead worker process."""
        reclaimed = self._reclaim_worker_leases_impl(worker_pid)
        return len(reclaimed)

    def active_leases_for_worker(self, worker_pid: int) -> list[tuple[int, int, int]]:
        """Return active (pool_id, slot_index, generation) tuples for worker_pid."""
        return list(self._native.active_leases_for_worker(worker_pid))

    def quarantined_count(self) -> int:
        """Return count of currently quarantined connection slots."""
        return self._native.quarantined_count()

    def invalidate_statements(
        self,
        *,
        dialect: str | None = None,
        raw_sql: str | None = None,
    ) -> None:
        """Invalidate all, dialect-scoped, or exact cached statement plans in shared memory."""
        if dialect is None:
            if raw_sql is not None:
                raise ValueError("dialect is required when invalidating a specific statement")
            self._stmt_cache.invalidate_all()
            return
        dialect_tag = self._DIALECT_TAGS.get(dialect.lower())
        if dialect_tag is None:
            raise ValueError(f"unsupported broker statement dialect: {dialect!r}")
        raw_bytes = raw_sql.encode("utf-8") if raw_sql is not None else None
        self._stmt_cache.invalidate(dialect_tag, raw_bytes)

    def get_or_compile_statement(
        self,
        dialect: str,
        raw_sql: str,
        compiler: "Callable[[str], tuple[str, tuple[str, ...]]]",
    ) -> StatementPlan:
        """Query statement plan from shared memory or compile and publish it."""
        dialect_tag = self._DIALECT_TAGS.get(dialect.lower())
        if dialect_tag is None:
            raise ValueError(f"unsupported broker statement dialect: {dialect!r}")
        raw_bytes = raw_sql.encode("utf-8")

        cached = self._stmt_cache.lookup(dialect_tag, raw_bytes)
        if cached is not None:
            param_names = tuple(decode_msgpack(cached.param_plan)) if cached.param_plan else ()
            return StatementPlan(
                sql_hash=cached.sql_hash,
                dialect=dialect,
                compiled_sql=cached.compiled_sql.decode("utf-8"),
                param_names=param_names,
            )

        compiled_sql, param_names = compiler(raw_sql)
        compiled_bytes = compiled_sql.encode("utf-8")
        param_bytes = encode_msgpack_bytes(list(param_names)) if param_names else b""

        self._stmt_cache.insert(
            dialect_tag=dialect_tag,
            raw_sql=raw_bytes,
            param_count=len(param_names),
            compiled_sql=compiled_bytes,
            param_plan=param_bytes,
        )

        return StatementPlan(
            sql_hash=stable_hash64(bytes((dialect_tag,)) + raw_bytes),
            dialect=dialect,
            compiled_sql=compiled_sql,
            param_names=param_names,
        )

    def metrics(self) -> BrokerMetrics:
        """Return live metrics snapshot across processes."""
        stats = self._native.stats()
        stmt_stats = self._stmt_cache.stats()
        with self._lock:
            partition_items = [
                (pool_name, pool_id, dict(self._pool_counters.get(pool_name, self._empty_pool_counters())))
                for pool_name, pool_id in self._partitions.items()
            ]
        pools: dict[str, PoolMetrics] = {}
        for pool_name, pool_id, counts in partition_items:
            shm_stats = self._native.partition_stats(self._bind_key_hash(pool_name))
            if shm_stats is not None:
                pools[pool_name] = PoolMetrics(
                    pool_name=pool_name,
                    pool_id=pool_id,
                    active_leases=shm_stats.active_leases,
                    quarantined=shm_stats.quarantined,
                    total_acquired=shm_stats.total_acquired,
                    total_released=shm_stats.total_released,
                    total_reclaimed=shm_stats.total_reclaimed,
                    total_quarantined=shm_stats.total_quarantined,
                    total_disposed=shm_stats.total_disposed,
                )
            else:
                pools[pool_name] = PoolMetrics(
                    pool_name=pool_name,
                    pool_id=pool_id,
                    active_leases=counts["active_leases"],
                    quarantined=counts["quarantined"],
                    total_acquired=counts["total_acquired"],
                    total_released=counts["total_released"],
                    total_reclaimed=counts["total_reclaimed"],
                    total_quarantined=counts["total_quarantined"],
                    total_disposed=counts["total_disposed"],
                )
        return BrokerMetrics(
            active_leases=stats.active_leases,
            primary_in_use=stats.primary_in_use,
            overflow_in_use=stats.overflow_in_use,
            waiting_threads=stats.waiting_threads,
            quarantined=stats.quarantined,
            total_acquired=stats.total_acquired,
            total_released=stats.total_released,
            total_expired=stats.total_expired,
            total_timeouts=stats.total_timeouts,
            total_reclaimed=stats.total_reclaimed,
            total_quarantined=stats.total_quarantined,
            total_disposed=stats.total_disposed,
            statement_cache_hits=stmt_stats.hits,
            statement_cache_misses=stmt_stats.misses,
            statement_cache_evictions=stmt_stats.evictions,
            pools=pools,
        )

    def _next_request_id(self) -> int:
        with self._lock:
            self._request_seq += 1
            return self._request_seq

    def _attach_unix_socket(self, socket_path: str) -> LeaseBroker:
        if not self._config.attach_secret:
            raise BrokerAuthenticationError("attach_secret is required when attaching over Unix domain socket")
        raw_fd, shm_size = BrokerAttachClient.attach(
            socket_path,
            self._config.attach_secret,
            self._config.acquire_timeout_ms,
        )
        try:
            return LeaseBroker.from_fd(raw_fd, shm_size)
        finally:
            BrokerAttachClient.close_handle(raw_fd)

    @staticmethod
    def _extract_owner_pid(name: str, exc: BaseException) -> int | None:
        pid = LeaseBroker.probe_owner_pid(name)
        if pid is not None:
            return pid
        text = str(exc)
        marker = "owner_pid="
        idx = text.find(marker)
        if idx >= 0:
            digits = []
            for ch in text[idx + len(marker) :]:
                if ch.isdigit():
                    digits.append(ch)
                else:
                    break
            if digits:
                return int("".join(digits))
        return None

    def _attach_named_segment(self, name: str) -> tuple[LeaseBroker, bool]:
        if self._config.role == "owner":
            try:
                return LeaseBroker.open_or_create_named(
                    name,
                    self._config.pool_size,
                    self._config.max_overflow,
                    self._config.statement_cache_capacity,
                    max_partitions=self._config.max_partitions,
                    max_tracked_segments=self._config.max_tracked_segments,
                )
            except (OSError, RuntimeError, TimeoutError, ValueError) as exc:
                owner_pid = self._extract_owner_pid(name, exc)
                if isinstance(exc, FileExistsError) or owner_pid is not None:
                    raise BrokerSegmentInUseError(name, owner_pid=owner_pid, message=str(exc)) from exc
                raise BrokerAttachError(f"failed to attach owner broker segment {name!r}: {exc}") from exc

        try:
            native = LeaseBroker.open_named(
                name,
                self._config.pool_size,
                self._config.max_overflow,
                self._config.statement_cache_capacity,
                max_partitions=self._config.max_partitions,
            )
        except (OSError, RuntimeError, TimeoutError, ValueError) as exc:
            owner_pid = self._extract_owner_pid(name, exc)
            if isinstance(exc, FileExistsError) or (not isinstance(exc, FileNotFoundError) and owner_pid is not None):
                raise BrokerSegmentInUseError(name, owner_pid=owner_pid, message=str(exc)) from exc
            raise BrokerAttachError(f"worker failed to attach to broker segment {name!r}: {exc}") from exc
        else:
            return native, False

    @staticmethod
    def _empty_pool_counters() -> dict[str, int]:
        return {
            "active_leases": 0,
            "quarantined": 0,
            "total_acquired": 0,
            "total_released": 0,
            "total_reclaimed": 0,
            "total_quarantined": 0,
            "total_disposed": 0,
        }

    @staticmethod
    def _ensure_not_quarantined(lease: _BaseConnectionLease, message: str) -> None:
        if lease.quarantined:
            raise LeaseQuarantinedError(lease.slot_index, lease.generation, message)

    @staticmethod
    def _bind_key_hash(bind_key: str | None) -> int:
        if bind_key is None:
            return 0
        if bind_key == "default":
            return _DEFAULT_BIND_KEY_HASH
        return stable_hash64(bind_key)

    def _resolve_partition(self, partition: int | None, bind_key: str | None, bind_hash: int) -> int | None:
        if partition is not None or bind_key is None:
            return partition
        if self._native.partition_count() == 0:
            return None
        with self._lock:
            resolved = self._partitions.get(bind_key)
        if resolved is not None:
            return resolved
        looked_up = self._native.lookup_partition(bind_hash)
        if looked_up is not None:
            with self._lock:
                self._partitions.setdefault(bind_key, looked_up)
                self._partition_names.setdefault(looked_up, bind_key)
            return looked_up
        return None

    def _resolve_acquire_target(
        self,
        bind_key: str | None,
        partition: int | None,
        role: Literal["primary", "read"] | None,
        replica_name: str | None,
    ) -> tuple[str | None, str, int, int | None]:
        """Resolve effective bind key, hash, and partition for sync and async ``acquire``."""
        effective_bind_key = bind_key
        if role is not None or replica_name is not None:
            if bind_key is None:
                raise ValueError("bind_key must not be None when routing by role or replica_name")
            effective_role = role if role is not None else "read"
            effective_bind_key = self.resolve_route_bind_key(
                bind_key,
                role=effective_role,
                replica_name=replica_name,
            )
        resolved_bind_key = effective_bind_key if effective_bind_key is not None else ""
        bind_hash = self._bind_key_hash(effective_bind_key)
        resolved_partition = self._resolve_partition(partition, effective_bind_key, bind_hash)
        return effective_bind_key, resolved_bind_key, bind_hash, resolved_partition

    def _register_acquired_lease(
        self,
        lease: _BaseConnectionLease,
        slot_index: int,
        generation: int,
        partition: int | None,
        bind_key: str,
    ) -> str:
        """Record active lease ownership and partition mapping under a single lock acquisition."""
        with self._lock:
            self._active_leases[lease.lease_id] = lease
            if partition is not None:
                pool_name = self._partition_names.get(partition, bind_key or f"partition-{partition}")
                self._lease_partitions[(slot_index, generation)] = pool_name
                self._lease_partition_ids[(slot_index, generation)] = partition
                self._pool_counters.setdefault(pool_name, self._empty_pool_counters())
                self._pool_counters[pool_name]["total_acquired"] += 1
                self._pool_counters[pool_name]["active_leases"] += 1
                return pool_name
        return bind_key

    def _build_lease[TLease: _BaseConnectionLease](
        self,
        lease_cls: type[TLease],
        grant: Any,
        worker: int,
        resolved_partition: int | None,
        resolved_bind_key: str,
    ) -> TLease:
        """Construct and register a sync or async lease wrapper from a native SHM grant."""
        resolved_pool_id = resolved_partition if resolved_partition is not None else 0
        lease = lease_cls(
            lease_id=f"{grant.slot_index}:{grant.generation}",
            worker_id=worker,
            acquired_at_ns=grant.acquired_ns,
            ttl_ns=grant.expiry_ns - grant.acquired_ns if grant.expiry_ns > 0 else 0,
            bind_key=resolved_bind_key,
            is_overflow=grant.is_overflow,
            slot_index=grant.slot_index,
            generation=grant.generation,
            transport=self,
            pool_id=resolved_pool_id,
            pool_name=resolved_bind_key,
        )
        lease.pool_name = self._register_acquired_lease(
            lease,
            grant.slot_index,
            grant.generation,
            resolved_partition,
            resolved_bind_key,
        )
        return lease

    def _record_pool_release(self, slot_index: int, generation: int) -> int | None:
        with self._lock:
            pool_name = self._lease_partitions.pop((slot_index, generation), None)
            partition_id = self._lease_partition_ids.pop((slot_index, generation), None)
            if pool_name and pool_name in self._pool_counters:
                counters = self._pool_counters[pool_name]
                if counters["active_leases"] > 0:
                    counters["active_leases"] -= 1
                counters["total_released"] += 1
            if pool_name and pool_name in self._partitions:
                return self._partitions[pool_name]
            return partition_id

    def _record_pool_quarantine(
        self,
        slot_index: int,
        old_generation: int,
        new_generation: int,
        pool_id: int | None = None,
        *,
        reclaimed: bool = False,
    ) -> None:
        with self._lock:
            pool_name = self._lease_partitions.pop((slot_index, old_generation), None)
            partition_id = self._lease_partition_ids.pop((slot_index, old_generation), None)
            if partition_id is None and pool_id is not None and pool_id in self._partition_names:
                partition_id = pool_id
            if not pool_name and pool_id is not None:
                pool_name = self._partition_names.get(pool_id, "")
            if partition_id is not None:
                self._quarantined_partition_ids[(slot_index, new_generation)] = partition_id
            if pool_name and pool_name in self._pool_counters:
                counters = self._pool_counters[pool_name]
                if counters["active_leases"] > 0:
                    counters["active_leases"] -= 1
                counters["quarantined"] += 1
                counters["total_quarantined"] += 1
                if reclaimed:
                    counters["total_reclaimed"] += 1
                self._quarantined_partitions[(slot_index, new_generation)] = pool_name

    def _record_pool_dispose(self, slot_index: int, generation: int) -> int | None:
        with self._lock:
            pool_name = self._quarantined_partitions.pop((slot_index, generation), None)
            partition_id = self._quarantined_partition_ids.pop((slot_index, generation), None)
            if pool_name and pool_name in self._pool_counters:
                counters = self._pool_counters[pool_name]
                if counters["quarantined"] > 0:
                    counters["quarantined"] -= 1
                counters["total_disposed"] += 1
            if pool_name and pool_name in self._partitions:
                return self._partitions[pool_name]
            return partition_id

    def _on_slot_freed(self, partition: int | None) -> None:
        """Hook invoked after a local release or quarantined disposal frees a slot."""

    @staticmethod
    def _parse_lease_id(lease_id: str) -> tuple[int, int]:
        parts = lease_id.split(":")
        if len(parts) != 2:
            raise ValueError(f"malformed lease_id: {lease_id!r}")
        slot_str, gen_str = parts
        if not (
            slot_str
            and gen_str
            and slot_str.isascii()
            and slot_str.isdigit()
            and gen_str.isascii()
            and gen_str.isdigit()
        ):
            raise ValueError(f"malformed lease_id: {lease_id!r}")
        slot_idx = int(slot_str)
        gen = int(gen_str)
        if slot_idx > 0xFFFF_FFFF or gen > 0xFFFF_FFFF_FFFF_FFFF:
            raise ValueError(f"lease_id component out of range: {lease_id!r}")
        return slot_idx, gen

    def _renew_impl(self, lease: _BaseConnectionLease) -> None:
        with self._lock:
            if lease._quarantined:
                raise LeaseQuarantinedError(
                    lease.slot_index,
                    lease.generation,
                    "quarantined lease cannot be renewed",
                )
            if lease._released or self._active_leases.get(lease.lease_id) is not lease:
                raise RuntimeError(f"lease {lease.lease_id} is no longer active")
            try:
                self._native.heartbeat(lease.slot_index, lease.generation)
            except KeyError as exc:
                raise RuntimeError(f"lease {lease.lease_id} is stale or expired") from exc

    def _release_impl(self, lease_id: str) -> bool:
        """Release an acquired connection lease."""
        with self._lock:
            lease = self._active_leases.pop(lease_id, None)
            self._tx_routes.pop(lease_id, None)
            if lease is not None and lease._pinned_session_id is not None:
                self._pinned_sessions.pop(lease._pinned_session_id, None)

        if lease is not None:
            self._ensure_not_quarantined(lease, "quarantined lease cannot be released without disposal")
            released = self._native.release(lease.slot_index, lease.generation)
            if released:
                freed_partition = self._record_pool_release(lease.slot_index, lease.generation)
                self._on_slot_freed(freed_partition)
            return released

        slot_idx, gen = self._parse_lease_id(lease_id)
        released = self._native.release(slot_idx, gen)
        if released:
            freed_partition = self._record_pool_release(slot_idx, gen)
            self._on_slot_freed(freed_partition)
        return released

    def _resolve_slot_generation(
        self,
        target: _BaseConnectionLease | str | int | tuple[int, int],
        generation: int | None = None,
    ) -> tuple[_BaseConnectionLease | None, int, int]:
        if isinstance(target, _BaseConnectionLease):
            return target, target.slot_index, target.generation
        if isinstance(target, tuple):
            return None, int(target[0]), int(target[1])
        if generation is not None:
            return None, int(target), int(generation)
        if isinstance(target, str):
            with self._lock:
                pinned = self._pinned_sessions.get(target)
                if pinned is not None:
                    return pinned, pinned.slot_index, pinned.generation
                active = self._active_leases.get(target)
                if active is not None:
                    return active, active.slot_index, active.generation
            parts = target.split(":")
            if len(parts) == 2:
                return None, int(parts[0]), int(parts[1])
        raise ValueError(f"cannot resolve broker lease target: {target!r}")

    def _quarantine_impl(
        self,
        target: _BaseConnectionLease | str | tuple[int, int],
    ) -> None:
        lease, slot_idx, gen = self._resolve_slot_generation(target)
        self._native.quarantine(slot_idx, gen)
        pool_id = lease.pool_id if lease is not None else None
        if lease is not None:
            lease._quarantined = True
            lease._released = True
            lease._in_transaction = False
            with self._lock:
                self._active_leases.pop(lease.lease_id, None)
                self._tx_routes.pop(lease.lease_id, None)
                if lease._pinned_session_id is not None:
                    self._pinned_sessions.pop(lease._pinned_session_id, None)
        self._record_pool_quarantine(slot_idx, gen, gen, pool_id=pool_id)

    def _dispose_quarantined_impl(
        self,
        target: _BaseConnectionLease | int | tuple[int, int],
        generation: int | None = None,
    ) -> None:
        _, slot_idx, gen = self._resolve_slot_generation(target, generation)
        self._native.dispose_quarantined(slot_idx, gen)
        freed_partition = self._record_pool_dispose(slot_idx, gen)
        self._on_slot_freed(freed_partition)

    def _reclaim_worker_leases_impl(self, worker_pid: int) -> list[ReclaimedLease]:
        reclaimed = self._native.reclaim_worker_leases(worker_pid)
        with self._lock:
            to_remove = [lid for lid, lease in self._active_leases.items() if lease.worker_id == worker_pid]
            for lid in to_remove:
                removed = self._active_leases.pop(lid)
                self._tx_routes.pop(lid, None)
                removed._quarantined = True
                removed._released = True
                removed._in_transaction = False
                if removed._pinned_session_id is not None:
                    self._pinned_sessions.pop(removed._pinned_session_id, None)
        for item in reclaimed:
            self._record_pool_quarantine(
                item.slot_index,
                item.generation - 1 if item.generation > 0 else 0,
                item.generation,
                pool_id=item.pool_id,
                reclaimed=True,
            )
        return reclaimed

    @classmethod
    def _validate_tx_route(
        cls,
        dialect_tag: int,
        engine_pool_id: int | None,
    ) -> tuple[int, int] | None:
        if isinstance(dialect_tag, bool) or isinstance(engine_pool_id, bool):
            raise ValueError("dialect_tag and engine_pool_id must be integers, not bool")
        if dialect_tag == 0 and engine_pool_id is None:
            return None
        if dialect_tag <= 0 or engine_pool_id is None or engine_pool_id < 0:
            raise ValueError(
                "routed transaction requires positive dialect_tag and non-negative engine_pool_id together"
            )
        return dialect_tag, engine_pool_id

    def _validate_savepoint_request(
        self,
        lease: _BaseConnectionLease,
        name: str,
        dialect_tag: int,
        engine_pool_id: int,
    ) -> tuple[int, int]:
        if self._SAVEPOINT_NAME_RE.fullmatch(name) is None:
            raise ValueError(f"invalid savepoint name: {name!r}")
        route = self._validate_tx_route(dialect_tag, engine_pool_id)
        if route is None:
            raise ValueError("savepoint operations require a routed transaction")
        self._ensure_not_quarantined(lease, "cannot execute savepoint on a quarantined lease")
        with self._lock:
            active_route = self._tx_routes.get(lease.lease_id)
        if not lease.in_transaction or active_route is None:
            raise ValueError("savepoint operations require an active routed transaction")
        if active_route != route:
            raise ValueError("savepoint route does not match active transaction route")
        return route

    def _execute_dbrpc_impl(
        self,
        dialect_tag: int,
        engine_pool_id: int,
        op: DBRPCOp,
        *,
        sql: str = "",
        params: tuple[Any, ...] | list[Any] | dict[str, Any] = (),
        savepoint: str | None = None,
        lease: _BaseConnectionLease | None = None,
        chunk_rows: int = 0,
        request_id: int | None = None,
    ) -> DBRPCResponse:
        if isinstance(dialect_tag, bool) or dialect_tag not in self._SUPPORTED_BROKER_DIALECT_TAGS:
            raise NotSupportedError(f"unsupported broker dialect tag: {dialect_tag}")
        if lease is not None:
            self._ensure_not_quarantined(lease, "cannot execute DBRPC on a quarantined lease")
        req_id = request_id if request_id is not None else self._next_request_id()
        if isinstance(params, dict):
            resolved_params: tuple[Any, ...] | None = None
            resolved_named_params: dict[str, Any] | None = dict(params) if params else None
        else:
            resolved_params = tuple(params) or None
            resolved_named_params = None
        req = DBRPCRequest(
            version=DBRPC_VERSION,
            op=int(op),
            request_id=req_id,
            lease_slot=lease.slot_index if lease is not None else 0,
            lease_generation=lease.generation if lease is not None else 0,
            sql=sql or None,
            params=resolved_params,
            savepoint=savepoint,
            chunk_rows=chunk_rows,
            named_params=resolved_named_params,
        )
        raw = BrokerEngineRegistry.execute(dialect_tag, engine_pool_id, encode_dbrpc_request(req))
        return checked_response(raw, req_id)

    def _publish_impl(self, channel: str, payload: bytes, lease_id: str | None = None) -> ChannelMessage:
        """Publish a message to a named shared-memory channel."""
        ts_ns = time.time_ns()
        self._native.publish_channel(channel, payload, ts_ns, lease_id)
        return ChannelMessage(channel=channel, payload=payload, timestamp_ns=ts_ns, lease_id=lease_id)

    def _drain_channel_impl(self, channel: str) -> list[ChannelMessage]:
        """Drain buffered messages for channel from the shared-memory channel ring."""
        frames = self._native.drain_channel(channel)
        return [
            ChannelMessage(channel=ch, payload=data, timestamp_ns=ts_ns, lease_id=lid)
            for ch, data, ts_ns, lid in frames
        ]

    def _drain_all_channels_impl(self) -> list[ChannelMessage]:
        """Drain buffered messages across all channels from the shared-memory channel ring."""
        frames = self._native.drain_all_channels()
        return [
            ChannelMessage(channel=ch, payload=data, timestamp_ns=ts_ns, lease_id=lid)
            for ch, data, ts_ns, lid in frames
        ]

    def _get_pinned_session_impl(self, session_id: str) -> _BaseConnectionLease | None:
        """Return currently pinned lease for ``session_id`` if still valid."""
        with self._lock:
            return self._pinned_sessions.get(session_id)

    def _unpin_session_impl(self, session_id: str) -> _BaseConnectionLease | None:
        """Detach logical ``session_id`` affinity without releasing the underlying lease."""
        with self._lock:
            lease = self._pinned_sessions.pop(session_id, None)
            if lease is not None:
                lease._pinned_session_id = None
            return lease

    def _close_common(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._active_leases.clear()
            self._pinned_sessions.clear()
            self._tx_routes.clear()
        self._release_native_handles()

    def _release_native_handles(self) -> None:
        if self._created:
            unlink_fn = getattr(self._native, "unlink", None)
            if callable(unlink_fn):
                with contextlib.suppress(OSError, RuntimeError):
                    unlink_fn()
        native_close = getattr(self._native, "close", None)
        if callable(native_close):
            with contextlib.suppress(OSError, RuntimeError):
                native_close()
        stmt_close = getattr(self._stmt_cache, "close", None)
        if callable(stmt_close):
            with contextlib.suppress(OSError, RuntimeError):
                stmt_close()


class SyncBrokerTransport(_BaseBrokerTransport):
    """Production synchronous shared-memory connection broker and statement cache transport."""

    def acquire(
        self,
        worker_id: int | None = None,
        timeout_ms: int | None = None,
        bind_key: str | None = "default",
        timeout: float | None = None,
        partition: int | None = None,
        role: Literal["primary", "read"] | None = None,
        replica_name: str | None = None,
    ) -> SyncConnectionLease:
        """Acquire a connection lease synchronously, detaching GIL during wait."""
        worker = worker_id if worker_id is not None else os.getpid()
        effective_timeout = (
            int(timeout * 1000)
            if timeout is not None
            else (timeout_ms if timeout_ms is not None else self._config.acquire_timeout_ms)
        )
        ttl_ns = self._config.lease_ttl_ms * 1_000_000
        _, resolved_bind_key, bind_hash, resolved_partition = self._resolve_acquire_target(
            bind_key,
            partition,
            role,
            replica_name,
        )

        if resolved_partition is not None:
            grant = self._native.acquire_in(
                partition=resolved_partition,
                worker_pid=worker,
                ttl_ns=ttl_ns,
                timeout_ms=effective_timeout,
                bind_key_hash=bind_hash,
            )
        else:
            grant = self._native.acquire(
                worker_pid=worker,
                ttl_ns=ttl_ns,
                timeout_ms=effective_timeout,
                bind_key_hash=bind_hash,
            )
        if grant is None:
            raise TimeoutError("Connection broker pool exhausted")

        return self._build_lease(SyncConnectionLease, grant, worker, resolved_partition, resolved_bind_key)

    def release(self, lease_id: str) -> bool:
        """Release an acquired connection lease synchronously."""
        return self._release_impl(lease_id)

    def quarantine(self, target: _BaseConnectionLease | str | tuple[int, int]) -> None:
        """Move an active lease into quarantine until its session is explicitly disposed."""
        self._quarantine_impl(target)

    def dispose_quarantined(
        self,
        target: _BaseConnectionLease | int | tuple[int, int],
        generation: int | None = None,
    ) -> None:
        """Release a quarantined slot back into the free pool."""
        self._dispose_quarantined_impl(target, generation)

    def reclaim_worker_leases(self, worker_pid: int) -> list[ReclaimedLease]:
        """Transition all active leases held by ``worker_pid`` into quarantine."""
        return self._reclaim_worker_leases_impl(worker_pid)

    def pin_session(
        self,
        session_id: str,
        *,
        bind_key: str | None = None,
        timeout_ms: int | None = None,
        partition: int | None = None,
    ) -> SyncConnectionLease:
        """Acquire or reuse the lease pinned to logical ``session_id``."""
        with self._lock:
            existing = self._pinned_sessions.get(session_id)
            if isinstance(existing, SyncConnectionLease) and not existing.is_released and not existing.quarantined:
                return existing
        lease = self.acquire(
            bind_key=bind_key if bind_key is not None else session_id,
            timeout_ms=timeout_ms,
            partition=partition,
        )
        lease._pinned_session_id = session_id
        with self._lock:
            self._pinned_sessions[session_id] = lease
        return lease

    def get_pinned_session(self, session_id: str) -> _BaseConnectionLease | None:
        """Return currently pinned lease for ``session_id`` if still valid."""
        return self._get_pinned_session_impl(session_id)

    def unpin_session(self, session_id: str) -> _BaseConnectionLease | None:
        """Detach logical ``session_id`` affinity without releasing the underlying lease."""
        return self._unpin_session_impl(session_id)

    def begin_transaction(
        self,
        session_or_lease: SyncConnectionLease | str,
        *,
        dialect_tag: int = 0,
        engine_pool_id: int | None = None,
        bind_key: str | None = None,
        partition: int | None = None,
    ) -> SyncConnectionLease:
        """Pin a lease to an explicit transaction and optionally send ``DBRPCOp.BEGIN``."""
        route = self._validate_tx_route(dialect_tag, engine_pool_id)
        if isinstance(session_or_lease, str):
            lease = self.pin_session(session_or_lease, bind_key=bind_key, partition=partition)
            rebind_session = False
        else:
            lease = session_or_lease
            rebind_session = lease._pinned_session_id is not None
        self._ensure_not_quarantined(lease, "cannot begin transaction on a quarantined lease")
        with self._lock:
            if lease._released or self._active_leases.get(lease.lease_id) is not lease:
                raise RuntimeError(f"cannot begin transaction on stale or released lease {lease.lease_id}")
            if rebind_session and lease._pinned_session_id is not None:
                existing_pin = self._pinned_sessions.get(lease._pinned_session_id)
                if existing_pin is not None and existing_pin is not lease:
                    raise RuntimeError(
                        f"session {lease._pinned_session_id!r} is already pinned to another active lease"
                    )
                self._pinned_sessions[lease._pinned_session_id] = lease
        if route is not None:
            self._execute_dbrpc_impl(route[0], route[1], DBRPCOp.BEGIN, lease=lease)
        with self._lock:
            lease._in_transaction = True
            if route is not None:
                self._tx_routes[lease.lease_id] = route
            else:
                self._tx_routes.pop(lease.lease_id, None)
        return lease

    def commit_transaction(
        self,
        session_or_lease: SyncConnectionLease | str,
        *,
        dialect_tag: int = 0,
        engine_pool_id: int | None = None,
        release: bool = True,
    ) -> bool:
        """Commit an active transaction and optionally release the pinned lease."""
        route = self._validate_tx_route(dialect_tag, engine_pool_id)
        lease = self._resolve_tx_lease(session_or_lease)
        self._ensure_not_quarantined(lease, "cannot commit transaction on a quarantined lease")
        if route is not None:
            self._execute_dbrpc_impl(route[0], route[1], DBRPCOp.COMMIT, lease=lease)
        with self._lock:
            lease._in_transaction = False
            self._tx_routes.pop(lease.lease_id, None)
        if lease._pinned_session_id is not None:
            self.unpin_session(lease._pinned_session_id)
        if release and not lease.is_released:
            lease.release()
            return True
        return False

    def rollback_transaction(
        self,
        session_or_lease: SyncConnectionLease | str,
        *,
        dialect_tag: int = 0,
        engine_pool_id: int | None = None,
        release: bool = True,
    ) -> bool:
        """Rollback an active transaction, quarantining the lease if rollback fails."""
        route = self._validate_tx_route(dialect_tag, engine_pool_id)
        lease = self._resolve_tx_lease(session_or_lease)
        self._ensure_not_quarantined(lease, "cannot rollback transaction on a quarantined lease")
        if route is not None:
            try:
                self._execute_dbrpc_impl(route[0], route[1], DBRPCOp.ROLLBACK, lease=lease)
            except Exception:
                self.quarantine(lease)
                raise
        with self._lock:
            lease._in_transaction = False
            self._tx_routes.pop(lease.lease_id, None)
        if lease._pinned_session_id is not None:
            self.unpin_session(lease._pinned_session_id)
        if release and not lease.is_released:
            lease.release()
            return True
        return False

    def savepoint(
        self,
        session_or_lease: SyncConnectionLease | str,
        name: str,
        *,
        dialect_tag: int,
        engine_pool_id: int,
    ) -> None:
        """Create a named savepoint within an active routed transaction."""
        lease = self._resolve_tx_lease(session_or_lease)
        route = self._validate_savepoint_request(lease, name, dialect_tag, engine_pool_id)
        self._execute_dbrpc_impl(route[0], route[1], DBRPCOp.SAVEPOINT, savepoint=name, lease=lease)

    def release_savepoint(
        self,
        session_or_lease: SyncConnectionLease | str,
        name: str,
        *,
        dialect_tag: int,
        engine_pool_id: int,
    ) -> None:
        """Release a named savepoint within an active routed transaction."""
        lease = self._resolve_tx_lease(session_or_lease)
        route = self._validate_savepoint_request(lease, name, dialect_tag, engine_pool_id)
        self._execute_dbrpc_impl(route[0], route[1], DBRPCOp.RELEASE_SAVEPOINT, savepoint=name, lease=lease)

    def rollback_to_savepoint(
        self,
        session_or_lease: SyncConnectionLease | str,
        name: str,
        *,
        dialect_tag: int,
        engine_pool_id: int,
    ) -> None:
        """Rollback to a named savepoint within an active routed transaction."""
        lease = self._resolve_tx_lease(session_or_lease)
        route = self._validate_savepoint_request(lease, name, dialect_tag, engine_pool_id)
        self._execute_dbrpc_impl(route[0], route[1], DBRPCOp.ROLLBACK_TO_SAVEPOINT, savepoint=name, lease=lease)

    def execute_dbrpc(
        self,
        dialect_tag: int,
        engine_pool_id: int,
        op: DBRPCOp,
        *,
        sql: str = "",
        params: tuple[Any, ...] | list[Any] | dict[str, Any] = (),
        savepoint: str | None = None,
        lease: _BaseConnectionLease | None = None,
        chunk_rows: int = 0,
    ) -> DBRPCResponse:
        """Execute a single binary DBRPC operation against a registered engine pool."""
        return self._execute_dbrpc_impl(
            dialect_tag,
            engine_pool_id,
            op,
            sql=sql,
            params=params,
            savepoint=savepoint,
            lease=lease,
            chunk_rows=chunk_rows,
        )

    def stream_dbrpc(
        self,
        dialect_tag: int,
        engine_pool_id: int | None,
        sql: str = "",
        *,
        params: tuple[Any, ...] | list[Any] | dict[str, Any] = (),
        lease: _BaseConnectionLease | None = None,
        chunk_size: int = 1024,
        chunk_source: "Iterable[DBRPCResponse | bytes | str] | Callable[[], Iterator[DBRPCResponse | bytes | str]] | None" = None,
        on_cancel: "Callable[[], None] | None" = None,
    ) -> SyncBrokerStream:
        """Open a streaming DBRPC cursor supporting ``VTBARROW`` and row chunk responses."""
        return SyncBrokerStream(
            self,
            dialect_tag,
            engine_pool_id,
            sql,
            params=params,
            lease=lease,
            chunk_size=chunk_size,
            chunk_source=chunk_source,
            on_cancel=on_cancel,
        )

    def publish(self, channel: str, payload: bytes, lease_id: str | None = None) -> ChannelMessage:
        """Publish a message to a named shared-memory channel."""
        return self._publish_impl(channel, payload, lease_id)

    def drain_channel(self, channel: str) -> list[ChannelMessage]:
        """Drain buffered messages for channel from the shared-memory channel ring."""
        return self._drain_channel_impl(channel)

    def drain_all_channels(self) -> list[ChannelMessage]:
        """Drain buffered messages across all channels from the shared-memory channel ring."""
        return self._drain_all_channels_impl()

    def close(self) -> None:
        """Release broker resources."""
        self._close_common()

    def _resolve_tx_lease(self, session_or_lease: SyncConnectionLease | str) -> SyncConnectionLease:
        if isinstance(session_or_lease, SyncConnectionLease):
            return session_or_lease
        with self._lock:
            pinned = self._pinned_sessions.get(session_or_lease)
        if isinstance(pinned, SyncConnectionLease):
            return pinned
        raise LookupError(f"no pinned lease found for session {session_or_lease!r}")


class AsyncBrokerTransport(_BaseBrokerTransport):
    """Production asynchronous shared-memory connection broker and statement cache transport."""

    def __init__(
        self,
        config: BrokerConfig | None = None,
        *,
        native: LeaseBroker | None = None,
    ) -> None:
        super().__init__(config=config, native=native)
        self._waiter_lock = threading.Lock()
        self._waiter_queues: WeakKeyDictionary[asyncio.AbstractEventLoop, dict[int | None, _PartitionWaitQueue]] = (
            WeakKeyDictionary()
        )

    async def acquire(
        self,
        worker_id: int | None = None,
        timeout_ms: int | None = None,
        bind_key: str | None = "default",
        timeout: float | None = None,
        partition: int | None = None,
        role: Literal["primary", "read"] | None = None,
        replica_name: str | None = None,
    ) -> AsyncConnectionLease:
        """Acquire a connection lease asynchronously without event loop blocking."""
        worker = worker_id if worker_id is not None else os.getpid()
        ttl_ns = self._config.lease_ttl_ms * 1_000_000
        _, resolved_bind_key, bind_hash, resolved_partition = self._resolve_acquire_target(
            bind_key,
            partition,
            role,
            replica_name,
        )

        grant = self._try_acquire_once(resolved_partition, worker, ttl_ns, bind_hash)
        if grant is not None:
            return self._build_lease(AsyncConnectionLease, grant, worker, resolved_partition, resolved_bind_key)

        if timeout is not None:
            if timeout <= 0:
                self._native.record_timeout()
                raise TimeoutError("Connection broker pool exhausted")
            timeout_s = timeout
        else:
            effective_timeout_ms = timeout_ms if timeout_ms is not None else self._config.acquire_timeout_ms
            if effective_timeout_ms <= 0:
                self._native.record_timeout()
                raise TimeoutError("Connection broker pool exhausted")
            timeout_s = effective_timeout_ms / 1000.0

        loop = asyncio.get_running_loop()
        queue = self._get_wait_queue(loop, resolved_partition)
        deadline = time.monotonic() + timeout_s

        while True:
            seq = self._native.wake_seq()
            grant = self._try_acquire_once(resolved_partition, worker, ttl_ns, bind_hash)
            if grant is not None:
                return self._build_lease(AsyncConnectionLease, grant, worker, resolved_partition, resolved_bind_key)

            remaining_s = deadline - time.monotonic()
            if remaining_s <= 0:
                self._native.record_timeout()
                raise TimeoutError("Connection broker pool exhausted")

            waiter: asyncio.Future[bool] = loop.create_future()
            start_watcher = False
            with self._waiter_lock:
                queue.waiters.append(waiter)
                if not queue.watcher_active:
                    queue.watcher_active = True
                    queue.local_wakes = 0
                    queue.watcher_seq = seq
                    start_watcher = True

            if start_watcher:
                try:
                    task = loop.create_task(self._watch_broker_wakes(queue, seq))
                except BaseException:
                    with self._waiter_lock:
                        queue.watcher_active = False
                        queue.watcher_task = None
                    self._discard_waiter(queue, waiter)
                    raise
                if not task.done():
                    with self._waiter_lock:
                        if queue.watcher_active and queue.watcher_task is None:
                            queue.watcher_task = task

            timer = loop.call_later(remaining_s, self._resolve_future, waiter, False)
            woken_by_broker = False
            try:
                woken_by_broker = await waiter
            except asyncio.CancelledError:
                consumed_wake = waiter.done() and not waiter.cancelled() and bool(waiter.result())
                if not waiter.done():
                    waiter.cancel()
                relay_fut: asyncio.Future[bool] | None = None
                if consumed_wake:
                    with self._waiter_lock:
                        relay_fut = self._pop_live_waiter_locked(queue)
                else:
                    self._discard_waiter(queue, waiter)
                woken_by_broker = True
                if relay_fut is not None:
                    self._resolve_future(relay_fut, True)
                raise
            finally:
                timer.cancel()
                if not woken_by_broker:
                    self._discard_waiter(queue, waiter)

    async def release(self, lease_id: str) -> bool:
        """Release an acquired connection lease asynchronously without blocking on SyncPool waiters."""
        return self._release_impl(lease_id)

    async def quarantine(self, target: _BaseConnectionLease | str | tuple[int, int]) -> None:
        """Move an active lease into quarantine asynchronously without blocking on SyncPool waiters."""
        self._quarantine_impl(target)

    async def dispose_quarantined(
        self,
        target: _BaseConnectionLease | int | tuple[int, int],
        generation: int | None = None,
    ) -> None:
        """Return a quarantined slot back to the free pool asynchronously without blocking on SyncPool waiters."""
        self._dispose_quarantined_impl(target, generation)

    async def reclaim_worker_leases(self, worker_pid: int) -> list[ReclaimedLease]:
        """Transition all active leases held by ``worker_pid`` into quarantine."""
        return await SyncPool.default().submit_async(self._reclaim_worker_leases_impl, worker_pid)

    async def pin_session(
        self,
        session_id: str,
        *,
        bind_key: str | None = None,
        timeout_ms: int | None = None,
        partition: int | None = None,
    ) -> AsyncConnectionLease:
        """Acquire or reuse the async lease pinned to logical ``session_id``."""
        with self._lock:
            existing = self._pinned_sessions.get(session_id)
            if isinstance(existing, AsyncConnectionLease) and not existing.is_released and not existing.quarantined:
                return existing
        lease = await self.acquire(
            bind_key=bind_key if bind_key is not None else session_id,
            timeout_ms=timeout_ms,
            partition=partition,
        )
        lease._pinned_session_id = session_id
        with self._lock:
            self._pinned_sessions[session_id] = lease
        return lease

    async def get_pinned_session(self, session_id: str) -> _BaseConnectionLease | None:
        """Return currently pinned lease for ``session_id`` asynchronously if still valid."""
        return await SyncPool.default().submit_async(self._get_pinned_session_impl, session_id)

    async def unpin_session(self, session_id: str) -> _BaseConnectionLease | None:
        """Detach logical ``session_id`` affinity asynchronously without releasing the underlying lease."""
        return await SyncPool.default().submit_async(self._unpin_session_impl, session_id)

    async def begin_transaction(
        self,
        session_or_lease: AsyncConnectionLease | str,
        *,
        dialect_tag: int = 0,
        engine_pool_id: int | None = None,
        bind_key: str | None = None,
        partition: int | None = None,
    ) -> AsyncConnectionLease:
        """Pin an async lease to an explicit transaction."""
        route = self._validate_tx_route(dialect_tag, engine_pool_id)
        if isinstance(session_or_lease, str):
            lease = await self.pin_session(session_or_lease, bind_key=bind_key, partition=partition)
            rebind_session = False
        else:
            lease = session_or_lease
            rebind_session = lease._pinned_session_id is not None
        self._ensure_not_quarantined(lease, "cannot begin transaction on a quarantined lease")
        with self._lock:
            if lease._released or self._active_leases.get(lease.lease_id) is not lease:
                raise RuntimeError(f"cannot begin transaction on stale or released lease {lease.lease_id}")
            if rebind_session and lease._pinned_session_id is not None:
                existing_pin = self._pinned_sessions.get(lease._pinned_session_id)
                if existing_pin is not None and existing_pin is not lease:
                    raise RuntimeError(
                        f"session {lease._pinned_session_id!r} is already pinned to another active lease"
                    )
                self._pinned_sessions[lease._pinned_session_id] = lease
        if route is not None:
            await SyncPool.default().submit_async(
                self._execute_dbrpc_impl,
                route[0],
                route[1],
                DBRPCOp.BEGIN,
                lease=lease,
            )
        with self._lock:
            lease._in_transaction = True
            if route is not None:
                self._tx_routes[lease.lease_id] = route
            else:
                self._tx_routes.pop(lease.lease_id, None)
        return lease

    async def commit_transaction(
        self,
        session_or_lease: AsyncConnectionLease | str,
        *,
        dialect_tag: int = 0,
        engine_pool_id: int | None = None,
        release: bool = True,
    ) -> bool:
        """Commit an active async transaction and optionally release the pinned lease."""
        route = self._validate_tx_route(dialect_tag, engine_pool_id)
        lease = self._resolve_async_tx_lease(session_or_lease)
        self._ensure_not_quarantined(lease, "cannot commit transaction on a quarantined lease")
        if route is not None:
            await SyncPool.default().submit_async(
                self._execute_dbrpc_impl,
                route[0],
                route[1],
                DBRPCOp.COMMIT,
                lease=lease,
            )
        with self._lock:
            lease._in_transaction = False
            self._tx_routes.pop(lease.lease_id, None)
            if lease._pinned_session_id is not None:
                self._pinned_sessions.pop(lease._pinned_session_id, None)
                lease._pinned_session_id = None
        if release and not lease.is_released:
            await lease.release()
            return True
        return False

    async def rollback_transaction(
        self,
        session_or_lease: AsyncConnectionLease | str,
        *,
        dialect_tag: int = 0,
        engine_pool_id: int | None = None,
        release: bool = True,
    ) -> bool:
        """Rollback an active async transaction, quarantining the lease if rollback fails."""
        route = self._validate_tx_route(dialect_tag, engine_pool_id)
        lease = self._resolve_async_tx_lease(session_or_lease)
        self._ensure_not_quarantined(lease, "cannot rollback transaction on a quarantined lease")
        if route is not None:
            try:
                await SyncPool.default().submit_async(
                    self._execute_dbrpc_impl,
                    route[0],
                    route[1],
                    DBRPCOp.ROLLBACK,
                    lease=lease,
                )
            except Exception:
                await self.quarantine(lease)
                raise
        with self._lock:
            lease._in_transaction = False
            self._tx_routes.pop(lease.lease_id, None)
            if lease._pinned_session_id is not None:
                self._pinned_sessions.pop(lease._pinned_session_id, None)
                lease._pinned_session_id = None
        if release and not lease.is_released:
            await lease.release()
            return True
        return False

    async def savepoint(
        self,
        session_or_lease: AsyncConnectionLease | str,
        name: str,
        *,
        dialect_tag: int,
        engine_pool_id: int,
    ) -> None:
        """Create a named savepoint within an active routed async transaction."""
        lease = self._resolve_async_tx_lease(session_or_lease)
        route = self._validate_savepoint_request(lease, name, dialect_tag, engine_pool_id)
        await SyncPool.default().submit_async(
            self._execute_dbrpc_impl,
            route[0],
            route[1],
            DBRPCOp.SAVEPOINT,
            savepoint=name,
            lease=lease,
        )

    async def release_savepoint(
        self,
        session_or_lease: AsyncConnectionLease | str,
        name: str,
        *,
        dialect_tag: int,
        engine_pool_id: int,
    ) -> None:
        """Release a named savepoint within an active routed async transaction."""
        lease = self._resolve_async_tx_lease(session_or_lease)
        route = self._validate_savepoint_request(lease, name, dialect_tag, engine_pool_id)
        await SyncPool.default().submit_async(
            self._execute_dbrpc_impl,
            route[0],
            route[1],
            DBRPCOp.RELEASE_SAVEPOINT,
            savepoint=name,
            lease=lease,
        )

    async def rollback_to_savepoint(
        self,
        session_or_lease: AsyncConnectionLease | str,
        name: str,
        *,
        dialect_tag: int,
        engine_pool_id: int,
    ) -> None:
        """Rollback to a named savepoint within an active routed async transaction."""
        lease = self._resolve_async_tx_lease(session_or_lease)
        route = self._validate_savepoint_request(lease, name, dialect_tag, engine_pool_id)
        await SyncPool.default().submit_async(
            self._execute_dbrpc_impl,
            route[0],
            route[1],
            DBRPCOp.ROLLBACK_TO_SAVEPOINT,
            savepoint=name,
            lease=lease,
        )

    async def execute_dbrpc(
        self,
        dialect_tag: int,
        engine_pool_id: int,
        op: DBRPCOp,
        *,
        sql: str = "",
        params: tuple[Any, ...] | list[Any] | dict[str, Any] = (),
        savepoint: str | None = None,
        lease: _BaseConnectionLease | None = None,
        chunk_rows: int = 0,
    ) -> DBRPCResponse:
        """Execute a single binary DBRPC operation asynchronously off the event loop."""
        return await SyncPool.default().submit_async(
            self._execute_dbrpc_impl,
            dialect_tag,
            engine_pool_id,
            op,
            sql=sql,
            params=params,
            savepoint=savepoint,
            lease=lease,
            chunk_rows=chunk_rows,
        )

    def stream_dbrpc(
        self,
        dialect_tag: int,
        engine_pool_id: int | None,
        sql: str = "",
        *,
        params: tuple[Any, ...] | list[Any] | dict[str, Any] = (),
        lease: _BaseConnectionLease | None = None,
        chunk_size: int = 1024,
        chunk_source: "Iterable[DBRPCResponse | bytes | str] | Callable[[], Iterator[DBRPCResponse | bytes | str]] | None" = None,
        on_cancel: "Callable[[], None] | None" = None,
    ) -> AsyncBrokerStream:
        """Open an async streaming DBRPC cursor supporting ``VTBARROW`` and row chunk responses."""
        return AsyncBrokerStream(
            self,
            dialect_tag,
            engine_pool_id,
            sql,
            params=params,
            lease=lease,
            chunk_size=chunk_size,
            chunk_source=chunk_source,
            on_cancel=on_cancel,
        )

    async def publish(self, channel: str, payload: bytes, lease_id: str | None = None) -> ChannelMessage:
        """Publish a message to a named shared-memory channel asynchronously."""
        return await SyncPool.default().submit_async(self._publish_impl, channel, payload, lease_id)

    async def drain_channel(self, channel: str) -> list[ChannelMessage]:
        """Drain buffered messages for channel asynchronously."""
        return await SyncPool.default().submit_async(self._drain_channel_impl, channel)

    async def drain_all_channels(self) -> list[ChannelMessage]:
        """Drain buffered messages across all channels asynchronously."""
        return await SyncPool.default().submit_async(self._drain_all_channels_impl)

    async def aclose(self) -> None:
        """Cancel active waiter watchers, clear pending waiters, and release broker resources."""
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._active_leases.clear()
            self._pinned_sessions.clear()
            self._tx_routes.clear()

        tasks_to_cancel: list[asyncio.Task[None]] = []
        pending_waiters: list[tuple[asyncio.AbstractEventLoop, asyncio.Future[bool]]] = []
        with self._waiter_lock:
            for loop, loop_queues in list(self._waiter_queues.items()):
                for queue in loop_queues.values():
                    if queue.watcher_task is not None and not queue.watcher_task.done():
                        tasks_to_cancel.append(queue.watcher_task)
                    queue.watcher_active = False
                    queue.watcher_task = None
                    queue.local_wakes = 0
                    while queue.waiters:
                        fut = queue.waiters.popleft()
                        if not fut.done():
                            pending_waiters.append((loop, fut))
            self._waiter_queues.clear()

        try:
            running_loop: asyncio.AbstractEventLoop | None = asyncio.get_running_loop()
        except RuntimeError:
            running_loop = None

        for loop, fut in pending_waiters:
            if loop is running_loop:
                if not fut.done():
                    fut.cancel()
            elif not loop.is_closed():
                with contextlib.suppress(RuntimeError):
                    loop.call_soon_threadsafe(fut.cancel)

        for task in tasks_to_cancel:
            task_loop = task.get_loop()
            if task_loop is running_loop:
                if not task.done():
                    task.cancel()
            elif not task_loop.is_closed():
                with contextlib.suppress(RuntimeError):
                    task_loop.call_soon_threadsafe(task.cancel)

        for task in tasks_to_cancel:
            if task.get_loop() is running_loop:
                with contextlib.suppress(asyncio.CancelledError):
                    await task

        self._release_native_handles()

    async def close(self) -> None:
        """Release broker resources asynchronously."""
        await self.aclose()

    @staticmethod
    def _resolve_future(fut: asyncio.Future[bool], from_broker: bool) -> None:
        if not fut.done():
            fut.set_result(from_broker)

    @staticmethod
    def _credit_local_wake_locked(queue: "_PartitionWaitQueue", post_release_seq: int) -> None:
        if not queue.watcher_active:
            return
        pending_delta = (post_release_seq - queue.watcher_seq) & 0xFFFFFFFF
        if 0 < pending_delta < 0x80000000 and queue.local_wakes < pending_delta:
            queue.local_wakes += 1

    def _try_acquire_once(
        self,
        resolved_partition: int | None,
        worker: int,
        ttl_ns: int,
        bind_hash: int,
    ) -> Any:
        if resolved_partition is not None:
            return self._native.try_acquire_in(
                partition=resolved_partition,
                worker_pid=worker,
                ttl_ns=ttl_ns,
                bind_key_hash=bind_hash,
            )
        return self._native.try_acquire(worker_pid=worker, ttl_ns=ttl_ns, bind_key_hash=bind_hash)

    def _get_wait_queue(
        self,
        loop: asyncio.AbstractEventLoop,
        partition: int | None,
    ) -> "_PartitionWaitQueue":
        with self._waiter_lock:
            loop_queues = self._waiter_queues.get(loop)
            if loop_queues is None:
                loop_queues = {}
                self._waiter_queues[loop] = loop_queues
            queue = loop_queues.get(partition)
            if queue is None:
                queue = _PartitionWaitQueue()
                loop_queues[partition] = queue
            return queue

    def _pop_live_waiter_locked(self, queue: "_PartitionWaitQueue") -> asyncio.Future[bool] | None:
        while queue.waiters:
            candidate = queue.waiters.popleft()
            if not candidate.done():
                return candidate
        return None

    def _discard_waiter(self, queue: "_PartitionWaitQueue", waiter: asyncio.Future[bool]) -> None:
        task_to_cancel: asyncio.Task[None] | None = None
        with self._waiter_lock:
            with contextlib.suppress(ValueError):
                queue.waiters.remove(waiter)
            while queue.waiters and queue.waiters[0].done():
                queue.waiters.popleft()
            if not queue.waiters and queue.watcher_task is not None:
                task_to_cancel = queue.watcher_task
                queue.watcher_active = False
                queue.watcher_task = None
                queue.local_wakes = 0
        if task_to_cancel is not None and not task_to_cancel.done():
            task_to_cancel.cancel()

    async def _watch_broker_wakes(self, queue: "_PartitionWaitQueue", initial_seq: int) -> None:
        """Watch cross-process SHM wake sequence updates for a non-empty partition waiter queue."""
        seq = initial_seq
        current = asyncio.current_task()
        try:
            while True:
                with self._waiter_lock:
                    if queue.watcher_task is None:
                        queue.watcher_task = current
                    while queue.waiters and queue.waiters[0].done():
                        queue.waiters.popleft()
                    if not queue.waiters:
                        queue.local_wakes = 0
                        queue.watcher_active = False
                        queue.watcher_task = None
                        return

                next_seq = await self._native.wait_for_wake_async(seq, 25)
                to_wake: list[asyncio.Future[bool]] = []
                with self._waiter_lock:
                    while queue.waiters and queue.waiters[0].done():
                        queue.waiters.popleft()
                    if not queue.waiters:
                        queue.local_wakes = 0
                        queue.watcher_active = False
                        queue.watcher_task = None
                        return
                    if next_seq != seq:
                        delta = (next_seq - seq) & 0xFFFFFFFF
                        consumed_local = min(delta, queue.local_wakes)
                        queue.local_wakes -= consumed_local
                        remote_wakes = delta - consumed_local
                        for _ in range(min(remote_wakes, len(queue.waiters))):
                            fut = self._pop_live_waiter_locked(queue)
                            if fut is None:
                                break
                            to_wake.append(fut)
                    seq = next_seq
                    queue.watcher_seq = next_seq
                for fut in to_wake:
                    self._resolve_future(fut, True)
        finally:
            with self._waiter_lock:
                if queue.watcher_task is current or (queue.watcher_task is None and queue.watcher_active):
                    queue.watcher_active = False
                    queue.watcher_task = None
                    if not queue.waiters:
                        queue.local_wakes = 0

    def _on_slot_freed(self, partition: int | None) -> None:
        """Wake a local async waiter directly on its event loop without touching SyncPool."""
        try:
            running_loop: asyncio.AbstractEventLoop | None = asyncio.get_running_loop()
        except RuntimeError:
            running_loop = None

        post_release_seq = self._native.wake_seq()
        to_wake: list[tuple[asyncio.AbstractEventLoop, asyncio.Future[bool]]] = []
        with self._waiter_lock:
            if not self._waiter_queues:
                return
            ordered_loops: list[tuple[asyncio.AbstractEventLoop, dict[int | None, _PartitionWaitQueue]]] = []
            if running_loop is not None and not running_loop.is_closed() and running_loop in self._waiter_queues:
                ordered_loops.append((running_loop, self._waiter_queues[running_loop]))
            for loop, loop_queues in self._waiter_queues.items():
                if loop is not running_loop and not loop.is_closed():
                    ordered_loops.append((loop, loop_queues))

            for loop, loop_queues in ordered_loops:
                queue = loop_queues.get(partition)
                if queue is not None:
                    fut = self._pop_live_waiter_locked(queue)
                    if fut is not None:
                        self._credit_local_wake_locked(queue, post_release_seq)
                        to_wake.append((loop, fut))
                        break

            if partition is not None and not to_wake:
                for loop, loop_queues in ordered_loops:
                    unpart_queue = loop_queues.get(None)
                    if unpart_queue is not None:
                        fut = self._pop_live_waiter_locked(unpart_queue)
                        if fut is not None:
                            self._credit_local_wake_locked(unpart_queue, post_release_seq)
                            to_wake.append((loop, fut))
                            break

        for loop, fut in to_wake:
            if loop is running_loop:
                self._resolve_future(fut, True)
            else:
                with contextlib.suppress(RuntimeError):
                    loop.call_soon_threadsafe(self._resolve_future, fut, True)

    def _resolve_async_tx_lease(self, session_or_lease: AsyncConnectionLease | str) -> AsyncConnectionLease:
        if isinstance(session_or_lease, AsyncConnectionLease):
            return session_or_lease
        with self._lock:
            pinned = self._pinned_sessions.get(session_or_lease)
        if isinstance(pinned, AsyncConnectionLease):
            return pinned
        raise LookupError(f"no pinned async lease found for session {session_or_lease!r}")


class _PartitionWaitQueue:
    """Per-event-loop FIFO waiter deque and single-watcher state for a broker partition."""

    __slots__ = ("local_wakes", "waiters", "watcher_active", "watcher_seq", "watcher_task")

    def __init__(self) -> None:
        self.waiters: deque[asyncio.Future[bool]] = deque()
        self.local_wakes = 0
        self.watcher_active = False
        self.watcher_seq = 0
        self.watcher_task: asyncio.Task[None] | None = None


def _normalize_replica_urls(
    pool_name: str,
    replica_urls: Mapping[str, str] | Sequence[str],
) -> list[tuple[str, str, str]]:
    """Normalize mapping or sequence replica URL declarations into ``(name, bind_key, url)`` tuples."""
    if isinstance(replica_urls, Mapping):
        raw_items = [(str(name), url) for name, url in replica_urls.items()]
    elif isinstance(replica_urls, str):
        raw_items = [("0", replica_urls)]
    else:
        raw_items = [(str(idx), url) for idx, url in enumerate(replica_urls)]
    entries: list[tuple[str, str, str]] = []
    for replica_name, url in raw_items:
        if not replica_name:
            raise ValueError("replica name must not be empty")
        entries.append((replica_name, f"{pool_name}:replica:{replica_name}", url))
    return entries


_DEFAULT_BIND_KEY_HASH: int = stable_hash64("default")
