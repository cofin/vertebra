"""Configuration, metric, message, and statement plan structs for the SHM broker."""

from typing import Literal

import msgspec

__all__ = (
    "BrokerConfig",
    "BrokerMetrics",
    "ChannelMessage",
    "PoolMetrics",
    "StatementPlan",
)


class ChannelMessage(msgspec.Struct, frozen=True, gc=False, array_like=True):
    """Zero-GC message envelope exchanged over broker pub/sub channels."""

    channel: str
    payload: bytes
    timestamp_ns: int = 0
    lease_id: str | None = None


class BrokerConfig(msgspec.Struct, frozen=True, gc=False):
    """Configuration for shared-memory connection leasing and statement caching."""

    pool_size: int = 20
    max_overflow: int = 10
    lease_ttl_ms: int = 30_000
    acquire_timeout_ms: int = 5_000
    statement_cache_capacity: int = 512
    shm_name: str | None = None
    role: Literal["owner", "worker"] = "owner"
    state_key: str = "db_broker"
    metrics_state_key: str = "db_broker_metrics"
    socket_path: str | None = None
    attach_secret: bytes | str | None = None
    max_partitions: int = 64
    max_tracked_segments: int | None = None

    def __post_init__(self) -> None:
        """Validate pool, timeout, cache, partition, and tracked-segment bounds."""
        if isinstance(self.pool_size, bool) or self.pool_size <= 0:
            raise ValueError(f"pool_size must be positive, got {self.pool_size}")
        if isinstance(self.max_overflow, bool) or self.max_overflow < 0:
            raise ValueError(f"max_overflow must be non-negative, got {self.max_overflow}")
        if isinstance(self.lease_ttl_ms, bool) or self.lease_ttl_ms <= 0:
            raise ValueError(f"lease_ttl_ms must be positive, got {self.lease_ttl_ms}")
        if isinstance(self.acquire_timeout_ms, bool) or self.acquire_timeout_ms <= 0:
            raise ValueError(f"acquire_timeout_ms must be positive, got {self.acquire_timeout_ms}")
        if isinstance(self.statement_cache_capacity, bool) or self.statement_cache_capacity <= 0:
            raise ValueError(f"statement_cache_capacity must be positive, got {self.statement_cache_capacity}")
        if isinstance(self.max_partitions, bool) or not 1 <= self.max_partitions <= 4096:
            raise ValueError(f"max_partitions must be between 1 and 4096, got {self.max_partitions}")
        if self.max_tracked_segments is not None and (
            isinstance(self.max_tracked_segments, bool) or not 1 <= self.max_tracked_segments <= 4096
        ):
            raise ValueError(f"max_tracked_segments must be between 1 and 4096, got {self.max_tracked_segments}")

    def __repr__(self) -> str:
        """Return diagnostic string with attach credentials redacted."""
        secret_repr = "'[REDACTED]'" if self.attach_secret is not None else "None"
        return (
            f"BrokerConfig(pool_size={self.pool_size}, max_overflow={self.max_overflow}, "
            f"lease_ttl_ms={self.lease_ttl_ms}, acquire_timeout_ms={self.acquire_timeout_ms}, "
            f"statement_cache_capacity={self.statement_cache_capacity}, "
            f"shm_name={self.shm_name!r}, role={self.role!r}, "
            f"socket_path={self.socket_path!r}, attach_secret={secret_repr}, "
            f"max_partitions={self.max_partitions}, max_tracked_segments={self.max_tracked_segments!r})"
        )


class PoolMetrics(msgspec.Struct, frozen=True, gc=False):
    """Point-in-time and cumulative lease metrics for a named broker partition."""

    pool_name: str
    pool_id: int
    active_leases: int = 0
    quarantined: int = 0
    total_acquired: int = 0
    total_released: int = 0
    total_reclaimed: int = 0
    total_quarantined: int = 0
    total_disposed: int = 0


class BrokerMetrics(msgspec.Struct, frozen=True):
    """Cumulative and point-in-time metrics for broker and statement cache."""

    active_leases: int = 0
    primary_in_use: int = 0
    overflow_in_use: int = 0
    waiting_threads: int = 0
    quarantined: int = 0
    total_acquired: int = 0
    total_released: int = 0
    total_expired: int = 0
    total_timeouts: int = 0
    total_reclaimed: int = 0
    total_quarantined: int = 0
    total_disposed: int = 0
    statement_cache_hits: int = 0
    statement_cache_misses: int = 0
    statement_cache_evictions: int = 0
    pools: dict[str, PoolMetrics] = msgspec.field(default_factory=dict)
    statement_cache_l1_hits: int = 0


class StatementPlan(msgspec.Struct, frozen=True, gc=False, cache_hash=True):
    """Compiled statement and ordered bind-parameter plan."""

    sql_hash: int
    dialect: str
    compiled_sql: str
    param_names: tuple[str, ...]
