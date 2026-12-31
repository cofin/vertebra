"""Unit tests for broker transport SHM fallback, attach errors, and statement cache fallback."""

from collections.abc import Callable
from typing import Any, cast

import msgspec
import pytest

import vertebra.extensions.broker.transport as broker_transport
from vertebra._vertebra import stable_hash64
from vertebra.extensions.broker.errors import (
    BrokerAttachError,
    BrokerAuthenticationError,
    BrokerSegmentInUseError,
)
from vertebra.extensions.broker.transport import (
    AsyncBrokerTransport,
    BrokerConfig,
    SyncBrokerTransport,
)


class _FakeNativeStats(msgspec.Struct):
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


class _FakeStatementStats(msgspec.Struct):
    hits: int = 0
    misses: int = 0
    evictions: int = 0


class _FakeCachedStatement(msgspec.Struct):
    sql_hash: int
    compiled_sql: bytes
    param_plan: bytes


class _FakeStatementCache:
    """In-memory StatementCache double matching the native cache contract without requiring POSIX SHM."""

    def __init__(self, capacity: int) -> None:
        self.capacity = capacity
        self._entries: dict[tuple[int, bytes], _FakeCachedStatement] = {}
        self._hits = 0
        self._misses = 0
        self._evictions = 0
        self._invalidation_epoch = 0

    @property
    def invalidation_epoch(self) -> int:
        """Return the monotonic invalidation epoch."""
        return self._invalidation_epoch

    def lookup(self, dialect_tag: int, raw_sql: bytes) -> _FakeCachedStatement | None:
        """Return cached statement or record a miss."""
        entry = self._entries.get((dialect_tag, raw_sql))
        if entry is None:
            self._misses += 1
            return None
        self._hits += 1
        return entry

    def insert(
        self,
        *,
        dialect_tag: int,
        raw_sql: bytes,
        param_count: int,
        compiled_sql: bytes,
        param_plan: bytes,
    ) -> None:
        """Insert a compiled statement plan."""
        _ = param_count
        key = (dialect_tag, raw_sql)
        overwriting = key in self._entries
        self._entries[key] = _FakeCachedStatement(
            sql_hash=stable_hash64(bytes((dialect_tag,)) + raw_sql),
            compiled_sql=compiled_sql,
            param_plan=param_plan,
        )
        if overwriting:
            self._invalidation_epoch += 1

    def invalidate(self, dialect_tag: int, raw_sql: bytes | None = None) -> None:
        """Invalidate one statement or an entire dialect."""
        if raw_sql is not None:
            self._entries.pop((dialect_tag, raw_sql), None)
        else:
            for key in [k for k in self._entries if k[0] == dialect_tag]:
                del self._entries[key]
        self._invalidation_epoch += 1

    def invalidate_all(self) -> None:
        """Clear all cached statements."""
        self._entries.clear()
        self._invalidation_epoch += 1

    def stats(self) -> _FakeStatementStats:
        """Return cache hit/miss/eviction counters."""
        return _FakeStatementStats(hits=self._hits, misses=self._misses, evictions=self._evictions)


class _FakeNativeBroker:
    """Minimal native LeaseBroker double for testing transport fallback and error mapping."""

    def __init__(
        self,
        *,
        colocated_cache: Any = None,
        register_error: BaseException | None = None,
        owner_pid: int | None = 4242,
    ) -> None:
        self._colocated_cache = colocated_cache
        self._register_error = register_error
        self.owner_pid = owner_pid
        self.shm_fd: int | None = None
        self.shm_size = 4096
        self.stmt_offset = 0
        self.stmt_capacity = 64
        self.registered: list[tuple[int, int, int]] = []
        self._partitions: dict[int, int] = {}

    def statement_cache(self) -> Any:
        """Return the configured co-located cache or None to trigger local fallback."""
        return self._colocated_cache

    def register_partition(self, key_hash: int, pool_size: int, max_overflow: int) -> int:
        """Record a partition registration or raise the configured error."""
        if self._register_error is not None:
            raise self._register_error
        self.registered.append((key_hash, pool_size, max_overflow))
        return self._partitions.setdefault(key_hash, len(self._partitions) + 1)

    def partition_count(self) -> int:
        """Return the number of registered partitions."""
        return len(self._partitions)

    def lookup_partition(self, key_hash: int) -> int | None:
        """Look up a previously registered partition identifier."""
        return self._partitions.get(key_hash)

    def partition_stats(self, key_hash: int) -> Any:
        """Return None so transport falls back to local pool counters."""
        _ = key_hash
        return None

    def stats(self) -> _FakeNativeStats:
        """Return zeroed broker statistics."""
        return _FakeNativeStats()

    def unlink(self) -> bool:
        """Report successful unlink."""
        return True

    def close(self) -> None:
        """No-op close hook."""


def _make_fake_lease_broker_cls(
    *,
    from_env_fn: Callable[[], Any] | None = None,
    open_or_create_fn: Callable[..., Any] | None = None,
    open_named_fn: Callable[..., Any] | None = None,
    probe_owner_pid_fn: Callable[[str], int | None] | None = None,
) -> type[Any]:
    """Build a replaceable LeaseBroker class double for patching broker_transport.LeaseBroker."""

    class _PatchedLeaseBroker:
        @staticmethod
        def from_env() -> Any:
            return from_env_fn() if from_env_fn is not None else None

        @staticmethod
        def open_or_create_named(*args: Any, **kwargs: Any) -> Any:
            assert open_or_create_fn is not None
            return open_or_create_fn(*args, **kwargs)

        @staticmethod
        def open_named(*args: Any, **kwargs: Any) -> Any:
            assert open_named_fn is not None
            return open_named_fn(*args, **kwargs)

        @staticmethod
        def probe_owner_pid(name: str) -> int | None:
            return probe_owner_pid_fn(name) if probe_owner_pid_fn is not None else None

    return _PatchedLeaseBroker


def test_transport_rejects_invalid_role() -> None:
    """Unsupported broker roles fail loudly with ValueError."""
    cfg = BrokerConfig(role=cast("Any", "observer"))
    with pytest.raises(ValueError, match="unsupported broker role"):
        SyncBrokerTransport(cfg)


def test_worker_without_shm_socket_or_env_fd_raises_broker_attach_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Worker role without shm_name, socket_path, or inherited SHM FD raises BrokerAttachError."""
    monkeypatch.setattr(
        broker_transport,
        "LeaseBroker",
        _make_fake_lease_broker_cls(from_env_fn=lambda: None),
    )
    cfg = BrokerConfig(role="worker", shm_name=None, socket_path=None)
    with pytest.raises(BrokerAttachError, match="worker broker role requires"):
        SyncBrokerTransport(cfg)


def test_worker_unix_socket_without_secret_raises_authentication_error() -> None:
    """Attaching over a Unix domain socket without attach_secret fails with BrokerAuthenticationError."""
    cfg = BrokerConfig(role="worker", socket_path="/tmp/vtb-missing.sock", attach_secret=None)
    with pytest.raises(BrokerAuthenticationError, match="attach_secret is required"):
        AsyncBrokerTransport(cfg)


def test_statement_cache_none_falls_back_to_local_cache(monkeypatch: pytest.MonkeyPatch) -> None:
    """When native.statement_cache() returns None, transport constructs a local StatementCache with configured capacity."""
    created_capacities: list[int] = []

    def _build_cache(capacity: int) -> _FakeStatementCache:
        created_capacities.append(capacity)
        return _FakeStatementCache(capacity)

    monkeypatch.setattr(broker_transport, "StatementCache", _build_cache)
    native = _FakeNativeBroker(colocated_cache=None)
    transport = SyncBrokerTransport(
        BrokerConfig(role="owner", statement_cache_capacity=32),
        native=cast("Any", native),
    )
    assert created_capacities == [32]

    compile_calls = 0

    def compile_sql(raw: str) -> tuple[str, tuple[str, ...]]:
        nonlocal compile_calls
        compile_calls += 1
        return f"COMPILED:{raw}", ("id",)

    first = transport.get_or_compile_statement("postgres", "SELECT $1", compile_sql)
    second = transport.get_or_compile_statement("postgres", "SELECT $1", compile_sql)

    assert compile_calls == 1
    assert first.compiled_sql == "COMPILED:SELECT $1"
    assert second == first
    snap = transport.metrics()
    assert snap.statement_cache_hits == 0
    assert snap.statement_cache_l1_hits == 1
    assert snap.statement_cache_misses == 1

    transport.invalidate_statements(dialect="postgres", raw_sql="SELECT $1")
    third = transport.get_or_compile_statement("postgres", "SELECT $1", compile_sql)
    assert compile_calls == 2
    assert third.compiled_sql == "COMPILED:SELECT $1"

    transport.invalidate_statements()
    transport.get_or_compile_statement("postgres", "SELECT $1", compile_sql)
    assert compile_calls == 3


def test_statement_cache_colocated_instance_is_reused(monkeypatch: pytest.MonkeyPatch) -> None:
    """When native.statement_cache() returns a cache instance, transport uses it without allocating a local cache."""
    monkeypatch.setattr(
        broker_transport,
        "StatementCache",
        lambda _cap: (_ for _ in ()).throw(AssertionError("local StatementCache must not be allocated")),
    )
    colocated = _FakeStatementCache(16)
    native = _FakeNativeBroker(colocated_cache=colocated)
    transport = AsyncBrokerTransport(
        BrokerConfig(role="owner", statement_cache_capacity=32),
        native=cast("Any", native),
    )
    assert cast("Any", transport._stmt_cache) is colocated


def test_statement_cache_rejects_invalid_dialect_and_missing_dialect_on_invalidate() -> None:
    """Statement cache helpers reject unsupported dialects and raw_sql without dialect."""
    transport = SyncBrokerTransport(
        BrokerConfig(role="owner"),
        native=cast("Any", _FakeNativeBroker(colocated_cache=_FakeStatementCache(8))),
    )
    with pytest.raises(ValueError, match="dialect is required"):
        transport.invalidate_statements(raw_sql="SELECT 1")
    with pytest.raises(ValueError, match="unsupported broker statement dialect"):
        transport.invalidate_statements(dialect="unknown_db")
    with pytest.raises(ValueError, match="unsupported broker statement dialect"):
        transport.get_or_compile_statement("unknown_db", "SELECT 1", lambda s: (s, ()))


@pytest.mark.parametrize(
    "exc_factory",
    [
        lambda: PermissionError("Operation not permitted"),
        lambda: RuntimeError("shm_open failed"),
        lambda: TimeoutError("timed out waiting for init"),
        lambda: ValueError("invalid shm name"),
    ],
)
def test_owner_named_segment_attach_errors_map_to_broker_attach_error(
    monkeypatch: pytest.MonkeyPatch,
    exc_factory: Callable[[], BaseException],
) -> None:
    """Owner attach failures without a live owner PID map to BrokerAttachError."""

    def fail_open(*_args: Any, **_kwargs: Any) -> Any:
        raise exc_factory()

    monkeypatch.setattr(
        broker_transport,
        "LeaseBroker",
        _make_fake_lease_broker_cls(open_or_create_fn=fail_open, probe_owner_pid_fn=lambda _name: None),
    )

    shm_name = f"/vtb-denied-owner-{id(fail_open)}"
    with pytest.raises(BrokerAttachError, match="failed to attach owner broker segment"):
        SyncBrokerTransport(BrokerConfig(role="owner", shm_name=shm_name))


def test_owner_named_segment_collision_preserves_owner_pid_from_probe(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Owner collision maps to BrokerSegmentInUseError preserving probed owner_pid."""

    def fail_exists(*_args: Any, **_kwargs: Any) -> Any:
        raise FileExistsError("segment already exists")

    monkeypatch.setattr(
        broker_transport,
        "LeaseBroker",
        _make_fake_lease_broker_cls(open_or_create_fn=fail_exists, probe_owner_pid_fn=lambda _name: 98765),
    )

    shm_name = f"/vtb-busy-owner-{id(fail_exists)}"
    with pytest.raises(BrokerSegmentInUseError) as exc_info:
        SyncBrokerTransport(BrokerConfig(role="owner", shm_name=shm_name))

    assert exc_info.value.segment_name == shm_name
    assert exc_info.value.owner_pid == 98765


def test_owner_named_segment_collision_parses_owner_pid_from_message(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When probe_owner_pid returns None, owner_pid=NNN in the error text is preserved."""

    def fail_in_use(*_args: Any, **_kwargs: Any) -> Any:
        raise RuntimeError("segment busy (owner_pid=54321, active)")

    monkeypatch.setattr(
        broker_transport,
        "LeaseBroker",
        _make_fake_lease_broker_cls(open_or_create_fn=fail_in_use, probe_owner_pid_fn=lambda _name: None),
    )

    shm_name = f"/vtb-msg-owner-{id(fail_in_use)}"
    with pytest.raises(BrokerSegmentInUseError) as exc_info:
        AsyncBrokerTransport(BrokerConfig(role="owner", shm_name=shm_name))

    assert exc_info.value.segment_name == shm_name
    assert exc_info.value.owner_pid == 54321


def test_worker_named_segment_attach_error_and_in_use_mapping(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Worker attach maps FileNotFoundError to BrokerAttachError and busy segments to BrokerSegmentInUseError."""

    def fail_not_found(*_args: Any, **_kwargs: Any) -> Any:
        raise FileNotFoundError("no such segment")

    monkeypatch.setattr(
        broker_transport,
        "LeaseBroker",
        _make_fake_lease_broker_cls(open_named_fn=fail_not_found, probe_owner_pid_fn=lambda _name: 777),
    )

    missing_name = f"/vtb-missing-worker-{id(fail_not_found)}"
    with pytest.raises(BrokerAttachError, match="worker failed to attach"):
        SyncBrokerTransport(BrokerConfig(role="worker", shm_name=missing_name))

    def fail_busy(*_args: Any, **_kwargs: Any) -> Any:
        raise RuntimeError("size mismatch owner_pid=31337")

    monkeypatch.setattr(
        broker_transport,
        "LeaseBroker",
        _make_fake_lease_broker_cls(open_named_fn=fail_busy, probe_owner_pid_fn=lambda _name: None),
    )

    busy_name = f"/vtb-busy-worker-{id(fail_busy)}"
    with pytest.raises(BrokerSegmentInUseError) as exc_info:
        AsyncBrokerTransport(BrokerConfig(role="worker", shm_name=busy_name))

    assert exc_info.value.owner_pid == 31337


def test_named_segment_attach_success_paths(monkeypatch: pytest.MonkeyPatch) -> None:
    """Owner and worker named attach success paths populate created flag and native handle."""
    fake_owner = _FakeNativeBroker(colocated_cache=_FakeStatementCache(8), owner_pid=101)
    fake_worker = _FakeNativeBroker(colocated_cache=_FakeStatementCache(8), owner_pid=101)

    monkeypatch.setattr(
        broker_transport,
        "LeaseBroker",
        _make_fake_lease_broker_cls(
            open_or_create_fn=lambda *_args, **_kwargs: (fake_owner, True),
            open_named_fn=lambda *_args, **_kwargs: fake_worker,
        ),
    )

    owner_name = f"/vtb-ok-owner-{id(fake_owner)}"
    worker_name = f"/vtb-ok-worker-{id(fake_worker)}"
    owner_transport = SyncBrokerTransport(BrokerConfig(role="owner", shm_name=owner_name))
    worker_transport = AsyncBrokerTransport(BrokerConfig(role="worker", shm_name=worker_name))

    assert owner_transport.created is True
    assert owner_transport.owner_pid == 101
    assert worker_transport.created is False
    assert worker_transport.owner_pid == 101


@pytest.mark.parametrize("err", [RuntimeError("partition table full"), ValueError("invalid pool_size")])
def test_register_partition_error_maps_to_broker_attach_error(err: BaseException) -> None:
    """Native RuntimeError/ValueError during register_partition raises BrokerAttachError."""
    native = _FakeNativeBroker(colocated_cache=_FakeStatementCache(8), register_error=err)
    transport = SyncBrokerTransport(
        BrokerConfig(role="owner"),
        native=cast("Any", native),
    )

    with pytest.raises(BrokerAttachError, match="failed to register partition 'analytics'") as exc_info:
        transport.register_partition("analytics", pool_size=4, max_overflow=2)

    assert exc_info.value.__cause__ is err


def test_register_partition_success_and_metrics_fallback() -> None:
    """Successful register_partition records pool metadata and metrics fallback counters."""
    native = _FakeNativeBroker(colocated_cache=_FakeStatementCache(8))
    transport = SyncBrokerTransport(
        BrokerConfig(role="owner", pool_size=4, max_overflow=1),
        native=cast("Any", native),
    )

    part_id = transport.register_partition("primary")
    assert part_id == 1
    assert transport.register_partition("primary") == 1
    assert len(native.registered) == 2

    snap = transport.metrics()
    assert "primary" in snap.pools
    assert snap.pools["primary"].pool_id == 1
    assert snap.pools["primary"].active_leases == 0
