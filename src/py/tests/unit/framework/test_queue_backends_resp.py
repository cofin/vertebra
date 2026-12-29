"""Unit tests for Redis and Valkey RESP stream and queue store backends."""

import logging
import sys
import time
import uuid
from typing import Any, Literal, cast

import msgspec
import pytest

import vertebra.framework.queues.backends.redis as redis_queue_mod
import vertebra.framework.queues.backends.resp as resp_queue_mod
import vertebra.framework.queues.backends.valkey as valkey_queue_mod
from tests._support.broker import (
    FakeRedisStreamClient,
    InMemoryAsyncRESPQueueStoreDriver,
    InMemoryRESPQueueStoreDriver,
)
from vertebra._vertebra import ConnectionFailure, DatabaseError, OperationalError, ProgrammingError, SharedQueue
from vertebra.db.adapters.redis import AsyncRedisQueueStore, SyncRedisQueueStore
from vertebra.db.adapters.redis.driver import (
    AsyncRedisQueueStore as DirectAsyncRedisQueueStore,
)
from vertebra.db.adapters.redis.driver import (
    SyncRedisQueueStore as DirectSyncRedisQueueStore,
)
from vertebra.db.driver import AsyncQueueStore, QueueEntry, QueueReservation, SyncQueueStore
from vertebra.db.driver.capabilities import AsyncQueueReleaseCapable, QueueHeartbeatResult, SyncQueueReleaseCapable
from vertebra.db.driver.resp_queue import AsyncRESPQueueStore, SyncRESPQueueStore
from vertebra.framework.queues import (
    AsyncRESPStreamClient,
    DeadLetterEntry,
    QueueBackendSettings,
    QueueConfig,
    QueueService,
    RedisQueueBackend,
    SharedQueueBackend,
    TaskEnvelope,
    TaskResultRecord,
    ValkeyQueueBackend,
)
from vertebra.framework.queues.backends.core import (
    ValkeyQueueBackend as BackendsValkeyQueueBackend,
)
from vertebra.framework.queues.backends.valkey import (
    AsyncRESPStreamClient as DirectValkeyStreamClient,
)
from vertebra.framework.queues.backends.valkey import (
    ValkeyQueueBackend as DirectValkeyQueueBackend,
)
from vertebra.typing import (
    ImproperConfigurationError,
    MissingDependencyError,
    reset_dependency_cache,
)
from vertebra.utils.serializers import decode_json, encode_json_bytes


def test_redis_queue_backend_requires_redis_and_host(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """RedisQueueBackend requires vertebra.db.adapters.redis._native and a valid URL, while ValkeyQueueBackend requires vertebra.db.adapters.valkey._native."""
    monkeypatch.setitem(sys.modules, "vertebra.db.adapters.redis._native", None)
    reset_dependency_cache("vertebra.db.adapters.redis._native")
    try:
        with pytest.raises(MissingDependencyError) as exc_info:
            RedisQueueBackend(QueueConfig(backend_url="redis://localhost:6379/0"))
        assert exc_info.value.package == "vertebra-core[redis]"
        assert exc_info.value.install_package == "vertebra-core[redis]"
    finally:
        monkeypatch.delitem(sys.modules, "vertebra.db.adapters.redis._native", raising=False)
        reset_dependency_cache("vertebra.db.adapters.redis._native")

    monkeypatch.setitem(sys.modules, "vertebra.db.adapters.valkey._native", None)
    reset_dependency_cache("vertebra.db.adapters.valkey._native")
    try:
        with pytest.raises(MissingDependencyError) as svc_exc:
            QueueService(QueueConfig(backend_url="valkey://localhost:6379/0"))
        assert svc_exc.value.package == "vertebra-core[valkey]"

        fake = FakeRedisStreamClient()
        assert isinstance(fake, AsyncRESPStreamClient)
        injected = ValkeyQueueBackend(client=fake)
        assert injected.client is fake
    finally:
        monkeypatch.delitem(sys.modules, "vertebra.db.adapters.valkey._native", raising=False)
        reset_dependency_cache("vertebra.db.adapters.valkey._native")

    with pytest.raises(ImproperConfigurationError, match="has no host"):
        ValkeyQueueBackend(QueueConfig(backend_url="valkey:///0"))

    fake = FakeRedisStreamClient()
    injected_redis = RedisQueueBackend(client=fake)
    assert injected_redis.client is fake

    with pytest.raises(ImproperConfigurationError, match="has no host"):
        RedisQueueBackend(QueueConfig(backend_url="redis:///0"))


@pytest.mark.parametrize(
    ("backend_cls", "url", "valid", "expected_err"),
    [
        pytest.param(RedisQueueBackend, "redis://127.0.0.1:6379/0", True, None, id="redis-tcp"),
        pytest.param(RedisQueueBackend, "rediss://127.0.0.1:6380/0", True, None, id="redis-tls"),
        pytest.param(RedisQueueBackend, "unix:///tmp/redis.sock", True, None, id="redis-unix"),
        pytest.param(RedisQueueBackend, "memory://", False, "does not support memory://", id="redis-memory"),
        pytest.param(
            RedisQueueBackend,
            "valkey://localhost:6379/0",
            False,
            "valkey:// URLs are not supported by RedisQueueBackend",
            id="redis-rejects-valkey",
        ),
        pytest.param(
            RedisQueueBackend,
            "valkeys://localhost:6380/0",
            False,
            "valkey:// URLs are not supported by RedisQueueBackend",
            id="redis-rejects-valkeys",
        ),
        pytest.param(ValkeyQueueBackend, "valkey://127.0.0.1:6379/0", True, None, id="valkey-tcp"),
        pytest.param(ValkeyQueueBackend, "valkeys://127.0.0.1:6380/0", True, None, id="valkey-tls"),
        pytest.param(ValkeyQueueBackend, "unix:///tmp/valkey.sock", True, None, id="valkey-unix"),
        pytest.param(ValkeyQueueBackend, "memory://", False, "does not support memory://", id="valkey-memory"),
        pytest.param(
            ValkeyQueueBackend,
            "redis://localhost:6379/0",
            False,
            "redis:// URLs are not supported by ValkeyQueueBackend",
            id="valkey-rejects-redis",
        ),
        pytest.param(
            ValkeyQueueBackend,
            "rediss://localhost:6380/0",
            False,
            "redis:// URLs are not supported by ValkeyQueueBackend",
            id="valkey-rejects-rediss",
        ),
    ],
)
def test_redis_and_valkey_queue_backend_url_schemes(
    backend_cls: type[Any],
    url: str,
    valid: bool,
    expected_err: str | None,
) -> None:
    """Redis and Valkey queue backends accept their native + unix schemes and reject memory:// and cross-scheme URLs."""
    if valid:
        assert backend_cls(QueueConfig(backend_url=url), client=FakeRedisStreamClient()) is not None
    else:
        with pytest.raises(ImproperConfigurationError, match=expected_err or ""):
            backend_cls(QueueConfig(backend_url=url))


def test_valkey_queue_backend_isolation(monkeypatch: pytest.MonkeyPatch) -> None:
    """ValkeyQueueBackend and AsyncRESPStreamClient are isolated from framework.queues.redis."""
    assert ValkeyQueueBackend is DirectValkeyQueueBackend
    assert BackendsValkeyQueueBackend is DirectValkeyQueueBackend
    assert AsyncRESPStreamClient is DirectValkeyStreamClient

    fake = FakeRedisStreamClient()
    assert isinstance(fake, DirectValkeyStreamClient)

    monkeypatch.setattr(DirectValkeyQueueBackend, "_build_client", staticmethod(lambda cfg: fake))
    backend = QueueService._build_backend(QueueConfig(backend_url="valkey://localhost:6379/0", stream_prefix="test"))
    assert isinstance(backend, DirectValkeyQueueBackend)
    assert backend.client is fake


@pytest.mark.parametrize(
    ("backend_cls", "backend_url", "lua_src"),
    [
        (RedisQueueBackend, "redis://127.0.0.1:6379/0", redis_queue_mod._PROMOTE_SCHEDULED_LUA),
        (ValkeyQueueBackend, "valkey://127.0.0.1:6379/0", valkey_queue_mod._PROMOTE_SCHEDULED_LUA),
    ],
    ids=["redis", "valkey"],
)
async def test_redis_and_valkey_lua_promote_array_like_envelope(
    backend_cls: type[Any],
    backend_url: str,
    lua_src: str,
) -> None:
    """Redis and Valkey promotion Lua scripts extract array_like TaskEnvelope fields and promote scheduled retries."""
    env = TaskEnvelope(
        task_id="arr-1",
        task_name="dispatch_webhook",
        lane="agent",
        scheduled_at=10.0,
        max_retries=3,
    )
    raw = encode_json_bytes(env)
    decoded = decode_json(raw)
    assert isinstance(decoded, list)
    assert decoded[1] == "dispatch_webhook"
    assert decoded[2] == "agent"

    assert "data.lane or data[3]" in lua_src
    assert "data.task_name or data[2]" in lua_src
    assert "if ok and data and lane then" in lua_src

    client = FakeRedisStreamClient()
    backend = backend_cls(QueueConfig(backend_url=backend_url), client=client)
    await backend.enqueue(msgspec.structs.replace(env, scheduled_at=None))
    claimed = await backend.dequeue(["agent"], batch_size=1)
    assert len(claimed) == 1
    dlq_res = await backend.nack(claimed[0], error="retry me", delay_seconds=5.0)
    assert dlq_res is None
    assert len(client._zsets["vtb:queue:scheduled"]) == 1
    promoted = await backend.promote_scheduled(now=time.time() + 10.0)
    assert promoted == 1
    reclaimed = await backend.dequeue(["agent"], batch_size=1)
    assert len(reclaimed) == 1
    assert reclaimed[0].attempt == 2
    await backend.close()


async def test_redis_queue_backend_dlq_replay_via_shared_resp_module() -> None:
    """Verify RedisQueueBackend inherits RESPStreamQueueBackend and supports DLQ + replay."""
    assert issubclass(RedisQueueBackend, resp_queue_mod.RESPStreamQueueBackend)
    client = FakeRedisStreamClient()
    backend = RedisQueueBackend(QueueConfig(backend_url="redis://127.0.0.1:6379/0"), client=client)
    env = TaskEnvelope(task_id="r-dlq-1", task_name="send", lane="io", max_retries=1)
    await backend.enqueue(env)
    claimed = await backend.dequeue(["io"], batch_size=1)
    assert len(claimed) == 1
    dlq = await backend.nack(claimed[0], error="boom", send_to_dlq=True)
    assert dlq is not None
    entries = await backend.list_dlq()
    assert len(entries) == 1
    assert entries[0].dlq_id == dlq.dlq_id
    replayed = await backend.replay_dlq(dlq.dlq_id)
    assert replayed is not None
    assert replayed.task_id == "r-dlq-1"
    assert await backend.list_dlq() == []
    await backend.close()


def test_sync_redis_queue_store_full_lifecycle() -> None:
    """Verify SyncRedisQueueStore exports and full SyncQueueStore lifecycle over RESP test double."""
    assert SyncRedisQueueStore is DirectSyncRedisQueueStore
    assert issubclass(SyncRedisQueueStore, resp_queue_mod.RESPQueueStoreBase)
    fake_driver = InMemoryRESPQueueStoreDriver()
    store = SyncRedisQueueStore(cast("Any", fake_driver), key_prefix="test:redis")
    assert isinstance(store, SyncQueueStore)
    store.ensure_schema()

    assert store.reserve_identity("idem-r1", job_id="job-r1", task_name="bill") is None
    contender = store.reserve_identity("idem-r1", job_id="job-r2", task_name="other")
    assert isinstance(contender, QueueReservation)
    assert contender.job_id == "job-r1"
    assert store.reset_identity("idem-r1", expected_job_id="wrong") is False
    assert store.get_reservation("idem-r1") == contender

    store.enqueue_many(
        [
            QueueEntry(
                job_id="j-done",
                queue="alpha",
                task_name="t1",
                payload=b'{"x":1}',
                completed_at_ms=100,
                headers={"key": "k-done"},
            ),
            QueueEntry(
                job_id="j-overdue",
                queue="beta",
                task_name="t2",
                payload=b"{}",
                expires_at_ms=500,
            ),
            QueueEntry(
                job_id="j-work",
                queue="beta",
                task_name="t3",
                payload=b"hello",
                max_attempts=2,
                headers={"key": "k-work"},
            ),
        ]
    )
    assert [e.job_id for e in store.list_entries(queue=None)] == ["j-done", "j-overdue", "j-work"]
    by_key = store.get_entry_by_key("k-work", queue="beta")
    assert by_key is not None
    assert by_key.job_id == "j-work"
    assert store.expire_overdue(now_ms=600) == 1
    assert store.claim(["alpha"], limit=1, worker_id="w-0")[0].job_id == "j-done"
    assert store.ack("j-done", attempt=1) is True
    assert store.cleanup_terminal(before_ms=200) == 1
    assert store.get_entry("j-done") is None
    assert store.get_reservation("idem-r1") == contender

    claimed = store.claim(["beta"], limit=1, worker_id="w-1", lease_seconds=10.0)
    assert len(claimed) == 1
    assert claimed[0].job_id == "j-work"
    assert store.assign_worker("j-work", worker_id="w-2", attempt=1) is True
    assert store.touch_heartbeats(["j-work"], heartbeat_at_ms=999) == 1
    touched = store.get_entry("j-work")
    assert touched is not None
    assert touched.heartbeat_at_ms == 999
    assert store.null_heartbeats(["j-work"]) == 1
    nulled = store.get_entry("j-work")
    assert nulled is not None
    assert nulled.heartbeat_at_ms is None
    assert store.nack("j-work", attempt=1, error="retry", retry_delay_s=5.0) is True
    assert store.next_due_delay(["beta"]) is not None
    assert store.interrupt_task("j-work", error="cancelled") is True
    assert store.reset_identity("idem-r1", expected_job_id="job-r1") is True
    assert store.reserve_unique_key("uniq-1", ttl_seconds=10.0) is True
    assert store.reserve_unique_key("uniq-1", ttl_seconds=10.0) is False
    assert store.release_unique_key("uniq-1") is True
    assert store.acquire_lease("cron-1", owner_id="owner-a", ttl_seconds=10.0) is True
    assert store.acquire_lease("cron-1", owner_id="owner-b", ttl_seconds=10.0) is False
    assert store.release_lease("cron-1", owner_id="owner-a") is True
    store.close()
    assert fake_driver.closed is True


async def test_async_redis_queue_store_full_lifecycle() -> None:
    """Verify AsyncRedisQueueStore exports and full AsyncQueueStore lifecycle over RESP test double."""
    assert AsyncRedisQueueStore is DirectAsyncRedisQueueStore
    assert issubclass(AsyncRedisQueueStore, resp_queue_mod.RESPQueueStoreBase)
    fake_driver = InMemoryAsyncRESPQueueStoreDriver()
    store = AsyncRedisQueueStore(cast("Any", fake_driver), key_prefix="test:aredis")
    assert isinstance(store, AsyncQueueStore)
    await store.ensure_schema()

    assert await store.reserve_identity("idem-ar1", job_id="job-ar1", task_name="bill") is None
    contender = await store.reserve_identity("idem-ar1", job_id="job-ar2", task_name="other")
    assert isinstance(contender, QueueReservation)
    assert contender.job_id == "job-ar1"

    await store.enqueue(
        QueueEntry(
            job_id="aj-done",
            queue="q1",
            task_name="t1",
            payload=b"{}",
            completed_at_ms=100,
        )
    )
    await store.enqueue(
        QueueEntry(
            job_id="aj-overdue",
            queue="q2",
            task_name="t2",
            payload=b"{}",
            expires_at_ms=500,
        )
    )
    assert [e.job_id for e in await store.list_entries(queue=None)] == ["aj-done", "aj-overdue"]
    assert await store.expire_overdue(now_ms=600) == 1
    claimed = await store.claim(["q1"], limit=1, worker_id="w-1")
    assert len(claimed) == 1
    assert await store.ack("aj-done", attempt=1) is True
    assert await store.cleanup_terminal(before_ms=200) == 1
    assert await store.get_entry("aj-done") is None
    assert await store.get_reservation("idem-ar1") == contender
    assert await store.reset_identity("idem-ar1", expected_job_id="job-ar1") is True
    await store.aclose()
    assert fake_driver._sync.closed is True


def test_sync_resp_queue_store_fences_ack_nack_and_release_on_worker_id() -> None:
    """Verify SyncRESPQueueStore rejects settlement from a non-owning worker and release keeps the attempt."""
    store = SyncRESPQueueStore(InMemoryRESPQueueStoreDriver())
    assert isinstance(store, SyncQueueReleaseCapable)

    job_id = store.enqueue(QueueEntry(job_id="rj-1", queue="default", task_name="job", payload=b"{}", max_attempts=3))
    claimed = store.claim(["default"], limit=1, worker_id="w-owner", lease_seconds=30.0)
    assert [entry.attempt for entry in claimed] == [1]

    assert store.ack(job_id, attempt=1, worker_id="w-stale") is False
    assert store.nack(job_id, attempt=1, error="stale", retry_delay_s=None, worker_id="w-stale") is False
    assert store.release(job_id, attempt=1, worker_id="w-stale") is False

    assert store.release(job_id, attempt=1, worker_id="w-owner") is True
    reclaimed = store.claim(["default"], limit=1, worker_id="w-next", lease_seconds=30.0)
    assert [entry.attempt for entry in reclaimed] == [1]
    assert store.ack(job_id, attempt=1, worker_id="w-next") is True


async def test_async_resp_queue_store_fences_release_on_worker_id() -> None:
    """Verify AsyncRESPQueueStore rejects release from a non-owning worker and release keeps the attempt."""
    store = AsyncRESPQueueStore(InMemoryAsyncRESPQueueStoreDriver())
    assert isinstance(store, AsyncQueueReleaseCapable)

    job_id = await store.enqueue(
        QueueEntry(job_id="arj-1", queue="default", task_name="job", payload=b"{}", max_attempts=3)
    )
    claimed = await store.claim(["default"], limit=1, worker_id="aw-1", lease_seconds=30.0)
    assert len(claimed) == 1

    assert await store.release(job_id, attempt=1, worker_id="aw-wrong") is False
    assert await store.release(job_id, attempt=1, worker_id="aw-1") is True
    reclaimed = await store.claim(["default"], limit=1, worker_id="aw-2", lease_seconds=30.0)
    assert [entry.attempt for entry in reclaimed] == [1]
    assert await store.ack(job_id, attempt=1, worker_id="aw-2") is True


async def test_redis_queue_backend_repeated_ack_and_stale_nack_skip_dlq() -> None:
    """Verify RedisQueueBackend reports a repeated ack as False and a stale nack never reaches the DLQ."""
    backend = RedisQueueBackend(
        QueueConfig(backend_url="redis://localhost", consumer_name="w-1"), client=FakeRedisStreamClient()
    )
    await backend.enqueue(TaskEnvelope(task_id="r-1", task_name="work", lane="io", max_retries=1))
    claimed = await backend.dequeue(["io"], batch_size=1)
    assert len(claimed) == 1

    assert await backend.ack(claimed[0]) is True
    assert await backend.ack(claimed[0]) is False
    assert await backend.nack(claimed[0], error="stale", send_to_dlq=True) is None
    assert await backend.list_dlq() == []
    await backend.on_drain()


@pytest.mark.parametrize(
    ("backend_cls", "backend_url"),
    [
        (RedisQueueBackend, "redis://127.0.0.1:6379/0"),
        (ValkeyQueueBackend, "valkey://127.0.0.1:6379/0"),
    ],
    ids=["redis", "valkey"],
)
async def test_resp_enqueue_logs_warning_on_wakeup_client_error_and_propagates_non_client_errors(
    backend_cls: type[Any],
    backend_url: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Enqueue and enqueue_sync succeed and warn on DatabaseError wakeup failures while propagating other errors."""

    class _FailingAsyncNotifier:
        def __init__(self, exc: Exception) -> None:
            self._exc = exc

        async def publish(self, channel: str, message: str) -> None:
            del channel, message
            raise self._exc

    class _FailingSyncNotifier:
        def __init__(self, exc: Exception) -> None:
            self._exc = exc

        def publish(self, channel: str, message: str) -> None:
            del channel, message
            raise self._exc

    class _MinimalSyncClient:
        def __init__(self) -> None:
            self.added: list[tuple[str, dict[str, Any]]] = []

        def xadd(
            self,
            stream: str,
            fields: dict[str, Any],
            id: str = "*",
            maxlen: int | None = None,
            approximate: bool = True,
        ) -> str:
            del id, maxlen, approximate
            self.added.append((stream, dict(fields)))
            return f"1-{len(self.added)}"

        def zadd(self, key: str, mapping: dict[str, float]) -> int:
            del key, mapping
            return 1

        def set(self, key: str, value: str, nx: bool = False, px: int | None = None) -> bool:
            del key, value, nx, px
            return True

        def get(self, key: str) -> str | None:
            del key
            return None

        def publish(self, channel: str, message: Any) -> int:
            del channel, message
            return 0

        def close(self) -> None:
            return None

    async_client = FakeRedisStreamClient()
    sync_client = _MinimalSyncClient()
    backend = backend_cls(
        QueueConfig(backend_url=backend_url),
        client=async_client,
        sync_client=sync_client,
        notification_source=_FailingAsyncNotifier(OperationalError("pubsub unavailable")),
        sync_notification_source=_FailingSyncNotifier(ConnectionFailure("socket closed")),
    )

    with caplog.at_level(logging.WARNING, logger=resp_queue_mod.__name__):
        async_env = await backend.enqueue(TaskEnvelope(task_id="w-async", task_name="job", lane="io"))
        sync_env = backend.enqueue_sync(TaskEnvelope(task_id="w-sync", task_name="job", lane="agent"))

    assert async_env.receipt_handle is not None
    assert sync_env.receipt_handle == "1-1"
    assert len(async_client._streams["vtb:queue:lane:io"]) == 1
    assert len(sync_client.added) == 1
    warning_messages = [rec.getMessage() for rec in caplog.records if rec.levelno == logging.WARNING]
    assert any("io" in msg and "pubsub unavailable" in msg for msg in warning_messages)
    assert any("agent" in msg and "socket closed" in msg for msg in warning_messages)

    buggy_backend = backend_cls(
        QueueConfig(backend_url=backend_url),
        client=FakeRedisStreamClient(),
        sync_client=_MinimalSyncClient(),
        notification_source=_FailingAsyncNotifier(TypeError("unexpected bug")),
        sync_notification_source=_FailingSyncNotifier(TypeError("unexpected sync bug")),
    )
    with pytest.raises(TypeError, match="unexpected bug"):
        await buggy_backend.enqueue(TaskEnvelope(task_id="w-bug-a", task_name="job", lane="io"))
    with pytest.raises(TypeError, match="unexpected sync bug"):
        buggy_backend.enqueue_sync(TaskEnvelope(task_id="w-bug-s", task_name="job", lane="io"))


async def test_resp_dequeue_ignores_busygroup_and_propagates_other_xgroup_create_errors() -> None:
    """xgroup_create ignores BUSYGROUP DatabaseError and re-raises every other error."""

    class _XGroupErrorClient(FakeRedisStreamClient):
        def __init__(self, exc: Exception) -> None:
            super().__init__()
            self._exc = exc

        async def xgroup_create(self, stream: str, group: str, id: str = "$", mkstream: bool = False) -> bool:
            del stream, group, id, mkstream
            raise self._exc

    busy_client = _XGroupErrorClient(ProgrammingError("BUSYGROUP Consumer Group name already exists"))
    busy_backend = RedisQueueBackend(QueueConfig(backend_url="redis://127.0.0.1:6379/0"), client=busy_client)
    await busy_backend.enqueue(TaskEnvelope(task_id="bg-1", task_name="work", lane="io"))
    claimed = await busy_backend.dequeue(["io"], batch_size=1)
    assert [env.task_id for env in claimed] == ["bg-1"]

    wrongtype_backend = RedisQueueBackend(
        QueueConfig(backend_url="redis://127.0.0.1:6379/0"),
        client=_XGroupErrorClient(
            ProgrammingError("WRONGTYPE Operation against a key holding the wrong kind of value")
        ),
    )
    with pytest.raises(ProgrammingError, match="WRONGTYPE"):
        await wrongtype_backend.dequeue(["io"], batch_size=1)

    readonly_backend = ValkeyQueueBackend(
        QueueConfig(backend_url="valkey://127.0.0.1:6379/0"),
        client=_XGroupErrorClient(OperationalError("READONLY You can't write against a read only replica.")),
    )
    with pytest.raises(OperationalError, match="READONLY"):
        await readonly_backend.dequeue(["io"], batch_size=1)

    non_client_backend = RedisQueueBackend(
        QueueConfig(backend_url="redis://127.0.0.1:6379/0"),
        client=_XGroupErrorClient(RuntimeError("BUSYGROUP spoofed")),
    )
    with pytest.raises(RuntimeError, match="BUSYGROUP spoofed"):
        await non_client_backend.dequeue(["io"], batch_size=1)


@pytest.mark.parametrize(
    ("adapter_cls", "sync_adapter_cls"),
    [
        (redis_queue_mod._AsyncRedisStreamAdapter, redis_queue_mod._SyncRedisStreamAdapter),
        (valkey_queue_mod._AsyncValkeyStreamAdapter, valkey_queue_mod._SyncValkeyStreamAdapter),
    ],
    ids=["redis", "valkey"],
)
async def test_resp_stream_adapters_share_identical_members_and_valkey_aclose_awaits_directly(
    adapter_cls: type[Any],
    sync_adapter_cls: type[Any],
) -> None:
    """Redis and Valkey stream adapters delegate shared RESP operations and close their underlying clients."""

    class _FakeAsyncRESPClient:
        def __init__(self) -> None:
            self.kv: dict[str, bytes] = {}
            self.calls: list[tuple[str, Any]] = []
            self.closed = False

        async def xgroup_create(self, stream: str, group: str, id: str = "$", mkstream: bool = False) -> bool:
            self.calls.append(("xgroup_create", (stream, group, id, mkstream)))
            return True

        async def xadd(
            self,
            stream: str,
            fields: Any,
            id: str = "*",
            maxlen: int | None = None,
            approximate: bool = True,
        ) -> bytes:
            self.calls.append(("xadd", (stream, fields, id, maxlen, approximate)))
            return b"1-0"

        async def xack(self, stream: str, group: str, ids: list[str]) -> int:
            self.calls.append(("xack", (stream, group, ids)))
            return len(ids)

        async def xautoclaim(
            self,
            stream: str,
            group: str,
            consumer: str,
            min_idle_time: int,
            start_id: str = "0-0",
            count: int | None = None,
        ) -> tuple[bytes, list[tuple[bytes, list[tuple[bytes, bytes]]]], list[bytes]]:
            self.calls.append(("xautoclaim", (stream, group, consumer, min_idle_time, start_id, count)))
            return b"0-0", [(b"1-0", [(b"payload", b"{}")])], [b"0-9"]

        async def xdel(self, stream: str, ids: list[str]) -> int:
            self.calls.append(("xdel", (stream, ids)))
            return len(ids)

        async def set(self, key: str, value: str, nx: bool = False, px: int | None = None) -> bool:
            self.calls.append(("set", (key, value, nx, px)))
            self.kv[key] = value.encode("utf-8")
            return True

        async def get(self, key: str) -> bytes | None:
            return self.kv.get(key)

        def close(self) -> None:
            self.closed = True

        async def aclose(self) -> None:
            self.closed = True

    class _FakeSyncRESPClient:
        def __init__(self) -> None:
            self.kv: dict[str, bytes] = {}
            self.published: list[tuple[str, Any]] = []
            self.closed = False

        def xadd(
            self,
            stream: str,
            fields: Any,
            id: str = "*",
            maxlen: int | None = None,
            approximate: bool = True,
        ) -> bytes:
            del stream, fields, id, maxlen, approximate
            return b"2-0"

        def zadd(self, key: str, mapping: Any) -> int:
            del key, mapping
            return 1

        def set(self, key: str, value: str, nx: bool = False, px: int | None = None) -> bool:
            del nx, px
            self.kv[key] = value.encode("utf-8")
            return True

        def get(self, key: str) -> bytes | None:
            return self.kv.get(key)

        def publish(self, channel: str, message: Any) -> int:
            self.published.append((channel, message))
            return 1

        def close(self) -> None:
            self.closed = True

    raw_async = _FakeAsyncRESPClient()
    adapter = adapter_cls(raw_async)
    assert await adapter.xgroup_create("lane:io", "workers", id="0", mkstream=True) is True
    assert await adapter.xadd("lane:io", {"payload": "{}"}) == "1-0"
    assert await adapter.xack("lane:io", "workers", "1-0") == 1
    next_id, entries, deleted = await adapter.xautoclaim("lane:io", "workers", "w-1", 1000)
    assert next_id == "0-0"
    assert entries == [("1-0", {"payload": b"{}"})]
    assert deleted == ["0-9"]
    assert await adapter.xdel("lane:io", "1-0") == 1
    assert await adapter.set("lease:1", "w-1", nx=True, px=5000) is True
    assert await adapter.get("lease:1") == "w-1"
    await adapter.aclose()
    assert raw_async.closed is True

    raw_sync = _FakeSyncRESPClient()
    sync_adapter = sync_adapter_cls(raw_sync)
    assert sync_adapter.xadd("lane:io", {"payload": "{}"}) == "2-0"
    assert sync_adapter.zadd("scheduled", {"job-1": 10.0}) == 1
    assert sync_adapter.set("lease:2", "w-2", nx=True, px=1000) is True
    assert sync_adapter.get("lease:2") == "w-2"
    assert sync_adapter.publish("wakeup", "io") == 1
    assert raw_sync.published == [("wakeup", "io")]
    sync_adapter.close()
    assert raw_sync.closed is True


def _to_payload_variant(raw: bytes, kind: Literal["bytes", "bytearray", "memoryview", "str"]) -> Any:
    if kind == "bytes":
        return raw
    if kind == "bytearray":
        return bytearray(raw)
    if kind == "memoryview":
        return memoryview(raw)
    return raw.decode("utf-8")


@pytest.mark.parametrize("payload_kind", ["str", "bytes"])
async def test_resp_queue_single_pass_typed_decode_for_str_and_bytes(
    payload_kind: Literal["str", "bytes"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """RESPStreamQueueBackend decodes str and bytes payloads without msgspec.convert."""

    class _SyncKVReader:
        def __init__(self, kv: dict[str, tuple[Any, float | None]]) -> None:
            self._kv = kv

        def get(self, key: str) -> str | bytes | None:
            item = self._kv.get(key)
            return None if item is None else item[0]

        def close(self) -> None:
            return

    client = FakeRedisStreamClient()
    sync_client = _SyncKVReader(client._kv)
    backend = RedisQueueBackend(
        QueueConfig(backend_url="redis://127.0.0.1:6379/0"),
        client=client,
        sync_client=cast("Any", sync_client),
    )

    def _forbid_convert(*args: Any, **kwargs: Any) -> Any:
        del args, kwargs
        msg = "two-pass msgspec.convert must not be called"
        raise AssertionError(msg)

    monkeypatch.setattr(msgspec, "convert", _forbid_convert)

    envelope = TaskEnvelope(
        task_id="resp-single-1",
        task_name="billing.sync",
        lane="io",
        args=(7,),
        kwargs={"mode": "fast"},
        attempt=2,
        max_retries=3,
    )
    env_payload = _to_payload_variant(encode_json_bytes(envelope), payload_kind)
    decoded_env = backend._decode_envelope({"payload": env_payload}, "1700000000-0")
    assert isinstance(decoded_env, TaskEnvelope)
    assert decoded_env.task_id == "resp-single-1"
    assert decoded_env.args == (7,)
    assert decoded_env.kwargs == {"mode": "fast"}
    assert decoded_env.receipt_handle == "1700000000-0"

    with pytest.raises(ValueError, match="Missing payload"):
        backend._decode_envelope({"payload": b"" if payload_kind == "bytes" else ""}, "1700000000-1")

    result_record = TaskResultRecord(
        task_id="resp-single-1",
        status="completed",
        result={"sum": 99},
        completed_at=1234.5,
    )
    result_payload = _to_payload_variant(encode_json_bytes(result_record), payload_kind)
    client._kv[f"{backend._prefix}:result:resp-single-1"] = (result_payload, None)

    sync_res = backend.get_result("resp-single-1")
    async_res = await backend.aget_result("resp-single-1")
    assert isinstance(sync_res, TaskResultRecord)
    assert isinstance(async_res, TaskResultRecord)
    assert sync_res == result_record
    assert async_res == result_record

    dlq_entry = DeadLetterEntry(
        dlq_id="dlq-single-1",
        envelope=envelope,
        error_type="TimeoutError",
        error_message="upstream timeout",
        failed_at=100.0,
    )
    dlq_payload = _to_payload_variant(encode_json_bytes(dlq_entry), payload_kind)
    dlq_key = f"{backend._prefix}:dlq"
    client._streams[dlq_key].append(("1-0", {"dlq_id": "dlq-single-1", "payload": dlq_payload}))

    listed = await backend.list_dlq()
    assert len(listed) == 1
    assert isinstance(listed[0], DeadLetterEntry)
    assert listed[0].dlq_id == "dlq-single-1"
    assert listed[0].envelope == envelope

    replayed = await backend.replay_dlq("dlq-single-1")
    assert isinstance(replayed, TaskEnvelope)
    assert replayed.task_id == "resp-single-1"
    assert replayed.attempt == 1
    assert await backend.list_dlq() == []

    client._streams[dlq_key].append(("2-0", {"dlq_id": "dlq-single-2", "payload": dlq_payload}))
    purged = await backend.purge_terminal(older_than_seconds=60.0)
    assert purged == 1
    assert await backend.list_dlq() == []

    await backend.close()


@pytest.mark.parametrize(
    "backend_kind",
    ["redis", "valkey", "shm"],
    ids=["redis", "valkey", "shm"],
)
async def test_resp_and_shm_request_cancel_and_heartbeat_result(
    backend_kind: Literal["redis", "valkey", "shm"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """RESP and SHM backends support request_cancel, QueueHeartbeatResult, and flag cleanup on settlement."""
    now = [time.time()]
    monkeypatch.setattr(time, "time", lambda: now[0])
    ring_name: str | None = None
    if backend_kind == "redis":
        backend: Any = RedisQueueBackend(
            QueueConfig(backend_url="redis://127.0.0.1:6379/0", stream_prefix=f"vtb:q:{uuid.uuid4().hex[:6]}"),
            client=FakeRedisStreamClient(),
        )
    elif backend_kind == "valkey":
        backend = ValkeyQueueBackend(
            QueueConfig(backend_url="valkey://127.0.0.1:6379/0", stream_prefix=f"vtb:q:{uuid.uuid4().hex[:6]}"),
            client=FakeRedisStreamClient(),
        )
    else:
        ring_name = f"vtb-test-shm-cancel-{uuid.uuid4().hex[:8]}"
        backend = SharedQueueBackend(QueueConfig(backend_url=f"shm://{ring_name}", consumer_name="shm-cancel-worker"))

    try:
        assert await backend.request_cancel("nonexistent-task") is False

        cancel_env = TaskEnvelope(
            task_id=f"cancel-{uuid.uuid4().hex[:8]}",
            task_name="work.cancel",
            lane="io",
            max_retries=3,
        )
        keep_env = TaskEnvelope(
            task_id=f"keep-{uuid.uuid4().hex[:8]}",
            task_name="work.keep",
            lane="io",
            max_retries=3,
        )
        await backend.enqueue(cancel_env)
        await backend.enqueue(keep_env)
        if backend_kind == "shm":
            assert await backend.request_cancel(cancel_env.task_id) is False

        claimed = await backend.dequeue(["io"], batch_size=2)
        assert {env.task_id for env in claimed} == {cancel_env.task_id, keep_env.task_id}
        by_id = {env.task_id: env for env in claimed}

        initial_hb = await backend.heartbeat(by_id[cancel_env.task_id])
        assert initial_hb == QueueHeartbeatResult(touched_job_ids=frozenset({cancel_env.task_id}))

        assert await backend.request_cancel(cancel_env.task_id) is True

        single_hb = await backend.heartbeat(by_id[cancel_env.task_id])
        assert single_hb == QueueHeartbeatResult(
            touched_job_ids=frozenset({cancel_env.task_id}),
            cancel_requested_job_ids=frozenset({cancel_env.task_id}),
        )

        batch_hb = await backend.heartbeat([cancel_env.task_id, keep_env.task_id, "missing-task"])
        assert batch_hb == QueueHeartbeatResult(
            touched_job_ids=frozenset({cancel_env.task_id, keep_env.task_id}),
            missed_job_ids=frozenset({"missing-task"}),
            cancel_requested_job_ids=frozenset({cancel_env.task_id}),
        )

        now[0] += 0.01
        assert await backend.release(by_id[cancel_env.task_id]) is True
        reclaimed_after_release = await backend.dequeue(["io"], batch_size=1)
        assert [env.task_id for env in reclaimed_after_release] == [cancel_env.task_id]
        after_release_hb = await backend.heartbeat(reclaimed_after_release[0])
        assert after_release_hb == QueueHeartbeatResult(touched_job_ids=frozenset({cancel_env.task_id}))

        assert await backend.request_cancel(cancel_env.task_id) is True
        now[0] += 0.01
        assert await backend.nack(reclaimed_after_release[0], error="retryable", delay_seconds=0.0) is None
        reclaimed_after_nack = await backend.dequeue(["io"], batch_size=1)
        assert [env.task_id for env in reclaimed_after_nack] == [cancel_env.task_id]
        after_nack_hb = await backend.heartbeat(reclaimed_after_nack[0])
        assert after_nack_hb == QueueHeartbeatResult(touched_job_ids=frozenset({cancel_env.task_id}))

        assert await backend.request_cancel(cancel_env.task_id) is True
        assert await backend.ack(reclaimed_after_nack[0]) is True
        assert await backend.request_cancel(cancel_env.task_id) is False
        after_ack_hb = await backend.heartbeat(reclaimed_after_nack[0])
        assert after_ack_hb == QueueHeartbeatResult(missed_job_ids=frozenset({cancel_env.task_id}))

        if backend_kind == "shm":
            assert await backend.cancel_task(keep_env.task_id, include_running=False) is False
        assert await backend.cancel_task(keep_env.task_id, include_running=True) is True
        cancelled_rec = await backend.get_task(keep_env.task_id)
        assert cancelled_rec is not None
        assert cancelled_rec.status == "cancelled"
        if backend_kind in ("redis", "valkey"):
            cancelled_hb = await backend.heartbeat(by_id[keep_env.task_id])
            assert keep_env.task_id in cancelled_hb.cancel_requested_job_ids
    finally:
        await backend.close()
        if ring_name is not None:
            SharedQueue.unlink(ring_name)


async def test_resp_backend_request_cancel_forwards_to_resp_queue_store() -> None:
    """RESPStreamQueueBackend forwards request_cancel and heartbeat to a bound RESPQueueStoreBase."""
    store = AsyncRESPQueueStore(InMemoryAsyncRESPQueueStoreDriver())
    await store.enqueue(
        QueueEntry(
            job_id="resp-store-cancel-1",
            queue="io",
            task_name="work.store",
            payload=b"{}",
        )
    )
    claimed = await store.claim(["io"], limit=1, worker_id="w-store", lease_seconds=30.0)
    assert len(claimed) == 1

    settings = QueueBackendSettings(kind="redis", store=store)
    backend = RedisQueueBackend(settings, client=FakeRedisStreamClient())
    backend._claim_id = "w-store"
    try:
        assert await backend.request_cancel("resp-store-cancel-1") is True
        hb = await backend.heartbeat(["resp-store-cancel-1", "resp-store-missing"])
        assert hb == QueueHeartbeatResult(
            touched_job_ids=frozenset({"resp-store-cancel-1"}),
            missed_job_ids=frozenset({"resp-store-missing"}),
            cancel_requested_job_ids=frozenset({"resp-store-cancel-1"}),
        )
    finally:
        await backend.close()
        await store.aclose()


async def test_resp_stream_heartbeat_xclaims_pel_validates_lease_and_avoids_xrange_scan() -> None:
    """RESPStreamQueueBackend.heartbeat resets PEL idle via XCLAIM, validates lease_seconds, and avoids xrange scans."""
    inner = FakeRedisStreamClient()

    class _CountingClient:
        def __init__(self, wrapped: FakeRedisStreamClient) -> None:
            self._wrapped = wrapped
            self.xrange_calls = 0

        def __getattr__(self, name: str) -> Any:
            return getattr(self._wrapped, name)

        async def xrange(
            self, stream: str, min: str = "-", max: str = "+", count: int | None = None
        ) -> list[tuple[str, dict[str, Any]]]:
            self.xrange_calls += 1
            return await self._wrapped.xrange(stream, min=min, max=max, count=count)

        async def xclaim(
            self,
            stream: str,
            group: str,
            consumer: str,
            min_idle_time: int,
            *ids: str,
            justid: bool = False,
        ) -> list[Any]:
            return await self._wrapped.xclaim(stream, group, consumer, min_idle_time, *ids, justid=justid)

    client = _CountingClient(inner)
    cfg = QueueConfig(backend_url="redis://localhost:6379/0", visibility_timeout_seconds=0.05, consumer_name="w-hb")
    backend = RedisQueueBackend(cfg, client=cast("Any", client))
    try:
        env = TaskEnvelope(task_id="resp-hb-xclaim", task_name="work.hb", lane="io", max_retries=2)
        await backend.enqueue(env)
        claimed = await backend.dequeue(["io"], batch_size=1)
        assert len(claimed) == 1
        stream_key = f"{backend._prefix}:lane:io"
        pel_key = f"{stream_key}:vertebra-workers"
        entry_id = claimed[0].receipt_handle
        assert entry_id is not None
        consumer, _, fields = inner._pel[pel_key][entry_id]
        inner._pel[pel_key][entry_id] = (consumer, time.time() - 10.0, fields)

        client.xrange_calls = 0
        hb = await backend.heartbeat(claimed[0], lease_seconds=5.0)
        assert hb == QueueHeartbeatResult(touched_job_ids=frozenset({"resp-hb-xclaim"}))
        assert client.xrange_calls == 0
        _, refreshed_ts, _ = inner._pel[pel_key][entry_id]
        assert time.time() - refreshed_ts < 1.0

        with pytest.raises(ImproperConfigurationError, match="lease_seconds"):
            await backend.heartbeat(claimed[0], lease_seconds=0.0)
    finally:
        await backend.close()


async def test_resp_dequeue_caches_groups_throttles_maintenance_and_recovers_from_nogroup() -> None:
    """RESPStreamQueueBackend caches consumer groups, throttles promote/xautoclaim, and recreates groups on NOGROUP."""
    inner = FakeRedisStreamClient()

    class _SpyClient:
        def __init__(self, wrapped: FakeRedisStreamClient) -> None:
            self._wrapped = wrapped
            self.xgroup_create_calls = 0
            self.xautoclaim_calls = 0
            self.eval_calls = 0
            self.evalsha_calls = 0
            self.pipeline_calls = 0
            self.fail_next_xreadgroup_nogroup = False
            self.fail_next_evalsha_noscript = True

        def __getattr__(self, name: str) -> Any:
            return getattr(self._wrapped, name)

        async def xgroup_create(self, stream: str, group: str, id: str = "$", mkstream: bool = False) -> bool:
            self.xgroup_create_calls += 1
            return await self._wrapped.xgroup_create(stream, group, id=id, mkstream=mkstream)

        async def xautoclaim(
            self,
            stream: str,
            group: str,
            consumer: str,
            min_idle_time: int,
            start_id: str = "0-0",
            count: int | None = None,
        ) -> tuple[str, list[tuple[str, dict[str, Any]]], list[str]]:
            self.xautoclaim_calls += 1
            return await self._wrapped.xautoclaim(
                stream, group, consumer, min_idle_time, start_id=start_id, count=count
            )

        async def xreadgroup(
            self,
            group: str,
            consumer: str,
            streams: dict[str, str],
            count: int | None = None,
            block: int | None = None,
        ) -> list[Any]:
            if self.fail_next_xreadgroup_nogroup:
                self.fail_next_xreadgroup_nogroup = False
                msg = "NOGROUP No such key or consumer group"
                raise OperationalError(msg)
            return await self._wrapped.xreadgroup(group, consumer, streams, count=count, block=block)

        async def evalsha(self, sha: str, numkeys: int, *keys_and_args: Any) -> Any:
            del sha
            self.evalsha_calls += 1
            if self.fail_next_evalsha_noscript:
                self.fail_next_evalsha_noscript = False
                msg = "NOSCRIPT No matching script. Please use EVAL."
                raise OperationalError(msg)
            return await self._wrapped.eval(resp_queue_mod._PROMOTE_SCHEDULED_LUA, numkeys, *keys_and_args)

        async def eval(self, script: str, numkeys: int, *keys_and_args: Any) -> Any:
            self.eval_calls += 1
            return await self._wrapped.eval(script, numkeys, *keys_and_args)

        def pipeline(self) -> Any:
            self.pipeline_calls += 1
            outer = self

            class _Pipe:
                def __init__(self) -> None:
                    self.ops: list[tuple[str, tuple[Any, ...]]] = []

                def xdel(self, stream: str, entry_id: str) -> "_Pipe":
                    self.ops.append(("xdel", (stream, entry_id)))
                    return self

                def delete(self, key: str) -> "_Pipe":
                    self.ops.append(("delete", (key,)))
                    return self

                async def execute(self) -> list[int]:
                    results: list[int] = []
                    for op, args in self.ops:
                        if op == "xdel":
                            results.append(await outer._wrapped.xdel(*args))
                        else:
                            outer._wrapped._kv.pop(args[0], None)
                            results.append(1)
                    return results

            return _Pipe()

    spy = _SpyClient(inner)
    backend = RedisQueueBackend(
        QueueConfig(backend_url="redis://127.0.0.1:6379/0", visibility_timeout_seconds=60.0),
        client=cast("Any", spy),
    )
    try:
        for idx in range(5):
            await backend.enqueue(TaskEnvelope(task_id=f"poll-{idx}", task_name="jobs.poll", lane="io"))

        for idx in range(5):
            claimed = await backend.dequeue(["io"], batch_size=1)
            assert [env.task_id for env in claimed] == [f"poll-{idx}"]
            assert await backend.ack(claimed[0]) is True

        assert spy.xgroup_create_calls == 1
        assert spy.xautoclaim_calls == 1
        assert spy.evalsha_calls == 1
        assert spy.eval_calls == 1
        assert spy.pipeline_calls == 5

        assert await backend.promote_scheduled() == 0
        assert spy.evalsha_calls == 2
        assert spy.eval_calls == 1

        spy.fail_next_xreadgroup_nogroup = True
        await backend.enqueue(TaskEnvelope(task_id="after-flush", task_name="jobs.poll", lane="io"))
        recovered = await backend.dequeue(["io"], batch_size=1)
        assert [env.task_id for env in recovered] == ["after-flush"]
        assert spy.xgroup_create_calls == 2
    finally:
        await backend.close()


async def test_resp_get_task_short_circuits_completed_result_and_uses_cached_entry() -> None:
    """RESPStreamQueueBackend.get_task skips xrange scans on completed results and targets cached entry IDs."""
    inner = FakeRedisStreamClient()

    class _XRangeSpyClient:
        def __init__(self, wrapped: FakeRedisStreamClient) -> None:
            self._wrapped = wrapped
            self.xrange_calls: list[tuple[str, str, str, int | None]] = []

        def __getattr__(self, name: str) -> Any:
            return getattr(self._wrapped, name)

        async def xrange(
            self,
            stream: str,
            min: str = "-",
            max: str = "+",
            count: int | None = None,
        ) -> list[tuple[str, dict[str, Any]]]:
            self.xrange_calls.append((stream, min, max, count))
            return await self._wrapped.xrange(stream, min=min, max=max, count=count)

    spy = _XRangeSpyClient(inner)
    backend = RedisQueueBackend(QueueConfig(backend_url="redis://127.0.0.1:6379/0"), client=cast("Any", spy))
    try:
        await backend.astore_result(
            TaskResultRecord(
                task_id="done-resp-1",
                status="completed",
                result={"value": 7},
                completed_at=1000.0,
            )
        )
        completed = await backend.get_task("done-resp-1")
        assert completed is not None
        assert completed.status == "completed"
        assert completed.result == {"value": 7}
        assert spy.xrange_calls == []

        enqueued = await backend.enqueue(TaskEnvelope(task_id="active-resp-1", task_name="jobs.active", lane="io"))
        assert enqueued.receipt_handle is not None
        active = await backend.get_task("active-resp-1")
        assert active is not None
        assert active.task_id == "active-resp-1"
        assert active.status == "ready"
        assert spy.xrange_calls == [(f"{backend._prefix}:lane:io", enqueued.receipt_handle, enqueued.receipt_handle, 1)]
    finally:
        await backend.close()


def _make_envelope(
    *,
    task_id: str | None = None,
    task_name: str = "demo.work",
    lane: Any = "io",
    priority: int = 0,
    max_retries: int = 2,
    scheduled_at: float | None = None,
    expires_at: float | None = None,
    idempotency_key: str | None = None,
    queue: str | None = None,
    metadata: dict[str, Any] | None = None,
) -> TaskEnvelope:
    """Create a TaskEnvelope with deterministic defaults for branch testing."""
    return TaskEnvelope(
        task_id=task_id or uuid.uuid4().hex,
        task_name=task_name,
        lane=lane,
        args=(1,),
        kwargs={"k": "v"},
        attempt=1,
        max_retries=max_retries,
        enqueued_at=time.time(),
        scheduled_at=scheduled_at,
        expires_at=expires_at,
        idempotency_key=idempotency_key,
        queue=queue,
        priority=priority,
        metadata=metadata or {},
    )


class _FakeSyncRespClient:
    """Minimal SyncRESPStreamClient double for RESPStreamQueueBackend sync methods."""

    def __init__(self) -> None:
        self.streams: list[tuple[str, dict[str, Any]]] = []
        self.zsets: list[tuple[str, dict[str, float]]] = []
        self.kv: dict[str, str] = {}
        self.closed = False

    def xadd(
        self,
        stream: str,
        fields: dict[str, Any],
        id: str = "*",
        maxlen: int | None = None,
        approximate: bool = True,
    ) -> str:
        """Append entry and return synthetic stream ID."""
        _ = (id, maxlen, approximate)
        self.streams.append((stream, dict(fields)))
        return f"1-{len(self.streams)}"

    def zadd(self, key: str, mapping: dict[str, float]) -> int:
        """Record scheduled ZSET entry."""
        self.zsets.append((key, dict(mapping)))
        return len(mapping)

    def set(self, key: str, value: str, nx: bool = False, px: int | None = None) -> bool:
        """Store KV entry."""
        _ = (nx, px)
        self.kv[key] = value
        return True

    def get(self, key: str) -> str | None:
        """Fetch KV entry."""
        return self.kv.get(key)

    def publish(self, channel: str, message: Any) -> int:
        """Record publish."""
        _ = (channel, message)
        return 1

    def close(self) -> None:
        """Mark closed."""
        self.closed = True


class _FailingNotifier:
    """Notification double raising DatabaseError to exercise warning fallback branches."""

    def publish(self, channel: str, payload: str) -> Any:
        """Raise DatabaseError on publish."""
        _ = (channel, payload)
        raise DatabaseError("notify unavailable")


class _FailingAsyncNotifier:
    """Async notification double raising DatabaseError to exercise warning fallback branches."""

    async def publish(self, channel: str, payload: str) -> None:
        """Raise DatabaseError on async publish."""
        _ = (channel, payload)
        raise DatabaseError("async notify unavailable")


async def test_resp_stream_queue_backend_branches() -> None:
    """RESPStreamQueueBackend covers sync/async enqueue, notification failures, heartbeat, cancel, release, nack, and DLQ."""
    fake_async = FakeRedisStreamClient()
    fake_sync = _FakeSyncRespClient()
    backend = RedisQueueBackend(
        QueueConfig(visibility_timeout_seconds=1.0),
        client=cast("Any", fake_async),
        sync_client=cast("Any", fake_sync),
        notification_source=cast("Any", _FailingAsyncNotifier()),
        sync_notification_source=cast("Any", _FailingNotifier()),
    )

    now = time.time()
    sync_env = _make_envelope(task_id="resp-sync", lane="io")
    assert backend.enqueue_sync(sync_env).receipt_handle is not None
    sched_sync = _make_envelope(task_id="resp-sched-sync", scheduled_at=now + 60.0)
    assert backend.enqueue_sync(sched_sync).receipt_handle is None
    assert len(fake_sync.zsets) == 1

    backend.store_result(TaskResultRecord(task_id="resp-sync", status="completed", result={"ok": 1}), ttl_seconds=None)
    assert backend.get_result("resp-sync") is not None
    assert backend.get_result("missing") is None
    await backend.astore_result(TaskResultRecord(task_id="resp-async", status="completed", result=42))
    assert (await backend.aget_result("resp-async")) is not None
    assert await backend.aget_result("missing") is None

    env = _make_envelope(task_id="resp-1", lane="io", max_retries=2)
    await backend.enqueue(env)
    claimed = await backend.dequeue(["io"], batch_size=1)
    assert len(claimed) == 1 and claimed[0].task_id == "resp-1"

    with pytest.raises(ImproperConfigurationError, match="lease_seconds must be > 0"):
        await backend.heartbeat(claimed[0], lease_seconds=0.0)
    assert await backend.heartbeat([]) == QueueHeartbeatResult()

    assert await backend.request_cancel("") is False
    assert await backend.request_cancel("missing-task") is False
    assert await backend.request_cancel("resp-1") is True
    hb = await backend.heartbeat(claimed[0], lease_seconds=5.0)
    assert hb.touched_job_ids == frozenset({"resp-1"})
    assert hb.cancel_requested_job_ids == frozenset({"resp-1"})

    assert await backend.release(_make_envelope(task_id="no-handle")) is False
    assert await backend.release(claimed[0], delay_seconds=0.0) is True

    claimed_again = await backend.dequeue(["io"], batch_size=1)
    assert len(claimed_again) == 1
    assert await backend.nack(claimed_again[0], error="retry-err", delay_seconds=0.5) is None
    promoted = await backend.promote_scheduled(now=time.time() + 5.0)
    assert promoted == 1

    claimed_retry = await backend.dequeue(["io"], batch_size=1)
    assert len(claimed_retry) == 1
    dlq = await backend.nack(claimed_retry[0], error=RuntimeError("boom"), send_to_dlq=True)
    assert dlq is not None and dlq.error_type == "RuntimeError"
    assert len(await backend.list_dlq()) == 1
    dlq_task = await backend.get_task("resp-1")
    assert dlq_task is not None and dlq_task.status == "dead_letter"

    replayed = await backend.replay_dlq(dlq.dlq_id)
    assert replayed is not None and replayed.task_id == "resp-1"
    assert await backend.replay_dlq("missing-dlq") is None

    claimed_final = await backend.dequeue(["io"], batch_size=1)
    assert await backend.ack(_make_envelope(task_id="no-handle")) is False
    assert await backend.ack(claimed_final[0]) is True
    assert await backend.ack(claimed_final[0]) is False

    zero_env = _make_envelope(task_id="resp-zero", lane="io", max_retries=2)
    await backend.enqueue(zero_env)
    claimed_zero = await backend.dequeue(["io"], batch_size=1)
    assert len(claimed_zero) == 1 and claimed_zero[0].task_id == "resp-zero"
    assert await backend.nack(claimed_zero[0], error="retry-now", delay_seconds=0.0) is None
    assert await backend.promote_scheduled(now=time.time() + 5.0) == 0
    reclaimed_zero = await backend.dequeue(["io"], batch_size=1)
    assert len(reclaimed_zero) == 1
    assert reclaimed_zero[0].task_id == "resp-zero"
    assert reclaimed_zero[0].attempt == claimed_zero[0].attempt + 1
    assert reclaimed_zero[0].scheduled_at is None
    assert await backend.ack(reclaimed_zero[0]) is True

    lease = await backend.acquire_lease("cron:r", "w1", 10.0, slot="s1")
    assert lease is not None
    assert await backend.acquire_lease("cron:r", "w2", 10.0) is None
    assert await backend.renew_lease("cron:r", "w1", 10.0, slot="s2") is not None


async def test_resp_stream_cancel_claimed_fences_xautoclaim_ownership_and_delegates_to_store() -> None:
    """RESPStreamQueueBackend.cancel_claimed verifies PEL consumer ownership and delegates to bound RESP stores."""
    shared_client = FakeRedisStreamClient()
    w1 = RedisQueueBackend(
        QueueConfig(visibility_timeout_seconds=0.0, consumer_name="worker-1"),
        client=cast("Any", shared_client),
    )
    w2 = RedisQueueBackend(
        QueueConfig(visibility_timeout_seconds=0.0, consumer_name="worker-2"),
        client=cast("Any", shared_client),
    )
    env = _make_envelope(task_id="resp-fence-1", lane="io", max_retries=3)
    await w1.enqueue(env)
    claimed1 = (await w1.dequeue(["io"], batch_size=1))[0]
    claimed2 = (await w2.dequeue(["io"], batch_size=1))[0]
    assert claimed1.receipt_handle == claimed2.receipt_handle

    assert await w1.cancel_claimed(claimed1, error="stale-cancel") is False
    assert await w2.aget_result("resp-fence-1") is None
    stream_entries = await shared_client.xrange(f"{w1._prefix}:lane:io")
    assert len(stream_entries) == 1

    assert await w2.cancel_claimed(claimed2, error="owner-cancel") is True
    cancelled_res = await w2.aget_result("resp-fence-1")
    assert cancelled_res is not None
    assert cancelled_res.status == "cancelled"
    assert cancelled_res.error == "owner-cancel"
    assert await shared_client.xrange(f"{w1._prefix}:lane:io") == []

    fake_store_driver = InMemoryAsyncRESPQueueStoreDriver()
    store = AsyncRESPQueueStore(cast("Any", fake_store_driver), key_prefix="test:bound-resp")
    cfg = cast("Any", QueueConfig(visibility_timeout_seconds=30.0, consumer_name="worker-store"))
    bound_cfg = cast(
        "Any", type("_BoundCfg", (), {"__getattr__": lambda _s, name: getattr(cfg, name), "store": store})()
    )
    bound_backend = RedisQueueBackend(bound_cfg, client=cast("Any", FakeRedisStreamClient()))
    await store.enqueue(QueueEntry(job_id="bound-1", queue="io", task_name="t", payload=b"{}"))
    store_claimed = (await store.claim(["io"], limit=1, worker_id="other-worker", lease_seconds=30.0))[0]
    bound_env = TaskEnvelope(
        task_id=store_claimed.job_id,
        task_name="t",
        lane="io",
        attempt=store_claimed.attempt,
    )
    assert await bound_backend.cancel_claimed(bound_env, error="stale") is False

    await store.assign_worker("bound-1", worker_id=bound_backend.claim_id, attempt=1)
    assert await bound_backend.cancel_claimed(bound_env, error="owner") is True
    raw_job = decode_json(fake_store_driver._sync.hashes[store._jobs_key]["bound-1"].encode("utf-8"))
    assert raw_job["status"] == "cancelled"
    assert raw_job["error"] == "owner"
