"""Unit tests for SharedQueueBackend, MemoryQueueBackend, platform defaults, and sync enqueue bridging."""

import asyncio
import multiprocessing
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Literal, cast
from unittest.mock import Mock, call

import msgspec
import pytest

import vertebra.framework.queues.backends.core as queue_core_mod
from tests._support.broker import (
    create_backend_by_url,
)
from vertebra._vertebra import SharedQueue
from vertebra.db.driver.capabilities import QueueHeartbeatResult
from vertebra.framework.queues import (
    DeadLetterEntry,
    MemoryQueueBackend,
    QueueBackendSettings,
    QueueConfig,
    QueueService,
    SharedQueueBackend,
    TaskEnvelope,
    TaskRecord,
    TaskResultRecord,
    task,
)
from vertebra.framework.queues.backends.shm import (
    cas_delete_fenced_record,
    cas_record_update,
    drain_ring_wakeups,
    emit_ring_wakeup,
)
from vertebra.framework.queues.service.enqueue import build_backend, enqueue_sync_with_options
from vertebra.typing import (
    UnsupportedBackendError,
)
from vertebra.utils.serializers import encode_json_bytes


def test_shm_wakeup_overflow_and_drain() -> None:
    ring = Mock(spec=SharedQueue)
    ring.push.side_effect = [1, OverflowError]
    emit_ring_wakeup(ring)
    ring.wake.assert_not_called()
    emit_ring_wakeup(ring)
    assert ring.push.call_args_list == [call(b"\x01"), call(b"\x01")]
    ring.wake.assert_called_once_with(False)
    ring.pop.side_effect = [b"\x01", b"", None]
    drain_ring_wakeups(ring)
    assert ring.pop.call_count == 3


def test_shm_update_retries_against_latest_record_and_stops_at_limit() -> None:
    ring = Mock(spec=SharedQueue)

    def increment(record: bytearray) -> bool:
        record[0] += 1
        return True

    ring.get_record.side_effect = [b"a", b"d", b"f"]
    ring.cas_record.side_effect = [False, True, False]
    updated = cas_record_update(ring, "k", decode=bytearray, encode=bytes, mutate=increment)
    assert updated == bytearray(b"e")
    assert ring.cas_record.call_args_list == [call("k", b"a", b"b"), call("k", b"d", b"e")]
    assert cas_record_update(ring, "k", decode=bytearray, encode=bytes, mutate=increment, max_attempts=1) is None
    assert ring.get_record.call_count == 3


@pytest.mark.parametrize("raw", [None, b"other"])
def test_shm_missing_or_rejected_record_never_writes(raw: bytes | None) -> None:
    ring = Mock(spec=SharedQueue)
    ring.get_record.return_value = raw
    assert cas_record_update(ring, "k", decode=bytearray, encode=bytes, mutate=lambda _: False) is None
    assert not cas_delete_fenced_record(ring, "k", matches=lambda value: value == b"owner")
    ring.cas_record.assert_not_called()


@pytest.mark.parametrize("deleted", [False, True])
def test_shm_delete_compares_the_original_record_once(*, deleted: bool) -> None:
    ring = Mock(spec=SharedQueue)
    ring.get_record.return_value = b"owner"
    ring.cas_record.return_value = deleted
    assert cas_delete_fenced_record(ring, "k", matches=lambda value: value == b"owner") is deleted
    ring.cas_record.assert_called_once_with("k", b"owner", None)


@pytest.mark.parametrize(
    ("platform_name", "expected_kind"),
    [
        ("linux", "shm"),
        ("darwin", "shm"),
        ("win32", "shm"),
    ],
)
def test_queue_backend_settings_default_kind_by_platform(
    monkeypatch: pytest.MonkeyPatch,
    platform_name: str,
    expected_kind: str,
) -> None:
    """QueueBackendSettings defaults to shm across Linux, macOS, and Windows."""
    monkeypatch.setattr(sys, "platform", platform_name)
    settings = QueueBackendSettings()
    assert settings.kind == expected_kind
    service = QueueService()
    try:
        assert isinstance(service.backend, SharedQueueBackend)
    finally:
        if isinstance(service.backend, SharedQueueBackend):
            service.backend.ring.close()
            service.backend.unlink()


async def test_memory_queue_backend_release_keeps_attempt_and_stale_settlement_skips_dlq() -> None:
    """Verify MemoryQueueBackend releases without burning an attempt and ignores settlement of a lost claim."""
    backend = MemoryQueueBackend(QueueConfig(consumer_name="w-1"))
    await backend.enqueue(TaskEnvelope(task_id="m-1", task_name="work", lane="io", max_retries=1))
    claimed = await backend.dequeue(["io"], batch_size=1)
    assert len(claimed) == 1

    assert await backend.release(claimed[0]) is True
    assert await backend.nack(claimed[0], error="stale", send_to_dlq=True) is None
    assert await backend.list_dlq() == []

    reclaimed = await backend.dequeue(["io"], batch_size=1)
    assert [envelope.attempt for envelope in reclaimed] == [1]
    assert await backend.ack(reclaimed[0]) is True
    assert await backend.ack(reclaimed[0]) is False
    assert await backend.nack(reclaimed[0], error="late", send_to_dlq=True) is None
    assert await backend.list_dlq() == []


async def test_shm_queue_backend_release_keeps_attempt_and_stale_settlement_skips_dlq() -> None:
    """Verify SharedQueueBackend releases without burning an attempt and ignores settlement of a lost claim."""
    backend = SharedQueueBackend(
        QueueConfig(backend_url=f"shm://vtb-test-q-{uuid.uuid4().hex[:8]}", consumer_name="w-1")
    )
    try:
        await backend.enqueue(TaskEnvelope(task_id="shm-1", task_name="work", lane="io", max_retries=1))
        claimed = await backend.dequeue(["io"], batch_size=1)
        assert len(claimed) == 1

        assert await backend.release(claimed[0]) is True
        reclaimed = await backend.dequeue(["io"], batch_size=1)
        assert [envelope.attempt for envelope in reclaimed] == [1]
        assert await backend.ack(reclaimed[0]) is True
        assert await backend.ack(reclaimed[0]) is False
        assert await backend.nack(reclaimed[0], error="stale", send_to_dlq=True) is None
        assert await backend.list_dlq() == []
        await backend.on_drain()
    finally:
        await backend.close()


@pytest.mark.parametrize(
    "backend_url",
    [
        "memory://",
        "postgres://fake",
        "oracle://fake",
        "redis://127.0.0.1:6379/0",
        "valkey://127.0.0.1:6379/0",
    ],
)
@pytest.mark.parametrize(
    "metadata",
    [
        None,
        {"tenant": "acme", "trace": {"id": 42}, "tags": ["billing", "urgent"]},
    ],
    ids=["omitted", "populated"],
)
async def test_queue_backends_roundtrip_job_metadata(
    backend_url: str,
    metadata: dict[str, Any] | None,
) -> None:
    """Job metadata survives enqueue, get_task, list_tasks, dequeue, DLQ, and replay across backends."""
    backend = create_backend_by_url(backend_url, QueueConfig(backend_url=backend_url))
    expected_metadata = dict(metadata) if metadata is not None else {}
    envelope_kwargs: dict[str, Any] = {
        "task_id": f"meta-job-{uuid.uuid4().hex[:8]}",
        "task_name": "billing.reconcile",
        "lane": "io",
        "args": ("acct-1",),
        "max_retries": 2,
    }
    if metadata is not None:
        envelope_kwargs["metadata"] = metadata
    envelope = TaskEnvelope(**envelope_kwargs)

    try:
        enqueued = await backend.enqueue(envelope)
        assert enqueued.metadata == expected_metadata

        before_claim = await backend.get_task(envelope.task_id)
        assert isinstance(before_claim, TaskRecord)
        assert before_claim.metadata == expected_metadata
        assert before_claim.envelope is not None
        assert before_claim.envelope.metadata == expected_metadata

        listed_items, listed_total = await backend.list_tasks(task_name="billing.reconcile")
        assert listed_total == 1
        assert listed_items[0].metadata == expected_metadata
        assert listed_items[0].envelope is not None
        assert listed_items[0].envelope.metadata == expected_metadata

        claimed = await backend.dequeue(["io"], batch_size=1)
        assert len(claimed) == 1
        assert claimed[0].metadata == expected_metadata

        during_claim = await backend.get_task(envelope.task_id)
        assert isinstance(during_claim, TaskRecord)
        assert during_claim.metadata == expected_metadata

        dlq_entry = await backend.nack(claimed[0], error="downstream failure", send_to_dlq=True)
        assert dlq_entry is not None
        assert dlq_entry.envelope.metadata == expected_metadata

        dlq_record = await backend.get_task(envelope.task_id)
        assert isinstance(dlq_record, TaskRecord)
        assert dlq_record.metadata == expected_metadata

        dlq_items, dlq_total = await backend.list_tasks(status="dead_letter")
        assert dlq_total == 1
        assert dlq_items[0].status == "dead_letter"
        assert dlq_items[0].metadata == expected_metadata

        replayed = await backend.replay_dlq(dlq_entry.dlq_id)
        assert replayed is not None
        assert replayed.metadata == expected_metadata

        reclaimed = await backend.dequeue(["io"], batch_size=1)
        assert len(reclaimed) == 1
        assert reclaimed[0].metadata == expected_metadata
        assert await backend.ack(reclaimed[0])
    finally:
        await backend.close()


async def test_memory_queue_backend_preserves_metadata_across_release_and_retry() -> None:
    """MemoryQueueBackend isolates TaskRecord.metadata copies and preserves metadata on release and retry."""
    backend = MemoryQueueBackend(QueueConfig(consumer_name="mem-meta-worker"))
    source_metadata: dict[str, Any] = {"tenant": "beta", "attempt_tag": "initial"}
    envelope = TaskEnvelope(
        task_id="mem-meta-1",
        task_name="jobs.sync",
        lane="io",
        max_retries=3,
        metadata=source_metadata,
    )
    backend.enqueue_sync(envelope)
    source_metadata["mutated"] = True

    initial_record = await backend.get_task("mem-meta-1")
    assert initial_record is not None
    assert initial_record.metadata == {"tenant": "beta", "attempt_tag": "initial"}

    claimed = await backend.dequeue(["io"], batch_size=1)
    assert len(claimed) == 1
    assert await backend.release(claimed[0])

    released_record = await backend.get_task("mem-meta-1")
    assert released_record is not None
    assert released_record.status == "ready"
    assert released_record.metadata == {"tenant": "beta", "attempt_tag": "initial"}

    reclaimed = await backend.dequeue(["io"], batch_size=1)
    assert len(reclaimed) == 1
    assert await backend.nack(reclaimed[0], error="transient") is None

    retry_record = await backend.get_task("mem-meta-1")
    assert retry_record is not None
    assert retry_record.status == "ready"
    assert retry_record.attempt == 2
    assert retry_record.metadata == {"tenant": "beta", "attempt_tag": "initial"}

    final_claim = await backend.dequeue(["io"], batch_size=1)
    assert len(final_claim) == 1
    assert final_claim[0].metadata == {"tenant": "beta", "attempt_tag": "initial"}
    assert await backend.ack(final_claim[0])


@pytest.mark.parametrize(
    "metadata",
    [
        None,
        {},
        {"tenant": "acme", "trace": {"id": 42, "nested": ["a", "b"]}},
    ],
    ids=["omitted", "empty", "nested"],
)
async def test_shm_queue_backend_roundtrip_job_metadata(metadata: dict[str, Any] | None) -> None:
    """SharedQueueBackend persists and restores TaskEnvelope/TaskRecord metadata across lifecycle operations."""
    ring_name = f"vtb-test-shm-meta-{uuid.uuid4().hex[:8]}"
    backend = SharedQueueBackend(QueueConfig(backend_url=f"shm://{ring_name}", consumer_name="shm-meta-worker"))
    expected_metadata = dict(metadata) if metadata is not None else {}
    envelope_kwargs: dict[str, Any] = {
        "task_id": f"shm-meta-{uuid.uuid4().hex[:8]}",
        "task_name": "billing.reconcile",
        "lane": "io",
        "max_retries": 2,
    }
    if metadata is not None:
        envelope_kwargs["metadata"] = metadata
    envelope = TaskEnvelope(**envelope_kwargs)

    try:
        enqueued = await backend.enqueue(envelope)
        assert enqueued.metadata == expected_metadata

        before_claim = await backend.get_task(envelope.task_id)
        assert before_claim is not None
        assert before_claim.metadata == expected_metadata
        assert before_claim.envelope is not None
        assert before_claim.envelope.metadata == expected_metadata

        listed_items, listed_total = await backend.list_tasks(task_name="billing.reconcile")
        assert listed_total == 1
        assert listed_items[0].metadata == expected_metadata
        assert listed_items[0].envelope is not None
        assert listed_items[0].envelope.metadata == expected_metadata

        claimed = await backend.dequeue(["io"], batch_size=1)
        assert len(claimed) == 1
        assert claimed[0].metadata == expected_metadata

        assert await backend.release(claimed[0]) is True
        released_rec = await backend.get_task(envelope.task_id)
        assert released_rec is not None
        assert released_rec.metadata == expected_metadata

        reclaimed = await backend.dequeue(["io"], batch_size=1)
        assert len(reclaimed) == 1
        assert reclaimed[0].metadata == expected_metadata

        assert await backend.nack(reclaimed[0], error="transient") is None
        retried = await backend.dequeue(["io"], batch_size=1)
        assert len(retried) == 1
        assert retried[0].metadata == expected_metadata

        dlq_entry = await backend.nack(retried[0], error="fatal", send_to_dlq=True)
        assert dlq_entry is not None
        assert dlq_entry.envelope.metadata == expected_metadata

        dlq_record = await backend.get_task(envelope.task_id)
        assert dlq_record is not None
        assert dlq_record.metadata == expected_metadata

        replayed = await backend.replay_dlq(dlq_entry.dlq_id)
        assert replayed is not None
        assert replayed.metadata == expected_metadata

        final_claim = await backend.dequeue(["io"], batch_size=1)
        assert len(final_claim) == 1
        assert final_claim[0].metadata == expected_metadata
        assert await backend.ack(final_claim[0]) is True
    finally:
        await backend.close()
        SharedQueue.unlink(ring_name)


async def test_shared_queue_backend_enqueue_sync_roundtrip() -> None:
    """SharedQueueBackend.enqueue_sync inserts tasks into SHM and deduplicates by idempotency key."""
    ring_name = f"vtb-test-shm-sync-{uuid.uuid4().hex[:8]}"
    backend = SharedQueueBackend(QueueConfig(backend_url=f"shm://{ring_name}", consumer_name="shm-sync-worker"))
    first = TaskEnvelope(
        task_id=f"shm-sync-1-{uuid.uuid4().hex[:6]}",
        task_name="billing.sync",
        lane="io",
        idempotency_key="idem-sync-1",
    )
    duplicate = TaskEnvelope(
        task_id=f"shm-sync-2-{uuid.uuid4().hex[:6]}",
        task_name="billing.sync",
        lane="io",
        idempotency_key="idem-sync-1",
    )

    try:
        assert backend.enqueue_sync(first) == first
        assert backend.enqueue_sync(duplicate) == first
        claimed = await backend.dequeue(["io"], batch_size=2)
        assert [item.task_id for item in claimed] == [first.task_id]
        assert await backend.ack(claimed[0]) is True
    finally:
        await backend.close()
        SharedQueue.unlink(ring_name)


class _AsyncOnlyQueueBackend:
    """Minimal async-only QueueBackend exposing no enqueue_sync or sync_store."""

    def __init__(self, *, fail_with: Exception | None = None) -> None:
        self.items: list[TaskEnvelope] = []
        self.fail_with = fail_with
        self.reserved: dict[str, str] = {}
        self.rollbacks: list[tuple[str, str | None]] = []

    def reserve_identity_sync(self, key: str, owner_id: str, *, ttl_seconds: float | None = None) -> bool:
        del ttl_seconds
        if key in self.reserved:
            return False
        self.reserved[key] = owner_id
        return True

    def reset_identity_sync(self, key: str, *, expected_task_id: str | None = None) -> bool:
        self.rollbacks.append((key, expected_task_id))
        if expected_task_id is None or self.reserved.get(key) == expected_task_id:
            self.reserved.pop(key, None)
            return True
        return False

    async def enqueue(self, envelope: TaskEnvelope) -> TaskEnvelope:
        await asyncio.sleep(0)
        if self.fail_with is not None:
            raise self.fail_with
        updated = msgspec.structs.replace(envelope, metadata={**envelope.metadata, "bridged": True})
        self.items.append(updated)
        return updated

    async def dequeue(
        self,
        lanes: Any,
        *,
        batch_size: int = 1,
        timeout_seconds: float = 0.0,
    ) -> list[TaskEnvelope]:
        del timeout_seconds
        claimed = [env for env in self.items if env.lane in lanes][:batch_size]
        claimed_ids = {env.task_id for env in claimed}
        self.items = [env for env in self.items if env.task_id not in claimed_ids]
        return claimed

    async def ack(self, envelope: TaskEnvelope) -> bool:
        del envelope
        return True

    async def nack(
        self,
        envelope: TaskEnvelope,
        *,
        error: Exception | str,
        delay_seconds: float | None = None,
        send_to_dlq: bool = False,
    ) -> DeadLetterEntry | None:
        del envelope, error, delay_seconds, send_to_dlq
        return None

    async def promote_scheduled(self, *, now: float | None = None, batch_size: int = 100) -> int:
        del now, batch_size
        return 0

    async def list_dlq(self, *, limit: int = 100) -> list[DeadLetterEntry]:
        del limit
        return []

    async def replay_dlq(self, dlq_id: str) -> TaskEnvelope | None:
        del dlq_id
        return None

    async def acquire_lease(
        self,
        lease_key: str,
        owner_id: str,
        ttl_seconds: float,
        *,
        slot: str | None = None,
    ) -> bool:
        del lease_key, owner_id, ttl_seconds, slot
        return True

    async def release_lease(self, lease_key: str, owner_id: str) -> bool:
        del lease_key, owner_id
        return True

    async def close(self) -> None:
        return None


@pytest.mark.parametrize("inside_loop", [False, True], ids=["outside-loop", "inside-running-loop"])
def test_enqueue_sync_with_options_bridges_async_only_backend(inside_loop: bool) -> None:
    """enqueue_sync_with_options runs async-only backend.enqueue with or without a running loop."""
    backend = _AsyncOnlyQueueBackend()
    service = QueueService(backend=cast("Any", backend))

    @task(name="async_only.work", lane="io")
    async def async_only_work(value: int) -> int:
        return value

    service.register(async_only_work)

    def _run_sync() -> TaskEnvelope:
        return enqueue_sync_with_options(service, "async_only.work", (7,), {}, options={})

    if inside_loop:

        async def _caller() -> TaskEnvelope:
            return _run_sync()

        enqueued = asyncio.run(_caller())
    else:
        enqueued = _run_sync()

    assert len(backend.items) == 1
    assert enqueued == backend.items[0]
    assert enqueued.metadata.get("bridged") is True


@pytest.mark.parametrize("inside_loop", [False, True], ids=["outside-loop", "inside-running-loop"])
def test_enqueue_sync_with_options_rolls_back_reservation_on_async_error(inside_loop: bool) -> None:
    """Async backend enqueue failures propagate cleanly and roll back sync identity reservations."""
    backend = _AsyncOnlyQueueBackend(fail_with=RuntimeError("async backend failure"))
    service = QueueService(backend=cast("Any", backend))

    @task(name="async_only.unique", lane="io", unique_by="task")
    async def async_only_unique() -> None:
        return None

    service.register(async_only_unique)

    def _run_sync() -> TaskEnvelope:
        return enqueue_sync_with_options(
            service,
            "async_only.unique",
            (),
            {},
            options={"key": "order-99"},
        )

    with pytest.raises(RuntimeError, match="async backend failure"):
        if inside_loop:

            async def _caller() -> TaskEnvelope:
                return _run_sync()

            asyncio.run(_caller())
        else:
            _run_sync()

    assert backend.reserved == {}
    assert len(backend.rollbacks) == 1
    assert backend.rollbacks[0][0].startswith("vtb:u:v1:task:")


def test_enqueue_sync_with_options_uses_sync_store_and_rejects_unbridgeable_backend() -> None:
    """_enqueue_via_store prefers _sync_store.enqueue and raises UnsupportedBackendError when no enqueue exists."""
    recorded: list[Any] = []

    class _SyncStoreOnly:
        def enqueue(self, entry: Any) -> str:
            recorded.append(entry)
            return str(entry.job_id)

    class _PrivateSyncStoreBackend:
        def __init__(self) -> None:
            self._sync_store = _SyncStoreOnly()

    service_sync_store = QueueService(backend=cast("Any", _PrivateSyncStoreBackend()))

    @task(name="sync_store.work", lane="io")
    async def sync_store_work() -> None:
        return None

    service_sync_store.register(sync_store_work)
    enqueued = enqueue_sync_with_options(service_sync_store, "sync_store.work", (), {}, options={})
    assert len(recorded) == 1
    assert recorded[0].job_id == enqueued.task_id

    class _NoEnqueueBackend:
        pass

    service_missing = QueueService(backend=cast("Any", _NoEnqueueBackend()))
    service_missing.register(sync_store_work)
    with pytest.raises(UnsupportedBackendError, match="does not support synchronous enqueue"):
        enqueue_sync_with_options(service_missing, "sync_store.work", (), {}, options={})


@pytest.mark.parametrize(
    "kind",
    [
        "mysql",
        "mariadb",
        "mssql",
        "sqlserver",
        "duckdb",
        "mongodb",
        "mongodb+srv",
    ],
)
def test_queue_backend_settings_accepts_extended_kinds_and_shm_options(
    kind: Literal[
        "mysql",
        "mariadb",
        "mssql",
        "sqlserver",
        "duckdb",
        "mongodb",
        "mongodb+srv",
    ],
) -> None:
    """QueueBackendSettings validates newly registered backend kinds and optional SHM fields."""
    settings = msgspec.convert({"kind": kind}, type=QueueBackendSettings)
    assert settings.kind == kind
    assert settings.backend_url == f"{kind}://"
    assert settings.capacity is None
    assert settings.slot_bytes is None
    assert settings.spill_dir is None

    shm_settings = QueueBackendSettings(
        kind="shm",
        capacity=128,
        slot_bytes=512,
        spill_dir="/tmp/vtb-queue-spill",
    )
    assert shm_settings.capacity == 128
    assert shm_settings.slot_bytes == 512
    assert shm_settings.spill_dir == "/tmp/vtb-queue-spill"


@pytest.mark.parametrize("use_spill_dir", [False, True], ids=["shm-overflow", "file-spill"])
def test_shared_queue_custom_bounds_and_oversized_payload_spill(
    tmp_path: Path,
    use_spill_dir: bool,
) -> None:
    """SharedQueue round-trips payloads exceeding slot_bytes via SHM overflow or spill_dir."""
    ring_name = f"vtb-test-shm-spill-{uuid.uuid4().hex[:8]}"
    spill_dir = str(tmp_path / "spill") if use_spill_dir else None
    ring = SharedQueue(ring_name, capacity=8, slot_bytes=256, spill_dir=spill_dir)
    small_payload = b"inline-fast-path"
    large_payload = b"L" * 24_576
    updated_payload = b"U" * 32_768

    try:
        assert ring.capacity == 8
        assert ring.slot_bytes == 256
        assert ring.spill_dir == spill_dir

        assert ring.push(small_payload) == 1
        if spill_dir is not None:
            assert not Path(spill_dir).exists()
        assert ring.pop() == small_payload

        assert ring.push(large_payload) == 1
        if spill_dir is not None:
            assert len(list(Path(spill_dir).iterdir())) == 1
        assert ring.pop() == large_payload
        if spill_dir is not None:
            assert list(Path(spill_dir).iterdir()) == []

        assert ring.put_record("task:big", large_payload) is True
        assert ring.get_record("task:big") == large_payload
        assert ring.list_records("task:") == [("task:big", large_payload)]
        assert ring.cas_record("task:big", large_payload, updated_payload) is True
        assert ring.get_record("task:big") == updated_payload
        if spill_dir is not None:
            assert len(list(Path(spill_dir).iterdir())) == 1
        assert ring.cas_record("task:big", updated_payload, None) is True
        assert ring.get_record("task:big") is None
        if spill_dir is not None:
            assert list(Path(spill_dir).iterdir()) == []
    finally:
        ring.close()
        SharedQueue.unlink(ring_name)


@pytest.mark.parametrize(
    ("capacity", "slot_bytes", "spill_dir"),
    [
        (0, 64, None),
        (-1, 64, None),
        (4, 0, None),
        (4, -8, None),
        (4, 32, "/tmp/vtb-spill-invalid"),
    ],
    ids=["zero-cap", "neg-cap", "zero-slot", "neg-slot", "small-spill-slot"],
)
def test_shared_queue_invalid_bounds_raise_value_error(
    capacity: int,
    slot_bytes: int,
    spill_dir: str | None,
) -> None:
    """SharedQueue rejects non-positive capacity/slot_bytes and undersized spill slots."""
    with pytest.raises(ValueError):
        SharedQueue(
            f"vtb-test-shm-invalid-{uuid.uuid4().hex[:8]}",
            capacity=capacity,
            slot_bytes=slot_bytes,
            spill_dir=spill_dir,
        )


@pytest.mark.parametrize(
    "case", ["url-query", "url-spill-dir", "settings-fields", "settings-over-url", "kwargs-override"]
)
def test_shared_queue_backend_resolves_bounds_and_precedence(
    tmp_path: Path,
    case: str,
) -> None:
    """SharedQueueBackend resolves capacity, slot_bytes, and spill_dir by precedence."""
    ring_name = f"vtb-test-shm-cfg-{uuid.uuid4().hex[:8]}"
    spill_a = str(tmp_path / "spill-a")
    spill_b = str(tmp_path / "spill-b")
    backend: SharedQueueBackend | None = None

    try:
        if case == "url-query":
            built = build_backend(QueueConfig(backend_url=f"shm://{ring_name}?capacity=64&slot_bytes=512"))
            assert isinstance(built, SharedQueueBackend)
            backend = built
            expected_cap, expected_slot, expected_spill = 64, 512, None
        elif case == "url-spill-dir":
            built = build_backend(
                QueueConfig(backend_url=f"shm://{ring_name}?capacity=32&slot_bytes=256&spill_dir={spill_a}")
            )
            assert isinstance(built, SharedQueueBackend)
            backend = built
            expected_cap, expected_slot, expected_spill = 32, 256, spill_a
        elif case == "settings-fields":
            built = build_backend(
                QueueBackendSettings(
                    kind="shm",
                    dsn=f"shm://{ring_name}",
                    capacity=64,
                    slot_bytes=512,
                    spill_dir=spill_a,
                )
            )
            assert isinstance(built, SharedQueueBackend)
            backend = built
            expected_cap, expected_slot, expected_spill = 64, 512, spill_a
        elif case == "settings-over-url":
            built = build_backend(
                QueueBackendSettings(
                    kind="shm",
                    dsn=f"shm://{ring_name}?capacity=16&slot_bytes=256&spill_dir={spill_a}",
                    capacity=128,
                )
            )
            assert isinstance(built, SharedQueueBackend)
            backend = built
            expected_cap, expected_slot, expected_spill = 128, 256, spill_a
        else:
            backend = SharedQueueBackend(
                QueueBackendSettings(
                    kind="shm",
                    dsn=f"shm://{ring_name}?capacity=16&slot_bytes=256&spill_dir={spill_a}",
                    capacity=128,
                    slot_bytes=512,
                    spill_dir=spill_a,
                ),
                capacity=256,
                slot_bytes=1024,
                spill_dir=spill_b,
            )
            expected_cap, expected_slot, expected_spill = 256, 1024, spill_b

        assert backend.ring_name == ring_name
        assert backend.capacity == expected_cap
        assert backend.slot_bytes == expected_slot
        assert backend.spill_dir == expected_spill
        assert backend.ring.capacity == expected_cap
        assert backend.ring.slot_bytes == expected_slot
        assert backend.ring.spill_dir == expected_spill
    finally:
        if backend is not None and backend._ring is not None:
            backend._ring.close()
        SharedQueue.unlink(ring_name)


@pytest.mark.parametrize(
    ("query_or_mode", "kwargs"),
    [
        ("?capacity=abc", {}),
        ("?capacity=0", {}),
        ("?capacity=-4", {}),
        ("?slot_bytes=0", {}),
        ("?slot_bytes=bad", {}),
        ("?capacity", {}),
        ("?capacity=8&capacity=16", {}),
        ("?unknown=1", {}),
        ("?spill_dir=", {}),
        ("#frag", {}),
        ("settings-zero-cap", {}),
        ("settings-neg-slot", {}),
        ("kwarg-zero-cap", {"capacity": 0}),
        ("kwarg-neg-slot", {"slot_bytes": -1}),
        ("kwarg-undersized-spill", {"slot_bytes": 32, "spill_dir": "/tmp/vtb-spill-bad"}),
    ],
)
def test_shared_queue_backend_rejects_invalid_bounds_and_queries(
    query_or_mode: str,
    kwargs: dict[str, Any],
) -> None:
    """SharedQueueBackend raises ValueError for invalid shm:// query strings or non-positive bounds."""
    ring_name = f"vtb-test-shm-bad-{uuid.uuid4().hex[:8]}"
    try:
        with pytest.raises(ValueError):
            if query_or_mode == "settings-zero-cap":
                SharedQueueBackend(QueueBackendSettings(kind="shm", dsn=f"shm://{ring_name}", capacity=0))
            elif query_or_mode == "settings-neg-slot":
                SharedQueueBackend(QueueBackendSettings(kind="shm", dsn=f"shm://{ring_name}", slot_bytes=-8))
            elif query_or_mode.startswith("kwarg-"):
                SharedQueueBackend(QueueConfig(backend_url=f"shm://{ring_name}"), **kwargs)
            else:
                SharedQueueBackend(QueueConfig(backend_url=f"shm://{ring_name}{query_or_mode}"))
    finally:
        SharedQueue.unlink(ring_name)


@pytest.mark.parametrize("mode", ["url-shm-overflow", "settings-file-spill"])
async def test_shared_queue_backend_roundtrips_oversized_payload_with_spill(
    tmp_path: Path,
    mode: str,
) -> None:
    """SharedQueueBackend round-trips payloads exceeding 8192 bytes across enqueue, dequeue, ack, and get_task."""
    ring_name = f"vtb-test-shm-big-{uuid.uuid4().hex[:8]}"
    spill_dir = str(tmp_path / "spill") if mode == "settings-file-spill" else None
    config: QueueConfig | QueueBackendSettings
    if mode == "url-shm-overflow":
        config = QueueConfig(
            backend_url=f"shm://{ring_name}?capacity=16&slot_bytes=256",
            consumer_name="shm-big-worker",
        )
    else:
        config = QueueBackendSettings(
            kind="shm",
            dsn=f"shm://{ring_name}",
            consumer_name="shm-big-worker",
            capacity=16,
            slot_bytes=256,
            spill_dir=spill_dir,
        )

    built = build_backend(config)
    assert isinstance(built, SharedQueueBackend)
    large_blob = "X" * 32_768
    large_result = "R" * 16_384

    try:
        assert built.capacity == 16
        assert built.slot_bytes == 256
        assert built.spill_dir == spill_dir

        envelope = TaskEnvelope(
            task_id="shm-oversized-1",
            task_name="jobs.process_blob",
            lane="io",
            kwargs={"blob": large_blob},
            metadata={"payload_bytes": len(large_blob)},
        )
        await built.enqueue(envelope)

        queued_rec = await built.get_task("shm-oversized-1")
        assert queued_rec is not None
        assert queued_rec.envelope is not None
        assert queued_rec.envelope.kwargs["blob"] == large_blob
        assert queued_rec.metadata["payload_bytes"] == 32_768

        claimed = await built.dequeue(["io"], batch_size=1)
        assert len(claimed) == 1
        assert claimed[0].task_id == "shm-oversized-1"
        assert claimed[0].kwargs["blob"] == large_blob
        assert claimed[0].receipt_handle is not None

        built.store_result(
            TaskResultRecord(
                task_id="shm-oversized-1",
                status="completed",
                result=large_result,
                completed_at=time.time(),
            )
        )
        assert await built.ack(claimed[0]) is True

        completed_rec = await built.get_task("shm-oversized-1")
        assert completed_rec is not None
        assert completed_rec.status == "completed"
        assert completed_rec.result == large_result

        await built.close()
        reopened = built.ring
        assert reopened.capacity == 16
        assert reopened.slot_bytes == 256
        assert reopened.spill_dir == spill_dir
    finally:
        await built.close()
        built.unlink()


def _spawn_shared_queue_backend_consumer(
    ring_name: str,
    lane: Literal["cpu", "io", "agent"],
    out_queue: Any,
) -> None:
    async def _run() -> tuple[str, str, dict[str, Any], bool]:
        backend = SharedQueueBackend(QueueConfig(backend_url=f"shm://{ring_name}", consumer_name="spawned-worker"))
        try:
            claimed = await backend.dequeue([lane], batch_size=1)
            assert len(claimed) == 1
            item = claimed[0]
            backend.store_result(
                TaskResultRecord(
                    task_id=item.task_id,
                    status="completed",
                    result={"sum": item.kwargs["a"] + item.kwargs["b"]},
                    completed_at=time.time(),
                )
            )
            acked = await backend.ack(item)
            return item.task_id, item.task_name, dict(item.kwargs), acked
        finally:
            await backend.close()

    out_queue.put(asyncio.run(_run()))


async def test_shared_queue_backend_cross_process_spawn_roundtrip() -> None:
    """Verify SharedQueueBackend enqueue, dequeue, and ack round-trip across spawned processes."""
    ring_name = f"vtb-test-shm-spawn-{uuid.uuid4().hex[:8]}"
    ctx = multiprocessing.get_context("spawn")
    out_queue: Any = ctx.Queue()
    producer = SharedQueueBackend(QueueConfig(backend_url=f"shm://{ring_name}", consumer_name="producer"))
    task_id = f"shm-spawn-{uuid.uuid4().hex[:8]}"
    envelope = TaskEnvelope(
        task_id=task_id,
        task_name="jobs.add",
        lane="io",
        kwargs={"a": 19, "b": 23},
    )
    worker = None
    try:
        await producer.enqueue(envelope)
        worker = ctx.Process(target=_spawn_shared_queue_backend_consumer, args=(ring_name, "io", out_queue))
        worker.start()
        worker.join(timeout=15)
        assert worker.exitcode == 0

        claimed_id, claimed_name, claimed_kwargs, acked = out_queue.get(timeout=5)
        assert claimed_id == task_id
        assert claimed_name == "jobs.add"
        assert claimed_kwargs == {"a": 19, "b": 23}
        assert acked is True

        completed = await producer.get_task(task_id)
        assert completed is not None
        assert completed.status == "completed"
        assert completed.result == {"sum": 42}
    finally:
        if worker is not None and worker.is_alive():
            worker.terminate()
            worker.join(timeout=5)
        await producer.close()
        SharedQueue.unlink(ring_name)


async def test_shared_queue_backend_single_pass_dequeue_promotes_and_reclaims() -> None:
    """SharedQueueBackend.dequeue scans task: once, reclaims expired first, and promotes due scheduled inline."""
    ring_name = f"vtb-test-shm-1pass-{uuid.uuid4().hex[:8]}"
    backend = SharedQueueBackend(
        QueueConfig(backend_url=f"shm://{ring_name}", consumer_name="w-1pass", visibility_timeout_seconds=30.0)
    )
    try:
        now = time.time()
        ring = backend.ring
        for idx in range(50):
            await backend.enqueue(TaskEnvelope(task_id=f"ready-{idx}", task_name="jobs.ready", lane="io", priority=0))
        for idx in range(5):
            sched_env = TaskEnvelope(
                task_id=f"sched-{idx}",
                task_name="jobs.sched",
                lane="io",
                priority=10,
                scheduled_at=now - 5.0,
            )
            payload = backend._envelope_to_dict(sched_env, status="scheduled", seq=idx + 1)
            ring.put_record(f"task:{sched_env.task_id}", encode_json_bytes(payload))
        for idx in range(2):
            exp_env = TaskEnvelope(
                task_id=f"exp-{idx}",
                task_name="jobs.exp",
                lane="io",
                attempt=1,
                receipt_handle=f"old-handle-{idx}",
            )
            payload = backend._envelope_to_dict(
                exp_env,
                status="in_flight",
                seq=idx + 1,
                locked_until=now - 10.0,
            )
            ring.put_record(f"task:{exp_env.task_id}", encode_json_bytes(payload))

        list_calls: list[str] = []

        class _SpyRing:
            def __init__(self, inner: SharedQueue) -> None:
                self._inner = inner

            def list_records(self, prefix: str = "") -> list[tuple[str, bytes]]:
                list_calls.append(prefix)
                return self._inner.list_records(prefix)

            def __getattr__(self, name: str) -> Any:
                return getattr(self._inner, name)

        backend._ring = cast("Any", _SpyRing(ring))
        claimed = await backend.dequeue(["io"], batch_size=10)
        assert list_calls == ["task:"]
        assert len(claimed) == 10
        assert [env.task_id for env in claimed[:2]] == ["exp-0", "exp-1"]
        assert [env.attempt for env in claimed[:2]] == [2, 2]
        assert {env.task_id for env in claimed[2:7]} == {f"sched-{idx}" for idx in range(5)}
        assert all(env.task_id.startswith("ready-") for env in claimed[7:])
    finally:
        backend._ring = None
        SharedQueue.unlink(ring_name)


async def test_shared_queue_backend_get_task_hits_result_without_dlq_scan_and_preserves_dlq_metadata() -> None:
    """SharedQueueBackend.get_task skips dlq: scans on completed results while preserving full DLQ records."""
    ring_name = f"vtb-test-shm-get-{uuid.uuid4().hex[:8]}"
    backend = SharedQueueBackend(QueueConfig(backend_url=f"shm://{ring_name}", consumer_name="w-get"))
    try:
        ring = backend.ring
        for idx in range(100):
            dlq_env = TaskEnvelope(task_id=f"other-dlq-{idx}", task_name="jobs.other", lane="io")
            dlq_payload = {
                "dlq_id": f"dlq-{idx}",
                "envelope": backend._envelope_to_dict(dlq_env, status="dlq", seq=0),
                "error_type": "RuntimeError",
                "error_message": f"err-{idx}",
                "failed_at": time.time(),
            }
            ring.put_record(f"dlq:dlq-{idx}", encode_json_bytes(dlq_payload))

        backend.store_result(
            TaskResultRecord(
                task_id="done-1",
                status="completed",
                result={"ok": True},
                completed_at=1234.5,
            )
        )
        dead_env = TaskEnvelope(
            task_id="dead-1",
            task_name="jobs.dead",
            lane="cpu",
            metadata={"tenant": "acme"},
        )
        ring.put_record(
            "dlq:dlq-target",
            encode_json_bytes(
                {
                    "dlq_id": "dlq-target",
                    "envelope": backend._envelope_to_dict(dead_env, status="dlq", seq=0),
                    "error_type": "ValueError",
                    "error_message": "bad input",
                    "failed_at": 2345.0,
                }
            ),
        )
        backend.store_result(
            TaskResultRecord(
                task_id="dead-1",
                status="dead_letter",
                error="ValueError: bad input",
                completed_at=2345.0,
            )
        )

        list_calls: list[str] = []

        class _SpyRing:
            def __init__(self, inner: SharedQueue) -> None:
                self._inner = inner

            def list_records(self, prefix: str = "") -> list[tuple[str, bytes]]:
                list_calls.append(prefix)
                return self._inner.list_records(prefix)

            def __getattr__(self, name: str) -> Any:
                return getattr(self._inner, name)

        backend._ring = cast("Any", _SpyRing(ring))
        completed_rec = await backend.get_task("done-1")
        assert completed_rec is not None
        assert completed_rec.status == "completed"
        assert completed_rec.result == {"ok": True}
        assert list_calls == []

        dlq_rec = await backend.get_task("dead-1")
        assert dlq_rec is not None
        assert dlq_rec.status == "dead_letter"
        assert dlq_rec.task_name == "jobs.dead"
        assert dlq_rec.lane == "cpu"
        assert dlq_rec.metadata == {"tenant": "acme"}
        assert dlq_rec.envelope is not None
        assert list_calls == ["dlq:"]
    finally:
        backend._ring = None
        SharedQueue.unlink(ring_name)


def test_memory_queue_backend_concurrent_thread_safety() -> None:
    """MemoryQueueBackend handles concurrent 8-thread enqueue, dequeue, heartbeat, ack, and get_task safely."""
    backend = MemoryQueueBackend(QueueConfig(consumer_name="w-mt", visibility_timeout_seconds=30.0))
    threads = 8
    per_thread = 25
    total_tasks = threads * per_thread
    barrier = threading.Barrier(threads)
    acked_ids: list[str] = []
    acked_lock = threading.Lock()

    def _worker(worker_idx: int) -> None:
        loop = asyncio.new_event_loop()
        try:
            barrier.wait(timeout=5.0)
            for item_idx in range(per_thread):
                tid = f"mt-{worker_idx}-{item_idx}"
                backend.enqueue_sync(TaskEnvelope(task_id=tid, task_name="jobs.mt", lane="io"))
                claimed = loop.run_until_complete(backend.dequeue(["io"], batch_size=2))
                for env in claimed:
                    hb = loop.run_until_complete(backend.heartbeat(env))
                    assert env.task_id in hb.touched_job_ids
                    rec = loop.run_until_complete(backend.get_task(env.task_id))
                    assert rec is not None
                    assert loop.run_until_complete(backend.ack(env)) is True
                    with acked_lock:
                        acked_ids.append(env.task_id)
        finally:
            loop.close()

    with ThreadPoolExecutor(max_workers=threads) as pool:
        futures = [pool.submit(_worker, idx) for idx in range(threads)]
        for fut in futures:
            fut.result()

    drain_loop = asyncio.new_event_loop()
    try:
        while True:
            remaining = drain_loop.run_until_complete(backend.dequeue(["io"], batch_size=32))
            if not remaining:
                break
            for env in remaining:
                assert drain_loop.run_until_complete(backend.ack(env)) is True
                acked_ids.append(env.task_id)
        stats = drain_loop.run_until_complete(backend.get_statistics())
    finally:
        drain_loop.close()

    assert len(acked_ids) == total_tasks
    assert len(set(acked_ids)) == total_tasks
    assert stats["completed"] == total_tasks
    assert stats["total"] == total_tasks
    assert all(count >= 0 for count in stats.values())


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


async def test_memory_queue_backend_priority_expiry_heartbeat_cancel_dlq_and_purge() -> None:
    """MemoryQueueBackend exercises priority ordering, expiry, lease reclaim, cancel, DLQ replay, and purge."""
    backend = MemoryQueueBackend(QueueConfig(visibility_timeout_seconds=0.05))
    now = time.time()

    low = _make_envelope(task_id="t-low", priority=1, queue="q1", idempotency_key="idem-1")
    high = _make_envelope(task_id="t-high", priority=10, queue="q1")
    mid = _make_envelope(task_id="t-mid", priority=5, queue="q1")
    assert backend.enqueue_sync(low).task_id == "t-low"
    assert backend.enqueue_sync(_make_envelope(task_id="t-dup", idempotency_key="idem-1")).task_id == "t-low"
    await backend.enqueue(high)
    await backend.enqueue(mid)

    expired_ready = _make_envelope(task_id="t-exp-ready", priority=20, expires_at=now - 5.0, queue="q1")
    expired_sched = _make_envelope(task_id="t-exp-sched", scheduled_at=now + 100.0, expires_at=now - 5.0, queue="q1")
    due_expired_sched = _make_envelope(task_id="t-due-exp", scheduled_at=now - 1.0, expires_at=now - 0.5, queue="q1")
    future_sched = _make_envelope(task_id="t-future", scheduled_at=now + 60.0, queue="q2")
    await backend.enqueue(expired_ready)
    await backend.enqueue(expired_sched)
    backend._scheduled.append(due_expired_sched)
    await backend.enqueue(future_sched)

    claimed = await backend.dequeue(["io"], batch_size=3)
    assert [e.task_id for e in claimed] == ["t-high", "t-mid", "t-low"]
    exp_rec = await backend.get_task("t-exp-ready")
    assert exp_rec is not None and exp_rec.status == "expired"

    assert await backend.request_cancel("t-high") is True
    assert await backend.request_cancel("missing-id") is False
    hb_env = await backend.heartbeat(claimed[0], lease_seconds=5.0)
    assert hb_env.touched_job_ids == frozenset({"t-high"})
    assert hb_env.cancel_requested_job_ids == frozenset({"t-high"})
    hb_miss = await backend.heartbeat(_make_envelope(task_id="not-in-flight"))
    assert hb_miss.missed_job_ids == frozenset({"not-in-flight"})
    hb_seq = await backend.heartbeat(["t-high", "", "ghost"])
    assert hb_seq.touched_job_ids == frozenset({"t-high"})
    assert hb_seq.missed_job_ids == frozenset({"ghost"})

    assert await backend.release(_make_envelope(task_id="no-handle")) is False
    assert await backend.release(claimed[1], delay_seconds=30.0) is True
    assert await backend.release(claimed[2]) is True

    reclaimed_low = await backend.dequeue(["io"], batch_size=1)
    assert reclaimed_low[0].task_id == "t-low"
    dlq_entry = await backend.nack(reclaimed_low[0], error="fatal", send_to_dlq=True)
    assert dlq_entry is not None
    assert dlq_entry.error_type == "TaskExecutionError"
    assert len(await backend.list_dlq(limit=10)) == 1

    replayed = await backend.replay_dlq("t-low")
    assert replayed is not None and replayed.attempt == 1
    assert await backend.replay_dlq("missing-dlq") is None

    assert await backend.cancel_task("t-low") is True
    assert await backend.cancel_task("t-future") is True
    assert await backend.cancel_task("t-high", include_running=False) is False
    assert await backend.cancel_task("t-high", include_running=True) is True
    assert await backend.cancel_task("unknown") is False

    retried = await backend.retry_task("t-low")
    assert retried is not None and retried.attempt == 1
    assert await backend.retry_task("unknown") is None

    await backend.astore_result(TaskResultRecord(task_id="t-high", status="completed", result={"ok": True}))
    res = await backend.aget_result("t-high")
    assert res is not None and res.result == {"ok": True}

    tasks_filtered, total = await backend.list_tasks(
        status="ready", queue="q1", lane="io", task_name="demo.work", key="idem-1"
    )
    assert total == 1 and tasks_filtered[0].task_id == "t-low"
    stats = await backend.get_statistics(queue="q1")
    assert stats["total"] >= 1

    assert await backend.reserve_identity("id-1", "t-1", ttl_seconds=0.001) is True
    assert await backend.reserve_identity("id-1", "t-1", ttl_seconds=10.0) is True
    assert await backend.reserve_identity("id-1", "t-2", ttl_seconds=10.0) is False
    assert await backend.has_identity("id-1") is True
    assert await backend.reset_identity("id-1", expected_task_id="wrong") is False
    assert await backend.reset_identity("id-1", expected_task_id="t-1") is True
    assert await backend.has_identity("id-1") is False

    lease = await backend.acquire_lease("cron:1", "w1", 10.0, slot="s1")
    assert lease is not None
    assert await backend.acquire_lease("cron:1", "w2", 10.0) is None
    assert await backend.renew_lease("cron:1", "w2", 10.0) is None
    renewed = await backend.renew_lease("cron:1", "w1", 20.0)
    assert renewed is not None and renewed.last_slot == "s1"

    assert await backend.purge_terminal(limit=2) == 2
    await backend.on_drain()
    await backend.close()


class _FakeSharedQueue:
    """In-memory SharedQueue double for exercising SharedQueueBackend without requiring POSIX SHM."""

    def __init__(
        self,
        name: str,
        *,
        capacity: int = 64,
        slot_bytes: int = 4096,
        spill_dir: str | None = None,
    ) -> None:
        self.name = name
        self.capacity = capacity
        self.slot_bytes = slot_bytes
        self.spill_dir = spill_dir
        self.records: dict[str, bytes] = {}
        self.wakeups: list[bytes] = []
        self.woken = False
        self.closed = False

    def put_record(self, key: str, value: bytes) -> None:
        """Store raw record bytes."""
        self.records[key] = bytes(value)

    def get_record(self, key: str) -> bytes | None:
        """Fetch raw record bytes."""
        return self.records.get(key)

    def cas_record(self, key: str, expected: bytes | None, replacement: bytes | None) -> bool:
        """Atomically compare-and-swap a record entry."""
        current = self.records.get(key)
        if current != expected:
            return False
        if replacement is None:
            self.records.pop(key, None)
        else:
            self.records[key] = bytes(replacement)
        return True

    def list_records(self, prefix: str) -> list[tuple[str, bytes]]:
        """List all records matching prefix."""
        return [(k, v) for k, v in self.records.items() if k.startswith(prefix)]

    def push(self, payload: bytes) -> bool:
        """Append wakeup token."""
        self.wakeups.append(bytes(payload))
        return True

    def try_pop(self) -> bytes | None:
        """Pop one wakeup token if available."""
        return self.wakeups.pop(0) if self.wakeups else None

    def wait(self, timeout_ms: int) -> bool:
        """Return False immediately so timeout loops terminate deterministically."""
        _ = timeout_ms
        return False

    def wake(self, all_waiters: bool = False) -> None:
        """Record wake call."""
        _ = all_waiters
        self.woken = True

    def close(self) -> None:
        """Mark ring closed."""
        self.closed = True


async def test_shared_queue_backend_branches(monkeypatch: pytest.MonkeyPatch) -> None:
    """SharedQueueBackend exercises lifecycle, lease reclaim, cancel, DLQ, identity, results, and purge."""
    monkeypatch.setattr(queue_core_mod, "SharedQueue", _FakeSharedQueue)
    backend = queue_core_mod.SharedQueueBackend(
        QueueConfig(backend_url="shm://test-ring?capacity=64&slot_bytes=4096", visibility_timeout_seconds=1.0)
    )
    assert backend.ring_name == "test-ring"
    assert backend.capacity == 64
    assert backend.slot_bytes == 4096
    assert backend.spill_dir is None

    now = time.time()
    e1 = _make_envelope(task_id="shm-1", lane="io", idempotency_key="shm-idem", priority=5, max_retries=2)
    assert backend.enqueue_sync(e1).task_id == "shm-1"
    dup_returned = backend.enqueue_sync(
        _make_envelope(task_id="shm-dup", lane="cpu", idempotency_key="shm-idem", priority=1, max_retries=9)
    )
    assert dup_returned.task_id == "shm-1"
    assert dup_returned.lane == "io"
    assert dup_returned.priority == 5
    assert dup_returned.max_retries == 2
    await backend.enqueue(_make_envelope(task_id="shm-sched", lane="io", scheduled_at=now + 60.0))
    await backend.enqueue(_make_envelope(task_id="shm-exp", lane="io", expires_at=now - 5.0))
    assert await backend.expire_overdue(now=now) == 1

    claimed = await backend.dequeue(["io"], batch_size=2)
    assert len(claimed) == 1 and claimed[0].task_id == "shm-1"

    assert await backend.request_cancel("") is False
    assert await backend.request_cancel("shm-1") is True
    hb_env = await backend.heartbeat(claimed[0], lease_seconds=5.0)
    assert hb_env.touched_job_ids == frozenset({"shm-1"})
    assert hb_env.cancel_requested_job_ids == frozenset({"shm-1"})
    assert (await backend.heartbeat(_make_envelope(task_id="no-handle"))).missed_job_ids == frozenset({"no-handle"})
    hb_seq = await backend.heartbeat(["shm-1", "missing"])
    assert hb_seq.touched_job_ids == frozenset({"shm-1"})
    assert hb_seq.missed_job_ids == frozenset({"missing"})
    assert await backend.heartbeat([]) == QueueHeartbeatResult()

    assert await backend.release(_make_envelope(task_id="no-handle")) is False
    assert await backend.release(claimed[0], delay_seconds=0.0) is True

    reclaimed = await backend.dequeue(["io"], batch_size=1)
    assert len(reclaimed) == 1
    assert await backend.nack(reclaimed[0], error="retry", delay_seconds=0.0) is None
    reclaimed_2 = await backend.dequeue(["io"], batch_size=1)
    dlq = await backend.nack(reclaimed_2[0], error=RuntimeError("fatal"), send_to_dlq=True)
    assert dlq is not None
    assert len(await backend.list_dlq()) == 1
    assert (await backend.get_task("shm-1")) is not None

    replayed = await backend.retry_task("shm-1")
    assert replayed is not None and replayed.attempt == 1
    assert await backend.retry_task("absent") is None

    assert await backend.cancel_task("shm-1") is True
    assert await backend.cancel_task("shm-sched") is True
    assert await backend.cancel_task("absent") is False
    assert await backend.ack(_make_envelope(task_id="no-handle")) is False

    await backend.astore_result(
        TaskResultRecord(task_id="shm-res", status="completed", result={"ok": True}, completed_at=now)
    )
    res = await backend.aget_result("shm-res")
    assert res is not None and res.result == {"ok": True}
    assert await backend.get_task("shm-res") is not None

    recs, total = await backend.list_tasks(status="completed")
    assert total >= 1 and len(recs) >= 1
    stats = await backend.get_statistics()
    assert stats["total"] >= 1

    assert await backend.acquire_lease("shm-cron", "w1", 10.0, slot="s1") is not None
    assert await backend.acquire_lease("shm-cron", "w2", 10.0) is None
    assert await backend.renew_lease("shm-cron", "w1", 10.0, slot="s2") is not None
    assert await backend.renew_lease("shm-cron", "w2", 10.0) is None

    assert await backend.reserve_identity("id-k", "t1", ttl_seconds=10.0) is True
    assert await backend.reserve_identity("id-k", "t2", ttl_seconds=10.0) is False
    assert await backend.has_identity("id-k") is True
    assert await backend.reset_identity("id-k", expected_task_id="t1") is True
    assert await backend.has_identity("id-k") is False

    assert await backend.purge_terminal(limit=5) >= 1
    await backend.on_drain()
    await backend.close()
