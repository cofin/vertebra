"""Unit tests for ChangeFeed spill handling and shared change-stream helpers."""

import asyncio
import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Any, cast

import msgspec
import pytest

from vertebra.db.cdc import CDCConfig, ChangeEvent, ChangeFeed
from vertebra.db.driver.change_stream import (
    _AsyncMemoryCASCheckpointStore,
    _compute_backoff_delay,
)
from vertebra.utils.serializers import decode_json


class _BlockingSpillStore:
    """In-memory spill store that blocks on put() until released or raises on failure."""

    def __init__(self, *, fail_with: Exception | None = None) -> None:
        self.put_started = threading.Event()
        self.allow_put_finish = threading.Event()
        self.fail_with = fail_with
        self.objects: dict[str, bytes] = {}

    def put(self, key: str, data: bytes) -> None:
        """Record put start, wait for release, and store or raise."""
        self.put_started.set()
        if self.fail_with is not None:
            raise self.fail_with
        self.allow_put_finish.wait(timeout=5.0)
        self.objects[key] = data

    def get(self, key: str) -> bytes:
        """Return stored bytes for ``key``."""
        return self.objects[key]


def test_change_feed_spill_put_runs_outside_id_lock() -> None:
    """Concurrent inline publishes commit first while spilled events get ordered IDs and distinct spill keys."""
    store = _BlockingSpillStore()
    feed = ChangeFeed(CDCConfig(spill_threshold_bytes=16), store=cast("Any", store))
    spilled_payload = {"blob": "x" * 128}
    spilled_result: list[tuple[str, ChangeEvent]] = []

    def _publish_spilled() -> None:
        spilled_result.append(feed.publish_event("INSERT", spilled_payload))

    worker = threading.Thread(target=_publish_spilled)
    worker.start()
    try:
        assert store.put_started.wait(timeout=2.0)

        _, inline_evt = feed.publish_event("INSERT", {"k": 1})
        assert inline_evt.spilled is False
        assert inline_evt.event_id == 1
        assert [evt.event_id for evt in feed.replay_since(0)] == [1]
    finally:
        store.allow_put_finish.set()
        worker.join(timeout=2.0)

    assert not worker.is_alive()
    assert len(spilled_result) == 1
    spilled_wire, spilled_evt = spilled_result[0]
    assert spilled_evt.event_id == 2
    assert spilled_evt.spilled is True
    assert [evt.event_id for evt in feed.replay_since(0)] == [1, 2]
    assert [evt.event_id for evt in feed.replay_since(1)] == [2]

    envelope = decode_json(spilled_wire)
    first_spill_key = envelope["spill_key"]
    assert envelope["event_id"] == 2
    assert first_spill_key in store.objects
    assert first_spill_key.endswith("1.json")
    assert not first_spill_key.endswith("2.json")

    hydrated = feed.hydrate_notification(spilled_wire)
    assert hydrated == spilled_evt
    assert hydrated.payload == spilled_payload

    second_payload = {"blob": "z" * 128}
    second_wire, second_evt = feed.publish_event("UPDATE", second_payload)
    second_spill_key = decode_json(second_wire)["spill_key"]
    assert second_evt.event_id == 3
    assert second_spill_key != first_spill_key
    assert feed.hydrate_notification(second_wire) == second_evt
    assert feed.hydrate_notification(spilled_wire).payload == spilled_payload


def test_change_feed_failed_spill_put_does_not_pollute_history_or_listeners() -> None:
    """When store.put() fails, neither history nor listeners observe the failed event."""
    store = _BlockingSpillStore(fail_with=OSError("object store unavailable"))
    feed = ChangeFeed(CDCConfig(spill_threshold_bytes=16), store=cast("Any", store))
    seen: list[ChangeEvent] = []
    feed.add_listener(seen.append)

    with pytest.raises(OSError, match="object store unavailable"):
        feed.publish_event("INSERT", {"blob": "y" * 128})

    assert seen == []
    assert feed.replay_since(0) == []


class _CheckpointConflictError(RuntimeError):
    """Conflict error raised by ``_TestAsyncCheckpointStore`` on CAS mismatch."""


class _TestCheckpoint(msgspec.Struct, frozen=True):
    """Minimal immutable checkpoint satisfying the CAS checkpoint protocol."""

    stream_key: str
    version: int
    next_event_id: int


class _TestAsyncCheckpointStore(_AsyncMemoryCASCheckpointStore[str, _TestCheckpoint]):
    """Concrete async in-memory CAS checkpoint store for cross-loop tests."""

    async def load(self, key: str) -> _TestCheckpoint | None:
        """Load the stored checkpoint for ``key``."""
        return await self._load(key)

    def _get_key(self, checkpoint: _TestCheckpoint) -> str:
        return checkpoint.stream_key

    def _build_conflict(
        self,
        message: str,
        key: str,
        expected_version: int | None,
        actual_version: int | None,
    ) -> Exception:
        return _CheckpointConflictError(f"{key}: {message} (expected={expected_version}, actual={actual_version})")


@pytest.mark.parametrize(
    ("attempt", "initial_seconds", "max_seconds", "expected"),
    [
        (1, 0.0, 30.0, 0.0),
        (1, 0.5, 30.0, 0.5),
        (4, 0.5, 30.0, 4.0),
        (10_000, 0.5, 30.0, 30.0),
        (10**18, 1e-300, 12.5, 12.5),
    ],
)
def test_compute_backoff_delay_caps_huge_attempts_without_overflow(
    attempt: int,
    initial_seconds: float,
    max_seconds: float,
    expected: float,
) -> None:
    """Verify _compute_backoff_delay caps arbitrarily large attempt counts at max_seconds."""
    assert _compute_backoff_delay(attempt, initial_seconds, max_seconds) == expected


def test_async_memory_cas_checkpoint_store_is_safe_across_loops_and_threads() -> None:
    """Verify _AsyncMemoryCASCheckpointStore enforces CAS across distinct event loops and threads."""
    store = _TestAsyncCheckpointStore()
    initial = _TestCheckpoint(stream_key="orders", version=1, next_event_id=10)
    assert asyncio.run(store.save(initial)) == initial
    assert asyncio.run(store.load("orders")) == initial

    workers = 6
    barrier = threading.Barrier(workers, timeout=5.0)

    def _race_save(idx: int) -> str:
        candidate = _TestCheckpoint(stream_key="orders", version=2, next_event_id=20 + idx)

        async def _run() -> str:
            barrier.wait(timeout=5.0)
            try:
                await store.save(candidate, expected=initial)
            except _CheckpointConflictError:
                return "conflict"
            return f"won:{idx}"

        return asyncio.run(_run())

    with ThreadPoolExecutor(max_workers=workers) as pool:
        outcomes = list(pool.map(_race_save, range(workers), timeout=5.0))

    winners = [item for item in outcomes if item.startswith("won:")]
    assert len(winners) == 1
    assert outcomes.count("conflict") == workers - 1
    winner_idx = int(winners[0].split(":", 1)[1])
    final = asyncio.run(store.load("orders"))
    assert final == _TestCheckpoint(stream_key="orders", version=2, next_event_id=20 + winner_idx)
