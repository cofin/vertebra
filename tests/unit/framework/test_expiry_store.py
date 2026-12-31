"""Exercise expiry ordering, capacity, matching, and single-use takes of the expiry store."""

import threading
import tracemalloc

import pytest

from vertebra.framework.expiring_store import ExpiringStore


def test_put_take_and_expiry_order() -> None:
    """Entries are returned once while live and leave in expiry order regardless of insertion order."""
    store = ExpiringStore[str, int](max_entries=3)
    assert store.put("late", 3, expires_at=30.0, now=0.0)
    assert store.put("early", 1, expires_at=10.0, now=0.0)
    assert store.put("middle", 2, expires_at=20.0, now=0.0)
    assert len(store) == 3
    assert store.take("missing", now=0.0) is None

    assert store.put("fourth", 4, expires_at=40.0, now=10.0)
    assert len(store) == 3
    assert store.take("early", now=10.0) is None
    assert store.take("middle", now=19.0) == 2
    assert store.take("middle", now=19.0) is None
    assert store.take("late", now=30.0) is None
    assert store.take("fourth", now=39.0) == 4
    assert len(store) == 0


def test_capacity_evicts_only_expired() -> None:
    """A full store rejects new entries until an existing one expires."""
    store = ExpiringStore[str, str](max_entries=2)
    assert store.put("a", "first", expires_at=10.0, now=0.0)
    assert store.put("b", "second", expires_at=20.0, now=0.0)
    assert not store.put("c", "third", expires_at=30.0, now=9.0)
    assert len(store) == 2

    assert store.put("c", "third", expires_at=30.0, now=10.0)
    assert not store.put("d", "fourth", expires_at=30.0, now=10.0)
    assert store.take("a", now=10.0) is None
    assert store.take("b", now=10.0) == "second"
    assert store.take("c", now=10.0) == "third"


def test_take_with_match_keeps_mismatched_entry() -> None:
    """A rejected take leaves the entry for a caller that satisfies the predicate."""
    store = ExpiringStore[str, str]()
    assert store.put("grant", "owner", expires_at=10.0, now=0.0)
    assert store.take("grant", now=1.0, match=lambda value: value == "intruder") is None
    assert len(store) == 1
    assert store.take("grant", now=1.0, match=lambda value: value == "owner") == "owner"
    assert store.take("grant", now=1.0, match=lambda value: value == "owner") is None


def test_stale_heap_records_are_ignored_after_take_and_reput() -> None:
    """The expiry record of a taken entry does not evict a later entry stored under the same key."""
    store = ExpiringStore[str, str](max_entries=2)
    assert store.put("key", "first", expires_at=10.0, now=0.0)
    assert store.put("gone", "taken", expires_at=11.0, now=0.0)
    assert store.take("key", now=1.0) == "first"
    assert store.take("gone", now=1.0) == "taken"
    assert store.put("key", "second", expires_at=50.0, now=1.0)

    assert store.put("other", "value", expires_at=60.0, now=12.0)
    assert len(store) == 2
    assert store.take("key", now=12.0) == "second"


def test_taken_entries_do_not_accumulate_expiry_records() -> None:
    """Ten thousand put and take cycles keep memory bounded and leave a resident entry due on time."""
    store = ExpiringStore[int, int](max_entries=8)
    assert store.put(-1, -1, expires_at=5e8, now=0.0)
    already_tracing = tracemalloc.is_tracing()
    tracemalloc.start()
    try:
        before, _ = tracemalloc.get_traced_memory()
        for index in range(10_000):
            assert store.put(index, index, expires_at=1e9 + index, now=0.0)
            assert store.take(index, now=0.0) == index
        after, _ = tracemalloc.get_traced_memory()
    finally:
        if not already_tracing:
            tracemalloc.stop()
    assert after - before < 64_000
    assert len(store) == 1

    for index in range(7):
        assert store.put(index, index, expires_at=2e9, now=0.0)
    assert not store.put(7, 7, expires_at=2e9, now=4e8)
    assert store.put(7, 7, expires_at=2e9, now=5e8)
    assert len(store) == 8


@pytest.mark.parametrize("key", [("tenant", 1), frozenset({"a"}), 1j], ids=["tuple", "frozenset", "complex"])
def test_equal_expiries_never_compare_keys(key: object) -> None:
    """Keys without an ordering share one expiry time."""
    store = ExpiringStore[object, str]()
    other = object()
    assert store.put(key, "first", expires_at=10.0, now=0.0)
    assert store.put(other, "second", expires_at=10.0, now=0.0)
    assert store.put("third", "third", expires_at=20.0, now=10.0)
    assert len(store) == 1


@pytest.mark.parametrize(
    ("key", "expires_at", "now"),
    [("taken", 20.0, 0.0), ("fresh", 5.0, 5.0), ("fresh", 4.0, 5.0)],
    ids=["duplicate", "expires-now", "expired"],
)
def test_duplicate_and_already_expired_puts_are_rejected(key: str, expires_at: float, now: float) -> None:
    """A put never replaces a live entry and never stores one that is already due."""
    store = ExpiringStore[str, str]()
    assert store.put("taken", "original", expires_at=10.0, now=0.0)
    assert not store.put(key, "replacement", expires_at=expires_at, now=now)
    assert len(store) == 1
    assert store.take("taken", now=now) == "original"


@pytest.mark.parametrize("max_entries", [0, -1])
def test_capacity_must_be_positive(max_entries: int) -> None:
    """A store that could never hold an entry is rejected at construction."""
    with pytest.raises(ValueError, match="positive"):
        ExpiringStore[str, str](max_entries=max_entries)


def test_threads_cannot_double_take() -> None:
    """Eight threads racing for one key produce exactly one winner."""
    store = ExpiringStore[str, str]()
    assert store.put("grant", "value", expires_at=10.0, now=0.0)
    barrier = threading.Barrier(8)
    results: list[str | None] = []

    def take() -> None:
        barrier.wait()
        results.append(store.take("grant", now=1.0))

    threads = [threading.Thread(target=take) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert results.count("value") == 1
    assert results.count(None) == 7
    assert len(store) == 0
