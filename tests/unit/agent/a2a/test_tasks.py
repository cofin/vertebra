"""Tests for A2A task store indexes, eviction order, listeners, and task pages."""

from datetime import UTC, datetime, timedelta

import msgspec
import pytest

from vertebra.agent.a2a.models import Message, Task, TaskState, TaskStatus, TextPart
from vertebra.agent.a2a.tasks import (
    TASK_NOT_FOUND,
    UNSUPPORTED_OPERATION,
    A2ATaskStore,
    SettlementListener,
    TaskReservation,
)
from vertebra.agent.core.jsonrpc import JSONRPCException

BASE = datetime(2026, 1, 1, tzinfo=UTC)


class ClockedStore(A2ATaskStore):
    """Task store with a settable clock and a count of expiry passes."""

    def __init__(self, max_tasks: int = 10000, ttl_seconds: int = 100) -> None:
        super().__init__(max_tasks=max_tasks, ttl_seconds=ttl_seconds)
        self.now = 1000.0
        self.expiry_passes = 0

    def _now(self) -> float:
        return self.now

    def _evict_expired(self) -> None:
        self.expiry_passes += 1
        super()._evict_expired()


def incoming(message_id: str, *, task_id: str | None = None) -> Message:
    """Build a user message with an optional task reference."""
    return Message(message_id=message_id, role="user", parts=(TextPart(text="go"),), task_id=task_id)


def stored(
    task_id: str,
    *,
    minutes: int | None = 0,
    state: TaskState = "submitted",
    context_id: str = "ctx",
    timestamp: str | None = None,
) -> Task:
    """Build a task whose status timestamp is BASE plus the given minutes."""
    stamp = timestamp if timestamp is not None or minutes is None else (BASE + timedelta(minutes=minutes)).isoformat()
    return Task(task_id=task_id, context_id=context_id, status=TaskStatus(state=state, timestamp=stamp))


def begin(store: A2ATaskStore, message_id: str, owner_id: str = "alice") -> TaskReservation:
    """Reserve a new task for one message."""
    reservation, claimed = store.reserve(incoming(message_id), owner_id, b"digest")
    assert claimed
    return reservation


def complete(store: A2ATaskStore, reservation: TaskReservation, state: TaskState = "completed") -> Task:
    """Finish a reservation in the given state."""
    task = reservation.task
    done = msgspec.structs.replace(task, status=TaskStatus(state=state, timestamp=task.status.timestamp))
    committed, won = store.finish(reservation, done)
    assert won
    return committed


def is_stored(store: A2ATaskStore, task_id: str, owner_id: str = "alice") -> bool:
    """Report whether the owner can still read the task."""
    try:
        store.get(task_id, owner_id)
    except JSONRPCException as exc:
        assert exc.error.code == TASK_NOT_FOUND
        return False
    return True


def test_expired_tasks_and_messages_are_evicted_in_order() -> None:
    store = ClockedStore(ttl_seconds=100)
    evicted: list[str] = []
    store.add_eviction_listener(evicted.append)

    first = begin(store, "m-1")
    complete(store, first)
    store.now = 1040.0
    second = begin(store, "m-2")
    complete(store, second)
    store.now = 1060.0
    active = begin(store, "m-3")
    store.now = 1080.0
    store.save(stored("saved"), "alice")

    store.now = 1100.0
    assert store.message_outcome(first.key) is None
    assert store.message_outcome(second.key) is not None
    assert evicted == [first.task.task_id]

    store.now = 1140.0
    assert store.message_outcome(second.key) is None
    assert evicted == [first.task.task_id, second.task.task_id]

    store.now = 5000.0
    assert [task.task_id for task in store.owned_tasks("alice")] == [active.task.task_id]
    assert evicted == [first.task.task_id, second.task.task_id, "saved"]
    assert store.message_outcome(active.key) is not None

    settled = complete(store, active)
    assert store.get(settled.task_id, "alice").status.state == "completed"
    store.now = 5100.0
    assert store.owned_tasks("alice") == ()
    assert store.message_outcome(active.key) is None


def test_saving_an_inactive_task_again_moves_it_to_the_back_of_the_expiry_order() -> None:
    store = ClockedStore(ttl_seconds=100)
    store.save(stored("a"), "alice")
    store.now = 1010.0
    store.save(stored("b"), "alice")
    store.now = 1050.0
    store.save(stored("a", state="working"), "alice")

    store.now = 1110.0
    assert [task.task_id for task in store.owned_tasks("alice")] == ["a"]
    store.now = 1150.0
    assert store.owned_tasks("alice") == ()


def test_capacity_evicts_oldest_inactive_task_and_keeps_active_ones() -> None:
    store = ClockedStore(max_tasks=3)
    active = begin(store, "m-active")
    store.now += 1
    store.save(stored("old"), "alice")
    store.now += 1
    store.save(stored("new"), "alice")
    store.now += 1
    store.save(stored("old", state="working"), "alice")

    store.now += 1
    store.save(stored("extra"), "bob")

    assert is_stored(store, active.task.task_id)
    assert is_stored(store, "old")
    assert not is_stored(store, "new")
    assert is_stored(store, "extra", "bob")

    first = begin(store, "m-4")
    assert not is_stored(store, "old")
    assert is_stored(store, first.task.task_id)

    complete(store, active)
    begin(store, "m-5")
    assert not is_stored(store, "extra", "bob")
    assert is_stored(store, active.task.task_id)


@pytest.mark.parametrize(
    ("settle_first", "reason"),
    [(False, "Task store is at capacity"), (True, "Message store is at capacity")],
)
def test_capacity_with_only_active_tasks_is_rejected(settle_first: bool, reason: str) -> None:
    store = ClockedStore(max_tasks=2)
    first = begin(store, "m-1")
    second = begin(store, "m-2")
    if settle_first:
        store.cancel(first.task.task_id, "alice")
        begin(store, "m-3")

    with pytest.raises(JSONRPCException) as raised:
        if settle_first:
            store.reserve(incoming("m-next", task_id=first.task.task_id), "alice", b"digest", allow_client_task_id=True)
        else:
            store.save(stored("extra"), "alice")

    assert raised.value.error.code == UNSUPPORTED_OPERATION
    assert raised.value.error.message == reason
    assert is_stored(store, second.task.task_id)


def test_owned_tasks_returns_only_the_owner() -> None:
    store = ClockedStore()
    store.save(stored("a-1"), "alice")
    store.save(stored("b-1"), "bob")
    reserved = begin(store, "m-1")
    store.save(stored("a-1", state="working"), "alice")

    assert [task.task_id for task in store.owned_tasks("alice")] == ["a-1", reserved.task.task_id]
    assert [task.task_id for task in store.owned_tasks("bob")] == ["b-1"]
    assert store.owned_tasks("carol") == ()
    assert [task.task_id for task in store.list("alice")[0]] == sorted(["a-1", reserved.task.task_id])
    with pytest.raises(JSONRPCException) as raised:
        store.save(stored("a-1"), "bob")
    assert raised.value.error.code == TASK_NOT_FOUND


def test_task_page_orders_by_status_timestamp_then_id_and_counts_filtered_total() -> None:
    store = ClockedStore()
    store.save(stored("t-b", minutes=2, context_id="one"), "alice")
    store.save(stored("t-a", minutes=2, context_id="two"), "alice")
    store.save(stored("t-c", minutes=1, state="working", context_id="one"), "alice")
    store.save(stored("t-d", minutes=3, context_id="one"), "alice")
    store.save(stored("t-none", minutes=None), "alice")
    store.save(stored("t-bad", timestamp="not a time"), "alice")
    store.save(stored("t-naive", timestamp="2026-01-01T00:00:30"), "alice")
    store.save(stored("other", minutes=9), "bob")

    def page(
        *,
        context_id: str | None = None,
        status: TaskState | None = None,
        not_before: datetime | None = None,
        limit: int,
    ) -> tuple[list[str], int]:
        tasks, total = store.task_page(
            "alice", context_id=context_id, status=status, not_before=not_before, limit=limit
        )
        return [task.task_id for task in tasks], total

    assert page(limit=10) == (["t-d", "t-b", "t-a", "t-c", "t-naive", "t-none", "t-bad"], 7)
    assert page(limit=2) == (["t-d", "t-b"], 7)
    assert page(limit=0) == ([], 7)
    assert page(context_id="one", limit=2) == (["t-d", "t-b"], 3)
    assert page(status="working", limit=10) == (["t-c"], 1)
    assert page(context_id="two", status="working", limit=10) == ([], 0)
    assert page(not_before=BASE + timedelta(minutes=2), limit=10) == (["t-d", "t-b", "t-a"], 3)
    assert page(not_before=datetime(2026, 1, 1, 0, 2), context_id="one", limit=1) == (["t-d"], 2)
    assert store.task_page("carol", limit=10) == ((), 0)

    store.save(stored("t-c", minutes=5, state="working", context_id="one"), "alice")
    assert page(limit=2) == (["t-c", "t-d"], 7)
    assert page(status="working", limit=10) == (["t-c"], 1)


def test_task_page_before_boundary_excludes_the_boundary_task() -> None:
    store = ClockedStore()
    for index in range(5):
        store.save(stored(f"t-{index}", minutes=index // 2, context_id=f"ctx-{index % 2}"), "alice")

    seen: list[str] = []
    boundary: tuple[datetime, str] | None = None
    while True:
        tasks, total = store.task_page("alice", before=boundary, limit=2)
        assert total == 5
        if not tasks:
            break
        seen.extend(task.task_id for task in tasks)
        last = tasks[-1]
        assert last.status.timestamp is not None
        boundary = (datetime.fromisoformat(last.status.timestamp), last.task_id)

    assert seen == ["t-4", "t-3", "t-2", "t-1", "t-0"]
    tasks, total = store.task_page("alice", context_id="ctx-0", before=(BASE + timedelta(minutes=1), "t-2"), limit=5)
    assert ([task.task_id for task in tasks], total) == (["t-0"], 3)


def test_settlement_listener_fires_on_finish_and_on_cancel() -> None:
    store = ClockedStore()
    seen: list[tuple[str, str, str]] = []

    def failing(task: Task) -> None:
        raise RuntimeError(task.task_id)

    def recorder(name: str) -> SettlementListener:
        return lambda task: seen.append((name, task.task_id, task.status.state))

    finished = begin(store, "m-1")
    canceled = begin(store, "m-2")
    removed = recorder("removed")
    store.watch_settlement(finished.task.task_id, "alice", failing)
    store.watch_settlement(finished.task.task_id, "alice", removed)
    store.watch_settlement(finished.task.task_id, "alice", recorder("finish"))
    store.watch_settlement(canceled.task.task_id, "alice", recorder("cancel"))
    store.unwatch_settlement(finished.task.task_id, removed)
    store.unwatch_settlement("unknown", removed)
    assert seen == []

    complete(store, finished, "input-required")
    assert seen == [("finish", finished.task.task_id, "input-required")]
    assert store.finish(finished, finished.task)[1] is False

    store.cancel(canceled.task.task_id, "alice")
    assert seen[1:] == [("cancel", canceled.task.task_id, "canceled")]

    again, claimed = store.reserve(incoming("m-3", task_id=finished.task.task_id), "alice", b"digest")
    assert claimed
    complete(store, again)
    assert len(seen) == 2


def test_settlement_listener_fires_immediately_for_an_inactive_task() -> None:
    store = ClockedStore()
    seen: list[str] = []
    store.save(stored("idle"), "alice")
    settled = complete(store, begin(store, "m-1"))

    store.watch_settlement("idle", "alice", lambda task: seen.append(task.task_id))
    store.watch_settlement(settled.task_id, "alice", lambda task: seen.append(task.status.state))
    assert seen == ["idle", "completed"]


@pytest.mark.parametrize(("task_id", "owner_id"), [("idle", "bob"), ("unknown", "alice")])
def test_settlement_listener_rejects_missing_or_foreign_task(task_id: str, owner_id: str) -> None:
    """Watching settlement for a foreign or unknown task raises TASK_NOT_FOUND without invoking the listener."""
    store = ClockedStore()
    seen: list[str] = []
    store.save(stored("idle"), "alice")

    with pytest.raises(JSONRPCException) as raised:
        store.watch_settlement(task_id, owner_id, lambda task: seen.append(task.task_id))
    assert raised.value.error.code == TASK_NOT_FOUND
    assert seen == []


@pytest.mark.parametrize("settle", ["finish", "cancel"])
def test_next_message_listener_waits_for_the_next_settlement_of_an_inactive_task(settle: str) -> None:
    store = ClockedStore()
    seen: list[str] = []
    first = begin(store, "m-1")
    task_id = complete(store, first, "input-required").task_id

    store.watch_settlement(task_id, "alice", lambda task: seen.append(task.status.state), next_message=True)
    assert seen == []
    if settle == "finish":
        again, claimed = store.reserve(incoming("m-2", task_id=task_id), "alice", b"digest")
        assert claimed
        complete(store, again)
    else:
        store.cancel(task_id, "alice")
    assert seen == ["completed" if settle == "finish" else "canceled"]


def test_eviction_listener_receives_expired_and_capacity_evictions() -> None:
    store = ClockedStore(max_tasks=2, ttl_seconds=100)
    evicted: list[str] = []
    silenced: list[str] = []

    def failing(task_id: str) -> None:
        raise RuntimeError(task_id)

    store.add_eviction_listener(failing)
    store.add_eviction_listener(evicted.append)
    store.add_eviction_listener(silenced.append)
    store.remove_eviction_listener(silenced.append)
    store.remove_eviction_listener(silenced.append)

    store.save(stored("a"), "alice")
    store.now += 1
    store.save(stored("b"), "alice")
    store.now += 1
    store.save(stored("c"), "alice")
    assert evicted == ["a"]

    store.now += 200
    assert store.owned_tasks("alice") == ()
    assert evicted == ["a", "b", "c"]
    assert store.task_page("alice", limit=5) == ((), 0)

    def reentrant(task_id: str) -> None:
        assert not is_stored(store, task_id)

    store.add_eviction_listener(reentrant)
    store.save(stored("d"), "alice")
    store.now += 200
    store.save(stored("e"), "alice")
    assert evicted == ["a", "b", "c", "d"]
    assert silenced == []


def test_event_ids_are_contiguous_per_task_and_reset_after_eviction() -> None:
    store = ClockedStore(max_tasks=2)
    store.save(stored("a"), "alice")
    store.now += 1
    store.save(stored("b"), "alice")

    assert [store.next_event_id("a") for _ in range(3)] == ["evt-1", "evt-2", "evt-3"]
    assert [store.next_event_id("b") for _ in range(2)] == ["evt-1", "evt-2"]
    assert store.next_event_id("a") == "evt-4"

    store.now += 1
    store.save(stored("c"), "alice")
    assert not is_stored(store, "a")
    store.now += 1
    store.save(stored("a"), "alice")
    assert store.next_event_id("a") == "evt-1"
    assert store.next_event_id("c") == "evt-1"


def test_public_calls_evict_at_most_once() -> None:
    store = ClockedStore(max_tasks=2)
    passes: dict[str, int] = {}

    def measured[T](name: str, value: T) -> T:
        passes[name] = store.expiry_passes
        store.expiry_passes = 0
        return value

    store.save(stored("idle"), "alice")
    measured("save", None)
    reservation, _ = measured("reserve", store.reserve(incoming("m-1"), "alice", b"digest"))
    measured("duplicate", store.reserve(incoming("m-1"), "alice", b"digest"))
    measured("get", store.get(reservation.task.task_id, "alice"))
    measured("message_outcome", store.message_outcome(reservation.key))
    measured("owned_tasks", store.owned_tasks("alice"))
    measured("task_page", store.task_page("alice", limit=5))
    measured("list", store.list("alice"))
    measured("finish", complete(store, reservation))
    capacity, _ = measured("reserve_at_capacity", store.reserve(incoming("m-2"), "alice", b"digest"))
    measured("cancel", store.cancel(capacity.task.task_id, "alice"))

    assert passes == {
        "save": 1,
        "reserve": 1,
        "duplicate": 1,
        "get": 0,
        "message_outcome": 1,
        "owned_tasks": 1,
        "task_page": 1,
        "list": 1,
        "finish": 0,
        "reserve_at_capacity": 1,
        "cancel": 0,
    }
