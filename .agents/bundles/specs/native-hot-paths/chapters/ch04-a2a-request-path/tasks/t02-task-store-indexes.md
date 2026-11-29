---
type: Task
id: "native-hot-paths:ch04:t02"
chapter_id: ch04-a2a-request-path
title: Task store indexes and listeners
description: Replace full-store scans in A2ATaskStore with ordered indexes, and add settlement listeners, eviction listeners, per-task event ids, and an ordered task page.
status: draft
state: completed
priority: high
verification_strategy: public-store-api-tests-plus-timing
worksheet_format: full
depends_on: []
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch04-a2a-request-path/spec.md
  - src/py/vertebra/agent/a2a/tasks.py
  - src/py/vertebra/agent/a2a/models.py
  - src/py/vertebra/agent/a2a/service.py
  - src/py/tests/unit/agent/test_a2a_lifecycle.py
files:
  - src/py/vertebra/agent/a2a/tasks.py
  - src/py/vertebra/agent/a2a/service.py
tests:
  - src/py/tests/unit/agent/test_a2a_task_store.py
estimated_loc: 240
plan_revision: 1
plan_commit: null
commit: b45d97e1
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch04-a2a-request-path/spec.md
    title: Chapter spec section 2.3
tags: [a2a, task-store, performance]
---
# Task store indexes and listeners

## Objective & Scope Boundary

Implement chapter spec section 2.3 in `agent/a2a/tasks.py`. [^chapter-spec] Covers brief item 1, and the store halves of items 3, 6, and 9. The only edit outside `tasks.py` is one line in `A2AService._publish_event`: `self.task_store.next_event_id(task_id)`. No other task that can run beside this one edits `service.py`; t05 starts after this task.

## Bounded Read Manifest

Read `tasks.py` in full. In `service.py` read `CacheA2ATaskStore`, `list_tasks`, `_task_order`, `_timestamp`, `_publish_event`, and every `task_store.` call site. Read the store-level tests in `test_a2a_lifecycle.py`.

## Symbol & Signature Contracts

Public additions are listed in chapter spec section 2.3. Private structure:

```python
class _TaskRecord(msgspec.Struct, gc=False):
    task: Task
    owner_id: str
    updated: float
    order: tuple[datetime, str]

class A2ATaskStore:
    _tasks: dict[str, _TaskRecord]
    _evictable: dict[str, None]
    _settled: dict[MessageKey, None]
    _by_owner: dict[str, dict[str, None]]
    _ordered: dict[str, list[tuple[datetime, str]]]
    _event_counters: dict[str, int]
    _settlement_listeners: dict[str, list[SettlementListener]]
    _eviction_listeners: list[EvictionListener]
```

- `_evictable` holds non-active task ids in last-update order. A task leaves it when a message reserves it and rejoins at the end when it settles or is saved while inactive.
- `_settled` holds settled message keys in settlement order. `ttl_seconds` is constant, so both maps are in expiry order.
- `_evict_expired` pops from the front of both maps while the front entry is expired. `_make_space` pops the front of `_evictable`. `_make_message_space` pops the front of `_settled`.
- Split `save` into the public method, which locks and evicts once, and `_store(task, owner_id)`, which writes the record and indexes. `reserve`, `finish`, and `cancel` call `_store`, so each public call evicts at most once.
- `order` is `(parsed status timestamp or datetime.min UTC, task_id)`, computed in `_store`. `_ordered[owner]` is updated with `bisect.insort` and `bisect.bisect_left` removal.
- `owned_tasks(owner_id)` reads `_by_owner` and `_tasks`.
- `task_page` walks `_ordered[owner]` from the end. With no filter the total is the list length. With a filter the total is one pass over the owner's records with no parsing or sorting.
- A removed task also loses its `_by_owner`, `_ordered`, `_event_counters`, and `_settlement_listeners` entries.
- `CacheA2ATaskStore` in `service.py` overrides `_find` and `save` today. Keep `_find` as the single read hook that `get`, `reserve`, `finish`, and `cancel` use, so that subclass keeps working until t07 adapts it.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| Capacity reached, every task active | `JSONRPCException` with `UNSUPPORTED_OPERATION`, "Task store is at capacity" |
| Message capacity reached, none settled | `UNSUPPORTED_OPERATION`, "Message store is at capacity" |
| `watch_settlement` on a task with no active message | Listener called once, immediately, outside the lock |
| `watch_settlement` on an unknown or foreign task | `task_not_found` |
| Listener raises | Exception is logged and swallowed; other listeners still run |
| Terminal task saved again | Ignored, as today |
| Task with an unparseable status timestamp | Ordered at `datetime.min` UTC |
| Two threads call `reserve` | One wins under the `RLock`; indexes stay consistent |
| Expired active task | Not evicted until it settles |

## Public-Seam Test Blueprint

New file `src/py/tests/unit/agent/test_a2a_task_store.py`, using only public store methods and a patched `_now`:

- `test_expired_tasks_and_messages_are_evicted_in_order`
- `test_capacity_evicts_oldest_inactive_task_and_keeps_active_ones`
- `test_capacity_with_only_active_tasks_is_rejected`
- `test_owned_tasks_returns_only_the_owner`
- `test_task_page_orders_by_status_timestamp_then_id_and_counts_filtered_total`
- `test_task_page_before_boundary_excludes_the_boundary_task`
- `test_settlement_listener_fires_on_finish_and_on_cancel`
- `test_settlement_listener_fires_immediately_for_an_inactive_task`
- `test_eviction_listener_receives_expired_and_capacity_evictions`
- `test_event_ids_are_contiguous_per_task_and_reset_after_eviction`
- `test_public_calls_evict_at_most_once` (count `_evict_expired` calls through a subclass counter)

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/a2a/tasks.py src/py/tests/unit/agent/test_a2a_task_store.py
uv run --no-sync mypy src/py/vertebra/agent/a2a/tasks.py
uv run --no-sync pytest src/py/tests/unit/agent/test_a2a_task_store.py src/py/tests/unit/agent/test_a2a_lifecycle.py src/py/tests/unit/agent/test_a2a_protocol.py -q
```

## Acceptance Criteria

- All new tests pass; the lifecycle and protocol suites pass.
- `tasks.py` contains no comprehension or `min()` over `self._tasks` or `self._messages`.
- Measurement, recorded here before and after: fill a store with 10,000 settled tasks for 100 owners, then time 2,000 `reserve` plus `finish` pairs and 2,000 `message_outcome` calls. The per-call time at 10,000 tasks is within 2× of the time at 100 tasks.
- Measurement: `task_page(owner, limit=51)` at 10,000 tasks for one owner takes under 100 µs with no filter.

## Notes & Discoveries

`A2ATaskStore.list` keeps its task-id order for the 0.3 `tasks/list` method.

Measurements on a machine busy with parallel builds. "Before" is `dd43135e` plus the ch01 renames, one round, because the fill alone takes minutes. "After" is the best of 5 rounds, run twice with matching results. Each row fills the store through `reserve` plus `finish`, then times 2,000 more pairs and 2,000 `message_outcome` calls.

| Store | Before `reserve`+`finish` | After | Before `message_outcome` | After |
| --- | --- | --- | --- | --- |
| 100 tasks, 100 owners, `max_tasks=10000` | 395 µs | 7.2–7.6 µs | 222 µs | 0.48 µs |
| 100 tasks, 100 owners, `max_tasks=100` | 55 µs | 7.3–7.5 µs | 9.9 µs | 0.44 µs |
| 10,000 tasks, 100 owners, `max_tasks=10000` | 6,872 µs | 8.9–9.1 µs | 1,135 µs | 0.47–0.50 µs |

The 10,000-task time is 1.2× the 100-task time for the pair and 1.0× for `message_outcome`. `task_page(owner, limit=51)` with 10,000 tasks for one owner and no filter takes 3.9 µs (best of 5 rounds of 1,000 calls); the earlier equivalent, `owned_tasks` plus a sort, takes 3,764 µs.

- `_evictable` and `_settled` are `collections.OrderedDict` instances. A plain `dict` that is popped from the front keeps dead slots until its next resize, so `next(iter(d))` scans them and the front peek stops being constant time.
- The index writer is named `_store_task`, not `_store`. `CacheA2ATaskStore` already holds its `SyncCacheStore` in an instance attribute named `_store`, so a base method of that name fails mypy (`assignment`) and pyright (`reportIncompatibleMethodOverride`) on `service.py` and is shadowed at run time.
- `CacheA2ATaskStore` overrides `save` as its write hook. `A2ATaskStore.__init__` binds `_write` to `save` when a subclass replaces `save`, and to `_store_task` otherwise; `reserve`, `finish`, and `cancel` write through `_write`. A cache store whose `reserve` writes through `_store_task` cannot read the task back through `_find`. t07 removes the `_write` indirection when it gives the cache store its own writer.
- On `CacheA2ATaskStore` the in-memory indexes stay empty, so `task_page` returns nothing, eviction listeners never fire, and `_event_counters` gains one entry per task that is never dropped. The class still inherits `blocking_io = False` and `settlement_notifications = True`; t07 sets both and handles the counters.
- `_find` no longer removes an expired record. The record reads as absent and is removed by the next call that evicts, which is also when eviction listeners hear about it.
- `get`, `finish`, and `cancel` do not run the expiry pass. `save`, `reserve`, `message_outcome`, `owned_tasks`, and `task_page` run it once.
- `unwatch_settlement` and `remove_eviction_listener` match listeners by equality, so a bound method registered as `self.method` can be removed with a second `self.method` access.
- A listener exception is logged through the `vertebra.agent.a2a.tasks` logger and swallowed for settlement and eviction listeners, including the immediate `watch_settlement` call.
- Event ids are unique per task, not per store. `_publish_event` passes the task id.

[^chapter-spec]: [Chapter spec](../spec.md), section 2.3.
