---
type: Task
id: native-hot-paths:ch03:t07
chapter_id: ch03-mcp-request-path
title: Make the task store asynchronous and indexed
description: Convert MCPTaskStore to an asynchronous API, replace prune scans with an expiry heap and an owner index, and update every caller.
status: draft
state: pending
priority: high
verification_strategy: tdd
worksheet_format: full
depends_on: ["native-hot-paths:ch03:t04"]
read_set:
  - src/py/vertebra/agent/mcp/tasks.py
  - src/py/vertebra/agent/mcp/task_binding.py
  - src/py/vertebra/agent/mcp/service.py
  - src/py/vertebra/agent/core/cursor.py
  - src/py/tests/unit/agent/test_mcp_tasks_wire.py
files:
  - src/py/vertebra/agent/mcp/tasks.py
  - src/py/vertebra/agent/mcp/task_binding.py
  - src/py/vertebra/agent/mcp/service.py
tests:
  - src/py/tests/unit/agent/test_mcp_tasks_wire.py
  - src/py/tests/unit/agent/test_mcp_core_and_plugin.py
  - src/py/tests/unit/agent/test_mcp_skills_and_ui_extensions.py
estimated_loc: 320
plan_revision: 1
plan_commit: null
commit: null
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Section 4 item 6
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch03-mcp-request-path/spec.md
    title: Section 2.7
tags: [mcp, tasks, async, expiry]
---
# t07 — Make the task store asynchronous and indexed

## Objective & Scope Boundary

`MCPTaskStore.create` and `list_for_owner` scan and prune every task. The cache subclass does blocking cache I/O on the event loop because the base API is synchronous. [^research] This task makes the API asynchronous, removes the scans from the in-memory store, and keeps `CacheMCPTaskStore` working on its current backend through the new signatures. t08 then replaces its storage calls.

Out of scope: cache-store atomicity and wake-up (t08), `_emit_list_changed` (t11).

## Bounded Read Manifest

- `tasks.py` — whole file.
- `task_binding.py` — `TasksBinding.get`, `update`, `cancel`.
- `service.py` — `start_tool_task`, `_run_task_tool`, `_execute_queued_tool_task`, `_handle_tasks_get`, `_handle_tasks_update`, `_handle_tasks_cancel`, `_handle_tasks_list`.
- `agent/core/cursor.py` — `paginate_sequence`.

## Symbol & Signature Contracts

Method signatures as in chapter spec section 2.7. [^chapter-spec] `TaskRecord` gains `revision: int = 0`; `_transition` sets `revision + 1`.

`MCPTaskStore` state:

```python
self._lock = threading.Lock()
self._tasks: dict[str, TaskRecord] = {}
self._deadline_ms: dict[str, int] = {}
self._expiry: list[tuple[int, str]] = []
self._by_owner: dict[str | None, dict[str, None]] = {}
self._waiters: dict[str, set[Callable[[], None]]] = {}
```

- The lock is not reentrant. Private helpers named `_locked_*` assume it is held. Public methods take it once and never `await` while holding it.
- `_expire_due(now_ms)` pops heap entries while `deadline <= now_ms`. It removes a task only when the popped deadline equals `_deadline_ms[task_id]`, so stale heap entries are ignored.
- `create` pushes `(created_ms + ttl_ms, task_id)` and inserts into `_by_owner[owner_id]`.
- `list_for_owner` calls `_expire_due`, copies `reversed(self._by_owner.get(owner_id, {}))` under the lock, and pages the ids with `paginate_sequence`. Insertion order is creation order, so no sort runs.
- `get` checks the task's own deadline and removes it when due.
- `_emit_status` and `_wake_waiters` run after the lock is released. Collect the frame and the waiter callbacks inside the lock and call them outside.
- `prune_expired` returns the number removed by `_expire_due`.

`CacheMCPTaskStore` in this task: override the same asynchronous methods and keep the current `SyncCacheStore` calls and key layout. Keep its `_atomic_transitions` computation. t08 replaces the storage.

Callers:

- `task_binding.py`: `await self.store.get(...)`, `await self.store.submit_input_responses(...)`, `await self.store.cancel_if_active(...)`.
- `service.py`: add `await` at each `self.task_store.create`, `get`, `complete`, `fail`, `submit_input`, `cancel_if_active`, and `list_for_owner` call. `_run_task_tool` awaits `fail` and `complete` inside its existing `try` blocks.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| Task expires between `create` and `get` | `TaskLookupError` |
| `complete` after `cancel` | Returns the cancelled record unchanged |
| Owner with no tasks | Empty page, `None` cursor |
| 5000 tasks for other owners | `list_for_owner` touches only the caller's ids |
| `submit_input_responses` with a `validate` that raises | The exception propagates; the record is unchanged |
| Waiter registered, task removed by expiry | Waiter wakes and `get` raises `TaskLookupError` |
| Calls from two threads on a free-threaded build | No lost updates; the lock guards every mutation |
| `anyio.fail_after` expires in `wait_for_result` | `TimeoutError`, waiter callback removed |

## Public-Seam Test Blueprint

Update existing tests to await the store. Add to `test_mcp_tasks_wire.py`:

- Create 5000 tasks for owner A and 3 for owner B with an injected clock. `list_for_owner("B")` returns 3, newest first.
- Advance the clock past the TTL of half the tasks; `prune_expired` returns that count and `list_for_owner` omits them.
- Cursor paging over 120 tasks returns each task once.
- `wait_for_result` returns within 50 ms of `complete` called from another task.
- `tasks/get`, `tasks/update`, `tasks/cancel`, and `tasks/list` through `MCPCore.handle` return the same wire shapes as before, in session mode and through `TasksBinding` in stateless mode.
- A tool promoted to a task completes and `tasks/get` returns its result.

## Verification

```bash
make lint-py
uv run --no-sync pytest src/py/tests/unit/agent/test_mcp_tasks_wire.py src/py/tests/unit/agent/test_mcp_core_and_plugin.py src/py/tests/unit/agent/test_mcp_skills_and_ui_extensions.py -q
```

## Acceptance Criteria

- `create` with 5000 live tasks takes under 20 µs, and `list_for_owner` for an owner with 10 tasks among 5000 takes under 20 µs. Record before and after with a script that fills an in-memory store and times 2000 awaited calls on one loop.
- `tasks.py` has no full-dictionary iteration on `create`, `get`, or `list_for_owner`.
- No synchronous task-store method remains except `config`, `queue_service`, and `atomic_transitions` access.
- `docs/reference/mcp.md` examples that call the store are updated to `await`.
- No inline `#` comments; Google-style docstrings.

## Notes & Discoveries

- `require_input` has no caller in `src/py/vertebra`; tests and applications call it. It becomes a coroutine with the rest.
- `MCPCore._emit_list_changed` reads `task_store._tasks`. Leave that line working in this task; t11 removes it.

- t07 and t08 run as one pass because both rewrite `tasks.py`: the base store keeps the state rules and commits each transition against the record it read (`_load`, `_insert`, `_commit`), and `CacheMCPTaskStore` overrides those three on `AsyncCacheStore`. No interim `SyncCacheStore` version was written.
- `MCPTaskStore` uses `threading.Lock`, a deadline heap with stale-entry checks, and a per-owner index in creation order. Waiter callbacks and status frames run after the lock is released. `_transition` retries three times and then raises `TaskStateError`.
- `wait_for_result` and `wait_for_input` pass a poll delay to `_wait_for_change`; the memory store ignores it and waits for a wake-up or the task deadline.
- `_emit_status` passes the encoded payload bytes to `SseFrame` (t11).
- Measurement, in-memory store with 5000 live tasks (load average 5–28 during the run): `create` 305 µs before, 3.5 µs after; `list_for_owner` for 10 of 5000 tasks 395 µs before, 1.2 µs after; `complete` 4.1 µs before and after.
- Verified: the three test files in this worksheet pass; ruff, mypy, pyright clean on `tasks.py`, `task_binding.py`, `service.py`.

[^research]: [Review brief](../../../../../research/native-hot-paths_20261128.md), section 4 item 6.
[^chapter-spec]: [Chapter spec](../spec.md), section 2.7.
