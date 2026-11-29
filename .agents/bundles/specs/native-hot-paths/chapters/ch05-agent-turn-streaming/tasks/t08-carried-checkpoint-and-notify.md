---
type: Task
id: native-hot-paths:ch05:t08
chapter_id: ch05-agent-turn-streaming
title: Carried checkpoint and loop-safe notify
description: Make the plan runner load once, carry the decoded checkpoint between writes, notify from the committed checkpoint, and shard the notification lock per event loop.
status: draft
state: pending
priority: high
verification_strategy: counting-store-tests-at-engine-seam
worksheet_format: compact
depends_on: ["native-hot-paths:ch05:t07"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch05-agent-turn-streaming/spec.md
  - .agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md
  - src/py/vertebra/agent/workflow.py
  - src/py/vertebra/agent/workflow_store.py
  - src/py/vertebra/utils/sync_tools.py
  - src/py/vertebra/framework/live.py
  - src/py/tests/unit/agent/test_workflow_planning.py
files:
  - src/py/vertebra/agent/workflow.py
tests:
  - src/py/tests/unit/agent/test_workflow_planning.py
estimated_loc: 130
plan_revision: 1
plan_commit: null
commit: null
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch05-agent-turn-streaming/spec.md
    title: Chapter spec, section 2.7
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Section 6, item 5 and the notification-lock correctness note
  - id: loop-rule
    resource: .agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md
    title: Loop-sharded resources
tags: [agent, workflow, persistence, free-threading, performance]
---
# Carried checkpoint and loop-safe notify

## Objective & Scope Boundary

A plan step costs two store writes and no loads. [^research] `_PlanRun` keeps the head revision and decoded checkpoint in memory, reloads only after a lost swap, and passes the committed checkpoint to `_notify`. The engine's notification lock is one lock per event loop. [^loop-rule]

In scope: `_PlanRun` and the lock attribute on `WorkflowEngine` in `workflow.py`. Steps still run one at a time after this task; t09 makes them parallel. The store module is not edited.

## Bounded Read Manifest

- Chapter spec section 2.7. [^chapter-spec]
- `workflow.py`: `WorkflowEngine.__init__`, `run_plan`, `resume_plan`, `revise_plan`, `reconcile_plan`, and all of `_PlanRun`.
- `utils/sync_tools.py`: `SyncLoopShardedResource`.
- `framework/live.py`: `LiveStateRoom.broadcast_pending` and how `state` is assigned.
- `test_workflow_planning.py`: all tests.

## Contracts & Edge Cases

`_PlanRun` state:

- `self._head: tuple[int, WorkflowPlanCheckpoint] | None = None`.
- `self._commit_lock = anyio.Lock()`. `_PlanRun` is only built inside the engine's coroutines, so the lock belongs to the running loop.

`_PlanRun` methods:

```python
async def _commit(
    self,
    run_id: str,
    build: Callable[[WorkflowPlanCheckpoint], WorkflowPlanCheckpoint | None],
    changed_outputs: Sequence[str] = (),
) -> WorkflowPlanCheckpoint | None: ...
```

- Under `_commit_lock`: take the head, loading when it is `None`. Call `build(current)`.
- `build` returning `None` abandons the commit and returns `None`.
- When the result equals `current`, return it with no write.
- Otherwise swap from the head revision. On success set the head to `(revision + 1, updated)`, call `_notify(updated)`, and return `updated`.
- On a lost swap, reload the head from the store and repeat.
- `revise_plan` and `reconcile_plan` move their load, check, and swap loops into `build` callbacks. Their `ValueError` checks run inside `build` against the current head, so they re-run after a lost swap.
- `run_plan` inserts with `expected_revision=None`. On success the head is `(1, checkpoint)`. On failure it loads, compares plans, and continues.
- `advance` reads the head instead of calling `load` each loop. `_execute`, `_get_approval`, and `_commit_outcome` take the checkpoint from the head and write through `_commit`.
- `_commit_outcome` passes a `build` that returns `None` when `current.reservations.get(step_id) != reservation`, and passes `(step_id,)` as `changed_outputs` when the outcome is `completed`.
- `_notify(checkpoint)` takes the checkpoint and performs no store call. Its timeout, shield, and logging stay.

`WorkflowEngine`:

- Replace `self._plan_notification_lock = anyio.Lock()` with `self._plan_notification_locks = SyncLoopShardedResource(anyio.Lock)`.
- `_notify` awaits `self.engine._plan_notification_locks.get()`.
- The sync variant applies because `anyio.Lock` is built without awaiting. `AsyncLoopShardedResource` is for factories that await.

| Edge case | Behavior |
| --- | --- |
| Peer writes between two of this runner's commits | One lost swap, one reload, then success. |
| Peer revises the plan while a step dispatches | The outcome commit reloads and finalizes against the revised checkpoint. |
| Reservation replaced by a peer before the outcome commit | `build` returns `None`; nothing is written. |
| `revise_plan` with a stale `expected_revision` | `ValueError("Workflow plan revision changed")`, as today. |
| `resume_plan` on a finished run | One load, no write, no notification. |
| Resolver returns `None` | No broadcast, as today. |
| Broadcast fails or times out | Logged warning; the run continues, as today. |
| Engine used from two event loops | Each loop awaits its own lock; no cross-loop wake-up. |
| Cancellation during an outcome commit | The commit runs under a shielded scope, as today. |

Repository rules: no inline `#` comments, Google-style docstrings, PEP 585/604/695 types.

## Test Matrix

Add to `test_workflow_planning.py`, using a counting wrapper around `MemoryWorkflowCheckpointStore`:

| Test | Asserts |
| --- | --- |
| `test_plan_run_loads_once_and_writes_twice_per_step` | A 20-step linear plan of side-effect-free actions makes 0 loads after the insert and at most `2 * 20 + 1` swaps. |
| `test_resume_loads_once_when_nothing_is_ready` | `resume_plan` on a completed run makes 1 load and 0 swaps. |
| `test_lost_swap_reloads_once` | A wrapper that fails the next swap once and bumps the stored revision causes exactly one extra load, and the run completes. |
| `test_live_updates_publish_committed_checkpoint_without_loading` | With a `plan_live_room` resolver, load count stays at the baseline while the room state ends `completed` with the right outputs. |
| `test_engine_notifies_from_two_event_loops` | Two threads each run `asyncio.run(engine.run_plan(...))` on one shared engine with a resolver. Both complete with no `RuntimeError`. |
| All existing tests in the file | Pass unchanged. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_workflow_planning.py src/py/tests/unit/agent/test_workflow_store.py -q
uv run --no-sync pytest src/py/tests/unit/agent/test_runtime_and_workflows.py -q -k "workflow"
uv run --no-sync ruff check src/py/vertebra/agent/workflow.py src/py/tests/unit/agent/test_workflow_planning.py
uv run --no-sync mypy src/py/vertebra/agent/workflow.py
```

Measurement: rerun the 200-step script from t07 with the counting wrapper and record loads, swaps, and wall time.

## Acceptance Criteria

- `grep -n "_plan_notification_lock\b" src/py/vertebra/agent/workflow.py` prints nothing.
- Store loads for a 200-step run fall from at least 400 to 0 after the initial insert. Swaps are at most 401.
- Before and after counts and wall time are recorded here when the task completes.
- The five new tests pass and every existing lease, reservation, and reconciliation test passes unchanged.

[^chapter-spec]: [Chapter spec](../spec.md), section 2.7.
[^research]: [Branch hot-path and naming review](../../../../../research/native-hot-paths_20261128.md), section 6 item 5 and correctness notes.
[^loop-rule]: [Hot path and async dispatch](../../../../../knowledge/patterns/python/hot-path-and-async-dispatch.md) — loop-sharded resources.

## Notes & Discoveries

- **Done.** `_PlanRun` carries `_head` and `_commit_lock`; `insert`, `_commit`, and `_swap` replace `compare_and_swap`; `revise_plan`, `reconcile_plan`, `_execute`, `_get_approval`, and `_commit_outcome` write through `_commit`; `_notify` takes the committed checkpoint and performs no load; `WorkflowEngine._plan_notification_locks` is a `SyncLoopShardedResource(anyio.Lock)`.
- **Abandon on a reloaded head.** Reservation, approval, and settle writes use `_PlanRun._against(current, build)`, which returns `None` when the head is no longer the checkpoint the decision was made from. `advance` then decides again from the reloaded head. Outcome, revise, and reconcile builds re-run against the reloaded head.
- **Read path (coordinator addition).** `SQLiteWorkflowCheckpointStore.load` is one `fetch_rows` call of a three-branch `UNION ALL` (state row, plan row, output rows), which the native client routes to a reader connection. It completes while another native client holds `BEGIN IMMEDIATE`; the pipeline form raised `OperationalError: database is locked`.
- **Plan document (coordinator addition).** Table `workflow_plans (owner_id, run_id, plan)` holds the plan document, `{"plan", "action_versions"}`. `compare_and_swap` takes `plan: bytes | None = None` after `outputs`; `None` keeps the stored plan. The plan upsert is guarded by `changes() = 1` like the output upserts. `StoredCheckpoint.plan` defaults to `b""`. `WorkflowPlanCheckpoint.to_stored` returns `(state, outputs, plan)`, and `from_stored` joins the state and plan JSON objects and decodes once with the typed decoder. `_commit` passes the plan only when `WorkflowPlanCheckpoint.revision` changes, and `insert` always passes it. Chapter spec section 2.6 and the t12 docs do not describe the `plan` argument, the third table, or the three-value `to_stored`.
- **Two SQLite libraries in one process do not lock each other.** A stdlib `sqlite3` connection holding `BEGIN IMMEDIATE` does not block the native client in the same process, because each library copy keeps its own POSIX lock table. Tests that need a competing writer open a second native `AsyncSQLiteClient`.
- **Verified.** `pytest test_workflow_planning.py test_workflow_store.py`: 42 passed (after t09). `pytest test_runtime_and_workflows.py -k workflow`: 113 passed. `ruff check` and `ruff format --check` pass on `workflow.py`, `workflow_store.py`, and both test files. `mypy` passes on `workflow.py`, `workflow_store.py`, `test_workflow_planning.py`, and `test_workflow_store.py`. `pyright` on the same four files reports 0 errors after `compare_and_swap` declares `results` before its shielded scope and `test_workflow_store.py` imports `ensure_module` from `vertebra.utils.module_loader`. `grep -n "_plan_notification_lock\b" workflow.py` prints nothing.
- **Measurement, 200-step linear plan with 4 KiB outputs on `SQLiteWorkflowCheckpointStore`** (`scratchpad/t08_measure.py`, which loads `workflow.py` and `workflow_store.py` from HEAD `dd43135e` for the before rows; load average 9 to 12; three runs each):

| Build | Loads | Swaps | Bytes written | Wall time |
| --- | --- | --- | --- | --- |
| Before | 401 | 401 | 172.29 MB | 1.53 to 2.00 s |
| Before, with a live room | 802 | 401 | 172.29 MB | 2.30 to 2.53 s |
| After | 0 | 401 | 1.24 MB (0.40 MB state, 0.82 MB outputs, 19.1 KB plan) | 0.18 to 0.45 s |
| After, with a live room | 0 | 401 | 1.24 MB | 0.20 to 0.47 s |

- `scratchpad/t07_measure.py` forwards and counts the `plan` argument; it reports the same 401 writes and 1.24 MB.
- **Two-loop notify check.** `test_engine_notifies_from_two_event_loops` also asserts that no `Workflow progress notification` warning is logged. With `SyncLoopShardedResource` replaced by one lock shared across loops (`scratchpad/shared_lock_plugin.py`), the test fails in 4 of 4 runs, each about 40 s of notification timeouts. Without the log assertion it failed in 1 of 5. With per-loop locks it passes in 0.36 s.
