---
type: Task
id: native-hot-paths:ch05:t09
chapter_id: ch05-agent-turn-streaming
title: Parallel ready steps
description: Reserve every ready workflow step in one store write and dispatch them concurrently, keeping the lease, reservation, approval, and reconciliation rules.
status: draft
state: completed
priority: high
verification_strategy: engine-seam-concurrency-tests-plus-wall-time
worksheet_format: full
depends_on: ["native-hot-paths:ch05:t08"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch05-agent-turn-streaming/spec.md
  - src/py/vertebra/agent/workflow.py
  - src/py/vertebra/agent/runtime.py
  - src/py/vertebra/agent/core/context.py
  - src/py/vertebra/agent/core/schema.py
  - src/py/tests/unit/agent/test_workflow_planning.py
  - src/py/tests/unit/agent/test_runtime_and_workflows.py
files:
  - src/py/vertebra/agent/workflow.py
tests:
  - src/py/tests/unit/agent/test_workflow_planning.py
estimated_loc: 190
plan_revision: 1
plan_commit: null
commit: 86c4f6f8
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch05-agent-turn-streaming/spec.md
    title: Chapter spec, section 2.7
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Section 6, item 4
tags: [agent, workflow, concurrency, performance]
---
# Parallel ready steps

## Objective & Scope Boundary

Steps that are ready in the same round run at the same time. [^research] The runner prepares them in plan order, writes all their reservations in one commit, then dispatches them in one task group. Lease, reservation, approval, cancellation, and reconciliation behavior is unchanged per step.

In scope: `_PlanRun.advance`, `_execute`, `_get_approval`, and `WorkflowEngine.__init__` in `workflow.py`. Out of scope: `_dispatch`, `_invoke_tool`, `finalize`, `settle`, `_execute_waves`, the store, and `ConfirmationGate`.

## Bounded Read Manifest

- Chapter spec section 2.7. [^chapter-spec]
- `workflow.py`: `WorkflowReservation`, `WorkflowEngine.__init__`, all of `_PlanRun`, `_active_dispatch`, `_dispatch_lease_expired`, `_ordered`.
- `runtime.py`: `ConfirmationGate.get_ticket`, `can_consume_call_approval`, `consume_call_approval`, `request_confirmation`, `reject`.
- `core/context.py`: `CancellationToken.raise_if_cancelled`. `core/schema.py`: `Tool.authorize`, `Tool.call`, `timeout_seconds`, `requires_confirmation`.
- `test_workflow_planning.py`: every test; they define the semantics this task must keep.
- `test_runtime_and_workflows.py`: workflow tests only.

## Symbol & Signature Contracts

Public:

```python
class WorkflowEngine:
    def __init__(
        self,
        *,
        telemetry: AgentTelemetryRecorder | None = None,
        live_room: LiveStateRoom | None = None,
        plan_live_room: Callable[[str, str], LiveStateRoom | None] | None = None,
        max_concurrent_steps: int = 16,
    ) -> None: ...
```

`max_concurrent_steps < 1` raises `ValueError`. It caps how many steps one round reserves. It does not affect `run` or `resume_run`.

Module-private:

```python
class _PreparedStep(msgspec.Struct, frozen=True, kw_only=True):
    step: WorkflowPlanStep
    tool: Tool
    arguments: dict[str, Any]
    key: str
    context: AgentContext
    ambiguous_on_failure: bool
    timeout: float
    reservation: WorkflowReservation | None
    confirmation_token: str | None = None
    proposed_token: str | None = None
    failure: str | None = None

async def _prepare(self, current: WorkflowPlanCheckpoint, step: WorkflowPlanStep) -> _PreparedStep: ...
async def _run_prepared(self, run_id: str, prepared: _PreparedStep) -> None: ...
```

`_PreparedStep` keeps garbage-collector tracking on because it references `Tool` and `AgentContext`.

`_prepare` does what the first half of `_execute` and all of `_get_approval` do today, with no store write:

- Visibility and version checks, binding resolution, idempotency key, `AgentContext` for the call, `await action.tool.authorize(...)`, and the timeout check.
- No approval needed: a `running` reservation with a new `attempt_id` and `lease_expires_at = time.time() + timeout + _RECONCILIATION_GRACE_SECONDS`.
- Existing ticket rejected: `reservation=None`, `failure="Approval rejected"`.
- Existing ticket consumable: a `running` reservation plus `confirmation_token`.
- Otherwise: request a ticket and return an `approval_required` reservation with `proposed_token` set.

`advance` round:

1. Read the head. Compute `ready` as today and take the first `max_concurrent_steps`.
2. No ready step: settle through `_commit` and return, as today.
3. Prepare each ready step in plan order. If one raises, keep the steps prepared so far and remember the exception.
4. Register every `running` attempt id in `_ACTIVE_DISPATCHES` through a `contextlib.ExitStack` of `_active_dispatch` contexts.
5. One `_commit` whose `build` applies every prepared result to the current checkpoint: `_reserve` for reservations, `finalize(..., outcome="failed", error=...)` for failures. `build` returns `None` when, in the checkpoint it receives, any prepared step is no longer ready, its plan step differs, or its recorded action version differs.
6. Commit abandoned: reject every `proposed_token` with `gate.reject(token, owner_id=self.owner_id)`, close the stack, and start the next round.
7. Commit applied: open one `anyio.create_task_group()` and start `_run_prepared` for each `running` step. Each child unregisters its own attempt id when it ends.
8. After the group exits, re-raise the remembered exception if there is one. Otherwise start the next round.

`_run_prepared`:

- With a `confirmation_token`, call `gate.consume_call_approval(...)` with scope `("workflow", run_id, key)`. On `False`, commit `not_applied` and return.
- Then `await self._dispatch(...)` with the prepared values.

Repository rules: no inline `#` comments, Google-style docstrings, PEP 585/604/695 types.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| Ten independent ready steps | One reservation commit, ten concurrent dispatches, ten outcome commits. |
| More ready steps than `max_concurrent_steps` | The rest are reserved in later rounds; no lease starts before its dispatch. |
| One step fails | Its dependents are skipped by `settle`; siblings finish normally. |
| One side-effecting step raises | That step is `uncertain`; siblings are unaffected. |
| Caller or token cancellation mid-round | Every in-flight step commits `uncertain` or `not_applied` under a shield; the cancellation propagates, not an exception group. |
| Step needs approval, siblings do not | The approval reservation is written in the same commit; siblings dispatch; the run returns `approval_required`. |
| Approval rejected | The step is finalized `failed` in the round's commit. |
| Preparing step B raises after step A prepared | A is reserved and dispatched; the error from B is raised after A finishes. |
| Peer reserved one of the ready steps first | `build` returns `None`; proposed tickets are rejected; the next round recomputes. |
| Peer revised the plan between prepare and commit | Same as above. |
| Peer calls `resume_plan` while steps run | It sees `running` reservations and returns without dispatching. |
| `reconcile_plan` on a running step in this process | Still refused while the attempt id is registered. |
| Two siblings write the same binding source | Not possible; bindings read only completed dependencies. |

Dispatch-phase failures are caught inside `_dispatch`. Only cancellation leaves the task group. If any other exception does escape a child, re-raise the first member instead of the group.

## Public-Seam Test Blueprint

Add to `test_workflow_planning.py`:

1. `test_ready_steps_dispatch_concurrently` — ten independent side-effect-free steps each `await anyio.sleep(0.02)` and record entry. Assert all ten entered before any finished, the result is `completed`, and wall time is under 0.15 s.
2. `test_ready_steps_share_one_reservation_write` — with the counting store from t08, the same plan makes 0 loads and at most 12 swaps in total: the insert, one reservation write, and ten outcome writes.
3. `test_round_size_is_capped_and_leases_start_at_reservation` — `max_concurrent_steps=2` with five blocked steps. While two are running, a peer `resume_plan` sees exactly two reservations, both with unexpired leases.
4. `test_diamond_plan_runs_fan_out_in_parallel_and_joins` — `a` then `b` and `c` in parallel then `d` bound to both outputs. Assert order constraints and the final output.
5. `test_failed_sibling_does_not_stop_parallel_steps` — one of three siblings raises. Assert status `failed`, two outputs present, and the dependent of the failed step skipped.
6. `test_approval_step_does_not_block_ready_siblings` — one confirmation-gated step and two free steps. Assert `approval_required`, both free outputs present, and the gated tool not called.
7. `test_cancellation_marks_every_running_sibling` — two approved side-effecting steps sleeping forever, then cancel the token. Assert both reservations are `uncertain` and the run needs reconciliation.
8. `test_prepare_error_surfaces_after_earlier_steps_finish` — the second ready step references an action whose version changed. Assert the first step's output is stored and `ValueError` is raised.
9. `test_max_concurrent_steps_must_be_positive` — `WorkflowEngine(max_concurrent_steps=0)` raises `ValueError`.
10. Every existing test in the file passes unchanged, including the lease, revision, cancellation, live-update, recovery, and shared-gate tests.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_workflow_planning.py src/py/tests/unit/agent/test_workflow_store.py -q
uv run --no-sync pytest src/py/tests/unit/agent/test_runtime_and_workflows.py -q -k "workflow"
uv run --no-sync ruff check src/py/vertebra/agent/workflow.py src/py/tests/unit/agent/test_workflow_planning.py
uv run --no-sync mypy src/py/vertebra/agent/workflow.py
```

Measurement script, before and after: ten independent steps that each sleep 20 ms, on `MemoryWorkflowCheckpointStore`, timed with `time.perf_counter` over five runs.

## Acceptance Criteria

- Median wall time for the ten-step plan is at most 80 ms. The brief measured 215 ms.
- The ten steps cost one reservation write and ten outcome writes.
- Before and after timings are recorded under Notes & Discoveries.
- The nine new tests pass and every existing test in `test_workflow_planning.py` passes unchanged.

## Notes & Discoveries

- **Done.** `WorkflowEngine(max_concurrent_steps=16)` validates the cap. `_PlanRun.advance` prepares up to the cap through `_prepare`, then `_run_round` writes every prepared result in one `_commit` and dispatches the running steps through `_run_prepared`. `_execute`, `_get_approval`, `_reserve`, and `_active_dispatch` are removed.
- **Round commit abandons on a reloaded head.** The reservation `build` goes through `_PlanRun._against`, as the t08 reservation writes do. It abandons whenever the head is not the checkpoint the round was prepared from, which covers a peer reservation, a peer revision, and a changed action version. Proposed tickets are then rejected and the next round decides again.
- **Attempt registration.** `_run_round` adds every running attempt id to `_ACTIVE_DISPATCHES` before the write. Each `_run_prepared` discards its own id when it ends, and `_run_round` discards the rest in `finally`. Plain set updates under `_ACTIVE_DISPATCH_LOCK` replace the `ExitStack` of `_active_dispatch` contexts.
- **One running step skips the task group.** A round with one running step awaits `_run_prepared` directly, so a linear plan creates no task per step. Several running steps share one task group. A `BaseExceptionGroup` from that group is re-raised as its cancellation member when it has one, else its first member, by `_first_failure`.
- **Ticket rejection.** Proposed tickets are rejected when the round commit is abandoned or when preparing a later step is cancelled. They are not rejected when the commit itself raises, because the write may have applied.
- **Timeout check order.** `_prepare` checks the action timeout before it resolves approval, so an invalid timeout raises before a ticket is requested.
- **Blueprint test 3.** A peer `resume_plan` would reserve and dispatch the three unreserved steps, so the test reads the stored checkpoint through `store.load` and `WorkflowPlanCheckpoint.from_stored` instead. It also asserts that at most two steps ever run at once.
- **Verified.** `pytest test_workflow_planning.py test_workflow_store.py`: 42 passed; the planning file passed 5 of 5 repeated runs. `pytest test_runtime_and_workflows.py -k workflow`: 113 passed. `ruff check`, `ruff format --check`, `mypy`, and `pyright` pass on `workflow.py` and `test_workflow_planning.py`.
- **Measurement** (`scratchpad/t09_measure.py`: ten independent steps that each sleep 20 ms on `MemoryWorkflowCheckpointStore`, five runs, two rounds, load average 9 to 11). Before, HEAD `dd43135e`: median 224.1 ms and 222.7 ms. After: median 23.1 ms and 23.0 ms. `test_ready_steps_share_one_reservation_write` shows 12 swaps: the insert, one reservation write, and ten outcome writes.

[^chapter-spec]: [Chapter spec](../spec.md), section 2.7.
[^research]: [Branch hot-path and naming review](../../../../../research/native-hot-paths_20261128.md), section 6 item 4.
