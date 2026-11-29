---
type: Task
id: native-hot-paths:ch05:t01
chapter_id: ch05-agent-turn-streaming
title: Make ConfirmationGate atomic
description: Guard every ConfirmationGate ticket read and write with one thread lock so a single-use approval is consumed exactly once on free-threaded Python, and consume a tool batch all-or-nothing.
status: draft
state: completed
priority: high
verification_strategy: threaded-race-test-at-public-seam
worksheet_format: full
depends_on: []
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch05-agent-turn-streaming/spec.md
  - .agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md
  - src/py/vertebra/agent/runtime.py
  - src/py/vertebra/agent/workflow.py
  - src/py/tests/unit/agent/test_runtime_and_workflows.py
files:
  - src/py/vertebra/agent/runtime.py
tests:
  - src/py/tests/unit/agent/test_runtime_and_workflows.py
estimated_loc: 110
plan_revision: 1
plan_commit: null
commit: b45d97e1
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch05-agent-turn-streaming/spec.md
    title: Chapter spec, section 2.4
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Section 6 correctness note on ConfirmationGate
tags: [agent, confirmation-gate, free-threading, correctness]
---
# Make ConfirmationGate atomic

## Objective & Scope Boundary

`ConfirmationGate` verifies and consumes a ticket under one lock, so two threads cannot both consume one approval. [^research] The gate also consumes a batch of approvals all-or-nothing, and `AgentRuntime._confirm_step_calls` uses that.

In scope: class `ConfirmationGate` and method `AgentRuntime._confirm_step_calls` in `runtime.py`. Out of scope: every other part of `runtime.py`, `workflow.py` call sites (their single-ticket calls stay valid), and `framework/realtime_auth.py` (ch08).

## Bounded Read Manifest

- Chapter spec section 2.4. [^chapter-spec]
- `runtime.py`: `ConfirmationTicket`, `ConfirmationGate` (all methods), `AgentRuntime._confirm_step_calls`, `AgentRuntime._pending_ticket`.
- `workflow.py`: `_PlanRun._can_advance`, `_PlanRun._execute`, `_PlanRun._get_approval`, to confirm which gate methods other callers use.
- `test_runtime_and_workflows.py`: every test whose name contains `confirmation`.

## Symbol & Signature Contracts

New attribute: `self._lock = threading.Lock()` in `ConfirmationGate.__init__`.

New public method:

```python
def consume_call_approvals(
    self,
    approvals: Sequence[tuple[str, str, Mapping[str, Any], tuple[str, str, str] | None]],
    *,
    owner_id: str | None = None,
) -> bool:
```

Each tuple is `(token, tool_name, arguments, scope)`. It returns `True` and marks every ticket `consumed` only when every tuple passes the `can_consume_call_approval` rules and all tokens are distinct. Otherwise it returns `False` and changes nothing. An empty sequence returns `True`.

Unchanged public signatures: `request_confirmation`, `approve`, `reject`, `is_approved`, `consume`, `can_consume_call_approval`, `consume_call_approval`, `get_ticket`, `arguments_equal`.

Structure:

- Each public method takes `self._lock` once for the whole call.
- Move the current bodies into private helpers that assume the lock is held: `_approved_locked`, `_call_approval_locked`, plus the existing `_refresh_ticket` and `_prune_inactive`. No helper acquires the lock.
- `consume` calls `_approved_locked` then writes `consumed` inside the same acquisition. `consume_call_approval` does the same with `_call_approval_locked`.
- `request_confirmation` and the `target` branch of `approve` run `deepcopy` before taking the lock.
- `get_ticket` returns the frozen ticket struct; no copy is needed.
- `_confirm_step_calls` keeps its matching loop on `can_consume_call_approval`, then replaces the per-token consume loop with one `consume_call_approvals` call. When that call returns `False`, the first matched call becomes `missing`, and the retained approvals are the matched tokens, as today.

Repository rules: no inline `#` comments, Google-style docstrings, PEP 585/604/695 types.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| Two threads call `consume` on one approved token | Exactly one returns `True`. |
| Two threads call `consume_call_approval` on one token | Exactly one returns `True`. |
| `approve` races `reject` on a pending ticket | Exactly one returns `True`; the ticket status matches the winner. |
| `request_confirmation` at capacity from many threads | Ticket count never exceeds `max_tickets`; extra callers raise `ConfirmationCapacityError`. |
| Batch with one stale token | `consume_call_approvals` returns `False`; no ticket changes status. |
| Batch with a repeated token | Returns `False`. |
| `arguments_equal` invoking a user `__eq__` | Runs under the lock; it must not call the gate. Document this in the method docstring. |
| Injected `clock` | Called under the lock; unchanged values. |

## Public-Seam Test Blueprint

Add to `test_runtime_and_workflows.py`, next to the existing gate tests:

1. `test_confirmation_gate_consumes_each_approval_once_across_threads` — parametrize over `consume` and `consume_call_approval`. Issue 200 approved tickets. Eight threads released by a `threading.Barrier` each try every token. Assert each token has exactly one `True`.
2. `test_confirmation_gate_capacity_holds_across_threads` — `max_tickets=50`, eight threads each request 50 tickets. Assert 50 succeed in total and the rest raise `ConfirmationCapacityError`.
3. `test_confirmation_gate_batch_consume_is_all_or_nothing` — approve two tickets, consume one alone, then batch both. Assert `False` and the untouched ticket is still `approved`. Then batch two fresh approvals and assert both are `consumed`.
4. Existing tests `test_multi_call_step_preserves_approved_ticket_when_sibling_call_blocks`, `test_agent_runtime_single_use_confirmation_rejects_replay`, and all `test_confirmation_gate_*` tests pass unchanged.

The threaded tests are real races only on 3.14t and 3.15t. They must also pass on GIL builds.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_runtime_and_workflows.py -q -k "confirmation"
uv run --no-sync pytest src/py/tests/unit/agent/test_workflow_planning.py -q
uv run --no-sync ruff check src/py/vertebra/agent/runtime.py src/py/tests/unit/agent/test_runtime_and_workflows.py
uv run --no-sync mypy src/py/vertebra/agent/runtime.py
```

When a free-threaded environment exists at `.venv-ft` (built by `make bench-ft`), also run:

```bash
.venv-ft/bin/python -m pytest src/py/tests/unit/agent/test_runtime_and_workflows.py -q -k "confirmation_gate"
```

## Acceptance Criteria

- No method of `ConfirmationGate` reads or writes `_tickets` or `_wildcard_payload_tokens` outside `self._lock`.
- No code path acquires `self._lock` twice.
- The three new tests pass, and every existing confirmation and workflow-planning test passes unchanged.
- This is a correctness fix, not a hot path. Record the uncontended cost of `consume` before and after with `python -m timeit` in Notes & Discoveries for reference.

## Notes & Discoveries

- Uncontended cost on the GIL build in `.venv` (`python -m timeit -n 200000 -r 5`, best of 5). `approve(target=...)` plus `consume` on one token: 4.53 usec before, 4.83 usec after. `consume` on an already-consumed token: 265 nsec before, 394 nsec after.
- The capacity check shared by `request_confirmation` and the `target` branch of `approve` lives in one private helper, `_reserve_slot_locked`, which assumes the lock is held.
- `consume_call_approvals` may still move a stale ticket to `expired` while it verifies a batch that then fails. No ticket is marked `consumed` in that case.
- `.venv-ft` is absent, so the 3.14t and 3.15t run of the gate tests is pending. Run `.venv-ft/bin/python -m pytest src/py/tests/unit/agent/test_runtime_and_workflows.py -q -k "confirmation_gate"` once `make bench-ft` builds it.
- `test_confirmation_gate_single_use_holds_under_thread_stress` covers the GIL build. It sets `sys.setswitchinterval(1e-6)` through the `forced_thread_switches` fixture, releases eight threads on every one of 300 approved tickets through a barrier, and asserts one win per ticket for `consume`, `consume_call_approval`, and `consume_call_approvals`. It passes in 0.85 s.
- The stress loop catches the unlocked gate. Run against `ConfirmationGate` from HEAD `dd43135e` (`scratchpad/t01_stress_check.py`, five runs of 300 tickets), it double-consumes 41 to 72 tickets per run with `consume` and 52 to 110 with `consume_call_approval`. The current gate double-consumes none. At the default 5 ms switch interval neither gate double-consumes, which is why the earlier threaded tests could not tell them apart on a GIL build.

[^chapter-spec]: [Chapter spec](../spec.md), section 2.4.
[^research]: [Branch hot-path and naming review](../../../../../research/native-hot-paths_20261128.md), section 6 correctness notes.
