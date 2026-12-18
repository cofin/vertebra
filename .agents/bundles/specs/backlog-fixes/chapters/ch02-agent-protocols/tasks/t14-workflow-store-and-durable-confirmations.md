---
type: Task
id: "ch02:t14"
chapter_id: ch02-agent-protocols
title: "Fix SQLiteWorkflowCheckpointStore locking/retention and add durable confirmation store (#545)"
description: "Guard SQLiteWorkflowCheckpointStore _schema_ready under lock, add list/delete/retention operations, and add durable shared ticket store support to ConfirmationGate."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/agent/workflow_store.py:80-234"
  - "src/py/vertebra/agent/confirmation.py:61-235"
  - "src/py/tests/unit/agent/test_workflow_store.py::test_sqlite_store_reuses_one_client"
  - "src/py/tests/unit/agent/test_confirmation.py::test_confirmation_gate_pause_and_approval"
files:
  - src/py/vertebra/agent/workflow_store.py
  - src/py/vertebra/agent/confirmation.py
tests:
  - src/py/tests/unit/agent/test_workflow_store.py
  - src/py/tests/unit/agent/test_confirmation.py
estimated_loc: 190
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: workflow-store
    resource: repo:src/py/vertebra/agent/workflow_store.py::SQLiteWorkflowCheckpointStore
    title: "Workflow checkpoint storage protocol and SQLite store"
  - id: confirmation-gate
    resource: repo:src/py/vertebra/agent/confirmation.py::ConfirmationGate
    title: "ConfirmationGate ticket issuance and consumption"
tags:
  - workflow
  - sqlite
  - confirmation
completed_at: 2026-12-16T00:55:30Z
blocked_reason: null
---

# Task ch02:t14 — Fix SQLiteWorkflowCheckpointStore locking/retention and add durable confirmation store (#545)

## Objective & Scope Boundary

Fix `_schema_ready` race and `aclose()` lifecycle in `SQLiteWorkflowCheckpointStore`[^workflow-store], add `list_runs`, `delete`, and `prune_expired` retention operations to `WorkflowCheckpointStore` / `MemoryWorkflowCheckpointStore` / `SQLiteWorkflowCheckpointStore`, and add an optional shared/durable `ConfirmationStore` (with `SyncCacheStore` and SQLite backing) to `ConfirmationGate`[^confirmation-gate]. Covers the store and confirmation portion of GitHub issue `#545`.

## Bounded Read Manifest

- `src/py/vertebra/agent/workflow_store.py:80-234` (`WorkflowCheckpointStore`, `MemoryWorkflowCheckpointStore`, `SQLiteWorkflowCheckpointStore`)
- `src/py/vertebra/agent/confirmation.py:61-235` (`ConfirmationGate`)
- `src/py/tests/unit/agent/test_workflow_store.py::test_sqlite_store_reuses_one_client`
- `src/py/tests/unit/agent/test_confirmation.py::test_confirmation_gate_pause_and_approval`

## Contracts & Edge Cases

- In `workflow_store.py`:
  - Guard schema creation with an `anyio.Lock` (`self._init_lock`) inside `_ready_client()` so concurrent initial `load`/`compare_and_swap` calls execute `execute_script(_SCHEMA)` at most once. Track in-flight operations or drain cleanly in `aclose()`.
  - Add `updated_at_ms` / `expires_at_ms` metadata support (auto-migrating existing tables safely via `ALTER TABLE` / separate metadata or `IF NOT EXISTS` columns) plus `delete(owner_id, run_id) -> bool`, `list_runs(owner_id, *, limit=100) -> tuple[str, ...]`, and `prune_expired(*, max_age_seconds: float, now_ms: int | None = None) -> int` on both `MemoryWorkflowCheckpointStore` and `SQLiteWorkflowCheckpointStore` (and optional protocol defaults / methods).
- In `confirmation.py`:
  - Define a lightweight `ConfirmationTicketStore` protocol (`put(token, record, ttl_seconds)`, `get(token)`, `claim_consumed(token, ttl_seconds) -> bool`, `delete(token)`) and a `CacheConfirmationStore` over `SyncCacheStore` using `key_prefix="vtb:confirm:"` with `ttl_seconds` and `SyncCacheStore.add(f"{token}:consumed", b"1", ttl=ttl_seconds)` as the atomic single-use consumption gate (no `compare_and_replace`, no `getdel`/`pop`, no `getattr` probing). Add `ConfirmationGate(..., store: ConfirmationTicketStore | None = None)`.
  - Persist a `wildcard_payload: bool` flag in the serialized ticket record stored by `ConfirmationTicketStore` so wildcard-payload approvals survive across workers and restarts without relying on process-local `_wildcard_payload_tokens`.
  - When `store` is supplied, `request_confirmation`, `approve`, `reject`, `get_ticket`, `consume`, `consume_call_approval`, and `consume_call_approvals` persist and read ticket records (including `wildcard_payload`) from `store`. Enforce single-use consumption via `store.claim_consumed(...)` before updating or deleting the ticket record so tickets work across workers and restarts.

## Test Matrix

- Extend `src/py/tests/unit/agent/test_workflow_store.py`:
  - Concurrent initial `load`/`compare_and_swap` calls initialize `_SCHEMA` once without errors.
  - `list_runs`, `delete`, and `prune_expired` isolate by `owner_id` and remove expired runs and step outputs.
- Extend `src/py/tests/unit/agent/test_confirmation.py`:
  - Two `ConfirmationGate` instances backed by one `CacheConfirmationStore(SyncCacheStore("memory://"))` share pending tickets (including wildcard-payload approvals) across instances, approve on gate B, and allow single-use `consume_call_approval` once across both gates via atomic `add` claims.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/workflow_store.py src/py/vertebra/agent/confirmation.py src/py/tests/unit/agent/test_workflow_store.py src/py/tests/unit/agent/test_confirmation.py && uv run --no-sync mypy src/py/vertebra/agent/workflow_store.py src/py/vertebra/agent/confirmation.py src/py/tests/unit/agent/test_workflow_store.py src/py/tests/unit/agent/test_confirmation.py && uv run --no-sync pytest src/py/tests/unit/agent/test_workflow_store.py src/py/tests/unit/agent/test_confirmation.py -q --tb=short
```

## Acceptance Criteria

- `SQLiteWorkflowCheckpointStore` initializes schema safely under concurrency and supports `list_runs`, `delete`, and `prune_expired`.
- `ConfirmationGate` supports shared/durable `ConfirmationTicketStore` persistence with atomic single-use consumption.
- `ruff`, `mypy`, `test_workflow_store.py`, and `test_confirmation.py` pass with zero errors.
