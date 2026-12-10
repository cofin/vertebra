---
type: Task
id: "ch05-dead-code-deslop-and-hygiene:t06"
chapter_id: ch05-dead-code-deslop-and-hygiene
title: "Replace QueueService getattr probes with capability protocols and fold helpers"
description: "Use runtime-checkable queue capability protocols instead of getattr probing in QueueService and fold its three single-class private helpers."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/framework/queues/base.py:476-550"
  - "src/py/vertebra/framework/queues/service.py:520-695"
  - "src/py/vertebra/framework/queues/service.py:1003-1193"
  - "src/py/vertebra/framework/queues/service.py:1298-1366"
  - "src/py/vertebra/framework/queues/service.py:1535-1642"
  - "src/py/tests/unit/framework/test_queue_task_api_and_di.py:470-510"
files:
  - src/py/vertebra/framework/queues/service.py
tests:
  - src/py/tests/unit/framework/test_queue_task_api_and_di.py
  - src/py/tests/unit/framework/test_queue_introspection_events_and_background.py
estimated_loc: 140
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-queue-base
    resource: src/py/vertebra/framework/queues/base.py
    title: "Runtime-checkable queue backend capability protocols"
  - id: src-queue-service
    resource: src/py/vertebra/framework/queues/service.py
    title: "QueueService task lifecycle and identity coordination"
tags:
  - deslop
  - python
  - queues
completed_at: 2026-12-09T23:43:58Z
blocked_reason: null
---

# Task t06: Deslop QueueService Capability Probing and Helpers

## Objective & Scope Boundary

Eliminate internal `getattr` probing across `QueueService` [^src-queue-service] by dispatching through the `@runtime_checkable` protocols already exported in `base.py` [^src-queue-base], and fold the three module-level single-class helper functions onto `QueueService`. Do not change public `QueueService` signatures or drop sync-only external store fallbacks.

## Bounded Read Manifest

- `src/py/vertebra/framework/queues/base.py:476-550` — `QueueIntrospectionCapable`, `QueueControlCapable`, `QueuePurgeCapable`, and `QueueIdentityCapable`.
- `src/py/vertebra/framework/queues/service.py:520-695` — `get_task`, `list_tasks`, `get_statistics`, `cancel_task`, `retry_task`, and `purge_terminal`.
- `src/py/vertebra/framework/queues/service.py:1003-1193` — identity reservation, rollback, terminal reset, and `_create_execution_context`.
- `src/py/vertebra/framework/queues/service.py:1298-1366` — `_settle_job_cancelled` and `_persist_result`.
- `src/py/vertebra/framework/queues/service.py:1535-1642` — standalone `_build_payload_signature`, `_coerce_task_record`, and `_coerce_statistics`.
- `src/py/tests/unit/framework/test_queue_task_api_and_di.py:470-510` — capability protocol conformance assertions.

## Contracts & Edge Cases

- Replace `getattr(self._backend, ...)` probes in `get_task`, `list_tasks`, and `get_statistics` (lines 524–595) with `isinstance(self._backend, QueueIntrospectionCapable)`.
- Replace `getattr(self._backend, "cancel_task" | "retry_task", None)` in `cancel_task` (line 621), `retry_task` (line 637), and `_settle_job_cancelled` (line 1304) with `isinstance(self._backend, QueueControlCapable)`.
- Replace `getattr(self._backend, "purge_terminal", None)` (line 690) with `isinstance(self._backend, QueuePurgeCapable)`.
- Replace `getattr(self._backend, "reserve_identity" | "reset_identity", None)` in `_reserve_identity_async` (line 1056) and `_reset_backend_identity_async` (line 1158) with `isinstance(self._backend, QueueIdentityCapable)`. Keep optional external `release_identity` and sync store fallbacks only when `not isinstance(self._backend, QueueIdentityCapable)` so third-party minimal backends still work.
- For `claim_id` in `_create_execution_context` (line 1182), define a `@runtime_checkable` private `_ClaimIdCapable(Protocol)` exposing `@property def claim_id(self) -> str | None: ...` and check `isinstance(self._backend, _ClaimIdCapable)`.
- Fold `_build_payload_signature`, `_coerce_task_record`, and `_coerce_statistics` onto `QueueService` as `@staticmethod` methods below public methods and update all internal call sites (lines 528, 583, 595, 800, 828).
- Keep zero inline `#` comments in edited Python files.

## Test Matrix

| Case | File | Observable Assertion |
| :--- | :--- | :--- |
| Protocol-backed identity and control dispatch | `src/py/tests/unit/framework/test_queue_task_api_and_di.py` | Uniqueness reservation, reset on terminal state, cancellation, and retry work on `MemoryQueueBackend` and `SQLiteQueueBackend`. |
| Introspection, purge, and minimal backend fallback | `src/py/tests/unit/framework/test_queue_introspection_events_and_background.py` | `get_task`, `list_tasks`, `get_statistics`, and `purge_terminal` work on capable backends and fall back safely on a minimal `QueueBackend` stub. |

## Verification

Run focused queue unit tests and static checks:

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_queue_task_api_and_di.py src/py/tests/unit/framework/test_queue_introspection_events_and_background.py src/py/tests/unit/framework/test_queue_backends_and_channels.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/framework/queues/service.py src/py/tests/unit/framework/test_queue_task_api_and_di.py src/py/tests/unit/framework/test_queue_introspection_events_and_background.py
uv run --no-sync mypy src/py/vertebra/framework/queues/service.py
uv run --no-sync pyright src/py/vertebra/framework/queues/service.py
```

## Acceptance Criteria

- [ ] `QueueService` uses `QueueIntrospectionCapable`, `QueueControlCapable`, `QueuePurgeCapable`, and `QueueIdentityCapable` instead of internal `getattr` probing.
- [ ] `_build_payload_signature`, `_coerce_task_record`, and `_coerce_statistics` live on `QueueService` as `@staticmethod` methods.
- [ ] Focused `pytest`, `ruff`, `mypy`, and `pyright` commands exit `0`.

[^src-queue-base]: `src/py/vertebra/framework/queues/base.py` — Runtime-checkable queue backend capability protocols.
[^src-queue-service]: `src/py/vertebra/framework/queues/service.py` — QueueService task lifecycle and identity coordination.
