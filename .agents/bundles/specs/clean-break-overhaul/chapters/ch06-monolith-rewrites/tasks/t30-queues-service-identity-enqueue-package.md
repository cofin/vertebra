---
type: Task
id: "ch06:t30"
chapter_id: ch06-monolith-rewrites
title: "Convert framework/queues/service.py into service/{__init__,identity,enqueue,core}.py"
description: "Convert framework/queues/service.py into a same-name package extracting idempotency/identity reservation and envelope/enqueue helpers into dedicated submodules, and retargeting test_queue_plugin.py import_string monkeypatches to queues.service.enqueue."
worksheet_format: compact
status: stable
state: completed
priority: medium
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/framework/queues/service.py:70-120"
  - "src/py/vertebra/framework/queues/service.py:784-1185"
  - "src/py/vertebra/framework/queues/service.py:1494-1526"
  - "src/py/tests/unit/framework/test_queue_plugin.py:258-334"
files:
  - src/py/vertebra/framework/queues/service.py
  - src/py/vertebra/framework/queues/service/__init__.py
  - src/py/vertebra/framework/queues/service/identity.py
  - src/py/vertebra/framework/queues/service/enqueue.py
  - src/py/vertebra/framework/queues/service/core.py
tests:
  - src/py/tests/unit/framework/test_queue_plugin.py
  - src/py/tests/unit/framework/test_queue_task_api_and_di.py
  - src/py/tests/unit/framework/test_queue_worker_and_scheduler.py
estimated_loc: 245
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: f54331af
sources:
  - id: queues-service
    resource: "repo:src/py/vertebra/framework/queues/service.py::QueueService"
    title: "Distributed queue service monolith"
tags:
  - refactoring
  - python
  - queues
  - modularity
---

# Task ch06:t30 — Convert framework/queues/service.py into service/{__init__,identity,enqueue,core}.py

## Objective & Scope Boundary

Convert `src/py/vertebra/framework/queues/service.py` into a same-name package `src/py/vertebra/framework/queues/service/` so all 12 production callers continue importing `QueueService` from `vertebra.framework.queues.service` unchanged[^queues-service]. Extract identity/uniqueness tracking into `identity.py`, envelope preparation and enqueue/backend-building orchestration into `enqueue.py`, retarget `test_queue_plugin.py`'s `import_string` monkeypatches to `queues.service.enqueue`, place `QueueService` in `core.py` (with execution and query/DLQ extraction in `ch06:t31`), and delete `service.py`.

## Bounded Read Manifest

- `src/py/vertebra/framework/queues/service.py:70-120` — `__all__`, `_ClaimIdCapable`, and `QueueService.__slots__`.
- `src/py/vertebra/framework/queues/service.py:784-1185` — `_prepare_envelope`, `_enqueue_sync_with_options`, `_enqueue_with_options`, and all identity reservation/rollback/release helpers.
- `src/py/vertebra/framework/queues/service.py:1494-1526` — `_build_backend` (calling `import_string`) and `_build_payload_signature`.
- `src/py/tests/unit/framework/test_queue_plugin.py:258-334` — `monkeypatch.setattr(queues_service, "import_string", _recording_import)` backend resolution tests.

## Contracts & Edge Cases

- `src/py/vertebra/framework/queues/service/identity.py`:
  - Own `_ClaimIdCapable` and typed identity/idempotency helpers operating on `service: QueueService` (`check_local_identity_sync`, `reserve_identity_sync`, `reserve_identity_async`, `resolve_existing_owner_sync`, `resolve_existing_owner_async`, `rollback_reservation_sync`, `rollback_reservation_async`, `record_identity_sync`, `release_terminal_identity`, `reset_backend_identity_async`, `build_payload_signature`).
- `src/py/vertebra/framework/queues/service/enqueue.py`:
  - Own `prepare_envelope`, `enqueue_sync_with_options`, `enqueue_with_options`, and `build_backend` (calling `import_string`).
- `src/py/vertebra/framework/queues/service/core.py`:
  - Own `QueueService` with explicit `__slots__`, delegating identity, enqueue, and `_build_backend` helpers while retaining execution and query/DLQ logic until `ch06:t31`.
- `src/py/vertebra/framework/queues/service/__init__.py`:
  - Export `__all__ = ("QueueService",)`.
- Update `src/py/tests/unit/framework/test_queue_plugin.py:266,320`: retarget `monkeypatch.setattr(queues_service, "import_string", _recording_import)` to `vertebra.framework.queues.service.enqueue`.
- Delete `src/py/vertebra/framework/queues/service.py`. Zero inline `#` comments.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| Queue plugin, task API, DI, and scheduler suites | Run `test_queue_plugin.py`, `test_queue_task_api_and_di.py`, and `test_queue_worker_and_scheduler.py` | All backend resolution, task, DI, and scheduler tests pass |
| Static checks | Run `ruff check`, `mypy`, and `pyright` on `framework/queues/service/` | Zero errors |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/queues/service/ src/py/tests/unit/framework/test_queue_plugin.py
uv run --no-sync mypy src/py/vertebra/framework/queues/service/
uv run --no-sync pyright src/py/vertebra/framework/queues/service/
uv run --no-sync pytest src/py/tests/unit/framework/test_queue_plugin.py src/py/tests/unit/framework/test_queue_task_api_and_di.py src/py/tests/unit/framework/test_queue_worker_and_scheduler.py -q --tb=short
```

## Acceptance Criteria

- `framework/queues/service.py` is deleted and replaced by `framework/queues/service/{__init__,identity,enqueue,core}.py`.
- All 12 production callers resolve `QueueService` without edits, and `src/py/tests/unit/framework/test_queue_plugin.py` (lines 266 and 320) patches `queues.service.enqueue.import_string`.
- All static checks and queue test suites pass.

Pass the task name to SQL identity reservation. Release a failed enqueue only when the reservation still belongs to the same job.
