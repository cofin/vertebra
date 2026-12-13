---
type: Task
id: "ch06:t31"
chapter_id: ch06-monolith-rewrites
title: "Extract framework/queues/service/{execution,queries}.py from service/core.py"
description: "Extract task execution, DI resolution, cancellation, result persistence into execution.py and task/result/DLQ/statistics coercion and introspection helpers into queries.py."
worksheet_format: compact
status: stable
state: completed
priority: medium
verification_strategy: characterization
depends_on:
  - "ch06:t30"
read_set:
  - "src/py/vertebra/framework/queues/service/core.py::QueueService"
files:
  - src/py/vertebra/framework/queues/service/core.py
  - src/py/vertebra/framework/queues/service/execution.py
  - src/py/vertebra/framework/queues/service/queries.py
tests:
  - src/py/tests/unit/framework/test_queue_task_api_and_di.py
  - src/py/tests/unit/framework/test_queue_introspection_events_and_background.py
  - src/py/tests/unit/framework/test_queue_worker_and_scheduler.py
estimated_loc: 230
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: f54331af
sources:
  - id: queues-service
    resource: "repo:src/py/vertebra/framework/queues/service.py::QueueService"
    title: "Queue task execution, DI resolution, and introspection helpers"
tags:
  - refactoring
  - python
  - queues
  - modularity
---

# Task ch06:t31 — Extract framework/queues/service/{execution,queries}.py from service/core.py

## Objective & Scope Boundary

Complete the `src/py/vertebra/framework/queues/service/` split by moving task execution/DI/settlement into `execution.py` and task/DLQ/statistics/event query coercion into `queries.py`[^queues-service].

## Bounded Read Manifest

- `src/py/vertebra/framework/queues/service/core.py::QueueService` — `process_envelope_with_outcome`, `run_next`, `drain_once`, `_create_execution_context`, `_invoke_task_body`, `_call_task_callable`, `_settle_job_cancelled`, `_persist_result`, `_get_task_registry`, `_get_or_create_owned_app_context`, `_inject_runtime_context_kwargs`, `_resolve_task_kwargs`, `get_task`, `get_result`, `list_tasks`, `get_statistics`, `cancel_task`, `retry_task`, `replay_dlq`, `purge_terminal`, `_coerce_task_record`, `_coerce_statistics`.

## Contracts & Edge Cases

- `src/py/vertebra/framework/queues/service/execution.py`:
  - Own `process_envelope_with_outcome`, `create_execution_context`, `invoke_task_body`, `call_task_callable`, `settle_job_cancelled`, `persist_result`, `get_task_registry`, `get_or_create_owned_app_context`, `inject_runtime_context_kwargs`, and `resolve_task_kwargs`.
- `src/py/vertebra/framework/queues/service/queries.py`:
  - Own `coerce_task_record`, `coerce_statistics`, and task/DLQ/event/purge inspection helpers.
- `src/py/vertebra/framework/queues/service/core.py`:
  - Retain `QueueService` with explicit `__slots__` and concise public methods delegating to `identity`, `enqueue`, `execution`, and `queries`.
- Zero inline `#` comments, sorted `__all__` tuples, strict `mypy` and `pyright` compliance.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| Full queue service suites | Run `test_queue_task_api_and_di.py`, `test_queue_introspection_events_and_background.py`, `test_queue_worker_and_scheduler.py` | All tests pass |
| Static checks | Run `ruff check`, `mypy`, and `pyright` on `framework/queues/service/` | Zero errors |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/queues/service/
uv run --no-sync mypy src/py/vertebra/framework/queues/service/
uv run --no-sync pyright src/py/vertebra/framework/queues/service/
uv run --no-sync pytest src/py/tests/unit/framework/test_queue_task_api_and_di.py src/py/tests/unit/framework/test_queue_introspection_events_and_background.py src/py/tests/unit/framework/test_queue_worker_and_scheduler.py -q --tb=short
```

## Acceptance Criteria

- `framework/queues/service/` contains `__init__.py`, `identity.py`, `enqueue.py`, `execution.py`, `queries.py`, and `core.py`.
- `QueueService` preserves explicit `__slots__` and all public behavior.
- All static checks and queue test suites pass.

Start cancellation handling before emitting the started event so cancellation releases ownership and scope resources.
