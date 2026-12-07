---
okf_version: "0.2"
kind: task
flow_id: native-http-and-data-ergonomics
task_id: t06
title: Callable @task, DI-in-Tasks, Events, Introspection, and vtb queues CLI
state: completed
sources:
  - id: queue_base
    path: ../../../../../src/py/vertebra/framework/queues/base.py
  - id: queue_service
    path: ../../../../../src/py/vertebra/framework/queues/service.py
  - id: lanes
    path: ../../../../../src/py/vertebra/server/lanes.py
  - id: workers_cli
    path: ../../../../../src/py/vertebra/cli/workers.py
commit: 2d8a55a0
---

# t06: Callable @task, DI-in-Tasks, Events, Introspection, and vtb queues CLI

## Scope

Deliver `#275`, `litestar-queues 0.16.0` parity, callable `@task`, and first-class DI-in-Tasks[^queue_base][^queue_service][^lanes][^workers_cli]:
- Add `Task[P, T]`, `TaskResult[T]`, `ScheduleConfig`, global registry (`get_task_registry`, `get_scheduled_tasks`, `clear_task_registry`), `discover_tasks`, `load_task_modules`, default service binding, and ergonomic callable `@task` (`.enqueue`, `.aenqueue`, `.enqueue_sync`, `.using`, `.defer`) in `queues/task.py`.
- Enforce DI-in-Tasks contract: exclude DI-marked params and `TaskEnvelope`/`TaskExecutionContext`/`_task_context` from payloads and `unique_by="arguments"` SHA-256 identity (`queues/_identity.py`), reject caller-supplied DI overrides at enqueue time with `TypeError` (updating the clean-break assertion in `test_queue_worker_and_scheduler.py`), route `QueueService.run_next()` through full DI + teardown, auto-bind app DI in `WorkerRunner.resolve_queue_service()`, and run native `Vertebra` `startup()`/`shutdown()` + DI forwarding in `vtb workers run`.
- Add `TaskExecutionContext`, `get_current_task_context()`, `NonRetryableError`, `JobCancelledError`, `QueueEvent`, `QueueEventLog`, `list_events`/`stream_events`, `QueuedBackgroundTask`, `BackgroundResponse`, task introspection/control/DLQ/purge (`get_task`, `get_result`, `list_tasks`, `get_statistics`, `cancel_task`, `retry_task`, `list_dlq`, `replay_dlq`/`requeue_dlq`, `purge_terminal`) via optional capability protocols across backends (preserving the 10-method `QueueBackend` protocol and append-only `TaskEnvelope` array_like fields), register `"sqlite"` backend kind/scheme, enhance `CronScheduler` (aliases, `?`, interval/jitter), and add `vtb queues` CLI (`status`, `list`, `inspect`, `cancel`, `retry`, `dlq`, `replay-dlq`, `purge`, `run`).

## Verification

- `uv run --no-sync pytest src/py/tests/unit/framework/test_queue_task_api_and_di.py src/py/tests/unit/framework/test_queue_introspection_events_and_background.py src/py/tests/unit/framework/test_queue_worker_and_scheduler.py src/py/tests/unit/framework/test_queue_plugin.py src/py/tests/unit/cli/test_queues_cli.py -v`

[^queue_base]: `src/py/vertebra/framework/queues/base.py`
[^queue_service]: `src/py/vertebra/framework/queues/service.py`
[^lanes]: `src/py/vertebra/server/lanes.py`
[^workers_cli]: `src/py/vertebra/cli/workers.py`
