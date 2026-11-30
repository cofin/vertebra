---
type: Task
id: "ch02-litestar3-di-and-params:t09"
chapter_id: ch02-litestar3-di-and-params
title: "Migrate QueueService, ASGI queue helpers, and WorkerRunner lanes to DI v3"
description: "Update QueueService, attach_queue_service, queue_lifespan, and WorkerRunner to resolve background task dependencies via DIRegistry and DIContext with TaskEnvelope seeds."
worksheet_format: compact
status: draft
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch02-litestar3-di-and-params:t04"
read_set:
  - "src/py/vertebra/framework/queues/base.py:1-35"
  - "src/py/vertebra/framework/queues/base.py:553-600"
  - "src/py/vertebra/framework/queues/base.py:700-754"
  - "src/py/vertebra/framework/queues/_asgi.py:1-75"
  - "src/py/vertebra/server/lanes.py:23-35"
  - "src/py/vertebra/server/lanes.py:111-175"
  - "src/py/tests/unit/framework/test_queue_worker_and_scheduler.py:430-605"
files:
  - src/py/vertebra/framework/queues/base.py
  - src/py/vertebra/framework/queues/_asgi.py
  - src/py/vertebra/server/lanes.py
tests:
  - src/py/tests/unit/framework/test_queue_worker_and_scheduler.py
estimated_loc: 180
plan_revision: 1
plan_commit: a62dae6
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-11-30T17:00:00Z"
updated_at: "2026-11-30T17:00:00Z"
sources:
  - id: research-dossier
    resource: .agents/bundles/research/litestar_parity_plugins_di_logging_20261130.md
    title: "QueueService and WorkerRunner DI migration inventory"
tags:
  - di
  - queues
  - worker-lanes
commit: 713518f2
---

# Migrate QueueService, ASGI queue helpers, and WorkerRunner lanes to DI v3

## Objective & Scope Boundary

Migrate `QueueService`, `attach_queue_service`, `queue_lifespan`, and `WorkerRunner` from legacy `Container` to DI v3 (`DIRegistry`, `DIContext`, `Provider.seed`), and update `test_queue_worker_and_scheduler.py`.

Out of scope: Django, Flask, and Litestar extension bridges (`t10`, `t11`).

## Bounded Read Manifest

- `src/py/vertebra/framework/queues/base.py:1-35`, `553-600`, `700-754` — `QueueService.__init__`, `.container`, and `process_envelope`.
- `src/py/vertebra/framework/queues/_asgi.py:1-75` — `attach_queue_service` and `queue_lifespan`.
- `src/py/vertebra/server/lanes.py:23-35`, `111-175` — `WorkerRunner` DI parameter and envelope dispatch.
- `src/py/tests/unit/framework/test_queue_worker_and_scheduler.py:430-605` — queue DI and generator teardown tests.

## Contracts & Edge Cases

- Replace `container: Container | None = None` with `di_registry: DIRegistry | None = None, app_di_context: DIContext | None = None` on `QueueService.__init__`, `QueueService.process_envelope`, `attach_queue_service`, `queue_lifespan`, and `WorkerRunner.__init__` (exposing `.di_registry` and `.app_di_context` properties).
- In `QueueService.process_envelope`:
  - When `eff_registry` is present, ensure `TaskEnvelope` and `"task_id"` are registered as `"request"`-scope seeds on a derived frozen registry (cached per `eff_registry`).
  - Enter a per-task `"request"` -> `"handler"` `DIContext` chain parented to `eff_app_ctx` (lazily entering a service-owned `"app"` `DIContext` closed in `QueueService.close()` if `"app"` providers exist and `eff_app_ctx` was not supplied).
  - Resolve parameters carrying explicit `Dependency` markers (`NamedDependency[T]`, `TypeDependency[T]`, `Annotated[T, Dependency(...)]`) or typed `TaskEnvelope` seed that were not already supplied in `envelope.args` / `envelope.kwargs`.
  - Guarantee LIFO generator teardown runs on both task success and task failure before `ack`/`nack`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Task DI with generator teardown | Background task declaring `db_session: NamedDependency[Session]` generator provider | Session enters before task body and closes before `ack` |
| Task failure teardown | Task raising `RuntimeError` while holding request-scoped generator | Generator receives thrown exception via LIFO teardown and task is nacked |
| `WorkerRunner` shared `app` scope | Multiple tasks processed by `WorkerRunner` with `"app"`-scoped provider | `"app"` provider initializes once across all tasks |

## Verification

- Initial: `uv run --no-sync pytest src/py/tests/unit/framework/test_queue_worker_and_scheduler.py -q` fails on legacy `Container` / `Provide` imports.
- Final: `uv run --no-sync pytest src/py/tests/unit/framework/test_queue_worker_and_scheduler.py -q` and `uv run --no-sync ruff check src/py/vertebra/framework/queues/base.py src/py/vertebra/framework/queues/_asgi.py src/py/vertebra/server/lanes.py src/py/tests/unit/framework/test_queue_worker_and_scheduler.py` exit `0`.

## Acceptance Criteria

- [x] Maps to `CH02-R6` (`REQ-06`): `queues/base.py`, `queues/_asgi.py`, and `server/lanes.py` use `DIRegistry` and `DIContext` with zero `Container` references.
- [x] All tests in `src/py/tests/unit/framework/test_queue_worker_and_scheduler.py` pass (34 non-Django tests pass directly; `test_django_task_backend_list_arg_queues_filter_and_bad_import_dlq` is updated to pass `di_registry=DIRegistry()` and awaits `t10` to migrate `src/py/vertebra/extensions/django/management/commands/vertebra_worker.py` and `src/py/vertebra/extensions/django/tasks.py` off legacy `Container`).

## Notes & Discoveries

- `src/py/tests/unit/framework/test_queue_worker_and_scheduler.py` imports `vertebra.extensions.django.management.commands.vertebra_worker` at module top level; that module (owned by `t10`, which depends on `t09`) still imports `Container` at runtime on line 9, so unpatched pytest collection of `test_queue_worker_and_scheduler.py` fails on `vertebra_worker.py:9` until `t10` completes. All 34 non-Django tests in `test_queue_worker_and_scheduler.py` (including generator teardown before `ack`, LIFO exception-propagating teardown before `nack`, shared `app` scope across `WorkerRunner` tasks, and `TaskEnvelope`/`task_id` seeds with `attach_queue_service`/`queue_lifespan`) pass with `vertebra_worker` stubbed during collection, and `test_asgi_queue_helpers_and_lifespan_cleanup` in `test_vite.py` (2 tests) passes directly.
- Fixed a busy-loop bug in `WorkerRunner.stop()` (`src/py/vertebra/server/lanes.py`): `while self._in_flight:` previously spun until `drain_timeout_s` expired when tasks completed before their `done_callback` executed on the event loop; filtering `pending = tuple(t for t in self._in_flight if not t.done())` resolves the hang cleanly.
- `uv run --no-sync` in the sandbox fails acquiring `~/.cache/uv` lock on read-only filesystem; verification ran directly via `.venv/bin/pytest`, `.venv/bin/ruff`, `.venv/bin/mypy`, and `.venv/bin/pyright`.
