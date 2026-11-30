---
type: Task
id: "ch02-litestar3-di-and-params:t10"
chapter_id: ch02-litestar3-di-and-params
title: "Migrate Django and Flask queue extensions to DI v3"
description: "Update Django vertebra_worker, Django TaskBackend, and Flask QueueBackend to accept DIRegistry and DIContext instead of legacy Container."
worksheet_format: compact
status: draft
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch02-litestar3-di-and-params:t09"
read_set:
  - "src/py/vertebra/extensions/django/management/commands/vertebra_worker.py:1-105"
  - "src/py/vertebra/extensions/django/tasks.py:19-115"
  - "src/py/vertebra/extensions/flask/queues.py:20-75"
  - "src/py/tests/unit/extensions/test_django_plugin.py:90-105"
  - "src/py/tests/unit/extensions/test_django_plugin.py:1365-1405"
files:
  - src/py/vertebra/extensions/django/management/commands/vertebra_worker.py
  - src/py/vertebra/extensions/django/tasks.py
  - src/py/vertebra/extensions/flask/queues.py
tests:
  - src/py/tests/unit/extensions/test_django_plugin.py
estimated_loc: 110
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
    title: "Django and Flask extension DI import inventory"
tags:
  - di
  - django
  - flask
  - queues
commit: 713518f2
---

# Migrate Django and Flask queue extensions to DI v3

## Objective & Scope Boundary

Migrate `src/py/vertebra/extensions/django/management/commands/vertebra_worker.py`, `src/py/vertebra/extensions/django/tasks.py`, and `src/py/vertebra/extensions/flask/queues.py` from legacy `Container` to `DIRegistry` and `DIContext`, and update `src/py/tests/unit/extensions/test_django_plugin.py`.

Out of scope: Litestar queue backend (`t11`) and core `QueueService` (`t09`).

## Bounded Read Manifest

- `src/py/vertebra/extensions/django/management/commands/vertebra_worker.py:1-105` — management command DI wiring.
- `src/py/vertebra/extensions/django/tasks.py:19-115` — Django `TaskBackend` options and `QueueService` construction.
- `src/py/vertebra/extensions/flask/queues.py:20-75` — Flask `QueueBackend` initialization and properties.
- `src/py/tests/unit/extensions/test_django_plugin.py:90-105` and `1365-1405` — Django task DI test case.

## Contracts & Edge Cases

- Django `TaskBackend`: reads `self.options.get("di_registry")` and `self.options.get("app_di_context")`, exposes `.di_registry` and `.app_di_context`, and passes them to `QueueService(..., di_registry=..., app_di_context=...)`.
- Django `vertebra_worker.Command.handle`: uses `getattr(backend, "di_registry", None) or DIRegistry()` and `getattr(backend, "app_di_context", None)` when running `WorkerRunner`.
- Flask `QueueBackend`: accepts `di_registry: DIRegistry | None = None, app_di_context: DIContext | None = None`, exposes `.di_registry` and `.app_di_context`, and forwards them to `QueueService`.
- Update `test_django_plugin.py` to build a `DIRegistry` with `Provider.value(MultiplierService(), key="service")` and explicit `NamedDependency[MultiplierService]` on the test task.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Django `TaskBackend` DI resolution | `TaskBackend` with `di_registry=DIRegistry([Provider.value(MultiplierService(), key="service")])` and task using `NamedDependency[MultiplierService]` | Task resolves `MultiplierService` cleanly through `QueueService` |
| Django `vertebra_worker` command | Run command `--once` with backend `di_registry` | Executes task with DI and exits cleanly |
| Flask `QueueBackend` DI forwarding | `QueueBackend(di_registry=registry)` | Forwards `di_registry` to `queue_service.di_registry` |

## Verification

- Initial: `uv run --no-sync pytest src/py/tests/unit/extensions/test_django_plugin.py -q` fails on legacy `Container` import.
- Final: `uv run --no-sync pytest src/py/tests/unit/extensions/test_django_plugin.py -q` and `uv run --no-sync ruff check src/py/vertebra/extensions/django/management/commands/vertebra_worker.py src/py/vertebra/extensions/django/tasks.py src/py/vertebra/extensions/flask/queues.py src/py/tests/unit/extensions/test_django_plugin.py` exit `0`.

## Acceptance Criteria

- [x] Maps to `CH02-R6` (`REQ-06`): zero `Container` imports remain in Django or Flask extensions.
- [ ] All tests in `src/py/tests/unit/extensions/test_django_plugin.py` pass (blocked on collection until sibling task `ch02-litestar3-di-and-params:t08` removes legacy `Container` import from `src/py/vertebra/framework/openapi.py:23`; direct runtime verification of Django `TaskBackend`, `vertebra_worker.Command`, and Flask `QueueBackend` DI v3 paths passed).

## Notes & Discoveries

- `pytest src/py/tests/unit/extensions/test_django_plugin.py -q` currently fails during collection because `test_django_plugin.py` imports `vertebra.extensions.django.openapi` -> `vertebra.framework.openapi:23`, which still imports legacy `Container` and `DependencyGraph` (owned by pending sibling task `ch02-litestar3-di-and-params:t08`). Full pytest collection and execution of `test_django_plugin.py` (and `test_flask_plugin.py`) should be re-verified once `t08` completes.
- `django.tasks.task` uses `ParamSpec` for typing `aenqueue(...)`, so `async_mult_task` uses a module-level typed default `_UNSET_MULTIPLIER_SERVICE: MultiplierService = cast("MultiplierService", None)` with explicit `NamedDependency[MultiplierService]` so `ruff` (including `B008`), `mypy`, `pyright`, and runtime DI injection all pass with zero errors.
- Flask `QueueBackend` DI forwarding (`di_registry`, `app_di_context`, `arun_next`, `run_next`) was verified directly via Python runtime checks; `src/py/tests/unit/extensions/test_flask_plugin.py` was outside `t10`'s declared `tests:` list and left unmodified.
