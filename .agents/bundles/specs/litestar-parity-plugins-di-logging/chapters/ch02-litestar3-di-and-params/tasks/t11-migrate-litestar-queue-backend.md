---
type: Task
id: "ch02-litestar3-di-and-params:t11"
chapter_id: ch02-litestar3-di-and-params
title: "Migrate Litestar queue backend DI bridge to DI v3"
description: "Update extensions/litestar/queues/backend.py and __init__.py to resolve task dependencies through DIRegistry and DIContext instead of legacy Container."
worksheet_format: compact
status: draft
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch02-litestar3-di-and-params:t09"
read_set:
  - "src/py/vertebra/extensions/litestar/queues/backend.py:20-70"
  - "src/py/vertebra/extensions/litestar/queues/backend.py:1015-1056"
  - "src/py/vertebra/extensions/litestar/queues/__init__.py:1-50"
  - "src/py/tests/unit/extensions/test_litestar_ecosystem_queues.py:20-45"
  - "src/py/tests/unit/extensions/test_litestar_ecosystem_queues.py:618-655"
files:
  - src/py/vertebra/extensions/litestar/queues/backend.py
  - src/py/vertebra/extensions/litestar/queues/__init__.py
tests:
  - src/py/tests/unit/extensions/test_litestar_ecosystem_queues.py
estimated_loc: 90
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
    title: "Litestar queue backend DI bridge inventory"
tags:
  - di
  - litestar
  - queues
commit: 713518f2
---

# Migrate Litestar queue backend DI bridge to DI v3

## Objective & Scope Boundary

Migrate `src/py/vertebra/extensions/litestar/queues/backend.py` and `src/py/vertebra/extensions/litestar/queues/__init__.py` off legacy `Container` onto `DIRegistry` and `DIContext`, and update `src/py/tests/unit/extensions/test_litestar_ecosystem_queues.py`.

Out of scope: core `QueueService` (`t09`) and Django/Flask extensions (`t10`).

## Bounded Read Manifest

- `src/py/vertebra/extensions/litestar/queues/backend.py:20-70` and `1015-1056` — `ContainerTaskDependencyProvider` imports and `__call__`.
- `src/py/vertebra/extensions/litestar/queues/__init__.py:1-50` — lazy exports.
- `src/py/tests/unit/extensions/test_litestar_ecosystem_queues.py:20-45` and `618-655` — task DI provider test.

## Contracts & Edge Cases

- Replace `ContainerTaskDependencyProvider` with `DITaskDependencyProvider` (accepting `di_registry: DIRegistry, *, app_di_context: DIContext | None = None`) in `backend.py` and `__init__.py` (updating `__all__` and `_EXPORT_MAP`).
- In `DITaskDependencyProvider.__call__(self, task, record, context)`:
  - Derives a frozen registry with `"request"`-scope seeds for `"task"`, `"record"`, `"context"`, and `"task_id"`.
  - Enters a per-task `"request"` -> `"handler"` `DIContext` parented to `self._app_di_context` (or a lazily entered `"app"` context closed cleanly on provider teardown).
  - Inspects `fn` via `inspect_callable_bindings(fn)` and resolves parameters with explicit `Dependency` markers (`binding.marker is not None`), yielding the resolved dependency mapping and guaranteeing LIFO generator teardown on exit.
- Update `test_litestar_ecosystem_queues.py` to use `DIRegistry`, `Provider.value`, `NamedDependency`, and `DITaskDependencyProvider`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| `DITaskDependencyProvider` resolution | `DIRegistry([Provider.value(ConfigService(), key="config")])` with task declaring `config: NamedDependency[ConfigService]` | Yields `{"config": cfg}` inside active `DIContext` |
| Generator teardown | Request-scoped generator provider injected into task | Closes in LIFO order when async context exits |

## Verification

- Initial: `uv run --no-sync pytest src/py/tests/unit/extensions/test_litestar_ecosystem_queues.py -q` fails on legacy `Container` import.
- Final: `uv run --no-sync pytest src/py/tests/unit/extensions/test_litestar_ecosystem_queues.py -q` and `uv run --no-sync ruff check src/py/vertebra/extensions/litestar/queues/backend.py src/py/vertebra/extensions/litestar/queues/__init__.py src/py/tests/unit/extensions/test_litestar_ecosystem_queues.py` exit `0`.

## Acceptance Criteria

- [ ] Maps to `CH02-R6` (`REQ-06`): zero `Container` imports remain in `extensions/litestar/queues/`.
- [ ] All tests in `src/py/tests/unit/extensions/test_litestar_ecosystem_queues.py` pass.
