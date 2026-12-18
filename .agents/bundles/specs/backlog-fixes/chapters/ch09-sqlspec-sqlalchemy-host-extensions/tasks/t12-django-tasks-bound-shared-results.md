---
type: Task
id: "ch09:t12"
chapter_id: ch09-sqlspec-sqlalchemy-host-extensions
title: "Bound and evict _SHARED_RESULTS alias keys in extensions/django/tasks.py (#509)"
description: "Convert _SHARED_RESULTS in vertebra.extensions.django.tasks to a bounded LRU OrderedDict with max_aliases eviction and explicit close/eviction helpers."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/extensions/django/tasks.py:44-70"
  - "src/py/vertebra/extensions/django/tasks.py:283-295"
  - "src/py/vertebra/extensions/django/tasks.py:440-445"
  - "src/py/tests/unit/extensions/django/test_tasks.py:126-192"
files:
  - src/py/vertebra/extensions/django/tasks.py
tests:
  - src/py/tests/unit/extensions/django/test_tasks.py
estimated_loc: 80
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: e6d18d3b0
sources:
  - id: django-tasks
    resource: "repo:src/py/vertebra/extensions/django/tasks.py::TaskBackend"
    title: "Django TaskBackend and _SHARED_RESULTS alias tracking"
tags:
  - django
  - tasks
  - memory-bound
completed_at: 2026-12-17T00:13:00Z
blocked_reason: null
---

# Task ch09:t12 — Bound and evict _SHARED_RESULTS alias keys in extensions/django/tasks.py (#509)

## Objective & Scope Boundary

Prevent unbounded growth of alias keys in `vertebra.extensions.django.tasks._SHARED_RESULTS`[^django-tasks] when dynamic `TaskBackend` aliases are created by bounding `_SHARED_RESULTS` with an LRU `OrderedDict` cap and providing explicit `close()` / `clear_shared_results()` cleanup. Covers GitHub issue `#509` only.

## Bounded Read Manifest

- `src/py/vertebra/extensions/django/tasks.py:44-70` (`TaskBackend.__init__`)
- `src/py/vertebra/extensions/django/tasks.py:283-295` (`_store_record`)
- `src/py/vertebra/extensions/django/tasks.py:440-445` (`_SHARED_RESULTS`, `_RESULTS_LOCK`)
- `src/py/tests/unit/extensions/django/test_tasks.py:126-192`

## Contracts & Edge Cases

- Add `DEFAULT_MAX_ALIASES: int = 256` (exported in `__all__`) and type `_SHARED_RESULTS: OrderedDict[str, OrderedDict[str, _TaskRecord]] = OrderedDict()`.
- Support optional `MAX_ALIASES` / `max_aliases` in `TaskBackend.options` (or module bound `DEFAULT_MAX_ALIASES`) and track active instances per alias (`_ALIAS_REFCOUNTS: dict[str, int]` or `WeakSet[TaskBackend]`) under `_RESULTS_LOCK`.
- On `TaskBackend.__init__` and `_store_record` / `_lookup_record`:
  - Call `_SHARED_RESULTS.move_to_end(self.alias)` so active aliases stay hot.
  - When `len(_SHARED_RESULTS) > max_aliases`, evict the oldest unreferenced (or least-recently-used non-`"default"` when `"default"` is active, falling back to oldest) alias key from `_SHARED_RESULTS`.
- Add `TaskBackend.close(self) -> None` (and `clear_shared_results(alias: str | None = None) -> None`) + `weakref.finalize` cleanup so when the last `TaskBackend` instance for a dynamic alias closes or is garbage-collected, its alias key is evicted when empty or unreferenced (while preserving `"default"` shared test behavior across multiple `TaskBackend(alias="default")` lookups).

## Test Matrix

- Extend `src/py/tests/unit/extensions/django/test_tasks.py` with tests verifying:
  - Creating more than `max_aliases` distinct dynamic `TaskBackend(alias=f"dyn-{i}")` instances bounds `len(_SHARED_RESULTS)` without dropping active `"default"` alias results.
  - Calling `backend.close()` (and dropping dynamic backend references + `gc.collect()`) evicts unused dynamic alias keys from `_SHARED_RESULTS`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/django/tasks.py src/py/tests/unit/extensions/django/test_tasks.py && uv run --no-sync mypy src/py/vertebra/extensions/django/tasks.py && uv run --no-sync pytest src/py/tests/unit/extensions/django/test_tasks.py -q --tb=short
```

## Acceptance Criteria

- Issue `#509` criteria pass: `_SHARED_RESULTS` alias keys are bounded and evicted when dynamic aliases are closed or dropped.
- `ruff`, `mypy`, and `test_tasks.py` pass with zero errors.
