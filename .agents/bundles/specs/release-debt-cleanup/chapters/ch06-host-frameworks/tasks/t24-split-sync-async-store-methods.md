---
type: Task
id: "ch06-host-frameworks:t24"
chapter_id: ch06-host-frameworks
title: "Rename mixed sync and async store methods"
description: "Replace get_sync/set_sync on the Starlette and FastAPI CacheStore and aget-style methods on Flask cache classes with the Sync*/Async* class split, as decided under PA-16."
worksheet_format: compact
status: stable
state: deferred
priority: P3
verification_strategy: regression_tdd
depends_on:
  - "ch06-host-frameworks:t21"
  - "ch06-host-frameworks:t22"
  - "ch06-host-frameworks:t25"
  - "ch06-host-frameworks:t27"
read_set:
  - "src/py/vertebra/extensions/starlette/store.py::CacheStore"
  - "src/py/vertebra/extensions/fastapi/store.py::CacheStore"
  - "src/py/vertebra/extensions/flask/cache.py::CacheBackend"
  - "src/py/vertebra/extensions/flask/cache.py::_FlaskCachingBackendImpl"
files:
  - src/py/vertebra/extensions/starlette/store.py
  - src/py/vertebra/extensions/fastapi/store.py
  - src/py/vertebra/extensions/flask/cache.py
  - src/py/vertebra/extensions/starlette/__init__.py
  - src/py/vertebra/extensions/fastapi/__init__.py
  - src/py/vertebra/extensions/flask/__init__.py
  - CHANGELOG.md
  - docs/reference/extensions.md
tests:
  - src/py/tests/unit/extensions/test_starlette_plugin.py
  - src/py/tests/unit/extensions/test_fastapi_plugin.py
  - src/py/tests/unit/extensions/test_flask_plugin.py
estimated_loc: 300
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
deferred_by: "user"
deferred_reason: "PA-16 declined: starlette/store.py already exports SyncCacheStore and AsyncCacheStore (name collision) and mixed sync/async host stores (including Flask aget/aset) match host-framework ergonomics"
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T02:10:00Z"
commit: null
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md
    title: "Scout audit: Host-Framework Extensions"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec requirements R1-R9 and Owner Approval Register"
tags:
  - cleanup
  - naming
  - public-api
  - pa-16
---

# Rename mixed sync and async store methods

## Objective & Scope Boundary

Deferred by user decision: register row PA-16 is declined because `starlette/store.py` already exports `SyncCacheStore` and `AsyncCacheStore` (name collision) and mixed sync/async host stores (including Flask `aget`/`aset`) match host-framework ergonomics (scout finding 14, class `behavior_change`, public) [^scout] [^root-spec].

- `starlette/store.py::CacheStore` and `fastapi/store.py::CacheStore` mix `get_sync`/`set_sync` with async `get`/`set`. Split into `SyncCacheStore` and `AsyncCacheStore` sharing non-I/O members through a base (settled sync/async rule).
- `flask/cache.py::CacheBackend` and `_FlaskCachingBackendImpl` mix sync `get` with `aget`, `aset`, `aget_many`, and `aset_many`.

## Bounded Read Manifest

- `starlette/store.py`, `fastapi/store.py`, `flask/cache.py` method lists.
- Package `__init__.py` exports of the store and cache names.
- `git grep -n 'get_sync\|set_sync\|\.aget(\|\.aset(' -- src/py docs` for callers.

## Contracts & Edge Cases

- `flask/cache.py` `aget`/`aset` names follow the Django and Flask-Caching backend protocols. If a host calls these names, keep them and record that the owner decision excludes them.
- `starlette/store.py` `getattr(driver, "pexpire", None)` stays (keep list).
- No aliases for old names. Add one `CHANGELOG.md` entry naming PA-16 and update `docs/reference/extensions.md`.

## Test Matrix

| Case | Test file | Expectation |
| --- | --- | --- |
| Sync store get, set, renew | `test_starlette_plugin.py`, `test_fastapi_plugin.py` | Passes through `SyncCacheStore` |
| Async store get, set, many | same files | Passes through `AsyncCacheStore` |
| Old method names | same files | `AttributeError` (write first) |
| Flask cache under the approved option | `test_flask_plugin.py` | Passes |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_starlette_plugin.py src/py/tests/unit/extensions/test_fastapi_plugin.py src/py/tests/unit/extensions/test_flask_plugin.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/extensions src/py/tests/unit/extensions src/py/tests/unit/server
```

## Acceptance Criteria

- No class in the three modules mixes sync and async variants of one operation, within the approved scope.
- `CHANGELOG.md` and docs name the change.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md` — Scout audit: Host-Framework Extensions.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec requirements R1-R9 and Owner Approval Register.
