---
type: Task
id: "ch03-data-plane:t17"
chapter_id: ch03-data-plane
title: "Cut over-checks and duplication in Advanced Alchemy extension"
description: "Await async presign methods directly and remove dead variable in alchemy/storage.py, type _store and use raiseerr=False in alchemy/cache.py, and collapse duplicate cache config branches in alchemy/plugin.py."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/extensions/alchemy/storage.py"
  - "src/py/vertebra/extensions/alchemy/cache.py"
  - "src/py/vertebra/extensions/alchemy/plugin.py"
files:
  - src/py/vertebra/extensions/alchemy/storage.py
  - src/py/vertebra/extensions/alchemy/cache.py
  - src/py/vertebra/extensions/alchemy/plugin.py
tests:
  - src/py/tests/unit/extensions/test_alchemy_cache_backend.py
  - src/py/tests/unit/extensions/test_drop_in_names_and_generics.py
  - src/py/tests/unit/extensions/test_data_storage_integrations.py
estimated_loc: 80
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T16:20:00Z"
last_verified_commit: c97463d5
last_reviewed_commit: null
verification_evidence: "Advanced Alchemy storage/cache/plugin cleaned, 560 passed, ruff/mypy/pyright 0 errors"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T16:20:00Z"
commit: c97463d5
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md
    title: "Scout audit: Broker, Drivers, Dialers, Cache, and Storage"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements R1-R9 and Owner Approval Register"
  - id: alchemy-plugin
    resource: src/py/vertebra/extensions/alchemy/plugin.py
    title: "Advanced Alchemy plugin"
tags:
  - alchemy
  - over-check
  - duplication
---

# Cut over-checks and duplication in Advanced Alchemy extension

## Objective & Scope Boundary

Apply concrete R1–R4 cuts to `extensions/alchemy/{storage,cache,plugin}.py`[^scout][^root-spec]. `extensions/alchemy/broker.py` belongs to `t01` and `t26`. Class: `equivalent` or `behavior_change`, internal.

## Bounded Read Manifest

- `extensions/alchemy/storage.py:524-532,679`: `inspect.isawaitable(res)` around `self._async_store.presign_*` and dead `resolved_key`.
- `extensions/alchemy/cache.py:67-77,225-228,271-275`: `_BaseCacheRegion._store` typing and `try: sa_inspect(...) except Exception:` blocks.
- `extensions/alchemy/plugin.py:646-667`: duplicate `SyncCacheStore`/`SyncCacheRegion` branches in `_prepare_cache_config`[^alchemy-plugin].

## Contracts & Edge Cases

- `alchemy/storage.py:524-532,679`: remove `inspect.isawaitable(res)` on `self._async_store.presign_*` and `await` the call directly; delete dead `resolved_key = store_or_key`. Remove unused `inspect` import if nothing else in the module needs it.
- `alchemy/cache.py:67-77,225-228,271-275`: type `_BaseCacheRegion._store` as `SyncCacheStore | AsyncCacheStore`; replace both `try: sa_inspect(...) except Exception:` blocks with `sa_inspect(..., raiseerr=False)` and check for `None`.
- `alchemy/plugin.py:646-667`: collapse the verbatim-duplicate `SyncCacheStore`/`SyncCacheRegion` branches in `_prepare_cache_config` into one shared branch.
- Keep guarded imports and casts on optional `advanced_alchemy` types in `plugin.py` and `cache.py` (keep list).
- `test_drop_in_names_and_generics.py` pins the public alchemy names; keep every one.

## Test Matrix

| Case | Input | Expected outcome |
| --- | --- | --- |
| Async presign | `AsyncObjectStore` presign call | Awaited directly with identical URL result. |
| Cache inspection | Mapped and unmapped SQLAlchemy instances | `sa_inspect(..., raiseerr=False)` returns inspector or `None`. |
| Plugin cache config | `SyncCacheStore` and `SyncCacheRegion` inputs | Identical prepared config via single branch. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_alchemy_cache_backend.py src/py/tests/unit/extensions/test_drop_in_names_and_generics.py src/py/tests/unit/extensions/test_data_storage_integrations.py -q --tb=short
make lint-py
```

## Acceptance Criteria

- `alchemy/storage.py` contains no `isawaitable` call on `self._async_store.presign_*` and no `resolved_key = store_or_key`.
- `alchemy/cache.py` types `_BaseCacheRegion._store` as `SyncCacheStore | AsyncCacheStore` and uses `sa_inspect(..., raiseerr=False)` with zero `except Exception:` around `sa_inspect`.
- `alchemy/plugin.py::_prepare_cache_config` has one branch for `SyncCacheStore`/`SyncCacheRegion`.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md` — Scout audit: Broker, Drivers, Dialers, Cache, and Storage.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements R1-R9 and Owner Approval Register.
[^alchemy-plugin]: `src/py/vertebra/extensions/alchemy/plugin.py` — Advanced Alchemy plugin.
