---
type: Task
id: "ch03-data-plane:t08"
chapter_id: ch03-data-plane
title: "Make registry shared-driver cache generic"
description: "Give DatabaseRegistry._get_or_create_shared a type parameter so get_dialer, get_shared_driver, and get_shared_sync_driver drop their casts."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/db/registry.py::DatabaseRegistry"
files:
  - src/py/vertebra/db/registry.py
tests:
  - src/py/tests/unit/db/test_registry_shared_broker.py
estimated_loc: 40
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T16:20:00Z"
last_verified_commit: 401593c2
last_reviewed_commit: null
verification_evidence: "PEP 695 generic _get_or_create_shared[T], casts 5->2, 4 passed, mypy/pyright 0 errors"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T16:20:00Z"
commit: 401593c2
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md
    title: "Scout audit: Broker, Drivers, Dialers, Cache, and Storage"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements R1-R9 and Owner Approval Register"
  - id: registry
    resource: src/py/vertebra/db/registry.py
    title: "Database registry"
tags:
  - registry
  - typing
---

# Make registry shared-driver cache generic

## Objective & Scope Boundary

Remove `cast()` calls around our own helper (scout finding 10)[^scout][^registry]. Class: `equivalent`.

## Bounded Read Manifest

- `DatabaseRegistry._get_or_create_shared`, `get_dialer` (three overloads plus body), `get_shared_driver`, `get_shared_sync_driver`, `_build_async_driver`, `_build_sync_driver`, `_is_driver_open`.

## Contracts & Edge Cases

- Use PEP 695: `def _get_or_create_shared[T](self, cache: dict[tuple[Any, ...], T], key: ..., lock_key: ..., builder: Callable[[], T], *, is_alive: Callable[[T], bool] | None = None) -> T`.
- Delete the casts in `get_dialer`, `get_shared_driver`, and `get_shared_sync_driver`.
- `_build_async_driver`/`_build_sync_driver`: delete the casts only if `BaseDatabaseConfig.build_async_driver`/`build_sync_driver` return types allow it; otherwise keep them.
- Keep `_is_driver_open` probes if the cache holds dialers and drivers with different close attributes; record which.

## Test Matrix

| Case | Input | Expected outcome |
| --- | --- | --- |
| Shared driver reuse | Same config twice | Same instance returned. |
| Closed cached driver | Driver marked closed | New driver built. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_registry_shared_broker.py -q --tb=short
make lint-py
```

## Acceptance Criteria

- `grep -c "cast(" src/py/vertebra/db/registry.py` drops by at least three.
- Mypy and Pyright pass with no new ignores.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md` — Scout audit: Broker, Drivers, Dialers, Cache, and Storage.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements R1-R9 and Owner Approval Register.
[^registry]: `src/py/vertebra/db/registry.py` — Database registry.
