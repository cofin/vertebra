---
type: Task
id: "ch03-data-plane:t24"
chapter_id: ch03-data-plane
title: "Reorder db module layout"
description: "Put public API before private helpers in db/arrow.py, db/dbapi/_sync.py, db/registry.py, and db/driver/_resp_queue.py."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: characterization
depends_on:
  - "ch03-data-plane:t05"
  - "ch03-data-plane:t07"
  - "ch03-data-plane:t08"
  - "ch03-data-plane:t23"
read_set:
  - ".agents/bundles/knowledge/patterns/python/module-and-class-layout.md"
  - "src/py/vertebra/db/arrow.py"
  - "src/py/vertebra/db/dbapi/_sync.py"
  - "src/py/vertebra/db/registry.py"
  - "src/py/vertebra/db/driver/_resp_queue.py"
files:
  - src/py/vertebra/db/arrow.py
  - src/py/vertebra/db/dbapi/_sync.py
  - src/py/vertebra/db/registry.py
  - src/py/vertebra/db/driver/_resp_queue.py
tests:
  - src/py/tests/unit/db/test_postgres_native_arrow_streams.py
  - src/py/tests/unit/db/test_dbapi_standalone.py
  - src/py/tests/unit/db/test_registry_shared_broker.py
  - src/py/tests/unit/framework/test_queue_backends_and_channels.py
estimated_loc: 400
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T16:20:00Z"
last_verified_commit: 81aa1081
last_reviewed_commit: null
verification_evidence: "db/arrow, dbapi/_sync, registry, _resp_queue reordered, 2727 passed, ruff/mypy/pyright 0 errors"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T16:20:00Z"
commit: 81aa1081
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md
    title: "Scout audit: Broker, Drivers, Dialers, Cache, and Storage"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements R1-R9 and Owner Approval Register"
  - id: layout
    resource: .agents/bundles/knowledge/patterns/python/module-and-class-layout.md
    title: "Python module and class layout rules"
tags:
  - layout
  - db
---

# Reorder db module layout

## Objective & Scope Boundary

Apply the module and class layout rule to four db files (scout finding 11)[^scout][^layout]. Pure reorder.

## Bounded Read Manifest

- `db/arrow.py`: `_new_native_ipc_cursor`, `_unnest_polars_arrow_result` before `ArrowCursor`; private methods between public ones.
- `db/dbapi/_sync.py`: module helpers before the first public class.
- `db/registry.py`: private methods ahead of public ones.
- `db/driver/_resp_queue.py`: `_decode_str` through `_parse_zrange_withscores` before `RESPQueueStoreBase`.

## Contracts & Edge Cases

- Order: docstring, imports, `TYPE_CHECKING`, `__all__`, public, private. Classes: slots, `__init__`, properties, public, private.
- Move single-class helpers onto the class as private static methods only when the helper has no other caller.
- No body edits.

## Test Matrix

| Case | Input | Expected outcome |
| --- | --- | --- |
| Listed suites | Existing tests | Pass. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_postgres_native_arrow_streams.py src/py/tests/unit/db/test_dbapi_standalone.py src/py/tests/unit/db/test_registry_shared_broker.py src/py/tests/unit/framework/test_queue_backends_and_channels.py -q --tb=short
make lint-py
```

## Acceptance Criteria

- In each file, the first top-level `def` or `class` after `__all__` is public.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md` — Scout audit: Broker, Drivers, Dialers, Cache, and Storage.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements R1-R9 and Owner Approval Register.
[^layout]: `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md` — Python module and class layout rules.
