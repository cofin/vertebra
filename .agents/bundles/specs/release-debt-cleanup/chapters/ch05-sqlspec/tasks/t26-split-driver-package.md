---
type: Task
id: "ch05-sqlspec:t26"
chapter_id: ch05-sqlspec
title: "Split _driver.py into a private package"
description: "Pure move of _driver.py into _driver/{__init__,base,contexts,config}.py with documented SyncAdapterConfig and AsyncAdapterConfig paths kept."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: characterization
depends_on:
  - "ch05-sqlspec:t14"
  - "ch05-sqlspec:t22"
read_set:
  - src/py/vertebra/extensions/sqlspec/_driver.py
  - docs/reference/extensions.md
files:
  - src/py/vertebra/extensions/sqlspec/_driver.py
  - src/py/vertebra/extensions/sqlspec/_driver/__init__.py
  - src/py/vertebra/extensions/sqlspec/_driver/base.py
  - src/py/vertebra/extensions/sqlspec/_driver/contexts.py
  - src/py/vertebra/extensions/sqlspec/_driver/config.py
  - docs/reference/extensions.md
tests:
  - src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
  - src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py
  - src/py/tests/unit/extensions/test_drop_in_names_and_generics.py
estimated_loc: 3000
plan_revision: 2
plan_commit: a75234db
state_revision: 3
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T23:05:00Z"
last_verified_commit: 234bd468
last_reviewed_commit: 234bd468
verification_evidence: "Dual review remediated at 234bd468: ruff/mypy/pyright 0 errors across 136 files; 1,965 passed in 43.95s; provider/_sync.py and provider/_async.py aligned; review_setup validate exit 0"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T23:05:00Z"
commit: 8ee41fef
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements, classification, and Owner Approval Register"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md
    title: "Scout audit: SQLSpec Extension"
  - id: driver-base
    resource: src/py/vertebra/extensions/sqlspec/_driver/__init__.py
    title: "Driver bases, connection contexts, and adapter configs"
  - id: ext-docs
    resource: docs/reference/extensions.md
    title: "Extensions API reference"
tags:
  - sqlspec
  - cleanup
  - drivers
  - layout
---

# Split _driver.py into a private package

## Objective & Scope Boundary

Apply the `_driver.py` split from scout section 3 [^scout]. Pure move. Class: `equivalent`. Requirement: R6.

## Bounded Read Manifest

- `_driver.py` after t14 and t22.
- `docs/reference/extensions.md` mkdocstrings entries for `vertebra.extensions.sqlspec._driver.SyncAdapterConfig` and `AsyncAdapterConfig` [^ext-docs].

## Contracts & Edge Cases

- `_driver/base.py`: `BaseSyncDriver`, `BaseAsyncDriver`, row sources, cursor contexts, deferred exception handlers, `InitializedConnections`, `LazyStoreAttr`, `_build_companion_index`, and `_arrow_cursor_to_pyarrow` (hoisted in t22).
- `_driver/contexts.py`: the four connection and session contexts, `_record_exit_exception`, and the cleanup helpers from t13.
- `_driver/config.py`: `_AdapterLifecycleMixin`, `SyncAdapterConfig`, `AsyncAdapterConfig`.
- `_driver/__init__.py` re-exports every name engine modules import, so `vertebra.extensions.sqlspec._driver.SyncAdapterConfig` stays valid for the docs. Point the docs entries at `_driver.config` only if mkdocstrings needs the defining module.
- `_build_companion_index` keeps its optional litestar import (keep list).

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Imports | Every `from vertebra.extensions.sqlspec._driver import ...` | Resolves |
| Docs | `uv run --no-sync python -c "from vertebra.extensions.sqlspec._driver import SyncAdapterConfig, AsyncAdapterConfig"` | Exits 0 |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec && uv run --no-sync pyright src/py/vertebra/extensions/sqlspec
uv run --no-sync pytest \
  src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py \
  src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py \
  src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py \
  src/py/tests/unit/extensions/test_drop_in_names_and_generics.py \
  -q --tb=short
```

Run `make bench-micro` before the first edit and after the last; compare with `make bench-check`. This is outside the 60-second check.

## Acceptance Criteria

- `_driver.py` no longer exists; no module in `_driver/` exceeds 1,500 lines.
- The Verification commands pass. Pass counts match the pre-task run, minus tests deleted on purpose.

Provenance: [^root-spec], [^driver-base].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification, and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md` — Scout audit: SQLSpec Extension.
[^driver-base]: `src/py/vertebra/extensions/sqlspec/_driver/__init__.py` — Driver bases, connection contexts, and adapter configs.
[^ext-docs]: `docs/reference/extensions.md` — Extensions API reference.
