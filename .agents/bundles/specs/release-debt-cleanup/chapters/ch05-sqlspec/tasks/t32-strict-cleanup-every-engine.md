---
type: Task
id: "ch05-sqlspec:t32"
chapter_id: ch05-sqlspec
title: "Strict rollback and reset cleanup everywhere (PA-13)"
description: "Remove the _strict_cleanup flag so rollback, reset, and release failures surface on every engine, not only DuckDB, MSSQL, and MySQL."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: regression_tdd
depends_on:
  - "ch05-sqlspec:t28"
  - "ch05-sqlspec:t29"
  - "ch05-sqlspec:t30"
  - "ch05-sqlspec:t31"
read_set:
  - "src/py/vertebra/extensions/sqlspec/_driver.py::_AdapterSyncConnectionContext.__exit__"
  - "src/py/vertebra/extensions/sqlspec/_driver.py::_AdapterAsyncSessionContext"
files:
  - src/py/vertebra/extensions/sqlspec/_driver/contexts.py
  - src/py/vertebra/extensions/sqlspec/adapters/duckdb/_typing.py
  - src/py/vertebra/extensions/sqlspec/adapters/mssql/_typing.py
  - src/py/vertebra/extensions/sqlspec/adapters/mysql/_typing.py
  - src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
  - CHANGELOG.md
tests:
  - src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
  - src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py
estimated_loc: 200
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
commit: b656d182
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
tags:
  - sqlspec
  - cleanup
  - drivers
  - public-api
  - errors
---

# Strict rollback and reset cleanup everywhere (PA-13)

## Objective & Scope Boundary

Implement register row PA-13 [^root-spec]. Remove scout finding 9 [^scout]. Postgres, Oracle, SQLite, BigQuery, and Spanner stop swallowing cleanup errors. Class: `behavior_change`, public. Requirement: R2.

## Bounded Read Manifest

- `_driver/contexts.py`: the four context classes and every `if self._strict_cleanup:` branch.
- `_strict_cleanup = True` in `adapters/{duckdb,mssql,mysql}/_typing.py`.

## Contracts & Edge Cases

- Keep only the strict branch: each cleanup step runs in its own `try/except BaseException` and chains through `_record_exit_exception`.
- Delete the `contextlib.suppress(Exception)` branches and `_strict_cleanup` everywhere.
- The primary exception from the `with` body stays primary; cleanup failures attach to it as `_record_exit_exception` does today.
- Add a CHANGELOG entry naming the five engines whose behavior changes.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Rollback fails | Postgres context exit with failing rollback | Error raised with engine label |
| Body and cleanup fail | Body raises, then rollback raises | Body exception primary; rollback recorded |
| Clean exit | No failure | No exception |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec && uv run --no-sync pyright src/py/vertebra/extensions/sqlspec
uv run --no-sync pytest \
  src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py \
  src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py \
  src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py \
  -q --tb=short
```

Run `make bench-micro` before the first edit and after the last; compare with `make bench-check`. This is outside the 60-second check.

## Acceptance Criteria

- `git grep -n "_strict_cleanup" src/py` returns nothing.
- The Verification commands pass. Pass counts match the pre-task run, minus tests deleted on purpose.

Provenance: [^driver-base].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification, and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md` — Scout audit: SQLSpec Extension.
[^driver-base]: `src/py/vertebra/extensions/sqlspec/_driver/__init__.py` — Driver bases, connection contexts, and adapter configs.
