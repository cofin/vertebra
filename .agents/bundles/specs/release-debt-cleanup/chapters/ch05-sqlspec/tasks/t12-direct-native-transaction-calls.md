---
type: Task
id: "ch05-sqlspec:t12"
chapter_id: ch05-sqlspec
title: "Delete the dead Arrow fallback flag in the driver bases"
description: "Delete the never-set _prefer_row_arrow_fallback flag from BaseSyncDriver and BaseAsyncDriver; keep the connection probes, which guard custom connection_type classes on the documented adapter configs."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/extensions/sqlspec/_driver.py::BaseSyncDriver"
  - "src/py/vertebra/extensions/sqlspec/_driver.py::BaseAsyncDriver"
  - "src/py/vertebra/extensions/sqlspec/_driver.py::SyncAdapterConfig"
  - src/py/vertebra/extensions/sqlspec/adapters/postgres/config.py
  - docs/reference/extensions.md
files:
  - src/py/vertebra/extensions/sqlspec/_driver.py
tests:
  - src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
  - src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py
estimated_loc: 30
plan_revision: 1
plan_commit: 83450587
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T02:10:00Z"
commit: null
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements, classification, and Owner Approval Register"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md
    title: "Scout audit: SQLSpec Extension"
  - id: driver-base
    resource: src/py/vertebra/extensions/sqlspec/_driver.py
    title: "Driver bases, connection contexts, and adapter configs"
  - id: ext-docs
    resource: docs/reference/extensions.md
    title: "Extensions reference documenting SyncAdapterConfig and AsyncAdapterConfig"
tags:
  - sqlspec
  - cleanup
  - drivers
  - over-check
  - hot-path
---

# Delete the dead Arrow fallback flag in the driver bases

## Objective & Scope Boundary

Remove scout finding 10 [^scout]. Class: `equivalent`. Requirement: R4.

`self.connection` in `BaseSyncDriver` and `BaseAsyncDriver` is an instance of the config's `connection_type`, which is a Python adapter driver such as `SyncPostgreSQLDriver`, not a native client. `SyncAdapterConfig` and `AsyncAdapterConfig` are documented in `docs/reference/extensions.md` [^ext-docs], so a user subclass may set its own `connection_type`. That is supported. The `getattr`/`callable` probes on `self.connection` in `begin`, `commit`, `rollback`, the savepoint methods, and `stream_arrow_batches`, and the `inspect.isawaitable` checks on its results, guard that boundary and stay. The `_driver.py` part of scout finding 6 is therefore not cut.

## Bounded Read Manifest

- `_driver.py::BaseSyncDriver` and `::BaseAsyncDriver`: the `_prefer_row_arrow_fallback` ClassVar and its four reads in the row-stream and `select_to_arrow` paths [^driver-base].
- `SyncAdapterConfig.connection_type` and the per-engine `connection_type` ClassVars, for example `adapters/postgres/config.py`, to confirm no engine sets the flag.

## Contracts & Edge Cases

- No class sets `_prefer_row_arrow_fallback` to `True` (`grep -rn _prefer_row_arrow_fallback src/py` matches only `_driver.py`). Delete the ClassVar and drop it from the four conditions, leaving each condition's `callable(getattr(self.connection, "stream_arrow_batches", None))` part as it is.
- Keep every probe on `self.connection` and every `inspect.isawaitable` on its results.
- Hot path: row sources and cache-hit dispatch run per query. Changes there are removals only.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Arrow path | `select_to_arrow` with and without native streaming | Same branch as before |
| Custom connection type | `SyncAdapterConfig` subclass whose `connection_type` lacks `begin` | `begin()` returns `None` as before |
| Transactions | `begin/commit/rollback` on each engine | Native method called once, as before |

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

- `git grep -n "_prefer_row_arrow_fallback" src/py` returns nothing.
- `make bench-micro` shows no regression beyond threshold.
- The Verification commands pass. Pass counts match the pre-task run, minus tests deleted on purpose.

Provenance: [^root-spec].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification, and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md` — Scout audit: SQLSpec Extension.
[^driver-base]: `src/py/vertebra/extensions/sqlspec/_driver.py` — Driver bases, connection contexts, and adapter configs.
[^ext-docs]: `docs/reference/extensions.md` — Extensions reference documenting SyncAdapterConfig and AsyncAdapterConfig.
