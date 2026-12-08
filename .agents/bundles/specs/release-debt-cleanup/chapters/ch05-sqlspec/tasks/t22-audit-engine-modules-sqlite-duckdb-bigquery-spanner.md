---
type: Task
id: "ch05-sqlspec:t22"
chapter_id: ch05-sqlspec
title: "Clean up DuckDB, BigQuery, and Spanner engine modules"
description: "Remove BigQueryCore fallback probe and dead regex, hoist duplicate _arrow_cursor_to_pyarrow to _driver.py, type DuckDB native_driver and drop inherited savepoint overrides, narrow Spanner events JSON catch, and shorten DuckDB/Spanner config helpers."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: characterization
depends_on:
  - "ch05-sqlspec:t13"
  - "ch05-sqlspec:t14"
  - "ch05-sqlspec:t19"
read_set:
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/core.py
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/driver.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/driver.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/events.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/core.py
  - src/py/vertebra/extensions/sqlspec/adapters/duckdb/driver.py
  - src/py/vertebra/extensions/sqlspec/adapters/duckdb/core.py
  - src/py/vertebra/extensions/sqlspec/_driver.py
files:
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/core.py
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/driver.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/driver.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/events.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/core.py
  - src/py/vertebra/extensions/sqlspec/adapters/duckdb/driver.py
  - src/py/vertebra/extensions/sqlspec/adapters/duckdb/core.py
  - src/py/vertebra/extensions/sqlspec/_driver.py
tests:
  - src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
  - src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py
estimated_loc: 220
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
commit: 2956b3c4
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
  - id: spanner-core
    resource: src/py/vertebra/extensions/sqlspec/adapters/spanner/core.py
    title: "SQLSpec Spanner core helpers"
  - id: duckdb-driver
    resource: src/py/vertebra/extensions/sqlspec/adapters/duckdb/driver.py
    title: "SQLSpec DuckDB drivers"
tags:
  - sqlspec
  - cleanup
  - audit
  - over-check
---

# Clean up DuckDB, BigQuery, and Spanner engine modules

## Objective & Scope Boundary

Apply the targeted R1-R5 cuts verified across the SQLite, DuckDB, BigQuery, and Spanner engine modules [^scout]. The remaining nine modules (including all four SQLite engine modules) are clean and stay untouched. Class: `equivalent`. Requirements: R1-R5.

## Bounded Read Manifest

- `adapters/bigquery/core.py:100,306-318`: `hasattr(BigQueryCore, "validate_and_quote_table")`, dead fallback, and dead `_IDENT_PART_RE`.
- `adapters/bigquery/driver.py:86-105` and `adapters/spanner/driver.py:85-103`: verbatim-duplicate `_arrow_cursor_to_pyarrow` hoisted into `_driver.py` [^driver-base].
- `adapters/duckdb/driver.py:46,136-152,198-214`: `_DuckDBDriverMixin` `native_driver` typing and four duplicate savepoint overrides [^duckdb-driver].
- `adapters/spanner/events.py:51-54`: broad `except Exception:` around `from_json(stripped)`.
- `adapters/duckdb/core.py:278-371` (`_extract_duckdb_settings`) and `adapters/spanner/core.py:837-937` (`resolve_spanner_config`) [^spanner-core].

## Contracts & Edge Cases

- `adapters/bigquery/core.py:100,306-318`: delete `hasattr(BigQueryCore, "validate_and_quote_table")`, the dead fallback branch, and dead `_IDENT_PART_RE`; call `BigQueryCore.validate_and_quote_table` directly.
- `adapters/bigquery/driver.py:86-105` and `adapters/spanner/driver.py:85-103` -> `_driver.py`: hoist the verbatim-duplicate `_arrow_cursor_to_pyarrow` helper into `_driver.py` and import it in both drivers.
- `adapters/duckdb/driver.py:46,136-152,198-214`: declare `native_driver: Any` under `TYPE_CHECKING` on `_DuckDBDriverMixin` and read `self.native_driver` directly; delete the four verbatim-duplicate `release_savepoint` and `rollback_to_savepoint` overrides inherited from `BaseSyncDriver` and `BaseAsyncDriver`.
- `adapters/spanner/events.py:51-54`: narrow `except Exception:` around `from_json(stripped)` to `except (ValueError, TypeError):`.
- `adapters/duckdb/core.py:278-371` (`_extract_duckdb_settings`) and `adapters/spanner/core.py:837-937` (compact dict filter in `resolve_spanner_config`): refactor both functions to under 80 lines without changing behavior.
- Driver row paths are per query. Changes there are removals only; run `make bench-micro` before and after.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| BigQuery table validation | Quoted and invalid BigQuery table names | Delegated directly to `BigQueryCore.validate_and_quote_table` |
| Arrow cursor conversion | BigQuery and Spanner `select_to_arrow` | Shared `_driver._arrow_cursor_to_pyarrow` produces identical tables |
| DuckDB savepoints | Sync and async `release_savepoint` and `rollback_to_savepoint` | Inherited `BaseSyncDriver`/`BaseAsyncDriver` behavior unchanged |
| Spanner events & config | Event JSON decode and `resolve_spanner_config` | Same payloads and resolved config dict |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec && uv run --no-sync pyright src/py/vertebra/extensions/sqlspec
uv run --no-sync pytest \
  src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py \
  src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py \
  src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py \
  src/py/tests/unit/extensions/test_sqlspec_bigquery.py \
  src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py \
  src/py/tests/unit/extensions/test_sqlspec_spanner.py \
  src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py \
  -q --tb=short
```

Run `make bench-micro` before the first edit and after the last; compare with `make bench-check`. This is outside the 60-second check.

## Acceptance Criteria

- `_arrow_cursor_to_pyarrow` lives once in `_driver.py`; `_IDENT_PART_RE` and the four DuckDB savepoint overrides are removed.
- `_extract_duckdb_settings` and `resolve_spanner_config` are each under 80 lines.
- `make bench-micro` shows no regression beyond threshold.
- The Verification commands pass. Pass counts match the pre-task run, minus tests deleted on purpose.

Provenance: [^root-spec].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification, and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md` — Scout audit: SQLSpec Extension.
[^driver-base]: `src/py/vertebra/extensions/sqlspec/_driver/__init__.py` — Driver bases, connection contexts, and adapter configs.
[^spanner-core]: `src/py/vertebra/extensions/sqlspec/adapters/spanner/core.py` — SQLSpec Spanner core helpers.
[^duckdb-driver]: `src/py/vertebra/extensions/sqlspec/adapters/duckdb/driver.py` — SQLSpec DuckDB drivers.
