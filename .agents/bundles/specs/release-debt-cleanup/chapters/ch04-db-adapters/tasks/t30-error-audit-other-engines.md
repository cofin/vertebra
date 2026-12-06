---
type: Task
id: "ch04-db-adapters:t30"
chapter_id: ch04-db-adapters
title: "Narrow exception catches and verify R2 across cloud, embedded, and RESP engines"
description: "Switch BigQuery cleanup to except BaseException, add ImproperConfigurationError parity in duckdb/_async.py, narrow _resp_notify.py suppress, and verify t27 R2 cut."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch04-db-adapters:t12"
  - "ch04-db-adapters:t13"
  - "ch04-db-adapters:t17"
  - "ch04-db-adapters:t18"
  - "ch04-db-adapters:t20"
  - "ch04-db-adapters:t21"
  - "ch04-db-adapters:t23"
  - "ch04-db-adapters:t24"
  - "ch04-db-adapters:t27"
  - "ch04-db-adapters:t28"
read_set:
  - src/py/vertebra/db/adapters/bigquery/_sync.py
  - src/py/vertebra/db/adapters/bigquery/_async.py
  - src/py/vertebra/db/adapters/duckdb/_sync.py
  - src/py/vertebra/db/adapters/duckdb/_async.py
  - src/py/vertebra/db/driver/_resp_notify.py
  - src/py/vertebra/db/adapters/spanner/change_stream.py
  - src/py/vertebra/db/adapters/sqlite
  - src/py/vertebra/db/adapters/redis
  - src/py/vertebra/db/adapters/valkey
  - src/py/vertebra/db/adapters/datafusion
  - src/py/vertebra/db/driver/_gcp.py
  - src/py/vertebra/db/driver/_resp_driver.py
files:
  - src/py/vertebra/db/adapters/bigquery
  - src/py/vertebra/db/adapters/spanner
  - src/py/vertebra/db/adapters/duckdb
  - src/py/vertebra/db/adapters/sqlite
  - src/py/vertebra/db/adapters/redis
  - src/py/vertebra/db/adapters/valkey
  - src/py/vertebra/db/adapters/datafusion
  - src/py/vertebra/db/driver/_gcp.py
  - src/py/vertebra/db/driver/_resp_driver.py
  - src/py/vertebra/db/driver/_resp_notify.py
tests:
  - src/py/tests/unit/db/test_bigquery.py
  - src/py/tests/unit/db/test_spanner.py
  - src/py/tests/unit/db/test_spanner_queue_and_cdc.py
  - src/py/tests/unit/db/test_duckdb_driver.py
  - src/py/tests/unit/db/test_sqlite_driver.py
  - src/py/tests/unit/db/test_redis_valkey_driver.py
  - src/py/tests/unit/db/test_redis_valkey_resp3.py
estimated_loc: 70
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T19:40:00Z"
last_verified_commit: 6925e5fc
last_reviewed_commit: 5f5ca22b
verification_evidence: "949 cloud/embedded/RESP tests passed; widened BigQuery cursor cleanup to BaseException, propagated ImproperConfigurationError in async DuckDB secret refresh, narrowed Redis _detach_reader suppress; verified all remaining handlers match the chapter keep list."
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T19:58:00Z"
commit: 6925e5fc
sources:
  - id: scout-db-adapters
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md
    title: "Scout audit: Database Adapters"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md
    title: "Chapter contracts, keep list, and shared base rules"
tags:
  - adapters
  - errors
  - over-check
---

# Narrow exception catches and verify R2 across cloud, embedded, and RESP engines

## Objective & Scope Boundary

Apply concrete R2 narrowings across BigQuery, DuckDB, and `_resp_notify.py` after their logic tasks land, verify that `t27`'s Spanner change-stream cut landed, and record the verified keep list in `verification_evidence`. Class `equivalent` or internal `behavior_change`. [^scout-db-adapters] [^chapter-spec]

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/bigquery/_sync.py:799` and `bigquery/_async.py:802`.
- `src/py/vertebra/db/adapters/duckdb/_async.py:626` (compared against `duckdb/_sync.py:627`).
- `src/py/vertebra/db/driver/_resp_notify.py` (site moved from `redis/notify.py:584`).
- `git grep -nE 'except (Base)?Exception|suppress\('` across the listed packages to confirm only keep-list and `t37` sites remain.

## Contracts & Edge Cases

- `bigquery/_sync.py:799` and `bigquery/_async.py:802`: widen cleanup handler to `except BaseException:` (preserving rollback/cleanup on cancellation and re-raising).
- `duckdb/_async.py:626`: add `except ImproperConfigurationError: raise` for parity with `duckdb/_sync.py:627`.
- `db/driver/_resp_notify.py` (originally `redis/notify.py:584`): narrow broad `suppress(Exception)` to `suppress(OSError, RuntimeError, ValueError)`.
- Verify `t27` (`spanner/change_stream.py:268-273` narrowed to `except ValueError:` around `decode_json(col_val)` only) landed cleanly.
- Keep `_gcp.py::hydrate_query_rows` and `_resp_notify.py::_hydrate_payload` swallows untouched here; `t37` (PA-31) removes them.
- Rewrite any docstring in touched files that restates the signature or uses puffery into one plain sentence.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| BigQuery cancellation cleanup | `BaseException` raised during operation | Cleanup runs and original exception propagates |
| DuckDB async misconfiguration | `ImproperConfigurationError` raised in async driver | Re-raised directly, matching sync parity |
| RESP notify close/cleanup | `OSError` / `RuntimeError` / `ValueError` vs unexpected error | Expected errors suppressed; unexpected errors propagate |
| Hydration swallow | Bad schema type | Unchanged until `t37` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_bigquery.py src/py/tests/unit/db/test_spanner.py src/py/tests/unit/db/test_spanner_queue_and_cdc.py src/py/tests/unit/db/test_duckdb_driver.py src/py/tests/unit/db/test_sqlite_driver.py src/py/tests/unit/db/test_redis_valkey_driver.py src/py/tests/unit/db/test_redis_valkey_resp3.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/bigquery src/py/vertebra/db/adapters/spanner src/py/vertebra/db/adapters/duckdb src/py/vertebra/db/adapters/sqlite src/py/vertebra/db/adapters/redis src/py/vertebra/db/adapters/valkey src/py/vertebra/db/adapters/datafusion && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/bigquery src/py/vertebra/db/adapters/spanner src/py/vertebra/db/adapters/duckdb src/py/vertebra/db/adapters/sqlite src/py/vertebra/db/adapters/redis src/py/vertebra/db/adapters/valkey src/py/vertebra/db/adapters/datafusion && uv run --no-sync mypy src/py/vertebra/db/adapters/bigquery src/py/vertebra/db/adapters/spanner src/py/vertebra/db/adapters/duckdb src/py/vertebra/db/adapters/sqlite src/py/vertebra/db/adapters/redis src/py/vertebra/db/adapters/valkey src/py/vertebra/db/adapters/datafusion
```

## Acceptance Criteria

- BigQuery cleanup uses `except BaseException:`, `duckdb/_async.py` matches `_sync.py` `ImproperConfigurationError` propagation, `_resp_notify.py` uses `suppress(OSError, RuntimeError, ValueError)`, and every remaining swallow is a verified keep-list item or a `t37` site.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
