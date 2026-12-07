---
type: Task
id: "ch10-tests-data:t33"
chapter_id: ch10-tests-data
title: "Split Spanner, BigQuery, SQLite, DuckDB, and Redis/Valkey tests"
description: "Move and split Spanner, BigQuery, SQLite, DuckDB, and Redis/Valkey db tests into mirrored engine directories and update Makefile targets."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch10-tests-data:t32"
read_set:
  - src/py/tests/unit/db/test_spanner.py
  - src/py/tests/unit/db/test_spanner_queue_and_cdc.py
  - src/py/tests/unit/db/test_sqlite_driver.py
  - src/py/tests/unit/db/test_duckdb_driver.py
  - src/py/tests/unit/db/test_bigquery.py
  - src/py/tests/unit/db/test_redis_valkey_driver.py
  - src/py/tests/unit/db/test_redis_valkey_resp3.py
  - Makefile
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/db/test_spanner.py
  - src/py/tests/unit/db/test_spanner_queue_and_cdc.py
  - src/py/tests/unit/db/adapters/spanner/__init__.py
  - src/py/tests/unit/db/adapters/spanner/test_config.py
  - src/py/tests/unit/db/adapters/spanner/test_driver.py
  - src/py/tests/unit/db/adapters/spanner/test_cursor.py
  - src/py/tests/unit/db/adapters/spanner/test_transactions.py
  - src/py/tests/unit/db/adapters/spanner/test_mutations.py
  - src/py/tests/unit/db/adapters/spanner/test_queue.py
  - src/py/tests/unit/db/adapters/spanner/test_change_stream.py
  - src/py/tests/unit/db/test_sqlite_driver.py
  - src/py/tests/unit/db/test_duckdb_driver.py
  - src/py/tests/unit/db/adapters/sqlite/__init__.py
  - src/py/tests/unit/db/adapters/sqlite/conftest.py
  - src/py/tests/unit/db/adapters/sqlite/test_config.py
  - src/py/tests/unit/db/adapters/sqlite/test_driver.py
  - src/py/tests/unit/db/adapters/sqlite/test_cursor.py
  - src/py/tests/unit/db/adapters/sqlite/test_pipeline.py
  - src/py/tests/unit/db/adapters/duckdb/__init__.py
  - src/py/tests/unit/db/adapters/duckdb/conftest.py
  - src/py/tests/unit/db/adapters/duckdb/test_config.py
  - src/py/tests/unit/db/adapters/duckdb/test_driver.py
  - src/py/tests/unit/db/adapters/duckdb/test_cursor.py
  - src/py/tests/unit/db/adapters/duckdb/test_pipeline.py
  - src/py/tests/unit/db/test_bigquery.py
  - src/py/tests/unit/db/adapters/bigquery/__init__.py
  - src/py/tests/unit/db/adapters/bigquery/test_config.py
  - src/py/tests/unit/db/adapters/bigquery/test_driver.py
  - src/py/tests/unit/db/adapters/bigquery/test_cursor.py
  - src/py/tests/unit/db/adapters/bigquery/test_object_tables.py
  - src/py/tests/unit/db/test_redis_valkey_driver.py
  - src/py/tests/unit/db/test_redis_valkey_resp3.py
  - src/py/tests/unit/db/adapters/redis_valkey/__init__.py
  - src/py/tests/unit/db/adapters/redis_valkey/test_driver.py
  - src/py/tests/unit/db/adapters/redis_valkey/test_resp3.py
  - src/py/tests/unit/db/adapters/redis_valkey/test_queue.py
  - Makefile
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
tests:
  - src/py/tests/unit/db/adapters/spanner/
  - src/py/tests/unit/db/adapters/sqlite/
  - src/py/tests/unit/db/adapters/duckdb/
  - src/py/tests/unit/db/adapters/bigquery/
  - src/py/tests/unit/db/adapters/redis_valkey/
estimated_loc: 2400
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T06:55:00Z"
last_verified_commit: 538a806a
last_reviewed_commit: bc69d87d
verification_evidence: "Spanner, BigQuery, SQLite, DuckDB, Redis/Valkey moved/split + Makefile updated; 9187 collected, 930 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T07:17:00Z"
commit: 538a806a
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root cleanup spec, R1-R9 and Owner Approval Register"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
    title: "Chapter rules, keep list, and target layout"
  - id: makefile
    resource: Makefile
    title: "Engine test targets that name test files"
  - id: test-matrix
    resource: .agents/bundles/knowledge/testing/polyglot-test-matrix.md
    title: "Test matrix with cited test source paths"
tags:
  - tests
  - database
  - layout
---

# Split Spanner, BigQuery, SQLite, DuckDB, and Redis/Valkey tests

## Objective & Scope Boundary

Split Spanner, SQLite, DuckDB, BigQuery, and Redis/Valkey tests into `db/adapters/{spanner,sqlite,duckdb,bigquery,redis_valkey}/`, ensuring every engine directory has an `__init__.py` and updating Makefile targets in the same commit. This task follows the chapter rules[^chapter-spec] and the root spec[^root-spec].

## Bounded Read Manifest

- Spanner, SQLite, DuckDB, BigQuery, and Redis/Valkey test files listed in `files:`
- `Makefile` `sqlite-test`, `duckdb-test`, `redis-test`, and `valkey-test` targets[^makefile]
- `.agents/bundles/knowledge/testing/polyglot-test-matrix.md`[^test-matrix]

## Contracts & Edge Cases

- Ensure empty `__init__.py` exists in `db/adapters/spanner/`, `db/adapters/sqlite/`, `db/adapters/duckdb/`, `db/adapters/bigquery/`, and `db/adapters/redis_valkey/`.
- Spanner: `test_spanner.py` -> `test_config.py`, `test_driver.py`, `test_cursor.py`, `test_transactions.py`, `test_mutations.py` (helpers shared across files move to `_doubles.py`); `test_spanner_queue_and_cdc.py` -> `test_queue.py`, `test_change_stream.py`.
- SQLite and DuckDB: route by subject to `test_config.py`, `test_driver.py`, `test_cursor.py`, `test_pipeline.py`; add `conftest.py` only if fixtures are shared. Update Makefile `sqlite-test` and `duckdb-test` to run the engine directories while keeping `-k sqlite` and `-k duckdb` filters[^makefile].
- BigQuery: route `test_bigquery.py` to `test_config.py`, `test_driver.py`, `test_cursor.py`, `test_object_tables.py` (and `test_embeddings.py` / `test_tools.py` when present).
- Redis/Valkey: `test_redis_valkey_driver.py` -> `redis_valkey/test_driver.py` and `redis_valkey/test_queue.py`; `test_redis_valkey_resp3.py` -> `redis_valkey/test_resp3.py`. `redis_valkey/` is the one shared directory because one parametrized suite covers both packages. Update Makefile `redis-test` and `valkey-test` to name the new directory while keeping `framework/test_queue_backends_and_channels.py`[^makefile].
- Move test functions verbatim and update every reference to each moved file (`git grep -n -F '<old basename>' -- . ':!.agents/bundles/log.md' ':!.agents/bundles/specs/release-debt-cleanup'`), including `polyglot-test-matrix.md`[^test-matrix].

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Count preserved | `pytest src/py/tests/unit/db --collect-only -q \| tail -1` before vs after | Equal. |
| Makefile targets | `make -n sqlite-test duckdb-test redis-test valkey-test` | Reference engine directories. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/adapters/spanner src/py/tests/unit/db/adapters/sqlite src/py/tests/unit/db/adapters/duckdb src/py/tests/unit/db/adapters/bigquery src/py/tests/unit/db/adapters/redis_valkey -q --tb=short -n auto
make -n sqlite-test duckdb-test redis-test valkey-test >/dev/null
uv run --no-sync python -m tools.scripts.review_setup validate
```

## Acceptance Criteria

- All five engine directories exist with `__init__.py` and mirrored test files.
- Makefile targets and bundle references point at the new paths with zero lost tests.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^makefile]: `Makefile` — Engine test targets that name test files.
[^test-matrix]: `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` — Test matrix with cited test source paths.
