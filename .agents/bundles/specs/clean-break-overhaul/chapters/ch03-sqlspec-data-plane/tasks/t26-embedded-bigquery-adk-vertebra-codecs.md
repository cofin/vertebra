---
type: Task
id: "ch03:t26"
chapter_id: ch03-sqlspec-data-plane
title: "Switch SQLite, DuckDB, and BigQuery ADK stores to Vertebra codecs"
description: "Replace sqlspec.utils.serializers imports and calls in sqlite/adk/{artifact,memory,session}.py, duckdb/adk/{artifact,memory,session}.py, and bigquery/adk/memory.py with vertebra.utils.serializers encode_json and decode_json."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: regression_tdd
depends_on:
  - "ch03:t16"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adapters/sqlite/adk/artifact.py:1-125"
  - "src/py/vertebra/extensions/sqlspec/adapters/sqlite/adk/artifact.py:230-260"
  - "src/py/vertebra/extensions/sqlspec/adapters/sqlite/adk/memory.py:1-30"
  - "src/py/vertebra/extensions/sqlspec/adapters/sqlite/adk/memory.py:165-215"
  - "src/py/vertebra/extensions/sqlspec/adapters/sqlite/adk/memory.py:350-375"
  - "src/py/vertebra/extensions/sqlspec/adapters/sqlite/adk/session.py:1-30"
  - "src/py/vertebra/extensions/sqlspec/adapters/sqlite/adk/session.py:165-535"
  - "src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/artifact.py:1-130"
  - "src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/memory.py:1-30"
  - "src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/memory.py:150-225"
  - "src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/memory.py:345-400"
  - "src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/memory.py:660-690"
  - "src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/session.py:1-30"
  - "src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/session.py:215-605"
  - "src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk/memory.py:1-25"
  - "src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk/memory.py:352-375"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/sqlite/adk/artifact.py
  - src/py/vertebra/extensions/sqlspec/adapters/sqlite/adk/memory.py
  - src/py/vertebra/extensions/sqlspec/adapters/sqlite/adk/session.py
  - src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/artifact.py
  - src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/memory.py
  - src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/session.py
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk/memory.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_sqlite.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_duckdb.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery_adk_events.py
estimated_loc: 95
plan_revision: 4
plan_commit: adc70241
state_revision: 1
claimed_by: null
claimed_at: null
commit: cb2dd867
sources:
  - id: sqlite-adk-session
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/sqlite/adk/session.py"
    title: "SQLite ADK session store"
  - id: duckdb-adk-session
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/session.py"
    title: "DuckDB ADK session store"
  - id: bq-adk-memory
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk/memory.py"
    title: "BigQuery ADK memory store"
tags:
  - sqlspec
  - sqlite
  - duckdb
  - bigquery
  - adk
  - serializers
---

# Task ch03:t26: Switch SQLite, DuckDB, and BigQuery ADK stores to Vertebra codecs

## Objective & Scope Boundary

Perform a single mechanical codec swap replacing `sqlspec.utils.serializers` (`from_json`, `to_json`) with `vertebra.utils.serializers` (`decode_json`, `encode_json`) across SQLite, DuckDB, and BigQuery ADK store modules[^sqlite-adk-session][^duckdb-adk-session][^bq-adk-memory]. Keep edits strictly limited to codec imports and call sites without refactoring CRUD SQL builders scheduled for `ADKSQLDialect` deduplication in `ch05-dead-code-and-dedup`.

In scope:
- Replacing `from_json` -> `decode_json` and `to_json` -> `encode_json` in:
  - `sqlite/adk/artifact.py` (lines 9, 80, 109, 243)
  - `sqlite/adk/memory.py` (lines 11, 175, 177, 200, 202, 360, 362)
  - `sqlite/adk/session.py` (lines 14, 175, 257, 306, 326, 343, 390, 402, 490, 498, 524)
  - `duckdb/adk/artifact.py` (lines 9, 86, 116)
  - `duckdb/adk/memory.py` (lines 11, 156, 159, 212, 352, 391, 669, 675)
  - `duckdb/adk/session.py` (lines 15, 222, 262, 318, 339, 357, 456, 463, 477, 484, 580, 583, 597)
  - `bigquery/adk/memory.py` (lines 9, 362)
- Running SQLite, DuckDB, and BigQuery ADK round-trip unit suites.

Out of scope:
- MySQL, MSSQL, and Spanner ADK stores (owned by `ch03:t27` and `ch03:t32`).
- `ADKSQLDialect` session/memory CRUD deduplication (owned by `ch05:t22`–`ch05:t30`).

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adapters/sqlite/adk/{artifact,memory,session}.py`: `sqlspec.utils.serializers` imports and `to_json`/`from_json` call sites.
- `src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/{artifact,memory,session}.py`: `sqlspec.utils.serializers` imports and `to_json`/`from_json` call sites.
- `src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk/memory.py:1-25,352-375`: `from_json` import and call site.

## Contracts & Edge Cases

1. Preserve exact JSON string output (`encode_json` returns `str`) and exact decoded Python types (`decode_json` accepts `str | bytes | bytearray | memoryview`).
2. Keep edits strictly mechanical on the import and codec call sites (do not restructure session/memory CRUD builders touched by `ch05`).
3. Zero `sqlspec.utils.serializers` imports remain in `adapters/sqlite/adk/`, `adapters/duckdb/adk/`, or `adapters/bigquery/adk/memory.py`.

## Test Matrix

- `src/py/tests/unit/extensions/sqlspec/adapters/test_sqlite.py`: SQLite ADK artifact, memory, and session round-trips.
- `src/py/tests/unit/extensions/sqlspec/adapters/test_duckdb.py`: DuckDB ADK artifact, memory, and session round-trips.
- `src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery_adk_events.py`: BigQuery ADK memory decoding with `str` and `bytes`.

The codec sites are independent of adapter configuration. Run the chapter-wide serializer audit after t22 through t27 and t32 all land.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/sqlite/adk src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk/memory.py
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/sqlite/adk src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk/memory.py
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_sqlite.py src/py/tests/unit/extensions/sqlspec/adapters/test_duckdb.py src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery_adk_events.py -q --tb=short
```

## Acceptance Criteria

- [x] Zero `sqlspec.utils.serializers` imports remain across SQLite, DuckDB, and BigQuery ADK stores.
- [x] `ruff check`, `mypy`, and all three test suites pass.
