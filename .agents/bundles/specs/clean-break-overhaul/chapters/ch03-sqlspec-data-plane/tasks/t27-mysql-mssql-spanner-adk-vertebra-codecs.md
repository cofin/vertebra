---
type: Task
id: "ch03:t27"
chapter_id: ch03-sqlspec-data-plane
title: "Switch MySQL, MSSQL, and Spanner ADK stores to Vertebra codecs"
description: "Replace sqlspec.utils.serializers imports and calls in mysql/adk/{_common,artifact,memory,session}.py, mssql/adk/{_common,artifact,memory,session}.py, and spanner/adk/{_common,artifact,memory}.py with vertebra.utils.serializers encode_json and decode_json."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: regression_tdd
depends_on:
  - "ch03:t16"
  - "ch03:t17"
  - "ch03:t18"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adapters/mysql/adk/_common.py:1-62"
  - "src/py/vertebra/extensions/sqlspec/adapters/mysql/adk/artifact.py:1-25"
  - "src/py/vertebra/extensions/sqlspec/adapters/mysql/adk/artifact.py:245-270"
  - "src/py/vertebra/extensions/sqlspec/adapters/mysql/adk/memory.py:1-25"
  - "src/py/vertebra/extensions/sqlspec/adapters/mysql/adk/memory.py:330-360"
  - "src/py/vertebra/extensions/sqlspec/adapters/mysql/adk/session.py:1-25"
  - "src/py/vertebra/extensions/sqlspec/adapters/mysql/adk/session.py:520-550"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/_common.py:1-90"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/artifact.py:1-25"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/artifact.py:265-290"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/memory.py:1-25"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/memory.py:238-265"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/session.py:1-25"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/session.py:590-620"
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/_common.py:1-95"
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/artifact.py:1-25"
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/artifact.py:240-265"
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/memory.py:1-25"
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/memory.py:505-530"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/mysql/adk/_common.py
  - src/py/vertebra/extensions/sqlspec/adapters/mysql/adk/artifact.py
  - src/py/vertebra/extensions/sqlspec/adapters/mysql/adk/memory.py
  - src/py/vertebra/extensions/sqlspec/adapters/mysql/adk/session.py
  - src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/_common.py
  - src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/artifact.py
  - src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/memory.py
  - src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/session.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/_common.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/artifact.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/memory.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_mysql.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_mssql.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_spanner_adk_events.py
estimated_loc: 105
plan_revision: 4
plan_commit: adc70241
state_revision: 1
claimed_by: null
claimed_at: null
commit: cb2dd867
sources:
  - id: mysql-adk-common
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/mysql/adk/_common.py"
    title: "MySQL ADK shared serialization helpers"
  - id: mssql-adk-common
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/_common.py"
    title: "MSSQL ADK shared serialization helpers"
  - id: spanner-adk-common
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/_common.py"
    title: "Spanner ADK shared serialization helpers"
tags:
  - sqlspec
  - mysql
  - mssql
  - spanner
  - adk
  - serializers
---

# Task ch03:t27: Switch MySQL, MSSQL, and Spanner ADK stores to Vertebra codecs

## Objective & Scope Boundary

Perform a single mechanical codec swap replacing `sqlspec.utils.serializers` (`from_json`, `to_json`) with `vertebra.utils.serializers` (`decode_json`, `encode_json`) across MySQL, MSSQL, and Spanner (`_common`, `artifact`, `memory`) ADK store modules[^mysql-adk-common][^mssql-adk-common][^spanner-adk-common]. Keep edits strictly limited to codec imports and default deserializer/serializer references without refactoring CRUD SQL builders scheduled for `ADKSQLDialect` deduplication in `ch05-dead-code-and-dedup`.

In scope:
- Replacing `from_json` -> `decode_json` and `to_json` -> `encode_json` in:
  - `mysql/adk/_common.py` (lines 8, 41), `artifact.py` (lines 9, 256), `memory.py` (lines 9, 343), `session.py` (lines 13, 527, 539)
  - `mssql/adk/_common.py` (lines 8, 69–74), `artifact.py` (lines 8, 276), `memory.py` (lines 7, 249), `session.py` (lines 14, 597, 608)
  - `spanner/adk/_common.py` (lines 8, 55, 82), `artifact.py` (lines 9, 253), `memory.py` (lines 9, 514)
- Running MySQL, MSSQL, and Spanner ADK unit suites.

Out of scope:
- `spanner/adk/session.py` and `_adk/_exec.py` (owned by `ch03:t32`).
- `ADKSQLDialect` session/memory CRUD deduplication (owned by `ch05:t22`–`ch05:t30`).

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adapters/mysql/adk/{_common,artifact,memory,session}.py`: codec imports and row deserializer defaults.
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/{_common,artifact,memory,session}.py`: codec imports and row deserializer defaults.
- `src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/{_common,artifact,memory}.py`: codec imports and row deserializer defaults.

## Contracts & Edge Cases

1. Use `encode_json` and `decode_json` from `vertebra.utils.serializers` across all eleven modules.
2. Preserve behavior when drivers return pre-decoded `dict` vs. `str`/`bytes` JSON column payloads.
3. Keep edits strictly mechanical on imports and default codec references without touching CRUD builders removed in `ch05`.
4. Zero `sqlspec.utils.serializers` imports remain in `mysql/adk/`, `mssql/adk/`, or `spanner/adk/{_common,artifact,memory}.py`.

## Test Matrix

- `src/py/tests/unit/extensions/sqlspec/adapters/test_mysql.py`: MySQL ADK codec round-trips.
- `src/py/tests/unit/extensions/sqlspec/adapters/test_mssql.py`: MSSQL ADK codec round-trips.
- `src/py/tests/unit/extensions/sqlspec/adapters/test_spanner_adk_events.py`: Spanner ADK codec round-trips.

The codec sites are independent of adapter configuration. Run the chapter-wide serializer audit after t22 through t27 and t32 all land.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/mysql/adk src/py/vertebra/extensions/sqlspec/adapters/mssql/adk src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/_common.py src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/artifact.py src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/memory.py
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/mysql/adk src/py/vertebra/extensions/sqlspec/adapters/mssql/adk src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/_common.py src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/artifact.py src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/memory.py
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_mysql.py src/py/tests/unit/extensions/sqlspec/adapters/test_mssql.py src/py/tests/unit/extensions/sqlspec/adapters/test_spanner_adk_events.py -q --tb=short
```

## Acceptance Criteria

- [x] Zero `sqlspec.utils.serializers` imports remain in `mysql/adk/`, `mssql/adk/`, and `spanner/adk/{_common,artifact,memory}.py`.
- [x] `ruff check`, `mypy`, and all three test suites pass.
