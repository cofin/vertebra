---
type: Task
id: "ch04-db-adapters:t26"
chapter_id: ch04-db-adapters
title: "Cut probes, dead helpers, and typing gaps in Postgres arrow, change stream, and types"
description: "Close internal generators directly and extract _aclose_async_iter in arrow.py, delete dead _decode_identity_key and type SqlPostgresCheckpointStore in change_stream.py, and clean _validate_int/__all__ in types.py."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/db/adapters/postgres/arrow.py"
  - "src/py/vertebra/db/adapters/postgres/change_stream.py"
  - "src/py/vertebra/db/adapters/postgres/types.py"
  - "src/py/tests/unit/db/test_postgres_change_stream.py"
files:
  - src/py/vertebra/db/adapters/postgres/arrow.py
  - src/py/vertebra/db/adapters/postgres/change_stream.py
  - src/py/vertebra/db/adapters/postgres/types.py
  - src/py/tests/unit/db/test_postgres_change_stream.py
tests:
  - src/py/tests/unit/db/test_postgres_native_copy.py
  - src/py/tests/unit/db/test_postgres_native_arrow_streams.py
  - src/py/tests/unit/db/test_postgres_change_stream.py
  - src/py/tests/unit/db/test_postgres_types.py
estimated_loc: 140
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T19:40:00Z"
last_verified_commit: 061a3bfe
last_reviewed_commit: 5f5ca22b
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T19:58:00Z"
commit: 061a3bfe
sources:
  - id: scout-db-adapters
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md
    title: "Scout audit: Database Adapters"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md
    title: "Chapter contracts, keep list, and shared base rules"
tags:
  - adapters
  - postgres
  - dead-code
  - over-check
---

# Cut probes, dead helpers, and typing gaps in Postgres arrow, change stream, and types

## Objective & Scope Boundary

Apply concrete R1–R5 cuts across `postgres/arrow.py`, `postgres/change_stream.py`, and `postgres/types.py` while keeping user bind-value checks in `types.py`. Class `equivalent` or internal `behavior_change`. [^scout-db-adapters] [^chapter-spec]

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/postgres/arrow.py:107-112,184-187,279-284,352-357`: async iterator closing and internal generator `close()`/`aclose()` probes.
- `src/py/vertebra/db/adapters/postgres/change_stream.py:61-75,333` plus `_encode_identity_key`, `_extract_checkpoint_row`, `_extract_version`, and `test_postgres_change_stream.py:21,1533-1548`.
- `src/py/vertebra/db/adapters/postgres/types.py:36,637-642`: `"_project_public_row"` in `__all__` and integer range validation.

## Contracts & Edge Cases

- `postgres/arrow.py`:
  - At `:184-187` and `:352-357`: call `batches.close()` / `await batches.aclose()` directly on our own generators, removing `getattr`/`callable`/`isawaitable`/`suppress`.
  - Extract `_aclose_async_iter` to deduplicate `:107-112` and `:279-284`.
  - Keep `load_arrow_sync`/`load_arrow_async` names (mixed module-level functions stay under PA-11).
- `postgres/change_stream.py` and `test_postgres_change_stream.py`:
  - Delete dead `_decode_identity_key` (`:61-75`, including `except Exception` at `:67`) and its dead-helper test lines in `test_postgres_change_stream.py:21,1533-1548`.
  - Type `SqlPostgresCheckpointStore.__init__(driver)` with `_AsyncSqlCheckpointDriver(Protocol)` instead of `| Any` (`:333`).
  - Move `_encode_identity_key`, `_extract_checkpoint_row`, and `_extract_version` onto `SqlPostgresCheckpointStore` as private static methods, updating the test import in `test_postgres_change_stream.py`.
- `postgres/types.py`:
  - Extend `_validate_int(..., max_value=...)` and reuse it at `:637-642`.
  - Remove private `"_project_public_row"` from `__all__` (`:36`), keeping the `_project_public_row` function itself for `postgres/pipeline.py:27`.
  - Keep every check on user bind values at the wire boundary.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Arrow batch streams | Sync and async batch generators | Direct `batches.close()` / `await batches.aclose()` and shared `_aclose_async_iter` |
| Checkpoint store | `SqlPostgresCheckpointStore` with typed protocol driver | Identical checkpoint read/write without `_decode_identity_key` |
| Types validation | Integer range bounds and `__all__` | Extended `_validate_int` passes; `"_project_public_row"` absent from `__all__` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_postgres_native_copy.py src/py/tests/unit/db/test_postgres_native_arrow_streams.py src/py/tests/unit/db/test_postgres_change_stream.py src/py/tests/unit/db/test_postgres_types.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/postgres/arrow.py src/py/vertebra/db/adapters/postgres/change_stream.py src/py/vertebra/db/adapters/postgres/types.py && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/postgres/arrow.py src/py/vertebra/db/adapters/postgres/change_stream.py src/py/vertebra/db/adapters/postgres/types.py && uv run --no-sync mypy src/py/vertebra/db/adapters/postgres/arrow.py src/py/vertebra/db/adapters/postgres/change_stream.py src/py/vertebra/db/adapters/postgres/types.py
```

## Acceptance Criteria

- `postgres/arrow.py` closes internal generators directly and shares `_aclose_async_iter`.
- `_decode_identity_key` is absent from `src/py`, and `SqlPostgresCheckpointStore.__init__` types `driver` with `_AsyncSqlCheckpointDriver`.
- `postgres/types.py` omits `"_project_public_row"` from `__all__` while keeping `_project_public_row` importable for `pipeline.py:27`.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
