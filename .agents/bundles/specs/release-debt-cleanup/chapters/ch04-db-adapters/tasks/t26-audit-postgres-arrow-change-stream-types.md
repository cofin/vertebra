---
type: Task
id: "ch04-db-adapters:t26"
chapter_id: ch04-db-adapters
title: "Audit and cut Postgres arrow, change stream, and types"
description: "Audit postgres/arrow.py, change_stream.py, and types.py for R1-R5 debt while keeping user bind-value checks in types.py."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/db/adapters/postgres/arrow.py::iter_arrow_ipc_batches"
  - "src/py/vertebra/db/adapters/postgres/change_stream.py::PostgresChangeSource"
  - "src/py/vertebra/db/adapters/postgres/types.py::PostgresColumn"
files:
  - src/py/vertebra/db/adapters/postgres/arrow.py
  - src/py/vertebra/db/adapters/postgres/change_stream.py
  - src/py/vertebra/db/adapters/postgres/types.py
tests:
  - src/py/tests/unit/db/test_postgres_native_copy.py
  - src/py/tests/unit/db/test_postgres_native_arrow_streams.py
  - src/py/tests/unit/db/test_postgres_change_stream.py
  - src/py/tests/unit/db/test_postgres_types.py
estimated_loc: 200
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
  - id: scout-db-adapters
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md
    title: "Scout audit: Database Adapters"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md
    title: "Chapter contracts, keep list, and shared base rules"
tags:
  - adapters
  - audit
  - over-check
---

# Audit Postgres arrow, change stream, and types

## Objective & Scope Boundary

The scout did not audit these files. Read them and cut internal over-checking, swallowed errors, twin copies, and dead private code. Class `equivalent` or internal `behavior_change` only. [^scout-db-adapters] [^chapter-spec]

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/postgres/arrow.py` in full.
- `src/py/vertebra/db/adapters/postgres/change_stream.py` in full.
- `src/py/vertebra/db/adapters/postgres/types.py` in full.

## Contracts & Edge Cases

- Apply R1-R5 from the root spec: `isinstance`/`hasattr`/`getattr`-with-default/`callable` on values our code produces; `except Exception` or `suppress(Exception)` around our own code; identical Sync/Async no-I/O members (move to a private base); dead private helpers proven by `git grep -n -F`; module-level helpers used by one class (move onto the class).
- The chapter keep list in spec section 2.2 limits every cut. A cut that changes a public name, argument, return value, error, or fallback is not made; record it under the task's `verification_evidence` for a new register row.
- In `types.py`, keep every check on user bind values at the wire boundary; cut only checks on values our own code built.
- `load_arrow_sync`/`load_arrow_async` names stay; `t36` owns renames.
- Share identical code between `MemoryPostgresCheckpointStore` and `SqlPostgresCheckpointStore` only when bodies match.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Existing behavior | listed tests | Pass, with tests of deleted guards removed |
| Grep check | `git grep -nE 'except Exception|suppress\(Exception\)'` on the files | Only keep-list sites remain |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_postgres_native_copy.py src/py/tests/unit/db/test_postgres_native_arrow_streams.py src/py/tests/unit/db/test_postgres_change_stream.py src/py/tests/unit/db/test_postgres_types.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/postgres/arrow.py src/py/vertebra/db/adapters/postgres/change_stream.py src/py/vertebra/db/adapters/postgres/types.py && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/postgres/arrow.py src/py/vertebra/db/adapters/postgres/change_stream.py src/py/vertebra/db/adapters/postgres/types.py && uv run --no-sync mypy src/py/vertebra/db/adapters/postgres/arrow.py src/py/vertebra/db/adapters/postgres/change_stream.py src/py/vertebra/db/adapters/postgres/types.py
```

## Acceptance Criteria

- Every remaining guard in the files is on user input, wire data, FFI, optional imports, or a keep-list item.
- Tests that only exercised deleted guards are deleted in the same commit.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
