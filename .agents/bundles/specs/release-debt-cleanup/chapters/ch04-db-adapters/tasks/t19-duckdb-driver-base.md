---
type: Task
id: "ch04-db-adapters:t19"
chapter_id: ch04-db-adapters
title: "DuckDB driver base for members with no I/O"
description: "Move identical no-I/O members of SyncDuckDBDriver and AsyncDuckDBDriver into _DuckDBDriverBase in duckdb/_base.py."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on:
  - "ch04-db-adapters:t18"
read_set:
  - "src/py/vertebra/db/adapters/duckdb/_sync.py::SyncDuckDBDriver"
  - "src/py/vertebra/db/adapters/duckdb/_async.py::AsyncDuckDBDriver"
files:
  - src/py/vertebra/db/adapters/duckdb/_base.py
  - src/py/vertebra/db/adapters/duckdb/_sync.py
  - src/py/vertebra/db/adapters/duckdb/_async.py
tests:
  - src/py/tests/unit/db/test_duckdb_driver.py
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
  - duckdb
  - twins
---

# DuckDB driver base for members with no I/O

## Objective & Scope Boundary

Create `_DuckDBDriverBase` for the DuckDB driver twins. Class `equivalent`. [^scout-db-adapters] [^chapter-spec]

## Bounded Read Manifest

- Both DuckDB driver classes after `t18`.

## Contracts & Edge Cases

- Base shape follows chapter spec section 2.1: `class _DuckDBDriverBase(CommonDriverMixin[DuckDBConfig])` with `__slots__ = ()`, listed first in both driver bases.
- Move a member only when its sync and async bodies match after stripping docstrings and contain no `await` and no client call. Members that differ only by `await` stay in both classes.
- `executed_bootstrap_statements`, `_on_native_error` when identical, and secret bookkeeping members move when identical.
- Bound-method slots stay set per instance in `_bind_client`; no property indirection on the call path.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Bootstrap statements | both drivers | Same tuple |
| Bench | `make bench-micro` | No regression beyond threshold |

## Verification

```bash
make bench-micro
uv run --no-sync pytest src/py/tests/unit/db/test_duckdb_driver.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/duckdb/_base.py src/py/vertebra/db/adapters/duckdb/_sync.py src/py/vertebra/db/adapters/duckdb/_async.py && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/duckdb/_base.py src/py/vertebra/db/adapters/duckdb/_sync.py src/py/vertebra/db/adapters/duckdb/_async.py && uv run --no-sync mypy src/py/vertebra/db/adapters/duckdb/_base.py src/py/vertebra/db/adapters/duckdb/_sync.py src/py/vertebra/db/adapters/duckdb/_async.py
make bench-micro
```

## Acceptance Criteria

- No identical no-I/O method remains in both driver files.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
