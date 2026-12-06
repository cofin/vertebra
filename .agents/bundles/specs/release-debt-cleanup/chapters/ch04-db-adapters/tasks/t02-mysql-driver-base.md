---
type: Task
id: "ch04-db-adapters:t02"
chapter_id: ch04-db-adapters
title: "MySQL driver base for members with no I/O"
description: "Move identical members with no I/O from SyncMySQLDriver and AsyncMySQLDriver into _MySQLDriverBase in mysql/_base.py."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/db/adapters/mysql/_sync.py::SyncMySQLDriver"
  - "src/py/vertebra/db/adapters/mysql/_async.py::AsyncMySQLDriver"
  - "src/py/vertebra/db/driver/_common.py::CommonDriverMixin"
files:
  - src/py/vertebra/db/adapters/mysql/_base.py
  - src/py/vertebra/db/adapters/mysql/_sync.py
  - src/py/vertebra/db/adapters/mysql/_async.py
tests:
  - src/py/tests/unit/db/test_mysql_driver.py
  - src/py/tests/unit/db/test_db_unified_driver_contracts.py
estimated_loc: 260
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
  - mysql
  - twins
---

# MySQL driver base for members with no I/O

## Objective & Scope Boundary

Create `_MySQLDriverBase` and move every identical no-I/O member of the two MySQL drivers into it, starting with `__init__` and `__repr__`. Class `equivalent`. [^scout-db-adapters] [^chapter-spec]

## Bounded Read Manifest

- `SyncMySQLDriver` and `AsyncMySQLDriver` in full.
- `CommonDriverMixin.__init__` and `__slots__` in `db/driver/_common.py`.

## Contracts & Edge Cases

- Base shape follows chapter spec section 2.1: `class _MySQLDriverBase(CommonDriverMixin[MySQLConfig])` with `__slots__ = ()`, listed first in both driver bases.
- Move a member only when its sync and async bodies match after stripping docstrings and contain no `await` and no client call. Members that differ only by `await` stay in both classes.
- `dialect` and `dialect_tag` class variables move to the base.
- Attributes set in `__init__` (`_client`, `_owns_client`, `_client_token`, `_dialer`, `_savepoint_seq`, `_lastrowid`, `_has_broker`) are declared once in the base.
- Public classes, names, and `__all__` stay unchanged.
- Driver subclasses define no `__slots__`, so instance attributes keep working.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Construct with kwargs | `SyncMySQLDriver(host=..., port=...)` | Config merged as before |
| Azure token provider | `AzureEntraTokenProvider` without scope | Scope `AZURE_MYSQL_SCOPE` applied on both drivers |
| Redacted repr | `repr(AsyncMySQLDriver(...))` | Same text as before |
| MRO | `AsyncMySQLDriver.__mro__` | `_MySQLDriverBase` precedes `AsyncDatabaseDriver` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_mysql_driver.py src/py/tests/unit/db/test_db_unified_driver_contracts.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/mysql && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/mysql && uv run --no-sync mypy src/py/vertebra/db/adapters/mysql
```

## Acceptance Criteria

- No method body in `mysql/_sync.py` is identical to one in `mysql/_async.py` without `await`.
- Listed tests pass unchanged.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
