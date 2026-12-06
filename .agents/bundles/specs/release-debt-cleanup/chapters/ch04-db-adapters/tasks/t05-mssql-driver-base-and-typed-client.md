---
type: Task
id: "ch04-db-adapters:t05"
chapter_id: ch04-db-adapters
title: "MSSQL driver base and typed native client"
description: "Add _MSSQLDriverBase for identical no-I/O members, type the native client, delete probes on it, and delete _ = kwargs lines."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/db/adapters/mssql/_sync.py::SyncMSSQLDriver"
  - "src/py/vertebra/db/adapters/mssql/_async.py::AsyncMSSQLDriver"
  - "src/py/vertebra/_mssql.pyi::SyncMSSQLClient"
  - "src/py/vertebra/_mssql.pyi::AsyncMSSQLClient"
files:
  - src/py/vertebra/db/adapters/mssql/_base.py
  - src/py/vertebra/db/adapters/mssql/_sync.py
  - src/py/vertebra/db/adapters/mssql/_async.py
  - src/py/tests/unit/db/test_mssql_driver.py
tests:
  - src/py/tests/unit/db/test_mssql_driver.py
  - src/py/tests/unit/db/test_db_unified_driver_contracts.py
estimated_loc: 260
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T19:40:00Z"
last_verified_commit: 914c4e34
last_reviewed_commit: 5f5ca22b
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T19:58:00Z"
commit: 914c4e34
sources:
  - id: scout-db-adapters
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md
    title: "Scout audit: Database Adapters"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md
    title: "Chapter contracts, keep list, and shared base rules"
tags:
  - adapters
  - mssql
  - twins
  - over-check
---

# MSSQL driver base and typed native client

## Objective & Scope Boundary

Share no-I/O members of the MSSQL drivers through `_MSSQLDriverBase` and drop duck probes on the stub-typed client. Class `equivalent` for the base, `behavior_change` internal for probes. [^scout-db-adapters] [^chapter-spec]

## Bounded Read Manifest

- Both MSSQL driver classes and `_AsyncMSSQLTokenCursor`.
- Delete sites, by symbol, in `SyncMSSQLDriver` and `AsyncMSSQLDriver`: `hasattr(self._client, "in_transaction")`, `getattr(self._client, "routing_destination")`, `getattr(self._client, "closed")` in client creation and `_ensure_open`, `getattr(self._client, "release_lease")` in `close`, and `getattr(self._client, "set_aad_token")` in the AAD token refresh. `_mssql.pyi` declares each member.
- Keep sites: `getattr(self.config.token_provider, "invalidate")` (user-supplied config object) and `_AsyncMSSQLTokenCursor.__getattr__` delegation.

## Contracts & Edge Cases

- Base shape follows chapter spec section 2.1: `class _MSSQLDriverBase(CommonDriverMixin[MSSQLConfig])` with `__slots__ = ()`, listed first in both driver bases.
- Move a member only when its sync and async bodies match after stripping docstrings and contain no `await` and no client call. Members that differ only by `await` stay in both classes.
- `_client` is typed `SyncMSSQLClient | None` or `AsyncMSSQLClient | None`; stub-declared methods are called directly.
- `_AsyncMSSQLTokenCursor` stays in `_async.py`.
- Delete every `_ = kwargs` line in the listed driver files; keep the `**kwargs` parameters, which the base driver interface declares.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| AAD token refresh | expired token | Same refresh path on both drivers |
| Close | driver with broker | `release_lease` and `close` called directly |
| MRO | `SyncMSSQLDriver.__mro__` | Base precedes `SyncDatabaseDriver` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_mssql_driver.py src/py/tests/unit/db/test_db_unified_driver_contracts.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/mssql && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/mssql && uv run --no-sync mypy src/py/vertebra/db/adapters/mssql
```

## Acceptance Criteria

- No identical no-I/O method remains in both driver files.
- Every delete site listed in the manifest is gone; both `token_provider` `invalidate` probes remain.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
