---
type: Task
id: "ch04-db-adapters:t07"
chapter_id: ch04-db-adapters
title: "Type the Postgres native client and drop probes"
description: "Replace getattr probes on Postgres native clients and cursors with direct stub-declared calls, keeping the in_transaction probe."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: regression_tdd
depends_on:
  - "ch04-db-adapters:t06"
read_set:
  - src/py/vertebra/_postgres.pyi
  - src/py/vertebra/db/adapters/postgres/_base.py
  - "src/py/vertebra/db/adapters/postgres/_sync.py::SyncPostgreSQLDriver"
  - "src/py/vertebra/db/adapters/postgres/_async.py::AsyncPostgreSQLDriver"
files:
  - src/py/vertebra/db/adapters/postgres/_base.py
  - src/py/vertebra/db/adapters/postgres/_sync.py
  - src/py/vertebra/db/adapters/postgres/_async.py
  - src/py/tests/unit/db/postgres_ports.py
tests:
  - src/py/tests/unit/db/test_postgres_driver.py
  - src/py/tests/unit/db/test_postgres_native_adapters.py
  - src/py/tests/unit/db/test_postgres_native_queries.py
estimated_loc: 160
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
  - postgres
  - over-check
---

# Type the Postgres native client and drop probes

## Objective & Scope Boundary

Delete `getattr` and `callable` probes on Postgres native objects whose names the stub declares. Class `behavior_change`, internal. [^scout-db-adapters] [^chapter-spec]

## Bounded Read Manifest

- `_postgres.pyi` client, pool, and arrow stream classes, and `_vertebra.pyi::ArrowCursor` (`columns`, `row_count`).
- Delete sites, by symbol, in `SyncPostgreSQLDriver` and `AsyncPostgreSQLDriver`: `getattr(native_cursor, "columns", ())` and `getattr(native_cursor, "row_count", None)` in the Arrow batch stream, `getattr(target, "cancel")` in `cancel`, and `getattr(client, "release_lease")` and `getattr(client, "close")` in `_release_pooled_client`.
- Keep sites: every `getattr(<cfg>.token_provider, "invalidate")` in the pool and direct-connection token refresh paths (user-supplied config object); the `callable(getattr(self._pool, "acquire", None))` `ImproperConfigurationError` check in `_ensure_pool`, which validates the public `pool=` argument; `getattr(pool, "closed", False)` in `close` and `getattr(self._pool, "evict")` in `_release_pooled_client`, which act on the injected `pool=` object (`evict` is also absent from the stub); and the `in_transaction` probe.

## Contracts & Edge Cases

- Read `native_cursor.columns` and `native_cursor.row_count` directly.
- Keep the probe for `in_transaction`, which the stub lacks.
- Type client fields with the stub classes instead of `Any`.
- Update fakes in `postgres_ports.py` to expose every attribute the driver reads.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Cursor metadata | native cursor with columns | Same `columns` and `row_count` |
| in_transaction | client without the attribute | Probe still returns the default |
| Partial fake | fake lacking `row_count` | Fake updated; test passes |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_postgres_driver.py src/py/tests/unit/db/test_postgres_native_adapters.py src/py/tests/unit/db/test_postgres_native_queries.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/postgres/_base.py src/py/vertebra/db/adapters/postgres/_sync.py src/py/vertebra/db/adapters/postgres/_async.py && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/postgres/_base.py src/py/vertebra/db/adapters/postgres/_sync.py src/py/vertebra/db/adapters/postgres/_async.py && uv run --no-sync mypy src/py/vertebra/db/adapters/postgres/_base.py src/py/vertebra/db/adapters/postgres/_sync.py src/py/vertebra/db/adapters/postgres/_async.py
```

## Acceptance Criteria

- Every delete site listed in the manifest is gone, and every keep site remains.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
