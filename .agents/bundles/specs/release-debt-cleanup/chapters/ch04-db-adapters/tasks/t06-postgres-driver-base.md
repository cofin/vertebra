---
type: Task
id: "ch04-db-adapters:t06"
chapter_id: ch04-db-adapters
title: "Postgres driver base and typed native client"
description: "Move identical no-I/O members into _PostgresDriverBase, deduplicate SyncPostgreSQLDriver._open_direct_async_client, type Postgres native clients/cursors and drop stub-declared probes, and remove _ = kwargs lines."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/db/adapters/postgres/_sync.py::SyncPostgreSQLDriver"
  - "src/py/vertebra/db/adapters/postgres/_async.py::AsyncPostgreSQLDriver"
  - "src/py/vertebra/db/driver/_common.py::CommonDriverMixin"
  - src/py/vertebra/_postgres.pyi
files:
  - src/py/vertebra/db/adapters/postgres/_base.py
  - src/py/vertebra/db/adapters/postgres/_sync.py
  - src/py/vertebra/db/adapters/postgres/_async.py
  - src/py/tests/unit/db/postgres_ports.py
tests:
  - src/py/tests/unit/db/test_postgres_driver.py
  - src/py/tests/unit/db/test_postgres_native_adapters.py
  - src/py/tests/unit/db/test_postgres_native_queries.py
  - src/py/tests/unit/db/test_db_unified_driver_contracts.py
estimated_loc: 440
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T19:40:00Z"
last_verified_commit: 251fd6c4
last_reviewed_commit: 5f5ca22b
verification_evidence: "416 Postgres unit/contract tests passed; zero added per-query call frames (_single_call unchanged, MRO dispatch via _PostgresDriverBase.__slots__=()); pre-cleanup benchmark check clean on DB/import metrics."
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T19:58:00Z"
commit: 251fd6c4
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
  - twins
  - over-check
  - hot-path
---

# Postgres driver base and typed native client

## Objective & Scope Boundary

Create `_PostgresDriverBase` for the Postgres driver twins, deduplicate `SyncPostgreSQLDriver._open_direct_async_client` (`postgres/_sync.py:929-1062`, which duplicates `postgres/_async.py:980-1060`), type native clients/cursors with `_postgres.pyi` classes and drop stub-declared probes, and remove `_ = kwargs` lines. Class `behavior_change`, internal. The Postgres driver serves every query, so run `make bench-micro` before and after. [^scout-db-adapters] [^chapter-spec]

## Bounded Read Manifest

- Both Postgres driver classes in full, including `__slots__`, plus `SyncPostgreSQLDriver._open_direct_async_client` (`postgres/_sync.py:929-1062`) and its counterpart in `postgres/_async.py:980-1060`. `_PooledSyncPipelineLease` and `_PooledAsyncPipelineLease` stay where they are.
- `_postgres.pyi` client, pool, and arrow stream classes, and `_vertebra.pyi::ArrowCursor` (`columns`, `row_count`).
- Delete sites, by symbol, in `SyncPostgreSQLDriver` and `AsyncPostgreSQLDriver`: `getattr(native_cursor, "columns", ())` and `getattr(native_cursor, "row_count", None)` in the Arrow batch stream, `getattr(target, "cancel")` in `cancel`, and `getattr(client, "release_lease")` and `getattr(client, "close")` in `_release_pooled_client`.
- Keep sites: every `getattr(<cfg>.token_provider, "invalidate")` in the pool and direct-connection token refresh paths (user-supplied config object); `callable(getattr(self._pool, "acquire", None))` `ImproperConfigurationError` check in `_ensure_pool` (validates public `pool=`); `getattr(pool, "closed", False)` in `close` and `getattr(self._pool, "evict")` in `_release_pooled_client` (injected `pool=`, and `evict` is absent from the stub); and the `in_transaction` probe (absent from the stub).

## Contracts & Edge Cases

- Base shape follows chapter spec section 2.1: `class _PostgresDriverBase(CommonDriverMixin[PostgreSQLConfig])` with `__slots__ = ()`, listed first in both driver bases.
- Move a member only when its sync and async bodies match after stripping docstrings and contain no `await` and no client call. Members that differ only by `await` stay in both classes. Move shared `__slots__` names to the base and keep mode-specific slots on each driver.
- Deduplicate `SyncPostgreSQLDriver._open_direct_async_client` (`postgres/_sync.py:929-1062`) against `postgres/_async.py:980-1060` by moving the shared direct async client setup helper onto `_PostgresDriverBase` (or one shared helper in `postgres/_base.py`) so only one implementation builds direct async clients.
- Type client fields with `_postgres.pyi` stub classes instead of `Any`. Read `native_cursor.columns` and `native_cursor.row_count` directly, and call `target.cancel()`, `client.release_lease()`, and `client.close()` directly.
- Keep `suppress(Exception)` inside `except BaseException:` cleanup blocks and keep the `in_transaction` probe.
- Delete every `_ = kwargs` line in the listed driver files; keep `**kwargs` parameters required by the base driver interface.
- Update fakes in `postgres_ports.py` to expose every attribute and method the driver reads.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Properties and slots | `in_transaction`, `config`, undeclared attribute | Same values; `AttributeError` on undeclared attribute |
| Direct async client helper | Direct client creation from both sync and async drivers | Single shared implementation; identical options and token handling |
| Cursor metadata | native cursor with `columns` and `row_count` | Direct attribute reads match previous output |
| `in_transaction` | client without the attribute | Probe still returns the default |
| Bench | `make bench-micro` before and after | No regression beyond `make bench-check` threshold |

## Verification

```bash
make bench-micro
uv run --no-sync pytest src/py/tests/unit/db/test_postgres_driver.py src/py/tests/unit/db/test_postgres_native_adapters.py src/py/tests/unit/db/test_postgres_native_queries.py src/py/tests/unit/db/test_db_unified_driver_contracts.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/postgres/_base.py src/py/vertebra/db/adapters/postgres/_sync.py src/py/vertebra/db/adapters/postgres/_async.py && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/postgres/_base.py src/py/vertebra/db/adapters/postgres/_sync.py src/py/vertebra/db/adapters/postgres/_async.py && uv run --no-sync mypy src/py/vertebra/db/adapters/postgres/_base.py src/py/vertebra/db/adapters/postgres/_sync.py src/py/vertebra/db/adapters/postgres/_async.py
make bench-micro
```

## Acceptance Criteria

- No identical no-I/O method remains in both driver files, and `_open_direct_async_client` is deduplicated into one shared helper.
- Every delete site listed in the manifest is gone, every keep site remains, and `postgres_ports.py` fakes pass all tests.
- Bench results recorded in `verification_evidence`.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
