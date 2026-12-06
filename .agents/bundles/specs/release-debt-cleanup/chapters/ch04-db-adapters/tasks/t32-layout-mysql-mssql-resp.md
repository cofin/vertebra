---
type: Task
id: "ch04-db-adapters:t32"
chapter_id: ch04-db-adapters
title: "Layout pass for MySQL, MSSQL, Redis, and Valkey"
description: "Reorder classes and modules public-then-private and drop private mixed suffixes in mysql/, mssql/, redis/, valkey/, _resp_driver.py, and _resp_notify.py."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: static_validation
depends_on:
  - "ch04-db-adapters:t29"
  - "ch04-db-adapters:t30"
read_set:
  - src/py/vertebra/db/adapters/mysql
  - src/py/vertebra/db/adapters/mssql
  - src/py/vertebra/db/adapters/redis
  - src/py/vertebra/db/adapters/valkey
  - src/py/vertebra/db/driver/_resp_driver.py
  - src/py/vertebra/db/driver/_resp_notify.py
files:
  - src/py/vertebra/db/adapters/mysql
  - src/py/vertebra/db/adapters/mssql
  - src/py/vertebra/db/adapters/redis
  - src/py/vertebra/db/adapters/valkey
  - src/py/vertebra/db/driver/_resp_driver.py
  - src/py/vertebra/db/driver/_resp_notify.py
tests:
  - src/py/tests/unit/db/test_mysql_driver.py
  - src/py/tests/unit/db/test_mssql_driver.py
  - src/py/tests/unit/db/test_redis_valkey_driver.py
  - src/py/tests/unit/db/test_redis_valkey_resp3.py
estimated_loc: 200
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T19:40:00Z"
last_verified_commit: 94b08b96
last_reviewed_commit: 5f5ca22b
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T19:58:00Z"
commit: 94b08b96
sources:
  - id: scout-db-adapters
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md
    title: "Scout audit: Database Adapters"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md
    title: "Chapter contracts, keep list, and shared base rules"
  - id: layout-pattern
    resource: .agents/bundles/knowledge/patterns/python/module-and-class-layout.md
    title: "Python module and class layout rules"
tags:
  - adapters
  - layout
  - readability
---

# Layout pass for MySQL, MSSQL, Redis, and Valkey

## Objective & Scope Boundary

Apply the layout rules to these packages, including `valkey/_sync.py::SyncValkeyDriver`, which the scout flags with 40 misplaced members. Class `equivalent`. [^scout-db-adapters] [^chapter-spec] [^layout-pattern]

## Bounded Read Manifest

- Each file in the listed packages, top to bottom.

## Contracts & Edge Cases

- Module order: docstring, imports, `TYPE_CHECKING` block, `__all__`, public definitions, private definitions.
- Class order: `__slots__`, class variables, `__init__`, properties, public methods, private methods.
- Module-level private helpers used by one class become private static methods of that class.
- Apply the naming rule for private methods: on a sync-only or async-only class, drop the `_sync`/`_async` suffix to the regular name; on a mixed class that defines both sync and async variants of the same operation, suffix both `_sync` and `_async` and remove the unsuffixed name.
- Mixed-class rename (avoiding collision): rename `AsyncMySQLDriver._get_client` (`mysql/_async.py:560`) to `_get_client_sync` and keep `_get_client_async` (do NOT rename `_get_client_async` to `_get_client`).
- Sync-only/async-only suffix drops: rename `AsyncMySQLDriver._close_owned_client_async` -> `_close_owned_client`, `SyncMSSQLDriver._refresh_aad_token_sync` -> `_refresh_aad_token`, `AsyncMSSQLDriver._refresh_aad_token_async` -> `_refresh_aad_token`, and the six Redis/Valkey `_apply_token_*`/`_ensure_token_*` methods moved into `_resp_driver.py` (`_SyncRESPDriverBase` and `_AsyncRESPDriverBase`).
- No body changes beyond the moves and private renames.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Behavior | listed tests | Pass unchanged |
| Lint | ruff and mypy on the packages | Clean |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_mysql_driver.py src/py/tests/unit/db/test_mssql_driver.py src/py/tests/unit/db/test_redis_valkey_driver.py src/py/tests/unit/db/test_redis_valkey_resp3.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/mysql src/py/vertebra/db/adapters/mssql src/py/vertebra/db/adapters/redis src/py/vertebra/db/adapters/valkey src/py/vertebra/db/driver/_resp_driver.py src/py/vertebra/db/driver/_resp_notify.py && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/mysql src/py/vertebra/db/adapters/mssql src/py/vertebra/db/adapters/redis src/py/vertebra/db/adapters/valkey src/py/vertebra/db/driver/_resp_driver.py src/py/vertebra/db/driver/_resp_notify.py && uv run --no-sync mypy src/py/vertebra/db/adapters/mysql src/py/vertebra/db/adapters/mssql src/py/vertebra/db/adapters/redis src/py/vertebra/db/adapters/valkey src/py/vertebra/db/driver/_resp_driver.py src/py/vertebra/db/driver/_resp_notify.py
```

## Acceptance Criteria

- No public method follows a private method in any class in the listed files.
- `AsyncMySQLDriver._get_client` is renamed to `_get_client_sync` (paired with `_get_client_async` with no collision), and all listed sync-only/async-only private methods drop their `_sync`/`_async` suffixes.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
[^layout-pattern]: `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md` — Python module and class layout rules.
