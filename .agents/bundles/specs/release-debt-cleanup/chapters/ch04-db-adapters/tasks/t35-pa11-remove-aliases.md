---
type: Task
id: "ch04-db-adapters:t35"
chapter_id: ch04-db-adapters
title: "Remove pgbouncer_mode and to_redis_config aliases"
description: "Delete the PostgreSQLConfig.pgbouncer_mode alias field and the unused ValkeyConfig.to_redis_config method."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: regression_tdd
depends_on:
  - "ch04-db-adapters:t34"
read_set:
  - "src/py/vertebra/db/adapters/postgres/config.py::PostgreSQLConfig"
  - "src/py/vertebra/db/adapters/postgres/options.py::build_native_client_options"
  - "src/py/vertebra/db/adapters/valkey/config.py::ValkeyConfig.to_redis_config"
  - "src/py/vertebra/db/dbapi/_sync.py"
  - src/py/tests/unit/db/test_postgres_notification_source.py
files:
  - src/py/vertebra/db/adapters/postgres/config.py
  - src/py/vertebra/db/adapters/postgres/options.py
  - src/py/vertebra/db/adapters/valkey/config.py
  - src/py/vertebra/db/dbapi/_sync.py
  - src/py/tests/unit/db/test_postgres_notification_source.py
  - CHANGELOG.md
tests:
  - src/py/tests/unit/db/test_postgres_notification_source.py
  - src/py/tests/unit/db/test_postgres_options_and_binds.py
  - src/py/tests/unit/db/test_redis_valkey_driver.py
estimated_loc: 60
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T19:40:00Z"
last_verified_commit: a39ac86d
last_reviewed_commit: 5f5ca22b
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T19:58:00Z"
commit: a39ac86d
sources:
  - id: scout-db-adapters
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md
    title: "Scout audit: Database Adapters"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md
    title: "Chapter contracts, keep list, and shared base rules"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Owner Approval Register and Classification Contract"
tags:
  - adapters
  - postgres
  - valkey
  - public-surface
---

# Remove `pgbouncer_mode` and `to_redis_config` aliases

## Objective & Scope Boundary

Implement the approved alias half of PA-11. Class `behavior_change`, public. The rename half is `t36`. [^scout-db-adapters] [^chapter-spec] [^root-spec]

## Bounded Read Manifest

- Every `pgbouncer_mode` reference: `postgres/config.py` field, `__post_init__` sync, `derive_direct_config`, the pooler check, `postgres/options.py`, and `src/py/vertebra/db/dbapi/_sync.py:78` (`"pgbouncer_mode"`).
- `ValkeyConfig.to_redis_config`, which has no caller.

## Contracts & Edge Cases

- Delete the `pgbouncer_mode` field and every read of it across `postgres/config.py`, `postgres/options.py`, and `src/py/vertebra/db/dbapi/_sync.py:78`; `pgbouncer` and `pooler_mode` carry the behavior.
- Delete `ValkeyConfig.to_redis_config`.
- Update `test_postgres_notification_source.py` to read only `config.pgbouncer` and `config.pooler_mode`.
- Passing `pgbouncer_mode=` now raises msgspec's unknown-field error.
- Add one `CHANGELOG.md` entry under the unreleased heading for PA-11 alias removal, in the same commit.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| pgbouncer flag | `PostgreSQLConfig(pgbouncer=True)` | Transaction pooling behavior as before |
| Removed field | `PostgreSQLConfig(pgbouncer_mode=True)` | Construction error |
| Removed method | `hasattr(ValkeyConfig(), "to_redis_config")` | `False` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_postgres_notification_source.py src/py/tests/unit/db/test_postgres_options_and_binds.py src/py/tests/unit/db/test_redis_valkey_driver.py src/py/tests/unit/db/test_dbapi_standalone.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/postgres/config.py src/py/vertebra/db/adapters/postgres/options.py src/py/vertebra/db/adapters/valkey/config.py src/py/vertebra/db/dbapi/_sync.py && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/postgres/config.py src/py/vertebra/db/adapters/postgres/options.py src/py/vertebra/db/adapters/valkey/config.py src/py/vertebra/db/dbapi/_sync.py && uv run --no-sync mypy src/py/vertebra/db/adapters/postgres/config.py src/py/vertebra/db/adapters/postgres/options.py src/py/vertebra/db/adapters/valkey/config.py src/py/vertebra/db/dbapi/_sync.py
```

## Acceptance Criteria

- `git grep -n 'pgbouncer_mode\|to_redis_config' src docs` returns nothing outside `CHANGELOG.md`.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Owner Approval Register and Classification Contract.
