---
type: Task
id: "ch04-db-adapters:t04"
chapter_id: ch04-db-adapters
title: "Split MySQLConfig.__post_init__ into named steps"
description: "Break the 149-line MySQLConfig.__post_init__ into private validation steps and drop coercion of already-typed fields."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch04-db-adapters:t01"
read_set:
  - "src/py/vertebra/db/adapters/mysql/config.py::MySQLConfig.__post_init__"
  - "src/py/vertebra/db/adapters/mysql/config.py::MySQLConfig"
files:
  - src/py/vertebra/db/adapters/mysql/config.py
tests:
  - src/py/tests/unit/db/test_mysql_driver.py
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
last_verified_commit: 6b4a015f
last_reviewed_commit: 5f5ca22b
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T19:58:00Z"
commit: 6b4a015f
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
  - readability
---

# Split `MySQLConfig.__post_init__` into named steps

## Objective & Scope Boundary

Rewrite `MySQLConfig.__post_init__` as a short sequence of private method calls, one per concern. Class `equivalent`. [^scout-db-adapters] [^chapter-spec]

## Bounded Read Manifest

- `MySQLConfig` field declarations and `__post_init__`.

## Contracts & Edge Cases

- Steps are private methods on `MySQLConfig`, named by concern, for example `_validate_ssl`, `_validate_pool`, `_resolve_cloud_sql`, `_validate_auth`. Final names follow the concerns found in the body.
- Error types, messages, and check order stay identical.
- Keep the `int()`, `bool()`, and `str()` wrappers around fields. msgspec does not type-check `Struct` constructor arguments, so these wrappers coerce public config input.
- Keep checks on user-supplied strings such as SSL mode names and DSN parts.
- No step exceeds 60 lines.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Invalid ssl mode | `MySQLConfig(ssl_mode="bogus")` | Same error and message |
| Cloud SQL DSN | `cloud_sql_instance` set | Same resolved fields |
| Defaults | `MySQLConfig()` | Same field values as before |
| Loose field types | A numeric field passed as a string | Same coerced value or error as before |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_mysql_driver.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/mysql/config.py && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/mysql/config.py && uv run --no-sync mypy src/py/vertebra/db/adapters/mysql/config.py
```

## Acceptance Criteria

- `__post_init__` is under 25 lines.
- Listed tests pass unchanged.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
