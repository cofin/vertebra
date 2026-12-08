---
type: Task
id: "ch04-db-adapters:t08"
chapter_id: ch04-db-adapters
title: "Break build_native_client_options into per-concern steps"
description: "Split the 502-line build_native_client_options and the 140-line _resolve_targets in postgres/options.py into TLS, target, auth, and pool steps."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch04-db-adapters:t01"
read_set:
  - "src/py/vertebra/db/adapters/postgres/options.py::build_native_client_options"
  - "src/py/vertebra/db/adapters/postgres/options.py::_resolve_targets"
  - "src/py/vertebra/db/adapters/postgres/options.py::_resolve_tls_profile"
  - "src/py/vertebra/db/adapters/postgres/options.py::PostgresClientOptions"
files:
  - src/py/vertebra/db/adapters/postgres/options.py
tests:
  - src/py/tests/unit/db/test_postgres_options_and_binds.py
  - src/py/tests/unit/db/test_postgres_driver.py
estimated_loc: 300
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T19:40:00Z"
last_verified_commit: 36d9e440
last_reviewed_commit: 5f5ca22b
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T19:58:00Z"
commit: 36d9e440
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
  - readability
---

# Break `build_native_client_options` into per-concern steps

## Objective & Scope Boundary

Rewrite `build_native_client_options` as a short driver over private steps for TLS, targets, auth, and pool settings. Class `equivalent`. [^scout-db-adapters] [^chapter-spec]

## Bounded Read Manifest

- `build_native_client_options`, `_resolve_targets`, `_resolve_scalar`, and `_resolve_tls_profile`.

## Contracts & Edge Cases

- Private step functions: `_resolve_tls_options`, `_resolve_target_options`, `_resolve_auth_options`, `_resolve_pool_options`. Each returns a small dict or struct consumed by the final `PostgresClientOptions(...)` call.
- Precedence between DSN, config, and environment values stays identical.
- Error types and messages stay identical.
- `build_native_client_options` keeps its signature and stays in `__all__`.
- No step exceeds 120 lines; `_resolve_targets` drops below 80 lines by extracting its host-list and socket branches.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| OS user default | no user in DSN or config | `user` and `database` equal the OS user |
| Multi-host DSN | `host=a,b port=1,2` | Same `PostgresTarget` list |
| Strict TLS | `tls_profile="strict"` with `sslmode=disable` | Same error as before |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_postgres_options_and_binds.py src/py/tests/unit/db/test_postgres_driver.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/postgres/options.py && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/postgres/options.py && uv run --no-sync mypy src/py/vertebra/db/adapters/postgres/options.py
```

## Acceptance Criteria

- `build_native_client_options` is under 80 lines.
- Listed tests pass unchanged.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
