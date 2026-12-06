---
type: Task
id: "ch04-db-adapters:t18"
chapter_id: ch04-db-adapters
title: "DuckDB secret-aware bound calls"
description: "Replace the per-method refresh-secrets and except-Exception blocks in DuckDB drivers with wrappers bound once in _bind_client, keep config coercion, and delete _ = kwargs lines."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/db/adapters/duckdb/_sync.py::SyncDuckDBDriver._bind_client"
  - "src/py/vertebra/db/adapters/duckdb/_sync.py::SyncDuckDBDriver._on_native_error"
  - "src/py/vertebra/db/adapters/duckdb/_sync.py::SyncDuckDBDriver._refresh_dynamic_secrets"
  - "src/py/vertebra/db/adapters/duckdb/_sync.py::SyncDuckDBDriver.execute"
  - "src/py/vertebra/db/adapters/duckdb/_async.py::AsyncDuckDBDriver"
files:
  - src/py/vertebra/db/adapters/duckdb/_sync.py
  - src/py/vertebra/db/adapters/duckdb/_async.py
tests:
  - src/py/tests/unit/db/test_duckdb_driver.py
  - src/py/tests/unit/db/test_enterprise_olap_drivers.py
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
  - duckdb
  - hot-path
  - over-check
---

# DuckDB secret-aware bound calls

## Objective & Scope Boundary

Remove the refresh-then-try block repeated around every DuckDB client call (17 per driver). The plain path keeps direct calls to bound native methods. Class `equivalent`. DuckDB is a hot path, so run `make bench-micro` before and after. [^scout-db-adapters] [^chapter-spec]

## Bounded Read Manifest

- `_bind_client`, `_on_native_error`, `_refresh_dynamic_secrets`, and every public method that wraps a client call.

## Contracts & Edge Cases

- `_bind_client` binds raw client methods when `self._dynamic_secrets` is empty, as today.
- When dynamic secrets exist, `_bind_client` binds each slot to a closure that refreshes secrets, calls the client method, and on `Exception` calls `self._on_native_error(exc)` and re-raises.
- Public methods call the bound slot with no `try`/`except` and no refresh check.
- Client calls not bound today, such as Arrow fetches, get a bound slot in the same way.
- Keep the `int()`, `bool()`, and `max(1, int(...))` wrappers around `DuckDBConfig` fields such as `pool_max_size` and `parquet_metadata_cache`. msgspec does not type-check `Struct` constructor arguments and the config has no `__post_init__` coercion for these fields, so the wrappers are the only coercion of public config input before the native call.
- Delete every `_ = kwargs` line in the listed driver files; keep the `**kwargs` parameters, which the base driver interface declares.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| No secrets | plain `execute` | Bound native method called directly; no extra frame |
| Secret rejected | fake client raising a credential error | Secrets refreshed once, error re-raised with note on refresh failure |
| Closed driver | call after `close()` | Same closed-driver error |
| Loose config types | `DuckDBConfig(threads="4")` or a float `pool_max_size` | Same coerced value or error as before |
| Bench | `make bench-micro` | No regression beyond threshold |

## Verification

```bash
make bench-micro
uv run --no-sync pytest src/py/tests/unit/db/test_duckdb_driver.py src/py/tests/unit/db/test_enterprise_olap_drivers.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/duckdb/_sync.py src/py/vertebra/db/adapters/duckdb/_async.py && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/duckdb/_sync.py src/py/vertebra/db/adapters/duckdb/_async.py && uv run --no-sync mypy src/py/vertebra/db/adapters/duckdb/_sync.py src/py/vertebra/db/adapters/duckdb/_async.py
make bench-micro
```

## Acceptance Criteria

- `git grep -c '_on_native_error(exc)' src/py/vertebra/db/adapters/duckdb/_sync.py` is at most `2`.
- Bench results recorded in `verification_evidence`.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
