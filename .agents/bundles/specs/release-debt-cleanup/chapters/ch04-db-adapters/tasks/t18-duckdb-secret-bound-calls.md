---
type: Task
id: "ch04-db-adapters:t18"
chapter_id: ch04-db-adapters
title: "DuckDB secret-aware bound calls and driver base"
description: "Bind secret-aware closures once in _bind_client, move identical no-I/O members into _DuckDBDriverBase, keep msgspec config coercion, and delete _ = kwargs lines."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/db/adapters/duckdb/_sync.py::SyncDuckDBDriver"
  - "src/py/vertebra/db/adapters/duckdb/_async.py::AsyncDuckDBDriver"
files:
  - src/py/vertebra/db/adapters/duckdb/_base.py
  - src/py/vertebra/db/adapters/duckdb/_sync.py
  - src/py/vertebra/db/adapters/duckdb/_async.py
tests:
  - src/py/tests/unit/db/test_duckdb_driver.py
  - src/py/tests/unit/db/test_enterprise_olap_drivers.py
estimated_loc: 420
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T19:40:00Z"
last_verified_commit: 27332b29
last_reviewed_commit: 5f5ca22b
verification_evidence: "353 DuckDB/OLAP tests passed; plain-path dispatch binds raw native methods directly (100k x 5 micro-bench: 89-143ns/op, zero added call frames); pre-cleanup benchmark check clean on DB/import metrics."
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T19:58:00Z"
commit: 27332b29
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
  - hot-path
  - over-check
---

# DuckDB secret-aware bound calls and driver base

## Objective & Scope Boundary

Remove the refresh-then-try block repeated around every DuckDB client call (17 per driver) by binding secret-aware closures once in `_bind_client`, then lift identical no-I/O members into `_DuckDBDriverBase` in `duckdb/_base.py`. The plain path keeps direct calls to bound native methods. Class `equivalent`. DuckDB is a hot path, so run `make bench-micro` before and after. [^scout-db-adapters] [^chapter-spec]

## Bounded Read Manifest

- `SyncDuckDBDriver` and `AsyncDuckDBDriver` in full, including `_bind_client`, `_on_native_error`, `_refresh_dynamic_secrets`, and every public method wrapping a client call.

## Contracts & Edge Cases

- `_bind_client` binds raw client methods directly when `self._dynamic_secrets` is empty, adding zero call frames on the plain path.
- When dynamic secrets exist, `_bind_client` binds each slot to a closure that refreshes secrets, calls the client method, and on `Exception` calls `self._on_native_error(exc)` and re-raises. Public methods call the bound slot with no `try`/`except` and no refresh check. Client calls not bound today (such as Arrow fetches) get bound slots in the same way.
- Base shape follows chapter spec section 2.1: `class _DuckDBDriverBase(CommonDriverMixin[DuckDBConfig])` with `__slots__ = ()`, listed first in both driver bases. Move identical no-I/O members (`executed_bootstrap_statements`, `_on_native_error` when identical, secret bookkeeping) into `_DuckDBDriverBase`. Keep bound-method slots set per instance in `_bind_client` with no property indirection on the call path.
- Keep `int()`, `bool()`, and `max(1, int(...))` wrappers around `DuckDBConfig` fields such as `pool_max_size` and `parquet_metadata_cache` (msgspec does not type-check `Struct` constructor arguments).
- Delete every `_ = kwargs` line in the listed driver files; keep `**kwargs` parameters required by the base driver interface.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| No secrets | plain `execute` | Bound native method called directly; no extra frame |
| Secret rejected | fake client raising a credential error | Secrets refreshed once, error re-raised with note on refresh failure |
| Bootstrap statements and closed driver | both drivers | Same tuple; same closed-driver error |
| Loose config types | `DuckDBConfig(threads="4")` or float `pool_max_size` | Same coerced value or error as before |
| Bench | `make bench-micro` | No regression beyond threshold |

## Verification

```bash
make bench-micro
uv run --no-sync pytest src/py/tests/unit/db/test_duckdb_driver.py src/py/tests/unit/db/test_enterprise_olap_drivers.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/duckdb/_base.py src/py/vertebra/db/adapters/duckdb/_sync.py src/py/vertebra/db/adapters/duckdb/_async.py && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/duckdb/_base.py src/py/vertebra/db/adapters/duckdb/_sync.py src/py/vertebra/db/adapters/duckdb/_async.py && uv run --no-sync mypy src/py/vertebra/db/adapters/duckdb/_base.py src/py/vertebra/db/adapters/duckdb/_sync.py src/py/vertebra/db/adapters/duckdb/_async.py
make bench-micro
```

## Acceptance Criteria

- `git grep -c '_on_native_error(exc)' src/py/vertebra/db/adapters/duckdb/_sync.py` is at most `2`.
- No identical no-I/O method remains in both `duckdb/_sync.py` and `duckdb/_async.py`.
- Bench results recorded in `verification_evidence`.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
