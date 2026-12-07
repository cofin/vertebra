---
type: Task
id: "ch12-tooling-enforcement:t08"
chapter_id: ch12-tooling-enforcement
title: "Stop swallowing errors in benchmark tools"
description: "Remove blind except Exception and suppress(Exception) around our own drivers in baseline, world drivers, cache benchmarks, and the rest of tools outside review_setup."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: regression_tdd
depends_on:
  - "ch12-tooling-enforcement:t07"
read_set:
  - "tools/benchmarks/baseline.py"
  - "tools/benchmarks/apps/_db_drivers.py"
  - "tools/benchmarks/adapters/cache.py"
files:
  - "tools/benchmarks/baseline.py"
  - "tools/benchmarks/apps/_db_drivers.py"
  - "tools/benchmarks/adapters/cache.py"
  - "tools/benchmarks/**/*.py"
  - "tools/pgo/*.py"
  - "tools/docs/*.py"
tests:
  - "src/py/tests/unit/tools/test_bench_store.py"
  - "src/py/tests/unit/tools/test_adapter_benchmarks_cache.py"
  - "src/py/tests/unit/tools/test_data_apps_native.py"
estimated_loc: 120
plan_revision: 2
plan_commit: a75234db
state_revision: 2
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T11:30:14Z"
last_verified_commit: cbce4a8b
last_reviewed_commit: null
verification_evidence: "BLE001/S110/S112 0 hits outside review_setup; 76 passed; mypy 47/47 clean"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T11:30:14Z"
commit: cbce4a8b
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md
    title: "Scout audit: TypeScript Client, Tools, and Lint Enforcement"
  - id: baseline
    resource: tools/benchmarks/baseline.py
    title: "Benchmark baseline record and check"
  - id: db-drivers
    resource: tools/benchmarks/apps/_db_drivers.py
    title: "Benchmark world drivers"
  - id: bench-cache
    resource: tools/benchmarks/adapters/cache.py
    title: "Cache adapter benchmarks"
tags:
  - tools
  - errors
  - benchmarks
---

# Stop swallowing errors in benchmark tools

## Objective & Scope Boundary

Tools hold nine `BLE001`, two `S110`, and 34 `suppress(...)` sites, many around our own drivers [^scout]. This task removes the ones that hide our own failures (scout row 12). `review_setup.py` sites belong to `t13`.

## Bounded Read Manifest

- `tools/benchmarks/baseline.py`: three `except Exception` blocks returning defaults [^baseline]
- `tools/benchmarks/apps/_db_drivers.py`: the `except Exception` block in the `NativeSQLiteWorldDriver` close path [^db-drivers]
- `tools/benchmarks/adapters/cache.py`: the `suppress(Exception)` in teardown [^bench-cache]
- `git grep -n -E "suppress\(Exception|except Exception" -- tools ':!tools/scripts/review_setup'`

## Contracts & Edge Cases

- Delete the handler when the wrapped call is our own code; let the error surface. Class `behavior_change`, internal.
- Keep list: `except BaseException: rollback; raise` in seeding, and `logger.exception` in hook teardown (`runner.py`) [^scout].
- Keep `suppress(FileNotFoundError)`-style narrow suppressions of OS or third-party errors.
- A best-effort cleanup that must not mask the primary error narrows to the concrete exception type it expects.

## Test Matrix

| Case | Input | Expected |
| --- | --- | --- |
| Corrupt baseline file | `baseline.py` reads invalid JSON | Error raised, not `{}` |
| Driver close failure | Fake driver raising on close | Error surfaces |
| Seeding rollback | Seed raises mid-transaction | Rollback then re-raise, unchanged |

## Verification

```bash
uv run --no-sync ruff check tools --select BLE001,S110,S112 --statistics && uv run --no-sync pytest src/py/tests/unit/tools/test_bench_store.py src/py/tests/unit/tools/test_adapter_benchmarks_cache.py src/py/tests/unit/tools/test_data_apps_native.py -q --tb=short
```

## Acceptance Criteria

- `ruff check tools --select BLE001,S110,S112` reports only `review_setup.py` sites.
- Every remaining `suppress(...)` in `tools/` names a concrete exception type.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md` — Scout audit: TypeScript Client, Tools, and Lint Enforcement.
[^baseline]: `tools/benchmarks/baseline.py` — Benchmark baseline record and check.
[^db-drivers]: `tools/benchmarks/apps/_db_drivers.py` — Benchmark world drivers.
[^bench-cache]: `tools/benchmarks/adapters/cache.py` — Cache adapter benchmarks.
