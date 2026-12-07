---
type: Task
id: "ch12-tooling-enforcement:t07"
chapter_id: ch12-tooling-enforcement
title: "Remove over-checks in benchmark and docs tools"
description: "Drop getattr plus callable or hasattr probes after import_optional, the always-true isinstance and str-is-None checks, and the stale legacy wording."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "tools/benchmarks/fixtures.py"
  - "tools/benchmarks/adapters/sql.py"
  - "tools/benchmarks/apps/data_frameworks.py"
  - "tools/benchmarks/targets.py"
  - "tools/docs/generate_cli_docs.py"
  - "tools/benchmarks/adapters/base.py::from_postgres_report"
files:
  - "tools/benchmarks/fixtures.py"
  - "tools/benchmarks/adapters/sql.py"
  - "tools/benchmarks/apps/data_frameworks.py"
  - "tools/benchmarks/targets.py"
  - "tools/docs/generate_cli_docs.py"
  - "tools/benchmarks/adapters/base.py"
tests:
  - "src/py/tests/unit/tools/test_bench_fixtures.py"
  - "src/py/tests/unit/tools/test_adapter_benchmarks_sql.py"
  - "src/py/tests/unit/tools/test_data_apps_frameworks.py"
  - "src/py/tests/unit/tools/test_cli_docs.py"
estimated_loc: 80
plan_revision: 2
plan_commit: a75234db
state_revision: 2
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T11:30:14Z"
last_verified_commit: ae2fcb5a
last_reviewed_commit: null
verification_evidence: "ruff/mypy/pyright 0 errors; 108 passed, 3 skipped across fixture/sql/framework/cli-docs tests"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T11:30:14Z"
commit: ae2fcb5a
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md
    title: "Scout audit: TypeScript Client, Tools, and Lint Enforcement"
  - id: fixtures
    resource: tools/benchmarks/fixtures.py
    title: "Benchmark fixtures and optional imports"
  - id: sql-adapter
    resource: tools/benchmarks/adapters/sql.py
    title: "SQL adapter benchmark capture functions"
tags:
  - tools
  - cleanup
  - benchmarks
---

# Remove over-checks in benchmark and docs tools

## Objective & Scope Boundary

Benchmark tools probe symbols that pinned dependencies always export, and pyright flags two always-true checks [^scout]. This task removes those probes (scout rows 11 and 13, except `record_to_world_row`, which `t09` owns).

## Bounded Read Manifest

- `tools/benchmarks/fixtures.py`: the three `import_optional` call sites followed by `getattr(mod, name, None)` and `callable()` or `hasattr()` [^fixtures]
- `tools/benchmarks/adapters/sql.py`: the four `getattr`/`callable` probes inside `_sqlspec_adapter_classes`, `_build_aa_bench_types`, and the SQLSpec and Advanced Alchemy capture functions [^sql-adapter]
- `tools/benchmarks/apps/data_frameworks.py` `isinstance(..., bytes)` that pyright reports as always true
- `tools/benchmarks/targets.py:97` `getattr(scope, "proto", "http")` probe on typed scope
- `tools/docs/generate_cli_docs.py` `str is None` comparison
- `tools/benchmarks/adapters/base.py::from_postgres_report` docstring

## Contracts & Edge Cases

- After `import_optional`, use direct attribute access. A missing symbol now raises `AttributeError` instead of a silent skip; class `behavior_change`, internal.
- Delete the always-true `isinstance` and the impossible `is None` branch, and replace `getattr(scope, "proto", "http")` at `tools/benchmarks/targets.py:97` with direct typed attribute access. Class `equivalent`.
- `from_postgres_report` is live: `capture_postgres_adapter_report` calls it. Keep the function and replace "legacy" in its docstring with a plain description.
- Keep list: `getattr(sys, "_is_gil_enabled", None)` in `adapters/base.py` stays (Python 3.12 lacks it) [^scout].

## Test Matrix

| Case | Input | Expected |
| --- | --- | --- |
| Optional fixture present | Installed dependency | Fixture resolves as before |
| Symbol removed upstream | Test monkeypatches module without the symbol | `AttributeError` raised |
| CLI docs | `test_cli_docs.py` | Pass |

## Verification

```bash
uv run --no-sync ruff check tools && uv run --no-sync pytest src/py/tests/unit/tools/test_bench_fixtures.py src/py/tests/unit/tools/test_adapter_benchmarks_sql.py src/py/tests/unit/tools/test_data_apps_frameworks.py src/py/tests/unit/tools/test_cli_docs.py -q --tb=short
```

## Acceptance Criteria

- No `getattr(..., None)` plus `callable`/`hasattr` probe remains after `import_optional` in the listed files.
- Pyright reports zero unnecessary-check errors in `data_frameworks.py` and `generate_cli_docs.py`.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md` — Scout audit: TypeScript Client, Tools, and Lint Enforcement.
[^fixtures]: `tools/benchmarks/fixtures.py` — Benchmark fixtures and optional imports.
[^sql-adapter]: `tools/benchmarks/adapters/sql.py` — SQL adapter benchmark capture functions.
