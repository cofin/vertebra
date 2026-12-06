---
type: Task
id: "ch12-tooling-enforcement:t15"
chapter_id: ch12-tooling-enforcement
title: "Audit and cut unaudited tools modules"
description: "Audit tools/pgo, the rest of tools/docs, the large benchmark modules, and build_server_binary.py for R1-R6 debt and record split decisions."
worksheet_format: compact
status: stable
state: pending
priority: P3
verification_strategy: characterization
depends_on:
  - "ch12-tooling-enforcement:t08"
read_set:
  - "tools/pgo/rust_pgo.py"
  - "tools/pgo/python_pgo.py"
  - "tools/docs/render_diagrams.py"
  - "tools/docs/postbuild.py"
  - "tools/docs/verify_docs_artifacts.py"
  - "tools/benchmarks/targets.py"
  - "tools/benchmarks/micro.py"
  - "tools/benchmarks/cli.py"
  - "tools/benchmarks/store.py"
  - "tools/benchmarks/reports.py"
  - "tools/benchmarks/adapters/storage.py"
  - "tools/benchmarks/adapters/cache.py"
  - "tools/scripts/build_server_binary.py"
files:
  - "tools/pgo/rust_pgo.py"
  - "tools/pgo/python_pgo.py"
  - "tools/docs/render_diagrams.py"
  - "tools/docs/postbuild.py"
  - "tools/docs/verify_docs_artifacts.py"
  - "tools/benchmarks/targets.py"
  - "tools/benchmarks/micro.py"
  - "tools/benchmarks/cli.py"
  - "tools/benchmarks/store.py"
  - "tools/benchmarks/reports.py"
  - "tools/benchmarks/adapters/storage.py"
  - "tools/benchmarks/adapters/cache.py"
  - "tools/scripts/build_server_binary.py"
tests:
  - "src/py/tests/unit/tools/test_matrix_targets_and_scenarios.py"
  - "src/py/tests/unit/tools/test_bench_reports.py"
  - "src/py/tests/unit/tools/test_bench_store.py"
  - "src/py/tests/unit/tools/test_adapter_benchmarks_storage.py"
  - "src/py/tests/unit/tools/test_adapter_benchmarks_cache.py"
  - "src/py/tests/unit/tools/test_docs_tooling.py"
estimated_loc: 250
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
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md
    title: "Scout audit: TypeScript Client, Tools, and Lint Enforcement"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec, requirements, and Owner Approval Register"
tags:
  - tools
  - cleanup
  - audit
---

# Audit and cut unaudited tools modules

## Objective & Scope Boundary

The scout did not read these modules, and six of them exceed 600 lines [^scout]. This task applies R1-R5 cuts and records an R6 split decision for each oversize file [^root-spec].

## Bounded Read Manifest

- The files in `files:`, one at a time.
- Root spec R1-R6 and the Classification Contract [^root-spec].

## Contracts & Edge Cases

- Look for: `isinstance`, `hasattr`, `getattr` with default, and `callable` on values our own tools build (R1); `except Exception` and `suppress(Exception)` around our own code (R2); copied helpers across benchmark adapters (R3); functions with no caller per `git grep -n -F` (R4); module and class order (R5).
- Keep list: `isinstance(..., dict)` on load-driver JSON output in `drivers.py`, `pyproject.toml` data checks in `check_extras.py`, `check_extras.py`, `check_package_metadata.py`, and the leak and TypedDict/Struct scanners [^scout].
- R6: for `targets.py`, `adapters/storage.py`, `adapters/cache.py`, `render_diagrams.py`, `rust_pgo.py`, `build_server_binary.py`, record either "split at <seam>" as a follow-up register candidate or "keep: <reason>" in `verification_evidence`. Do not split in this task.
- Logic cuts only; class each cut per the Classification Contract.

## Test Matrix

| Case | Input | Expected |
| --- | --- | --- |
| Benchmark tools | Listed test files | Pass |
| Docs tools | `test_docs_tooling.py` | Pass |
| PGO script | `uv run --no-sync python -m tools.pgo.rust_pgo --help` | Exit 0 |

## Verification

```bash
uv run --no-sync ruff check tools && uv run --no-sync pytest src/py/tests/unit/tools/test_matrix_targets_and_scenarios.py src/py/tests/unit/tools/test_bench_reports.py src/py/tests/unit/tools/test_bench_store.py src/py/tests/unit/tools/test_adapter_benchmarks_storage.py src/py/tests/unit/tools/test_adapter_benchmarks_cache.py src/py/tests/unit/tools/test_docs_tooling.py -q --tb=short
```

## Acceptance Criteria

- Each listed file has a cut or a recorded keep reason.
- Each oversize file has a recorded R6 decision.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md` — Scout audit: TypeScript Client, Tools, and Lint Enforcement.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec, requirements, and Owner Approval Register.
