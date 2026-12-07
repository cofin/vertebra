---
type: Task
id: "ch12-tooling-enforcement:t25"
chapter_id: ch12-tooling-enforcement
title: "Enable TRY203, TRY300, TRY301, and PERF401"
description: "Enable useless try-except, return-in-try, raise-in-try, and manual list-comprehension rules and restructure the residual hits."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: characterization
depends_on:
  - "ch12-tooling-enforcement:t24"
read_set:
  - "pyproject.toml"
files:
  - "pyproject.toml"
  - "src/py/vertebra/**/*.py"
  - "tools/**/*.py"
tests: []
estimated_loc: 250
plan_revision: 2
plan_commit: a75234db
state_revision: 2
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T11:30:14Z"
last_verified_commit: a1da4331
last_reviewed_commit: null
verification_evidence: "Baseline 180 hits across 110 files -> 0 errors; 5,827 passed across 85 mirrored test files"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T11:30:14Z"
commit: a1da4331
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md
    title: "Scout audit: TypeScript Client, Tools, and Lint Enforcement"
  - id: pyproject
    resource: pyproject.toml
    title: "Ruff, Mypy, and Pyright configuration"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec, requirements, and Owner Approval Register"
tags:
  - lint
  - ruff
  - errors
---

# Enable TRY203, TRY300, TRY301, and PERF401

## Objective & Scope Boundary

These rules flag `try` blocks that only re-raise, returns that belong in `else`, raises caught by their own handler, and loops that build lists by `append` [^scout]. This task enables them and fixes the residual hits. `TRY004` changes error types and is `t31`.

## Bounded Read Manifest

- `pyproject.toml` `[tool.ruff.lint]` [^pyproject]
- `uv run --no-sync ruff check src/py tools --select TRY203,TRY300,TRY301,PERF401 --statistics`

## Contracts & Edge Cases

- Add the four codes to `select`.
- `TRY203`: delete the `try`/`except: raise` wrapper.
- `TRY300`: move the trailing `return` into `else`. `TRY301`: raise outside the `try` or extract the checked block.
- `PERF401`: use a comprehension. On per-request or per-query paths, keep the loop only if `make bench-micro` shows the comprehension slower, and record it.
- Keep list: `except BaseException` blocks that roll back and re-raise stay [^root-spec].
- Class `equivalent`.

## Test Matrix

| Case | Input | Expected |
| --- | --- | --- |
| Rules pass | `ruff check` repo-wide | Exit 0 |
| Touched modules | Tests mirroring each touched module | Pass |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra src/py/tests tools docs/examples && uv run --no-sync pytest <mirrored test files for touched modules> -q --tb=short
```

## Acceptance Criteria

- The four rules pass repo-wide.
- The worksheet evidence lists the test files run for touched modules.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md` — Scout audit: TypeScript Client, Tools, and Lint Enforcement.
[^pyproject]: `pyproject.toml` — Ruff, Mypy, and Pyright configuration.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec, requirements, and Owner Approval Register.
