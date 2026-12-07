---
type: Task
id: "ch12-tooling-enforcement:t28"
chapter_id: ch12-tooling-enforcement
title: "Enable BLE001, S110, and S112 repo-wide"
description: "Turn on blind-except and try-except-pass/continue rules as errors across production, tests, and tools, and fix the residual hits left after chapters 1-11."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "ch12-tooling-enforcement:t17"
  - "ch12-tooling-enforcement:t26"
read_set:
  - "pyproject.toml"
  - ".agents/bundles/product/product-guidelines.md"
files:
  - "pyproject.toml"
  - "src/py/vertebra/**/*.py"
  - "src/py/tests/**/*.py"
  - "tools/**/*.py"
  - "CHANGELOG.md"
tests: []
estimated_loc: 300
plan_revision: 2
plan_commit: a75234db
state_revision: 2
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T11:30:14Z"
last_verified_commit: f2929d28
last_reviewed_commit: null
verification_evidence: "Baseline 281 hits -> 0 errors; temp proof fired BLE001+S110; dispatch owners exempted in 366ccd60; 5,174 mirrored tests passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T11:30:14Z"
commit: f2929d28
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
  - id: guidelines
    resource: .agents/bundles/product/product-guidelines.md
    title: "Naming, layout, and hot-path rules"
tags:
  - lint
  - ruff
  - errors
---

# Enable BLE001, S110, and S112 repo-wide

## Objective & Scope Boundary

Probes found `BLE001` 241/30/9 and `S110` 21/0/2 hits before cleanup [^scout]. Chapters 1-11 remove most of them under R2 [^root-spec] [^guidelines]. This task implements the approved `BLE001` part of PA-28: it enables the rules and fixes what remains.

## Bounded Read Manifest

- `pyproject.toml` `[tool.ruff.lint]` [^pyproject]
- `uv run --no-sync ruff check src/py tools --select BLE001,S110,S112 --statistics`

## Contracts & Edge Cases

- Add `"BLE001"`, `"S110"`, `"S112"` to `select`.
- Allowed R2 sites (cancellation-safe cleanup, user-callback boundary, fail-closed auth) must log with `logger.exception(...)` or `exc_info=True`, or re-raise. Ruff accepts both forms. No inline `noqa`.
- Every other hit narrows the exception type or deletes the handler. Removing a handler from a public path is a public behavior change: stop and report it as a new register row instead of applying it.
- Tests that assert a swallowed error now assert the raised error.
- Proof: write a temp file with `try: f()\nexcept Exception: pass`, confirm `BLE001` and `S110` fire, delete it.
- Add one `CHANGELOG.md` entry under the unreleased heading for this change, in the same commit.

## Test Matrix

| Case | Input | Expected |
| --- | --- | --- |
| Blind except in temp file | `except Exception: pass` | `BLE001`, `S110` errors |
| Callback boundary | Handler with `logger.exception` | No error |
| Touched modules | Mirrored tests | Pass |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra src/py/tests tools docs/examples && uv run --no-sync pytest <mirrored test files for touched modules> -q --tb=short
```

## Acceptance Criteria

- The three rules pass repo-wide with no inline ignores.
- Every remaining broad handler logs or re-raises.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md` — Scout audit: TypeScript Client, Tools, and Lint Enforcement.
[^pyproject]: `pyproject.toml` — Ruff, Mypy, and Pyright configuration.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec, requirements, and Owner Approval Register.
[^guidelines]: `.agents/bundles/product/product-guidelines.md` — Naming, layout, and hot-path rules.
