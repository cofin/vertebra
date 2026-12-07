---
type: Task
id: "ch12-tooling-enforcement:t26"
chapter_id: ch12-tooling-enforcement
title: "Enable mypy warn_unreachable and redundancy codes"
description: "Turn on warn_unreachable plus redundant-expr, truthy-bool, and redundant-self error codes and delete the unreachable branches they find."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: static_validation
depends_on:
  - "ch12-tooling-enforcement:t25"
read_set:
  - "pyproject.toml"
files:
  - "pyproject.toml"
  - "src/py/vertebra/**/*.py"
  - "tools/**/*.py"
  - "src/py/tests/**/*.py"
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
last_verified_commit: b3e961ed
last_reviewed_commit: null
verification_evidence: "Baseline 517 errors across 204 files -> 0 errors across 1,332 files; 15,335 unit tests passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T11:30:14Z"
commit: b3e961ed
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md
    title: "Scout audit: TypeScript Client, Tools, and Lint Enforcement"
  - id: pyproject
    resource: pyproject.toml
    title: "Ruff, Mypy, and Pyright configuration"
tags:
  - lint
  - mypy
  - enforcement
---

# Enable mypy warn_unreachable and redundancy codes

## Objective & Scope Boundary

Mypy runs `strict` without `warn_unreachable` [^scout] [^pyproject]. Unreachable branches are the residue of over-checking (R1). This task enables the check and removes what it finds.

## Bounded Read Manifest

- `pyproject.toml` `[tool.mypy]` [^pyproject]
- `uv run --no-sync mypy <PY_TYPE_PATHS>` output with the new settings

## Contracts & Edge Cases

- Add `warn_unreachable = true` and `enable_error_code = ["redundant-expr", "truthy-bool", "redundant-self"]`.
- Delete unreachable branches and redundant conditions. Where a branch guards an untrusted boundary (wire decode, FFI, optional import, host object), widen the input type to what actually arrives instead of deleting the guard.
- `truthy-bool` hits on objects that define neither `__bool__` nor `__len__`: compare with `is not None`.
- No new `type: ignore`.
- Class `equivalent`.

## Test Matrix

| Case | Input | Expected |
| --- | --- | --- |
| Mypy | Full configured path list | Exit 0 |
| Touched modules | Their mirrored tests | Pass |

## Verification

```bash
uv run --no-sync mypy src/py/vertebra tools && uv run --no-sync pytest <mirrored test files for touched modules> -q --tb=short
```

## Acceptance Criteria

- Mypy passes with the new settings and zero new `type: ignore`.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md` — Scout audit: TypeScript Client, Tools, and Lint Enforcement.
[^pyproject]: `pyproject.toml` — Ruff, Mypy, and Pyright configuration.
