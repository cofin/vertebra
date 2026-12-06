---
type: Task
id: "ch12-tooling-enforcement:t31"
chapter_id: ch12-tooling-enforcement
title: "Enable TRY004 and raise TypeError for type checks"
description: "Enable ruff TRY004 and change the residual ValueError raises after isinstance checks to TypeError."
worksheet_format: compact
status: stable
state: deferred
priority: P3
verification_strategy: regression_tdd
depends_on:
  - "ch12-tooling-enforcement:t30"
read_set:
  - "pyproject.toml"
files:
  - "pyproject.toml"
  - "src/py/vertebra/**/*.py"
  - "tools/**/*.py"
tests: []
estimated_loc: 120
plan_revision: 1
plan_commit: 83450587
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
deferred_by: "user"
deferred_reason: "Owner declined PA-37: TRY004 stays off"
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

# Enable TRY004 and raise TypeError for type checks

## Objective & Scope Boundary

`TRY004` flags type checks that raise something other than `TypeError`; the probe found 33 production and 7 tools hits [^scout]. Fixing a production hit changes the exception type callers see, so the task is blocked on register row PA-37. The row's recommendation is Decline: leave `TRY004` off [^root-spec].

## Bounded Read Manifest

- `pyproject.toml` `[tool.ruff.lint]` [^pyproject]
- `uv run --no-sync ruff check src/py/vertebra tools --select TRY004`

## Contracts & Edge Cases

- Add `"TRY004"` to `select`.
- Change each flagged raise to `TypeError`. Where callers catch the old `ValueError`, raise a subclass of both only if the owner approves that in PA-37.
- Tools hits are internal and change with the production hits once PA-37 is approved.
- Tests asserting `ValueError` for these sites change to `TypeError`.
- Add a `CHANGELOG.md` entry listing affected public functions.
- If PA-37 is declined, as its recommendation proposes, this task becomes `deferred` with `deferred_by: "user"`, and `TRY004` stays off. `t32` then lists no `TRY004` entry.

## Test Matrix

| Case | Input | Expected |
| --- | --- | --- |
| Wrong-type argument | Each changed public function | `TypeError` |
| Rule passes | `ruff check` repo-wide | Exit 0 |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra src/py/tests tools docs/examples && uv run --no-sync pytest <mirrored test files for touched modules> -q --tb=short
```

## Acceptance Criteria

- `TRY004` passes and `CHANGELOG.md` lists every public function whose error type changed.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md` — Scout audit: TypeScript Client, Tools, and Lint Enforcement.
[^pyproject]: `pyproject.toml` — Ruff, Mypy, and Pyright configuration.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec, requirements, and Owner Approval Register.
