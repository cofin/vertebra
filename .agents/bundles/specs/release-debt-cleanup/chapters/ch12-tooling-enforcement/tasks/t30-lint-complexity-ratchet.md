---
type: Task
id: "ch12-tooling-enforcement:t30"
chapter_id: ch12-tooling-enforcement
title: "Add a complexity ratchet for production and tools"
description: "Enable C901, PLR0911, PLR0912, and PLR0915 with thresholds set from the post-cleanup maximum, refactor the outliers, and exempt tests."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch12-tooling-enforcement:t29"
read_set:
  - "pyproject.toml"
files:
  - "pyproject.toml"
  - "src/py/vertebra/**/*.py"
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
last_verified_commit: 057cd9af
last_reviewed_commit: null
verification_evidence: "Refactored 4 non-hot-path PLR0915 outliers; ratcheted C901<=56, PLR0912<=55, PLR0915<=157, PLR0911<=28; 757 mirrored tests passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T11:30:14Z"
commit: 057cd9af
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
  - readability
---

# Add a complexity ratchet for production and tools

## Objective & Scope Boundary

At default thresholds, `C901` reports 442 production hits and `PLR0912` 251 [^scout]. This task implements the approved complexity part of PA-28 as a ratchet: thresholds start high and only go down [^root-spec].

## Bounded Read Manifest

- `pyproject.toml` `[tool.ruff.lint]` [^pyproject]
- `uv run --no-sync ruff check src/py/vertebra tools --select C901,PLR0911,PLR0912,PLR0915 --config lint.mccabe.max-complexity=25 --statistics`

## Contracts & Edge Cases

- Add the four codes to `select`. Start with `[tool.ruff.lint.mccabe] max-complexity = 25` and `[tool.ruff.lint.pylint] max-branches = 25`, `max-statements = 100`, `max-returns = 10`.
- Refactor functions above these thresholds by extracting private helpers. If more than 30 functions exceed a threshold, raise that threshold to the observed maximum instead and record both numbers in evidence.
- Per-request and per-query functions keep their inline form when a helper would add a call frame; raise the threshold rather than split them, and record the function.
- `per-file-ignores`: `"src/py/tests/**" = ["C901", "PLR0911", "PLR0912", "PLR0915"]`.
- Run `make bench-micro` before and after if any hot-path function changes.
- Add one `CHANGELOG.md` entry under the unreleased heading for this change, in the same commit.

## Test Matrix

| Case | Input | Expected |
| --- | --- | --- |
| Rules pass | `ruff check` repo-wide | Exit 0 |
| Refactored functions | Mirrored tests | Pass |
| Hot path | `make bench-micro` | Within threshold |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra src/py/tests tools docs/examples && uv run --no-sync pytest <mirrored test files for touched modules> -q --tb=short
```

## Acceptance Criteria

- The four rules pass with recorded thresholds.
- Evidence lists the starting thresholds for later ratchet steps.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md` — Scout audit: TypeScript Client, Tools, and Lint Enforcement.
[^pyproject]: `pyproject.toml` — Ruff, Mypy, and Pyright configuration.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec, requirements, and Owner Approval Register.
