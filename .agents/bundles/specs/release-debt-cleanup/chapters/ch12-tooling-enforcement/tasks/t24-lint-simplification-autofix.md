---
type: Task
id: "ch12-tooling-enforcement:t24"
chapter_id: ch12-tooling-enforcement
title: "Enable return, pass, and __all__ simplification rules"
description: "Enable RET501, RET504, RET505, PIE790, PIE810, FURB110, and RUF022, apply the autofixes, and fix residual hits by hand."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: static_validation
depends_on:
  - "ch12-tooling-enforcement:t16"
  - "ch12-tooling-enforcement:t23"
read_set:
  - "pyproject.toml"
files:
  - "pyproject.toml"
  - "src/py/vertebra/**/*.py"
  - "src/py/vertebra/**/*.pyi"
  - "tools/**/*.py"
  - "src/py/tests/**/*.py"
  - "docs/examples/**/*.py"
tests: []
estimated_loc: 600
plan_revision: 2
plan_commit: a75234db
state_revision: 2
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T11:30:14Z"
last_verified_commit: e12be217
last_reviewed_commit: null
verification_evidence: "Baseline 563 hits across 98 files -> 0 errors, 0 ignores; 13/13 stubtest passed; 1,339 framework/typing tests passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T11:30:14Z"
commit: e12be217
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md
    title: "Scout audit: TypeScript Client, Tools, and Lint Enforcement"
  - id: pyproject
    resource: pyproject.toml
    title: "Ruff, Mypy, and Pyright configuration"
tags:
  - lint
  - ruff
  - readability
---

# Enable return, pass, and __all__ simplification rules

## Objective & Scope Boundary

These rules catch redundant returns, unnecessary `pass` and `...`, chained `startswith`, verbose ternaries, and unsorted `__all__` [^scout]. Most hits autofix. `PIE790` has about 452 hits, mostly in stubs.

## Bounded Read Manifest

- `pyproject.toml` `[tool.ruff.lint]` [^pyproject]
- `uv run --no-sync ruff check src/py tools docs/examples --select RET501,RET504,RET505,PIE790,PIE810,FURB110,RUF022 --statistics`

## Contracts & Edge Cases

- Add the seven codes to `select`. Run `ruff check --fix` with only these codes, then fix the rest by hand.
- `RUF022` reorders `__all__`. If a test pins `__all__` order, change it to compare sets; order is not a contract.
- `.pyi` stubs change only in `...`/`pass` bodies; run `make stubtest` once if any stub changed.
- Class `equivalent`.

## Test Matrix

| Case | Input | Expected |
| --- | --- | --- |
| Rules pass | `ruff check` repo-wide | Exit 0 |
| Behavior | `pytest src/py/tests/unit/framework -q -x` sample | Pass |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra src/py/tests tools docs/examples && uv run --no-sync ruff format --check src/py tools docs/examples && uv run --no-sync pytest src/py/tests/unit/test_typing.py src/py/tests/unit/tools/test_bench_reports.py -q --tb=short
```

## Acceptance Criteria

- The seven rules pass repo-wide with no per-file ignores.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md` — Scout audit: TypeScript Client, Tools, and Lint Enforcement.
[^pyproject]: `pyproject.toml` — Ruff, Mypy, and Pyright configuration.
