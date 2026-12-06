---
type: Task
id: "ch12-tooling-enforcement:t17"
chapter_id: ch12-tooling-enforcement
title: "Stop py-test rebuilding and run pytest once in check"
description: "Drop the dev prerequisite and stubtest from py-test, and compose check so stubtest and the pytest suite each run once."
worksheet_format: compact
status: stable
state: blocked
priority: P2
verification_strategy: static_validation
depends_on:
  - "ch12-tooling-enforcement:t16"
  - "ch12-tooling-enforcement:t32"
read_set:
  - "Makefile"
  - "AGENTS.md"
files:
  - "Makefile"
  - "CHANGELOG.md"
tests: []
estimated_loc: 20
plan_revision: 1
plan_commit: 83450587
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: "Owner approval pending for PA-27"
unblock_condition: "Root spec Owner Approval Register marks PA-27 approved"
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
  - id: makefile
    resource: Makefile
    title: "Lint, test, docs, and wheel-check targets"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec, requirements, and Owner Approval Register"
tags:
  - makefile
  - testing
  - tooling
---

# Stop py-test rebuilding and run pytest once in check

## Objective & Scope Boundary

`make check` runs stubtest twice and the full pytest suite twice, and `make py-test` rebuilds all 13 extensions [^scout] [^makefile]. This task implements register row PA-27 [^root-spec]. Docs for the new behavior are in `t32`.

## Bounded Read Manifest

- `Makefile` targets `py-test`, `test`, `coverage`, `check` after `t16` [^makefile]

## Contracts & Edge Cases

- `py-test` loses the `dev` prerequisite and its stubtest line; it runs `uv run --no-sync pytest $(PYTEST_ARGS) src/py/tests -q`.
- `check: dev lint rs-test ts-test coverage`. Stubtest runs once inside `lint`; pytest runs once inside `coverage`.
- `test: rs-test py-test ts-test` stays for running tests without coverage.
- Class `behavior_change`, public (developer workflow): a bare `make py-test` no longer builds extensions.
- Add one `CHANGELOG.md` entry under the unreleased heading for this change, in the same commit.

## Test Matrix

| Case | Input | Expected |
| --- | --- | --- |
| py-test | `make -n py-test` | No `maturin` and no `stubtest` line |
| check | `make -n check` | One `mypy.stubtest`, one `pytest ... src/py/tests` |

## Verification

```bash
make -n py-test | grep -c -E "maturin|stubtest" | grep -qx 0 && test "$(make -n check | grep -c 'pytest .*src/py/tests')" -eq 1
```

## Acceptance Criteria

- `make -n check` shows one stubtest and one pytest run.
- `make -n py-test` shows no build step.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md` — Scout audit: TypeScript Client, Tools, and Lint Enforcement.
[^makefile]: `Makefile` — Lint, test, docs, and wheel-check targets.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec, requirements, and Owner Approval Register.
