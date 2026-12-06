---
type: Task
id: "ch12-tooling-enforcement:t19"
chapter_id: ch12-tooling-enforcement
title: "Audit release, benchmark, and security workflows"
description: "Read release.yaml, release-binaries.yml, benchmark.yml, security.yml, and cache-cleanup.yml and replace inline copies of Makefile recipes with make calls."
worksheet_format: compact
status: stable
state: pending
priority: P3
verification_strategy: static_validation
depends_on: []
read_set:
  - ".github/workflows/release.yaml"
  - ".github/workflows/release-binaries.yml"
  - ".github/workflows/benchmark.yml"
  - ".github/workflows/security.yml"
  - ".github/workflows/cache-cleanup.yml"
  - "Makefile"
files:
  - ".github/workflows/release.yaml"
  - ".github/workflows/release-binaries.yml"
  - ".github/workflows/benchmark.yml"
  - ".github/workflows/security.yml"
  - ".github/workflows/cache-cleanup.yml"
tests: []
estimated_loc: 60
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
  - id: makefile
    resource: Makefile
    title: "Lint, test, docs, and wheel-check targets"
tags:
  - ci
  - audit
  - duplication
---

# Audit release, benchmark, and security workflows

## Objective & Scope Boundary

The scout did not read these five workflows [^scout]. This task finds steps that copy a Makefile recipe and replaces them with the target.

## Bounded Read Manifest

- The five workflow files.
- `Makefile` target recipes they may copy: `build`, `bench`, `bench-check`, `docs`, `lint-all`, `core-wheel-check` [^makefile]

## Contracts & Edge Cases

- Replace a step only when its commands match a Makefile recipe in effect. Release steps that differ on purpose (signing, publishing, matrix-specific flags) stay.
- Keep `twine check --strict` in `release.yaml` and the `build_ci_wheels.py verify` call.
- Record each workflow left unchanged with a one-line reason in `verification_evidence`.
- Class `equivalent`.

## Test Matrix

| Case | Input | Expected |
| --- | --- | --- |
| Workflow syntax | `yaml.safe_load` on each file | Parses |
| Target exists | `make -n <target>` for each new call | Exit 0 |

## Verification

```bash
uv run --no-sync python -c "import yaml, glob; [yaml.safe_load(open(p)) for p in glob.glob('.github/workflows/*.y*ml')]"
```

## Acceptance Criteria

- No workflow step duplicates a Makefile recipe without a recorded reason.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md` — Scout audit: TypeScript Client, Tools, and Lint Enforcement.
[^makefile]: `Makefile` — Lint, test, docs, and wheel-check targets.
