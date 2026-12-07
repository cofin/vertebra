---
type: Task
id: "ch11-tests-core:t23"
chapter_id: ch11-tests-core
title: "Sync the test matrix chapter and changelog"
description: "Rewrite the polyglot test matrix for the new test layout and confirm the changelog needs no further chapter 11 entry."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: static_validation
depends_on:
  - "ch11-tests-core:t04"
  - "ch11-tests-core:t10"
  - "ch11-tests-core:t11"
  - "ch11-tests-core:t12"
  - "ch11-tests-core:t13"
  - "ch11-tests-core:t14"
  - "ch11-tests-core:t15"
  - "ch11-tests-core:t16"
  - "ch11-tests-core:t17"
  - "ch11-tests-core:t18"
  - "ch11-tests-core:t19"
  - "ch11-tests-core:t20"
  - "ch11-tests-core:t21"
  - "ch11-tests-core:t22"
read_set:
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
  - CHANGELOG.md
  - .agents/bundles/specs/release-debt-cleanup/spec.md
files:
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
  - CHANGELOG.md
tests: []
estimated_loc: 80
plan_revision: 2
plan_commit: a75234db
state_revision: 3
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T08:15:41Z"
last_verified_commit: d8bd7d6e
last_reviewed_commit: 5883c08c
verification_evidence: "Fast Chapter Gate green (ruff, strict mypy 442/442 files, 15,999 collected, 374 passed, review_setup validate)"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T08:29:44Z"
commit: d8bd7d6e
sources:
  - id: test-matrix
    resource: .agents/bundles/knowledge/testing/polyglot-test-matrix.md
    title: "Polyglot test matrix and test file references"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root cleanup spec, R7, and Owner Approval Register"
  - id: changelog
    resource: CHANGELOG.md
    title: "Release changelog"
tags:
  - docs
  - tests
  - knowledge
---

# Sync the test matrix chapter and changelog

## Objective & Scope Boundary

Rewrite `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` in present tense so it describes the mirrored Python test layout: `tests/unit/<pkg>/test_<module>.py`, the `unit/agent/{core,mcp,a2a,providers}` packages, `unit/test_import_boundaries.py`, and the helper naming `_<topic>_doubles.py` [^test-matrix]. Confirm `CHANGELOG.md` needs no further chapter 11 entry [^root-spec] [^changelog].

## Bounded Read Manifest

- `.agents/bundles/knowledge/testing/polyglot-test-matrix.md`
- `CHANGELOG.md` (top unreleased section)
- Root spec section 3 and the Owner Approval Register row PA-26

## Contracts & Edge Cases

- Move tasks already fixed individual paths. This task rewrites the layout description, the directory table, and any prose that still names a catch-all file.
- Add one sentence stating that `unit/test_import_boundaries.py` holds permanent import-boundary gates, and that chapter 12 replaces its `schema_components`, function-scoped-import, and `eval` scanners with `TID251`, `PLC0415`, and `S307`.
- `CHANGELOG.md`: `t22` already adds the approved PA-26 line. Confirm that no other chapter 11 change is user-facing; test layout and test deletions need no changelog line. Edit `CHANGELOG.md` only to fix a test path it names.
- Update root spec section 3 counter for this chapter's rows only if the root spec owner asks; do not edit the root spec otherwise.

## Test Matrix

| Check | Expectation |
| --- | --- |
| `python -m tools.scripts.review_setup validate` | passes |
| `git grep -n -E "test_(core_and_observability|runtime_and_workflows|mcp_core_and_plugin|mcp_protocol_sessions_and_sse|telemetry_and_platform|framework_subdomains|packaging_and_pgo)" -- .agents docs` | returns nothing |

## Verification

```bash
uv run --no-sync python -m tools.scripts.review_setup validate
git grep -n -E "test_(core_and_observability|runtime_and_workflows|mcp_core_and_plugin|mcp_protocol_sessions_and_sse|telemetry_and_platform|framework_subdomains|packaging_and_pgo)" -- .agents docs ; test $? -eq 1
```

## Acceptance Criteria

- The test matrix chapter describes only the current layout, with no history.
- `CHANGELOG.md` names no moved test path.

[^test-matrix]: `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` — Polyglot test matrix and test file references.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R7, and Owner Approval Register.
[^changelog]: `CHANGELOG.md` — Release changelog.
