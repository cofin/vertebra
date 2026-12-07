---
type: Task
id: "hotfix-v011-bugs:t09"
flow_id: hotfix-v011-bugs
title: "Reset QuickJS SSRPool slot on unsettled Promises and runtime errors"
description: "Inspect __ssr_render return values as Value, settle microtask Promises via Promise::finish(), reject unsettled Promises (WouldBlock), and reset the slot on any render error or pending job."
worksheet_format: compact
status: stable
state: completed
priority: P0
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-bundler/src/ssr.rs"
files:
  - "src/rs/vertebra-bundler/src/ssr.rs"
tests:
  - "src/rs/vertebra-bundler/src/ssr.rs"
estimated_loc: 120
plan_revision: 1
plan_commit: 0e518262
state_revision: 2
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T13:06:00Z"
last_verified_commit: a31438c8
last_reviewed_commit: a31438c8
verification_evidence: "cargo fmt/clippy -D warnings + 32 vertebra-bundler tests passed"
created_at: "2026-12-07T12:40:00Z"
updated_at: "2026-12-07T13:06:00Z"
commit: null
sources:
  - id: primary
    resource: src/rs/vertebra-bundler/src/ssr.rs
    title: "Primary implementation target"
tags:
  - hotfix
---

# Reset QuickJS SSRPool slot on unsettled Promises and runtime errors

## Objective & Scope Boundary

Inspect __ssr_render return values as Value, settle microtask Promises via Promise::finish(), reject unsettled Promises (WouldBlock), and reset the slot on any render error or pending job. [^primary].

## Acceptance Criteria

- Behavior fixed with targeted negative and regression unit tests passing cleanly under strict Ruff, Mypy, Pyright, and Clippy.

[^primary]: `src/rs/vertebra-bundler/src/ssr.rs` — Primary implementation target.
