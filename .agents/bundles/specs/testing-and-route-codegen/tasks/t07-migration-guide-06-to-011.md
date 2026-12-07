---
type: Task
id: "testing-and-route-codegen:t07"
flow_id: testing-and-route-codegen
title: "Write 0.6 to 0.11 migration guide and wire into docs navigation (#253)"
description: "Author docs/getting-started/migration.md covering all verified 0.6 to 0.11 breaking changes and accurate 0.11 APIs, link from getting-started/index.md, and wire into zensical.toml."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "docs/getting-started/migration.md"
  - "docs/getting-started/index.md"
  - "zensical.toml"
files:
  - "docs/getting-started/migration.md"
  - "docs/getting-started/index.md"
  - "zensical.toml"
tests: []
estimated_loc: 220
plan_revision: 1
plan_commit: 85e8cb98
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
created_at: "2026-12-07T14:25:00Z"
updated_at: "2026-12-07T14:25:00Z"
commit: null
sources:
  - id: primary
    resource: zensical.toml
    title: "Primary implementation target"
tags:
  - testing
  - codegen
---

# Write 0.6 to 0.11 migration guide and wire into docs navigation (#253)

## Objective & Scope Boundary

Author docs/getting-started/migration.md covering all verified 0.6 to 0.11 breaking changes and accurate 0.11 APIs, link from getting-started/index.md, and wire into zensical.toml. [^primary].

## Acceptance Criteria

- Behavior implemented cleanly with targeted unit tests and zero lint, typing, or stubtest regressions.

[^primary]: `zensical.toml` — Primary implementation target.
