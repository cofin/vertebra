---
type: Task
id: "hotfix-v011-bugs:t01"
flow_id: hotfix-v011-bugs
title: "Fix Postgres Text OID inference and warm text-format negotiation (#247)"
description: "Return OID 0 for PgValue::Text in infer_parameter_oid, force Format::Text for PgValue::Text in warm/described format negotiation, and pin repeated :name compilation in SQLSpec Postgres tests."
worksheet_format: compact
status: stable
state: completed
priority: P0
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-postgres/src/metadata.rs"
  - "src/rs/vertebra-postgres/src/session/connection_query.rs"
  - "src/rs/vertebra-postgres/src/pipeline.rs"
  - "src/rs/vertebra-postgres/src/portal/arrow_select.rs"
files:
  - "src/rs/vertebra-postgres/src/metadata.rs"
  - "src/rs/vertebra-postgres/src/session/connection_query.rs"
  - "src/rs/vertebra-postgres/src/pipeline.rs"
  - "src/rs/vertebra-postgres/src/portal/arrow_select.rs"
tests:
  - "src/rs/vertebra-postgres/tests/metadata_normalization.rs"
  - "src/py/tests/unit/extensions/sqlspec/adapters/test_postgres_compiler.py"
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
last_verified_commit: f38f7db8
last_reviewed_commit: f38f7db8
verification_evidence: "cargo fmt/clippy -D warnings + 321 vertebra-postgres tests + 24 SQLSpec compiler tests passed"
created_at: "2026-12-07T12:40:00Z"
updated_at: "2026-12-07T13:06:00Z"
commit: null
sources:
  - id: primary
    resource: src/rs/vertebra-postgres/src/metadata.rs
    title: "Primary implementation target"
tags:
  - hotfix
---

# Fix Postgres Text OID inference and warm text-format negotiation (#247)

## Objective & Scope Boundary

Return OID 0 for PgValue::Text in infer_parameter_oid, force Format::Text for PgValue::Text in warm/described format negotiation, and pin repeated :name compilation in SQLSpec Postgres tests. [^primary].

## Acceptance Criteria

- Behavior fixed with targeted negative and regression unit tests passing cleanly under strict Ruff, Mypy, Pyright, and Clippy.

[^primary]: `src/rs/vertebra-postgres/src/metadata.rs` — Primary implementation target.
