---
type: Task
id: "t04"
chapter_id: ch02-drivers-and-runtime
title: "Classify statements after recursive CTE clauses"
description: "Classify statements after recursive CTE clauses."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set: ["src/rs/vertebra-spanner/src/cursor.rs::skip_cte_prefix"]
files: ["src/rs/vertebra-spanner/src/cursor.rs"]
tests: ["src/rs/vertebra-spanner/src/cursor.rs"]
estimated_loc: 185
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 2e5df178
sources:
  - id: spangres-cte
    resource: "repo:src/rs/vertebra-spanner/src/cursor.rs::skip_cte_prefix"
    title: "Classify statements after recursive CTE clauses"
tags: [compatibility]
---
# Classify statements after recursive CTE clauses

## Objective & Scope Boundary

Classify statements after recursive CTE clauses.[^spangres-cte] Preserve unrelated driver defaults.

## Bounded Read Manifest

- `src/rs/vertebra-spanner/src/cursor.rs::skip_cte_prefix`

## Contracts & Edge Cases

After each CTE body consume SEARCH DEPTH or BREADTH FIRST BY identifier lists SET name and optional CYCLE columns SET mark with optional TO value DEFAULT value then USING path. Respect comments, quoted names, literals and balanced expressions. Resume at the next CTE comma or outer verb. Keep the existing fallback on malformed input and guarantee forward progress.

## Test Matrix

Assert local classification returns Dml for outer INSERT, UPDATE and DELETE and query routing for SELECT. Cover both clauses separately and together, repeated CTEs, quoted keyword names and incomplete clauses without a server.

## Verification

```sh
cargo test -q --manifest-path src/rs/Cargo.toml -p vertebra-spanner
```

## Acceptance Criteria

- [ ] Assert local classification returns Dml for outer INSERT, UPDATE and DELETE and query routing for SELECT.
- [ ] Run the listed checks and identify any skipped live cases.
