---
type: Task
id: "ch01-databricks:t35"
chapter_id: ch01-databricks
title: "Update review areas, stub index, and AGENTS.md"
description: "Register vertebra-databricks paths in areas.toml, add vertebra._databricks to the native stubs index, and update AGENTS.md counts and targets."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: documentation_validation
depends_on:
  - "ch01-databricks:t34"
read_set:
  - ".agents/skills/review-core/references/areas.toml:184-216"
  - "docs/reference/native-stubs/index.md:12-26"
  - "AGENTS.md:1-58"
files:
  - .agents/skills/review-core/references/areas.toml
  - docs/reference/native-stubs/index.md
  - AGENTS.md
tests: []
estimated_loc: 30
plan_revision: 3
plan_commit: ca4b96e4
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: review-areas
    resource: .agents/skills/review-core/references/areas.toml
    title: "Review area path routing for PyO3 extensions"
  - id: stubs-index
    resource: docs/reference/native-stubs/index.md
    title: "Native extension stub catalog table"
  - id: agents-md
    resource: AGENTS.md
    title: "Crate list and Makefile command summary"
tags:
  - databricks
  - docs
  - review
---

# Update review areas, stub index, and AGENTS.md

## Objective & Scope Boundary

Add `vertebra-databricks` and `vertebra._databricks` to review routing, the stub index, and `AGENTS.md` (`REQ-05`).

`docs/reference/native-stubs/data.md` belongs to `t36`.

## Bounded Read Manifest

- `.agents/skills/review-core/references/areas.toml:184-216` — `[areas.pyo3-bridge].paths`.
- `docs/reference/native-stubs/index.md:12-26` — Native module table.
- `AGENTS.md:1-58` — Crate list, `make dev`, stubtest counts, wheel-check lines.

## Contracts & Edge Cases

- `areas.toml`: add `"src/rs/vertebra-databricks/**"` and `"src/py/vertebra/_databricks.pyi"` to `[areas.pyo3-bridge].paths`.
- `index.md`: add ``| **`vertebra._databricks`** | `vertebra-databricks` | Databricks SQL Statement Execution REST v2.0 and HiveServer2 Thrift over HTTP client with Arrow SHM output. |``.
- `AGENTS.md`: add `vertebra-databricks` to the crate list, `_databricks` to the `make dev` list, change `13-extension` to `14-extension`, add a `make databricks-test` line, and count `databricks-wheel-check` in the `core-wheel-check` line (`14` total).

## Test Matrix

| Check | Expected Result |
| --- | --- |
| `make review-check` | Passes |
| `grep` for the new paths and module | Present in all three files |

## Verification

```bash
make review-check
grep -n "vertebra-databricks\|_databricks" .agents/skills/review-core/references/areas.toml docs/reference/native-stubs/index.md AGENTS.md
```

`make lint-all` runs at `/flow:finish`.

## Acceptance Criteria

- `areas.toml` routes both paths to `pyo3-bridge`.
- `index.md` lists `vertebra._databricks`.
- `AGENTS.md` shows `14` extensions and both Databricks targets.

[^review-areas]: `.agents/skills/review-core/references/areas.toml` — Review area routing manifest.
[^stubs-index]: `docs/reference/native-stubs/index.md` — Native extension stubs index.
[^agents-md]: `AGENTS.md` — Repository instructions and command table.
