---
type: Task
id: "ch01-databricks:t26"
chapter_id: ch01-databricks
title: "Update review areas, stub index, and AGENTS.md"
description: "Register vertebra-databricks paths in areas.toml, add vertebra._databricks to docs/reference/native-stubs/index.md, and update AGENTS.md counts and targets."
worksheet_format: compact
status: draft
state: pending
priority: P2
verification_strategy: documentation_validation
depends_on:
  - "ch01-databricks:t25"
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
plan_revision: 2
plan_commit: 1e737c47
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
    title: "Repository crate list and Makefile command summary"
tags:
  - databricks
  - docs
  - review
---

# Update review areas, stub index, and AGENTS.md

## Objective & Scope Boundary

Update `.agents/skills/review-core/references/areas.toml`, `docs/reference/native-stubs/index.md`, and `AGENTS.md` to include `vertebra-databricks` and `vertebra._databricks` (`REQ-05`).

Do not touch `docs/reference/native-stubs/data.md` (`t27` updates it in parallel) or archive any knowledge chapters yet.

## Bounded Read Manifest

- `.agents/skills/review-core/references/areas.toml:184-216` — `[areas.pyo3-bridge]` `paths` array.
- `docs/reference/native-stubs/index.md:12-26` — Native module summary table.
- `AGENTS.md:1-58` — Crate list on line 3, `make dev`/`make lint`/`make lint-all` extension counts, and `make core-wheel-check` line.

## Contracts & Edge Cases

- `.agents/skills/review-core/references/areas.toml`: add `"src/rs/vertebra-databricks/**"` and `"src/py/vertebra/_databricks.pyi"` under `[areas.pyo3-bridge].paths`.
- `docs/reference/native-stubs/index.md`: add row ``| **`vertebra._databricks`** | `vertebra-databricks` | Databricks SQL Statement Execution REST v2.0 and HiveServer2 Thrift over HTTP client with Arrow SHM output. |``.
- `AGENTS.md`:
  - Add `vertebra-databricks` to the line-3 Rust runtime crate list.
  - Add `_databricks` to `make dev` summary and update `13-extension` stubtest wording to `14-extension`.
  - Add a `make databricks-test` command summary line and include `databricks` in `make core-wheel-check` (`14 total wheel checks`).

## Test Matrix

| Check | Expected Result |
| --- | --- |
| `make review-check` | Passes with valid TOML and path routing |
| `make lint-all` | Passes across TS, Python, Rust, extras, metadata, and 14-extension stubtest |

## Verification

Validate review area definitions and run the repository read-only lint suite.

```bash
make review-check
make lint-all
```

## Acceptance Criteria

- `areas.toml` routes `src/rs/vertebra-databricks/**` and `src/py/vertebra/_databricks.pyi` to `pyo3-bridge`.
- `docs/reference/native-stubs/index.md` documents `vertebra._databricks`.
- `AGENTS.md` reflects `14` extensions, `make databricks-test`, and `databricks-wheel-check`.

[^review-areas]: `.agents/skills/review-core/references/areas.toml` — Review area routing manifest.
[^stubs-index]: `docs/reference/native-stubs/index.md` — Native extension stubs index.
[^agents-md]: `AGENTS.md` — Repository instructions and command table.
