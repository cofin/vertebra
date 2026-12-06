---
type: Task
id: "ch01-databricks:t35"
chapter_id: ch01-databricks
title: "Update review areas, stub docs, and AGENTS.md"
description: "Register vertebra-databricks paths in areas.toml, document vertebra._databricks in the native stubs index and data reference, and update AGENTS.md counts and targets."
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
  - "docs/reference/native-stubs/data.md:35-65"
  - "docs/reference/native-stubs/data.md:135-167"
  - "AGENTS.md:1-58"
files:
  - .agents/skills/review-core/references/areas.toml
  - docs/reference/native-stubs/index.md
  - docs/reference/native-stubs/data.md
  - AGENTS.md
tests: []
estimated_loc: 55
plan_revision: 4
plan_commit: a75234db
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
  - id: stubs-data
    resource: docs/reference/native-stubs/data.md
    title: "Storage and database driver stub reference directives"
  - id: agents-md
    resource: AGENTS.md
    title: "Crate list and Makefile command summary"
tags:
  - databricks
  - docs
  - review
---

# Update review areas, stub docs, and AGENTS.md

## Objective & Scope Boundary

Add `vertebra-databricks` and `vertebra._databricks` to review routing [^review-areas], the native stub index [^stubs-index] and data stub API reference [^stubs-data], and `AGENTS.md` (`REQ-05`) [^agents-md].

## Bounded Read Manifest

- `.agents/skills/review-core/references/areas.toml:184-216` — `[areas.pyo3-bridge].paths` [^review-areas].
- `docs/reference/native-stubs/index.md:12-26` — Native module table [^stubs-index].
- `docs/reference/native-stubs/data.md:35-65`, `135-167` — `BigQuery & Spanner` directive format and `Redis`/`Valkey` sections at the end of the file [^stubs-data].
- `AGENTS.md:1-58` — Crate list, `make dev`, stubtest counts, wheel-check lines [^agents-md].

## Contracts & Edge Cases

- `areas.toml`: add `"src/rs/vertebra-databricks/**"` and `"src/py/vertebra/_databricks.pyi"` to `[areas.pyo3-bridge].paths`.
- `docs/reference/native-stubs/index.md`: add ``| **`vertebra._databricks`** | `vertebra-databricks` | Databricks SQL Statement Execution REST v2.0 and HiveServer2 Thrift over HTTP client with Arrow SHM output. |``.
- `docs/reference/native-stubs/data.md`: add a `## Databricks SQL` section with one intro sentence naming REST v2.0, HiveServer2 Thrift over HTTP, and shared-memory Arrow output, plus `:::` `mkdocstrings` directives for `vertebra._databricks.SyncDatabricksClient`, `AsyncDatabricksClient`, `SyncDatabricksCursor`, and `AsyncDatabricksCursor` matching the `options:` indentation of neighboring sections.
- `AGENTS.md`: add `vertebra-databricks` to the crate list, `_databricks` to the `make dev` list, change `13-extension` to `14-extension`, add a `make databricks-test` line, and count `databricks-wheel-check` in the `core-wheel-check` line (`14` total).

## Test Matrix

| Check | Expected Result |
| --- | --- |
| `make review-check` | Passes |
| `grep` for the new paths and module | Present in `areas.toml`, `index.md`, `data.md`, and `AGENTS.md` |
| `grep -c "::: vertebra\._databricks\." docs/reference/native-stubs/data.md` | `4` |

## Verification

```bash
make review-check
grep -n "vertebra-databricks\|_databricks" .agents/skills/review-core/references/areas.toml docs/reference/native-stubs/index.md docs/reference/native-stubs/data.md AGENTS.md
test "$(grep -c '::: vertebra\._databricks\.' docs/reference/native-stubs/data.md)" -eq 4
```

`make lint-all` and `make docs` run at `/flow:finish`.

## Acceptance Criteria

- `areas.toml` routes both paths to `pyo3-bridge`.
- `index.md` lists `vertebra._databricks` and `data.md` lists all four `vertebra._databricks` classes.
- `AGENTS.md` shows `14` extensions and both Databricks targets.

[^review-areas]: `.agents/skills/review-core/references/areas.toml` — Review area routing manifest.
[^stubs-index]: `docs/reference/native-stubs/index.md` — Native extension stubs index.
[^stubs-data]: `docs/reference/native-stubs/data.md` — Database native stub API reference page.
[^agents-md]: `AGENTS.md` — Repository instructions and command table.
