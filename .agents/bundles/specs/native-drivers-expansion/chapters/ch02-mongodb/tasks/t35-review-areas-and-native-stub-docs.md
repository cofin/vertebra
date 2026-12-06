---
type: Task
id: "ch02-mongodb:t35"
chapter_id: ch02-mongodb
title: "Route vertebra-mongodb in review areas and document the native stub"
description: "Add vertebra-mongodb paths to areas.toml and add vertebra._mongodb to docs/reference/native-stubs/index.md and data.md."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: documentation_validation
depends_on:
  - "ch02-mongodb:t31"
read_set:
  - ".agents/skills/review-core/references/areas.toml:184-216"
  - "docs/reference/native-stubs/index.md:1-26"
  - "docs/reference/native-stubs/data.md:1-60"
files:
  - .agents/skills/review-core/references/areas.toml
  - docs/reference/native-stubs/index.md
  - docs/reference/native-stubs/data.md
tests: []
estimated_loc: 30
plan_revision: 3
plan_commit: ca4b96e4
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-05T22:00:00Z"
sources:
  - id: review-areas
    resource: .agents/skills/review-core/references/areas.toml
    title: "Review area path routing manifest for pyo3-bridge"
  - id: stub-docs
    resource: docs/reference/native-stubs/index.md
    title: "Public native extension stub index table"
  - id: stub-data-docs
    resource: docs/reference/native-stubs/data.md
    title: "Data extension stub reference page"
tags:
  - docs
  - review-routing
  - mongodb
---

# t35 — Route `vertebra-mongodb` in review areas and document the native stub

## Objective & Scope Boundary

Register `vertebra-mongodb` in review routing and the native stub reference [^review-areas] [^stub-docs] [^stub-data-docs]. `AGENTS.md` lives in `t36`. Keep every `ch01-databricks` entry.

## Bounded Read Manifest

- `.agents/skills/review-core/references/areas.toml:184-216` — `[areas.pyo3-bridge].paths`.
- `docs/reference/native-stubs/index.md:1-26` — Native module table.
- `docs/reference/native-stubs/data.md:1-60` — Per-extension stub sections.

## Contracts & Edge Cases

- `areas.toml`: add `"src/rs/vertebra-mongodb/**"` and `"src/py/vertebra/_mongodb.pyi"` under `[areas.pyo3-bridge].paths`.
- `index.md`: add a sorted row for `vertebra._mongodb` (`vertebra-mongodb`): pure-Rust MongoDB document and command client with typed BSON, raw batch cursors, and shared-memory Arrow export.
- `data.md`: add a `vertebra._mongodb` stub directive section matching its neighbors.
- No standalone `---` rules or exclamation marks.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
| --- | --- | --- |
| Routing manifest | `make review-check` | Exit `0` |
| Routing paths | `tomllib` parse of `areas.toml` | Both paths in `pyo3-bridge` |

## Verification

```bash
uv run --no-sync python -c 'import tomllib; p = tomllib.load(open(".agents/skills/review-core/references/areas.toml", "rb"))["areas"]["pyo3-bridge"]["paths"]; assert "src/rs/vertebra-mongodb/**" in p and "src/py/vertebra/_mongodb.pyi" in p'
make review-check
```

## Acceptance Criteria

- [ ] `areas.toml` routes both MongoDB paths to `pyo3-bridge`.
- [ ] `index.md` and `data.md` document `vertebra._mongodb`.
- [ ] `make review-check` exits `0`.

[^review-areas]: `.agents/skills/review-core/references/areas.toml` — Review area path routing table.
[^stub-docs]: `docs/reference/native-stubs/index.md` — Native stub reference index.
[^stub-data-docs]: `docs/reference/native-stubs/data.md` — Data extension stub reference page.
