---
type: Task
id: "ch02-mongodb:t35"
chapter_id: ch02-mongodb
title: "Route vertebra-mongodb in review areas, document native stubs, and update AGENTS.md"
description: "Add vertebra-mongodb paths to areas.toml, document vertebra._mongodb in native-stubs docs, and update the AGENTS.md crate, extension, and Makefile inventory."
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
  - "AGENTS.md:1-56"
files:
  - .agents/skills/review-core/references/areas.toml
  - docs/reference/native-stubs/index.md
  - docs/reference/native-stubs/data.md
  - AGENTS.md
tests: []
estimated_loc: 42
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-06T03:45:00Z"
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
  - id: agents-md
    resource: AGENTS.md
    title: "Workspace crate inventory and Makefile command reference"
  - id: makefile
    resource: Makefile
    title: "mongodb-test and mongodb-wheel-check targets from t31"
tags:
  - docs
  - review-routing
  - agents
  - mongodb
---

# t35 — Route `vertebra-mongodb` in review areas, document native stubs, and update `AGENTS.md`

## Objective & Scope Boundary

Register `vertebra-mongodb` in review routing, the native stub reference, and the `AGENTS.md` workspace and command inventory [^review-areas] [^stub-docs] [^stub-data-docs] [^agents-md] [^makefile]. Keep every `ch01-databricks` entry intact.

## Bounded Read Manifest

- `.agents/skills/review-core/references/areas.toml:184-216` — `[areas.pyo3-bridge].paths`.
- `docs/reference/native-stubs/index.md:1-26` — Native module table.
- `docs/reference/native-stubs/data.md:1-60` — Per-extension stub sections.
- `AGENTS.md:1-56` — Crate list, `make dev` extensions, lint extension counts, engine test lines, `db-conformance` engines.

## Contracts & Edge Cases

- `areas.toml`: add `"src/rs/vertebra-mongodb/**"` and `"src/py/vertebra/_mongodb.pyi"` under `[areas.pyo3-bridge].paths`.
- `docs/reference/native-stubs/index.md`: add a sorted row for `vertebra._mongodb` (`vertebra-mongodb`): pure-Rust MongoDB document and command client with typed BSON, raw batch cursors, and shared-memory Arrow export.
- `docs/reference/native-stubs/data.md`: add a `vertebra._mongodb` stub directive section matching its neighbors.
- `AGENTS.md`:
  - Add `vertebra-mongodb` to the opening crate list and `_mongodb` to the `make dev` extension list.
  - Raise the `make lint` / `make lint-all` stubtest extension count by one (from `14` after `ch01-databricks` to `15`).
  - Add a `make mongodb-test` line that mentions `make mongodb-wheel-check`.
  - Raise the `core-wheel-check` total from `14` (after `ch01-databricks`) to `15`.
  - Add `mongodb` to the `make db-conformance` `ENGINE=<...>` list.
- No standalone `---` rules or exclamation marks.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
| --- | --- | --- |
| Routing manifest | `make review-check` | Exit `0` |
| Routing paths | `tomllib` parse of `areas.toml` | Both paths in `pyo3-bridge` |
| `AGENTS.md` inventory | `grep` for `vertebra-mongodb`, `mongodb-test`, `ENGINE=<` with `mongodb`, `15-extension`, `15 total wheel checks` | All present |

## Verification

```bash
uv run --no-sync python -c 'import tomllib; p = tomllib.load(open(".agents/skills/review-core/references/areas.toml", "rb"))["areas"]["pyo3-bridge"]["paths"]; assert "src/rs/vertebra-mongodb/**" in p and "src/py/vertebra/_mongodb.pyi" in p'
grep -q "vertebra-mongodb" AGENTS.md && grep -q "make mongodb-test" AGENTS.md && grep -q "mongodb-wheel-check" AGENTS.md
grep -E "^make db-conformance" AGENTS.md | grep -q "mongodb"
test "$(grep -c '15-extension' AGENTS.md)" -ge 2
grep -q '15 total wheel checks' AGENTS.md
make review-check
```

## Acceptance Criteria

- [ ] `areas.toml` routes both MongoDB paths to `pyo3-bridge`.
- [ ] `docs/reference/native-stubs/index.md` and `data.md` document `vertebra._mongodb`.
- [ ] `AGENTS.md` lists `vertebra-mongodb`, `_mongodb`, `make mongodb-test`, `make mongodb-wheel-check`, `mongodb` in `db-conformance`, and count `15`.
- [ ] `make review-check` exits `0`.

[^review-areas]: `.agents/skills/review-core/references/areas.toml` — Review area path routing table.
[^stub-docs]: `docs/reference/native-stubs/index.md` — Native stub reference index.
[^stub-data-docs]: `docs/reference/native-stubs/data.md` — Data extension stub reference page.
[^agents-md]: `AGENTS.md` — Workspace crate and Makefile inventory.
[^makefile]: `Makefile` — `mongodb-test` and `mongodb-wheel-check` targets.
