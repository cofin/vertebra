---
type: Task
id: "ch02-mongodb:t25"
chapter_id: ch02-mongodb
title: "Update review routing, native stub index, and AGENTS.md inventory"
description: "Add vertebra-mongodb and _mongodb.pyi to areas.toml, docs/reference/native-stubs/index.md, and AGENTS.md."
worksheet_format: compact
status: draft
state: pending
priority: P2
verification_strategy: documentation_validation
depends_on:
  - "ch02-mongodb:t24"
read_set:
  - ".agents/skills/review-core/references/areas.toml:184-216"
  - "docs/reference/native-stubs/index.md:1-26"
  - "AGENTS.md:1-56"
files:
  - .agents/skills/review-core/references/areas.toml
  - docs/reference/native-stubs/index.md
  - docs/reference/native-stubs/data.md
  - AGENTS.md
tests: []
estimated_loc: 40
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-05T19:41:06Z"
sources:
  - id: review-areas
    resource: .agents/skills/review-core/references/areas.toml
    title: "Review area path routing manifest for pyo3-bridge"
  - id: stub-docs
    resource: docs/reference/native-stubs/index.md
    title: "Public native extension stub index table"
  - id: agents-md
    resource: AGENTS.md
    title: "Workspace crate inventory and Makefile command reference"
tags:
  - docs
  - review-routing
  - mongodb
---

# t25 — Update review routing, native stub index, and `AGENTS.md` inventory

## Objective & Scope Boundary

Register `vertebra-mongodb` and `vertebra._mongodb` in `.agents/skills/review-core/references/areas.toml`, `docs/reference/native-stubs/index.md`, and `AGENTS.md` so review routing, developer docs, and agent instructions reflect the new companion wheel [^review-areas] [^stub-docs] [^agents-md]. Preserve all updates from `ch01-databricks`.

## Bounded Read Manifest

- `.agents/skills/review-core/references/areas.toml:184-216` — `[areas.pyo3-bridge].paths`.
- `docs/reference/native-stubs/index.md:1-26` — Native module summary table.
- `AGENTS.md:1-56` — Top runtime crate list, `make dev` extension list, `make lint` / `make lint-all` extension counts, and `make db-conformance` engine list.

## Contracts & Edge Cases

- **`.agents/skills/review-core/references/areas.toml`:**
  - Append `"src/rs/vertebra-mongodb/**"` and `"src/py/vertebra/_mongodb.pyi"` under `[areas.pyo3-bridge].paths`.
- **`docs/reference/native-stubs/index.md` & `docs/reference/native-stubs/data.md`:**
  - Add row in `index.md`: `| **`vertebra._mongodb`** | `vertebra-mongodb` | Pure-Rust MongoDB document and command client with typed BSON codecs, raw batch cursors, and shared-memory Arrow export. |` (alphabetical matching surrounding table).
  - Add matching `vertebra._mongodb` stub directive section in `data.md`.
- **`AGENTS.md`:**
  - Add `vertebra-mongodb` to the opening crate list and `_mongodb` to `make dev` description.
  - Advance the stubtest/wheel-check extension count by 1 (from `14` after `ch01-databricks` to `15`).
  - Add `make mongodb-test` command summary line (noting `make mongodb-wheel-check`).
  - Add `mongodb` to the `make db-conformance` `ENGINE=<...>` list.
- Avoid standalone `---` rules inside Markdown bodies, retired vocabulary words, or exclamation marks.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
| --- | --- | --- |
| Review manifest check | `make review-check` | Exit `0` with valid TOML and zero routing errors |
| Full read-only lint | `make lint-all` | Exit `0` across TS, Python, Rust, extras, metadata, and 15-ext stubtest |
| Docs prose check | `bb design check docs/reference/native-stubs/index.md` | Zero findings |

## Verification

```bash
# Validate review routing manifest and TOML syntax
uv run --no-sync python -c 'import tomllib; d = tomllib.load(open(".agents/skills/review-core/references/areas.toml", "rb")); p = d["areas"]["pyo3-bridge"]["paths"]; assert "src/rs/vertebra-mongodb/**" in p and "src/py/vertebra/_mongodb.pyi" in p'
make review-check

# Run full chapter verification check
make lint-all
```

## Acceptance Criteria

- [ ] `areas.toml` routes `src/rs/vertebra-mongodb/**` and `src/py/vertebra/_mongodb.pyi` to `pyo3-bridge`.
- [ ] `docs/reference/native-stubs/index.md` documents `vertebra._mongodb`.
- [ ] `AGENTS.md` lists `vertebra-mongodb`, `make mongodb-test`, `make mongodb-wheel-check`, `mongodb` in `db-conformance`, and updated extension count (`15`).
- [ ] `make review-check` and `make lint-all` exit `0`.

[^review-areas]: `.agents/skills/review-core/references/areas.toml` — Review area path routing table.
[^stub-docs]: `docs/reference/native-stubs/index.md` — Native stub reference index.
[^agents-md]: `AGENTS.md` — Workspace crate and Makefile inventory.
