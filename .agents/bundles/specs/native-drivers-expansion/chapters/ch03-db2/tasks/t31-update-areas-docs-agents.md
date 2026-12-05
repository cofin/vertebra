---
type: Task
id: "ch03-db2:t31"
chapter_id: ch03-db2
title: "Update review areas, native-stubs docs, and AGENTS.md"
description: "Add vertebra-db2 and _db2.pyi to areas.toml, document vertebra._db2 in docs/reference/native-stubs/index.md, and update AGENTS.md."
worksheet_format: compact
status: draft
state: pending
priority: P3
verification_strategy: documentation_validation
depends_on:
  - "ch03-db2:t30"
read_set:
  - ".agents/skills/review-core/references/areas.toml:185-220"
  - "docs/reference/native-stubs/index.md:12-26"
  - "AGENTS.md:1-55"
files:
  - .agents/skills/review-core/references/areas.toml
  - docs/reference/native-stubs/index.md
  - docs/reference/native-stubs/data.md
  - AGENTS.md
tests: []
estimated_loc: 35
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-05T19:45:00Z"
commit: null
sources:
  - id: areas-toml
    resource: .agents/skills/review-core/references/areas.toml
    title: "Review area path ownership registry"
  - id: native-stubs-doc
    resource: docs/reference/native-stubs/index.md
    title: "Native PyO3 stub documentation index"
  - id: agents-md
    resource: AGENTS.md
    title: "Root agent instructions and quick verification targets"
tags:
  - db2
  - docs
  - metadata
---

# Update review areas, native-stubs docs, and `AGENTS.md`

## Objective & Scope Boundary

Register `vertebra-db2` and `src/py/vertebra/_db2.pyi` in `.agents/skills/review-core/references/areas.toml`, document `vertebra._db2` in `docs/reference/native-stubs/index.md`, and update crate counts and `db2-test` / `db2-wheel-check` commands in `AGENTS.md` [^areas-toml] [^native-stubs-doc] [^agents-md]. Do not rewrite unrelated knowledge chapters here (those refresh during parent-spec closeout).

## Bounded Read Manifest

- `.agents/skills/review-core/references/areas.toml:185-220`
- `docs/reference/native-stubs/index.md:12-26`
- `AGENTS.md:1-55`

## Contracts & Edge Cases

- `.agents/skills/review-core/references/areas.toml`:
  - Inside `[areas.pyo3-bridge].paths` (`prefix = "FFI"`), add `"src/rs/vertebra-db2/**"` and `"src/py/vertebra/_db2.pyi"`.
  - Verify `make review-check` accepts valid TOML and routes Db2 crate files to `pyo3-bridge`.
- `docs/reference/native-stubs/index.md` & `docs/reference/native-stubs/data.md`:
  - Add table row in `index.md`: `| **`vertebra._db2`** | `vertebra-db2` | IBM Db2 LUW pure-Rust DRDA client, connection pools, progressive LOBs, and Arrow output. |` in alphabetical order alongside `vertebra._databricks` and `vertebra._duckdb`.
  - Add matching `vertebra._db2` stub directive section in `data.md`.
- `AGENTS.md`:
  - Add `vertebra-db2` to the Rust crate list in the intro sentence (line 3).
  - Update the `make dev` companion list and the extension count in `make lint` / `make lint-all` (`15` -> `16` extensions after `ch01-databricks` and `ch02-mongodb`).
  - Add `make db2-test` command summary noting `make db2-wheel-check` verifies pure-Rust wheel isolation, and update `make db-conformance` engine list and `core-wheel-check` total count (`15` -> `16`).
- Keep prose free of exclamation marks and retired vocabulary terms.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Review manifest check | `make review-check` | Exits `0` with valid routing for `src/rs/vertebra-db2/**`. |
| TOML syntax | `areas.toml` | Parses cleanly via `tomllib.loads`. |
| Final lint & test check | `make lint-all && make db2-test` | Exits `0` across all 16 native extensions. |

## Verification

Run TOML check, `make review-check`, and final chapter `make lint-all` + `make db2-test`:

```bash
uv run --no-sync python -c "import tomllib, pathlib; tomllib.loads(pathlib.Path('.agents/skills/review-core/references/areas.toml').read_text())"
make review-check
make db2-test && make lint-all
```

## Acceptance Criteria

- `areas.toml` routes `src/rs/vertebra-db2/**` and `src/py/vertebra/_db2.pyi` to `FFI`.
- `docs/reference/native-stubs/index.md` documents `vertebra._db2`.
- `AGENTS.md` reflects `16` total extensions and lists `make db2-test` and `make db2-wheel-check`.

[^areas-toml]: `.agents/skills/review-core/references/areas.toml` — FFI review routing manifest.
[^native-stubs-doc]: `docs/reference/native-stubs/index.md` — Native extension stubs index table.
[^agents-md]: `AGENTS.md` — Repository crate list and quick verification table.
