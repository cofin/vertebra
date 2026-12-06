---
type: Task
id: "ch03-db2:t34"
chapter_id: ch03-db2
title: "Update review areas, native-stubs docs, and AGENTS.md"
description: "Route vertebra-db2 files in areas.toml, document vertebra._db2 in the native-stubs reference, and update AGENTS.md crate lists and commands."
worksheet_format: compact
status: stable
state: pending
priority: P3
verification_strategy: documentation_validation
depends_on:
  - "ch03-db2:t33"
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
plan_revision: 3
plan_commit: ca4b96e4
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
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-05T23:30:00Z"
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
---

# Update review areas, native-stubs docs, and `AGENTS.md`

## Objective & Scope Boundary

Register `vertebra-db2` paths in `areas.toml`, document `vertebra._db2` in the native-stubs reference, and update `AGENTS.md` [^areas-toml] [^native-stubs-doc] [^agents-md]. Knowledge chapters refresh at parent-spec closeout.

## Bounded Read Manifest

- `.agents/skills/review-core/references/areas.toml:185-220`
- `docs/reference/native-stubs/index.md:12-26`
- `AGENTS.md:1-55`

## Contracts & Edge Cases

- `areas.toml`: add `"src/rs/vertebra-db2/**"` and `"src/py/vertebra/_db2.pyi"` to `[areas.pyo3-bridge].paths`.
- `index.md`: a `vertebra._db2` row between `vertebra._databricks` and `vertebra._duckdb`; `data.md`: a matching stub section.
- `AGENTS.md`: add `vertebra-db2` to the crate list, `_db2` to the `make dev` list, extension counts `15` to `16`, a `make db2-test` line that mentions `make db2-wheel-check`, `db2` in the `db-conformance` engines, and the `core-wheel-check` total `15` to `16`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Review routing | `make review-check` | Exits `0`. |
| TOML | `areas.toml` | Parses. |

## Verification

```bash
uv run --no-sync python -c "import tomllib, pathlib; tomllib.loads(pathlib.Path('.agents/skills/review-core/references/areas.toml').read_text())"
make review-check
```

## Acceptance Criteria

- `areas.toml` routes Db2 files to `pyo3-bridge`.
- Docs and `AGENTS.md` list `vertebra._db2` and the Db2 make targets.

[^areas-toml]: `.agents/skills/review-core/references/areas.toml` — Review area path ownership registry.
[^native-stubs-doc]: `docs/reference/native-stubs/index.md` — Native PyO3 stub documentation index.
[^agents-md]: `AGENTS.md` — Root agent instructions and quick verification targets.
