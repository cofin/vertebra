---
type: Task
id: "ch04-sybase:t32"
chapter_id: ch04-sybase
title: "Update areas.toml, native stub index, and AGENTS.md"
description: "Route vertebra-sybase paths in review-core areas.toml, document vertebra._sybase in docs/reference/native-stubs/index.md, update AGENTS.md inventory, and run final chapter checks."
worksheet_format: compact
status: draft
state: pending
priority: P2
verification_strategy: documentation_validation
depends_on:
  - "ch04-sybase:t31"
read_set:
  - ".agents/skills/review-core/references/areas.toml:184-228"
  - "docs/reference/native-stubs/index.md:12-26"
  - "AGENTS.md:1-56"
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
  - id: review-areas
    resource: .agents/skills/review-core/references/areas.toml
    title: "PyO3 bridge review area path patterns"
  - id: native-stubs-index
    resource: docs/reference/native-stubs/index.md
    title: "PyO3 native extension stub reference table"
  - id: agents-md
    resource: AGENTS.md
    title: "Repository crate inventory and Makefile command table"
tags:
  - sybase
  - wiring
  - docs
  - review-routing
---

# Update `areas.toml`, native stub index, and `AGENTS.md`

## Objective & Scope Boundary

Finish `ch04-sybase` shared wiring by updating `.agents/skills/review-core/references/areas.toml`, `docs/reference/native-stubs/index.md`, and `AGENTS.md`, then run the full chapter recovery check (`make sybase-test`, `make sybase-wheel-check`, `make lint-all`, `make review-check`).

## Bounded Read Manifest

- `.agents/skills/review-core/references/areas.toml:184-228`
- `docs/reference/native-stubs/index.md:12-26`
- `AGENTS.md:1-56`

## Contracts & Edge Cases

- `.agents/skills/review-core/references/areas.toml`:
  - Under `[areas.pyo3-bridge].paths`, add `"src/rs/vertebra-sybase/**",` and `"src/py/vertebra/_sybase.pyi",`.
- `docs/reference/native-stubs/index.md` & `docs/reference/native-stubs/data.md`:
  - Add a table row in `index.md`: `| **\`vertebra._sybase\`** | \`vertebra-sybase\` | Pure-Rust SAP ASE TDS 5.0 client with RSA auth, dynamic SQL, and Arrow output. |`.
  - Add matching `vertebra._sybase` stub directive section in `data.md`.
- `AGENTS.md`:
  - Add `vertebra-sybase` to the top-line Rust runtime crate list.
  - Add `_sybase` to the `make dev` summary comment.
  - Update extension stubtest count in `make lint` / `make lint-all` comments to `17` (after `databricks`, `mongodb`, `db2`, and `sybase` all land).
  - Add `make sybase-test` line mirroring `make mssql-test` (noting `make sybase-wheel-check`).
  - Add `sybase` to the `make db-conformance` `ENGINE=<...>` list.
- Avoid exclamation marks, local workstation paths, and retired prose words in all documentation edits.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Review routing | `make review-check` | Passes manifest and privacy validation |
| Scoped Sybase suite | `make sybase-test` | Rust tests, `stubtest`, and Python tests pass |
| Wheel isolation | `make sybase-wheel-check` | Clean standalone `vertebra-sybase` wheel |
| Full read-only lint | `make lint-all` | Ruff, Mypy, Pyright, Biome, Clippy, extras, metadata, and 17-ext stubtest pass |

## Verification

Run the final targeted chapter check across Sybase tests, wheel isolation, lint, and review manifests.

```bash
make sybase-test
make sybase-wheel-check
make lint-all
make review-check
```

## Acceptance Criteria

- [ ] `areas.toml` routes `src/rs/vertebra-sybase/**` and `src/py/vertebra/_sybase.pyi` to `pyo3-bridge`.
- [ ] `docs/reference/native-stubs/index.md` documents `vertebra._sybase`.
- [ ] `AGENTS.md` reflects `vertebra-sybase`, `17` extensions, `make sybase-test`, `make sybase-wheel-check`, and `db-conformance`.
- [ ] `make sybase-test`, `make sybase-wheel-check`, `make lint-all`, and `make review-check` all exit `0`.
