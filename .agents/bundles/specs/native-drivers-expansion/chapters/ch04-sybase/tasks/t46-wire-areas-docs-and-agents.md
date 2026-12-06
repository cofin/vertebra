---
type: Task
id: "ch04-sybase:t46"
chapter_id: ch04-sybase
title: "Update areas.toml, native stub docs, and AGENTS.md"
description: "Route vertebra-sybase paths in review-core areas.toml, document vertebra._sybase in the native stub reference, and update the AGENTS.md inventory."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: documentation_validation
depends_on:
  - "ch04-sybase:t45"
read_set:
  - ".agents/skills/review-core/references/areas.toml:184-228"
  - "docs/reference/native-stubs/index.md:12-26"
  - "docs/reference/native-stubs/data.md"
  - "AGENTS.md:1-75"
files:
  - .agents/skills/review-core/references/areas.toml
  - docs/reference/native-stubs/index.md
  - docs/reference/native-stubs/data.md
  - AGENTS.md
tests: []
estimated_loc: 35
plan_revision: 3
plan_commit: ca4b96e4
last_reviewed_commit: null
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
updated_at: "2026-12-05T22:30:00Z"
commit: null
sources:
  - id: review-areas
    resource: .agents/skills/review-core/references/areas.toml
    title: "PyO3 bridge review area path patterns"
  - id: native-stubs-index
    resource: docs/reference/native-stubs/index.md
    title: "Native extension stub reference table"
  - id: agents-md
    resource: AGENTS.md
    title: "Repository crate inventory and Makefile command table"
tags:
  - sybase
  - wiring
  - docs
---

# Update areas.toml, native stub docs, and AGENTS.md

## Objective & Scope Boundary

Finish documentation wiring. Full suites run at `/flow:finish`. [^review-areas] [^native-stubs-index] [^agents-md]

## Bounded Read Manifest

- `.agents/skills/review-core/references/areas.toml:184-228`
- `docs/reference/native-stubs/index.md:12-26`
- `docs/reference/native-stubs/data.md`
- `AGENTS.md:1-75`

## Contracts & Edge Cases

- `areas.toml`: add `"src/rs/vertebra-sybase/**"` and `"src/py/vertebra/_sybase.pyi"` to `[areas.pyo3-bridge].paths`.
- `index.md`: add `| **\`vertebra._sybase\`** | \`vertebra-sybase\` | Pure-Rust Sybase TDS 5.0 client with ENCRYPT4 login, dynamic SQL, and Arrow output. |`; `data.md`: add the matching stub section.
- `AGENTS.md`: add `vertebra-sybase` to the crate list, `_sybase` to the `make dev` comment, the extension count `17` in the lint comments, a `make sybase-test` line noting `make sybase-wheel-check`, `sybase` to the `db-conformance` engine list, and the `core-wheel-check` total `16` to `17`.
- No exclamation marks or local paths.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Review routing | `make review-check` | Passes |
| Docs mention | `index.md`, `data.md`, `AGENTS.md` | Each names `vertebra._sybase` or `vertebra-sybase` |

## Verification

```bash
make review-check
grep -q 'vertebra._sybase' docs/reference/native-stubs/index.md && grep -q 'vertebra._sybase' docs/reference/native-stubs/data.md && grep -q 'sybase-test' AGENTS.md && grep -q '17 total wheel checks' AGENTS.md
```

## Acceptance Criteria

- [ ] `areas.toml` routes Sybase paths to `pyo3-bridge`.
- [ ] Docs and `AGENTS.md` list `vertebra._sybase`, `sybase-test`, `sybase-wheel-check`, the `sybase` conformance engine, and `17 total wheel checks`.

[^review-areas]: `.agents/skills/review-core/references/areas.toml` — PyO3 bridge review area path patterns.
[^native-stubs-index]: `docs/reference/native-stubs/index.md` — Native extension stub reference table.
[^agents-md]: `AGENTS.md` — Repository crate inventory and Makefile command table.
