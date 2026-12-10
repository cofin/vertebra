---
type: Task
id: "ch05-dead-code-deslop-and-hygiene:t17"
chapter_id: ch05-dead-code-deslop-and-hygiene
title: "Refresh tech-stack, workflow, packaging, and HTTP offload bundle docs"
description: "Update stale 0.10.0, 17-crate, 13-extension, and 12-companion counts plus removed dead symbols across tech-stack.md, workflow.md, packaging-and-pgo.md, and protocol-and-offload-modules.md."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: documentation_validation
depends_on:
  - "ch05-dead-code-deslop-and-hygiene:t01"
  - "ch05-dead-code-deslop-and-hygiene:t02"
read_set:
  - ".agents/bundles/product/tech-stack.md:1-180"
  - ".agents/bundles/knowledge/workflow.md:45-151"
  - ".agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md:100-135"
  - ".agents/bundles/knowledge/architecture/http/protocol-and-offload-modules.md:140-155"
  - "pyproject.toml:1-25"
  - "pyproject.toml:125-175"
  - "src/rs/Cargo.toml:1-35"
  - "Makefile:49-56"
  - "Makefile:105-115"
  - "Makefile:255-265"
  - "src/ts/vertebra-client/package.json:1-10"
files:
  - .agents/bundles/product/tech-stack.md
  - .agents/bundles/knowledge/workflow.md
  - .agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md
  - .agents/bundles/knowledge/architecture/http/protocol-and-offload-modules.md
tests: []
estimated_loc: 115
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-tech-stack
    resource: .agents/bundles/product/tech-stack.md
    title: "Vertebra Technology Stack bundle document"
  - id: src-workflow
    resource: .agents/bundles/knowledge/workflow.md
    title: "Vertebra Project Workflow bundle document"
  - id: src-packaging-pgo
    resource: .agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md
    title: "Standalone & Onefile Packaging, Wheel Matrix, and PGO Tooling"
  - id: src-http-modules
    resource: .agents/bundles/knowledge/architecture/http/protocol-and-offload-modules.md
    title: "Protocol and Offload Modules in vertebra-http"
  - id: src-cargo-toml
    resource: src/rs/Cargo.toml
    title: "Rust workspace manifest listing 21 member crates"
  - id: src-pyproject
    resource: pyproject.toml
    title: "Python package metadata at version 0.11.0"
  - id: src-makefile
    resource: Makefile
    title: "Makefile EXTENSIONS list, install flags, and db-conformance targets"
tags:
  - docs
  - hygiene
  - okf
completed_at: 2026-12-09T23:53:09Z
blocked_reason: null
---

# Task t17: Refresh Technology Stack, Workflow, Packaging, and HTTP Bundle Docs

## Objective & Scope Boundary

Update stale `0.10.0`, 17-crate, 13-extension, and 12-companion metadata in `.agents/bundles/product/tech-stack.md` [^src-tech-stack], `.agents/bundles/knowledge/workflow.md` [^src-workflow], and `.agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md` [^src-packaging-pgo] to match `0.11.0`, 21 Rust workspace crates [^src-cargo-toml], 17 PyO3 extensions, and 16 companion wheels (`REQ-15`). Also replace deleted `ONEFILE_TRAILER_STRUCT` with `TRAILER_STRUCT` in `packaging-and-pgo.md` and remove deleted `handle_h3_request` from `.agents/bundles/knowledge/architecture/http/protocol-and-offload-modules.md` [^src-http-modules]. Preserve OKF v0.2 frontmatter, truth-block `<= 40`-line budgets, relative link targets, and matching `[^id]:` footnotes.

## Bounded Read Manifest

- `.agents/bundles/product/tech-stack.md:1-180` — frontmatter sources, truth block (lines 105–115), crate table (lines 119–138), and Python config prose (lines 139–146).
- `.agents/bundles/knowledge/workflow.md:45-151` — command cheatsheet (lines 61–108) and wheel isolation rules (lines 121–130).
- `.agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md:100-135` — truth block (line 105), `OnefileBuilder` row (line 117), and wheel ownership counts (line 129).
- `.agents/bundles/knowledge/architecture/http/protocol-and-offload-modules.md:140-155` — `http3.rs` public symbol table row (line 147).
- `pyproject.toml:1-25`, `125-175` — `version = "0.11.0"`, runtime `pyyaml>=6.0`, and all 16 companion `vertebra-*==0.11.0` optional extras [^src-pyproject].
- `src/rs/Cargo.toml:1-35` — 21 workspace members at `version = "0.11.0"`.
- `Makefile:49-56`, `105-115`, `255-265` — `EXTENSIONS` (16 companions plus `_vertebra`), `make install` (`--group polars`), and `make db-conformance` engine list [^src-makefile].
- `src/ts/vertebra-client/package.json:1-10` — `@vertebra/client` version `0.11.0`.

## Contracts & Edge Cases

- In `.agents/bundles/product/tech-stack.md`:
  - Add `sources[]` entries and matching `[^src-*]:` footnotes for `src/rs/vertebra-databricks/Cargo.toml`, `src/rs/vertebra-db2/Cargo.toml`, `src/rs/vertebra-mongodb/Cargo.toml`, and `src/rs/vertebra-sybase/Cargo.toml`.
  - Update version strings from `0.10.0` to `0.11.0` across Python, Rust, TypeScript, and optional extras.
  - Update runtime dependencies in line 108 to include `pyyaml>=6.0` alongside `anyio>=4.0`, `msgspec>=0.18`, `rich>=13.0`, and `rich-click>=1.7`.
  - Update counts from `17 workspace crates`, `13 extensions`, and `12 companion wheels` to `21 workspace crates`, `17 extensions`, and `16 companion wheels` (`databricks`, `db2`, `mongodb`, `sybase` added).
  - Update the **Standalone Driver Extensions** truth bullet (line 112) to include `vertebra-databricks`, `vertebra-db2` (`justybase-db2 =0.1.0-alpha.3`), `vertebra-mongodb` (`mongodb =3.10.2`, `bson =3.1.0`), and `vertebra-sybase`.
  - Add rows to the Rust Workspace Crates table for `vertebra-databricks` (`_databricks`, `[databricks]`), `vertebra-db2` (`_db2`, `[db2]`), `vertebra-mongodb` (`_mongodb`, `[mongodb]`, feature `aws-auth`), and `vertebra-sybase` (`_sybase`, `[sybase]`).
  - Update line 144 `make install` command to `uv sync --all-extras --dev --group doc --group polars`.
  - Keep every truth block within `<= 40` lines and keep zero standalone `---` body rules.
- In `.agents/bundles/knowledge/workflow.md`:
  - Sync line 64 (`make install` comment) to include `--group polars` (`uv sync --all-extras --dev --group doc --group polars`, matching `Makefile:109`).
  - Update lines 65, 66, 71, 75, 77, 93, 124, and 125 from `13` extensions, `12` companions, and `0.10.0` to `17` PyO3 extensions, `16` companion crates, and the `0.11.0-alpha.1` example.
  - Add `databricks`, `db2`, `mongodb`, and `sybase` to `make dev-ext` (line 66) and add scoped engine test targets (`make databricks-test`, `make db2-test`, `make mongodb-test`, `make sybase-test`).
  - Update `make db-conformance` (line 94) to add `mongodb`, `db2`, and `sybase` only (`ENGINE=<duckdb|mysql|mariadb|mssql|oracle|redis|sqlite|valkey|mongodb|db2|sybase>`); omit `databricks` to match `Makefile:256-258` and `AGENTS.md:55`.
- In `.agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md`:
  - Replace `ONEFILE_TRAILER_STRUCT` with `TRAILER_STRUCT` at line 117.
  - Update lines 105 and 129 from `12 companion` and `vertebra-core==0.10.0` to `16 companion` (adding `databricks`, `db2`, `mongodb`, `sybase`) and `vertebra-core==0.11.0`.
- In `.agents/bundles/knowledge/architecture/http/protocol-and-offload-modules.md`:
  - Remove `` `handle_h3_request`, `` from the `http3.rs` public symbol list at line 147.
- Update `verified:` entries on all four documents with the current date and commit SHA during execution.

## Test Matrix

| Case | Target | Observable Assertion |
| :--- | :--- | :--- |
| Zero stale counts or deleted symbols | `rg` across all four files | Zero occurrences of `0.10.0`, `17 workspace crates`, `13 PyO3`, `13-ext`, `13 extensions`, `12 companion`, `ONEFILE_TRAILER_STRUCT`, or `handle_h3_request` remain. |
| Exact `Makefile` command parity | `workflow.md` lines 64 and 94 | Line 64 includes `--group polars`; line 94 lists `mongodb|db2|sybase` and omits `databricks`. |
| OKF bundle structure, links, and truth budgets | `make review-check` + `bb validate` | All four files pass frontmatter, truth-line limit, source existence, relative link, and privacy checks. |

## Verification

Verify bundle integrity, links, and stale-string removal:

```bash
! rg -n "0\.10\.0|17 workspace crates|13 PyO3|13-ext|13 extensions|12 companion|ONEFILE_TRAILER_STRUCT|handle_h3_request" .agents/bundles/product/tech-stack.md .agents/bundles/knowledge/workflow.md .agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md .agents/bundles/knowledge/architecture/http/protocol-and-offload-modules.md
make review-check
uv run --no-sync python -m tools.scripts.review_setup validate --rules bundles,privacy
uv run --no-sync pytest src/py/tests/unit/tools/test_review_setup.py -q --tb=short
```

## Acceptance Criteria

- [ ] `tech-stack.md` reflects `0.11.0`, 21 Rust crates, 17 PyO3 extensions, 16 companion wheels, `pyyaml>=6.0`, updated line 112 Standalone Driver Extensions, `--group polars`, and complete crate table rows and source footnotes.
- [ ] `workflow.md` reflects `--group polars` on line 64, `17` PyO3 extensions, `16` companions, `databricks`/`db2`/`mongodb`/`sybase` dev/test targets, and `mongodb|db2|sybase` (without `databricks`) in `make db-conformance`.
- [ ] `packaging-and-pgo.md` uses `TRAILER_STRUCT`, `0.11.0`, and `16 companion` counts; `protocol-and-offload-modules.md` drops `handle_h3_request`.
- [ ] Truth blocks stay `<= 40` lines with zero standalone `---` body rules, and `make review-check` exits `0`.

[^src-tech-stack]: `.agents/bundles/product/tech-stack.md` — Vertebra Technology Stack bundle document.
[^src-workflow]: `.agents/bundles/knowledge/workflow.md` — Vertebra Project Workflow bundle document.
[^src-packaging-pgo]: `.agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md` — Standalone & Onefile Packaging, Wheel Matrix, and PGO Tooling.
[^src-http-modules]: `.agents/bundles/knowledge/architecture/http/protocol-and-offload-modules.md` — Protocol and Offload Modules in vertebra-http.
[^src-cargo-toml]: `src/rs/Cargo.toml` — Rust workspace manifest listing 21 member crates.
[^src-pyproject]: `pyproject.toml` — Python package metadata at version 0.11.0.
[^src-makefile]: `Makefile` — Makefile EXTENSIONS list, install flags, and db-conformance targets.
