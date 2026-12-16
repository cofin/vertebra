---
type: Task
id: "ch12:t09"
chapter_id: ch12-packaging-and-docs
title: "Update AGENTS.md, CHANGELOG.md, and validate strict OKF bundle (#529, #552)"
description: "Sync AGENTS.md and CHANGELOG.md with the ch01-ch12 backlog fixes and #552 core/server data extension split, then run final OKF, packaging, and lint checks."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: documentation_validation
depends_on:
  - "ch12:t05"
  - "ch12:t06"
  - "ch12:t07"
  - "ch12:t08"
  - "ch12:t10"
  - "ch12:t11"
  - "ch12:t12"
  - "ch12:t13"
  - "ch12:t14"
read_set:
  - "AGENTS.md:1-79"
  - "CHANGELOG.md:1-35"
files:
  - AGENTS.md
  - CHANGELOG.md
tests: []
estimated_loc: 120
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: agents-md
    resource: "repo:AGENTS.md"
    title: "Repository agent instructions and quick verification commands"
  - id: changelog-md
    resource: "repo:CHANGELOG.md"
    title: "Repository changelog Unreleased section"
tags:
  - docs
  - changelog
  - agents-md
  - okf-validate
  - issue-529
  - issue-552
---

## Objective & Scope Boundary

Complete chapter `ch12` by updating `AGENTS.md` and `CHANGELOG.md` to reflect all `ch01`–`ch12` changes and `#552` core/server wheel packaging, then running the full OKF validation and repository lint/wheel checks.

Scope boundaries:
- Edit only `AGENTS.md` and `CHANGELOG.md` (`docs/reference/cli.md` is owned by `ch01:t08` -> `ch09:t09` and is not duplicated here).
- Keep `AGENTS.md` concise and matching live `Makefile` targets and packaging rules.
- Keep `CHANGELOG.md` entries under `## Unreleased` grounded strictly in verified commits/changes from `ch01`–`ch12` without fabricated items.

## Bounded Read Manifest

- `AGENTS.md:1-79` — Flow operational rules, bundle entry points, and quick verification commands[^agents-md]
- `CHANGELOG.md:1-35` — `## Unreleased` changelog entries and formatting style[^changelog-md]

## Contracts & Edge Cases

1. **`AGENTS.md`**:
   - Verify all listed quick verification commands and bundle entry points against `Makefile` and `.agents/bundles/index.md`, adding any updated packaging or OKF validation note needed for `#552` and `#529` without inflating file length.
2. **`CHANGELOG.md`**:
   - Add concise `### Added`, `### Changed`, and `### Fixed` bullets under `## Unreleased` summarizing:
     - Issue `#552`: move framework-free `vertebra.extensions.{sqlalchemy,sqlspec,alchemy,broker}` modules, `storage_common.py`, and `sqlalchemy.dialects` entry points into `vertebra-core`. Keep the seven framework-coupled modules and host/protocol extensions in `vertebra-server`.
     - Resolved backlog fixes across CLI/logging (`ch01`), agent protocols (`ch02`), build/codegen/gRPC/APEX (`ch03`), and database/cloud/TLS drivers (`ch04`–`ch07`).
     - Queues/broker/SHM cache/pub-sub (`ch08`), SQLSpec/SQLAlchemy/host extensions (`ch09`), framework/server/security/storage (`ch10`), TypeScript client (`ch11`), and OKF limitation docs (`ch12`, `#529`).

## Test Matrix

- `bb okf validate --strict --json` reports `"valid": true` with zero findings across the entire bundle.
- `make review-check`, `make lint-py`, `make core-wheel-check`, `make server-wheel-check`, and `make postgres-wheel-check` all exit `0`.

## Verification

- `bb okf validate --strict --json`
- `make review-check`
- `uv run --no-sync pytest src/py/tests/unit/test_import_boundaries.py src/py/tests/unit/build/packaging/test_extension_wheels.py src/py/tests/unit/db/test_optional_driver_wheels.py -q --tb=short`
- `make core-wheel-check && make server-wheel-check && make postgres-wheel-check`
- `make lint-py`

## Acceptance Criteria

- `AGENTS.md` and `CHANGELOG.md` match the post-`ch12` repository state.
- Strict OKF validation, review check, wheel checks, import boundary tests, and `make lint-py` pass cleanly.
