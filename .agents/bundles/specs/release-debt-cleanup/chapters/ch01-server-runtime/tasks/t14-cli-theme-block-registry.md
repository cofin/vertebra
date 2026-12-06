---
type: Task
id: "ch01-server-runtime:t14"
chapter_id: ch01-server-runtime
title: "Delete the CLI theme block registry (PA-29)"
description: "Deferred: PA-29 declined by user because register_startup_block and register_shutdown_block are end-user plugin hooks rendered by cli/banner/renderer.py."
worksheet_format: compact
status: stable
state: deferred
deferred_by: "user"
deferred_reason: "PA-29 declined: register_startup_block and register_shutdown_block are end-user plugin hooks rendered by cli/banner/renderer.py"
priority: P3
verification_strategy: characterization
depends_on:
  - "ch01-server-runtime:t19"
read_set:
  - "src/py/vertebra/cli/theme.py::register_startup_block"
  - "src/py/vertebra/cli/theme.py::render_startup_blocks"
  - "src/py/vertebra/cli/banner/renderer.py"
  - ".agents/bundles/knowledge/domains/framework/cli.md"
files:
  - src/py/vertebra/cli/theme.py
  - src/py/vertebra/cli/banner/renderer.py
  - src/py/tests/unit/cli/test_cli_theme.py
  - .agents/bundles/knowledge/domains/framework/cli.md
  - docs/changelog/index.md
  - CHANGELOG.md
tests:
  - src/py/tests/unit/cli/test_cli_theme.py
  - src/py/tests/unit/cli
estimated_loc: 90
plan_revision: 2
plan_commit: a75234db
state_revision: 2
claimed_by: null
claimed_at: null
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T03:45:00Z"
commit: null
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md
    title: "Scout finding 14, CLI part"
  - id: cli-knowledge
    resource: .agents/bundles/knowledge/domains/framework/cli.md
    title: "Knowledge chapter that documents the block registry"
tags:
  - cli
  - dead-code
  - public-api
---

# Delete the CLI theme block registry (PA-29)

## Objective & Scope Boundary

Deferred by user decision: PA-29 is declined because `register_startup_block` and `register_shutdown_block` in `cli/theme.py` [^scout] are end-user plugin hooks rendered by `cli/banner/renderer.py` and documented in the CLI knowledge chapter [^cli-knowledge]. No files are modified; the registry remains part of the public CLI surface.

## Bounded Read Manifest

- `src/py/vertebra/cli/theme.py`: `register_startup_block`, `register_shutdown_block`, `get_startup_blocks`, `get_shutdown_blocks`, `render_startup_blocks`, `render_shutdown_blocks`.
- `src/py/vertebra/cli/banner/renderer.py` calls to `render_startup_blocks` and `render_shutdown_blocks`.
- `.agents/bundles/knowledge/domains/framework/cli.md` lines naming the registry.

## Contracts & Edge Cases

- Keep `register_startup_block`, `register_shutdown_block`, `get_startup_blocks`, `get_shutdown_blocks`, `render_startup_blocks`, `render_shutdown_blocks`, and the renderer hooks unchanged.
- No downstream task depends on `t14`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Theme registry preserved | `test_cli_theme.py` | Existing registry tests stay passing |

## Verification

No execution required while `state: deferred`.

## Acceptance Criteria

- Task remains `deferred` with `cli/theme.py`, `cli/banner/renderer.py`, and `cli.md` untouched.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md` — Scout finding 14, CLI part.
[^cli-knowledge]: `.agents/bundles/knowledge/domains/framework/cli.md` — Knowledge chapter that documents the block registry.
