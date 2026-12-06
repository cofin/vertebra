---
type: Task
id: "ch01-server-runtime:t14"
chapter_id: ch01-server-runtime
title: "Delete the CLI theme block registry (PA-29)"
description: "Delete register_startup_block, register_shutdown_block, get_startup_blocks, get_shutdown_blocks, and the render helpers in cli/theme.py, which nothing in production registers into."
worksheet_format: compact
status: stable
state: pending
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
plan_revision: 1
plan_commit: 83450587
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
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T02:10:00Z"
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

`cli/theme.py` keeps two module lists, `_STARTUP_BLOCKS` and `_SHUTDOWN_BLOCKS`, that nothing in production fills [^scout]. The register functions are documented in the CLI knowledge chapter [^cli-knowledge]. The root spec treats a documented dead symbol as public, so this task implements register row PA-29 and stays blocked until the owner approves it. Class: `behavior_change`, public.

## Bounded Read Manifest

- `src/py/vertebra/cli/theme.py`: `register_startup_block`, `register_shutdown_block`, `get_startup_blocks`, `get_shutdown_blocks`, `render_startup_blocks`, `render_shutdown_blocks`, `_STARTUP_BLOCKS`, `_SHUTDOWN_BLOCKS`, `__all__`.
- `src/py/vertebra/cli/banner/renderer.py` calls to `render_startup_blocks` and `render_shutdown_blocks`.
- `.agents/bundles/knowledge/domains/framework/cli.md` lines naming the registry.

## Contracts & Edge Cases

- Confirm no producer: `git grep -n -w register_startup_block` and `register_shutdown_block` show only `theme.py`, its test, and the knowledge chapter. Check `src/py/vertebra/extensions` for plugin hooks too.
- Delete the six functions and two lists, and remove the two render calls from `banner/renderer.py`.
- Delete the registry tests in `test_cli_theme.py`; keep tests of `Console` and the theme constants.
- Remove the registry sentence from `cli.md` in present tense.
- Add one entry to `docs/changelog/index.md` for the removed registry, and mirror it in `CHANGELOG.md` if that file carries release notes.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Startup banner | Banner renderer tests in `src/py/tests/unit/cli` | Same output, no block section |
| Theme suite | `test_cli_theme.py` | Passes without registry tests |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/cli -q --tb=short
uv run --no-sync ruff check src/py/vertebra/cli src/py/tests/unit/cli
```

## Acceptance Criteria

- `git grep -n "register_startup_block\|render_startup_blocks"` returns only changelog files.
- The CLI suite and Ruff pass.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md` — Scout finding 14, CLI part.
[^cli-knowledge]: `.agents/bundles/knowledge/domains/framework/cli.md` — Knowledge chapter that documents the block registry.
