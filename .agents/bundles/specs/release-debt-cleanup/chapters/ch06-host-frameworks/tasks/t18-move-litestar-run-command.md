---
type: Task
id: "ch06-host-frameworks:t18"
chapter_id: ch06-host-frameworks
title: "Move the Litestar run command to cli.py"
description: "Pure move of _build_litestar_run_command and its nested run_command from litestar/plugin.py into a new litestar/cli.py."
worksheet_format: compact
status: stable
state: pending
priority: P3
verification_strategy: characterization
depends_on:
  - "ch06-host-frameworks:t09"
read_set:
  - "src/py/vertebra/extensions/litestar/plugin.py::_build_litestar_run_command"
  - "src/py/vertebra/extensions/litestar/plugin.py::VertebraPlugin.on_cli_init"
files:
  - src/py/vertebra/extensions/litestar/plugin.py
  - src/py/vertebra/extensions/litestar/cli.py
tests:
  - src/py/tests/unit/extensions/test_litestar_plugin.py
estimated_loc: 280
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
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md
    title: "Scout audit: Host-Framework Extensions"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec requirements R1-R9 and Owner Approval Register"
tags:
  - cleanup
  - file-split
  - litestar
  - cli
---

# Move the Litestar run command to cli.py

## Objective & Scope Boundary

`litestar/plugin.py::_build_litestar_run_command` is 260 lines with a 161-line nested `run_command` [^scout]. Move it to a new `litestar/cli.py` as `build_litestar_run_command` and import it in `VertebraPlugin.on_cli_init`. Pure move.

## Bounded Read Manifest

- `litestar/plugin.py::_build_litestar_run_command` and `VertebraPlugin.on_cli_init`.

## Contracts & Edge Cases

- `cli.py` has an empty `__all__` or none of its names are public; `vertebra.extensions.litestar` exports do not change.
- The `click` import moves with the function.
- `plugin.py` imports `click` at module level today, so `plugin.py` may import `cli.py` at module level with no change in load behavior.

## Test Matrix

| Case | Test file | Expectation |
| --- | --- | --- |
| `litestar run` command registration and options | `test_litestar_plugin.py` | Passes with only import-path edits |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_litestar_plugin.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/extensions src/py/tests/unit/extensions src/py/tests/unit/server
```

## Acceptance Criteria

- `litestar/plugin.py` no longer defines the run command.
- No logic change.

Provenance: [^root-spec].

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md` — Scout audit: Host-Framework Extensions.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec requirements R1-R9 and Owner Approval Register.
