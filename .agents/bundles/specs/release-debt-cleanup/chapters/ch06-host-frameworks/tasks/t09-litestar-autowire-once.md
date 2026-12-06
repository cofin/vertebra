---
type: Task
id: "ch06-host-frameworks:t09"
chapter_id: ch06-host-frameworks
title: "Run AutowirePlugin pre-init in one place"
description: "Merge the two AutowirePlugin pre-run blocks in the Litestar plugin and route compiler into one private helper."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/extensions/litestar/plugin.py::VertebraPlugin.on_app_init"
  - "src/py/vertebra/extensions/litestar/router.py::RouteCompiler.compile"
files:
  - src/py/vertebra/extensions/litestar/plugin.py
  - src/py/vertebra/extensions/litestar/router.py
tests:
  - src/py/tests/unit/extensions/test_litestar_plugin.py
  - src/py/tests/unit/extensions/test_litestar_ecosystem_autowire.py
estimated_loc: 40
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T12:00:00Z"
last_verified_commit: 3fc83643
last_reviewed_commit: null
verification_evidence: "_claim_autowire_plugins consolidated in litestar/router.py, 87 passed, ruff/mypy/pyright 0 errors"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T12:00:00Z"
commit: 3fc83643
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md
    title: "Scout audit: Host-Framework Extensions"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec requirements R1-R9 and Owner Approval Register"
tags:
  - cleanup
  - duplication
  - litestar
---

# Run AutowirePlugin pre-init in one place

## Objective & Scope Boundary

`VertebraPlugin.on_app_init` and `RouteCompiler.compile` each detect an `AutowirePlugin`, mark it executed, and call its `on_app_init` (scout finding 13, class `equivalent`) [^scout]. Move the detection and marking into one private helper in `litestar/router.py` and call it from both sites. The plugin site keeps passing `app_config` and using the return value; the router site keeps passing `app`.

## Bounded Read Manifest

- `litestar/plugin.py::VertebraPlugin.on_app_init` (the `configured_plugins` loop) and `_EXECUTED_AUTOWIRE_PLUGINS`.
- `litestar/router.py::RouteCompiler.compile`.

## Contracts & Edge Cases

- `AutowirePlugin` is a third-party class. The `type(...).__name__` match, `getattr(plugin, "_autowire_executed", False)`, and the `suppress(AttributeError, TypeError)` blocks are host probes and stay.
- The plugin site also replaces `raw_plugin.on_app_init` with an identity lambda. Keep that step at the plugin site only.

## Test Matrix

| Case | Test file | Expectation |
| --- | --- | --- |
| AutowirePlugin runs once across plugin init and route compile | `test_litestar_ecosystem_autowire.py` | Passes unchanged |
| No AutowirePlugin configured | `test_litestar_plugin.py` | Passes unchanged |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_litestar_plugin.py src/py/tests/unit/extensions/test_litestar_ecosystem_autowire.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/extensions src/py/tests/unit/extensions src/py/tests/unit/server
```

## Acceptance Criteria

- The autowire detection loop body exists once.

Provenance: [^root-spec].

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md` — Scout audit: Host-Framework Extensions.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec requirements R1-R9 and Owner Approval Register.
