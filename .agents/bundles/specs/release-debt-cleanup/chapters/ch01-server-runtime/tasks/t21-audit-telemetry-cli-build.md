---
type: Task
id: "ch01-server-runtime:t21"
chapter_id: ch01-server-runtime
title: "Audit and cut telemetry, CLI inspect, and build codegen"
description: "Apply R1, R2, and R4 to telemetry/{otel,logger,db_propagation}.py, cli/{workers,inspect_cmd}.py, build/{_vite,_import_map}.py, and build/codegen/, which no other audit task covers."
worksheet_format: compact
status: stable
state: pending
priority: P3
verification_strategy: characterization
depends_on:
  - "ch01-server-runtime:t05"
read_set:
  - "src/py/vertebra/telemetry/otel.py"
  - "src/py/vertebra/telemetry/logger.py"
  - "src/py/vertebra/telemetry/db_propagation.py"
  - "src/py/vertebra/cli/workers.py"
  - "src/py/vertebra/cli/inspect_cmd.py"
  - "src/py/vertebra/build/_vite.py"
  - "src/py/vertebra/build/_import_map.py"
  - "src/py/vertebra/build/codegen/"
files:
  - src/py/vertebra/telemetry/otel.py
  - src/py/vertebra/telemetry/logger.py
  - src/py/vertebra/telemetry/db_propagation.py
  - src/py/vertebra/cli/workers.py
  - src/py/vertebra/cli/inspect_cmd.py
  - src/py/vertebra/build/_vite.py
  - src/py/vertebra/build/_import_map.py
  - src/py/vertebra/build/codegen/
tests:
  - src/py/tests/unit/telemetry
  - src/py/tests/unit/cli
  - src/py/tests/unit/build
  - src/py/tests/unit/codegen
estimated_loc: 250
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
    title: "Scout risks section listing unaudited areas"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "R1, R2, and R4"
tags:
  - telemetry
  - cli
  - build
  - audit
---

# Audit and cut telemetry, CLI inspect, and build codegen

## Objective & Scope Boundary

These modules sit in chapter scope, but the scout audited none of them and no other task reads them for R1, R2, or R4 [^scout]. They hold about 5,000 lines. Read each one, apply R1, R2, and R4 [^root-spec], and cut what qualifies. Class: `equivalent` or `behavior_change`, internal. A cut that changes a documented name, CLI option, argument, or fallback stops and goes under Root Spec Issues instead.

Limits from the chapter keep list:

- `cli/inspect_cmd.py` and `build/codegen/_metadata.py` keep their `getattr` probes of Litestar, FastAPI, Starlette, Flask, and Django objects.
- `telemetry/otel.py` keeps its optional third-party version probes.
- `telemetry/db_propagation.py` keeps its probes of foreign connection objects.
- Do not edit `cli/ai.py`; `ch07` owns its MCP bridge import.
- Do not edit `telemetry/plugin.py`; `t05` owns it.

## Bounded Read Manifest

- The files in `files:`, read in full.
- Their tests under the directories in `tests:`.

## Contracts & Edge Cases

Look for these patterns and record each cut in the table below:

- `isinstance`, `hasattr`, `getattr` with default, and `callable` on values Vertebra code produces (R1).
- `except Exception` or `suppress(Exception)` around Vertebra code that is not cleanup, a user-callback boundary, or an OpenTelemetry SDK call (R2). CLI top-level handlers that print a user message and exit stay.
- Private symbols and branches with no production caller, proved with `git grep -n -F` (R4).
- Function-local imports that are not optional imports and break no cycle move to module level.
- If the audit would change more than about 1,000 lines, stop after the telemetry and CLI files and record the build files under Open Questions in the planner notes.

| File | Site | Pattern | Cut or keep reason |
| --- | --- | --- | --- |
| Fill in during execution | | | |

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Telemetry suite | `src/py/tests/unit/telemetry` | Passes |
| CLI suite | `src/py/tests/unit/cli` | Passes |
| Build and codegen suites | `src/py/tests/unit/build`, `src/py/tests/unit/codegen` | Passes |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/telemetry src/py/tests/unit/cli src/py/tests/unit/codegen src/py/tests/unit/build -q --tb=short --ignore=src/py/tests/unit/build/test_tauri_sidecar.py --ignore=src/py/tests/unit/build/test_sidecar_runtime.py
uv run --no-sync ruff check src/py/vertebra/telemetry src/py/vertebra/cli src/py/vertebra/build
```

## Acceptance Criteria

- The audit table lists every R1, R2, and R4 site found, with its decision.
- The listed tests and Ruff pass.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md` — Scout risks section listing unaudited areas.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — R1, R2, and R4.
