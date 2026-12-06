---
type: Task
id: "ch01-server-runtime:t15"
chapter_id: ch01-server-runtime
title: "Audit and cut remaining server modules"
description: "Apply R1, R2, and R4 to the server modules the scout did not audit: lanes.py, platform.py, _loops.py, _routing.py, _mounts.py, _realtime.py, _webtransport.py, _asgi/_queues.py, _asgi/_ws_bridge.py, and _wsgi/_frameworks.py."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on:
  - "ch01-server-runtime:t04"
  - "ch01-server-runtime:t17"
read_set:
  - "src/py/vertebra/server/lanes.py"
  - "src/py/vertebra/server/platform.py"
  - "src/py/vertebra/server/_loops.py"
  - "src/py/vertebra/server/_routing.py"
  - "src/py/vertebra/server/_mounts.py"
  - "src/py/vertebra/server/_asgi/_queues.py"
  - "src/py/vertebra/server/_asgi/_ws_bridge.py"
  - "src/py/vertebra/server/_realtime.py"
  - "src/py/vertebra/server/_webtransport.py"
  - "src/py/vertebra/server/_wsgi/_frameworks.py"
files:
  - src/py/vertebra/server/lanes.py
  - src/py/vertebra/server/platform.py
  - src/py/vertebra/server/_loops.py
  - src/py/vertebra/server/_routing.py
  - src/py/vertebra/server/_mounts.py
  - src/py/vertebra/server/_asgi/_queues.py
  - src/py/vertebra/server/_asgi/_ws_bridge.py
  - src/py/vertebra/server/_realtime.py
  - src/py/vertebra/server/_webtransport.py
  - src/py/vertebra/server/_wsgi/_frameworks.py
tests:
  - src/py/tests/unit/server
  - src/py/tests/unit/telemetry/test_telemetry_and_platform.py
estimated_loc: 300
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
  - server
  - audit
  - cleanup
---

# Audit and cut remaining server modules

## Objective & Scope Boundary

The scout took only grep counts for these ten modules, about 5,600 lines [^scout]. Read each one, apply R1, R2, and R4 [^root-spec], and cut what qualifies. Class: `equivalent` or `behavior_change`, internal. A cut that changes a documented name, argument, or fallback stops and goes under Root Spec Issues instead.

The chapter keep list in `spec.md` section 2.3 limits this task. `LaneConfig`, `LaneMetrics`, `EventLoopPool`, `CgroupQuota`, `SHMAllocationPolicy`, `LameDuckController`, and the `ZPages*` classes are documented; their signatures stay.

## Bounded Read Manifest

- The ten modules in `files:`, read in full. `_webtransport.py` is read after `t04` deleted `create_webtransport_dispatcher`.
- Their tests: `test_platform_metrics.py`, `test_runtime_tuning.py`, `test_routing.py`, `test_lazy_mounts.py`, `test_websocket_asgi.py`, `test_realtime_*.py`, `test_webtransport.py`, `test_wsgi.py`.

## Contracts & Edge Cases

Look for these patterns and record each cut in the table below:

- `isinstance`, `hasattr`, `getattr` with default, and `callable` on values typed by Vertebra code or `_vertebra.pyi` (R1).
- `except Exception` or `suppress(Exception)` around Vertebra code that is not cleanup, a user-callback boundary, or a fail-closed auth path (R2).
- Private functions, branches, flags, and constants with no caller outside tests; prove with `git grep -n -F` (R4).
- `Any` annotations on Vertebra types; replace with the real type (R1).

Keep:

- Platform probes of `/proc`, cgroup files, and `os` APIs that differ by OS; these read foreign state.
- Loop backend detection for `uvloop`, `winloop`, and `rloop`, which are optional imports.
- WebSocket and queue cancellation cleanup blocks.
- `_wsgi/_frameworks.py` probes of Flask and Django objects, which are foreign.

| File | Site | Pattern | Cut or keep reason |
| --- | --- | --- | --- |
| Fill in during execution | | | |

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Server suite | `src/py/tests/unit/server` | Passes; tests of deleted private branches removed |
| Platform metrics | `test_telemetry_and_platform.py` | Passes |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/server src/py/tests/unit/telemetry/test_telemetry_and_platform.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/server
```

## Acceptance Criteria

- The audit table lists every R1, R2, and R4 site found, with its decision.
- The listed tests and Ruff pass.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md` — Scout risks section listing unaudited areas.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — R1, R2, and R4.
