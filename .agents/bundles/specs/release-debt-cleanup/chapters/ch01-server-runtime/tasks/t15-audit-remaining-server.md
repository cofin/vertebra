---
type: Task
id: "ch01-server-runtime:t15"
chapter_id: ch01-server-runtime
title: "Cut R1, R3, and R4 sites in server lanes, platform, loops, routing, and webtransport"
description: "Apply concrete R1, R3, and R4 cuts in server/lanes.py, server/platform.py, server/_loops.py, server/_routing.py, and server/_webtransport.py."
worksheet_format: compact
status: stable
state: completed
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
  - "src/py/vertebra/server/_webtransport.py"
files:
  - src/py/vertebra/server/lanes.py
  - src/py/vertebra/server/platform.py
  - src/py/vertebra/server/_loops.py
  - src/py/vertebra/server/_routing.py
  - src/py/vertebra/server/_webtransport.py
tests:
  - src/py/tests/unit/server
  - src/py/tests/unit/telemetry/test_telemetry_and_platform.py
estimated_loc: 180
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T06:22:00Z"
last_verified_commit: a8da415c
last_reviewed_commit: null
verification_evidence: "pytest 247 passed, ruff/mypy/pyright exit 0, zero _native_handler_id hits"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T06:22:00Z"
commit: a8da415c
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md
    title: "Scout risks section listing unaudited areas"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "R1, R2, R3, and R4"
tags:
  - server
  - audit
  - cleanup
---

# Cut R1, R3, and R4 sites in server lanes, platform, loops, routing, and webtransport

## Objective & Scope Boundary

Apply the audited R1, R3, and R4 cuts across the five server modules that carry real defects (`lanes.py`, `platform.py`, `_loops.py`, `_routing.py`, and `_webtransport.py`) [^scout] [^root-spec]. The remaining audited server modules (`_mounts.py`, `_asgi/_queues.py`, `_asgi/_ws_bridge.py`, `_realtime.py`, `_wsgi/_frameworks.py`) are clean and stay untouched. Class: `equivalent` or `behavior_change`, internal.

`LaneConfig`, `LaneMetrics`, `EventLoopPool`, `CgroupQuota`, `SHMAllocationPolicy`, `LameDuckController`, and the `ZPages*` classes are documented; their public signatures stay unchanged.

## Bounded Read Manifest

- `src/py/vertebra/server/lanes.py` (lines 145–160, 625–640, 695–750).
- `src/py/vertebra/server/platform.py` (lines 260–380, 555–645, 730–790).
- `src/py/vertebra/server/_loops.py` (lines 435–545, 990–1005).
- `src/py/vertebra/server/_routing.py` (lines 1–25, 95–110).
- `src/py/vertebra/server/_webtransport.py` (lines 1–125, after `t04` deleted `create_webtransport_dispatcher`).
- Their tests: `test_platform_metrics.py`, `test_runtime_tuning.py`, `test_routing.py`, `test_webtransport.py`, `test_telemetry_and_platform.py`.

## Contracts & Edge Cases

Apply every concrete cut below:

| File | Site | Pattern | Cut |
| --- | --- | --- | --- |
| `server/lanes.py` | `:150` | R1 (`getattr` on `QueueService.config`) | Read `queue_service.config.on_drain` directly |
| `server/lanes.py` | `:633` | R1 (`getattr` on `QueueService.config`) | Read `self._queue_service.config.consumer_name` directly |
| `server/lanes.py` | `:701-702` | R1 (defensive check on `TraceContext`) | Call `TraceContext.reset_current(token)` directly |
| `server/lanes.py` | `:743` | R1 (redundant drain hook probe) | Replace with `self._on_drain is not None and self._on_drain != backend_hook` |
| `server/platform.py` | `:266-268,290,298,315,576,612,634` | R1 (`Any` on Vertebra types) | Type `EventLoopPool`, `LameDuckController`, `EventLoopRecorder`, `LoopTaskSnapshot`, and `WorkerRunner` under `TYPE_CHECKING` |
| `server/platform.py` | `:364,374` | R1 (`getattr` on `LameDuckController`) | Read `ld.in_flight` directly |
| `server/platform.py` | `:561-564` | R1 (`getattr` on `EventLoopPool`) | Read `pool._stopped`, `pool._inline_single`, and `pool.loops` directly |
| `server/platform.py` | `:738-785` | R1 (`getattr` on Vertebra structs) | Use direct attribute access on `WorkerRunner`, `LaneMetrics`, and `LaneConfig` |
| `server/_loops.py` | `:440-473,503-539` | R3 (duplicate future-task binding) | Extract shared `_bind_future_task` helper |
| `server/_loops.py` | `:996` | R1 (`getattr` on code object in Python 3.12+) | Read `frame.f_code.co_qualname` directly |
| `server/_routing.py` | `:15-20,101-102` | R4 (dead private helper) | Delete dead `_native_handler_id` |
| `server/_webtransport.py` | `:12-77,116-119` | R1/R4 (65-line Protocol + `vars(_native)` + `cast` ladder) | Delete the Protocol/`vars(_native)`/`cast` ladder and import native symbols directly from `vertebra._vertebra` |

Keep:

- Platform probes of `/proc`, cgroup files, and OS-dependent `os` APIs in `server/platform.py`.
- Optional loop backend detection (`uvloop`, `winloop`, `rloop`) in `server/_loops.py`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Server suite | `src/py/tests/unit/server` | Passes with direct attribute access, `_bind_future_task`, and native webtransport imports |
| Platform metrics | `test_telemetry_and_platform.py` | Passes with typed `WorkerRunner`, `LaneMetrics`, `LaneConfig`, `LameDuckController`, and `EventLoopPool` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/server src/py/tests/unit/telemetry/test_telemetry_and_platform.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/server
```

## Acceptance Criteria

- All 12 concrete sites in the table above are cut as specified.
- `git grep -n "_native_handler_id" src/py/vertebra/server/_routing.py` returns no hits.
- `server/_webtransport.py` imports directly from `vertebra._vertebra` without `vars(_native)`.
- The listed tests and Ruff pass.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md` — Scout risks section listing unaudited areas.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — R1, R2, R3, and R4.
