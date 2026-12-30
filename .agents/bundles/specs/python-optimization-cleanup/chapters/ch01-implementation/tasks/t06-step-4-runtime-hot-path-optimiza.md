---
type: Task
id: python-optimization-cleanup:ch01:t06
chapter_id: ch01-implementation
title: "Step 4: Runtime Hot-Path Optimizations (Target: >= 20% Python-Bound Speedup)"
description: "`di/_context.py:1346`: replace per-invocation `ThreadPoolExecutor(max_workers=1)` with a bounded pool of reusable single-thread affinity workers (checked out per generator lifetime and returned on exit) to remove OS thread creation overhead while preserving same-thread affinity for `sqlite3` and thread-local sessions."
status: draft
worksheet_format: compact
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - di/registry.py
  - di/_context.py
  - msgspec.convert
  - http.response.start
  - server/dispatch/batch.py
  - server/channels.py
  - extensions/grpc/registry.py
  - gzip.compress
  - web/sync_bridge.py
  - tools/benchmarks/micro.py
  - framework/realtime/live.py
  - inertia/__init__.py
  - RESPStreamQueueBackend.heartbeat
  - sqlspec/native.py
  - db/driver/_common.py
  - db/adapters/oracle/driver.py
  - db/cdc.py
  - extensions/broker/transport.py
  - inspect.iscoroutinefunction
  - Vector.adapt
  - build/codegen/typescript.py
files:
  - di/registry.py
  - di/_context.py
  - msgspec.convert
  - http.response.start
  - server/dispatch/batch.py
  - server/channels.py
  - extensions/grpc/registry.py
  - gzip.compress
  - web/sync_bridge.py
  - tools/benchmarks/micro.py
  - framework/realtime/live.py
  - inertia/__init__.py
  - RESPStreamQueueBackend.heartbeat
  - sqlspec/native.py
  - db/driver/_common.py
  - db/adapters/oracle/driver.py
  - db/cdc.py
  - extensions/broker/transport.py
  - inspect.iscoroutinefunction
  - Vector.adapt
  - build/codegen/typescript.py
tests: []
estimated_loc: 80
plan_revision: 1
plan_commit: b6e4ee5
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
generated:
  by: agent:bb-planner
  at: 2026-12-30T02:28:31Z
created_at: 2026-12-30T02:28:31Z
commit: 4adb13c80
tags: [feature]
sources:
  - id: plan-artifact
    resource: artifact://implementation_plan.md
    title: "Source implementation plan"
completed_at: 2026-12-30T04:04:30Z
---

# Step 4: Runtime Hot-Path Optimizations (Target: >= 20% Python-Bound Speedup)

## Objective & Scope Boundary
`di/_context.py:1346`: replace per-invocation `ThreadPoolExecutor(max_workers=1)` with a bounded pool of reusable single-thread affinity workers (checked out per generator lifetime and returned on exit) to remove OS thread creation overhead while preserving same-thread affinity for `sqlite3` and thread-local sessions.[^plan-artifact]

## Bounded Read Manifest
- `di/registry.py`
- `di/_context.py`
- `msgspec.convert`
- `http.response.start`
- `server/dispatch/batch.py`
- `server/channels.py`
- `extensions/grpc/registry.py`
- `gzip.compress`
- `web/sync_bridge.py`
- `tools/benchmarks/micro.py`
- `framework/realtime/live.py`
- `inertia/__init__.py`
- `RESPStreamQueueBackend.heartbeat`
- `sqlspec/native.py`
- `db/driver/_common.py`
- `db/adapters/oracle/driver.py`
- `db/cdc.py`
- `extensions/broker/transport.py`
- `inspect.iscoroutinefunction`
- `Vector.adapt`
- `build/codegen/typescript.py`

## Contracts & Edge Cases
- Preserve public contracts and handle empty or invalid inputs explicitly.

## Test Matrix
| Case | Input | Expected |
| --- | --- | --- |
| Baseline | Valid input | Expected output |

## Verification
- Fast check: `make lint`
- Chapter check: `make test`

## Acceptance Criteria
- [ ] Implementation and public-seam tests pass.
