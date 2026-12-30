---
type: Task
id: python-optimization-cleanup:ch01:t04
chapter_id: ch01-implementation
title: "Step 2: Ecosystem Alignment (Zero-Break)"
description: "`extensions/litestar/mcp.py:296-308`: call `handler()` without `owner=` when `Controller.__init__` omits `owner` (falling back to `handler(owner=owner)` on Litestar 2.x), and walk `route_handlers` recursively when `Router.routes` is absent."
status: draft
worksheet_format: compact
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - 3.0.0b0
  - "0.37.1"
  - "0.19.0"
  - 1.13.0rc1
  - "0.79.0"
  - Router.routes
  - extensions/litestar/plugin.py
  - extensions/litestar/offload.py
  - FileSystemRegistry.default
  - cli/litestar.py
  - app.debug
  - litestar.cli
  - supervisor/_supervisor.py
  - os.kill
  - tools/benchmarks/targets.py
files:
  - 3.0.0b0
  - "0.37.1"
  - "0.19.0"
  - 1.13.0rc1
  - "0.79.0"
  - Router.routes
  - extensions/litestar/plugin.py
  - extensions/litestar/offload.py
  - FileSystemRegistry.default
  - cli/litestar.py
  - app.debug
  - litestar.cli
  - supervisor/_supervisor.py
  - os.kill
  - tools/benchmarks/targets.py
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
commit: 607261f21
tags: [feature]
sources:
  - id: plan-artifact
    resource: artifact://implementation_plan.md
    title: "Source implementation plan"
completed_at: 2026-12-30T02:51:46Z
---

# Step 2: Ecosystem Alignment (Zero-Break)

## Objective & Scope Boundary
`extensions/litestar/mcp.py:296-308`: call `handler()` without `owner=` when `Controller.__init__` omits `owner` (falling back to `handler(owner=owner)` on Litestar 2.x), and walk `route_handlers` recursively when `Router.routes` is absent.[^plan-artifact]

## Bounded Read Manifest
- `3.0.0b0`
- `0.37.1`
- `0.19.0`
- `1.13.0rc1`
- `0.79.0`
- `Router.routes`
- `extensions/litestar/plugin.py`
- `extensions/litestar/offload.py`
- `FileSystemRegistry.default`
- `cli/litestar.py`
- `app.debug`
- `litestar.cli`
- `supervisor/_supervisor.py`
- `os.kill`
- `tools/benchmarks/targets.py`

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
