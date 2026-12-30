---
type: Task
id: python-optimization-cleanup:ch01:t05
chapter_id: ch01-implementation
title: "Step 3: Cold-Start Import-Time Reduction (Target: >= 40% Cut on CLI and App Imports)"
description: "Move `cli/ai/__init__.py` command bodies into `cli/ai/commands.py` and switch `cli/ai/__init__.py` to `lazy_exports`; point `cli/{run,doctor,inspect_cmd}.py` at `cli/ai/_helpers.py`. Because Python executes `cli/ai/__init__.py` before loading submodules, this removes the 424 ms / 546-module hit from `vtb run`, `vtb doctor`, `vtb routes`, `vtb schema`, and `vtb shell`."
status: draft
worksheet_format: compact
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - cli/ai/__init__.py
  - cli/ai/commands.py
  - cli/ai/_helpers.py
  - supervisor.integration
  - cli/errors.py
  - framework.openapi
  - framework.asyncapi
  - agent.core.schema
  - cli/inspect_cmd.py
  - framework/security/surface.py
  - framework/cookies.py
  - framework/security/__init__.py
  - security.plugin.core
  - server/dispatch/handlers.py
  - server/routing/compiled.py
  - server/channels.py
  - server/protocols/asgi/__init__.py
  - framework/queues/backends/core.py
  - framework/email/__init__.py
  - extensions/litestar/store.py
  - cache/_sync.py
  - storage/config.py
  - config.py
  - db/registry.py
files:
  - cli/ai/__init__.py
  - cli/ai/commands.py
  - cli/ai/_helpers.py
  - supervisor.integration
  - cli/errors.py
  - framework.openapi
  - framework.asyncapi
  - agent.core.schema
  - cli/inspect_cmd.py
  - framework/security/surface.py
  - framework/cookies.py
  - framework/security/__init__.py
  - security.plugin.core
  - server/dispatch/handlers.py
  - server/routing/compiled.py
  - server/channels.py
  - server/protocols/asgi/__init__.py
  - framework/queues/backends/core.py
  - framework/email/__init__.py
  - extensions/litestar/store.py
  - cache/_sync.py
  - storage/config.py
  - config.py
  - db/registry.py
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

# Step 3: Cold-Start Import-Time Reduction (Target: >= 40% Cut on CLI and App Imports)

## Objective & Scope Boundary
Move `cli/ai/__init__.py` command bodies into `cli/ai/commands.py` and switch `cli/ai/__init__.py` to `lazy_exports`; point `cli/{run,doctor,inspect_cmd}.py` at `cli/ai/_helpers.py`. Because Python executes `cli/ai/__init__.py` before loading submodules, this removes the 424 ms / 546-module hit from `vtb run`, `vtb doctor`, `vtb routes`, `vtb schema`, and `vtb shell`.[^plan-artifact]

## Bounded Read Manifest
- `cli/ai/__init__.py`
- `cli/ai/commands.py`
- `cli/ai/_helpers.py`
- `supervisor.integration`
- `cli/errors.py`
- `framework.openapi`
- `framework.asyncapi`
- `agent.core.schema`
- `cli/inspect_cmd.py`
- `framework/security/surface.py`
- `framework/cookies.py`
- `framework/security/__init__.py`
- `security.plugin.core`
- `server/dispatch/handlers.py`
- `server/routing/compiled.py`
- `server/channels.py`
- `server/protocols/asgi/__init__.py`
- `framework/queues/backends/core.py`
- `framework/email/__init__.py`
- `extensions/litestar/store.py`
- `cache/_sync.py`
- `storage/config.py`
- `config.py`
- `db/registry.py`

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
