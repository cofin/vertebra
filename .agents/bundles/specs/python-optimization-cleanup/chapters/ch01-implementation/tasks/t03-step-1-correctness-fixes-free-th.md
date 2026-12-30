---
type: Task
id: python-optimization-cleanup:ch01:t03
chapter_id: ch01-implementation
title: "Step 1: Correctness Fixes, Free-Threaded Safety, and Production `assert` Removal"
description: "`server/responses/coercion.py:1116`: pass `type_encoders` to `_materialize_background_response` inside `_dispatch_special_return`."
status: draft
worksheet_format: compact
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - KVSessionStore.touch
  - base64.b64decode
  - weakref.WeakKeyDictionary
  - sessionStorage.setItem
  - framework/queues/backends/memory.py
  - core.py
  - cache/backends.py
  - framework/realtime/live.py
  - framework/plugins.py
  - framework/telemetry.py
  - compiled.callback
  - extensions/web/offload.py
  - extensions/django/offload.py
  - extensions/sqlspec/events.py
  - provider/arrow.py
  - proxy/_common.py
  - proxy/streaming.py
  - driver/_helpers.py
  - driver/projection.py
  - ChangeFeedAsyncEventsBackend.dequeue
  - db/adapters/mssql/driver.py
  - db/adapters/postgres/driver.py
  - try...finally
  - db/adapters/oracle/driver.py
  - spanner/driver.py
  - db/driver/resp.py
  - db/registry.py
  - db/cloud/gcp.py
  - agent/acp/service.py
  - agent/mcp/server_card.py
  - agent/core/validation.py
  - agent/a2a/push.py
  - agent/gcp/_transport.py
  - agent/acp/stdio_bridge.py
  - agent/mcp/stdio.py
  - agent/runtime/core.py
  - core/validation.py
  - subprocess.run
  - agent/a2a/routes.py
  - agent/a2a/service/execution.py
  - agent/acp/client.py
  - agent/acp/proxy.py
  - agent/confirmation.py
  - agent/core/guards.py
  - agent/core/identity.py
  - agent/core/sse_hub.py
  - agent/live/gemini.py
  - agent/mcp/client/http.py
  - agent/mcp/transports/memory.py
  - agent/mcp/transports/stdio.py
  - agent/workflow/_runner.py
  - agent/workflow/nodes.py
  - agent/workflow/plan.py
  - build/codegen/_emitter.py
  - build/codegen/metadata.py
  - build/packaging/onefile.py
  - db/adapters/postgres/change_stream.py
  - db/adapters/redis/notify.py
  - db/cloud/aws.py
  - db/cloud/azure.py
  - extensions/fastapi/fastpath.py
  - extensions/grpc/registry.py
  - extensions/web/host_bind.py
  - framework/queues/runner.py
  - storage/_common.py
  - storage/arrow.py
  - storage/files.py
  - wasm/__init__.py
files:
  - KVSessionStore.touch
  - base64.b64decode
  - weakref.WeakKeyDictionary
  - sessionStorage.setItem
  - framework/queues/backends/memory.py
  - core.py
  - cache/backends.py
  - framework/realtime/live.py
  - framework/plugins.py
  - framework/telemetry.py
  - compiled.callback
  - extensions/web/offload.py
  - extensions/django/offload.py
  - extensions/sqlspec/events.py
  - provider/arrow.py
  - proxy/_common.py
  - proxy/streaming.py
  - driver/_helpers.py
  - driver/projection.py
  - ChangeFeedAsyncEventsBackend.dequeue
  - db/adapters/mssql/driver.py
  - db/adapters/postgres/driver.py
  - try...finally
  - db/adapters/oracle/driver.py
  - spanner/driver.py
  - db/driver/resp.py
  - db/registry.py
  - db/cloud/gcp.py
  - agent/acp/service.py
  - agent/mcp/server_card.py
  - agent/core/validation.py
  - agent/a2a/push.py
  - agent/gcp/_transport.py
  - agent/acp/stdio_bridge.py
  - agent/mcp/stdio.py
  - agent/runtime/core.py
  - core/validation.py
  - subprocess.run
  - agent/a2a/routes.py
  - agent/a2a/service/execution.py
  - agent/acp/client.py
  - agent/acp/proxy.py
  - agent/confirmation.py
  - agent/core/guards.py
  - agent/core/identity.py
  - agent/core/sse_hub.py
  - agent/live/gemini.py
  - agent/mcp/client/http.py
  - agent/mcp/transports/memory.py
  - agent/mcp/transports/stdio.py
  - agent/workflow/_runner.py
  - agent/workflow/nodes.py
  - agent/workflow/plan.py
  - build/codegen/_emitter.py
  - build/codegen/metadata.py
  - build/packaging/onefile.py
  - db/adapters/postgres/change_stream.py
  - db/adapters/redis/notify.py
  - db/cloud/aws.py
  - db/cloud/azure.py
  - extensions/fastapi/fastpath.py
  - extensions/grpc/registry.py
  - extensions/web/host_bind.py
  - framework/queues/runner.py
  - storage/_common.py
  - storage/arrow.py
  - storage/files.py
  - wasm/__init__.py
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

# Step 1: Correctness Fixes, Free-Threaded Safety, and Production `assert` Removal

## Objective & Scope Boundary
`server/responses/coercion.py:1116`: pass `type_encoders` to `_materialize_background_response` inside `_dispatch_special_return`.[^plan-artifact]

## Bounded Read Manifest
- `KVSessionStore.touch`
- `base64.b64decode`
- `weakref.WeakKeyDictionary`
- `sessionStorage.setItem`
- `framework/queues/backends/memory.py`
- `core.py`
- `cache/backends.py`
- `framework/realtime/live.py`
- `framework/plugins.py`
- `framework/telemetry.py`
- `compiled.callback`
- `extensions/web/offload.py`
- `extensions/django/offload.py`
- `extensions/sqlspec/events.py`
- `provider/arrow.py`
- `proxy/_common.py`
- `proxy/streaming.py`
- `driver/_helpers.py`
- `driver/projection.py`
- `ChangeFeedAsyncEventsBackend.dequeue`
- `db/adapters/mssql/driver.py`
- `db/adapters/postgres/driver.py`
- `try...finally`
- `db/adapters/oracle/driver.py`
- `spanner/driver.py`
- `db/driver/resp.py`
- `db/registry.py`
- `db/cloud/gcp.py`
- `agent/acp/service.py`
- `agent/mcp/server_card.py`
- `agent/core/validation.py`
- `agent/a2a/push.py`
- `agent/gcp/_transport.py`
- `agent/acp/stdio_bridge.py`
- `agent/mcp/stdio.py`
- `agent/runtime/core.py`
- `core/validation.py`
- `subprocess.run`
- `agent/a2a/routes.py`
- `agent/a2a/service/execution.py`
- `agent/acp/client.py`
- `agent/acp/proxy.py`
- `agent/confirmation.py`
- `agent/core/guards.py`
- `agent/core/identity.py`
- `agent/core/sse_hub.py`
- `agent/live/gemini.py`
- `agent/mcp/client/http.py`
- `agent/mcp/transports/memory.py`
- `agent/mcp/transports/stdio.py`
- `agent/workflow/_runner.py`
- `agent/workflow/nodes.py`
- `agent/workflow/plan.py`
- `build/codegen/_emitter.py`
- `build/codegen/metadata.py`
- `build/packaging/onefile.py`
- `db/adapters/postgres/change_stream.py`
- `db/adapters/redis/notify.py`
- `db/cloud/aws.py`
- `db/cloud/azure.py`
- `extensions/fastapi/fastpath.py`
- `extensions/grpc/registry.py`
- `extensions/web/host_bind.py`
- `framework/queues/runner.py`
- `storage/_common.py`
- `storage/arrow.py`
- `storage/files.py`
- `wasm/__init__.py`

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
