---
type: Task
id: agent-runtime-and-protocols:ch05-a2a-bindings:t01
chapter_id: ch05-a2a-bindings
title: Owner-scoped A2A task lifecycle and atomic state
description: Owner-scoped A2A task lifecycle and atomic state with public-interface verification.
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set: [src/py/vertebra/agent/a2a/service.py]
files: [src/py/vertebra/agent/a2a/service.py, src/py/vertebra/agent/a2a/tasks.py, src/py/vertebra/agent/a2a/models.py, src/py/vertebra/agent/core/sse.py]
tests: [src/py/tests/unit/agent/test_a2a_protocol.py, src/py/tests/unit/agent/test_a2a_lifecycle.py]
estimated_loc: 790
plan_revision: 2
plan_commit: f515491d
claimed_by: null
claimed_at: null
commit: b826815c
last_verified_commit: b826815c
last_verified_at: "2026-11-28T23:58:12.066942+00:00"
verification_evidence: "Upstream TCK 5e6f37c passed 198 tests with 31 skipped across three native bindings and fresh fixtures for reused state. Signed-card and tenant propagation tests passed separately. Deployment TLS is outside the loopback fixture"
sources:
  - id: official-a2a
    resource: https://a2a-protocol.org/v1.0.1/specification/
    title: A2A 1.0.1 specification
tags: [agent, a2a, tests]
---
# Owner-scoped A2A task lifecycle and atomic state

## Objective & Scope Boundary

Implement the task's A2A scope through one service and the published SDK contracts. [^official-a2a]

## Bounded Read Manifest

Read the chapter and paths in the frontmatter together with the versioned protocol specification. [^official-a2a]

## Contracts & Edge Cases

Read `service.py` task stores, push dispatch, and lifecycle handlers. Consult `workflow_store.py` for CAS behavior, `cache/_sync.py` for `add`, and `core/sse.py` for per-subscriber release. Read the A2A 1.0.1 sections 3.1 through 3.5 and the existing A2A protocol tests.

- Add typed service entry points that accept `Message`, `AgentContext`, authorized tenant, and operation configuration. Return task or message values for send, task plus typed events for streaming, and domain values for the get/list/cancel/push methods. Keep existing `handle_payload` and `handle_*` as compatibility serializers. Both serializers call the same lifecycle operations.
- Scope task lookup and event subscriptions to an authenticated owner plus authorized tenant. Keep the owner inside storage. Derive it from verified `AgentContext` and use one explicit tenant mapping in all bindings. A missing, foreign, or mismatched task fails before any write or executor invocation. Create context IDs on task creation, reuse a valid task's context on continuation, and reject mismatched task/context identifiers. Persist history for existing and continued tasks with an empty default for older records. Enforce terminal-state and history rules and support paginated filtering over owner, context and status.
- Reserve idempotency by owner, tenant, context, and message ID before invoking the executor. Store a canonical digest of the request's semantic fields and its task ID together with the reservation. Replay the same snapshot on a duplicate and reject a duplicate ID with different input. A missing-context initial request uses an owner/tenant/message lookup so its generated context does not create a new reservation on retry. Retain a bounded TTL. Keep canceled and completed terminal versions immutable and publish the selected terminal snapshot once. Run artifacts and status publication only after the committed winner is known. Record executor failures as a terminal failed task.
- Memory state transitions use one explicit lock for read/validate/commit. For shared stores, assign an expected revision to each task/index record and use CAS in the same key. Redis/Valkey use compare-and-update with EVAL or a native equivalent. The SHM public API exposes atomic add and no compare-and-swap, and caps values at 856 bytes. Add a tested native atomic primitive or use a capable injected task store without a fallback to unsynchronized writes. The generic object-backed cache uses read-then-write today, so use StoreHandle.put with if_not_exists or if_match where supported. Store payload and revision in one conditional object update. `CacheA2ATaskStore.save` currently updates its item and owner index independently. Repair concurrent index insert/prune with CAS and prove lookup and listing across distinct instances. Keep deployed legacy task and index keys readable during migration. If the plan uses a backend primitive outside the manifest, refine the writable manifest and add a two-instance regression before editing it.
- Use individual subscriber release. `SseStreamBroker.disconnect(task_id)` closes all subscribers and currently couples one client disconnect to other streams. Start execution independently of the stream connection using a managed runner with explicit service shutdown. Emit a task snapshot as the first modern stream event and stop only on the applicable terminal or input-required transition. A disconnected or slow client can reconnect without restarting execution. Legacy resubscribe preserves existing cursor/replay behavior. Modern SubscribeToTask rejects terminal tasks with the protocol error and begins with the current task snapshot.
- Preserve the webhook resolver's address pinning and SSRF policy. Store multiple push configs per task under caller ownership (task ID plus config ID), include create/get/list/delete pagination, and expose a typed webhook payload hook that t02 can serialize with the same official `StreamResponse` as SSE. Preserve configured authentication, apply a bounded delivery timeout, and block stale tasks before registering a webhook. Send with a configuration-provided push config must validate it before work starts.
- Cover concurrent duplicate sends with one executor invocation, concurrent cancel and completion with one persisted/exported outcome, foreign or mismatched continuation with no state change, same IDs in separate tenants, independent stream subscriber cleanup, error-to-failed state, and isolated webhook CRUD. Use anyio Events and two store handles for cross-worker assertions. Assert legacy input, replay and signing tests continue to pass.

## Test Matrix

Verify the positive contract, failure paths, and compatibility through the public tests in frontmatter and the conformance requirements above.

## Verification

```sh
PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m pytest -q -p no:cacheprovider src/py/tests/unit/agent/test_a2a_protocol.py src/py/tests/unit/agent/test_a2a_lifecycle.py
.venv/bin/ruff check src/py/vertebra/agent/a2a/service.py src/py/vertebra/agent/a2a/tasks.py src/py/vertebra/agent/a2a/models.py src/py/vertebra/agent/core/sse.py src/py/tests/unit/agent/test_a2a_protocol.py src/py/tests/unit/agent/test_a2a_lifecycle.py
```

## Acceptance Criteria

The documented operation passes the public interface verification and preserves existing explicit compatibility entry points.

[^official-a2a]: [A2A 1.0.1 specification](https://a2a-protocol.org/v1.0.1/specification/).
