---
type: Task
id: "ch07-agent:t13"
chapter_id: ch07-agent
title: "Cut A2A SDK, signing, and gRPC route leaf debt"
description: "Extract _task_to_wire in a2a/sdk.py, use msgspec.structs.replace in a2a/signing.py, and remove dead pass-throughs and untyped stream close in a2a/grpc_routes.py."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch07-agent:t01"
  - "ch07-agent:t05"
read_set:
  - "src/py/vertebra/agent/a2a/sdk.py"
  - "src/py/vertebra/agent/a2a/signing.py"
  - "src/py/vertebra/agent/a2a/grpc_routes.py"
files:
  - "src/py/vertebra/agent/a2a/sdk.py"
  - "src/py/vertebra/agent/a2a/signing.py"
  - "src/py/vertebra/agent/a2a/grpc_routes.py"
tests:
  - "src/py/tests/unit/agent/test_a2a_sdk.py"
  - "src/py/tests/unit/agent/test_a2a_bridge_wire.py"
  - "src/py/tests/unit/agent/test_a2a_grpc_binding.py"
  - "src/py/tests/unit/agent/test_a2a_protocol.py"
estimated_loc: 90
plan_revision: 2
plan_commit: a75234db
state_revision: 2
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T00:25:00Z"
last_verified_commit: f112e766
last_reviewed_commit: null
verification_evidence: "ruff/mypy/pyright + 81 A2A leaf tests"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T00:25:00Z"
commit: 80c7872a
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements, classification contract, and Owner Approval Register"
  - id: scout-agent
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-agent.md
    title: "Scout audit: Agent and Embeddings"
tags:
  - agent
  - a2a
  - audit
---

# Cut A2A SDK, signing, and gRPC route leaf debt

## Objective & Scope Boundary

Apply concrete `equivalent` cuts to `agent/a2a/sdk.py`, `agent/a2a/signing.py`, and `agent/a2a/grpc_routes.py` (`a2a/wire.py`, `a2a/models.py`, and `core/sse_hub.py` audited clean)[^scout-agent][^root-spec].

## Bounded Read Manifest

- `src/py/vertebra/agent/a2a/sdk.py:222-249,773-775,803-805,829,839-841`
- `src/py/vertebra/agent/a2a/signing.py:69-80`
- `src/py/vertebra/agent/a2a/grpc_routes.py:62,230-232,246-256,267,269`

## Contracts & Edge Cases

- `src/py/vertebra/agent/a2a/sdk.py:222-249,773-775,803-805,829,839-841`: extract `_task_to_wire(task: models.Task) -> proto.Task`, removing the 3 `assert isinstance(wire_task, proto.Task)` checks and 1 `cast`.
- `src/py/vertebra/agent/a2a/signing.py:69-80`: replace manual field copying with `msgspec.structs.replace(card, signatures=(card_sig,))`. Keep signature and key verification checks unchanged.
- `src/py/vertebra/agent/a2a/grpc_routes.py:62,230-232,246-256,267,269`: delete dead `get_task` and `cancel_task` pass-throughs; type `_StreamInvoke` return as `AsyncGenerator[WireEvent]` and call `await events.aclose()` directly.
- `grpc_routes.resolve_caller` stays (public `__all__` name).

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| SDK wire conversion | A2A task round trips | Same `proto.Task` output without runtime `assert`/`cast`. |
| Signed card | Valid and tampered signatures | Accept and reject as before. |
| gRPC stream | Streaming call cancellation and normal close | `events.aclose()` runs cleanly; same frames. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_a2a_sdk.py src/py/tests/unit/agent/test_a2a_bridge_wire.py src/py/tests/unit/agent/test_a2a_grpc_binding.py src/py/tests/unit/agent/test_a2a_protocol.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/agent/a2a/sdk.py src/py/vertebra/agent/a2a/signing.py src/py/vertebra/agent/a2a/grpc_routes.py
uv run --no-sync mypy src/py/vertebra/agent/a2a/sdk.py src/py/vertebra/agent/a2a/signing.py src/py/vertebra/agent/a2a/grpc_routes.py
```

## Acceptance Criteria

- `a2a/sdk.py` converts tasks via `_task_to_wire` with zero `assert isinstance(wire_task, proto.Task)` hits.
- `a2a/signing.py` uses `msgspec.structs.replace`.
- `a2a/grpc_routes.py` drops the dead `get_task`/`cancel_task` pass-throughs and types `_StreamInvoke` as `AsyncGenerator[WireEvent]`.
- The listed tests pass unchanged.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification contract, and Owner Approval Register.
[^scout-agent]: `.agents/bundles/specs/release-debt-cleanup/research/scout-agent.md` — Scout audit: Agent and Embeddings.
