---
type: Task
id: "ch07-agent:t13"
chapter_id: ch07-agent
title: "Audit and cut A2A leaf modules and SSE hub"
description: "Audit the A2A SDK, wire, models, signing, and gRPC route modules plus core/sse_hub.py for R1 to R5 patterns and apply the cuts."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on:
  - "ch07-agent:t01"
  - "ch07-agent:t05"
read_set:
  - "src/py/vertebra/agent/a2a/sdk.py"
  - "src/py/vertebra/agent/a2a/wire.py"
  - "src/py/vertebra/agent/a2a/models.py"
  - "src/py/vertebra/agent/a2a/signing.py"
  - "src/py/vertebra/agent/a2a/grpc_routes.py"
  - "src/py/vertebra/agent/core/sse_hub.py"
files:
  - "src/py/vertebra/agent/a2a/sdk.py"
  - "src/py/vertebra/agent/a2a/wire.py"
  - "src/py/vertebra/agent/a2a/models.py"
  - "src/py/vertebra/agent/a2a/signing.py"
  - "src/py/vertebra/agent/a2a/grpc_routes.py"
  - "src/py/vertebra/agent/core/sse_hub.py"
tests:
  - "src/py/tests/unit/agent/test_a2a_sdk.py"
  - "src/py/tests/unit/agent/test_a2a_wire.py"
  - "src/py/tests/unit/agent/test_a2a_bridge_wire.py"
  - "src/py/tests/unit/agent/test_a2a_grpc_binding.py"
  - "src/py/tests/unit/agent/test_a2a_protocol.py"
  - "src/py/tests/unit/agent/test_core_and_observability.py"
estimated_loc: 180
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

# Audit and cut A2A leaf modules and SSE hub

## Objective & Scope Boundary

The scout gave these modules grep-level coverage only (scout section 6)[^scout-agent]. Audit them against R1 to R5 and apply `equivalent` cuts[^root-spec].

## Bounded Read Manifest

- Every file in `files`, read in full
- `.agents/bundles/knowledge/decisions/adr-007-agent-streams-on-the-ingress-sse-hub.md` before touching `core/sse_hub.py`

## Contracts & Edge Cases

- Look for: re-checks on values our code produced, `Any` on our own types, `except Exception` around our own code, zero-reference private helpers, and private helpers with one caller.
- Keep: `isinstance` in `a2a/wire.py` and `a2a/models.py` on decoded wire data; signature and key checks in `a2a/signing.py`; gRPC host-object handling in `a2a/grpc_routes.py`; ring and hub invariants in `core/sse_hub.py` that ADR-007 names.
- `grpc_routes.resolve_caller` stays (public `__all__` name).
- Any cut that changes a public name, argument, return value, or error stops here and goes to `/flow:revise`.
- Record each file's outcome in `verification_evidence`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Wire round trip | A2A 0.3 and 1.0 payloads | Same encoding. |
| Signed card | Valid and tampered signatures | Accept and reject as before. |
| Hub stream | Native hub follow and resume | Same frames. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_a2a_sdk.py src/py/tests/unit/agent/test_a2a_wire.py src/py/tests/unit/agent/test_a2a_bridge_wire.py src/py/tests/unit/agent/test_a2a_grpc_binding.py src/py/tests/unit/agent/test_a2a_protocol.py src/py/tests/unit/agent/test_core_and_observability.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/agent/a2a/sdk.py src/py/vertebra/agent/a2a/wire.py src/py/vertebra/agent/a2a/models.py src/py/vertebra/agent/a2a/signing.py src/py/vertebra/agent/a2a/grpc_routes.py src/py/vertebra/agent/core/sse_hub.py
uv run --no-sync mypy src/py/vertebra/agent/a2a/sdk.py src/py/vertebra/agent/a2a/wire.py src/py/vertebra/agent/a2a/models.py src/py/vertebra/agent/a2a/signing.py src/py/vertebra/agent/a2a/grpc_routes.py src/py/vertebra/agent/core/sse_hub.py
```

## Acceptance Criteria

- Each file has a recorded audit outcome.
- The listed tests pass; only tests of removed guards change.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification contract, and Owner Approval Register.
[^scout-agent]: `.agents/bundles/specs/release-debt-cleanup/research/scout-agent.md` — Scout audit: Agent and Embeddings.
