---
type: Task
id: "ch07-agent:t14"
chapter_id: ch07-agent
title: "Audit and cut embeddings backends"
description: "Audit embeddings/_google.py, _local.py, and _remote.py for R1 to R5 patterns outside the Embedder constructor and sync twins, and apply the cuts."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/embeddings/_google.py"
  - "src/py/vertebra/embeddings/_local.py"
  - "src/py/vertebra/embeddings/_remote.py"
  - "src/py/vertebra/embeddings/_base.py::Embedder"
files:
  - "src/py/vertebra/embeddings/_google.py"
  - "src/py/vertebra/embeddings/_local.py"
  - "src/py/vertebra/embeddings/_remote.py"
tests:
  - "src/py/tests/unit/embeddings/test_google_embedders.py"
  - "src/py/tests/unit/embeddings/test_embedding_broker.py"
  - "src/py/tests/unit/embeddings/test_vector_views.py"
  - "src/py/tests/unit/embeddings/test_gcp_http_transport.py"
estimated_loc: 120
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
  - embeddings
  - audit
---

# Audit and cut embeddings backends

## Objective & Scope Boundary

The scout gave these embeddings backends grep-level coverage only (scout section 6)[^scout-agent]. Audit them against R1 to R5 and apply `equivalent` cuts[^root-spec]. The `Embedder.__new__` factory, the `_initialized` re-entry guards, and the `*_sync` methods belong to `t22` and stay untouched here.

## Bounded Read Manifest

- Every file in `files`, read in full
- `src/py/vertebra/embeddings/_base.py::Embedder` to identify the `t22` scope
- `.agents/bundles/knowledge/domains/agent/embeddings-and-vectors.md`

## Contracts & Edge Cases

- Look for: re-checks on values our code produced, `Any` on our own types, `except Exception` around our own code, zero-reference private helpers, and private helpers with one caller.
- Keep: `suppress` and `Exception` or `BaseException` pairs in `src/py/vertebra/embeddings/_broker.py`; HTTP and gRPC response decode checks; optional-import guards.
- Any cut that changes a public name, argument, return value, or error stops here and goes to `/flow:revise`.
- Record each file's outcome in `verification_evidence`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Vertex embed | Mocked transport | Same vectors. |
| Local embed | Static and Gemma doubles | Same vectors. |
| Remote embed | gRPC service double | Same response. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/embeddings/test_google_embedders.py src/py/tests/unit/embeddings/test_embedding_broker.py src/py/tests/unit/embeddings/test_vector_views.py src/py/tests/unit/embeddings/test_gcp_http_transport.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/embeddings/_google.py src/py/vertebra/embeddings/_local.py src/py/vertebra/embeddings/_remote.py
uv run --no-sync mypy src/py/vertebra/embeddings/_google.py src/py/vertebra/embeddings/_local.py src/py/vertebra/embeddings/_remote.py
```

## Acceptance Criteria

- Each file has a recorded audit outcome.
- `Embedder.__new__`, the `_initialized` guards, and `*_sync` methods are unchanged.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification contract, and Owner Approval Register.
[^scout-agent]: `.agents/bundles/specs/release-debt-cleanup/research/scout-agent.md` — Scout audit: Agent and Embeddings.
