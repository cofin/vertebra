---
type: Task
id: agent-runtime-and-protocols:ch05-a2a-bindings:t01
chapter_id: ch05-a2a-bindings
title: Implement A2A 1.0.1 across all bindings
description: Implement A2A 1.0.1 across all bindings with public-interface regression coverage.
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set: [src/py/vertebra/agent/a2a/service.py, src/py/tests/unit/agent/test_a2a_protocol.py]
files: [src/py/vertebra/agent/a2a/service.py]
tests: [src/py/tests/unit/agent/test_a2a_protocol.py]
estimated_loc: 230
plan_revision: 1
plan_commit: 627c6942
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: implementation
    resource: src/py/vertebra/agent/a2a/service.py
    title: Existing implementation
tags: [agent, tests]
---
# Implement A2A 1.0.1 across all bindings

## Objective & Scope Boundary

Use official ProtoJSON and Protobuf for JSON-RPC, HTTP+JSON and gRPC. Reuse one owner-scoped task service, enforce version and extension negotiation, and provide streaming, push, signed cards, idempotency and atomic cancellation. Preserve the legacy dialect behind explicit compatibility and test all mounted bindings against upstream peers.

## Bounded Read Manifest

Read the implementation and tests listed in frontmatter and the chapter specification. [^implementation]

## Contracts & Edge Cases

Preserve the existing public entry points and stored data compatibility. Use the typed interfaces described by the chapter and retain optional dependencies.

## Test Matrix

Exercise the chapter's positive and failure-path contracts through the listed public-interface tests. Verify buffered, streamed, cancellation, retry or resume behavior where the chapter exposes those modes.

## Verification

```sh
PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m pytest -q -p no:cacheprovider src/py/tests/unit/agent/test_a2a_protocol.py
.venv/bin/ruff check src/py/vertebra/agent/a2a/service.py src/py/tests/unit/agent/test_a2a_protocol.py
```

## Acceptance Criteria

Regression fixtures exercise the behavior described in the objective. The targeted gate passes and the chapter documents its supported behavior.

[^implementation]: `src/py/vertebra/agent/a2a/service.py` — existing implementation.
