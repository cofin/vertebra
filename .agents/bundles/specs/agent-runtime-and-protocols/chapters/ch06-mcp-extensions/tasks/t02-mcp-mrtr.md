---
type: Task
id: agent-runtime-and-protocols:ch06-mcp-extensions:t02
chapter_id: ch06-mcp-extensions
title: Authenticated MCP multi-round-trip requests
description: Authenticated MCP multi-round-trip requests with native verification.
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set: [src/py/vertebra/agent/mcp/models.py, src/py/vertebra/agent/mcp/service.py]
files: [src/py/vertebra/agent/mcp/mrtr.py]
tests: [src/py/tests/unit/agent/test_mcp_mrtr.py]
estimated_loc: 550
plan_revision: 2
plan_commit: f0075cc4
claimed_by: null
claimed_at: null
commit: 2a84cae9
last_verified_commit: 2a84cae9
last_verified_at: "2026-11-29T00:16:02.460906+00:00"
verification_evidence: "144 scoped core, Skills, extension and MRTR tests passed; Ruff and mypy"
sources:
  - id: published-mcp
    resource: https://modelcontextprotocol.io/specification/2026-07-28
    title: MCP 2026-07-28 specification
tags: [agent, mcp, tests]
---
# Authenticated MCP multi-round-trip requests

## Objective & Scope Boundary

Implement the task's native MCP surface with explicit protocol and feature admission. [^published-mcp]

## Bounded Read Manifest

Read the chapter's pinned source table and the existing source and tests in the worksheet. [^published-mcp]

## Contracts & Edge Cases

Own new `mcp/mrtr.py` and `test_mcp_mrtr.py`. Supply typed `InputRequired` returned by a tool/prompt/resource registered via the existing callable seam, and a continuation validator called by t01 before side effects. Implement `resultType:"input_required"`, request-scoped named `inputRequests` for elicitation/sampling/roots, opaque `requestState` and retry `inputResponses` with schema and capability validation. When application state affects a write, bind signed state to caller, method, canonical semantic parameters, expiry, and grant; single-use and concurrent retries require server-side reservation/replay. Use existing confirmation/checkpoint ownership where semantics match. Keep normal noninteractive tools unaffected. Test multiple rounds, declined/missing/invalid response, unavailable capability, cross-user and changed arguments, expired and tampered state, bounded client retries through t08, and legacy fallback with no unsupported modern wire fields. Do not execute a follow-up method from an unsolicited server document.

## Test Matrix

Cover the task's real API, negotiated or disabled behavior, and negative cases specified above.

## Verification

```sh
.venv/bin/python -m pytest -q -p no:cacheprovider src/py/tests/unit/agent/test_mcp_mrtr.py
```

## Acceptance Criteria

The bounded public contract passes the chapter gate. Advertised capabilities match implemented and enabled operations.

[^published-mcp]: [MCP 2026-07-28 specification](https://modelcontextprotocol.io/specification/2026-07-28).
