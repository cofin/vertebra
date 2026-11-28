---
type: Task
id: agent-runtime-and-protocols:ch05-a2a-bindings:t05
chapter_id: ch05-a2a-bindings
title: Outbound A2A defaults and explicit compatibility
description: Outbound A2A defaults and explicit compatibility with public-interface verification.
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: [agent-runtime-and-protocols:ch05-a2a-bindings:t02]
read_set: [src/py/vertebra/agent/a2a/service.py, src/py/vertebra/agent/bridges/mcp.py]
files: [src/py/vertebra/agent/bridges/a2a.py, src/py/vertebra/agent/mcp/service.py, src/py/vertebra/agent/bridges/mcp.py, src/ts/vertebra-client/src/agent/index.ts]
tests: [src/py/tests/unit/agent/test_a2a_bridge_wire.py, src/ts/vertebra-client/tests/agent.test.ts]
estimated_loc: 350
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
# Outbound A2A defaults and explicit compatibility

## Objective & Scope Boundary

Implement the task's A2A scope through one service and the published SDK contracts. [^official-a2a]

## Bounded Read Manifest

Read the chapter and paths in the frontmatter together with the versioned protocol specification. [^official-a2a]

## Contracts & Edge Cases

Read the public TS `A2aClient`, its tests, and Python `A2AMCPBridge`. Replace default slash methods with `SendMessage`, `SendStreamingMessage`, `GetTask`, `CancelTask`, and `SubscribeToTask`, include the `A2A-Version: 1.0` header and send official request fields. Support configured/discovered HTTP JSON-RPC endpoint and preserve trace propagation. Map existing TS public shorthand `role/content` into a `ROLE_*` value, generated or caller-supplied message ID and official parts. Parse `result.task`/ `result.message`, ensure streaming errors are surfaced, and respect explicit caller selection of legacy dialect. The Python bridge may call t01's typed in-process service; it should use the official adapter for remote agents. Validate buffered and streaming responses against a generated fixture with no shims in the peer.

## Test Matrix

Verify the positive contract, failure paths, and compatibility through the public tests in frontmatter and the conformance requirements above.

## Verification

```sh
PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m pytest -q -p no:cacheprovider src/py/tests/unit/agent/test_a2a_bridge_wire.py
.venv/bin/ruff check src/py/vertebra/agent/bridges/mcp.py src/py/tests/unit/agent/test_a2a_bridge_wire.py
bun --cwd src/ts/vertebra-client run test -- tests/agent.test.ts
```

## Acceptance Criteria

The documented operation passes the public interface verification and preserves existing explicit compatibility entry points.

[^official-a2a]: [A2A 1.0.1 specification](https://a2a-protocol.org/v1.0.1/specification/).
