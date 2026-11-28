---
type: Task
id: agent-runtime-and-protocols:ch05-a2a-bindings:t03
chapter_id: ch05-a2a-bindings
title: Native A2A JSON-RPC and HTTP+JSON route mounts
description: Native A2A JSON-RPC and HTTP+JSON route mounts with public-interface verification.
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: [agent-runtime-and-protocols:ch05-a2a-bindings:t02]
read_set: [src/py/vertebra/agent/a2a/service.py, src/py/vertebra/agent/a2a/routes.py]
files: [src/py/vertebra/framework/_router.py, src/py/vertebra/agent/a2a/routes.py, src/py/vertebra/agent/plugin.py, src/py/vertebra/agent/a2a/__init__.py]
tests: [src/py/tests/unit/agent/test_a2a_http_bindings.py]
estimated_loc: 520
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
# Native A2A JSON-RPC and HTTP+JSON route mounts

## Objective & Scope Boundary

Implement the task's A2A scope through one service and the published SDK contracts. [^official-a2a]

## Bounded Read Manifest

Read the chapter and paths in the frontmatter together with the versioned protocol specification. [^official-a2a]

## Contracts & Edge Cases

Use Vertebra's native request and response-streaming entries in `src/py/vertebra/agent/a2a/routes.py` and `src/py/vertebra/agent/plugin.py`. The SDK HTTP-server extra is outside the dependency set. Do not import `sse_starlette` or delegate native HTTP dispatch to a Starlette application.

Resolve JSON-RPC method and REST path to an official protobuf request class and call the shared typed handler. Parse and serialize ProtoJSON using protobuf, preserve the standard envelope and error domains, and use native `SseFrame` to serialize events with disconnect cleanup. Prime one event before returning SSE headers so validation failures keep their proper HTTP or JSON-RPC status. Map the standard HTTP+JSON send, stream, cancel, subscribe, list, get, push config CRUD and extended-card paths. Test task-action suffixes through mounted routing and use request-aware ASGI ingress only if native router path matching requires it.

- Derive trusted call context from the actual native request and configured identity source. Validate the major/minor protocol and requested extensions before dispatch. Explicit compatibility endpoints may accept the older Vertebra slash-method dialect. Honor configured mount and discovery paths, real advertised bindings, ETags, and applicable origin policy.
- Test JSON-RPC `SendMessage` and SSE JSON-RPC result wrappers, REST send/list/get and SSE wrapper streaming, version and extension failures, disabled push/stream/extended-card capabilities, legacy compatibility on/off, and discovery advertising only actually mounted interfaces. Use two principals plus a denied tenant at mounted endpoints. Assert a valid RPC: `{"jsonrpc":"2.0","id":"req","method":"SendMessage","params":{"message":{"role":"ROLE_USER","messageId":"m1","parts":[{"text":"hello"}]}}}` returns an official response accepted by the SDK. JSON-RPC uses `application/json`, HTTP+JSON uses `application/a2a+json`, and SSE uses `text/event-stream`.
- Run an official HTTP SDK client with the two card-advertised interfaces in the integration lane. Use in-process ASGI tests for scoped unit checks and a real native listening server for mount/stream smoke.

## Test Matrix

Verify the positive contract, failure paths, and compatibility through the public tests in frontmatter and the conformance requirements above.

## Verification

```sh
PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m pytest -q -p no:cacheprovider src/py/tests/unit/agent/test_a2a_http_bindings.py
.venv/bin/ruff check src/py/vertebra/agent/a2a/routes.py src/py/vertebra/agent/plugin.py src/py/vertebra/agent/a2a/__init__.py src/py/tests/unit/agent/test_a2a_http_bindings.py
```

## Acceptance Criteria

The documented operation passes the public interface verification and preserves existing explicit compatibility entry points.

[^official-a2a]: [A2A 1.0.1 specification](https://a2a-protocol.org/v1.0.1/specification/).
