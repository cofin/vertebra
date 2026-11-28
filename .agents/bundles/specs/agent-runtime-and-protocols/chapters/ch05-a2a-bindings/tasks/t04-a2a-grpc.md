---
type: Task
id: agent-runtime-and-protocols:ch05-a2a-bindings:t04
chapter_id: ch05-a2a-bindings
title: A2A gRPC binding with real peer verification
description: A2A gRPC binding with real peer verification with public-interface verification.
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: [agent-runtime-and-protocols:ch05-a2a-bindings:t02]
read_set: [src/py/vertebra/agent/a2a/service.py, src/py/vertebra/agent/a2a/grpc.py]
files: [src/py/vertebra/agent/a2a/sdk.py, pyproject.toml, src/py/vertebra/agent/a2a/grpc.py, src/py/tests/integration/agent/a2a_conformance_app.py]
tests: [src/py/tests/unit/agent/test_a2a_grpc_binding.py]
estimated_loc: 320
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
# A2A gRPC binding with real peer verification

## Objective & Scope Boundary

Implement the task's A2A scope through one service and the published SDK contracts. [^official-a2a]

## Bounded Read Manifest

Read the chapter and paths in the frontmatter together with the versioned protocol specification. [^official-a2a]

## Contracts & Edge Cases

Read `extensions/grpc/__init__.py`, `src/py/vertebra/framework/_app.py::mount`, and `server/_asgi/_runner.py` trailer handling. The generic `GrpcServiceRegistry` can frame generated protobuf types, but using it as a native HTTP path still requires a verified HTTP/2 ingress, method path preservation, ASGI trailer support and A2A google.rpc error detail mapping. A caller-owned `grpc.aio.Server` with the official handler avoids those extra integration dependencies and runs with the same service. The separate socket is explicitly configured and must be served at an advertised `hostname:port`. Keep the official listener outside plugin construction so it has one lifecycle per serving process.

```python
from a2a.server.request_handlers.grpc_handler import GrpcHandler, GrpcServerCallContextBuilder
from a2a.types.a2a_pb2_grpc import A2AServiceStub, add_A2AServiceServicer_to_server
from grpc import aio

server = aio.server()
add_A2AServiceServicer_to_server(GrpcHandler(handler, context_builder), server)
port = server.add_insecure_port("127.0.0.1:0")
await server.start()
```

- Export `register_a2a_grpc(server, handler, context_builder)` or a method on a registration that returns the official server registration for the supplied service instance. A real deployment supplies the secure bind and its own lifecycle. The official peer test uses an ephemeral loopback listener and checks real protobuf messages and gRPC statuses. Build trusted identity from configured auth and gRPC invocation metadata, pass tenant and extensions through the approved context, and validate after applying A2A version semantics. Read gRPC metadata only once and preserve verified identity separately from client-requested selectors.
- Serve an actual `A2AServiceStub` unary SendMessage and GetTask, streamed SendStreamingMessage and SubscribeToTask, and at least one invalid version and one foreign-owner lookup. Prove a task created over gRPC is retrieved over REST or JSON-RPC on the same instance. Guarantee channel/server stop on test exit. Add an opt-in fixture serving both actual listeners and doc its run command. The fixture's AgentCard omits gRPC until registration and listening are configured.

## Test Matrix

Verify the positive contract, failure paths, and compatibility through the public tests in frontmatter and the conformance requirements above.

## Verification

```sh
PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m pytest -q -p no:cacheprovider src/py/tests/unit/agent/test_a2a_grpc_binding.py
.venv/bin/ruff check src/py/vertebra/agent/a2a/grpc.py src/py/tests/integration/agent/a2a_conformance_app.py src/py/tests/unit/agent/test_a2a_grpc_binding.py
```

## Acceptance Criteria

The documented operation passes the public interface verification and preserves existing explicit compatibility entry points.

[^official-a2a]: [A2A 1.0.1 specification](https://a2a-protocol.org/v1.0.1/specification/).
