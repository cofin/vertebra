---
type: Task
id: native-hot-paths:ch12:t08
chapter_id: ch12-a2a-native-grpc
title: Document the ingress binding
description: Update user docs and OKF knowledge chapters for native gRPC routes with trailers, GrpcResponseStream, the close notice, and the A2A ingress binding.
status: draft
state: pending
priority: medium
verification_strategy: docs-build-and-okf-validation
worksheet_format: compact
depends_on: ["native-hot-paths:ch12:t06"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch12-a2a-native-grpc/spec.md
  - docs/usage/a2a-and-workflows.md
  - docs/usage/extensions.md
  - .agents/bundles/knowledge/domains/extensions/grpc.md
  - .agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md
  - .agents/bundles/knowledge/architecture/http/protocol-and-offload-modules.md
files:
  - docs/usage/a2a-and-workflows.md
  - docs/usage/extensions.md
  - .agents/bundles/knowledge/domains/extensions/grpc.md
  - .agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md
  - .agents/bundles/knowledge/architecture/http/protocol-and-offload-modules.md
tests:
  - src/py/tests/unit/docs/test_examples.py
estimated_loc: 140
plan_revision: 1
plan_commit: null
commit: null
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch12-a2a-native-grpc/spec.md
    title: Chapter spec sections 2 and 3
tags: [docs, okf, a2a, grpc]
---
# Document the ingress binding

## Objective & Scope Boundary

Readers learn that A2A gRPC can run on the Vertebra listener and when to keep their own gRPC server. Knowledge chapters state the current boundary. Other chapters edit the same five files; this task adds or rewrites only the gRPC passages and runs after them. Contracts are fixed in the chapter spec. [^chapter-spec]

## Bounded Read Manifest

- `docs/usage/a2a-and-workflows.md` — the paragraph that tells readers to set `grpc_target` and call `register_a2a_grpc`.
- The three knowledge chapters — truth blocks, symbol tables, `sources`, and `verified` lists.

## Contracts & Edge Cases

| File | Content |
| --- | --- |
| `docs/usage/a2a-and-workflows.md` | `grpc_ingress=True` example; HTTP/2 requirement (TLS or `VERTEBRA_H2C=1`); `grpc_require_auth`; the choice table from t06; `register_a2a_grpc` for hosts with their own `grpc.aio.Server`; no reflection or health service on either binding |
| `docs/usage/extensions.md` | `grpc_unary_route` and `grpc_stream_route` with one protobuf example; status mapping for `GrpcError`; deadline and client-close behavior |
| `knowledge/domains/extensions/grpc.md` | Codec lives in `vertebra_core::grpc`; `GrpcResponseStream` contract; native routes emit trailers; add `sources` entries with footnotes for `vertebra-core/src/grpc.rs`, `vertebra-py/src/grpc.rs`, and `extensions/grpc/routes.py`; append a `verified` entry |
| `knowledge/domains/agent/mcp-and-a2a-protocol-harness.md` | Two A2A gRPC bindings, shared `call_metadata`, status table reference |
| `knowledge/architecture/http/protocol-and-offload-modules.md` | Stream close sink and the per-worker closed-stream ring |

- Write present tense and current state only. No history notes, no standalone `---` rules, truth blocks at most 40 lines.
- Every `sources` id has one matching `[^id]:` footnote.
- Code examples use PEP 604 and 695 types and no inline `#` comments.
- Do not describe `grpc_ingress` as newer or preferred by age; describe each binding by where it listens.

## Test Matrix

| Check | Asserts |
| --- | --- |
| `src/py/tests/unit/docs/test_examples.py` | Doc examples still import and run |
| `make docs` | Site builds with the new sections |
| Flow validation | The three knowledge chapters pass OKF checks |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/docs/test_examples.py -q
uv run --no-sync python /Users/cody/.claude/plugins/cache/flow-marketplace/flow/0.35.0/tools/validate.py --bundle .agents/bundles --project-root .
```

Run `make docs` at `/flow:finish`; it exceeds the 60 second budget.

## Acceptance Criteria

- The `docs/usage/a2a-and-workflows.md` example mounts ingress gRPC with no `grpc.aio.Server`.
- Each knowledge chapter's truth block names the symbols added by this chapter and nothing that no longer exists.
- Root spec section 3 counts these files as documented.
- This task changes no hot path and has no timing measurement.

## Notes & Discoveries

Done. `docs/usage/a2a-and-workflows.md` gains a gRPC bindings section (`grpc_ingress` example with no `grpc.aio.Server`, HTTP/2 through TLS or `VERTEBRA_H2C=1`, `grpc_require_auth`, the choice table, Litestar rejection, no reflection or health service). `docs/usage/extensions.md` gains "Native gRPC routes" with a protobuf example and the trailer table. `knowledge/domains/extensions/grpc.md`, `knowledge/domains/agent/mcp-and-a2a-protocol-harness.md`, and `knowledge/architecture/http/protocol-and-offload-modules.md` describe the core codec, `GrpcResponseStream`, the route helpers, both A2A bindings, and the close sink and closed-stream ring, each with new `sources`, footnotes, and a `verified` entry.

Verification: Flow `validate.py` passes. `pytest src/py/tests/unit/docs/test_examples.py`: 1 failure, in `docs/reference/agent.md`, from ch07's in-progress `agent/mcp/client.py` (`_close_owned_clients` import); no failure names a file this task changed. Root spec section 3 counts are left to the coordinator, since this worker does not edit chapter or root specs.

[^chapter-spec]: [Chapter spec](../spec.md).
