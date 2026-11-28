---
type: Spec
flow_id: agent-runtime-and-protocols
title: Implement A2A 1.0.1 across all bindings
description: Implement A2A 1.0.1 across all bindings for Vertebra.
status: stable
state: completed
planning_quality: standard
plan_revision: 2
plan_commit: f515491d
planning_status: complete
has_chapters: false
chapter_id: ch05-a2a-bindings
parent_flow: agent-runtime-and-protocols
depends_on_chapters: [ch04-provider-adapters]
current_task: null
last_reviewed_commit: b826815c
generated: {by: flow/0.34.1, at: "2026-11-28T20:53:30.535396+00:00"}
sources:
  - id: official-a2a
    resource: https://a2a-protocol.org/v1.0.1/specification/
    title: A2A 1.0.1 specification
  - id: implementation
    resource: src/py/vertebra/agent/a2a/service.py
    title: Existing implementation
tags: [agent, workflow, protocols]
---
# Implement A2A 1.0.1 across all bindings

<!-- truth: start -->
Use official ProtoJSON and Protobuf for JSON-RPC, HTTP+JSON and gRPC. Reuse one owner-scoped task service for version and extension negotiation, streaming, push, signed cards, idempotency, and atomic cancellation. A2A 1.0.1 uses protocol version `1.0` on the wire. Preserve the legacy dialect behind explicit compatibility and test all mounted bindings against upstream peers.
<!-- truth: end -->

## 1. Specification, Context & Provenance

Use the existing Vertebra agent, workflow and protocol entry points at `627c6942`. [^implementation]

## 2. Requirements, Concrete Contracts & Architecture

Use official ProtoJSON and Protobuf for JSON-RPC, HTTP+JSON and gRPC. Reuse one owner-scoped task service for version and extension negotiation, streaming, push, signed cards, idempotency, and atomic cancellation. A2A 1.0.1 uses protocol version `1.0` on the wire. Preserve the legacy dialect behind explicit compatibility and test all mounted bindings against upstream peers.

## 3. Documentation & OKF Knowledge Plan

[3/3 files documented]

Update the agent usage, reference and protocol knowledge documentation as each chapter's published behavior lands.

## 4. Requirement-to-Task Traceability Matrix

- agent-runtime-and-protocols:ch05-a2a-bindings:t01 implements owner-scoped A2A task lifecycle and atomic state.
- agent-runtime-and-protocols:ch05-a2a-bindings:t02 implements official A2A protobuf adapter and card signatures.
- agent-runtime-and-protocols:ch05-a2a-bindings:t03 implements native A2A JSON-RPC and HTTP+JSON route mounts.
- agent-runtime-and-protocols:ch05-a2a-bindings:t04 implements a2A gRPC binding with real peer verification.
- agent-runtime-and-protocols:ch05-a2a-bindings:t05 implements outbound A2A defaults and explicit compatibility.
- agent-runtime-and-protocols:ch05-a2a-bindings:t06 implements document and verify the three A2A interfaces.

## 5. Implementation Plan

- [x] [b826815c] agent-runtime-and-protocols:ch05-a2a-bindings:t01 — Owner-scoped A2A task lifecycle and atomic state (tasks/t01-a2a-bindings.md)
- [x] [b826815c] agent-runtime-and-protocols:ch05-a2a-bindings:t02 — Official A2A protobuf adapter and card signatures (tasks/t02-a2a-sdk.md)
- [x] [b826815c] agent-runtime-and-protocols:ch05-a2a-bindings:t03 — Native A2A JSON-RPC and HTTP+JSON route mounts (tasks/t03-a2a-http.md)
- [x] [b826815c] agent-runtime-and-protocols:ch05-a2a-bindings:t04 — A2A gRPC binding with real peer verification (tasks/t04-a2a-grpc.md)
- [x] [b826815c] agent-runtime-and-protocols:ch05-a2a-bindings:t05 — Outbound A2A defaults and explicit compatibility (tasks/t05-a2a-bridges.md)
- [x] [b826815c] agent-runtime-and-protocols:ch05-a2a-bindings:t06 — Document and verify the three A2A interfaces (tasks/t06-a2a-closeout.md)

### Chapter Recovery Checkpoint

Run the touched public-interface tests and Ruff against changed Python files within 60 seconds. Run official protocol conformance and opt-in live model checks at closeout.

## 6. Current State & Remaining Plan Snapshot

The native HTTP and official gRPC bindings share the owner-scoped task service. Upstream TCK 5e6f37c passed 198 tests with 31 skipped across three native bindings and fresh fixtures for reused state. Signed-card and tenant propagation tests passed separately. Deployment TLS is outside the loopback fixture.

[^implementation]: `src/py/vertebra/agent/a2a/service.py` — existing implementation.

[^official-a2a]: [A2A 1.0.1 specification](https://a2a-protocol.org/v1.0.1/specification/).
