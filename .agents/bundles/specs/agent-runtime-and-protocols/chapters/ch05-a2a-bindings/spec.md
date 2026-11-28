---
type: Spec
flow_id: agent-runtime-and-protocols
title: Implement A2A 1.0.1 across all bindings
description: Implement A2A 1.0.1 across all bindings for Vertebra.
status: stable
state: planned
planning_quality: standard
plan_revision: 1
plan_commit: 627c6942
planning_status: complete
has_chapters: false
chapter_id: ch05-a2a-bindings
parent_flow: agent-runtime-and-protocols
depends_on_chapters: [ch04-provider-adapters]
current_task: agent-runtime-and-protocols:ch05-a2a-bindings:t01
generated: {by: flow/0.34.1, at: "2026-11-28T20:53:30.535396+00:00"}
sources:
  - id: implementation
    resource: src/py/vertebra/agent/a2a/service.py
    title: Existing implementation
tags: [agent, workflow, protocols]
---
# Implement A2A 1.0.1 across all bindings

<!-- truth: start -->
Use official ProtoJSON and Protobuf for JSON-RPC, HTTP+JSON and gRPC. Reuse one owner-scoped task service, enforce version and extension negotiation, and provide streaming, push, signed cards, idempotency and atomic cancellation. Preserve the legacy dialect behind explicit compatibility and test all mounted bindings against upstream peers.
<!-- truth: end -->

## 1. Specification, Context & Provenance

Use the existing Vertebra agent, workflow and protocol entry points at `627c6942`. [^implementation]

## 2. Requirements, Concrete Contracts & Architecture

Use official ProtoJSON and Protobuf for JSON-RPC, HTTP+JSON and gRPC. Reuse one owner-scoped task service, enforce version and extension negotiation, and provide streaming, push, signed cards, idempotency and atomic cancellation. Preserve the legacy dialect behind explicit compatibility and test all mounted bindings against upstream peers.

## 3. Documentation & OKF Knowledge Plan

[0/3 files documented]

Update the agent usage, reference and protocol knowledge documentation as each chapter's published behavior lands.

## 4. Requirement-to-Task Traceability Matrix

- agent-runtime-and-protocols:ch05-a2a-bindings:t01 implements this chapter's runtime contracts and regression tests.

## 5. Implementation Plan

- [ ] agent-runtime-and-protocols:ch05-a2a-bindings:t01 — Implement A2A 1.0.1 across all bindings (tasks/t01-a2a-bindings.md)

### Chapter Recovery Checkpoint

Run the touched public-interface tests and Ruff against changed Python files within 60 seconds. Run official protocol conformance and opt-in live model checks at closeout.

## 6. Current State & Remaining Plan Snapshot

The implementation and verification checklist tracks the remaining deliverables.

[^implementation]: `src/py/vertebra/agent/a2a/service.py` — existing implementation.
