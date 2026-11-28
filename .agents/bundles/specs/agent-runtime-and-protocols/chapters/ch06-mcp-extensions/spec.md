---
type: Spec
flow_id: agent-runtime-and-protocols
title: Implement MCP 2026-07-28 and extensions
description: Implement MCP 2026-07-28 and extensions for Vertebra.
status: stable
state: planned
planning_quality: standard
plan_revision: 1
plan_commit: 627c6942
planning_status: complete
has_chapters: false
chapter_id: ch06-mcp-extensions
parent_flow: agent-runtime-and-protocols
depends_on_chapters: [ch05-a2a-bindings]
current_task: agent-runtime-and-protocols:ch06-mcp-extensions:t01
generated: {by: flow/0.34.1, at: "2026-11-28T20:53:30.535396+00:00"}
sources:
  - id: implementation
    resource: src/py/vertebra/agent/mcp/service.py
    title: Existing implementation
tags: [agent, workflow, protocols]
---
# Implement MCP 2026-07-28 and extensions

<!-- truth: start -->
Implement modern envelopes, required routing headers, stateless negotiation, MRTR and the explicit legacy session path across server and Python and TypeScript clients. Implement Apps, both stable auth extensions, pinned Tasks, Skills, Server Cards and Events, and gated experimental Interceptors, Variants, Tool Annotations, File Uploads and Filesystems. Verify each advertised feature against official fixtures.
<!-- truth: end -->

## 1. Specification, Context & Provenance

Use the existing Vertebra agent, workflow and protocol entry points at `627c6942`. [^implementation]

## 2. Requirements, Concrete Contracts & Architecture

Implement modern envelopes, required routing headers, stateless negotiation, MRTR and the explicit legacy session path across server and Python and TypeScript clients. Implement Apps, both stable auth extensions, pinned Tasks, Skills, Server Cards and Events, and gated experimental Interceptors, Variants, Tool Annotations, File Uploads and Filesystems. Verify each advertised feature against official fixtures.

## 3. Documentation & OKF Knowledge Plan

[0/3 files documented]

Update the agent usage, reference and protocol knowledge documentation as each chapter's published behavior lands.

## 4. Requirement-to-Task Traceability Matrix

- agent-runtime-and-protocols:ch06-mcp-extensions:t01 implements this chapter's runtime contracts and regression tests.

## 5. Implementation Plan

- [ ] agent-runtime-and-protocols:ch06-mcp-extensions:t01 — Implement MCP 2026-07-28 and extensions (tasks/t01-mcp-extensions.md)

### Chapter Recovery Checkpoint

Run the touched public-interface tests and Ruff against changed Python files within 60 seconds. Run official protocol conformance and opt-in live model checks at closeout.

## 6. Current State & Remaining Plan Snapshot

The implementation and verification checklist tracks the remaining deliverables.

[^implementation]: `src/py/vertebra/agent/mcp/service.py` — existing implementation.
