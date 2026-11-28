---
type: Spec
flow_id: agent-runtime-and-protocols
title: Vertebra Agent Runtime and Protocols
description: Vertebra Agent Runtime and Protocols for Vertebra.
status: stable
state: active
planning_quality: standard
plan_revision: 1
plan_commit: 627c6942
planning_status: complete
has_chapters: true
chapters: [ch01-unify-turns, ch02-gemini-and-telemetry, ch03-durable-workflows, ch04-provider-adapters, ch05-a2a-bindings, ch06-mcp-extensions, ch07-litestar-integration]
current_chapter: ch06-mcp-extensions
last_reviewed_chapter: ch05-a2a-bindings
last_reviewed_commit: b826815c
current_task: agent-runtime-and-protocols:ch06-mcp-extensions:t01
generated: {by: flow/0.34.1, at: "2026-11-28T20:53:30.535396+00:00"}
sources:
  - id: implementation
    resource: src/py/vertebra/agent/runtime.py
    title: Existing implementation
tags: [agent, workflow, protocols]
---
# Vertebra Agent Runtime and Protocols

<!-- truth: start -->
Deliver model-authored durable workflows, dynamic tools, native Gemini and Vertex AI, OpenAI, Anthropic, OpenRouter and Ollama, Azure and AWS integrations, GenAI observability, and current A2A and MCP interoperability.
<!-- truth: end -->

## 1. Specification, Context & Provenance

Use the existing Vertebra agent, workflow and protocol entry points at `627c6942`. [^implementation]

## 2. Requirements, Concrete Contracts & Architecture

Deliver model-authored durable workflows, dynamic tools, native Gemini and Vertex AI, OpenAI, Anthropic, OpenRouter and Ollama, Azure and AWS integrations, GenAI observability, and current A2A and MCP interoperability.

## 3. Documentation & OKF Knowledge Plan

[2/3 files documented]

Update the agent usage, reference and protocol knowledge documentation as each chapter's published behavior lands.

## 4. Requirement-to-Task Traceability Matrix

- ch01-unify-turns covers unify agent turn execution.
- ch02-gemini-and-telemetry covers build gemini and vertex ai reference adapter and observability.
- ch03-durable-workflows covers execute and revise model-authored plans.
- ch04-provider-adapters covers add native and compatible model providers.
- ch05-a2a-bindings covers implement a2a 1.0.1 across all bindings.
- ch06-mcp-extensions covers implement mcp 2026-07-28 and extensions.
- ch07-litestar-integration covers integrate and verify litestar protocol mounts.

## 5. Implementation Plan

- [x] [1c16948b] ch01-unify-turns — Unify agent turn execution (chapters/ch01-unify-turns/spec.md)
- [x] [fb76b2b6] ch02-gemini-and-telemetry — Build Gemini and Vertex AI reference adapter and observability (chapters/ch02-gemini-and-telemetry/spec.md)
- [x] [7ab011a7] ch03-durable-workflows — Execute and revise model-authored plans (chapters/ch03-durable-workflows/spec.md)
- [x] [4c730da7] ch04-provider-adapters — Add native and compatible model providers (chapters/ch04-provider-adapters/spec.md)
- [x] [b826815c] ch05-a2a-bindings — Implement A2A 1.0.1 across all bindings (chapters/ch05-a2a-bindings/spec.md)
- [~] ch06-mcp-extensions — Implement MCP 2026-07-28 and extensions (chapters/ch06-mcp-extensions/spec.md)
- [ ] ch07-litestar-integration — Integrate and verify Litestar protocol mounts (chapters/ch07-litestar-integration/spec.md)

### Chapter Recovery Checkpoint

Run the touched public-interface tests and Ruff against changed Python files within 60 seconds. Run official protocol conformance and opt-in live model checks at closeout.

## 6. Current State & Remaining Plan Snapshot

The shared turn runner, provider selection, transcripts, and owner-scoped stream replay are in place. Gemini Developer API and Vertex AI support the Hydrogen fast and Neon thinking defaults. Model-authored plans execute under an owner-scoped checkpoint and action policy. Additional providers share the runtime model contract and keep credentials, streamed content, and opaque replay scoped. A2A 1.0.1 serves native JSON-RPC, HTTP+JSON and gRPC over one owner-scoped service. The MCP protocol and extensions chapter is active.

[^implementation]: `src/py/vertebra/agent/runtime.py` — existing implementation.
