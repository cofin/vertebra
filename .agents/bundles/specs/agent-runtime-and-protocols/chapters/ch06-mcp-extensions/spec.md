---
type: Spec
flow_id: agent-runtime-and-protocols
title: Implement MCP 2026-07-28 and extensions
description: Implement MCP 2026-07-28 and extensions for Vertebra.
status: stable
state: completed
planning_quality: standard
plan_revision: 2
plan_commit: f0075cc4
planning_status: complete
has_chapters: false
chapter_id: ch06-mcp-extensions
parent_flow: agent-runtime-and-protocols
depends_on_chapters: [ch05-a2a-bindings]
current_task: null
generated: {by: flow/0.34.1, at: "2026-11-28T20:53:30.535396+00:00"}
sources:
  - id: published-mcp
    resource: https://modelcontextprotocol.io/specification/2026-07-28
    title: MCP 2026-07-28 specification
  - id: implementation
    resource: src/py/vertebra/agent/mcp/service.py
    title: Existing implementation
tags: [agent, workflow, protocols]
last_reviewed_commit: 4a66a64f
---
# Implement MCP 2026-07-28 and extensions

<!-- truth: start -->
Implement modern envelopes, required routing headers, stateless negotiation, MRTR and the explicit legacy session path across server and Python and TypeScript clients. Implement Apps, both stable auth extensions, pinned Tasks, Skills, Server Cards and Events, and gated experimental Interceptors, Variants, Tool Annotations, File Uploads and Filesystems. Verify each advertised feature against official fixtures.
<!-- truth: end -->

## 1. Specification, Context & Provenance

Use the existing Vertebra agent, workflow and protocol entry points at `627c6942`. [^implementation]

## 2. Requirements, Concrete Contracts & Architecture

Implement modern envelopes, required routing headers, stateless negotiation, MRTR and the explicit legacy session path across server and Python and TypeScript clients. Implement Apps, both stable auth extensions, pinned Tasks, Skills, Server Cards and Events, and gated experimental Interceptors, Variants, Tool Annotations, File Uploads and Filesystems. Verify each advertised feature against official fixtures.

## Pinned sources for fixtures

Use [2026-07-28 spec](https://modelcontextprotocol.io/specification/2026-07-28), [published Streamable HTTP binding](https://modelcontextprotocol.io/specification/2026-07-28/basic/transports/streamable-http), [versioning](https://modelcontextprotocol.io/specification/2026-07-28/basic/versioning), [discovery](https://modelcontextprotocol.io/specification/2026-07-28/server/discover), [MRTR](https://modelcontextprotocol.io/specification/2026-07-28/basic/patterns/mrtr), and [extension lifecycle](https://modelcontextprotocol.io/extensions/overview). Read fixtures by immutable revision. Stable in this table describes ext-auth/Apps; the dated Tasks schema is immutable, while the extension is listed as Beta. Skills, Cards, and Events are listed as Beta.

| Extension or suite | Source and immutable revision |
| --- | --- |
| OAuth Client Credentials and Enterprise-Managed Authorization | [ext-auth 15ca394e](https://github.com/modelcontextprotocol/ext-auth/tree/15ca394e00a66434520b9ade26294999295a43ae) |
| Apps | [ext-apps 87bcdc8c](https://github.com/modelcontextprotocol/ext-apps/tree/87bcdc8cb626d214917f7485595169d1540db61d) |
| Tasks | [2026-07-28 JSON Schema](https://github.com/modelcontextprotocol/ext-tasks/blob/cc9aaac1047a9440b07486e38f37060bbebeef4c/schema/2026-07-28/schema.json) |
| Skills | [beta specification ba23984a](https://github.com/modelcontextprotocol/ext-skills/blob/ba23984ab9859c88663d1ce1d93fa81942cae5a2/specification/beta/skills.mdx) |
| Server Cards | [ext-server-card 28db12c9](https://github.com/modelcontextprotocol/ext-server-card/tree/28db12c9b4a379489d46e49bf1bd4a991f05c9b7) |
| Events | [ext-events c77b8439](https://github.com/modelcontextprotocol/ext-events/tree/c77b84395eff0ae32f53b0516c2214fe276ed050) |
| Interceptors | [experimental-ext-interceptors b488d14e](https://github.com/modelcontextprotocol/experimental-ext-interceptors/tree/b488d14e34564dbe4e325632bd73d5f29b25af78) |
| Variants | [experimental-ext-variants cfc05d6f](https://github.com/modelcontextprotocol/experimental-ext-variants/tree/cfc05d6f5eb8829f9896d44a6d47360bd15c3b5c) |
| Tool Annotations | [experimental-ext-tool-annotations fecace78](https://github.com/modelcontextprotocol/experimental-ext-tool-annotations/tree/fecace78a9552f70ba735d750fc3c4b190e20429/specification/draft) |
| File Uploads | [experimental-ext-file-uploads 8a859b8f](https://github.com/modelcontextprotocol/experimental-ext-file-uploads/blob/8a859b8f268926fe4beb84d78565e7cc6f9fa617/specification/draft/file-uploads.md) |
| Filesystems | [experimental-ext-filesystems 80238acb](https://github.com/modelcontextprotocol/experimental-ext-filesystems/blob/80238acb936513e74cb82359585215fe6299dd59/docs/proposals/resource-operations.md) |
| Official conformance | [suite 96a6f947](https://github.com/modelcontextprotocol/conformance/tree/96a6f9478b7f2e125cf0360a213383cf57533893), package `@modelcontextprotocol/conformance@0.2.0-alpha.12` |

## 3. Documentation & OKF Knowledge Plan

[3/3 files documented]

The agent protocol guide, dedicated MCP reference and MCP harness knowledge describe the dated contract, legacy mode and extension admission.

## 4. Requirement-to-Task Traceability Matrix

- agent-runtime-and-protocols:ch06-mcp-extensions:t01 implements Native MCP core and HTTP wire negotiation.
- agent-runtime-and-protocols:ch06-mcp-extensions:t02 implements Authenticated MCP multi-round-trip requests.
- agent-runtime-and-protocols:ch06-mcp-extensions:t03 implements Extension registry and Apps capability.
- agent-runtime-and-protocols:ch06-mcp-extensions:t04 implements MCP Tasks binding and lifecycle projection.
- agent-runtime-and-protocols:ch06-mcp-extensions:t05 implements MCP Skills beta wire projection.
- agent-runtime-and-protocols:ch06-mcp-extensions:t06 implements MCP Events and opt-in draft extensions.
- agent-runtime-and-protocols:ch06-mcp-extensions:t07 implements Native MCP endpoints, authorization and Server Cards.
- agent-runtime-and-protocols:ch06-mcp-extensions:t08 implements Python and TypeScript MCP client negotiation.
- agent-runtime-and-protocols:ch06-mcp-extensions:t09 implements Verify MCP protocol and extension interoperability.

## 5. Implementation Plan

- [x] [2a84cae9] agent-runtime-and-protocols:ch06-mcp-extensions:t01 — Native MCP core and HTTP wire negotiation (tasks/t01-mcp-extensions.md)
- [x] [2a84cae9] agent-runtime-and-protocols:ch06-mcp-extensions:t02 — Authenticated MCP multi-round-trip requests (tasks/t02-mcp-mrtr.md)
- [x] [2a84cae9] agent-runtime-and-protocols:ch06-mcp-extensions:t03 — Extension registry and Apps capability (tasks/t03-mcp-registry-apps.md)
- [x] [158c3520] agent-runtime-and-protocols:ch06-mcp-extensions:t04 — MCP Tasks binding and lifecycle projection (tasks/t04-mcp-tasks.md)
- [x] [2a84cae9] agent-runtime-and-protocols:ch06-mcp-extensions:t05 — MCP Skills beta wire projection (tasks/t05-mcp-skills.md)
- [x] [ec33483d] agent-runtime-and-protocols:ch06-mcp-extensions:t06 — MCP Events and opt-in draft extensions (tasks/t06-mcp-events-experimental.md)
- [x] [7be51554] agent-runtime-and-protocols:ch06-mcp-extensions:t07 — Native MCP endpoints, authorization and Server Cards (tasks/t07-mcp-native-auth-cards.md)
- [x] [238ee6e3] agent-runtime-and-protocols:ch06-mcp-extensions:t08 — Python and TypeScript MCP client negotiation (tasks/t08-mcp-clients.md)
- [x] [c4206e2e] agent-runtime-and-protocols:ch06-mcp-extensions:t09 — Verify MCP protocol and extension interoperability (tasks/t09-mcp-conformance.md)

- [x] [44207739] agent-runtime-and-protocols:ch06-mcp-extensions:t10 — Migrate MCP compatibility fixtures (tasks/t10-protocol-fixtures.md)

### Chapter Recovery Checkpoint

Run the touched public-interface tests and Ruff against changed Python files within 60 seconds. Run official protocol conformance and opt-in live model checks at closeout.

## 6. Current State & Remaining Plan Snapshot

The implementation and verification checklist tracks the remaining deliverables.

[^implementation]: `src/py/vertebra/agent/mcp/service.py` — existing implementation.

[^published-mcp]: [MCP 2026-07-28](https://modelcontextprotocol.io/specification/2026-07-28).
