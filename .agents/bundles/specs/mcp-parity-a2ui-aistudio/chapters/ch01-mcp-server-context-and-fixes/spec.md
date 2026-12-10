---
type: Spec
flow_id: mcp-parity-a2ui-aistudio
parent_flow: mcp-parity-a2ui-aistudio
chapter_id: ch01-mcp-server-context-and-fixes
title: "MCPServer Facade, MCPContext, Middleware & Defect Fixes"
description: "Fix four verified MCP defects and ship standalone MCPServer facade, MCPContext back-channel helpers, decorator/model ergonomics, and bidirectional MCPMiddleware."
status: stable
state: pending
planning_status: complete
depends_on_chapters: []
replan_trigger: null
has_chapters: false
chapters: []
current_chapter: ch01-mcp-server-context-and-fixes
current_task: ch01-mcp-server-context-and-fixes:t01
planning_quality: standard
planning_degraded_reason: null
plan_revision: 1
plan_commit: d9d180cf
state_revision: 1
last_reviewed_commit: null
created_at: "2026-12-10T01:10:00Z"
tags:
  - mcp
  - dx
  - middleware
sources:
  - id: src-research
    resource: .agents/bundles/research/aistudio-a2ui-and-mcp-dx_20261210.md
    title: "MCP Ergonomics, A2UI v1.0, and AI Studio Research"
---

# Chapter 01: MCPServer Facade, MCPContext, Middleware & Defect Fixes

<!-- truth: start -->
- Resolves all four verified MCP lifecycle and transport defects before building higher-level APIs.
- Adds `MCPServer`, `MCPContext` back-channel helpers, signature-inferred `@prompt`, `ToolSpec.icons`, and bidirectional `MCPMiddleware`.
<!-- truth: end -->

## 1. Implementation Plan

- [ ] ch01-mcp-server-context-and-fixes:t01 — Fix AgentPlugin shutdown, FastAPI/Starlette DELETE, ASGI/WSGI bindings, and HTTP cancellation (tasks/t01-mcp-defect-fixes.md)
- [ ] ch01-mcp-server-context-and-fixes:t02 — Add standalone MCPServer facade, prompt signature inference, sync_to_thread, and icons metadata (tasks/t02-mcp-server-facade.md)
- [ ] ch01-mcp-server-context-and-fixes:t03 — Add MCPContext back-channel helpers and declarative MRTR resolvers (tasks/t03-mcp-context-helpers.md)
- [ ] ch01-mcp-server-context-and-fixes:t04 — Add composable bidirectional MCPMiddleware and built-in caching and response-limiting middleware (tasks/t04-mcp-middleware.md)
