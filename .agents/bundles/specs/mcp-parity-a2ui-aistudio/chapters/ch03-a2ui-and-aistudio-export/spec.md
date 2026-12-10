---
type: Spec
flow_id: mcp-parity-a2ui-aistudio
parent_flow: mcp-parity-a2ui-aistudio
chapter_id: ch03-a2ui-and-aistudio-export
title: "A2UI v1.0 Dual Surface Builder & Google AI Studio Build Export"
description: "Deliver A2UI v1.0 MCP and A2A extensions coexisting with SEP-1865 MCP Apps, native msgspec dual Surface builder, TypeScript A2UI renderer, and vtb ai export aistudio supporting Python 3.12+ and Node 22 targets."
status: stable
state: pending
planning_status: complete
depends_on_chapters:
  - ch01-mcp-server-context-and-fixes
  - ch02-composition-client-and-oauth-proxy
replan_trigger: null
has_chapters: false
chapters: []
current_chapter: ch03-a2ui-and-aistudio-export
current_task: ch03-a2ui-and-aistudio-export:t01
planning_quality: standard
planning_degraded_reason: null
plan_revision: 1
plan_commit: d9d180cf
state_revision: 1
last_reviewed_commit: null
created_at: "2026-12-10T01:14:00Z"
tags:
  - a2ui
  - ai-studio
  - mcp
  - a2a
  - typescript
sources:
  - id: src-research
    resource: .agents/bundles/research/aistudio-a2ui-and-mcp-dx_20261210.md
    title: "MCP Ergonomics, A2UI v1.0, and AI Studio Research"
---

# Chapter 03: A2UI v1.0 Dual Surface Builder & Google AI Studio Build Export

<!-- truth: start -->
- Adds A2UI v1.0 MCP (`org.a2ui/ui`) and A2A (`https://a2ui.org/a2a-extension/a2ui/v1.0`) extensions alongside SEP-1865 `ui://` MCP Apps.
- Adds a native `msgspec.Struct` dual `Surface` builder, TypeScript `@vertebra/client` A2UI renderer, and `vtb ai export aistudio` supporting both `--runtime python` (Python 3.12+ native `pythonRuntime`) and `--runtime web` (Node 22 + React + Vite + Tailwind port-3000 companion).
<!-- truth: end -->

## 1. Implementation Plan

- [ ] ch03-a2ui-and-aistudio-export:t01 — Add A2UI v1.0 MCP and A2A protocol extensions coexisting with SEP-1865 (tasks/t01-a2ui-mcp-and-a2a.md)
- [ ] ch03-a2ui-and-aistudio-export:t02 — Add native msgspec dual Surface builder emitting A2UI v1.0 and SEP-1865 HTML fallback (tasks/t02-dual-surface-builder.md)
- [ ] ch03-a2ui-and-aistudio-export:t03 — Add TypeScript A2UI v1.0 processor and renderer in @vertebra/client (tasks/t03-ts-a2ui-renderer.md)
- [ ] ch03-a2ui-and-aistudio-export:t04 — Add vtb ai export aistudio supporting native Python 3.12+ and Node 22 web runtimes (tasks/t04-aistudio-exporter.md)
