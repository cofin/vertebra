---
type: Spec
flow_id: mcp-parity-a2ui-aistudio
parent_flow: mcp-parity-a2ui-aistudio
chapter_id: ch04-gemini-live-bridge-and-docs
title: "Gemini Live Bridge & Documentation"
description: "Add GeminiLiveBridge ASGI WebSocket mount wired to ToolRegistry and AgentRuntime, plus complete user documentation and OKF knowledge chapter updates."
status: stable
state: pending
planning_status: complete
depends_on_chapters:
  - ch03-a2ui-and-aistudio-export
replan_trigger: null
has_chapters: false
chapters: []
current_chapter: ch04-gemini-live-bridge-and-docs
current_task: ch04-gemini-live-bridge-and-docs:t01
planning_quality: standard
planning_degraded_reason: null
plan_revision: 1
plan_commit: d9d180cf
state_revision: 1
last_reviewed_commit: null
created_at: "2026-12-10T01:15:00Z"
tags:
  - gemini-live
  - websocket
  - docs
  - okf
sources:
  - id: src-google-provider
    resource: src/py/vertebra/agent/providers/google.py
    title: "GoogleGenAIProvider"
---

# Chapter 04: Gemini Live Bridge & Documentation

<!-- truth: start -->
- Adds `GeminiLiveBridge` ASGI WebSocket mount (`/agent/live`) bridging browser audio/video streams to Gemini Live API with server-side credentials and `ToolRegistry`/`ConfirmationGate` tool dispatch.
- Updates `docs/`, CLI reference docs, and `.agents/bundles/knowledge/` chapters for `MCPServer`, `MCPClient`, `OAuthProxy`, A2UI v1.0, AI Studio Build export, and `GeminiLiveBridge`.
<!-- truth: end -->

## 1. Implementation Plan

- [ ] ch04-gemini-live-bridge-and-docs:t01 — Add GeminiLiveBridge ASGI WebSocket mount with server-side tool dispatch (tasks/t01-gemini-live-bridge.md)
- [ ] ch04-gemini-live-bridge-and-docs:t02 — Update user documentation, CLI docs, and OKF knowledge chapters (tasks/t02-docs-and-okf-sync.md)
