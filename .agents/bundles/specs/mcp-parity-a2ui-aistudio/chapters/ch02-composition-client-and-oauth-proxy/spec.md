---
type: Spec
flow_id: mcp-parity-a2ui-aistudio
parent_flow: mcp-parity-a2ui-aistudio
chapter_id: ch02-composition-client-and-oauth-proxy
title: "Composition, Multi-Transport MCPClient, OAuthProxy & CLI"
description: "Add zero-boilerplate MCPServer composition (mount, as_proxy, from_openapi, transforms, tags), unified multi-transport MCPClient, interactive OAuthProxy/OIDCProxy, and vtb ai mcp CLI commands."
status: stable
state: pending
planning_status: complete
depends_on_chapters:
  - ch01-mcp-server-context-and-fixes
replan_trigger: null
has_chapters: false
chapters: []
current_chapter: ch02-composition-client-and-oauth-proxy
current_task: ch02-composition-client-and-oauth-proxy:t01
planning_quality: standard
planning_degraded_reason: null
plan_revision: 1
plan_commit: d9d180cf
state_revision: 1
last_reviewed_commit: null
created_at: "2026-12-10T01:12:00Z"
tags:
  - mcp
  - client
  - oauth
  - cli
sources:
  - id: src-research
    resource: .agents/bundles/research/aistudio-a2ui-and-mcp-dx_20261210.md
    title: "MCP Ergonomics, A2UI v1.0, and AI Studio Research"
---

# Chapter 02: Composition, Multi-Transport MCPClient, OAuthProxy & CLI

<!-- truth: start -->
- Adds zero-boilerplate composition (`mcp.mount`, `MCPServer.as_proxy`, `MCPServer.from_openapi`, `ComponentTransform`, tags, and dynamic enable/disable).
- Adds unified multi-transport `MCPClient` (`InMemory`, `Stdio`, full `StreamableHTTP`, `mcpServers` config, typed `msgspec.Struct` results), interactive `OAuthProxy`/`OIDCProxy`, and `vtb ai mcp validate/inspect/call/install`.
<!-- truth: end -->

## 1. Implementation Plan

- [ ] ch02-composition-client-and-oauth-proxy:t01 — Add registry lifecycle, transforms, server mounting, remote proxy, and OpenAPI-to-MCP import (tasks/t01-composition-and-openapi.md)
- [ ] ch02-composition-client-and-oauth-proxy:t02 — Add unified multi-transport MCPClient with InMemory, Stdio, full StreamableHTTP, and mcpServers config (tasks/t02-multi-transport-client.md)
- [ ] ch02-composition-client-and-oauth-proxy:t03 — Add OAuthProxy, OIDCProxy, RFC 7662 introspection, scope step-up, and client PKCE provider (tasks/t03-oauth-proxy-and-pkce.md)
- [ ] ch02-composition-client-and-oauth-proxy:t04 — Add vtb ai mcp validate, inspect, call, and install CLI workflows (tasks/t04-mcp-cli-dx.md)
