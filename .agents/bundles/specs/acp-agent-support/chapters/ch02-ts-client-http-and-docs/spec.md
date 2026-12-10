---
type: Spec
flow_id: acp-agent-support
parent_flow: acp-agent-support
chapter_id: ch02-ts-client-http-and-docs
title: "TypeScript ACPClient, Streamable HTTP & Docs"
description: "Add TypeScript ACPClient in @vertebra/client, optional ACP Streamable HTTP transport profile, and ACP documentation and OKF knowledge chapters."
status: stable
state: pending
planning_status: complete
depends_on_chapters:
  - ch01-cli-and-acp-python
replan_trigger: null
has_chapters: false
chapters: []
current_chapter: ch02-ts-client-http-and-docs
current_task: ch02-ts-client-http-and-docs:t01
planning_quality: standard
planning_degraded_reason: null
plan_revision: 1
plan_commit: d9d180cf
state_revision: 1
last_reviewed_commit: null
created_at: "2026-12-10T01:08:00Z"
tags:
  - acp
  - typescript
  - docs
sources:
  - id: src-ts-index
    resource: src/ts/vertebra-client/src/index.ts
    title: "@vertebra/client root exports"
  - id: src-acp-routes
    resource: src/py/vertebra/agent/acp/routes.py
    title: "ACPMount ASGI handler"
---

# Chapter 02: TypeScript ACPClient, Streamable HTTP & Docs

<!-- truth: start -->
- Adds browser-ready TypeScript `ACPClient` (`src/ts/vertebra-client/src/acp.ts`) with Vitest coverage and synced `_js/bundle/` artifacts.
- Adds optional `ACPConfig.enable_http_transport` Streamable HTTP profile on `ACPMount` plus user documentation and OKF knowledge chapters.
<!-- truth: end -->

## 1. Specification, Context & Provenance

Browser apps and exported AI Studio Build frontends need a typed TypeScript `ACPClient` over WebSocket that speaks the exact `protocolVersion: 1` contract implemented in `ch01-cli-and-acp-python`, plus optional Streamable HTTP fallback and documentation [^src-ts-index][^src-acp-routes].

## 2. Implementation Plan

- [ ] ch02-ts-client-http-and-docs:t01 — Add TypeScript ACPClient in @vertebra/client and sync bundle (tasks/t01-ts-acp-client.md)
- [ ] ch02-ts-client-http-and-docs:t02 — Add ACP Streamable HTTP profile, CLI docs, and OKF knowledge chapters (tasks/t02-acp-http-and-docs.md)
