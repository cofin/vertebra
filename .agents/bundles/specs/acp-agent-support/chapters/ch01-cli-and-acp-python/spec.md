---
type: Spec
flow_id: acp-agent-support
parent_flow: acp-agent-support
chapter_id: ch01-cli-and-acp-python
title: "Python ACP Core & Unified CLI Entry Points"
description: "Ship Python ACP server, WebSocket mount, client, proxy, bridges, runtime approval hooks, and unified vtb run and vtb ai CLI entry points."
status: stable
state: completed
planning_status: complete
depends_on_chapters: []
replan_trigger: null
has_chapters: false
chapters: []
current_chapter: ch01-cli-and-acp-python
current_task: null
planning_quality: standard
planning_degraded_reason: null
plan_revision: 1
plan_commit: d9d180cf
state_revision: 1
last_reviewed_commit: d9d180cf
created_at: "2026-12-09T22:21:00Z"
tags:
  - acp
  - cli
  - python
sources:
  - id: src-acp-service
    resource: src/py/vertebra/agent/acp/service.py
    title: "ACPService implementation"
  - id: src-cli-run
    resource: src/py/vertebra/cli/run.py
    title: "Unified vtb run command"
---

# Chapter 01: Python ACP Core & Unified CLI Entry Points

<!-- truth: start -->
- Completed in signed commits `1b548c13` (Python ACP server, WebSocket mount, client, proxy, bridges, `AgentRuntime` hooks, `AgentServices`) and `d9d180cf` (unified `vtb run`, `@app_options`, `@server_options`, `cli/ai/` package).
<!-- truth: end -->

## 1. Specification, Context & Provenance

All Python ACP runtime, transport, client, proxy, bridge, and CLI entry-point tasks are implemented and verified (`47` ACP tests, `1,597` agent unit tests, `688` CLI/ACP/runtime/security tests, zero ruff/mypy/pyright/docstring errors).

## 2. Implementation Plan

- [x] [1b548c13] ch01-cli-and-acp-python:t01 — Implement ACP server, WebSocket mount, client, proxy, bridges, and runtime approval hooks (tasks/t01-acp-python-core.md)
- [x] [d9d180cf] ch01-cli-and-acp-python:t02 — Unify vtb run entry points, app options, and cli/ai command package (tasks/t02-unified-cli-entry-points.md)
