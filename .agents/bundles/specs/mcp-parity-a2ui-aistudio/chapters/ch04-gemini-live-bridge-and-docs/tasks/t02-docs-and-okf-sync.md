---
type: Task
id: "ch04-gemini-live-bridge-and-docs:t02"
chapter_id: ch04-gemini-live-bridge-and-docs
title: "Update user documentation, CLI docs, and OKF knowledge chapters"
description: "Document MCPServer, MCPContext, MCPClient, OAuthProxy, A2UI v1.0 dual Surface builder, vtb ai export aistudio, and GeminiLiveBridge in docs/ and .agents/bundles/knowledge/ and verify make docs."
worksheet_format: full
status: stable
state: pending
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - ch04-gemini-live-bridge-and-docs:t01
read_set:
  - ".agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md:1-140"
  - ".agents/bundles/knowledge/domains/agent/mcp-limitations.md:1-100"
  - ".agents/bundles/knowledge/domains/framework/cli.md:1-120"
files:
  - .agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md
  - .agents/bundles/knowledge/domains/agent/mcp-limitations.md
  - .agents/bundles/knowledge/domains/framework/cli.md
  - docs/reference/cli.md
tests: []
estimated_loc: 200
plan_revision: 1
plan_commit: d9d180cf
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
completed_at: null
blocked_reason: null
sources:
  - id: src-research
    resource: .agents/bundles/research/aistudio-a2ui-and-mcp-dx_20261210.md
    title: "MCP Ergonomics, A2UI v1.0, and AI Studio Research"
tags:
  - docs
  - okf
---

# Task t02: Update user documentation, CLI docs, and OKF knowledge chapters

## Objective & Scope Boundary

Refresh public docs, generated CLI reference docs, and OKF knowledge chapters to reflect all shipped MCP ergonomics, A2UI v1.0, AI Studio Build export, and Gemini Live Bridge contracts.

## Bounded Read Manifest

- `.agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md:1-140`: Agent protocol harness knowledge chapter.
- `.agents/bundles/knowledge/domains/agent/mcp-limitations.md:1-100`: Recorded MCP limitations.
- `.agents/bundles/knowledge/domains/framework/cli.md:1-120`: CLI reference knowledge chapter.

## Symbol & Signature Contracts

- Document `MCPServer`, `MCPContext`, `MCPClient`, `MCPMiddleware`, `OAuthProxy`, `Surface`, `export_aistudio_app`, `GeminiLiveBridge`, and `vtb ai` subcommands with accurate signatures and limitations.

## Edge Cases & Error Semantics

- Keep all public documentation examples concise (`class Model(msgspec.Struct):`) and free of internal paths or comparisons to external libraries.

## Public-Seam Test Blueprint

- Verify documentation build, docstring scan, CLI doc sync, and artifact checks pass cleanly.

## Verification

```bash
uv run --no-sync python -m tools.docs.generate_cli_docs --check
make docs
```

## Acceptance Criteria

- [ ] `make docs` passes with zero errors or leaks.
- [ ] OKF knowledge chapters and limitations accurately reflect shipped behavior.

## Notes & Discoveries

- Close out and archive specs into OKF knowledge after implementation review finishes.
