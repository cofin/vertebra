---
type: Task
id: "ch01-mcp-server-context-and-fixes:t02"
chapter_id: ch01-mcp-server-context-and-fixes
title: "Add standalone MCPServer facade, prompt signature inference, sync_to_thread, and icons metadata"
description: "Create vertebra.agent.mcp.server.MCPServer with @mcp.tool, @mcp.resource, @mcp.prompt (auto-inferred PromptArgument), @mcp.completion, lifespan=, sync_to_thread, mcp.run(), and AgentPlugin integration; add ToolSpec.icons and PromptEntry title/icons/meta."
worksheet_format: full
status: stable
state: pending
priority: high
verification_strategy: behavior_tdd
depends_on:
  - ch01-mcp-server-context-and-fixes:t01
read_set:
  - "src/py/vertebra/agent/mcp/controllers.py:1-220"
  - "src/py/vertebra/agent/mcp/models.py:1-220"
  - "src/py/vertebra/agent/core/schema.py:170-230"
  - "src/py/vertebra/agent/mcp/__init__.py:1-120"
files:
  - src/py/vertebra/agent/mcp/server.py
  - src/py/vertebra/agent/mcp/controllers.py
  - src/py/vertebra/agent/mcp/models.py
  - src/py/vertebra/agent/core/schema.py
  - src/py/vertebra/agent/mcp/__init__.py
  - src/py/vertebra/agent/plugin.py
tests:
  - src/py/tests/unit/agent/mcp/test_server_facade.py
estimated_loc: 280
plan_revision: 1
plan_commit: d9d180cf
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
completed_at: null
blocked_reason: null
sources:
  - id: src-mcp-controllers
    resource: src/py/vertebra/agent/mcp/controllers.py
    title: "MCP decorators"
tags:
  - mcp
  - dx
---

# Task t02: Add standalone MCPServer facade, prompt signature inference, sync_to_thread, and icons metadata

## Objective & Scope Boundary

Create `vertebra.agent.mcp.server.MCPServer` as a zero-boilerplate facade over `ToolRegistry`, `MCPCore`, and `MCPHttpHandler`, and close prompt signature, sync threadpool, and icon metadata gaps.

## Bounded Read Manifest

- `src/py/vertebra/agent/mcp/controllers.py:1-220`: Existing `@mcp_tool`, `@resource`, `@prompt` decorators.
- `src/py/vertebra/agent/mcp/models.py:1-220`: `PromptEntry`, `IconDescriptor`, `MCPConfig`.
- `src/py/vertebra/agent/core/schema.py:170-230`: `ToolSpec` and `Tool.invoke`.
- `src/py/vertebra/agent/mcp/__init__.py:1-120`: Public exports.

## Symbol & Signature Contracts

- Add `MCPServer(name, *, version="0.1.0", instructions=None, lifespan=None, sync_to_thread=True, config=None)` with `@mcp.tool`, `@mcp.resource`, `@mcp.prompt`, `@mcp.completion`, `mcp.run(transport="http" | "stdio", ...)`, and direct acceptance in `AgentPluginConfig(mcp=mcp)`.
- Auto-infer `PromptArgument` list from parameter names/defaults in `@prompt` and `@mcp_prompt` when `arguments` is omitted, and coerce string returns to `[PromptMessage(role="user", content=...)]`.
- Add `icons: tuple[IconDescriptor, ...] = ()` on `ToolSpec` and `title`/`icons`/`meta` on `PromptEntry`.

## Edge Cases & Error Semantics

- `@mcp.tool` returns the original function unmodified so direct unit calls still work.
- Exclude injected parameters (`AgentContext`, `MCPContext`) when inferring `PromptArgument` lists.

## Public-Seam Test Blueprint

- Add `src/py/tests/unit/agent/mcp/test_server_facade.py` covering standalone `MCPServer`, lifespan entry/exit, signature-inferred prompts, `sync_to_thread`, `icons` serialization, and mounting on `AgentPlugin`.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/mcp/test_server_facade.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/agent/mcp/server.py src/py/vertebra/agent/mcp/controllers.py src/py/vertebra/agent/mcp/models.py src/py/vertebra/agent/core/schema.py
```

## Acceptance Criteria

- [ ] `MCPServer` works standalone (`http`/`stdio`) and mounted in `AgentPlugin`.
- [ ] `@prompt` auto-infers arguments and coerces string return values.
- [ ] `ToolSpec.icons` and `PromptEntry` metadata serialize cleanly.

## Notes & Discoveries

- Keep `MCPServer` as a thin facade over existing `MCPCore` so Rust frame classification and FNV-1a ETag caching apply automatically.
