---
type: Task
id: "ch01-mcp-server-context-and-fixes:t04"
chapter_id: ch01-mcp-server-context-and-fixes
title: "Add composable bidirectional MCPMiddleware and built-in caching and response-limiting middleware"
description: "Implement MCPMiddleware protocol/base class wrapping JSONRPCRouter dispatch across on_message, on_call_tool, on_list_tools, on_read_resource, and on_get_prompt, plus ResponseLimitingMiddleware and ResponseCachingMiddleware."
worksheet_format: full
status: stable
state: pending
priority: high
verification_strategy: behavior_tdd
depends_on:
  - ch01-mcp-server-context-and-fixes:t02
read_set:
  - "src/py/vertebra/agent/core/jsonrpc.py:1-180"
  - "src/py/vertebra/agent/mcp/service.py:1-160"
files:
  - src/py/vertebra/agent/mcp/middleware.py
  - src/py/vertebra/agent/mcp/service.py
  - src/py/vertebra/agent/mcp/server.py
  - src/py/vertebra/agent/mcp/__init__.py
tests:
  - src/py/tests/unit/agent/mcp/test_middleware.py
estimated_loc: 240
plan_revision: 1
plan_commit: d9d180cf
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
completed_at: null
blocked_reason: null
sources:
  - id: src-mcp-service
    resource: src/py/vertebra/agent/mcp/service.py
    title: "MCPCore"
tags:
  - mcp
  - middleware
---

# Task t04: Add composable bidirectional MCPMiddleware and built-in caching and response-limiting middleware

## Objective & Scope Boundary

Add a composable `MCPMiddleware` pipeline around `MCPCore` dispatch with zero hot-path overhead when empty, plus built-in `ResponseLimitingMiddleware` and `ResponseCachingMiddleware`.

## Bounded Read Manifest

- `src/py/vertebra/agent/core/jsonrpc.py:1-180`: `JSONRPCRouter` dispatch flow.
- `src/py/vertebra/agent/mcp/service.py:1-160`: `MCPCore` request lifecycle.

## Symbol & Signature Contracts

- Define `MCPMiddleware` base class with async `on_message`, `on_call_tool`, `on_list_tools`, `on_read_resource`, and `on_get_prompt` hooks receiving `(context, params, call_next)`.
- Provide `ResponseLimitingMiddleware(max_bytes=...)` and `ResponseCachingMiddleware(ttl_seconds=...)` plus `MCPServer.add_middleware(...)`.

## Edge Cases & Error Semantics

- Preserve exact JSON-RPC error mapping when middleware raises `JSONRPCException` or `PermissionDeniedError`.
- Scope cache keys by tenant/owner identity so cached responses never leak across callers.

## Public-Seam Test Blueprint

- Add `src/py/tests/unit/agent/mcp/test_middleware.py` verifying ordering, short-circuiting, response limiting truncation, and tenant-scoped TTL caching.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/mcp/test_middleware.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/agent/mcp/middleware.py src/py/vertebra/agent/mcp/service.py
```

## Acceptance Criteria

- [ ] Middleware hooks run in registration order around both `2026-07-28` and `2025-11-25` MCP requests.
- [ ] `ResponseLimitingMiddleware` and `ResponseCachingMiddleware` pass unit and tenant-isolation tests.

## Notes & Discoveries

- When `middleware=()` (default), `MCPCore` skips wrapper allocation completely.
