---
type: Task
id: "ch02-composition-client-and-oauth-proxy:t01"
chapter_id: ch02-composition-client-and-oauth-proxy
title: "Add registry lifecycle, transforms, server mounting, remote proxy, and OpenAPI-to-MCP import"
description: "Add unregister/enable/disable and tags on ToolRegistry, ComponentTransform (ToolTransform, NamespaceTransform, ResourcesAsTools, PromptsAsTools), MCPServer.mount(..., namespace=...), MCPServer.as_proxy(...), and MCPServer.from_openapi(...)."
worksheet_format: full
status: stable
state: pending
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/agent/mcp/registry.py:1-200"
  - "src/py/vertebra/agent/bridges/mcp.py:1-120"
files:
  - src/py/vertebra/agent/mcp/registry.py
  - src/py/vertebra/agent/mcp/transforms.py
  - src/py/vertebra/agent/mcp/proxy.py
  - src/py/vertebra/agent/mcp/openapi.py
  - src/py/vertebra/agent/mcp/server.py
  - src/py/vertebra/agent/mcp/__init__.py
tests:
  - src/py/tests/unit/agent/mcp/test_composition_and_openapi.py
estimated_loc: 300
plan_revision: 1
plan_commit: d9d180cf
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
completed_at: null
blocked_reason: null
sources:
  - id: src-mcp-registry
    resource: src/py/vertebra/agent/mcp/registry.py
    title: "ToolRegistry"
tags:
  - mcp
  - composition
  - openapi
---

# Task t01: Add registry lifecycle, transforms, server mounting, remote proxy, and OpenAPI-to-MCP import

## Objective & Scope Boundary

Add zero-boilerplate composition primitives (`mount`, `as_proxy`, `from_openapi`), reusable component transforms, tags, and dynamic registry enable/disable/unregister on `ToolRegistry` and `MCPServer`.

## Bounded Read Manifest

- `src/py/vertebra/agent/mcp/registry.py:1-200`: Registration tables and `list_changed` notifications.
- `src/py/vertebra/agent/bridges/mcp.py:1-120`: Remote MCP tool discovery helpers.

## Symbol & Signature Contracts

- Add `unregister_tool`, `unregister_resource`, `unregister_prompt`, `enable`/`disable`, and `tags: frozenset[str]` on `ToolRegistry`.
- Add `ToolTransform`, `NamespaceTransform`, `ResourcesAsTools`, and `PromptsAsTools` in `src/py/vertebra/agent/mcp/transforms.py`.
- Add `MCPServer.mount(other, namespace=...)`, `MCPServer.as_proxy(target)`, and `MCPServer.from_openapi(spec, base_url=...)`.

## Edge Cases & Error Semantics

- Enforce SSRF/URL validation and explicit allowed hosts on `from_openapi` outbound requests.
- Trigger `list_changed` notifications and ETag digest invalidation on mount, unregister, and enable/disable mutations.

## Public-Seam Test Blueprint

- Add `src/py/tests/unit/agent/mcp/test_composition_and_openapi.py` covering namespaced mounts, remote proxy forwarding, OpenAPI 3.x import with inferred annotations, and tag filtering.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/mcp/test_composition_and_openapi.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/agent/mcp/transforms.py src/py/vertebra/agent/mcp/proxy.py src/py/vertebra/agent/mcp/openapi.py src/py/vertebra/agent/mcp/registry.py
```

## Acceptance Criteria

- [ ] `mcp.mount`, `MCPServer.as_proxy`, and `MCPServer.from_openapi` work end-to-end with unit tests.
- [ ] Dynamic `enable`/`disable`, `tags`, and transforms update `tools/list` and ETag digests cleanly.

## Notes & Discoveries

- Keep OpenAPI import pure `msgspec` + `AsyncHttpClient` with zero new core dependencies.
