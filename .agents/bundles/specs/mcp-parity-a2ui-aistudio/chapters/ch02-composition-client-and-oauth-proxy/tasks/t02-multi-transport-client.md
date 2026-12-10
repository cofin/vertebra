---
type: Task
id: "ch02-composition-client-and-oauth-proxy:t02"
chapter_id: ch02-composition-client-and-oauth-proxy
title: "Add unified multi-transport MCPClient with InMemory, Stdio, full StreamableHTTP, and mcpServers config"
description: "Add MCPClient supporting InMemoryMCPTransport(server), StdioMCPTransport, complete MCPStreamableHttpClient methods and bidirectional 2025-11-25 session callbacks + GET SSE reader, fail-closed mcpServers config aggregation, and typed msgspec.Struct results."
worksheet_format: full
status: stable
state: pending
priority: high
verification_strategy: behavior_tdd
depends_on:
  - ch02-composition-client-and-oauth-proxy:t01
read_set:
  - "src/py/vertebra/agent/mcp/client.py:1-220"
  - "src/py/vertebra/agent/acp/client.py:1-200"
  - "src/py/vertebra/agent/bridges/mcp.py:1-120"
files:
  - src/py/vertebra/agent/mcp/client.py
  - src/py/vertebra/agent/mcp/transports/__init__.py
  - src/py/vertebra/agent/mcp/transports/memory.py
  - src/py/vertebra/agent/mcp/transports/stdio.py
  - src/py/vertebra/agent/mcp/transports/multi.py
  - src/py/vertebra/agent/mcp/__init__.py
tests:
  - src/py/tests/unit/agent/mcp/test_multi_transport_client.py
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
  - id: src-mcp-client
    resource: src/py/vertebra/agent/mcp/client.py
    title: "MCPStreamableHttpClient"
tags:
  - mcp
  - client
---

# Task t02: Add unified multi-transport MCPClient with InMemory, Stdio, full StreamableHTTP, and mcpServers config

## Objective & Scope Boundary

Unify outbound MCP transports behind `async with MCPClient(target) as client:` with typed `msgspec.Struct` responses and full protocol method coverage.

## Bounded Read Manifest

- `src/py/vertebra/agent/mcp/client.py:1-220`: Existing `MCPStreamableHttpClient` and MRTR loop.
- `src/py/vertebra/agent/acp/client.py:1-200`: Reference `SubprocessACPTransport` argv/teardown pattern.
- `src/py/vertebra/agent/bridges/mcp.py:1-120`: Existing `discover_mcp_tools` integration.

## Symbol & Signature Contracts

- Add `MCPClient(target, *, sampling_handler=None, elicitation_handler=None, roots=None, log_handler=None, progress_handler=None)` inferring `InMemoryMCPTransport`, `StdioMCPTransport`, `MCPStreamableHttpClient`, or `MultiServerMCPTransport`.
- Add `list_resource_templates()`, `subscribe_resource()`, `unsubscribe_resource()`, `complete()`, `ping()`, `subscriptions_listen()`, bidirectional `2025-11-25` server-request replies, and background GET SSE listening on `MCPStreamableHttpClient`.
- Return typed `CallToolResult` (`msgspec.Struct`) with `.text`, `.structured_content`, `.is_error`, and `.decode(target_type)`.

## Edge Cases & Error Semantics

- Subprocess stdio transport uses explicit argv (never `shell=True`) and SIGTERM -> SIGKILL teardown.
- `mcpServers` config loader validates URLs/hosts fail-closed and rejects duplicate server names.

## Public-Seam Test Blueprint

- Add `src/py/tests/unit/agent/mcp/test_multi_transport_client.py` testing in-memory server roundtrip, real Python subprocess stdio server, Streamable HTTP bidirectional callbacks, and multi-server aggregation.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/mcp/test_multi_transport_client.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/agent/mcp/client.py src/py/vertebra/agent/mcp/transports
```

## Acceptance Criteria

- [ ] `MCPClient(mcp_server)` works in-memory with zero sockets.
- [ ] Stdio subprocess, Streamable HTTP full methods + bidirectional callbacks, and multi-server `mcpServers` configs pass tests.

## Notes & Discoveries

- Preserves `MCPStreamableHttpClient` as a stable explicit transport API.
