---
type: Task
id: "ch06:t20"
chapter_id: ch06-monolith-rewrites
title: "Convert agent/mcp/client.py into client/{__init__,models,http}.py"
description: "Convert agent/mcp/client.py into a same-name package extracting types, protocol, URL/header helpers, and SSE/transport utilities into models.py, preserving all 11 public __all__ exports plus the 11 sibling-imported transport/route names on client/__init__.py, and retargeting test_mcp_cli.py decode_json patch."
worksheet_format: compact
status: stable
state: in_progress
priority: medium
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/agent/mcp/client.py:50-375"
  - "src/py/vertebra/agent/mcp/client.py:1466-1781"
  - "src/py/vertebra/agent/mcp/routes.py:25-36"
  - "src/py/vertebra/agent/mcp/transports/memory.py:18-35"
  - "src/py/vertebra/agent/mcp/transports/multi.py:14-28"
  - "src/py/vertebra/agent/mcp/transports/stdio.py:20-34"
  - "src/py/tests/unit/cli/test_mcp_cli.py:840-856"
files:
  - src/py/vertebra/agent/mcp/client.py
  - src/py/vertebra/agent/mcp/client/__init__.py
  - src/py/vertebra/agent/mcp/client/models.py
  - src/py/vertebra/agent/mcp/client/http.py
tests:
  - src/py/tests/unit/agent/mcp/test_client.py
  - src/py/tests/unit/agent/mcp/test_multi_transport_client.py
  - src/py/tests/unit/agent/mcp/test_routes.py
  - src/py/tests/unit/agent/mcp/core/test_lifecycle.py
  - src/py/tests/unit/cli/test_mcp_cli.py
estimated_loc: 245
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch06
claimed_at: 2026-12-13T07:18:41Z
commit: null
sources:
  - id: mcp-client
    resource: "repo:src/py/vertebra/agent/mcp/client.py::MCPStreamableHttpClient"
    title: "MCP streamable HTTP client monolith"
tags:
  - refactoring
  - python
  - mcp
  - modularity
---

# Task ch06:t20 — Convert agent/mcp/client.py into client/{__init__,models,http}.py

## Objective & Scope Boundary

Convert `src/py/vertebra/agent/mcp/client.py` into a same-name package `src/py/vertebra/agent/mcp/client/`[^mcp-client]. Extract models, type aliases, `MCPTransport`, URL/header helpers, and SSE/notification/transport utilities into `models.py`, place `MCPStreamableHttpClient` (and temporarily `MCPClient` until `ch06:t21`) in `http.py`, and delete `client.py`. Re-export the 11 public `__all__` symbols plus the 11 sibling-imported route/transport symbols from `client/__init__.py`, retarget `src/py/tests/unit/cli/test_mcp_cli.py:848`'s `decode_json` patch to `client.models`, and preserve `ch05` deduplicated SSRF IP guards.

## Bounded Read Manifest

- `src/py/vertebra/agent/mcp/client.py:50-375` — `__all__`, `MCP_NAME_FIELDS`, `MCPMode`, `_InputHandler`, `_Observer`, `_RootEntry`, `RootsSpec`, header codec helpers, `MCPTask`, `MCPClientError`, `MCPInputPending`, `CallToolResult`, `MCPTransport`, `validate_mcp_server_url`, `mcp_request_headers`.
- `src/py/vertebra/agent/mcp/client.py:1466-1781` — transport helper functions, roots/notification handlers, SSE chunk iterator, and JSON-RPC result/envelope helpers.
- `src/py/vertebra/agent/mcp/routes.py:25-36` and `transports/{memory,multi,stdio}.py` — sibling imports from `vertebra.agent.mcp.client`.
- `src/py/tests/unit/cli/test_mcp_cli.py:840-856` — `monkeypatch.setattr("vertebra.agent.mcp.client.decode_json", header_decode)`.

## Contracts & Edge Cases

- `src/py/vertebra/agent/mcp/client/models.py`:
  - Own `MCP_NAME_FIELDS`, `MCPMode`, `RootsSpec`, `_RootEntry`, `_InputHandler`, `_Observer`, `MCPTask`, `MCPClientError`, `MCPInputPending`, `CallToolResult`, `MCPTransport`, `validate_mcp_server_url`, `mcp_request_headers`, `encode_mcp_header_value`, `decode_mcp_header_value`, and private SSE/notification/roots/transport helpers (`_transport_accepts_http_method`, `_normalize_roots_entries`, `_make_roots_handler`, `_build_handlers_and_capabilities`, `_invoke_server_request_handler`, `_dispatch_client_notification`, `_build_listen_notifications`, `_header`, `_read_all_bytes`, `_iter_sse_chunks`, `_events`, `_result`, `_response_envelope`).
- `src/py/vertebra/agent/mcp/client/http.py`:
  - Own `MCPStreamableHttpClient` (and temporarily `MCPClient` until `ch06:t21`).
- `src/py/vertebra/agent/mcp/client/__init__.py`:
  - Keep `__all__` as the sorted 11-symbol public **tuple** (`CallToolResult`, `MCPClient`, `MCPClientError`, `MCPInputPending`, `MCPStreamableHttpClient`, `MCPTask`, `MCPTransport`, `decode_mcp_header_value`, `encode_mcp_header_value`, `mcp_request_headers`, `validate_mcp_server_url`).
  - Also re-export the 11 sibling-imported names from `models.py` (`MCP_NAME_FIELDS`, `MCPMode`, `RootsSpec`, `_InputHandler`, `_Observer`, `_build_handlers_and_capabilities`, `_build_listen_notifications`, `_dispatch_client_notification`, `_events`, `_invoke_server_request_handler`, `_response_envelope`) so `agent/mcp/routes.py`, `agent/mcp/server.py`, `agent/mcp/proxy.py`, `agent/mcp/transports/{memory,multi,stdio}.py`, `_doubles.py`, and `core/test_lifecycle.py` continue importing from `vertebra.agent.mcp.client` with zero `ImportError` and zero production caller edits.
- Update `src/py/tests/unit/cli/test_mcp_cli.py:848`: retarget `monkeypatch.setattr("vertebra.agent.mcp.client.decode_json", header_decode)` to `"vertebra.agent.mcp.client.models.decode_json"` (where `mcp_request_headers` calls `decode_json`).
- Delete `src/py/vertebra/agent/mcp/client.py`. Zero inline `#` comments.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| Public and sibling export parity | Import all 11 `__all__` symbols plus `MCP_NAME_FIELDS`, `MCPMode`, `RootsSpec`, `_InputHandler`, `_Observer`, and all 6 transport helper functions from `vertebra.agent.mcp.client` | All 22 names resolve cleanly across routes, server, proxy, and transports |
| MCP client, routes, lifecycle, and CLI suites | Run `test_client.py`, `test_multi_transport_client.py`, `test_routes.py`, `core/test_lifecycle.py`, and `test_mcp_cli.py` | All tests pass including `header_decode` spy |
| Static checks | Run `ruff check`, `mypy`, and `pyright` on `agent/mcp/client/` | Zero errors |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/mcp/client/ src/py/tests/unit/cli/test_mcp_cli.py
uv run --no-sync mypy src/py/vertebra/agent/mcp/client/
uv run --no-sync pyright src/py/vertebra/agent/mcp/client/
uv run --no-sync pytest src/py/tests/unit/agent/mcp/test_client.py src/py/tests/unit/agent/mcp/test_multi_transport_client.py src/py/tests/unit/agent/mcp/test_routes.py src/py/tests/unit/agent/mcp/core/test_lifecycle.py src/py/tests/unit/cli/test_mcp_cli.py -q --tb=short
```

## Acceptance Criteria

- `agent/mcp/client.py` is deleted and replaced by `agent/mcp/client/{__init__,models,http}.py`.
- `__all__` is a sorted tuple of all 11 public symbols, and `client/__init__.py` re-exports all 11 sibling-imported names (`MCP_NAME_FIELDS`, `MCPMode`, `RootsSpec`, `_InputHandler`, `_Observer`, `_build_handlers_and_capabilities`, `_build_listen_notifications`, `_dispatch_client_notification`, `_events`, `_invoke_server_request_handler`, `_response_envelope`).
- `src/py/tests/unit/cli/test_mcp_cli.py:848` patches `vertebra.agent.mcp.client.models.decode_json` and all static checks plus 5 test suites pass.
