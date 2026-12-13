---
type: Task
id: "ch06:t21"
chapter_id: ch06-monolith-rewrites
title: "Extract agent/mcp/client/facade.py from client/http.py"
description: "Extract MCPClient and its transport resolution logic out of agent/mcp/client/http.py into agent/mcp/client/facade.py and update client/__init__.py."
worksheet_format: compact
status: stable
state: in_progress
priority: medium
verification_strategy: characterization
depends_on:
  - "ch06:t20"
read_set:
  - "src/py/vertebra/agent/mcp/client/http.py::MCPClient"
  - "src/py/vertebra/agent/mcp/client/__init__.py:1-50"
files:
  - src/py/vertebra/agent/mcp/client/http.py
  - src/py/vertebra/agent/mcp/client/facade.py
  - src/py/vertebra/agent/mcp/client/__init__.py
tests:
  - src/py/tests/unit/agent/mcp/test_client.py
  - src/py/tests/unit/agent/mcp/test_multi_transport_client.py
estimated_loc: 160
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch06
claimed_at: 2026-12-13T07:18:41Z
commit: null
sources:
  - id: mcp-client
    resource: "repo:src/py/vertebra/agent/mcp/client.py::MCPClient"
    title: "High-level MCP client facade"
tags:
  - refactoring
  - python
  - mcp
  - modularity
---

# Task ch06:t21 — Extract agent/mcp/client/facade.py from client/http.py

## Objective & Scope Boundary

Extract `MCPClient` (including `_resolve_transport`) from `src/py/vertebra/agent/mcp/client/http.py` into `src/py/vertebra/agent/mcp/client/facade.py` and wire `client/__init__.py`[^mcp-client].

## Bounded Read Manifest

- `src/py/vertebra/agent/mcp/client/http.py::MCPClient` — `MCPClient` facade methods and `_resolve_transport`.
- `src/py/vertebra/agent/mcp/client/__init__.py:1-50` — package exports.

## Contracts & Edge Cases

- `src/py/vertebra/agent/mcp/client/facade.py`:
  - Own `MCPClient` with explicit `__slots__` and `__all__ = ("MCPClient",)`.
- `src/py/vertebra/agent/mcp/client/http.py`:
  - Retain only `MCPStreamableHttpClient` with `__all__ = ("MCPStreamableHttpClient",)`.
- `src/py/vertebra/agent/mcp/client/__init__.py`:
  - Re-export `MCPClient` from `facade.py` alongside the public exports from `models.py` and `http.py`, preserving the 11 sibling-imported re-exports (`MCP_NAME_FIELDS`, `MCPMode`, `RootsSpec`, `_InputHandler`, `_Observer`, `_build_handlers_and_capabilities`, `_build_listen_notifications`, `_dispatch_client_notification`, `_events`, `_invoke_server_request_handler`, `_response_envelope`).
- Zero inline `#` comments across all three files.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| Multi-transport and HTTP client suites | Run `test_client.py` and `test_multi_transport_client.py` | All tests pass |
| Static checks | Run `ruff check`, `mypy`, and `pyright` on `agent/mcp/client/` | Zero errors |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/mcp/client/
uv run --no-sync mypy src/py/vertebra/agent/mcp/client/
uv run --no-sync pyright src/py/vertebra/agent/mcp/client/
uv run --no-sync pytest src/py/tests/unit/agent/mcp/test_client.py src/py/tests/unit/agent/mcp/test_multi_transport_client.py -q --tb=short
```

## Acceptance Criteria

- `agent/mcp/client/` contains `__init__.py`, `models.py`, `http.py`, and `facade.py`.
- All 11 public exports stay identical and all checks pass.
