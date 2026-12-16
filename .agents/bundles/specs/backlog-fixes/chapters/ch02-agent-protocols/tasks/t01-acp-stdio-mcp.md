---
type: Task
id: "ch02:t01"
chapter_id: ch02-agent-protocols
title: "Attach stdio MCP servers to ACP sessions (#442)"
description: "Wire StdioServerConfig and StdioMCPTransport in ACPService._attach_mcp_servers when policy.allow_stdio is enabled and tear down child processes on session close."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/agent/acp/service.py:1116-1166"
  - "src/py/vertebra/agent/acp/models.py:238-298"
  - "src/py/vertebra/agent/mcp/transports/stdio.py::StdioMCPTransport"
  - "src/py/tests/unit/agent/acp/test_service.py::test_acp_service_client_fs_tools_and_fail_closed_mcp_policy"
files:
  - src/py/vertebra/agent/acp/service.py
tests:
  - src/py/tests/unit/agent/acp/test_service.py
estimated_loc: 90
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: acp-attach
    resource: repo:src/py/vertebra/agent/acp/service.py::ACPService._attach_mcp_servers
    title: "ACP MCP server attachment helper"
  - id: stdio-transport
    resource: repo:src/py/vertebra/agent/mcp/transports/stdio.py::StdioMCPTransport
    title: "Stdio MCP subprocess client transport"
tags:
  - acp
  - mcp
  - stdio
completed_at: 2026-12-16T00:50:13Z
blocked_reason: null
---

# Task ch02:t01 — Attach stdio MCP servers to ACP sessions (#442)

## Objective & Scope Boundary

Enable `ACPService._attach_mcp_servers`[^acp-attach] to connect client-supplied `type="stdio"` MCP server descriptors via `StdioServerConfig` and `StdioMCPTransport`[^stdio-transport] when `ACPMCPServerPolicy.allow_stdio` is `True`, closing spawned child processes when the ACP session closes or attachment fails. Covers GitHub issue `#442` only.

## Bounded Read Manifest

- `src/py/vertebra/agent/acp/service.py:1116-1166` (`_attach_mcp_servers`, `_OwnedDiscoveredMCP`, `discover_mcp_tools`)
- `src/py/vertebra/agent/acp/models.py:238-298` (`ACPMCPServerConfig`, `ACPMCPServerPolicy`)
- `src/py/vertebra/agent/mcp/transports/stdio.py::StdioMCPTransport`
- `src/py/tests/unit/agent/acp/test_service.py::test_acp_service_client_fs_tools_and_fail_closed_mcp_policy`

## Contracts & Edge Cases

- When `server.type == "stdio"`:
  - Keep rejecting with `ACPProtocolError(-32602, ...)` when `policy.allow_stdio` is `False`.
  - Validate `server.command` is a non-empty string without NUL bytes; raise `ACPProtocolError(-32602, ...)` on missing or invalid command.
  - Flatten `server.env: tuple[dict[str, str], ...]` into a single `dict[str, str] | None` (`None` when `server.env` is empty, rejecting non-string or NUL values via `StdioServerConfig`).
  - Construct `StdioServerConfig(command=server.command, args=server.args, env=merged_env)`, `StdioMCPTransport(cfg)`, and `MCPClient(transport)` (without shell expansion), run `await discover_mcp_tools(mcp_client)`, and wrap in `_OwnedDiscoveredMCP(discovered, mcp_client=mcp_client, http_client=None)` so `aclose()` shuts down the child subprocess cleanly.
  - On `BaseException` during discovery of any entry, close `mcp_client` and all previously attached entries before re-raising.
- Ensure `_OwnedDiscoveredMCP.aclose()` handles `http_client is None` without error and is invoked by `_SessionState.aclose()`, `session/close`, and `_cleanup_connection_sessions`.

## Test Matrix

- Extend `src/py/tests/unit/agent/acp/test_service.py` with parameterized tests:
  - `allow_stdio=False` rejects `type="stdio"` with `-32602` without spawning a subprocess.
  - `allow_stdio=True` with missing `command` rejects with `-32602`.
  - `allow_stdio=True` with a real local Python stdio MCP server (`sys.executable`) attaches tools on `session/new`, invokes a stdio MCP tool during `session/prompt`, and terminates the child subprocess cleanly on `session/close` and connection teardown.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/acp/service.py src/py/tests/unit/agent/acp/test_service.py && uv run --no-sync mypy src/py/vertebra/agent/acp/service.py src/py/tests/unit/agent/acp/test_service.py && uv run --no-sync pytest src/py/tests/unit/agent/acp/test_service.py -q --tb=short
```

## Acceptance Criteria

- Issue `#442` criteria pass: stdio MCP servers attach to ACP sessions when `allow_stdio=True`, tools execute end-to-end, and subprocesses exit on session close.
- No shell invocation is used; `ruff`, `mypy`, and `test_service.py` pass with zero warnings.

## Notes & Discoveries

- `MCPClient.call_tool` returns a `CallToolResult` struct rather than a `Mapping`, whereas `discover_mcp_tools` / `_unpack_mcp_tool_result` in `src/py/vertebra/agent/bridges/mcp.py` only unpacks `Mapping` payloads (`MCPStreamableHttpClient` and `StdioMCPTransport` both return `dict[str, Any]`). Passing `transport` (`StdioMCPTransport`) to `discover_mcp_tools` while owning `mcp_client = MCPClient(transport)` inside `_OwnedDiscoveredMCP` keeps tool output unpacking consistent with HTTP MCP servers and preserves subprocess teardown via `mcp_client.aclose()`.
- `server.env` supports both flat `{key: value}` mappings and ACP `EnvVariable` `{name, value}` objects when flattened into `StdioServerConfig.env`.
- `make lint` was not run globally because it runs auto-fixers across files concurrently edited by other `ch02` workers; read-only `ruff check`, `ruff format --check`, `mypy`, `pyright`, and `pytest` passed on `src/py/vertebra/agent/acp/service.py` and `src/py/tests/unit/agent/acp/test_service.py`.
