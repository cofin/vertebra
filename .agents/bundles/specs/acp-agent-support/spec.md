---
type: Spec
flow_id: acp-agent-support
title: "Agent Client Protocol (ACP) Support & Unified CLI Entry Points"
description: "Add native Agent Client Protocol (protocolVersion: 1) server, WebSocket mount, client, proxy, bridges, TypeScript client, and unified vtb run and vtb ai CLI entry points."
status: stable
state: in_progress
has_chapters: true
chapters:
  - ch01-cli-and-acp-python
  - ch02-ts-client-http-and-docs
current_chapter: ch02-ts-client-http-and-docs
current_task: ch02-ts-client-http-and-docs:t01
planning_quality: standard
planning_degraded_reason: null
plan_revision: 2
plan_commit: d9d180cf
state_revision: 1
last_reviewed_commit: null
created_at: "2026-12-09T22:21:00Z"
tags:
  - acp
  - agent
  - cli
  - websocket
  - typescript
sources:
  - id: src-acp-spec
    resource: https://agentclientprotocol.com/
    title: "Agent Client Protocol v1 Specification"
  - id: src-acp-service
    resource: src/py/vertebra/agent/acp/service.py
    title: "ACPService session lifecycle, mid-turn permissions, and client tools"
  - id: src-acp-routes
    resource: src/py/vertebra/agent/acp/routes.py
    title: "ACPMount ASGI WebSocket mount"
  - id: src-acp-client
    resource: src/py/vertebra/agent/acp/client.py
    title: "ACPClient subprocess and WebSocket client"
  - id: src-agent-runtime
    resource: src/py/vertebra/agent/runtime.py
    title: "AgentRuntime turn execution, extra_tools, and approval_handler hooks"
  - id: src-cli-run
    resource: src/py/vertebra/cli/run.py
    title: "Unified vtb run entry point with HTTP, worker, oneshot, and stdio modes"
  - id: src-ts-client
    resource: src/ts/vertebra-client/src/index.ts
    title: "TypeScript client root exports"
---

# Agent Client Protocol (ACP) Support & Unified CLI Entry Points

<!-- truth: start -->
- Chapter 1 (`ch01-cli-and-acp-python`) is completed and committed on `feat/issues-305-315-naming-perf` (`1b548c13` and `d9d180cf`), delivering unified `vtb run`/`vtb ai` CLI entry points, `AgentServices`, `AgentRuntime` mid-turn approval hooks, and full Python ACP server, ASGI WebSocket mount, client, proxy, stdio bridge, and protocol bridges.
- Chapter 2 (`ch02-ts-client-http-and-docs`) delivers the TypeScript `@vertebra/client` `ACPClient` + bundle sync, optional ACP Streamable HTTP transport profile, and documentation/OKF knowledge updates.
<!-- truth: end -->

## 1. Specification, Context & Provenance

Vertebra exposes MCP `2026-07-28`, WebMCP, and A2A `1.0`. Adding ACP (`protocolVersion: 1`) completes the client-UI and IDE-to-agent layer using native `msgspec.Struct` wire models, Rust `classify_jsonrpc_frame`, `AgentRuntime`, `ConfirmationGate`, `AgentSessionStore`, and `WebSocketSecurityConfig` [^src-acp-spec][^src-acp-service][^src-acp-routes].

## 2. Requirements, Concrete Contracts & Architecture

- **R1 (Unified CLI & Service Registry)**: Consolidate runtime execution under `vtb run APP` (`--worker-only`, `--oneshot-job` + `--payload`, `--stdio`), share `@app_options` and `@server_options`, split `cli/ai/` with `vtb ai bridge` and `vtb ai acp connect`, and register `AgentServices` across all supported frameworks [^src-cli-run].
- **R2 (Python ACP Server, Client, Proxy & Bridges)**: Ship `ACPConnection`, `ACPService`, `ACPMount`, `ACPClient`, `WorkspaceFilesystemHandler`, `ACPProxyMount`, `run_acp_stdio_server`, `run_acp_stdio_bridge`, `agent_to_acp`, `acp_to_tools`, and `acp_to_a2a` with lazy imports and optional `acp = ["websockets>=15.0"]` extra [^src-acp-service][^src-acp-client].
- **R3 (TypeScript `@vertebra/client` ACPClient)**: Provide a browser-ready WebSocket `ACPClient` in `src/ts/vertebra-client/src/acp.ts` supporting `initialize`, session lifecycle, streamed `session/update` callbacks, and `session/request_permission` handlers, exported from `@vertebra/client` and synced into `_js/bundle/` [^src-ts-client].
- **R4 (Optional Streamable HTTP Profile & Docs)**: Support `ACPConfig.enable_http_transport` for HTTP+SSE ACP deployments and document ACP architecture, CLI commands, and limitations in `docs/` and `.agents/bundles/knowledge/`.

### Alternatives Considered

| Option | Module Depth | Locality | Optional Extras | Decision |
| :--- | :--- | :--- | :--- | :--- |
| Native `msgspec.Struct` ACP core with lazy optional `acp = ["websockets>=15.0"]` | High | Isolated under `vertebra/agent/acp/` | 1 (`acp`) | Selected |
| Wrap external Pydantic-based ACP SDK | Low | Pulls Pydantic into core agent runtime | 1 (`acp`) | Rejected — violates zero-Pydantic core and startup budget |
| Keep separate `vtb workers run`, `vtb queues run`, `vtb ai mcp serve` commands | Low | Duplicates app discovery across 4 CLI commands | 0 | Rejected — clean break to unified `vtb run` |

## 3. Documentation & OKF Knowledge Plan

- Update `docs/` and `.agents/bundles/knowledge/domains/agent/` and `knowledge/domains/framework/cli.md` in `ch02-ts-client-http-and-docs:t02`.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Chapter / Task | Verification |
| :--- | :--- | :--- |
| R1, R2 | `ch01-cli-and-acp-python:t01`, `ch01-cli-and-acp-python:t02` | `pytest src/py/tests/unit/agent/acp/ src/py/tests/unit/cli/` (completed in `1b548c13`, `d9d180cf`) |
| R3 | `ch02-ts-client-http-and-docs:t01` | `make ts-test`, `make lint-ts`, `make ts-build` |
| R4 | `ch02-ts-client-http-and-docs:t02` | `pytest src/py/tests/unit/agent/acp/`, `make docs` |

## 5. Implementation Plan

- [x] [1b548c13] ch01-cli-and-acp-python — Python ACP server, client, proxy, bridges, and unified CLI entry points (chapters/ch01-cli-and-acp-python/spec.md)
- [ ] ch02-ts-client-http-and-docs — TypeScript ACPClient, Streamable HTTP profile, and documentation (chapters/ch02-ts-client-http-and-docs/spec.md)

## 6. Current State & Remaining Plan Snapshot

- Active chapter: `ch02-ts-client-http-and-docs` (`t01` ready after `ch04` TypeScript bundle work settles).
