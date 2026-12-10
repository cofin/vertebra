---
type: Spec
flow_id: mcp-parity-a2ui-aistudio
title: "MCP Ergonomics, Composition, Multi-Transport Client, A2UI v1.0 & AI Studio Integration"
description: "Deliver standalone MCPServer facade, MCPContext back-channel helpers, bidirectional MCPMiddleware, composition and OpenAPI import, unified multi-transport MCPClient, OAuthProxy, A2UI v1.0 dual Surface builder, Google AI Studio Build export (Python 3.12+ and Node 22), and Gemini Live API WebSocket bridge."
status: stable
state: planned
has_chapters: true
chapters:
  - ch01-mcp-server-context-and-fixes
  - ch02-composition-client-and-oauth-proxy
  - ch03-a2ui-and-aistudio-export
  - ch04-gemini-live-bridge-and-docs
current_chapter: ch01-mcp-server-context-and-fixes
current_task: ch01-mcp-server-context-and-fixes:t01
planning_quality: standard
planning_degraded_reason: null
plan_revision: 1
plan_commit: d9d180cf
state_revision: 1
last_reviewed_commit: null
created_at: "2026-12-10T01:10:00Z"
tags:
  - mcp
  - oauth
  - a2ui
  - ai-studio
  - gemini-live
  - cli
sources:
  - id: src-research
    resource: .agents/bundles/research/aistudio-a2ui-and-mcp-dx_20261210.md
    title: "Agent Client Protocol, MCP Ergonomics, A2UI v1.0, and Google AI Studio Build Integration Research"
  - id: src-mcp-service
    resource: src/py/vertebra/agent/mcp/service.py
    title: "MCPCore dispatcher"
  - id: src-mcp-registry
    resource: src/py/vertebra/agent/mcp/registry.py
    title: "ToolRegistry and UI binding"
  - id: src-mcp-routes
    resource: src/py/vertebra/agent/mcp/routes.py
    title: "MCPHttpHandler, AsgiMCPApp, and WsgiMCPApp"
  - id: src-mcp-auth
    resource: src/py/vertebra/agent/mcp/auth.py
    title: "MCPAuthPolicy and OAuth metadata"
  - id: src-mcp-client
    resource: src/py/vertebra/agent/mcp/client.py
    title: "MCPStreamableHttpClient"
  - id: src-agent-plugin
    resource: src/py/vertebra/agent/plugin.py
    title: "AgentPlugin"
  - id: src-google-provider
    resource: src/py/vertebra/agent/providers/google.py
    title: "GoogleGenAIProvider"
---

# MCP Ergonomics, Composition, Multi-Transport Client, A2UI v1.0 & AI Studio Integration

<!-- truth: start -->
- Closes the four verified MCP integration defects (`AgentPlugin` shutdown hook, FastAPI/Starlette HTTP `DELETE`, `AsgiMCPApp`/`WsgiMCPApp` `MCPBindingsConfig`, and HTTP POST `notifications/cancelled`) and adds a standalone `MCPServer` facade, `MCPContext` helpers, and bidirectional `MCPMiddleware`.
- Adds zero-boilerplate composition (`mcp.mount`, `MCPServer.as_proxy`, `MCPServer.from_openapi`, transforms, tags), a unified multi-transport `MCPClient` (`InMemory`, `Stdio`, full `StreamableHTTP`, `mcpServers` config, typed `msgspec.Struct` results), interactive `OAuthProxy`/`OIDCProxy`, and `vtb ai mcp` CLI commands.
- Adds A2UI v1.0 MCP (`org.a2ui/ui`) and A2A (`https://a2ui.org/a2a-extension/a2ui/v1.0`) extensions coexisting with SEP-1865 `ui://` MCP Apps via a native `msgspec` dual `Surface` builder, TypeScript `@vertebra/client` A2UI renderer, `vtb ai export aistudio` targeting both Python 3.12+ (`--runtime python`) and Node 22 (`--runtime web`), and `GeminiLiveBridge`.
<!-- truth: end -->

## 1. Specification, Context & Provenance

Vertebra already owns the low-level MCP `2026-07-28` and `2025-11-25` engine, Rust JSON-RPC frame classification, Rust FNV-1a ETag digest caching, `GoogleGenAIProvider`, WebMCP, A2A `1.0`, and ACP `protocolVersion: 1`. This spec layers an ergonomic `MCPServer`, multi-transport `MCPClient`, interactive `OAuthProxy`, and A2UI v1.0 generative UI onto those verified seams. It also adds Google AI Studio Build export (for Python 3.12+ and Node 22) plus a real-time Gemini Live API bridge [^src-research].

## 2. Requirements, Concrete Contracts & Architecture

- **R1 (Correctness & Server Ergonomics)**: Fix all four verified MCP defects. Ship standalone `MCPServer("name", lifespan=...)` with `@mcp.tool`, `@mcp.resource`, signature-inferred `@mcp.prompt`, and `@mcp.completion`. Add `ToolSpec.icons`, `PromptEntry` metadata, `MCPContext` back-channel helpers with declarative MRTR resolvers, and bidirectional `MCPMiddleware`.
- **R2 (Composition, Unified Client, OAuthProxy & CLI)**: Ship `mcp.mount(..., namespace=...)`, `MCPServer.as_proxy()`, `MCPServer.from_openapi()`, `ComponentTransform`, tags, and dynamic enable/disable. Add unified `MCPClient` (`InMemory`, `Stdio`, full `StreamableHTTP` with bidirectional session callbacks and GET SSE, `mcpServers` config, typed `msgspec.Struct` results). Add `OAuthProxy`/`OIDCProxy` (DCR/CIMD/PKCE S256, RFC 7662, SEP-835 step-up) and `vtb ai mcp validate/inspect/call/install`.
- **R3 (A2UI v1.0 & Google AI Studio Build Export)**: Ship A2UI v1.0 MCP and A2A extensions coexisting with SEP-1865 `ui://` apps, native `msgspec` dual `Surface` builder, and a TypeScript `@vertebra/client` A2UI renderer. Ship `vtb ai export aistudio` supporting `--runtime python` (Python 3.12+ `app.py`, `requirements.txt`, `metadata.json`, `<100ms` port-3000 bind) and `--runtime web` (Node 22 React/Vite/Tailwind port-3000 companion with Interactions API `mcp_server`, `@vertebra/client`, and schema-derived mock fixtures).
- **R4 (Gemini Live Bridge & Documentation)**: Ship `GeminiLiveBridge` ASGI WebSocket mount (`/agent/live`) dispatching `gemini-4-live` tool calls into `ToolRegistry`, `AgentRuntime`, and `ConfirmationGate`. Update docs and OKF knowledge chapters.

### Alternatives Considered

| Option | Module Depth | Locality | Optional Extras | Decision |
| :--- | :--- | :--- | :--- | :--- |
| Native `msgspec.Struct` facade, dual `Surface` builder, and lazy optional extras (`[oauth]` for PyJWT/cryptography, existing `[acp]` for `websockets`) | High | Clean cohesive modules under `agent/mcp/`, `agent/ui/`, `agent/live/`, `cli/ai/` | 1 new (`oauth`) | Selected |
| Wrap external Pydantic-based MCP/UI SDKs | Low | Pulls Pydantic into hot-path tool and UI serialization | 2+ | Rejected — breaks zero-Pydantic core and startup budget |
| Export Node 22 AI Studio Build templates only | Medium | Misses native Python 3.12+ AI Studio `pythonRuntime` readiness | 0 | Rejected — support both `--runtime python` and `--runtime web` |

## 3. Documentation & OKF Knowledge Plan

- Update `docs/` and `.agents/bundles/knowledge/domains/agent/` and `knowledge/domains/framework/cli.md` in `ch04-gemini-live-bridge-and-docs:t02`.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Chapter | Verification |
| :--- | :--- | :--- |
| R1 | `ch01-mcp-server-context-and-fixes` | `pytest src/py/tests/unit/agent/mcp/ src/py/tests/unit/agent/test_plugin.py`, `make lint-py` |
| R2 | `ch02-composition-client-and-oauth-proxy` | `pytest src/py/tests/unit/agent/mcp/ src/py/tests/unit/cli/`, `make lint-py` |
| R3 | `ch03-a2ui-and-aistudio-export` | `pytest src/py/tests/unit/agent/ src/py/tests/unit/cli/`, `make ts-test`, `make lint-ts` |
| R4 | `ch04-gemini-live-bridge-and-docs` | `pytest src/py/tests/unit/agent/`, `make docs` |

## 5. Implementation Plan

- [ ] ch01-mcp-server-context-and-fixes — MCP defect fixes, MCPServer facade, MCPContext helpers, and MCPMiddleware (chapters/ch01-mcp-server-context-and-fixes/spec.md)
- [ ] ch02-composition-client-and-oauth-proxy — Composition, OpenAPI import, multi-transport MCPClient, OAuthProxy, and CLI tools (chapters/ch02-composition-client-and-oauth-proxy/spec.md)
- [ ] ch03-a2ui-and-aistudio-export — A2UI v1.0 dual Surface builder, TypeScript renderer, and AI Studio Build export (chapters/ch03-a2ui-and-aistudio-export/spec.md)
- [ ] ch04-gemini-live-bridge-and-docs — Gemini Live API WebSocket bridge, CLI docs, and OKF knowledge chapters (chapters/ch04-gemini-live-bridge-and-docs/spec.md)

## 6. Current State & Remaining Plan Snapshot

- Active chapter: `ch01-mcp-server-context-and-fixes` (`t01` ready).
