---
type: Research
title: "Agent Client Protocol, MCP Ergonomics, A2UI v1.0, and Google AI Studio Build Integration"
description: "Code-verified seam inventory and standards analysis for Vertebra's standalone MCPServer facade, multi-transport MCPClient, OAuth 2.1 interactive proxy, A2UI v1.0 dual surface builder, Google AI Studio Build export (Python 3.12+ and Node 22), and Gemini Live API WebSocket bridge."
status: stable
tags:
  - research
  - mcp
  - acp
  - a2ui
  - ai-studio
  - oauth
  - gemini-live
created_at: "2026-12-10T01:05:00Z"
sources:
  - id: src-mcp-service
    resource: src/py/vertebra/agent/mcp/service.py
    title: "MCPCore protocol dispatcher and logging/notification hooks"
  - id: src-mcp-registry
    resource: src/py/vertebra/agent/mcp/registry.py
    title: "ToolRegistry, route discovery, completions, and SEP-1865 UI links"
  - id: src-mcp-routes
    resource: src/py/vertebra/agent/mcp/routes.py
    title: "MCPHttpHandler, AsgiMCPApp, WsgiMCPApp, and MCPBindingsConfig"
  - id: src-mcp-auth
    resource: src/py/vertebra/agent/mcp/auth.py
    title: "MCPAuthPolicy, RFC 9728 metadata, and token provider profiles"
  - id: src-mcp-client
    resource: src/py/vertebra/agent/mcp/client.py
    title: "MCPStreamableHttpClient and MRTR continuation loop"
  - id: src-mcp-controllers
    resource: src/py/vertebra/agent/mcp/controllers.py
    title: "Decorators for tools, resources, templates, and prompts"
  - id: src-mcp-models
    resource: src/py/vertebra/agent/mcp/models.py
    title: "MCP wire models, UI extension constants, and MCPConfig"
  - id: src-mcp-webmcp
    resource: src/py/vertebra/agent/mcp/webmcp.py
    title: "Browser WebMCP manifest projection"
  - id: src-agent-plugin
    resource: src/py/vertebra/agent/plugin.py
    title: "AgentPlugin mounting MCP, A2A, ACP, and chat endpoints"
  - id: src-agent-context
    resource: src/py/vertebra/agent/core/context.py
    title: "AgentContext, CallerIdentity, CancellationToken, and ProgressReporter"
  - id: src-agent-schema
    resource: src/py/vertebra/agent/core/schema.py
    title: "Tool, ToolSpec, ToolAnnotations, and SchemaBuilder"
  - id: src-google-provider
    resource: src/py/vertebra/agent/providers/google.py
    title: "Native Rust-streamed GoogleGenAIProvider for GenerateContent and Interactions API"
  - id: src-a2a-service
    resource: src/py/vertebra/agent/a2a/service.py
    title: "A2A 1.0 service, AgentCard, and extension activation"
  - id: src-acp-service
    resource: src/py/vertebra/agent/acp/service.py
    title: "ACPService session lifecycle, mid-turn permissions, and client tools"
  - id: src-fastapi-mcp
    resource: src/py/vertebra/extensions/fastapi/mcp.py
    title: "FastAPI MCP route mount"
  - id: src-starlette-mcp
    resource: src/py/vertebra/extensions/starlette/mcp.py
    title: "Starlette MCP route mount"
  - id: src-cli-ai
    resource: src/py/vertebra/cli/ai/__init__.py
    title: "vtb ai command group for MCP, A2A, ACP, and bridge workflows"
  - id: src-mcp-spec
    resource: https://modelcontextprotocol.io/specification/2026-07-28
    title: "Model Context Protocol 2026-07-28 Specification"
  - id: src-a2ui-spec
    resource: https://a2ui.org/
    title: "A2UI v1.0 Protocol, MCP Extension, and A2A Extension Specifications"
  - id: src-acp-spec
    resource: https://agentclientprotocol.com/
    title: "Agent Client Protocol v1 Specification"
---

# Agent Client Protocol, MCP Ergonomics, A2UI v1.0, and Google AI Studio Build Integration

<!-- truth: start -->
- Vertebra ships dual-era MCP `2026-07-28` and `2025-11-25`, Browser WebMCP, A2A `1.0`, native `GoogleGenAIProvider` (`generate_content` and `interactions`), and ACP `protocolVersion: 1` (server, WebSocket mount, client, proxy, bridges, and unified `vtb run`/`vtb ai` CLI) across six Python frameworks.
- Four correctness defects exist in the current MCP integration seams (`AgentPlugin` omits `mcp_service.aclose` on shutdown, FastAPI/Starlette `mount_mcp_routes` omit HTTP `DELETE`, `AsgiMCPApp`/`WsgiMCPApp` bypass `MCPBindingsConfig`, and HTTP POST `notifications/cancelled` is unregistered on `MCPCore.router`).
- Ergonomic server and client additions cover a standalone `MCPServer` facade, `MCPContext` helpers, composition (`mount`, `as_proxy`, `from_openapi`, transforms, tags), and a multi-transport `MCPClient` (`InMemory`, `Stdio`, full `StreamableHTTP`, `mcpServers`).
- Studio and auth additions cover interactive `OAuthProxy` (DCR/CIMD/PKCE), an A2UI v1.0 dual `Surface` builder, `vtb ai export aistudio` (Python 3.12+ and Node 22), and a `GeminiLiveBridge` WebSocket mount.
<!-- truth: end -->

## 1. Verified Codebase Seams & Correctness Findings

Vertebra's agent harness already provides Rust JSON-RPC frame classification, FNV-1a ETag digest caching, native HTTP/3 and WebSocket ingress, `msgspec.Struct` wire models, and multi-framework adapters [^src-mcp-service][^src-mcp-routes][^src-agent-plugin].

Four localized defects were verified directly in the current codebase:

| Defect | Location | Impact |
| :--- | :--- | :--- |
| Shutdown hook omitted for `mcp_service` | `src/py/vertebra/agent/plugin.py::AgentPlugin` | `a2a_service.aclose` and `acp_service.aclose` register on shutdown, but `mcp_service.aclose` is omitted, leaking open SSE streams or task stores on exit. |
| Missing `DELETE` method in ASGI extensions | `src/py/vertebra/extensions/fastapi/mcp.py::mount_mcp_routes`, `src/py/vertebra/extensions/starlette/mcp.py::mount_mcp_routes` | `2025-11-25` stateful session teardown (`DELETE /mcp`) returns `405 Method Not Allowed` on FastAPI and Starlette mounts. |
| `MCPBindingsConfig` bypassed on ASGI/WSGI mounts | `src/py/vertebra/agent/mcp/routes.py::AsgiMCPApp`, `WsgiMCPApp` | `MCPAuthPolicy` (RFC 9728 / `WWW-Authenticate`) and `MCPServerCard` apply only to native Vertebra and Litestar mounts, not FastAPI, Starlette, Flask, or Django. |
| Missing HTTP `notifications/cancelled` handler | `src/py/vertebra/agent/mcp/_core/lifecycle.py` | Only stdio transports cancel in-flight JSON-RPC requests on `notifications/cancelled`; Streamable HTTP POST cancellation notifications are ignored. |

## 2. MCP Ergonomics, Composition, Client, and Auth Seams

| Area | Current Seam | Target Addition |
| :--- | :--- | :--- |
| Standalone Server Facade | Callers assemble `ToolRegistry`, `MCPConfig`, `MCPCore`, and `MCPHttpHandler` manually [^src-mcp-registry][^src-mcp-service] | `MCPServer("name", version=..., lifespan=...)` with `@mcp.tool`, `@mcp.resource`, `@mcp.prompt` (signature-inferred `PromptArgument`), `@mcp.completion`, optional `sync_to_thread`, and `mcp.run(transport=...)` plus direct mounting on `AgentPlugin`. |
| Context Back-Channel Helpers | `AgentContext` exposes raw `progress_reporter`, `cancellation_token`, and `metadata` [^src-agent-context] | `MCPContext(AgentContext)` providing `ctx.debug/info/notice/warning/error`, `ctx.report_progress`, `ctx.read_resource`, `ctx.elicit` (form + URL), `ctx.sample` (with tools), `ctx.list_roots`, `ctx.get_state/set_state`, `ctx.lifespan`, and declarative MRTR resolvers. |
| Composition & Transforms | Flat `ToolRegistry` with no sub-server mount, proxy, OpenAPI importer, tags, or removal [^src-mcp-registry] | `mcp.mount(sub, namespace=...)`, `MCPServer.as_proxy(target)`, `MCPServer.from_openapi(spec, base_url=...)`, `ToolTransform`, `NamespaceTransform`, `ResourcesAsTools`, `PromptsAsTools`, `tags`, `unregister_*`, and `enable`/`disable`. |
| Bidirectional Middleware | `GuardChain` and request-phase `InterceptorsBinding` only [^src-mcp-service] | `MCPMiddleware` (`on_message`, `on_call_tool`, `on_list_tools`, `on_read_resource`, `on_get_prompt` with `call_next`) plus `ResponseLimitingMiddleware` and `ResponseCachingMiddleware`. |
| Multi-Transport `MCPClient` | `MCPStreamableHttpClient` is HTTP-only, returns raw dicts, and handles MRTR only [^src-mcp-client] | Unified `MCPClient(target)` supporting `InMemoryMCPTransport(server)` (zero-network test client), `StdioMCPTransport`, full `MCPStreamableHttpClient` (`list_resource_templates`, `subscribe/unsubscribe`, `complete`, `ping`, `subscriptions_listen`, bidirectional `2025-11-25` server requests + background GET SSE), `mcpServers` config aggregation, and typed `msgspec.Struct` results with `.decode(...)`. |
| Interactive OAuth 2.1 | `MCPAuthPolicy` covers RFC 9728, RFC 8414, M2M `client_credentials`, and RFC 8693 ID-JAG [^src-mcp-auth] | `OAuthProxy` and `OIDCProxy` (DCR RFC 7591, CIMD, PKCE S256, redirect/SSRF allowlists), RFC 7662 opaque token introspection, per-tool incremental scope step-up challenges, and client Auth Code + PKCE token provider. |
| Model & CLI Polish | `ToolSpec` and `PromptEntry` omit `icons`; CLI lacks remote inspect/call/install/validate [^src-agent-schema][^src-mcp-models][^src-cli-ai] | Add `icons` on `ToolSpec` and `title`/`icons`/`meta` on `PromptEntry`; add `vtb ai mcp validate`, `inspect`, `call`, and `install`. |

## 3. A2UI v1.0, Google AI Studio Build, and Gemini Live API

### A2UI v1.0 Coexisting with SEP-1865 MCP Apps
- **MCP extension (`org.a2ui/ui`)**: Publish reusable declarative layouts at `a2ui://` resources (`mimeType: "application/a2ui+json"`) carrying v1.0 messages (`createSurface`, `updateComponents`, `updateDataModel`, `deleteSurface`), link tools via `_meta["org.a2ui/ui"]` without clobbering `_meta.ui`, negotiate `rendererCapabilities`, extract `rendererDataModel`, and guard reserved app-only tools (`a2ui_action`, `a2ui_error`, `a2ui_call_function`, `a2ui_function_response`) [^src-a2ui-spec][^src-mcp-models].
- **A2A extension (`https://a2ui.org/a2a-extension/a2ui/v1.0`)**: Advertise catalog capabilities in `AgentCard.capabilities.extensions` and emit `application/a2ui+json` `DataPart` items alongside `a2uiRendererCapabilities` / `a2uiRendererDataModel` metadata [^src-a2a-service][^src-a2ui-spec].
- **Native `msgspec` Dual Surface Builder**: Define `Surface` trees in Python using `msgspec.Struct` primitives (`Card`, `Row`, `Column`, `Text`, `Metric`, `Table`, `Form`, `Button`, `Tabs`) that project simultaneously to A2UI v1.0 JSON envelopes and self-contained SEP-1865 `ui://` HTML fallback resources.

### Google AI Studio Build Export (`vtb ai export aistudio`)
Google AI Studio Build runs web and Python containers behind a proxy fixed to `0.0.0.0:3000`. It reads `metadata.json` (`name`, `description`, `requestFramePermissions`, `majorCapabilities: ["MAJOR_CAPABILITY_SERVER_SIDE_GEMINI_API"]`). It requires `.env.example` secret declarations with zero custom API-key UI forms.

`vtb ai export aistudio` will support both runtime targets:

1. **Native Python 3.12+ (`--runtime python`)**: Prepares a standalone Vertebra workspace (`app.py`, `requirements.txt`, `metadata.json`, `.env.example`, `static/index.html`, zero npm dependencies). It binds `0.0.0.0:3000` in under `100ms` (inside the `1.5s` runner threshold). The server handles `/`, `/api/*`, `/mcp`, `/acp`, and `/.well-known/*` directly with `GoogleGenAIProvider` wired to `GEMINI_API_KEY` [^src-google-provider].
2. **Companion Node 22 Web App (`--runtime web`)**: Generates a Node 22 + React + Vite + Tailwind (`@import "tailwindcss";`) port-3000 project (directory or `.zip`, GitHub-import-ready). Server-side `/api/*` routes proxy `@google/genai` Interactions API remote `mcp_server`, `/api/acp` WebSocket, and `/api/mcp` Streamable HTTP. The frontend integrates `@vertebra/client` (`ACPClient`, A2UI v1.0, WebMCP) plus schema-derived mock fixtures for immediate preview before setting `VERTEBRA_URL`.

### Gemini Live API WebSocket Bridge (`GeminiLiveBridge`)
Vertebra's native Rust WebSocket ingress and `GoogleGenAIProvider` provide a clean seam for a server-side `GeminiLiveBridge` ASGI mount (`/agent/live`). It relays browser audio and video frames to Gemini Live API while keeping `GEMINI_API_KEY` or Vertex ADC credentials server-side. Upstream `toolCall` events dispatch through `ToolRegistry`, `AgentRuntime`, and `ConfirmationGate` [^src-google-provider][^src-acp-service].
