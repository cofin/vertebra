---
type: Concept
title: "Agentic Harness, MCP 2026-07-28 & A2A 1.0 Protocols"
description: "Stateless MCP 2026-07-28 and session Streamable HTTP/SSE/Stdio harness, skills and SEP-1865 MCP Apps UI extensions, A2A 1.0 AgentCards, DAG/PlanTree workflows, and IAP/OIDC identity."
status: stable
tags:
  - domains
  - agent
  - mcp
  - a2a
  - webmcp
  - workflow
  - telemetry
generated:
  by: flow/0.26.0
  at: "2026-12-12T01:56:52Z"
verified:
  - by: agent:bb-executor
    at: "2026-12-23T01:38:00Z"
    commit: "ff41021a5"
  - by: agent:bb-executor
    at: "2026-12-18T17:50:00Z"
    commit: "86a84d91b"
  - by: agent:bb-executor
    at: "2026-12-18T04:20:00Z"
    commit: 59bad1dcc
  - by: agent:flow-docs
    at: '2026-12-13T15:48:03Z'
    commit: 30416beb
  - by: agent:flow-learn
    at: "2026-12-12T01:56:52Z"
    commit: 565e5a797
  - by: agent:flow-learn
    at: "2026-12-10T22:36:00Z"
    commit: 045964f1
  - by: agent:flow-executor
    at: "2026-11-29T05:45:00Z"
    commit: ba0cc261
  - by: agent:flow-executor
    at: "2026-11-29T05:30:00Z"
    commit: 1e87eea3
  - by: agent:flow-executor
    at: "2026-11-29T04:49:28Z"
    commit: dd43135e
  - by: agent:codex
    at: '2026-11-29T02:53:38.051053+00:00'
    commit: 4a66a64f
  - by: agent:flow-executor
    at: "2026-11-28T23:58:12.066942+00:00"
    commit: b826815c
  - by: agent:flow-executor
    at: "2026-11-28T22:19:24.251594+00:00"
    commit: 7ab011a7
  - by: agent:flow-executor
    at: "2026-11-28T21:29:22.237284+00:00"
    commit: 1c16948b
  - by: agent:flow-executor
    at: "2026-11-28T20:17:00Z"
    commit: 11f8d8dfe9981ea14112bfa8120f96843bdc28a1
  - by: agent:flow-setup
    at: "2026-11-27T22:10:00Z"
    commit: f3b624a2
  - by: agent:flow-executor
    at: "2026-11-19T04:32:00Z"
    commit: 6f76f8a7
  - by: agent:flow-executor
    at: "2026-11-17T05:50:00Z"
    commit: 5a833832
  - by: agent:flow-executor
    at: "2026-11-13T20:35:00Z"
    commit: 54a5103d
  - by: agent:flow-setup
    at: "2026-11-12T23:30:00Z"
    commit: 18baadcd
sources:
  - id: peer-validation
    resource: repo:src/py/vertebra/agent/core/validation.py::is_disallowed_ip
    title: Shared address policy
  - id: auth-common
    resource: repo:src/py/vertebra/framework/auth/_common.py
    title: Authentication utilities
  - id: rpc-envelope
    resource: repo:src/py/vertebra/agent/core/jsonrpc.py::_RawJSONRPCEnvelope
    title: Deferred JSON-RPC decoding
  - id: a2a-shared
    resource: repo:src/py/vertebra/agent/a2a/service/shared.py
    title: A2A response conversion
  - id: mcp-client
    resource: repo:src/py/vertebra/agent/mcp/client/facade.py::MCPClient
    title: "Unified multi-transport MCPClient and typed CallToolResult"
  - id: mcp-transports
    resource: repo:src/py/vertebra/agent/mcp/transports/multi.py::MultiServerMCPTransport
    title: "In-memory, stdio, and mcpServers aggregate MCP transports"
  - id: mcp-host-mounts
    resource: repo:src/py/vertebra/extensions/fastapi/mcp.py::mount_mcp_routes
    title: "FastAPI and Starlette MCP route mounts"
  - id: a2a-grpc-routes
    resource: repo:src/py/vertebra/agent/a2a/grpc_routes.py::mount_a2a_grpc
    title: A2A gRPC on the native ingress
  - id: native-a2a-bindings
    resource: repo:src/py/vertebra/agent/a2a/routes.py
    title: Native A2A HTTP and SSE bindings
  - id: a2a-sdk-binding
    resource: repo:src/py/vertebra/agent/a2a/sdk.py
    title: Shared A2A Protobuf handler
  - id: a2a-v03-compat
    resource: repo:src/py/vertebra/agent/a2a/_v03_compat.py::V03CompatDispatcher
    title: Circular-import-safe a2a.compat.v0_3 JSON-RPC and HTTP+JSON dispatcher
  - id: a2a-wire
    resource: repo:src/py/vertebra/agent/a2a/wire.py
    title: ProtoJSON wire structs for A2A 1.0 JSON bindings
  - id: a2a-tasks
    resource: repo:src/py/vertebra/agent/a2a/tasks.py
    title: Indexed A2A task store and listeners
  - id: workflow-checkpoint-store
    resource: repo:src/py/vertebra/agent/workflow_store.py
    title: Revisioned owner-scoped workflow checkpoints on the native SQLite client
  - id: agent-runtime
    resource: repo:src/py/vertebra/agent/runtime/core.py
    title: Shared agent turn runner and model replay
  - id: agent-confirmation
    resource: repo:src/py/vertebra/agent/confirmation.py::AsyncConfirmationGate
    title: Single-use caller- and argument-bound tool confirmation gates
  - id: agent-chat-controller
    resource: repo:src/py/vertebra/agent/controller.py
    title: Chat entry points, session persistence, and background stream replay
  - id: agent-context
    resource: repo:src/py/vertebra/agent/core/context.py::AgentContext
    title: Trusted context construction, independent forks, and binding restoration
  - id: agent-identity
    resource: repo:src/py/vertebra/agent/core/identity.py::IapIdentitySource
    title: IAP ES256, mTLS CIDR, and callable identity sources
  - id: mcp-sse
    resource: repo:src/py/vertebra/agent/core/sse_cache.py::CacheSseStreamBroker
    title: SSE replay broker with per-frame SyncCacheStore slots
  - id: mcp-tasks
    resource: repo:src/py/vertebra/agent/mcp/tasks.py::MCPTaskStore
    title: Exact-owner async task store, deadline-heap expiry, QueueService dispatch, and CacheMCPTaskStore
  - id: mcp-cache-index
    resource: repo:src/py/vertebra/agent/mcp/_cache_index.py::CacheSlotIndex
    title: Time-bucketed member index and leased revision claims over AsyncCacheStore
  - id: mcp-catalog-pages
    resource: repo:src/py/vertebra/agent/mcp/catalog_pages.py::CatalogPageCache
    title: Bounded cache of encoded MCP list-result pages and owner-scoped ETags
  - id: mcp-sessions
    resource: repo:src/py/vertebra/agent/mcp/sessions.py::MCPSessionStore
    title: Owner-scoped MCP sessions, subscriptions, and AsyncCacheStore CacheMCPSessionStore
  - id: agent-plugin
    resource: repo:src/py/vertebra/agent/plugin.py::AgentPlugin
    title: Native and framework MCP/A2A mounting with SkillCatalog and UI validation
  - id: src-typing-public-py
    resource: repo:src/py/vertebra/typing.py
    title: Public neutral ToolProvider and ToolPolicyError exports
  - id: src-db-tools-py
    resource: repo:src/py/vertebra/db/adapters/bigquery/tools.py
    title: Adapter-owned BigQuery and Spanner ToolProvider policies
  - id: src-agent-core-schema-py
    resource: repo:src/py/vertebra/agent/core/schema.py
    title: Single-pass Tool.authorize/Tool.call and SchemaBuilder compilation
  - id: src-agent-tools-init-py
    resource: repo:src/py/vertebra/agent/tools/__init__.py
    title: Generic provider adaptation and caller-bound confirmation
  - id: src-agent-mcp-models-py
    resource: repo:src/py/vertebra/agent/mcp/models.py
    title: SUPPORTED_PROTOCOL_VERSIONS, UI/skills constants, and MCPHttpResponse
  - id: src-agent-mcp-registry-py
    resource: repo:src/py/vertebra/agent/mcp/registry/core.py
    title: ToolRegistry capability catalog and UI link validation
  - id: src-agent-mcp-webmcp-py
    resource: repo:src/py/vertebra/agent/mcp/webmcp.py
    title: WebMCP manifest builder and app-only tool filtering
  - id: src-agent-mcp-service-py
    resource: repo:src/py/vertebra/agent/mcp/service.py
    title: Dual-mode MCPCore engine composing mcp/_core mixin handlers
  - id: src-agent-mcp-core-http-py
    resource: repo:src/py/vertebra/agent/mcp/_core/http.py
    title: MCPCore HTTP, version, header, and early-rejection handlers
  - id: src-agent-mcp-routes-py
    resource: repo:src/py/vertebra/agent/mcp/routes.py
    title: AsgiMCPApp, WsgiMCPApp, and .well-known/mcp.json handlers
  - id: src-agent-mcp-stdio-py
    resource: repo:src/py/vertebra/agent/mcp/stdio.py
    title: Incremental cancellable stdio server with session relay
  - id: src-agent-mcp-stdio-bridge-py
    resource: repo:src/py/vertebra/agent/mcp/stdio_bridge.py
    title: Dual-mode stdio-to-HTTP bridge, GET SSE relay, and OidcTokenSource
  - id: src-agent-mcp-skills-py
    resource: repo:src/py/vertebra/agent/mcp/skills.py
    title: SkillCatalog progressive disclosure and skill:// resource resolution
  - id: src-agent-a2a-service-py
    resource: repo:src/py/vertebra/agent/a2a/service/core.py
    title: A2A 1.0 AgentCard JWS signing, dynamic URLs, and task lifecycle
  - id: src-agent-a2a-config-py
    resource: repo:src/py/vertebra/agent/a2a/config.py::A2AConfig
    title: A2A service configuration
  - id: src-agent-a2a-push-py
    resource: repo:src/py/vertebra/agent/a2a/push.py::PushNotificationDispatcher
    title: Background A2A webhook delivery with DNS validation and address policy
  - id: src-agent-a2a-task-cache-py
    resource: repo:src/py/vertebra/agent/a2a/task_cache.py::CacheA2ATaskStore
    title: SyncCacheStore-backed A2A task store
  - id: a2a-policy
    resource: repo:src/py/vertebra/agent/a2a/policy.py::FileUriPolicy
    title: Fail-closed external file URI policy for A2A messages and artifacts
  - id: a2a-interactions
    resource: repo:src/py/vertebra/agent/a2a/interactions.py::InteractionsAPITransport
    title: A2A 1.0 transport backed by Gemini Interactions API
  - id: bridges-a2a
    resource: repo:src/py/vertebra/agent/bridges/a2a.py::a2a_to_tools
    title: A2A to callable Tool and agent bridge helpers
  - id: a2a-client
    resource: repo:src/py/vertebra/agent/bridges/a2a.py::A2AClient
    title: Pure-Vertebra outbound A2A 0.3/1.0 JSON-RPC and HTTP+JSON client
  - id: bridges-mcp
    resource: repo:src/py/vertebra/agent/bridges/mcp.py::workflow_to_mcp
    title: Single-tool agent_to_mcp and workflow_to_mcp MCP bridges
  - id: src-agent-workflow-py
    resource: repo:src/py/vertebra/agent/workflow/__init__.py
    title: Workflow, Edge, ClassifierNode, WorkflowEngine, and WorkflowLiveState graph orchestration
  - id: src-agent-planning-py
    resource: repo:src/py/vertebra/agent/planning.py
    title: Hierarchical PlanTree, PlanNode, and PlanNodeStatus goal decomposition
  - id: src-agent-agents-py
    resource: repo:src/py/vertebra/agent/agents.py
    title: Agent, AgentGroup, and AgentMessage multi-agent transfer primitives
  - id: src-vertebra-py-src-agent-rs
    resource: repo:src/rs/vertebra-py/src/agent.rs
    title: Rust JSON-RPC classification and SchemaDigestCache fastpaths
  - id: src-vertebra-http-src-discovery-rs
    resource: repo:src/rs/vertebra-http/src/discovery.rs
    title: Rust WellKnownDiscoveryCache discovery document cache
  - id: src-agent-acp-routes-py
    resource: repo:src/py/vertebra/agent/acp/routes.py
    title: ACPMount WebSocket and optional Streamable HTTP handler
  - id: src-agent-mcp-server-py
    resource: repo:src/py/vertebra/agent/mcp/server.py
    title: Standalone MCPServer facade, composition, proxy, and OpenAPI import
  - id: src-agent-mcp-oauth-proxy-py
    resource: repo:src/py/vertebra/agent/mcp/oauth_proxy/proxy.py
    title: OAuthProxy, OIDCProxy, RFC 7662 introspection, and PKCE provider
  - id: src-agent-ui-builder-py
    resource: repo:src/py/vertebra/agent/ui/builder.py
    title: A2UI v1.0 dual Surface builder and SEP-1865 HTML fallback
  - id: src-agent-aistudio-py
    resource: repo:src/py/vertebra/agent/aistudio/exporter.py
    title: Google AI Studio Build exporter for Python 3.12+ and Node 22 runtimes
  - id: src-agent-live-gemini-py
    resource: repo:src/py/vertebra/agent/live/gemini.py
    title: GeminiLiveBridge ASGI WebSocket mount and server-side tool dispatch
---

# Agentic Harness, MCP 2026-07-28 & A2A 1.0 Protocols

<!-- truth: start -->
- `ToolSpec` and `ToolAnnotations` compile JSON Schemas once via `typing.get_type_hints` -> `msgspec.defstruct`; `Tool.authorize` runs guards once (`-32004`/`-32005`) before `Tool.call`, and `AsyncConfirmationGate.consume_call_approval` enforces pending-only expiring single-use owner/argument-bound tickets (`-32003`) [^agent-confirmation].
- `MCPCore` negotiates `SUPPORTED_PROTOCOL_VERSIONS = ("2026-07-28", "2025-11-25", "2025-06-18", "2025-03-26")` (`-32022` for unsupported versions and `-32020` for mismatched header/body versions), advertises `completions` (`completion/complete` via `ToolRegistry.get_completion`), validates `Mcp-Method`/`Mcp-Name`/`Mcp-Param-*` (`-32020`), and gates `SESSION_ONLY_METHODS` (`initialize`, `ping`, `logging/setLevel`, `resources/subscribe`, `resources/unsubscribe`; `tasks/result` removed) to session revisions [^src-agent-mcp-service-py] [^src-agent-mcp-core-http-py] [^mcp-sessions].
- MCP distributed state uses the configured cache stores. A2A 1.0.1 requires an injected atomic store for shared deployments; the cache-backed task store serves the 0.3 endpoint. [^mcp-sessions] [^mcp-tasks] [^src-agent-a2a-service-py] [^src-agent-a2a-task-cache-py]
- Native `MCPCore` registers gated Skills, Apps and other MCP bindings. `litestar-mcp` 0.22.0 or later may own its configured endpoint and enforce its own guard and DI policy. The public descriptor reflects the filtered catalog for the owning endpoint. [^agent-plugin] [^src-agent-mcp-routes-py].
- `run_stdio_server` dispatches incrementally with `notifications/cancelled` cancellation via `vtb run APP --stdio`; `run_stdio_http_bridge` supports dual-mode SSE + `OidcTokenSource` (`AsyncGcpIdTokenCache`, `401` retry) via `vtb ai bridge`; `IapIdentitySource` verifies ES256 `x-goog-iap-jwt-assertion` JWTs and `BearerJWTGuard` delegates to `JWKSVerifier` [^src-agent-mcp-stdio-py] [^src-agent-mcp-stdio-bridge-py] [^agent-identity].
- `MCPServer` layers standalone ergonomics (`@mcp.tool`/`@mcp.resource`/`@mcp.prompt`/`@mcp.completion`, `MCPContext`, declarative `Elicit`, bidirectional `MCPMiddleware`, `mount`/`as_proxy`/`from_openapi`, `ComponentTransform`, unified multi-transport `MCPClient`, and `OAuthProxy`/`OIDCProxy` with SEP-835 step-up) directly onto `MCPCore` and `ToolRegistry` [^src-agent-mcp-server-py] [^src-agent-mcp-oauth-proxy-py].
- ACP (`protocolVersion: 1`, `ACPMount` WebSocket + opt-in `enable_http_transport` Streamable HTTP + `@vertebra/client/acp`), A2UI v1.0 (`org.a2ui/ui` + A2A extension + native `msgspec` dual `Surface` builder + TS `A2UISurfaceStore`), `export_aistudio_app` (`--runtime python|web`), and `GeminiLiveBridge` (`/agent/live`) extend the harness without Pydantic dependencies [^src-agent-acp-routes-py] [^src-agent-ui-builder-py] [^src-agent-aistudio-py] [^src-agent-live-gemini-py].
- `A2AService.stream_message` cleans up broker subscriptions in `finally`, `PushNotificationDispatcher.validate_webhook_url` pins DNS-resolved public IPs against SSRF, and the asynchronous `MCPTaskStore` dispatches via `QueueService` and expires records from a deadline heap [^src-agent-a2a-service-py] [^src-agent-a2a-push-py] [^mcp-tasks].
- `MCPCore`, `A2AService`, and `AgentChatController` resolve their SSE broker on first use: a configured broker, else `HubStreamBroker` for a service mounted only on native routes with the hub transport ready, else the Python brokers; Python hosts call `require_python_streams()` [^src-agent-mcp-service-py].
- `MCPClient(target)` picks its transport from the target: in-process `InMemoryMCPTransport` for an `MCPServer`, `MCPCore`, or `MCPHttpHandler`; `StdioMCPTransport` for a `StdioServerConfig` or argv; `MCPStreamableHttpClient` for an `http(s)://` URL (with single-attempt dropped-session recovery); `MultiServerMCPTransport` for an `{"mcpServers": ...}` mapping, whose stdio entries require `allow_stdio=True`; `include_output_schema` sanitizes tool output schemas up to 16,384 characters [^mcp-client] [^mcp-transports].
- Dual-version A2A (`a2a-sdk[signing]>=1.4.1`) serves `0.3.0` and `1.0` concurrently on shared JSON-RPC and `/v1/...` HTTP+JSON routes with zero opt-in flag through `V03CompatDispatcher` (`_v03_compat.py`). It negotiates and echoes `A2A-Version` (`0.3`/`1.0`) plus `A2A-Extensions` and `X-A2A-Extensions` (including CORS and gRPC metadata). It renders dual `0.3.0`/`1.0` Agent Cards with preserved detached JWS signatures and offers opt-in instance-scoped `OpenTelemetryPlugin` via `A2ABindingsConfig(enable_otel_plugin=True)` [^native-a2a-bindings] [^a2a-sdk-binding] [^a2a-v03-compat] [^a2a-grpc-routes].
- `FileUriPolicy` (`PLACEHOLDER` default, `DROP`, `REJECT`, `allow_prefixes`, `allow_all`) and `InteractionsAPITransport` extend A2A alongside outbound `A2AClient` and `a2a_to_tools`. Those bridges auto-detect remote `AgentCard` `0.3`/`1.0` and `JSONRPC`/`HTTP+JSON` endpoints, including HTTP+JSON `0.3.0` `/v1/message:send` and `/v1/message:stream`. `agent_to_mcp(..., mode="catalog" | "tool")` and `workflow_to_mcp` expose agents and workflows as MCP tools with progress notifications. `AgentPluginConfig(bots=..., bot_router=...)` mounts native chat bots, and `CacheWorkflowCheckpointStore` plus `CacheConfirmationStore` share multi-host workflow and approval state [^a2a-policy] [^a2a-interactions] [^bridges-a2a] [^a2a-client] [^bridges-mcp] [^agent-plugin] [^workflow-checkpoint-store] [^agent-confirmation].
- An MCP request does work proportional to the request: the combined schema digest stays current on `put`, and stateless list pages serve encoded bytes with `304` decided first. Skill packages build once per catalog generation, and session and task stores expire lazily and index owners without scans [^src-vertebra-py-src-agent-rs] [^mcp-catalog-pages] [^mcp-cache-index].
- `agent/core/validation.py` centralizes IP classification and DNS resolution for SSRF checks. `framework/auth/_common.py` supplies shared UTC, security epoch and base64url helpers [^peer-validation][^auth-common].
- `agent/core/jsonrpc.py` holds parameters as `msgspec.Raw` until dispatch to a known method. A2A converts model data with `to_json_builtins` [^rpc-envelope][^a2a-shared].
- MCP splits OAuth, transport and tool catalog responsibilities across `agent/mcp/oauth_proxy/`, `client/` and `registry/`. The `agent/a2a/service/` package separates execution, streaming, shared helpers and v0.3 compatibility [^a2a-shared].
<!-- truth: end -->

## 1. Dual-Mode MCP (`MCPCore`, Sessions, SSE, Skills & UI)

`MCPCore` (`vertebra.agent.mcp`) is the MCP service across Python, CLI, and ASGI/WSGI mounts (`AsgiMCPApp`, `WsgiMCPApp`) with unified `MCPHttpResponse.stream` SSE delivery [^src-agent-mcp-service-py] [^src-agent-mcp-models-py] [^src-agent-mcp-routes-py] (residual caveats live in [MCP Implementation Limitations](mcp-limitations.md)).

| Component | Responsibility |
| :--- | :--- |
| [`ToolSpec`, `Tool`, `SchemaBuilder`](../../../../../src/py/vertebra/agent/core/schema.py)[^src-agent-core-schema-py] | Derives input/output schemas without `eval()`; splits `Tool.authorize` (`-32004` permission, `-32005` rate/budget limit) from `Tool.call` (`Tool.invoke` composes both). Default `exposure` excludes `"webmcp"` unless opted in. |
| [`ToolRegistry` & `SkillCatalog`](../../../../../src/py/vertebra/agent/mcp/registry/core.py)[^src-agent-mcp-registry-py] | Canonical protocol-neutral registry across MCP, A2A, WebMCP, and host extensions unifying `ToolProvider`, `@tool`, controllers, completion callbacks (`get_completion`), and route handlers. Validates `ui://` resource links (`validate_ui_links`) and exposes filtered `SKILL.md` resources/prompts under `SKILLS_EXTENSION` [^src-agent-mcp-skills-py]. |
| [`MCPCore` & `MCPSessionStore` / `CacheMCPSessionStore`](../../../../../src/py/vertebra/agent/mcp/service.py) | Composes `agent/mcp/_core/{http,lifecycle,streams,subscriptions,tools,resources,skills,tasks}.py` to validate `Origin`, `Mcp-Method`/`Mcp-Name`/`Mcp-Param-*` (`-32020`), `ETag` `304`, and `SUPPORTED_PROTOCOL_VERSIONS` (`-32022`). Handles `completion/complete`, gates `SESSION_ONLY_METHODS` (`initialize`, `ping`, `logging/setLevel`, `resources/subscribe`, `resources/unsubscribe`), and selects per-process (`MCPSessionStore`, `SseStreamBroker`) or `vertebra.cache`-backed (`CacheMCPSessionStore` over `AsyncCacheStore`, `CacheSseStreamBroker` in `agent/core/sse_cache.py` over `SyncCacheStore`) stores via `MCPConfig(cache_url=...)` [^src-agent-mcp-core-http-py] [^mcp-sessions] [^mcp-sse]. |
| [`AgentPlugin` & WebMCP](../../../../../src/py/vertebra/agent/plugin.py) | Coerces `SkillCatalog` and runs `MCPCore.validate()` at mount across native `App`, Litestar (`litestar-mcp>=0.22.0` with awaitable `ObjectStoreSkillSource` reads), Starlette, FastAPI, Flask, and Django; mounts configured `bots` (`SlackBotAdapter`, `DiscordBotAdapter`, `GoogleChatBotAdapter`) with shared `BotRouter` routes; `build_webmcp_manifest` filters `"webmcp"` tools, omits app-only tools for non-UI clients, and emits `confirmationEndpoint` from `WebMCPConfig.confirmation_endpoint` (JSON `null` when unset) [^src-agent-mcp-webmcp-py]. When `AgentPlugin` builds `MCPCore` from an `MCPConfig` whose `webmcp` is a `WebMCPConfig` without an endpoint, it sets `{agent_base_path}/confirmations/{token}`; a pre-built `MCPServer` keeps its own config [^agent-plugin]. |
| [`run_stdio_server`](../../../../../src/py/vertebra/agent/mcp/stdio.py) & [`run_stdio_http_bridge`](../../../../../src/py/vertebra/agent/mcp/stdio_bridge.py) | Incremental task-group stdio dispatch (`notifications/cancelled`, `notifications/progress` relay, EOF cleanup) wired into `vtb run APP --stdio`; dual-mode HTTP/GET SSE bridge (`Last-Event-ID`, `5` reconnects, EOF `DELETE`) + `OidcTokenSource` (`AsyncGcpIdTokenCache`, `401` single retry) for `vtb ai bridge URL --audience` [^src-agent-mcp-stdio-bridge-py]. |
| [`MCPServer`, `MCPContext`, `MCPMiddleware` & Composition](../../../../../src/py/vertebra/agent/mcp/server.py)[^src-agent-mcp-server-py] | Zero-boilerplate facade over `MCPCore`/`ToolRegistry` with lifespan state, signature-inferred prompts, `MCPContext` helpers (`elicit`, `sample`, `list_roots`, `read_resource`), declarative `Elicit`, zero-overhead-when-empty `MCPMiddleware`, `ComponentTransform`, `mount`/`as_proxy`/`from_openapi`, unified multi-transport `MCPClient`, and `validate_mcp_readiness`. |
| [`OAuthProxy` & `OIDCProxy`](../../../../../src/py/vertebra/agent/mcp/oauth_proxy/proxy.py)[^src-agent-mcp-oauth-proxy-py] | Interactive OAuth 2.1 proxy (DCR RFC 7591, CIMD with SSRF guard, PKCE S256-only), RFC 7662 `IntrospectionTokenVerifier`, client `OAuthPKCETokenProvider`, SEP-835 `403 insufficient_scope` step-up headers, and lazy `vertebra-core[oauth]` (`pyjwt[crypto]`). |
| [`ACP`, `A2UI v1.0`, AI Studio Export & `GeminiLiveBridge`](../../../../../src/py/vertebra/agent/acp/routes.py)[^src-agent-acp-routes-py] | ACP (`protocolVersion: 1`) WebSocket + opt-in Streamable HTTP (`enable_http_transport=True`) + TS `ACPClient`; A2UI v1.0 MCP (`org.a2ui/ui`) and A2A extensions + native `msgspec` dual `Surface` builder emitting A2UI envelopes and XSS-escaped SEP-1865 HTML [^src-agent-ui-builder-py]; `export_aistudio_app` targeting Python 3.12+ and Node 22 [^src-agent-aistudio-py]; and `GeminiLiveBridge` (`/agent/live`) server-side tool dispatch [^src-agent-live-gemini-py]. |

### SSE transport selection

| Service | Native mount | Python hosts | Hub-attached streams |
| :--- | :--- | :--- | :--- |
| `MCPCore` | `MCPHttpHandler.mount` calls `mark_native_mount()` | `AsgiMCPApp`, `WsgiMCPApp`, `run_stdio_server` call `require_python_streams()` | Session GET (`mcp:{session_id}`, opened at `initialize`), `subscriptions/listen` (acknowledgement as prelude, `on_detach` drops the registration), POST progress (`req-<hex>`, retained replay, terminal final response, `on_detach` cancels the dispatch task), task status |
| `A2AService` | `A2AHttpHandler.mount` calls `mark_native_mount()` and registers the v1.0 wire encoder | Litestar mount calls `require_python_streams()` | v1.0 `SendStreamingMessage` and `SubscribeToTask` (selected through the `HUB_WIRE` context variable) and 0.3 `message/stream`. Each stream gets a fresh topic `a2a:{task_id}:{version}:{nonce}`, opened after validation and before the task's next publish, attached with retained replay (`resume_seq=1` for sends) and the JSON-RPC envelope per subscriber; a failure after opening closes it. `_publish_event` encodes once per version and publishes to every open stream. 0.3 `tasks/resubscribe`, gRPC, and typed consumers stay on the Python broker |
| `AgentChatController` | `AgentPlugin.mount_native` calls `mark_native_mount()` | default | Queued turns on `turn:{turn_id}`; the turn's last frame is published terminal |

With a Redis or Valkey `cache_store`, `HubStreamBroker` runs in shared mode: `publish` queues the event, a writer task appends it with `append_capped` (the store assigns the sequence and relays `"{seq}\n" + entry` on `{key_prefix}relay:{topic}`), then publishes it locally with that `seq`; one relay task per process applies other processes' events, and the hub drops echoes by sequence. `attach_async` reads the log, passes missed frames as prelude, and sets `resume_seq`. `HubStreamBroker` holds only a registration map (stream, owner, attach count, `on_detach` callbacks). Detach notices are drained per process by `sse_drain_detached` and routed by topic namespace; a 1 s loop timer reaps them while any callback is pending. On the hub transport `MCPCore.log` targets every live session in the session store, so a stream held through another worker receives it. Topics are `"{namespace}:{stream_id}"`, so every worker addresses a stream without knowing its owner; the hub records the owner at `Configure` and refuses other owners.

`CacheSseStreamBroker` keeps one shared slot per frame, claimed with `SyncCacheStore.add`; object-store `add` is a conditional create (`put(if_not_exists=True)`), so two workers never claim one slot. `SyncCacheStore.append_capped`, `read_capped`, and `delete_capped` give memory, Redis/Valkey (one Lua script with optional relay `PUBLISH`), and object stores an atomic bounded log; `shm://` refuses them.

## 2. MCP Request-Path State

A tool captures its signature and resolved annotations at registration. MCP uses both to bind dependencies at invocation, so types defined in a local scope still resolve after the declaring function returns.

- **Combined schema digest.** `SchemaDigestCache` (Rust, with the Python twin `_FallbackSchemaDigestCache`) keeps an order-independent sum: `contribution(key, digest) = fnv1a_64(key_utf8 ++ digest.to_le_bytes())` and `combined` is the wrapping sum over all entries. `put` subtracts the replaced contribution and adds the new one under the write lock, so `combined_etag()` returns a stored `"W/<16 hex>"` string; an empty cache returns `"W/0000000000000000"`. `classify_jsonrpc_frame` reads only `method`, `id`, and the presence of `result`/`error`, skipping other values with `IgnoredAny`, and parses payloads of 64 KiB or more with the GIL released. [^src-vertebra-py-src-agent-rs]
- **Call shapes at registration.** `callable_shape` (`agent/core/jsonrpc.py`) reads `inspect.signature` once. `JSONRPCRouter`, `SkillCatalog.add_listener`, `ToolRegistry.add_listener`/`register_completion`, and `MCPCore` (subscription authorizer) store the shape; `UNKNOWN_CALL_SHAPE` marks a callable without a signature and is compared with `is`. [^src-agent-mcp-registry-py]
- **Catalog caches.** `ToolRegistry` stores sorted views, projected tool mappings, and compiled template patterns until the matching `register_*` call; `generation` advances per registration. `SkillsBinding` builds packages, nested-file merges, and manifest entries once per `SkillCatalog.generation`. [^src-agent-mcp-registry-py] [^src-agent-mcp-skills-py]
- **Stateless list pages.** `CatalogPageCache` holds up to 256 encoded `result` objects keyed by method, protocol version, cursor, private flag, Apps support, audience, active binding ids, and the registry, skill, and binding generations. A hit is written into the envelope as `msgspec.Raw`; `page_etag` hashes the page digest with the owner key, so owners share bytes and get different ETags. `If-None-Match` is checked against the cached page before dispatch. Catalog scopes, tool-projecting bindings, protected skills, and extra params bypass the cache. [^mcp-catalog-pages]
- **Slot index and leased claims.** `CacheSlotIndex` lists members in time buckets with one atomic `incr` per append and one key per member, so concurrent workers never rewrite a shared list. `claim_revision` is an `add` lease of `CLAIM_LEASE_S = 5` seconds; the holder reloads, writes only within `CLAIM_WRITE_WINDOW_S`, and treats a write that returns after the lease as unconfirmed. `CacheMCPSessionStore` and `CacheMCPTaskStore` commit every update this way (four cache calls). A session delete claims a removal marker first, so its capacity place is returned once and a racing update cannot restore it. [^mcp-cache-index] [^mcp-sessions] [^mcp-tasks]
- **Stores.** `MCPSessionStore` pops expired sessions from the front of an `OrderedDict`; `MCPTaskStore` expires from a deadline heap and lists from a per-owner index; both guard state with `threading.Lock` held only across synchronous sections. The task-store API is asynchronous. Local waiters wake on a transition; cross-worker waiters poll with a delay doubling from 20 ms to `poll_interval_ms`. [^mcp-sessions] [^mcp-tasks]
- **Publish targets.** `MCPCore.open_session_stream` records session-mode `GET` and stdio streams; list-changed frames and `log` reach only those streams that are open on this worker, never other streams on a shared broker. `log` reads levels for open streams with one `log_levels` call. Event ids come from `SseEventIdSequence("mcp-evt")`, unique per worker. [^src-agent-mcp-service-py] [^mcp-sse]
- **Request plumbing.** The native mount lowers header names once into `LoweredHeaders`, answers host, origin, and stateless `GET`/`DELETE` rejections through `MCPCore.reject_early` before entering a task, builds one `AgentContext`, and hands it to `MCPCore.handle(..., adopt_context=True)`. Requests that reach dispatch await `enter_request_task()` first; see [Hot-Path Caching & Single-Wake Async Dispatch](../../patterns/python/hot-path-and-async-dispatch.md). [^agent-context] [^src-agent-mcp-core-http-py] [^src-agent-mcp-routes-py]
- **Outbound clients.** `MCPStreamableHttpClient`, `MCPToolBridge`, and the stdio bridge's `PooledBridgeTransport` each own one native `AsyncHttpClient` shared by every event loop, or use an injected client they never close. SSE responses are read with `HttpResponseStream.next_events()`. Model provider adapters run on `AsyncHttpClient.provider_stream`. An injected MCP client must not follow redirects. [^src-agent-mcp-stdio-bridge-py]

## MCP Client Transports & Host Mount Invariants

- **Transport selection.** `MCPClient` resolves one `MCPTransport` at construction and exposes it as `.transport`; any explicit `MCPTransport` instance is used as is. `InMemoryMCPTransport` drives the server object without sockets, which makes it the test client for `MCPServer` apps. `StdioMCPTransport` spawns `StdioServerConfig(command, args, env, cwd)` without a shell, escalates SIGTERM to SIGKILL after `shutdown_timeout_s`, and can keep a 64 KiB stderr tail. `MultiServerMCPTransport` aggregates an `mcpServers` config and namespaces tools as `<server>_<tool>` (resources and prompts likewise), routing each call back to its owner. A command or `StdioServerConfig` entry inside an `mcpServers` config is refused unless `allow_stdio=True`; a direct stdio target is the caller's explicit choice and needs no flag. [^mcp-client] [^mcp-transports]
- **Typed results and output schema sanitization.** `MCPClient.call_tool` returns `CallToolResult` (`content`, `structured_content`, `is_error`, `meta`) with `.text()`, `.decode(T)` (from `structuredContent` or JSON text), and `.to_dict()`; list and read calls return wire dictionaries. `MCPClient(include_output_schema=True)` enables sanitized tool output schemas capped at 16,384 characters, and `MCPStreamableHttpClient` performs a single transparent re-initialize retry when a session drops [^mcp-client]. [^mcp-client]
- **Host mount parity.** FastAPI and Starlette `mount_mcp_routes` register the MCP endpoint for `POST`, `GET`, `DELETE`, and `OPTIONS`, so session teardown (`DELETE`) works on every host. `AsgiMCPApp` and `WsgiMCPApp` take `bindings: MCPBindingsConfig` and apply authorization (RFC 9728 metadata, `WWW-Authenticate`, tool scopes) and the Server Card exactly as the native mount does. [^mcp-host-mounts] [^src-agent-mcp-routes-py]
- **Lifecycle.** `AgentPlugin` registers `MCPServer.shutdown` (or `MCPCore.aclose`), `A2AService.aclose`, and `ACPService.aclose` as shutdown hooks on native and host applications, once each. A second `mount_native` on one app raises `ImproperConfigurationError` from the app's duplicate route check. `notifications/cancelled` is a registered `MCPCore` handler, so a Streamable HTTP `POST` cancels the caller's in-flight request just as stdio does. [^agent-plugin] [^src-agent-mcp-service-py]
- **A2UI, AI Studio, and Gemini Live** are covered in [A2UI Surfaces, AI Studio Export & Gemini Live Bridge](a2ui-aistudio-and-gemini-live.md).

## 3. Caller Identity, Provider Tools & Task Ownership

`AgentContext.from_scope` / `from_wsgi_environ` read framework-authenticated callers, while proxy headers require `MCPConfig(trust_proxy_identity=True)` paired with `IdentitySource`: `IapIdentitySource` (`vertebra-core[iap]`) cryptographically verifies ES256 `x-goog-iap-jwt-assertion` JWTs (`aud`, `iss`, `exp`), refusing plain `x-goog-authenticated-user-email`; `MtlsIdentitySource` validates immediate proxy peers against CIDRs; and `CallableIdentitySource` delegates to app policy. Inbound HTTP/gRPC Bearer JWT verification uses `JWKSVerifier` (`vertebra.framework.security`) [^agent-context] [^agent-identity].

Promoted tasks fork independent `CancellationToken` state in `MCPTaskStore` / `CacheMCPTaskStore` (with `enqueue_execution` dispatching through `QueueService` and expiry enforcing `ttl_ms`) so owner `tasks/cancel` stops execution while preserving terminal states and owner isolation [^mcp-tasks]. [`build_tools`](../../../../../src/py/vertebra/agent/tools/__init__.py)[^src-agent-tools-init-py] adapts [`ToolProvider`](../../../../../src/py/vertebra/typing.py)[^src-typing-public-py] implementations (`BigQueryToolProvider`, `SpannerToolProvider`[^src-db-tools-py]) lazily with canonical single-use expiring `AsyncConfirmationGate` argument/owner checks [^agent-confirmation].

## 4. A2A 1.0, Workflows & Native FFI Acceleration

- A2A (`a2a-sdk[signing]>=1.4.1`, aligned across lazy-import install hints in `agent/a2a/`, `agent/plugin.py`, `agent/bridges/mcp.py`, and `extensions/litestar/mcp/a2a.py`) serves `0.3.0` and `1.0` concurrently on shared JSON-RPC (`self._rpc_path`) and HTTP+JSON (`self._rest_prefix`, adding `/v1/message:send`, `/v1/message:stream`, `/v1/tasks/{task_segment}`, `/v1/tasks/{task_id}/pushNotificationConfigs*`, and `/v1/card`) routes with zero opt-in flag. Each transport shares caller, tenant, task lifecycle, idempotency, and webhook checks through `A2ARequestHandler`. `V03CompatDispatcher` (`agent/a2a/_v03_compat.py`) imports `a2a.compat.v0_3.types`, `RequestHandler03`, and `REST03Handler` directly (avoiding circular `a2a.compat.v0_3.rest_adapter` and `jsonrpc_adapter` imports and Starlette coupling), delegating v0.3 conversions and proto handling to those SDK handlers. Explicit separate `bindings.v03_path` dispatches through `V03CompatDispatcher`, legacy `bindings=None` routes through `A2AService.router` echoing `A2A-Version: 0.3`, `_resolve_rest` checks literal `"v1"` ahead of `1.0` `{tenant}` fallback, and `agent/getAuthenticatedExtendedCard` is registered alongside `agent/authenticatedExtendedCard` [^native-a2a-bindings] [^a2a-sdk-binding] [^a2a-v03-compat] [^src-agent-a2a-service-py].
- **Version negotiation, extension headers, and dual Agent Cards**: `A2A-Version` selects and echoes `0.3` or `1.0` (absent defaults to `0.3` for `0.3` methods and `/v1/...` routes; duplicate or malformed values fail with `VersionNotSupportedError`, reflected token capped at 64 characters; `1.0` REST replies use `application/a2a+json` and `0.3` REST replies use `application/json`). Native HTTP and Litestar mounts merge comma-separated and repeated `A2A-Extensions` and `X-A2A-Extensions` headers into `requested_extensions`, echo both headers with the sorted activated subset when non-empty, and list both in CORS `Access-Control-Allow-Headers` and `Access-Control-Expose-Headers`. `A2AHttpHandler._interfaces` emits `1.0` interfaces (`JSONRPC`, optional `HTTP+JSON`, optional `GRPC`) followed by `0.3.0` interfaces (`JSONRPC`, optional `HTTP+JSON`) on the same URLs; detached JWS signing runs on `proto.AgentCard` before `_card_document` merges `0.3.0` top-level compatibility fields via `agent_card_to_dict` (preserving `signatures` and omitting falsy `supportsAuthenticatedExtendedCard`) plus required empty-field defaults [^native-a2a-bindings] [^a2a-sdk-binding] [^src-agent-a2a-service-py].
- **A2A gRPC bindings**: `A2ABindingsConfig(grpc_ingress=True)` serves the eleven `lf.a2a.v1.A2AService` methods as native routes (`agent/a2a/grpc_routes.py::mount_a2a_grpc`) through `grpc_unary_route` and `grpc_stream_route`; `register_a2a_grpc` serves the same handler on a host-run `grpc.aio.Server`. Both read metadata with `call_metadata` (collecting both `a2a-extensions` and `x-a2a-extensions` alongside `a2a-version` and `traceparent`) and build the `ServerCallContext` with `call_context`, so version, extension, duplicate-key, and `traceparent` rules match. Ingress errors carry `google.rpc.Status` with `ErrorInfo` in the `a2a-protocol.org` domain and the SDK status table (`3`, `5`, `9`, `13`, `2`), unauthenticated calls under `grpc_require_auth` get `16`, and the card advertises `grpc_target` or the request authority. The Litestar mount rejects `grpc_ingress`. [^a2a-grpc-routes]
- **OpenTelemetryPlugin and Litestar dual-version mounts**: `A2ABindingsConfig(enable_otel_plugin=True, otel_tracer_provider=...)` constructs an instance-scoped `a2a.plugins.otel.OpenTelemetryPlugin` wrapped in `a2a.plugins.manager.sequential` on `A2ARequestHandler` without mutating process-global plugin state (passing protobuf wire payloads only while active) [^a2a-sdk-binding]. In Litestar, `_mount_litestar_a2a` (`extensions/litestar/agent.py`) mounts both `1.0` and `0.3` `/v1/...` routes, normalizes `{param:type}` placeholders via `_normalize_route_shape` for collision checks across user routes and `LitestarA2A` plugins, merges repeated `a2a-extensions` and `x-a2a-extensions` headers, preserves `raw_path`, and leaves `extensions/litestar/mcp/plugin.py` at `litestar-mcp>=0.22.0` [^agent-plugin].
- **A2A request path**: JSON-RPC and HTTP+JSON requests decode into the ProtoJSON-shaped structs of `agent/a2a/wire.py` and responses encode from them in one pass. Protobuf serves gRPC, non-canonical JSON input (snake_case keys, numeric enums, string numbers), and any value outside the direct form; an operation never runs twice. Both transports call the model operations of `A2ARequestHandler` (`send`, `open_send_stream`, `task`, ...); `A2AEventStream` owns the RPC span through one `contextvars.Context`, so no producer task runs per stream. [^a2a-wire] [^a2a-sdk-binding] [^native-a2a-bindings]
- **Task store and streams**: `A2ATaskStore` evicts and pages through ordered indexes and announces settlements and evictions to listeners. A task stream follows the local broker and wakes on settlement; only a `CacheSseStreamBroker`, or a store with `settlement_notifications = False`, keeps the 50 ms replay poll. An evicted task's replay buffer is closed, and `A2AService.close` releases the buffers it published to. Webhooks leave through `PushNotificationDispatcher.enqueue`, a bounded per-loop queue ordered per task with a DNS validation cache and one native `AsyncHttpClient`. The client posts to the configured URL without redirects and enforces `address_policy="public"` at connect time, or `address_policy="private"` (still refusing link-local addresses) when `allow_insecure_webhooks` is set. [^a2a-tasks] [^src-agent-a2a-service-py] [^src-agent-a2a-push-py]
- **Request task entry**: native ingress steps a handler coroutine once outside any task, so A2A and MCP endpoints await `enter_request_task()` (`agent/core/context.py`) before thread offload, cancel scopes, user awaitables, or a context variable held across a suspension. The A2A endpoint skips it only for six HTTP+JSON read operations: `GetTask`, `ListTasks`, push config get, list, and delete, and `GetExtendedAgentCard`. That skip applies when an `AgentContext` is bound or no identity source is configured, no tenant authorizer is set, and the task store has `blocking_io = False`. The public agent card is memoized per origin and answers `If-None-Match` before building. [^native-a2a-bindings]
- **A2A `FileUriPolicy`, `InteractionsAPITransport`, `A2AClient` & bridges**: `FileUriPolicy` applies fail-closed URI filtering across A2A parts, messages, artifacts, and tasks (`PLACEHOLDER` default, `DROP`, `REJECT`, `allow_prefixes`, `allow_all`), blocking `file:`, `data:`, `javascript:`, loopback, and cloud metadata hosts [^a2a-policy]. `InteractionsAPITransport` maps A2A `send_message` and `send_streaming_message` operations onto the Gemini Interactions API [^a2a-interactions]. `A2AClient` (`agent/bridges/a2a.py`, re-exported from `agent/bridges/__init__.py`) and `a2a_to_tools(target, ..., dialect="auto", protocol_binding="auto")` auto-detect remote `0.3`/`1.0` dialect, `JSONRPC`/`HTTP+JSON` binding, endpoint URL, and tenant from `AgentCard` or raw card mappings (checking `supportedInterfaces` alongside `0.3.0` top-level `url`, `preferredTransport`, `protocolVersion`, and `additionalInterfaces`). Outbound HTTP+JSON `0.3.0` sends `POST {base}/v1/message:send` and SSE `POST {base}/v1/message:stream` with `A2A-Version: 0.3`, mirrors `A2A-Extensions` to `X-A2A-Extensions` when unset, enforces SSRF endpoint checks without redirects over native `AsyncHttpClient`, and sanitizes outbound and inbound payloads with `FileUriPolicy` [^bridges-a2a] [^a2a-client]. `a2a_to_tools` also wraps callable `transport` and `InteractionsAPITransport` targets into `Tool`s, while `agent_to_mcp(..., mode="catalog" | "tool")` and `workflow_to_mcp` expose agents and `Workflow` graphs as MCP tools with progress notifications [^bridges-mcp].
- **Workflows, Planning, Agents & Native Caches ([`workflow/`](../../../../../src/py/vertebra/agent/workflow/__init__.py)[^src-agent-workflow-py], [`planning.py`](../../../../../src/py/vertebra/agent/planning.py)[^src-agent-planning-py], [`agents.py`](../../../../../src/py/vertebra/agent/agents.py)[^src-agent-agents-py], [`agent.rs`](../../../../../src/rs/vertebra-py/src/agent.rs)[^src-vertebra-py-src-agent-rs], [`discovery.rs`](../../../../../src/rs/vertebra-http/src/discovery.rs)[^src-vertebra-http-src-discovery-rs])**: `Workflow`, `Edge`, `@node`, `ClassifierNode`, `JoinNode`, `ToolNode`, `WorkflowEngine`, and `WorkflowLiveState` (`agent/workflow/`), hierarchical `PlanTree`/`PlanNode` (`planning.py`), multi-agent `Agent`/`AgentGroup`/`AgentMessage` (`agents.py`), and `AgentRuntime` (`runtime/core.py`) pair with PyO3 `classify_jsonrpc_frame`, `SchemaDigestCache`, and the ingress `WellKnownDiscoveryCache`.
- **Published discovery documents**: on a native `App`, `MCPHttpHandler.mount` publishes the Server Card, AI Catalog, authorization metadata, `mcp.json`, and the WebMCP manifest through `App.publish_discovery_document` (`vertebra.server.discovery.DiscoveryDocument`), and `A2AHttpHandler.mount` publishes `discovery_document()`, which is `None` unless `A2AConfig.base_url` or explicit interfaces fix the card origin [^src-agent-a2a-config-py]. The manifests are memoized and republished when the tool registry or skill catalog changes. Each document keeps a sync Python route that returns the same bytes and ETag; Litestar handlers are sync with `sync_to_thread=False`. In shared-memory topology a worker whose document differs from the ingress copy withdraws it, and every worker then serves its own document from Python. [^src-vertebra-http-src-discovery-rs]

The shared agent turn runner preserves ordered tool calls and results, resolves specialist providers at handoff, and coordinates approval resumption. `run_turn` runs the turn in the caller's task. `stream_turn` runs it in one producer task that hands frames to the consumer through a deque relay, one wake per batch. A provider that defines `stream_chat_batches` (`BatchedModelProvider`) delivers every ready delta per wake. `SyncConfirmationGate` and `AsyncConfirmationGate` check and consume each ticket under one thread lock, so an approval is consumed once on free-threaded builds. `consume_call_approvals` consumes a tool batch all or nothing. [^agent-runtime] [^agent-confirmation]

The chat controller is the only owner of session persistence; `AgentRuntime` takes no session store. It persists terminal transcripts before streaming outcomes, scopes background replay to the caller, and keeps provider replay and pending approvals out of public session history. Background turns run in the serving process. [^agent-chat-controller]

WorkflowPlanner validates model-authored steps against caller-visible actions. WorkflowEngine reserves and checkpoints each authored dispatch, preserves protected nodes across revisions, and requires reconciliation for uncertain side effects. [^src-agent-workflow-py] [^src-agent-planning-py]

A plan run loads its checkpoint once per call and carries the decoded head between writes, reloading only after a lost swap. Each round reserves every ready step in one write, up to `max_concurrent_steps` (default 16), and dispatches them in one task group. Each step outcome is its own commit. Live notifications publish the committed checkpoint under a per-loop lock. [^src-agent-workflow-py]

A checkpoint store swaps on an integer store revision. It keeps a state document, a plan document written only when the plan changes, and one row per step output written once. `SQLiteWorkflowCheckpointStore` holds one native `AsyncSQLiteClient` per store, while `CacheWorkflowCheckpointStore` uses `claim_revision` leases over `vertebra.cache` (`memory://`, `redis://`, `valkey://`, and SQL cache URLs) alongside `CacheConfirmationStore` (`SyncCacheStore.add` single-use confirmation claims). [^workflow-checkpoint-store] [^agent-confirmation]

## 5. Knowledge Bundles & Publishing

The repository keeps engineering knowledge in OKF Markdown bundles. Validate standalone bundles with [upstream OKF tooling](https://github.com/open-knowledge-format/open-knowledge-format). Publish or export Google Cloud context sets with [Data Agent Kit](https://docs.cloud.google.com/knowledge-catalog/docs/curate-context-sets-data-agent-kit).

## Verified MCP extension surfaces


| Surface | Implemented scope |
| --- | --- |
| Skills Beta | `SkillsBinding` publishes authorized `SKILL.md` packages, projected URI manifests, and bounded digest-verified file and optional directory reads. [Skills pin](https://github.com/modelcontextprotocol/ext-skills/blob/ba23984ab9859c88663d1ce1d93fa81942cae5a2/specification/beta/skills.mdx) |
| Tasks Beta | `TasksBinding` exposes `tasks/get`, `tasks/update`, and `tasks/cancel` after registration and peer opt-in. The app promotes eligible tools. Results and partial inputs remain caller-scoped. [Tasks schema](https://github.com/modelcontextprotocol/ext-tasks/blob/cc9aaac1047a9440b07486e38f37060bbebeef4c/schema/2026-07-28/schema.json) |
| Events Beta | `EventsBinding` advertises `events/list`, `events/poll`, and push delivery (`events/subscribe`, `events/unsubscribe`, `events/stream`, `notifications/events/event`, `notifications/events/terminated`) through authorized configured sources and signed, caller- and arguments-bound cursors. [Events pin](https://github.com/modelcontextprotocol/ext-events/tree/c77b84395eff0ae32f53b0516c2214fe276ed050) |
| Server Cards Beta | `MCPBindingsConfig.server_card` mounts a static card at the MCP endpoint suffix and optionally an AI Catalog. Static cards carry configured public identity and transport information. Vertebra's `/.well-known/mcp.json` remains a separate descriptor. [Server Card pin](https://github.com/modelcontextprotocol/ext-server-card/tree/28db12c9b4a379489d46e49bf1bd4a991f05c9b7) |
| Draft bindings | Explicit policy/backend registration and matching peer revision admit ordered request Interceptors, static Server Variants, Action Metadata and Trust Annotations, single-stage Files transfers, and Resource Operations `stat/create/update/delete` with conditional writes. These bindings only advertise configured operations. [Interceptors](https://github.com/modelcontextprotocol/experimental-ext-interceptors/tree/b488d14e34564dbe4e325632bd73d5f29b25af78) · [Variants](https://github.com/modelcontextprotocol/experimental-ext-variants/tree/cfc05d6f5eb8829f9896d44a6d47360bd15c3b5c) · [Annotations](https://github.com/modelcontextprotocol/experimental-ext-tool-annotations/tree/fecace78a9552f70ba735d750fc3c4b190e20429) · [Files](https://github.com/modelcontextprotocol/experimental-ext-file-uploads/tree/8a859b8f268926fe4beb84d78565e7cc6f9fa617) · [Resource Operations](https://github.com/modelcontextprotocol/experimental-ext-filesystems/tree/80238acb936513e74cb82359585215fe6299dd59) |

Native wire fixtures live in `src/py/tests/unit/agent/mcp/{test_extensions,test_skills_binding,test_tasks,test_native_mount,test_auth}.py` and `src/py/tests/unit/agent/mcp/experimental/test_bindings.py`.


MCP resource reads preserve binary data and return private zero-TTL cache hints. Configure `allowed_hosts` for exact local or public authority validation. Native A2A SDK handlers carry incoming W3C trace context through request and task transition spans in JSON-RPC, HTTP+JSON and gRPC. [A2A usage](../../../../../docs/usage/a2a-and-workflows.md)

[^mcp-client]: `src/py/vertebra/agent/mcp/client/facade.py::MCPClient` — Unified multi-transport client facade and typed `CallToolResult`.
[^mcp-transports]: `src/py/vertebra/agent/mcp/transports/multi.py::MultiServerMCPTransport` — `mcpServers` aggregation, with `transports/memory.py::InMemoryMCPTransport` and `transports/stdio.py::StdioMCPTransport`.
[^mcp-host-mounts]: `src/py/vertebra/extensions/fastapi/mcp.py::mount_mcp_routes` — FastAPI MCP mount; `extensions/starlette/mcp.py` mirrors it.
[^agent-context]: `src/py/vertebra/agent/core/context.py::AgentContext` — Trusted constructors, independent forks, and binding restoration.
[^agent-identity]: `src/py/vertebra/agent/core/identity.py::IapIdentitySource` — ES256 IAP JWT, mTLS CIDR, and callable identity policies.
[^mcp-sse]: `src/py/vertebra/agent/core/sse_cache.py::CacheSseStreamBroker` — SSE replay broker with per-frame `SyncCacheStore` slots alongside `SseStreamBroker` in `agent/core/sse.py`.
[^mcp-tasks]: `src/py/vertebra/agent/mcp/tasks.py::MCPTaskStore` — Owner-isolated async task records, deadline-heap expiry, `QueueService` dispatch, and `CacheMCPTaskStore`.
[^mcp-cache-index]: `src/py/vertebra/agent/mcp/_cache_index.py::CacheSlotIndex` — Time-bucketed member index and leased revision claims.
[^mcp-catalog-pages]: `src/py/vertebra/agent/mcp/catalog_pages.py::CatalogPageCache` — Encoded list-result pages and owner-scoped ETags.
[^mcp-sessions]: `src/py/vertebra/agent/mcp/sessions.py::MCPSessionStore` — Owner-scoped sessions, subscriptions, and `CacheMCPSessionStore`.
[^agent-plugin]: `src/py/vertebra/agent/plugin.py::AgentPlugin` — Native and host-framework MCP/A2A mounting.
[^src-typing-public-py]: `src/py/vertebra/typing.py` — Neutral `ToolProvider` and `ToolPolicyError` exports.
[^src-db-tools-py]: `src/py/vertebra/db/adapters/bigquery/tools.py` — Adapter-owned BigQuery/Spanner `ToolProvider` policies.
[^src-agent-core-schema-py]: `src/py/vertebra/agent/core/schema.py` — `ToolSpec`, `Tool.authorize`/`call`, and `SchemaBuilder`.
[^src-agent-tools-init-py]: `src/py/vertebra/agent/tools/__init__.py` — Generic `build_tools` provider adaptation.
[^src-agent-mcp-models-py]: `src/py/vertebra/agent/mcp/models.py` — Protocol constants, extensions, and `MCPHttpResponse`.
[^src-agent-mcp-registry-py]: `src/py/vertebra/agent/mcp/registry/core.py` — Canonical `ToolRegistry` capability catalog and `validate_ui_links`.
[^src-agent-mcp-webmcp-py]: `src/py/vertebra/agent/mcp/webmcp.py` — WebMCP manifest generation and app-only filtering.
[^src-agent-mcp-service-py]: `src/py/vertebra/agent/mcp/service.py` — Dual-mode `MCPCore` engine composing `mcp/_core` mixin handlers.
[^src-agent-mcp-core-http-py]: `src/py/vertebra/agent/mcp/_core/http.py` — `MCPCore` HTTP, version, header, and early-rejection handlers.
[^src-agent-mcp-routes-py]: `src/py/vertebra/agent/mcp/routes.py` — `AsgiMCPApp`, `WsgiMCPApp`, and `.well-known` handlers.
[^src-agent-mcp-stdio-py]: `src/py/vertebra/agent/mcp/stdio.py` — Incremental cancellable stdio transport runner.
[^src-agent-mcp-stdio-bridge-py]: `src/py/vertebra/agent/mcp/stdio_bridge.py` — Dual-mode HTTP/SSE bridge and `OidcTokenSource`.
[^src-agent-mcp-skills-py]: `src/py/vertebra/agent/mcp/skills.py` — `SkillCatalog` disclosure and `skill://` resolution.
[^src-agent-a2a-service-py]: `src/py/vertebra/agent/a2a/service/core.py` — A2A 1.0 `AgentCard` signing and task execution.
[^src-agent-a2a-config-py]: `src/py/vertebra/agent/a2a/config.py::A2AConfig` — A2A service configuration.
[^src-agent-a2a-push-py]: `src/py/vertebra/agent/a2a/push.py::PushNotificationDispatcher` — Background A2A webhook delivery with DNS validation and address policy.
[^src-agent-a2a-task-cache-py]: `src/py/vertebra/agent/a2a/task_cache.py::CacheA2ATaskStore` — `SyncCacheStore`-backed A2A task store.
[^a2a-policy]: `src/py/vertebra/agent/a2a/policy.py::FileUriPolicy` — Fail-closed external file URI policy for A2A messages and artifacts.
[^a2a-interactions]: `src/py/vertebra/agent/a2a/interactions.py::InteractionsAPITransport` — A2A 1.0 transport backed by Gemini Interactions API.
[^bridges-a2a]: `src/py/vertebra/agent/bridges/a2a.py::a2a_to_tools` — A2A to callable `Tool` and agent bridge helpers.
[^a2a-client]: `src/py/vertebra/agent/bridges/a2a.py::A2AClient` — pure-Vertebra outbound A2A `0.3`/`1.0` JSON-RPC and HTTP+JSON client.
[^bridges-mcp]: `src/py/vertebra/agent/bridges/mcp.py::workflow_to_mcp` — Single-tool `agent_to_mcp` and `workflow_to_mcp` MCP bridges.
[^src-agent-workflow-py]: `src/py/vertebra/agent/workflow/__init__.py` — `Workflow`, `Edge`, `ClassifierNode`, `WorkflowEngine`, and `WorkflowLiveState`.
[^src-agent-planning-py]: `src/py/vertebra/agent/planning.py` — `PlanTree`, `PlanNode`, and `PlanNodeStatus` hierarchical decomposition.
[^src-agent-agents-py]: `src/py/vertebra/agent/agents.py` — `Agent`, `AgentGroup`, and `AgentMessage` transfer primitives.
[^src-vertebra-py-src-agent-rs]: `src/rs/vertebra-py/src/agent.rs` — Rust JSON-RPC classifier and `SchemaDigestCache`.
[^src-vertebra-http-src-discovery-rs]: `src/rs/vertebra-http/src/discovery.rs` — Rust `WellKnownDiscoveryCache` document cache and shared-memory withdraw forwarder.

[^agent-runtime]: `src/py/vertebra/agent/runtime/core.py` — shared turn runner and model replay.
[^agent-confirmation]: `src/py/vertebra/agent/confirmation.py::AsyncConfirmationGate` — single-use caller- and argument-bound tool confirmation gates.
[^agent-chat-controller]: `src/py/vertebra/agent/controller.py` — chat sessions and queued replay.

[^workflow-checkpoint-store]: `src/py/vertebra/agent/workflow_store.py` — revisioned workflow checkpoints on the native SQLite client.

[^a2a-grpc-routes]: `src/py/vertebra/agent/a2a/grpc_routes.py::mount_a2a_grpc` — eleven A2A gRPC methods as native routes with shared metadata and status rules.
[^native-a2a-bindings]: `src/py/vertebra/agent/a2a/routes.py` — native HTTP binding and SSE delivery.
[^a2a-sdk-binding]: `src/py/vertebra/agent/a2a/sdk.py` — shared Protobuf, `OpenTelemetryPlugin`, and Agent Card adapter.
[^a2a-v03-compat]: `src/py/vertebra/agent/a2a/_v03_compat.py::V03CompatDispatcher` — circular-import-safe `a2a.compat.v0_3` JSON-RPC and HTTP+JSON dispatcher.
[^a2a-wire]: `src/py/vertebra/agent/a2a/wire.py` — ProtoJSON-shaped msgspec structs and converters.
[^a2a-tasks]: `src/py/vertebra/agent/a2a/tasks.py::A2ATaskStore` — indexed task store with settlement and eviction listeners.
[^src-agent-acp-routes-py]: `src/py/vertebra/agent/acp/routes.py` — `ACPMount` WebSocket and optional Streamable HTTP handler.
[^src-agent-mcp-server-py]: `src/py/vertebra/agent/mcp/server.py` — `MCPServer` facade, composition, proxy, and OpenAPI import.
[^src-agent-mcp-oauth-proxy-py]: `src/py/vertebra/agent/mcp/oauth_proxy/proxy.py` — `OAuthProxy`, `OIDCProxy`, RFC 7662 introspection, and PKCE provider.
[^src-agent-ui-builder-py]: `src/py/vertebra/agent/ui/builder.py` — A2UI v1.0 dual `Surface` builder and SEP-1865 HTML fallback.
[^src-agent-aistudio-py]: `src/py/vertebra/agent/aistudio/exporter.py` — Google AI Studio Build exporter for Python 3.12+ and Node 22 runtimes.
[^src-agent-live-gemini-py]: `src/py/vertebra/agent/live/gemini.py` — `GeminiLiveBridge` ASGI WebSocket mount and server-side tool dispatch.
[^peer-validation]: `src/py/vertebra/agent/core/validation.py::is_disallowed_ip` — Shared address policy.
[^auth-common]: `src/py/vertebra/framework/auth/_common.py` — Authentication utilities.
[^rpc-envelope]: `src/py/vertebra/agent/core/jsonrpc.py::_RawJSONRPCEnvelope` — Deferred JSON-RPC decoding.
[^a2a-shared]: `src/py/vertebra/agent/a2a/service/shared.py` — A2A response conversion.
