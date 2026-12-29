---
type: Concept
title: "A2UI Surfaces, AI Studio Export & Gemini Live Bridge"
description: "A2UI v1.0 declarative surfaces over MCP and A2A with SEP-1865 HTML fallback, the Google AI Studio Build exporter for Python and Node runtimes, and the server-side Gemini Live WebSocket bridge."
status: stable
tags:
  - domains
  - agent
  - a2ui
  - mcp
  - a2a
  - ai-studio
  - gemini-live
generated:
  by: agent:flow-learn
  at: "2026-12-10T22:36:00Z"
verified:
  - by: agent:bb-executor
    at: "2026-12-18T17:50:00Z"
    commit: "86a84d91b"
  - by: agent:bb-executor
    at: "2026-12-18T04:20:00Z"
    commit: 59bad1dcc
  - by: agent:flow-executor
    at: "2026-12-13T16:48:28Z"
    commit: d64def3b
  - by: agent:flow-executor
    at: "2026-12-11T01:52:33Z"
    commit: ed4e3a6b
  - by: agent:flow-learn
    at: "2026-12-10T22:36:00Z"
    commit: 045964f1
sources:
  - id: export-child
    resource: repo:src/py/tests/unit/agent/test_aistudio_export.py::_node_command
    title: Node executable selection and server teardown
  - id: a2ui-protocol
    resource: repo:src/py/vertebra/agent/ui/a2ui.py
    title: "A2UI v1.0 constants, MCP capability negotiation, and A2A extension helpers"
  - id: a2ui-builder
    resource: repo:src/py/vertebra/agent/ui/builder.py::Surface
    title: "Surface and SurfaceTemplate dual-protocol builder"
  - id: a2ui-html
    resource: repo:src/py/vertebra/agent/ui/html_fallback.py::render_sep1865_html
    title: "Escaped SEP-1865 HTML fallback renderer"
  - id: a2ui-models
    resource: repo:src/py/vertebra/agent/mcp/models.py
    title: "A2UI protocol constants shared with the MCP models"
  - id: a2ui-registry
    resource: repo:src/py/vertebra/agent/mcp/registry/core.py::ToolRegistry.mcp_tool_visible
    title: "SEP-1865 and A2UI tool visibility and capability projection"
  - id: a2ui-service
    resource: repo:src/py/vertebra/agent/mcp/service.py::MCPCore
    title: "Reserved a2ui_* tool gate and rendererDataModel extraction"
  - id: a2ui-server
    resource: repo:src/py/vertebra/agent/mcp/server.py::MCPServer
    title: "MCPServer.tool ui= surface registration and metadata merge"
  - id: a2ui-ts
    resource: repo:src/ts/vertebra-client/src/agent/a2ui.ts::A2UISurfaceStore
    title: "TypeScript A2UI surface store and renderer"
  - id: aistudio-exporter
    resource: repo:src/py/vertebra/agent/aistudio/exporter.py::export_aistudio_app
    title: "Google AI Studio Build exporter"
  - id: aistudio-cli
    resource: repo:src/py/vertebra/cli/ai/__init__.py::export
    title: "vtb ai export command"
  - id: gemini-live
    resource: repo:src/py/vertebra/agent/live/gemini.py::GeminiLiveBridge
    title: "Gemini Live API ASGI WebSocket bridge"
  - id: a2ui-spec
    resource: https://a2ui.org/
    title: "A2UI v1.0 protocol, MCP extension, and A2A extension"
---

# A2UI Surfaces, AI Studio Export & Gemini Live Bridge

<!-- truth: start -->
- A2UI v1.0 rides on MCP as the `org.a2ui/ui` extension (`application/a2ui+json` resources at `a2ui://` URIs) and on A2A as `https://a2ui.org/a2a-extension/a2ui/v1.0`; it coexists with SEP-1865 `ui://` MCP Apps and never overwrites `_meta.ui` [^a2ui-protocol] [^a2ui-models] [^a2ui-spec].
- `Surface` and `SurfaceTemplate` (`vertebra.agent.ui`) are frozen `msgspec` trees that project to A2UI v1.0 messages and to a self-contained, escaped SEP-1865 HTML document; `MCPServer.tool(ui=...)` registers both resources and links the tool [^a2ui-builder] [^a2ui-server].
- Every tool named `a2ui_*` is app-only: it is hidden from model audiences and callable only when the client accepted the `org.a2ui/ui` capability [^a2ui-registry] [^a2ui-service].
- `export_aistudio_app` / `vtb ai export` (`--target aistudio` default) writes a Google AI Studio Build project for `--runtime python` (Vertebra app) or `--runtime web` (Node 22, React, Vite, Tailwind v4), as a directory or `.zip`, listening on port 3000 with `GEMINI_API_KEY` held server-side [^aistudio-exporter] [^aistudio-cli].
- The `--runtime web` `server.ts` relays `/api/acp` WebSocket upgrades to `VERTEBRA_URL` plus the source ACP path, forwarding the browser `Origin` unchanged and dropping `Cookie`, and streams `/api/mcp` and `/api/acp` HTTP requests with session headers; the frontend's WebMCP endpoint is `/api/mcp` [^aistudio-exporter].
- `GeminiLiveBridge` is an ASGI WebSocket mount (default `/agent/live`) that owns the upstream `setup` frame, keeps API keys and Vertex AI credentials server-side, executes upstream `toolCall` frames concurrently with barge-in cancellation (`toolCallCancellation`), and supports `enable_live_context_updates` (`send_context_update`), `sessionResumptionUpdate`, and `goAway` [^gemini-live].
<!-- truth: end -->

## 1. A2UI v1.0 over MCP and A2A

The protocol constants live in [`agent/mcp/models.py`](../../../../../src/py/vertebra/agent/mcp/models.py)[^a2ui-models]: `A2UI_PROTOCOL_VERSION = "1.0"`, `A2UI_MCP_EXTENSION = "org.a2ui/ui"`, `A2UI_MIME_TYPE = "application/a2ui+json"`, `A2UI_URI_PREFIX = "a2ui://"`, and `A2UI_DEFAULT_CATALOG_ID = "https://a2ui.org/catalogs/standard/v1.0"`. [`agent/ui/a2ui.py`](../../../../../src/py/vertebra/agent/ui/a2ui.py)[^a2ui-protocol] holds the negotiation and wire helpers.

**MCP capability.** `ToolRegistry.a2ui_binding` advertises the `org.a2ui/ui` extension (`version`, `mimeTypes`, `supportedCatalogIds`, optional `acceptInlineCatalogs`) when it is enabled explicitly or when the catalog holds an A2UI surface: an `a2ui://` resource or template, a tool carrying `_meta["org.a2ui/ui"]`, or an `a2ui_*` tool [^a2ui-registry]. `validate_a2ui_peer_settings` accepts a peer only if any declared `mimeTypes` include `application/a2ui+json`, any declared `version` is `1.x`, and any `supportedCatalogIds` list is non-empty unless inline catalogs are accepted [^a2ui-protocol].

**Tool linking.** `MCPServer.tool(ui=Surface | SurfaceTemplate)` registers two resources, `<tool>_a2ui` (`application/a2ui+json`) at the `a2ui://` URI and `<tool>_ui` (SEP-1865 HTML) at the fallback `ui://` URI, using a resource template when the URI contains `{...}`. It merges `resourceUri`, `surfaceId`, `catalogId`, and optional `visibility` into `_meta["org.a2ui/ui"]` and leaves any `_meta.ui` block intact [^a2ui-server].

**Visibility and the reserved prefix.** `ToolRegistry.mcp_tool_visible` applies SEP-1865 `_meta.ui.visibility` and A2UI `_meta["org.a2ui/ui"].visibility` together for `host`, `model`, and `app` audiences. Any tool whose name starts with `a2ui_` (including the spec's `a2ui_action`, `a2ui_error`, `a2ui_call_function`, and `a2ui_function_response`) is never listed for the model and is visible to hosts and apps only with an accepted A2UI capability [^a2ui-registry]. `MCPCore` rejects a call to such a tool without the capability, using `CAPABILITY_REQUIRED` (`-32021`) on `2026-07-28` and `-32602` on session revisions, with `requiredCapabilities` in the error data [^a2ui-service].

**Renderer data model.** For accepted clients, `MCPCore` reads `rendererDataModel` from `params._meta["org.a2ui/ui"]`, then `params._meta`, then `params.arguments` (stripped from the arguments unless the tool's input schema declares it). The model and the peer's renderer capabilities are placed in the caller's `AgentContext.metadata` for the duration of the call; tools read them with `get_renderer_data_model(ctx)` and `get_renderer_capabilities(ctx)` [^a2ui-service] [^a2ui-protocol].

**A2A extension.** `with_a2ui_capabilities` returns `ExtendedAgentCapabilities` with an `A2AAgentExtension` (`uri`, `required`, `params.supportedCatalogIds`, `params.acceptInlineCatalogs`) appended once. `a2ui_data_part`, `a2ui_data_parts`, and `a2ui_artifact` wrap a `Surface` or messages as `DataPart`s with media type `application/a2ui+json`; artifacts list the extension URI. Clients send `a2uiRendererCapabilities` and `a2uiRendererDataModel` in message metadata, read with `extract_a2a_a2ui_metadata` [^a2ui-protocol].

## 2. `Surface` builder and HTML fallback

[`Surface`](../../../../../src/py/vertebra/agent/ui/builder.py)[^a2ui-builder] holds a component tree built from `Card`, `Row`, `Column`, `Text`, `Metric`, `Table`, `Form` / `FormField`, `Button`, and `Tabs` / `TabItem`, plus `catalog_id`, `data_model`, `send_data_model`, `theme`, `title`, and `description`. Data bindings use `path_ref("/json/pointer")`, which serializes as `{"@path": ...}`. Construction validates the surface ID, the catalog ID, and that component IDs are unique.

- `to_a2ui_messages()` emits `createSurface` (`surfaceId`, `catalogId`, `rootId`, optional `sendDataModel` and `theme`), then `updateComponents` with the flattened component list, then `updateDataModel` when the data model is non-empty. `update_data_model_message` and `delete_surface_message` build the follow-up envelopes. JSON goes through `vertebra.utils.serializers`.
- `Surface.template(uri, root, ...)` requires an `a2ui://` URI with a path and derives the fallback as `ui://<same path>` unless `fallback_uri` is given. `SurfaceTemplate` validates both prefixes and the visibility values (`"model"`, `"app"`).
- [`render_sep1865_html`](../../../../../src/py/vertebra/agent/ui/html_fallback.py)[^a2ui-html] produces a standalone HTML5 document with `Content-Security-Policy: default-src 'none'; style-src 'unsafe-inline'`. All text and attributes are HTML-escaped, URLs pass only as relative paths or `http`/`https`/`mailto` (rejecting `//`, `javascript:`, `data:`, and control characters), JSON Pointer resolution refuses `__proto__`, `constructor`, and `prototype`, and CSS gaps must match a numeric length.

The TypeScript client mirrors the receiving side: [`A2UISurfaceStore`](../../../../../src/ts/vertebra-client/src/agent/a2ui.ts)[^a2ui-ts] applies v1.0 messages per surface, accepts only standard catalog IDs plus `allowedCatalogIds`, and reports `INVALID_MESSAGE`, `UNKNOWN_CATALOG`, `UNKNOWN_SURFACE`, `INVALID_COMPONENT`, or `INVALID_PATH` errors; `projectA2UISurface` and `renderA2UISurfaceToHtml` render a stored surface, and `createA2UIActionPayload` builds action payloads.

## 3. Google AI Studio Build export

For local export tests, resolve `process.execPath` through the selected Node command and launch that executable directly. A version manager such as Volta can leave the server running when the wrapper receives `terminate()`. Wait for process exit and drain captured output to EOF so the reader also exits [^export-child].

AI Studio Build runs the project behind a proxy that expects the app on `0.0.0.0:3000`, reads `metadata.json`, and supplies secrets declared in `.env.example`; the app never asks the user for an API key. [`export_aistudio_app(app, output_path, *, runtime="web", include_mocks=True, force=False, app_name=None, description=None)`](../../../../../src/py/vertebra/agent/aistudio/exporter.py)[^aistudio-exporter] follows those rules.

- **Source introspection**: accepts an `MCPServer`, `MCPCore`, `ToolRegistry`, a Vertebra or host application with `AgentServices` (MCP, A2A card, ACP path), or a `litestar-mcp` app, and collects tools with `exposure="mcp"`. Name and description come from the arguments, then the MCP config or A2A card, then defaults.
- **`metadata.json`**: `name`, `description`, `requestFramePermissions`, and `majorCapabilities` (default `["MAJOR_CAPABILITY_SERVER_SIDE_GEMINI_API"]`).
- **`--runtime python`**: `app.py` (a `Vertebra` app with `AgentPlugin` serving MCP and ACP at the source paths plus `/`, `/health`, `/api/tools`, and `/api/chat`, started through `vtb run` on `0.0.0.0:$PORT`, default 3000), `requirements.txt` (`vertebra-core>=0.12.0`), `static/index.html`, and `.env.example` (`GEMINI_API_KEY`, `GEMINI_MODEL`, `PORT`).
- **`--runtime web`**: a Node 22 project (`package.json` with `engines.node >=22.0.0`, `@google/genai`, `@vertebra/client`, React, Vite, Tailwind v4 via `@tailwindcss/vite`), `server.ts`, `vite.config.ts`, `index.html`, and `src/{main.tsx,App.tsx,index.css}`. `server.ts` answers `/api/health`, `/api/tools`, and `/api/chat` (Gemini Interactions API through a lazily imported `@google/genai`, adding the upstream app as a remote `mcp_server` tool when `VERTEBRA_URL` is set). `.env.example` adds `VERTEBRA_URL`.
  - **ACP WebSocket relay**: an `upgrade` listener tunnels `/api/acp` to `VERTEBRA_URL` plus the source ACP path and the original query string. It forwards `Origin`, `Sec-WebSocket-Key`, `Sec-WebSocket-Version`, `Sec-WebSocket-Protocol`, `Sec-WebSocket-Extensions`, and `User-Agent` unchanged, drops `Cookie` and every other client header, and takes `Host` from the target URL. The upstream `ACPMount` therefore sees the browser's real origin: operators list the AI Studio app origin in `ACPConfig.allowed_origins` or `ws_security.allowed_origins`, and `ws_security` connect tokens stay bound to that origin. `server.ts` parses `VERTEBRA_URL` once at startup. Handshake failures map to these statuses:
    - `503`: `VERTEBRA_URL` is unset.
    - `502`: `VERTEBRA_URL` is not an `http(s)` URL or carries a query string or fragment, or the upstream is unreachable.
    - `504`: no `101` arrives within 10 seconds of the upstream request.
    - Upstream status: the upstream refuses, for example `403` for a disallowed `Origin`.
    - `404`: the upgrade targets any other path.
    - `400`: the request target is not a valid URL.

    A client that disconnects, or sends data, before the `101` loses its connection and cancels the pending upstream request. After the `101`, either socket closing or erroring destroys the other.
  - **HTTP proxy**: `/api/mcp` and `/api/acp` HTTP requests forward to `VERTEBRA_URL` plus the source MCP or ACP path, or get a `502` JSON error when `VERTEBRA_URL` is invalid. The proxy passes `mcp-session-id`, `mcp-protocol-version`, `acp-session-id`, and `last-event-id` upstream, copies `mcp-session-id`, `mcp-protocol-version`, `acp-session-id`, and `cache-control` back, streams the response body (including SSE) as it arrives, and aborts the upstream fetch when the client disconnects. The frontend registers WebMCP tools with `mcpEndpoint: "/api/mcp"`.
  - **Mock mode**: with `VERTEBRA_URL` unset, `/api/mcp` and `/api/acp` HTTP requests return mock payloads, the relay rejects the upgrade with `503`, and the frontend shows `ACP: preview`.
- **Mocks**: with `include_mocks`, `synthesize_schema_mock` writes deterministic JSON Schema 2020-12 fixtures (`mocks/tools.json` or `src/mocks/tools.json`), resolving local `$ref`s and stopping at depth 12 or on cycles, so the preview works before any secret is set.
- **Output**: a path ending in `.zip` produces a deterministic archive (sorted entries, fixed timestamps); otherwise a directory. Existing non-empty targets need `force=True`. The CLI adds `--out`, `--mocks/--no-mocks`, `--force`, `--name`, `--description`, and `--json` [^aistudio-cli].

## 4. Gemini Live bridge

[`GeminiLiveBridge(config, tool_registry=..., runtime=..., confirmation_gate=..., approval_handler=..., upstream_factory=...)`](../../../../../src/py/vertebra/agent/live/gemini.py)[^gemini-live] relays a browser WebSocket to the Gemini Live `BidiGenerateContent` endpoint.

- **Configuration**: `GeminiLiveConfig` sets `path` (`/agent/live`), `model`, `response_modalities` (`("AUDIO",)`), `system_instruction`, `allowed_hosts`, `allowed_origins`, `ws_security`, `identity_source`, `require_authentication`, `max_message_bytes` (4 MiB), `open_timeout_s`, `enable_live_context_updates` (`True`), `max_concurrent_tool_calls` (`8`), `session_resumption_handle`, and an optional `upstream_url`. `__repr__` redacts the API key.
- **Upstream and credentials**: the Gemini Developer API endpoint authenticates with `x-goog-api-key` from `api_key`, the `api_key_env` variable (`GEMINI_API_KEY`), or `GOOGLE_API_KEY`. With `vertexai=True`, the regional (or `global`) `aiplatform.googleapis.com` endpoint authenticates with an ADC bearer token from `AsyncGcpTokenCache`, adding `x-goog-user-project` when the token carries a quota project. Outbound sockets need the `vertebra-core[acp]` extra; tests inject `upstream_factory`.
- **Admission**: a duplicate or disallowed `Host` closes with `4403`. With `ws_security`, the JWT handshake decides (its close codes on failure); otherwise a disallowed `Origin` closes with `4403` and `require_authentication` without an identity closes with `4401`. Plain HTTP requests get `426 Upgrade Required`.
- **Relay & live context updates**: the bridge sends its own `setup` frame (including `sessionResumption` when `session_resumption_handle` or `context.metadata["live_resumption_handle"]` is set, model resource name, response modalities, system instruction, and `functionDeclarations` from the `AgentRuntime` agent, or the default member of an `AgentGroup`, merged with `ToolRegistry` tools) and drops any client `setup` frame. Frames above `max_message_bytes` close the socket with `1009`. When `enable_live_context_updates` is `True`, `GeminiLiveBridge.send_context_update` and `GeminiLiveSession.send_context_update` (plus optional `context_update_provider` callbacks after tool runs) send deduplicated `clientContent` and tool-declaration updates upstream. Upstream `sessionResumptionUpdate` frames refresh `GeminiLiveSession.resumption_handle` and `resumable`, and `goAway` frames update `go_away_time_left`.
- **Background tool calls & barge-in cancellation**: upstream `toolCall` frames dispatch concurrently inside `vertebra.utils.concurrency.TaskGroup` bounded by `max_concurrent_tool_calls`, answering each call with a `toolResponse` frame. Each call runs `Tool.authorize`, then, if `should_confirm` is true, creates an `AsyncConfirmationGate` ticket owned by the caller. Without an `approval_handler` the response is an error carrying `confirmationRequired` and `confirmationToken`; a handler returning anything but `"approve"` rejects the ticket. Approved tickets are consumed once and bound to the tool name and arguments before `Tool.call` runs under a telemetry span. Upstream `toolCallCancellation` frames cancel matching in-flight tool scopes immediately on barge-in before their `toolResponse` is sent.

[^a2ui-protocol]: `src/py/vertebra/agent/ui/a2ui.py` — A2UI v1.0 capability negotiation, renderer data model accessors, and A2A extension helpers.
[^a2ui-builder]: `src/py/vertebra/agent/ui/builder.py::Surface` — `Surface`, `SurfaceTemplate`, component structs, and A2UI message projection.
[^a2ui-html]: `src/py/vertebra/agent/ui/html_fallback.py::render_sep1865_html` — Escaped SEP-1865 HTML fallback with a restrictive CSP.
[^a2ui-models]: `src/py/vertebra/agent/mcp/models.py` — `A2UI_*` protocol constants.
[^a2ui-registry]: `src/py/vertebra/agent/mcp/registry/core.py::ToolRegistry.mcp_tool_visible` — SEP-1865 and A2UI visibility, `a2ui_binding`, and `has_a2ui_surface`.
[^a2ui-service]: `src/py/vertebra/agent/mcp/service.py::MCPCore` — `_prepare_a2ui_tool_call` reserved-tool gate and renderer data model scoping.
[^a2ui-server]: `src/py/vertebra/agent/mcp/server.py::MCPServer` — `tool(ui=...)` resource registration and `_merge_ui_meta`.
[^a2ui-ts]: `src/ts/vertebra-client/src/agent/a2ui.ts::A2UISurfaceStore` — TypeScript A2UI surface store, projection, and HTML rendering.
[^aistudio-exporter]: `src/py/vertebra/agent/aistudio/exporter.py::export_aistudio_app` — AI Studio Build project generation for Python and Node 22 runtimes.
[^aistudio-cli]: `src/py/vertebra/cli/ai/__init__.py::export` — `vtb ai export` options.
[^gemini-live]: `src/py/vertebra/agent/live/gemini.py::GeminiLiveBridge` — Gemini Live WebSocket relay, server-side credentials, and confirmed tool dispatch.
[^a2ui-spec]: A2UI v1.0 specification — protocol messages, MCP extension, and A2A extension.
[^export-child]: `src/py/tests/unit/agent/test_aistudio_export.py::_node_command` — Node executable selection and server teardown.
