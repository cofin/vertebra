---
type: Concept
title: "TypeScript Client SDK Limitations"
description: "Verified bugs, missing code gaps, intentional design choices, and browser or runtime constraints across @vertebra/client (src/ts/vertebra-client/) audited for issue #427."
status: stable
tags:
  - domains
  - frontend
  - typescript
  - client
  - limitations
generated:
  by: agent:executor
  at: "2026-12-15T14:50:00Z"
verified:
  - by: agent:executor
    at: "2026-12-15T14:50:00Z"
    commit: 0e778744
sources:
  - id: pkg-json
    resource: repo:src/ts/vertebra-client/package.json
    title: "Package manifest with version 0.12.0, 19 exports, peer dependencies, and zero runtime dependencies"
  - id: tsup-config
    resource: repo:src/ts/vertebra-client/tsup.config.ts
    title: "ESM-only tsup build configuration with sourcemap disabled"
  - id: client-ts
    resource: repo:src/ts/vertebra-client/src/client/client.ts::HttpClient
    title: "Core HttpClient headers, URL builder, timeout, Retry-After, and lazy WebSocket lifecycle"
  - id: retry-ts
    resource: repo:src/ts/vertebra-client/src/client/retry.ts::computeBackoffDelay
    title: "Exponential backoff cap of 30_000 ms for HTTP retries"
  - id: errors-ts
    resource: repo:src/ts/vertebra-client/src/client/errors.ts::throwParsedError
    title: "HTTP error body parser reading message/error and field_errors/errors only"
  - id: lru-set-ts
    resource: repo:src/ts/vertebra-client/src/internal/lru_set.ts::BoundedKeySet
    title: "Insertion-order FIFO bounded string set shared by SSE and WebSocket clients"
  - id: sse-events-ts
    resource: repo:src/ts/vertebra-client/src/internal/sse_events.ts::readSseEvents
    title: "Fetch SSE parser retaining only data and event fields"
  - id: async-runner-ts
    resource: repo:src/ts/vertebra-client/src/internal/async_runner.ts::runTrackedMutation
    title: "Mutation state helper without concurrency sequence guards"
  - id: router-ts
    resource: repo:src/ts/vertebra-client/src/router.ts::createRoutes
    title: "URL builder, path-traversal guards, query serializer, and SSR wsUrl fallback"
  - id: sse-ts
    resource: repo:src/ts/vertebra-client/src/sse.ts::SseClient
    title: "EventSource SSE client, query parameter appending, and idempotency handling"
  - id: ws-ts
    resource: repo:src/ts/vertebra-client/src/websocket.ts::WebSocketClient
    title: "Managed WebSocket pub/sub client, subprotocol ticket auth, and binary mode limits"
  - id: hmr-ts
    resource: repo:src/ts/vertebra-client/src/hmr/index.ts::HotReloadClient
    title: "CSS-only hot reload client, error overlay wiring, and hardcoded reconnect constants"
  - id: hmr-rs
    resource: repo:src/rs/vertebra-http/src/hmr.rs::HmrEventKind
    title: "Server HMR event enum omitting an error event variant"
  - id: acp-client-ts
    resource: repo:src/ts/vertebra-client/src/acp/client.ts::ACPClient
    title: "WebSocket-only ACP client, server RPC dispatch, and single-use session lifecycle"
  - id: acp-parsers-ts
    resource: repo:src/ts/vertebra-client/src/acp/parsers.ts::buildClientCapabilities
    title: "ACP capability builder, query parameter appender, and socket frame decoder"
  - id: acp-types-ts
    resource: repo:src/ts/vertebra-client/src/acp/types.ts::ACP_PROTOCOL_VERSION
    title: "ACP protocol version and default request/connect timeout constants"
  - id: acp-service-py
    resource: repo:src/py/vertebra/agent/acp/service.py
    title: "Python ACP server invoking fs/* and terminal/* client RPCs when advertised"
  - id: acp-routes-py
    resource: repo:src/py/vertebra/agent/acp/routes.py::ACPMount
    title: "Python ACP mount supporting Streamable HTTP alongside WebSocket"
  - id: mcp-ts
    resource: repo:src/ts/vertebra-client/src/agent/mcp.ts::MCPClient
    title: "MCP client transport negotiation, shared connecting promise, and tool filtering"
  - id: mcp-protocol-ts
    resource: repo:src/ts/vertebra-client/src/agent/mcp_protocol.ts
    title: "MCP session protocol versions and x-mcp-header validation"
  - id: agent-json-ts
    resource: repo:src/ts/vertebra-client/src/agent/json.ts::consumeRpcSse
    title: "RPC SSE frame reader throwing on zero-event streams"
  - id: a2a-ts
    resource: repo:src/ts/vertebra-client/src/agent/a2a.ts::A2AClientOptions
    title: "JSON-RPC-only A2A client, Agent Card discovery, and stream error handling"
  - id: agent-stream-ts
    resource: repo:src/ts/vertebra-client/src/agent/stream.ts::AgentStreamClient
    title: "Agent chat stream client omitting resp.ok checks and URL encoding"
  - id: agent-workflow-ts
    resource: repo:src/ts/vertebra-client/src/agent/workflow.ts::WorkflowLiveSubscriber
    title: "Workflow live-state subscriber hardcoding room name and hiding liveClient"
  - id: a2ui-types-ts
    resource: repo:src/ts/vertebra-client/src/agent/a2ui/types.ts::A2UI_STANDARD_CATALOG_IDS
    title: "A2UI catalog IDs and structural component keys"
  - id: a2ui-pointer-ts
    resource: repo:src/ts/vertebra-client/src/agent/a2ui/pointer.ts::updateAtPointer
    title: "JSON Pointer mutator and A2UI action payload builder"
  - id: a2ui-render-ts
    resource: repo:src/ts/vertebra-client/src/agent/a2ui/render.ts::sanitizeUrl
    title: "A2UI URL sanitizer, projection walker, and 9-component HTML renderer"
  - id: a2ui-store-ts
    resource: repo:src/ts/vertebra-client/src/agent/a2ui/store.ts::A2UISurfaceStore
    title: "Pure A2UI surface state store without validation or transport wiring"
  - id: apex-ts
    resource: repo:src/ts/vertebra-client/src/apex/index.ts::ApexOfflineOutbox
    title: "APEX offline outbox float64 HLC calculation and regex island parser"
  - id: arrow-ts
    resource: repo:src/ts/vertebra-client/src/arrow.ts::ArrowStreamClient
    title: "Arrow IPC byte fetcher without streaming decode or full HeadersInit support"
  - id: csrf-ts
    resource: repo:src/ts/vertebra-client/src/csrf.ts::csrfFetch
    title: "Standalone CSRF fetch helper, origin checks, and foreign Request normalization"
  - id: live-ts
    resource: repo:src/ts/vertebra-client/src/live/index.ts::LiveStateClient
    title: "Binary delta LiveState client, HLC saturation, and unimplemented action opcodes"
  - id: store-ts
    resource: repo:src/ts/vertebra-client/src/store/index.ts::SessionStore
    title: "Minimal user-prefixed localStorage session store and global singleton"
  - id: webmcp-ts
    resource: repo:src/ts/vertebra-client/src/webmcp.ts::createHeaderTrust
    title: "WebMCP manifest loader, header trust check, and fail-closed confirmation gate"
  - id: wasm-ts
    resource: repo:src/ts/vertebra-client/src/wasm.ts::WASMClient
    title: "Browser WebAssembly execution bridge and linear-memory call helpers"
  - id: telemetry-ts
    resource: repo:src/ts/vertebra-client/src/telemetry.ts::TraceContext
    title: "W3C traceparent parser, random hex generator, and header injector"
  - id: react-ts
    resource: repo:src/ts/vertebra-client/src/react/index.tsx::useQuery
    title: "React 19 Suspense query, mutation, and ClientProvider hooks"
  - id: react-cache-ts
    resource: repo:src/ts/vertebra-client/src/react/cache.ts::QueryCache
    title: "Global unbounded QueryCache with epoch stability and prefix invalidation"
  - id: vue-ts
    resource: repo:src/ts/vertebra-client/src/vue/index.ts::provideClient
    title: "Vue 3 query/mutation composables and shallow input watching"
  - id: svelte-ts
    resource: repo:src/ts/vertebra-client/src/svelte/index.ts::createQuery
    title: "Svelte store-based query helper without reactive input or enabled tracking"
  - id: angular-ts
    resource: repo:src/ts/vertebra-client/src/angular/index.ts::injectQuery
    title: "Angular ClientService and injectQuery signal effect helper"
  - id: htmx-ts
    resource: repo:src/ts/vertebra-client/src/htmx/index.ts::initHtmx
    title: "HTMX 2 document event integration and CSRF header helper"
  - id: vite-ts
    resource: repo:src/ts/vertebra-client/src/vite/index.ts::buildManifestModule
    title: "Vite virtual manifest plugin emitting route maps without TypeScript types"
  - id: frontend-assets-py
    resource: repo:src/py/vertebra/framework/frontend/assets.py::_FALLBACK_CLIENT_SUBPATHS
    title: "Authoritative 19-entry @vertebra/client subpath export fallback table"
  - id: skill-ts-client
    resource: repo:.agents/skills/typescript-client/SKILL.md
    title: "TypeScript client skill file with stale version and subpath count"
  - id: doc-bundler-sdk
    resource: repo:.agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md
    title: "Frontend domain guide citing 18 subpath exports and omitting ./acp"
---

# TypeScript Client SDK Limitations

<!-- truth: start -->
- `@vertebra/client` (`0.12.0`, zero runtime dependencies, ESM-only, `19` exports: `.` plus `18` subpaths) leaves MessagePack, Arrow decoding, and peer frameworks to callers [^pkg-json] [^tsup-config].
- `ApexOfflineOutbox.nextHlc` computes `lastWallMs * 65536 + logicalCounter` in IEEE-754 float64, overflowing 53-bit precision for timestamps after May 1974 (ULP `16` in 2026) and discarding the lower 4 bits of `logicalCounter` [^apex-ts].
- `AgentStreamClient.requestJson` never checks `resp.ok` (4xx/5xx JSON resolves as success), and `approveConfirmation`, `rejectConfirmation`, and `getSessionHistory` interpolate path parameters without `encodeURIComponent` [^agent-stream-ts].
- `A2UI` `sanitizeUrl` permits any string starting with `"/"`, including protocol-relative `"//"` URLs [^a2ui-render-ts].
- `WebMCP` `createHeaderTrust` returns `() => true` for inline manifests (`manifestBase === null`), forwarding custom headers to any tool endpoint origin without consulting `trustedOrigins` [^webmcp-ts].
- `ACPClient` handles only `session/request_permission` (rejecting advertised `fs/*` and `terminal/*` RPCs with `-32601`), omits WSS/origin checks on `connectToken`, never sets `socket.binaryType = "arraybuffer"` (so `Blob` frames fail parsing), and supports one-shot WebSocket connections only [^acp-client-ts] [^acp-parsers-ts] [^acp-service-py] [^acp-routes-py].
- `HttpClient` overwrites caller `content-type` and `accept` with `"application/json"`, checks `GET`/`HEAD` case-sensitively in `buildUrl`, treats `timeout: 0` as `30000` ms, leaves `Retry-After` seconds uncapped, and omits `close()`, CSRF injection, and WebSocket options [^client-ts] [^retry-ts].
- `LiveStateClient` declares `ActionCall` and `ActionResult` opcodes with no sender or handler, applies `ObjectReplace` to one field like `FieldSet`, exposes no `deleteField()`, saturates `HybridLogicalClock` at `0xffff`, and omits connection/error hooks [^live-ts].
- `readSseEvents` drops `id:` and `retry:` fields (affecting `MCPClient`, `A2AClient`, and `AgentStreamClient`), and `SseClient.buildConnectionUrl` appends query parameters without stripping duplicates or preserving `#fragment` [^sse-events-ts] [^sse-ts].
- `ArrowStreamClient` buffers full responses via `arrayBuffer()`, drops non-plain `HeadersInit` entries, and performs no streaming or Arrow decoding [^arrow-ts].
- `initHtmx` leaks duplicate `document` listeners without `dispose()`, copies `config.headers` onto cross-origin requests, ignores most `ClientConfig` fields, and sets JSON `Content-Type` without serializing form params [^htmx-ts].
- `buildManifestModule` in `@vertebra/client/vite` emits route maps only (no TypeScript types), swallows load failures into an empty stub, and misses invalidation on first poll recovery after startup failure [^vite-ts].
- Framework adapters lack `AbortSignal` cancellation, `ClientCallOptions`, and realtime hooks; Vue re-fetches falsy payloads and watches shallowly, Svelte ignores reactive `input`/`enabled`, Angular omits `enabled` from `effect()`, and React uses an unbounded global `QueryCache` that drops failed promises immediately [^react-ts] [^react-cache-ts] [^vue-ts] [^svelte-ts] [^angular-ts].
- Browser APIs constrain `EventSource` (GET-only, no custom headers, no `retry:` read access), `WebSocket` (no custom `Authorization` header), `CSRF` (cannot read `HttpOnly` cookies), `WebMCP` (experimental `modelContext`), and `WebAssembly` (no fuel preemption or `memory.grow()` cap hook) [^sse-ts] [^ws-ts] [^csrf-ts] [^webmcp-ts] [^wasm-ts].
<!-- truth: end -->

This chapter documents verified defects, missing capabilities, intentional design decisions, and external runtime limits across `@vertebra/client` (`src/ts/vertebra-client/`) for issue `#427`. Related chapters cover [Frontend Bundler, Codegen & Client SDK Domain](bundler-and-client-sdk.md), [Client, Bundler, WASM, and Packaging Limitations](client-and-packaging-limitations.md), [WASM Plugin Host & Browser Bridge](wasm.md), [LiveState](../framework/live-state.md), and [MCP Limitations](../agent/mcp-limitations.md).

## Verified Bugs and Missing Code Gaps

### Core Client and Internal Utilities (`src/client/*`, `src/internal/*`)

- **Unconditional JSON header overwrite and narrow codecs**: `buildNormalizedHeaders` (lines 448-458) and `mergeNormalizedHeaders` (lines 460-471) overwrite caller `content-type` and `accept` values with `"application/json"` in both `config.headers` and `options.headers` [^client-ts]. `buildBasePreparedRequest` (line 276) encodes request bodies with `JSON.stringify` only (no `FormData`, `Blob`, `ArrayBuffer`, `URLSearchParams`, `ReadableStream`, or plain text), and `decodeResponseBody` (lines 391-403) parses JSON only when `content-type` contains `"application/json"` (returning `application/problem+json` as raw text).
- **Case-sensitive `GET`/`HEAD` check**: `HttpClient.buildUrl` (line 355) tests `method === "GET" || method === "HEAD"`, so lowercase `"get"` or `"head"` serializes `input` as a JSON request body rather than query parameters, unlike `buildBasePreparedRequest` (line 268) which uppercases `method` [^client-ts].
- **Timeout cannot be disabled**: `HttpClient` constructor (line 48: `config.timeout || 30000`) and `callWithResponse` (line 102: `options.timeout || this.config.timeout`) treat `0` as falsy and fall back to `30000` ms [^client-ts].
- **Uncapped and unclamped `Retry-After`**: `parseRetryDelay` (lines 575-589) converts numeric `Retry-After` headers directly via `seconds * 1000` with no upper cap (unlike `computeBackoffDelay`, which caps at `30_000` ms at line 5) and no lower clamp for negative values [^client-ts] [^retry-ts].
- **Placeholder mismatch against router**: `interpolatePathAndQuery` (lines 518-543) handles only `{key}` placeholders and omits `{key:type}`, `{*wildcard}`, `:param`, and the path-traversal checks enforced by `interpolateRoutePath` [^client-ts] [^router-ts].
- **Retries on non-bearer unsafe methods**: `buildBasePreparedRequest` (line 270) permits retries on unsafe HTTP methods when `bearerProtected` is false (default `maxAttempts: 3`, statuses `[408, 429, 500, 502, 503, 504]`, lines 54-58) without adding an `Idempotency-Key` [^client-ts].
- **Lazy WebSocket lifecycle gaps**: `HttpClient.subscribe` (lines 143-169) passes no `WebSocketClientOptions` (`getAuthTicket`, `getAccessToken`, `connectSocket`, or reconnect options), swallows dynamic `import("../websocket")` rejections (line 161), and provides no `close()` or `dispose()` method on `HttpClient` to close `this.ws` [^client-ts].
- **Relative `baseURL` WebSocket URL derivation**: The `HttpClient` constructor (line 49) computes `${baseURL.replace(/^http/, "ws")}/__vertebra/ws`, yielding a relative path (such as `/api/__vertebra/ws`) rather than an absolute `ws://` or `wss://` URL when `baseURL` is relative [^client-ts].
- **Missing CSRF wiring and RFC 7807/9457 fields**: `HttpClient` does not inject CSRF headers (`csrfFetch` is standalone) [^client-ts] [^csrf-ts]. `throwParsedError` (lines 52-53) reads only `message`/`error` and `field_errors`/`errors`, ignoring RFC 7807/9457 `title` and `detail` [^errors-ts].
- **FIFO eviction labeled as LRU**: `BoundedKeySet` (lines 5-38) lives in `src/internal/lru_set.ts` but never promotes keys on `has()` or duplicate `add()`; eviction follows insertion order (FIFO) with a shared default capacity of `1024` across `SseClient` and `WebSocketClient` [^lru-set-ts].

### Router (`src/router.ts`)

- **URL builder only**: `interpolateRoutePath` (lines 191-224), `routeUrl` (lines 229-245), `wsUrl` (lines 251-269), and `createRoutes` (lines 275-293) provide no history or navigation router, route matching, `popstate`/`hashchange` listeners, optional params, regex constraints, runtime converter checks (`ParamTypeFromConverter` at lines 17-23 is type-only), or array/nested query serialization (`appendQuery` at lines 156-166 uses `String(v)`) [^router-ts]. `entry.method` is ignored.
- **Plaintext SSR WebSocket fallback**: `wsUrl` (line 263) falls back to `"ws://localhost"` (no port, no TLS) when `window` is undefined and `options.baseUrl` is omitted [^router-ts].

### Server-Sent Events (`src/sse.ts`, `src/internal/sse_events.ts`)

- **Fragment and duplicate query bug**: `SseClient.buildConnectionUrl` (lines 128-134) appends `${lastEventIdParam}=...` without removing an existing parameter of the same name or preserving `#fragment`, placing the query string after `#` [^sse-ts].
- **Missing lifecycle callbacks and controls**: `SseClient.onerror` (lines 110-114) closes and replaces `EventSource` on every error with no `onError`, `onConnectionChange`, or reconnect-exhausted callback (defaults: `maxReconnectAttempts = 20`, `baseDelayMs = 500`, `maxDelayMs = 30_000`, `MAX_IDEMPOTENCY_KEYS = 1024`, lines 23-26) [^sse-ts]. It offers no `AbortSignal`, `pause()`, `resetReconnect()`, wildcard listener, or option to disable `JSON.parse` (lines 144-150). Uncaught handler exceptions (lines 165-167) prevent later listeners from running.
- **Idempotency ignores `lastEventId`**: `SseClient.attachEventListener` (lines 151-157) deduplicates only on top-level `parsed.idempotencyKey` [^sse-ts].
- **Fetch SSE parser discards `id:` and `retry:`**: `readSseEvents` (line 46) ignores every SSE field except `data` and `event`, so `MCPClient`, `A2AClient`, and `AgentStreamClient` never track `Last-Event-ID` or honor server `retry:` hints [^sse-events-ts]. It also omits `content-type` validation.

### WebSocket (`src/websocket.ts`)

- **Silent outbound drops**: `WebSocketClient.sendFrame` (lines 379-383) and `publish` (lines 184-192) silently drop frames when disconnected or in binary mode, with no offline queue and a `void` return (unlike `sendBinary`, which returns `boolean`) [^ws-ts].
- **Missing error/close hooks and unmanaged connect timeout**: `socket.onerror = null` (line 322) leaves no `onError`, `onClose(code, reason)`, or reconnect-exhausted callback [^ws-ts]. Unmanaged browser sockets have no connect timeout unless `connectTimeoutMs` is passed (`DEFAULT_CONNECT_TIMEOUT_MS = 30_000` applies only when `managed`, lines 202-206). `handleIncomingMessage` (lines 416-418) does not wrap subscriber callbacks in `try/catch`.
- **Silent auth regex rejection**: `openManaged` (lines 248, 255) returns `null` when a ticket fails `/^[A-Za-z0-9_-]{1,512}$/` or a token fails `/^[A-Za-z0-9._~+/-]+=*$/`, halting reconnect identically to an intentional `null` return with no error signal [^ws-ts].
- **Protocol and binary-mode gaps**: `PubSubWireFrame` (lines 51-60) has no `ack`, `error`, or wildcard/pattern subscription handling [^ws-ts]. Binary mode skips JSON heartbeats and runs no liveness probe or timeout unless `binaryHeartbeat` is supplied (lines 291-292). `MAX_IDEMPOTENCY_KEYS = 1024` (line 74) is hardcoded. Binary frames other than `ArrayBuffer`/`ArrayBufferView` (such as `Blob`) are silently dropped (line 307).

### Hot Module Reload (`src/hmr/index.ts`)

- **CSS-only hot swap**: `HotReloadClient.handleUpdate` (lines 226-242) only hot-swaps `.css` `<link rel="stylesheet">` tags; any other file change triggers `window.location.reload()` [^hmr-ts].
- **Narrow CSS matching**: `hotSwapCss` (lines 244-257) matches by substring (`href.includes(path)`), updates only the first matching `<link>`, ignores `<style>` and `@import`, and reloads the page when no `<link>` matches [^hmr-ts].
- **Unreachable build/runtime error overlay**: `ServerMessage` (lines 7-17) and `onMessage` (lines 173-214) have no `"error"` event handler, and server `HmrEventKind` (lines 44-50) also omits an error variant [^hmr-ts] [^hmr-rs]. `showErrorOverlay` (lines 27-73) fires only when `hotSwapCss` throws, and `hideErrorOverlay` is never called on `connected` or `full-reload` (line 236 is skipped after line 234 returns).
- **Hardcoded defaults and missing error handler**: `DEFAULT_HMR_PATH = "/__vertebra/hmr"`, `RECONNECT_MAX_ATTEMPTS = 20`, `RECONNECT_BASE_MS = 1000`, `RECONNECT_MAX_MS = 30_000`, and `PING_TIMEOUT_MS = 45_000` (lines 19-23) are not configurable via `HotReloadOptions` (lines 82-88), and `ws.onerror` is never attached [^hmr-ts].

### Agent Client Protocol (`src/acp.ts`, `src/acp/*`)

- **Missing client RPC handlers vs capability flags**: `ACPClient.handleServerRequest` (lines 839-843) handles only `session/request_permission` and rejects every other server-initiated RPC with `-32601`, including `fs/read_text_file`, `fs/write_text_file`, `terminal/create`, `terminal/output`, `terminal/wait_for_exit`, `terminal/kill`, and `terminal/release` invoked by Python `src/py/vertebra/agent/acp/service.py` when advertised [^acp-client-ts] [^acp-service-py]. No handler hooks exist for non-browser hosts, yet `buildClientCapabilities` (lines 462-474) allows callers to advertise `fs` and `terminal` as `true` [^acp-parsers-ts].
- **Missing TLS/origin guard for `connectToken`**: `ACPClient.openSocket` (lines 421-431) and `appendQueryParameter` (lines 147-165) append `connectToken` without requiring `wss://` or matching an allowed origin (unlike `WebSocketClient.validateAuthTarget`), and `appendQueryParameter` falls back to string concatenation when URL parsing fails (lines 158-164) [^acp-client-ts] [^acp-parsers-ts].
- **Binary `Blob` frame parse failure**: `openSocket` never sets `socket.binaryType = "arraybuffer"`, and `decodeSocketPayload` (lines 169-174) rejects `Blob` payloads, so `handleRawMessage` (line 661) emits `JSONRPC_PARSE_ERROR` on binary WebSocket frames in browsers [^acp-client-ts] [^acp-parsers-ts].
- **Single-use WebSocket and no HTTP transport**: `ACPClient` supports WebSocket only (no Streamable HTTP client despite Python `ACPMount`), sends no ping/pong heartbeat, and transitions permanently to `"closed"` on close, error, or timeout with no reconnect (`connect()` at lines 175-177 throws) [^acp-client-ts] [^acp-routes-py].
- **Cancellation, notification, and option gaps**: Aborting `options.signal` on `prompt()` or `loadSession()` (lines 289-305, 366-394) rejects locally without sending `session/cancel` [^acp-client-ts]. `cancel()` (lines 397-399) is fire-and-forget, and `connect()` accepts no `AbortSignal`. `enqueueNotification` (lines 767-770) drops every notification except `"session/update"`, and `handleInboundResponse` (lines 724-728) holds response resolution while `pendingNotifications > 0` with no queue cap or handler timeout. `parseConfigOptions` (lines 237-275) drops options whose `type` is not `"select"`.
- **No capability or version enforcement**: `initialize()` (lines 225-247) caches any integer `protocolVersion` without checking compatibility, and session methods do not verify `agentCapabilities` [^acp-client-ts]. Defaults are `ACP_PROTOCOL_VERSION = 1`, `DEFAULT_REQUEST_TIMEOUT_MS = 300_000`, `DEFAULT_CONNECT_TIMEOUT_MS = 30_000`, and `listSessions` `limit: 50` (line 315) [^acp-types-ts] [^acp-client-ts].

### Agent SDK (`src/agent/*`)

- **`MCPClient` (`src/agent/mcp.ts`, `src/agent/mcp_protocol.ts`, `src/agent/json.ts`)**:
  - No standalone GET SSE relay exists for server-initiated events or requests outside POST response streams; `parseMcpJsonRpcResponse` (lines 189-217) closes each stream after one response and routes session-mode server requests (`"id" in frame`, lines 200-208) to `onNotification` with no reply path [^mcp-ts].
  - `mode: "auto"` (`negotiate`, lines 237-252) falls back to session mode (`["2025-11-25", "2025-06-18", "2025-03-26"]`, `mcp_protocol.ts:6`) only on `-32022` (with a supported version) or HTTP `400` without stateless error codes (`-32020`, `-32021`, `-32022`), not on `404`, `405`, or `501` [^mcp-ts] [^mcp-protocol-ts].
  - `prepare` (lines 279-285) shares one `this.connecting` promise tied to the first caller's `AbortSignal`, so aborting the first caller fails concurrent callers [^mcp-ts].
  - Convenience methods `listTools`, `listResources`, `listPrompts`, `readResource`, `getPrompt`, `listSkills`, `getSkill` (lines 543-585), and `close()` (lines 527-541) accept no `MCPCallOptions`, `AbortSignal`, or `_meta` [^mcp-ts]. No wrappers exist for `resources/subscribe`, `resources/unsubscribe`, `resources/templates/list`, `logging/setLevel`, `completion/complete`, or `ping`.
  - `dispatchPost` (lines 171-182) omits `credentials`. `pollTask` (lines 604-632) tracks `submitted` input IDs only within one call (defaults: timeout `30_000` ms, interval `250` ms, floor `1` ms, `maxInputRounds = 10` at line 93). `rememberTools` (lines 464-478) silently removes tools with invalid `x-mcp-header` annotations from the returned list [^mcp-ts]. `consumeRpcSse` (lines 26-37) throws on zero-event streams and uses unguarded `JSON.parse` [^agent-json-ts].
- **`A2AClient` (`src/agent/a2a.ts`)**:
  - Supports `JSONRPC` binding only (line 146), omitting HTTP+JSON/REST and gRPC bindings [^a2a-ts].
  - `A2AClientOptions` (lines 4-11) omits `AbortSignal`, `headers`, `tokenProvider`, and auth hooks; `transport` accepts only `(req: Request)` [^a2a-ts].
  - Exposes only `SendMessage`, `SendStreamingMessage`, `GetTask`, `CancelTask`, and `SubscribeToTask` (lines 25-31), omitting `tasks/list`, `tasks/pushNotificationConfig/*`, and `agent/getAuthenticatedExtendedCard` [^a2a-ts].
  - `getAgentCard` (lines 115-162) fetches `${baseUrl || origin}/.well-known/agent-card.json` (dropping `endpoint` path prefixes and failing if both `baseUrl` and `endpoint` are unset) and caches one card/ETag without `Cache-Control` handling; `discoveredEndpoint` accepts any `http:` or `https:` URL without origin restrictions or `redirect: "manual"` [^a2a-ts].
  - `stream` (lines 202-222) has no reconnect or `Last-Event-ID` tracking and throws generic `Error("A2A stream reported an error")` on `eventName === "error"` (line 217); `a2aRpcResult` (lines 73-82) throws untyped `Error` without code, status, or data [^a2a-ts].
- **`AgentStreamClient` (`src/agent/stream.ts`)**:
  - `requestJson` (lines 39-46) omits a `resp.ok` check: HTTP 4xx/5xx JSON bodies resolve as success, and non-JSON error bodies throw `SyntaxError` [^agent-stream-ts].
  - `approveConfirmation`, `rejectConfirmation`, and `getSessionHistory` (lines 86-96) interpolate `token` and `sessionId` into URLs without `encodeURIComponent` [^agent-stream-ts].
  - Offers no `headers`, auth token, CSRF, `credentials`, timeout, or reconnect support; `runTurn`, `approveConfirmation`, `rejectConfirmation`, and `getSessionHistory` accept no `AbortSignal`; `streamChat` (lines 48-75) skips `content-type` validation, drops SSE `event:` and `id:` fields (`consumeSseStream`, line 11), returns silently when `resp.body` is null (line 8), and hardcodes paths [^agent-stream-ts].
- **`WorkflowLiveSubscriber` (`src/agent/workflow.ts`)**:
  - `roomName` (line 14) is unused; the default `LiveStateClient` hardcodes `"WorkflowLiveState"` (line 29) [^agent-workflow-ts]. `liveClient` is private with no `connectTransport`, mutation, or action API, and `dispose()` does not close an attached transport.
- **`A2UI` (`src/agent/a2ui/*`)**:
  - **Protocol-relative URL bypass**: `sanitizeUrl` (line 108) accepts any string starting with `"/"`, including protocol-relative `"//evil.example"`, unlike `csrf.ts` and `webmcp.ts` which restrict relative paths to a single leading slash [^a2ui-render-ts].
  - **Store and pointer gaps**: `A2UISurfaceStore` has no transport wiring, surface/component count cap, component deletion op, `message.version` check (lines 139-164), schema prop check, or `@checks` evaluation, and `deleteSurface` (lines 360-371) succeeds for unknown `surfaceId` [^a2ui-store-ts]. `handleUpdateDataModel` (lines 308-315) infers invalid array indices from `outcome.dataModel === existing.dataModel`, missing null/undefined deletes on invalid paths. `updateAtPointer` (line 202) coerces scalar intermediates to `{}` [^a2ui-pointer-ts].
  - **Renderer and payload limits**: `projectComponentNode` (lines 48-89) checks cycles via `visited` but not exponential diamond-DAG expansion, and copies `@accessibility`, `@metadata`, and `@checks` into `props` because `STRUCTURAL_COMPONENT_KEYS` (lines 20-26) omits them [^a2ui-render-ts] [^a2ui-types-ts]. `resolveChildIds` (lines 27-46) omits `children.template`. `renderNodeToHtml` (lines 141-188) supports 9 static component types (`Text`, `Button`, `Metric`, `Card`, `Table`, `Form`, `TextField`, `Image`, `Divider`) without action, input, disabled, or placeholder attributes. `createA2UIActionPayload` (lines 97-124) ignores `sendDataModel` [^a2ui-pointer-ts]. Note that `A2UI_STANDARD_CATALOG_IDS` (lines 7-16) lists both `v1_0` and `v1.0` URI variants rather than exact duplicate strings [^a2ui-types-ts].

### APEX (`src/apex/index.ts`)

- **Float64 HLC precision loss**: `ApexOfflineOutbox.nextHlc` (lines 56-64) computes `this.lastWallMs * 65536 + this.logicalCounter` using JS `number` (`Number.MAX_SAFE_INTEGER = 2^53 - 1 = 9,007,199,254,740,991`) [^apex-ts]. Any `nowMs > 137,438,953,471` (after May 1974) overflows 53-bit integer precision. For 2026 timestamps (around `1.797e12` ms, putting `nowMs * 2^16` in `[2^56, 2^57)`), the float64 ULP is `16`, silently discarding the bottom 4 bits of `logicalCounter`, breaking HLC ordering, and colliding `mutationId` (`${regionId}:${itemName}:${hlcTimestamp}`, lines 88, 108). `logicalCounter` also saturates at `0xffff` (line 61). (By contrast, `HybridLogicalClock` in `src/live/index.ts` uses `bigint`.)
- **Outbox and bridge limits**: `ApexOfflineOutbox` (lines 42-120) is memory-only (no `localStorage`/`IndexedDB` persistence or sync/flush transport, only `drain()`), hardcodes `maxCapacity = 512` outside `ApexRegionBridgeOptions` (line 137), and drops oldest entries via `shift()` (line 70) [^apex-ts]. `enqueueRowMutation` (lines 100-115) does not coalesce (unlike `enqueueItemMutation`). `ApexRegion` omits helpers for `row_upsert`, `row_delete`, `duality_patch`, and ETag conflicts. `writePageItem` (line 265) hardcodes `displayValue` to `undefined`. The 3-arg `dispatchDynamicAction` overload (lines 215-226) returns `false` without the `CustomEvent` fallback present in the 4-arg overload (lines 237-239).
- **Regex HTML parser**: `ApexRegion.parseIslands` and `parseIslandAttributes` (lines 140-196) parse `<vertebra-island ...>` tags with regular expressions (breaking on `>` inside attributes, unquoted attributes, HTML comments, or scripts), decode only `&quot;`, `&#x27;`, and `&amp;` (omitting `&lt;`, `&gt;`, `&apos;`, `&#39;`, and numeric entities), and turn `JSON.parse` failures into `props = {}` (lines 174-176) [^apex-ts]. The bridge returns descriptors only without mounting, hydration, or channel subscriptions.

### Arrow (`src/arrow.ts`)

- **No streaming/decoding and dropped `HeadersInit` entries**: `ArrowStreamClient.fetchBytes` (lines 50-65) buffers the entire response via `response.arrayBuffer()` (line 61) with no `ReadableStream`, batch iterator, or Arrow Table decoder [^arrow-ts]. Line 55 casts `init?.headers as Record<string, string>`, silently dropping `Headers` instances and tuple-array `HeadersInit` entries. It skips `content-type` validation, provides no timeout, retry, auth, or CSRF options, and throws plain `Error` (line 59). `hasIpcHeader` (lines 26-40) checks only 6 bytes (`"ARROW1"`, skipping bytes 6-7) or leading `0xffffffff`, validating no message framing or footer.

### CSRF (`src/csrf.ts`)

- **Standalone helper and foreign-realm drops**: `csrfFetch` (lines 440-478) does not integrate with `HttpClient`, does not retry on stale-token `403`, and does not expose `isTrustedOrigin`'s third `currentOrigin` parameter (line 280) [^csrf-ts]. Passing a custom `init.fetch` (line 473) bypasses `invokeNativeFetch` (no cross-realm `Request`/`URL`/`AbortSignal` normalization). `normalizeForeignRequest` (lines 370-390) drops `credentials`, `mode`, `cache`, `redirect`, `referrer`, `referrerPolicy`, and `integrity` from foreign-realm `Request` objects.

### LiveState (`src/live/index.ts`)

- **Unimplemented action opcodes and missing local delete**: `StateOpcode.ActionCall` (`0x06`) and `StateOpcode.ActionResult` (`0x07`) are declared (lines 11-12) alongside `callId?: bigint` (line 100), yet `LiveStateClient` has no `callAction()` sender or `ActionResult` handler (`applySingleDeltaToDraft` at lines 455-461 rejects `ActionCall`, `ActionResult`, and `SyncRequest`) [^live-ts]. `StateOpcode.ObjectReplace` (`0x03`, line 454) sets one `fieldId` identically to `FieldSet` rather than replacing the object. Clients have no `deleteField()` method (`mutate` and `batchMutate` at lines 283-343 emit only `FieldSet`).
- **HLC saturation and FNV-1a collisions**: `HybridLogicalClock` (lines 48-92) saturates `logical` at `0xffff` (lines 71, 83, 86, 88) instead of advancing `wallMs` [^live-ts]. `fieldIdFor` (lines 440-448) has no 32-bit FNV-1a collision detection.
- **Unknown-field drops, `syncMarks` FIFO assumption, and missing hooks**: `applySingleDeltaToDraft` (lines 468-471) drops values for unknown `fieldId` hashes while updating timestamps and returning `accepted: true` until a `SyncResponse` or `BatchPatch` supplies the string key [^live-ts]. `applyServerSnapshotState` (line 532) pops `this.syncMarks.shift()` in FIFO order, misaligning on out-of-order or unsolicited `SyncResponse` frames. `connectTransport` (lines 229-273) omits `onConnectionChange`, `onError`, and `isConnected()` (line 168 strips `onConnectionChange`), and `requestTicket` (lines 605-636) stops silently on 4xx (except 408/429), `SyntaxError`, or `TypeError`. `OfflineDeltaQueue` (lines 103-148) is memory-only (`maxEntries = 256`), coalesces only when `fieldId !== undefined`, and drops oldest entries silently. `notify()` (lines 561-566) lacks `try/catch`.

### Store (`src/store/index.ts`)

- **Minimal persistence and stale miss cache**: `SessionStore` (lines 7-86) persists only `user:`-prefixed keys to `localStorage` under `vtb:`; `temp:` and unprefixed keys remain memory-only and no `app:` prefix exists [^store-ts]. `loadedKeys` (lines 11, 34-35) caches misses permanently so later external `localStorage` writes are ignored. There is no cross-tab `storage` listener, quota/error callback (`console.warn` only, line 83), `clear()`, `keys()`, `has()`, `entries()`, TTL, schema validation, or per-key subscription (`subscribe` fires for all keys). The global `store` singleton (line 88) risks cross-request leakage if used during SSR.

### WebMCP (`src/webmcp.ts`)

- **Inline-manifest header trust bypass**: `createHeaderTrust` (lines 384-386) returns `() => true` when `manifestBase === null` (inline `WebMCPManifest`), forwarding custom `headers` (including secrets) to any tool `endpoint` origin without checking `trustedOrigins` [^webmcp-ts].
- **Unvalidated manifest and narrow options**: `loadWebMCPManifest` (line 376) casts `await resp.json() as WebMCPManifest` with no runtime schema check [^webmcp-ts]. `RegisterWebMCPOptions` (lines 93-107) omits `MCPClient` `mode`, `tokenProvider`, `traceContext`, `maxInputRounds`, and `onNotification`. `csrf` applies only to confirmation POSTs (lines 464-482), not manifest fetches (line 364) or `tools/call` (line 413), and `createMcpClientResolver` (line 420) reads `request.text()` with no `credentials` option.
- **Confirmation and disposal edge cases**: `handleConfirmationChallenge` (lines 491-528) performs one retry only (a second `-32003` propagates) and skips re-prompting when `alreadyConfirmed` is true (pre-flight `onConfirm` omits `confirmationToken` and `reason`, lines 500-521, 541-553) [^webmcp-ts]. `registerToolsInContext` (lines 656-662) returns tools silently with no warning when `document.modelContext`/`navigator.modelContext` is absent. `dispose()` (lines 766-778) calls `ctx.unregisterTool` without awaiting async failures (line 704). `resolveConfirmationUrl` (lines 261-289) leaves relative `option`/`default` confirmation URLs unresolved against `manifestBase` on same-origin endpoints.

### Framework Adapters

- **React (`src/react/index.tsx`, `src/react/cache.ts`)**:
  - `ClientProvider` (line 20) keys `useMemo` on `config` reference identity, recreating `HttpClient` and orphaning lazy WebSockets on inline config objects [^react-ts].
  - `useQuery` (lines 47-77) omits `AbortSignal`/cancellation, `refetch`, `retry`/`headers`/`requireBearer`/`retryUnauthorized`, `select`, `placeholderData`/`initialData`, polling, focus/reconnect refetch, and stale-while-revalidate (stale entries re-suspend), and mutates `inputRef.current = input` during render (lines 60-61) [^react-ts].
  - `QueryCache` (lines 33-206) keeps unbounded `entries`, `epochs`, and `keyVersions` maps with no LRU, GC, or max size [^react-cache-ts]. Failed promises are removed immediately (lines 117-126), causing refetch loops if no Error Boundary catches Suspense rejections. `canonicalize` (lines 8-23) overflows the stack on circular references and collapses `Map`/`Set` to `{}`. `invalidate(pattern)` (lines 150-174) uses `startsWith` on `"METHOD:path:JSON(input)"` (no path-only, glob, or regex matching). The global `queryCache` singleton (line 206) is the context default (SSR leak risk outside `ClientProvider`).
  - `useMutation` (lines 85-105) always calls global `cache.invalidate()` on success (line 99, no target keys or opt-out), omits `ClientCallOptions`, `data`, `reset()`, callbacks, unmount guards, and concurrency ordering (`runTrackedMutation` at lines 39-54 allows overlapping calls to overwrite `loading`/`error`) [^react-ts] [^async-runner-ts]. No realtime hooks (`useSubscription`, `useSse`, `useLiveState`, `useACP`) exist.
- **Vue (`src/vue/index.ts`)**:
  - Shallow `watch(() => toValue(input), ...)` (line 58) misses nested mutations on reactive objects [^vue-ts].
  - `if (enabled && !data.value)` (line 62) re-fetches valid falsy payloads (`0`, `""`, `false`) whenever `enabled` turns `true` [^vue-ts].
  - Omits caching, dedup, invalidation, `AbortSignal`/cancellation, `ClientCallOptions`, `onScopeDispose`, SSR state transfer, existing-`HttpClient` injection (`provideClient` takes `ClientConfig`), mutation `data`/`reset()`/callbacks/sequence guards, and realtime composables [^vue-ts].
- **Svelte (`src/svelte/index.ts`)**:
  - `createQuery` (lines 61-96) invokes `void refresh()` once eagerly (line 87) and never tracks reactive changes to function `input` or `options.enabled` (unlike Vue and Angular) [^svelte-ts].
  - Omits caching, dedup, invalidation, `AbortSignal`/cancellation, `ClientCallOptions`, existing-`HttpClient` injection, mutation `data`/`reset()`/callbacks/sequence guards, and realtime stores [^svelte-ts].
- **Angular (`src/angular/index.ts`)**:
  - `injectQuery` (lines 52-55) reads `input()` inside `effect()` without reading `options.enabled?.()`, so changing an `enabled` signal from `false` to `true` never triggers a fetch [^angular-ts]. `input` is required rather than optional.
  - `ClientService` (lines 6-21) requires imperative `init(config)` with no `provideVertebra()`, `EnvironmentProviders`, `InjectionToken`, or existing-`HttpClient` injection [^angular-ts].
  - Omits caching, dedup, invalidation, `AbortSignal`/`DestroyRef` cancellation, `ClientCallOptions`, mutation `data`/`reset()`/callbacks/sequence guards, and realtime helpers. (Local `const fetch` at line 37 also shadows global `fetch`.)
- **HTMX (`src/htmx/index.ts`)**:
  - `initHtmx` (lines 101-134) attaches two `document` listeners with no `dispose()` handle or idempotency guard, so repeated calls leak and stack handlers [^htmx-ts].
  - `Object.assign(headers, config.headers)` (lines 114-116) attaches all configured headers to cross-origin HTMX requests (only the CSRF header checks `isTrustedOrigin`, line 81) [^htmx-ts].
  - `HtmxConfig extends ClientConfig` (line 5), yet `initHtmx` ignores `baseURL`, `timeout`, `retry`, `wsURL`, `getAccessToken`, `onUnauthorized`, `credentials`, and `allowInsecureLoopback` [^htmx-ts].
  - Lines 121-123 set `headers["Content-Type"] = "application/json"` on every non-GET verb (including `HEAD`, `OPTIONS`, `DELETE`, `TRACE`, and `QUERY`) without form encoding, overwriting custom content types such as `text/plain` or `application/merge-patch+json`, and without serializing HTMX form params as JSON [^htmx-ts].
  - `htmx:responseError` (lines 128-133) only logs via `console.error`; `applyHtmxCsrfHeader` (line 81) skips CSRF when `detail.path` is not a string; no `hx-sse` or `hx-ws` helpers exist.
- **Vite (`src/vite/index.ts`)**:
  - `buildManifestModule` (lines 65-69) emits only `routes` and `websocketRoutes` objects with no TypeScript types, Zod/Valibot schemas, RPC clients, or `.d.ts` declarations despite the `"virtual:vertebra-types"` name [^vite-ts].
  - `load` (lines 125-138) swallows errors and emits `EMPTY_MANIFEST_MODULE`, allowing production builds to succeed with empty routes if the server is unreachable [^vite-ts].
  - `pollTypes` (lines 84-113) checks `if (lastVersion && version !== lastVersion)` (line 91), so recovering from an initially unreachable server sets `lastVersion` without invalidating the cached empty module [^vite-ts]. The `1000` ms `setInterval` (line 144) is hardcoded with no abort, timeout, in-flight dedup, or push channel, and `handleHotUpdate` (lines 148-155) is not debounced. No `server.proxy` helper, auth headers, `transformIndexHtml`, `buildStart`, or `import.meta.hot` handler exists. Missing `method` or `route` fields default silently to `"GET"` and `""` (lines 58-59).

### Additional SDK Modules (`src/wasm.ts`, `src/telemetry.ts`)

- **`WASMClient` (`src/wasm.ts`)**: `maxMemoryPages` (default `256`, 16 MiB) is checked only at instantiation (lines 17, 42-44, 65-67, 71-85), not after `memory.grow()` [^wasm-ts]. `instantiateStreaming` (line 61) compares `content-type === "application/wasm"` literally, so parameters or uppercase letters fall back to `instantiateBytes`. `callJson` (lines 87-121) and `callMsgpack` (lines 123-144) call `alloc`/`malloc` without `free`/`dealloc` (leaking linear memory unless the guest uses a resettable arena), skip `ptr === 0` OOM checks, and shift with signed `BigInt >> 32n` (producing a negative `outPtr` if bit 63 is set). `callMsgpack` returns a live view into `memory.buffer` that detaches after `memory.grow()`.
- **`TraceContext` (`src/telemetry.ts`)**: `parse` (line 35) checks `parts.length < 4`, accepting extra trailing segments on version `00` [^telemetry-ts]. It omits `tracestate`, falls back to `Math.random()` when `crypto.getRandomValues` is absent (`randomHex`, lines 5-15), and `injectHeader` (lines 69-88) leaves mixed-case `Traceparent` keys alongside lowercase `traceparent`.

## Intentional Design Choices

- **Zero runtime dependencies, ESM-only, optional peer frameworks**: `package.json` (`0.12.0`, `sideEffects: false`, `19` exports: `.` plus `18` subpaths) and `tsup.config.ts` (line 29: `sourcemap: false`, no CJS output) omit bundled MessagePack, Arrow decoders, and framework runtimes [^pkg-json] [^tsup-config]. Callers supply `LiveStateTransportCodec` (line 172) and Arrow decoding [^live-ts] [^arrow-ts].
- **Fail-closed security defaults**:
  - `HttpClient` restricts managed bearer auth to HTTPS (or explicit `allowInsecureLoopback` on `localhost`, `127.0.0.1`, or `[::1]`), sets `credentials: "omit"` on bearer calls, defaults `redirect: "manual"`, and limits automatic 401 replay and retries to `GET`/`HEAD` (lines 185-199, 271, 278, 280) [^client-ts].
  - `ACPClient` rejects JSON-RPC batches (lines 677-680), defaults `clientCapabilities` to `fs=false` and `terminal=false`, and cancels permission requests when `onPermissionRequest` is absent or throws (lines 851-859) [^acp-client-ts] [^acp-parsers-ts].
  - `WebMCP` fails closed with `WebMCPConfirmationDeclinedError` when neither `onConfirm` nor `globalThis.confirm` is present [^webmcp-ts].
  - `CSRF` enforces exact origin matching (no wildcards, paths, or credentials) and treats `GET`, `HEAD`, `OPTIONS`, `TRACE`, and `QUERY` as safe methods (lines 11, 257-268) [^csrf-ts].
  - `Router` rejects empty segments, `.`, `..`, `\`, `\0`, and up to four layers of percent-encoded traversal (lines 96-154) [^router-ts].
  - `MCPClient` sends `redirect: "manual"` (line 175) and rejects `x-mcp-header` inside `$ref` or combinators (lines 136-156) [^mcp-ts] [^mcp-protocol-ts].
- **LiveState wire scope**: `LiveStateClient` intentionally omits history replay (`replay_since`) and reconnects with `SyncRequest`; `BatchPatch` intentionally omits field deletions [^live-ts].
- **Adapter design choices**:
  - React targets React 19 `use()` and Suspense (`peerDependencies.react: "^19.0.0"`); `staleTime: 0` caches indefinitely per render epoch until `invalidate()` [^pkg-json] [^react-ts] [^react-cache-ts].
  - Svelte uses `svelte/store` (line 2) rather than Svelte 5 runes so the module compiles as plain `.ts`, despite `peerDependencies.svelte: "^5.0.0"` [^svelte-ts] [^pkg-json].
  - Angular calls `Injectable({ providedIn: "root" })(ClientService)` (line 21) directly to avoid `experimentalDecorators` (`peerDependencies["@angular/core"]: "^22.0.0"`, where `effect()` requires an injection context) [^angular-ts] [^pkg-json].
  - Vite declares `peerDependencies.vite: "^8.0.0"` [^pkg-json].
  - HTMX targets HTMX 2 (`detail.verb` with `detail.method` fallback) and is an SSR no-op when `document` is undefined (line 102) [^htmx-ts].
  - HMR has zero import side effects (`initHotReload()` must be called explicitly, lines 3-5) [^hmr-ts].

## External Browser, Runtime, and Protocol Constraints

- **Browser `EventSource` API (`src/sse.ts`)**: Browser `EventSource` supports `GET` only, forbids custom headers (such as `Authorization`), cannot attach `Last-Event-ID` on reconnect (requiring `lastEventIdQueryParam` query parameters), cannot expose server `retry:` directives, and requires per-event listeners (no wildcard) [^sse-ts]. `connect()` is an SSR no-op when `EventSource` is undefined (line 96).
- **Browser `WebSocket` authentication (`src/websocket.ts`, `src/acp/client.ts`)**: Browser `WebSocket` cannot send custom `Authorization` headers [^ws-ts] [^acp-client-ts]. `WebSocketClient` uses `vertebra.ticket.<ticket>` subprotocols (lines 245-251) and leaves native header auth to caller-supplied `connectSocket`; `ACPClient` uses a single-use query parameter (`connectToken`, with `RESERVED_CONNECT_TOKEN_PARAMS` blocking `access_token`, `authorization`, `bearer`, `jwt`, and `token` at lines 29-35) [^acp-parsers-ts]. `WebSocketClient.connect()` is an SSR no-op when neither `WebSocket` nor `connectSocket` exists (line 196).
- **Browser `HttpOnly` cookies and SSR (`src/csrf.ts`)**: JavaScript cannot read `HttpOnly` cookies, so CSRF token lookup requires a `<meta>` tag or `globalThis.__VERTEBRA_CSRF_TOKEN__` (lines 126-132, 142-160) and returns `null` during SSR [^csrf-ts].
- **Emerging WebMCP browser global (`src/webmcp.ts`)**: `WebMCP` depends on the non-standard `document.modelContext ?? navigator.modelContext` browser API (lines 134-147, 306-335), which is absent in most runtimes [^webmcp-ts].
- **Browser WebAssembly API (`src/wasm.ts`)**: JavaScript `WebAssembly` provides no fuel or epoch preemption, no `memory.grow()` limit hook, and no WASI sandbox, unlike Python `WASMPluginHost` [^wasm-ts].

## Documentation Drift Observed

- `.agents/skills/typescript-client/SKILL.md` (lines 7-8) lists `v0.3.0` and `16` subpaths (omitting `./csrf` and `./acp`), while `package.json` is `0.12.0` with `19` exports (`.` plus `18` subpaths) [^skill-ts-client] [^pkg-json].
- `.agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md` (line 133) cites `18` subpath exports and omits `./acp`; `_FALLBACK_CLIENT_SUBPATHS` in `src/py/vertebra/framework/frontend/assets.py` (lines 44-64) already lists all `19` exports [^doc-bundler-sdk] [^frontend-assets-py].

## Audit Scope

This audit covers source modules under `src/ts/vertebra-client/src/`, `package.json`, `tsup.config.ts`, and cross-checked Python and Rust contracts for issue `#427`. Generated and vendored directories (`node_modules/` and `dist/`) were skipped. `ApexOfflineOutbox.nextHlc` precision loss was verified analytically (`Number.MAX_SAFE_INTEGER = 2^53 - 1`; for `nowMs` around `1.797e12`, `nowMs * 2^16` lies in `[2^56, 2^57)` with float64 ULP `2^(56-52) = 16`).

[^pkg-json]: `src/ts/vertebra-client/package.json`: Package manifest with version 0.12.0, 19 exports, peer dependencies, and zero runtime dependencies.
[^tsup-config]: `src/ts/vertebra-client/tsup.config.ts`: ESM-only tsup build configuration with sourcemap disabled.
[^client-ts]: `src/ts/vertebra-client/src/client/client.ts`: Core `HttpClient` headers, URL builder, timeout, `Retry-After`, and lazy WebSocket lifecycle.
[^retry-ts]: `src/ts/vertebra-client/src/client/retry.ts`: Exponential backoff cap of `30_000` ms for HTTP retries.
[^errors-ts]: `src/ts/vertebra-client/src/client/errors.ts`: HTTP error body parser reading `message`/`error` and `field_errors`/`errors` only.
[^lru-set-ts]: `src/ts/vertebra-client/src/internal/lru_set.ts`: Insertion-order FIFO `BoundedKeySet` shared by SSE and WebSocket clients.
[^sse-events-ts]: `src/ts/vertebra-client/src/internal/sse_events.ts`: Fetch SSE parser retaining only `data` and `event` fields.
[^async-runner-ts]: `src/ts/vertebra-client/src/internal/async_runner.ts`: Mutation state helper without concurrency sequence guards.
[^router-ts]: `src/ts/vertebra-client/src/router.ts`: URL builder, path-traversal guards, query serializer, and SSR `wsUrl` fallback.
[^sse-ts]: `src/ts/vertebra-client/src/sse.ts`: `EventSource` SSE client, query parameter appending, and idempotency handling.
[^ws-ts]: `src/ts/vertebra-client/src/websocket.ts`: Managed WebSocket pub/sub client, subprotocol ticket auth, and binary mode limits.
[^hmr-ts]: `src/ts/vertebra-client/src/hmr/index.ts`: CSS-only hot reload client, error overlay wiring, and hardcoded reconnect constants.
[^hmr-rs]: `src/rs/vertebra-http/src/hmr.rs`: Server `HmrEventKind` enum omitting an error event variant.
[^acp-client-ts]: `src/ts/vertebra-client/src/acp/client.ts`: WebSocket-only `ACPClient`, server RPC dispatch, and single-use session lifecycle.
[^acp-parsers-ts]: `src/ts/vertebra-client/src/acp/parsers.ts`: ACP capability builder, query parameter appender, and socket frame decoder.
[^acp-types-ts]: `src/ts/vertebra-client/src/acp/types.ts`: ACP protocol version and default request/connect timeout constants.
[^acp-service-py]: `src/py/vertebra/agent/acp/service.py`: Python ACP server invoking `fs/*` and `terminal/*` client RPCs when advertised.
[^acp-routes-py]: `src/py/vertebra/agent/acp/routes.py`: Python `ACPMount` supporting Streamable HTTP alongside WebSocket.
[^mcp-ts]: `src/ts/vertebra-client/src/agent/mcp.ts`: `MCPClient` transport negotiation, shared connecting promise, and tool filtering.
[^mcp-protocol-ts]: `src/ts/vertebra-client/src/agent/mcp_protocol.ts`: MCP session protocol versions and `x-mcp-header` validation.
[^agent-json-ts]: `src/ts/vertebra-client/src/agent/json.ts`: RPC SSE frame reader throwing on zero-event streams.
[^a2a-ts]: `src/ts/vertebra-client/src/agent/a2a.ts`: JSON-RPC-only A2A client, Agent Card discovery, and stream error handling.
[^agent-stream-ts]: `src/ts/vertebra-client/src/agent/stream.ts`: `AgentStreamClient` omitting `resp.ok` checks and URL encoding.
[^agent-workflow-ts]: `src/ts/vertebra-client/src/agent/workflow.ts`: `WorkflowLiveSubscriber` hardcoding room name and hiding `liveClient`.
[^a2ui-types-ts]: `src/ts/vertebra-client/src/agent/a2ui/types.ts`: A2UI catalog IDs and structural component keys.
[^a2ui-pointer-ts]: `src/ts/vertebra-client/src/agent/a2ui/pointer.ts`: JSON Pointer mutator and A2UI action payload builder.
[^a2ui-render-ts]: `src/ts/vertebra-client/src/agent/a2ui/render.ts`: A2UI URL sanitizer, projection walker, and 9-component HTML renderer.
[^a2ui-store-ts]: `src/ts/vertebra-client/src/agent/a2ui/store.ts`: Pure A2UI surface state store without validation or transport wiring.
[^apex-ts]: `src/ts/vertebra-client/src/apex/index.ts`: `ApexOfflineOutbox` float64 HLC calculation and regex island parser.
[^arrow-ts]: `src/ts/vertebra-client/src/arrow.ts`: `ArrowStreamClient` byte fetcher without streaming decode or full `HeadersInit` support.
[^csrf-ts]: `src/ts/vertebra-client/src/csrf.ts`: Standalone CSRF fetch helper, origin checks, and foreign `Request` normalization.
[^live-ts]: `src/ts/vertebra-client/src/live/index.ts`: Binary delta `LiveStateClient`, HLC saturation, and unimplemented action opcodes.
[^store-ts]: `src/ts/vertebra-client/src/store/index.ts`: Minimal user-prefixed `localStorage` session store and global singleton.
[^webmcp-ts]: `src/ts/vertebra-client/src/webmcp.ts`: WebMCP manifest loader, header trust check, and fail-closed confirmation gate.
[^wasm-ts]: `src/ts/vertebra-client/src/wasm.ts`: Browser WebAssembly execution bridge and linear-memory call helpers.
[^telemetry-ts]: `src/ts/vertebra-client/src/telemetry.ts`: W3C `traceparent` parser, random hex generator, and header injector.
[^react-ts]: `src/ts/vertebra-client/src/react/index.tsx`: React 19 Suspense query, mutation, and `ClientProvider` hooks.
[^react-cache-ts]: `src/ts/vertebra-client/src/react/cache.ts`: Global unbounded `QueryCache` with epoch stability and prefix invalidation.
[^vue-ts]: `src/ts/vertebra-client/src/vue/index.ts`: Vue 3 query/mutation composables and shallow input watching.
[^svelte-ts]: `src/ts/vertebra-client/src/svelte/index.ts`: Svelte store-based query helper without reactive input or enabled tracking.
[^angular-ts]: `src/ts/vertebra-client/src/angular/index.ts`: Angular `ClientService` and `injectQuery` signal effect helper.
[^htmx-ts]: `src/ts/vertebra-client/src/htmx/index.ts`: HTMX 2 document event integration and CSRF header helper.
[^vite-ts]: `src/ts/vertebra-client/src/vite/index.ts`: Vite virtual manifest plugin emitting route maps without TypeScript types.
[^frontend-assets-py]: `src/py/vertebra/framework/frontend/assets.py`: Authoritative 19-entry `@vertebra/client` subpath export fallback table.
[^skill-ts-client]: `.agents/skills/typescript-client/SKILL.md`: TypeScript client skill file with stale version and subpath count.
[^doc-bundler-sdk]: `.agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md`: Frontend domain guide citing 18 subpath exports and omitting `./acp`.
