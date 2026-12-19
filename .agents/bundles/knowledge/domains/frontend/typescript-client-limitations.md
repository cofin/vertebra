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
  - by: agent:bb-executor
    at: "2026-12-17T06:00:00Z"
    commit: 5adf4c459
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
    title: "Core HttpClient headers, URL builder, timeout, Retry-After, and WebSocket lifecycle"
  - id: lru-set-ts
    resource: repo:src/ts/vertebra-client/src/internal/lru_set.ts::BoundedKeySet
    title: "Insertion-order FIFO bounded string set shared by SSE and WebSocket clients"
  - id: sse-events-ts
    resource: repo:src/ts/vertebra-client/src/internal/sse_events.ts::readSseEvents
    title: "Fetch SSE parser retaining event, data, id, and retry fields"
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
    title: "ACP client supporting WebSocket and Streamable HTTP transports, client RPCs, and reconnect"
  - id: acp-parsers-ts
    resource: repo:src/ts/vertebra-client/src/acp/parsers.ts::buildClientCapabilities
    title: "ACP capability builder, connectToken origin validation, and socket frame decoder"
  - id: acp-types-ts
    resource: repo:src/ts/vertebra-client/src/acp/types.ts::ACP_PROTOCOL_VERSION
    title: "ACP protocol version and default request/connect timeout constants"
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
    title: "Agent chat stream client with resp.ok validation, URL encoding, and AbortSignal support"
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
    title: "APEX offline outbox BigInt HLC calculation and regex island parser"
  - id: arrow-ts
    resource: repo:src/ts/vertebra-client/src/arrow.ts::ArrowStreamClient
    title: "Arrow IPC byte fetcher and streaming chunk iterator without Arrow table decoding"
  - id: csrf-ts
    resource: repo:src/ts/vertebra-client/src/csrf.ts::csrfFetch
    title: "Standalone CSRF fetch helper, origin checks, and foreign Request normalization"
  - id: live-ts
    resource: repo:src/ts/vertebra-client/src/live/index.ts::LiveStateClient
    title: "Binary delta LiveState client with ActionCall, ObjectReplace, deleteField, and hooks"
  - id: store-ts
    resource: repo:src/ts/vertebra-client/src/store/index.ts::SessionStore
    title: "Minimal user-prefixed localStorage session store and global singleton"
  - id: webmcp-ts
    resource: repo:src/ts/vertebra-client/src/webmcp.ts::createHeaderTrust
    title: "WebMCP manifest loader, origin-checked header trust, and fail-closed confirmation gate"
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
    resource: repo:src/ts/vertebra-client/src/internal/query_cache.ts::QueryCache
    title: "Bounded QueryCache with LRU eviction, epoch stability, and filter invalidation"
  - id: vue-ts
    resource: repo:src/ts/vertebra-client/src/vue/index.ts::provideClient
    title: "Vue 3 query/mutation composables with deep input watch and AbortSignal"
  - id: svelte-ts
    resource: repo:src/ts/vertebra-client/src/svelte/index.ts::createQuery
    title: "Svelte store-based query/mutation helpers with Readable reactivity and AbortSignal"
  - id: angular-ts
    resource: repo:src/ts/vertebra-client/src/angular/index.ts::injectQuery
    title: "Angular provideVertebra, ClientService, and injectQuery signal effect helper"
  - id: htmx-ts
    resource: repo:src/ts/vertebra-client/src/htmx/index.ts::initHtmx
    title: "HTMX 2 document event integration, dispose handle, and CSRF header helper"
  - id: vite-ts
    resource: repo:src/ts/vertebra-client/src/vite/index.ts::buildManifestModule
    title: "Vite virtual manifest plugin with route maps and generateManifestTypes"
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
- `HttpClient` retries non-bearer unsafe methods without adding an `Idempotency-Key`, relies on standalone `csrfFetch` for CSRF injection, and shares `BoundedKeySet` (FIFO eviction in `lru_set.ts`) with `SseClient` and `WebSocketClient` [^client-ts] [^csrf-ts] [^lru-set-ts].
- `ApexOfflineOutbox` is memory-only (`maxCapacity = 512`, FIFO eviction, no persistence or flush transport), and `ApexRegion` parses `<vertebra-island>` tags with regexes without mounting or hydration [^apex-ts].
- `AgentStreamClient` omits custom `headers`, auth token/CSRF/`credentials`/timeout options, and reconnects, and `streamChat` discards SSE `event:` and `id:` fields [^agent-stream-ts].
- `A2UISurfaceStore` omits transport wiring, count caps, component deletion, `message.version` checks, and `@checks` evaluation, while `renderNodeToHtml` renders static HTML for 9 components without action/input attributes [^a2ui-store-ts] [^a2ui-render-ts] [^a2ui-pointer-ts].
- `WebMCP` performs no runtime schema validation on loaded manifests, skips CSRF on manifest/tool calls, and cannot override `MCPClient` `mode` or `tokenProvider` [^webmcp-ts].
- `ACPClient` drops non-`session/update` notifications and non-`select` config options, does not verify `protocolVersion` compatibility or `agentCapabilities` before session calls, and holds response resolution while notifications drain [^acp-client-ts] [^acp-parsers-ts].
- `LiveStateClient` omits 32-bit FNV-1a collision detection, drops unknown `fieldId` values until snapshot sync, shifts `syncMarks` in FIFO order, and keeps a memory-only `256`-entry `OfflineDeltaQueue` [^live-ts].
- `SseClient` omits `AbortSignal`, `pause()`, `resetReconnect()`, wildcard listeners, and `lastEventId` fallback in idempotency deduplication; `readSseEvents` skips `content-type` validation [^sse-ts] [^sse-events-ts].
- `ArrowStreamClient` yields raw `Uint8Array` IPC chunks without decoding Arrow tables and omits timeout, retry, auth, and CSRF options [^arrow-ts].
- `initHtmx` ignores `baseURL`, `timeout`, `retry`, `wsURL`, `getAccessToken`, `onUnauthorized`, `credentials`, and `allowInsecureLoopback`, does not serialize HTMX form params as JSON, and omits `hx-sse`/`hx-ws` helpers [^htmx-ts].
- `vitePlugin` leaves `buildManifestModule` untyped at runtime (requiring `generateManifestTypes` for `.d.ts` output), uses `setInterval` polling without `import.meta.hot` or `server.proxy` helpers, and omits auth headers [^vite-ts].
- Framework adapters (`react`, `vue`, `svelte`, `angular`) omit realtime hooks/composables (`useSubscription`, `useSse`, `useLiveState`, `useACP`), and `vue`, `svelte`, and `angular` omit shared query caching and SSR state hydration [^react-ts] [^react-cache-ts] [^vue-ts] [^svelte-ts] [^angular-ts].
- Browser APIs constrain `EventSource` (GET-only, no custom headers, no `retry:` read access), `WebSocket` (no custom `Authorization` header), `CSRF` (cannot read `HttpOnly` cookies), `WebMCP` (experimental `modelContext`), and `WebAssembly` (no fuel preemption or `memory.grow()` cap hook) [^sse-ts] [^ws-ts] [^csrf-ts] [^webmcp-ts] [^wasm-ts].
<!-- truth: end -->

This chapter documents remaining defects, missing capabilities, intentional design decisions, and external runtime limits across `@vertebra/client` (`src/ts/vertebra-client/`), with `#532`–`#537` resolved. Related chapters cover [Frontend Bundler, Codegen & Client SDK Domain](bundler-and-client-sdk.md), [Client, Bundler, WASM, and Packaging Limitations](client-and-packaging-limitations.md), [WASM Plugin Host & Browser Bridge](wasm.md), [LiveState](../framework/live-state.md), and [MCP Limitations](../agent/mcp-limitations.md).

## Verified Bugs and Missing Code Gaps

### Core Client and Internal Utilities (`src/client/*`, `src/internal/*`)

- **Retries on non-bearer unsafe methods**: `buildBasePreparedRequest` permits retries on unsafe HTTP methods when `bearerProtected` is false (default `maxAttempts: 3`, statuses `[408, 429, 500, 502, 503, 504]`) without adding an `Idempotency-Key` [^client-ts].
- **Missing CSRF wiring**: `HttpClient` does not inject CSRF headers (`csrfFetch` is standalone) [^client-ts] [^csrf-ts].
- **FIFO eviction labeled as LRU**: `BoundedKeySet` (lines 5-38) lives in `src/internal/lru_set.ts` but never promotes keys on `has()` or duplicate `add()`; eviction follows insertion order (FIFO) with a shared default capacity of `1024` across `SseClient` and `WebSocketClient` [^lru-set-ts].

### Router (`src/router.ts`)

- **URL builder only**: `interpolateRoutePath` (lines 191-224), `routeUrl` (lines 229-245), `wsUrl` (lines 251-269), and `createRoutes` (lines 275-293) provide no history or navigation router, route matching, `popstate`/`hashchange` listeners, optional params, regex constraints, runtime converter checks (`ParamTypeFromConverter` at lines 17-23 is type-only), or array/nested query serialization (`appendQuery` at lines 156-166 uses `String(v)`) [^router-ts]. `entry.method` is ignored.
- **Plaintext SSR WebSocket fallback**: `wsUrl` (line 263) falls back to `"ws://localhost"` (no port, no TLS) when `window` is undefined and `options.baseUrl` is omitted [^router-ts].

### Server-Sent Events (`src/sse.ts`, `src/internal/sse_events.ts`)

- **Missing lifecycle controls and non-JSON option**: `SseClient` offers no `AbortSignal`, `pause()`, `resetReconnect()`, wildcard listener, or option to disable `JSON.parse` (defaults: `maxReconnectAttempts = 20`, `baseDelayMs = 500`, `maxDelayMs = 30_000`, `MAX_IDEMPOTENCY_KEYS = 1024`) [^sse-ts].
- **Idempotency ignores `lastEventId`**: `SseClient.attachEventListener` deduplicates only on top-level `parsed.idempotencyKey` [^sse-ts].
- **Fetch SSE parser skips `content-type` validation**: `readSseEvents` validates neither response `content-type` nor `response.ok` directly (callers must check before passing `response`) [^sse-events-ts].

### WebSocket (`src/websocket.ts`)

- **Offline drops on disconnected sends**: `WebSocketClient.sendFrame` returns `false` and `publish` drops frames when disconnected or in binary mode, with no offline queue [^ws-ts].
- **Unmanaged connect timeout and binary-mode gaps**: Unmanaged browser sockets have no connect timeout unless `connectTimeoutMs` is passed (`DEFAULT_CONNECT_TIMEOUT_MS = 30_000` applies only when `managed`). `PubSubWireFrame` has no `ack`, `error`, or wildcard/pattern subscription handling [^ws-ts]. Binary mode skips JSON heartbeats and runs no liveness probe or timeout unless `binaryHeartbeat` is supplied. `MAX_IDEMPOTENCY_KEYS = 1024` is hardcoded.

### Hot Module Reload (`src/hmr/index.ts`)

- **CSS-only hot swap**: `HotReloadClient.handleUpdate` (lines 226-242) only hot-swaps `.css` `<link rel="stylesheet">` tags; any other file change triggers `window.location.reload()` [^hmr-ts].
- **Narrow CSS matching**: `hotSwapCss` (lines 244-257) matches by substring (`href.includes(path)`), updates only the first matching `<link>`, ignores `<style>` and `@import`, and reloads the page when no `<link>` matches [^hmr-ts].
- **Unreachable build/runtime error overlay**: `ServerMessage` (lines 7-17) and `onMessage` (lines 173-214) have no `"error"` event handler, and server `HmrEventKind` (lines 44-50) also omits an error variant [^hmr-ts] [^hmr-rs]. `showErrorOverlay` (lines 27-73) fires only when `hotSwapCss` throws, and `hideErrorOverlay` is never called on `connected` or `full-reload` (line 236 is skipped after line 234 returns).
- **Hardcoded defaults and missing error handler**: `DEFAULT_HMR_PATH = "/__vertebra/hmr"`, `RECONNECT_MAX_ATTEMPTS = 20`, `RECONNECT_BASE_MS = 1000`, `RECONNECT_MAX_MS = 30_000`, and `PING_TIMEOUT_MS = 45_000` (lines 19-23) are not configurable via `HotReloadOptions` (lines 82-88), and `ws.onerror` is never attached [^hmr-ts].

### Agent Client Protocol (`src/acp.ts`, `src/acp/*`)

- **Cancellation, notification, and option gaps**: `cancel()` is fire-and-forget, and `connect()` accepts no `AbortSignal`. `enqueueNotification` drops every notification except `"session/update"`, and `handleInboundResponse` holds response resolution while `pendingNotifications > 0` with no queue cap or handler timeout. `parseConfigOptions` drops options whose `type` is not `"select"` [^acp-client-ts] [^acp-parsers-ts].
- **No capability or version enforcement**: `initialize()` caches any integer `protocolVersion` without checking compatibility, and session methods do not verify `agentCapabilities` [^acp-client-ts]. Defaults are `ACP_PROTOCOL_VERSION = 1`, `DEFAULT_REQUEST_TIMEOUT_MS = 300_000`, `DEFAULT_CONNECT_TIMEOUT_MS = 30_000`, and `listSessions` `limit: 50` [^acp-types-ts] [^acp-client-ts].
- **Host-provided `fs/*` and `terminal/*` handlers**: `ACPClient` wires `fs/read_text_file`, `fs/write_text_file`, and `terminal/*` dispatch to caller-supplied `filesystemHandler` and `terminalHandler` callbacks and rejects calls with `-32601` when the corresponding handler is omitted [^acp-client-ts].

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
  - Offers no `headers`, auth token, CSRF, `credentials`, timeout, or reconnect support; `streamChat` drops SSE `event:` and `id:` fields (`consumeSseStream`), returns silently when `resp.body` is null, and hardcodes endpoint paths [^agent-stream-ts].
- **`WorkflowLiveSubscriber` (`src/agent/workflow.ts`)**:
  - `roomName` (line 14) is unused; the default `LiveStateClient` hardcodes `"WorkflowLiveState"` (line 29) [^agent-workflow-ts]. `liveClient` is private with no `connectTransport`, mutation, or action API, and `dispose()` does not close an attached transport.
- **`A2UI` (`src/agent/a2ui/*`)**:
  - **Store and pointer gaps**: `A2UISurfaceStore` has no transport wiring, surface/component count cap, component deletion op, `message.version` check (lines 139-164), schema prop check, or `@checks` evaluation, and `deleteSurface` (lines 360-371) succeeds for unknown `surfaceId` [^a2ui-store-ts]. `handleUpdateDataModel` (lines 308-315) infers invalid array indices from `outcome.dataModel === existing.dataModel`, missing null/undefined deletes on invalid paths. `updateAtPointer` (line 202) coerces scalar intermediates to `{}` [^a2ui-pointer-ts].
  - **Renderer and payload limits**: `projectComponentNode` (lines 48-89) checks cycles via `visited` but not exponential diamond-DAG expansion, and copies `@accessibility`, `@metadata`, and `@checks` into `props` because `STRUCTURAL_COMPONENT_KEYS` (lines 20-26) omits them [^a2ui-render-ts] [^a2ui-types-ts]. `resolveChildIds` (lines 27-46) omits `children.template`. `renderNodeToHtml` (lines 141-188) supports 9 static component types (`Text`, `Button`, `Metric`, `Card`, `Table`, `Form`, `TextField`, `Image`, `Divider`) without action, input, disabled, or placeholder attributes. `createA2UIActionPayload` (lines 97-124) ignores `sendDataModel` [^a2ui-pointer-ts]. Note that `A2UI_STANDARD_CATALOG_IDS` (lines 7-16) lists both `v1_0` and `v1.0` URI variants rather than exact duplicate strings [^a2ui-types-ts].

### APEX (`src/apex/index.ts`)

- **Outbox and bridge limits**: `ApexOfflineOutbox` is memory-only (no `localStorage`/`IndexedDB` persistence or sync/flush transport, only `drain()`), hardcodes `maxCapacity = 512` outside `ApexRegionBridgeOptions`, and drops oldest entries via `shift()` [^apex-ts]. `enqueueRowMutation` does not coalesce (unlike `enqueueItemMutation`). `ApexRegion` omits helpers for `row_upsert`, `row_delete`, `duality_patch`, and ETag conflicts. `writePageItem` hardcodes `displayValue` to `undefined`. The 3-arg `dispatchDynamicAction` overload returns `false` without the `CustomEvent` fallback present in the 4-arg overload [^apex-ts].
- **Regex HTML parser**: `ApexRegion.parseIslands` and `parseIslandAttributes` parse `<vertebra-island ...>` tags with regular expressions (breaking on `>` inside attributes, unquoted attributes, HTML comments, or scripts), decode only `&quot;`, `&#x27;`, and `&amp;` (omitting `&lt;`, `&gt;`, `&apos;`, `&#39;`, and numeric entities), and turn `JSON.parse` failures into `props = {}` [^apex-ts]. The bridge returns descriptors only without mounting, hydration, or channel subscriptions.

### Arrow (`src/arrow.ts`)

- **No Arrow Table decoder or client resilience options**: `ArrowStreamClient.fetchBytes` buffers via `response.arrayBuffer()` while `streamChunks` / `fetchStream` yield raw `Uint8Array` chunks with no Arrow Table decoder [^arrow-ts]. It provides no timeout, retry, auth, or CSRF options, throws plain `Error`, and `hasIpcHeader` checks only 6 bytes (`"ARROW1"`, skipping bytes 6-7) or leading `0xffffffff`, validating no message framing or footer.

### CSRF (`src/csrf.ts`)

- **Standalone helper and foreign-realm drops**: `csrfFetch` (lines 440-478) does not integrate with `HttpClient`, does not retry on stale-token `403`, and does not expose `isTrustedOrigin`'s third `currentOrigin` parameter (line 280) [^csrf-ts]. Passing a custom `init.fetch` (line 473) bypasses `invokeNativeFetch` (no cross-realm `Request`/`URL`/`AbortSignal` normalization). `normalizeForeignRequest` (lines 370-390) drops `credentials`, `mode`, `cache`, `redirect`, `referrer`, `referrerPolicy`, and `integrity` from foreign-realm `Request` objects.

### LiveState (`src/live/index.ts`)

- **32-bit FNV-1a collisions**: `fieldIdFor` has no 32-bit FNV-1a collision detection [^live-ts].
- **Unknown-field drops, `syncMarks` FIFO assumption, and offline queue**: `applySingleDeltaToDraft` drops values for unknown `fieldId` hashes while updating timestamps and returning `accepted: true` until a `SyncResponse` or `BatchPatch` supplies the string key [^live-ts]. `applyServerSnapshotState` pops `this.syncMarks.shift()` in FIFO order, misaligning on out-of-order or unsolicited `SyncResponse` frames. `requestTicket` stops silently on 4xx (except 408/429), `SyntaxError`, or `TypeError`. `OfflineDeltaQueue` is memory-only (`maxEntries = 256`), coalesces only when `fieldId !== undefined` and `opcode !== ActionCall`, and drops oldest entries silently.

### Store (`src/store/index.ts`)

- **Minimal persistence and stale miss cache**: `SessionStore` (lines 7-86) persists only `user:`-prefixed keys to `localStorage` under `vtb:`; `temp:` and unprefixed keys remain memory-only and no `app:` prefix exists [^store-ts]. `loadedKeys` (lines 11, 34-35) caches misses permanently so later external `localStorage` writes are ignored. There is no cross-tab `storage` listener, quota/error callback (`console.warn` only, line 83), `clear()`, `keys()`, `has()`, `entries()`, TTL, schema validation, or per-key subscription (`subscribe` fires for all keys). The global `store` singleton (line 88) risks cross-request leakage if used during SSR.

### WebMCP (`src/webmcp.ts`)

- **Unvalidated manifest and narrow options**: `loadWebMCPManifest` casts `await resp.json() as WebMCPManifest` with no runtime schema check [^webmcp-ts]. `RegisterWebMCPOptions` omits `MCPClient` `mode`, `tokenProvider`, `traceContext`, `maxInputRounds`, and `onNotification`. `csrf` applies only to confirmation POSTs, not manifest fetches or `tools/call`, and `createMcpClientResolver` reads `request.text()` with no `credentials` option.
- **Confirmation and disposal edge cases**: `handleConfirmationChallenge` performs one retry only (a second `-32003` propagates) and skips re-prompting when `alreadyConfirmed` is true (pre-flight `onConfirm` omits `confirmationToken` and `reason`) [^webmcp-ts]. `registerToolsInContext` returns tools silently with no warning when `document.modelContext`/`navigator.modelContext` is absent. `dispose()` calls `ctx.unregisterTool` without awaiting async failures. `resolveConfirmationUrl` leaves relative `option`/`default` confirmation URLs unresolved against `manifestBase` on same-origin endpoints.

### Framework Adapters

- **React (`src/react/index.tsx`, `src/internal/query_cache.ts`)**:
  - `useQuery` omits `refetch`, `select`, `placeholderData`/`initialData`, polling, focus/reconnect refetch, and stale-while-revalidate (stale entries re-suspend) [^react-ts].
  - `QueryCache` defaults to `maxEntries = 500` LRU eviction and supports `retainError`, while `invalidate(pattern)` still uses `startsWith` on `"METHOD:path:JSON(input)"` (no path-only, glob, or regex matching) and the global `queryCache` singleton remains context default (SSR leak risk outside `ClientProvider`) [^react-cache-ts]. No realtime hooks (`useSubscription`, `useSse`, `useLiveState`, `useACP`) exist [^react-ts].
- **Vue (`src/vue/index.ts`)**:
  - Omits shared caching, dedup, invalidation, SSR state transfer, and realtime composables [^vue-ts].
- **Svelte (`src/svelte/index.ts`)**:
  - Function `input` or `options.enabled` callbacks without a `Readable` store still do not auto-track reactive updates (callers pass a `Readable` store or call `refresh()`), and the adapter omits shared caching, dedup, invalidation, SSR state transfer, and realtime stores [^svelte-ts].
- **Angular (`src/angular/index.ts`)**:
  - Omits shared caching, dedup, invalidation, and realtime helpers [^angular-ts].
- **HTMX (`src/htmx/index.ts`)**:
  - `HtmxConfig extends ClientConfig`, yet `initHtmx` ignores `baseURL`, `timeout`, `retry`, `wsURL`, `getAccessToken`, `onUnauthorized`, `credentials`, and `allowInsecureLoopback` [^htmx-ts].
  - Does not serialize HTMX form params as JSON, `applyHtmxCsrfHeader` skips CSRF when `detail.path` is not a string, and no `hx-sse` or `hx-ws` helpers exist [^htmx-ts].
- **Vite (`src/vite/index.ts`)**:
  - `buildManifestModule` emits runtime `routes` and `websocketRoutes` objects only (`generateManifestTypes` generates module declaration text separately without automatic `.d.ts` disk emission) [^vite-ts].
  - Polling uses `setInterval` without abort, timeout, in-flight dedup, or push channel, and `handleHotUpdate` is not debounced. No `server.proxy` helper, auth headers, `transformIndexHtml`, `buildStart`, or `import.meta.hot` handler exists. Missing `method` or `route` fields default silently to `"GET"` and `""` [^vite-ts].

### Additional SDK Modules (`src/wasm.ts`, `src/telemetry.ts`)

- **`WASMClient` (`src/wasm.ts`)**: `maxMemoryPages` (default `256`, 16 MiB) is checked only at instantiation (lines 17, 42-44, 65-67, 71-85), not after `memory.grow()` [^wasm-ts]. `instantiateStreaming` (line 61) compares `content-type === "application/wasm"` literally, so parameters or uppercase letters fall back to `instantiateBytes`. `callJson` (lines 87-121) and `callMsgpack` (lines 123-144) call `alloc`/`malloc` without `free`/`dealloc` (leaking linear memory unless the guest uses a resettable arena), skip `ptr === 0` OOM checks, and shift with signed `BigInt >> 32n` (producing a negative `outPtr` if bit 63 is set). `callMsgpack` returns a live view into `memory.buffer` that detaches after `memory.grow()`.
- **`TraceContext` (`src/telemetry.ts`)**: `parse` (line 35) checks `parts.length < 4`, accepting extra trailing segments on version `00` [^telemetry-ts]. It omits `tracestate`, falls back to `Math.random()` when `crypto.getRandomValues` is absent (`randomHex`, lines 5-15), and `injectHeader` (lines 69-88) leaves mixed-case `Traceparent` keys alongside lowercase `traceparent`.

## Intentional Design Choices

- **Zero runtime dependencies, ESM-only, optional peer frameworks**: `package.json` (`0.12.0`, `sideEffects: false`, `19` exports: `.` plus `18` subpaths) and `tsup.config.ts` (line 29: `sourcemap: false`, no CJS output) omit bundled MessagePack, Arrow decoders, and framework runtimes [^pkg-json] [^tsup-config]. Callers supply `LiveStateTransportCodec` (line 172) and Arrow decoding [^live-ts] [^arrow-ts].
- **Fail-closed security defaults**:
  - `HttpClient` restricts managed bearer auth to HTTPS (or explicit `allowInsecureLoopback` on `localhost`, `127.0.0.1`, or `[::1]`), sets `credentials: "omit"` on bearer calls, defaults `redirect: "manual"`, and limits automatic 401 replay and retries to `GET`/`HEAD` [^client-ts].
  - `ACPClient` rejects JSON-RPC batches, defaults `clientCapabilities` to `fs=false` and `terminal=false`, enforces `wss://` (or loopback `ws://` with `allowInsecureLoopback`) and same-origin / `allowedOrigins` checks on `connectToken`, and cancels permission requests when `onPermissionRequest` is absent or throws [^acp-client-ts] [^acp-parsers-ts].
  - `WebMCP` fails closed with `WebMCPConfirmationDeclinedError` when neither `onConfirm` nor `globalThis.confirm` is present [^webmcp-ts].
  - `CSRF` enforces exact origin matching (no wildcards, paths, or credentials) and treats `GET`, `HEAD`, `OPTIONS`, `TRACE`, and `QUERY` as safe methods (lines 11, 257-268) [^csrf-ts].
  - `Router` rejects empty segments, `.`, `..`, `\`, `\0`, and up to four layers of percent-encoded traversal (lines 96-154) [^router-ts].
  - `MCPClient` sends `redirect: "manual"` (line 175) and rejects `x-mcp-header` inside `$ref` or combinators (lines 136-156) [^mcp-ts] [^mcp-protocol-ts].
- **LiveState wire scope**: `LiveStateClient` intentionally omits history replay (`replay_since`) and reconnects with `SyncRequest`; `BatchPatch` intentionally omits field deletions [^live-ts].
- **Adapter design choices**:
  - React targets React 19 `use()` and Suspense (`peerDependencies.react: "^19.0.0"`); `staleTime: 0` caches indefinitely per render epoch until `invalidate()` [^pkg-json] [^react-ts] [^react-cache-ts].
  - Svelte uses `svelte/store` rather than Svelte 5 runes so the module compiles as plain `.ts`, despite `peerDependencies.svelte: "^5.0.0"` [^svelte-ts] [^pkg-json].
  - Angular calls `Injectable({ providedIn: "root" })(ClientService)` directly to avoid `experimentalDecorators` (`peerDependencies["@angular/core"]: "^22.0.0"`, where `effect()` requires an injection context) [^angular-ts] [^pkg-json].
  - Vite declares `peerDependencies.vite: "^8.0.0"` [^pkg-json].
  - HTMX targets HTMX 2 (`detail.verb` with `detail.method` fallback) and is an SSR no-op when `document` is undefined [^htmx-ts].
  - HMR has zero import side effects (`initHotReload()` must be called explicitly, lines 3-5) [^hmr-ts].

## External Browser, Runtime, and Protocol Constraints

- **Browser `EventSource` API (`src/sse.ts`)**: Browser `EventSource` supports `GET` only, forbids custom headers (such as `Authorization`), cannot attach `Last-Event-ID` on reconnect (requiring `lastEventIdQueryParam` query parameters), cannot expose server `retry:` directives, and requires per-event listeners (no wildcard) [^sse-ts]. `connect()` is an SSR no-op when `EventSource` is undefined (line 96).
- **Browser `WebSocket` authentication (`src/websocket.ts`, `src/acp/client.ts`)**: Browser `WebSocket` cannot send custom `Authorization` headers [^ws-ts] [^acp-client-ts]. `WebSocketClient` uses `vertebra.ticket.<ticket>` subprotocols and leaves native header auth to caller-supplied `connectSocket`; `ACPClient` uses a single-use query parameter (`connectToken`, with `RESERVED_CONNECT_TOKEN_PARAMS` blocking `access_token`, `authorization`, `bearer`, `jwt`, and `token`) [^acp-parsers-ts]. `WebSocketClient.connect()` is an SSR no-op when neither `WebSocket` nor `connectSocket` exists.
- **Browser `HttpOnly` cookies and SSR (`src/csrf.ts`)**: JavaScript cannot read `HttpOnly` cookies, so CSRF token lookup requires a `<meta>` tag or `globalThis.__VERTEBRA_CSRF_TOKEN__` (lines 126-132, 142-160) and returns `null` during SSR [^csrf-ts].
- **Emerging WebMCP browser global (`src/webmcp.ts`)**: `WebMCP` depends on the non-standard `document.modelContext ?? navigator.modelContext` browser API (lines 134-147, 306-335), which is absent in most runtimes [^webmcp-ts].
- **Browser WebAssembly API (`src/wasm.ts`)**: JavaScript `WebAssembly` provides no fuel or epoch preemption, no `memory.grow()` limit hook, and no WASI sandbox, unlike Python `WASMPluginHost` [^wasm-ts].

## Documentation Drift Observed

- `.agents/skills/typescript-client/SKILL.md` (lines 7-8) lists `v0.3.0` and `16` subpaths (omitting `./csrf` and `./acp`), while `package.json` is `0.12.0` with `19` exports (`.` plus `18` subpaths) [^skill-ts-client] [^pkg-json].
- `.agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md` (line 133) cites `18` subpath exports and omits `./acp` from its named examples; `_FALLBACK_CLIENT_SUBPATHS` in `src/py/vertebra/framework/frontend/assets.py` (lines 44-64) already lists all `19` exports [^doc-bundler-sdk] [^frontend-assets-py].

## Audit Scope

This audit covers source modules under `src/ts/vertebra-client/src/`, `package.json`, `tsup.config.ts`, and cross-checked Python and Rust contracts. Generated and vendored directories (`node_modules/` and `dist/`) were skipped.

[^pkg-json]: `src/ts/vertebra-client/package.json`: Package manifest with version 0.12.0, 19 exports, peer dependencies, and zero runtime dependencies.
[^tsup-config]: `src/ts/vertebra-client/tsup.config.ts`: ESM-only tsup build configuration with sourcemap disabled.
[^client-ts]: `src/ts/vertebra-client/src/client/client.ts`: Core `HttpClient` headers, URL builder, timeout, `Retry-After`, and WebSocket lifecycle.
[^lru-set-ts]: `src/ts/vertebra-client/src/internal/lru_set.ts`: Insertion-order FIFO `BoundedKeySet` shared by SSE and WebSocket clients.
[^sse-events-ts]: `src/ts/vertebra-client/src/internal/sse_events.ts`: Fetch SSE parser retaining `event`, `data`, `id`, and `retry` fields.
[^router-ts]: `src/ts/vertebra-client/src/router.ts`: URL builder, path-traversal guards, query serializer, and SSR `wsUrl` fallback.
[^sse-ts]: `src/ts/vertebra-client/src/sse.ts`: `EventSource` SSE client, query parameter appending, and idempotency handling.
[^ws-ts]: `src/ts/vertebra-client/src/websocket.ts`: Managed WebSocket pub/sub client, subprotocol ticket auth, and binary mode limits.
[^hmr-ts]: `src/ts/vertebra-client/src/hmr/index.ts`: CSS-only hot reload client, error overlay wiring, and hardcoded reconnect constants.
[^hmr-rs]: `src/rs/vertebra-http/src/hmr.rs`: Server `HmrEventKind` enum omitting an error event variant.
[^acp-client-ts]: `src/ts/vertebra-client/src/acp/client.ts`: `ACPClient` supporting WebSocket and Streamable HTTP transports, client RPCs, and reconnect.
[^acp-parsers-ts]: `src/ts/vertebra-client/src/acp/parsers.ts`: ACP capability builder, `connectToken` origin validation, and socket frame decoder.
[^acp-types-ts]: `src/ts/vertebra-client/src/acp/types.ts`: ACP protocol version and default request/connect timeout constants.
[^mcp-ts]: `src/ts/vertebra-client/src/agent/mcp.ts`: `MCPClient` transport negotiation, shared connecting promise, and tool filtering.
[^mcp-protocol-ts]: `src/ts/vertebra-client/src/agent/mcp_protocol.ts`: MCP session protocol versions and `x-mcp-header` validation.
[^agent-json-ts]: `src/ts/vertebra-client/src/agent/json.ts`: RPC SSE frame reader throwing on zero-event streams.
[^a2a-ts]: `src/ts/vertebra-client/src/agent/a2a.ts`: JSON-RPC-only A2A client, Agent Card discovery, and stream error handling.
[^agent-stream-ts]: `src/ts/vertebra-client/src/agent/stream.ts`: `AgentStreamClient` with `resp.ok` validation, URL encoding, and `AbortSignal` support.
[^agent-workflow-ts]: `src/ts/vertebra-client/src/agent/workflow.ts`: `WorkflowLiveSubscriber` hardcoding room name and hiding `liveClient`.
[^a2ui-types-ts]: `src/ts/vertebra-client/src/agent/a2ui/types.ts`: A2UI catalog IDs and structural component keys.
[^a2ui-pointer-ts]: `src/ts/vertebra-client/src/agent/a2ui/pointer.ts`: JSON Pointer mutator and A2UI action payload builder.
[^a2ui-render-ts]: `src/ts/vertebra-client/src/agent/a2ui/render.ts`: A2UI URL sanitizer, projection walker, and 9-component HTML renderer.
[^a2ui-store-ts]: `src/ts/vertebra-client/src/agent/a2ui/store.ts`: Pure A2UI surface state store without validation or transport wiring.
[^apex-ts]: `src/ts/vertebra-client/src/apex/index.ts`: `ApexOfflineOutbox` BigInt HLC calculation and regex island parser.
[^arrow-ts]: `src/ts/vertebra-client/src/arrow.ts`: `ArrowStreamClient` byte fetcher and streaming chunk iterator without Arrow table decoding.
[^csrf-ts]: `src/ts/vertebra-client/src/csrf.ts`: Standalone CSRF fetch helper, origin checks, and foreign `Request` normalization.
[^live-ts]: `src/ts/vertebra-client/src/live/index.ts`: Binary delta `LiveStateClient` with `ActionCall`, `ObjectReplace`, `deleteField`, and hooks.
[^store-ts]: `src/ts/vertebra-client/src/store/index.ts`: Minimal user-prefixed `localStorage` session store and global singleton.
[^webmcp-ts]: `src/ts/vertebra-client/src/webmcp.ts`: WebMCP manifest loader, origin-checked header trust, and fail-closed confirmation gate.
[^wasm-ts]: `src/ts/vertebra-client/src/wasm.ts`: Browser WebAssembly execution bridge and linear-memory call helpers.
[^telemetry-ts]: `src/ts/vertebra-client/src/telemetry.ts`: W3C `traceparent` parser, random hex generator, and header injector.
[^react-ts]: `src/ts/vertebra-client/src/react/index.tsx`: React 19 Suspense query, mutation, and `ClientProvider` hooks.
[^react-cache-ts]: `src/ts/vertebra-client/src/internal/query_cache.ts`: Bounded `QueryCache` with LRU eviction, epoch stability, and filter invalidation.
[^vue-ts]: `src/ts/vertebra-client/src/vue/index.ts`: Vue 3 query/mutation composables with deep input watch and `AbortSignal`.
[^svelte-ts]: `src/ts/vertebra-client/src/svelte/index.ts`: Svelte store-based query/mutation helpers with `Readable` reactivity and `AbortSignal`.
[^angular-ts]: `src/ts/vertebra-client/src/angular/index.ts`: Angular `provideVertebra`, `ClientService`, and `injectQuery` signal effect helper.
[^htmx-ts]: `src/ts/vertebra-client/src/htmx/index.ts`: HTMX 2 document event integration, `dispose` handle, and CSRF header helper.
[^vite-ts]: `src/ts/vertebra-client/src/vite/index.ts`: Vite virtual manifest plugin with route maps and `generateManifestTypes`.
[^frontend-assets-py]: `src/py/vertebra/framework/frontend/assets.py`: Authoritative 19-entry `@vertebra/client` subpath export fallback table.
[^skill-ts-client]: `.agents/skills/typescript-client/SKILL.md`: TypeScript client skill file with stale version and subpath count.
[^doc-bundler-sdk]: `.agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md`: Frontend domain guide citing 18 subpath exports and omitting `./acp`.
