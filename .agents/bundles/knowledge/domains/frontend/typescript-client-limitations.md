---
type: Concept
title: "TypeScript Client SDK Limitations"
description: "Verified support boundaries, intentional design choices, and browser or runtime constraints across @vertebra/client (js/vertebra-client/)."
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
    at: "2026-12-20T20:55:00Z"
    commit: "712f80c60"
  - by: agent:flow-learn
    at: "2026-12-20T17:19:04Z"
    commit: "797af891a"
  - by: agent:executor
    at: "2026-12-19T17:35:03Z"
    commit: "309c17a5"
  - by: agent:bb-executor
    at: "2026-12-17T06:00:00Z"
    commit: 5adf4c459
  - by: agent:executor
    at: "2026-12-15T14:50:00Z"
    commit: 0e778744
sources:
  - id: react-suspense-tests
    resource: repo:js/vertebra-client/tests/react-suspense.test.tsx
    title: "Cancellation with shared Suspense and cache subscribers"
  - id: sse-parser-tests
    resource: repo:js/vertebra-client/tests/sse_events.test.ts
    title: "Response validation and chunk boundaries"
  - id: sse-cursor-tests
    resource: repo:js/vertebra-client/tests/sse.test.ts
    title: "EventSource cursor reset and deduplication"
  - id: pkg-json
    resource: repo:js/vertebra-client/package.json
    title: "Package manifest with 27 exports, peer dependencies, and zero runtime dependencies"
  - id: tsup-config
    resource: repo:js/vertebra-client/tsup.config.ts
    title: "ESM-only tsup build configuration with sourcemap disabled"
  - id: client-ts
    resource: repo:js/vertebra-client/src/client/client.ts::HttpClient
    title: "Core HttpClient replayable retry rules, CSRF wiring, timeout, Retry-After, and WebSocket lifecycle"
  - id: lru-set-ts
    resource: repo:js/vertebra-client/src/internal/lru_set.ts::BoundedKeySet
    title: "True LRU bounded string set shared by SSE and WebSocket clients"
  - id: sse-events-ts
    resource: repo:js/vertebra-client/src/internal/sse_events.ts::readSseEvents
    title: "Fetch SSE parser validating response status and content-type"
  - id: router-ts
    resource: repo:js/vertebra-client/src/router.ts::createRoutes
    title: "URL builder, path-traversal guards, array query serializer, and explicit SSR wsUrl baseUrl check"
  - id: sse-ts
    resource: repo:js/vertebra-client/src/sse.ts::SseClient
    title: "EventSource SSE client with AbortSignal, parseJson, pause, resetReconnect, and idempotency handling"
  - id: ws-ts
    resource: repo:js/vertebra-client/src/websocket.ts::WebSocketClient
    title: "Managed WebSocket pub/sub client, connect timeout, ack/error frames, and binary mode limits"
  - id: hmr-ts
    resource: repo:js/vertebra-client/src/hmr/index.ts::HotReloadClient
    title: "CSS-only hot reload client, exact pathname stylesheet swap, and hardcoded reconnect constants"
  - id: hmr-rs
    resource: repo:crates/vertebra-http/src/hmr.rs::HmrEventKind
    title: "Server HMR event enum omitting an error event variant"
  - id: acp-client-ts
    resource: repo:js/vertebra-client/src/acp/client.ts::ACPClient
    title: "ACP client supporting WebSocket and Streamable HTTP transports, protocol/capability checks, and client RPCs"
  - id: acp-reverse-rpc-ts
    resource: repo:js/vertebra-client/src/acp/reverse_rpc.ts::ACPReverseRpcDispatcher
    title: "Bounded ACP session/update notification queue with 5s drain timeout"
  - id: acp-parsers-ts
    resource: repo:js/vertebra-client/src/acp/parsers.ts::buildClientCapabilities
    title: "ACP capability builder, connectToken origin validation, and socket frame decoder"
  - id: acp-types-ts
    resource: repo:js/vertebra-client/src/acp/types.ts::ACP_PROTOCOL_VERSION
    title: "ACP protocol version and default request/connect timeout constants"
  - id: mcp-ts
    resource: repo:js/vertebra-client/src/agent/mcp.ts::MCPClient
    title: "MCP client transport negotiation, isolated prepare signal, credentials forwarding, and tool filtering"
  - id: mcp-protocol-ts
    resource: repo:js/vertebra-client/src/agent/mcp_protocol.ts
    title: "MCP session protocol versions and x-mcp-header validation"
  - id: agent-json-ts
    resource: repo:js/vertebra-client/src/agent/json.ts::consumeRpcSse
    title: "RPC SSE frame reader throwing on zero-event streams"
  - id: a2a-ts
    resource: repo:js/vertebra-client/src/agent/a2a.ts::A2AClient
    title: "JSONRPC and HTTP+JSON A2A client, same-origin Agent Card discovery, and typed A2AClientError"
  - id: agent-stream-ts
    resource: repo:js/vertebra-client/src/agent/stream.ts::AgentStreamClient
    title: "Agent chat stream client with headers, CSRF, credentials, timeout, SSE metadata, and AbortSignal support"
  - id: agent-workflow-ts
    resource: repo:js/vertebra-client/src/agent/workflow.ts::WorkflowLiveSubscriber
    title: "Workflow live-state subscriber binding roomName topic and read-only LiveState snapshots"
  - id: a2ui-types-ts
    resource: repo:js/vertebra-client/src/agent/a2ui/types.ts::A2UI_STANDARD_CATALOG_IDS
    title: "A2UI catalog IDs and structural component keys"
  - id: a2ui-pointer-ts
    resource: repo:js/vertebra-client/src/agent/a2ui/pointer.ts::applyPointerUpdate
    title: "Validated JSON Pointer mutator and A2UI action payload builder"
  - id: a2ui-render-ts
    resource: repo:js/vertebra-client/src/agent/a2ui/render.ts::projectA2UISurface
    title: "A2UI URL sanitizer, bounded projection walker, and 9-component static HTML renderer"
  - id: a2ui-store-ts
    resource: repo:js/vertebra-client/src/agent/a2ui/store.ts::A2UISurfaceStore
    title: "Bounded A2UI v1.0 surface state store with version and surface existence checks"
  - id: ords-ts
    resource: repo:js/vertebra-client/src/ords/index.ts::ORDSClient
    title: "ORDS collection/duality client, QBE encoding, Arrow fetch, and structured ORDSError"
  - id: apex-ts
    resource: repo:js/vertebra-client/src/ords/apex.ts::ApexOfflineOutbox
    title: "APEX offline outbox BigInt HLC calculation, serialized flush with ApexConflictError, and regex island parser"
  - id: arrow-ts
    resource: repo:js/vertebra-client/src/arrow.ts::ArrowStreamClient
    title: "Arrow IPC byte fetcher and streaming chunk iterator with 6-byte ARROW1 magic check"
  - id: csrf-ts
    resource: repo:js/vertebra-client/src/csrf.ts::csrfFetch
    title: "CSRF fetch helper, currentOrigin override, and foreign Request normalization"
  - id: live-ts
    resource: repo:js/vertebra-client/src/live/index.ts::LiveStateClient
    title: "Binary delta LiveState client with collision detection, syncMark tracking, and bounded offline queue"
  - id: store-ts
    resource: repo:js/vertebra-client/src/store/index.ts::SessionStore
    title: "User-prefixed localStorage session store and createSessionStore factory"
  - id: webmcp-ts
    resource: repo:js/vertebra-client/src/webmcp.ts::registerWebMCPTools
    title: "Validated WebMCP manifest loader, origin-checked header trust, CSRF tool dispatch, and confirmation gate"
  - id: wasm-ts
    resource: repo:js/vertebra-client/src/wasm.ts::WASMClient
    title: "Browser WebAssembly execution bridge with borrowed and owned-v1 memory ABIs"
  - id: telemetry-ts
    resource: repo:js/vertebra-client/src/telemetry.ts::TraceContext
    title: "W3C traceparent and tracestate parser, CSPRNG generator, and case-insensitive header injector"
  - id: react-ts
    resource: repo:js/vertebra-client/src/react/index.tsx::useQuery
    title: "React 19 Suspense query, mutation, ClientProvider identity reset, and realtime hooks"
  - id: react-cache-ts
    resource: repo:js/vertebra-client/src/internal/query_cache.ts::QueryCache
    title: "Scoped QueryCache with LRU eviction, private key isolation, and prefix/glob/predicate invalidation"
  - id: query-transfer-ts
    resource: repo:js/vertebra-client/src/internal/query_transfer.ts::dehydrate
    title: "Allowlisted public GET query transfer dehydrate and hydrate helpers"
  - id: realtime-binding-ts
    resource: repo:js/vertebra-client/src/internal/realtime_binding.ts::bindRealtime
    title: "Browser-guarded realtime binding lifecycle helpers shared across framework adapters"
  - id: vue-ts
    resource: repo:js/vertebra-client/src/vue/index.ts::provideClient
    title: "Vue 3 scoped query cache, query/mutation composables, transfer helpers, and realtime composables"
  - id: svelte-ts
    resource: repo:js/vertebra-client/src/svelte/index.ts::createQuery
    title: "Svelte scoped query cache, store-based query/mutation helpers, transfer helpers, and realtime bindings"
  - id: angular-ts
    resource: repo:js/vertebra-client/src/angular/index.ts::injectQuery
    title: "Angular provideVertebra, provideQueryCache, ClientService, signal query/mutation, and realtime helpers"
  - id: htmx-ts
    resource: repo:js/vertebra-client/src/htmx/index.ts::initHtmx
    title: "HTMX 2 document event integration with standalone HtmxConfig and CSRF header helper"
  - id: vite-ts
    resource: repo:js/vertebra-client/src/vite/index.ts::buildManifestModule
    title: "Vite virtual manifest plugin with abortable polling, route maps, and generateManifestTypes"
  - id: frontend-assets-py
    resource: repo:python/vertebra/framework/frontend/assets.py::FALLBACK_CLIENT_SUBPATHS
    title: "Authoritative 27-entry @vertebra/client subpath export fallback table"
  - id: doc-bundler-sdk
    resource: repo:.agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md
    title: "Frontend domain guide aligned with all 27 @vertebra/client exports"
---

# TypeScript Client SDK Limitations

<!-- truth: start -->
- `@vertebra/client` (zero runtime dependencies, ESM-only, `27` exports: `.` plus `26` subpaths including `./ords`, `./ords/apex`, `./sse`, `./websocket`, and granular `./agent/{mcp,a2a,a2ui,stream,workflow,acp}` entries) leaves MessagePack, Arrow decoding, and peer frameworks to callers, and `src/webmcp.ts` imports `./agent/mcp` directly so `dist/webmcp.js` tree-shakes unused agent modules [^pkg-json] [^tsup-config] [^webmcp-ts] [^frontend-assets-py] [^doc-bundler-sdk].
- `HttpClient` retries only replayable bodies on `GET`/`HEAD`, non-blank `Idempotency-Key`, or explicit `retry: true`, integrates optional `csrf`, and shares true-LRU `BoundedKeySet` (`1024` capacity) with `SseClient` and `WebSocketClient` [^client-ts] [^csrf-ts] [^lru-set-ts].
- `ApexOfflineOutbox` is memory-only (`maxCapacity = 512`, FIFO eviction, serialized `flush()` with `ApexConflictError` on `409`/`412`), and `ApexRegion` parses `<vertebra-island>` tags with regexes without DOM mounting or hydration [^apex-ts].
- `AgentStreamClient` supports `headers`, `credentials`, `csrf`, `timeoutMs`, and SSE metadata while omitting `tokenProvider`, auto-reconnect, and custom paths; `WorkflowLiveSubscriber` is read-only over its private `LiveStateClient` [^agent-stream-ts] [^agent-workflow-ts].
- `A2UISurfaceStore` enforces `maxSurfaces=64`, `maxComponentsPerSurface=1024`, protocol version `1.0`, and bounded DAG projection (`4096` nodes / depth `64`), while omitting transport wiring, component deletion, prop schema checks, `@checks` evaluation, and `children.template`; `renderNodeToHtml` renders 9 static components without action or input attributes [^a2ui-store-ts] [^a2ui-render-ts] [^a2ui-pointer-ts] [^a2ui-types-ts].
- `ACPClient` validates protocol version `1`, session `agentCapabilities`, and caps pending `session/update` notifications (`256` slots, `5s` timeout), while dropping non-`session/update` notifications, non-`select` config options, and relying on caller-supplied `fs/*` and `terminal/*` handlers [^acp-client-ts] [^acp-reverse-rpc-ts] [^acp-parsers-ts] [^acp-types-ts].
- `LiveStateClient` detects 32-bit FNV-1a collisions, rejects unknown `fieldId` and unsolicited replacement snapshots, and uses a memory-only `OfflineDeltaQueue` (default `256`); `ArrowStreamClient` checks 6-byte `ARROW1` + 2 zero pad bytes or `0xffffffff` with request header/signal/credentials hooks without bundling an Arrow Table decoder [^live-ts] [^arrow-ts].
- All four framework adapters (`react`, `vue`, `svelte`, `angular`) share per-provider scoped `QueryCache` (`createQueryCache()`, no global singleton), allowlisted public `GET` `dehydrate`/`hydrate` transfer, and browser-guarded realtime bindings (`Subscription`, `Sse`, `LiveState`, `ACP`) [^react-cache-ts] [^query-transfer-ts] [^realtime-binding-ts] [^react-ts] [^vue-ts] [^svelte-ts] [^angular-ts].
- Remaining adapter limits: React `useQuery` omits `select`, `placeholderData`/`initialData`, polling, focus/reconnect refetch, and stale-while-revalidate; Vue, Svelte, and Angular mutations default `invalidatePattern` to `false` (opt-in invalidation); Svelte function `input`/`enabled` callbacks without a `Readable` store do not auto-track reactive updates; `initHtmx` omits JSON form serialization and `hx-sse`/`hx-ws` helpers; `vitePlugin` omits automatic `.d.ts` disk emission, `handleHotUpdate` debounce, `server.proxy`, auth headers, and `import.meta.hot` [^react-ts] [^vue-ts] [^svelte-ts] [^angular-ts] [^htmx-ts] [^vite-ts].
- Browser APIs constrain `EventSource` (GET-only, no custom headers, no `retry:` read access), `WebSocket` (no custom `Authorization` header), `CSRF` (cannot read `HttpOnly` cookies), `WebMCP` (experimental `modelContext`), and `WebAssembly` (no fuel preemption or `memory.grow()` cap hook) [^sse-ts] [^ws-ts] [^csrf-ts] [^webmcp-ts] [^wasm-ts].
<!-- truth: end -->

This chapter documents verified remaining support boundaries, intentional design choices, and external browser or runtime constraints across `@vertebra/client` (`js/vertebra-client/`). Related chapters cover [Frontend Bundler, Codegen & Client SDK Domain](bundler-and-client-sdk.md), [Client, Bundler, WASM, and Packaging Limitations](client-and-packaging-limitations.md), [WASM Plugin Host & Browser Bridge](wasm.md), [LiveState](../framework/live-state.md), and [MCP Limitations](../agent/mcp-limitations.md).

## Remaining Support Boundaries and Gaps

### Core Client and Internal Utilities (`src/client/*`, `src/internal/*`)

- **Retry and idempotency boundaries**: `HttpClient` retries only when the request body is replayable (excluding `FormData` and `ReadableStream`) and the call is `GET`/`HEAD`, carries a non-blank `Idempotency-Key`, or sets `options.retry: true`. Setting `options.retry: false` also disables 401 token-refresh replay. Optional `csrf` integration applies on non-`requireBearer` calls without stale-token `403` retry [^client-ts] [^csrf-ts].
- **Bounded idempotency memory**: `BoundedKeySet` (`src/internal/lru_set.ts`) performs true LRU promotion on `has()` and duplicate `add()`, with a fixed `1024`-entry cap in `SseClient` and `WebSocketClient` (`MAX_IDEMPOTENCY_KEYS = 1024`) [^lru-set-ts] [^sse-ts] [^ws-ts].

### Router (`src/router.ts`)

- **URL builder only**: `interpolateRoutePath`, `routeUrl`, `wsUrl`, and `createRoutes` provide no history or navigation router, route matching, `popstate`/`hashchange` listeners, optional params, regex constraints, runtime converter checks (`ParamTypeFromConverter` is type-only), or nested object query serialization (`appendQuery` supports primitives and arrays of primitives). `entry.method` is ignored [^router-ts].
- **Explicit SSR `baseUrl` requirement**: Outside browser environments where `window.location` is unavailable, `wsUrl` throws `TypeError` when `options.baseUrl` is omitted instead of assuming a plaintext fallback [^router-ts].

### Server-Sent Events (`src/sse.ts`, `src/internal/sse_events.ts`)

- Browser `SseClient` resumes with `lastEventId`. An empty ID clears the cursor. Messages that inherit the same ID still reach listeners. Only a nonblank, top-level string `idempotencyKey` triggers deduplication in the 1,024-entry LRU. The client supports named listeners, `AbortSignal`, `parseJson`, `pause()`, and `resetReconnect()`. Reconnect defaults are 20 attempts, a 500 ms base delay, and a 30 s cap [^sse-ts] [^sse-cursor-tests].
- Fetch-based `readSseEvents` checks an already-aborted signal first. It rejects failed responses, missing bodies, and media types other than `text/event-stream` with `TypeError`. Media type matching ignores case and parameters. Validation cancels an unlocked body on rejection, and the reader releases its lock on exit [^sse-events-ts] [^sse-parser-tests].
- Internal `SseEventReadOptions` caps `maxLineBytes` at 4 MiB (`4_194_304`) and `maxEventBytes` at 16 MiB (`16_777_216`). `AgentStreamClient`, `A2AClient`, `MCPClient`, and `ACPClient` do not expose overrides for those caps. A single-line `data: <json>` frame counts the `data: ` prefix toward `maxLineBytes`, and `event:` and `id:` lines are each capped by `maxLineBytes`. `maxEventBytes` counts joined UTF-8 `data` bytes and ignores comments. Each chunk from `reader.read()` is decoded through `TextDecoder` before line-length checking [^sse-events-ts].

### WebSocket (`src/websocket.ts`)

- **Offline drops on disconnected sends**: `WebSocketClient.sendFrame` returns `false` and `publish` drops frames when disconnected or in binary mode, with no offline queue [^ws-ts].
- **Pub/sub and binary-mode boundaries**: `connectTimeoutMs` (default `30_000`) applies to both browser and managed sockets, and `PubSubWireFrame` dispatches `"ack"` and `"error"` callbacks (`onAck`, `onError`), while omitting wildcard or pattern topic subscriptions. Binary mode skips JSON heartbeats and runs no liveness probe or timeout unless `binaryHeartbeat` is supplied. `MAX_IDEMPOTENCY_KEYS = 1024` is fixed [^ws-ts].

### Hot Module Reload (`src/hmr/index.ts`)

- **CSS-only hot swap**: `HotReloadClient` hot-swaps only same-origin `<link rel="stylesheet">` elements matching exact `URL.pathname`; any other file change triggers `window.location.reload()`. It ignores inline `<style>` tags and `@import` rules, reloading the page when no `<link>` matches [^hmr-ts].
- **Error overlay and fixed defaults**: `HotReloadClient` attaches `ws.onerror` and clears any `#__vertebra_error_overlay` on open, updates, and reloads, but renders no build-error overlay because server `HmrEventKind` defines no error variant [^hmr-ts] [^hmr-rs]. `DEFAULT_HMR_PATH = "/__vertebra/hmr"`, `RECONNECT_MAX_ATTEMPTS = 20`, `RECONNECT_BASE_MS = 1000`, `RECONNECT_MAX_MS = 30_000`, and `PING_TIMEOUT_MS = 45_000` are not configurable via `HotReloadOptions` [^hmr-ts].

### Agent Client Protocol (`src/acp.ts`, `src/acp/*`)

- **Cancellation, notification, and option boundaries**: `connect(signal?)` supports cancellation, `initialize()` enforces exact `ACP_PROTOCOL_VERSION = 1` compatibility (`-32022` on mismatch), session methods check `cachedAgentCapabilities`, and `ACPReverseRpcDispatcher` caps pending `session/update` notifications at `256` with a `5_000` ms handler/drain timeout (`onProtocolError` on overflow or timeout). `cancel()` remains a fire-and-forget notification, notifications other than `"session/update"` are ignored, and `parseConfigOptions` drops options whose `type` is not `"select"` [^acp-client-ts] [^acp-reverse-rpc-ts] [^acp-parsers-ts] [^acp-types-ts].
- **Host-provided `fs/*` and `terminal/*` handlers**: `ACPClient` dispatches `fs/read_text_file`, `fs/write_text_file`, and `terminal/*` to caller-supplied `filesystemHandler` and `terminalHandler` callbacks and replies with `-32601` when omitted. Defaults are `DEFAULT_REQUEST_TIMEOUT_MS = 300_000`, `DEFAULT_CONNECT_TIMEOUT_MS = 30_000`, and `listSessions` `limit: 50` [^acp-client-ts] [^acp-types-ts].

### Agent SDK (`src/agent/*`)

- **`MCPClient` (`src/agent/mcp.ts`, `src/agent/mcp_protocol.ts`, `src/agent/json.ts`)**:
  - No standalone GET SSE relay exists for server-initiated events or requests outside POST response streams; `parseMcpJsonRpcResponse` closes each stream after one response and routes session-mode server requests (`"id" in frame`) to `onNotification` with no reply path [^mcp-ts] [^mcp-protocol-ts].
  - `mode: "auto"` falls back to session mode (`["2025-11-25", "2025-06-18", "2025-03-26"]`) on `-32022` or HTTP `400`, `404`, `405`, or `501` without stateless error codes, `prepare()` isolates shared negotiation from individual caller aborts, `dispatchPost` forwards `credentials` (default `"same-origin"`), and convenience methods accept `MCPCallOptions` (`signal`, `meta`). `close()` takes no `AbortSignal`, and no wrappers exist for `resources/subscribe`, `resources/unsubscribe`, `resources/templates/list`, `logging/setLevel`, `completion/complete`, or `ping` [^mcp-ts] [^mcp-protocol-ts].
  - `pollTask` tracks `submitted` input IDs only within one call (defaults: timeout `30_000` ms, interval `250` ms, floor `1` ms, `maxInputRounds = 10`). `rememberTools` silently filters out tools with invalid `x-mcp-header` annotations. `consumeRpcSse` throws on zero-event streams and uses unguarded `JSON.parse` [^mcp-ts] [^agent-json-ts].
- **`A2AClient` (`src/agent/a2a.ts`)**:
  - Supports `JSONRPC` and `HTTP+JSON` bindings (via Agent Card `supportedInterfaces`), typed `A2AClientError` (`status`, `code`, `data`), `headers`, `signal`, `tokenProvider`, and same-origin `getAgentCard` endpoint discovery with `redirect: "manual"`. Omits gRPC binding [^a2a-ts].
  - Exposes five core operations (`SendMessage`, `SendStreamingMessage`, `GetTask`, `CancelTask`, `SubscribeToTask`), omitting `tasks/list`, `tasks/pushNotificationConfig/*`, and `agent/getAuthenticatedExtendedCard`. `getAgentCard` fetches `${baseUrl || origin}/.well-known/agent-card.json` (dropping `endpoint` path prefixes) and caches one card/ETag without `Cache-Control` handling. `stream` has no automatic reconnect (callers pass `lastEventId` explicitly to `resubscribeTask`) [^a2a-ts].
- **`AgentStreamClient` (`src/agent/stream.ts`)**:
  - Supports `headers`, `credentials`, `csrf`, and `timeoutMs` on `AgentStreamClientOptions`, SSE `content-type` validation, and `SseEventMeta & { event: string }` (`id`, `retry`, `event`) passed to `onFrame`. `streamChat` takes only `{ signal }` as its third argument and throws `Error("Invalid chat stream payload")` on non-JSON or empty `data:` frames. Omits `tokenProvider` (pass bearer headers on `AgentStreamClientOptions`), automatic reconnect, and configurable endpoint paths [^agent-stream-ts].
- **`WorkflowLiveSubscriber` (`src/agent/workflow.ts`)**:
  - Binds `connectTransport` to `topic: this.roomName` and detaches owned transports on `dispose()` while keeping borrowed `LiveStateClient` instances open. The default internal `LiveStateClient` uses state name `"WorkflowLiveState"` and remains private (read-only subscriber with no mutation or action API) [^agent-workflow-ts].
- **`A2UI` (`src/agent/a2ui/*`)**:
  - **Store and pointer limits**: `A2UISurfaceStore` enforces `maxSurfaces` (default `64`), `maxComponentsPerSurface` (default `1024`), `message.version === "1.0"`, `UNKNOWN_SURFACE` on unknown `deleteSurface`, and full pointer validation via `applyPointerUpdate`. It omits transport wiring, component deletion, schema prop validation, and `@checks` evaluation [^a2ui-store-ts] [^a2ui-pointer-ts].
  - **Renderer and payload limits**: `projectA2UISurface` enforces `MAX_PROJECTED_NODES = 4096` and `MAX_PROJECTED_DEPTH = 64` and excludes `@accessibility`, `@metadata`, and `@checks` via `STRUCTURAL_COMPONENT_KEYS`, while `resolveChildIds` omits `children.template`. `renderNodeToHtml` renders 9 static component types (`Text`, `Button`, `Metric`, `Card`, `Table`, `Form`, `TextField`, `Image`, `Divider`) without action, input, disabled, or placeholder attributes. `createA2UIActionPayload` does not inspect `sendDataModel` [^a2ui-render-ts] [^a2ui-types-ts] [^a2ui-pointer-ts].

### ORDS and APEX (`src/ords/index.ts`, `src/ords/apex.ts`)

- **ORDS client boundaries**: `ORDSClient` (`src/ords/index.ts`) performs `fetch`-based QBE/pagination JSON queries, `Accept: application/vnd.apache.arrow.stream` binary fetches, CRUD with `If-Match`, and throws structured `ORDSError` without automatic OAuth2 token-endpoint exchange or bundled Arrow table decoding [^ords-ts].
- **Outbox and bridge limits**: `ApexOfflineOutbox` supports serialized `flush(send)` raising `ApexConflictError` on HTTP `409`/`412`, and `ApexRegion` exposes `enqueueRowMutation` and `flush`. The outbox remains memory-only (no `localStorage`/`IndexedDB` persistence), hardcodes `maxCapacity = 512` outside `ApexRegionBridgeOptions`, evicts oldest entries via `shift()`, and coalesces only `set_item` mutations (not row mutations). `writePageItem` passes `displayValue = undefined`, and the 3-arg `dispatchDynamicAction` overload omits the `CustomEvent` fallback of the 4-arg overload [^apex-ts].
- **Regex HTML parser**: `ApexRegion.parseIslands` parses `<vertebra-island ...>` tags with regular expressions (breaking on `>` inside attributes, unquoted attributes, comments, or scripts), decodes `&quot;`, `&#x27;`, `&#39;`, `&lt;`, `&gt;`, and `&amp;` (omitting `&apos;` and numeric entities), and turns `JSON.parse` failures into `props = {}`. Returns descriptors only without DOM mounting, hydration, or channel subscriptions [^apex-ts].

### Arrow (`src/arrow.ts`)

- **No Arrow Table decoder**: `ArrowStreamClient.fetchBytes` buffers via `response.arrayBuffer()` while `streamChunks` buffers split prefix chunks, validates `content-type`, supports request headers, `AbortSignal`, `fetchImpl`, `timeoutMs`, `retry`, `tokenProvider`, and `csrf`, and yields raw `Uint8Array` chunks without decoding Arrow Tables [^arrow-ts]. `ARROW_FILE_MAGIC` is the 6-byte `ARROW1` sequence; `hasIpcHeader` validates all 6 magic bytes plus 2 zero padding bytes (`bytes[6] === 0 && bytes[7] === 0`) or leading `0xffffffff` with non-negative int32 length, without validating full message framing or footers [^arrow-ts].

### CSRF (`src/csrf.ts`)

- **No stale-token retry**: `csrfFetch` integrates optionally with `HttpClient`, exposes `currentOrigin` on `CsrfFetchOptions`, normalizes foreign-realm `Request`/`URL` objects across native and custom `fetch` implementations (preserving request metadata fields), and sets `redirect: "error"` when injecting CSRF headers (unless `redirect: "manual"`). It does not retry automatically on stale-token `403` responses [^csrf-ts] [^client-ts].

### LiveState (`src/live/index.ts`)

- **Memory-only offline queue and ticket error stops**: `LiveStateClient` detects 32-bit FNV-1a field collisions, rejects prototype keys, rejects unknown `fieldId` deltas (triggering `requestSync()` when connected), and tracks a single `syncMark` (rejecting unsolicited replacement snapshots). `OfflineDeltaQueue` remains memory-only (`maxOfflineDeltas`, default `256`), coalesces only when `fieldId !== undefined` and `opcode !== ActionCall`, and evicts oldest entries silently. `requestTicket` stops silently on non-408/429 4xx responses, `SyntaxError`, or `TypeError` [^live-ts].

### Store (`src/store/index.ts`)

- **Minimal persistence surface**: `SessionStore` persists only `user:`-prefixed keys to `localStorage` under `vtb:` (re-reading external writes without caching misses); `temp:` and unprefixed keys stay memory-only and no `app:` prefix exists. Callers use `createSessionStore()` for per-request SSR isolation instead of the shared browser `store` instance. Omits cross-tab `storage` listeners, quota error callbacks (`console.warn` only), `clear()`, `keys()`, `has()`, `entries()`, TTL, schema validation, and per-key subscriptions (`subscribe` fires for all keys) [^store-ts].

### WebMCP (`src/webmcp.ts`)

- **Narrow options and confirmation edge cases**: `loadWebMCPManifest` validates manifest and tool descriptor shapes at runtime, and `RegisterWebMCPOptions` supports `mode`, `tokenProvider`, `credentials`, and `csrf` (applied to tool calls and confirmation POSTs unless `csrf: false`), while omitting `traceContext`, `maxInputRounds`, and `onNotification`. `handleConfirmationChallenge` performs one retry only (a second `-32003` propagates) and skips re-prompting when `alreadyConfirmed` is true (pre-flight `onConfirm` omits `confirmationToken` and `reason`). `registerToolsInContext` returns tools silently when `document.modelContext`/`navigator.modelContext` is absent, `dispose()` records async `unregisterTool` errors without awaiting, and `resolveConfirmationUrl` leaves relative `option`/`default` confirmation URLs unresolved against `manifestBase` on same-origin endpoints [^webmcp-ts].

### Framework Adapters

- **Shared cache, transfer, and realtime lifecycle (`src/internal/query_cache.ts`, `src/internal/query_transfer.ts`, `src/internal/realtime_binding.ts`)**:
  - No global `QueryCache` singleton exists. Each framework provider creates or accepts a scoped `QueryCache` (`createQueryCache()`), clears owned caches and closes owned `HttpClient` instances on unmount/disposal, and supports prefix, `/path`, `*` glob, and predicate `invalidate(filter)` matching. `QueryCache.requestKey` isolates custom `headers` and `requireBearer: true` entries under a private key suffix excluded from transfer [^react-cache-ts].
  - `dehydrate(cache, publicPaths)` and `hydrate(cache, payload, publicPaths)` transfer only fulfilled anonymous public `GET` entries without input/query/custom headers/`requireBearer` whose static slash-led paths appear in both server and client `publicPaths` allowlists, escaping HTML script sequences and rejecting unknown versions, extra fields, disallowed/duplicate paths, prototype keys, and credential-named keys atomically without overwriting active entries. Parameterized, authenticated, private-header, pending, and error entries are never transferred [^query-transfer-ts].
  - Realtime helpers (`bindSubscription`, `bindSse`, `bindLiveState`, `bindACP`) are SSR no-ops when `window` or `document` is undefined, and WebSocket subscription helpers pass `{ autoConnect: false, autoClose: false }` so callers control socket connection lifecycle [^realtime-binding-ts].
- **React (`src/react/index.tsx`)**:
  - Suspense retries reuse one consumer per pending cache promise and caller signal. A microtask attaches abort forwarding even when the initial render never commits. Settlement detaches it. Cancelling one caller leaves the shared fetch active for other signals and non-React cache subscribers [^react-ts] [^react-suspense-tests].
  - `ClientProvider` resets its owned `QueryCache` when client identity changes, `useQuery` returns `{ data, refresh }`, `useMutation` supports `invalidatePattern?: QueryFilter | false`, and `useSubscription`, `useSse`, `useLiveState`, and `useACP` clean up on unmount or `AbortSignal`. `useQuery` omits `select`, `placeholderData`/`initialData`, polling, focus/reconnect refetch, and stale-while-revalidate (stale entries re-suspend) [^react-ts] [^react-cache-ts].
  - When `options.signal` is omitted, `useQuery` does not abort an uncommitted, discarded Suspense render. The entry stays pending in `QueryCache` until settlement, timeout, eviction, or invalidation. Standalone `useMutation` does not use `createMutationController`, so it still calls `onSuccess` and `onError` after `reset()` or unmount (unlike Vue, Svelte, and Angular) [^react-ts] [^react-cache-ts].
- **Vue (`src/vue/index.ts`)**:
  - `provideClient(configOrClient, cache?)`, `useQueryCache`, `useQuery`, `useSubscription`, `useSse`, `useLiveState`, and `useACP` share the scoped `QueryCache` and clean up on `onScopeDispose`. `useMutation` does not auto-invalidate the query cache (call `useQueryCache().invalidate(...)` in `onSuccess`) [^vue-ts].
- **Svelte (`src/svelte/index.ts`)**:
  - `setClient(configOrClient, cache?)`, `getQueryCache`, `createQuery` (with `refresh` and `destroy()`), `createSubscription`, `createSse`, `createLiveState`, and `createACP` share the scoped `QueryCache` and clean up on `onDestroy` (or manual `destroy()`/`dispose()` outside component initialization). Function `input` or `options.enabled` callbacks without a `Readable` store do not auto-track reactive updates (pass a `Readable` store or call `refresh()`), and `createMutation` does not auto-invalidate the query cache [^svelte-ts].
- **Angular (`src/angular/index.ts`)**:
  - `provideVertebra`, `provideQueryCache`, `VERTEBRA_CLIENT`, `VERTEBRA_QUERY_CACHE`, `ClientService` (`ngOnDestroy`), `injectQueryCache` (scoped per `EnvironmentInjector`), `injectQuery`, `injectMutation`, `injectSubscription`, `injectSse`, `injectLiveState`, and `injectACP` integrate with `DestroyRef.onDestroy`. `injectMutation` does not auto-invalidate the query cache [^angular-ts].
- **HTMX (`src/htmx/index.ts`)**:
  - `HtmxConfig` is a standalone config (`baseURL`, `headers`, `csrf`, `trustedOrigins`, `onError`) honoring `baseURL` for trusted header injection. Does not serialize HTMX form params as JSON, skips CSRF when `detail.path` is not a non-empty string, and omits `hx-sse` and `hx-ws` helpers [^htmx-ts].
- **Vite (`src/vite/index.ts`)**:
  - Manifest polling uses `AbortController`, deduplicates in-flight polls, and stops on server close or `closeBundle`. `buildManifestModule` emits runtime `routes` and `websocketRoutes` objects only (`generateManifestTypes` generates declaration text without automatic `.d.ts` disk emission), and omits poll timeout, `handleHotUpdate` debounce, `server.proxy` helper, auth headers, `transformIndexHtml`, `buildStart`, and `import.meta.hot` handlers. Missing `method` or `route` fields default to `"GET"` and `""` [^vite-ts].

### Additional SDK Modules (`src/wasm.ts`, `src/telemetry.ts`)

- **`WASMClient` (`src/wasm.ts`)**: Supports `memoryAbi: "borrowed" | "owned-v1"`. In `"borrowed"` mode, `WASMClient` does not call guest `free()`. In `"owned-v1"` mode, it copies output and frees distinct guest allocations via `free(ptr, size)` in `finally` without masking an earlier trap error. Signed 32-bit `alloc` pointers are masked to unsigned values and tested on a 1-page `WebAssembly.Memory` (no live 2 GiB or larger allocation runs in unit tests). `WASMClient` also enforces `assertMemoryRange` on `callJson` and `callMsgpack` with detached-buffer-safe `.slice()` copies. In `instantiateStreaming`, it matches `application/wasm` case-insensitively after stripping parameters, and it re-wraps the response with a plain `application/wasm` header when the raw header differs. Before instantiation, `validateImportedMemories` checks only own enumerable string-keyed properties of `baseImports` and each module import object. It cannot cap `maxMemoryPages` mid-execution during guest `memory.grow()` [^wasm-ts].
- **`TraceContext` (`src/telemetry.ts`)**: Rejects trailing segments on version `00` and empty extension segments, preserves `tracestate`, replaces `traceparent`/`tracestate` headers case-insensitively, and requires `crypto.getRandomValues` (throwing when no CSPRNG is available) [^telemetry-ts].

## Intentional Design Choices

- **Zero runtime dependencies, ESM-only, optional peer frameworks**: `package.json` (`sideEffects: false`, `27` exports: `.` plus `26` subpaths) and `tsup.config.ts` (`sourcemap: false`, no CJS output) omit bundled MessagePack, Arrow decoders, and framework runtimes [^pkg-json] [^tsup-config]. React, Vue, Svelte, and Angular adapters share internal query/mutation controller helpers, and `webmcp.ts` imports `./agent/mcp` directly for tree-shaken bundles. Callers supply `LiveStateTransportCodec` and Arrow decoding [^live-ts] [^arrow-ts].
- **Fail-closed security defaults**:
  - `HttpClient` restricts managed bearer auth to HTTPS (or explicit `allowInsecureLoopback` on `localhost`, `127.0.0.1`, or `[::1]`), sets `credentials: "omit"` on bearer calls, defaults `redirect: "manual"`, and limits automatic 401 replay and retries to safe or explicitly idempotent calls [^client-ts].
  - `ACPClient` rejects JSON-RPC batches, defaults `clientCapabilities` to `fs=false` and `terminal=false`, enforces `wss://` (or loopback `ws://` with `allowInsecureLoopback`) and same-origin / `allowedOrigins` checks on `connectToken`, and cancels permission requests when `onPermissionRequest` is absent or throws [^acp-client-ts] [^acp-parsers-ts].
  - `WebMCP` fails closed with `WebMCPConfirmationDeclinedError` when neither `onConfirm` nor `globalThis.confirm` is present [^webmcp-ts].
  - `CSRF` enforces exact origin matching (no wildcards, paths, or credentials), treats `GET`, `HEAD`, `OPTIONS`, `TRACE`, and `QUERY` as safe methods, and sets `redirect: "error"` when injecting CSRF headers unless `redirect: "manual"` is set [^csrf-ts].
  - `Router` rejects empty segments, `.`, `..`, `\`, `\0`, and up to four layers of percent-encoded traversal [^router-ts].
  - `MCPClient` sends `redirect: "manual"` and rejects `x-mcp-header` inside `$ref` or combinators [^mcp-ts] [^mcp-protocol-ts].
- **LiveState wire scope**: `LiveStateClient` intentionally omits history replay (`replay_since`) and reconnects with `SyncRequest`; `BatchPatch` intentionally omits field deletions [^live-ts].
- **Adapter design choices**:
  - React targets React 19 `use()` and Suspense (`peerDependencies.react: "^19.0.0"`); `staleTime: 0` caches indefinitely per render epoch until `invalidate()` [^pkg-json] [^react-ts] [^react-cache-ts].
  - Svelte uses `svelte/store` rather than Svelte 5 runes so the module compiles as plain `.ts`, despite `peerDependencies.svelte: "^5.0.0"` [^svelte-ts] [^pkg-json].
  - Angular calls `Injectable({ providedIn: "root" })(ClientService)` directly to avoid `experimentalDecorators` (`peerDependencies["@angular/core"]: "^22.0.0"`, where `effect()` requires an injection context) [^angular-ts] [^pkg-json].
  - Vite declares `peerDependencies.vite: "^8.0.0"` [^pkg-json].
  - HTMX targets HTMX 2 (`detail.verb` with `detail.method` fallback) and is an SSR no-op when `document` is undefined [^htmx-ts].
  - HMR has zero import side effects (`initHotReload()` must be called explicitly) [^hmr-ts].

## External Browser, Runtime, and Protocol Constraints

- **Browser `EventSource` API (`src/sse.ts`)**: Browser `EventSource` supports `GET` only, forbids custom headers (such as `Authorization`), cannot attach `Last-Event-ID` on reconnect (requiring `lastEventIdQueryParam` query parameters), cannot expose server `retry:` directives, and requires per-event listeners (no wildcard). `connect()` is an SSR no-op when `EventSource` is undefined [^sse-ts].
- **Browser `WebSocket` authentication (`src/websocket.ts`, `src/acp/client.ts`)**: Browser `WebSocket` cannot send custom `Authorization` headers [^ws-ts] [^acp-client-ts]. `WebSocketClient` uses single-use `wsct.` connect-token subprotocols and leaves native header auth to caller-supplied `connectSocket`; `ACPClient` (`@vertebra/client/agent/acp`) uses a single-use query parameter (`connectToken`, with `RESERVED_CONNECT_TOKEN_PARAMS` blocking `access_token`, `authorization`, `bearer`, `jwt`, and `token`) [^acp-parsers-ts]. `WebSocketClient.connect()` is an SSR no-op when neither `WebSocket` nor `connectSocket` exists.
- **Browser `HttpOnly` cookies and SSR (`src/csrf.ts`)**: JavaScript cannot read `HttpOnly` cookies, so CSRF token lookup requires a `<meta>` tag or `globalThis.__VERTEBRA_CSRF_TOKEN__` and returns `null` during SSR [^csrf-ts].
- **Emerging WebMCP browser global (`src/webmcp.ts`)**: `WebMCP` depends on the non-standard `document.modelContext ?? navigator.modelContext` browser API, which is absent in most runtimes [^webmcp-ts].
- **Browser WebAssembly API (`src/wasm.ts`)**: JavaScript `WebAssembly` provides no fuel or epoch preemption, no `memory.grow()` limit hook, and no WASI sandbox, unlike Python `WASMPluginHost` [^wasm-ts].

## Audit Scope

This chapter covers source modules under `js/vertebra-client/src/`, `package.json`, `tsup.config.ts`, and cross-checked Python and Rust contracts. Generated and vendored directories (`node_modules/` and `dist/`) are excluded.

[^pkg-json]: `js/vertebra-client/package.json`: Package manifest with 27 exports, peer dependencies, and zero runtime dependencies.
[^tsup-config]: `js/vertebra-client/tsup.config.ts`: ESM-only tsup build configuration with sourcemap disabled.
[^client-ts]: `js/vertebra-client/src/client/client.ts`: Core `HttpClient` replayable retry rules, CSRF wiring, timeout, `Retry-After`, and WebSocket lifecycle.
[^lru-set-ts]: `js/vertebra-client/src/internal/lru_set.ts`: True LRU `BoundedKeySet` shared by SSE and WebSocket clients.
[^sse-events-ts]: `js/vertebra-client/src/internal/sse_events.ts`: Fetch SSE parser validating response status and `content-type`.
[^router-ts]: `js/vertebra-client/src/router.ts`: URL builder, path-traversal guards, array query serializer, and explicit SSR `wsUrl` `baseUrl` check.
[^sse-ts]: `js/vertebra-client/src/sse.ts`: `EventSource` SSE client with `AbortSignal`, `parseJson`, `pause()`, `resetReconnect()`, and idempotency handling.
[^ws-ts]: `js/vertebra-client/src/websocket.ts`: Managed WebSocket pub/sub client, connect timeout, `ack`/`error` frames, and binary mode limits.
[^hmr-ts]: `js/vertebra-client/src/hmr/index.ts`: CSS-only hot reload client, exact pathname stylesheet swap, and hardcoded reconnect constants.
[^hmr-rs]: `crates/vertebra-http/src/hmr.rs`: Server `HmrEventKind` enum omitting an error event variant.
[^acp-client-ts]: `js/vertebra-client/src/acp/client.ts`: `ACPClient` supporting WebSocket and Streamable HTTP transports, protocol/capability checks, and client RPCs.
[^acp-reverse-rpc-ts]: `js/vertebra-client/src/acp/reverse_rpc.ts`: Bounded ACP `session/update` notification queue with 5s drain timeout.
[^acp-parsers-ts]: `js/vertebra-client/src/acp/parsers.ts`: ACP capability builder, `connectToken` origin validation, and socket frame decoder.
[^acp-types-ts]: `js/vertebra-client/src/acp/types.ts`: ACP protocol version and default request/connect timeout constants.
[^mcp-ts]: `js/vertebra-client/src/agent/mcp.ts`: `MCPClient` transport negotiation, isolated `prepare` signal, credentials forwarding, and tool filtering.
[^mcp-protocol-ts]: `js/vertebra-client/src/agent/mcp_protocol.ts`: MCP session protocol versions and `x-mcp-header` validation.
[^agent-json-ts]: `js/vertebra-client/src/agent/json.ts`: RPC SSE frame reader throwing on zero-event streams.
[^a2a-ts]: `js/vertebra-client/src/agent/a2a.ts`: `JSONRPC` and `HTTP+JSON` A2A client, same-origin Agent Card discovery, and typed `A2AClientError`.
[^agent-stream-ts]: `js/vertebra-client/src/agent/stream.ts`: `AgentStreamClient` with headers, CSRF, credentials, timeout, SSE metadata, and `AbortSignal` support.
[^agent-workflow-ts]: `js/vertebra-client/src/agent/workflow.ts`: `WorkflowLiveSubscriber` binding `roomName` topic and read-only `LiveState` snapshots.
[^a2ui-types-ts]: `js/vertebra-client/src/agent/a2ui/types.ts`: A2UI catalog IDs and structural component keys.
[^a2ui-pointer-ts]: `js/vertebra-client/src/agent/a2ui/pointer.ts`: Validated JSON Pointer mutator and A2UI action payload builder.
[^a2ui-render-ts]: `js/vertebra-client/src/agent/a2ui/render.ts`: A2UI URL sanitizer, bounded projection walker, and 9-component static HTML renderer.
[^a2ui-store-ts]: `js/vertebra-client/src/agent/a2ui/store.ts`: Bounded A2UI v1.0 surface state store with version and surface existence checks.
[^ords-ts]: `js/vertebra-client/src/ords/index.ts`: `ORDSClient`, `encodeOrdsQbe`, Arrow stream fetch, and structured `ORDSError`.
[^apex-ts]: `js/vertebra-client/src/ords/apex.ts`: `ApexOfflineOutbox` BigInt HLC calculation, serialized `flush` with `ApexConflictError`, and regex island parser.
[^arrow-ts]: `js/vertebra-client/src/arrow.ts`: `ArrowStreamClient` byte fetcher and streaming chunk iterator with 6-byte `ARROW1` magic check.
[^csrf-ts]: `js/vertebra-client/src/csrf.ts`: CSRF fetch helper, `currentOrigin` override, and foreign `Request` normalization.
[^live-ts]: `js/vertebra-client/src/live/index.ts`: Binary delta `LiveStateClient` with collision detection, `syncMark` tracking, and bounded offline queue.
[^store-ts]: `js/vertebra-client/src/store/index.ts`: User-prefixed `localStorage` session store and `createSessionStore` factory.
[^webmcp-ts]: `js/vertebra-client/src/webmcp.ts`: Validated WebMCP manifest loader, origin-checked header trust, CSRF tool dispatch, and confirmation gate.
[^wasm-ts]: `js/vertebra-client/src/wasm.ts`: Browser WebAssembly execution bridge with `borrowed` and `owned-v1` memory ABIs.
[^telemetry-ts]: `js/vertebra-client/src/telemetry.ts`: W3C `traceparent` and `tracestate` parser, CSPRNG generator, and case-insensitive header injector.
[^react-ts]: `js/vertebra-client/src/react/index.tsx`: React 19 Suspense query, mutation, `ClientProvider` identity reset, and realtime hooks.
[^react-cache-ts]: `js/vertebra-client/src/internal/query_cache.ts`: Scoped `QueryCache` with LRU eviction, private key isolation, and prefix/glob/predicate invalidation.
[^query-transfer-ts]: `js/vertebra-client/src/internal/query_transfer.ts`: Allowlisted public `GET` query transfer `dehydrate` and `hydrate` helpers.
[^realtime-binding-ts]: `js/vertebra-client/src/internal/realtime_binding.ts`: Browser-guarded realtime binding lifecycle helpers shared across framework adapters.
[^vue-ts]: `js/vertebra-client/src/vue/index.ts`: Vue 3 scoped query cache, query/mutation composables, transfer helpers, and realtime composables.
[^svelte-ts]: `js/vertebra-client/src/svelte/index.ts`: Svelte scoped query cache, store-based query/mutation helpers, transfer helpers, and realtime bindings.
[^angular-ts]: `js/vertebra-client/src/angular/index.ts`: Angular `provideVertebra`, `provideQueryCache`, `ClientService`, signal query/mutation, and realtime helpers.
[^htmx-ts]: `js/vertebra-client/src/htmx/index.ts`: HTMX 2 document event integration with standalone `HtmxConfig` and CSRF header helper.
[^vite-ts]: `js/vertebra-client/src/vite/index.ts`: Vite virtual manifest plugin with abortable polling, route maps, and `generateManifestTypes`.
[^frontend-assets-py]: `python/vertebra/framework/frontend/assets.py`: Authoritative 27-entry `@vertebra/client` subpath export fallback table.
[^doc-bundler-sdk]: `.agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md`: Frontend domain guide aligned with all 27 `@vertebra/client` exports.
[^sse-cursor-tests]: `js/vertebra-client/tests/sse.test.ts` — EventSource cursor reset and deduplication.
[^sse-parser-tests]: `js/vertebra-client/tests/sse_events.test.ts` — Response validation and chunk boundaries.
[^react-suspense-tests]: `js/vertebra-client/tests/react-suspense.test.tsx` — Cancellation with shared Suspense and cache subscribers.
