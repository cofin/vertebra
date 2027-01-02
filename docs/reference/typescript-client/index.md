# TypeScript client SDK

The `@vertebra/client` SDK provides HTTP, SSE, WebSocket, LiveState, Arrow, Wasm, agent protocol, and framework adapters for browser and TypeScript apps.

| Page | Contents |
| --- | --- |
| **Core, HTTP, and realtime** (this page) | Distribution, package subpaths, HTTP client, retries, CSRF, SSE, WebSockets, HMR, LiveState, and `SessionStore`. |
| **[Agents, ORDS, and binary streams](agents-and-data.md)** | MCP, WebMCP, A2A, ACP, A2UI v1.0, Oracle ORDS client and APEX island bridge, Apache Arrow, WebAssembly, and W3C Trace Context. |
| **[Framework adapters](adapters.md)** | Scoped caches, SSR transfer, query/mutation hooks, and realtime bindings for Vite, React, Vue, Svelte, Angular, and HTMX. |

## Distribution and wheel packaging

The `vertebra-server` wheel bundles the ESM client under `python/vertebra/server/_js/bundle/`. Vertebra serves it at `/__vertebra/client/*` with cache headers and MIME types.

Run `vtb js install` to link declarations into `.vertebra/client` and write `.vertebra/importmap.json`. External bundlers can resolve package exports directly.

## Package subpath exports

`@vertebra/client` exposes tree-shakeable ESM entry points:

| Import path | Description |
| --- | --- |
| `@vertebra/client` | Root barrel exporting HTTP, SSE, WebSocket, live state, ORDS, APEX, Arrow, Wasm, HMR, store, telemetry, router, WebMCP, and agent clients. |
| `@vertebra/client/vite` | Vite plugin for route manifests, declaration generation, preload error recovery, and abortable typegen polling. |
| `@vertebra/client/react` | React 19 provider, query cache, SSR transfer, Suspense hooks, and realtime bindings. |
| `@vertebra/client/vue` | Vue 3 provider, query cache, SSR transfer, reactive composables, and realtime bindings. |
| `@vertebra/client/svelte` | Svelte helpers, query cache, SSR transfer, reactive stores, and realtime bindings. |
| `@vertebra/client/angular` | Angular DI tokens, query cache, SSR transfer, client service, signal, and realtime helpers. |
| `@vertebra/client/htmx` | HTMX 2 request header, CSRF injection, and JSON payload header helper. |
| `@vertebra/client/csrf` | CSRF discovery (`getCsrfToken`, `isTrustedOrigin`) and fetch helpers (`csrfFetch`, `createCsrfFetch`). |
| `@vertebra/client/store` | Reactive `SessionStore`, `createSessionStore` factory, and default `store`. |
| `@vertebra/client/hmr` | Hot-reload client and HMR wire protocol types. |
| `@vertebra/client/sse` | Reconnecting `SseClient` with cursor tracking and idempotency deduplication. |
| `@vertebra/client/websocket` | Reconnecting `WebSocketClient` for JSON pub/sub and binary frames. |
| `@vertebra/client/wasm` | Browser WebAssembly loader, memory ABI options, and magic-byte constants. |
| `@vertebra/client/arrow` | Apache Arrow IPC stream client, options, and wire constants. |
| `@vertebra/client/live` | Binary live-state client, built-in MessagePack codec, hybrid logical clock, offline delta queue, opcodes, and FNV-1a hashing. |
| `@vertebra/client/ords` | Oracle ORDS client (`ORDSClient`), QBE encoding (`encodeOrdsQbe`), Arrow IPC negotiation, and structured `ORDSError`. |
| `@vertebra/client/ords/apex` | Oracle APEX region bridge, offline outbox, conflict error, and island descriptors. |
| `@vertebra/client/telemetry` | W3C `traceparent` and `tracestate` parser, CSPRNG generator, and header injector. |
| `@vertebra/client/router` | Type-safe HTTP and WebSocket route URL interpolation helpers. |
| `@vertebra/client/agent` | MCP, A2A, ACP, agent streaming, workflow live-state, and A2UI v1.0 clients. |
| `@vertebra/client/agent/a2a` | Agent-to-agent client. |
| `@vertebra/client/agent/a2ui` | A2UI surface helpers. |
| `@vertebra/client/agent/acp` | Agent Client Protocol (ACP) WebSocket and Streamable HTTP client (`ACPClient`, `ACPClientError`). |
| `@vertebra/client/agent/mcp` | Model Context Protocol client. |
| `@vertebra/client/agent/stream` | Agent stream consumption. |
| `@vertebra/client/agent/workflow` | Workflow live-state subscriptions. |
| `@vertebra/client/webmcp` | Browser WebMCP auto-registration and tool manifest types. |

## HTTP client, retries, and errors

| Export | Kind | Description |
| --- | --- | --- |
| `HttpClient` | Class | Type-safe fetch client with JSON serialization, timeout handling, replayable-body retries (`GET`/`HEAD`, `Idempotency-Key`, or `retry: true`), optional `csrf` wiring, WebSocket pub/sub, and `close()`. |
| `ClientConfig` | Type | API origin, bearer supplier, refresh hook, CSRF options, fetch credentials, and retry settings. |
| `ClientCallOptions` | Type | Per-call headers, timeout, abort signal, bearer requirement, and replay controls. |
| `RetryConfig` | Type | Maximum attempts, base delay, jitter, and retryable HTTP status codes. |
| `RouteDefinition` | Type | Generated route descriptor containing HTTP `method` and `path` pattern. |
| `RouteRegistry` | Type | Immutable mapping of route names to `RouteDefinition` entries. |
| `RouteResponse` | Type | Typed response wrapper pairing HTTP status, headers, and decoded payload. |
| `RouteUrlOptions` | Type | Path parameters, query parameters, and base URL options for `routeUrl` and `wsUrl`. |
| `CreateRoutesOptions` | Type | Base URL and optional WebSocket route registry configuration for `createRoutes`. |
| `RouteParamValue` | Type | Primitive route parameter value (`string`, `number`, or `boolean`). |
| `RouteQueryValue` | Type | Query parameter value supporting primitives, arrays of primitives, `null`, or `undefined`. |
| `ExtractRouteParams` | Type | Template-literal type extracting typed parameter records from a route path pattern. |
| `RouteParamsInput` | Type | Parameter input record accepted by typed route helpers for a route path pattern. |
| `RouteHelpers` | Type | Typed object returned by `createRoutes` bundling `routes`, `route`, and `wsUrl`. |
| `createRoutes` | Function | Creates instance-bound, typed `route` and `wsUrl` helpers anchored to an optional `baseUrl`. |
| `routeUrl` | Function | Resolves a named route or path template into a formatted HTTP URL with interpolated parameters and query string. |
| `wsUrl` | Function | Resolves a named route or path template into a `ws://` or `wss://` WebSocket URL (requires explicit `baseUrl` outside browsers). |
| `interpolateRoutePath` | Function | Interpolates `{param}` placeholders in a route template with URL-encoded parameter values. |
| `computeBackoffDelay` | Function | Computes an exponential delay capped at `maxDelayMs` (default `30000`) with equal jitter in `[capped / 2, capped]`. |
| `ClientError` | Class | Base error class carrying an optional HTTP `status` code. |
| `NetworkError` | Class | Raised when the underlying `fetch` call fails due to a transport error. |
| `TimeoutError` | Class | Raised when a request exceeds the configured timeout (`status = 408`). |
| `ServerError` | Class | Raised on `5xx` HTTP responses. |
| `ValidationError` | Class | Raised on `422 Unprocessable Entity` responses with structured `fieldErrors`. |
| `throwParsedError` | Function | Parses an error `Response` and throws the matching `ClientError` subclass. |
| `DEFAULT_CSRF_COOKIE_NAME` | Const | Default CSRF cookie name (`"vtb_csrf"`). |
| `DEFAULT_CSRF_HEADER_NAME` | Const | Default CSRF request header name (`"x-csrf-token"`). |
| `CSRF_SAFE_METHODS` | Const | Safe HTTP methods (`GET`, `HEAD`, `OPTIONS`, `TRACE`, `QUERY`) excluded from CSRF injection. |
| `getCsrfToken` | Function | Discovers the active CSRF token from `document.cookie`, `<meta>`, or `globalThis`. |
| `isTrustedOrigin` | Function | Checks whether a target URL is same-origin or matches an explicit trusted origin allowlist. |
| `csrfFetch` | Function | Wraps `fetch` to attach the CSRF header on trusted non-safe requests and sets `redirect: "error"` unless `redirect: "manual"`. |
| `createCsrfFetch` | Function | Builds a pre-configured `CsrfFetch` wrapper with shared token and trusted-origin options. |
| `CsrfTokenOptions` | Type | Cookie, meta tag, and global key overrides for `getCsrfToken`. |
| `CsrfFetchOptions` | Type | Header name, explicit token, `currentOrigin`, trusted origins, safe methods, and fetch overrides. |
| `CsrfRequestInit` | Type | Extended `RequestInit` accepted by `csrfFetch` and `createCsrfFetch`. |
| `CsrfFetch` | Type | Function signature returned by `createCsrfFetch`. |

## Real-time transports

| Export | Kind | Description |
| --- | --- | --- |
| `SseClient` | Class | Reconnecting Server-Sent Events client with `Last-Event-ID` tracking, `AbortSignal`, `parseJson`, `pause()`, `resetReconnect()`, and LRU idempotency deduplication. |
| `SseClientOptions` | Type | Connection URL, `signal`, `parseJson`, reconnection backoff settings, and `stableConnectionMs` for `SseClient`. |
| `SseEventHandler` | Type | Callback signature invoked for each parsed SSE event frame. |
| `SseMessageMeta` | Type | Event ID, event type, and retry metadata accompanying an SSE payload. |
| `WebSocketClient` | Class | Multiplexed WebSocket client supporting pub/sub channels, `"ack"`/`"error"` frames, connect timeout across browser and managed sockets, and automatic reconnect. |
| `WebSocketClientOptions` | Type | Protocols, reconnect policy (`stableConnectionMs`), connect timeout, heartbeat timing, `binaryHeartbeat` probe, `onAck`/`onError`, `wsct.` ticket supplier, and native connector configuration. |
| `WebSocketSubscribeOptions` | Type | Per-subscription connection lifecycle overrides (`autoConnect`, `autoClose`). |
| `WebSocketBinaryFrame` | Type | Binary frame represented as an `ArrayBuffer` or view. |
| `WebSocketConnection` | Type | Socket interface used by a browser or custom native connector. |
| `WebSocketConnectOptions` | Type | Per-attempt endpoint, protocol, header, and cancellation settings. |
| `WebSocketConnector` | Type | Factory for opening a custom socket with the per-attempt settings. |
| `PubSubWireFrame` | Type | Wire frame structure for topic subscribe, publish, unsubscribe, `ack`, and `error` messages. |
| `HotReloadClient` | Class | Development HMR client that hot-swaps same-origin stylesheets by exact pathname, triggers page reloads, and clears `#__vertebra_error_overlay`. |
| `initHotReload` | Function | Bootstraps a singleton `HotReloadClient` in browser development mode. |
| `ServerMessage` | Type | Discriminated union of HMR messages (`connected`, `update`, `css-update`, `full-reload`, `ping`, `types-update`) from the dev server. |

### Reconnect and liveness

`WebSocketClient` and `SseClient` wait `computeBackoffDelay(attempt, baseDelayMs, maxDelayMs)` before each reconnect, spreading retries across the upper half of the capped delay.

| Option | Applies to | Default | Behavior |
| --- | --- | --- | --- |
| `stableConnectionMs` | `WebSocketClientOptions`, `SseClientOptions` | `5000` | Time a connection must stay open before the reconnect count resets. `0` resets immediately on open. |
| `maxReconnectAttempts` | `WebSocketClientOptions`, `SseClientOptions` | `20` | Attempts allowed before stopping reconnects. |
| `heartbeatIntervalMs` | `WebSocketClientOptions` | `20000` | Interval between liveness checks. |
| `heartbeatTimeoutMs` | `WebSocketClientOptions` | `45000` | Silence after which the client closes with code `4000` and reconnects. Every inbound frame resets the timeout. |
| `binaryHeartbeat` | `WebSocketClientOptions` | unset | Builds the probe frame for binary mode (`onBinaryMessage`). |

In JSON pub/sub mode the client sends `{ "type": "ping" }` every heartbeat interval. In binary mode it sends the `binaryHeartbeat` frame only after an interval with no inbound frame. `WebSocketClient.getLastEventId(topic)` returns a value only while subscribed to that topic.

## LiveState and session store

| Export | Kind | Description |
| --- | --- | --- |
| `LiveStateClient` | Class | Synchronizes state with `vertebra.framework.realtime.live.LiveState` over binary MessagePack delta frames with sequence replay, `Ping`/`Pong` liveness, FNV-1a hashing, and `bindQueryCache`. |
| `LiveStateListener` | Type | Listener callback invoked whenever a state snapshot or delta patch is applied. |
| `LiveStateTicketOptions` | Type | Authenticated HTTP client and path used to mint single-use `wsct.` connect tickets. |
| `LiveStateTransportCodec` | Type | MessagePack encoder and decoder interface preserving 64-bit state and timestamp fields. |
| `defaultLiveStateCodec` | Const | Built-in zero-dependency MessagePack codec used automatically by `connectTransport` when `codec` is omitted. |
| `encodeMsgpack`, `decodeMsgpack` | Function | Zero-dependency MessagePack encoder and decoder supporting `bigint` 64-bit integers. |
| `LiveStateTransportOptions` | Type | Room URL, topic, optional `codec`, `ticket`, `invalidateQueries`, authentication, and socket settings. |
| `LiveStateQueryFilter`, `LiveStateQueryInvalidationOptions`, `QueryInvalidator` | Type | Filter and invalidation options for bridging remote `LiveState` updates into `QueryCache`. |
| `StateDeltaMessage` | Type | Decoded state transition message carrying `StateOpcode`, `stateId`, `fieldId`, `timestampNs`, `sequence`, and `lastSequence`. |
| `StateOpcode` | Const | Numeric opcodes (`FieldSet`, `FieldDelete`, `ObjectReplace`, `SyncRequest`, `SyncResponse`, `ActionCall`, `ActionResult`, `BatchPatch`, `Ping`, `Pong`). |
| `StateOpcodeValue` | Type | Union of valid `StateOpcode` numeric values. |
| `HybridLogicalClock` | Class | Monotonic physical and logical timestamp generator for causal ordering of offline mutations. |
| `OfflineDeltaQueue` | Class | Bounded in-memory queue (`new OfflineDeltaQueue(maxEntries = 256)`) holding one delta per field while disconnected. |
| `fnv1aFieldId` | Function | Computes a 32-bit FNV-1a hash for a state field name. |
| `fnv1aStateId` | Function | Computes a 64-bit FNV-1a hash for a state name and optional room key (`name:key`). |
| `SessionStore` | Class | Reactive key-value store persisting `user:`-prefixed keys to `localStorage` under `vtb:` (`temp:` and unprefixed keys stay in memory). |
| `createSessionStore` | Function | Creates an isolated `SessionStore` instance for SSR requests or tests. |
| `store` | Const | Default browser-shared `SessionStore` instance; prefer `createSessionStore()` during SSR. |

### LiveState client behavior

- **Offline queue**: `new LiveStateClient(name, initial, { stateKey, maxOfflineDeltas })` sizes the client's `OfflineDeltaQueue` (default `256`). A later write to a queued field replaces the queued delta when its timestamp is equal or newer; a new field at capacity evicts the oldest entry.
- **Connect and replay**: `connectTransport` flushes queued offline deltas, sends `SyncRequest` with `lastSequence` so the room can replay missed deltas, and tracks a pending `syncMark` when a full `SyncResponse` is needed.
- **Liveness**: `connectTransport` sends lightweight `StateOpcode.Ping` probes after each quiet `heartbeatIntervalMs` (answered by `StateOpcode.Pong`), avoiding full snapshot encodes on heartbeats.
- **`BatchPatch`**: carries `{ opcode: StateOpcode.BatchPatch, stateId, timestampNs, value, sequence }` where `value` is a plain object keyed by field name. Accepted fields apply together in one notification.
- **Query cache bridge**: call `live.bindQueryCache(cache, filter)` or pass `invalidateQueries` to `connectTransport` to invalidate matching `QueryCache` entries when remote state updates arrive.
