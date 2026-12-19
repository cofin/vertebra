# TypeScript Client SDK

`@vertebra/client` (`src/ts/vertebra-client/`) provides typed HTTP requests, retries, SSE and WebSocket streams, binary `LiveState` sync, Oracle APEX island bridges, Apache Arrow streaming, WebAssembly loading, MCP and A2A clients, and framework adapters.

## Distribution & Wheel Packaging

`@vertebra/client` ships inside the `vertebra-core` Python wheel (`src/py/vertebra/server/_js/bundle/`), so projects do not need npm to install or serve it:

- **Runtime Serving**: Vertebra serves ESM modules under `/__vertebra/client/*` (such as `/__vertebra/client/index.js` and `/__vertebra/client/react/index.js`) with cache headers and MIME types.
- **Local Type Linking**: `vtb js install` links the bundled `.d.ts` files into `.vertebra/client` and writes `.vertebra/importmap.json` for editor autocomplete without Node or npm.
- **External Bundlers**: The package keeps standard `package.json` subpath exports and ESM entry points for Vite, Webpack, or Node toolchains.

## Package Subpath Exports

`@vertebra/client` exposes tree-shakeable ESM entry points:

| Import Path | Description |
| --- | --- |
| `@vertebra/client` | Root barrel re-exporting HTTP, SSE, WebSocket, live state, APEX, Arrow, Wasm, HMR, store, telemetry, router, WebMCP, agent, and ACP clients. |
| `@vertebra/client/vite` | Vite plugin for virtual route manifests, declaration generation, and abortable typegen polling. |
| `@vertebra/client/react` | React 19 context provider, scoped query cache, SSR transfer, Suspense query/mutation hooks, and realtime bindings. |
| `@vertebra/client/vue` | Vue 3 provider, scoped query cache, SSR transfer, reactive query/mutation composables, and realtime bindings. |
| `@vertebra/client/svelte` | Svelte context helpers, scoped query cache, SSR transfer, reactive query/mutation stores, and realtime bindings. |
| `@vertebra/client/angular` | Angular DI tokens, scoped query cache, SSR transfer, client service, signal query/mutation, and realtime helpers. |
| `@vertebra/client/htmx` | HTMX 2 request header, automatic CSRF injection, and JSON payload header helper. |
| `@vertebra/client/csrf` | Origin-checked CSRF token discovery (`getCsrfToken`, `isTrustedOrigin`) and fetch helpers (`csrfFetch`, `createCsrfFetch`). |
| `@vertebra/client/store` | Client-side reactive `SessionStore`, per-request `createSessionStore` factory, and default browser `store`. |
| `@vertebra/client/hmr` | Development hot-reload client and HMR wire protocol types. |
| `@vertebra/client/wasm` | Browser WebAssembly loader, memory ABI options, and magic-byte constants. |
| `@vertebra/client/arrow` | Apache Arrow IPC stream client, options, and wire constants. |
| `@vertebra/client/live` | Binary live-state client, hybrid logical clock, offline delta queue, opcodes, and FNV-1a hashing. |
| `@vertebra/client/apex` | Oracle APEX region bridge, offline outbox, conflict error, and island descriptors. |
| `@vertebra/client/telemetry` | W3C `traceparent` and `tracestate` parser, CSPRNG generator, and header injector. |
| `@vertebra/client/router` | Type-safe HTTP and WebSocket route URL interpolation helpers. |
| `@vertebra/client/agent` | MCP, A2A, agent streaming, workflow live-state, and A2UI v1.0 clients. |
| `@vertebra/client/acp` | Agent Client Protocol (ACP) WebSocket and Streamable HTTP client (`ACPClient`, `ACPClientError`). |
| `@vertebra/client/webmcp` | Browser WebMCP auto-registration and tool manifest types. |

## HTTP Client, Retries & Errors

```typescript
import {
  HttpClient,
  ClientError,
  NetworkError,
  TimeoutError,
  ServerError,
  ValidationError,
  throwParsedError,
  computeBackoffDelay,
  routeUrl,
  wsUrl,
  createRoutes,
  interpolateRoutePath,
  CSRF_SAFE_METHODS,
  DEFAULT_CSRF_COOKIE_NAME,
  DEFAULT_CSRF_HEADER_NAME,
  csrfFetch,
  createCsrfFetch,
  getCsrfToken,
  isTrustedOrigin,
  type CsrfFetch,
  type CsrfFetchOptions,
  type CsrfRequestInit,
  type CsrfTokenOptions,
  type ClientCallOptions,
  type ClientConfig,
  type CreateRoutesOptions,
  type ExtractRouteParams,
  type RetryConfig,
  type RouteDefinition,
  type RouteHelpers,
  type RouteParamValue,
  type RouteParamsInput,
  type RouteQueryValue,
  type RouteRegistry,
  type RouteResponse,
  type RouteUrlOptions,
} from "@vertebra/client";
```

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
| `createRoutes` | Function | Creates instance-bound, strictly typed `route` and `wsUrl` helpers anchored to an optional `baseUrl`. |
| `routeUrl` | Function | Resolves a named route or path template into a formatted HTTP URL with interpolated parameters and query string. |
| `wsUrl` | Function | Resolves a named route or path template into a `ws://` or `wss://` WebSocket URL (requires explicit `baseUrl` outside browsers). |
| `interpolateRoutePath` | Function | Interpolates `{param}` placeholders in a route template with URL-encoded parameter values. |
| `computeBackoffDelay` | Function | Computes an exponential delay capped at `maxDelayMs` (default `30000`) with equal jitter. The result lies in `[capped / 2, capped]`. |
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

## Real-Time Transports

```typescript
import {
  SseClient,
  type SseClientOptions,
  type SseEventHandler,
  type SseMessageMeta,
  WebSocketClient,
  type WebSocketClientOptions,
  type WebSocketSubscribeOptions,
  type PubSubWireFrame,
  HotReloadClient,
  initHotReload,
  type ServerMessage,
} from "@vertebra/client";
```

| Export | Kind | Description |
| --- | --- | --- |
| `SseClient` | Class | Reconnecting Server-Sent Events client with `Last-Event-ID` tracking, `AbortSignal`, `parseJson`, `pause()`, `resetReconnect()`, and true-LRU idempotency deduplication. |
| `SseClientOptions` | Type | Connection URL, `signal`, `parseJson`, reconnection backoff settings, and `stableConnectionMs` for `SseClient`. |
| `SseEventHandler` | Type | Callback signature invoked for each parsed SSE event frame. |
| `SseMessageMeta` | Type | Event ID, event type, and retry metadata accompanying an SSE payload. |
| `WebSocketClient` | Class | Multiplexed WebSocket client supporting pub/sub channels, `"ack"`/`"error"` frames, connect timeout across browser and managed sockets, and automatic reconnect. |
| `WebSocketClientOptions` | Type | Protocols, reconnect policy (`stableConnectionMs`), connect timeout, heartbeat timing, `binaryHeartbeat` probe, `onAck`/`onError`, ticket supplier, and native connector configuration. |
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

`WebSocketClient` and `SseClient` wait `computeBackoffDelay(attempt, baseDelayMs, maxDelayMs)` before each reconnect, so clients that lose the same server spread their retries across the upper half of the capped delay.

| Option | Applies to | Default | Behavior |
| --- | --- | --- | --- |
| `stableConnectionMs` | `WebSocketClientOptions`, `SseClientOptions` | `5000` | Time a connection must stay open before the reconnect attempt count returns to zero. `0` resets the count as soon as the connection opens. |
| `maxReconnectAttempts` | `WebSocketClientOptions`, `SseClientOptions` | `20` | Attempts allowed before the client stops reconnecting. |
| `heartbeatIntervalMs` | `WebSocketClientOptions` | `20000` | Interval between liveness checks. |
| `heartbeatTimeoutMs` | `WebSocketClientOptions` | `45000` | Silence after which the client ends the connection locally with close code `4000` and schedules a reconnect. Every inbound frame restarts the timeout. |
| `binaryHeartbeat` | `WebSocketClientOptions` | unset | Builds the probe frame for binary mode (`onBinaryMessage`). The server must answer it. |

A server that accepts each connection and closes it inside the stable period never resets the count. The delay grows to `maxDelayMs`, and the client stops after `maxReconnectAttempts`.

In JSON pub/sub mode the client sends `{ "type": "ping" }` every heartbeat interval. The heartbeat timeout reconnects any client that was not closed with `close()`, including one opened by `connect()` with no subscriptions. In binary mode the client sends the `binaryHeartbeat` frame only after an interval with no inbound frame. A binary client without `binaryHeartbeat` runs no probe and no timeout.

`WebSocketClient.getLastEventId(topic)` returns a value only for a subscribed topic. Removing the last subscription for a topic discards its event ID, and a late frame for an unsubscribed topic records nothing.

## Live State & Session Store

```typescript
import {
  LiveStateClient,
  type LiveStateListener,
  type StateDeltaMessage,
  StateOpcode,
  type StateOpcodeValue,
  HybridLogicalClock,
  OfflineDeltaQueue,
  fnv1aFieldId,
  fnv1aStateId,
  createSessionStore,
  SessionStore,
  store,
} from "@vertebra/client";
```

| Export | Kind | Description |
| --- | --- | --- |
| `LiveStateClient` | Class | Synchronizes component state with `vertebra.framework.realtime.live.LiveState` over binary delta frames with 32-bit FNV-1a collision detection and single `syncMark` reconciliation. |
| `LiveStateListener` | Type | Listener callback invoked whenever a state snapshot or delta patch is applied. |
| `LiveStateTicketOptions` | Type | Authenticated HTTP client and fixed path used for ticket issuance. |
| `LiveStateTransportCodec` | Type | MessagePack encoder and decoder preserving 64-bit state and timestamp fields. |
| `LiveStateTransportOptions` | Type | Room URL, topic, codec, authentication, and socket settings. `connectTransport` supplies `binaryHeartbeat` itself. |
| `StateDeltaMessage` | Type | Decoded state transition message containing `StateOpcode`, field hash, and HLC timestamp. |
| `StateOpcode` | Const | Numeric opcodes (`FieldSet`, `FieldDelete`, `ObjectReplace`, `SyncRequest`, `SyncResponse`, `ActionCall`, `ActionResult`, `BatchPatch`) for binary state deltas. |
| `StateOpcodeValue` | Type | Union of valid `StateOpcode` numeric values. |
| `HybridLogicalClock` | Class | Monotonic physical + logical timestamp generator for causal ordering of offline mutations. |
| `OfflineDeltaQueue` | Class | Bounded in-memory queue (`new OfflineDeltaQueue(maxEntries = 256)`) holding one delta per field for local mutations made while disconnected. |
| `fnv1aFieldId` | Function | Computes a 32-bit FNV-1a hash for a state field name. |
| `fnv1aStateId` | Function | Computes a 64-bit FNV-1a hash for a state room identifier. |
| `SessionStore` | Class | Reactive key-value store persisting `user:`-prefixed keys to `localStorage` under `vtb:` (`temp:` and unprefixed keys stay in memory; no `sessionStorage` or cross-tab `storage` listener). |
| `createSessionStore` | Function | Creates an isolated `SessionStore` instance for SSR requests or tests. |
| `store` | Const | Default browser-shared `SessionStore` instance; prefer `createSessionStore()` during SSR. |

### LiveState client behavior

- **Offline queue**: `new LiveStateClient(name, initial, { maxOfflineDeltas })` sizes the client's `OfflineDeltaQueue` (default `256`). A value that is not a positive integer throws `TypeError`. A later write to a queued field replaces the queued delta when its timestamp is equal or newer. A new field arriving at capacity evicts the oldest entry.
- **Local writes**: `mutate(key, value)` always stamps the field and sends or queues the delta. It copies state and notifies listeners only when the value differs under `Object.is`.
- **Inbound frames**: one decoded message causes at most one state copy and one listener notification. An echo that carries the value the field already holds records the timestamp and notifies nobody. Unknown `fieldId` deltas report an error via `onError` and trigger `requestSync()` when connected.
- **`BatchPatch`**: the decoded message is `{ opcode: StateOpcode.BatchPatch, stateId, timestampNs, value }`, where `value` is a plain object keyed by field name. Every field shares `timestampNs`. Each field is accepted or skipped by the per-field last-write-wins rule, and the accepted fields apply together. `applyServerDelta` returns `false` when no field is accepted. Deletions travel as `FieldDelete` frames.
- **Connect order**: a transport from `connectTransport` flushes the offline queue, sends `SyncRequest`, and records a single pending `syncMark`. A matching replacement snapshot keeps the local value of every field written after `syncMark` and requests one more `SyncRequest` to converge; unsolicited replacement snapshots without a pending `syncMark` are rejected via `onError`.
- **Liveness**: a transport from `connectTransport` sends a `SyncRequest` as its `binaryHeartbeat` probe after each quiet `heartbeatIntervalMs`, and reconnects after `heartbeatTimeoutMs` of silence.

## Agent Protocols: MCP, WebMCP & A2A

```typescript
import {
  MCPClient,
  type MCPClientOptions,
  type MCPCallOptions,
  MCP_PROTOCOL_VERSION,
  encodeMcpHeaderValue,
  A2AClient,
  A2AClientError,
  type A2AClientOptions,
  AgentStreamClient,
  type AgentStreamClientOptions,
  type SseEventMeta,
  WorkflowLiveSubscriber,
  type WorkflowLiveStatePayload,
  registerWebMCPTools,
  type RegisterWebMCPOptions,
  type WebMCPConfirmationApprover,
  type WebMCPConfirmationDecisionContext,
  WebMCPConfirmationDeclinedError,
  type WebMCPConfirmationHandler,
  type WebMCPConfirmationMode,
  type WebMCPConfirmationRequest,
  type WebMCPManifest,
  type WebMCPRegistrationHandle,
  type WebMCPToolDescriptor,
  type BrowserModelContext,
  type BrowserModelContextTool,
} from "@vertebra/client";
```

| Export | Kind | Description |
| --- | --- | --- |
| `MCPClient` | Class | Streamable HTTP client for invoking MCP tools, reading resources, and fetching prompts. |
| `MCPClientOptions` | Type | Endpoint, protocol mode, per-request capabilities, bearer supplier, and input handlers. |
| `MCPCallOptions` | Type | Per-call cancellation (`signal`), interactive continuation (`driveInputs`), schema (`inputSchema`), and `meta` (`_meta` JSON object forwarded on MCP JSON-RPC `params`). |
| `MCPClientError` | Class | MCP transport or JSON-RPC error retaining status and protocol error data. |
| `MCPInputHandler` | Type | Host callback that supplies a typed response for a continuation request. |
| `MCPInputPending` | Class | Carries an incomplete result that requires application input. |
| `MCPTask` | Type | Polled task state and any outstanding input or terminal result. |
| `MCP_PROTOCOL_VERSION` | Const | Supported Model Context Protocol version constant. |
| `encodeMcpHeaderValue` | Function | Encodes values requiring the MCP UTF-8 Base64 routing header envelope. |
| `A2AClient` | Class | Agent-to-Agent client supporting `JSONRPC` and `HTTP+JSON` bindings, same-origin `AgentCard` discovery, and remote task management. |
| `A2AClientError` | Class | Typed A2A error carrying optional HTTP `status`, JSON-RPC `code`, and `data`. |
| `A2AClientOptions` | Type | Endpoint, base URL, `headers`, `signal`, `tokenProvider`, and custom `transport` options for `A2AClient`. |
| `AgentStreamClient`, `AgentStreamClientOptions`, `SseEventMeta`, `isAgentStreamFrame`, `AgentChatRequest`, `GenerationOptions`, `ServiceTier`, `AgentUsage`, `WorkflowResumeResult` | Class / Fn / Type | Streams `AgentRuntime` SSE frames (`streamChat(request, onFrame, { signal, headers, credentials, csrf, timeoutMs })`, passing `SseEventMeta` to `onFrame`), resumes workflows (`resumeWorkflow()`), and types chat options, service tiers, and usage. |
| `AgentStreamEventType`, `AgentStreamFrameBase`, `AgentStreamFrame`, `AgentDeltaFrame`, `AgentThoughtFrame`, `AgentToolCallFrame`, `AgentToolResultFrame`, `AgentTransferFrame`, `AgentConfirmationRequiredFrame`, `AgentWorkflowProgressFrame`, `AgentRequestInputFrame`, `AgentScreeningFlushFrame`, `AgentScreeningReplacedFrame`, `AgentDoneFrame`, `AgentErrorFrame` | Type | Discriminated SSE frame types emitted by `AgentRuntime` and hooks. |
| `WorkflowLiveSubscriber`, `WorkflowLiveStatePayload`, `PendingInterruptPayload` | Class / Type | Subscribes to `WorkflowEngine` steps, routes, and `RequestInput` interrupts bound to `roomName` (`dispose()` detaches owned transports and drops listeners). |
| `createLiveContextUpdateFrame`, `isGeminiLiveGoAwayEvent`, `isGeminiLiveSessionResumptionUpdateEvent`, `GeminiLiveContextUpdateEvent`, `GeminiLiveBridgeGoAwayEvent`, `GeminiLiveRawGoAwayEvent`, `GeminiLiveGoAwayEvent`, `GeminiLiveSessionResumptionUpdateEvent`, `GeminiLiveServerEvent` | Fn / Type | Gemini Live context updates, `goAway` and `sessionResumptionUpdate` guards, and server event types. |
| `registerWebMCPTools` | Function | Fetches and validates `/.well-known/webmcp.json` (or an inline `WebMCPManifest`) and registers advertised tools with `document.modelContext` or `navigator.modelContext`. |
| `RegisterWebMCPOptions` | Type | Options (`manifestUrl`, `modelContext`, `fetchImpl`, `headers`, `trustedOrigins`, `signal`, `onConfirm`, `confirmationEndpoint`, `confirmationMode`, `csrf`, `approveConfirmation`, `mode`, `tokenProvider`, `credentials`, `clientCapabilities`, `inputHandlers`) for `registerWebMCPTools`. Tool calls reach `fetchImpl` with CSRF protection by default and an `AbortSignal` derived from the caller's signal. |
| `WebMCPConfirmationMode` | Type | Confirmation strategy (`"auto" | "client" | "server"`, default `"auto"`). `"auto"` confirms `requiresConfirmation` tools locally and resolves server `-32003` challenges; `"client"` performs client-side gating only; `"server"` defers prompting until a `-32003` challenge arrives. |
| `WebMCPConfirmationRequest` | Type | Payload (`tool`, `args`, the call `signal`, optional `confirmationToken`, `reason`, and the browser's `requestUserInteraction`) supplied to `WebMCPConfirmationHandler`. |
| `WebMCPConfirmationDeclinedError` | Class | `Error` subclass thrown when the user, or a missing confirmation UI, declines a tool call. Carries `tool` and, for server challenges, `confirmationToken`. |
| `WebMCPConfirmationHandler` | Type | Confirmation callback `(request: WebMCPConfirmationRequest) => boolean | Promise<boolean>` passed as `onConfirm`; falls back to `globalThis.confirm` and fails closed when unavailable. |
| `WebMCPConfirmationDecisionContext` | Type | Context (`token`, `decision`: `"approve" | "reject"`, `tool`, `args`, `endpoint`, optional `signal`, and `reason`) passed to `WebMCPConfirmationApprover`. |
| `WebMCPConfirmationApprover` | Type | Custom decision submitter `(context: WebMCPConfirmationDecisionContext) => void | Promise<void>` passed as `approveConfirmation` to override the default `POST` to `confirmationEndpoint`. |
| `WebMCPRegistrationHandle` | Type | Handle returned by `registerWebMCPTools` containing `tools`, per-tool `errors`, and `dispose()`. |
| `WebMCPManifest` | Type | Discovery payload schema served at `/.well-known/webmcp.json`: `protocolVersion`, `mcpEndpoint`, optional `confirmationEndpoint` (a route template or `null`), and `tools`. |
| `WebMCPToolDescriptor` | Type | Tool descriptor schema with `name`, `title`, `description`, `inputSchema`, `outputSchema`, `endpoint`, and `requiresConfirmation`. |
| `BrowserModelContext` | Type | W3C WebMCP `document.modelContext` / `navigator.modelContext` browser interface (`registerTool`, `unregisterTool`). |
| `BrowserModelContextTool` | Type | Tool registration object passed to `modelContext.registerTool(tool, { signal })`. |

### Agent Client Protocol (ACP)

Import ACP primitives from `@vertebra/client` or `@vertebra/client/acp`:

| Export | Kind | Description |
| --- | --- | --- |
| `ACPClient`, `ACPClientError` | Class | WebSocket and Streamable HTTP ACP client (`protocolVersion: 1`) and protocol error preserving `code` and `data`. |
| `ACP_PROTOCOL_VERSION`, `ACP_DEFAULT_CONNECT_TOKEN_PARAM` | Const | Wire version (`1`) and single-use connect-token query parameter (`"connect_token"`). |
| `ACP_AUTH_REQUIRED`, `ACP_RESOURCE_NOT_FOUND`, `ACP_REQUEST_CANCELLED`, `ACP_UNSUPPORTED_PROTOCOL_VERSION` | Const | JSON-RPC error codes (`-32000`, `-32002`, `-32800`, `-32022`). |
| `ACPClientOptions`, `ACPTransportMode`, `ACPWebSocketLike`, `ACPProtocolErrorHandler` | Type | Endpoint, transport mode, connect token, custom WebSocket, and malformed-frame handler options. |
| `ACPFilesystemHandler`, `ACPTerminalHandler` | Type | Reverse RPC handlers for client filesystem and terminal tool callbacks. |
| `ACPInitializeOptions`, `ACPInitializeResult`, `ACPImplementationInfo`, `ACPAuthMethod`, `ACPAuthenticateResult`, `ACPAuthStatusResult` | Type | Handshake, peer identity, and authentication contracts. |
| `ACPClientCapabilities`, `ACPAgentCapabilities`, `ACPFilesystemCapabilities`, `ACPMCPCapabilities`, `ACPPromptCapabilities`, `ACPSessionCapabilities`, `ACPMCPServerConfig` | Type | Client/agent capability flags and session MCP server configuration. |
| `ACPNewSessionOptions`, `ACPLoadSessionOptions`, `ACPListSessionsOptions`, `ACPSessionResult`, `ACPSessionListResult`, `ACPSessionInfo` | Type | Session creation, replay, and listing contracts. |
| `ACPSessionModesState`, `ACPSessionMode`, `ACPConfigOption`, `ACPConfigOptionValue`, `ACPSetConfigOptionResult`, `ACPAvailableCommand` | Type | Session modes, config options, and slash commands. |
| `ACPPromptOptions`, `ACPPromptResult`, `ACPStopReason`, `ACPUsage`, `ACPContentBlock`, `ACPDiffContent`, `ACPToolCallContent`, `ACPToolCallLocation` | Type | Prompt execution, content blocks, tool calls, and token usage. |
| `ACPSessionUpdate`, `ACPSessionUpdateKind`, `ACPUpdateHandler`, `ACPPlanEntry` | Type | Ordered `session/update` notifications and plan step entries. |
| `ACPPermissionRequest`, `ACPPermissionOption`, `ACPPermissionOptionKind`, `ACPPermissionOutcome`, `ACPPermissionHandler` | Type | Mid-turn `session/request_permission` prompt and decision contracts. |

### A2UI v1.0 Surface Processor

Import A2UI v1.0 surface helpers from `@vertebra/client` or `@vertebra/client/agent`:

| Export | Kind | Description |
| --- | --- | --- |
| `A2UISurfaceStore` | Class | Stateful A2UI v1.0 processor (`createSurface`, `updateComponents`, `updateDataModel`, `deleteSurface`) with catalog validation and reactive subscriptions. |
| `A2UI_PROTOCOL_VERSION`, `A2UI_MCP_EXTENSION`, `A2UI_MIME_TYPE`, `A2UI_A2A_EXTENSION`, `A2UI_BASIC_CATALOG_ID`, `A2UI_STANDARD_CATALOG_IDS` | Const | A2UI v1.0 protocol, MCP/A2A extension, MIME, and standard catalog constants. |
| `resolveA2UIBinding`, `resolveA2UIPointer`, `isA2UIPathBinding`, `createA2UIActionPayload` | Function | RFC 6901 `{"@path": ...}` data-model resolvers and user-action payload builder. |
| `escapeA2UIText`, `projectA2UISurface`, `renderA2UISurfaceToHtml` | Function | HTML escaping, cycle-safe tree projection, and XSS-safe HTML rendering. |
| `A2UISurfaceStoreOptions`, `A2UISurfaceState`, `A2UISurfaceStoreEvent`, `A2UISurfaceStoreListener`, `A2UIProcessResult` | Type | Store options, immutable surface snapshots, change events, and processing results. |
| `A2UIMessage`, `A2UICreateSurfacePayload`, `A2UIUpdateComponentsPayload`, `A2UIUpdateDataModelPayload`, `A2UIDeleteSurfacePayload` | Type | Discriminated wire envelope types for A2UI v1.0 updates. |
| `A2UIComponent`, `A2UIRenderNode`, `A2UIPathBinding`, `A2UIActionInput`, `A2UIError`, `A2UIErrorCode` | Type | Component nodes, render trees, path bindings, action inputs, and structured error codes. |

### Streaming, cancellation & WebMCP confirmation

`AgentStreamClient.streamChat` reads the response as a WHATWG event stream: lines end with LF, CR, or CRLF, and consecutive `data:` lines join with a newline. Each event's data is parsed as JSON and passed to `onFrame`; data that is not JSON arrives as the raw string, and an event with an empty `data:` field arrives as `""`. A final event that the stream ends without terminating is still delivered. Aborting `signal` rejects the promise with `signal.reason`. The stream reader is released on every exit, including when `onFrame` throws.

`registerWebMCPTools` keeps one `MCPClient` per resolved tool endpoint for the life of the registration. A relative `mcpEndpoint` or tool `endpoint` in a manifest fetched from `manifestUrl` resolves against the manifest URL, so a manifest served by `https://api.example.com` with `mcpEndpoint: "/mcp"` sends tool calls to `https://api.example.com/mcp`. Relative endpoints in a manifest passed inline resolve against the page. An absolute MCP endpoint on another origin is used as given.

The `headers` option goes with the manifest request and with tool calls to the manifest's own origin. When a fetched or inline manifest names an MCP or tool endpoint on a different origin, tool calls to it carry no `headers` unless that origin appears in `trustedOrigins` (for example `trustedOrigins: ["https://mcp.example.com"]`). The signal that `fetchImpl` receives follows the caller's signal and is a different object, so compare its `aborted` state and not its identity.

When `confirmationMode` is `"auto"` (default) or `"server"` and `MCPClient.callTool` raises an `MCPClientError` with JSON-RPC code `-32003` carrying `data.confirmationToken`, `registerWebMCPTools` handles the server confirmation challenge in a single retry:

1. If not already confirmed client-side in `"auto"` mode, it invokes `onConfirm` (or `globalThis.confirm`) with `{ tool, args, signal, confirmationToken, reason, requestUserInteraction }`. `signal` aborts when the call is cancelled, so a custom dialog can close itself. `requestUserInteraction` is the function the browser passed to `execute`; wrap your prompt in it when the browser requires user activation.
2. It submits `{ decision: "approve" | "reject" }` through `approveConfirmation` or a `POST` request to the confirmation endpoint, wrapped with `csrfFetch` using `csrf` options unless `csrf: false` is set.
3. On approval, it retries `MCPClient.callTool` once with `meta: { "vertebra/confirmationToken": token }` forwarded as JSON-RPC `params._meta`. If the user declines, it submits a best-effort `"reject"` decision and throws `WebMCPConfirmationDeclinedError`.

A declined client-side prompt for a `requiresConfirmation` tool also throws `WebMCPConfirmationDeclinedError`, without a `confirmationToken` and without calling the server. With no `onConfirm` and no `globalThis.confirm`, every confirmation fails closed with the same error.

The confirmation endpoint is chosen in this order:

1. The `confirmationEndpoint` option. This is the only source that may point at another origin.
2. The manifest's `confirmationEndpoint`, when it is a non-empty string. A relative value resolves against the manifest URL, or against the MCP endpoint for a manifest passed inline. The result must have the same origin as that URL; otherwise the call fails with an `MCPClientError` and no decision is posted. When neither URL is an `http:` or `https:` URL, as on a `file:` page, only a path that starts with a single `/` is accepted.
3. The default `"/agent/confirmations/{token}"`, relative to the page. When the MCP endpoint is on another origin, the default is refused with an `MCPClientError`, so set the option or advertise the route in the manifest.

`csrfFetch` sends `x-csrf-token` only to the page origin or to an origin listed in `csrf.trustedOrigins`. A confirmation endpoint on another origin therefore needs `csrf: { trustedOrigins: ["https://api.example.com"] }`.

## Oracle APEX Island Bridge

```typescript
import {
  ApexConflictError,
  ApexRegion,
  type ApexRegionBridgeOptions,
  ApexOfflineOutbox,
  type ApexOfflineMutationEntry,
  type ApexOfflineOperation,
  type ApexGlobalNamespace,
  type ApexItemHandle,
  type IslandDescriptor,
} from "@vertebra/client";
```

| Export | Kind | Description |
| --- | --- | --- |
| `ApexRegion` | Class | Bridges an Oracle APEX region to `window.apex` items, dynamic actions, offline row/item mutations (`enqueueRowMutation`, `flush`), and regex `<vertebra-island>` descriptor parsing. |
| `ApexRegionBridgeOptions` | Type | Region ID, app/page/session IDs, and optional `apexGlobal` reference for `ApexRegion`. |
| `ApexOfflineOutbox` | Class | Bounded in-memory queue (`maxCapacity = 512`) with HLC timestamps and serialized `flush(send)` raising `ApexConflictError` on HTTP `409`/`412`. |
| `ApexConflictError` | Class | Conflict error carrying `mutationId` and HTTP `status` (`409` or `412`) thrown by `ApexOfflineOutbox.flush()`. |
| `ApexOfflineMutationEntry` | Type | Queued mutation record stored inside `ApexOfflineOutbox`. |
| `ApexOfflineOperation` | Type | Allowed mutation operation kinds (`"set_item" | "row_upsert" | "row_delete" | "duality_patch"`). |
| `ApexGlobalNamespace` | Type | TypeScript interface describing the browser `window.apex` global API. |
| `ApexItemHandle` | Type | Typed wrapper around `apex.item(name)` get/set/change operations. |
| `IslandDescriptor` | Type | Parsed metadata describing a `<vertebra-island>` element inside an APEX page. |

## Apache Arrow, WebAssembly & Telemetry

| Export | Kind | Description |
| --- | --- | --- |
| `ArrowStreamClient` | Class | Fetches binary Apache Arrow IPC streams (`fetchBytes()`, `streamChunks()`, `fetchStream()`) as raw `Uint8Array` chunks with split-prefix header verification. |
| `ArrowStreamOptions` | Type | `endpoint` URL and custom request `headers` options for `ArrowStreamClient`. |
| `ARROW_STREAM_MIME`, `ARROW_FILE_MIME` | Const | MIME constants (`application/vnd.apache.arrow.stream`, `application/vnd.apache.arrow.file`). |
| `ARROW_FILE_MAGIC` | Const | 6-byte `ARROW1` magic header (`hasIpcHeader` checks all 6 magic bytes plus 2 zero padding bytes or `0xFFFFFFFF`). |
| `ARROW_CONTINUATION_MARKER` | Const | `0xFFFFFFFF` continuation marker for Arrow IPC message framing. |
| `WASMClient` | Class | Fetches, validates, compiles, instantiates, and calls WebAssembly modules in the browser with detached-buffer-safe copies. |
| `WASMClientOptions` | Type | Import object, `maxMemoryPages`, and `memoryAbi` (`"borrowed" | "owned-v1"`) options for `WASMClient`. |
| `WasmMemoryAbi` | Type | Linear-memory ownership contract (`"borrowed"` default or `"owned-v1"` freeing guest allocations via `free(ptr, size)`). |
| `WASM_MAGIC_BYTES` | Const | 4-byte `\0asm` binary magic header verified before compilation. |
| `TraceContext` | Class | W3C Trace Context (`traceparent` and `tracestate`) parser, CSPRNG generator, and case-insensitive header injector preserving `tracestate`. |

## Frontend Framework Adapters

| Subpath | Exports | Description |
| --- | --- | --- |
| `@vertebra/client/vite` | `vitePlugin`, `VitePluginOptions`, `generateManifestTypes`, `ManifestRouteEntry`, `ManifestPayload` | Virtual routes, declaration text generation, abortable deduplicated HMR polling, and manifest types. |
| `@vertebra/client/react` | `ClientProvider`, `ClientContext`, `QueryCacheContext`, `useClient`, `useQueryCache`, `useQuery`, `useMutation`, `useInvalidateQueries`, `QueryCache`, `createQueryCache`, `dehydrate`, `hydrate`, `useSubscription`, `useSse`, `useLiveState`, `useACP` | Per-provider scoped query cache (resets on client identity change), allowlisted SSR transfer, React 19 Suspense query/mutation hooks, and realtime bindings. |
| `@vertebra/client/vue` | `provideClient`, `useClient`, `useQueryCache`, `useQuery`, `useMutation`, `QueryCache`, `createQueryCache`, `dehydrate`, `hydrate`, `useSubscription`, `useSse`, `useLiveState`, `useACP` | Vue 3 DI helpers, scoped query cache, allowlisted SSR transfer, reactive query/mutation composables, and `onScopeDispose` realtime bindings. |
| `@vertebra/client/svelte` | `setClient`, `getClient`, `getQueryCache`, `createQuery`, `createMutation`, `QueryCache`, `createQueryCache`, `dehydrate`, `hydrate`, `createSubscription`, `createSse`, `createLiveState`, `createACP` | Svelte context helpers, scoped query cache, allowlisted SSR transfer, `svelte/store` query/mutation stores, and `onDestroy` realtime bindings. |
| `@vertebra/client/angular` | `VERTEBRA_CLIENT`, `VERTEBRA_QUERY_CACHE`, `provideVertebra`, `provideQueryCache`, `ClientService`, `injectQueryCache`, `injectQuery`, `injectMutation`, `QueryCache`, `createQueryCache`, `dehydrate`, `hydrate`, `injectSubscription`, `injectSse`, `injectLiveState`, `injectACP` | Angular DI tokens, `EnvironmentInjector`-scoped query cache, allowlisted SSR transfer, client service, signal query/mutation helpers, and `DestroyRef` realtime bindings. |
| `@vertebra/client/htmx` | `initHtmx`, `HtmxConfig` | Standalone HTMX 2 config (`baseURL`, `headers`, `csrf`, `trustedOrigins`, `onError`), trusted-origin CSRF injection, and JSON header helper. |
