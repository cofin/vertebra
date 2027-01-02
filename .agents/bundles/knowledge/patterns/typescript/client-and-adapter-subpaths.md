---
type: Pattern
title: "Client SDK Root Exports, Subpaths & Build Entries"
description: "Rules for the @vertebra/client root entry, package.json subpath exports, tsup build entries, optional peers, and codegen parity."
status: stable
tags:
  - patterns
  - typescript
  - client-sdk
  - packaging
generated:
  by: flow/0.26.0
  at: "2026-11-04T04:33:00Z"
verified:
  - by: agent:flow-learn
    at: "2026-12-20T17:19:04Z"
    commit: "797af891a"
  - by: agent:executor
    at: "2026-12-19T17:35:03Z"
    commit: "309c17a5"
  - by: agent:flow-executor
    at: "2026-12-13T15:59:32Z"
    commit: b8b0ffe3
  - by: agent:flow-docs
    at: '2026-12-13T15:48:03Z'
    commit: 6be10342
  - by: agent:flow-learn
    at: "2026-12-10T22:36:00Z"
    commit: 045964f1
  - by: agent:flow-executor
    at: "2026-11-29T03:55:00Z"
    commit: dd43135e
  - by: agent:codex
    at: "2026-11-29T02:53:38Z"
    commit: 4a66a64f
  - by: agent:flow-executor
    at: "2026-11-17T08:02:00Z"
    commit: 5a833832
  - by: agent:flow-setup
    at: "2026-11-07T03:55:00Z"
    commit: 067fa901
  - by: agent:flow-setup
    at: "2026-11-04T04:33:00Z"
    commit: f741701
sources:
  - id: chat-stream
    resource: repo:js/vertebra-client/src/agent/stream.ts
    title: "Chat event parsing and final dispatch"
  - id: built-exports
    resource: repo:js/vertebra-client/tests/client.test.ts
    title: "Built module and declaration parity"
  - id: client-fallback
    resource: repo:python/vertebra/framework/frontend/assets.py
    title: "Fallback client exports for import maps"
  - id: server-wheel
    resource: repo:crates/vertebra-http/pyproject.toml
    title: "Server wheel bundle inclusion"
  - id: client-build
    resource: repo:js/vertebra-client/tsup.config.ts
    title: Bundle output
  - id: client-root
    resource: repo:js/vertebra-client/src/index.ts
    title: Public SDK entry point
  - id: abort-helper
    resource: repo:js/vertebra-client/src/internal/abort.ts
    title: Cancellation helpers
  - id: agent-json
    resource: repo:js/vertebra-client/src/agent/json.ts
    title: Shared JSON types and checks
  - id: lazy-store
    resource: repo:js/vertebra-client/src/store/index.ts
    title: Session persistence
  - id: src-package-json
    resource: repo:js/vertebra-client/package.json
    title: "TypeScript package manifest (js/vertebra-client/package.json)"
  - id: src-tsup-config-ts
    resource: repo:js/vertebra-client/tsup.config.ts
    title: "TypeScript client module (js/vertebra-client/tsup.config.ts)"
  - id: src-tsconfig-json
    resource: repo:js/vertebra-client/tsconfig.json
    title: "TypeScript client module (js/vertebra-client/tsconfig.json)"
  - id: src-biome-json
    resource: repo:js/vertebra-client/biome.json
    title: "TypeScript client module (js/vertebra-client/biome.json)"
  - id: src-src-index-ts
    resource: repo:js/vertebra-client/src/index.ts
    title: "TypeScript client module (js/vertebra-client/src/index.ts)"
  - id: src-src-router-ts
    resource: repo:js/vertebra-client/src/router.ts
    title: "TypeScript client module (js/vertebra-client/src/router.ts)"
  - id: src-src-webmcp-ts
    resource: repo:js/vertebra-client/src/webmcp.ts
    title: "TypeScript client module (js/vertebra-client/src/webmcp.ts)"
  - id: src-src-react-index-tsx
    resource: repo:js/vertebra-client/src/react/index.tsx
    title: "TypeScript client module (js/vertebra-client/src/react/index.tsx)"
  - id: src-src-svelte-index-ts
    resource: repo:js/vertebra-client/src/svelte/index.ts
    title: "TypeScript client module (js/vertebra-client/src/svelte/index.ts)"
  - id: src-src-vue-index-ts
    resource: repo:js/vertebra-client/src/vue/index.ts
    title: "TypeScript client module (js/vertebra-client/src/vue/index.ts)"
  - id: src-src-angular-index-ts
    resource: repo:js/vertebra-client/src/angular/index.ts
    title: "TypeScript client module (js/vertebra-client/src/angular/index.ts)"
  - id: src-makefile
    resource: repo:Makefile
    title: "Canonical polyglot build, test, lint, docs, and benchmark targets"
  - id: src-sync-bundle-mjs
    resource: repo:js/vertebra-client/scripts/sync-bundle.mjs
    title: "Bundle sync script run by bun run build"
  - id: src-internal-reconnect-ts
    resource: repo:js/vertebra-client/src/internal/reconnect.ts
    title: "Reconnect attempt scheduler shared by the WebSocket, SSE, and HMR clients"
  - id: src-internal-sse-events-ts
    resource: repo:js/vertebra-client/src/internal/sse_events.ts
    title: "Event-stream reader shared by chat, MCP, and A2A streams"
  - id: src-acp-ts
    resource: repo:js/vertebra-client/src/agent/acp.ts::ACPClient
    title: "ACP protocol version 1 client, constants, and wire types"
  - id: src-csrf-ts
    resource: repo:js/vertebra-client/src/csrf.ts
    title: "CSRF token reader and csrfFetch wrapper"
  - id: src-agent-a2ui-ts
    resource: repo:js/vertebra-client/src/agent/a2ui.ts::A2UISurfaceStore
    title: "A2UI v1.0 surface store, projection, and escaped HTML rendering"
  - id: src-live-index-ts
    resource: repo:js/vertebra-client/src/live/index.ts
    title: "LiveState client, offline queue, and sync ordering"
  - id: src-internal-query-cache-ts
    resource: repo:js/vertebra-client/src/internal/query_cache.ts::QueryCache
    title: "Shared scoped QueryCache with private key isolation and prefix/glob/predicate invalidation"
  - id: src-internal-query-transfer-ts
    resource: repo:js/vertebra-client/src/internal/query_transfer.ts::dehydrate
    title: "Allowlisted public GET query transfer dehydrate and hydrate helpers"
  - id: src-internal-realtime-binding-ts
    resource: repo:js/vertebra-client/src/internal/realtime_binding.ts::bindRealtime
    title: "Browser-guarded realtime binding lifecycle helpers shared across framework adapters"
---

# Client SDK Root Exports, Subpaths & Build Entries

<!-- truth: start -->
- `@vertebra/client` publishes the root and 26 subpaths as ESM with no runtime dependencies. The `vertebra-server` wheel includes the bundle under `vertebra/server/_js/bundle/` [^src-package-json] [^server-wheel].
- `src/index.ts` re-exports `HttpClient`, `SseClient`, `WebSocketClient`, `SessionStore`/`createSessionStore`, `LiveStateClient`, `HotReloadClient`, `RouteDefinition`/`RouteRegistry`/`createRoutes`/`routeUrl`/`wsUrl`, `registerWebMCPTools`, `ArrowStreamClient`, `WASMClient`, `TraceContext`, `ORDSClient`/`ORDSError`/`encodeOrdsQbe`, `ApexRegion`/`ApexConflictError`, `MCPClient`/`A2AClient`/`A2AClientError`, and `ACPClient`.
- Subpath exports (`./csrf`, `./react`, `./vue`, `./svelte`, `./angular`, `./htmx`, `./vite`, `./store`, `./hmr`, `./sse`, `./websocket`, `./live`, `./ords`, `./ords/apex`, `./telemetry`, `./wasm`, `./arrow`, `./router`, `./webmcp`, `./agent`, `./agent/mcp`, `./agent/a2a`, `./agent/a2ui`, `./agent/stream`, `./agent/workflow`, and `./agent/acp`) stay in lockstep across `package.json` `exports` and `tsup.config.ts` `entry`.
- Peer framework imports (`react`, `vue`, `svelte`, `@angular/core`, `vite`) are declared in `peerDependencies` with `peerDependenciesMeta` `optional: true`, live strictly in their subpath modules, and are marked `external` in `tsup.config.ts`. All four UI framework adapters (`./react`, `./vue`, `./svelte`, `./angular`) share scoped `QueryCache` (`createQueryCache()`, no global singleton), allowlisted `dehydrate`/`hydrate`, and browser-guarded realtime lifecycle bindings [^src-internal-query-cache-ts] [^src-internal-query-transfer-ts] [^src-internal-realtime-binding-ts].
- Type safety enforces `strict`, `noUncheckedIndexedAccess`, `noUnusedLocals`, `noUnusedParameters`, `noImplicitOverride`, `noFallthroughCasesInSwitch`, and `noImplicitReturns` in `tsconfig.json` / `tsconfig.test.json` and Biome `noExplicitAny`, `noExcessiveCognitiveComplexity <= 25`, `noEmptyBlockStatements`, and `noConsole` (allowing `warn`/`error`), while route types and `fnv1aStateId` / `fnv1aFieldId` stay synchronized with `python/vertebra/build/codegen/` and `LiveState`.
- `tsup` sets `minify: true` and `sourcemap: false`. The wheel contains ESM and declarations without source maps. `src/index.ts` retains all 23 root export groups [^client-build][^client-root].
<!-- truth: end -->

[`@vertebra/client`](../../../../../js/vertebra-client/package.json)[^src-package-json] is an ESM-only package (`"type": "module"`, `"sideEffects": false`) with no runtime `dependencies`. Optional peers (`peerDependenciesMeta.*.optional = true`) are `react ^19.0.0`, `vue ^3.5.0`, `svelte ^5.0.0`, `@angular/core ^22.0.0`, and `vite ^8.0.0`; HTMX is not a dependency.

## Root entry (`src/index.ts`)

The root entry re-exports the core client and every feature module. Framework adapters are subpath-only.

```typescript
export { A2AClient, A2AClientError, type A2AClientOptions, AgentStreamClient, type AgentStreamClientOptions, encodeMcpHeaderValue, MCP_PROTOCOL_VERSION, MCPClient, type MCPClientOptions, type SseEventMeta, type WorkflowLiveStatePayload, WorkflowLiveSubscriber } from "./agent/index";
export { ApexConflictError, type ApexGlobalNamespace, type ApexItemHandle, type ApexOfflineMutationEntry, type ApexOfflineOperation, ApexOfflineOutbox, ApexRegion, type ApexRegionBridgeOptions, type IslandDescriptor } from "./ords/apex";
export { encodeOrdsQbe, type ORDSArrowResponse, ORDSClient, type ORDSClientOptions, type ORDSCollectionResponse, ORDSError, type ORDSLink, type ORDSQueryOptions, type ORDSRequestOptions } from "./ords/index";
export { ARROW_CONTINUATION_MARKER, ARROW_FILE_MAGIC, ARROW_FILE_MIME, ARROW_STREAM_MIME, ArrowStreamClient, type ArrowStreamOptions } from "./arrow";
export { HttpClient } from "./client/client";
export * from "./client/errors";
export { computeBackoffDelay } from "./client/retry";
export type { ClientCallOptions, ClientConfig, RetryConfig, RouteResponse } from "./client/types";
export { HotReloadClient, initHotReload, type ServerMessage } from "./hmr/index";
export { fnv1aFieldId, fnv1aStateId, HybridLogicalClock, LiveStateClient, type LiveStateListener, OfflineDeltaQueue, type StateDeltaMessage, StateOpcode, type StateOpcodeValue } from "./live/index";
export { createRoutes, interpolateRoutePath, type RouteDefinition, type RouteQueryValue, type RouteRegistry, type RouteUrlOptions, routeUrl, wsUrl } from "./router";
export { SseClient, type SseClientOptions, type SseEventHandler, type SseMessageMeta } from "./sse";
export { createSessionStore, SessionStore, store } from "./store/index";
export { TraceContext } from "./telemetry";
export { WASM_MAGIC_BYTES, WASMClient, type WASMClientOptions, type WasmMemoryAbi } from "./wasm";
export { type BrowserModelContext, type BrowserModelContextTool, type RegisterWebMCPOptions, registerWebMCPTools, type WebMCPManifest, type WebMCPRegistrationHandle, type WebMCPToolDescriptor } from "./webmcp";
export { type PubSubWireFrame, WebSocketClient, type WebSocketClientOptions, type WebSocketSubscribeOptions } from "./websocket";
```

`SseClient`, `WebSocketClient`, `HotReloadClient`, `initHotReload`, `routeUrl`, `wsUrl`, and `registerWebMCPTools` are exported from the root entry. The root entry also re-exports `ACPClient`, `ACPClientError`, and the ACP constants and types from `./agent/acp` [^src-acp-ts], the A2UI helpers (`A2UISurfaceStore`, `projectA2UISurface`, `renderA2UISurfaceToHtml`, `A2UI_*` constants) from `./agent` [^src-agent-a2ui-ts], and `csrfFetch`, `createCsrfFetch`, `getCsrfToken`, and `isTrustedOrigin` from `./csrf` [^src-csrf-ts].

## Subpath exports vs tsup entries

`package.json` declares export keys for the root module and every subpath; [`tsup.config.ts`](../../../../../js/vertebra-client/tsup.config.ts)[^src-tsup-config-ts] builds every exported entry.

| Export | Source | Contents | tsup entry |
| --- | --- | --- | --- |
| `.` | `src/index.ts` | Everything above | yes |
| `./csrf` | `src/csrf.ts` | `csrfFetch`, `createCsrfFetch`, `getCsrfToken`, `isTrustedOrigin`, `isSafeMethod`, `DEFAULT_CSRF_COOKIE_NAME` (`vtb_csrf`), `DEFAULT_CSRF_HEADER_NAME` (`x-csrf-token`) | yes |
| `./react` | `src/react/index.tsx` | `ClientProvider`, `ClientContext`, `QueryCacheContext`, `useClient`, `useQueryCache`, `useQuery` (`{ data, refresh }`, `staleTime: 0` epoch-stable via scoped `QueryCache` + `useSyncExternalStore`), `useMutation`, `useInvalidateQueries`, `QueryCache`, `createQueryCache`, `hydrate`, `dehydrate`, `useSubscription`, `useSse`, `useLiveState`, `useACP` | yes (`src/react/index.tsx`) |
| `./vue` | `src/vue/index.ts` | `provideClient`, `useClient`, `useQueryCache`, `useQuery`, `useMutation`, `QueryCache`, `createQueryCache`, `hydrate`, `dehydrate`, `useSubscription`, `useSse`, `useLiveState`, `useACP` | yes |
| `./svelte` | `src/svelte/index.ts` | `setClient`, `getClient`, `getQueryCache`, `createQuery`/`createMutation` backed by `svelte/store` (`writable`, `derived`) without Svelte 5 runes, `QueryCache`, `createQueryCache`, `hydrate`, `dehydrate`, `createSubscription`, `createSse`, `createLiveState`, `createACP` | yes |
| `./angular` | `src/angular/index.ts` | `VERTEBRA_CLIENT`, `VERTEBRA_QUERY_CACHE`, `provideVertebra`, `provideQueryCache`, `@Injectable ClientService`, `injectQueryCache`, signal-based `injectQuery`/`injectMutation`, `QueryCache`, `createQueryCache`, `hydrate`, `dehydrate`, `injectSubscription`, `injectSse`, `injectLiveState`, `injectACP` | yes |
| `./htmx` | `src/htmx/index.ts` | `initHtmx(config)`, `HtmxConfig` (standalone config with `baseURL`, `headers`, `csrf`, `trustedOrigins`, `onError`, `detail`/header guards, and `hasFormEncoding` check) | yes |
| `./vite` | `src/vite/index.ts` | `vitePlugin(options)` (also default export), `generateManifestTypes`, `VitePluginOptions`, `ManifestRouteEntry`, `ManifestPayload` | yes |
| `./store` | `src/store/index.ts` | `SessionStore`, `store`, `createSessionStore` | yes |
| `./hmr` | `src/hmr/index.ts` | `HotReloadClient`, `initHotReload`, `ServerMessage` | yes |
| `./live` | `src/live/index.ts` | `LiveStateClient`, `HybridLogicalClock`, `OfflineDeltaQueue`, `StateOpcode`, `fnv1aStateId`, `fnv1aFieldId` | yes |
| `./ords` | `src/ords/index.ts` | `ORDSClient`, `ORDSError`, `encodeOrdsQbe`, `ORDSCollectionResponse`, `ORDSArrowResponse` | yes |
| `./ords/apex` | `src/ords/apex.ts` | `ApexRegion`, `ApexOfflineOutbox`, `ApexConflictError` | yes |
| `./telemetry` | `src/telemetry.ts` | `TraceContext` (`traceparent` and `tracestate`) | yes |
| `./wasm` | `src/wasm.ts` | `WASMClient`, `WASM_MAGIC_BYTES`, `WasmMemoryAbi` | yes |
| `./arrow` | `src/arrow.ts` | `ArrowStreamClient`, `ARROW_FILE_MAGIC` (6-byte `ARROW1`), `ARROW_CONTINUATION_MARKER`, `ARROW_STREAM_MIME`, `ARROW_FILE_MIME` | yes |
| `./router` | `src/router.ts` | `RouteDefinition`, `RouteRegistry`, `RouteQueryValue`, `createRoutes`, `routeUrl`, `wsUrl`, `interpolateRoutePath`, `RouteUrlOptions` | yes |
| `./webmcp` | `src/webmcp.ts` | `registerWebMCPTools`, `WebMCPConfirmationHandler`, `WebMCPConfirmationDeclinedError`, `WebMCPRegistrationHandle`, `WebMCPManifest`, `WebMCPToolDescriptor`, `RegisterWebMCPOptions` | yes |
| `./agent` | `src/agent/index.ts` | `MCPClient`, `A2AClient`, `A2AClientError`, `AgentStreamClient`, `WorkflowLiveSubscriber`, `parseMcpJsonRpcResponse`, and A2UI v1.0 surface helpers (`A2UISurfaceStore`, `projectA2UISurface`, `renderA2UISurfaceToHtml`) | yes |
| `./agent/mcp` | `src/agent/mcp.ts` | `MCPClient`, `MCPClientOptions`, `MCPCallOptions`, `MCP_PROTOCOL_VERSION`, `encodeMcpHeaderValue`, `parseMcpJsonRpcResponse` (imported directly by `src/webmcp.ts` for tree-shaken `dist/webmcp.js`) | yes |
| `./agent/a2a` | `src/agent/a2a.ts` | `A2AClient`, `A2AClientError`, `A2AClientOptions`, A2A `1.0` task and streaming helpers | yes |
| `./agent/a2ui` | `src/agent/a2ui.ts` | `A2UISurfaceStore`, `projectA2UISurface`, `renderA2UISurfaceToHtml`, `A2UI_*` constants and pointer helpers | yes |
| `./agent/stream` | `src/agent/stream.ts` | `AgentStreamClient`, `AgentStreamClientOptions`, `SseEventMeta` | yes |
| `./agent/workflow` | `src/agent/workflow.ts` | `WorkflowLiveSubscriber`, `WorkflowLiveStatePayload` | yes |
| `./agent/acp` | `src/agent/acp.ts` | `ACPClient`, `ACPClientError`, `ACP_PROTOCOL_VERSION` (`1`), ACP error codes, and wire types | yes |

`bun run build` runs `tsup` and then [`scripts/sync-bundle.mjs`](../../../../../js/vertebra-client/scripts/sync-bundle.mjs)[^src-sync-bundle-mjs], which replaces `python/vertebra/server/_js/bundle/` (ignored by Git) with the full `dist/` directory for `DevMiddleware` and `ImportMapGenerator.sync_wheel_client`. tsup places shared declarations in hashed chunk files such as `index-<hash>.d.ts`, and `index.d.ts` re-exports from them. `load_client_subpaths` derives `_CLIENT_SUBPATHS` dynamically from `js/vertebra-client/package.json` `exports` so subpath additions never drift. When `python/vertebra/server/_js/bundle/` is absent in source checkouts (such as `make py-test` running before `make ts-build`), `DevMiddleware` and `ImportMapGenerator.sync_wheel_client` fall back to `js/vertebra-client/dist/` or `js/vertebra-client/src/`.

`src/agent/acp.ts` and `src/agent/a2ui.ts` expose implementations from `src/acp/` and `src/agent/a2ui/`. Protocol clients share `src/internal/abort.ts` and `src/agent/json.ts`. The root barrel exports `computeBackoffDelay` directly from `client/retry` [^client-root][^abort-helper][^agent-json].

Angular applies `Injectable(...)(ClientService)` and scopes its default `QueryCache` per `EnvironmentInjector`. Vue uses `shallowRef`, React resets owned caches on client identity changes and preserves hook identities, and Svelte uses `derived` with an identity check in `selectField`, queuing loading, data, and error changes together so combined subscribers observe one completion. `SessionStore` reads `localStorage` lazily on access to `user:` keys without caching misses, and `createSessionStore()` constructs request-isolated SSR instances [^lazy-store].

## Rules

- Add the source module, its `package.json` export with `types` and `import`, the matching tsup entry, and the Python `FALLBACK_CLIENT_SUBPATHS` entry. The built-client test checks all five granular agent exports, both files for each entry, and byte parity with the wheel bundle when present [^src-package-json] [^client-build] [^client-fallback] [^built-exports].
- **Keep adapters out of the root**: framework adapters import their optional peer (`react`, `vue`, `svelte`, `@angular/core`, `vite`), all of which tsup marks `external`, and `"sideEffects": false` ensures tree-shaking.
- **TypeScript settings** ([`tsconfig.json`](../../../../../js/vertebra-client/tsconfig.json)[^src-tsconfig-json]): `strict`, `noUncheckedIndexedAccess`, `noUnusedLocals`, `noUnusedParameters`, `noImplicitOverride`, `noFallthroughCasesInSwitch`, `noImplicitReturns`, `target: "ES2022"`, `module: "ESNext"`, `moduleResolution: "Bundler"`, `jsx: "react-jsx"`, `lib: ES2022 + DOM`, declarations, declaration maps, and source maps; `tsconfig.test.json` extends `tsconfig.json` across `src/**/*` and `tests/**/*`.
- **Lint & tests**: Biome ([`biome.json`](../../../../../js/vertebra-client/biome.json)[^src-biome-json]) enforces `suspicious.noExplicitAny: "error"`, `complexity.noExcessiveCognitiveComplexity` (`<= 25`), `suspicious.noEmptyBlockStatements: "error"`, and `suspicious.noConsole` (allowing `warn`/`error`, disabled under `src/hmr/**` and `src/vite/**`) via `make ts-lint` (`bun run lint:fix`) and `make lint-ts` / `make lint-all` (`bun run lint` + `bun run typecheck` running `tsc --noEmit` and `tsc -p tsconfig.test.json`). Tests run with `make ts-test` (Vitest over `tests/*.test.ts` and `tests/agent/*.test.ts`).
- **Codegen parity**: client route contracts (`RouteDefinition`, `RouteRegistry`, `routeUrl`, `wsUrl`, `RouteResponse`, `HttpClient.call` path interpolation) must stay aligned with `BuildOrchestrator._render_routes_ts` (`routes.ts` runtime `{ method, path }` and `{ method: "WS", path }`), [`_typescript.py`](../../../../../python/vertebra/build/codegen/typescript.py), [`_manifest.py`](../../../../../python/vertebra/build/codegen/_manifest.py), and [`zod.py`](../../../../../python/vertebra/build/codegen/zod.py).
- **Cross-language ids**: `fnv1aStateId` (FNV-1a 64, `bigint`) and `fnv1aFieldId` (FNV-1a 32) must match Python `LiveState.compute_state_id` / `compute_field_id` and Rust `state_id` / `field_id` (see [Live State](../../domains/framework/live-state.md)).

Provenance sources: [^src-biome-json], [^src-src-index-ts], [^src-src-router-ts], [^src-src-webmcp-ts], [^src-src-react-index-tsx], [^src-src-svelte-index-ts], [^src-src-vue-index-ts], [^src-src-angular-index-ts], [^src-makefile].

## Fetch and socket credentials

`HttpClient` validates the API origin before sending Authorization, defaults `redirect: "manual"`, and supports optional `csrf` injection on non-`requireBearer` calls. Rejected bearer credentials key refresh coalescing. Retries run only on replayable bodies for `GET`/`HEAD`, non-blank `Idempotency-Key`, or explicit `retry: true`, while `retry: false` disables both retries and 401 replay. `LiveStateClient.connectTransport` obtains a new single-use ticket per browser connection attempt. An injected native connector can send an actual bearer header. [Example](../../../../../docs/usage/queues-and-realtime.md#authenticated-livestate-for-a-native-webview)

## Reconnect, sync ordering, and event streams

- **Reconnect rule**: `WebSocketClient`, `SseClient`, and `HotReloadClient` share [`ReconnectScheduler`](../../../../../js/vertebra-client/src/internal/reconnect.ts)[^src-internal-reconnect-ts]. `schedule` waits `computeBackoffDelay`, which caps the exponential delay at `maxDelayMs` and then applies equal jitter, so the delay lies in `[capped / 2, capped]`. Transports call `opened()` and `closed()`. Attempts return to zero only after a connection stays open for `stableConnectionMs` (default 5000 ms; `0` resets on open). A server that accepts and then closes each connection inside that period exhausts `maxReconnectAttempts`, and the client stops.
- **Liveness**: `WebSocketClient` sends a JSON `ping` every `heartbeatIntervalMs` (20 s) and ends the attempt with code 4000 after `heartbeatTimeoutMs` (45 s) without an inbound frame. The timeout reconnects any client that was not manually closed. Binary mode runs the heartbeat only when `binaryHeartbeat` is set and sends that probe after an interval with no inbound frame. `LiveStateClient.connectTransport` sets `binaryHeartbeat` to a `SyncRequest`.
- **Topic pruning**: `lastEventIds` holds entries for subscribed topics only. The last unsubscribe for a topic deletes its entry.
- **Sync ordering**: on connect [`LiveStateClient`](../../../../../js/vertebra-client/src/live/index.ts)[^src-live-index-ts] flushes `OfflineDeltaQueue` and then sends `SyncRequest`, recording a single pending `syncMark` packed HLC. A matching `SyncResponse` clears `syncMark`, keeps the local value of every field stamped after it, and sends one more `SyncRequest` when any local field was preserved. Unsolicited replacement snapshots without a pending `syncMark` are rejected via `onError`, and disconnect clears `syncMark`.
- **Offline queue**: `OfflineDeltaQueue` holds one delta per field and at most `maxOfflineDeltas` entries (default 256, matching Python `LiveState._max_pending_deltas`). The newest timestamp wins per field, and a new field at capacity evicts the oldest entry.
- `readSseEvents` scans each decoded chunk for CR, LF, and CRLF. It carries incomplete lines and holds a trailing CR until the next chunk so a split CRLF counts once. Field parsing is synchronous. Dispatch awaits the handler and checks for cancellation before continuing [^src-internal-sse-events-ts].
- Chat enables `flushAtEnd` and rejects invalid JSON, including an empty data payload. JSON-RPC discards an unterminated final event and rejects streams without a complete event [^chat-stream] [^agent-json].
- **Per-request work**: `MCPClient` filters reserved headers once and walks each tool schema once. `registerWebMCPTools` keeps one `MCPClient` per resolved endpoint, and `fetchImpl` receives the `Request`'s own signal, which follows the caller's signal. `HttpClient` parses its base URL once.

[^src-package-json]: `js/vertebra-client/package.json` — TypeScript package manifest (js/vertebra-client/package.json).
[^src-tsup-config-ts]: `js/vertebra-client/tsup.config.ts` — TypeScript client module (js/vertebra-client/tsup.config.ts).
[^src-tsconfig-json]: `js/vertebra-client/tsconfig.json` — TypeScript client module (js/vertebra-client/tsconfig.json).
[^src-biome-json]: `js/vertebra-client/biome.json` — TypeScript client module (js/vertebra-client/biome.json).
[^src-src-index-ts]: `js/vertebra-client/src/index.ts` — TypeScript client module (js/vertebra-client/src/index.ts).
[^src-src-router-ts]: `js/vertebra-client/src/router.ts` — TypeScript client module (js/vertebra-client/src/router.ts).
[^src-src-webmcp-ts]: `js/vertebra-client/src/webmcp.ts` — TypeScript client module (js/vertebra-client/src/webmcp.ts).
[^src-src-react-index-tsx]: `js/vertebra-client/src/react/index.tsx` — TypeScript client module (js/vertebra-client/src/react/index.tsx).
[^src-src-svelte-index-ts]: `js/vertebra-client/src/svelte/index.ts` — TypeScript client module (js/vertebra-client/src/svelte/index.ts).
[^src-src-vue-index-ts]: `js/vertebra-client/src/vue/index.ts` — TypeScript client module (js/vertebra-client/src/vue/index.ts).
[^src-src-angular-index-ts]: `js/vertebra-client/src/angular/index.ts` — TypeScript client module (js/vertebra-client/src/angular/index.ts).
[^src-makefile]: `Makefile` — Canonical polyglot build, test, lint, docs, and benchmark targets.
[^src-sync-bundle-mjs]: `js/vertebra-client/scripts/sync-bundle.mjs` — Bundle sync script run by `bun run build`.
[^src-internal-reconnect-ts]: `js/vertebra-client/src/internal/reconnect.ts` — Reconnect attempt scheduler shared by the WebSocket, SSE, and HMR clients.
[^src-internal-sse-events-ts]: `js/vertebra-client/src/internal/sse_events.ts` — Event-stream reader shared by chat, MCP, and A2A streams.
[^src-acp-ts]: `js/vertebra-client/src/agent/acp.ts::ACPClient` — ACP protocol version 1 client, constants, and wire types.
[^src-csrf-ts]: `js/vertebra-client/src/csrf.ts` — CSRF token reader and `csrfFetch` wrapper.
[^src-agent-a2ui-ts]: `js/vertebra-client/src/agent/a2ui.ts::A2UISurfaceStore` — A2UI v1.0 surface store, projection, and escaped HTML rendering.
[^src-live-index-ts]: `js/vertebra-client/src/live/index.ts` — LiveState client, offline queue, and sync ordering.
[^client-build]: `js/vertebra-client/tsup.config.ts` — Bundle output.
[^client-root]: `js/vertebra-client/src/index.ts` — Public SDK entry point.
[^abort-helper]: `js/vertebra-client/src/internal/abort.ts` — Cancellation helpers.
[^agent-json]: `js/vertebra-client/src/agent/json.ts` — Shared JSON types and checks.
[^lazy-store]: `js/vertebra-client/src/store/index.ts` — Session persistence and `createSessionStore()`.
[^src-internal-query-cache-ts]: `js/vertebra-client/src/internal/query_cache.ts::QueryCache` — Shared scoped `QueryCache` with private key isolation and prefix/glob/predicate invalidation.
[^src-internal-query-transfer-ts]: `js/vertebra-client/src/internal/query_transfer.ts::dehydrate` — Allowlisted public `GET` query transfer `dehydrate` and `hydrate` helpers.
[^src-internal-realtime-binding-ts]: `js/vertebra-client/src/internal/realtime_binding.ts::bindRealtime` — Browser-guarded realtime binding lifecycle helpers shared across framework adapters.
[^server-wheel]: `crates/vertebra-http/pyproject.toml` — Server wheel bundle inclusion.
[^client-fallback]: `python/vertebra/framework/frontend/assets.py` — Fallback client exports for import maps.
[^built-exports]: `js/vertebra-client/tests/client.test.ts` — Built module and declaration parity.
[^chat-stream]: `js/vertebra-client/src/agent/stream.ts` — Chat event parsing and final dispatch.
