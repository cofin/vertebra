# `@vertebra/client` Subpaths, Transports, and Wheel Packaging

## Package Subpath Matrix

| Subpath | Source File | Purpose |
| :--- | :--- | :--- |
| `@vertebra/client` | `src/index.ts` | `HttpClient`, `SseClient`, `WebSocketClient`, `SessionStore`, `LiveStateClient`, `HotReloadClient`, `routeUrl`, `wsUrl`, `registerWebMCPTools`, `WebMCPRegistrationHandle`, `ArrowStreamClient`, `WASMClient`, `TraceContext`, `ORDSClient`, `ORDSError`, `encodeOrdsQbe`, `ApexRegion`, `MCPClient`, `A2AClient`, `ClientError`, `NetworkError`, `TimeoutError`, `ServerError`, `ValidationError` |
| `@vertebra/client/csrf` | `src/csrf.ts` | `CSRF_SAFE_METHODS`, cookie reading, and CSRF-protected fetch wrappers |
| `@vertebra/client/react` | `src/react/index.tsx` | `ClientProvider`, `useClient`, `useQuery`, `useMutation`, `useInvalidateQueries`, `createQueryCache`, `dehydrate`, `hydrate`, realtime stream hooks |
| `@vertebra/client/vue` | `src/vue/index.ts` | `provideClient`, `useClient`, `useQuery`, `useMutation`, `useInvalidateQueries`, `createQueryCache`, `dehydrate`, `hydrate`, realtime composables |
| `@vertebra/client/svelte` | `src/svelte/index.ts` | `setClient`, `getClient`, `createQuery`, `createMutation`, `createInvalidateQueries`, `createQueryCache`, `dehydrate`, `hydrate`, realtime stores |
| `@vertebra/client/angular` | `src/angular/index.ts` | `provideVertebra`, `provideQueryCache`, `@Injectable ClientService`, `injectQuery`, `injectMutation`, `injectInvalidateQueries`, `createQueryCache`, `dehydrate`, `hydrate`, realtime bindings |
| `@vertebra/client/htmx` | `src/htmx/index.ts` | `initHtmx(config)` integration |
| `@vertebra/client/vite` | `src/vite/index.ts` | `vitePlugin(options)` and `VitePluginOptions` |
| `@vertebra/client/store` | `src/store/index.ts` | `SessionStore`, `createSessionStore`, and `store` singleton |
| `@vertebra/client/hmr` | `src/hmr/index.ts` | `HotReloadClient`, `initHotReload`, `ServerMessage` |
| `@vertebra/client/sse` | `src/sse.ts` | `SseClient`, `SseClientOptions`, `SseEventHandler`, `SseMessageMeta` |
| `@vertebra/client/websocket` | `src/websocket.ts` | `WebSocketClient`, `WebSocketClientOptions`, `PubSubWireFrame`, `WebSocketConnection` |
| `@vertebra/client/live` | `src/live/index.ts` | `LiveStateClient`, `HybridLogicalClock`, `OfflineDeltaQueue`, `StateOpcode`, `fnv1aStateId`, `fnv1aFieldId` |
| `@vertebra/client/ords` | `src/ords/index.ts` | `ORDSClient`, `ORDSError`, `encodeOrdsQbe`, QBE/pagination/Arrow collection client |
| `@vertebra/client/ords/apex` | `src/ords/apex.ts` | `ApexRegion` `<vertebra-island>` custom elements and `ApexOfflineOutbox` |
| `@vertebra/client/telemetry` | `src/telemetry.ts` | W3C `TraceContext` propagation |
| `@vertebra/client/wasm` | `src/wasm.ts` | `WASMClient` and `WASM_MAGIC_BYTES` |
| `@vertebra/client/arrow` | `src/arrow.ts` | `ArrowStreamClient` and `ARROW_*` constants |
| `@vertebra/client/router` | `src/router.ts` | `routeUrl`, `wsUrl`, `interpolateRoutePath`, `RouteUrlOptions` |
| `@vertebra/client/webmcp` | `src/webmcp.ts` | `registerWebMCPTools`, `WebMCPRegistrationHandle`, `WebMCPManifest`, `WebMCPToolDescriptor` (`document.modelContext ?? navigator.modelContext`) |
| `@vertebra/client/agent` | `src/agent/index.ts` | `MCPClient`, `A2AClient`, `A2AClientError`, `AgentStreamClient`, `WorkflowLiveSubscriber`, A2UI helpers |
| `@vertebra/client/agent/mcp` | `src/agent/mcp.ts` | `MCPClient`, `MCPClientError`, `MCPInputPending`, `MCP_PROTOCOL_VERSION`, `encodeMcpHeaderValue` |
| `@vertebra/client/agent/a2a` | `src/agent/a2a.ts` | `A2AClient`, `A2AClientError`, and A2A client options |
| `@vertebra/client/agent/a2ui` | `src/agent/a2ui.ts` | `A2UISurfaceStore`, A2UI v1.0 constants, binding resolvers, and HTML renderer |
| `@vertebra/client/agent/stream` | `src/agent/stream.ts` | `AgentStreamClient`, SSE frame guards and types, and Gemini Live helpers |
| `@vertebra/client/agent/workflow` | `src/agent/workflow.ts` | `WorkflowLiveSubscriber` and workflow live-state payload types |
| `@vertebra/client/agent/acp` | `src/agent/acp.ts` | `ACPClient` protocol v1 client and reverse-RPC session updates |

## Native Wheel Distribution (`python/vertebra/server/_js/bundle/`)

- `@vertebra/client` is distributed inside the `vertebra-server` Python wheel under `python/vertebra/server/_js/bundle/` and served over HTTP (`/__vertebra/client/*`) by `python/vertebra/framework/frontend/dev.py`.
- `bun scripts/sync-bundle.mjs` (invoked after `tsup` and `tsc --emitDeclarationOnly`) and `ImportMapGenerator.sync_wheel_client` sync all subpath entry points and `.d.ts` declaration files on build, and projects manage JS dependencies via `[tool.vertebra.js]` in `pyproject.toml` (`vtb js install` generating `.vertebra/import_map.json`).
