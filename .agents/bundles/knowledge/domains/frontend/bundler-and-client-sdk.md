---
type: Guide
title: "Frontend Bundler, Codegen & Client SDK Domain"
description: "Domain vocabulary for the _bundler extension, the vertebra.build BuildOrchestrator and codegen types, the dev HMR channels, and the @vertebra/client SDK subpaths."
status: stable
tags:
  - domains
  - frontend
  - bundler
  - codegen
  - typescript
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
  - by: agent:bb-executor
    at: "2026-12-17T23:15:00Z"
    commit: cd553e2a4
  - by: agent:flow-docs
    at: '2026-12-13T15:48:03Z'
    commit: 6be10342
  - by: agent:flow-executor
    at: "2026-11-29T22:00:00Z"
    commit: d45b88de
  - by: agent:flow-executor
    at: "2026-11-29T03:36:55Z"
    commit: dd43135e
  - by: agent:codex
    at: '2026-11-29T02:53:38.051053+00:00'
    commit: 4a66a64f
  - by: agent:flow-executor
    at: "2026-11-17T08:02:00Z"
    commit: 5a833832
  - by: agent:flow-setup
    at: "2026-11-07T03:55:00Z"
    commit: 067fa901
sources:
  - id: sdk-exports
    resource: repo:src/ts/vertebra-client/package.json
    title: "Agent entry points and declaration paths"
  - id: dev-hmr
    resource: repo:src/rs/vertebra-http/src/hmr.rs::HMR_BOOT_PATH
    title: Development assets and socket keepalive
  - id: stage-bundle
    resource: repo:src/ts/vertebra-client/scripts/sync-bundle.mjs
    title: Wheel asset staging
  - id: boot-middleware
    resource: repo:src/py/vertebra/framework/frontend/dev.py::DevMiddleware
    title: Development HTML injection
  - id: lazy-subscribe
    resource: repo:src/ts/vertebra-client/src/client/client.ts::subscribe
    title: WebSocket subscription lifecycle
  - id: pointer-write
    resource: repo:src/ts/vertebra-client/src/agent/a2ui/pointer.ts
    title: JSON Pointer updates
  - id: acp-dispatch
    resource: repo:src/ts/vertebra-client/src/acp/reverse_rpc.ts::dispatchSessionUpdate
    title: Bounded ACP session/update notification dispatch
  - id: cache-version
    resource: repo:src/ts/vertebra-client/src/internal/query_cache.ts::versionOf
    title: Per-key versions
  - id: src-vertebra-bundler-src-lib-rs
    resource: repo:src/rs/vertebra-bundler/src/lib.rs
    title: "Rust implementation module (src/rs/vertebra-bundler/src/lib.rs)"
  - id: src-bundler-rs
    resource: repo:src/rs/vertebra-bundler/src/bundler.rs::Bundler
    title: "Multi-file Oxc Bundler.build implementation"
  - id: src-bundler-resolver-rs
    resource: repo:src/rs/vertebra-bundler/src/resolver/mod.rs::ModuleResolver
    title: "ModuleResolver graph resolution for relative, alias, tsconfig, and node_modules imports"
  - id: src-bundler-linker-rs
    resource: repo:src/rs/vertebra-bundler/src/linker/mod.rs::link_module_graph
    title: "ESM/CJS/JSON module-graph linker and combined source map generator"
  - id: src-bundler-pyi
    resource: repo:src/py/vertebra/build/_native.pyi
    title: "Python implementation module (src/py/vertebra/build/_native.pyi)"
  - id: src-build-init-py
    resource: repo:src/py/vertebra/build/__init__.py
    title: "Python implementation module (src/py/vertebra/build/__init__.py)"
  - id: src-build-config-py
    resource: repo:src/py/vertebra/build/config.py
    title: "Python implementation module (src/py/vertebra/build/config.py)"
  - id: src-build-spa-py
    resource: repo:src/py/vertebra/build/spa.py
    title: "Python implementation module (src/py/vertebra/build/spa.py)"
  - id: src-build-assets-py
    resource: repo:src/py/vertebra/framework/frontend/assets.py::AssetManifest
    title: "Asset manifest parser, worker targets, and worker_paths lookup (src/py/vertebra/framework/frontend/assets.py)"
  - id: src-build-orchestrator-py
    resource: repo:src/py/vertebra/build/_orchestrator.py
    title: "Python implementation module (src/py/vertebra/build/_orchestrator.py)"
  - id: src-build-import-map-py
    resource: repo:src/py/vertebra/build/import_map.py
    title: "Python implementation module (src/py/vertebra/build/import_map.py)"
  - id: src-framework-dev-py
    resource: repo:src/py/vertebra/framework/frontend/dev.py
    title: "Python implementation module (src/py/vertebra/framework/frontend/dev.py)"
  - id: src-build-codegen-extractor-py
    resource: repo:src/py/vertebra/build/codegen/_extractor.py
    title: "Python implementation module (src/py/vertebra/build/codegen/_extractor.py)"
  - id: src-build-codegen-plugin-py
    resource: repo:src/py/vertebra/build/codegen/plugin.py
    title: "Python implementation module (src/py/vertebra/build/codegen/plugin.py)"
  - id: src-vertebra-http-src-hmr-rs
    resource: repo:src/rs/vertebra-http/src/hmr.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/hmr.rs)"
  - id: src-src-index-ts
    resource: repo:src/ts/vertebra-client/src/index.ts
    title: "TypeScript client module (src/ts/vertebra-client/src/index.ts)"
  - id: src-src-client-client-ts
    resource: repo:src/ts/vertebra-client/src/client/client.ts
    title: "TypeScript client module (src/ts/vertebra-client/src/client/client.ts)"
  - id: src-src-client-retry-ts
    resource: repo:src/ts/vertebra-client/src/client/retry.ts
    title: "TypeScript client module (src/ts/vertebra-client/src/client/retry.ts)"
  - id: src-src-react-cache-ts
    resource: repo:src/ts/vertebra-client/src/internal/query_cache.ts
    title: "TypeScript client module (src/ts/vertebra-client/src/internal/query_cache.ts)"
  - id: src-src-react-index-tsx
    resource: repo:src/ts/vertebra-client/src/react/index.tsx
    title: "TypeScript React adapter module (src/ts/vertebra-client/src/react/index.tsx)"
  - id: src-src-svelte-index-ts
    resource: repo:src/ts/vertebra-client/src/svelte/index.ts
    title: "TypeScript Svelte store adapter module (src/ts/vertebra-client/src/svelte/index.ts)"
  - id: src-src-htmx-index-ts
    resource: repo:src/ts/vertebra-client/src/htmx/index.ts
    title: "TypeScript HTMX adapter module (src/ts/vertebra-client/src/htmx/index.ts)"
  - id: src-src-vite-index-ts
    resource: repo:src/ts/vertebra-client/src/vite/index.ts
    title: "TypeScript Vite plugin module (src/ts/vertebra-client/src/vite/index.ts)"
  - id: src-src-hmr-index-ts
    resource: repo:src/ts/vertebra-client/src/hmr/index.ts
    title: "TypeScript client module (src/ts/vertebra-client/src/hmr/index.ts)"
  - id: src-src-router-ts
    resource: repo:src/ts/vertebra-client/src/router.ts
    title: "TypeScript client router module (src/ts/vertebra-client/src/router.ts)"
  - id: src-src-webmcp-ts
    resource: repo:src/ts/vertebra-client/src/webmcp.ts
    title: "TypeScript WebMCP client module (src/ts/vertebra-client/src/webmcp.ts)"
  - id: src-src-agent-index-ts
    resource: repo:src/ts/vertebra-client/src/agent/index.ts
    title: "TypeScript agent SDK module (src/ts/vertebra-client/src/agent/index.ts)"
  - id: src-src-vue-index-ts
    resource: repo:src/ts/vertebra-client/src/vue/index.ts
    title: "TypeScript Vue 3 adapter module (src/ts/vertebra-client/src/vue/index.ts)"
  - id: src-src-angular-index-ts
    resource: repo:src/ts/vertebra-client/src/angular/index.ts
    title: "TypeScript Angular adapter module (src/ts/vertebra-client/src/angular/index.ts)"
  - id: src-src-acp-ts
    resource: repo:src/ts/vertebra-client/src/agent/acp.ts
    title: "TypeScript ACP client module (src/ts/vertebra-client/src/agent/acp.ts)"
  - id: query-transfer-ts
    resource: repo:src/ts/vertebra-client/src/internal/query_transfer.ts::dehydrate
    title: "Allowlisted public GET query transfer dehydrate and hydrate helpers"
  - id: realtime-binding-ts
    resource: repo:src/ts/vertebra-client/src/internal/realtime_binding.ts::bindRealtime
    title: "Shared browser-guarded realtime subscription lifecycle helpers"
---

# Frontend Bundler, Codegen & Client SDK Domain

<!-- truth: start -->
- `vertebra.build._native` (`Bundler`, `SourceWatcher`, `SSRPool`), `vertebra.build`, and `@vertebra/client` (`24` exports: `.` plus `23` subpaths including `./csrf`, `./router`, `./webmcp`, `./agent`, `./agent/{mcp,a2a,a2ui,stream,workflow}`, and `./acp`) form Vertebra's integrated frontend bundler, HMR, SSR, and typed client SDK surface. `Bundler.build` resolves multi-file relative, `tsconfig.json` `paths`/`baseUrl`, explicit `aliases`, and `node_modules` ESM/CJS/JSON graphs via `ModuleResolver` and `link_module_graph`, emits combined `.js.map` source maps, and writes `AssetManifest`-compatible `manifest.json` files (one standalone bundle per configured entry) [^src-bundler-rs] [^src-bundler-resolver-rs] [^src-bundler-linker-rs].
- `BuildConfig` supports `frontend_root` (`frontend-root`, `js_dir`, `js-dir` aliases) anchoring JS sources, `package.json`, `node_modules/`, `public/`, and `tsconfig.json` while `outdir` and `.vertebra/` remain at project root, HTML shell options (`title`, `root_id`, `html_template` injecting before `</head>`), and dedicated `target = "worker"` ESM bundles with `new URL(..., import.meta.url)` rewriting and manifest SRI.
- `scripts/sync-bundle.mjs` stages the built SDK in `src/py/vertebra/server/_js/bundle/` for wheel distribution [^stage-bundle].
- `RouteRegistry` (`Record<string, RouteDefinition>`), `routeUrl`, and `wsUrl` drive typed HTTP/WebSocket URL construction; `QueryCache` (`src/ts/vertebra-client/src/internal/query_cache.ts`, no global singleton) is scoped per provider across React, Vue, Svelte, and Angular with allowlisted public `GET` `dehydrate`/`hydrate` transfer and browser-guarded realtime bindings (`Subscription`, `Sse`, `LiveState`, `ACP`) [^cache-version] [^query-transfer-ts] [^realtime-binding-ts].
- `hmr.rs` serves `/__vertebra/hmr-boot.js`, accepts signals at `/__vertebra/hmr/signal`, and sends updates over `/__vertebra/hmr` with a 20-second keepalive; `HotReloadClient` swaps matching same-origin stylesheets by pathname and clears `#__vertebra_error_overlay` without rendering overlays [^dev-hmr] [^src-src-hmr-index-ts].
- React subscribes through `QueryCache.versionOf(key)`. `ClientProvider` resets its own cache when the client changes and leaves caller-supplied caches and clients under caller control. Suspense retries share a consumer for each pending promise and signal. A zero stale time keeps the result stable until invalidation [^cache-version] [^src-src-react-index-tsx].
<!-- truth: end -->

The frontend surface spans the [`_bundler`](../../../../../src/rs/vertebra-bundler/src/lib.rs)[^src-vertebra-bundler-src-lib-rs] PyO3 extension, the [`vertebra.build`](../../../../../src/py/vertebra/build/__init__.py)[^src-build-init-py] package, and the [`@vertebra/client`](../../../../../src/ts/vertebra-client/src/index.ts)[^src-src-index-ts] TypeScript package. Mechanics live in [Bundler, HMR & SSR](../../architecture/frontend/bundler-hmr-and-ssr.md) and [Codegen & Inertia](../../architecture/frontend/codegen-and-inertia.md); packaging rules for the TS package live in [Client SDK Subpaths](../../patterns/typescript/client-and-adapter-subpaths.md).

## Rust bundler extension (`_bundler`)

| Symbol | Python import | Responsibility |
| --- | --- | --- |
| `Bundler`, `BundleConfig`, `BundleEntrySpec`, `BundleDevConfig`, `BundleResult`, `BundleOutput` | `vertebra.build` (lazy facade over `vertebra.build._native`) | Multi-file Oxc bundler (`Bundler(config, dev_config=...).build()`) supporting single-entry and multi-entry `BundleEntrySpec` targets (`"browser"`, `"service-worker"`, `"worker"`). [`ModuleResolver`](../../../../../src/rs/vertebra-bundler/src/resolver/mod.rs)[^src-bundler-resolver-rs] and [`link_module_graph`](../../../../../src/rs/vertebra-bundler/src/linker/mod.rs)[^src-bundler-linker-rs] resolve relative, `tsconfig.json`, `aliases`, and `node_modules` ESM/CJS/JSON graphs, preserve `external` specifiers, emit combined `.js.map` source maps, and write `AssetManifest`-compatible `manifest.json` with SHA-256 `integrity` hashes; also manages dev watching (`start_dev`/`stop_dev`/`poll_events`). |
| `SourceWatcher` (`SourceWatcherHandle`), `HmrEvent` | `vertebra.build` (`HmrEvent` Rust-internal) | Debounced file watcher; Python drains changed paths with `poll_events(timeout_ms=None)`. |
| `SSRPool`, `SSRResult` | `_bundler` only (wrapped by `vertebra.framework.frontend.ssr`) | QuickJS slot pool, fixed 60 s render cache, generation-based reload, `PoolExhausted` when all slots are busy. |
| `TypeDeclarationGenerator`, `minify_css` | `vertebra.build` | `.d.ts` isolated declaration emission and CSS comment/whitespace minification. |
| `BundlerError` | raised as `RuntimeError` | `Io`, `Parse`, `Transform`, `Watcher`, `Ssr`, `PoolExhausted`. |

## Python build package (`vertebra.build`)

| Symbol | Module | Responsibility |
| --- | --- | --- |
| `BuildOrchestrator` | `build/_orchestrator.py` | Runs unified codegen (via `CodegenPlugin.emit_all`), import map, and native multi-file bundler (`ensure_module("vertebra.build._native")`, configuring `project_root`, wheel SDK `aliases`, `entries`, `sourcemap=True`, and `manifest=True`, falling back to Vite when absent) for `vtb build`, `vtb dev`, and `vtb js generate-types`. |
| `BuildConfig`, `BuildEntryConfig`, `EntryTarget`, `JsConfig`, `CODEGEN_SCHEMA_TARGETS`, `DEFAULT_CODEGEN_TARGETS`, `normalize_codegen_targets` | [`build/config.py`](../../../../../src/py/vertebra/build/config.py)[^src-build-config-py] | Frozen `msgspec.Struct(gc=False)` views of `[tool.vertebra]` / `[tool.vtb]`, including `frontend_root` (`frontend-root`, `js_dir`, `js-dir`), HTML shell fields (`title`, `root_id`, `html_template`), `EntryTarget` (`"browser"`, `"service-worker"`, `"worker"`), and validated `codegen_targets` (`zod`, `valibot`, `openapi`, `protobuf`, `asyncapi`, `inertia`; default `("zod",)`). |
| `DevServerProcess`, `run_vite_build` | `build/_orchestrator.py` | Vite dev server (`vite` or `npx vite`) and one-shot `run_vite_build`. |
| `AssetManifest`, `ManifestEntry`, `ManifestTarget` | [`framework/frontend/assets.py`](../../../../../src/py/vertebra/framework/frontend/assets.py)[^src-build-assets-py] | Frozen `msgspec.Struct(gc=False)` views of Vite, Rolldown, and static-export `manifest.json` files with cycle-safe tag resolution. `ManifestEntry.target` (`ManifestTarget`: `"worker"` or `"service-worker"`, `None` for browser chunks) marks standalone bundles, and `AssetManifest.worker_paths(prefix)` returns sorted served worker URL paths for `CrossOriginIsolationPolicy.worker_paths`. The module does not import `vertebra.build.config`. |
| `ImportMapGenerator`, `load_client_subpaths` | [`build/import_map.py`](../../../../../src/py/vertebra/build/import_map.py)[^src-build-import-map-py] | Derives `@vertebra/client*` subpaths dynamically from `package.json` (with `FALLBACK_CLIENT_SUBPATHS` maintaining parity across all `26` exports: `.` plus `25` subpaths including `./csrf`, `./sse`, `./websocket`, `./agent/{mcp,a2a,a2ui,stream,workflow}`, and `./acp`), syncs wheel `server/_js/bundle/` into `<output_dir>/client/`, and writes `import_map.json` with `npm:<name>@<version>` specifiers. |
| `RouteCollector`, `RouteMetadata`, `TypeExtractor`, `TypeNode`, `TypeBridge` | `build/codegen/_extractor.py`, `framework/frontend/dev.py`[^src-framework-dev-py] | Route collection, type IR, and live dev type cache. |
| `TypeScriptGenerator`, `ZodGenerator`, `ValibotGenerator`, `OpenAPIGenerator`, `ProtobufGenerator`, `ProtobufParser`, `ManifestGenerator`, `ProcedureClientGenerator` | `build/codegen/` | Codegen targets. |
| `CodegenPlugin`, `CodegenConfig`, `CodegenWatcher`, `HmrNotifier`, `HmrEventRouter`, `procedure`, `ProcedureRegistry` | `build/codegen/plugin.py`, `build/codegen/procedures.py` | Multi-target emission, debounced watcher, lock-guarded `HmrEventRouter` lifecycle and HMR signaling helpers, and `@procedure` registry. |
| `StandaloneBuilder`, `OnefileBuilder`, `BuildTarget` | `build/packaging/` | See [Packaging & PGO](packaging-and-pgo.md). |

## Dev HMR channels

- **Rust endpoint (active)**: when `VERTEBRA_DEV=1` (set by `vtb dev`), `vertebra-http` [`hmr.rs`](../../../../../src/rs/vertebra-http/src/hmr.rs)[^src-vertebra-http-src-hmr-rs] serves `GET /__vertebra/hmr` (WebSocket upgrade or JSON status) and `POST /__vertebra/hmr/signal`. Events carry both `type` and `event` fields (`full-reload`, `types-update`, `css-update`, `update`). The socket sends a ping every 20 seconds. The CLI sets `VERTEBRA_DEV_CLIENT_DIR` to the packaged JS directory for the boot script and its imports.
- **Browser client**: `HotReloadClient` (`src/hmr/index.ts`) defaults to `/__vertebra/hmr`, reconnects with [`computeBackoffDelay`](../../../../../src/ts/vertebra-client/src/client/retry.ts)[^src-src-client-retry-ts] (up to 20 attempts, 1 s base, 30 s cap), times out pings at 45 s, attaches `ws.onerror`, handles `connected`, `update`, `css-update`, `full-reload`, `ping` (replies `pong`), `types-update`, and `vertebra:types-changed`, hot-swaps all same-origin `<link rel="stylesheet">` tags matching exact `URL.pathname`, and clears any `#__vertebra_error_overlay` element on open, update, and reload (no overlay renderer).
- `DevMiddleware` injects an external module script into uncompressed HTML up to 8 MiB. It recalculates `content-length` and passes WebSockets through. CSP can permit the boot module using `script-src 'self'` [^boot-middleware].

## TypeScript SDK (`@vertebra/client`)

`HttpClient.subscribe()` loads the WebSocket implementation on demand. Unsubscribing before the import resolves prevents a late subscription [^lazy-subscribe]. A2UI pointer writes copy only affected ancestors and isolate caller-owned values. ACP runs synchronous handlers immediately and queues later notifications while a promise is pending [^pointer-write][^acp-dispatch].

| Symbol | Subpath / Source | Responsibility |
| --- | --- | --- |
| `HttpClient`, `ClientConfig`, `ClientCallOptions`, `RetryConfig`, `RouteResponse` | `.` (`client/client.ts`, `client/types.ts`) | `call`/`callWithResponse` with `{key}` path interpolation, per-call `{ headers, timeout, signal, retry, retryUnauthorized, requireBearer }`, internal `AbortController` timeout (default 30 s), replayable-body retries (`GET`/`HEAD`, non-blank `Idempotency-Key`, or `retry: true`; `maxAttempts` 3, `initialDelay` 1000 ms, statuses 408/429/500/502/503/504) honoring `Retry-After`, optional `csrf` wiring, `subscribe()` via `WebSocketClient` at `/__vertebra/ws`, and `close()`. |
| `computeBackoffDelay` | `client/retry.ts` | Shared exponential delay with jitter (capped at 30 s). |
| `ClientError`, `NetworkError`, `TimeoutError`, `ServerError`, `ValidationError`, `throwParsedError` | `.` (`client/errors.ts`) | Error hierarchy. |
| `ClientProvider`, `useClient`, `useQueryCache`, `useQuery`, `useMutation`, `useInvalidateQueries`, `QueryCache`, `createQueryCache`, `dehydrate`, `hydrate`, `useSubscription`, `useSse`, `useLiveState`, `useACP` | `./react` ([`internal/query_cache.ts`](../../../../../src/ts/vertebra-client/src/internal/query_cache.ts), [`react/index.tsx`](../../../../../src/ts/vertebra-client/src/react/index.tsx)[^src-src-react-index-tsx]) | Per-provider scoped `QueryCache` (resets owned cache on client identity change, clears owned cache and closes owned client on unmount), React 19 `use()` Suspense queries (`{ data, refresh }`, `staleTime: 0` epoch-stable until prefix/`/path`/glob/predicate `invalidate()`), allowlisted public `GET` transfer, and browser-guarded realtime hooks. |
| `provideClient`, `useClient`, `useQueryCache`, `useQuery`, `useMutation`, `QueryCache`, `createQueryCache`, `dehydrate`, `hydrate`, `useSubscription`, `useSse`, `useLiveState`, `useACP` | `./vue` ([`vue/index.ts`](../../../../../src/ts/vertebra-client/src/vue/index.ts)[^src-src-vue-index-ts]) | Vue 3.5 provider (`provideClient(configOrClient, cache?)`), scoped `QueryCache` composables with `onScopeDispose` cleanup, allowlisted SSR transfer, and realtime composables. |
| `setClient`, `getClient`, `getQueryCache`, `createQuery`, `createMutation`, `QueryCache`, `createQueryCache`, `dehydrate`, `hydrate`, `createSubscription`, `createSse`, `createLiveState`, `createACP` | `./svelte` ([`svelte/index.ts`](../../../../../src/ts/vertebra-client/src/svelte/index.ts)[^src-src-svelte-index-ts]) | `svelte/store` (`writable`, `derived`, `Readable`) query and mutation stores without Svelte 5 runes, scoped `QueryCache`, `onDestroy` / `destroy()` cleanup, allowlisted SSR transfer, and realtime bindings. |
| `VERTEBRA_CLIENT`, `VERTEBRA_QUERY_CACHE`, `provideVertebra`, `provideQueryCache`, `ClientService`, `injectQueryCache`, `injectQuery`, `injectMutation`, `QueryCache`, `createQueryCache`, `dehydrate`, `hydrate`, `injectSubscription`, `injectSse`, `injectLiveState`, `injectACP` | `./angular` ([`angular/index.ts`](../../../../../src/ts/vertebra-client/src/angular/index.ts)[^src-src-angular-index-ts]) | Angular DI tokens, `EnvironmentInjector`-scoped default cache, signal query/mutation helpers with `DestroyRef.onDestroy` cleanup, allowlisted SSR transfer, and realtime bindings. |
| `initHtmx`, `HtmxConfig` | `./htmx` ([`htmx/index.ts`](../../../../../src/ts/vertebra-client/src/htmx/index.ts)[^src-src-htmx-index-ts]) | Standalone `HtmxConfig` (`baseURL`, `headers`, `csrf`, `trustedOrigins`, `onError`), guards `htmx:configRequest` / `htmx:responseError` on non-null object `event.detail` and `detail.headers`, injects CSRF headers on trusted non-safe targets, and skips setting `Content-Type: application/json` when `hasFormEncoding` detects form encodings. |
| `vitePlugin`, `generateManifestTypes`, `installPreloadErrorRecovery` | `./vite` and `.` ([`vite/index.ts`](../../../../../src/ts/vertebra-client/src/vite/index.ts)[^src-src-vite-index-ts]) | Resolves `virtual:vertebra-types` by fetching `/__vertebra/manifest.json` (`routes` -> `{ method, path }`, `websocketRoutes` -> `{ method: "WS", path }`), generates `.d.ts` text via `generateManifestTypes`, polls `/__vertebra/types/version` with `AbortController` and in-flight dedup stopped on server close/`closeBundle`, and provides opt-in `installPreloadErrorRecovery` for `vite:preloadError` reload recovery with `sessionStorage` cooldown protection and SSR no-op safety. |
| `SseClient` | `.` (`sse.ts`) | EventSource client: 20 reconnects, 500 ms base delay, 1024-entry true-LRU `BoundedKeySet`, `AbortSignal`, `parseJson`, `pause()`, `resetReconnect()`, and `lastEventIdQueryParam` resume query parameter. |
| `WebSocketClient`, `PubSubWireFrame`, `WebSocketSubscribeOptions` | `.` (`websocket.ts`) | Pub/sub socket: 30 s connect timeout across browser and managed sockets, 20 s heartbeat, 45 s timeout, `"ack"`/`"error"` frame callbacks, per-topic last event id, and 1024-entry true-LRU `BoundedKeySet`. |
| `SessionStore`, `store`, `createSessionStore` | `./store` (`store/index.ts`) | Reactive store persisting `user:` keys to `localStorage` under `vtb:` without stale miss caching; `createSessionStore()` creates isolated per-request SSR instances. |
| `HotReloadClient`, `initHotReload` | `./hmr` (`hmr/index.ts`) | Dev HMR socket client with exact-pathname CSS hot swap and `#__vertebra_error_overlay` cleanup (see above). |
| `LiveStateClient`, `HybridLogicalClock`, `OfflineDeltaQueue` | `./live` (`live/index.ts`) | Binary delta client with 32-bit FNV-1a collision detection, single `syncMark` snapshot reconciliation, and bounded offline queue (see [Live State](../framework/live-state.md)). |
| `ArrowStreamClient`, `ARROW_FILE_MAGIC`, `ARROW_CONTINUATION_MARKER`, `ARROW_STREAM_MIME`, `ARROW_FILE_MIME` | `./arrow` (`arrow.ts`) | Fetches Arrow IPC bytes/chunks (`Accept: application/vnd.apache.arrow.stream`); `ARROW_FILE_MAGIC` is the 6-byte `ARROW1` prefix, and `hasIpcHeader(bytes)` validates `ARROW1\0\0` or `0xffffffff` with split-chunk prefix buffering. |
| `WASMClient`, `WASM_MAGIC_BYTES`, `WasmMemoryAbi` | `./wasm` (`wasm.ts`) | Browser WebAssembly loader supporting `"borrowed"` and `"owned-v1"` memory ABIs, unsigned 32-bit pointer unpacking, and detached-buffer-safe copies (see [WASM](wasm.md)). |
| `ApexRegion`, `ApexOfflineOutbox`, `ApexConflictError` | `./apex` (`apex/index.ts`) | Oracle APEX region bridge (`readPageItem`, `writePageItem`, `enqueueRowMutation`, `flush`, `triggerRegionEvent`) with serialized `flush()` raising `ApexConflictError` on HTTP 409/412. |
| `TraceContext` | `./telemetry` (`telemetry.ts`) | W3C `traceparent` and `tracestate` parser, CSPRNG trace/span ID generator, and case-insensitive header replacement preserving `tracestate`. |
| [`RouteDefinition`, `RouteRegistry`, `RouteQueryValue`, `createRoutes`, `routeUrl`, `wsUrl`, `interpolateRoutePath`](../../../../../src/ts/vertebra-client/src/router.ts)[^src-src-router-ts] | `./router` (`router.ts`) | `RouteRegistry` (`Readonly<Record<string, RouteDefinition>>`) plus typed HTTP and WebSocket (`ws:`/`wss:`) URL builders interpolating `{param}`, `{param:type}`, and `:param` placeholders plus primitive/array query maps (`wsUrl` requires explicit `baseUrl` outside browsers). |
| [`registerWebMCPTools`, `WebMCPConfirmationHandler`, `WebMCPConfirmationMode`, `WebMCPConfirmationRequest`, `WebMCPConfirmationDeclinedError`, `WebMCPConfirmationDecisionContext`, `WebMCPConfirmationApprover`, `WebMCPRegistrationHandle`](../../../../../src/ts/vertebra-client/src/webmcp.ts)[^src-src-webmcp-ts] | `./webmcp` (`webmcp.ts`) | Validates `/.well-known/webmcp.json` (or explicit `WebMCPManifest`), resolves relative endpoints, enforces origin-checked headers and CSRF on tool calls and confirmation POSTs, supports `mode`/`tokenProvider`/`credentials`, registers browser tools on `document.modelContext ?? navigator.modelContext` with `AbortSignal` disposal and HMR idempotency, enforces fail-closed `requiresConfirmation` gating, and resolves server `-32003` challenges with a single `callTool` retry forwarding `meta: { "vertebra/confirmationToken": token }`. |
| [`MCPClient`, `MCPCallOptions`, `A2AClient`, `A2AClientError`, `AgentStreamClient`, `WorkflowLiveSubscriber`, `parseMcpJsonRpcResponse`](../../../../../src/ts/vertebra-client/src/agent/index.ts)[^src-src-agent-index-ts] | `./agent` and dedicated `./agent/mcp`, `./agent/a2a`, `./agent/a2ui`, `./agent/stream`, and `./agent/workflow` entries [^sdk-exports] | MCP `2026-07-28` JSON-RPC/SSE client, A2A `1.0` `JSONRPC` and `HTTP+JSON` client with same-origin `AgentCard` caching and `A2AClientError`, streaming agent chat client with `headers`/`csrf`/`credentials`/`timeoutMs`/`SseEventMeta`, `WorkflowLiveSubscriber` bound to `roomName`, and bounded A2UI v1.0 surface helpers. |
| [`ACPClient`, `ACPClientError`, `ACP_PROTOCOL_VERSION`](../../../../../src/ts/vertebra-client/src/agent/acp.ts)[^src-src-acp-ts] | `./agent/acp` (`agent/acp.ts`) | Agent Client Protocol v1 WebSocket and Streamable HTTP client enforcing `protocolVersion === 1`, session `agentCapabilities`, and bounded `session/update` notification queues (`256` slots, `5 s` drain timeout). |

The CLI `Console` and command set are covered in [CLI](../framework/cli.md).

Provenance sources: [^src-bundler-pyi], [^src-build-orchestrator-py], [^src-build-codegen-extractor-py], [^src-build-codegen-plugin-py], [^src-src-client-client-ts], [^src-src-react-cache-ts], [^src-src-hmr-index-ts].

## Static SPA export

`vtb build --target static` builds a browser SPA with batched Bun execution in `export_static_spa` (avoiding per-entry subprocess fan-out) and publishes it only after a successful build.

- **Paths:** `frontend_root` anchors `package.json`, `node_modules/`, `public/`, and `tsconfig.json`. `outdir` and `.vertebra/` stay at the project root.
- **Module resolution:** every Bun subprocess (browser graph, dedicated worker, and service worker) puts `<frontend_root>/node_modules` first on `NODE_PATH`, ahead of caller entries, so sources outside `frontend_root`, such as `.vertebra/generated` schemas, resolve frontend packages.
- **Outputs:** `index.html`, hashed SDK bundles, CSS, lazy chunks, WASM, service workers, and public files.
- **Workers:** `target = "worker"` entries become ESM bundles with manifest SRI and `"target": "worker"` manifest entries. `new Worker(new URL(..., import.meta.url), { type: "module" })` URLs are rewritten to the bundle, and `.js`, `.mjs`, and `.jsx` specifiers also match TypeScript worker sources. `AssetManifest.worker_paths(prefix)` lists the served worker URLs for `CrossOriginIsolationPolicy.worker_paths`.
- **HTML shell:** generation honors `title` (default `"Vertebra"`), `root_id` (default `"app"`), `html_template`, and `SPAConfig.preload_error_recovery`. Injected `vertebra-config.js`, bundled entry tags, and dev HMR go before the first `</head>` outside HTML comments. SPA HTML responses honor RFC 9110 `Accept` negotiation on `/` and emit `Vary: Accept` across both Python and Rust, while CSS and module preload `Link` headers align `crossorigin` with `<link>` / `<script>` tags.
- **Workspace lookup & Codegen:** `build/executor.py` (`find_workspace_search_dirs`, `find_node_modules_dirs`) and `vtb doctor` resolve hoisted monorepo `node_modules`, `.bin`, and lockfiles up to the nearest workspace or VCS root. Generated `routes.ts` and `channels.ts` use `Record<never, never>` and `keyof ... extends never` for `noUncheckedIndexedAccess: true` compatibility, honor opt-in `include_in_schema=False` routes (`opt["vertebra_route"]` or `opt["type_gen"] = True`), and target AsyncAPI `3.1.0` with Draft-07 tuple/boolean/`MultiFormatSchema`/`op.reply` support and typed `connectSse` / `connectWs` / `createTypedChannels` helpers.
- **Templates:** a template keeps its own `<title>` and mount element and loses the `<script src>` that loads the selected entry source. `/`-prefixed values resolve from `frontend_root`, other relative values from the template directory. The public copy skips a template that lives in `public/`; a public `manifest.json` still collides with the generated asset manifest.
- **Output ownership:** the `.vertebra/spa/manifest.json` record protects a nonempty `outdir` from replacement unless its files match the previous static export.
- **Asset bases:** relative `./` assets support Tauri `frontendDist` with hash routing ([Tauri frontend distribution](https://v2.tauri.app/reference/config/#buildconfig)). A root-relative prefix such as `/portal/` lets an HTTP host route navigation to the exported index and serve assets directly.
- **API base URL:** `--api-base-url`, `API_BASE_URL`, and the project setting apply in that order. `vertebra-config.js` exposes the value as `globalThis.__VERTEBRA_CONFIG__.apiBaseURL`, so API changes preserve HTML and asset bytes.
- **Tauri `public_dir`:** `TauriConfig.resolve_public_dir` resolves it frontend-first with a project-prefixed fallback and rejects unsafe directories; `vtb doctor` calls the same method and warns instead of scanning a rejected value. The rules are in [Native webview](../../../../../docs/usage/native-webview.md).

[`src/py/vertebra/build/spa.py`](../../../../../src/py/vertebra/build/spa.py)[^src-build-spa-py] and `src/py/vertebra/build/_orchestrator.py` implement export. `src/py/tests/unit/build/test_spa_export.py` verifies output ownership, independent bases, and Firefox navigation and reload at both asset bases with the bundled SDK, styles, images, fonts, lazy chunks, and WASM.

[^src-vertebra-bundler-src-lib-rs]: `src/rs/vertebra-bundler/src/lib.rs` — Rust implementation module (src/rs/vertebra-bundler/src/lib.rs).
[^src-bundler-rs]: `src/rs/vertebra-bundler/src/bundler.rs::Bundler` — Multi-file Oxc `Bundler.build` implementation.
[^src-bundler-resolver-rs]: `src/rs/vertebra-bundler/src/resolver/mod.rs::ModuleResolver` — Relative, alias, `tsconfig.json`, and `node_modules` graph resolution.
[^src-bundler-linker-rs]: `src/rs/vertebra-bundler/src/linker/mod.rs::link_module_graph` — ESM/CJS/JSON module-graph linker and combined source map generator.
[^src-bundler-pyi]: `src/py/vertebra/build/_native.pyi` — Python implementation module (src/py/vertebra/build/_native.pyi).
[^src-build-init-py]: `src/py/vertebra/build/__init__.py` — Python implementation module (src/py/vertebra/build/__init__.py).
[^src-build-config-py]: `src/py/vertebra/build/config.py` — Python implementation module (src/py/vertebra/build/config.py).
[^src-build-spa-py]: `src/py/vertebra/build/spa.py` — Python implementation module (src/py/vertebra/build/spa.py).
[^src-build-assets-py]: `src/py/vertebra/framework/frontend/assets.py::AssetManifest` — Asset manifest parser, `ManifestEntry.target`, and `AssetManifest.worker_paths` lookup.
[^src-build-orchestrator-py]: `src/py/vertebra/build/_orchestrator.py` — Python implementation module (src/py/vertebra/build/_orchestrator.py).
[^src-build-import-map-py]: `src/py/vertebra/build/import_map.py` — Python implementation module (src/py/vertebra/build/import_map.py).
[^src-framework-dev-py]: `src/py/vertebra/framework/frontend/dev.py` — Python implementation module (src/py/vertebra/framework/frontend/dev.py).
[^src-build-codegen-extractor-py]: `src/py/vertebra/build/codegen/_extractor.py` — Python implementation module (src/py/vertebra/build/codegen/_extractor.py).
[^src-build-codegen-plugin-py]: `src/py/vertebra/build/codegen/plugin.py` — Python implementation module (src/py/vertebra/build/codegen/plugin.py).
[^src-vertebra-http-src-hmr-rs]: `src/rs/vertebra-http/src/hmr.rs` — Rust implementation module (src/rs/vertebra-http/src/hmr.rs).
[^src-src-index-ts]: `src/ts/vertebra-client/src/index.ts` — TypeScript client module (src/ts/vertebra-client/src/index.ts).
[^src-src-client-client-ts]: `src/ts/vertebra-client/src/client/client.ts` — TypeScript client module (src/ts/vertebra-client/src/client/client.ts).
[^src-src-client-retry-ts]: `src/ts/vertebra-client/src/client/retry.ts` — TypeScript client module (src/ts/vertebra-client/src/client/retry.ts).
[^src-src-react-cache-ts]: `src/ts/vertebra-client/src/internal/query_cache.ts` — TypeScript client module (src/ts/vertebra-client/src/internal/query_cache.ts).
[^src-src-react-index-tsx]: `src/ts/vertebra-client/src/react/index.tsx` — TypeScript React adapter module (src/ts/vertebra-client/src/react/index.tsx).
[^src-src-svelte-index-ts]: `src/ts/vertebra-client/src/svelte/index.ts` — TypeScript Svelte store adapter module (src/ts/vertebra-client/src/svelte/index.ts).
[^src-src-htmx-index-ts]: `src/ts/vertebra-client/src/htmx/index.ts` — TypeScript HTMX adapter module (src/ts/vertebra-client/src/htmx/index.ts).
[^src-src-vite-index-ts]: `src/ts/vertebra-client/src/vite/index.ts` — TypeScript Vite plugin module (src/ts/vertebra-client/src/vite/index.ts).
[^src-src-hmr-index-ts]: `src/ts/vertebra-client/src/hmr/index.ts` — TypeScript client module (src/ts/vertebra-client/src/hmr/index.ts).
[^src-src-router-ts]: `src/ts/vertebra-client/src/router.ts` — TypeScript client router module (src/ts/vertebra-client/src/router.ts).
[^src-src-webmcp-ts]: `src/ts/vertebra-client/src/webmcp.ts` — TypeScript WebMCP client module (src/ts/vertebra-client/src/webmcp.ts).
[^src-src-agent-index-ts]: `src/ts/vertebra-client/src/agent/index.ts` — TypeScript agent SDK module (src/ts/vertebra-client/src/agent/index.ts).
[^dev-hmr]: `src/rs/vertebra-http/src/hmr.rs::HMR_BOOT_PATH` — Development assets and socket keepalive.
[^stage-bundle]: `src/ts/vertebra-client/scripts/sync-bundle.mjs` — Wheel asset staging.
[^boot-middleware]: `src/py/vertebra/framework/frontend/dev.py::DevMiddleware` — Development HTML injection.
[^lazy-subscribe]: `src/ts/vertebra-client/src/client/client.ts::subscribe` — WebSocket subscription lifecycle.
[^pointer-write]: `src/ts/vertebra-client/src/agent/a2ui/pointer.ts` — JSON Pointer updates.
[^acp-dispatch]: `src/ts/vertebra-client/src/acp/reverse_rpc.ts::dispatchSessionUpdate` — Bounded ACP `session/update` notification dispatch.
[^cache-version]: `src/ts/vertebra-client/src/internal/query_cache.ts::versionOf` — Per-key versions.
[^src-src-vue-index-ts]: `src/ts/vertebra-client/src/vue/index.ts` — TypeScript Vue 3 adapter module.
[^src-src-angular-index-ts]: `src/ts/vertebra-client/src/angular/index.ts` — TypeScript Angular adapter module.
[^src-src-acp-ts]: `src/ts/vertebra-client/src/agent/acp.ts` — TypeScript ACP client module.
[^query-transfer-ts]: `src/ts/vertebra-client/src/internal/query_transfer.ts::dehydrate` — Allowlisted public `GET` query transfer `dehydrate` and `hydrate` helpers.
[^realtime-binding-ts]: `src/ts/vertebra-client/src/internal/realtime_binding.ts::bindRealtime` — Shared browser-guarded realtime subscription lifecycle helpers.
[^sdk-exports]: `src/ts/vertebra-client/package.json` — Agent entry points and declaration paths.
