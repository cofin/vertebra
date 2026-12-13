---
type: Spec
parent_flow: clean-break-overhaul
chapter_id: ch07-frontend-hmr-and-ts-sdk
title: "Chapter 07: Unified Rust Dev HMR, Import-Map Subpath Fix & @vertebra/client Overhaul"
description: "Fix all five end-to-end dev HMR defects on Rust hmr.rs, repair import-map subpath resolution for ../chunk-*.js imports, and modernize @vertebra/client with split ACP/A2UI modules, deduplicated abort/fetch/JSON-RPC helpers, minification without wheel sourcemaps, and runtime optimizations while preserving all 18 root barrel exports."
status: stable
state: planned
planning_status: complete
planning_quality: standard
planning_degraded_reason: null
kind: Spec
parent_prd: null
depends_on_chapters:
  - ch01-wire-routing-discovery
  - ch05-dead-code-and-dedup
replan_trigger: null
current_task: ch07:t01
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
last_reviewed_commit: null
created_at: "2026-12-12T17:32:00Z"
tags:
  - frontend-hmr
  - import-map
  - typescript
  - client-sdk
  - react
  - a2ui
  - acp
  - performance
sources:
  - id: http-hmr
    resource: "repo:src/rs/vertebra-http/src/hmr.rs::HmrState"
    title: "Rust ingress HMR WebSocket and signal handler"
  - id: dev-middleware
    resource: "repo:src/py/vertebra/framework/dev.py::DevMiddleware"
    title: "Python ASGI dev middleware and script injection"
  - id: cli-dev
    resource: "repo:src/py/vertebra/cli/dev.py::dev"
    title: "vtb dev CLI command and frontend dev launcher"
  - id: build-orchestrator
    resource: "repo:src/py/vertebra/build/_orchestrator.py::BuildOrchestrator"
    title: "Frontend build and native dev watcher orchestrator"
  - id: codegen-watch
    resource: "repo:src/py/vertebra/build/codegen/_watch.py::HmrNotifier"
    title: "HMR signal notifier and codegen file watcher"
  - id: import-map
    resource: "repo:src/py/vertebra/build/_import_map.py::ImportMapGenerator"
    title: "Import map generation and wheel client sync"
  - id: ts-index
    resource: "repo:src/ts/vertebra-client/src/index.ts"
    title: "@vertebra/client root barrel exports"
  - id: ts-tsup
    resource: "repo:src/ts/vertebra-client/tsup.config.ts"
    title: "tsup build configuration"
  - id: ts-sync-bundle
    resource: "repo:src/ts/vertebra-client/scripts/sync-bundle.mjs"
    title: "Wheel bundle staging sync script"
  - id: ts-client
    resource: "repo:src/ts/vertebra-client/src/client/client.ts::HttpClient"
    title: "HttpClient transport and subscribe method"
  - id: ts-types
    resource: "repo:src/ts/vertebra-client/src/client/types.ts"
    title: "Client configuration types and dead retry re-export"
  - id: ts-hmr
    resource: "repo:src/ts/vertebra-client/src/hmr/index.ts::ServerMessage"
    title: "Browser HMR WebSocket client and ServerMessage union"
  - id: ts-react-cache
    resource: "repo:src/ts/vertebra-client/src/react/cache.ts::QueryCache"
    title: "React Suspense query cache"
  - id: ts-react
    resource: "repo:src/ts/vertebra-client/src/react/index.tsx::useQuery"
    title: "React query and mutation hooks"
  - id: ts-angular
    resource: "repo:src/ts/vertebra-client/src/angular/index.ts::ClientService"
    title: "Angular ClientService and signal hooks"
  - id: ts-vue
    resource: "repo:src/ts/vertebra-client/src/vue/index.ts::useQuery"
    title: "Vue query and mutation composables"
  - id: ts-svelte
    resource: "repo:src/ts/vertebra-client/src/svelte/index.ts::createQuery"
    title: "Svelte store query and mutation adapters"
  - id: ts-store
    resource: "repo:src/ts/vertebra-client/src/store/index.ts::SessionStore"
    title: "SessionStore localStorage persistence"
  - id: ts-a2ui
    resource: "repo:src/ts/vertebra-client/src/agent/a2ui.ts::A2UISurfaceStore"
    title: "A2UI v1.0 surface store and HTML renderer"
  - id: ts-acp
    resource: "repo:src/ts/vertebra-client/src/acp.ts::ACPClient"
    title: "ACP v1 bidirectional WebSocket client"
  - id: ts-csrf
    resource: "repo:src/ts/vertebra-client/src/csrf.ts::csrfFetch"
    title: "CSRF fetch wrapper and cross-realm abort handling"
  - id: ts-mcp-proto
    resource: "repo:src/ts/vertebra-client/src/agent/mcp_protocol.ts::parseMcpJsonRpcResponse"
    title: "MCP JSON-RPC protocol helpers"
  - id: ts-webmcp
    resource: "repo:src/ts/vertebra-client/src/webmcp.ts::registerWebMCPTools"
    title: "Browser WebMCP registration and confirmation loop"
  - id: perf-research
    resource: "repo:.agents/bundles/specs/clean-break-overhaul/research/performance-headroom_20261211.md"
    title: "Primary-Source Audit: Non-Breaking Performance and Cleanup Headroom"
---

# Chapter 07: Unified Rust Dev HMR, Import-Map Subpath Fix & `@vertebra/client` Overhaul

<!-- truth: start -->
- Dev HMR is unified on Rust `vertebra-http/src/hmr.rs` (`GET /__vertebra/hmr`, `POST /__vertebra/hmr/signal`, `GET|HEAD /__vertebra/hmr-boot.js`), parsing typed JSON signal payloads (`full-reload`, `css-update`, `update`, `types-update`) and sending periodic `{"type":"ping","timestamp":...}` keepalives every 20 seconds so `HotReloadClient` never drops idle sockets at 45 seconds[^http-hmr].
- `DevMiddleware` removes its broken Python `/__vertebra/ws` endpoint, `_ws_clients`, and `broadcast_hmr_event`, serves CSP-safe external `GET|HEAD /__vertebra/hmr-boot.js` (`Cache-Control: no-store`) importing `/__vertebra/client/hmr/index.js` and invoking `initHotReload()`, buffers eligible uncompressed HTML responses to strip `content-length`/`transfer-encoding` and write exact `content-length` after script injection, enforces strict `/__vertebra/client/` path containment, and forwards `TypeBridge.invalidate()` through `HmrNotifier`[^dev-middleware][^codegen-watch].
- `vtb dev` always passes `hmr_base_url` and `watch_codegen=not no_reload` to `_start_frontend_dev` and guards isolated static frontend setup on `config.has_frontend`[^cli-dev]. `BuildOrchestrator` watches CSS in non-isolated dev mode with normalized relative POSIX CSS paths, preserves the JS dependency guard around `_resolve_js_deps()`, and runs `CodegenWatcher` in a fresh Python subprocess[^build-orchestrator].
- `ImportMapGenerator.generate(..., include_client=True)` emits explicit `@vertebra/client/<subpath>` entries mapped to `/__vertebra/client/<js_rel>` alongside `@vertebra/client/`, so `@vertebra/client/react` resolves to `/__vertebra/client/react/index.js` and relative `../chunk-*.js` imports resolve to `/__vertebra/client/chunk-*.js`[^import-map].
- `@vertebra/client` preserves all 18 root barrel export groups in `src/index.ts` and all 19 `package.json` export keys[^ts-index]. It splits `src/acp.ts` and `src/agent/a2ui.ts`, deduplicates abort and JSON-RPC error helpers onto `src/internal/abort.ts` and `src/agent/json.ts`, and adds `css-update` to `ServerMessage` in `src/hmr/index.ts`[^ts-hmr]. It also deletes the dead `computeBackoffDelay` re-export in `src/client/types.ts`, enables `minify: true` and `sourcemap: false` in `tsup.config.ts`, and ships all nine runtime optimizations[^ts-tsup][^perf-research].
<!-- truth: end -->

## 1. Specification, Context & Provenance

Local frontend iteration and the `@vertebra/client` TypeScript SDK have two independent clusters of structural defects surfaced by the primary-source headroom audit[^perf-research] and end-to-end inspection:

1. **Five broken links in the dev HMR chain plus an import-map subpath 404**:
   - `DevMiddleware` injects `<script type="module" src="/__vertebra/client/hmr.js"></script>`, but `src/hmr/index.ts` has `"sideEffects": false` and never connects until `initHotReload()` is called; worse, serving `hmr/index.js` at `/__vertebra/client/hmr.js` causes its internal `../chunk-*.js` import to resolve to `/__vertebra/chunk-*.js` (404)[^dev-middleware][^perf-research].
   - `DevMiddleware` sends `http.response.start` with the original `content-length` before injecting the `<script>` tag into `http.response.body`, truncating responses or causing `ERR_CONTENT_LENGTH_MISMATCH`[^dev-middleware].
   - `DevMiddleware` runs a separate in-process Python ASGI WebSocket handler at `/__vertebra/ws` (`handle_ws`, `_ws_clients`, `broadcast_hmr_event`) that never receives Rust bundler/watcher events and conflicts conceptually with `/__vertebra/ws/{topic}`[^dev-middleware].
   - Rust `vertebra-http/src/hmr.rs` discards `POST /__vertebra/hmr/signal` bodies (always broadcasting `types-update` instead of `full-reload` or `css-update`, breaking reloads) and never sends server keepalive pings, causing `HotReloadClient` to close and reconnect every 45 seconds[^http-hmr].
   - `vtb dev` passes `hmr_base_url=None` whenever `scope is None` (all standard non-isolated apps), silencing native watcher signals from `BuildOrchestrator`, and `BuildOrchestrator.dev()` never runs `CodegenWatcher` for Python edits[^cli-dev][^build-orchestrator].
   - `ImportMapGenerator.generate(..., include_client=True)` emits only `@vertebra/client` and `@vertebra/client/`, so `@vertebra/client/react` resolves to `/__vertebra/client/react` instead of `/__vertebra/client/react/index.js`, breaking relative `../chunk-*.js` resolution[^import-map].

2. **`@vertebra/client` size, duplication, and runtime overhead**:
   - `tsup.config.ts` ships unminified ESM (`minify: false`, 97.4 KB) plus `sourcemap: true`, inflating the wheel bundle under `src/py/vertebra/server/_js/bundle/` with `.js.map` files[^ts-tsup][^ts-sync-bundle][^perf-research].
   - `src/acp.ts` (1,627 LOC) and `src/agent/a2ui.ts` (1,021 LOC) are monoliths; `src/csrf.ts`, `src/agent/mcp_protocol.ts`, `src/agent/mcp.ts`, and `src/webmcp.ts` duplicate cross-realm `AbortSignal` detection, abort racing, signal forwarding/combining, and fetch guards; `src/client/types.ts` carries a dead `computeBackoffDelay` re-export[^ts-acp][^ts-a2ui][^ts-csrf][^ts-mcp-proto][^ts-webmcp][^ts-types].
   - Runtime hot paths pay avoidable work: `QueryCache` broadcasts a cache-wide `version` waking all `N` mounted React queries instead of only the changed key (`versionOf(key)`)[^ts-react-cache][^ts-react]; `A2UISurfaceStore` deep-clones the entire data model on every pointer update instead of copy-on-write along the path[^ts-a2ui]; `@Injectable` in `src/angular/index.ts` emits a 4.1 KB decorator helper chunk[^ts-angular]; `src/vue/index.ts` deep-proxies fetched payloads with `ref` instead of `shallowRef`[^ts-vue]; `HttpClient` statically imports `WebSocketClient` even when `subscribe()` is unused[^ts-client]; `src/svelte/index.ts` re-emits object `data` on `loading`/`error` transitions[^ts-svelte]; `SessionStore` eagerly scans all of `localStorage` at import time[^ts-store]; and `ACPClient` chains Promises on every `session/update` even when all handlers are synchronous[^ts-acp].

This chapter depends on `ch01-wire-routing-discovery` for settled ingress routing in `vertebra-http`. All 18 root export groups in `src/ts/vertebra-client/src/index.ts` and all 19 `package.json` `exports` entries remain intact[^ts-index].

## 2. Requirements, Concrete Contracts & Architecture

### Chapter Requirements

| ID | Root Req | Scope | Acceptance Summary |
| --- | --- | --- | --- |
| C7-01 | R-12 | Rust `hmr.rs` unification | `hmr.rs` parses JSON signal payloads (`full-reload`, `css-update`, `update`, `types-update`, empty -> `types-update`), broadcasts `HmrEvent` over `broadcast::Sender<HmrEvent>`, sends periodic JSON `{"type":"ping","timestamp":...}` keepalives (20 s default, configurable for tests), and serves `GET|HEAD /__vertebra/hmr-boot.js` with `Allow: GET, HEAD` and `Cache-Control: no-store`[^http-hmr]. |
| C7-02 | R-12 | `vtb dev` & watcher wiring | `HmrNotifier` sends typed JSON payloads (`notify_types_update`, `notify_reload`, `notify_css_update`, `notify_update`); `cli/dev.py` always passes `hmr_base_url` and `watch_codegen=not no_reload` to `_start_frontend_dev` while guarding isolated frontend launch on `config.has_frontend`; `BuildOrchestrator.dev(watch_codegen=...)` watches CSS with normalized relative POSIX paths, preserves the JS dependency guard around `_resolve_js_deps()`, and runs `CodegenWatcher` via a fresh Python subprocess to emit `types-update` on Python edits[^codegen-watch][^build-orchestrator][^cli-dev]. |
| C7-03 | R-12 | `DevMiddleware` cleanup | Remove `/__vertebra/ws`, `handle_ws`, `_ws_clients`, and `broadcast_hmr_event`; serve external CSP-safe `GET|HEAD /__vertebra/hmr-boot.js` (`Cache-Control: no-store`) calling `initHotReload()` from `/__vertebra/client/hmr/index.js`; buffer uncompressed HTML responses to inject `<script type="module" src="/__vertebra/hmr-boot.js"></script>`, strip `content-length` and `transfer-encoding`, and write exact `content-length`; enforce strict `/__vertebra/client/` path containment; wire `TypeBridge.invalidate()` to `HmrNotifier`[^dev-middleware]. |
| C7-04 | R-12 | Import-map subpath fix | `ImportMapGenerator.generate(..., include_client=True)` maps every subpath in `_CLIENT_SUBPATHS` (`@vertebra/client/react` -> `/__vertebra/client/react/index.js`, etc.) alongside `@vertebra/client/` so relative `../chunk-*.js` imports resolve to `/__vertebra/client/chunk-*.js`[^import-map]. |
| C7-05 | R-13 | Shared abort & JSON-RPC error helpers | Extract `src/internal/abort.ts` and shared `extractJsonRpcErrorObject` in `src/agent/json.ts`; deduplicate `csrf.ts`, `agent/mcp_protocol.ts`, `agent/mcp.ts`, and `webmcp.ts`[^ts-csrf][^ts-mcp-proto][^ts-webmcp]. |
| C7-06 | R-13 | A2UI split & CoW pointer updates | Split `src/agent/a2ui.ts` into `src/agent/a2ui/{types,pointer,store,render}.ts` with thin barrel `src/agent/a2ui.ts`; replace full-model `cloneObjectSafe` in `upsertAtPointer`/`deleteAtPointer` with `O(path_depth)` copy-on-write preserving sibling references[^ts-a2ui]. |
| C7-07 | R-13 | ACP split & sync fast path | Split `src/acp.ts` into `src/acp/{types,parsers,client}.ts` with thin barrel `src/acp.ts` keeping `./dist/acp.js`; dispatch `session/update` synchronously when `pendingNotifications === 0` and all handlers return non-thenables, promoting remaining handlers onto the FIFO queue on the first Promise[^ts-acp]. |
| C7-08 | R-13 | React `versionOf(key)` & stable hooks | Add per-key `QueryCache.versionOf(key)` and `onKeyChange(key, listener)`; update `useQuery` to subscribe per key, track `input` via `useRef`, key memoization on canonical `key` instead of raw `input`, and stabilize `{ data }` and `useMutation` `mutate` + result identities[^ts-react-cache][^ts-react]. |
| C7-09 | R-13 | Lazy WS import, HMR `ServerMessage` & dead re-export | Remove dead `computeBackoffDelay` re-export from `src/client/types.ts`; replace static `WebSocketClient` import in `src/client/client.ts` with lazy `import("../websocket")` inside `HttpClient.subscribe()` coalescing concurrent loads and handling pre-load unsubscribe; add `{ type: "css-update"; path: string; timestamp: number }` to `ServerMessage` and remove stale auto-connect JSDoc in `src/hmr/index.ts`[^ts-client][^ts-types][^ts-hmr]. |
| C7-10 | R-13 | Angular, Vue, Svelte & Store optimizations | Replace `@Injectable` decorator with `Injectable({ providedIn: "root" })(ClientService)` in `src/angular/index.ts`; use `shallowRef` for `data`/`error` in `src/vue/index.ts`; emit Svelte `.data` (and `.error`/`.loading`) via `Object.is`-guarded `selectField` in `src/svelte/index.ts`; make `SessionStore` read `localStorage` lazily per key on `get("user:...")` in `src/store/index.ts`[^ts-angular][^ts-vue][^ts-svelte][^ts-store]. |
| C7-11 | R-13 | Minification, zero wheel sourcemaps & 18 root exports | Set `minify: true` and `sourcemap: false` in `tsup.config.ts`, filter `*.map` in `scripts/sync-bundle.mjs`, rebuild `src/py/vertebra/server/_js/bundle/`, and verify all 18 root barrel export groups in `src/index.ts`, zero `.map` files, zero TC39 decorator runtime literals (`"Symbol.metadata"`, `"Already initialized"`, `"addInitializer"`), direct `Injectable` call in `dist/angular/index.js`, and lazy WS splitting via static import-graph traversal[^ts-tsup][^ts-sync-bundle][^ts-index]. |

### Concrete Contracts & Architecture

1. **Unified Rust HMR Control Plane (`src/rs/vertebra-http/src/hmr.rs`)**:
   - Endpoints guarded by `state.config.dev_mode`:
     - `GET /__vertebra/hmr`: WebSocket upgrade or JSON status `{"ok":true,"event":"vertebra:types-changed","generation":N,"connected_clients":M,"websocket":true}` (`405` with `Allow: GET` on other methods).
     - `POST /__vertebra/hmr/signal`: accepts up to 64 KiB; empty/whitespace body defaults to `HmrEventKind::TypesUpdate`; JSON body `{ type?, event?, path?, reason?, version?, updates? }` maps `"full-reload"` -> `FullReload`, `"css-update"` -> `CssUpdate`, `"update"` -> `Update`, `"types-update"` / `"vertebra:types-changed"` -> `TypesUpdate`, omitted type with non-empty `updates` -> `Update`, omitted type with non-empty `reason`/`path` -> `FullReload`, omitted type otherwise -> `TypesUpdate`; malformed JSON or unknown type returns `400 Bad Request`; non-POST returns `405` with `Allow: POST`.
     - `GET|HEAD /__vertebra/hmr-boot.js`: returns `200 OK`, `Content-Type: application/javascript; charset=utf-8`, `Cache-Control: no-store`, exact `Content-Length`, and body `import { initHotReload } from "/__vertebra/client/hmr/index.js";\ninitHotReload();\n` (empty body on `HEAD`; `405` with `Allow: GET, HEAD` on other methods).
   - Keepalive ping contract: `HmrState` holds `keepalive_interval: Duration` (default `20s`, configurable via `HmrState::with_keepalive_interval(Duration)`). `run_websocket` schedules `tokio::time::interval_at(Instant::now() + interval, interval)` with `MissedTickBehavior::Delay` and emits JSON text frame `{"type":"ping","timestamp":<unix_ms>}` via `ping_payload(unix_timestamp_ms())` matching `HotReloadClient.onMessage`'s 45 s timeout. Lagged receivers receive a `full-reload` event.

2. **Python Dev Middleware, Watcher Wiring & Import Map**:
   - `DevMiddleware` (`src/py/vertebra/framework/dev.py`) removes `handle_ws`, `_ws_clients`, and `broadcast_hmr_event`, forwards all WebSocket scopes to `self.app`, serves `GET|HEAD /__vertebra/hmr-boot.js` (`Cache-Control: no-store`, exact `Content-Length`, empty body on `HEAD`, `405` with `Allow: GET, HEAD` otherwise), and enforces strict `/__vertebra/client/` path containment (rejecting leading `/`/`\` and verifying `resolve().is_relative_to(ts_src_dir)`). For uncompressed non-HEAD/non-204/non-304 `text/html` responses, it buffers all chunks, injects `<script type="module" src="/__vertebra/hmr-boot.js"></script>` before the last closing `</body>` tag (case-insensitive), strips both `content-length` and `transfer-encoding`, and writes `content-length` to the exact byte length. `DevMiddleware.__init__(app, type_bridge, *, hmr_base_url=None, hmr_notifier=None)` notifies Rust `hmr.rs` via `notify_types_update(version=assets.version)` on `TypeBridge.invalidate()`.
   - `HmrNotifier` (`src/py/vertebra/build/codegen/_watch.py`) posts JSON with `Content-Type: application/json` via `notify()`, `notify_types_update(version="")`, `notify_reload(reason="")`, `notify_css_update(path)`, and `notify_update(paths)`. `BuildOrchestrator.dev(*, watch_codegen=True)` includes `"css"` in non-isolated `BundleDevConfig.extensions`, normalizes watched CSS paths to frontend/project-relative POSIX paths before calling `notify_css_update`, preserves the `if self.config.js.dependencies or self.config.js.dev_dependencies:` guard around `_resolve_js_deps()`, and runs `CodegenWatcher` (when `watch_codegen` is `True`) using a fresh Python subprocess so edited `.py` modules re-emit updated schemas and trigger `notify_types_update`. `cli/dev.py` passes `hmr_base_url=f"http://{notify_host}:{port}"` and `watch_codegen=not no_reload` unconditionally to `_start_frontend_dev` and guards isolated static frontend setup (`frontend_prefix` sync start and `VERTEBRA_STATIC_DIR`) on `config.has_frontend`.
   - `ImportMapGenerator.generate(..., include_client=True)` emits `"@vertebra/client"` plus every `"@vertebra/client/<subpath>"` entry from `_CLIENT_SUBPATHS` pointing to `"/__vertebra/client/<js_rel>"` alongside `"@vertebra/client/": "/__vertebra/client/"`.

3. **TypeScript SDK Module Layout & Runtime Contracts (`src/ts/vertebra-client/`)**:
   - **Barrel & entrypoint preservation**: `src/index.ts` preserves all 18 root export groups; `package.json` preserves all 19 `exports` keys; `src/acp.ts` and `src/agent/a2ui.ts` remain thin re-export barrels backed by `src/acp/{types,parsers,client}.ts` and `src/agent/a2ui/{types,pointer,store,render}.ts`.
   - **Shared internal helpers**: `src/internal/abort.ts` centralizes `abortReason`, `assertNotAborted`, `isRequestCompatibleSignal`, `raceWithAbort`, `forwardAbort`, `combineSignals` (short-circuiting already-aborted signals with zero listeners), and `abortableDelay`; `src/agent/json.ts` adds `JsonRpcErrorObject` and `extractJsonRpcErrorObject`.
   - **Per-key React cache**: `QueryCache` tracks monotonic `_version`, `_globalInvalidateVersion`, per-key `keyVersions: Map<string, number>`, and `keyListeners: Map<string, Set<() => void>>`. `versionOf(key)` returns `Math.max(this._globalInvalidateVersion, this.keyVersions.get(key) ?? 0)`. `onKeyChange(key, listener)` subscribes to a single key and cleans up empty sets on unsubscribe. `useQuery` reads the latest `input` through `useRef(input)`.
   - **CoW A2UI updates**: `cowDeleteAtPointer` and `cowUpsertAtPointer` shallow-copy only containers along `segments[0..n-1]`, deep-cloning untrusted incoming values while preserving exact object references for untouched sibling subtrees.
   - **Synchronous ACP path**: `ACPClient.enqueueNotification` dispatches directly when `pendingNotifications === 0` and promotes remaining handlers onto `notificationQueue` only when a handler returns a thenable; `decodeSocketPayload` lazily caches `TextDecoder` on first binary frame to preserve `"sideEffects": false`.
   - **Lazy WS, HMR typing & adapter optimizations**: `HttpClient.subscribe` dynamically loads `import("../websocket")` on first call with promise coalescing and pre-load cancellation; `ServerMessage` in `src/hmr/index.ts` includes `{ type: "css-update"; path: string; timestamp: number }` and removes stale auto-connect JSDoc; `ClientService` uses `Injectable({ providedIn: "root" })(ClientService)`; Vue uses `shallowRef` for `data`/`error`; Svelte wraps `.data`/`.loading`/`.error` in `Object.is`-checked `selectField`; `SessionStore` lazily reads `localStorage.getItem("vtb:" + key)` once per `"user:"` key on `get`.

### Alternatives Considered

#### Crossroad 1: Dev HMR Boot Script & Event Delivery Architecture

| Interface Shape | Module Depth | Locality of Change | Adapter Count | Decision |
| --- | --- | --- | --- | --- |
| **A. Unified Rust `hmr.rs` (`/hmr`, `/hmr/signal`, `/hmr-boot.js`) + `DevMiddleware` external `/__vertebra/hmr-boot.js` & `content-length` recalculation + `HmrNotifier` typed JSON** (`repo:src/rs/vertebra-http/src/hmr.rs::HmrState`, `repo:src/py/vertebra/framework/dev.py::DevMiddleware`) | High: single WebSocket server across embedded, SHM, static SPA, and ASGI dev modes; CSP-safe external boot script with correct chunk base URL | High: HMR protocol lives in `hmr.rs`, injection stays in `dev.py`, watchers post through `HmrNotifier` | 1 (HTTP `POST /__vertebra/hmr/signal` + WS `/__vertebra/hmr`) | **Selected** |
| **B. Auto-connect side-effect inside `src/hmr/index.ts` on import** (`repo:src/ts/vertebra-client/src/hmr/index.ts::initHotReload`, `repo:src/py/vertebra/framework/dev.py::DevMiddleware`) | Low: violates `"sideEffects": false` in `package.json`, breaks tree-shaking of root `@vertebra/client`, and breaks `realtime.test.ts` no-side-effect invariant | Medium: requires exceptions in bundler tree-shaking and still leaves `/__vertebra/client/hmr.js` `../chunk-*.js` path broken | 2 (side-effect module + separate side-effect-free entry) | Rejected: breaks tree-shaking and existing `initHotReload` contract |
| **C. Inline `<script type="module">import { initHotReload } from ...; initHotReload();</script>` injected by `DevMiddleware` + keep Python `/__vertebra/ws`** (`repo:src/py/vertebra/framework/dev.py::DevMiddleware`) | Low: splits HMR across two incompatible WebSockets and fails under strict `script-src 'self'` CSP without nonce plumbing | Low: requires duplicating watcher delivery in Python and Rust | 3 (inline script, Python WS, Rust WS) | Rejected: violates CSP and leaves Python/Rust HMR fragmented |

#### Crossroad 2: `@vertebra/client` Monolith Decomposition & Internal Module Boundaries

| Interface Shape | Module Depth | Locality of Change | Adapter Count | Decision |
| --- | --- | --- | --- | --- |
| **A. Thin entrypoint barrels (`src/acp.ts`, `src/agent/a2ui.ts`) delegating to focused submodules (`src/acp/*`, `src/agent/a2ui/*`) + shared `src/internal/abort.ts` and `src/agent/json.ts`** (`repo:src/ts/vertebra-client/src/acp.ts::ACPClient`, `repo:src/ts/vertebra-client/src/agent/a2ui.ts::A2UISurfaceStore`) | High: keeps every submodule under 400 LOC and eliminates 4 copies of cross-realm abort/fetch logic while keeping `dist/acp.js` and all 18 root exports unchanged | High: `package.json`, `tsup.config.ts`, `src/index.ts`, and `_import_map.py` require zero path churn | 1 (single internal abort/RPC layer shared by CSRF, MCP, WebMCP, ACP) | **Selected** |
| **B. Move `src/acp.ts` to `src/acp/index.ts` and change `package.json` `./acp` target to `./dist/acp/index.js`** (`repo:src/ts/vertebra-client/package.json`, `repo:src/py/vertebra/build/_import_map.py`) | Medium: splits files cleanly but alters published dist layout (`dist/acp.js` -> `dist/acp/index.js`) | Low: forces synchronized edits in `package.json`, `tsup.config.ts`, `_import_map.py`, and `_FALLBACK_CLIENT_SUBPATHS` | 2 (build config + Python subpath fallback table) | Rejected: unnecessary breaking dist-path churn |
| **C. Keep `src/acp.ts` and `src/agent/a2ui.ts` monolithic and patch CoW/sync fast paths in place** (`repo:src/ts/vertebra-client/src/acp.ts`, `repo:src/ts/vertebra-client/src/agent/a2ui.ts`) | Low: leaves 1,627-LOC and 1,021-LOC files mixing wire types, parsers, state stores, and renderers | High: fewer files touched, but leaves duplicated abort/fetch code and high cognitive complexity | 4 (duplicated abort helpers across CSRF, MCP, WebMCP, SSE) | Rejected: misses monolith readability and deduplication requirements |

### Non-Goals

- **No removal of root barrel exports or subpath exports**: All 18 root export groups in `src/ts/vertebra-client/src/index.ts` and all 19 `package.json` `exports` entries stay intact[^ts-index].
- **No changes to `vertebra-bundler` Oxc single-entry transform semantics**: Multi-module bundling continues to use Vite or `export_static_spa`; this chapter fixes HMR signaling, boot loading, and import-map subpath resolution only.
- **No Svelte 5 runes migration**: `@vertebra/client/svelte` remains plain `.ts` `svelte/store`-compatible without rune compiler syntax[^ts-svelte].
- **No repo-wide `from __future__ import annotations` sweep**: Handled by `ch08-annotations-docs-verification` (only touched `src/py/vertebra/framework/dev.py` drops its redundant future import while edited).

### Failure Modes

- **HMR WebSocket keepalive race with initial signal test**: If `run_websocket` fired a ping immediately at `t = 0`, clients expecting the first frame after `POST /__vertebra/hmr/signal` to be the signal event would receive `ping` first. Mitigated by `tokio::time::interval_at(Instant::now() + interval, interval)` so the first ping waits one full interval (20 s default; short interval injected only in keepalive tests)[^http-hmr].
- **Corrupted compressed HTML or truncated streamed HTML in `DevMiddleware`**: Injecting script bytes into gzip/brotli bodies or leaving stale `content-length`/`transfer-encoding` breaks browsers and violates RFC 9112 section 6.3. Mitigated by skipping injection when `content-encoding` is non-identity, method is `HEAD`, or status is `204`/`304`, buffering all `more_body` chunks before replacing the last `</body>`, stripping both `content-length` and `transfer-encoding`, and writing `content-length` to `len(new_body)`[^dev-middleware].
- **Stale React subscriptions after same-key refetch or prefix invalidation**: Missing `keyListeners` during prefix invalidation could leave mounted uncached queries stuck. Mitigated by iterating `entries`, `epochs`, and `keyListeners` keys on prefix `invalidate(pattern)` and updating `keyVersions` on every `notifyKey` and invalidation[^ts-react-cache].
- **Leaked WebSocket listener on pre-load `HttpClient.subscribe()` unsubscribe**: If a caller unsubscribes before `import("../websocket")` settles, attaching the listener anyway would leak a socket subscription. Mitigated by a per-subscription `cancelled` guard checked before calling `ws.subscribe`[^ts-client].
- **Mixed sync/async ordering regression in `ACPClient`**: Dispatching sync handlers inline could reorder updates if a second update arrives while an earlier async handler is still awaited. Mitigated by using the sync fast path only when `pendingNotifications === 0` and promoting remaining handlers onto `notificationQueue` immediately upon encountering a thenable[^ts-acp].
- **A2UI prototype pollution or caller payload aliasing under CoW**: Shallow copying must never accept `__proto__`/`constructor`/`prototype` keys or share references with caller-supplied incoming objects. Mitigated by enforcing `FORBIDDEN_PATH_KEYS` in `decodePointerSegments` and deep-cloning incoming untrusted values at the write leaf while keeping existing untouched sibling subtrees shared[^ts-a2ui].

## 3. Documentation & OKF Knowledge Plan

Deferred to `ch08-annotations-docs-verification` after `ch07` lands and verifies on disk so OKF chapters reflect shipped code:

- `.agents/bundles/knowledge/architecture/frontend/bundler-hmr-and-ssr.md`: update `ImportMapGenerator` explicit subpath mapping, `vtb dev` `hmr_base_url` wiring, and `BuildOrchestrator` `CodegenWatcher` dev loop.
- `.agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md`: update unified Rust `hmr.rs` (`/__vertebra/hmr`, `/__vertebra/hmr/signal`, `/__vertebra/hmr-boot.js`, 20 s keepalive), removal of `DevMiddleware` `/__vertebra/ws`, `QueryCache.versionOf(key)`, lazy `HttpClient.subscribe()`, CoW A2UI, and sync ACP dispatch.
- `.agents/bundles/knowledge/patterns/typescript/client-and-adapter-subpaths.md`: document `minify: true`, `sourcemap: false`, split `src/acp/` and `src/agent/a2ui/` modules, `src/internal/abort.ts`, plain `Injectable(...)(ClientService)`, Vue `shallowRef`, Svelte `selectField`, and lazy `SessionStore` while keeping all 18 root exports.
- `docs/changelog/index.md`: record clean-break removal of `DevMiddleware` `/__vertebra/ws` and `client/types.ts` `computeBackoffDelay` re-export, plus dev HMR and `@vertebra/client` performance improvements.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task ID | Verification Strategy | Canonical Test Targets |
| --- | --- | --- | --- |
| C7-01 (Rust `hmr.rs` events, keepalive, `/hmr-boot.js`) | `"ch07:t01"` | `regression_tdd` | `src/rs/vertebra-http/src/hmr.rs`, `src/rs/vertebra-http/tests/it/hmr.rs` |
| C7-02 (`HmrNotifier`, `BuildOrchestrator`, `vtb dev` wiring) | `"ch07:t02"` | `regression_tdd` | `src/py/tests/unit/build/codegen/test_codegen_watch.py`, `src/py/tests/unit/build/test_orchestrator.py`, `src/py/tests/unit/cli/test_cli_dev.py` |
| C7-03 (`DevMiddleware` `/hmr-boot.js`, `content-length`, remove `/__vertebra/ws`) | `"ch07:t03"` | `regression_tdd` | `src/py/tests/unit/framework/test_dev_middleware.py` |
| C7-04 (`build/_import_map.py` explicit subpath mappings) | `"ch07:t04"` | `regression_tdd` | `src/py/tests/unit/build/test_import_map.py` |
| C7-05 (Shared `internal/abort.ts`, `agent/json.ts`, deduplicate `csrf.ts`) | `"ch07:t05"` | `behavior_tdd` | `src/ts/vertebra-client/tests/csrf.test.ts`, `src/ts/vertebra-client/tests/agent/mcp.test.ts` |
| C7-05 (Deduplicate `agent/mcp_protocol.ts`, `agent/mcp.ts`, `webmcp.ts`) | `"ch07:t06"` | `regression_tdd` | `src/ts/vertebra-client/tests/agent/mcp.test.ts`, `src/ts/vertebra-client/tests/webmcp.jsdom.test.ts` |
| C7-06 (A2UI `types.ts` & CoW `pointer.ts`) | `"ch07:t07"` | `behavior_tdd` | `src/ts/vertebra-client/tests/agent/a2ui.test.ts` |
| C7-06 (A2UI `render.ts`, `store.ts` & thin `a2ui.ts` barrel) | `"ch07:t08"` | `behavior_tdd` | `src/ts/vertebra-client/tests/agent/a2ui.test.ts` |
| C7-07 (ACP `types.ts` & `parsers.ts` extraction) | `"ch07:t09"` | `characterization` | `src/ts/vertebra-client/tests/acp.test.ts` |
| C7-07 (ACP `client.ts` sync fast path & thin `acp.ts` barrel) | `"ch07:t10"` | `behavior_tdd` | `src/ts/vertebra-client/tests/acp.test.ts` |
| C7-08 (Per-key `QueryCache.versionOf(key)` & stable React hooks) | `"ch07:t11"` | `behavior_tdd` | `src/ts/vertebra-client/tests/react.test.ts` |
| C7-09 (Lazy WS import, HMR `ServerMessage` & remove dead re-export) | `"ch07:t12"` | `behavior_tdd` | `src/ts/vertebra-client/tests/realtime.test.ts`, `src/ts/vertebra-client/tests/client.test.ts` |
| C7-10 (Angular plain `Injectable` & Vue `shallowRef`) | `"ch07:t13"` | `behavior_tdd` | `src/ts/vertebra-client/tests/angular.test.ts`, `src/ts/vertebra-client/tests/vue.test.ts` |
| C7-10 (Svelte `.data` identity emit & lazy `SessionStore` `localStorage`) | `"ch07:t14"` | `behavior_tdd` | `src/ts/vertebra-client/tests/svelte.test.ts`, `src/ts/vertebra-client/tests/store.test.ts` |
| C7-11 (Full minification, zero wheel sourcemaps & 18 root exports check) | `"ch07:t15"` | `integration_acceptance` | `src/ts/vertebra-client/tests/client.test.ts` |

## 5. Implementation Plan

- [ ] t16 — Send typed JSON HMR payloads from HmrNotifier and expose CodegenWatcher.is_running (tasks/t16-hmr-notifier-typed-payloads.md)
- [ ] t18 — Send periodic JSON keepalive pings on Rust /__vertebra/hmr WebSocket connections (tasks/t18-rust-hmr-keepalive-pings.md)
- [ ] t19 — Serve GET and HEAD /__vertebra/hmr-boot.js from Rust hmr.rs in dev mode (tasks/t19-rust-hmr-boot-script.md)
### Task Checklist

- [ ] ch07:t01 — Unify Rust `hmr.rs` typed signal events, periodic keepalive pings, and `/__vertebra/hmr-boot.js` (tasks/t01-rust-hmr-events-keepalive-boot.md)
- [ ] ch07:t02 — Expand `HmrNotifier` payloads and wire `vtb dev` and `BuildOrchestrator` watchers (tasks/t02-dev-cli-orchestrator-hmr-wiring.md)
- [ ] ch07:t03 — Fix `DevMiddleware` `/__vertebra/hmr-boot.js`, `content-length` recalculation, and remove `/__vertebra/ws` (tasks/t03-dev-middleware-boot-content-length.md)
- [ ] ch07:t04 — Fix `build/_import_map.py` explicit `@vertebra/client/*` subpath mappings (tasks/t04-import-map-subpath-resolution.md)
- [ ] ch07:t05 — Extract `internal/abort.ts` and shared `agent/json.ts` RPC error helper and deduplicate `csrf.ts` (tasks/t05-ts-shared-abort-jsonrpc-csrf.md)
- [ ] ch07:t06 — Deduplicate abort and JSON-RPC error helpers across `agent/mcp_protocol.ts`, `agent/mcp.ts`, and `webmcp.ts` (tasks/t06-ts-dedup-mcp-webmcp.md)
- [ ] ch07:t07 — Extract A2UI types and copy-on-write JSON Pointer mutation module (tasks/t07-ts-a2ui-types-cow-pointer.md)
- [ ] ch07:t08 — Split A2UI store and HTML renderer behind thin `src/agent/a2ui.ts` barrel (tasks/t08-ts-a2ui-store-render-barrel.md)
- [ ] ch07:t09 — Extract ACP wire types, error class, and parsers into `src/acp/{types,parsers}.ts` (tasks/t09-ts-acp-types-parsers.md)
- [ ] ch07:t10 — Move `ACPClient` into `src/acp/client.ts` with synchronous update fast path and shrink `src/acp.ts` to barrel (tasks/t10-ts-acp-client-sync-path.md)
- [ ] ch07:t11 — Ship per-key `QueryCache.versionOf(key)` and stable React hook identities (tasks/t11-ts-react-cache-version-of.md)
- [ ] ch07:t12 — Lazy-import `WebSocketClient` in `HttpClient.subscribe()`, type `css-update` in `ServerMessage`, and remove dead `computeBackoffDelay` re-export (tasks/t12-ts-lazy-ws-and-types-cleanup.md)
- [ ] ch07:t13 — Switch Angular `ClientService` to plain `Injectable(...)(ClientService)` and Vue composables to `shallowRef` (tasks/t13-ts-angular-injectable-vue-shallowref.md)
- [ ] ch07:t14 — Add Svelte `.data` identity emit and lazy `SessionStore` `localStorage` reads (tasks/t14-ts-svelte-identity-lazy-store.md)
- [ ] ch07:t15 — Enable full `tsup` minification without wheel sourcemaps and verify all 18 root exports and synced bundle (tasks/t15-ts-minify-bundle-and-exports-check.md)

### Execution Order

1. **Step 1 (Parallel, separate files and tests)**: `ch07:t01`, `ch07:t02`, `ch07:t04`, `ch07:t05`, `ch07:t11`, `ch07:t12`, `ch07:t13`, and `ch07:t14` run independently with zero shared files or tests.
2. **Step 2 (Parallel after `t02` and `t05`)**: `ch07:t03` (after `t02`), plus `ch07:t06`, `ch07:t07`, and `ch07:t09` (after `t05`) run concurrently on separate files.
3. **Step 3 (Parallel after `t07` and `t09`)**: `ch07:t08` (after `t07`) and `ch07:t10` (after `t09`) complete the A2UI and ACP module splits.
4. **Step 4 (Final build & bundle verification)**: `ch07:t15` (after `t03`, `t04`, `t06`, `t08`, `t10`, `t11`, `t12`, `t13`, `t14` so `make ts-build` never races against `t03`/`t04` tests reading `src/py/vertebra/server/_js/bundle/`) enables `minify: true` and `sourcemap: false`, rebuilds and syncs `src/py/vertebra/server/_js/bundle/`, and verifies all 18 root exports and bundle outputs.

### Quiet Verification Commands

```bash
# Rust HMR check (t01)
cargo fmt --manifest-path src/rs/Cargo.toml --all -- --check
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http --all-targets -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http hmr -q

# Python dev HMR and import-map checks (t02, t03, t04)
uv run --no-sync ruff check src/py/vertebra/framework/dev.py src/py/vertebra/build/_import_map.py src/py/vertebra/build/_orchestrator.py src/py/vertebra/build/codegen/_watch.py src/py/vertebra/cli/dev.py
uv run --no-sync ruff format --check src/py/vertebra/framework/dev.py src/py/vertebra/build/_import_map.py src/py/vertebra/build/_orchestrator.py src/py/vertebra/build/codegen/_watch.py src/py/vertebra/cli/dev.py
uv run --no-sync mypy src/py/vertebra/framework/dev.py src/py/vertebra/build/_import_map.py src/py/vertebra/build/_orchestrator.py src/py/vertebra/build/codegen/_watch.py src/py/vertebra/cli/dev.py
uv run --no-sync pytest src/py/tests/unit/framework/test_dev_middleware.py src/py/tests/unit/build/test_import_map.py src/py/tests/unit/build/codegen/test_codegen_watch.py src/py/tests/unit/build/test_orchestrator.py src/py/tests/unit/cli/test_cli_dev.py -q --tb=short

# TypeScript SDK lint, typecheck, test, and wheel bundle sync (t05-t15)
make lint-ts && make ts-test && make ts-build
```

## 6. Current State & Remaining Plan Snapshot

- **Chapter State**: `status: stable`, `state: planned`, `planning_status: complete`, `plan_revision: 2`, anchored at commit `ac9f8e6`.
- **Completed Tasks**: None (`0 / 15`).
- **Ready Tasks**: `ch07:t01`, `ch07:t02`, `ch07:t04`, `ch07:t05`, `ch07:t11`, `ch07:t12`, `ch07:t13`, `ch07:t14` (once `ch01-wire-routing-discovery` completes).
- **Remaining Work**: Execute all 15 tasks across four dependency steps, confirm `make lint-ts && make ts-test && make ts-build` alongside Rust `hmr` and Python dev/import-map suites, then hand off to `ch08-annotations-docs-verification`.
