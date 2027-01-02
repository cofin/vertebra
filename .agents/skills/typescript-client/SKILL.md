---
name: typescript-client
description: Use when implementing or debugging the @vertebra/client TypeScript SDK, framework adapters (React, Vue, Svelte, Angular, HTMX, Vite), client router, WebMCP bridge, or bundler codegen in js/vertebra-client. Don't use for Python server code or code reviews (use review-typescript-client).
---

<!-- truth: start -->
- **Package**: `js/vertebra-client` (`@vertebra/client`, zero runtime dependencies, `sideEffects: false`, pure ESM + `.d.ts` via `tsup` + `tsc`).
- **Entrypoints**: Root `src/index.ts` exports `HttpClient`, `SseClient`, `WebSocketClient`, `SessionStore`, `LiveStateClient`, `routeUrl`, `registerWebMCPTools` (`WebMCPRegistrationHandle` over `document.modelContext ?? navigator.modelContext`), `ArrowStreamClient`, `WASMClient`, `ORDSClient`/`ORDSError`/`encodeOrdsQbe`, `ApexRegion`, `MCPClient`/`A2AClient`, and typed client errors (`ClientError`, `NetworkError`, `TimeoutError`, `ServerError`, `ValidationError`); 26 subpath exports (27 total with `.`) cover `./csrf`, `./react`, `./vue`, `./svelte`, `./angular`, `./htmx`, `./vite`, `./store`, `./hmr`, `./sse`, `./websocket`, `./live`, `./ords`, `./ords/apex`, `./telemetry`, `./wasm`, `./arrow`, `./router`, `./webmcp`, `./agent`, `./agent/mcp`, `./agent/a2a`, `./agent/a2ui`, `./agent/stream`, `./agent/workflow`, and `./agent/acp` (`TS-01`, `TS-02`).
- **Strictness**: `strict: true` and `noUncheckedIndexedAccess: true` in `tsconfig.json`; validate external JSON payloads before narrowing (`TS-03`).
- **Resilience**: Realtime transports (`WebSocketClient`, `SseClient`) enforce capped exponential backoff with equal jitter (`computeBackoffDelay` returns a delay in `[capped / 2, capped]`), reset attempts only after `stableConnectionMs` of open time, and clean up listeners on `dispose()`/`AbortSignal` (`TS-04`, `TS-05`).
- **Wheel Sync**: `@vertebra/client` ships inside the `vertebra-server` Python wheel under `python/vertebra/server/_js/bundle/` and is served over `/__vertebra/client/*` via `.vertebra/import_map.json` configured from `[tool.vertebra.js]` (`TS-07`).
- **Verify**: `cd js/vertebra-client && bunx biome check . && bun run test && bun run build`
<!-- truth: end -->

# TypeScript Client SDK & Bundler (`typescript-client`)

Implementation guide for `@vertebra/client` (`js/vertebra-client/`), framework adapters, type-safe RPC/router codegen, WebMCP browser tool registration, and Rust bundler integration.

## Architecture & Domain References

- [Bundler and client SDK](../../bundles/knowledge/domains/frontend/bundler-and-client-sdk.md)
- [Bundler HMR and SSR](../../bundles/knowledge/architecture/frontend/bundler-hmr-and-ssr.md)
- [Codegen and Inertia](../../bundles/knowledge/architecture/frontend/codegen-and-inertia.md)
- [Client and adapter subpaths](../../bundles/knowledge/patterns/typescript/client-and-adapter-subpaths.md)
- SDK and bundler reference: [`references/sdk-and-bundler.md`](references/sdk-and-bundler.md)
- Review checklist & suppressions: [`review-typescript-client`](../review-typescript-client/SKILL.md)

## Core Implementation Rules

1. **Subpath Isolation & Tree-Shaking (`TS-01`, `TS-02`, `TS-06`)**:
   - Keep `src/index.ts` free of peer framework imports (`react`, `vue`, `svelte`, `@angular/core`, `vite`).
   - Keep every subpath (`src/csrf.ts`, `src/react/index.tsx`, `src/vue/index.ts`, `src/svelte/index.ts`, `src/angular/index.ts`, `src/htmx/index.ts`, `src/vite/index.ts`, `src/store/index.ts`, `src/hmr/index.ts`, `src/sse.ts`, `src/websocket.ts`, `src/live/index.ts`, `src/ords/index.ts`, `src/ords/apex.ts`, `src/telemetry.ts`, `src/wasm.ts`, `src/arrow.ts`, `src/router.ts`, `src/webmcp.ts`, `src/agent/index.ts`, `src/agent/mcp.ts`, `src/agent/a2a.ts`, `src/agent/a2ui.ts`, `src/agent/stream.ts`, `src/agent/workflow.ts`, `src/agent/acp.ts`) aligned across `package.json` `exports`, `tsup.config.ts` `entry`, and `tsconfig.json`.
   - Avoid module-scope timers, `window` mutations, or `fetch` calls at import time so `sideEffects: false` remains accurate.

2. **Transport Lifecycle & Reconnection (`TS-04`, `TS-05`)**:
   - Every realtime subscription, `EventSource`, `WebSocket`, and `AbortController` must release listeners and timers on `close()`/`dispose()`.
   - Reconnect loops go through `ReconnectScheduler` (`src/internal/reconnect.ts`) and `computeBackoffDelay` (`src/client/retry.ts`): cap the exponential delay first, then apply equal jitter so the delay stays in `[capped / 2, capped]`.
   - Call `opened()` and `closed()` on the scheduler; attempts return to zero only after the connection stays open for `stableConnectionMs` (default 5000 ms).

3. **Codegen & Wheel Bundle Parity (`TS-07`)**:
   - Keep TypeScript interfaces synchronized with Python `TypeExtractor`/`TypeBridge` (`python/vertebra/build/codegen/`) and sync built `dist/` files into `python/vertebra/server/_js/bundle/`.

## Verification

```bash
cd js/vertebra-client && bunx biome check .
cd js/vertebra-client && bun run test
cd js/vertebra-client && bun run build
```
