---
type: Task
id: "ch07:t12"
chapter_id: ch07-frontend-hmr-and-ts-sdk
title: "Lazy-import WebSocketClient in HttpClient.subscribe(), type css-update in ServerMessage, and remove dead computeBackoffDelay re-export"
description: "Convert HttpClient's static WebSocketClient import into a lazy dynamic import inside subscribe() with promise coalescing and pre-load unsubscribe cancellation, add css-update to HMR ServerMessage and remove stale auto-connect JSDoc in src/hmr/index.ts, and delete the unused computeBackoffDelay re-export from src/client/types.ts."
worksheet_format: full
status: stable
state: in_progress
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/ts/vertebra-client/src/client/client.ts:1-65"
  - "src/ts/vertebra-client/src/client/client.ts:138-152"
  - "src/ts/vertebra-client/src/client/types.ts:1-56"
  - "src/ts/vertebra-client/src/hmr/index.ts:1-25"
  - "src/ts/vertebra-client/src/hmr/index.ts:195-225"
  - "src/ts/vertebra-client/tests/realtime.test.ts:335-425"
  - "src/ts/vertebra-client/tests/client.test.ts:1-35"
  - "src/ts/vertebra-client/tests/client.test.ts:620-655"
files:
  - src/ts/vertebra-client/src/client/client.ts
  - src/ts/vertebra-client/src/client/types.ts
  - src/ts/vertebra-client/src/hmr/index.ts
tests:
  - src/ts/vertebra-client/tests/realtime.test.ts
  - src/ts/vertebra-client/tests/client.test.ts
estimated_loc: 115
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch07
claimed_at: 2026-12-13T05:43:40Z
commit: null
sources:
  - id: ts-client
    resource: "repo:src/ts/vertebra-client/src/client/client.ts::HttpClient"
    title: "HttpClient transport and subscribe method"
  - id: ts-types
    resource: "repo:src/ts/vertebra-client/src/client/types.ts"
    title: "Client configuration types and dead retry re-export"
  - id: ts-hmr
    resource: "repo:src/ts/vertebra-client/src/hmr/index.ts::ServerMessage"
    title: "Browser HMR WebSocket client and ServerMessage union"
tags:
  - typescript
  - tree-shaking
  - websocket
  - hmr
  - dead-code
---

# Task ch07:t12 — Lazy-import `WebSocketClient` in `HttpClient.subscribe()`, type `css-update` in `ServerMessage`, and remove dead `computeBackoffDelay` re-export

## Objective & Scope Boundary

Decouple HTTP-only consumers (including React, Vue, Svelte, Angular, and HTMX adapters) from pulling `WebSocketClient` into their static import graph, complete end-to-end TypeScript HMR message typing, and remove dead re-export boilerplate:

1. Delete line 1 (`export { computeBackoffDelay } from "./retry";`) from `src/ts/vertebra-client/src/client/types.ts`[^ts-types] (`computeBackoffDelay` remains exported from `src/client/retry.ts` and root `src/index.ts`).
2. Replace the static value `import { WebSocketClient } from "../websocket";` in `src/ts/vertebra-client/src/client/client.ts`[^ts-client] with `import type { WebSocketClient } from "../websocket";` and dynamically `import("../websocket")` inside `HttpClient.subscribe()` while keeping `subscribe()`'s synchronous `() => void` return signature.
3. Add `| { type: "css-update"; path: string; timestamp: number }` to `ServerMessage` in `src/ts/vertebra-client/src/hmr/index.ts`[^ts-hmr] so `"css-update"` is typed end-to-end alongside `HotReloadClient.onMessage`, and remove the contradictory top-of-file JSDoc claim that importing `src/hmr/index.ts` as a script tag auto-connects.

## Bounded Read Manifest

- `src/ts/vertebra-client/src/client/client.ts:1-65` — top-level imports, `ws` field, and constructor.
- `src/ts/vertebra-client/src/client/client.ts:138-152` — `HttpClient.subscribe()`.
- `src/ts/vertebra-client/src/client/types.ts:1-56` — dead `computeBackoffDelay` re-export on line 1 and type exports.
- `src/ts/vertebra-client/src/hmr/index.ts:1-25` — stale auto-connect JSDoc comment and `ServerMessage` union.
- `src/ts/vertebra-client/src/hmr/index.ts:195-225` — `HotReloadClient.onMessage` `"css-update"` branch.
- `src/ts/vertebra-client/tests/realtime.test.ts:335-425` — existing `HotReloadClient` and `HttpClient.subscribe` tests.
- `src/ts/vertebra-client/tests/client.test.ts:1-35` and `620-655` — root exports and `computeBackoffDelay` tests.

## Symbol & Signature Contracts

1. **`src/ts/vertebra-client/src/client/types.ts`**:
   - Delete `export { computeBackoffDelay } from "./retry";`.
   - Keep `export type { ClientConfig }`, `export interface ClientCallOptions`, `export interface RetryConfig`, and `export interface RouteResponse<T = unknown>` unchanged.
2. **`src/ts/vertebra-client/src/client/client.ts`**:
   - Replace `import { WebSocketClient } from "../websocket";` with `import type { WebSocketClient } from "../websocket";`.
   - Add field `private wsPromise: Promise<WebSocketClient> | null = null;`.
   - Implement `subscribe<T>(channel: string, callback: (data: T) => void): () => void`:
     - Fast path when `this.ws !== null`:
       `return this.ws.subscribe<T>(channel, (data) => callback(data));`
     - Lazy path when `this.ws === null`:
       - Track `let cancelled = false;` and `let innerUnsubscribe: (() => void) | null = null;`.
       - Coalesce module load onto `this.wsPromise`:
         ```ts
         this.wsPromise ??= import("../websocket")
           .then(({ WebSocketClient: WebSocketClientCtor }) => {
             this.ws ??= new WebSocketClientCtor(this.config.wsURL);
             return this.ws;
           })
           .catch((err: unknown) => {
             this.wsPromise = null;
             throw err;
           });
         ```
       - Chain listener attachment:
         ```ts
         void this.wsPromise.then(
           (ws) => {
             if (cancelled) {
               return;
             }
             innerUnsubscribe = ws.subscribe<T>(channel, (data) => callback(data));
           },
           () => undefined,
         );
         ```
       - Return idempotent unsubscribe closure:
         ```ts
         return () => {
           if (cancelled) {
             return;
           }
           cancelled = true;
           if (innerUnsubscribe !== null) {
             const unsub = innerUnsubscribe;
             innerUnsubscribe = null;
             unsub();
           }
         };
         ```
3. **`src/ts/vertebra-client/src/hmr/index.ts`**:
   - Replace the stale line-9 JSDoc sentence (`When imported as a script tag, auto-connects and exposes window.__vertebra_hmr.`) with accurate wording explaining that importing this module has no side effects and clients connect explicitly via `initHotReload()` (for example via `/__vertebra/hmr-boot.js`).
   - Add `| { type: "css-update"; path: string; timestamp: number }` to `export type ServerMessage`.

## Edge Cases & Error Semantics

- Concurrent `subscribe()` calls before the dynamic `import("../websocket")` resolves must share the single `this.wsPromise` and create exactly one `WebSocketClient` and one underlying `WebSocket` connection.
- Calling the returned unsubscribe function BEFORE `import("../websocket")` settles sets `cancelled = true` so `ws.subscribe(...)` is never called once the import resolves (zero leaked subscriptions or stray subscribe frames).
- Calling the returned unsubscribe function more than once is a safe no-op.
- After the first import resolves and sets `this.ws`, subsequent `subscribe()` calls execute synchronously on the fast path without scheduling a microtask.
- If the dynamic import rejects, `this.wsPromise` resets to `null` so a later retry can succeed, and no unhandled promise rejection escapes.

## Public-Seam Test Blueprint

1. Update `src/ts/vertebra-client/tests/realtime.test.ts`:
   - Make `HttpClient.subscribe delegates to WebSocketClient and unsubscribes when last listener leaves` `async` and await `vi.waitFor(() => expect(MockWebSocket.instances).toHaveLength(1))` before simulating `open` and `message`.
   - Add test verifying calling `unsubscribe()` synchronously right after `client.subscribe()` (before the lazy import microtask settles) prevents attaching any subscription or opening a channel once microtasks flush.
   - Add test verifying a subsequent `client.subscribe()` after `this.ws` is loaded attaches synchronously on the fast path without opening a second socket.
   - Add test verifying `const cssMessage: ServerMessage = { type: "css-update", path: "src/app.css", timestamp: 1 }` compiles against `ServerMessage` and hot-swaps a matching `<link rel="stylesheet" href="/src/app.css">` without calling `window.location.reload()`.
2. Update `src/ts/vertebra-client/tests/client.test.ts`:
   - Verify `rootExports.computeBackoffDelay === computeBackoffDelay` (confirming root export stays intact after removing the dead re-export from `client/types.ts`).

## Verification

```bash
bun --cwd src/ts/vertebra-client run lint
bun --cwd src/ts/vertebra-client run typecheck
bun --cwd src/ts/vertebra-client run test -- tests/realtime.test.ts tests/client.test.ts
```

## Acceptance Criteria

- `src/ts/vertebra-client/src/client/types.ts` contains only compile-time TypeScript declarations and no `computeBackoffDelay` re-export.
- `src/ts/vertebra-client/src/client/client.ts` imports `WebSocketClient` only as a type and loads `../websocket` lazily on first `subscribe()` call.
- `src/ts/vertebra-client/src/hmr/index.ts` includes `{ type: "css-update"; path: string; timestamp: number }` in `ServerMessage` and removes the stale auto-connect JSDoc claim.
- Pre-load unsubscribe cancellation, concurrent coalescing, post-load sync subscription, and typed `css-update` hot-swap all pass in `tests/realtime.test.ts`.
- `bun run lint`, `bun run typecheck`, `tests/realtime.test.ts`, and `tests/client.test.ts` pass with zero errors.

## Notes & Discoveries

- `tsup` with `splitting: true` and `treeshake: true` splits `import("../websocket")` into a dynamic chunk, allowing HTTP-only subpath adapters (`@vertebra/client/react`, `@vertebra/client/vue`, `@vertebra/client/svelte`, `@vertebra/client/angular`) to load without executing `WebSocketClient` code.
