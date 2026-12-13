---
type: Task
id: "ch07:t10"
chapter_id: ch07-frontend-hmr-and-ts-sdk
title: "Move ACPClient into src/acp/client.ts with synchronous update fast path and shrink src/acp.ts to barrel"
description: "Extract ACPClient into src/acp/client.ts with a zero-Promise synchronous notification fast path that promotes to FIFO async queuing only when a handler returns a thenable, and rewrite src/acp.ts into a thin barrel preserving all 54 ACP exports."
worksheet_format: full
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch07:t09"
read_set:
  - "src/ts/vertebra-client/src/acp.ts:810-1295"
  - "src/ts/vertebra-client/src/acp.ts:1296-1627"
  - "src/ts/vertebra-client/src/index.ts:1-56"
  - "src/ts/vertebra-client/tests/acp.test.ts:170-270"
  - "src/ts/vertebra-client/tests/acp.test.ts:395-435"
  - "src/ts/vertebra-client/tests/acp.test.ts:705-740"
files:
  - src/ts/vertebra-client/src/acp/client.ts
  - src/ts/vertebra-client/src/acp.ts
tests:
  - src/ts/vertebra-client/tests/acp.test.ts
estimated_loc: 245
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: c53f4172
sources:
  - id: ts-acp
    resource: "repo:src/ts/vertebra-client/src/acp.ts::ACPClient"
    title: "ACPClient WebSocket transport and notification queue"
  - id: ts-index
    resource: "repo:src/ts/vertebra-client/src/index.ts"
    title: "Root barrel re-exporting all ACP symbols"
tags:
  - typescript
  - acp
  - performance
  - refactoring
---

# Task ch07:t10 — Move `ACPClient` into `src/acp/client.ts` with synchronous update fast path and shrink `src/acp.ts` to barrel

## Objective & Scope Boundary

Complete the split of `src/ts/vertebra-client/src/acp.ts`[^ts-acp] and eliminate per-chunk Promise/microtask allocations on synchronous ACP `session/update` streaming:

1. Move `ACPClient` into `src/ts/vertebra-client/src/acp/client.ts`, importing types from `./types`, parsers from `./parsers`, and `rpcObject` from `../agent/json`.
2. Add the **synchronous ACP notification fast path** inside `enqueueNotification` / `dispatchSessionUpdate`: when `this.pendingNotifications === 0`, invoke synchronous `onUpdate` handlers inline without allocating Promises or chaining `this.notificationQueue`, promoting remaining handlers onto `this.notificationQueue` only if a handler returns a thenable (`PromiseLike<void>`).
3. Rewrite `src/ts/vertebra-client/src/acp.ts` into a thin (~60-line) barrel re-exporting every single symbol exported by `src/ts/vertebra-client/src/index.ts:1-55`[^ts-index], keeping `package.json` `./acp` (`./dist/acp.js`) and `tsup.config.ts` (`src/acp.ts`) unchanged.

## Bounded Read Manifest

- `src/ts/vertebra-client/src/acp/types.ts:1-120` — ACP constants, wire types, `ACPClientError`, and `PendingRequest`.
- `src/ts/vertebra-client/src/acp/parsers.ts:1-120` — ACP parsers and error extraction helpers.
- `src/ts/vertebra-client/src/acp.ts:810-1295` — `ACPClient` fields, lifecycle, public RPC methods, and WebSocket open/close handlers.
- `src/ts/vertebra-client/src/acp.ts:1296-1627` — `sendRequest`, `handleRawMessage`, `handleInboundResponse`, `enqueueNotification`, `dispatchSessionUpdate`, and `handleServerRequest`.
- `src/ts/vertebra-client/src/index.ts:1-56` — exact list of 54 ACP root re-exports to preserve.
- `src/ts/vertebra-client/tests/acp.test.ts:170-270`, `395-435`, and `705-740` — async FIFO ordering, `loadSession` replay, and `onUpdate` unsubscribe tests.

## Symbol & Signature Contracts

1. **`src/ts/vertebra-client/src/acp/client.ts`**:
   - Export `ACPClient` with identical constructor overloads, getters, and public methods (`onUpdate`, `setPermissionHandler`, `connect`, `close`, `initialize`, `authenticate`, `authStatus`, `newSession`, `loadSession`, `resumeSession`, `listSessions`, `forkSession`, `closeSession`, `prompt`, `cancel`, `setMode`, `setConfigOption`).
   - Add helper `isPromiseLike(value: unknown): value is PromiseLike<void>`:
     ```ts
     function isPromiseLike(value: unknown): value is PromiseLike<void> {
       return value !== null && (typeof value === "object" || typeof value === "function") && typeof (value as { then?: unknown }).then === "function";
     }
     ```
   - Add helper `collectUpdateHandlers(sessionId: string): ACPUpdateHandler[]` that avoids allocations when both sets are empty (returns `[]`), snapshots only non-empty sets so an `onUpdate` handler calling its own unsubscribe closure during dispatch cannot break iteration.
   - Replace unconditional Promise chaining in `enqueueNotification(method, params)`:
     - Return early if `method !== "session/update"`; parse `sessionId` and `update`; return early if `!update`.
     - If `this.pendingNotifications > 0`:
       - Increment `this.pendingNotifications += 1`.
       - Chain `this.notificationQueue = this.notificationQueue.then(() => this.dispatchSessionUpdateAsync(sessionId, update, 0)).finally(() => { this.pendingNotifications = Math.max(0, this.pendingNotifications - 1); });`.
       - Return.
     - Otherwise (`this.pendingNotifications === 0`, synchronous fast path):
       - Collect `handlers = this.collectUpdateHandlers(sessionId)`. If `handlers.length === 0`, return immediately (zero allocations, zero Promises).
       - Loop `for (let i = 0; i < handlers.length; i += 1)`:
         - Read `const handler = handlers[i]; if (!handler) continue;`.
         - Invoke inside `try`: `const outcome = handler(update, sessionId);`.
         - On sync `catch (error)`: call `this.reportUpdateHandlerError(error)` and continue to the next handler.
         - If `isPromiseLike(outcome)`:
           - Promote to async FIFO queue immediately:
             ```ts
             this.pendingNotifications += 1;
             this.notificationQueue = Promise.resolve(outcome)
               .catch((error: unknown) => {
                 this.reportUpdateHandlerError(error);
               })
               .then(() => this.runRemainingHandlersAsync(handlers, i + 1, sessionId, update))
               .finally(() => {
                 this.pendingNotifications = Math.max(0, this.pendingNotifications - 1);
               });
             return;
             ```
   - Implement `runRemainingHandlersAsync(handlers, startIndex, sessionId, update)` and `dispatchSessionUpdateAsync(sessionId, update, startIndex)` reusing `reportUpdateHandlerError(error)` so sync and async paths handle exceptions identically and keep Biome cognitive complexity `<= 25`.
   - Keep `handleInboundResponse` settling synchronously when `this.pendingNotifications === 0` and chaining `void this.notificationQueue.then(settle)` when `this.pendingNotifications > 0`.
2. **`src/ts/vertebra-client/src/acp.ts`**:
   - Re-export `ACPClient` from `./acp/client` and every constant, type, interface, and `ACPClientError` from `./acp/types`.

## Edge Cases & Error Semantics

- When all registered global and session `onUpdate` handlers return `void`, `simulateMessage` delivers every update synchronously before `simulateMessage` returns, `pendingNotifications` remains `0`, and a subsequent RPC response frame settles immediately without waiting on `notificationQueue`.
- When handler 0 is synchronous and handler 1 returns a Promise, handler 0 runs inline and handler 1 increments `pendingNotifications`. Handler 2 then awaits handler 1, and any later `session/update` or RPC response queues behind it in FIFO order.
- A synchronous throw in handler 0 is reported to `onProtocolError` and never skips handler 1 or leaks out of `onmessage`.
- An async rejection in a promoted handler is caught, reported to `onProtocolError`, and never breaks `notificationQueue` or leaves `pendingNotifications` permanently non-zero.

## Public-Seam Test Blueprint

Expand `src/ts/vertebra-client/tests/acp.test.ts`:

1. Keep all existing ACP handshake, async FIFO ordering, permission, timeout, abort, and error tests passing.
2. Add a synchronous fast-path test: register synchronous global + prompt `onUpdate` handlers, call `ws.simulateMessage` for two `agent_message_chunk` notifications, and assert BOTH updates have already been delivered synchronously BEFORE `await Promise.resolve()` (zero microtask delay).
3. Add a mixed sync-to-async promotion test: register handler 0 (sync), handler 1 (async with deferred Promise), and handler 2 (sync), then dispatch updates A and B followed by the `session/prompt` response. Assert `A:h0` runs synchronously and resolving the deferred finishes `A:h1`, `A:h2`, `B:h0`, `B:h1`, `B:h2` before `promptPromise` resolves.
4. Add a sync handler throw isolation test verifying a throwing sync handler calls `onProtocolError` and still executes the next sync handler without dropping subsequent updates.

## Verification

```bash
bun --cwd src/ts/vertebra-client run lint
bun --cwd src/ts/vertebra-client run typecheck
bun --cwd src/ts/vertebra-client run test -- tests/acp.test.ts
```

## Acceptance Criteria

- `src/ts/vertebra-client/src/acp.ts` is reduced to a thin barrel re-exporting all 54 symbols from `./acp/types` and `./acp/client`.
- Synchronous `onUpdate` handlers execute inline with zero Promise allocations and zero microtask hops when `pendingNotifications === 0`. Async handlers promote remaining callbacks onto `notificationQueue` preserving FIFO ordering.
- `bun run lint`, `bun run typecheck`, and `tests/acp.test.ts` pass with zero errors.

## Notes & Discoveries

- Keeping `src/acp.ts` as the entrypoint barrel guarantees `tsup` still emits `dist/acp.js` and `dist/acp.d.ts`, matching `package.json` `"./acp"` and `build/_import_map.py` `_FALLBACK_CLIENT_SUBPATHS` without breaking dist paths.
