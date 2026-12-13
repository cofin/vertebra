---
type: Task
id: "ch07:t05"
chapter_id: ch07-frontend-hmr-and-ts-sdk
title: "Extract internal/abort.ts and shared agent/json.ts RPC error helper and deduplicate csrf.ts"
description: "Create src/internal/abort.ts for shared cross-realm AbortSignal, abort racing, signal combining, and abortable delay helpers, add extractJsonRpcErrorObject in src/agent/json.ts, and remove duplicate abort helpers from src/csrf.ts."
worksheet_format: full
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/ts/vertebra-client/src/csrf.ts:345-475"
  - "src/ts/vertebra-client/src/agent/json.ts:1-24"
  - "src/ts/vertebra-client/src/agent/mcp_protocol.ts:258-341"
  - "src/ts/vertebra-client/src/webmcp.ts:148-161"
  - "src/ts/vertebra-client/src/webmcp.ts:543-568"
  - "src/ts/vertebra-client/src/agent/mcp.ts:52-87"
  - "src/ts/vertebra-client/tests/csrf.test.ts:1-100"
  - "src/ts/vertebra-client/tests/agent/mcp.test.ts:1-30"
files:
  - src/ts/vertebra-client/src/internal/abort.ts
  - src/ts/vertebra-client/src/agent/json.ts
  - src/ts/vertebra-client/src/csrf.ts
tests:
  - src/ts/vertebra-client/tests/csrf.test.ts
  - src/ts/vertebra-client/tests/agent/mcp.test.ts
estimated_loc: 150
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: c53f4172
sources:
  - id: ts-csrf
    resource: "repo:src/ts/vertebra-client/src/csrf.ts::csrfFetch"
    title: "CSRF fetch wrapper and cross-realm abort handling"
  - id: ts-agent-json
    resource: "repo:src/ts/vertebra-client/src/agent/json.ts::rpcObject"
    title: "Shared agent JSON-RPC object and SSE utilities"
  - id: ts-mcp-proto
    resource: "repo:src/ts/vertebra-client/src/agent/mcp_protocol.ts::isRequestCompatibleSignal"
    title: "Duplicated cross-realm abort helpers in MCP protocol"
tags:
  - typescript
  - deduplication
  - abort-signal
  - json-rpc
  - csrf
---

# Task ch07:t05 — Extract `internal/abort.ts` and shared `agent/json.ts` RPC error helper and deduplicate `csrf.ts`

## Objective & Scope Boundary

Create one shared internal abort utility module `src/ts/vertebra-client/src/internal/abort.ts` and expand `src/ts/vertebra-client/src/agent/json.ts`[^ts-agent-json] with the shared `extractJsonRpcErrorObject` helper so downstream tasks (`ch07:t06`, `ch07:t09`, `ch07:t10`) eliminate all duplicated cross-realm abort and JSON-RPC error parsing boilerplate. In this same task, remove the duplicated `isNativeAbortSignal` and `raceFetchWithAbort` helpers from `src/ts/vertebra-client/src/csrf.ts`[^ts-csrf] so `csrf.ts` imports from `./internal/abort`.

Do not extract single-caller helpers (`fetchWithCrossRealmSignal` stays private in `webmcp.ts`, and `JSON.stringify({ jsonrpc: "2.0", id, method, params })` stays inline in `agent/mcp.ts`). Do not edit `agent/mcp_protocol.ts`, `agent/mcp.ts`, or `webmcp.ts` in this task (those are updated in `ch07:t06`). Keep every function under Biome cognitive complexity `<= 25` with zero `any` types.

## Bounded Read Manifest

- `src/ts/vertebra-client/src/csrf.ts:345-475` — `isNativeAbortSignal`, `raceFetchWithAbort`, and `invokeNativeFetch`.
- `src/ts/vertebra-client/src/agent/json.ts:1-24` — existing `JsonObject`, `rpcObject`, `rpcIdentifier`, `consumeRpcSse`.
- `src/ts/vertebra-client/src/agent/mcp_protocol.ts:258-341` — reference behavior for `abortReason`, `assertNotAborted`, `isRequestCompatibleSignal`, `raceWithAbort`, `mcpTaskDelay`[^ts-mcp-proto].
- `src/ts/vertebra-client/src/webmcp.ts:148-161` and `543-568` — reference behavior for `forwardAbort` and `combineCallSignals`.
- `src/ts/vertebra-client/src/agent/mcp.ts:52-87` — reference behavior for `combinePollSignals` (including early return when either signal is already aborted).
- `src/ts/vertebra-client/tests/csrf.test.ts:1-100` — synthetic cross-realm `AbortSignal` fixture and existing CSRF fetch tests.
- `src/ts/vertebra-client/tests/agent/mcp.test.ts:1-30` — canonical MCP JSON-RPC test suite for `extractJsonRpcErrorObject` coverage.

## Symbol & Signature Contracts

1. **New module `src/ts/vertebra-client/src/internal/abort.ts`**:
   - `export function abortReason(signal: AbortSignal): unknown` — returns `signal.reason ?? new Error("The operation was aborted")`.
   - `export function assertNotAborted(signal?: AbortSignal): void` — throws `abortReason(signal)` when `signal?.aborted` is true.
   - `export function isRequestCompatibleSignal(signal: AbortSignal): boolean` — probes `new Request("http://localhost").signal?.constructor` once, caches it in module-scoped `cachedRequestSignalCtor`, and returns `true` when `Request` is undefined, probe fails, or `signal instanceof cachedRequestSignalCtor`.
   - `export async function raceWithAbort<T>(promise: Promise<T>, signal?: AbortSignal): Promise<T>` — returns `promise` directly when `signal` is undefined; if `signal.aborted`, attaches `.catch(() => undefined)` to suppress unhandled rejection and throws `abortReason(signal)`; otherwise races `promise` against a `{ once: true }` `"abort"` listener and removes the listener in `finally`.
   - `export function forwardAbort(source: AbortSignal, target: AbortController): () => void` — aborts `target` immediately with `abortReason(source)` if `source.aborted`, else attaches `{ once: true }` `"abort"` listener and returns cleanup removing it.
   - `export function combineSignals(primary: AbortSignal, secondary?: AbortSignal): { readonly signal: AbortSignal; readonly cleanup?: () => void }` — returns `{ signal: primary }` when `!secondary`; returns `{ signal: AbortSignal.any([primary, secondary]) }` when `isRequestCompatibleSignal(primary) && isRequestCompatibleSignal(secondary) && typeof AbortSignal !== "undefined" && typeof AbortSignal.any === "function"`; on the cross-realm fallback path, allocates an `AbortController` and checks `if (primary.aborted)` (`controller.abort(abortReason(primary)); return { signal: controller.signal };`) and `if (secondary.aborted)` (`controller.abort(abortReason(secondary)); return { signal: controller.signal };`) BEFORE attaching listeners so zero listeners are registered on the non-aborted signal when either input is already aborted; only when neither signal is aborted yet does it wire `forwardAbort` for both signals and return `{ signal: controller.signal, cleanup }`.
   - `export function abortableDelay(ms: number, signal?: AbortSignal): Promise<void>` — immediately rejects via `assertNotAborted(signal)` if already aborted; resolves after `ms` while removing the `"abort"` listener; cancels `clearTimeout` and rejects with `abortReason(signal)` on abort.
2. **Update `src/ts/vertebra-client/src/agent/json.ts`**:
   - Keep `JsonObject`, `rpcObject`, `rpcIdentifier`, and `consumeRpcSse` unchanged.
   - Add:
     ```ts
     export interface JsonRpcErrorObject {
       readonly code: number;
       readonly message: string;
       readonly data?: unknown;
     }

     export function extractJsonRpcErrorObject(rawError: unknown): JsonRpcErrorObject | null;
     ```
   - `extractJsonRpcErrorObject` validates `rpcObject(rawError) && typeof rawError.code === "number" && Number.isInteger(rawError.code) && typeof rawError.message === "string"`, returning `{ code: rawError.code, message: rawError.message, ...(rawError.data !== undefined ? { data: rawError.data } : {}) }` or `null`.
3. **Update `src/ts/vertebra-client/src/csrf.ts`**:
   - Import `{ abortReason, isRequestCompatibleSignal, raceWithAbort } from "./internal/abort"`.
   - Delete module-local `NativeAbortSignalCtor`, `cachedNativeSignalCtor`, `isNativeAbortSignal`, and `raceFetchWithAbort`.
   - Replace `isNativeAbortSignal(sig)` with `isRequestCompatibleSignal(sig)`, `sig.reason ?? new Error(...)` with `abortReason(sig)`, and `raceFetchWithAbort(...)` with `raceWithAbort(...)` inside `invokeNativeFetch`.

## Edge Cases & Error Semantics

- `raceWithAbort` must suppress unhandled rejections on `promise` when `signal.aborted` is already `true` before racing.
- `combineSignals` must check compatibility of BOTH `primary` and `secondary` before calling `AbortSignal.any`, because jsdom/cross-realm signals throw `TypeError` if passed into native `AbortSignal.any`.
- On `combineSignals`' cross-realm fallback path, when either `primary` or `secondary` is already aborted, return `{ signal: controller.signal }` immediately with zero `"abort"` listeners attached to the other signal.
- `abortableDelay(ms, undefined)` works without attaching listeners when `signal` is omitted.
- `csrfFetch` preserves exact behavior for same-realm signals, cross-realm synthetic signals, foreign `Request`/`URL` objects, and custom `fetch` mocks.

## Public-Seam Test Blueprint

1. Update `src/ts/vertebra-client/tests/csrf.test.ts`:
   - Keep all existing `csrfFetch` / `isTrustedOrigin` / synthetic cross-realm signal tests passing untouched.
   - Add focused unit tests exercising `internal/abort.ts`: `combineSignals` with synthetic cross-realm signals (verifying listener cleanup and zero listeners attached when either `primary` or `secondary` is already aborted) and `abortableDelay` abort cleanup.
2. Update `src/ts/vertebra-client/tests/agent/mcp.test.ts`:
   - Add focused unit tests for `extractJsonRpcErrorObject` from `../../src/agent/json` covering valid error objects (with and without `data`), non-integer `code`, missing `message`, and non-object inputs.

## Verification

```bash
bun --cwd src/ts/vertebra-client run lint
bun --cwd src/ts/vertebra-client run typecheck
bun --cwd src/ts/vertebra-client run test -- tests/csrf.test.ts tests/agent/mcp.test.ts
```

## Acceptance Criteria

- `src/ts/vertebra-client/src/internal/abort.ts` exports all seven shared abort helpers cleanly under `strict` TypeScript and Biome, with `combineSignals` attaching zero listeners when either input signal is already aborted.
- `src/ts/vertebra-client/src/agent/json.ts` exports `JsonRpcErrorObject` and `extractJsonRpcErrorObject`.
- `src/ts/vertebra-client/src/csrf.ts` contains zero local copies of `isNativeAbortSignal` or `raceFetchWithAbort`.
- `bun run lint`, `bun run typecheck`, `tests/csrf.test.ts`, and `tests/agent/mcp.test.ts` pass with zero errors.

## Notes & Discoveries

- `src/ts/vertebra-client/tests/csrf.test.ts:15-82` already defines `createSyntheticAbortController()` with `activeListeners()`, making it straightforward to assert zero listener leaks across `raceWithAbort`, `combineSignals`, and `abortableDelay`.

Share deterministic abort fixtures in tests/helpers.ts.
