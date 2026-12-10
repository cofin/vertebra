---
type: Task
id: "ch04-build-pipeline-and-webmcp:t08"
chapter_id: ch04-build-pipeline-and-webmcp
title: "Add MCPCallOptions.meta and fix cross-realm Request and AbortSignal handling in mcp.ts and csrf.ts"
description: "Extend MCPCallOptions with meta, forward _meta in stateless and session modes, and fix cross-realm AbortSignal, Request, and URL handling across mcp_protocol.ts, mcp.ts, sse_events.ts, and csrf.ts."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/ts/vertebra-client/src/agent/mcp_protocol.ts:1-64"
  - "src/ts/vertebra-client/src/agent/mcp_protocol.ts:230-285"
  - "src/ts/vertebra-client/src/agent/mcp.ts:162-225"
  - "src/ts/vertebra-client/src/agent/mcp.ts:273-330"
  - "src/ts/vertebra-client/src/agent/mcp.ts:369-407"
  - "src/ts/vertebra-client/src/agent/mcp.ts:520-530"
  - "src/ts/vertebra-client/src/agent/mcp.ts:581-606"
  - "src/ts/vertebra-client/src/internal/sse_events.ts:21-92"
  - "src/ts/vertebra-client/src/csrf.ts:182-336"
files:
  - src/ts/vertebra-client/src/agent/mcp_protocol.ts
  - src/ts/vertebra-client/src/agent/mcp.ts
  - src/ts/vertebra-client/src/internal/sse_events.ts
  - src/ts/vertebra-client/src/csrf.ts
tests:
  - src/ts/vertebra-client/tests/agent/mcp.test.ts
  - src/ts/vertebra-client/tests/csrf.test.ts
estimated_loc: 195
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-mcp-protocol
    resource: src/ts/vertebra-client/src/agent/mcp_protocol.ts
    title: "MCP protocol types, constants, and JSON-RPC parsing"
  - id: src-mcp-client
    resource: src/ts/vertebra-client/src/agent/mcp.ts
    title: "MCPClient stateless and session transport"
  - id: src-sse-events
    resource: src/ts/vertebra-client/src/internal/sse_events.ts
    title: "WHATWG event-stream reader for fetch responses"
  - id: src-csrf
    resource: src/ts/vertebra-client/src/csrf.ts
    title: "CSRF token discovery and csrfFetch wrapper"
tags:
  - typescript
  - mcp
  - csrf
  - webmcp
completed_at: 2026-12-09T23:02:26Z
blocked_reason: null
---

# Task t08: Add `MCPCallOptions.meta` and Fix Cross-Realm `Request` and `AbortSignal` Handling in `mcp.ts` and `csrf.ts`

## Objective & Scope Boundary

Deliver the `MCPClient` metadata contract and cross-realm `AbortSignal`/`Request`/`URL` foundation for issue `#310`. Target the post-`ch01-naming-sweep` uppercase names (`MCPClient`, `MCPClientError`, `MCPCallOptions`, `MCPClientOptions`). Leave `webmcp.ts`, `index.ts`, `_import_map.py`, and bundle sync for `t09`.

## Bounded Read Manifest

- `src/ts/vertebra-client/src/agent/mcp_protocol.ts:1-64`, `230-285`: Inspect protocol constants, `MCPClientOptions`, `MCPCallOptions`, and `mcpTaskDelay` (`signal.throwIfAborted()` at line 274).
- `src/ts/vertebra-client/src/agent/mcp.ts:162-225`, `273-330`, `369-407`, `520-530`, `581-606`: Inspect `post`, `sendJsonRpc`, `callReady`, `resolveInputs` (lines 391, 393), `callTool`, and `pollTask` (`AbortSignal.any` at line 586).
- `src/ts/vertebra-client/src/internal/sse_events.ts:21-92`: Inspect `readSseEvents` (`signal?.throwIfAborted()` at lines 55, 64, and 67).
- `src/ts/vertebra-client/src/csrf.ts:182-336`: Inspect `parseTargetUrl`, `resolveRequestTargetAndMethod`, `resolveInitialHeaders`, and `csrfFetch`.

## Symbol & Signature Contracts

Update `src/ts/vertebra-client/src/agent/mcp_protocol.ts` [^src-mcp-protocol]:

- Export constants:
  - `export const MCP_CONFIRMATION_REQUIRED_CODE = -32003;`
  - `export const MCP_CONFIRMATION_TOKEN_META_KEY = "vertebra/confirmationToken";`
- Extend `MCPCallOptions`:
  - Add `meta?: JsonObject;`.
- Extend `MCPClientOptions.transport`:
  - `transport?: (req: Request, signal?: AbortSignal) => Promise<Response>;` (one-argument callbacks remain assignable).
- Export internal cross-realm abort helpers for `mcp.ts` and `webmcp.ts` (keep out of `src/index.ts`):
  - `assertNotAborted(signal?: AbortSignal): void` — checks `signal?.aborted` and throws `signal.reason ?? new Error("The operation was aborted")` without requiring `.throwIfAborted()`.
  - `isRequestCompatibleSignal(signal: AbortSignal): boolean` — lazily caches `new Request("http://localhost").signal?.constructor` (returning `true` if `Request` is unavailable) and checks `signal instanceof cachedCtor`.
  - `raceWithAbort<T>(promise: Promise<T>, signal?: AbortSignal): Promise<T>` — settles with `signal.reason ?? new Error("The operation was aborted")` on abort and removes its `"abort"` listener in `finally`.
- In `mcpTaskDelay(ms, signal)` (line 274):
  - Replace `signal.throwIfAborted()` with `assertNotAborted(signal)` and reject on abort with `signal.reason ?? new Error("The operation was aborted")`.

Update `src/ts/vertebra-client/src/internal/sse_events.ts` [^src-sse-events]:

- Add a private `assertSignalNotAborted(signal?: AbortSignal): void` helper (keeping `internal/sse_events.ts` free of upward imports into `../agent/*`).
- Replace all three `signal?.throwIfAborted()` calls in `readSseEvents` (lines 55, 64, and 67) with `assertSignalNotAborted(signal)`.

Update `src/ts/vertebra-client/src/agent/mcp.ts` [^src-mcp-client]:

- In `sendJsonRpc(method, params = {}, options = {})`:
  - Validate `params._meta` before merging: if `params._meta !== undefined && !rpcObject(params._meta)`, throw `new TypeError("MCP metadata must be an object")`.
  - When `options.meta !== undefined`, verify `rpcObject(options.meta)` (else throw `new TypeError("MCP metadata must be an object")`).
  - Merge `options.meta` into validated `params._meta`: `{ ...params, _meta: { ...(params._meta ?? {}), ...options.meta } }` so `_meta` forwards in both stateless and session modes.
  - Keep the `original._meta` check and protocol-reserved `_meta` overrides in `post()` so stateless callers cannot spoof `protocolVersion` or `clientCapabilities`.
- In `post(...)` (line 169) and `resolveInputs(...)` (lines 391, 393):
  - Replace every `signal?.throwIfAborted()` call with `assertNotAborted(signal)`.
  - Compute `const attachSignal = signal !== undefined && isRequestCompatibleSignal(signal);`.
  - Build `new Request(this.endpoint, { method: "POST", redirect: "manual", headers, ...(attachSignal ? { signal } : {}), body })`.
  - Invoke `const responsePromise = this.transport(request, attachSignal ? request.signal : signal);` and wrap with `raceWithAbort` when `!attachSignal && signal !== undefined`.
- In `pollTask(...)` (line 586):
  - When `options.signal` is present and `!isRequestCompatibleSignal(options.signal)`, create a local `AbortController` bridged from both `deadline` and `options.signal` (handling already-aborted states immediately).
  - Wrap the polling loop in `try { ... } finally { ... }` so both `"abort"` listeners detach on every exit instead of leaking.

Update `src/ts/vertebra-client/src/csrf.ts` [^src-csrf] (keep zero-import standalone):

- Add `isUrlLike(value: unknown): value is URL` checking `value instanceof URL` or `[object URL]` tag with string `href` and `protocol`; normalize cross-realm `URL` instances in `parseTargetUrl` via `new URL(target.href)`.
- Add `isRequestLike(value: unknown): value is Request` checking `(typeof Request !== "undefined" && value instanceof Request)` or non-null, non-URL object with string `url`, string `method`, and `"headers" in value`.
- Replace both `input instanceof Request` checks in `resolveRequestTargetAndMethod` and `resolveInitialHeaders` with `isRequestLike(input)`, copying foreign-realm `Headers` via `forEach` or entries when needed.
- Normalize foreign inputs when `fetchImpl === globalThis.fetch`:
  - If `isRequestLike(input)` and not `instanceof globalThis.Request`, invoke `fetchImpl(input.url, normalizedInit)` with merged `method`, `headers`, `signal`, and non-GET/HEAD `body` (passing string/buffer bodies directly or `await input.arrayBuffer()` when `typeof input.arrayBuffer === "function"`).
  - If `isUrlLike(input)` and not `instanceof globalThis.URL`, pass `input.href` as the target URL.
- In `csrfFetch`, handle incompatible `AbortSignal` instances only when `fetchImpl === globalThis.fetch` (keep `requestInit.signal` intact for custom `fetch` implementations):
  - If `signal.aborted` is already `true`, throw `signal.reason ?? new Error("The operation was aborted")` immediately before calling `fetchImpl`.
  - Otherwise omit `signal` from forwarded `RequestInit`, race `fetchImpl(...)` against `signal`'s `"abort"` event, and remove the listener in `finally`.

## Edge Cases & Error Semantics

- Passing non-object `options.meta` or non-object `params._meta` (with or without `options.meta`) throws `TypeError("MCP metadata must be an object")`.
- Passing `meta: { "vertebra/confirmationToken": "tok-1" }` sends `_meta["vertebra/confirmationToken"] === "tok-1"` in both stateless (`2026-07-28`) and session (`2025-11-25`) modes.
- A foreign-realm `Request` or `URL` object preserves its HTTP method, URL, headers, and body in `csrfFetch`, normalizing to `input.url` / `input.href` against native `globalThis.fetch` and injecting CSRF headers only on trusted origins.
- A synthetic non-`instanceof` `AbortSignal` (including one lacking `.throwIfAborted()`) works across `MCPClient`, `readSseEvents`, `mcpTaskDelay`, `pollTask`, and `csrfFetch` without `TypeError`, rejects immediately when pre-aborted, and detaches listeners in `finally`.
- Custom `fetch` implementations passed to `csrfFetch` keep receiving `init.signal` unchanged.
- Biome checks (`noExplicitAny`, `noExcessiveCognitiveComplexity <= 25`, `noConsole`) and strict `tsc` (`tsconfig.json` and `tsconfig.test.json`) remain clean.

## Public-Seam Test Blueprint

- `src/ts/vertebra-client/tests/agent/mcp.test.ts`:
  - Add tests verifying `MCPClient.callTool(..., { meta: { "vertebra/confirmationToken": "tok-1" } })` transmits `_meta["vertebra/confirmationToken"]` in both stateless and session modes while preserving protocol `_meta` keys.
  - Add tests rejecting non-object `options.meta` and malformed non-object `params._meta` (with and without `options.meta`) with `TypeError("MCP metadata must be an object")`.
  - Add tests passing a synthetic non-`instanceof` `AbortSignal` (backed by `EventTarget` without `.throwIfAborted()`) into `MCPClient.callTool`, `parseMcpJsonRpcResponse` over `text/event-stream`, `resolveInputs`, and `pollTask`, verifying zero `TypeError`, proper abort rejection, and listener cleanup.
- `src/ts/vertebra-client/tests/csrf.test.ts`:
  - Add tests passing a foreign `Request`-like object (not `instanceof globalThis.Request`) and a foreign `URL`-like object into `csrfFetch`, verifying native-mode URL/method/header/body normalization, `x-csrf-token` injection on trusted origins, and zero cross-origin leakage.
  - Add tests passing a synthetic non-`instanceof` `AbortSignal` to `csrfFetch`, verifying immediate rejection when pre-aborted (zero `fetchImpl` calls), in-flight abort propagation, and preserved `init.signal` on custom `fetch`.

## Verification

```bash
cd src/ts/vertebra-client && bun run lint && bun run typecheck
make ts-test
```

## Acceptance Criteria

- [ ] `MCPCallOptions` exposes `meta?: JsonObject` and `MCPClient.sendJsonRpc` / `callTool` forward `_meta` in both stateless and session modes.
- [ ] `MCPClient` and `csrfFetch` handle cross-realm `AbortSignal`, `Request`, and `URL` objects without `instanceof` or `new Request` `TypeError` failures.
- [ ] `bun run lint`, `bun run typecheck`, and `make ts-test` pass with zero errors.

## Notes & Discoveries

Keep `src/ts/vertebra-client/src/csrf.ts` free of imports from `./agent/*` so `@vertebra/client/csrf` remains standalone and tree-shakable.

[^src-mcp-protocol]: `src/ts/vertebra-client/src/agent/mcp_protocol.ts` — MCP protocol types, constants, and JSON-RPC parsing.
[^src-mcp-client]: `src/ts/vertebra-client/src/agent/mcp.ts` — MCPClient stateless and session transport.
[^src-sse-events]: `src/ts/vertebra-client/src/internal/sse_events.ts` — WHATWG event-stream reader for fetch responses.
[^src-csrf]: `src/ts/vertebra-client/src/csrf.ts` — CSRF token discovery and csrfFetch wrapper.
