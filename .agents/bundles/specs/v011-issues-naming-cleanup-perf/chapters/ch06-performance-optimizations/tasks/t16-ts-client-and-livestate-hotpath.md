---
type: Task
id: "ch06-performance-optimizations:t16"
chapter_id: ch06-performance-optimizations
title: "Optimize TypeScript HttpClient requests, batch LiveStateClient clones, and sync JS bundle"
description: "Precompute normalized default headers in HttpClient, keep baseURL parsing lazy, use a discriminated PreparedRequest union, skip redundant allocations, fix LiveStateClient snapshot/delta batching, and sync the JS bundle."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/ts/vertebra-client/src/client/client.ts:10-58"
  - "src/ts/vertebra-client/src/client/client.ts:137-292"
  - "src/ts/vertebra-client/src/client/client.ts:293-318"
  - "src/ts/vertebra-client/src/client/client.ts:367-405"
  - "src/ts/vertebra-client/src/live/index.ts:283-348"
  - "src/ts/vertebra-client/src/live/index.ts:392-453"
  - "src/ts/vertebra-client/tests/client.test.ts:1-120"
  - "src/ts/vertebra-client/tests/live.test.ts:1-120"
files:
  - src/ts/vertebra-client/src/client/client.ts
  - src/ts/vertebra-client/src/live/index.ts
tests:
  - src/ts/vertebra-client/tests/client.test.ts
  - src/ts/vertebra-client/tests/live.test.ts
estimated_loc: 175
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-ts-client
    resource: src/ts/vertebra-client/src/client/client.ts
    title: "TypeScript HttpClient request builder and transport"
  - id: src-ts-live
    resource: src/ts/vertebra-client/src/live/index.ts
    title: "TypeScript LiveStateClient reactive state synchronization"
tags:
  - performance
  - typescript
  - client
  - live-state
  - bundle-sync
completed_at: 2026-12-10T01:02:16Z
blocked_reason: null
---

# Task t16: Optimize TypeScript `HttpClient` Requests, Batch `LiveStateClient` Clones, and Sync JS Bundle

## Objective & Scope Boundary

Reduce per-request object allocations in `HttpClient` [^src-ts-client] and batch multi-field state clones in `LiveStateClient` [^src-ts-live] (`perf-14`, `REQ-17`), then rebuild and sync `src/py/vertebra/server/_js/bundle/` with `make ts-build`. Preserve 100% of observable header precedence, lazy `baseURL` parsing, auth-target origin validation, and `LiveStateClient` LWW/sync semantics. Do not edit `webmcp.ts` or `csrf.ts` (owned by `ch04`).

## Bounded Read Manifest

- `src/ts/vertebra-client/src/client/client.ts:10-58`, `137-292`: Inspect `PreparedRequest`, `HttpClient` constructor, `base`, `verifyAuthTarget`, `prepareRequest`, `executeAttempt`, and `replayUnauthorized`.
- `src/ts/vertebra-client/src/client/client.ts:293-318`, `367-405`: Inspect `buildUrl`, `joinUrl`, `interpolatePathAndQuery`, and `extractRemainingBody`.
- `src/ts/vertebra-client/src/live/index.ts:283-348`, `392-453`: Inspect `mutate`, `applyServerDelta`, `applyBatchPatch`, and `applyServerSnapshot`.
- `src/ts/vertebra-client/tests/client.test.ts:1-120` and `src/ts/vertebra-client/tests/live.test.ts:1-120`: Inspect existing `HttpClient` and `LiveStateClient` test assertions.

## Symbol & Signature Contracts

Update `src/ts/vertebra-client/src/client/client.ts` [^src-ts-client]:

- Precompute in `HttpClient` constructor without eager URL parsing:
  - Build `private readonly defaultHeaders: Readonly<Record<string, string>>` via helper `buildNormalizedHeaders(config.headers)` that copies each header under `key.toLowerCase()` and sets `"content-type": "application/json"` and `"accept": "application/json"` last. This matches `new Headers(...)` case-insensitive deduplication and keeps `"content-type"` and `"accept"` authoritative.
  - Set `private readonly defaultHasAuth: boolean = Object.hasOwn(this.defaultHeaders, "authorization")`.
  - Set `private readonly isAbsoluteBase: boolean = this.config.baseURL.startsWith("http://") || this.config.baseURL.startsWith("https://")` using a pure string check. Keep `this.parsedBase` initialization lazy inside `base()` so invalid `baseURL` strings never throw during unauthenticated construction.
- Refine `PreparedRequest` into a strict discriminated union so `tsc --noEmit` narrows `reqHeaders` cleanly without casts:
  - `type PreparedRequest = (BasePreparedRequest & { managedAuth: true; reqHeaders: Headers }) | (BasePreparedRequest & { managedAuth: false; reqHeaders: Readonly<Record<string, string>> })`.
- Optimize `verifyAuthTarget(url: string, bearerProtected: boolean, fullPath?: string): void`:
  - Call `const base = this.base();` first and check `base.protocol`, `base.loopback`, and `base.hasUserInfo`.
  - Add helper `isSimpleOriginPath(path: string): boolean` returning `true` only when `path` starts with `"/"`, does not start with `"//"`, and contains no `"\\"`, `"@"`, `"://"`, whitespace, or control characters before `"?"` or `"#"`.
  - When `this.isAbsoluteBase` is `true` and `fullPath !== undefined && isSimpleOriginPath(fullPath)`, skip `new URL(url, ...)` because `this.config.baseURL + fullPath` shares `base.origin` and has no userinfo. Fall back to `new URL(url, globalThis.location?.href)` for all other paths so security checks stay fail-closed.
- Optimize `prepareRequest`, `executeAttempt`, and `replayUnauthorized`:
  - Check `hasExplicitAuth = this.defaultHasAuth || hasAuthorizationHeader(options.headers)` via a case-insensitive key scan over `options.headers` (only when defined) instead of allocating `new Headers(...)`.
  - When `managedAuth` is `false` and `!options.headers`: reuse `this.defaultHeaders` directly.
  - When `managedAuth` is `false` and `options.headers` is provided: call `mergeNormalizedHeaders(this.defaultHeaders, options.headers)` which clones `{ ...this.defaultHeaders }`, copies each `[k, v]` under `k.toLowerCase()`, and writes `"content-type": "application/json"` and `"accept": "application/json"` last.
  - When `managedAuth` is `true`: construct `new Headers(options.headers ? mergeNormalizedHeaders(this.defaultHeaders, options.headers) : this.defaultHeaders)` so `authHeaders` and `replayUnauthorized` mutate `Headers` safely.
  - In `executeAttempt`: type `fetchAttempt = (headers: HeadersInit) => fetchResponse(...)` (and widen `replayUnauthorized`'s `fetchAttempt` parameter to `(headers: HeadersInit) => Promise<Response>`). Branch on `if (req.managedAuth)` so TypeScript narrows `req.reqHeaders` to `Headers` for `authHeaders`, `headers.has("authorization")`, `headers.get("authorization")`, and `replayUnauthorized`; on the `else` branch call `fetchAttempt(req.reqHeaders)` directly.
- Optimize `buildUrl`, `interpolatePathAndQuery`, and `extractRemainingBody`:
  - Return `{ url, fullPath, bodyInput }` from `buildUrl` so `prepareRequest` forwards `fullPath` to `verifyAuthTarget`.
  - Fast-path when `path.indexOf("{") === -1`:
    - When `isGetOrHead` is `false`, return `{ url: this.joinUrl(path), fullPath: path, bodyInput: input }` with zero `URLSearchParams`, `Set`, `Object.entries`, or body copy.
    - When `isGetOrHead` is `true`, iterate `for (const key in input)` with `Object.hasOwn(input, key)` and allocate `URLSearchParams` lazily on the first non-nullish value.
  - When `path.indexOf("{") >= 0`, lazily allocate `queryParams: URLSearchParams | null = null` and `consumedKeys: Set<string> | null = null`, returning `input` directly from `extractRemainingBody` when `consumedKeys === null`.

Update `src/ts/vertebra-client/src/live/index.ts` [^src-ts-live]:

- Add `batchMutate(updates: Partial<TState>, nowMs?: bigint): StateDeltaMessage[]` on `LiveStateClient`:
  - Iterate `Object.keys(updates)`, advance `this.hlc.tick(nowMs)` per key, record `this.fieldTimestamps`, and send or queue each `FieldSet` delta.
  - Clone `this.state` at most once (`next ??= { ...this.state }`), assign `this.state = next`, and invoke `this.notify()` once when at least one field changed.
- Add `applyServerDeltas(deltas: readonly StateDeltaMessage[]): number` on `LiveStateClient`:
  - Apply `FieldSet`, `ObjectReplace`, `FieldDelete`, and `BatchPatch` frames for `this.stateId` with LWW checks against a single lazy draft `next ??= { ...this.state }`.
  - Support `StateOpcode.SyncResponse`: flush any pending `next` draft onto `this.state` first (`if (next !== null) { this.state = next as TState; next = null; }`), then apply snapshot merging via a shared internal helper `applyServerSnapshotState(delta, false)` that reports `{ accepted, changed }` without notifying mid-batch.
  - After the loop, publish any pending `next` draft, invoke `this.notify()` at most once when `changed` is `true`, and return the count of accepted deltas.
- Optimize `applyServerSnapshot` (backed by `applyServerSnapshotState`):
  - Track `let incomingCloned = false;` when `kept.length > 0` clones `{ ...incoming }` and overlays `kept` fields in place.
  - When `replace` is `true` and `differs` is still `false`, count own keys of `current` with a `for (const key in current)` + `Object.hasOwn` loop instead of allocating `Object.keys(current)`.
  - Inside `if (differs)`, assign `this.state = (replace ? (incomingCloned ? incoming : { ...incoming }) : { ...current, ...incoming }) as TState;` so `kept.length > 0` never clones `incoming` twice and no dead branch exists.

## Edge Cases & Error Semantics

- **Header precedence and case deduplication**: Passing `{ headers: { "Content-Type": "text/plain", "content-type": "text/xml", accept: "text/html", "X-Custom": "2" } }` alongside `config.headers: { "x-custom": "1" }` produces a single lowercase `"x-custom": "2"` with authoritative `"content-type": "application/json"` and `"accept": "application/json"`.
- **Lazy `baseURL` parsing**: Constructing `new HttpClient({ baseURL: "http://[invalid" })` without auth does not throw at construction time; URL validation runs only when `getOrigin()` or `verifyAuthTarget()` calls `base()`.
- **Auth-target security parity**: Paths like `"//evil.example/steal"`, `"/\\evil.example"`, `"https://evil.example/api"`, or `user:pass@host` always hit `new URL` and throw `TypeError("Managed credentials require the configured HTTPS origin or explicit HTTP loopback")`.
- **Case-insensitive `Authorization` header overrides**: Passing `{ headers: { Authorization: "Bearer explicit" } }` or `{ headers: { authorization: "Bearer explicit" } }` disables `managedAuth`, enforces `bearerProtected`, and rejects `requireBearer: true`.
- **Empty or no-op `batchMutate` / `applyServerDeltas`**: Passing `{}` or values matching existing fields via `Object.is` clones zero state objects and invokes zero listeners while still returning local deltas emitted by `batchMutate`.
- **Biome & TypeScript strict checks**: Keep zero `any` types, satisfy `noUncheckedIndexedAccess`, and keep cognitive complexity `<= 25` per function.

## Public-Seam Test Blueprint

Update `src/ts/vertebra-client/tests/client.test.ts`:

- Verify `HttpClient.call` on `POST /items` preserves authoritative `"content-type"` and `"accept"` JSON headers even when `options.headers` supplies differently-cased overrides, deduplicates mixed-case custom headers between `config.headers` and `options.headers`, and respects case-insensitive `Authorization` overrides.
- Verify constructing `new HttpClient({ baseURL: "http://[invalid" })` does not throw eagerly at construction time and throws only when `getOrigin()` or authenticated `verifyAuthTarget()` runs.
- Verify `verifyAuthTarget` rejects cross-origin, protocol-relative (`//evil.example`), backslash, and userinfo URLs while accepting valid loopback and HTTPS paths.
- Verify `GET /items` with query params and `POST /users/{id}` with mixed path and body fields produce identical URLs and request bodies.

Update `src/ts/vertebra-client/tests/live.test.ts`:

- Verify `LiveStateClient.batchMutate` updates 3 fields with a single listener notification and emits 3 monotonic `FieldSet` deltas (or queues all 3 offline).
- Verify `LiveStateClient.applyServerDeltas` applies mixed `FieldSet`, `FieldDelete`, `BatchPatch`, and `SyncResponse` frames with one listener notification, flushes pending draft state before `SyncResponse`, rejects stale LWW timestamps, and returns exact accepted counts.
- Verify `applyServerSnapshot` with `replace=true` and locally modified `kept` fields preserves local writes and notifies once.

## Verification

Rebuild the TypeScript client (updating `dist/` and `src/py/vertebra/server/_js/bundle/`), lint, typecheck, and run Vitest:

```bash
make ts-build
make lint-ts
make ts-test
```

## Acceptance Criteria

- [ ] `HttpClient` precomputes normalized lowercase default headers preserving `"content-type"`/`"accept"` precedence and case-insensitive deduplication, keeps `base()` lazy, narrows `PreparedRequest` cleanly for `tsc --noEmit`, and skips redundant allocations on common paths.
- [ ] `HttpClient.verifyAuthTarget` preserves every origin, scheme, loopback, and userinfo rejection invariant.
- [ ] `LiveStateClient` provides single-clone `batchMutate` and `applyServerDeltas` (including `StateOpcode.SyncResponse`) and avoids double cloning in `applyServerSnapshot`.
- [ ] `make ts-build`, `make lint-ts`, and `make ts-test` pass with zero errors and synced `_js/bundle/` assets.

## Notes & Discoveries

- Remember `make ts-build` copies `src/ts/vertebra-client/dist/` into `src/py/vertebra/server/_js/bundle/`; run it before committing so wheel-bundled assets stay synchronized.

[^src-ts-client]: `src/ts/vertebra-client/src/client/client.ts` — TypeScript HttpClient request builder and transport.
[^src-ts-live]: `src/ts/vertebra-client/src/live/index.ts` — TypeScript LiveStateClient reactive state synchronization.
