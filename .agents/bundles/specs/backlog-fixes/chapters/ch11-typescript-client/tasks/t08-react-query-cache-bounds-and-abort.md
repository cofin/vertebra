---
type: Task
id: "ch11:t08"
chapter_id: ch11-typescript-client
title: "Bound React QueryCache eviction and add AbortSignal/lifecycle cleanup in React hooks (#537)"
description: "Add bounded LRU/FIFO eviction and circular-safe canonicalize to QueryCache, avoid Suspense rejection loops, close ClientProvider HttpClient on cleanup, and forward AbortSignal and ClientCallOptions in useQuery/useMutation."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/ts/vertebra-client/src/react/cache.ts:8-174"
  - "src/ts/vertebra-client/src/react/index.tsx:13-123"
  - "src/ts/vertebra-client/tests/react.test.ts:214-223"
files:
  - src/ts/vertebra-client/src/react/cache.ts
  - src/ts/vertebra-client/src/react/index.tsx
tests:
  - src/ts/vertebra-client/tests/react.test.ts
estimated_loc: 170
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: react-cache
    resource: repo:src/ts/vertebra-client/src/react/cache.ts::QueryCache
    title: "React QueryCache and canonical key serializer"
  - id: react-hooks
    resource: repo:src/ts/vertebra-client/src/react/index.tsx::useQuery
    title: "React ClientProvider, useQuery, and useMutation hooks"
tags:
  - typescript
  - react
  - cache
  - abort-signal
completed_at: 2026-12-16T15:12:41Z
blocked_reason: null
---

# Task ch11:t08 — Bound React QueryCache eviction and add AbortSignal/lifecycle cleanup in React hooks (#537)

## Objective & Scope Boundary

Fix the React `QueryCache` and hook gaps in GitHub issue `#537` across `react/cache.ts` and `react/index.tsx`, verified in `tests/react.test.ts`. Do not touch `client/` or other framework adapters.

## Bounded Read Manifest

- `src/ts/vertebra-client/src/react/cache.ts:8-174` (`canonicalize`, `QueryCache.getOrCreate`, `set`, `invalidate`)
- `src/ts/vertebra-client/src/react/index.tsx:13-123` (`ClientProvider`, `useQuery`, `useMutation`)
- `src/ts/vertebra-client/tests/react.test.ts:214-223` (`vi.mock("react", ...)` harness requiring `useEffect`)

## Contracts & Edge Cases

- **`QueryCache` bounds & circular keys (`react/cache.ts`)**: Add `constructor(options?: { maxEntries?: number })` (defaulting to `500`) to `QueryCache`. Evict oldest unused entries when inserting beyond `maxEntries` (cleaning up `entries`, `epochs`, and `keyVersions` only for keys with no active `keyListeners` or falling back to oldest entry). Make `canonicalize` cycle-safe via a `WeakSet<object>` and serialize `Map`/`Set` in canonical sorted order (`Object.fromEntries` / sorted array) instead of collapsing them to `{}`. Retain failed promises briefly (`settledError` or short error-entry until next `invalidate(key)`) or track rejection in `CacheEntry` so Suspense does not enter an infinite synchronous refetch loop when a fetcher rejects.
- **`ClientProvider` & hooks (`react/index.tsx`)**: Stabilize `ClientProvider` against inline `config` literals (using serialized structural key or ref) and call `client.close?.()` inside a `useEffect` cleanup when replaced or unmounted. In `useQuery`, accept `ClientCallOptions` (`headers`, `timeout`, `signal`, `requireBearer`, `retry`, `retryUnauthorized`), stop mutating `inputRef.current` during render (pass `input` via `useEffect`/keyed fetcher closure), and wire an `AbortController` linked to `options.signal` so unmount or key change aborts in-flight requests (`getOrCreate` accepts `(signal) => ...` or `useQuery` cancels pending fetches). In `useMutation`, accept `options?: { invalidatePattern?: string | false; onSuccess?: (data: TOutput) => void; onError?: (err: Error) => void } & ClientCallOptions`, expose `data` and `reset()`, and guard state updates against unmount.

## Test Matrix

- Extend the `vi.mock("react", ...)` harness in `src/ts/vertebra-client/tests/react.test.ts:214-223` with `useEffect` support and add unit tests verifying:
  - `QueryCache` evicts oldest entries when `maxEntries` is exceeded, handles circular objects and `Map`/`Set` in `stableKey`, and does not infinitely re-invoke a rejecting fetcher.
  - `useQuery` forwards `ClientCallOptions` and `AbortSignal` and aborts on unmount/re-render cleanup.
  - `useMutation` exposes `data`/`reset()`, honors `invalidatePattern: false`, and calls `onSuccess`/`onError`.

## Verification

```bash
cd src/ts/vertebra-client && bun run lint && bun run typecheck && NODE_OPTIONS="--localstorage-file=${TMPDIR:-/tmp}/vertebra-vitest-localstorage" bunx vitest run tests/react.test.ts
```

## Acceptance Criteria

- React `QueryCache` and hook criteria from issue `#537` pass in `tests/react.test.ts`.
- `bun run lint` and `bun run typecheck` pass with zero errors.
