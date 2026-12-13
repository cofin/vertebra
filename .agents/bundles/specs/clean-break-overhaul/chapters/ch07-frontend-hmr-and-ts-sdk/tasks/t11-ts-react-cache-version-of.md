---
type: Task
id: "ch07:t11"
chapter_id: ch07-frontend-hmr-and-ts-sdk
title: "Ship per-key QueryCache.versionOf(key) and stable React hook identities"
description: "Add per-key QueryCache.versionOf(key) and onKeyChange(key, listener) so settled or prefix-invalidated queries wake only subscribers for matching keys, and stabilize useQuery and useMutation callback and result identities."
worksheet_format: full
status: stable
state: in_progress
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/ts/vertebra-client/src/react/cache.ts:1-167"
  - "src/ts/vertebra-client/src/react/index.tsx:1-118"
  - "src/ts/vertebra-client/tests/react.test.ts:1-215"
  - "src/ts/vertebra-client/tests/react.test.ts:216-366"
files:
  - src/ts/vertebra-client/src/react/cache.ts
  - src/ts/vertebra-client/src/react/index.tsx
tests:
  - src/ts/vertebra-client/tests/react.test.ts
estimated_loc: 165
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch07
claimed_at: 2026-12-13T05:43:40Z
commit: null
sources:
  - id: ts-react-cache
    resource: "repo:src/ts/vertebra-client/src/react/cache.ts::QueryCache"
    title: "React Suspense QueryCache"
  - id: ts-react
    resource: "repo:src/ts/vertebra-client/src/react/index.tsx::useQuery"
    title: "React query and mutation hooks"
  - id: perf-research
    resource: "repo:.agents/bundles/specs/clean-break-overhaul/research/performance-headroom_20261211.md"
    title: "Primary-Source Audit: per-key useQuery snapshot lead"
tags:
  - typescript
  - react
  - cache
  - performance
---

# Task ch07:t11 — Ship per-key `QueryCache.versionOf(key)` and stable React hook identities

## Objective & Scope Boundary

Eliminate `O(N)` fan-out re-renders across mounted `useQuery` components and stabilize React hook identities in `src/ts/vertebra-client/src/react/cache.ts`[^ts-react-cache] and `src/ts/vertebra-client/src/react/index.tsx`[^ts-react][^perf-research]:

1. Add per-key versioning (`versionOf(key: string): number`) and per-key subscription (`onKeyChange(key: string, listener: () => void): () => void`) to `QueryCache` while keeping global `version` and `onChange(listener)` working for existing callers.
2. Update `useQuery` to subscribe via `cache.onKeyChange(key, onStoreChange)` and snapshot `cache.versionOf(key)`, compute `key` once before `useSyncExternalStore` so `promise` memoization depends on canonical `key` instead of raw `input` object reference, and memoize `{ data }`.
3. Update `useMutation` to memoize `mutate` via `useCallback` and `{ mutate, loading, error }` via `useMemo`.

## Bounded Read Manifest

- `src/ts/vertebra-client/src/react/cache.ts:1-167` — `QueryCache` epochs, `getOrCreate`, `set`, `invalidate`, `onChange`, and `notify`.
- `src/ts/vertebra-client/src/react/index.tsx:1-118` — `ClientProvider`, `useQuery`, `useMutation`, and `useInvalidateQueries`.
- `src/ts/vertebra-client/tests/react.test.ts:1-215` — `reactRuntime`, `HookInstance`, `useSyncExternalStore` mock, and `vi.mock("react")`.
- `src/ts/vertebra-client/tests/react.test.ts:216-366` — Suspense and cache invalidation test cases.

## Symbol & Signature Contracts

1. **`src/ts/vertebra-client/src/react/cache.ts`**:
   - Add private fields on `QueryCache`:
     - `private keyVersions = new Map<string, number>();`
     - `private keyListeners = new Map<string, Set<() => void>>();`
     - `private _globalInvalidateVersion = 0;`
   - Keep `get version(): number` returning `this._version`.
   - Add `versionOf(key: string): number`:
     - Returns `Math.max(this._globalInvalidateVersion, this.keyVersions.get(key) ?? 0)`.
   - Add `onKeyChange(key: string, listener: () => void): () => void`:
     - Registers `listener` in `this.keyListeners.get(key)` (creating the `Set` if absent).
     - Returned unsubscribe removes `listener` and deletes `key` from `this.keyListeners` when the set becomes empty.
   - Keep `onChange(listener: () => void): () => void` for global observers.
   - Add `private notifyKey(key: string): void`:
     - Increments `this._version += 1`.
     - Sets `this.keyVersions.set(key, this._version)`.
     - Calls all global `this.listeners` and only `this.keyListeners.get(key)` (if any).
   - Update `getOrCreate` `.then(...)` settlement and `set(key, data)` to call `this.notifyKey(key)` instead of `this.notify()`.
   - Update `invalidate(pattern?: string): void`:
     - When `!pattern`:
       - Clear `this.entries` and `this.keyVersions`.
       - Increment `this.baseEpoch += 1` and `this._version += 1`.
       - Set `this._globalInvalidateVersion = this._version`.
       - Invoke all global `this.listeners` and every listener across `this.keyListeners.values()`.
     - When `pattern` is provided:
       - Collect matching keys (`key.startsWith(pattern)`) across `this.entries.keys()`, `this.epochs.keys()`, AND `this.keyListeners.keys()`.
       - Increment `this._version += 1`.
       - For each matching key: delete from `this.entries`, bump `this.epochs.set(key, (this.epochs.get(key) ?? 0) + 1)`, set `this.keyVersions.set(key, this._version)`.
       - Invoke global `this.listeners` and `this.keyListeners.get(key)` for each matching key only (never notifying non-matching keys).
2. **`src/ts/vertebra-client/src/react/index.tsx`**:
   - Import `useRef` from `"react"` alongside `createContext`, `use`, `useCallback`, `useContext`, `useMemo`, `useState`, and `useSyncExternalStore`.
   - Define module-level `const noopUnsubscribe = (): void => undefined;`.
   - In `useQuery(method, path, input, options)`:
     - Compute `const key = enabled ? QueryCache.stableKey(method, path, input) : "";`.
     - Track the latest `input` with a React ref so the `useMemo` fetcher satisfies both React ref semantics and Biome's `useExhaustiveDependencies` rule:
       ```tsx
       const inputRef = useRef(input);
       inputRef.current = input;
       ```
     - Inside `useMemo` (dependency array `[client, cache, method, path, enabled, staleTime, timeout, key, version]`), pass `inputRef.current` to `client.call<TInput, TOutput>(method, path, inputRef.current, callOptions)`.
     - Subscribe per key:
       ```tsx
       const subscribe = useCallback(
         (onStoreChange: () => void) => (enabled ? cache.onKeyChange(key, onStoreChange) : noopUnsubscribe),
         [cache, enabled, key],
       );
       const getSnapshot = useCallback(
         () => (enabled ? cache.versionOf(key) : 0),
         [cache, enabled, key],
       );
       const version = useSyncExternalStore(subscribe, getSnapshot, getSnapshot);
       ```
     - Return `useMemo(() => ({ data }), [data])` for stable result identity when `data` is unchanged.
   - In `useMutation(method, path)`:
     - Wrap `mutate` in `useCallback((input?: TInput) => runTrackedMutation(...), [client, cache, method, path])`.
     - Return `useMemo(() => ({ mutate, loading, error }), [mutate, loading, error])`.
3. **Test harness updates (`src/ts/vertebra-client/tests/react.test.ts`)**:
   - Add `useRef<T>(initial: T): { current: T }` to `reactRuntime` (initializing `{ current: initial }` once per hook index and reusing the same ref object across renders) and expose `useRef: reactRuntime.useRef` inside `vi.mock("react", () => ({ ... }))`.
   - Track `activeInstance: HookInstance | null` inside `instance.run(fn)` and add per-instance store-change tracking on `HookInstance` (for example `syncNotifications: number` reset in `reset()`, incremented inside that instance's `useSyncExternalStore` callback alongside notifying global `syncListeners`).
   - In `reactRuntime.useSyncExternalStore`: when `!existing || existing.value !== subscribe`, invoke `existing?.cleanup?.()`, bind `const owner = activeInstance`, subscribe with a callback that increments `owner`'s notification counter and invokes global `syncListeners`, and store the new subscription cleanup so key changes re-subscribe accurately.

## Edge Cases & Error Semantics

- Same-key refetch after `staleTime` expiry or after `invalidate(key)` calls `notifyKey(key)` upon settlement, advancing `versionOf(key)` and waking every component holding the older promise for that same key.
- Pattern invalidation `invalidate("GET:/users/1")` must wake a mounted `useQuery` whose key is `"GET:/users/1:"` even if its cache entry was cleared or had not settled yet (guaranteed by scanning `keyListeners.keys()`).
- Global `invalidate()` (such as after `useMutation` succeeds) sets `_globalInvalidateVersion = ++this._version` and clears `keyVersions`, guaranteeing `versionOf(anyKey)` strictly increases for every key without collision.
- Calling `useQuery` with `enabled: false` does not register any `keyListeners` entry and returns `{ data: null }` with stable object identity across renders.
- `tests/react.test.ts` must mock `useRef` in `vi.mock("react")` and track per-instance `useSyncExternalStore` notifications (re-subscribing when `subscribe` changes) so two-component isolation assertions observe each component independently.

## Public-Seam Test Blueprint

Expand `src/ts/vertebra-client/tests/react.test.ts`:

1. Keep existing `staleTime: 0` Suspense stability and deduplication/invalidation tests passing.
2. Add per-key isolation test with two mounted `useQuery` components (`GET /users/1` and `GET /users/2`): verify settling or `cache.set()` on key 1 bumps `versionOf(key1)` and triggers notification for component 1 ONLY while `versionOf(key2)` stays unchanged and component 2 receives `0` notifications.
3. Add prefix invalidation isolation test: `invalidate("GET:/users/1")` bumps `versionOf(key1)` and notifies component 1 ONLY; component 2 receives `0` notifications and its `versionOf(key2)` is unchanged.
4. Add same-key refetch wake test: settle key 1, advance `Date.now()` past `staleTime`, call `cache.getOrCreate(key1, ...)` for a fresh fetch, and verify `versionOf(key1)` increments on settlement waking holders of the previous promise.
5. Add hook stability tests:
   - Re-rendering `useQuery` with a fresh structurally equal inline object `{ page: 1 }` preserves the same `{ data }` object identity without re-fetching.
   - `useMutation` returns the exact same `mutate` function reference across `loading` / `error` state transitions, and returns the same `{ mutate, loading, error }` object reference when state is unchanged.

## Verification

```bash
bun --cwd src/ts/vertebra-client run lint
bun --cwd src/ts/vertebra-client run typecheck
bun --cwd src/ts/vertebra-client run test -- tests/react.test.ts
```

## Acceptance Criteria

- `QueryCache` exposes `versionOf(key)` and `onKeyChange(key, listener)` and notifies only matching key listeners on per-key settlement, `set()`, and prefix `invalidate(pattern)`.
- `useQuery` subscribes per key, stores `input` in `useRef(input)` read inside `useMemo`, keys promise memoization on canonical `key`, and returns a memoized `{ data }` object.
- `tests/react.test.ts` mocks `useRef` and tracks per-instance `useSyncExternalStore` notifications so two-component isolation tests verify each component independently.
- `useMutation` memoizes `mutate` and its returned state object.
- `bun run lint`, `bun run typecheck`, and `tests/react.test.ts` pass with zero errors.

## Notes & Discoveries

- Using `Math.max(this._globalInvalidateVersion, this.keyVersions.get(key) ?? 0)` with a single monotonic `_version` counter guarantees `versionOf(key)` never collides across interleaved per-key updates and global invalidations.
