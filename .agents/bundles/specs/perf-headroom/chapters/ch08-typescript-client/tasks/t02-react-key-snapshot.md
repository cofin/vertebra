---
type: Task
id: "perf-headroom:ch08:t02"
chapter_id: ch08-typescript-client
title: useQuery subscribes to its own key
description: QueryCache stamps each key with the cache version of its last change, and useQuery reads that stamp as its external-store snapshot so unrelated settles do not re-render it.
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd_with_counts
worksheet_format: full
depends_on: []
read_set:
  - src/ts/vertebra-client/src/react/cache.ts
  - src/ts/vertebra-client/src/react/index.tsx
  - src/ts/vertebra-client/tests/react.test.ts
  - src/ts/vertebra-client/tests/helpers.ts
files:
  - src/ts/vertebra-client/src/react/cache.ts
  - src/ts/vertebra-client/src/react/index.tsx
  - src/ts/vertebra-client/tests/react.test.ts
tests:
  - src/ts/vertebra-client/tests/react.test.ts
estimated_loc: 210
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: cache
    resource: repo:src/ts/vertebra-client/src/react/cache.ts::QueryCache
    title: "Query cache with one cache-wide version"
  - id: use-query
    resource: repo:src/ts/vertebra-client/src/react/index.tsx::useQuery
    title: "Hook that snapshots cache.version"
  - id: react-tests
    resource: repo:src/ts/vertebra-client/tests/react.test.ts
    title: "React adapter tests and mock runtime"
tags: [react, rendering, query-cache]
---

# ch08:t02 — useQuery Subscribes to Its Own Key

## Objective & Scope Boundary

With N mounted `useQuery` hooks, one settled query re-renders one component instead of N (R8.2).[^use-query] `cache.version` and `onChange` keep their behaviour.[^cache]

Out of scope: `mutate` and promise identities (t03), `getOrCreate` fetch logic, and `stableKey`.

## Bounded Read Manifest

- `src/react/cache.ts`: `QueryCache.getOrCreate`, `set`, `invalidate`, `onChange`, `notify`, `version`.
- `src/react/index.tsx`: `useQuery`.
- `tests/react.test.ts`: the `reactRuntime` mock (`createInstance`, `run`, `useSyncExternalStore`) and both existing tests.

## Symbol & Signature Contracts

- New public method `QueryCache.versionOf(key: string): number`. Its doc comment reads: "Return the cache version of the last change that affects `key`."
- Private state: `keyVersions: Map<string, number>` and `allKeysVersion: number`.
- `notify()` gains an internal argument naming the keys it touches and runs three steps in this order: increment `_version`; stamp the touched keys with the new `_version`; call every `onChange` listener. Stamping comes before the listeners because React reads the snapshot synchronously inside the listener, and a stamp written after it would be missed. The stamps:
  - fetch success for `key`, and `set(key)`: `keyVersions.set(key, _version)`.
  - `invalidate(pattern)`: every key in today's `matchingKeys` gets the new version.
  - `invalidate()`: `allKeysVersion = _version`, then `keyVersions.clear()`.
- `versionOf(key)` returns `Math.max(allKeysVersion, keyVersions.get(key) ?? 0)`. Versions only grow, so clearing the map cannot make a snapshot repeat an earlier value.
- `useQuery` computes `key = useMemo(() => QueryCache.stableKey(method, path, input), [method, path, input])`. It passes `() => cache.versionOf(key)` as both snapshot getters of `useSyncExternalStore`, and that value replaces `version` in the promise memo's dependencies.

## Edge Cases & Error Semantics

- Same-key refetch: every component on that key reads the same stamp, so the settle wakes all holders of the old promise.
- `invalidate(pattern)` that matches no key still increments `version` and calls listeners, and re-renders no `useQuery`.
- `useMutation` success calls `invalidate()`, which still re-renders every mounted query.
- A stale entry no longer refetches when an unrelated key settles. It refetches when its own key changes, its arguments change, or it remounts.
- A disabled query still subscribes; its snapshot changes only with its key.
- A fetch failure does not notify, as today.

## Public-Seam Test Blueprint

Extend the `reactRuntime` mock in `tests/react.test.ts` to model React's bail-out. The mock replaces React, not code under test.

- `run` records the active `HookInstance`. Each instance gains a `wakes` counter.
- `useSyncExternalStore` stores `getSnapshot` and the last returned snapshot in its slot on every call. Its store-change callback still calls every `syncListeners` entry, then increments the owner's `wakes` when `!Object.is(slot.getSnapshot(), slot.last)`.

Write these tests first and confirm that rows 1–3 and 7 fail against the current code:

| # | Test | Assertion |
| --- | --- | --- |
| 1 | One settled key wakes one component | Mount A, B, C on `/users/1`, `/users/2`, `/users/3` and let each settle; zero the wakes; `cache.invalidate("GET:/users/2")` wakes B once and A and C zero times; re-render B until it settles, which wakes B again and leaves A and C at zero |
| 2 | `set` wakes only its key | `cache.set(keyOf("/users/3"), data)` wakes C only |
| 3 | Per-key stamps follow invalidation | After `invalidate("GET:/users/2")`, `versionOf` changes for key 2 only |
| 4 | Same-key holders all wake | D and E mounted on `/users/4`; invalidate that key and re-render D until it settles: E wakes on the settle and re-renders with the new data without a second fetch |
| 5 | Full invalidate wakes all | `cache.invalidate()` wakes A, B, and C once each |
| 6 | Public counters unchanged | Across rows 1–5, `cache.version` grows by one per settle, `set`, or `invalidate`, and an `onChange` listener runs once per increment |
| 7 | Stamp is visible inside the listener | An `onChange` listener registered before `cache.set(key, v)` reads `versionOf(key)` equal to the new `cache.version` |

Both existing tests pass unchanged, including `syncNotifications === 1` in the first.[^react-tests]

## Verification

```bash
source .tmp/bench-env.sh
make lint-ts
(cd src/ts/vertebra-client && NODE_OPTIONS="--localstorage-file=${TMPDIR:-/tmp}/vertebra-vitest-localstorage" bunx vitest run --reporter=dot tests/react.test.ts tests/client.test.ts)
```

`tests/client.test.ts` holds the `QueryCache` describe block and must pass unchanged.

## Acceptance Criteria

- Rows 1–7 pass, and rows 1–3 and 7 failed before the change.
- The commit body records the wake counts of row 1 before and after: A plus C wakes per settle with three mounted queries.
- The task is a count run under the chapter's measurement procedure; the change stays only if the unrelated wake count drops.

## Notes & Discoveries

- The cache-wide `version` still exists for external callers. Nothing in `src/` other than `useQuery` reads it.

[^cache]: repo:src/ts/vertebra-client/src/react/cache.ts::QueryCache
[^use-query]: repo:src/ts/vertebra-client/src/react/index.tsx::useQuery
[^react-tests]: repo:src/ts/vertebra-client/tests/react.test.ts
