---
type: Task
id: "perf-headroom:ch08:t03"
chapter_id: ch08-typescript-client
title: Stable mutate and query promises
description: useMutation memoizes mutate, a disabled useQuery returns one shared resolved promise, and QueryCache stores the resolved promise it creates after cache.set.
status: stable
state: pending
priority: P2
verification_strategy: behavior_tdd_with_counts
worksheet_format: compact
depends_on: ["perf-headroom:ch08:t02"]
read_set:
  - src/ts/vertebra-client/src/react/cache.ts
  - src/ts/vertebra-client/src/react/index.tsx
  - src/ts/vertebra-client/tests/react.test.ts
files:
  - src/ts/vertebra-client/src/react/cache.ts
  - src/ts/vertebra-client/src/react/index.tsx
  - src/ts/vertebra-client/tests/react.test.ts
tests:
  - src/ts/vertebra-client/tests/react.test.ts
estimated_loc: 90
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: hooks
    resource: repo:src/ts/vertebra-client/src/react/index.tsx::useMutation
    title: "Mutation hook that recreates mutate every render"
  - id: get-or-create
    resource: repo:src/ts/vertebra-client/src/react/cache.ts::QueryCache
    title: "getOrCreate returns a fresh resolved promise after set"
tags: [react, rendering, identity]
---

# ch08:t03 — Stable Mutate and Query Promises

## Objective & Scope Boundary

Stop three per-render allocations that defeat memoized children and make React 19 `use()` suspend and replay (R8.7).[^hooks]

- `useMutation` returns a new `mutate` closure every render.
- A disabled `useQuery` builds a fresh `Promise.resolve(null)` whenever its memo recomputes.
- After `cache.set(key, data)`, `getOrCreate` returns a fresh `Promise.resolve(entry.data)` on every call.[^get-or-create]

Out of scope: the per-key snapshot (t02) and fetch deduplication.

## Bounded Read Manifest

- `src/react/index.tsx`: `useQuery`, `useMutation`.
- `src/react/cache.ts`: `QueryCache.getOrCreate`, `QueryCache.set`.
- `tests/react.test.ts`: the `reactRuntime` mock, including `use`, which tracks promise state in a `WeakMap`, and the instance `wakes` counter from t02.

## Contracts & Edge Cases

- `mutate = useCallback((input?: TInput) => runTrackedMutation(...), [client, cache, method, path])`. React guarantees `setLoading` and `setError` are stable, so they stay out of the dependency list.
- A module-level `const DISABLED_QUERY: Promise<null> = Promise.resolve(null);` in `react/index.tsx` replaces the per-memo `Promise.resolve(null)`.
- In `getOrCreate`'s fresh-entry branch: `entry.settledPromise ??= Promise.resolve(entry.data)`, then return `entry.settledPromise`. Entries from a fetch already carry `settledPromise`, so only entries from `set` change.
- A later `set` writes a new entry without `settledPromise`, so the next read creates one promise for the new data.
- `mutate` still invalidates the cache on success and still reports loading and error through state.

## Test Matrix

| Test | Assertion |
| --- | --- |
| `mutate` identity | Two `run` calls on one instance with the same method and path return the same `mutate` (`toBe`); changing `path` returns a new one |
| Disabled query renders without suspending | Mount a disabled `useQuery` in instance A, then in instance B: B's `renderWithSuspense` reports `renderCount` 1 (before the change: 2) |
| Settled promise after `set` | `cache.set(key, v)` then two `getOrCreate(key, 0, fetcher)` calls return the same promise (`toBe`), resolve to `v`, and never call `fetcher` |
| A new `set` replaces the promise | After a second `set(key, w)`, `getOrCreate` returns a different promise that resolves to `w` |

The first three rows fail against the current code; the last passes before and after.

## Verification

```bash
source .tmp/bench-env.sh
make lint-ts
(cd src/ts/vertebra-client && NODE_OPTIONS="--localstorage-file=${TMPDIR:-/tmp}/vertebra-vitest-localstorage" bunx vitest run --reporter=dot tests/react.test.ts tests/client.test.ts)
```

## Acceptance Criteria

- Every row passes, and t02's tests and the existing tests pass unchanged.
- The commit body records B's `renderCount` for the disabled query before and after.
- Keep rule: the task is a count run, so the change stays only if B's measured `renderCount` drops. Otherwise revert the source change and the rows that pin it, and record the counts.

[^hooks]: repo:src/ts/vertebra-client/src/react/index.tsx::useMutation
[^get-or-create]: repo:src/ts/vertebra-client/src/react/cache.ts::QueryCache
