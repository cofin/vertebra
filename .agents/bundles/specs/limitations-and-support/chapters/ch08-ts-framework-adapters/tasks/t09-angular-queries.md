---
type: Task
id: "t09"
chapter_id: ch08-ts-framework-adapters
title: "Scope Angular queries to their owner"
description: "Concurrent owners stay isolated and two local readers share a single refresh."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: ["t05"]
read_set: ["src/ts/vertebra-client/src/angular/index.ts:42-112","src/ts/vertebra-client/tests/angular.test.ts:261-284","src/ts/vertebra-client/src/angular/index.ts::injectQuery","src/ts/vertebra-client/src/internal/query_cache.ts:154-174"]
files: ["src/ts/vertebra-client/src/angular/index.ts"]
tests: ["src/ts/vertebra-client/tests/angular.test.ts"]
estimated_loc: 230
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: f3527a1a
sources:
  - id: seam3
    resource: "repo:src/ts/vertebra-client/src/angular/index.ts::provideVertebra"
    title: "provideVertebra"
tags: [typescript, adapters]
---
# Scope Angular queries to their owner

## Objective & Scope Boundary

Scope Angular queries to their owner. Keep changes within the declared paths for the final adapter release.[^seam3]

## Bounded Read Manifest

- `src/ts/vertebra-client/src/angular/index.ts:42-112`
- `src/ts/vertebra-client/tests/angular.test.ts:261-284`
- `src/ts/vertebra-client/src/angular/index.ts::injectQuery`
- `src/ts/vertebra-client/src/internal/query_cache.ts:154-174`

## Contracts & Edge Cases

Keep provideVertebra as a client ValueProvider. Export `VERTEBRA_QUERY_CACHE` as InjectionToken<QueryCache>, `provideQueryCache(cache: QueryCache): ValueProvider` and `injectQueryCache(): QueryCache`. Resolve a self optional token first, else cache by EnvironmentInjector in a private WeakMap. Clear and delete owned entries on injector destruction. Release effects through DestroyRef. Preserve ClientService fallback and signals. Re-export QueryCache, createQueryCache, QueryFilter, QueryCacheOptions, hydrate and dehydrate from the shared modules. Never hydrate automatically. Allocate per owner unless supplied. Throw Error outside required scope. Never clear borrowed caches. Add `staleTime?: number` default zero (stable until invalidation). Preserve enabled and call options. Use `QueryCache.stableKey(method,path,input)` and getOrCreate with one signal per consumer, forwarding only the shared signal to HTTP. Isolate custom headers and explicit bearer calls in private non-transferable query storage. Use one identity per scope. Detach previous listeners on input change, disable, abort or teardown. Ignore late responses. Refresh enabled keys by exact invalidation and re-read. Share the replacement and react to invalidations without refetching on normal writes. Never cache mutations.

CRITICAL CORRECTION: Drop `{ self: true }` -> use `inject(VERTEBRA_QUERY_CACHE, { optional: true })` so child components inherit root `provideQueryCache()` / SSR hydration. Add `EnvironmentInjector` to `tests/angular.test.ts` mock harness and close owned `HttpClient` on destroy.

## Test Matrix

Use two owners with equal keys and distinct responses. In one owner cancel one of two readers then both. Check key changes, disabled refresh, glob invalidation, retry and borrowed cache survival. Hydrate a fresh owner with a public GET and expect zero requests. Omit hydration in another and expect one. Reject version 2.

## Verification

Run from the repository root.

```sh
cd src/ts/vertebra-client && bun run test tests/angular.test.ts && bun run typecheck && bunx biome check src/angular/index.ts tests/angular.test.ts
```

## Acceptance Criteria

- [x] Concurrent owners stay isolated and two local readers share a single refresh.
