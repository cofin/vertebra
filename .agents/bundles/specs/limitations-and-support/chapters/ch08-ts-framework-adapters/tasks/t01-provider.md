---
type: Task
id: "t01"
chapter_id: ch08-ts-framework-adapters
title: "Remove the implicit React cache"
description: "Factory instances never share data or invalidations."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set: ["src/ts/vertebra-client/src/react/cache.ts:424-435","src/ts/vertebra-client/src/react/index.tsx:35-97","src/ts/vertebra-client/src/react/index.tsx:297-307","src/ts/vertebra-client/tests/client.test.ts:10-14","src/ts/vertebra-client/tests/client.test.ts:1148-1178"]
files: ["src/ts/vertebra-client/src/react/cache.ts","src/ts/vertebra-client/src/react/index.tsx"]
tests: ["src/ts/vertebra-client/tests/client.test.ts"]
estimated_loc: 55
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: f3527a1a
sources:
  - id: seam0
    resource: "repo:src/ts/vertebra-client/src/react/index.tsx::ClientProvider"
    title: "ClientProvider"
tags: [typescript, adapters]
---
# Remove the implicit React cache

## Objective & Scope Boundary

Remove the implicit React cache. Keep changes within the declared paths for the final adapter release.[^seam0]

## Bounded Read Manifest

- `src/ts/vertebra-client/src/react/cache.ts:424-435`
- `src/ts/vertebra-client/src/react/index.tsx:35-97`
- `src/ts/vertebra-client/src/react/index.tsx:297-307`
- `src/ts/vertebra-client/tests/client.test.ts:10-14`
- `src/ts/vertebra-client/tests/client.test.ts:1148-1178`

## Contracts & Edge Cases

Replace queryCache with `createQueryCache(options?: QueryCacheOptions): QueryCache`. Re-export the factory, class and types from React. Use nullable context and throw Error("ClientProvider required") for missing scope. Memoize owned caches by client identity. Keep explicit cache props. Import client cache tests through the public React entry.

Keep `'useClient must be used within a ClientProvider'` error message compatibility, accept a pre-built `HttpClient` in `ClientProvider`, and include `config.csrf?.fetch` in `useMemo` deps. Move `QueryCache` tests out of `tests/client.test.ts:1150-1216` into `tests/query_cache.test.ts`.

## Test Matrix

Seed equal keys in two factory instances. Invalidate one and check the other retains its value. Check absence of the singleton export.

## Verification

Run from the repository root.

```sh
cd src/ts/vertebra-client && bun run test tests/client.test.ts && bun run typecheck && bunx biome check src/react/cache.ts src/react/index.tsx tests/client.test.ts
```

## Acceptance Criteria

- [x] Factory instances never share data or invalidations.
