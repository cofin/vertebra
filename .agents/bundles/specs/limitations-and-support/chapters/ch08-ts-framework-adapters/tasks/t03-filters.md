---
type: Task
id: "t03"
chapter_id: ch08-ts-framework-adapters
title: "Invalidate matching queries only"
description: "Only matching keys advance and each subscriber receives one notification."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: ["t02"]
read_set: ["src/ts/vertebra-client/src/internal/query_cache.ts:129-139","src/ts/vertebra-client/src/internal/query_cache.ts:377-435","src/ts/vertebra-client/tests/client.test.ts:1183-1216"]
files: ["src/ts/vertebra-client/src/internal/query_cache.ts"]
tests: ["src/ts/vertebra-client/tests/client.test.ts"]
estimated_loc: 145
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
# Invalidate matching queries only

## Objective & Scope Boundary

Invalidate matching queries only. Keep changes within the declared paths for the final adapter release.[^seam0]

## Bounded Read Manifest

- `src/ts/vertebra-client/src/internal/query_cache.ts:129-139`
- `src/ts/vertebra-client/src/internal/query_cache.ts:377-435`
- `src/ts/vertebra-client/tests/client.test.ts:1183-1216`

## Contracts & Edge Cases

In the moved class export `QueryFilter = string | ((key: string) => boolean)` and implement `invalidate(filter?: QueryFilter): void`. Keep omitted or empty as all and literals as prefixes. For leading slash match after the first method separator. Anchor globs to the full candidate with star matching any sequence including separators. Treat other characters literally without dynamic regex. Collect keys before mutation. Predicate exceptions propagate without edits. Add `invalidateKey(key: string): void` for exact refresh.

Fix P0 React `useQuery` double-render / `AbortController` thrash (stop bumping `keyVersions` on self-settlement), fix `O(N log N)` `JSON.stringify` inside `Set` sort comparator, and centralize private query storage suffix in `internal/query_cache.ts` so `invalidate('/items')` hits private entries while `publicData('/items')` excludes them.

## Test Matrix

Compare verbs, nested paths, punctuation, prefix collisions, throwing predicates and no matches. Count notifications and compare versions.

## Verification

Run from the repository root.

```sh
cd src/ts/vertebra-client && bun run test tests/client.test.ts && bun run typecheck && bunx biome check src/internal/query_cache.ts tests/client.test.ts
```

## Acceptance Criteria

- [x] Only matching keys advance and each subscriber receives one notification.
