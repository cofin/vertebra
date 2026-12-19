---
type: Task
id: "t04"
chapter_id: ch08-ts-framework-adapters
title: "Cancel abandoned query work"
description: "Settlement releases listeners and stale completions never replace fresh data."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: ["t03"]
read_set: ["src/ts/vertebra-client/src/internal/query_cache.ts:154-200","src/ts/vertebra-client/src/internal/query_cache.ts:280-338","src/ts/vertebra-client/tests/react.test.ts:333-368"]
files: ["src/ts/vertebra-client/src/internal/query_cache.ts"]
tests: ["src/ts/vertebra-client/tests/react.test.ts"]
estimated_loc: 175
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
# Cancel abandoned query work

## Objective & Scope Boundary

Cancel abandoned query work. Keep changes within the declared paths for the final adapter release.[^seam0]

## Bounded Read Manifest

- `src/ts/vertebra-client/src/internal/query_cache.ts:154-200`
- `src/ts/vertebra-client/src/internal/query_cache.ts:280-338`
- `src/ts/vertebra-client/tests/react.test.ts:333-368`

## Contracts & Edge Cases

Keep one controller per generation. Race each signalled consumer against its own abort and reject pre-aborted reads with AbortError before dispatch. Preserve shared promise identity for unsignalled consumers, retained until settlement. Release listeners idempotently. Abort at zero consumers, removal, eviction, replacement or invalidation. Compare generation identity before publishing even after metadata eviction. Implement `clear(): void` as all-key invalidation.

## Test Matrix

Use two controllers, a fetch ignoring abort, replacement, capacity one and failure then retry. Assert one abort leaves HTTP active, final abort reaches it once and late writes cannot restore old data.

## Verification

Run from the repository root.

```sh
cd src/ts/vertebra-client && bun run test tests/react.test.ts && bun run typecheck && bunx biome check src/internal/query_cache.ts tests/react.test.ts
```

## Acceptance Criteria

- [x] Settlement releases listeners and stale completions never replace fresh data.
