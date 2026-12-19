---
type: Task
id: "t12"
chapter_id: ch07-ts-sdk-core
title: "Refresh persistent session misses"
description: "Refresh persistent session misses through the TypeScript client API."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set: ["src/ts/vertebra-client/src/store/index.ts:7-86","src/ts/vertebra-client/tests/store.test.ts:4-24"]
files: ["src/ts/vertebra-client/src/store/index.ts"]
tests: ["src/ts/vertebra-client/tests/store.test.ts"]
estimated_loc: 70
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 53b0e2f2
sources:
  - id: seam
    resource: "repo:src/ts/vertebra-client/src/store/index.ts::SessionStore"
    title: "SessionStore"
tags: [typescript, client]
---
# Refresh persistent session misses

## Objective & Scope Boundary

Refresh persistent session misses. Limit edits to the listed modules and their public regression suite.[^seam]

## Bounded Read Manifest

- `src/ts/vertebra-client/src/store/index.ts:7-86`
- `src/ts/vertebra-client/tests/store.test.ts:4-24`

## Contracts & Edge Cases

Keep get<T>(key) and persistence scope unchanged. Remove negative caching. Recheck localStorage for absent user keys after delete, unavailable storage or malformed JSON. Keep successful memory hits including null and false. Do not persist other prefixes or notify on reads.

Export `createSessionStore()` factory and remove/avoid SSR-unsafe global singleton state.

## Test Matrix

Read a missing key, write externally and read again. Repeat after delete and corrupt storage. Verify no storage access for temp keys and no subscriber calls.

## Verification

```sh
cd src/ts/vertebra-client
bun run test tests/store.test.ts
bunx biome check src/store/index.ts tests/store.test.ts
bun run typecheck
```

## Acceptance Criteria

- [x] Read a missing key, write externally and read again. Repeat after delete and corrupt storage. Verify no storage access for temp keys and no subscriber calls.
- [x] The focused suite and both TypeScript projects pass without skipped regression cases.
