---
type: Task
id: "t07"
chapter_id: ch07-ts-sdk-core
title: "Retain recently observed event keys"
description: "Retain recently observed event keys through the TypeScript client API."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set: ["src/ts/vertebra-client/src/internal/lru_set.ts:5-38","src/ts/vertebra-client/tests/realtime.test.ts:124-144"]
files: ["src/ts/vertebra-client/src/internal/lru_set.ts"]
tests:
  - "src/ts/vertebra-client/tests/lru_set.test.ts"
estimated_loc: 60
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 53b0e2f2
sources:
  - id: seam
    resource: "repo:src/ts/vertebra-client/src/internal/lru_set.ts::BoundedKeySet"
    title: "BoundedKeySet"
tags: [typescript, client]
---
# Retain recently observed event keys

## Objective & Scope Boundary

Retain recently observed event keys. Limit edits to the listed modules and their public regression suite.[^seam]

## Bounded Read Manifest

- `src/ts/vertebra-client/src/internal/lru_set.ts:5-38`
- `src/ts/vertebra-client/tests/realtime.test.ts:124-144`

## Contracts & Edge Cases

Keep boolean add and has contracts. Promote a hit to newest on either operation and evict the least recently observed key only after insertion over capacity. Preserve validation and clear behavior.

## Test Matrix

At capacity two touch A after A and B, insert C and verify B expires. Repeat with duplicate add and assert false on duplicate.

## Verification

```sh
cd src/ts/vertebra-client
bun run test tests/realtime.test.ts
bunx biome check src/internal/lru_set.ts tests/realtime.test.ts
bun run typecheck
```

## Acceptance Criteria

- [x] At capacity two touch A after A and B, insert C and verify B expires. Repeat with duplicate add and assert false on duplicate.
- [x] The focused suite and both TypeScript projects pass without skipped regression cases.
