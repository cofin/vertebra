---
type: Task
id: "t21"
chapter_id: ch07-ts-sdk-core
title: "Reject invalid model paths without partial writes"
description: "Reject invalid model paths without partial writes through the TypeScript client API."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: ["t20"]
read_set: ["src/ts/vertebra-client/src/agent/a2ui/pointer.ts:20-72","src/ts/vertebra-client/src/agent/a2ui/pointer.ts:170-246","src/ts/vertebra-client/src/agent/a2ui/store.ts:290-340","src/ts/vertebra-client/tests/agent/a2ui.test.ts:22-42"]
files: ["src/ts/vertebra-client/src/agent/a2ui/pointer.ts","src/ts/vertebra-client/src/agent/a2ui/store.ts"]
tests: ["src/ts/vertebra-client/tests/agent/a2ui.test.ts"]
estimated_loc: 145
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 08cea3cd
sources:
  - id: seam
    resource: "repo:src/ts/vertebra-client/src/agent/a2ui/pointer.ts::resolveA2UIPointer"
    title: "resolveA2UIPointer"
tags: [typescript, client]
---
# Reject invalid model paths without partial writes

## Objective & Scope Boundary

Reject invalid model paths without partial writes. Limit edits to the listed modules and their public regression suite.[^seam]

## Bounded Read Manifest

- `src/ts/vertebra-client/src/agent/a2ui/pointer.ts:20-72`
- `src/ts/vertebra-client/src/agent/a2ui/pointer.ts:170-246`
- `src/ts/vertebra-client/src/agent/a2ui/store.ts:290-340`
- `src/ts/vertebra-client/tests/agent/a2ui.test.ts:22-42`

## Contracts & Edge Cases

Validate before cloning for delete and upsert. Invalid escapes, forbidden keys, scalar intermediates, noncanonical indices and indices outside arrays fail with INVALID_PATH through the store. Create missing object parents only for upsert. A missing object property delete remains a no-op. Preserve untouched references and distinguish valid no-op from failed operation.

## Test Matrix

Compare model identity after invalid null delete, leading-zero index, scalar parent and reserved key. Check escaped segments, valid replacement and missing-property delete.

## Verification

```sh
cd src/ts/vertebra-client
bun run test tests/agent/a2ui.test.ts
bunx biome check src/agent/a2ui/pointer.ts src/agent/a2ui/store.ts tests/agent/a2ui.test.ts
bun run typecheck
```

## Acceptance Criteria

- [ ] Compare model identity after invalid null delete, leading-zero index, scalar parent and reserved key. Check escaped segments, valid replacement and missing-property delete.
- [ ] The focused suite and both TypeScript projects pass without skipped regression cases.
