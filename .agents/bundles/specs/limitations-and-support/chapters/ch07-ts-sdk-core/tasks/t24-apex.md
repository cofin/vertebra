---
type: Task
id: "t24"
chapter_id: ch07-ts-sdk-core
title: "Expose APEX row mutations and conflicts"
description: "Expose APEX row mutations and conflicts through the TypeScript client API."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set: ["src/ts/vertebra-client/src/apex/index.ts:13-51","src/ts/vertebra-client/src/apex/index.ts:104-145","src/ts/vertebra-client/src/apex/index.ts:250-289","src/ts/vertebra-client/tests/apex.test.ts:4-24"]
files:
  - "src/ts/vertebra-client/src/apex/index.ts"
  - "src/ts/vertebra-client/src/index.ts"
tests: ["src/ts/vertebra-client/tests/apex.test.ts"]
estimated_loc: 195
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 08cea3cd
sources:
  - id: seam
    resource: "repo:src/ts/vertebra-client/src/apex/index.ts::ApexRegion"
    title: "ApexRegion"
tags: [typescript, client]
---
# Expose APEX row mutations and conflicts

## Objective & Scope Boundary

Expose APEX row mutations and conflicts. Limit edits to the listed modules and their public regression suite.[^seam]

## Bounded Read Manifest

- `src/ts/vertebra-client/src/apex/index.ts:13-51`
- `src/ts/vertebra-client/src/apex/index.ts:104-145`
- `src/ts/vertebra-client/src/apex/index.ts:250-289`
- `src/ts/vertebra-client/tests/apex.test.ts:4-24`

## Contracts & Edge Cases

Expose enqueueRowMutation(operation, value, options?) on ApexRegion with parameter and return types from ApexOfflineOutbox.enqueueRowMutation minus regionId. Supply configured regionId. Add flush(send: (entry: ApexOfflineMutationEntry) => Promise<number>): Promise<number> to outbox and forward from region. Serialize flushes, removing only confirmed 2xx entries by identity. Stop on first rejection or non-success. For 409 or 412 throw Error named ApexConflictError with mutationId and status. Leave suffix and ETags unchanged. Keep edits made during send and memory-only storage.

Export typed `ApexConflictError extends Error` from both `src/apex/index.ts` and `src/index.ts`.

## Test Matrix

Capture upsert, delete and duality patch order, IDs and ETags. Verify conflict preserves suffix, concurrent edits survive, network failure removes nothing and retry reports accepted count.

## Verification

```sh
cd src/ts/vertebra-client
bun run test tests/apex.test.ts
bunx biome check src/apex/index.ts tests/apex.test.ts
bun run typecheck
```

## Acceptance Criteria

- [ ] Capture upsert, delete and duality patch order, IDs and ETags. Verify conflict preserves suffix, concurrent edits survive, network failure removes nothing and retry reports accepted count.
- [ ] The focused suite and both TypeScript projects pass without skipped regression cases.
