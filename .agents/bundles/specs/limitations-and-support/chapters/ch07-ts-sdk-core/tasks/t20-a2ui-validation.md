---
type: Task
id: "t20"
chapter_id: ch07-ts-sdk-core
title: "Validate A2UI updates atomically"
description: "Validate A2UI updates atomically through the TypeScript client API."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set: ["src/ts/vertebra-client/src/agent/a2ui/store.ts:60-90","src/ts/vertebra-client/src/agent/a2ui/store.ts:139-219","src/ts/vertebra-client/src/agent/a2ui/store.ts:360-406","src/ts/vertebra-client/src/agent/a2ui/types.ts:120-130","src/ts/vertebra-client/tests/agent/a2ui.test.ts:138-158"]
files: ["src/ts/vertebra-client/src/agent/a2ui/store.ts","src/ts/vertebra-client/src/agent/a2ui/types.ts"]
tests: ["src/ts/vertebra-client/tests/agent/a2ui.test.ts"]
estimated_loc: 200
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 08cea3cd
sources:
  - id: seam
    resource: "repo:src/ts/vertebra-client/src/agent/a2ui/store.ts::A2UISurfaceStore"
    title: "A2UISurfaceStore"
tags: [typescript, client]
---
# Validate A2UI updates atomically

## Objective & Scope Boundary

Validate A2UI updates atomically. Limit edits to the listed modules and their public regression suite.[^seam]

## Bounded Read Manifest

- `src/ts/vertebra-client/src/agent/a2ui/store.ts:60-90`
- `src/ts/vertebra-client/src/agent/a2ui/store.ts:139-219`
- `src/ts/vertebra-client/src/agent/a2ui/store.ts:360-406`
- `src/ts/vertebra-client/src/agent/a2ui/types.ts:120-130`
- `src/ts/vertebra-client/tests/agent/a2ui.test.ts:138-158`

## Contracts & Edge Cases

Accept omitted version and require exact string 1.0 when supplied. Add maxSurfaces?: number and maxComponentsPerSurface?: number with positive integer defaults 64 and 1024. Count unique resulting entries before commit. Retain configured custom catalog URIs alongside standard IDs and check component overrides. Reject invalid limits with RangeError. Use INVALID_MESSAGE for bad version or capacity, UNKNOWN_SURFACE for missing delete and UNKNOWN_CATALOG for forbidden IDs. Preserve prior snapshot and report once.

## Test Matrix

Exercise custom URI and standard aliases, wrong version, insert and replacement at cap, delete and reuse and mixed invalid update without partial notification.

## Verification

```sh
cd src/ts/vertebra-client
bun run test tests/agent/a2ui.test.ts
bunx biome check src/agent/a2ui/store.ts src/agent/a2ui/types.ts tests/agent/a2ui.test.ts
bun run typecheck
```

## Acceptance Criteria

- [x] Exercise custom URI and standard aliases, wrong version, insert and replacement at cap, delete and reuse and mixed invalid update without partial notification.
- [x] The focused suite and both TypeScript projects pass without skipped regression cases.
