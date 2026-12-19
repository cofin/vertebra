---
type: Task
id: "t26"
chapter_id: ch06-ts-sdk-core
title: "Release stale hot reload connections"
description: "Release stale hot reload connections through the TypeScript client API."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: regression_tdd
depends_on: ["t10"]
read_set: ["src/ts/vertebra-client/src/hmr/index.ts:7-18","src/ts/vertebra-client/src/hmr/index.ts:115-162","src/ts/vertebra-client/src/hmr/index.ts:217-298","src/ts/vertebra-client/tests/realtime.test.ts:443-463"]
files: ["src/ts/vertebra-client/src/hmr/index.ts"]
tests: ["src/ts/vertebra-client/tests/realtime.test.ts"]
estimated_loc: 160
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: seam
    resource: "repo:src/ts/vertebra-client/src/hmr/index.ts::HotReloadClient"
    title: "HotReloadClient"
tags: [typescript, client]
---
# Release stale hot reload connections

## Objective & Scope Boundary

Release stale hot reload connections. Limit edits to the listed modules and their public regression suite.[^seam]

## Bounded Read Manifest

- `src/ts/vertebra-client/src/hmr/index.ts:7-18`
- `src/ts/vertebra-client/src/hmr/index.ts:115-162`
- `src/ts/vertebra-client/src/hmr/index.ts:217-298`
- `src/ts/vertebra-client/tests/realtime.test.ts:443-463`

## Contracts & Edge Cases

Make destroy idempotent and detach socket handlers before closing. Cancel ping and reconnect timers and remove global handle only when owned. Ignore stale messages and handle socket errors through one close path. Replace substring CSS lookup with same-origin normalized pathname equality across all matching links. Preserve unrelated query and fragment data. Clear overlay on successful connection or update and before full reload. Keep non-CSS reload behavior.

## Test Matrix

Replace a client while reconnect is pending and trigger stale error and close events. Check no timers after destroy, no foreign link changes, all exact matches refreshed and overlay cleared.

## Verification

```sh
cd src/ts/vertebra-client
bun run test tests/realtime.test.ts
bunx biome check src/hmr/index.ts tests/realtime.test.ts
bun run typecheck
```

## Acceptance Criteria

- [ ] Replace a client while reconnect is pending and trigger stale error and close events. Check no timers after destroy, no foreign link changes, all exact matches refreshed and overlay cleared.
- [ ] The focused suite and both TypeScript projects pass without skipped regression cases.
