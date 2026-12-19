---
type: Task
id: "t11"
chapter_id: ch07-ts-sdk-core
title: "Reject ambiguous live updates before changing state"
description: "Reject ambiguous live updates before changing state through the TypeScript client API."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: ["t10"]
read_set: ["src/ts/vertebra-client/src/live/index.ts:500-550","src/ts/vertebra-client/src/live/index.ts:572-650","src/ts/vertebra-client/src/live/index.ts:680-760","src/ts/vertebra-client/tests/live.test.ts:53-73"]
files: ["src/ts/vertebra-client/src/live/index.ts"]
tests: ["src/ts/vertebra-client/tests/live.test.ts"]
estimated_loc: 235
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 53b0e2f2
sources:
  - id: seam
    resource: "repo:src/ts/vertebra-client/src/live/index.ts::LiveStateClient"
    title: "LiveStateClient"
tags: [typescript, client]
---
# Reject ambiguous live updates before changing state

## Objective & Scope Boundary

Reject ambiguous live updates before changing state. Limit edits to the listed modules and their public regression suite.[^seam]

## Bounded Read Manifest

- `src/ts/vertebra-client/src/live/index.ts:500-550`
- `src/ts/vertebra-client/src/live/index.ts:572-650`
- `src/ts/vertebra-client/src/live/index.ts:680-760`
- `src/ts/vertebra-client/tests/live.test.ts:53-73`

## Contracts & Edge Cases

Preflight hash registration across each patch or snapshot. Throw TypeError on colliding local names. Reject incoming collisions, unsafe names and unknown IDs before changing timestamps, state or clocks. Return false and report through onError, requesting sync for unknown IDs. Replace FIFO marks with one outstanding mark per connection because the wire has no correlation ID. Coalesce until receipt, clear on failed send and detach. Preserve local writes after the mark. Reject unsolicited replacement snapshots on attached transports and preserve standalone initialization.

Use `this.syncMark ??= this.hlc.pack()` for heartbeat probes so earlier unacknowledged marks are not overwritten.

## Test Matrix

Exercise real colliding names, unknown IDs followed by older valid timestamps, mixed patches, repeated sync, writes during sync, duplicate replies and detach. Assert no partial changes or notifications.

## Verification

```sh
cd src/ts/vertebra-client
bun run test tests/live.test.ts
bunx biome check src/live/index.ts tests/live.test.ts
bun run typecheck
```

## Acceptance Criteria

- [ ] Exercise real colliding names, unknown IDs followed by older valid timestamps, mixed patches, repeated sync, writes during sync, duplicate replies and detach. Assert no partial changes or notifications.
- [ ] The focused suite and both TypeScript projects pass without skipped regression cases.
