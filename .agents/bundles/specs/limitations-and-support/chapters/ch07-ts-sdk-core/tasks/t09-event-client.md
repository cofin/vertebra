---
type: Task
id: "t09"
chapter_id: ch07-ts-sdk-core
title: "Pause and resume EventSource subscriptions"
description: "Pause and resume EventSource subscriptions through the TypeScript client API."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: ["t07"]
read_set: ["src/ts/vertebra-client/src/sse.ts:4-65","src/ts/vertebra-client/src/sse.ts:105-169","src/ts/vertebra-client/src/sse.ts:171-229","src/ts/vertebra-client/src/internal/reconnect.ts:17-60","src/ts/vertebra-client/tests/realtime.test.ts:1042-1062"]
files: ["src/ts/vertebra-client/src/sse.ts","src/ts/vertebra-client/src/internal/reconnect.ts"]
tests:
  - "src/ts/vertebra-client/tests/sse.test.ts"
estimated_loc: 210
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 53b0e2f2
sources:
  - id: seam
    resource: "repo:src/ts/vertebra-client/src/sse.ts::SseClient"
    title: "SseClient"
tags: [typescript, client]
---
# Pause and resume EventSource subscriptions

## Objective & Scope Boundary

Pause and resume EventSource subscriptions. Limit edits to the listed modules and their public regression suite.[^seam]

## Bounded Read Manifest

- `src/ts/vertebra-client/src/sse.ts:4-65`
- `src/ts/vertebra-client/src/sse.ts:105-169`
- `src/ts/vertebra-client/src/sse.ts:171-229`
- `src/ts/vertebra-client/src/internal/reconnect.ts:17-60`
- `src/ts/vertebra-client/tests/realtime.test.ts:1042-1062`

## Contracts & Edge Cases

Add signal?: AbortSignal and parseJson?: boolean default true to SseClientOptions. Keep raw text on parse failure or opt-out. pause(): void detaches source and suspends retries retaining handlers, cursor and attempts. Add ReconnectScheduler.pause(): void clearing both timers only. Resume with connect(). resetReconnect(): void calls scheduler.cancel() without opening another connection. Abort closes source, detaches listeners and prevents reopening. Preserve stable-open reset. Use lastEventId only as cursor including empty reset. Suppress only repeated explicit nonblank payload idempotencyKey. Ignore stale callbacks.

Track `seenNonEmptyIdOnConnection` per `EventSource` instance so resumed connections do not wipe `lastEventId` on the first event lacking an `id:` line.

## Test Matrix

Use fake timers for pause during backoff, resume URL, reset after exhaustion, pre-abort and active abort. Deliver two events sharing an inherited ID and suppress one repeated explicit key. Verify raw and JSON modes.

## Verification

```sh
cd src/ts/vertebra-client
bun run test tests/realtime.test.ts
bunx biome check src/sse.ts src/internal/reconnect.ts tests/realtime.test.ts
bun run typecheck
```

## Acceptance Criteria

- [x] Use fake timers for pause during backoff, resume URL, reset after exhaustion, pre-abort and active abort. Deliver two events sharing an inherited ID and suppress one repeated explicit key. Verify raw and JSON modes.
- [x] The focused suite and both TypeScript projects pass without skipped regression cases.
