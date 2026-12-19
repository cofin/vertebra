---
type: Task
id: "t10"
chapter_id: ch07-ts-sdk-core
title: "Bound socket attempts and handle control frames"
description: "Bound socket attempts and handle control frames through the TypeScript client API."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: ["t07"]
read_set: ["src/ts/vertebra-client/src/websocket.ts:25-70","src/ts/vertebra-client/src/websocket.ts:200-236","src/ts/vertebra-client/src/websocket.ts:410-442","src/ts/vertebra-client/src/websocket.ts:460-526","src/ts/vertebra-client/tests/realtime.test.ts:1087-1107"]
files: ["src/ts/vertebra-client/src/websocket.ts"]
tests:
  - "src/ts/vertebra-client/tests/websocket.test.ts"
estimated_loc: 185
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 53b0e2f2
sources:
  - id: seam
    resource: "repo:src/ts/vertebra-client/src/websocket.ts::WebSocketClient"
    title: "WebSocketClient"
tags: [typescript, client]
---
# Bound socket attempts and handle control frames

## Objective & Scope Boundary

Bound socket attempts and handle control frames. Limit edits to the listed modules and their public regression suite.[^seam]

## Bounded Read Manifest

- `src/ts/vertebra-client/src/websocket.ts:25-70`
- `src/ts/vertebra-client/src/websocket.ts:200-236`
- `src/ts/vertebra-client/src/websocket.ts:410-442`
- `src/ts/vertebra-client/src/websocket.ts:460-526`
- `src/ts/vertebra-client/tests/realtime.test.ts:1087-1107`

## Contracts & Edge Cases

Apply existing 30000 ms deadline to browser and managed sockets. End matching attempt only, clear deadline on open or close and ignore stale callbacks. Extend PubSubWireFrame.type with ack and error and add WebSocketClientOptions.onAck?: (frame: PubSubWireFrame) => void. Deliver ack once to onAck, error to onError as Error with fixed message and frame as cause. Neither changes cursors nor invokes data callbacks. Preserve boolean publish failure while offline, binary mode and reconnect scheduling.

Dispatch `ack`/`error` BEFORE `seenIdempotencyKeys.add()` (`websocket.ts:504`). Add non-closing borrow mode (`autoConnect?: boolean`, `autoClose?: boolean`) on `subscribe()` so `ch08` adapter bindings never open or close borrowed `WebSocketClient` instances.

## Test Matrix

Advance time past both deadlines and check one reconnect. Open just before expiry and close during connect. Interleave ack, error, malformed and event frames and assert callbacks, cursor and timer cleanup.

## Verification

```sh
cd src/ts/vertebra-client
bun run test tests/realtime.test.ts
bunx biome check src/websocket.ts tests/realtime.test.ts
bun run typecheck
```

## Acceptance Criteria

- [ ] Advance time past both deadlines and check one reconnect. Open just before expiry and close during connect. Interleave ack, error, malformed and event frames and assert callbacks, cursor and timer cleanup.
- [ ] The focused suite and both TypeScript projects pass without skipped regression cases.
