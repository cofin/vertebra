---
type: Task
id: native-hot-paths:ch11:t02
chapter_id: ch11-client-realtime
title: Offline delta queue keyed by field
description: Keep one queued delta per field and bound the offline queue.
status: draft
state: completed
priority: high
verification_strategy: unit
worksheet_format: full
planning_quality: standard
planning_degraded_reason: null
depends_on: []
read_set:
  - src/ts/vertebra-client/src/live/index.ts
  - src/ts/vertebra-client/tests/live.test.ts
  - src/py/vertebra/framework/live.py
files:
  - src/ts/vertebra-client/src/live/index.ts
tests:
  - src/ts/vertebra-client/tests/live.test.ts
estimated_loc: 90
plan_revision: 1
plan_commit: null
commit: 8bb5661b
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Branch hot-path and naming review, section 12 item 3
  - id: live-ts
    resource: src/ts/vertebra-client/src/live/index.ts
    title: LiveState client and offline queue
tags: [typescript-client, livestate, offline-queue]
---
# t02 — Offline delta queue keyed by field

## Objective & Scope Boundary

A client that stays offline holds at most one delta per field and at most `maxEntries` deltas. [^research] The task changes `OfflineDeltaQueue` and the `LiveStateClient` constructor options. It does not change how deltas are applied or sent.

## Bounded Read Manifest

Read `OfflineDeltaQueue`, `LiveStateClient` constructor, `mutate`, `flushOfflineQueue`, and `sendDelta` in `live/index.ts`. [^live-ts] Read `LiveState.__setattr__` in `live.py` for the matching server rule (`_pending_deltas` keyed by field id, capped by `_max_pending_deltas`).

## Symbol & Signature Contracts

Signatures are in chapter spec section 2.2.

- Storage is a `Map`. The key is `delta.fieldId` when defined, else a private increasing counter held as a string.
- `enqueue` with an existing field key: keep the delta with the greater `timestampNs`; on a tie the new delta wins. The entry keeps its original position.
- `enqueue` with a new key at capacity: delete the first key in iteration order, then insert.
- `drain` returns values in insertion order and clears the map.
- `maxEntries` must be a positive integer, else throw `TypeError`.
- `LiveStateClient` passes `options.maxOfflineDeltas` to the queue.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| 1000 offline writes to one field | `size` is 1; drain returns the last write |
| Writes to 300 distinct fields with the default cap | `size` is 256; the first 44 fields are evicted |
| Delta without `fieldId` (action call) | Stored under its own key; never merged |
| `sendDelta` re-enqueues after `sendBinary` returns `false` | The delta is stored again and is not lost |
| Older delta enqueued after a newer one for the same field | The newer delta stays |

## Public-Seam Test Blueprint

In `tests/live.test.ts`, `describe("LiveStateClient and HLC synchronization")`:

- Offline client, `mutate("score", n)` 1000 times: `pendingOfflineCount` is 1, and `setConnected(true)` sends one delta with the last value.
- Offline client with `maxOfflineDeltas: 2` and writes to three fields: two deltas flush, for the two newest fields.
- `new OfflineDeltaQueue(0)` throws `TypeError`.
- Direct `OfflineDeltaQueue` use: enqueue two action deltas without `fieldId`; both drain in order.

## Verification

Run from `src/ts/vertebra-client`:

```bash
bunx vitest run tests/live.test.ts
bunx biome check . && bunx tsc --noEmit
```

## Acceptance Criteria

- The tests above pass and existing `pendingOfflineCount` assertions still hold.
- Measurement, run before and after from `src/ts/vertebra-client`:

```bash
bun -e 'import { LiveStateClient } from "./src/live/index.ts"; const c = new LiveStateClient("S", { n: 0 }, { connected: false }); for (let i = 0; i < 100000; i++) c.mutate("n", i); console.log("queued:", c.pendingOfflineCount);'
```

Before the change the script prints 100000. After the change it prints 1. Record both numbers under Notes & Discoveries.

## Notes & Discoveries

- Measured with the acceptance script (100000 offline writes to one field): before `queued: 100000`, after `queued: 1`.
- Field deltas use the numeric `fieldId` as the `Map` key and field-less deltas use the string counter, so the two key spaces cannot collide.
- A delta with no `timestampNs` compares as `0n` in the per-field merge.
- An invalid `maxOfflineDeltas` makes the `LiveStateClient` constructor throw the queue's `TypeError`.

[^research]: [Branch hot-path and naming review](../../../../../research/native-hot-paths_20261128.md), section 12 item 3.
[^live-ts]: [`live/index.ts`](../../../../../../../src/ts/vertebra-client/src/live/index.ts).
