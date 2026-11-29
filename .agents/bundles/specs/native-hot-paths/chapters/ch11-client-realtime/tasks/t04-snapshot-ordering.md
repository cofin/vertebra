---
type: Task
id: native-hot-paths:ch11:t04
chapter_id: ch11-client-realtime
title: Snapshot ordering against local writes
description: Reproduce the snapshot overwrite of flushed local deltas, then order connect and guard snapshots with per-field HLC timestamps.
status: draft
state: completed
priority: high
verification_strategy: reproduce-then-fix
worksheet_format: full
planning_quality: standard
planning_degraded_reason: null
depends_on: ["native-hot-paths:ch11:t03"]
read_set:
  - src/ts/vertebra-client/src/live/index.ts
  - src/ts/vertebra-client/tests/live.test.ts
  - src/py/vertebra/framework/live.py
  - src/py/vertebra/framework/realtime_auth.py
files:
  - src/ts/vertebra-client/src/live/index.ts
tests:
  - src/ts/vertebra-client/tests/live.test.ts
estimated_loc: 120
plan_revision: 1
plan_commit: null
commit: 8bb5661b
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Branch hot-path and naming review, section 12 item 5 (SUSPECTED snapshot overwrite)
  - id: live-py
    resource: src/py/vertebra/framework/live.py::LiveStateRoom
    title: Server frame handling order
tags: [typescript-client, livestate, hlc, ordering]
---
# t04 — Snapshot ordering against local writes

## Objective & Scope Boundary

A snapshot no longer reverts a value the user wrote while offline or while the sync was in flight. [^research] The finding is SUSPECTED, so the first step is a failing test. The task changes connect ordering and snapshot apply in `LiveStateClient`. It does not change the wire format.

## Bounded Read Manifest

Read `connectTransport`, `setConnected`, `flushOfflineQueue`, `sendDelta`, and the snapshot apply method in `live/index.ts`. Read `LiveStateRoom.handle_client_frame` in `live.py`: frames are handled in arrival order, a `SYNC_REQUEST` returns the snapshot at that instant, and a rejected delta returns nothing. [^live-py] Read `_handle_frames` in `realtime_auth.py` for the per-socket loop.

## Symbol & Signature Contracts

No public signature changes. The design is in chapter spec section 2.4.

Step 1, reproduce. Add the first test from the blueprint and run it against the unchanged source. Record whether it fails. If it passes, record the evidence under Notes & Discoveries and still complete steps 2 and 3, because the ordering contract is required either way.

Step 2, order the connect.

- Add private `syncMarks: bigint[]`.
- Add private `syncRequestFrame()`: push `this.hlc.pack()` onto `syncMarks` and return `codec.encode({ opcode: StateOpcode.SyncRequest, stateId })`.
- Add private `requestSync()`: send `syncRequestFrame()` through `sendBinary`.
- In `onConnectionChange(true)`: call `setConnected(true)` first so the queue flushes, then call `requestSync()`.
- On disconnect and on transport cleanup, empty `syncMarks`.

Step 3, guard the snapshot.

- In the replacing snapshot path, remove the oldest entry of `syncMarks`. When one exists, a field whose stored timestamp is greater than it keeps its local value, including when the snapshot omits it. When none exists, replace in full.
- When at least one field was kept and the transport is connected, call `requestSync()` once.
- The merging path used by `applyServerDelta` with `SyncResponse` and no transport is unchanged.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| Offline write, then connect | Frames go out as delta then `SyncRequest`; the snapshot already includes the write |
| Write after `SyncRequest`, before the snapshot | The field keeps the local value; one follow-up `SyncRequest` is sent |
| Server rejected that write | The follow-up snapshot carries the server value and replaces the local one |
| Writes keep arriving during each sync | Each snapshot triggers at most one follow-up |
| Snapshot arrives with nothing kept | Full replace; retired fields are removed; no follow-up |
| Socket closes before the follow-up | `syncMarks` is emptied; the next connect starts at step 2 |
| Two sync requests outstanding | Each snapshot uses the mark of its own request, oldest first |

## Public-Seam Test Blueprint

In `tests/live.test.ts`, `describe("LiveState ticket transport")`, using `LiveSocket` and a codec whose `encode` returns the delta object and whose `decode` returns a queued message:

- Reproduction: client with `{ score: 0 }`, `mutate("score", 5)` before open, a listener recording every snapshot. Open the socket, deliver a `SyncResponse` with `{ score: 0 }` as a server that handled `SyncRequest` first would send, then deliver the echo. On the unchanged source the listener sees `score: 0` after seeing 5. After the fix the sent order is `[FieldSet, SyncRequest]`.
- In-flight write: open, `mutate("score", 7)` after the `SyncRequest`, deliver a snapshot `{ score: 1 }`. `score` stays 7 and a second `SyncRequest` is sent.
- Convergence after rejection: deliver a second snapshot `{ score: 9 }` with no new local write. `score` becomes 9 and no third `SyncRequest` is sent.
- Two outstanding requests: send a second `SyncRequest` after a local write, then deliver the first snapshot. The write is kept, because the first mark predates it.
- Retired fields: a snapshot without a field that has no newer local write removes it.
- Update the existing ticket transport test to expect `[FieldSet, SyncRequest]` in `first.sent`.

## Verification

Run from `src/ts/vertebra-client`:

```bash
bunx vitest run tests/live.test.ts
bunx biome check . && bunx tsc --noEmit
```

## Acceptance Criteria

- The reproduction result on the unchanged source is recorded under Notes & Discoveries with the failing assertion text.
- All blueprint tests pass after the change.
- Measurement: in the reproduction test, the count of listener calls where `score` is lower than the last locally written value is 1 before the change and 0 after.

## Notes & Discoveries

- `SYNC_RESPONSE` carries no per-field timestamps, so the client compares against its own sync mark. A wire extension is listed in `planner-notes.md` under Root Spec Issues.
- Reproduction result: the reproduction test fails on the unchanged source with `AssertionError: expected [ +0 ] to have a length of +0 but got 1` at `expect(seen.filter((score) => score < 5)).toHaveLength(0)`. The test replays `socket.sent` through a model server that handles frames in arrival order, so the snapshot content follows the sent order.
- Measured: listener calls where `score` is lower than the last locally written value are 1 before and 0 after.
- `syncRequestFrame(codec)` takes the codec as a parameter, because `this.transport` can be unset when a caller builds the frame. `requestSync()` removes the mark it pushed when `sendBinary` returns `false`.
- The kept-field rule compares every stored field timestamp with the mark, so a remote delta stamped after the mark also keeps its value and triggers one follow-up `SyncRequest`.
- The "two sync requests outstanding" blueprint test has no public seam in this task: each replacing snapshot removes one mark and adds at most one, so the list never holds two marks. t08 adds the liveness probe that calls `syncRequestFrame`, and the test belongs there.

[^research]: [Branch hot-path and naming review](../../../../../research/native-hot-paths_20261128.md), section 12 item 5.
[^live-py]: [`live.py`](../../../../../../../src/py/vertebra/framework/live.py), `LiveStateRoom.handle_client_frame`.
