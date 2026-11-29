---
type: Task
id: native-hot-paths:ch11:t08
chapter_id: ch11-client-realtime
title: Topic pruning and binary liveness
description: Prune lastEventIds on unsubscribe, reproduce the missing binary-mode liveness check, then add a probe-based heartbeat.
status: draft
state: completed
priority: high
verification_strategy: reproduce-then-fix
worksheet_format: full
planning_quality: standard
planning_degraded_reason: null
depends_on: ["native-hot-paths:ch11:t01", "native-hot-paths:ch11:t04"]
read_set:
  - src/ts/vertebra-client/src/websocket.ts
  - src/ts/vertebra-client/src/live/index.ts
  - src/ts/vertebra-client/tests/realtime.test.ts
  - src/ts/vertebra-client/tests/live.test.ts
  - src/rs/vertebra-http/src/ws_mount.rs
files:
  - src/ts/vertebra-client/src/websocket.ts
  - src/ts/vertebra-client/src/live/index.ts
tests:
  - src/ts/vertebra-client/tests/realtime.test.ts
  - src/ts/vertebra-client/tests/live.test.ts
estimated_loc: 160
plan_revision: 1
plan_commit: null
commit: 8bb5661b
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Branch hot-path and naming review, section 12 item 5 (lastEventIds, SUSPECTED binary heartbeat)
  - id: ws-mount
    resource: src/rs/vertebra-http/src/ws_mount.rs
    title: Server ping ticker and idle timeout
tags: [typescript-client, websocket, heartbeat, livestate]
---
# t08 — Topic pruning and binary liveness

## Objective & Scope Boundary

`WebSocketClient` forgets event ids for topics nobody subscribes to, and a binary LiveState socket that goes silent is replaced. [^research] The heartbeat finding is SUSPECTED, so a failing test comes first. The task changes `websocket.ts` and the `connectTransport` wiring in `live/index.ts`.

## Bounded Read Manifest

In `websocket.ts` read `subscribe`, `attachSocket`, `endAttempt`, `failAttempt`, `handleIncomingMessage`, `startHeartbeat`, `resetHeartbeatTimeout`, and `stopHeartbeat`. In `live/index.ts` read `connectTransport` and the `syncRequestFrame` and `requestSync` methods added by t04. In `ws_mount.rs` read the ping ticker: the server sends protocol pings, which browser code cannot observe. [^ws-mount]

## Symbol & Signature Contracts

Signatures are in chapter spec section 2.2.

Pruning:

- In the unsubscribe closure, when the last callback for a topic leaves, delete `lastEventIds` for that topic.
- In `handleIncomingMessage`, record `eventId` only when `subscriptions.has(topic)`.

Step 1, reproduce. Add the first liveness test from the blueprint and run it on the unchanged source. Record the result under Notes & Discoveries. If it passes, record the evidence and still complete step 2.

Step 2, binary liveness.

- Add `binaryHeartbeat?: () => WebSocketBinaryFrame` to `WebSocketClientOptions`.
- Track `lastInboundAt` for the current attempt; update it on every inbound frame in both modes.
- On open in binary mode with `binaryHeartbeat` set: start the interval and the timeout. Each interval tick sends `binaryHeartbeat()` through `sendBinary` only when no frame arrived since the previous tick.
- Every inbound binary frame restarts the timeout.
- Timeout expiry, in both modes: call `endAttempt(attempt, 4000)` and then `scheduleReconnect()`, without waiting for a close event.
- `LiveStateTransportOptions` omits `binaryHeartbeat` from the inherited options. `connectTransport` passes `() => this.syncRequestFrame()` from t04, so a probe records its own sync mark and its reply is handled as an ordinary snapshot.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| Frame for a topic after its last unsubscribe | No `lastEventIds` entry |
| Resubscribe to a pruned topic | The subscribe frame carries `lastEventId: null` |
| Busy binary room | No probe is sent |
| Quiet binary room | One probe per `heartbeatIntervalMs`; the reply is an unchanged snapshot, which t03 makes notification-free |
| No inbound frame for `heartbeatTimeoutMs` | `onConnectionChange(false)` fires once and a reconnect is scheduled with backoff |
| Binary mode without `binaryHeartbeat` | No timers run |
| `close()` | Both heartbeat timers are cleared |
| `binaryHeartbeat` throws | The error is caught and the attempt fails through `failAttempt` |

## Public-Seam Test Blueprint

In `tests/realtime.test.ts`, with fake timers and `MockWebSocket`:

- Pruning: subscribe to two topics, receive an event with `eventId` on each, unsubscribe one. `getLastEventId` is `null` for it and unchanged for the other. A late frame for the pruned topic leaves it `null`.
- Liveness reproduction: open a binary-mode client with `binaryHeartbeat` set, deliver nothing, advance 10 minutes. On the unchanged source `isConnected()` stays `true` and no second socket exists. After the fix a second socket is created.
- Probe cadence: with `heartbeatIntervalMs: 100`, a quiet socket receives one probe per interval; a socket that receives a frame each 50 ms receives none.
- JSON-mode timeout now reconnects without the mock emitting a close event.
- After `close()`, `vi.getTimerCount()` is zero.

In `tests/live.test.ts`, `describe("LiveState ticket transport")`:

- A connected `LiveStateClient` on a quiet `LiveSocket` sends a `SyncRequest` after the heartbeat interval. Delivering an equal snapshot calls no listener.
- With no reply, the client reports disconnected after the timeout, queues a later `mutate`, and requests a fresh ticket for the next attempt.

## Verification

Run from `src/ts/vertebra-client`:

```bash
bunx vitest run tests/realtime.test.ts tests/live.test.ts
bunx biome check . && bunx tsc --noEmit
```

## Acceptance Criteria

- The reproduction result on the unchanged source is recorded under Notes & Discoveries.
- All blueprint tests pass.
- Measurement for pruning: in a test, subscribe to 10000 distinct topics, deliver one event with an `eventId` on each, and unsubscribe all but one. Count the topics for which `getLastEventId` is non-null: 10000 before the change and 1 after.
- Measurement for liveness: time from last inbound frame to reconnect scheduling under fake timers is unbounded before the change and equals `heartbeatTimeoutMs` after.

## Notes & Discoveries

- A probe costs the server one snapshot encode per quiet interval per client. A lighter server ping opcode is listed in `planner-notes.md` under Root Spec Issues.
- Reproduction result: the liveness test fails on the unchanged source with `AssertionError: expected true to be false` at `expect(client.isConnected()).toBe(false)` after a binary-mode socket stays silent for 10 minutes; one socket exists and no timer runs.
- Measured, pruning: of 10000 topics with one event each, `getLastEventId` is non-null for 10000 after all but one unsubscribe before the change and for 1 after.
- Measured, liveness: the time from the last inbound frame to reconnect scheduling is unbounded before the change (connected after 600000 ms of silence) and equals `heartbeatTimeoutMs` after (connected at 249 ms, ended at 250 ms with `heartbeatTimeoutMs: 250`), in binary and JSON mode.
- The probe decision compares `lastInboundAt` with the previous tick time in milliseconds. A frame that arrives in the same millisecond as a tick or as the open counts as activity for the next interval, so the first probe after it goes out one interval later.
- The interval skips the probe unless the socket `readyState` is open, so `binaryHeartbeat` never records a sync mark for a frame that cannot be sent.
- The heartbeat timeout reconnects in JSON mode whenever the client is not manually closed, including a client opened by `connect()` with no subscriptions. The close-event path keeps its subscription check.
- `connectTransport` passes `() => this.syncRequestFrame(codec)`, using the signature t04 recorded. The "two sync requests outstanding" test from t04 lives in `tests/live.test.ts` as "matches each snapshot to the oldest outstanding sync request".
- `msUntilNext` in `tests/realtime.test.ts` returns `null` once no timer is pending. The t01 limit tests stepped 60000 single-millisecond advances, exceeded the 5 second test timeout on a loaded host, and the timed-out loop kept advancing the shared fake clock under later tests.

[^research]: [Branch hot-path and naming review](../../../../../research/native-hot-paths_20261128.md), section 12 item 5.
[^ws-mount]: [`ws_mount.rs`](../../../../../../../src/rs/vertebra-http/src/ws_mount.rs).
