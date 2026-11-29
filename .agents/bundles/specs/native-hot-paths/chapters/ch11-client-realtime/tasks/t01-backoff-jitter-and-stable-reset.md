---
type: Task
id: native-hot-paths:ch11:t01
chapter_id: ch11-client-realtime
title: Jitter after cap and stable-open reset
description: Apply equal jitter after the backoff cap and reset reconnect attempts only after a connection stays open.
status: draft
state: completed
priority: high
verification_strategy: unit
worksheet_format: full
planning_quality: standard
planning_degraded_reason: null
depends_on: []
read_set:
  - src/ts/vertebra-client/src/client/retry.ts
  - src/ts/vertebra-client/src/internal/reconnect.ts
  - src/ts/vertebra-client/src/websocket.ts
  - src/ts/vertebra-client/src/sse.ts
  - src/ts/vertebra-client/src/hmr/index.ts
  - src/ts/vertebra-client/tests/unit/client.test.ts
  - src/ts/vertebra-client/tests/realtime.test.ts
files:
  - src/ts/vertebra-client/src/client/retry.ts
  - src/ts/vertebra-client/src/internal/reconnect.ts
  - src/ts/vertebra-client/src/websocket.ts
  - src/ts/vertebra-client/src/sse.ts
  - src/ts/vertebra-client/src/hmr/index.ts
tests:
  - src/ts/vertebra-client/tests/unit/client.test.ts
  - src/ts/vertebra-client/tests/realtime.test.ts
estimated_loc: 150
plan_revision: 1
plan_commit: null
commit: 8bb5661b
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Branch hot-path and naming review, section 12 item 1
  - id: retry
    resource: src/ts/vertebra-client/src/client/retry.ts
    title: Backoff delay helper
tags: [typescript-client, reconnect, backoff]
---
# t01 — Jitter after cap and stable-open reset

## Objective & Scope Boundary

Clients stop retrying in lockstep at the cap, and a server that accepts then closes is retried with growing delay. [^research] The task changes `computeBackoffDelay`, `ReconnectScheduler`, and its three callers. It does not change heartbeat logic or `lastEventIds`; t08 owns those.

## Bounded Read Manifest

Read the files in `read_set`. In `websocket.ts` read `attachSocket`, `endAttempt`, `failAttempt`, `scheduleReconnect`, and `close`. In `sse.ts` read `connect`, `close`, and `cleanupEventSource`. In `hmr/index.ts` read `onOpen`, the close handler, `scheduleReconnect`, and `destroy`.

## Symbol & Signature Contracts

Signatures are in chapter spec section 2.2. [^retry]

- `computeBackoffDelay`: `capped = Math.min(baseDelayMs * 2 ** attempt, maxDelayMs)`; return `capped / 2 + Math.random() * (capped / 2)`.
- `ReconnectScheduler.opened()`: start one timer of `stableAfterMs`; when it fires, set attempts to zero. With `stableAfterMs <= 0`, set attempts to zero at once.
- `ReconnectScheduler.closed()`: clear the stability timer and keep the attempt count.
- `ReconnectScheduler.schedule()`: clear the stability timer, then behave as today.
- `ReconnectScheduler.cancel()`: clear both timers and set attempts to zero.
- `ReconnectScheduler.reset()` is deleted.
- `WebSocketClient`: pass `options.stableConnectionMs` to the scheduler; call `opened()` where `reset()` is called; call `closed()` in `endAttempt`.
- `SseClient`: pass `options.stableConnectionMs`; call `opened()` in `onopen`; call `closed()` in `cleanupEventSource`.
- `HotReloadClient`: call `opened()` in `onOpen` and `closed()` in its close handler; it uses the default stable period.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| `attempt` large enough that `2 ** attempt` is `Infinity` | Result stays in `[maxDelayMs / 2, maxDelayMs]` |
| Socket opens, closes after 1 s, repeatedly | Attempt count rises each cycle; scheduling stops at `maxReconnectAttempts` |
| Socket stays open past the stable period, then closes | Next delay is in `[baseDelayMs / 2, baseDelayMs]` |
| `close()` during the stable period | No timer remains; `vi.getTimerCount()` is zero |
| Clean server close with code 1000 | `closed()` clears the stability timer; no reconnect |

`HttpClient` retries also call `computeBackoffDelay`, so their minimum delay halves. Adjust any fake-timer advance in `tests/unit/client.test.ts` that assumed a floor of `initialDelay`.

## Public-Seam Test Blueprint

In `tests/unit/client.test.ts`, `describe("computeBackoffDelay")`:

- With `Math.random` mocked to 0 and to 0.999, attempt 0 at base 1000 returns 500 and about 1000.
- At attempt 10 with cap 5000, results span 2500 to 5000 and differ for different random values.
- Attempt 2000 returns a finite value at or below the cap.

In `tests/realtime.test.ts`, with fake timers and `MockWebSocket`:

- Accept-then-close: open each socket, close with code 4001 after 100 ms, repeat. Assert the gap before each new socket grows and that no socket is created after `maxReconnectAttempts`.
- Stable open: open, advance past `stableConnectionMs`, close with 4001. Assert the next socket appears within `baseDelayMs`.
- Ticket count: with `getAuthTicket` mocked, assert the mock is called once per attempt and at most `maxReconnectAttempts + 1` times in the accept-then-close run.
- `SseClient`: `MockEventSource` open then error inside the stable period keeps the delay growing.
- After `close()`, `vi.getTimerCount()` is zero.

## Verification

Run from `src/ts/vertebra-client`:

```bash
bunx vitest run tests/unit/client.test.ts tests/realtime.test.ts tests/live.test.ts
bunx biome check . && bunx tsc --noEmit
```

## Acceptance Criteria

- All tests above pass, and `tests/live.test.ts` still passes with `baseDelayMs: 10`.
- No caller of `ReconnectScheduler.reset` remains (`grep -rn "reconnect.reset" src` prints nothing).
- Measurement, run before and after from `src/ts/vertebra-client`:

```bash
bun -e 'import { computeBackoffDelay as d } from "./src/client/retry.ts"; const s = new Set(); for (let i = 0; i < 1000; i++) s.add(Math.round(d(8, 1000, 30000))); console.log("distinct delays at attempt 8:", s.size);'
```

Before the change the script prints 1. After the change it prints several hundred. Record both numbers under Notes & Discoveries.

## Notes & Discoveries

- Suppression `FP-TS-01` covers hand-rolled backoff in this package.
- Measured distinct rounded delays at attempt 8 over 1000 calls: before 1, after 971.
- `tests/unit/client.test.ts` holds no fake-timer advance tied to an `initialDelay` floor, so no `HttpClient` retry test needs adjusting.
- `computeBackoffDelay` returns `NaN` when `baseDelayMs` is 0 and the exponent overflows (`0 * Infinity`); the earlier formula did the same, and no caller passes a zero base.

[^research]: [Branch hot-path and naming review](../../../../../research/native-hot-paths_20261128.md), section 12 item 1.
[^retry]: [`retry.ts`](../../../../../../../src/ts/vertebra-client/src/client/retry.ts).
