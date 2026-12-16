---
type: Task
id: "ch11:t03"
chapter_id: ch11-typescript-client
title: "Fix ApexOfflineOutbox BigInt HLC overflow and LiveStateClient action/delete gaps (#534)"
description: "Replace float64 HLC multiplication in ApexOfflineOutbox with BigInt packing, and wire ActionCall/ActionResult, ObjectReplace, deleteField(), HLC counter rollover, and transport hooks in LiveStateClient."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on:
  - "ch11:t02"
read_set:
  - "src/ts/vertebra-client/src/apex/index.ts:32-120"
  - "src/ts/vertebra-client/src/live/index.ts:5-93"
  - "src/ts/vertebra-client/src/live/index.ts:167-273"
  - "src/ts/vertebra-client/src/live/index.ts:283-361"
  - "src/ts/vertebra-client/src/live/index.ts:450-566"
  - "src/ts/vertebra-client/tests/live.test.ts:210-235"
files:
  - src/ts/vertebra-client/src/apex/index.ts
  - src/ts/vertebra-client/src/live/index.ts
tests:
  - src/ts/vertebra-client/tests/apex.test.ts
  - src/ts/vertebra-client/tests/live.test.ts
estimated_loc: 185
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: apex-outbox
    resource: repo:src/ts/vertebra-client/src/apex/index.ts::ApexOfflineOutbox
    title: "APEX offline mutation outbox and HLC generation"
  - id: live-state
    resource: repo:src/ts/vertebra-client/src/live/index.ts::LiveStateClient
    title: "LiveState binary delta client and HLC"
tags:
  - typescript
  - apex
  - livestate
  - hlc
completed_at: 2026-12-16T02:10:06Z
blocked_reason: null
---

# Task ch11:t03 — Fix ApexOfflineOutbox BigInt HLC overflow and LiveStateClient action/delete gaps (#534)

## Objective & Scope Boundary

Eliminate IEEE-754 float64 HLC precision overflow in `ApexOfflineOutbox` and complete `ActionCall`/`ActionResult`, field-less `ObjectReplace`, `deleteField()`, HLC rollover, and transport callbacks in `LiveStateClient` for GitHub issue `#534`. Depends on `ch11:t02` (which adds `onError` to `WebSocketClientOptions`).

## Bounded Read Manifest

- `src/ts/vertebra-client/src/apex/index.ts:32-120` (`ApexOfflineMutationEntry`, `ApexOfflineOutbox.nextHlc`)
- `src/ts/vertebra-client/src/live/index.ts:5-93` (`StateOpcode`, `HybridLogicalClock`)
- `src/ts/vertebra-client/src/live/index.ts:167-273` (`LiveStateTransportOptions`, `connectTransport`)
- `src/ts/vertebra-client/src/live/index.ts:283-361` (`mutate`, `batchMutate`, `applyServerDelta`)
- `src/ts/vertebra-client/src/live/index.ts:450-566` (`applySingleDeltaToDraft`, `notify`)
- `src/ts/vertebra-client/tests/live.test.ts:210-235` (existing per-field `ObjectReplace` assertion)

## Contracts & Edge Cases

- **`ApexOfflineOutbox` BigInt HLC (`apex/index.ts`)**: Change `ApexOfflineMutationEntry.hlcTimestamp` to `bigint | number` (emitting `bigint`: `(BigInt(this.lastWallMs) << 16n) | BigInt(this.logicalCounter)` from `nextHlc`, rolling `lastWallMs += 1` and resetting `logicalCounter = 0` when `logicalCounter` reaches `0xffff`). Update `mutationId` formatting to `${regionId}:${itemName}:${hlcTimestamp}` (which works with `bigint`) so consecutive same-millisecond mutations at 2026 Unix timestamps (`> 1.7e12` ms) are monotonic and collision-free.
- **`LiveStateClient` `deleteField()` (`live/index.ts`)**: Add `deleteField<K extends keyof TState & string>(key: K, nowMs?: bigint): StateDeltaMessage` which ticks HLC, stamps `fieldTimestamps`, deletes `key` from a shallow-cloned `this.state` when present, emits `StateOpcode.FieldDelete`, queues offline when disconnected, and notifies subscribers on change.
- **`ObjectReplace` (`live/index.ts`)**: Preserve per-field `StateOpcode.ObjectReplace` (`0x03`) semantics in `applySingleDeltaToDraft` when `delta.fieldId !== undefined` so `LiveStateClient` stays wire-compatible with `src/py/vertebra/framework/realtime/live.py:359-368` and existing `src/ts/vertebra-client/tests/live.test.ts:216-218`. Run whole-state replacement with `delta.value` only when `delta.fieldId === undefined && isFieldRecord(delta.value)` (requiring `delta.timestampNs !== undefined` and `delta.timestampNs >= maxFieldTimestamp`).
- **`ActionCall` & `ActionResult` (`live/index.ts`)**: Add `callAction<TResult = unknown>(action: string, payload?: unknown, options?: { timeoutMs?: number; signal?: AbortSignal }): Promise<TResult>` using `StateOpcode.ActionCall` (`0x06`) with a monotonic `bigint` `callId`, `fieldId: fnv1aFieldId(action)`, and pending promise map resolved/rejected when `StateOpcode.ActionResult` (`0x07`) arrives (with `callId` match, timeout, and `AbortSignal` cleanup).
- **HLC rollover & transport hooks (`live/index.ts`)**: In `HybridLogicalClock.tick()` and `receive()`, when `logical` overflows `0xffff`, increment `wallMs = (wallMs + 1n) & HLC_WALL_MASK` and reset `logical = 0` instead of saturating at `0xffff`. Expose `isConnected(): boolean`, `onConnectionChange?: (connected: boolean) => void`, and `onError?: (error: unknown) => void` on `LiveStateTransportOptions` and wire them in `connectTransport()`, wrapping `notify()` listener calls in `try/catch` (forwarding exceptions to `onError` when present).

## Test Matrix

- Extend `src/ts/vertebra-client/tests/apex.test.ts` with tests verifying monotonic, collision-free `hlcTimestamp` and `mutationId` values across rapid mutations at 2026 Unix timestamps (`1_797_000_000_000` ms) and `0xffff` counter rollover.
- Extend `src/ts/vertebra-client/tests/live.test.ts` with tests verifying `deleteField()` (`FieldDelete` emission + local state removal + offline queue), preserved per-field `ObjectReplace` (`fieldId !== undefined`) alongside field-less whole-state `ObjectReplace` (`fieldId === undefined && isFieldRecord(value)`), `callAction()` / `ActionResult` round-trip, rejection on error/timeout/abort, `HybridLogicalClock` rollover past `0xffff`, and `onConnectionChange`/`onError` callbacks.

## Verification

```bash
cd src/ts/vertebra-client && bun run lint && bun run typecheck && NODE_OPTIONS="--localstorage-file=${TMPDIR:-/tmp}/vertebra-vitest-localstorage" bunx vitest run tests/apex.test.ts tests/live.test.ts
```

## Acceptance Criteria

- Issue `#534` acceptance criteria pass in `tests/apex.test.ts` and `tests/live.test.ts`.
- `bun run lint` and `bun run typecheck` pass with zero errors.
