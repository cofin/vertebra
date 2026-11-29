---
type: Task
id: native-hot-paths:ch11:t03
chapter_id: ch11-client-realtime
title: LiveState batch apply and single notify
description: Apply BatchPatch with one copy and one notification, skip no-op frames, and cache key to field id.
status: draft
state: completed
priority: high
verification_strategy: unit
worksheet_format: full
planning_quality: standard
planning_degraded_reason: null
depends_on: ["native-hot-paths:ch11:t02"]
read_set:
  - src/ts/vertebra-client/src/live/index.ts
  - src/ts/vertebra-client/tests/live.test.ts
  - src/ts/vertebra-client/tests/agent.test.ts
  - src/py/vertebra/framework/live.py
files:
  - src/ts/vertebra-client/src/live/index.ts
tests:
  - src/ts/vertebra-client/tests/live.test.ts
estimated_loc: 170
plan_revision: 1
plan_commit: null
commit: 8bb5661b
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Branch hot-path and naming review, section 12 item 2
  - id: live-py
    resource: src/py/vertebra/framework/live.py::StateDeltaFrame
    title: Python BATCH_PATCH wire layout
tags: [typescript-client, livestate, batch-patch]
---
# t03 — LiveState batch apply and single notify

## Objective & Scope Boundary

One inbound LiveState message costs at most one state copy and one listener pass, and frames that change nothing cost neither. [^research] The task changes `LiveStateClient` apply paths, `mutate`, and `notify`. It does not change connect ordering; t04 owns that.

## Bounded Read Manifest

Read `LiveStateClient` in full. Read `StateDeltaFrame.encode` and `decode` in `live.py` for the `BATCH_PATCH` layout `[0x08, state_id, timestamp_ns, value]`. [^live-py] Read the `WorkflowLiveSubscriber` test in `tests/agent.test.ts`, which drives `applyServerDelta`.

## Symbol & Signature Contracts

No public signature changes. `StateDeltaMessage` already carries `timestampNs` and `value`. The `BatchPatch` value layout is in chapter spec section 2.3.

- Add private `fieldIds: Map<string, number>` and private `fieldIdFor(key)`, which fills both `fieldIds` and `fieldIdToKey`. The constructor, `mutate`, snapshot apply, and batch apply all use it.
- `mutate`: when `Object.is(this.state[key], value)` holds, still tick, record the timestamp, and send or queue the delta, and skip the copy and the notification.
- `applyServerDelta`, `FieldSet` and `ObjectReplace`: after the timestamp check, skip the copy and the notification when the value is `Object.is`-equal to the current value.
- `applyServerDelta`, `FieldDelete`: skip the copy and the notification when the key is absent.
- `applyServerDelta`, `BatchPatch`: require `timestampNs` and a plain-object `value`, else return `false`. Call `hlc.receive` once. For each entry, resolve the field id through `fieldIdFor`, reject when `timestampNs` is less than the stored timestamp, else record the timestamp and stage the value. Create one new state object lazily on the first changed field, notify once, and return `true` when at least one field was accepted.
- Snapshot apply: notify only when the resulting state differs from the current one by key set or by `Object.is` on any value; keep the current object when nothing differs.
- The transport `onBinaryMessage` handler keeps routing `SyncResponse` to the replacing snapshot path and everything else to `applyServerDelta`.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| Server echo of a local write | Returns `true`; `getSnapshot()` identity is unchanged; no listener call |
| `BatchPatch` with 50 fields | One new state object; one listener call |
| `BatchPatch` where two fields are older than local writes | Those two keep local values; the rest apply; one listener call |
| `BatchPatch` with every field rejected | Returns `false`; no listener call |
| `BatchPatch` with `value` an array, `null`, or missing | Returns `false` |
| `BatchPatch` naming an unknown field | The field is added to state, as a snapshot does |
| `BatchPatch` for another `stateId` | Returns `false` |
| Snapshot equal to current state | No listener call; snapshot identity unchanged |

## Public-Seam Test Blueprint

In `tests/live.test.ts`, `describe("LiveStateClient and HLC synchronization")`, each test uses a `vi.fn()` listener:

- Echo: `mutate("score", 5)` then `applyServerDelta` with the returned delta. The listener is called once in total and `getSnapshot()` is the same object before and after the echo.
- Batch: a `BatchPatch` with 50 fields. The listener is called once and all 50 values are present.
- Batch last-write-wins: `mutate("score", 9, 2000n)`, then a `BatchPatch` stamped earlier with `score` and `title`. `score` stays 9 and `title` updates.
- Malformed batch values return `false` and leave state untouched.
- Equal snapshot through `applyServerDelta` with `SyncResponse` does not notify.
- Hash calls: spy is not possible on the module-local function, so assert behavior instead: 1000 `mutate` calls on one key produce 1000 deltas with the same `fieldId` equal to `fnv1aFieldId(key)`.

## Verification

Run from `src/ts/vertebra-client`:

```bash
bunx vitest run tests/live.test.ts tests/agent.test.ts
bunx biome check . && bunx tsc --noEmit
```

## Acceptance Criteria

- The tests above pass, and the existing `WorkflowLiveSubscriber` and ticket transport tests pass unchanged.
- Measurement, run before and after from `src/ts/vertebra-client`:

```bash
bun -e 'import { LiveStateClient, StateOpcode } from "./src/live/index.ts"; const init = Object.fromEntries(Array.from({ length: 200 }, (_, i) => ["f" + i, 0])); const c = new LiveStateClient("S", init); let calls = 0; c.subscribe(() => { calls++; }); const t0 = performance.now(); for (let i = 0; i < 20000; i++) { const d = c.mutate("f" + (i % 200), i); c.applyServerDelta(d); } console.log("ms:", (performance.now() - t0).toFixed(1), "listener calls:", calls); const ok = c.applyServerDelta({ opcode: StateOpcode.BatchPatch, stateId: c.stateId, timestampNs: (1n << 62n), value: init }); console.log("batch accepted:", ok);'
```

Before the change the script prints 40000 listener calls and `batch accepted: false`. After the change it prints 20000 listener calls, `batch accepted: true`, and a lower time. Record the numbers under Notes & Discoveries.

## Notes & Discoveries

- No Python or Rust path emits `BATCH_PATCH` today. This task makes the client ready; a server emitter is listed in `planner-notes.md` under Root Spec Issues.
- Measured over three runs each with the acceptance script: before 258.9 to 267.6 ms, 40000 listener calls, `batch accepted: false`; after 130.0 to 134.1 ms, 19999 listener calls, `batch accepted: true`.
- The script reports 19999 listener calls, one fewer than the 20000 the acceptance text states. Its first write is `mutate("f0", 0)` over an initial `f0` of 0, and the `mutate` contract skips the notification for an `Object.is`-equal value.
- `BatchPatch` calls `hlc.receive` before the per-field timestamp checks, so a batch that loses on every field still advances the local clock.
- A `BatchPatch` with an empty object value accepts no field and returns `false`.
- A field counts as unchanged only when the key is an own property of state, so a snapshot or batch that carries `undefined` for an absent key adds the key and notifies.

[^research]: [Branch hot-path and naming review](../../../../../research/native-hot-paths_20261128.md), section 12 item 2.
[^live-py]: [`live.py`](../../../../../../../src/py/vertebra/framework/live.py), `StateDeltaFrame`.
