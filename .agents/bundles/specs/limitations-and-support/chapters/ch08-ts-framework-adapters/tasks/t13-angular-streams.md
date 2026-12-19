---
type: Task
id: "t13"
chapter_id: ch08-ts-framework-adapters
title: "Bind Angular realtime listeners"
description: "All four helpers stop independently and leave caller transports usable."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: ["t09"]
read_set: ["src/ts/vertebra-client/src/angular/index.ts:42-112","src/ts/vertebra-client/tests/angular.test.ts:261-284","src/ts/vertebra-client/src/websocket.ts:150-172","src/ts/vertebra-client/src/sse.ts:75-104","src/ts/vertebra-client/src/live/index.ts:242-262","src/ts/vertebra-client/src/acp/client.ts:238-248"]
files: ["src/ts/vertebra-client/src/angular/index.ts"]
tests: ["src/ts/vertebra-client/tests/angular.test.ts"]
estimated_loc: 190
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: f3527a1a
sources:
  - id: seam3
    resource: "repo:src/ts/vertebra-client/src/angular/index.ts::provideVertebra"
    title: "provideVertebra"
tags: [typescript, adapters]
---
# Bind Angular realtime listeners

## Objective & Scope Boundary

Bind Angular realtime listeners. Keep changes within the declared paths for the final adapter release.[^seam3]

## Bounded Read Manifest

- `src/ts/vertebra-client/src/angular/index.ts:42-112`
- `src/ts/vertebra-client/tests/angular.test.ts:261-284`
- `src/ts/vertebra-client/src/websocket.ts:150-172`
- `src/ts/vertebra-client/src/sse.ts:75-104`
- `src/ts/vertebra-client/src/live/index.ts:242-262`
- `src/ts/vertebra-client/src/acp/client.ts:238-248`

## Contracts & Edge Cases

Prefix each name with inject as in injectSubscription. Expose `Subscription<T>(client: WebSocketClient, topic: string, handler: (data: T, frame: PubSubWireFrame<T>) => void)`, `Sse<T>(client: SseClient, event: string, handler: SseEventHandler<T>)`, `LiveState<S extends Record<string, unknown>>(client: LiveStateClient<S>, handler: (state: Readonly<S>) => void)` and `ACP(client: ACPClient, handler: ACPUpdateHandler)`. Each accepts optional final `signal?: AbortSignal` and returns an idempotent `() => void` disposer. Use type-only imports. Attach through subscribe, on, subscribe plus getSnapshot, and onUpdate respectively. Deliver the initial live snapshot once. Preserve metadata and session IDs. Borrow clients without opening or closing them. Skip server and pre-aborted calls. Release abort and data listeners on stop, abort and teardown. Suppress queued callbacks and unwind failed setup. Register with the current DestroyRef and unregister the destroy hook on manual stop.

Reuse `src/internal/realtime_binding.ts` and `WebSocketClient`'s non-closing borrow mode from `ch07:t10`.

## Test Matrix

Exercise every helper in the framework harness. Deliver a topic frame, two SSE messages sharing an ID, live and ACP updates. Dispose one consumer, abort another and tear down twice. Test server rendering, pre-abort and remount. Assert original arguments, no late calls, no lingering listeners or timers and zero close calls.

## Verification

Run from the repository root.

```sh
cd src/ts/vertebra-client && bun run test tests/angular.test.ts && bun run typecheck && bunx biome check src/angular/index.ts tests/angular.test.ts
```

## Acceptance Criteria

- [x] All four helpers stop independently and leave caller transports usable.
