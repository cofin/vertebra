---
type: Task
id: "t10"
chapter_id: ch08-ts-framework-adapters
title: "Bind React realtime listeners"
description: "All four helpers stop independently and leave caller transports usable."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: ["t06"]
read_set: ["src/ts/vertebra-client/src/react/index.tsx:35-97","src/ts/vertebra-client/tests/react.test.ts:255-306","src/ts/vertebra-client/src/websocket.ts:150-172","src/ts/vertebra-client/src/sse.ts:75-104","src/ts/vertebra-client/src/live/index.ts:242-262","src/ts/vertebra-client/src/acp/client.ts:238-248"]
files: ["src/ts/vertebra-client/src/react/index.tsx"]
tests: ["src/ts/vertebra-client/tests/react.test.ts"]
estimated_loc: 190
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: f3527a1a
sources:
  - id: seam0
    resource: "repo:src/ts/vertebra-client/src/react/index.tsx::ClientProvider"
    title: "ClientProvider"
tags: [typescript, adapters]
---
# Bind React realtime listeners

## Objective & Scope Boundary

Bind React realtime listeners. Keep changes within the declared paths for the final adapter release.[^seam0]

## Bounded Read Manifest

- `src/ts/vertebra-client/src/react/index.tsx:35-97`
- `src/ts/vertebra-client/tests/react.test.ts:255-306`
- `src/ts/vertebra-client/src/websocket.ts:150-172`
- `src/ts/vertebra-client/src/sse.ts:75-104`
- `src/ts/vertebra-client/src/live/index.ts:242-262`
- `src/ts/vertebra-client/src/acp/client.ts:238-248`

## Contracts & Edge Cases

Prefix each name with use as in useSubscription. Expose `Subscription<T>(client: WebSocketClient, topic: string, handler: (data: T, frame: PubSubWireFrame<T>) => void)`, `Sse<T>(client: SseClient, event: string, handler: SseEventHandler<T>)`, `LiveState<S extends Record<string, unknown>>(client: LiveStateClient<S>, handler: (state: Readonly<S>) => void)` and `ACP(client: ACPClient, handler: ACPUpdateHandler)`. Each accepts optional final `signal?: AbortSignal` and returns an idempotent `() => void` disposer. Use type-only imports. Attach through subscribe, on, subscribe plus getSnapshot, and onUpdate respectively. Deliver the initial live snapshot once. Preserve metadata and session IDs. Borrow clients without opening or closing them. Skip server and pre-aborted calls. Release abort and data listeners on stop, abort and teardown. Suppress queued callbacks and unwind failed setup. Use an effect keyed by client, selector, handler and signal. Return a stable ref-backed cleanup. Release before replacement and handle strict remount.

Store `handler` in `useRef` (key `useEffect` on `[client, selector, signal]`, NOT `handler`) and use `WebSocketClient`'s non-closing borrow mode from `ch07:t10`.

## Test Matrix

Exercise every helper in the framework harness. Deliver a topic frame, two SSE messages sharing an ID, live and ACP updates. Dispose one consumer, abort another and tear down twice. Test server rendering, pre-abort and remount. Assert original arguments, no late calls, no lingering listeners or timers and zero close calls.

## Verification

Run from the repository root.

```sh
cd src/ts/vertebra-client && bun run test tests/react.test.ts && bun run typecheck && bunx biome check src/react/index.tsx tests/react.test.ts
```

## Acceptance Criteria

- [ ] All four helpers stop independently and leave caller transports usable.
