---
type: Task
id: "ch11:t02"
chapter_id: ch11-typescript-client
title: "Retain SSE id/retry fields, fragment-safe SseClient URLs, and WebSocket error/close hooks (#533)"
description: "Parse id and retry fields in readSseEvents, preserve #fragment and deduplicate lastEventIdParam in SseClient, isolate SSE listener errors, and add WebSocketClient onError/onClose hooks, auth rejection reporting, and Blob binary frame support."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/ts/vertebra-client/src/internal/sse_events.ts:5-98"
  - "src/ts/vertebra-client/src/sse.ts:4-52"
  - "src/ts/vertebra-client/src/sse.ts:100-172"
  - "src/ts/vertebra-client/src/websocket.ts:25-61"
  - "src/ts/vertebra-client/src/websocket.ts:183-262"
  - "src/ts/vertebra-client/src/websocket.ts:302-420"
files:
  - src/ts/vertebra-client/src/internal/sse_events.ts
  - src/ts/vertebra-client/src/sse.ts
  - src/ts/vertebra-client/src/websocket.ts
tests:
  - src/ts/vertebra-client/tests/realtime.test.ts
estimated_loc: 190
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: sse-events
    resource: repo:src/ts/vertebra-client/src/internal/sse_events.ts::readSseEvents
    title: "Fetch SSE event parser"
  - id: sse-client
    resource: repo:src/ts/vertebra-client/src/sse.ts::SseClient
    title: "EventSource SSE client"
  - id: ws-client
    resource: repo:src/ts/vertebra-client/src/websocket.ts::WebSocketClient
    title: "Managed WebSocket pub/sub client"
tags:
  - typescript
  - sse
  - websocket
  - realtime
completed_at: 2026-12-16T02:04:12Z
blocked_reason: null
---

# Task ch11:t02 — Retain SSE id/retry fields, fragment-safe SseClient URLs, and WebSocket error/close hooks (#533)

## Objective & Scope Boundary

Fix SSE field parsing, `SseClient` URL/callback gaps, and `WebSocketClient` error/close/binary handling for GitHub issue `#533` across `internal/sse_events.ts`, `sse.ts`, and `websocket.ts`, with tests in `tests/realtime.test.ts`. Keep existing 2-arg `readSseEvents` callers compatible.

## Bounded Read Manifest

- `src/ts/vertebra-client/src/internal/sse_events.ts:5-98` (`readSseEvents` line parser and dispatch)
- `src/ts/vertebra-client/src/sse.ts:4-52` (`SseClientOptions` and constructor)
- `src/ts/vertebra-client/src/sse.ts:100-172` (`connect`, `buildConnectionUrl`, `attachEventListener`)
- `src/ts/vertebra-client/src/websocket.ts:25-61` (`WebSocketClientOptions`, `PubSubWireFrame`)
- `src/ts/vertebra-client/src/websocket.ts:183-262` (`publish`, `connect`, `openManaged`)
- `src/ts/vertebra-client/src/websocket.ts:302-420` (`onmessage`, `onclose`, `onerror`, `sendFrame`, `handleIncomingMessage`)

## Contracts & Edge Cases

- **SSE `id:` and `retry:` retention (`internal/sse_events.ts`)**: Update `readSseEvents` to track `id:` (ignoring values containing `\0` per WHATWG SSE spec) and non-negative integer `retry:` fields, passing `{ id?: string; retry?: number }` as an optional 3rd parameter to `onEvent` and invoking optional `onLastEventId?: (id: string) => void` / `onRetry?: (retryMs: number) => void` callbacks on `SseEventReadOptions`. Do not reset `lastEventId` between events unless a new `id:` field arrives.
- **`SseClient` URL and callbacks (`sse.ts`)**: Fix `buildConnectionUrl` using `URL` (preserving `#fragment` and replacing any existing `lastEventIdParam` parameter via `searchParams.set`, falling back cleanly for relative paths). Add `onError?: (error: unknown) => void`, `onConnectionChange?: (connected: boolean) => void`, and `onReconnectExhausted?: () => void` to `SseClientOptions`. Wrap each handler call in `attachEventListener` with `try/catch` (forwarding errors to `onError`) so one failing listener does not block subsequent listeners, and check `es.onerror` when `reconnect.schedule` returns `false` to trigger `onReconnectExhausted`.
- **`WebSocketClient` hooks, send status, auth errors, & `Blob` (`websocket.ts`)**: Add `onError?: (error: unknown) => void`, `onClose?: (event: { code: number; reason: string }) => void`, and `onReconnectExhausted?: () => void` to `WebSocketClientOptions`. Wire `socket.onerror` to invoke `onError` and fail the attempt cleanly, and invoke `onClose` inside `socket.onclose` / `endAttempt`. Update `publish` and `sendFrame` to return `boolean` (`false` when disconnected or in binary mode) instead of dropping silently. Surface invalid ticket/token format in `openManaged` via `onError` instead of returning `null` silently (distinguishing an intentional `null` from a malformed credential). Decode incoming `Blob` binary frames via `event.data.arrayBuffer().then(...)` when `onBinaryMessage` is configured, and wrap subscriber callbacks in `handleIncomingMessage` with `try/catch`.

## Test Matrix

- Extend `src/ts/vertebra-client/tests/realtime.test.ts` with tests covering:
  - `readSseEvents` preserving `id:` (including null-byte exclusion) and integer `retry:` fields via both the 3rd callback argument and options callbacks.
  - `SseClient.buildConnectionUrl` replacing existing `lastEventId` query params and preserving `#fragment`, plus listener exception isolation, `onError`, `onConnectionChange`, and `onReconnectExhausted`.
  - `WebSocketClient` `onError`, `onClose`, `publish()` boolean return when disconnected, error reporting on invalid ticket/token format, and `Blob` binary frame delivery to `onBinaryMessage`.

## Verification

```bash
cd src/ts/vertebra-client && bun run lint && bun run typecheck && NODE_OPTIONS="--localstorage-file=${TMPDIR:-/tmp}/vertebra-vitest-localstorage" bunx vitest run tests/realtime.test.ts
```

## Acceptance Criteria

- Issue `#533` acceptance criteria pass in `tests/realtime.test.ts`.
- Existing `MCPClient`, `A2AClient`, and `AgentStreamClient` callers of `readSseEvents` compile and pass unchanged.
