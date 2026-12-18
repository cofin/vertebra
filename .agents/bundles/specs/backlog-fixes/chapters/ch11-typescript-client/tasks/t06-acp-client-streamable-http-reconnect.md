---
type: Task
id: "ch11:t06"
chapter_id: ch11-typescript-client
title: "Add ACPClient Streamable HTTP transport and reconnect support (#536)"
description: "Support transport: 'websocket' | 'http' | 'auto' in ACPClient with POST JSON-RPC, GET SSE notification/request streaming, DELETE session close, and bounded reconnects matching Python ACPMount."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch11:t05"
  - "ch11:t02"
read_set:
  - "src/ts/vertebra-client/src/acp/types.ts:296-323"
  - "src/ts/vertebra-client/src/acp/client.ts:141-235"
  - "src/ts/vertebra-client/src/acp/client.ts:421-505"
  - "src/ts/vertebra-client/src/acp/client.ts:568-655"
  - "src/ts/vertebra-client/src/acp.ts:1-55"
  - "src/ts/vertebra-client/src/index.ts:1-55"
  - "src/py/vertebra/agent/acp/routes.py:177-480"
  - "src/ts/vertebra-client/src/internal/sse_events.ts:27-98"
files:
  - src/ts/vertebra-client/src/acp/types.ts
  - src/ts/vertebra-client/src/acp/client.ts
  - src/ts/vertebra-client/src/acp.ts
  - src/ts/vertebra-client/src/index.ts
tests:
  - src/ts/vertebra-client/tests/acp.test.ts
estimated_loc: 170
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: cfd95a95f
sources:
  - id: acp-client
    resource: repo:src/ts/vertebra-client/src/acp/client.ts::ACPClient
    title: "ACPClient transport lifecycle"
  - id: acp-mount-py
    resource: repo:src/py/vertebra/agent/acp/routes.py::ACPMount
    title: "Python ACPMount Streamable HTTP POST/GET/DELETE protocol"
tags:
  - typescript
  - acp
  - streamable-http
  - reconnect
completed_at: 2026-12-16T15:18:27Z
blocked_reason: null
---

# Task ch11:t06 — Add ACPClient Streamable HTTP transport and reconnect support (#536)

## Objective & Scope Boundary

Complete GitHub issue `#536` by adding Streamable HTTP transport (`POST` JSON-RPC, `GET` `text/event-stream` with `acp-session-id` and `Last-Event-ID`, `DELETE` on `close()`) and configurable WebSocket/HTTP reconnects to `ACPClient` matching Python `ACPMount`, and export new `ACPFilesystemHandler`/`ACPTerminalHandler`/`ACPTransportMode` types from both `src/acp.ts` and the root entrypoint `src/index.ts`. Depends on `ch11:t05` and `ch11:t02`.

## Bounded Read Manifest

- `src/ts/vertebra-client/src/acp/types.ts:296-323` (`ACPClientOptions`)
- `src/ts/vertebra-client/src/acp/client.ts:141-235` (`connect`, `close`, `initialize`)
- `src/ts/vertebra-client/src/acp/client.ts:421-505` (`openSocket`, `createSocket`)
- `src/ts/vertebra-client/src/acp/client.ts:568-655` (`sendNotification`, `sendRequest`, `sendFrame`)
- `src/ts/vertebra-client/src/acp.ts:1-55` (ACP barrel re-exports)
- `src/ts/vertebra-client/src/index.ts:1-55` (root entrypoint ACP re-exports mirroring `./acp`)
- `src/py/vertebra/agent/acp/routes.py:177-480` (`ACPMount._handle_http`, `acp-session-id`, `202`/`200`/SSE)
- `src/ts/vertebra-client/src/internal/sse_events.ts:27-98` (`readSseEvents` `id`/`retry` support from `ch11:t02`)

## Contracts & Edge Cases

- **Streamable HTTP options (`acp/types.ts`, `acp.ts`, `index.ts`)**: Add `transport?: "websocket" | "http" | "auto"` (default `"websocket"` for backward compatibility), `httpUrl?: string`, `headers?: Record<string, string>`, `fetch?: typeof fetch`, `autoReconnect?: boolean`, `maxReconnectAttempts?: number`, and `onReconnect?: () => void` to `ACPClientOptions`. Re-export `ACPFilesystemHandler`, `ACPTerminalHandler`, and `ACPTransportMode` from `src/acp.ts` and mirror those type exports in `src/index.ts`.
- **Streamable HTTP protocol (`acp/client.ts`)**: In HTTP mode (or when `"auto"` falls back from WebSocket failure on `http:`/`https:` URLs), `initialize()` sends `POST` with `content-type: application/json` and `accept: application/json, text/event-stream` and stores the returned `acp-session-id` header. It then opens a background `GET` SSE reader (`Accept: text/event-stream`, `acp-session-id`, and `Last-Event-ID` on reconnect) via `readSseEvents` to dispatch `session/update` notifications and server RPC requests. Outbound requests and notifications send `POST` with `acp-session-id` (`202` empty for notifications, JSON-RPC or SSE for requests). `close()` aborts the GET SSE stream and sends `DELETE` with `acp-session-id` best-effort.
- **Reconnect support (`acp/client.ts`)**: Enable `ReconnectScheduler` (`src/internal/reconnect.ts`) when `autoReconnect` is true and an active WebSocket or HTTP GET SSE stream closes unexpectedly. Re-establish the socket or GET SSE stream (preserving `Last-Event-ID` in HTTP mode) until `close()` is called or `maxReconnectAttempts` is reached. Allow `connect()` to reopen when `state === "idle"` or reconnecting.

## Test Matrix

- Extend `src/ts/vertebra-client/tests/acp.test.ts` with tests verifying:
  - `transport: "http"` performs `POST initialize` capturing `acp-session-id`, opens `GET` SSE with `Accept: text/event-stream` + `acp-session-id`, dispatches `session/update` frames from SSE, sends `202` notifications, and issues `DELETE` on `close()`.
  - `transport: "auto"` falls back to Streamable HTTP when WebSocket connect fails on an HTTP-capable endpoint.
  - `autoReconnect: true` reconnects unexpected WebSocket closes and resumes HTTP SSE streams with `Last-Event-ID`.

## Verification

```bash
cd src/ts/vertebra-client && bun run lint && bun run typecheck && NODE_OPTIONS="--localstorage-file=${TMPDIR:-/tmp}/vertebra-vitest-localstorage" bunx vitest run tests/acp.test.ts
```

## Acceptance Criteria

- Issue `#536` acceptance criteria pass in `tests/acp.test.ts` for both WebSocket and Streamable HTTP transports.
- `bun run lint` and `bun run typecheck` pass with zero errors.
