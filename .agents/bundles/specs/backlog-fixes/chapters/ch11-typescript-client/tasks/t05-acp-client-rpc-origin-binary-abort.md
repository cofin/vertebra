---
type: Task
id: "ch11:t05"
chapter_id: ch11-typescript-client
title: "Add ACPClient fs/terminal RPC handlers, connectToken origin guard, binary frames, and abort cancel (#536)"
description: "Wire pluggable fs/* and terminal/* server RPC handlers with matching capability advertisement, enforce WSS/origin checks on connectToken, enable arraybuffer binaryType and Blob decoding, and send session/cancel on AbortSignal abort."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/ts/vertebra-client/src/acp/types.ts:27-37"
  - "src/ts/vertebra-client/src/acp/types.ts:283-324"
  - "src/ts/vertebra-client/src/acp/parsers.ts:137-175"
  - "src/ts/vertebra-client/src/acp/parsers.ts:462-475"
  - "src/ts/vertebra-client/src/acp/client.ts:289-435"
  - "src/ts/vertebra-client/src/acp/client.ts:573-664"
  - "src/ts/vertebra-client/src/acp/client.ts:839-879"
  - "src/py/vertebra/agent/acp/client.py:709-760"
files:
  - src/ts/vertebra-client/src/acp/types.ts
  - src/ts/vertebra-client/src/acp/parsers.ts
  - src/ts/vertebra-client/src/acp/client.ts
tests:
  - src/ts/vertebra-client/tests/acp.test.ts
estimated_loc: 165
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: acp-client
    resource: repo:src/ts/vertebra-client/src/acp/client.ts::ACPClient
    title: "ACPClient WebSocket lifecycle and server RPC dispatch"
  - id: acp-parsers
    resource: repo:src/ts/vertebra-client/src/acp/parsers.ts::buildClientCapabilities
    title: "ACPClient capability builder, URL query helper, and payload decoder"
  - id: acp-py-client
    resource: repo:src/py/vertebra/agent/acp/client.py::_handle_server_request
    title: "Python ACP reference fs/* and terminal/* handler contract"
tags:
  - typescript
  - acp
  - security
  - binary-frames
completed_at: 2026-12-16T02:15:17Z
blocked_reason: null
---

# Task ch11:t05 — Add ACPClient fs/terminal RPC handlers, connectToken origin guard, binary frames, and abort cancel (#536)

## Objective & Scope Boundary

Implement the first half of GitHub issue `#536`: pluggable `fs/*` and `terminal/*` client RPC handlers with capability synchronization, `connectToken` WSS/origin security guards, `arraybuffer` + `Blob` binary frame support, and `session/cancel` emission on `AbortSignal` abort. Streamable HTTP transport and reconnect follow in `ch11:t06`.

## Bounded Read Manifest

- `src/ts/vertebra-client/src/acp/types.ts:27-37` (`ACPClientCapabilities`)
- `src/ts/vertebra-client/src/acp/types.ts:283-324` (`ACPWebSocketLike`, `ACPClientOptions`)
- `src/ts/vertebra-client/src/acp/parsers.ts:137-175` (`validateConnectTokenParam`, `appendQueryParameter`, `decodeSocketPayload`)
- `src/ts/vertebra-client/src/acp/parsers.ts:462-475` (`buildClientCapabilities`)
- `src/ts/vertebra-client/src/acp/client.ts:289-435` (`loadSession`, `prompt`, `cancel`, `openSocket`)
- `src/ts/vertebra-client/src/acp/client.ts:573-664` (`sendRequest`, `handleRawMessage`)
- `src/ts/vertebra-client/src/acp/client.ts:839-879` (`handleServerRequest`)
- `src/py/vertebra/agent/acp/client.py:709-760` (authoritative `fs/*` and `terminal/*` parameter/return shapes)

## Contracts & Edge Cases

- **Client RPC handlers (`acp/types.ts`, `acp/client.ts`, `acp/parsers.ts`)**: Define `ACPFilesystemHandler` (`readTextFile?: (params: { sessionId: string; path: string; line?: number; limit?: number }) => string | { content: string } | Promise<string | { content: string }>`, `writeTextFile?: (params: { sessionId: string; path: string; content: string }) => void | Promise<void>`) and `ACPTerminalHandler` (`create`, `output`, `waitForExit`, `kill`, `release`) on `ACPClientOptions` (`filesystemHandler?`, `terminalHandler?`). In `buildClientCapabilities`, advertise `fs.readTextFile`, `fs.writeTextFile`, and `terminal` as `true` only when both requested (or omitted) and the corresponding handler method is registered. In `handleServerRequest`, dispatch `fs/read_text_file`, `fs/write_text_file`, `terminal/create`, `terminal/output`, `terminal/wait_for_exit`, `terminal/kill`, and `terminal/release` to registered handlers (returning `{"content": ...}` for reads and `-32601` when the handler is absent).
- **`connectToken` WSS/origin guard (`acp/types.ts`, `acp/parsers.ts`, `acp/client.ts`)**: Add `allowedOrigins?: readonly string[]` and `allowInsecureLoopback?: boolean` to `ACPClientOptions`. When `connectToken` is set, validate the resolved target URL before appending the token. Require `wss:` (or `ws:` on loopback `localhost`/`127.0.0.1`/`[::1]` only when `allowInsecureLoopback: true`) and reject embedded credentials (`username`/`password`). Also require the HTTP origin (`https:`/`http:` + host) to match `allowedOrigins`, defaulting to same-origin when `globalThis.location` exists. Remove the raw string-concat fallback in `appendQueryParameter` for invalid URLs and throw `TypeError` instead.
- **Binary frames & `Blob` (`acp/types.ts`, `acp/parsers.ts`, `acp/client.ts`)**: Add optional `binaryType?: BinaryType` to `ACPWebSocketLike`, set `socket.binaryType = "arraybuffer"` in `openSocket` (when writable on the socket), and handle `Blob` frames in `handleRawMessage` via `await rawData.arrayBuffer()` -> `decodeSocketPayload` before JSON parsing.
- **Abort cancellation (`acp/client.ts`)**: When `options.signal` aborts an active `prompt()` or `loadSession()`, send a best-effort `session/cancel` notification (`{ sessionId }`) before rejecting with `ACP_REQUEST_CANCELLED`. Support `signal?: AbortSignal` on `connect(signal?: AbortSignal)`.

## Test Matrix

- Extend `src/ts/vertebra-client/tests/acp.test.ts` with tests verifying:
  - `fs/read_text_file`, `fs/write_text_file`, `terminal/create`, `terminal/output`, `terminal/wait_for_exit`, `terminal/kill`, and `terminal/release` dispatch, capability advertisement alignment, and `-32601` rejection when handlers are omitted.
  - `connectToken` rejects plaintext `ws://` (unless loopback + `allowInsecureLoopback`) and disallowed origins, and rejects unparseable URLs.
  - `socket.binaryType = "arraybuffer"` is set and `ArrayBuffer`, `Uint8Array`, and `Blob` frames decode cleanly.
  - Aborting `prompt()` or `loadSession()` sends `session/cancel` for that `sessionId` and rejects cleanly.

## Verification

```bash
cd src/ts/vertebra-client && bun run lint && bun run typecheck && NODE_OPTIONS="--localstorage-file=${TMPDIR:-/tmp}/vertebra-vitest-localstorage" bunx vitest run tests/acp.test.ts
```

## Acceptance Criteria

- Client RPCs, `connectToken` origin/WSS checks, binary `Blob` frames, and abort-triggered `session/cancel` pass in `tests/acp.test.ts`.
- `bun run lint` and `bun run typecheck` pass with zero errors.
