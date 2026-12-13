---
type: Task
id: "ch07:t06"
chapter_id: ch07-frontend-hmr-and-ts-sdk
title: "Deduplicate abort and JSON-RPC error helpers across agent/mcp_protocol.ts, agent/mcp.ts, and webmcp.ts"
description: "Replace duplicated cross-realm AbortSignal, combineSignals, abortableDelay, and JSON-RPC error parsing helpers in agent/mcp_protocol.ts, agent/mcp.ts, and webmcp.ts with imports from internal/abort.ts and agent/json.ts."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch07:t05"
read_set:
  - "src/ts/vertebra-client/src/agent/json.ts:1-24"
  - "src/ts/vertebra-client/src/agent/mcp_protocol.ts:168-235"
  - "src/ts/vertebra-client/src/agent/mcp_protocol.ts:255-341"
  - "src/ts/vertebra-client/src/agent/mcp.ts:1-90"
  - "src/ts/vertebra-client/src/agent/mcp.ts:200-270"
  - "src/ts/vertebra-client/src/agent/mcp.ts:635-666"
  - "src/ts/vertebra-client/src/webmcp.ts:1-20"
  - "src/ts/vertebra-client/src/webmcp.ts:145-182"
  - "src/ts/vertebra-client/src/webmcp.ts:420-505"
  - "src/ts/vertebra-client/src/webmcp.ts:540-570"
  - "src/ts/vertebra-client/tests/webmcp.jsdom.test.ts:1-25"
  - "src/ts/vertebra-client/tests/agent/mcp.test.ts:1-30"
files:
  - src/ts/vertebra-client/src/agent/mcp_protocol.ts
  - src/ts/vertebra-client/src/agent/mcp.ts
  - src/ts/vertebra-client/src/webmcp.ts
tests:
  - src/ts/vertebra-client/tests/agent/mcp.test.ts
  - src/ts/vertebra-client/tests/webmcp.jsdom.test.ts
estimated_loc: 135
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: c53f4172
sources:
  - id: ts-mcp-proto
    resource: "repo:src/ts/vertebra-client/src/agent/mcp_protocol.ts::parseMcpJsonRpcResponse"
    title: "MCP JSON-RPC protocol helpers"
  - id: ts-mcp
    resource: "repo:src/ts/vertebra-client/src/agent/mcp.ts::MCPClient"
    title: "MCP client transport and task polling"
  - id: ts-webmcp
    resource: "repo:src/ts/vertebra-client/src/webmcp.ts::registerWebMCPTools"
    title: "WebMCP manifest fetch, registration, and confirmation loop"
tags:
  - typescript
  - deduplication
  - mcp
  - webmcp
---

# Task ch07:t06 — Deduplicate abort and JSON-RPC error helpers across `agent/mcp_protocol.ts`, `agent/mcp.ts`, and `webmcp.ts`

## Objective & Scope Boundary

Remove all duplicated cross-realm abort, signal-combining, delay, and JSON-RPC error parsing helpers from `src/ts/vertebra-client/src/agent/mcp_protocol.ts`[^ts-mcp-proto], `src/ts/vertebra-client/src/agent/mcp.ts`[^ts-mcp], and `src/ts/vertebra-client/src/webmcp.ts`[^ts-webmcp], wiring every site to `src/internal/abort.ts` and `src/agent/json.ts` created in `ch07:t05`. Preserve all public exports on `@vertebra/client/agent`, `@vertebra/client/webmcp`, and root `src/index.ts`.

## Bounded Read Manifest

- `src/ts/vertebra-client/src/internal/abort.ts:1-115` — shared abort helpers from `ch07:t05`.
- `src/ts/vertebra-client/src/agent/json.ts:1-24` — `extractJsonRpcErrorObject` from `ch07:t05`.
- `src/ts/vertebra-client/src/agent/mcp_protocol.ts:168-235` and `255-341` — `mcpEnvelope` and duplicated abort/delay helpers.
- `src/ts/vertebra-client/src/agent/mcp.ts:1-90`, `200-270`, and `635-666` — `combinePollSignals`, `dispatchPost`, `post`, and `pollTask`.
- `src/ts/vertebra-client/src/webmcp.ts:1-20`, `145-182`, `420-505`, and `540-570` — `forwardAbort`, private `fetchWithCrossRealmSignal`, `combineCallSignals`, and confirmation fetch calls.
- `src/ts/vertebra-client/tests/webmcp.jsdom.test.ts:1-25` and `src/ts/vertebra-client/tests/agent/mcp.test.ts:1-30` — direct test imports of `isRequestCompatibleSignal` and `mcpTaskDelay`.

## Contracts & Edge Cases

- **`src/ts/vertebra-client/src/agent/mcp_protocol.ts`**:
  - Delete local `AbortSignalCtor`, `cachedRequestSignalCtor`, `abortReason`, `assertNotAborted`, `isRequestCompatibleSignal`, `raceWithAbort`, and `mcpTaskDelay`.
  - Use `extractJsonRpcErrorObject(frame.error)` from `./json` inside `mcpEnvelope` (still validating `(id !== undefined && frame.id != null && frame.id !== id) || "result" in frame` and throwing `new MCPClientError(errObj.message, { code: errObj.code, status, data: errObj.data })`).
- **`src/ts/vertebra-client/src/agent/mcp.ts`**:
  - Import `{ abortableDelay, assertNotAborted, combineSignals, isRequestCompatibleSignal, raceWithAbort } from "../internal/abort"` and `{ type JsonObject, rpcIdentifier, rpcObject } from "./json"`.
  - Delete local `combinePollSignals`; call `combineSignals(deadline, options.signal)` in `pollTask` and `abortableDelay(..., signal)` instead of `mcpTaskDelay`.
  - Keep `JSON.stringify({ jsonrpc: "2.0", id, method, params })` inline in `post(...)` at line 257.
- **`src/ts/vertebra-client/src/webmcp.ts`**:
  - Import `{ assertNotAborted, combineSignals, forwardAbort, isRequestCompatibleSignal, raceWithAbort } from "./internal/abort"`.
  - Import only `{ MCP_CONFIRMATION_REQUIRED_CODE, MCP_CONFIRMATION_TOKEN_META_KEY }` from `./agent/mcp_protocol`.
  - Delete local `forwardAbort` and `combineCallSignals`.
  - Keep `fetchWithCrossRealmSignal` private inside `src/webmcp.ts` backed by shared `assertNotAborted`, `isRequestCompatibleSignal`, and `raceWithAbort` from `./internal/abort`.
  - Replace `combineCallSignals(ctx.toolSignal, execOptions?.signal)` with `combineSignals(ctx.toolSignal, execOptions?.signal)`.
- **Test imports**:
  - Update `tests/webmcp.jsdom.test.ts` to import `isRequestCompatibleSignal` from `../src/internal/abort`.
  - Update `tests/agent/mcp.test.ts` to import `abortableDelay` from `../../src/internal/abort` (updating the `mcpTaskDelay` test references to `abortableDelay`).
- Preserve identical error messages, status codes, cross-realm jsdom signal behavior, and cleanup semantics.

## Test Matrix

| Case | Test File | Expected Outcome |
| --- | --- | --- |
| Full MCP stateless/session/task/SSE suite | `tests/agent/mcp.test.ts` | All MCP protocol, task polling, abortable delay, and confirmation tests pass |
| Cross-realm jsdom WebMCP suite | `tests/webmcp.jsdom.test.ts` | Cross-realm `AbortSignal` manifest fetch, tool execution, confirmation retry, and disposal pass with zero leaked listeners |
| Zero duplicate helper definitions | `src/agent/mcp_protocol.ts`, `src/agent/mcp.ts`, `src/webmcp.ts` | No local `combinePollSignals`, `combineCallSignals`, `forwardAbort`, `raceWithAbort`, or `cachedRequestSignalCtor` definitions remain |

## Verification

```bash
bun --cwd src/ts/vertebra-client run lint
bun --cwd src/ts/vertebra-client run typecheck
bun --cwd src/ts/vertebra-client run test -- tests/agent/mcp.test.ts tests/webmcp.jsdom.test.ts
```

## Acceptance Criteria

- All duplicated abort, signal-combining, and JSON-RPC error helpers in `agent/mcp_protocol.ts`, `agent/mcp.ts`, and `webmcp.ts` are consolidated onto `internal/abort.ts` and `agent/json.ts`, while `fetchWithCrossRealmSignal` stays private in `webmcp.ts` and `src/ts/vertebra-client/src/agent/mcp.ts:257` stays inline.
- All public exports in `src/agent/index.ts`, `src/webmcp.ts`, and `src/index.ts` remain unchanged.
- `bun run lint`, `bun run typecheck`, `tests/agent/mcp.test.ts`, and `tests/webmcp.jsdom.test.ts` pass with zero errors.
