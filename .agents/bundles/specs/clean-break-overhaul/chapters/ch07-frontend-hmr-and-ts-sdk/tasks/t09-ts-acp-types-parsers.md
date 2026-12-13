---
type: Task
id: "ch07:t09"
chapter_id: ch07-frontend-hmr-and-ts-sdk
title: "Extract ACP wire types, error class, and parsers into src/acp/{types,parsers}.ts"
description: "Extract ACP protocol v1 constants, wire interfaces, and ACPClientError into src/acp/types.ts and frame/message parsers into src/acp/parsers.ts reusing shared JSON-RPC error parsing from agent/json.ts."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: characterization
depends_on:
  - "ch07:t05"
read_set:
  - "src/ts/vertebra-client/src/acp.ts:1-385"
  - "src/ts/vertebra-client/src/acp.ts:386-810"
  - "src/ts/vertebra-client/src/agent/json.ts:1-24"
  - "src/ts/vertebra-client/tests/acp.test.ts:1-100"
files:
  - src/ts/vertebra-client/src/acp/types.ts
  - src/ts/vertebra-client/src/acp/parsers.ts
tests:
  - src/ts/vertebra-client/tests/acp.test.ts
estimated_loc: 245
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: c53f4172
sources:
  - id: ts-acp
    resource: "repo:src/ts/vertebra-client/src/acp.ts::ACPClient"
    title: "ACP protocol version 1 client, constants, types, and parsers"
  - id: ts-agent-json
    resource: "repo:src/ts/vertebra-client/src/agent/json.ts::rpcObject"
    title: "Shared agent JSON-RPC object and error utilities"
tags:
  - typescript
  - acp
  - refactoring
---

# Task ch07:t09 — Extract ACP wire types, error class, and parsers into `src/acp/{types,parsers}.ts`

## Objective & Scope Boundary

Begin splitting the 1,627-LOC `src/ts/vertebra-client/src/acp.ts`[^ts-acp] monolith by extracting wire declarations and parsers into two cohesive submodules:

1. `src/ts/vertebra-client/src/acp/types.ts` — all exported ACP v1 constants, internal JSON-RPC error code constants, wire types/interfaces, and `ACPClientError`.
2. `src/ts/vertebra-client/src/acp/parsers.ts` — all validation, URL token query helpers, WebSocket payload decoding, and ACP response/update/permission parsers, reusing `extractJsonRpcErrorObject` and `rpcObject` from `../agent/json`[^ts-agent-json].

Do not modify `src/ts/vertebra-client/src/acp.ts` in this task (`ch07:t10` moves `ACPClient` into `src/acp/client.ts` with the synchronous notification fast path and converts `src/acp.ts` into the thin re-export barrel preserving `./dist/acp.js`).

## Bounded Read Manifest

- `src/ts/vertebra-client/src/acp.ts:1-385` — ACP constants, exported wire types/interfaces, and `ACPClientError`.
- `src/ts/vertebra-client/src/acp.ts:386-810` — validation helpers, payload decoder, `parse*` functions, `buildClientCapabilities`, and `extractRpcError`.
- `src/ts/vertebra-client/src/agent/json.ts:1-25` — `rpcObject` and `extractJsonRpcErrorObject`.
- `src/ts/vertebra-client/tests/acp.test.ts:1-100` — existing ACP test suite imports and fixtures.

## Contracts & Edge Cases

- **`src/ts/vertebra-client/src/acp/types.ts`**:
  - Export all public constants: `ACP_PROTOCOL_VERSION`, `ACP_AUTH_REQUIRED`, `ACP_RESOURCE_NOT_FOUND`, `ACP_UNSUPPORTED_PROTOCOL_VERSION`, `ACP_REQUEST_CANCELLED`, `ACP_DEFAULT_CONNECT_TOKEN_PARAM`.
  - Export internal protocol constants for `parsers.ts` and `client.ts`: `JSONRPC_PARSE_ERROR`, `JSONRPC_INVALID_REQUEST`, `JSONRPC_METHOD_NOT_FOUND`, `JSONRPC_INVALID_PARAMS`, `JSONRPC_INTERNAL_ERROR`, `DEFAULT_REQUEST_TIMEOUT_MS`, `DEFAULT_CONNECT_TIMEOUT_MS`, `WS_OPEN`, `WS_CLOSED`.
  - Export all 46 public ACP TypeScript types/interfaces (`ACPStopReason` through `ACPClientOptions`), `ACPClientError`, and internal `RequestId` / `PendingRequest`.
- **`src/ts/vertebra-client/src/acp/parsers.ts`**:
  - Export `requestKey`, `isValidRequestId`, `isStopReason`, `optionalNullableString`, `validatePositiveFinite`, `validateConnectTokenParam`, `appendQueryParameter`, `decodeSocketPayload`, `parseImplementationInfo`, `parseAgentCapabilities`, `parseAuthMethods`, `parseConfigOptions`, `parseSessionModes`, `parseSessionUpdate`, `parseUsage`, `parsePermissionRequest`, `normalizePermissionOutcome`, `buildClientCapabilities`, and `extractRpcError`.
  - Implement `extractRpcError(rawError: unknown): ACPClientError` using `extractJsonRpcErrorObject(rawError)` from `../agent/json`: when an error object has a valid integer code and non-empty message, return `new ACPClientError(parsed.message, { code: parsed.code, data: parsed.data })`; fall back cleanly to `"ACP error"` when message is empty and `JSONRPC_INTERNAL_ERROR` when code is missing/non-integer (preserving exact existing behavior for partial error objects).
  - Initialize `let cachedTextDecoder: TextDecoder | undefined;` lazily inside `decodeSocketPayload` (`cachedTextDecoder ??= new TextDecoder()`) rather than at module evaluation time so binary WebSocket frames incur zero per-frame allocations without adding a top-level side effect under `"sideEffects": false`.
- Keep every function under Biome cognitive complexity `<= 25` with strict `noUncheckedIndexedAccess` compliance.

## Test Matrix

Add unit characterization checks in `src/ts/vertebra-client/tests/acp.test.ts`:

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| `extractRpcError` structured and fallback inputs | Call `extractRpcError` from `../src/acp/parsers` with valid JSON-RPC error, empty message error, missing code object, and primitive string | Produces exact `ACPClientError` `code`, `message`, and `data` matching prior behavior |
| `decodeSocketPayload` text and binary frames | Pass string, `ArrayBuffer`, and sliced `Uint8Array` view | Decodes UTF-8 accurately without reading outside `byteOffset..byteOffset + byteLength` |
| Existing ACP test suite | Run full `tests/acp.test.ts` | Zero regressions |

## Verification

```bash
bun --cwd src/ts/vertebra-client run lint
bun --cwd src/ts/vertebra-client run typecheck
bun --cwd src/ts/vertebra-client run test -- tests/acp.test.ts
```

## Acceptance Criteria

- `src/ts/vertebra-client/src/acp/types.ts` and `src/ts/vertebra-client/src/acp/parsers.ts` extract all ACP wire types, constants, `ACPClientError`, and frame parsers cleanly.
- `extractRpcError` delegates standard JSON-RPC error parsing to `extractJsonRpcErrorObject` from `src/agent/json.ts`, and `decodeSocketPayload` lazily caches a shared `TextDecoder` without a module-evaluation side effect.
- `bun run lint`, `bun run typecheck`, and `tests/acp.test.ts` pass with zero errors.
