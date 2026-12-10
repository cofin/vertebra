---
type: Task
id: "ch02-ts-client-http-and-docs:t01"
chapter_id: ch02-ts-client-http-and-docs
title: "Add TypeScript ACPClient in @vertebra/client and sync bundle"
description: "Implement WebSocket ACPClient with session lifecycle, streamed update handlers, and mid-turn permission callbacks in src/ts/vertebra-client/src/acp.ts, export from @vertebra/client, test with Vitest, and rebuild bundle."
worksheet_format: full
status: stable
state: pending
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/ts/vertebra-client/src/index.ts:1-110"
  - "src/ts/vertebra-client/src/agent/mcp.ts:1-100"
  - "src/ts/vertebra-client/package.json:1-80"
  - "src/py/vertebra/agent/acp/models.py:45-290"
files:
  - src/ts/vertebra-client/src/acp.ts
  - src/ts/vertebra-client/src/index.ts
  - src/ts/vertebra-client/package.json
  - src/ts/vertebra-client/tsup.config.ts
tests:
  - src/ts/vertebra-client/tests/acp.test.ts
estimated_loc: 260
plan_revision: 1
plan_commit: d9d180cf
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
completed_at: null
blocked_reason: null
sources:
  - id: src-ts-index
    resource: src/ts/vertebra-client/src/index.ts
    title: "@vertebra/client root exports"
tags:
  - acp
  - typescript
---

# Task t01: Add TypeScript ACPClient in @vertebra/client and sync bundle

## Objective & Scope Boundary

Implement a typed browser WebSocket `ACPClient` in `src/ts/vertebra-client/src/acp.ts` matching the Python `ACPService` wire contract, export it from `@vertebra/client`, and rebuild the bundled client assets. Do not modify Python ACP server modules.

## Bounded Read Manifest

- `src/ts/vertebra-client/src/index.ts:1-110`: Root SDK exports.
- `src/ts/vertebra-client/src/agent/mcp.ts:1-100`: Existing agent client conventions and error types.
- `src/ts/vertebra-client/package.json:1-80`: Subpath export map.
- `src/py/vertebra/agent/acp/models.py:45-290`: Authoritative ACP JSON-RPC wire schemas.

## Symbol & Signature Contracts

- Export `ACPClient`, `ACPClientOptions`, `ACPSessionUpdate`, `ACPPermissionRequest`, `ACPPermissionOutcome`, and `ACPPlanEntry` from `src/ts/vertebra-client/src/acp.ts` and `src/ts/vertebra-client/src/index.ts`.
- Support single-use WebSocket connect tokens via query parameter, bidirectional JSON-RPC correlation, `initialize()`, `newSession()`, `loadSession()`, `listSessions()`, `prompt()`, `cancel()`, `setMode()`, `setConfigOption()`, and server-initiated `session/request_permission` callbacks.

## Edge Cases & Error Semantics

- Reject batch array frames and null-ID requests with protocol errors.
- Reject all pending outbound request promises when the underlying WebSocket closes or errors.

## Public-Seam Test Blueprint

- Add `src/ts/vertebra-client/tests/acp.test.ts` testing handshake, streamed `session/update` chunks, mid-turn `session/request_permission` approve/reject/cancel, session reload, and disconnect cleanup over a fake WebSocket double.

## Verification

```bash
make lint-ts
make ts-test
make ts-build
```

## Acceptance Criteria

- [ ] `ACPClient` is exported from `@vertebra/client` and built cleanly into the synced bundle.
- [ ] All Vitest, Biome, and TypeScript checks pass.

## Notes & Discoveries

- Aligns wire fields (`sessionUpdate`, `toolCallId`, `optionId`, `stopReason`) strictly with `src/py/vertebra/agent/acp/models.py`.
