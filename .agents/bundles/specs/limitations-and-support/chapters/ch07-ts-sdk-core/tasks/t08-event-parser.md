---
type: Task
id: "t08"
chapter_id: ch07-ts-sdk-core
title: "Reject invalid fetch event streams"
description: "Reject invalid fetch event streams through the TypeScript client API."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set: ["src/ts/vertebra-client/src/internal/sse_events.ts:5-55","src/ts/vertebra-client/tests/realtime.test.ts:976-996"]
files:
  - "src/ts/vertebra-client/src/internal/sse_events.ts"
  - "src/ts/vertebra-client/src/agent/mcp_protocol.ts"
tests:
  - "src/ts/vertebra-client/tests/sse_events.test.ts"
estimated_loc: 95
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 53b0e2f2
sources:
  - id: seam
    resource: "repo:src/ts/vertebra-client/src/internal/sse_events.ts::readSseEvents"
    title: "readSseEvents"
tags: [typescript, client]
---
# Reject invalid fetch event streams

## Objective & Scope Boundary

Reject invalid fetch event streams. Limit edits to the listed modules and their public regression suite.[^seam]

## Bounded Read Manifest

- `src/ts/vertebra-client/src/internal/sse_events.ts:5-55`
- `src/ts/vertebra-client/tests/realtime.test.ts:976-996`

## Contracts & Edge Cases

Before acquiring a reader require response.ok, a body and media type text/event-stream after stripping parameters and folding case. Cancel invalid unlocked bodies and throw TypeError before callbacks. Give pre-abort precedence. Preserve split UTF-8, multiline data, empty ID reset, inherited IDs and retry metadata. Cancel and release on abort or callback failure and detach listeners.

Check `response.ok` in `mcp_protocol.ts:194` (`consumeRpcSse`) before `readSseEvents` so `MCPClient.negotiate()` catches `MCPClientError` instead of raw `TypeError`.

## Test Matrix

Assert no delivery on failed status, missing body or deceptive media type. Accept charset and mixed case. Split multibyte input and verify release after rejection and abort.

## Verification

```sh
cd src/ts/vertebra-client
bun run test tests/realtime.test.ts
bunx biome check src/internal/sse_events.ts tests/realtime.test.ts
bun run typecheck
```

## Acceptance Criteria

- [ ] Assert no delivery on failed status, missing body or deceptive media type. Accept charset and mixed case. Split multibyte input and verify release after rejection and abort.
- [ ] The focused suite and both TypeScript projects pass without skipped regression cases.
