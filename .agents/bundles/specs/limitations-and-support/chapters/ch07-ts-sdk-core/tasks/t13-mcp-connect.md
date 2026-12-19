---
type: Task
id: "t13"
chapter_id: ch07-ts-sdk-core
title: "Isolate MCP negotiation from caller abort"
description: "Isolate MCP negotiation from caller abort through the TypeScript client API."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: ["t08"]
read_set: ["src/ts/vertebra-client/src/agent/mcp.ts:55-103","src/ts/vertebra-client/src/agent/mcp.ts:230-305","src/ts/vertebra-client/src/agent/mcp.ts:527-541","src/ts/vertebra-client/tests/agent/mcp.test.ts:922-942"]
files: ["src/ts/vertebra-client/src/agent/mcp.ts"]
tests: ["src/ts/vertebra-client/tests/agent/mcp.test.ts"]
estimated_loc: 195
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 08cea3cd
sources:
  - id: seam
    resource: "repo:src/ts/vertebra-client/src/agent/mcp.ts::MCPClient"
    title: "MCPClient"
tags: [typescript, client]
---
# Isolate MCP negotiation from caller abort

## Objective & Scope Boundary

Isolate MCP negotiation from caller abort. Limit edits to the listed modules and their public regression suite.[^seam]

## Bounded Read Manifest

- `src/ts/vertebra-client/src/agent/mcp.ts:55-103`
- `src/ts/vertebra-client/src/agent/mcp.ts:230-305`
- `src/ts/vertebra-client/src/agent/mcp.ts:527-541`
- `src/ts/vertebra-client/tests/agent/mcp.test.ts:922-942`

## Contracts & Edge Cases

Start one negotiation per generation with an internal AbortController. Race each waiter through raceWithAbort with its own signal. Pre-abort starts nothing. A departing waiter never cancels peers or sends its method. Clear only the matching promise on settlement. close() aborts internal negotiation, invalidates late completions and terminates a locally created session at most once. Supplied session IDs and injected transport functions are borrowed. Never close borrowed resources. Reset local state even if DELETE fails.

## Test Matrix

Hold initialization behind a deferred response. Abort first and later callers separately. Assert one handshake and only surviving RPCs. Exercise failure then retry, close during negotiation, late completion and repeated close with supplied session.

## Verification

```sh
cd src/ts/vertebra-client
bun run test tests/agent/mcp.test.ts
bunx biome check src/agent/mcp.ts tests/agent/mcp.test.ts
bun run typecheck
```

## Acceptance Criteria

- [x] Hold initialization behind a deferred response. Abort first and later callers separately. Assert one handshake and only surviving RPCs. Exercise failure then retry, close during negotiation, late completion and repeated close with supplied session.
- [x] The focused suite and both TypeScript projects pass without skipped regression cases.
