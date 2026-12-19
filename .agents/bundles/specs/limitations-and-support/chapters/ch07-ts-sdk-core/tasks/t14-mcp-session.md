---
type: Task
id: "t14"
chapter_id: ch07-ts-sdk-core
title: "Constrain session fallback and forward call options"
description: "Constrain session fallback and forward call options through the TypeScript client API."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: ["t13"]
read_set: ["src/ts/vertebra-client/src/agent/mcp.ts:171-218","src/ts/vertebra-client/src/agent/mcp.ts:237-285","src/ts/vertebra-client/src/agent/mcp.ts:543-585","src/ts/vertebra-client/src/agent/mcp_protocol.ts:227-250","src/ts/vertebra-client/tests/agent/mcp.test.ts:139-159"]
files: ["src/ts/vertebra-client/src/agent/mcp.ts","src/ts/vertebra-client/src/agent/mcp_protocol.ts"]
tests: ["src/ts/vertebra-client/tests/agent/mcp.test.ts"]
estimated_loc: 220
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
# Constrain session fallback and forward call options

## Objective & Scope Boundary

Constrain session fallback and forward call options. Limit edits to the listed modules and their public regression suite.[^seam]

## Bounded Read Manifest

- `src/ts/vertebra-client/src/agent/mcp.ts:171-218`
- `src/ts/vertebra-client/src/agent/mcp.ts:237-285`
- `src/ts/vertebra-client/src/agent/mcp.ts:543-585`
- `src/ts/vertebra-client/src/agent/mcp_protocol.ts:227-250`
- `src/ts/vertebra-client/tests/agent/mcp.test.ts:139-159`

## Contracts & Edge Cases

Only auto mode may fall back during negotiation. Add HTTP 404, 405 and 501 to existing unsupported 400 handling, excluding recognized stateless errors. For -32022 require an advertised common version. Never fall back on auth, abort, malformed success or application RPC failure. Initialize once. Add trailing options: MCPCallOptions = {} to listTools, listResources, listPrompts, readResource, getPrompt, listSkills and getSkill. Forward meta and signal. Add credentials?: RequestCredentials to MCPClientOptions for POST and owned DELETE, default same-origin. Keep manual redirects.

Keep negotiation state local until `initialize` succeeds, forward `options.signal` into `requireSkills()`, and consolidate repetitive fetch mocks in `tests/agent/mcp.test.ts` via `mockFetchSequence` + `it.each`.

## Test Matrix

Assert ordered methods and negotiated versions with no duplicate tool execution. Check explicit modes, auth, incompatible versions, metadata, credentials and abort.

## Verification

```sh
cd src/ts/vertebra-client
bun run test tests/agent/mcp.test.ts
bunx biome check src/agent/mcp.ts src/agent/mcp_protocol.ts tests/agent/mcp.test.ts
bun run typecheck
```

## Acceptance Criteria

- [x] Assert ordered methods and negotiated versions with no duplicate tool execution. Check explicit modes, auth, incompatible versions, metadata, credentials and abort.
- [x] The focused suite and both TypeScript projects pass without skipped regression cases.
