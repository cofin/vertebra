---
type: Task
id: "ch01-naming-sweep:t06"
chapter_id: ch01-naming-sweep
title: "Rename all 14 TypeScript Mcp*/A2a* SDK symbols to MCP*/A2A* and sync bundle"
description: "Rename all 14 TypeScript client SDK MCP and A2A types and classes to uppercase acronym casing, update Vitest suites, and rebuild dist/ and server/_js/bundle/."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: characterization
depends_on: []
read_set:
  - "src/ts/vertebra-client/src/agent/mcp_protocol.ts:35-66"
  - "src/ts/vertebra-client/src/agent/mcp.ts:1-60"
  - "src/ts/vertebra-client/src/agent/a2a.ts:1-40"
  - "src/ts/vertebra-client/src/agent/a2a.ts:90-115"
  - "src/ts/vertebra-client/src/agent/index.ts:1-15"
  - "src/ts/vertebra-client/src/index.ts:1-20"
  - "src/ts/vertebra-client/src/webmcp.ts:1-45"
  - "src/ts/vertebra-client/tests/agent/mcp.test.ts:1-35"
  - "src/ts/vertebra-client/tests/agent/a2a.test.ts:1-35"
files:
  - src/ts/vertebra-client/src/agent/mcp_protocol.ts
  - src/ts/vertebra-client/src/agent/mcp.ts
  - src/ts/vertebra-client/src/agent/a2a.ts
  - src/ts/vertebra-client/src/agent/index.ts
  - src/ts/vertebra-client/src/index.ts
  - src/ts/vertebra-client/src/webmcp.ts
tests:
  - src/ts/vertebra-client/tests/agent/mcp.test.ts
  - src/ts/vertebra-client/tests/agent/a2a.test.ts
estimated_loc: 155
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-ts-mcp-proto
    resource: src/ts/vertebra-client/src/agent/mcp_protocol.ts
    title: "TypeScript MCP protocol types and errors"
  - id: src-ts-a2a
    resource: src/ts/vertebra-client/src/agent/a2a.ts
    title: "TypeScript A2A client"
  - id: src-ts-webmcp
    resource: src/ts/vertebra-client/src/webmcp.ts
    title: "WebMCP registration wrapper"
tags:
  - naming
  - typescript
  - agent
  - mcp
  - a2a
---

# Task t06 — Rename all 14 TypeScript Mcp*/A2a* SDK symbols to MCP*/A2A* and sync bundle

## Objective & Scope Boundary

Rename all 14 `Mcp*` and `A2a*` TypeScript SDK types and classes to `MCP*` and `A2A*` across `src/ts/vertebra-client/src/` [^src-ts-mcp-proto] [^src-ts-a2a] [^src-ts-webmcp] and tests, then run `make ts-build` to regenerate `dist/` and `src/py/vertebra/server/_js/bundle/` with zero aliases.

## Bounded Read Manifest

- `src/ts/vertebra-client/src/agent/mcp_protocol.ts:35-66` — `McpMode`, `McpInputMethod`, `McpCallback`, `McpInputHandler`, `McpClientError` (`this.name`), `McpInputPending`.
- `src/ts/vertebra-client/src/agent/mcp.ts:1-60` — `McpClient`, `McpCallOptions`, `McpClientOptions`, `McpTask`.
- `src/ts/vertebra-client/src/agent/a2a.ts:1-40` and `90-115` — `A2aClientOptions`, `A2aMessageInput`, `A2aMethod`, `A2aClient`.
- `src/ts/vertebra-client/src/agent/index.ts:1-15` and `src/ts/vertebra-client/src/index.ts:1-20` — barrel exports.
- `src/ts/vertebra-client/src/webmcp.ts:1-45` — `McpClient` and `McpClientOptions` imports.
- `src/ts/vertebra-client/tests/agent/mcp.test.ts:1-35` and `a2a.test.ts:1-35` — unit test imports and error assertions.

## Contracts & Edge Cases

- Rename all 14 TypeScript symbols with zero compatibility exports:
  - `McpClient` -> `MCPClient`
  - `McpClientError` -> `MCPClientError` (also update `this.name = "MCPClientError"` in `mcp_protocol.ts:49`)
  - `McpInputPending` -> `MCPInputPending`
  - `McpCallOptions` -> `MCPCallOptions`
  - `McpClientOptions` -> `MCPClientOptions`
  - `McpTask` -> `MCPTask`
  - `McpCallback` -> `MCPCallback`
  - `McpInputHandler` -> `MCPInputHandler`
  - `McpInputMethod` -> `MCPInputMethod`
  - `McpMode` -> `MCPMode`
  - `A2aClient` -> `A2AClient`
  - `A2aClientOptions` -> `A2AClientOptions`
  - `A2aMessageInput` -> `A2AMessageInput`
  - `A2aMethod` -> `A2AMethod`
- Keep camelCase helper functions (`encodeMcpHeaderValue`, `parseMcpJsonRpcResponse`) unchanged because they are not class or type renames in the register.
- Run `make ts-build` after edits so `src/ts/vertebra-client/dist/` and `src/py/vertebra/server/_js/bundle/` stay in sync.

## Test Matrix

- TypeScript Biome lint and `tsc` typecheck (`tsconfig.json` and `tsconfig.test.json`).
- Full Vitest suite including `tests/agent/mcp.test.ts` and `tests/agent/a2a.test.ts` verifying `MCPClientError.name === "MCPClientError"`.

## Verification

```bash
make ts-build
make lint-ts
make ts-test
```

## Acceptance Criteria

- Zero occurrences of the 14 old `Mcp*`/`A2a*` type or class names remain in `src/ts/vertebra-client/src/` or `tests/`.
- `src/py/vertebra/server/_js/bundle/` reflects the freshly built `MCP*`/`A2A*` client exports.
- All verification commands exit `0`.

[^src-ts-mcp-proto]: `src/ts/vertebra-client/src/agent/mcp_protocol.ts` — TypeScript MCP protocol types and errors.
[^src-ts-a2a]: `src/ts/vertebra-client/src/agent/a2a.ts` — TypeScript A2A client.
[^src-ts-webmcp]: `src/ts/vertebra-client/src/webmcp.ts` — WebMCP registration wrapper.
