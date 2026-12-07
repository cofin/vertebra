---
type: Task
id: "ch12-tooling-enforcement:t05"
chapter_id: ch12-tooling-enforcement
title: "Split agent/index.ts into one file per client"
description: "Pure move of McpClient, A2aClient, AgentStreamClient, and WorkflowLiveSubscriber into their own modules with index.ts re-exporting, and the matching test split."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: characterization
depends_on:
  - "ch12-tooling-enforcement:t03"
read_set:
  - "src/ts/vertebra-client/src/agent/index.ts"
  - "src/ts/vertebra-client/src/index.ts"
  - "src/ts/vertebra-client/tsup.config.ts"
  - "src/ts/vertebra-client/package.json"
files:
  - "src/ts/vertebra-client/src/agent/index.ts"
  - "src/ts/vertebra-client/src/agent/mcp.ts"
  - "src/ts/vertebra-client/src/agent/a2a.ts"
  - "src/ts/vertebra-client/src/agent/stream.ts"
  - "src/ts/vertebra-client/src/agent/workflow.ts"
  - "src/ts/vertebra-client/src/agent/json.ts"
  - "src/ts/vertebra-client/tests/agent.test.ts"
  - "src/ts/vertebra-client/tests/agent/mcp.test.ts"
  - "src/ts/vertebra-client/tests/agent/a2a.test.ts"
  - "src/ts/vertebra-client/tests/agent/stream.test.ts"
  - "src/ts/vertebra-client/tests/agent/workflow.test.ts"
tests:
  - "src/ts/vertebra-client/tests/agent/mcp.test.ts"
  - "src/ts/vertebra-client/tests/agent/a2a.test.ts"
  - "src/ts/vertebra-client/tests/agent/stream.test.ts"
  - "src/ts/vertebra-client/tests/agent/workflow.test.ts"
estimated_loc: 1300
plan_revision: 2
plan_commit: a75234db
state_revision: 2
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T11:30:14Z"
last_verified_commit: bbb63edb
last_reviewed_commit: null
verification_evidence: "src/agent/*.ts all <= 606 lines; dist/agent/index.d.ts 17/17 export parity; 47/47 agent tests passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T11:30:14Z"
commit: bbb63edb
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md
    title: "Scout audit: TypeScript Client, Tools, and Lint Enforcement"
  - id: ts-agent
    resource: src/ts/vertebra-client/src/agent/index.ts
    title: "MCP, A2A, agent stream, and workflow clients"
  - id: ts-agent-test
    resource: src/ts/vertebra-client/tests/agent.test.ts
    title: "Agent client tests"
  - id: tsup
    resource: src/ts/vertebra-client/tsup.config.ts
    title: "Bundle entry points"
  - id: ts-package
    resource: src/ts/vertebra-client/package.json
    title: "Package scripts and subpath exports"
tags:
  - typescript
  - layout
  - move
---

# Split agent/index.ts into one file per client

## Objective & Scope Boundary

`src/agent/index.ts` holds four unrelated clients in 1,205 lines [^scout] [^ts-agent]. This pure move gives each client its own module. `@vertebra/client/agent` and the root `src/index.ts` re-exports keep resolving.

## Bounded Read Manifest

- `src/agent/index.ts` exports: `McpClient` and its types and helpers, `A2aClient` with `A2aClientOptions` and `A2aMessageInput`, `AgentStreamClient`, `WorkflowLiveSubscriber` [^ts-agent]
- `src/index.ts` import from `./agent/index`; `tsup.config.ts` entry `src/agent/index.ts`; `package.json` `exports["./agent"]` [^tsup] [^ts-package]
- `tests/agent.test.ts` describe blocks [^ts-agent-test]

## Contracts & Edge Cases

- `agent/mcp.ts`: `MCP_PROTOCOL_VERSION`, `MCP_SESSION_VERSIONS`, `McpClientError`, `McpInputPending`, `encodeMcpHeaderValue`, `parseMcpJsonRpcResponse`, `McpClient` and its option and task types.
- `agent/a2a.ts`: `A2aClient` and its option and input types.
- `agent/stream.ts`: `AgentStreamClient` and `AgentStreamClientOptions`. `agent/workflow.ts`: `WorkflowLiveSubscriber` and `WorkflowLiveStatePayload`.
- `agent/json.ts` holds JSON types and helpers used by two or more of the new modules. Helpers used by one module move with it.
- `agent/index.ts` becomes named re-exports only. `tsup.config.ts` and `package.json` stay unchanged.
- Test split mirrors the source split under `tests/agent/`. Delete `tests/agent.test.ts`.
- No logic edits. Class `equivalent`.

## Test Matrix

| Case | Input | Expected |
| --- | --- | --- |
| Export surface | `bun run build`, then compare `dist/agent/index.d.ts` export names to the pre-move build | Identical name set |
| Tests | `bunx vitest run tests/agent` | Same test count as before, all pass |

## Verification

```bash
cd src/ts/vertebra-client && bunx biome check . && bun run typecheck && bunx vitest run tests/agent
```

## Acceptance Criteria

- No source file under `src/agent/` exceeds 800 lines.
- `dist/agent/index.d.ts` exports the same names as before the move.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md` — Scout audit: TypeScript Client, Tools, and Lint Enforcement.
[^ts-agent]: `src/ts/vertebra-client/src/agent/index.ts` — MCP, A2A, agent stream, and workflow clients.
[^ts-agent-test]: `src/ts/vertebra-client/tests/agent.test.ts` — Agent client tests.
[^tsup]: `src/ts/vertebra-client/tsup.config.ts` — Bundle entry points.
[^ts-package]: `src/ts/vertebra-client/package.json` — Package scripts and subpath exports.
