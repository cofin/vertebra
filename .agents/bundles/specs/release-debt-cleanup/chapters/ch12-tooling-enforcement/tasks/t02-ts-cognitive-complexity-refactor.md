---
type: Task
id: "ch12-tooling-enforcement:t02"
chapter_id: ch12-tooling-enforcement
title: "Cap TypeScript cognitive complexity at 25"
description: "Enable Biome noExcessiveCognitiveComplexity with max 25 and extract helpers from HttpClient.callWithResponse and the agent client functions above it."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch12-tooling-enforcement:t01"
read_set:
  - "src/ts/vertebra-client/biome.json"
  - "src/ts/vertebra-client/src/client/client.ts::HttpClient.callWithResponse"
  - "src/ts/vertebra-client/src/agent/index.ts::McpClient"
  - "src/ts/vertebra-client/tests/unit/client.test.ts"
files:
  - "src/ts/vertebra-client/biome.json"
  - "src/ts/vertebra-client/src/client/client.ts"
  - "src/ts/vertebra-client/src/agent/index.ts"
tests:
  - "src/ts/vertebra-client/tests/unit/client.test.ts"
  - "src/ts/vertebra-client/tests/agent.test.ts"
estimated_loc: 260
plan_revision: 2
plan_commit: a75234db
state_revision: 2
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T11:30:14Z"
last_verified_commit: 45a1fa19
last_reviewed_commit: null
verification_evidence: "Biome noExcessiveCognitiveComplexity <= 25 passed; tsc 0 errors; 196/196 vitest passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T11:30:14Z"
commit: 45a1fa19
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md
    title: "Scout audit: TypeScript Client, Tools, and Lint Enforcement"
  - id: biome
    resource: src/ts/vertebra-client/biome.json
    title: "Biome lint configuration"
  - id: ts-client
    resource: src/ts/vertebra-client/src/client/client.ts
    title: "HttpClient request path"
  - id: ts-agent
    resource: src/ts/vertebra-client/src/agent/index.ts
    title: "MCP, A2A, agent stream, and workflow clients"
tags:
  - typescript
  - readability
  - lint
---

# Cap TypeScript cognitive complexity at 25

## Objective & Scope Boundary

`HttpClient.callWithResponse` scores cognitive complexity 65, and eight agent functions exceed 15 [^scout] [^ts-client] [^ts-agent]. This task enables the Biome rule at 25 and refactors every function above 25 so the rule passes. Other files that Biome flags above 25 (`htmx`, `live`, `sse`, `vite`, `webmcp`) are in scope only if they exceed 25.

## Bounded Read Manifest

- `src/ts/vertebra-client/biome.json` [^biome]
- `src/client/client.ts::HttpClient.callWithResponse` and the helper Biome flags in the same file [^ts-client]
- `src/agent/index.ts`: the schema `visit` walker, `McpClient` constructor, `McpClient.callReady`, and the other bodies `bunx biome lint --only=complexity/noExcessiveCognitiveComplexity .` lists [^ts-agent]

## Contracts & Edge Cases

- `biome.json` `linter.rules.complexity.noExcessiveCognitiveComplexity`: `{ "level": "error", "options": { "maxAllowedComplexity": 25 } }`.
- `callWithResponse` keeps its signature and observable behavior. Extract private helpers for request building, retry-loop body, response decoding, and error mapping.
- Agent refactors are private-method extractions on the same class. Exported names, signatures, and wire behavior stay identical.
- Keep list: `typeof`/`Array.isArray` ladders in wire decoding stay; extraction moves them, it does not delete them [^scout].
- Class `equivalent`.

## Test Matrix

| Case | Input | Expected |
| --- | --- | --- |
| Rule passes | `bunx biome check .` | Exit 0 at max 25 |
| HTTP client behavior | `tests/unit/client.test.ts` | All pass unchanged |
| Agent behavior | `tests/agent.test.ts` | All pass unchanged |

## Verification

```bash
cd src/ts/vertebra-client && bunx biome check . && bun run typecheck && bunx vitest run tests/unit/client.test.ts tests/agent.test.ts
```

## Acceptance Criteria

- Biome reports no function above complexity 25.
- Client and agent tests pass without edits to their assertions.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md` — Scout audit: TypeScript Client, Tools, and Lint Enforcement.
[^biome]: `src/ts/vertebra-client/biome.json` — Biome lint configuration.
[^ts-client]: `src/ts/vertebra-client/src/client/client.ts` — HttpClient request path.
[^ts-agent]: `src/ts/vertebra-client/src/agent/index.ts` — MCP, A2A, agent stream, and workflow clients.
