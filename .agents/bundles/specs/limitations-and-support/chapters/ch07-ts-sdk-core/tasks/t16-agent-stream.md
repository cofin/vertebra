---
type: Task
id: "t16"
chapter_id: ch07-ts-sdk-core
title: "Preserve chat event metadata and cancellation"
description: "Preserve chat event metadata and cancellation through the TypeScript client API."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: ["t02", "t08"]
read_set: ["src/ts/vertebra-client/src/agent/stream.ts:318-410","src/ts/vertebra-client/tests/agent/stream.test.ts:342-362"]
files:
  - "src/ts/vertebra-client/src/agent/stream.ts"
  - "src/ts/vertebra-client/src/agent/index.ts"
  - "src/ts/vertebra-client/src/index.ts"
tests: ["src/ts/vertebra-client/tests/agent/stream.test.ts"]
estimated_loc: 180
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 08cea3cd
sources:
  - id: seam
    resource: "repo:src/ts/vertebra-client/src/agent/stream.ts::AgentStreamClient"
    title: "AgentStreamClient"
tags: [typescript, client]
---
# Preserve chat event metadata and cancellation

## Objective & Scope Boundary

Preserve chat event metadata and cancellation. Limit edits to the listed modules and their public regression suite.[^seam]

## Bounded Read Manifest

- `src/ts/vertebra-client/src/agent/stream.ts:318-410`
- `src/ts/vertebra-client/tests/agent/stream.test.ts:342-362`

## Contracts & Edge Cases

Extend AgentStreamClientOptions with headers?: HeadersInit, credentials?: RequestCredentials, csrf?: CsrfFetchOptions and timeoutMs?: number. Use one request builder for JSON and stream paths. Preserve injected transport, force protocol content headers and disable redirects for protected requests. Use csrfFetch with a transport adapter when configured. Combine caller abort and positive finite timeout covering reads. Omitted timeout disables it. Clear resources in finally. Change onFrame to (frame: TFrame, meta: SseEventMeta & { event: string }) => void. Use readSseEvents, reject missing bodies and malformed payloads with fixed errors and never replay chat POST.

Export `SseEventMeta` publicly, accept `csrf?: boolean | CsrfFetchOptions`, and update `tests/agent/stream.test.ts:66-109,371,376-384`.

## Test Matrix

Verify headers, split stream metadata, unary callbacks, timeout during read, caller abort and invalid response. Count one chat dispatch.

## Verification

```sh
cd src/ts/vertebra-client
bun run test tests/agent/stream.test.ts
bunx biome check src/agent/stream.ts tests/agent/stream.test.ts
bun run typecheck
```

## Acceptance Criteria

- [x] Verify headers, split stream metadata, unary callbacks, timeout during read, caller abort and invalid response. Count one chat dispatch.
- [x] The focused suite and both TypeScript projects pass without skipped regression cases.
