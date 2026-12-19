---
type: Task
id: "t01"
chapter_id: ch07-ts-sdk-core
title: "Prevent unsafe HTTP replays"
description: "Prevent unsafe HTTP replays through the TypeScript client API."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set: ["src/ts/vertebra-client/src/client/client.ts:93-142","src/ts/vertebra-client/src/client/client.ts:307-395","src/ts/vertebra-client/src/client/client.ts:550-575","src/ts/vertebra-client/src/client/types.ts:26-45","src/ts/vertebra-client/tests/client.test.ts:81-101"]
files: ["src/ts/vertebra-client/src/client/client.ts","src/ts/vertebra-client/src/client/types.ts"]
tests: ["src/ts/vertebra-client/tests/client.test.ts"]
estimated_loc: 190
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 53b0e2f2
sources:
  - id: seam
    resource: "repo:src/ts/vertebra-client/src/client/client.ts::HttpClient"
    title: "HttpClient"
tags: [typescript, client]
---
# Prevent unsafe HTTP replays

## Objective & Scope Boundary

Prevent unsafe HTTP replays. Limit edits to the listed modules and their public regression suite.[^seam]

## Bounded Read Manifest

- `src/ts/vertebra-client/src/client/client.ts:93-142`
- `src/ts/vertebra-client/src/client/client.ts:307-395`
- `src/ts/vertebra-client/src/client/client.ts:550-575`
- `src/ts/vertebra-client/src/client/types.ts:26-45`
- `src/ts/vertebra-client/tests/client.test.ts:81-101`

## Contracts & Edge Cases

Compute eligibility once from uppercase method, merged case-insensitive headers and serialized body. Default to GET or HEAD or a nonblank Idempotency-Key. Authorize other methods with retry true for status and network retries or retryUnauthorized true for one 401 refresh. Explicit retry false disables both. retryUnauthorized false vetoes refresh. Never invent a key. Snapshot mutable byte views and URLSearchParams once. Reuse immutable strings, Blob and absent bodies. Send streams and FormData at most once. Reject locked streams before dispatch. Retry only fetch network failures, attempt timeouts and configured statuses within the existing budget. Abort, parsing, auth and other HTTP failures escape the catch loop. Cancel discarded bodies. Update option comments.

Snapshot mutable bodies only when replay is eligible (preserving `tests/client.test.ts:647-657` reference equality for non-retried POSTs) and delete test-only alias `HttpClient.dispose()`.

## Test Matrix

Count requests for GET, HEAD, POST and PUT with and without bearer, mixed-case keys, both vetoes, 401, 400, 503 and abort during delay. Verify identical replay bytes and one send for a consumed stream even with opt-in.

## Verification

```sh
cd src/ts/vertebra-client
bun run test tests/client.test.ts
bunx biome check src/client/client.ts src/client/types.ts tests/client.test.ts
bun run typecheck
```

## Acceptance Criteria

- [ ] Count requests for GET, HEAD, POST and PUT with and without bearer, mixed-case keys, both vetoes, 401, 400, 503 and abort during delay. Verify identical replay bytes and one send for a consumed stream even with opt-in.
- [ ] The focused suite and both TypeScript projects pass without skipped regression cases.
