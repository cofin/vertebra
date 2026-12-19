---
type: Task
id: "t19"
chapter_id: ch07-ts-sdk-core
title: "Bound ACP notification work"
description: "Bound ACP notification work through the TypeScript client API."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: ["t18"]
read_set: ["src/ts/vertebra-client/src/acp/reverse_rpc.ts:39-100","src/ts/vertebra-client/src/acp/reverse_rpc.ts:170-250","src/ts/vertebra-client/tests/acp.test.ts:163-183"]
files:
  - "src/ts/vertebra-client/src/acp/reverse_rpc.ts"
  - "src/ts/vertebra-client/src/acp/client.ts"
tests: ["src/ts/vertebra-client/tests/acp.test.ts"]
estimated_loc: 185
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 08cea3cd
sources:
  - id: seam
    resource: "repo:src/ts/vertebra-client/src/acp/reverse_rpc.ts::ACPReverseRpcDispatcher"
    title: "ACPReverseRpcDispatcher"
tags: [typescript, client]
---
# Bound ACP notification work

## Objective & Scope Boundary

Bound ACP notification work. Limit edits to the listed modules and their public regression suite.[^seam]

## Bounded Read Manifest

- `src/ts/vertebra-client/src/acp/reverse_rpc.ts:39-100`
- `src/ts/vertebra-client/src/acp/reverse_rpc.ts:170-250`
- `src/ts/vertebra-client/tests/acp.test.ts:163-183`

## Contracts & Edge Cases

Limit unfinished notifications to 256 per dispatcher. Limit waiting to 5000 ms. Timed-out handlers retain capacity until they settle. Check capacity before invoking callbacks. Report overflow and timeout through existing protocol error hook once per rejected delivery. Keep accepted updates ordered. Bound response wait to notifications already accepted at receipt. Release waiters on timeout or teardown, consume late rejections, clear timers and prevent stale work settling new requests.

CRITICAL CORRECTION: Call `this.reverseRpc.reset()` in `ACPClient.close()` and `handleSocketClose()` (`acp/client.ts:608-631`) so timers clear on disconnect. Consolidate repetitive tests in `tests/acp.test.ts`.

## Test Matrix

Hold a handler, fill the limit and deliver a response plus further notifications. After timeout, verify the response completes but a further notification is refused while the dispatcher remains full. Settle one late handler and require one new admission. Check callback count, timeout report, late rejection and no timers after disconnect.

## Verification

```sh
cd src/ts/vertebra-client
bun run test tests/acp.test.ts
bunx biome check src/acp/reverse_rpc.ts tests/acp.test.ts
bun run typecheck
```

## Acceptance Criteria

- [ ] Hold a handler, fill the limit and deliver a response plus further notifications. After timeout, verify the response completes but a further notification is refused while the dispatcher remains full. Settle one late handler and require one new admission. Check callback count, timeout report, late rejection and no timers after disconnect.
- [ ] The focused suite and both TypeScript projects pass without skipped regression cases.
