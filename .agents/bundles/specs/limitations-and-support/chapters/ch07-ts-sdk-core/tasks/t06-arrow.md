---
type: Task
id: "t06"
chapter_id: ch07-ts-sdk-core
title: "Separate Arrow file magic from padding"
description: "Separate Arrow file magic from padding through the TypeScript client API."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set: ["src/ts/vertebra-client/src/arrow.ts:5-13","src/ts/vertebra-client/src/arrow.ts:41-83","src/ts/vertebra-client/src/arrow.ts:94-163","src/ts/vertebra-client/tests/arrow.test.ts:4-24"]
files: ["src/ts/vertebra-client/src/arrow.ts"]
tests: ["src/ts/vertebra-client/tests/arrow.test.ts"]
estimated_loc: 120
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 53b0e2f2
sources:
  - id: seam
    resource: "repo:src/ts/vertebra-client/src/arrow.ts::ArrowStreamClient"
    title: "ArrowStreamClient"
tags: [typescript, client]
---
# Separate Arrow file magic from padding

## Objective & Scope Boundary

Separate Arrow file magic from padding. Limit edits to the listed modules and their public regression suite.[^seam]

## Bounded Read Manifest

- `src/ts/vertebra-client/src/arrow.ts:5-13`
- `src/ts/vertebra-client/src/arrow.ts:41-83`
- `src/ts/vertebra-client/src/arrow.ts:94-163`
- `src/ts/vertebra-client/tests/arrow.test.ts:4-24`

## Contracts & Edge Cases

Set ARROW_FILE_MAGIC to six ASCII bytes ARROW1. Require eight bytes in hasIpcHeader. Check the two zero file padding bytes separately. For streams read continuation marker and nonnegative signed little-endian length at actual view offset, allowing zero end marker. Accumulate prefix across chunks before yielding. Preserve bytes once. Reject truncated or invalid input, cancel on early exit and release locks. Keep raw IPC APIs.

Shallow-copy `this.baseHeaders` when `override` is omitted (avoiding 3x `new Headers()`) and delete test-only alias `fetchStream()`.

## Test Matrix

Replace bare magic fixture with padded header. Test magic alone, each bad pad, wrong magic, offset views, negative lengths, every split point and identical buffered and streamed bytes.

## Verification

```sh
cd src/ts/vertebra-client
bun run test tests/arrow.test.ts
bunx biome check src/arrow.ts tests/arrow.test.ts
bun run typecheck
```

## Acceptance Criteria

- [x] Replace bare magic fixture with padded header. Test magic alone, each bad pad, wrong magic, offset views, negative lengths, every split point and identical buffered and streamed bytes.
- [x] The focused suite and both TypeScript projects pass without skipped regression cases.
