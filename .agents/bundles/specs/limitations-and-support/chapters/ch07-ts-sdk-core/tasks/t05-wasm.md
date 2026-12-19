---
type: Task
id: "t05"
chapter_id: ch07-ts-sdk-core
title: "Copy results before releasing guest memory"
description: "Copy results before releasing guest memory through the TypeScript client API."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set: ["src/ts/vertebra-client/src/wasm.ts:5-19","src/ts/vertebra-client/src/wasm.ts:84-145","src/ts/vertebra-client/tests/wasm.test.ts:94-114"]
files: ["src/ts/vertebra-client/src/wasm.ts"]
tests: ["src/ts/vertebra-client/tests/wasm.test.ts"]
estimated_loc: 210
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 53b0e2f2
sources:
  - id: seam
    resource: "repo:src/ts/vertebra-client/src/wasm.ts::WASMClient"
    title: "WASMClient"
tags: [typescript, client]
---
# Copy results before releasing guest memory

## Objective & Scope Boundary

Copy results before releasing guest memory. Limit edits to the listed modules and their public regression suite.[^seam]

## Bounded Read Manifest

- `src/ts/vertebra-client/src/wasm.ts:5-19`
- `src/ts/vertebra-client/src/wasm.ts:84-145`
- `src/ts/vertebra-client/tests/wasm.test.ts:94-114`

## Contracts & Edge Cases

Add WASMClientOptions.memoryAbi?: "borrowed" | "owned-v1" default borrowed. Never infer ownership from export names. owned-v1 requires memory, alloc(size), free(ptr,size) and packed i64 result with unsigned high pointer and low length. Check exports before allocating. Encode exact input bytes, reacquire memory after allocation and invocation, enforce limits and validate ranges. Copy results including direct Uint8Array before decoding or freeing. In finally free valid distinct owned output then input once each. Equal pointer within input capacity aliases input. Reject partial intersections and invalid output without freeing untrusted addresses. Release input on trap. Preserve borrowed malloc and direct calls.

Cache module-scope `TextEncoder`/`TextDecoder`, guard 0-byte `outLen === 0` pointers before calling `free`, and delete duplicate `package.json` dist test at `tests/wasm.test.ts:154-166`.

## Test Matrix

Simulate growth, traps, bad ranges, aliases, invalid JSON and free overwriting bytes. Verify stable MessagePack results, no implicit release and exact free counts.

## Verification

```sh
cd src/ts/vertebra-client
bun run test tests/wasm.test.ts
bunx biome check src/wasm.ts tests/wasm.test.ts
bun run typecheck
```

## Acceptance Criteria

- [ ] Simulate growth, traps, bad ranges, aliases, invalid JSON and free overwriting bytes. Verify stable MessagePack results, no implicit release and exact free counts.
- [ ] The focused suite and both TypeScript projects pass without skipped regression cases.
