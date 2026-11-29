---
type: Task
id: native-webview-platform:ch04-wasm-isolation:t03
chapter_id: ch04-wasm-isolation
title: Instantiate WebAssembly through the client streaming API
description: Instantiate WebAssembly through the client streaming API.
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set: [src/ts/vertebra-client/src/wasm.ts]
files: [src/ts/vertebra-client/src/wasm.ts]
tests: [src/ts/vertebra-client/tests/wasm.test.ts]
estimated_loc: 400
plan_revision: 1
plan_commit: f0075cc4
claimed_by: null
claimed_at: null
commit: 8e36913a
last_verified_commit: 8e36913a
last_verified_at: "2026-11-29T00:09:56.368316+00:00"
verification_evidence: 11 WASM SDK tests plus Biome and tsc
sources:
  - id: upstream-issue
    resource: https://github.com/cofin/vertebra/issues/170
    title: Vertebra issue 170
tags: [native-webview, platform]
---
# Instantiate WebAssembly through the client streaming API

## Objective & Scope Boundary

Use WebAssembly.instantiateStreaming for successful responses with exact application/wasm MIME. Use the byte entry point for ineligible MIME or absent streaming support. Keep one body read, error types, and shared memory checks.

## Bounded Read Manifest

Read the chapter, linked upstream contract and the paths in the worksheet.

## Contracts & Edge Cases

Use the chapter's acceptance matrix and preserve existing entrypoints outside the configured feature.

## Test Matrix

Test the configured capability, regressions in default behavior and malformed input through the relevant public entrypoint.

## Verification

```sh
cd src/ts/vertebra-client
bun run test tests/wasm.test.ts
bunx tsc --noEmit
bunx biome check src/wasm.ts tests/wasm.test.ts
```

## Acceptance Criteria

The operation fulfills its tracked issue contract and passes the worksheet verification.

[^upstream-issue]: [Vertebra #170](https://github.com/cofin/vertebra/issues/170).
