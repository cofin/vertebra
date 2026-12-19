---
type: Task
id: "t25"
chapter_id: ch07-ts-sdk-core
title: "Validate and replace trace headers consistently"
description: "Validate and replace trace headers consistently through the TypeScript client API."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set: ["src/ts/vertebra-client/src/telemetry.ts:17-89","src/ts/vertebra-client/tests/telemetry.test.ts:4-24"]
files: ["src/ts/vertebra-client/src/telemetry.ts"]
tests: ["src/ts/vertebra-client/tests/telemetry.test.ts"]
estimated_loc: 80
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 08cea3cd
sources:
  - id: seam
    resource: "repo:src/ts/vertebra-client/src/telemetry.ts::TraceContext"
    title: "TraceContext"
tags: [typescript, client]
---
# Validate and replace trace headers consistently

## Objective & Scope Boundary

Validate and replace trace headers consistently. Limit edits to the listed modules and their public regression suite.[^seam]

## Bounded Read Manifest

- `src/ts/vertebra-client/src/telemetry.ts:17-89`
- `src/ts/vertebra-client/tests/telemetry.test.ts:4-24`

## Contracts & Edge Cases

Require exactly four fields for version 00. Reject ff, zero identifiers, malformed hex and empty extension segments. Accept valid future versions while deriving a version 00 child. Keep injectHeader signature, copy unrelated headers, replace any case variation of traceparent with one lowercase child header and preserve valid trace ID and flags.

Drop weak `Math.random()` fallback (use `crypto.getRandomValues` / Node `crypto.randomBytes`) and support W3C `tracestate` passthrough.

## Test Matrix

Test invalid lengths, extra fields, zero IDs and future version. Check mixed-case duplicate replacement, unchanged input, child span change and flags.

## Verification

```sh
cd src/ts/vertebra-client
bun run test tests/telemetry.test.ts
bunx biome check src/telemetry.ts tests/telemetry.test.ts
bun run typecheck
```

## Acceptance Criteria

- [x] Test invalid lengths, extra fields, zero IDs and future version. Check mixed-case duplicate replacement, unchanged input, child span change and flags.
- [x] The focused suite and both TypeScript projects pass without skipped regression cases.
