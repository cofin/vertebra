---
type: Task
id: "t03"
chapter_id: ch07-ts-sdk-core
title: "Apply CSRF policy to HTTP attempts"
description: "Apply CSRF policy to HTTP attempts through the TypeScript client API."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: ["t01", "t02"]
read_set: ["src/ts/vertebra-client/src/client/client.ts:42-75","src/ts/vertebra-client/src/client/client.ts:210-252","src/ts/vertebra-client/src/client/client.ts:334-395","src/ts/vertebra-client/src/client/types.ts:3-25","src/ts/vertebra-client/tests/client.test.ts:81-101"]
files: ["src/ts/vertebra-client/src/client/client.ts","src/ts/vertebra-client/src/client/types.ts"]
tests: ["src/ts/vertebra-client/tests/client.test.ts"]
estimated_loc: 130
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
# Apply CSRF policy to HTTP attempts

## Objective & Scope Boundary

Apply CSRF policy to HTTP attempts. Limit edits to the listed modules and their public regression suite.[^seam]

## Bounded Read Manifest

- `src/ts/vertebra-client/src/client/client.ts:42-75`
- `src/ts/vertebra-client/src/client/client.ts:210-252`
- `src/ts/vertebra-client/src/client/client.ts:334-395`
- `src/ts/vertebra-client/src/client/types.ts:3-25`
- `src/ts/vertebra-client/tests/client.test.ts:81-101`

## Contracts & Edge Cases

Add ClientConfig.csrf?: boolean | CsrfFetchOptions default false. Keep it optional in ResolvedConfig. For true or object route each attempt through csrfFetch with fresh headers and actual resolved URL. Trust browser origin or configured currentOrigin outside browsers, never infer trust from destination. Preserve explicit headers, credentials, managed redirect rules, timeout and signal. Skip automatic injection for requireBearer.

## Test Matrix

Capture tokens on trusted POST, GET, untrusted absolute target, opt-out, requireBearer and keyed replay after token rotation. Verify no redirect forwarding.

## Verification

```sh
cd src/ts/vertebra-client
bun run test tests/client.test.ts
bunx biome check src/client/client.ts src/client/types.ts tests/client.test.ts
bun run typecheck
```

## Acceptance Criteria

- [x] Capture tokens on trusted POST, GET, untrusted absolute target, opt-out, requireBearer and keyed replay after token rotation. Verify no redirect forwarding.
- [x] The focused suite and both TypeScript projects pass without skipped regression cases.
