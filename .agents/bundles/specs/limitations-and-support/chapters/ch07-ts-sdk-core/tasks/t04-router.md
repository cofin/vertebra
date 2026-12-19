---
type: Task
id: "t04"
chapter_id: ch07-ts-sdk-core
title: "Require a WebSocket base outside browsers"
description: "Require a WebSocket base outside browsers through the TypeScript client API."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set: ["src/ts/vertebra-client/src/router.ts:191-269","src/ts/vertebra-client/src/router.ts:275-293","src/ts/vertebra-client/tests/router.test.ts:112-132"]
files: ["src/ts/vertebra-client/src/router.ts"]
tests: ["src/ts/vertebra-client/tests/router.test.ts"]
estimated_loc: 80
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 53b0e2f2
sources:
  - id: seam
    resource: "repo:src/ts/vertebra-client/src/router.ts::wsUrl"
    title: "wsUrl"
tags: [typescript, client]
---
# Require a WebSocket base outside browsers

## Objective & Scope Boundary

Require a WebSocket base outside browsers. Limit edits to the listed modules and their public regression suite.[^seam]

## Bounded Read Manifest

- `src/ts/vertebra-client/src/router.ts:191-269`
- `src/ts/vertebra-client/src/router.ts:275-293`
- `src/ts/vertebra-client/tests/router.test.ts:112-132`

## Contracts & Edge Cases

Keep wsUrl and createRoutes signatures. Use options.baseUrl then window.location.origin. Throw TypeError without either, for relative server bases, credentials or unsupported schemes. Convert http and https to ws and wss. Preserve ws and wss, ports, interpolation and query escaping. Keep routeUrl relative by default.

Also support array query parameters in `Router.appendQuery` as repeated keys for codegen parity with `typescript.py`.

## Test Matrix

Remove window and check missing-base rejection through both builders. Compare explicit HTTPS and WSS, browser HTTP, escaped parameters and port.

## Verification

```sh
cd src/ts/vertebra-client
bun run test tests/router.test.ts
bunx biome check src/router.ts tests/router.test.ts
bun run typecheck
```

## Acceptance Criteria

- [x] Remove window and check missing-base rejection through both builders. Compare explicit HTTPS and WSS, browser HTTP, escaped parameters and port.
- [x] The focused suite and both TypeScript projects pass without skipped regression cases.
