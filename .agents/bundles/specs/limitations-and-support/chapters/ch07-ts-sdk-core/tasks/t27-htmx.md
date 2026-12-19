---
type: Task
id: "t27"
chapter_id: ch07-ts-sdk-core
title: "Keep HTMX headers and teardown scoped"
description: "Keep HTMX headers and teardown scoped through the TypeScript client API."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: ["t02"]
read_set: ["src/ts/vertebra-client/src/htmx/index.ts:5-22","src/ts/vertebra-client/src/htmx/index.ts:77-127","src/ts/vertebra-client/src/htmx/index.ts:148-200","src/ts/vertebra-client/tests/htmx.test.ts:6-26"]
files: ["src/ts/vertebra-client/src/htmx/index.ts"]
tests:
  - "src/ts/vertebra-client/tests/htmx.test.ts"
  - "src/ts/vertebra-client/tests/client.test.ts"
estimated_loc: 112
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 08cea3cd
sources:
  - id: seam
    resource: "repo:src/ts/vertebra-client/src/htmx/index.ts::initHtmx"
    title: "initHtmx"
tags: [typescript, client]
---
# Keep HTMX headers and teardown scoped

## Objective & Scope Boundary

Keep HTMX headers and teardown scoped. Limit edits to the listed modules and their public regression suite.[^seam]

## Bounded Read Manifest

- `src/ts/vertebra-client/src/htmx/index.ts:5-22`
- `src/ts/vertebra-client/src/htmx/index.ts:77-127`
- `src/ts/vertebra-client/src/htmx/index.ts:148-200`
- `src/ts/vertebra-client/tests/htmx.test.ts:6-26`

## Contracts & Edge Cases

Keep initHtmx(config): () => void and no-document no-op. Resolve request paths against actual document URL before trust checks. Use baseURL as an additional exact origin only. Preserve explicit headers case-insensitively. Inject CSRF only for trusted unsafe methods. Leave form encoding intact and do not label form data JSON without a JSON encoder. Remove config and error handlers on disposal using original references. Never remove another installation.

Narrow `HtmxConfig` (drop 7 ignored `ClientConfig` fields) and migrate `initHtmx` tests out of `tests/client.test.ts:1218-1265` into `tests/htmx.test.ts`.

## Test Matrix

Check trusted and foreign targets including scheme-relative paths, explicit headers, form and JSON requests, two installations, repeated cleanup and no callbacks after disposal.

## Verification

```sh
cd src/ts/vertebra-client
bun run test tests/htmx.test.ts
bunx biome check src/htmx/index.ts tests/htmx.test.ts
bun run typecheck
```

## Acceptance Criteria

- [x] Check trusted and foreign targets including scheme-relative paths, explicit headers, form and JSON requests, two installations, repeated cleanup and no callbacks after disposal.
- [x] The focused suite and both TypeScript projects pass without skipped regression cases.
