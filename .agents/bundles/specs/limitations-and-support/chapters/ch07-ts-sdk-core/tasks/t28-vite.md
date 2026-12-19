---
type: Task
id: "t28"
chapter_id: ch07-ts-sdk-core
title: "Cancel stale manifest polls on shutdown"
description: "Cancel stale manifest polls on shutdown through the TypeScript client API."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set: ["src/ts/vertebra-client/src/vite/index.ts:107-151","src/ts/vertebra-client/src/vite/index.ts:160-231","src/ts/vertebra-client/tests/vite.test.ts:34-54"]
files: ["src/ts/vertebra-client/src/vite/index.ts"]
tests: ["src/ts/vertebra-client/tests/vite.test.ts"]
estimated_loc: 150
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 08cea3cd
sources:
  - id: seam
    resource: "repo:src/ts/vertebra-client/src/vite/index.ts::vitePlugin"
    title: "vitePlugin"
tags: [typescript, client]
---
# Cancel stale manifest polls on shutdown

## Objective & Scope Boundary

Cancel stale manifest polls on shutdown. Limit edits to the listed modules and their public regression suite.[^seam]

## Bounded Read Manifest

- `src/ts/vertebra-client/src/vite/index.ts:107-151`
- `src/ts/vertebra-client/src/vite/index.ts:160-231`
- `src/ts/vertebra-client/tests/vite.test.ts:34-54`

## Contracts & Edge Cases

Keep VitePluginOptions and virtual module names. Associate each configureServer call with a generation and AbortController. Permit one poll in flight per generation. Invalidate previous work on replacement, HTTP close, wrapped server close and closeBundle. Stop intervals, detach listeners, abort fetch and ignore late results even for transports ignoring signals. Preserve server.close arguments and return or rejection. An obsolete server cannot stop active polling. Never expose headers in generated modules.

## Test Matrix

Use deferred responses and fake timers for slow polling, replacement, server without HTTP listener, close rejection and double shutdown. Assert no late invalidation, reload or timer.

## Verification

```sh
cd src/ts/vertebra-client
bun run test tests/vite.test.ts
bunx biome check src/vite/index.ts tests/vite.test.ts
bun run typecheck
```

## Acceptance Criteria

- [x] Use deferred responses and fake timers for slow polling, replacement, server without HTTP listener, close rejection and double shutdown. Assert no late invalidation, reload or timer.
- [x] The focused suite and both TypeScript projects pass without skipped regression cases.
