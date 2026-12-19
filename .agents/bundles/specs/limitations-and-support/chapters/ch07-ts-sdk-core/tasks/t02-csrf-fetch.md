---
type: Task
id: "t02"
chapter_id: ch07-ts-sdk-core
title: "Preserve fetch options across realms"
description: "Preserve fetch options across realms through the TypeScript client API."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set: ["src/ts/vertebra-client/src/csrf.ts:27-44","src/ts/vertebra-client/src/csrf.ts:277-309","src/ts/vertebra-client/src/csrf.ts:350-478","src/ts/vertebra-client/tests/csrf.test.ts:148-168"]
files: ["src/ts/vertebra-client/src/csrf.ts"]
tests: ["src/ts/vertebra-client/tests/csrf.test.ts"]
estimated_loc: 165
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 53b0e2f2
sources:
  - id: seam
    resource: "repo:src/ts/vertebra-client/src/csrf.ts::csrfFetch"
    title: "csrfFetch"
tags: [typescript, client]
---
# Preserve fetch options across realms

## Objective & Scope Boundary

Preserve fetch options across realms. Limit edits to the listed modules and their public regression suite.[^seam]

## Bounded Read Manifest

- `src/ts/vertebra-client/src/csrf.ts:27-44`
- `src/ts/vertebra-client/src/csrf.ts:277-309`
- `src/ts/vertebra-client/src/csrf.ts:350-478`
- `src/ts/vertebra-client/tests/csrf.test.ts:148-168`

## Contracts & Edge Cases

Add currentOrigin?: string to CsrfFetchOptions. Normalize before native and custom fetch. Copy method, headers, body, signal, credentials, mode, cache, redirect, referrer, referrerPolicy, integrity and keepalive. Apply explicit init last. Forward foreign abort through response body completion or cancellation. Detach on fetch failure, a bodyless response, or body termination, not merely on headers. Reject consumed requests. Resolve relative targets against supplied or browser origin. Inject only on unsafe exact trusted targets with a token and no explicit header. Use redirect error for automatically injected secrets unless manual. Never retry 403.

CRITICAL CORRECTION: Detach foreign abort listener upon fetch settlement without wrapping `Response.body` (preserves read-only `Response.url`/`redirected`/`type`/`clone()` and `tests/csrf.test.ts:497-520`).

## Test Matrix

Compare native and injected fetch captures for foreign Request, URL, signal abort, body, overrides and used body. Abort a foreign signal after headers with a pending read. Require that read to reject and the forwarding listener to detach. Check allowed origin, similar hostname, different port and absent origin.

## Verification

```sh
cd src/ts/vertebra-client
bun run test tests/csrf.test.ts
bunx biome check src/csrf.ts tests/csrf.test.ts
bun run typecheck
```

## Acceptance Criteria

- [x] Compare native and injected fetch captures for foreign Request, URL, signal abort, body, overrides and used body. Abort a foreign signal after headers with a pending read. Require that read to reject and the forwarding listener to detach. Check allowed origin, similar hostname, different port and absent origin.
- [x] The focused suite and both TypeScript projects pass without skipped regression cases.
