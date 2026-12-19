---
type: Task
id: "t05"
chapter_id: ch08-ts-framework-adapters
title: "Transfer approved fulfilled results"
description: "An empty allowlist transfers nothing and valid hydration avoids a first fetch."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: ["t04"]
read_set: ["src/ts/vertebra-client/src/internal/query_cache.ts:55-82","src/ts/vertebra-client/src/internal/query_cache.ts:140-172","src/ts/vertebra-client/src/internal/query_cache.ts:259-278","src/ts/vertebra-client/tests/client.test.ts:1150-1182"]
files: ["src/ts/vertebra-client/src/internal/query_cache.ts","src/ts/vertebra-client/src/internal/query_transfer.ts"]
tests: ["src/ts/vertebra-client/tests/client.test.ts"]
estimated_loc: 245
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: f3527a1a
sources:
  - id: seam0
    resource: "repo:src/ts/vertebra-client/src/react/index.tsx::ClientProvider"
    title: "ClientProvider"
tags: [typescript, adapters]
---
# Transfer approved fulfilled results

## Objective & Scope Boundary

Transfer approved fulfilled results. Keep changes within the declared paths for the final adapter release.[^seam0]

## Bounded Read Manifest

- `src/ts/vertebra-client/src/internal/query_cache.ts:55-82`
- `src/ts/vertebra-client/src/internal/query_cache.ts:140-172`
- `src/ts/vertebra-client/src/internal/query_cache.ts:259-278`
- `src/ts/vertebra-client/tests/client.test.ts:1150-1182`

## Contracts & Edge Cases

Export `dehydrate(cache: QueryCache, publicPaths: readonly string[]): string` and `hydrate(cache: QueryCache, payload: string, publicPaths: readonly string[]): void` from internal/query_transfer.ts. Use JSON `{version:1,entries:[{path,data}]}`. Both callers explicitly allow only public anonymous GET endpoints without inputs or query strings. Allow slash-led static paths containing ASCII alphanumeric, slash, underscore and hyphen. Never transfer raw keys, credentials, errors or promises. Add `QueryCache.publicData(path: string): unknown` returning undefined unless the canonical GET entry is fulfilled and idle. Omit unsafe entries. Permit finite JSON primitives, dense arrays and plain objects only. Reject getters, cycles, symbols, custom prototypes, prototype mutation keys and credential fields containing token, secret, password, authorization, cookie or apikey after case and punctuation normalization. Escape HTML delimiters and Unicode line separators. Validate exact schema, version, unique approved paths and values before writes. Throw TypeError atomically. Seed missing keys only with cache.set at hydration time.

Allow single-segment `.` in `publicPaths` (e.g. `/api/v1.0/config`), forbid `..` and `//`, and match explicit credential keys (`access_token`, `refresh_token`, `id_token`, `csrf_token`, `api_key`, `password`, `secret`, `authorization`, `cookie`, `set_cookie`) instead of `*token*` substring (preserving Vertebra's `AgentUsage.input_tokens`).

## Test Matrix

Round-trip null, false and closing script text. Omit denied paths, pending or failed work, Date, cycles, bigint and nested credentials. Reject malformed, duplicate and unknown-version payloads without partial writes. Preserve active client work.

## Verification

Run from the repository root.

```sh
cd src/ts/vertebra-client && bun run test tests/client.test.ts && bun run typecheck && bunx biome check src/internal/query_cache.ts src/internal/query_transfer.ts tests/client.test.ts
```

## Acceptance Criteria

- [x] An empty allowlist transfers nothing and valid hydration avoids a first fetch.
