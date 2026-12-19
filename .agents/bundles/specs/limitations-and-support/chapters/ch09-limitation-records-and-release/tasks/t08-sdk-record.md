---
type: Task
id: "t08"
chapter_id: ch09-limitation-records-and-release
title: "Publish adapter support boundaries"
description: "The guide shows safe transfer and cleanup and retains unresolved limits."
worksheet_format: compact
status: stable
state: pending
priority: high
verification_strategy: documentation_validation
depends_on: []
read_set: [".agents/bundles/knowledge/domains/frontend/typescript-client-limitations.md:150-169",".agents/bundles/knowledge/domains/frontend/typescript-client-limitations.md:255-295",".agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md:147-151",".agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md:191-198","docs/usage/frontend-and-ssr.md:558-575","src/ts/vertebra-client/src/react/index.tsx:35-55"]
files: [".agents/bundles/knowledge/domains/frontend/typescript-client-limitations.md",".agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md","docs/usage/frontend-and-ssr.md"]
tests: []
estimated_loc: 155
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: seam0
    resource: "repo:src/ts/vertebra-client/src/react/index.tsx::ClientProvider"
    title: "ClientProvider"
tags: [typescript, adapters]
---
# Publish adapter support boundaries

## Objective & Scope Boundary

Publish adapter support boundaries. Keep changes within the declared paths for the final adapter release.[^seam0]

## Bounded Read Manifest

- `.agents/bundles/knowledge/domains/frontend/typescript-client-limitations.md:150-169`
- `.agents/bundles/knowledge/domains/frontend/typescript-client-limitations.md:255-295`
- `.agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md:147-151`
- `.agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md:191-198`
- `docs/usage/frontend-and-ssr.md:558-575`
- `src/ts/vertebra-client/src/react/index.tsx:35-55`

## Contracts & Edge Cases

Replace moved cache references with src/ts/vertebra-client/src/internal/query_cache.ts and preserve source IDs. Check every SDK limitation against chapters 6 and 7. Document per-request creation, identity reset, glob matching, explicit approval and version rejection. Show a server to browser transfer example and all lifecycle helper names. Preserve callback tracking and unsupported query limits.

Also update `docs/reference/typescript-client.md` and `.agents/bundles/knowledge/patterns/typescript/client-and-adapter-subpaths.md`.

## Test Matrix

Compare examples to four public suites. Search both records for stale cache paths and singleton claims. Check built guide links.

## Verification

Run from the repository root.

```sh
gmake ts-test && gmake docs && flow okf validate --strict --json
```

## Acceptance Criteria

- [ ] The guide shows safe transfer and cleanup and retains unresolved limits.
