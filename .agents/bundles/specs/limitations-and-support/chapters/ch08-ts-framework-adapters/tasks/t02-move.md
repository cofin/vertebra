---
type: Task
id: "t02"
chapter_id: ch08-ts-framework-adapters
title: "Move cache policy outside React"
description: "Both suites resolve one framework-neutral implementation."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: static_validation
depends_on: ["t01"]
read_set: ["src/ts/vertebra-client/src/react/cache.ts:55-109","src/ts/vertebra-client/src/react/index.tsx:12-18","src/ts/vertebra-client/tests/react.test.ts:269-304"]
files:
  - "src/ts/vertebra-client/src/internal/query_cache.ts"
  - "src/ts/vertebra-client/src/internal/call_options.ts"
  - "src/ts/vertebra-client/src/internal/realtime_binding.ts"
  - "src/ts/vertebra-client/src/react/index.tsx"
  - ".agents/bundles/specs/limitations-and-support/spec.md"
  - ".agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md"
  - ".agents/bundles/knowledge/domains/frontend/typescript-client-limitations.md"
  - ".agents/bundles/knowledge/patterns/typescript/client-and-adapter-subpaths.md"
  - "docs/reference/typescript-client.md"
tests: []
estimated_loc: 9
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
# Move cache policy outside React

## Objective & Scope Boundary

Move cache policy outside React. Keep changes within the declared paths for the final adapter release.[^seam0]

## Bounded Read Manifest

- `src/ts/vertebra-client/src/react/cache.ts:55-109`
- `src/ts/vertebra-client/src/react/index.tsx:12-18`
- `src/ts/vertebra-client/tests/react.test.ts:269-304`

## Contracts & Edge Cases

Rename `src/react/cache.ts` to `src/internal/query_cache.ts` within the SDK. Update the React import. Preserve public exports. Count unchanged lines as a rename. No forwarding module, root export or peer imports.

CRITICAL CORRECTION: Update `spec.md:58`, `bundler-and-client-sdk.md`, `typescript-client-limitations.md`, `client-and-adapter-subpaths.md:160`, and `docs/reference/typescript-client.md:378` atomically when moving `src/react/cache.ts` -> `src/internal/query_cache.ts` so `flow okf validate --strict` never breaks. Also extract shared `internal/call_options.ts` (`pickCallOptions`) and `internal/realtime_binding.ts`.

## Test Matrix

Run existing React and client tests unchanged. Verify the previous module is absent.

## Verification

Run from the repository root.

```sh
cd src/ts/vertebra-client && test -f src/internal/query_cache.ts && test -z "$(find src/react -name cache.ts)" && bun run test tests/react.test.ts tests/client.test.ts && bun run typecheck
```

## Acceptance Criteria

- [ ] Both suites resolve one framework-neutral implementation.
