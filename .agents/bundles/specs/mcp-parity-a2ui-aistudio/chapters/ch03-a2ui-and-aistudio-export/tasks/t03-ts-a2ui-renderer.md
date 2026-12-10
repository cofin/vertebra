---
type: Task
id: "ch03-a2ui-and-aistudio-export:t03"
chapter_id: ch03-a2ui-and-aistudio-export
title: "Add TypeScript A2UI v1.0 processor and renderer in @vertebra/client"
description: "Implement A2UI v1.0 SurfaceStore and lightweight DOM/React-compatible renderer in src/ts/vertebra-client/src/agent/a2ui.ts, export from @vertebra/client, add Vitest tests, and rebuild bundle."
worksheet_format: full
status: stable
state: pending
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - ch03-a2ui-and-aistudio-export:t02
read_set:
  - "src/ts/vertebra-client/src/index.ts:1-110"
  - "src/ts/vertebra-client/src/agent/mcp.ts:1-100"
files:
  - src/ts/vertebra-client/src/agent/a2ui.ts
  - src/ts/vertebra-client/src/index.ts
tests:
  - src/ts/vertebra-client/tests/agent/a2ui.test.ts
estimated_loc: 240
plan_revision: 1
plan_commit: d9d180cf
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
completed_at: null
blocked_reason: null
sources:
  - id: src-a2ui-spec
    resource: https://a2ui.org/
    title: "A2UI v1.0 Specification"
tags:
  - a2ui
  - typescript
---

# Task t03: Add TypeScript A2UI v1.0 processor and renderer in @vertebra/client

## Objective & Scope Boundary

Add a zero-dependency TypeScript A2UI v1.0 state processor (`createSurface`, `updateComponents`, `updateDataModel`, `deleteSurface`) and JSON-pointer data-binding evaluator in `@vertebra/client`.

## Bounded Read Manifest

- `src/ts/vertebra-client/src/index.ts:1-110`: Root SDK exports.
- `src/ts/vertebra-client/src/agent/mcp.ts:1-100`: Agent SDK conventions.

## Symbol & Signature Contracts

- Export `A2UISurfaceStore`, `A2UIMessage`, `resolveA2UIBinding`, and `createA2UIActionPayload` from `src/ts/vertebra-client/src/agent/a2ui.ts` and `src/ts/vertebra-client/src/index.ts`.

## Edge Cases & Error Semantics

- Reject surfaces declaring unknown catalog IDs with a structured error rather than throwing uncaught exceptions.
- Escape HTML/text bindings cleanly and ignore unknown data-model paths safely.

## Public-Seam Test Blueprint

- Add `src/ts/vertebra-client/tests/agent/a2ui.test.ts` verifying surface creation, incremental data-model updates, `{"@path": ...}` resolution, deletion, and action payload synthesis.

## Verification

```bash
make lint-ts
make ts-test
make ts-build
```

## Acceptance Criteria

- [ ] A2UI v1.0 store and binding evaluator pass Vitest, Biome, `tsc`, and bundle build checks.

## Notes & Discoveries

- Reused directly by `vtb ai export aistudio --runtime web` exported apps.
