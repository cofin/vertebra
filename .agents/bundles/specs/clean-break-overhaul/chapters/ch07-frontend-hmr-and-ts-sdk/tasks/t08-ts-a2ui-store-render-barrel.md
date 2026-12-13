---
type: Task
id: "ch07:t08"
chapter_id: ch07-frontend-hmr-and-ts-sdk
title: "Split A2UI store and HTML renderer behind thin src/agent/a2ui.ts barrel"
description: "Extract A2UI projection/HTML rendering into src/agent/a2ui/render.ts and A2UISurfaceStore into src/agent/a2ui/store.ts wired to the CoW pointer helpers, and shrink src/agent/a2ui.ts to a thin re-export barrel preserving all public exports."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch07:t07"
read_set:
  - "src/ts/vertebra-client/src/agent/a2ui.ts:175-190"
  - "src/ts/vertebra-client/src/agent/a2ui.ts:449-848"
  - "src/ts/vertebra-client/src/agent/a2ui.ts:849-1021"
  - "src/ts/vertebra-client/src/agent/index.ts:1-48"
  - "src/ts/vertebra-client/tests/agent/a2ui.test.ts:1-175"
files:
  - src/ts/vertebra-client/src/agent/a2ui/render.ts
  - src/ts/vertebra-client/src/agent/a2ui/store.ts
  - src/ts/vertebra-client/src/agent/a2ui.ts
tests:
  - src/ts/vertebra-client/tests/agent/a2ui.test.ts
estimated_loc: 225
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: c53f4172
sources:
  - id: ts-a2ui
    resource: "repo:src/ts/vertebra-client/src/agent/a2ui.ts::A2UISurfaceStore"
    title: "A2UI surface store and renderer monolith"
  - id: ts-agent-index
    resource: "repo:src/ts/vertebra-client/src/agent/index.ts"
    title: "Agent barrel re-exporting all A2UI symbols"
tags:
  - typescript
  - a2ui
  - refactoring
  - copy-on-write
---

# Task ch07:t08 — Split A2UI store and HTML renderer behind thin `src/agent/a2ui.ts` barrel

## Objective & Scope Boundary

Complete the split of `src/ts/vertebra-client/src/agent/a2ui.ts`[^ts-a2ui]:

1. Extract `escapeA2UIText`, `projectA2UISurface`, `renderA2UISurfaceToHtml`, and their private helpers (`resolveChildIds`, `projectComponentNode`, `sanitizeUrl`, `renderTableHtml`, `renderNodeToHtml`) into `src/ts/vertebra-client/src/agent/a2ui/render.ts`.
2. Extract `A2UISurfaceStore`, `parseComponent`, and `resolveDefaultRootId` into `src/ts/vertebra-client/src/agent/a2ui/store.ts`, wired to the CoW `deleteAtPointer`, `upsertAtPointer`, `deepMergeObjects`, and `cloneObjectSafe` functions from `./pointer`.
3. Replace `src/ts/vertebra-client/src/agent/a2ui.ts` with a thin (~40-line) barrel re-exporting every single public constant, type, interface, class, and function from `./a2ui/types`, `./a2ui/pointer`, `./a2ui/store`, and `./a2ui/render` so `src/agent/index.ts`[^ts-agent-index], `src/index.ts`, and `tests/agent/a2ui.test.ts` require zero import path changes.

## Bounded Read Manifest

- `src/ts/vertebra-client/src/agent/a2ui/types.ts:1-180` — extracted A2UI constants and types from `ch07:t07`.
- `src/ts/vertebra-client/src/agent/a2ui/pointer.ts:1-220` — extracted CoW pointer/binding module from `ch07:t07`.
- `src/ts/vertebra-client/src/agent/a2ui.ts:175-190` — `escapeA2UIText`.
- `src/ts/vertebra-client/src/agent/a2ui.ts:449-848` — `parseComponent`, `resolveDefaultRootId`, and `A2UISurfaceStore`.
- `src/ts/vertebra-client/src/agent/a2ui.ts:849-1021` — projection and HTML rendering helpers.
- `src/ts/vertebra-client/src/agent/index.ts:1-48` — exact A2UI re-export list to preserve.
- `src/ts/vertebra-client/tests/agent/a2ui.test.ts:1-175` — store lifecycle and binding test suite.

## Contracts & Edge Cases

- **`src/ts/vertebra-client/src/agent/a2ui/render.ts`**:
  - Imports `{ rpcObject } from "../json"`, `{ resolveA2UIBinding } from "./pointer"`, and `{ type A2UIComponent, type A2UIRenderNode, type A2UISurfaceState, FORBIDDEN_PATH_KEYS, STRUCTURAL_COMPONENT_KEYS } from "./types"`.
  - Exports `escapeA2UIText`, `projectA2UISurface`, `renderA2UISurfaceToHtml`.
- **`src/ts/vertebra-client/src/agent/a2ui/store.ts`**:
  - Imports `{ rpcObject } from "../json"`, `{ cloneObjectSafe, decodePointerSegments, deepMergeObjects, deleteAtPointer, isA2UIPathBinding, resolveA2UIBinding, upsertAtPointer } from "./pointer"`, and types/constants from `./types`.
  - Exports `A2UISurfaceStore`.
  - In `applyDataModelUpdate`: root `segments.length === 0` with `value == null` and `mode === "merge"` returns `current` directly (already immutable) or `{}` for replace; non-root paths delegate directly to CoW `deleteAtPointer` and `upsertAtPointer`.
- **`src/ts/vertebra-client/src/agent/a2ui.ts`**:
  - Re-exports every symbol listed in `src/ts/vertebra-client/src/agent/index.ts:2-34` from `./a2ui/types`, `./a2ui/pointer`, `./a2ui/store`, and `./a2ui/render`.
  - Zero business logic remains in `src/agent/a2ui.ts`.

## Test Matrix

Add end-to-end store CoW tests in `src/ts/vertebra-client/tests/agent/a2ui.test.ts`:

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| Store CoW structural sharing on nested update | Create surface with `{ a: { x: 1 }, big: { nested: [1, 2, 3] } }`, send `updateDataModel` at `/a/x` | `after.dataModel !== before.dataModel`, `after.dataModel.a !== before.dataModel.a`, `after.dataModel.big === before.dataModel.big` (exact reference preserved), `before.dataModel.a.x === 1` |
| Store CoW structural sharing on delete | Delete `/a/x` via `value: null` | `after.dataModel.big === before.dataModel.big` and `/a/x` resolves to `undefined` |
| Barrel parity across `./a2ui`, `./agent`, and root `.` | Existing + barrel checks | All A2UI exports resolve identically from `a2ui.ts`, `agent/index.ts`, and `index.ts` |

## Verification

```bash
bun --cwd src/ts/vertebra-client run lint
bun --cwd src/ts/vertebra-client run typecheck
bun --cwd src/ts/vertebra-client run test -- tests/agent/a2ui.test.ts
```

## Acceptance Criteria

- `src/ts/vertebra-client/src/agent/a2ui.ts` is reduced to a thin re-export barrel (~40 LOC) backed by `types.ts`, `pointer.ts`, `store.ts`, and `render.ts`.
- `A2UISurfaceStore` performs CoW updates on `updateDataModel` preserving untouched sibling object references.
- `bun run lint`, `bun run typecheck`, and `tests/agent/a2ui.test.ts` pass with zero errors.
