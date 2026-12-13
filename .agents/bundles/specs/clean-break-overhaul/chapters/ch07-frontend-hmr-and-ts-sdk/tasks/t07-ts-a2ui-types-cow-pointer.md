---
type: Task
id: "ch07:t07"
chapter_id: ch07-frontend-hmr-and-ts-sdk
title: "Extract A2UI types and copy-on-write JSON Pointer mutation module"
description: "Extract A2UI v1.0 constants and types into src/agent/a2ui/types.ts and implement O(path_depth) copy-on-write JSON Pointer upsert and delete helpers in src/agent/a2ui/pointer.ts preserving untouched sibling references."
worksheet_format: full
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch07:t05"
read_set:
  - "src/ts/vertebra-client/src/agent/a2ui.ts:1-175"
  - "src/ts/vertebra-client/src/agent/a2ui.ts:176-448"
  - "src/ts/vertebra-client/tests/agent/a2ui.test.ts:1-175"
files:
  - src/ts/vertebra-client/src/agent/a2ui/types.ts
  - src/ts/vertebra-client/src/agent/a2ui/pointer.ts
tests:
  - src/ts/vertebra-client/tests/agent/a2ui.test.ts
estimated_loc: 240
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: c53f4172
sources:
  - id: ts-a2ui
    resource: "repo:src/ts/vertebra-client/src/agent/a2ui.ts::A2UISurfaceStore"
    title: "A2UI v1.0 surface store and JSON Pointer updates"
  - id: perf-research
    resource: "repo:.agents/bundles/specs/clean-break-overhaul/research/performance-headroom_20261211.md"
    title: "Primary-Source Audit: A2UI copy-on-write pointer update lead"
tags:
  - typescript
  - a2ui
  - copy-on-write
  - refactoring
---

# Task ch07:t07 — Extract A2UI types and copy-on-write JSON Pointer mutation module

## Objective & Scope Boundary

Begin splitting `src/ts/vertebra-client/src/agent/a2ui.ts`[^ts-a2ui] (1,021 LOC) into focused submodules under `src/ts/vertebra-client/src/agent/a2ui/` and replace the `O(model_size)` full-tree `cloneObjectSafe(root)` inside `deleteAtPointer` and `upsertAtPointer` with `O(path_depth)` copy-on-write (CoW) structural sharing[^perf-research]:

1. Create `src/ts/vertebra-client/src/agent/a2ui/types.ts` containing all A2UI v1.0 protocol constants, internal sets (`FORBIDDEN_PATH_KEYS`, `ARRAY_INDEX_PATTERN`, `STRUCTURAL_COMPONENT_KEYS`), and exported types/interfaces.
2. Create `src/ts/vertebra-client/src/agent/a2ui/pointer.ts` containing `isA2UIPathBinding`, `decodePointerSegments`, `resolveA2UIPointer`, `resolveA2UIBinding`, `createA2UIActionPayload`, `cloneObjectSafe`, `deepCloneSafe`, `deepMergeObjects`, `deleteAtPointer` (CoW), and `upsertAtPointer` (CoW).

Do not edit `src/ts/vertebra-client/src/agent/a2ui.ts` in this task (`ch07:t08` finishes extracting `render.ts` and `store.ts` and converts `src/agent/a2ui.ts` into the thin re-export barrel).

## Bounded Read Manifest

- `src/ts/vertebra-client/src/agent/a2ui.ts:1-175` — A2UI constants, forbidden path keys, and exported interfaces/types.
- `src/ts/vertebra-client/src/agent/a2ui.ts:176-448` — `isA2UIPathBinding`, `decodePointerSegments`, `resolveA2UIPointer`, `resolveA2UIBinding`, `createA2UIActionPayload`, cloning, merging, `deleteAtPointer`, and `upsertAtPointer`.
- `src/ts/vertebra-client/tests/agent/a2ui.test.ts:1-175` — pointer upsert, merge, array append (`/-`), delete (`null`), and root merge test expectations.

## Symbol & Signature Contracts

1. **`src/ts/vertebra-client/src/agent/a2ui/types.ts`**:
   - Export every constant and type currently in `src/ts/vertebra-client/src/agent/a2ui.ts:3-167`:
     `A2UI_PROTOCOL_VERSION`, `A2UI_MIME_TYPE`, `A2UI_MCP_EXTENSION`, `A2UI_A2A_EXTENSION`, `A2UI_BASIC_CATALOG_ID`, `A2UI_STANDARD_CATALOG_IDS`, `A2UIErrorCode`, `A2UIError`, `A2UIPathBinding`, `A2UIComponent`, `A2UICreateSurfacePayload`, `A2UIUpdateComponentsPayload`, `A2UIUpdateDataModelPayload`, `A2UIDeleteSurfacePayload`, `A2UIMessage`, `A2UISurfaceState`, `A2UIProcessResult`, `A2UISurfaceStoreEvent`, `A2UISurfaceStoreListener`, `A2UISurfaceStoreOptions`, `A2UIActionInput`, `A2UIActionPayload`, `A2UIRenderNode`.
   - Export internal shared constants for sibling A2UI submodules:
     `FORBIDDEN_PATH_KEYS`, `ARRAY_INDEX_PATTERN`, `STRUCTURAL_COMPONENT_KEYS`.
2. **`src/ts/vertebra-client/src/agent/a2ui/pointer.ts`**:
   - Import `{ rpcObject } from "../json"` and shared types/constants from `./types`.
   - Export public helpers: `isA2UIPathBinding`, `resolveA2UIPointer`, `resolveA2UIBinding`, `createA2UIActionPayload`.
   - Export submodule helpers: `decodePointerSegments`, `cloneObjectSafe`, `deepCloneSafe`, `deepMergeObjects`, `deleteAtPointer`, `upsertAtPointer`.
   - **Copy-on-Write `deepMergeObjects(base, patch)`**:
     - Shallow-copy `base` (`const merged: Record<string, unknown> = { ...base };` — `base` is already sanitized at ingest, and strip any forbidden key defensively if present only when copying untrusted roots via `cloneObjectSafe`).
     - Iterate `Object.entries(patch)` skipping `FORBIDDEN_PATH_KEYS`: if `rpcObject(existing) && rpcObject(value)`, recurse `deepMergeObjects(existing, value)`; else assign `deepCloneSafe(value)`. Untouched sibling keys on `base` keep their exact object references.
   - **Copy-on-Write `deleteAtPointer(root, segments)`**:
     - Return `root as Record<string, unknown>` if `segments.length === 0`.
     - Implement recursive helper `deleteRecursive(container: unknown, segments: readonly string[], depth: number): { readonly next: unknown; readonly changed: boolean }`:
       - At leaf (`depth === segments.length - 1`):
         - If `Array.isArray(container)`: validate `ARRAY_INDEX_PATTERN.test(seg)`, `idx = Number(seg)`, if `idx >= container.length` return `{ next: container, changed: false }`; else clone only this array (`const copy = container.slice(); copy.splice(idx, 1); return { next: copy, changed: true };`).
         - If `rpcObject(container)`: if `!Object.hasOwn(container, seg)` return `{ next: container, changed: false }`; else shallow-copy `{ ...container }`, `delete copy[seg]`, return `{ next: copy, changed: true }`.
         - Otherwise return `{ next: container, changed: false }`.
       - At intermediate `depth`:
         - Read child (`container[idx]` for valid array index, `container[seg]` for own object key); if missing or invalid index return `{ next: container, changed: false }`.
         - Recurse on child at `depth + 1`. If `!childResult.changed`, return `{ next: container, changed: false }` (zero allocations on no-op deletes).
         - Otherwise shallow-copy ONLY `container` (`container.slice()` or `{ ...container }`), set `copy[key] = childResult.next`, and return `{ next: copy, changed: true }`.
   - **Copy-on-Write `upsertAtPointer(root, segments, value, mode)`**:
     - Implement recursive helper `upsertRecursive(container: unknown, segments: readonly string[], depth: number, value: unknown, mode: "replace" | "merge"): { readonly next: unknown; readonly changed: boolean }`:
       - At leaf (`depth === segments.length - 1`):
         - If `Array.isArray(container)`: for `seg === "-"`, return `{ next: [...container, deepCloneSafe(value)], changed: true }`; for valid `ARRAY_INDEX_PATTERN`, shallow-copy `const copy = container.slice()`, write `copy[idx] = mergeOrCloneValue(container[idx], value, mode)`, return `{ next: copy, changed: true }`; else `{ next: container, changed: false }`.
         - If `rpcObject(container)`: shallow-copy `const copy = { ...container }`, write `copy[seg] = mergeOrCloneValue(Object.hasOwn(container, seg) ? container[seg] : undefined, value, mode)`, return `{ next: copy, changed: true }`.
         - Otherwise `{ next: container, changed: false }`.
       - At intermediate `depth`:
         - If `Array.isArray(container)`: require valid `ARRAY_INDEX_PATTERN`, read `existing = container[idx]`, treat non-object/non-array `existing` as new `{}`, recurse at `depth + 1`; if `!childResult.changed`, return `{ next: container, changed: false }`; shallow-copy array and assign `copy[idx] = childResult.next`.
         - If `rpcObject(container)`: read `existing = Object.hasOwn(container, seg) ? container[seg] : undefined`, treat non-object/non-array `existing` as new `{}`, recurse at `depth + 1`; if `!childResult.changed`, return `{ next: container, changed: false }`; shallow-copy object and assign `copy[seg] = childResult.next`.
         - Otherwise `{ next: container, changed: false }`.
     - Ensure `mergeOrCloneValue` always deep-clones incoming untrusted `value` via `deepCloneSafe(value)` so post-call mutations of the caller's payload cannot mutate stored state.

## Edge Cases & Error Semantics

- Forbidden keys (`__proto__`, `constructor`, `prototype`) are still rejected by `decodePointerSegments` and stripped by `cloneObjectSafe` and `deepMergeObjects`.
- Deleting a missing key or out-of-bounds array index returns the original `root` without allocating intermediate clones.
- Updating `/a/b/c` creates new references ONLY for `root`, `root.a`, and `root.a.b`; sibling objects such as `root.unrelated` and `root.a.sibling` preserve strict reference equality (`===`) while the previous `root` snapshot remains unmutated.
- Mutating the caller-supplied `value` object after `upsertAtPointer` must never mutate the returned tree.
- Keep every helper function below Biome cognitive complexity `<= 25`.

## Public-Seam Test Blueprint

Add focused CoW pointer tests in `src/ts/vertebra-client/tests/agent/a2ui.test.ts` importing `upsertAtPointer` and `deleteAtPointer` from `../../src/agent/a2ui/pointer`:

1. Verify `upsertAtPointer` along `/a/b/c` creates a new path without mutating the prior snapshot, preserves exact `===` identity for untouched sibling objects (`/unrelated`, `/a/sibling`), and isolates post-call mutations to the caller's incoming payload.
2. Verify `upsertAtPointer` with `mode: "merge"` preserves sibling keys both at the root and inside the merged target object by reference.
3. Verify `upsertAtPointer` array index replacement and `/-` append copy only the path to the array while preserving untouched sibling objects.
4. Verify `deleteAtPointer` deletes keys/array indices with structural sharing and returns the exact `root` reference on missing paths or invalid array indices.

## Verification

```bash
bun --cwd src/ts/vertebra-client run lint
bun --cwd src/ts/vertebra-client run typecheck
bun --cwd src/ts/vertebra-client run test -- tests/agent/a2ui.test.ts
```

## Acceptance Criteria

- `src/ts/vertebra-client/src/agent/a2ui/types.ts` and `src/ts/vertebra-client/src/agent/a2ui/pointer.ts` compile cleanly under strict TypeScript and Biome (`cognitive complexity <= 25`).
- `upsertAtPointer` and `deleteAtPointer` run in `O(path_depth)` allocations with strict structural sharing of untouched siblings and full caller-payload isolation.
- `bun run lint`, `bun run typecheck`, and `tests/agent/a2ui.test.ts` pass with zero errors.

## Notes & Discoveries

- Keeping `a2ui.ts` intact until `ch07:t08` keeps the repo continuously green between sequential tasks while `t07` lands and tests the CoW pointer engine.
