---
type: Task
id: "perf-headroom:ch08:t01"
chapter_id: ch08-typescript-client
title: A2UI updates copy only the pointer path
description: updateDataModel copies the root and each container it descends instead of deep-cloning the whole model; parseComponent drops its redundant spread and the HTML renderer builds child markup only where it is used.
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd_with_bench
worksheet_format: compact
depends_on: []
read_set:
  - src/ts/vertebra-client/src/agent/a2ui.ts
  - src/ts/vertebra-client/tests/agent/a2ui.test.ts
  - src/ts/vertebra-client/src/agent/json.ts
files:
  - src/ts/vertebra-client/src/agent/a2ui.ts
  - src/ts/vertebra-client/tests/agent/a2ui.test.ts
  - src/ts/vertebra-client/tests/bench/a2ui.bench.ts
tests:
  - src/ts/vertebra-client/tests/agent/a2ui.test.ts
estimated_loc: 340
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: upsert
    resource: repo:src/ts/vertebra-client/src/agent/a2ui.ts::upsertAtPointer
    title: "Pointer write that clones the whole model"
  - id: merge
    resource: repo:src/ts/vertebra-client/src/agent/a2ui.ts::deepMergeObjects
    title: "Merge that clones its base at every depth"
  - id: render
    resource: repo:src/ts/vertebra-client/src/agent/a2ui.ts::renderNodeToHtml
    title: "HTML renderer that builds unused child markup"
  - id: a2ui-tests
    resource: repo:src/ts/vertebra-client/tests/agent/a2ui.test.ts
    title: "A2UI processor tests"
tags: [a2ui, copy-on-write, performance]
---

# ch08:t01 — A2UI Updates Copy Only the Pointer Path

## Objective & Scope Boundary

Make an `updateDataModel` message cost O(path depth + value size) instead of O(model size) (R8.1).[^upsert] Remove two allocations in the same file (R8.9): the spread in `parseComponent`, and child HTML that `renderNodeToHtml` builds for `Table`, `TextField`, `Image`, and `Divider` and then discards.[^render]

Out of scope: `createSurface`, `updateComponents`, binding resolution, and every exported signature.

## Bounded Read Manifest

- `src/ts/vertebra-client/src/agent/a2ui.ts`: `cloneObjectSafe`, `deepCloneSafe`, `deepMergeObjects`, `deleteAtPointer`, `descendOrCreateContainer`, `mergeOrCloneValue`, `writeLeafValue`, `upsertAtPointer`, `parseComponent`, `A2UISurfaceStore.applyDataModelUpdate`, `renderNodeToHtml`.
- `src/ts/vertebra-client/src/agent/json.ts`: `rpcObject`, which the oracle imports.
- `src/ts/vertebra-client/tests/agent/a2ui.test.ts`: the test "processes createSurface, updateComponents, updateDataModel (replace/merge), and deleteSurface" and the prototype-path test.

## Contracts & Edge Cases

- Add a private `shallowCopyContainer(value)`: an array returns `value.slice()`; an object returns a new object with its own enumerable keys, skipping `FORBIDDEN_PATH_KEYS`, without recursing.
- `upsertAtPointer`: copy the root, then for each intermediate segment copy the existing child container and assign the copy into the copied parent. A missing or primitive child becomes `{}` as in `descendOrCreateContainer`. `writeLeafValue` then writes into the last copy.
- `deleteAtPointer`: walk the path read-only first. If any segment is missing or invalid, return `shallowCopyContainer(root)`. Otherwise copy along the path and `splice` or `delete` on the last copy.
- `deepMergeObjects(base, patch)`: shallow-copy `base`, recurse only for keys where both sides pass `rpcObject` (any non-null, non-array object, as today), and `deepCloneSafe` every other incoming value. Keys absent from `patch` keep their identity. The check stays `rpcObject`: a plain-prototype check would change the result for a `Date` in a merge patch, which today merges as an object with no own keys over an existing object and clones to `{}` elsewhere.
- Root updates in `applyDataModelUpdate`: merge with `null` returns `shallowCopyContainer(current)`; replace keeps `cloneObjectSafe(value)`, because incoming values are always deep-cloned.
- Incoming values are deep-cloned with forbidden-key filtering, as today, so no caller object is aliased into the model.
- Every result strictly equals (`toStrictEqual`) what the full-clone version returns, including array holes from writing past the end, absent rather than `undefined` keys after a delete, and a failed descent through an array with a non-index segment.
- No container reachable from an earlier snapshot is written.
- A caller that mutates an old snapshot despite its `Readonly` type now also changes later snapshots that share the touched subtree. That is outside the typed contract.
- `parseComponent` returns `cloned` directly. The spread only re-set `id`, `component`, `@catalogId`, and `child` to the values `cloned` already holds, in the same key positions.
- `renderNodeToHtml` builds `childrenHtml` only in the branches that use it: `Text`, `Button`, `Metric`, `Card`, `Form`, and the default. Output strings stay identical.

## Test Matrix

Before changing `a2ui.ts`, copy today's `cloneObjectSafe`, `deepCloneSafe`, `deepMergeObjects`, `deleteAtPointer`, `descendOrCreateContainer`, `mergeOrCloneValue`, `writeLeafValue`, `upsertAtPointer`, `FORBIDDEN_PATH_KEYS`, and `ARRAY_INDEX_PATTERN` into `tests/agent/a2ui.test.ts` verbatim, and import `rpcObject` from `../../src/agent/json`. Add an oracle `applyOracle(model, segments, value, mode)` that mirrors the root and non-root branches of `A2UISurfaceStore.applyDataModelUpdate`. The oracle is the full-clone reference; it never changes in this task.

Add these rows and run them against the current code first. Every row except "Untouched subtrees keep identity" passes before and after the change; that row fails before it, because today's code clones every subtree.

Model comparisons use `toStrictEqual`, never `toEqual`: `toEqual` ignores array holes and properties whose value is `undefined`, so a delete written as `obj[k] = undefined`, or an array with its holes filled, would pass it.

| Test | Assertion |
| --- | --- |
| Result equals the full-clone oracle | Over a seeded sequence of 200 replace, merge, delete, and `/-` append updates on a nested model, after every step the store's `dataModel` equals (`toStrictEqual`) the oracle's model, which is fed the same messages from the same start |
| Earlier snapshots stay unchanged | The test keeps every snapshot of the sequence and a `structuredClone` of each, taken before the next update; after the last step, every retained snapshot still equals its clone (`toStrictEqual`) |
| Update result at the pointer | In the same sequence: replace reads back the value, delete reads back `undefined` and the key is absent (`not.toHaveProperty`), append reads back as the last element, and merge reads back the merged object |
| Untouched subtrees keep identity | After a replace at `/a/x`, `dataModel.b` is the same object (`toBe`) as before; `dataModel` and `dataModel.a` are new objects |
| Invalid delete path | Deleting `/missing/leaf` or `/list/notAnIndex` yields a model equal (`toStrictEqual`) to the previous one and to the oracle |
| Upsert through a non-index array segment | A replace at `/list/notAnIndex/x` yields a model equal (`toStrictEqual`) to the previous one and to the oracle |
| Upsert creates missing containers | A replace at `/missing/deep/leaf` and at `/list/5/x` past the end of `list` equal the oracle (`toStrictEqual`), including the array holes |
| `Date` in a merge patch | A merge of `{ settings: new Date(0), fresh: new Date(0) }` at the root, where `settings` holds an object with keys and `fresh` is absent, and a merge of `new Date(0)` at `/settings`, each passed as an object message rather than JSON text, equal the oracle (`toStrictEqual`) |
| Renderer output | Existing render tests pass unchanged |

Bench `tests/bench/a2ui.bench.ts` with one `A2UISurfaceStore` whose model holds 1,000 items under `/items` (each `{ id, title, tags: [3 strings] }`), a `/settings` object, and a `/log` array:

- Replace `/items/500/title`.
- Append to `/log/-`; every 1,000th iteration replaces `/log` with `[]`.
- Merge `{ theme: "dark" }` at `/settings`.

## Verification

```bash
source .tmp/bench-env.sh
make lint-ts
(cd src/ts/vertebra-client && NODE_OPTIONS="--localstorage-file=${TMPDIR:-/tmp}/vertebra-vitest-localstorage" bunx vitest run --reporter=dot tests/agent/a2ui.test.ts)
(cd src/ts/vertebra-client && bunx vitest bench --run tests/bench/a2ui.bench.ts)
```

Follow the chapter's bench-run procedure for before and after numbers. The before-and-after files are `src/agent/a2ui.ts` only.

## Acceptance Criteria

- Every test row passes after the change. "Untouched subtrees keep identity" failed before it; every other row passed before it.[^a2ui-tests]
- Each bench case's after median beats its before median by more than the spread (the larger of the two sides' maximum minus minimum), or the path-copy change is reverted under the keep rule and the oracle rows stay. The `parseComponent` and renderer edits stay either way.
- The commit body records the median `hz` before and after and the spread for each case.[^merge]

[^upsert]: repo:src/ts/vertebra-client/src/agent/a2ui.ts::upsertAtPointer
[^merge]: repo:src/ts/vertebra-client/src/agent/a2ui.ts::deepMergeObjects
[^render]: repo:src/ts/vertebra-client/src/agent/a2ui.ts::renderNodeToHtml
[^a2ui-tests]: repo:src/ts/vertebra-client/tests/agent/a2ui.test.ts
