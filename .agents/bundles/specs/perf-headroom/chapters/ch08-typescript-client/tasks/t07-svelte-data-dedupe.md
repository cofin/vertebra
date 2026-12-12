---
type: Task
id: "perf-headroom:ch08:t07"
chapter_id: ch08-typescript-client
title: Svelte data store emits on identity change
description: createQuery backs its .data store with a derived store that forwards the data only when its identity changes, so a refresh start or error no longer re-emits the same object.
status: stable
state: pending
priority: P3
verification_strategy: behavior_tdd_with_counts
worksheet_format: compact
depends_on: []
read_set:
  - src/ts/vertebra-client/src/svelte/index.ts
  - src/ts/vertebra-client/tests/svelte.test.ts
files:
  - src/ts/vertebra-client/src/svelte/index.ts
  - src/ts/vertebra-client/tests/svelte.test.ts
tests:
  - src/ts/vertebra-client/tests/svelte.test.ts
estimated_loc: 60
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: create-query
    resource: repo:src/ts/vertebra-client/src/svelte/index.ts::createQuery
    title: "Svelte query with derived sub-stores"
  - id: svelte-tests
    resource: repo:src/ts/vertebra-client/tests/svelte.test.ts
    title: "Svelte adapter tests"
tags: [svelte, stores, rendering]
---

# ch08:t07 — Svelte Data Store Emits on Identity Change

## Objective & Scope Boundary

`svelte/store` treats every non-null object as changed (`safe_not_equal`), so `.data` re-emits the same object when `refresh()` starts and when it fails (R8.8).[^create-query] After this task, `.data` emits only when the data object changes identity.

Out of scope: the combined store, `.loading`, `.error`, and `createMutation`.

## Bounded Read Manifest

- `src/svelte/index.ts`: `createQuery`, its `state` writable, and the `derived` calls in its return value.
- `tests/svelte.test.ts`: the test "drives svelte/store streams across loading -> data, error capture, and sequence cancellation without runes".[^svelte-tests]

## Contracts & Edge Cases

- Replace `data: derived(state, (current) => current.data)` with the two-argument form: `derived(state, (current, set) => { ... }, null)`.
- The callback keeps `lastData` in the `createQuery` closure, initialised to `null`. It calls `set(current.data)` and updates `lastData` only when `!Object.is(current.data, lastData)`.
- The initial value `null` equals the initial `state.data`, so a first subscriber still receives exactly one `null`.
- After every subscriber leaves and a new one arrives, the store re-reads `state` and forwards only a changed identity. The new subscriber receives the current value once, as Svelte stores always do.
- Primitive data values already deduplicate in Svelte; their behaviour is unchanged.
- The type of `SvelteQueryResult.data` stays `Readable<TOutput | null>`.

## Test Matrix

Add one test to `tests/svelte.test.ts`. It fails against the current code.

| Step | `.data` emissions so far |
| --- | --- |
| Subscribe to `query.data` | `[null]` |
| First fetch resolves with `obj1` | `[null, obj1]` |
| `refresh()` starts | unchanged |
| Refresh resolves with a new `obj2` | `[null, obj1, obj2]` |
| `refresh()` fails with a 500 | unchanged |

Assert the emitted values by identity (`toBe`) against the parsed responses read through `get(query.data)`. The existing test passes unchanged.

## Verification

```bash
source .tmp/bench-env.sh
make lint-ts
(cd src/ts/vertebra-client && NODE_OPTIONS="--localstorage-file=${TMPDIR:-/tmp}/vertebra-vitest-localstorage" bunx vitest run --reporter=dot tests/svelte.test.ts)
```

## Acceptance Criteria

- The new test passes, and failed before the change.
- The commit body records the `.data` emission count for the sequence above. Reading the current code predicts six before (one extra at each refresh start and one at the error) and three after; the recorded numbers are the measured ones.
- Keep rule: the task is a count run, so the change stays only if the measured emission count drops. Otherwise revert the source change and the new test, and record the counts.

[^create-query]: repo:src/ts/vertebra-client/src/svelte/index.ts::createQuery
[^svelte-tests]: repo:src/ts/vertebra-client/tests/svelte.test.ts
