---
type: Task
id: "perf-headroom:ch08:t08"
chapter_id: ch08-typescript-client
title: Session store reads storage on first access
description: SessionStore scans localStorage on its first get, set, or delete instead of in its constructor, and the module's store singleton is marked pure so bundlers can drop it when unused.
status: stable
state: pending
priority: P2
verification_strategy: behavior_tdd_with_bench
worksheet_format: compact
depends_on: []
read_set:
  - src/ts/vertebra-client/src/store/index.ts
  - src/ts/vertebra-client/tests/store.test.ts
  - src/ts/vertebra-client/src/index.ts
files:
  - src/ts/vertebra-client/src/store/index.ts
  - src/ts/vertebra-client/tests/store.test.ts
  - src/ts/vertebra-client/tests/bench/store.bench.ts
tests:
  - src/ts/vertebra-client/tests/store.test.ts
estimated_loc: 140
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: store
    resource: repo:src/ts/vertebra-client/src/store/index.ts::SessionStore
    title: "Session store that scans storage in its constructor"
  - id: store-tests
    resource: repo:src/ts/vertebra-client/tests/store.test.ts
    title: "Session store tests with a stubbed localStorage"
tags: [store, local-storage, startup]
---

# ch08:t08 — Session Store Reads Storage on First Access

## Objective & Scope Boundary

`src/index.ts` re-exports `store`, so every native import of the root module runs `new SessionStore()`, which scans all of `localStorage` (R8.10).[^store] After this task, construction touches no storage, and the first `get`, `set`, or `delete` loads persisted `user:` keys.

Out of scope: the `user:` and `vtb:` prefixes, `subscribe`, notification semantics, and `saveToDisk`.

## Bounded Read Manifest

- `src/store/index.ts`: `SessionStore` constructor, `get`, `set`, `delete`, `loadPersistence`, and the `store` export.
- `tests/store.test.ts`: the `beforeEach` `localStorage` stub and the test "loads persistent values on initialization".[^store-tests]

## Contracts & Edge Cases

- Add a private `loaded = false` flag and a private `ensureLoaded()`. It returns at once when `loaded` is true; otherwise it sets `loaded = true`, then runs `loadPersistence()`.
- `get`, `set`, and `delete` call `ensureLoaded()` first. The constructor no longer calls `loadPersistence()`. `subscribe` loads nothing.
- `export const store = /* @__PURE__ */ new SessionStore();`.
- What a caller can observe:
  - A `vtb:user:` value written to `localStorage` after construction and before first access is now visible on that first access. Today it is invisible.
  - A storage error, such as a `SecurityError` from a sandboxed frame, no longer fails the module import. The scan's error surfaces once, from the first `get`, `set`, or `delete`, because `loaded` is set before the scan.
  - After that, `get` reads memory only, and `set` of a `user:` key stores in memory and warns through `saveToDisk`, which catches the error as it does today. `delete` of a `user:` key still calls `localStorage.removeItem` directly, so it throws the storage error on every call.
- A first `set` on a persisted key loads first, then overwrites, so the new value wins. A first `delete` loads first, then removes the key from memory and storage.
- Malformed JSON entries are still skipped silently.

## Test Matrix

Add to `tests/store.test.ts`. Rows 1, 2, and 5 fail against the current code. Rows 3 and 4 pass before and after.

| # | Test | Assertion |
| --- | --- | --- |
| 1 | Construction reads no storage | A stub that counts `key`, `getItem`, and `length` reads records zero reads after `new SessionStore()` |
| 2 | First access sees later writes | Construct, then `localStorage.setItem("vtb:user:late", '"v"')`, then `get("user:late")` returns `"v"` |
| 3 | First `set` overrides a persisted key | Persist `vtb:user:a = 1`, construct, `set("user:a", 2)`: `get("user:a")` is `2` and storage holds `2` |
| 4 | First `delete` removes a persisted key | Persist `vtb:user:a`, construct, `delete("user:a")`: `get` returns `undefined` and storage has no `vtb:user:a` |
| 5 | Storage errors surface on first access | With a `localStorage` getter that throws a `SecurityError`, `new SessionStore()` does not throw, the first `get` throws that error, a second `get` returns `undefined`, `set("user:a", 1)` warns once and `get("user:a")` then returns `1`, and two `delete("user:a")` calls each throw that error |

The existing tests pass unchanged.

Bench `tests/bench/store.bench.ts` stubs `localStorage` with 200 entries, 50 of them `vtb:user:` keys holding small JSON values. It benches `new SessionStore()`, and `new SessionStore()` followed by one `get`.

## Verification

```bash
source .tmp/bench-env.sh
make lint-ts
(cd src/ts/vertebra-client && NODE_OPTIONS="--localstorage-file=${TMPDIR:-/tmp}/vertebra-vitest-localstorage" bunx vitest run --reporter=dot tests/store.test.ts)
(cd src/ts/vertebra-client && bunx vitest bench --run tests/bench/store.bench.ts)
```

Follow the chapter's bench-run procedure. The before-and-after file is `src/store/index.ts`. The keep rule applies to the construction case: the change stays only if its after median beats the before median by more than the spread (the larger of the two sides' maximum minus minimum). The construction-plus-get case must not fall by more than its spread.

## Acceptance Criteria

- Rows 1–5 and the existing tests pass.
- The commit body records the bench medians and spreads for both cases.

[^store]: repo:src/ts/vertebra-client/src/store/index.ts::SessionStore
[^store-tests]: repo:src/ts/vertebra-client/tests/store.test.ts
