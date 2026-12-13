---
type: Task
id: "ch07:t14"
chapter_id: ch07-frontend-hmr-and-ts-sdk
title: "Add Svelte .data identity emit and lazy SessionStore localStorage reads"
description: "Guard Svelte createQuery/createMutation field stores with Object.is identity checks so object payloads do not re-emit on loading or error transitions, and defer SessionStore localStorage access to O(1) lazy per-key reads on get('user:...')."
worksheet_format: compact
status: stable
state: in_progress
priority: medium
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/ts/vertebra-client/src/svelte/index.ts:1-112"
  - "src/ts/vertebra-client/tests/svelte.test.ts:1-123"
  - "src/ts/vertebra-client/src/store/index.ts:1-93"
  - "src/ts/vertebra-client/tests/store.test.ts:1-64"
files:
  - src/ts/vertebra-client/src/svelte/index.ts
  - src/ts/vertebra-client/src/store/index.ts
tests:
  - src/ts/vertebra-client/tests/svelte.test.ts
  - src/ts/vertebra-client/tests/store.test.ts
estimated_loc: 115
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch07
claimed_at: 2026-12-13T05:43:40Z
commit: null
sources:
  - id: ts-svelte
    resource: "repo:src/ts/vertebra-client/src/svelte/index.ts::createQuery"
    title: "Svelte store query and mutation adapters"
  - id: ts-store
    resource: "repo:src/ts/vertebra-client/src/store/index.ts::SessionStore"
    title: "SessionStore localStorage persistence"
tags:
  - typescript
  - svelte
  - store
  - performance
---

# Task ch07:t14 — Add Svelte `.data` identity emit and lazy `SessionStore` `localStorage` reads

## Objective & Scope Boundary

Fix two client-side runtime inefficiencies:

1. In `src/ts/vertebra-client/src/svelte/index.ts`[^ts-svelte], replace `derived(state, ...)` (which uses Svelte's `safe_not_equal` and treats every object as changed on every `state.update(...)`) with an `Object.is`-guarded `selectField` `Readable` helper so `query.data` (and `error`/`loading`) only emits when its value changes identity.
2. In `src/ts/vertebra-client/src/store/index.ts`[^ts-store], remove eager `this.loadPersistence()` from `SessionStore`'s constructor (which scanned all of `localStorage` at module import time when exporting `const store = new SessionStore()`) and read `localStorage.getItem("vtb:" + key)` lazily once per `"user:"` key on first `get(key)`.

## Bounded Read Manifest

- `src/ts/vertebra-client/src/svelte/index.ts:1-112` — `createQuery`, `createMutation`, and `derived` field projections.
- `src/ts/vertebra-client/tests/svelte.test.ts:1-123` — existing Svelte store stream and mutation tests.
- `src/ts/vertebra-client/src/store/index.ts:1-93` — `SessionStore` constructor, `set`, `get`, `delete`, `saveToDisk`, and `loadPersistence`.
- `src/ts/vertebra-client/tests/store.test.ts:1-64` — existing `SessionStore` tests and `localStorage` mock.

## Contracts & Edge Cases

- **`src/ts/vertebra-client/src/svelte/index.ts`**:
  - Remove the unused `derived` import from `"svelte/store"`, keeping `{ type Readable, writable }`.
  - Add helper:
    ```ts
    function selectField<TState, TValue>(
      source: Readable<TState>,
      selector: (state: TState) => TValue,
    ): Readable<TValue> {
      return {
        subscribe(run: (value: TValue) => void): () => void {
          let hasValue = false;
          let current!: TValue;
          return source.subscribe((state) => {
            const next = selector(state);
            if (!hasValue || !Object.is(current, next)) {
              hasValue = true;
              current = next;
              run(next);
            }
          });
        },
      };
    }
    ```
  - Use `selectField(state, (current) => current.data)`, `selectField(state, (current) => current.loading)`, and `selectField(state, (current) => current.error)` in `createQuery`, and `selectField` for `loading` and `error` in `createMutation`.
  - Initial `subscribe` emits synchronously (`hasValue` starts `false`), keeping `svelte/store`'s `get(...)` contract intact.
  - When `refresh()` sets `loading: true` (`onStart`) or `error: err` (`onError`) without replacing `data`, `Object.is(current, next)` is `true` and `query.data` emits zero duplicate notifications even when `data` is a non-null object.
- **`src/ts/vertebra-client/src/store/index.ts`**:
  - Remove `this.loadPersistence()` and the eager constructor scan.
  - Add `private loadedKeys: Set<string> = new Set();` to track which `"user:"` keys have already been lazily read or written.
  - In `get<T = unknown>(key: string): T | undefined`:
    - If `this.state.has(key)`: return `this.state.get(key) as T`.
    - If `key.startsWith("user:") && !this.loadedKeys.has(key)`:
      - Mark `this.loadedKeys.add(key)`.
      - Read `this.readFromDisk(key)`: if `typeof localStorage === "undefined"`, return `undefined`; otherwise `try { const raw = localStorage.getItem(\`vtb:${key}\`); if (raw !== null && raw !== "") { const parsed = JSON.parse(raw) as unknown; this.state.set(key, parsed); return parsed as T; } } catch { return undefined; }`.
    - Return `undefined`.
  - In `set(key: string, value: unknown): void`:
    - If `key.startsWith("user:")`: mark `this.loadedKeys.add(key)` and call `this.saveToDisk(key, value)` (guarding `typeof localStorage === "undefined"` inside `saveToDisk`).
    - Set `this.state.set(key, value)` and call `this.notify(key, value)`.
  - In `delete(key: string): void`:
    - Delete from `this.state`.
    - If `key.startsWith("user:")`: mark `this.loadedKeys.add(key)` and remove `vtb:${key}` from `localStorage` inside a `typeof localStorage !== "undefined"` + `try/catch` guard.
    - Call `this.notify(key, undefined)`.

## Test Matrix

| Case | Test File | Expected Outcome |
| --- | --- | --- |
| Svelte `.data` does not re-emit object on refresh start or error | `tests/svelte.test.ts` | Subscribe to `query.data`, settle `{ id: 7, version: "v1" }`, trigger `refresh()` that fails with 500 -> `query.data` receives ONLY `[null, { id: 7, version: "v1" }]` (2 emissions, not 4); subsequent successful refresh emits the new object (3rd emission) |
| `SessionStore` zero eager `localStorage` access | `tests/store.test.ts` | Spy on `localStorage.getItem` / `key` / `length`; constructing `new SessionStore()` and calling `get("temp:x")` trigger `0` `localStorage` calls |
| `SessionStore` O(1) lazy read & caching | `tests/store.test.ts` | Pre-populate `vtb:user:lang` and `vtb:user:other`; calling `get("user:lang")` twice calls `localStorage.getItem("vtb:user:lang")` once, never reads `vtb:user:other`, and never touches `localStorage.key` |
| `SessionStore` safe when `localStorage` is undefined or throws | `tests/store.test.ts` | `get`/`set`/`delete` with `user:` keys do not throw when `localStorage` is absent or malformed JSON is stored |

## Verification

```bash
bun --cwd src/ts/vertebra-client run lint
bun --cwd src/ts/vertebra-client run typecheck
bun --cwd src/ts/vertebra-client run test -- tests/svelte.test.ts tests/store.test.ts
```

## Acceptance Criteria

- `src/ts/vertebra-client/src/svelte/index.ts` emits `query.data` (and `error`/`loading`) only when `!Object.is(current, next)`.
- `src/ts/vertebra-client/src/store/index.ts` performs zero `localStorage` reads during construction or module import and reads `"user:"` keys lazily in O(1) on first `get(key)`.
- `bun run lint`, `bun run typecheck`, `tests/svelte.test.ts`, and `tests/store.test.ts` pass with zero errors.
