---
type: Task
id: "ch07:t13"
chapter_id: ch07-frontend-hmr-and-ts-sdk
title: "Switch Angular ClientService to plain Injectable(...)(ClientService) and Vue composables to shallowRef"
description: "Replace the @Injectable decorator in src/angular/index.ts with a plain Injectable({ providedIn: 'root' })(ClientService) call removing esbuild's decorator helper chunk, and switch Vue useQuery/useMutation data and error refs to shallowRef."
worksheet_format: compact
status: stable
state: in_progress
priority: medium
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/ts/vertebra-client/src/angular/index.ts:1-88"
  - "src/ts/vertebra-client/tests/angular.test.ts:90-216"
  - "src/ts/vertebra-client/src/vue/index.ts:1-87"
  - "src/ts/vertebra-client/tests/vue.test.ts:1-90"
files:
  - src/ts/vertebra-client/src/angular/index.ts
  - src/ts/vertebra-client/src/vue/index.ts
tests:
  - src/ts/vertebra-client/tests/angular.test.ts
  - src/ts/vertebra-client/tests/vue.test.ts
estimated_loc: 95
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch07
claimed_at: 2026-12-13T05:43:40Z
commit: null
sources:
  - id: ts-angular
    resource: "repo:src/ts/vertebra-client/src/angular/index.ts::ClientService"
    title: "Angular ClientService and signal hooks"
  - id: ts-vue
    resource: "repo:src/ts/vertebra-client/src/vue/index.ts::useQuery"
    title: "Vue query and mutation composables"
  - id: perf-research
    resource: "repo:.agents/bundles/specs/clean-break-overhaul/research/performance-headroom_20261211.md"
    title: "Primary-Source Audit: Angular decorator chunk removal"
tags:
  - typescript
  - angular
  - vue
  - performance
---

# Task ch07:t13 — Switch Angular `ClientService` to plain `Injectable(...)(ClientService)` and Vue composables to `shallowRef`

## Objective & Scope Boundary

Apply two targeted framework adapter optimizations:

1. In `src/ts/vertebra-client/src/angular/index.ts`[^ts-angular], replace `@Injectable({ providedIn: "root" })` decorator syntax on `ClientService` with a plain function invocation `Injectable({ providedIn: "root" })(ClientService);`, eliminating the 4.1 KB esbuild decorator helper chunk imported across client entries[^perf-research].
2. In `src/ts/vertebra-client/src/vue/index.ts`[^ts-vue], replace `ref` with `shallowRef` for `data` (`useQuery`) and `error` (`useQuery` and `useMutation`) so fetched JSON payloads and `Error` objects are not deeply wrapped in Vue reactive `Proxy` trees.

## Bounded Read Manifest

- `src/ts/vertebra-client/src/angular/index.ts:1-88` — `ClientService`, `injectQuery`, and `injectMutation`.
- `src/ts/vertebra-client/tests/angular.test.ts:90-216` — `ts.transpileModule` decorator shim and Angular adapter test suite.
- `src/ts/vertebra-client/src/vue/index.ts:1-87` — `provideClient`, `useClient`, `useQuery`, and `useMutation`.
- `src/ts/vertebra-client/tests/vue.test.ts:1-90` — Vue adapter test suite.

## Contracts & Edge Cases

- **`src/ts/vertebra-client/src/angular/index.ts`**:
  - Remove `@Injectable({ providedIn: "root" })` decorator above `export class ClientService`.
  - Immediately after the class declaration, invoke `Injectable({ providedIn: "root" })(ClientService);`.
  - `@angular/core` v22 types `Injectable({ providedIn: "root" })` as returning `TypeDecorator` (`<T extends Type<any>>(type: T) => T | void`), so this call compiles cleanly under `strict` TypeScript without `experimentalDecorators`.
- **`src/ts/vertebra-client/tests/angular.test.ts`**:
  - Remove the `ts.transpileModule(..., experimentalDecorators: true)` / `new Function(...)` loader shim and import `{ ClientService, injectMutation, injectQuery }` directly from `"../src/angular/index"` (removing unused `node:fs`, `node:path`, `typescript`, `clientModule`, `asyncRunnerModule` imports).
  - Record calls to `angularRuntime.Injectable(options)` and the decorated constructor, asserting `Injectable` was called with `{ providedIn: "root" }` and applied to `ClientService`.
- **`src/ts/vertebra-client/src/vue/index.ts`**:
  - Import `shallowRef` alongside `ref` (or use `shallowRef` for `data` and `error` while keeping `ref(false)` for primitive boolean `loading`).
  - In `useQuery`: `const data = shallowRef<TOutput | null>(null);` and `const error = shallowRef<Error | null>(null);`.
  - In `useMutation`: `const error = shallowRef<Error | null>(null);`.
  - Assigning `data.value = result` and `error.value = err` continues triggering Vue reactivity on every replacement while preserving exact object reference identity without deep proxying.

## Test Matrix

| Case | Test File | Expected Outcome |
| --- | --- | --- |
| Angular plain `Injectable` metadata & direct ESM import | `tests/angular.test.ts` | Direct import succeeds without `experimentalDecorators`, `Injectable` receives `{ providedIn: "root" }` and `ClientService`, and all `injectQuery`/`injectMutation` signal assertions pass |
| Vue `shallowRef` avoids deep `Proxy` wrapping | `tests/vue.test.ts` | `isReactive(query.data.value)` is `false`, `isReactive(query.error.value)` is `false`, `query.data.value` matches fetched payload, and replacing `data.value` on `refresh()` triggers Vue `watch` updates |

## Verification

```bash
bun --cwd src/ts/vertebra-client run lint
bun --cwd src/ts/vertebra-client run typecheck
bun --cwd src/ts/vertebra-client run test -- tests/angular.test.ts tests/vue.test.ts
```

## Acceptance Criteria

- `src/ts/vertebra-client/src/angular/index.ts` uses `Injectable({ providedIn: "root" })(ClientService)` with zero `@` decorator syntax, and `tests/angular.test.ts` imports the module directly as ESM.
- `src/ts/vertebra-client/src/vue/index.ts` uses `shallowRef` for `data` and `error` in `useQuery` and `useMutation`.
- `bun run lint`, `bun run typecheck`, `tests/angular.test.ts`, and `tests/vue.test.ts` pass with zero errors.
