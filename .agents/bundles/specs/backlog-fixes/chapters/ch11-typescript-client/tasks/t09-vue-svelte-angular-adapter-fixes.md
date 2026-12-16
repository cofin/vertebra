---
type: Task
id: "ch11:t09"
chapter_id: ch11-typescript-client
title: "Fix Vue, Svelte, and Angular adapter reactivity, falsy payloads, AbortSignal, and DI (#537)"
description: "Add deep/reactive input & enabled tracking, falsy payload preservation, AbortSignal cancellation, ClientCallOptions, and DI/cleanup support across vue/index.ts, svelte/index.ts, and angular/index.ts."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/ts/vertebra-client/src/vue/index.ts:8-87"
  - "src/ts/vertebra-client/src/svelte/index.ts:44-123"
  - "src/ts/vertebra-client/src/angular/index.ts:6-87"
  - "src/ts/vertebra-client/tests/svelte.test.ts:8-13"
  - "src/ts/vertebra-client/tests/angular.test.ts:92-98"
files:
  - src/ts/vertebra-client/src/vue/index.ts
  - src/ts/vertebra-client/src/svelte/index.ts
  - src/ts/vertebra-client/src/angular/index.ts
tests:
  - src/ts/vertebra-client/tests/vue.test.ts
  - src/ts/vertebra-client/tests/svelte.test.ts
  - src/ts/vertebra-client/tests/angular.test.ts
estimated_loc: 185
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: cfd95a95f
sources:
  - id: vue-adapter
    resource: repo:src/ts/vertebra-client/src/vue/index.ts::useQuery
    title: "Vue 3.5 query and mutation composables"
  - id: svelte-adapter
    resource: repo:src/ts/vertebra-client/src/svelte/index.ts::createQuery
    title: "Svelte store query and mutation helpers"
  - id: angular-adapter
    resource: repo:src/ts/vertebra-client/src/angular/index.ts::injectQuery
    title: "Angular signal query and mutation helpers"
tags:
  - typescript
  - vue
  - svelte
  - angular
  - abort-signal
completed_at: 2026-12-16T15:16:19Z
blocked_reason: null
---

# Task ch11:t09 — Fix Vue, Svelte, and Angular adapter reactivity, falsy payloads, AbortSignal, and DI (#537)

## Objective & Scope Boundary

Fix the Vue, Svelte, and Angular adapter reactivity, falsy-payload, `AbortSignal` cancellation, and DI/lifecycle bugs in GitHub issue `#537` across `vue/index.ts`, `svelte/index.ts`, and `angular/index.ts`.

## Bounded Read Manifest

- `src/ts/vertebra-client/src/vue/index.ts:8-87` (`provideClient`, `useQuery`, `useMutation`)
- `src/ts/vertebra-client/src/svelte/index.ts:44-123` (`setClient`, `createQuery`, `createMutation`)
- `src/ts/vertebra-client/src/angular/index.ts:6-87` (`ClientService`, `injectQuery`, `injectMutation`)
- `src/ts/vertebra-client/tests/svelte.test.ts:8-13` (`vi.mock("svelte", ...)` harness requiring `onDestroy`)
- `src/ts/vertebra-client/tests/angular.test.ts:92-98` (`vi.mock("@angular/core", ...)` harness requiring `InjectionToken` and `DestroyRef`)

## Contracts & Edge Cases

- **Vue (`vue/index.ts`)**: Support `provideClient(configOrClient: ClientConfig | HttpClient)`. In `useQuery`, watch `() => toValue(input)` with `{ immediate: true, deep: true }`, and track completion with a `hasFetched` boolean instead of `!data.value` so falsy payloads (`0`, `""`, `false`) do not trigger redundant refetches. Abort any prior in-flight `AbortController` on re-fetch or `onScopeDispose` (guarding `getCurrentScope()`), and forward `ClientCallOptions` (including `options.signal`). Expose `data`, `reset()`, and callbacks on `useMutation`.
- **Svelte (`svelte/index.ts`)**: Support `setClient(configOrClient: ClientConfig | HttpClient)`. In `createQuery`, accept `Readable<TInput>` or `TInput | (() => TInput)` for `input` and `Readable<boolean>` or `boolean | (() => boolean)` for `options.enabled`. Subscribe to any `Readable` inputs/enabled stores and re-run `refresh()` on changes while `isEnabled()` is true, forwarding per-call `AbortController` and `ClientCallOptions`. Expose `destroy()` (plus `onDestroy` when inside a component) to unsubscribe and abort in-flight requests, and expose `data` and `reset()` on `createMutation`.
- **Angular (`angular/index.ts`)**: Add `provideVertebra(configOrClient: ClientConfig | HttpClient)` / `VERTEBRA_CLIENT` `InjectionToken` while preserving `ClientService.init(config)` backward compatibility. In `injectQuery`, make `input` optional (`input?: () => TInput`), read `options.enabled?.()` inside `effect()` before `untracked(() => execute())` so toggling `enabled` triggers fetches, rename local `const fetch` to `execute`, cancel active `AbortController` requests on effect cleanup (`onCleanup`) and `DestroyRef`, and forward `ClientCallOptions`. Expose `data` and `reset()` on `injectMutation`.

## Test Matrix

- Extend `src/ts/vertebra-client/tests/vue.test.ts` with tests verifying deep reactive `input` updates, falsy payload (`0`, `""`, `false`) preservation when `enabled` toggles, `AbortSignal` cancellation on re-fetch/`onScopeDispose`, and `HttpClient` instance injection.
- Extend the `vi.mock("svelte", ...)` harness in `src/ts/vertebra-client/tests/svelte.test.ts:8-13` with `onDestroy` and add tests verifying `Readable` `input` and `enabled` tracking, `AbortSignal` cancellation on `destroy()`/re-fetch, and `createMutation` `reset()`.
- Extend the `vi.mock("@angular/core", ...)` harness in `src/ts/vertebra-client/tests/angular.test.ts:92-98` with `InjectionToken` and `DestroyRef` and add tests verifying `enabled()` signal transitions trigger `injectQuery`, optional `input`, `AbortSignal` cleanup on destroy, and `provideVertebra()` injection.

## Verification

```bash
cd src/ts/vertebra-client && bun run lint && bun run typecheck && NODE_OPTIONS="--localstorage-file=${TMPDIR:-/tmp}/vertebra-vitest-localstorage" bunx vitest run tests/vue.test.ts tests/svelte.test.ts tests/angular.test.ts
```

## Acceptance Criteria

- Vue, Svelte, and Angular criteria from issue `#537` pass in `vue.test.ts`, `svelte.test.ts`, and `angular.test.ts`.
- `bun run lint` and `bun run typecheck` pass with zero errors.
