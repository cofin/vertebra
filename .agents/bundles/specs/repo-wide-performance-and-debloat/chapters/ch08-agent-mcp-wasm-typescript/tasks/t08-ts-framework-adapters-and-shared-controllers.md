---
type: Task
id: "ch08:t08"
chapter_id: ch08-agent-mcp-wasm-typescript
title: "TypeScript React 19, Angular race fix, and shared Vue/Svelte/Angular controllers"
description: "Remove React 19 useQuery render-phase useMemo side effects, fix Angular injectMutation overlapping controller race, and extract shared internal/query_controller.ts trimming 30-36% LOC across Vue, Svelte, and Angular."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on:
  - "ch08:t07"
read_set:
  - src/ts/vertebra-client/src/react/index.tsx
  - src/ts/vertebra-client/src/vue/index.ts
  - src/ts/vertebra-client/src/svelte/index.ts
  - src/ts/vertebra-client/src/angular/index.ts
  - src/ts/vertebra-client/src/internal/query_cache.ts
  - src/ts/vertebra-client/src/internal/abort.ts
files:
  - src/ts/vertebra-client/src/internal/query_controller.ts
  - src/ts/vertebra-client/src/react/index.tsx
  - src/ts/vertebra-client/src/vue/index.ts
  - src/ts/vertebra-client/src/svelte/index.ts
  - src/ts/vertebra-client/src/angular/index.ts
tests:
  - src/ts/vertebra-client/tests/react.test.ts
  - src/ts/vertebra-client/tests/vue.test.ts
  - src/ts/vertebra-client/tests/svelte.test.ts
  - src/ts/vertebra-client/tests/angular.test.ts
estimated_loc: 380
plan_revision: 3
plan_commit: f9db7db3
commit: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T21:00:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch08-spec
    resource: ../spec.md
    title: "Chapter 08 specification"
  - id: ts-react
    resource: repo:src/ts/vertebra-client/src/react/index.tsx
    title: "React 19 useQuery useMemo side effects"
  - id: ts-vue
    resource: repo:src/ts/vertebra-client/src/vue/index.ts
    title: "Vue useQuery and useMutation composables"
  - id: ts-svelte
    resource: repo:src/ts/vertebra-client/src/svelte/index.ts
    title: "Svelte createQuery and createMutation stores"
  - id: ts-angular
    resource: repo:src/ts/vertebra-client/src/angular/index.ts
    title: "Angular injectQuery and injectMutation controller race"
tags:
  - typescript
  - react
  - vue
  - svelte
  - angular
  - debloat
---

# ch08:t08: TypeScript React 19, Angular race fix, and shared Vue/Svelte/Angular controllers

## Objective & Scope Boundary

Implement R8.8 by eliminating render-phase `useMemo` side effects in React 19 `useQuery`, fixing concurrent controller tracking in Angular `injectMutation`, and extracting `internal/query_controller.ts` across Vue, Svelte, and Angular (`-30–36%` locally; `-830` to `-1,100` total TS LOC across `t07`–`t08`)[^ch08-spec]. Depends on `ch08:t07` for updated `internal/query_cache.ts` internals.

## Bounded Read Manifest

- `src/ts/vertebra-client/src/react/index.tsx` — `useQuery`, `useMutation`[^ts-react].
- `src/ts/vertebra-client/src/vue/index.ts` — `useQuery`, `useMutation`[^ts-vue].
- `src/ts/vertebra-client/src/svelte/index.ts` — `createQuery`, `createMutation`[^ts-svelte].
- `src/ts/vertebra-client/src/angular/index.ts` — `injectQuery`, `injectMutation`[^ts-angular].

## Contracts & Edge Cases

- **React 19 `useQuery` purity & StrictMode safety (`react/index.tsx`)**:
  - Stop creating `AbortController` instances, attaching `signal.addEventListener`, or mutating `inputRef`/`callMetaRef` inside render / `useMemo`[^ts-react].
  - Retrieve or start the Suspense promise for `use()` cleanly via `QueryCache` dedup without leaking DOM abort listeners on discarded concurrent renders, and manage external `AbortSignal` forwarding and unmount cancellation strictly inside `useEffect` so React 19 StrictMode double-invocation never aborts an active mount fetch[^ts-react].
- **Angular `injectMutation` race fix (`angular/index.ts`)**: Track all in-flight `AbortController` instances in a `Set<AbortController>` (deleting on `finally`) so overlapping `mutate()` calls never overwrite `activeController`; abort every active controller on `destroyRef.onDestroy` and `reset()`, and suppress `onSuccess`/`onError` callbacks after destruction if appropriate or document deterministic callback ordering[^ts-angular].
- **Shared query/mutation controllers (`internal/query_controller.ts`)**:
  - Implement `createQueryController` and `createMutationController` encapsulating `QueryCache.requestKey`, cache hit fast path, `readSeq`/`mutationSeq` stale-write suppression, `combineSignals` cleanup, key subscription lifecycle, `refresh()`, and `dispose()`[^ts-vue][^ts-svelte][^ts-angular].
  - Keep thin framework bindings in `vue/index.ts` (`ref`/`shallowRef`/`watch`/`onScopeDispose`), `svelte/index.ts` (`writable`/`selectField`/`onDestroy`), and `angular/index.ts` (`signal`/`effect`/`DestroyRef`) with zero changes to exported types, function signatures, or SSR `dehydrate`/`hydrate` re-exports.

## Test Matrix

| Case | File | Assertion |
|---|---|---|
| React 19 StrictMode & discarded render | `react.test.ts` | `useQuery` inside `<StrictMode>` resolves without premature abort or leaked `AbortSignal` listeners; unmount aborts in-flight fetch. |
| Angular overlapping `mutate()` + `destroyRef` | `angular.test.ts` | Launching two concurrent `mutate()` calls then destroying injector aborts both controllers and prevents stale state writes. |
| Shared controller parity across Vue/Svelte/Angular | `vue.test.ts`, `svelte.test.ts`, `angular.test.ts` | Cache hits, reactive input changes, `enabled` toggles, `refresh()`, error normalization, and disposal pass identically across all three adapters. |

## Verification

```bash
cd src/ts/vertebra-client && bun run lint && bun run typecheck && bun run test
```

## Acceptance Criteria

- React 19 `useQuery` performs zero listener registration or ref mutation during render and passes StrictMode tests cleanly.
- Angular `injectMutation` tracks and aborts all overlapping calls on destroy/reset with zero stale-state races.
- Vue, Svelte, and Angular delegate core query/mutation state transitions to `internal/query_controller.ts`, trimming `-30–36%` LOC across those three files (and `-830` to `-1,100` total TS LOC across `t07`–`t08`) while passing `bun run lint`, `bun run typecheck`, and `bun run test`.

[^ch08-spec]: `../spec.md`
[^ts-react]: `src/ts/vertebra-client/src/react/index.tsx`
[^ts-vue]: `src/ts/vertebra-client/src/vue/index.ts`
[^ts-svelte]: `src/ts/vertebra-client/src/svelte/index.ts`
[^ts-angular]: `src/ts/vertebra-client/src/angular/index.ts`
