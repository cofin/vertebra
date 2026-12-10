---
type: Task
id: "ch05-dead-code-deslop-and-hygiene:t11"
chapter_id: ch05-dead-code-deslop-and-hygiene
title: "Guard TypeScript HMR and Vite console logs behind debug option and sync bundle"
description: "Silence all 8 default console.log calls in hmr/index.ts and vite/index.ts unless debug is enabled and run make ts-build to sync _js/bundle/."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/ts/vertebra-client/src/hmr/index.ts:94-299"
  - "src/ts/vertebra-client/src/vite/index.ts:1-102"
  - "src/ts/vertebra-client/tests/realtime.test.ts:337-362"
  - "src/ts/vertebra-client/tests/vite.test.ts:129-197"
files:
  - src/ts/vertebra-client/src/hmr/index.ts
  - src/ts/vertebra-client/src/vite/index.ts
tests:
  - src/ts/vertebra-client/tests/realtime.test.ts
  - src/ts/vertebra-client/tests/vite.test.ts
estimated_loc: 70
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-ts-hmr
    resource: src/ts/vertebra-client/src/hmr/index.ts
    title: "HotReloadClient and initHotReload"
  - id: src-ts-vite
    resource: src/ts/vertebra-client/src/vite/index.ts
    title: "Vertebra Vite plugin adapter"
tags:
  - deslop
  - typescript
  - hmr
  - vite
---

# Task t11: Guard TypeScript HMR and Vite Console Logs

## Objective & Scope Boundary

Silence all 8 unguarded `console.log` calls across `src/ts/vertebra-client/src/hmr/index.ts` (7 sites) [^src-ts-hmr] and `src/ts/vertebra-client/src/vite/index.ts` (1 site) [^src-ts-vite] by default, emitting messages only when `debug: true` is passed (`REQ-14`). Keep `console.error` (HMR failures) and `console.warn` (Vite manifest fallback) intact. Do not add a `logger` callback and do not edit `src/ts/vertebra-client/src/index.ts`. Because Chapter 05 executes in Step 3 after `ch04-build-pipeline-and-webmcp`, run `make ts-build` after edits so `dist/` and `src/py/vertebra/server/_js/bundle/` stay synced.

## Bounded Read Manifest

- `src/ts/vertebra-client/src/hmr/index.ts:94-299` — `HotReloadClient`, `initHotReload`, and 7 `console.log` calls (lines 144, 169, 192, 202, 231, 251, 261).
- `src/ts/vertebra-client/src/vite/index.ts:1-102` — `VitePluginOptions` and `pollTypes` `console.log` call (line 82).
- `src/ts/vertebra-client/tests/realtime.test.ts:337-362` — `HotReloadClient` message tests.
- `src/ts/vertebra-client/tests/vite.test.ts:129-197` — Vite plugin polling and HMR update tests.

## Contracts & Edge Cases

- In `src/ts/vertebra-client/src/hmr/index.ts`:
  - Export `export interface HotReloadOptions { debug?: boolean; }` from `hmr/index.ts` only (do not edit `src/ts/vertebra-client/src/index.ts`).
  - Update `HotReloadClient` constructor to `constructor(hmrPath = DEFAULT_HMR_PATH, options: HotReloadOptions = {})` with `private readonly debug: boolean = options.debug ?? false`.
  - Update `initHotReload(hmrPath?: string, options?: HotReloadOptions): HotReloadClient` to forward `options` to `new HotReloadClient(hmrPath, options)`.
  - Add `private log(message: string): void` that calls `console.log(message)` only when `this.debug` is `true`, and otherwise does nothing.
  - Route all 7 `console.log(...)` sites (lines 144, 169, 192, 202, 231, 251, 261) through `this.log(...)`.
- In `src/ts/vertebra-client/src/vite/index.ts`:
  - Add `debug?: boolean;` (default `false`) to `VitePluginOptions`.
  - Destructure `debug = false` from `options` at line 67 and guard line 82 `console.log("[vertebra] Types updated, triggering HMR")` behind `if (debug)`.
- Keep existing default call signatures (`new HotReloadClient()`, `new HotReloadClient("/path")`, `initHotReload("/path")`, `vitePlugin()`) 100% source-compatible.
- Run `make ts-build` after TS edits so `src/ts/vertebra-client/dist/` and `src/py/vertebra/server/_js/bundle/` stay synced.

## Test Matrix

| Case | File | Observable Assertion |
| :--- | :--- | :--- |
| HMR silent by default | `src/ts/vertebra-client/tests/realtime.test.ts` | Connecting and receiving `connected`, `full-reload`, and `types-update` with default options produces zero `console.log` calls. |
| HMR opt-in `debug: true` | `src/ts/vertebra-client/tests/realtime.test.ts` | Passing `{ debug: true }` logs HMR lifecycle messages via `console.log`. |
| Vite silent by default and opt-in `debug: true` | `src/ts/vertebra-client/tests/vite.test.ts` | Version bump in `pollTypes` does not call `console.log` by default and logs via `console.log` when `{ debug: true }` is set. |

## Verification

Rebuild the client bundle and run TypeScript lint, typecheck, and Vitest suites:

```bash
make ts-build
cd src/ts/vertebra-client && bun run lint && bun run typecheck && bun run test
```

## Acceptance Criteria

- [ ] All 7 `console.log` calls in `hmr/index.ts` and the `console.log` call in `vite/index.ts` stay silent by default.
- [ ] `debug: true` enables `console.log` output across `HotReloadClient`, `initHotReload`, and `vitePlugin` with no `logger` callback added.
- [ ] `src/ts/vertebra-client/src/index.ts` is untouched, and `make ts-build` keeps `src/py/vertebra/server/_js/bundle/` synced.
- [ ] Biome lint, `tsc` typecheck, and Vitest pass with zero warnings or errors.

[^src-ts-hmr]: `src/ts/vertebra-client/src/hmr/index.ts` — HotReloadClient and initHotReload.
[^src-ts-vite]: `src/ts/vertebra-client/src/vite/index.ts` — Vertebra Vite plugin adapter.
