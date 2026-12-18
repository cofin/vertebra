---
type: Task
id: "ch11:t07"
chapter_id: ch11-typescript-client
title: "Fix HTMX cleanup/origin/encoding, Vite manifest types/recovery, and Arrow streaming (#537)"
description: "Return dispose() and scope headers by origin in initHtmx, emit TypeScript types and fix recovery invalidation in vitePlugin, and add HeadersInit normalization and streaming ReadableStream reads to ArrowStreamClient."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/ts/vertebra-client/src/htmx/index.ts:68-134"
  - "src/ts/vertebra-client/src/vite/index.ts:45-159"
  - "src/ts/vertebra-client/src/arrow.ts:9-68"
  - "src/ts/vertebra-client/tests/htmx.test.ts:12-71"
files:
  - src/ts/vertebra-client/src/htmx/index.ts
  - src/ts/vertebra-client/src/vite/index.ts
  - src/ts/vertebra-client/src/arrow.ts
tests:
  - src/ts/vertebra-client/tests/htmx.test.ts
  - src/ts/vertebra-client/tests/vite.test.ts
  - src/ts/vertebra-client/tests/arrow.test.ts
estimated_loc: 190
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: htmx-init
    resource: repo:src/ts/vertebra-client/src/htmx/index.ts::initHtmx
    title: "HTMX request and error event integration"
  - id: vite-plugin
    resource: repo:src/ts/vertebra-client/src/vite/index.ts::vitePlugin
    title: "Vite virtual manifest plugin"
  - id: arrow-client
    resource: repo:src/ts/vertebra-client/src/arrow.ts::ArrowStreamClient
    title: "Arrow IPC stream client"
tags:
  - typescript
  - htmx
  - vite
  - arrow
completed_at: 2026-12-16T02:14:46Z
blocked_reason: null
---

# Task ch11:t07 — Fix HTMX cleanup/origin/encoding, Vite manifest types/recovery, and Arrow streaming (#537)

## Objective & Scope Boundary

Fix the HTMX, Vite, and Arrow client gaps in GitHub issue `#537` across `htmx/index.ts`, `vite/index.ts`, and `arrow.ts`. React (`ch11:t08`) and Vue/Svelte/Angular (`ch11:t09`) are handled in separate tasks.

## Bounded Read Manifest

- `src/ts/vertebra-client/src/htmx/index.ts:68-134` (`applyHtmxCsrfHeader`, `initHtmx`)
- `src/ts/vertebra-client/src/vite/index.ts:45-159` (`buildManifestModule`, `vitePlugin`, `pollTypes`, `load`)
- `src/ts/vertebra-client/src/arrow.ts:9-68` (`ArrowStreamOptions`, `ArrowStreamClient`)
- `src/ts/vertebra-client/tests/htmx.test.ts:12-71` (existing `htmx:configRequest` test payloads omitting `detail.path`)

## Contracts & Edge Cases

- **HTMX (`htmx/index.ts`)**: Update `initHtmx` to return `() => void` (`dispose`) that detaches both `htmx:configRequest` and `htmx:responseError` listeners from `document`. Restrict injecting `config.headers` to requests whose `detail.path` passes `isTrustedOrigin(detail.path, trustedOrigins)`, failing closed when `detail.path` is missing or non-string. Update the three existing `htmx:configRequest` test dispatches in `src/ts/vertebra-client/tests/htmx.test.ts:24-26`, `33-35`, and `65-67` to supply a same-origin `path` (for example `"/items"` or `"http://api.test/items"`). Only default `headers["Content-Type"] = "application/json"` on body-bearing verbs (`POST`, `PUT`, `PATCH`, excluding `GET`, `HEAD`, `OPTIONS`, `DELETE`, `TRACE`) when no `content-type` header is already set and `!hasFormEncoding(...)`. Forward errors to an optional `onError?: (detail: Record<string, unknown>) => void` hook on `HtmxConfig` when provided.
- **Vite (`vite/index.ts`)**: Emit TypeScript type exports/helper types (e.g. `export type VertebraRouteName = keyof typeof routes;` and `export type VertebraWebSocketRouteName = keyof typeof websocketRoutes;` plus `generateManifestTypes(manifest)` returning `.d.ts` declarations for `virtualModuleName`) alongside `routes` and `websocketRoutes`. Fix `pollTypes` so recovery from an initial unreachable server (`lastVersion === ""` when a non-empty `version` arrives, or a `hadLoadError` flag) invalidates `resolvedVirtualModuleId` and emits `"vertebra:types-update"` instead of silently caching `lastVersion`. Add configurable `pollIntervalMs` and `failOnError` (default `false` in dev, optionally failing in `build` when `failOnError: true`).
- **Arrow (`arrow.ts`)**: Normalize `options.headers` and `init?.headers` with `new Headers(...)` so `Headers` instances, `[string, string][]` tuples, and plain records all preserve entries. Add `fetchStream(init?: RequestInit): AsyncIterable<Uint8Array>` (or `streamChunks(init?: RequestInit): AsyncGenerator<Uint8Array>`) that validates `response.ok` and `content-type` (when present), checks the first chunk/header bytes with `hasIpcHeader`, and yields chunks incrementally from `response.body.getReader()` without buffering the whole payload in `arrayBuffer()`.

## Test Matrix

- Update the three existing `htmx:configRequest` payloads in `src/ts/vertebra-client/tests/htmx.test.ts:24-26,33-35,65-67` to include a same-origin `path`, and extend `tests/htmx.test.ts` with tests verifying `dispose()` removes listeners, `config.headers` is omitted when `detail.path` is missing, non-string, or cross-origin, and custom `Content-Type` / `DELETE` / `HEAD` requests are not overwritten with `"application/json"`.
- Extend `src/ts/vertebra-client/tests/vite.test.ts` with tests verifying `generateManifestTypes` / emitted module types, invalidation when recovering after an initial server-down `load()`, and `failOnError` rejection.
- Extend `src/ts/vertebra-client/tests/arrow.test.ts` with tests verifying `Headers` and tuple `HeadersInit` preservation, incremental `streamChunks()` yields without calling `arrayBuffer()`, and invalid header/status rejection.

## Verification

```bash
cd src/ts/vertebra-client && bun run lint && bun run typecheck && NODE_OPTIONS="--localstorage-file=${TMPDIR:-/tmp}/vertebra-vitest-localstorage" bunx vitest run tests/htmx.test.ts tests/vite.test.ts tests/arrow.test.ts
```

## Acceptance Criteria

- HTMX, Vite, and Arrow criteria from issue `#537` pass in `htmx.test.ts`, `vite.test.ts`, and `arrow.test.ts`.
- `bun run lint` and `bun run typecheck` pass with zero errors.

## Notes & Discoveries

- `src/ts/vertebra-client/tests/client.test.ts:1182-1199` (`initHtmx > injects configured headers and JSON Content-Type for non-GET htmx:configRequest events`) dispatches `htmx:configRequest` without `detail.path` and fails (`postHeaders["X-Vertebra-Token"]` is `undefined`) once `initHtmx` fails closed on missing `detail.path`. Left untouched because `tests/client.test.ts` is outside `ch11:t07`'s declared `tests:`; update its two dispatches to supply a same-origin `path` during chapter verification.
- Workspace-wide `bun run lint` and `bun run typecheck` currently report pre-existing/concurrent issues in `src/ts/vertebra-client/src/acp/client.ts` and `src/ts/vertebra-client/tests/acp.test.ts` (owned by `ch11:t05`); all 6 `ch11:t07` files pass `bunx biome check`, `tsc`, and `vitest` cleanly.
- `vitePlugin` keeps `buildManifestModule` emitting pure JS (`routes` and `websocketRoutes`) for runtime evaluation compatibility while exposing `generateManifestTypes(manifest, virtualModuleName)` for `.d.ts` module declarations (`VertebraRouteName`, `VertebraWebSocketRouteName`).
- `ch11` non-goals defer `.agents/bundles/knowledge/domains/frontend/typescript-client-limitations.md` updates to `ch12-packaging-and-docs` (`#529`), so that file was not modified here.
