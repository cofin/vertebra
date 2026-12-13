---
type: Task
id: "ch07:t15"
chapter_id: ch07-frontend-hmr-and-ts-sdk
title: "Enable full tsup minification without wheel sourcemaps and verify all 18 root exports and synced bundle"
description: "Set minify: true and sourcemap: false in tsup.config.ts, strip .map files in scripts/sync-bundle.mjs, rebuild and sync src/py/vertebra/server/_js/bundle/, and assert all 18 root barrel export groups, zero .map artifacts, zero decorator helper chunks, and lazy WebSocket chunk splitting."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: integration_acceptance
depends_on:
  - "ch07:t03"
  - "ch07:t04"
  - "ch07:t06"
  - "ch07:t08"
  - "ch07:t10"
  - "ch07:t11"
  - "ch07:t12"
  - "ch07:t13"
  - "ch07:t14"
read_set:
  - "src/ts/vertebra-client/tsup.config.ts:1-33"
  - "src/ts/vertebra-client/scripts/sync-bundle.mjs:1-29"
  - "src/ts/vertebra-client/src/index.ts:1-203"
  - "src/ts/vertebra-client/package.json:1-98"
  - "src/ts/vertebra-client/tests/client.test.ts:1-35"
files:
  - src/ts/vertebra-client/tsup.config.ts
  - src/ts/vertebra-client/scripts/sync-bundle.mjs
tests:
  - src/ts/vertebra-client/tests/client.test.ts
estimated_loc: 110
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: c53f4172
sources:
  - id: ts-tsup
    resource: "repo:src/ts/vertebra-client/tsup.config.ts"
    title: "TypeScript client build configuration"
  - id: ts-sync-bundle
    resource: "repo:src/ts/vertebra-client/scripts/sync-bundle.mjs"
    title: "Wheel bundle staging sync script"
  - id: ts-index
    resource: "repo:src/ts/vertebra-client/src/index.ts"
    title: "@vertebra/client 18 root barrel export groups"
  - id: perf-research
    resource: "repo:.agents/bundles/specs/clean-break-overhaul/research/performance-headroom_20261211.md"
    title: "Primary-Source Audit: client bundle minification lead"
tags:
  - typescript
  - bundling
  - minification
  - exports
---

# Task ch07:t15 — Enable full `tsup` minification without wheel sourcemaps and verify all 18 root exports and synced bundle

## Objective & Scope Boundary

Enable full syntax, whitespace, and identifier minification and drop wheel sourcemaps in `src/ts/vertebra-client/tsup.config.ts`[^ts-tsup] and `src/ts/vertebra-client/scripts/sync-bundle.mjs`[^ts-sync-bundle][^perf-research]. Rebuild the synced wheel bundle under `src/py/vertebra/server/_js/bundle/` and add regression checks for all 18 root barrel export groups in `src/ts/vertebra-client/src/index.ts`[^ts-index] plus the built bundle invariants.

## Bounded Read Manifest

- `src/ts/vertebra-client/tsup.config.ts:1-33` — `entry` list, `sourcemap: true`, and `minify: false`.
- `src/ts/vertebra-client/scripts/sync-bundle.mjs:1-29` — `cpSync` staging copy to `src/py/vertebra/server/_js/bundle`.
- `src/ts/vertebra-client/src/index.ts:1-203` — all 18 root export groups.
- `src/ts/vertebra-client/package.json:1-98` — all 19 `exports` entries and `scripts`.
- `src/ts/vertebra-client/tests/client.test.ts:1-35` — existing root export assertions.

## Contracts & Edge Cases

- **`src/ts/vertebra-client/tsup.config.ts`**:
  - Keep all 19 `entry` paths, `format: ["esm"]`, `dts: true`, `clean: true`, `splitting: true`, `treeshake: true`, and `external: ["react", "vue", "svelte", "@angular/core", "vite"]` unchanged.
  - Set `sourcemap: false` and `minify: true` (esbuild enables whitespace, syntax, and identifier minification).
- **`src/ts/vertebra-client/scripts/sync-bundle.mjs`**:
  - Pass `filter: (src) => !src.endsWith(".map")` to `cpSync(distDir, pythonBundleDir, { recursive: true, filter: (src) => !src.endsWith(".map") })`.
  - Verify `requiredArtifacts` includes `["index.js", "index.d.ts", "hmr/index.js", "react/index.js", "acp.js", "agent/index.js"]` in both `distDir` and `pythonBundleDir`, and recursively fail if any `.map` file is present in `pythonBundleDir`.
- **Root barrel export preservation (`src/ts/vertebra-client/src/index.ts`)**:
  - All 18 root export groups remain exported from `@vertebra/client` (`src/index.ts`):
    1. `./acp`: `ACPClient`, `ACPClientError`, `ACP_PROTOCOL_VERSION`
    2. `./agent/index`: `A2AClient`, `A2UISurfaceStore`, `AgentStreamClient`, `MCPClient`, `MCPClientError`, `WorkflowLiveSubscriber`, `projectA2UISurface`, `renderA2UISurfaceToHtml`
    3. `./apex/index`: `ApexRegion`, `ApexOfflineOutbox`
    4. `./arrow`: `ArrowStreamClient`, `ARROW_STREAM_MIME`
    5. `./client/client`: `HttpClient`
    6. `./client/errors`: `ClientError`, `NetworkError`, `TimeoutError`, `ServerError`, `ValidationError`, `throwParsedError`
    7. `./client/retry`: `computeBackoffDelay`
    8. `./client/types`: compile-time types (`ClientCallOptions`, `ClientConfig`, `RetryConfig`, `RouteResponse`)
    9. `./csrf`: `csrfFetch`, `createCsrfFetch`, `getCsrfToken`, `isTrustedOrigin`, `DEFAULT_CSRF_COOKIE_NAME`, `DEFAULT_CSRF_HEADER_NAME`
    10. `./hmr/index`: `HotReloadClient`, `initHotReload`
    11. `./live/index`: `LiveStateClient`, `HybridLogicalClock`, `OfflineDeltaQueue`, `StateOpcode`, `fnv1aFieldId`, `fnv1aStateId`
    12. `./router`: `createRoutes`, `routeUrl`, `wsUrl`, `interpolateRoutePath`
    13. `./sse`: `SseClient`
    14. `./store/index`: `SessionStore`, `store`
    15. `./telemetry`: `TraceContext`
    16. `./wasm`: `WASMClient`, `WASM_MAGIC_BYTES`
    17. `./webmcp`: `registerWebMCPTools`, `WebMCPConfirmationDeclinedError`
    18. `./websocket`: `WebSocketClient`

## Test Matrix

Add assertions in `src/ts/vertebra-client/tests/client.test.ts`:

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| All 18 root barrel export groups intact | Inspect `rootExports` (`import * as rootExports from "../src/index"`) and compile-time `satisfies` type check for `ClientCallOptions`/`ClientConfig`/`RetryConfig`/`RouteResponse` | Every runtime export across all 17 runtime groups is defined (`function`/`object`/`string`/`number`) and type group 8 compiles under `tsc` |
| Built wheel bundle has zero `.map` files | Recursively walk `src/py/vertebra/server/_js/bundle` when directory exists (after `bun run build`) | Zero files ending in `.map` |
| Built bundle is minified and omits TC39 decorator runtime | Recursively inspect all `.js` files in `dist/` and inspect `dist/angular/index.js` when built | Zero occurrences of TC39 decorator runtime literals (`"Symbol.metadata"`, `"Already initialized"`, `"addInitializer"`) and zero `//# sourceMappingURL=` across all `dist/**/*.js` files; `dist/angular/index.js` resolves the imported `Injectable` binding (accounting for minification aliasing such as `import{Injectable as n}from"@angular/core"`) and invokes `<injectableId>({providedIn:"root"})(` directly |
| `react/index.js` has no static `WebSocketClient` dependency | Recursively walk relative static `import` edges (`import ... from "./..."` / `import "./..."`) starting from `dist/react/index.js` | Zero statically reachable chunks contain `websocket.ts` protocol literals (`"vertebra.livestate.v1"`, `"vertebra.ticket."`), while the statically reachable `HttpClient` chunk (containing `"/__vertebra/ws"`) contains a dynamic `import(` call targeting a chunk that carries those literals |

## Verification

```bash
make ts-build
make lint-ts
make ts-test
```

## Acceptance Criteria

- `tsup.config.ts` sets `minify: true` and `sourcemap: false`, and `scripts/sync-bundle.mjs` rejects any `.map` artifact in `src/py/vertebra/server/_js/bundle/`.
- `make ts-build`, `make lint-ts`, and `make ts-test` all pass with zero errors.
- All 18 root barrel export groups in `src/index.ts` and all 19 `package.json` subpath exports are verified intact, with zero `.map` files in the built bundle.
- Built `dist/**/*.js` files contain zero TC39 decorator runtime literals (`"Symbol.metadata"`, `"Already initialized"`, `"addInitializer"`), `dist/angular/index.js` invokes `Injectable` directly, and static import-graph traversal confirms lazy `import()` WebSocket splitting.
