---
type: Spec
parent_flow: backlog-fixes
chapter_id: ch11-typescript-client
title: "TypeScript Client Backlog Fixes"
description: "Resolve 6 @vertebra/client backlog issues (#532-#537) across HttpClient, SSE/WebSocket, APEX/LiveState, AgentStream/A2UI/WebMCP, ACPClient, HTMX/Vite/Arrow, and React/Vue/Svelte/Angular adapters in one stacked PR."
status: draft
state: completed
planning_status: complete
depends_on_chapters: []
replan_trigger: null
current_task: null
planning_quality: standard
planning_degraded_reason: null
kind: Spec
parent_prd: null
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
last_reviewed_commit: cfd95a95f
created_at: "2026-12-15T22:48:00Z"
tags:
  - typescript
  - client
  - realtime
  - acp
  - webmcp
  - framework-adapters
sources:
  - id: ts-http-client
    resource: repo:src/ts/vertebra-client/src/client/client.ts::HttpClient
    title: "HttpClient headers, buildUrl, timeout, Retry-After, and WebSocket lifecycle"
  - id: ts-sse-ws
    resource: repo:src/ts/vertebra-client/src/sse.ts::SseClient
    title: "SseClient URL construction, listener isolation, and WebSocketClient hooks"
  - id: ts-sse-events
    resource: repo:src/ts/vertebra-client/src/internal/sse_events.ts::readSseEvents
    title: "Fetch SSE parser for event, data, id, and retry fields"
  - id: ts-apex-live
    resource: repo:src/ts/vertebra-client/src/apex/index.ts::ApexOfflineOutbox
    title: "APEX offline outbox HLC precision and LiveStateClient delta/action handling"
  - id: ts-agent-webmcp
    resource: repo:src/ts/vertebra-client/src/webmcp.ts::createHeaderTrust
    title: "AgentStreamClient, A2UI sanitizeUrl, and WebMCP header trust gating"
  - id: ts-acp-client
    resource: repo:src/ts/vertebra-client/src/acp/client.ts::ACPClient
    title: "ACPClient server RPC dispatch, connectToken guard, and transport lifecycle"
  - id: ts-htmx-vite-arrow
    resource: repo:src/ts/vertebra-client/src/vite/index.ts::vitePlugin
    title: "HTMX listener cleanup, Vite manifest plugin, and ArrowStreamClient streaming"
  - id: ts-adapters
    resource: repo:src/ts/vertebra-client/src/react/cache.ts::QueryCache
    title: "React QueryCache and Vue/Svelte/Angular adapter reactivity and cancellation"
---

# Chapter 11: TypeScript Client

<!-- truth: start -->
- Resolves all 6 TypeScript client backlog issues (`#532`–`#537`) across 9 worksheets (`ch11:t01`–`ch11:t09`) targeting one stacked PR.
- Issue `#536` splits into `t05` (RPC handlers, origin guard, binary frames, abort cancel) and `t06` (Streamable HTTP and reconnect, serialized after `t05` and `t02`). Issue `#537` splits across 3 framework groups (`t07`, `t08`, `t09`) so every task touches at most 3 `files:` and stays within ~190 LOC.
- TypeScript edits under `src/ts/vertebra-client/` rebuild `src/py/vertebra/server/_js/bundle/` via `make ts-build` and pass `make lint-ts && make ts-test` before chapter review.
- Shared documentation (`CHANGELOG.md`, `AGENTS.md`, and `.agents/bundles/knowledge/domains/frontend/typescript-client-limitations.md`) is updated exclusively in `ch12-packaging-and-docs` (`#529`).
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Scope & Verified Baseline

This chapter covers all 6 TypeScript SDK issues in `backlog-fixes` (`#532`–`#537`) under `src/ts/vertebra-client/`. Direct source inspection verified the active defects:

- `HttpClient` (`#532`) overwrites caller `content-type`/`accept` in `buildNormalizedHeaders` and `mergeNormalizedHeaders`, checks `method === "GET" || method === "HEAD"` case-sensitively in `buildUrl`, treats `timeout: 0` as `30000`, leaves numeric `Retry-After` uncapped and unclamped, omits RFC 9457 `title`/`detail` in `throwParsedError`, derives relative `baseURL` WS URLs without origin resolution, and exposes no `wsOptions` or `close()`/`dispose()`[^ts-http-client].
- `readSseEvents` (`#533`) discards `id:` and `retry:` fields; `SseClient.buildConnectionUrl` places query params after `#fragment` without deduplicating `lastEventIdParam`, omits `onError`/`onConnectionChange` and listener error isolation; `WebSocketClient` drops `Blob` frames, silently drops disconnected sends, halts silently on ticket/token regex rejection, and sets `socket.onerror = null` with no `onError`/`onClose` hooks[^ts-sse-events][^ts-sse-ws].
- `ApexOfflineOutbox.nextHlc` (`#534`) multiplies `lastWallMs * 65536` in IEEE-754 float64, losing 4 counter bits at 2026 Unix timestamps; `LiveStateClient` declares `ActionCall`/`ActionResult` opcodes without wiring them, omits field-less whole-state `ObjectReplace` handling, exposes no `deleteField()`, saturates `HybridLogicalClock` at `0xffff`, and omits transport `onConnectionChange`/`onError` callbacks[^ts-apex-live].
- `AgentStreamClient.requestJson` (`#535`) omits `resp.ok` checks and interpolates `token`/`sessionId` without `encodeURIComponent`; A2UI `sanitizeUrl` permits protocol-relative `"//"` URLs; `WebMCP` `createHeaderTrust` returns `() => true` for inline manifests without checking `trustedOrigins`[^ts-agent-webmcp].
- `ACPClient` (`#536`) rejects `fs/*` and `terminal/*` server RPCs with `-32601`, omits WSS/origin checks on `connectToken`, leaves `socket.binaryType` unset so `Blob` frames fail, omits `session/cancel` on `AbortSignal`, and supports one-shot WebSockets only (omitting Streamable HTTP matching Python `ACPMount`)[^ts-acp-client].
- `initHtmx` (`#537`) leaks `document` listeners without `dispose()`, sends `config.headers` cross-origin, and sets JSON `Content-Type` on every non-`GET` verb; `vitePlugin` emits no TypeScript definitions and misses recovery invalidation when `lastVersion === ""`; `ArrowStreamClient` buffers full responses via `arrayBuffer()` and drops non-plain `HeadersInit`; React `QueryCache` is unbounded and `useQuery`/`useMutation` plus Vue, Svelte, and Angular adapters lack `AbortSignal` cancellation and reactive `input`/`enabled` tracking[^ts-htmx-vite-arrow][^ts-adapters].

### 1.2 Chapter Dependencies

`ch11-typescript-client` is an independent root (`depends_on_chapters: []`). `ch12-packaging-and-docs` (`#529`) depends on `ch11` to update `.agents/bundles/knowledge/domains/frontend/typescript-client-limitations.md` and `CHANGELOG.md` after all TypeScript fixes land.

## 2. Requirements, Concrete Contracts & Architecture

### Requirements

- **`R11.1` (`#532`, `ch11:t01`)**: Preserve caller `content-type`/`accept`, support non-JSON `BodyInit` and `application/problem+json` RFC 9457 `title`/`detail`, normalize HTTP methods before `buildUrl`, honor `timeout: 0`, clamp/cap `Retry-After` to `[0, 30_000]`, align path placeholders with `router.ts`, derive absolute `ws:`/`wss:` URLs from relative `baseURL`, pass `wsOptions` into `WebSocketClient`, and add `HttpClient.close()`/`dispose()`[^ts-http-client].
- **`R11.2` (`#533`, `ch11:t02`)**: Parse and emit SSE `id:` and `retry:` fields in `readSseEvents`, make `SseClient.buildConnectionUrl` preserve `#fragment` and replace existing `lastEventIdParam`, isolate listener exceptions and add `onError`/`onConnectionChange` to `SseClient`, and expose `onError`/`onClose`, send failure reporting, auth rejection errors, and `Blob` binary handling on `WebSocketClient`[^ts-sse-events][^ts-sse-ws].
- **`R11.3` (`#534`, `ch11:t03`)**: Eliminate float64 HLC precision overflow in `ApexOfflineOutbox.nextHlc` using `BigInt` (while keeping `ApexOfflineMutationEntry` collision-free), wire `ActionCall`/`ActionResult`, preserve per-field `ObjectReplace` when `delta.fieldId !== undefined` while supporting whole-state `ObjectReplace` only when `delta.fieldId === undefined && isFieldRecord(delta.value)`, add `deleteField()`, roll HLC past `0xffff`, and expose `onConnectionChange`/`onError` hooks on `LiveStateClient`[^ts-apex-live].
- **`R11.4` (`#535`, `ch11:t04`)**: Enforce `resp.ok` and `encodeURIComponent` in `AgentStreamClient`, reject protocol-relative `"//"` and `"/\\"` URLs in A2UI `sanitizeUrl` via `isSingleSlashRelative`, and gate inline-manifest headers on same-origin or `trustedOrigins` in `WebMCP` `createHeaderTrust`[^ts-agent-webmcp].
- **`R11.5` (`#536`, `ch11:t05`, `ch11:t06`)**: Add pluggable `fs/*` and `terminal/*` client RPC handlers aligned with `clientCapabilities`, enforce WSS/allowed-origin checks on `connectToken`, set `socket.binaryType = "arraybuffer"` with `Blob` decoding, send `session/cancel` when `AbortSignal` aborts `prompt()`/`loadSession()`, and add Streamable HTTP transport (`POST`/`GET` SSE/`DELETE`) plus reconnect support matching `ACPMount`[^ts-acp-client].
- **`R11.6` (`#537`, `ch11:t07`, `ch11:t08`, `ch11:t09`)**: Add `dispose()`, same-origin `config.headers` scoping, and verb/content-type guards to `initHtmx`; emit TypeScript declarations and fix startup-recovery invalidation in `vitePlugin`; add `HeadersInit` normalization and streaming `ReadableStream` batch reads in `ArrowStreamClient`; bound React `QueryCache` with circular-safe keys and add `AbortSignal` plus reactive `input`/`enabled` tracking across React, Vue, Svelte, and Angular adapters[^ts-htmx-vite-arrow][^ts-adapters].

### Non-Goals

- Do not update `.agents/bundles/knowledge/domains/frontend/typescript-client-limitations.md`, `AGENTS.md`, or `CHANGELOG.md` in `ch11`; `ch12-packaging-and-docs` (`#529`) handles shared documentation.
- Do not introduce runtime npm dependencies in `src/ts/vertebra-client/package.json` (`@vertebra/client` remains zero-runtime-dependency ESM).
- Do not change Python `ACPMount` or Rust `hmr.rs` files; `ch11` stays confined to `src/ts/vertebra-client/` (and the gitignored bundle rebuilt by `make ts-build`).

### Failure Modes & Invariants

- **Biome and strict TypeScript compliance**: All new code must pass `biome check .` (`noExplicitAny`, `noExcessiveCognitiveComplexity <= 25`, `noConsole`) and `tsc --noEmit && tsc -p tsconfig.test.json` (`strict`, `noUncheckedIndexedAccess`).
- **Browser vs Node/SSR safety**: URL derivation (`HttpClient`, `WebMCP`, `initHtmx`, `ACPClient`) and `AbortSignal` handling must function when `globalThis.location` or `Blob` is absent in Node/SSR environments.
- **Zero shared-file ready tasks**: `ch11:t03` depends on `["ch11:t02"]` (for `WebSocketClientOptions.onError` wiring) and `ch11:t06` depends on `["ch11:t05", "ch11:t02"]` so `acp/client.ts`, `acp/types.ts`, `tests/acp.test.ts`, `websocket.ts`, and `sse_events.ts` each have a single active writer at any step.

### Alternatives Considered

| Decision | Selected Shape | Alternatives Rejected | Trade-Off (Depth, Locality, Adapter Count) |
| --- | --- | --- | --- |
| `HttpClient` route placeholders (`#532`) | Reuse `router.ts` placeholder syntax (`{key:type}`, `{*wildcard}`, `:param`) and traversal rules inside `HttpClient.buildUrl` | (B) Keep separate `{key}` string replacement in `client.ts`; (C) Duplicate full `router.ts` module | **Depth:** high (single placeholder behavior across REST and route builders); **Locality:** `1` module (`client.ts`); **Adapters:** `0` wrapper classes. |
| `ACPClient` HTTP + WS transport (`#536`) | Add an internal transport abstraction (`ws` and `http` modes) inside `ACPClient` sharing one JSON-RPC dispatcher, `fs/*`/`terminal/*` router, and `session/update` queue | (B) Create a separate `ACPHttpClient` class duplicating all 12 session methods; (C) WebSocket-only client | **Depth:** high (`1` public `ACPClient` API for both transports); **Locality:** isolated to `acp/`; **Adapters:** `0` duplicate client classes. |
| Splitting `#537` across tasks | Group into 3 separate-file tasks: `t07` (HTMX/Vite/Arrow), `t08` (React), and `t09` (Vue/Svelte/Angular) | (B) Single 8-file task exceeding file and LOC budgets; (C) 7 single-file micro-tasks | **Depth:** high (each framework group stays cohesive); **Locality:** `<= 3` files and `<= 190` LOC per task; **Adapters:** `0` cross-framework coupling. |

## 3. Documentation & OKF Knowledge Plan

Checklist status: `[0/1 deferred to ch12]`

| Target | Planned Update | Owning Chapter |
| --- | --- | --- |
| `.agents/bundles/knowledge/domains/frontend/typescript-client-limitations.md` | Remove resolved `#532`–`#537` defects and retain external browser/API constraints | `ch12-packaging-and-docs` |

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Issue | Task ID | Primary Files | Primary Verification |
| --- | --- | --- | --- | --- |
| `R11.1` `HttpClient` headers, method case, timeout, `Retry-After`, RFC 9457, `close()` | `#532` | `ch11:t01` | `client/{client,errors,types}.ts` | `cd src/ts/vertebra-client && bunx vitest run tests/client.test.ts` |
| `R11.2` SSE `id`/`retry`, fragment-safe `SseClient`, `WebSocketClient` hooks/`Blob` | `#533` | `ch11:t02` | `internal/sse_events.ts`, `sse.ts`, `websocket.ts` | `cd src/ts/vertebra-client && bunx vitest run tests/realtime.test.ts` |
| `R11.3` `ApexOfflineOutbox` `BigInt` HLC & `LiveStateClient` actions/delete | `#534` | `ch11:t03` | `apex/index.ts`, `live/index.ts` | `cd src/ts/vertebra-client && bunx vitest run tests/apex.test.ts tests/live.test.ts` |
| `R11.4` `AgentStreamClient` `resp.ok`/encoding, A2UI `//` guard, `WebMCP` trust | `#535` | `ch11:t04` | `agent/stream.ts`, `agent/a2ui/render.ts`, `webmcp.ts` | `cd src/ts/vertebra-client && bunx vitest run tests/agent/stream.test.ts tests/agent/a2ui.test.ts tests/webmcp.jsdom.test.ts` |
| `R11.5` `ACPClient` `fs/*`/`terminal/*` RPCs, origin guard, `Blob`, abort cancel | `#536` | `ch11:t05` | `acp/{types,parsers,client}.ts` | `cd src/ts/vertebra-client && bunx vitest run tests/acp.test.ts` |
| `R11.5` `ACPClient` Streamable HTTP transport & reconnect | `#536` | `ch11:t06` | `acp/{types,client}.ts`, `acp.ts`, `index.ts` | `cd src/ts/vertebra-client && bunx vitest run tests/acp.test.ts` |
| `R11.6` HTMX `dispose`/origin, Vite `.d.ts`/recovery, Arrow streaming | `#537` | `ch11:t07` | `htmx/index.ts`, `vite/index.ts`, `arrow.ts` | `cd src/ts/vertebra-client && bunx vitest run tests/htmx.test.ts tests/vite.test.ts tests/arrow.test.ts` |
| `R11.6` React `QueryCache` bounds & `useQuery`/`useMutation` `AbortSignal` | `#537` | `ch11:t08` | `react/{cache.ts,index.tsx}` | `cd src/ts/vertebra-client && bunx vitest run tests/react.test.ts` |
| `R11.6` Vue, Svelte, and Angular reactivity, falsy payloads, `AbortSignal`, DI | `#537` | `ch11:t09` | `vue/index.ts`, `svelte/index.ts`, `angular/index.ts` | `cd src/ts/vertebra-client && bunx vitest run tests/vue.test.ts tests/svelte.test.ts tests/angular.test.ts` |

## 5. Implementation Plan

### Tasks

- [x] [15243f6] `ch11:t01` — Fix `HttpClient` headers, method normalization, `timeout: 0`, `Retry-After` cap, RFC 9457 errors, WS derivation, and `close()` (`#532`)
- [x] [15243f6] `ch11:t02` — Retain SSE `id`/`retry`, fix fragment-safe `SseClient` URLs/callbacks, and add `WebSocketClient` error/close hooks and `Blob` handling (`#533`)
- [x] [15243f6] `ch11:t03` — Fix `ApexOfflineOutbox` `BigInt` HLC overflow and complete `LiveStateClient` `ActionCall`/`ActionResult`, `ObjectReplace`, and `deleteField()` (`#534`, depends on `ch11:t02`)
- [x] [15243f6] `ch11:t04` — Fix `AgentStreamClient` `resp.ok`/encoding, A2UI protocol-relative URL sanitization, and `WebMCP` inline manifest header trust (`#535`)
- [x] [15243f6] `ch11:t05` — Add `ACPClient` `fs/*`/`terminal/*` RPC handlers, `connectToken` origin/WSS guard, binary `Blob` frames, and `session/cancel` on abort (`#536`)
- [x] [cfd95a9] `ch11:t06` — Add `ACPClient` Streamable HTTP transport (`POST`/`GET` SSE/`DELETE`) and reconnect support (`#536`, depends on `ch11:t05`, `ch11:t02`)
- [x] [15243f6] `ch11:t07` — Fix HTMX `dispose()`/origin/encoding, Vite `.d.ts`/recovery, and Arrow streaming `ReadableStream` (`#537`)
- [x] [15243f6] `ch11:t08` — Bound React `QueryCache` and add `AbortSignal`, circular-safe keys, and provider cleanup (`#537`)
- [x] [cfd95a9] `ch11:t09` — Fix Vue, Svelte, and Angular adapter reactivity, falsy payloads, `AbortSignal`, and DI/cleanup (`#537`)

### Chapter Verification

Run `make lint-ts && make ts-test && make ts-build` after all 9 tasks complete to verify Biome, `tsc`, all 23 Vitest suites, and the synced `src/py/vertebra/server/_js/bundle/` artifacts.

## 6. Current State & Remaining Plan Snapshot

Chapter `ch11-typescript-client` is planned (`planning_status: complete`, `plan_revision: 1`, `plan_commit: "468b320"`) with 9 tasks (`ch11:t01`–`ch11:t09`) covering all 6 issues (`#532`–`#537`). All tasks except `ch11:t03` (depends on `ch11:t02`) and `ch11:t06` (depends on `ch11:t05`, `ch11:t02`) have empty `depends_on` and touch separate source and test files so parallel workers can execute them concurrently before `ch11:t03` wires `LiveStateTransportOptions.onError` and `ch11:t06` completes Streamable HTTP transport on `ACPClient`.
