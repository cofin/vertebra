---
type: Task
id: "ch08:t07"
chapter_id: ch08-agent-mcp-wasm-typescript
title: "TypeScript WebMCP bundle cut, WASM/Arrow/SSE/QueryCache/ACP/Vite/APEX fixes"
description: "Replace WebMCP barrel import (-75 KB) with additive ./agent/* subpaths, harden wasm.ts and ArrowStreamClient, optimize client/SSE/QueryCache/TraceContext, drain HTTP bodies, fix reverse_rpc queue poison and APEX tag regex, and extract internal/route_path.ts."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on:
  - "ch07:t07"
read_set:
  - src/ts/vertebra-client/package.json
  - src/ts/vertebra-client/tsup.config.ts
  - src/ts/vertebra-client/scripts/sync-bundle.mjs
  - src/ts/vertebra-client/src/webmcp.ts
  - src/ts/vertebra-client/src/wasm.ts
  - src/ts/vertebra-client/src/arrow.ts
  - src/ts/vertebra-client/src/client/client.ts
  - src/ts/vertebra-client/src/router.ts
  - src/ts/vertebra-client/src/internal/sse_events.ts
  - src/ts/vertebra-client/src/internal/query_cache.ts
  - src/ts/vertebra-client/src/internal/abort.ts
  - src/ts/vertebra-client/src/telemetry.ts
  - src/ts/vertebra-client/src/agent/mcp_protocol.ts
  - src/ts/vertebra-client/src/agent/mcp.ts
  - src/ts/vertebra-client/src/agent/a2a.ts
  - src/ts/vertebra-client/src/acp/http_transport.ts
  - src/ts/vertebra-client/src/acp/reverse_rpc.ts
  - src/ts/vertebra-client/src/acp/ws_transport.ts
  - src/ts/vertebra-client/src/vite/index.ts
  - src/ts/vertebra-client/src/apex/index.ts
  - src/ts/vertebra-client/src/sse.ts
  - src/ts/vertebra-client/src/websocket.ts
  - src/py/vertebra/framework/frontend/assets.py
  - src/py/vertebra/server/_js/bundle/
files:
  - src/ts/vertebra-client/package.json
  - src/ts/vertebra-client/tsup.config.ts
  - src/ts/vertebra-client/src/webmcp.ts
  - src/ts/vertebra-client/src/wasm.ts
  - src/ts/vertebra-client/src/arrow.ts
  - src/ts/vertebra-client/src/client/client.ts
  - src/ts/vertebra-client/src/router.ts
  - src/ts/vertebra-client/src/internal/route_path.ts
  - src/ts/vertebra-client/src/internal/sse_events.ts
  - src/ts/vertebra-client/src/internal/query_cache.ts
  - src/ts/vertebra-client/src/telemetry.ts
  - src/ts/vertebra-client/src/agent/mcp_protocol.ts
  - src/ts/vertebra-client/src/agent/mcp.ts
  - src/ts/vertebra-client/src/agent/a2a.ts
  - src/ts/vertebra-client/src/acp/http_transport.ts
  - src/ts/vertebra-client/src/acp/reverse_rpc.ts
  - src/ts/vertebra-client/src/acp/ws_transport.ts
  - src/ts/vertebra-client/src/vite/index.ts
  - src/ts/vertebra-client/src/apex/index.ts
  - src/ts/vertebra-client/src/sse.ts
  - src/ts/vertebra-client/src/websocket.ts
  - src/py/vertebra/framework/frontend/assets.py
  - src/py/vertebra/server/_js/bundle/
tests:
  - src/ts/vertebra-client/tests/webmcp.jsdom.test.ts
  - src/ts/vertebra-client/tests/wasm.test.ts
  - src/ts/vertebra-client/tests/arrow.test.ts
  - src/ts/vertebra-client/tests/client.test.ts
  - src/ts/vertebra-client/tests/router.test.ts
  - src/ts/vertebra-client/tests/sse_events.test.ts
  - src/ts/vertebra-client/tests/query_cache.test.ts
  - src/ts/vertebra-client/tests/telemetry.test.ts
  - src/ts/vertebra-client/tests/agent/mcp.test.ts
  - src/ts/vertebra-client/tests/agent/a2a.test.ts
  - src/ts/vertebra-client/tests/acp.test.ts
  - src/ts/vertebra-client/tests/vite.test.ts
  - src/ts/vertebra-client/tests/apex.test.ts
  - src/ts/vertebra-client/tests/sse.test.ts
  - src/ts/vertebra-client/tests/websocket.test.ts
  - src/py/tests/unit/build/test_import_map.py
estimated_loc: 540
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
  - id: ts-webmcp
    resource: repo:src/ts/vertebra-client/src/webmcp.ts
    title: "WebMCP barrel import"
  - id: ts-wasm
    resource: repo:src/ts/vertebra-client/src/wasm.ts
    title: "WASMClient borrowed/owned-v1 cleanup and MIME check"
  - id: ts-client
    resource: repo:src/ts/vertebra-client/src/client/client.ts
    title: "HttpClient X-Request-ID parsing, Headers wrap, and route helpers"
  - id: ts-sse-events
    resource: repo:src/ts/vertebra-client/src/internal/sse_events.ts
    title: "SSE chunk matchAll regex parser"
  - id: ts-query-cache
    resource: repo:src/ts/vertebra-client/src/internal/query_cache.ts
    title: "QueryCache WeakSet primitive allocation and O(N) eviction"
  - id: ts-arrow
    resource: repo:src/ts/vertebra-client/src/arrow.ts
    title: "ArrowStreamClient transport hooks and body drain"
  - id: ts-acp-http
    resource: repo:src/ts/vertebra-client/src/acp/http_transport.ts
    title: "ACP HTTP transport response body draining"
  - id: ts-acp-rpc
    resource: repo:src/ts/vertebra-client/src/acp/reverse_rpc.ts
    title: "ACP reverse RPC frameDecodeQueue poison"
  - id: ts-vite
    resource: repo:src/ts/vertebra-client/src/vite/index.ts
    title: "Vite plugin poll timeout and body drain"
  - id: ts-apex
    resource: repo:src/ts/vertebra-client/src/apex/index.ts
    title: "APEX island regex breaking on quoted >"
  - id: py-assets-subpaths
    resource: repo:src/py/vertebra/framework/frontend/assets.py::_FALLBACK_CLIENT_SUBPATHS
    title: "Python import-map fallback client subpaths synchronized with package.json exports"
tags:
  - typescript
  - webmcp
  - wasm
  - sse
  - performance
---

# ch08:t07: TypeScript WebMCP bundle cut, WASM/Arrow/SSE/QueryCache/ACP/Vite/APEX fixes

## Objective & Scope Boundary

Implement R8.7 across `@vertebra/client` core, agent, WASM, Arrow, ACP, Vite, APEX, SSE, and WebSocket modules, plus Python import-map subpath synchronization (`src/py/vertebra/framework/frontend/assets.py::_FALLBACK_CLIENT_SUBPATHS`) and synced bundle artifacts (`src/py/vertebra/server/_js/bundle/` rewritten by `bun run build` -> `sync-bundle.mjs`)[^ch08-spec][^py-assets-subpaths]. Depends on `"ch07:t07"` to serialize `assets.py` edits after `AssetManifest.resolve_entry()` caching; modify only `_FALLBACK_CLIENT_SUBPATHS` in `assets.py`. Keep framework adapters (`react/`, `vue/`, `svelte/`, `angular/`) untouched here; `ch08:t08` owns adapter fixes and shared controllers.

## Bounded Read Manifest

- `src/ts/vertebra-client/package.json`, `tsup.config.ts`, `scripts/sync-bundle.mjs`, `src/webmcp.ts`, `src/py/vertebra/framework/frontend/assets.py::_FALLBACK_CLIENT_SUBPATHS` — `./agent/*` subpath exports, direct `./agent/mcp` import, Python fallback subpath table, and bundle sync target `src/py/vertebra/server/_js/bundle/`[^ts-webmcp][^py-assets-subpaths].
- `src/ts/vertebra-client/src/wasm.ts`, `src/arrow.ts` — WASM ABI memory safety and `ArrowStreamClient` transport options[^ts-wasm][^ts-arrow].
- `src/ts/vertebra-client/src/client/client.ts`, `src/router.ts`, `src/internal/{sse_events,query_cache,abort}.ts`, `src/telemetry.ts`, `src/agent/{mcp_protocol,mcp,a2a}.ts` — hot-path allocations and shared route/abort helpers[^ts-client][^ts-sse-events][^ts-query-cache].
- `src/ts/vertebra-client/src/acp/{http_transport,reverse_rpc,ws_transport}.ts`, `src/vite/index.ts`, `src/apex/index.ts`, `src/sse.ts`, `src/websocket.ts` — socket drains, queue recovery, and HTML scanning[^ts-acp-http][^ts-acp-rpc][^ts-vite][^ts-apex].

## Contracts & Edge Cases

- **WebMCP bundle cut & additive `./agent/*` subpaths**: Update the top-level `MCPClient` import in `src/ts/vertebra-client/src/webmcp.ts` from `./agent/index` to `./agent/mcp` (-75 KB from `dist/webmcp.js`)[^ts-webmcp]. Add additive exports `./agent/mcp`, `./agent/a2a`, `./agent/a2ui`, `./agent/stream`, and `./agent/workflow` to `package.json` and `tsup.config.ts` while preserving `./agent`. Update `src/py/vertebra/framework/frontend/assets.py::_FALLBACK_CLIENT_SUBPATHS` with the exact five new `./agent/*` entries so `test_import_map.py` stays synchronized, and run `bun run build` (`sync-bundle.mjs`) to refresh `src/py/vertebra/server/_js/bundle/`[^py-assets-subpaths].
- **WASM client hardening (`wasm.ts`)**:
  - Free `"borrowed"` ABI input allocations when `free` is exported; nest `try/finally` in `"owned-v1"` so `freeFn(inPtr, inLen)` executes even when `freeFn(outPtr, outLen)` throws[^ts-wasm].
  - Normalize `Content-Type` via `split(";")[0].trim().toLowerCase() === "application/wasm"` for `instantiateStreaming`[^ts-wasm].
  - Validate imported memory limits before `WebAssembly.instantiate` where inspectable (`WebAssembly.Module.imports` / imported `WebAssembly.Memory`) while keeping post-instantiate checks for module-defined memories[^ts-wasm].
- **HTTP client, SSE, TraceContext, QueryCache & internal dedup**:
  - Guard `Number(rawRequestId)` with `Number.isSafeInteger(parsed)` and avoid wrapping an existing `Headers` instance in `src/ts/vertebra-client/src/client/client.ts::HttpClient.executeAttempt`[^ts-client].
  - Extract duplicated route-segment validators from `client/client.ts` and `router.ts` into `internal/route_path.ts` (-62 LOC)[^ts-client].
  - Replace `matchAll(LINE_END)` and `lineParts` joins in `internal/sse_events.ts` with `indexOf` plus a carry string[^ts-sse-events].
  - Hoist a module-level singleton `TextEncoder` in `agent/mcp_protocol.ts`; add `TraceContext.formatChild(ctx)` in `telemetry.ts` and use it in `agent/mcp.ts` and `agent/a2a.ts` without allocating throwaway `{}` objects.
  - Allocate `seen = new WeakSet<object>()` lazily only on objects in `internal/query_cache.ts`, replace O(N) `evictOne`/`trimMetadataMap` scans with O(1) insertion-order `Map` iteration, and reuse `internal/abort.ts` in `query_cache.ts` and `acp/ws_transport.ts`[^ts-query-cache].
- **Response draining, Arrow hooks, ACP queue recovery, Vite, APEX, SSE & WS**:
  - Cancel/drain unused and error `response.body` streams in `acp/http_transport.ts`, `arrow.ts`, and `vite/index.ts`; add a combined poll timeout (`AbortSignal.timeout`) in `vite/index.ts` `pollTypes` so stalled polls never wedge `session.inFlight`[^ts-acp-http][^ts-arrow][^ts-vite].
  - Add optional `fetchImpl`, `timeoutMs`, `retry`, `tokenProvider`, and `csrf` hooks to `ArrowStreamClient` preserving existing constructor defaults[^ts-arrow].
  - Recover `frameDecodeQueue` and `notificationChain` rejections in `acp/reverse_rpc.ts` (`chained.catch(() => undefined)`) so one failed frame never poisons subsequent messages[^ts-acp-rpc].
  - Replace `tagRegex = /<vertebra-island\b([^>]*)>/gi` in `apex/index.ts` with a quote-aware scanner handling `>` inside single- or double-quoted attributes[^ts-apex].
  - Clear `initialLastEventId` on empty `id:` in `sse.ts`, and surface invalid ticket subprotocol errors via `onError` in `websocket.ts`.

## Test Matrix

| Case | File | Assertion |
|---|---|---|
| WebMCP tree-shaken bundle, `./agent/*` exports & Python import-map sync | `webmcp.jsdom.test.ts`, `test_import_map.py`, `bun run build` | `dist/webmcp.js` shrinks by ~75 KB; `./agent/mcp` and `./agent` both resolve cleanly; `_FALLBACK_CLIENT_SUBPATHS` matches `package.json` `exports` and `src/py/vertebra/server/_js/bundle/` syncs cleanly. |
| WASM `"borrowed"`/`"owned-v1"` cleanup & MIME | `wasm.test.ts` | `"borrowed"` frees `inPtr`; `"owned-v1"` frees `inPtr` when `free(outPtr, outLen)` throws; `application/wasm; charset=utf-8` streams. |
| Safe 64-bit request ID, SSE `indexOf`, `QueryCache` O(1) | `client.test.ts`, `router.test.ts`, `sse_events.test.ts`, `query_cache.test.ts`, `telemetry.test.ts`, `agent/mcp.test.ts`, `agent/a2a.test.ts` | Unsafe integers remain strings; chunked CRLF/LF SSE parses identically; LRU eviction runs in O(1); `TraceContext.formatChild` emits valid W3C `traceparent`. |
| Arrow hooks, drained bodies, queue recovery & APEX `>` | `arrow.test.ts`, `acp.test.ts`, `vite.test.ts`, `apex.test.ts`, `sse.test.ts`, `websocket.test.ts` | Error responses call `body.cancel()`; `ArrowStreamClient` applies timeout/retry/token/CSRF; failed Blob decode does not stall later ACP frames; `<vertebra-island data-props='{"a": "x>y"}'>` parses intact; empty `id:` clears initial ID; rejected ticket triggers `onError`. |

## Verification

```bash
cd src/ts/vertebra-client && bun run lint && bun run typecheck && bun run test && bun run build
uv run --no-sync ruff check src/py/vertebra/framework/frontend/assets.py
uv run --no-sync mypy src/py/vertebra/framework/frontend/assets.py
uv run --no-sync pytest src/py/tests/unit/build/test_import_map.py -q --tb=short
```

## Acceptance Criteria

- `dist/webmcp.js` drops by ~75 KB, additive `./agent/*` subpaths build with `.d.ts` declarations, `_FALLBACK_CLIENT_SUBPATHS` stays synchronized in `assets.py`, and `src/py/vertebra/server/_js/bundle/` syncs cleanly.
- Every WASM, Arrow, HTTP client, SSE, QueryCache, ACP, Vite, APEX, WebSocket, and Python import-map regression test passes.
- `bun run lint`, `bun run typecheck`, `bun run test`, `bun run build`, and `test_import_map.py` exit 0 with zero breaking export changes.

[^ch08-spec]: `../spec.md`
[^ts-webmcp]: `src/ts/vertebra-client/src/webmcp.ts`
[^ts-wasm]: `src/ts/vertebra-client/src/wasm.ts`
[^ts-client]: `src/ts/vertebra-client/src/client/client.ts`
[^ts-sse-events]: `src/ts/vertebra-client/src/internal/sse_events.ts`
[^ts-query-cache]: `src/ts/vertebra-client/src/internal/query_cache.ts`
[^ts-arrow]: `src/ts/vertebra-client/src/arrow.ts`
[^ts-acp-http]: `src/ts/vertebra-client/src/acp/http_transport.ts`
[^ts-acp-rpc]: `src/ts/vertebra-client/src/acp/reverse_rpc.ts`
[^ts-vite]: `src/ts/vertebra-client/src/vite/index.ts`
[^ts-apex]: `src/ts/vertebra-client/src/apex/index.ts`
[^py-assets-subpaths]: `src/py/vertebra/framework/frontend/assets.py::_FALLBACK_CLIENT_SUBPATHS`
