---
type: Task
id: "ch08:t09"
chapter_id: ch08-agent-mcp-wasm-typescript
title: "Sync 30 architecture, domain, pattern, and gotcha OKF knowledge chapters in present tense"
description: "Rewrite all 30 non-benchmark architecture, data, extensions, framework, server, storage, gotcha, pattern, agent, and frontend OKF knowledge chapters in present tense reflecting implemented performance optimizations, resolved limitations, and new contracts across ch01-ch08."
status: stable
state: pending
priority: P2
verification_strategy: docs_sync
worksheet_format: compact
depends_on:
  - "ch06:t02"
  - "ch06:t03"
  - "ch06:t04"
  - "ch06:t06"
  - "ch06:t07"
  - "ch06:t08"
  - "ch06:t09"
  - "ch06:t10"
  - "ch07:t01"
  - "ch07:t02"
  - "ch07:t03"
  - "ch07:t04"
  - "ch07:t05"
  - "ch07:t06"
  - "ch07:t07"
  - "ch07:t08"
  - "ch07:t09"
  - "ch07:t10"
  - "ch07:t11"
  - "ch07:t12"
  - "ch08:t01"
  - "ch08:t02"
  - "ch08:t03"
  - "ch08:t04"
  - "ch08:t05"
  - "ch08:t06"
  - "ch08:t07"
  - "ch08:t08"
read_set:
  - .agents/bundles/knowledge/architecture/frontend/bundler-hmr-and-ssr.md
  - .agents/bundles/knowledge/architecture/http/ingress-and-routing.md
  - .agents/bundles/knowledge/architecture/http/outbound-http-client.md
  - .agents/bundles/knowledge/architecture/http/protocol-and-offload-modules.md
  - .agents/bundles/knowledge/architecture/ipc/tiered-rings-and-batch-bridge.md
  - .agents/bundles/knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md
  - .agents/bundles/knowledge/domains/agent/embeddings-and-vectors.md
  - .agents/bundles/knowledge/domains/agent/mcp-limitations.md
  - .agents/bundles/knowledge/domains/data/broker-and-shm-leases.md
  - .agents/bundles/knowledge/domains/data/rust-driver-crate-limitations.md
  - .agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md
  - .agents/bundles/knowledge/domains/extensions/sqlspec-limitations.md
  - .agents/bundles/knowledge/domains/framework/cli.md
  - .agents/bundles/knowledge/domains/framework/distributed-queues-and-email.md
  - .agents/bundles/knowledge/domains/framework/plugin-limitations.md
  - .agents/bundles/knowledge/domains/framework/routing-and-app.md
  - .agents/bundles/knowledge/domains/framework/subdomains.md
  - .agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md
  - .agents/bundles/knowledge/domains/frontend/client-and-packaging-limitations.md
  - .agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md
  - .agents/bundles/knowledge/domains/frontend/typescript-client-limitations.md
  - .agents/bundles/knowledge/domains/frontend/wasm.md
  - .agents/bundles/knowledge/domains/server/server-runtime-limitations.md
  - .agents/bundles/knowledge/domains/server/worker-and-protocols.md
  - .agents/bundles/knowledge/domains/storage/object-storage.md
  - .agents/bundles/knowledge/domains/storage/object-storage-limitations.md
  - .agents/bundles/knowledge/gotchas/pyo3-and-python-runtime.md
  - .agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md
  - .agents/bundles/knowledge/patterns/python/serialization-and-utils.md
  - .agents/bundles/knowledge/patterns/typescript/client-and-adapter-subpaths.md
files:
  - .agents/bundles/knowledge/architecture/frontend/bundler-hmr-and-ssr.md
  - .agents/bundles/knowledge/architecture/http/ingress-and-routing.md
  - .agents/bundles/knowledge/architecture/http/outbound-http-client.md
  - .agents/bundles/knowledge/architecture/http/protocol-and-offload-modules.md
  - .agents/bundles/knowledge/architecture/ipc/tiered-rings-and-batch-bridge.md
  - .agents/bundles/knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md
  - .agents/bundles/knowledge/domains/agent/embeddings-and-vectors.md
  - .agents/bundles/knowledge/domains/agent/mcp-limitations.md
  - .agents/bundles/knowledge/domains/data/broker-and-shm-leases.md
  - .agents/bundles/knowledge/domains/data/rust-driver-crate-limitations.md
  - .agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md
  - .agents/bundles/knowledge/domains/extensions/sqlspec-limitations.md
  - .agents/bundles/knowledge/domains/framework/cli.md
  - .agents/bundles/knowledge/domains/framework/distributed-queues-and-email.md
  - .agents/bundles/knowledge/domains/framework/plugin-limitations.md
  - .agents/bundles/knowledge/domains/framework/routing-and-app.md
  - .agents/bundles/knowledge/domains/framework/subdomains.md
  - .agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md
  - .agents/bundles/knowledge/domains/frontend/client-and-packaging-limitations.md
  - .agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md
  - .agents/bundles/knowledge/domains/frontend/typescript-client-limitations.md
  - .agents/bundles/knowledge/domains/frontend/wasm.md
  - .agents/bundles/knowledge/domains/server/server-runtime-limitations.md
  - .agents/bundles/knowledge/domains/server/worker-and-protocols.md
  - .agents/bundles/knowledge/domains/storage/object-storage.md
  - .agents/bundles/knowledge/domains/storage/object-storage-limitations.md
  - .agents/bundles/knowledge/gotchas/pyo3-and-python-runtime.md
  - .agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md
  - .agents/bundles/knowledge/patterns/python/serialization-and-utils.md
  - .agents/bundles/knowledge/patterns/typescript/client-and-adapter-subpaths.md
tests: []
estimated_loc: 780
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
  - id: root-spec
    resource: ../../../spec.md
    title: "Root specification documentation plan"
  - id: know-wasm
    resource: repo:.agents/bundles/knowledge/domains/frontend/wasm.md
    title: "WASM OKF knowledge chapter"
  - id: know-mcp-lim
    resource: repo:.agents/bundles/knowledge/domains/agent/mcp-limitations.md
    title: "MCP limitations OKF knowledge chapter"
  - id: know-ts-lim
    resource: repo:.agents/bundles/knowledge/domains/frontend/typescript-client-limitations.md
    title: "TypeScript client limitations OKF knowledge chapter"
tags:
  - okf
  - documentation
  - knowledge
  - agent
  - wasm
  - typescript
---

# ch08:t09: Sync 30 architecture, domain, pattern, and gotcha OKF knowledge chapters in present tense

## Objective & Scope Boundary

Implement R8.9 for 30 of the 31 OKF knowledge chapters reconciled in root `spec.md` §3 (`ch08:t10` owns the 31st chapter, `testing/benchmarks-and-free-threaded.md`, after capturing final benchmark numbers)[^ch08-spec][^root-spec]. Waits on all terminal tasks of `ch06` (`t02`, `t03`, `t04`, `t06`–`t10`), all `ch07` tasks (`t01`–`t12`), and `ch08:t01`–`t08` so every statement across `ch01`–`ch08` is reconciled against landed source code on the branch, evidence-backed, and strictly present tense.

## Bounded Read Manifest

- `.agents/bundles/specs/repo-wide-performance-and-debloat/spec.md` — §3 reconciled 31-file OKF documentation plan[^root-spec].
- `.agents/bundles/knowledge/domains/frontend/wasm.md`, `domains/agent/mcp-limitations.md`, `domains/frontend/typescript-client-limitations.md` — chapter 08 surface docs[^know-wasm][^know-mcp-lim][^know-ts-lim].
- Remaining 27 architecture, domain, gotcha, and pattern OKF chapters listed in `read_set` — inspect current truth blocks, `sources:`, and symbol citations before editing.

## Contracts & Edge Cases

- **Present-tense OKF v0.3 rules**: Rewrite sections in place in present tense with zero historical transcripts, zero standalone `---` body rules, `<= 40`-line truth blocks, valid `repo:` source citations, and exact `[^id]:` footnotes.
- **Required chapter updates (30 files matching root `spec.md` §3)**:
  - `architecture/frontend/bundler-hmr-and-ssr.md` — single-pass Oxc linking with `oxc_ast_visit`, incremental line offsets, config caching, and `RwLock` SSR cache.
  - `architecture/http/ingress-and-routing.md` — single-pass proxy-header normalization, zero-copy multipart validation, and zero-re-encode JWKS ingress verification.
  - `architecture/http/outbound-http-client.md` — `memchr2` SSE/line scanning and removal of unconditional `yield_now()` in `outbound/client.rs`.
  - `architecture/http/protocol-and-offload-modules.md` — inline `FrameReceiver::from_frames` unary gRPC, pooled `shm_reader` slabs, lock-guarded `ShmBroadcastRing::read_since`, and precompiled CORS/Alt-Svc/compression offloads.
  - `architecture/ipc/tiered-rings-and-batch-bridge.md` — `active_tier_mask` post-write `SeqCst` protocol, waiter-gated SPSC/MPMC futex counters, zero-alloc `MpmcRing::try_recv_batch`, and control-ring serialization.
  - `architecture/worker/pyo3-ffi-and-batch-dispatch.md` — `AsgiScope`/`WsgiEnviron` cyclic GC hooks, thread-local `PATH_PARAM_NAMES`, `RequestBatch::has_reserved()`, zero-copy `SharedCache::get_with`, CPython `PyDateTime` column-dispatched Arrow hydration, `SmallPyArgs`, lazy WebSocket `OP_OPEN` headers, and observation-only `before_send`.
  - `domains/agent/embeddings-and-vectors.md` — zero-copy `VectorView` cache assembly via `VectorBatchView::from_flat_f32` PEP 3118 buffer ingestion, 3.14t subprocess micro-batching, and pooled `RemoteEmbedder`.
  - `domains/agent/mcp-limitations.md` — retire resolved MCP stream cap, DI rollback, `Last-Event-ID`, proxy truncation, stdio deadlock, and SSRF/path-traversal gaps[^know-mcp-lim].
  - `domains/data/broker-and-shm-leases.md` — `GenericBrokerEngine<D: BrokerDialect>`, shared `arrow_shm::write_batches_to_shm_ipc`, persistent Oracle dialer caching, L1 process-local statement cache, `EPERM` in-process fallback, opt-in OTel SQL propagation, native `fetch_structs`, and cloud dialer caching.
  - `domains/data/rust-driver-crate-limitations.md` — retire `run_sync_with_completion_queue`, `EPERM` Arrow, `WireQuery` 3-engine restriction, uncached `StructHydrationPlan`, and Oracle dialer overhead limitations.
  - `domains/extensions/sqlspec-alchemy-and-dialects.md` — zero-middleware replica detection, guarded `_stmt_cache` projections, fused 12-engine `provide_session()`, `_enable_raw_select_executor`, `AlchemyPlugin` ADR-011 teardown, cached sessionmaker, and pre-compiled `SQLAlchemyStore` ASTs.
  - `domains/extensions/sqlspec-limitations.md` — retire resolved SQLSpec replica routing, MCP rollback, Arrow SHM macOS unlink, reconcile, and `EPERM` limitations.
  - `domains/framework/cli.md` — lazy `vtb` subcommand loading, deferred `VertebraEnv.from_env()`, and context-scoped plugin isolation.
  - `domains/framework/distributed-queues-and-email.md` — single-pass SHM dequeue, throttled RESP dequeue, runner batched heartbeats, lazy SQL queue pools, and pooled `AsyncHttpClient` email transports.
  - `domains/framework/plugin-limitations.md` — retire resolved built-in security, telemetry, Inertia, queue, and static plugin limitations.
  - `domains/framework/routing-and-app.md` — shared HTTP verb decorator factories and locked/cached `ProcedureRouter` execution plans.
  - `domains/framework/subdomains.md` — precomputed `SecurityRuntimePlan`, striped KV locks, cached Apple JWKS, cached Inertia/AssetManifest resolution, and `ViteBridge` `ContextVar` early hints.
  - `domains/frontend/bundler-and-client-sdk.md` — batched `export_static_spa` Bun execution, `HmrEventRouter` lifecycle locking, and synchronized `./agent/*` client subpaths.
  - `domains/frontend/client-and-packaging-limitations.md` — update `@vertebra/client` export count (24 exports / 23 subpaths), WASM `'borrowed'` guest `free` when exported, and read-only WASI preopen defaults with opt-in `allow_preopen_write`.
  - `domains/frontend/packaging-and-pgo.md` — 48-byte trailer seek, streaming SHA-256 verification, single-pass zstd tar, and atomic writes in `OnefileBuilder`.
  - `domains/frontend/typescript-client-limitations.md` — `./agent/*` granular subpath exports, `dist/webmcp.js` tree-shaking, `ArrowStreamClient` hooks, and React/Angular/WASM fixes[^know-ts-lim].
  - `domains/frontend/wasm.md` — shared `Engine`, cached `InstancePre`/configured `component.Linker`, `owned-v1` parity, read-only WASI preopen defaults, and `max_table_elements`/`env_vars` hardening[^know-wasm].
  - `domains/server/server-runtime-limitations.md` — retire resolved `TelemetryPlugin` span leak, `ChannelBus` shutdown `QueueFull`, `MiddlewareMountRunner` idle inline loop drop, and `_enter_shared_lifespan` race limitations.
  - `domains/server/worker-and-protocols.md` — update `coercion.py` return-type cache citation from `_cached_return_kind` to `_classify_return_type` / `CopyOnWriteBoundedCache` and document observation-only `before_send` fast paths.
  - `domains/storage/object-storage.md` — linear `files.py` buffers, async local FS offloading, cached local root checks, and locked `_ObjectStoreSigner` token caches.
  - `domains/storage/object-storage-limitations.md` — retire resolved streaming buffer and async FS blocking limitations.
  - `gotchas/pyo3-and-python-runtime.md` — reconcile cyclic-GC `freelist = 128` tracking via `ensure_gc_tracked` (or freelist removal) and the 23 frozen `#[pyclass]` invariants.
  - `patterns/python/hot-path-and-async-dispatch.md` — `RequestParams` startup precomputation, `CopyOnWriteBoundedCache`, single-request `DIContext` dict cache, and 0-dep/1-arg sync argument specialization.
  - `patterns/python/serialization-and-utils.md` — direct thread-local `Encoder` binding, `dict`/`list`/`Struct` Pydantic-check bypass, and native `text`/`humanize` re-exports.
  - `patterns/typescript/client-and-adapter-subpaths.md` — update root/subpath table from 19 to 24 exports (23 subpaths) for additive `./agent/{mcp,a2a,a2ui,stream,workflow}` entries.
- **Evidence guard**: Only retire a limitation or document an optimization after verifying the corresponding implementation exists in the working tree; retain any item whose owning chapter has not yet merged.

## Test Matrix

| Case | Check | Assertion |
|---|---|---|
| Strict OKF schema & link integrity | `flow okf validate --strict --json` | Zero errors across all 30 edited knowledge chapters (`sources:`, footnotes, relative links, `repo:` paths, truth block bounds). |
| Present-tense & symbol accuracy | `git diff .agents/bundles/knowledge/` | Every cited symbol exists in the repo; zero changelog prose or standalone `---` body rules. |

## Verification

```bash
flow okf validate --strict --json
```

## Acceptance Criteria

- All 30 OKF knowledge chapters reflect current repository behavior in crisp present-tense prose with verified `repo:` citations.
- `flow okf validate --strict --json` exits 0 with zero warnings or errors on all edited chapters.

[^ch08-spec]: `../spec.md`
[^root-spec]: `../../../spec.md`
[^know-wasm]: `.agents/bundles/knowledge/domains/frontend/wasm.md`
[^know-mcp-lim]: `.agents/bundles/knowledge/domains/agent/mcp-limitations.md`
[^know-ts-lim]: `.agents/bundles/knowledge/domains/frontend/typescript-client-limitations.md`
