---
type: Spec
parent_flow: repo-wide-performance-and-debloat
chapter_id: ch08-agent-mcp-wasm-typescript
title: "Chapter 08: Agent, MCP, WASM, TypeScript, OKF Sync, and Final Benchmark Gate"
description: "Optimize, harden, and consolidate non-MCP agent modules, MCP core/proxy/transports/extensions, Python WASM, and @vertebra/client TypeScript SDK, then sync all 31 OKF knowledge chapters and execute the final release and free-threaded benchmark verification gate."
status: stable
state: planned
planning_status: complete
planning_quality: standard
planning_degraded_reason: null
depends_on_chapters:
  - ch04-python-core-server-pipeline
  - ch05-sqlspec-and-python-db
replan_trigger: null
plan_revision: 3
plan_commit: f9db7db3
current_task: null
last_verified_checkpoint: null
last_reviewed_commit: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T21:00:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: root-spec
    resource: ../../spec.md
    title: "Repo-wide performance, P0 safety, and non-breaking debloat root spec"
  - id: repo-audit
    resource: ../../research/repo-wide-performance-and-debloat_20261219.md
    title: "Repo-wide performance, correctness, and non-breaking debloat audit"
  - id: sqlspec-audit
    resource: ../../research/sqlspec-perf-debloat-and-polyglot-surfaces_20261219.md
    title: "SQLSpec, Rust DB, WASM, MCP, and TypeScript audit"
  - id: py-agent-wf
    resource: repo:src/py/vertebra/agent/workflow/_topology.py
    title: "Workflow frame-key JSON decoding and context copying"
  - id: py-agent-sql
    resource: repo:src/py/vertebra/agent/sessions/sql.py
    title: "Agent SQL session stores and load_state queries"
  - id: py-acp-sess
    resource: repo:src/py/vertebra/agent/acp/sessions.py
    title: "SQLSpec and KV ACP session indexes"
  - id: py-mcp-streams
    resource: repo:src/py/vertebra/agent/mcp/_core/streams.py
    title: "MCP POST progress and lazy-SSE stream lifecycle"
  - id: py-mcp-proxy
    resource: repo:src/py/vertebra/agent/mcp/proxy.py
    title: "MCP proxy dispatcher and local catalog merging"
  - id: py-mcp-mrtr
    resource: repo:src/py/vertebra/agent/mcp/mrtr.py
    title: "MCP MRTR cache store and consumption manager"
  - id: py-wasm
    resource: repo:src/py/vertebra/wasm/__init__.py
    title: "Python Wasmtime plugin host and sandbox policy"
  - id: ts-webmcp
    resource: repo:src/ts/vertebra-client/src/webmcp.ts
    title: "WebMCP entry barrel import"
  - id: ts-wasm
    resource: repo:src/ts/vertebra-client/src/wasm.ts
    title: "TypeScript browser WASM client"
  - id: ts-react
    resource: repo:src/ts/vertebra-client/src/react/index.tsx
    title: "React 19 useQuery and useMutation hooks"
tags:
  - agent
  - mcp
  - wasm
  - typescript
  - performance
  - debloat
  - concurrency
  - benchmarks
---

# Chapter 08: Agent, MCP, WASM, TypeScript, OKF Sync, and Final Benchmark Gate

<!-- truth: start -->
- **Chapter ID**: `ch08-agent-mcp-wasm-typescript` (`parent_flow: repo-wide-performance-and-debloat`, `plan_commit: f9db7db3`).
- **Dependencies**: Chapter depends on `ch04-python-core-server-pipeline` and `ch05-sqlspec-and-python-db`, keeping `ch08:t01`–`ch08:t08` parallel with `ch06` and `ch07`. Tasks `ch08:t02`, `ch08:t03`, and `ch08:t05` depend on `ch01:t08` (non-overlapping edits on shared files); `ch08:t07` depends on `ch07:t07` (`frontend/assets.py`); terminal tasks `ch08:t09` and `ch08:t10` depend on all `ch06` terminal tasks (`ch06:t02`, `t03`, `t04`, `t06`–`t10`) and `ch07:t01`–`ch07:t12` (plus `ch01:t01` for `ch08:t10` baseline comparison).
- **Scope**: Ten disjoint tasks covering non-MCP `agent/` (`t01`–`t02`), `agent/mcp/` (`t03`–`t05`), Python `wasm/` (`t06`), `@vertebra/client` TypeScript SDK (`t07`–`t08`), present-tense sync of all 31 OKF knowledge chapters (`t09` owns 30 architecture/domain/pattern/gotcha chapters; `t10` owns `testing/benchmarks-and-free-threaded.md`), and the final cross-stack release (`make build`) plus `.venv-ft` benchmark verification gate (`t10`).
- **Performance targets**: +30–60% workflow DAG execution, -66% SQL session round-trips, zero double JSON decode or redundant OS DNS offloads in MCP, ~1.8x Python WASM instantiation, and ~75 KB bundle cut in `dist/webmcp.js`.
- **Non-breaking LOC targets**: `-1,650` to `-2,050` LOC in non-MCP `agent/`, `-1,730` to `-2,470` LOC in `agent/mcp/`, `-45` LOC in `wasm/`, and `-830` to `-1,100` LOC in `@vertebra/client` (`-30–36%` locally across `{vue,svelte,angular}`).
- **Fast Chapter Gate (`< 60s`)**: Targeted `ruff`, `mypy`, `pytest -q --tb=short`, and `cd src/ts/vertebra-client && bun run lint && bun run typecheck && bun run test`.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Objectives

Chapter 08 delivers Requirement R8 of the repo-wide performance, safety, and non-breaking debloat program[^root-spec]. Four polyglot surfaces carry compounding latency, concurrency, security, and bundle-size defects[^repo-audit][^sqlspec-audit]:

1. **Non-MCP `agent/` runtime**: Workflow DAG execution decodes JSON frame keys quadratically and deep-copies ten containers per node[^py-agent-wf]. SQL session loading runs three sequential queries[^py-agent-sql], `SQLSpecACPSessionIndex` uses non-atomic `DELETE` plus `INSERT`[^py-acp-sess], `KVACPSessionIndex.put` performs O(N) lock-held reads[^py-acp-sess], and unlocked `OrderedDict` mutations fail under free-threaded Python `3.14t`/`3.15t`[^repo-audit].
2. **`agent/mcp/` server and client**: POST progress and lazy-SSE streams bypass `max_streams_per_owner` and leak raw exception text[^py-mcp-streams]. JSON-RPC batches share a mutable `AgentContext`, proxy listings truncate at 50 items[^py-mcp-proxy], stdio notification callbacks deadlock re-entrant RPCs, `MRTRManager.aconsume` burns grants before validation[^py-mcp-mrtr], and hot HTTP/OAuth/OpenAPI routes perform redundant JSON decodes, DNS offloads, and `copy.deepcopy` allocations[^sqlspec-audit].
3. **Python `wasm/` host**: `WASMPluginHost` crashes on generic `return_type` annotations, exposes mutable `env_vars`, leaves `table_elements` unbounded, defaults WASI preopens read-write, lacks a core `owned-v1` linear-memory ABI, and churns `Engine` instances and ticker threads[^py-wasm].
4. **`@vertebra/client` TypeScript SDK**: `webmcp.ts` imports the full `./agent/index` barrel, bloating `dist/webmcp.js` by ~75 KB[^ts-webmcp]. `WASMClient` leaks `"borrowed"` allocations and drops `inPtr` cleanup on `"owned-v1"` errors[^ts-wasm], `useQuery` runs side effects in `useMemo`[^ts-react], HTTP/SSE/ACP/Vite/APEX/Angular paths leak sockets or race state, and Vue/Svelte/Angular duplicate query controllers[^sqlspec-audit].

### 1.2 Upstream Execution Boundary & Cross-Chapter Coordination

- **Base commit**: `f9db7db3` (`feat/repo-wide-performance-and-debloat`)[^root-spec].
- **Chapter dependencies**: Executes after `ch04-python-core-server-pipeline` and `ch05-sqlspec-and-python-db`, keeping `ch08:t01`–`ch08:t08` parallel with `ch06` and `ch07`[^root-spec].
- **Cross-chapter serialization with `ch01`, `ch06`, and `ch07`**:
  - `ch01:t08` owns P0 fixes in `agent/mcp/_core/tools.py` (`isError`/`outputSchema` DB rollback), `agent/mcp/oauth_proxy/proxy.py` (refresh-token burn order), `agent/aistudio/exporter.py` and `agent/mcp/openapi.py` (path traversal), and `agent/bridges/a2a.py` and `agent/acp/service.py` (SSRF `address_policy="public"`). Tasks `ch08:t02`, `ch08:t03`, and `ch08:t05` declare `"ch01:t08"` in `depends_on` and build strictly on non-overlapping performance, cancellation, and caching work.
  - `ch08:t07` declares `"ch07:t07"` in `depends_on` so `_FALLBACK_CLIENT_SUBPATHS` updates in `src/py/vertebra/framework/frontend/assets.py` (and the synced bundle in `src/py/vertebra/server/_js/bundle/`) serialize cleanly after `ch07:t07`'s `AssetManifest` caching edits.
  - `ch08:t09` (30 OKF knowledge chapters) and `ch08:t10` (final release and `.venv-ft` benchmark gate + `testing/benchmarks-and-free-threaded.md`) declare explicit `depends_on` edges to `ch06` terminal tasks (`ch06:t02`, `ch06:t03`, `ch06:t04`, `ch06:t06`, `ch06:t07`, `ch06:t08`, `ch06:t09`, `ch06:t10`) and all `ch07` tasks (`ch07:t01`..`ch07:t12`) alongside `ch08:t01`..`ch08:t08` (plus `ch01:t01` on `ch08:t10`), ensuring repo-wide OKF documentation and final benchmarks run only after every implementation chapter lands[^root-spec].

## 2. Requirements, Concrete Contracts & Architecture

### Requirements

- **R8.1 — Workflow DAG & Agent Core Hot Paths (`ch08:t01`)**: Maintain a `latest_by_node` index and structural-sharing `build_local_context` in `workflow/_topology.py` (+30–60% DAGs)[^py-agent-wf]. Isolate concurrent `live_room` updates and prevent CAS errors from masking `CancelledError` in `workflow/engine.py`. Cache reflection, signing keys, and CIDR networks in `core/{guards,schema,identity}.py` and remove redundant `deepcopy`. Fix double UTF-8 and double `id:` encoding in `core/sse.py`, bound `HubStreamBroker._outbox`, and pipeline Redis flushes in `core/sse_hub.py`.
- **R8.2 — Agent Sessions, ACP, Gemini Live, 3.14t Locks & Non-MCP Dedup (`ch08:t02`)**: Collapse `load_state` from three `SELECT`s to one with version/hash CAS in `sessions/sql.py`[^py-agent-sql]. Convert `SQLSpecACPSessionIndex.put` to atomic upsert with `(owner, updated_at DESC, session_id DESC)` index, lock `ensure_table`, and eliminate O(N) lock reads in `KVACPSessionIndex.put`[^py-acp-sess]. Add lazy frame pre-checks in `acp/proxy.py` and `live/gemini.py`, TTL eviction in `acp/routes.py`, bounded notification channel in `acp/connection.py`, `shield_cleanup` in `acp/service.py` and `bridges/acp.py`, and `3.14t` locks on unlocked `OrderedDict`s and lazy clients (`a2a/service/streaming.py`, `hooks.py`, `bots/slack.py`, bots/providers). Consolidate `-1,650` to `-2,050` LOC without breaking exports.
- **R8.3 — MCP Core Streams, Batches, Subscriptions, Routes & DI Cache (`ch08:t03`)**: Enforce `max_streams_per_owner` (HTTP 503), redact raw errors, cancel orphaned `run_task`, attach upgraded done callbacks, and preserve `ETag`/`mcp_created_session_id` in `mcp/_core/streams.py`[^py-mcp-streams]. Fork per-item `AgentContext` in batch `TaskGroup` and compile middleware once in `mcp/_core/lifecycle.py`. Honor `taskIds`/`resourceUris` and eliminate cap TOCTOU in `mcp/_core/subscriptions.py`. Short-circuit `_check_tool_call_scopes` before JSON decode, pass pre-decoded JSON into `MCPHttpRequest`, skip unused lazy-SSE in `mcp/_core/http.py`/`routes.py`, cache tool `di_bindings` in `mcp/_core/tools.py`, and deduplicate `MCPServer.as_asgi()` into `AsgiMCPApp`.
- **R8.4 — MCP Proxy, Client Resumability, Transports & Auth Locks (`ch08:t04`)**: Parse SSE `id:` lines and propagate `Last-Event-ID` in `mcp/client/{models,http}.py` while spawning GET SSE server requests. Fix 50-item local truncation, parallelize `ProxyDispatcher.list_*` with `TaskGroup`, dispatch `_CoreProxyBackend._rpc` directly in-process, and extract `_merge_catalog` in `mcp/proxy.py`[^py-mcp-proxy]. Fix `transports/stdio.py` notification callback deadlock, avoid `transports/memory.py` relay stalls, honor `cursor` plus `TaskGroup` fan-out in `transports/multi.py`, factor `_MCPTransportMethodsMixin`, and lock `MCPAuthPolicy._verifications` and `MCPTokenProvider` on `3.14t` in `mcp/auth.py`.
- **R8.5 — MCP OAuth Proxy, MRTR, OpenAPI, Skills, Transforms, Validator & Cleanup (`ch08:t05`)**: Remove O(N) lock-held `_prune_expired` and redundant OS DNS offloads in `oauth_proxy/proxy.py` and `openapi.py`. Offload remote `SyncCacheStore` in `CacheMRTRStore`, validate digest and responses before consuming grants in `MRTRManager.aconsume`[^py-mcp-mrtr], and drop `deepcopy`. Lock `SkillCatalog`, validate `Skill.build` paths, and skip dot-dirs in `skills.py`. Escape literal template regexes and keep tool metadata in `transforms.py`. Reject non-finite schema bounds in `validator.py`. Replace pervasive `copy.deepcopy` in `events.py`, `tasks.py`, `middleware.py`, and `experimental/` to deliver `-1,730` to `-2,470` total MCP LOC saved across `t03`–`t05`.
- **R8.6 — Python WASM Sandbox Hardening, Caching & Core `owned-v1` ABI (`ch08:t06`)**: Fix generic `return_type` `isinstance` crash, freeze `WASMSandboxPolicy.env_vars` using `FrozenDict` (preserving native `msgspec.json.encode` compatibility), enforce `max_table_elements` limits (and check `max_table_elements` plus preopen writability in `_widened_fields()`), make WASI read-only preopens with sanitized virtual guest paths the default (intentional security `behavior_change` with an opt-in writable knob and updated `test_wasm.py` assertions), lock `WASMPluginHost` registries, reorder WASI setup before `set_epoch_deadline`/`ticker.acquire`, bound `_EpochTicker` idle grace (`<= 200 ms`) with explicit `close()` shutdown, share one `Engine` per feature set with cached `InstancePre` (core) and `component.Linker` (~1.8x), add `owned-v1` linear-memory core ABI parity, and deduplicate `call_json`/`call_msgpack`[^py-wasm].
- **R8.7 — TypeScript WebMCP Bundle Cut, Runtime Fixes & Internal Dedup (`ch08:t07`)**: Switch `webmcp.ts` to `./agent/mcp` (-75 KB `dist/webmcp.js`) with additive `./agent/*` exports synchronized into `src/py/vertebra/framework/frontend/assets.py::_FALLBACK_CLIENT_SUBPATHS` and `src/py/vertebra/server/_js/bundle/`[^ts-webmcp]. Fix `wasm.ts` `"borrowed"` leak, `"owned-v1"` nested `try/finally`, MIME parsing, and pre-instantiate validation[^ts-wasm]. Guard 64-bit `X-Request-ID` and redundant `Headers` wrap in `client/client.ts`. Replace SSE `matchAll` regex with `indexOf`, hoist singleton `TextEncoder`, and add `TraceContext.formatChild`. Fix `QueryCache` lazy `WeakSet` and O(N) eviction. Drain `response.body` in `acp/http_transport.ts`, `arrow.ts`, and `vite/index.ts` (with poll timeout). Add timeout/retry/`fetchImpl`/auth/CSRF to `ArrowStreamClient`. Fix `acp/reverse_rpc.ts` queue poison, `apex/index.ts` quoted `>`, `sse.ts` empty `id:`, and `websocket.ts` silent ticket errors. Extract `internal/route_path.ts` and reuse `internal/abort.ts`.
- **R8.8 — TypeScript React 19, Angular Race & Shared Query/Mutation Controllers (`ch08:t08`)**: Eliminate render-phase `useMemo` side effects in React 19 `useQuery`[^ts-react]. Track concurrent `AbortController` instances in Angular `injectMutation` so unmount and `reset()` abort all in-flight calls without races. Extract `internal/query_controller.ts` shared across Vue, Svelte, and Angular (`-30–36%` locally; `-830` to `-1,100` TS LOC total across `t07`–`t08`).
- **R8.9 — Present-Tense OKF Knowledge Sync (`ch08:t09`, `ch08:t10`)**: Sync all 31 OKF knowledge chapters enumerated in root `spec.md` §3 in present tense (30 chapters in `ch08:t09` plus `testing/benchmarks-and-free-threaded.md` in `ch08:t10`) with `flow okf validate --strict --json` clean[^root-spec].
- **R8.10 — Cross-Stack Release & Free-Threaded Benchmark Gate (`ch08:t10`)**: Execute `make build`, `make bench`, `make bench-micro`, `make bench-check BASELINE=pre-perf-20261219`, `--group bench` `capture` + `compare --candidate <post-json> --baseline tools/benchmarks/baselines/pre-perf-20261219/<file>.json` across `tools.benchmarks.adapters.sql`, `tools.benchmarks.adapters.storage`, and conditional `tools.benchmarks.adapters.cache`, `dist/webmcp.js` size verification, and `.venv-ft` (`make bench-ft` plus free-threaded GIL tests) comparing against `ch01:t01` baselines[^root-spec].

### Shared Contracts & Interfaces

- **Workflow Frame Index (`src/py/vertebra/agent/workflow/graph.py::WorkflowContext`, `_topology.py`, `scheduler.py`, `_runner.py`)**: `WorkflowContext` maintains `latest_by_node` and parsed frame-key prefixes updated across `graph.py`, `scheduler.py`, `_runner.py`, and `_topology.py` on every frame write/clear so `find_latest_node_frame` is O(1) without `decode_json`.
- **Pre-Decoded MCP HTTP Request (`mcp/models.py`, `mcp/routes.py`, `mcp/_core/http.py`)**: `MCPHttpRequest` accepts an optional `parsed_body: object | None = None` field populated by `MCPHttpHandler` (`routes.py`) after `_check_tool_call_scopes()` so `HttpHandlers` (`_core/http.py`) decodes JSON at most once.
- **MCP Transport Method Mixin (`mcp/transports/_mixin.py`)**: Internal `_MCPTransportMethodsMixin` centralizes `list_*`, `call_tool`, `read_resource`, `get_prompt`, and pagination helpers across `stdio`, `memory`, `multi`, and `client/http`.
- **WASM `owned-v1` Core ABI (`wasm/__init__.py` <-> `src/ts/vertebra-client/src/wasm.ts`)**: Core exports receive `(in_ptr: i32, in_len: i32)` allocated via `alloc(i32) -> i32`, return packed `i64` `(out_ptr << 32) | out_len`, and guarantee nested `try/finally` calls to `free(out_ptr, out_len)` and `free(in_ptr, in_len)`.
- **TS Additive Subpaths (`src/ts/vertebra-client/package.json`, `tsup.config.ts`, `src/py/vertebra/framework/frontend/assets.py`)**: Export `./agent/mcp`, `./agent/a2a`, `./agent/a2ui`, `./agent/stream`, and `./agent/workflow` alongside unchanged `./agent`, keeping `_FALLBACK_CLIENT_SUBPATHS` and synced `src/py/vertebra/server/_js/bundle/` artifacts in lockstep.
- **TS Shared Controller (`src/ts/vertebra-client/src/internal/query_controller.ts`)**: `createQueryController` and `createMutationController` expose framework-agnostic state hooks consumed by `vue/index.ts`, `svelte/index.ts`, and `angular/index.ts`.
- **Caller -> Interface -> Collaborator**:
  - `webmcp.ts` -> `./agent/mcp` -> `tsup` tree-shaken `dist/webmcp.js` -> `sync-bundle.mjs` -> `src/py/vertebra/server/_js/bundle/`.
  - `MCPHttpHandler` -> `MCPHttpRequest(parsed_body=...)` -> `HttpHandlers` -> `StreamHandlers` (`max_streams_per_owner`).
  - `WASMPluginHost.call_json` -> shared `Engine` + cached `InstancePre` -> `owned-v1` linear-memory `alloc`/`free`.

### Non-Goals / Out-of-Scope

- Do not re-implement or overlap `ch01:t08` P0 fixes (`mcp/_core/tools.py` rollback, `oauth_proxy/proxy.py` refresh-token burn order, `aistudio/exporter.py`/`mcp/openapi.py` path traversal, `bridges/a2a.py`/`acp/service.py` SSRF).
- Do not break any public Python class, function signature, re-export, typed `__init__`, `stubtest` contract, or `@vertebra/client` subpath export.
- Do not modify `pyproject.toml` packaging or test-suite harness architecture owned by `polyglot-test-suite-overhaul`.

### Failure Modes / Invariants

- **Cancellation integrity**: `workflow/engine.py`, `acp/service.py`, `bridges/acp.py`, and `mcp/_core/streams.py` must never mask `CancelledError` or orphan background tasks when callers disconnect.
- **Free-threaded `3.14t`/`3.15t` safety**: Every shared `OrderedDict`, lazy client initializer, `SkillCatalog`, `MCPAuthPolicy._verifications`, `MCPTokenProvider`, and `WASMPluginHost` registry mutates only under a `threading.Lock`.
- **Stream and memory bounds**: `HubStreamBroker._outbox`, `acp/connection.py` notification channels, `acp/routes.py` `_http_sessions`, `mcp/_core/streams.py` per-owner streams, `mcp/_core/subscriptions.py` caps, and WASM `table_elements` enforce strict upper bounds.
- **Grant and transaction atomicity**: `MRTRManager.aconsume` rejects invalid digests or responses without burning the grant; `SQLSpecACPSessionIndex.put` upserts atomically.
- **Zero broken TS consumers**: Every HTTP error path cancels `response.body`, every WASM `"owned-v1"` error frees both buffers, and `reverse_rpc.ts` recovers its queue chain after errors.

### Acceptance Scenarios

1. Workflow DAG benchmarks gain +30–60%; SQL agent session `load_state` issues one `SELECT`; `SQLSpecACPSessionIndex.put` executes one atomic upsert; `KVACPSessionIndex.put` performs zero O(N) store reads.
2. MCP stream limits return HTTP 503 under burst load, batch items maintain isolated `AgentContext`, proxy listings exceed 50 items, `Last-Event-ID` resumes across reconnects, stdio notification callbacks execute re-entrant RPCs without deadlock, and `MRTRManager.aconsume` preserves grants on digest failure.
3. Python `WASMPluginHost` handles generic `list[int]`/`dict[str, Any]` returns, rejects post-init `env_vars` mutation while preserving `msgspec.json.encode`, enforces `max_table_elements` (including in `_widened_fields()`), enforces read-only WASI defaults with sanitized virtual guest paths and opt-in writable knob, passes `owned-v1` linear-memory round-trips, terminates `_EpochTicker` within `<= 200 ms` idle grace or immediate `close()`, and achieves ~1.8x faster cached instantiation.
4. `bun run build` in `src/ts/vertebra-client` shrinks `dist/webmcp.js` by ~75 KB, syncs `src/py/vertebra/server/_js/bundle/`, and keeps `src/py/tests/unit/build/test_import_map.py`, `bun run lint`, `bun run typecheck`, and `bun run test` green across React 19 StrictMode, Vue, Svelte, Angular, WASM, Arrow, ACP, Vite, and APEX suites.
5. All 31 OKF knowledge chapters pass `flow okf validate --strict --json`, and `ch08:t10` confirms release (`make build`) and `.venv-ft` benchmark gains against `ch01:t01` with zero regressions.

## 3. Documentation & OKF Knowledge Plan

Tracking `[0/31 files documented]` (synchronized in present tense across `ch08:t09` and `ch08:t10` matching root `spec.md` §3[^root-spec]):

- [ ] `.agents/bundles/knowledge/architecture/frontend/bundler-hmr-and-ssr.md` (`ch08:t09`) — Document single-pass Oxc linking with `oxc_ast_visit`, incremental line offsets, config caching, and `RwLock` SSR cache.
- [ ] `.agents/bundles/knowledge/architecture/http/ingress-and-routing.md` (`ch08:t09`) — Document single-pass proxy-header normalization, zero-copy multipart validation, and zero-re-encode JWKS ingress verification.
- [ ] `.agents/bundles/knowledge/architecture/http/outbound-http-client.md` (`ch08:t09`) — Document `memchr2` SSE/line scanning and removal of unconditional `yield_now()` in `outbound/client.rs`.
- [ ] `.agents/bundles/knowledge/architecture/http/protocol-and-offload-modules.md` (`ch08:t09`) — Document inline `FrameReceiver::from_frames` unary gRPC, pooled `shm_reader` slabs, lock-guarded `ShmBroadcastRing::read_since`, and precompiled CORS/Alt-Svc/compression offloads.
- [ ] `.agents/bundles/knowledge/architecture/ipc/tiered-rings-and-batch-bridge.md` (`ch08:t09`) — Document `active_tier_mask` post-write `SeqCst` protocol, waiter-gated SPSC/MPMC futex counters, zero-alloc `MpmcRing::try_recv_batch`, and control-ring serialization.
- [ ] `.agents/bundles/knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md` (`ch08:t09`) — Document `AsgiScope`/`WsgiEnviron` cyclic GC hooks, thread-local `PATH_PARAM_NAMES`, `RequestBatch::has_reserved()`, zero-copy `SharedCache::get_with`, CPython `PyDateTime` column-dispatched Arrow hydration, `SmallPyArgs`, lazy WebSocket `OP_OPEN` headers, and observation-only `before_send`.
- [ ] `.agents/bundles/knowledge/domains/agent/embeddings-and-vectors.md` (`ch08:t09`) — Document zero-copy `VectorView` cache assembly via `VectorBatchView::from_flat_f32` PEP 3118 buffer ingestion, 3.14t subprocess micro-batching, and pooled `RemoteEmbedder`.
- [ ] `.agents/bundles/knowledge/domains/agent/mcp-limitations.md` (`ch08:t09`) — Retire resolved MCP stream cap, DI rollback, `Last-Event-ID`, proxy truncation, stdio deadlock, and SSRF/path-traversal gaps.
- [ ] `.agents/bundles/knowledge/domains/data/broker-and-shm-leases.md` (`ch08:t09`) — Document `GenericBrokerEngine<D: BrokerDialect>`, shared `arrow_shm::write_batches_to_shm_ipc`, persistent Oracle dialer caching, L1 process-local statement cache, `EPERM` in-process fallback, opt-in OTel SQL propagation, native `fetch_structs`, and cloud dialer caching.
- [ ] `.agents/bundles/knowledge/domains/data/rust-driver-crate-limitations.md` (`ch08:t09`) — Retire `run_sync_with_completion_queue`, `EPERM` Arrow, `WireQuery` 3-engine restriction, uncached `StructHydrationPlan`, and Oracle dialer overhead limitations.
- [ ] `.agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md` (`ch08:t09`) — Document zero-middleware replica detection, guarded `_stmt_cache` projections, fused 12-engine `provide_session()`, `_enable_raw_select_executor`, `AlchemyPlugin` ADR-011 teardown, cached sessionmaker, and pre-compiled `SQLAlchemyStore` ASTs.
- [ ] `.agents/bundles/knowledge/domains/extensions/sqlspec-limitations.md` (`ch08:t09`) — Retire resolved SQLSpec replica routing, MCP rollback, Arrow SHM macOS unlink, reconcile, and `EPERM` limitations.
- [ ] `.agents/bundles/knowledge/domains/framework/cli.md` (`ch08:t09`) — Document lazy `vtb` subcommand loading, deferred `VertebraEnv.from_env()`, and context-scoped plugin isolation.
- [ ] `.agents/bundles/knowledge/domains/framework/distributed-queues-and-email.md` (`ch08:t09`) — Document single-pass SHM dequeue, throttled RESP dequeue, runner batched heartbeats, lazy SQL queue pools, and pooled `AsyncHttpClient` email transports.
- [ ] `.agents/bundles/knowledge/domains/framework/plugin-limitations.md` (`ch08:t09`) — Retire resolved built-in security, telemetry, Inertia, queue, and static plugin limitations.
- [ ] `.agents/bundles/knowledge/domains/framework/routing-and-app.md` (`ch08:t09`) — Document shared HTTP verb decorator factories and locked/cached `ProcedureRouter` execution plans.
- [ ] `.agents/bundles/knowledge/domains/framework/subdomains.md` (`ch08:t09`) — Document precomputed `SecurityRuntimePlan`, striped KV locks, cached Apple JWKS, cached Inertia/AssetManifest resolution, and `ViteBridge` `ContextVar` early hints.
- [ ] `.agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md` (`ch08:t09`) — Document batched `export_static_spa` Bun execution, `HmrEventRouter` lifecycle locking, and synchronized `./agent/*` client subpaths.
- [ ] `.agents/bundles/knowledge/domains/frontend/client-and-packaging-limitations.md` (`ch08:t09`) — Update `@vertebra/client` export count (24 exports / 23 subpaths), WASM `'borrowed'` guest `free` when exported, and read-only WASI preopen defaults with opt-in `allow_preopen_write`.
- [ ] `.agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md` (`ch08:t09`) — Document 48-byte trailer seek, streaming SHA-256 verification, single-pass zstd tar, and atomic writes in `OnefileBuilder`.
- [ ] `.agents/bundles/knowledge/domains/frontend/typescript-client-limitations.md` (`ch08:t09`) — Document `./agent/*` granular subpath exports, `dist/webmcp.js` tree-shaking, `ArrowStreamClient` hooks, and React/Angular/WASM fixes.
- [ ] `.agents/bundles/knowledge/domains/frontend/wasm.md` (`ch08:t09`) — Document shared `Engine`, cached `InstancePre`/configured `component.Linker`, `owned-v1` parity, read-only WASI preopen defaults, and `max_table_elements`/`env_vars` hardening.
- [ ] `.agents/bundles/knowledge/domains/server/server-runtime-limitations.md` (`ch08:t09`) — Retire resolved `TelemetryPlugin` span leak, `ChannelBus` shutdown `QueueFull`, `MiddlewareMountRunner` idle inline loop drop, and `_enter_shared_lifespan` race limitations.
- [ ] `.agents/bundles/knowledge/domains/server/worker-and-protocols.md` (`ch08:t09`) — Update `coercion.py` return-type cache citation from `_cached_return_kind` to `_classify_return_type` / `CopyOnWriteBoundedCache` and document observation-only `before_send` fast paths.
- [ ] `.agents/bundles/knowledge/domains/storage/object-storage.md` (`ch08:t09`) — Document linear `files.py` buffers, async local FS offloading, cached local root checks, and locked `_ObjectStoreSigner` token caches.
- [ ] `.agents/bundles/knowledge/domains/storage/object-storage-limitations.md` (`ch08:t09`) — Retire resolved streaming buffer and async FS blocking limitations.
- [ ] `.agents/bundles/knowledge/gotchas/pyo3-and-python-runtime.md` (`ch08:t09`) — Reconcile cyclic-GC `freelist = 128` tracking via `ensure_gc_tracked` (or freelist removal) and the 23 frozen `#[pyclass]` invariants.
- [ ] `.agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md` (`ch08:t09`) — Document `RequestParams` startup precomputation, `CopyOnWriteBoundedCache`, single-request `DIContext` dict cache, and 0-dep/1-arg sync argument specialization.
- [ ] `.agents/bundles/knowledge/patterns/python/serialization-and-utils.md` (`ch08:t09`) — Document direct thread-local `Encoder` binding, `dict`/`list`/`Struct` Pydantic-check bypass, and native `text`/`humanize` re-exports.
- [ ] `.agents/bundles/knowledge/patterns/typescript/client-and-adapter-subpaths.md` (`ch08:t09`) — Update root/subpath table from 19 to 24 exports (23 subpaths) for additive `./agent/{mcp,a2a,a2ui,stream,workflow}` entries.
- [ ] `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md` (`ch08:t10`) — Record post-optimization release and free-threaded benchmark verification workflow and baseline comparison metrics.

## 4. Requirement-to-Task Traceability Matrix

| Req | Task ID | Verification Strategy | Key Target |
|---|---|---|---|
| R8.1 | `ch08:t01` | `behavior_tdd` | Workflow DAG index (`WorkflowContext` +30–60%), live-room/cancel safety, core caches & SSE hub |
| R8.2 | `ch08:t02` | `regression_tdd` | 1-query SQL sessions, ACP upsert/O(1) KV/proxy/TTL/shield, Gemini Live, 3.14t locks, `-1.65k–2.05k` LOC |
| R8.3 | `ch08:t03` | `regression_tdd` | MCP stream limits/headers/redaction, batch `AgentContext`, compiled `MCPCore.add_middleware`, subscriptions cap, route single-decode, DI cache |
| R8.4 | `ch08:t04` | `regression_tdd` | MCP `Last-Event-ID`, proxy 50+ pagination & `TaskGroup`, stdio deadlock fix, transport mixin, auth 3.14t locks |
| R8.5 | `ch08:t05` | `regression_tdd` | OAuth/OpenAPI perf, MRTR async & grant safety, skills/transforms/validator fixes, deepcopy & MCP LOC cleanup |
| R8.6 | `ch08:t06` | `behavior_tdd` | WASM generic `return_type`, `FrozenDict` `env_vars`, `max_table_elements` + `_widened_fields`, WASI RO `behavior_change`, `Engine`/`InstancePre` (~1.8x), `owned-v1` |
| R8.7 | `ch08:t07` | `behavior_tdd` | TS `webmcp.js` (-75 KB), `./agent/*` + `assets.py` + synced bundle, `wasm.ts`, `arrow.ts`, `sse_events.ts`, `query_cache.ts`, ACP/Vite/APEX fixes |
| R8.8 | `ch08:t08` | `behavior_tdd` | React 19 `useQuery`, Angular `injectMutation` race, shared Vue/Svelte/Angular controllers (`-30–36%` locally) |
| R8.9 | `ch08:t09` | `docs_sync` | Present-tense sync of 30 architecture, domain, pattern, and gotcha OKF knowledge chapters + strict OKF validation |
| R8.9, R8.10 | `ch08:t10` | `integration_acceptance` | Final release (`make build`) + `.venv-ft` benchmark gate vs `ch01:t01` + `benchmarks-and-free-threaded.md` sync |

## 5. Implementation Plan

- [ ] `ch08:t01` — Optimize workflow DAG indexing, live-room isolation, cancellation safety, and agent core hot paths (`tasks/t01-agent-workflow-and-core-hotpaths.md`)
- [ ] `ch08:t02` — Optimize SQL/ACP sessions, ACP proxy/routes/service, Gemini Live, `3.14t` locks, and non-MCP dedup (`tasks/t02-agent-sessions-acp-live-locks-and-dedup.md`)
- [ ] `ch08:t03` — Harden MCP core streams, batch context isolation, subscriptions, routes single-decode, and tool DI caching (`tasks/t03-mcp-core-streams-lifecycle-and-routes.md`)
- [ ] `ch08:t04` — Fix MCP proxy truncation, client `Last-Event-ID`, stdio deadlock, transport mixin dedup, and auth locks (`tasks/t04-mcp-proxy-client-transports-and-auth.md`)
- [ ] `ch08:t05` — Harden MCP OAuth proxy, MRTR, OpenAPI, skills, transforms, validator, and deepcopy/LOC cleanup (`tasks/t05-mcp-oauth-mrtr-openapi-skills-and-cleanup.md`)
- [ ] `ch08:t06` — Harden Python WASM sandbox, cache `Engine`/`InstancePre`, add core `owned-v1` ABI, and dedup calls (`tasks/t06-python-wasm-sandbox-caching-and-abi.md`)
- [ ] `ch08:t07` — Cut `dist/webmcp.js` bundle, sync Python import-map subpaths/bundle, harden TS WASM/Arrow/HTTP/SSE/QueryCache/ACP/Vite/APEX, and dedup internals (`tasks/t07-ts-webmcp-wasm-arrow-sse-and-transports.md`)
- [ ] `ch08:t08` — Fix React 19 `useQuery` and Angular `injectMutation` races and extract shared Vue/Svelte/Angular controllers (`tasks/t08-ts-framework-adapters-and-shared-controllers.md`)
- [ ] `ch08:t09` — Sync 30 architecture, domain, pattern, and gotcha OKF knowledge chapters in present tense (`tasks/t09-okf-knowledge-present-tense-sync.md`)
- [ ] `ch08:t10` — Execute cross-stack release and `.venv-ft` benchmark verification gate against `ch01:t01` and sync benchmark docs (`tasks/t10-release-and-freethreaded-benchmark-gate.md`)

### Fast Chapter Gate (`< 60s`)

Run scoped verification per batch under 60 seconds (reserving release builds, cross-stack benchmark gates, and full repo CI lint gates for `ch08:t10` and `/flow finish`):

```bash
uv run --no-sync ruff check src/py/vertebra/agent src/py/vertebra/wasm src/py/vertebra/framework/frontend/assets.py
uv run --no-sync mypy src/py/vertebra/agent src/py/vertebra/wasm src/py/vertebra/framework/frontend/assets.py
uv run --no-sync pytest src/py/tests/unit/agent/workflow src/py/tests/unit/agent/core src/py/tests/unit/agent/mcp/core src/py/tests/unit/wasm/test_wasm.py src/py/tests/unit/build/test_import_map.py -q --tb=short
cd src/ts/vertebra-client && bun run lint && bun run typecheck && bun run test
flow okf validate --strict --json
```

## 6. Current State & Remaining Plan Snapshot

- **State**: `planned` (`status: stable`, `plan_revision: 3`, `plan_commit: f9db7db3`).
- **Critical path**: `ch08:t01`, `ch08:t04`, and `ch08:t06` start immediately in parallel once `ch04` and `ch05` finish; `ch08:t02`, `ch08:t03`, and `ch08:t05` unblock alongside them once `ch01:t08` completes; `ch08:t07` runs after `ch07:t07` and unblocks `ch08:t08`; terminal `ch08:t09` converges after `ch06` (`t02`, `t03`, `t04`, `t06`–`t10`), `ch07:t01`–`t12`, and `ch08:t01`–`t08` to sync 30 OKF chapters; `ch08:t10` closes after `ch01:t01`, `ch06`, `ch07`, and `ch08:t01`–`t09` with the release and `.venv-ft` benchmark gate and `benchmarks-and-free-threaded.md` sync.
- **Next step**: Validate `ch08-agent-mcp-wasm-typescript` with `flow okf validate --strict --json` and `flow spec preflight` and await chapter implementation dispatch.

[^root-spec]: `../../spec.md`
[^repo-audit]: `../../research/repo-wide-performance-and-debloat_20261219.md`
[^sqlspec-audit]: `../../research/sqlspec-perf-debloat-and-polyglot-surfaces_20261219.md`
[^py-agent-wf]: `src/py/vertebra/agent/workflow/_topology.py`
[^py-agent-sql]: `src/py/vertebra/agent/sessions/sql.py`
[^py-acp-sess]: `src/py/vertebra/agent/acp/sessions.py`
[^py-mcp-streams]: `src/py/vertebra/agent/mcp/_core/streams.py`
[^py-mcp-proxy]: `src/py/vertebra/agent/mcp/proxy.py`
[^py-mcp-mrtr]: `src/py/vertebra/agent/mcp/mrtr.py`
[^py-wasm]: `src/py/vertebra/wasm/__init__.py`
[^ts-webmcp]: `src/ts/vertebra-client/src/webmcp.ts`
[^ts-wasm]: `src/ts/vertebra-client/src/wasm.ts`
[^ts-react]: `src/ts/vertebra-client/src/react/index.tsx`
