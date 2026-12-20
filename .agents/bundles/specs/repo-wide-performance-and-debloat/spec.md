---
type: Spec
flow_id: repo-wide-performance-and-debloat
title: "Repo-Wide Performance, P0 Safety, and Non-Breaking Debloat"
description: "Coordinated eight-chapter performance optimization (+20% soft target exceeded across Rust, Python, WASM, MCP, and TypeScript), P0 correctness/security/3.14t hardening, and non-breaking code reduction (-63k to -82k prod LOC) across Vertebra."
status: stable
state: active
planning_quality: standard
planning_degraded_reason: null
has_chapters: true
chapters:
  - ch01-baseline-and-p0-safety
  - ch02-rust-ipc-http-pyo3
  - ch03-rust-db-resp-storage-bundler
  - ch04-python-core-server-pipeline
  - ch05-sqlspec-and-python-db
  - ch06-python-extensions-cli-build
  - ch07-subdomains-storage-cache-embeddings
  - ch08-agent-mcp-wasm-typescript
current_chapter: ch02-rust-ipc-http-pyo3
current_task: null
parent_flow: null
chapter_id: null
planning_status: complete
depends_on_chapters: []
replan_trigger: null
plan_revision: 3
plan_commit: f9db7db3
last_verified_checkpoint: e9935926
last_reviewed_chapter: ch01-baseline-and-p0-safety
last_reviewed_commit: 07444dad
research:
  - research/repo-wide-performance-and-debloat_20261219.md
  - research/sqlspec-perf-debloat-and-polyglot-surfaces_20261219.md
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:45:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: repo-audit
    resource: research/repo-wide-performance-and-debloat_20261219.md
    title: "Repo-wide performance, correctness, and non-breaking debloat audit"
  - id: sqlspec-audit
    resource: research/sqlspec-perf-debloat-and-polyglot-surfaces_20261219.md
    title: "SQLSpec, Rust DB, WASM, MCP, and TypeScript deep-dive audit"
  - id: rs-control
    resource: repo:src/rs/vertebra-core/src/transport/ring_pair/control.rs
    title: "SHM stream control SPSC rings drained concurrently"
  - id: rs-tiered
    resource: repo:src/rs/vertebra-core/src/transport/ring_pair/tiered.rs
    title: "Tiered SHM ring active_tier_mask fast path"
  - id: rs-http-bp
    resource: repo:src/rs/vertebra-http/src/backpressure.rs
    title: "HTTP admission control backpressure cancel-safety guard"
  - id: rs-py-headers
    resource: repo:src/rs/vertebra-py/src/headers.rs
    title: "Process-global PATH_PARAM_NAMES Mutex"
  - id: rs-py-arrow
    resource: repo:src/rs/vertebra-py/src/db/arrow_py.rs
    title: "ArrowCursor per-cell downcast and Python datetime conversion"
  - id: rs-db-async
    resource: repo:src/rs/vertebra-db/src/py_async.rs::run_sync_with_completion_queue
    title: "Sync future bridge panic deadlock and Arrow capsule helper"
  - id: rs-resp-client
    resource: repo:src/rs/vertebra-resp/src/client.rs
    title: "RESP3 ClusterTopology clone and L1 pool drain"
  - id: rs-bundler-linker
    resource: repo:src/rs/vertebra-bundler/src/linker/mod.rs
    title: "Oxc bundler quadratic newline scan and double parse"
  - id: py-params-req
    resource: repo:src/py/vertebra/framework/params/request.py::RequestParams
    title: "RequestParams uncached get_type_hints on JSON body decode"
  - id: py-coercion
    resource: repo:src/py/vertebra/server/responses/coercion.py
    title: "Return classification lru_cache bypass for StructMeta"
  - id: py-sqlspec-cfg
    resource: repo:src/py/vertebra/extensions/sqlspec/driver/config.py::SyncAdapterConfig
    title: "SyncAdapterConfig pass-through replica methods forcing routing middleware"
  - id: py-sqlspec-base
    resource: repo:src/py/vertebra/extensions/sqlspec/driver/base.py::BaseSyncDriver
    title: "SQLSpec base drivers and projection fast paths"
  - id: py-pg-driver
    resource: repo:src/py/vertebra/db/adapters/postgres/driver.py
    title: "Postgres driver OTel SQL mutation, fetch_structs bypass, and shared RLS state"
  - id: py-cli-reg
    resource: repo:src/py/vertebra/cli/plugin_registry.py::VertebraExtensionGroup
    title: "vtb CLI eager app loading on non-launch commands"
  - id: py-queues-core
    resource: repo:src/py/vertebra/framework/queues/backends/core.py::SharedQueueBackend
    title: "SHM queue backend double scan per dequeue"
  - id: py-mcp-tools
    resource: repo:src/py/vertebra/agent/mcp/_core/tools.py
    title: "MCP tool execution and SQLSpec DIContext teardown"
  - id: py-wasm
    resource: repo:src/py/vertebra/wasm/__init__.py::WASMPluginHost
    title: "Python Wasmtime plugin host and sandbox policy"
  - id: ts-webmcp
    resource: repo:src/ts/vertebra-client/src/webmcp.ts
    title: "WebMCP entry pulling full agent barrel"
tags:
  - performance
  - debloat
  - rust
  - python
  - sqlspec
  - typescript
  - wasm
  - mcp
---

# Repo-Wide Performance, P0 Safety, and Non-Breaking Debloat

<!-- truth: start -->
- **Flow ID**: `repo-wide-performance-and-debloat` (`has_chapters: true`, 8 chapters, `plan_commit: f9db7db3`).
- **Branch & stacking**: Planned on worktree branch `feat/repo-wide-performance-and-debloat` from `f9db7db3`. Rebase atop sibling stacked branch `refactor/relocate-native-extensions-and-pyprojects` before executing Rust extension or `pyproject.toml` imports so relocated `vertebra.<pkg>._native` paths never conflict.
- **Zero breaking changes**: Every public Python class, function, re-export, typed `__init__` signature, `TypedDict`, PyO3 export (`stubtest`), CLI flag (`PY-15`), and `@vertebra/client` subpath export remains backward compatible.
- **Performance target (+20% soft, exceed where clean)**: Targets +15–35% Rust HTTP/SHM ingress, +25–65%+ Python JSON/Struct/DI/SQLSpec/fastpath routes, 3–8x Arrow hydration, +40–150% `SharedCache`, 3–20x RESP3 cluster/L1, 2–4x Oxc bundler, 5–50x SHM/RESP queues, 3–10x storage signing and `vtb` CLI startup, +35–60% unary gRPC, ~1.8x Python WASM, and -75 KB `dist/webmcp.js`.
- **Non-breaking LOC target (-20% soft where structurally possible)**: Targets **-63,400 to -82,400 prod LOC (-8.6% to -11.1% repo-wide)** while hitting or exceeding -20% locally on `extensions/sqlspec` (-18.5–24.1%), `extensions/{alchemy,fastapi,flask,starlette}` (-20–33%), `vertebra-{redis,valkey}` (-26–38%), `vertebra-bundler` (-16–20%), Rust DB R1–R4 (-20–28%), `framework/email` (-19.5%), and TS `{vue,svelte,angular}` (-30–36%).
- **Chapter DAG**: `ch01` (release/3.14t baseline + P0 safety/security/UB/leaks) unblocks parallel `ch02` (Rust core/HTTP/PyO3) and `ch03` (Rust DB/RESP/storage/bundler); `ch02` unblocks `ch04` (Python core/server/pipeline) and `ch03` unblocks `ch05` (SQLSpec + Python DB); `ch04`+`ch05` unblock parallel `ch06` (non-SQLSpec extensions + CLI/build) and `ch08:t01`–`t08` (agent/MCP/WASM/TS, with `ch08:t07` after `ch07:t07`), while `ch03`+`ch04` unblock `ch07` (subdomains/storage/cache/embeddings, with task edges `ch07:t02` -> `ch05:t13`, `ch07:t05` -> `ch05:t04`, `ch07:t11` -> `ch02:t07`, `ch07:t07`/`t09` -> `ch01:t07`, `ch07:t08` -> `ch01:t08`); terminal tasks `ch08:t09` (30 OKF knowledge chapters) and `ch08:t10` (release/3.14t benchmark gate + `benchmarks-and-free-threaded.md`, after `ch01:t01`) converge after `ch06`, `ch07`, and `ch08:t01`–`t08` complete.
- **Separate spec**: Polyglot test infrastructure & coverage overhaul lives in its own spec (`polyglot-test-suite-overhaul`).
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Objectives

Vertebra spans `~740,340` production lines across Python (`434,527` `.py` LOC), Rust (`~288,600` prod LOC across 21 crates), and TypeScript (`17,189` LOC)[^repo-audit]. Deep source audits identified pervasive avoidable latency, memory allocations, global lock contention on free-threaded Python `3.14t`/`3.15t`, duplicated cross-engine boilerplate, and P0 safety/security/leak defects across every layer[^repo-audit][^sqlspec-audit].

Objectives:
1. Fix all verified P0 Rust UB/races/leaks, Python 3.14t/deadlock/RLS bugs, and security vulnerabilities first so release and free-threaded benchmarks run cleanly.
2. Exceed +20% throughput or latency improvement across HTTP/SHM ingress, Python request/DI/serialization pipelines, SQLSpec and DB drivers, framework extensions, queues/security/cache/storage, bundler/SSR, CLI startup, WASM, MCP, and TypeScript.
3. Remove `-63,400` to `-82,400` production LOC without breaking any public API, static type signature, `stubtest` contract, wheel isolation invariant, or DX ergonomics.

### 1.2 Upstream Execution Baseline

- **Base commit**: `f9db7db3` (`chore/post-merge-spec-and-knowledge-sync`, post-merge of PR #608 lanes).
- **Sibling stacked PR coordination**: Branch `refactor/relocate-native-extensions-and-pyprojects` relocates the 16 companion PyO3 extensions and `.pyi` stubs into `vertebra.<pkg>._native` and modernizes all 18 `pyproject.toml` files. No chapter in this spec modifies companion `module-name` paths, `.pyi` locations, or maturin exclusion rules; rebase atop that PR before implementing `ch02`, `ch03`, or `ch05`.
- **Empirical baseline gate**: `ch01` records reproducible release-mode (`make build`) Criterion, `make bench-micro`, `tools.benchmarks.adapters.{sql,cache,storage}`, and `.venv-ft` (`3.14t`/`3.15t`) numbers before optimization chapters alter hot paths.

### 1.3 Code Analysis & Interface Summary

| Subsystem | Key Files Examined (`path::Symbol`) | Public Interface & Dependency Category | Affected Docs / OKF Chapters |
|---|---|---|---|
| Rust Core/HTTP/PyO3 | `vertebra-core/src/transport/ring_pair/{control,tiered}.rs`, `vertebra-http/src/{backpressure,jwks,response/mod}.rs`, `vertebra-py/src/{headers,broker,db/arrow_py,asgi/scope,wsgi/environ,queue_ring}.rs` | In-process Rust + PyO3 FFI boundary (`_vertebra`) | `architecture/{ipc,http,worker}/*`, `gotchas/pyo3-and-python-runtime.md` |
| Rust DB/RESP/Storage/Bundler | `vertebra-db/src/{py_async,py_cursor,wire_encode,arrow_shm,py_errors}.rs`, `vertebra-resp/src/client.rs`, `vertebra-storage/src/oci.rs`, `vertebra-bundler/src/{linker/mod,ssr}.rs`, 12 SQL crates | PyO3 companion extensions + internal `vertebra-db`/`vertebra-resp` rlibs | `domains/data/*`, `domains/storage/*`, `architecture/frontend/*` |
| Python Core/Server/Pipeline | `framework/params/request.py::RequestParams`, `server/responses/coercion.py`, `utils/serializers/_json.py`, `framework/di/_context.py::DIContext`, `server/worker/runner.py::Worker` | Public framework decorators, request/response, DI, worker runtime | `domains/framework/routing-and-app.md`, `domains/server/*`, `patterns/python/*` |
| SQLSpec & Python DB | `extensions/sqlspec/driver/{config,base,contexts,projection}.py`, `extensions/sqlspec/{native,leases,reconcile,statement,storage,provider/arrow}.py`, `db/adapters/*/driver.py`, `db/{rls,registry,cloud/_common}.py` | Public SQLSpec configs/drivers/plugins + 15 DB adapters | `domains/extensions/sqlspec-alchemy-and-dialects.md`, `domains/extensions/sqlspec-limitations.md`, `domains/data/*` |
| Non-SQLSpec Extensions, CLI & Build | `extensions/{litestar,fastapi,starlette,flask,django,web,alchemy,broker,sqlalchemy,grpc,apex}/`, `cli/plugin_registry.py`, `build/{_vite,_orchestrator,spa,packaging/onefile}.py` | Public framework plugins, 48 SQLAlchemy dialects, `vtb` CLI | `domains/extensions/*`, `domains/framework/cli.md`, `domains/frontend/*` |
| Subdomains, Storage, Cache, Embeddings | `framework/{queues,security,auth,frontend,email}/`, `storage/`, `cache/`, `embeddings/`, `testing/` | In-process runtime libraries + external store/HTTP boundaries | `domains/framework/*`, `domains/storage/*`, `domains/agent/embeddings-and-vectors.md` |
| Agent, MCP, WASM & TypeScript | `agent/{mcp,workflow,a2a,acp,bridges,sessions,aistudio,live,bots}/`, `wasm/__init__.py::WASMPluginHost`, `src/ts/vertebra-client/src/{webmcp,wasm,arrow,client/client,internal/sse_events,internal/query_cache,react,vue,svelte,angular}.ts` | Public MCP/A2A/ACP/WASM servers & `@vertebra/client` ESM exports | `domains/agent/*`, `domains/frontend/{wasm,bundler-and-client-sdk,typescript-client-limitations}.md` |

### 1.4 Relevant OKF Knowledge Chapters & Skills

- Knowledge: `knowledge/workflow.md`, `knowledge/patterns/python/hot-path-and-async-dispatch.md`, `knowledge/patterns/rust/ffi-and-gil-discipline.md`, `knowledge/patterns/rust/lock-free-shm-and-sharding.md`, `knowledge/testing/benchmarks-and-free-threaded.md`, `knowledge/decisions/adr-010-direct-db-to-http-data-plane.md`, `knowledge/decisions/adr-011-route-scoped-sqlspec-plugin.md`.
- Domain skills: `runtime-ipc`, `http-ingress`, `pyo3-bridge`, `python-framework`, `typescript-client`, `review-performance`.

## 2. Requirements, Concrete Contracts & Architecture

### Requirements

- **R1 — Reproducible Baselines & P0 Safety/Security/3.14t Hardening (`ch01`)**: Capture release (`make build`) and `.venv-ft` benchmark baselines; fix every P0 Rust UB/data race/GC leak/deadlock (`control.rs` SPSC control-ring mutex/single-consumer, `broker.rs::stable_hash64` PEP 3118 `PyBuffer`, `AsgiScope`/`WsgiEnviron`/`SpanBuffer` `__traverse__`/`__clear__`, `backpressure.rs` `Drop` guard, `ShmMutex` lost-wake + release before spill I/O, `SSRPool` GIL detach + full cache key equality, `VectorCache` atomic reads, `CacheLine` aarch64 unification, `run_sync_with_completion_queue` -> `block_on_db`, `LeaseBroker` + 12-crate Arrow `EPERM` in-process `ShmRegion::create_in_process` fallback, 23 `frozen` `#[pyclass]` structs), P0 Python bugs (`encode_json_bytes_with_encoders` thread-local encoder, `Worker.handle_sigterm` lock-free flag, `LameDuckController` async-aware refcount, PG shared-driver `ContextVar` tx/tenant state, `AsyncTenantConnectionScope` `shield_cleanup`, `DatabaseRegistry` lock order + `WeakKeyDictionary` loop map, `AlchemyPlugin` `finally` cleanup, Django Oracle `fetch == 0`, `_SyncRespBackend` `-2` TTL, Vite/SSR pipe drain, MCP `ToolCallOutput(isError=True)` + `outputSchema` rollback, `OAuthProxy` refresh-token order), and P0 security issues (Mailgun MIME header sanitization, path containment in `cli/ai/models.py`/`aistudio/exporter.py`/`mcp/openapi.py`, `address_policy="public"` in `bridges/a2a.py`/`acp/service.py`).
- **R2 — Rust Core, HTTP & PyO3 Hot-Path Acceleration (`ch02`)**: Deliver >=20% gains on SHM rings, `SharedCache`, `VectorCache`, parameterized 3.14t routes, Arrow `to_pylist`/`to_structs` (3–8x), `arrow_wire.rs`, JWKS verification, and async FFI bridge (`py_async.rs`), plus `-5,400` to `-7,750` prod LOC reduction across `vertebra-{core,http,py}`.
- **R3 — Rust DB, RESP3, Storage & Bundler Acceleration + R1–R4 Debloat (`ch03`)**: Deliver ABA-safe `StructHydrationPlan` cache + opt-in `list_names` `PyList` column names, monomorphized `wire_encode.rs`, hoisted `WireQuery` across 8 Rust SQL crates + DataFusion via `arrow_wire.rs`, `GenericBrokerEngine<D: BrokerDialect>` + cursor macros (R1–R4 `-6,750` to `-9,300` prod LOC), `Arc<ClusterTopology>` + L1 pool-drain fix + shared `_redis`/`_valkey` PyO3 layer (`-1,950` to `-2,900` prod LOC), cached RSA `SigningKey` in `vertebra-storage`, single-pass Oxc + `oxc_ast_visit` in `vertebra-bundler` (`-1,550` to `-1,950` prod LOC), `vertebra-mongodb` dedup (`-850` to `-1,200` prod LOC), persistent Oracle dialer cache, and `[profile.dev.package.libduckdb-sys] opt-level = 3`.
- **R4 — Python Core Server & Request Pipeline Acceleration (`ch04`)**: Eliminate per-request `get_type_hints()`, fix `StructMeta` cache bypass in `coercion.py` with lock-free `dict`, bind thread-local JSON encoder directly, split observation-only `before_send` hooks so `TelemetryPlugin`/`ZPagesPlugin` preserve native fastpaths, replace request-scoped `_ProviderCell` with plain `dict`, add `batch.has_reserved()` + lazy WS headers, trim `utils/concurrency` lock/syscall overhead, cache `ProcedureRouter` bindings, and trim `-5,670` to `-6,730` LOC.
- **R5 — SQLSpec & Python DB Layer Overhaul (`ch05`)**: Remove pass-through `provide_replica_*` on `Sync/AsyncAdapterConfig` restoring zero-middleware inline dispatch, add guarded `_stmt_cache` fast path to all SQLSpec projections/wire methods, fuse 12-engine `provide_session()` (`6.6 us` -> `~2 us`), broaden `_enable_raw_select_executor` and guarded `_execute_many_hit_executor`, fix `leases.py`/`statement.py`/`reconcile.py`/`storage.py`/`provider/arrow.py`, execute all 8 SQLSpec debloat streams (`-8,520` to `-11,100` LOC + delete 10 stale `__pycache__` dirs), stop PG OTel SQL-string mutation cache busting, wire `select(schema_type=T)` to native `fetch_structs`, cache Cloud SQL/AlloyDB `SSLContext` + AWS SigV4 credentials, and reduce Python `db/` by `-10,570` to `-13,370` LOC.
- **R6 — Non-SQLSpec Extensions, Lazy CLI & Build Pipeline (`ch06`)**: Optimize Litestar/FastAPI/Starlette/Flask/Django fastpaths, migrate `AlchemyPlugin` to ADR-011 route-scoped teardown + cached sessionmaker, add L1 statement cache & single-lock checkout in `broker/transport.py`, optimize `sqlalchemy/{store,types,pool}.py`, eliminate 2-task unary gRPC wrapper, fix APEX `OrderedDict` copy/race, consolidate cross-framework & dialect duplication (`-8,100` to `-10,600` net LOC), make `vtb` CLI lazy (3–10x faster startup without importing user app on non-launch commands), fix `OnefileBuilder` full-file reads/double-tar and `export_static_spa` subprocess fan-out (`-2,620` to `-3,415` LOC).
- **R7 — Subdomains, Storage, Cache, Embeddings & Testing Runtime (`ch07`)**: Optimize `queues` (single-pass SHM dequeue 5–50x, 1-RTT RESP dequeue, throttled `CronScheduler`, batched runner heartbeats, cached task DI), `security` (precomputed `SecurityRuntimePlan`, lock-free/per-key stores, `kid` dict, cached AESGCM/CSP), `auth` (cached Apple JWKS, single-RTT local Bearer, indexed memory stores), `frontend` (cached Inertia manifest hash & `AssetManifest`, pooled SSR), `email` (`AsyncHttpClient` pooling + concurrent `send_batch`), `cache` (lock-free L1 reads, pipelined async `get_many`), `storage` (linear buffer concat), `embeddings` (zero-copy cache hits, 3.14t micro-batching), `testing` (single radix lookup, cached WS router), plus `-6,630` to `-7,500` LOC cleanup.
- **R8 — Agent, MCP, WASM, TypeScript & Release Verification Gate (`ch08`)**: Optimize `workflow` (`latest_by_node` index +30–60%), `core/{guards,schema,identity,sse*}`, `acp` (fix `KVACPSessionIndex` O(N) lock reads, lazy proxy rewrite), `live/gemini.py` (lazy audio frame parse), `agent/sessions/sql.py` (1-query `load_state`), `mcp` (skip double JSON decode, skip lazy-SSE when unused, cache middleware/DI, fix `streams.py`/`lifecycle.py`/`subscriptions.py`/`proxy.py`/`oauth_proxy`/`openapi`/`skills`/`mrtr`/`transforms`), `wasm` (shared `Engine` + `InstancePre` ~1.8x, core `owned-v1` ABI parity, generic `return_type` & `table_elements` fixes), `@vertebra/client` (direct `./agent/mcp` import cutting ~75 KB from `dist/webmcp.js`, `indexOf` SSE parser, `QueryCache` WeakSet fix, `wasm.ts`/`arrow.ts`/`acp`/`vite`/`react`/`angular`/`apex` fixes, shared Vue/Svelte/Angular controllers `-30–36%` locally), `-4,255` to `-5,700` LOC total, and verify final release (`make build`) + `.venv-ft` benchmark improvements against `ch01` baseline.

### Shared Contracts & Interfaces

- **Rust `GenericBrokerEngine<D: BrokerDialect>`** (`src/rs/vertebra-db/src/broker_state.rs`): Single pinned-slot state machine parameterized by dialect trait (`acquire_native`, `execute_pinned`, `reset_connection`, `cancel_handle`) replacing 8 duplicated `broker.rs`/`lib.rs` implementations.
- **Rust `ShmRegion::create_in_process` `EPERM` fallback**: Uniform `EPERM`/`EACCES` in-process anonymous memory fallback (`MAP_PRIVATE | MAP_ANONYMOUS` on Unix; `windows::create_windows_region` on Windows) across `LeaseBroker` (`vertebra-core`/`vertebra-py`) and `allocate_shm_region` / `write_batches_to_shm_ipc` (`vertebra-db/src/arrow_shm.rs`) consumed by all 12 Arrow-emitting DB crates (reserving `ArrowResultPayload::Inline` strictly for explicit below-threshold paths).
- **Rust `PyList` opt-in `list_names` + ABA-safe `StructHydrationPlan` cache** (`vertebra-db/src/py_cursor.rs`): Exposes opt-in `list_names` returning `PyList` directly (matching upstream mypyc `SQLResult.create_cached_select`) while preserving `tuple[str, ...]` on default `fetch_rows`, and caches hydration plans keyed by weakref-guarded type identity plus exact column-name slice equality.
- **Python `BaseSyncDriver` / `BaseAsyncDriver` closed-session guard** (`extensions/sqlspec/driver/base.py`): Pre-bound native projection callables clear in `_mark_closed()` and verify `self.connection is self._bound_connection` before invoking Rust.
- **Python `before_send` observation flag** (`server/dispatch/exceptions.py`, `worker/runtime.py`): Hooks marked observation-only run without disabling `drive_native_batch` or batched `submit_batch_raw`.
- **Caller -> Interface -> Collaborator**:
  - `SQLSpecPlugin` -> `Sync/AsyncAdapterConfig.supports_read_routing` -> `server/dispatch/batch.py` zero-middleware inline gate.
  - `RequestParams._decode_body` -> precomputed multipart/codec plan -> `Request.decode_msgspec` (`vertebra._vertebra`).
  - `PostgreSQLDriver.select(schema_type=T)` -> native `fetch_structs` -> `vertebra_db::py_cursor::StructHydrationPlan`.
  - `MCPServer` tool execution -> `DIContext` (`request_ctx.response_status = 500` on `isError=True` / `outputSchema` failure) -> `SQLSpecPlugin` `_ActiveSessionHandle` rollback.
  - `@vertebra/client/webmcp` -> direct `./agent/mcp` module -> `tsup` tree-shaken `dist/webmcp.js`.

### Non-Goals / Out-of-Scope

- **Zero breaking API changes**: Do not remove public classes, rename public exports, drop `Sync*`/`Async*` method signatures, weaken mypy/pyright/stubtest strictness, or break wheel isolation boundaries.
- **No companion extension relocation**: Companion `.so`/`.pyi` relocation and `pyproject.toml` modernization remain owned by sibling PR `refactor/relocate-native-extensions-and-pyprojects`.
- **No test-suite infrastructure overhaul**: Cargo `71 -> 17` binary merging, `pytest -n auto` isolation, 22 Docker plugin moves, and polyglot coverage gates belong exclusively to separate spec `polyglot-test-suite-overhaul`.

### Failure Modes / Invariants

- **Closed-session safety**: Projection fast paths and `_execute_many_hit_executor` must reject `_CLOSED_CONNECTION` (identity check) and verify hook identity so custom subclass overrides are never silently bypassed.
- **Free-threaded `3.14t`/`3.15t` safety**: Zero non-frozen thread-shared `#[pyclass]` mutations, zero unlocked `OrderedDict` C-linked-list mutations, zero shared `msgspec.json.Encoder` instances, zero cross-loop `asyncio.Lock` sharing.
- **Cancellation safety**: All RLS tenant resets, DB-API rollbacks, backpressure counters, and remote terminal/session releases must survive `CancelledError` via `shield_cleanup` or Rust `Drop` guards.
- **Benchmark discipline**: Every optimization chapter compares against `ch01`'s same-host release (`make build`) baseline and verifies zero regressions via `make bench-check BASELINE=pre-perf-20261219`, `make bench-micro`, and `uv run --no-sync --group bench python -m tools.benchmarks.adapters.{sql,storage}` `capture` + `compare --candidate <post-json> --baseline tools/benchmarks/baselines/pre-perf-20261219/<file>.json` (plus conditional `tools.benchmarks.adapters.cache` when `REDIS_URL`/`VALKEY_URL` is configured).

### Acceptance Scenarios

1. Release-mode `make bench`, `make bench-micro`, `make rs-bench`, and `tools.benchmarks.adapters.{sql,cache,storage}` demonstrate >=20% gains across targeted hot paths (HTTP/SHM, JSON/Struct/DI, SQLSpec, Arrow, RESP3, Bundler, Queues, CLI import) with zero regressions.
2. `.venv-ft` (`3.14t`/`3.15t`) passes `test_freethreaded_gil.py`, `test_hotpath_dispatch_and_freethreaded.py`, and multi-thread contention tests across `SharedQueue`, `Bundler`, `WASMPluginHost`, `SharedCache`, `encode_json_bytes_with_encoders`, `MCPAuthPolicy`, and `DatabaseRegistry` with `sys._is_gil_enabled() is False`.
3. Restricted-SHM (`EPERM`) environments run `LeaseBroker`, `DuckDBSyncConfig(database=":memory:")`, and 5,000-row / `threshold_rows == 0` Arrow queries cleanly via `ShmRegion::create_in_process` (and `provider/arrow.py` inline fallback on Python-side SHM permission errors).
4. `make lint-all`, `make rs-test`, `make py-test`, `make ts-test`, `core-wheel-check`, `server-wheel-check`, and `flow okf validate --strict --json` exit 0.

### Alternatives Considered

1. **Four separate specs (SQLSpec, Rust DB, WASM/MCP/TS, Core/Extensions)**: Rejected because cross-layer FFI contracts (`PyList` column names, `batch.has_reserved()`, `EPERM` fallbacks, `block_on_db`) span chapters and benefit from one shared benchmark baseline and single DAG.
2. **Folding Polyglot Test Suite Overhaul into this spec**: Rejected because rewriting ~120k test LOC blurs performance diffs and slows review/bisection.

## 3. Documentation & OKF Knowledge Plan

Tracking `[0/31 files documented]` (every chapter-listed OKF knowledge file is owned and synchronized in present tense by `ch08:t09` or `ch08:t10` after `ch01`–`ch08:t08` converge):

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
- [ ] `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md` (`ch08:t10`) — Record post-optimization release (`make build`) and free-threaded `.venv-ft` benchmark verification workflow, `pre-perf-20261219` baseline comparison commands, and frozen pyclass inventory.

## 4. Requirement-to-Task Traceability Matrix

| Req | Owning Chapter | Verification Strategy |
|---|---|---|
| R1 | `ch01-baseline-and-p0-safety` | `regression_tdd` + `.venv-ft` contention + release baseline capture (`pre-perf-20261219`) |
| R2 | `ch02-rust-ipc-http-pyo3` | `behavior_tdd` + Criterion `make rs-bench` (`make bench-check BASELINE=pre-perf-20261219`) |
| R3 | `ch03-rust-db-resp-storage-bundler` | `behavior_tdd` + Criterion `postgres_native`/`put_checksum`/`ssr_render` |
| R4 | `ch04-python-core-server-pipeline` | `behavior_tdd` + `make bench-micro` |
| R5 | `ch05-sqlspec-and-python-db` | `behavior_tdd` + `--group bench` `tools.benchmarks.adapters.sql` `capture` + `compare --candidate <post-json> --baseline tools/benchmarks/baselines/pre-perf-20261219/<file>.json` |
| R6 | `ch06-python-extensions-cli-build` | `behavior_tdd` + `make bench-micro` (import probes) |
| R7 | `ch07-subdomains-storage-cache-embeddings` | `behavior_tdd` + `--group bench` `tools.benchmarks.adapters.storage` (and conditional `tools.benchmarks.adapters.cache`) `capture` + `compare --candidate <post-json> --baseline tools/benchmarks/baselines/pre-perf-20261219/<file>.json` |
| R8 | `ch08-agent-mcp-wasm-typescript` | `integration_acceptance` + `make bench-check BASELINE=pre-perf-20261219` + `make bench` + `make bench-ft` + `make ts-test` |

## 5. Implementation Plan

- [x] [07444dad] `ch01-baseline-and-p0-safety` — Capture release & 3.14t baselines and fix all P0 Rust UB/leaks/deadlocks, Python 3.14t/RLS/deadlocks, and security flaws (`chapters/ch01-baseline-and-p0-safety/spec.md`)
- [~] `ch02-rust-ipc-http-pyo3` — Optimize and trim `vertebra-core`, `vertebra-http`, and `vertebra-py` hot paths (`chapters/ch02-rust-ipc-http-pyo3/spec.md`)
- [~] `ch03-rust-db-resp-storage-bundler` — Optimize and consolidate `vertebra-db` R1–R4, `vertebra-resp`/`redis`/`valkey`, `vertebra-storage`, `vertebra-bundler`, `vertebra-mongodb`, and `vertebra-oracle` (`chapters/ch03-rust-db-resp-storage-bundler/spec.md`)
- [~] `ch04-python-core-server-pipeline` — Optimize and trim Python core server, params, coercion, serializers, DI, telemetry, concurrency, and procedures (`chapters/ch04-python-core-server-pipeline/spec.md`)
- [ ] `ch05-sqlspec-and-python-db` — Execute SQLSpec hot-path optimizations + 8-stream debloat and Python `db/` layer optimizations + cleanup (`chapters/ch05-sqlspec-and-python-db/spec.md`)
- [~] `ch06-python-extensions-cli-build` — Optimize and consolidate non-SQLSpec extensions, lazy `vtb` CLI startup, and `build/` packaging (`chapters/ch06-python-extensions-cli-build/spec.md`)
- [ ] `ch07-subdomains-storage-cache-embeddings` — Optimize and trim queues, security, auth, frontend, email, cache, storage, embeddings, and testing (`chapters/ch07-subdomains-storage-cache-embeddings/spec.md`)
- [ ] `ch08-agent-mcp-wasm-typescript` — Optimize and harden agent, MCP, WASM, and `@vertebra/client` + run final release/3.14t benchmark verification (`chapters/ch08-agent-mcp-wasm-typescript/spec.md`)

### Chapter Recovery Checkpoints (`< 60s` Fast Chapter Gate)

Each chapter validates with scoped commands under 60 seconds:
- Rust chapters (`ch01`–`ch03`): `cargo clippy -p <crate> --all-targets -- -D warnings && cargo test -p <crate> --lib` (plus targeted Python smoke test after `make dev-ext EXT=<ext>`).
- Python chapters (`ch04`–`ch08`): `uv run --no-sync ruff check <files> && uv run --no-sync mypy <files> && uv run --no-sync pytest <targeted_tests> -q --tb=short`.
- TypeScript (`ch08`): `cd src/ts/vertebra-client && bun run lint && bun run typecheck && bun run test`.

## 6. Current State & Remaining Plan Snapshot

- **State**: `active` (`status: stable`, `plan_revision: 3`, `plan_commit: f9db7db3`, `last_verified_checkpoint: e9935926`, `last_reviewed_chapter: ch01-baseline-and-p0-safety`, `last_reviewed_commit: 07444dad`).
- **Completed chapters & tasks**: `1/8` chapters closed (`ch01-baseline-and-p0-safety` 8/8); `27/79` tasks completed (`ch01` 8/8, `ch02` 8/10, `ch03` 6/9, `ch04` 5/7); `4` tasks in progress (`ch02:t05`, `ch03:t04`, `ch03:t06`, `ch06:t09`); rebased cleanly onto archived `feat/polyglot-test-suite-overhaul` (`d5489785`).
- **Next step**: Finish `ch02` (`t05`, `t06`) and `ch03` (`t04`, `t05`, `t06`), rebuild extensions and close both chapters, finish `ch04` (`t01`, `t06`), and proceed through `ch05`–`ch08`.

[^repo-audit]: `research/repo-wide-performance-and-debloat_20261219.md`
[^sqlspec-audit]: `research/sqlspec-perf-debloat-and-polyglot-surfaces_20261219.md`
[^rs-control]: `src/rs/vertebra-core/src/transport/ring_pair/control.rs`
[^rs-tiered]: `src/rs/vertebra-core/src/transport/ring_pair/tiered.rs`
[^rs-http-bp]: `src/rs/vertebra-http/src/backpressure.rs`
[^rs-py-headers]: `src/rs/vertebra-py/src/headers.rs`
[^rs-py-arrow]: `src/rs/vertebra-py/src/db/arrow_py.rs`
[^rs-db-async]: `src/rs/vertebra-db/src/py_async.rs::run_sync_with_completion_queue`
[^rs-resp-client]: `src/rs/vertebra-resp/src/client.rs`
[^rs-bundler-linker]: `src/rs/vertebra-bundler/src/linker/mod.rs`
[^py-params-req]: `src/py/vertebra/framework/params/request.py::RequestParams`
[^py-coercion]: `src/py/vertebra/server/responses/coercion.py`
[^py-sqlspec-cfg]: `src/py/vertebra/extensions/sqlspec/driver/config.py::SyncAdapterConfig`
[^py-sqlspec-base]: `src/py/vertebra/extensions/sqlspec/driver/base.py::BaseSyncDriver`
[^py-pg-driver]: `src/py/vertebra/db/adapters/postgres/driver.py`
[^py-cli-reg]: `src/py/vertebra/cli/plugin_registry.py::VertebraExtensionGroup`
[^py-queues-core]: `src/py/vertebra/framework/queues/backends/core.py::SharedQueueBackend`
[^py-mcp-tools]: `src/py/vertebra/agent/mcp/_core/tools.py`
[^py-wasm]: `src/py/vertebra/wasm/__init__.py::WASMPluginHost`
[^ts-webmcp]: `src/ts/vertebra-client/src/webmcp.ts`
