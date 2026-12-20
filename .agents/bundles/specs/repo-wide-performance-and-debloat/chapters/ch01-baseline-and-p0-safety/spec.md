---
type: Spec
parent_flow: repo-wide-performance-and-debloat
chapter_id: ch01-baseline-and-p0-safety
title: "Chapter 01: Release/3.14t Baselines and P0 Safety Hardening"
description: "Capture reproducible release and free-threaded 3.14t/3.15t benchmark baselines, then resolve all P0 Rust UB/leaks/deadlocks, EPERM SHM fallbacks, Python concurrency/integrity bugs, and security flaws before optimization chapters."
status: stable
state: completed
planning_quality: standard
planning_degraded_reason: null
planning_status: complete
depends_on_chapters: []
replan_trigger: null
plan_revision: 3
plan_commit: f9db7db3
current_task: null
last_verified_checkpoint: c1ef0838
last_reviewed_commit: c1ef0838
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
  - by: agent:chapter-reviewer
    at: "2026-12-20T01:44:00Z"
    commit: c1ef0838
sources:
  - id: repo-audit
    resource: ../../research/repo-wide-performance-and-debloat_20261219.md
    title: "Repo-wide performance, correctness, and non-breaking debloat audit"
  - id: sqlspec-audit
    resource: ../../research/sqlspec-perf-debloat-and-polyglot-surfaces_20261219.md
    title: "SQLSpec, Rust DB, WASM, MCP, and TypeScript deep-dive audit"
  - id: rs-control
    resource: repo:src/rs/vertebra-core/src/transport/ring_pair/control.rs
    title: "SHM stream control SPSC rings drained concurrently"
  - id: rs-vector
    resource: repo:src/rs/vertebra-core/src/vector.rs
    title: "VectorCache volatile seqlock reads and writes"
  - id: rs-buffer
    resource: repo:src/rs/vertebra-core/src/buffer.rs
    title: "SHM buffer CacheLine alignment divergence on aarch64"
  - id: rs-shm
    resource: repo:src/rs/vertebra-core/src/shm.rs
    title: "ShmRegion OS shared-memory allocation primitives"
  - id: rs-http-bp
    resource: repo:src/rs/vertebra-http/src/backpressure.rs
    title: "HTTP admission control backpressure cancel-safety gap"
  - id: rs-bundler-ssr
    resource: repo:src/rs/vertebra-bundler/src/ssr.rs
    title: "QuickJS SSRPool GIL-held I/O and hash-only cache keys"
  - id: rs-py-broker
    resource: repo:src/rs/vertebra-py/src/broker.rs::stable_hash64
    title: "PyByteArray unsafe slice in stable_hash64"
  - id: rs-py-queue
    resource: repo:src/rs/vertebra-py/src/queue_ring.rs::SharedQueue
    title: "SharedQueue non-frozen pyclass and spill I/O under ShmMutex"
  - id: rs-db-async
    resource: repo:src/rs/vertebra-db/src/py_async.rs::run_sync_with_completion_queue
    title: "Sync future bridge panic deadlock"
  - id: rs-db-arrow
    resource: repo:src/rs/vertebra-db/src/arrow_shm.rs::ShmArrowStreamWriter
    title: "Arrow SHM stream writer without EPERM fallback"
  - id: py-json
    resource: repo:src/py/vertebra/utils/serializers/_json.py::encode_json_bytes_with_encoders
    title: "Shared mutable msgspec Encoder race on 3.14t"
  - id: py-runner
    resource: repo:src/py/vertebra/server/worker/runner.py::Worker
    title: "Worker signal-handler lock acquisition and LameDuck drain"
  - id: py-pg-driver
    resource: repo:src/py/vertebra/db/adapters/postgres/driver.py
    title: "Shared PostgreSQL driver mutable tx and tenant state"
  - id: py-db-rls
    resource: repo:src/py/vertebra/db/rls.py::AsyncTenantConnectionScope
    title: "Unshielded async tenant scope teardown"
  - id: py-db-registry
    resource: repo:src/py/vertebra/db/registry.py::DatabaseRegistry
    title: "DatabaseRegistry AB-BA lock order and loop id reuse"
  - id: py-alchemy
    resource: repo:src/py/vertebra/extensions/alchemy/native.py
    title: "AlchemyPlugin missing finally session cleanup"
  - id: py-mcp-tools
    resource: repo:src/py/vertebra/agent/mcp/_core/tools.py
    title: "MCP ToolCallOutput error and outputSchema DB commit leak"
  - id: py-email
    resource: repo:src/py/vertebra/framework/email/providers.py
    title: "Mailgun MIME header and multipart injection"
tags:
  - performance
  - baseline
  - safety
  - rust
  - python
  - concurrency
  - security
  - freethreaded
---

# Chapter 01: Release/3.14t Baselines and P0 Safety Hardening

<!-- truth: start -->
- **Chapter ID**: `ch01-baseline-and-p0-safety` (`parent_flow: repo-wide-performance-and-debloat`, `depends_on_chapters: []`, `plan_commit: f9db7db3`).
- **Baseline first (`ch01:t01`)**: Record release-mode (`make build`) Criterion, `make bench-micro`, embedded `tools.benchmarks.adapters.{sql,storage}` (plus conditional `cache`), and `.venv-ft` (`3.14t`/`3.15t`) baselines under `tools/benchmarks/baselines/pre-perf-20261219*` before any optimization or P0 code edits run.
- **Rust P0 safety (`t02`–`t04`)**: Eliminate SPSC control-ring multi-consumer races, `PyByteArray` UAF, `VectorCache` volatile UB, `CacheLine` aarch64 ABI divergence, 5 cyclic GC leaks (`AsgiScope`/`WsgiEnviron`/`SpanBuffer`/`AsgiProtocol`/`RsgiHttpProtocol`, including `freelist = 128` tracking via `ensure_gc_tracked`), `ShmMutex` lost-wake + lock-held spill I/O + `munmap` leak, `Backpressure` cancel wedge, `SSRPool` GIL deadlock + hash-only cache poisoning, `run_sync_with_completion_queue` panic deadlock, and `LeaseBroker`/12-crate Arrow `EPERM` crashes.
- **Free-threaded `frozen` pyclasses**: Freeze all **23** read-only or interior-mutable `#[pyclass]` structs across `vertebra-py` (11 total: `SharedQueue` + 10 others, with `LeaseBroker` owned by `t04`) and `vertebra-bundler` (12 total: `Bundler` + 11 read-only/interior-mutable). Preserve `#[pyo3(get, set)]` on the 4 mutable bundler config DTOs (`BundleEntrySpec`, `BundleConfig`, `BundleDevConfig`, `NpmInstallConfig`) so zero public setters or `build/_native.pyi` `stubtest` contracts break.
- **Python P0 integrity & security (`t05`–`t08`)**: Fix 3.14t shared JSON `Encoder`, `Worker.handle_sigterm` lock deadlock, `LameDuckController` premature async drain, PG shared-driver RLS/tx leaks, unshielded `AsyncTenantConnectionScope`, `DatabaseRegistry` AB-BA deadlock + loop `id()` reuse, `AlchemyPlugin` session leak, Django Oracle `fetch == 0`, `_SyncRespBackend` `-2` immortal L1 entry, Vite/SSR `stdout=PIPE` deadlocks, MCP `isError`/`outputSchema` SQLSpec rollback, `OAuthProxy` refresh-token burn order, Mailgun MIME injection, 3 path-traversal bugs, and 2 SSRF gaps.
- **Concurrency DAG**: `t01` runs first; `t02`, `t03`, `t04`, `t05`, `t07`, and `t08` run 6-way in parallel with strictly disjoint `files:` and `tests:`; `t06` depends on `ch01:t04` to wire `DatabaseRegistry` atop `LeaseBroker` `EPERM` fallback.
<!-- truth: end -->

## 1. Specification, Context & Provenance

This chapter locks reproducible pre-optimization performance baselines and fixes every verified P0 safety, memory-leak, deadlock, free-threaded `3.14t`/`3.15t`, and security defect across Rust and Python[^repo-audit][^sqlspec-audit]. Completing these fixes first guarantees subsequent optimization chapters (`ch02`–`ch08`) measure against a clean release baseline and pass strict free-threaded and restricted-SHM checks.

### Scope Breakdown

- **Baseline capture (`t01`)**: Build release binaries (`make build`) and save immutable JSON baseline snapshots (`tools/benchmarks/baselines/pre-perf-20261219.json` and adapter/free-threaded reports).
- **Rust core, PyO3, HTTP, Bundler & DB safety (`t02`–`t04`)**: Resolve undefined behavior, cyclic GC leaks, cancel-safety wedges, futex lost-wakes, panic deadlocks, and restricted-SHM `EPERM` crashes across disjoint Rust crates[^rs-control][^rs-vector][^rs-buffer][^rs-shm][^rs-http-bp][^rs-bundler-ssr][^rs-py-broker][^rs-py-queue][^rs-db-async][^rs-db-arrow].
- **Python concurrency, integrity & security (`t05`–`t08`)**: Resolve free-threaded encoder corruption, signal-handler deadlocks, premature async draining, cross-task RLS leakage, registry lock-order deadlocks, resource leaks, SQLSpec rollback leaks, and injection/traversal/SSRF defects[^py-json][^py-runner][^py-pg-driver][^py-db-rls][^py-db-registry][^py-alchemy][^py-mcp-tools][^py-email].

## 2. Requirements, Concrete Contracts & Architecture

### Requirements

- **C1.1 — Reproducible Release & Free-Threaded Baselines (`ch01:t01`)**: Record release-mode Criterion (`make bench-baseline`), Python microbenchmarks (`make bench-micro`), embedded SQL/SQLSpec/Storage (and optional RESP cache) adapter reports, and `.venv-ft` (`3.14t`/`3.15t`) throughput baselines in `tools/benchmarks/baselines/pre-perf-20261219*`.
- **C1.2 — Rust Core & PyO3 Memory/Concurrency Safety (`ch01:t02`)**:
  - Serialize SPSC control-ring drains (`ClosedStreamRing::drain`, `StreamCreditRing::drain`) across `vertebra-core` and `vertebra-py/src/transport/stream.rs`[^rs-control].
  - Read `PyByteArray` through PEP 3118 `PyBuffer::<u8>` in `stable_hash64` (`vertebra-py/src/broker.rs`)[^rs-py-broker].
  - Replace `read_volatile`/`write_volatile` on `f32` in `VectorCache` with `AtomicU32` bit loads/stores[^rs-vector].
  - Unify `buffer::CacheLine` with `layout::CacheLine` across `aarch64` targets[^rs-buffer].
  - Implement cyclic GC `__traverse__` and `__clear__` on `AsgiScope`, `WsgiEnviron`, `SpanBuffer`, `AsgiProtocol`, and `RsgiHttpProtocol`; expose `src/rs/vertebra-py/src/request.rs::ensure_gc_tracked` as `pub(crate)` and call it whenever `freelist = 128` cyclic-GC instances (`AsgiScope`, `WsgiEnviron`, `AsgiProtocol`, `RsgiHttpProtocol`) are instantiated or retain Python references (or remove `freelist = 128`), backed by a `> 128` reuse GC regression test.
  - Fix `ShmMutex` lost-wake, release `ShmMutex` before spill file I/O, fix `open_or_create_ring` `munmap` leak on `RingLayout::compute` failure, and mark 10 `vertebra-py` pyclasses `frozen` (`SharedQueue` + 9 others; `LeaseBroker` is frozen in `t04`)[^rs-py-queue].
- **C1.3 — Rust HTTP Admission & Bundler Safety (`ch01:t03`)**:
  - Guard `Backpressure::try_acquire` `queue_depth` with an RAII `Drop` guard so future cancellation never wedges HTTP admission in 503[^rs-http-bp].
  - Detach the GIL in `SSRPool::{py_new, py_invalidate, py_shutdown}`, key `BoundedRenderCache` by full `(component, page_json)` equality, prune stale `order` entries, and mark all 12 read-only/interior-mutable `vertebra-bundler` pyclasses `frozen` (refactoring `Bundler` dev state into `Mutex`)[^rs-bundler-ssr].
- **C1.4 — Rust DB Sync Bridge & `EPERM` SHM Fallbacks (`ch01:t04`)**:
  - Replace `run_sync_with_completion_queue` in `vertebra-db` and remove its duplicate in `vertebra-mssql` using `py.detach(|| block_on_db(fut))`[^rs-db-async].
  - Add `ShmRegion::create_in_process(size)` in `src/rs/vertebra-core/src/shm.rs` (`MAP_PRIVATE | MAP_ANONYMOUS` on Unix; delegating to `src/rs/vertebra-core/src/shm/windows.rs::create_windows_region(size)` on Windows) and fall back to it on `EPERM`/`EACCES` in `LeaseBroker::new` (marking `LeaseBroker` `frozen`)[^rs-shm].
  - Standardize Arrow `EPERM`/`EACCES` fallback in `src/rs/vertebra-db/src/arrow_shm.rs::allocate_shm_region` to fall back to `ShmRegion::create_in_process`, allowing `ShmArrowStreamWriter::create` and `write_shm_arrow_region_unregistered` to succeed zero-copy in-process across `vertebra-db` and all 12 Arrow-producing DB crates without violating `threshold_rows == 0` invariants in `src/rs/vertebra-duckdb/src/{inner,broker}.rs`[^rs-db-arrow].
- **C1.5 — Python JSON 3.14t & Worker Signal/Drain Safety (`ch01:t05`)**:
  - Store custom `msgspec.json.Encoder` caches per thread via `threading.local()` in `encode_json_bytes_with_encoders`[^py-json].
  - Make `Worker.handle_sigterm` strictly lock-free (setting a deferred drain flag processed on the worker loop) and wire `LameDuckController` with thread-safe, async-task-aware refcounting[^py-runner].
- **C1.6 — Python PostgreSQL, RLS & Registry Concurrency (`ch01:t06`)**:
  - Isolate shared PostgreSQL driver transaction/savepoint/tenant fields in per-instance `ContextVar` state containers[^py-pg-driver].
  - Wrap `AsyncTenantConnectionScope.__aexit__` reset and eviction in `shield_cleanup`[^py-db-rls].
  - Eliminate the `DatabaseRegistry` AB-BA lock deadlock (`_lock` vs `_key_locks`), replace `id(loop)` keys with `WeakKeyDictionary`, wire `EPERM` broker fallback cleanly, and default `:memory:` SQLSpec configs to `share_pool=False`[^py-db-registry].
- **C1.7 — Python Alchemy, Oracle, Cache & Subprocess Pipe Integrity (`ch01:t07`)**:
  - Verify `AlchemyPlugin` `except BaseException:` early-close/cancel cleanup and single `before_send` finalization via regression tests (with full `finally:` finalization deferred to `ch06` ADR-011 `DIContext.response_status` teardown)[^py-alchemy].
  - Fix Django Oracle `limit_offset_sql` to emit `FETCH FIRST 0 ROWS ONLY` when `fetch == 0`.
  - Treat Redis/Valkey `PTTL == -2` as a cache miss (`None`) in `_SyncRespBackend.get_with_ttl`.
  - Drain or discard `stdout`/`stderr` pipes continuously in `build/_vite.py` and `framework/frontend/ssr/__init__.py`.
- **C1.8 — MCP Rollback, OAuth Refresh Order & P0 Security (`ch01:t08`)**:
  - Validate `ToolCallOutput(isError=True)` and `outputSchema` inside `DIContext` and set `request_ctx.response_status = 500` so SQLSpec rolls back[^py-mcp-tools].
  - Authenticate OAuth clients, validate scopes, and refresh upstream tokens before consuming the refresh token in `OAuthProxy._exchange_refresh_token`.
  - Sanitize Mailgun MIME headers/filenames/content-types[^py-email], enforce strict path containment in `cli/ai/models.py`, `agent/aistudio/exporter.py`, and `agent/mcp/openapi.py`, and enforce `address_policy="public"` by default in `agent/bridges/a2a.py` and `agent/acp/service.py`.

### Shared Contracts & Interfaces

- **`ShmRegion::create_in_process(size: usize) -> Result<ShmRegion, ShmError>`** (`src/rs/vertebra-core/src/shm.rs`): Allocates page-aligned anonymous process-local memory via `MAP_PRIVATE | MAP_ANONYMOUS` on Unix (`owns_handle: false`, `owns_mapping: true`, `unlink_name: Mutex::new(None)`) and delegates Windows to `src/rs/vertebra-core/src/shm/windows.rs::create_windows_region(size)` (anonymous pagefile-backed `CreateFileMappingW(INVALID_HANDLE_VALUE, ...)` + `MapViewOfFile`, matching `ShmRegion::Drop`'s `UnmapViewOfFile` + `CloseHandle`); never touches `/dev/shm`.
- **`vertebra_db::arrow_shm::allocate_shm_region` & `is_shm_permission_error`**: Uniform `EPERM`/`EACCES` detection and `ShmRegion::create_in_process` fallback shared by `vertebra-db` and all 12 Arrow-producing database crates (`duckdb`, `sqlite`, `postgres`, `mysql`, `bigquery`, `spanner`, `databricks`, `mongodb`, `db2`, `sybase`, `mssql`, `oracle`), keeping `ShmArrowStreamWriter::create` and `write_shm_arrow_region_unregistered` zero-copy in-process and preserving `threshold_rows == 0` invariants while reserving `ArrowResultPayload::Inline` strictly for explicit inline paths.
- **`LameDuckController` async refcounting** (`src/py/vertebra/utils/lifecycle.py`): Thread-safe `acquire_request`/`release_request` plus `track_task(task)` (attaching a done callback that releases only when the coroutine finishes).
- **`_PGSessionState` `ContextVar`** (`src/py/vertebra/db/adapters/postgres/driver.py`): Per-driver-instance `ContextVar` isolating transaction, savepoint, and tenant connection fields per async task without altering public driver methods.

### Non-Goals / Out-of-Scope

- **No performance refactors in `ch01`**: Hot-path optimizations (SHM `active_tier_mask`, `PATH_PARAM_NAMES`, `StructHydrationPlan`, SQLSpec projections, Oxc linker) remain in `ch02`–`ch08`.
- **No breaking pyclass setter removal**: The 4 mutable bundler config DTOs (`BundleEntrySpec`, `BundleConfig`, `BundleDevConfig`, `NpmInstallConfig`) keep `#[pyo3(get, set)]` to preserve public mutability and `build/_native.pyi` `stubtest`.
- **No companion wheel relocation**: Preserve relocated `vertebra.*._native` module paths and maturin packaging contracts.

### Failure Modes / Invariants

- **Baseline immutability**: `t01` must complete before `t02`–`t08` edit code so `pre-perf-20261219` reflects unmodified commit `f9db7db3`.
- **Zero lock-order inversions**: `DatabaseRegistry` must always acquire `key_lock` before `self._lock`; `Worker.handle_sigterm` must never acquire any Python lock.
- **No silent rollback leaks**: Every `ToolCallOutput(isError=True)` or `outputSchema` mismatch sets `request_ctx.response_status = 500` inside `DIContext`, and every cancelled `AsyncTenantConnectionScope` runs `exit_tenant_scope` or `evict_connection` under `shield_cleanup`.
- **Strict security containment**: Any `..`, absolute path, NUL, CR/LF header injection, or private-IP DNS rebinding attempt raises a deterministic validation error or HTTP 4xx before I/O.

## 3. Documentation & OKF Knowledge Plan

Tracking `[0/4 files documented]` (applied by the owning `ch08` tasks once `ch01`–`ch08` converge):

- [ ] `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md` (`ch08:t10`) — Record `pre-perf-20261219` baseline capture procedure and free-threaded frozen pyclass inventory.
- [ ] `.agents/bundles/knowledge/gotchas/pyo3-and-python-runtime.md` (`ch08:t09`) — Reconcile cyclic-GC `freelist = 128` tracking via `ensure_gc_tracked` (or freelist removal) and the 23 frozen `#[pyclass]` invariants.
- [ ] `.agents/bundles/knowledge/domains/data/rust-driver-crate-limitations.md` (`ch08:t09`) — Retire `run_sync_with_completion_queue` panic-deadlock and `EPERM` Arrow SHM limitations.
- [ ] `.agents/bundles/knowledge/domains/agent/mcp-limitations.md` (`ch08:t09`) — Retire MCP DI rollback and OpenAPI/A2A/ACP security gaps.

## 4. Requirement-to-Task Traceability Matrix

| Req | Task ID | Owning Worksheet | Verification Strategy |
|---|---|---|---|
| C1.1 | `ch01:t01` | `tasks/t01-release-and-ft-benchmark-baselines.md` | `integration_acceptance` |
| C1.2 | `ch01:t02` | `tasks/t02-rust-core-and-py-safety-gc-shm-frozen.md` | `regression_tdd` |
| C1.3 | `ch01:t03` | `tasks/t03-rust-http-backpressure-and-bundler-safety.md` | `regression_tdd` |
| C1.4 | `ch01:t04` | `tasks/t04-rust-db-sync-bridge-and-eperm-fallbacks.md` | `regression_tdd` |
| C1.5 | `ch01:t05` | `tasks/t05-python-json-encoder-and-worker-lifecycle.md` | `regression_tdd` |
| C1.6 | `ch01:t06` | `tasks/t06-python-pg-rls-and-registry-concurrency.md` | `regression_tdd` |
| C1.7 | `ch01:t07` | `tasks/t07-python-alchemy-oracle-cache-and-pipe-fixes.md` | `regression_tdd` |
| C1.8 | `ch01:t08` | `tasks/t08-python-mcp-oauth-and-p0-security-hardening.md` | `regression_tdd` |

## 5. Implementation Plan

- [x] [2c46f46d] `ch01:t01` — Capture release (`make build`) and `.venv-ft` benchmark baselines (`tasks/t01-release-and-ft-benchmark-baselines.md`)
- [x] [b7726817] `ch01:t02` — Fix `vertebra-core` & `vertebra-py` SPSC drain, `PyByteArray`, `VectorCache`, `CacheLine`, GC hooks, `ShmMutex`, and 10 frozen pyclasses (`tasks/t02-rust-core-and-py-safety-gc-shm-frozen.md`)
- [x] [1310a8a5] `ch01:t03` — Fix `vertebra-http` backpressure cancel guard, `vertebra-bundler` `SSRPool` GIL/cache safety, and 12 frozen pyclasses (`tasks/t03-rust-http-backpressure-and-bundler-safety.md`)
- [x] [960d35db] `ch01:t04` — Replace `run_sync_with_completion_queue` with `block_on_db`, freeze `LeaseBroker`, and add in-process `EPERM` SHM fallbacks across `LeaseBroker` and all 12 Arrow DB crates (`tasks/t04-rust-db-sync-bridge-and-eperm-fallbacks.md`)
- [x] [87a3da02] `ch01:t05` — Fix thread-local JSON custom encoders, lock-free `Worker.handle_sigterm`, and async-aware `LameDuckController` (`tasks/t05-python-json-encoder-and-worker-lifecycle.md`)
- [x] [6c28ee1e] `ch01:t06` — Isolate PG driver tx/tenant `ContextVar` state, shield `AsyncTenantConnectionScope`, and fix `DatabaseRegistry` deadlock/loop leak/`EPERM` wiring (`tasks/t06-python-pg-rls-and-registry-concurrency.md`)
- [x] [7e0f1f49] `ch01:t07` — Verify `AlchemyPlugin` cleanup (ADR-011 `finally:` in `ch06`), fix Django Oracle `fetch == 0`, `_SyncRespBackend` `-2` TTL, and Vite/SSR pipe deadlocks (`tasks/t07-python-alchemy-oracle-cache-and-pipe-fixes.md`)
- [x] [84abff76] `ch01:t08` — Fix MCP `isError`/`outputSchema` SQLSpec rollback, `OAuthProxy` refresh-token burn order, and P0 MIME/path-traversal/SSRF flaws (`tasks/t08-python-mcp-oauth-and-p0-security-hardening.md`)

### Fast Chapter Check (`< 60s`)

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core -p vertebra-http -p vertebra-bundler -p vertebra-py --lib -- --quiet
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db --features arrow-shm,pyo3 --lib --test arrow_shm_stream_tests -- --quiet
uv run --no-sync ruff check src/py/vertebra/utils/serializers/_json.py src/py/vertebra/utils/lifecycle.py src/py/vertebra/server/worker/runner.py src/py/vertebra/db/adapters/postgres/driver.py src/py/vertebra/db/rls.py src/py/vertebra/db/registry.py src/py/vertebra/extensions/sqlspec/driver/config.py src/py/vertebra/extensions/alchemy/native.py src/py/vertebra/extensions/django/db/backends/oracle/base.py src/py/vertebra/cache/backends.py src/py/vertebra/build/_vite.py src/py/vertebra/framework/frontend/ssr/__init__.py src/py/vertebra/agent/mcp/_core/tools.py src/py/vertebra/agent/mcp/oauth_proxy/proxy.py src/py/vertebra/agent/mcp/openapi.py src/py/vertebra/framework/email/providers.py src/py/vertebra/cli/ai/models.py src/py/vertebra/agent/aistudio/exporter.py src/py/vertebra/agent/bridges/a2a.py src/py/vertebra/agent/acp/service.py
uv run --no-sync pytest src/py/tests/unit/test_perf_baseline_artifacts.py src/py/tests/unit/test_freethreaded_gil.py src/py/tests/unit/utils/test_serializers.py src/py/tests/unit/db/test_rls.py src/py/tests/unit/db/test_registry.py src/py/tests/unit/cache/test_cache.py src/py/tests/unit/agent/mcp/core/test_tools.py src/py/tests/unit/framework/test_email_providers.py -q --tb=short
```

## 6. Current State & Remaining Plan Snapshot

- **State**: `completed` (`status: stable`, `plan_revision: 3`, `plan_commit: f9db7db3`, `last_reviewed_commit: c1ef0838`).
- **Completed tasks**: `8/8` completed and independently reviewed (`ch01:t01` through `ch01:t08`).
- **Next step**: Proceed to `ch02-rust-ipc-http-pyo3` and `ch03-rust-db-resp-storage-bundler` (after `polyglot-test-suite-overhaul` rebase for `ch03`+).

[^repo-audit]: `../../research/repo-wide-performance-and-debloat_20261219.md`
[^sqlspec-audit]: `../../research/sqlspec-perf-debloat-and-polyglot-surfaces_20261219.md`
[^rs-control]: `src/rs/vertebra-core/src/transport/ring_pair/control.rs`
[^rs-vector]: `src/rs/vertebra-core/src/vector.rs`
[^rs-buffer]: `src/rs/vertebra-core/src/buffer.rs`
[^rs-shm]: `src/rs/vertebra-core/src/shm.rs`
[^rs-http-bp]: `src/rs/vertebra-http/src/backpressure.rs`
[^rs-bundler-ssr]: `src/rs/vertebra-bundler/src/ssr.rs`
[^rs-py-broker]: `src/rs/vertebra-py/src/broker.rs::stable_hash64`
[^rs-py-queue]: `src/rs/vertebra-py/src/queue_ring.rs::SharedQueue`
[^rs-db-async]: `src/rs/vertebra-db/src/py_async.rs::run_sync_with_completion_queue`
[^rs-db-arrow]: `src/rs/vertebra-db/src/arrow_shm.rs::ShmArrowStreamWriter`
[^py-json]: `src/py/vertebra/utils/serializers/_json.py::encode_json_bytes_with_encoders`
[^py-runner]: `src/py/vertebra/server/worker/runner.py::Worker`
[^py-pg-driver]: `src/py/vertebra/db/adapters/postgres/driver.py`
[^py-db-rls]: `src/py/vertebra/db/rls.py::AsyncTenantConnectionScope`
[^py-db-registry]: `src/py/vertebra/db/registry.py::DatabaseRegistry`
[^py-alchemy]: `src/py/vertebra/extensions/alchemy/native.py`
[^py-mcp-tools]: `src/py/vertebra/agent/mcp/_core/tools.py`
[^py-email]: `src/py/vertebra/framework/email/providers.py`
