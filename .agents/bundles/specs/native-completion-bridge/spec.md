---
type: Spec
kind: Spec
parent_prd: native-async-runtime
flow_id: native-completion-bridge
title: "Native completion bridge"
description: "Profile await stages with --features pyo3, configure per-wheel Tokio runtimes and embedded handle sharing, sweep async-IO workers, conditionally cache hooked ring lookups, and check shared CompletionRingCapsule and in-place TaskAwaitable future protocol on profile data."
status: stable
state: active
has_chapters: true
chapters:
  - ch01-runtime-footprint
  - ch02-shared-completion-ring
  - ch03-native-future
current_chapter: ch02-shared-completion-ring
current_task: native-completion-bridge:ch02:t01
planning_quality: standard
planning_degraded_reason: null
plan_revision: 2
plan_commit: dd06fe1
state_revision: 1
last_reviewed_commit: null
generated:
  by: agent:antigravity
  at: "2026-12-27T16:15:00Z"
created_at: "2026-12-23T23:50:03Z"
tags:
  - runtime
  - tokio
  - pyo3
  - capsule
  - completion-ring
sources:
  - id: research-dossier
    resource: repo:.agents/bundles/research/custom_event_loop_20261223.md
    title: "Custom Rust event loop vs runtime bridge research dossier"
  - id: parent-prd
    resource: repo:.agents/bundles/specs/native-async-runtime/spec.md
    title: "Parent PRD: Native async runtime"
  - id: py-async-bridge
    resource: repo:src/rs/vertebra-core/src/py_async.rs::PendingCompletion
    title: "Per-extension Tokio runtime and asyncio completion bridge"
  - id: duckdb-client
    resource: repo:src/rs/vertebra-duckdb/src/client.rs
    title: "Blocking-only DuckDB driver and __aenter__ Tokio spawn"
  - id: broker-capsule
    resource: repo:src/rs/vertebra-db/src/broker_capsule.rs::BrokerEngineCapsule
    title: "Cross-cdylib C-ABI vtable capsule pattern"
  - id: gcp-token-capsule
    resource: repo:src/rs/vertebra-core/src/gcp_auth/capsule.rs::GcpTokenCacheCapsule
    title: "Cross-cdylib C-ABI refcounted cache capsule pattern"
  - id: adr-004
    resource: repo:.agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md
    title: "ADR-004: Optional driver wheels and shared-memory ownership"
  - id: pg-delivery
    resource: repo:src/rs/vertebra-postgres/src/async_client.rs::PendingDeliveryGuard
    title: "Postgres replication delivery lease guard"
---

# Native completion bridge

<!-- truth: start -->
- Child spec 2 of `native-async-runtime`. `ch01-runtime-footprint` runs in order `t03` (profile with `--features pyo3`) -> `t04` (`configure_runtime`, blocking-only `worker_threads(1)`, `duckdb::__aenter__` `ready_ok`, `vtb-http` naming and embedded handle sharing) -> `t01` (seeded async-IO worker sweep) -> `t02` (conditional ring lookup cache for hooked loops only).[^parent-prd][^research-dossier]
- `ch02-shared-completion-ring` and `ch03-native-future` wait on `ch01:t03` measurements.
- Separate `cdylib` wheels keep isolated Tokio runtimes under ADR-004; inside embedded `vertebra-server`, `vertebra-http` statically links `vertebra-py` as an `rlib`, so sharing `vertebra-server`'s handle inside that single binary is safe.[^adr-004][^broker-capsule][^gcp-token-capsule]
- `ch03` evolves `TaskAwaitable` in-place (keeping `_vertebra.pyi` and `storage/_native.pyi` stable for `make stubtest`) instead of introducing a breaking rename.
<!-- truth: end -->

## 1. Specification, Context & Provenance

This specification is child spec 2 under `parent_prd: native-async-runtime`.[^parent-prd]
Each of the 16 async-capable `cdylib` wheels links its own `tokio` copy and lazy `SHARED_RUNTIME` (`worker_threads` clamped 2..16, `max_blocking_threads = 512`, uniform `"vtb-core-rt"` thread names).[^py-async-bridge]

Blocking-only crates (`vertebra-sqlite`, `vertebra-duckdb`) spawn 16 idle async reactor workers each, and `duckdb::__aenter__` boots Tokio for a no-op `Ok(slf)`.[^duckdb-client] Meanwhile embedded `vertebra-server` statically links `vertebra-py` as an `rlib` and runs two Tokio runtimes in one binary.

`src/rs/vertebra-core/src/lib.rs:30-31` gates `py_async` behind `--features pyo3`, so every `vertebra-core` test and Clippy command must enable `--features pyo3`.

## 2. Requirements, Concrete Contracts & Architecture

- **R1 (Await-stage profile first, `ch01:t03`)**: Add `pyo3` (`auto-initialize`) to `vertebra-core` `[dev-dependencies]` if standalone `-p vertebra-core --features pyo3` needs it, and add `#[ignore]` timing test `bridge_stage_costs` in `src/rs/vertebra-core/src/py_async.rs`. Run with `--features pyo3` and `Makefile` Python env. Measure lookup, future/canceller/awaitable allocation, enqueue/notify, and drain/`set_result`. Divide each by loop-thread CPU per await from the Spec A release probe. If sequential drain/wake is under 10%, `ch02` does not proceed.
- **R2 (`configure_runtime`, blocking-only sizing, and embedded handle sharing, `ch01:t04`)**: Add `pub fn configure_runtime(config: RuntimeConfig)` (`label`, `default_workers`, `max_blocking_threads`) plus `pub fn set_embedded_runtime_handle(handle: Handle)` in `src/rs/vertebra-core/src/py_async.rs` (re-exported via `vertebra-db::py_async`). Give blocking-only `sqlite` and `duckdb` `default_workers = 1` (and switch `vertebra-duckdb::__aenter__` at `src/rs/vertebra-duckdb/src/client.rs:1094` to `ready_ok`). Name `vertebra-server`'s Tokio runtime `vtb-http` in `src/rs/vertebra-http/src/main.rs:701-712` and register its `Handle` for statically linked `vertebra-py` when `worker_threads > 1`. Test pure formatting in Rust and verify live `vtb-sqlite` thread names in a fresh Python subprocess.
- **R3 (Async-IO Tokio worker sweep, `ch01:t01`)**: Seed `"bench-4k"` at startup in `tools/benchmarks/apps/data_native.py` (supporting `local`/HTTP object store alongside `memory://`), wire and close `AsyncRedisDriver` in `tools/benchmarks/apps/_data_backend.py` via `VTB_BENCH_CACHE_BACKEND=redis` and `VTB_BENCH_CACHE_DSN`, remove `-o` JSONL before each run, and sweep `VERTEBRA_IO_THREADS=2,4,8,16` at `-c 64` on `vtb-data-embedded-native-1w`. Pick the smallest async-IO default within 5% of 16 on throughput and p99, and document `VERTEBRA_IO_THREADS` per-wheel scope.
- **R4 (Conditional ring lookup cache for hooked loops only, `ch01:t02`)**: Implement only if `ch01:t03` shows lookup is at least 5% of loop-thread CPU per await; otherwise defer. Return `bool` from `install_loop_close_hook`, set `ring.closed` in `CompletionDrainer::unregister` and `install_loop_close_finalizer` (outside `if let Some(lp)`), and populate the TLS cache ONLY when `install_loop_close_hook` returns `true` and `PyWeakrefReference::new` succeeds (never `?`), leaving unhooked `zuvloop`/`ReadOnlyCloseLoop` on `getattr`. Use `try_with` + `try_borrow`/`try_borrow_mut`, dropping evicted `Py<PyWeakref>` outside borrows.
- **R5 (`CompletionRingCapsule`, waits on `ch01:t03`)**: Proceed to `ch02-shared-completion-ring` only if `ch01:t03` shows >= 10% loop-thread CPU in drain/wake on a 3+-wheel workload or >= 10% prototype gain. Pin exact `_vertebra` capsule getter + `_vertebra.pyi` entry, per-loop keying, `addr_of!((*ptr).abi_version).read()`, exactly-once `run` vs `drop` ownership, atomic closed-ring `push(...) -> i32`, `run` (attached, `catch_unwind` setting `TaskPanicError`) vs `drop` (any thread, possibly detached), `is_closed_fn`, per-wheel fallback, and new ADR extending ADR-004 (`adr-012` or next free number).
- **R6 (In-place `TaskAwaitable` future protocol, waits on `ch01:t03`)**: Proceed to `ch03-native-future` only if `ch01:t03` shows >= 10% of loop-thread CPU per await in `Future`/`TaskCanceller`/`TaskAwaitable` allocations. Evolve `TaskAwaitable` in-place (preserving `_vertebra.pyi`, `storage/_native.pyi`, and `make stubtest`), implementing `done()`, `cancelled()`, `result()`, `exception()`, `add_done_callback(fn, *, context=None)`, `remove_done_callback(fn)`, `cancel(msg=None)`, `get_loop()`, and writable `_asyncio_future_blocking` (`AtomicBool`).
- **R7 (Preserved runtime invariants)**: Preserve cancel hooks, `spawn_rust_task_with_attr_and_future`, `PendingDeliveryGuard` leases, unawaited-drop cleanup, `LoopCloseHook`, Windows fallback, and Rust tests without `_vertebra`.[^py-async-bridge][^pg-delivery]

### Alternatives Considered

| Interface Shape | Depth | Locality | Adapter Count | Decision |
| --- | --- | --- | --- | --- |
| `configure_runtime` per wheel + intra-binary `vtb-http` handle sharing + conditional cache | High: separates blocking-only vs async-IO sizing while respecting ADR-004 | High: core logic in `vertebra-core/src/py_async.rs` | Low: one `configure_runtime` line per wheel (`16` `lib.rs` files) | Chosen |
| Shared `tokio::runtime::Handle` capsule across separate `cdylib` wheels | Unsound: private `tokio_thread_local!` state and unstable Rust ABI | Low: violates ADR-004 wheel isolation | High: unsafe across wheels | Rejected |
| C-ABI executor with foreign I/O polling | Low: leaf I/O sockets still require each wheel's reactor | Low: splits polling from driver futures | High: touches every async driver crate | Rejected |

### Non-Goals

- Sharing `tokio::runtime::Handle` across separately linked `cdylib` wheels.
- Modifying `BatchBridge` request wakeups (owned by `free-threaded-worker-loops`).
- Building a custom event loop (owned by `native-event-loop`).
- Renaming `TaskAwaitable` to a breaking public type.

### Failure Modes

- Omitting `--features pyo3` causes `cargo test -p vertebra-core` to execute 0 `py_async` tests; prevented by requiring `--features pyo3` in every verification step.
- Caching unhooked `zuvloop` loops serves stale rings after `loop.close()`; prevented by caching only loops where `install_loop_close_hook` returns `true`.
- Foreign wheel leaks `item_ctx` or hangs awaiting coroutine on `CompletionRingCapsule` panic/close; prevented by exactly-once `run`/`drop`, atomic closed-ring `push` rejection, and foreign-wheel `TaskPanicError` resolution.

## 3. Documentation & OKF Knowledge Plan

- `ch01:t01` documents `VERTEBRA_IO_THREADS` per-wheel scope in `docs/getting-started/configuration.md`.
- `ch01:t03` and `ch01:t04` update `.agents/bundles/research/custom_event_loop_20261223.md` and `.agents/bundles/knowledge/architecture/runtime/platform-and-lifecycle.md`.
- If `ch02` promotes, write a new ADR (`adr-012` or next free number) extending ADR-004.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Chapter / Task | Verification |
| --- | --- | --- |
| R1 | `ch01:t03` | `cargo test --release -p vertebra-core --features pyo3 bridge_stage_costs -- --ignored --nocapture` |
| R2 | `ch01:t04` | Pure thread-name unit test + fresh Python subprocess check + `vtb-http` check |
| R3 | `ch01:t01` | Seeded storage, Postgres, and wired Redis c=64 sweep JSONL |
| R4 | `ch01:t02` (conditional) | Cross-thread close, unhooked `zuvloop` bypass, PID eviction, two-loop tests |
| R5 | `ch02-shared-completion-ring` (`ch02:t01`) | Empirical check + capsule ABI tests + ADR |
| R6 | `ch03-native-future` (`ch03:t01`) | Empirical check + `TaskAwaitable` future protocol + `make stubtest` |
| R7 | All chapters | Existing `py_async` (`--features pyo3`) and Postgres delivery tests |

## 5. Implementation Plan

- [x] [5426e6d] ch01-runtime-footprint — Profile stages (`t03`), configure per-wheel runtimes and embedded handle (`t04`), sweep async-IO workers (`t01`), and conditionally cache hooked ring lookups (`t02`) (chapters/ch01-runtime-footprint/spec.md)
- [ ] ch02-shared-completion-ring — Shared `#[repr(C)]` `CompletionRingCapsule` (waits on measurements) (chapters/ch02-shared-completion-ring/spec.md)
- [ ] ch03-native-future — In-place `TaskAwaitable` full `asyncio` future protocol (waits on measurements) (chapters/ch03-native-future/spec.md)

## 6. Current State & Remaining Plan Snapshot

- Status: `stable` (`plan_revision: 2`). `ch01-runtime-footprint` is completed (`t03`, `t04`, and `t01` completed; `t02` deferred because lookup is 0.4% to 0.9% of sequential await CPU, below the 5% threshold).
- `ch02-shared-completion-ring` and `ch03-native-future` remain `empirical_dependent` and deferred on `ch01:t03` measurements (loop-thread drain 3.0% to 7.0%; allocation 1.7% to 5.8%; both below 10%).
