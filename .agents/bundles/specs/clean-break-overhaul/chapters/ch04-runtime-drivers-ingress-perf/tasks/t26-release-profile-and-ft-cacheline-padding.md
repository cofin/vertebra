---
type: Task
id: "ch04:t26"
chapter_id: ch04-runtime-drivers-ingress-perf
title: "Free-threaded CacheLine dispatcher shard padding and release profile lock"
description: "Wrap ShmDispatcher::correlation_shards and BridgeCorrelation::shards in vertebra_core::layout::CacheLine preserving InFlightRequests::new capacities, verify multi-threaded shard contention, and lock [profile.release] to PERF-09 (lto = true, codegen-units = 1) unless thin-LTO shows <= 1% regression with a confirmed build-time win."
worksheet_format: full
status: stable
state: completed
priority: P1
verification_strategy: integration_acceptance
depends_on:
  - "ch04:t03"
  - "ch04:t05"
  - "ch04:t07"
  - "ch04:t08"
  - "ch04:t09"
  - "ch04:t11"
  - "ch04:t12"
  - "ch04:t13"
  - "ch04:t23"
  - "ch04:t25"
read_set:
  - "src/rs/Cargo.toml:120-133"
  - "src/rs/vertebra-core/src/layout.rs:1-32"
  - "src/rs/vertebra-http/src/dispatcher/shm.rs:125-188"
  - "src/rs/vertebra-http/src/dispatcher/bridge.rs:14-65"
  - "src/rs/vertebra-http/src/dispatcher/correlation.rs:70-92"
  - "src/rs/vertebra-http/src/dispatcher/tests.rs:1-80"
files:
  - src/rs/Cargo.toml
  - src/rs/vertebra-http/src/dispatcher/shm.rs
  - src/rs/vertebra-http/src/dispatcher/bridge.rs
tests:
  - src/rs/vertebra-http/src/dispatcher/tests.rs
estimated_loc: 130
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: db34cabc
sources:
  - id: workspace-cargo
    resource: "repo:src/rs/Cargo.toml"
    title: "Rust workspace release profile"
  - id: core-layout
    resource: "repo:src/rs/vertebra-core/src/layout.rs::CacheLine"
    title: "Cache-line alignment wrapper"
  - id: http-shm-disp
    resource: "repo:src/rs/vertebra-http/src/dispatcher/shm.rs::ShmDispatcher"
    title: "SHM dispatcher correlation shard table"
  - id: http-bridge-disp
    resource: "repo:src/rs/vertebra-http/src/dispatcher/bridge.rs::BridgeCorrelation"
    title: "In-process bridge dispatcher correlation shard table"
tags:
  - free-threaded
  - release-profile
  - performance
---

# ch04:t26 — Free-Threaded `CacheLine` Dispatcher Shard Padding and Release Profile Lock

## Objective & Scope Boundary

Wrap `ShmDispatcher::correlation_shards` and `BridgeCorrelation::shards` in `vertebra_core::layout::CacheLine` (preserving `InFlightRequests::new(shard_capacity)` / `InFlightRequests::new(per_shard)` `max_inflight` enforcement) to eliminate false sharing across adjacent correlation shard mutexes on multi-core and free-threaded 3.14t/3.15t workloads, verified with before/after contention checks (`PERF-01`/`PERF-07`)[^core-layout][^http-shm-disp][^http-bridge-disp]. Restore and lock `[profile.release]` in `src/rs/Cargo.toml` to `PERF-09` (`lto = true`, `codegen-units = 1`, `opt-level = 3`) after all `ch04` hot-path Rust and benchmark changes (`ch04:t01`–`t25`, including `ch04:t24`'s `resolve_method` and `static_serving` benches) land, keeping `lto = true, codegen-units = 1` unless Criterion measurements prove `<= 1%` regression alongside a confirmed release build-time win[^workspace-cargo].

## Bounded Read Manifest

- `src/rs/Cargo.toml:120-133` — `[profile.release]` (`lto`, `codegen-units`, `opt-level`, `panic`).
- `src/rs/vertebra-core/src/layout.rs:1-32` — `CACHELINE_BYTES` (`64` on x86_64, `128` on aarch64) and `CacheLine<T>` (`CacheLine::new`, `Deref`/`DerefMut`).
- `src/rs/vertebra-http/src/dispatcher/shm.rs:125-188` — `ShmDispatcher` struct and `correlation_shards` initialization with `InFlightRequests::new(shard_capacity)` (note `WorkerState.in_flight` uses `vertebra_core::buffer::CacheLine`).
- `src/rs/vertebra-http/src/dispatcher/bridge.rs:14-65` — `BridgeCorrelation` struct and `shards` initialization with `InFlightRequests::new(per_shard)`.
- `src/rs/vertebra-http/src/dispatcher/correlation.rs:70-92` — `InFlightRequests::new(capacity)` (confirming no `Default` impl).
- `src/rs/vertebra-http/src/dispatcher/tests.rs:1-80` — dispatcher unit tests.

## Symbol & Signature Contracts

1. **`ShmDispatcher` (`src/rs/vertebra-http/src/dispatcher/shm.rs`)**:
   - Keep `use vertebra_core::buffer::CacheLine;` for `active_requests` and `WorkerState.in_flight` (avoiding type mismatch with `dispatcher/types.rs`), and import `vertebra_core::layout::CacheLine as LayoutCacheLine` (or qualify `vertebra_core::layout::CacheLine`).
   - Change `correlation_shards: [Mutex<InFlightRequests>; SHM_CORRELATION_SHARDS]` to `correlation_shards: [LayoutCacheLine<Mutex<InFlightRequests>>; SHM_CORRELATION_SHARDS]`.
   - Initialize preserving `max_inflight` capacity:
     ```rust
     let shard_capacity = max_inflight / SHM_CORRELATION_SHARDS;
     let correlation_shards = std::array::from_fn(|_| {
         LayoutCacheLine::new(Mutex::new(InFlightRequests::new(shard_capacity)))
     });
     ```
   - Because `vertebra_core::layout::CacheLine<T>` implements `Deref<Target = T>`, existing `.lock()` calls on `correlation_shards[idx]` continue working directly.
2. **`BridgeCorrelation` (`src/rs/vertebra-http/src/dispatcher/bridge.rs`)**:
   - Change `BridgeCorrelation::shards: [Mutex<InFlightRequests>; BRIDGE_SHARDS]` to `shards: [LayoutCacheLine<Mutex<InFlightRequests>>; BRIDGE_SHARDS]`.
   - Initialize inside `BridgeCorrelation::with_capacity_and_queue_depth` preserving `per_shard` capacity:
     ```rust
     let per_shard = (max_inflight / BRIDGE_SHARDS).max(64);
     shards: std::array::from_fn(|_| {
         LayoutCacheLine::new(Mutex::new(InFlightRequests::new(per_shard)))
     }),
     ```
3. **Alignment & contention verification (`src/rs/vertebra-http/src/dispatcher/tests.rs`)**:
   - Add compile-time/unit assertions verifying:
     - `std::mem::align_of::<vertebra_core::layout::CacheLine<Mutex<InFlightRequests>>>() >= vertebra_core::layout::CACHELINE_BYTES`
     - `std::mem::size_of::<vertebra_core::layout::CacheLine<Mutex<InFlightRequests>>>() >= vertebra_core::layout::CACHELINE_BYTES`
     - Adjacent array elements in both `ShmDispatcher::correlation_shards` and `BridgeCorrelation::shards` sit at byte offsets separated by at least `CACHELINE_BYTES`.
   - Add a barrier-synchronized multi-threaded shard contention test exercising concurrent register/resolve across shards (`TEST-04`).
   - Verify before/after shard contention and single-threaded dispatch numbers via Criterion `server_throughput` (and `make bench-ft` when a 3.14t/3.15t toolchain is present on the host, per `PERF-01`/`PERF-07`). Keep the padding only when single-threaded dispatch shows zero regression and multi-threaded contention is equal or improved.
4. **Release profile lock (`src/rs/Cargo.toml`)**:
   - Per the resolved `PERF-09` policy, set `[profile.release]` in `src/rs/Cargo.toml` to `lto = true`, `codegen-units = 1`, `opt-level = 3`.
   - Measure Criterion `server_throughput` and `static_serving` plus release build wall time for both:
     - Candidate 1 (Locked `PERF-09` default): `lto = true`, `codegen-units = 1`, `opt-level = 3`.
     - Candidate 2 (Comparison only): `lto = "thin"`, `codegen-units = 4`, `opt-level = 3`.
   - Keep `lto = true`, `codegen-units = 1` locked in `src/rs/Cargo.toml` unless Candidate 2 shows `<= 1%` regression across ALL hot-path Criterion benchmarks (`server_throughput` and `static_serving`) alongside a confirmed release build-time win. Record exact numbers for both candidates and any `make bench-ft` observations in `## Notes & Discoveries

Full LTO with one codegen unit stays enabled. With cached dependencies the server rebuilt in 48.50 s with full LTO and 16.22 s with ThinLTO and four codegen units. Direct HTTP regressed 1.70%, exceeding the 1% limit. The table shows nanoseconds, median of three alternating Criterion run medians with 15 samples, 150 ms warmup and 500 ms collection.

| Case | Full | Thin |
| --- | ---: | ---: |
| Router | 24.55 | 23.52 |
| Direct HTTP | 14525208.33 | 14772402.67 |
| Bridge | 15194486 | 15186250 |
| Adaptive | 15128000 | 15162569.67 |
| Asset fingerprint | 994.97 | 959.71 |
| Asset unchanged | 928.16 | 889.92 |
| WASM | 614645.83 | 478456.60 |
| WASM HEAD | 636.34 | 629.06 |
| Discovery | 328.74 | 320.52 |
| Discovery unchanged | 394.12 | 392.07 |
| Frontend miss | 402.12 | 389.54 |
| Isolation off miss | 210.14 | 199.75 |
| SPA | 24815.59 | 22736.42 |

Six alternating pairs measured the same correlation cycle with and without padding using ThinLTO, 30 samples, 250 ms warmup and 1.5 s collection. Single-threaded time fell from 92.146 to 89.534 ns and eight concurrent cycles from 1491.029 to 1366.897 ns. These measurements on a shared host support retaining padding. Python 3.15.2t with four threads and concurrency 32 served 15,693 hello and 19,836 JSON requests without errors in a smoke run.
