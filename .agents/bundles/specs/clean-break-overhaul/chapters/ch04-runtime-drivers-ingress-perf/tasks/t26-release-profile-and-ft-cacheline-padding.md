---
type: Task
id: "ch04:t26"
chapter_id: ch04-runtime-drivers-ingress-perf
title: "Free-threaded CacheLine dispatcher shard padding and release profile lock"
description: "Wrap ShmDispatcher::correlation_shards and BridgeCorrelation::shards in vertebra_core::layout::CacheLine preserving InFlightRequests::new capacities, verify multi-threaded shard contention, and lock [profile.release] to PERF-09 (lto = true, codegen-units = 1) unless thin-LTO shows <= 1% regression with a confirmed build-time win."
worksheet_format: full
status: stable
state: pending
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
commit: null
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
   - Keep `lto = true`, `codegen-units = 1` locked in `src/rs/Cargo.toml` unless Candidate 2 shows `<= 1%` regression across ALL hot-path Criterion benchmarks (`server_throughput` and `static_serving`) alongside a confirmed release build-time win. Record exact numbers for both candidates and any `make bench-ft` observations in `## Notes & Discoveries`.

## Edge Cases & Error Semantics

- **Architecture alignment**: `CACHELINE_BYTES` is `64` on x86_64 and `128` on aarch64; tests assert against `vertebra_core::layout::CACHELINE_BYTES` rather than hardcoding `64`.
- **`max_inflight` capacity preservation**: Both `ShmDispatcher` and `BridgeCorrelation` continue passing `shard_capacity` and `per_shard` into `InFlightRequests::new(...)` so 503 backpressure shedding triggers at the exact configured limit (`HTTP-02`).
- **Memory footprint**: Wrapping 8–64 shard mutexes in `CacheLine` adds at most `~4–8 KiB` per dispatcher instance while eliminating cross-core cache-line bouncing.
- **`PERF-09` consistency**: Keeping `lto = true, codegen-units = 1` keeps `src/rs/Cargo.toml` aligned with `PERF-09` without requiring downstream spec changes; if measured numbers ever justify switching to thin-LTO under the `<= 1%` threshold, record the exact benchmark table in `## Notes & Discoveries` so `ch08` refines `product/tech-stack.md` and `PERF-09` explicitly.

## Public-Seam Test Blueprint

- Add alignment and barrier-synchronized multi-threaded contention tests in `src/rs/vertebra-http/src/dispatcher/tests.rs`.
- Run `cargo test -p vertebra-http dispatcher` and Criterion `server_throughput` + `static_serving` comparing `lto = true, codegen-units = 1` vs `lto = "thin", codegen-units = 4` (and `make bench-ft` when a free-threaded Python toolchain is installed).

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression --locked -q
cargo bench --manifest-path src/rs/Cargo.toml -p vertebra-http --bench server_throughput --bench static_serving -- --test
```

## Acceptance Criteria

- [ ] `ShmDispatcher::correlation_shards` and `BridgeCorrelation::shards` wrap `Mutex<InFlightRequests>` in `vertebra_core::layout::CacheLine` preserving `InFlightRequests::new(shard_capacity)` / `InFlightRequests::new(per_shard)`, with alignment and contention unit tests passing on the target architecture.
- [ ] `[profile.release]` in `src/rs/Cargo.toml` locks `lto = true` and `codegen-units = 1` per `PERF-09` (unless measured thin-LTO shows `<= 1%` regression across all hot-path Criterion benches with a confirmed build-time win), with exact benchmark numbers recorded in `## Notes & Discoveries`.
- [ ] All `vertebra-http` tests and Criterion `--test` checks pass cleanly.

## Notes & Discoveries

- Record Criterion `server_throughput` and `static_serving` medians, release build wall times (`lto = true, codegen-units = 1` vs `lto = "thin", codegen-units = 4`), and any free-threaded 3.14t/3.15t `make bench-ft` contention observations here upon execution so `ch08` can publish verified facts into `product/tech-stack.md` and `knowledge/testing/benchmarks-and-free-threaded.md`.
