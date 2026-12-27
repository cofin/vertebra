---
type: Spec
flow_id: native-completion-bridge
parent_flow: native-completion-bridge
chapter_id: ch01-runtime-footprint
title: "Runtime footprint and await profile"
description: "Profile await stages with --features pyo3, configure per-wheel runtimes and embedded handle sharing, sweep async-IO worker count, and conditionally cache hooked ring lookups."
status: stable
state: completed
planning_status: complete
planning_quality: standard
depends_on_chapters: []
replan_trigger: null
plan_revision: 2
plan_commit: dd06fe1
state_revision: 1
current_task: null
last_reviewed_commit: 5426e6d69
generated:
  by: agent:antigravity
  at: "2026-12-27T16:15:00Z"
created_at: "2026-12-23T23:50:03Z"
tags:
  - runtime
  - tokio
  - pyo3
sources:
  - id: py-async-bridge
    resource: repo:src/rs/vertebra-core/src/py_async.rs::PendingCompletion
    title: "Per-extension Tokio runtime and asyncio completion bridge"
  - id: research-dossier
    resource: repo:.agents/bundles/research/custom_event_loop_20261223.md
    title: "Custom Rust event loop vs runtime bridge research dossier"
---

# Runtime footprint and await profile

<!-- truth: start -->
- Ready chapter under `native-completion-bridge`. Run order: `t03` (profile with `--features pyo3`) -> `t04` (`configure_runtime`, blocking-only `worker_threads(1)`, `duckdb::__aenter__`, `vtb-http` handle sharing) -> `t01` (seeded async-IO sweep) -> `t02` (conditional lookup cache for hooked loops).[^py-async-bridge][^research-dossier]
- `t02` runs only if `t03` measures lookup >= 5% of loop-thread CPU per await; otherwise defer `t02`.
<!-- truth: end -->

## 1. Specification, Context & Provenance

This chapter covers ABI-safe work inside `vertebra-core/src/py_async.rs`, `vertebra-http/src/main.rs`, `vertebra-duckdb/src/client.rs`, and one-line `configure_runtime` calls across the 16 `cdylib` wheels that use `py_async` or `vertebra-resp`.[^py-async-bridge]

## 2. Requirements, Concrete Contracts & Architecture

- **R1 (`t03`)**: Time the four private bridge stages via `#[ignore]` `bridge_stage_costs` with `--features pyo3` and compare against the Spec A probe.
- **R2 (`t04`)**: Add `configure_runtime(RuntimeConfig)` and `set_embedded_runtime_handle(Handle)`; give blocking-only `sqlite` and `duckdb` `default_workers = 1`, switch `duckdb::__aenter__` to `ready_ok`, name `vertebra-server`'s runtime `vtb-http`, and share its handle with statically linked `vertebra-py` when `worker_threads > 1`.
- **R3 (`t01`)**: Seed `"bench-4k"`, wire `AsyncRedisDriver` in `_data_backend.py`, truncate `-o` before each run, and sweep `VERTEBRA_IO_THREADS=2,4,8,16` at `-c 64` on `vtb-data-embedded-native-1w`.
- **R4 (`t02`, conditional)**: Add a weak-ref + `closed: AtomicBool` lookup cache ONLY for loops where `install_loop_close_hook` returns `true` and ONLY if `t03` shows lookup >= 5% of loop-thread CPU per await.

### Alternatives Considered

| Interface Shape | Depth | Locality | Adapter Count | Decision |
| --- | --- | --- | --- | --- |
| `configure_runtime` before sweep + intra-binary `vtb-http` handle sharing + conditional cache | High: distinguishes blocking-only vs async-IO wheels and labels threads before sweeping | High: core logic in `py_async.rs` | Low: one line per wheel (`16` `lib.rs` files) | Chosen |
| Static global worker count for all 16 wheels | Low: wastes 16 reactor workers on `sqlite` and `duckdb` | High: one-line change | Low: zero adapter edits | Rejected |

### Non-Goals

- Cross-wheel `CompletionRingCapsule` sharing (`ch02`).
- In-place `TaskAwaitable` future protocol (`ch03`).

### Failure Modes

- Running `cargo test -p vertebra-core` without `--features pyo3` skips `py_async.rs`; prevented by explicit `--features pyo3` on all commands.
- `SHARED_RUNTIME` `OnceLock` makes live thread-name unit tests flaky inside one Cargo test process; prevented by unit-testing pure formatting in Rust and asserting live OS thread names in a fresh Python subprocess.

## 3. Documentation & OKF Knowledge Plan

- Document `VERTEBRA_IO_THREADS` per-wheel scope in `docs/getting-started/configuration.md` (`t01`), and record stage profile plus runtime profiles in `platform-and-lifecycle.md` and `custom_event_loop_20261223.md` (`t03`, `t04`).

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task | Verification |
| --- | --- | --- |
| R1 | `native-completion-bridge:ch01:t03` | `cargo test --release -p vertebra-core --features pyo3 bridge_stage_costs -- --ignored --nocapture` |
| R2 | `native-completion-bridge:ch01:t04` | Pure format unit test + fresh subprocess `vtb-sqlite` check |
| R3 | `native-completion-bridge:ch01:t01` | Saved sweep JSONL under `tools/benchmarks/baselines/` |
| R4 | `native-completion-bridge:ch01:t02` | Deferred unless lookup >= 5% CPU; hooked close, unhooked `zuvloop`, PID eviction tests |

## 5. Implementation Plan

- [x] [5426e6d] ch01:t03 — Profile await stages via `bridge_stage_costs` (`--features pyo3`) (tasks/t03-await-path-profile.md)
- [x] [0951962] ch01:t04 — Configure per-wheel runtimes, blocking-only sizing, and embedded `vtb-http` handle sharing (tasks/t04-runtime-thread-labels.md)
- [x] [5426e6d] ch01:t01 — Tune default async-IO Tokio worker count with seeded storage and wired Redis (tasks/t01-tokio-worker-sizing.md)
- [-] ch01:t02 — Conditionally cache per-loop `CompletionRing` lookup for hooked loops (tasks/t02-tls-ring-cache.md)

## 6. Current State & Remaining Plan Snapshot

- Status: `stable` (`plan_revision: 2`, `state: completed`). `t03`, `t04`, and `t01` are completed; `t02` is deferred because lookup measured 0.4% to 0.9% of sequential await CPU (below 5%).
