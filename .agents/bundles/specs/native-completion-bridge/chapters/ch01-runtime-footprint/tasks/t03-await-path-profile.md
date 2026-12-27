---
type: Task
id: "native-completion-bridge:ch01:t03"
chapter_id: ch01-runtime-footprint
title: "Profile await stages via bridge_stage_costs (--features pyo3)"
description: "Add an ignored release timing test inside py_async.rs compiled with --features pyo3 to measure four await stages without perf, informing ch02, ch03, and t02 decisions."
status: stable
worksheet_format: compact
state: completed
priority: P1
verification_strategy: integration_acceptance
depends_on: []
read_set:
  - "src/rs/vertebra-core/Cargo.toml:45-95"
  - "src/rs/vertebra-core/src/lib.rs:25-36"
  - "src/rs/vertebra-core/src/py_async.rs::ensure_completion_ring"
  - "src/rs/vertebra-core/src/py_async.rs::TaskAwaitable"
  - ".agents/bundles/research/custom_event_loop_20261223.md"
files:
  - src/rs/vertebra-core/Cargo.toml
  - src/rs/vertebra-core/src/py_async.rs
  - .agents/bundles/research/custom_event_loop_20261223.md
tests:
  - src/rs/vertebra-core/src/py_async.rs
estimated_loc: 105
plan_revision: 2
plan_commit: dd06fe1
state_revision: 1
claimed_by: null
claimed_at: null
commit: 5426e6d69
sources:
  - id: py-async-bridge
    resource: repo:src/rs/vertebra-core/src/py_async.rs::ensure_completion_ring
    title: "Completion ring lookup and async bridge internals"
  - id: research-dossier
    resource: repo:.agents/bundles/research/custom_event_loop_20261223.md
    title: "Custom Rust event loop vs runtime bridge research dossier"
tags:
  - benchmarks
  - profiling
  - runtime
completed_at: 2026-12-27T17:55:10Z
blocked_reason: null
---

# Profile await stages via bridge_stage_costs (--features pyo3)

## Objective & Scope Boundary
Runs first in `ch01-runtime-footprint`.
`perf` is unavailable on the dev host (`perf_event_paranoid = 2`), and `py_async` is gated on `#[cfg(feature = "pyo3")]` (`src/rs/vertebra-core/src/lib.rs:30-31`).[^py-async-bridge][^research-dossier]
Ensure standalone `-p vertebra-core --features pyo3` tests initialize Python cleanly (`pyo3 = { workspace = true, features = ["auto-initialize"] }` in `[dev-dependencies]` if needed) and add an `#[ignore]` timing test `bridge_stage_costs` inside `src/rs/vertebra-core/src/py_async.rs::tests`.

## Bounded Read Manifest
- `src/rs/vertebra-core/Cargo.toml:45-95` — `pyo3` feature and `[dev-dependencies]`.
- `src/rs/vertebra-core/src/lib.rs:25-36` — `#[cfg(feature = "pyo3")] pub mod py_async;`.
- `src/rs/vertebra-core/src/py_async.rs::ensure_completion_ring` and `::TaskAwaitable`.
- `.agents/bundles/research/custom_event_loop_20261223.md`

## Contracts & Edge Cases
- Time these four stages separately (ns per op, median of 5 rounds):
  1. `ensure_completion_ring` lookup.
  2. `create_future` + `TaskCanceller` callback + `TaskAwaitable`.
  3. Enqueue + `Notifier` notify.
  4. Ring drain + `set_result`.
- Divide each stage by loop-thread CPU per await from the Spec A release probe for 1 wheel (`storage_head_memory`) and the 3-wheel mix (`mixed_storage_sqlite_duckdb`).
- Sequential mode has one drain per await, so its share is an upper bound for `ch02`. If under 10%, `ch02` does not proceed.
- State that stage costs are measured on stdlib `asyncio` and approximate `uvloop`, `zuvloop`, and `rloop`.
- Record proceed-or-defer decisions for `t02` (lookup >= 5%), `ch02` (drain/wake >= 10%), `ch03` (allocations >= 10%), and `native-event-loop` early-exit check (loop scheduling >= 15%).

## Test Matrix
| Case | Input | Expected |
| --- | --- | --- |
| Stage timing | `cargo test --release -p vertebra-core --features pyo3 bridge_stage_costs -- --ignored --nocapture` | Executes `1 passed` (not `0 passed`) and prints median ns/op for all 4 stages |
| Threshold decisions | Stage ns divided by Spec A probe CPU/await | Clear yes/no recorded for `t02`, `ch02`, `ch03`, and custom-loop early exit |

## Verification
- With `PYO3_PYTHON` / `PYTHONPATH` / `PYTHONHOME` from `Makefile:217-236`: `cargo test --release --manifest-path src/rs/Cargo.toml -p vertebra-core --features pyo3 bridge_stage_costs -- --ignored --nocapture`
- `(cd src/rs && cargo clippy -p vertebra-core --features pyo3 --all-targets -- -D warnings)`
- `bb okf validate --strict --include-specs --workspace . --json`

## Acceptance Criteria
- [x] Command compiles `py_async.rs` and runs `bridge_stage_costs` (`1 passed`), recording all four medians and percentages in `.agents/bundles/research/custom_event_loop_20261223.md`.
- [x] Stdlib `asyncio` approximation caveat and clear proceed/defer verdicts for `t02`, `ch02`, `ch03`, and `native-event-loop` are recorded.
