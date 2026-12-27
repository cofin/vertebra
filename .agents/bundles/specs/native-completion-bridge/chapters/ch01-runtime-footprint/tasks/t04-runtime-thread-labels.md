---
type: Task
id: "native-completion-bridge:ch01:t04"
chapter_id: ch01-runtime-footprint
title: "Configure per-wheel runtimes, blocking-only sizing, and embedded vtb-http handle sharing"
description: "Add configure_runtime and set_embedded_runtime_handle in vertebra-core, set blocking-only worker_threads(1) on sqlite/duckdb (plus ready_ok on duckdb::__aenter__), name vtb-http, and wire all 16 #[pymodule] crates before the t01 sweep."
status: stable
worksheet_format: compact
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "native-completion-bridge:ch01:t03"
read_set:
  - "src/rs/vertebra-core/src/py_async.rs:175-210"
  - "src/rs/vertebra-db/src/py_async.rs:1-35"
  - "src/rs/vertebra-duckdb/src/client.rs:1085-1110"
  - "src/rs/vertebra-http/src/main.rs:700-720"
  - "src/rs/vertebra-py/src/lib.rs:80-100"
files:
  - src/rs/vertebra-core/src/py_async.rs
  - src/rs/vertebra-db/src/py_async.rs
  - src/rs/vertebra-duckdb/src/client.rs
  - src/rs/vertebra-http/src/main.rs
  - src/rs/vertebra-bigquery/src/lib.rs
  - src/rs/vertebra-databricks/src/lib.rs
  - src/rs/vertebra-db2/src/lib.rs
  - src/rs/vertebra-duckdb/src/lib.rs
  - src/rs/vertebra-mongodb/src/lib.rs
  - src/rs/vertebra-mssql/src/lib.rs
  - src/rs/vertebra-mysql/src/lib.rs
  - src/rs/vertebra-oracle/src/lib.rs
  - src/rs/vertebra-postgres/src/lib.rs
  - src/rs/vertebra-py/src/lib.rs
  - src/rs/vertebra-redis/src/lib.rs
  - src/rs/vertebra-spanner/src/lib.rs
  - src/rs/vertebra-sqlite/src/lib.rs
  - src/rs/vertebra-storage/src/lib.rs
  - src/rs/vertebra-sybase/src/lib.rs
  - src/rs/vertebra-valkey/src/lib.rs
tests:
  - src/rs/vertebra-core/src/py_async.rs
  - src/py/tests/unit/test_perf_baseline_artifacts.py
estimated_loc: 115
plan_revision: 2
plan_commit: dd06fe1
state_revision: 1
claimed_by: null
claimed_at: null
commit: 0951962c6
sources:
  - id: py-async-bridge
    resource: repo:src/rs/vertebra-core/src/py_async.rs::PendingCompletion
    title: "Shared runtime initialization and thread naming"
  - id: duckdb-client
    resource: repo:src/rs/vertebra-duckdb/src/client.rs
    title: "Blocking-only DuckDB client and __aenter__ Tokio spawn"
tags:
  - runtime
  - tokio
  - observability
completed_at: 2026-12-27T18:15:56Z
blocked_reason: null
---

# Configure per-wheel runtimes, blocking-only sizing, and embedded vtb-http handle sharing

## Objective & Scope Boundary
Runs BEFORE `t01` so per-wheel threads are named and diagnosable during the `VERTEBRA_IO_THREADS` sweep and all 16 crates are edited once.[^py-async-bridge][^duckdb-client]
Replace uniform `"vtb-core-rt"` / `clamp(2, 16)` sizing with `configure_runtime(RuntimeConfig)` distinguishing blocking-only crates (`sqlite`, `duckdb` -> `default_workers = 1`) from async-IO crates. Switch `vertebra-duckdb::__aenter__` to `ready_ok`, name `vertebra-server`'s runtime `vtb-http`, and share its `Handle` with statically linked `vertebra-py` when `worker_threads > 1`.

## Bounded Read Manifest
- `src/rs/vertebra-core/src/py_async.rs:175-210` — `SHARED_RUNTIME` and `runtime_handle()`.
- `src/rs/vertebra-db/src/py_async.rs:1-35` — re-exports for the 14 database adapters.
- `src/rs/vertebra-duckdb/src/client.rs:1085-1110` — `__aenter__` currently spawning Tokio for `Ok(slf)`.
- `src/rs/vertebra-http/src/main.rs:700-720` — `build_tokio_runtime`.
- `src/rs/vertebra-py/src/lib.rs:80-100` — module init.

## Contracts & Edge Cases
- Add `pub struct RuntimeConfig { pub label: &'static str, pub default_workers: Option<usize>, pub max_blocking_threads: Option<usize> }`, `pub fn configure_runtime(config: RuntimeConfig)` (stored in `OnceLock<RuntimeConfig>`), and `pub fn set_embedded_runtime_handle(handle: Handle)` (stored in `OnceLock<Handle>`, checked by `runtime_handle()` before lazily building `SHARED_RUNTIME`).
- Re-export `pub use vertebra_core::py_async::{RuntimeConfig, configure_runtime};` from `src/rs/vertebra-db/src/py_async.rs`.
- Import path per crate: `vertebra-py` and `vertebra-storage` call `vertebra_core::py_async::configure_runtime(...)`; all 14 DB adapter crates (including `vertebra-redis` and `vertebra-valkey`) call `vertebra_db::py_async::configure_runtime(...)`. `vertebra-bundler` does not use `py_async`.
- Blocking-only crates (`sqlite`, `duckdb`) pass `default_workers: Some(1)` (still overridden by explicit `VERTEBRA_IO_THREADS`). Switch `src/rs/vertebra-duckdb/src/client.rs:1094` `__aenter__` from `spawn_rust_db_task_with_attr` to `ready_ok(py, slf.into_any())`.
- Async-IO crates pass `default_workers: None` (using the global async-IO default tuned in `t01`).
- Every label keeps `vtb-<label>` <= 15 bytes: `bigquery`, `databricks`, `db2`, `duckdb`, `mongodb`, `mssql`, `mysql`, `oracle`, `postgres`, `py`, `redis`, `spanner`, `sqlite`, `storage`, `sybase`, `valkey`.
- In `src/rs/vertebra-http/src/main.rs::build_tokio_runtime`, set `.thread_name("vtb-http")` on multi-thread runtimes, and when `config.worker_threads > 1` (embedded Python feature enabled), register `rt.handle().clone()` via `vertebra_core::py_async::set_embedded_runtime_handle` before spawning workers. Add an idempotent `Drop` guard on `EmbeddedPythonWorkers` (or join before returning `Err` at `src/rs/vertebra-http/src/main.rs:1195`) so Python threads always join before `rt` drops even on bind or startup failure.
- Do NOT write a unit test asserting `configure_runtime("sqlite")` against process-global `SHARED_RUNTIME` `OnceLock` in parallel Rust tests; unit-test a pure `format_runtime_thread_name` helper in Rust and assert live `vtb-sqlite` OS thread names in a fresh Python subprocess.

## Test Matrix
| Case | Input | Expected |
| --- | --- | --- |
| Pure formatter | All 16 labels + `None` default | `vtb-<label>` <= 15 bytes; `None` -> `vtb-core-rt` |
| Subprocess thread names | Fresh Python subprocess running `sqlite SELECT 1` | `/proc/self/task/*/comm` shows `vtb-sqlite` with 1 async reactor worker |
| `duckdb::__aenter__` | Enter async context manager without query | Returns `ReadyAwaitable` without spawning Tokio runtime |
| Embedded handle sharing | `vertebra-server` (`worker_threads > 1`) | No separate `vtb-py` Tokio runtime spawned |

## Verification
- `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --features pyo3 py_async`
- `(cd src/rs && cargo clippy -p vertebra-core --features pyo3 -p vertebra-http -p vertebra-duckdb --all-targets -- -D warnings)`
- `(cd src/rs && cargo check --workspace --all-targets)`
- `uv run --no-sync pytest src/py/tests/unit/test_perf_baseline_artifacts.py -q --tb=short`

## Acceptance Criteria
- [x] All 16 `#[pymodule]` crates call `configure_runtime`; `sqlite` and `duckdb` use `default_workers: Some(1)` and `duckdb::__aenter__` uses `ready_ok`.
- [x] `vertebra-server` names its runtime `vtb-http` and shares its handle with statically linked `vertebra-py` when `worker_threads > 1`.
- [x] Pure formatter test and fresh-subprocess `vtb-sqlite` thread-name check pass deterministically.
