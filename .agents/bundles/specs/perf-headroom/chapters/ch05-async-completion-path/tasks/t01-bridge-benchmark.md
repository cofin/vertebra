---
type: Task
id: "perf-headroom:ch05:t01"
chapter_id: ch05-async-completion-path
title: Completion bridge benchmark
description: A Criterion benchmark in vertebra-core times one awaited round trip through the completion bridge with an embedded Python loop, for both the custom-cancel and the abort-based driver shapes, and records the before numbers.
status: stable
state: pending
priority: P1
verification_strategy: characterization
worksheet_format: compact
depends_on: []
read_set:
  - src/rs/vertebra-core/src/py_async.rs
  - src/rs/vertebra-core/Cargo.toml
  - src/rs/vertebra-core/benches/spsc.rs
files:
  - src/rs/vertebra-core/benches/completion_bridge.rs
  - src/rs/vertebra-core/Cargo.toml
tests: []
estimated_loc: 145
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: core-spawn
    resource: repo:src/rs/vertebra-core/src/py_async.rs::spawn_rust_task_with_attr_and_cancel
    title: "Spawn helpers the benchmark drives"
  - id: core-cargo
    resource: repo:src/rs/vertebra-core/Cargo.toml
    title: "Existing bench entries and the pyo3 feature"
tags: [benchmarks, async, pyo3]
---

# ch05:t01 — Completion Bridge Benchmark

## Objective & Scope Boundary

Add a benchmark that isolates the bridge round trip, so t02 and t03 have a before number (R5.7).[^core-spawn] No production code changes.

The benchmark runs in `vertebra-core` without any Vertebra extension. It embeds Python with `Python::initialize()`, as the `py_async` tests do, and drives a plain `asyncio` loop.

## Bounded Read Manifest

- `src/rs/vertebra-core/src/py_async.rs` — `spawn_rust_task_with_attr_and_cancel`, `spawn_rust_task_with_attr` (returns an unbound `TaskAwaitable`), `runtime_handle`, and the test `ok_and_err_resolution_work_across_event_loop` for the `PyCFunction::new_closure` pattern.
- `src/rs/vertebra-core/Cargo.toml` — `[[bench]]` entries and the `pyo3` feature.[^core-cargo]
- `src/rs/vertebra-core/benches/spsc.rs` — Criterion layout used in this crate.

## Contracts & Edge Cases

- New `[[bench]]` entry: `name = "completion_bridge"`, `harness = false`, `required-features = ["pyo3"]`. `make rs-bench` builds `vertebra-core` without `pyo3`, so it skips this bench and is unchanged.
- One group, `completion_bridge`, with three cases:
  - `async_ready`: `spawn_rust_task_with_attr_and_cancel` with `async { Ok::<i64, String>(1) }` and an empty `on_cancel`. This is the bridge floor: hand-offs 1 and 4 only.
  - `nested_spawn_blocking`: the same helper with `async { tokio::task::spawn_blocking(|| 1_i64).await.map_err(|e| e.to_string()) }`. This is the SQLite shape today.
  - `nested_spawn_blocking_abort`: `spawn_rust_task_with_attr` with the same nested future, wrapped with `Bound::new` for the return. This is the DuckDB client query shape today.
- Each case uses `iter_custom`. Inside `Python::attach`, run a script that awaits the spawn function `n` times in one coroutine under `asyncio.run` and returns the elapsed `time.perf_counter_ns()` of the loop only. Return that as a `Duration`.
- Build each `PyCFunction` once per case, outside `iter_custom`. Use the attribute name `"_bench_completion_bridge"`.
- No assertions in the benchmark beyond a check that the awaited value is `1`.

## Test Matrix

| Check | Expectation |
| --- | --- |
| `cargo bench -p vertebra-core --features pyo3 --bench completion_bridge -- --test` | All three cases run once and pass |
| `make rs-bench` target list | Unchanged; the bench is skipped without `pyo3` |

## Verification

```bash
source .tmp/bench-env.sh
export PYTHONHOME="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
export PYTHONPATH="$PWD/src/py:$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
export LD_LIBRARY_PATH="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR"))')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
(cd src/rs && cargo clippy -q -p vertebra-core --features pyo3 --all-targets -- -D warnings)
(cd src/rs && cargo bench -p vertebra-core --features pyo3 --bench completion_bridge -- --test)
(cd src/rs && cargo bench -p vertebra-core --features pyo3 --bench completion_bridge -- --noplot)
```

Run the last command five times under the Quiet-Host Rule. Record the median of each case in the commit body as the before numbers for t02, t03, and t05.

## Acceptance Criteria

- All three cases run in test mode and in bench mode.
- The commit body lists five medians per case and their spread.

[^core-spawn]: repo:src/rs/vertebra-core/src/py_async.rs::spawn_rust_task_with_attr_and_cancel
[^core-cargo]: repo:src/rs/vertebra-core/Cargo.toml
