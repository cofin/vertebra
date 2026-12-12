---
type: Task
id: "perf-headroom:ch05:t07"
chapter_id: ch05-async-completion-path
title: One cell buffer in rows_to_tuples
description: Add a vertebra-db Criterion benchmark for rows_to_tuples, then reuse one cell buffer across rows.
status: stable
state: pending
priority: P3
verification_strategy: characterization
worksheet_format: compact
depends_on: []
read_set:
  - src/rs/vertebra-db/src/py_cursor.rs
  - src/rs/vertebra-db/Cargo.toml
  - src/rs/vertebra-db/build.rs
files:
  - src/rs/vertebra-db/src/py_cursor.rs
  - src/rs/vertebra-db/benches/py_cursor.rs
  - src/rs/vertebra-db/Cargo.toml
tests:
  - src/rs/vertebra-db/src/py_cursor.rs
estimated_loc: 120
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: rows-to-tuples
    resource: repo:src/rs/vertebra-db/src/py_cursor.rs::rows_to_tuples
    title: "Row to tuple conversion shared by seven drivers"
  - id: db-build
    resource: repo:src/rs/vertebra-db/build.rs
    title: "Python library rpath for pyo3 builds"
tags: [pyo3, benchmarks, cursor]
---

# ch05:t07 — One Cell Buffer in `rows_to_tuples`

## Objective & Scope Boundary

`rows_to_tuples` allocates a `Vec` for every row before building the tuple (R5.4).[^rows-to-tuples] Oracle, Sybase, BigQuery, Spanner, Databricks, MySQL, and MSSQL cursors call it. Hoist one buffer and build each tuple from `cells.drain(..)`.

The signature, results, and error behaviour stay the same.

## Bounded Read Manifest

- `src/rs/vertebra-db/src/py_cursor.rs` — `rows_to_tuples` and test `rows_to_tuples_handles_borrowed_owned_empty_and_errors`.
- `src/rs/vertebra-db/Cargo.toml` — `[dev-dependencies]` and the `pyo3` feature.
- `src/rs/vertebra-db/build.rs` — it adds the Python library rpath when `pyo3` is enabled.[^db-build]

## Contracts & Edge Cases

- Benchmark first. Add `criterion = { workspace = true }` to `[dev-dependencies]` and a `[[bench]]` with `name = "py_cursor"`, `harness = false`, `required-features = ["pyo3"]`.
- `benches/py_cursor.rs`, group `py_cursor`, case `rows_to_tuples_1000x10_i64`: `Python::initialize()`, then inside `Python::attach` time `rows_to_tuples` over a prebuilt `Vec<Vec<i64>>` of 1000 rows by 10 cells. Drop the result inside the timed closure.
- The change: `let mut cells = Vec::new();` before the loop; per row `cells.reserve(cell_lower)`, push converted cells, then `PyTuple::new(py, cells.drain(..))`. `Drain` is an `ExactSizeIterator`, which `PyTuple::new` requires.
- A conversion error mid-row returns `Err` as today; the buffer drops with the function.
- Ragged rows produce tuples of their own lengths.

## Test Matrix

Add the test before the change and confirm it passes on the current code.

| Test | Assertion |
| --- | --- |
| `rows_to_tuples_keeps_ragged_rows_separate` (new) | Rows `[[1, 2, 3], [4], []]` yield `(1, 2, 3)`, `(4,)`, `()` |
| Existing `rows_to_tuples_handles_borrowed_owned_empty_and_errors` | Passes unchanged |

## Verification

```bash
source .tmp/bench-env.sh
export PYTHONHOME="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
export PYTHONPATH="$PWD/src/py:$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
export LD_LIBRARY_PATH="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR"))')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
(cd src/rs && cargo fmt --all -- --check)
(cd src/rs && cargo clippy -q -p vertebra-db --features pyo3 --all-targets -- -D warnings)
(cd src/rs && cargo test -q -p vertebra-db --features pyo3 --lib -- py_cursor)
(cd src/rs && cargo bench -p vertebra-db --features pyo3 --bench py_cursor -- --noplot)
```

Benchmark: `rows_to_tuples_1000x10_i64`, before and after, run alternately five times per the chapter spec's Environment and measurement section.

Keep rule: keep the change only if the median improves by more than the spread, the larger of the two sides' maximum minus minimum across the five runs. Otherwise revert it, keep the benchmark and the new test, and record the result.

## Acceptance Criteria

- The new and existing tests pass before and after.
- The commit body lists five before and after medians.

[^rows-to-tuples]: repo:src/rs/vertebra-db/src/py_cursor.rs::rows_to_tuples
[^db-build]: repo:src/rs/vertebra-db/build.rs
