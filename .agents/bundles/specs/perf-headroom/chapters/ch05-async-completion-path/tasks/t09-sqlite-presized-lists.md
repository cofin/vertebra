---
type: Task
id: "perf-headroom:ch05:t09"
chapter_id: ch05-async-completion-path
title: Presized SQLite result lists
description: SQLite builds its dict and tuple result lists in a presized Python list, with a bounds check before every write and a length check before the list escapes, instead of collecting an intermediate Vec.
status: stable
state: pending
priority: P3
verification_strategy: characterization
worksheet_format: compact
depends_on: ["perf-headroom:ch05:t04"]
read_set:
  - src/rs/vertebra-sqlite/src/client.rs
  - src/rs/vertebra-sqlite/src/cursor.rs
  - src/rs/vertebra-py/src/msgspec_bridge.rs
files:
  - src/rs/vertebra-sqlite/src/client.rs
  - src/rs/vertebra-sqlite/src/cursor.rs
tests:
  - src/rs/vertebra-sqlite/src/cursor.rs
  - src/py/tests/unit/db/adapters/sqlite/test_driver.py
  - src/py/tests/unit/db/adapters/sqlite/test_cursor.py
estimated_loc: 170
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: sqlite-dicts
    resource: repo:src/rs/vertebra-sqlite/src/client.rs::outcome_to_dicts
    title: "Dict rows collected into a Vec before the list"
  - id: sqlite-rows
    resource: repo:src/rs/vertebra-sqlite/src/cursor.rs::rows_to_py_list
    title: "Tuple rows collected into a Vec before the list"
  - id: list-presize
    resource: repo:src/rs/vertebra-py/src/msgspec_bridge.rs
    title: "Existing PyList_New and PyList_SET_ITEM pattern with SAFETY comments"
tags: [sqlite, pyo3, allocation]
---

# ch05:t09 — Presized SQLite Result Lists

## Objective & Scope Boundary

`outcome_to_dicts` collects every row dict into a `Vec` and then copies it into a `PyList`.[^sqlite-dicts] `rows_to_py_list` does the same with tuples.[^sqlite-rows] Fill a list of the exact row count instead (R5.5). Column names stay uncached (root Non-Goals).

## Bounded Read Manifest

- `src/rs/vertebra-sqlite/src/client.rs` — `names_to_py_tuple`, `outcome_to_rows`, `outcome_to_dicts`.
- `src/rs/vertebra-sqlite/src/cursor.rs` — `rows_to_py_list`, `row_to_py_tuple`.
- `src/rs/vertebra-py/src/msgspec_bridge.rs` — the `PyList_New` plus `PyList_SET_ITEM` blocks and their `// SAFETY:` wording.[^list-presize]

## Contracts & Edge Cases

- Add `pub(crate) fn presized_list<'py, I>(py: Python<'py>, items: I) -> PyResult<Bound<'py, PyList>>` in `cursor.rs`, where `I: ExactSizeIterator<Item = PyResult<Bound<'py, PyAny>>>`.
- `let len = items.len();` Call `ffi::PyList_New(len)` and wrap the pointer at once as an owned `Bound` with `Bound::from_owned_ptr_or_err`, so every early return drops the list. `PyList_New` fills every slot with null, and list deallocation skips null slots.
- Track `index`, starting at 0. For each item, in order:
  1. If `index >= len`, return `Err(PyRuntimeError::new_err("presized_list: iterator yielded more items than its length"))` before any write.
  2. Evaluate the item; on `Err`, return it.
  3. `PyList_SET_ITEM(list, index, item.into_ptr())`, then `index += 1`.
- After the loop, if `index != len`, return `Err(PyRuntimeError::new_err("presized_list: iterator yielded fewer items than its length"))`; the list drops with its empty slots.
- The `unsafe` block carries one `// SAFETY:` line citing both checks: the `index < len` check before every write keeps each store inside the allocation, and the `index == len` check before return keeps an empty slot from escaping. It also states that `PyList_SET_ITEM` steals the owned reference from `into_ptr` into an empty slot.
- `rows_to_py_list` and `outcome_to_dicts` call it with `Map` iterators over `Vec::into_iter()`, which are `ExactSizeIterator`. Dict building and key interning stay as they are; the no-columns branch keeps `PyList::empty`.
- `vertebra-sqlite` is not built against the limited API, so `PyList_SET_ITEM` is available.

## Test Matrix

Add a `#[cfg(test)] mod tests` to `cursor.rs`. `vertebra-sqlite` has `pyo3` with `auto-initialize` as a dev-dependency and an rpath build script, so each test runs inside `Python::attach`. A private `ReportedLen { reported: usize, items: Vec<PyResult<Bound<'py, PyAny>>> }` iterator implements `Iterator` with `size_hint` returning `(reported, Some(reported))`, and `ExactSizeIterator`.

| Test | Assertion |
| --- | --- |
| `presized_list_fills_every_slot` (new) | Three ints give `[1, 2, 3]`; an empty iterator gives `[]` |
| `presized_list_rejects_more_items_than_len` (new) | `ReportedLen` reports 2 and yields 3, the third a fresh `PyList::empty(py)` whose `get_refcnt()` is recorded before the call. The call returns a `PyRuntimeError` whose message is `presized_list: iterator yielded more items than its length`, and after the call the third object's reference count equals its baseline |
| `presized_list_rejects_fewer_items_than_len` (new) | `ReportedLen` reports 3 and yields 2; the call returns the "fewer items" error |
| `presized_list_returns_item_error` (new) | The second item is `Err(PyValueError::new_err("bad row"))`; that error is returned |
| `src/py/tests/unit/db/adapters/sqlite` suite | Row and dict results, empty results, no-result statements |
| `src/rs/vertebra-sqlite/tests/sqlite_client.rs` | Native outcomes |

This task runs `sqlite/test_driver.py` and `sqlite/test_cursor.py` and does not edit them. Both contain `from __future__ import annotations`; a test added to either first drops that import, quotes forward references, and runs Mypy on the file plus its tests.

## Verification

```bash
source .tmp/bench-env.sh
export PYTHONHOME="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
export PYTHONPATH="$PWD/src/py:$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
export LD_LIBRARY_PATH="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR"))')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
(cd src/rs && cargo clippy -q -p vertebra-sqlite --all-targets -- -D warnings)
(cd src/rs && cargo test -q -p vertebra-sqlite)
uv run --no-sync maturin develop --uv -r -m src/rs/vertebra-sqlite/Cargo.toml
uv run --no-sync pytest src/py/tests/unit/db/adapters/sqlite -q --tb=short
sha256sum -c .tmp/bench/shared-venv-pth.sha256
```

Benchmark: `uv run --no-sync python -m tools.benchmarks.adapters.sql capture --engine sqlite --dsn :memory: --no-external --iterations 2000 --warmup 200 --output .tmp/bench/ch05/sqlite-lists-<before|after>-<n>.json`, five alternating runs per the chapter spec's Environment and measurement section. Record sync `point_select_1` and `multi_row_select_10` medians.

Keep rule: keep the change only if the sync `multi_row_select_10` median improves by more than the spread, the larger of the two sides' maximum minus minimum across the five runs. Otherwise revert the change, including `presized_list` and its four tests, which exercise only that function, and record the result. The adapter capture is the benchmark, and it already exists.

## Acceptance Criteria

- The four new Rust tests pass, and the SQLite suites pass before and after.
- The commit body lists five before and after medians for both cases.

[^sqlite-dicts]: repo:src/rs/vertebra-sqlite/src/client.rs::outcome_to_dicts
[^sqlite-rows]: repo:src/rs/vertebra-sqlite/src/cursor.rs::rows_to_py_list
[^list-presize]: repo:src/rs/vertebra-py/src/msgspec_bridge.rs
