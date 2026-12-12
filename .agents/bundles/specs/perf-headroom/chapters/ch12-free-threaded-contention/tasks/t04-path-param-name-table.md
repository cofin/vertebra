---
type: Task
id: "perf-headroom:ch12:t04"
chapter_id: ch12-free-threaded-contention
title: Lock-free interned-name lookup
description: PATH_PARAM_NAMES becomes an append-only slot array with a published count, so lookups read without a lock and inserts stay serialised, kept only if the free-threaded path_param A/B run passes the chapter's decision rule.
status: stable
state: pending
priority: P2
verification_strategy: characterization
worksheet_format: full
depends_on: ["perf-headroom:ch12:t03"]
read_set:
  - src/rs/vertebra-py/src/headers.rs
  - src/rs/vertebra-py/src/request.rs
  - src/py/tests/unit/ffi/test_ffi.py
  - src/py/tests/unit/test_freethreaded_gil.py
  - tools/benchmarks/micro.py
  - .agents/bundles/specs/perf-headroom/chapters/ch12-free-threaded-contention/spec.md
files:
  - src/rs/vertebra-py/src/headers.rs
  - .agents/bundles/specs/perf-headroom/research/free-threaded-contention.md
tests:
  - src/rs/vertebra-py/src/headers.rs
  - src/py/tests/unit/ffi/test_ffi.py
estimated_loc: 100
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: names
    resource: repo:src/rs/vertebra-py/src/headers.rs::PATH_PARAM_NAMES
    title: "Global mutex-guarded name table"
  - id: name-fn
    resource: repo:src/rs/vertebra-py/src/headers.rs::path_param_name
    title: "Lookup and insert"
  - id: dict-fn
    resource: repo:src/rs/vertebra-py/src/headers.rs::path_params_dict
    title: "Per-request path parameter dict"
  - id: ffi-tests
    resource: repo:src/py/tests/unit/ffi/test_ffi.py::test_request_path_params_round_trip_through_the_slab
    title: "Path parameter round-trip test"
  - id: ft-tests
    resource: repo:src/py/tests/unit/test_freethreaded_gil.py::test_headers_interned_keys_and_concurrent_thread_access
    title: "Interned header keys under concurrent threads"
  - id: micro
    resource: repo:tools/benchmarks/micro.py::benchmark_params_extract_invoke
    title: "GIL micro-benchmark that reads path parameters"
  - id: chapter
    resource: repo:.agents/bundles/specs/perf-headroom/chapters/ch12-free-threaded-contention/spec.md
    title: "Environments, A/B protocol, and decision rule"
tags: [free-threading, pyo3, path-params, locking]
---

# ch12:t04 — Lock-Free Interned-Name Lookup

## Objective & Scope Boundary

The lock-free interned-name lookup of R12.2. Today `path_param_name` locks the global `PATH_PARAM_NAMES` mutex and scans it once per parameter per request.[^names][^name-fn] On a free-threaded build with several worker threads, every route with a path parameter writes the mutex's cache line.

After this task, lookups read a fixed array of filled slots with no lock. Inserts, which happen once per distinct name, stay behind a mutex.

In scope: the name table in `headers.rs` and its tests. Out of scope: `wire_str`, header interning, and the reference count of the shared `str` objects.

Order of work:

1. Write the new tests and run them on the unchanged code under E-GIL and E-FT.
2. Before build: run the rebuild set (both B-GIL lines and both B-FT lines) and snapshot `before`.
3. Apply the change, rerun every Verification line, run the rebuild set, and snapshot `after`.
4. Run the A/B and the micro-benchmark, and apply the Decision Rule.
5. If the rule fails, restore `headers.rs` to the parent commit's code plus the new test, and install the `before` side.
6. Write the note section and `## Notes & Discoveries`, then commit.

## Bounded Read Manifest

- `src/rs/vertebra-py/src/headers.rs` — `PATH_PARAM_NAME_LIMIT`, `SharedName`, `PATH_PARAM_NAMES`, `path_param_name`, `path_params_dict`, `wire_str`, and the `tests` module.
- `src/rs/vertebra-py/src/request.rs` — the `path_params` getter, the only caller of `path_params_dict`.[^dict-fn]
- `src/py/tests/unit/ffi/test_ffi.py` — `test_request_path_params_round_trip_through_the_slab`.[^ffi-tests]
- `src/py/tests/unit/test_freethreaded_gil.py` — `test_headers_interned_keys_and_concurrent_thread_access`.[^ft-tests]
- `tools/benchmarks/micro.py` — `benchmark_params_extract_invoke`.[^micro]
- Chapter spec — `Environments`, `Embedded-Interpreter Exports`, `Quiet-Host Rule`, `A/B Protocol`, `Decision Rule`, and `Outcome Recording`.[^chapter]

## Symbol & Signature Contracts

```rust
static PATH_PARAM_NAMES: [OnceLock<SharedName>; PATH_PARAM_NAME_LIMIT] =
    [const { OnceLock::new() }; PATH_PARAM_NAME_LIMIT];
static PATH_PARAM_NAME_COUNT: AtomicUsize = AtomicUsize::new(0);
static PATH_PARAM_NAME_INSERT: Mutex<()> = Mutex::new(());
```

`path_param_name(py, name)` keeps its signature:

1. Load `PATH_PARAM_NAME_COUNT` with `Acquire`. Scan `PATH_PARAM_NAMES[..count]`; each slot below the count is filled. On a match, return the shared `str`.
2. Build `created` with `wire_str(py, name)?` outside any lock.
3. Lock `PATH_PARAM_NAME_INSERT`; skip the insert if the lock is poisoned, as today. Reload the count and rescan the filled slots. On a match, return that shared `str`.
4. If the count is below `PATH_PARAM_NAME_LIMIT`, set slot `count` to `(name.into(), created.clone().unbind())`, then store `count + 1` with `Release`.
5. Return `created`.

Doc comments state that lookups take no lock, that the count is published after the slot is set, and that the insert lock is never held across a Python allocation. `PATH_PARAM_NAME_LIMIT`, `SharedName`, and `path_params_dict` keep their meaning.

## Edge Cases & Error Semantics

| Case | Behaviour |
| --- | --- |
| Same name on two requests or two threads | The same `str` object, while the table has room |
| Two threads insert one new name at once | One slot is filled; the second thread returns the winner's `str` |
| More than 256 distinct names | Names past the limit get a fresh `str` per call, as today |
| Non-ASCII or invalid UTF-8 name bytes | Decoded by `wire_str` with replacement characters, as today |
| Empty path parameters | `path_params_dict` returns an empty `dict` |
| `wire_str` raises | The error propagates and nothing is inserted |

## Public-Seam Test Blueprint

Write these first, run them on the unchanged code, and keep them whether or not the change stays.

| Test | Location | Assertion |
| --- | --- | --- |
| `path_param_names_are_shared_per_name_across_threads` | `headers.rs` `tests` | For 16 names `shared_param_0..15`, pointers from `path_param_name` on the test thread equal the pointers from 8 spawned threads that each call it inside `Python::attach` |
| Same test, second part | `headers.rs` `tests` | `path_params_dict` over `encode_headers_compact(&[("caf\u{e9}", "1"), ("item_id", "42")])` equals `{"café": "1", "item_id": "42"}` |
| `test_request_path_params_share_name_strings_across_requests` | `test_ffi.py` | Two `Request.from_parts(..., path_params={"tenant": "a"})` calls yield key objects where `next(iter(a.path_params)) is next(iter(b.path_params))` |

`test_request_path_params_round_trip_through_the_slab` in `test_ffi.py` and `test_headers_interned_keys_and_concurrent_thread_access` in `test_freethreaded_gil.py` pass unchanged.

## Verification

Python checks:

```bash
source .tmp/bench-env.sh
uv run --no-sync pytest src/py/tests/unit/ffi/test_ffi.py src/py/tests/unit/test_freethreaded_gil.py -q --tb=short -k "path_params or interned_keys"
uv run --no-sync python -m mypy.stubtest vertebra._vertebra
sha256sum -c .tmp/bench/shared-venv-pth.sha256
```

Rust checks, in the E-GIL subshell from the chapter spec with these cargo commands:

```bash
cargo test -p vertebra-py --lib -q -- headers::tests
cargo clippy -p vertebra-py --all-targets -q -- -D warnings
```

and in the E-FT subshell, with `PY="$PWD/.venv-ft/bin/python"`:

```bash
cargo test -p vertebra-py --lib -q --target-dir target-ft -- headers::tests
```

Benchmark, per the chapter's A/B protocol with `<task>` = `t04`:

- Free-threaded targets `vtb-ft-native-4w,vtb-ft-native-8w`; GIL targets `vtb-embedded-native,vtb-shm-native-4w`; scenario `path_param`.
- GIL micro-benchmark: with each side installed, run `"$PYO3_PYTHON" -m tools.benchmarks.micro --json --iterations 1000` five times per side, interleaved as in the A/B protocol, and record the median and range of `params_extract_invoke`. A slowdown of the median larger than the larger side's range fails rule 3.
- Keep the change only if the Decision Rule passes with `path_param` as the primary scenario.

## Acceptance Criteria

- The new and existing tests pass under both interpreters, and stubtest passes.
- The note gains a `Lock-Free Interned-Name Lookup` section with the summary rows, the micro-benchmark medians, and the outcome.
- The commit body states the before and after medians, the gain, the spread, and the outcome.
- No knowledge chapter changes.

## Notes & Discoveries

Each lookup still updates the shared `str` object's reference count. On a free-threaded build that update is atomic when the reading thread does not own the string. The note records whether the A/B result suggests that cost matters; t08 may list it as a follow-up.

Write `Outcome: applied` or `Outcome: reverted` here, followed by the summary rows, when the task finishes.

[^names]: repo:src/rs/vertebra-py/src/headers.rs::PATH_PARAM_NAMES
[^name-fn]: repo:src/rs/vertebra-py/src/headers.rs::path_param_name
[^dict-fn]: repo:src/rs/vertebra-py/src/headers.rs::path_params_dict
[^ffi-tests]: repo:src/py/tests/unit/ffi/test_ffi.py::test_request_path_params_round_trip_through_the_slab
[^ft-tests]: repo:src/py/tests/unit/test_freethreaded_gil.py::test_headers_interned_keys_and_concurrent_thread_access
[^micro]: repo:tools/benchmarks/micro.py::benchmark_params_extract_invoke
[^chapter]: repo:.agents/bundles/specs/perf-headroom/chapters/ch12-free-threaded-contention/spec.md
