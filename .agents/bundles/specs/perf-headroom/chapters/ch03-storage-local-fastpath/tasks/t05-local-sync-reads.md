---
type: Task
id: "perf-headroom:ch03:t05"
chapter_id: ch03-storage-local-fastpath
title: Read local files on the calling thread
description: Poll the engine's get, get_range, and head futures once on the calling thread with the GIL released for file engines outside a Tokio runtime, falling back to run_sync when the poll is pending.
status: stable
state: pending
priority: P2
verification_strategy: behavior_tdd
worksheet_format: full
depends_on: ["perf-headroom:ch03:t02", "perf-headroom:ch03:t03", "perf-headroom:ch03:t04"]
read_set:
  - src/rs/vertebra-storage/src/store/engine.rs
  - src/rs/vertebra-storage/src/lib.rs
  - src/py/tests/unit/storage/test_storage_core_and_ranges.py
  - .agents/bundles/specs/perf-headroom/chapters/ch01-bench-baseline/spec.md
files:
  - src/rs/vertebra-storage/src/store/engine.rs
  - src/rs/vertebra-storage/src/lib.rs
  - src/py/tests/unit/storage/test_storage_core_and_ranges.py
tests:
  - src/rs/vertebra-storage/src/store/engine.rs
  - src/py/tests/unit/storage/test_storage_core_and_ranges.py
estimated_loc: 220
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: engine
    resource: repo:src/rs/vertebra-storage/src/store/engine.rs::ObjectStoreEngine
    title: "Memory fast paths and the get, get_range, and head futures"
  - id: py-sync-store
    resource: repo:src/rs/vertebra-storage/src/lib.rs::PySyncObjectStore
    title: "Sync get, get_range, head, and run_sync"
  - id: os-util
    resource: https://docs.rs/crate/object_store/0.13.2/source/src/util.rs
    title: "maybe_spawn_blocking runs inline outside a runtime"
  - id: os-local
    resource: https://docs.rs/crate/object_store/0.13.2/source/src/local.rs
    title: "LocalFileSystem get_opts and get_ranges"
  - id: ch01
    resource: repo:.agents/bundles/specs/perf-headroom/chapters/ch01-bench-baseline/spec.md
    title: "Release environment and Quiet-Host Rule"
tags: [storage, performance, pyo3, rust]
---

# ch03:t05 — Read Local Files on the Calling Thread

## Objective & Scope Boundary

Sync `get`, `get_range`, and `head` on a `file` engine run on the calling thread with the GIL released (R3.3). They skip the storage runtime and its two `spawn_blocking` round trips.[^os-util][^os-local] A read that is not ready on its first poll takes today's `run_sync` path.[^py-sync-store]

Out of scope: puts and every other write, the checksum-verifying `get`, `get_buffer`, `get_stream`, `get_file`, `exists`, and all `PyAsyncObjectStore` methods.

## Bounded Read Manifest

- `src/rs/vertebra-storage/src/store/engine.rs` — `try_get_memory_sync`, `try_get_range_memory_sync`, `get`, `get_range`, `head`, `merge_local_metadata`, and `mod tests`.[^engine]
- `src/rs/vertebra-storage/src/lib.rs` — `run_sync`, `fetch_bytes`, `to_py_err`, and `PySyncObjectStore::get`, `get_range`, and `head`.
- `object_store` 0.13.2 `util.rs::maybe_spawn_blocking` and `local.rs` `get_opts` and `get_ranges`, under `~/.cargo/registry/src/`.
- ch01 spec — Release Benchmark Environment and Quiet-Host Rule.[^ch01]

## Symbol & Signature Contracts

In `engine.rs`, a private free function beside the memory fast paths:

```rust
fn poll_ready_once<F: Future>(fut: F) -> Option<F::Output>
```

It pins `fut`, polls it once with `std::task::Context::from_waker(std::task::Waker::noop())`, and maps `Poll::Ready(v)` to `Some(v)` and `Poll::Pending` to `None`.

On `ObjectStoreEngine`, each with a one-line doc comment:

```rust
pub fn try_get_local_sync(&self, path: &str) -> Option<Result<Bytes, StorageError>>
pub fn try_get_range_local_sync(&self, path: &str, offset: u64, length: u64) -> Option<Result<Bytes, StorageError>>
pub fn try_head_local_sync(&self, path: &str) -> Option<Result<StoredObjectMeta, StorageError>>
```

Each returns `None` when `self.scheme != "file"` or `tokio::runtime::Handle::try_current().is_ok()`. Otherwise it returns `poll_ready_once(self.get(path))`, `poll_ready_once(self.get_range(path, offset, length))`, or `poll_ready_once(self.head(path))`.

In `lib.rs`:

- `PySyncObjectStore::get`: when `expected_sha256` is `None`, after the memory fast path misses, call `py.detach(|| self.engine.try_get_local_sync(path))`. On `Some(res)`, return `PyBytes::new(py, &res.map_err(to_py_err)?)`. On `None`, continue to today's `run_sync` call.
- `PySyncObjectStore::get_range`: same shape with `try_get_range_local_sync(path, offset, length)` after the memory fast path.
- `PySyncObjectStore::head`: `py.detach(|| self.engine.try_head_local_sync(path))`, then `PyObjectMeta::from` on success, else today's `run_sync`.
- Error conversion with `to_py_err` happens after `py.detach` returns.
- No signature, stub, or Python facade change.

## Edge Cases & Error Semantics

| Case | Behaviour |
| --- | --- |
| Caller thread inside a Tokio runtime | `try_*_local_sync` returns `None`; `run_sync` runs as today |
| First poll returns `Pending` | Future dropped; `run_sync` runs a fresh future |
| Missing key | `FileNotFoundError` with today's text, since the same engine future and `to_py_err` produce it |
| `get_range` with `length == 0` | The `head` inside `engine.get_range` runs in the same poll; result and errors match today |
| Range past the end of the object | Same error type and text as today |
| `head` after a put with `content_type` and `attributes` | `merge_local_metadata` adds them, as today |
| `expected_sha256` given | Fast path skipped |
| `memory` engine | The memory fast paths run first; the local ones return `None` |
| A panic inside the inline closure | Unwinds through PyO3 as `PanicException`; today `spawn_blocking` turns it into an `object_store` join error. File reads do not panic in practice. |

## Public-Seam Test Blueprint

Rust, in `engine.rs` `mod tests`, all plain `#[test]` functions:

| Test | Assertion |
| --- | --- |
| `local_sync_reads_complete_inline_outside_a_runtime` | On an engine from `ObjectStoreEngine::from_url("file://<tempdir>", None)`, seeded through `block_on_storage(engine.put(...))`: `try_get_local_sync` returns the bytes; `try_get_range_local_sync(k, 2, 3)` and `(k, 0, 0)` return the slice and an empty value; `try_head_local_sync` reports the size; a missing key gives `Some(Err(StorageError::ObjectStore(object_store::Error::NotFound { .. })))`. Each `Ok` equals the `block_on_storage` result of the matching async method. |
| `local_sync_reads_decline_inside_a_runtime` | Inside `tokio::runtime::Builder::new_current_thread().build()?.block_on(async { ... })`, all three return `None` |
| `local_sync_reads_decline_non_file_schemes` | A `memory` engine returns `None` from all three |
| `poll_ready_once_maps_pending_to_none` | `poll_ready_once(std::future::pending::<()>())` is `None`; `poll_ready_once(async { 7 })` is `Some(7)` |

Python, in `test_storage_core_and_ranges.py`:

| Test | Assertion | Python |
| --- | --- | --- |
| `test_local_sync_reads_match_async_reads` (anyio) | With `sync_store = SyncObjectStore(LocalConfig(root=tmp_path))` and `async_store = sync_store.to_async()`, after `sync_store.put("data.bin", payload, content_type="text/plain", attributes={"k": "v"})`: each of `get`, `get_range` at `(0, 4)`, `(5, 0)`, and `(len(payload) + 10, 4)`, and `head`, on `data.bin` and on `missing.bin`, gives the same value or the same exception type and text on both stores | All |

The Python test passes before and after the change, because async reads never take the fast path.

## Verification

Run from the worktree root. Rebuild `_storage` in ch01's environment, then run the checks; cargo runs in a subshell with the embedded-interpreter variables (chapter spec, Environment).

```bash
source .tmp/bench-env.sh
uv run --no-sync maturin develop --uv -r -m src/rs/vertebra-storage/Cargo.toml
sha256sum -c .tmp/bench/shared-venv-pth.sha256
```

```bash
source .tmp/bench-env.sh
(
  export PYTHONHOME="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
  export PYTHONPATH="$PWD/src/py:$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
  export LD_LIBRARY_PATH="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR") or "")')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
  cd src/rs && cargo fmt -p vertebra-storage -- --check && cargo clippy -q -p vertebra-storage --all-targets -- -D warnings && cargo test -q -p vertebra-storage
)
uv run --no-sync ruff check src/py/tests/unit/storage/test_storage_core_and_ranges.py
uv run --no-sync mypy src/py/tests/unit/storage/test_storage_core_and_ranges.py
uv run --no-sync pytest src/py/tests/unit/storage -q --tb=short
```

Benchmark, using the chapter spec's Measurement Protocol with `T=.tmp/bench/ch03-t05`. The swapped artifact is the in-tree `_storage` module at `$SO`; save the before copy before editing Rust. Run the local capture with `--head`.

| Record | Cases |
| --- | --- |
| Deciding | `vertebra-storage-sync` `get_4kib`, `range_read_4kib`, `head_4kib` |
| Regression guard | `vertebra-storage-sync` `get_1mib`, `range_read_1mib`, `head_1mib`, `put_4kib` |

Keep the change only if the median of every deciding case improves by more than the spread, where spread is the larger of the two sides' (maximum minus minimum) across the five rounds, and no guard case's median worsens by more than its spread. Otherwise revert the `engine.rs` and `lib.rs` changes and the four Rust tests, keep the Python test, rerun the `_storage` rebuild block, and record the numbers.

## Acceptance Criteria

- The fast path runs inside `py.detach` and only after `Handle::try_current()` fails.
- Every row above passes; `cargo test -p vertebra-storage` passes unchanged otherwise.
- The commit body holds the deciding and guard medians, spreads, changes in median, and the keep decision.

## Notes & Discoveries

- None yet.

[^engine]: repo:src/rs/vertebra-storage/src/store/engine.rs::ObjectStoreEngine — `try_get_memory_sync`, `get`, `get_range`, `head`, and `merge_local_metadata`.
[^py-sync-store]: repo:src/rs/vertebra-storage/src/lib.rs::PySyncObjectStore — `get`, `get_range`, `head`, and `run_sync`.
[^os-util]: https://docs.rs/crate/object_store/0.13.2/source/src/util.rs — `maybe_spawn_blocking` uses `spawn_blocking` only when a runtime handle exists.
[^os-local]: https://docs.rs/crate/object_store/0.13.2/source/src/local.rs — `get_opts` opens and stats through `maybe_spawn_blocking`; `GetResult::bytes` reads through it again.
[^ch01]: repo:.agents/bundles/specs/perf-headroom/chapters/ch01-bench-baseline/spec.md — Release Benchmark Environment and Quiet-Host Rule.
