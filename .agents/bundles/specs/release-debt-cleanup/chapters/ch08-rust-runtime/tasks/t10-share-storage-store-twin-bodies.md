---
type: Task
id: "ch08-rust-runtime:t10"
chapter_id: ch08-rust-runtime
title: "Share sync and async object store bodies"
description: "Factor the repeated option building and engine cloning in PySyncObjectStore and PyAsyncObjectStore into private helpers, keeping each Python signature, and drop too_many_arguments allows that the helpers make unnecessary."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch08-rust-runtime:t06"
read_set:
  - "src/rs/vertebra-storage/src/lib.rs::PySyncObjectStore"
  - "src/rs/vertebra-storage/src/lib.rs::PyAsyncObjectStore"
  - "src/rs/vertebra-storage/src/lib.rs::make_put_opts"
  - "src/rs/vertebra-storage/src/store.rs::block_on_storage"
  - src/py/vertebra/_storage.pyi
files:
  - src/rs/vertebra-storage/src/lib.rs
tests:
  - src/py/tests/unit/storage/test_storage_core_and_ranges.py
  - src/py/tests/unit/storage/test_storage_bulk_checksums_and_backends.py
  - src/py/tests/unit/storage/test_storage_arrow_and_streaming.py
estimated_loc: 250
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
last_verified_at: "2026-12-06T09:25:00Z"
last_verified_commit: aaa18ff6
verification_evidence: "vertebra-storage/src/lib.rs -133 LOC, 16 lib tests + clippy -D warnings + _storage stubtest pass"
updated_at: "2026-12-06T09:25:00Z"
commit: aaa18ff6
sources:
  - id: scout-rust-runtime
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md
    title: "Scout audit: Rust Runtime Crates (findings 11, 12)"
tags:
  - rust
  - duplication
  - storage
  - pyo3
---

# Share sync and async object store bodies

## Objective & Scope Boundary

`PySyncObjectStore` and `PyAsyncObjectStore` in `vertebra-storage/src/lib.rs` repeat about 430 lines each, including `let engine = self.engine.clone();` about 45 times [^scout-rust-runtime]. Share the non-I/O parts through private helpers. Class: `equivalent`. Python signatures in `_storage.pyi` stay unchanged.

## Bounded Read Manifest

- Both `#[pymethods]` blocks, `make_put_opts`, and the sync `py.detach(|| block_on_storage(..))` pattern.
- The async methods' future-to-Python conversion.
- `_storage.pyi` `SyncObjectStore` and `AsyncObjectStore` stubs.

## Contracts & Edge Cases

- Add one private sync runner, for example `fn run_sync<T>(py: Python<'_>, fut: impl Future<Output = Result<T, StorageError>> + Send) -> PyResult<T>`, wrapping `py.detach`, `block_on_storage`, and `to_py_err`.
- Add private option builders shared by both twins (put, get, list, copy) so each `#[pymethods]` body is the argument list plus one call.
- `#[pymethods]` signatures and `#[pyo3(signature = ..)]` attributes stay unchanged. `#[allow(clippy::too_many_arguments)]` stays on methods whose Python keyword list fixes the count (keep list); remove it where a helper now takes a struct.
- Remove the `engine.clone()` only where the borrow checker allows; async methods that move the engine into a `'static` future keep the clone.
- No thread offload, code generation, or macro that hides method bodies (root settled decision).
- Run `make dev-ext EXT=storage` and the `_storage` stubtest before Python tests.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Rust unit tests | `cargo test -p vertebra-storage --lib` | Pass. |
| Stub | `mypy.stubtest vertebra._storage` | Pass. |
| Python core and ranges | `pytest test_storage_core_and_ranges.py` | Pass. |
| Python checksums and streaming | `pytest test_storage_bulk_checksums_and_backends.py test_storage_arrow_and_streaming.py` | Pass. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-storage --lib --quiet
make dev-ext EXT=storage && uv run --no-sync python -m mypy.stubtest vertebra._storage
uv run --no-sync pytest src/py/tests/unit/storage/test_storage_core_and_ranges.py src/py/tests/unit/storage/test_storage_bulk_checksums_and_backends.py src/py/tests/unit/storage/test_storage_arrow_and_streaming.py -q --tb=short
```

## Acceptance Criteria

- `lib.rs` shrinks by at least 120 lines, and `_storage.pyi` is unchanged.
- Remaining `too_many_arguments` allows sit only on Python-signature methods.

[^scout-rust-runtime]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md` — Scout audit: Rust Runtime Crates (findings 11, 12).
