---
name: review-pyo3-bridge
description: Use when reviewing PyO3 native extension modules, GIL release discipline, free-threaded Python 3.14t/3.15t safety, and FFI view lifetimes across all 20 vertebra-* PyO3 extension crates. Don't use for implementation edits (use pyo3-bridge) or pure-Python framework reviews.
---

<!-- truth: start -->
- **Crates & Stubs**: All 20 PyO3 crates (`vertebra-py`, `vertebra-bundler`, `vertebra-storage`, `vertebra-wire`, `vertebra-lake`, `vertebra-mysql`, `vertebra-bigquery`, `vertebra-databricks`, `vertebra-db2`, `vertebra-mongodb`, `vertebra-mssql`, `vertebra-snowflake`, `vertebra-spanner`, `vertebra-duckdb`, `vertebra-oracle`, `vertebra-postgres`, `vertebra-sqlite`, `vertebra-sybase`, `vertebra-redis`, `vertebra-valkey`) and matching stubs (`python/vertebra/{_vertebra,_testing}.pyi`, `python/vertebra/{build,storage}/_native.pyi`, `python/vertebra/extensions/wire/_native.pyi`, `python/vertebra/db/lake/_native.pyi`, and `python/vertebra/db/adapters/<engine>/_native.pyi`).
- **GIL**: Every `#[pymodule]` declares `gil_used = false` (`FFI-01`).
- **Detach**: Blocking I/O, waits, and transforms run inside `py.detach(...)` without Python references (`FFI-02`, `FFI-03`).
- **Lifetimes**: Zero-copy views (`PyBuffer`, `body_view`) never outlive their backing SHM slot (`FFI-04`).
- **Free-threaded**: Shared mutable state uses atomics or `Mutex`; no `static mut` (`FFI-05`).
- **Errors**: No `unwrap()` on caller-controlled input; map to typed `PyErr` (`FFI-06`).
- **Stubs**: All 20 extension `.pyi` stub sets (`{_vertebra,_testing}.pyi` and nested `**/_native.pyi`) match Rust `#[pyfunction]` and `#[pymethods]` exports (`FFI-09`).
- **Suppressions**: Respect `FP-FFI-05`..`FP-FFI-06` in the shared catalog.
<!-- truth: end -->

# PyO3 Bridge Review (`review-pyo3-bridge`)

## Scope

- Paths: `[areas.pyo3-bridge]` in [`areas.toml`](../review-core/references/areas.toml).
- Checklist: `FFI-01`..`FFI-10` in [`checklist.md`](../review-core/references/checklist.md).
- Ledger and finding grammar: [`ledger-format.md`](../review-core/references/ledger-format.md).

## Rulebook

- [PyO3 FFI and batch dispatch](../../bundles/knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md)
- [PyO3 and Python runtime gotchas](../../bundles/knowledge/gotchas/pyo3-and-python-runtime.md)
- [FFI and GIL discipline](../../bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md)
- Free-threaded reference: [`references/free-threaded-314t.md`](references/free-threaded-314t.md)

## Review Process

1. **GIL flags and detachment**: Verify `gil_used = false` and ensure all blocking calls release the GIL using `py.detach` (`FFI-01`, `FFI-02`).
2. **Boundary isolation**: Verify no Python object reference crosses into `py.detach` closures (`FFI-03`).
3. **Buffer lifetimes**: Audit SHM memoryview exposures to ensure release cannot cause use-after-free (`FFI-04`).
4. **Thread safety**: Check that `#[pyclass]` instances are safe under concurrent multi-threaded access without the GIL (`FFI-05`).
5. **Stub parity**: Verify that all 20 extension `.pyi` stub sets (`python/vertebra/{_vertebra,_testing}.pyi`, `python/vertebra/{build,storage}/_native.pyi`, `python/vertebra/extensions/wire/_native.pyi`, `python/vertebra/db/lake/_native.pyi`, and `python/vertebra/db/adapters/<engine>/_native.pyi`) match Rust implementations across `vertebra-py`, `vertebra-bundler`, `vertebra-storage`, `vertebra-wire`, `vertebra-lake`, `vertebra-mysql`, `vertebra-bigquery`, `vertebra-databricks`, `vertebra-db2`, `vertebra-mongodb`, `vertebra-mssql`, `vertebra-snowflake`, `vertebra-spanner`, `vertebra-duckdb`, `vertebra-oracle`, `vertebra-postgres`, `vertebra-sqlite`, `vertebra-sybase`, `vertebra-redis`, and `vertebra-valkey` (`FFI-09`).
6. **Interning**: Verify hot headers and dictionary keys use `intern!` (`FFI-08`).

## Suppressions Index

Shared catalog: [`false-positive-suppressions.md`](../review-core/references/false-positive-suppressions.md).

- `FP-FFI-05`: PyO3 thread detachment
- `FP-FFI-06`: Cloneable PyClass FromPyObject

## Focused Commands

```bash
cargo test --manifest-path Cargo.toml -p vertebra-py -p vertebra-bundler -p vertebra-storage -p vertebra-wire -p vertebra-lake -p vertebra-mysql -p vertebra-bigquery -p vertebra-databricks -p vertebra-db2 -p vertebra-mongodb -p vertebra-mssql -p vertebra-snowflake -p vertebra-spanner -p vertebra-duckdb -p vertebra-oracle -p vertebra-postgres -p vertebra-sqlite -p vertebra-sybase -p vertebra-redis -p vertebra-valkey
make stubtest
uv run --no-sync mypy python/vertebra
```
