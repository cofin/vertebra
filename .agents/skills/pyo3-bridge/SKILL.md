---
name: pyo3-bridge
description: Use when implementing or debugging PyO3 native extension modules, GIL release discipline, free-threaded Python 3.14t/3.15t safety, zero-copy FFI buffer views, or msgspec C-API bridges across all 17 vertebra-* PyO3 extension crates. Don't use for pure-Python framework code or reviews (use review-pyo3-bridge).
---

<!-- truth: start -->
- **Crates & Stubs**: `src/rs/{vertebra-py,vertebra-bundler,vertebra-storage,vertebra-mysql,vertebra-bigquery,vertebra-databricks,vertebra-db2,vertebra-mongodb,vertebra-mssql,vertebra-spanner,vertebra-duckdb,vertebra-oracle,vertebra-postgres,vertebra-sqlite,vertebra-sybase,vertebra-redis,vertebra-valkey}` and `src/py/vertebra/{_vertebra,_bundler,_storage,_mysql,_bigquery,_databricks,_db2,_mongodb,_mssql,_spanner,_duckdb,_oracle,_postgres,_sqlite,_sybase,_redis,_valkey}.pyi`.
- **Free-Threaded Declaration**: Every `#[pymodule]` declares `#[pymodule(gil_used = false)]`, and `#[pyclass]` types set `immutable_type` with `#[cfg_attr(not(Py_GIL_DISABLED), pyclass(freelist = 128))]` (`FFI-01`).
- **GIL Detachment**: Release the GIL via `py.detach(|| ...)` around all blocking I/O, SHM futex/ulock waits, compression, and bundler builds (`FFI-02`, `FFI-03`).
- **View Lifetimes**: Zero-copy views (`Request.__getbuffer__`, `body_view`, `decode_msgspec`) anchor or borrow within the active `Arc<BatchSnapshot>` lease and never outlive their backing SHM slot (`FFI-04`).
- **Cross-Wheel Ownership**: Optional driver extensions accept primitive constructor kwargs across `cdylib` boundaries, reuse canonical `DatabaseError`/`GoogleCloudAuthError`/`ArrowCursor` types on `vertebra._vertebra`, and transfer `VTBARROW` slices via producer-owned `vertebra.ShmCapsule`.
- **Stub Parity**: Any `#[pyfunction]` or `#[pyclass]` signature change updates the corresponding `.pyi` stub and passes `mypy.stubtest` (`FFI-09`).
- **Verify**: `make dev && make stubtest`
<!-- truth: end -->

# PyO3 Native Bridge & Free-Threaded Runtime (`pyo3-bridge`)

Implementation guide for all 17 PyO3 native extensions (`_vertebra`, `_bundler`, `_storage`, `_mysql`, `_bigquery`, `_databricks`, `_db2`, `_mongodb`, `_mssql`, `_spanner`, `_duckdb`, `_oracle`, `_postgres`, `_sqlite`, `_sybase`, `_redis`, `_valkey`), zero-copy batch dispatch (`AsgiProtocol`, `RsgiScope`, `WsgiInput`), C-API `msgspec` struct hydration (`msgspec_bridge.rs`), and free-threaded Python 3.14t/3.15t concurrency.

## Architecture & Domain References

- [PyO3 FFI and batch dispatch](../../bundles/knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md)
- [PyO3 and Python runtime gotchas](../../bundles/knowledge/gotchas/pyo3-and-python-runtime.md)
- [FFI and GIL discipline](../../bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md)
- [Benchmarks and free-threaded runtime](../../bundles/knowledge/testing/benchmarks-and-free-threaded.md)
- Free-threaded and FFI reference: [`references/ffi-and-315t.md`](references/ffi-and-315t.md)
- Review checklist & suppressions: [`review-pyo3-bridge`](../review-pyo3-bridge/SKILL.md)

## Core Implementation Rules

1. **Free-Threaded 3.14t/3.15t Concurrency (`FFI-01`, `FFI-05`)**:
   - Annotate all native modules with `#[pymodule(gil_used = false)]`.
   - Gate PyO3 class freelists behind `#[cfg_attr(not(Py_GIL_DISABLED), pyclass(..., freelist = 128, immutable_type))]` so free-threaded builds use CPython's lock-free thread-local `mimalloc` instead of a global `Mutex<PyObjectFreeList>`.
   - Use `pyo3::intern!(py, "...")` rather than runtime `PyString::intern` on hot paths.

2. **GIL Release Discipline (`FFI-02`, `FFI-03`)**:
   - Extract owned Rust arguments or slice coordinates before entering `py.detach(|| ...)`.
   - Re-acquire `Python<'_>` only when constructing final Python objects (`PyBytes::new_with`, `PyFrozenDict`, or vectorcall `msgspec.Struct` instances).

3. **Zero-Copy Buffer Lifetimes & Error Mapping (`FFI-04`, `FFI-06`)**:
   - In `Request.__getbuffer__`, pass `slf.as_ptr()` (borrowed, letting `PyBuffer_FillInfo` `Py_INCREF` the owner once) rather than `slf.into_ptr()`.
   - Map all fallible Rust operations on caller inputs to typed `PyErr` (`PyValueError`, `PyRuntimeError`, `PyTimeoutError`); never `unwrap()` user input.

4. **Rebuild, Cross-Wheel Capsules, & Type-Stub Synchronization (`FFI-09`)**:
   - Pass primitive scalar/bytes kwargs across companion `cdylib` boundaries, use producer-owned `vertebra.ShmCapsule` for `VTBARROW` zero-copy result transfer, and protect async stream `next()` futures with drop-restoring delivery guards (`PendingDeliveryGuard`).
   - After modifying any Rust crate under `src/rs/`, run `make dev` so `.venv` loads the updated native `.so`/`.abi3.so` binaries before running `pytest` or `stubtest`.

## Verification

```bash
make dev
make stubtest
```
