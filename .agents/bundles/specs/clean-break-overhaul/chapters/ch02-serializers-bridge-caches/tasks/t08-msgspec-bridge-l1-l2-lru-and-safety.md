---
type: Task
id: "ch02:t08"
chapter_id: ch02-serializers-bridge-caches
title: "Rebuild msgspec_bridge.rs L1/L2/LRU cache, TypeDispatchEntry & free-threaded safety"
description: "Replace the four global RwLock maps in msgspec_bridge.rs with a 128-entry lock-free thread-local L1 cache, 16-shard RwLock L2 weakref cache, 256-entry bounded LRU for GenericAlias/UnionType/Annotated, unified TypeDispatchEntry, frozen CachedCallableBox, KeyError matching, kw_len > 32 mapping hydration, and PyList critical sections."
worksheet_format: full
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-py/src/msgspec_bridge.rs:1-245"
  - "src/rs/vertebra-py/src/msgspec_bridge.rs:365-520"
  - "src/rs/vertebra-py/src/msgspec_bridge.rs:600-655"
  - "src/rs/vertebra-py/src/msgspec_bridge.rs:760-990"
  - "src/rs/vertebra-py/src/msgspec_bridge.rs:1018-1177"
files:
  - src/rs/vertebra-py/src/msgspec_bridge.rs
tests:
  - src/rs/vertebra-py/src/msgspec_bridge.rs
estimated_loc: 245
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 8a0d5302
sources:
  - id: msgspec-bridge
    resource: "repo:src/rs/vertebra-py/src/msgspec_bridge.rs::hydrate_rows_vectorcall"
    title: "C-API msgspec, pydantic-core, gRPC, and vectorcall hydration bridge"
tags:
  - rust
  - pyo3
  - msgspec-bridge
  - caches
  - free-threaded
completed_at: 2026-12-12T20:45:05Z
blocked_reason: null
---

## Objective & Scope Boundary

Overhaul the caching, dispatch, error-handling, and free-threaded safety core of `src/rs/vertebra-py/src/msgspec_bridge.rs` (`#340`)[^msgspec-bridge]:
- Replace the four global `OnceLock<RwLock<HashMap<...>>>` maps with a unified 3-level lookup: 128-entry lock-free thread-local direct-mapped L1 weakref cache, 16-shard `RwLock` L2 weakref cache, and 256-entry bounded LRU cache for un-weakrefable `GenericAlias`, `UnionType`, and `Annotated` targets.
- Unify per-type metadata into `TypeDispatchEntry` inside a `frozen` `CachedCallableBox`, eliminating per-call `AttributeError` probes in `decode_grpc_payload_slice`.
- Fix `hydrate_single_item` to check `ffi::PyErr_ExceptionMatches(ffi::PyExc_KeyError)` before clearing errors and falling back to attribute access, add the heap-allocated `kw_len > 32` mapping hydration path, and guard `PyList` reads under `pyo3::sync::critical_section::with_critical_section` for Python `3.14t`/`3.15t`.

Out of scope: `ColumnPermutationPlan` positional vectorcall, zero-copy `decode_pydantic_from_buffer`, and `decode_with` (`ch02:t09` and `ch02:t10`, which build directly on `TypeDispatchEntry`).

## Bounded Read Manifest

- `src/rs/vertebra-py/src/msgspec_bridge.rs:1-245` — `CachedCallableBox`, four global caches, `lookup_weak_cache`, `store_weak_cache`, `get_bound_msgspec_decoder`.
- `src/rs/vertebra-py/src/msgspec_bridge.rs:365-520` — `get_pydantic_validate_json`, `get_protobuf_decoder`, `decode_grpc_payload_slice`.
- `src/rs/vertebra-py/src/msgspec_bridge.rs:600-655` — `resolve_struct_fields`.
- `src/rs/vertebra-py/src/msgspec_bridge.rs:760-990` — `hydrate_single_item` (`PyList`, `PyMapping_Check` `kw_len <= 32`, `PyErr_Clear`) and `hydrate_orm_ptr`.
- `src/rs/vertebra-py/src/msgspec_bridge.rs:1018-1177` — `hydrate_one_vectorcall`, `hydrate_rows_vectorcall`, `orm_to_struct_vectorcall`.

## Symbol & Signature Contracts

1. **Unified `TypeDispatchEntry` & frozen `CachedCallableBox`**:
   - Define:
     ```rust
     #[derive(Clone, Copy, PartialEq, Eq, Debug)]
     pub(crate) enum DispatchKind {
         Msgspec,
         Pydantic,
         Protobuf,
         Generic,
     }

     struct TypeDispatchEntry {
         kind: DispatchKind,
         is_msgspec_struct: bool,
         kw_only: bool,
         json_decoder: PyOnceLock<Py<PyAny>>,
         msgpack_decoder: PyOnceLock<Py<PyAny>>,
         pydantic_validate_json: PyOnceLock<Option<Py<PyAny>>>,
         pydantic_validate_python: PyOnceLock<Option<Py<PyAny>>>,
         protobuf_decoder: PyOnceLock<Option<Py<PyAny>>>,
         struct_fields: PyOnceLock<Py<PyTuple>>,
         pydantic_accepts_memoryview: AtomicBool,
     }

     #[pyclass(frozen, name = "_CachedCallableBox", module = "vertebra._vertebra", weakref)]
     struct CachedCallableBox {
         entry: TypeDispatchEntry,
     }
     ```
   - `CachedCallableBox::__traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError>` visits every initialized `Py<PyAny>` / `Py<PyTuple>` inside `self.entry`. Because `CachedCallableBox` is `frozen`, `box_cell.get()` reads directly with zero `PyRef` borrow overhead, and cyclic GC breaks cycles cleanly through `target.__dict__` where `_vertebra_type_dispatch_box` is attached.
   - `TypeDispatchEntry::classify(py, target_type)` inspects `target_type` once (checking `FromString` / `from_bytes` -> `Protobuf`, `__pydantic_validator__` / `model_validate_json` -> `Pydantic`, `msgspec.inspect.is_struct_type` / `__struct_fields__` -> `Msgspec` with `is_msgspec_struct = true` and `kw_only = __struct_config__.kw_only`, else `Generic`) and seeds whichever callable was already found (`protobuf_decoder`, `pydantic_validate_json`, `pydantic_validate_python`) without triggering repeated `AttributeError` lookups on subsequent calls.
2. **3-Level Cache Hierarchy (`lookup_or_create_dispatch_box`)**:
   - **L1 (`thread_local` direct-mapped, 128 entries)**:
     - `const L1_SIZE: usize = 128;` (index `(ptr.wrapping_mul(0x9E37_79B9_7F4A_7C15usize) >> 57) & (L1_SIZE - 1)`).
     - `struct L1Entry { ptr: usize, target_ref: Py<PyWeakrefReference>, box_ref: Py<PyWeakrefReference> }`.
     - Lock-free hit verifies `entry.ptr == ptr`, `target_ref.bind(py).upgrade()?.as_ptr() == target.as_ptr()`, and `box_ref.bind(py).upgrade()?.cast_into::<CachedCallableBox>()`.
   - **L2 (16-shard `RwLock`)**:
     - `const L2_SHARDS: usize = 16;` (`static TYPE_DISPATCH_L2: OnceLock<[RwLock<HashMap<usize, WeakCacheEntry>>; L2_SHARDS]>`).
     - `shard_idx = ((ptr >> 4) ^ (ptr >> 12)) & (L2_SHARDS - 1)`.
     - Under the shard read guard, clone `(target_ref, box_ref)` out and release the guard before calling `.upgrade()` or inspecting Python objects.
     - Weakref cleanup closure locks ONLY shard `shard_idx`, removes `ptr` only when `entry.target_ref.as_ptr() == wref.as_ptr()`, and moves the removed `WeakCacheEntry` out of the `RwLockWriteGuard` before `drop(removed)` (matching `src/rs/vertebra-py/src/msgspec_bridge.rs:141,161`).
     - Successful L2 hit populates the current thread's L1 entry and returns immediately.
   - **Bounded LRU for Un-Weakrefable Targets (256 entries) queried BEFORE miss allocation**:
     - `const UNWEAKREFABLE_LRU_CAP: usize = 256;` (`static UNWEAKREFABLE_LRU: OnceLock<Mutex<VecDeque<(isize, Py<PyAny>, Py<CachedCallableBox>)>>>`).
     - On L2 miss, BEFORE calling `TypeDispatchEntry::classify`, allocating `CachedCallableBox`/`PyCFunction`, or calling `PyWeakrefReference::new_with`/`setattr`:
       - Compute `let target_hash = target.hash().ok();` (consuming any `TypeError` for unhashable targets such as `Annotated[int, {"k": "v"}]` without leaking exception state).
       - If `Some(h) = target_hash`: lock `UNWEAKREFABLE_LRU` ONLY to clone `(entry_key.clone_ref(py), entry_box.clone_ref(py))` for entries with `entry_hash == h` into a local candidate list, then **release the `MutexGuard` before calling any Python code**.
       - Outside the lock, compare each candidate via `ffi::PyObject_RichCompareBool(cand_key.as_ptr(), target.as_ptr(), ffi::Py_EQ)`:
         - If `-1`, drop candidates outside the lock and return `Err(PyErr::fetch(py))`.
         - If `== 1`, briefly re-lock `UNWEAKREFABLE_LRU` to promote the matching entry to the back of the `VecDeque` using pointer and hash comparison (`entry_hash == h && entry_key.as_ptr() == cand_key.as_ptr()`, zero Python calls or drops under lock). Release the guard, drop remaining candidates outside the lock, and return `cand_box.into_bound(py)` without rebuilding `TypeDispatchEntry` or raising `TypeError`.
       - Drop candidates outside the lock if none matched.
     - **Cold miss populate (not in L1, L2, or LRU)**:
       - Classify `target` once via `TypeDispatchEntry::classify(py, target)?` and allocate `CachedCallableBox`.
       - Attempt `PyWeakrefReference::new` + `PyCFunction::new_closure` + `PyWeakrefReference::new_with` + `target.setattr("_vertebra_type_dispatch_box", ...)`.
       - When weakref + `setattr` succeed: insert into L2 shard `shard_idx`, moving any `old_entry` out of the `RwLockWriteGuard` before `drop(old_entry)`, populate L1, and return.
       - When `PyWeakrefReference::new_with` or `setattr` fails (covering `types.GenericAlias`, `types.UnionType`, `typing.Annotated`, built-ins, etc.):
         - If `Some(h) = target_hash`: acquire `UNWEAKREFABLE_LRU`, remove any pointer-identical entry into a local `replaced` variable, push `(h, target.clone().unbind(), boxed.clone_ref(py))` to the back, and pop front into a local `evicted` variable when `deque.len() > UNWEAKREFABLE_LRU_CAP`. **Release the `MutexGuard` BEFORE dropping `replaced` and `evicted`** so arbitrary `__del__` or weakref callbacks never run under the lock.
         - If `target_hash.is_none()` (unhashable target): return the newly built `Bound<CachedCallableBox>` uncached without error.
3. **Unified gRPC Dispatch (`decode_grpc_payload_slice`)**:
   - Look up `dispatch_box = lookup_or_create_dispatch_box(py, ty)?` once.
   - Switch on `entry.kind` and `format`:
     - `DispatchKind::Protobuf` (or `is_proto_format(format)` with `protobuf_decoder` present): vectorcall `protobuf_decoder`.
     - `DispatchKind::Pydantic` when `!is_msgpack_format(format)`: call cached `pydantic_validate_json`.
     - Otherwise: call `entry.get_or_init_msgspec_decoder(py, ty, is_msgpack)`.
   - Zero `hasattr("__pydantic_validator__")` and zero `getattr("FromString")` / `AttributeError` probes on hot gRPC `msgspec.Struct` decodes.
4. **Mapping Hydration Fixes (`hydrate_single_item`)**:
   - Before calling `ffi::PyErr_Clear()` after `ffi::PyObject_GetItem(item_ptr, key_ptr)` returns null, check `if ffi::PyErr_ExceptionMatches(ffi::PyExc_KeyError) != 0`. If false (for example `RuntimeError`, `MemoryError`, or custom `__getitem__` error), decref all already-fetched pointers and immediately return `Err(PyErr::fetch(py))`.
   - Add heap-allocated `Vec<*mut ffi::PyObject>` path when `ffi::PyMapping_Check(item_ptr) != 0 && kwnames.len() > 32` with identical `PyErr_ExceptionMatches(PyExc_KeyError)` fallback and `Py_DECREF` cleanup on both error and return.
5. **Free-Threaded `PyList` Critical Sections**:
   - Add helper `snapshot_pylist_items(py: Python<'_>, list_ptr: *mut ffi::PyObject) -> Vec<*mut ffi::PyObject>` (returning owned `Py_NewRef` pointers copied inside `pyo3::sync::critical_section::with_critical_section` on `Py_GIL_DISABLED`, or borrowed/stack fast path when `not(Py_GIL_DISABLED)`).
   - Use critical-section-protected list reads in `hydrate_single_item` (when `is_list`), `hydrate_rows_vectorcall` (when `is_list`), and `orm_to_struct_vectorcall` (when `is_list`), ensuring every `Py_NewRef` pointer is decref'd on both success and error paths before returning.

## Edge Cases & Error Semantics

- **Dynamic `defstruct` garbage collection**: Dynamic classes created inside a loop must be collected by `gc.collect()` with `weakref.ref(cls)() is None`, proving neither L1 nor L2 pins dynamic types and `frozen` `CachedCallableBox` participates cleanly in cyclic GC via `__traverse__`.
- **Pointer address reuse (ABA)**: Both L1 and L2 verify `live_target.as_ptr() == target.as_ptr()` on an upgraded `PyWeakrefReference`, so a freed and reallocated address never serves a stale codec.
- **Un-weakrefable `GenericAlias`/`UnionType`/`Annotated` & re-entrancy safety**: Repeated decodes of `list[MyStruct]` and `MyStruct | OtherStruct` hit `UNWEAKREFABLE_LRU` before miss classification, returning identical `CachedCallableBox` and bound decoder pointers with zero fresh `TypeError` while staying capped at 256 entries. Custom `Annotated` metadata whose `__eq__` or `__del__` re-enters `decode_msgspec_from_slice` never deadlocks because neither `PyObject_RichCompareBool` nor `Py<...>` drops run while holding `UNWEAKREFABLE_LRU`'s `MutexGuard`.
- **Mapping `KeyError` vs non-`KeyError` exceptions**: A custom `Mapping` raising `KeyError` for a field falls back to `getattr`, while a `Mapping` raising `RuntimeError` or `ValueError` inside `__getitem__` propagates that exact exception immediately.
- **Wide mappings (`kw_len > 32`)**: Hydrating a custom `Mapping` with 40 keys into a 40-field `msgspec.Struct` succeeds via `__getitem__` rather than falling through to `hydrate_orm_ptr` and raising `AttributeError`.

## Public-Seam Test Blueprint

Add `#[cfg(test)] mod tests` inside `src/rs/vertebra-py/src/msgspec_bridge.rs` exercising via `Python::attach`:
- L1/L2 hit parity, ABA/GC collection of dynamic `msgspec.defstruct` classes (`weakref.ref` + `gc.collect()`).
- `GenericAlias` (`list[S]`), `UnionType` (`S | int`), and `Annotated` caching + 256-entry LRU eviction + unhashable `Annotated[int, {"k": "v"}]` fallback, verifying repeated hits return the exact same `CachedCallableBox` without re-running classification and verifying custom `Annotated` metadata with re-entrant `__eq__` and re-entrant `__del__` (invoking `decode_msgspec_from_slice` on eviction) completes without deadlock.
- Unified `TypeDispatchEntry` gRPC decode of `msgspec.Struct` triggers zero `__getattr__` probes for `FromString` / `__pydantic_validator__` after warm-up (verified using a custom metaclass counting `__getattribute__` calls).
- Mapping hydration with 40 fields (`kw_len > 32`) succeeds, `KeyError` falls back to attribute access, and `RuntimeError` inside `__getitem__` propagates unmodified.
- Multi-threaded `hydrate_rows_vectorcall` and `decode_msgspec_from_slice` stress test across 8 threads with a barrier.

## Verification

```bash
cargo fmt --manifest-path src/rs/Cargo.toml --all -- --check
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-py --all-targets -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-py msgspec_bridge -q
```

## Acceptance Criteria

- Four separate global `RwLock` maps are deleted and replaced by 128-entry L1 + 16-shard L2 + 256-entry un-weakrefable LRU storing unified `TypeDispatchEntry` inside `#[pyclass(frozen, ...)] CachedCallableBox`. `UNWEAKREFABLE_LRU` is queried before miss classification/allocation, and zero `PyObject_RichCompareBool` calls or `Py<...>` drops execute while holding any Rust lock.
- `decode_grpc_payload_slice` triggers zero `AttributeError` probes on cached `msgspec.Struct` types.
- `hydrate_single_item` checks `PyErr_ExceptionMatches(PyExc_KeyError)` before fallback and supports `kw_len > 32` mappings cleanly.
- `PyList` reads use `pyo3::sync::critical_section::with_critical_section` with balanced refcounts.
- `cargo fmt`, `cargo clippy -p vertebra-py --all-targets -- -D warnings`, and `cargo test -p vertebra-py msgspec_bridge` exit `0`.

## Notes & Discoveries

- Verified in PyO3 0.30.1: `Py<T>::drop` checks `thread_is_attached()` and defers detached drops via `state::register_decref`, making thread-local L1 weakref storage safe on worker thread exit and interpreter teardown.
- Under `Py_GIL_DISABLED`, `PyObject_Vectorcall` can suspend active critical sections; copying `Py_NewRef` pointers inside `with_critical_section` and dropping them after vectorcall avoids concurrent-mutation UAFs.
- Live runtime inspection of `msgspec 0.23.0` confirmed `msgspec.structs.StructConfig` does not expose a `.kw_only` attribute; `TypeDispatchEntry::classify` derives `kw_only` from `len(cls.__match_args__) < len(cls.__struct_fields__)`, which handles full `kw_only=True`, inherited partial `kw_only=True` subclasses, and `msgspec.defstruct(..., kw_only=...)` with zero `AttributeError` probes.
- In `TypeDispatchEntry::classify`, `is_python_int_subtype` skips built-in `int`/`bool` when probing `from_bytes` so `int.from_bytes` is never misclassified as `DispatchKind::Protobuf`, and `msgspec.Struct` subclasses are detected via `PyType_IsSubtype` against cached `msgspec.Struct`.
- Caveat: verification ran on GIL-enabled CPython 3.12 (`msgspec 0.19.0` system pyenv and `msgspec 0.23.0` `.venv`); free-threaded `3.14t`/`3.15t` (`Py_GIL_DISABLED`) builds were not executed in this worker run, though `pyo3::sync::critical_section::with_critical_section` and `Py_NewRef`/RAII `Py_DECREF` snapshot paths are unconditionally compiled and exercised.
