---
type: Task
id: "ch02:t09"
chapter_id: ch02-serializers-bridge-caches
title: "Add ColumnPermutationPlan, zero-copy Pydantic decode & decode_with helpers in msgspec_bridge.rs"
description: "Implement ColumnPermutationPlan positional PyObject_Vectorcall Struct hydration, reuse cached __pydantic_validator__ from TypeDispatchEntry, make decode_pydantic_from_buffer zero-copy for PyBytes/PyByteArray and buffer-capable validators, and add decode_with helpers in msgspec_bridge.rs."
worksheet_format: full
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch02:t08"
read_set:
  - "src/rs/vertebra-py/src/msgspec_bridge.rs:240-460"
  - "src/rs/vertebra-py/src/msgspec_bridge.rs:760-920"
  - "src/rs/vertebra-py/src/msgspec_bridge.rs:1015-1135"
files:
  - src/rs/vertebra-py/src/msgspec_bridge.rs
tests:
  - src/rs/vertebra-py/src/msgspec_bridge.rs
estimated_loc: 220
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 8a0d5302
sources:
  - id: msgspec-bridge
    resource: "repo:src/rs/vertebra-py/src/msgspec_bridge.rs::decode_pydantic_from_buffer"
    title: "Pydantic buffer decode and vectorcall row hydration"
tags:
  - rust
  - pyo3
  - vectorcall
  - pydantic
  - zero-copy
completed_at: 2026-12-12T20:54:24Z
blocked_reason: null
---

## Objective & Scope Boundary

Add the four `msgspec_bridge.rs` acceleration primitives for `#341` on top of `ch02:t08`'s `TypeDispatchEntry`[^msgspec-bridge]:
1. `ColumnPermutationPlan` positional `PyObject_Vectorcall` Struct hydration (bypassing keyword argument matching when query columns match or permute a contiguous prefix of `__struct_fields__`).
2. Reuse cached `__pydantic_validator__.validate_python` from `TypeDispatchEntry` in `hydrate_one_vectorcall` and `hydrate_rows_vectorcall` (eliminating per-call `getattr` probes).
3. Zero-copy `decode_pydantic_from_buffer` (direct pass-through when `buffer_owner_ptr` is `PyBytes`/`PyByteArray`, plus cached `pydantic_accepts_memoryview` probe with `PyTypeError | PyValueError` fallback fixing `pydantic_core 2.50.5` gRPC/buffer decoding).
4. `decode_with_from_buffer` and `decode_with_from_slice` helpers for direct pre-compiled decoder vectorcall (exposed on `Request` and `WsgiInput` in `ch02:t10`).

Out of scope: `Request.decode_with` / `WsgiInput.decode_with` method bindings (`ch02:t10`) and Python driver/ORM edits (`ch02:t11`).

## Bounded Read Manifest

- `src/rs/vertebra-py/src/msgspec_bridge.rs:240-460` — `vectorcall_with_memoryview`, `decode_msgspec_from_buffer`, `decode_pydantic_from_buffer`.
- `src/rs/vertebra-py/src/msgspec_bridge.rs:760-920` — `hydrate_single_item` tuple/list/dict hydration branches.
- `src/rs/vertebra-py/src/msgspec_bridge.rs:1015-1135` — `hydrate_one_vectorcall` and `hydrate_rows_vectorcall` per-call `__pydantic_validator__` lookups.

## Symbol & Signature Contracts

1. **`ColumnPermutationPlan` positional vectorcall**:
   - Define:
     ```rust
     enum ColumnPermutationPlan {
         Identity(usize),
         Permuted(Vec<usize>),
         Keywords,
     }
     ```
   - `build_column_permutation_plan(py: Python<'_>, entry: &TypeDispatchEntry, schema_type: &Bound<'_, PyAny>, kwnames: &Bound<'_, PyTuple>) -> ColumnPermutationPlan`:
     - If `!entry.is_msgspec_struct || entry.kw_only || kwnames.is_empty()`: return `Keywords`.
     - Fetch `struct_fields = entry.get_or_init_struct_fields(py, schema_type)` (`__struct_fields__` `PyTuple`).
     - Let `col_count = kwnames.len()`, `field_count = struct_fields.len()`. If `col_count > field_count`: return `Keywords`.
     - Map each `col_idx` in `0..col_count` to its index `dst` in `struct_fields[..col_count]` (comparing `PyUnicode` pointer equality first, then UTF-8 string equality).
     - Track `perm = vec![usize::MAX; col_count]`. If any column is absent from `struct_fields[..col_count]` or duplicates an existing `dst` (`perm[dst] != usize::MAX`), return `Keywords`.
     - If every `dst` satisfies `perm[dst] == dst`: return `ColumnPermutationPlan::Identity(col_count)`.
     - Otherwise: return `ColumnPermutationPlan::Permuted(perm)` (where `perm[dst] = src_col_idx`).
   - Inside `hydrate_single_item`:
     - When `is_tuple || is_list` and `seq_len == kwnames.len()`:
       - `ColumnPermutationPlan::Identity(n)`: fill `buf[i + 1] = row[i]` and call `PyObject_Vectorcall(schema_type, buf + 1, n | PY_VECTORCALL_ARGUMENTS_OFFSET, ptr::null_mut())` positionally.
       - `ColumnPermutationPlan::Permuted(ref perm)`: fill `buf[dst + 1] = row[perm[dst]]` and call `PyObject_Vectorcall(schema_type, buf + 1, perm.len() | PY_VECTORCALL_ARGUMENTS_OFFSET, ptr::null_mut())` positionally.
       - `ColumnPermutationPlan::Keywords`: keep existing keyword vectorcall path.
     - Works for both stack buffer (`seq_len <= 32`) and heap `Vec` (`seq_len > 32`).
   - `hydrate_rows_vectorcall` computes `plan` ONCE before iterating rows so every row executes zero string/keyword hashing.
2. **Cached `__pydantic_validator__` in row hydration**:
   - In `hydrate_one_vectorcall` and `hydrate_rows_vectorcall`, obtain `dispatch_box = lookup_or_create_dispatch_box(py, schema_type)?` once and fetch `pydantic_val = dispatch_box.get().entry.get_or_init_pydantic_validate_python(py, schema_type)?`, eliminating per-call `schema_type.getattr("__pydantic_validator__")` + `.getattr("validate_python")`.
3. **Zero-copy `decode_pydantic_from_buffer` & `pydantic_core` fallback**:
   - Signature remains `pub fn decode_pydantic_from_buffer<'py>(py: Python<'py>, buffer_owner_ptr: *mut ffi::PyObject, validator_or_type: &Bound<'py, PyAny>, raw_fallback: &[u8]) -> PyResult<Bound<'py, PyAny>>`.
   - Look up `dispatch_box = lookup_or_create_dispatch_box(py, validator_or_type)?` and `validate_fn = entry.get_or_init_pydantic_validate_json(py, validator_or_type)?`.
   - **Fast path 1 (zero-copy `bytes` / `bytearray`)**: If `!buffer_owner_ptr.is_null()` and `(ffi::PyBytes_Check(buffer_owner_ptr) != 0 || ffi::PyByteArray_Check(buffer_owner_ptr) != 0)`, pass `buffer_owner_ptr` directly to `PyObject_Vectorcall(validate_fn, [buffer_owner_ptr])` with zero copy.
   - **Fast path 2 (PEP 3118 `memoryview` probe cached per type)**: If `entry.pydantic_accepts_memoryview.load(Ordering::Relaxed)` is `true`, try calling `validate_fn` with an ephemeral `PyMemoryView_FromObject(buffer_owner_ptr)` (when non-null) or `PyMemoryView_FromMemory(raw_fallback)`.
     - If the `memoryview` call fails with `PyTypeError`: store `entry.pydantic_accepts_memoryview.store(false, Ordering::Relaxed)` immediately and retry with `PyBytes_FromStringAndSize(raw_fallback)`.
     - If the `memoryview` call fails with `PyValueError` (catching `pydantic_core.ValidationError` `json_type`, which inherits `ValueError`): retry with `PyBytes_FromStringAndSize(raw_fallback)` first, and store `entry.pydantic_accepts_memoryview.store(false, Ordering::Relaxed)` **ONLY if the `PyBytes` retry succeeds**. If the `PyBytes` retry also fails (for example malformed JSON on call #1), keep `pydantic_accepts_memoryview` unchanged as `true` and return the `PyBytes` error so malformed JSON on call #1 never disables `memoryview` zero-copy for buffer-capable validators.
   - **Fast path 3 (cached `pydantic_core` path)**: When `pydantic_accepts_memoryview` is `false`, skip the `memoryview` attempt completely and call `PyBytes_FromStringAndSize(raw_fallback)` directly with zero exception overhead.
   - Apply the same `decode_pydantic_from_buffer(py, ptr::null_mut(), ty, payload)` path inside `decode_grpc_payload_slice` for `DispatchKind::Pydantic` so gRPC Pydantic decoding also works cleanly on `pydantic_core 2.50.5`.
4. **`decode_with_from_buffer` and `decode_with_from_slice`**:
   - `pub fn decode_with_from_buffer<'py>(py: Python<'py>, buffer_owner_ptr: *mut ffi::PyObject, decoder: &Bound<'py, PyAny>) -> PyResult<Bound<'py, PyAny>>`: creates `PyMemoryView_FromObject(buffer_owner_ptr)`, invokes `PyObject_Vectorcall(decoder.as_ptr(), [mv], 1 | PY_VECTORCALL_ARGUMENTS_OFFSET, ptr::null_mut())`, decrefs `mv`, and returns the result with zero cache lookup and zero copy.
   - `pub fn decode_with_from_slice<'py>(py: Python<'py>, slice: &[u8], decoder: &Bound<'py, PyAny>) -> PyResult<Bound<'py, PyAny>>`: invokes `vectorcall_with_memoryview(py, decoder.as_ptr(), slice, false)`.

## Edge Cases & Error Semantics

- **Middle optional field omitted**: `class S(Struct): a: int; b: int = 0; c: int = 0` with `columns = ("c", "a")` has indices `{0, 2}`, which is NOT the contiguous prefix `0..2`, so `build_column_permutation_plan` selects `Keywords` and sets `a` and `c` accurately while `b` stays `0`.
- **Trailing optional field omitted**: Same `S` with `columns = ("b", "a")` covers contiguous prefix `0..2`, so `Permuted([1, 0])` calls `S(row[1], row[0])` positionally and `c` takes default `0`.
- **`kw_only=True` Struct**: `build_column_permutation_plan` returns `Keywords` so `msgspec` never raises `TypeError: positional arguments not allowed`.
- **Duplicate or unknown columns**: `build_column_permutation_plan` returns `Keywords` so `msgspec` raises its standard `TypeError`.
- **Empty buffer on `decode_with_from_slice`**: Uses `NonNull::<u8>::dangling().as_ptr()` with length `0` so `PyMemoryView_FromMemory` never receives a null data pointer.
- **Invalid JSON on `decode_pydantic_from_buffer`**: Genuine JSON syntax or schema validation errors propagate cleanly as `pydantic_core.ValidationError` without being swallowed, and malformed JSON on call #1 for a buffer-capable validator raising `ValueError` leaves `pydantic_accepts_memoryview` as `true` because the `PyBytes` retry also fails.

## Public-Seam Test Blueprint

In `src/rs/vertebra-py/src/msgspec_bridge.rs` `#[cfg(test)] mod tests`:
- `ColumnPermutationPlan` tests covering:
  - Identity column order (`("a", "b", "c")`) and permuted order (`("c", "a", "b")`) producing identical hydrated `msgspec.Struct` instances for both `<= 32` and `> 32` fields.
  - Trailing omitted default (`("b", "a")` -> `Permuted`) vs middle omitted default (`("c", "a")` -> `Keywords` fallback preserving `b=0`).
  - `kw_only=True` Struct and unknown column (`forbid_unknown_fields` / `TypeError` parity).
- `decode_pydantic_from_buffer` tests covering:
  - Direct zero-copy pass-through with a `PyBytes` `buffer_owner_ptr`.
  - Custom buffer-accepting validator receiving a `memoryview` directly without copy, including a negative-first test where malformed JSON raises `ValueError` on call #1 and call #2 still receives a `memoryview` (`pydantic_accepts_memoryview` remains `true`).
  - Real `pydantic.BaseModel` (`pydantic_core`) decoding cleanly on first and second calls (asserting `pydantic_accepts_memoryview` flips to `false` after first probe and genuine schema validation errors still raise `ValidationError`).
- `decode_with_from_slice` test invoking `msgspec.json.Decoder(MyStruct).decode` directly and propagating `DecodeError` on malformed JSON.

## Verification

```bash
cargo fmt --manifest-path src/rs/Cargo.toml --all -- --check
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-py --all-targets -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-py msgspec_bridge -q
```

## Acceptance Criteria

- `ColumnPermutationPlan` hydrates matching and permuted `msgspec.Struct` rows positionally via `PyObject_Vectorcall` with `kwnames = NULL`, falling back safely to `Keywords` for `kw_only`, middle-omitted defaults, duplicates, unknown columns, and non-Struct types.
- `hydrate_one_vectorcall` and `hydrate_rows_vectorcall` read cached `__pydantic_validator__.validate_python` from `TypeDispatchEntry`.
- `decode_pydantic_from_buffer` passes `PyBytes`/`PyByteArray` owners zero-copy and caches `pydantic_accepts_memoryview` cleanly (flipping to `false` on `PyTypeError` or only when a `PyValueError` `PyBytes` retry succeeds).
- `decode_with_from_buffer` and `decode_with_from_slice` compile cleanly and pass Rust unit tests.

## Notes & Discoveries

- Verified against installed `pydantic 2.14.4` / `pydantic_core 2.50.5`: `SchemaValidator.validate_json` rejects `memoryview` with `pydantic_core.ValidationError` (a `ValueError` subclass, not `TypeError`). Caching `pydantic_accepts_memoryview: AtomicBool` on `TypeDispatchEntry` avoids repeated exception cost on `pydantic_core` while enabling true zero-copy for buffer-capable validators and fixing gRPC Pydantic decoding.
- Passing duplicate column names in `kwnames` directly to `PyObject_Vectorcall` violates CPython's vectorcall precondition (`kwnames` must have unique keys) and caused `msgspec.Struct`'s C vectorcall to overwrite the first field twice while leaving another field uninitialized (`AttributeError: Struct field ... is unset`). Added `validate_unique_kwnames` on the `Keywords` fallback path when explicit `columns` are provided so duplicate columns raise `TypeError` deterministically with zero cost on `Identity`/`Permuted` fast paths.
