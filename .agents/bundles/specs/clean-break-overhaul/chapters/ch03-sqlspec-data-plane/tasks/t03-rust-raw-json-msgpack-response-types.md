---
type: Task
id: "ch03:t03"
chapter_id: ch03-sqlspec-data-plane
title: "Implement Rust RawJsonResponse and RawMsgPackResponse with PEP 3118 and native batch fastpath"
description: "Add frozen immutable PyO3 RawJsonResponse and RawMsgPackResponse types owning bytes::Bytes with read-only PEP 3118 buffer export, application/x-msgpack media type parity, memoryview-returning to_fastpath_tuple, zero-copy RawBytesCapsule import, and native batch submission in vertebra-py."
worksheet_format: full
status: stable
state: completed
priority: P0
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-py/src/response.rs:1-220"
  - "src/rs/vertebra-py/src/lib.rs:1-156"
  - "src/rs/vertebra-py/src/asgi/finalize.rs:102-251"
  - "src/rs/vertebra-py/src/asgi/finalize.rs:252-416"
  - "src/rs/vertebra-db/src/py_async.rs:45-130"
files:
  - src/rs/vertebra-py/src/transport.rs
  - src/rs/vertebra-py/src/wsgi/runner.rs
  - src/rs/vertebra-db/src/py_async.rs
  - src/rs/vertebra-py/src/response.rs
  - src/rs/vertebra-py/src/lib.rs
  - src/rs/vertebra-py/src/asgi/finalize.rs
tests:
  - src/rs/vertebra-py/src/response.rs
estimated_loc: 230
plan_revision: 4
plan_commit: adc70241
state_revision: 1
claimed_by: null
claimed_at: null
commit: d5f8e24b
sources:
  - id: py-response
    resource: "repo:src/rs/vertebra-py/src/response.rs::Response"
    title: "PyO3 Response type and buffer extraction"
  - id: asgi-finalize
    resource: "repo:src/rs/vertebra-py/src/asgi/finalize.rs::prepare_native_flushed_response"
    title: "Native batch response finalization and special-return routing"
  - id: py-lib
    resource: "repo:src/rs/vertebra-py/src/lib.rs::_vertebra"
    title: "PyO3 module registration for vertebra._vertebra"
tags:
  - rust
  - pyo3
  - response
  - zero-copy
  - pep3118
---

# Task ch03:t03: Implement Rust `RawJsonResponse` and `RawMsgPackResponse` with PEP 3118 and native batch fastpath

## Objective & Scope Boundary

Implement `RawJsonResponse` and `RawMsgPackResponse` in `vertebra-py` as immutable `bytes::Bytes`-backed PyO3 response types[^py-response][^py-lib]. Both types export read-only PEP 3118 buffers, build `memoryview`-backed fast-path response tuples matching `serialize_fastpath_special_result`, align `RawMsgPackResponse` with Vertebra's `"application/x-msgpack"` media type, claim zero-copy `RawBytesCapsule` payloads, and submit straight through `asgi/finalize.rs` inside `drive_native_batch`[^asgi-finalize].

In scope:
- `RawJsonResponse` and `RawMsgPackResponse` structs, constructors, properties, PEP 3118 `__getbuffer__`/`__releasebuffer__`, `buffer_view()`, `to_fastpath_tuple`, and `_from_bytes_capsule` in `src/rs/vertebra-py/src/response.rs`.
- Module registration in `src/rs/vertebra-py/src/lib.rs`.
- Native batch submission fast path in `src/rs/vertebra-py/src/asgi/finalize.rs` reading `Bytes` directly without intermediate `PyBytes` copies.
- Rust unit tests inside `src/rs/vertebra-py/src/response.rs`.

Out of scope:
- Python `.pyi` stubs and `_DIRECT_SUBMIT_TYPES` / `_fastpath_core.py` wiring (owned by `ch03:t04`).
- `vertebra-db` `RowWireEncoder` and capsule producer helpers (owned by `ch03:t05`).

## Bounded Read Manifest

- `src/rs/vertebra-py/src/response.rs:1-220`: existing `Response` struct, header extraction helpers, and `PyBuffer` handling.
- `src/rs/vertebra-py/src/lib.rs:1-156`: `m.add_class::<...>()` registration in `_vertebra`.
- `src/rs/vertebra-py/src/asgi/finalize.rs:102-251`: `try_submit_native_special_checked`.
- `src/rs/vertebra-py/src/asgi/finalize.rs:252-416`: `prepare_native_flushed_response` header and body submission into SHM/ring.
- `src/rs/vertebra-db/src/py_async.rs:45-130`: `ShmCapsule` atomic swap ownership ABI pattern mirrored for `RawBytesCapsule`.

## Symbol & Signature Contracts

### `src/rs/vertebra-py/src/response.rs`

1. Define the shared capsule ABI once in `src/rs/vertebra-db/src/py_async.rs`. Import both names in `response.rs`. Keep the payload owner and response methods in `vertebra-py`.
   ```rust
   pub const RAW_BYTES_CAPSULE_NAME: &std::ffi::CStr = c"vertebra.RawBytesCapsule";

   #[repr(C)]
   pub struct RawBytesCapsule {
       pub ptr: *const u8,
       pub len: usize,
       pub ctx: std::sync::atomic::AtomicPtr<std::ffi::c_void>,
       pub drop_fn: unsafe extern "C" fn(*mut std::ffi::c_void),
   }
   ```
   Wrap transferred ownership in a private `struct OwnedCapsuleBytes { ptr: *const u8, len: usize, ctx: *mut c_void, drop_fn: unsafe extern "C" fn(*mut c_void) }` implementing `AsRef<[u8]>`, `Send`, `Sync`, and `Drop`, then build `Bytes::from_owner(owned)` with zero byte copy.
2. Implement both `#[pyclass(module = "vertebra._vertebra", frozen, immutable_type)]` structs:
   - `pub struct RawJsonResponse { payload: Bytes, status: u16, headers: Vec<(Vec<u8>, Vec<u8>)> }` (default media type `b"application/json"`)
   - `pub struct RawMsgPackResponse { payload: Bytes, status: u16, headers: Vec<(Vec<u8>, Vec<u8>)> }` (default media type `b"application/x-msgpack"`, matching `src/py/vertebra/server/_responses.py::_MSGPACK_MEDIA_TYPE` and `src/py/vertebra/framework/params/_markers.py::MsgPackBody`)
3. Expose identical Python API on both classes:
   - `#[new] #[pyo3(signature = (payload, status=200, headers=None))] fn new(py: Python<'_>, payload: &Bound<'_, PyAny>, status: u16, headers: Option<&Bound<'_, PyAny>>) -> PyResult<Self>`
     - Accept `bytes`, `bytearray`, `memoryview`, `str` (UTF-8 encoded for `RawJsonResponse` only; reject `str` with `TypeError` on `RawMsgPackResponse`), or any contiguous C-order PEP 3118 `PyBuffer<u8>`.
     - Validate `100 <= status <= 599` (else `ValueError`).
     - Validate extracted header names and values, including raw byte pairs. Reject CR/LF and invalid HTTP field names before taking ownership of a capsule.
   - `#[classmethod] #[pyo3(signature = (capsule, status=200, headers=None))] fn _from_bytes_capsule(cls: &Bound<'_, PyType>, capsule: &Bound<'_, PyCapsule>, status: u16, headers: Option<&Bound<'_, PyAny>>) -> PyResult<Self>`
     - Validate capsule name equals `RAW_BYTES_CAPSULE_NAME`.
     - Validate `status` and `headers` **before** taking ownership so a validation error leaves the capsule intact for its destructor.
     - Atomically claim ownership via `header.ctx.swap(ptr::null_mut(), Ordering::AcqRel)`; raise `ValueError("RawBytesCapsule already consumed")` if null.
   - `#[getter] fn body(&self) -> &[u8]` (returns `bytes` copy on explicit `.body` access for `Response` compatibility).
   - `#[getter] fn status(&self) -> u16` and `#[getter] fn status_code(&self) -> u16`.
   - `#[getter] fn media_type(&self) -> &'static str` (`"application/json"` / `"application/x-msgpack"`).
   - `#[getter] fn headers(&self) -> Vec<(String, String)>`.
   - `fn __len__(&self) -> usize` and `fn __bytes__<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes>`.
   - `fn buffer_view<'py>(slf: Bound<'py, Self>) -> PyResult<Bound<'py, PyAny>>` returning `PyMemoryView::from(&slf)`.
   - `#[pyo3(signature = (status=None, headers=None))] fn to_fastpath_tuple<'py>(slf: Bound<'py, Self>, status: Option<u16>, headers: Option<&Bound<'py, PyAny>>) -> PyResult<Bound<'py, PyTuple>>`
     - Returns `(resolved_status, resolved_headers_list_of_byte_pairs, view)` where `resolved_headers` always ensures `content-type` is present (`b"application/json"` or `b"application/x-msgpack"` unless caller explicitly supplied `content-type`) and `view` is `Self::buffer_view(slf)?` (a read-only `memoryview` pinning `slf` alive zero-copy so `serialize_fastpath_special_result` preserves its `tuple[int, list[tuple[bytes, bytes]], bytes | memoryview]` contract and hits `Response.from_buffer` without copying).
   - `unsafe fn __getbuffer__(slf: Bound<'_, Self>, view: *mut ffi::Py_buffer, flags: c_int) -> PyResult<()>` and `unsafe fn __releasebuffer__(&self, _view: *mut ffi::Py_buffer)`:
     - Reject `PyBUF_WRITABLE` with `PyBufferError`.
     - Populate `view` via `ffi::PyBuffer_FillInfo(view, slf.as_ptr(), ptr, len, 1, flags)` which handles all PEP 3118 flags, read-only enforcement, `Py_INCREF` ownership on `view.obj`, and free-threaded safety.
4. Expose crate-internal constructors and accessors (`pub(crate) fn from_bytes(payload: Bytes, status: u16, headers: Vec<(Vec<u8>, Vec<u8>)>) -> Self`, `pub(crate) fn payload_bytes(&self) -> &[u8]`, `pub(crate) fn status_code_u16(&self) -> u16`, `pub(crate) fn extra_headers(&self) -> &[(Vec<u8>, Vec<u8>)]`, `pub(crate) fn default_content_type(&self) -> &'static [u8]`) for `asgi/finalize.rs` and `db/cursor.rs`.

5. Preserve ownership through `Response.from_buffer`. Today `extract_buffer_bytes` copies the view. For an exact, full, contiguous view of either raw response, clone its immutable `Bytes` handle after checking the owner, pointer and byte length. Keep snapshot semantics for mutable, sliced or unrelated buffers. A read-only view alone does not imply immutable backing memory.

### `src/rs/vertebra-py/src/lib.rs`

Register `m.add_class::<response::RawJsonResponse>()?;` and `m.add_class::<response::RawMsgPackResponse>()?;` inside `_vertebra`.

### `src/rs/vertebra-py/src/asgi/finalize.rs`

Extend `prepare_native_flushed_response` and `try_submit_native_special_checked` to detect `RawJsonResponse` and `RawMsgPackResponse` via `obj.cast::<RawJsonResponse>()` / `obj.cast::<RawMsgPackResponse>()` and write `payload_bytes()`, `status_code_u16()`, `default_content_type()`, and `extra_headers()` directly into the SHM/ring response submit path with zero `PyBytes` allocation.

Carry immutable bytes through native batch submission. Keep exhaustive matches in the transport and WSGI runners.

Use the same header validation for ordinary response constructors and conditional setters.

## Edge Cases & Error Semantics

- **Empty payload (`b""`)**: `PyBuffer_FillInfo` with `len == 0` must succeed and produce an empty `memoryview` with `len(mv) == 0` and valid non-null pointer (`NonNull::dangling().as_ptr()` when `payload.is_empty()`).
- **Writable buffer request (`memoryview(resp)` write or `PyBUF_WRITABLE`)**: Must raise `BufferError` / `TypeError` without mutating `Bytes`.
- **Capsule double-consume or wrong capsule name**: Raises `ValueError` / `TypeError` with zero double-free; unconsumed capsule frees its buffer when GC collects the `PyCapsule`.
- **Custom `Content-Type` override in `headers`**: If caller passes `("content-type", "application/problem+json")` (case-insensitive), preserve caller header instead of emitting a duplicate `content-type`.
- **Free-threaded Python 3.14t/3.15t**: Both structs are `frozen`, `immutable_type`, `Send + Sync`, and use `PyBuffer_FillInfo` without interior mutability.

## Public-Seam Test Blueprint

- Unit tests in `src/rs/vertebra-py/src/response.rs`:
  - `test_raw_response_view_shares_storage` compares native payload pointers after `Response.from_buffer` and checks lifetime after releasing the original response. Check sliced views and mutable input separately for exact snapshot contents.
  - `test_owned_capsule_bytes_drop_once`: verify `OwnedCapsuleBytes` calls `drop_fn` once when `Bytes` drops and preserves exact byte contents.
  - `test_raw_bytes_capsule_atomic_take_rejects_second_consume`: verify second atomic swap returns null and triggers no double-drop.
  - `test_header_merging_preserves_custom_content_type_and_rejects_crlf`: verify default `application/json` / `application/x-msgpack` injection, custom `Content-Type` preservation, and CR/LF rejection.
  - `test_status_bounds_validation`: verify 99 and 600 fail while 200, 204, 404, 503 succeed.

## Verification

```bash
cargo fmt --manifest-path src/rs/Cargo.toml --all -- --check
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-py --all-targets -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-py response -q
```

## Acceptance Criteria

- [ ] `RawJsonResponse` (`"application/json"`) and `RawMsgPackResponse` (`"application/x-msgpack"`) are exported from `vertebra._vertebra` with PEP 3118 read-only buffer protocol, `buffer_view()`, `memoryview`-returning `to_fastpath_tuple`, and `_from_bytes_capsule`.
- [ ] `asgi/finalize.rs` submits `RawJsonResponse` and `RawMsgPackResponse` directly from `Bytes` without intermediate `PyBytes` allocation.
- [ ] `cargo fmt --check`, `cargo clippy -D warnings`, and `cargo test -p vertebra-py` pass.

## Notes & Discoveries

- Using `ffi::PyBuffer_FillInfo` for `__getbuffer__` avoids manual `shape`/`strides` pointer lifetime bugs under PEP 3118 and handles `PyBUF_WRITABLE` rejection and `Py_INCREF` ownership automatically.
- Returning `slf.buffer_view()` (`memoryview`) as element 2 of `to_fastpath_tuple` keeps `serialize_fastpath_special_result` typed as `tuple[int, list[tuple[bytes, bytes]], bytes | memoryview] | None` and routes straight into `Response.from_buffer` zero-copy across `_responses.py` and every framework extension.
