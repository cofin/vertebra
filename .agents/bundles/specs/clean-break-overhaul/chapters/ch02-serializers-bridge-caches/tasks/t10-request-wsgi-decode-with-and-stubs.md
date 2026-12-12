---
type: Task
id: "ch02:t10"
chapter_id: ch02-serializers-bridge-caches
title: "Expose Request.decode_with & WsgiInput.decode_with and update _vertebra.pyi stubs"
description: "Add Request.decode_with and WsgiInput.decode_with PyO3 methods backed by msgspec_bridge::decode_with_*, pass ptr::null_mut() from WsgiInput.decode_pydantic_json so unread slices build PyMemoryView_FromMemory without reading post-EOF __getbuffer__, update _vertebra.pyi, and add Python-side integration tests."
worksheet_format: full
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch02:t03"
  - "ch02:t05"
  - "ch02:t06"
  - "ch02:t09"
  - "ch02:t14"
  - "ch02:t15"
  - "ch02:t16"
  - "ch02:t17"
  - "ch02:t18"
  - "ch02:t19"
  - "ch02:t20"
  - "ch02:t21"
  - "ch02:t22"
  - "ch02:t23"
  - "ch02:t24"
  - "ch02:t25"
read_set:
  - "src/rs/vertebra-py/src/request.rs:380-435"
  - "src/rs/vertebra-py/src/wsgi/input.rs:1-45"
  - "src/rs/vertebra-py/src/wsgi/input.rs:150-247"
  - "src/py/vertebra/_vertebra.pyi:268-285"
  - "src/py/vertebra/_vertebra.pyi:560-582"
  - "src/py/tests/unit/server/test_zero_copy_buffer.py:150-190"
files:
  - src/rs/vertebra-py/src/request.rs
  - src/rs/vertebra-py/src/wsgi/input.rs
  - src/py/vertebra/_vertebra.pyi
tests:
  - src/py/tests/unit/server/test_zero_copy_buffer.py
estimated_loc: 145
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 8a0d5302
sources:
  - id: py-request
    resource: "repo:src/rs/vertebra-py/src/request.rs::Request"
    title: "PyO3 Request zero-copy decode methods"
  - id: py-wsgi-input
    resource: "repo:src/rs/vertebra-py/src/wsgi/input.rs::WsgiInput"
    title: "PyO3 WsgiInput zero-copy decode methods"
  - id: py-stubs
    resource: "repo:src/py/vertebra/_vertebra.pyi"
    title: "Native _vertebra extension type stubs"
tags:
  - rust
  - pyo3
  - zero-copy
  - stubs
completed_at: 2026-12-12T21:12:05Z
blocked_reason: null
---

## Objective & Scope Boundary

Expose `Request.decode_with(decoder)` and `WsgiInput.decode_with(decoder)` over zero-copy PEP 3118 `memoryview` buffers, and fix `WsgiInput.decode_pydantic_json` to pass `ptr::null_mut()` to `decode_pydantic_from_buffer` so buffer-accepting validators receive a `PyMemoryView_FromMemory(rem)` view over the unread bytes instead of a post-EOF 0-byte `WsgiInput::__getbuffer__` view[^py-request][^py-wsgi-input]. Update `src/py/vertebra/_vertebra.pyi` with typed signatures[^py-stubs]. Run the serialized `make dev-ext EXT=core` extension rebuild and `python -m mypy.stubtest vertebra._vertebra` check in Step 4 (isolated from concurrent Python pytest workers). Add Python integration tests in `src/py/tests/unit/server/test_zero_copy_buffer.py` covering `#340` and `#341` (`decode_with`, `ColumnPermutationPlan`, `GenericAlias`/`UnionType` caching, `kw_len > 32` mappings, `KeyError` vs `RuntimeError`, and Pydantic `memoryview`/zero-copy decoding).

Out of scope: `Request.from_parts` / `TransportNode` layout changes (`ch01`) and FastAPI `CompiledRoute` adoption (`ch02:t12`).

## Bounded Read Manifest

- `src/rs/vertebra-py/src/request.rs:380-435` — `Request::decode_msgspec`, `decode_pydantic_json`, `decode_grpc`, `decode_grpc_frames`.
- `src/rs/vertebra-py/src/wsgi/input.rs:1-45, 150-247` — `WsgiInputSource` enum (`Snapshot { batch, index }` and `Owned(Bytes)`), `WsgiInput::decode_*` methods, and `WsgiInput::__getbuffer__`.
- `src/py/vertebra/_vertebra.pyi:268-285, 560-582` — `Request` and `WsgiInput` decode stubs.
- `src/py/tests/unit/server/test_zero_copy_buffer.py:150-190` — zero-copy buffer protocol tests.

## Symbol & Signature Contracts

1. **`src/rs/vertebra-py/src/request.rs`**[^py-request]:
   - Add method right after `decode_msgspec`:
     ```rust
     pub fn decode_with<'py>(
         slf: Bound<'py, Self>,
         decoder: &Bound<'py, PyAny>,
     ) -> PyResult<Bound<'py, PyAny>> {
         let py = slf.py();
         crate::msgspec_bridge::decode_with_from_buffer(py, slf.as_ptr(), decoder)
     }
     ```
2. **`src/rs/vertebra-py/src/wsgi/input.rs`**[^py-wsgi-input]:
   - Add `decode_with`:
     ```rust
     pub fn decode_with<'py>(
         &mut self,
         py: Python<'py>,
         decoder: &Bound<'py, PyAny>,
     ) -> PyResult<Bound<'py, PyAny>> {
         let data = self.source.as_slice();
         let remaining = &data[self.pos.min(data.len())..];
         self.pos = data.len();
         crate::msgspec_bridge::decode_with_from_slice(py, remaining, decoder)
     }
     ```
   - In `WsgiInput::decode_pydantic_json` (`src/rs/vertebra-py/src/wsgi/input.rs:167-181`): keep `WsgiInputSource` (`Snapshot { batch, index }` and `Owned(Bytes)`) and `source_clone` pinning the unread byte range `rem = &source_clone.as_slice()[start..]`, and pass `ptr::null_mut()` instead of `slf.as_ptr()` to `crate::msgspec_bridge::decode_pydantic_from_buffer(py, ptr::null_mut(), validator_or_type, rem)`. Because `borrow.pos = len` runs before calling `decode_pydantic_from_buffer`, `WsgiInput::__getbuffer__` (`src/rs/vertebra-py/src/wsgi/input.rs:224`) would yield an empty 0-byte view if `slf.as_ptr()` were passed; passing `ptr::null_mut()` lets `decode_pydantic_from_buffer` build `PyMemoryView_FromMemory(rem)` directly over the exact unread bytes for both unread (`start == 0`) and partially read (`start > 0`) inputs.
3. **`src/py/vertebra/_vertebra.pyi`**[^py-stubs]:
   - Add to both `Request` (after `decode_pydantic_json`) and `WsgiInput` (after `decode_pydantic_json`):
     ```python
     def decode_with[T](self, /, decoder: Callable[[Buffer], T]) -> T: ...
     ```
   - Verify `mypy.stubtest vertebra._vertebra` passes with zero signature mismatches.

## Edge Cases & Error Semantics

- **Empty body on `Request.decode_with` / `WsgiInput.decode_with`**: Passes an empty read-only `memoryview(b"")` to `decoder`, propagating any `msgspec.DecodeError` or caller exception cleanly without panicking.
- **Partially read `WsgiInput`**: `wsgi_in.read(2)` followed by `wsgi_in.decode_with(dec)` decodes only the remaining unread bytes and advances `pos` to EOF.
- **Non-callable `decoder`**: `PyObject_Vectorcall` raises `TypeError` cleanly and decrefs the temporary `memoryview`.
- **Fallback for `pydantic_core` validator passed to `request.decode_with`**: Note `request.decode_with` invokes `decoder(memoryview)` directly (ideal for `msgspec.json.Decoder(T).decode`, `msgspec.msgpack.Decoder(T).decode`, or custom PEP 3118 decoders); Pydantic callers continue using `request.decode_pydantic_json(Model)` (or `decode_with` with a buffer-accepting wrapper).

## Public-Seam Test Blueprint

In `src/py/tests/unit/server/test_zero_copy_buffer.py`:
- Verify `Request.decode_with(msgspec.json.Decoder(MyStruct).decode)` and `WsgiInput.decode_with(msgspec.msgpack.Decoder(MyStruct).decode)` decode zero-copy, verify the callable receives a read-only `memoryview`, verify partially read `WsgiInput` decodes the remaining unread bytes, and verify non-callable arguments raise `TypeError`.
- Verify `Request.decode_msgspec(list[MyStruct])` and `Request.decode_msgspec(MyStruct | OtherStruct)` work across repeated calls and dynamic `defstruct` classes collect under `gc.collect()`.
- Verify `Request.decode_pydantic_json(PydanticModel)`, `WsgiInput(raw_bytes).decode_pydantic_json(PydanticModel)`, partially read `wsgi_in.read(2); wsgi_in.decode_pydantic_json(custom_buffer_validator)` (verifying the buffer-accepting validator receives the non-empty unread `memoryview`, never a 0-byte post-EOF view), and `Request.decode_grpc(PydanticModel, "json")` all decode valid payloads and raise `pydantic.ValidationError` on invalid payloads.
- Verify `hydrate_rows_vectorcall` hydrates identity-ordered, permuted-column, trailing-default, middle-default, `kw_only=True`, and 40-field `Mapping` rows cleanly, and propagates `RuntimeError` raised inside custom `Mapping.__getitem__`.

## Verification

```bash
make dev-ext EXT=core
cargo fmt --manifest-path src/rs/Cargo.toml --all -- --check
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-py --all-targets -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-py -q
uv run --no-sync python -m mypy.stubtest vertebra._vertebra
uv run --no-sync ruff check src/py/vertebra/_vertebra.pyi src/py/tests/unit/server/test_zero_copy_buffer.py
uv run --no-sync pytest src/py/tests/unit/server/test_zero_copy_buffer.py -q --tb=short
```

## Acceptance Criteria

- `Request.decode_with` and `WsgiInput.decode_with` are exposed, documented in `_vertebra.pyi`, and pass `mypy.stubtest vertebra._vertebra`.
- `WsgiInput.decode_pydantic_json` passes `ptr::null_mut()` to `decode_pydantic_from_buffer` so unread and partially read byte ranges construct a non-empty `PyMemoryView_FromMemory(rem)` view without touching post-EOF `WsgiInput::__getbuffer__`.
- All Rust tests, `python -m mypy.stubtest vertebra._vertebra`, ruff, and Python zero-copy buffer tests exit `0`.

## Notes & Discoveries

- `ch02` runs before `ch01-wire-routing-discovery` (`ch01` depends on `ch02`), and `ch01` later edits `TransportNode` initialization near `src/rs/vertebra-py/src/request.rs:207` and submit/router stubs in `src/py/vertebra/_vertebra.pyi`. Placing `decode_with` adjacent to `decode_msgspec` (`src/rs/vertebra-py/src/request.rs:392`, `src/py/vertebra/_vertebra.pyi:284, 578`) keeps diffs cleanly separated across the sequential chapter handoff.
- `ch02:t10` runs alone in Step 4 by depending on all Step 2 and Step 3 leaf tasks (`ch02:t03`, `ch02:t05`, `ch02:t06`, `ch02:t09`, and `ch02:t14` through `ch02:t25`), while Step 5 tasks (`t07`, `t11`, `t12`, `t13`) depend on `ch02:t10`. This DAG barrier keeps `make dev-ext EXT=core` from overwriting `_vertebra*.so` during concurrent Python pytest imports of `vertebra._vertebra`.
