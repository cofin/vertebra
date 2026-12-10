---
type: Task
id: "ch06-performance-optimizations:t11"
chapter_id: ch06-performance-optimizations
title: "Fast-path msgspec.Struct checks and bind JSONSerializer._encoder.encode in ASGI finalize"
description: "Skip four Python hasattr probes for ordinary msgspec.Struct returns in try_submit_native_special and cache JSONSerializer.default()._encoder.encode directly in prepare_native_flushed_response."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-py/src/asgi/finalize.rs:52-188"
  - "src/py/vertebra/server/_dispatch.py:494-510"
  - "src/py/vertebra/server/_responses.py:837-848"
  - "src/py/vertebra/utils/serializers/_json.py:40-72"
  - "src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py:1-120"
files:
  - src/rs/vertebra-py/src/asgi/finalize.rs
tests:
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
estimated_loc: 95
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-py-finalize
    resource: src/rs/vertebra-py/src/asgi/finalize.rs
    title: "PyO3 native response finalization and error formatting"
  - id: src-server-responses
    resource: src/py/vertebra/server/_responses.py
    title: "Special return classification predicate"
  - id: src-serializers-json
    resource: src/py/vertebra/utils/serializers/_json.py
    title: "JSONSerializer default encoder instance"
tags:
  - performance
  - pyo3
  - serialization
  - rust
---

# Task t11: Fast-Path `msgspec.Struct` Checks and Bind `JSONSerializer._encoder.encode` in ASGI Finalize

## Objective & Scope Boundary

Eliminate 4 Python `hasattr` lookups per `msgspec.Struct` handler return and remove 3 Python wrapper function calls on every native JSON response (`perf-04`, `REQ-18`) in `src/rs/vertebra-py/src/asgi/finalize.rs` [^src-py-finalize]. Do not modify `prepare_native_error_response` or `ProtocolFinalizer.log_error` (owned by `t14`).

## Bounded Read Manifest

- `src/rs/vertebra-py/src/asgi/finalize.rs:52-188`: Inspect `ENCODE_JSON_BYTES_FN`, `try_submit_native_special`, and `prepare_native_flushed_response`.
- `src/py/vertebra/server/_dispatch.py:494-510` and `src/py/vertebra/server/_responses.py:837-848`: Inspect the exact Python rule classifying special `msgspec.Struct` subclasses (`BackgroundResponse` or defining `to_fastpath_tuple`).
- `src/py/vertebra/utils/serializers/_json.py:40-72`: Inspect `JSONSerializer.default()._encoder.encode`.
- `src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py:1-120`: Inspect native batch dispatch tests.

## Symbol & Signature Contracts

Update `src/rs/vertebra-py/src/asgi/finalize.rs` [^src-py-finalize]:

- Add `static MSGSPEC_STRUCT_TYPE: PyOnceLock<Py<PyType>>` (from `pyo3.sync` and `pyo3.types`), initialized lazily by importing `msgspec`, reading `Struct`, casting to `PyType`, and calling `unbind()`.
- In `try_submit_native_special`:
  - Right after the primitive fast checks (`None`, `bytes`, `str`, `bytearray`, `memoryview`, `Response`, `dict`, `list`, `bool`, `int`, `float`) and `GrpcResponseStream`:
  - Check `struct_type = MSGSPEC_STRUCT_TYPE.get_or_try_init(...)`.
  - If `raw.is_instance(struct_type.bind(py))?`:
    - Inspect `raw_type = raw.get_type()`.
    - Check `raw_type.hasattr(pyo3.intern!(py, "to_fastpath_tuple"))? || raw_type.hasattr(pyo3.intern!(py, "iter_tasks"))?` directly on the class type (never compare `raw_type.name() == "BackgroundResponse"` so subclasses of `BackgroundResponse` match cleanly).
    - If neither holds, return `Ok(SpecialOutcome.NotSpecial)` immediately without probing `__aiter__`, `buffer_view`, `status_code`, or `status`, and without calling Python `_try_submit_native_special_return`.
    - If either holds, call `TRY_SUBMIT_NATIVE_SPECIAL_FN`, where `_try_submit_native_special_return` confirms `_is_background_response(raw)` via `isinstance` or `to_fastpath_tuple` and returns `False` for unrelated user structs.
- In `prepare_native_flushed_response` (lines 165-171):
  - Initialize `ENCODE_JSON_BYTES_FN` directly to the bound C method `JSONSerializer.default()._encoder.encode`:
    - Import `vertebra.utils.serializers._json`, call `JSONSerializer.default()`, read `getattr("_encoder")`, read `getattr("encode")`, and cache the bound `Py<PyAny>` in `ENCODE_JSON_BYTES_FN`.
    - Call `encode_fn.bind(py).call1((raw,))?` directly so every native JSON return invokes `msgspec.json.Encoder.encode` in a single C call.

## Edge Cases & Error Semantics

- **`msgspec.Struct` with a `status` or `status_code` data field**: A user model such as `class Order(msgspec.Struct): status: str` previously matched `raw.hasattr("status")` and made an unnecessary Python FFI call to `_try_submit_native_special_return` before returning `False`. With the type-level struct fast path, it returns `SpecialOutcome.NotSpecial` in Rust and serializes directly to JSON.
- **Special `msgspec.Struct` responses and subclasses (`InertiaHttpResponse`, `BackgroundResponse`)**: `InertiaHttpResponse` defines `to_fastpath_tuple` and `BackgroundResponse` (plus any user subclass) inherits `iter_tasks`, so both route to `_try_submit_native_special_return`. An unrelated user struct defining `iter_tasks` receives `False` from `_try_submit_native_special_return` and still serializes as JSON.
- **Custom fallback types (`datetime`, `date`, `Decimal`, `UUID`)**: Because `JSONSerializer.default()._encoder` is constructed with `enc_hook=_normalize_supported_value` [^src-serializers-json], calling `_encoder.encode` directly preserves every custom fallback conversion identically to `encode_json_bytes`.
- **Encoding error propagation**: If `_encoder.encode(raw)` raises `TypeError` for an unserializable object, `prepare_native_flushed_response` returns `Err(err)` cleanly as before.

## Public-Seam Test Blueprint

Update `src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py`:

- Add an async handler test driven via `drive_native_batch` returning:
  1. A plain `msgspec.Struct` containing a `status: str` and `status_code: int` field (confirming JSON serialization with HTTP 200 and zero call into `_try_submit_native_special_return`).
  2. A `msgspec.Struct` with `datetime` and `UUID` fields (confirming `JSONSerializer._encoder` `enc_hook` parity).
  3. An `InertiaHttpResponse` (confirming `to_fastpath_tuple` special handling stays intact).
  4. A `BackgroundResponse` and a `class CustomBackgroundResponse(BackgroundResponse): pass` subclass (confirming deferred background task execution stays intact for both base and subclass structs).

## Verification

Rebuild the core extension, run targeted tests, stubtest, and microbenchmark:

```bash
make dev-ext EXT=core
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-py --all-targets -- -D warnings
uv run --no-sync pytest src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py -q --tb=short
uv run --no-sync python -m mypy.stubtest vertebra._vertebra
uv run --no-sync python -c "from tools.benchmarks.micro import benchmark_dispatch_compiled_batch; print(benchmark_dispatch_compiled_batch(iterations=500))"
```

## Acceptance Criteria

- [ ] Plain `msgspec.Struct` returns (including structs with `status` or `status_code` fields) return `SpecialOutcome.NotSpecial` in Rust without running the 4 `hasattr` probes or calling Python `_try_submit_native_special_return`.
- [ ] `InertiaHttpResponse`, `BackgroundResponse`, and `BackgroundResponse` subclasses continue routing through special-return submission.
- [ ] `ENCODE_JSON_BYTES_FN` binds `JSONSerializer.default()._encoder.encode` directly and preserves custom `enc_hook` serialization.
- [ ] `make dev-ext EXT=core`, Clippy, stubtest, and targeted pytest pass cleanly.

## Notes & Discoveries

- This matches `_is_potential_special_return` in `src/py/vertebra/server/_responses.py:843-845` [^src-server-responses], keeping sync and async native return classification aligned.

[^src-py-finalize]: `src/rs/vertebra-py/src/asgi/finalize.rs` — PyO3 native response finalization and error formatting.
[^src-server-responses]: `src/py/vertebra/server/_responses.py` — Special return classification predicate.
[^src-serializers-json]: `src/py/vertebra/utils/serializers/_json.py` — JSONSerializer default encoder instance.
