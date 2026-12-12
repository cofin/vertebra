---
type: Task
id: "ch01:t13"
chapter_id: ch01-wire-routing-discovery
title: "Extend submit_batch_raw for Response, enforce BatchBridge error propagation, align VRE2 24B overhead, update asgi/protocol.rs, and rebuild _vertebra"
description: "Extend submit_batch_raw to accept Response objects with zero-copy Bytes clone on embedded BatchBridge, ensure submit_batch_raw and submit_stream_frame never silently drop or swallow Disconnected on BatchBridge, update STREAM_FRAME_WIRE_OVERHEAD to 24B VRE2, update asgi/protocol.rs to batch.method(), rebuild _vertebra, and run Python FFI tests."
worksheet_format: full
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch01:t09"
  - "ch01:t10"
read_set:
  - "src/rs/vertebra-py/src/transport.rs:35-65"
  - "src/rs/vertebra-py/src/transport.rs:565-655"
  - "src/rs/vertebra-py/src/transport.rs:760-870"
  - "src/rs/vertebra-py/src/transport.rs:1015-1208"
  - "src/rs/vertebra-py/src/asgi/protocol.rs:315-345"
  - "src/py/tests/unit/ffi/test_request_from_parts.py:1-55"
  - "src/py/tests/unit/server/test_zero_copy_buffer.py:150-269"
files:
  - src/rs/vertebra-py/src/transport.rs
  - src/rs/vertebra-py/src/asgi/protocol.rs
tests:
  - src/py/tests/unit/ffi/test_request_from_parts.py
  - src/py/tests/unit/server/test_zero_copy_buffer.py
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
  - src/py/tests/unit/server/test_wsgi.py
  - src/py/tests/unit/server/test_rsgi_protocol.py
estimated_loc: 110
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: ea60b4a6
sources:
  - id: py-transport
    resource: "repo:src/rs/vertebra-py/src/transport.rs::submit_batch_raw"
    title: "PyO3 transport submission and BatchBridge path"
  - id: ring-pair
    resource: "repo:src/rs/vertebra-core/src/transport/ring_pair.rs::RESPONSE_HEADER_SIZE"
    title: "24-byte VRE2 response frame header"
tags:
  - pyo3
  - transport
  - wire-protocol
  - batch-bridge
  - rust
completed_at: 2026-12-12T22:46:22Z
blocked_reason: null
---

# Task ch01:t13 — Extend submit_batch_raw for Response, enforce BatchBridge error propagation, align VRE2 24B overhead, update asgi/protocol.rs, and rebuild _vertebra

## Objective & Scope Boundary

Prepare `src/rs/vertebra-py/src/transport.rs` and `src/rs/vertebra-py/src/asgi/protocol.rs` for the 2-function PyO3 submit collapse, perform the serialized `_vertebra` extension rebuild (`make dev-ext EXT=core`), and verify all Rust and Python FFI bindings added across `ch01:t08`–`ch01:t13`:

1. Update `STREAM_FRAME_WIRE_OVERHEAD` in `transport.rs` to use `vertebra_core::transport::ring_pair::RESPONSE_HEADER_SIZE` (`24` bytes for `VRE2`, `#359`) and remove the obsolete `u16::MAX` header limit check in `submit_stream_frames_inner` (retaining the `max_payload` check)[^ring-pair].
2. Extend `submit_batch_raw` so each element of `items` may be EITHER a `Response` pyclass instance (cloning its Rust `Bytes` body without copying on `BatchBridge` and encoding its headers compactly) OR a 3/4-tuple `(request_id, status, body[, headers_raw])`[^py-transport].
3. Guarantee `submit_batch_raw` and `submit_stream_frame` NEVER silently return `Ok(())` without delivering to `SHM_TRANSPORT` or `BatchBridge`, and always surface `TransportError::Disconnected` / uninitialized transport as `PyRuntimeError` (`StreamDelivery::Closed` as `PyConnectionResetError`).
4. Update `src/rs/vertebra-py/src/asgi/protocol.rs:323-332` (`AsgiProtocol::error_context`) to widen its return type to `(Option<&str>, Option<&str>, u64)` and read HTTP method via `batch.method(*index)` (`#346`).
5. Run `make dev-ext EXT=core` and verify Python FFI tests (`Request` custom methods + Litestar path normalization, `submit_batch_raw` with `Response` + tuples, `BatchBridge` error propagation, `AsgiScope`, `WSGI`, `RSGI`, `Router`, `discovery_withdraw`).

Do NOT modify `submit_raw_response` or rewrite `test_zero_copy_buffer.py`'s `submit_raw_response` tests here: `submit_results`, `submit_response`, `submit_response_raw`, and `submit_raw_response` (plus `init_transport` sizing parameters) are deleted cleanly in `ch01:t19` after Python callers migrate.

## Bounded Read Manifest

- `src/rs/vertebra-py/src/transport.rs:35-65` — `STREAM_FRAME_WIRE_OVERHEAD = 22` constant (change to `RESPONSE_HEADER_SIZE`).
- `src/rs/vertebra-py/src/transport.rs:565-655` — `submit_stream_frames_inner` validation and `BatchBridge::submit_stream_frame` error mapping.
- `src/rs/vertebra-py/src/transport.rs:760-870` — `default_max_stream_frame_payload`, `submit_stream_frame`.
- `src/rs/vertebra-py/src/transport.rs:1015-1208` — `extract_batch_tuple_parts`, `submit_batch_raw_shm`, `submit_batch_raw`.
- `src/rs/vertebra-py/src/asgi/protocol.rs:315-345` — `AsgiProtocol::error_context` (`batch.node(*index).method_name()` at line 326).
- `src/py/tests/unit/server/test_zero_copy_buffer.py:150-269` — `submit_batch_raw` tests (note line 258 `match=` string for `TypeError`).

## Symbol & Signature Contracts

### `src/rs/vertebra-py/src/transport.rs`

- Replace `const STREAM_FRAME_WIRE_OVERHEAD: usize = 22;` with `use vertebra_core::transport::ring_pair::RESPONSE_HEADER_SIZE;` and use `RESPONSE_HEADER_SIZE` (`24`) in `default_max_stream_frame_payload()` and docstrings.
- In `submit_batch_raw_shm` and `submit_batch_raw`:
  - Check `if let Ok(py_resp) = item.cast::<Response>()` BEFORE tuple casting:
    - On SHM: borrow `resp`, encode headers via `encode_headers_compact(&resp.headers)`, push `PreparedRawBody::Bytes(resp.body.clone())` (or owned copy) without extra Python buffer copies.
    - On `BatchBridge`: borrow `resp`, clone `resp.body.clone()` (O(1) reference-count increment on `Bytes`), compact-encode `resp.headers`, and push `BridgeResponse`.
  - Otherwise parse 3/4-tuple via `extract_batch_tuple_parts(&item)?`.
  - Update error message when an item is neither `Response` nor tuple: `PyTypeError::new_err("submit_batch_raw items must be Response instances or 3/4-tuples")`.
- Ensure `submit_batch_raw` and `submit_stream_frames_inner` propagate every `TransportError` from `BatchBridge` as `PyRuntimeError` and `StreamDelivery::Closed` as `PyConnectionResetError`, and raise `PyRuntimeError` whenever neither `SHM_TRANSPORT` nor `BatchBridge` is initialized.
- Leave `submit_raw_response` untouched here (deleted in `ch01:t19`).

### `src/rs/vertebra-py/src/asgi/protocol.rs`

- Update `AsgiProtocol::error_context(&self)` (lines 323–332) to return `(Option<&str>, Option<&str>, u64)` and return `Some(batch.method(*index))` instead of `Some(batch.node(*index).method_name())`.

## Edge Cases & Error Semantics

- `submit_batch_raw([Response(200, b"hi", [("x-a", "1")], 1), (2, 201, b"ok")])` accepts mixed `Response` instances and raw tuples in one batch without extra copies.
- `submit_batch_raw` with an empty list `[]` returns `None` immediately without error.
- `submit_batch_raw` with writable `bytearray` or writable `memoryview` copies bytes before releasing the GIL so subsequent caller mutation cannot corrupt delivered payloads.
- `submit_stream_frame` when no stream sink is registered on `BatchBridge` raises `RuntimeError` (propagating `TransportError::Disconnected`) rather than silently succeeding.
- `max_stream_frame_payload()` matches `RingPair::create(RingPairConfig::default()).max_stream_frame_payload()` with 24-byte `VRE2` header overhead.

## Public-Seam Test Blueprint

- Rebuild native `_vertebra` once via `make dev-ext EXT=core`.
- Extend Python tests:
  - `src/py/tests/unit/ffi/test_request_from_parts.py`: verify custom HTTP methods (`PROPFIND`, `PURGE`, `TRACE`, `CONNECT`) on `Request.from_parts`, Litestar normalization on `Request.path` (`"/users//42/"` -> `"/users/42"`) with untouched `Request.raw_path` (`b"/users//42/"`).
  - `src/py/tests/unit/server/test_zero_copy_buffer.py`: update the `TypeError` match at line 258 to match `"submit_batch_raw items must be Response instances or 3/4-tuples"`, add tests for `submit_batch_raw` accepting `Response` objects and mixed `[Response, tuple]` batches and `submit_stream_frame` raising `RuntimeError` on disconnected stream sink, and assert `max_stream_frame_payload()` matches 24B `VRE2` (leaving legacy `submit_raw_response` / `submit_response_raw` tests intact until `ch01:t19` deletes those exports).
  - `src/py/tests/unit/server/test_wsgi.py` and `test_rsgi_protocol.py`: add custom method (`PROPFIND`) round-trip assertions.
  - Run `test_hotpath_dispatch_and_freethreaded.py` verifying `drive_native_batch` 2..=6 tuples and `TopicSubscription` native finalize.

## Verification

```bash
make dev-ext EXT=core
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-py --all-targets -- -D warnings
uv run --no-sync pytest src/py/tests/unit/ffi/test_request_from_parts.py src/py/tests/unit/server/test_zero_copy_buffer.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py src/py/tests/unit/server/test_wsgi.py src/py/tests/unit/server/test_rsgi_protocol.py -q --tb=short
```

## Acceptance Criteria

- `submit_batch_raw` handles both `Response` instances (zero-copy `Bytes` clone) and 3/4-tuples across SHM and `BatchBridge`.
- Zero silent drops occur on `submit_batch_raw` or `submit_stream_frame` across SHM or `BatchBridge`.
- Zero `method_name()` calls remain anywhere in `vertebra-py`.
- `STREAM_FRAME_WIRE_OVERHEAD` aligns with 24-byte `VRE2` (`RESPONSE_HEADER_SIZE`).
- `make dev-ext EXT=core` succeeds and all five Python test modules pass with zero failures.

## Notes & Discoveries

- `submit_results`, `submit_response`, `submit_response_raw`, and `submit_raw_response` remain exported until `ch01:t19` deletes them after Python callers migrate in `ch01:t15`–`ch01:t18`.
- `src/py/vertebra/_vertebra.pyi` still types `submit_batch_raw` for tuple sequences until `ch01:t19` updates `_vertebra.pyi`; Python tests passing `Response` instances use `cast("Any", ...)` to keep mypy/pyright clean without touching undeclared files.
- Full workspace `make lint` was skipped to avoid auto-fixing undeclared files and failing `stubtest` before `ch01:t19` updates `_vertebra.pyi`; targeted `cargo fmt --check`, `cargo clippy -p vertebra-py --all-targets -- -D warnings`, `ruff check`, `ruff format --check`, `mypy`, and `pyright` all passed with zero errors on touched files.
- `make dev-ext EXT=core` was executed with `UV_CACHE_DIR=/tmp/uv-cache` inside the sandbox due to a read-only `~/.cache/uv`.
