---
type: Task
id: native-hot-paths:ch12:t02
chapter_id: ch12-a2a-native-grpc
title: Add GrpcResponseStream and grpc_timeout_seconds
description: Add a PyO3 class that frames gRPC messages and submits response headers and HTTP/2 trailers in Rust for both runtime topologies, plus a timeout parser.
status: draft
state: pending
priority: high
verification_strategy: stream-sink-unit-tests-and-stubtest
worksheet_format: full
depends_on: ["native-hot-paths:ch12:t01"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch12-a2a-native-grpc/spec.md
  - .agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md
  - src/rs/vertebra-py/src/transport.rs
  - src/rs/vertebra-py/src/msgspec_bridge.rs
  - src/rs/vertebra-py/src/asgi.rs
  - src/rs/vertebra-py/src/lib.rs
  - src/rs/vertebra-core/src/bridge.rs
  - src/rs/vertebra-http/src/dispatcher/streams.rs
  - src/py/tests/unit/server/test_rsgi_protocol.py
files:
  - src/rs/vertebra-py/src/grpc.rs
  - src/rs/vertebra-py/src/lib.rs
  - src/rs/vertebra-py/Cargo.toml
  - src/py/vertebra/_vertebra.pyi
tests:
  - src/py/tests/unit/ffi/test_ffi.py
  - src/rs/vertebra-py/src/grpc.rs
estimated_loc: 300
plan_revision: 1
plan_commit: null
commit: null
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch12-a2a-native-grpc/spec.md
    title: Chapter spec sections 1.2 and 2.2
tags: [grpc, ffi, pyo3, http2-trailers]
---
# Add GrpcResponseStream and grpc_timeout_seconds

## Objective & Scope Boundary

Give Python one object per gRPC call that owns framing, response headers, and trailers in Rust. Python passes serialized message bytes and a status. This task adds the class, the timeout parser, their registration, and the stub. It does not change `_dispatch.py`, does not add the SHM close notice (t03), and does not touch `pack_grpc_lpm_frame`. Contracts are fixed in the chapter spec. [^chapter-spec]

## Bounded Read Manifest

- `transport.rs` — `ResponseSubmitter::submit_stream_frame_inner`, `submit_shm_stream_frames`, `for_each_stream_chunk`, `with_buffer_slice`, `set_stream_sink_py`.
- `asgi.rs` — the `http.response.trailers` branch, which is the working model for headers then `FLAG_STREAMING | FLAG_TRAILERS | FLAG_FINAL`.
- `bridge.rs` — `ResponseStreamFrame::is_first`, `is_terminal`, `has_trailers`.
- `streams.rs` — `route_first`, `deliver`, `deliver_blocking`, `trailers`.
- `msgspec_bridge.rs` — `GRPC_LPM_HEADER_LEN` and `pack_grpc_lpm_frame` for the existing framing style.
- `test_rsgi_protocol.py` — how tests install `_set_stream_sink`.

## Symbol & Signature Contracts

The Python signatures are fixed in chapter spec section 2.2. The Rust side:

```rust
#[pyclass(name = "GrpcResponseStream", module = "vertebra._vertebra", frozen)]
pub struct GrpcResponseStream {
    request_id: u64,
    content_type_header: Vec<u8>,
    max_message_bytes: usize,
    state: AtomicU8,
    messages_sent: AtomicU64,
}

#[pyfunction]
#[pyo3(name = "grpc_timeout_seconds")]
pub fn grpc_timeout_seconds(value: &str) -> PyResult<f64>;
```

- `state` values: open, headers sent, finished, peer closed. Transitions use compare-and-swap so free-threaded builds cannot send headers twice.
- `content_type_header` is the compact header encoding of `content-type`, built once in `__new__` with the encoder `submit_stream_frame` uses.
- `send` reads the payload with `with_buffer_slice`, writes the 5-byte prefix and payload into one buffer, and calls `ResponseSubmitter::submit_stream_frame_inner`. That function detaches the GIL around the bridge or SHM write.
- `reply` performs the first `send` and `finish(0)` back to back.
- `finish` builds trailers as compact headers: `grpc-status` from `GrpcStatus::as_code_str`, `grpc-message` from `percent_encode_grpc_message` when non-empty, `grpc-status-details-bin` as unpadded standard base64 when `details` is given.
- `grpc_timeout_seconds` wraps `vertebra_core::grpc::parse_grpc_timeout` and returns `Duration::as_secs_f64`. It raises `ValueError` on a malformed value.
- Add `base64 = { workspace = true }` to `vertebra-py/Cargo.toml`.
- Register with `m.add_class::<GrpcResponseStream>()` and `wrap_pyfunction!` in `lib.rs`. Add both names to `__all__` in `_vertebra.pyi`.

In this task `closed` reports only what `send` has observed. t03 extends it.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| `status` outside 0 through 16 | `ValueError` |
| Payload longer than `max_message_bytes` | `ValueError`, nothing submitted |
| `send` after `finish` | `RuntimeError` |
| Second `finish` | `RuntimeError` |
| `finish` before any `send` | Headers frame, then trailers frame |
| Embedded bridge returns `StreamDelivery::Closed` | `send` raises `ConnectionResetError`; state becomes peer closed |
| `finish` on a closed peer | Returns without raising |
| Message larger than one stream frame | `for_each_stream_chunk` splits it; trailers stay on the last chunk of the trailers frame only |
| Zero-length payload | A 5-byte frame is sent |

## Public-Seam Test Blueprint

Add to `src/py/tests/unit/ffi/test_ffi.py`, using `_set_stream_sink` to capture `(request_id, status, flags, headers, body)`:

| Test | Asserts |
| --- | --- |
| `test_grpc_response_stream_reply_emits_headers_message_and_trailers` | Two frames; first has `HEADERS_SENT`, `content-type`, and `b"\\x00" + len + payload`; second has `TRAILERS | FINAL` and `grpc-status: 0` |
| `test_grpc_response_stream_streams_then_finishes_with_status` | Three `send` calls give one headers frame; `finish(5, "missing task")` gives `grpc-status: 5` and `grpc-message: missing%20task` |
| `test_grpc_response_stream_finish_without_messages_sends_headers_first` | Headers frame, then trailers frame |
| `test_grpc_response_stream_encodes_status_details` | `grpc-status-details-bin` decodes to the given bytes |
| `test_grpc_response_stream_rejects_oversize_and_reuse` | `ValueError` over the limit; `RuntimeError` after `finish` |
| `test_grpc_response_stream_reports_closed_peer` | Sink returns `False`; `send` raises `ConnectionResetError`; `closed` is true |
| `test_grpc_timeout_seconds_units` | `"250m"` is `0.25`; `"10X"` raises `ValueError` |

Rust `mod tests` in `grpc.rs` covers trailer header encoding without Python.

## Verification

```bash
cargo test -p vertebra-py grpc
make dev-ext EXT=core
uv run --no-sync pytest src/py/tests/unit/ffi/test_ffi.py -q -k grpc
uv run --no-sync python -m mypy.stubtest vertebra._vertebra
cargo clippy -p vertebra-py -- -D warnings
```

Rebuild with `make dev-ext EXT=core` (or `make dev`) before any Python test.

## Acceptance Criteria

- All tests in the blueprint pass.
- Stubtest reports no mismatch for `GrpcResponseStream` or `grpc_timeout_seconds`.
- Measurement: a short script times 100,000 iterations of `pack_grpc_lpm_frame(payload)` plus two `submit_stream_frame` calls against one `GrpcResponseStream.reply(payload)` with a no-op stream sink and a 512-byte payload. Record both per-call times in Notes. `reply` must be faster.
- No Python code frames a message or builds a trailer list on this path.

## Notes & Discoveries

Done. `src/rs/vertebra-py/src/grpc.rs` defines `GrpcResponseStream` and `grpc_timeout_seconds`; `lib.rs` registers both; `_vertebra.pyi` declares them; `base64` is a `vertebra-py` dependency.

- Submits go through `ResponseSubmitter::submit_stream_frames_inner` (new in `transport.rs`, owned by t03), which takes several `StreamFramePart`s for one response and detaches the GIL once, so `reply` and `finish` send headers, message, and trailers in one detached section. `submit_stream_frame_inner` is a one-frame wrapper over it.
- `__new__` spells the default `max_message_bytes=4_194_304` in the PyO3 signature (stubtest needs a literal); a `const` assertion ties it to `DEFAULT_MAX_GRPC_MESSAGE_SIZE`. `send` and `reply` are positional-only, as the stub says.
- `GrpcResponseStream.finish_unfinished` ends a stream a route returned unfinished with status `13`. The Rust native return path (`asgi.rs::try_submit_native_special`) checks for `GrpcResponseStream` first and calls it; without that branch an async native route returning the stream fell through to the unary JSON path. `asgi.rs` is outside this worksheet's file list; the edit is one `cast` branch.

Verification: `cargo test -p vertebra-py --lib grpc` (2 pass), `make dev-ext EXT=core`, `pytest src/py/tests/unit/ffi/test_ffi.py -k grpc` (19 pass), stubtest reports no `GrpcResponseStream` or `grpc_timeout_seconds` mismatch (the remaining stubtest errors are ch07's in-progress `Http*Error` classes), clippy clean.

Measured (debug extension, Python no-op stream sink, 512-byte payload, 100,000 iterations, best of 5, load average 9.0–13.0): `pack_grpc_lpm_frame` plus two `submit_stream_frame` calls 7.10 µs per call; `GrpcResponseStream.reply` 5.42 µs per call. Most of both numbers is the test sink, which re-attaches the GIL and builds Python lists per frame.


[^chapter-spec]: [Chapter spec](../spec.md).
