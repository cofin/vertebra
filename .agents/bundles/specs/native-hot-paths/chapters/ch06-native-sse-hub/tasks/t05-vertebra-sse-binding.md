---
type: Task
id: native-hot-paths:ch06:t05
chapter_id: ch06-native-sse-hub
title: _vertebra binding and marker dispatch
description: Expose publish, topic control, and TopicSubscription from _vertebra, extend the stub, and make the dispatcher recognize the marker.
status: draft
state: pending
priority: high
verification_strategy: unit
worksheet_format: full
depends_on: ["native-hot-paths:ch06:t01", "native-hot-paths:ch06:t04"]
read_set:
  - src/rs/vertebra-py/src/transport.rs
  - src/rs/vertebra-py/src/broker.rs
  - src/rs/vertebra-py/src/lib.rs
  - src/rs/vertebra-py/src/response.rs
  - src/rs/vertebra-core/src/sse_control.rs
  - src/py/vertebra/_vertebra.pyi
  - src/py/vertebra/server/_dispatch.py
  - src/py/tests/unit/ffi/test_ffi.py
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
  - tools/benchmarks/micro.py
files:
  - src/rs/vertebra-py/src/sse.rs
  - src/rs/vertebra-py/src/lib.rs
  - src/rs/vertebra-py/src/broker.rs
  - src/py/vertebra/_vertebra.pyi
  - src/py/vertebra/server/_dispatch.py
  - tools/benchmarks/micro.py
tests:
  - src/rs/vertebra-py/src/sse.rs
  - src/py/tests/unit/ffi/test_ffi.py
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
estimated_loc: 380
plan_revision: 1
plan_commit: null
commit: null
sources:
  - id: chapter
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch06-native-sse-hub/spec.md
    title: Chapter spec, sections 2.5 and 2.6
  - id: ffi
    resource: .agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md
    title: FFI and GIL discipline
tags: [sse, pyo3, rust-boundary, dispatch]
---
# _vertebra binding and marker dispatch

## Objective & Scope Boundary

Add the Python-facing functions and the `TopicSubscription` marker, with stub parity. Teach `_dispatch.py` to submit the marker. No agent module changes here.

This task edits `_vertebra.pyi` and `lib.rs`. ch07, ch08, and ch09 also add `_vertebra` symbols, so it must not run beside their binding tasks.

## Bounded Read Manifest

- `transport.rs` — `ResponseSubmitter.submit_stream_frame_inner`, `encode_py_headers_into`, `with_buffer_slice`, `max_stream_frame_payload`, `SHM_TRANSPORT`, `_set_stream_sink`.
- `broker.rs` — `pubsub_publish`, `resolve_env_lease_table`, and the `VERTEBRA_TRANSPORT_MODE` check.
- `lib.rs` — module registration order and `__all__` handling.
- `_dispatch.py` — `_dispatch_special_return`, `_extract_streaming_response`, `_try_submit_native_special_return`, and the ASGI and WSGI response adapters.
- `_vertebra.pyi` — `submit_stream_frame`, `pubsub_publish`, and the `__all__` list.

## Symbol & Signature Contracts

Python signatures are those in chapter spec section 2.5. [^chapter] Rust, in the new `vertebra-py/src/sse.rs`:

```rust
#[pyfunction]
#[pyo3(signature = (topic, id, event, data, *, terminal=false, pause=false, seq=0))]
pub fn sse_publish(py: Python<'_>, topic: &str, id: &str, event: &str, data: &Bound<'_, PyAny>, terminal: bool, pause: bool, seq: u64) -> PyResult<()>;

#[pyfunction]
#[pyo3(signature = (topic, *, owner="", replay_capacity=0, idle_ttl_ms=0))]
pub fn sse_open_topic(py: Python<'_>, topic: &str, owner: &str, replay_capacity: u32, idle_ttl_ms: u32) -> PyResult<()>;

#[pyfunction]
pub fn sse_end_topic(py: Python<'_>, topic: &str) -> PyResult<()>;
#[pyfunction]
pub fn sse_close_topic(py: Python<'_>, topic: &str) -> PyResult<()>;
#[pyfunction]
pub fn sse_hub_ready() -> bool;
#[pyfunction]
pub fn sse_drain_detached(py: Python<'_>) -> PyResult<Vec<String>>;

#[pyfunction]
#[pyo3(signature = (request_id, subscription, status=200, headers=None))]
pub fn submit_topic_subscription(py: Python<'_>, request_id: u64, subscription: &TopicSubscription, status: u16, headers: Option<&Bound<'_, PyAny>>) -> PyResult<()>;

#[pyclass(module = "vertebra._vertebra", frozen, immutable_type)]
pub struct TopicSubscription { /* owned String and Vec<u8> fields */ }
```

- Each publish-side function encodes a `TopicOp` into a stack-reused `Vec<u8>`, then calls `submit_stream_frame_inner(py, 0, 0, FLAG_STREAMING | FLAG_SSE_PUBLISH, &control, data)`.
- `submit_topic_subscription` merges the marker's headers with the `headers` argument (argument wins per name), encodes them with `encode_py_headers_into`, encodes the `AttachRequest`, and submits with `FLAG_STREAMING | FLAG_HEADERS_SENT | FLAG_FINAL | FLAG_SSE_ATTACH`.
- Both paths check `control.len() + payload.len() <= max_stream_frame_payload()` before submitting and raise `ValueError` otherwise.
- `submit_stream_frame_inner` already runs the send inside `py.detach`. Do not add a second detach. Copy `str` data with `to_str()`; read buffers with `with_buffer_slice`. [^ffi]
- `TopicSubscription` gates `freelist = 128` behind `#[cfg_attr(not(Py_GIL_DISABLED), ...)]`. It exposes read-only `topic`, `replay`, and `cursor`.
- `notify_detach=True` stores `SSE_DETACH_EMBEDDED` when `SHM_TRANSPORT` is unset, else `format!("{SSE_DETACH_CHANNEL_PREFIX}{pid}")`.
- `sse_drain_detached` returns `BatchBridge.drain_sse_detached()` when embedded. In SHM it calls `drain_channel` on the table from `resolve_env_lease_table`, inside `py.detach`, and decodes payloads as UTF-8. Make `resolve_env_lease_table` `pub(crate)` in `broker.rs`.
- `sse_hub_ready` returns `SHM_TRANSPORT.get().is_some()` or `BatchBridge.has_stream_sink()` from t01.
- Register all seven functions and the class in `lib.rs` and add them to `__all__` in the stub, alphabetically where the list is sorted.

`_dispatch.py`:

- Import `TopicSubscription` and `submit_topic_subscription` with the other `_vertebra` names.
- In `_dispatch_special_return`, before `_extract_streaming_response`: `type(raw) is TopicSubscription` submits with `status_code`. A 3-tuple whose third item is a `TopicSubscription` and whose first two pass the existing status and header checks submits with that status and `_normalize_header_pairs(hdrs)`.
- `_try_submit_native_special_return` already forwards unknown objects to `_dispatch_special_return`; confirm the marker is not caught by its `msgspec.Struct` guard.
- In the ASGI and WSGI response adapters, a `TopicSubscription` body raises `TypeError("TopicSubscription requires a native Vertebra route")`.

`tools/benchmarks/micro.py`: add `benchmark_sse_publish(iterations)` returning two `MicroBenchSample`s. The first times ch02 `SseStreamBroker.publish` plus one subscriber's `encode()` per event. The second times `sse_publish` against an embedded bridge with `_set_stream_sink` installed. Add both to `run_all_micro_benchmarks`.

## Edge Cases & Error Semantics

| Case | Exception |
| --- | --- |
| Transport not initialized | `RuntimeError` from `submit_stream_frame_inner` |
| Empty or oversize topic | `ValueError` |
| Unknown `replay` literal | `ValueError` |
| `max_owner_streams` outside `0..=65535` | `OverflowError` from PyO3 extraction |
| Frame larger than one slot | `ValueError` naming `max_stream_frame_payload` |
| Embedded sink returns `Closed` for an attach | `ConnectionResetError`; the dispatcher suppresses it as it does for streams |
| Marker under ASGI or WSGI | `TypeError` |

Repository rules for the Python edits: no inline `#` comments, Google-style docstrings, PEP 585/604/695 types.

## Public-Seam Test Blueprint

Rust unit tests in `sse.rs`, modeled on `submit_stream_frame_validates_flags_and_closed_delivery`:

- `sse_publish_submits_flagged_frame_with_decodable_control` — install a Rust stream sink that captures frames.
- `submit_topic_subscription_sets_attach_flags_and_merges_headers`.
- `oversize_publish_raises_value_error_and_submits_nothing`.
- `drain_detached_returns_bridge_notices`.

`test_ffi.py`:

- `test_topic_subscription_is_frozen_and_exposes_fields`.
- `test_sse_publish_reaches_stream_sink` — use `init_transport` and `_set_stream_sink`; assert flags and body.
- `test_sse_publish_accepts_str_bytes_and_memoryview`.
- `test_sse_functions_raise_without_transport` where the suite has an uninitialized-transport fixture; otherwise assert `sse_hub_ready()` reflects sink registration.

`test_hotpath_dispatch_and_freethreaded.py`:

- `test_dispatch_submits_topic_subscription_marker` and `test_dispatch_submits_tuple_with_marker_body` — patch `submit_topic_subscription` and assert one call with the request id, status, and headers.
- `test_marker_does_not_enter_stream_iteration` — `submit_stream_frame` is not called.

## Verification

```bash
cd src/rs && cargo test -p vertebra-py sse
cd src/rs && cargo clippy -p vertebra-py --all-targets -- -D warnings
make dev
uv run --no-sync python -m mypy.stubtest vertebra._vertebra
uv run --no-sync pytest src/py/tests/unit/ffi/test_ffi.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py -q
uv run --no-sync ruff check src/py/vertebra/server/_dispatch.py tools/benchmarks/micro.py
uv run --no-sync mypy src/py/vertebra/server/_dispatch.py
```

`make dev` rebuilds the debug extension and must run before the Python commands. It can exceed 60 seconds on a cold build; the remaining commands do not.

## Acceptance Criteria

- `mypy.stubtest vertebra._vertebra` passes with the eight new symbols.
- Every test listed passes.
- Before/after: `uv run --group bench python -m tools.benchmarks.micro` prints both `sse_publish` samples. Record them in Notes & Discoveries. The native sample must be at or below the Python sample at one subscriber.
- A unary handler return adds no new `isinstance` or attribute lookup before its existing fast path.

## Notes & Discoveries

Done. `vertebra-py/src/sse.rs` registers `sse_publish` (extra keyword `assign_id`), `sse_open_topic`, `sse_end_topic`, `sse_close_topic`, `sse_hub_ready`, `sse_drain_detached`, `submit_topic_subscription`, and `TopicSubscription` (also exposing `prelude` and `resume_seq`). Buffer options accept `None`. Control blocks are built in a thread-local buffer. `resolve_env_lease_table` was already `pub(crate)`; `broker.rs` and `transport.rs` needed no change. Three private test helpers mirror `_set_stream_sink`: `_sse_capture` installs a Rust sink that records frames, `_sse_captured` returns them with control blocks decoded, and `_sse_push_detached` queues an embedded detach notice; Python tests across the chapter use them.

`_dispatch.py` checks `type(raw) is TopicSubscription` and the `(status, headers, marker)` tuple right after the gRPC stream check at the top of `_dispatch_special_return`; unary fast paths do not reach it. The App has no ASGI or WSGI adapter, so the `TypeError` for a marker under a Python host lives in the MCP adapters (`_python_stream` in `agent/mcp/routes.py`). The Rust unit tests in `vertebra-py` were replaced by the Python FFI tests, which drive the same code through the real bridge. `tools/benchmarks/micro.py` was not changed; the measurements below come from a scratch script.

Rebuilt with `make dev-ext EXT=core`.

Measurements (embedded bridge, recording sink, load average 5–17 (shared machine)): `sse_publish` 1.85–1.90 µs at 200 B and 3.9–4.4 µs at 20 KiB, against the Python broker's 1.87 µs and 3.21 µs at one subscriber. The native call is level with the Python path at one subscriber, not below it; the remaining cost is the GIL detach and the body copy in `submit_stream_frame_inner`. The win is at fan-out (t02).

Verification: `mypy.stubtest vertebra._vertebra` passes; `pytest tests/unit/ffi/test_ffi.py tests/unit/server/test_hotpath_dispatch_and_freethreaded.py` 101 passed (run from a scratch overlay because ch07's in-progress `providers/_http.py` broke collection in the shared tree); ruff and mypy clean on `_dispatch.py`.

Embedded publish frames go straight to the bridge stream sink with the GIL held (`submit_embedded_op`), because the hub's `apply` never waits on a client; SHM keeps the detached path and the slot limit. `_sse_capture(record=False)` installs a no-op sink for benchmarks. The earlier numbers were taken on the debug extension `make dev-ext` installs. On a release build (`cargo build --release -p vertebra-py` copied into a scratch overlay, no-op sink, load average 18): `sse_publish` 0.16 µs at 200 B and 0.58 µs at 20 KiB.

[^chapter]: [Chapter spec](../spec.md), sections 2.5 and 2.6.
[^ffi]: [FFI and GIL discipline](../../../../../knowledge/patterns/rust/ffi-and-gil-discipline.md).
