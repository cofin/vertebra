---
type: Task
id: "ch08-rust-runtime:t20"
chapter_id: ch08-rust-runtime
title: "Stop returning encoded frames from submit_raw_response"
description: "PA-21: submit_raw_response stops encoding ResponseSlot frames for its return value and returns None; delete ResponseSlot, AsgiRunner.last_trailer_frames, and the tests that pinned the returned bytes."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: regression_tdd
depends_on:
  - "ch08-rust-runtime:t01"
  - "ch08-rust-runtime:t08"
  - "ch08-rust-runtime:t12"
  - "ch08-rust-runtime:t24"
read_set:
  - "src/rs/vertebra-py/src/transport.rs::submit_raw_response"
  - "src/rs/vertebra-core/src/transport/mod.rs::encode_headers_compact"
  - "src/rs/vertebra-core/src/ipc.rs::ResponseSlot"
  - src/rs/vertebra-core/tests/it/shm_streaming.rs
  - "src/py/vertebra/server/_asgi/_runner.py::AsgiRunner._emit_trailers"
  - "src/py/vertebra/server/_asgi/_runner.py::AsgiRunner.last_trailer_frames"
  - "src/py/vertebra/_vertebra.pyi::submit_raw_response"
  - "src/py/tests/unit/ffi/test_ffi.py::test_submit_stream_frame_splits_payload_above_max_stream_frame_payload"
files:
  - src/rs/vertebra-py/src/transport.rs
  - src/rs/vertebra-core/src/transport/mod.rs
  - src/rs/vertebra-core/src/ipc.rs
  - src/rs/vertebra-core/src/lib.rs
  - src/rs/vertebra-core/tests/it/shm_streaming.rs
  - src/py/vertebra/server/_asgi/_runner.py
  - src/py/vertebra/_vertebra.pyi
  - src/py/tests/unit/ffi/test_ffi.py
  - src/py/tests/unit/server/test_zero_copy_buffer.py
  - src/py/tests/unit/server/test_asgi_scope_and_extensions.py
  - CHANGELOG.md
tests:
  - src/py/tests/unit/ffi/test_ffi.py
  - src/py/tests/unit/server/test_zero_copy_buffer.py
  - src/py/tests/unit/server/test_asgi_scope_and_extensions.py
  - src/rs/vertebra-core/tests/it/shm_streaming.rs
estimated_loc: 300
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
last_verified_at: "2026-12-06T09:25:00Z"
last_verified_commit: 87bb6702
verification_evidence: "PA-21 submit_raw_response->None, generic encode_headers_compact, 0 ResponseSlot/last_trailer_frames hits, stubtest + 119 Python tests pass"
updated_at: "2026-12-06T09:25:00Z"
commit: 87bb6702
sources:
  - id: scout-rust-runtime
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md
    title: "Scout audit: Rust Runtime Crates (finding 6)"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Owner Approval Register row PA-21"
tags:
  - rust
  - hot-path
  - pyo3
  - public-change
---

# Stop returning encoded frames from submit_raw_response

## Objective & Scope Boundary

`submit_raw_response` encodes every frame twice: a `ResponseSlot` frame returned to Python, and compact headers sent over SHM or the bridge [^scout-rust-runtime]. The only production reader of the return value is `AsgiRunner._emit_trailers`, which stores it in `last_trailer_frames`. Return `None` and drop the second encode. Class: `behavior_change`, public; implements PA-21 [^root-spec].

## Bounded Read Manifest

- `transport.rs::submit_raw_response`: unary branch (`ResponseSlot::encode_raw_parts_into` then `send_shm_response_detached`) and the chunked loop (encode, then `submit_shm_stream_frames` or `bridge.submit_stream_frame`).
- `ipc.rs::ResponseSlot`, `RESPONSE_SLOT_HEADER_LEN`, `IpcError`, and the `FLAG_*` constants.
- `_runner.py`: `_last_trailer_frames` slot, `last_trailer_frames` property, `_emit_trailers`.
- Tests: `test_ffi.py::test_submit_stream_frame_splits_payload_above_max_stream_frame_payload` and `::test_submit_raw_response_copies_writable_buffer_before_mutation`; `test_zero_copy_buffer.py::test_submit_raw_response_unary_and_auto_chunked_streaming` and the `flags=2` call near the storage handler test; `test_asgi_scope_and_extensions.py::test_asgi_trailers_forwarded_to_native_response`.

## Contracts & Edge Cases

- New signature: `submit_raw_response(request_id, status, headers, body, flags=FLAG_FINAL, slot_capacity=16384) -> None`. `_vertebra.pyi` changes `-> list[bytes]` to `-> None`.
- **P0 optimization (`transport/mod.rs:2050`):** generalize `pub fn encode_headers_compact<K: AsRef<[u8]>, V: AsRef<[u8]>>(headers: &[(K, V)]) -> Vec<u8>` so `submit_raw_response` passes `&headers` directly with zero intermediate `2*N + 1` `Vec<u8>` allocations and skips encoding empty subsequent chunk headers.
- The unary branch sends `headers_raw` and the body slice without building a `ResponseSlot` frame. The chunked loop computes chunk boundaries from `slot_capacity` and header overhead with arithmetic, not by encoding.
- Chunk boundaries, flags per chunk, and SHM and bridge delivery stay identical; the `_set_stream_sink` capture proves it.
- Delete `ResponseSlot`, `RESPONSE_SLOT_HEADER_LEN`, and `IpcError` if no production caller remains; keep `FLAG_*` constants that other code uses. Delete the `ResponseSlot` tests in `tests/it/shm_streaming.rs`, and delete the file if nothing else remains.
- Delete `AsgiRunner.last_trailer_frames` and the `_last_trailer_frames` slot; `_emit_trailers` calls the function without storing a result.
- Rewrite `test_asgi_trailers_forwarded_to_native_response` to monkeypatch `vertebra.server._asgi._runner._native_submit_raw_response` and assert the request id, status, trailer pairs, and `FLAG_TRAILERS | FLAG_FINAL`.
- Rewrite the chunked assertions in `test_ffi.py` and `test_zero_copy_buffer.py` onto the `_set_stream_sink` capture. Delete assertions that only decoded the returned bytes.
- Keep the writable-buffer copy behavior; rewrite its test to mutate the buffer after the call and assert the sink received the original bytes.
- `_runner.py` is ordered cleanly after `ch01-server-runtime` via `depends_on_chapters: ["ch01-server-runtime"]`; `transport/mod.rs` is ordered cleanly after `t12` and before `t21`.
- Hot path: run `make bench-micro` before and after; revert on regression beyond the `make bench-check` threshold.
- Run `make dev-ext EXT=core` and the `_vertebra` stubtest before Python tests.
- Add a `CHANGELOG.md` entry: `submit_raw_response` returns `None`; `AsgiRunner.last_trailer_frames` is removed.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Return value | `submit_raw_response(1, 200, [], b"x")` | Returns `None`. |
| Chunked delivery | 6-byte body, `slot_capacity=64`, streaming flags, sink installed | First frame has `HEADERS_SENT`, last has `FINAL`; joined bodies equal input. |
| Writable buffer | `bytearray` mutated after the call | Sink holds the original bytes. |
| Trailers | ASGI app sending trailers | Patched submit receives `FLAG_TRAILERS \| FLAG_FINAL` and both trailer pairs. |
| Stub | `mypy.stubtest vertebra._vertebra` | Pass. |

## Verification

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-core -p vertebra-py -p vertebra-http --all-targets --quiet
make dev-ext EXT=core && uv run --no-sync python -m mypy.stubtest vertebra._vertebra
uv run --no-sync pytest src/py/tests/unit/ffi/test_ffi.py src/py/tests/unit/server/test_zero_copy_buffer.py src/py/tests/unit/server/test_asgi_scope_and_extensions.py -q --tb=short
```

## Acceptance Criteria

- `git grep -n 'ResponseSlot\|last_trailer_frames' -- src` returns no hits.
- Bench numbers before and after are in the commit message, within threshold.
- The CHANGELOG entry exists.

[^scout-rust-runtime]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md` — Scout audit: Rust Runtime Crates (finding 6).
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Owner Approval Register row PA-21.
