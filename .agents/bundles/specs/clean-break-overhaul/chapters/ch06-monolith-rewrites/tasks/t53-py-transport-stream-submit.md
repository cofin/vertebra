---
type: Task
id: "ch06:t53"
chapter_id: ch06-monolith-rewrites
title: "Split vertebra-py/src/transport.rs into transport/{mod,stream,submit,tests}.rs, rebuild _vertebra, and run stubtest"
description: "Convert post-ch05 vertebra-py/src/transport.rs into transport/{mod,stream,submit,tests}.rs in one cohesive job preserving #[cfg(test)] TestBridgeGuard and lock_test_bridge re-exports, rebuild _vertebra after all Python pytest tasks complete, and verify stubtest."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: characterization
depends_on:
  - "ch06:t13"
read_set:
  - "src/rs/vertebra-py/src/transport.rs:30-95"
  - "src/rs/vertebra-py/src/transport.rs:355-410"
  - "src/rs/vertebra-py/src/transport.rs:540-605"
  - "src/rs/vertebra-py/src/transport.rs:830-890"
  - "src/rs/vertebra-py/src/transport.rs:1485-1535"
files:
  - src/rs/vertebra-py/src/transport.rs
  - src/rs/vertebra-py/src/transport/mod.rs
  - src/rs/vertebra-py/src/transport/stream.rs
  - src/rs/vertebra-py/src/transport/submit.rs
  - src/rs/vertebra-py/src/transport/tests.rs
tests:
  - src/rs/vertebra-py/src/transport/tests.rs
estimated_loc: 280
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: c39a5785
sources:
  - id: py-transport
    resource: "repo:src/rs/vertebra-py/src/transport.rs::submit_batch_raw"
    title: "PyO3 unary batch and streaming response submission"
tags:
  - refactoring
  - rust
  - pyo3
  - modularity
---

# Task ch06:t53 — Split vertebra-py/src/transport.rs into transport/{mod,stream,submit,tests}.rs, rebuild _vertebra, and run stubtest

## Objective & Scope Boundary

Convert post-`ch05` `src/rs/vertebra-py/src/transport.rs` into `src/rs/vertebra-py/src/transport/{mod,stream,submit,tests}.rs` in a single pass (incorporating deferred `ch06:t52`), preserving all upstream `ch01` (2-function submit surface, `VRE2` 24B overhead, `BatchBridge` error propagation), `ch04` (waiter-guarded SHM CV wake, `TestResponseSink`), and `ch05` (dead function deletions) changes[^py-transport]. Runs solo in Step 14 strictly after ALL Python `pytest` tasks (`t01`–`t33`) and ALL `vertebra-core` splits (`t42`–`t50`) complete, and strictly before `vertebra-http` (`t34`–`t40`) and `vertebra-postgres` (`t54`–`t55`) start, so `make dev-ext EXT=core` never races with Python tests or downstream Rust crates.

## Bounded Read Manifest

- `src/rs/vertebra-py/src/transport.rs:30-95` — `SHM_TRANSPORT`, `ShmResponseLock`, `ShmResponseGuard`, wire overhead constants, `shm_transport_initialized`.
- `src/rs/vertebra-py/src/transport.rs:355-410` — `ResponseSubmitter`, `with_buffer_slice`, `map_shm_submit_err`, `send_shm_response_inline_or_detached`, `submit_bridge_responses`, `submit_batch_raw`, `TestResponseSink`.
- `src/rs/vertebra-py/src/transport.rs:540-605` and `:830-890` — `StreamFramePart`, `closed_streams`, stream payload sizing, chunk iteration, `submit_stream_frame`, `set_stream_sink_py`, `submit_shm_stream_frames`.
- `src/rs/vertebra-py/src/transport.rs:1485-1535` — `#[cfg(test)] pub(crate) struct TestBridgeGuard`, `pub(crate) fn lock_test_bridge()`, and `#[cfg(test)] mod tests`.

## Contracts & Edge Cases

- `src/rs/vertebra-py/src/transport/stream.rs`:
  - Own `StreamFramePart`, `pub(crate) mod closed_streams`, stream payload sizing, chunk iteration, `max_stream_frame_payload`, `submit_stream_frame`, `set_stream_sink_py`, `send_shm_stream_frame_detached`, and `submit_shm_stream_frames`.
- `src/rs/vertebra-py/src/transport/submit.rs`:
  - Own `with_buffer_slice`, `map_shm_submit_err`, `send_shm_response_inline_or_detached`, `submit_bridge_responses`, `ResponseSubmitter`, `extract_batch_tuple_parts`, `prepare_raw_body`, `submit_batch_raw_shm`, `submit_batch_raw`, `TestResponseSink` (post-`ch04`), `flush_shm_response_notification`, and `send_shm_response_detached`.
- `src/rs/vertebra-py/src/transport/tests.rs`:
  - Own `TestBridgeGuard`, `lock_test_bridge`, and the extracted `mod tests` body with `use super::*;`.
- `src/rs/vertebra-py/src/transport/mod.rs`:
  - Keep `SHM_TRANSPORT`, `ShmResponseLock`, `ShmResponseGuard`, `init_transport`, `get_batch`, `get_request_notify_fd`, `clear_request_notification`, `try_get_batch`, `prepare_request_sleep`, `cancel_request_sleep`, wire overhead constants, and `pub use` / `pub(crate) use` re-exports from `stream` and `submit`.
  - Add `#[cfg(test)] mod tests;` and `#[cfg(test)] pub(crate) use tests::{lock_test_bridge};` so `src/rs/vertebra-py/src/wsgi/runner.rs:1079`, `src/rs/vertebra-py/src/rsgi/http.rs:1327`, and `src/rs/vertebra-py/src/asgi/finalize.rs:875` continue calling `crate::transport::lock_test_bridge()` without changes.
- Delete `src/rs/vertebra-py/src/transport.rs` atomically.
- Preserve GIL release discipline (`py.detach(|| ...)`) on every blocking SHM ring send and condition-variable wait.
- Rebuild `_vertebra` via `make dev-ext EXT=core` and run `mypy.stubtest vertebra._vertebra` plus `cargo test -p vertebra-py`.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| Full `vertebra-py` Rust tests and `lock_test_bridge` callers | Run `cargo test -p vertebra-py` | All transport, ASGI, WSGI, and RSGI tests compile and pass |
| Native extension rebuild and stubtest | Run `make dev-ext EXT=core` and `python -m mypy.stubtest vertebra._vertebra` | Zero stub drift or missing exports |
| Clippy and formatting | Run file-scoped `rustfmt --edition 2024 --check` and `cargo clippy -p vertebra-py --all-targets -- -D warnings` | Zero warnings |

## Verification

```bash
rustfmt --edition 2024 --check src/rs/vertebra-py/src/transport/mod.rs src/rs/vertebra-py/src/transport/stream.rs src/rs/vertebra-py/src/transport/submit.rs src/rs/vertebra-py/src/transport/tests.rs
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-py --all-targets -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-py -q
make dev-ext EXT=core
uv run --no-sync python -m mypy.stubtest vertebra._vertebra
```

## Acceptance Criteria

- `vertebra-py/src/transport.rs` is deleted and replaced by `transport/{mod,stream,submit,tests}.rs`.
- All `crate::transport::*` exports and `#[cfg(test)] pub(crate) use tests::{lock_test_bridge};` stay identical.
- `rustfmt`, `cargo clippy`, `cargo test -p vertebra-py`, `make dev-ext EXT=core`, and `mypy.stubtest vertebra._vertebra` pass.

Only lock_test_bridge is consumed outside tests.rs. Keep the guard with its implementation.
