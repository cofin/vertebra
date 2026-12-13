---
type: Task
id: "ch04:t20"
chapter_id: ch04-runtime-drivers-ingress-perf
title: "Native Rust AsgiStreamChannel pyclass and stubs"
description: "Implement native Rust AsgiStreamChannel in vertebra-py/src/asgi/protocol.rs with bounded watermarks, SSE encoding, and EmptyAwaitable fast paths, exported in lib.rs and _vertebra.pyi."
worksheet_format: full
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04:t18"
read_set:
  - "src/rs/vertebra-py/src/asgi/protocol.rs:310-420"
  - "src/rs/vertebra-py/src/asgi/protocol.rs:720-810"
  - "src/rs/vertebra-py/src/asgi/awaitables.rs:1-93"
  - "src/rs/vertebra-core/src/py_async.rs:398-451"
  - "src/rs/vertebra-py/src/async_bridge.rs:1-55"
  - "src/rs/vertebra-py/src/lib.rs:1-140"
  - "src/py/vertebra/_vertebra.pyi:120-260"
  - "src/py/vertebra/server/_asgi/_queues.py:605-702"
files:
  - src/rs/vertebra-py/src/asgi/protocol.rs
  - src/rs/vertebra-py/src/lib.rs
  - src/py/vertebra/_vertebra.pyi
tests:
  - src/py/tests/unit/server/test_asgi_native_channel.py
estimated_loc: 235
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: e7d3d730
sources:
  - id: asgi-protocol-rs
    resource: "repo:src/rs/vertebra-py/src/asgi/protocol.rs::AsgiProtocol"
    title: "Native Rust ASGI protocol state machine"
  - id: asgi-queues
    resource: "repo:src/py/vertebra/server/_asgi/_queues.py::AsgiStreamQueuePair"
    title: "Bounded ASGI stream queue pair contract"
tags:
  - asgi
  - pyo3
  - streaming
---

# ch04:t20 — Native Rust `AsgiStreamChannel` Pyclass and Stubs

## Objective & Scope Boundary

Implement a native Rust `AsgiStreamChannel` pyclass in `src/rs/vertebra-py/src/asgi/protocol.rs`, exported in `lib.rs` and typed in `_vertebra.pyi`[^asgi-protocol-rs][^asgi-queues]. Provide bounded inbound and outbound queues with watermark backpressure, non-suspending `EmptyAwaitable` (`get_empty_awaitable`) and existing `vertebra_core::py_async::ReadyAwaitable` (`ready_ok`) fast returns without adding a duplicate awaitable pyclass, ASGI validation, and native SSE encoding. Do not edit `_asgi/_queues.py`, `_mount_pipeline.py`, or run `make dev-ext EXT=core` in this task (`ch04:t22` runs the serialized `make dev-ext EXT=core` rebuild and executes `test_asgi_native_channel.py`, and `ch04:t21` / `ch04:t23` wire Python consumers directly onto `AsgiStreamChannel`).

## Bounded Read Manifest

- `src/rs/vertebra-py/src/asgi/protocol.rs:310-420` — `AsgiProtocol` state machine and `EmptyAwaitable` helpers.
- `src/rs/vertebra-py/src/asgi/protocol.rs:720-810` — `#[pymethods]` for `AsgiProtocol`.
- `src/rs/vertebra-py/src/asgi/awaitables.rs:1-93` — `EmptyAwaitable` and `get_empty_awaitable`.
- `src/rs/vertebra-core/src/py_async.rs:398-451` and `src/rs/vertebra-py/src/async_bridge.rs:1-55` — existing `ReadyAwaitable` and `ready_ok` already registered on `vertebra._vertebra`.
- `src/rs/vertebra-py/src/lib.rs:1-140` — PyO3 module class exports.
- `src/py/vertebra/_vertebra.pyi:120-260` — ASGI class stubs (`AsgiProtocol`, `EmptyAwaitable`).
- `src/py/vertebra/server/_asgi/_queues.py:605-702` — exact backpressure watermark semantics and `_encode_sse_message`.

## Symbol & Signature Contracts

1. **`#[pyclass(name = "AsgiStreamChannel", frozen, immutable_type)] pub struct AsgiStreamChannel` (`src/rs/vertebra-py/src/asgi/protocol.rs`)**:
   - Internal state under `Mutex<ChannelState>` (`inbound: VecDeque<Py<PyAny>>`, `outbound: VecDeque<Py<PyAny>>`, `inbound_waiters: VecDeque<Py<PyAny>>`, `outbound_waiters: VecDeque<Py<PyAny>>`, `put_inbound_waiters: VecDeque<Py<PyAny>>`, `put_outbound_waiters: VecDeque<Py<PyAny>>`, `resume_waiters: VecDeque<Py<PyAny>>`, `maxsize: usize`, `high_watermark: usize`, `low_watermark: usize`, `send_paused: bool`, `closed: bool`).
   - Constructor: `#[new] #[pyo3(signature = (maxsize = 256, *, high_watermark = 192, low_watermark = 64))] fn new(maxsize: usize, high_watermark: usize, low_watermark: usize) -> Self` clamping `bounded_max = maxsize.max(1)`, `high = high_watermark.clamp(1, bounded_max)`, `low = low_watermark.min(high.saturating_sub(1))`.
   - Fast-path awaitable methods (returning existing `get_empty_awaitable(py)?.into_any()` or `vertebra_db::py_async::ready_ok(py, item)?.into_any()` synchronously when buffer has space/items, and creating an `asyncio.Future` on the running loop only when genuinely suspended):
     - `fn push_inbound(&self, py: Python<'_>, message: Py<PyAny>) -> PyResult<Py<PyAny>>`
     - `fn push_inbound_nowait(&self, py: Python<'_>, message: Py<PyAny>) -> PyResult<()>`
     - `fn receive(&self, py: Python<'_>) -> PyResult<Py<PyAny>>` (returns next inbound event, or `{"type": "http.disconnect"}` immediately once `closed` and `inbound.is_empty()`).
     - `fn send(&self, py: Python<'_>, message: Py<PyAny>) -> PyResult<Py<PyAny>>` (enqueues outbound event, sets `send_paused = true` when `outbound.len() >= high_watermark`).
     - `fn pop_outbound(&self, py: Python<'_>) -> PyResult<Py<PyAny>>` (dequeues outbound event, clears `send_paused` and resolves `resume_waiters` when `outbound.len() <= low_watermark`).
     - `fn wait_until_send_resumed(&self, py: Python<'_>) -> PyResult<Py<PyAny>>` (returns `get_empty_awaitable(py)` immediately when `!send_paused`).
     - `fn close_inbound(&self, py: Python<'_>) -> PyResult<()>` (marks closed and resolves any pending `inbound_waiters` with `{"type": "http.disconnect"}`).
   - Properties: `maxsize -> usize`, `is_send_paused -> bool`, `inbound_size -> usize`, `outbound_size -> usize`, `closed -> bool`.
   - Static/module helper: `#[pyfunction] pub fn encode_sse_message(py: Python<'_>, message: &Bound<'_, PyDict>) -> PyResult<Py<PyBytes>>` implementing exact wire SSE formatting (`comment`, `id`, `event`, `retry`, `data` with CR/LF/NUL sanitization matching `_encode_sse_message`).
2. **Module export & stubs (`lib.rs`, `_vertebra.pyi`)**:
   - Export `AsgiStreamChannel` and `encode_sse_message` in `lib.rs` and declare full signatures in `_vertebra.pyi`. Do NOT add a duplicate `ReadyAwaitable` pyclass (`vertebra_core::py_async::ReadyAwaitable` is already exported via `src/rs/vertebra-py/src/async_bridge.rs:47`).

## Edge Cases & Error Semantics

- **Full queue backpressure**: When `outbound.len() >= maxsize`, `send()` suspends on a future that resolves as soon as `pop_outbound()` frees a position; cancelled waiter futures are skipped safely when waking the next waiter.
- **High/low watermark hysteresis**: `is_send_paused` flips `True` at `outbound_size >= high_watermark` and stays `True` until `outbound_size <= low_watermark`, preventing producer thrash.
- **Disconnect wake**: Calling `close_inbound()` wakes all suspended `receive()` futures with `{"type": "http.disconnect"}`.
- **SSE sanitization**: `\r`, `\n`, and `\x00` are stripped from `id` and `event` fields; empty message with all fields absent returns `b""`.

## Public-Seam Test Blueprint

- Create `src/py/tests/unit/server/test_asgi_native_channel.py` (executed against rebuilt `_vertebra` at `ch04:t22`) testing:
  - Default `maxsize == 256` and fast-path `push_inbound`/`receive` and `send`/`pop_outbound` without suspending when buffer has capacity.
  - Watermark pause/resume (`high_watermark` / `low_watermark`) and `wait_until_send_resumed`.
  - `maxsize` blocking backpressure and cancelled-waiter recovery.
  - `close_inbound` waking pending `receive()` with `http.disconnect`.
  - `encode_sse_message` parity on multi-line data, comments, retry, CR/LF/NUL stripping, and empty payloads.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-py --locked -q
uv run --no-sync ruff check src/py/vertebra/_vertebra.pyi src/py/tests/unit/server/test_asgi_native_channel.py
```

## Acceptance Criteria

- [ ] `AsgiStreamChannel` (reusing `EmptyAwaitable` and existing `vertebra_core::py_async::ReadyAwaitable` via `ready_ok`) and `encode_sse_message` are implemented in Rust, exported in `lib.rs`, and declared cleanly in `_vertebra.pyi`.
- [ ] Uncontended channel operations return ready awaitables without allocating `asyncio.Future` objects, while backpressure, `maxsize`, and watermark hysteresis match `AsgiStreamQueuePair`.
- [ ] `cargo test -p vertebra-py` and Ruff pass cleanly (`make dev-ext EXT=core`, `mypy.stubtest vertebra._vertebra`, and `test_asgi_native_channel.py` run at the serialized `ch04:t22` rebuild checkpoint).

## Notes & Discoveries

- Reuses existing `vertebra_core::py_async::ReadyAwaitable` (`vertebra_db::py_async::ready_ok`, already registered in `src/rs/vertebra-py/src/async_bridge.rs:47`) and `crate::asgi::awaitables::get_empty_awaitable` (`EmptyAwaitable`) to eliminate Python coroutine frame allocation on every uncontended ASGI send/receive without duplicating awaitable classes.
