---
type: Task
id: "ch06-performance-optimizations:t13"
chapter_id: ch06-performance-optimizations
title: "Hoist SHM_RESPONSE_LOCK once per batch and try lock-free LeaseBroker checkout"
description: "Pre-extract batch items before acquiring SHM_RESPONSE_LOCK once in submit_batch_raw and attempt lock-free try_acquire/try_acquire_in before Arc.clone and py.detach in LeaseBroker."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-py/src/transport.rs:475-510"
  - "src/rs/vertebra-py/src/transport.rs:1042-1115"
  - "src/rs/vertebra-py/src/broker.rs:962-1000"
  - "src/rs/vertebra-py/src/broker.rs:1060-1100"
  - "src/rs/vertebra-core/src/broker/lease.rs:900-930"
  - "src/py/tests/unit/server/test_zero_copy_buffer.py:165-210"
  - "src/py/tests/unit/extensions/broker/test_lease_broker.py:1-120"
files:
  - src/rs/vertebra-py/src/transport.rs
  - src/rs/vertebra-py/src/broker.rs
tests:
  - src/py/tests/unit/server/test_zero_copy_buffer.py
  - src/py/tests/unit/extensions/broker/test_lease_broker.py
estimated_loc: 140
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-py-transport
    resource: src/rs/vertebra-py/src/transport.rs
    title: "PyO3 vectorized SHM response batch submission"
  - id: src-py-broker
    resource: src/rs/vertebra-py/src/broker.rs
    title: "PyO3 LeaseBroker bindings"
  - id: src-core-lease
    resource: src/rs/vertebra-core/src/broker/lease.rs
    title: "Shared-memory lease table timeout accounting"
tags:
  - performance
  - pyo3
  - shm
  - broker
  - rust
completed_at: 2026-12-10T00:55:51Z
blocked_reason: null
---

# Task t13: Hoist `SHM_RESPONSE_LOCK` Once per Batch and Try Lock-Free `LeaseBroker` Checkout

## Objective & Scope Boundary

Eliminate `N + 1` mutex lock and condvar notify cycles per SHM response batch in `src/rs/vertebra-py/src/transport.rs` [^src-py-transport] and eliminate unconditional `Arc.clone` plus `py.detach` GIL transitions on uncontended `LeaseBroker` acquisitions in `src/rs/vertebra-py/src/broker.rs` [^src-py-broker] (`perf-09`, `REQ-18`). Preserve post-`ch01` `SharedCache` names in `broker.rs`. Do not alter `vertebra-core` lease semantics.

## Bounded Read Manifest

- `src/rs/vertebra-py/src/transport.rs:475-510`: Inspect `ResponseSubmitter.submit_flushed_responses` single-lock batch pattern.
- `src/rs/vertebra-py/src/transport.rs:1042-1115`: Inspect `submit_batch_raw` SHM loop acquiring `lock_shm_response` inside `process_one`.
- `src/rs/vertebra-py/src/broker.rs:962-1000`: Inspect `LeaseBroker.acquire` and `LeaseBroker.try_acquire`.
- `src/rs/vertebra-py/src/broker.rs:1060-1100`: Inspect `LeaseBroker.try_acquire_in` and `LeaseBroker.acquire_in`.
- `src/rs/vertebra-core/src/broker/lease.rs:900-930`: Inspect `total_timeouts` increment on exhausted `acquire`.
- `src/py/tests/unit/server/test_zero_copy_buffer.py:165-210` and `src/py/tests/unit/extensions/broker/test_lease_broker.py:1-120`: Inspect existing `submit_batch_raw` and `LeaseBroker` tests.

## Symbol & Signature Contracts

Update `src/rs/vertebra-py/src/transport.rs` [^src-py-transport]:

- Add private helper `fn prepare_raw_body(py: Python<'_>, obj: &Bound<'_, PyAny>) -> PyResult<PreparedRawBody>` that clones `Py<PyBytes>` directly with zero copy when casting `obj` to `PyBytes` succeeds, and falls back to `with_buffer_slice` returning `PreparedRawBody.Owned(s.to_vec())` for `bytearray`, `memoryview`, or custom buffer-protocol objects.
- In `submit_batch_raw(py: Python<'_>, items: &Bound<'_, PyAny>) -> PyResult<()>`, inside the `if let Some(transport) = SHM_TRANSPORT.get()` branch:
  - Short-circuit empty `PyList` / `PyTuple` before allocating.
  - Extract all `(req_id, status, PreparedRawBody, PreparedRawBody)` tuples from `items` into a pre-sized `Vec` BEFORE acquiring `SHM_RESPONSE_LOCK`, so no arbitrary Python `__iter__`, `__next__`, or `__buffer__` callback can execute while `SHM_RESPONSE_LOCK` is held.
  - Acquire `let _shm_guard = lock_shm_response(py);` ONCE outside the write loop.
  - Iterate over the extracted entries calling `send_shm_response_inline_or_detached` for each item. On error, flush `pending` notification before returning `Err(err)`.
  - After the loop finishes, call `flush_shm_response_notification(transport, &mut pending)` once before `_shm_guard` drops.

Update `src/rs/vertebra-py/src/broker.rs` [^src-py-broker]:

- In `LeaseBroker.acquire`:
  - First attempt lock-free checkout via `match self.table.try_acquire(worker_pid, ttl_ns, bind_key_hash)`:
    - `Ok(grant)` -> return `Ok(Some(LeaseGrant.from(grant)))` immediately with zero `Arc.clone` and zero `py.detach`.
    - `Err(BrokerError.PoolExhausted)` -> fall through to the existing `Arc.clone(&self.table)` plus `py.detach` call to `table.acquire(...)` (preserving `total_timeouts` accounting even when `timeout_ms == 0` [^src-core-lease]).
    - `Err(err)` -> return `Err(broker_err_to_py(err))` immediately without detaching.
- In `LeaseBroker.acquire_in`:
  - First attempt lock-free checkout via `match self.table.try_acquire_in(partition, worker_pid, ttl_ns, bind_key_hash)`:
    - `Ok(Some(grant))` -> return `Ok(Some(LeaseGrant.from(grant)))` immediately with zero `Arc.clone` and zero `py.detach`.
    - `Ok(None)` -> fall through to `Arc.clone(&self.table)` plus `py.detach` calling `table.acquire_in(...)` so waiting and `total_timeouts` accounting remain identical.
    - `Err(err)` -> return `Err(broker_err_to_py(err))` immediately without detaching.

## Edge Cases & Error Semantics

- **Deadlock prevention in `submit_batch_raw`**: A custom Python generator passed to `submit_batch_raw` might call `submit_response` re-entrantly inside `__next__` or raise an exception midway through iteration. Because all Python iteration and buffer extraction finish before `lock_shm_response(py)` is acquired, re-entrant submissions cannot deadlock and partial-extraction errors submit zero malformed frames.
- **Zero-copy `PyBytes` in SHM batch**: `PreparedRawBody.PyBytes` holds a `Py<PyBytes>` reference without copying payload bytes while the GIL is held; `as_slice(py)` borrows the immutable `PyBytes` buffer directly into `send_shm_response_inline_or_detached`.
- **RingFull mid-batch**: `send_shm_response_inline_or_detached` still detaches GIL and flushes notification on `TransportError.RingFull` while keeping `_shm_guard` held, matching `submit_flushed_responses`.
- **`LeaseBroker.acquire` with `timeout_ms=0` on full pool**: Because `PoolExhausted` falls through to `table.acquire(...)`, `stats().total_timeouts` increments exactly as before.

## Public-Seam Test Blueprint

Update `src/py/tests/unit/server/test_zero_copy_buffer.py`:

- Test `submit_batch_raw` with `list` and custom generator inputs mixing `bytes`, `bytearray`, `memoryview`, and optional raw compact headers, plus an error raised by the iterator mid-batch confirming clean exception propagation without hanging.

Update `src/py/tests/unit/extensions/broker/test_lease_broker.py`:

- Verify `LeaseBroker.acquire` and `LeaseBroker.acquire_in` succeed immediately when capacity is available, still wait and acquire when a background thread releases an exhausted lease, and still increment `stats().total_timeouts` when `timeout_ms=0` on a full pool.

## Verification

Rebuild the core extension, run Rust and Python unit tests, stubtest, and the broker microbenchmark:

```bash
make dev-ext EXT=core
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-py --all-targets -- -D warnings
uv run --no-sync pytest src/py/tests/unit/server/test_zero_copy_buffer.py src/py/tests/unit/extensions/broker/test_lease_broker.py -q --tb=short
uv run --no-sync python -m mypy.stubtest vertebra._vertebra
uv run --no-sync python -c "from tools.benchmarks.micro import benchmark_broker_lease_checkout; print(benchmark_broker_lease_checkout(iterations=500))"
```

## Acceptance Criteria

- [ ] `submit_batch_raw` acquires `SHM_RESPONSE_LOCK` once per SHM batch after completing Python item extraction.
- [ ] `LeaseBroker.acquire` and `LeaseBroker.acquire_in` return immediately on uncontended `try_acquire`/`try_acquire_in` hits without `Arc.clone` or `py.detach`.
- [ ] Exhausted-pool timeout counters (`total_timeouts`) and blocking waits behave identically.
- [ ] `make dev-ext EXT=core`, Clippy, stubtest, and targeted pytest pass cleanly.

## Notes & Discoveries

- `ShmLeaseTable.acquire` increments `hdr.total_timeouts` when the pool is exhausted even for zero duration (`Duration.ZERO`), so falling through to `table.acquire` on `PoolExhausted` preserves exact metrics.

[^src-py-transport]: `src/rs/vertebra-py/src/transport.rs` — PyO3 vectorized SHM response batch submission.
[^src-py-broker]: `src/rs/vertebra-py/src/broker.rs` — PyO3 LeaseBroker bindings.
[^src-core-lease]: `src/rs/vertebra-core/src/broker/lease.rs` — Shared-memory lease table timeout accounting.
