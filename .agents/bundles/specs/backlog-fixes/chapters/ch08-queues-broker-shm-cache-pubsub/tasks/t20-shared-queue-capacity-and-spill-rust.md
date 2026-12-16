---
type: Task
id: "ch08:t20"
chapter_id: ch08-queues-broker-shm-cache-pubsub
title: "Expose configurable SharedQueue capacity, slot_bytes, and payload spill in Rust and QueueBackendSettings (#494)"
description: "Add capacity, slot_bytes, and spill_dir settings to QueueBackendSettings and support transparent oversized payload spill in SharedQueue."
worksheet_format: full
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on:
  - "ch08:t02"
  - "ch08:t19"
read_set:
  - "src/py/vertebra/framework/queues/base.py:340-415"
  - "src/rs/vertebra-py/src/queue_ring.rs:68-130"
  - "src/rs/vertebra-py/src/queue_ring.rs:675-780"
  - "src/py/vertebra/_vertebra.pyi:1586-1620"
files:
  - src/py/vertebra/framework/queues/base.py
  - src/rs/vertebra-py/src/queue_ring.rs
  - src/py/vertebra/_vertebra.pyi
tests:
  - src/py/tests/unit/framework/test_queue_backends_and_channels.py
estimated_loc: 225
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 6b7e9f984
sources:
  - id: queues-base
    resource: "repo:src/py/vertebra/framework/queues/base.py::QueueBackendSettings"
    title: "QueueBackendSettings struct"
  - id: queue-ring
    resource: "repo:src/rs/vertebra-py/src/queue_ring.rs::SharedQueue"
    title: "Rust PyO3 SharedQueue SHM ring and record store"
tags:
  - queues
  - shm
  - rust
  - pyo3
  - spill
  - issue-494
completed_at: 2026-12-16T22:31:04Z
blocked_reason: null
---

## Objective & Scope Boundary

Implement the Rust `SharedQueue` and `QueueBackendSettings` foundation for GitHub issue `#494`: allow configuring ring `capacity` and `slot_bytes` in `QueueBackendSettings` and support transparent spill for oversized records/payloads exceeding `slot_bytes` in `SharedQueue`[^queues-base][^queue-ring].

Scope boundaries:
- `SharedQueueBackend` and `build_backend` wiring live in `ch08:t21`.
- Follow Rust and Python guidelines: check `cargo fmt --all -- --check`, `cargo clippy -p vertebra-py --all-targets -- -D warnings`, and rebuild `_vertebra` via `make dev-ext EXT=core` before running `pytest` or `stubtest`.

## Bounded Read Manifest

- `src/py/vertebra/framework/queues/base.py:340-415` — `QueueBackendSettings` (`kind` literal and config fields) and `QueueConfig`[^queues-base]
- `src/rs/vertebra-py/src/queue_ring.rs:68-130` — `RingLayout::compute`[^queue-ring]
- `src/rs/vertebra-py/src/queue_ring.rs:675-780` — `put_record` and `cas_record` size checks[^queue-ring]
- `src/py/vertebra/_vertebra.pyi:1586-1620` — `SharedQueue` typing stubs

## Symbol & Signature Contracts

1. **`src/py/vertebra/framework/queues/base.py`**:
   - Expand `QueueBackendSettings.kind` `Literal[...]` to include `"mysql"`, `"mariadb"`, `"mssql"`, `"sqlserver"`, `"duckdb"`, `"mongodb"`, and `"mongodb+srv"` alongside existing kinds so `QueueBackendSettings(kind=...)` passes `msgspec` validation and Mypy for the backends registered in `ch08:t12`, `ch08:t14`, `ch08:t16`, and `ch08:t18`.
   - Add optional fields `capacity: int | None = None`, `slot_bytes: int | None = None`, and `spill_dir: str | None = None` on `QueueBackendSettings` (and `QueueConfig` if `shm://` URL query parameters are not used), keeping defaults `None` so existing configs remain unchanged.
2. **`src/rs/vertebra-py/src/queue_ring.rs` & `src/py/vertebra/_vertebra.pyi`**:
   - Update `SharedQueue::new` signature to `#[pyo3(signature = (name, capacity=4096, slot_bytes=8192, spill_dir=None))]` (matching Python default `8192` and accepting custom `capacity` / `slot_bytes` / optional `spill_dir`).
   - When `put_record`, `cas_record`, or `push` receives payloads larger than `ring.layout.slot_bytes`, write the oversized bytes to a spill object (`ShmRegion::create_overflow_region` or atomic file in `spill_dir`) and store a compact tagged spill pointer in the SHM ring entry (`<= slot_bytes`).
   - Transparently hydrate spilled bytes in `get_record`, `list_records`, `cas_record`, and `pop`, and remove the spill artifact on `delete_record`, `cas_record(..., None)`, or `pop`.
   - Expose `@property def spill_dir(self) -> str | None` on `SharedQueue` and update `src/py/vertebra/_vertebra.pyi` to match exact runtime signatures.

## Edge Cases & Error Semantics

- **Inline fast path**: Payloads `<= slot_bytes` never allocate spill artifacts or touch the filesystem/overflow SHM.
- **Invalid bounds**: `capacity <= 0` or `slot_bytes < 64` (too small for spill sentinel when spill is used, or `slot_bytes == 0`) raises `ValueError`.
- **Orphan cleanup**: Replacing or deleting a spilled record removes the previous spill artifact after the CAS/update succeeds.

## Public-Seam Test Blueprint

- **`src/rs/vertebra-py/src/queue_ring.rs` unit tests**: Verify custom `capacity` and `slot_bytes`, inline vs spilled `put_record`/`get_record`/`cas_record`/`delete_record` round-trips, and cleanup of spill artifacts.
- **`src/py/tests/unit/framework/test_queue_backends_and_channels.py`**: Verify `SharedQueue(name, capacity=..., slot_bytes=...)` round-trips payloads well above `8192` bytes, and add a `@pytest.mark.parametrize` test validating `QueueBackendSettings(kind=...)` for `"mysql"`, `"mariadb"`, `"mssql"`, `"sqlserver"`, `"duckdb"`, `"mongodb"`, and `"mongodb+srv"`.

## Verification

- `(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-py --all-targets -- -D warnings)`
- `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-py queue_ring`
- `make dev-ext EXT=core`
- `uv run --no-sync ruff check src/py/vertebra/framework/queues/base.py src/py/vertebra/_vertebra.pyi src/py/tests/unit/framework/test_queue_backends_and_channels.py`
- `uv run --no-sync mypy src/py/vertebra/framework/queues/base.py`
- `uv run --no-sync pytest src/py/tests/unit/framework/test_queue_backends_and_channels.py -q --tb=short`

## Acceptance Criteria

- `SharedQueue` supports configurable `capacity`, `slot_bytes`, and transparent oversized payload spill across Rust and Python.
- Rust tests, `stubtest`, Ruff, Mypy, and targeted pytest pass.

## Notes & Discoveries

- Spill pointers fit within the minimum `slot_bytes` header footprint (`64` bytes) so `SharedQueue` never allocates spill objects for inline payloads `<= slot_bytes`.
- `RingSlotMeta` and `RecordSlotMeta` reuse their existing padding fields as `flags` (`0` inline, `1` spilled) while preserving struct size and alignment.
- `SharedQueue::new` enforces `capacity > 0` and `slot_bytes > 0` unconditionally, and rejects `slot_bytes < 64` at construction when `spill_dir` is set (and on oversized `push`/`put_record`/`cas_record` calls when `slot_bytes < 64`), preserving existing `slot_bytes=16` bounds tests (`src/py/tests/unit/extensions/litestar/test_queues.py::test_shm_queue_ring_bounds_and_futex_wait_wake`).
- `make lint` (`_lint-fix`) was not run across unrelated uncommitted `ch08` files; scoped read-only checks (`pyright`, `ruff`, `mypy`, `stubtest vertebra._vertebra`, `cargo fmt --check`, `cargo clippy -p vertebra-py --all-targets -- -D warnings`, `cargo test ... queue_ring`, and `pytest src/py/tests/unit/framework/test_queue_backends_and_channels.py`) all passed after the final edit. In `test_queues.py -k shm`, `test_shm_queue_ring_bounds_and_futex_wait_wake` passed and 1 pre-existing unrelated test (`test_framework_shm_queue_backend_cross_handle_persistence[asyncio]`) failed on `heartbeat(...) is True` vs `QueueHeartbeatResult`.
