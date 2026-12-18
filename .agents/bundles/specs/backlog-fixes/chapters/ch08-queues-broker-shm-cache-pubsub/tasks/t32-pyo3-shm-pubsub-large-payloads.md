---
type: Task
id: "ch08:t32"
chapter_id: ch08-queues-broker-shm-cache-pubsub
title: "Lift 256-byte SHM pubsub_publish cap in PyO3 bridge and verify large payloads (#498)"
description: "Route SHM channel pubsub_publish_bytes through encode_shm_pubsub_channel_frame in broker.rs and verify large payloads in test_pubsub_bridge.py."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on:
  - "ch08:t26"
  - "ch08:t31"
read_set:
  - "src/rs/vertebra-py/src/broker.rs:202-269"
  - "src/py/tests/unit/server/test_pubsub_bridge.py:33-120"
files:
  - src/rs/vertebra-py/src/broker.rs
tests:
  - src/py/tests/unit/server/test_pubsub_bridge.py
estimated_loc: 80
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 6b7e9f984
sources:
  - id: pyo3-pubsub
    resource: "repo:src/rs/vertebra-py/src/broker.rs::pubsub_publish_bytes"
    title: "PyO3 SHM pubsub_publish dispatcher"
  - id: pubsub-tests
    resource: "repo:src/py/tests/unit/server/test_pubsub_bridge.py"
    title: "Pub/sub bridge unit tests"
tags:
  - pubsub
  - shm
  - pyo3
  - issue-498
completed_at: 2026-12-16T22:43:34Z
blocked_reason: null
---

## Objective & Scope Boundary

Complete GitHub issue `#498` by updating `pubsub_publish_bytes` in `src/rs/vertebra-py/src/broker.rs` to use `vertebra_core::ipc::encode_shm_pubsub_channel_frame` when publishing onto the SHM broker channel, and updating `src/py/tests/unit/server/test_pubsub_bridge.py` to test payloads well above `256` bytes while keeping the inline `<= 256`-byte fast path intact[^pyo3-pubsub][^pubsub-tests].

Scope boundaries:
- Rebuild `_vertebra` via `make dev-ext EXT=core` before running `pytest`.
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/rs/vertebra-py/src/broker.rs:202-269` — `pubsub_publish_bytes` and `pubsub_publish`[^pyo3-pubsub]
- `src/py/tests/unit/server/test_pubsub_bridge.py:33-120` — `test_pubsub_publish_shm_mode_*` tests[^pubsub-tests]

## Contracts & Edge Cases

1. **`src/rs/vertebra-py/src/broker.rs`**:
   - Check `resolve_env_lease_table()?` before calling `vertebra_core::ipc::encode_shm_pubsub_channel_frame(topic, payload, idempotency_key)` so no one-shot overflow SHM segment is allocated when no lease table is attached (still validating `MAX_PUBSUB_MESSAGE_BYTES` and `u16::MAX` field limits and mapping `PubSubMessageError` to `PyValueError`).
   - Check the `bool` return value of `table.publish_channel(...)`; when it returns `false` (channel ring full), call `vertebra_core::ipc::unlink_shm_pubsub_overflow_frame(&frame)` so overflow SHM segments are never leaked.
   - Do not add speculative `_vertebra` Python exports (keeping `src/py/vertebra/_vertebra.pyi` unchanged and `stubtest` green).
2. **`src/py/tests/unit/server/test_pubsub_bridge.py`**:
   - Replace `test_pubsub_publish_shm_mode_enforces_256_byte_frame_limit` with `@pytest.mark.parametrize` tests verifying:
     - Inline `<= 256`-byte frames still emit raw `[topic_len][key_len][topic][key][payload]` frames without overflow allocation.
     - Larger payloads (`300` bytes, `4096` bytes, `65536` bytes) succeed on `pubsub_publish` in SHM mode, emit valid overflow frames onto `__vtb_pubsub__`, and fail with `ValueError` only above `MAX_PUBSUB_MESSAGE_BYTES` (`16 MiB`) or `u16::MAX` topic/key length.

## Test Matrix

- `src/py/tests/unit/server/test_pubsub_bridge.py`: Parametrized inline and overflow (`300`, `4096`, `65536` byte) SHM `pubsub_publish` tests plus over-`MAX_PUBSUB_MESSAGE_BYTES` rejection.

## Verification

- `(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-py --all-targets -- -D warnings)`
- `make dev-ext EXT=core`
- `uv run --no-sync ruff check src/py/tests/unit/server/test_pubsub_bridge.py`
- `uv run --no-sync pytest src/py/tests/unit/server/test_pubsub_bridge.py -q --tb=short`

## Acceptance Criteria

- SHM `pubsub_publish` delivers payloads above `256` bytes up to `MAX_PUBSUB_MESSAGE_BYTES` while preserving the inline `<= 256`-byte fast path.
- Clippy, Ruff, and `test_pubsub_bridge.py` pass.

## Notes & Discoveries

- `pubsub_publish_bytes` resolves `resolve_env_lease_table()?` before calling `encode_shm_pubsub_channel_frame` and uses `validate_shm_pubsub_limits` when no lease table is attached so oversized messages and `u16::MAX` field limits fail with `ValueError` without allocating overflow SHM segments.
- `LeaseBroker` from Python always initializes a default channel ring that overwrites the oldest ready slot when full, so the `publish_channel == false` overflow-unlink branch in `broker.rs` is verified by inspection alongside `unlink_shm_pubsub_overflow_frame` tests in `vertebra-core`.
- Scoped lint (`cargo fmt`, `cargo clippy -p vertebra-py`, `ruff check/format`, `mypy`, `pyright`, `mypy.stubtest vertebra._vertebra`) was run instead of `make lint` (`_lint-fix`) to avoid mutating files owned by concurrent `ch08:t27`.
