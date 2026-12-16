---
type: Task
id: "ch08:t26"
chapter_id: ch08-queues-broker-shm-cache-pubsub
title: "Expose configurable partitions and tracked segments on PyO3 LeaseBroker (#496)"
description: "Add max_partitions and max_tracked_segments parameters and properties to LeaseBroker in vertebra-py and _vertebra.pyi."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on:
  - "ch08:t20"
  - "ch08:t25"
read_set:
  - "src/rs/vertebra-py/src/broker.rs:675-810"
  - "src/py/vertebra/_vertebra.pyi:1346-1385"
  - "src/py/tests/unit/extensions/broker/test_lease_broker.py:1-60"
files:
  - src/rs/vertebra-py/src/broker.rs
  - src/py/vertebra/_vertebra.pyi
tests:
  - src/py/tests/unit/extensions/broker/test_lease_broker.py
estimated_loc: 115
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 6b7e9f984
sources:
  - id: pyo3-broker
    resource: "repo:src/rs/vertebra-py/src/broker.rs::LeaseBroker"
    title: "PyO3 LeaseBroker constructors and methods"
  - id: pyi-stub
    resource: "repo:src/py/vertebra/_vertebra.pyi::LeaseBroker"
    title: "LeaseBroker type stubs"
tags:
  - broker
  - pyo3
  - partitions
  - issue-496
completed_at: 2026-12-16T22:38:13Z
blocked_reason: null
---

## Objective & Scope Boundary

Expose `max_partitions` and `max_tracked_segments` on `LeaseBroker` in `src/rs/vertebra-py/src/broker.rs` and `src/py/vertebra/_vertebra.pyi` for GitHub issue `#496`[^pyo3-broker][^pyi-stub].

Scope boundaries:
- `BrokerConfig` and `_BaseBrokerTransport` Python wiring live in `ch08:t27`.
- Rebuild `_vertebra` via `make dev-ext EXT=core` after editing Rust before running `pytest` or `stubtest`.

## Bounded Read Manifest

- `src/rs/vertebra-py/src/broker.rs:675-810` — `LeaseBroker::new`, `create_named`, `open_named`, `open_or_create_named`[^pyo3-broker]
- `src/py/vertebra/_vertebra.pyi:1346-1385` — `LeaseBroker` stub signatures[^pyi-stub]
- `src/py/tests/unit/extensions/broker/test_lease_broker.py:1-60` — `LeaseBroker` unit test setup

## Contracts & Edge Cases

1. **`src/rs/vertebra-py/src/broker.rs` & `src/py/vertebra/_vertebra.pyi`**:
   - Add `max_partitions: int = 64` and `max_tracked_segments: int | None = None` optional keyword parameters to `LeaseBroker.__new__`, `create_named`, and `open_or_create_named` (and `max_partitions: int | None = None` to `open_named`), validating bounds via `ShmLeaseTable` / `cleanup::set_max_tracked_segments` and raising `ValueError` on out-of-range inputs (`max_partitions == 0`, `> 4096`, `max_tracked_segments == 0`, etc.).
   - Expose `@property def max_partitions(self) -> int` on `LeaseBroker` and `@staticmethod def max_tracked_segments() -> int`.
   - Keep `.pyi` stubs matching exact parameter names, types, and defaults.

## Test Matrix

- `src/py/tests/unit/extensions/broker/test_lease_broker.py`: Add `@pytest.mark.parametrize` tests verifying `LeaseBroker(pool_size=4, max_partitions=4)` rejects a 5th partition with `RuntimeError`/`ValueError`, `LeaseBroker(pool_size=4, max_partitions=96)` registers 80 partitions, invalid `max_partitions=0` / `max_tracked_segments=0` raise `ValueError`, and `open_or_create_named` honors custom bounds.

## Verification

- `(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-py --all-targets -- -D warnings)`
- `make dev-ext EXT=core`
- `uv run --no-sync mypy.stubtest vertebra._vertebra`
- `uv run --no-sync pytest src/py/tests/unit/extensions/broker/test_lease_broker.py -q --tb=short`

## Acceptance Criteria

- PyO3 `LeaseBroker` accepts and validates `max_partitions` and `max_tracked_segments`.
- `stubtest`, Clippy, and `test_lease_broker.py` pass.
