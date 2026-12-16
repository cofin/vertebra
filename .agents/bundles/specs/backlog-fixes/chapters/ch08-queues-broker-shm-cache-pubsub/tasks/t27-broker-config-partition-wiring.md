---
type: Task
id: "ch08:t27"
chapter_id: ch08-queues-broker-shm-cache-pubsub
title: "Wire configurable pool partitions and tracked segments through BrokerConfig and transport (#496)"
description: "Add max_partitions and max_tracked_segments to BrokerConfig with validation and pass them through _BaseBrokerTransport initialization."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on:
  - "ch08:t24"
  - "ch08:t26"
read_set:
  - "src/py/vertebra/extensions/broker/_config.py:25-51"
  - "src/py/vertebra/extensions/broker/transport.py:93-143"
  - "src/py/vertebra/extensions/broker/transport.py:365-395"
  - "src/py/tests/unit/extensions/broker/test_transport.py:60-140"
files:
  - src/py/vertebra/extensions/broker/_config.py
  - src/py/vertebra/extensions/broker/transport.py
tests:
  - src/py/tests/unit/extensions/broker/test_transport.py
estimated_loc: 80
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 6b7e9f984
sources:
  - id: broker-config
    resource: "repo:src/py/vertebra/extensions/broker/_config.py::BrokerConfig"
    title: "BrokerConfig struct"
  - id: broker-transport
    resource: "repo:src/py/vertebra/extensions/broker/transport.py::_BaseBrokerTransport"
    title: "Broker transport initialization"
tags:
  - broker
  - config
  - partitions
  - issue-496
completed_at: 2026-12-16T22:40:40Z
blocked_reason: null
---

## Objective & Scope Boundary

Complete GitHub issue `#496` in Python by exposing `max_partitions` and `max_tracked_segments` on `BrokerConfig` (`_config.py`) and passing them to `LeaseBroker` / `open_or_create_named` / `open_named` in `_BaseBrokerTransport` (`transport.py`) with upfront validation[^broker-config][^broker-transport].

Scope boundaries:
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/extensions/broker/_config.py:25-51` — `BrokerConfig` fields and `__repr__`[^broker-config]
- `src/py/vertebra/extensions/broker/transport.py:93-143` — `_BaseBrokerTransport.__init__`[^broker-transport]
- `src/py/vertebra/extensions/broker/transport.py:365-395` — `_attach_named_segment`[^broker-transport]
- `src/py/tests/unit/extensions/broker/test_transport.py:60-140` — transport lifecycle tests

## Contracts & Edge Cases

1. **`src/py/vertebra/extensions/broker/_config.py`**:
   - Add `max_partitions: int = 64` and `max_tracked_segments: int | None = None` on `BrokerConfig`.
   - Add `__post_init__` validating `1 <= self.max_partitions <= 4096` and `self.max_tracked_segments is None or self.max_tracked_segments >= 1`, raising `ValueError` on invalid bounds.
2. **`src/py/vertebra/extensions/broker/transport.py`**:
   - Pass `max_partitions=self._config.max_partitions` and `max_tracked_segments=self._config.max_tracked_segments` when creating anonymous or named `LeaseBroker` instances in `__init__` and `_attach_named_segment`.

## Test Matrix

- `src/py/tests/unit/extensions/broker/test_transport.py`: Add `@pytest.mark.parametrize` tests verifying invalid `BrokerConfig(max_partitions=0)` / `BrokerConfig(max_tracked_segments=0)` raise `ValueError` and `SyncBrokerTransport(BrokerConfig(max_partitions=4))` / `BrokerConfig(max_partitions=96)` enforce the configured partition cap.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/extensions/broker/_config.py src/py/vertebra/extensions/broker/transport.py src/py/tests/unit/extensions/broker/test_transport.py`
- `uv run --no-sync mypy src/py/vertebra/extensions/broker/_config.py src/py/vertebra/extensions/broker/transport.py`
- `uv run --no-sync pytest src/py/tests/unit/extensions/broker/test_transport.py -q --tb=short`

## Acceptance Criteria

- `BrokerConfig` validates and forwards `max_partitions` and `max_tracked_segments` through `_BaseBrokerTransport`.
- Ruff, Mypy, and `test_transport.py` pass.
