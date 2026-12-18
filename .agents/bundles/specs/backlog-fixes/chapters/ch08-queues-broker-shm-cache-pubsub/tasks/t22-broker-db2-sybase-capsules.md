---
type: Task
id: "ch08:t22"
chapter_id: ch08-queues-broker-shm-cache-pubsub
title: "Load Db2 and Sybase engine capsules in BrokerEngineDiscovery (#495)"
description: "Add vertebra._db2 and vertebra._sybase to BrokerEngineDiscovery.ENGINE_MODULES and register db2 (15) and sybase/ase (16) dialect tags in transport."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/extensions/broker/engines.py:1-33"
  - "src/py/vertebra/extensions/broker/transport.py:75-92"
  - "src/rs/vertebra-db2/src/broker.rs:28-32"
  - "src/rs/vertebra-sybase/src/broker.rs:25-28"
  - "src/py/tests/unit/extensions/broker/test_transport.py:1-60"
files:
  - src/py/vertebra/extensions/broker/engines.py
  - src/py/vertebra/extensions/broker/transport.py
tests:
  - src/py/tests/unit/extensions/broker/test_transport.py
estimated_loc: 55
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 6b7e9f984
sources:
  - id: broker-engines
    resource: "repo:src/py/vertebra/extensions/broker/engines.py::BrokerEngineDiscovery"
    title: "Broker native capsule discovery list"
  - id: broker-transport
    resource: "repo:src/py/vertebra/extensions/broker/transport.py::_BaseBrokerTransport"
    title: "Broker dialect tag registry"
tags:
  - broker
  - db2
  - sybase
  - capsules
  - issue-495
completed_at: 2026-12-16T21:17:55Z
blocked_reason: null
---

## Objective & Scope Boundary

Resolve GitHub issue `#495` by adding `"vertebra._db2"` and `"vertebra._sybase"` to `BrokerEngineDiscovery.ENGINE_MODULES` and registering `"db2": 15`, `"sybase": 16`, and `"ase": 16` in `_BaseBrokerTransport._DIALECT_TAGS`[^broker-engines][^broker-transport].

Scope boundaries:
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/extensions/broker/engines.py:1-33` — `BrokerEngineDiscovery.ENGINE_MODULES` and `register_installed`[^broker-engines]
- `src/py/vertebra/extensions/broker/transport.py:75-92` — `_DIALECT_TAGS` mapping[^broker-transport]
- `src/rs/vertebra-db2/src/broker.rs:28-32` — `DIALECT_TAG_DB2 = 15`
- `src/rs/vertebra-sybase/src/broker.rs:25-28` — `DIALECT_TAG_SYBASE = 16`
- `src/py/tests/unit/extensions/broker/test_transport.py:1-60` — broker transport test setup

## Contracts & Edge Cases

1. **`src/py/vertebra/extensions/broker/engines.py`**:
   - Append `"vertebra._db2"` and `"vertebra._sybase"` to `BrokerEngineDiscovery.ENGINE_MODULES`.
   - Preserve graceful skipping via `import_optional(module_name)` when an optional driver wheel is absent.
2. **`src/py/vertebra/extensions/broker/transport.py`**:
   - Add `"db2": 15`, `"sybase": 16`, and `"ase": 16` to `_BaseBrokerTransport._DIALECT_TAGS` matching `DIALECT_TAG_DB2` (`15`) and `DIALECT_TAG_SYBASE` (`16`).

## Test Matrix

- `src/py/tests/unit/extensions/broker/test_transport.py`: Add `@pytest.mark.parametrize` test verifying `BrokerEngineDiscovery.register_installed()` loads installed `vertebra._db2` and `vertebra._sybase` capsules (`15` and `16` appear in `BrokerEngineRegistry.registered_tags()`), skips missing optional modules cleanly, and resolves `"db2"`, `"sybase"`, and `"ase"` dialect tags.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/extensions/broker/engines.py src/py/vertebra/extensions/broker/transport.py src/py/tests/unit/extensions/broker/test_transport.py`
- `uv run --no-sync mypy src/py/vertebra/extensions/broker/engines.py src/py/vertebra/extensions/broker/transport.py`
- `uv run --no-sync pytest src/py/tests/unit/extensions/broker/test_transport.py -q --tb=short`

## Acceptance Criteria

- `BrokerEngineDiscovery.ENGINE_MODULES` includes `vertebra._db2` and `vertebra._sybase` and `_DIALECT_TAGS` maps `"db2"`, `"sybase"`, and `"ase"`.
- Ruff, Mypy, and `test_transport.py` pass.
