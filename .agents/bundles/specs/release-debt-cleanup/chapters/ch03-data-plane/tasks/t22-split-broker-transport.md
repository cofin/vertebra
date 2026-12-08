---
type: Task
id: "ch03-data-plane:t22"
chapter_id: ch03-data-plane
title: "Split broker transport into private modules"
description: "Pure move of broker config structs, lease classes and protocols, and stream classes out of the 2,141-line transport.py, which keeps the transports and re-exports its public names."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch03-data-plane:t03"
read_set:
  - "src/py/vertebra/extensions/broker/transport.py"
  - "src/py/vertebra/extensions/broker/__init__.py"
  - "docs/reference/extensions.md"
files:
  - src/py/vertebra/extensions/broker/transport.py
  - src/py/vertebra/extensions/broker/_config.py
  - src/py/vertebra/extensions/broker/_lease.py
  - src/py/vertebra/extensions/broker/_stream.py
  - src/py/vertebra/extensions/broker/__init__.py
tests:
  - src/py/tests/unit/extensions/test_broker_transport.py
  - src/py/tests/unit/extensions/test_shm_broker.py
  - src/py/tests/unit/extensions/test_shm_lease_broker.py
  - src/py/tests/unit/extensions/test_drop_in_names_and_generics.py
estimated_loc: 900
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T16:20:00Z"
last_verified_commit: 29c831dc
last_reviewed_commit: null
verification_evidence: "broker/transport.py split into _config/_lease/_stream (transport.py 1481 LOC <1500), 339 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T16:20:00Z"
commit: 29c831dc
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md
    title: "Scout audit: Broker, Drivers, Dialers, Cache, and Storage"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements R1-R9 and Owner Approval Register"
  - id: transport
    resource: src/py/vertebra/extensions/broker/transport.py
    title: "SHM broker transport"
  - id: ext-docs
    resource: docs/reference/extensions.md
    title: "Extension API reference"
tags:
  - broker
  - file-split
---

# Split broker transport into private modules

## Objective & Scope Boundary

Split `extensions/broker/transport.py` along the scout's seams (scout section 3)[^scout][^transport]. Pure move, plus reordering the seven private-before-public methods inside the transport classes.

## Bounded Read Manifest

- `transport.py`: `SyncBrokerLeaseSource`, `AsyncBrokerLeaseSource`, `ChannelMessage`, `BrokerConfig`, `PoolMetrics`, `BrokerMetrics`, `StatementPlan`, `_BaseConnectionLease`, `SyncConnectionLease`, `AsyncConnectionLease`, `_BaseBrokerStream`, `SyncBrokerStream`, `AsyncBrokerStream`, `_PartitionWaitQueue`.
- `docs/reference/extensions.md` references `vertebra.extensions.broker.transport.SyncSHMBrokerTransport`[^ext-docs].

## Contracts & Edge Cases

- `_config.py`: `ChannelMessage`, `BrokerConfig`, `PoolMetrics`, `BrokerMetrics`, `StatementPlan`.
- `_lease.py`: `SyncBrokerLeaseSource`, `AsyncBrokerLeaseSource`, `_BaseConnectionLease`, `SyncConnectionLease`, `AsyncConnectionLease`.
- `_stream.py`: `_BaseBrokerStream`, `SyncBrokerStream`, `AsyncBrokerStream`.
- `transport.py` keeps `_BaseSHMBrokerTransport`, `SyncSHMBrokerTransport`, `AsyncSHMBrokerTransport`, `_PartitionWaitQueue`, and its current `__all__`. It imports the moved public names, so `vertebra.extensions.broker.transport.BrokerConfig` keeps working. The module is public, so this is its own surface, not an alias.
- The new modules are private (`_` prefix), so the public module set does not grow.
- Use `TYPE_CHECKING` imports to break lease-to-transport cycles.
- Order methods in each transport class as slots, `__init__`, properties, public, private.

## Test Matrix

| Case | Input | Expected outcome |
| --- | --- | --- |
| Package names | `from vertebra.extensions.broker import BrokerConfig, SyncConnectionLease` | Resolves. |
| Module names | `from vertebra.extensions.broker.transport import BrokerConfig` | Resolves. |
| Broker suites | Listed tests | Pass. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_broker_transport.py src/py/tests/unit/extensions/test_shm_broker.py src/py/tests/unit/extensions/test_shm_lease_broker.py src/py/tests/unit/extensions/test_drop_in_names_and_generics.py -q --tb=short
make lint-py
```

## Acceptance Criteria

- `transport.py` is under 1,500 lines.
- `transport.__all__` is unchanged.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md` — Scout audit: Broker, Drivers, Dialers, Cache, and Storage.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements R1-R9 and Owner Approval Register.
[^transport]: `src/py/vertebra/extensions/broker/transport.py` — SHM broker transport.
[^ext-docs]: `docs/reference/extensions.md` — Extension API reference.
