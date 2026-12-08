---
type: Task
id: "ch05-sqlspec:t34"
chapter_id: ch05-sqlspec
title: "Type the SQLSpec lease helpers to broker protocols (PA-09)"
description: "Type the broker argument in _leases.py with SyncBrokerLeaseSource and AsyncBrokerLeaseSource and delete the quarantine and release probes those protocols make redundant."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: regression_tdd
depends_on:
  - "ch03-data-plane:t26"
  - "ch05-sqlspec:t28"
  - "ch05-sqlspec:t31"
read_set:
  - "src/py/vertebra/extensions/sqlspec/_leases.py"
  - "src/py/vertebra/extensions/broker/_lease.py::SyncBrokerLeaseSource"
  - "src/py/vertebra/extensions/broker/_lease.py::AsyncBrokerLeaseSource"
  - "src/py/vertebra/extensions/sqlspec/plugin.py::ProxySyncConfig"
  - "src/py/vertebra/extensions/sqlspec/plugin.py::ProxyAsyncConfig"
files:
  - src/py/vertebra/extensions/sqlspec/_leases.py
  - src/py/tests/unit/extensions/test_sqlspec_shm_proxy.py
tests:
  - src/py/tests/unit/extensions/test_sqlspec_shm_proxy.py
  - src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py
estimated_loc: 80
plan_revision: 2
plan_commit: a75234db
state_revision: 3
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T23:05:00Z"
last_verified_commit: 234bd468
last_reviewed_commit: 234bd468
verification_evidence: "Dual review remediated at 234bd468: ruff/mypy/pyright 0 errors across 136 files; 1,965 passed in 43.95s; provider/_sync.py and provider/_async.py aligned; review_setup validate exit 0"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T23:05:00Z"
commit: 10772768
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements, classification, and Owner Approval Register"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md
    title: "Scout audit: SQLSpec Extension"
  - id: plugin
    resource: src/py/vertebra/extensions/sqlspec/plugin.py
    title: "SQLSpec plugin and proxied configs"
  - id: broker-transport
    resource: src/py/vertebra/extensions/broker/transport.py
    title: "Broker lease source protocols"
tags:
  - sqlspec
  - broker
  - over-checking
  - pa-09
---

# Type the SQLSpec lease helpers to broker protocols (PA-09)

## Objective & Scope Boundary

Apply register row PA-09 to the SQLSpec lease module [^root-spec]. After ch03 `t26`, lease sources must satisfy `SyncBrokerLeaseSource` or `AsyncBrokerLeaseSource`, and other duck-typed brokers are rejected. The broker reaches `_leases.py` from the user through `ProxySyncConfig` and `ProxyAsyncConfig` [^plugin], so dropping the probes is a public change. This finishes the R1 part of scout finding 11 that `t16` leaves [^scout]. Class: `behavior_change`, public. Requirement: R1.

## Bounded Read Manifest

- `_leases.py`: every `getattr`, `callable`, and `is_coroutine_callable` probe on the broker, its `transport`, and the lease, as `t16` and `t28` leave them.
- `extensions/broker/_lease.py::SyncBrokerLeaseSource` and `::AsyncBrokerLeaseSource` as ch03 `t26` leaves them [^broker-transport].
- `plugin.py::ProxySyncConfig` and `::ProxyAsyncConfig`: where the broker enters.

## Contracts & Edge Cases

- Type the broker argument as `SyncBrokerLeaseSource` or `AsyncBrokerLeaseSource`. Call `quarantine` and `release` through the protocol and delete the probes the protocol declares.
- Use the same rejection point and error type that ch03 `t26` uses for non-conforming brokers; add no second check in `_leases.py`.
- The `AsyncSHMBrokerTransport cannot quarantine leases synchronously` error stays, with its type and message.
- Rewrite test doubles in `test_sqlspec_shm_proxy.py` to implement the protocol or use a real `LeaseBroker` with a unique segment name.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Protocol broker | Real `LeaseBroker` behind `ProxySyncConfig` | Quarantine and release as before |
| Duck-typed broker | Object without `quarantine` | Rejected with the ch03 `t26` error |
| Async transport from sync | Sync quarantine with `AsyncSHMBrokerTransport` | Same error as before |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec && uv run --no-sync pyright src/py/vertebra/extensions/sqlspec
uv run --no-sync pytest \
  src/py/tests/unit/extensions/test_sqlspec_shm_proxy.py \
  src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py \
  -q --tb=short
```

## Acceptance Criteria

- `_leases.py` has no `getattr`, `callable`, or `is_coroutine_callable` call on the broker or its transport for a member the protocols declare.
- The Verification commands pass.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification, and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md` — Scout audit: SQLSpec Extension.
[^plugin]: `src/py/vertebra/extensions/sqlspec/plugin.py` — SQLSpec plugin and proxied configs.
[^broker-transport]: `src/py/vertebra/extensions/broker/transport.py` — Broker lease source protocols.
