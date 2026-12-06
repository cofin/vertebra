---
type: Task
id: "ch03-data-plane:t26"
chapter_id: ch03-data-plane
title: "Type the lease seam to broker protocols"
description: "Replace Any-typed brokers and leases with LeaseBroker, the SHM transports, and SyncBrokerLeaseSource or AsyncBrokerLeaseSource, deleting about 95 getattr, callable, and iscoroutinefunction guards."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "ch03-data-plane:t01"
  - "ch03-data-plane:t22"
  - "ch03-data-plane:t25"
read_set:
  - "src/py/vertebra/db/driver/_common.py::CommonDriverMixin"
  - "src/py/vertebra/db/driver/_common.py::_BrokerLeasePlan"
  - "src/py/vertebra/extensions/alchemy/broker.py::_BaseSHMSessionBroker"
  - "src/py/vertebra/extensions/sqlalchemy/pool.py::SyncBrokerPool"
  - "src/py/vertebra/extensions/broker/_lease.py::SyncBrokerLeaseSource"
  - "src/py/vertebra/extensions/broker/_lease.py::AsyncBrokerLeaseSource"
  - "src/py/vertebra/_vertebra.pyi::LeaseBroker"
  - "src/py/tests/unit/extensions/test_shm_lease_broker.py::test_sync_session_broker_transport_delegation_and_non_underflow"
files:
  - src/py/vertebra/db/driver/_common.py
  - src/py/vertebra/extensions/alchemy/broker.py
  - src/py/vertebra/extensions/sqlalchemy/pool.py
  - src/py/vertebra/extensions/broker/_lease.py
  - CHANGELOG.md
tests:
  - src/py/tests/unit/extensions/test_shm_lease_broker.py
  - src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py
  - src/py/tests/unit/db/test_db_unified_driver_contracts.py
  - src/py/tests/unit/db/test_async_broker_lease.py
estimated_loc: 450
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T16:20:00Z"
last_verified_commit: 1ec9c838
last_reviewed_commit: null
verification_evidence: "PA-09 typed lease seam (0 getattr in broker/pool, broker_lease_checkout 474.6k ops/s, standalone dbapi isolation kept), 855+ passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T16:20:00Z"
commit: 1ec9c838
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md
    title: "Scout audit: Broker, Drivers, Dialers, Cache, and Storage"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements R1-R9 and Owner Approval Register"
  - id: common
    resource: src/py/vertebra/db/driver/_common.py
    title: "Driver lease plan"
  - id: pool
    resource: src/py/vertebra/extensions/sqlalchemy/pool.py
    title: "SQLAlchemy broker pool"
tags:
  - broker
  - leases
  - typing
  - hot-path
---

# Type the lease seam to broker protocols

## Objective & Scope Boundary

Implements PA-09 (approved in the root register)[^root-spec]. Lease sources must satisfy `SyncBrokerLeaseSource` or `AsyncBrokerLeaseSource`; other duck-typed brokers are rejected (scout finding 1)[^scout]. Class: `behavior_change`, public.

This is a hot path: `_common.py` acquires and releases a lease per checkout. Run `make bench-micro` before and after, verifying against the `broker_lease_checkout` microbenchmark case added in `ch01-server-runtime:t20`.

## Bounded Read Manifest

- `_common.py::_BrokerLeasePlan` (signature inspection, cached per broker), per-checkout `acquire_kwargs()` dict construction (`_common.py:189,224,357-364`), and callers `_acquire_broker_lease`, `_acquire_broker_lease_async`, `_release_pid_lease`, `_release_lease`, `_lease_releaser`[^common].
- `alchemy/broker.py::_BaseSHMSessionBroker.in_use`, `attach_to_engine`, `_acquire_transport_sync`, `_release_sync_target`, and async twins.
- `pool.py::SyncBrokerPool._transport_target`, `_register_partition`, `_ensure_partition_registered`, `_acquire_partition_lease`, `_release_lease`, `_quarantine_lease`, `_run_coro_sync`[^pool].
- `_lease.py` protocols, after the `t22` move.

## Contracts & Edge Cases

- Broker type in `_common.py`: `LeaseBroker | SyncSHMBrokerTransport | AsyncSHMBrokerTransport | SyncBrokerLeaseSource | AsyncBrokerLeaseSource`. Dispatch by `isinstance` once, when the driver stores its broker, not per query.
- Delete `_BrokerLeasePlan` and eliminate the per-checkout `acquire_kwargs()` dict allocation (`_common.py:189,224,357-364`): pass positional or direct keyword arguments matching each broker's real signature (`LeaseBroker.acquire` takes `timeout_ms` and `bind_key_hash`; the transports take `bind_key` and `worker_id`), and cache `os.getpid()` per process (refreshing only if `os.getpid()` changes after fork or via a fork-safe cached value) instead of calling `os.getpid()` inside a per-checkout dict builder.
- `alchemy/broker.py` and `pool.py`: type `transport`/`_broker` as the transport union plus the two protocols. Delete `getattr`/`callable`/`iscoroutinefunction` probes on them and on leases.
- `pool.py`: delete `quarantine_sync` lookups. Rewrite the two error messages that say "implement quarantine_sync" to name the supported protocols.
- `_lease.py`: protocol `acquire` returns `SyncConnectionLease` / `AsyncConnectionLease` instead of `Any`, if every implementation returns those; otherwise keep `Any` and record why.
- Keep `pool.py::_validate_pool_bounds` and `SyncBrokerPool.__init__` config errors; they validate user input (keep list).
- Keep `SyncBrokerLeaseSource`/`AsyncBrokerLeaseSource` public and `runtime_checkable`.
- Regression first: add a test that a broker object lacking `quarantine` raises `TypeError` at pool or driver construction. Rewrite `test_sync_session_broker_transport_delegation_and_non_underflow` minimal-source cases onto a protocol-conforming double.
- Add one `CHANGELOG.md` entry under the unreleased section for PA-09.

## Test Matrix

| Case | Input | Expected outcome |
| --- | --- | --- |
| Native broker checkout | `LeaseBroker` | Acquire and release as before. |
| Transport checkout | `SyncSHMBrokerTransport`, `AsyncSHMBrokerTransport` | As before. |
| Protocol-conforming custom source | Object with `acquire` and `quarantine` | Accepted. |
| Non-conforming broker | Object with only `acquire` and `release` | `TypeError` naming the protocol. |
| Bench | `make bench-micro` (`broker_lease_checkout`) | No regression on checkout; zero per-checkout `acquire_kwargs()` dict allocation. |

## Verification

```bash
make bench-micro
uv run --no-sync pytest src/py/tests/unit/extensions/test_shm_lease_broker.py src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py src/py/tests/unit/db/test_db_unified_driver_contracts.py src/py/tests/unit/db/test_async_broker_lease.py -q --tb=short
make lint-py
make bench-micro
```

## Acceptance Criteria

- `git grep -n -e _BrokerLeasePlan -e quarantine_sync -e acquire_kwargs -- src/py/vertebra` returns nothing.
- `grep -c "getattr(" src/py/vertebra/extensions/alchemy/broker.py src/py/vertebra/extensions/sqlalchemy/pool.py` drops by at least 40 combined.
- `make bench-micro` shows no regression on `broker_lease_checkout`.
- `CHANGELOG.md` records PA-09.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md` — Scout audit: Broker, Drivers, Dialers, Cache, and Storage.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements R1-R9 and Owner Approval Register.
[^common]: `src/py/vertebra/db/driver/_common.py` — Driver lease plan.
[^pool]: `src/py/vertebra/extensions/sqlalchemy/pool.py` — SQLAlchemy broker pool.
