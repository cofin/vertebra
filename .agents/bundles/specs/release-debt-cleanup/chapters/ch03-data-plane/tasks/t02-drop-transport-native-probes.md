---
type: Task
id: "ch03-data-plane:t02"
chapter_id: ch03-data-plane
title: "Drop native and transport probes in broker"
description: "Call LeaseBroker methods declared in _vertebra.pyi directly, delete the SyncPool fallback acquire path, and stop leases probing their own transport."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/extensions/broker/transport.py::_BaseConnectionLease"
  - "src/py/vertebra/extensions/broker/transport.py::SyncConnectionLease"
  - "src/py/vertebra/extensions/broker/transport.py::AsyncConnectionLease"
  - "src/py/vertebra/extensions/broker/transport.py::_BaseSHMBrokerTransport"
  - "src/py/vertebra/extensions/broker/transport.py::AsyncSHMBrokerTransport"
  - "src/py/vertebra/_vertebra.pyi::LeaseBroker"
  - "src/py/tests/unit/extensions/test_shm_lease_broker.py::test_async_broker_mock_native_fallback_uses_sync_pool"
files:
  - src/py/vertebra/extensions/broker/transport.py
tests:
  - src/py/tests/unit/extensions/test_shm_lease_broker.py
  - src/py/tests/unit/extensions/test_broker_transport.py
  - src/py/tests/unit/extensions/test_shm_broker.py
estimated_loc: 160
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T16:20:00Z"
last_verified_commit: 5077d3ba
last_reviewed_commit: null
verification_evidence: "LeaseBroker/transport direct calls, broker_lease_checkout 453k ops/s, 115 passed, 0 native probes"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T16:20:00Z"
commit: 5077d3ba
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
  - id: vertebra-stub
    resource: src/py/vertebra/_vertebra.pyi
    title: "Native LeaseBroker stub"
tags:
  - broker
  - native
  - hot-path
---

# Drop native and transport probes in broker

## Objective & Scope Boundary

Remove feature probes on the native `LeaseBroker` and on the lease's own transport (scout finding 3, transport part)[^scout]. Class: `behavior_change`, internal. `transport.py` imports `LeaseBroker` unconditionally, and `_vertebra.pyi` declares every probed method[^vertebra-stub]. Only test doubles lack them.

This is a hot path. Run `make bench-micro` before and after.

## Bounded Read Manifest

- `_BaseSHMBrokerTransport.__init__`: `self._has_partition_count` and every `self._native = ...` assignment[^transport].
- `_BaseSHMBrokerTransport.metrics`: the `getattr(self._native, "partition_stats", None)` lookup.
- `AsyncSHMBrokerTransport.__init__`: `self._has_native_wake` and `self._has_record_timeout`.
- `AsyncSHMBrokerTransport` acquire path: the `if not self._has_native_wake:` branch that submits `self._native.acquire_in`/`acquire` to `SyncPool`.
- `SyncConnectionLease` and `AsyncConnectionLease` release methods: the `getattr(self._transport, "_release_sync", None)` and `"release_sync"` lookups.
- `_vertebra.pyi::LeaseBroker`: `partition_count`, `partition_stats`, `wake_seq`, `record_timeout`, `wait_for_wake_async`.

## Contracts & Edge Cases

- Confirm `self._native` is only ever a `LeaseBroker` or the value returned by `_attach_unix_socket`/`_attach_named_segment`. Annotate it as `LeaseBroker`.
- Delete `_has_partition_count`, `_has_native_wake`, and `_has_record_timeout`, and the branches they guard. Call the native methods directly.
- `metrics`: call `self._native.partition_stats` directly.
- Delete the `SyncPool.default().submit_async(...)` fallback acquire branch in `AsyncSHMBrokerTransport`. The wake-queue path becomes the only async acquire path.
- Lease release: each lease class calls the one release method its own transport class defines. Resolve which one by reading `SyncSHMBrokerTransport` and `AsyncSHMBrokerTransport`; delete the lookups.
- Delete `test_async_broker_mock_native_fallback_uses_sync_pool`. Rewrite any other test that passes a partial native double to use a real `LeaseBroker` with a unique segment name.
- Keep `except BaseException` rollback blocks in this file.

## Test Matrix

| Case | Input | Expected outcome |
| --- | --- | --- |
| Async acquire under contention | Real `LeaseBroker`, pool size 1 | Second acquire waits on `wait_for_wake_async`, then succeeds after release. |
| Async acquire timeout | Pool exhausted | `TimeoutError("Connection broker pool exhausted")`, `record_timeout` called. |
| Metrics with partitions | Registered partition | `partition_stats` populates per-partition metrics. |
| Lease release | Sync and async leases | Slot returns to the broker once. |

## Verification

```bash
make bench-micro
uv run --no-sync pytest src/py/tests/unit/extensions/test_shm_lease_broker.py src/py/tests/unit/extensions/test_broker_transport.py src/py/tests/unit/extensions/test_shm_broker.py -q --tb=short
make lint-py
make bench-micro
```

## Acceptance Criteria

- `git grep -n -e "_has_native_wake" -e "_has_partition_count" -e "_has_record_timeout" -- src/py/vertebra` returns nothing.
- `transport.py` contains no `getattr(self._native` and no `getattr(self._transport`.
- `make bench-micro` shows no regression on broker acquire and release.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md` — Scout audit: Broker, Drivers, Dialers, Cache, and Storage.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements R1-R9 and Owner Approval Register.
[^transport]: `src/py/vertebra/extensions/broker/transport.py` — SHM broker transport.
[^vertebra-stub]: `src/py/vertebra/_vertebra.pyi` — Native LeaseBroker stub.
