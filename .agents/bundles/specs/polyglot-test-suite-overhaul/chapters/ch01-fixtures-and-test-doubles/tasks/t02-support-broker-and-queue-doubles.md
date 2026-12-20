---
type: Task
id: "ch01:t02"
chapter_id: ch01-fixtures-and-test-doubles
title: "Build tests/_support/broker.py and migrate queue and broker suites"
description: "Consolidate broker lease doubles, queue RESP/store doubles, and inline broker fakes into protocol-verified src/py/tests/_support/broker.py, delete the 3 legacy framework queue double files, and migrate all 8 queue and broker test modules."
status: stable
state: completed
priority: high
verification_strategy: characterization
worksheet_format: compact
depends_on:
  - "ch01:t01"
read_set:
  - src/py/tests/unit/db/_doubles.py
  - src/py/tests/unit/framework/_queue_doubles.py
  - src/py/tests/unit/framework/_queue_resp_doubles.py
  - src/py/tests/unit/framework/_queue_store_doubles.py
  - src/py/tests/unit/extensions/broker/test_lease_broker.py
  - src/py/tests/unit/extensions/broker/test_transport.py
  - src/py/vertebra/extensions/broker/__init__.py
  - src/py/vertebra/framework/queues/backends/resp.py
  - src/py/vertebra/db/driver/capabilities.py
files:
  - src/py/tests/_support/broker.py
  - src/py/tests/unit/framework/_queue_doubles.py
  - src/py/tests/unit/framework/_queue_resp_doubles.py
  - src/py/tests/unit/framework/_queue_store_doubles.py
tests:
  - src/py/tests/unit/extensions/broker/test_lease_broker.py
  - src/py/tests/unit/extensions/broker/test_transport.py
  - src/py/tests/unit/extensions/litestar/test_queues.py
  - src/py/tests/unit/framework/test_email_providers.py
  - src/py/tests/unit/framework/test_queue_backends_and_channels.py
  - src/py/tests/unit/framework/test_queue_introspection_events_and_background.py
  - src/py/tests/unit/framework/test_queue_task_api_and_di.py
  - src/py/tests/unit/framework/test_queue_worker_and_scheduler.py
estimated_loc: 1350
plan_revision: 3
plan_commit: f9db7db3
commit: faac39d0
last_verified_at: "2026-12-20T00:35:00Z"
last_verified_commit: faac39d0
verification_evidence: "ruff check/format, mypy _support/broker.py, pytest 613 passed across 8 suites"
claimed_by: null
claimed_at: null
generated:
  by: "flow/0.30.1"
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:35:00Z"
    commit: f9db7db3
sources:
  - id: db-doubles
    resource: repo:src/py/tests/unit/db/_doubles.py
    title: "RecordingLease, RecordingLeaseGrant, RecordingBroker, AsyncRecordingBroker"
  - id: queue-doubles
    resource: repo:src/py/tests/unit/framework/_queue_doubles.py
    title: "Queue doubles facade re-exporting RESP and store doubles"
  - id: queue-resp-doubles
    resource: repo:src/py/tests/unit/framework/_queue_resp_doubles.py
    title: "In-memory RESP stream and notification doubles (729 LOC)"
  - id: queue-store-doubles
    resource: repo:src/py/tests/unit/framework/_queue_store_doubles.py
    title: "StatefulAsyncQueueStore and create_backend_by_url (428 LOC)"
  - id: lease-broker-test
    resource: repo:src/py/tests/unit/extensions/broker/test_lease_broker.py
    title: "Lease broker unit tests with duplicated inline lease/source fakes"
  - id: lease-protocols
    resource: repo:src/py/vertebra/extensions/broker/__init__.py
    title: "Public SyncBrokerLeaseSource and AsyncBrokerLeaseSource protocol exports"
tags:
  - testing
  - broker
  - queues
  - test-doubles
---

# ch01:t02 — Build tests/_support/broker.py and migrate queue and broker suites

## Objective & Scope Boundary

Create `src/py/tests/_support/broker.py` consolidating the broker lease doubles from `unit/db/_doubles.py`[^db-doubles], the three queue double modules (`_queue_doubles.py`, `_queue_resp_doubles.py`, `_queue_store_doubles.py`)[^queue-doubles][^queue-resp-doubles][^queue-store-doubles], and repeated inline broker lease/source fakes in `test_lease_broker.py`[^lease-broker-test] and `test_transport.py`. Delete the three retired `unit/framework/_queue_*_doubles.py` modules and migrate all 8 queue and broker test modules.

Do not delete `src/py/tests/unit/db/_doubles.py` (still imported by SQL/DB tests until `ch01:t11`). Do not alter `os.environ` cleanup behavior in `test_lease_broker.py` (owned by `ch02`).

## Bounded Read Manifest

- `src/py/tests/unit/db/_doubles.py` (`RecordingLease`, `RecordingLeaseGrant`, `RecordingBroker`, `AsyncRecordingBroker`)[^db-doubles]
- `src/py/tests/unit/framework/_queue_doubles.py`, `_queue_resp_doubles.py`, `_queue_store_doubles.py`[^queue-doubles][^queue-resp-doubles][^queue-store-doubles]
- `src/py/tests/unit/extensions/broker/test_lease_broker.py` and `test_transport.py`[^lease-broker-test]
- `src/py/vertebra/extensions/broker/__init__.py` (public `SyncBrokerLeaseSource`, `AsyncBrokerLeaseSource` re-exports)[^lease-protocols]
- `src/py/vertebra/framework/queues/backends/resp.py` (`AsyncRESPStreamClient`, `SyncRESPStreamClient`) and `src/py/vertebra/db/driver/capabilities.py` (`AsyncNotificationSource`, `AsyncQueueStore`)

## Contracts & Edge Cases

- **`src/py/tests/_support/broker.py` exports**: Define `RecordingLease`, `RecordingLeaseGrant`, `RecordingBroker`, `AsyncRecordingBroker`, `NoQuarantineBroker`, `CancelBrokerDouble`, `EventLoopAsyncBroker`, `BlockingSyncLeaseSource`, `FakeRedisStreamClient`, `InMemoryAsyncNotificationSource`, `InMemoryRESPQueueStoreDriver`, `InMemoryAsyncRESPQueueStoreDriver`, `StatefulAsyncQueueStore`, and `create_backend_by_url` per `spec.md`.
- **Protocol conformance**: Import `SyncBrokerLeaseSource` and `AsyncBrokerLeaseSource` from public `vertebra.extensions.broker` (never private `vertebra.extensions.broker._lease`)[^lease-protocols]. `RecordingBroker` and `BlockingSyncLeaseSource` satisfy `SyncBrokerLeaseSource`; `AsyncRecordingBroker`, `CancelBrokerDouble`, and `EventLoopAsyncBroker` satisfy `AsyncBrokerLeaseSource`. `FakeRedisStreamClient` satisfies `AsyncRESPStreamClient` / `SyncRESPStreamClient`; `InMemoryAsyncNotificationSource` satisfies `AsyncNotificationSource`; `StatefulAsyncQueueStore` satisfies `AsyncQueueStore`.
- **Quarantine tracking**: Extend `RecordingBroker` and `AsyncRecordingBroker` with `quarantined: list[Any]` (preserving existing `acquire_calls`, `release_calls`, `events`, `published`, `invalidated`, and `refuse` semantics) so SQLSpec `test_provider.py` and `test_proxy.py` in `ch01:t09` can reuse them directly without bespoke `SyncBrokerDouble` / `AsyncBrokerDouble` classes.
- **Negative-path broker**: `NoQuarantineBroker` intentionally omits `quarantine` so lease-broker fail-closed tests keep verifying missing-method rejection.
- **Caller migration**: Update `test_transport.py` to import `settle` from `tests._support` and broker doubles from `tests._support.broker`; update all 6 queue/email test modules to import from `tests._support.broker`; delete the 3 `unit/framework/_queue_*_doubles.py` files.

## Test Matrix

| Suite | Target | Observable Assertion |
|---|---|---|
| Broker lease & transport | `unit/extensions/broker/test_{lease_broker,transport}.py` | Protocol conformance, refusal, quarantine, and missing-quarantine fail-closed assertions pass unchanged |
| Queue backends, worker, scheduler, DI, Litestar | 5 `unit/framework/test_queue_*.py` + `test_email_providers.py` + `unit/extensions/litestar/test_queues.py` | Every RESP stream, store, notification, and worker test passes with zero skipped or weakened cases |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/_support/broker.py src/py/tests/unit/extensions/broker src/py/tests/unit/framework/test_queue_*.py src/py/tests/unit/framework/test_email_providers.py src/py/tests/unit/extensions/litestar/test_queues.py
uv run --no-sync pytest src/py/tests/unit/extensions/broker/test_lease_broker.py src/py/tests/unit/extensions/broker/test_transport.py src/py/tests/unit/extensions/litestar/test_queues.py src/py/tests/unit/framework/test_email_providers.py src/py/tests/unit/framework/test_queue_backends_and_channels.py src/py/tests/unit/framework/test_queue_introspection_events_and_background.py src/py/tests/unit/framework/test_queue_task_api_and_di.py src/py/tests/unit/framework/test_queue_worker_and_scheduler.py -n auto -q --tb=short
```

## Acceptance Criteria

- [ ] `src/py/tests/_support/broker.py` consolidates all broker and queue doubles with clean Ruff and strict type annotations.
- [ ] `unit/framework/_queue_doubles.py`, `_queue_resp_doubles.py`, and `_queue_store_doubles.py` are deleted with zero remaining imports.
- [ ] All 8 test modules pass under `pytest -n auto` with zero assertion regressions.

[^db-doubles]: `src/py/tests/unit/db/_doubles.py`
[^queue-doubles]: `src/py/tests/unit/framework/_queue_doubles.py`
[^queue-resp-doubles]: `src/py/tests/unit/framework/_queue_resp_doubles.py`
[^queue-store-doubles]: `src/py/tests/unit/framework/_queue_store_doubles.py`
[^lease-broker-test]: `src/py/tests/unit/extensions/broker/test_lease_broker.py`
[^lease-protocols]: `src/py/vertebra/extensions/broker/__init__.py`
