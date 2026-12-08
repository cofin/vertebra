---
type: Task
id: "ch05-sqlspec:t16"
chapter_id: ch05-sqlspec
title: "Share broker lease acquire, quarantine, and release"
description: "Move the four copies of broker lease acquire, quarantine, and release in provider.py and proxy.py into one private _leases.py, keeping every current probe."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/extensions/sqlspec/provider.py::_BaseSQLSpecProvider._quarantine_broker_lease"
  - "src/py/vertebra/extensions/sqlspec/provider.py::_BaseSQLSpecProvider._release_broker_lease"
  - "src/py/vertebra/extensions/sqlspec/proxy.py::ProxySyncDriver._acquire_broker_lease"
  - "src/py/vertebra/extensions/sqlspec/proxy.py::ProxyAsyncDriver._release_broker_lease_async"
  - "src/py/vertebra/extensions/broker/transport.py::SyncBrokerLeaseSource"
files:
  - src/py/vertebra/extensions/sqlspec/_leases.py
  - src/py/vertebra/extensions/sqlspec/provider.py
  - src/py/vertebra/extensions/sqlspec/proxy.py
tests:
  - src/py/tests/unit/extensions/test_sqlspec_shm_proxy.py
  - src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py
estimated_loc: 260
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
commit: c708aa6e
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements, classification, and Owner Approval Register"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md
    title: "Scout audit: SQLSpec Extension"
  - id: provider
    resource: src/py/vertebra/extensions/sqlspec/provider/__init__.py
    title: "Broker-side SQLSpec provider"
  - id: proxy
    resource: src/py/vertebra/extensions/sqlspec/proxy.py
    title: "Worker-side proxy drivers and chunk row sources"
  - id: broker-transport
    resource: src/py/vertebra/extensions/broker/transport.py
    title: "Broker lease source protocols"
tags:
  - sqlspec
  - cleanup
  - broker
  - duplication
---

# Share broker lease acquire, quarantine, and release

## Objective & Scope Boundary

Remove scout finding 11 [^scout]. One module owns lease handling for the provider and the proxy. This is a pure consolidation: every `getattr`, `callable`, and `is_coroutine_callable` probe moves into `_leases.py` unchanged. The broker comes from the user (`ProxySyncConfig`, `ProxyAsyncConfig`), so deleting those probes is PA-09 behavior and belongs to `t34`. Class: `equivalent`. Requirement: R3.

## Bounded Read Manifest

- `provider.py::_BaseSQLSpecProvider`: `_extract_lease_coords`, `_quarantine_broker_lease`, `_quarantine_broker_lease_async`, `_release_broker_lease`, `_release_broker_lease_async`.
- `proxy.py::ProxySyncDriver`: `_acquire_broker_lease`, `_quarantine_broker_lease`, `_release_broker_lease`, `_extract_lease_coords`; `proxy.py::ProxyAsyncDriver` async twins.
- `extensions/broker/transport.py::SyncBrokerLeaseSource` and `::AsyncBrokerLeaseSource` as ch03 leaves them [^broker-transport].

## Contracts & Edge Cases

- New `extensions/sqlspec/_leases.py` holds `extract_lease_coords`, `quarantine_lease`, `quarantine_lease_async`, `release_lease`, `release_lease_async`, and `acquire_lease`/`acquire_lease_async`.
- Keep the broker argument typed as today (`Any`). Keep every probe, including `getattr(lease, "quarantined", False)`, `getattr(self.broker, "transport", self.broker)`, `getattr(..., "quarantine", None)`, and the `callable`/`is_coroutine_callable` checks, in the same order.
- The `AsyncSHMBrokerTransport cannot quarantine leases synchronously` error stays, with its type.
- `proxy.py` row sources (`_BrokerChunkSyncRowSource`, `_BrokerChunkAsyncRowSource`) are hot; do not touch them here.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Quarantine | Failed release on sync and async providers | Lease quarantined once |
| Already quarantined | Proxy lease with `quarantined=True` | No second quarantine call |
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

- `provider.py` and `proxy.py` contain no lease quarantine or release bodies of their own.
- Every probe in the four former copies has a counterpart in `_leases.py`.
- The Verification commands pass. Pass counts match the pre-task run, minus tests deleted on purpose.

Provenance: [^root-spec], [^provider], [^proxy].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification, and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md` — Scout audit: SQLSpec Extension.
[^provider]: `src/py/vertebra/extensions/sqlspec/provider/__init__.py` — Broker-side SQLSpec provider.
[^proxy]: `src/py/vertebra/extensions/sqlspec/proxy.py` — Worker-side proxy drivers and chunk row sources.
[^broker-transport]: `src/py/vertebra/extensions/broker/transport.py` — Broker lease source protocols.
