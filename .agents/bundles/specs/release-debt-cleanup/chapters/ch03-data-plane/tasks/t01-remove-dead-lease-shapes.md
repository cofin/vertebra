---
type: Task
id: "ch03-data-plane:t01"
chapter_id: ch03-data-plane
title: "Remove dead lease and broker shapes"
description: "Delete lease_table, slot_idx, tuple and string lease forms, transport release_lease(slot, gen, in_tx=), and the unused lease_releases_itself method."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/db/driver/_common.py::CommonDriverMixin"
  - "src/py/vertebra/db/driver/_common.py::_BrokerLeasePlan"
  - "src/py/vertebra/db/driver/_common.py::_release_lease"
  - "src/py/vertebra/extensions/alchemy/broker.py::_BaseSHMSessionBroker"
  - "src/py/vertebra/extensions/alchemy/broker.py::AsyncSHMSessionBroker"
  - "src/py/tests/unit/db/test_db_unified_driver_contracts.py::_RecordingLeaseTable"
  - "src/py/tests/unit/db/test_enterprise_olap_drivers.py"
files:
  - src/py/vertebra/db/driver/_common.py
  - src/py/vertebra/extensions/alchemy/broker.py
tests:
  - src/py/tests/unit/db/test_db_unified_driver_contracts.py
  - src/py/tests/unit/db/test_enterprise_olap_drivers.py
  - src/py/tests/unit/extensions/test_shm_lease_broker.py
estimated_loc: 180
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T16:20:00Z"
last_verified_commit: 0d5abf2a
last_reviewed_commit: null
verification_evidence: "lease_table/slot_idx/lease_releases_itself removed, 461 passed, ruff/mypy/pyright 0 errors"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T16:20:00Z"
commit: 0d5abf2a
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md
    title: "Scout audit: Broker, Drivers, Dialers, Cache, and Storage"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements R1-R9 and Owner Approval Register"
  - id: common
    resource: src/py/vertebra/db/driver/_common.py
    title: "Driver lease plan and release helpers"
  - id: alchemy-broker
    resource: src/py/vertebra/extensions/alchemy/broker.py
    title: "SQLAlchemy session broker"
tags:
  - broker
  - leases
  - dead-code
---

# Remove dead lease and broker shapes

## Objective & Scope Boundary

Delete lease and broker API shapes that no production code or stub defines (scout findings 2 and 9)[^scout]. Class: `behavior_change`, internal. Only test doubles use these shapes. The `quarantine_sync` shape stays for `t26`, because a user-facing error message advertises it.

Out of scope: typing the lease seam and rejecting duck-typed brokers (`t26`, PA-09)[^root-spec].

## Bounded Read Manifest

- `db/driver/_common.py`: `CommonDriverMixin._acquire_broker_lease`, `_attach_checkout_lease`, `_attach_checkout_lease_async`, `_BrokerLeasePlan`, `_release_lease`[^common].
- `extensions/alchemy/broker.py`: `_BaseSHMSessionBroker._lease_key`, `_extract_coords`, `_release_sync_target`, and `AsyncSHMSessionBroker._release_async_target`[^alchemy-broker].
- `test_db_unified_driver_contracts.py`: `_RecordingLeaseTable` and the test parametrized over `["broker_release", "self_releasing", "lease_table"]`.
- `test_enterprise_olap_drivers.py`: the broker double that sets `self.lease_table`.

## Contracts & Edge Cases

- `_common.py::CommonDriverMixin._acquire_broker_lease`: delete the `getattr(broker, "lease_table", None)` branch. A broker without `acquire` returns `None` as before.
- `_common.py::_release_lease`: delete the trailing `lease_table` branch.
- `_common.py::_BrokerLeasePlan.lease_releases_itself`: delete. `git grep -n -F lease_releases_itself` must return nothing afterwards.
- `_common.py`: `_attach_checkout_lease` and `_attach_checkout_lease_async` share the `client.attach_lease(_lease_releaser(...))` tail. Move it into one private method `_attach_lease_releaser(client, lease)`; it adds no frame on the query path because it runs once per checkout.
- `alchemy/broker.py::_BaseSHMSessionBroker._lease_key`: read `lease.lease_id`, then `lease.slot_index` and `lease.generation`. Delete the `slot_idx` spelling and the tuple, `"a:b"` string, and int lease forms.
- `alchemy/broker.py::_BaseSHMSessionBroker._extract_coords`: delete if `_lease_key` and the release methods no longer call it.
- `_release_sync_target` and `_release_async_target`: delete the `transport.release_lease(slot, gen, in_tx=)` branch and the `transport.release(f"{slot}:{gen}")` branch.
- `DbRpcRequest.slot_idx` in `extensions/broker/dbrpc.py` is a different field. Leave it.
- Edge case: if `git grep` finds any removed shape in `docs/**` or `.agents/bundles/knowledge/**`, stop and report it as a public change.

## Test Matrix

| Case | Input | Expected outcome |
| --- | --- | --- |
| Native broker release | `SyncSHMBrokerTransport` lease | Lease returns to its slot, as today. |
| Self-releasing lease | Lease with `release()` | `release()` runs once. |
| Lease-table double | Removed | The `lease_table` parametrize case and both doubles are deleted. |
| Session broker key | `SyncConnectionLease` | `_lease_key` returns `lease_id`. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_db_unified_driver_contracts.py src/py/tests/unit/db/test_enterprise_olap_drivers.py src/py/tests/unit/extensions/test_shm_lease_broker.py -q --tb=short
make lint-py
```

## Acceptance Criteria

- `git grep -n -e lease_table -e lease_releases_itself -- src/py/vertebra` returns nothing.
- `git grep -n "slot_idx" -- src/py/vertebra/extensions/alchemy` returns nothing.
- The listed tests pass with the lease-table doubles removed.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md` — Scout audit: Broker, Drivers, Dialers, Cache, and Storage.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements R1-R9 and Owner Approval Register.
[^common]: `src/py/vertebra/db/driver/_common.py` — Driver lease plan and release helpers.
[^alchemy-broker]: `src/py/vertebra/extensions/alchemy/broker.py` — SQLAlchemy session broker.
