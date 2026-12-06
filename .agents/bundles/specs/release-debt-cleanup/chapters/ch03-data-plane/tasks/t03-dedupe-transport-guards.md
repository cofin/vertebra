---
type: Task
id: "ch03-data-plane:t03"
chapter_id: ch03-data-plane
title: "Dedupe the begin quarantine check and pass-throughs in transport"
description: "Delete the duplicated quarantine check in begin and inline single-caller _impl pass-throughs."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch03-data-plane:t02"
read_set:
  - "src/py/vertebra/extensions/broker/transport.py::_BaseSHMBrokerTransport"
  - "src/py/vertebra/extensions/broker/transport.py::SyncSHMBrokerTransport"
  - "src/py/vertebra/extensions/broker/transport.py::AsyncSHMBrokerTransport"
  - "src/py/vertebra/extensions/broker/errors.py::LeaseQuarantinedError"
files:
  - src/py/vertebra/extensions/broker/transport.py
tests:
  - src/py/tests/unit/extensions/test_broker_transport.py
  - src/py/tests/unit/extensions/test_shm_broker.py
estimated_loc: 150
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T16:20:00Z"
last_verified_commit: 86b53a0d
last_reviewed_commit: null
verification_evidence: "begin_transaction quarantine check deduped + single-caller _impl inlined, 115 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T16:20:00Z"
commit: 86b53a0d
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
tags:
  - broker
  - duplication
---

# Dedupe quarantine raises and pass-throughs in transport

## Objective & Scope Boundary

Remove the doubled quarantine check in `begin` and inline single-caller `_impl` methods in `transport.py` (scout findings 5 and 8)[^scout][^transport]. Class: `equivalent`.

## Bounded Read Manifest

- `SyncSHMBrokerTransport.begin` and its async twin: the `lease.quarantined` check runs twice when a lease object is passed.
- Every `return self._<name>_impl(...)` pass-through (9 sites) and the callers of each `_impl`.

## Contracts & Edge Cases

- `begin`: run the quarantine check once, after resolving the lease.
- Pass-throughs: when an `_impl` method has exactly one caller, move its body into that caller. When both twins call it, keep it; the twin rule requires shared non-I/O code in the base.
- Keep every error message string unchanged; tests match on them.

## Test Matrix

| Case | Input | Expected outcome |
| --- | --- | --- |
| Begin on quarantined lease | Quarantined `SyncConnectionLease` | `LeaseQuarantinedError` with the same message as before. |
| Begin by session id | Pinned session string | Lease pinned and begun as before. |
| Existing transport suite | Full files | All pass unchanged. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_broker_transport.py src/py/tests/unit/extensions/test_shm_broker.py -q --tb=short
make lint-py
```

## Acceptance Criteria

- `begin` and its async twin check `lease.quarantined` once.
- No `_impl` method with a single caller remains.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md` — Scout audit: Broker, Drivers, Dialers, Cache, and Storage.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements R1-R9 and Owner Approval Register.
[^transport]: `src/py/vertebra/extensions/broker/transport.py` — SHM broker transport.
