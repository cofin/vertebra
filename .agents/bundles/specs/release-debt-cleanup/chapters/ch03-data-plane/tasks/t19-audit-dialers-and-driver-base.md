---
type: Task
id: "ch03-data-plane:t19"
chapter_id: ch03-data-plane
title: "Audit and cut dialers and driver base modules"
description: "Audit db/dialer/{aws,azure,cloudsql}.py and db/driver/{capabilities,_sync,_async}.py for R1-R5 patterns."
worksheet_format: compact
status: stable
state: pending
priority: P3
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/db/dialer/aws.py"
  - "src/py/vertebra/db/dialer/azure.py"
  - "src/py/vertebra/db/dialer/cloudsql.py"
  - "src/py/vertebra/db/driver/capabilities.py"
  - "src/py/vertebra/db/driver/_sync.py"
  - "src/py/vertebra/db/driver/_async.py"
files:
  - src/py/vertebra/db/dialer/aws.py
  - src/py/vertebra/db/dialer/azure.py
  - src/py/vertebra/db/dialer/cloudsql.py
  - src/py/vertebra/db/driver/capabilities.py
  - src/py/vertebra/db/driver/_sync.py
  - src/py/vertebra/db/driver/_async.py
tests:
  - src/py/tests/unit/db/test_cloud_dialers.py
  - src/py/tests/unit/db/test_db_capabilities_and_purity_gates.py
  - src/py/tests/unit/db/test_db_unified_driver_contracts.py
estimated_loc: 200
plan_revision: 1
plan_commit: 83450587
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T02:10:00Z"
commit: null
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md
    title: "Scout audit: Broker, Drivers, Dialers, Cache, and Storage"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements R1-R9 and Owner Approval Register"
  - id: dialer-aws
    resource: src/py/vertebra/db/dialer/aws.py
    title: "AWS dialer"
tags:
  - dialers
  - drivers
  - audit
---

# Audit and cut dialers and driver base modules

## Objective & Scope Boundary

The scout did not audit these files[^scout]. Read them and cut what R1 to R5 cover. `db/dialer/_base.py` and `alloydb.py` belong to `t27`.

## Bounded Read Manifest

- `db/dialer/aws.py`[^dialer-aws], `azure.py`, `cloudsql.py`, `db/driver/capabilities.py`, `db/driver/_sync.py`, `db/driver/_async.py`.

## Contracts & Edge Cases

Look for these patterns from root R1 to R5[^root-spec]:

- `isinstance`, `hasattr`, 3-argument `getattr`, `callable`, and `inspect.isawaitable` on values our code produces or our stubs declare.
- `except Exception` or `suppress(Exception)` around our own code that is not cleanup, a user-callback boundary, or a fail-closed auth path.
- Verbatim or near-verbatim copies, including sync and async twins with identical non-I/O bodies.
- Symbols with no production caller, proven with `git grep -n -F` plus `__all__`, docs, and dynamic-dispatch checks.
- `Any` or `cast()` on our own types.

The chapter keep list in `spec.md` section 2 limits every cut. Each cut is `equivalent` or `behavior_change`, internal. A public change found here stops the cut; report it as a new register row.

- Keep `except BaseException` cleanup in dialers (keep list).
- `db/driver/_sync.py` and `_async.py` sit on the query path. Do not add call frames there; run `make bench-micro` before and after if either changes.

## Test Matrix

| Case | Input | Expected outcome |
| --- | --- | --- |
| Dialer and driver suites | Listed tests | Pass. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_cloud_dialers.py src/py/tests/unit/db/test_db_capabilities_and_purity_gates.py src/py/tests/unit/db/test_db_unified_driver_contracts.py -q --tb=short
make lint-py
```

## Acceptance Criteria

- Every listed file is read and either changed or recorded as clean in the commit message.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md` — Scout audit: Broker, Drivers, Dialers, Cache, and Storage.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements R1-R9 and Owner Approval Register.
[^dialer-aws]: `src/py/vertebra/db/dialer/aws.py` — AWS dialer.
