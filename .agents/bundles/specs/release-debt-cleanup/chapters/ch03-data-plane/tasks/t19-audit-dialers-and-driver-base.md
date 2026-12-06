---
type: Task
id: "ch03-data-plane:t19"
chapter_id: ch03-data-plane
title: "Cut duplicate dialer methods and Arrow cursor probe"
description: "Delete four duplicate methods and unused ssl import in db/dialer/aws.py and remove hasattr(table, 'to_batches') probes in db/driver/_sync.py and _async.py."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/db/dialer/aws.py"
  - "src/py/vertebra/db/driver/_sync.py"
  - "src/py/vertebra/db/driver/_async.py"
files:
  - src/py/vertebra/db/dialer/aws.py
  - src/py/vertebra/db/driver/_sync.py
  - src/py/vertebra/db/driver/_async.py
tests:
  - src/py/tests/unit/db/test_cloud_dialers.py
  - src/py/tests/unit/db/test_db_capabilities_and_purity_gates.py
  - src/py/tests/unit/db/test_db_unified_driver_contracts.py
estimated_loc: 45
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T16:20:00Z"
last_verified_commit: 9777c8e9
last_reviewed_commit: null
verification_evidence: "duplicate Aurora DSQL methods + to_batches probes removed, 399 passed, ruff/mypy/pyright 0 errors"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T16:20:00Z"
commit: 9777c8e9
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
  - duplication
  - over-check
---

# Cut duplicate dialer methods and Arrow cursor probe

## Objective & Scope Boundary

Apply concrete R1, R3, and R4 cuts to `db/dialer/aws.py`, `db/driver/_sync.py`, and `db/driver/_async.py`[^scout][^root-spec]. `db/dialer/azure.py`, `db/dialer/cloudsql.py`, and `db/driver/capabilities.py` are clean and out of scope. `db/dialer/_base.py` and `alloydb.py` belong to `t27`. Class: `equivalent`.

## Bounded Read Manifest

- `db/dialer/aws.py:6,454-457,464-467,474-480`: unused `import ssl` and four verbatim-duplicate methods on `_BaseAwsAuroraDsqlDialer` (`database`, `ssl_context`, `build_tls_context`, `invalidate_token`) already inherited from `_BaseTokenDialerMixin`[^dialer-aws].
- `db/driver/_sync.py:223` and `db/driver/_async.py:231`: `if hasattr(table, "to_batches"):` guard on `cursor.to_arrow_table()`.

## Contracts & Edge Cases

- `db/dialer/aws.py:6,454-457,464-467,474-480`: delete the four verbatim-duplicate methods on `_BaseAwsAuroraDsqlDialer` (`database`, `ssl_context`, `build_tls_context`, `invalidate_token`) so they inherit directly from `_BaseTokenDialerMixin`, and remove unused `import ssl`.
- `db/driver/_sync.py:223` and `db/driver/_async.py:231`: remove `if hasattr(table, "to_batches"):` on `cursor.to_arrow_table()` and call `table.to_batches()` directly. Keep `getattr(self, "dialect", "ansi")`.
- Keep `except BaseException` cleanup in dialers (keep list).
- `db/driver/_sync.py` and `_async.py` sit on the query path; do not add call frames and run `make bench-micro` before and after.

## Test Matrix

| Case | Input | Expected outcome |
| --- | --- | --- |
| AWS Aurora DSQL dialer | `database`, `ssl_context`, `build_tls_context`, `invalidate_token` | Inherited from `_BaseTokenDialerMixin` with identical behavior. |
| Arrow table batches | `cursor.to_arrow_table()` in sync and async drivers | Calls `to_batches()` directly without `hasattr`. |

## Verification

```bash
make bench-micro
uv run --no-sync pytest src/py/tests/unit/db/test_cloud_dialers.py src/py/tests/unit/db/test_db_capabilities_and_purity_gates.py src/py/tests/unit/db/test_db_unified_driver_contracts.py -q --tb=short
make lint-py
make bench-micro
```

## Acceptance Criteria

- `_BaseAwsAuroraDsqlDialer` in `db/dialer/aws.py` does not redefine `database`, `ssl_context`, `build_tls_context`, or `invalidate_token`, and `aws.py` does not import `ssl`.
- `db/driver/_sync.py` and `db/driver/_async.py` contain no `hasattr(table, "to_batches")`.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md` — Scout audit: Broker, Drivers, Dialers, Cache, and Storage.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements R1-R9 and Owner Approval Register.
[^dialer-aws]: `src/py/vertebra/db/dialer/aws.py` — AWS dialer.
