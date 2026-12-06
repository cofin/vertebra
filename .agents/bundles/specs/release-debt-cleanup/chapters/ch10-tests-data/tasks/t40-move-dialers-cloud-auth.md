---
type: Task
id: "ch10-tests-data:t40"
chapter_id: ch10-tests-data
title: "Split dialer and cloud-auth tests by module"
description: "Split test_cloud_dialers.py and the dialer half of the channels file into db/dialer/ and db/driver/test_cloud_auth.py."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on:
  - "ch10-tests-data:t39"
read_set:
  - src/py/tests/unit/db/test_cloud_dialers.py
  - src/py/tests/unit/db/test_db_drivers_channels_and_dialers.py
  - src/py/tests/unit/db/dialer/test_cloudsql_alloydb.py
  - src/py/tests/unit/db/dialer/test_aws.py
  - src/py/tests/unit/db/dialer/test_azure.py
  - src/py/tests/unit/db/dialer/test_retry.py
  - src/py/tests/unit/db/driver/test_cloud_auth.py
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/db/test_cloud_dialers.py
  - src/py/tests/unit/db/test_db_drivers_channels_and_dialers.py
  - src/py/tests/unit/db/dialer/__init__.py
  - src/py/tests/unit/db/dialer/test_cloudsql_alloydb.py
  - src/py/tests/unit/db/dialer/test_aws.py
  - src/py/tests/unit/db/dialer/test_azure.py
  - src/py/tests/unit/db/dialer/test_retry.py
  - src/py/tests/unit/db/driver/__init__.py
  - src/py/tests/unit/db/driver/test_cloud_auth.py
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
  - .agents/bundles/knowledge/domains/data/broker-and-shm-leases.md
tests:
  - src/py/tests/unit/db/test_cloud_dialers.py
  - src/py/tests/unit/db/test_db_drivers_channels_and_dialers.py
  - src/py/tests/unit/db/dialer/test_cloudsql_alloydb.py
  - src/py/tests/unit/db/dialer/test_aws.py
  - src/py/tests/unit/db/dialer/test_azure.py
  - src/py/tests/unit/db/dialer/test_retry.py
  - src/py/tests/unit/db/driver/test_cloud_auth.py
estimated_loc: 4200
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
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root cleanup spec, R1-R9 and Owner Approval Register"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
    title: "Chapter rules, keep list, and target layout"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md
    title: "Scout audit of database and extension tests"
  - id: test-matrix
    resource: .agents/bundles/knowledge/testing/polyglot-test-matrix.md
    title: "Test matrix cited source paths"
tags:
  - tests
  - dialer
  - layout
---

# Split dialer and cloud-auth tests by module

## Objective & Scope Boundary

Mirror `vertebra/db/dialer/` and `vertebra/db/driver/_cloud_auth.py` in tests. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- `src/py/tests/unit/db/test_cloud_dialers.py`
- `src/py/tests/unit/db/test_db_drivers_channels_and_dialers.py`
- `src/py/tests/unit/db/dialer/test_cloudsql_alloydb.py`
- `src/py/tests/unit/db/dialer/test_aws.py`
- `src/py/tests/unit/db/dialer/test_azure.py`
- `src/py/tests/unit/db/dialer/test_retry.py`
- `src/py/tests/unit/db/driver/test_cloud_auth.py`
- Chapter spec section 2 rules and keep list.

## Contracts & Edge Cases

- `test_cloudsql_*` and `test_alloydb_*` dialer tests go to `dialer/test_cloudsql_alloydb.py`; `test_native_aws_*` and AWS dialer tests to `dialer/test_aws.py`; `test_native_azure_*` and Azure dialer tests to `dialer/test_azure.py`; connector retry and backoff tests to `dialer/test_retry.py`.
- `test_aws_*_token_provider_*`, `test_azure_entra_token_provider_*`, and `test_aws_rds_root_ca_pem_*` go to `driver/test_cloud_auth.py`.
- AWS, Azure, Cloud SQL, and token-provider tests in `test_db_drivers_channels_and_dialers.py` follow the same routing.
- `test_vertebra_db_lazy_cloud_dialer_resolution_in_fresh_interpreter` keeps its subprocess and goes to `dialer/test_cloudsql_alloydb.py`.
- Every new test directory gets an empty `__init__.py`; without it pytest inserts the directory on `sys.path` and a folder such as `django/` shadows the real package.
- Move test functions verbatim. Only imports, fixtures, and module docstrings change. Fixtures used by more than one new file move to the directory `conftest.py`.
- Update every reference to each moved file in this commit. Run `git grep -n -F '<old basename>' -- . ':!.agents/bundles/log.md' ':!.agents/bundles/specs/release-debt-cleanup'` per moved file and rewrite each hit to the new path, including `polyglot-test-matrix.md` `sources:` and footnotes[^test-matrix].

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Directory suites | `pytest src/py/tests/unit/db/dialer/ src/py/tests/unit/db/driver/test_cloud_auth.py` | Pass with the moved count. |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/db src/py/tests/unit/extensions
uv run --no-sync pytest src/py/tests/unit/db src/py/tests/unit/extensions --collect-only -q
uv run --no-sync pytest src/py/tests/unit/db/dialer/ src/py/tests/unit/db/driver/test_cloud_auth.py -q --tb=short -n auto
```

## Acceptance Criteria

- `test_cloud_dialers.py` no longer exists.
- Dialer tests mirror `vertebra/db/dialer/`.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
[^test-matrix]: `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` — Test matrix cited source paths.
