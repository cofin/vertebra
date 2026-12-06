---
type: Task
id: "ch10-tests-data:t47"
chapter_id: ch10-tests-data
title: "Move broker tests and dissolve GCP and drop-in files"
description: "Move broker transport and SHM tests into extensions/broker/ and route the rest of the GCP and drop-in files."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on:
  - "ch10-tests-data:t46"
read_set:
  - src/py/tests/unit/extensions/test_broker_transport.py
  - src/py/tests/unit/extensions/test_shm_broker.py
  - src/py/tests/unit/extensions/test_shm_lease_broker.py
  - src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py
  - src/py/tests/unit/extensions/test_drop_in_names_and_generics.py
  - src/py/tests/unit/extensions/broker/test_transport.py
  - src/py/tests/unit/extensions/broker/test_shm_broker.py
  - src/py/tests/unit/extensions/broker/test_lease_broker.py
  - src/py/tests/unit/db/adapters/bigquery/test_tools.py
  - src/py/tests/unit/db/adapters/spanner/test_tools.py
  - src/py/tests/unit/extensions/alchemy/test_exports.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery.py
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/extensions/test_broker_transport.py
  - src/py/tests/unit/extensions/test_shm_broker.py
  - src/py/tests/unit/extensions/test_shm_lease_broker.py
  - src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py
  - src/py/tests/unit/extensions/test_drop_in_names_and_generics.py
  - src/py/tests/unit/extensions/broker/__init__.py
  - src/py/tests/unit/extensions/broker/test_transport.py
  - src/py/tests/unit/extensions/broker/test_shm_broker.py
  - src/py/tests/unit/extensions/broker/test_lease_broker.py
  - src/py/tests/unit/db/adapters/bigquery/test_tools.py
  - src/py/tests/unit/db/adapters/spanner/test_tools.py
  - src/py/tests/unit/extensions/alchemy/test_exports.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
  - .agents/bundles/product/product-guidelines.md
  - .agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md
tests:
  - src/py/tests/unit/extensions/test_broker_transport.py
  - src/py/tests/unit/extensions/test_shm_broker.py
  - src/py/tests/unit/extensions/test_shm_lease_broker.py
  - src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py
  - src/py/tests/unit/extensions/test_drop_in_names_and_generics.py
  - src/py/tests/unit/extensions/broker/test_transport.py
  - src/py/tests/unit/extensions/broker/test_shm_broker.py
  - src/py/tests/unit/extensions/broker/test_lease_broker.py
  - src/py/tests/unit/db/adapters/bigquery/test_tools.py
  - src/py/tests/unit/db/adapters/spanner/test_tools.py
  - src/py/tests/unit/extensions/alchemy/test_exports.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py
estimated_loc: 5000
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
  - broker
  - layout
---

# Move broker tests and dissolve GCP and drop-in files

## Objective & Scope Boundary

Mirror `vertebra/extensions/broker/` and empty the GCP and drop-in grab-bags. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- `src/py/tests/unit/extensions/test_broker_transport.py`
- `src/py/tests/unit/extensions/test_shm_broker.py`
- `src/py/tests/unit/extensions/test_shm_lease_broker.py`
- `src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py`
- `src/py/tests/unit/extensions/test_drop_in_names_and_generics.py`
- `src/py/tests/unit/extensions/broker/test_transport.py`
- `src/py/tests/unit/extensions/broker/test_shm_broker.py`
- `src/py/tests/unit/extensions/broker/test_lease_broker.py`
- `src/py/tests/unit/db/adapters/bigquery/test_tools.py`
- `src/py/tests/unit/db/adapters/spanner/test_tools.py`
- `src/py/tests/unit/extensions/alchemy/test_exports.py`
- `src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery.py`
- Chapter spec section 2 rules and keep list.

## Contracts & Edge Cases

- `test_broker_transport.py` to `broker/test_transport.py`; `test_shm_broker.py` to `broker/test_shm_broker.py`; `test_shm_lease_broker.py` to `broker/test_lease_broker.py`.
- `test_gcp_adapters_and_sqlalchemy.py`: agent and provider tool tests that import `vertebra.db.adapters.<engine>.tools` go to `db/adapters/<engine>/test_tools.py`; the remaining `test_bigquery_*` and `test_spanner_*` tests go to the SQLSpec engine files.
- `test_drop_in_names_and_generics.py`: alchemy and advanced-alchemy name tests go to `alchemy/test_exports.py`; cloud-auth tests go to the engine `test_config.py` files.
- If an agent-tool test imports only `vertebra.agent`, list it in the commit message for ch11; do not create files under `tests/unit/agent/`.
- Every new test directory gets an empty `__init__.py`; without it pytest inserts the directory on `sys.path` and a folder such as `django/` shadows the real package.
- Move test functions verbatim. Only imports, fixtures, and module docstrings change. Fixtures used by more than one new file move to the directory `conftest.py`.
- Update every reference to each moved file in this commit. Run `git grep -n -F '<old basename>' -- . ':!.agents/bundles/log.md' ':!.agents/bundles/specs/release-debt-cleanup'` per moved file and rewrite each hit to the new path, including `polyglot-test-matrix.md` `sources:` and footnotes[^test-matrix].

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Directory suites | `pytest src/py/tests/unit/extensions/broker/ src/py/tests/unit/extensions/alchemy/` | Pass with the moved count. |
| Files gone | GCP and drop-in files | Missing. |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/db src/py/tests/unit/extensions
uv run --no-sync pytest src/py/tests/unit/db src/py/tests/unit/extensions --collect-only -q
uv run --no-sync pytest src/py/tests/unit/extensions/broker/ src/py/tests/unit/extensions/alchemy/test_exports.py src/py/tests/unit/db/adapters/bigquery/test_tools.py src/py/tests/unit/db/adapters/spanner/test_tools.py -q --tb=short -n auto
```

## Acceptance Criteria

- The broker, GCP, and drop-in files no longer exist at the `extensions/` root.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
[^test-matrix]: `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` — Test matrix cited source paths.
