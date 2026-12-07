---
type: Task
id: "ch10-tests-data:t34"
chapter_id: ch10-tests-data
title: "Move db core, dialer, DB-API, and broker tests"
description: "Dissolve the OLAP, channels, and Postgres data-plane grab-bags, move dialer, cloud-auth, capability, contract, registry, DB-API, and broker tests into mirrored directories."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch10-tests-data:t33"
read_set:
  - src/py/tests/unit/db/test_enterprise_olap_drivers.py
  - src/py/tests/unit/db/test_cloud_dialers.py
  - src/py/tests/unit/db/test_db_drivers_channels_and_dialers.py
  - src/py/tests/unit/db/test_pg_dataplane_and_datafusion.py
  - src/py/tests/unit/db/test_db_capabilities_and_purity_gates.py
  - src/py/tests/unit/db/test_registry_shared_broker.py
  - src/py/tests/unit/db/test_db_unified_driver_contracts.py
  - src/py/tests/unit/db/test_async_broker_lease.py
  - src/py/tests/unit/db/test_dbapi_standalone.py
  - src/py/tests/unit/extensions/test_broker_transport.py
  - src/py/tests/unit/extensions/test_shm_broker.py
  - src/py/tests/unit/extensions/test_shm_lease_broker.py
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
  - .agents/bundles/knowledge/domains/data/broker-and-shm-leases.md
  - .agents/bundles/knowledge/decisions/adr-002-two-tier-shm-database-and-arrow-data-plane.md
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/db/test_enterprise_olap_drivers.py
  - src/py/tests/unit/db/test_cloud_dialers.py
  - src/py/tests/unit/db/test_db_drivers_channels_and_dialers.py
  - src/py/tests/unit/db/test_pg_dataplane_and_datafusion.py
  - src/py/tests/unit/db/test_db_capabilities_and_purity_gates.py
  - src/py/tests/unit/db/test_registry_shared_broker.py
  - src/py/tests/unit/db/test_db_unified_driver_contracts.py
  - src/py/tests/unit/db/test_async_broker_lease.py
  - src/py/tests/unit/db/test_dbapi_standalone.py
  - src/py/tests/unit/db/test_arrow.py
  - src/py/tests/unit/db/test_rls.py
  - src/py/tests/unit/db/test_cdc.py
  - src/py/tests/unit/db/test_registry.py
  - src/py/tests/unit/db/dialer/__init__.py
  - src/py/tests/unit/db/dialer/test_cloudsql_alloydb.py
  - src/py/tests/unit/db/dialer/test_aws.py
  - src/py/tests/unit/db/dialer/test_azure.py
  - src/py/tests/unit/db/dialer/test_retry.py
  - src/py/tests/unit/db/driver/__init__.py
  - src/py/tests/unit/db/driver/test_cloud_auth.py
  - src/py/tests/unit/db/driver/test_errors.py
  - src/py/tests/unit/db/driver/test_capabilities.py
  - src/py/tests/unit/db/driver/test_contracts.py
  - src/py/tests/unit/db/driver/test_lease.py
  - src/py/tests/unit/db/dbapi/__init__.py
  - src/py/tests/unit/db/dbapi/test_dbapi.py
  - src/py/tests/unit/db/adapters/datafusion/__init__.py
  - src/py/tests/unit/db/adapters/datafusion/test_datafusion.py
  - src/py/tests/unit/db/adapters/mssql/test_driver.py
  - src/py/tests/unit/db/adapters/duckdb/test_driver.py
  - src/py/tests/unit/db/adapters/oracle/test_driver.py
  - src/py/tests/unit/db/adapters/postgres/test_driver.py
  - src/py/tests/unit/db/adapters/postgres/test_notify.py
  - src/py/tests/unit/db/adapters/postgres/test_embeddings.py
  - src/py/tests/unit/framework/test_channels.py
  - src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py
  - src/py/tests/unit/extensions/test_sqlalchemy_vtb_dialects_and_dbapi.py
  - src/py/tests/unit/extensions/test_broker_transport.py
  - src/py/tests/unit/extensions/test_shm_broker.py
  - src/py/tests/unit/extensions/test_shm_lease_broker.py
  - src/py/tests/unit/extensions/broker/__init__.py
  - src/py/tests/unit/extensions/broker/test_transport.py
  - src/py/tests/unit/extensions/broker/test_shm_broker.py
  - src/py/tests/unit/extensions/broker/test_lease_broker.py
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
  - .agents/bundles/knowledge/domains/data/broker-and-shm-leases.md
  - .agents/bundles/knowledge/decisions/adr-002-two-tier-shm-database-and-arrow-data-plane.md
tests:
  - src/py/tests/unit/db/
  - src/py/tests/unit/framework/test_channels.py
  - src/py/tests/unit/extensions/broker/
estimated_loc: 2800
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T06:55:00Z"
last_verified_commit: c9781388
last_reviewed_commit: bc69d87d
verification_evidence: "Remaining flat db files and broker tests moved into mirrored layout; 9187 collected, 1985 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T07:17:00Z"
commit: c9781388
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root cleanup spec, R1-R9 and Owner Approval Register"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
    title: "Chapter rules, keep list, and target layout"
  - id: test-matrix
    resource: .agents/bundles/knowledge/testing/polyglot-test-matrix.md
    title: "Test matrix with cited test source paths"
tags:
  - tests
  - database
  - broker
  - layout
---

# Move db core, dialer, DB-API, and broker tests

## Objective & Scope Boundary

Dissolve the three remaining db grab-bags (`test_enterprise_olap_drivers.py`, `test_db_drivers_channels_and_dialers.py`, `test_pg_dataplane_and_datafusion.py`), place dialer, driver, registry, DB-API, and DataFusion tests in their mirrored directories, and move the three extension broker test files into `extensions/broker/`. This task follows the chapter rules[^chapter-spec] and the root spec[^root-spec].

## Bounded Read Manifest

- All source db and broker test files listed in `files:`
- `.agents/bundles/knowledge/testing/polyglot-test-matrix.md`[^test-matrix]
- `.agents/bundles/knowledge/domains/data/broker-and-shm-leases.md`
- `.agents/bundles/knowledge/decisions/adr-002-two-tier-shm-database-and-arrow-data-plane.md`

## Contracts & Edge Cases

- Create empty `__init__.py` in `db/dialer/`, `db/driver/`, `db/dbapi/`, `db/adapters/datafusion/`, and `extensions/broker/`.
- Dissolve `test_enterprise_olap_drivers.py`: engine tests -> `db/adapters/<engine>/test_driver.py`; Arrow SHM and cursor-view tests -> `db/test_arrow.py`; tenant predicate tests -> `db/test_rls.py`; `test_sqlspec_*` -> `extensions/test_sqlspec_driver_dispatch.py`; `test_sqlalchemy_*` -> `extensions/test_sqlalchemy_vtb_dialects_and_dbapi.py`.
- Split dialers and cloud auth (`test_cloud_dialers.py` and matching tests in `test_db_drivers_channels_and_dialers.py`): Cloud SQL/AlloyDB (including `test_vertebra_db_lazy_cloud_dialer_resolution_in_fresh_interpreter`) -> `dialer/test_cloudsql_alloydb.py`; AWS -> `dialer/test_aws.py`; Azure -> `dialer/test_azure.py`; retry/backoff -> `dialer/test_retry.py`; AWS/Azure token-provider and RDS CA PEM -> `driver/test_cloud_auth.py`.
- Dissolve `test_db_drivers_channels_and_dialers.py` and `test_pg_dataplane_and_datafusion.py`: `test_channel_bus_*` -> new `src/py/tests/unit/framework/test_channels.py` (with `db/_doubles.py` conformer imports; `ch11-tests-core:t15` appends to this file); Arrow/memfd SHM -> `db/test_arrow.py`; error classes -> `db/driver/test_errors.py`; tenant/RLS -> `db/test_rls.py`; DataFusion -> `db/adapters/datafusion/test_datafusion.py`; Postgres notify -> `postgres/test_notify.py`; embeddings -> `postgres/test_embeddings.py`; CDC -> `db/test_cdc.py`.
- Move core driver/registry/DB-API: `test_db_capabilities_and_purity_gates.py` -> `driver/test_capabilities.py`, `db/test_registry.py` (merged with `test_registry_shared_broker.py`), `extensions/test_sqlspec_driver_dispatch.py` (`test_sqlspec_bases_reuse_one_exception_handler`), and `dbapi/test_dbapi.py`; `test_db_unified_driver_contracts.py` -> `driver/test_contracts.py` with its lease tests merged into `driver/test_lease.py` alongside `test_async_broker_lease.py`; `test_dbapi_standalone.py` -> `dbapi/test_dbapi.py`.
- Move broker tests: `test_broker_transport.py` -> `extensions/broker/test_transport.py`, `test_shm_broker.py` -> `extensions/broker/test_shm_broker.py`, `test_shm_lease_broker.py` -> `extensions/broker/test_lease_broker.py`.
- Move test functions verbatim and update every reference to each moved file (`git grep -n -F '<old basename>' -- . ':!.agents/bundles/log.md' ':!.agents/bundles/specs/release-debt-cleanup'`), including `polyglot-test-matrix.md`[^test-matrix], `broker-and-shm-leases.md`, and `adr-002`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Count preserved | `pytest src/py/tests/unit/db src/py/tests/unit/extensions src/py/tests/unit/framework/test_channels.py --collect-only -q \| tail -1` before vs after | Equal. |
| Suites pass | Targeted pytest | Pass. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/dialer src/py/tests/unit/db/driver src/py/tests/unit/db/dbapi src/py/tests/unit/db/adapters/datafusion src/py/tests/unit/db/test_arrow.py src/py/tests/unit/db/test_rls.py src/py/tests/unit/db/test_cdc.py src/py/tests/unit/db/test_registry.py src/py/tests/unit/framework/test_channels.py src/py/tests/unit/extensions/broker -q --tb=short -n auto
uv run --no-sync python -m tools.scripts.review_setup validate
```

## Acceptance Criteria

- Every flat db file outside the four keep-list files and `test_import_boundaries.py` is dissolved into the mirrored layout.
- Broker extension tests live under `src/py/tests/unit/extensions/broker/` with `__init__.py` present.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^test-matrix]: `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` — Test matrix with cited test source paths.
