---
type: Task
id: "ch07:t10"
chapter_id: ch07-live-cloud-and-db-tests
title: "Sync Django backends and cross-driver unverified-path limitations OKF docs (#402-#407, #415)"
description: "Update framework-extension-limitations.md, litestar.md, and database-driver-limitations.md for self-contained Django DuckDB, BigQuery, Spanner, and MSSQL backends and catalog all unverified live-cloud/vendor paths."
worksheet_format: compact
status: complete
state: completed
priority: medium
verification_strategy: documentation_validation
depends_on:
  - "ch07:t03"
  - "ch07:t04"
  - "ch07:t05"
read_set:
  - ".agents/bundles/knowledge/domains/framework/framework-extension-limitations.md:61-98"
  - ".agents/bundles/knowledge/domains/extensions/litestar.md:190-204"
  - ".agents/bundles/knowledge/domains/data/database-driver-limitations.md:178-258"
files:
  - .agents/bundles/knowledge/domains/framework/framework-extension-limitations.md
  - .agents/bundles/knowledge/domains/extensions/litestar.md
  - .agents/bundles/knowledge/domains/data/database-driver-limitations.md
tests: []
estimated_loc: 140
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 7d76117f3
sources:
  - id: fw-limits
    resource: "repo:.agents/bundles/knowledge/domains/framework/framework-extension-limitations.md"
    title: "Framework Extension Limitations chapter"
  - id: ext-litestar
    resource: "repo:.agents/bundles/knowledge/domains/extensions/litestar.md"
    title: "Framework Extensions Litestar, Starlette, FastAPI, Flask, and Django chapter"
  - id: db-driver-limits
    resource: "repo:.agents/bundles/knowledge/domains/data/database-driver-limitations.md"
    title: "Database Driver Limitations chapter"
  - id: django-plugin
    resource: "repo:src/py/vertebra/extensions/django/plugin.py::VertebraPlugin"
    title: "VertebraPlugin Django backend allowlist"
tags:
  - okf-docs
  - django
  - limitations
  - cloud-dialers
  - cockroachdb
---

## Objective & Scope Boundary

Sync `framework-extension-limitations.md` [^fw-limits], `litestar.md` [^ext-litestar], and `database-driver-limitations.md` [^db-driver-limits] with `ch05` Django backends (`#402`, `#404`, `#406`, `#407`) [^django-plugin] and `ch07` live-cloud/CockroachDB test targets (`#415`).

Scope boundaries:
- Edit only `framework-extension-limitations.md`, `litestar.md`, and `database-driver-limitations.md`.
- Verify live post-`ch05` Django backend modules (`duckdb`, `bigquery`, `spanner`, `mssql`) before editing.

## Bounded Read Manifest

- `.agents/bundles/knowledge/domains/framework/framework-extension-limitations.md:61-98` — stale `django-google-spanner` limitation text [^fw-limits]
- `.agents/bundles/knowledge/domains/extensions/litestar.md:190-204` — Django extension summary row listing only 5 backends [^ext-litestar]
- `.agents/bundles/knowledge/domains/data/database-driver-limitations.md:178-258` — Django gap, offline mock verification, and `[MC-SQLR]` Browser caveats [^db-driver-limits]

## Contracts & Edge Cases

1. **Django Backends (`#402`, `#404`, `#406`, `#407`)**:
   - Remove stale "`django-google-spanner` required" and "BigQuery, DuckDB, and SQL Server have no Vertebra Django backend" claims across all three files.
   - Document self-contained backends (`postgresql`, `mysql`, `sqlite3`, `oracle`, `duckdb`, `bigquery`, `spanner` GoogleSQL + Spangres, `mssql`) and `VertebraPlugin` allowlist support, noting DuckDB is verified live on `:memory:` while live BigQuery, Spanner, and SQL Server Django runs remain unverified against external servers in offline CI.
2. **Unverified Cloud & Vendor Path Catalog (`#415`)**:
   - Update `database-driver-limitations.md` `## Cloud IAM, Dialers & Test Coverage Caveats` and `## SQL Server, Spanner & BigQuery Cursor Paths`:
     - CockroachDB (`--cluster=<id>`, `SAVEPOINT cockroach_restart`, `RESET ALL`) is covered by opt-in container suite `test_cockroachdb_live.py` (`make db-conformance ENGINE=cockroachdb`).
     - Live Cloud SQL (`:3307`), AlloyDB (`:5433`), AWS RDS/Aurora DSQL, Azure Entra `FEDAUTH`, MSSQL `[MC-SQLR]` named instances, BigQuery, Spanner, and Databricks cloud paths are wired into opt-in `VERTEBRA_LIVE_*` suites (`test_gcp_cloud_db_live.py`, `test_multicloud_and_named_instance_live.py`, `test_databricks_live.py`) and remain unverified against live cloud endpoints during offline CI.

## Test Matrix

- Run `bb validate --okf --strict --json` and `make review-check`.

## Verification

- `bb validate --okf --strict --json`
- `make review-check`

## Acceptance Criteria

- Zero stale `django-google-spanner` or missing-Django-backend claims remain across the three chapters.
- Every cloud/vendor path without live CI execution is explicitly recorded with `<= 40`-line truth blocks.
