---
type: Task
id: "ch07:t09"
chapter_id: ch07-live-cloud-and-db-tests
title: "Sync SQLAlchemy dialect and SQLSpec adapter OKF chapters (#401-#414)"
description: "Update sqlalchemy-limitations.md, sqlspec-limitations.md, and sqlspec-alchemy-and-dialects.md to remove third-party dialect limits, document 48 SQLAlchemy dialect schemes and 12 SQLSpec adapters, and record unverified cloud/vendor paths."
worksheet_format: compact
status: complete
state: completed
priority: medium
verification_strategy: documentation_validation
depends_on: []
read_set:
  - ".agents/bundles/knowledge/domains/extensions/sqlalchemy-limitations.md:66-102"
  - ".agents/bundles/knowledge/domains/extensions/sqlspec-limitations.md:145-209"
  - ".agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md:217-302"
files:
  - .agents/bundles/knowledge/domains/extensions/sqlalchemy-limitations.md
  - .agents/bundles/knowledge/domains/extensions/sqlspec-limitations.md
  - .agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md
tests: []
estimated_loc: 150
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 7d76117f3
sources:
  - id: sa-limits
    resource: "repo:.agents/bundles/knowledge/domains/extensions/sqlalchemy-limitations.md"
    title: "SQLAlchemy Dialects, DB-API, and Alembic Limitations chapter"
  - id: sqlspec-limits
    resource: "repo:.agents/bundles/knowledge/domains/extensions/sqlspec-limitations.md"
    title: "SQLSpec Adapter, Proxy, and Store Limitations chapter"
  - id: sqlspec-domain
    resource: "repo:.agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md"
    title: "SQLSpec, Advanced Alchemy, and SQLAlchemy Dialects chapter"
  - id: sa-dialects-init
    resource: "repo:src/py/vertebra/extensions/sqlalchemy/dialects/__init__.py::register_sqlalchemy_dialects"
    title: "48-variant SQLAlchemy dialect registry"
  - id: sqlspec-adapters-init
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/__init__.py"
    title: "12-engine SQLSpec adapters facade"
tags:
  - okf-docs
  - sqlalchemy
  - sqlspec
  - dialects
  - adapters
---

## Objective & Scope Boundary

Sync `sqlalchemy-limitations.md` [^sa-limits], `sqlspec-limitations.md` [^sqlspec-limits], and `sqlspec-alchemy-and-dialects.md` [^sqlspec-domain] with `ch04` (`#401`, `#403`, `#405`, `#408`, `#410`, `#412`) [^sa-dialects-init] and `ch06` (`#409`, `#411`, `#413`, `#414`) [^sqlspec-adapters-init] changes.

Scope boundaries:
- Edit only `sqlalchemy-limitations.md`, `sqlspec-limitations.md`, and `sqlspec-alchemy-and-dialects.md`.
- Verify live post-`ch04`/`ch06` class names, Alembic impls, and `sources:` URIs before writing.

## Bounded Read Manifest

- `.agents/bundles/knowledge/domains/extensions/sqlalchemy-limitations.md:66-102` — third-party dialect package requirements and mypy note [^sa-limits]
- `.agents/bundles/knowledge/domains/extensions/sqlspec-limitations.md:145-209` — 8-adapter counts and reset/ADK boundaries [^sqlspec-limits]
- `.agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md:217-302` — 36-scheme dialect table and 8-adapter overview [^sqlspec-domain]

## Contracts & Edge Cases

1. **Self-Contained SQLAlchemy Dialects (`ch04`)**:
   - Remove stale `duckdb-engine`, `sqlalchemy-bigquery`, and `sqlalchemy-spanner` dependency and `ignore_missing_imports` limitations from `sqlalchemy-limitations.md` and `sqlspec-alchemy-and-dialects.md`.
   - Document `48` dialect schemes across `12` engines (adding `db2`, `sybase`, `databricks`) plus `DB2AlembicImpl`, `SybaseAlembicImpl`, and `DatabricksAlembicImpl`.
   - Record that live server/cloud verification for BigQuery (`VERTEBRA_LIVE_BIGQUERY=1`), Spanner (`VERTEBRA_LIVE_SPANNER=1`), Db2 (`VERTEBRA_LIVE_DB2=1`), Sybase (`VERTEBRA_LIVE_SYBASE=1`), and Databricks (`VERTEBRA_LIVE_DATABRICKS=1`) is opt-in and unverified in offline CI (`Refs`).
2. **Self-Contained SQLSpec Adapters (`ch06`)**:
   - Update adapter counts from `8` to `12` in `sqlspec-limitations.md` and `sqlspec-alchemy-and-dialects.md` (`db2`, `sybase`, `databricks`, `datafusion`).
   - Document `DataFusionSyncConfig` / `DataFusionAsyncConfig` and `DataFusionSyncDriver` / `DataFusionAsyncDriver` (`dialect="datafusion"`, `"postgres"` SQLGlot AST parsing, `ParameterStyle.NUMERIC`), `SybaseAsyncDataDictionary`/`DatabricksAsyncDataDictionary`/`DataFusion*DataDictionary` subclassing `SyncDataDictionaryBase`/`AsyncDataDictionaryBase`, and note that live Db2/Sybase/Databricks SQLSpec execution requires external servers/DSN env vars.

## Test Matrix

- Run `bb validate --okf --strict --json` and `make review-check`.

## Verification

- `bb validate --okf --strict --json`
- `make review-check`

## Acceptance Criteria

- Zero stale `duckdb-engine`, `sqlalchemy-bigquery`, `sqlalchemy-spanner`, `36` schemes, or `8` adapters claims remain.
- Truth blocks remain `<= 40` lines and every unverified cloud/vendor path is explicitly recorded.
