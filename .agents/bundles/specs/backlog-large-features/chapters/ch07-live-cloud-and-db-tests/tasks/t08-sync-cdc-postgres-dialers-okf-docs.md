---
type: Task
id: "ch07:t08"
chapter_id: ch07-live-cloud-and-db-tests
title: "Sync pgoutput v2, multi-engine CDC, CockroachDB, and cloud dialer OKF docs (#400, #415, #416)"
description: "Update postgres-limitations.md, query-pipeline-cdc-and-tenancy.md, and database-drivers-and-dialers.md for pgoutput v2 streaming, MongoDB/MSSQL/Oracle/MySQL change streams, CockroachDB live container runs, and env-gated cloud dialer suites."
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
  - ".agents/bundles/knowledge/domains/data/postgres-limitations.md:50-89"
  - ".agents/bundles/knowledge/domains/data/query-pipeline-cdc-and-tenancy.md:120-187"
  - ".agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md:208-277"
files:
  - .agents/bundles/knowledge/domains/data/postgres-limitations.md
  - .agents/bundles/knowledge/domains/data/query-pipeline-cdc-and-tenancy.md
  - .agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md
tests: []
estimated_loc: 130
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 7d76117f3
sources:
  - id: pg-limits
    resource: "repo:.agents/bundles/knowledge/domains/data/postgres-limitations.md"
    title: "PostgreSQL Native Driver Limitations chapter"
  - id: cdc-domain
    resource: "repo:.agents/bundles/knowledge/domains/data/query-pipeline-cdc-and-tenancy.md"
    title: "Native Pipelines, Change Feeds, and Tenancy chapter"
  - id: drivers-domain
    resource: "repo:.agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md"
    title: "Database Drivers and Cloud Dialers chapter"
  - id: pg-pgoutput
    resource: "repo:src/rs/vertebra-postgres/src/replication/pgoutput.rs::PgOutputDecoder"
    title: "pgoutput v1 and v2 streaming decoder"
tags:
  - okf-docs
  - postgres
  - pgoutput
  - change-streams
  - cockroachdb
  - dialers
---

## Objective & Scope Boundary

Sync `postgres-limitations.md` [^pg-limits], `query-pipeline-cdc-and-tenancy.md` [^cdc-domain], and `database-drivers-and-dialers.md` [^drivers-domain] with `ch03` (`#400`, `#416`) [^pg-pgoutput] and `ch07` (`#415`) changes.

Scope boundaries:
- Edit only `postgres-limitations.md`, `query-pipeline-cdc-and-tenancy.md`, and `database-drivers-and-dialers.md`.
- Verify live `ch03` change-stream symbols (`SyncMongoDBChangeStreamSource`, `SyncMSSQLChangeStreamSource`, `SyncOracleChangeStreamSource`, `SyncMySQLChangeStreamSource`) and `ch07` test paths (`test_cockroachdb_live.py`, `test_gcp_cloud_db_live.py`, `test_multicloud_and_named_instance_live.py`).

## Bounded Read Manifest

- `.agents/bundles/knowledge/domains/data/postgres-limitations.md:50-89` — `pgoutput` v1 and CockroachDB mock-verification lines [^pg-limits]
- `.agents/bundles/knowledge/domains/data/query-pipeline-cdc-and-tenancy.md:120-187` — `PgOutputDecoder` and `ChangeFeed` streaming section [^cdc-domain]
- `.agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md:208-277` — truth block, adapter table, and conformance testing section [^drivers-domain]

## Contracts & Edge Cases

1. **`pgoutput` v2 (`#400`) & Multi-Engine Change Streams (`#416`)**:
   - Update `postgres-limitations.md` and `query-pipeline-cdc-and-tenancy.md` to document `proto_version = 2` streaming (`streaming = 'on'`, `StreamStart`, `StreamStop`, `StreamCommit`, `StreamAbort`, `DEFAULT_MAX_STREAMING_TXS = 1024`) alongside default v1.
   - Document self-contained `SyncChangeSource` / `AsyncChangeSource` implementations for MongoDB (`$changeStream`), MSSQL (`CHANGETABLE(CHANGES ...)`), Oracle (`VERSIONS BETWEEN SCN`), and MySQL (`SHOW BINLOG EVENTS`) backed by `ChangeFeed` spill, noting that unit tests verify protocol/SQL builders offline and live vendor change-stream runs require Docker/external servers.
2. **CockroachDB & Cloud Dialers (`#415`)**:
   - Update `postgres-limitations.md` and `database-drivers-and-dialers.md`: CockroachDB (`--cluster=<id>`, `SAVEPOINT cockroach_restart`, `RESET ALL`) now has an opt-in container suite (`test_cockroachdb_live.py`, `VERTEBRA_CONFORMANCE_ENGINES=cockroachdb`). AlloyDB, Cloud SQL, AWS RDS/Aurora DSQL, Azure Entra `FEDAUTH`, and MSSQL `[MC-SQLR]` named instances have opt-in env-gated integration suites (`test_gcp_cloud_db_live.py`, `test_multicloud_and_named_instance_live.py`) and remain unverified against live cloud services in default CI.

## Test Matrix

- Run `bb validate --okf --strict --json` and `make review-check`.

## Verification

- `bb validate --okf --strict --json`
- `make review-check`

## Acceptance Criteria

- All three data-domain OKF chapters accurately document `pgoutput` v2, 6 change-stream engines, CockroachDB container runs, and env-gated cloud dialer suites with `<= 40`-line truth blocks.
