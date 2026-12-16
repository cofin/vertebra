---
type: Task
id: "ch12:t11"
chapter_id: ch12-packaging-and-docs
title: "Sync Postgres, SQLite, and Rust driver crate limitation chapters (#529)"
description: "Update postgres-limitations.md, sqlite-limitations.md, and rust-driver-crate-limitations.md against live source after ch04 through ch07 fixes."
worksheet_format: compact
status: draft
state: pending
priority: medium
verification_strategy: documentation_validation
depends_on: []
read_set:
  - ".agents/bundles/knowledge/domains/data/postgres-limitations.md:52-81"
  - ".agents/bundles/knowledge/domains/data/sqlite-limitations.md:68-100"
  - ".agents/bundles/knowledge/domains/data/rust-driver-crate-limitations.md:338-490"
files:
  - .agents/bundles/knowledge/domains/data/postgres-limitations.md
  - .agents/bundles/knowledge/domains/data/sqlite-limitations.md
  - .agents/bundles/knowledge/domains/data/rust-driver-crate-limitations.md
tests: []
estimated_loc: 180
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: postgres-limits
    resource: "repo:.agents/bundles/knowledge/domains/data/postgres-limitations.md"
    title: "PostgreSQL native driver limitations"
  - id: sqlite-limits
    resource: "repo:.agents/bundles/knowledge/domains/data/sqlite-limitations.md"
    title: "SQLite native driver limitations"
  - id: rust-crate-limits
    resource: "repo:.agents/bundles/knowledge/domains/data/rust-driver-crate-limitations.md"
    title: "Cross-crate Rust database and cache driver limitations"
tags:
  - okf-docs
  - limitations
  - postgres
  - sqlite
  - rust-drivers
  - issue-529
---

## Objective & Scope Boundary

Sync `postgres-limitations.md`, `sqlite-limitations.md`, and `rust-driver-crate-limitations.md` against live source after `ch04`, `ch05`, `ch06`, and `ch07` land, removing fixed defect statements and keeping accurate runtime boundaries.

Scope boundaries:
- Edit only `.agents/bundles/knowledge/domains/data/postgres-limitations.md`, `.agents/bundles/knowledge/domains/data/sqlite-limitations.md`, and `.agents/bundles/knowledge/domains/data/rust-driver-crate-limitations.md`.
- Preserve `<!-- truth: start --> ... <!-- truth: end -->` bounds (`<= 40` lines), valid `sources:` `repo:` URIs, inline `[^id]` citations, and zero standalone `---` rules.

## Bounded Read Manifest

- `.agents/bundles/knowledge/domains/data/postgres-limitations.md:52-81` — replication DDL, `notify.py` readiness, autocommit pool reset, pooled query cancellation, `execute_many` `timeout`/`parameter_oids`, and OAuth2 clock notes[^postgres-limits]
- `.agents/bundles/knowledge/domains/data/sqlite-limitations.md:68-100` — shared in-memory database handling, Arrow schema hints, cancelled fetch row handling, and SQLAlchemy `AUTOCOMMIT` notes[^sqlite-limits]
- `.agents/bundles/knowledge/domains/data/rust-driver-crate-limitations.md:338-490` — `Verified Bugs and Missing Code Gaps` across DuckDB, SQLite, MSSQL, Db2, Sybase, Databricks, MongoDB, Postgres, and RESP crates[^rust-crate-limits]

## Contracts & Edge Cases

1. **`domains/data/postgres-limitations.md`**:
   - Update resolved `ch04` and `ch07` items (`execute_many` `timeout`/`parameter_oids`, replication `slot`/publication DDL, pooled query cancellation without retiring sockets, `notify.py` LISTEN readiness, autocommit reset detection, cursor lease handling, token cache clock hook, and Postgres channel binding / broker `sslmode`).
   - Retain verified operational boundaries (PgBouncer `direct_dsn`, Docker-only live tests).
2. **`domains/data/sqlite-limitations.md`**:
   - Update resolved `ch05` and `ch09` items (shared in-memory database support, Arrow schema hints, cancelled fetch row handling, and SQLAlchemy `AUTOCOMMIT` isolation level).
   - Retain verified WAL single-writer and `load_extension` boundaries.
3. **`domains/data/rust-driver-crate-limitations.md`**:
   - Remove resolved `ch04`–`ch07` bugs from `## Verified Bugs and Missing Code Gaps`. Update DuckDB (`TIMESTAMP`/`UUID`/`httpfs`), SQLite (shared memory/cancelled fetch), MSSQL (TDS reset/`nextset`/`ca_pem`/Entra/tenant/vector), Db2 (cancel/LOB/`pipeline()`), and Sybase (plaintext retry/pooling/`pipeline()`). Also update Databricks (Thrift Cloud Fetch refresh/i32 cast), MongoDB (`socket_timeout_ms`/GSSAPI/`pipeline()`), Postgres (`Protocol` transience/broker `sslmode`), and RESP (`RespConfig`/tracking/Sentinel).
   - Keep only genuine remaining crate-level constraints and external vendor limits verified in live Rust source.

## Test Matrix

- Every updated bullet matches post-`ch07` and post-`ch09` live source with verified `sources:` `repo:` URIs.
- `bb okf validate --strict --json` reports zero errors or trust-currency warnings on all three files.

## Verification

- `bb okf validate --strict --json`
- `make review-check`

## Acceptance Criteria

- Resolved `ch04`–`ch07` driver defects are removed from `postgres-limitations.md`, `sqlite-limitations.md`, and `rust-driver-crate-limitations.md`.
- `bb okf validate --strict --json` and `make review-check` pass with zero findings.
