---
type: Task
id: "ch12:t13"
chapter_id: ch12-packaging-and-docs
title: "Sync SQLAlchemy, Alchemy, and queues/email knowledge chapters (#529)"
description: "Update sqlalchemy-limitations.md, alchemy-limitations.md, and distributed-queues-and-email.md against live source after ch08 and ch09 fixes."
worksheet_format: compact
status: draft
state: pending
priority: medium
verification_strategy: documentation_validation
depends_on: []
read_set:
  - ".agents/bundles/knowledge/domains/extensions/sqlalchemy-limitations.md:68-89"
  - ".agents/bundles/knowledge/domains/extensions/alchemy-limitations.md:73-101"
  - ".agents/bundles/knowledge/domains/framework/distributed-queues-and-email.md:121-172"
files:
  - .agents/bundles/knowledge/domains/extensions/sqlalchemy-limitations.md
  - .agents/bundles/knowledge/domains/extensions/alchemy-limitations.md
  - .agents/bundles/knowledge/domains/framework/distributed-queues-and-email.md
tests: []
estimated_loc: 150
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: sqlalchemy-limits
    resource: "repo:.agents/bundles/knowledge/domains/extensions/sqlalchemy-limitations.md"
    title: "SQLAlchemy dialects, DB-API, and Alembic limitations"
  - id: alchemy-limits
    resource: "repo:.agents/bundles/knowledge/domains/extensions/alchemy-limitations.md"
    title: "Advanced Alchemy and cache limitations"
  - id: queues-and-email
    resource: "repo:.agents/bundles/knowledge/domains/framework/distributed-queues-and-email.md"
    title: "Distributed queues, cron leader election, and transactional email"
tags:
  - okf-docs
  - limitations
  - sqlalchemy
  - alchemy
  - queues
  - email
  - issue-529
---

## Objective & Scope Boundary

Sync `sqlalchemy-limitations.md`, `alchemy-limitations.md`, and `distributed-queues-and-email.md` against live source after `ch05`, `ch08`, and `ch09` land, removing fixed defect statements and updating the backend/transport tables.

Scope boundaries:
- Edit only `.agents/bundles/knowledge/domains/extensions/sqlalchemy-limitations.md`, `.agents/bundles/knowledge/domains/extensions/alchemy-limitations.md`, and `.agents/bundles/knowledge/domains/framework/distributed-queues-and-email.md`.
- Preserve `<!-- truth: start --> ... <!-- truth: end -->` bounds (`<= 40` lines), valid `sources:` `repo:` URIs, inline `[^id]` citations, and zero standalone `---` rules.

## Bounded Read Manifest

- `.agents/bundles/knowledge/domains/extensions/sqlalchemy-limitations.md:68-89` — DB-API transaction support, SQLite `AUTOCOMMIT`, and dialect boundaries[^sqlalchemy-limits]
- `.agents/bundles/knowledge/domains/extensions/alchemy-limitations.md:73-101` — `ShmLeaseTable` cache invalidation rings and `PgVector` `dimensions` / `adapt()` caveat[^alchemy-limits]
- `.agents/bundles/knowledge/domains/framework/distributed-queues-and-email.md:121-172` — queue backends table (`MySQL`/`MariaDB`, `MSSQL`, `DuckDB`, `MongoDB`, `metadata`/cancel), `SharedQueue` capacity/spill, and email transports (`SES` attachments/raw MIME and new transports)[^queues-and-email]

## Contracts & Edge Cases

1. **`domains/extensions/sqlalchemy-limitations.md`**:
   - Sync `ch05` DB-API transaction changes (BigQuery/Spanner/Databricks) and `ch09` SQLAlchemy SQLite `AUTOCOMMIT` fixes against live `db/dbapi/` and `extensions/sqlalchemy/dialects/sqlite.py`.
   - Retain verified greenlet, `ensure_module`, and Alembic `--sql` boundaries.
2. **`domains/extensions/alchemy-limitations.md`**:
   - Remove resolved `ch08` and `ch09` defect claims (missing `ShmLeaseTable` invalidation-ring support in Python cache stores and `PgVector` `dimensions` reset on `adapt()`).
   - Retain verified `query_cache_size`, `SharedCache` size bounds, and `SchemaServiceMixin` typing boundaries.
3. **`domains/framework/distributed-queues-and-email.md`**:
   - Update the queue backends table and truth block for `ch08` (`MySQL`/`MariaDB`, `MSSQL`, `DuckDB`, and `MongoDB` queue backends, job `metadata` persistence, cancel requests, sync enqueue on async-only backends, and `SharedQueue` capacity/spill).
   - Update `## 3. Transactional Email Transports` for `ch09` (`SESEmailTransport` attachments/raw MIME and any added email transports).

## Test Matrix

- Every updated bullet and table row matches post-`ch09` live code with verified `sources:` `repo:` URIs.
- `bb okf validate --strict --json` reports zero errors on all three files.

## Verification

- `bb okf validate --strict --json`
- `make review-check`

## Acceptance Criteria

- Resolved `ch08` and `ch09` gaps are synced across `sqlalchemy-limitations.md`, `alchemy-limitations.md`, and `distributed-queues-and-email.md`.
- `bb okf validate --strict --json` and `make review-check` pass with zero findings.
