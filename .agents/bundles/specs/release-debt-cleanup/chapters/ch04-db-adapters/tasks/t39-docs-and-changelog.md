---
type: Task
id: "ch04-db-adapters:t39"
chapter_id: ch04-db-adapters
title: "Update docs, knowledge chapters, and CHANGELOG"
description: "Record ch04 public changes in CHANGELOG.md, update docs references, and point knowledge chapters at the new shared and split modules."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: static_validation
depends_on:
  - "ch04-db-adapters:t31"
  - "ch04-db-adapters:t32"
  - "ch04-db-adapters:t33"
read_set:
  - CHANGELOG.md
  - docs/reference/db.md
  - docs/usage/databases.md
  - docs/usage/cloud-dialers.md
  - .agents/bundles/knowledge/domains/data/gcp-bigquery-and-spanner-drivers.md
  - .agents/bundles/knowledge/domains/data/postgres-native-driver.md
  - .agents/bundles/knowledge/domains/data/database-driver-limitations.md
files:
  - CHANGELOG.md
  - docs/reference/db.md
  - docs/usage/databases.md
  - docs/usage/cloud-dialers.md
  - .agents/bundles/knowledge/domains/data/gcp-bigquery-and-spanner-drivers.md
  - .agents/bundles/knowledge/domains/data/postgres-native-driver.md
  - .agents/bundles/knowledge/domains/data/database-driver-limitations.md
tests: []
estimated_loc: 120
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
  - id: scout-db-adapters
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md
    title: "Scout audit: Database Adapters"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md
    title: "Chapter contracts, keep list, and shared base rules"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Owner Approval Register and Classification Contract"
tags:
  - adapters
  - docs
---

# Update docs, knowledge chapters, and CHANGELOG

## Objective & Scope Boundary

Bring docs in step with this chapter (R9). Deferred register rows get no CHANGELOG entry. [^scout-db-adapters] [^chapter-spec] [^root-spec]

## Bounded Read Manifest

- Chapter spec section 3 targets.
- Each completed task's `verification_evidence` for final names.

## Contracts & Edge Cases

- This task covers unblocked work only. Each blocked task (`t34`–`t38`) adds its own CHANGELOG entry and doc edits when its register row is approved.
- Knowledge chapters cite `db/adapters/_gcp.py`, `spanner/_farmhash.py`, `spanner/_queue_schema.py`, `spanner/_queue_sql.py`, `postgres/_dsn.py`, and the per-engine `_base.py` pattern by path and symbol, with no line numbers.
- Docs use only names that exist after the chapter.
- Knowledge edits keep OKF frontmatter and footnotes matched.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Docs build | `make docs` at finish | No missing mkdocstrings target |
| Removed names | `git grep` for each removed name | Only `CHANGELOG.md` |

## Verification

```bash
uv run --no-sync python -m tools.scripts.review_setup validate
! git grep -n -F -e pgbouncer_mode -e to_redis_config -e redis_hash_slot -- docs .agents/bundles/knowledge
```

## Acceptance Criteria

- Every chapter spec section 3 row is done.
- Bundle validation passes.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Owner Approval Register and Classification Contract.
