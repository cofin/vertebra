---
type: Task
id: t01-protect-catalog-entries
chapter_id: null
title: Protect Existing Catalog Entries
description: Preserve Dataplex resource identity and reject overlapping or destructive sync plans.
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/py/vertebra/agent/knowledge_catalog.py
  - src/py/tests/unit/agent/test_knowledge_catalog_client.py
files:
  - src/py/vertebra/agent/knowledge_catalog.py
tests:
  - src/py/tests/unit/agent/test_knowledge_catalog_client.py
estimated_loc: 100
plan_revision: 3
plan_commit: cdf651cb88e2152c79292708b2528403f369dcab
commit: 11f8d8dfe9981ea14112bfa8120f96843bdc28a1
sources: []
tags: [okf, dataplex]
claimed_by: null
claimed_at: null
last_verified_at: 2026-11-28T20:17:00Z
last_verified_commit: 11f8d8dfe9981ea14112bfa8120f96843bdc28a1
verification_evidence: "213 OKF tests passed. Ruff and mypy passed."
---

## Objective & Scope Boundary

Implement R1 and R2 for both public clients.

## Bounded Read Manifest

Read `CatalogEntryRecord.from_dataplex_dict`, the shared sync planner, both public sync methods, and existing sync and transport fixtures.

## Contracts & Edge Cases

Preserve the full identifier following `/entries/`. Reject malformed list results and duplicate planned IDs before any mutation. Check source system, exact format, the digest label format, and the source path before classifying an existing record. Raise `ImproperConfigurationError` with the conflicting ID on mismatch. Fail before listing when pruning is requested. Preserve incremental creates, updates, skips, and partial write reporting for legacy entries that satisfy the ownership checks. The provider does not expose an entry PATCH precondition, so the compatibility guide requires one writer per target during sync.

## Test Matrix

- Existing nested `docs/a` and flat `a` appear as distinct records in each client.
- A desired entry with missing ownership, a foreign source path, or malformed markers causes both clients to reject the whole plan with zero mutations, even with a matching digest.
- Distinct local paths that map to the same ID fail before mutation.
- Pruning requested with an empty bundle causes both clients to reject the call before transport invocation.
- Reapplying an unchanged owned bundle issues no write.

## Verification

Run `.venv/bin/ruff check src/py/vertebra/agent/knowledge_catalog.py src/py/tests/unit/agent/test_knowledge_catalog_client.py` and `uv run --no-sync pytest -q src/py/tests/unit/agent/test_knowledge_catalog_client.py src/py/tests/unit/agent/test_okf_bundle_serializer.py`.

## Acceptance Criteria

The new public behavior tests pass with both clients and the targeted gate exits zero.
