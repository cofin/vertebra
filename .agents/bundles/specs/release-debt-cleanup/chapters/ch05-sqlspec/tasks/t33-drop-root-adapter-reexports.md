---
type: Task
id: "ch05-sqlspec:t33"
chapter_id: ch05-sqlspec
title: "Drop duplicate root adapter re-exports (PA-14)"
description: "Remove adapter names re-exported from vertebra.extensions.sqlspec; they stay importable from vertebra.extensions.sqlspec.adapters."
worksheet_format: compact
status: stable
state: deferred
priority: P3
verification_strategy: regression_tdd
depends_on:
  - "ch05-sqlspec:t18"
  - "ch05-sqlspec:t30"
  - "ch05-sqlspec:t32"
read_set:
  - src/py/vertebra/extensions/sqlspec/__init__.py
  - src/py/vertebra/extensions/sqlspec/adapters/__init__.py
files:
  - src/py/vertebra/extensions/sqlspec/__init__.py
  - src/py/tests/unit/extensions/test_drop_in_names_and_generics.py
  - docs/reference/extensions.md
  - .agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md
  - CHANGELOG.md
tests:
  - src/py/tests/unit/extensions/test_drop_in_names_and_generics.py
estimated_loc: 300
plan_revision: 1
plan_commit: 83450587
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
deferred_by: "user"
deferred_reason: "Owner declined PA-14: keep the root re-exports"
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
    title: "Root spec: requirements, classification, and Owner Approval Register"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md
    title: "Scout audit: SQLSpec Extension"
  - id: root-init
    resource: src/py/vertebra/extensions/sqlspec/__init__.py
    title: "Root SQLSpec extension exports"
  - id: adapters-init
    resource: src/py/vertebra/extensions/sqlspec/adapters/__init__.py
    title: "Adapter package exports"
tags:
  - sqlspec
  - cleanup
  - exports
  - public-api
---

# Drop duplicate root adapter re-exports (PA-14)

## Objective & Scope Boundary

Implement register row PA-14 if approved [^root-spec]. The recommendation is decline; t18 already covers the plumbing. A declined row turns this task `deferred` with `deferred_by: "user"`. Class: `behavior_change`, public. Requirement: R3.

## Bounded Read Manifest

- Root `__init__.py` adapter names (205 of the 238 adapter names) and the comprehension from t18.

## Contracts & Edge Cases

- Root `__all__` keeps only root names (plugin, provider, proxy, storage, events).
- Update tests, docs, the knowledge chapter, and CHANGELOG to import adapter names from `vertebra.extensions.sqlspec.adapters`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Removed name | `from vertebra.extensions.sqlspec import PostgresSyncConfig` | `ImportError` |
| Adapter path | `from vertebra.extensions.sqlspec.adapters import PostgresSyncConfig` | Resolves |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec && uv run --no-sync pyright src/py/vertebra/extensions/sqlspec
uv run --no-sync pytest \
  src/py/tests/unit/extensions/test_drop_in_names_and_generics.py \
  -q --tb=short
```

## Acceptance Criteria

- Root `__all__` holds no adapter names.
- CHANGELOG names the change under PA-14.
- The Verification commands pass. Pass counts match the pre-task run, minus tests deleted on purpose.

Provenance: [^scout], [^root-init], [^adapters-init].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification, and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md` — Scout audit: SQLSpec Extension.
[^root-init]: `src/py/vertebra/extensions/sqlspec/__init__.py` — Root SQLSpec extension exports.
[^adapters-init]: `src/py/vertebra/extensions/sqlspec/adapters/__init__.py` — Adapter package exports.
