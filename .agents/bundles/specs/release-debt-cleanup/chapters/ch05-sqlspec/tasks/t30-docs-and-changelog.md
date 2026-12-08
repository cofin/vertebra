---
type: Task
id: "ch05-sqlspec:t30"
chapter_id: ch05-sqlspec
title: "Sync SQLSpec docs, knowledge, and changelog"
description: "Update docs/reference/extensions.md, the SQLSpec knowledge chapter, and CHANGELOG.md for the chapter's moved modules and shared helpers."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: static_validation
depends_on:
  - "ch05-sqlspec:t19"
  - "ch05-sqlspec:t28"
  - "ch05-sqlspec:t29"
read_set:
  - docs/reference/extensions.md
  - .agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md
  - CHANGELOG.md
files:
  - docs/reference/extensions.md
  - .agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md
  - CHANGELOG.md
tests: []
estimated_loc: 80
plan_revision: 2
plan_commit: a75234db
state_revision: 3
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T23:05:00Z"
last_verified_commit: 234bd468
last_reviewed_commit: 234bd468
verification_evidence: "Dual review remediated at 234bd468: ruff/mypy/pyright 0 errors across 136 files; 1,965 passed in 43.95s; provider/_sync.py and provider/_async.py aligned; review_setup validate exit 0"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T23:05:00Z"
commit: 70f559e2
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements, classification, and Owner Approval Register"
  - id: ext-docs
    resource: docs/reference/extensions.md
    title: "Extensions API reference"
  - id: sqlspec-knowledge
    resource: .agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md
    title: "SQLSpec, Alchemy, and dialects knowledge chapter"
  - id: changelog
    resource: CHANGELOG.md
    title: "Project changelog"
tags:
  - sqlspec
  - cleanup
  - docs
---

# Sync SQLSpec docs, knowledge, and changelog

## Objective & Scope Boundary

Satisfy R9 for this chapter. Approved register rows PA-12 and PA-13 write their own docs inside t31 and t32 (`t33` for declined PA-14 is deferred). Class: `equivalent`.

## Bounded Read Manifest

- The three files in `files`.
- Chapter `planner-notes.md` for keep reasons and audit results.

## Contracts & Edge Cases

- `docs/reference/extensions.md`: every `:::` path resolves after the `_driver` and `provider` package splits.
- Knowledge chapter: describe the ADK template (session operations in `_adk`, engines supply SQL hooks), the no-I/O shared-base rule for twins, `_leases.py`, `lazy_exports` in SQLSpec packages, and the single FarmHash source. Present tense; no history.
- `CHANGELOG.md`: one entry for the internal SQLSpec restructure with no public name changes. No entry for private module moves beyond that line.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Docs build paths | `make docs` | No unresolved mkdocstrings path |
| Changelog | `CHANGELOG.md` | One SQLSpec entry |

## Verification

```bash
uv run --no-sync python -c "import importlib; [importlib.import_module(m) for m in ('vertebra.extensions.sqlspec._driver', 'vertebra.extensions.sqlspec.provider', 'vertebra.extensions.sqlspec.storage', 'vertebra.extensions.sqlspec.plugin')]"
grep -n ':::' docs/reference/extensions.md | grep sqlspec
```

## Acceptance Criteria

- Docs and knowledge chapter name only paths that exist.

Provenance: [^root-spec], [^ext-docs], [^sqlspec-knowledge], [^changelog].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification, and Owner Approval Register.
[^ext-docs]: `docs/reference/extensions.md` — Extensions API reference.
[^sqlspec-knowledge]: `.agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md` — SQLSpec, Alchemy, and dialects knowledge chapter.
[^changelog]: `CHANGELOG.md` — Project changelog.
