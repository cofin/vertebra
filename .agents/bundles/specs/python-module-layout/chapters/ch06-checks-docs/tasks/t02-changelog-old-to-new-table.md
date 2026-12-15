---
type: Task
id: "ch06:t02"
chapter_id: ch06-checks-docs
title: "Write old-to-new import table under Unreleased in CHANGELOG.md and docs/changelog/index.md"
description: "Add the ## Unreleased section with the complete old-to-new dotted import migration table from the Chapters 01-05 move map to CHANGELOG.md and docs/changelog/index.md."
worksheet_format: compact
status: draft
state: completed
priority: P1
verification_strategy: documentation_validation
depends_on:
  - "ch06:t01"
read_set:
  - "CHANGELOG.md:1-25"
  - "docs/changelog/index.md:1-25"
files:
  - CHANGELOG.md
  - docs/changelog/index.md
tests: []
estimated_loc: 220
plan_revision: 2
plan_commit: "85a6ab7"
state_revision: 1
claimed_by: null
claimed_at: null
commit: c2662fbd
sources:
  - id: ch06-spec
    resource: "repo:.agents/bundles/specs/python-module-layout/chapters/ch06-checks-docs/spec.md"
    title: "Chapter 06 specification"
  - id: changelog-root
    resource: "repo:CHANGELOG.md"
    title: "Root package changelog"
  - id: changelog-docs
    resource: "repo:docs/changelog/index.md"
    title: "Zensical documentation changelog page"
tags:
  - changelog
  - python-layout
  - docs
completed_at: 2026-12-15T05:31:39Z
blocked_reason: null
---

# `ch06:t02` — Write old-to-new import table under `Unreleased` in `CHANGELOG.md` and `docs/changelog/index.md`

## Objective & Scope Boundary

Add an `## Unreleased` section directly above `## 0.12.0` in both `CHANGELOG.md`[^changelog-root] and `docs/changelog/index.md`[^changelog-docs] containing the complete old-to-new Python import migration table derived from the Chapter 01–05 move map per Chapter 06[^ch06-spec]. Preserve all existing `## 0.12.0` and older entries verbatim.

## Bounded Read Manifest

- `CHANGELOG.md:1-25` — Header and `## 0.12.0` opening lines.
- `docs/changelog/index.md:1-25` — Zensical changelog header and `## 0.12.0` opening lines.
- `.agents/bundles/specs/python-module-layout/move-map.json` (generated in `ch01:t01` and populated through `ch05:t01`) — Complete list of old dotted paths, merged sources, and new dotted targets from Chapters 01–05.

## Contracts & Edge Cases

- Add `## Unreleased` with `### Changed` above `## 0.12.0` in both `CHANGELOG.md` and `docs/changelog/index.md`.
- Keep line 3 of each file intact (`CHANGELOG.md`: `All notable changes to Vertebra (\`vertebra-core\`) are documented in this file.`; `docs/changelog/index.md`: `All notable changes to Vertebra are documented on this page.`).
- Render a Markdown table (`| Old Import | New Import |`) sorted alphabetically by old dotted path covering every row in `move-map.json` (including merged files mapping multiple old paths to one unified new path), plus explicit bullets documenting:
  - the directory-private leading-underscore rule and four reserved package-internal modules (`_sync.py`, `_async.py`, `_common.py`, `_typing.py`),
  - docstring-only `__init__.py` modules on new subpackages,
  - the two promoted public helpers (`apply_dialect_metadata` exported from `vertebra.db.dbapi` and `cached_pid` exported from `vertebra.db.driver`), and
  - cloud token providers (`AWSRDSIAMTokenProvider`, `AzureEntraTokenProvider`, `DatabaseTokenProvider`, and `AZURE_*_SCOPE`) moving export from `vertebra.db.driver` to `vertebra.db.cloud`.
- Use plain prose with no contributor `make` commands (`docs/changelog/index.md` is user-facing Zensical documentation).

## Test Matrix

Verified by confirming exact old/new row parity against `.agents/bundles/specs/python-module-layout/move-map.json` and building Zensical docs.

## Verification

```bash
PYTHONPATH="src/py:." uv run --no-sync zensical build --clean
```

## Acceptance Criteria

- Both `CHANGELOG.md` and `docs/changelog/index.md` contain an identical `## Unreleased` section with the complete old-to-new import table, export relocations, and symbol rename notes.
- Every row in `.agents/bundles/specs/python-module-layout/move-map.json` appears in the table with zero unmapped or stale entries.
- `zensical build --clean` builds cleanly without warnings on `docs/changelog/index.md`.
