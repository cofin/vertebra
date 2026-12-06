---
type: Task
id: "ch03-data-plane:t28"
chapter_id: ch03-data-plane
title: "Sync data-plane docs, changelog, and knowledge"
description: "Update CHANGELOG.md, docs/reference, and the data, storage, and extension knowledge chapters for chapter 3 moves and removals."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: static_validation
depends_on:
  - "ch03-data-plane:t01"
  - "ch03-data-plane:t02"
  - "ch03-data-plane:t03"
  - "ch03-data-plane:t04"
  - "ch03-data-plane:t05"
  - "ch03-data-plane:t06"
  - "ch03-data-plane:t07"
  - "ch03-data-plane:t08"
  - "ch03-data-plane:t09"
  - "ch03-data-plane:t10"
  - "ch03-data-plane:t11"
  - "ch03-data-plane:t12"
  - "ch03-data-plane:t13"
  - "ch03-data-plane:t14"
  - "ch03-data-plane:t15"
  - "ch03-data-plane:t16"
  - "ch03-data-plane:t17"
  - "ch03-data-plane:t18"
  - "ch03-data-plane:t19"
  - "ch03-data-plane:t20"
  - "ch03-data-plane:t21"
  - "ch03-data-plane:t22"
  - "ch03-data-plane:t23"
  - "ch03-data-plane:t24"
  - "ch03-data-plane:t25"
  - "ch03-data-plane:t26"
  - "ch03-data-plane:t27"
read_set:
  - "CHANGELOG.md"
  - "docs/changelog/index.md"
  - "docs/reference/extensions.md"
  - ".agents/bundles/knowledge/domains/data/broker-and-shm-leases.md"
  - ".agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md"
  - ".agents/bundles/knowledge/domains/storage/object-storage.md"
  - ".agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md"
files:
  - CHANGELOG.md
  - docs/changelog/index.md
  - docs/reference/extensions.md
  - .agents/bundles/knowledge/domains/data/broker-and-shm-leases.md
  - .agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md
  - .agents/bundles/knowledge/domains/data/shm-broker-limitations.md
  - .agents/bundles/knowledge/domains/storage/object-storage.md
  - .agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md
  - .agents/bundles/knowledge/domains/extensions/alchemy-limitations.md
tests: []
estimated_loc: 80
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T16:20:00Z"
last_verified_commit: 45ca0f6b
last_reviewed_commit: null
verification_evidence: "changelog, docs/reference/storage.md, and 9 OKF knowledge chapters synced, validate.py + review_setup validate pass"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T16:20:00Z"
commit: 45ca0f6b
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md
    title: "Scout audit: Broker, Drivers, Dialers, Cache, and Storage"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements R1-R9 and Owner Approval Register"
  - id: changelog
    resource: CHANGELOG.md
    title: "Project changelog"
  - id: ext-docs
    resource: docs/reference/extensions.md
    title: "Extension API reference"
tags:
  - docs
  - changelog
  - knowledge
---

# Sync data-plane docs, changelog, and knowledge

## Objective & Scope Boundary

Bring docs in step with chapter 3 (root R9 and section 3)[^root-spec]. `t26` and `t27` write the PA-09 and PA-10 `CHANGELOG.md` entries; this task adds the remaining chapter 3 changelog notes, mirrors them in `docs/changelog/index.md`, and syncs reference and knowledge chapters.

## Bounded Read Manifest

- `CHANGELOG.md`[^changelog] and `docs/changelog/index.md`: unreleased section.
- `docs/reference/extensions.md`[^ext-docs]: broker and SQLAlchemy entries.
- Knowledge chapters under `.agents/bundles/knowledge/domains/{data,storage,extensions}/` that name moved files or removed helpers.

## Contracts & Edge Cases

- `git grep` each moved path (`storage/_store.py` signing, `db/driver/_cloud_auth.py`, `cache/_sync.py` helpers, `extensions/broker/transport.py` classes, `db/driver/_resp_queue.py` scripts) and each removed name in `docs/**` and `.agents/bundles/knowledge/**`. Update every hit.
- Changelog: one "Changed" line for the `t05` ownership rule as documented, and one internal note listing the private module splits. Mirror the entry in `docs/changelog/index.md` if that file tracks `CHANGELOG.md`.
- Knowledge chapters keep OKF frontmatter and footnotes valid; update `sources:` paths that moved.
- Present tense, no history notes.

## Test Matrix

| Case | Input | Expected outcome |
| --- | --- | --- |
| Moved-path grep | `git grep -n "_cloud_auth.py\|broker/transport.py" docs .agents/bundles/knowledge` | Every hit points at a file that exists. |
| Docs build | `make docs` at `/flow:finish` | Passes; not part of this task's fast check. |

## Verification

```bash
uv run --no-sync python -c "import pathlib, re; [print(p) for p in pathlib.Path('.agents/bundles/knowledge').rglob('*.md') for m in re.findall(r'resource: (src/\S+)', p.read_text()) if not pathlib.Path(m.split('::')[0]).exists()]"
```

## Acceptance Criteria

- The verification command prints nothing.
- `CHANGELOG.md` has the chapter 3 entries.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md` — Scout audit: Broker, Drivers, Dialers, Cache, and Storage.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements R1-R9 and Owner Approval Register.
[^changelog]: `CHANGELOG.md` — Project changelog.
[^ext-docs]: `docs/reference/extensions.md` — Extension API reference.
