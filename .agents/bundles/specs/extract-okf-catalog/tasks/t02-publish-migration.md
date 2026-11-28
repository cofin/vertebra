---
type: Task
id: t02-publish-migration
chapter_id: null
title: Publish the Catalog Migration Guide
description: Give callers a documented path from legacy catalog entries and bundle APIs to supported tooling.
status: stable
state: completed
priority: P2
verification_strategy: documentation_validation
worksheet_format: compact
depends_on: [t01-protect-catalog-entries]
read_set:
  - docs/reference/okf-and-catalog.md
  - docs/reference/agent.md
  - docs/changelog/index.md
  - .agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md
files:
  - docs/reference/okf-and-catalog.md
  - docs/reference/agent.md
  - docs/changelog/index.md
  - .agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md
tests: []
estimated_loc: 110
plan_revision: 3
plan_commit: cdf651cb88e2152c79292708b2528403f369dcab
commit: 11d73ea8d589c373ec46ba1f50b78fe62d748a9e
sources: []
tags: [okf, dataplex, migration]
claimed_by: null
claimed_at: null
last_verified_at: 2026-11-28T20:06:19Z
last_verified_commit: 11d73ea8d589c373ec46ba1f50b78fe62d748a9e
verification_evidence: "Migration fixture, documentation links, and bundle validation passed."
---

## Objective & Scope Boundary

Implement R3 and prepare the compatibility release documentation.

## Bounded Read Manifest

Read the current reference pages, agent knowledge chapter, and Google's context-set import and export guide linked from the spec.

## Contracts & Edge Cases

Prefer the original bundle. Extract ZIP input to a staging copy. Otherwise, page through the legacy group's ListEntries results and fetch each relevant full resource name with `view=ALL`. Recover `rel_path` and `markdown` from the custom OKF aspect. Check recorded digests where available. Reject duplicate and noncanonical POSIX paths. Verify each resolved target stays inside the staging directory before writing. Validate the export and document count. Work on a copy because the import can rewrite files. Preview publishes to a dedicated new group with `kcmd push --dry-run`, check expected creates and zero deletes, and verify the published entries before retiring the old group. Document the one-writer rule, archive workflow, and Google API or SDK replacement for programmatic CRUD and search.

## Test Matrix

Check the legacy and source-first procedures with a representative bundle containing nested documents and non-ASCII frontmatter. Add a recovery fixture that rejects parent traversal, absolute paths, symlink escape and duplicate paths. Check all local and primary-source links.

## Verification

Run `git diff --check` and `.venv/bin/python -m tools.scripts.review_setup validate --rules bundles`. Resolve every relative Markdown link in the three changed public pages against its source directory. Run `make docs` during release verification. Verify the documented Google workflow with a local export fixture and a dry-run against an authorized staging project, where available.

## Acceptance Criteria

The reference route gives users an actionable migration and accurately describes the compatibility API and stale pruning behavior.
