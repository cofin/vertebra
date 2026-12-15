---
type: Task
id: "ch06:t04"
chapter_id: ch06-checks-docs
title: "Update areas.toml and bundle indexes, verify zero stale paths, and run full verification"
description: "Align .agents/skills/review-core/references/areas.toml and OKF bundle indexes with the reorganized src/py/vertebra layout, verify zero old paths remain, and pass the full polyglot verification suite."
worksheet_format: compact
status: draft
state: completed
priority: P1
verification_strategy: integration_acceptance
depends_on:
  - "ch06:t01"
  - "ch06:t02"
  - "ch06:t03"
read_set:
  - ".agents/skills/review-core/references/areas.toml:182-297"
  - ".agents/bundles/knowledge/index.md:1-122"
  - ".agents/bundles/index.md:1-50"
files:
  - .agents/skills/review-core/references/areas.toml
  - .agents/bundles/knowledge/index.md
  - .agents/bundles/index.md
tests: []
estimated_loc: 45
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
  - id: areas-manifest
    resource: "repo:.agents/skills/review-core/references/areas.toml"
    title: "Review area manifest"
  - id: knowledge-index
    resource: "repo:.agents/bundles/knowledge/index.md"
    title: "Knowledge base index"
  - id: bundles-index
    resource: "repo:.agents/bundles/index.md"
    title: "Root OKF bundle index"
  - id: makefile
    resource: "repo:Makefile"
    title: "Canonical Makefile verification targets"
tags:
  - review-setup
  - okf-docs
  - verification
completed_at: 2026-12-15T05:38:49Z
blocked_reason: null
---

# `ch06:t04` — Update `areas.toml` and bundle indexes, verify zero stale paths, and run full verification

## Objective & Scope Boundary

Update `[areas.python-framework]` (and `[areas.pyo3-bridge]` if needed) in `.agents/skills/review-core/references/areas.toml`[^areas-manifest] to match the final `src/py/vertebra` directory tree, and add `domains/unreviewed-limitations.md` links to `.agents/bundles/knowledge/index.md`[^knowledge-index] and `.agents/bundles/index.md`[^bundles-index]. Verify zero leftover old dotted or file paths using the Chapter 01 rewrite script and pass the full verification suite[^makefile].

## Bounded Read Manifest

- `.agents/skills/review-core/references/areas.toml:182-297` — `[areas.pyo3-bridge]` and `[areas.python-framework]` shards (`server-and-core`, `framework-and-extensions`).
- `.agents/bundles/knowledge/index.md:1-122` — Nested knowledge index (must stay frontmatter-free).
- `.agents/bundles/index.md:1-50` — Root OKF `v0.3` index (`okf_version: "0.3"`).

## Contracts & Edge Cases

- Inspect every non-empty top-level package and root file remaining under `src/py/vertebra/` after Chapter 05 and ensure each maps to a shard under `[areas.python-framework.shards]`. Add both `src/py/vertebra/cache/**` and `src/py/vertebra/testing/**` to `framework-and-extensions`, and confirm zero dead globs or stale `knowledge` paths remain.
- Add `unreviewed-limitations.md` under `## Domains (\`domains/\`)` in `.agents/bundles/knowledge/index.md` (keeping it frontmatter-free) and under `## 2. Engineering Knowledge Base` in `.agents/bundles/index.md` (keeping `okf_version: "0.3"`).
- Run `.agents/scratch/rewrite_layout.py --all-chapters --check` and confirm zero old dotted paths or old file paths remain across scanned files (its exclusions skip `.agents/bundles/log.md`, `CHANGELOG.md`, `docs/changelog/index.md`, `.agents/scratch/`, `.agents/bundles/specs/python-module-layout/`, `.venv`, `node_modules`, `site`, `src/rs/target*`, and `__pycache__`, so released changelog entries and the `## Unreleased` migration table are preserved). Keep `.agents/scratch/` untracked.
- Run `make dev`, `make lint`, `make py-test`, `make rs-test`, `make docs`, `make review-check`, and `bb okf validate --strict --json`.

## Test Matrix

Full end-to-end verification across native extensions, Ruff/Mypy/Pyright/Biome/tsc/Clippy/stubtest, all Python unit/integration tests, all Rust workspace tests, Zensical docs build and checks, OKF bundle validation, and `review-check`.

## Verification

```bash
uv run --no-sync python .agents/scratch/rewrite_layout.py --all-chapters --check
make dev && make lint && make py-test && make rs-test && make docs && make review-check
bb okf validate --strict --json
```

## Acceptance Criteria

- Every `src/py/vertebra/` package is covered by `[areas.python-framework]` in `areas.toml` and `make review-route` / `make review-check` exit `0`.
- Both `knowledge/index.md` and `bundles/index.md` link cleanly to `domains/unreviewed-limitations.md`.
- The Chapter 01 rewrite script reports `0` remaining old paths across the repository.
- `make dev`, `make lint`, `make py-test`, `make rs-test`, `make docs`, `make review-check`, and `bb okf validate --strict --json` all exit `0`.
