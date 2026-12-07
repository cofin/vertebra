---
type: Task
id: "ch12-tooling-enforcement:t14"
chapter_id: ch12-tooling-enforcement
title: "Split review_setup.py into a package"
description: "Pure move of review_setup.py into a tools/scripts/review_setup/ package with one module per concern and __main__ keeping the module entry point."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: characterization
depends_on:
  - "ch12-tooling-enforcement:t12"
  - "ch12-tooling-enforcement:t13"
read_set:
  - "tools/scripts/review_setup/validator.py"
  - ".pre-commit-config.yaml"
files:
  - "tools/scripts/review_setup/__init__.py"
  - "tools/scripts/review_setup/__main__.py"
  - "tools/scripts/review_setup/_agent_checks.py"
  - "tools/scripts/review_setup/_catalog_checks.py"
  - "tools/scripts/review_setup/_loaders.py"
  - "tools/scripts/review_setup/manifest.py"
  - "tools/scripts/review_setup/markdown.py"
  - "tools/scripts/review_setup/router.py"
  - "tools/scripts/review_setup/ledger.py"
  - "tools/scripts/review_setup/validator.py"
  - "tools/scripts/review_setup/cli.py"
  - ".pre-commit-config.yaml"
  - "src/py/tests/unit/tools/test_review_setup.py"
  - ".agents/bundles/knowledge/testing/agentic-review.md"
  - ".agents/bundles/knowledge/domains/framework/framework-extension-limitations.md"
  - ".agents/bundles/product/product-guidelines.md"
  - ".agents/bundles/specs/release-debt-cleanup/**"
tests:
  - "src/py/tests/unit/tools/test_review_setup.py"
estimated_loc: 2000
plan_revision: 2
plan_commit: a75234db
state_revision: 2
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T11:30:14Z"
last_verified_commit: 6e28866c
last_reviewed_commit: null
verification_evidence: "tools/scripts/review_setup/*.py all <= 518 lines; 31 passed; review_setup validate exit 0"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T11:30:14Z"
commit: 6e28866c
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md
    title: "Scout audit: TypeScript Client, Tools, and Lint Enforcement"
  - id: review-setup
    resource: tools/scripts/review_setup/validator.py
    title: "Agentic review setup validator"
  - id: precommit
    resource: .pre-commit-config.yaml
    title: "Pre-commit hooks"
tags:
  - tools
  - layout
  - move
---

# Split review_setup.py into a package

## Objective & Scope Boundary

`review_setup.py` is 2,127 lines [^scout] [^review-setup]. This pure move splits it by concern. `python -m tools.scripts.review_setup` keeps working, so Makefile targets and `.agents/agents/*.md` commands stay valid.

## Bounded Read Manifest

- `review_setup.py` classes: `ReviewIssue`, `AreaShard`, `AreaSpec`, `AgentPolicy`, `ValidationPolicy`, `ReviewManifest`, `MarkdownDocument`, `ReviewRouter`, `LedgerFinding`, `LedgerValidator`, `ReviewSetupValidator`, and `main` [^review-setup]
- `.pre-commit-config.yaml` `review-setup` hook `files:` regex [^precommit]

## Contracts & Edge Cases

- `manifest.py`: `ReviewIssue` and the manifest structs. `markdown.py`: `MarkdownDocument`. `router.py`: `ReviewRouter` and `_matches_any`. `ledger.py`: `LedgerFinding`, `LedgerValidator`. `validator.py`: `ReviewSetupValidator` and its loaders. `cli.py`: `main`.
- `__main__.py` calls `cli.main` and exits with its code. `__init__.py` holds a docstring and re-exports the classes the test file imports.
- Pre-commit `files:` regex replaces `tools/scripts/review_setup\.py` with `tools/scripts/review_setup/`.
- Test imports switch to the owning submodules.
- No logic edits.
- Update every reference to the old single-file `review_setup.py` path in the same commit, because `review_setup validate` fails on a `sources:` resource or Markdown link to a missing file. Run `git grep -n 'tools/scripts/review_setup\.py' -- .agents AGENTS.md docs ':!.agents/bundles/log.md'` and rewrite each hit:
  - `knowledge/testing/agentic-review.md`: the `sources:` resource, its `[^id]:` footnote, and the Markdown link point at the submodule that holds the cited check (`tools/scripts/review_setup/validator.py` for `PY-07` and `PY-08`).
  - `knowledge/domains/framework/framework-extension-limitations.md` and `product/product-guidelines.md`: prose and links name `tools/scripts/review_setup/validator.py`.
  - Active spec files under `.agents/bundles/specs/`, including this spec's chapters and research briefs: each `sources:` resource and footnote moves to the owning submodule.
  - `.agents/bundles/log.md` keeps its historical paths.
- Then run `uv run --no-sync python -m tools.scripts.review_setup validate` and confirm exit 0.

## Test Matrix

| Case | Input | Expected |
| --- | --- | --- |
| Entry point | `uv run --no-sync python -m tools.scripts.review_setup validate` | Exit 0 |
| Tests | `unit/tools/test_review_setup.py` | Pass |
| Stale references | `git grep -n 'tools/scripts/review_setup\.py' -- .agents AGENTS.md docs ':!.agents/bundles/log.md'` | No hits |

## Verification

```bash
uv run --no-sync ruff check tools/scripts && uv run --no-sync pytest src/py/tests/unit/tools/test_review_setup.py -q --tb=short && make review-check && uv run --no-sync python -m tools.scripts.review_setup validate
```

## Acceptance Criteria

- The old single-file `review_setup.py` module no longer exists and no package module exceeds 700 lines.
- No bundle `sources:` entry, footnote, or link names the old single-file `review_setup.py` path, and `review_setup validate` passes.
- `make review-check` and `make review-route BASE=HEAD` run unchanged.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md` — Scout audit: TypeScript Client, Tools, and Lint Enforcement.
[^review-setup]: `tools/scripts/review_setup/validator.py` — Agentic review setup validator.
[^precommit]: `.pre-commit-config.yaml` — Pre-commit hooks.
