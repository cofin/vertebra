---
type: Task
id: "ch12-tooling-enforcement:t18"
chapter_id: ch12-tooling-enforcement
title: "Make CI call Makefile targets"
description: "Replace inline CI copies of lint-python, lint-ts, the docs gate, and macOS Rust env setup with Makefile targets, and align pre-commit with the lint toolchain."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: static_validation
depends_on:
  - "ch12-tooling-enforcement:t14"
  - "ch12-tooling-enforcement:t16"
  - "ch12-tooling-enforcement:t21"
read_set:
  - ".github/workflows/ci.yml"
  - ".github/workflows/docs.yml"
  - ".pre-commit-config.yaml"
  - "Makefile"
files:
  - ".github/workflows/ci.yml"
  - ".github/workflows/docs.yml"
  - ".pre-commit-config.yaml"
tests: []
estimated_loc: 60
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
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md
    title: "Scout audit: TypeScript Client, Tools, and Lint Enforcement"
  - id: ci
    resource: .github/workflows/ci.yml
    title: "CI workflow lint, docs, and macOS Rust jobs"
  - id: docs-yml
    resource: .github/workflows/docs.yml
    title: "Docs publishing workflow"
  - id: precommit
    resource: .pre-commit-config.yaml
    title: "Pre-commit hooks"
  - id: makefile
    resource: Makefile
    title: "Lint, test, docs, and wheel-check targets"
tags:
  - ci
  - duplication
  - tooling
---

# Make CI call Makefile targets

## Objective & Scope Boundary

CI re-implements `lint-python`, `lint-ts`, the docs gate, and the macOS Rust test environment inline, and both CI docs copies skip `render_diagrams --check` [^scout] [^ci] [^docs-yml]. This task makes CI call the Makefile.

## Bounded Read Manifest

- `ci.yml` jobs `lint-ts` ("Install and check TypeScript package" step), `lint-python` ("Check Python lint..." step), the docs job ("Build and verify documentation" step), and the macOS Rust job ("Test with macOS feature flags" step) [^ci]
- `docs.yml` "Build and verify documentation" step [^docs-yml]
- `.pre-commit-config.yaml` ruff and `review-setup` hooks [^precommit]

## Contracts & Edge Cases

- `lint-ts`: `bun install --frozen-lockfile` then `make lint-ts` from the repo root.
- `lint-python`: `make lint-py`. The job keeps its `uv sync --no-install-local` install step; `lint-py` needs no built extension.
- Docs job and `docs.yml`: `make docs`. CI gains `render_diagrams --check`; class `behavior_change`, internal. If `make docs` needs `CARGO_TARGET_DIR` for rustdoc, set it in the step `env`.
- macOS Rust job: `PYO3_PYTHON="$GITHUB_WORKSPACE/.venv/bin/python" make rs-test`. `rs-test` derives `PYTHONHOME`, site paths, and library paths itself.
- Pre-commit: `review-setup` entry uses `uv run --no-sync`. Ruff hook `rev` equals the `uv.lock` ruff version; record the check command in evidence.
- Keep job names, `needs`, and path filters unchanged.

## Test Matrix

| Case | Input | Expected |
| --- | --- | --- |
| Workflow syntax | `actionlint` or `uv run --no-sync python -c "import yaml; yaml.safe_load(open('.github/workflows/ci.yml'))"` | Parses |
| Targets exist | `make -n lint-py lint-ts docs rs-test` | Exit 0 |
| Ruff parity | `.pre-commit-config.yaml` rev vs `uv.lock` | Equal |

## Verification

```bash
uv run --no-sync python -c "import yaml; [yaml.safe_load(open(p)) for p in ('.github/workflows/ci.yml', '.github/workflows/docs.yml', '.pre-commit-config.yaml')]" && make -n lint-py lint-ts docs rs-test >/dev/null
```

## Acceptance Criteria

- `ci.yml` contains no inline `ruff check`, `bunx tsc`, or `scan_public_docstrings` command.
- Both docs workflows run `make docs`.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md` — Scout audit: TypeScript Client, Tools, and Lint Enforcement.
[^ci]: `.github/workflows/ci.yml` — CI workflow lint, docs, and macOS Rust jobs.
[^docs-yml]: `.github/workflows/docs.yml` — Docs publishing workflow.
[^precommit]: `.pre-commit-config.yaml` — Pre-commit hooks.
[^makefile]: `Makefile` — Lint, test, docs, and wheel-check targets.
