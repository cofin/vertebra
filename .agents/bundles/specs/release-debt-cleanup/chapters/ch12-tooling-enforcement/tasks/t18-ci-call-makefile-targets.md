---
type: Task
id: "ch12-tooling-enforcement:t18"
chapter_id: ch12-tooling-enforcement
title: "Make CI call Makefile targets"
description: "Replace inline CI copies of lint-python, lint-ts, and the docs gate with Makefile targets (keeping macOS Rust on direct cargo test for GNU Make 3.81 safety), and align pre-commit."
worksheet_format: compact
status: stable
state: completed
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
plan_revision: 2
plan_commit: a75234db
state_revision: 2
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T11:30:14Z"
last_verified_commit: b63a81f1
last_reviewed_commit: null
verification_evidence: "Linux CI lint-ts/lint-python/docs delegate to Makefile; macOS stays direct cargo test; ruff v0.17.6 parity"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T11:30:14Z"
commit: b63a81f1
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

CI re-implements `lint-python`, `lint-ts`, and the docs gate inline, and both CI docs copies skip `render_diagrams --check` [^scout] [^ci] [^docs-yml]. This task makes Linux CI jobs call the Makefile while keeping the macOS Rust job off BSD/GNU Make 3.81.

## Bounded Read Manifest

- `ci.yml` jobs `lint-ts` ("Install and check TypeScript package" step), `lint-python` ("Check Python lint..." step), the docs job ("Build and verify documentation" step), and the macOS Rust job ("Test with macOS feature flags" step) [^ci]
- `docs.yml` "Build and verify documentation" step [^docs-yml]
- `.pre-commit-config.yaml` ruff and `review-setup` hooks [^precommit]

## Contracts & Edge Cases

- `lint-ts`: verify `ubuntu-slim` runners have `make` installed (or install/run `ubuntu-latest` if absent) before delegating; run `bun install --frozen-lockfile` then `make lint-ts` from the repo root.
- `lint-python`: verify `ubuntu-slim` runners have `make` installed, then run `make lint-py`. The job keeps its `uv sync --no-install-local` install step; `lint-py` needs no built extension.
- Docs job (`ci.yml` `build-docs`) and `docs.yml`: verify `--only-group doc` installs every dependency needed by `render_diagrams --check` (and that the runner has `make`), then run `make docs`. CI gains `render_diagrams --check`; class `behavior_change`, internal. If `make docs` needs `CARGO_TARGET_DIR` for rustdoc, set it in the step `env`.
- macOS Rust job: do **not** switch `macos-latest` to `make rs-test`. macOS ships GNU Make 3.81, which fails on the Makefile's `.ONESHELL:` directive. Keep the macOS Rust job running direct `cargo test` (or `gmake` if explicitly installed).
- Pre-commit: `review-setup` entry uses `uv run --no-sync`. Ruff hook `rev` equals the `uv.lock` ruff version; record the check command in evidence.
- Keep job names, `needs`, and path filters unchanged.

## Test Matrix

| Case | Input | Expected |
| --- | --- | --- |
| Workflow syntax | `actionlint` or `uv run --no-sync python -c "import yaml; yaml.safe_load(open('.github/workflows/ci.yml'))"` | Parses |
| Targets exist | `make -n lint-py lint-ts docs` | Exit 0 |
| macOS GNU Make safety | `ci.yml` macOS Rust job | Keeps direct `cargo test` (no `make rs-test`) |
| Runner & doc group checks | `ubuntu-slim` `make` check and `--only-group doc` `render_diagrams --check` dry run | Verified before switching CI commands |
| Ruff parity | `.pre-commit-config.yaml` rev vs `uv.lock` | Equal |

## Verification

```bash
uv run --no-sync python -c "import yaml; [yaml.safe_load(open(p)) for p in ('.github/workflows/ci.yml', '.github/workflows/docs.yml', '.pre-commit-config.yaml')]" && make -n lint-py lint-ts docs >/dev/null
```

## Acceptance Criteria

- `ci.yml` contains no inline `ruff check`, `bunx tsc`, or `scan_public_docstrings` command.
- Both docs workflows run `make docs`, and the `macos-latest` Rust job stays on direct `cargo test` (not `make rs-test`).

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md` — Scout audit: TypeScript Client, Tools, and Lint Enforcement.
[^ci]: `.github/workflows/ci.yml` — CI workflow lint, docs, and macOS Rust jobs.
[^docs-yml]: `.github/workflows/docs.yml` — Docs publishing workflow.
[^precommit]: `.pre-commit-config.yaml` — Pre-commit hooks.
[^makefile]: `Makefile` — Lint, test, docs, and wheel-check targets.
