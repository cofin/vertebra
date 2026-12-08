---
type: Task
id: "ch01-databricks:t32"
chapter_id: ch01-databricks
title: "Wire CI and release workflows"
description: "Add the vertebra-databricks path filter in ci.yml, verify Makefile-driven stubtest coverage, and add the release build matrix row, sdist loop entry, smoke install check, and upload_pypi entry."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: static_validation
depends_on:
  - "ch01-databricks:t31"
read_set:
  - ".github/workflows/ci.yml:72-88"
  - ".github/workflows/ci.yml:410-460"
  - ".github/workflows/release.yaml:145-155"
  - ".github/workflows/release.yaml:322-395"
  - ".github/workflows/release.yaml:522-540"
files:
  - .github/workflows/ci.yml
  - .github/workflows/release.yaml
tests: []
estimated_loc: 45
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: ci-workflow
    resource: .github/workflows/ci.yml
    title: "CI path filters and Makefile-driven lint and stubtest jobs"
  - id: release-workflow
    resource: .github/workflows/release.yaml
    title: "Release wheel build, sdist, smoke install, and PyPI matrix"
  - id: cleanup-ci
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch12-tooling-enforcement/tasks/t18-ci-call-makefile-targets.md
    title: "Post-cleanup CI calling Makefile targets"
tags:
  - databricks
  - ci
  - release
---

# Wire CI and release workflows

## Objective & Scope Boundary

Add `databricks` to `.github/workflows/ci.yml` [^ci-workflow] and `.github/workflows/release.yaml` [^release-workflow], following the `bigquery` entries and post-`ch12:t18` Makefile-driven CI recipes (`REQ-01`, `REQ-05`) [^cleanup-ci].

No container matrix row (Databricks has no image), no edits to deleted CI config-pin assertions in `test_bench_infrastructure.py`, and no Git tag changes.

## Bounded Read Manifest

- `.github/workflows/ci.yml:72-88` — Rust crate `db_code` path filter [^ci-workflow].
- `.github/workflows/ci.yml:410-460` — Stubtest job invoking `make stubtest` / `STUBTEST_MODULES` [^cleanup-ci].
- `.github/workflows/release.yaml:145-155` — Companion wheel build matrix [^release-workflow].
- `.github/workflows/release.yaml:322-395` — `build_sdist` loop, smoke install, export map.
- `.github/workflows/release.yaml:522-540` — `upload_pypi` matrix.

## Contracts & Edge Cases

- `ci.yml`:
  - Add `'src/rs/vertebra-databricks/**'` to the `db_code` path filter.
  - Because `ch12:t18` delegates Python lint and stubtest to Makefile targets (`STUBTEST_MODULES` from `t31`), keep `ci.yml` calling the Makefile target rather than re-inlining module lists; update any remaining explicit `find_spec` / `mypy.stubtest` list only if one still exists in `ci.yml` [^cleanup-ci].
- `release.yaml`:
  - Matrix row `name: databricks`, `path: src/rs/vertebra-databricks`, `module: vertebra._databricks`, `exports: SyncDatabricksClient AsyncDatabricksClient SyncDatabricksCursor AsyncDatabricksCursor`.
  - `databricks` in the `build_sdist` loop (alphabetical).
  - `vertebra-databricks` in the offline `uv pip install` list and `databricks` in the `vertebra-core[...]` extras.
  - `"databricks": ("SyncDatabricksClient", "AsyncDatabricksClient", "SyncDatabricksCursor", "AsyncDatabricksCursor")` in the smoke export map.
  - `- databricks` in `upload_pypi`. Follow the root spec's PyPI First-Release Bootstrap before the first release tag.

## Test Matrix

| Check | Expected Result |
| --- | --- |
| YAML parse of both workflows | Valid mappings |
| `databricks` occurrences | Present in `ci.yml` `db_code` filter (plus any explicit stubtest list if present) and all 5 `release.yaml` spots |

## Verification

```bash
uv run --no-sync python -c "import yaml, pathlib; [yaml.safe_load(pathlib.Path(p).read_text()) for p in ('.github/workflows/ci.yml', '.github/workflows/release.yaml')]"
grep -c "databricks" .github/workflows/ci.yml .github/workflows/release.yaml
```

## Acceptance Criteria

- Both workflows parse as YAML.
- `databricks` appears in `ci.yml` `db_code` filter and every listed `release.yaml` section without duplicating Makefile stubtest recipes.

[^ci-workflow]: `.github/workflows/ci.yml` — CI workflow definition.
[^release-workflow]: `.github/workflows/release.yaml` — Release workflow definition.
[^cleanup-ci]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch12-tooling-enforcement/tasks/t18-ci-call-makefile-targets.md` — Post-cleanup CI calling Makefile targets.
