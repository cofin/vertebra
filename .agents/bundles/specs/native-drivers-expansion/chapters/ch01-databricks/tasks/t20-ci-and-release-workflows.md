---
type: Task
id: "ch01-databricks:t20"
chapter_id: ch01-databricks
title: "Wire databricks into CI and release workflows"
description: "Add src/rs/vertebra-databricks path filter, stubtest module entry, build matrix row, sdist loop, smoke install check, and upload_pypi entry."
worksheet_format: compact
status: draft
state: pending
priority: P2
verification_strategy: static_validation
depends_on:
  - "ch01-databricks:t19"
read_set:
  - ".github/workflows/ci.yml:72-88"
  - ".github/workflows/ci.yml:435-445"
  - ".github/workflows/release.yaml:145-155"
  - ".github/workflows/release.yaml:322-395"
  - ".github/workflows/release.yaml:522-540"
files:
  - .github/workflows/ci.yml
  - .github/workflows/release.yaml
tests: []
estimated_loc: 45
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: ci-workflow
    resource: .github/workflows/ci.yml
    title: "CI path filters and stubtest invocation"
  - id: release-workflow
    resource: .github/workflows/release.yaml
    title: "Release wheel build, sdist, smoke install, and PyPI matrix"
tags:
  - databricks
  - ci
  - release
---

# Wire databricks into CI and release workflows

## Objective & Scope Boundary

Add `vertebra-databricks` (`databricks`) to `.github/workflows/ci.yml` and `.github/workflows/release.yaml` following the exact `bigquery` matrix entries (`REQ-01`, `REQ-05`).

Do not add a Docker container matrix row (Databricks has no container image). Do not create or modify Git tags.

## Bounded Read Manifest

- `.github/workflows/ci.yml:72-88` — Rust crate path filters.
- `.github/workflows/ci.yml:435-445` — `find_spec` and `mypy.stubtest` extension list.
- `.github/workflows/release.yaml:145-155` — Companion wheel build matrix rows.
- `.github/workflows/release.yaml:322-395` — `build_sdist` package loop, `uv pip install` smoke checks, and exported symbol dictionary.
- `.github/workflows/release.yaml:522-540` — `upload_pypi` OIDC Trusted Publisher matrix.

## Contracts & Edge Cases

- `.github/workflows/ci.yml`:
  - Add `'src/rs/vertebra-databricks/**'` to the `db_code` path filter beside `'src/rs/vertebra-bigquery/**'`.
  - Add `"vertebra._databricks"` to the `find_spec` tuple and `vertebra._databricks` to the `mypy.stubtest` command.
- `.github/workflows/release.yaml`:
  - Add wheel matrix entry: `name: databricks`, `path: src/rs/vertebra-databricks`, `module: vertebra._databricks`, `exports: SyncDatabricksClient AsyncDatabricksClient SyncDatabricksCursor AsyncDatabricksCursor`.
  - Add `databricks` to the `build_sdist` `for package in ...` loop (alphabetical).
  - Add `vertebra-databricks` to the offline `uv pip install` wheel list and `databricks` to the `vertebra-core[...]==$version` extras list.
  - Add `"databricks": ("SyncDatabricksClient", "AsyncDatabricksClient", "SyncDatabricksCursor", "AsyncDatabricksCursor")` to the smoke-test export map.
  - Add `- databricks` to the `upload_pypi` matrix (follow the PyPI First-Release Bootstrap section in root `spec.md` before the first release tag).

## Test Matrix

| Check | Expected Result |
| --- | --- |
| YAML syntax parse on both workflow files | Valid YAML mappings with no duplicate keys |
| `databricks` matrix presence | Present in `ci.yml` path filter + stubtest and all 5 `release.yaml` sections |

## Verification

Parse both GitHub workflow YAML files and verify `databricks` occurrences.

```bash
uv run --no-sync python -c "import yaml, pathlib; [yaml.safe_load(pathlib.Path(p).read_text()) for p in ('.github/workflows/ci.yml', '.github/workflows/release.yaml')]"
grep -c "databricks" .github/workflows/ci.yml .github/workflows/release.yaml
```

## Acceptance Criteria

- Both `.github/workflows/ci.yml` and `.github/workflows/release.yaml` parse cleanly as valid YAML.
- `databricks` appears in CI path filters, CI `stubtest`, release wheel build matrix, sdist loop, smoke install check, export map, and `upload_pypi` matrix.

[^ci-workflow]: `.github/workflows/ci.yml` — CI workflow definition.
[^release-workflow]: `.github/workflows/release.yaml` — Release workflow definition.
