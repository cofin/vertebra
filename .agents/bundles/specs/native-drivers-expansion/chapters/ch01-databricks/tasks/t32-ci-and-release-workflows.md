---
type: Task
id: "ch01-databricks:t32"
chapter_id: ch01-databricks
title: "Wire CI and release workflows"
description: "Add the vertebra-databricks path filter, stubtest entry, release build matrix row, sdist loop entry, smoke install check, and upload_pypi entry."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: static_validation
depends_on:
  - "ch01-databricks:t31"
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
plan_revision: 3
plan_commit: ca4b96e4
last_reviewed_commit: null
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

# Wire CI and release workflows

## Objective & Scope Boundary

Add `databricks` to `.github/workflows/ci.yml` and `.github/workflows/release.yaml`, following the `bigquery` entries (`REQ-01`, `REQ-05`).

No container matrix row (Databricks has no image). No Git tag changes.

## Bounded Read Manifest

- `.github/workflows/ci.yml:72-88` — Rust crate path filters.
- `.github/workflows/ci.yml:435-445` — `find_spec` and `mypy.stubtest` lists.
- `.github/workflows/release.yaml:145-155` — Companion wheel build matrix.
- `.github/workflows/release.yaml:322-395` — `build_sdist` loop, smoke install, export map.
- `.github/workflows/release.yaml:522-540` — `upload_pypi` matrix.

## Contracts & Edge Cases

- `ci.yml`: add `'src/rs/vertebra-databricks/**'` to the `db_code` filter, `"vertebra._databricks"` to the `find_spec` tuple, and `vertebra._databricks` to the `mypy.stubtest` command.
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
| `databricks` occurrences | Present in the 3 `ci.yml` spots and 5 `release.yaml` spots |

## Verification

```bash
uv run --no-sync python -c "import yaml, pathlib; [yaml.safe_load(pathlib.Path(p).read_text()) for p in ('.github/workflows/ci.yml', '.github/workflows/release.yaml')]"
grep -c "databricks" .github/workflows/ci.yml .github/workflows/release.yaml
```

## Acceptance Criteria

- Both workflows parse as YAML.
- `databricks` appears in every listed section.

[^ci-workflow]: `.github/workflows/ci.yml` — CI workflow definition.
[^release-workflow]: `.github/workflows/release.yaml` — Release workflow definition.
