---
type: Task
id: "ch02-mongodb:t22"
chapter_id: ch02-mongodb
title: "Wire vertebra-mongodb into CI and release workflows"
description: "Add vertebra-mongodb to path filters, stubtest lists, database conformance matrices, wheel builds, smoke tests, and PyPI release matrix in ci.yml and release.yaml."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: static_validation
depends_on:
  - "ch02-mongodb:t21"
read_set:
  - ".github/workflows/ci.yml:65-85"
  - ".github/workflows/ci.yml:152-165"
  - ".github/workflows/ci.yml:436-445"
  - ".github/workflows/release.yaml:185-200"
  - ".github/workflows/release.yaml:320-375"
  - ".github/workflows/release.yaml:410-440"
  - ".github/workflows/release.yaml:525-545"
files:
  - .github/workflows/ci.yml
  - .github/workflows/release.yaml
tests: []
estimated_loc: 55
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-05T19:41:06Z"
sources:
  - id: ci-workflow
    resource: .github/workflows/ci.yml
    title: "PR and full-CI native build, stubtest, and conformance workflow"
  - id: release-workflow
    resource: .github/workflows/release.yaml
    title: "Multi-package wheel build, smoke check, and PyPI OIDC release workflow"
tags:
  - ci
  - release
  - mongodb
---

# t22 — Wire `vertebra-mongodb` into CI and release workflows

## Objective & Scope Boundary

Add `vertebra-mongodb` to `.github/workflows/ci.yml` and `.github/workflows/release.yaml` matching existing companion wheel rows [^ci-workflow] [^release-workflow]. Preserve all rows added by `ch01-databricks`.

## Bounded Read Manifest

- `.github/workflows/ci.yml:65-85` — Rust native change path filters.
- `.github/workflows/ci.yml:152-165` — Full and lean PR `db_matrix` JSON entries.
- `.github/workflows/ci.yml:436-445` — `find_spec` and `mypy.stubtest` extension list.
- `.github/workflows/release.yaml:185-200` — Companion build matrix entries.
- `.github/workflows/release.yaml:320-375` — Companion sdist loop and `uv pip install` smoke checks.
- `.github/workflows/release.yaml:410-440` — Per-extension Python export smoke-test dictionary.
- `.github/workflows/release.yaml:525-545` — `upload_pypi` OIDC Trusted Publisher matrix.

## Contracts & Edge Cases

- **`.github/workflows/ci.yml`:**
  - Add `'src/rs/vertebra-mongodb/**'` to the `db_code` path filter list.
  - Add `{"engine":"mongodb","package":"mongodb","version":"","python-version":"3.12"}` and `{"engine":"mongodb","package":"mongodb","version":"","python-version":"3.14t"}` to the full `db_matrix` JSON string.
  - Add `{"engine":"mongodb","package":"mongodb","version":"","python-version":"3.12"}` to the lean PR `db_matrix` JSON string.
  - Add `vertebra._mongodb` to both the `find_spec` check tuple and `mypy.stubtest` command.
- **`.github/workflows/release.yaml`:**
  - Add `{ name: mongodb, path: src/rs/vertebra-mongodb, module: vertebra._mongodb, exports: "SyncMongoDBClient AsyncMongoDBClient SyncMongoDBCursor AsyncMongoDBCursor" }` alphabetically to the wheel build matrix.
  - Add `mongodb` to the `for package in ...` sdist loop, `vertebra-mongodb` to the `--no-deps` install line, and `mongodb` inside the `vertebra-core[...]` extras install line.
  - Add `"mongodb": ("SyncMongoDBClient", "AsyncMongoDBClient", "SyncMongoDBCursor", "AsyncMongoDBCursor", "SyncMongoDBRawCursor", "AsyncMongoDBRawCursor", "ObjectId", "Decimal128", "Int64", "Int32", "BsonBinary", "BsonTimestamp", "BsonRegex", "MinKey", "MaxKey")` to the smoke-test export map.
  - Add `- mongodb` alphabetically to the `upload_pypi` matrix (follow the PyPI First-Release Bootstrap section in root `spec.md` before the first release tag).
- Keep valid YAML syntax and valid JSON inside `db_matrix` single-quoted strings.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
| --- | --- | --- |
| YAML syntax | Parse `ci.yml` and `release.yaml` via PyYAML | Zero parse errors |
| `db_matrix` JSON | Parse both JSON arrays in `ci.yml` | Valid JSON containing `mongodb` `3.12` (lean + full) and `3.14t` (full) |
| Release matrix parity | Compare wheel build matrix, sdist loop, smoke dict, `upload_pypi` | `mongodb` appears in all four places |

## Verification

```bash
# Parse both workflow YAML files and verify mongodb entries
uv run --no-sync python -c 'import pathlib, yaml; c = pathlib.Path(".github/workflows/ci.yml").read_text(); r = pathlib.Path(".github/workflows/release.yaml").read_text(); yaml.safe_load(c); yaml.safe_load(r); assert "vertebra._mongodb" in c and "vertebra-mongodb" in c and "vertebra._mongodb" in r'
```

## Acceptance Criteria

- [ ] `.github/workflows/ci.yml` triggers native builds for `src/rs/vertebra-mongodb/**`, runs `mypy.stubtest` on `vertebra._mongodb`, and adds `mongodb` conformance matrix rows.
- [ ] `.github/workflows/release.yaml` builds, sdist-checks, smoke-tests, and publishes `vertebra-mongodb`.
- [ ] Both workflow files parse cleanly as valid YAML.

[^ci-workflow]: `.github/workflows/ci.yml` — Continuous integration workflow.
[^release-workflow]: `.github/workflows/release.yaml` — PyPI release workflow.
