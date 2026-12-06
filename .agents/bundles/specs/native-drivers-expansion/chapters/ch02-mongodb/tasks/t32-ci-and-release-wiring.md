---
type: Task
id: "ch02-mongodb:t32"
chapter_id: ch02-mongodb
title: "Wire vertebra-mongodb into CI and release workflows"
description: "Add vertebra-mongodb to path filters, stubtest lists, database conformance matrices, wheel builds, smoke tests, and PyPI release matrix in ci.yml and release.yaml."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: static_validation
depends_on:
  - "ch02-mongodb:t31"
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
estimated_loc: 50
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-06T03:45:00Z"
sources:
  - id: ci-workflow
    resource: .github/workflows/ci.yml
    title: "PR and full-CI native build, stubtest, and conformance workflow"
  - id: release-workflow
    resource: .github/workflows/release.yaml
    title: "Multi-package wheel build, smoke check, and PyPI OIDC release workflow"
  - id: ci-makefile-plan
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch12-tooling-enforcement/tasks/t18-ci-call-makefile-targets.md
    title: "Post-cleanup CI delegation to Makefile targets"
  - id: config-pins-removed
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch11-tests-core/tasks/t22-delete-config-pins-and-style-scanners.md
    title: "PA-26 removal of CI workflow config-pin tests"
tags:
  - ci
  - release
  - mongodb
---

# t32 — Wire `vertebra-mongodb` into CI and release workflows

## Objective & Scope Boundary

Add `vertebra-mongodb` to `.github/workflows/ci.yml` and `.github/workflows/release.yaml` matching post-`ch12:t18` recipes and existing companion wheel rows [^ci-workflow] [^release-workflow] [^ci-makefile-plan]. Keep every row added by `ch01-databricks`. CI config-pin assertions in `test_bench_infrastructure.py` are deleted under PA-26 [^config-pins-removed].

## Bounded Read Manifest

- `.github/workflows/ci.yml:65-85` — Rust native change path filters (`db_code`).
- `.github/workflows/ci.yml:152-165` — Full and lean PR `db_matrix` JSON entries.
- `.github/workflows/ci.yml:436-445` — `stubtest` / `find_spec` verification step (or `make stubtest` delegation post-`ch12:t18`).
- `.github/workflows/release.yaml:185-200` — Companion build matrix entries.
- `.github/workflows/release.yaml:320-375` — Companion sdist loop and `uv pip install` smoke checks.
- `.github/workflows/release.yaml:410-440` — Per-extension Python export smoke-test dictionary.
- `.github/workflows/release.yaml:525-545` — `upload_pypi` OIDC Trusted Publisher matrix.

## Contracts & Edge Cases

- **`.github/workflows/ci.yml`:**
  - Add `'src/rs/vertebra-mongodb/**'` to the `db_code` path filter list.
  - Append `{"engine":"mongodb","package":"mongodb","version":"","python-version":"3.12"}` and `{"engine":"mongodb","package":"mongodb","version":"","python-version":"3.14t"}` at the end of the full `db_matrix` JSON string (after the `valkey` `3.14t` row), mirroring the existing `engine`/`package`/`version`/`python-version` key order.
  - Append `{"engine":"mongodb","package":"mongodb","version":"","python-version":"3.12"}` at the end of the lean PR `db_matrix` JSON string.
  - Where `ci.yml` runs `make stubtest` (post-`ch12:t18`), `Makefile`'s `EXTENSIONS` from `t31` covers `vertebra._mongodb` automatically; if any explicit `find_spec` or `mypy.stubtest` extension list remains in `ci.yml`, append `vertebra._mongodb` there too.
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
uv run --no-sync python -c 'import json, pathlib, re, yaml; c = pathlib.Path(".github/workflows/ci.yml").read_text(); r = pathlib.Path(".github/workflows/release.yaml").read_text(); yaml.safe_load(c); yaml.safe_load(r); assert "vertebra-mongodb" in c and "vertebra._mongodb" in r; mats = [json.loads(m) for m in re.findall(r"db_matrix=\x27(\[.*?\])\x27", c)]; assert mats and all(any(row["engine"] == "mongodb" for row in m) for m in mats)'
```

## Acceptance Criteria

- [ ] `.github/workflows/ci.yml` triggers native builds for `src/rs/vertebra-mongodb/**`, covers `vertebra._mongodb` in stubtest, and adds `mongodb` conformance matrix rows.
- [ ] `.github/workflows/release.yaml` builds, sdist-checks, smoke-tests, and publishes `vertebra-mongodb`.
- [ ] Both workflow files parse cleanly as valid YAML and valid `db_matrix` JSON.

[^ci-workflow]: `.github/workflows/ci.yml` — Continuous integration workflow.
[^release-workflow]: `.github/workflows/release.yaml` — PyPI release workflow.
[^ci-makefile-plan]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch12-tooling-enforcement/tasks/t18-ci-call-makefile-targets.md` — Post-cleanup CI delegation to Makefile targets.
[^config-pins-removed]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch11-tests-core/tasks/t22-delete-config-pins-and-style-scanners.md` — PA-26 removal of CI config-pin assertions.
