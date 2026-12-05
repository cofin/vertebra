---
type: Task
id: "ch04-sybase:t28"
chapter_id: ch04-sybase
title: "Wire GitHub Actions ci.yml and release.yaml rows"
description: "Add vertebra-sybase paths, stubtest entry, opt-in nightly container matrix row, and PyPI Trusted Publisher matrix job to ci.yml and release.yaml."
worksheet_format: compact
status: draft
state: pending
priority: P2
verification_strategy: static_validation
depends_on:
  - "ch04-sybase:t27"
read_set:
  - ".github/workflows/ci.yml:65-85"
  - ".github/workflows/ci.yml:152-165"
  - ".github/workflows/ci.yml:438-445"
  - ".github/workflows/release.yaml:155-170"
  - ".github/workflows/release.yaml:322-398"
  - ".github/workflows/release.yaml:525-538"
files:
  - .github/workflows/ci.yml
  - .github/workflows/release.yaml
tests: []
estimated_loc: 40
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-05T19:45:00Z"
commit: null
sources:
  - id: ci-workflow
    resource: .github/workflows/ci.yml
    title: "Path filters, db_matrix, and stubtest checks"
  - id: release-workflow
    resource: .github/workflows/release.yaml
    title: "Per-package wheel build, install smoke check, and PyPI publish matrix"
tags:
  - sybase
  - wiring
  - ci
  - release
---

# Wire GitHub Actions `ci.yml` and `release.yaml` rows

## Objective & Scope Boundary

Add `vertebra-sybase` to `.github/workflows/ci.yml` and `.github/workflows/release.yaml` following the exact `mssql` entries, placing the live `datagrip/sybase:16.0` container job in the full/nightly lane per the chapter open decision.

## Bounded Read Manifest

- `.github/workflows/ci.yml:65-85`
- `.github/workflows/ci.yml:152-165`
- `.github/workflows/ci.yml:438-445`
- `.github/workflows/release.yaml:155-170`
- `.github/workflows/release.yaml:322-398`
- `.github/workflows/release.yaml:525-538`

## Contracts & Edge Cases

- `.github/workflows/ci.yml`:
  - Add `'src/rs/vertebra-sybase/**'` to the `db_code` path filter.
  - Add `vertebra._sybase` to the `importlib.util.find_spec` check and `mypy.stubtest` invocation.
  - Add `{"engine":"sybase","package":"sybase","version":"","python-version":"3.12"}` only to the full/nightly `db_matrix` (leaving lean PR runs unaffected until container license review completes; set `SYBASE_STARTUP_TIMEOUT: "300"` in that lane env if needed).
- `.github/workflows/release.yaml`:
  - Add companion wheel matrix entry: `name: sybase`, `path: src/rs/vertebra-sybase`, `module: vertebra._sybase`, `exports: SyncSybaseClient AsyncSybaseClient`.
  - Add `sybase` to the sdist loop (`for package in ...`), the combined `uv pip install` verification line (`vertebra-sybase` and `sybase` inside `vertebra-core[...]`), the Python import smoke dictionary (`"sybase": ("SyncSybaseClient", "AsyncSybaseClient")`), and the `upload_pypi` matrix (`- sybase`).
  - Note: follow the PyPI First-Release Bootstrap section in root `spec.md` before the first release tag (manual one-time upload + Trusted Publisher attachment or sequential single-driver Pending Publisher).

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Valid YAML syntax | `ci.yml` and `release.yaml` | Both parse cleanly with `yaml.safe_load` |
| `db_matrix` JSON | Full matrix line in `ci.yml` | Valid JSON containing `"engine": "sybase"` |
| Release matrix parity | `release.yaml` | `sybase` appears in build, sdist, install smoke, and `upload_pypi` |

## Verification

Parse both workflow files with PyYAML and assert `vertebra._sybase` appears in each.

```bash
uv run --no-sync python -c "import pathlib, yaml; [yaml.safe_load(pathlib.Path(p).read_text()) for p in ('.github/workflows/ci.yml', '.github/workflows/release.yaml')]; assert 'vertebra._sybase' in pathlib.Path('.github/workflows/ci.yml').read_text(); assert 'vertebra._sybase' in pathlib.Path('.github/workflows/release.yaml').read_text()"
```

## Acceptance Criteria

- [ ] Both workflow YAML files parse cleanly without syntax errors.
- [ ] `ci.yml` runs `mypy.stubtest` on `vertebra._sybase` and tracks `src/rs/vertebra-sybase/**`.
- [ ] `sybase` container conformance sits in the full/nightly matrix, not the lean PR matrix.
- [ ] `release.yaml` builds, smoke-tests, packages sdists, and publishes `vertebra-sybase`.
