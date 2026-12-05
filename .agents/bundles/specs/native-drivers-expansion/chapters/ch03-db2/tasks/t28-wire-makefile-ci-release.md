---
type: Task
id: "ch03-db2:t28"
chapter_id: ch03-db2
title: "Wire Makefile targets, CI matrix, and release workflow"
description: "Add db2-test, db2-wheel-check, stubtest, dev/build, amd64 conformance-db2 CI job, and release PyPI OIDC publisher entries."
worksheet_format: compact
status: draft
state: pending
priority: P2
verification_strategy: static_validation
depends_on:
  - "ch03-db2:t22"
read_set:
  - "Makefile:164-198"
  - "Makefile:244-275"
  - "Makefile:339-353"
  - "Makefile:464-510"
  - ".github/workflows/ci.yml:68-82"
  - ".github/workflows/ci.yml:438-445"
  - ".github/workflows/ci.yml:740-795"
  - ".github/workflows/release.yaml:158-175"
  - ".github/workflows/release.yaml:324-398"
  - ".github/workflows/release.yaml:525-538"
files:
  - Makefile
  - .github/workflows/ci.yml
  - .github/workflows/release.yaml
tests: []
estimated_loc: 145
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
  - id: makefile
    resource: Makefile
    title: "Canonical build, stubtest, engine-test, and wheel-check recipes"
  - id: release-workflow
    resource: .github/workflows/release.yaml
    title: "Per-package PyPI OIDC trusted publisher matrix"
tags:
  - db2
  - ci
  - release
  - wiring
---

# Wire `Makefile` targets, CI matrix, and release workflow

## Objective & Scope Boundary

Add `vertebra-db2` / `vertebra._db2` to `Makefile`, `.github/workflows/ci.yml`, and `.github/workflows/release.yaml` [^makefile] [^release-workflow]. Restrict the live Db2 container conformance job in CI to `linux/amd64` runners (`ubuntu-latest`) and document the manual PyPI Pending Publisher prerequisite for `vertebra-db2`. Preserve all `databricks` and `mongodb` additions from prior chapters.

## Bounded Read Manifest

- `Makefile:164-198`, `244-275`, `339-353`, `464-510`
- `.github/workflows/ci.yml:68-82`, `438-445`, `740-795`
- `.github/workflows/release.yaml:158-175`, `324-398`, `525-538`

## Contracts & Edge Cases

- `Makefile`:
  - Exclude `--exclude vertebra-db2` from workspace non-extension `cargo build` lines (`dev` and `build`) and add matching `maturin develop` lines (`-m src/rs/vertebra-db2/Cargo.toml`).
  - Append `db2` to `dev-ext` help/error list and `db-conformance` allowed engines list.
  - Append `vertebra._db2` to all four `mypy.stubtest` + `find_spec` checks (`stubtest`, `lint`, `lint-all`, `py-test`).
  - Add `.PHONY: db2-test` running `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 --locked --quiet`, `mypy.stubtest vertebra._db2`, and `pytest` across `test_db2_core.py`, `test_db2_config.py`, `test_db2_sync_driver.py`, `test_db2_async_driver.py`, and `test_db2_wheel_verifier.py`.
  - Add `.PHONY: db2-wheel-check` running `PYTHONPATH="src/py:." uv run --no-sync python tools/scripts/verify_db2_wheel.py`.
- `.github/workflows/ci.yml`:
  - Add `'src/rs/vertebra-db2/**'` to the `db_code` path filter list.
  - Append `vertebra._db2` to the `find_spec` and `mypy.stubtest` extension verification lines.
  - Add a `conformance-db2` job modeled on `conformance-oracle` (`runs-on: ubuntu-latest`, `amd64` architecture, running on `full-ci` label / `main` push / nightly pending container image license review) installing `core,db2` wheels and running `make db-conformance ENGINE=db2 VERSION=12.1`.
  - Wire `conformance-db2` into the summary `needs:` list only when matching the `conformance-oracle` `if:` pattern so skipped PR runs stay green.
- `.github/workflows/release.yaml`:
  - Add `{ name: db2, path: src/rs/vertebra-db2, module: vertebra._db2, exports: "SyncDb2Client AsyncDb2Client SyncDb2Pool AsyncDb2Pool" }` to the companion wheel build matrix.
  - Add `db2` to the sdist loop, wheel install smoke command, `vertebra-core[...,db2,...]==$version` extras check, smoke import map (`"db2": ("SyncDb2Client", "AsyncDb2Client", "SyncDb2Pool", "AsyncDb2Pool")`), and PyPI OIDC Trusted Publisher upload matrix (follow the PyPI First-Release Bootstrap section in root `spec.md` before the first release tag).

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| YAML syntax | `ci.yml` and `release.yaml` | `yaml.safe_load` succeeds with zero syntax errors. |
| Makefile targets | `make -n db2-test` and `make -n db2-wheel-check` | Dry-run prints exact recipe without missing variables. |
| Full wheel check | `make db2-wheel-check` | Builds core + `vertebra-db2` wheels/sdist and verifies zero `libdb2` linkage. |

## Verification

Validate workflow YAML, Makefile dry-runs, and `db2-wheel-check`:

```bash
uv run --no-sync python -c "import yaml, pathlib; [yaml.safe_load(pathlib.Path(p).read_text()) for p in ('.github/workflows/ci.yml', '.github/workflows/release.yaml')]"
make -n db2-test >/dev/null && make -n db2-wheel-check >/dev/null
make db2-wheel-check
```

## Acceptance Criteria

- `make db2-test` and `make db2-wheel-check` exist and match `oracle-test`/`oracle-wheel-check` conventions.
- `ci.yml` checks `vertebra._db2` stubs on every run and runs `conformance-db2` on `amd64` hosts under full CI.
- `release.yaml` builds, smoke-tests, and publishes `vertebra-db2` via PyPI OIDC Trusted Publishers.

[^makefile]: `Makefile` — Build, test, stubtest, and wheel verification targets.
[^release-workflow]: `.github/workflows/release.yaml` — Multi-wheel PyPI release workflow.
