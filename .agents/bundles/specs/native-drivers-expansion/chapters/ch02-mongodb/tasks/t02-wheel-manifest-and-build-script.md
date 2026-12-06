---
type: Task
id: "ch02-mongodb:t02"
chapter_id: ch02-mongodb
title: "Add vertebra-mongodb maturin wheel manifest, PyPI README, and build script"
description: "Create pyproject.toml, README.md, and build.rs for vertebra-mongodb following ADR-004 isolation and sorted sibling stub excludes."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: static_validation
depends_on:
  - "ch02-mongodb:t01"
read_set:
  - "src/rs/vertebra-redis/pyproject.toml:1-60"
  - "src/rs/vertebra-redis/build.rs:1-9"
  - "src/rs/vertebra-redis/README.md:1-39"
  - "tools/scripts/check_package_metadata.py:9-56"
  - "src/py/tests/unit/build/packaging/test_extension_wheels.py::test_optional_extension_pyproject_isolation_and_bundler_extra"
  - "pyproject.toml:420-425"
files:
  - src/rs/vertebra-mongodb/pyproject.toml
  - src/rs/vertebra-mongodb/README.md
  - src/rs/vertebra-mongodb/build.rs
tests: []
estimated_loc: 110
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
  - id: redis-pyproject
    resource: src/rs/vertebra-redis/pyproject.toml
    title: "Companion maturin manifest template"
  - id: redis-build
    resource: src/rs/vertebra-redis/build.rs
    title: "PyO3 link-arg and Unix rpath build script"
  - id: metadata-checker
    resource: tools/scripts/check_package_metadata.py
    title: "Required PyPI metadata verifier"
  - id: packaging-split
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch11-tests-core/tasks/t17-split-packaging-tests.md
    title: "Post-cleanup test_extension_wheels.py isolation test location"
  - id: root-pyproject
    resource: pyproject.toml
    title: "[tool.bumpversion].current_version"
tags:
  - packaging
  - maturin
  - mongodb
  - rust
---

# t02 — Add `vertebra-mongodb` maturin wheel manifest, PyPI README, and build script

## Objective & Scope Boundary

Create `pyproject.toml`, `README.md`, and `build.rs` in `src/rs/vertebra-mongodb/` so maturin builds an isolated wheel and PyO3 test binaries find `libpython` on Unix [^redis-pyproject] [^redis-build]. Root `pyproject.toml` (`t24`) and sibling manifests (`t30`) stay out of scope.

## Bounded Read Manifest

- `src/rs/vertebra-redis/pyproject.toml:1-60` — Classifiers, URLs, and `[tool.maturin]`.
- `src/rs/vertebra-redis/build.rs:1-9` — PyO3 build config hooks and Unix rpath.
- `src/rs/vertebra-redis/README.md:1-39` — Companion README structure.
- `tools/scripts/check_package_metadata.py:9-56` — Required `description`, `classifiers`, `readme`, and five `https://` URLs.
- `src/py/tests/unit/build/packaging/test_extension_wheels.py::test_optional_extension_pyproject_isolation_and_bundler_extra` — Exact exclude list the `t30` parametrize entry checks.
- `pyproject.toml:420-425` — `[tool.bumpversion].current_version` (`0.11.0`).

## Contracts & Edge Cases

- `[project]`: `name = "vertebra-mongodb"`, `version = "0.11.0"`, `requires-python = ">=3.12"`, `license = { text = "MIT" }`, `readme = "README.md"`, `dependencies = ["vertebra-core==0.11.0"]`, Python `3.12`–`3.15` classifiers. Both versions equal `[tool.bumpversion].current_version` [^root-pyproject].
- `[project.urls]`: `Homepage`, `Documentation`, `Source` (`tree/main/src/rs/vertebra-mongodb`), `Issues`, `Changelog`, all `https://` [^metadata-checker].
- `[tool.maturin]`: `python-source = "../../py"`, `module-name = "vertebra._mongodb"`, `features = ["extension-module"]`, `include = [{ path = "vertebra/_mongodb.pyi", format = ["sdist", "wheel"] }]`.
- `[tool.maturin].exclude` equals exactly [^packaging-split]:
  1. `"**/py/vertebra/**/*.py"`, `"**/py/vertebra/**/*.so"`, `"**/py/vertebra/py.typed"`.
  2. Sibling stubs in sorted order: `_bigquery`, `_bundler`, `_databricks`, `_duckdb`, `_mssql`, `_mysql`, `_oracle`, `_postgres`, `_redis`, `_spanner`, `_sqlite`, `_storage`, `_valkey`, `_vertebra` (never `_mongodb`).
- `build.rs` calls `pyo3_build_config::use_pyo3_cfgs()` and `add_extension_module_link_args()`, and emits `-Wl,-rpath,{lib_dir}` on Unix.
- `README.md` covers `pip install vertebra-core[mongodb]`, `aws-lc-rs` TLS, supported auth mechanisms, and the optional `aws-auth` feature.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
| --- | --- | --- |
| PyPI metadata | `check_package_metadata.py` | Exit `0` |
| Version pins | Compare with `[tool.bumpversion].current_version` | `version` and `vertebra-core==` match |
| Exclude list | `tomllib` parse | Prefix plus sorted sibling stubs, no `_mongodb.pyi` |
| Build script | `cargo check -p vertebra-mongodb` | Passes |

## Verification

```bash
uv run --no-sync python tools/scripts/check_package_metadata.py
uv run --no-sync python -c 'import tomllib; v = tomllib.load(open("pyproject.toml", "rb"))["tool"]["bumpversion"]["current_version"]; d = tomllib.load(open("src/rs/vertebra-mongodb/pyproject.toml", "rb")); p = d["project"]; ex = d["tool"]["maturin"]["exclude"]; assert p["version"] == v and p["dependencies"] == [f"vertebra-core=={v}"]; assert "**/py/vertebra/_mongodb.pyi" not in ex and "**/py/vertebra/_databricks.pyi" in ex and ex[3:] == sorted(ex[3:])'
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --quiet
```

## Acceptance Criteria

- [ ] `check_package_metadata.py` exits `0`.
- [ ] `version` and the `vertebra-core` pin equal `[tool.bumpversion].current_version`.
- [ ] Sibling stub excludes are sorted and omit `_mongodb.pyi`.
- [ ] `build.rs` matches `vertebra-redis/build.rs` and compiles.

[^redis-pyproject]: `src/rs/vertebra-redis/pyproject.toml` — Companion maturin manifest template.
[^redis-build]: `src/rs/vertebra-redis/build.rs` — PyO3 link-arg and Unix rpath build script.
[^metadata-checker]: `tools/scripts/check_package_metadata.py` — Required PyPI metadata verifier.
[^packaging-split]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch11-tests-core/tasks/t17-split-packaging-tests.md` — Post-cleanup `test_extension_wheels.py` isolation test location.
[^root-pyproject]: `pyproject.toml` — `[tool.bumpversion].current_version`.
