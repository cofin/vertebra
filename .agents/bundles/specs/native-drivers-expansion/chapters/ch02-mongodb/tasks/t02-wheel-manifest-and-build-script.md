---
type: Task
id: "ch02-mongodb:t02"
chapter_id: ch02-mongodb
title: "Add vertebra-mongodb maturin wheel manifest, PyPI README, and build script"
description: "Create pyproject.toml, README.md, and build.rs for vertebra-mongodb following ADR-004 isolation and alphabetical stub exclusion order."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: static_validation
depends_on:
  - "ch02-mongodb:t01"
read_set:
  - "src/rs/vertebra-redis/pyproject.toml:1-60"
  - "src/rs/vertebra-redis/build.rs:1-9"
  - "src/rs/vertebra-redis/README.md:1-40"
  - "tools/scripts/check_package_metadata.py:9-56"
  - "src/py/tests/unit/build/test_packaging_and_pgo.py:688-714"
files:
  - src/rs/vertebra-mongodb/pyproject.toml
  - src/rs/vertebra-mongodb/README.md
  - src/rs/vertebra-mongodb/build.rs
tests: []
estimated_loc: 95
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-05T19:41:06Z"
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
  - id: packaging-tests
    resource: src/py/tests/unit/build/test_packaging_and_pgo.py
    title: "Exact alphabetical stub exclude list check"
tags:
  - packaging
  - maturin
  - mongodb
  - rust
---

# t02 — Add `vertebra-mongodb` maturin wheel manifest, PyPI README, and build script

## Objective & Scope Boundary

Create `pyproject.toml`, `README.md`, and `build.rs` inside `src/rs/vertebra-mongodb/` so maturin produces an isolated wheel and PyO3 test binaries resolve `libpython` rpath on Unix [^redis-pyproject] [^redis-build]. Do not modify root `pyproject.toml` (`t21`) or sibling companion manifests (`t17`–`t20`, `t23`).

## Bounded Read Manifest

- `src/rs/vertebra-redis/pyproject.toml:1-60` — Classifiers, URLs, and `[tool.maturin]` settings.
- `src/rs/vertebra-redis/build.rs:1-9` — PyO3 build config hooks and Unix rpath flag.
- `src/rs/vertebra-redis/README.md:1-40` — Companion package README structure.
- `tools/scripts/check_package_metadata.py:9-56` — Required `description`, `classifiers`, `readme`, and five `https://` URLs.
- `src/py/tests/unit/build/test_packaging_and_pgo.py:688-714` — Required exact alphabetical order of excluded `.pyi` entries.

## Contracts & Edge Cases

- `[project]` sets `name = "vertebra-mongodb"`, `version = "0.10.0"`, `requires-python = ">=3.12"`, `license = { text = "MIT" }`, `readme = "README.md"`, `dependencies = ["vertebra-core==0.10.0"]`, and Python `3.12`–`3.15` classifiers.
- `[project.urls]` defines all five required `https://` keys (`Homepage`, `Documentation`, `Source` pointing to `tree/main/src/rs/vertebra-mongodb`, `Issues`, `Changelog`) [^metadata-checker].
- `[tool.maturin]` sets `python-source = "../../py"`, `module-name = "vertebra._mongodb"`, `features = ["extension-module"]`, and `include = [{ path = "vertebra/_mongodb.pyi", format = ["sdist", "wheel"] }]`.
- `[tool.maturin].exclude` MUST follow the exact alphabetical order verified by `test_packaging_and_pgo.py` [^packaging-tests]. List entries in this order:
  1. `"**/py/vertebra/**/*.py"`, `"**/py/vertebra/**/*.so"`, `"**/py/vertebra/py.typed"`
  2. Sibling stubs in order: `_bigquery.pyi`, `_bundler.pyi`, `_databricks.pyi`, `_duckdb.pyi`, `_mssql.pyi`, `_mysql.pyi`, `_oracle.pyi`, `_postgres.pyi`, `_redis.pyi`, `_spanner.pyi`, `_sqlite.pyi`, `_storage.pyi`, `_valkey.pyi`, `_vertebra.pyi` (never listing `_mongodb.pyi`).
- `build.rs` calls `pyo3_build_config::use_pyo3_cfgs()`, `pyo3_build_config::add_extension_module_link_args()`, and emits `-Wl,-rpath,{lib_dir}` on Unix targets.
- `README.md` concisely documents `pip install vertebra-core[mongodb]`, pure-Rust TLS (`aws-lc-rs`), supported authentication mechanisms, and optional `aws-auth` feature.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
| --- | --- | --- |
| PyPI metadata audit | `check_package_metadata.py` | Exit `0` with zero problems for `vertebra-mongodb` |
| Exclude ordering | Parse `pyproject.toml` via `tomllib` | Matches required prefix plus sorted sibling stubs without `_mongodb.pyi` |
| Build script compilation | `cargo check -p vertebra-mongodb` | Passes with `Py_GIL_DISABLED` cfg registered |

## Verification

```bash
# Verify PyPI metadata parity across all manifests including vertebra-mongodb
uv run --no-sync python tools/scripts/check_package_metadata.py

# Confirm pyproject.toml excludes sibling stubs without excluding _mongodb.pyi
uv run --no-sync python -c 'import tomllib; d = tomllib.load(open("src/rs/vertebra-mongodb/pyproject.toml", "rb")); ex = d["tool"]["maturin"]["exclude"]; assert "**/py/vertebra/_mongodb.pyi" not in ex and "**/py/vertebra/_databricks.pyi" in ex and ex[3:] == sorted(ex[3:])'

# Compile build.rs and crate library
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --quiet
```

## Acceptance Criteria

- [ ] `tools/scripts/check_package_metadata.py` exits `0`.
- [ ] `pyproject.toml` pins `vertebra-core==0.10.0` and lists sibling `.pyi` excludes in exact alphabetical order.
- [ ] `build.rs` matches `vertebra-redis/build.rs` and compiles cleanly under `cargo check`.
- [ ] `README.md` is non-empty and accurate.

[^redis-pyproject]: `src/rs/vertebra-redis/pyproject.toml` — Companion maturin manifest template.
[^redis-build]: `src/rs/vertebra-redis/build.rs` — PyO3 link-arg and Unix rpath build script.
[^metadata-checker]: `tools/scripts/check_package_metadata.py` — Required PyPI metadata verifier.
[^packaging-tests]: `src/py/tests/unit/build/test_packaging_and_pgo.py` — Exact alphabetical stub exclude list check.
