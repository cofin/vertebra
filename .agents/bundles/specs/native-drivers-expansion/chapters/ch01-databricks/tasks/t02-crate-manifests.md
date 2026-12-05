---
type: Task
id: "ch01-databricks:t02"
chapter_id: ch01-databricks
title: "Create vertebra-databricks crate manifests"
description: "Add Cargo.toml, pyproject.toml, and build.rs for the isolated vertebra-databricks companion wheel."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/rs/vertebra-bigquery/Cargo.toml:1-46"
  - "src/rs/vertebra-bigquery/pyproject.toml:1-60"
  - "src/rs/vertebra-bigquery/build.rs:1-8"
  - "src/rs/Cargo.toml:30-95"
files:
  - src/rs/vertebra-databricks/Cargo.toml
  - src/rs/vertebra-databricks/pyproject.toml
  - src/rs/vertebra-databricks/build.rs
tests: []
estimated_loc: 115
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: bigquery-crate
    resource: src/rs/vertebra-bigquery/Cargo.toml
    title: "Reference companion Cargo manifest"
  - id: bigquery-pyproject
    resource: src/rs/vertebra-bigquery/pyproject.toml
    title: "Reference companion maturin pyproject.toml"
  - id: cargo-workspace
    resource: src/rs/Cargo.toml
    title: "Pinned workspace dependencies"
tags:
  - databricks
  - packaging
  - rust
---

# Create vertebra-databricks crate manifests

## Objective & Scope Boundary

Create `Cargo.toml`, `pyproject.toml`, and `build.rs` under `src/rs/vertebra-databricks/` following the companion wheel layout (`REQ-01`, `REQ-06`).

Do not touch `src/rs/Cargo.toml` or write Rust source files in this task.

## Bounded Read Manifest

- `src/rs/vertebra-bigquery/Cargo.toml:1-46` — Companion crate library type, features, and dev-dependencies.
- `src/rs/vertebra-bigquery/pyproject.toml:1-60` — `vertebra-core==0.10.0` pin, classifiers, URLs, and maturin exclusions.
- `src/rs/vertebra-bigquery/build.rs:1-8` — Unix `PYO3_PYTHON` rpath helper.
- `src/rs/Cargo.toml:30-95` — Workspace dependency names and pinned versions.

## Contracts & Edge Cases

- `src/rs/vertebra-databricks/Cargo.toml`:
  - Package: `name = "vertebra-databricks"`, workspace `version`, `edition`, `authors`, `license`, `repository`.
  - Description: `"Databricks SQL Statement Execution REST v2.0 and HiveServer2 Thrift native client for Vertebra"`.
  - `[lib]`: `name = "_databricks"`, `crate-type = ["cdylib", "rlib"]`.
  - `[features]`: `default = []`, `extension-module = ["pyo3/extension-module"]`.
  - `[dependencies]`: workspace `arrow-array`, `arrow-buffer`, `arrow-data`, `arrow-ipc`, `arrow-schema`, `base64`, `bytes`, `chrono`, `lz4_flex`, `pyo3`, `reqwest`, `serde`, `serde_json`, `thiserror`, `tokio`, `url`.
  - Local path deps: `vertebra-core = { path = "../vertebra-core", default-features = false }` and `vertebra-db = { path = "../vertebra-db", default-features = false, features = ["arrow-shm", "pyo3", "rustls-provider"] }`.
  - Never depend on `gcp`, `google-cloud-*`, or `ring`.
  - `[build-dependencies]`: `pyo3-build-config = { workspace = true }`.
  - `[dev-dependencies]`: workspace `http`, `http-body-util`, `hyper`, `hyper-util`, and `pyo3 = { workspace = true, features = ["auto-initialize"] }`.
- `src/rs/vertebra-databricks/pyproject.toml`:
  - `name = "vertebra-databricks"`, `version = "0.10.0"`, `dependencies = ["vertebra-core==0.10.0"]`, `readme = "README.md"`, `requires-python = ">=3.12"`, `license = { text = "MIT" }`.
  - Declare classifiers matching `vertebra-bigquery/pyproject.toml` and all five `https://` `[project.urls]` (`Homepage`, `Documentation`, `Source`, `Issues`, `Changelog`).
  - `[tool.maturin]`: `python-source = "../../py"`, `module-name = "vertebra._databricks"`, `features = ["extension-module"]`.
  - `include = [{ path = "vertebra/_databricks.pyi", format = ["sdist", "wheel"] }]`.
  - `exclude`: `**/py/vertebra/**/*.py`, `**/py/vertebra/**/*.so`, `**/py/vertebra/py.typed`, plus all 13 sibling stubs (`_bigquery.pyi`, `_bundler.pyi`, `_duckdb.pyi`, `_mssql.pyi`, `_mysql.pyi`, `_oracle.pyi`, `_postgres.pyi`, `_redis.pyi`, `_spanner.pyi`, `_sqlite.pyi`, `_storage.pyi`, `_valkey.pyi`, `_vertebra.pyi`).
- `src/rs/vertebra-databricks/build.rs`: copy the 8-line `pyo3_build_config` script from `src/rs/vertebra-bigquery/build.rs`.

## Test Matrix

| Check | Expected Result |
| --- | --- |
| TOML syntax parse on both manifests | Valid TOML with exact package names and version pins |
| Sibling stub exclusion set | Contains all 13 sibling stubs and omits `_databricks.pyi` |
| `Cargo.toml` feature audit | Excludes `gcp`, `google-cloud-*`, and `ring` |

## Verification

Parse both TOML manifests with Python `tomllib` and assert required fields and exclusions.

```bash
uv run --no-sync python -c "import tomllib, pathlib; p = tomllib.loads(pathlib.Path('src/rs/vertebra-databricks/pyproject.toml').read_text()); c = tomllib.loads(pathlib.Path('src/rs/vertebra-databricks/Cargo.toml').read_text()); assert p['project']['dependencies'] == ['vertebra-core==0.10.0']; assert '**/py/vertebra/_databricks.pyi' not in p['tool']['maturin']['exclude']; assert len([x for x in p['tool']['maturin']['exclude'] if x.endswith('.pyi')]) == 13; assert c['lib']['name'] == '_databricks'"
```

## Acceptance Criteria

- All three files exist under `src/rs/vertebra-databricks/`.
- `pyproject.toml` pins `vertebra-core==0.10.0`, includes only `vertebra/_databricks.pyi`, and excludes `.py`, `.so`, `py.typed`, and all 13 sibling `.pyi` stubs.
- `Cargo.toml` references only workspace crates plus `vertebra-core` and `vertebra-db` without `gcp` or `ring`.

[^bigquery-crate]: `src/rs/vertebra-bigquery/Cargo.toml` — Reference companion Cargo manifest.
[^bigquery-pyproject]: `src/rs/vertebra-bigquery/pyproject.toml` — Reference companion maturin manifest.
[^cargo-workspace]: `src/rs/Cargo.toml` — Workspace dependency pins.
