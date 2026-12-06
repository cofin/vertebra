---
type: Task
id: "ch01-databricks:t02"
chapter_id: ch01-databricks
title: "Create vertebra-databricks crate manifests"
description: "Add Cargo.toml, pyproject.toml, and build.rs for the isolated vertebra-databricks companion wheel."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/rs/vertebra-bigquery/Cargo.toml:1-46"
  - "src/rs/vertebra-bigquery/pyproject.toml:1-60"
  - "src/rs/vertebra-bigquery/build.rs:1-8"
  - "src/rs/Cargo.toml:30-116"
  - "pyproject.toml:418-424"
files:
  - src/rs/vertebra-databricks/Cargo.toml
  - src/rs/vertebra-databricks/pyproject.toml
  - src/rs/vertebra-databricks/build.rs
tests: []
estimated_loc: 115
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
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
  - id: root-pyproject
    resource: pyproject.toml
    title: "bumpversion current_version used for the vertebra-core pin"
  - id: clippy-lints
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch12-tooling-enforcement/tasks/t27-clippy-workspace-lints.md
    title: "Workspace Clippy lint inheritance contract"
tags:
  - databricks
  - packaging
  - rust
---

# Create vertebra-databricks crate manifests

## Objective & Scope Boundary

Create `Cargo.toml`, `pyproject.toml`, and `build.rs` under `src/rs/vertebra-databricks/` following the companion wheel layout (`REQ-01`, `REQ-06`) [^bigquery-crate] [^bigquery-pyproject].

Do not touch `src/rs/Cargo.toml` or write Rust source files in this task.

## Bounded Read Manifest

- `src/rs/vertebra-bigquery/Cargo.toml:1-46` — Companion crate library type, features, and dev-dependencies [^bigquery-crate].
- `src/rs/vertebra-bigquery/pyproject.toml:1-60` — `vertebra-core` pin, classifiers, URLs, and maturin exclusions [^bigquery-pyproject].
- `pyproject.toml:418-424` — `[tool.bumpversion].current_version` [^root-pyproject].
- `src/rs/vertebra-bigquery/build.rs:1-8` — Unix `PYO3_PYTHON` rpath helper.
- `src/rs/Cargo.toml:30-116` — Workspace dependency names and pinned versions [^cargo-workspace].

## Contracts & Edge Cases

- `src/rs/vertebra-databricks/Cargo.toml`:
  - Package: `name = "vertebra-databricks"`, workspace `version`, `edition`, `authors`, `license`, `repository`.
  - Description: `"Databricks SQL Statement Execution REST v2.0 and HiveServer2 Thrift native client for Vertebra"`.
  - `[lints]` table: `workspace = true` so the crate inherits workspace Clippy and Rust lints (`too_many_arguments` is already workspace-allowed; never add bare `#[allow(...)]` without `reason = "..."` anywhere in the crate) [^clippy-lints].
  - `[lib]`: `name = "_databricks"`, `crate-type = ["cdylib", "rlib"]`.
  - `[features]`: `default = []`, `extension-module = ["pyo3/extension-module"]`.
  - `[dependencies]`: workspace `arrow-array`, `arrow-buffer`, `arrow-data`, `arrow-ipc`, `arrow-schema`, `base64`, `bytes`, `chrono`, `futures-util`, `lz4_flex`, `pyo3`, `reqwest`, `serde`, `serde_json`, `thiserror`, `tokio`, `url` [^cargo-workspace].
  - Local path deps: `vertebra-core = { path = "../vertebra-core", default-features = false }` and `vertebra-db = { path = "../vertebra-db", default-features = false, features = ["arrow-ffi", "arrow-shm", "pyo3", "rustls-provider"] }`.
  - Never depend on `gcp`, `google-cloud-*`, or `ring`.
  - `[build-dependencies]`: `pyo3-build-config = { workspace = true }`.
  - `[dev-dependencies]`: workspace `http`, `http-body-util`, `hyper`, `hyper-util`, and `pyo3 = { workspace = true, features = ["auto-initialize"] }`.
- `src/rs/vertebra-databricks/pyproject.toml`:
  - `name = "vertebra-databricks"`, `version = "<current>"`, `dependencies = ["vertebra-core==<current>"]`, where `<current>` is `[tool.bumpversion].current_version` in root `pyproject.toml` [^root-pyproject], `readme = "README.md"`, `requires-python = ">=3.12"`, `license = { text = "MIT" }`.
  - Declare classifiers matching `vertebra-bigquery/pyproject.toml` and all five `https://` `[project.urls]` (`Homepage`, `Documentation`, `Source`, `Issues`, `Changelog`) [^bigquery-pyproject].
  - `[tool.maturin]`: `python-source = "../../py"`, `module-name = "vertebra._databricks"`, `features = ["extension-module"]`.
  - `include = [{ path = "vertebra/_databricks.pyi", format = ["sdist", "wheel"] }]`.
  - `exclude`, in this exact order: `**/py/vertebra/**/*.py`, `**/py/vertebra/**/*.so`, `**/py/vertebra/py.typed`, then the 13 sibling stubs alphabetically (`_bigquery.pyi`, `_bundler.pyi`, `_duckdb.pyi`, `_mssql.pyi`, `_mysql.pyi`, `_oracle.pyi`, `_postgres.pyi`, `_redis.pyi`, `_spanner.pyi`, `_sqlite.pyi`, `_storage.pyi`, `_valkey.pyi`, `_vertebra.pyi`). `t33` asserts this list with exact equality.
- `src/rs/vertebra-databricks/build.rs`: copy the 8-line `pyo3_build_config` script from `src/rs/vertebra-bigquery/build.rs`.

## Test Matrix

| Check | Expected Result |
| --- | --- |
| TOML syntax parse on both manifests | Valid TOML; version and pin equal `[tool.bumpversion].current_version`; `[lints] workspace = true` present |
| Sibling stub exclusion set | Contains all 13 sibling stubs and omits `_databricks.pyi` |
| `Cargo.toml` feature audit | Excludes `gcp`, `google-cloud-*`, and `ring`; includes `futures-util` and `vertebra-db` `arrow-ffi` |

## Verification

Parse both manifests with `tomllib`, reading the expected version from root `pyproject.toml`.

```bash
uv run --no-sync python -c "import tomllib, pathlib; v = tomllib.loads(pathlib.Path('pyproject.toml').read_text())['tool']['bumpversion']['current_version']; p = tomllib.loads(pathlib.Path('src/rs/vertebra-databricks/pyproject.toml').read_text()); c = tomllib.loads(pathlib.Path('src/rs/vertebra-databricks/Cargo.toml').read_text()); assert p['project']['version'] == v; assert p['project']['dependencies'] == [f'vertebra-core=={v}']; ex = p['tool']['maturin']['exclude']; assert '**/py/vertebra/_databricks.pyi' not in ex; assert len([x for x in ex if x.endswith('.pyi')]) == 13; assert c['lib']['name'] == '_databricks'; assert c['lints']['workspace'] is True"
```

## Acceptance Criteria

- All three files exist under `src/rs/vertebra-databricks/`.
- `Cargo.toml` sets `[lints] workspace = true` and references only workspace crates plus `vertebra-core` and `vertebra-db` without `gcp` or `ring`.
- `pyproject.toml` version and `vertebra-core` pin equal `[tool.bumpversion].current_version`; the wheel includes only `vertebra/_databricks.pyi`, and excludes `.py`, `.so`, `py.typed`, and all 13 sibling `.pyi` stubs.

[^bigquery-crate]: `src/rs/vertebra-bigquery/Cargo.toml` — Reference companion Cargo manifest.
[^bigquery-pyproject]: `src/rs/vertebra-bigquery/pyproject.toml` — Reference companion maturin manifest.
[^cargo-workspace]: `src/rs/Cargo.toml` — Workspace dependency pins.
[^root-pyproject]: `pyproject.toml` — `[tool.bumpversion].current_version`.
[^clippy-lints]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch12-tooling-enforcement/tasks/t27-clippy-workspace-lints.md` — Workspace Clippy lint inheritance contract.
