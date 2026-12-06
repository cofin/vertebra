---
type: Task
id: "ch03-db2:t01"
chapter_id: ch03-db2
title: "Scaffold vertebra-db2 crate manifest and maturin config"
description: "Create Cargo.toml pinning justybase-db2 0.1.0-alpha.3 with the rustls-provider feature, isolated pyproject.toml, build.rs, and a compiling lib.rs."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/rs/vertebra-oracle/Cargo.toml:1-48"
  - "src/rs/vertebra-oracle/pyproject.toml:1-60"
  - "src/rs/vertebra-mssql/build.rs:1-8"
  - "src/rs/vertebra-db/Cargo.toml:60-95"
  - "pyproject.toml:420-425"
  - "src/py/tests/unit/build/packaging/test_extension_wheels.py::test_optional_extension_pyproject_isolation_and_bundler_extra"
files:
  - src/rs/Cargo.toml
  - src/rs/Cargo.lock
  - src/rs/vertebra-db2/Cargo.toml
  - src/rs/vertebra-db2/pyproject.toml
  - src/rs/vertebra-db2/build.rs
  - src/rs/vertebra-db2/src/lib.rs
tests: []
estimated_loc: 115
plan_revision: 4
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-06T03:45:00Z"
commit: null
sources:
  - id: oracle-crate
    resource: src/rs/vertebra-oracle/Cargo.toml
    title: "Exact prerelease pin precedent"
  - id: mssql-build
    resource: src/rs/vertebra-mssql/build.rs
    title: "PyO3 rpath build script"
  - id: db-features
    resource: src/rs/vertebra-db/Cargo.toml
    title: "vertebra-db feature list including rustls-provider"
  - id: cleanup-lints
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch12-tooling-enforcement/tasks/t27-clippy-workspace-lints.md
    title: "Workspace Clippy lint inheritance requirement"
  - id: crate-justybase-db2
    resource: https://crates.io/crates/justybase-db2/0.1.0-alpha.3
    title: "Pure-Rust DRDA client crate for IBM Db2 LUW"
tags:
  - db2
  - rust
  - packaging
---

# Scaffold `vertebra-db2` crate manifest and maturin config

## Objective & Scope Boundary

Create the manifests, build script, and a compiling `src/lib.rs` for `src/rs/vertebra-db2/`, register the workspace member, and refresh `src/rs/Cargo.lock` [^oracle-crate] [^crate-justybase-db2]. Root `pyproject.toml` wiring belongs to `t29`.

## Bounded Read Manifest

- `src/rs/vertebra-oracle/Cargo.toml:1-48` and `src/rs/vertebra-oracle/pyproject.toml:1-60`
- `src/rs/vertebra-mssql/build.rs:1-8`
- `src/rs/vertebra-db/Cargo.toml:60-95` (`rustls-provider` feature) [^db-features]
- `pyproject.toml:420-425` (`[tool.bumpversion].current_version`)
- `test_extension_wheels.py::test_optional_extension_pyproject_isolation_and_bundler_extra`

## Contracts & Edge Cases

- `Cargo.toml`: `name = "vertebra-db2"`, `rust-version = "1.98.1"`, workspace inheritance as in `vertebra-oracle`, `[lints] workspace = true` [^cleanup-lints], `[lib] name = "_db2"`, `crate-type = ["cdylib", "rlib"]`, `[features] default = []`, `extension-module = ["pyo3/extension-module"]`.
- `[dependencies]`: `justybase-db2 = "=0.1.0-alpha.3"`; workspace `arrow-array`, `arrow-buffer`, `arrow-ipc`, `arrow-schema`, `chrono`, `pyo3`, `rustls`, `rustls-pemfile`, `thiserror`, `tokio`, `url`.
- Local crates: `vertebra-core = { path = "../vertebra-core", default-features = false }` and `vertebra-db = { path = "../vertebra-db", default-features = false, features = ["arrow-ffi", "arrow-shm", "broker", "pyo3", "rustls-provider"] }`. The `rustls-provider` feature exposes `vertebra_db::install_rustls_provider()`, which `t08` calls before every connect and interrupt.
- `[dev-dependencies]`: `pyo3 = { workspace = true, features = ["auto-initialize"] }` and `tokio = { workspace = true, features = ["test-util"] }`.
- `pyproject.toml`: `name = "vertebra-db2"`, `version` and `dependencies = ["vertebra-core==<current>"]` where `<current>` is root `[tool.bumpversion].current_version` (`0.11.0` at `a75234db`), `license = { text = "MIT" }`, `readme = "README.md"`, `requires-python = ">=3.12"`, and five HTTPS `[project.urls]`.
- `[tool.maturin]`: `python-source = "../../py"`, `module-name = "vertebra._db2"`, `features = ["extension-module"]`, `include = [{ path = "vertebra/_db2.pyi", format = ["sdist", "wheel"] }]`.
- `[tool.maturin].exclude`: `**/py/vertebra/**/*.py`, `**/py/vertebra/**/*.so`, `**/py/vertebra/py.typed`, then sibling stubs in order `_bigquery`, `_bundler`, `_databricks`, `_duckdb`, `_mongodb`, `_mssql`, `_mysql`, `_oracle`, `_postgres`, `_redis`, `_spanner`, `_sqlite`, `_storage`, `_valkey`, `_vertebra`.
- `build.rs` copies `src/rs/vertebra-mssql/build.rs` [^mssql-build].
- `src/rs/Cargo.toml`: add `"vertebra-db2"` to `[workspace].members`; workspace `rustls` keeps `aws_lc_rs`.
- `src/lib.rs`: an empty `#[pymodule(gil_used = false)] pub fn _db2(_m: &Bound<'_, PyModule>) -> PyResult<()>`. Module tasks each add their own `pub mod` line; `t19` fills the module body.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Crate compiles | `cargo check -p vertebra-db2` | Exits `0`. |
| Exact pin, lints, and provider feature | `Cargo.toml` | `justybase-db2 == "=0.1.0-alpha.3"`; `[lints] workspace = true`; `vertebra-db` features include `rustls-provider`. |
| Core pin tracks bumpversion | `pyproject.toml` | Version and `vertebra-core==` pin equal root `current_version`. |
| Own stub not excluded | `[tool.maturin].exclude` | Omits `_db2.pyi`; lists 15 sibling stubs. |

## Verification

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-db2 --quiet
uv run --no-sync python -c "import tomllib, pathlib; v = tomllib.loads(pathlib.Path('pyproject.toml').read_text())['tool']['bumpversion']['current_version']; c = tomllib.loads(pathlib.Path('src/rs/vertebra-db2/Cargo.toml').read_text()); p = tomllib.loads(pathlib.Path('src/rs/vertebra-db2/pyproject.toml').read_text()); assert c['lib']['name'] == '_db2'; assert c['lints']['workspace'] is True; assert c['dependencies']['justybase-db2'] == '=0.1.0-alpha.3'; assert 'rustls-provider' in c['dependencies']['vertebra-db']['features']; assert p['project']['version'] == v; assert p['project']['dependencies'] == [f'vertebra-core=={v}']; assert '**/py/vertebra/_db2.pyi' not in p['tool']['maturin']['exclude']"
```

## Acceptance Criteria

- `vertebra-db2` is a workspace member inheriting `[lints] workspace = true` that compiles, and `src/rs/Cargo.lock` records `justybase-db2 0.1.0-alpha.3`.
- The `vertebra-core` pin equals root `current_version`.
- `build.rs` matches the `vertebra-mssql` script.

[^oracle-crate]: `src/rs/vertebra-oracle/Cargo.toml` — Exact prerelease pin precedent.
[^mssql-build]: `src/rs/vertebra-mssql/build.rs` — PyO3 rpath build script.
[^db-features]: `src/rs/vertebra-db/Cargo.toml` — vertebra-db feature list including rustls-provider.
[^cleanup-lints]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch12-tooling-enforcement/tasks/t27-clippy-workspace-lints.md` — Workspace Clippy lint inheritance requirement.
[^crate-justybase-db2]: https://crates.io/crates/justybase-db2/0.1.0-alpha.3 — Pure-Rust DRDA client crate for IBM Db2 LUW.
