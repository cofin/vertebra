---
type: Task
id: "ch04-sybase:t01"
chapter_id: ch04-sybase
title: "Scaffold vertebra-sybase manifest, wheel metadata, and build script"
description: "Create Cargo.toml, maturin pyproject.toml, and build.rs for the standalone vertebra-sybase wheel with zero tiberius or ring dependencies."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/rs/vertebra-mssql/Cargo.toml:1-42"
  - "src/rs/vertebra-mssql/pyproject.toml:1-60"
  - "src/rs/vertebra-mssql/build.rs:1-8"
  - "src/rs/vertebra-mysql/Cargo.toml:25-39"
files:
  - src/rs/Cargo.toml
  - src/rs/Cargo.lock
  - src/rs/vertebra-sybase/Cargo.toml
  - src/rs/vertebra-sybase/pyproject.toml
  - src/rs/vertebra-sybase/build.rs
  - src/rs/vertebra-sybase/src/lib.rs
tests: []
estimated_loc: 115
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
  - id: mssql-crate
    resource: src/rs/vertebra-mssql/Cargo.toml
    title: "Reference wire-protocol companion crate manifest"
  - id: mssql-pyproject
    resource: src/rs/vertebra-mssql/pyproject.toml
    title: "Reference maturin wheel isolation manifest"
  - id: mysql-crate
    resource: src/rs/vertebra-mysql/Cargo.toml
    title: "Existing rsa and sha1 pins without ring"
tags:
  - sybase
  - packaging
  - cargo
  - maturin
---

# Scaffold `vertebra-sybase` manifest, wheel metadata, and build script

## Objective & Scope Boundary

Create the standalone `vertebra-sybase` Rust crate manifest, maturin wheel `pyproject.toml`, `build.rs` script, and minimal compiling `src/lib.rs`, and register `"vertebra-sybase"` in `src/rs/Cargo.toml` (refreshing `src/rs/Cargo.lock`) so the crate resolves and compiles immediately. Do not touch root `pyproject.toml` (`t26`) or sibling manifests (`t21`–`t25`) here.

## Bounded Read Manifest

- `src/rs/vertebra-mssql/Cargo.toml:1-42`
- `src/rs/vertebra-mssql/pyproject.toml:1-60`
- `src/rs/vertebra-mssql/build.rs:1-8`
- `src/rs/vertebra-mysql/Cargo.toml:25-39`

## Contracts & Edge Cases

- `src/rs/vertebra-sybase/Cargo.toml`:
  - Package name `vertebra-sybase` inheriting workspace `version`, `edition`, `authors`, `license`, and `repository`.
  - `[lib]` sets `name = "_sybase"` and `crate-type = ["cdylib", "rlib"]`.
  - `[features]` defines `default = []` and `extension-module = ["pyo3/extension-module"]`.
  - Dependencies use workspace pins: `arrow-array`, `arrow-buffer`, `arrow-ipc`, `arrow-schema`, `bytes`, `chrono`, `getrandom`, `pyo3`, `rustls`, `rustls-pemfile`, `sha2`, `thiserror`, `tokio`, `tokio-rustls`, `url`, `webpki-root-certs`.
  - Add `rsa = { version = "0.9", features = ["pem", "sha2"] }` and `sha1 = "0.10"` matching `vertebra-mysql`.
  - Depend on `vertebra-core = { path = "../vertebra-core", default-features = false, features = ["rustls-provider"] }` and `vertebra-db = { path = "../vertebra-db", default-features = false, features = ["arrow-shm", "broker", "pyo3", "rustls-provider"] }`.
  - **Do not enable `vertebra-db/transport` or `vertebra-db/dialer`**, because `dialer` pulls `rcgen` `0.14.11` -> `ring` `0.17.14`. Omit `tiberius` and any normal `ring` feature edge (confirm with `cargo tree -p vertebra-sybase -e normal -i ring`).
  - Dev dependencies: `pyo3 = { workspace = true, features = ["auto-initialize"] }`, `rcgen = { workspace = true }`.
- `src/rs/Cargo.toml` & `src/rs/Cargo.lock`: append `"vertebra-sybase"` to `[workspace].members`, create minimal compiling `src/rs/vertebra-sybase/src/lib.rs` declaring `#[pymodule(gil_used = false)] pub fn _sybase` (expanded in `t15`), and refresh `src/rs/Cargo.lock` via `cargo update --manifest-path src/rs/Cargo.toml --workspace`.
- `src/rs/vertebra-sybase/pyproject.toml`:
  - Pin `version = "0.10.0"`, `requires-python = ">=3.12"`, `dependencies = ["vertebra-core==0.10.0"]`, and `readme = "README.md"`.
  - Include all five PyPI URLs (`Homepage`, `Documentation`, `Source`, `Issues`, `Changelog`) using `https://` matching `vertebra-mssql`.
  - `[tool.maturin]` sets `python-source = "../../py"`, `module-name = "vertebra._sybase"`, `features = ["extension-module"]`.
  - `include` lists only `{ path = "vertebra/_sybase.pyi", format = ["sdist", "wheel"] }`.
  - `exclude` lists `**/py/vertebra/**/*.py`, `**/py/vertebra/**/*.so`, `**/py/vertebra/py.typed`, followed by all 16 sibling stubs in **strict alphabetical order** (`_bigquery`, `_bundler`, `_databricks`, `_db2`, `_duckdb`, `_mongodb`, `_mssql`, `_mysql`, `_oracle`, `_postgres`, `_redis`, `_spanner`, `_sqlite`, `_storage`, `_valkey`, and **`_vertebra` LAST** — matching `test_packaging_and_pgo.py` exact list equality).
- `src/rs/vertebra-sybase/build.rs`: Mirror `src/rs/vertebra-mssql/build.rs` exactly for `PYO3_PYTHON` rerun and Unix `rpath`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Valid TOML parsing | `Cargo.toml` and `pyproject.toml` | Both parse cleanly with `tomllib.loads` |
| Own stub retained | `pyproject.toml` exclude list | `**/py/vertebra/_sybase.pyi` is absent from `exclude` |
| All 15 sibling stubs excluded | `pyproject.toml` exclude list | Every sibling `.pyi` plus `_vertebra.pyi` is present |
| No `tiberius` or `ring` | `Cargo.toml` dependencies | Neither crate name appears in `[dependencies]` |
| `build.rs` formatting | `build.rs` | `rustfmt --edition 2024 --check` exits `0` |

## Verification

Validate both TOML manifests with Python and check `build.rs` formatting.

```bash
cargo update --manifest-path src/rs/Cargo.toml --workspace
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-sybase --quiet
! cargo tree --manifest-path src/rs/Cargo.toml -p vertebra-sybase -e normal -i ring 2>/dev/null | grep -q 'ring '
uv run --no-sync python -c "import pathlib, tomllib; c = tomllib.loads(pathlib.Path('src/rs/vertebra-sybase/Cargo.toml').read_text()); p = tomllib.loads(pathlib.Path('src/rs/vertebra-sybase/pyproject.toml').read_text()); assert c['lib']['name'] == '_sybase' and 'tiberius' not in c['dependencies']; ex = p['tool']['maturin']['exclude']; assert '**/py/vertebra/_sybase.pyi' not in ex and ex[-1] == '**/py/vertebra/_vertebra.pyi' and len([x for x in ex if x.endswith('.pyi')]) == 16"
rustfmt --edition 2024 --check src/rs/vertebra-sybase/build.rs src/rs/vertebra-sybase/src/lib.rs
```

## Acceptance Criteria

- [ ] `Cargo.toml` declares `_sybase` (`cdylib`, `rlib`) with no `tiberius` or `ring` dependency.
- [ ] `pyproject.toml` pins `vertebra-core==0.10.0`, includes only `vertebra/_sybase.pyi`, and excludes all 15 sibling stubs plus `_vertebra.pyi`.
- [ ] `pyproject.toml` declares all five `https://` project URLs and Python `3.12`–`3.15` classifiers.
- [ ] `build.rs` matches `vertebra-mssql/build.rs` and passes `rustfmt --edition 2024 --check`.
