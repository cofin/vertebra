---
type: Task
id: "ch03-db2:t01"
chapter_id: ch03-db2
title: "Scaffold vertebra-db2 crate manifest and maturin config"
description: "Create Cargo.toml pinning justybase-db2 0.1.0-alpha.3, isolated pyproject.toml, and pyo3 build.rs for vertebra-db2."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/rs/vertebra-oracle/Cargo.toml:1-48"
  - "src/rs/vertebra-oracle/pyproject.toml:1-60"
  - "src/rs/vertebra-mssql/build.rs:1-8"
  - "src/py/tests/unit/build/test_packaging_and_pgo.py:685-715"
files:
  - src/rs/Cargo.toml
  - src/rs/Cargo.lock
  - src/rs/vertebra-db2/Cargo.toml
  - src/rs/vertebra-db2/pyproject.toml
  - src/rs/vertebra-db2/build.rs
  - src/rs/vertebra-db2/src/lib.rs
tests: []
estimated_loc: 120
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
  - id: oracle-crate
    resource: src/rs/vertebra-oracle/Cargo.toml
    title: "Exact prerelease pin precedent"
  - id: mssql-build
    resource: src/rs/vertebra-mssql/build.rs
    title: "PyO3 rpath build script"
  - id: crate-justybase-db2
    resource: https://crates.io/crates/justybase-db2/0.1.0-alpha.3
    title: "Pure-Rust DRDA client crate"
tags:
  - db2
  - rust
  - packaging
---

# Scaffold `vertebra-db2` crate manifest and maturin config

## Objective & Scope Boundary

Create the package manifests, minimal compiling `src/lib.rs`, and build script for `src/rs/vertebra-db2/` and register `"vertebra-db2"` in `src/rs/Cargo.toml` (refreshing `src/rs/Cargo.lock`) so the crate resolves and compiles immediately. Keep `justybase-db2` pinned at exact version `=0.1.0-alpha.3` following the `vertebra-oracle` precedent [^oracle-crate] [^crate-justybase-db2]. Do not edit root `pyproject.toml` here (`t22` handles root packaging).

## Bounded Read Manifest

- `src/rs/vertebra-oracle/Cargo.toml:1-48`
- `src/rs/vertebra-oracle/pyproject.toml:1-60`
- `src/rs/vertebra-mssql/build.rs:1-8`
- `src/py/tests/unit/build/test_packaging_and_pgo.py:685-715`

## Contracts & Edge Cases

- `Cargo.toml` sets `name = "vertebra-db2"`, `rust-version = "1.98.1"`, workspace inheritance (`version`, `edition`, `authors`, `license`, `repository`), and `[lib]` `name = "_db2"`, `crate-type = ["cdylib", "rlib"]`.
- `[features]` defines `default = []` and `extension-module = ["pyo3/extension-module"]`.
- `[dependencies]` pins `justybase-db2 = "=0.1.0-alpha.3"` and uses workspace versions for `arrow-array`, `arrow-buffer`, `arrow-ipc`, `arrow-schema`, `bytes`, `chrono`, `pyo3`, `rustls`, `rustls-pemfile`, `thiserror`, `tokio`, and `url`.
- Local crate dependencies: `vertebra-core = { path = "../vertebra-core", default-features = false }` and `vertebra-db = { path = "../vertebra-db", default-features = false, features = ["arrow-ffi", "arrow-shm", "broker", "pyo3"] }`.
- `[dev-dependencies]` adds `pyo3 = { workspace = true, features = ["auto-initialize"] }`, `rcgen = { workspace = true }`, `tokio = { workspace = true, features = ["test-util"] }`, and `tokio-rustls = { workspace = true }`.
- `pyproject.toml` sets `name = "vertebra-db2"`, `version = "0.10.0"`, `license = { text = "MIT" }`, `readme = "README.md"`, `requires-python = ">=3.12"`, `dependencies = ["vertebra-core==0.10.0"]`, and all five HTTPS `[project.urls]` (`Homepage`, `Documentation`, `Source`, `Issues`, `Changelog`).
- `[tool.maturin]` sets `python-source = "../../py"`, `module-name = "vertebra._db2"`, `features = ["extension-module"]`, `include = [{ path = "vertebra/_db2.pyi", format = ["sdist", "wheel"] }]`.
- `[tool.maturin].exclude` begins with `**/py/vertebra/**/*.py`, `**/py/vertebra/**/*.so`, `**/py/vertebra/py.typed`, followed by all sibling `.pyi` stubs in alphabetical order (`_bigquery`, `_bundler`, `_databricks`, `_duckdb`, `_mongodb`, `_mssql`, `_mysql`, `_oracle`, `_postgres`, `_redis`, `_spanner`, `_sqlite`, `_storage`, `_valkey`, `_vertebra`).
- `build.rs` matches `src/rs/vertebra-mssql/build.rs` verbatim to configure PyO3 cfgs and Unix rpath [^mssql-build].
- Register `"vertebra-db2"` in `src/rs/Cargo.toml` `[workspace].members`, keep workspace `rustls` on `aws_lc_rs`, create a minimal compiling `src/rs/vertebra-db2/src/lib.rs` declaring `#[pymodule(gil_used = false)] pub fn _db2` (expanded in `t13`), and refresh `src/rs/Cargo.lock` via `cargo update --manifest-path src/rs/Cargo.toml --workspace`.
- Verified `justybase-db2 = "=0.1.0-alpha.3"` root exports: `Config`, `ProtocolLimits`, `parse_dsn`, `redact_dsn`, `Db2Error`, `Db2ErrorKind`, `Db2OperationOutcome`, `Db2BatchError`, `Db2Warning`, `Db2Session`, `Db2RowReader`, `Db2RowRef`, `Db2LobReader`, `Db2LobValue`, `Db2InterruptHandle`, `Db2IsolationLevel`, `Db2Statement`, `Db2Transaction`, `Db2Value`, `Db2ValueRef`, `Db2Pool`, `Db2PoolOptions`, and `Db2PooledSession`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Valid TOML syntax | `Cargo.toml` and `pyproject.toml` | `tomllib.loads` succeeds with zero parse errors. |
| Exact pin check | `Cargo.toml` `justybase-db2` entry | Equals `"=0.1.0-alpha.3"` with no wildcard range. |
| Sorted exclusions | `pyproject.toml` `[tool.maturin].exclude` | Excludes `_databricks.pyi`, `_mongodb.pyi`, and all prior stubs; omits `_db2.pyi`. |
| Core pin check | `pyproject.toml` `project.dependencies` | Contains exact `"vertebra-core==0.10.0"`. |

## Verification

Validate both TOML files and verify `build.rs` compiles once workspace wiring runs in `t22`:

```bash
cargo update --manifest-path src/rs/Cargo.toml --workspace
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-db2 --quiet
uv run --no-sync python -c "import tomllib, pathlib; c = tomllib.loads(pathlib.Path('src/rs/vertebra-db2/Cargo.toml').read_text()); p = tomllib.loads(pathlib.Path('src/rs/vertebra-db2/pyproject.toml').read_text()); assert c['lib']['name'] == '_db2'; assert p['project']['dependencies'] == ['vertebra-core==0.10.0']; assert '**/py/vertebra/_db2.pyi' not in p['tool']['maturin']['exclude']"
```

## Acceptance Criteria

- `src/rs/vertebra-db2/Cargo.toml` pins `justybase-db2 = "=0.1.0-alpha.3"` and targets `_db2`.
- `src/rs/vertebra-db2/pyproject.toml` includes all required PyPI metadata URLs, pins `vertebra-core==0.10.0`, includes only `vertebra/_db2.pyi`, and sorts sibling excludes alphabetically.
- `src/rs/vertebra-db2/build.rs` emits `PYO3_PYTHON` rerun directive, PyO3 cfgs, and Unix `rpath`.

[^oracle-crate]: `src/rs/vertebra-oracle/Cargo.toml` — Exact prerelease crate pin precedent.
[^mssql-build]: `src/rs/vertebra-mssql/build.rs` — Reference PyO3 build script.
[^crate-justybase-db2]: https://crates.io/crates/justybase-db2/0.1.0-alpha.3
