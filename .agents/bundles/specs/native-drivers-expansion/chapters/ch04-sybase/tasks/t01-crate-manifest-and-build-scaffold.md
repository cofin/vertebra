---
type: Task
id: "ch04-sybase:t01"
chapter_id: ch04-sybase
title: "Scaffold vertebra-sybase crate manifest, build script, and workspace member"
description: "Create the vertebra-sybase Cargo manifest, build.rs, and a compiling lib.rs, and register the crate in the Rust workspace without tiberius or ring edges."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/rs/vertebra-mssql/Cargo.toml:1-42"
  - "src/rs/vertebra-mssql/build.rs:1-8"
  - "src/rs/vertebra-mysql/Cargo.toml:20-42"
  - "src/rs/vertebra-db/Cargo.toml:51-97"
files:
  - src/rs/Cargo.toml
  - src/rs/Cargo.lock
  - src/rs/vertebra-sybase/Cargo.toml
  - src/rs/vertebra-sybase/build.rs
  - src/rs/vertebra-sybase/src/lib.rs
tests: []
estimated_loc: 80
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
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
updated_at: "2026-12-06T03:45:00Z"
commit: null
sources:
  - id: mssql-crate
    resource: src/rs/vertebra-mssql/Cargo.toml
    title: "Reference wire-protocol companion crate manifest"
  - id: mysql-crate
    resource: src/rs/vertebra-mysql/Cargo.toml
    title: "Existing rsa and sha1 dependency pins"
  - id: db-lib
    resource: src/rs/vertebra-db/src/lib.rs
    title: "Feature-gated vertebra-db modules and install_rustls_provider"
tags:
  - sybase
  - packaging
  - cargo
---

# Scaffold vertebra-sybase crate manifest, build script, and workspace member

## Objective & Scope Boundary

Create the `vertebra-sybase` crate skeleton and register it as a workspace member so every later Rust task compiles and runs `cargo test`. The wheel `pyproject.toml` and `README.md` land together in `t02`. Root `pyproject.toml` wiring lands in `t03`. [^mssql-crate] [^mysql-crate] [^db-lib]

## Bounded Read Manifest

- `src/rs/vertebra-mssql/Cargo.toml:1-42`
- `src/rs/vertebra-mssql/build.rs:1-8`
- `src/rs/vertebra-mysql/Cargo.toml:20-42`
- `src/rs/vertebra-db/Cargo.toml:51-97`

## Contracts & Edge Cases

- `src/rs/vertebra-sybase/Cargo.toml`:
  - Package `vertebra-sybase` inherits workspace `version`, `edition`, `authors`, `license`, and `repository`, with description `Native pure-Rust Sybase (TDS 5.0) client extension for Vertebra`.
  - `[lib]` sets `name = "_sybase"` and `crate-type = ["cdylib", "rlib"]`; `[features]` sets `default = []` and `extension-module = ["pyo3/extension-module"]`; `[lints]` sets `workspace = true` so workspace Clippy and rustc lint rules apply automatically.
  - Dependencies use workspace pins: `arrow-array`, `arrow-buffer`, `arrow-ipc`, `arrow-schema`, `bytes`, `chrono`, `getrandom`, `pyo3`, `rustls`, `rustls-pemfile`, `thiserror`, `tokio`, `tokio-rustls`, `url`, `webpki-root-certs`.
  - Add `rsa = { version = "0.9", features = ["pem"] }` and `sha1 = "0.10"`, matching the `vertebra-mysql` lockfile entries.
  - `vertebra-core = { path = "../vertebra-core", default-features = false, features = ["rustls-provider"] }`.
  - `vertebra-db = { path = "../vertebra-db", default-features = false, features = ["arrow-ffi", "arrow-shm", "broker", "pyo3", "rustls-provider"] }`. The `transport` feature is omitted because it enables `dialer`, which pulls `rcgen` and `ring`; `vertebra_db::connection` is therefore unavailable to this crate.
  - `[build-dependencies]` sets `pyo3-build-config = { workspace = true }`.
  - `[dev-dependencies]` sets `pyo3 = { workspace = true, features = ["auto-initialize"] }` and `rcgen = { workspace = true }`.
- `src/rs/vertebra-sybase/build.rs` matches `src/rs/vertebra-mssql/build.rs`.
- `src/rs/vertebra-sybase/src/lib.rs` declares `#[pymodule(gil_used = false)] pub fn _sybase` with an empty body returning `Ok(())`. Each later Rust task adds its own `mod` line here.
- `src/rs/Cargo.toml` appends `"vertebra-sybase"` to `[workspace].members`; refresh `src/rs/Cargo.lock` with `cargo update --manifest-path src/rs/Cargo.toml -p vertebra-sybase`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Crate compiles | `cargo check -p vertebra-sybase` | Exits `0` |
| No `ring` in normal deps | `cargo tree -e normal -i ring` | No `ring v` line |
| No `tiberius` | `Cargo.toml` `[dependencies]` | Key absent |
| Build dependency | `[build-dependencies]` | Contains `pyo3-build-config` |
| Workspace lints | `[lints]` | `workspace = true` |

## Verification

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-sybase --quiet
! cargo tree --manifest-path src/rs/Cargo.toml -p vertebra-sybase -e normal -i ring 2>/dev/null | grep -q '^ring v'
uv run --no-sync python -c "import pathlib, tomllib; c = tomllib.loads(pathlib.Path('src/rs/vertebra-sybase/Cargo.toml').read_text()); assert c['lib']['name'] == '_sybase'; assert c['lints']['workspace'] is True; assert 'tiberius' not in c['dependencies']; assert 'transport' not in c['dependencies']['vertebra-db']['features']; assert 'pyo3-build-config' in c['build-dependencies']"
```

## Acceptance Criteria

- [ ] `cargo check -p vertebra-sybase` passes and `cargo tree -e normal -i ring` prints no `ring v` line.
- [ ] `Cargo.toml` sets `[lints] workspace = true`, omits `tiberius` and `vertebra-db/transport`, and declares `pyo3-build-config` as a build dependency.
- [ ] `build.rs` matches `vertebra-mssql/build.rs`.

[^mssql-crate]: `src/rs/vertebra-mssql/Cargo.toml` — Reference wire-protocol companion crate manifest.
[^mysql-crate]: `src/rs/vertebra-mysql/Cargo.toml` — Existing rsa and sha1 dependency pins.
[^db-lib]: `src/rs/vertebra-db/src/lib.rs` — Feature-gated vertebra-db modules and install_rustls_provider.
