---
type: Task
id: "ch02-mongodb:t01"
chapter_id: ch02-mongodb
title: "Register vertebra-mongodb crate in workspace with TLS-isolated manifest"
description: "Create src/rs/vertebra-mongodb/Cargo.toml and initial lib.rs and add vertebra-mongodb to workspace members with zero ring or krb5 dependencies."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/rs/Cargo.toml:1-28"
  - "src/rs/vertebra-redis/Cargo.toml:1-31"
  - "src/rs/vertebra-db/Cargo.toml:51-97"
  - "src/rs/vertebra-redis/src/lib.rs:63-80"
files:
  - src/rs/Cargo.toml
  - src/rs/Cargo.lock
  - src/rs/vertebra-mongodb/Cargo.toml
  - src/rs/vertebra-mongodb/src/lib.rs
tests:
  - src/rs/vertebra-mongodb/src/lib.rs
estimated_loc: 75
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-05T19:41:06Z"
sources:
  - id: cargo-workspace
    resource: src/rs/Cargo.toml
    title: "Workspace members and shared dependency versions"
  - id: redis-crate
    resource: src/rs/vertebra-redis/Cargo.toml
    title: "Companion crate manifest template"
  - id: db-cargo
    resource: src/rs/vertebra-db/Cargo.toml
    title: "Feature table showing dialer depends on rcgen and ring"
  - id: crate-mongodb
    resource: https://crates.io/crates/mongodb/3.10.2
    title: "Official MongoDB Rust driver 3.10.2"
  - id: crate-bson
    resource: https://crates.io/crates/bson/3.1.0
    title: "BSON encoding and decoding crate 3.1.0"
tags:
  - rust
  - mongodb
  - packaging
  - tls
---

# t01 — Register `vertebra-mongodb` crate in workspace with TLS-isolated manifest

## Objective & Scope Boundary

Add the `vertebra-mongodb` companion crate to `src/rs/Cargo.toml` so Cargo workspace inheritance works for every later Rust task [^cargo-workspace]. Create `src/rs/vertebra-mongodb/Cargo.toml` pinning `mongodb` `=3.10.2` and `bson` `=3.1.0` with `rustls-tls-aws-lc` and optional `aws-auth` [^crate-mongodb] [^crate-bson]. Create a minimal compiling `src/rs/vertebra-mongodb/src/lib.rs` declaring `#[pymodule(gil_used = false)] fn _mongodb`. Do not add maturin packaging files (`t02`) or driver submodules (`t03`–`t10`) here.

## Bounded Read Manifest

- `src/rs/Cargo.toml:1-28` — `[workspace].members` and `[workspace.package]` inheritance.
- `src/rs/vertebra-redis/Cargo.toml:1-31` — Companion crate layout (`cdylib` + `rlib`, `extension-module` feature).
- `src/rs/vertebra-db/Cargo.toml:51-97` — Feature table confirming `dialer` pulls `rcgen` and `ring`.
- `src/rs/vertebra-redis/src/lib.rs:63-80` — `#[pymodule(gil_used = false)]` registration pattern.

## Contracts & Edge Cases

- Add `"vertebra-mongodb"` to `[workspace].members` in `src/rs/Cargo.toml` and refresh `src/rs/Cargo.lock` via `cargo update --manifest-path src/rs/Cargo.toml --workspace` without altering existing members (including `"vertebra-databricks"` added by `ch01-databricks`).
- Configure `[lib]` with `name = "_mongodb"` and `crate-type = ["cdylib", "rlib"]` [^redis-crate].
- Define `[features]`:
  - `default = []`
  - `extension-module = ["pyo3/extension-module"]`
  - `aws-auth = ["mongodb/aws-auth"]`
- Pin `mongodb = { version = "=3.10.2", default-features = false, features = ["rustls-tls-aws-lc", "dns-resolver", "compat-3-3-0", "bson-3"] }` and `bson = { version = "=3.1.0" }`.
- Depend on workspace `arrow-array`, `arrow-ipc`, `arrow-schema`, `bytes`, `chrono`, `futures-util`, `pyo3`, `serde_json`, `thiserror`, `tokio`, `url`, `uuid`, plus `parking_lot = "0.12"`.
- Depend on `vertebra-core = { path = "../vertebra-core", default-features = false }` and `vertebra-db = { path = "../vertebra-db", default-features = false, features = ["pyo3", "rustls-provider", "arrow-shm"] }`.
- Never enable `vertebra-db/dialer` or `mongodb/gssapi-auth` or `mongodb/rustls-tls` in default features [^db-cargo].
- In `src/lib.rs`, call `vertebra_db::install_rustls_provider()` inside `_mongodb` and export `__version__`, `FREE_THREADED`, `GIL_USED = false`, and `AWS_AUTH_COMPILED` (`true` only when the `aws-auth` feature is enabled).
- Add `dev-dependencies`: `pyo3 = { workspace = true, features = ["auto-initialize"] }` and `tokio = { workspace = true, features = ["test-util"] }`.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
| --- | --- | --- |
| Default TLS crypto isolation | `cargo tree -p vertebra-mongodb -i ring` | Zero `ring` dependency edges |
| Default Kerberos isolation | `cargo tree -p vertebra-mongodb -i gssapi` and `krb5` | Zero system Kerberos crates |
| Module constant smoke test | Inline `#[cfg(test)]` in `src/lib.rs` | `AWS_AUTH_COMPILED` is `false` under default features |
| Optional `aws-auth` feature | `cargo check -p vertebra-mongodb --features aws-auth` | Resolves cleanly without touching default features |

## Verification

```bash
# Compile and run inline smoke test
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --quiet

# Confirm zero ring dependency edges under default features
test -z "$(cargo tree --manifest-path src/rs/Cargo.toml -p vertebra-mongodb -e normal -i ring 2>/dev/null | grep 'ring v')"

# Confirm zero krb5 or gssapi crates under default features
test -z "$(cargo tree --manifest-path src/rs/Cargo.toml -p vertebra-mongodb 2>/dev/null | grep -Ei 'krb5|gssapi|libgssapi')"
```

## Acceptance Criteria

- [ ] `src/rs/Cargo.toml` lists `"vertebra-mongodb"` in `[workspace].members`.
- [ ] `src/rs/vertebra-mongodb/Cargo.toml` pins exact `mongodb = "=3.10.2"` and `bson = "=3.1.0"` with `aws-auth` optional.
- [ ] `vertebra-db` omits `dialer` so `cargo tree -p vertebra-mongodb -i ring` returns no matches.
- [ ] `src/rs/vertebra-mongodb/src/lib.rs` declares `#[pymodule(gil_used = false)] fn _mongodb` and passes `cargo test`.

[^cargo-workspace]: `src/rs/Cargo.toml` — Workspace members and shared dependency versions.
[^redis-crate]: `src/rs/vertebra-redis/Cargo.toml` — Companion crate manifest template.
[^db-cargo]: `src/rs/vertebra-db/Cargo.toml` — Feature table showing `dialer` pulls `rcgen` and `ring`.
[^crate-mongodb]: https://crates.io/crates/mongodb/3.10.2
[^crate-bson]: https://crates.io/crates/bson/3.1.0
