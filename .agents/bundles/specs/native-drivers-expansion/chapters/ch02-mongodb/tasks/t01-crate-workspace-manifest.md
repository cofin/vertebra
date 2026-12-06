---
type: Task
id: "ch02-mongodb:t01"
chapter_id: ch02-mongodb
title: "Register vertebra-mongodb crate in workspace with TLS-isolated manifest"
description: "Create src/rs/vertebra-mongodb/Cargo.toml and a minimal lib.rs, and add vertebra-mongodb to workspace members with zero ring or krb5 dependencies."
worksheet_format: compact
status: stable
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
estimated_loc: 80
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
    title: "BSON 3.1.0 crate features serde and serde_json-1"
tags:
  - rust
  - mongodb
  - packaging
  - tls
---

# t01 — Register `vertebra-mongodb` crate in workspace with TLS-isolated manifest

## Objective & Scope Boundary

Add `vertebra-mongodb` to `src/rs/Cargo.toml` so workspace inheritance works for every later Rust task [^cargo-workspace]. Create `src/rs/vertebra-mongodb/Cargo.toml` and a minimal `src/lib.rs` declaring `#[pymodule(gil_used = false)] fn _mongodb` [^crate-mongodb] [^crate-bson]. Maturin packaging (`t02`) and driver modules (`t03`–`t19`) stay out of scope.

## Bounded Read Manifest

- `src/rs/Cargo.toml:1-28` — `[workspace].members` and `[workspace.package]`.
- `src/rs/vertebra-redis/Cargo.toml:1-31` — Companion layout (`cdylib` + `rlib`, `extension-module` feature).
- `src/rs/vertebra-db/Cargo.toml:51-97` — `dialer` pulls `rcgen` and `ring`.
- `src/rs/vertebra-redis/src/lib.rs:63-80` — `#[pymodule(gil_used = false)]` registration.

## Contracts & Edge Cases

- Add `"vertebra-mongodb"` to `[workspace].members`, keeping `"vertebra-databricks"` from `ch01-databricks`. Refresh `src/rs/Cargo.lock` with `cargo update --manifest-path src/rs/Cargo.toml -p vertebra-mongodb`.
- Inherit workspace lints in `src/rs/vertebra-mongodb/Cargo.toml` with `[lints]` and `workspace = true` (matching `release-debt-cleanup` R8 workspace lints: `unsafe_op_in_unsafe_fn = "deny"`, `too_many_arguments = "allow"`, `allow_attributes_without_reason = "warn"`, `redundant_clone = "warn"`, `dbg_macro = "warn"`, `todo = "warn"`). Never add bare `#[allow(clippy::too_many_arguments)]` or reasonless `#[allow(...)]` attributes.
- `[lib]`: `name = "_mongodb"`, `crate-type = ["cdylib", "rlib"]` [^redis-crate].
- `[features]`: `default = []`, `extension-module = ["pyo3/extension-module"]`, `aws-auth = ["mongodb/aws-auth"]`.
- Pin `mongodb = { version = "=3.10.2", default-features = false, features = ["rustls-tls-aws-lc", "dns-resolver", "compat-3-3-0", "bson-3"] }`.
- Pin `bson = { version = "=3.1.0", features = ["serde", "serde_json-1"] }`; `t11` needs `serde_json-1` for `Bson::into_relaxed_extjson()`.
- Workspace dependencies: `arrow-array`, `arrow-ipc`, `arrow-schema`, `bytes`, `chrono`, `futures-util`, `pyo3`, `serde_json`, `thiserror`, `tokio`, `url`, `uuid`, plus `parking_lot = "0.12"`.
- Path dependencies: `vertebra-core = { path = "../vertebra-core", default-features = false }` and `vertebra-db = { path = "../vertebra-db", default-features = false, features = ["pyo3", "rustls-provider", "arrow-shm"] }`.
- Never enable `vertebra-db/dialer`, `mongodb/gssapi-auth`, or `mongodb/rustls-tls` [^db-cargo].
- `src/lib.rs` calls `vertebra_db::install_rustls_provider()` in `_mongodb` and exports `__version__`, `FREE_THREADED`, `GIL_USED = false`, and `AWS_AUTH_COMPILED` (`true` only with `aws-auth`).
- `dev-dependencies`: `pyo3 = { workspace = true, features = ["auto-initialize"] }`, `tokio = { workspace = true, features = ["test-util"] }`.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
| --- | --- | --- |
| No `ring` | `cargo tree -p vertebra-mongodb -e normal -i ring` | No `ring v` line |
| No Kerberos | `cargo tree -p vertebra-mongodb` filtered for `krb5`, `gssapi` | No match |
| Module constant | Inline `#[cfg(test)]` in `src/lib.rs` | `AWS_AUTH_COMPILED` is `false` by default |
| Optional `aws-auth` | `cargo check -p vertebra-mongodb --features aws-auth` | Resolves cleanly |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --quiet
! cargo tree --manifest-path src/rs/Cargo.toml -p vertebra-mongodb -e normal -i ring 2>/dev/null | grep -q '^ring v'
test -z "$(cargo tree --manifest-path src/rs/Cargo.toml -p vertebra-mongodb 2>/dev/null | grep -Ei 'krb5|gssapi')"
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --features aws-auth --quiet
```

## Acceptance Criteria

- [ ] `src/rs/Cargo.toml` lists `"vertebra-mongodb"`.
- [ ] `src/rs/vertebra-mongodb/Cargo.toml` sets `[lints] workspace = true`, pins `mongodb = "=3.10.2"` and `bson = "=3.1.0"` with `serde` and `serde_json-1`, and keeps `aws-auth` optional.
- [ ] `cargo tree -e normal -i ring` prints no `ring v` line.
- [ ] `src/lib.rs` declares `#[pymodule(gil_used = false)] fn _mongodb` and `cargo test` passes.

[^cargo-workspace]: `src/rs/Cargo.toml` — Workspace members and shared dependency versions.
[^redis-crate]: `src/rs/vertebra-redis/Cargo.toml` — Companion crate manifest template.
[^db-cargo]: `src/rs/vertebra-db/Cargo.toml` — Feature table showing `dialer` pulls `rcgen` and `ring`.
[^crate-mongodb]: https://crates.io/crates/mongodb/3.10.2
[^crate-bson]: https://crates.io/crates/bson/3.1.0
